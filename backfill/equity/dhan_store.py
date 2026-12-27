"""The Dhan 1-minute equity store (backfill/equity/dhan_update.py writes it) and its loader. Separate from the Kite
(equity_1min/) and ICICI (equity_1min_icici/) stores, which are never written here:

    <root>/data/<security_id>/<year>.parquet   Dhan's 1-minute candles as received: ts (Asia/Kolkata, the bar's
                                               start), open, high, low, close (float64), volume (int64)
    <root>/data/<security_id>/days.parquet     one row per day: Dhan id, bar counts, the session (09:15-15:29)
                                               candle, the bhavcopy row, the off-percentages and the check labels
    <root>/reference/                          the scrip master of each day and dhan_ids_<target>.csv
    <root>/archive/refetch_<time>/             the old bars and row of a day replaced by --refetch (never deleted)
    <root>/download_progress.sqlite            one row per stock-day and run; <root>/.lock one writer at a time

<root> is <folder>/equity_1min_dhan unless --root names another folder. Dhan's fresh days are raw prices (the
#260 sample: high / low = bhavcopy, Kite bar by bar equal); labels are flags only. docs/dev/dhan_equity.md."""
import os
import sqlite3
from datetime import date, datetime

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

import config
from backfill.equity import adjustments as adj
from backfill.equity import fo_list as fl
from backfill.equity import minute_download as md
from backfill.equity import minute_plan as mp
from backfill.equity import minute_store as ms
from backfill.equity import security_master as sm

OUT = "equity_1min_dhan"
PRICES = ("raw", "ours")
DATA = "data"
DAYS_FILE = ms.DAYS_FILE
MINUTE_COLUMNS = ms.MINUTE_COLUMNS
SESSION_FROM, SESSION_TO = "09:15", "15:29"
AUCTION_FROM = fl.OLD_FROM      # up to 2026-12-04 a last session bar in 15:00-15:28: the close came from the closing
#                                 auction (F&O stocks end at 15:14); from 2026-12-07 (F&O stocks trade to 15:29, auction
#                                 15:30-15:40): the stock is in that day's F&O list (fo_list.auction_rows)
PRICE_REL, HALF_TICK = mp.PRICE_REL, mp.HALF_TICK      # 0.05 % of the price + half a 0.05 tick (Kite's rule)
VOLUME_HIGH, VOLUME_LOW = md.VOLUME_HIGH, md.VOLUME_LOW  # session volume above bhav x 1.01 + 1 or below bhav x 0.5
CHECKS = ["NOT_IN_DHAN", "EXTRA_SESSION", "MINUTE_EMPTY", "HIGHLOW_DIFF", "CLOSE_DIFF", "CLOSING_AUCTION",
          "VOLUME_DIFF"]     # zero-volume fill bars are no label: they are counted in fill_rows (P247, fix round 2)
BHAV_FIELDS = ["open", "high", "low", "close", "last", "volume"]
COUNT_COLUMNS = ["minute_rows", "session_rows", "traded_rows", "fill_rows", "bars_outside"]
DAY_COLUMNS = (["date", "symbol", "series", "isin", "dhan_id", "minute_rows", "session_rows", "traded_rows",
                "fill_rows", "bars_outside",
                "first_bar", "last_bar"] + [f"session_{f}" for f in ("open", "high", "low", "close", "volume")]
               + [f"bhav_{f}" for f in BHAV_FIELDS]
               + ["high_off_pct", "low_off_pct", "last_off_pct", "volume_off_pct", "check", "fetched_at", "run_id"])
STATUSES = ("DONE", "EMPTY", "FAILED", "NOT_IN_DHAN", "AMBIGUOUS", "SKIPPED")


def out_dir(folder=None):
    return os.path.join(folder or config.equity_data_dir(), OUT)


def lock_path(root):
    return os.path.join(root, ".lock")


def data_dir(root):
    return os.path.join(root, DATA)


def stock_dir(root, sid):
    return os.path.join(data_dir(root), sid)


def reference_dir(root):
    return os.path.join(root, "reference")


def archive_dir(root):
    return os.path.join(root, "archive")


def db_path(root):
    return os.path.join(root, "download_progress.sqlite")


def minute_frame(candles):
    """Dhan candles (dicts with an IST datetime 'date', open..volume) as the stored frame, values unchanged."""
    return ms.minute_frame(candles)


def pct(a, b):
    if a is None or b is None or pd.isna(a) or pd.isna(b) or float(b) == 0:
        return np.nan
    return round((float(a) / float(b) - 1) * 100, 4)


def off(a, b):
    """True when price a is off the bhavcopy price b by more than 0.05 % + half a tick."""
    if a is None or b is None or pd.isna(a) or pd.isna(b):
        return False
    return abs(float(a) - float(b)) > PRICE_REL * abs(float(b)) + HALF_TICK


def fill_mask(bars):
    """True for a zero-volume fill bar: volume 0 and open = high = low = close (Dhan sends one for every session
    minute without a trade, carrying the last price; P247). Such bars are stored as received, never dropped."""
    if not len(bars):
        return np.zeros(0, bool)
    o, h, l, c = (bars[x].to_numpy(float) for x in ("open", "high", "low", "close"))
    return (bars["volume"].to_numpy() == 0) & (o == h) & (h == l) & (l == c)


def traded_mask(bars):
    """True for a bar with a trade (volume > 0)."""
    return bars["volume"].to_numpy() > 0 if len(bars) else np.zeros(0, bool)


def hours_bounds(hours=None):
    """(start, end exclusive, break_start or None, break_end or None) in minutes of the day; None = 09:15-15:29."""
    if hours is None:
        return 9 * 60 + 15, 15 * 60 + 30, None, None
    return hours


def day_row(frame, info, bhav, fetched_at="", run_id="", hours=None):
    """The days.parquet row of one stock-day. frame: the day's stored bars (may be empty); info: security_id, symbol,
    series, isin, dhan_id, match; bhav: {open, high, low, close, last, volume} of the day's bhavcopy row (or None);
    hours: None = the session 09:15-15:29, else a special day's (start, end exclusive, break_start or None, break_end
    or None) in minutes of the day (dhan_update.session_hours)."""
    row = {c: np.nan for c in DAY_COLUMNS}
    row.update(date=info["date"], symbol=info["symbol"], series=info["series"], isin=info["isin"],
               dhan_id=info.get("dhan_id", ""), first_bar="", last_bar="", fetched_at=fetched_at, run_id=run_id)
    for f in BHAV_FIELDS:
        row[f"bhav_{f}"] = float(bhav[f]) if bhav is not None and bhav.get(f) is not None else np.nan
    labels = []
    if info.get("match") == "NOT_IN_DHAN":
        row.update(minute_rows=0, session_rows=0, traded_rows=0, fill_rows=0, bars_outside=0)
        row["check"] = "NOT_IN_DHAN"
        return row
    bars, _ = ms.clean_bars(frame) if len(frame) else (frame, None)
    hm = bars["ts"].dt.strftime("%H:%M") if len(bars) else pd.Series(dtype=str)
    a, b, bs, be = hours_bounds(hours)
    if len(bars):
        mins = (bars["ts"].dt.hour * 60 + bars["ts"].dt.minute).to_numpy()
        inside = (mins >= a) & (mins < b)
        if bs is not None:
            inside &= ~((mins >= bs) & (mins < be))
    else:
        inside = np.zeros(0, bool)
    s = bars[inside].sort_values("ts", kind="stable") if len(bars) else bars
    row.update(minute_rows=int(len(frame)), session_rows=int(len(s)), traded_rows=int(traded_mask(s).sum()),
               fill_rows=int(fill_mask(s).sum()), bars_outside=int(len(bars) - len(s)))
    if len(bars):
        row.update(first_bar=hm.min(), last_bar=hm.max())
    if row["bars_outside"] > 0:
        labels.append("EXTRA_SESSION")
    bv = row["bhav_volume"]
    if not len(s):
        if not pd.isna(bv) and bv > 0:
            labels.append("MINUTE_EMPTY")
    else:
        sh, sl = float(s["high"].max()), float(s["low"].min())
        sc, sv = float(s["close"].iloc[-1]), int(s["volume"].sum())
        row.update(session_open=float(s["open"].iloc[0]), session_high=sh, session_low=sl, session_close=sc,
                   session_volume=sv, high_off_pct=pct(sh, row["bhav_high"]), low_off_pct=pct(sl, row["bhav_low"]),
                   last_off_pct=pct(sc, row["bhav_last"]), volume_off_pct=pct(sv, bv))
        if off(sh, row["bhav_high"]) or off(sl, row["bhav_low"]):
            labels.append("HIGHLOW_DIFF")
        if off(sc, row["bhav_last"]):
            last = s["ts"].iloc[-1].strftime("%H:%M")
            auction = fl.auction_rows([info["date"]], [info["symbol"]], np.array([last], dtype=object))[0]
            labels.append("CLOSING_AUCTION" if auction else "CLOSE_DIFF")
        if not pd.isna(bv) and (sv > bv * VOLUME_HIGH + 1 or sv < bv * VOLUME_LOW):
            labels.append("VOLUME_DIFF")
    row["check"] = "|".join(c for c in CHECKS if c in labels) or "OK"
    return row


def days_frame(rows):
    df = pd.DataFrame(rows, columns=DAY_COLUMNS)
    for c in COUNT_COLUMNS:
        df[c] = df[c].astype("int64")
    return df


def read_days(root, sid):
    """The stock's days.parquet (date as datetime.date), or None."""
    return ms.read_days(stock_dir(root, sid))


def stored_dates(root, sid):
    d = read_days(root, sid)
    return set() if d is None else set(d["date"])


def write_day(root, sid, day, frame, row, refetch=False, stamp=""):
    """Store one stock-day: the bars into <year>.parquet, the row into days.parquet (both atomic; the bars first, so
    a stopped run never leaves a row without its bars). A day already in days.parquet raises FileExistsError unless
    refetch: then its old bars and row are copied to archive/refetch_<stamp>/ first. Bars of the day left without a
    row (a run killed between the two writes) are replaced. Returns the number of old bars replaced."""
    path = stock_dir(root, sid)
    os.makedirs(path, exist_ok=True)
    days = read_days(root, sid)
    have = days is not None and day in set(days["date"])
    if have and not refetch:
        raise FileExistsError(f"{sid} {day} is already stored (use --refetch to replace it)")
    ypath = os.path.join(path, f"{day.year}.parquet")
    old = pq.read_table(ypath).to_pandas() if os.path.isfile(ypath) else empty_minutes()
    same = (old["ts"].dt.date == day).to_numpy() if len(old) else np.zeros(0, bool)
    if have:
        arch = os.path.join(archive_dir(root), f"refetch_{stamp or f'{datetime.now(mp.IST):%Y%m%d-%H%M%S}'}")
        os.makedirs(arch, exist_ok=True)
        ms.write_minutes(old[same], os.path.join(arch, f"{sid}_{day.isoformat()}.parquet"))
        ms.write_days(days[days["date"] == day], os.path.join(arch, f"{sid}_{day.isoformat()}_days.parquet"))
    parts = [x for x in (old[~same], frame) if len(x)]
    if parts or os.path.isfile(ypath):
        new = pd.concat(parts, ignore_index=True).sort_values("ts", kind="stable").reset_index(drop=True) \
            if parts else empty_minutes()
        ms.write_minutes(new, ypath)
    rows = days[days["date"] != day] if days is not None else None
    out = days_frame([row]) if rows is None or not len(rows) else \
        pd.concat([rows, days_frame([row])], ignore_index=True)
    out = out.sort_values("date", kind="stable").reset_index(drop=True)
    ms.write_days(out, os.path.join(path, DAYS_FILE))
    return int(same.sum())


def load_minute_dhan(sid, start=None, end=None, root=None, clean=True, prices="raw", folder=None):
    """Dhan 1-minute candles of one security_id from start to end (dates, inclusive): prices "raw" (as stored) or
    "ours" (raw, adjusted with our factors: prices divided by the day's cumulative factor, volume times it). Only
    days with a days.parquet row; columns ts, open, high, low, close, volume, security_id, symbol, source ("DHAN").
    folder: the equity data folder (default EQUITY_DATA_DIR); root defaults to dhan_store.out_dir(folder)."""
    if prices not in PRICES:
        raise ValueError(f"prices must be one of {', '.join(PRICES)}")
    folder = folder or config.equity_data_dir()
    root = root or out_dir(folder)
    a = sm.as_date(start) if start else None
    b = sm.as_date(end) if end else None
    days = read_days(root, sid)
    if days is None:
        raise ms.NoMinuteData(f"{sid}: no Dhan minute data stored (run: python dhan_equity.py update).")
    years = set(range((a or date(1900, 1, 1)).year, (b or date(2999, 1, 1)).year + 1)) if (a or b) else None
    m = ms.read_minutes(stock_dir(root, sid), years)
    m["date"] = m["ts"].dt.date if len(m) else pd.Series(dtype=object)
    if a:
        m = m[m["date"] >= a]
    if b:
        m = m[m["date"] <= b]
    counts = None
    if clean:
        m, counts = ms.clean_bars(m)
    m = m.merge(days[["date", "symbol"]], on="date", how="inner").sort_values("ts", kind="stable") \
        .reset_index(drop=True)
    out = m[MINUTE_COLUMNS].copy()
    if prices == "ours":
        f = mp.with_factor(pd.DataFrame({"security_id": sid, "date": m["date"], "_i": np.arange(len(m))}),
                           adj.load_factors(folder)["factors"]).sort_values("_i")["our_factor"].to_numpy(float)
        for c in ("open", "high", "low", "close"):
            out[c] = out[c] / f
        out["volume"] = out["volume"] * f
    out["security_id"] = sid
    out["symbol"] = m["symbol"].to_numpy()
    out["source"] = "DHAN"
    if clean:
        out.attrs["clean"] = counts
    return out


SQL = ["""CREATE TABLE IF NOT EXISTS runs (run_id TEXT PRIMARY KEY, command TEXT, target TEXT, started TEXT,
          ended TEXT, status TEXT, counts TEXT)""",
       """CREATE TABLE IF NOT EXISTS days (security_id TEXT, date TEXT, dhan_id TEXT, status TEXT, bars INTEGER,
          error TEXT, tries INTEGER, seconds REAL, fetched_at TEXT, run_id TEXT)"""]
DAY_FIELDS = ["security_id", "date", "dhan_id", "status", "bars", "error", "tries", "seconds", "fetched_at", "run_id"]


class Progress:
    """download_progress.sqlite: one row per run and per stock-day attempt (a re-run adds rows, never edits)."""

    def __init__(self, root):
        os.makedirs(root, exist_ok=True)
        self.db = sqlite3.connect(db_path(root))
        for s in SQL:
            self.db.execute(s)
        self.db.commit()

    def mark_aborted(self):
        ids = [r[0] for r in self.db.execute("SELECT run_id FROM runs WHERE status = 'running'")]
        if ids:
            self.db.execute("UPDATE runs SET status = 'ABORTED' WHERE status = 'running'")
            self.db.commit()
        return ids

    def start(self, run_id, command, target, started):
        """Record a new run; a run id already used (two runs in one second) gets _b, _c ... Returns the id used."""
        used = {r[0] for r in self.db.execute("SELECT run_id FROM runs")}
        rid, n = run_id, 0
        while rid in used:
            n += 1
            rid = f"{run_id}_{chr(ord('a') + n)}"
        self.db.execute("INSERT INTO runs (run_id, command, target, started, status) VALUES (?, ?, ?, ?, 'running')",
                        (rid, command, target, started))
        self.db.commit()
        return rid

    def end(self, run_id, status, ended, counts):
        self.db.execute("UPDATE runs SET status = ?, ended = ?, counts = ? WHERE run_id = ?",
                        (status, ended, counts, run_id))
        self.db.commit()

    def day(self, row):
        self.db.execute(f"INSERT INTO days ({','.join(DAY_FIELDS)}) VALUES ({','.join('?' * len(DAY_FIELDS))})",
                        [row.get(k) for k in DAY_FIELDS])
        self.db.commit()

    def runs(self):
        cols = ["run_id", "command", "target", "started", "ended", "status", "counts"]
        return [dict(zip(cols, r)) for r in self.db.execute(f"SELECT {','.join(cols)} FROM runs ORDER BY started")]

    def days(self):
        return [dict(zip(DAY_FIELDS, r)) for r in self.db.execute(f"SELECT {','.join(DAY_FIELDS)} FROM days")]

    def close(self):
        self.db.close()


def empty_minutes():
    return pd.DataFrame({"ts": pd.Series(dtype=f"datetime64[us, {ms.TZ}]"), "open": pd.Series(dtype="float64"),
                         "high": pd.Series(dtype="float64"), "low": pd.Series(dtype="float64"),
                         "close": pd.Series(dtype="float64"), "volume": pd.Series(dtype="int64")})
