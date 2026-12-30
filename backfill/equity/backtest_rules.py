"""Backtest rules, part 1: may this stock be traded on this day, how many shares at most, and at which price
(docs/dev/backtest_rules.md). Read only: it writes no store file and takes no lock, and it changes no loader.

    day_rules(key, start, end, ...)  one row per traded day of day_sources (guard on): date, source, tradable,
                                     reasons, source_reason
    load_audit(folder, audit)        the audit's minute_holes.csv with attrs["audit"] (folder name),
                                     attrs["audit_folder"] and attrs["last_checked_day"]
    volume_limit(key, day, share)    the most shares one order may hold: share x the smaller of the median NSE
                                     volume of the 20 traded days before day and day's own NSE volume, rounded down
    traded_minutes / traded_bars     bars with volume > 0, per day / only these bars
    fill_price(bars, ts, side)       the fill price and the time of the second bar after minute ts (same day)
    known_since(key)                 the stock's first NSE date (first NSE date, not the age of the company)
    held_value(key, day)             the value of one held share on day (DAY / LAST_KNOWN / EXIT)
    python -m backfill.equity.backtest_rules day SYMBOL YYYY-MM-DD [--folder F] [--audit DIR]
    python -m backfill.equity.backtest_rules summary --out DIR [--folder F] [--audit DIR]

A stock that trades little is not in the audit's hole check at all (its bhavcopy trades are below the session's
minutes): for such a stock only the volume limit protects."""
import argparse
import json
import math
import os
import re
import sys
from collections import Counter
from decimal import Decimal

import numpy as np
import pandas as pd

import config
from backfill.equity import adjustments as adj
from backfill.equity import audit_minutes as am
from backfill.equity import exit_values as ev
from backfill.equity import minute_combined as mc
from backfill.equity import minute_plan as mp
from backfill.equity import minute_store as ms
from backfill.equity import security_master as sm
from backfill.equity import special_sessions as ss

HOLE_MINUTES = 15       # a missing run of this many minutes or more in the audit hole table closes the day
VOLUME_DAYS = 20        # the median NSE volume is taken over this many traded days before the day

NO_MINUTES = "NO_MINUTES"
SPECIAL_SESSION = "SPECIAL_SESSION"
MARKET_WIDE = am.MARKET_WIDE
HOLE = "HOLE"
NO_TRADES = "NO_TRADES"
NOT_AUDITED = "NOT_AUDITED"
REASON_ORDER = (NO_MINUTES, SPECIAL_SESSION, MARKET_WIDE, HOLE, NO_TRADES, NOT_AUDITED)
RULE_COLUMNS = ["date", "source", "tradable", "reasons", "source_reason"]
SUMMARY_COLUMNS = ["reason", "stock-days", "stocks"]
CLOSED_COLUMNS = ["security_id", "symbol", "date", "source", "reasons"]

AUDIT_FILES = ("minute_holes.csv", "run_info.json", "report.txt")
AUDIT_RE = re.compile(r"^audit_(\d{4}-\d{2}-\d{2})(?:_([b-h]))?$")
REPORT_RE = re.compile(r"equity: stocks ([\d,]+), .*newest Kite day (\S+)")     # report.txt (audit.py)
AUDIT_MIN_SHARE = 0.99   # an audit of fewer STOCK securities than this share of the master covers only some stocks
IST = "Asia/Kolkata"
KNOWN_SINCE_NOTE = "first NSE date, not the age of the company"
# The old-era F&O closing part: the last continuous bar is 15:14, the missing 15:15-15:29 is 15 minutes.
FO_LAST_BAR, FO_GAP_FROM, FO_CLOSING_GAP = "15:14", "15:15", 15


class BacktestRulesError(Exception):
    """A missing or bad audit input, or a rule that cannot be decided (plain text)."""


# ---- helpers ----

def _labels(value):
    return [p.strip() for p in str("" if value is None else value).split("|") if p.strip()]


def _num(value):
    try:
        x = float(value)
    except (TypeError, ValueError):
        return None
    return x if math.isfinite(x) else None


def _stock(key, folder, on_date=None):
    """(security_id, master) for a security_id or any symbol / ISIN it ever had; an unknown one raises the master's
    KeyError (unknown security_id ...). A symbol of several security_ids (KAUSHALYA, VERTOZ: an older and a later
    one, perhaps the same company after a relisting) means the one that had it on on_date; without a day, or when none
    had it then, BacktestRulesError: never a guess."""
    m = sm.load_master(folder)
    k = str(key).strip().upper()
    if k in set(m["securities"]["security_id"]):
        return k, m
    found = sm.lookup(key, folder)
    if not found:
        raise KeyError(f"unknown security_id {key}")
    if len(found) == 1:
        return found[0], m
    sid = sm.security_id_for(key, on_date, folder) if on_date else None
    if sid is None:
        raise BacktestRulesError(f"{k} was used by {', '.join(found)}"
                                 + (f", by none of them on {on_date}" if on_date else "") + "; pass the security_id.")
    return sid, m


def _report_line(path):
    """(stocks, newest Kite day) of the one "equity: stocks N, ... newest Kite day YYYY-MM-DD" line of report.txt."""
    try:
        with open(path, encoding="utf-8-sig") as fh:
            found = set(REPORT_RE.findall(fh.read()))
    except (OSError, UnicodeDecodeError) as e:
        raise BacktestRulesError(f"Cannot read {path}: {e}") from None
    try:
        if len(found) == 1:
            stocks, day = found.pop()
            return int(stocks.replace(",", "")), sm.as_date(day)
    except (ValueError, TypeError):
        pass
    raise BacktestRulesError(f"{path}: does not say how many stocks and which newest Kite day the audit checked; "
                             "cannot tell audited days without guessing.")


def _refuse_partial(folder, stocks, last, path):
    """An audit of only some stocks (--stocks) lands in the same analysis folder; a stock it never looked at has no row
    and would count as clean."""
    secs = sm.load_master(folder)["securities"]
    want = sum(k == "STOCK" and sm.as_date(d) <= last for k, d in zip(secs["instrument_kind"], secs["first_date"]))
    if stocks < want * AUDIT_MIN_SHARE:
        raise BacktestRulesError(f"{path}: the audit checked {stocks:,} stocks, the security master has {want:,}; "
                                 "run a full audit.")


def audit_folders(folder):
    """Every analysis/audit_<YYYY-MM-DD>[_b.._h] folder holding minute_holes.csv, run_info.json and report.txt, as
    (date, rank, name, path); rank 0 = plain, 1..8 = _b.._h."""
    base = os.path.join(folder, "analysis")
    if not os.path.isdir(base):
        return []
    out = []
    for name in os.listdir(base):
        m = AUDIT_RE.match(name)
        if not m:
            continue
        path = os.path.join(base, name)
        if not os.path.isdir(path):
            continue
        if not all(os.path.isfile(os.path.join(path, x)) for x in AUDIT_FILES):
            continue
        try:
            day = sm.as_date(m.group(1))
        except ValueError:
            continue
        rank = ord(m.group(2)) - ord("a") + 1 if m.group(2) else 0
        out.append((day, rank, name, path))
    return out


# ---- the audit ----

def load_audit(folder=None, audit=None):
    """The audit's hole table (minute_holes.csv) plus the audit's folder name and last checked day.
    audit = an audit folder; None = the newest analysis/audit_<yyyy-mm-dd>[_b.._h] holding minute_holes.csv,
    run_info.json and report.txt (plain name < _b < _c ... _h for the same day). attrs: audit (the folder name),
    audit_folder (its path), last_checked_day (datetime.date: the newest Kite day the audit checked, read from its
    report.txt; missing -> BacktestRulesError, never guessed). A missing file or column, or an audit whose hole check
    did not run without errors or did not read every suspect day, an audit that is not
    valid (a store changed during its run) or that covered only some stocks -> BacktestRulesError with plain text."""
    if audit is None:
        folder = folder or config.equity_data_dir()
        found = audit_folders(folder)
        if not found:
            raise BacktestRulesError(
                f"No audit folder: none of {os.path.join(folder, 'analysis')}/audit_<YYYY-MM-DD>[_b.._h] holds "
                "minute_holes.csv, run_info.json and report.txt.")
        used = max(found, key=lambda x: (x[0], x[1]))[3]
    else:
        used = os.fspath(audit)
        if not os.path.isdir(used):
            raise BacktestRulesError(f"Audit folder not found: {used}.")
    holes_path, info_path, report_path = (os.path.join(used, x) for x in AUDIT_FILES)
    for path in (holes_path, info_path, report_path):
        if not os.path.isfile(path):
            raise BacktestRulesError(f"Missing audit file: {path}.")
    try:
        df = pd.read_csv(holes_path, dtype=str, keep_default_na=False)
    except Exception as e:
        raise BacktestRulesError(f"Cannot read {holes_path}: {e}") from None
    df.columns = [str(c).strip() for c in df.columns]
    missing = [c for c in am.HOLE_COLUMNS if c not in df.columns]
    if missing:
        raise BacktestRulesError(f"{holes_path}: missing column(s) {', '.join(missing)}.")
    try:
        df["date"] = [sm.as_date(x) for x in df["date"]]
    except (ValueError, TypeError):
        raise BacktestRulesError(f"{holes_path}: column date holds a value that is not YYYY-MM-DD.") from None
    df["longest_gap_min"] = pd.to_numeric(df["longest_gap_min"], errors="coerce")
    try:
        with open(info_path, encoding="utf-8") as fh:
            info = json.load(fh)
    except Exception as e:
        raise BacktestRulesError(f"Cannot read {info_path}: {e}") from None
    if not isinstance(info, dict):
        raise BacktestRulesError(f"{info_path}: expected a JSON object.")
    check = info.get("minute_holes")
    if not isinstance(check, dict) or check.get("ran") is not True or check.get("errors"):
        raise BacktestRulesError(f"{info_path}: the audit's hole check did not run without errors.")
    if (check.get("days") or {}).get("not_read"):
        raise BacktestRulesError(f"{info_path}: the audit's hole check ran out of time and did not read "
                                 f"{check['days']['not_read']} suspect days; run the audit again.")
    if info.get("stores_changed") or info.get("exit_code") == 2:
        raise BacktestRulesError(f"{info_path}: the audit is not valid (a store changed during its run); run it again.")
    stocks, last = _report_line(report_path)
    _refuse_partial(folder or config.equity_data_dir(), stocks, last, report_path)
    df.attrs["audit"] = os.path.basename(os.path.normpath(used))
    df.attrs["audit_folder"] = os.path.abspath(used)
    df.attrs["last_checked_day"] = last
    return df


# ---- rule 1: the day ----

def _closing_only(day, row):
    """The old-era F&O closing part 15:15-15:29 on 2026-08-03 .. 2026-12-04 is not a hole."""
    if not (am.ERA_FROM <= day <= am.ERA_TO):
        return False
    return (str(row.get("last_bar", "")).strip() == FO_LAST_BAR
            and str(row.get("longest_gap_from", "")).strip() == FO_GAP_FROM
            and _num(row.get("longest_gap_min")) == FO_CLOSING_GAP)


def _is_hole(day, row, hole_minutes):
    if MARKET_WIDE in _labels(row.get("label")):
        return False
    gap = _num(row.get("longest_gap_min"))
    if gap is None or gap < hole_minutes:
        return False
    return not _closing_only(day, row)


def day_rules(key, start, end, folder=None, audit=None, context=None, hole_minutes=HOLE_MINUTES):
    """One row per traded day of day_sources (guard on) from start to end: date, source, tradable, reasons,
    source_reason. tradable = reasons is empty. reasons is "|"-joined in this fixed order:
    NO_MINUTES (source NONE; day_sources' reason in source_reason), SPECIAL_SESSION (manual_special_sessions.csv),
    MARKET_WIDE (the audit has a MARKET_WIDE row on this date for any stock: closed for every stock, also a thin
    one), HOLE (this stock's audit row on this day, not MARKET_WIDE, longest_gap_min >= hole_minutes; except the
    old-era F&O closing part 15:15-15:29 with last_bar 15:14 and longest_gap_from 15:15 on 2026-08-03 ..
    2026-12-04), NO_TRADES (an audit row of this stock on this day has ALL_ZERO_VOLUME in its label), NOT_AUDITED
    (the day is later than the newest Kite day the audit checked, attrs["last_checked_day"] of load_audit).
    The labels CLOSING_AUCTION and SHORT_DAY alone never close a day. audit = an audit folder (None = newest) or a
    table from load_audit. A stock that trades little is not in the hole check at all: for such a stock only the
    volume limit protects. A symbol of several security_ids means the one that had it on start; only its days
    come back."""
    folder = folder or config.equity_data_dir()
    aud = audit if isinstance(audit, pd.DataFrame) else load_audit(folder, audit)
    last_checked = aud.attrs.get("last_checked_day") if getattr(aud, "attrs", None) is not None else None
    if last_checked is None:
        raise BacktestRulesError("The audit table has no last_checked_day; pass a table from load_audit or an "
                                 "audit folder.")
    ctx = context or mc.Context(folder)
    special = getattr(ctx, "special", None)
    special_days = set(special) if special is not None else set(ss.load_special_sessions(folder)["date"])
    if len(sm.lookup(key, folder)) > 1:
        key = _stock(key, folder, sm.as_date(start) if start else None)[0]
    days = mc.day_sources(key, start, end, folder=folder, context=ctx, guard=True)
    sid = days.attrs.get("security_id")
    if len(aud):
        mw = [MARKET_WIDE in _labels(x) for x in aud["label"]]
        market_wide_dates = set(aud.loc[mw, "date"])
        own = aud.loc[aud["security_id"] == sid]
    else:
        market_wide_dates, own = set(), aud
    by_day = {}
    for row in own.to_dict("records"):
        by_day.setdefault(row["date"], []).append(row)
    rows = []
    for r in days.loc[days["traded"].astype(bool)].itertuples(index=False):
        d, src = r.date, r.source
        reasons, source_reason = [], ""
        if src == mc.NONE:
            reasons.append(NO_MINUTES)
            source_reason = "" if r.reason is None or (isinstance(r.reason, float) and math.isnan(r.reason)) \
                else str(r.reason)
        if d in special_days:
            reasons.append(SPECIAL_SESSION)
        if d in market_wide_dates:
            reasons.append(MARKET_WIDE)
        audit_rows = by_day.get(d, [])
        if any(_is_hole(d, x, hole_minutes) for x in audit_rows):
            reasons.append(HOLE)
        if any(am.ALL_ZERO in _labels(x.get("label")) for x in audit_rows):
            reasons.append(NO_TRADES)
        if d > last_checked:
            reasons.append(NOT_AUDITED)
        rows.append({"date": d, "source": src, "tradable": not reasons, "reasons": "|".join(reasons),
                     "source_reason": source_reason})
    out = pd.DataFrame(rows, columns=RULE_COLUMNS)
    out.attrs["security_id"] = sid
    return out


# ---- rule 3: the volume limit ----

def _day_volumes(rows):
    """{date: volume} of the bhavcopy EQ / BE / BZ rows with volume > 0, summed per day."""
    if rows is None or not len(rows) or any(c not in rows for c in ("date", "series", "volume")):
        return {}
    vol = pd.to_numeric(rows["volume"], errors="coerce")
    ok = rows["series"].isin(mc.SERIES) & (vol > 0)
    if not ok.any():
        return {}
    out = {}
    for d, v in zip([sm.as_date(x) for x in rows.loc[ok, "date"]], vol[ok].to_numpy(float)):
        out[d] = out.get(d, 0.0) + float(v)
    return out


def volume_limit(key, day, share, folder=None):
    """The most shares one order may hold: share (0 < share <= 1, required) times the smaller of (a) the median
    NSE day volume of the 20 traded days BEFORE day and (b) the NSE volume of day itself, rounded down. Volume is
    the bhavcopy's EQ / BE / BZ volume, never minute bars. Shares before a split or bonus are converted with the
    app's adjustment table to the shares of day (an event with its ex-date after day is never used). Fewer than 20
    earlier traded days: 0 shares. A day that is not traded: 0 shares. Returns {"shares", "median_volume",
    "day_volume"} so a caller can see which volume was the limit. (b) is known only after the close: it limits a
    fill, it is never a signal."""
    if share is None or isinstance(share, bool):
        raise ValueError("share is required: a number with 0 < share <= 1")
    try:
        s = float(share)
    except (TypeError, ValueError):
        raise ValueError(f"share must be a number with 0 < share <= 1, got {share!r}") from None
    if not math.isfinite(s) or not (0 < s <= 1):
        raise ValueError(f"share must be a number with 0 < share <= 1, got {share!r}")
    folder = folder or config.equity_data_dir()
    d = sm.as_date(day)
    sid, _ = _stock(key, folder, d)
    vols = _day_volumes(sm.history(sid, None, d, folder))
    if d not in vols:
        return {"shares": 0, "median_volume": 0.0, "day_volume": 0.0}
    day_volume = float(vols[d])
    earlier = sorted(x for x in vols if x < d)[-VOLUME_DAYS:]
    if len(earlier) < VOLUME_DAYS:
        return {"shares": 0, "median_volume": 0.0, "day_volume": day_volume}
    periods = adj.load_factors(folder)["periods"]
    f_day = adj.lookup_factor(periods, sid, d)
    conv = [vols[x] * adj.lookup_factor(periods, sid, x) / f_day for x in earlier]
    median_volume = float(np.median(conv))
    shares = int(Decimal(str(share)) * Decimal(str(min(median_volume, day_volume))))
    return {"shares": shares, "median_volume": median_volume, "day_volume": day_volume}


# ---- rule 4: traded bars ----

def traded_bars(bars):
    """Only the bars with volume > 0."""
    if bars is None or not len(bars):
        return bars.iloc[0:0] if isinstance(bars, pd.DataFrame) else bars
    volume = pd.to_numeric(bars["volume"], errors="coerce")
    return bars.loc[volume > 0]


def traded_minutes(bars):
    """Per day (a pandas Series indexed by datetime.date, name traded_minutes) the number of bars with volume > 0."""
    b = traded_bars(bars)
    if b is None or not len(b):
        return pd.Series(dtype="int64", name="traded_minutes")
    days = pd.to_datetime(b["ts"]).dt.date
    return days.groupby(days).size().rename("traded_minutes")


# ---- rule 5: the fill price ----

def fill_price(bars, ts, side):
    """The price of an order decided at the end of minute ts, on side BUY or SELL. Only bars with volume > 0, only
    later than ts (never minute ts itself), only the same day: of the first two of them BUY takes the higher close and
    SELL the lower close. A ts without a time zone is IST. Returns (price, the time of the second bar), or None when
    fewer than two fill bars exist."""
    side = str(side).upper()
    if side not in ("BUY", "SELL"):
        raise ValueError(f"side must be BUY or SELL, got {side!r}")
    t = pd.Timestamp(ts)
    b = traded_bars(bars)
    if b is None or not len(b):
        return None
    bt = pd.to_datetime(b["ts"])
    if (t.tzinfo is None) != (bt.dt.tz is None):         # the loaders' bars carry the IST zone; a plain ts is IST
        t = t.tz_localize(bt.dt.tz) if t.tzinfo is None else t.tz_convert(IST).tz_localize(None)
    elif t.tzinfo is not None:
        t = t.tz_convert(bt.dt.tz)
    keep = (bt > t) & (bt.dt.date == t.date()) & (pd.to_numeric(b["close"], errors="coerce") > 0)
    b = b.loc[keep].assign(_ts=bt.loc[keep])
    if len(b) < 2:
        return None
    b = b.sort_values("_ts", kind="stable").head(2)
    c1, c2 = (float(x) for x in pd.to_numeric(b["close"], errors="coerce").to_numpy()[:2])
    price = max(c1, c2) if side == "BUY" else min(c1, c2)
    return price, pd.Timestamp(b["_ts"].iloc[1])


# ---- rule 6: since when ----

def known_since(key, folder=None):
    """The stock's first NSE date (its first bhavcopy appearance in the security master) and the text "first NSE
    date, not the age of the company": the date says when the stock first appeared on NSE, not how old the company
    is. A symbol of several security_ids needs the security_id (BacktestRulesError)."""
    folder = folder or config.equity_data_dir()
    sid, m = _stock(key, folder)
    row = m["securities"][m["securities"]["security_id"] == sid].iloc[0]
    return {"security_id": sid, "symbol": row.get("last_symbol", ""), "first_date": sm.as_date(row["first_date"]),
            "note": KNOWN_SINCE_NOTE}


# ---- rule 7: the held value ----

def _closes(rows):
    """{date: close} of the raw NSE closes > 0 (the highest volume row of a day when there are several)."""
    if rows is None or not len(rows) or any(c not in rows for c in ("date", "close")):
        return {}
    close = pd.to_numeric(rows["close"], errors="coerce")
    vol = pd.to_numeric(rows["volume"], errors="coerce").fillna(0.0) if "volume" in rows \
        else pd.Series(0.0, index=rows.index)
    ok = close.notna() & (close > 0)
    out, best = {}, {}
    for d, c, v in zip([sm.as_date(x) for x in rows.loc[ok, "date"]], close[ok].to_numpy(float),
                       vol[ok].to_numpy(float)):
        if d not in out or v > best[d]:
            out[d], best[d] = float(c), float(v)
    return out


def held_value(key, day, folder=None):
    """The value of one held share on day: the raw NSE close of day ("DAY") when there is one; else the last NSE
    close before it ("LAST_KNOWN", converted to the shares of day when a split or bonus has its ex-date after that
    close and up to day); after the last day of a stock in the exit list exit_values.exit_value decides ("EXIT"). A
    position is therefore valued also on a closed day. Returns {"security_id", "date", "price", "source", "as_of",
    "value"}. An unknown stock raises the master's KeyError."""
    folder = folder or config.equity_data_dir()
    d = sm.as_date(day)
    sid, _ = _stock(key, folder, d)
    exit_row = None
    try:
        exit_row = ev.exit_value(sid, folder)
    except KeyError:
        exit_row = None
    if exit_row is not None:
        last = sm.as_date(exit_row["last_date"])
        if d > last:
            return {"security_id": sid, "date": d, "price": exit_row.get("price"), "source": "EXIT",
                    "as_of": last, "value": exit_row.get("value")}
    closes = _closes(sm.history(sid, None, d, folder))
    if d in closes:
        return {"security_id": sid, "date": d, "price": closes[d], "source": "DAY", "as_of": d, "value": None}
    earlier = [x for x in closes if x < d]
    if earlier:
        last = max(earlier)
        periods = adj.load_factors(folder)["periods"]
        f = adj.lookup_factor(periods, sid, last) / adj.lookup_factor(periods, sid, d)
        return {"security_id": sid, "date": d, "price": closes[last] / f, "source": "LAST_KNOWN", "as_of": last,
                "value": None}
    return {"security_id": sid, "date": d, "price": None, "source": "NONE", "as_of": None, "value": None}


# ---- the command (read only; summary writes only into a new output folder) ----

def summary(folder=None, out=None, audit=None, log=print):
    """For every STOCK security: write summary.csv (reason, stock-days, stocks) and closed_days.csv (security_id,
    symbol, date, source, reasons) into a new folder out (it must not exist). Read only otherwise; refuses like
    minute_combined report while a store is being written, also when a writer came and went during the run. Returns
    0 done, 2 refused."""
    folder = folder or config.equity_data_dir()
    if not out:
        raise BacktestRulesError("summary needs an output folder (--out DIR).")
    if os.path.exists(out):
        log(f"Refused: {out} exists (each run writes a new folder; pass --out).")
        return 2
    lines = mc.busy(folder)
    if lines:
        for x in lines:
            log(f"Refused: {x}; run after it ends.")
        return 2
    before = {p: mc._mtime(p) for p in mc.lock_paths(folder).values()}
    try:
        mp.check_inputs(folder)
    except mp.MinutePlanError as e:
        log(f"Refused: {e}")
        return 2
    aud = load_audit(folder, audit)
    master = sm.load_master(folder)
    secs = master["securities"]
    symbol = dict(zip(secs["security_id"], secs["last_symbol"]))
    ids = sorted(secs.loc[secs["instrument_kind"] == "STOCK", "security_id"])
    ctx = mc.Context(folder)
    closed = []
    for sid in ids:
        try:
            t = day_rules(sid, None, None, folder=folder, audit=aud, context=ctx)
        except ms.NoMinuteData:
            continue
        for r in t.itertuples(index=False):
            if not bool(r.tradable):
                closed.append({"security_id": sid, "symbol": symbol.get(sid, ""), "date": r.date,
                               "source": r.source, "reasons": r.reasons})
    lines = mc.busy(folder) + [f"a store was written during the run: {p}" for p, t in before.items()
                               if mc._mtime(p) != t]
    if lines:
        for x in lines:
            log(f"Refused: {x}; run again after it ends.")
        return 2
    counts, stocks = Counter(), {}
    for r in closed:
        for reason in _labels(r["reasons"]):
            counts[reason] += 1
            stocks.setdefault(reason, set()).add(r["security_id"])
    summ = pd.DataFrame([{"reason": k, "stock-days": counts[k], "stocks": len(stocks[k])}
                         for k in sorted(counts)], columns=SUMMARY_COLUMNS)
    cdf = pd.DataFrame(closed, columns=CLOSED_COLUMNS)
    if len(cdf):
        cdf["date"] = [str(x) for x in cdf["date"]]
    os.makedirs(out)
    sm.write_csv(summ, os.path.join(out, "summary.csv"))
    sm.write_csv(cdf, os.path.join(out, "closed_days.csv"))
    log(f"written: {out}")
    return 0


def main(argv=None):
    p = argparse.ArgumentParser(prog="python -m backfill.equity.backtest_rules",
                                description="Backtest rules, part 1 (read only).")
    sub = p.add_subparsers(dest="cmd", required=True)
    d = sub.add_parser("day", help="print the rule row of one stock on one day")
    d.add_argument("symbol")
    d.add_argument("date")
    d.add_argument("--folder", help="equity data folder (absolute; default EQUITY_DATA_DIR)")
    d.add_argument("--audit", help="audit folder (absolute; default the newest audit)")
    s = sub.add_parser("summary", help="write summary.csv and closed_days.csv into a new folder")
    s.add_argument("--out", required=True, help="new output folder (must not exist)")
    s.add_argument("--folder", help="equity data folder (absolute; default EQUITY_DATA_DIR)")
    s.add_argument("--audit", help="audit folder (absolute; default the newest audit)")
    a = p.parse_args(argv)
    if a.folder and not os.path.isabs(a.folder):
        p.error("--folder must be absolute")
    if a.audit and not os.path.isabs(a.audit):
        p.error("--audit must be absolute")
    try:
        if a.cmd == "day":
            day = sm.as_date(a.date)
            t = day_rules(a.symbol, day, day, folder=a.folder, audit=a.audit)
            if not len(t):
                print(f"No traded day for {a.symbol} on {day}.")
                return 0
            r = t.iloc[0]
            print(f"date={r['date']} source={r['source']} tradable={bool(r['tradable'])} reasons={r['reasons']} "
                  f"source_reason={r['source_reason']}")
            return 0
        return summary(a.folder, a.out, a.audit)
    except (BacktestRulesError, mp.MinutePlanError, ms.NoMinuteData, KeyError, ValueError) as e:
        print(f"Not run: {e}")
        return 2


if __name__ == "__main__":
    sys.exit(main())
