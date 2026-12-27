"""Minute holes of the data audit (#252; rule D297, which replaced D264; point 127): holes INSIDE a stored stock-day.
A flag only.

For every traded day the combined loader takes from Kite or ICICI (minute_combined day table, source KITE / ICICI),
of a stock whose usual day misses <= 5 minutes (usual, below), the day's minutes are compared with the expected
session window:

    window        a special-sessions calendar day: its start .. end - 1 minute (end is exclusive in the file);
                  else 09:15-15:29 (375 bars). An old-era F&O stock (its median Kite last_bar over 2026-08-03 ..
                  2026-12-04 <= 15:14) ends at 15:14 on the days of that era (360 bars). From 2026-12-07 every stock
                  runs to 15:29 again.
    usual         the median of the missing minutes (window - bars) of the stock's 20 earlier loaded non-calendar
                  days, each against its own window; fewer than 20 such days -> not checked (IPO days too)
    checked day   usual <= 5 (GATE_USUAL)
    step 1        days.parquet only (bars = minute_rows, ICICI minus bars_outside; first_bar / last_bar), one numpy
                  pass per stock: suspect when the first bar is >= 15 minutes after the start, or the last bar >= 15
                  minutes before the end, or the day has bars but no volume, or missing minutes > usual + 30
    thin day      a suspect day whose bhavcopy trades (EQ / BE / BZ, summed per stock-day) are below the window's
                  minutes is skipped: the stock simply traded little (counted; a day without a bhavcopy row is
                  never skipped, counted)
    MARKET_WIDE   a date with >= 70 % of its checked stocks suspect (before the thin rule) and >= 50 checked stocks:
                  its suspect rows get the label MARKET_WIDE, no step 2, and are not counted as stock holes
    step 2        the other suspect days only: the day's stored bars (minute_store.clean_bars), only minutes inside
                  the window, and the runs of missing minutes (no bar at all; a zero-volume bar is a bar), edges
                  included

Labels (joined with |): LATE_START, EARLY_END, INSIDE_GAP (a missing run of >= 15 minutes at the start, at the end,
inside), SHORT_DAY (missing minutes > usual + 15 without one run >= 15; a step-2 label only), ALL_ZERO_VOLUME (bars,
none traded), MARKET_WIDE. The longest run without a TRADED bar and the bhavcopy trades are evidence only. Reads the
two days.parquet files, the bhavcopy year files and the year files of the step-2 days. stock() runs step 1; finish()
(once, after every stock) decides MARKET_WIDE and runs step 2. Never raises: an error becomes a note line. Never
changes a gap, a reason, a kind, the VERDICT or the exit code of the audit. docs/dev/data_audit.md."""
import os
import time
from collections import Counter
from datetime import date

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
from numpy.lib.stride_tricks import sliding_window_view

from backfill.equity import icici_store as st
from backfill.equity import minute_combined as mc
from backfill.equity import minute_plan as mp
from backfill.equity import minute_store as ms
from backfill.equity import security_master as sm

PREVIOUS = 20                          # earlier loaded non-calendar days that set the stock's usual
GATE_USUAL = 5                         # usual missing minutes of a checked stock (D297)
COUNT_T = 30                           # step-1 count trigger: missing > usual + 30 (D297)
GAP_MIN = 15                           # minutes (D264)
MW_SHARE = 0.70                        # MARKET_WIDE: suspect / checked on the date (D297)
MW_MIN_STOCKS = 50                     # ... with at least this many checked stocks (Mouli, 13 Dec option a)
DAY_FROM, DAY_TO = 9 * 60 + 15, 15 * 60 + 29
FO_END = 15 * 60 + 14                  # F&O stocks' last continuous minute 2026-08-03 .. 2026-12-04 (point 127)
ERA_FROM, ERA_TO = date(2026, 8, 3), date(2026, 12, 4)
STEP2_LIMIT = 300.0                    # seconds of step 2 in one run; later suspect days are counted, not read
LATE_START, EARLY_END, INSIDE_GAP, SHORT_DAY, ALL_ZERO, MARKET_WIDE = (
    "LATE_START", "EARLY_END", "INSIDE_GAP", "SHORT_DAY", "ALL_ZERO_VOLUME", "MARKET_WIDE")
LABELS = (LATE_START, EARLY_END, INSIDE_GAP, SHORT_DAY, ALL_ZERO, MARKET_WIDE)
KITE_COLUMNS = ["date", "minute_rows", "minute_volume", "first_bar", "last_bar", "check"]
ICICI_COLUMNS = KITE_COLUMNS + ["bars_outside"]
HOLE_COLUMNS = ["security_id", "symbol", "date", "source", "session_kind", "expected_from", "expected_to",
                "expected_bars", "bars", "traded_bars", "bhav_trades", "normal_bars", "first_bar", "last_bar",
                "longest_gap_from", "longest_gap_to", "longest_gap_min", "longest_traded_gap_min", "label", "evidence"]
SUMMARY_COLUMNS = ["label", "days", "stocks", "calendar_days"]
_EPOCH = np.datetime64("1970-01-01", "D")


# ---- pure helpers ----

def hm(x):
    """Minutes of the day of 'HH:MM', or None (blank, NaN, bad)."""
    if x is None or (isinstance(x, float) and np.isnan(x)):
        return None
    s = str(x).strip()
    if len(s) < 5 or s[2] != ":":
        return None
    try:
        return int(s[:2]) * 60 + int(s[3:5])
    except ValueError:
        return None


def hm_vec(values):
    """Minutes of the day of 'HH:MM' values as a float array (NaN for blank / bad), from the code points."""
    a = np.asarray(list(values) if not isinstance(values, np.ndarray) else values, dtype=object)
    if not len(a):
        return np.zeros(0)
    s = a.astype(str).astype("U5")
    c = s.view(np.uint32).reshape(len(s), 5).astype(np.int64)
    dig = c[:, [0, 1, 3, 4]] - 48
    ok = (c[:, 2] == 58) & np.all((dig >= 0) & (dig <= 9), axis=1)
    out = np.full(len(s), np.nan)
    out[ok] = (dig[ok, 0] * 10 + dig[ok, 1]) * 60 + dig[ok, 2] * 10 + dig[ok, 3]
    return out


def day_numbers(dates):
    """Days since 1970-01-01 of datetime.date values (int64 array)."""
    d = list(dates)
    if not d:
        return np.zeros(0, np.int64)
    return (np.array(d, dtype="datetime64[D]") - _EPOCH).astype(np.int64)


def fmt(m):
    return "" if m is None else f"{int(m) // 60:02d}:{int(m) % 60:02d}"


def norm_breaks(breaks):
    """{date: (break_start minute, break_end minute)} with date keys (a str / Timestamp key is converted)."""
    out = {}
    for k, v in (breaks or {}).items():
        if isinstance(k, str):
            k = date.fromisoformat(k)
        elif not isinstance(k, date):
            k = pd.Timestamp(k).date()
        elif type(k) is not date:
            k = k.date()
        out[k] = (int(v[0]), int(v[1]))
    return out


def break_in(day, breaks, start, end):
    """The break (start, end) of day clipped to the window start..end inclusive, or None."""
    brk = (breaks or {}).get(day)
    if not brk:
        return None
    lo, hi = max(int(brk[0]), int(start)), min(int(brk[1]), int(end) + 1)
    return (lo, hi) if hi > lo else None


def calendar_windows(cal):
    """{date: (kind, start minute or None, end minute (exclusive) or None)} of the special-sessions frame; a frame
    without start / end columns gives None times (those days are not checked)."""
    out = {}
    if cal is None or not len(cal):
        return out
    starts = cal["start"] if "start" in cal else [None] * len(cal)
    ends = cal["end"] if "end" in cal else [None] * len(cal)
    kinds = cal["kind"] if "kind" in cal else [""] * len(cal)
    for d, k, a, b in zip(cal["date"], kinds, starts, ends):
        out[pd.Timestamp(d).date() if not isinstance(d, date) else d] = (str(k), hm(a), hm(b))
    return out


def expected_window(day, cal_row=None, old_era_fo=False):
    """(start, end, n_bars, kind) of the session of one stock-day, minutes of the day, end inclusive; None when the
    calendar row has no times. cal_row = (kind, start, end exclusive) of calendar_windows; old_era_fo: the stock ends
    at 15:14 on the days 2026-08-03 .. 2026-12-04."""
    fo = bool(old_era_fo) and ERA_FROM <= day <= ERA_TO
    if cal_row is not None:
        kind, a, b = cal_row
        if a is None or b is None:
            return None
        end = min(b - 1, FO_END) if fo else b - 1
        if end < a:
            return None
        return a, end, end - a + 1, kind
    end = FO_END if fo else DAY_TO
    return DAY_FROM, end, end - DAY_FROM + 1, ""


ERA_FROM_N, ERA_TO_N = int(day_numbers([ERA_FROM])[0]), int(day_numbers([ERA_TO])[0])


def is_old_era_fo(dates, last_bars, calendar=()):
    """True when the median last bar of the stock's days 2026-08-03 .. 2026-12-04 (calendar days left out) is at or
    before 15:14 (the F&O stocks' end of continuous trading in that era; fo_list's zips cover only part of it)."""
    dn = day_numbers(dates)
    if not len(dn):
        return False
    cal = day_numbers(list(calendar)) if len(calendar) else np.zeros(0, np.int64)
    era = (dn >= ERA_FROM_N) & (dn <= ERA_TO_N) & ~np.isin(dn, cal)
    if not era.any():
        return False
    lb = hm_vec(np.asarray(list(last_bars), dtype=object)[era])
    lb = lb[~np.isnan(lb)]
    return bool(len(lb)) and float(np.median(lb)) <= FO_END


def runs(minutes, start, end, brk=None):
    """Missing-minute runs of a day: minutes = present minutes inside start..end. Returns (lead, tail, inner, longest)
    where lead / tail = missing minutes before the first / after the last present minute, inner = the longest run
    between two present minutes and longest = (from, to, length) of the longest run of all three (to = the first
    present minute after it, or end + 1; (None, None, 0) when nothing is missing). brk = (break_start, break_end)
    minutes (end exclusive): the break minutes are not expected; a run before and after the break counts as one run
    of the missing allowed minutes and a stored bar inside the break does not count as present."""
    start, end = int(start), int(end)
    p = np.unique(np.asarray(minutes, dtype=int))
    p = p[(p >= start) & (p <= end)]
    b = break_in(None, {None: brk} if brk else {}, start, end)
    if b is None:
        if not len(p):
            n = end - start + 1
            return n, n, 0, (start, end + 1, n)
        lead, tail = int(p[0] - start), int(end - p[-1])
        best = (None, None, 0)
        if lead:
            best = (start, int(p[0]), lead)
        inner = 0
        if len(p) > 1:
            gaps = np.diff(p) - 1
            i = int(np.argmax(gaps))
            inner = int(gaps[i])
            if inner > best[2]:
                best = (int(p[i] + 1), int(p[i + 1]), inner)
        if tail > best[2]:
            best = (int(p[-1] + 1), end + 1, tail)
        return lead, tail, inner, best
    lo, hi = b
    blen = hi - lo
    n = end - start + 1 - blen
    allowed = p[(p < lo) | (p >= hi)]
    idx = np.unique(np.where(allowed < lo, allowed - start, allowed - start - blen))
    if not len(idx):
        return n, n, 0, (start, end + 1, n)

    def to_min(j):
        return int(j + start if j < lo - start else j + start + blen)

    lead, tail = int(idx[0]), int(n - 1 - idx[-1])
    best = (None, None, 0)
    if lead:
        best = (start, to_min(idx[0]), lead)
    inner = 0
    if len(idx) > 1:
        gaps = np.diff(idx) - 1
        i = int(np.argmax(gaps))
        inner = int(gaps[i])
        if inner > best[2]:
            best = (to_min(idx[i] + 1), to_min(idx[i + 1]), inner)
    if tail > best[2]:
        best = (to_min(idx[-1] + 1), end + 1, tail)
    return lead, tail, inner, best


def labels(lead, tail, inner, short, all_zero):
    out = []
    if lead >= GAP_MIN:
        out.append(LATE_START)
    if tail >= GAP_MIN:
        out.append(EARLY_END)
    if inner >= GAP_MIN:
        out.append(INSIDE_GAP)
    if short and not out:
        out.append(SHORT_DAY)
    if all_zero:
        out.append(ALL_ZERO)
    return out


# ---- step 1 (numpy, one stock) ----

def _side_arrays(df, icici):
    """(sorted day numbers, {column: array}) of one days.parquet frame, the last row per date; None when empty."""
    if df is None or not len(df):
        return None
    dn = day_numbers(df["date"])
    order = np.argsort(dn, kind="stable")
    s = dn[order]
    last = np.r_[s[1:] != s[:-1], True]
    sel = order[last]

    def num(c, fill):
        if c not in df:
            return np.full(len(sel), fill, float)
        return pd.to_numeric(df[c], errors="coerce").to_numpy(float)[sel]

    rows = np.nan_to_num(num("minute_rows", 0), nan=0).astype(np.int64)
    out = np.nan_to_num(num("bars_outside", 0), nan=0).astype(np.int64) if icici else np.zeros(len(sel), np.int64)
    return s[last], {"rows": rows, "out": out, "vol": num("minute_volume", np.nan),
                     "first": hm_vec(df["first_bar"].to_numpy(object)[sel]) if "first_bar" in df
                     else np.full(len(sel), np.nan),
                     "last": hm_vec(df["last_bar"].to_numpy(object)[sel]) if "last_bar" in df
                     else np.full(len(sel), np.nan),
                     "lab": (df["check"].to_numpy(object)[sel] if "check" in df else np.full(len(sel), "", object))}


def _prev20(values, hist):
    """For each row: the median of `values` over the last PREVIOUS non-calendar rows (hist) before it; NaN when there
    are fewer than PREVIOUS."""
    out = np.full(len(values), np.nan)
    hp = np.flatnonzero(hist)
    if len(hp) < PREVIOUS:
        return out
    med = np.median(sliding_window_view(values[hp].astype(float), PREVIOUS), axis=1)   # med[j]: hist rows j..j+19
    k = np.searchsorted(hp, np.arange(len(values)), side="left") - 1                    # last hist row before i
    ok = k >= PREVIOUS - 1
    out[ok] = med[k[ok] - (PREVIOUS - 1)]
    return out


def step1(t, sides, cal, fo, breaks=None):
    """Step 1 of one stock, one numpy pass. t = the stock's loaded traded days in date order (date, source,
    day_flags); sides = {KITE / ICICI: its days.parquet frame or None}; cal = calendar_windows; fo = old-era F&O stock;
    breaks = {date: (break_start minute, break_end minute)} (load_breaks format; None = no breaks).
    Returns a dict of arrays, one entry per day that has a days.parquet row and a window (date, dn, source, start,
    end, n, kind, bars, rows, vol, first, last, normal, usual, late, early, zero, checked, suspect, flags, fo_era) and
    the counts no_days_row / no_times. normal / usual = median bars / missing minutes of the 20 earlier non-calendar
    days (NaN with fewer)."""
    dates = list(t["date"])
    breaks = norm_breaks(breaks)
    dn = day_numbers(dates)
    nt = len(dates)
    src = t["source"].to_numpy(object)
    flags = (t["day_flags"].fillna("").astype(str).to_numpy(object) if "day_flags" in t
             else np.full(nt, "", object))
    rows, out = np.zeros(nt, np.int64), np.zeros(nt, np.int64)
    vol, first, last = np.full(nt, np.nan), np.full(nt, np.nan), np.full(nt, np.nan)
    lab = np.full(nt, "", object)
    have = np.zeros(nt, bool)
    for name, icici in ((mc.KITE, False), (mc.ICICI, True)):
        m = src == name
        side = _side_arrays(sides.get(name), icici) if m.any() else None
        if side is None:
            continue
        keys, cols = side
        pos = np.searchsorted(keys, dn[m])
        pc = np.minimum(pos, len(keys) - 1)
        hit = (pos < len(keys)) & (keys[pc] == dn[m])
        idx, p = np.flatnonzero(m)[hit], pc[hit]
        rows[idx], out[idx], vol[idx] = cols["rows"][p], cols["out"][p], cols["vol"][p]
        first[idx], last[idx], lab[idx] = cols["first"][p], cols["last"][p], cols["lab"][p]
        have[idx] = True
    no_days_row = int((~have).sum())
    era = bool(fo) & (dn >= ERA_FROM_N) & (dn <= ERA_TO_N)
    start = np.full(nt, DAY_FROM, np.int64)
    end = np.where(era, FO_END, DAY_TO).astype(np.int64)
    kind = np.full(nt, "", object)
    blo = np.full(nt, -1, np.int64)
    bhi = np.full(nt, -1, np.int64)
    iscal = np.zeros(nt, bool)
    keep = have.copy()
    no_times = 0
    if cal:
        for i in np.flatnonzero(have & np.isin(dn, day_numbers(list(cal)))):
            iscal[i] = True
            w = expected_window(dates[i], cal[dates[i]], fo)
            if w is None:
                keep[i] = False
                no_times += 1
            else:
                start[i], end[i], _, kind[i] = w
                b = break_in(dates[i], breaks, start[i], end[i])
                if b is not None:
                    blo[i], bhi[i] = b
    k = np.flatnonzero(keep)
    bars = (rows - out)[k].astype(float)
    start, end, kind, iscal, era = start[k], end[k], kind[k], iscal[k], era[k]
    blo, bhi = blo[k], bhi[k]
    has_break = bhi > blo
    n = (end - start + 1 - np.where(has_break, bhi - blo, 0)).astype(float)
    deficit = n - bars
    hist = ~iscal
    normal, usual = _prev20(bars, hist), _prev20(deficit, hist)
    f, l_, v = first[k], last[k], vol[k]
    with np.errstate(invalid="ignore"):
        checked = usual <= GATE_USUAL
        late = ~np.isnan(f) & (f >= start) & (f - start >= GAP_MIN)
        early = ~np.isnan(l_) & (l_ <= end) & (end - l_ >= GAP_MIN)
        zero = (rows[k] > 0) & np.isfinite(v) & (v == 0)
        count = (deficit > usual + COUNT_T) | (has_break & (deficit >= usual + GAP_MIN))
    for i in np.flatnonzero(has_break):
        s0, e0, lo, hi = int(start[i]), int(end[i]), int(blo[i]), int(bhi[i])
        if not np.isnan(f[i]) and s0 <= f[i] <= e0:
            lead = int(f[i] - s0) - max(0, min(int(f[i]), hi) - lo)
            late[i] = lead >= GAP_MIN
        if not np.isnan(l_[i]) and s0 <= l_[i] <= e0:
            tail = int(e0 - l_[i]) - max(0, min(e0 + 1, hi) - max(int(l_[i]) + 1, lo))
            early[i] = tail >= GAP_MIN
    fl = np.array([a or (b if isinstance(b, str) else "") for a, b in zip(flags[k], lab[k])], dtype=object)
    return {"date": [dates[i] for i in k], "dn": dn[k], "source": src[k], "start": start, "end": end,
            "n": n.astype(np.int64), "kind": kind, "bars": bars.astype(np.int64), "rows": rows[k], "vol": v,
            "first": f, "last": l_, "normal": normal, "usual": usual, "late": late, "early": early, "zero": zero,
            "checked": checked, "suspect": checked & (late | early | zero | count), "flags": fl, "fo_era": era,
            "no_days_row": no_days_row, "no_times": no_times}


# ---- bhavcopy trades ----

def read_trades(folder, owner=None):
    """{security_id: (sorted day numbers, trades)} from the bhavcopy year files: EQ / BE / BZ rows with volume > 0,
    ISIN -> owner, trades summed per stock-day (the audit_prices.read_last pattern)."""
    files = sm.year_files(mp.store_dir(folder))
    if not files:
        raise FileNotFoundError(f"no bhavcopy year files in {mp.store_dir(folder)}")
    owner = owner if owner is not None else sm.load_master(folder)["isin_owner"]
    parts = []
    for f in files:
        x = pq.read_table(f, columns=["date", "isin", "series", "volume", "trades"],
                          filters=[("series", "in", list(mc.SERIES)), ("volume", ">", 0)]).to_pandas()
        x["security_id"] = x["isin"].map(owner)
        parts.append(x.loc[x["security_id"].notna(), ["security_id", "date", "trades"]])
    return trades_index(pd.concat(parts, ignore_index=True))


def trades_index(df):
    """{security_id: (sorted day numbers, trades)} of a frame security_id / date / trades (summed per stock-day)."""
    if df is None or not len(df):
        return {}
    d = df.copy()
    d["dn"] = day_numbers([pd.Timestamp(x).date() for x in d["date"]])
    d["trades"] = pd.to_numeric(d["trades"], errors="coerce")
    d = d.groupby(["security_id", "dn"], as_index=False)["trades"].sum(min_count=1)
    return {s: (g["dn"].to_numpy(np.int64), g["trades"].to_numpy(float)) for s, g in d.groupby("security_id")}


def _lookup(index, sid, dn):
    """The bhavcopy trades of stock sid on day number dn, or None."""
    x = index.get(sid)
    if x is None:
        return None
    keys, vals = x
    i = int(np.searchsorted(keys, dn))
    if i < len(keys) and keys[i] == dn and np.isfinite(vals[i]):
        return float(vals[i])
    return None


# ---- the check ----

class HoleCheck:
    """Built once per audit run; .stock(sid, table) per stock (step 1, never raises); .finish() once after every
    stock (MARKET_WIDE, thin days, step 2); .frame() / .summary() / .info() / .report_lines() at the end.
    trades: a frame security_id / date / trades instead of reading the bhavcopy (tests)."""

    def __init__(self, folder, calendar=None, symbols=None, log=print, trades=None, breaks=None):
        self.folder, self.symbols, self.log = folder, symbols or {}, log
        self.cal = calendar_windows(calendar)
        self.breaks = norm_breaks(breaks)
        self.rows, self.notes = [], []
        self.stocks = Counter()            # checked / fewer_days / not_full
        self.days = Counter()              # checked / suspect / thin / no_bhav / market_wide / read / not_read / ...
        self.checked_src = Counter()
        self.by_date = Counter()           # day number -> checked stocks
        self.sus_by_date = Counter()       # day number -> suspect stocks (step 1, before the thin rule)
        self.suspects = []
        self.mw = {}
        self.errors = 0
        self.t1 = self.t2 = self.t_trades = 0.0
        self.finished = False
        t0 = time.perf_counter()
        try:
            self.trades = trades_index(trades) if trades is not None else read_trades(folder)
        except Exception as e:
            self.trades = None
            self.notes.append(f"bhavcopy trades not read ({type(e).__name__}: {e}): the thin-day rule is off")
        self.t_trades = time.perf_counter() - t0

    def stock(self, sid, table):
        """Step 1 of one stock; its suspect days wait for finish(). Never raises."""
        if table is None or not len(table):
            return
        try:
            t0 = time.perf_counter()
            t = table[table["traded"].astype(bool) & table["source"].isin([mc.KITE, mc.ICICI])]
            if len(t) <= PREVIOUS:
                self.stocks["fewer_days"] += 1
                return
            kite = icici = None
            if (t["source"] == mc.KITE).any():
                kite = mc.read_side(ms.stock_dir(self.folder, sid), KITE_COLUMNS)
            if (t["source"] == mc.ICICI).any():
                icici = mc.read_side(st.stock_dir(self.folder, sid), ICICI_COLUMNS)
            fo = bool(kite is not None and len(kite) and is_old_era_fo(
                kite["date"], kite["last_bar"] if "last_bar" in kite else [None] * len(kite), self.cal))
            r = step1(t, {mc.KITE: kite, mc.ICICI: icici}, self.cal, fo, self.breaks)
            self.days["no_days_row"] += r["no_days_row"]
            self.days["no_times"] += r["no_times"]
            chk, sus = r["checked"], r["suspect"]
            self.days["checked"] += int(chk.sum())
            self.days["suspect"] += int(sus.sum())
            for s_, c in Counter(r["source"][chk]).items():
                self.checked_src[s_] += c
            self.by_date.update(r["dn"][chk].tolist())
            self.sus_by_date.update(r["dn"][sus].tolist())
            for i in np.flatnonzero(sus):
                self.suspects.append((sid, r["date"][i], int(r["dn"][i]), r["source"][i],
                                      (int(r["start"][i]), int(r["end"][i]), int(r["n"][i]), r["kind"][i]),
                                      float(r["normal"][i]), float(r["usual"][i]), r["flags"][i], bool(r["fo_era"][i]),
                                      int(r["bars"][i]), r["first"][i], r["last"][i]))
            self.stocks["checked" if chk.any() else ("not_full" if (~np.isnan(r["usual"])).any()
                                                     else "fewer_days")] += 1
            self.t1 += time.perf_counter() - t0
        except Exception as e:
            self._fail(sid, e)

    def _fail(self, sid, e):
        self.errors += 1
        if self.errors <= 20:
            self.notes.append(f"{sid}: minute-hole check failed ({type(e).__name__}: {e})")

    def finish(self):
        """MARKET_WIDE dates, thin days, then step 2 for the rest (once; never raises)."""
        if self.finished:
            return
        self.finished = True
        try:
            self.mw = {dn: (self.sus_by_date[dn] / c, c) for dn, c in self.by_date.items()
                       if c >= MW_MIN_STOCKS and self.sus_by_date[dn] / c >= MW_SHARE}
            mw_bars = {}
            todo = {}
            for x in self.suspects:
                sid, d, dn, src, (s, e, n, kind), normal, usual, flags, fo, bars, first, last = x
                if dn in self.mw:
                    mw_bars.setdefault(dn, []).append((first, last))
                tr = _lookup(self.trades, sid, dn) if self.trades is not None else None
                if self.trades is not None and tr is None:
                    self.days["no_bhav"] += 1
                if tr is not None and tr < n:
                    self.days["thin"] += 1
                    continue
                if dn in self.mw:
                    self.days["market_wide"] += 1
                    share, c = self.mw[dn]
                    ev = [f"market-wide date: {share:.0%} of {c:,} checked stocks suspect", f"usual missing {usual:g} min"]
                    brk = break_in(d, self.breaks, s, e)
                    if brk is not None:
                        ev.append(f"break {fmt(brk[0])}-{fmt(brk[1])}")
                    self.rows.append(self._row(sid, d, src, (s, e, n, kind), normal, tr, {
                        "bars": bars, "traded_bars": "", "first_bar": fmt(None if np.isnan(first) else first),
                        "last_bar": fmt(None if np.isnan(last) else last), "longest_gap_from": "",
                        "longest_gap_to": "", "longest_gap_min": "", "longest_traded_gap_min": "",
                        "label": MARKET_WIDE}, ev))
                    continue
                todo.setdefault(sid, []).append(x + (tr,))
            self.mw_bars = mw_bars
            for sid, xs in todo.items():
                try:
                    self._step2(sid, xs)
                except Exception as e:
                    self._fail(sid, e)
        except Exception as e:
            self.errors += 1
            self.notes.append(f"minute-hole finish failed ({type(e).__name__}: {e})")

    def _row(self, sid, d, src, w, normal, tr, vals, ev):
        s, e, n, kind = w
        r = {"security_id": sid, "symbol": self.symbols.get(sid, ""), "date": d, "source": src, "session_kind": kind,
             "expected_from": fmt(s), "expected_to": fmt(e), "expected_bars": n, "bhav_trades":
             "" if tr is None else int(tr), "normal_bars": normal, "evidence": "; ".join(ev)}
        r.update(vals)
        return r

    def _step2(self, sid, xs):
        if self.t2 >= STEP2_LIMIT:
            self.days["not_read"] += len(xs)
            return
        t0 = time.perf_counter()
        try:
            by = {}
            for x in xs:
                by.setdefault((x[3], x[1].year), []).append(x)
            for (src, year), group in sorted(by.items()):
                path = (ms.stock_dir if src == mc.KITE else st.stock_dir)(self.folder, sid)
                p = ms.year_paths(path).get(year)
                bars = None
                if p and os.path.isfile(p):
                    bars = pq.read_table(p, columns=ms.MINUTE_COLUMNS).to_pandas()
                    bars = ms.clean_bars(bars)[0]
                    bars = bars.assign(_d=bars["ts"].dt.date,
                                       _m=bars["ts"].dt.hour * 60 + bars["ts"].dt.minute)
                for _, d, _, _, (s, e, n, kind), normal, usual, flags, fo, _, _, _, tr in group:
                    day = bars[bars["_d"] == d] if bars is not None else None
                    mins = day["_m"].to_numpy(int) if day is not None else np.array([], int)
                    vol = day["volume"].to_numpy(float) if day is not None else np.array([], float)
                    brk = break_in(d, self.breaks, s, e)
                    inside = (mins >= s) & (mins <= e)
                    if brk is not None:
                        inside &= ~((mins >= brk[0]) & (mins < brk[1]))
                    present = np.unique(mins[inside])
                    traded = np.unique(mins[inside & (vol > 0)])
                    lead, tail, inner, (gf, gt, gl) = runs(present, s, e, brk)
                    tl = runs(traded, s, e, brk)[3][2]
                    short = (n - len(present)) > usual + GAP_MIN
                    zero = len(present) > 0 and not len(traded)
                    lab = labels(lead, tail, inner, short, zero)
                    self.days["read"] += 1
                    if not lab:
                        continue
                    ev = [f"usual missing {usual:g} min"]
                    if "VOLUME_DIFF" in str(flags).split("|"):
                        ev.append("VOLUME_DIFF")
                    if kind:
                        ev.append(f"calendar {kind} {fmt(s)}-{fmt(e)}")
                    if brk is not None:
                        ev.append(f"break {fmt(brk[0])}-{fmt(brk[1])}")
                    if fo:
                        ev.append("old-era F&O stock: window to 15:14")
                    self.rows.append(self._row(sid, d, src, (s, e, n, kind), normal, tr, {
                        "bars": int(len(present)), "traded_bars": int(len(traded)),
                        "first_bar": fmt(int(present[0])) if len(present) else "",
                        "last_bar": fmt(int(present[-1])) if len(present) else "",
                        "longest_gap_from": fmt(gf), "longest_gap_to": fmt(gt), "longest_gap_min": int(gl),
                        "longest_traded_gap_min": int(tl), "label": "|".join(lab)}, ev))
        finally:
            self.t2 += time.perf_counter() - t0

    # ---- results ----

    def frame(self):
        self.finish()
        df = pd.DataFrame(self.rows, columns=HOLE_COLUMNS)
        return df.sort_values(["date", "security_id"], kind="stable").reset_index(drop=True) if len(df) else df

    def summary(self):
        df = self.frame()
        out = []
        for lab in LABELS:
            hit = df[[lab in str(x).split("|") for x in df["label"]]] if len(df) else df
            out.append({"label": lab, "days": len(hit), "stocks": int(hit["security_id"].nunique()) if len(hit) else 0,
                        "calendar_days": int((hit["session_kind"] != "").sum()) if len(hit) else 0})
        return pd.DataFrame(out, columns=SUMMARY_COLUMNS)

    def mw_lines(self):
        """[(date, share, checked, most common first bar, most common last bar)] of the MARKET_WIDE dates."""
        out = []
        for dn in sorted(self.mw):
            share, c = self.mw[dn]
            fb = [x for x, _ in getattr(self, "mw_bars", {}).get(dn, []) if not np.isnan(x)]
            lb = [y for _, y in getattr(self, "mw_bars", {}).get(dn, []) if not np.isnan(y)]
            out.append((str(_EPOCH + np.timedelta64(int(dn), "D")), share, c,
                        fmt(Counter(fb).most_common(1)[0][0]) if fb else "-",
                        fmt(Counter(lb).most_common(1)[0][0]) if lb else "-"))
        return out

    def stock_holes(self):
        return [r for r in self.rows if r["label"] != MARKET_WIDE]

    def info(self):
        self.finish()
        per = {r.label: {"days": int(r.days), "stocks": int(r.stocks), "calendar_days": int(r.calendar_days)}
               for r in self.summary().itertuples(index=False)}
        holes = self.stock_holes()
        return {"ran": True, "stocks": dict(self.stocks), "days": dict(self.days),
                "checked_by_source": dict(self.checked_src), "stock_hole_days": len(holes),
                "stock_hole_stocks": len({r["security_id"] for r in holes}), "per_label": per,
                "market_wide_dates": [{"date": d, "share": round(s, 3), "checked": c, "first_bar": f, "last_bar": la}
                                      for d, s, c, f, la in self.mw_lines()],
                "smallest_daily_checked": min(self.by_date.values()) if self.by_date else None,
                "trades_read": self.trades is not None,
                "step1_seconds": round(self.t1, 1), "step2_seconds": round(self.t2, 1),
                "trades_seconds": round(self.t_trades, 1),
                "rules": {"previous_days": PREVIOUS, "gate_usual_missing": GATE_USUAL, "count_trigger": COUNT_T,
                          "gap_min": GAP_MIN, "mw_share": MW_SHARE, "mw_min_stocks": MW_MIN_STOCKS,
                          "thin_day": "bhavcopy trades < window minutes", "old_era": [str(ERA_FROM), str(ERA_TO)],
                          "step2_limit_s": STEP2_LIMIT},
                "errors": self.errors, "notes": list(self.notes)}

    def report_lines(self):
        self.finish()
        s, d = self.stocks, self.days
        holes = self.stock_holes()
        out = ["  minute holes (#252, D297, flag only: never a gap, never the exit code):",
               f"    stocks checked {s['checked']:,}; not checked: fewer than {PREVIOUS + 1} loaded days "
               f"{s['fewer_days']:,}, usual missing above {GATE_USUAL} min {s['not_full']:,}",
               f"    stock-days checked {d['checked']:,} (Kite {self.checked_src.get(mc.KITE, 0):,}, "
               f"ICICI {self.checked_src.get(mc.ICICI, 0):,}); suspect after step 1 {d['suspect']:,}; "
               f"thin days skipped (bhavcopy trades < window minutes) {d['thin']:,}; no bhavcopy row {d['no_bhav']:,}",
               f"    MARKET_WIDE (>= {MW_SHARE:.0%} of >= {MW_MIN_STOCKS} checked stocks suspect): {len(self.mw)} dates, "
               f"{d['market_wide']:,} stock-days",
               f"    step 2: bars read {d['read']:,}" + (f"; NOT read (step 2 time limit) {d['not_read']:,}"
                                                         if d["not_read"] else "")
               + f"; stock holes {len(holes):,} days in {len({r['security_id'] for r in holes}):,} stocks; "
               f"step 1 {self.t1:.1f} s, step 2 {self.t2:.1f} s, bhavcopy trades {self.t_trades:.1f} s"]
        for r in self.summary().itertuples(index=False):
            out.append(f"      {r.label:<16} {r.days:>7,} days {r.stocks:>5,} stocks (on calendar days {r.calendar_days:,})")
        for dt, share, c, fb, lb in self.mw_lines():
            out.append(f"      MARKET_WIDE {dt}: {share:.0%} of {c:,} checked stocks; most common first bar {fb}, "
                       f"last bar {lb}")
        if d["no_times"]:
            out.append(f"    calendar days without start / end (not checked): {d['no_times']:,} stock-days")
        if d["no_days_row"]:
            out.append(f"    loaded days without a days.parquet row: {d['no_days_row']:,}")
        if self.errors > 20:
            out.append(f"    note: {self.errors - 20} more stocks failed (first 20 below)")
        out += [f"    note: {x}" for x in self.notes]
        return out
