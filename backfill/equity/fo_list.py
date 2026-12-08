"""The day's F&O stock list, for the CLOSING_AUCTION label of the equity 1-minute stores (Kite, ICICI, Dhan; P257).

Up to 2026-12-04 the F&O stocks ended continuous trading at 15:14 (closing auction 15:15-15:35, from 2026-08-03): a
close off the minutes with a last bar in [15:00, 15:29) came from the auction. From 2026-12-07 NSE trades them to 15:29
and closes them in an auction 15:30-15:40, so the last bar no longer tells them apart. From that day a close off the
minutes is CLOSING_AUCTION when the stock is in that day's F&O stock list: the STF rows (stock futures) of the NSE F&O
bhavcopy that the evening F&O download stores in the F&O raw folders (.env FNO_RAW_KITE / FNO_RAW_DHAN, read through
config.fno_raw_dir). The zip is only read: no F&O module is imported. Its STF rows carry no ISIN, so the match is by
symbol (TckrSymb). A day without a readable list keeps CLOSE_DIFF, gets one warning line and is counted
(missing_text). docs/dev/equity_minute_download.md."""
import glob
import io
import os
import threading
import zipfile
from datetime import date, datetime

import numpy as np
import pandas as pd

import config

CAS_NEW_FROM = date(2026, 12, 7)        # first day of the 15:30-15:40 closing auction of the F&O stocks
OLD_FROM, OLD_TO = "15:00", "15:29"     # up to 2026-12-04: a last minute bar in [15:00, 15:29) (F&O stocks end at 15:14)
STF = "STF"                             # FinInstrmTp of a stock future
SOURCES = ("kite", "dhan")
FOLDER_KEYS = ("FNO_RAW_KITE", "FNO_RAW_DHAN", "KITE_DATA_DIR")   # the only .env keys a caller passes to begin()
VARIANTS = ("with", "without")

_state = {"log": print, "env": None, "cache": {}, "missing": set()}
_lock = threading.RLock()               # the cache and the missing days, shared by Kite's worker threads


def begin(log=print, env=None):
    """A run starts: forget the lists read before and the missing days; log: where the warning lines go; env: the
    settings to use (an already loaded .env, or a dict naming FNO_RAW_KITE / FNO_RAW_DHAN), else config.load_env()."""
    with _lock:
        _state.update(log=log, env=env, cache={}, missing=set())


def as_day(x):
    if isinstance(x, datetime):
        return x.date()
    if isinstance(x, date):
        return x
    return pd.Timestamp(x).date()


def roots():
    """The F&O raw folders to search, Kite first, each with / without zero volume (duplicates once)."""
    env = _state["env"] if _state["env"] is not None else config.load_env()
    out = []
    for s in SOURCES:
        for v in VARIANTS:
            r = config.fno_raw_dir(s, v, env)
            if r and r not in out:
                out.append(r)
    return out


def bhav_zips(day):
    """The stored NSE F&O bhavcopy zips of day (any index folder, any download of the day); BSE files never match."""
    day = as_day(day)
    found = []
    for r in roots():
        pat = os.path.join(glob.escape(r), "*_FnO_1min*", f"{day:%Y-%m-%d}_*", "bhavcopy",
                           f"BhavCopy_NSE_FO_*_{day:%Y%m%d}_F_0000.csv.zip")
        found += sorted(glob.glob(pat))
    return found


def read_stf(path):
    """The TckrSymb set of the STF rows of one F&O bhavcopy zip, or None (unreadable, no STF row)."""
    try:
        with zipfile.ZipFile(path) as z:
            names = [n for n in z.namelist() if n.lower().endswith(".csv")]
            if not names:
                return None
            df = pd.read_csv(io.BytesIO(z.read(names[0])), usecols=["FinInstrmTp", "TckrSymb"], dtype=str)
    except (OSError, zipfile.BadZipFile, ValueError, KeyError):
        return None
    sym = df.loc[df["FinInstrmTp"].str.strip() == STF, "TckrSymb"].dropna().str.strip()
    sym = frozenset(x for x in sym if x)
    return sym or None


def fo_stocks(day):
    """The day's F&O stocks (frozenset of NSE symbols) from the first readable stored F&O bhavcopy, or None. Thread
    safe: Kite's update derives in 2 worker threads; a day is read once, under the lock, and cached only when read."""
    day = as_day(day)
    with _lock:
        cache = _state["cache"]
        if day not in cache:
            found = None
            for p in bhav_zips(day):
                s = read_stf(p)
                if s:
                    found = s
                    break
            cache[day] = found
        return cache[day]


def warn_missing(day):
    with _lock:
        if day in _state["missing"]:
            return
        _state["missing"].add(day)
    _state["log"](f"WARNING: F&O stock list missing for {day} (no readable NSE F&O bhavcopy in the F&O raw "
                  "folders): its closes stay CLOSE_DIFF")


def auction_rows(dates, symbols, last_bars):
    """True where a close off the minutes came from the closing auction. Days before 2026-12-07: the last minute bar
    (HH:MM) in [15:00, 15:29), unchanged. From 2026-12-07: the symbol is in that day's F&O stock list; a day without a
    list is False (CLOSE_DIFF), warned once and counted."""
    lb = np.asarray(last_bars, dtype=object)
    out = np.asarray((lb >= OLD_FROM) & (lb < OLD_TO), dtype=bool) if len(lb) else np.zeros(0, bool)
    days = pd.to_datetime(pd.Series(list(dates), dtype=object)) if len(lb) else pd.Series(dtype="datetime64[ns]")
    new = (days >= pd.Timestamp(CAS_NEW_FROM)).to_numpy(bool)
    syms = list(symbols)
    for i in np.flatnonzero(new):
        day = days.iat[i].date()
        fo = fo_stocks(day)
        if fo is None:
            warn_missing(day)
            out[i] = False
        else:
            s = syms[i]
            out[i] = isinstance(s, str) and s.strip() in fo
    return out


def missing_days():
    return sorted(_state["missing"])


def missing_text():
    """The run summary line, or "" when every day from 2026-12-07 had its list."""
    m = missing_days()
    if not m:
        return ""
    return f"F&O list missing: {len(m)} days ({', '.join(d.isoformat() for d in m)}): their closes stay CLOSE_DIFF"
