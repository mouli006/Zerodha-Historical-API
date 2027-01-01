"""The combined Kite + ICICI + Dhan 1-minute loader (#31, P74, #260 part 2; docs/dev/equity_minute_combined.md).
Read only: it writes no store file and takes no lock.

One source per stock-day, never mixed:
    KITE   Kite's days.parquet row has minute_rows > 0 (every label, DAY_EMPTY / SHORT_DAY / a stale EXTRA_SESSION
           ..., is only a flag); with no conversion stored the day is NONE / KITE_NO_CONVERSION
    ICICI  otherwise, ICICI's row has minute_rows > 0 (its labels are flags too)
    DHAN   otherwise, Kite has no minutes on the day, ICICI does not serve it and the Dhan day is usable (prices
           within 5 % / 20 % of the bhavcopy); Dhan's labels are flags too
    NONE   otherwise, with a reason "<kite part>+<icici part>" (plus "+<dhan part>" when Dhan has a row)
The price guard (#282, price_guard.py; day_sources / load_minute_best, guard=True by default) can still leave out a
traded KITE / ICICI day that loads at a price off the bhavcopy: it becomes NONE / PRICE_OFF_CLOSE or PRICE_OFF_HIGHLOW
with no flags and no fallback. #298 adds false minutes: a bar high / low outside NSE's high / low of the day (rule in
price_guard.py) is dropped as a whole (never clipped) and the day is judged again on the bars left; a day that stays
keeps its source and day_flags without those bars (attrs["cut"]), a day left out becomes NONE / PRICE_OUT_OF_RANGE
(list RANGE) unless today's rule already lists it. decide, stock_sources and report stay without the guard.
Trading days are the bhavcopy's (EQ / BE / BZ row with volume > 0 of one of the stock's ISINs). A day with minutes
but no such row is NO_BHAV_ROW: not loaded unless include_no_trade=True.

    day_sources(key, start, end)        one row per day: the source, the reason and every side's labels
    load_minute_best(key, start, end)   bars of the chosen source per day (the existing loaders' conversion; false
                                        minutes of the days that stay are left out)
    python -m backfill.equity.minute_combined report [--folder F] [--out DIR] [--stocks A,B]

The loaders must not run while equity_minute.py update / download / a fix-*, icici_minute.py download or
dhan_equity.py update writes the stores: a stock's year files and its days.parquet are not written as one
transaction."""
import argparse
import os
import sys
import time
from datetime import datetime

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

import config
from backfill.equity import dhan_store as ds
from backfill.equity import icici_guard as guard
from backfill.equity import icici_plan as ip
from backfill.equity import icici_store as st
from backfill.equity import minute_download as md
from backfill.equity import minute_plan as mp
from backfill.equity import minute_store as ms
from backfill.equity import minute_tokencheck as mt
from backfill.equity import price_guard as pg
from backfill.equity import security_master as sm
from backfill.equity import special_sessions as ss
from backfill.equity.update import LOCK as UPDATE_LOCK
from backfill.locks import held

KITE, ICICI, DHAN, NONE = "KITE", "ICICI", "DHAN", "NONE"
SERIES = sm.SERIES                                   # EQ / BE / BZ: the vendor-list definition of a traded day
FROZEN = (mt.PENDING, mt.REJECTED)                   # an ACCEPTED review row is not frozen
REGULAR_FROM, REGULAR_TO = 9 * 60 + 15, 15 * 60 + 29  # 09:15 .. 15:29, minutes of the day
KITE_COLUMNS = ["date", "minute_rows", "check", "minute_volume", "kind", "ratio", "kite_multiplier",
                "kite_difference", "minute_scale"]
ICICI_COLUMNS = ["date", "minute_rows", "check", "minute_volume"]
DHAN_COLUMNS = ["date", "minute_rows", "check", "session_rows", "session_volume", "session_close", "session_high",
                "session_low", "bhav_last", "bhav_high", "bhav_low"]
DAY_COLUMNS = ["date", "traded", "source", "reason", "day_flags", "kite_label", "icici_label", "kite_bars",
               "icici_bars", "kite_volume", "icici_volume", "session_kind", "frozen",
               "dhan_label", "dhan_bars", "dhan_volume"]
BAR_COLUMNS = ["ts", "open", "high", "low", "close", "volume", "security_id", "symbol", "source", "day_flags"]
PRICES = ("raw", "ours")
NO_BHAV_ROW = "NO_BHAV_ROW"
ICICI_MIXED = "ICICI_MIXED_SERIES"                   # an ICICI day of two series (label or stored bars): never loaded
DUPLICATE_TS = "DUPLICATE_TIMESTAMPS"                # a loaded day still holding a timestamp twice: dropped (net)
PRICE_OFF_CLOSE = "PRICE_OFF_CLOSE"                  # the price guard (#282, price_guard.py) left the day out
PRICE_OFF_HIGHLOW = "PRICE_OFF_HIGHLOW"
PRICE_OUT_OF_RANGE = "PRICE_OUT_OF_RANGE"            # left out for false minutes (list RANGE), #298
GUARD_COLUMNS = ["date", "source", "list", "loaded_close", "loaded_high", "loaded_low", "bhav_close",
                 "bhav_last", "bhav_high", "bhav_low", "close_off_pct", "hl_off_pct"]
GUARD_KITE_COLUMNS = ["date", "kind", "ratio", "kite_multiplier", "kite_difference", "minute_scale",
                      "minute_open", "minute_high", "minute_low", "minute_close", "bhav_close", "bhav_high",
                      "bhav_low"]
GUARD_ICICI_COLUMNS = ["date", "icici_scale", "minute_open", "minute_high", "minute_low", "minute_close",
                       "bhav_close", "bhav_high", "bhav_low"]
NOT_IN_DHAN = "NOT_IN_DHAN"                          # the Dhan part texts (decide)
DHAN_NO_MINUTES = "DHAN_NO_MINUTES"
DHAN_NOT_CHECKED = "DHAN_NOT_CHECKED"
DHAN_PRICE_OFF = "DHAN_PRICE_OFF"
DHAN_OK = ""                                         # a usable Dhan row: no part


class CombinedError(mp.MinutePlanError):
    pass


class AttrsTable(pd.DataFrame):
    """A table kept in attrs. pd.concat compares the attrs of its inputs with ==, and a plain DataFrame has no single
    answer to that, so joining the bars of two stocks stopped with a ValueError (P320). Here == and != on the whole
    table, with anything, are one True / False (the same object or not): use .eq() / .ne() / .equals() for values. Everything
    else, also == on one column, is a normal DataFrame."""

    @property
    def _constructor(self):
        return AttrsTable

    def __eq__(self, other):
        return self is other

    def __ne__(self, other):
        return self is not other

    __hash__ = None


# ---- the rule (pure) ----

def traded_days(rows):
    """The trading days of bhavcopy rows (date, series, volume): an EQ / BE / BZ row with volume > 0."""
    if rows is None or not len(rows):
        return set()
    ok = rows["series"].isin(SERIES) & (pd.to_numeric(rows["volume"], errors="coerce") > 0)
    return {sm.as_date(d) for d in rows.loc[ok, "date"]}


def has_conversion(df):
    """Per Kite row: a price conversion is stored (minute_scale, and ratio or, ADDITIVE, kite_multiplier and
    kite_difference). Missing columns: no conversion."""
    need = ("kind", "ratio", "kite_multiplier", "kite_difference", "minute_scale")
    if any(c not in df for c in need):
        return np.zeros(len(df), bool)
    add = (df["kind"] == "ADDITIVE").to_numpy()
    mult_ok = df["ratio"].notna().to_numpy()
    add_ok = (df["kite_multiplier"].notna() & df["kite_difference"].notna()).to_numpy()
    return df["minute_scale"].notna().to_numpy() & np.where(add, add_ok, mult_ok)


def _side(df, kite):
    """A source's day rows indexed by date: label, bars, volume (and conv for Kite)."""
    if df is None:
        return pd.DataFrame({"label": pd.Series(dtype=object), "bars": pd.Series(dtype="int64"),
                             "volume": pd.Series(dtype=float), "conv": pd.Series(dtype=bool)})
    out = pd.DataFrame({"date": list(df["date"]),
                        "label": df["check"].fillna("").astype(str).to_numpy() if "check" in df else "",
                        "bars": pd.to_numeric(df["minute_rows"], errors="coerce").fillna(0).astype("int64")
                        .to_numpy(),
                        "volume": pd.to_numeric(df["minute_volume"], errors="coerce").to_numpy(float)
                        if "minute_volume" in df else np.nan,
                        "conv": has_conversion(df) if kite else np.ones(len(df), bool)})
    return out.drop_duplicates("date", keep="last").set_index("date")


def _dhan_side(df):
    """Dhan's day rows (days.parquet) indexed by date: label, bars (minute_rows), volume (session_volume) and the
    price-check columns (NaN when missing). None or empty: an empty frame."""
    cols = ["label", "bars", "volume", "session_rows", "session_close", "session_high", "session_low", "bhav_last",
            "bhav_high", "bhav_low"]
    if df is None or not len(df):
        return pd.DataFrame({c: pd.Series(dtype=float if c not in ("label",) else object) for c in cols},
                            index=pd.Index([], name="date"))
    out = pd.DataFrame({"date": list(df["date"])})
    out["label"] = df["check"].fillna("").astype(str).to_numpy() if "check" in df else ""
    out["bars"] = pd.to_numeric(df["minute_rows"], errors="coerce").fillna(0).astype("int64").to_numpy() \
        if "minute_rows" in df else 0
    for c in cols[2:]:
        col = "session_volume" if c == "volume" else c
        out[c] = pd.to_numeric(df[col], errors="coerce").to_numpy(float) if col in df else np.nan
    return out.drop_duplicates("date", keep="last").set_index("date")


def _dhan_part(label, bars, srows, svol, close, high, low, b_last, b_high, b_low):
    """The Dhan part of one day row, first match wins: NOT_IN_DHAN, DHAN_NO_MINUTES, DHAN_NOT_CHECKED,
    DHAN_PRICE_OFF; DHAN_OK when usable. The ratios are computed from the prices (never the stored *_off_pct)."""
    def missing(x):
        return ~np.isfinite(x) | (x <= 0)
    with np.errstate(divide="ignore", invalid="ignore"):
        price_off = (np.abs(close / b_last - 1) > pg.CLOSE_OFF) | (np.abs(high / b_high - 1) > pg.HL_OFF) | \
                    (np.abs(low / b_low - 1) > pg.HL_OFF)
    no_min = (bars == 0) | (srows == 0) | ~np.isfinite(svol) | (svol <= 0)
    not_checked = missing(close) | missing(high) | missing(low) | missing(b_last) | missing(b_high) | \
        missing(b_low)
    return np.where(_has(label, NOT_IN_DHAN), NOT_IN_DHAN,
                    np.where(no_min, DHAN_NO_MINUTES,
                             np.where(not_checked, DHAN_NOT_CHECKED,
                                      np.where(price_off, DHAN_PRICE_OFF, DHAN_OK)))).astype(object)


def _has(labels, name):
    return np.array([name in str(x).split("|") for x in labels], bool)


def _flags(labels):
    return ["|".join(p for p in str(x).split("|") if p and p != "OK") for x in labels]


def decide(traded, kite, icici, ctx=None, dhan=None):
    """The day table of one stock (DAY_COLUMNS), one row per traded day plus one per non-traded day where a source
    has minutes, in date order.

    traded  the stock's trading days (traded_days)
    kite    Kite's days rows (date, minute_rows, check, minute_volume and the conversion columns), None = no folder
    icici   ICICI's days rows (date, minute_rows, check, minute_volume), None = no folder
    ctx     match_kind (the ICICI plan's, "" = not in the plan), plan_days (dates the plan asks for), special
            ({date: kind} of the special-sessions calendar), frozen (bool), icici_mixed (dates whose stored ICICI
            bars hold two series; a MIXED_SERIES label counts too): such an ICICI day is NONE / ICICI_MIXED_SERIES
    dhan    Dhan's days rows (dhan_store.DAY_COLUMNS: date, minute_rows, check, session_rows, session_volume, the
            session and bhavcopy prices), None = no folder; a Dhan row on a non-traded day is ignored (adds no row)

    No price guard (#282) here: the audit and the report use this rule on purpose, so a guarded day stays a loaded
    day there (never a new gap); the guard is applied in day_sources / load_minute_best."""
    ctx = ctx or {}
    traded = set(traded)
    k, i = _side(kite, True), _side(icici, False)
    dh = _dhan_side(dhan)
    dhan_dates = set(dh.index)
    dates = sorted(traded | set(k.index[k["bars"] > 0]) | set(i.index[i["bars"] > 0]))
    kk, ii, dd = k.reindex(dates), i.reindex(dates), dh.reindex(dates)
    k_row, i_row = kk["bars"].notna().to_numpy(), ii["bars"].notna().to_numpy()
    k_bars = kk["bars"].fillna(0).astype("int64").to_numpy()
    i_bars = ii["bars"].fillna(0).astype("int64").to_numpy()
    k_label = kk["label"].fillna("").to_numpy(object)
    i_label = ii["label"].fillna("").to_numpy(object)
    d_label = dd["label"].fillna("").to_numpy(object)
    d_bars = dd["bars"].fillna(0).astype("int64").to_numpy()
    d_volume = dd["volume"].to_numpy(float)
    k_conv = kk["conv"].eq(True).to_numpy()
    d_row = np.array([d in dhan_dates for d in dates], bool)
    is_traded = np.array([d in traded for d in dates], bool)

    k_min = k_bars > 0
    use_kite = k_min & k_conv
    no_conv = k_min & ~k_conv
    mixed_days = set(ctx.get("icici_mixed") or ())
    i_mixed = _has(i_label, guard.MIXED) | np.array([d in mixed_days for d in dates], bool)
    use_icici = ~k_min & (i_bars > 0) & ~i_mixed
    d_part = _dhan_part(d_label, d_bars, dd["session_rows"].to_numpy(float), d_volume,
                        *(dd[c].to_numpy(float) for c in ("session_close", "session_high", "session_low", "bhav_last",
                                                           "bhav_high", "bhav_low")))
    use_dhan = is_traded & ~k_min & ~use_icici & d_row & (d_part == DHAN_OK)
    source = np.where(use_kite, KITE, np.where(use_icici, ICICI, np.where(use_dhan, DHAN, NONE))).astype(object)

    if kite is None:
        k_part = np.full(len(dates), "NO_KITE_FOLDER", object)
    else:
        k_part = np.where(~k_row, "NO_KITE_ROW",
                          np.where(_has(k_label, "MINUTE_EMPTY"), "KITE_MINUTE_EMPTY", "KITE_NO_MINUTES")).astype(object)
    plan_days = ctx.get("plan_days") or set()
    match = ctx.get("match_kind") or ""
    no_row = ("NOT_IN_ICICI" if match == "NOT_IN_ICICI" else "ICICI_REVIEW" if match == "REVIEW" else None)
    i_part = []
    for d, row, lab in zip(dates, i_row, i_label):
        if row:
            parts = str(lab).split("|")
            i_part.append(ICICI_MIXED if guard.MIXED in parts or d in mixed_days else
                          "ICICI_BEFORE_START" if "ICICI_BEFORE_START" in parts else
                          "ICICI_EMPTY" if "ICICI_EMPTY" in parts else "ICICI_NO_MINUTES")
        else:
            i_part.append(no_row or ("ICICI_NOT_YET_FETCHED" if d in plan_days else "NOT_IN_ICICI_PLAN"))
    i_part = np.array(i_part, object)
    two = (k_part + "+" + i_part).astype(object)
    three = (two + "+" + d_part).astype(object)
    reason = np.where(use_kite, KITE,
             np.where(use_dhan, two,
             np.where(use_icici, k_part,
             np.where(no_conv, "KITE_NO_CONVERSION",
             np.where(d_row & (d_part != DHAN_OK), three, two))))).astype(object)
    reason = np.where(is_traded, reason, NO_BHAV_ROW).astype(object)
    flags = np.where(use_kite, _flags(k_label),
            np.where(use_icici, _flags(i_label),
            np.where(use_dhan, _flags(d_label), ""))).astype(object) if len(dates) else np.array([], object)
    special = ctx.get("special") or {}
    return pd.DataFrame({
        "date": dates, "traded": is_traded, "source": source, "reason": reason, "day_flags": flags,
        "kite_label": k_label, "icici_label": i_label, "kite_bars": k_bars, "icici_bars": i_bars,
        "kite_volume": kk["volume"].to_numpy(float), "icici_volume": ii["volume"].to_numpy(float),
        "session_kind": [special.get(d, "") for d in dates],
        "frozen": np.full(len(dates), bool(ctx.get("frozen"))),
        "dhan_label": d_label, "dhan_bars": d_bars, "dhan_volume": d_volume}, columns=DAY_COLUMNS)


# ---- reading (read only) ----

def read_side(path, columns):
    """The needed columns of a stock's days.parquet (never our_factor), date as datetime.date; None without a file."""
    p = os.path.join(path, ms.DAYS_FILE)
    if not os.path.isfile(p):
        return None
    names = set(pq.read_schema(p).names)
    df = pq.read_table(p, columns=[c for c in columns if c in names]).to_pandas()
    df["date"] = [sm.as_date(d) for d in df["date"]]
    return df


class Context:
    """What day_sources needs besides the stock's own files, read once: the special-sessions calendar, the ICICI plan
    (match kind and planned days; empty when not built) and the frozen stocks (Kite token review PENDING /
    REJECTED; none without the file)."""

    def __init__(self, folder):
        self.folder = folder
        cal = ss.load_special_sessions(folder)
        self.special = dict(zip(cal["date"], cal["kind"]))
        self.special_end = {d: int(e[:2]) * 60 + int(e[3:]) for d, e in zip(cal["date"], cal["end"]) if e}
        self.special_break = ss.load_breaks(folder)
        try:
            plan, days = ip.read_plan(folder)
            self.match = dict(zip(plan["security_id"], plan["match_kind"]))
            self.plan_days = {s: set(g) for s, g in days.groupby("security_id")["date"]}
        except mp.NotBuilt:
            self.match, self.plan_days = {}, {}
        rev = mt.active(folder)
        last = rev.groupby("security_id").tail(1) if len(rev) else rev
        self.frozen = set(last.loc[last["state"].isin(FROZEN), "security_id"]) if len(last) else set()

    def of(self, sid):
        return {"match_kind": self.match.get(sid, ""), "plan_days": self.plan_days.get(sid, set()),
                "special": self.special, "special_end": getattr(self, "special_end", {}),
                "special_break": getattr(self, "special_break", {}),
                "frozen": sid in self.frozen}


def _in_range(df, a, b):
    if df is None:
        return None
    keep = np.ones(len(df), bool)
    if a:
        keep &= np.array([d >= a for d in df["date"]], bool)
    if b:
        keep &= np.array([d <= b for d in df["date"]], bool)
    return df[keep]


def icici_mixed_days(folder, sid, dates):
    """The dates (of the given ones) whose stored ICICI bars hold two series (icici_guard.dup_days MIXED). Reads only
    ts and close of the year files of those dates."""
    dates = set(dates)
    if not dates:
        return set()
    path = st.stock_dir(folder, sid)
    out = set()
    for year in sorted({d.year for d in dates}):
        p = os.path.join(path, f"{year}.parquet")
        if not os.path.isfile(p):
            continue
        m = pq.read_table(p, columns=["ts", "close"]).to_pandas()
        m = m[m["ts"].dt.date.isin(dates)]
        out |= {d for d, v in guard.dup_days(m).items() if v[2] == guard.MIXED}
    return out


def stock_sources(folder, sid, traded, ctx, a=None, b=None):
    """decide() on the stock's three days.parquet files (Kite, ICICI, Dhan), rows limited to a..b. The ICICI days
    Kite has no minutes for are checked on their stored bars too (icici_mixed_days), so a mixed day is refused before
    its label is written. A missing Dhan folder or file gives dhan=None (never an error, nothing created).
    No price guard (#282) here: the audit and the report use this rule on purpose; day_sources applies the guard."""
    traded = {d for d in traded if (a is None or d >= a) and (b is None or d <= b)}
    kite = _in_range(read_side(ms.stock_dir(folder, sid), KITE_COLUMNS), a, b)
    icici = _in_range(read_side(st.stock_dir(folder, sid), ICICI_COLUMNS), a, b)
    dhan = _in_range(read_side(ds.stock_dir(ds.out_dir(folder), sid), DHAN_COLUMNS), a, b)
    c = dict(ctx.of(sid))
    if icici is not None and len(icici):
        k_has = set() if kite is None else {d for d, n in zip(kite["date"], kite["minute_rows"]) if (n or 0) > 0}
        want = {d for d, n in zip(icici["date"], icici["minute_rows"]) if (n or 0) > 0 and d not in k_has}
        c["icici_mixed"] = icici_mixed_days(folder, sid, want)
    return decide(traded, kite, icici, c, dhan)


def _in_session(ts, special, ends, breaks=None):
    """Boolean array: the bars (datetime Series) inside regular hours 09:15-15:29, or on a special-session day (dates
    special) before its end minute (ends {date: minutes}, exclusive; a day without an end keeps every bar), and
    outside a break (breaks {date: (break_start, break_end)} minutes, break_end exclusive; no break: every bar)."""
    d = ts.dt.date
    mins = (ts.dt.hour * 60 + ts.dt.minute).to_numpy()
    keep = ((mins >= REGULAR_FROM) & (mins <= REGULAR_TO)) | d.isin(special).to_numpy()
    if special and ends:
        keep &= ~(mins >= pd.to_numeric(d.map(ends), errors="coerce").to_numpy(float))
    if special and breaks:
        bs = pd.to_numeric(d.map({k: v[0] for k, v in breaks.items()}), errors="coerce").to_numpy(float)
        be = pd.to_numeric(d.map({k: v[1] for k, v in breaks.items()}), errors="coerce").to_numpy(float)
        keep &= ~((mins >= bs) & (mins < be))
    return keep


def _bhav_prices(rows):
    """Frame last / close / high / low by date of the bhavcopy's EQ / BE / BZ row with volume > 0 and the highest
    volume per day (the pick of audit_prices.read_last), from the rows sm.history already read."""
    cols = ["last", "close", "high", "low"]
    if rows is None or not len(rows) or any(c not in rows for c in ["date", "series", "volume", *cols]):
        return pd.DataFrame(columns=cols, dtype=float)
    ok = rows["series"].isin(SERIES) & (pd.to_numeric(rows["volume"], errors="coerce") > 0)
    r = rows.loc[ok, ["date", "volume", *cols]].copy()
    r["date"] = [sm.as_date(x) for x in r["date"]]
    for c in ["volume", *cols]:
        r[c] = pd.to_numeric(r[c], errors="coerce").astype(float)
    return r.sort_values("volume", ascending=False, kind="stable").drop_duplicates("date").set_index("date")[cols]


def _day_bars(folder, sid, src, dates, ctx):
    """Frame ts / close / high / low / volume of the default bars of the given days (prices="raw", clean, regular
    hours, no ICICI bar with a negative volume; the bars _day_prices reads), sorted by ts. A day without a bar has no
    row. Bars of one year are read once."""
    special, ends, breaks = ctx.get("special") or {}, ctx.get("special_end") or {}, ctx.get("special_break") or {}
    loader, extra = (ms.load_minute, {}) if src == KITE else (st.load_minute_icici, {"drop_negative_volume": True})
    parts = []
    for year in sorted({d.year for d in dates}):
        days = {d for d in dates if d.year == year}
        try:
            m = loader(sid, min(days), max(days), prices="raw", folder=folder, clean=True, **extra)
        except ms.NoMinuteData:
            continue
        if not len(m):
            continue
        m = m[m["ts"].dt.date.isin(days).to_numpy()]
        m = m[_in_session(m["ts"], {d for d in days if d in special}, ends, breaks)] if len(m) else m
        if len(m):
            parts.append(m[["ts", "close", "high", "low", "volume"]])
    if not parts:
        return pd.DataFrame(columns=["ts", "close", "high", "low", "volume"])
    return pd.concat(parts, ignore_index=True).sort_values("ts", kind="stable").reset_index(drop=True)


def _day_prices(folder, sid, src, dates, ctx):
    """Frame close / high / low by date: the prices of the given days (all of source src) on the bars load_minute_best
    gives (prices="raw", clean, regular hours, no ICICI bar with a negative volume). A day without a bar has no row."""
    m = _day_bars(folder, sid, src, dates, ctx)
    if not len(m):
        return pd.DataFrame(columns=["close", "high", "low"], dtype=float)
    return m.groupby(m["ts"].dt.date).agg({"close": "last", "high": "max", "low": "min"})


def _skip_row(dt, src, lst, lc, lh, ll, bc, last, bh, bl, co, hl):
    """One skipped day of GUARD_COLUMNS."""
    return {"date": dt, "source": src, "list": str(lst), "loaded_close": float(lc),
            "loaded_high": float(lh), "loaded_low": float(ll), "bhav_close": float(bc),
            "bhav_last": float(last), "bhav_high": float(bh), "bhav_low": float(bl),
            "close_off_pct": round(float(co) * 100, 2), "hl_off_pct": round(float(hl) * 100, 2)}


def _guard_side(folder, sid, src, d, want, bhav, ctx):
    """The skipped days (dicts of GUARD_COLUMNS) and the cut days (dicts of date, source, bars, cut, cut_traded, ts: the
    days that STAY with false minutes dropped, #298) of source src among the dates want; d = its days.parquet frame,
    bhav = _bhav_prices. Two passes: (1) on the stored day values, price_guard.price_lists (the audit's rule, which
    gives the suspect days; a missing stored bhavcopy high / low taken from bhav, P323) and price_guard.false_range
    (the stored high / low outside the limit of rule 2); (2) only these, on the default bars the loader gives
    (_day_bars), every missing stored bhavcopy price taken from bhav. A bhavcopy price of 0 counts as missing (P324).
    A false minute is dropped as a whole, never clipped. A day without a false minute gets exactly today's result; a
    day with false minutes is left out when no bar is left, false traded minutes are more than CUT_SHARE of the
    traded minutes, the last close of the remaining bars is more than CUT_CLOSE_OFF off, or today's rule on the
    remaining bars says CLOSE / HIGHLOW; otherwise it stays with the false minutes cut. The stored day values also
    count bars the loader drops (a zero price, a bar outside the session), so pass 1 alone would skip good days
    (GILLANDERS 2018-12-14, DHANI 2023-08-16). A days.parquet without the needed columns is not checked, and a
    suspect day without a loaded bar is not skipped (never an error)."""
    need = GUARD_KITE_COLUMNS if src == KITE else GUARD_ICICI_COLUMNS
    if d is None or not len(d) or any(c not in d for c in need):
        return [], []
    d = d[d["date"].isin(want)].drop_duplicates("date", keep="last").reset_index(drop=True)
    if not len(d):
        return [], []

    def nse(f, c, fill=False):
        x = pd.to_numeric(f[f"bhav_{c}"], errors="coerce").to_numpy(float)
        return np.where(np.isfinite(x) & (x > 0), x, bhav[c].reindex(f["date"]).to_numpy(float)) if fill else x

    last = bhav["last"].reindex(d["date"]).to_numpy(float)
    lc, lh, ll = pg.loaded_values(src, d)
    step = pg.day_step(lh, pd.to_numeric(d["minute_high"], errors="coerce").to_numpy(float))
    th, tl = nse(d, "high", fill=True), nse(d, "low", fill=True)
    marked = pg.price_lists(lc, lh, ll, nse(d, "close"), last, th, tl)[2] != ""
    marked |= pg.false_range(lh, ll, th, tl, step)
    d, step = d[marked].reset_index(drop=True), step[marked]
    if not len(d):
        return [], []
    bars = _day_bars(folder, sid, src, set(d["date"]), ctx)
    if not len(bars):
        return [], []
    day = bars["ts"].dt.date
    groups = {k: g for k, g in bars.groupby(day, sort=False)}
    have = np.array([dt in groups for dt in d["date"]], bool)
    d, step = d[have].reset_index(drop=True), step[have]
    if not len(d):
        return [], []
    last = bhav["last"].reindex(d["date"]).to_numpy(float)
    bc, bh, bl = (nse(d, c, fill=True) for c in ("close", "high", "low"))
    all_px = bars.groupby(day).agg({"close": "last", "high": "max", "low": "min"}).reindex(d["date"])
    lc_all, lh_all, ll_all = (all_px[c].to_numpy(float) for c in ("close", "high", "low"))
    co_all, hl_all, lst_all = pg.price_lists(lc_all, lh_all, ll_all, bc, last, bh, bl)
    skipped, cuts = [], []
    for i in range(len(d)):
        dt = d.at[i, "date"]
        g = groups[dt]
        h = g["high"].to_numpy(float)
        lo = g["low"].to_numpy(float)
        v = g["volume"].to_numpy(float)
        false = pg.false_range(h, lo, bh[i], bl[i], step[i])
        if not false.any():
            if lst_all[i] != "":
                skipped.append(_skip_row(dt, src, lst_all[i], lc_all[i], lh_all[i], ll_all[i], bc[i], last[i], bh[i],
                                         bl[i], co_all[i], hl_all[i]))
            continue
        rem = ~false
        cut = int(false.sum())
        cut_traded = int((false & (v > 0)).sum())
        traded = int((v > 0).sum())
        if rem.any():
            co_r, _, lst_r = pg.price_lists(
                np.array([g["close"].to_numpy(float)[rem][-1]]), np.array([h[rem].max()]),
                np.array([lo[rem].min()]), np.array([bc[i]]), np.array([last[i]]), np.array([bh[i]]),
                np.array([bl[i]]))
            co_r, lst_r = float(co_r[0]), str(lst_r[0])
        else:
            co_r, lst_r = np.nan, ""
        left_out = (not rem.any()) or (cut_traded > pg.CUT_SHARE * traded + 1e-9) or \
            (np.isfinite(co_r) and co_r > pg.CUT_CLOSE_OFF) or (lst_r != "")
        if left_out:
            lst = str(lst_all[i]) if lst_all[i] != "" else pg.RANGE
            skipped.append(_skip_row(dt, src, lst, lc_all[i], lh_all[i], ll_all[i], bc[i], last[i], bh[i], bl[i],
                                     co_all[i], hl_all[i]))
        else:
            cuts.append({"date": dt, "source": src, "bars": int(len(g)), "cut": cut, "cut_traded": cut_traded,
                         "ts": list(g.loc[false, "ts"])})
    return skipped, cuts


def _apply_guard(folder, sid, table, rows, ctx):
    """The price guard (#282, #298) on a day table: a traded day whose source is KITE or ICICI and whose loaded prices
    are off the bhavcopy (_guard_side; CLOSE > 5 %, else HIGHLOW > 20 %) or, with false minutes, left out (list RANGE,
    reason PRICE_OUT_OF_RANGE) becomes NONE with reason PRICE_OFF_CLOSE / PRICE_OFF_HIGHLOW / PRICE_OUT_OF_RANGE and no
    flags, every other column kept, no fallback to another source. A day that stays with false minutes cut keeps every
    column. NO_BHAV_ROW and DHAN days are not checked. Returns (the skipped days as a list of dicts in date order, the
    cut days as a list of dicts in date order, day table)."""
    skipped, cuts = [], []
    if len(table):
        traded, bhav = table["traded"].astype(bool), None
        for src, path, cols in ((KITE, ms.stock_dir(folder, sid), GUARD_KITE_COLUMNS),
                                (ICICI, st.stock_dir(folder, sid), GUARD_ICICI_COLUMNS)):
            want = set(table.loc[traded & (table["source"] == src), "date"])
            if want:
                bhav = _bhav_prices(rows) if bhav is None else bhav
                sk, cu = _guard_side(folder, sid, src, read_side(path, cols), want, bhav, ctx)
                skipped += sk
                cuts += cu
    skipped.sort(key=lambda x: x["date"])
    cuts.sort(key=lambda x: x["date"])
    if not skipped:
        return skipped, cuts, table
    out = table.copy()
    reason_of = {x["date"]: PRICE_OFF_CLOSE if x["list"] == pg.CLOSE else
                 PRICE_OUT_OF_RANGE if x["list"] == pg.RANGE else PRICE_OFF_HIGHLOW for x in skipped}
    hit = out["traded"].astype(bool) & out["date"].isin(set(reason_of)) & out["source"].isin([KITE, ICICI])
    out.loc[hit, "reason"] = [reason_of[x] for x in out.loc[hit, "date"]]
    out.loc[hit, "source"] = NONE
    out.loc[hit, "day_flags"] = ""
    return skipped, cuts, out


def day_sources(key, start=None, end=None, folder=None, context=None, guard=True):
    """The day table (DAY_COLUMNS) of one company from start to end (dates, inclusive); key = security_id or any
    symbol / ISIN it ever had. attrs["security_id"] holds the id. guard=True (default): the price guard (#282,
    price_guard.py) leaves a traded KITE / ICICI day off the bhavcopy (CLOSE > 5 %, else HIGHLOW > 20 %) out: source
    NONE, reason PRICE_OFF_CLOSE / PRICE_OFF_HIGHLOW, day_flags ""; and (#298) drops a false minute (high / low outside
    the bhavcopy high / low by more than max(step, RANGE_OFF * bhav price)), judging the day again on the bars left: a
    day left out becomes NONE with reason PRICE_OUT_OF_RANGE (list RANGE) when today's rule does not list it, a day that
    stays keeps its source and day_flags without those bars. attrs["guard"] holds the skipped days as a list of dicts
    (keys GUARD_COLUMNS: date, source, list, loaded_close, loaded_high, loaded_low, bhav_close, bhav_last, bhav_high,
    bhav_low, close_off_pct, hl_off_pct; plain values, so that day tables can be joined with pd.concat), empty when
    none or guard=False; attrs["cut"] holds the days that STAY with false minutes cut as a list of dicts in date order
    (keys date, source, bars, cut, cut_traded, ts: bars = the day's default bars, cut = false minutes dropped, cut_traded
    = those with volume > 0, ts = their timestamps), empty when none or guard=False. A day is skipped only when the
    bars the loader gives are off, not only its stored day values. NO_BHAV_ROW and DHAN days are not checked; a
    days.parquet without the needed columns is not checked."""
    folder = folder or config.equity_data_dir()
    a = sm.as_date(start) if start else None
    b = sm.as_date(end) if end else None
    sid = ms.resolve(key, folder, a)
    try:
        rows = sm.history(sid, a, b, folder)
    except KeyError:
        raise ms.NoMinuteData(f"{sid}: not in the security master.") from None
    ctx = context or Context(folder)
    out = stock_sources(folder, sid, traded_days(rows), ctx, a, b)
    if guard:
        g, cuts, out = _apply_guard(folder, sid, out, rows, ctx.of(sid) or {})
    else:
        g, cuts = [], []
    out.attrs["security_id"] = sid
    out.attrs["guard"] = g
    out.attrs["cut"] = cuts
    return out


def load_minute_best(key, start=None, end=None, prices="raw", clean=True, regular_hours=True, include_no_trade=False,
                     folder=None, context=None, guard=True):
    """1-minute bars of one company, each day from exactly one source (day_sources): columns ts, open, high, low,
    close, volume, security_id, symbol, source (KITE / ICICI / DHAN), day_flags. prices "raw" / "ours" and clean pass
    through to minute_store.load_minute, icici_store.load_minute_icici and dhan_store.load_minute_dhan.
    regular_hours: bars outside 09:15-15:29 dropped, except on a special-session day (the calendar); on a special
    session with an end time, bars at or after it are dropped too (end exclusive) when guard=True. include_no_trade:
    also the NO_BHAV_ROW days. guard=True (default): the price guard (#282, see day_sources) leaves price-off KITE /
    ICICI days out, the ICICI bars with a negative volume are dropped (icici_store.load_minute_icici
    drop_negative_volume=True), the special-session end cuts later bars, and (#298) the timestamps of the false minutes
    of the days that STAY with a cut (day_sources attrs["cut"]) are dropped exactly, also with prices="ours",
    clean=False or regular_hours=False; guard=False is the rule without these; the guard judges a day on the default
    bars, also with clean=False or regular_hours=False. The results of several stocks can be joined with pd.concat (the
    joined table has no attrs). attrs["days"] = the day table, attrs["clean"] = {source: clean counts} (DHAN only when
    DHAN days were loaded), attrs["guard"] = the skipped days (a DataFrame, GUARD_COLUMNS, empty when none or
    guard=False), attrs["cut"] = the days that stay with false minutes cut (an AttrsTable, columns date, source, bars,
    cut, cut_traded, empty with these columns when none or guard=False), attrs["negative_volume_dropped"] = the dropped
    ICICI bars (0 when none). A Dhan zero-volume bar is a minute without a trade: it stays with volume 0. NoMinuteData
    when no day has bars (the text says how many days the price guard left out, if any)."""
    if prices not in PRICES:
        raise ValueError(f"prices must be one of {', '.join(PRICES)}")
    folder = folder or config.equity_data_dir()
    context = context or Context(folder)     # read once, also for the special-session end times
    days = day_sources(key, start, end, folder, context, guard=guard)
    sid = days.attrs["security_id"]
    skipped = pd.DataFrame(days.attrs.get("guard") or [], columns=GUARD_COLUMNS)
    cuts = days.attrs.get("cut") or []
    use = days if include_no_trade else days[days["traded"]]
    parts, cleaned, neg_dropped = [], {}, 0
    for src, loader in ((KITE, ms.load_minute), (ICICI, st.load_minute_icici), (DHAN, ds.load_minute_dhan)):
        want = use[use["source"] == src]
        if not len(want):
            continue
        extra = {"drop_negative_volume": True} if src == ICICI and guard else {}
        try:
            m = loader(sid, min(want["date"]), max(want["date"]), prices=prices, folder=folder, clean=clean, **extra)
        except ms.NoMinuteData:          # the ICICI one is a subclass
            continue
        neg_dropped += int(m.attrs.get("negative_volume_dropped") or 0)
        cleaned[src] = m.attrs.get("clean")
        m = m[m["ts"].dt.date.isin(set(want["date"]))].copy()
        m["source"] = src
        parts.append(m[BAR_COLUMNS[:-1]])
    if not parts or not sum(len(p) for p in parts):
        msg = (f"{sid}: no minute bars from Kite, ICICI or Dhan between {start or 'start'} and {end or 'end'} "
               f"(see day_sources for the reasons).")
        if len(skipped):
            msg += f" The price guard left out {len(skipped)} day{'s' if len(skipped) != 1 else ''}."
        raise ms.NoMinuteData(msg)
    out = pd.concat(parts, ignore_index=True)
    if cuts:                             # #298: the false minutes of the days that stay, of their own source
        drop = np.zeros(len(out), bool)
        for src in (KITE, ICICI):        # one look-up per source, not per day
            ts = [x for e in cuts if e["source"] == src for x in e["ts"]]
            if ts:
                drop |= (out["source"] == src).to_numpy() & out["ts"].isin(ts).to_numpy()
        out = out[~drop]
    dup = set(out.loc[out["ts"].duplicated(keep=False), "ts"].dt.date)
    if dup:                              # the net: never a timestamp twice (the day becomes NONE)
        out = out[~out["ts"].dt.date.isin(dup)]
        days = days.copy()
        hit = days["date"].isin(dup)
        days.loc[hit, "reason"] = np.where(days.loc[hit, "source"] == ICICI, ICICI_MIXED, DUPLICATE_TS)
        days.loc[hit, "source"] = NONE
        days.loc[hit, "day_flags"] = ""
    d = out["ts"].dt.date
    if regular_hours:
        special = set(days.loc[days["session_kind"] != "", "date"])
        c = context.of(sid) or {}
        keep = _in_session(out["ts"], special,
                           (c.get("special_end") or {}) if guard else {},
                           (c.get("special_break") or {}) if guard else None)
        out, d = out[keep], d[keep]
    out = out.assign(day_flags=d.map(dict(zip(days["date"], days["day_flags"]))).to_numpy())
    out = out.sort_values("ts", kind="stable").reset_index(drop=True)[BAR_COLUMNS]
    table = AttrsTable(days)
    table.attrs = days.attrs
    cut_cols = ["date", "source", "bars", "cut", "cut_traded"]
    cut_table = AttrsTable(pd.DataFrame([{c: e[c] for c in cut_cols} for e in cuts], columns=cut_cols))
    out.attrs = {"days": table, "clean": cleaned, "guard": AttrsTable(skipped), "cut": cut_table,
                 "negative_volume_dropped": neg_dropped}
    return out


# ---- the report (read only; writes only into a new output folder) ----

def lock_paths(folder):
    return {"Kite store": mp.lock_path(folder), "ICICI store": st.lock_path(folder),
            "Dhan store": ds.lock_path(ds.out_dir(folder)),
            "equity update": os.path.join(folder, UPDATE_LOCK),
            "bhavcopy store": os.path.join(mp.store_dir(folder), ".lock")}


def _mtime(p):
    try:
        return os.path.getmtime(p)
    except OSError:
        return None


def busy(folder):
    """The locks held now, as text lines (held() is read only and takes nothing)."""
    return [f"{name} lock held: {p}" for name, p in lock_paths(folder).items() if held(p)]


def traded_by_stock(folder, ids):
    """{security_id: sorted dates} of the traded days of the given securities, from the bhavcopy year files (read
    once, compact columns)."""
    m = sm.load_master(folder)
    owner = m["isin_owner"]
    parts = []
    for f in sm.year_files(mp.store_dir(folder)):
        t = pq.read_table(f, columns=["date", "isin", "series", "volume"],
                          filters=[("series", "in", list(SERIES)), ("volume", ">", 0)]).to_pandas()
        t["security_id"] = t["isin"].map(owner)
        t = t[t["security_id"].isin(ids)]
        parts.append(t[["security_id", "date"]].drop_duplicates())
    if not parts:
        return {}
    df = pd.concat(parts, ignore_index=True).drop_duplicates()
    df["date"] = [sm.as_date(d) for d in df["date"]]
    return {s: set(g) for s, g in df.groupby("security_id")["date"]}


def report(folder=None, out=None, stocks=None, log=print, now=None):
    """Counts per source and reason over every STOCK security (or the given ones). Exit code: 0 done, 1 a store
    lock was taken during the run (re-run), 2 refused (output folder exists, a lock held, inputs busy / stale).
    No price guard here (#282): it counts the unguarded stock_sources rule (what the audit sees), so a price-off
    day is still counted by its source and reason and becomes no audit gap."""
    folder = folder or config.equity_data_dir()
    now = now or datetime.now(mp.IST)
    out = out or os.path.join(folder, "analysis", f"combined_{now:%Y-%m-%d}")
    if os.path.exists(out):
        log(f"Refused: {out} exists (each run writes a new folder; pass --out).")
        return 2
    lines = busy(folder)
    if lines:
        for x in lines:
            log(f"Refused: {x}; run after it ends.")
        return 2
    try:
        mp.check_inputs(folder)
    except mp.MinutePlanError as e:
        log(f"Refused: {e}")
        return 2
    before = {p: _mtime(p) for p in lock_paths(folder).values()}
    t0 = time.time()
    master = sm.load_master(folder)
    secs = master["securities"]
    symbol = dict(zip(secs["security_id"], secs["last_symbol"]))
    if stocks:
        ids = sorted({ms.resolve(k, folder) for k in stocks})
    else:
        ids = sorted(secs.loc[secs["instrument_kind"] == "STOCK", "security_id"])
    traded = traded_by_stock(folder, set(ids))
    ctx = Context(folder)
    report_lines = []

    def say(x=""):
        log(x)
        report_lines.append(str(x))

    cur, peak = md.memory()
    say(f"Combined Kite + ICICI + Dhan day sources (read only), {now:%Y-%m-%d %H:%M} IST, folder {folder}")
    say(f"securities: {len(ids)}; with traded days {len(traded)}; memory after the bhavcopy {cur / 2**20:.0f} MB")
    summ, by_stock, none_rows, over_rows, nobhav_rows, dhan_rows = [], [], [], [], [], []
    by_date = {}
    for n, sid in enumerate(ids, 1):
        t = stock_sources(folder, sid, traded.get(sid, set()), ctx)
        if not len(t):
            continue
        sym = symbol.get(sid, "")
        tr = t[t["traded"]]
        nb = t[~t["traded"]]
        both = tr[(tr["kite_bars"] > 0) & (tr["icici_bars"] > 0)]
        de = tr[(tr["source"] == KITE) & _has(tr["kite_label"], "DAY_EMPTY")]
        by_stock.append({"security_id": sid, "symbol": sym, "traded_days": len(tr),
                         "kite": int((tr["source"] == KITE).sum()), "icici": int((tr["source"] == ICICI).sum()),
                         "dhan": int((tr["source"] == DHAN).sum()), "none": int((tr["source"] == NONE).sum()),
                         "both": len(both), "kite_day_empty": len(de), "no_bhav_row": len(nb),
                         "frozen": bool(t["frozen"].iat[0]),
                         "first_day": min(tr["date"]) if len(tr) else "", "last_day": max(tr["date"]) if len(tr) else ""})
        if len(tr):
            g = tr.assign(year=[d.year for d in tr["date"]]).groupby(["year", "source", "reason"]).size()
            summ.append(g.rename("days").reset_index().assign(security_id=sid))
            for (d, src), k in tr.groupby(["date", "source"]).size().items():
                row = by_date.setdefault(d, {KITE: 0, ICICI: 0, DHAN: 0, NONE: 0, NO_BHAV_ROW: 0})
                row[src] += int(k)
        for d in nb["date"]:
            by_date.setdefault(d, {KITE: 0, ICICI: 0, DHAN: 0, NONE: 0, NO_BHAV_ROW: 0})[NO_BHAV_ROW] += 1
        x = tr[tr["source"] == NONE]
        if len(x):
            none_rows.append(x[["date", "reason", "kite_label", "icici_label"]].assign(security_id=sid, symbol=sym))
        dh = tr[tr["source"] == DHAN]
        if len(dh):
            dhan_rows.append(dh[["date", "reason", "dhan_label", "dhan_bars"]].assign(security_id=sid, symbol=sym))
        if len(both):
            over_rows.append(both[["date", "source", "kite_label", "icici_label", "kite_bars", "icici_bars"]]
                             .assign(security_id=sid, symbol=sym))
        if len(nb):
            nobhav_rows.append(nb[["date", "source", "kite_label", "icici_label", "kite_bars", "icici_bars",
                                   "kite_volume", "icici_volume"]].assign(security_id=sid, symbol=sym))
        if n % 500 == 0:
            cur, peak = md.memory()
            log(f"  {n}/{len(ids)} stocks, memory {cur / 2**20:.0f} MB (peak {peak / 2**20:.0f})")

    bs = pd.DataFrame(by_stock, columns=["security_id", "symbol", "traded_days", "kite", "icici", "dhan", "none",
                                         "both", "kite_day_empty", "no_bhav_row", "frozen", "first_day", "last_day"])
    sm_cols = ["year", "source", "reason", "stocks", "days"]
    if summ:
        s = pd.concat(summ, ignore_index=True)
        summary = (s.groupby(["year", "source", "reason"]).agg(stocks=("security_id", "nunique"), days=("days", "sum"))
                   .reset_index()[sm_cols])
    else:
        summary = pd.DataFrame(columns=sm_cols)

    def frame(rows, cols):
        if not rows:
            return pd.DataFrame(columns=cols)
        return pd.concat(rows, ignore_index=True)[cols]

    none_df = frame(none_rows, ["security_id", "symbol", "date", "reason", "kite_label", "icici_label"])
    dhan_df = frame(dhan_rows, ["security_id", "symbol", "date", "reason", "dhan_label", "dhan_bars"])
    over_df = frame(over_rows, ["security_id", "symbol", "date", "source", "kite_label", "icici_label", "kite_bars",
                                "icici_bars"])
    nb_df = frame(nobhav_rows, ["security_id", "symbol", "date", "source", "kite_label", "icici_label", "kite_bars",
                                "icici_bars", "kite_volume", "icici_volume"])
    if len(nb_df):
        nb_df.insert(3, "weekday", [d.strftime("%a") for d in nb_df["date"]])
    else:
        nb_df.insert(3, "weekday", pd.Series(dtype=object))
    bd = pd.DataFrame([{"date": d, "kite": v[KITE], "icici": v[ICICI], "dhan": v[DHAN], "none": v[NONE],
                        "no_bhav_row": v[NO_BHAV_ROW]} for d, v in sorted(by_date.items())],
                      columns=["date", "kite", "icici", "dhan", "none", "no_bhav_row"])

    tot = {c: int(bs[c].sum()) for c in ("traded_days", "kite", "icici", "dhan", "none", "both", "kite_day_empty",
                                         "no_bhav_row")}
    by_src = summary.groupby("source")["days"].sum() if len(summary) else pd.Series(dtype=int)
    none_split = none_df["reason"].value_counts()
    say("")
    say(f"traded stock-days {tot['traded_days']:,} = KITE {tot['kite']:,} + ICICI {tot['icici']:,} + "
        f"DHAN {tot['dhan']:,} + NONE {tot['none']:,}; both sources have minutes on {tot['both']:,}")
    say(f"Kite DAY_EMPTY days loaded from Kite: {tot['kite_day_empty']:,}; NO_BHAV_ROW days (not loaded by default): "
        f"{tot['no_bhav_row']:,} in {int((bs['no_bhav_row'] > 0).sum())} stocks, "
        f"{int((nb_df['kite_volume'].fillna(0) > 0).sum()) if len(nb_df) else 0} of them with Kite volume")
    say(f"frozen stocks (token review PENDING / REJECTED): {int(bs['frozen'].sum())}")
    say("")
    say("NONE days by reason:")
    for r, k in none_split.items():
        say(f"  {r:<45} {k:>10,}")
    say("")
    say("days by source (summary.csv):")
    for src in (KITE, ICICI, DHAN, NONE):
        say(f"  {src:<6} {int(by_src.get(src, 0)):>12,}")
    checks = [
        ("traded = KITE + ICICI + DHAN + NONE", tot["traded_days"],
         tot["kite"] + tot["icici"] + tot["dhan"] + tot["none"]),
        ("summary.csv days = by_stock traded_days", int(summary["days"].sum()) if len(summary) else 0,
         tot["traded_days"]),
        ("summary KITE = by_stock kite", int(by_src.get(KITE, 0)), tot["kite"]),
        ("summary ICICI = by_stock icici", int(by_src.get(ICICI, 0)), tot["icici"]),
        ("summary DHAN = by_stock dhan", int(by_src.get(DHAN, 0)), tot["dhan"]),
        ("summary NONE = by_stock none", int(by_src.get(NONE, 0)), tot["none"]),
        ("none_days.csv rows = by_stock none", len(none_df), tot["none"]),
        ("dhan_days.csv rows = by_stock dhan", len(dhan_df), tot["dhan"]),
        ("NONE reasons sum = by_stock none", int(none_split.sum()), tot["none"]),
        ("overlap.csv rows = by_stock both", len(over_df), tot["both"]),
        ("no_bhav_row.csv rows = by_stock no_bhav_row", len(nb_df), tot["no_bhav_row"]),
        ("by_date traded = by_stock traded_days",
         int(bd[["kite", "icici", "dhan", "none"]].to_numpy().sum()), tot["traded_days"]),
        ("by_date no_bhav_row = by_stock no_bhav_row", int(bd["no_bhav_row"].sum()), tot["no_bhav_row"]),
    ]
    say("")
    ok_all = True
    for name, a, b in checks:
        ok = a == b
        ok_all &= ok
        say(f"  {'OK  ' if ok else 'FAIL'} {name}: {a:,} vs {b:,}")

    changed = busy(folder) or [p for p, m in before.items() if _mtime(p) != m]
    cur, peak = md.memory()
    say("")
    say(f"stocks {len(bs)}, {time.time() - t0:.0f} s, peak memory {peak / 2**20:.0f} MB")
    if changed:
        say("STORES CHANGED DURING THE RUN (a lock was taken): re-run. " + "; ".join(map(str, changed)))
    os.makedirs(out)
    head = "# stores changed during the run: re-run\n" if changed else ""
    sm.write_text(os.path.join(out, "summary.csv"), head + summary.to_csv(index=False, lineterminator="\n"))
    sm.write_csv(bs, os.path.join(out, "by_stock.csv"))
    sm.write_csv(bd, os.path.join(out, "by_date.csv"))
    sm.write_csv(over_df, os.path.join(out, "overlap.csv"))
    sm.write_csv(none_df, os.path.join(out, "none_days.csv"))
    sm.write_csv(dhan_df, os.path.join(out, "dhan_days.csv"))
    sm.write_csv(nb_df, os.path.join(out, "no_bhav_row.csv"))
    sm.write_text(os.path.join(out, "report.txt"), "\n".join(report_lines) + "\n")
    log(f"written: {out}")
    if changed:
        return 1
    return 0 if ok_all else 1


def main(argv=None):
    p = argparse.ArgumentParser(prog="python -m backfill.equity.minute_combined",
                                description="Combined Kite + ICICI + Dhan 1-minute day sources (read only).")
    sub = p.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("report", help="counts per source and reason; writes only a new output folder")
    r.add_argument("--folder", help="equity data folder (absolute; default EQUITY_DATA_DIR)")
    r.add_argument("--out", help="new output folder (default <folder>/analysis/combined_<IST date>)")
    r.add_argument("--stocks", help="comma-separated security_ids or symbols (default: every STOCK)")
    a = p.parse_args(argv)
    if a.folder and not os.path.isabs(a.folder):
        p.error("--folder must be absolute")
    stocks = [x.strip() for x in a.stocks.split(",") if x.strip()] if a.stocks else None
    try:
        return report(a.folder, a.out, stocks)
    except mp.MinutePlanError as e:
        print(f"Not run: {e}")
        return 2


if __name__ == "__main__":
    sys.exit(main())
