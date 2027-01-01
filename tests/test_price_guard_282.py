"""#282: the price guard in the combined 1-minute loader (minute_combined.py, price_guard.py, icici_store.py) on the
synthetic world of tests/test_minute_combined.py / tests/test_dhan_loader_260.py (real bhavcopy store, master, factors,
exits; hand-written Kite / ICICI / Dhan stores with days.parquet rows holding the minute_* and bhav_* columns).
No network; .env is never read (config.load_env stubbed); the stores are only read."""
import ast
import os
import shutil
from datetime import date, datetime

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import requests

import config
from backfill.equity import adjustments as adj
from backfill.equity import audit
from backfill.equity import audit_prices as ap
from backfill.equity import dhan_store as ds
from backfill.equity import icici_store as st
from backfill.equity import minute_combined as mc
from backfill.equity import minute_plan as mp
from backfill.equity import minute_store as ms
from backfill.equity import price_guard as pg
from backfill.equity import security_master as sm
from backfill.equity import special_sessions as ss
from tests.test_equity_imports import EQUITY, imported_names, violations
from tests.test_icici_plan import DAYS, build_world, hashes, q, sid


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    def refuse(*a, **k):
        raise AssertionError("a test tried to reach the network")
    monkeypatch.setattr(requests.Session, "request", refuse)
    monkeypatch.setattr(config, "load_env", lambda: {})


@pytest.fixture(scope="module")
def base(tmp_path_factory):
    f = str(tmp_path_factory.mktemp("guard282") / "data")
    mpatch = pytest.MonkeyPatch()
    mpatch.setattr(config, "load_env", lambda: {})
    build_world(f)
    mpatch.undo()
    ref = os.path.dirname(ss.data_copy(f))
    os.makedirs(ref, exist_ok=True)
    pd.DataFrame([], columns=ss.COLUMNS).to_csv(ss.data_copy(f), index=False)
    return f


@pytest.fixture
def fresh(tmp_path, base):
    f = str(tmp_path / "data")
    shutil.copytree(base, f)
    return f


# ---- helpers: the synthetic stores with the price columns ----

def year_path(f):
    return os.path.join(mp.store_dir(f), "2015.parquet")


def year_rows(f):
    return pq.read_table(year_path(f)).to_pandas()


def write_year(f, df):
    pq.write_table(pa.Table.from_pandas(df, preserve_index=False), year_path(f))


def bhav_fields(f, s, day):
    h = sm.history(s, day, day, f)
    if not len(h):
        return {"bhav_close": np.nan, "bhav_high": np.nan, "bhav_low": np.nan}
    r = h.iloc[0]
    return {"bhav_close": float(r["close"]), "bhav_high": float(r["high"]), "bhav_low": float(r["low"])}


def set_bhav(f, s, day, close, high, low, last=None):
    """Set the stock's 2015 bhavcopy row (all its series) of one day; last = close when not given."""
    df = year_rows(f)
    h = sm.history(s, day, day, f)
    assert len(h), "no bhavcopy row for that day"
    isin = h.iloc[0]["isin"]
    mask = np.array([sm.as_date(x) == day for x in df["date"]]) & (df["isin"] == isin)
    assert mask.any()
    df.loc[mask, "close"] = close
    df.loc[mask, "high"] = high
    df.loc[mask, "low"] = low
    df.loc[mask, "last"] = close if last is None else last
    write_year(f, df)


def add_year_row(f, s, day, series, volume, last, close, high, low):
    """Add a second EQ / BE / BZ row of the same stock and day to the bhavcopy year file."""
    df = year_rows(f)
    h = sm.history(s, day, day, f)
    isin = h.iloc[0]["isin"]
    mask = np.array([sm.as_date(x) == day for x in df["date"]]) & (df["isin"] == isin) & (df["series"] == "EQ")
    base = df.loc[mask].iloc[0].to_dict()
    base.update({"series": series, "volume": volume, "last": last, "close": close, "high": high, "low": low})
    write_year(f, pd.concat([df, pd.DataFrame([base], columns=df.columns)], ignore_index=True))


def mk_bars(day, times, price=100.0, step=0.0, volume=100):
    out = []
    for k, t in enumerate(times):
        h, m = map(int, t.split(":"))
        p = round(price + step * k, 2)
        out.append({"date": datetime(day.year, day.month, day.day, h, m), "open": p, "high": round(p + 0.5, 2),
                    "low": round(p - 0.5, 2), "close": p, "volume": volume})
    return out


def kite_day(f, s, day, close=None, high=None, low=None, check="OK", minute_rows=3, minute_volume=300.0,
             minute_scale=1.0, ratio=1.0):
    """A Kite days.parquet row with the price-guard columns; close / high / low are the loaded day values."""
    b = bhav_fields(f, s, day)
    lc = b["bhav_close"] if close is None else close
    lh = b["bhav_high"] if high is None else high
    ll = b["bhav_low"] if low is None else low
    k = minute_scale * ratio
    return {"date": day, "symbol": "X", "kind": "MULTIPLICATIVE", "ratio": ratio, "kite_multiplier": np.nan,
            "kite_difference": np.nan, "vol_ratio": 1.0, "minute_scale": minute_scale,
            "minute_volume_scale": 1.0, "minute_rows": minute_rows, "check": check,
            "minute_volume": minute_volume, "minute_open": lc / k, "minute_high": lh / k,
            "minute_low": ll / k, "minute_close": lc / k, "kite_close": lc, **b, "our_factor": 1.0}


def icici_day(f, s, day, close=None, high=None, low=None, scale=1.0, check="OK", minute_rows=3,
              minute_volume=300.0):
    """An ICICI days.parquet row with the price-guard columns; close / high / low are the loaded day values."""
    b = bhav_fields(f, s, day)
    lc = b["bhav_close"] if close is None else close
    lh = b["bhav_high"] if high is None else high
    ll = b["bhav_low"] if low is None else low
    return {"date": day, "symbol": "X", "icici_scale": scale, "icici_volume_scale": 1.0,
            "minute_rows": minute_rows, "check": check, "minute_volume": minute_volume,
            "minute_open": lc / scale, "minute_high": lh / scale, "minute_low": ll / scale,
            "minute_close": lc / scale, **b, "our_factor": 1.0}


def row_bars(row, times=("09:15", "15:29")):
    """Stored bars that fit a days.parquet row: each has the row's stored close, high and low."""
    c, h, lo = (float(row[f"minute_{x}"]) for x in ("close", "high", "low"))
    return [{**b, "open": c, "high": h, "low": lo, "close": c} for b in mk_bars(row["date"], times)]


def write_kite(f, s, rows, bar_groups=()):
    path = ms.stock_dir(f, s)
    os.makedirs(path, exist_ok=True)
    ms.write_days(pd.DataFrame(rows), os.path.join(path, ms.DAYS_FILE))
    flat = [c for g in bar_groups for c in g]
    if flat:
        ms.write_minutes(ms.minute_frame(flat), os.path.join(path, "2015.parquet"))


def write_icici(f, s, rows, bar_groups=()):
    path = st.stock_dir(f, s)
    os.makedirs(path, exist_ok=True)
    ms.write_days(pd.DataFrame(rows), os.path.join(path, ms.DAYS_FILE))
    flat = []
    for g in bar_groups:
        flat += [{"datetime": c["date"].strftime("%Y-%m-%d %H:%M:%S"),
                  **{k: c[k] for k in ("open", "high", "low", "close", "volume")}} for c in g]
    if flat:
        ms.write_minutes(st.minute_frame(flat), os.path.join(path, "2015.parquet"))


def write_special(f, rows):
    p = ss.data_copy(f)
    os.makedirs(os.path.dirname(p), exist_ok=True)
    pd.DataFrame(rows, columns=ss.COLUMNS).to_csv(p, index=False)


def special_row(day, kind, start="", end="", in_bhavcopy="yes"):
    return {"date": str(day), "weekday": ss.WEEKDAYS[day.weekday()], "kind": kind, "start": start, "end": end,
            "in_bhavcopy": in_bhavcopy, "evidence": "test", "note": ""}


def put_dhan(f, s, day, cands):
    frame = ds.minute_frame(cands)
    p = [c["close"] for c in cands]
    bhav = {"open": cands[0]["open"], "high": max(c["high"] for c in cands),
            "low": min(c["low"] for c in cands), "close": p[-1], "last": p[-1],
            "volume": sum(c["volume"] for c in cands)}
    info = {"date": day, "symbol": "X", "series": "EQ", "isin": "INE", "dhan_id": "1", "match": "ISIN"}
    row_ = ds.day_row(frame, info, bhav)
    ds.write_day(ds.out_dir(f), s, day, frame, row_)
    return row_


def day_map(m):
    return dict(m.groupby(m["ts"].dt.date)["ts"].agg(lambda s: [x.strftime("%H:%M") for x in s]))


# ---- (1) BRITANNIA: ICICI 915.00 against 1,831.50 ----

def skipped(t):
    """The skipped days of a day table (a list of dicts in attrs) as a frame."""
    assert isinstance(t.attrs["guard"], list)
    return pd.DataFrame(t.attrs["guard"], columns=mc.GUARD_COLUMNS)


def test_britannia_icici_day_is_left_out(fresh):
    f = fresh
    s = sid(f, "DEADA")
    d1, bad, d3 = DAYS[1], DAYS[2], DAYS[3]
    set_bhav(f, s, bad, 1831.50, 1850.00, 1815.00)
    rows = [icici_day(f, s, d1), icici_day(f, s, bad, close=915.00, high=920.00, low=910.00), icici_day(f, s, d3)]
    write_icici(f, s, rows, [row_bars(x) for x in rows])
    t = mc.day_sources(s, d1, d3, folder=f)
    r = t[t["date"] == bad].iloc[0]
    assert (r.source, r.reason, r.day_flags, r.traded) == ("NONE", "PRICE_OFF_CLOSE", "", True)
    old = mc.day_sources(s, d1, d3, folder=f, guard=False)
    oldr = old[old["date"] == bad].iloc[0]
    assert (oldr.source, oldr.reason) == ("ICICI", "NO_KITE_FOLDER")
    for c in mc.DAY_COLUMNS:
        if c not in ("source", "reason", "day_flags"):
            assert r[c] == oldr[c] or (pd.isna(r[c]) and pd.isna(oldr[c])), c
    g = skipped(t)
    assert list(g.columns) == mc.GUARD_COLUMNS and len(g) == 1
    x = g.iloc[0]
    co = min(abs(915.0 / 1831.5 - 1), abs(915.0 / 1831.5 - 1))
    hl = max(abs(920.0 / 1850.0 - 1), abs(910.0 / 1815.0 - 1))
    assert (x["date"], x["source"], x["list"]) == (bad, "ICICI", "CLOSE")
    assert (x["loaded_close"], x["loaded_high"], x["loaded_low"]) == (915.0, 920.0, 910.0)
    assert (x["bhav_close"], x["bhav_last"], x["bhav_high"], x["bhav_low"]) == \
        (1831.5, 1831.5, 1850.0, 1815.0)
    assert (x["close_off_pct"], x["hl_off_pct"]) == (round(co * 100, 2), round(hl * 100, 2))
    m = mc.load_minute_best(s, d1, d3, folder=f)
    assert bad not in set(m["ts"].dt.date)
    assert m.attrs["guard"].equals(g)
    oldm = mc.load_minute_best(s, d1, d3, folder=f, guard=False)
    assert bad in set(oldm["ts"].dt.date)
    for day in (d1, d3):
        a = m[m["ts"].dt.date == day].reset_index(drop=True)
        b = oldm[oldm["ts"].dt.date == day].reset_index(drop=True)
        pd.testing.assert_frame_equal(a, b)
    assert list(m.attrs["days"].loc[m.attrs["days"]["date"] == bad, "source"]) == ["NONE"]


# ---- (2) TIL: Kite at 53 times the bhavcopy ----

def test_kite_junk_scale_til_day_is_left_out(fresh):
    f = fresh
    s = sid(f, "DEADA")
    d0, bad, d2 = DAYS[4], DAYS[5], DAYS[6]
    b = bhav_fields(f, s, bad)
    rows = [kite_day(f, s, d0),
            kite_day(f, s, bad, close=b["bhav_close"] * 53, high=b["bhav_high"] * 53, low=b["bhav_low"] * 53),
            kite_day(f, s, d2)]
    write_kite(f, s, rows, [row_bars(x) for x in rows])
    write_icici(f, s, [icici_day(f, s, bad)], [mk_bars(bad, ["09:15"], 50.0)])   # good ICICI minutes: no fallback
    t = mc.day_sources(s, d0, d2, folder=f)
    r = t[t["date"] == bad].iloc[0]
    assert (r.source, r.reason, r.day_flags) == ("NONE", "PRICE_OFF_CLOSE", "")
    g = skipped(t)
    assert len(g) == 1 and g.iloc[0]["source"] == "KITE" and g.iloc[0]["list"] == "CLOSE"
    assert g.iloc[0]["loaded_close"] == pytest.approx(b["bhav_close"] * 53)
    m = mc.load_minute_best(s, d0, d2, folder=f)
    assert bad not in set(m["ts"].dt.date) and set(m["source"]) == {"KITE"}


# ---- (3) DHANI: right close, high 420.0 against 45.8 ----

def test_highlow_case_dhani_is_left_out(fresh):
    f = fresh
    s = sid(f, "DEADA")
    bad = DAYS[7]
    set_bhav(f, s, bad, 45.0, 45.8, 44.0)
    x = kite_day(f, s, bad, close=45.0, high=420.0, low=44.0)
    write_kite(f, s, [x], [row_bars(x)])
    t = mc.day_sources(s, bad, bad, folder=f)
    r = t.iloc[0]
    assert (r.source, r.reason, r.day_flags) == ("NONE", "PRICE_OFF_HIGHLOW", "")
    g = skipped(t)
    assert len(g) == 1 and (g.iloc[0]["list"], g.iloc[0]["source"]) == ("HIGHLOW", "KITE")
    hl = max(abs(420.0 / 45.8 - 1), abs(44.0 / 44.0 - 1))
    assert g.iloc[0]["bhav_high"] == 45.8 and g.iloc[0]["loaded_high"] == 420.0
    assert g.iloc[0]["close_off_pct"] == 0.0
    assert g.iloc[0]["hl_off_pct"] == round(hl * 100, 2)
    with pytest.raises(ms.NoMinuteData, match="price guard left out 1 day"):
        mc.load_minute_best(s, bad, bad, folder=f)


# ---- (4) the limits: close 4.9 / 5.1 %, high and low 19 / 21 % ----

def test_price_limits_close_high_low(fresh):
    f = fresh
    s = sid(f, "DEADA")
    days = DAYS[1:7]
    for d in days:
        set_bhav(f, s, d, 100.0, 100.0, 100.0)
    spec = {days[0]: {"close": 104.9}, days[1]: {"close": 105.1}, days[2]: {"high": 119.0},
            days[3]: {"low": 81.0}, days[4]: {"high": 121.0}, days[5]: {"low": 79.0}}
    rows = [icici_day(f, s, d, **{"close": 100.0, "high": 100.0, "low": 100.0, **spec[d]}) for d in days]
    write_icici(f, s, rows, [row_bars(x) for x in rows])
    t = mc.day_sources(s, days[0], days[-1], folder=f).set_index("date")
    assert t.loc[days[0], "source"] == "ICICI" and t.loc[days[0], "reason"] == "NO_KITE_FOLDER"
    assert (t.loc[days[1], "source"], t.loc[days[1], "reason"]) == ("NONE", "PRICE_OFF_CLOSE")
    assert (t.loc[days[2], "source"], t.loc[days[2], "reason"]) == ("NONE", "PRICE_OUT_OF_RANGE")   # high 19 % off: false minutes
    assert (t.loc[days[3], "source"], t.loc[days[3], "reason"]) == ("NONE", "PRICE_OUT_OF_RANGE")   # low 19 % off: false minutes
    assert (t.loc[days[4], "source"], t.loc[days[4], "reason"]) == ("NONE", "PRICE_OFF_HIGHLOW")
    assert (t.loc[days[5], "source"], t.loc[days[5], "reason"]) == ("NONE", "PRICE_OFF_HIGHLOW")
    assert set(skipped(t)["date"]) == {days[1], days[2], days[3], days[4], days[5]}


# ---- (5) close far from NSE close but near LAST ----

def test_close_far_from_close_near_last_loads(fresh):
    f = fresh
    s = sid(f, "DEADA")
    d = DAYS[1]
    set_bhav(f, s, d, 100.0, 110.0, 99.0, last=108.0)
    write_kite(f, s, [kite_day(f, s, d, close=107.0, high=110.0, low=99.0)],
               [mk_bars(d, ["09:15"], 107.0)])
    t = mc.day_sources(s, d, d, folder=f)
    assert (t.iloc[0]["source"], t.iloc[0]["reason"]) == ("KITE", "KITE")
    assert len(skipped(t)) == 0
    m = mc.load_minute_best(s, d, d, folder=f)
    assert len(m) == 1 and m["source"].iat[0] == "KITE"


# ---- (6) missing prices ----

def test_missing_prices_are_judged_or_not_bad(fresh):
    f = fresh
    s = sid(f, "DEADA")
    d_bad, d_ok, d_nan = DAYS[1], DAYS[2], DAYS[3]
    set_bhav(f, s, d_bad, 200.0, 205.0, 195.0)
    set_bhav(f, s, d_ok, 100.0, 105.0, 95.0)
    row_bad = icici_day(f, s, d_bad, close=100.0, high=205.0, low=195.0)
    row_bad["bhav_close"] = np.nan                                     # judged on LAST 200: 50 % off -> CLOSE
    row_ok = icici_day(f, s, d_ok, close=99.0, high=105.0, low=95.0)
    row_ok["bhav_close"] = np.nan                                      # judged on LAST 100: 1 % off -> loads
    row_nan = icici_day(f, s, d_nan)
    for c in ("minute_open", "minute_high", "minute_low", "minute_close", "bhav_close", "bhav_high", "bhav_low"):
        row_nan[c] = np.nan                                            # no price at all -> loads
    write_icici(f, s, [row_bad, row_ok, row_nan],
                [row_bars(row_bad), row_bars(row_ok), mk_bars(d_nan, ["09:15"], 100.0)])
    t = mc.day_sources(s, d_bad, d_nan, folder=f).set_index("date")
    assert (t.loc[d_bad, "source"], t.loc[d_bad, "reason"]) == ("NONE", "PRICE_OFF_CLOSE")
    assert t.loc[d_ok, "source"] == "ICICI"
    assert t.loc[d_nan, "source"] == "ICICI"
    g = skipped(t)
    assert list(g["date"]) == [d_bad] and g.iloc[0]["bhav_last"] == 200.0
    assert g.iloc[0]["bhav_close"] == 200.0                            # filled from the bhavcopy
    m = mc.load_minute_best(s, d_ok, d_nan, folder=f)
    assert set(m["ts"].dt.date) == {d_ok, d_nan}


# ---- (7) guard=False is the old result ----

def test_guard_false_is_the_old_result(fresh):
    f = fresh
    s = sid(f, "DEADA")
    d0, bad, d2 = DAYS[1], DAYS[2], DAYS[3]
    set_bhav(f, s, bad, 1831.50, 1850.0, 1815.0)
    write_icici(f, s, [icici_day(f, s, d0), icici_day(f, s, bad, close=915.0, high=920.0, low=910.0),
                       icici_day(f, s, d2)],
                [mk_bars(d0, ["09:15"], 100.0), mk_bars(bad, ["09:15"], 915.0), mk_bars(d2, ["09:15"], 101.0)])
    t_no = mc.day_sources(s, d0, d2, folder=f, guard=False)
    old = mc.stock_sources(f, s, mc.traded_days(sm.history(s, d0, d2, f)), mc.Context(f), d0, d2)
    pd.testing.assert_frame_equal(t_no, old)
    assert list(skipped(t_no).columns) == mc.GUARD_COLUMNS and len(skipped(t_no)) == 0
    assert t_no.attrs["security_id"] == s
    m_no = mc.load_minute_best(s, d0, d2, folder=f, guard=False)
    assert set(m_no["ts"].dt.date) == {d0, bad, d2}
    assert set(m_no.attrs) == {"days", "clean", "guard", "cut", "negative_volume_dropped"}
    assert len(m_no.attrs["guard"]) == 0 and m_no.attrs["negative_volume_dropped"] == 0
    direct = st.load_minute_icici(s, d0, d2, folder=f)
    pd.testing.assert_frame_equal(m_no[mc.BAR_COLUMNS[:-1]].reset_index(drop=True),
                                  direct[mc.BAR_COLUMNS[:-1]].reset_index(drop=True))
    m_yes = mc.load_minute_best(s, d0, d2, folder=f)
    assert bad not in set(m_yes["ts"].dt.date)


# ---- (8) days.parquet without the needed columns is not checked ----

def test_days_without_the_needed_columns_are_not_checked(fresh):
    f = fresh
    s = sid(f, "DEADA")
    d0, d1 = DAYS[1], DAYS[2]
    path = ms.stock_dir(f, s)
    os.makedirs(path, exist_ok=True)
    rows = [{"date": d, "symbol": "X", "kind": "MULTIPLICATIVE", "ratio": 1.0, "kite_multiplier": np.nan,
             "kite_difference": np.nan, "vol_ratio": 1.0, "minute_scale": 1.0, "minute_volume_scale": 1.0,
             "minute_rows": 2, "check": "OK", "minute_volume": 200.0, "our_factor": 1.0} for d in (d0, d1)]
    ms.write_days(pd.DataFrame(rows), os.path.join(path, ms.DAYS_FILE))
    ms.write_minutes(ms.minute_frame(mk_bars(d0, ["09:15", "15:29"], 100.0)
                                     + mk_bars(d1, ["09:15", "15:29"], 101.0)),
                     os.path.join(path, "2015.parquet"))
    t = mc.day_sources(s, d0, d1, folder=f)
    assert set(t["source"]) == {"KITE"} and len(skipped(t)) == 0
    m = mc.load_minute_best(s, d0, d1, folder=f)
    assert len(m) == 4 and set(m["source"]) == {"KITE"}
    # an ICICI file with minute_* but no bhav_* columns is not checked either
    ipath = st.stock_dir(f, s)
    os.makedirs(ipath, exist_ok=True)
    irows = [{"date": d, "symbol": "X", "icici_scale": 1.0, "icici_volume_scale": 1.0, "minute_rows": 2,
              "check": "OK", "minute_volume": 200.0, "minute_open": 9e6, "minute_high": 9e6,
              "minute_low": 9e6, "minute_close": 9e6, "our_factor": 1.0} for d in (d0, d1)]
    ms.write_days(pd.DataFrame(irows), os.path.join(ipath, ms.DAYS_FILE))
    t2 = mc.day_sources(s, d0, d1, folder=f)
    assert len(skipped(t2)) == 0 and set(t2["source"]) == {"KITE"}


# ---- (9) NO_BHAV_ROW and DHAN days are untouched ----

def test_no_bhav_row_and_dhan_days_are_untouched(fresh):
    f = fresh
    s = sid(f, "DEADA")
    sat = date(2015, 1, 3)
    assert sat.weekday() == 5 and sat not in set(DAYS[:5])
    d_dhan = DAYS[8]
    write_kite(f, s, [kite_day(f, s, sat, close=1e6, high=1e6, low=1e6)],
               [mk_bars(sat, ["10:00"], 500.0)])
    row_ = put_dhan(f, s, d_dhan, mk_bars(d_dhan, ["09:15", "15:29"], 100.0))
    assert row_["check"] == "OK" and row_["session_close"] == 100.0
    t = mc.day_sources(s, sat, d_dhan, folder=f).set_index("date")
    assert (t.loc[sat, "traded"], t.loc[sat, "source"], t.loc[sat, "reason"]) == (False, "KITE", "NO_BHAV_ROW")
    assert t.loc[d_dhan, "source"] == "DHAN"
    assert len(skipped(t)) == 0
    m = mc.load_minute_best(s, sat, d_dhan, folder=f, include_no_trade=True)
    assert set(m.loc[m["ts"].dt.date == sat, "source"]) == {"KITE"}
    assert set(m.loc[m["ts"].dt.date == d_dhan, "source"]) == {"DHAN"}
    m2 = mc.load_minute_best(s, sat, d_dhan, folder=f)
    assert sat not in set(m2["ts"].dt.date) and d_dhan in set(m2["ts"].dt.date)


# ---- (10) all days bad ----

def test_all_days_bad_raises_with_the_count(fresh):
    f = fresh
    s = sid(f, "DEADA")
    d0, d1 = DAYS[1], DAYS[2]
    set_bhav(f, s, d0, 100.0, 110.0, 90.0)
    set_bhav(f, s, d1, 100.0, 110.0, 90.0)
    write_icici(f, s, [icici_day(f, s, d0, close=150.0, high=110.0, low=90.0),
                       icici_day(f, s, d1, close=50.0, high=110.0, low=90.0)],
                [mk_bars(d0, ["09:15"], 150.0), mk_bars(d1, ["09:15"], 50.0)])
    with pytest.raises(ms.NoMinuteData) as e:
        mc.load_minute_best(s, d0, d1, folder=f)
    assert "price guard left out 2 days" in str(e.value)
    m = mc.load_minute_best(s, d0, d1, folder=f, guard=False)
    assert len(m) == 2


# ---- (11) the guard's list equals audit_prices.PriceCheck on the same store ----

def test_guard_list_equals_audit_price_check(fresh):
    f = fresh
    s = sid(f, "DEADA")
    days = DAYS[:40]
    rng = np.random.default_rng(282)
    rows, bars_ = [], []
    for i, day in enumerate(days):
        b = bhav_fields(f, s, day)
        bc, bh, bl = b["bhav_close"], b["bhav_high"], b["bhav_low"]
        lc, lh, ll = bc, bh, bl
        kind = int(rng.integers(0, 7))
        if kind == 1:
            lc = bc * (1 + (1 if rng.random() < 0.5 else -1) * rng.uniform(0.02, 0.049))
        elif kind == 2:
            lc = bc * (1 + (1 if rng.random() < 0.5 else -1) * rng.uniform(0.051, 0.15))
        elif kind == 3:
            lh = bh * (1 + rng.uniform(0.21, 0.40))
        elif kind == 4:
            ll = bl * (1 - rng.uniform(0.21, 0.40))
        elif kind == 5:
            lh = bh * (1 + rng.uniform(0.002, 0.009))     # within the false-minute limit (#298)
            ll = bl * (1 - rng.uniform(0.002, 0.009))
        lh, ll = max(lh, lc), min(ll, lc)
        if i % 2 == 0:
            rows.append(kite_day(f, s, day, close=lc, high=lh, low=ll,
                                 minute_scale=float(rng.choice([1.0, 0.5, 2.0])), ratio=1.0))
        else:
            rows.append(icici_day(f, s, day, close=lc, high=lh, low=ll,
                                  scale=float(rng.choice([1.0, 2.0, 0.5]))))
        bars_.append(row_bars(rows[-1]))
    write_kite(f, s, [r for r, d in zip(rows, days) if days.index(d) % 2 == 0],
               [b for b, d in zip(bars_, days) if days.index(d) % 2 == 0])
    write_icici(f, s, [r for r, d in zip(rows, days) if days.index(d) % 2 == 1],
                [b for b, d in zip(bars_, days) if days.index(d) % 2 == 1])
    t_plain = mc.day_sources(s, days[0], days[-1], folder=f, guard=False)
    t_guard = mc.day_sources(s, days[0], days[-1], folder=f)
    assert set(t_plain["source"]) == {"KITE", "ICICI"}
    g = skipped(t_guard).sort_values("date", kind="stable").reset_index(drop=True)
    pc = ap.PriceCheck(f, audit.Manual(None), date(2015, 12, 31), {s: "DEADA"}, log=q)
    pc.stock(s, t_plain)
    assert pc.errors == 0
    rows = pc.frame().sort_values("date", kind="stable").reset_index(drop=True)
    assert set(rows["list"]) == {"CLOSE", "HIGHLOW"}
    assert list(g["date"]) == list(rows["date"])
    assert list(g["list"]) == list(rows["list"])
    assert list(g["source"]) == list(rows["source"])
    for c in ("loaded_close", "loaded_high", "loaded_low", "bhav_close", "bhav_last", "bhav_high", "bhav_low",
              "close_off_pct", "hl_off_pct"):
        assert np.allclose(g[c].to_numpy(float), rows[c].to_numpy(float), rtol=1e-6, atol=0.0101), c
    tg = t_guard.set_index("date")
    for x in g.to_dict("records"):
        assert tg.loc[x["date"], "source"] == "NONE"
        assert tg.loc[x["date"], "reason"] == f"PRICE_OFF_{x['list']}"
        assert tg.loc[x["date"], "day_flags"] == ""
    assert set(t_guard.loc[t_guard["source"] == "NONE", "date"]) == set(g["date"])


# ---- (12) the audit still lists the days and gets no new gap; stock_sources unchanged ----

def test_audit_still_lists_them_and_gets_no_new_gap(fresh):
    f = fresh
    s = sid(f, "DEADA")
    all_days = DAYS[:51]
    bad = all_days[10]
    set_bhav(f, s, bad, 1831.50, 1850.00, 1815.00)
    rows = [icici_day(f, s, d, close=915.0, high=920.0, low=910.0) if d == bad else icici_day(f, s, d)
            for d in all_days]
    write_icici(f, s, rows, [row_bars(x) for x in rows])
    t_guard = mc.day_sources(s, all_days[0], all_days[-1], folder=f).set_index("date")
    assert (t_guard.loc[bad, "source"], t_guard.loc[bad, "reason"]) == ("NONE", "PRICE_OFF_CLOSE")
    plain = mc.stock_sources(f, s, mc.traded_days(sm.history(s, all_days[0], all_days[-1], f)),
                             mc.Context(f), all_days[0], all_days[-1])
    no_guard = mc.day_sources(s, all_days[0], all_days[-1], folder=f, guard=False)
    pd.testing.assert_frame_equal(plain, no_guard)
    assert plain.set_index("date").loc[bad, "source"] == "ICICI"
    prices = ap.PriceCheck(f, audit.Manual(None), date(2015, 12, 31), {s: "DEADA"}, log=q)
    gaps, flags = audit.audit_equity(f, [s], {s: "DEADA"}, audit.Manual(None),
                                     datetime(2015, 12, 31, 12, 0, tzinfo=mp.IST), log=q, plan_days={},
                                     prices=prices)
    assert gaps == []
    assert all("PRICE_OFF" not in str(g.get("evidence", "")) for g in gaps)
    pc = prices.frame()
    assert list(pc["date"]) == [bad] and list(pc["list"]) == ["CLOSE"] and list(pc["source"]) == ["ICICI"]


# ---- (13) negative ICICI volume ----

def test_negative_icici_volume_dropped_with_guard(fresh):
    f = fresh
    s = sid(f, "DEADA")
    d0, d1 = DAYS[1], DAYS[2]
    neg = {**mk_bars(d0, ["09:16"], 101.0)[0], "volume": -5}
    write_icici(f, s, [icici_day(f, s, d0), icici_day(f, s, d1)],
                [mk_bars(d0, ["09:15"], 100.0) + [neg], mk_bars(d1, ["09:15"], 102.0)])
    m_def = st.load_minute_icici(s, d0, d0, folder=f)
    assert len(m_def) == 2 and int(m_def["volume"].min()) == 0
    assert m_def.attrs["negative_volume_dropped"] == 0
    assert m_def.attrs["clean"]["volume_set_zero"] == 1
    m_drop = st.load_minute_icici(s, d0, d0, folder=f, drop_negative_volume=True)
    assert len(m_drop) == 1 and m_drop["ts"].iat[0].strftime("%H:%M") == "09:15"
    assert m_drop.attrs["negative_volume_dropped"] == 1
    assert m_drop.attrs["clean"]["volume_set_zero"] == 0
    m = mc.load_minute_best(s, d0, d1, folder=f)
    assert len(m) == 2 and set(m["volume"].astype(int)) == {100}
    assert m.attrs["negative_volume_dropped"] == 1
    assert m.attrs["clean"]["ICICI"]["volume_set_zero"] == 0
    old = mc.load_minute_best(s, d0, d1, folder=f, guard=False)
    assert len(old) == 3 and int(old["volume"].min()) == 0
    assert old.attrs["negative_volume_dropped"] == 0
    assert old.attrs["clean"]["ICICI"]["volume_set_zero"] == 1
    # Kite bars unchanged: a negative Kite volume is still set to 0 and kept
    write_kite(f, s, [kite_day(f, s, DAYS[3])],
               [mk_bars(DAYS[3], ["09:15"], 100.0) + [{**mk_bars(DAYS[3], ["09:16"], 101.0)[0], "volume": -7}]])
    mk = mc.load_minute_best(s, DAYS[3], DAYS[3], folder=f)
    assert len(mk) == 2 and int(mk["volume"].min()) == 0
    assert mk.attrs["negative_volume_dropped"] == 0


# ---- (14) special session end ----

def test_special_session_end_cuts_late_bars(fresh):
    f = fresh
    s = sid(f, "DEADA")
    d_end, d_blank, d_norm = DAYS[4], DAYS[6], DAYS[8]
    write_special(f, [special_row(d_end, "OUTAGE", "09:15", "17:00"),
                      special_row(d_blank, "MUHURAT", "", "", in_bhavcopy="no")])
    write_kite(f, s, [kite_day(f, s, d) for d in (d_end, d_blank, d_norm)],
               [mk_bars(d_end, ["09:07", "09:15", "16:59", "17:00", "17:28"], 100.0),
                mk_bars(d_blank, ["09:15", "16:30", "17:30"], 101.0),
                mk_bars(d_norm, ["09:14", "09:15", "15:29", "15:30"], 102.0)])
    hm = day_map(mc.load_minute_best(s, d_end, d_norm, folder=f))
    assert hm[d_end] == ["09:07", "09:15", "16:59"]
    assert hm[d_blank] == ["09:15", "16:30", "17:30"]
    assert hm[d_norm] == ["09:15", "15:29"]
    full = day_map(mc.load_minute_best(s, d_end, d_norm, folder=f, regular_hours=False))
    assert full[d_end] == ["09:07", "09:15", "16:59", "17:00", "17:28"]
    assert full[d_blank] == ["09:15", "16:30", "17:30"]
    assert full[d_norm] == ["09:14", "09:15", "15:29", "15:30"]
    no_guard = day_map(mc.load_minute_best(s, d_end, d_norm, folder=f, guard=False))   # the old result: no end cut
    assert no_guard[d_end] == ["09:07", "09:15", "16:59", "17:00", "17:28"]
    assert no_guard[d_blank] == ["09:15", "16:30", "17:30"]
    assert no_guard[d_norm] == ["09:15", "15:29"]
    # a hand-made context without the new field still works (the old behaviour: special keeps every bar)
    class OldCtx:
        def __init__(self, folder):
            self.c = mc.Context(folder)

        def of(self, sid_):
            return {"match_kind": "", "plan_days": set(), "special": self.c.special, "frozen": False}

    old = day_map(mc.load_minute_best(s, d_end, d_norm, folder=f, context=OldCtx(f)))
    assert old[d_end] == ["09:07", "09:15", "16:59", "17:00", "17:28"]
    assert old[d_blank] == ["09:15", "16:30", "17:30"]
    assert old[d_norm] == ["09:15", "15:29"]
    ctx = mc.Context(f)
    del ctx.special_end
    hm2 = day_map(mc.load_minute_best(s, d_end, d_norm, folder=f, context=ctx))
    assert hm2[d_end] == ["09:07", "09:15", "16:59", "17:00", "17:28"]
    assert hm2[d_norm] == ["09:15", "15:29"]


# ---- (15) two EQ / BE rows on one day: LAST of the higher volume ----

def test_two_rows_on_one_day_last_of_the_higher_volume(fresh):
    f = fresh
    s = sid(f, "DEADA")
    d_hi, d_lo = DAYS[1], DAYS[2]
    b_hi, b_lo = bhav_fields(f, s, d_hi), bhav_fields(f, s, d_lo)
    v_hi = int(sm.history(s, d_hi, d_hi, f).iloc[0]["volume"])
    v_lo = int(sm.history(s, d_lo, d_lo, f).iloc[0]["volume"])
    add_year_row(f, s, d_hi, "BE", v_hi * 10, 2000.0, 2000.0, 2010.0, 1990.0)     # BE higher volume: LAST 2000
    add_year_row(f, s, d_lo, "BE", max(v_lo // 10, 1), 9999.0, 9999.0, 9999.0, 9999.0)   # BE lower: LAST stays EQ
    rows = [icici_day(f, s, d_hi, close=1000.0, high=b_hi["bhav_high"], low=b_hi["bhav_low"]),
            icici_day(f, s, d_lo, close=b_lo["bhav_close"], high=b_lo["bhav_high"], low=b_lo["bhav_low"])]
    rows[0]["bhav_close"] = np.nan
    rows[1]["bhav_close"] = np.nan
    write_icici(f, s, rows, [row_bars(x) for x in rows])
    t = mc.day_sources(s, d_hi, d_lo, folder=f).set_index("date")
    assert (t.loc[d_hi, "source"], t.loc[d_hi, "reason"]) == ("NONE", "PRICE_OFF_CLOSE")
    assert t.loc[d_lo, "source"] == "ICICI"
    g = skipped(t)
    assert list(g["date"]) == [d_hi] and g.iloc[0]["bhav_last"] == 2000.0
    assert g.iloc[0]["close_off_pct"] == 50.0


# ---- (16) prices="ours" gives the same skipped days as "raw" ----

def test_prices_ours_skips_the_same_days(fresh):
    f = fresh
    s = sid(f, "DEADA")
    d0, bad, d2 = DAYS[10], DAYS[11], DAYS[12]
    set_bhav(f, s, bad, 1831.50, 1850.00, 1815.00)
    write_icici(f, s, [icici_day(f, s, d0), icici_day(f, s, bad, close=915.0, high=920.0, low=910.0),
                       icici_day(f, s, d2)],
                [mk_bars(d0, ["09:15"], 100.0), mk_bars(bad, ["09:15"], 915.0), mk_bars(d2, ["09:15"], 102.0)])
    assert adj.factor_on(s, d0, f) != 1.0
    raw = mc.load_minute_best(s, d0, d2, folder=f, prices="raw")
    ours = mc.load_minute_best(s, d0, d2, folder=f, prices="ours")
    pd.testing.assert_frame_equal(raw.attrs["guard"], ours.attrs["guard"])
    assert set(raw.attrs["guard"]["date"]) == {bad}
    assert bad not in set(raw["ts"].dt.date) and bad not in set(ours["ts"].dt.date)
    assert not np.allclose(raw["close"].to_numpy(float), ours["close"].to_numpy(float))


# ---- (17) stores unchanged ----

def test_stores_unchanged(fresh):
    f = fresh
    s = sid(f, "DEADA")
    set_bhav(f, s, DAYS[2], 1831.50, 1850.0, 1815.0)
    write_icici(f, s, [icici_day(f, s, DAYS[1]), icici_day(f, s, DAYS[2], close=915.0, high=920.0, low=910.0),
                       icici_day(f, s, DAYS[3])],
                [mk_bars(DAYS[1], ["09:15"], 100.0), mk_bars(DAYS[2], ["09:15"], 915.0),
                 mk_bars(DAYS[3], ["09:15"], 102.0)])
    subs = ("equity_1min", "equity_1min_icici", "equity_1min_dhan", "NSE_CM_bhav", "security_master",
            "adjustments", "exits")
    before = {x: hashes(f, x) for x in subs}
    mc.day_sources(s, DAYS[1], DAYS[3], folder=f)
    mc.day_sources(s, DAYS[1], DAYS[3], folder=f, guard=False)
    mc.load_minute_best(s, DAYS[1], DAYS[3], folder=f)
    mc.load_minute_best(s, DAYS[1], DAYS[3], folder=f, guard=False)
    st.load_minute_icici(s, DAYS[1], DAYS[3], folder=f, drop_negative_volume=True)
    assert {x: hashes(f, x) for x in subs} == before


# ---- (18) equity import rules ----

def test_equity_import_rules_hold():
    sources = {}
    for name in ("price_guard.py", "minute_combined.py", "icici_store.py", "audit_prices.py"):
        with open(os.path.join(EQUITY, name), encoding="utf-8") as fh:
            text = fh.read()
        sources[name] = text
        assert violations(text, "backfill.equity") == [], name
    names = imported_names(sources["price_guard.py"], "backfill.equity")
    assert "backfill.equity.minute_combined" not in names
    assert "backfill.equity.audit_prices" not in names
    tree = ast.parse(sources["price_guard.py"])
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef):
            for sub in ast.walk(node):
                assert not isinstance(sub, (ast.Import, ast.ImportFrom)), node.name
    assert ap.CLOSE_OFF == pg.CLOSE_OFF == 0.05 and ap.HL_OFF == pg.HL_OFF == 0.20
    assert ap.loaded_values is pg.loaded_values


# ---- zero-price bars: the day is judged on the bars the loader gives (GILLANDERS 2018-12-14) ----

def zero_bar(day, t):
    b = mk_bars(day, [t])[0]
    return {**b, "open": 0.0, "high": 0.0, "low": 0.0, "close": 0.0, "volume": 0}


@pytest.mark.parametrize("source", ["KITE", "ICICI"])
def test_a_zero_price_bar_does_not_skip_a_good_day(fresh, source):
    f = fresh
    s = sid(f, "DEADA")
    good, close_off, stray, empty = DAYS[1], DAYS[2], DAYS[3], DAYS[4]
    for d in (good, close_off, stray, empty):
        set_bhav(f, s, d, 100.0, 101.0, 99.0)
    k = 0.5                                                     # stored bars x k = the loaded price
    bars_ = {good: mk_bars(good, ["09:15", "15:29"], 200.0) + [zero_bar(good, "10:00")],
             close_off: mk_bars(close_off, ["09:15", "15:29"], 100.0) + [zero_bar(close_off, "10:00")],
             stray: mk_bars(stray, ["09:15", "15:29"], 200.0) + [zero_bar(stray, "10:00")]
             + mk_bars(stray, ["11:00"], 20.0),
             empty: [zero_bar(empty, "10:00")]}
    loaded = {good: (100.0, 0.0), close_off: (50.0, 0.0), stray: (100.0, 0.0), empty: (0.0, 0.0)}
    make, write = (kite_day, write_kite) if source == "KITE" else (icici_day, write_icici)
    scale = {"minute_scale": k} if source == "KITE" else {"scale": k}
    write(f, s, [make(f, s, d, close=c, high=101.0, low=lo, **scale) for d, (c, lo) in loaded.items()],
          [sorted(b, key=lambda x: x["date"]) for b in bars_.values()])
    t = mc.day_sources(s, good, empty, folder=f).set_index("date")
    assert t.loc[good, "source"] == source
    assert (t.loc[close_off, "source"], t.loc[close_off, "reason"]) == ("NONE", "PRICE_OFF_CLOSE")
    assert (t.loc[stray, "source"], t.loc[stray, "reason"]) == ("NONE", "PRICE_OFF_HIGHLOW")
    assert t.loc[empty, "source"] == source                     # no bar left to judge: not checked, no bar comes out
    g = skipped(t).set_index("date")
    assert set(g.index) == {close_off, stray}
    assert g.loc[stray, "loaded_low"] == pytest.approx(9.75) and g.loc[close_off, "loaded_low"] == pytest.approx(49.75)
    m = mc.load_minute_best(s, good, empty, folder=f)
    assert set(m["ts"].dt.date) == {good} and m["low"].min() == pytest.approx(99.75)


def test_day_tables_with_skipped_days_can_be_joined(fresh):
    f = fresh
    s = sid(f, "DEADA")
    d = DAYS[1:5]
    write_kite(f, s, [kite_day(f, s, x, close=5000.0) if i % 2 else kite_day(f, s, x) for i, x in enumerate(d)],
               [mk_bars(x, ["09:15"]) for x in d])
    a, b = mc.day_sources(s, d[0], d[1], folder=f), mc.day_sources(s, d[2], d[3], folder=f)
    assert len(a.attrs["guard"]) == len(b.attrs["guard"]) == 1
    assert len(pd.concat([a, b], ignore_index=True)) == 4


@pytest.mark.parametrize("source", ["KITE", "ICICI"])
def test_a_bar_outside_the_session_does_not_skip_a_good_day(fresh, source):
    """DHANI 2023-08-16: the stored high 420 comes from a bar the loader drops (outside 09:15-15:29)."""
    f = fresh
    s = sid(f, "DEADA")
    good, bad = DAYS[1], DAYS[2]
    for d in (good, bad):
        set_bhav(f, s, d, 43.8, 45.8, 43.0)
    make, write = (kite_day, write_kite) if source == "KITE" else (icici_day, write_icici)
    rows = [make(f, s, d, close=43.8, high=420.0, low=43.0) for d in (good, bad)]
    spike = {"open": 43.8, "high": 420.0, "low": 43.8, "close": 43.8}
    a = [{**mk_bars(good, ["09:07"])[0], **spike}] + mk_bars(good, ["09:15", "15:29"], 43.8)
    b = mk_bars(bad, ["09:15"], 43.8) + [{**mk_bars(bad, ["12:00"])[0], **spike}] + mk_bars(bad, ["15:29"], 43.8)
    write(f, s, rows, [a, b])
    t = mc.day_sources(s, good, bad, folder=f).set_index("date")
    assert t.loc[good, "source"] == source
    assert (t.loc[bad, "source"], t.loc[bad, "reason"]) == ("NONE", "PRICE_OFF_HIGHLOW")
    m = mc.load_minute_best(s, good, bad, folder=f)
    assert set(m["ts"].dt.date) == {good} and m["high"].max() < 45


def test_missing_stored_nse_close_is_taken_from_the_bhavcopy(fresh):
    """RAJVIR 2016-10-30 (Muhurat): no stored bhav_close, LAST 45.05, NSE close 42.50, loaded 42.50: a good day."""
    f = fresh
    s = sid(f, "DEADA")
    good, bad = DAYS[1], DAYS[2]
    for d in (good, bad):
        set_bhav(f, s, d, 42.5, 45.2, 42.0, last=45.05)
    rows = [kite_day(f, s, good, close=42.5, high=45.2, low=42.0), kite_day(f, s, bad, close=39.0, high=45.2, low=39.0)]
    for x in rows:
        x.update(bhav_close=np.nan, bhav_high=np.nan, bhav_low=np.nan)
    write_kite(f, s, rows, [row_bars(x) for x in rows])
    t = mc.day_sources(s, good, bad, folder=f).set_index("date")
    assert t.loc[good, "source"] == "KITE"
    assert (t.loc[bad, "source"], t.loc[bad, "reason"]) == ("NONE", "PRICE_OFF_CLOSE")
