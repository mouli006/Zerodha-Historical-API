"""#260 part 2: Dhan as the third source of the combined 1-minute loader (minute_combined.py), the Dhan loader's
prices / folder arguments (dhan_store.load_minute_dhan) and the audit's DHAN days (audit.py). On the synthetic world
of tests/test_icici_plan.py (real bhavcopy store, master, factors, exits) with hand-written Kite / ICICI / Dhan
stores (Dhan rows and bars through dhan_store.day_row / write_day). No network; .env is never read."""
import os
import shutil
from datetime import date, datetime, timedelta

import numpy as np
import pandas as pd
import pytest

from backfill.equity import adjustments as adj
from backfill.equity import audit
from backfill.equity import dhan_store as ds
from backfill.equity import icici_store as st
from backfill.equity import minute_combined as mc
from backfill.equity import minute_plan as mp
from backfill.equity import minute_store as ms
from backfill.equity import security_master as sm
from backfill.equity import special_sessions as ss
from backfill.locks import RunLock
from tests.test_audit import SAT, WEEK, World, d, kite_table
from tests.test_equity_imports import EQUITY, violations
from tests.test_icici_plan import DAYS, build_world, hashes, no_network, q, sid

assert no_network                 # the autouse guard of test_icici_plan.py (no requests, load_env stubbed)

NOW = datetime(2015, 9, 1, 20, 0, tzinfo=mp.IST)
D = [date(2016, 1, 1) + timedelta(days=k) for k in range(12)]
OLD_COLUMNS = ["date", "traded", "source", "reason", "day_flags", "kite_label", "icici_label", "kite_bars",
               "icici_bars", "kite_volume", "icici_volume", "session_kind", "frozen"]
DHAN_COLUMNS = ["dhan_label", "dhan_bars", "dhan_volume"]


# ---- hand-made frames for the pure rule ----

def kite_rows(rows):
    """Kite days rows from (date, minute_rows, check[, conversion]) tuples; conversion False = ratio NaN."""
    out = []
    for r in rows:
        d_, n, check = r[:3]
        conv = r[3] if len(r) > 3 else True
        out.append({"date": d_, "minute_rows": n, "check": check, "minute_volume": 100.0 * n,
                    "kind": "MULTIPLICATIVE", "ratio": 1.0 if conv else np.nan, "kite_multiplier": np.nan,
                    "kite_difference": np.nan, "minute_scale": 1.0})
    return pd.DataFrame(out, columns=mc.KITE_COLUMNS)


def icici_rows(rows):
    return pd.DataFrame([{"date": d_, "minute_rows": n, "check": c, "minute_volume": 50.0 * n} for d_, n, c in rows],
                        columns=mc.ICICI_COLUMNS)


def drow(d_, check="OK", minute_rows=375, session_rows=375, volume=1000.0, close=100.0, high=101.0, low=99.0,
         bhav_last=100.0, bhav_high=101.0, bhav_low=99.0):
    """A Dhan days.parquet row: usable by default (prices equal the bhavcopy); override to break one rule."""
    return pd.DataFrame([{"date": d_, "check": check, "minute_rows": minute_rows, "session_rows": session_rows,
                          "session_volume": volume, "session_close": close, "session_high": high,
                          "session_low": low, "bhav_last": bhav_last, "bhav_high": bhav_high,
                          "bhav_low": bhav_low}])


def row(t, day):
    return t[t["date"] == day].iloc[0]


# ---- (1) Kite wins over Dhan, ICICI wins over Dhan ----

def test_kite_and_icici_win_over_dhan():
    t = mc.decide({D[0], D[1]}, kite_rows([(D[0], 375, "OK"),
                                           (D[1], 0, "MINUTE_EMPTY")]),
                  icici_rows([(D[1], 375, "OK")]), None,
                  pd.concat([drow(D[0], check="CLOSE_DIFF"), drow(D[1], check="CLOSE_DIFF")], ignore_index=True))
    a, b = row(t, D[0]), row(t, D[1])
    assert (a.source, a.reason, a.day_flags) == ("KITE", "KITE", "")
    assert (b.source, b.reason, b.day_flags) == ("ICICI", "KITE_MINUTE_EMPTY", "")
    assert (a.dhan_label, a.dhan_bars, a.dhan_volume) == ("CLOSE_DIFF", 375, 1000.0)
    assert (b.dhan_label, b.dhan_bars, b.dhan_volume) == ("CLOSE_DIFF", 375, 1000.0)
    assert list(t.columns) == mc.DAY_COLUMNS and mc.DAY_COLUMNS[-3:] == DHAN_COLUMNS


# ---- (2) Dhan fills a day with no Kite and no ICICI minutes ----

def test_dhan_fills_a_day_with_no_kite_and_no_icici():
    t = mc.decide({D[0], D[1]}, kite_rows([(D[0], 0, "MINUTE_EMPTY"), (D[1], 0, "MINUTE_EMPTY")]),
                  icici_rows([(D[0], 0, "ICICI_EMPTY"), (D[1], 0, "ICICI_EMPTY")]), None,
                  pd.concat([drow(D[0], check="CLOSING_AUCTION|VOLUME_DIFF"), drow(D[1], check="OK")],
                            ignore_index=True))
    a, b = row(t, D[0]), row(t, D[1])
    assert (a.source, a.reason, a.day_flags) == ("DHAN", "KITE_MINUTE_EMPTY+ICICI_EMPTY",
                                                 "CLOSING_AUCTION|VOLUME_DIFF")
    assert (b.source, b.reason, b.day_flags) == ("DHAN", "KITE_MINUTE_EMPTY+ICICI_EMPTY", "")
    assert (b.dhan_label, b.dhan_bars, b.dhan_volume) == ("OK", 375, 1000.0)


# ---- (3) KITE_NO_CONVERSION stays NONE although Dhan has the day ----

def test_kite_no_conversion_stays_none_with_dhan():
    dhan = pd.concat([drow(D[0], check="OK"), drow(D[1], check="OK")], ignore_index=True)
    t = mc.decide({D[0], D[1]}, kite_rows([(D[0], 53, "DAY_EMPTY", False), (D[1], 53, "DAY_EMPTY", False)]),
                  None, None, dhan)
    for day in (D[0], D[1]):
        r = row(t, day)
        assert (r.source, r.reason, r.day_flags) == ("NONE", "KITE_NO_CONVERSION", "")
        assert (r.dhan_label, r.dhan_bars) == ("OK", 375)


# ---- (4) each of the four Dhan parts, the reason in three parts ----

def part_of(dhan_row):
    t = mc.decide({D[0]}, kite_rows([(D[0], 0, "MINUTE_EMPTY")]), icici_rows([(D[0], 0, "ICICI_EMPTY")]), None,
                  dhan_row)
    return row(t, D[0])


@pytest.mark.parametrize("label,dhan_row,part", [
    ("not in dhan", drow(D[0], check="NOT_IN_DHAN", minute_rows=0, session_rows=0, volume=np.nan),
     "NOT_IN_DHAN"),
    ("minute_rows 0", drow(D[0], minute_rows=0), "DHAN_NO_MINUTES"),
    ("session_rows 0", drow(D[0], session_rows=0), "DHAN_NO_MINUTES"),
    ("session_volume missing", drow(D[0], volume=np.nan), "DHAN_NO_MINUTES"),
    ("session_volume 0", drow(D[0], volume=0.0), "DHAN_NO_MINUTES"),
    ("close missing", drow(D[0], close=np.nan), "DHAN_NOT_CHECKED"),
    ("close 0", drow(D[0], close=0.0), "DHAN_NOT_CHECKED"),
    ("high missing", drow(D[0], high=np.nan), "DHAN_NOT_CHECKED"),
    ("low 0", drow(D[0], low=0.0), "DHAN_NOT_CHECKED"),
    ("bhav_last missing", drow(D[0], bhav_last=np.nan), "DHAN_NOT_CHECKED"),
    ("bhav_last 0", drow(D[0], bhav_last=0.0), "DHAN_NOT_CHECKED"),
    ("bhav_high missing", drow(D[0], bhav_high=np.nan), "DHAN_NOT_CHECKED"),
    ("bhav_low -1", drow(D[0], bhav_low=-1.0), "DHAN_NOT_CHECKED"),
    ("close off", drow(D[0], close=106.0, high=101.0, low=99.0), "DHAN_PRICE_OFF"),
    ("high off", drow(D[0], high=122.0), "DHAN_PRICE_OFF"),
    ("low off", drow(D[0], low=78.0), "DHAN_PRICE_OFF"),
    ("first match wins", drow(D[0], check="NOT_IN_DHAN", minute_rows=0, close=np.nan), "NOT_IN_DHAN"),
    ("no minutes before not checked", drow(D[0], minute_rows=0, close=np.nan), "DHAN_NO_MINUTES"),
])
def test_each_dhan_part_and_the_three_part_reason(label, dhan_row, part):
    r = part_of(dhan_row)
    assert (r.source, r.reason, r.day_flags) == ("NONE", f"KITE_MINUTE_EMPTY+ICICI_EMPTY+{part}", ""), label


def test_none_without_a_dhan_row_stays_two_parts():
    t = mc.decide({D[0]}, kite_rows([(D[0], 0, "MINUTE_EMPTY")]), icici_rows([(D[0], 0, "ICICI_EMPTY")]))
    r = row(t, D[0])
    assert (r.source, r.reason) == ("NONE", "KITE_MINUTE_EMPTY+ICICI_EMPTY")
    assert (r.dhan_label, r.dhan_bars, np.isnan(r.dhan_volume)) == ("", 0, True)
    t = mc.decide({D[0]}, kite_rows([(D[0], 0, "MINUTE_EMPTY")]), icici_rows([(D[0], 0, "ICICI_EMPTY")]), None, None)
    r = row(t, D[0])
    assert (r.source, r.reason, r.dhan_label, r.dhan_bars, np.isnan(r.dhan_volume)) == \
        ("NONE", "KITE_MINUTE_EMPTY+ICICI_EMPTY", "", 0, True)


# ---- (5) the SBCL case is never loaded ----

def test_sbcl_bonus_adjusted_dhan_day_is_never_loaded():
    # Dhan had adjusted SBCL for a bonus: 388.35 against NSE's 1,165.10, volume x 3
    t = mc.decide({D[0]}, None, None, None,
                  drow(D[0], close=388.35, high=388.40, low=388.30, volume=300.0,
                       bhav_last=1165.10, bhav_high=1165.20, bhav_low=1164.90))
    r = row(t, D[0])
    assert (r.source, r.reason) == ("NONE", "NO_KITE_FOLDER+NOT_IN_ICICI_PLAN+DHAN_PRICE_OFF")


def test_sbcl_case_on_the_store_is_never_loaded(fresh):
    f = fresh
    s = sid(f, "DEADA")
    cands = [{"date": datetime(DAYS[5].year, DAYS[5].month, DAYS[5].day, 9, 15), "open": 388.35, "high": 388.40,
              "low": 388.30, "close": 388.35, "volume": 300}]
    bhav = {"open": 1165.05, "high": 1165.20, "low": 1164.90, "close": 1165.10, "last": 1165.10, "volume": 100}
    row_ = put_dhan(f, s, DAYS[5], cands, bhav=bhav)
    assert "CLOSE_DIFF" in row_["check"] and row_["session_volume"] == 300
    t = mc.day_sources(s, DAYS[5], DAYS[5], folder=f)
    r = row(t, DAYS[5])
    assert (r.source, r.reason, r.day_flags) == ("NONE", "NO_KITE_FOLDER+NOT_IN_ICICI_PLAN+DHAN_PRICE_OFF", "")
    assert r.dhan_label == row_["check"] and r.dhan_bars == 1
    with pytest.raises(ms.NoMinuteData):
        mc.load_minute_best(s, DAYS[5], DAYS[5], folder=f)


# ---- (6) the limits: close 5 %, high / low 20 % ----

def test_price_limits_close_4_9_loads_5_1_does_not():
    ok = part_of(drow(D[0], close=104.9, high=105.5, low=104.0))
    assert (ok.source, ok.reason) == ("DHAN", "KITE_MINUTE_EMPTY+ICICI_EMPTY")
    off = part_of(drow(D[0], close=105.1, high=105.5, low=104.0))
    assert (off.source, off.reason) == ("NONE", "KITE_MINUTE_EMPTY+ICICI_EMPTY+DHAN_PRICE_OFF")


def test_price_limits_highlow_19_loads_21_does_not():
    ok = part_of(drow(D[0], high=119.0, bhav_high=100.0))
    assert ok.source == "DHAN"
    off = part_of(drow(D[0], high=121.0, bhav_high=100.0))
    assert (off.source, off.reason) == ("NONE", "KITE_MINUTE_EMPTY+ICICI_EMPTY+DHAN_PRICE_OFF")
    ok_low = part_of(drow(D[0], low=81.0, bhav_low=100.0))
    assert ok_low.source == "DHAN"
    off_low = part_of(drow(D[0], low=79.0, bhav_low=100.0))
    assert (off_low.source, off_low.reason) == ("NONE", "KITE_MINUTE_EMPTY+ICICI_EMPTY+DHAN_PRICE_OFF")


# ---- the synthetic store ----

def bars(day, times, price, step=1.0, volume=100):
    out = []
    for k, t in enumerate(times):
        h, m = map(int, t.split(":"))
        p = round(price + step * k, 2)
        out.append({"date": datetime(day.year, day.month, day.day, h, m), "open": p, "high": round(p + 0.5, 2),
                    "low": round(p - 0.5, 2), "close": p, "volume": volume})
    return out


def session(cands):
    return [c for c in cands if "09:15" <= c["date"].strftime("%H:%M") <= "15:29"]


def bhav_from(cands, last=None, volume=None):
    s = sorted(session(cands), key=lambda c: c["date"])
    last_ = s[-1]["close"] if last is None else last
    return {"open": s[0]["open"], "high": max(c["high"] for c in s), "low": min(c["low"] for c in s),
            "close": last_, "last": last_,
            "volume": sum(c["volume"] for c in s) if volume is None else volume}


def put_dhan(f, s, day, cands, bhav=None, match="ISIN"):
    root = ds.out_dir(f)
    frame = ds.minute_frame(cands)
    info = {"date": day, "symbol": "X", "series": "EQ", "isin": "INE", "dhan_id": "1", "match": match}
    if bhav is None:
        bhav = bhav_from(cands) if cands else {"open": 1.0, "high": 1.0, "low": 1.0, "close": 1.0, "last": 1.0,
                                               "volume": 1}
    row_ = ds.day_row(frame, info, bhav)
    ds.write_day(root, s, day, frame, row_)
    return row_


def write_kite(f, s, days, bar_groups):
    path = ms.stock_dir(f, s)
    os.makedirs(path, exist_ok=True)
    rows = [{"date": day, "symbol": "X", "kind": "MULTIPLICATIVE", "ratio": 1.0, "kite_multiplier": np.nan,
             "kite_difference": np.nan, "vol_ratio": 1.0, "minute_scale": 1.0, "minute_volume_scale": 1.0,
             "minute_rows": n, "check": check, "minute_volume": 100.0 * n, "our_factor": 1.0}
            for day, n, check in days]
    ms.write_days(pd.DataFrame(rows), os.path.join(path, ms.DAYS_FILE))
    flat = [c for g in bar_groups for c in g]
    if flat:
        ms.write_minutes(ms.minute_frame(flat), os.path.join(path, "2015.parquet"))


def write_icici(f, s, days, bar_groups, scale=1.0):
    path = st.stock_dir(f, s)
    os.makedirs(path, exist_ok=True)
    rows = [{"date": day, "symbol": "X", "icici_scale": scale, "icici_volume_scale": 1.0, "minute_rows": n,
             "check": check, "minute_volume": 100.0 * n, "our_factor": 1.0} for day, n, check in days]
    ms.write_days(pd.DataFrame(rows), os.path.join(path, ms.DAYS_FILE))
    icici = [[{"datetime": c["date"].strftime("%Y-%m-%d %H:%M:%S"),
               **{k: c[k] for k in ("open", "high", "low", "close", "volume")}} for c in g] for g in bar_groups]
    flat = [x for g in icici for x in g]
    if flat:
        ms.write_minutes(st.minute_frame(flat), os.path.join(path, "2015.parquet"))


@pytest.fixture(scope="module")
def base(tmp_path_factory):
    f = str(tmp_path_factory.mktemp("dhan260") / "data")
    mpatch = pytest.MonkeyPatch()
    mpatch.setattr("config.load_env", lambda: {})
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


# ---- (2) on the store, (7) without a Dhan folder ----

def test_dhan_fills_a_day_on_the_store(fresh):
    f = fresh
    s = sid(f, "DEADA")
    cands = bars(DAYS[4], ["09:15", "09:16", "15:29"], 100.0)
    bhav = bhav_from(cands, last=bhav_from(cands)["last"] * 1.01)     # close 1 % off: a CLOSE_DIFF flag only
    row_ = put_dhan(f, s, DAYS[4], cands, bhav=bhav)
    assert row_["check"] == "CLOSE_DIFF"
    t = mc.day_sources(s, DAYS[4], DAYS[4], folder=f)
    r = row(t, DAYS[4])
    assert (r.source, r.reason, r.day_flags) == ("DHAN", "NO_KITE_FOLDER+NOT_IN_ICICI_PLAN", "CLOSE_DIFF")
    assert (r.dhan_label, r.dhan_bars, r.dhan_volume) == ("CLOSE_DIFF", 3, 300.0)
    m = mc.load_minute_best(s, DAYS[4], DAYS[4], folder=f)
    assert set(m["source"]) == {"DHAN"} and set(m["day_flags"]) == {"CLOSE_DIFF"}
    assert len(m) == 3 and list(m.attrs["clean"]) == ["DHAN"]


def test_without_a_dhan_folder_old_columns_equal_dhan_none_and_no_folder_created(fresh):
    f = fresh
    s = sid(f, "DEADA")
    assert not os.path.exists(ds.out_dir(f))
    write_kite(f, s, [(DAYS[1], 2, "OK")], [bars(DAYS[1], ["09:15", "15:29"], 500.0)])
    write_icici(f, s, [(DAYS[2], 2, "OK")], [bars(DAYS[2], ["09:15", "15:29"], 250.0)])
    rows = sm.history(s, DAYS[0], DAYS[12], f)
    traded = mc.traded_days(rows)
    kite = mc.read_side(ms.stock_dir(f, s), mc.KITE_COLUMNS)
    icici = mc.read_side(st.stock_dir(f, s), mc.ICICI_COLUMNS)
    ref = mc.decide(traded, kite, icici, None, None)
    t = mc.day_sources(s, DAYS[0], DAYS[12], folder=f)
    assert t[OLD_COLUMNS].equals(ref[OLD_COLUMNS])
    assert (t["dhan_label"] == "").all() and (t["dhan_bars"] == 0).all() and t["dhan_volume"].isna().all()
    # decide with no dhan argument and with dhan=None are the same
    assert mc.decide(traded, kite, icici).equals(ref)
    # load_minute_best: the same bars as the two existing loaders
    m = mc.load_minute_best(s, DAYS[0], DAYS[12], folder=f)
    k = ms.load_minute(s, DAYS[1], DAYS[1], folder=f)
    i = st.load_minute_icici(s, DAYS[2], DAYS[2], folder=f)
    for day, exp in ((DAYS[1], k), (DAYS[2], i)):
        got = m[m["ts"].dt.date == day]
        assert list(got["ts"]) == list(exp["ts"])
        cols = ["open", "high", "low", "close", "volume"]
        assert np.allclose(got[cols].to_numpy(float), exp[cols].to_numpy(float))
    assert "DHAN" not in m.attrs["clean"]
    assert not os.path.exists(ds.out_dir(f))                     # never created


# ---- (8) Dhan rows on days that already load from Kite or ICICI change nothing ----

def test_dhan_rows_do_not_change_kite_or_icici_days(fresh):
    f = fresh
    s = sid(f, "DEADA")
    write_kite(f, s, [(DAYS[1], 2, "OK")], [bars(DAYS[1], ["09:15", "15:29"], 500.0)])
    write_icici(f, s, [(DAYS[2], 2, "OK")], [bars(DAYS[2], ["09:15", "15:29"], 250.0)])
    before = mc.load_minute_best(s, DAYS[0], DAYS[12], folder=f)
    put_dhan(f, s, DAYS[1], bars(DAYS[1], ["09:15", "09:16"], 100.0))
    put_dhan(f, s, DAYS[2], bars(DAYS[2], ["09:15", "09:16"], 90.0))
    after = mc.load_minute_best(s, DAYS[0], DAYS[12], folder=f)
    for day in (DAYS[1], DAYS[2]):
        b, a = before[before["ts"].dt.date == day], after[after["ts"].dt.date == day]
        assert list(b["ts"]) == list(a["ts"])
        cols = ["open", "high", "low", "close", "volume"]
        assert np.allclose(b[cols].to_numpy(float), a[cols].to_numpy(float))
        assert list(b["source"]) == list(a["source"]) and list(b["day_flags"]) == list(a["day_flags"])
    days = after.attrs["days"].set_index("date")
    assert days.loc[DAYS[1], "source"] == "KITE" and days.loc[DAYS[2], "source"] == "ICICI"
    assert days.loc[DAYS[1], "dhan_bars"] == 2 and days.loc[DAYS[2], "dhan_bars"] == 2


# ---- (9) one source per day in a loaded range with all three ----

def test_one_source_per_day_with_all_three(fresh):
    f = fresh
    s = sid(f, "DEADA")
    write_kite(f, s, [(DAYS[1], 2, "OK")], [bars(DAYS[1], ["09:15", "15:29"], 500.0)])
    write_icici(f, s, [(DAYS[2], 2, "OK")], [bars(DAYS[2], ["09:15", "15:29"], 250.0)])
    put_dhan(f, s, DAYS[3], bars(DAYS[3], ["09:15", "15:29"], 100.0))
    m = mc.load_minute_best(s, DAYS[0], DAYS[4], folder=f)
    per_day = m.groupby(m["ts"].dt.date)["source"].agg(set)
    assert all(len(x) == 1 for x in per_day)
    assert {day: src.pop() for day, src in per_day.items()} == {DAYS[1]: "KITE", DAYS[2]: "ICICI", DAYS[3]: "DHAN"}
    assert m["ts"].is_monotonic_increasing and list(m.columns) == mc.BAR_COLUMNS
    assert set(m.attrs["clean"]) == {"KITE", "ICICI", "DHAN"}


# ---- (10) prices="ours" before a bonus, for Dhan days ----

def test_ours_before_bonus_for_dhan_days(fresh):
    f = fresh
    s = sid(f, "DEADA")                                           # bonus 1:1 on DAYS[30]
    h = sm.history(s, DAYS[10], DAYS[10], f).iloc[0]
    cands = [{"date": datetime(DAYS[10].year, DAYS[10].month, DAYS[10].day, 9, 15), "open": float(h["open"]),
              "high": float(h["high"]), "low": float(h["low"]), "close": float(h["close"]),
              "volume": int(h["volume"])}]
    put_dhan(f, s, DAYS[10], cands)
    factor = adj.factor_on(s, DAYS[10], f)
    assert factor != 1.0
    raw = mc.load_minute_best(s, DAYS[10], DAYS[10], prices="raw", folder=f)
    ours = mc.load_minute_best(s, DAYS[10], DAYS[10], prices="ours", folder=f)
    assert set(raw["source"]) == {"DHAN"} and set(ours["source"]) == {"DHAN"}
    for c in ("open", "high", "low", "close"):
        assert np.allclose(ours[c].to_numpy(float), raw[c].to_numpy(float) / factor)
    assert np.allclose(ours["volume"].to_numpy(float), raw["volume"].to_numpy(float) * factor)
    assert not np.allclose(ours["close"].to_numpy(), raw["close"].to_numpy())
    direct = ds.load_minute_dhan(s, DAYS[10], DAYS[10], prices="ours", folder=f)
    assert np.allclose(direct["close"].to_numpy(float), ours["close"].to_numpy(float))
    assert quant(ds.load_minute_dhan(s, DAYS[10], DAYS[10], root=ds.out_dir(f)), raw)      # old call unchanged
    with pytest.raises(ValueError):
        ds.load_minute_dhan(s, DAYS[10], DAYS[10], prices="kite", folder=f)
    with pytest.raises(ValueError):
        mc.load_minute_best(s, DAYS[10], DAYS[10], prices="icici", folder=f)


def quant(a, b):
    """Two loaded frames equal in every bar's values."""
    cols = ["open", "high", "low", "close", "volume"]
    return list(a["ts"]) == list(b["ts"]) and np.allclose(a[cols].to_numpy(float), b[cols].to_numpy(float))


# ---- (11) a zero-volume bar stays with volume 0 ----

def test_zero_volume_dhan_bar_stays(fresh):
    f = fresh
    s = sid(f, "DEADA")
    t0 = datetime(DAYS[6].year, DAYS[6].month, DAYS[6].day)
    cands = [{"date": t0.replace(hour=9, minute=15), "open": 100.0, "high": 101.0, "low": 99.0, "close": 100.5,
              "volume": 100},
             {"date": t0.replace(hour=9, minute=16), "open": 100.5, "high": 100.5, "low": 100.5, "close": 100.5,
              "volume": 0},
             {"date": t0.replace(hour=9, minute=17), "open": 100.5, "high": 101.0, "low": 100.0, "close": 101.0,
              "volume": 50}]
    row_ = put_dhan(f, s, DAYS[6], cands)
    assert (row_["fill_rows"], row_["traded_rows"], row_["check"]) == (1, 2, "OK")
    m = mc.load_minute_best(s, DAYS[6], DAYS[6], folder=f)
    assert len(m) == 3
    zero = m[m["ts"].dt.strftime("%H:%M") == "09:16"]
    assert len(zero) == 1 and zero["volume"].iat[0] == 0 and zero["close"].iat[0] == 100.5
    assert set(m["source"]) == {"DHAN"}


# ---- (12) the bars outside 09:15-15:29 are dropped ----

def test_dhan_bars_outside_the_session_are_dropped(fresh):
    f = fresh
    s = sid(f, "DEADA")
    cands = bars(DAYS[7], ["09:07", "09:15", "15:29", "15:45"], 200.0)
    row_ = put_dhan(f, s, DAYS[7], cands)
    assert row_["check"] == "EXTRA_SESSION" and row_["bars_outside"] == 2
    m = mc.load_minute_best(s, DAYS[7], DAYS[7], folder=f)
    hm = [x.strftime("%H:%M") for x in m["ts"]]
    assert hm == ["09:15", "15:29"]
    assert set(m["day_flags"]) == {"EXTRA_SESSION"} and set(m["source"]) == {"DHAN"}
    full = mc.load_minute_best(s, DAYS[7], DAYS[7], folder=f, regular_hours=False)
    assert [x.strftime("%H:%M") for x in full["ts"]] == ["09:07", "09:15", "15:29", "15:45"]


# ---- (13) report ----

def test_report_totals_dhan_days_and_store_unchanged(fresh, tmp_path):
    f = fresh
    a, b, c = sid(f, "DEADA"), sid(f, "DEADB"), sid(f, "DEADC")
    write_kite(f, a, [(DAYS[1], 2, "OK")], [bars(DAYS[1], ["09:15", "15:29"], 500.0)])
    write_icici(f, a, [(DAYS[2], 2, "OK")], [bars(DAYS[2], ["09:15", "15:29"], 250.0)])
    put_dhan(f, a, DAYS[3], bars(DAYS[3], ["09:15", "15:29"], 100.0))
    cands = bars(DAYS[1], ["09:15", "15:29"], 300.0)
    bhav = bhav_from(cands, last=bhav_from(cands)["last"] * 1.01)      # CLOSE_DIFF, still usable
    put_dhan(f, b, DAYS[1], cands, bhav=bhav)
    put_dhan(f, c, DAYS[1], cands, bhav={"open": 1.0, "high": 800.0, "low": 1.0, "close": 1.0, "last": 600.0,
                                         "volume": 100})             # price off: DHAN_PRICE_OFF
    subs = ("equity_1min", "equity_1min_icici", "equity_1min_dhan", "NSE_CM_bhav", "security_master", "adjustments",
            "exits")
    before = {x: hashes(f, x) for x in subs}
    out = str(tmp_path / "combined")
    assert mc.report(f, out=out, stocks=[a, b, c], log=q, now=NOW) == 0
    assert {x: hashes(f, x) for x in subs} == before
    bs = pd.read_csv(os.path.join(out, "by_stock.csv"))
    bd = pd.read_csv(os.path.join(out, "by_date.csv"))
    summ = pd.read_csv(os.path.join(out, "summary.csv"))
    txt = open(os.path.join(out, "report.txt"), encoding="utf-8").read()
    assert list(bs.columns[:8]) == ["security_id", "symbol", "traded_days", "kite", "icici", "dhan", "none", "both"]
    assert "dhan" in bd.columns and "DHAN" in set(summ["source"])
    assert bs[["kite", "icici", "dhan", "none"]].to_numpy().sum() == bs["traded_days"].sum()
    assert int(bs["dhan"].sum()) == 2 and int(bd["dhan"].sum()) == 2
    assert int(summ["days"].sum()) == int(bs["traded_days"].sum())
    by = bs.set_index("security_id")
    assert (by.loc[a, "kite"], by.loc[a, "icici"], by.loc[a, "dhan"]) == (1, 1, 1)
    assert by.loc[b, "dhan"] == 1 and by.loc[c, "dhan"] == 0
    assert "  FAIL " not in txt and "OK   traded = KITE + ICICI + DHAN + NONE" in txt
    assert "OK   summary DHAN = by_stock dhan" in txt and "OK   dhan_days.csv rows = by_stock dhan" in txt
    dd = pd.read_csv(os.path.join(out, "dhan_days.csv"), dtype=str, keep_default_na=False)
    assert list(dd.columns) == ["security_id", "symbol", "date", "reason", "dhan_label", "dhan_bars"]
    got = {(x["security_id"], x["date"]): (x["symbol"], x["reason"], x["dhan_label"], x["dhan_bars"])
           for x in dd.to_dict("records")}
    assert got == {
        (a, str(DAYS[3])): ("DEADA", "NO_KITE_ROW+NOT_IN_ICICI_PLAN", "OK", "2"),
        (b, str(DAYS[1])): ("DEADB", "NO_KITE_FOLDER+NOT_IN_ICICI_PLAN", "CLOSE_DIFF", "2"),
    }
    none = pd.read_csv(os.path.join(out, "none_days.csv"))
    assert none.loc[none["reason"].str.endswith("+DHAN_PRICE_OFF"), "date"].tolist() == [str(DAYS[1])]
    # refused while the Dhan lock is held
    out2 = str(tmp_path / "busy")
    lock = RunLock(ds.lock_path(ds.out_dir(f))).acquire("test")
    try:
        assert mc.report(f, out=out2, stocks=[a, b, c], log=q, now=NOW) == 2
    finally:
        lock.release()
    assert not os.path.exists(out2)


# ---- (14) audit ----

def dtable(rows):
    """A hand-made minute_combined day table with the three Dhan columns."""
    return pd.DataFrame([{"date": x, "traded": True, "source": src, "reason": reason, "kite_label": label,
                          "icici_label": "", "day_flags": "", "frozen": False, "dhan_label": dlabel,
                          "dhan_bars": dbars, "dhan_volume": 1000.0}
                         for x, src, reason, label, dlabel, dbars in rows])


def dhan_table(day, reason="NO_KITE_ROW+NOT_IN_ICICI_PLAN", label="CLOSING_AUCTION", bars_=375):
    return dtable([(day, "DHAN", reason, "OK", label, bars_)])


def test_audit_dhan_day_is_no_gap(tmp_path, monkeypatch):
    tables = {"S9": kite_table(WEEK), "S1": dhan_table(d(18))}      # newest Kite 20 Nov; DHAN 18 Nov (older)
    w = World(tmp_path, monkeypatch, tables)
    assert w.run(stores=["equity"]) == 0
    assert len(w.gaps()) == 0
    rep = w.report()
    assert "Dhan days loaded (no Kite, no ICICI minutes): 1 in 1 stocks (dhan_days.csv); not covered by the price " \
           "and hole checks" in rep
    dd = pd.read_csv(os.path.join(w.out(), "dhan_days.csv"), dtype=str, keep_default_na=False)
    assert list(dd.columns) == ["security_id", "symbol", "date", "reason", "dhan_label", "dhan_bars"]
    assert dd.to_dict("records") == [{"security_id": "S1", "symbol": "ONE", "date": "2026-11-18",
                                      "reason": "NO_KITE_ROW+NOT_IN_ICICI_PLAN", "dhan_label": "CLOSING_AUCTION",
                                      "dhan_bars": "375"}]


def test_audit_dhan_day_on_the_newest_kite_day_is_no_gap(tmp_path, monkeypatch):
    tables = {"S9": kite_table(WEEK), "S1": dhan_table(d(20))}      # equal to the newest Kite day
    w = World(tmp_path, monkeypatch, tables)
    assert w.run(stores=["equity"]) == 0
    assert len(w.gaps()) == 0


def test_audit_dhan_day_newer_than_newest_kite_is_update_pending(tmp_path, monkeypatch):
    tables = {"S9": kite_table(WEEK[:4]), "S1": dhan_table(d(20))}  # newest Kite 19 Nov; DHAN 20 Nov
    w = World(tmp_path, monkeypatch, tables)
    assert w.run(stores=["equity"]) == 1
    g = w.gaps()
    assert list(zip(g["store"], g["security_id"], g["date"], g["reason"], g["kind"], g["evidence"],
                    g["clears_when"])) == [
        ("equity", "S1", "2026-11-20", "UPDATE_PENDING", "WAITING",
         "DHAN until the Kite update; NO_KITE_ROW+NOT_IN_ICICI_PLAN", "after the next equity_minute.py update")]


def test_audit_dhan_day_not_yet_finished_stays_not_finished(tmp_path, monkeypatch):
    tables = {"S9": kite_table(WEEK[:4]), "S1": dhan_table(d(20))}
    w = World(tmp_path, monkeypatch, tables)
    fri = datetime(2026, 11, 20, 15, 0, tzinfo=mp.IST)
    assert w.run(stores=["equity"], now=fri) == 1
    g = w.gaps(f"audit_{fri:%Y-%m-%d}")
    assert list(zip(g["date"], g["reason"], g["kind"], g["evidence"], g["clears_when"])) == [
        ("2026-11-20", "NOT_FINISHED", "WAITING", "NO_KITE_ROW+NOT_IN_ICICI_PLAN", "after D+1 01:00 IST")]


def test_audit_dhan_days_file_header_only_when_none(tmp_path, monkeypatch):
    t = kite_table(WEEK)
    t["dhan_label"], t["dhan_bars"], t["dhan_volume"] = "", 0, np.nan
    w = World(tmp_path, monkeypatch, {"S9": t})
    assert w.run(stores=["equity"]) == 0
    rep = w.report()
    assert "Dhan days loaded (no Kite, no ICICI minutes): 0 in 0 stocks (dhan_days.csv); not covered by the price " \
           "and hole checks" in rep
    dd = pd.read_csv(os.path.join(w.out(), "dhan_days.csv"), dtype=str, keep_default_na=False)
    assert list(dd.columns) == ["security_id", "symbol", "date", "reason", "dhan_label", "dhan_bars"]
    assert len(dd) == 0


def test_three_part_reason_gives_the_same_audit_reason_for_every_icici_part():
    m = audit.Manual(None)
    cases = [
        ("NO_KITE_ROW+ICICI_EMPTY", d(17), set(), "ICICI_EMPTY"),
        ("NO_KITE_FOLDER+ICICI_BEFORE_START", d(17), set(), "ICICI_BEFORE_START"),
        ("NO_KITE_ROW+ICICI_NO_MINUTES", d(17), set(), "UNEXPLAINED"),
        ("NO_KITE_ROW+ICICI_MIXED_SERIES", d(17), set(), "VENDOR"),
        ("NO_KITE_ROW+ICICI_NOT_YET_FETCHED", d(17), set(), "WAITING_ICICI"),
        ("NO_KITE_ROW+NOT_IN_ICICI", d(17), {d(17)}, "VENDOR"),
        ("NO_KITE_ROW+NOT_IN_ICICI", d(17), set(), "UNEXPLAINED"),
        ("NO_KITE_ROW+NOT_IN_ICICI_PLAN", d(17), set(), "UNEXPLAINED"),
        ("NO_KITE_ROW+ICICI_REVIEW", d(17), set(), "UNEXPLAINED"),
    ]
    for two, day, plan, want in cases:
        three = two + "+DHAN_PRICE_OFF"
        a = audit.classify_equity(two, day, "S1", m, d(20), SAT, plan)
        b = audit.classify_equity(three, day, "S1", m, d(20), SAT, plan)
        assert a[0] == want, two
        assert (b[0], b[2]) == (a[0], a[2]), two
        assert b[1].endswith("+DHAN_PRICE_OFF"), two
    after = audit.classify_equity("NO_KITE_ROW+NOT_IN_ICICI+DHAN_PRICE_OFF", d(19), "S1", m, d(20), SAT, set())
    assert after == ("UNEXPLAINED", "NO_KITE_ROW+NOT_IN_ICICI_AFTER_PLAN+DHAN_PRICE_OFF", "")


# ---- (15) equity import rules ----

def test_equity_imports_rules_hold():
    for name in ("minute_combined.py", "dhan_store.py", "audit.py"):
        with open(os.path.join(EQUITY, name), encoding="utf-8") as fh:
            assert violations(fh.read(), "backfill.equity") == [], name
