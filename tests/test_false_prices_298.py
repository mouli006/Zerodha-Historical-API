"""#298: false minute prices cut in the combined 1-minute loader (minute_combined.py, price_guard.py) on the synthetic
world of tests/test_price_guard_282.py (real bhavcopy store, master, factors, exits; hand-written Kite / ICICI / Dhan
stores with days.parquet rows holding the minute_* and bhav_* columns). No network; .env is never read (config.load_env
stubbed); the stores are only read."""
from datetime import date, datetime

import numpy as np
import pandas as pd
import pytest
import requests

import config
from backfill.equity import audit
from backfill.equity import audit_prices as ap
from backfill.equity import minute_combined as mc
from backfill.equity import minute_plan as mp
from backfill.equity import minute_store as ms
from backfill.equity import price_guard as pg
from backfill.equity import security_master as sm
from tests.test_icici_plan import DAYS, hashes, q, sid
from tests.test_price_guard_282 import (base, bhav_fields, fresh, icici_day, kite_day, mk_bars,  # noqa: F401
                                        put_dhan, set_bhav, special_row, write_icici, write_kite, write_special)


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    def refuse(*a, **k):
        raise AssertionError("a test tried to reach the network")
    monkeypatch.setattr(requests.Session, "request", refuse)
    monkeypatch.setattr(config, "load_env", lambda: {})


# ---- helpers: bars in loaded prices, and one day row per day ----

def bar(day, t, close, high=None, low=None, volume=100):
    h, m = map(int, t.split(":"))
    high = close if high is None else max(close, high)
    low = close if low is None else min(close, low)
    return {"date": datetime(day.year, day.month, day.day, h, m), "open": close, "high": high, "low": low,
            "close": close, "volume": volume}


def mins(n, start=9 * 60 + 15):
    return [f"{(start + k) // 60:02d}:{(start + k) % 60:02d}" for k in range(n)]


def flat(day, times, price=100.0, volume=100):
    return [bar(day, t, price, volume=volume) for t in times]


def put_days(f, s, source, items):
    """Write the days of one source in one go. Each item: day, bars (loaded prices), optional sc (conversion factor,
    default 1), row (loaded day close / high / low, default from bars), override (extra days.parquet columns)."""
    rows, groups = [], []
    for it in items:
        day = it["day"]
        bars = sorted(it["bars"], key=lambda b: b["date"])
        sc = it.get("sc", 1.0)
        row = it.get("row") or {"close": bars[-1]["close"], "high": max(b["high"] for b in bars),
                                "low": min(b["low"] for b in bars)}
        make = kite_day if source == "KITE" else icici_day
        kw = {"minute_scale": sc, "ratio": 1.0} if source == "KITE" else {"scale": sc}
        r = make(f, s, day, close=row["close"], high=row["high"], low=row["low"], minute_rows=len(bars), **kw)
        r.update(it.get("override", {}))
        rows.append(r)
        groups.append([{**b, **{c: b[c] / sc for c in ("open", "high", "low", "close")}} for b in bars])
    if source == "KITE":
        write_kite(f, s, rows, groups)
    else:
        write_icici(f, s, rows, groups)


def hm(ts):
    return pd.Timestamp(ts).strftime("%H:%M")


def cut_times(entry):
    return [hm(x) for x in entry["ts"]]


def day_slice(m, day):
    return m[m["ts"].dt.date == day].reset_index(drop=True)


# ---- (1) JNKINDIA 2024-04-30: one 500.00 bar with volume 0, NSE low 621.00 ----

def test_jnkindia_zero_volume_false_minute_is_cut(fresh):
    f = fresh
    s = sid(f, "DEADA")
    d0, bad, d2 = DAYS[1], DAYS[2], DAYS[3]
    for d in (d0, bad, d2):
        set_bhav(f, s, d, 630.0, 640.0, 621.0, last=630.0)
    bad_bars = ([bar(bad, "09:15", 500.0, volume=0)]
                + [bar(bad, t, 630.0, high=635.0, low=622.0) for t in mins(10, start=9 * 60 + 16)])
    put_days(f, s, "KITE", [
        {"day": d0, "bars": [bar(d0, t, 630.0, high=635.0, low=622.0) for t in mins(3)]},
        {"day": bad, "bars": bad_bars},
        {"day": d2, "bars": [bar(d2, t, 630.0, high=635.0, low=622.0) for t in mins(3)]},
    ])
    t = mc.day_sources(s, d0, d2, folder=f)
    r = t[t["date"] == bad].iloc[0]
    assert (r.source, r.reason, r.day_flags, r.traded) == ("KITE", "KITE", "", True)
    assert t.attrs["guard"] == []
    cuts = t.attrs["cut"]
    assert len(cuts) == 1 and set(cuts[0]) == {"date", "source", "bars", "cut", "cut_traded", "ts"}
    e = cuts[0]
    assert (e["date"], e["source"], e["bars"], e["cut"], e["cut_traded"]) == (bad, "KITE", 11, 1, 0)
    assert cut_times(e) == ["09:15"]
    old = mc.day_sources(s, d0, d2, folder=f, guard=False)
    for d in (d0, d2):
        a = t[t["date"] == d].reset_index(drop=True)
        b = old[old["date"] == d].reset_index(drop=True)
        pd.testing.assert_frame_equal(a, b)
    m = mc.load_minute_best(s, d0, d2, folder=f)
    oldm = mc.load_minute_best(s, d0, d2, folder=f, guard=False)
    assert isinstance(m.attrs["cut"], mc.AttrsTable)
    assert list(m.attrs["cut"].columns) == ["date", "source", "bars", "cut", "cut_traded"]
    assert len(m.attrs["cut"]) == 1
    x = m.attrs["cut"].iloc[0]
    assert (x["date"], x["source"], x["bars"], x["cut"], x["cut_traded"]) == (bad, "KITE", 11, 1, 0)
    keep = oldm[(oldm["ts"].dt.date == bad) & oldm["ts"].dt.strftime("%H:%M").ne("09:15")].reset_index(drop=True)
    pd.testing.assert_frame_equal(day_slice(m, bad), keep)
    assert len(day_slice(m, bad)) == 10 and "09:15" not in list(day_slice(m, bad)["ts"].dt.strftime("%H:%M"))
    for d in (d0, d2):
        pd.testing.assert_frame_equal(day_slice(m, d), day_slice(oldm, d))


# ---- (2) PIIND 2015-03-16: one 232.35 bar; the day comes back (today HIGHLOW) ----

def test_piind_2015_false_bar_day_comes_back(fresh):
    f = fresh
    s = sid(f, "DEADA")
    d = DAYS[4]
    set_bhav(f, s, d, 645.0, 660.5, 630.4, last=645.0)
    bars = ([bar(d, t, 645.0, high=650.0, low=640.0) for t in mins(6, start=9 * 60 + 16)]
            + [bar(d, "10:00", 232.35, volume=100)]
            + [bar(d, t, 645.0, high=650.0, low=640.0) for t in mins(6, start=10 * 60 + 1)])
    put_days(f, s, "KITE", [{"day": d, "bars": bars}])
    # today's rule on ALL bars says HIGHLOW (strictly below the low of the day)
    co, hl, lst = pg.price_lists(np.array([645.0]), np.array([650.0]), np.array([232.35]),
                                 np.array([645.0]), np.array([645.0]), np.array([660.5]), np.array([630.4]))
    assert lst[0] == pg.HIGHLOW and hl[0] > pg.HL_OFF
    t = mc.day_sources(s, d, d, folder=f)
    r = t.iloc[0]
    assert (r.source, r.reason, r.day_flags) == ("KITE", "KITE", "")
    assert t.attrs["guard"] == []
    e = t.attrs["cut"][0]
    assert (e["bars"], e["cut"], e["cut_traded"], cut_times(e)) == (13, 1, 1, ["10:00"])
    m = mc.load_minute_best(s, d, d, folder=f)
    assert len(m) == 12 and "10:00" not in list(m["ts"].dt.strftime("%H:%M"))
    assert d in set(m["ts"].dt.date)
    old = mc.load_minute_best(s, d, d, folder=f, guard=False)
    assert len(old) == 13                                  # the old rule without the cut keeps the false bar


# ---- (3) PIIND 2018-12-11: most traded bars near 80 on a day near 825; left out, CLOSE ----

def test_piind_2018_most_bars_far_low_left_out_close(fresh):
    f = fresh
    s = sid(f, "DEADA")
    d = DAYS[5]
    set_bhav(f, s, d, 825.0, 850.0, 800.0, last=825.0)
    bars = ([bar(d, t, 80.0, high=81.0, low=79.0) for t in mins(6)]
            + [bar(d, "09:30", 825.0, high=830.0, low=820.0)]
            + [bar(d, t, 80.0, high=81.0, low=79.0) for t in mins(4, start=9 * 60 + 31)])
    put_days(f, s, "KITE", [{"day": d, "bars": bars}])
    t = mc.day_sources(s, d, d, folder=f)
    r = t.iloc[0]
    assert (r.source, r.reason, r.day_flags) == ("NONE", "PRICE_OFF_CLOSE", "")
    g = pd.DataFrame(t.attrs["guard"], columns=mc.GUARD_COLUMNS).iloc[0]
    assert g["list"] == "CLOSE" and g["loaded_close"] == 80.0 and g["loaded_low"] == 79.0
    assert g["loaded_high"] == 830.0                       # the values of all bars, as today
    assert g["bhav_close"] == 825.0 and g["bhav_last"] == 825.0
    # the remaining bar (near 825) alone passes today's rule: the day is left out by the traded cut share
    _, _, rem = pg.price_lists(np.array([825.0]), np.array([830.0]), np.array([820.0]),
                               np.array([825.0]), np.array([825.0]), np.array([850.0]), np.array([800.0]))
    assert rem[0] == ""
    assert t.attrs["cut"] == []


# ---- (4) BRITANNIA: all bars at half the price; left out, CLOSE as today ----

def test_britannia_all_bars_half_price_left_out_close(fresh):
    f = fresh
    s = sid(f, "DEADA")
    d = DAYS[6]
    set_bhav(f, s, d, 1831.5, 1850.0, 1815.0, last=1831.5)
    bars = [bar(d, t, 915.0, high=920.0, low=910.0) for t in mins(3)]
    put_days(f, s, "KITE", [{"day": d, "bars": bars}])
    t = mc.day_sources(s, d, d, folder=f)
    r = t.iloc[0]
    assert (r.source, r.reason, r.day_flags) == ("NONE", "PRICE_OFF_CLOSE", "")
    g = pd.DataFrame(t.attrs["guard"], columns=mc.GUARD_COLUMNS).iloc[0]
    assert (g["list"], g["loaded_close"], g["loaded_high"], g["loaded_low"]) == ("CLOSE", 915.0, 920.0, 910.0)
    co, _, _ = pg.price_lists(np.array([915.0]), np.array([920.0]), np.array([910.0]), np.array([1831.5]),
                              np.array([1831.5]), np.array([1850.0]), np.array([1815.0]))
    assert g["close_off_pct"] == round(float(co[0]) * 100, 2)
    assert t.attrs["cut"] == []
    with pytest.raises(ms.NoMinuteData, match="price guard left out 1 day"):
        mc.load_minute_best(s, d, d, folder=f)
    assert len(mc.load_minute_best(s, d, d, folder=f, guard=False)) == 3


# ---- (5) the limit: 0.9 % stays, 1.1 % is dropped, above and below; exactly on the limit stays ----

def test_false_minute_limit_above_and_below(fresh):
    f = fresh
    s = sid(f, "DEADA")
    days = DAYS[10:16]
    for d in days:
        set_bhav(f, s, d, 100.0, 100.0, 100.0, last=100.0)
    specials = {
        "above09": bar(days[0], "09:34", 100.0, high=100.9, low=100.0),
        "above11": bar(days[1], "09:34", 100.0, high=101.1, low=100.0),
        "below09": bar(days[2], "09:34", 100.0, high=100.0, low=99.1),
        "below11": bar(days[3], "09:34", 100.0, high=100.0, low=98.9),
        "exact": bar(days[4], "09:34", 100.0, high=101.0, low=99.0),
        "noise": bar(days[5], "09:34", 100.0, high=101.00005, low=98.99995),
    }
    keys = list(specials)
    put_days(f, s, "KITE", [
        {"day": days[i], "bars": flat(days[i], mins(19), 100.0) + [specials[keys[i]]]}
        for i in range(len(days))])
    t = mc.day_sources(s, days[0], days[-1], folder=f).set_index("date")
    assert all(t.loc[d, "source"] == "KITE" for d in days)
    assert t.attrs["guard"] == []
    cut_days = {e["date"]: e for e in t.attrs["cut"]}
    assert set(cut_days) == {days[1], days[3]}
    for d in (days[0], days[2], days[4], days[5]):
        assert d not in cut_days
    for d in (days[1], days[3]):
        e = cut_days[d]
        assert (e["bars"], e["cut"], e["cut_traded"]) == (20, 1, 1)
        assert cut_times(e) == ["09:34"]
    m = mc.load_minute_best(s, days[0], days[-1], folder=f)
    got = {d: len(day_slice(m, d)) for d in days}
    assert got == {days[0]: 20, days[1]: 19, days[2]: 20, days[3]: 19, days[4]: 20, days[5]: 20}


# ---- (6) the step of a day; missing / infinite factor counts as 1 ----

def test_step_of_the_day(fresh):
    f = fresh
    s = sid(f, "DEADA")
    d_infy, d_3, d_4 = DAYS[16], DAYS[17], DAYS[18]
    set_bhav(f, s, d_infy, 1380.0, 1394.80, 1365.0, last=1380.0)
    for d in (d_3, d_4):
        set_bhav(f, s, d, 100.0, 100.0, 100.0, last=100.0)

    def special(day, high):
        return flat(day, mins(19), 100.0 if day != d_infy else 1380.0) + [
            bar(day, "09:34", 1380.0 if day == d_infy else 100.0, high=high,
                low=1380.0 if day == d_infy else 100.0)]
    put_days(f, s, "KITE", [
        {"day": d_infy, "bars": special(d_infy, 1394.87), "sc": 1.0},
        {"day": d_3, "bars": special(d_3, 103.0), "sc": 75.0},
        {"day": d_4, "bars": special(d_4, 104.0), "sc": 75.0},
    ])
    t = mc.day_sources(s, d_infy, d_4, folder=f).set_index("date")
    assert all(t.loc[d, "source"] == "KITE" for d in (d_infy, d_3, d_4))
    assert t.attrs["guard"] == []
    cut_days = {e["date"]: e for e in t.attrs["cut"]}
    assert set(cut_days) == {d_4}
    assert (cut_days[d_4]["bars"], cut_days[d_4]["cut"], cut_days[d_4]["cut_traded"]) == (20, 1, 1)
    assert cut_times(cut_days[d_4]) == ["09:34"]
    m = mc.load_minute_best(s, d_infy, d_4, folder=f)
    assert len(day_slice(m, d_infy)) == 20 and len(day_slice(m, d_3)) == 20 and len(day_slice(m, d_4)) == 19


def test_missing_or_infinite_step_factor_counts_as_one(fresh):
    """minute_high missing or 0 -> factor 1 -> step 0.05: a bar 0.04 outside (bhav high 1.00) stays, 0.07 is cut."""
    f = fresh
    s = sid(f, "DEADA")
    d_nan, d_zero = DAYS[19], DAYS[20]
    for d in (d_nan, d_zero):
        set_bhav(f, s, d, 0.95, 1.00, 0.90, last=0.95)
    bars = ([bar(d_nan, t, 0.95, high=1.04, low=0.95) for t in mins(8, start=9 * 60 + 16)]
            + [bar(d_nan, "09:33", 0.95, high=1.07, low=0.95, volume=0)])
    bars_zero = ([bar(d_zero, t, 0.95, high=1.04, low=0.95) for t in mins(8, start=9 * 60 + 16)]
                 + [bar(d_zero, "09:33", 0.95, high=1.07, low=0.95, volume=0)])
    put_days(f, s, "KITE", [
        {"day": d_nan, "bars": bars, "row": {"close": 0.95, "high": np.nan, "low": 0.80},
         "override": {"minute_high": np.nan}},
        {"day": d_zero, "bars": bars_zero, "row": {"close": 0.95, "high": 0.0, "low": 0.80}},
    ])
    t = mc.day_sources(s, d_nan, d_zero, folder=f).set_index("date")
    assert t.loc[d_nan, "source"] == "KITE" and t.loc[d_zero, "source"] == "KITE"
    assert t.attrs["guard"] == []
    cut_days = {e["date"]: e for e in t.attrs["cut"]}
    assert set(cut_days) == {d_nan, d_zero}
    for d in (d_nan, d_zero):
        e = cut_days[d]
        assert (e["bars"], e["cut"], e["cut_traded"], cut_times(e)) == (9, 1, 0, ["09:33"])


# ---- (7) the cut share counts only minutes with volume > 0 ----

def test_cut_share_counts_only_traded_minutes(fresh):
    f = fresh
    s = sid(f, "DEADA")
    d_zero, d_11, d_10 = DAYS[21], DAYS[22], DAYS[23]
    for d in (d_zero, d_11, d_10):
        set_bhav(f, s, d, 100.0, 100.0, 100.0, last=100.0)

    def false_low(day, t, volume):
        return bar(day, t, 100.0, high=100.0, low=90.0, volume=volume)

    def false_high(day, t, volume):
        return bar(day, t, 100.0, high=110.0, low=100.0, volume=volume)

    zero_bars = [bar(d_zero, t, 100.0) for t in mins(5)]
    zero_bars[1] = false_low(d_zero, "09:16", 0)
    zero_bars[3] = false_low(d_zero, "09:18", 0)            # 2 of 5 bars false, both volume 0
    bars11 = [false_high(d_11, t, 100) for t in mins(11)] + \
        [bar(d_11, t, 100.0) for t in mins(89, start=9 * 60 + 26)] + \
        [bar(d_11, t, 100.0, volume=0) for t in mins(50, start=10 * 60 + 55)]   # 11 % of the 100 traded minutes
    bars10 = [false_high(d_10, t, 100) for t in mins(10)] + \
        [bar(d_10, t, 100.0) for t in mins(90, start=9 * 60 + 25)] + \
        [bar(d_10, t, 100.0, volume=0) for t in mins(50, start=10 * 60 + 55)]   # exactly 10 % of the traded minutes
    put_days(f, s, "KITE", [
        {"day": d_zero, "bars": zero_bars},
        {"day": d_11, "bars": bars11, "row": {"close": 100.0, "high": 110.0, "low": 100.0}},
        {"day": d_10, "bars": bars10, "row": {"close": 100.0, "high": 110.0, "low": 100.0}},
    ])
    t = mc.day_sources(s, d_zero, d_10, folder=f).set_index("date")
    assert t.loc[d_zero, "source"] == "KITE"
    assert (t.loc[d_11, "source"], t.loc[d_11, "reason"]) == ("NONE", "PRICE_OUT_OF_RANGE")
    assert t.loc[d_10, "source"] == "KITE"
    assert [e["date"] for e in t.attrs["cut"]] == [d_zero, d_10]
    cut_days = {e["date"]: e for e in t.attrs["cut"]}
    assert set(cut_days) == {d_zero, d_10}
    assert (cut_days[d_zero]["bars"], cut_days[d_zero]["cut"], cut_days[d_zero]["cut_traded"]) == (5, 2, 0)
    assert (cut_days[d_10]["bars"], cut_days[d_10]["cut"], cut_days[d_10]["cut_traded"]) == (150, 10, 10)
    g = pd.DataFrame(t.attrs["guard"], columns=mc.GUARD_COLUMNS)
    assert list(g["date"]) == [d_11] and list(g["list"]) == ["RANGE"]
    assert g.iloc[0]["loaded_high"] == 110.0 and g.iloc[0]["hl_off_pct"] == 10.0
    assert g.iloc[0]["close_off_pct"] == 0.0


# ---- (8) last close of the remaining bars; close near LAST ----

def test_last_close_cut_off_and_close_near_last(fresh):
    f = fresh
    s = sid(f, "DEADA")
    d19, d21, dlast, dhist = DAYS[24], DAYS[25], DAYS[26], DAYS[27]
    set_bhav(f, s, d19, 100.0, 105.0, 95.0, last=100.0)
    set_bhav(f, s, d21, 100.0, 105.0, 95.0, last=100.0)
    set_bhav(f, s, dlast, 100.0, 111.0, 99.0, last=110.0)
    set_bhav(f, s, dhist, 100.0, 200.0, 50.0, last=100.0)

    def six(day, prev_close):
        bars = flat(day, mins(5), 100.0)
        bars.append(bar(day, "09:20", prev_close, high=prev_close, low=prev_close))
        bars.append(bar(day, "09:21", 100.0, high=110.0, low=100.0, volume=0))
        return bars

    put_days(f, s, "KITE", [
        {"day": d19, "bars": six(d19, 101.9)},
        {"day": d21, "bars": six(d21, 102.1)},
        {"day": dlast, "bars": [bar(dlast, t, 109.9, high=110.0, low=109.9) for t in mins(4)]
         + [bar(dlast, "09:19", 110.0, high=125.0, low=110.0, volume=0)]},
        {"day": dhist, "bars": [bar(dhist, t, 100.0, high=105.0, low=95.0) for t in mins(5)]
         + [bar(dhist, "09:20", 100.0, high=250.0, low=100.0, volume=0)]},
    ])
    t = mc.day_sources(s, d19, dhist, folder=f).set_index("date")
    assert t.loc[d19, "source"] == "KITE"                  # 1.9 % off stays
    assert (t.loc[d21, "source"], t.loc[d21, "reason"]) == ("NONE", "PRICE_OUT_OF_RANGE")   # 2.1 % off
    assert t.loc[dlast, "source"] == "KITE"                # far from NSE close but near LAST
    assert (t.loc[dhist, "source"], t.loc[dhist, "reason"]) == ("NONE", "PRICE_OFF_HIGHLOW")   # remaining bars HIGHLOW
    cut_days = {e["date"]: e for e in t.attrs["cut"]}
    assert set(cut_days) == {d19, dlast}
    assert cut_times(cut_days[d19]) == ["09:21"] and cut_days[d19]["cut"] == 1
    assert cut_times(cut_days[dlast]) == ["09:19"] and cut_days[dlast]["cut"] == 1
    g = pd.DataFrame(t.attrs["guard"], columns=mc.GUARD_COLUMNS).set_index("date")
    assert g.loc[d21, "list"] == "RANGE" and g.loc[d21, "loaded_close"] == 100.0
    assert g.loc[d21, "loaded_high"] == 110.0 and g.loc[d21, "loaded_low"] == 100.0
    assert g.loc[dhist, "list"] == "HIGHLOW" and g.loc[dhist, "loaded_high"] == 250.0


# ---- (9) no bar is left ----

def test_no_bar_left_is_left_out_range(fresh):
    f = fresh
    s = sid(f, "DEADA")
    d = DAYS[28]
    set_bhav(f, s, d, 100.0, 105.0, 95.0, last=100.0)
    bars = [bar(d, t, 100.0, high=106.5, low=95.0) for t in mins(3)]
    put_days(f, s, "KITE", [{"day": d, "bars": bars}])
    t = mc.day_sources(s, d, d, folder=f)
    r = t.iloc[0]
    assert (r.source, r.reason, r.day_flags) == ("NONE", "PRICE_OUT_OF_RANGE", "")
    g = pd.DataFrame(t.attrs["guard"], columns=mc.GUARD_COLUMNS).iloc[0]
    assert g["list"] == "RANGE"
    assert (g["loaded_close"], g["loaded_high"], g["loaded_low"]) == (100.0, 106.5, 95.0)
    assert g["hl_off_pct"] == pytest.approx(round((106.5 / 105.0 - 1) * 100, 2))
    assert t.attrs["cut"] == []
    with pytest.raises(ms.NoMinuteData, match="price guard left out 1 day"):
        mc.load_minute_best(s, d, d, folder=f)
    assert len(mc.load_minute_best(s, d, d, folder=f, guard=False)) == 3


def test_no_bar_left_without_any_trade_is_left_out(fresh):
    """All bars false and all without volume: the traded share says nothing, still no empty day may stay."""
    f = fresh
    s = sid(f, "DEADA")
    d = DAYS[28]
    set_bhav(f, s, d, 100.0, 105.0, 95.0, last=100.0)
    bars = [bar(d, t, 100.0, high=106.5, low=95.0, volume=0) for t in mins(3)]
    put_days(f, s, "KITE", [{"day": d, "bars": bars}])
    t = mc.day_sources(s, d, d, folder=f)
    assert (t.iloc[0]["source"], t.iloc[0]["reason"]) == ("NONE", "PRICE_OUT_OF_RANGE")
    assert t.attrs["cut"] == [] and len(t.attrs["guard"]) == 1


# ---- (10) high and low both false on one day ----

def test_high_and_low_both_false(fresh):
    f = fresh
    s = sid(f, "DEADA")
    d = DAYS[29]
    set_bhav(f, s, d, 100.0, 105.0, 95.0, last=100.0)
    bars = (flat(d, mins(6), 100.0)
            + [bar(d, "09:21", 100.0, high=110.0, low=100.0, volume=0),
               bar(d, "09:22", 100.0, high=100.0, low=90.0, volume=0)])
    put_days(f, s, "KITE", [{"day": d, "bars": bars}])
    t = mc.day_sources(s, d, d, folder=f)
    assert t.iloc[0]["source"] == "KITE"
    e = t.attrs["cut"][0]
    assert (e["bars"], e["cut"], e["cut_traded"]) == (8, 2, 0)
    assert cut_times(e) == ["09:21", "09:22"]
    m = mc.load_minute_best(s, d, d, folder=f)
    ts = list(m["ts"].dt.strftime("%H:%M"))
    assert "09:21" not in ts and "09:22" not in ts and len(ts) == 6


# ---- (11) a bhavcopy high of 0 or missing: that side is not checked ----

def test_zero_or_missing_bhav_high_is_not_checked(fresh):
    f = fresh
    s = sid(f, "DEADA")
    d0, d1 = DAYS[1], DAYS[2]
    set_bhav(f, s, d0, 100.0, 0.0, 95.0, last=100.0)
    set_bhav(f, s, d1, 100.0, np.nan, 95.0, last=100.0)
    items = [{"day": d, "bars": [bar(d, t, 100.0, high=500.0, low=95.0) for t in mins(4)]} for d in (d0, d1)]
    put_days(f, s, "KITE", items)
    t = mc.day_sources(s, d0, d1, folder=f).set_index("date")
    assert t.loc[d0, "source"] == "KITE" and t.loc[d1, "source"] == "KITE"
    assert t.attrs["guard"] == [] and t.attrs["cut"] == []
    m = mc.load_minute_best(s, d0, d1, folder=f)
    assert len(day_slice(m, d0)) == 4 and len(day_slice(m, d1)) == 4


# ---- (12) ICICI day, the same rule; DHAN and NO_BHAV_ROW days are untouched ----

def test_icici_day_dhan_and_no_bhav_row_untouched(fresh):
    f = fresh
    s = sid(f, "DEADA")
    d_ic, d_dh = DAYS[31], DAYS[32]
    sat = date(2015, 1, 3)
    assert sat.weekday() == 5 and sat not in set(DAYS[:5])
    set_bhav(f, s, d_ic, 630.0, 640.0, 621.0, last=630.0)
    ic_bars = ([bar(d_ic, "09:15", 500.0, volume=0)]
               + [bar(d_ic, t, 630.0, high=635.0, low=622.0) for t in mins(10, start=9 * 60 + 16)])
    put_days(f, s, "ICICI", [{"day": d_ic, "bars": ic_bars}])
    put_days(f, s, "KITE", [{"day": sat, "bars": [bar(sat, t, 100.0, high=500.0, low=95.0) for t in mins(3)]}])
    put_dhan(f, s, d_dh, mk_bars(d_dh, ["09:15", "15:29"], 100.0))
    t = mc.day_sources(s, sat, d_dh, folder=f).set_index("date")
    assert t.loc[d_ic, "source"] == "ICICI"
    assert (t.loc[sat, "traded"], t.loc[sat, "source"], t.loc[sat, "reason"]) == (False, "KITE", "NO_BHAV_ROW")
    assert t.loc[d_dh, "source"] == "DHAN"
    assert t.attrs["guard"] == []
    cuts = {e["date"]: e for e in t.attrs["cut"]}
    assert set(cuts) == {d_ic}
    e = cuts[d_ic]
    assert (e["source"], e["bars"], e["cut"], e["cut_traded"], cut_times(e)) == ("ICICI", 11, 1, 0, ["09:15"])
    m = mc.load_minute_best(s, sat, d_dh, folder=f, include_no_trade=True)
    old = mc.load_minute_best(s, sat, d_dh, folder=f, include_no_trade=True, guard=False)
    assert len(day_slice(m, d_ic)) == 10 and "09:15" not in list(day_slice(m, d_ic)["ts"].dt.strftime("%H:%M"))
    for d in (d_dh, sat):
        pd.testing.assert_frame_equal(day_slice(m, d), day_slice(old, d))
    assert set(m.attrs["cut"]["date"]) == {d_ic}


# ---- (13) guard=False is exactly the old result ----

def test_guard_false_is_the_old_result(fresh):
    f = fresh
    s = sid(f, "DEADA")
    d_cut, d_range = DAYS[1], DAYS[2]
    for d in (d_cut, d_range):
        set_bhav(f, s, d, 100.0, 105.0, 95.0, last=100.0)
    cut_bars = flat(d_cut, mins(6), 100.0) + [bar(d_cut, "09:21", 100.0, high=110.0, low=100.0, volume=0)]
    range_bars = [bar(d_range, t, 100.0, high=106.5, low=95.0) for t in mins(3)]
    put_days(f, s, "KITE", [{"day": d_cut, "bars": cut_bars}, {"day": d_range, "bars": range_bars}])
    t_no = mc.day_sources(s, d_cut, d_range, folder=f, guard=False)
    plain = mc.stock_sources(f, s, mc.traded_days(sm.history(s, d_cut, d_range, f)), mc.Context(f), d_cut, d_range)
    pd.testing.assert_frame_equal(t_no, plain)
    assert t_no.attrs["guard"] == [] and t_no.attrs["cut"] == []
    m_no = mc.load_minute_best(s, d_cut, d_range, folder=f, guard=False)
    direct = ms.load_minute(s, d_cut, d_range, folder=f)
    pd.testing.assert_frame_equal(m_no[mc.BAR_COLUMNS[:-1]].reset_index(drop=True),
                                  direct.assign(source="KITE")[mc.BAR_COLUMNS[:-1]].reset_index(drop=True))
    assert len(day_slice(m_no, d_cut)) == 7 and len(day_slice(m_no, d_range)) == 3
    cut_tbl = m_no.attrs["cut"]
    assert isinstance(cut_tbl, mc.AttrsTable) and len(cut_tbl) == 0
    assert list(cut_tbl.columns) == ["date", "source", "bars", "cut", "cut_traded"]
    m_yes = mc.load_minute_best(s, d_cut, d_range, folder=f)
    assert len(day_slice(m_yes, d_cut)) == 6 and len(day_slice(m_yes, d_range)) == 0


# ---- (14) prices="ours", clean=False, regular_hours=False: the same timestamps are gone ----

def test_same_timestamps_gone_with_ours_clean_false_regular_hours_false(fresh):
    f = fresh
    s = sid(f, "DEADA")
    d = DAYS[37]
    set_bhav(f, s, d, 100.0, 100.0, 100.0, last=100.0)
    bars = (flat(d, mins(20), 100.0)
            + [bar(d, "09:10", 100.0), bar(d, "10:00", 100.0, high=110.0, low=100.0),
               bar(d, "11:00", 0.0, high=0.0, low=0.0, volume=0)])
    put_days(f, s, "KITE", [{"day": d, "bars": bars, "row": {"close": 100.0, "high": 110.0, "low": 100.0}}])
    default = mc.load_minute_best(s, d, d, folder=f)
    base_ts = set(default["ts"])
    assert len(base_ts) == 20 and "10:00" not in list(default["ts"].dt.strftime("%H:%M"))
    variants = {
        "ours": mc.load_minute_best(s, d, d, folder=f, prices="ours"),
        "noclean": mc.load_minute_best(s, d, d, folder=f, clean=False),
        "full": mc.load_minute_best(s, d, d, folder=f, regular_hours=False),
        "all": mc.load_minute_best(s, d, d, folder=f, prices="ours", clean=False, regular_hours=False),
    }
    expect = {"ours": base_ts, "noclean": base_ts | {pd.Timestamp(datetime(d.year, d.month, d.day, 11, 0),
                                                                 tz=default["ts"].dt.tz)},
              "full": base_ts | {pd.Timestamp(datetime(d.year, d.month, d.day, 9, 10), tz=default["ts"].dt.tz)},
              "all": base_ts
              | {pd.Timestamp(datetime(d.year, d.month, d.day, 11, 0), tz=default["ts"].dt.tz),
                 pd.Timestamp(datetime(d.year, d.month, d.day, 9, 10), tz=default["ts"].dt.tz)}}
    for name, m in variants.items():
        assert set(m["ts"]) == expect[name], name
        assert "10:00" not in list(m["ts"].dt.strftime("%H:%M")), name
        assert m.attrs["cut"].equals(default.attrs["cut"]), name
        x = m.attrs["cut"].iloc[0]
        assert (x["bars"], x["cut"], x["cut_traded"]) == (21, 1, 1), name


# ---- (15) a day without a false minute keeps today's result at 4.9 % and 5.1 % close off ----

def test_no_false_minute_keeps_todays_result_at_49_and_51(fresh):
    f = fresh
    s = sid(f, "DEADA")
    d_ok, d_bad = DAYS[38], DAYS[39]
    for d in (d_ok, d_bad):
        set_bhav(f, s, d, 100.0, 110.0, 90.0, last=100.0)
    put_days(f, s, "KITE", [
        {"day": d_ok, "bars": [bar(d_ok, t, 104.9, high=105.0, low=104.9) for t in mins(3)]},
        {"day": d_bad, "bars": [bar(d_bad, t, 105.1, high=106.0, low=105.0) for t in mins(3)]},
    ])
    t = mc.day_sources(s, d_ok, d_bad, folder=f).set_index("date")
    assert t.loc[d_ok, "source"] == "KITE"
    assert (t.loc[d_bad, "source"], t.loc[d_bad, "reason"]) == ("NONE", "PRICE_OFF_CLOSE")
    assert t.attrs["cut"] == []
    g = pd.DataFrame(t.attrs["guard"], columns=mc.GUARD_COLUMNS)
    assert len(g) == 1 and g.iloc[0]["date"] == d_bad and g.iloc[0]["list"] == "CLOSE"
    co, _, _ = pg.price_lists(np.array([104.9]), np.array([105.0]), np.array([104.9]), np.array([100.0]),
                              np.array([100.0]), np.array([110.0]), np.array([90.0]))
    assert not (co[0] > pg.CLOSE_OFF)
    co2, _, lst2 = pg.price_lists(np.array([105.1]), np.array([106.0]), np.array([105.0]), np.array([100.0]),
                                  np.array([100.0]), np.array([110.0]), np.array([90.0]))
    assert lst2[0] == pg.CLOSE and co2[0] > pg.CLOSE_OFF


# ---- (16) a false price only in a bar the loader drops anyway: the day is untouched ----

def test_false_price_only_in_a_dropped_bar_leaves_the_day_untouched(fresh):
    f = fresh
    s = sid(f, "DEADA")
    d_sess, d_zero = DAYS[40], DAYS[41]
    for d in (d_sess, d_zero):
        set_bhav(f, s, d, 100.0, 101.0, 99.0, last=100.0)
    sess_bars = ([bar(d_sess, "09:07", 100.0, high=500.0, low=100.0)]
                 + [bar(d_sess, t, 100.0) for t in mins(3, start=9 * 60 + 15)])
    zero_bars = ([bar(d_zero, "09:15", 100.0), bar(d_zero, "09:16", 0.0, high=0.0, low=0.0, volume=0)]
                 + [bar(d_zero, t, 100.0) for t in mins(2, start=9 * 60 + 17)])
    put_days(f, s, "KITE", [{"day": d_sess, "bars": sess_bars}, {"day": d_zero, "bars": zero_bars}])
    t = mc.day_sources(s, d_sess, d_zero, folder=f).set_index("date")
    assert t.loc[d_sess, "source"] == "KITE" and t.loc[d_zero, "source"] == "KITE"
    assert t.attrs["guard"] == [] and t.attrs["cut"] == []
    m = mc.load_minute_best(s, d_sess, d_zero, folder=f)
    old = mc.load_minute_best(s, d_sess, d_zero, folder=f, guard=False)
    for d in (d_sess, d_zero):
        pd.testing.assert_frame_equal(day_slice(m, d), day_slice(old, d))
    assert len(day_slice(m, d_sess)) == 3 and len(day_slice(m, d_zero)) == 3


# ---- (5) only marked days have their bars read, one read per year ----

def test_only_marked_days_have_their_bars_read_once_per_year(fresh, monkeypatch):
    f = fresh
    s = sid(f, "DEADA")
    d_good, d_false, d_close = DAYS[1], DAYS[2], DAYS[3]
    for d in (d_good, d_false, d_close):
        set_bhav(f, s, d, 100.0, 105.0, 95.0, last=100.0)
    put_days(f, s, "KITE", [
        {"day": d_good, "bars": [bar(d_good, t, 100.0) for t in mins(3)]},
        {"day": d_false, "bars": [bar(d_false, t, 100.0, high=106.5, low=100.0) for t in mins(3)]},
        {"day": d_close, "bars": [bar(d_close, t, 106.0) for t in mins(3)]},
    ])
    calls = []
    real = ms.load_minute

    def spy(*a, **k):
        calls.append((a, k))
        return real(*a, **k)

    monkeypatch.setattr(mc.ms, "load_minute", spy)
    t = mc.day_sources(s, d_good, d_close, folder=f).set_index("date")
    assert t.loc[d_good, "source"] == "KITE"
    assert (t.loc[d_false, "source"], t.loc[d_false, "reason"]) == ("NONE", "PRICE_OUT_OF_RANGE")
    assert (t.loc[d_close, "source"], t.loc[d_close, "reason"]) == ("NONE", "PRICE_OFF_CLOSE")
    assert len(calls) == 1                                # all marked days of the year in one read
    a, k = calls[0]
    assert (a[0], a[1], a[2]) == (s, d_false, d_close)    # not d_good: it is not marked
    assert k["prices"] == "raw" and k["folder"] == f


# ---- (17) a special-session day with a false minute ----

def test_special_session_false_minute(fresh):
    f = fresh
    s = sid(f, "DEADA")
    d = DAYS[42]
    set_bhav(f, s, d, 100.0, 105.0, 95.0, last=100.0)
    write_special(f, [special_row(d, "MUHURAT", "", "", in_bhavcopy="yes")])
    bars = ([bar(d, "18:30", 100.0), bar(d, "18:45", 100.0),
             bar(d, "18:50", 100.0, high=110.0, low=100.0, volume=0),
             bar(d, "19:00", 100.0), bar(d, "19:15", 100.0)])
    put_days(f, s, "KITE", [{"day": d, "bars": bars}])
    t = mc.day_sources(s, d, d, folder=f)
    assert t.iloc[0]["source"] == "KITE" and t.iloc[0]["reason"] == "KITE"
    assert t.attrs["guard"] == []
    e = t.attrs["cut"][0]
    assert (e["bars"], e["cut"], e["cut_traded"], cut_times(e)) == (5, 1, 0, ["18:50"])
    m = mc.load_minute_best(s, d, d, folder=f)
    assert list(m["ts"].dt.strftime("%H:%M")) == ["18:30", "18:45", "19:00", "19:15"]
    full = mc.load_minute_best(s, d, d, folder=f, regular_hours=False)
    assert list(full["ts"].dt.strftime("%H:%M")) == ["18:30", "18:45", "19:00", "19:15"]
    old = mc.load_minute_best(s, d, d, folder=f, guard=False)
    assert len(old) == 5


# ---- (18) two day tables and two bar tables with cut days join with pd.concat ----

def test_two_day_tables_and_two_bar_tables_with_cuts_join(fresh):
    f = fresh
    s = sid(f, "DEADA")
    days = DAYS[43:47]
    for d in days:
        set_bhav(f, s, d, 100.0, 100.0, 100.0, last=100.0)
    put_days(f, s, "KITE", [
        {"day": d, "bars": flat(d, mins(20), 100.0)
         + [bar(d, "09:35", 100.0, high=105.0, low=100.0, volume=100)]} for d in days])
    a, b = mc.day_sources(s, days[0], days[1], folder=f), mc.day_sources(s, days[2], days[3], folder=f)
    assert len(a.attrs["cut"]) == len(b.attrs["cut"]) == 2
    out = pd.concat([a, b], ignore_index=True)
    assert len(out) == 4
    ma, mb = mc.load_minute_best(s, days[0], days[1], folder=f), mc.load_minute_best(s, days[2], days[3], folder=f)
    assert len(ma.attrs["cut"]) == len(mb.attrs["cut"]) == 2
    bars = pd.concat([ma, mb], ignore_index=True)
    assert len(bars) == 80 and set(bars["ts"].dt.date) == set(days)
    assert "09:35" not in list(bars["ts"].dt.strftime("%H:%M"))


# ---- (19) the audit's list and stock_sources are unchanged ----

def test_audit_list_and_stock_sources_unchanged(fresh):
    f = fresh
    s = sid(f, "DEADA")
    d_cut, d_range, d_close = DAYS[1], DAYS[2], DAYS[3]
    for d in (d_cut, d_range, d_close):
        set_bhav(f, s, d, 100.0, 105.0, 95.0, last=100.0)
    cut_bars = flat(d_cut, mins(6), 100.0) + [bar(d_cut, "09:21", 100.0, high=106.5, low=100.0, volume=0)]
    range_bars = [bar(d_range, t, 100.0, high=106.5, low=95.0) for t in mins(3)]
    close_bars = [bar(d_close, t, 106.0) for t in mins(3)]
    items = [{"day": d_cut, "bars": cut_bars}, {"day": d_range, "bars": range_bars},
             {"day": d_close, "bars": close_bars}]
    for d in DAYS[:51]:
        if d in (d_cut, d_range, d_close):
            continue
        b = bhav_fields(f, s, d)
        items.append({"day": d, "bars": [bar(d, t, b["bhav_close"], high=b["bhav_high"], low=b["bhav_low"])
                                         for t in mins(3)]})
    put_days(f, s, "KITE", items)
    plain = mc.stock_sources(f, s, mc.traded_days(sm.history(s, d_cut, d_close, f)), mc.Context(f), d_cut, d_close)
    no_guard = mc.day_sources(s, d_cut, d_close, folder=f, guard=False)
    pd.testing.assert_frame_equal(plain, no_guard)
    assert set(plain["source"]) == {"KITE"}
    t = mc.day_sources(s, d_cut, d_close, folder=f).set_index("date")
    assert t.loc[d_cut, "source"] == "KITE"
    assert (t.loc[d_range, "source"], t.loc[d_range, "reason"]) == ("NONE", "PRICE_OUT_OF_RANGE")
    assert (t.loc[d_close, "source"], t.loc[d_close, "reason"]) == ("NONE", "PRICE_OFF_CLOSE")
    assert set(pd.DataFrame(t.attrs["guard"], columns=mc.GUARD_COLUMNS)["list"]) == {"RANGE", "CLOSE"}
    assert [e["date"] for e in t.attrs["cut"]] == [d_cut]
    prices = ap.PriceCheck(f, audit.Manual(None), date(2015, 12, 31), {s: "DEADA"}, log=q)
    gaps, _ = audit.audit_equity(f, [s], {s: "DEADA"}, audit.Manual(None),
                                 datetime(2015, 12, 31, 12, 0, tzinfo=mp.IST), log=q, plan_days={}, prices=prices)
    assert gaps == []
    assert all("PRICE_OFF" not in str(g.get("evidence", "")) for g in gaps)
    pc = prices.frame()
    assert list(pc["date"]) == [d_close] and list(pc["list"]) == ["CLOSE"] and list(pc["source"]) == ["KITE"]


# ---- (20) stores byte for byte the same ----

def test_stores_byte_for_byte_the_same(fresh):
    f = fresh
    s = sid(f, "DEADA")
    d_cut, d_range = DAYS[1], DAYS[2]
    for d in (d_cut, d_range):
        set_bhav(f, s, d, 100.0, 105.0, 95.0, last=100.0)
    cut_bars = flat(d_cut, mins(6), 100.0) + [bar(d_cut, "09:21", 100.0, high=110.0, low=100.0, volume=0)]
    range_bars = [bar(d_range, t, 100.0, high=106.5, low=95.0) for t in mins(3)]
    put_days(f, s, "KITE", [{"day": d_cut, "bars": cut_bars}, {"day": d_range, "bars": range_bars}])
    subs = ("equity_1min", "equity_1min_icici", "equity_1min_dhan", "NSE_CM_bhav", "security_master",
            "adjustments", "exits")
    before = {x: hashes(f, x) for x in subs}
    mc.day_sources(s, d_cut, d_range, folder=f)
    mc.day_sources(s, d_cut, d_range, folder=f, guard=False)
    mc.load_minute_best(s, d_cut, d_range, folder=f)
    mc.load_minute_best(s, d_cut, d_range, folder=f, guard=False)
    mc.load_minute_best(s, d_cut, d_range, folder=f, prices="ours", clean=False, regular_hours=False)
    assert {x: hashes(f, x) for x in subs} == before


# ---- (21) random check against a slow, simple loop written from the rule text ----

def slow_day(bars, sc, bc, last, bh, bl):
    """The rule of TASK #298 as a plain Python loop. Returns (stays, list, cut, cut_traded, ts, values)."""
    def good(x):
        return x if (x is not None and np.isfinite(x) and x > 0) else float("nan")

    def fmin2(a, b):
        return b if np.isnan(a) else a if np.isnan(b) else min(a, b)

    def fmax2(a, b):
        return b if np.isnan(a) else a if np.isnan(b) else max(a, b)

    def lists(lc, lh, ll):
        c, la, h, lo = good(bc), good(last), good(bh), good(bl)
        with np.errstate(divide="ignore", invalid="ignore"):
            co = fmin2(abs(lc / c - 1.0), abs(lc / la - 1.0))
            hl = fmax2(abs(lh / h - 1.0), abs(ll / lo - 1.0))
        lst = "CLOSE" if co > 0.05 else "HIGHLOW" if hl > 0.20 else ""
        return co, hl, lst

    all_lc, all_lh, all_ll = bars[-1]["close"], max(b["high"] for b in bars), min(b["low"] for b in bars)
    co_all, hl_all, lst_all = lists(all_lc, all_lh, all_ll)
    stored_high = all_lh / sc
    factor = abs(all_lh / stored_high) if stored_high not in (0, None) else 1.0
    factor = factor if np.isfinite(factor) else 1.0
    step = 0.05 * max(1.0, factor)
    false = []
    for b in bars:
        f = False
        if np.isfinite(bh) and bh > 0:
            f = f or b["high"] > bh + max(step, 0.01 * bh) + 1e-4
        if np.isfinite(bl) and bl > 0:
            f = f or b["low"] < bl - max(step, 0.01 * bl) - 1e-4
        false.append(f)
    if not any(false):
        if lst_all != "":
            return False, lst_all, 0, 0, [], (all_lc, all_lh, all_ll, co_all, hl_all)
        return True, "", 0, 0, [], (all_lc, all_lh, all_ll, co_all, hl_all)
    rem = [b for b, f in zip(bars, false) if not f]
    cut = sum(false)
    cut_traded = sum(1 for b, f in zip(bars, false) if f and b["volume"] > 0)
    traded = sum(1 for b in bars if b["volume"] > 0)
    ts = [b["date"] for b, f in zip(bars, false) if f]
    if not rem:
        left = True
    else:
        lc, lh, ll = rem[-1]["close"], max(b["high"] for b in rem), min(b["low"] for b in rem)
        co_r, _, lst_r = lists(lc, lh, ll)
        left = (cut_traded > 0.10 * traded + 1e-9) or (co_r > 0.02) or (lst_r != "")
    if left:
        return False, (lst_all if lst_all != "" else "RANGE"), 0, 0, [], (all_lc, all_lh, all_ll, co_all, hl_all)
    return True, "", cut, cut_traded, ts, (all_lc, all_lh, all_ll, co_all, hl_all)


def test_random_days_match_slow_loop(fresh):
    f = fresh
    s = sid(f, "DEADA")
    rng = np.random.default_rng(298)
    days = DAYS[1:25]
    kite_items, icici_items = [], []
    slow = {}
    for i, d in enumerate(days):
        bc = round(float(rng.uniform(50.0, 500.0)), 2)
        bh = round(bc * float(rng.uniform(1.02, 1.15)), 2)
        bl = round(bc * float(rng.uniform(0.85, 0.98)), 2)
        last = round(bc * float(rng.uniform(0.98, 1.02)), 2)
        if i % 7 == 3:
            bh = 0.0                                       # that side is not checked
        set_bhav(f, s, d, bc, bh, bl, last=last)
        sc = float(rng.choice([0.5, 1.0, 2.0, 4.0]))
        n = int(rng.integers(4, 15))
        start = int(rng.integers(0, 375 - n))
        times = mins(n, start=9 * 60 + 15 + start)
        bars = []
        for t in times:
            close = round(bc * float(rng.uniform(0.995, 1.005)), 2)
            r = float(rng.random())
            if r < 0.12:
                high = round(bh * float(rng.uniform(1.10, 1.30)), 2) if bh > 0 else round(bc * 1.2, 2)
            else:
                high = round(max(close, bc * float(rng.uniform(0.995, 1.005))), 2)
            r = float(rng.random())
            if r < 0.12:
                low = round(bl * float(rng.uniform(0.70, 0.85)), 2) if bl > 0 else round(bc * 0.8, 2)
            else:
                low = round(min(close, bc * float(rng.uniform(0.995, 1.005))), 2)
            high, low = max(high, close), min(low, close)
            vol = 0 if rng.random() < 0.4 else int(rng.integers(100, 500))
            bars.append(bar(d, t, close, high=high, low=low, volume=vol))
        source = "KITE" if i % 2 == 0 else "ICICI"
        (kite_items if source == "KITE" else icici_items).append({"day": d, "bars": bars, "sc": sc})
        slow[d] = (bars, sc, bc, last, bh, bl)
    put_days(f, s, "KITE", kite_items)
    put_days(f, s, "ICICI", icici_items)

    t = mc.day_sources(s, days[0], days[-1], folder=f)
    tr = t.set_index("date")
    g = pd.DataFrame(t.attrs["guard"], columns=mc.GUARD_COLUMNS)
    g_by = {x["date"]: x for x in g.to_dict("records")} if len(g) else {}
    cuts = {e["date"]: e for e in t.attrs["cut"]}
    m = mc.load_minute_best(s, days[0], days[-1], folder=f)
    expected_ts = []
    n_cut = n_skip = 0
    for i, d in enumerate(days):
        bars, sc, bc, last, bh, bl = slow[d]
        source = "KITE" if i % 2 == 0 else "ICICI"
        stays, lst, cut, cut_traded, ts, vals = slow_day(bars, sc, bc, last, bh, bl)
        if stays:
            assert tr.loc[d, "source"] == source, d
            if cut:
                n_cut += 1
                e = cuts[d]
                assert (e["source"], e["bars"], e["cut"], e["cut_traded"]) == (source, len(bars), cut, cut_traded)
                assert cut_times(e) == [x.strftime("%H:%M") for x in ts]
                cutset = {x.strftime("%H:%M") for x in ts}
                expected_ts += [(d, b["date"].strftime("%H:%M")) for b in bars
                                if b["date"].strftime("%H:%M") not in cutset]
            else:
                assert d not in cuts
                expected_ts += [(d, b["date"].strftime("%H:%M")) for b in bars]
        else:
            n_skip += 1
            reason = {"CLOSE": "PRICE_OFF_CLOSE", "HIGHLOW": "PRICE_OFF_HIGHLOW",
                      "RANGE": "PRICE_OUT_OF_RANGE"}[lst]
            assert (tr.loc[d, "source"], tr.loc[d, "reason"], tr.loc[d, "day_flags"]) == ("NONE", reason, ""), d
            x = g_by[d]
            lc, lh, ll, co, hl = vals
            assert x["source"] == source and x["list"] == lst
            assert (x["loaded_close"], x["loaded_high"], x["loaded_low"]) == \
                (pytest.approx(lc, rel=1e-9), pytest.approx(lh, rel=1e-9), pytest.approx(ll, rel=1e-9))
            assert x["bhav_close"] == pytest.approx(bc, rel=1e-9)
            assert x["bhav_last"] == pytest.approx(last, rel=1e-9)
            assert x["close_off_pct"] == pytest.approx(round(float(co) * 100, 2), abs=0.011)
            assert x["hl_off_pct"] == pytest.approx(round(float(hl) * 100, 2), abs=0.011)
    got = list(zip(m["ts"].dt.date, m["ts"].dt.strftime("%H:%M")))
    assert sorted(got) == sorted(expected_ts)
    assert n_cut >= 1 and n_skip >= 1
    ct = m.attrs["cut"]
    assert isinstance(ct, mc.AttrsTable) and list(ct.columns) == ["date", "source", "bars", "cut", "cut_traded"]
    assert set(ct["date"]) == set(cuts)
