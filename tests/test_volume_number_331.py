"""P331 / P342: days whose Kite day candle has volume 0 get the volume number of the nearest normal day when they are
loaded (minute_store.fill_volume_number). Made-up stores of tests/test_price_guard_282.py; no network."""
from datetime import date

import numpy as np
import pandas as pd
import pytest

from backfill.equity import minute_combined as mc
from backfill.equity import minute_store as ms
from tests.test_icici_plan import DAYS, hashes, sid
from tests.test_price_guard_282 import (  # noqa: F401
    base, fresh, kite_day, mk_bars, no_network, row_bars, set_bhav, write_kite)

D = [date(2018, 10, x) for x in (1, 3, 4, 5, 8, 9)]


def table(*rows, **change):
    """days.parquet rows (date, vol_ratio, minute_volume_scale, minute_scale, our_factor, kite_volume)."""
    t = pd.DataFrame([{"date": d, "vol_ratio": v, "minute_volume_scale": mv, "minute_scale": ms_, "our_factor": f,
                       "kite_volume": kv, "minute_volume": 1000.0, "bhav_volume": 900.0, "ratio": 2.0}
                      for d, v, mv, ms_, f, kv in rows])
    return t.assign(**change)


NAN = np.nan


def number(t, i):
    return t["vol_ratio"].iat[i], t["minute_volume_scale"].iat[i]


def test_nearest_normal_day_with_the_same_scale_and_factor():
    t = table((D[0], 0.2, 1.0, 1.0, 5.0, 100), (D[1], NAN, 1.0, 1.0, 5.0, 0), (D[2], 0.9, 1.0, 1.0, 1.0, 100),
              (D[3], 0.8, 1.0, 2.0, 5.0, 100), (D[4], 0.3, 1.0, 1.0, 5.0, 100))
    before = t.copy()
    out = ms.fill_volume_number(t)
    assert number(out, 1) == (0.2, 1.0)            # 1 Oct; not 4 Oct (other factor) or 5 Oct (other scale)
    pd.testing.assert_frame_equal(t, before)       # the given table is not changed
    rest = [0, 2, 3, 4]
    pd.testing.assert_frame_equal(out.iloc[rest], t.iloc[rest])
    pd.testing.assert_frame_equal(out.drop(columns=["vol_ratio", "minute_volume_scale"]),
                                  t.drop(columns=["vol_ratio", "minute_volume_scale"]))


def test_both_numbers_come_from_the_same_day_and_a_tie_takes_the_earlier():
    t = table((D[3], 0.5, 4.0, 1.0, 1.0, 100), (D[2], NAN, 1.0, 1.0, 1.0, 0), (D[1], 0.25, 2.0, 1.0, 1.0, 100))
    assert number(ms.fill_volume_number(t), 1) == (0.25, 2.0)      # 3 Oct and 5 Oct are equally near, any row order


@pytest.mark.parametrize("col, value", [("vol_ratio", 0.0), ("vol_ratio", np.inf), ("minute_volume_scale", NAN),
                                        ("minute_volume", 0.0), ("bhav_volume", 0.0), ("bhav_volume", NAN)])
def test_a_day_that_is_not_normal_lends_nothing(col, value):
    t = table((D[0], 0.2, 1.0, 1.0, 1.0, 100), (D[1], NAN, 1.0, 1.0, 1.0, 0), (D[2], 0.9, 1.0, 1.0, 1.0, 100))
    t.loc[2, col] = value
    assert number(ms.fill_volume_number(t), 1) == (0.2, 1.0)


def test_two_empty_days_do_not_lend_to_each_other():
    t = table((D[0], NAN, 1.0, 1.0, 1.0, 0), (D[1], NAN, 1.0, 1.0, 1.0, 0), (D[5], 0.7, 1.0, 1.0, 1.0, 100))
    out = ms.fill_volume_number(t)
    assert list(out["vol_ratio"]) == [0.7, 0.7, 0.7]


def test_nothing_to_do_returns_the_same_table():
    good = (D[0], 0.2, 1.0, 1.0, 1.0, 100)
    no_candle = table(good, (D[1], NAN, 1.0, 1.0, 1.0, NAN))       # no day candle at all: not this rule
    assert ms.fill_volume_number(no_candle) is no_candle
    full = table(good)
    assert ms.fill_volume_number(full) is full
    old = table(good, (D[1], NAN, 1.0, 1.0, 1.0, 0)).drop(columns="our_factor")
    assert ms.fill_volume_number(old) is old
    alone = ms.fill_volume_number(table(good, (D[1], NAN, 1.0, 1.0, 9.0, 0)))
    assert np.isnan(alone["vol_ratio"].iat[1])                     # no day with this factor: stays empty


def kite_row(f, s, day, kite_volume=300.0, vol_ratio=1.0, **more):
    x = kite_day(f, s, day, **more)
    return {**x, "kite_volume": kite_volume, "vol_ratio": vol_ratio, "bhav_volume": 300.0}


def test_acc_day_loads_with_volume_and_the_files_stay(fresh):  # noqa: F811
    f = fresh
    s = sid(f, "DEADA")
    d0, empty, d2 = DAYS[4:7]
    rows = [kite_row(f, s, d0, vol_ratio=0.2), kite_row(f, s, empty, kite_volume=0.0, vol_ratio=NAN),
            kite_row(f, s, d2, vol_ratio=0.5)]
    write_kite(f, s, rows, [row_bars(x) for x in rows])
    before = hashes(f, "equity_1min")
    m = ms.load_minute(s, folder=f)
    day = m["ts"].dt.date
    assert list(m.loc[day == empty, "volume"]) == [20.0, 20.0]     # 100 x 0.2, the earlier neighbour
    assert list(m.loc[day == d0, "volume"]) == [20.0, 20.0] and list(m.loc[day == d2, "volume"]) == [50.0, 50.0]
    one = ms.load_minute(s, empty, empty, folder=f)                # one day asked: the neighbour is still found
    assert list(one["volume"]) == [20.0, 20.0]
    stored = ms.load_minute(s, folder=f, prices="kite")
    assert set(stored["volume"]) == {100}                          # as stored
    best = mc.load_minute_best(s, d0, d2, folder=f)
    assert best["volume"].notna().all() and set(best["source"]) == {"KITE"}
    for c in ("open", "high", "low", "close"):
        assert list(m[c]) == list(stored[c])                       # ratio 1: no price moved
    assert hashes(f, "equity_1min") == before


def til_day(f, s, bad, traded):
    """Kite's day candle and the filler minutes are 2.80 (no volume), the real minutes are on the normal scale 50, and
    the ratio of the day comes from 2.80: the filler loads at NSE's close, the real minutes about 18 times too high."""
    set_bhav(f, s, bad, 100.0, 102.0, 98.0)
    row = kite_row(f, s, bad, kite_volume=0.0, vol_ratio=NAN, ratio=100.0 / 2.8, minute_rows=5)
    row.update(minute_open=2.8, minute_high=50.5, minute_low=2.8, minute_close=50.0, kite_close=2.8)
    fill = [{**b, "open": 2.8, "high": 2.8, "low": 2.8, "close": 2.8} for b in
            mk_bars(bad, ["09:15", "10:00", "11:00"], volume=0)]
    return row, fill + mk_bars(bad, ["14:30", "15:15"], 50.0, volume=traded)


def test_til_day_is_left_out_and_not_shown_at_the_closing_price(fresh, monkeypatch):  # noqa: F811
    f = fresh
    s = sid(f, "DEADA")
    d0, bad, d2 = DAYS[4:7]
    row, bars = til_day(f, s, bad, traded=177)
    rows = [kite_row(f, s, d0), row, kite_row(f, s, d2)]
    write_kite(f, s, rows, [row_bars(rows[0]), bars, row_bars(rows[2])])
    t = mc.day_sources(s, d0, d2, folder=f).set_index("date")
    assert (t.loc[bad, "source"], t.loc[bad, "reason"]) == ("NONE", "PRICE_OFF_CLOSE")
    assert (t.loc[[d0, d2], "source"] == "KITE").all()
    assert bad not in set(mc.load_minute_best(s, d0, d2, folder=f)["ts"].dt.date)
    # without the rule the day stayed, with only the flat filler bars at NSE's close
    monkeypatch.setattr(ms, "fill_volume_number", lambda days: days)
    old = mc.load_minute_best(s, bad, bad, folder=f)
    assert len(old) == 3 and np.allclose(old["close"], 100.0) and old["volume"].isna().all()
