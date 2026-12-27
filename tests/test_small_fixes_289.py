"""Small fixes of 27 Dec 2026: joining the bars of several stocks (P320), a missing stored bhavcopy high / low in the
price guard's first pass (P323), a bhavcopy price of 0 (P324), the end of two Muhurat sessions (P325). The synthetic
world of tests/test_price_guard_282.py; no network, .env never read, the stores are only read."""
import copy
from datetime import date

import numpy as np
import pandas as pd
import pytest

from backfill.equity import minute_combined as mc
from backfill.equity import price_guard as pg
from backfill.equity import special_sessions as ss
from tests.test_icici_plan import DAYS, sid
from tests.test_price_guard_282 import (base, fresh, icici_day, kite_day, mk_bars, no_network, row_bars,  # noqa: F401
                                        set_bhav, write_icici, write_kite)


def two_stocks(f):
    a, b = sid(f, "DEADA"), sid(f, "DEADB")
    write_kite(f, a, [kite_day(f, a, DAYS[1]), kite_day(f, a, DAYS[2], close=5000.0)],
               [mk_bars(DAYS[1], ["09:15", "09:16"]), mk_bars(DAYS[2], ["09:15"], 5000.0)])
    write_kite(f, b, [kite_day(f, b, DAYS[1])], [mk_bars(DAYS[1], ["09:15"])])
    return [mc.load_minute_best(s, DAYS[1], DAYS[2], folder=f) for s in (a, b)]


@pytest.mark.parametrize("change", [lambda m: m, lambda m: m[m["volume"] > 0], lambda m: m.copy(), copy.deepcopy,
                                    lambda m: m.assign(x=1).reset_index(drop=True)])
def test_bars_of_several_stocks_can_be_joined(fresh, change):
    a, b = (change(m) for m in two_stocks(fresh))
    out = pd.concat([a, b, a], ignore_index=True)
    assert len(out) == 5 and out["security_id"].nunique() == 2 and out.attrs == {}


def test_attrs_tables_stay_normal_tables(fresh):
    a, _ = two_stocks(fresh)
    days, guard = a.attrs["days"], a.attrs["guard"]
    assert isinstance(days, pd.DataFrame) and list(days.columns) == mc.DAY_COLUMNS
    assert list(guard["date"]) == [DAYS[2]] and list(guard.columns) == mc.GUARD_COLUMNS
    assert list(days.loc[days["date"] == DAYS[2], "source"]) == ["NONE"]
    assert days.equals(days.copy()) and days.set_index("date").loc[DAYS[1], "source"] == "KITE"
    assert days.attrs["security_id"] and len(days.attrs["guard"]) == 1
    assert (days == days) is True and (days != days) is False and (days == days.copy()) is False
    assert days.eq(days.copy())["source"].all()


@pytest.mark.parametrize("source", ["KITE", "ICICI"])
def test_missing_stored_high_low_is_taken_from_the_bhavcopy(fresh, source):
    f = fresh
    s = sid(f, "DEADA")
    good, bad = DAYS[1], DAYS[2]
    for d in (good, bad):
        set_bhav(f, s, d, 100.0, 101.0, 99.0)
    make, write = (kite_day, write_kite) if source == "KITE" else (icici_day, write_icici)
    rows = [make(f, s, good, close=100.0, high=101.0, low=99.0), make(f, s, bad, close=100.0, high=150.0, low=99.0)]
    for r in rows:
        r.update(bhav_high=np.nan, bhav_low=np.nan)
    write(f, s, rows, [row_bars(r) for r in rows])
    t = mc.day_sources(s, good, bad, folder=f).set_index("date")
    assert t.loc[good, "source"] == source
    assert (t.loc[bad, "source"], t.loc[bad, "reason"]) == ("NONE", "PRICE_OFF_HIGHLOW")


def test_zero_bhavcopy_price_counts_as_missing():
    x = [np.array([v]) for v in (100.0, 101.0, 99.0)]
    zero, ok = np.array([0.0]), np.array([100.0])
    with np.errstate(all="raise"):
        assert pg.price_lists(*x, zero, zero, zero, zero)[2][0] == ""
        assert pg.price_lists(*x, zero, ok, zero, ok)[2][0] == ""
        assert pg.price_lists(*x, np.array([50.0]), zero, ok, ok)[2][0] == pg.CLOSE
        assert pg.price_lists(*x, ok, ok, zero, np.array([50.0]))[2][0] == pg.HIGHLOW


@pytest.mark.parametrize("stored", ["zero", "zero everywhere"])
def test_stored_zero_nse_price_does_not_skip_a_good_day(fresh, stored):
    f = fresh
    s = sid(f, "DEADA")
    d = DAYS[1]
    n = (0.0, 0.0, 0.0) if stored == "zero everywhere" else (100.0, 101.0, 99.0)
    set_bhav(f, s, d, *n)
    r = kite_day(f, s, d, close=100.0, high=101.0, low=99.0)
    r.update(bhav_close=0.0, bhav_high=0.0, bhav_low=0.0)
    write_kite(f, s, [r], [row_bars(r)])
    assert mc.day_sources(s, d, d, folder=f)["source"].tolist() == ["KITE"]


def test_muhurat_2016_and_2017_end_at_1930(tmp_path):
    df = ss.load_special_sessions(str(tmp_path)).set_index("date")
    for d in (date(2016, 10, 30), date(2017, 10, 19)):
        assert (df.loc[d, "kind"], df.loc[d, "start"], df.loc[d, "end"]) == ("MUHURAT", "18:30", "19:30")
