"""#300: the right day factor for single ICICI days whose minutes are on another scale (day_scale_fixes, the extra
note in derive, icici_minute.py fix-day-factor). Synthetic data in tmp_path only; no network; no .env."""
import hashlib
import os
import shutil

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import pytest
import requests

import config
import icici_minute as cli
from backfill import fetch
from backfill.equity import adjustments as adj
from backfill.equity import icici_download as idl
from backfill.equity import icici_store as st
from backfill.equity import minute_download as md
from backfill.equity import minute_plan as mp
from backfill.equity import minute_store as ms
from backfill.equity import price_guard as pg
from backfill.equity import security_master as sm
from backfill.job import STOP
from backfill.locks import RunLock
from tests.test_equity_minute_download import FastStop
from tests.test_icici_plan import DAYS, NOW, FakeBreeze, build_world, q, raw, sid

LBL4 = ("HIGHLOW_DIFF", "CLOSE_DIFF", "CLOSING_AUCTION", "VOLUME_DIFF")


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    def refuse(*a, **k):
        raise AssertionError("a test tried to reach the network")
    monkeypatch.setattr(requests.Session, "request", refuse)
    monkeypatch.setattr(config, "load_env", lambda: {})
    monkeypatch.setattr(fetch, "STOP", FastStop())
    STOP.clear()
    yield
    STOP.clear()


class NoWait(fetch.RateLimiter):
    def __init__(self, rate):
        super().__init__(rate)

    def wait(self):
        pass


@pytest.fixture(scope="module")
def downloaded(tmp_path_factory):
    f = str(tmp_path_factory.mktemp("day_factor_300") / "data")
    mpatch = pytest.MonkeyPatch()
    mpatch.setattr(config, "load_env", lambda: {})
    build_world(f)
    from backfill.equity import icici_plan as ip
    ip.plan(f, client=FakeBreeze(), now=NOW, log=q)
    mpatch.setattr(fetch, "STOP", FastStop())
    mpatch.setattr(idl, "RateLimiter", NoWait)
    res = idl.download(f, client=FakeBreeze(), now=NOW, log=q)
    mpatch.undo()
    s = res["stats"]
    assert not (s["cap"] or s["stopped"] or s["auth"] or s["rate_stop"]) and s["failed_chunks"] == 0
    return f


def all_hashes(folder):
    out = {}
    for root, _, files in os.walk(folder):
        for name in files:
            if name == ".lock":
                continue
            p = os.path.join(root, name)
            with open(p, "rb") as fh:
                out[os.path.relpath(p, folder)] = hashlib.sha256(fh.read()).hexdigest()
    return out


def sub_hashes(folder, sub):
    root0 = os.path.join(folder, sub)
    out = {}
    for root, _, files in os.walk(root0):
        for name in files:
            p = os.path.join(root, name)
            with open(p, "rb") as fh:
                out[os.path.relpath(p, root0)] = hashlib.sha256(fh.read()).hexdigest()
    return out


# ---- the rule on a hand-built days frame ----

def unit_row(day=None, **kw):
    """One day at scale 2 (minutes = bhav / 2, volume = bhav x 2) while the stored scale is 1.0."""
    row = {"date": DAYS[2] if day is None else day, "minute_rows": 375,
           "minute_high": 55.0, "minute_low": 45.0, "minute_close": 50.0, "minute_volume": 20000.0,
           "bhav_high": 110.0, "bhav_low": 90.0, "bhav_close": 100.0, "bhav_volume": 10000.0,
           "icici_close": 100.0, "icici_scale": 1.0, "check": ""}
    row.update(kw)
    return row


def factor_table(rows, sid_="S1"):
    return pd.DataFrame([{"security_id": sid_, "from_date": a, "to_date": b, "factor": f} for a, b, f in rows])


F2 = factor_table([(DAYS[0], DAYS[40], 2.0)])


def fixes_of(*rows, factors=None, sid_="S1"):
    return idl.day_scale_fixes(pd.DataFrame(list(rows)), F2 if factors is None else factors, sid_)


def test_day_scale_fixes_basic_and_optional_check_column():
    d = pd.DataFrame([unit_row()])                     # no check column at all
    assert idl.day_scale_fixes(d, F2, "S1") == {0: 2.0}
    assert idl.day_scale_fixes(d, F2, "OTHER") == {}   # factors of another stock do not apply


def test_condition1_minutes_row_and_finite_positive_values():
    assert fixes_of(unit_row(minute_rows=0)) == {}
    assert fixes_of(unit_row(minute_rows=np.nan)) == {}
    # a zero bhavcopy price and the minute price 0 (without the >0 guard scale_ok would pass 0 vs 0)
    assert fixes_of(unit_row(minute_high=0.0, bhav_high=0.0)) == {}
    # zero volumes on both sides (without the >0 guard the volume difference would be 0)
    assert fixes_of(unit_row(minute_volume=0.0, bhav_volume=0.0)) == {}
    # NaN volume (without the finite guard abs(NaN) > tol is False and would fit)
    assert fixes_of(unit_row(minute_volume=np.nan)) == {}
    # no bhavcopy row at all
    assert fixes_of(unit_row(bhav_high=np.nan, bhav_low=np.nan, bhav_close=np.nan, bhav_volume=np.nan)) == {}
    for c in ("minute_high", "minute_low", "minute_close", "minute_volume",
              "bhav_high", "bhav_low", "bhav_close", "bhav_volume"):
        assert fixes_of(unit_row(**{c: 0.0})) == {}, c
        assert fixes_of(unit_row(**{c: np.nan})) == {}, c
    assert fixes_of(unit_row(icici_scale=np.nan)) == {}


def test_condition1_a_day_without_its_own_day_candle_is_not_changed():
    assert fixes_of(unit_row(icici_close=np.nan)) == {}
    rows, dcs, bhav = make_derive_inputs(20, lambda i: 2.0 if i < 10 else 1.0, lambda i: 2.0 if i < 10 else 1.0,
                                         lambda i: 2.0 if i < 10 else 1.0, lambda i: 2.0 if i < 10 else 1.0)
    dcs = dcs[dcs["date"] != DAYS[10]]                 # a raw day that takes the level 2 of the day before
    factors = factor_table([(DAYS[0], DAYS[9], 2.0), (DAYS[10], DAYS[19], 1.0)])
    d = idl.derive(rows, dcs, bhav, factors, "S1").iloc[10]
    assert d["icici_scale"] == 2.0 and "SCALE_UNSURE" in d["check"] and "day factor" not in d["note"]


def test_outage_day_with_a_small_part_of_the_volume_is_not_changed():
    """GRUH 2017-07-10: 16 bars, the prices fit after factor 1, 3 % of NSE's volume."""
    factors = factor_table([(DAYS[0], DAYS[40], 2.0)])
    row = unit_row(minute_rows=16, minute_close=492.8, minute_high=496.1, minute_low=478.25, minute_volume=5981.0,
                   bhav_close=496.85, bhav_high=499.95, bhav_low=478.25, bhav_volume=173577.0, icici_scale=2.0,
                   icici_close=496.85)
    assert fixes_of(row, factors=factors) == {}
    assert fixes_of({**row, "minute_volume": 173577.0}, factors=factors) == {0: 1.0}


def test_condition2_a_day_fine_at_its_scale_is_not_changed():
    # at scale 1 the day is 4.85% off the bhav close (below CLOSE_OFF 5%, high/low 4.85% below 20%), so price_lists
    # is empty; the allowed 1.051 scale would fit within 2% (its volume too). Rule 2 keeps the day unchanged.
    c = 1.051
    row = unit_row(minute_high=110.0 / c, minute_low=90.0 / c, minute_close=100.0 / c,
                   minute_volume=10000.0 * c, icici_scale=1.0)
    factors = factor_table([(DAYS[0], DAYS[20], 105.1), (DAYS[21], DAYS[40], 100.0)])
    assert idl.allowed_scales(factors, "S1", DAYS[2]) == sorted([1.0, 1.051, 105.1])
    assert pg.price_lists(row["minute_close"] * np.array([1.0]), row["minute_high"] * np.array([1.0]),
                          row["minute_low"] * np.array([1.0]), np.array([100.0]), np.nan, np.array([110.0]),
                          np.array([90.0]))[2][0] == ""
    assert fixes_of(row, factors=factors) == {}


def test_condition3_only_allowed_scales_and_not_within_5pct_of_current():
    # scale 3 would fit the prices and volume but the factors only allow 1.0 and 2.0
    row = unit_row(minute_high=110.0 / 3, minute_low=90.0 / 3, minute_close=100.0 / 3,
                   minute_volume=10000.0 * 3)
    assert fixes_of(row) == {}
    # 1.045 fits within 2% but is within 5% of the current scale 1.0: not a candidate
    c = 1.045
    row = unit_row(minute_high=110.0 * 0.981 / c, minute_low=90.0 * 0.981 / c,
                   minute_close=100.0 * 0.981 / c, minute_volume=10000.0 * c, icici_scale=1.0)
    factors = factor_table([(DAYS[0], DAYS[40], 104.5), (DAYS[10], DAYS[20], 100.0)])
    assert 1.045 in idl.allowed_scales(factors, "S1", DAYS[2])
    assert idl.scale_ok({"close": row["minute_close"], "high": row["minute_high"], "low": row["minute_low"]},
                        {"close": 100.0, "high": 110.0, "low": 90.0}, [1.045])[0]
    assert fixes_of(row, factors=factors) == {}


def test_condition4_volume_tolerance():
    # prices fit at scale 2; minute_volume / 2 is ratio x bhav_volume
    for ratio, want in ((1.26, {}), (1.10, {}), (1.049, {0: 2.0}), (1.051, {}), (0.951, {0: 2.0}),
                        (0.949, {})):
        row = unit_row(minute_volume=10000.0 * 2 * ratio)
        assert fixes_of(row) == want, ratio
    assert idl.DAY_VOLUME_TOL == 0.05


def test_condition5_each_price_within_2pct():
    for c, val in (("minute_close", 50.0), ("minute_high", 55.0), ("minute_low", 45.0)):
        for k, want in ((1.019, {0: 2.0}), (1.021, {}), (0.981, {0: 2.0}), (0.979, {})):
            row = unit_row(**{c: val * k})
            assert fixes_of(row) == want, (c, k)


def test_condition5_exactly_one_candidate_fits():
    # allowed scales 1.06 and 1.08 both fit close/high/low within 2% and volume within 5%
    factors = factor_table([(DAYS[0], DAYS[40], 108.0), (DAYS[10], DAYS[20], 100.0),
                            (DAYS[21], DAYS[40], 108.0 / 1.06)])
    allowed = idl.allowed_scales(factors, "S1", DAYS[2])
    assert 1.06 in allowed and 1.08 in allowed
    row = unit_row(minute_high=110.0 * 0.94, minute_low=90.0 * 0.94, minute_close=100.0 * 0.94,
                   minute_volume=10000.0 * 1.07)
    assert idl.day_scale_fixes(pd.DataFrame([row]), factors, "S1") == {}


def test_condition6_mixed_day_is_not_changed():
    assert fixes_of(unit_row(check="MIXED_SERIES")) == {}
    assert fixes_of(unit_row(check="SHORT_DAY|MIXED_SERIES")) == {}
    assert fixes_of(unit_row(check="SHORT_DAY")) == {0: 2.0}


def test_condition11_a_stray_low_is_not_changed():
    row = unit_row(minute_close=100.0, minute_high=110.0, minute_low=45.0, minute_volume=10000.0)
    _, _, lst = pg.price_lists(np.array([100.0]), np.array([110.0]), np.array([45.0]), np.array([100.0]),
                               np.nan, np.array([110.0]), np.array([90.0]))
    assert lst[0] == pg.HIGHLOW                    # the day is listed at its current scale
    assert fixes_of(row) == {}


# ---- derive on hand-built examples (the three evidence cases) ----

def base_bhav(i):
    c = 100.0 + i
    return {"open": round(c * 0.99, 2), "high": round(c * 1.1, 2), "low": round(c * 0.9, 2), "close": c,
            "volume": 10000 + 10 * i}


def make_derive_inputs(n, day_scale, min_scale, day_vol, min_vol):
    days = list(DAYS[:n])
    rows, dcs, bhav = [], [], []
    for i, d in enumerate(days):
        b = base_bhav(i)
        ds, ms_ = day_scale(i), min_scale(i)
        dv, mv = day_vol(i), min_vol(i)
        rows.append({"date": d, "minute_rows": 375, "bars_outside": 2, "first_bar": "09:07", "last_bar": "15:31",
                     "minute_open": b["open"] / ms_, "minute_high": b["high"] / ms_, "minute_low": b["low"] / ms_,
                     "minute_close": b["close"] / ms_, "minute_volume": b["volume"] * mv, "fetched": True,
                     "before_start": False, "fetched_at": "2015-06-01 10:00:00", "run_id": "r"})
        dcs.append({"date": d, "open": b["open"] / ds, "high": b["high"] / ds, "low": b["low"] / ds,
                    "close": b["close"] / ds, "volume": b["volume"] * dv})
        bhav.append({"date": d, "symbol": "EX", "series": "EQ", **b})
    return pd.DataFrame(rows), pd.DataFrame(dcs), pd.DataFrame(bhav)


def test_britannia_day_candle_raw_minutes_half_factor_2():
    rows, dcs, bhav = make_derive_inputs(1, lambda i: 1.0, lambda i: 2.0, lambda i: 1.0, lambda i: 2.0)
    factors = factor_table([(DAYS[0], DAYS[0], 2.0)], "S1")
    d = idl.derive(rows, dcs, bhav, factors, "S1").iloc[0]
    assert d["icici_scale"] == 2.0 and d["icici_volume_scale"] == 0.5
    assert d["icici_scale_measured"] == 1.0 and d["check"] == "OK"
    assert d["note"] == "day factor 1 -> 2 (the day's minutes are on another scale than its level)"


def test_hathway_three_days_at_5_before_a_long_level_1():
    rows, dcs, bhav = make_derive_inputs(
        20, lambda i: 5.0 if i < 3 else 1.0, lambda i: 5.0 if i < 3 else 1.0,
        lambda i: 5.0 if i < 3 else 1.0, lambda i: 5.0 if i < 3 else 1.0)
    factors = factor_table([(DAYS[0], DAYS[2], 5.0), (DAYS[3], DAYS[19], 1.0)], "S1")
    d = idl.derive(rows, dcs, bhav, factors, "S1")
    hit = d.iloc[:3]
    assert list(hit["icici_scale"]) == [5.0] * 3 and list(hit["icici_volume_scale"]) == [0.2] * 3
    assert list(hit["check"]) == ["OK"] * 3
    assert all(x == "day factor 1 -> 5 (the day's minutes are on another scale than its level)" for x in hit["note"])
    assert list(hit["icici_scale_measured"]) == [5.0] * 3
    rest = d.iloc[3:]
    assert (rest["icici_scale"] == 1.0).all() and (rest["icici_volume_scale"] == 1.0).all()
    assert (rest["check"] == "OK").all() and not d["check"].str.contains("SCALE_STEP").any()
    # with the rule switched off the level stays 1.0 and the three days are flagged
    orig = idl.day_scale_fixes
    idl.day_scale_fixes = lambda *a: {}
    try:
        off = idl.derive(rows, dcs, bhav, factors, "S1")
    finally:
        idl.day_scale_fixes = orig
    assert (off.iloc[:3]["icici_scale"] == 1.0).all()
    assert all("HIGHLOW_DIFF" in x for x in off.iloc[:3]["check"])


def test_allcargo_level_2_one_day_raw_factors_4_and_2():
    rows, dcs, bhav = make_derive_inputs(
        20, lambda i: 1.0 if i == 5 else 2.0, lambda i: 1.0 if i == 5 else 2.0,
        lambda i: 1.0 if i == 5 else 2.0, lambda i: 1.0 if i == 5 else 2.0)
    factors = factor_table([(DAYS[0], DAYS[9], 4.0), (DAYS[10], DAYS[19], 2.0)], "S1")
    d = idl.derive(rows, dcs, bhav, factors, "S1")
    assert list(d["icici_scale"].iloc[:5]) == [2.0] * 5
    row = d.iloc[5]
    assert row["icici_scale"] == 1.0 and row["icici_volume_scale"] == 1.0 and row["check"] == "OK"
    assert row["icici_scale_measured"] == 1.0
    assert row["note"] == "day factor 2 -> 1 (the day's minutes are on another scale than its level)"
    assert (d.iloc[6:]["icici_scale"] == 2.0).all() and (d.iloc[6:]["check"] == "OK").all()


def test_derive_example_is_unchanged_when_rule_is_off(monkeypatch):
    from tests.test_icici_download import example
    for kwargs in ({}, {"short": 3, "bad_vol": 18}):
        on = example(**kwargs)
        real = idl.day_scale_fixes
        monkeypatch.setattr(idl, "day_scale_fixes", lambda *a: {})
        off = example(**kwargs)
        monkeypatch.setattr(idl, "day_scale_fixes", real)
        pd.testing.assert_frame_equal(on, off, check_exact=True)
        assert not on["note"].str.contains("day factor").any()


# ---- fix-day-factor on a stored world ----

def edit_day_bars(folder, sym, day_index, price_k, half_volume=False):
    path = os.path.join(st.stock_dir(folder, sid(folder, sym)), f"{DAYS[0].year}.parquet")
    y = pq.read_table(path).to_pandas()
    at = y["ts"].dt.date == DAYS[day_index]
    assert at.sum() > 0
    for c in ("open", "high", "low", "close"):
        y.loc[at, c] = y.loc[at, c].astype(float) * price_k
    v = y.loc[at, "volume"].astype("int64")
    y.loc[at, "volume"] = (v // 2) if half_volume else (v * 2)
    y["volume"] = y["volume"].astype("int64")
    ms.write_minutes(y, path)


def write_pre_rule_frames(folder, syms):
    """Rewrite the stored days.parquet of syms as derive would without the #300 rule (old stored state)."""
    from backfill.equity import icici_plan as ip
    orig = idl.day_scale_fixes
    idl.day_scale_fixes = lambda d, factors, sid_: {}
    try:
        inp = mp.Inputs(folder, bhav=False)
        plan, pdays = ip.read_plan(folder)
        db = idl.Progress(folder, write=False)
        rows = {r["security_id"]: r for r in plan.to_dict("records")}
        need = {s: sorted(g["date"]) for s, g in pdays.groupby("security_id")}
        runner = idl.Runner(folder, inp, None, ip.SPEED, ip.MAX_CALLS, None, "test", lambda: NOW, q, db=db)
        runner.cache = md.bhav_cache(folder, inp, q, write=False, out=ip.cache_out(folder))
        for sym in syms:
            s = sid(folder, sym)
            state = db.stock(s)
            r = rows.get(s) or {"icici_code": state.get("code") or "", "match_kind": state.get("match_kind") or ""}
            item = {"security_id": s, "icici_code": r["icici_code"], "match_kind": r["match_kind"]}
            out = runner.days_frame(item, need.get(s, []))
            ms.write_days(out.reset_index(drop=True), os.path.join(st.stock_dir(folder, s), st.DAYS_FILE))
        db.close()
    finally:
        idl.day_scale_fixes = orig


def make_hit_store(downloaded, tmp_path, two=False):
    f = str(tmp_path / ("hits2" if two else "hits1"))
    shutil.copytree(downloaded, f)
    edit_day_bars(f, "DEADA", 10, 2.0, half_volume=True)
    syms = ["DEADA"]
    if two:
        fac_path = os.path.join(adj.out_dir(f), "factors.parquet")
        old_stat = os.stat(fac_path)
        fac = adj.load_factors(f)["factors"].copy()
        sd = sid(f, "DEADB")
        assert (fac["security_id"] == sd).any()
        fac.loc[fac["security_id"] == sd, "factor"] = 2.0
        sm.write_parquet(fac, fac_path)
        os.utime(fac_path, (old_stat.st_atime, old_stat.st_mtime))   # keep the input order check_inputs needs
        adj._CACHE.clear()
        edit_day_bars(f, "DEADB", 5, 0.5)
        syms.append("DEADB")
    write_pre_rule_frames(f, syms)
    idl.rebuild_checks(f)
    return f


def test_fix_day_factor_dry_run_apply_and_backup(downloaded, tmp_path):
    f = make_hit_store(downloaded, tmp_path)
    deada = sid(f, "DEADA")
    day = DAYS[10]
    before_all = all_hashes(f)
    before_data = sub_hashes(f, os.path.join("equity_1min_icici", "data"))
    before_check = sub_hashes(f, os.path.join("equity_1min_icici", "check"))
    old = ms.read_days(st.stock_dir(f, deada))
    lines = []
    res = idl.fix_day_factor(f, now=NOW, log=lines.append)
    assert res["days"] == 1 and res["stocks"] == 1 and not res["applied"] and res["backup"] == ""
    assert all_hashes(f) == before_all                         # the dry run writes nothing
    text = "\n".join(lines)
    assert deada in text and str(day) in text and "factor 2 -> 1" in text and "bhav" in text
    assert "check " in text and "-> OK" in text

    lines = []
    res = idl.fix_day_factor(f, apply=True, expect=1, now=NOW, log=lines.append)
    assert res["applied"] and res["days"] == 1 and res["stocks"] == 1
    backup = res["backup"]
    assert os.path.isdir(backup) and os.path.basename(backup).startswith("dayfactor_")
    assert backup in "\n".join(lines)                          # the backup folder is printed
    # the backup holds the old files, the check folder included
    assert sub_hashes(backup, "check") == before_check
    for rel, h in before_data.items():
        if rel.startswith(deada + os.sep) and rel.endswith(st.DAYS_FILE):
            assert hashlib.sha256(open(os.path.join(backup, "data", rel), "rb").read()).hexdigest() == h
    # year files and icici_day.parquet were never written
    after_data = sub_hashes(f, os.path.join("equity_1min_icici", "data"))
    for rel in before_data:
        if not rel.endswith(st.DAYS_FILE):
            assert after_data[rel] == before_data[rel], rel
    new = ms.read_days(st.stock_dir(f, deada))
    assert len(new) == len(old) and list(new.columns) == list(old.columns)
    hit_pos = list(old.index[old["date"] == day])
    assert len(hit_pos) == 1
    i = hit_pos[0]
    for c in old.columns:
        if c in idl.DAY_FACTOR_COLS:
            for j in old.index:
                if j != i:
                    assert (pd.isna(old.at[j, c]) and pd.isna(new.at[j, c])) or old.at[j, c] == new.at[j, c], c
        else:
            for j in old.index:
                a, b = old.at[j, c], new.at[j, c]
                assert (pd.isna(a) and pd.isna(b)) or a == b, c
    row = new.loc[i]
    assert row["icici_scale"] == 1.0 and row["icici_volume_scale"] == 1.0 and row["check"] == "OK"
    assert row["note"] == "day factor 2 -> 1 (the day's minutes are on another scale than its level)"
    # check/ was rebuilt: the day is no longer a problem day
    rows = pd.read_csv(os.path.join(st.check_dir(f), "icici_check.csv"))
    assert not ((rows["symbol"] == "DEADA") & (rows["date"].astype(str) == str(day))).any()
    assert sub_hashes(f, os.path.join("equity_1min_icici", "check")) != before_check
    # another stock's days.parquet is untouched
    for other in sorted(os.listdir(st.data_dir(f))):
        if other != deada:
            for rel, h in before_data.items():
                if rel.startswith(other + os.sep) and rel.endswith(st.DAYS_FILE):
                    assert after_data[rel] == h
    # a second run finds 0 days, writes nothing and makes no backup
    after = all_hashes(f)
    lines = []
    res2 = idl.fix_day_factor(f, apply=True, expect=0, now=NOW, log=lines.append)
    assert res2["days"] == 0 and res2["stocks"] == 0 and not res2["applied"] and res2["backup"] == ""
    assert all_hashes(f) == after
    assert len([n for n in os.listdir(st.archive_dir(f)) if n.startswith("dayfactor_")]) == 1
    assert "0 day(s)" in "\n".join(lines)


def test_fix_day_factor_and_rederive_agree(downloaded, tmp_path):
    f = make_hit_store(downloaded, tmp_path)
    deada = sid(f, "DEADA")
    res = idl.fix_day_factor(f, apply=True, expect=1, now=NOW, log=q)
    assert res["days"] == 1
    after = idl.rederive(f, log=q)                     # dry run: derive again and compare with the stored frame
    assert [x for x in after["labels"] if x[0] == deada] == []
    assert [x for x in after["other"] if x[0] == deada] == []
    row = ms.read_days(st.stock_dir(f, deada)).set_index("date").loc[DAYS[10]]
    assert row["icici_scale"] == 1.0 and row["icici_volume_scale"] == 1.0 and row["check"] == "OK"
    assert row["note"] == "day factor 2 -> 1 (the day's minutes are on another scale than its level)"


def test_fix_day_factor_error_in_the_middle_restores_everything(downloaded, tmp_path, monkeypatch):
    f = make_hit_store(downloaded, tmp_path, two=True)
    before_data = sub_hashes(f, os.path.join("equity_1min_icici", "data"))
    before_check = sub_hashes(f, os.path.join("equity_1min_icici", "check"))
    real, calls = ms.write_days, []

    def failing(df, path):
        calls.append(path)
        real(df.assign(note="changed"), path)
        if len(calls) == 2:
            raise OSError("disk full")
    monkeypatch.setattr(ms, "write_days", failing)
    with pytest.raises(OSError):
        idl.fix_day_factor(f, apply=True, expect=2, now=NOW, log=q)
    assert len(calls) == 2
    assert sub_hashes(f, os.path.join("equity_1min_icici", "data")) == before_data
    assert sub_hashes(f, os.path.join("equity_1min_icici", "check")) == before_check
    assert any(n.startswith("dayfactor_") for n in os.listdir(st.archive_dir(f)))
    assert not [os.path.join(r, n) for r, _, files in os.walk(f) for n in files if n.endswith(".tmp")]


def test_fix_day_factor_refuses_a_changed_other_column(downloaded, tmp_path, monkeypatch):
    f = make_hit_store(downloaded, tmp_path)
    before_data = sub_hashes(f, os.path.join("equity_1min_icici", "data"))
    before_check = sub_hashes(f, os.path.join("equity_1min_icici", "check"))
    real = idl.day_labels

    def tampered(d, scale, vscale):
        out = real(d, scale, vscale)
        d["minute_close"] = d["minute_close"].astype(float) + 1.0
        return out
    monkeypatch.setattr(idl, "day_labels", tampered)
    with pytest.raises(mp.MinutePlanError):
        idl.fix_day_factor(f, apply=True, expect=1, now=NOW, log=q)
    assert sub_hashes(f, os.path.join("equity_1min_icici", "data")) == before_data
    assert sub_hashes(f, os.path.join("equity_1min_icici", "check")) == before_check
    assert not any(n.startswith("dayfactor_") for n in os.listdir(st.archive_dir(f)))


def test_fix_day_factor_locks_and_cli(downloaded, tmp_path, capsys):
    f = str(tmp_path / "locked")
    shutil.copytree(downloaded, f)
    lock = RunLock(st.lock_path(f)).acquire("test")
    try:
        assert cli.main(["fix-day-factor", "--folder", f]) == 2
        assert cli.main(["fix-day-factor", "--apply", "--expect", "1", "--folder", f]) == 2
    finally:
        lock.release()
    up = RunLock(os.path.join(f, "equity_update.lock")).acquire("test")
    try:
        assert cli.main(["fix-day-factor", "--folder", f]) == 2
        assert cli.main(["fix-day-factor", "--apply", "--expect", "1", "--folder", f]) == 2
    finally:
        up.release()
    capsys.readouterr()
    assert cli.main(["fix-day-factor", "--folder", f]) == 0
    assert "0 day(s)" in capsys.readouterr().out


def test_fix_day_factor_zero_hits_apply_writes_nothing(downloaded, tmp_path):
    f = str(tmp_path / "zero")
    shutil.copytree(downloaded, f)
    before = all_hashes(f)
    before_archive = sorted(os.listdir(st.archive_dir(f)))
    lines = []
    res = idl.fix_day_factor(f, apply=True, expect=0, now=NOW, log=lines.append)
    assert res["days"] == 0 and res["stocks"] == 0 and not res["applied"] and res["backup"] == ""
    assert all_hashes(f) == before
    assert sorted(os.listdir(st.archive_dir(f))) == before_archive
    assert not any(n.startswith("dayfactor_") for n in os.listdir(st.archive_dir(f)))


def test_fix_day_factor_loader_returns_nse_values_after_repair(downloaded, tmp_path):
    f = make_hit_store(downloaded, tmp_path)
    before = st.load_minute_icici("DEADA", DAYS[10], DAYS[10], prices="raw", folder=f)
    b = raw("DEADA", 10)
    assert before["close"].iat[-1] == pytest.approx(b["close"] * 2, rel=0.01)   # the wrong day factor 2 before
    assert idl.fix_day_factor(f, apply=True, expect=1, now=NOW, log=q)["days"] == 1
    got = st.load_minute_icici("DEADA", DAYS[10], DAYS[10], prices="raw", folder=f)
    assert got["high"].max() == pytest.approx(b["high"], rel=0.01)
    assert got["low"].min() == pytest.approx(b["low"], rel=0.01)
    assert got["close"].iat[-1] == pytest.approx(b["close"], rel=0.01)
    assert got["volume"].sum() == pytest.approx(b["volume"], rel=0.02)


def test_derive_does_not_change_a_mixed_day():
    rows, dcs, bhav = make_derive_inputs(1, lambda i: 1.0, lambda i: 2.0, lambda i: 1.0, lambda i: 2.0)
    factors = factor_table([(DAYS[0], DAYS[0], 2.0)], "S1")
    for kind, want in (("MIXED_SERIES", 1.0), ("", 2.0)):
        d = idl.derive(rows.assign(dup_kind=kind, dup_ts=5), dcs, bhav, factors, "S1").iloc[0]
        assert d["icici_scale"] == want, kind


def test_fix_day_factor_keeps_the_note_and_the_other_labels(downloaded, tmp_path):
    f = make_hit_store(downloaded, tmp_path)
    path = os.path.join(st.stock_dir(f, sid(f, "DEADA")), st.DAYS_FILE)
    d = ms.read_days(os.path.dirname(path))
    i = d.index[d["date"] == DAYS[10]][0]
    d.loc[i, "note"], d.loc[i, "check"] = "an older note; volume level 0.5 vs 1/scale 1", "SHORT_DAY|HIGHLOW_DIFF|CLOSE_DIFF|DUPLICATE_MINUTE"
    d.loc[i, "last_bar"], d.loc[i, "session_high"] = "15:20", d.loc[i, "bhav_close"] * 0.995   # the close is above it
    ms.write_days(d, path)
    assert idl.fix_day_factor(f, apply=True, expect=1, now=NOW, log=q)["days"] == 1
    row = ms.read_days(os.path.dirname(path)).loc[i]
    assert row["check"] == "SHORT_DAY|CLOSING_AUCTION|DUPLICATE_MINUTE"
    assert row["note"] == "an older note; day factor 2 -> 1 (the day's minutes are on another scale than its level)"


def test_fix_day_factor_refuses_another_number_of_columns(downloaded, tmp_path, monkeypatch):
    f = make_hit_store(downloaded, tmp_path)
    before = sub_hashes(f, os.path.join("equity_1min_icici", "data"))
    real = idl.day_labels

    def tampered(d, scale, vscale):
        out = real(d, scale, vscale)
        d["new_column"] = 1
        return out
    monkeypatch.setattr(idl, "day_labels", tampered)
    with pytest.raises(mp.MinutePlanError):
        idl.fix_day_factor(f, apply=True, expect=1, now=NOW, log=q)
    assert sub_hashes(f, os.path.join("equity_1min_icici", "data")) == before


def test_fix_day_factor_needs_the_count_of_the_dry_run(downloaded, tmp_path, capsys):
    f = make_hit_store(downloaded, tmp_path)
    before = all_hashes(f)
    for n in (0, 2, 31):
        with pytest.raises(idl.CountMismatch):
            idl.fix_day_factor(f, apply=True, expect=n, now=NOW, log=q)
    with pytest.raises(idl.CountMismatch):
        idl.fix_day_factor(f, apply=True, now=NOW, log=q)
    assert cli.main(["fix-day-factor", "--apply", "--expect", "2", "--folder", f]) == 1
    assert "found 1 day(s), --expect says 2; nothing written" in capsys.readouterr().err
    with pytest.raises(SystemExit) as e:
        cli.main(["fix-day-factor", "--apply", "--folder", f])
    assert e.value.code == 2
    assert all_hashes(f) == before                             # nothing written, no backup, the lock is free again
    assert cli.main(["fix-day-factor", "--apply", "--expect", "1", "--folder", f]) == 0
    assert len([n for n in os.listdir(st.archive_dir(f)) if n.startswith("dayfactor_")]) == 1
