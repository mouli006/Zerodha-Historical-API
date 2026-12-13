"""Minute holes of the data audit (#252): backfill/equity/audit_minutes.py on small synthetic stores (no network, no
.env). Kite / ICICI days.parquet and year files are written into tmp_path in the store layout; the day table is
hand-made (minute_combined is tested in test_minute_combined.py)."""
import json
import os
from datetime import date, timedelta

import numpy as np
import pandas as pd
import pytest

from backfill.equity import audit
from backfill.equity import audit_minutes as am
from backfill.equity import icici_store as st
from backfill.equity import minute_plan as mp
from backfill.equity import minute_store as ms
from test_audit import WEEK, World, kite_table

IST = mp.IST
FULL = list(range(9 * 60 + 15, 15 * 60 + 30))          # 09:15 .. 15:29, 375 minutes
TO_1514 = list(range(9 * 60 + 15, 15 * 60 + 15))        # 09:15 .. 15:14, 360 minutes


def m(h, mi):
    return h * 60 + mi


def span(a, b):
    """Minutes a .. b - 1."""
    return list(range(a, b))


def weekdays_before(day, n):
    out, d = [], day - timedelta(days=1)
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d)
        d -= timedelta(days=1)
    return sorted(out)


def bars_of(day, minutes, zero=()):
    ts = [pd.Timestamp(day.year, day.month, day.day, x // 60, x % 60, tz=IST) for x in minutes]
    vol = [0 if x in set(zero) else 100 for x in minutes]
    return pd.DataFrame({"ts": ts, "open": 10.0, "high": 10.0, "low": 10.0, "close": 10.0, "volume": vol})


def write_store(folder, sid, days, source="kite"):
    """days = {date: (minutes, zero-volume minutes)}: the year files and days.parquet of one stock in one store."""
    path = (ms.stock_dir if source == "kite" else st.stock_dir)(folder, sid)
    os.makedirs(path, exist_ok=True)
    parts, rows = {}, []
    for d, (mins, zero) in sorted(days.items()):
        b = bars_of(d, mins, zero)
        parts.setdefault(d.year, []).append(b)
        hmx = [f"{x // 60:02d}:{x % 60:02d}" for x in sorted(mins)]
        out = sum(1 for x in mins if x < m(9, 15) or x > m(15, 29))
        r = {"date": d, "minute_rows": len(mins), "minute_volume": float(b["volume"].sum()),
             "first_bar": hmx[0] if hmx else "", "last_bar": hmx[-1] if hmx else "", "check": "OK"}
        if source == "icici":
            r["bars_outside"] = out
        rows.append(r)
    for y, ps in parts.items():
        pd.concat(ps, ignore_index=True).to_parquet(os.path.join(path, f"{y}.parquet"), index=False)
    pd.DataFrame(rows).to_parquet(os.path.join(path, ms.DAYS_FILE), index=False)


def table(dates, source="KITE"):
    src = source if isinstance(source, dict) else {}
    return pd.DataFrame({"date": list(dates), "traded": True,
                         "source": [src.get(d, "KITE") if src else source for d in dates],
                         "reason": "KITE", "kite_label": "OK", "day_flags": "", "frozen": False})


CAL = pd.DataFrame({"date": [date(2021, 2, 24), date(2026, 11, 8)], "kind": ["OUTAGE", "MUHURAT"],
                    "start": ["09:15", "14:20"], "end": ["17:00", "15:30"]})


def run_one(tmp_path, days, day, minutes, zero=(), source="kite", sid="S1", cal=CAL, normal=FULL, extra=None,
            trades=None):
    """A stock with `days` earlier normal days (minutes `normal`) and one test day; returns the HoleCheck."""
    folder = str(tmp_path)
    hist = weekdays_before(day, days)
    store = {d: (normal, ()) for d in hist}
    store.update(extra or {})
    store[day] = (minutes, zero)
    write_store(folder, sid, store, source)
    hc = am.HoleCheck(folder, cal, {sid: "ONE"}, trades=trades)
    hc.stock(sid, table(sorted(store), "KITE" if source == "kite" else "ICICI"))
    hc.finish()
    assert hc.errors == 0, hc.notes
    return hc


NO_TRADES = pd.DataFrame(columns=["security_id", "date", "trades"])
DAY = date(2026, 11, 20)        # Fri, old era: a non-F&O stock (its days end 15:29) keeps 09:15-15:29


def test_full_day_of_a_liquid_stock_no_flag(tmp_path):                                              # 1
    hc = run_one(tmp_path, 20, DAY, FULL)
    assert hc.frame().empty and hc.days["checked"] == 1 and hc.days["suspect"] == 0
    assert hc.stocks["checked"] == 1


def test_lost_hour_is_inside_gap_10_to_11(tmp_path):                                                # 2
    mins = [x for x in FULL if not m(10, 0) <= x < m(11, 0)]
    r = run_one(tmp_path, 20, DAY, mins).frame().iloc[0]
    assert r["label"] == am.INSIDE_GAP
    assert (r["longest_gap_from"], r["longest_gap_to"], r["longest_gap_min"]) == ("10:00", "11:00", 60)
    assert r["bars"] == 315 and r["expected_bars"] == 375 and r["normal_bars"] == 375


def test_late_start(tmp_path):                                                                      # 3
    r = run_one(tmp_path, 20, DAY, span(m(9, 40), m(15, 30))).frame().iloc[0]
    assert r["label"] == am.LATE_START and r["first_bar"] == "09:40" and r["longest_gap_min"] == 25


def test_early_end(tmp_path):                                                                       # 4
    r = run_one(tmp_path, 20, DAY, span(m(9, 15), m(15, 0))).frame().iloc[0]
    assert r["label"] == am.EARLY_END and r["last_bar"] == "14:59" and r["longest_gap_to"] == "15:30"


def test_short_day_spread_out(tmp_path):                                                            # 5
    mins = [x for i, x in enumerate(FULL) if i % 10 != 5]           # 37 single minutes missing, no run >= 15
    r = run_one(tmp_path, 20, DAY, mins).frame().iloc[0]
    assert r["label"] == am.SHORT_DAY and r["longest_gap_min"] == 1 and r["bars"] == 338


def test_zero_volume_filled_quiet_minutes_no_inside_gap(tmp_path):                                  # 6
    zero = span(m(10, 0), m(11, 0))
    hc = run_one(tmp_path, 20, DAY, FULL, zero=zero)
    assert hc.frame().empty and hc.days["suspect"] == 0
    p = np.array(FULL)
    traded = p[~np.isin(p, zero)]
    assert am.runs(traded, m(9, 15), m(15, 29))[3] == (m(10, 0), m(11, 0), 60)   # the traded gap is evidence only


def test_thin_stock_not_checked(tmp_path):                                                          # 7
    thin = FULL[::2]                                                # 188 bars a day
    hc = run_one(tmp_path, 25, DAY, thin[:50], normal=thin)
    assert hc.frame().empty and hc.days["checked"] == 0 and hc.stocks["not_full"] == 1


def test_fewer_than_20_previous_days_not_checked(tmp_path):                                         # 8
    hc = run_one(tmp_path, 15, DAY, span(m(9, 15), m(10, 0)))
    assert hc.frame().empty and hc.days["checked"] == 0 and hc.stocks["fewer_days"] == 1


def test_old_era_fo_stock_360_bars_then_early_end_from_7_dec(tmp_path):                             # 9
    folder = str(tmp_path)
    old = weekdays_before(date(2026, 12, 5), 25)                    # to Fri 4 Dec, the old era
    store = {d: (TO_1514, ()) for d in old}
    store[date(2026, 12, 7)] = (TO_1514, ())                         # new era: should run to 15:29
    write_store(folder, "S1", store)
    hc = am.HoleCheck(folder, CAL, trades=NO_TRADES)
    hc.stock("S1", table(sorted(store)))
    df = hc.frame()
    assert list(df["date"]) == [date(2026, 12, 7)] and list(df["label"]) == [am.EARLY_END]
    assert df.iloc[0]["expected_to"] == "15:29" and df.iloc[0]["longest_gap_min"] == 15
    assert hc.days["checked"] == 6                                   # the 5 old-era days after 20 + 7 Dec


def test_era_start_3_aug_with_360_bars_no_short_day(tmp_path):                                      # 10
    folder = str(tmp_path)
    before = weekdays_before(date(2026, 8, 3), 20)
    store = {d: (FULL, ()) for d in before}
    for d in [date(2026, 8, 3) + timedelta(days=i) for i in range(12)]:
        if d.weekday() < 5:
            store[d] = (TO_1514, ())
    write_store(folder, "S1", store)
    hc = am.HoleCheck(folder, CAL, trades=NO_TRADES)
    hc.stock("S1", table(sorted(store)))
    assert hc.frame().empty and hc.days["checked"] >= 8 and hc.days["suspect"] == 0


@pytest.mark.parametrize("fo,minutes", [(True, span(m(14, 20), m(15, 15))), (False, span(m(14, 20), m(15, 30)))])
def test_muhurat_8_nov_from_14_20_no_flag(tmp_path, fo, minutes):                                  # 11
    normal = TO_1514 if fo else FULL
    hc = run_one(tmp_path, 20, date(2026, 11, 8), minutes, normal=normal)
    assert hc.frame().empty and hc.days["checked"] == 1


def test_outage_2021_02_24_judged_by_its_calendar_window(tmp_path):                                 # 12
    day = date(2021, 2, 24)
    hc = run_one(tmp_path / "a", 20, day, span(m(9, 15), m(17, 0)))
    assert hc.frame().empty and hc.days["checked"] == 1
    halt = span(m(9, 15), m(11, 40)) + span(m(15, 45), m(17, 0))
    r = run_one(tmp_path / "b", 20, day, halt).frame().iloc[0]
    assert r["label"] == am.INSIDE_GAP and (r["longest_gap_from"], r["longest_gap_to"]) == ("11:40", "15:45")
    assert r["session_kind"] == "OUTAGE" and r["expected_to"] == "16:59" and "calendar OUTAGE" in r["evidence"]


def test_icici_pre_open_and_after_close_bars_ignored(tmp_path):                                     # 13
    extra = [m(9, 7), m(15, 30), m(15, 31), m(15, 32)]
    normal = sorted(FULL + extra)
    hc = run_one(tmp_path / "a", 20, DAY, normal, source="icici", normal=normal)
    assert hc.frame().empty and hc.days["suspect"] == 0 and hc.checked_src["ICICI"] == 1
    late = sorted(span(m(10, 0), m(15, 30)) + extra)
    r = run_one(tmp_path / "b", 20, DAY, late, source="icici", normal=normal).frame().iloc[0]
    assert r["label"] == am.LATE_START and r["first_bar"] == "10:00" and r["bars"] == 330
    assert (r["longest_gap_from"], r["longest_gap_min"]) == ("09:15", 45)


def test_all_zero_volume_day(tmp_path):                                                             # 14
    r = run_one(tmp_path, 20, DAY, FULL, zero=FULL).frame().iloc[0]
    assert r["label"] == am.ALL_ZERO and r["traded_bars"] == 0 and r["longest_traded_gap_min"] == 375


def test_expected_window_table():                                                                   # 15
    cal = am.calendar_windows(CAL)
    assert am.expected_window(DAY) == (m(9, 15), m(15, 29), 375, "")
    assert am.expected_window(DAY, None, True) == (m(9, 15), m(15, 14), 360, "")
    assert am.expected_window(date(2026, 12, 7), None, True) == (m(9, 15), m(15, 29), 375, "")
    assert am.expected_window(date(2026, 7, 31), None, True)[2] == 375
    assert am.expected_window(date(2026, 11, 8), cal[date(2026, 11, 8)], True) == (m(14, 20), m(15, 14), 55, "MUHURAT")
    assert am.expected_window(date(2026, 11, 8), cal[date(2026, 11, 8)], False)[2] == 70
    assert am.expected_window(date(2021, 2, 24), cal[date(2021, 2, 24)])[2] == 465
    assert am.expected_window(DAY, ("MUHURAT", None, None)) is None
    assert am.runs([], 10, 19) == (10, 10, 0, (10, 20, 10))


def test_calendar_without_times_not_checked(tmp_path):                                              # 16
    cal = pd.DataFrame({"date": [DAY], "kind": ["MUHURAT"]})      # the audit test World's frame: no start / end
    hc = run_one(tmp_path, 20, DAY, span(m(9, 15), m(10, 0)), cal=cal)
    assert hc.frame().empty and hc.days["no_times"] == 1 and hc.days["checked"] == 0


# ---- in the audit run ----

def hole_world(root, monkeypatch, hole):
    """The #249 World plus S1: 25 full Kite days to Fri 13 Nov, then the week; 18 Nov loses 10:00-10:59 when hole."""
    days = weekdays_before(WEEK[0], 25) + WEEK
    w = World(root, monkeypatch, {"S9": kite_table(WEEK), "S1": table(days)}, manual=[])
    store = {d: (FULL, ()) for d in days}
    if hole:
        store[WEEK[2]] = ([x for x in FULL if not m(10, 0) <= x < m(11, 0)], ())
    write_store(w.folder, "S1", store)
    return w


def test_flag_only_same_gaps_verdict_and_exit_code(tmp_path, monkeypatch):                         # 17
    codes, infos, gaps = [], [], []
    for hole in (False, True):
        w = hole_world(tmp_path / str(hole), monkeypatch, hole)
        codes.append(w.run(stores=["equity"]))
        infos.append(json.load(open(os.path.join(w.out(), "run_info.json"), encoding="utf-8")))
        gaps.append(w.gaps().to_dict("records"))
        holes = pd.read_csv(os.path.join(w.out(), "minute_holes.csv"), dtype=str)
        assert list(holes.columns) == am.HOLE_COLUMNS
        if hole:
            assert list(holes["label"]) == [am.INSIDE_GAP] and list(holes["date"]) == ["2026-11-18"]
            assert "minute holes (#252, D297, flag only" in w.report() and "INSIDE_GAP" in w.report()
    assert codes[0] == codes[1]
    assert infos[0]["verdict"] == infos[1]["verdict"] and gaps[0] == gaps[1]
    assert infos[0]["minute_holes"]["stock_hole_days"] == 0 and infos[1]["minute_holes"]["stock_hole_days"] == 1
    assert infos[1]["minute_holes"]["days"]["checked"] == 10


def test_same_result_with_the_check_off(tmp_path, monkeypatch):                                    # 18
    w = hole_world(tmp_path / "on", monkeypatch, True)
    on = w.run(stores=["equity"])
    g_on = w.gaps().to_dict("records")
    w2 = hole_world(tmp_path / "off", monkeypatch, True)
    monkeypatch.setattr(audit, "hole_check", lambda *a, **k: None)
    off = w2.run(stores=["equity"])
    info = json.load(open(os.path.join(w2.out(), "run_info.json"), encoding="utf-8"))
    assert on == off and g_on == w2.gaps().to_dict("records") and info["minute_holes"] is None
    assert not os.path.isfile(os.path.join(w2.out(), "minute_holes.csv"))


def test_error_inside_the_check_is_a_note(tmp_path, monkeypatch):                                  # 19
    w = hole_world(tmp_path, monkeypatch, True)
    with open(os.path.join(ms.stock_dir(w.folder, "S1"), ms.DAYS_FILE), "wb") as f:
        f.write(b"not a parquet file")
    code = w.run(stores=["equity"])
    assert "S1: minute-hole check failed" in w.report()
    info = json.load(open(os.path.join(w.out(), "run_info.json"), encoding="utf-8"))
    assert info["minute_holes"]["errors"] == 1 and info["exit_code"] == code


def test_check_that_cannot_be_built_is_a_log_line(tmp_path, monkeypatch):                          # 20
    w = hole_world(tmp_path, monkeypatch, True)
    logs = []

    def boom(*a, **k):
        raise RuntimeError("broken")

    monkeypatch.setattr(am, "HoleCheck", boom)
    code = w.run(stores=["equity"], log=logs.append)
    assert any("minute holes (#252): not run (RuntimeError: broken)" in x for x in logs)
    assert code in (0, 1)


# ---- D297 (13 Dec): gate usual missing <= 5, count trigger +30, thin days, MARKET_WIDE ----

def test_d297_constants():                                                                          # 21
    assert (am.GATE_USUAL, am.COUNT_T, am.MW_SHARE, am.MW_MIN_STOCKS) == (5, 30, 0.70, 50)


def test_old_era_fo_360_bar_day_is_checked_and_a_40_minute_hole_found(tmp_path):                   # 22
    folder = str(tmp_path)
    days = weekdays_before(date(2026, 12, 3), 22)
    store = {d: (TO_1514, ()) for d in days}
    store[date(2026, 12, 3)] = ([x for x in TO_1514 if not m(11, 0) <= x < m(11, 40)], ())
    write_store(folder, "S1", store)
    hc = am.HoleCheck(folder, CAL, trades=NO_TRADES)
    hc.stock("S1", table(sorted(store)))
    r = hc.frame().iloc[0]
    assert hc.days["checked"] == 3 and r["expected_to"] == "15:14" and r["label"] == am.INSIDE_GAP
    assert (r["longest_gap_from"], r["longest_gap_to"], r["longest_gap_min"]) == ("11:00", "11:40", 40)


def test_40_minute_inner_hole_reaches_step_2(tmp_path):                                             # 23
    mins = [x for x in FULL if not m(11, 0) <= x < m(11, 40)]
    hc = run_one(tmp_path, 20, DAY, mins)
    r = hc.frame().iloc[0]
    assert hc.days["suspect"] == 1 and r["label"] == am.INSIDE_GAP and r["longest_gap_min"] == 40


def test_short_day_is_never_a_step_1_trigger(tmp_path):                                             # 24
    mins = [x for i, x in enumerate(FULL) if i % 18 != 7]           # 21 single minutes missing: 21 <= 0 + 30
    hc = run_one(tmp_path, 20, DAY, mins)
    assert hc.days["checked"] == 1 and hc.days["suspect"] == 0 and hc.frame().empty


def test_thin_day_skipped_by_bhavcopy_trades(tmp_path):                                              # 25
    lost = [x for x in FULL if not m(10, 0) <= x < m(11, 0)]
    thin = pd.DataFrame({"security_id": ["S1"], "date": [DAY], "trades": [100]})        # 100 < 375 minutes
    hc = run_one(tmp_path / "a", 20, DAY, lost, trades=thin)
    assert hc.frame().empty and hc.days["thin"] == 1 and hc.days["suspect"] == 1
    busy = pd.DataFrame({"security_id": ["S1", "S1"], "date": [DAY, DAY], "trades": [30_000, 20_000]})   # summed
    r = run_one(tmp_path / "b", 20, DAY, lost, trades=busy).frame().iloc[0]
    assert r["label"] == am.INSIDE_GAP and r["bhav_trades"] == 50_000


def test_day_without_a_bhavcopy_row_is_never_skipped(tmp_path):                                    # 26
    lost = [x for x in FULL if not m(10, 0) <= x < m(11, 0)]
    other = pd.DataFrame({"security_id": ["S1"], "date": [DAY - timedelta(days=1)], "trades": [5]})
    hc = run_one(tmp_path, 20, DAY, lost, trades=other)
    r = hc.frame().iloc[0]
    assert r["label"] == am.INSIDE_GAP and r["bhav_trades"] == "" and hc.days["no_bhav"] == 1 and hc.days["thin"] == 0


def mw_world(tmp_path, monkeypatch, stocks, late):
    """`stocks` full stocks; the first `late` of them start at 09:40 on DAY. Floor lowered to 10 for the test."""
    monkeypatch.setattr(am, "MW_MIN_STOCKS", 10)
    folder = str(tmp_path)
    hist = weekdays_before(DAY, 20)
    hc = am.HoleCheck(folder, CAL, trades=NO_TRADES)
    for i in range(stocks):
        sid = f"S{i + 1}"
        store = {d: (FULL, ()) for d in hist}
        store[DAY] = (span(m(9, 40), m(15, 30)) if i < late else FULL, ())
        write_store(folder, sid, store)
        hc.stock(sid, table(sorted(store)))
    hc.finish()
    assert hc.errors == 0, hc.notes
    return hc


def test_market_wide_at_70_percent(tmp_path, monkeypatch):                                          # 27
    hc = mw_world(tmp_path, monkeypatch, 10, 7)
    df = hc.frame()
    assert set(df["label"]) == {am.MARKET_WIDE} and len(df) == 7 and hc.days["market_wide"] == 7
    assert hc.stock_holes() == [] and hc.days["read"] == 0                  # no step 2 for a market-wide date
    assert hc.mw_lines() == [(str(DAY), 0.7, 10, "09:40", "15:29")]
    assert "MARKET_WIDE 2026-11-20: 70% of 10 checked stocks" in "\n".join(hc.report_lines())


def test_69_percent_is_not_market_wide(tmp_path, monkeypatch):                                      # 28
    hc = mw_world(tmp_path, monkeypatch, 13, 9)
    df = hc.frame()
    assert len(df) == 9 and set(df["label"]) == {am.LATE_START} and hc.mw == {}


def test_market_wide_needs_the_floor_of_checked_stocks(tmp_path, monkeypatch):                     # 29
    hc = mw_world(tmp_path, monkeypatch, 9, 7)                                  # 78 % but only 9 < 10 checked
    df = hc.frame()
    assert len(df) == 7 and set(df["label"]) == {am.LATE_START} and hc.mw == {}
