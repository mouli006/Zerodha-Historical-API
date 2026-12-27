"""#67 + #73: special sessions with breaks, evening hours and days without times. Every list is made in tmp_path or
monkeypatched; no test reads the real data folder or .env; no network."""
import os
import sqlite3
from datetime import date, datetime, time, timedelta

import numpy as np
import pandas as pd
import pytest
import requests

import config
from backfill import fno, fno_derive, fno_expiry, fno_import
from backfill.equity import audit
from backfill.equity import audit_minutes as am
from backfill.equity import dhan_store as ds
from backfill.equity import dhan_update as du
from backfill.equity import minute_combined as mc
from backfill.equity import minute_plan as mp
from backfill.equity import minute_store as ms
from backfill.equity import special_sessions as ss
from backfill.job import job_begin
from backfill.locks import RunLock
from tests.test_audit_minutes import CAL, FULL, NO_TRADES, m, run_one, span, table, weekdays_before, write_store
from tests.test_dhan_equity import (D1, D2, NOW as DHAN_NOW, FakeDhan, bhav_of, build_world, candles, info,  # noqa: F401
                                    scrip_get)
from tests.test_fno import (ACCESS, RUN_DATE, FakeKite, fake_kite, make_dump, run, set_now)  # noqa: F401
from tests.test_icici_plan import DAYS, sid
from tests.test_price_guard_282 import base, day_map, fresh, kite_day, mk_bars, write_kite  # noqa: F401


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    def refuse(*a, **k):
        raise AssertionError("a test tried to reach the network")
    monkeypatch.setattr(requests.Session, "request", refuse)
    monkeypatch.setattr(config, "load_env", lambda: {})


HEADER10 = ",".join(ss.COLUMNS + ss.BREAK_COLUMNS)


def srow(day, kind="MUHURAT", start="", end="", in_bhav="no", evidence="test", note="", bs="", be=""):
    return f"{day},{ss.WEEKDAYS[day.weekday()]},{kind},{start},{end},{in_bhav},{evidence},{note},{bs},{be}"


def write_list(path, rows, header=HEADER10):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="") as f:
        f.write(header + "\n" + "\n".join(rows) + "\n")
    return path


def set_repo(monkeypatch, tmp_path, rows, header=HEADER10):
    path = write_list(str(tmp_path / "fno_special_sessions.csv"), rows, header)
    monkeypatch.setattr(ss, "REPO_COPY", path)
    monkeypatch.setattr(config, "equity_data_dir", lambda env=None: str(tmp_path / "no_equity_data"))
    return path


def set_folder_list(folder, rows, header=HEADER10):
    return write_list(ss.data_copy(folder), rows, header)


# (1) the repo list ---------------------------------------------------------------------------------

def test_repo_list_has_22_rows_three_breaks_and_the_2027_row(tmp_path):
    df = ss.load_special_sessions(str(tmp_path))
    assert len(df) == 22 and list(df.columns) == ss.COLUMNS
    assert list(df["date"]) == sorted(df["date"])
    assert ss.load_breaks(str(tmp_path)) == {
        date(2021, 2, 24): (m(11, 44), m(15, 45)),
        date(2024, 3, 2): (m(10, 0), m(11, 30)),
        date(2024, 5, 18): (m(10, 0), m(11, 30)),
    }
    row = df.loc[df["date"] == date(2027, 10, 29)].iloc[0]
    assert (row["weekday"], row["kind"], row["start"], row["end"], row["in_bhavcopy"]) == \
        ("Fri", "MUHURAT", "", "", "no")
    assert row["evidence"] == "NSE circulars NSE/FAOP/78112 and NSE/CMTR/78111 (22 Dec 2026)"
    assert row["note"] == "times to be announced by NSE; enter them before the session"
    # the old 8 columns of the older rows are unchanged (spot checks across the file)
    by = df.set_index("date")
    assert (by.loc[date(2021, 2, 24), "start"], by.loc[date(2021, 2, 24), "end"]) == ("09:15", "17:00")
    assert by.loc[date(2016, 10, 30), "end"] == "19:30" and by.loc[date(2017, 10, 19), "end"] == "19:30"
    assert by.loc[date(2024, 3, 2), "note"].endswith("the session had a break (two blocks)")
    assert by.loc[date(2026, 11, 8), ["start", "end"]].tolist() == ["14:20", "15:30"]
    assert len(df.loc[df["in_bhavcopy"] == "yes"]) == 9


# (2) a list without the break columns --------------------------------------------------------------

def test_list_without_break_columns_loads_as_today(tmp_path):
    old_row = f"{date(2026, 11, 8)},{ss.WEEKDAYS[date(2026, 11, 8).weekday()]},MUHURAT,14:20,15:30,no,test,"
    path = write_list(ss.data_copy(str(tmp_path)), [old_row], header=",".join(ss.COLUMNS))
    assert path == ss.data_copy(str(tmp_path))
    df = ss.load_special_sessions(str(tmp_path))
    assert len(df) == 1 and list(df.columns) == ss.COLUMNS
    assert ss.load_breaks(str(tmp_path)) == {}


# (3) bad breaks ------------------------------------------------------------------------------------

@pytest.mark.parametrize("row, message", [
    (srow(date(2024, 5, 18), "SPECIAL_SATURDAY", "09:15", "12:30", bs="6pm", be="11:30"), "bad break_start '6pm'"),
    (srow(date(2024, 5, 18), "SPECIAL_SATURDAY", "09:15", "12:30", bs="10:00", be="24:00"), "bad break_end '24:00'"),
    (srow(date(2024, 5, 18), "SPECIAL_SATURDAY", "09:15", "12:30", bs="10:00"), "only one of the two given"),
    (srow(date(2024, 5, 18), "SPECIAL_SATURDAY", "", "12:30", bs="10:00", be="11:30"),
     "given without start / end"),
    (srow(date(2024, 5, 18), "SPECIAL_SATURDAY", "09:15", "12:30", bs="09:15", be="11:30"),
     "start < break_start < break_end < end"),
    (srow(date(2024, 5, 18), "SPECIAL_SATURDAY", "09:15", "12:30", bs="11:30", be="11:30"),
     "start < break_start < break_end < end"),
    (srow(date(2024, 5, 18), "SPECIAL_SATURDAY", "09:15", "12:30", bs="10:00", be="12:30"),
     "start < break_start < break_end < end"),
])
def test_bad_break_is_refused_with_file_and_line(tmp_path, row, message):
    path = write_list(ss.data_copy(str(tmp_path)), [row])
    with pytest.raises(ss.SpecialSessionsError) as e:
        ss.load_special_sessions(str(tmp_path))
    assert message in str(e.value) and path in str(e.value) and "line 2" in str(e.value)


# (4) session_times ---------------------------------------------------------------------------------

def test_session_times_ordinary_with_times_and_blank(tmp_path):
    write_list(ss.data_copy(str(tmp_path)), [
        srow(date(2026, 11, 8), start="14:20", end="15:30"),
        srow(date(2027, 10, 29), start="", end=""),
        srow(date(2024, 5, 18), "SPECIAL_SATURDAY", "09:15", "12:30", bs="10:00", be="11:30"),
    ])
    assert ss.session_times(date(2026, 11, 7), str(tmp_path)) is None
    assert ss.session_times(date(2026, 11, 8), str(tmp_path)) == ("MUHURAT", time(14, 20), time(15, 30))
    assert ss.session_times("2027-10-29", str(tmp_path)) == ("MUHURAT", None, None)
    assert ss.session_times(date(2024, 5, 18), str(tmp_path)) == ("SPECIAL_SATURDAY", time(9, 15), time(12, 30))


# (5) the combined loader and its breaks ------------------------------------------------------------

def break_fresh(f):
    """The #282 test world with a special day (09:15-12:30, break 10:00-11:30) on DAYS[1]."""
    d = DAYS[1]
    write_list(ss.data_copy(f), [srow(d, "OUTAGE", "09:15", "12:30", bs="10:00", be="11:30")])
    s = sid(f, "DEADA")
    bars = mk_bars(d, ["09:59", "10:00", "11:16", "11:30", "12:29"], 100.0)
    row = kite_day(f, s, d, minute_rows=len(bars), minute_volume=500.0)
    write_kite(f, s, [row], [bars])
    return f, s, d


def test_loader_drops_break_bars_with_guard_and_keeps_them_without(fresh):
    f, s, d = break_fresh(fresh)
    got = day_map(mc.load_minute_best(s, d, d, folder=f))
    assert got[d] == ["09:59", "11:30", "12:29"]
    old = day_map(mc.load_minute_best(s, d, d, folder=f, guard=False))
    assert old[d] == ["09:59", "10:00", "11:16", "11:30", "12:29"]
    assert day_map(mc.load_minute_best(s, d, d, folder=f, regular_hours=False))[d] == \
        ["09:59", "10:00", "11:16", "11:30", "12:29"]

    class OldCtx:
        def __init__(self, folder):
            self.c = mc.Context(folder)

        def of(self, sid_):
            return {"match_kind": "", "plan_days": set(), "special": self.c.special,
                    "special_end": getattr(self.c, "special_end", {}), "frozen": False}

    hand = day_map(mc.load_minute_best(s, d, d, folder=f, context=OldCtx(f)))
    assert hand[d] == ["09:59", "10:00", "11:16", "11:30", "12:29"]
    # an ordinary day is unchanged
    ts = pd.Series([pd.Timestamp(2024, 5, 18, h, mi, tzinfo=mp.IST) for h, mi in
                    [(9, 14), (9, 15), (10, 0), (11, 16), (15, 29), (15, 30)]])
    keep = mc._in_session(ts, set(), {}, {})
    assert ts[keep].dt.strftime("%H:%M").tolist() == ["09:15", "10:00", "11:16", "15:29"]
    assert mc._in_session(ts, {date(2024, 5, 18)}, {}, {date(2024, 5, 18): (m(10, 0), m(11, 30))}).tolist() == \
        [True, True, False, False, True, True]


def test_day_prices_ignore_a_break_bar(fresh):
    f, s, d = break_fresh(fresh)
    bars = mk_bars(d, ["09:15", "09:59", "10:30", "11:30"], 100.0)
    bars[2].update(high=999.0, low=1.0, close=500.0)
    write_kite(f, s, [kite_day(f, s, d, close=101.0, high=101.5, low=99.5, minute_rows=len(bars),
                                  minute_volume=400.0)], [bars])
    ctx = {"special": {d: "OUTAGE"}, "special_end": {}, "special_break": {d: (m(10, 0), m(11, 30))}}
    got = mc._day_prices(f, s, mc.KITE, {d}, ctx)
    assert got.loc[d, "high"] == 100.5 and got.loc[d, "low"] == 99.5 and got.loc[d, "close"] == 100.0


# (7) the audit's minute-hole check with breaks -----------------------------------------------------

CAL_BREAK = pd.DataFrame({"date": [date(2024, 5, 18)], "kind": ["SPECIAL_SATURDAY"],
                          "start": ["09:15"], "end": ["12:30"]})
BRK = {date(2024, 5, 18): (m(10, 0), m(11, 30))}
ALLOWED = span(m(9, 15), m(10, 0)) + span(m(11, 30), m(12, 30))     # 45 + 60 = 105


def run_break(folder, day, minutes, source="kite", sid_="S1", normal=FULL, cal=CAL_BREAK, breaks=BRK,
              trades=NO_TRADES, extra=None):
    folder = str(folder)
    hist = weekdays_before(day, 20)
    store = {d: (normal, ()) for d in hist}
    store.update(extra or {})
    store[day] = (minutes, ())
    write_store(folder, sid_, store, source)
    hc = am.HoleCheck(folder, cal, {sid_: "ONE"}, trades=trades, breaks=breaks)
    hc.stock(sid_, table(sorted(store), "KITE" if source == "kite" else "ICICI"))
    hc.finish()
    assert hc.errors == 0, hc.notes
    return hc


DAY_BREAK = date(2024, 5, 18)


def test_audit_full_break_day_needs_breaks_to_be_clean(tmp_path):
    hc = run_break(tmp_path / "a", DAY_BREAK, ALLOWED)
    assert hc.frame().empty and hc.days["checked"] == 1 and hc.days["suspect"] == 0
    old = run_break(tmp_path / "b", DAY_BREAK, ALLOWED, breaks=None)
    assert len(old.frame()) == 1 and old.frame().iloc[0]["label"] == am.INSIDE_GAP


def test_audit_break_day_missing_second_block_and_break_gap(tmp_path):
    lost30 = [x for x in ALLOWED if not m(11, 30) <= x < m(12, 0)]
    r = run_break(tmp_path / "a", DAY_BREAK, lost30).frame().iloc[0]
    assert r["label"] == am.INSIDE_GAP and r["expected_bars"] == 105
    assert (r["longest_gap_from"], r["longest_gap_to"], r["longest_gap_min"]) == ("11:30", "12:00", 30)
    gap = [x for x in ALLOWED if not (m(9, 50) <= x < m(10, 0) or m(11, 30) <= x < m(11, 40))]
    r = run_break(tmp_path / "b", DAY_BREAK, gap).frame().iloc[0]
    assert r["label"] == am.INSIDE_GAP and r["expected_bars"] == 105
    assert (r["longest_gap_from"], r["longest_gap_to"], r["longest_gap_min"]) == ("09:50", "11:40", 20)
    assert "10:00-11:30" in r["evidence"]


def test_audit_icici_bar_inside_break_is_not_present(tmp_path):
    bars = lost30 if False else [x for x in ALLOWED if not m(11, 30) <= x < m(12, 0)]
    hc = run_break(tmp_path, DAY_BREAK, sorted(bars + [m(11, 16)]), source="icici")
    r = hc.frame().iloc[0]
    assert r["source"] == "ICICI" and r["label"] == am.INSIDE_GAP and r["bars"] == 75
    assert r["longest_gap_min"] == 30


def test_audit_thin_day_uses_the_break_window(tmp_path):
    lost30 = [x for x in ALLOWED if not m(11, 30) <= x < m(12, 0)]
    trades = pd.DataFrame({"security_id": ["S1"], "date": [DAY_BREAK], "trades": [150]})
    r = run_break(tmp_path / "a", DAY_BREAK, lost30, trades=trades).frame().iloc[0]
    assert r["label"] == am.INSIDE_GAP                      # 150 >= 105: not thin
    old = run_break(tmp_path / "b", DAY_BREAK, lost30, trades=trades, breaks=None)
    assert old.frame().empty and old.days["thin"] == 1      # 150 < 195 old window


# (8) 2021-02-24 ------------------------------------------------------------------------------------

def test_outage_2021_02_24_still_flags_a_stock_stopping_at_1143(tmp_path):
    day = date(2021, 2, 24)
    cal = pd.DataFrame({"date": [day], "kind": ["OUTAGE"], "start": ["09:15"], "end": ["17:00"]})
    brk = {day: (m(11, 44), m(15, 45))}
    full = span(m(9, 15), m(11, 44)) + span(m(15, 45), m(17, 0))
    assert run_break(tmp_path / "a", day, full, cal=cal, breaks=brk).frame().empty
    stops = span(m(9, 15), m(11, 44))                      # last bar 11:43
    r = run_break(tmp_path / "b", day, stops, cal=cal, breaks=brk).frame().iloc[0]
    assert r["label"] == am.EARLY_END and r["last_bar"] == "11:43" and r["expected_bars"] == len(full)


# (9) breaks=None equals the old result --------------------------------------------------------------

def test_breaks_none_equals_the_old_result_on_random_days(tmp_path):
    rng = np.random.default_rng(67)
    for i in range(5):
        day = date(2026, 11, 16) + timedelta(days=i)
        missing = set(rng.choice(FULL, size=int(rng.integers(0, 40)), replace=False).tolist())
        minutes = [x for x in FULL if x not in missing]
        a = run_break(tmp_path / f"a{i}", day, minutes, cal=pd.DataFrame(columns=["date", "kind", "start", "end"]),
                      breaks=None)
        b = run_break(tmp_path / f"b{i}", day, minutes, cal=pd.DataFrame(columns=["date", "kind", "start", "end"]),
                      breaks={})
        pd.testing.assert_frame_equal(a.frame(), b.frame())
        pd.testing.assert_frame_equal(a.frame(), run_one(tmp_path / f"c{i}", 20, day, minutes).frame())
    assert am.runs([], 10, 19) == (10, 10, 0, (10, 20, 10))
    assert am.runs([10, 15], 10, 19) == (0, 4, 4, (11, 15, 4))


def test_step1_breaks_none_is_the_old_step1(tmp_path):
    day = date(2026, 11, 20)
    hc1 = run_break(tmp_path / "a", day, span(m(9, 15), m(15, 30)),
                    cal=pd.DataFrame(columns=["date", "kind", "start", "end"]), breaks=None)
    hc2 = run_break(tmp_path / "b", day, span(m(9, 15), m(15, 30)),
                    cal=pd.DataFrame(columns=["date", "kind", "start", "end"]), breaks={})
    assert hc1.frame().equals(hc2.frame())


# (10) F&O day_window and ready_at ------------------------------------------------------------------

EVEN = date(2026, 11, 10)
LATE = date(2027, 10, 29)


def test_fo_day_window_and_ready_at(monkeypatch, tmp_path):
    set_repo(monkeypatch, tmp_path, [
        srow(date(2026, 11, 8), start="14:20", end="15:30"),
        srow(EVEN, start="18:15", end="19:15"),
        srow(LATE, start="23:30", end="23:50"),
    ])
    for day, ready in ((date(2026, 12, 4), time(15, 40)), (date(2026, 12, 7), time(15, 45)),
                       (date(2026, 12, 8), time(15, 45))):
        assert fno.day_window(day) == fno.WINDOW and fno.ready_at(day) == ready
    assert fno.day_window(date(2026, 11, 8)) == (time(9, 0), time(16, 0))
    assert fno.ready_at(date(2026, 11, 8)) == time(15, 45)
    assert fno.day_window(EVEN) == (time(9, 0), time(19, 45))
    assert fno.ready_at(EVEN) == time(19, 30)
    assert fno.day_window(LATE) == (time(9, 0), time(23, 59))
    assert fno.ready_at(LATE) == time(23, 59)              # capped at 23:59


# (11) an evening special day -----------------------------------------------------------------------

def clean_dump(monkeypatch):
    monkeypatch.setattr(FakeKite, "instruments", lambda self, ex: [i for i in make_dump()
                                                                    if i["instrument_token"] not in (15, 99)])
    FakeKite.fail_tokens = set()


def test_evening_special_day_asks_to_1945_and_saves_the_candles(tmp_path, fake_kite, monkeypatch):  # noqa: F811
    set_repo(monkeypatch, tmp_path, [srow(RUN_DATE, start="18:15", end="19:15")])
    rng_day = RUN_DATE
    t0 = datetime(rng_day.year, rng_day.month, rng_day.day, 18, 15, tzinfo=fno.IST)
    evening = [{"date": t0 + timedelta(minutes=k), "open": 100.0, "high": 101.0, "low": 99.0, "close": 100.0 + k,
                "volume": 10, "oi": 5} for k in range(3)]
    monkeypatch.setattr(FakeKite, "candles", {1: evening, 2: evening, 11: evening, 12: evening,
                                              13: evening, 14: evening, 21: evening, 31: evening})
    clean_dump(monkeypatch)
    set_now(monkeypatch, RUN_DATE, (20, 0))
    lines = []
    assert run(tmp_path, log=lines.append) == "finished"
    assert all(start == datetime(2026, 10, 12, 9, 0) and end == datetime(2026, 10, 12, 19, 45)
               for _, start, end, *_ in FakeKite.calls)
    assert FakeKite.calls
    root = tmp_path / "NIFTY_FnO_1min"
    folder = fno.find_day_dir(str(root), str(RUN_DATE))
    assert folder and os.path.isfile(os.path.join(folder, "futures", "NIFTY27OCT26.csv"))
    text = open(os.path.join(folder, "futures", "NIFTY27OCT26.csv"), encoding="utf-8").read()
    assert "18:15:00" in text and "19:45" in (folder and open(os.path.join(folder, "run.log"),
                                                             encoding="utf-8").read())
    assert not (root / "holidays.log").exists()


# (12) an evening special day with no candles -------------------------------------------------------

def test_evening_special_day_with_no_candles_is_not_a_logged_holiday(tmp_path, fake_kite, monkeypatch):  # noqa: F811
    set_repo(monkeypatch, tmp_path, [srow(RUN_DATE, start="18:15", end="19:15")])
    FakeKite.holiday = True
    set_now(monkeypatch, RUN_DATE, (20, 0))
    assert run(tmp_path) == "holiday"
    root = tmp_path / "NIFTY_FnO_1min"
    assert not (root / "holidays.log").exists()
    assert fno.day_folders(str(root)) == {}
    w = fno.Window(date(2026, 10, 10), RUN_DATE, date(2026, 10, 13), date(2026, 10, 9), False)
    now = datetime(2026, 10, 12, 20, 0, tzinfo=fno.IST)
    assert RUN_DATE in fno.missing_dates(str(tmp_path), "NIFTY", w, now=now)


def test_ordinary_holiday_is_logged_as_today(tmp_path, fake_kite, monkeypatch):  # noqa: F811
    set_repo(monkeypatch, tmp_path, [])
    FakeKite.holiday = True
    assert run(tmp_path) == "holiday"
    root = tmp_path / "NIFTY_FnO_1min"
    assert "2026-10-12" in (root / "holidays.log").read_text(encoding="utf-8")


# (13) a special day without times ------------------------------------------------------------------

def test_day_without_times_refused_before_the_broker(tmp_path, fake_kite, monkeypatch):  # noqa: F811
    set_repo(monkeypatch, tmp_path, [srow(RUN_DATE, start="", end="")])
    set_now(monkeypatch, RUN_DATE, (20, 0))
    now = datetime(2026, 10, 12, 20, 0, tzinfo=fno.IST)
    msg = fno.too_early(RUN_DATE, now=now)
    assert str(RUN_DATE) in msg and "MUHURAT" in msg and "manual_special_sessions.csv" in msg
    assert "nothing is saved" in msg and "no holiday is logged" in msg
    assert fno.too_early(RUN_DATE, now=datetime(2026, 10, 11, 20, 0, tzinfo=fno.IST)) == ""
    monkeypatch.setattr(fno, "KiteConnect", lambda *a, **k: pytest.fail("a broker was called"))
    lines = []
    assert run(tmp_path, log=lines.append) == "too_early"
    assert any(msg in x for x in lines)
    assert not (tmp_path / "NIFTY_FnO_1min").exists() or fno.day_folders(str(tmp_path / "NIFTY_FnO_1min")) == {}
    assert not (tmp_path / "NIFTY_FnO_1min" / "holidays.log").exists()
    w = fno.Window(RUN_DATE, RUN_DATE, date(2026, 10, 13), date(2026, 10, 9), False)
    assert fno.missing_dates(str(tmp_path), "NIFTY", w, now=now) == []


def test_range_skips_the_day_without_times_and_runs_the_other(tmp_path, fake_kite, monkeypatch):  # noqa: F811
    set_repo(monkeypatch, tmp_path, [srow(RUN_DATE, start="", end="")])
    clean_dump(monkeypatch)
    set_now(monkeypatch, RUN_DATE, (20, 0))
    days = [date(2026, 10, 9), RUN_DATE]
    assert job_begin(**fno.job_fields("NIFTY", None, str(tmp_path), 1000, label="range"))
    st = fno.run_missing("key", ACCESS, str(tmp_path), 1000, log=lambda m: None, dates=days)
    assert st == "finished"
    root = tmp_path / "NIFTY_FnO_1min"
    assert list(fno.day_folders(str(root))) == [date(2026, 10, 9)]
    assert {c[1].date() for c in FakeKite.calls} == {date(2026, 10, 9)}


# (14) the expiry banner ----------------------------------------------------------------------------

def test_expiry_banner_names_a_special_day_without_times(monkeypatch, tmp_path):
    set_repo(monkeypatch, tmp_path, [srow(date(2027, 10, 29))])
    monkeypatch.setattr(fno_expiry, "live_store", lambda source, env=None: str(tmp_path / source))

    def page(now, live):
        return fno_expiry.page_info(now=now, weekday=lambda u: 1, live=live)

    monday = datetime(2027, 10, 25, 10, 0, tzinfo=fno.IST)
    live = {("kite", "NIFTY"): [date(2027, 10, 26)], ("dhan", "NIFTY"): [date(2027, 10, 26)],
            ("kite", "SENSEX"): [date(2027, 10, 28)], ("dhan", "SENSEX"): [date(2027, 10, 28)]}
    b = page(monday, live)["banner"]
    assert b["level"] == "yellow" and any("2027-10-29" in line and "MUHURAT" in line and
                                          "manual_special_sessions.csv" in line for line in b["lines"])
    # red stays red
    monday_red = datetime(2027, 10, 26, 10, 0, tzinfo=fno.IST)
    b_red = page(monday_red, live)["banner"]
    assert b_red["level"] == "red"
    # outside the 10-day window no line is added; the banner equals the old one
    far = datetime(2027, 10, 18, 10, 0, tzinfo=fno.IST)
    live_far = {("kite", "NIFTY"): [date(2027, 10, 19)], ("dhan", "NIFTY"): [date(2027, 10, 19)],
                ("kite", "SENSEX"): [date(2027, 10, 21)], ("dhan", "SENSEX"): [date(2027, 10, 21)]}
    b_far = page(far, live_far)["banner"]
    old = fno_expiry.banner({"NIFTY": date(2027, 10, 19), "SENSEX": date(2027, 10, 21)}, far,
                            lambda u, d: False)
    assert b_far == old


# (15) an unreadable list ---------------------------------------------------------------------------

def test_unreadable_list_runs_an_ordinary_day_as_today(tmp_path, fake_kite, monkeypatch):  # noqa: F811
    path = write_list(str(tmp_path / "bad.csv"), [srow(RUN_DATE, start="18:15", end="19:15", bs="6pm", be="19:00")])
    monkeypatch.setattr(ss, "REPO_COPY", path)
    monkeypatch.setattr(config, "equity_data_dir", lambda env=None: str(tmp_path / "no_equity_data"))
    clean_dump(monkeypatch)
    set_now(monkeypatch, RUN_DATE, (20, 0))
    assert run(tmp_path) == "finished"
    folder = fno.find_day_dir(str(tmp_path / "NIFTY_FnO_1min"), str(RUN_DATE))
    log = open(os.path.join(folder, "run.log"), encoding="utf-8").read()
    assert "Special sessions list not read" in log and "ordinary hours" in log
    assert all(start == datetime(2026, 10, 12, 9, 0) and end == datetime(2026, 10, 12, 16, 0)
               for _, start, end, *_ in FakeKite.calls)


@pytest.mark.parametrize("bad", ["18.15", "encoding"])
def test_no_holiday_is_logged_while_the_list_cannot_be_read(tmp_path, fake_kite, monkeypatch, bad):  # noqa: F811
    path = set_repo(monkeypatch, tmp_path, [srow(RUN_DATE, start="18.15", end="19:15")])
    if bad == "encoding":
        with open(path, "wb") as f:
            f.write(HEADER10.encode() + b"\n\xff\xfe\x92\n")
    FakeKite.holiday = True
    set_now(monkeypatch, RUN_DATE, (20, 0))
    lines = []
    assert run(tmp_path, log=lines.append) == "holiday"
    assert not (tmp_path / "NIFTY_FnO_1min" / "holidays.log").exists()
    assert any("the special-sessions list cannot be read" in x for x in lines)
    w = fno.Window(date(2026, 10, 10), RUN_DATE, date(2026, 10, 13), date(2026, 10, 9), False)
    assert RUN_DATE in fno.missing_dates(str(tmp_path), "NIFTY", w, now=datetime(2026, 10, 12, 20, 0, tzinfo=fno.IST))


# (16) progress rows use the day's window -----------------------------------------------------------

def test_derive_and_import_progress_rows_use_the_day_window(monkeypatch, tmp_path):
    set_repo(monkeypatch, tmp_path, [srow(LATE, start="18:15", end="19:15")])
    win = fno.day_window(LATE)
    start, end = str(datetime.combine(LATE, win[0])), str(datetime.combine(LATE, win[1]))
    assert (start, end) == ("2027-10-29 09:00:00", "2027-10-29 19:45:00")
    with_root, without_root = str(tmp_path / "with"), str(tmp_path / "without")
    zero = {"NIFTY29OCT27FUT": {"tradingsymbol": "SYM", "instrument_token": 7}}
    fno_derive.copy_progress(with_root, without_root, "NIFTY", "kite", LATE, zero, zero)
    con = sqlite3.connect(os.path.join(without_root, "progress.sqlite"))
    try:
        row = con.execute("SELECT chunk_from, chunk_to FROM chunks WHERE run = ? AND symbol = 'SYM'",
                          (fno.run_key("NIFTY", LATE, "kite"),)).fetchone()
    finally:
        con.close()
    assert row == (start, end)
    save = str(tmp_path / "import")
    day_dir = str(tmp_path / "day")
    os.makedirs(day_dir)
    monkeypatch.setattr(fno_import.fno_derive, "symbols_of",
                        lambda *a, **k: {"NIFTY29OCT27FUT": {"tradingsymbol": "SYM2", "instrument_token": 8}})
    monkeypatch.setattr(fno_import.fno_derive, "contract_files", lambda *a, **k: {"NIFTY29OCT27FUT": "x.csv"})
    n_file, n_zero, n_none = fno_import.write_rows(save, day_dir, "NIFTY", "kite", LATE)
    assert (n_file, n_zero, n_none) == (1, 0, 0)
    con = sqlite3.connect(os.path.join(save, "progress.sqlite"))
    try:
        row = con.execute("SELECT chunk_from, chunk_to FROM chunks WHERE symbol = 'SYM2'").fetchone()
    finally:
        con.close()
    assert row == (start, end)


# (17) Dhan equity ----------------------------------------------------------------------------------

def evening_candles(day, first="18:15", n=60, base=100.0):
    h, mi = map(int, first.split(":"))
    t0 = datetime(day.year, day.month, day.day, h, mi, tzinfo=mp.IST)
    out = []
    for k in range(n):
        c = round(base + 0.05 * k, 2)
        out.append({"date": t0 + timedelta(minutes=k), "open": base, "high": round(max(base, c) + 1, 2),
                    "low": round(min(base, c) - 1, 2), "close": c, "volume": 100})
    return out


def dhan_world(tmp_path):
    folder = str(tmp_path / "data")
    sids = build_world(folder)
    return folder, sids


def test_dhan_window_day_row_evening_refusal_and_ordinary(tmp_path, monkeypatch):
    folder, sids = dhan_world(tmp_path)
    write_list(ss.data_copy(folder), [srow(D2, start="18:15", end="19:15")])
    assert du.day_window(D1, folder) == (datetime.combine(D1, time(9, 0)), datetime.combine(D1, time(16, 0)))
    assert du.day_window(D2, folder) == (datetime.combine(D2, time(9, 0)), datetime.combine(D2, time(19, 45)))
    bars = evening_candles(D2, "18:15", 60)
    frame = ds.minute_frame(bars)
    bhav = {"open": bars[0]["open"], "high": max(x["high"] for x in bars), "low": min(x["low"] for x in bars),
            "close": bars[-1]["close"], "last": bars[-1]["close"], "volume": sum(x["volume"] for x in bars)}
    hours = du.session_hours(D2, folder)
    row = ds.day_row(frame, info("SMALL", D2), bhav, hours=hours)
    assert (row["session_rows"], row["bars_outside"], row["first_bar"], row["last_bar"]) == (60, 0, "18:15", "19:14")
    assert row["check"] == "OK" and "EXTRA_SESSION" not in row["check"] and "MINUTE_EMPTY" not in row["check"]
    assert row["session_open"] == bars[0]["open"] and row["session_close"] == bars[-1]["close"]
    assert row["session_volume"] == sum(x["volume"] for x in bars)
    assert row["session_high"] == bhav["high"] and row["session_low"] == bhav["low"]
    # a break is left out of the session
    in_break = evening_candles(D2, "10:30", 2)
    session = evening_candles(D2, "11:30", 30)
    brow = ds.day_row(ds.minute_frame(in_break + session), info("SMALL", D2), bhav,
                      hours=(m(9, 15), m(12, 30), m(10, 0), m(11, 30)))
    assert brow["session_rows"] == 30 and brow["bars_outside"] == 2
    # refusal on a day without times: before any Dhan call, nothing written
    write_list(ss.data_copy(folder), [srow(D2, start="", end="")])
    fake = FakeDhan()
    logs = []
    with pytest.raises(du.DhanUpdateError) as e:
        du.update(folder, target=D2, client=fake, get=scrip_get(), log=logs.append)
    assert str(D2) in str(e.value) and "manual_special_sessions.csv" in str(e.value)
    assert fake.calls == 0 and not os.path.exists(ds.out_dir(folder))
    # ordinary day: update asks 09:00-16:00 and stores the usual session
    write_list(ss.data_copy(folder), [])
    res = du.update(folder, target=D1, client=FakeDhan(), get=scrip_get(), log=lambda *a: None)
    assert res["exit"] == 0
    stored = ds.read_days(ds.out_dir(folder), sids["SMALL"]).iloc[0]
    assert (stored["session_rows"], stored["bars_outside"], stored["check"]) == (375, 0, "OK")


def test_dhan_update_compare_use_the_evening_hours(tmp_path, monkeypatch):
    folder, sids = dhan_world(tmp_path)
    write_list(ss.data_copy(folder), [srow(D2, start="18:15", end="19:15")])

    class EveningDhan(FakeDhan):
        def historical_data(self, token, start, end, interval="minute", continuous=False, oi=False):
            self.calls += 1
            self.asked.append((token, start, end))
            sym = self.by_id[token]
            from tests.test_dhan_equity import STOCKS
            s = STOCKS[sym]
            base = s["base"]
            if start.date() == D2:
                c = evening_candles(D2, "18:15", 60, base)
            else:
                c = candles(D1, s["bars"], base)
            return c

    fake = EveningDhan()
    res = du.update(folder, target=D2, client=fake, get=scrip_get(), log=lambda *a: None)
    assert res["exit"] == 0
    assert all(a == datetime(2026, 12, 2, 9, 0) and b == datetime(2026, 12, 2, 19, 45) for _, a, b in fake.asked)
    stored = ds.read_days(ds.out_dir(folder), sids["SMALL"]).iloc[0]
    assert (stored["session_rows"], stored["bars_outside"], stored["first_bar"], stored["last_bar"]) == \
        (60, 0, "18:15", "19:14")
    assert "EXTRA_SESSION" not in stored["check"] and "MINUTE_EMPTY" not in stored["check"]
    # compare uses the same evening hours
    from tests.test_dhan_equity import write_kite as write_kite_dhan
    write_kite_dhan(folder, sids["SMALL"], D2, evening_candles(D2, "18:15", 60, 100.0))
    res = du.compare(folder, D2, log=lambda *a: None)
    df = pd.read_csv(os.path.join(res["out"], "days.csv"), dtype={"flags": str}, keep_default_na=False)
    r = df.set_index("security_id").loc[sids["SMALL"]]
    assert (r["dhan_bars"], r["kite_bars"], r["both_bars"]) == (60, 60, 60)
    # unreadable list: ordinary hours, one log line
    bad = write_list(str(tmp_path / "bad.csv"), [srow(D2, start="18:15", end="19:15", bs="6pm", be="19:00")])
    monkeypatch.setattr(ss, "REPO_COPY", bad)
    assert du.day_window(D2, str(tmp_path / "no_list")) == (datetime.combine(D2, time(9, 0)),
                                                            datetime.combine(D2, time(16, 0)))
    write_list(ss.data_copy(folder), [srow(D2, start="18:15", end="19:15", bs="6pm", be="19:00")])
    lines = []
    du.compare(folder, D1, log=lines.append)
    assert any("Special sessions list not read" in x and "ordinary hours" in x for x in lines)


# (18) equity imports no F&O module ----------------------------------------------------------------

def test_equity_import_rules_hold():
    from tests.test_equity_imports import EQUITY, equity_files, violations, ROOT
    for path in equity_files():
        rel = os.path.relpath(path, ROOT)
        package = ".".join(os.path.dirname(rel).split(os.sep))
        with open(path, encoding="utf-8") as f:
            assert not violations(f.read(), package), rel
