"""#293: name the day skipped because NSE's times are missing in manual_special_sessions.csv.
Every list is made in tmp_path; no test reads the real data folder or .env; no network."""
import os
from datetime import date, datetime
from urllib.parse import parse_qs, urlparse

import pytest

import dashboard
from app import app
from backfill import fno, fno_import
from backfill.job import JOB, JOB_LOCK, job_begin
from backfill.storage import open_db
from tests.test_dhan_fno import client as dhan_client  # noqa: F401
from tests.test_fno import ACCESS, FakeKite, RUN_DATE, fake_kite, make_dump, set_now  # noqa: F401
from tests.test_fno_clear import data  # noqa: F401  (fixture used by setup)
from tests.test_fno_import import do, setup  # noqa: F401
from tests.test_special_sessions_067 import clean_dump, set_repo, srow

IST = fno.IST


def clean_instruments():
    return [i for i in make_dump() if i["instrument_token"] not in (15, 99)]


def use_window(monkeypatch, lo, hi):
    w = fno.Window(lo, hi, date(2026, 10, 13), date(2026, 10, 9), False)
    vals = clean_instruments()
    monkeypatch.setattr(fno, "load_window", lambda *a, **k: (vals, w))
    return w


def make_saved(data_root, day, status=None, summary=True):
    root = data_root / "NIFTY_FnO_1min"
    d = root / str(day)
    d.mkdir(parents=True, exist_ok=True)
    if summary:
        (d / "summary.csv").write_text("x", encoding="utf-8")
    if status is not None:
        db = open_db(str(data_root))
        try:
            db.execute("INSERT INTO chunks (run, symbol, chunk_from, status) VALUES (?, 'A', 'x', ?)",
                       (fno.run_key("NIFTY", day), status))
            db.commit()
        finally:
            db.close()


def log_holidays(data_root, days, source="kite"):
    root = data_root / fno.fno_folder("NIFTY", source)
    root.mkdir(parents=True, exist_ok=True)
    with open(root / "holidays.log", "a", encoding="utf-8") as f:
        for d in days:
            f.write(f"2026-10-12 20:00:00 {d}: no candles, so the market was closed.\n")


# (1) days_without_times -----------------------------------------------------------------------------

def test_days_without_times_on_day_later_not_before_and_creates_nothing(monkeypatch, tmp_path):
    set_repo(monkeypatch, tmp_path, [srow(RUN_DATE, start="", end="")])
    w = fno.Window(date(2026, 10, 10), date(2026, 10, 14), date(2026, 10, 13), date(2026, 10, 9), False)
    assert fno.days_without_times(str(tmp_path), "NIFTY", w,
                                  now=datetime(2026, 10, 11, 20, 0, tzinfo=IST)) == []
    assert fno.days_without_times(str(tmp_path), "NIFTY", w,
                                  now=datetime(2026, 10, 12, 9, 0, tzinfo=IST)) == [RUN_DATE]
    assert fno.days_without_times(str(tmp_path), "NIFTY", w,
                                  now=datetime(2026, 10, 14, 9, 0, tzinfo=IST)) == [RUN_DATE]
    assert {p.name for p in tmp_path.iterdir()} == {"fno_special_sessions.csv"}
    empty = tmp_path / "empty"
    assert fno.days_without_times(str(empty), "NIFTY", w,
                                  now=datetime(2026, 10, 12, 20, 0, tzinfo=IST)) == [RUN_DATE]
    assert not empty.exists()


def test_days_without_times_holiday_and_complete_saved_day(monkeypatch, tmp_path):
    set_repo(monkeypatch, tmp_path, [srow(RUN_DATE, start="", end="")])
    w = fno.Window(RUN_DATE, RUN_DATE, date(2026, 10, 13), date(2026, 10, 9), False)
    now = datetime(2026, 10, 12, 20, 0, tzinfo=IST)
    a = tmp_path / "a"
    log_holidays(a, [RUN_DATE])
    assert fno.days_without_times(str(a), "NIFTY", w, now=now) == []
    b = tmp_path / "b"
    make_saved(b, RUN_DATE)
    assert fno.days_without_times(str(b), "NIFTY", w, now=now) == []
    assert not (b / "progress.sqlite").exists()
    c = tmp_path / "c"
    make_saved(c, RUN_DATE, status="DONE")
    assert fno.days_without_times(str(c), "NIFTY", w, now=now) == []
    d = tmp_path / "d"
    make_saved(d, RUN_DATE, status="FAILED")
    assert fno.days_without_times(str(d), "NIFTY", w, now=now) == [RUN_DATE]
    e = tmp_path / "e"
    make_saved(e, RUN_DATE, status="PENDING")
    assert fno.days_without_times(str(e), "NIFTY", w, now=now) == [RUN_DATE]


def test_days_without_times_blank_start_or_end_and_empty_cases(monkeypatch, tmp_path):
    d1, d2 = date(2026, 10, 12), date(2026, 10, 13)
    set_repo(monkeypatch, tmp_path, [srow(d1, start="", end="15:30"), srow(d2, start="09:15", end="")])
    w = fno.Window(d1, d2, date(2026, 10, 20), date(2026, 10, 9), False)
    now = datetime(2026, 10, 13, 20, 0, tzinfo=IST)
    assert fno.days_without_times(str(tmp_path / "x"), "NIFTY", w, now=now) == [d1, d2]
    set_repo(monkeypatch, tmp_path, [srow(d1, start="18:15", end="19:15")])
    assert fno.days_without_times(str(tmp_path / "x"), "NIFTY", w, now=now) == []
    set_repo(monkeypatch, tmp_path, [])
    assert fno.days_without_times(str(tmp_path / "x"), "NIFTY", w, now=now) == []
    set_repo(monkeypatch, tmp_path, [srow(d1, start="18.15", end="19:15")])   # unreadable list
    assert fno.days_without_times(str(tmp_path / "x"), "NIFTY", w, now=now) == []
    assert not (tmp_path / "x").exists()


# (2) missing_dates gives the same as before ---------------------------------------------------------

def test_missing_dates_unchanged_with_missing_times(monkeypatch, tmp_path):
    set_repo(monkeypatch, tmp_path, [srow(RUN_DATE, start="", end="")])
    w = fno.Window(date(2026, 10, 11), RUN_DATE, date(2026, 10, 13), date(2026, 10, 9), False)
    now = datetime(2026, 10, 12, 20, 0, tzinfo=IST)
    assert fno.missing_dates(str(tmp_path), "NIFTY", w, now=now) == [date(2026, 10, 11)]
    assert fno.days_without_times(str(tmp_path), "NIFTY", w, now=now) == [RUN_DATE]
    assert not (tmp_path / "progress.sqlite").exists()
    make_saved(tmp_path, date(2026, 10, 11))
    assert fno.missing_dates(str(tmp_path), "NIFTY", w, now=now) == []
    assert fno.days_without_times(str(tmp_path), "NIFTY", w, now=now) == [RUN_DATE]
    # a day with times stays missing as before
    set_repo(monkeypatch, tmp_path, [srow(RUN_DATE, start="18:15", end="19:15")])
    assert fno.missing_dates(str(tmp_path / "y"), "NIFTY", w, now=now) == [date(2026, 10, 11), RUN_DATE]


# (3) without_times_note -----------------------------------------------------------------------------

def test_without_times_note():
    assert fno.without_times_note([]) == ""
    assert fno.without_times_note([date(2027, 10, 29)]) == (
        "Not saved: 2027-10-29, because NSE's times are missing in manual_special_sessions.csv. "
        "Add the times, then download again.")
    assert fno.without_times_note([date(2027, 10, 29), date(2027, 10, 30)]) == (
        "Not saved: 2027-10-29, 2027-10-30, because NSE's times are missing in "
        "manual_special_sessions.csv. Add the times, then download again.")


# (4) run_missing with only the skipped day left -----------------------------------------------------

def test_run_missing_only_skipped_day(monkeypatch, tmp_path, fake_kite):  # noqa: F811
    set_repo(monkeypatch, tmp_path, [srow(RUN_DATE, start="", end="")])
    log_holidays(tmp_path, [date(2026, 10, 10), date(2026, 10, 11)])
    set_now(monkeypatch, RUN_DATE, (20, 0))
    note = fno.without_times_note([RUN_DATE])
    assert job_begin(**fno.job_fields("NIFTY", None, str(tmp_path), 1000, label="missing"))
    lines = []
    st = fno.run_missing("key", ACCESS, str(tmp_path), 1000, log=lines.append)
    assert st == "too_early"
    assert JOB["state"] == "finished" and JOB["message"] == note
    assert any(note in x for x in lines)
    assert not any("Nothing missing" in x for x in lines)
    assert FakeKite.calls == []
    assert RUN_DATE not in fno.holidays_logged(str(tmp_path), "NIFTY")
    assert fno.day_folders(str(tmp_path / "NIFTY_FnO_1min")) == {}


# (5) with another day to download -------------------------------------------------------------------

def test_run_missing_downloads_the_other_day_and_names_the_skipped(monkeypatch, tmp_path, fake_kite):  # noqa: F811
    set_repo(monkeypatch, tmp_path, [srow(RUN_DATE, start="", end="")])
    log_holidays(tmp_path, [date(2026, 10, 10), date(2026, 10, 11)])
    clean_dump(monkeypatch)
    use_window(monkeypatch, date(2026, 10, 9), RUN_DATE)
    set_now(monkeypatch, RUN_DATE, (20, 0))
    note = fno.without_times_note([RUN_DATE])
    assert job_begin(**fno.job_fields("NIFTY", None, str(tmp_path), 1000, label="missing"))
    lines = []
    st = fno.run_missing("key", ACCESS, str(tmp_path), 1000, log=lines.append)
    assert st == "too_early" and JOB["state"] == "finished"
    assert list(fno.day_folders(str(tmp_path / "NIFTY_FnO_1min"))) == [date(2026, 10, 9)]
    assert JOB["message"].startswith("Missing days done: 1 saved, 0 holiday/weekend.")
    assert JOB["message"].endswith(note)
    assert any(note in x for x in lines)
    i_note = next(i for i, x in enumerate(lines) if note in x)
    i_run = next(i for i, x in enumerate(lines) if "1-minute run for 2026-10-09" in x)
    assert i_note < i_run
    assert RUN_DATE not in fno.holidays_logged(str(tmp_path), "NIFTY")


def test_missing_with_a_failed_contract_keeps_finished_failures(monkeypatch, tmp_path, fake_kite):  # noqa: F811
    set_repo(monkeypatch, tmp_path, [srow(RUN_DATE, start="", end="")])
    use_window(monkeypatch, date(2026, 10, 9), RUN_DATE)
    monkeypatch.setattr(fno, "load_window", lambda *a, **k: (
        [i for i in make_dump() if i["instrument_token"] != 99],
        fno.Window(date(2026, 10, 9), RUN_DATE, date(2026, 10, 13), date(2026, 10, 8), False)))
    log_holidays(tmp_path, [date(2026, 10, 10), date(2026, 10, 11)])
    set_now(monkeypatch, RUN_DATE, (20, 0))
    assert job_begin(**fno.job_fields("NIFTY", None, str(tmp_path), 1000, label="missing"))
    st = fno.run_missing("key", ACCESS, str(tmp_path), 1000, log=lambda m: None)
    assert st == "finished_failures"
    assert "failed contracts on 2026-10-09" in JOB["message"]
    assert JOB["message"].endswith(fno.without_times_note([RUN_DATE]))


# (6) range with a skipped day -----------------------------------------------------------------------

def test_range_with_a_skipped_day_saves_the_other(monkeypatch, tmp_path, fake_kite):  # noqa: F811
    set_repo(monkeypatch, tmp_path, [srow(RUN_DATE, start="", end="")])
    clean_dump(monkeypatch)
    use_window(monkeypatch, date(2026, 10, 9), RUN_DATE)
    set_now(monkeypatch, RUN_DATE, (20, 0))
    note = fno.without_times_note([RUN_DATE])
    assert job_begin(**fno.job_fields("NIFTY", None, str(tmp_path), 1000, label="range"))
    lines = []
    st = fno.run_missing("key", ACCESS, str(tmp_path), 1000, log=lines.append,
                         dates=[date(2026, 10, 9), RUN_DATE])
    assert st == "finished" and JOB["state"] == "finished"     # the return value of a range stays as it was
    assert list(fno.day_folders(str(tmp_path / "NIFTY_FnO_1min"))) == [date(2026, 10, 9)]
    assert JOB["message"].startswith("Range days done: 1 saved, 0 holiday/weekend.")
    assert JOB["message"].endswith(note)
    assert any(note in x for x in lines)


def test_range_of_only_the_skipped_day(monkeypatch, tmp_path, fake_kite):  # noqa: F811
    set_repo(monkeypatch, tmp_path, [srow(RUN_DATE, start="", end="")])
    set_now(monkeypatch, RUN_DATE, (20, 0))
    note = fno.without_times_note([RUN_DATE])
    assert job_begin(**fno.job_fields("NIFTY", None, str(tmp_path), 1000, label="range"))
    lines = []
    st = fno.run_missing("key", ACCESS, str(tmp_path), 1000, log=lines.append, dates=[RUN_DATE])
    assert st == "too_early"
    assert JOB["state"] == "finished" and JOB["message"] == note
    assert any(note in x for x in lines)
    assert not any("Nothing to download" in x for x in lines)
    assert FakeKite.calls == []
    assert fno.day_folders(str(tmp_path / "NIFTY_FnO_1min")) == {}


def test_range_does_not_name_a_day_that_is_saved_complete(monkeypatch, tmp_path, fake_kite):  # noqa: F811
    set_repo(monkeypatch, tmp_path, [srow(RUN_DATE, start="", end="")])
    make_saved(tmp_path, RUN_DATE, status="DONE")
    set_now(monkeypatch, RUN_DATE, (20, 0))
    assert job_begin(**fno.job_fields("NIFTY", None, str(tmp_path), 1000, label="range"))
    assert fno.run_missing("key", ACCESS, str(tmp_path), 1000, log=lambda m: None, dates=[RUN_DATE]) == "finished"
    assert JOB["message"] == "Nothing to download: every picked day is a holiday or not ready yet."
    assert FakeKite.calls == []


@pytest.mark.parametrize("blank", [False, True])
def test_range_with_two_folders_of_one_day_ends_as_error(monkeypatch, tmp_path, fake_kite, blank):  # noqa: F811
    set_repo(monkeypatch, tmp_path, [srow(RUN_DATE, start="", end="")] if blank else [])
    use_window(monkeypatch, date(2026, 10, 9), RUN_DATE)
    set_now(monkeypatch, RUN_DATE, (20, 0))
    for name in ("2026-10-09", "2026-10-09_exp-2026-10-13_noZeroVol_dl-2026-10-09_1600"):
        (tmp_path / "NIFTY_FnO_1min" / name).mkdir(parents=True)
    with pytest.raises(fno.DayFolderError):
        fno.day_folders(str(tmp_path / "NIFTY_FnO_1min"))
    assert job_begin(**fno.job_fields("NIFTY", None, str(tmp_path), 1000, label="range"))
    st = fno.run_missing("key", ACCESS, str(tmp_path), 1000, log=lambda m: None, dates=[date(2026, 10, 9), RUN_DATE])
    assert st == "error"
    assert JOB["state"] == "stopped" and "More than one folder for the same trading day" in JOB["message"]
    assert FakeKite.calls == []


# (7) without skipped days all messages and return values as today ------------------------------------

def test_run_missing_without_skipped_days_is_as_today(monkeypatch, tmp_path, fake_kite):  # noqa: F811
    set_repo(monkeypatch, tmp_path, [])
    set_now(monkeypatch, RUN_DATE, (20, 0))
    m = tmp_path / "m"
    log_holidays(m, [date(2026, 10, 10), date(2026, 10, 11), RUN_DATE])
    assert job_begin(**fno.job_fields("NIFTY", None, str(m), 1000, label="missing"))
    lines = []
    assert fno.run_missing("key", ACCESS, str(m), 1000, log=lines.append) == "finished"
    msg = "Nothing missing: every day from 2026-10-10 to 2026-10-12 is saved or a holiday."
    assert JOB["state"] == "finished" and JOB["message"] == msg and any(msg in x for x in lines)
    assert FakeKite.calls == []
    r = tmp_path / "r"
    log_holidays(r, [date(2026, 10, 10)])
    assert job_begin(**fno.job_fields("NIFTY", None, str(r), 1000, label="range"))
    lines = []
    assert fno.run_missing("key", ACCESS, str(r), 1000, log=lines.append, dates=[date(2026, 10, 10)]) == "finished"
    msg = "Nothing to download: every picked day is a holiday or not ready yet."
    assert JOB["message"] == msg and any(msg in x for x in lines)
    assert FakeKite.calls == []


def test_run_missing_without_skipped_day_downloads_normally(monkeypatch, tmp_path, fake_kite):  # noqa: F811
    set_repo(monkeypatch, tmp_path, [])
    clean_dump(monkeypatch)
    use_window(monkeypatch, date(2026, 10, 9), RUN_DATE)
    set_now(monkeypatch, RUN_DATE, (20, 0))
    assert job_begin(**fno.job_fields("NIFTY", None, str(tmp_path), 1000, label="range"))
    lines = []
    assert fno.run_missing("key", ACCESS, str(tmp_path), 1000, log=lines.append,
                           dates=[date(2026, 10, 9)]) == "finished"
    msg = "Range days done: 1 saved, 0 holiday/weekend."
    assert JOB["state"] == "finished" and JOB["message"] == msg and any(x.endswith(msg) for x in lines)
    assert list(fno.day_folders(str(tmp_path / "NIFTY_FnO_1min"))) == [date(2026, 10, 9)]


# (8) the routes --------------------------------------------------------------------------------------

@pytest.fixture
def kite_client(monkeypatch):
    w = fno.Window(date(2026, 10, 10), RUN_DATE, date(2026, 10, 13), date(2026, 10, 9), False)
    monkeypatch.setattr(dashboard, "load_env", lambda: {"KITE_ACCESS_TOKEN": "x"})
    monkeypatch.setattr(dashboard, "credentials", lambda: ("key", ""))
    monkeypatch.setattr(dashboard, "save_env", lambda updates: None)
    monkeypatch.setattr(dashboard, "weekly_expiry_weekday", lambda underlying="NIFTY": 1)
    monkeypatch.setattr(dashboard, "keep_zero_volume", lambda: False)
    monkeypatch.setattr(dashboard, "fno_window", lambda folder, underlying: (w, ""))
    monkeypatch.setattr(fno, "now_ist", lambda: datetime(2026, 10, 12, 16, 0, tzinfo=IST))
    with JOB_LOCK:
        JOB["state"] = "idle"
    c = app.test_client()
    with c.session_transaction() as s:
        s["access_token"] = "x"
        s["user"] = {"user_id": "AB1234", "user_name": "Demo User", "email": "", "broker": "ZERODHA",
                     "login_time": ""}
    yield c
    with JOB_LOCK:
        JOB["state"] = "idle"


def _window_days_without_times(monkeypatch, tmp_path, source):
    set_repo(monkeypatch, tmp_path, [srow(RUN_DATE, start="", end="")])
    log_holidays(tmp_path, [date(2026, 10, 10), date(2026, 10, 11)], source=source)


def test_kite_start_missing_is_refused_with_the_note(monkeypatch, tmp_path, kite_client):
    _window_days_without_times(monkeypatch, tmp_path, "kite")
    note = fno.without_times_note([RUN_DATE])
    r = kite_client.post("/download/fno-start", data={"missing": "1", "folder": str(tmp_path), "speed": "2.5"})
    assert r.status_code == 302
    loc = urlparse(r.headers["Location"])
    assert loc.path == "/success" and parse_qs(loc.query).get("error") == [note]


def test_dhan_start_missing_is_refused_with_the_note(monkeypatch, tmp_path, dhan_client):  # noqa: F811
    c, calls = dhan_client
    _window_days_without_times(monkeypatch, tmp_path, "dhan")
    note = fno.without_times_note([RUN_DATE])
    r = c.post("/dhan/fno-start", data={"missing": "1", "folder": str(tmp_path), "speed": "4"})
    assert r.status_code == 302
    loc = urlparse(r.headers["Location"])
    assert loc.path == "/dhan/dashboard" and parse_qs(loc.query).get("error") == [note]
    assert calls["run"] == []


def test_kite_window_answer_has_without_times(monkeypatch, tmp_path, kite_client):
    set_repo(monkeypatch, tmp_path, [srow(RUN_DATE, start="", end="")])
    j = kite_client.get("/download/fno-window", query_string={"folder": str(tmp_path)}).get_json()
    assert j["without_times"] == ["2026-10-12"] and j["missing"] == ["2026-10-10", "2026-10-11"]
    set_repo(monkeypatch, tmp_path, [])
    j = kite_client.get("/download/fno-window", query_string={"folder": str(tmp_path)}).get_json()
    assert "without_times" not in j


def test_dhan_window_answer_has_without_times(monkeypatch, tmp_path, dhan_client):  # noqa: F811
    c, _ = dhan_client
    set_repo(monkeypatch, tmp_path, [srow(RUN_DATE, start="", end="")])
    j = c.get("/dhan/fno-window", query_string={"folder": str(tmp_path)}).get_json()
    assert j["without_times"] == ["2026-10-12"] and j["missing"] == ["2026-10-10", "2026-10-11"]
    set_repo(monkeypatch, tmp_path, [])
    j = c.get("/dhan/fno-window", query_string={"folder": str(tmp_path)}).get_json()
    assert "without_times" not in j


# (9) missing_report and the import's have ------------------------------------------------------------

def test_missing_report_names_the_day_without_times(monkeypatch, tmp_path):
    set_repo(monkeypatch, tmp_path, [srow(RUN_DATE, start="", end="")])
    set_now(monkeypatch, RUN_DATE, (20, 0))
    w = fno.Window(RUN_DATE, RUN_DATE, date(2026, 10, 13), date(2026, 10, 9), False)
    now = datetime(2026, 10, 12, 20, 0, tzinfo=IST)
    lines = []
    fno_import.missing_report("NIFTY", w, {}, {}, lines.append, now=now)
    note = fno.without_times_note([RUN_DATE])
    assert f"Kite: {note}" in lines and f"Dhan: {note}" in lines
    assert not any("no day of the window is missing" in x for x in lines)
    assert lines[0] == "NIFTY download window today (2026-10-12, IST): 2026-10-12 to 2026-10-12."
    assert lines[-1] == "Nothing is downloaded by this command."


def test_missing_report_does_not_name_a_day_saved_in_one_store(monkeypatch, tmp_path):
    set_repo(monkeypatch, tmp_path, [srow(RUN_DATE, start="", end="")])
    set_now(monkeypatch, RUN_DATE, (20, 0))
    w = fno.Window(RUN_DATE, RUN_DATE, date(2026, 10, 13), date(2026, 10, 9), False)
    now = datetime(2026, 10, 12, 20, 0, tzinfo=IST)
    lines = []
    fno_import.missing_report("NIFTY", w, {}, {("kite", "with"): {RUN_DATE}}, lines.append, now=now)
    assert "Kite: no day of the window is missing." in lines
    assert not any(x.startswith("Kite: Not saved:") for x in lines)
    assert f"Dhan: {fno.without_times_note([RUN_DATE])}" in lines
    assert not any(x.startswith("Dhan: no day of the window") for x in lines)
    lines = []
    fno_import.missing_report("NIFTY", w, {}, {("dhan", "without"): {RUN_DATE}}, lines.append, now=now)
    assert "Dhan: no day of the window is missing." in lines
    assert not any(x.startswith("Dhan: Not saved:") for x in lines)


def test_missing_report_unchanged_without_a_day_without_times(monkeypatch, tmp_path):
    set_repo(monkeypatch, tmp_path, [])
    set_now(monkeypatch, RUN_DATE, (20, 0))
    w = fno.Window(RUN_DATE, RUN_DATE, date(2026, 10, 13), date(2026, 10, 9), False)
    now = datetime(2026, 10, 12, 20, 0, tzinfo=IST)
    lines = []
    fno_import.missing_report("NIFTY", w, {"kite": {RUN_DATE}, "dhan": {RUN_DATE}}, {}, lines.append, now=now)
    assert lines == [
        "NIFTY download window today (2026-10-12, IST): 2026-10-12 to 2026-10-12.",
        "Kite: no day of the window is missing.",
        "Dhan: no day of the window is missing.",
        "Nothing is downloaded by this command.",
    ]


def test_import_missing_report_have_excludes_the_skipped_day(setup, monkeypatch, tmp_path):  # noqa: F811
    home, env, src, live = setup
    day = date(2026, 10, 16)
    set_repo(monkeypatch, tmp_path, [srow(day, start="", end="")])
    code, out, calls = do(env, src, apply=True)
    assert code == 0, out
    tail = out.split("Still missing:")[-1]
    note = fno.without_times_note([day])
    assert f"Kite: {note}" in tail and f"Dhan: {note}" in tail
    assert "no day of the window is missing" not in tail


# (10) the template ------------------------------------------------------------------------------------

def test_success_template_shows_without_times_and_tolerates_missing_key():
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    with open(os.path.join(root, "templates", "success.html"), encoding="utf-8") as f:
        html = f.read()
    assert "win.without_times || []" in html
    assert "Not saved:" in html and "(times missing)" in html
    assert "NSE's times are missing in manual_special_sessions.csv" in html
    tail = html[html.index("Download all missing days"):]
    assert 'className="hint"' in tail and "Not saved:" in tail
