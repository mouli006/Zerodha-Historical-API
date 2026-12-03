"""#258 "Wait for the bhavcopy before downloading": config.wait_for_bhav, bhav.bhav_published, fno.gate_days /
bhav_gate, the Kite and Dhan start routes, nifty_daily.py --require-bhav and download_day's safety net.
No network (fetch_bhav or the HTTP session is stubbed), no real .env."""
import os
from datetime import date, datetime
from urllib.parse import parse_qs, urlparse

import pytest

import config
import dashboard
import dhan
import nifty_daily
from app import app
from backfill import bhav, fno
from backfill.job import JOB, JOB_LOCK, job_begin
from test_bhav import row, zip_bytes
from test_fno import FakeKite, fake_kite  # noqa: F401  (fixture)

IST = fno.IST
TODAY = date(2026, 10, 12)                                  # a Monday; NSE is asked about it after 15:40 IST
AFTER = datetime(2026, 10, 12, 16, 0, tzinfo=IST)
WINDOW = fno.Window(date(2026, 10, 10), TODAY, date(2026, 10, 13), date(2026, 10, 9), False)
NSE_404 = "NSE has no F&O bhavcopy for 2026-10-12 yet (404: not published, or no trading)."


@pytest.fixture
def exchange(monkeypatch):
    """AUTO_BHAV on (conftest turns it off) and fetch_bhav stubbed: answers[day] = bytes or an exception."""
    monkeypatch.setattr(fno, "AUTO_BHAV", True)
    state = {"answers": {}, "calls": []}

    def fetch(run_date, log=print, session=None, sleep=None, budget=None, clock=None, underlying="NIFTY"):
        state["calls"].append((run_date, underlying, budget))
        a = state["answers"].get(run_date, bhav.BhavNotAvailable(NSE_404))
        if isinstance(a, Exception):
            raise a
        return a, "url"
    monkeypatch.setattr(bhav, "fetch_bhav", fetch)
    return state


def error_of(r):
    assert r.status_code == 302
    return parse_qs(urlparse(r.headers["Location"]).query).get("error", [""])[0]


def no_day_folder(root):
    return not os.path.exists(os.path.join(str(root), "NIFTY_FnO_1min")) and \
        not os.path.exists(os.path.join(str(root), "SENSEX_FnO_1min_Dhan"))


def lock_free(folder, und="NIFTY", source="kite"):
    try:
        fno.acquire_lock(str(folder), und, "x", source).release()
        return True
    except fno.LockBusy:
        return False


@pytest.fixture
def kite_client(monkeypatch):
    monkeypatch.setattr(fno, "now_ist", lambda: AFTER)
    monkeypatch.setattr(dashboard, "load_env", lambda: {"KITE_ACCESS_TOKEN": "x"})
    monkeypatch.setattr(dashboard, "credentials", lambda: ("key", ""))
    monkeypatch.setattr(dashboard, "save_env", lambda updates: None)
    monkeypatch.setattr(dashboard, "weekly_expiry_weekday", lambda underlying="NIFTY": 1)
    monkeypatch.setattr(dashboard, "fno_window", lambda folder, underlying: (WINDOW, ""))
    monkeypatch.setattr(dashboard, "wait_for_bhav", lambda: True)
    runs = []
    for name in ("run_daily", "run_missing", "refetch_no_trade"):
        monkeypatch.setattr(fno, name, lambda *a, _n=name, **k: runs.append((_n, a, k)) or "finished")
    c = app.test_client()
    with c.session_transaction() as s:
        s["access_token"] = "x"
        s["user"] = {"user_id": "AB1234", "user_name": "Demo", "email": "", "broker": "ZERODHA", "login_time": ""}
    yield c, runs
    with JOB_LOCK:   # the stubbed runs never finish the job
        JOB["state"] = "idle"


def kite_post(c, folder, **form):
    form = {"folder": str(folder), "speed": "2.5", "date": "2026-10-12", **form}
    return c.post("/download/fno-start", data={k: v for k, v in form.items() if v is not None})


# --- 1-4: the setting and the question ----------------------------------------------------------------

def test_wait_setting_default_on_and_env(monkeypatch):
    for env, want in [({}, True), ({"WAIT_FOR_BHAV": "OFF"}, False), ({"WAIT_FOR_BHAV": "on"}, True),
                      ({"WAIT_FOR_BHAV": "0"}, False), ({"WAIT_FOR_BHAV": "maybe"}, True)]:
        monkeypatch.setattr(config, "load_env", lambda e=env: dict(e))
        assert config.wait_for_bhav() is want
    assert config.WAIT_FOR_BHAV is True


class Session:
    """requests.Session stand-in: every GET answers status / content; the URLs are kept."""

    def __init__(self, status, content=b""):
        self.status, self.content, self.urls, self.headers = status, content, [], {}

    def get(self, url, timeout=None):
        self.urls.append(url)
        r = type("R", (), {})()
        r.status_code, r.content, r.ok = self.status, self.content, 200 <= self.status < 300
        return r


def test_bhav_published_ok_404_and_bse_page():
    data = zip_bytes([row("IDF", "2026-10-27")])
    s = Session(200, data)
    assert bhav.bhav_published(TODAY, "NIFTY", session=s) == ("ok", "published")
    assert any("nsearchives" in u for u in s.urls)
    ans, detail = bhav.bhav_published(TODAY, "NIFTY", session=Session(404))
    assert ans == "not_published" and "NSE" in detail and "404" in detail
    s = Session(200, b"<html>BSE home page</html>")
    ans, detail = bhav.bhav_published(TODAY, "SENSEX", session=s)
    assert ans == "not_published" and "BSE" in detail and all("bseindia" in u for u in s.urls)


def test_bhav_published_no_answer_403_and_timeout(monkeypatch):
    ans, detail = bhav.bhav_published(TODAY, "NIFTY", session=Session(403), sleep=lambda s: None)
    assert (ans, detail) == ("no_answer", "HTTP 403")

    def slow(*a, **k):
        raise bhav.BhavTimeout("bhavcopy fetch timed out after 20 s")
    monkeypatch.setattr(bhav, "fetch_bhav", slow)
    assert bhav.bhav_published(TODAY, "NIFTY") == ("no_answer", "timed out after 20 s")
    # a file for another day is not "published"
    monkeypatch.setattr(bhav, "fetch_bhav", lambda *a, **k: (zip_bytes([row("IDF", "2026-10-27", day="2026-10-09")], day="2026-10-09"), "u"))
    assert bhav.bhav_published(TODAY, "NIFTY")[0] == "no_answer"


def test_bhav_published_saved_file_no_network_writes_nothing(tmp_path, monkeypatch):
    day = tmp_path / "2026-10-12"
    (day / "bhavcopy").mkdir(parents=True)
    (day / "bhavcopy" / "nifty_bhav.csv").write_text(",".join(bhav.BHAV_HEADER) + "\n", encoding="utf-8")
    monkeypatch.setattr(bhav, "fetch_bhav", lambda *a, **k: pytest.fail("no network for a saved bhavcopy"))
    before = sorted(p.relative_to(tmp_path) for p in tmp_path.rglob("*"))
    assert bhav.bhav_published(TODAY, "NIFTY", day_dir=str(day)) == ("ok", "saved")
    assert sorted(p.relative_to(tmp_path) for p in tmp_path.rglob("*")) == before
    # not published, asked over the network: still nothing written
    monkeypatch.setattr(bhav, "fetch_bhav", lambda *a, **k: (_ for _ in ()).throw(bhav.BhavNotAvailable("404")))
    assert bhav.bhav_published(TODAY, "NIFTY", day_dir=str(tmp_path / "none"))[0] == "not_published"
    assert sorted(p.relative_to(tmp_path) for p in tmp_path.rglob("*")) == before


# --- 5-10: the start routes ----------------------------------------------------------------------------

def test_kite_route_404_today_refused_nothing_left(kite_client, exchange, tmp_path):
    c, runs = kite_client
    err = error_of(kite_post(c, tmp_path))
    assert err == ("Not started: NSE has not published the F&O bhavcopy for NIFTY Mon 12 Oct 2026 yet (checked 16:00 IST). "
                   "Try again later. On an expiry evening you may switch 'Wait for the bhavcopy' OFF (rule 33).")
    assert no_day_folder(tmp_path)   # first: lock_free itself makes the index folder for its lock
    assert runs == [] and JOB["state"] == "idle" and lock_free(tmp_path)
    assert exchange["calls"] == [(TODAY, "NIFTY", bhav.GATE_BUDGET)]


def test_kite_route_no_answer_message(kite_client, exchange, tmp_path):
    c, runs = kite_client
    exchange["answers"][TODAY] = bhav.BhavError("Could not download the bhavcopy (HTTP 403). Download it in a browser "
                                                 "from x and pass it with --bhav-file.")
    err = error_of(kite_post(c, tmp_path))
    assert err == ("Not started: NSE did not answer the bhavcopy check for NIFTY Mon 12 Oct 2026 (HTTP 403, checked "
                   "16:00 IST). This is not 'not published'. Try again, or switch OFF.")
    assert runs == [] and JOB["state"] == "idle" and lock_free(tmp_path)


class FakeDhan:
    def __init__(self, token):
        self.token = token

    def profile(self):
        return {"user_id": "1000000001", "data_plan": "Active"}


def test_dhan_route_sensex_404_says_bse(monkeypatch, exchange, tmp_path):
    env = {"DHAN_CLIENT_ID": "1000000001", "DHAN_ACCESS_TOKEN": "T", "DHAN_TOKEN_EXPIRY": "2099-01-01T09:00:00"}
    monkeypatch.setattr(dhan, "load_env", lambda: dict(env))
    monkeypatch.setattr(dhan, "save_env", lambda updates: None)
    monkeypatch.setattr(dhan, "dhan_credentials", lambda: ("1000000001", "T"))
    monkeypatch.setattr(dhan, "weekly_expiry_weekday", lambda underlying: 3)
    monkeypatch.setattr(dhan, "fno_window", lambda folder, underlying, token: (WINDOW, ""))
    monkeypatch.setattr(dhan, "DhanClient", FakeDhan)
    monkeypatch.setattr(dhan, "wait_for_bhav", lambda: True)
    monkeypatch.setattr(fno, "now_ist", lambda: AFTER)
    monkeypatch.setattr(fno, "run_daily", lambda *a, **k: pytest.fail("must not start"))
    exchange["answers"][TODAY] = bhav.BhavNotAvailable("BSE has no F&O bhavcopy for 2026-10-12 yet (no file).")
    r = app.test_client().post("/dhan/fno-start", data={"date": "2026-10-12", "speed": "4", "folder": str(tmp_path),
                                                       "underlying": "SENSEX"})
    err = error_of(r)
    assert err.startswith("Not started: BSE has not published the F&O bhavcopy for SENSEX Mon 12 Oct 2026 yet")
    from backfill.job import slot
    assert no_day_folder(tmp_path)
    assert slot("dhan")["state"] == "idle" and lock_free(tmp_path, "SENSEX", "dhan")
    assert exchange["calls"][0][1] == "SENSEX"


def test_switch_off_starts_and_trim_falls_back(kite_client, exchange, tmp_path, fake_kite, monkeypatch):  # noqa: F811
    c, runs = kite_client
    loc = kite_post(c, tmp_path, wait_bhav="0").headers["Location"]
    assert "error" not in loc and [n for n, *_ in runs] == ["run_daily"]
    assert JOB["wait_bhav"] is False and exchange["calls"] == []          # OFF: NSE is not asked before the start
    with JOB_LOCK:
        JOB["state"] = "idle"
    # the run itself with the switch OFF: exactly today's behaviour, trim FALLBACK with the full list
    monkeypatch.setattr(fno, "run_daily", fno.download_day)
    monkeypatch.setattr(config, "trim_to_bhav", lambda: True)
    assert job_begin(**fno.job_fields("NIFTY", TODAY, str(tmp_path), 1000, wait_bhav=False))
    assert fno.download_day("key", "tok", TODAY, str(tmp_path), 1000, log=lambda m: None) == "finished_failures"
    root = tmp_path / "NIFTY_FnO_1min"
    (day,) = [d for d in root.iterdir() if d.is_dir()]
    log = (day / "run.log").read_text(encoding="utf-8")
    assert "Wait for the bhavcopy: OFF" in log and "Contracts: full list (bhavcopy not available" in log
    assert (day / "summary.csv").read_text(encoding="utf-8").splitlines()[1].endswith(",FALLBACK")


def test_missing_and_range_ask_only_gate_days(kite_client, exchange, tmp_path, monkeypatch):
    c, runs = kite_client
    # 10 Oct would be a 404 (a past day: a weekend / holiday), never asked; today is published -> the range starts
    exchange["answers"][TODAY] = zip_bytes([row("IDF", "2026-10-27")])
    r = kite_post(c, tmp_path, date=None, date_from="2026-10-10", date_to="2026-10-12")
    assert "error" not in r.headers["Location"] and [n for n, *_ in runs] == ["run_missing"]
    assert [d for d, *_ in exchange["calls"]] == [TODAY]
    with JOB_LOCK:
        JOB["state"] = "idle"
    # today not published: "Download all missing days" is refused whole, naming today (Q4)
    del exchange["answers"][TODAY]
    monkeypatch.setattr(fno, "missing_dates", lambda *a, **k: [date(2026, 10, 9), TODAY])
    err = error_of(kite_post(c, tmp_path, date=None, missing="1"))
    assert err.startswith("Not started: NSE has not published the F&O bhavcopy for NIFTY Mon 12 Oct 2026")
    assert len(runs) == 1
    # Q5: yesterday is asked only before 09:00 IST; today only from 15:40 IST
    days = [date(2026, 10, 11), TODAY]
    assert fno.gate_days(days, datetime(2026, 10, 12, 8, 30, tzinfo=IST)) == [date(2026, 10, 11)]
    assert fno.gate_days(days, datetime(2026, 10, 12, 12, 0, tzinfo=IST)) == []
    assert fno.gate_days(days, AFTER) == [TODAY]
    assert fno.gate_days([date(2026, 10, 9)], AFTER) == []


def test_refetch_is_gated(kite_client, exchange, tmp_path):
    c, runs = kite_client
    day = tmp_path / "NIFTY_FnO_1min" / "2026-10-12"
    day.mkdir(parents=True)
    (day / "summary.csv").write_text("x\n", encoding="utf-8")
    err = error_of(kite_post(c, tmp_path, refetch="1", keep_zero="1"))
    assert err.startswith("Not started: NSE has not published") and runs == [] and lock_free(tmp_path)


# --- 11-12: the CLI and the safety net ---------------------------------------------------------------

def test_cli_require_bhav(monkeypatch, exchange, tmp_path):
    monkeypatch.setattr(fno, "now_ist", lambda: AFTER)
    monkeypatch.setattr(nifty_daily, "load_env", lambda: {"KITE_API_KEY": "k", "KITE_ACCESS_TOKEN": "t"})
    monkeypatch.setattr(nifty_daily, "keep_zero_volume", lambda: False)
    monkeypatch.setattr(nifty_daily, "weekly_expiry_weekday", lambda underlying="NIFTY": 1)
    monkeypatch.setattr(nifty_daily, "sign_in", lambda source: pytest.fail("no Kite / Dhan call when refused"))
    assert nifty_daily.main(["2026-10-12", "--folder", str(tmp_path), "--require-bhav"]) == 1
    assert no_day_folder(tmp_path)
    assert lock_free(tmp_path)
    # the default comes from the setting
    monkeypatch.setattr(nifty_daily, "wait_for_bhav", lambda: True)
    assert nifty_daily.main(["--missing", "--folder", str(tmp_path)]) == 1
    # --no-require-bhav: started as before, NSE not asked
    exchange["calls"].clear()
    monkeypatch.setattr(nifty_daily, "sign_in", lambda source: ("k", "t", {}, 0))
    seen = []
    monkeypatch.setattr(nifty_daily, "run_daily", lambda *a, **k: seen.append(a[2]) or "finished")
    assert nifty_daily.main(["2026-10-12", "--folder", str(tmp_path), "--no-require-bhav"]) == 0
    assert seen == [TODAY] and exchange["calls"] == [] and JOB["wait_bhav"] is False


def test_download_day_safety_net(exchange, tmp_path, fake_kite):  # noqa: F811
    assert job_begin(**fno.job_fields("NIFTY", TODAY, str(tmp_path), 1000, wait_bhav=True))
    lines = []
    assert fno.run_daily("key", "tok", TODAY, str(tmp_path), 1000, log=lines.append) == "no_bhav"
    root = tmp_path / "NIFTY_FnO_1min"
    assert [p.name for p in root.iterdir()] == [fno.EXPIRIES_FILE]      # only the expiry history, no day folder
    assert fake_kite.calls == [] and JOB["state"] == "stopped"
    assert JOB["message"].startswith("Not started: NSE has not published the F&O bhavcopy for NIFTY Mon 12 Oct 2026")
    # published: the same start runs, and run.log says the switch was ON
    exchange["answers"][TODAY] = zip_bytes([row("IDF", "2026-10-27")])
    assert job_begin(**fno.job_fields("NIFTY", TODAY, str(tmp_path), 1000, wait_bhav=True))
    assert fno.run_daily("key", "tok", TODAY, str(tmp_path), 1000, log=lambda m: None).startswith("finished")
    (day,) = [d for d in root.iterdir() if d.is_dir()]
    assert "Wait for the bhavcopy: ON" in (day / "run.log").read_text(encoding="utf-8")


# --- 23-24: after the checker-data STOP: run_missing's result, and D253 (no answer in the second check warns) -------

def test_run_missing_day_refused_ends_no_bhav(exchange, tmp_path, fake_kite):  # noqa: F811
    assert job_begin(**fno.job_fields("NIFTY", TODAY, str(tmp_path), 1000, wait_bhav=True))
    lines = []
    assert fno.run_missing("key", "tok", str(tmp_path), 1000, log=lines.append, dates=[TODAY]) == "no_bhav"
    root = tmp_path / "NIFTY_FnO_1min"
    assert not [d for d in root.iterdir() if d.is_dir()]                  # no day folder
    assert "not started (bhavcopy not published yet): 2026-10-12" in JOB["message"]
    assert nifty_daily.EXIT.get("no_bhav", 1) == 1                       # the CLI exits 1, not "finished" (0)


def test_safety_net_no_answer_warns_and_runs(exchange, tmp_path, fake_kite):  # noqa: F811
    exchange["answers"][TODAY] = bhav.BhavError("Could not download the bhavcopy (HTTP 403). Download it in a browser "
                                                 "from x and pass it with --bhav-file.")
    assert job_begin(**fno.job_fields("NIFTY", TODAY, str(tmp_path), 1000, wait_bhav=True))
    assert fno.run_daily("key", "tok", TODAY, str(tmp_path), 1000, log=lambda m: None).startswith("finished")
    (day,) = [d for d in (tmp_path / "NIFTY_FnO_1min").iterdir() if d.is_dir()]
    log = (day / "run.log").read_text(encoding="utf-8")
    assert "Wait for the bhavcopy: ON" in log
    assert ("Wait for the bhavcopy: NSE did not answer the second check for NIFTY Mon 12 Oct 2026 (HTTP 403, checked "
            "16:00 IST); the start check had passed, so the day runs.") in log
