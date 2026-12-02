"""#259 automatic expiry dates and the expiry banner (backfill/fno_expiry.py, both pages' boot data, nifty_daily.py
--expiries). Synthetic expiries_seen.csv files in tmp_path; no network, no real .env."""
import json
import os
from datetime import date, datetime

import pytest

import config
import dashboard
import dhan
import nifty_daily
from app import app
from backfill import fno, fno_expiry
from backfill.job import JOB, JOB_LOCK

IST = fno.IST
TUE, THU = 1, 3
USUAL = {"NIFTY": TUE, "SENSEX": THU}.get
# The real lists of 2 Dec 2026 (B1 discovery, Part B1): Kite = Dhan
NIFTY = ["2026-11-03", "2026-11-09", "2026-11-17", "2026-11-23", "2026-12-01", "2026-12-08", "2026-12-15", "2026-12-22"]
SENSEX = ["2026-11-05", "2026-11-12", "2026-11-19", "2026-11-26", "2026-12-03", "2026-12-10", "2026-12-17"]


def at(y, m, d, hh=10, mm=0):
    return datetime(y, m, d, hh, mm, tzinfo=IST)


def write_seen(base, source, underlying, expiries):
    root = os.path.join(str(base), source, underlying + fno.FOLDERS[source])
    os.makedirs(root, exist_ok=True)
    with open(os.path.join(root, fno.EXPIRIES_FILE), "w", encoding="utf-8", newline="") as f:
        f.write("expiry,first_seen\n" + "".join(f"{e},2026-10-13\n" for e in expiries))


@pytest.fixture
def stores(tmp_path, monkeypatch):
    """The live stores <tmp>/kite and <tmp>/dhan, both holding the 2 Dec lists unless a test changes them."""
    monkeypatch.setattr(fno_expiry, "live_store", lambda source, env=None: os.path.join(str(tmp_path), source))
    for s in ("kite", "dhan"):
        write_seen(tmp_path, s, "NIFTY", NIFTY)
        write_seen(tmp_path, s, "SENSEX", SENSEX)
    return tmp_path


def info(now, **kw):
    return fno_expiry.page_info(now=now, weekday=USUAL, **kw)


def test_next_expiry_from_expiries_seen(stores):
    i = info(at(2026, 12, 2, 23, 16))
    nifty, sensex = i["indexes"]
    assert (nifty["underlying"], nifty["next"], nifty["kite"]) == ("NIFTY", "2026-12-08", ["2026-12-08", "2026-12-15", "2026-12-22"])
    assert (sensex["next"], sensex["next_text"]) == ("2026-12-03", "Thu 03 Dec")
    assert nifty["origin"] == {"kite": "saved", "dhan": "saved"}
    # today's live list wins and is marked "live"
    i = info(at(2026, 12, 2), live={("kite", "NIFTY"): [date(2026, 12, 8), date(2026, 12, 15)]})
    assert i["indexes"][0]["origin"] == {"kite": "live", "dhan": "saved"}


def test_kite_equal_dhan_no_warning(stores):
    i = info(at(2026, 12, 2))
    assert all(r["agree"] is True and r["mismatch"] == "" for r in i["indexes"])
    assert i["line"] == "NIFTY next expiry Tue 08 Dec · SENSEX next expiry Thu 03 Dec (Kite = Dhan)"


def test_kite_not_equal_dhan_warns(stores):
    write_seen(stores, "dhan", "NIFTY", ["2026-12-07", "2026-12-15"])
    i = info(at(2026, 12, 2))
    r = i["indexes"][0]
    assert r["agree"] is False
    assert r["mismatch"] == "NIFTY: Kite says Tue 08 Dec, Tue 15 Dec, Dhan says Mon 07 Dec, Tue 15 Dec. Check the exchange circular."
    assert i["line"].endswith("(Kite ≠ Dhan)")


def test_moved_expiry_reason(stores):
    assert fno_expiry.moved_reason(date(2026, 11, 9), TUE) == \
        "Mon 09 Nov: one day before the usual Tuesday (Tue 10 Nov), usually an exchange holiday."
    assert fno_expiry.moved_reason(date(2026, 11, 10), TUE) == ""
    assert fno_expiry.moved_reason(date(2026, 11, 11), THU).startswith("Wed 11 Nov: one day before the usual Thursday")
    assert info(at(2026, 11, 6))["indexes"][0]["reason"].startswith("Mon 09 Nov: one day before the usual Tuesday")
    assert info(at(2026, 12, 2))["indexes"][0]["reason"] == ""


def test_eve_banner_yellow_friday(stores):
    assert fno_expiry.eve(date(2026, 11, 9)) == date(2026, 11, 6)
    b = info(at(2026, 11, 6, 0, 5))["banner"]
    assert b == {"level": "yellow", "lines": [
        "⚠ NIFTY expires on Mon 09 Nov (next trading day). That evening after 15:40 download NIFTY first "
        "(Kite, then Dhan), then SENSEX (rule 33)."]}
    assert info(at(2026, 11, 5))["banner"]["lines"][0].startswith("⚠ SENSEX expires TODAY Thu 05 Nov")
    assert info(at(2026, 11, 4))["banner"]["level"] == "yellow"            # Wed 4 Nov: the eve of SENSEX Thu 5 Nov
    assert info(at(2026, 11, 2))["banner"]["lines"][0].startswith("⚠ NIFTY expires on Tue 03 Nov")   # Mon: eve of Tue
    assert info(at(2026, 10, 30))["banner"] == {"level": "", "lines": []}   # Fri 30 Oct: no expiry on the next weekday


def test_day_banner_red_until_both_stores_hold_the_day(stores):
    b = info(at(2026, 11, 9, 16, 0))["banner"]
    assert b == {"level": "red", "lines": [
        "⚠ NIFTY expires TODAY Mon 09 Nov. After 15:40 download NIFTY first (Kite, then Dhan), then SENSEX (rule 33)."]}
    day = os.path.join(str(stores), "kite", "NIFTY_FnO_1min", "2026-11-09")
    os.makedirs(day)
    open(os.path.join(day, "summary.csv"), "w").close()
    assert info(at(2026, 11, 9, 21, 0))["banner"]["level"] == "red"       # Kite only: still red
    day = os.path.join(str(stores), "dhan", "NIFTY_FnO_1min_Dhan", "2026-11-09")
    os.makedirs(day)
    assert info(at(2026, 11, 9, 21, 5))["banner"]["level"] == "red"       # a Dhan folder without summary.csv: not saved
    open(os.path.join(day, "summary.csv"), "w").close()
    assert info(at(2026, 11, 9, 21, 10))["banner"] == {"level": "", "lines": []}
    assert info(at(2026, 11, 10, 0, 1))["indexes"][0]["next"] == "2026-11-17"   # the next day it has moved on


def test_both_expire_same_day_nifty_first(stores):
    write_seen(stores, "kite", "SENSEX", ["2026-11-09", "2026-11-12"])
    write_seen(stores, "dhan", "SENSEX", ["2026-11-09", "2026-11-12"])
    assert info(at(2026, 11, 9))["banner"]["lines"] == [
        "⚠ NIFTY and SENSEX expire TODAY Mon 09 Nov. After 15:40 download NIFTY first (Kite, then Dhan), "
        "then SENSEX (Kite, then Dhan) (rule 33)."]
    assert info(at(2026, 11, 6))["banner"]["lines"][0].startswith("⚠ NIFTY and SENSEX expire on Mon 09 Nov")


def test_no_files_unknown_no_crash(tmp_path, monkeypatch):
    monkeypatch.setattr(fno_expiry, "live_store", lambda source, env=None: str(tmp_path / "none" / source))
    i = info(at(2026, 12, 2))
    assert [r["next_text"] for r in i["indexes"]] == ["unknown", "unknown"]
    assert i["line"] == "NIFTY next expiry unknown · SENSEX next expiry unknown (no saved expiry list yet)"
    assert i["banner"] == {"level": "", "lines": []} and not (tmp_path / "none").exists()
    monkeypatch.setattr(fno_expiry, "page_info", lambda **kw: 1 / 0)
    assert fno_expiry.safe_page_info()["error"].startswith("ZeroDivisionError")


def test_cli_expiries_offline(stores, monkeypatch, capsys):
    monkeypatch.setattr(fno, "now_ist", lambda: at(2026, 12, 2, 23, 16))
    monkeypatch.setattr(config, "weekly_expiry_weekday", lambda underlying="NIFTY": USUAL(underlying))
    monkeypatch.setattr(fno, "KiteConnect", lambda *a, **k: pytest.fail("no Kite call"))
    monkeypatch.setattr(nifty_daily, "DhanClient", lambda *a, **k: pytest.fail("no Dhan call"))
    monkeypatch.setattr(nifty_daily, "sign_in", lambda source: pytest.fail("no sign-in"))
    monkeypatch.setattr(nifty_daily, "acquire_lock", lambda *a, **k: pytest.fail("no lock"))
    before = sorted(p.relative_to(stores) for p in stores.rglob("*"))
    assert nifty_daily.main(["--expiries"]) == 0
    out = capsys.readouterr().out
    assert "NIFTY: next Tue 08 Dec" in out and "SENSEX: next Thu 03 Dec" in out
    assert "  Kite (saved): Tue 08 Dec, Tue 15 Dec, Tue 22 Dec" in out and "Kite = Dhan (next 2): yes" in out
    assert "Banner: !! SENSEX expires on Thu 03 Dec (next trading day)" in out
    out.encode("cp1252")                                     # a Windows console can print every line
    assert sorted(p.relative_to(stores) for p in stores.rglob("*")) == before


def boot_of(html):
    start = html.index('<script id="boot" type="application/json">') + len('<script id="boot" type="application/json">')
    return json.loads(html[start:html.index("</script>", start)])


def test_both_pages_boot_has_expiries_and_wait_switch(stores, monkeypatch, tmp_path):
    monkeypatch.setattr(fno, "now_ist", lambda: at(2026, 12, 2, 23, 16))
    monkeypatch.setattr(config, "weekly_expiry_weekday", lambda underlying="NIFTY": USUAL(underlying))
    # Kite page
    monkeypatch.setattr(dashboard, "load_env", lambda: {"KITE_ACCESS_TOKEN": "x"})
    monkeypatch.setattr(dashboard, "wait_for_bhav", lambda: True)
    c = app.test_client()
    with c.session_transaction() as s:
        s["access_token"] = "x"
        s["user"] = {"user_id": "AB1234", "user_name": "Demo", "email": "", "broker": "ZERODHA", "login_time": ""}
    html = c.get("/success").get_data(as_text=True)
    boot = boot_of(html)
    assert boot["fno"]["wait_for_bhav"] is True and "ExpiryLine" in html and "Wait for the bhavcopy before downloading" in html
    assert boot["fno"]["expiries"]["line"] == "NIFTY next expiry Tue 08 Dec · SENSEX next expiry Thu 03 Dec (Kite = Dhan)"
    assert boot["fno"]["expiries"]["banner"]["level"] == "yellow"
    # Dhan page, switch OFF in .env
    env = {"DHAN_CLIENT_ID": "1000000001", "DHAN_ACCESS_TOKEN": "T", "DHAN_TOKEN_EXPIRY": "2099-01-01T09:00:00"}
    monkeypatch.setattr(dhan, "load_env", lambda: dict(env))
    monkeypatch.setattr(dhan, "dhan_credentials", lambda: ("1000000001", "T"))
    monkeypatch.setattr(dhan, "data_dir", lambda: str(tmp_path))
    monkeypatch.setattr(dhan, "wait_for_bhav", lambda: False)
    boot = boot_of(app.test_client().get("/dhan/dashboard").get_data(as_text=True))
    assert boot["fno"]["wait_for_bhav"] is False
    assert boot["fno"]["expiries"]["indexes"][1]["next"] == "2026-12-03"
    with JOB_LOCK:
        JOB["state"] = "idle"
