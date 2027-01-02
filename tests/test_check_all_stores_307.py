"""#307: "Check all" also checks the without-zero-volume stores. bhav_review.default_stores, nifty_bhav.py
--missing-all (default both stores, each flag one store), the dashboard route both=1 and the page. Synthetic F&O days
in tmp_path; the bhavcopy fetch is stubbed, .env stubbed, no network."""
from datetime import date

import pytest

import dashboard
import nifty_bhav
from backfill import bhav, bhav_review, fno
from test_bhav_review import NOW, client, day, env_of, four, store  # noqa: F401  (fixtures: client, four)


@pytest.fixture(autouse=True)
def setup(monkeypatch):
    class Blocked:
        def __init__(self, *a, **kw):
            raise AssertionError("network used")
    monkeypatch.setattr(bhav.requests, "Session", Blocked)
    monkeypatch.setattr(fno, "now_ist", lambda: NOW)


def both_stores(tmp_path, four):
    """four (pending day 2026-10-12 in every with store) plus a pending day (2026-10-13) in every without store."""
    for u, s in bhav_review.SETS:
        day(store(tmp_path, s, "without"), "2026-10-13", None, underlying=u, source=s)
    return four


# --- default_stores ------------------------------------------------------------------------------

def test_default_stores_both_brokers_split(tmp_path):
    groups = bhav_review.default_stores(env_of(tmp_path))
    assert [v for v, _ in groups] == ["with", "without"]
    assert sum(len(sets) for _, sets in groups) == 8
    for variant, sets in groups:
        assert [(u, s) for u, s, _ in sets] == bhav_review.SETS
        assert [f for _, _, f in sets] == [store(tmp_path, s, variant) for _, s in bhav_review.SETS]


def test_default_stores_no_broker_split(tmp_path):
    groups = bhav_review.default_stores({"KITE_DATA_DIR": str(tmp_path / "data")})
    assert [v for v, _ in groups] == ["with"]
    assert len(groups[0][1]) == 4
    assert sum(len(sets) for _, sets in groups) == 4
    assert all(folder == str(tmp_path / "data") for _, _, folder in groups[0][1])


def test_default_stores_only_kite_split(tmp_path):
    env = {"FNO_RAW_KITE": str(tmp_path / "kite"), "KITE_DATA_DIR": str(tmp_path / "data")}
    groups = bhav_review.default_stores(env)
    assert [v for v, _ in groups] == ["with", "without"]
    assert len(groups[0][1]) == 4
    assert [(u, s) for u, s, _ in groups[1][1]] == [("NIFTY", "kite"), ("SENSEX", "kite")]
    assert [f for _, _, f in groups[1][1]] == [store(tmp_path, "kite", "without")] * 2
    assert [f for _, s, f in groups[0][1] if s == "dhan"] == [str(tmp_path / "data")] * 2
    assert sum(len(sets) for _, sets in groups) == 6


# --- table ---------------------------------------------------------------------------------------

def test_table_store_column_only_when_rows_have_it():
    row = {"underlying": "NIFTY", "source": "kite", "checked": 1, "still_pending": 0, "no_bhav_marked": 0,
           "failed": 0, "red": 0}
    assert bhav_review.table([row])[0].split() == [
        "Underlying", "Source", "Checked", "Still", "pending", "No-bhav", "marked", "Failed", "Red", "days"]
    assert bhav_review.table([{**row, "store": "with"}])[0].split() == [
        "Underlying", "Source", "Store", "Checked", "Still", "pending", "No-bhav", "marked", "Failed", "Red", "days"]
    assert bhav_review.table([{**row, "store": "with"}])[1].split() == ["NIFTY", "kite", "with", "1", "0", "0", "0", "0"]


# --- CLI --missing-all ---------------------------------------------------------------------------

def fake_runs(monkeypatch, results=None):
    calls = []
    results = {} if results is None else results

    def fake(d, folder, underlying, bhav_file=None, log=print, source="kite"):
        calls.append((underlying, source, folder, d))
        return results.get((underlying, source, d), "ok"), "", None
    monkeypatch.setattr(nifty_bhav, "run_bhav", fake)
    return calls, results


NO_STORE_HEADER = ["Underlying", "Source", "Checked", "Still", "pending", "No-bhav", "marked", "Failed", "Red", "days"]
STORE_HEADER = ["Underlying", "Source", "Store", "Checked", "Still", "pending", "No-bhav", "marked", "Failed", "Red",
                "days"]


def test_missing_all_default_checks_both_stores(tmp_path, four, monkeypatch, capsys):
    calls, results = fake_runs(monkeypatch)
    day(store(tmp_path, "kite", "without"), "2026-10-13", None)
    assert nifty_bhav.main(["--missing-all"]) == 0
    assert calls == [(u, s, store(tmp_path, s, "with"), date(2026, 10, 12)) for u, s in bhav_review.SETS] + [
        ("NIFTY", "kite", store(tmp_path, "kite", "without"), date(2026, 10, 13))]
    out = capsys.readouterr().out
    assert "== NIFTY kite (with zero volume): " in out
    assert "== NIFTY kite (without zero volume): " in out
    table = out[out.index("Underlying"):].splitlines()
    assert table[0].split() == STORE_HEADER
    assert [line.split() for line in table[1:]] == [
        ["NIFTY", "kite", "with", "1", "0", "0", "0", "0"],
        ["NIFTY", "dhan", "with", "1", "0", "0", "0", "0"],
        ["SENSEX", "kite", "with", "1", "0", "0", "0", "0"],
        ["SENSEX", "dhan", "with", "1", "0", "0", "0", "0"],
        ["NIFTY", "kite", "without", "1", "0", "0", "0", "0"],
        ["NIFTY", "dhan", "without", "0", "0", "0", "0", "0"],
        ["SENSEX", "kite", "without", "0", "0", "0", "0", "0"],
        ["SENSEX", "dhan", "without", "0", "0", "0", "0", "0"],
    ]
    results[("SENSEX", "dhan", date(2026, 10, 12))] = "not_available"
    assert nifty_bhav.main(["--missing-all"]) == 4
    results[("NIFTY", "kite", date(2026, 10, 13))] = "diffs"
    assert nifty_bhav.main(["--missing-all"]) == 1


def test_missing_all_each_flag_checks_one_store_only(tmp_path, four, monkeypatch, capsys):
    calls, _ = fake_runs(monkeypatch)
    day(store(tmp_path, "kite", "without"), "2026-10-13", None)
    assert nifty_bhav.main(["--missing-all", "--keep-zero-volume"]) == 0
    assert calls == [(u, s, store(tmp_path, s, "with"), date(2026, 10, 12)) for u, s in bhav_review.SETS]
    out = capsys.readouterr().out
    assert "== NIFTY kite: " in out and "(with zero volume)" not in out
    assert out[out.index("Underlying"):].splitlines()[0].split() == NO_STORE_HEADER
    calls.clear()
    assert nifty_bhav.main(["--missing-all", "--no-keep-zero-volume"]) == 0
    assert calls == [("NIFTY", "kite", store(tmp_path, "kite", "without"), date(2026, 10, 13))]
    out = capsys.readouterr().out
    assert "== NIFTY kite: " in out and "(without zero volume)" not in out
    assert out[out.index("Underlying"):].splitlines()[0].split() == NO_STORE_HEADER


def test_missing_all_busy_lock_in_with_store_does_not_stop_without(tmp_path, four, monkeypatch, capsys):
    calls, _ = fake_runs(monkeypatch)
    day(store(tmp_path, "kite", "without"), "2026-10-13", None)
    lock = fno.acquire_lock(store(tmp_path, "kite", "with"), "NIFTY", "nifty_daily.py", "kite")
    try:
        assert nifty_bhav.main(["--missing-all"]) == 1
    finally:
        lock.release()
    assert calls == [(u, s, store(tmp_path, s, "with"), date(2026, 10, 12))
                     for u, s in bhav_review.SETS if (u, s) != ("NIFTY", "kite")] + [
        ("NIFTY", "kite", store(tmp_path, "kite", "without"), date(2026, 10, 13))]
    out = capsys.readouterr().out
    rows = [line.split() for line in out[out.index("Underlying"):].splitlines()[1:]]
    assert rows[0] == ["NIFTY", "kite", "with", "0", "0", "0", "1", "0"]
    assert rows[4] == ["NIFTY", "kite", "without", "1", "0", "0", "0", "0"]


# --- dashboard route -----------------------------------------------------------------------------

def test_route_check_all_both_order_rows_worst_code_and_locks(client, tmp_path, four, monkeypatch):
    both_stores(tmp_path, four)
    calls, results = [], {}

    def fake(d, folder, underlying, bhav_file=None, log=print, source="kite"):
        calls.append((underlying, source, folder, d))
        return results.get((underlying, source, d), "ok"), "", None
    monkeypatch.setattr(bhav, "run_bhav", fake)
    results[("SENSEX", "dhan", date(2026, 10, 13))] = "not_available"
    j = client.post("/fno/bhav-check-all", data={"both": "1"}).get_json()
    assert calls == [(u, s, store(tmp_path, s, "with"), date(2026, 10, 12)) for u, s in bhav_review.SETS] + [
        (u, s, store(tmp_path, s, "without"), date(2026, 10, 13)) for u, s in bhav_review.SETS]
    assert [(r["store"], r["underlying"], r["source"]) for r in j["rows"]] == [
        ("with", u, s) for u, s in bhav_review.SETS] + [("without", u, s) for u, s in bhav_review.SETS]
    assert j["code"] == 4
    assert [r["still_pending"] for r in j["rows"]] == [0, 0, 0, 0, 0, 0, 0, 1]
    for u, s in bhav_review.SETS:
        for v in ("with", "without"):
            fno.acquire_lock(store(tmp_path, s, v), u, "t", s).release()
    calls.clear()
    results.clear()
    results[("NIFTY", "kite", date(2026, 10, 13))] = "diffs"
    j = client.post("/fno/bhav-check-all", data={"both": "1"}).get_json()
    assert j["code"] == 1
    for u, s in bhav_review.SETS:
        for v in ("with", "without"):
            fno.acquire_lock(store(tmp_path, s, v), u, "t", s).release()


def test_route_check_all_both_busy_without_lock_checks_nothing(client, tmp_path, four, monkeypatch):
    both_stores(tmp_path, four)
    calls = []

    def fake(d, folder, underlying, bhav_file=None, log=print, source="kite"):
        calls.append((underlying, source))
        return "ok", "", None
    monkeypatch.setattr(bhav, "run_bhav", fake)
    busy = fno.acquire_lock(store(tmp_path, "kite", "without"), "SENSEX", "nifty_daily.py", "kite")
    try:
        j = client.post("/fno/bhav-check-all", data={"both": "1"}).get_json()
        assert j["error"].startswith("Not run: ") and "nifty_daily.py" in j["error"]
        assert calls == []
        for u, s in bhav_review.SETS:
            for v in ("with", "without"):
                if (u, s, v) != ("SENSEX", "kite", "without"):
                    fno.acquire_lock(store(tmp_path, s, v), u, "t", s).release()
    finally:
        busy.release()


def test_route_check_all_both_unexpected_error_releases_every_lock(client, tmp_path, four, monkeypatch):
    both_stores(tmp_path, four)
    hit = []

    def boom(d, folder, underlying, bhav_file=None, log=print, source="kite"):
        hit.append((underlying, source))
        raise RuntimeError("boom")
    monkeypatch.setattr(bhav, "run_bhav", boom)
    try:
        resp = client.post("/fno/bhav-check-all", data={"both": "1"})
        assert resp.status_code == 500
    except RuntimeError:
        pass
    assert hit
    for u, s in bhav_review.SETS:
        for v in ("with", "without"):
            fno.acquire_lock(store(tmp_path, s, v), u, "t", s).release()


def test_route_check_all_both_refused_folder_keeps_the_order(client, tmp_path, four, monkeypatch):
    both_stores(tmp_path, four)
    calls = []

    def fake(d, folder, underlying, bhav_file=None, log=print, source="kite"):
        calls.append((underlying, source, folder))
        return "ok", "", None
    monkeypatch.setattr(bhav, "run_bhav", fake)
    real, bad = dashboard.check_folder, store(tmp_path, "kite", "without")
    monkeypatch.setattr(dashboard, "check_folder", lambda f: (f, "no such drive") if f == bad else real(f))
    j = client.post("/fno/bhav-check-all", data={"both": "1"}).get_json()
    assert [(r["store"], r["underlying"], r["source"], r["error"], r["checked"]) for r in j["rows"]] == [
        ("with", u, s, "", 1) for u, s in bhav_review.SETS] + [
        ("without", u, s, "no such drive" if s == "kite" else "", 0 if s == "kite" else 1) for u, s in bhav_review.SETS]
    assert j["code"] == 1 and len(calls) == 6 and bad not in {f for _, _, f in calls}


def test_route_check_all_without_both_checks_one_store_no_store_key(client, tmp_path, four, monkeypatch):
    both_stores(tmp_path, four)
    calls = []

    def fake(d, folder, underlying, bhav_file=None, log=print, source="kite"):
        calls.append((underlying, source, folder))
        return "ok", "", None
    monkeypatch.setattr(bhav, "run_bhav", fake)
    j = client.post("/fno/bhav-check-all", data={"keep_zero": "1"}).get_json()
    assert all("store" not in r for r in j["rows"])
    assert j["code"] == 0
    assert calls == [(u, s, store(tmp_path, s, "with")) for u, s in bhav_review.SETS]
    for u, s in bhav_review.SETS:
        fno.acquire_lock(store(tmp_path, s, "with"), u, "t", s).release()
    calls.clear()
    j = client.post("/fno/bhav-check-all", data={"keep_zero": "0"}).get_json()
    assert all("store" not in r for r in j["rows"])
    assert j["code"] == 0
    assert calls == [(u, s, store(tmp_path, s, "without")) for u, s in bhav_review.SETS]
    for u, s in bhav_review.SETS:
        fno.acquire_lock(store(tmp_path, s, "without"), u, "t", s).release()


# --- the page ------------------------------------------------------------------------------------

def test_page_check_four_sends_both_and_names_both_stores(client, monkeypatch):
    monkeypatch.setattr(dashboard, "load_env", lambda: {})
    html = client.get("/success").get_data(as_text=True)
    assert 'new URLSearchParams({ both: "1" })' in html
    assert "Check all pending (all four)" in html
    assert "both stores (with and without zero-volume contracts)" in html
