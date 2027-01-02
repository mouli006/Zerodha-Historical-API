"""The "known gap" mark for an F&O day whose missing contracts the broker does not have (backfill/bhav_review.py
known_gap_refusal / review(known_gap=True) / marks / records, nifty_bhav.py --known-gap, POST /fno/bhav-review
action=known_gap). Synthetic days in tmp_path with a real bhav_compare.csv, an instrument list, progress.sqlite
(made with fno.open_db) and run.log; the clock is fixed and the network blocked."""
import builtins
import csv
import json
import os
import sqlite3
from datetime import date, datetime

import pytest

import dashboard
import nifty_bhav
from app import app
from backfill import bhav, bhav_review, fno, fno_publish
from backfill.job import JOB, JOB_LOCK
from test_bhav import kite_file, row
from test_fno_store import make_day, tree

IST = fno.IST
RUN_DATE = date(2026, 12, 30)
DAY = RUN_DATE.isoformat()
NOW = datetime(2027, 1, 2, 18, 0, tzinfo=IST)
EXPIRED = "NIFTY2500031DEC26CE"       # expiry 2026-12-31: expired on NOW
EXPIRED2 = "NIFTY2600031DEC26CE"      # another expired contract
LIVE = "NIFTY2700027JAN27CE"          # expiry 2027-01-27: still live
TODAY = "NIFTY2700002JAN27CE"         # expiry 2027-01-02: live (today)
SYM = {EXPIRED: "NIFTY27FEB25000CE", LIVE: "NIFTY27JAN27000CE", TODAY: "NIFTY02JAN27000CE"}
COUNTS = {"missing": 0, "extra": 0, "zero_volume": 0, "volume_diffs": 0, "oi_diffs": 0, "price_diffs": 0,
          "bad_names": 0, "bhav_traded": 10, "kite_files": 10, "liquid_missing": 0, "liquid_diffs": 0,
          "liquid_volume_diffs": 0, "far_problems": 0, "red_volume_diffs": 0}
GAP_COUNTS = {**COUNTS, "missing": 1, "liquid_missing": 1}


@pytest.fixture(autouse=True)
def setup(monkeypatch):
    class Blocked:
        def __init__(self, *a, **kw):
            raise AssertionError("network used")
    monkeypatch.setattr(bhav.requests, "Session", Blocked)
    monkeypatch.setattr(fno, "now_ist", lambda: NOW)


def inst(symbol, name, underlying="NIFTY", token="1"):
    """An instrument list row for our contract name, carrying the broker's trading symbol."""
    expiry, kind, strike = bhav.parse_name(name, underlying)
    return {"instrument_token": token, "tradingsymbol": symbol, "name": underlying, "expiry": expiry.isoformat(),
            "strike": strike if kind != "FUT" else 0.0, "instrument_type": kind}


def build(base, missing=(EXPIRED,), underlying="NIFTY", source="kite", symbols=None, instrument_rows=None,
          lists=None, future_vol=3, day=DAY):
    """A saved day in base: a future with a file and a bhavcopy row, each name in missing traded in the bhavcopy
    with no file (MISSING_IN_KITE), a real check (bhav_compare.csv, bhav_check.json), an instrument list and
    run.log. Returns the day folder."""
    run_date = date.fromisoformat(day)
    d = os.path.join(fno.fno_root(str(base), underlying, source), day)
    os.makedirs(os.path.join(d, "bhavcopy"), exist_ok=True)
    lot = 50 if underlying == "NIFTY" else 20
    fut_exp = date(2027, 1, 27)
    price = 22600 if underlying == "NIFTY" else 75000
    fut = fno.contract_name("FUT", fut_exp, None, underlying)
    kite_file(d, fut, [float(price)], vol=3 * lot, oi_last=1000)
    bhav_rows = [row("IDF", fut_exp.isoformat(), vol=future_vol, last=price, oi=1000, sym=underlying, lot=lot, day=day)]
    symbols = symbols or {}
    rows = []
    for i, name in enumerate(missing):
        expiry, kind, strike = bhav.parse_name(name, underlying)
        if kind == "FUT":
            bhav_rows.append(row("IDF", expiry.isoformat(), vol=1, last=100, oi=100, sym=underlying, lot=lot, day=day))
        else:
            bhav_rows.append(row("IDO", expiry.isoformat(), f"{strike:.2f}", kind, vol=1, last=10, oi=100,
                                 sym=underlying, lot=lot, day=day))
        rows.append(inst(symbols.get(name, f"KITE-SYM-{i}"), name, underlying, token=str(100 + i)))
    fno.write_csv(os.path.join(d, "bhavcopy", f"{underlying.lower()}_bhav.csv"), bhav.BHAV_HEADER, bhav_rows)
    fno.write_csv(os.path.join(d, "summary.csv"), fno.SUMMARY_COLUMNS,
                  [{**fno.blank_row(), "Expiry": fut_exp.isoformat(), "Bucket": "Current month",
                    "Keep_zero_volume": "ON", "Trim_to_bhav": "OFF"}])
    if instrument_rows is not None:
        rows = instrument_rows
    lists = lists if lists is not None else {f"instruments_{fno.exchange_of(underlying, source)}.csv": rows}
    for filename, items in lists.items():
        fno.write_csv(os.path.join(d, filename),
                      ["instrument_token", "tradingsymbol", "name", "expiry", "strike", "instrument_type"], items)
    with open(os.path.join(d, "run.log"), "w", encoding="utf-8"):
        pass
    bhav.check_saved(d, run_date, underlying, log=lambda m: None)
    return d


def progress(base, rows, run):
    """Write chunks rows into base/progress.sqlite (fno.open_db): rows is [(symbol, status, reason, updated[,
    tries])]."""
    db = fno.open_db(str(base))
    try:
        for r in rows:
            symbol, status, reason, updated = r[:4]
            tries = r[4] if len(r) > 4 else 1
            db.execute("INSERT INTO chunks (run, symbol, token, chunk_from, chunk_to, status, tries, error, updated, "
                       "reason) VALUES (?, ?, 1, 'from', 'to', ?, ?, NULL, ?, ?)",
                       (run, symbol, status, tries, updated, reason))
        db.commit()
    finally:
        db.close()


def make(base, missing=(EXPIRED,), underlying="NIFTY", source="kite", symbols=None, rows=None, lists=None,
         instrument_rows=None, future_vol=3, day=DAY, db=True, updated="2026-12-30T23:50:00", run=None):
    """build() plus progress.sqlite with one DONE / NO_CANDLES row per missing contract (symbol -> its broker
    symbol), unless rows or run are given (rows=[] writes no row; db=False writes no database)."""
    run_date = date.fromisoformat(day)
    symbols = symbols if symbols is not None else {n: SYM.get(n, f"KITE-SYM-{i}") for i, n in enumerate(missing)}
    d = build(base, missing, underlying, source, symbols, instrument_rows, lists, future_vol, day)
    if db:
        run = run or fno.run_key(underlying, run_date, source)
        if rows is None:
            rows = [(symbols[n], "DONE", "NO_CANDLES", updated) for n in missing if n in symbols]
        progress(base, rows, run)
    return d


def rd_line(d, contract, started, day=DAY, broker="Kite"):
    """Append a re-download line to the day's run.log in the format fno.redownload_contract writes (via
    bhav.log_line)."""
    with open(os.path.join(d, "run.log"), "a", encoding="utf-8") as f:
        f.write(f"2027-01-02 18:00:00 === Re-download of {contract} for {day} ({broker}), started {started} IST, "
                "keep zero-volume contracts OFF\n")


def day_entry(base, underlying="NIFTY", source="kite", day=DAY):
    return bhav_review.find_day(str(base), underlying, source, date.fromisoformat(day))


def refuse(base, underlying="NIFTY", source="kite", day=DAY):
    return bhav_review.known_gap_refusal(str(base), underlying, source, day_entry(base, underlying, source, day))


def status(base, underlying="NIFTY", source="kite"):
    days = bhav.list_days(str(base), underlying, source)
    return bhav_review.banners(days, fno.today_ist(), bhav_review.load_events(str(base), underlying, source))


def marks(base, underlying="NIFTY", source="kite"):
    return bhav_review.marks(str(base), underlying, source, fno.today_ist())


def sidecar(base, underlying="NIFTY", source="kite"):
    return bhav_review.sidecar_path(str(base), underlying, source)


# --- the rule: expired and live contracts ---------------------------------------------------------

def test_expired_no_candles_is_allowed(tmp_path):
    make(tmp_path, missing=[EXPIRED])
    d = day_entry(tmp_path)
    assert d["status"] == "diffs" and d["severity"] == "major" and d["counts"]["missing"] == 1
    assert refuse(tmp_path) == ([EXPIRED], "")
    assert status(tmp_path)["check"] == [DAY]
    msg, err = bhav_review.review(str(tmp_path), "NIFTY", "kite", RUN_DATE, "Kite has no candles", known_gap=True)
    assert err == "" and "marked as a known gap" in msg and EXPIRED in msg
    assert bhav_review.load_events(str(tmp_path), "NIFTY", "kite") == [{
        "kind": "review", "date": DAY, "folder": DAY, "at": "2027-01-02 18:00:00 IST", "note": "Kite has no candles",
        "severity": "major", "checked_at": d.get("checked_at", ""), "fingerprint": d["counts"], "known_gap": [EXPIRED]}]
    assert status(tmp_path) == {"check": [], "minor": [], "pending_old": []}
    after = day_entry(tmp_path)
    assert after["severity"] == "major" and after["counts"]["missing"] == 1 and after["status"] == "diffs"
    m = marks(tmp_path)
    assert m["days"][DAY]["review"] == "active" and m["days"][DAY]["known_gap"] == [EXPIRED]
    assert m["days"][DAY]["review_note"] == "Kite has no candles"


def test_live_without_redownload_line_is_refused(tmp_path):
    make(tmp_path, missing=[LIVE])
    names, why = refuse(tmp_path)
    assert names == [] and LIVE in why and "still live" in why and "re-download it first" in why
    msg, err = bhav_review.review(str(tmp_path), "NIFTY", "kite", RUN_DATE, known_gap=True)
    assert msg == "" and LIVE in err and "still live" in err
    assert not os.path.exists(sidecar(tmp_path))
    assert status(tmp_path)["check"] == [DAY]


def test_live_with_redownload_line_updated_same_second_is_allowed(tmp_path):
    d = make(tmp_path, missing=[LIVE], updated="2027-01-02T10:00:00")
    rd_line(d, LIVE, "2027-01-02 10:00:00")
    assert refuse(tmp_path) == ([LIVE], "")
    msg, err = bhav_review.review(str(tmp_path), "NIFTY", "kite", RUN_DATE, known_gap=True)
    assert err == "" and "marked as a known gap" in msg and LIVE in msg
    assert status(tmp_path) == {"check": [], "minor": [], "pending_old": []}


def test_redownload_line_later_than_the_row_is_refused(tmp_path):
    d = make(tmp_path, missing=[LIVE], updated="2027-01-02T10:00:00")
    rd_line(d, LIVE, "2027-01-02 10:00:10")            # the failed re-download wrote the line, not the row
    names, why = refuse(tmp_path)
    assert names == [] and LIVE in why and "still live" in why
    assert bhav_review.review(str(tmp_path), "NIFTY", "kite", RUN_DATE, known_gap=True)[1]
    assert not os.path.exists(sidecar(tmp_path))


def test_tries_is_not_proof(tmp_path):
    make(tmp_path, missing=[LIVE], rows=[(SYM[LIVE], "DONE", "NO_CANDLES", "2027-01-02T10:00:00", 2)])
    names, why = refuse(tmp_path)
    assert names == [] and LIVE in why and "still live" in why and "re-download it first" in why


def test_expiry_today_counts_as_live(tmp_path):
    d = make(tmp_path, missing=[TODAY], updated="2027-01-02T10:00:00")
    assert bhav.parse_name(TODAY, "NIFTY")[0] == fno.today_ist()
    names, why = refuse(tmp_path)
    assert names == [] and TODAY in why and "still live" in why
    rd_line(d, TODAY, "2027-01-02 10:00:00")
    assert refuse(tmp_path) == ([TODAY], "")


def test_longer_name_in_a_redownload_line_does_not_count(tmp_path):
    d = make(tmp_path, missing=[LIVE], updated="2027-01-02T10:00:00")
    rd_line(d, LIVE + "X", "2027-01-02 10:00:00")
    rd_line(d, "X" + LIVE, "2027-01-02 10:00:00")
    names, why = refuse(tmp_path)
    assert names == [] and LIVE in why and "still live" in why


def test_redownload_line_for_another_day_or_without_a_start_time_does_not_count(tmp_path):
    d = make(tmp_path, missing=[LIVE], updated="2027-01-02T10:00:00")
    rd_line(d, LIVE, "2027-01-02 10:00:00", day="2026-12-29")
    with open(os.path.join(d, "run.log"), "a", encoding="utf-8") as f:
        f.write(f"2027-01-02 18:00:00 === Re-download of {LIVE} for {DAY} (Kite), no start time here\n")
    names, why = refuse(tmp_path)
    assert names == [] and LIVE in why and "still live" in why


# --- the first contract that fails decides ---------------------------------------------------------

def test_two_missing_one_proven_one_not_refused_and_nothing_written(tmp_path):
    d = make(tmp_path, missing=[EXPIRED, LIVE])      # EXPIRED comes first in bhav_compare.csv and is proven
    assert fno.missing_in_kite(d) == [EXPIRED, LIVE]
    names, why = refuse(tmp_path)
    assert names == [] and LIVE in why and "still live" in why and EXPIRED not in why
    msg, err = bhav_review.review(str(tmp_path), "NIFTY", "kite", RUN_DATE, known_gap=True)
    assert msg == "" and LIVE in err
    assert not os.path.exists(sidecar(tmp_path))
    assert status(tmp_path)["check"] == [DAY]
    # proven the second one too: now both pass
    rd_line(d, LIVE, "2027-01-02 10:00:00")
    make_rows_updated = "2027-01-02T10:00:00"
    os.remove(os.path.join(str(tmp_path), "progress.sqlite"))
    progress(tmp_path, [(SYM[EXPIRED], "DONE", "NO_CANDLES", make_rows_updated),
                        (SYM[LIVE], "DONE", "NO_CANDLES", make_rows_updated)],
             fno.run_key("NIFTY", RUN_DATE, "kite"))
    assert refuse(tmp_path) == ([EXPIRED, LIVE], "")


# --- the stored broker record ---------------------------------------------------------------------

@pytest.mark.parametrize("st, reason, words", [
    ("FAILED", None, "FAILED"),
    ("PENDING", None, "PENDING"),
    ("FAILED", "NO_CANDLES", "FAILED"),
    ("PENDING", "NO_CANDLES", "PENDING"),
    ("DONE", None, "no reason"),
    ("DONE", "ZERO_VOLUME", "ZERO_VOLUME"),
])
def test_a_record_that_is_not_done_no_candles_is_refused(tmp_path, st, reason, words):
    make(tmp_path, missing=[EXPIRED], rows=[(SYM[EXPIRED], st, reason, "2026-12-30T23:50:00")])
    names, why = refuse(tmp_path)
    assert names == [] and EXPIRED in why and words in why
    assert bhav_review.review(str(tmp_path), "NIFTY", "kite", RUN_DATE, known_gap=True)[1]
    assert not os.path.exists(sidecar(tmp_path))


def test_contract_in_no_instrument_list_is_refused(tmp_path):
    make(tmp_path, missing=[EXPIRED], lists={f"instruments_{fno.exchange_of('NIFTY', 'kite')}.csv": []})
    names, why = refuse(tmp_path)
    assert names == [] and EXPIRED in why and "there is no record that it was asked" in why
    assert not os.path.exists(sidecar(tmp_path))


def test_no_row_for_the_symbol_is_refused(tmp_path):
    make(tmp_path, missing=[EXPIRED], rows=[])
    names, why = refuse(tmp_path)
    assert names == [] and EXPIRED in why and "there is no record that it was asked" in why


def test_no_progress_database_is_refused_and_none_is_created(tmp_path):
    make(tmp_path, missing=[EXPIRED], db=False)
    assert not os.path.exists(os.path.join(str(tmp_path), "progress.sqlite"))
    names, why = refuse(tmp_path)
    assert names == [] and EXPIRED in why and "there is no record that it was asked" in why
    assert not os.path.exists(os.path.join(str(tmp_path), "progress.sqlite"))
    assert bhav_review.review(str(tmp_path), "NIFTY", "kite", RUN_DATE, known_gap=True)[1]
    assert not os.path.exists(os.path.join(str(tmp_path), "progress.sqlite"))
    assert not os.path.exists(sidecar(tmp_path))


def test_progress_database_without_the_chunks_table_is_a_refusal(tmp_path):
    make(tmp_path, missing=[EXPIRED], db=False)
    con = sqlite3.connect(os.path.join(str(tmp_path), "progress.sqlite"))
    con.execute("CREATE TABLE something_else (x TEXT)")
    con.commit()
    con.close()
    names, why = refuse(tmp_path)
    assert names == [] and EXPIRED in why and "there is no record that it was asked" in why
    assert not os.path.exists(sidecar(tmp_path))


def test_instrument_row_must_have_the_underlyings_name_column(tmp_path):
    # the same type, expiry and strike but the name column is another underlying: never matched
    other = inst(SYM[EXPIRED], EXPIRED, underlying="NIFTY")
    other["name"] = "SENSEX"
    make(tmp_path, missing=[EXPIRED], lists={f"instruments_{fno.exchange_of('NIFTY', 'kite')}.csv": [other]})
    names, why = refuse(tmp_path)
    assert names == [] and EXPIRED in why and "there is no record that it was asked" in why


def test_no_bhav_compare_csv_is_refused(tmp_path):
    d = make(tmp_path, missing=[EXPIRED])
    os.remove(os.path.join(d, "bhavcopy", "bhav_compare.csv"))
    names, why = refuse(tmp_path)
    assert names == [] and "check the day again first" in why


def test_missing_count_that_does_not_fit_the_names_is_refused(tmp_path):
    d = make(tmp_path, missing=[EXPIRED])
    path = os.path.join(d, "bhavcopy", "bhav_check.json")
    with open(path, encoding="utf-8") as f:
        check = json.load(f)
    check["counts"]["missing"] = 2
    with open(path, "w", encoding="utf-8") as f:
        json.dump(check, f)
    names, why = refuse(tmp_path)
    assert names == [] and "check the day again first" in why
    assert bhav_review.review(str(tmp_path), "NIFTY", "kite", RUN_DATE, known_gap=True)[1]
    assert not os.path.exists(sidecar(tmp_path))
    # the other way: two names in bhav_compare.csv, the stored count says one
    other = tmp_path / "two"
    d2 = make(other, missing=[EXPIRED, EXPIRED2])
    path = os.path.join(d2, "bhavcopy", "bhav_check.json")
    with open(path, encoding="utf-8") as f:
        check = json.load(f)
    check["counts"]["missing"] = 1
    with open(path, "w", encoding="utf-8") as f:
        json.dump(check, f)
    names, why = refuse(other)
    assert names == [] and "check the day again first" in why


@pytest.mark.parametrize("which", ["other_day", "other_underlying", "other_source"])
def test_a_row_of_another_run_does_not_count(tmp_path, which):
    run = {"other_day": fno.run_key("NIFTY", date(2026, 12, 31), "kite"),
           "other_underlying": fno.run_key("SENSEX", RUN_DATE, "kite"),
           "other_source": fno.run_key("NIFTY", RUN_DATE, "dhan")}[which]
    assert run != fno.run_key("NIFTY", RUN_DATE, "kite")
    make(tmp_path, missing=[EXPIRED], rows=[(SYM[EXPIRED], "DONE", "NO_CANDLES", "2026-12-30T23:50:00")], run=run)
    names, why = refuse(tmp_path)
    assert names == [] and EXPIRED in why and "there is no record that it was asked" in why


def test_contract_only_in_a_later_fetched_list_is_found(tmp_path):
    make(tmp_path, missing=[EXPIRED], lists={
        "instruments_NFO.csv": [],
        "instruments_NFO_fetched_2027-01-02.csv": [inst(SYM[EXPIRED], EXPIRED, token="101")]})
    assert refuse(tmp_path) == ([EXPIRED], "")
    assert bhav_review.review(str(tmp_path), "NIFTY", "kite", RUN_DATE, known_gap=True)[1] == ""


def test_each_instrument_list_is_read_once_for_all_names(tmp_path, monkeypatch):
    missing = [EXPIRED, EXPIRED2]
    symbols = {EXPIRED: "KITE-A", EXPIRED2: "KITE-B"}
    make(tmp_path, missing=missing, symbols=symbols, lists={
        "instruments_NFO.csv": [inst("KITE-A", EXPIRED)],
        "instruments_NFO_fetched_2027-01-02.csv": [inst("KITE-B", EXPIRED2)]})
    opened = []
    real_open = builtins.open

    def spy(file, *a, **kw):
        opened.append(str(file))
        return real_open(file, *a, **kw)
    monkeypatch.setattr(builtins, "open", spy)
    assert refuse(tmp_path) == (missing, "")
    assert len([p for p in opened if "instruments_" in p]) == 2, opened


def test_dhan_sensex_symbols_from_the_saved_list(tmp_path):
    name = fno.contract_name("CE", "2026-12-31", 75000, "SENSEX")
    symbol = "BSXOPT#1101172"
    d = make(tmp_path, missing=[name], underlying="SENSEX", source="dhan", symbols={name: symbol})
    assert os.path.basename(d) == DAY and "SENSEX_FnO_1min_Dhan" in d.replace("\\", "/")
    entry = day_entry(tmp_path, "SENSEX", "dhan")
    assert entry["counts"]["missing"] == 1 and entry["severity"] == "major"
    assert bhav_review.known_gap_refusal(str(tmp_path), "SENSEX", "dhan", entry) == ([name], "")
    msg, err = bhav_review.review(str(tmp_path), "SENSEX", "dhan", RUN_DATE, "", known_gap=True)
    assert err == "" and "marked as a known gap" in msg and name in msg
    assert status(tmp_path, "SENSEX", "dhan") == {"check": [], "minor": [], "pending_old": []}


# --- the day's own state ---------------------------------------------------------------------------

def test_missing_zero_ok_pending_and_not_saved_are_refused(tmp_path):
    # Missing 0 (a volume difference only)
    m0 = tmp_path / "m0"
    make(m0, missing=[], future_vol=10)
    d = day_entry(m0)
    assert d["status"] == "diffs" and d["counts"]["missing"] == 0 and d["severity"] == "major"
    assert refuse(m0) == ([], "no contract is missing; use Mark reviewed")
    assert "no contract is missing; use Mark reviewed" in bhav_review.review(str(m0), "NIFTY", "kite", RUN_DATE,
                                                                         known_gap=True)[1]
    # OK
    ok = tmp_path / "ok"
    make(ok, missing=[])
    assert day_entry(ok)["status"] == "ok"
    assert refuse(ok) == ([], "the check is OK; there is nothing to review")
    # pending
    pend = tmp_path / "pending"
    pd = os.path.join(fno.fno_root(str(pend), "NIFTY"), DAY)
    os.makedirs(pd)
    with open(os.path.join(pd, "summary.csv"), "w", encoding="utf-8") as f:
        f.write("x")
    assert day_entry(pend)["status"] == "pending"
    assert refuse(pend) == ([], "not checked against the bhavcopy yet")
    # not saved
    assert bhav_review.known_gap_refusal(str(tmp_path / "none"), "NIFTY", "kite", None) == ([], "not saved in this folder")
    assert bhav_review.known_gap_refusal(str(tmp_path / "none"), "NIFTY", "kite", {"date": DAY}) == (
        [], "not saved in this folder")
    msg, err = bhav_review.review(str(tmp_path / "none"), "NIFTY", "kite", RUN_DATE, known_gap=True)
    assert msg == "" and "not saved" in err


def recheck_with_future_volume(d, vol=10, underlying="NIFTY", run_date=RUN_DATE):
    path = os.path.join(d, "bhavcopy", f"{underlying.lower()}_bhav.csv")
    with open(path, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    for r in rows:
        if r["FinInstrmTp"] == "IDF":
            r["TtlTradgVol"] = str(vol)
    fno.write_csv(path, bhav.BHAV_HEADER, rows)
    bhav.check_saved(d, run_date, underlying, log=lambda m: None)


def test_counts_change_voids_the_mark_and_a_new_folder_supersedes_it(tmp_path):
    d = make(tmp_path, missing=[EXPIRED])
    assert bhav_review.review(str(tmp_path), "NIFTY", "kite", RUN_DATE, known_gap=True)[1] == ""
    assert status(tmp_path)["check"] == []
    recheck_with_future_volume(d)                       # the day's counts change: the mark is void, red again
    assert status(tmp_path)["check"] == [DAY]
    m = marks(tmp_path)
    assert m["days"][DAY]["review"] == "void" and m["days"][DAY]["known_gap"] == [EXPIRED] and m["reviewed"] == []
    assert bhav_review.review(str(tmp_path), "NIFTY", "kite", RUN_DATE, known_gap=True)[1] == ""
    assert status(tmp_path)["check"] == []
    new = os.path.join(os.path.dirname(d), f"{DAY}_exp-2027-01-27_withZeroVol_dl-2026-12-30_2356")
    os.rename(d, new)                                   # a new day folder: superseded, red again
    assert status(tmp_path)["check"] == [DAY]
    m = marks(tmp_path)
    assert m["days"][DAY]["review"] == "superseded" and m["days"][DAY]["known_gap"] == [EXPIRED]
    assert m["reviewed"] == []


def test_unreview_undoes_it_and_keeps_the_history(tmp_path):
    make(tmp_path, missing=[EXPIRED])
    assert bhav_review.review(str(tmp_path), "NIFTY", "kite", RUN_DATE, "first", known_gap=True)[1] == ""
    msg, err = bhav_review.unreview(str(tmp_path), "NIFTY", "kite", RUN_DATE, "stop")
    assert err == "" and "undone" in msg
    assert status(tmp_path)["check"] == [DAY]
    events = bhav_review.load_events(str(tmp_path), "NIFTY", "kite")
    assert [(e["kind"], e.get("known_gap"), e["note"]) for e in events] == [
        ("review", [EXPIRED], "first"), ("unreview", None, "stop")]
    m = marks(tmp_path)
    assert m["days"][DAY]["review"] == "undone" and "known_gap" not in m["days"][DAY]
    assert m["reviewed"] == []
    assert "no review to undo" in bhav_review.unreview(str(tmp_path), "NIFTY", "kite", RUN_DATE)[1]
    assert bhav_review.review(str(tmp_path), "NIFTY", "kite", RUN_DATE, known_gap=True)[1] == ""
    assert [e["kind"] for e in bhav_review.load_events(str(tmp_path), "NIFTY", "kite")] == [
        "review", "unreview", "review"]


def test_plain_review_still_refuses_missing_contracts(tmp_path):
    make(tmp_path, missing=[EXPIRED])
    msg, err = bhav_review.review(str(tmp_path), "NIFTY", "kite", RUN_DATE)
    assert msg == "" and "1 contract is missing in Kite's files" in err and "B10" in err
    assert "or mark it as a known gap" in err
    assert not os.path.exists(sidecar(tmp_path))
    assert status(tmp_path)["check"] == [DAY]


# --- CLI -------------------------------------------------------------------------------------------

def cli_world(tmp_path, monkeypatch, missing=(EXPIRED,)):
    base = tmp_path / "kite"
    folder = base / "with_zero_volume"
    d = make(folder, missing=missing)
    env = {"FNO_RAW_KITE": str(base), "FNO_RAW_DHAN": str(tmp_path / "dhan")}
    monkeypatch.setattr(nifty_bhav, "load_env", lambda: env)
    return folder, d


@pytest.mark.parametrize("argv", [
    ["--known-gap", DAY],
    ["--known-gap", DAY, "--underlying", "NIFTY"],
    ["--known-gap", DAY, "--source", "kite"],
    ["--known-gap", DAY, "--review", DAY, "--underlying", "NIFTY", "--source", "kite"],
    ["--known-gap", DAY, "--missing-all", "--underlying", "NIFTY", "--source", "kite"],
    ["--known-gap", DAY, "--underlying", "NIFTY", "--source", "kite", "--bhav-file", "x.zip"],
    ["--known-gap", "2026-13-01", "--underlying", "NIFTY", "--source", "kite"],
    ["--reviewed-list", "--note", "x"],
])
def test_cli_known_gap_refuses_bad_combinations(argv):
    with pytest.raises(SystemExit) as e:
        nifty_bhav.main(argv)
    assert e.value.code == 1


def test_cli_known_gap_mark_list_unreview(tmp_path, monkeypatch, capsys):
    folder, _ = cli_world(tmp_path, monkeypatch)
    base = ["--underlying", "NIFTY", "--source", "kite", "--folder", str(folder)]
    assert nifty_bhav.main(["--reviewed-list"]) == 0 and "No review or no-bhav records." in capsys.readouterr().out
    assert nifty_bhav.main(["--known-gap", DAY, "--note", "no candles", *base]) == 0
    out = capsys.readouterr().out
    assert "marked as a known gap" in out and EXPIRED in out
    assert bhav_review.load_events(str(folder), "NIFTY", "kite")[0]["known_gap"] == [EXPIRED]
    assert nifty_bhav.main(["--reviewed-list"]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert len(lines) == 1 and lines[0].split()[:5] == [DAY, "NIFTY", "kite", "review", "active"]
    assert f"known gap: {EXPIRED}" in lines[0] and "note: no candles" in lines[0]
    assert lines[0].index("known gap:") < lines[0].index("note: no candles")
    assert nifty_bhav.main(["--known-gap", DAY, *base]) == 1
    assert "already reviewed" in capsys.readouterr().err
    assert nifty_bhav.main(["--unreview", DAY, *base]) == 0
    assert "undone" in capsys.readouterr().out
    assert nifty_bhav.main(["--unreview", DAY, *base]) == 1
    capsys.readouterr()
    assert nifty_bhav.main(["--reviewed-list"]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert len(lines) == 2 and "known gap" not in lines[1]
    assert [line.split()[3:5] for line in lines] == [["review", "replaced"], ["unreview", "undone"]]


def test_cli_known_gap_refused_exit_code(tmp_path, monkeypatch, capsys):
    folder, _ = cli_world(tmp_path, monkeypatch, missing=[LIVE])
    base = ["--underlying", "NIFTY", "--source", "kite", "--folder", str(folder)]
    assert nifty_bhav.main(["--known-gap", DAY, *base]) == 1
    err = capsys.readouterr().err
    assert LIVE in err and "still live" in err and "re-download it first" in err
    assert not os.path.exists(sidecar(folder))
    assert nifty_bhav.main(["--reviewed-list"]) == 0 and "No review or no-bhav records." in capsys.readouterr().out


def test_cli_known_gap_respects_the_lock(tmp_path, monkeypatch):
    folder, _ = cli_world(tmp_path, monkeypatch)
    lock = fno.acquire_lock(str(folder), "NIFTY", "nifty_daily.py")
    try:
        assert nifty_bhav.main(["--known-gap", DAY, "--underlying", "NIFTY", "--source", "kite",
                                "--folder", str(folder)]) == 1
    finally:
        lock.release()
    assert not os.path.exists(sidecar(folder))


# --- route and page --------------------------------------------------------------------------------

@pytest.fixture
def client(monkeypatch):
    monkeypatch.setattr(dashboard, "save_env", lambda updates: None)
    with JOB_LOCK:
        JOB["state"] = "idle"
    c = app.test_client()
    with c.session_transaction() as s:
        s["access_token"] = "x"
        s["user"] = {"user_id": "AB1234", "user_name": "Demo User", "email": "", "broker": "", "login_time": ""}
    return c


def test_route_known_gap_and_page(client, tmp_path, monkeypatch):
    monkeypatch.setattr(dashboard, "load_env",
                        lambda: {"FNO_RAW_KITE": str(tmp_path / "kite"), "FNO_RAW_DHAN": str(tmp_path / "dhan")})
    make(tmp_path, missing=[EXPIRED])
    q = {"folder": str(tmp_path)}
    assert client.get("/fno/bhav-status", query_string=q).get_json()["banners"]["check"] == [DAY]
    j = client.post("/fno/bhav-review", data={**q, "date": DAY, "action": "known_gap", "note": " Kite: no candles "}).get_json()
    assert "error" not in j and "marked as a known gap" in j["message"] and EXPIRED in j["message"]
    assert client.get("/fno/bhav-status", query_string=q).get_json()["banners"]["check"] == []
    m = client.get("/fno/bhav-marks", query_string=q).get_json()
    assert m["days"][DAY]["review"] == "active" and m["days"][DAY]["known_gap"] == [EXPIRED]
    assert m["days"][DAY]["review_note"] == "Kite: no candles"
    assert "undone" in client.post("/fno/bhav-review", data={**q, "date": DAY, "action": "unreview"}).get_json()["message"]
    assert client.get("/fno/bhav-status", query_string=q).get_json()["banners"]["check"] == [DAY]
    live = tmp_path / "live"
    make(live, missing=[LIVE])
    j = client.post("/fno/bhav-review", data={"folder": str(live), "date": DAY, "action": "known_gap"}).get_json()
    assert "still live" in j["error"] and LIVE in j["error"]
    j = client.post("/fno/bhav-review", data={**q, "date": DAY, "action": "bogus"}).get_json()
    assert "known_gap" in j["error"]
    assert not os.path.exists(sidecar(live))
    html = client.get("/success").get_data(as_text=True)
    for s in ("Mark known gap",
              "Only possible when the broker returned no candles for every missing contract; the day keeps its Missing count",
              'action: "known_gap"', "Known gap (the broker has no candles for the missing contracts)",
              "known gap", "Unreview"):
        assert s in html, s


# --- marks() reads no instrument list and no database ----------------------------------------------

def test_marks_opens_no_instrument_list_and_no_database(tmp_path, monkeypatch):
    make(tmp_path, missing=[EXPIRED])
    assert bhav_review.review(str(tmp_path), "NIFTY", "kite", RUN_DATE, known_gap=True)[1] == ""
    opened = []
    real_open = builtins.open

    def spy(file, *a, **kw):
        opened.append(str(file))
        return real_open(file, *a, **kw)

    def boom(*a, **kw):
        raise AssertionError("marks() must not read an instrument list or a database")
    monkeypatch.setattr(builtins, "open", spy)
    monkeypatch.setattr(sqlite3, "connect", boom)
    monkeypatch.setattr(fno, "saved_lists", boom)
    monkeypatch.setattr(bhav_review, "known_gap_refusal", boom)
    m = marks(tmp_path)
    assert m["days"][DAY]["known_gap"] == [EXPIRED] and m["days"][DAY]["review"] == "active"
    assert opened and not any("instruments_" in p or "progress.sqlite" in p for p in opened), opened


# --- publish is unchanged ---------------------------------------------------------------------------

def test_publish_identical_with_and_without_known_gap(tmp_path):
    for name in ("a", "b"):
        raw = tmp_path / name / "kite"
        make_day(str(raw), "2026-10-07")
        make_day(str(raw), "2026-10-08", check="major", counts=GAP_COUNTS)
        make_day(str(raw), "2026-10-09", check=None)
    raw_b = str(tmp_path / "b" / "kite")
    d = next(x for x in bhav.list_days(raw_b, "NIFTY", "kite") if x["date"] == "2026-10-08")
    bhav_review.append_event(raw_b, "NIFTY", "kite", {
        "kind": "review", "date": d["date"], "folder": d["folder"], "at": "2027-01-02 18:00:00 IST", "note": "",
        "severity": d["severity"], "checked_at": d.get("checked_at", ""), "fingerprint": d["counts"],
        "known_gap": ["NIFTY2500013OCT26CE"]})
    m = bhav_review.marks(raw_b, "NIFTY", "kite", fno.today_ist())
    assert m["days"]["2026-10-08"]["review"] == "active" and m["days"]["2026-10-08"]["known_gap"] == ["NIFTY2500013OCT26CE"]
    for name in ("a", "b"):
        assert fno_publish.publish({"kite": str(tmp_path / name / "kite"), "dhan": None}, str(tmp_path / name / "bt"),
                                   ["NIFTY"], log=lambda m: None) == 0
    manifest = os.path.join("NIFTY", "publish_manifest.json")
    a, b = tree(tmp_path / "a" / "bt"), tree(tmp_path / "b" / "bt")
    assert len(a) > 3 and {k: v for k, v in a.items() if k != manifest} == {k: v for k, v in b.items() if k != manifest}

    def man(name):   # the same except the raw files' mtimes (written a moment apart)
        data = json.loads((tmp_path / name / "bt" / manifest).read_text(encoding="utf-8"))
        for entry in data["days"].values():
            for src in entry.values() if isinstance(entry, dict) else ():
                if isinstance(src, dict):
                    src.pop("newest_mtime", None)
        return data
    assert man("a") == man("b")
