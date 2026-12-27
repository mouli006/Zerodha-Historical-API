"""backfill/equity/demergers.py (demerger prices, problem P47) on small synthetic bhavcopy parquet files and a
security master / adjustments built from them in tmp_path. No network; .env is never read."""
import hashlib
import importlib.util
import math
import os
import time
from datetime import date, datetime, timedelta

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import config
from backfill.equity import adjustments as adj
from backfill.equity import demergers as dem
from backfill.equity import security_master as sm
from backfill.fno import RunLock

COLUMNS = ["date", "symbol", "series", "isin", "open", "high", "low", "close", "last", "prev_close", "volume",
           "turnover", "trades", "fin_id", "format"]
DEM_HEADER = "security_id,ex_date,symbol,action,factor,prev_close,open,evidence,purpose"
CA_HEADER = ["SYMBOL", "COMPANY NAME", "SERIES", "PURPOSE", "FACE VALUE", "EX-DATE ", "RECORD DATE",
             "BOOK CLOSURE START DATE", "BOOK CLOSURE END DATE"]
SPLIT_10 = "Face Value Split (Sub-Division) - From Rs 10/- Per Share To Rs 1/- Per Share"


def weekdays(first, n):
    out, d = [], first
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d)
        d += timedelta(days=1)
    return out


DAYS = weekdays(date(2021, 1, 4), 40)
EX = 20


@pytest.fixture(autouse=True)
def no_env(monkeypatch):
    monkeypatch.setattr(config, "load_env", lambda: {})


def row(day_index, symbol, isin, open_, close, prev, volume=10, series="EQ"):
    return {"date": DAYS[day_index], "symbol": symbol, "series": series, "isin": isin, "open": open_,
            "high": max(open_, close), "low": min(open_, close), "close": close, "last": close,
            "prev_close": prev, "volume": volume, "turnover": 1000.0, "trades": 1, "fin_id": "1",
            "format": "udiff"}


def stock(symbol, isin, before, ex_open, after, ex=EX, start=0, end=len(DAYS), volume=10):
    """Flat at `before` until ex, the move on the ex index (prev_close still `before`), flat at `after`."""
    rows = []
    for i in range(start, ex):
        rows.append(row(i, symbol, isin, before, before, before, volume))
    for i in range(ex, end):
        if i == ex:
            rows.append(row(i, symbol, isin, ex_open, after, before, volume))
        else:
            rows.append(row(i, symbol, isin, after, after, after, volume))
    return rows


def write_store(folder, rows):
    store = os.path.join(folder, "NSE_CM_bhav")
    os.makedirs(store, exist_ok=True)
    fill = [row(i, "FILLER", "INE999Z01011", 100.0, 100.0, 100.0, series="N1") for i in range(len(DAYS))]
    df = pd.DataFrame(rows + fill, columns=COLUMNS)
    for year, part in df.groupby(df["date"].map(lambda d: d.year)):
        path = os.path.join(store, f"{year}.parquet")
        pq.write_table(pa.Table.from_pandas(part.reset_index(drop=True), preserve_index=False), path)
        old = time.time() - 60
        os.utime(path, (old, old))
    return store


def write_ca(folder, rows, name="CF-CA-equities.csv"):
    path = os.path.join(folder, "adjustments", "input")
    os.makedirs(path, exist_ok=True)
    df = pd.DataFrame([[s, f"{s} LTD", "EQ", p, "10", d if isinstance(d, str) else f"{d:%d-%b-%Y}", "-", "-", "-"]
                       for s, p, d in rows], columns=CA_HEADER)
    df.to_csv(os.path.join(path, name), index=False)


def write_dem(folder, lines, header=DEM_HEADER):
    path = dem.data_copy(str(folder))
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="") as f:
        f.write("\n".join([header] + list(lines)) + "\n")
    return path


def sid_of(folder, symbol):
    sec = pd.read_csv(os.path.join(str(folder), "security_master", "securities.csv"), dtype=str)
    return sec.loc[sec["first_symbol"] == symbol, "security_id"].iloc[0]


def build(folder, rows, ca=None, dem_lines=None):
    f = str(folder)
    write_store(f, rows)
    sm.build(f, log=lambda *_: None)
    if ca is not None:
        write_ca(f, ca)
    if dem_lines is not None:
        write_dem(f, dem_lines)
    adj.build(f, log=lambda *_: None)
    return f


def good_dem_line(sid, day=DAYS[EX], symbol="DEMO", action="FACTOR", factor="1.25", prev="100", open_="80",
                  purpose="demerger"):
    return f"{sid},{day},{symbol},{action},{factor},{prev},{open_},test,{purpose}"


def hash_tree(folder):
    out = {}
    for root, _, files in os.walk(str(folder)):
        for name in files:
            path = os.path.join(root, name)
            with open(path, "rb") as fh:
                out[os.path.relpath(path, str(folder))] = hashlib.sha256(fh.read()).hexdigest()
    return out


# --- Part A: the list and its reader ----------------------------------------------------------

def test_good_list_sorted_and_types(tmp_path, monkeypatch):
    monkeypatch.setattr(dem, "REPO_COPY", str(tmp_path / "repo" / "manual_demergers.csv"))
    lines = [
        "S000002,2021-02-01,BBB,RESTART,,100,80,ev2,purpose two",
        "S000001,2021-03-01,AAA,FACTOR,1.25,200,160,ev3,purpose three",
        "S000001,2021-01-04,AAA,FACTOR,1.5,100,80,ev1,purpose one",
    ]
    write_dem(tmp_path, lines)
    df = dem.load_demergers(str(tmp_path))
    assert list(df.columns) == dem.COLUMNS
    assert list(df["security_id"]) == ["S000001", "S000001", "S000002"]
    assert list(df["ex_date"]) == [date(2021, 1, 4), date(2021, 3, 1), date(2021, 2, 1)]
    assert df["ex_date"].map(type).eq(date).all()
    assert df["factor"].iloc[0] == 1.5 and df["factor"].iloc[1] == 1.25
    assert math.isnan(df["factor"].iloc[2]) and df["factor"].dtype == float
    for c in ("security_id", "symbol", "action", "prev_close", "open", "evidence", "purpose"):
        assert df[c].iloc[0].__class__ is str
    assert list(df["action"]) == ["FACTOR", "FACTOR", "RESTART"]


def test_data_copy_wins_and_repo_fallback(tmp_path, monkeypatch):
    repo = tmp_path / "repo" / "manual_demergers.csv"
    repo.parent.mkdir(parents=True)
    repo.write_text(DEM_HEADER + "\nS000001,2021-01-04,REPO,FACTOR,2,100,50,e,p\n", encoding="utf-8")
    monkeypatch.setattr(dem, "REPO_COPY", str(repo))
    write_dem(tmp_path, ["S000001,2021-01-04,DATA,FACTOR,1.5,100,80,e,p"])
    df = dem.load_demergers(str(tmp_path))
    assert list(df["symbol"]) == ["DATA"] and df["factor"].iloc[0] == 1.5
    # without the data copy the repo copy is read
    os.remove(dem.data_copy(str(tmp_path)))
    df = dem.load_demergers(str(tmp_path))
    assert list(df["symbol"]) == ["REPO"] and df["factor"].iloc[0] == 2.0


def test_missing_file_names_path(tmp_path, monkeypatch):
    missing = tmp_path / "nope" / "manual_demergers.csv"
    monkeypatch.setattr(dem, "REPO_COPY", str(missing))
    with pytest.raises(dem.DemergersError) as e:
        dem.load_demergers(str(tmp_path / "data"))
    assert str(missing) in str(e.value)


@pytest.mark.parametrize("header,line,needle", [
    ("security_id,ex_date,symbol,action,factor,prev_close,open,evidence", "S1,2021-01-04,A,FACTOR,1.5,100,80,e",
     "missing column"),
    (DEM_HEADER, "S1,2021-13-04,A,FACTOR,1.5,100,80,e,p", "bad ex_date"),
    (DEM_HEADER, ",2021-01-04,A,FACTOR,1.5,100,80,e,p", "blank security_id"),
    (DEM_HEADER, "S1,2021-01-04,A,BAD,1.5,100,80,e,p", "unknown action"),
    (DEM_HEADER, "S1,2021-01-04,A,FACTOR,,100,80,e,p", "FACTOR needs a factor"),
    (DEM_HEADER, "S1,2021-01-04,A,FACTOR,abc,100,80,e,p", "not a number"),
    (DEM_HEADER, "S1,2021-01-04,A,FACTOR,inf,100,80,e,p", "not finite"),
    (DEM_HEADER, "S1,2021-01-04,A,FACTOR,nan,100,80,e,p", "not finite"),
    (DEM_HEADER, "S1,2021-01-04,A,FACTOR,1,100,80,e,p", "must be > 1"),
    (DEM_HEADER, "S1,2021-01-04,A,FACTOR,0.8,100,80,e,p", "must be > 1"),
    (DEM_HEADER, "S1,2021-01-04,A,RESTART,1.25,100,80,e,p", "RESTART must leave factor blank"),
])
def test_bad_rows_refused_with_file_and_line(tmp_path, monkeypatch, header, line, needle):
    monkeypatch.setattr(dem, "REPO_COPY", str(tmp_path / "no_repo.csv"))
    path = write_dem(tmp_path, [line], header=header)
    with pytest.raises(dem.DemergersError) as e:
        dem.load_demergers(str(tmp_path))
    text = str(e.value)
    assert str(path) in text
    if "missing column" not in needle:
        assert "line 2" in text
    assert needle in text


def test_duplicate_security_and_date_refused(tmp_path, monkeypatch):
    monkeypatch.setattr(dem, "REPO_COPY", str(tmp_path / "no_repo.csv"))
    path = write_dem(tmp_path, ["S1,2021-01-04,A,RESTART,,100,80,e,p", "S1,2021-01-04,A,RESTART,,100,80,e,p"])
    with pytest.raises(dem.DemergersError) as e:
        dem.load_demergers(str(tmp_path))
    text = str(e.value)
    assert str(path) in text and "line 3" in text and "line 2" in text


# --- Part B: what a backtest calls ------------------------------------------------------------

def table_of(tmp_path, lines):
    write_dem(tmp_path, lines)
    return dem.load_demergers(str(tmp_path))


def test_demerger_factor(tmp_path):
    table = table_of(tmp_path, [
        "S1,2021-01-10,A,FACTOR,1.5,100,80,e,p",
        "S2,2021-01-10,B,FACTOR,1.5,100,80,e,p",
        "S2,2021-02-10,B,FACTOR,2,100,50,e,p",
        "S3,2021-01-10,C,RESTART,,100,80,e,p",
    ])
    assert dem.demerger_factor("S1", date(2021, 1, 9), table=table) == 1.5
    assert dem.demerger_factor("S1", date(2021, 1, 10), table=table) == 1.0
    assert dem.demerger_factor("S2", date(2021, 1, 9), table=table) == 3.0
    assert dem.demerger_factor("S2", date(2021, 1, 10), table=table) == 2.0
    assert dem.demerger_factor("S2", date(2021, 2, 10), table=table) == 1.0
    assert dem.demerger_factor("OTHER", date(2021, 1, 9), table=table) == 1.0
    assert dem.demerger_factor("S3", date(2021, 1, 9), table=table) == 1.0
    # date / datetime / ISO text give the same
    a = dem.demerger_factor("S1", date(2021, 1, 9), table=table)
    b = dem.demerger_factor("S1", datetime(2021, 1, 9, 15, 30), table=table)
    c = dem.demerger_factor("S1", "2021-01-09", table=table)
    assert a == b == c == 1.5
    # without a table it reads the list from the folder
    assert dem.demerger_factor("S1", "2021-01-09", folder=str(tmp_path)) == 1.5


def test_look_back_start(tmp_path):
    table = table_of(tmp_path, [
        "S1,2021-01-10,A,RESTART,,100,80,e,p",
        "S1,2021-02-10,A,RESTART,,100,80,e,p",
        "S2,2021-01-10,A,FACTOR,1.5,100,80,e,p",
    ])
    assert dem.look_back_start("S1", date(2021, 1, 9), table=table) is None
    assert dem.look_back_start("S1", date(2021, 1, 10), table=table) == date(2021, 1, 10)
    assert dem.look_back_start("S1", date(2021, 1, 20), table=table) == date(2021, 1, 10)
    assert dem.look_back_start("S1", date(2021, 2, 10), table=table) == date(2021, 2, 10)
    assert dem.look_back_start("S1", "2021-03-01", table=table) == date(2021, 2, 10)
    assert dem.look_back_start("S2", date(2021, 3, 1), table=table) is None
    assert dem.look_back_start("NONE", date(2021, 3, 1), table=table) is None
    assert dem.look_back_start("S1", datetime(2021, 1, 10, 9, 15), folder=str(tmp_path)) == date(2021, 1, 10)


def test_adjusted_prices_factor_125(tmp_path):
    rows = stock("DEMO", "INE000001011", 100.0, 80.0, 80.0)
    build(tmp_path, rows, dem_lines=["S000001,%s,DEMO,FACTOR,1.25,100,80,e,p" % DAYS[EX]])
    hist = adj.adjusted_history("S000001", folder=str(tmp_path))
    got = dem.adjusted_prices("S000001", folder=str(tmp_path))
    assert list(got["adj_close"]) == [80.0] * len(DAYS)
    ex_pos = EX
    assert got["adj_prev_close"].iloc[ex_pos] == 80.0
    assert got["adj_close"].iloc[ex_pos] == 80.0
    assert got["demerger_factor"].iloc[ex_pos - 1] == 1.25
    assert got["demerger_factor"].iloc[ex_pos] == 1.0
    assert got["adj_volume"].equals(hist["adj_volume"])
    raw = [c for c in hist.columns if c != "adj_open" and c != "adj_high" and c != "adj_low" and c != "adj_close"
           and c != "adj_prev_close" and c != "adj_volume" and c != "factor"]
    for c in raw:
        assert got[c].equals(hist[c]), c
    assert list(got["look_back_start"]) == [None] * len(DAYS)


def test_adjusted_prices_split_same_day_and_after(tmp_path):
    # BOTH: demerger and a 1:10 split on the same day (100 -> 8, split 10, demerger 1.25)
    both = stock("BOTH", "INE000001011", 100.0, 8.0, 8.0)
    # LATER: the demerger first (100 -> 80), then a 1:10 split on day 30 (80 -> 8)
    later = stock("LATER", "INE000001029", 100.0, 80.0, 80.0)
    later = [r for r in later if r["date"] < DAYS[30]]
    later += [row(30, "LATER", "INE000001029", 8.0, 8.0, 80.0)]
    later += [row(i, "LATER", "INE000001029", 8.0, 8.0, 8.0) for i in range(31, len(DAYS))]
    rows = both + later
    ca = [("BOTH", SPLIT_10, DAYS[EX]), ("LATER", SPLIT_10, DAYS[30])]
    b = build(tmp_path, rows, ca=ca)
    ev = pd.read_csv(os.path.join(b, "adjustments", "events.csv"), dtype=str, keep_default_na=False)
    applied = ev[(ev["symbol"] == "BOTH") & (ev["applied"] == "Y")]
    assert len(applied) == 1 and float(applied["factor"].iloc[0]) == 10.0 and applied["ex_date"].iloc[0] == str(DAYS[EX])
    s_both = sid_of(tmp_path, "BOTH")
    s_later = sid_of(tmp_path, "LATER")
    write_dem(tmp_path, [f"{s_both},{DAYS[EX]},BOTH,FACTOR,1.25,100,8,e,p",
                         f"{s_later},{DAYS[EX]},LATER,FACTOR,1.25,100,80,e,p"])
    got = dem.adjusted_prices(s_both, folder=str(tmp_path))
    hist = adj.adjusted_history(s_both, folder=str(tmp_path))
    assert list(got["adj_close"]) == [8.0] * len(DAYS)
    assert got["adj_prev_close"].iloc[EX] == 8.0
    assert got["adj_volume"].equals(hist["adj_volume"])
    got_later = dem.adjusted_prices(s_later, folder=str(tmp_path))
    assert list(got_later["adj_close"]) == [8.0] * len(DAYS)
    assert got_later["adj_prev_close"].iloc[EX] == 8.0
    assert got_later["demerger_factor"].iloc[EX - 1] == 1.25
    assert got_later["demerger_factor"].iloc[EX] == 1.0


def test_adjusted_prices_restart_and_empty_and_unknown(tmp_path):
    rows = stock("RST", "INE000001011", 100.0, 80.0, 80.0)
    build(tmp_path, rows, dem_lines=["S000001,%s,RST,RESTART,,100,80,e,p" % DAYS[EX]])
    hist = adj.adjusted_history("S000001", folder=str(tmp_path))
    got = dem.adjusted_prices("S000001", folder=str(tmp_path))
    for c in ("adj_open", "adj_high", "adj_low", "adj_close", "adj_prev_close", "adj_volume"):
        assert got[c].equals(hist[c]), c
    assert list(got["demerger_factor"]) == [1.0] * len(DAYS)
    assert got["look_back_start"].iloc[EX - 1] is None
    assert got["look_back_start"].iloc[EX] == DAYS[EX]
    assert got["look_back_start"].iloc[-1] == DAYS[EX]
    empty = dem.adjusted_prices("S000001", start="2030-01-01", end="2030-01-02", folder=str(tmp_path))
    assert empty.empty
    with pytest.raises(KeyError):
        dem.adjusted_prices("S999999", folder=str(tmp_path))


# --- Part C: the check -------------------------------------------------------------------------

def test_check_clean_ok_exit_0(tmp_path):
    rows = (stock("DEMO", "INE000001011", 100.0, 80.0, 80.0)
            + stock("RST", "INE000001029", 100.0, 80.0, 80.0))
    b = build(tmp_path, rows, ca=[("NOPE", "Dividend - Rs 5 Per Share", DAYS[25])])
    s_demo, s_rst = sid_of(tmp_path, "DEMO"), sid_of(tmp_path, "RST")
    write_dem(tmp_path, [f"{s_demo},{DAYS[EX]},DEMO,FACTOR,1.25,100,80,e,p",
                         f"{s_rst},{DAYS[EX]},RST,RESTART,,100,80,e,p"])
    r = dem.check(b)
    assert r["wrong"] == [] and r["new"] == [] and r["coming"] == []
    assert r["lines"][-1].startswith("OK")
    assert "FACTOR 1, RESTART 1" in r["lines"][-1]
    assert dem.main(["check", "--folder", b]) == 0


def test_check_wrong_factor_unknown_stock_non_trading_day(tmp_path):
    rows = (stock("DEMO", "INE000001011", 100.0, 80.0, 80.0)
            + stock("NEWB", "INE000001029", 100.0, 80.0, 80.0, start=EX, ex=EX + 1))
    b = build(tmp_path, rows)
    s_demo = sid_of(tmp_path, "DEMO")
    s_newb = sid_of(tmp_path, "NEWB")
    sat = DAYS[EX] - timedelta(days=1)    # a Sunday (DAYS[EX] is a Monday)
    assert sat.weekday() == 6
    write_dem(tmp_path, [
        f"{s_demo},{DAYS[EX]},DEMO,FACTOR,1.30,100,80,e,p",           # wrong factor
        f"S999999,{DAYS[EX]},GHOST,FACTOR,1.25,100,80,e,p",           # unknown stock
        f"{s_demo},{sat},DEMO,RESTART,,100,80,e,p",                   # not a trading day
        f"{s_newb},{DAYS[EX]},NEWB,FACTOR,1.25,100,80,e,p",           # no trading day before
    ])
    r = dem.check(b)
    kinds = [w["kind"] for w in r["wrong"]]
    assert set(kinds) == {"FACTOR_MISMATCH", "NO_PREV_DAY", "NOT_TRADING_DAY", "UNKNOWN_STOCK"} and len(kinds) == 4
    assert len(r["lines"]) >= 5 and r["lines"][-1].startswith("LOOK: 4 wrong, 0 new")
    assert "FACTOR 3, RESTART 1" in r["lines"][-1]
    assert dem.main(["check", "--folder", b]) == 1
    # within 0.1% is not wrong
    write_dem(tmp_path, [f"{s_demo},{DAYS[EX]},DEMO,FACTOR,1.251,100,80,e,p"])
    r2 = dem.check(b)
    assert r2["wrong"] == [] and r2["lines"][-1].startswith("OK")


def test_check_new_demerger_scheme_threshold_and_double_once(tmp_path):
    rows = (stock("NEWD", "INE000001011", 100.0, 80.0, 80.0)
            + stock("SCHM", "INE000001029", 100.0, 99.0, 99.0)
            + stock("DBLE", "INE000001037", 100.0, 80.0, 80.0))
    ca = [
        ("NEWD", "Scheme of Arrangement - Demerger of subsidiary", DAYS[EX]),
        ("SCHM", "Scheme of Arrangement", DAYS[EX]),
        ("DBLE", "Demerger of business", DAYS[EX]),
        ("DBLE", "Scheme of Arrangement - Demerger", DAYS[EX]),
    ]
    b = build(tmp_path, rows, ca=ca)
    write_dem(tmp_path, [])    # an empty list is fine
    r = dem.check(b)
    assert r["wrong"] == []
    news = r["new"]
    assert len(news) == 2                                   # NEWD and DBLE once
    by_symbol = {n["symbol"]: n for n in news}
    assert set(by_symbol) == {"NEWD", "DBLE"}
    n = by_symbol["NEWD"]
    assert n["security_id"] == sid_of(tmp_path, "NEWD")
    assert n["day"] == DAYS[EX]
    assert n["prev_close"] == 100.0 and n["open"] == 80.0
    assert abs(n["percent"] - 0.2) < 1e-9
    assert n["suggested_factor"] == 1.25 == n["factor"]
    line = [x for x in r["lines"] if x.startswith("NEW NEWD")][0]
    assert "1.2500" in line and "prev_close 100.0000" in line and "open 80.0000" in line and "close 80.0000" in line
    assert "Scheme of Arrangement - Demerger" in line
    assert r["lines"][-1].startswith("LOOK: 0 wrong, 2 new")
    assert "FACTOR 0, RESTART 0" in r["lines"][-1]
    assert dem.main(["check", "--folder", b]) == 1
    assert all(ord(ch) < 128 for ch in "\n".join(r["lines"]))


def test_check_split_same_day_taken_out(tmp_path):
    rows = stock("SPLT", "INE000001011", 105.0, 10.0, 10.0)
    ca = [("SPLT", SPLIT_10, DAYS[EX]), ("SPLT", "Demerger of division", DAYS[EX])]
    b = build(tmp_path, rows, ca=ca)
    ev = pd.read_csv(os.path.join(b, "adjustments", "events.csv"), dtype=str, keep_default_na=False)
    hit = ev[(ev["symbol"] == "SPLT") & (ev["applied"] == "Y")]
    assert len(hit) == 1 and float(hit["factor"].iloc[0]) == 10.0
    write_dem(tmp_path, [])
    r = dem.check(b)
    assert len(r["new"]) == 1
    n = r["new"][0]
    assert n["symbol"] == "SPLT"
    assert abs(n["percent"] - abs(1 - 10 / 10.5)) < 1e-9
    assert n["suggested_factor"] == 1.05


def test_check_future_action_coming(tmp_path):
    rows = stock("FUTR", "INE000001011", 100.0, 100.0, 100.0)
    future = DAYS[-1] + timedelta(days=10)
    b = build(tmp_path, rows, ca=[("FUTR", "Demerger of a unit", future)])
    write_dem(tmp_path, [])
    r = dem.check(b)
    assert r["wrong"] == [] and r["new"] == []
    assert len(r["coming"]) == 1
    c = r["coming"][0]
    assert c["ex_date"] == future and c["symbol"] == "FUTR"
    assert c["security_id"] == sid_of(tmp_path, "FUTR")
    assert any(line.startswith(f"COMING {future}") for line in r["lines"])
    assert r["lines"][-1].startswith("OK")


def test_check_refused_lock_missing_list_and_not_built(tmp_path, monkeypatch):
    rows = stock("DEMO", "INE000001011", 100.0, 80.0, 80.0)
    b = build(tmp_path, rows)
    write_dem(tmp_path, [])
    lock = RunLock(os.path.join(b, "NSE_CM_bhav", ".lock"))
    lock.acquire("test")
    try:
        assert dem.main(["check", "--folder", b]) == 2
        with pytest.raises(dem.DemergersError):
            dem.check(b)
    finally:
        lock.release()
    lock = RunLock(os.path.join(b, "security_master", ".lock"))
    lock.acquire("test")
    try:
        assert dem.main(["check", "--folder", b]) == 2
    finally:
        lock.release()
    # missing list
    os.remove(dem.data_copy(b))
    monkeypatch.setattr(dem, "REPO_COPY", str(tmp_path / "no" / "manual_demergers.csv"))
    assert dem.main(["check", "--folder", b]) == 2
    # master / factors not built
    bare = tmp_path / "bare"
    bare.mkdir()
    write_store(str(bare), rows)
    write_dem(bare, [])
    monkeypatch.setattr(dem, "REPO_COPY", str(tmp_path / "no" / "manual_demergers.csv"))
    assert dem.main(["check", "--folder", str(bare)]) == 2


def test_check_changes_no_file(tmp_path):
    rows = (stock("DEMO", "INE000001011", 100.0, 80.0, 80.0)
            + stock("NEWD", "INE000001029", 100.0, 80.0, 80.0))
    ca = [("NEWD", "Demerger", DAYS[EX])]
    b = build(tmp_path, rows, ca=ca)
    s_demo = sid_of(tmp_path, "DEMO")
    write_dem(tmp_path, [f"{s_demo},{DAYS[EX]},DEMO,FACTOR,1.25,100,80,e,p"])
    before = hash_tree(tmp_path)
    r = dem.check(b)
    assert len(r["new"]) == 1
    after = hash_tree(tmp_path)
    assert before == after


def test_import_rules_hold():
    path = os.path.join(os.path.dirname(__file__), "test_equity_imports.py")
    spec = importlib.util.spec_from_file_location("equity_imports_rules", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    with open(dem.__file__, encoding="utf-8") as f:
        source = f.read()
    assert mod.violations(source, "backfill.equity") == []


# --- the repo list (added by the web chat, 27 Dec 2026) -----------------------------------------

def test_repo_list_is_valid_and_factors_follow_from_its_prices(tmp_path):
    df = dem.load_demergers(str(tmp_path))            # no data copy in tmp_path: the repo copy is read
    assert len(df) == 131 and list(df["action"]).count("FACTOR") == 121 and list(df["action"]).count("RESTART") == 10
    f = df[df["action"] == "FACTOR"]
    ratio = f["prev_close"].astype(float) / f["open"].astype(float) / f["factor"]
    off = f[(ratio - 1).abs() > dem.FACTOR_TOL]
    assert list(off["symbol"]) == ["AHLEAST"] and abs(ratio[off.index[0]] - 1.5) < 1e-4   # a 1:2 bonus the same day
    assert abs(dem.demerger_factor("S000007", "2023-07-19", str(tmp_path)) - 2841.85 / 2580) < 1e-6   # RELIANCE
    assert dem.demerger_factor("S000007", "2023-07-20", str(tmp_path)) == 1.0


def test_adjusted_prices_equals_the_single_lookups(tmp_path):
    rows = stock("DEMO", "INE000001011", 100.0, 80.0, 80.0)
    build(tmp_path, rows, dem_lines=[f"S000001,{DAYS[EX]},DEMO,FACTOR,1.25,100,80,e,p", f"S000001,{DAYS[9]},DEMO,RESTART,,100,100,e,p",
                                     f"S000001,{DAYS[5]},DEMO,FACTOR,2,100,100,e,p", f"S000001,{DAYS[30]},DEMO,RESTART,,80,80,e,p"])
    hist, got = adj.adjusted_history("S000001", folder=str(tmp_path)), dem.adjusted_prices("S000001", folder=str(tmp_path))
    f = [dem.demerger_factor("S000001", d, str(tmp_path)) for d in DAYS]
    assert list(got["demerger_factor"]) == f and set(f) == {2.5, 1.25, 1.0}
    assert list(got["look_back_start"]) == [dem.look_back_start("S000001", d, str(tmp_path)) for d in DAYS]
    before = [f[0]] + f[:-1]
    assert np.allclose(got["adj_prev_close"], hist["adj_prev_close"] / before) and np.allclose(got["adj_low"], hist["adj_low"] / f)
    part = dem.adjusted_prices("S000001", DAYS[6], DAYS[10], str(tmp_path))      # a part of the history = the same values
    assert np.allclose(part["adj_close"], got["adj_close"].iloc[6:11])
