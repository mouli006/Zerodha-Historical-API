"""backfill/equity/exit_values.py (exit values, #121) on small built exit lists written directly in
tmp_path. No network; .env is never read (config.load_env stubbed); the inputs are only read."""
import hashlib
import importlib.util
import os
from datetime import date

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import config
from backfill.equity import exit_values as ev
from backfill.equity import exits as ex
from backfill.locks import RunLock

LIST_HEADER = "security_id,last_date,symbol,value,why"
RULES = {
    "MERGER": "LAST_CLOSE",
    "VOLUNTARY_DELISTING": "LAST_CLOSE",
    "MOVED_TO_SME": "LAST_CLOSE",
    "RELISTED": "LAST_CLOSE",
    "LIQUIDATION": "ZERO",
    "COMPULSORY_DELISTING": "ZERO",
    "SUSPENDED": "ZERO",
    "UNKNOWN": "ZERO",
}


@pytest.fixture(autouse=True)
def no_env(monkeypatch, tmp_path):
    monkeypatch.setattr(config, "load_env", lambda: {})
    monkeypatch.setattr(ev, "REPO_COPY", str(tmp_path / "no_repo" / "manual_exit_values.csv"))


def exit_row(sid, symbol, kind="STOCK", last_date=date(2023, 1, 10), last_close=100.0, reason="MERGER", note=""):
    row = {c: "" for c in ex.EXIT_COLUMNS}
    row.update(security_id=sid, last_symbol=symbol, instrument_kind=kind, last_date=last_date,
               last_close=last_close, reason=reason, note=note)
    return row


def status_row(sid, status="EXITED", last_date=date(2023, 1, 10)):
    return {"security_id": sid, "status": status, "last_date": last_date, "days_since_last": 100,
            "listing_kind": "NEW_LISTING", "listing_note": ""}


def _put(df, path, columns):
    if df.empty:
        table = pa.table({c: pa.array([], type=pa.string()) for c in columns})
    else:
        table = pa.Table.from_pandas(df, preserve_index=False)
    pq.write_table(table, path)


def write_built(folder, rows, status=None):
    folder = str(folder)
    out = os.path.join(folder, "exits")
    os.makedirs(out, exist_ok=True)
    exs = pd.DataFrame(rows, columns=ex.EXIT_COLUMNS)
    exs["last_close"] = pd.to_numeric(exs["last_close"], errors="coerce").astype(float)
    if status is None:
        status = [status_row(r["security_id"], "EXITED", r["last_date"]) for r in rows]
    st = pd.DataFrame(status, columns=ex.STATUS_COLUMNS)
    _put(exs, os.path.join(out, "exits.parquet"), ex.EXIT_COLUMNS)
    _put(st, os.path.join(out, "status.parquet"), ex.STATUS_COLUMNS)
    pd.DataFrame({"date": ["2023-01-10"]}).to_csv(os.path.join(out, "calendar.csv"), index=False,
                                                  lineterminator="\n")
    with open(os.path.join(out, "build_info.json"), "w", encoding="utf-8") as fh:
        fh.write("{}\n")
    master = os.path.join(folder, "security_master")
    os.makedirs(master, exist_ok=True)
    pd.DataFrame([], columns=["security_id", "type", "note", "gap_days"]).to_csv(
        os.path.join(master, "events.csv"), index=False, lineterminator="\n")
    ex._CACHE.clear()
    return folder


def write_list(folder, lines, header=LIST_HEADER):
    path = ev.data_copy(str(folder))
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="") as f:
        f.write("\n".join([header] + list(lines)) + "\n")
    return path


def built(folder, rows, list_lines=(), status=None):
    write_built(folder, rows, status)
    write_list(folder, list_lines)
    return str(folder)


def hash_tree(folder):
    out = {}
    for root, _, files in os.walk(str(folder)):
        for name in files:
            path = os.path.join(root, name)
            with open(path, "rb") as fh:
                out[os.path.relpath(path, str(folder))] = hashlib.sha256(fh.read()).hexdigest()
    return out


# --- Part A: the list and its reader ----------------------------------------------------------

def test_good_list_sorted_and_types(tmp_path):
    write_list(tmp_path, [
        "S000002,2021-02-01,BBB,ZERO,no proof",
        "S000001,2021-03-01,AAA,LAST_CLOSE,paid in cash",
    ])
    df = ev.load_exit_values(str(tmp_path))
    assert list(df.columns) == ev.COLUMNS
    assert list(df["security_id"]) == ["S000001", "S000002"]
    assert list(df["last_date"]) == [date(2021, 3, 1), date(2021, 2, 1)]
    assert df["last_date"].map(type).eq(date).all()
    for c in ("security_id", "symbol", "value", "why"):
        assert df[c].iloc[0].__class__ is str
    assert list(df["value"]) == ["LAST_CLOSE", "ZERO"]
    assert list(df["why"]) == ["paid in cash", "no proof"]
    assert list(df["symbol"]) == ["AAA", "BBB"]


def test_columns_any_order(tmp_path):
    write_list(tmp_path, ["LAST_CLOSE,cash,S000001,2021-03-01,AAA"],
               header="value,why,security_id,last_date,symbol")
    df = ev.load_exit_values(str(tmp_path))
    assert list(df["security_id"]) == ["S000001"] and df["last_date"].iloc[0] == date(2021, 3, 1)
    assert df["symbol"].iloc[0] == "AAA" and df["value"].iloc[0] == "LAST_CLOSE"


def test_data_copy_wins_and_repo_fallback(tmp_path, monkeypatch):
    repo = tmp_path / "repo_file.csv"
    repo.write_text(LIST_HEADER + "\nS000001,2021-01-04,REPO,ZERO,repo why\n", encoding="utf-8")
    monkeypatch.setattr(ev, "REPO_COPY", str(repo))
    write_list(tmp_path, ["S000001,2021-01-04,DATA,ZERO,data why"])
    df = ev.load_exit_values(str(tmp_path))
    assert list(df["symbol"]) == ["DATA"] and list(df["why"]) == ["data why"]
    os.remove(ev.data_copy(str(tmp_path)))
    df = ev.load_exit_values(str(tmp_path))
    assert list(df["symbol"]) == ["REPO"] and list(df["why"]) == ["repo why"]


def test_missing_file_names_path(tmp_path, monkeypatch):
    missing = tmp_path / "nope" / "manual_exit_values.csv"
    monkeypatch.setattr(ev, "REPO_COPY", str(missing))
    with pytest.raises(ev.ExitValuesError) as e:
        ev.load_exit_values(str(tmp_path / "data"))
    assert str(missing) in str(e.value)


@pytest.mark.parametrize("header,line,needle", [
    ("security_id,last_date,symbol,value", "S1,2021-01-04,A,LAST_CLOSE,cash", "missing column"),
    (LIST_HEADER, "S1,2021-13-04,A,LAST_CLOSE,cash", "bad last_date"),
    (LIST_HEADER, ",2021-01-04,A,LAST_CLOSE,cash", "blank security_id"),
    (LIST_HEADER, "S1,2021-01-04,A,CLOSE,cash", "unknown value"),
    (LIST_HEADER, "S1,2021-01-04,A,ZERO,", "blank why"),
    (LIST_HEADER, "S1,2021-01-04,A,ZERO,   ", "blank why"),
])
def test_bad_rows_refused_with_file_and_line(tmp_path, header, line, needle):
    path = write_list(tmp_path, [line], header=header)
    with pytest.raises(ev.ExitValuesError) as e:
        ev.load_exit_values(str(tmp_path))
    text = str(e.value)
    assert str(path) in text
    if needle != "missing column":
        assert "line 2" in text
    assert needle in text


def test_duplicate_security_refused_with_file_and_line(tmp_path):
    path = write_list(tmp_path, [
        "S1,2021-01-04,A,ZERO,first",
        "S1,2021-02-04,A,LAST_CLOSE,second",
    ])
    with pytest.raises(ev.ExitValuesError) as e:
        ev.load_exit_values(str(tmp_path))
    text = str(e.value)
    assert str(path) in text and "line 3" in text and "line 2" in text and "listed twice" in text


# --- Part B: what a backtest calls ------------------------------------------------------------

def test_rule_dict_constant():
    assert ev.RULE_VALUES == RULES


@pytest.mark.parametrize("reason,value", sorted(RULES.items()))
def test_every_reason_gives_its_rule(tmp_path, reason, value):
    f = built(tmp_path, [exit_row("S1", "SYM", last_close=50.0, reason=reason)])
    out = ev.exit_value("S1", folder=f)
    assert out["security_id"] == "S1" and out["symbol"] == "SYM"
    assert out["last_date"] == date(2023, 1, 10)
    assert out["last_close"] == 50.0 and out["reason"] == reason
    assert out["value"] == value and out["source"] == "rule"
    assert out["price"] == (50.0 if value == "LAST_CLOSE" else 0.0)
    assert isinstance(out["why"], str) and out["why"]


@pytest.mark.parametrize("kind,reason", [("ETF", "ETF_ENDED"), ("RIGHTS", "RIGHTS_ENDED")])
def test_etf_and_rights_not_applicable(tmp_path, kind, reason):
    f = built(tmp_path, [exit_row("S1", "X", kind=kind, reason=reason, last_close=float("nan"))])
    out = ev.exit_value("S1", folder=f)
    assert out["value"] == "NOT_APPLICABLE" and out["price"] is None and out["source"] == "rule"


def test_other_reason_of_a_stock_refused(tmp_path):
    f = built(tmp_path, [exit_row("S1", "X", reason="RIGHTS_ENDED")])
    with pytest.raises(ev.ExitValuesError):
        ev.exit_value("S1", folder=f)


def test_list_beats_rule_both_directions(tmp_path):
    rows = [exit_row("S1", "SUPPETRO", last_close=921.3, reason="SUSPENDED"),
            exit_row("S2", "RUCHISOYA", last_close=3.35, reason="RELISTED")]
    f = built(tmp_path, rows, [
        "S1,2023-01-10,SUPPETRO,LAST_CLOSE,capital reduction: holders lost nothing",
        'S2,2023-01-10,RUCHISOYA,ZERO,"capital reduction: 1 share of 100, no proof"',
    ])
    a = ev.exit_value("S1", folder=f)
    assert a["value"] == "LAST_CLOSE" and a["price"] == 921.3 and a["source"] == "list"
    assert a["why"] == "capital reduction: holders lost nothing"
    b = ev.exit_value("S2", folder=f)
    assert b["value"] == "ZERO" and b["price"] == 0.0 and b["source"] == "list"
    assert b["why"] == "capital reduction: 1 share of 100, no proof"


def test_list_other_last_date_refused_with_both_dates(tmp_path):
    f = built(tmp_path, [exit_row("S1", "SYM", last_date=date(2023, 1, 10), reason="SUSPENDED")],
              ["S1,2023-01-05,SYM,LAST_CLOSE,cash"])
    with pytest.raises(ev.ExitValuesError) as e:
        ev.exit_value("S1", folder=f)
    text = str(e.value)
    assert "2023-01-05" in text and "2023-01-10" in text
    with pytest.raises(ev.ExitValuesError):
        ev.exit_values(f)


def test_active_stock_none_and_unknown_keyerror(tmp_path):
    rows = [exit_row("S1", "GONE", reason="MERGER")]
    status = [status_row("S1", "EXITED"), status_row("S2", "ACTIVE"), status_row("S3", "DORMANT")]
    f = built(tmp_path, rows, [], status=status)
    assert ev.exit_value("S2", folder=f) is None
    assert ev.exit_value("S3", folder=f) is None
    with pytest.raises(KeyError):
        ev.exit_value("S999", folder=f)


@pytest.mark.parametrize("close", [float("nan"), None, 0.0, -5.0, float("inf"), float("-inf")])
def test_bad_last_close(tmp_path, close):
    rows = [
        exit_row("S1", "LISTLAST", last_close=close, reason="SUSPENDED"),
        exit_row("S2", "LISTZERO", last_close=close, reason="SUSPENDED"),
        exit_row("S3", "RULELAST", last_close=close, reason="MERGER"),
        exit_row("S4", "RULEZERO", last_close=close, reason="LIQUIDATION"),
    ]
    f = built(tmp_path, rows, [
        "S1,2023-01-10,LISTLAST,LAST_CLOSE,paid",
        "S2,2023-01-10,LISTZERO,ZERO,no proof",
    ])
    with pytest.raises(ev.ExitValuesError):
        ev.exit_value("S1", folder=f)
    with pytest.raises(ev.ExitValuesError):
        ev.exit_value("S3", folder=f)
    z1 = ev.exit_value("S2", folder=f)
    assert z1["value"] == "ZERO" and z1["price"] == 0.0 and z1["source"] == "list"
    z2 = ev.exit_value("S4", folder=f)
    assert z2["value"] == "ZERO" and z2["price"] == 0.0 and z2["source"] == "rule"


def test_table_used_without_reading_file(tmp_path):
    f = built(tmp_path, [exit_row("S1", "SYM", reason="SUSPENDED")],
              ["S1,2023-01-10,SYM,LAST_CLOSE,cash"])
    table = ev.load_exit_values(f)
    os.remove(ev.data_copy(f))
    out = ev.exit_value("S1", folder=f, table=table)
    assert out["value"] == "LAST_CLOSE" and out["source"] == "list"
    with pytest.raises(ev.ExitValuesError):
        ev.exit_value("S1", folder=f)


def test_exit_values_one_row_per_stock_same_answers(tmp_path):
    rows = [
        exit_row("S3", "C", reason="UNKNOWN", last_close=10.0),
        exit_row("S1", "A", reason="MERGER", last_close=20.0),
        exit_row("S2", "B", kind="ETF", reason="ETF_ENDED", last_close=float("nan")),
        exit_row("S4", "D", reason="SUSPENDED", last_close=30.0),
    ]
    f = built(tmp_path, rows, ["S4,2023-01-10,D,LAST_CLOSE,paid in cash"])
    df = ev.exit_values(f)
    assert list(df.columns) == ev.VALUE_COLUMNS
    assert list(df["security_id"]) == ["S1", "S3", "S4"]
    assert df["last_date"].map(type).eq(date).all()
    for r in df.to_dict("records"):
        assert r == ev.exit_value(r["security_id"], folder=f)


def test_exit_values_empty(tmp_path):
    f = built(tmp_path, [], [], status=[status_row("S1", "ACTIVE")])
    df = ev.exit_values(f)
    assert df.empty and list(df.columns) == ev.VALUE_COLUMNS


# --- Part C: the check ------------------------------------------------------------------------

def test_check_clean_ok_exit_0(tmp_path):
    rows = [
        exit_row("S1", "MERGE", reason="MERGER", last_close=20.0),
        exit_row("S2", "SUSP", reason="SUSPENDED", last_close=10.0),
        exit_row("S3", "LIQ", reason="LIQUIDATION", last_close=5.0),
        exit_row("S4", "ETF1", kind="ETF", reason="ETF_ENDED", last_close=float("nan")),
        exit_row("S5", "RELI", reason="RELISTED", note="symbol reused", last_close=7.0),
    ]
    f = built(tmp_path, rows, ["S2,2023-01-10,SUSP,LAST_CLOSE,paid in cash"])
    r = ev.check(f)
    assert r["wrong"] == [] and r["new"] == []
    assert r["lines"][-1].startswith("OK")
    assert "LAST_CLOSE 3, ZERO 1, from list 1" in r["lines"][-1]
    assert ev.main(["check", "--folder", f]) == 0


def test_check_wrong_unknown_stock(tmp_path):
    f = built(tmp_path, [exit_row("S1", "A", reason="MERGER")],
              ["S999,2023-01-10,GONE,ZERO,unknown"])
    r = ev.check(f)
    assert [w["kind"] for w in r["wrong"]] == ["UNKNOWN_STOCK"]
    assert r["lines"][-1].startswith("LOOK: 1 wrong, 0 new")
    assert ev.main(["check", "--folder", f]) == 1


def test_check_wrong_not_in_exit_list(tmp_path):
    f = built(tmp_path, [], ["S2,2023-01-10,ACT,LAST_CLOSE,cash"],
              status=[status_row("S2", "ACTIVE")])
    r = ev.check(f)
    assert [w["kind"] for w in r["wrong"]] == ["NOT_IN_EXIT_LIST"]
    assert ev.main(["check", "--folder", f]) == 1


def test_check_wrong_not_stock(tmp_path):
    f = built(tmp_path, [exit_row("S1", "ETF1", kind="ETF", reason="UNKNOWN")],
              ["S1,2023-01-10,ETF1,ZERO,nothing"])
    r = ev.check(f)
    assert [w["kind"] for w in r["wrong"]] == ["NOT_STOCK"]
    assert r["new"] == [] and ev.main(["check", "--folder", f]) == 1


def test_check_wrong_symbol_differs(tmp_path):
    row = exit_row("S1", "NEWNAME", reason="SUSPENDED")
    row["symbols"] = "OLDNAME|NEWNAME"
    f = built(tmp_path, [row], ["S1,2023-01-10,OTHER,ZERO,no value"])
    r = ev.check(f)
    assert [w["kind"] for w in r["wrong"]] == ["SYMBOL_DIFFERS"] and "NEWNAME" in r["lines"][0]
    write_list(tmp_path, ["S1,2023-01-10,oldname,ZERO,no value"])
    assert ev.check(f)["wrong"] == []


def test_check_wrong_date_differs(tmp_path):
    f = built(tmp_path, [exit_row("S1", "A", reason="SUSPENDED", last_date=date(2023, 1, 10))],
              ["S1,2023-01-05,A,ZERO,no value"])
    r = ev.check(f)
    assert [w["kind"] for w in r["wrong"]] == ["DATE_DIFFERS"]
    assert "2023-01-05" in r["lines"][0] and "2023-01-10" in r["lines"][0]


def test_check_wrong_price_cannot_be_made(tmp_path):
    rows = [exit_row("S1", "A", reason="SUSPENDED", last_close=float("nan")),
            exit_row("S2", "B", reason="MERGER", last_close=0.0)]
    f = built(tmp_path, rows, ["S1,2023-01-10,A,LAST_CLOSE,paid"])
    r = ev.check(f)
    assert sorted(w["kind"] for w in r["wrong"]) == ["NO_PRICE", "NO_PRICE"]
    assert {w["security_id"] for w in r["wrong"]} == {"S1", "S2"}
    assert r["new"] == [] and ev.main(["check", "--folder", f]) == 1


def test_check_new_suspended_unknown_relisted_capital_reduction(tmp_path):
    rows = [
        exit_row("S1", "SUSP", reason="SUSPENDED", last_close=12.5),
        exit_row("S2", "UNKN", reason="UNKNOWN", last_close=3.35),
        exit_row("S3", "CAPRED", reason="RELISTED", note="Capital Reduction approved; relisted later",
                 last_close=7.0),
        exit_row("S4", "PLAINREL", reason="RELISTED", note="symbol reused from S000009", last_close=8.0),
        exit_row("S5", "MERGE", reason="MERGER", last_close=9.0),
        exit_row("S6", "ETF1", kind="ETF", reason="UNKNOWN", last_close=float("nan")),
    ]
    f = built(tmp_path, rows, [])
    r = ev.check(f)
    assert r["wrong"] == []
    assert [n["security_id"] for n in r["new"]] == ["S1", "S2", "S3"]
    one = r["new"][0]
    assert one["symbol"] == "SUSP" and one["last_date"] == date(2023, 1, 10)
    assert one["last_close"] == 12.5 and one["reason"] == "SUSPENDED"
    assert r["lines"][-1].startswith("LOOK: 0 wrong, 3 new")
    assert "LAST_CLOSE 3, ZERO 2, from list 0" in r["lines"][-1]
    assert any(line.startswith("NEW CAPRED S3 2023-01-10 7 RELISTED Capital Reduction")
               for line in r["lines"])
    assert all(ord(ch) < 128 for ch in "\n".join(r["lines"]))
    assert ev.main(["check", "--folder", f]) == 1


def test_check_one_bad_stock_does_not_stop(tmp_path):
    rows = [exit_row("S1", "SUSP", reason="SUSPENDED", last_close=12.5),
            exit_row("S2", "BAD", reason="SUSPENDED", last_close=float("nan"))]
    f = built(tmp_path, rows, ["S2,2023-01-10,BAD,LAST_CLOSE,paid"])
    r = ev.check(f)
    assert len(r["wrong"]) == 1 and r["wrong"][0]["security_id"] == "S2"
    assert len(r["new"]) == 1 and r["new"][0]["security_id"] == "S1"
    assert r["lines"][-1].startswith("LOOK: 1 wrong, 1 new")


def test_check_refused_lock_missing_list_missing_exits(tmp_path):
    f = built(tmp_path, [exit_row("S1", "A", reason="MERGER")], [])
    lock = RunLock(os.path.join(f, "exits", ".lock"))
    lock.acquire("test")
    try:
        assert ev.main(["check", "--folder", f]) == 2
        with pytest.raises(ev.ExitValuesError):
            ev.check(f)
    finally:
        lock.release()
    os.remove(ev.data_copy(f))
    assert ev.main(["check", "--folder", f]) == 2
    with pytest.raises(ev.ExitValuesError):
        ev.check(f)
    bare = tmp_path / "bare"
    bare.mkdir()
    write_list(bare, [])
    assert ev.main(["check", "--folder", str(bare)]) == 2
    with pytest.raises(ex.NotBuilt):
        ev.check(str(bare))


def test_check_changes_no_file(tmp_path):
    rows = [exit_row("S1", "SUSP", reason="SUSPENDED", last_close=12.5),
            exit_row("S2", "BAD", reason="SUSPENDED", last_close=float("nan")),
            exit_row("S3", "OK", reason="MERGER", last_close=20.0)]
    f = built(tmp_path, rows, ["S2,2023-01-10,BAD,LAST_CLOSE,paid"])
    before = hash_tree(f)
    r = ev.check(f)
    assert r["wrong"] and r["new"]
    assert hash_tree(f) == before


def test_import_rules_hold():
    path = os.path.join(os.path.dirname(__file__), "test_equity_imports.py")
    spec = importlib.util.spec_from_file_location("equity_imports_rules", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    with open(ev.__file__, encoding="utf-8") as fh:
        source = fh.read()
    assert mod.violations(source, "backfill.equity") == []


def test_repo_list_loads(tmp_path, monkeypatch):
    monkeypatch.setattr(ev, "REPO_COPY", os.path.join(config.BASE_DIR, "reference", ev.FILE))
    df = ev.load_exit_values(str(tmp_path))
    v = dict(zip(df["symbol"], df["value"]))
    assert len(df) == 138 and df["value"].value_counts().to_dict() == {"ZERO": 92, "LAST_CLOSE": 46}
    assert v["SUPPETRO"] == v["SPICEJET"] == "LAST_CLOSE" and v["RUCHISOYA"] == v["LAKSHVILAS"] == "ZERO"
