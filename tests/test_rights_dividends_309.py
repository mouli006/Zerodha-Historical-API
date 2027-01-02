"""backfill/equity/rights_dividends.py (#309) on small synthetic bhavcopy parquet files and a security master /
adjustments built from them in tmp_path. No network; .env is never read."""
import csv
import hashlib
import importlib.util
import io
import math
import os
import socket
import time
from datetime import date, datetime, timedelta

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import requests

import config
from backfill.equity import adjustments as adj
from backfill.equity import demergers as dem
from backfill.equity import rights_dividends as rd
from backfill.equity import security_master as sm
from backfill.fno import RunLock

COLUMNS = ["date", "symbol", "series", "isin", "open", "high", "low", "close", "last", "prev_close", "volume",
           "turnover", "trades", "fin_id", "format"]
LIST_HEADER = ",".join(rd.COLUMNS)
DEM_HEADER = "security_id,ex_date,symbol,action,factor,prev_close,open,evidence,purpose"
CA_HEADER = ["SYMBOL", "COMPANY NAME", "SERIES", "PURPOSE", "FACE VALUE", "EX-DATE ", "RECORD DATE",
             "BOOK CLOSURE START DATE", "BOOK CLOSURE END DATE"]
SPLIT_10 = "Face Value Split (Sub-Division) - From Rs 10/- Per Share To Rs 1/- Per Share"


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    def refuse(*a, **k):
        raise AssertionError("a test tried to reach the network")

    monkeypatch.setattr(requests.Session, "request", refuse)
    monkeypatch.setattr(socket, "create_connection", refuse)
    monkeypatch.setattr(config, "load_env", lambda: {})


def weekdays(first, n):
    out, d = [], first
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d)
        d += timedelta(days=1)
    return out


DAYS = weekdays(date(2021, 1, 4), 50)
EX = 20
EX_DAY = DAYS[EX]


def row(day_index, symbol, isin, open_, close, prev, volume=10, series="EQ"):
    return {"date": DAYS[day_index], "symbol": symbol, "series": series, "isin": isin, "open": open_,
            "high": max(open_, close), "low": min(open_, close), "close": close, "last": close,
            "prev_close": prev, "volume": volume, "turnover": 1000.0, "trades": 1, "fin_id": "1",
            "format": "udiff"}


def stock(symbol, isin, before, ex_open, after, ex=EX, start=0, end=len(DAYS), volume=10, series="EQ"):
    """Flat at before until ex, the move on the ex index (prev_close still before), flat at after."""
    rows = []
    for i in range(start, ex):
        rows.append(row(i, symbol, isin, before, before, before, volume, series))
    for i in range(ex, end):
        if i == ex:
            rows.append(row(i, symbol, isin, ex_open, after, before, volume, series))
        else:
            rows.append(row(i, symbol, isin, after, after, after, volume, series))
    return rows


def flat(symbol, isin, price, start=0, end=len(DAYS), volume=10, series="EQ"):
    return [row(i, symbol, isin, price, price, price, volume, series) for i in range(start, end)]


def write_store(folder, rows):
    store = os.path.join(str(folder), "NSE_CM_bhav")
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
    """Rows: (symbol, purpose, ex_date[, face[, series[, isin]]])."""
    path = os.path.join(str(folder), "adjustments", "input")
    os.makedirs(path, exist_ok=True)
    header = CA_HEADER + ["ISIN"]
    out = []
    for item in rows:
        symbol, purpose, exd = item[0], item[1], item[2]
        face = item[3] if len(item) > 3 else "10"
        series = item[4] if len(item) > 4 else "EQ"
        isin = item[5] if len(item) > 5 else ""
        date_txt = exd if isinstance(exd, str) else f"{exd:%d-%b-%Y}"
        out.append([symbol, f"{symbol} LTD", series, purpose, str(face), date_txt, "-", "-", "-", isin])
    pd.DataFrame(out, columns=header).to_csv(os.path.join(path, name), index=False)


def write_ca_no_face(folder, rows, name="no_face.csv"):
    path = os.path.join(str(folder), "adjustments", "input")
    os.makedirs(path, exist_ok=True)
    header = CA_HEADER[:4] + CA_HEADER[5:]
    out = [[s, f"{s} LTD", "EQ", p, f"{d:%d-%b-%Y}" if not isinstance(d, str) else d, "-", "-", "-"]
           for s, p, d in rows]
    pd.DataFrame(out, columns=header).to_csv(os.path.join(path, name), index=False)


def write_list(folder, lines, header=LIST_HEADER):
    path = rd.data_copy(str(folder))
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="") as f:
        f.write("\n".join([header] + list(lines)) + "\n")
    return path


def write_dem(folder, lines):
    path = dem.data_copy(str(folder))
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="") as f:
        f.write("\n".join([DEM_HEADER] + list(lines)) + "\n")
    return path


def list_line(sid, ex, symbol, kind, factor="", new="", old="", price="", dividend="", prev="", open_="",
              purpose="", note=""):
    vals = [sid, ex if isinstance(ex, str) else str(ex), symbol, kind, factor, new, old, price, dividend, prev,
            open_, purpose, note]
    buf = io.StringIO()
    csv.writer(buf, lineterminator="").writerow(vals)
    return buf.getvalue()


def good_rights(sid="S000001", ex=None, symbol="SYM", factor="1.818182", new="1", old="1", price="10",
                prev="100", open_="55", purpose="rights", note=""):
    return list_line(sid, ex or EX_DAY, symbol, "RIGHTS", factor, new, old, price, "", prev, open_, purpose, note)


def good_div(sid="S000002", ex=None, symbol="SYM", factor="1.111111", dividend="10", prev="100", open_="90",
             purpose="dividend", note=""):
    return list_line(sid, ex or EX_DAY, symbol, "DIVIDEND", factor, "", "", "", dividend, prev, open_, purpose, note)


def good_ignore(sid="S000001", ex=None, symbol="SYM", note="ignore this day"):
    return list_line(sid, ex or EX_DAY, symbol, "IGNORE", "", "", "", "", "", "", "", "", note)


def sid_of(folder, symbol):
    sec = pd.read_csv(os.path.join(str(folder), "security_master", "securities.csv"), dtype=str)
    return sec.loc[sec["first_symbol"] == symbol, "security_id"].iloc[0]


def build(folder, rows, ca=None, list_lines=None, dem_lines=None, ca_no_face=None):
    f = str(folder)
    write_store(f, rows)
    sm.build(f, log=lambda *_: None)
    if ca is not None:
        write_ca(f, ca)
    if ca_no_face is not None:
        write_ca_no_face(f, ca_no_face)
    if dem_lines is not None:
        write_dem(f, dem_lines)
    if list_lines is not None:
        write_list(f, list_lines)
    adj.build(f, log=lambda *_: None)
    return f


def hash_tree(folder):
    out = {}
    for root, _, files in os.walk(str(folder)):
        for name in files:
            path = os.path.join(root, name)
            with open(path, "rb") as fh:
                out[os.path.relpath(path, str(folder))] = hashlib.sha256(fh.read()).hexdigest()
    return out


def isins(n):
    return [f"INE{i + 1:06d}011" for i in range(n)]


# --- Part 1: formulas and the list -------------------------------------------------------------

def test_formulas_heritgfood_setco_and_none():
    f = rd.rights_factor(351.50, 1, 1, 5)
    assert abs(f - 351.50 / 178.25) < 1e-12
    assert abs(f - 1.971950) < 1e-6
    assert abs(rd.rights_factor(100, 2, 3, 20) - 100 / ((3 * 100 + 2 * 20) / 5)) < 1e-12
    assert rd.rights_factor(100, 1, 1, 100) is None
    assert rd.rights_factor(100, 1, 1, 120) is None
    d = rd.dividend_factor(28.62, 13)
    assert abs(d - 28.62 / 15.62) < 1e-12
    assert abs(d - 1.832266) < 1e-6
    assert rd.dividend_factor(100, 0) is None
    assert rd.dividend_factor(100, -5) is None
    assert rd.dividend_factor(100, 100) is None
    assert rd.dividend_factor(100, 120) is None
    # dividend_factor close 28.62 dividend 13: SETCO
    assert round(d, 6) == round(28.62 / (28.62 - 13), 6)


@pytest.mark.parametrize("header,line,needle", [
    (LIST_HEADER.replace(",note", ""), good_rights(), "missing column"),
    (LIST_HEADER, good_rights(ex="2021-13-04"), "bad ex_date"),
    (LIST_HEADER, good_rights(sid=""), "blank security_id"),
    (LIST_HEADER, good_rights().replace(",RIGHTS,", ",BONUS,"), "unknown kind"),
    (LIST_HEADER, good_rights(factor=""), "needs a factor"),
    (LIST_HEADER, good_rights(factor="abc"), "not a number"),
    (LIST_HEADER, good_rights(factor="inf"), "not finite"),
    (LIST_HEADER, good_rights(factor="nan"), "not finite"),
    (LIST_HEADER, good_rights(factor="1"), "must be > 1"),
    (LIST_HEADER, good_rights(factor="0.8"), "must be > 1"),
    (LIST_HEADER, good_rights(prev=""), "prev_close"),
    (LIST_HEADER, good_rights(prev="0"), "prev_close"),
    (LIST_HEADER, good_rights(prev="-5"), "prev_close"),
    (LIST_HEADER, good_rights(new=""), "new_shares"),
    (LIST_HEADER, good_rights(new="0"), "new_shares"),
    (LIST_HEADER, good_rights(new="-1"), "new_shares"),
    (LIST_HEADER, good_rights(new="abc"), "not a number"),
    (LIST_HEADER, good_rights(old=""), "old_shares"),
    (LIST_HEADER, good_rights(old="0"), "old_shares"),
    (LIST_HEADER, good_rights(old="abc"), "not a number"),
    (LIST_HEADER, good_rights(price=""), "price"),
    (LIST_HEADER, good_rights(price="0"), "price"),
    (LIST_HEADER, good_rights(price="abc"), "not a number"),
    (LIST_HEADER, good_rights().replace(",RIGHTS,1.818182,1,1,10,,", ",RIGHTS,1.818182,1,1,10,5,"),
     "leave dividend blank"),
    (LIST_HEADER, good_rights(open_="abc"), "not a number"),
    (LIST_HEADER, good_div(factor=""), "needs a factor"),
    (LIST_HEADER, good_div(dividend=""), "dividend"),
    (LIST_HEADER, good_div(dividend="0"), "dividend"),
    (LIST_HEADER, good_div(dividend="abc"), "not a number"),
    (LIST_HEADER, good_div(prev="0"), "prev_close"),
    (LIST_HEADER, list_line("S000002", EX_DAY, "SYM", "DIVIDEND", "1.111111", "1", "", "", "10", "100", "90",
                            "dividend"), "leave new_shares blank"),
    (LIST_HEADER, list_line("S000002", EX_DAY, "SYM", "DIVIDEND", "1.111111", "", "2", "", "10", "100", "90",
                            "dividend"), "leave old_shares blank"),
    (LIST_HEADER, list_line("S000002", EX_DAY, "SYM", "DIVIDEND", "1.111111", "", "", "5", "10", "100", "90",
                            "dividend"), "leave price blank"),
    (LIST_HEADER, good_ignore().replace(",IGNORE,,", ",IGNORE,1.5,"), "leave factor blank"),
    (LIST_HEADER, good_ignore(note=""), "needs a note"),
])
def test_bad_rows_refused_with_file_and_line(tmp_path, monkeypatch, header, line, needle):
    monkeypatch.setattr(rd, "REPO_COPY", str(tmp_path / "no_repo.csv"))
    path = write_list(tmp_path, [line], header=header)
    with pytest.raises(rd.RightsDividendsError) as e:
        rd.load_list(str(tmp_path))
    text = str(e.value)
    assert str(path) in text
    if "missing column" not in needle:
        assert "line 2" in text
    assert needle in text


def test_list_duplicates_ignore_conflict_and_kinds_allowed(tmp_path, monkeypatch):
    monkeypatch.setattr(rd, "REPO_COPY", str(tmp_path / "no_repo.csv"))
    sid = "S000001"
    write_list(tmp_path, [good_rights(sid), good_rights(sid)])
    with pytest.raises(rd.RightsDividendsError) as e:
        rd.load_list(str(tmp_path))
    text = str(e.value)
    assert "line 3" in text and "line 2" in text and "listed twice" in text
    # two IGNORE rows of one stock and day are duplicates too
    write_list(tmp_path, [good_ignore(sid), good_ignore(sid)])
    with pytest.raises(rd.RightsDividendsError, match="listed twice"):
        rd.load_list(str(tmp_path))
    # IGNORE beside RIGHTS of the same day is an error, either order
    write_list(tmp_path, [good_rights(sid), good_ignore(sid)])
    with pytest.raises(rd.RightsDividendsError) as e:
        rd.load_list(str(tmp_path))
    assert "line 3" in str(e.value) and "line 2" in str(e.value) and "IGNORE row beside" in str(e.value)
    write_list(tmp_path, [good_ignore(sid), good_rights(sid)])
    with pytest.raises(rd.RightsDividendsError) as e:
        rd.load_list(str(tmp_path))
    assert "line 3" in str(e.value) and "line 2" in str(e.value) and "beside an IGNORE" in str(e.value)
    # RIGHTS and DIVIDEND of one stock and day are allowed; types are as documented
    write_list(tmp_path, [good_div(sid), good_rights(sid), good_ignore("S000009")])
    df = rd.load_list(str(tmp_path))
    assert list(df["kind"]) == ["DIVIDEND", "RIGHTS", "IGNORE"]
    assert df["ex_date"].map(type).eq(date).all()
    assert df["factor"].dtype == float and math.isnan(df["factor"].iloc[2])
    assert math.isnan(df["price"].iloc[0]) and math.isnan(df["dividend"].iloc[1])
    assert all(isinstance(x, str) for x in df["symbol"])


def test_list_sorting_and_ignore_fields_valid(tmp_path, monkeypatch):
    monkeypatch.setattr(rd, "REPO_COPY", str(tmp_path / "no_repo.csv"))
    write_list(tmp_path, [
        good_div("S000002", date(2021, 3, 1), "BBB"),
        good_rights("S000001", date(2021, 3, 1), "AAA"),
        good_rights("S000001", date(2021, 1, 4), "AAA"),
        good_ignore("S000003", date(2021, 1, 5), "CCC"),
    ])
    df = rd.load_list(str(tmp_path))
    assert list(zip(df["security_id"], df["ex_date"])) == [
        ("S000001", date(2021, 1, 4)), ("S000001", date(2021, 3, 1)),
        ("S000002", date(2021, 3, 1)), ("S000003", date(2021, 1, 5))]
    # an IGNORE row may carry numbers (validated as numbers), only factor must be blank and note present
    write_list(tmp_path, [good_ignore("S000004", EX_DAY, "DDD", "why").replace(
        ",IGNORE,,,,,,,,,", ",IGNORE,,,,,,100,90,50,")])
    assert len(rd.load_list(str(tmp_path))) == 1


def test_header_only_and_data_copy_before_repo(tmp_path, monkeypatch):
    repo = tmp_path / "repo" / "manual_rights_dividends.csv"
    repo.parent.mkdir(parents=True)
    repo.write_text(LIST_HEADER + "\n" + good_rights("S1", EX_DAY, "REPO") + "\n", encoding="utf-8")
    monkeypatch.setattr(rd, "REPO_COPY", str(repo))
    # no data copy: the repo copy is read
    df = rd.load_list(str(tmp_path))
    assert len(df) == 1 and df["symbol"].iloc[0] == "REPO"
    # data copy wins as a whole file
    write_list(tmp_path, [good_rights("S1", EX_DAY, "DATA")])
    df = rd.load_list(str(tmp_path))
    assert len(df) == 1 and df["symbol"].iloc[0] == "DATA"
    # header only is valid and means no factor
    write_list(tmp_path, [])
    df = rd.load_list(str(tmp_path))
    assert df.empty and list(df.columns) == rd.COLUMNS
    table = rd.load_list(str(tmp_path))
    assert rd.price_factor("S1", EX_DAY, table=table) == 1.0
    # missing file names the path
    missing = tmp_path / "nope" / "manual_rights_dividends.csv"
    monkeypatch.setattr(rd, "REPO_COPY", str(missing))
    with pytest.raises(rd.RightsDividendsError) as e:
        rd.load_list(str(tmp_path / "no_data"))
    assert str(missing) in str(e.value)


def test_repo_list_is_valid_and_every_factor_is_the_formula(tmp_path):
    with open(rd.REPO_COPY, encoding="utf-8") as f:       # git on Windows may check it out with CRLF
        assert f.readline() == LIST_HEADER + "\n"
    t = rd.load_list(str(tmp_path))                       # no data copy: the repo copy
    assert t["kind"].value_counts().to_dict() == {"RIGHTS": 226, "DIVIDEND": 189, "IGNORE": 11}
    for r in t.itertuples():
        if r.kind == "RIGHTS":                            # no row has a split on the same day
            want, least = rd.rights_factor(r.prev_close, r.new_shares, r.old_shares, r.price), rd.RIGHTS_MIN
        elif r.kind == "DIVIDEND":
            want, least = rd.dividend_factor(r.prev_close, r.dividend), 1 / (1 - rd.DIVIDEND_MIN) - 1e-6
        else:
            continue
        assert r.factor == pytest.approx(want, abs=1e-6) and r.factor > least, r
    h = t[(t["security_id"] == "S001441") & (t["kind"] == "RIGHTS")].iloc[0]    # HERITGFOOD 2023-01-20
    assert (h["ex_date"], h["factor"], h["prev_close"], h["price"]) == (date(2023, 1, 20), 1.97195, 351.5, 5.0)


# --- Part 2: NSE corporate actions -------------------------------------------------------------

RIGHTS_EXAMPLES = [
    ("Rights 1:1 @ Premium Rs 0/-", 1, 1, 0.0),
    ("Rights 5: 116 At Premium Rs 244/- Per Share", 5, 116, 244.0),
    ("Rights 29:54@ Premium Rs 265/-", 29, 54, 265.0),
    ("Rights 3:2 @ Premium Re. 0.63/-", 3, 2, 0.63),
    ("Rights 1:10 @ Prem Rs 197/- Per Share", 1, 10, 197.0),
    ("Rights 7:10 @ Prm Rs 102/-", 7, 10, 102.0),
    ("Rights 87:38 @ Premium Of Rs 2.50 Per Share", 87, 38, 2.50),
    ("Rights Issue 30:37@ Premium Rs 53/-", 30, 37, 53.0),
    ("Rights : 24:10 At Par", 24, 10, 0.0),
]


def test_rights_texts_candidates_and_unreadable(tmp_path):
    isin = isins(len(RIGHTS_EXAMPLES) + 4)
    rows, ca = [], []
    for i, (purpose, new, old, prem) in enumerate(RIGHTS_EXAMPLES):
        sym = f"R{i}"
        rows += stock(sym, isin[i], 1000.0, 500.0, 500.0)
        ca.append((sym, purpose, EX_DAY, "10"))
    # unreadable: no premium and the market fell (listed), no premium flat (not listed)
    rows += stock("U0", isin[9], 1000.0, 500.0, 500.0)
    ca.append(("U0", "Rights 2:7", EX_DAY, "10"))
    rows += stock("U3", isin[10], 1000.0, 1000.0, 1000.0)
    ca.append(("U3", "Rights 2:7", EX_DAY, "10"))
    # debentures / warrants / preference shares: always listed, even on a flat market
    rows += stock("U1", isin[11], 1000.0, 1000.0, 1000.0)
    ca.append(("U1", "Rights:14 Compulosry Convertible Debentures For Every 15 Equity Shares", EX_DAY, "10"))
    rows += stock("U2", isin[12], 1000.0, 1000.0, 1000.0)
    ca.append(("U2", "Rights - 7 Ccps And 7 Warrants:40", EX_DAY, "10"))
    b = build(tmp_path, rows, ca=ca)
    cands, unreadable = rd.candidates(b)
    by_sym = {c["symbol"]: c for c in cands}
    assert set(by_sym) == {f"R{i}" for i in range(len(RIGHTS_EXAMPLES))}
    for i, (purpose, new, old, prem) in enumerate(RIGHTS_EXAMPLES):
        c = by_sym[f"R{i}"]
        price = prem + 10.0
        expected = rd.rights_factor(1000.0, new, old, price)
        assert c["kind"] == "RIGHTS"
        assert c["security_id"] == sid_of(tmp_path, f"R{i}")
        assert c["day"] == EX_DAY and c["ex_date"] == EX_DAY
        assert c["close"] == 1000.0 and c["prev_close"] == 1000.0 and c["open"] == 500.0
        assert c["market"] == 2.0
        assert abs(c["factor"] - expected) < 1e-12
        assert c["new_shares"] == new and c["old_shares"] == old and abs(c["price"] - price) < 1e-12
        assert c["fits"] == (abs(2.0 / expected - 1) <= rd.MARKET_TOL)
        assert c["note"] == ("fits" if c["fits"] else "LOOK BY HAND")
        assert c["purpose"] == purpose
    us = {u["symbol"]: u for u in unreadable}
    assert set(us) == {"U0", "U1", "U2"}
    assert "no premium" in us["U0"]["reason"]
    assert "debenture" in us["U1"]["reason"].lower() and "warrant" in us["U1"]["reason"].lower()
    assert "warrant" in us["U2"]["reason"].lower() and "preference" in us["U2"]["reason"].lower()
    assert all(u["kind"] == "RIGHTS" for u in unreadable)


DIVIDEND_EXAMPLES = [
    ("Interim Dividend - Rs 5/- Per Share (Purpose Revised)", 5.0),
    ("Annual General Meeting/Dividend - Rs 23 Per Share/Special Dividend - Rs 35 Per Share", 58.0),
    ("Interim Dividend - Rs 7.50 Per Share & Special Dividend Rs 86.50 Per Share", 94.0),
    ("Interim Dividend - Rs 15 Per Share Special Dividend - Rs 35 Per Share", 50.0),
    ("Final Dividend - Rs 194/ Special Dividend - Rs 183 Per Share", 377.0),
    ("Interim Dividend Rs - 12.50 Per Share/ Special Dividend Rs - 15.00 Per Share", 27.5),
    ("Interim Dividend-Rs 17 Per Share", 17.0),
    ("Dividend Rs.5 Per Share", 5.0),
]


def test_dividend_texts_candidates(tmp_path):
    isin = isins(len(DIVIDEND_EXAMPLES))
    rows, ca = [], []
    for i, (purpose, amount) in enumerate(DIVIDEND_EXAMPLES):
        sym = f"D{i}"
        close = amount * 10.0
        rows += flat(sym, isin[i], close)
        ca.append((sym, purpose, EX_DAY, "10"))
    b = build(tmp_path, rows, ca=ca)
    cands, unreadable = rd.candidates(b)
    assert unreadable == []
    by_sym = {c["symbol"]: c for c in cands}
    assert set(by_sym) == {f"D{i}" for i in range(len(DIVIDEND_EXAMPLES))}
    for i, (purpose, amount) in enumerate(DIVIDEND_EXAMPLES):
        c = by_sym[f"D{i}"]
        close = amount * 10.0
        expected = rd.dividend_factor(close, amount)
        assert c["kind"] == "DIVIDEND"
        assert abs(c["dividend"] - amount) < 1e-9
        assert abs(c["factor"] - expected) < 1e-12
        assert c["close"] == close and c["prev_close"] == close and c["open"] == close
        assert c["market"] == 1.0
        assert c["new_shares"] is None and c["old_shares"] is None and c["price"] is None
        assert c["fits"] == (abs(1.0 / expected - 1) <= rd.MARKET_TOL)
        assert c["purpose"] == purpose


def test_dividend_parts_that_name_other_actions_are_not_dividend_parts(tmp_path):
    words = ["Face Value Split (Sub-Division) - From Rs 10/- Per Share To Rs 1/- Per Share",
             "Split and Dividend - Rs 5 Per Share", "Sub-Division and Dividend - Rs 5 Per Share",
             "Bonus 1:1 and Dividend - Rs 5 Per Share", "Rights 1:1 and Dividend - Rs 5 Per Share",
             "Consolidation and Dividend - Rs 5 Per Share", "Buy Back and Dividend - Rs 5 Per Share",
             "Interest and Dividend - Rs 5 Per Share", "Return of Capital and Dividend - Rs 5 Per Share"]
    isin = isins(len(words))
    rows, ca = [], []
    for i, purpose in enumerate(words):
        rows += flat(f"X{i}", isin[i], 100.0)
        ca.append((f"X{i}", purpose, EX_DAY, "10"))
    b = build(tmp_path, rows, ca=ca)
    cands, unreadable = rd.candidates(b)
    assert cands == [] and unreadable == []


def test_dividend_rows_added_and_same_text_twice_once(tmp_path):
    isin = isins(2)
    rows = flat("ADD", isin[0], 150.0) + flat("DUP", isin[1], 100.0)
    ca = [
        ("ADD", "Interim Dividend - Rs 5/- Per Share", EX_DAY, "10"),
        ("ADD", "Final Dividend - Rs 10 Per Share", EX_DAY, "10"),
        # same text twice with two spellings of the same date: read_corp_actions keeps both; the sum counts once
        ("DUP", "Interim Dividend - Rs 10 Per Share", f"{EX_DAY:%d-%b-%Y}", "10"),
        ("DUP", "Interim Dividend - Rs 10 Per Share", EX_DAY.isoformat(), "10"),
    ]
    b = build(tmp_path, rows, ca=ca)
    cands, _ = rd.candidates(b)
    by_sym = {c["symbol"]: c for c in cands}
    assert abs(by_sym["ADD"]["dividend"] - 15.0) < 1e-9
    assert abs(by_sym["ADD"]["factor"] - rd.dividend_factor(150.0, 15.0)) < 1e-12
    assert abs(by_sym["DUP"]["dividend"] - 10.0) < 1e-9


def test_dividend_ge_close_unreadable_and_market_filter(tmp_path):
    isin = isins(3)
    # DBIG: dividend == close and a flat market -> unreadable but filtered out (it could not matter)
    rows = flat("DBIG", isin[0], 100.0)
    # DFALL: dividend >= close and the market fell by more than 5% -> unreadable listed
    rows += stock("DFALL", isin[1], 100.0, 90.0, 90.0)
    # DFLAT: a valid dividend on a flat market is a normal candidate (factor unchanged by the market check)
    rows += flat("DFLAT", isin[2], 200.0)
    ca = [("DBIG", "Final Dividend - Rs 100 Per Share", EX_DAY, "10"),
          ("DFALL", "Final Dividend - Rs 100 Per Share", EX_DAY, "10"),
          ("DFLAT", "Interim Dividend - Rs 10 Per Share", EX_DAY, "10")]
    b = build(tmp_path, rows, ca=ca)
    cands, unreadable = rd.candidates(b)
    assert {c["symbol"] for c in cands} == {"DFLAT"}
    us = {u["symbol"]: u for u in unreadable}
    assert set(us) == {"DFALL"}
    assert "dividend >= close" in us["DFALL"]["reason"]
    assert us["DFALL"]["market"] > 1.0 / (1.0 - rd.DIVIDEND_MIN)


def test_limits_rights_min_and_dividend_min(tmp_path):
    isin = isins(5)
    rows = (stock("RIN", isin[0], 12.8, 12.8, 12.8) + stock("ROUT", isin[1], 12.7, 12.7, 12.7)
            + flat("DIN", isin[2], 200.0) + flat("DIN2", isin[3], 199.0) + flat("DOUT", isin[4], 200.0))
    ca = [
        ("RIN", "Rights 1:10 @ Premium Rs 0/-", EX_DAY, "10"),
        ("ROUT", "Rights 1:10 @ Premium Rs 0/-", EX_DAY, "10"),
        ("DIN", "Interim Dividend - Rs 10 Per Share", EX_DAY, "10"),
        ("DIN2", "Interim Dividend - Rs 10 Per Share", EX_DAY, "10"),
        ("DOUT", "Interim Dividend - Rs 9.99 Per Share", EX_DAY, "10"),
    ]
    b = build(tmp_path, rows, ca=ca)
    cands, _ = rd.candidates(b)
    by_sym = {c["symbol"]: c for c in cands}
    assert abs(rd.rights_factor(12.8, 1, 10, 10) - 1.020289) < 1e-4
    assert "RIN" in by_sym and "ROUT" not in by_sym
    assert abs(by_sym["RIN"]["factor"] - rd.rights_factor(12.8, 1, 10, 10)) < 1e-12
    assert "DIN" in by_sym and "DIN2" in by_sym and "DOUT" not in by_sym
    assert abs(by_sym["DIN"]["factor"] - rd.dividend_factor(200.0, 10.0)) < 1e-12


def test_ex_date_non_trading_and_move_window(tmp_path):
    isin = isins(3)
    sat = EX_DAY - timedelta(days=2)
    assert sat.weekday() == 5
    # NONT: ex-date is a Saturday -> day is the Monday EX_DAY
    rows = stock("NONT", isin[0], 100.0, 50.0, 50.0)
    # FAR: next row is 6 trading days after ex -> more than MOVE_WINDOW, skipped
    rows += [row(i, "FAR", isin[1], 100.0, 100.0, 100.0) for i in range(EX)]
    rows += [row(i, "FAR", isin[1], 50.0, 50.0, 100.0 if i == EX + 6 else 50.0) for i in range(EX + 6, len(DAYS))]
    # FIVE: next row is exactly 5 trading days after ex -> included
    rows += [row(i, "FIVE", isin[2], 100.0, 100.0, 100.0) for i in range(EX)]
    rows += [row(i, "FIVE", isin[2], 50.0, 50.0, 100.0 if i == EX + 5 else 50.0) for i in range(EX + 5, len(DAYS))]
    ca = [
        ("NONT", "Rights 1:1 @ Premium Rs 0/-", sat, "10"),
        ("FAR", "Rights 1:1 @ Premium Rs 0/-", EX_DAY, "10"),
        ("FIVE", "Rights 1:1 @ Premium Rs 0/-", EX_DAY, "10"),
    ]
    b = build(tmp_path, rows, ca=ca)
    cands, unreadable = rd.candidates(b)
    by_sym = {c["symbol"]: c for c in cands}
    assert set(by_sym) == {"NONT", "FIVE"}
    assert by_sym["NONT"]["day"] == EX_DAY
    assert by_sym["FIVE"]["day"] == DAYS[EX + 5]
    assert not any(u["symbol"] == "FAR" for u in unreadable)


def test_split_same_day_rights_and_dividend(tmp_path):
    isin = isins(3)
    # SRGT: split 1:10 on the rights day; file FACE VALUE is today's 1 (the same-day split is not "after the day")
    srows = []
    for i in range(EX):
        srows.append(row(i, "SRGT", isin[0], 100.0, 100.0, 100.0))
    for i in range(EX, len(DAYS)):
        srows.append(row(i, "SRGT", isin[0], 10.0, 10.0, 100.0 if i == EX else 10.0))
    # SDIV: split 1:10 on the dividend day (open 9.3: within 10% of the split factor, market 10/9.3 > 1.0526)
    drows = []
    for i in range(EX):
        drows.append(row(i, "SDIV", isin[1], 100.0, 100.0, 100.0))
    for i in range(EX, len(DAYS)):
        drows.append(row(i, "SDIV", isin[1], 9.3, 9.3, 100.0 if i == EX else 9.3))
    # SDLV: split on the day, dividend too small even on close / split -> no candidate and no unreadable
    lrows = []
    for i in range(EX):
        lrows.append(row(i, "SDLV", isin[2], 100.0, 100.0, 100.0))
    for i in range(EX, len(DAYS)):
        lrows.append(row(i, "SDLV", isin[2], 9.3, 9.3, 100.0 if i == EX else 9.3))
    ca = [
        ("SRGT", SPLIT_10, EX_DAY, "1"),
        ("SRGT", "Rights 1:1 @ Premium Rs 0/-", EX_DAY, "1"),
        ("SDIV", SPLIT_10, EX_DAY, "10"),
        ("SDIV", "Final Dividend - Rs 5 Per Share", EX_DAY, "10"),
        ("SDLV", SPLIT_10, EX_DAY, "10"),
        ("SDLV", "Final Dividend - Rs 0.2 Per Share", EX_DAY, "10"),
    ]
    b = build(tmp_path, srows + drows + lrows, ca=ca)
    ev = pd.read_csv(os.path.join(b, "adjustments", "events.csv"), dtype=str, keep_default_na=False)
    assert len(ev[(ev["symbol"].isin(["SRGT", "SDIV", "SDLV"])) & (ev["applied"] == "Y")]) == 3
    cands, unreadable = rd.candidates(b)
    by_sym = {c["symbol"]: c for c in cands}
    assert "SRGT" in by_sym and "SDIV" not in by_sym and "SDLV" not in by_sym
    c = by_sym["SRGT"]
    expected = rd.rights_factor(10.0, 1, 1, 1.0)          # close / split = 10, price = premium 0 + face 1
    assert abs(expected - 10.0 / 5.5) < 1e-12
    assert abs(c["factor"] - expected) < 1e-12
    assert c["split"] == 10.0 and c["market"] == 1.0 and c["fits"] is False
    assert c["note"] == "LOOK BY HAND"
    us = {u["symbol"]: u for u in unreadable}
    assert set(us) == {"SDIV"}
    assert us["SDIV"]["kind"] == "DIVIDEND" and us["SDIV"]["reason"] == "split on the same day"


def test_etf_and_rights_securities_ignored(tmp_path):
    isin = isins(2)
    rows = flat("ETFX", "INF000001011", 100.0) + flat("RGT-RE1", isin[1], 100.0)
    ca = [
        ("ETFX", "Rights 1:1 @ Premium Rs 0/-", EX_DAY, "10"),
        ("RGT-RE1", "Rights 1:1 @ Premium Rs 0/-", EX_DAY, "10"),
    ]
    b = build(tmp_path, rows, ca=ca)
    sec = pd.read_csv(os.path.join(b, "security_master", "securities.csv"), dtype=str)
    kinds = dict(zip(sec["first_symbol"], sec["instrument_kind"]))
    assert kinds["ETFX"] == "ETF" and kinds["RGT-RE1"] == "RIGHTS"
    cands, unreadable = rd.candidates(b)
    assert cands == [] and unreadable == []


def test_stock_found_by_isin_and_symbol_seven_days_earlier(tmp_path):
    isin = isins(2)
    rows = flat("OLDNAME", isin[0], 100.0)
    # a rename from OLD to NEW three trading days before the ex-date; the CA row still says OLD
    rows += ([row(i, "BEF", isin[1], 100.0, 100.0, 100.0) for i in range(EX - 3)]
             + [row(i, "AFT", isin[1], 100.0, 100.0, 100.0) for i in range(EX - 3, len(DAYS))])
    ca = [
        ("WRONGNAME", "Rights 1:1 @ Premium Rs 0/-", EX_DAY, "10", "EQ", isin[0]),
        ("BEF", "Rights 1:1 @ Premium Rs 0/-", EX_DAY, "10"),
    ]
    b = build(tmp_path, rows, ca=ca)
    cands, _ = rd.candidates(b)
    by_symbol = {c["symbol"]: c for c in cands}
    assert by_symbol["WRONGNAME"]["security_id"] == sid_of(tmp_path, "OLDNAME")
    assert by_symbol["BEF"]["security_id"] == sid_of(tmp_path, "BEF")


def test_face_value_later_split_bonus_consolidation_file_and_missing(tmp_path):
    isin = isins(8)
    ca = []
    rows = []

    def path_until(sym, idx, close_until, open_after, split_idx, split_factor):
        out = [row(i, sym, idx, close_until, close_until, close_until) for i in range(0, EX)]
        # rights day EX and after, flat at open_after until the later event day
        out += [row(i, sym, idx, open_after, open_after, close_until if i == EX else open_after)
                for i in range(EX, split_idx)]
        after_ev = open_after / split_factor
        out += [row(i, sym, idx, after_ev, after_ev, open_after if i == split_idx else after_ev)
                for i in range(split_idx, len(DAYS))]
        return out

    # later split: file says today's 1, the face value on the rights day was 10
    rows += path_until("FSPL", isin[0], 100.0, 55.0, EX + 10, 10.0)
    ca += [("FSPL", "Rights 1:1 @ Premium Rs 0/-", EX_DAY, "1"),
           ("FSPL", SPLIT_10, DAYS[EX + 10], "1")]
    # later bonus + split label "bonus 1:1 + split Rs 10 -> Rs 2": face 10, today's file face 2
    rows += path_until("FBON", isin[1], 100.0, 55.0, EX + 10, 10.0)
    ca += [("FBON", "Rights 1:1 @ Premium Rs 0/-", EX_DAY, "2"),
           ("FBON", "Bonus 1:1 / Face Value Split From Rs 10 To Rs 2", DAYS[EX + 10], "2")]
    # later consolidation Rs 1 -> Rs 10 (factor 0.1): face 1, today's file face 10
    rows += path_until("FCON", isin[2], 100.0, 50.5, EX + 10, 0.1)
    ca += [("FCON", "Rights 1:1 @ Premium Rs 0/-", EX_DAY, "10"),
           ("FCON", "Consolidation Of Shares From Rs 1/- Per Share To Rs 10/- Per Share", DAYS[EX + 10], "10")]
    # no later event: the file's FACE VALUE 10 is used
    rows += stock("FFIL", isin[3], 100.0, 55.0, 55.0)
    ca.append(("FFIL", "Rights 1:1 @ Premium Rs 0/-", EX_DAY, "10"))
    # missing / zero / not a number face value -> unreadable (market fell 100 -> 50 > 1.02)
    for k, (sym, face) in enumerate((("FMIS", ""), ("FZER", "0"), ("FBAD", "abc"))):
        rows += stock(sym, isin[4 + k], 100.0, 50.0, 50.0)
        ca.append((sym, "Rights 1:1 @ Premium Rs 0/-", EX_DAY, face))
    # FACE VALUE column missing from a second input file -> unreadable
    rows += stock("FNOC", isin[7], 100.0, 50.0, 50.0)
    b = build(tmp_path, rows, ca=ca, ca_no_face=[("FNOC", "Rights 1:1 @ Premium Rs 0/-", EX_DAY)])
    ev = pd.read_csv(os.path.join(b, "adjustments", "events.csv"), dtype=str, keep_default_na=False)
    applied = ev[ev["applied"] == "Y"]
    labels = dict(zip(applied["symbol"], applied["ratio_label"]))
    assert labels["FSPL"] == "split Rs 10 -> Rs 1"
    assert labels["FBON"] == "bonus 1:1 + split Rs 10 -> Rs 2"
    assert labels["FCON"] == "consolidation Rs 1 -> Rs 10"
    cands, unreadable = rd.candidates(b)
    by_sym = {c["symbol"]: c for c in cands}
    expected = rd.rights_factor(100.0, 1, 1, 10.0)
    for sym in ("FSPL", "FBON"):
        assert abs(by_sym[sym]["factor"] - expected) < 1e-12
        assert abs(by_sym[sym]["price"] - 10.0) < 1e-12
    expected_c = rd.rights_factor(100.0, 1, 1, 1.0)
    assert abs(by_sym["FCON"]["factor"] - expected_c) < 1e-12
    assert abs(by_sym["FCON"]["price"] - 1.0) < 1e-12
    assert abs(by_sym["FFIL"]["factor"] - expected) < 1e-12
    assert abs(by_sym["FFIL"]["price"] - 10.0) < 1e-12
    us = {u["symbol"]: u for u in unreadable}
    assert set(us) == {"FMIS", "FZER", "FBAD", "FNOC"}
    assert all("face value" in u["reason"] for u in us.values())


def test_market_tolerance_is_ten_percent(tmp_path):
    f = rd.rights_factor(100.0, 1, 1, 10.0)
    isin = isins(2)
    rows = stock("NEAR", isin[0], 100.0, 100.0 / (f * 1.09), 55.0) + stock("FARR", isin[1], 100.0, 100.0 / (f * 1.11), 55.0)
    ca = [(s, "Rights 1:1 @ Premium Rs 0/-", EX_DAY, "10") for s in ("NEAR", "FARR")]
    cands, _ = rd.candidates(build(tmp_path, rows, ca=ca))
    assert {c["symbol"]: c["fits"] for c in cands} == {"NEAR": True, "FARR": False}


def test_rows_of_other_series_are_ignored(tmp_path):
    rows = stock("BOND", "INE000001011", 100.0, 55.0, 55.0)
    ca = [("BOND", "Rights 1:1 @ Premium Rs 0/-", EX_DAY, "10", "N1")]
    assert rd.candidates(build(tmp_path, rows, ca=ca)) == ([], [])


# --- Part 1: backtest calls --------------------------------------------------------------------

def test_price_factor_before_on_after_two_events(tmp_path):
    lines = [
        good_rights("S1", date(2021, 1, 10), "AAA", "1.5"),
        good_div("S1", date(2021, 2, 10), "AAA", "2"),
        good_ignore("S1", date(2021, 3, 1), "AAA"),
        good_rights("S2", date(2021, 1, 10), "BBB", "3"),
    ]
    write_list(tmp_path, lines)
    table = rd.load_list(str(tmp_path))
    assert rd.price_factor("S1", date(2021, 1, 9), table=table) == 3.0
    assert rd.price_factor("S1", date(2021, 1, 10), table=table) == 2.0
    assert rd.price_factor("S1", date(2021, 2, 9), table=table) == 2.0
    assert rd.price_factor("S1", date(2021, 2, 10), table=table) == 1.0
    assert rd.price_factor("S1", date(2021, 3, 1), table=table) == 1.0
    assert rd.price_factor("S2", date(2021, 1, 9), table=table) == 3.0
    assert rd.price_factor("OTHER", date(2021, 1, 9), table=table) == 1.0
    a = rd.price_factor("S1", date(2021, 1, 9), table=table)
    b = rd.price_factor("S1", datetime(2021, 1, 9, 15, 30), table=table)
    c = rd.price_factor("S1", "2021-01-09", table=table)
    assert a == b == c == 3.0
    assert rd.price_factor("S1", "2021-01-09", folder=str(tmp_path)) == 3.0


def test_adjusted_prices_rights_demerger_and_split_together(tmp_path):
    isin = "INE000001011"
    rows = []
    for i in range(len(DAYS)):
        if i < 10:
            o = c = 100.0
            p = 100.0
        elif i == 10:
            o = c = 55.0
            p = 100.0
        elif i < 20:
            o = c = p = 55.0
        elif i == 20:
            o = c = 44.0
            p = 55.0
        elif i < 30:
            o = c = p = 44.0
        elif i == 30:
            o = c = 4.4
            p = 44.0
        else:
            o = c = p = 4.4
        rows.append(row(i, "DEMO", isin, o, c, p, volume=10))
    rf = rd.rights_factor(100.0, 1, 1, 10.0)
    b = build(tmp_path, rows, ca=[("DEMO", SPLIT_10, DAYS[30], "10")],
              dem_lines=[f"S000001,{DAYS[20]},DEMO,FACTOR,1.25,55,44,e,p"],
              list_lines=[list_line("S000001", DAYS[10], "DEMO", "RIGHTS", f"{rf:.12f}", "1", "1", "10", "",
                                    "100", "55", "rights")])
    ev = pd.read_csv(os.path.join(b, "adjustments", "events.csv"), dtype=str, keep_default_na=False)
    applied = ev[(ev["symbol"] == "DEMO") & (ev["applied"] == "Y")]
    assert len(applied) == 1 and float(applied["factor"].iloc[0]) == 10.0
    hist = adj.adjusted_history("S000001", folder=b)
    demp = dem.adjusted_prices("S000001", folder=b)
    got = rd.adjusted_prices("S000001", folder=b)
    assert np.allclose(got["adj_close"], 4.4)
    assert np.allclose(got["adj_open"], 4.4) and np.allclose(got["adj_high"], 4.4) and np.allclose(got["adj_low"], 4.4)
    assert got["adj_volume"].equals(hist["adj_volume"])
    assert got["demerger_factor"].equals(demp["demerger_factor"])
    assert got["look_back_start"].equals(demp["look_back_start"])
    raw = [c for c in hist.columns if c not in ("adj_open", "adj_high", "adj_low", "adj_close", "adj_prev_close",
                                                "adj_volume", "factor")]
    for c in raw:
        assert got[c].equals(hist[c]), c
    assert np.allclose(got["rights_dividend_factor"].iloc[:10], rf)
    assert np.allclose(got["rights_dividend_factor"].iloc[10:], 1.0)
    assert abs(got["adj_prev_close"].iloc[10] - 4.4) < 1e-9
    assert abs(got["adj_prev_close"].iloc[20] - 4.4) < 1e-9
    assert abs(got["adj_prev_close"].iloc[30] - 4.4) < 1e-9


def test_adjusted_prices_header_only_list_matches_demergers_frame(tmp_path):
    rows = stock("DEMO", "INE000001011", 100.0, 80.0, 80.0)
    b = build(tmp_path, rows, dem_lines=["S000001,%s,DEMO,FACTOR,1.25,100,80,e,p" % EX_DAY], list_lines=[])
    demp = dem.adjusted_prices("S000001", folder=b)
    got = rd.adjusted_prices("S000001", folder=b)
    assert list(got.columns) == list(demp.columns) + ["rights_dividend_factor"]
    assert np.allclose(got["rights_dividend_factor"], 1.0)
    pd.testing.assert_frame_equal(got.drop(columns="rights_dividend_factor"), demp)
    empty = rd.adjusted_prices("S000001", start="2030-01-01", end="2030-01-02", folder=b)
    assert empty.empty
    with pytest.raises(KeyError):
        rd.adjusted_prices("S999999", folder=b)


# --- Part 3: check and propose -----------------------------------------------------------------

def test_check_ok_counts_and_no_file_changed(tmp_path, capsys):
    rows = stock("HERIT", "INE000001011", 351.50, 174.90, 174.90)
    b = build(tmp_path, rows, ca=[("HERIT", "Rights 1:1 @ Premium Rs 0/-", EX_DAY, "5")])
    sid = sid_of(tmp_path, "HERIT")
    rf = rd.rights_factor(351.50, 1, 1, 5)
    write_list(tmp_path, [list_line(sid, EX_DAY, "HERIT", "RIGHTS", f"{rf:.9f}", "1", "1", "5", "", "351.5",
                                    "174.9", "rights 1:1 at 5")])
    before = hash_tree(tmp_path)
    r = rd.check(b)
    assert r["wrong"] == [] and r["new"] == [] and r["unreadable"] == [] and r["coming"] == []
    assert r["lines"][-1].startswith("OK;") and "RIGHTS 1, DIVIDEND 0, IGNORE 0" in r["lines"][-1]
    assert all(ord(ch) < 128 for ch in "\n".join(r["lines"]))
    assert rd.main(["check", "--folder", b]) == 0
    assert "OK;" in capsys.readouterr().out
    after = hash_tree(tmp_path)
    assert before == after


def test_check_every_wrong_reason(tmp_path):
    isin = isins(6)
    rows = (flat("DEMO", isin[0], 100.0)
            + [row(i, "NEWB", isin[1], 80.0, 80.0, 100.0 if i == EX else 80.0) for i in range(EX, len(DAYS))]
            + flat("PREV", isin[2], 100.0)
            + stock("FACT", isin[3], 100.0, 55.0, 55.0)
            + flat("DIVF", isin[4], 100.0)
            + flat("FACTN", isin[5], 100.0))
    b = build(tmp_path, rows)
    sat = EX_DAY - timedelta(days=2)
    assert sat.weekday() == 5
    rf = rd.rights_factor(100.0, 1, 1, 10.0)
    df = rd.dividend_factor(100.0, 10.0)
    demo, prev, fact, divf, factn = (sid_of(tmp_path, s) for s in ("DEMO", "PREV", "FACT", "DIVF", "FACTN"))
    write_list(tmp_path, [
        good_rights("S999999", EX_DAY, "GHOST", "1.5"),                       # unknown stock
        good_rights(demo, sat, "DEMO", f"{rf:.9f}"),                          # not a trading day
        good_rights(sid_of(tmp_path, "NEWB"), EX_DAY, "NEWB", f"{rf:.9f}"),   # no trading day before
        good_rights(prev, EX_DAY, "PREV", f"{rf:.9f}", prev="101"),           # prev_close mismatch
        good_rights(fact, EX_DAY, "FACT", "1.5"),                             # factor mismatch (RIGHTS)
        good_div(divf, EX_DAY, "DIVF", "2.0", dividend="10"),                 # factor mismatch (DIVIDEND)
        good_rights(factn, EX_DAY, "FACTN", "1.5", price="200"),              # formula gives no factor
    ])
    r = rd.check(b)
    reasons = [w["reason"] for w in r["wrong"]]
    kinds = [w["kind"] for w in r["wrong"]]
    assert len(r["wrong"]) == 7
    assert kinds.count("UNKNOWN_STOCK") == 1
    assert kinds.count("NOT_TRADING_DAY") == 1
    assert kinds.count("NO_PREV_DAY") == 1
    assert kinds.count("PREV_CLOSE_MISMATCH") == 1
    assert kinds.count("FACTOR_MISMATCH") == 3
    assert any("unknown security_id" in x for x in reasons)
    assert any("is not a trading day" in x for x in reasons)
    assert any("no trading day before" in x for x in reasons)
    assert any("prev_close" in x for x in reasons)
    assert any("differs from the formula" in x for x in reasons)
    assert r["lines"][-1].startswith("LOOK: 7 wrong, 0 new, 0 unreadable")
    assert "RIGHTS 6, DIVIDEND 1, IGNORE 0" in r["lines"][-1]
    assert rd.main(["check", "--folder", b]) == 1


def test_check_tolerances_and_split_formula(tmp_path):
    isin = isins(6)
    rows = []
    # SPLT: split 1:10 on the list day; close / split is 10, so the row's factor must use 10, not 100
    for i in range(EX):
        rows.append(row(i, "SPLT", isin[0], 100.0, 100.0, 100.0))
    for i in range(EX, len(DAYS)):
        rows.append(row(i, "SPLT", isin[0], 10.0, 10.0, 100.0 if i == EX else 10.0))
    for k, sym in enumerate(("TOL", "TOL2", "PREVOK", "PREVBAD")):
        rows += flat(sym, isin[1 + k], 100.0)
    b = build(tmp_path, rows, ca=[("SPLT", SPLIT_10, EX_DAY, "10")])
    rs = rd.rights_factor(100.0, 1, 1, 10.0)
    split_expected = rd.rights_factor(10.0, 1, 1, 1.0)
    write_list(tmp_path, [
        good_rights(sid_of(tmp_path, "SPLT"), EX_DAY, "SPLT", f"{split_expected:.12f}", price="1", open_="10"),
        good_rights(sid_of(tmp_path, "TOL"), EX_DAY, "TOL", f"{rs * 1.0009:.12f}"),
        good_rights(sid_of(tmp_path, "TOL2"), EX_DAY, "TOL2", f"{rs * 1.0012:.12f}"),
        good_rights(sid_of(tmp_path, "PREVOK"), EX_DAY, "PREVOK", f"{rs:.12f}", prev=f"{100 * 1.0009:.12f}"),
        good_rights(sid_of(tmp_path, "PREVBAD"), EX_DAY, "PREVBAD", f"{rs:.12f}", prev=f"{100 * 1.0012:.12f}"),
    ])
    r = rd.check(b)
    got = {(w["security_id"], w["kind"]) for w in r["wrong"]}
    assert got == {(sid_of(tmp_path, "TOL2"), "FACTOR_MISMATCH"),
                   (sid_of(tmp_path, "PREVBAD"), "PREV_CLOSE_MISMATCH")}


def test_check_new_look_unreadable_coming(tmp_path):
    isin = isins(5)
    rows = (stock("FIT", isin[0], 351.50, 174.90, 174.90)
            + flat("LOOK", isin[1], 100.0)
            + stock("UNR", isin[2], 100.0, 50.0, 50.0)
            + flat("UNRD", isin[3], 100.0)
            + flat("FUTR", isin[4], 100.0))
    f1 = DAYS[-1] + timedelta(days=10)
    f2 = DAYS[-1] + timedelta(days=11)
    f3 = DAYS[-1] + timedelta(days=12)
    ca = [
        ("FIT", "Rights 1:1 @ Premium Rs 0/-", EX_DAY, "5"),
        ("LOOK", "Rights 1:1 @ Premium Rs 0/- - caf\u00e9", EX_DAY, "10"),
        ("UNR", "Rights 2:7", EX_DAY, "10"),
        ("UNRD", "Rights:14 Compulosry Convertible Debentures For Every 15 Equity Shares", EX_DAY, "10"),
        ("FUTR", "Rights 1:1 @ Premium Rs 0/-", f1, "10"),
        ("FUTR", "Interim Dividend - Rs 10 Per Share", f2, "10"),
        ("FUTR", "Interim Dividend - Rs 1 Per Share", f3, "10"),
    ]
    b = build(tmp_path, rows, ca=ca, list_lines=[])
    r = rd.check(b)
    assert r["wrong"] == []
    assert {c["symbol"] for c in r["new"]} == {"FIT", "LOOK"}
    fit_line = [x for x in r["lines"] if x.startswith("NEW FIT ")][0]
    look_line = [x for x in r["lines"] if x.startswith("NEW LOOK ")][0]
    assert "LOOK BY HAND" not in fit_line
    assert "LOOK BY HAND" in look_line
    assert "close 351.5000 open 174.9000" in fit_line and "factor " in fit_line and "market " in fit_line
    assert all(ord(ch) < 128 for ch in "\n".join(r["lines"]))
    us = {u["symbol"]: u for u in r["unreadable"]}
    assert set(us) == {"UNR", "UNRD"}
    assert "no premium" in us["UNR"]["reason"]
    assert "debenture" in us["UNRD"]["reason"].lower()
    assert {c["kind"] for c in r["coming"]} == {"RIGHTS", "DIVIDEND"}
    assert {c["symbol"] for c in r["coming"]} == {"FUTR"}
    assert {c["ex_date"] for c in r["coming"]} == {f1, f2}
    assert any(x.startswith(f"COMING {f1} FUTR") for x in r["lines"])
    assert any(x.startswith(f"COMING {f2} FUTR") for x in r["lines"])
    assert not any(str(f3) in x for x in r["lines"])
    assert r["lines"][-1].startswith("LOOK: 0 wrong, 2 new, 2 unreadable")
    assert rd.main(["check", "--folder", b]) == 1


def test_check_coming_only_is_ok_exit_0(tmp_path):
    isin = isins(1)
    rows = flat("FUTR", isin[0], 100.0)
    f1 = DAYS[-1] + timedelta(days=10)
    f2 = DAYS[-1] + timedelta(days=11)
    ca = [("FUTR", "Rights 1:1 @ Premium Rs 0/-", f1, "10"),
          ("FUTR", "Interim Dividend - Rs 10 Per Share", f2, "10")]
    b = build(tmp_path, rows, ca=ca, list_lines=[])
    r = rd.check(b)
    assert r["wrong"] == [] and r["new"] == [] and r["unreadable"] == []
    assert len(r["coming"]) == 2
    assert r["lines"][-1].startswith("OK;")
    assert rd.main(["check", "--folder", b]) == 0


def test_check_ignore_silences_new_and_unreadable_and_kind_specific(tmp_path):
    isin = isins(5)
    rows = (flat("IG1", isin[0], 1000.0) + flat("IG2", isin[1], 1000.0)
            + flat("IG3", isin[2], 100.0) + stock("UNR", isin[3], 100.0, 50.0, 50.0)
            + stock("OTHER", isin[4], 351.50, 174.90, 174.90))
    ca = [
        ("IG1", "Rights 1:1 @ Premium Rs 0/-", EX_DAY, "10"),
        ("IG1", "Interim Dividend - Rs 50 Per Share", EX_DAY, "10"),
        ("IG2", "Rights 1:1 @ Premium Rs 0/-", EX_DAY, "10"),
        ("IG2", "Interim Dividend - Rs 50 Per Share", EX_DAY, "10"),
        ("IG3", "Rights 2:7", EX_DAY, "10"),
        ("UNR", "Rights 2:7", EX_DAY, "10"),
        ("OTHER", "Rights 1:1 @ Premium Rs 0/-", EX_DAY, "5"),
    ]
    b = build(tmp_path, rows, ca=ca)
    sid1, sid2, sid3, sid4, sid5 = (sid_of(tmp_path, s) for s in ("IG1", "IG2", "IG3", "UNR", "OTHER"))
    rf = rd.rights_factor(1000.0, 1, 1, 10.0)
    rf100 = rd.rights_factor(100.0, 1, 1, 10.0)
    write_list(tmp_path, [
        good_ignore(sid1, EX_DAY, "IG1"),                                  # silences both kinds of IG1
        good_rights(sid2, EX_DAY, "IG2", f"{rf:.9f}", prev="1000"),       # silences RIGHTS of IG2, not DIVIDEND
        good_rights(sid3, EX_DAY, "IG3", f"{rf100:.9f}", prev="100"),     # any row silences IG3 unreadable
        good_ignore(sid4, EX_DAY, "UNR"),                                  # IGNORE silences UNR unreadable
    ])
    r = rd.check(b)
    assert r["wrong"] == []
    new = {(c["security_id"], c["kind"]) for c in r["new"]}
    assert new == {(sid2, "DIVIDEND"), (sid5, "RIGHTS")}
    assert r["unreadable"] == []
    assert r["lines"][-1].startswith("LOOK: 0 wrong, 2 new, 0 unreadable")
    assert "RIGHTS 2, DIVIDEND 0, IGNORE 2" in r["lines"][-1]


def test_check_locks_refusals_and_exit_codes(tmp_path, monkeypatch):
    rows = flat("DEMO", "INE000001011", 100.0)
    b = build(tmp_path, rows, list_lines=[])
    lock = RunLock(os.path.join(b, "NSE_CM_bhav", ".lock"))
    lock.acquire("test")
    try:
        assert rd.main(["check", "--folder", b]) == 2
        with pytest.raises(rd.RightsDividendsError):
            rd.check(b)
    finally:
        lock.release()
    lock = RunLock(os.path.join(b, "security_master", ".lock"))
    lock.acquire("test")
    try:
        assert rd.main(["check", "--folder", b]) == 2
    finally:
        lock.release()
    # missing list
    os.remove(rd.data_copy(b))
    monkeypatch.setattr(rd, "REPO_COPY", str(tmp_path / "no" / "manual_rights_dividends.csv"))
    assert rd.main(["check", "--folder", b]) == 2
    # master / factors not built
    bare = tmp_path / "bare"
    bare.mkdir()
    write_store(str(bare), rows)
    write_list(bare, [])
    monkeypatch.setattr(rd, "REPO_COPY", str(tmp_path / "no" / "manual_rights_dividends.csv"))
    assert rd.main(["check", "--folder", str(bare)]) == 2
    # a bad list row is refused too
    write_list(bare, [good_rights(factor="1")])
    assert rd.main(["check", "--folder", str(bare)]) == 2


def test_propose_round_trip_and_refusals(tmp_path, capsys):
    isin = isins(2)
    rows = stock("HERIT", isin[0], 351.50, 174.90, 174.90) + stock("SETCO", isin[1], 28.62, 15.93, 15.93)
    ca = [("HERIT", "Rights 1:1 @ Premium Rs 0/-", EX_DAY, "5"),
          ("SETCO", "Interim Dividend - Rs 13 Per Share", EX_DAY, "10")]
    data = tmp_path / "data"
    b = build(data, rows, ca=ca)
    out = tmp_path / "proposal.csv"
    assert rd.main(["propose", "--out", str(out), "--folder", b]) == 0
    text_out = capsys.readouterr().out
    assert "RIGHTS 1" in text_out and "DIVIDEND 1" in text_out and "unreadable 0" in text_out
    raw = out.read_bytes()
    assert b"\r\n" not in raw and raw.endswith(b"\n")
    rows_csv = list(csv.reader(io.StringIO(raw.decode("utf-8"))))
    assert rows_csv[0] == rd.COLUMNS
    assert len(rows_csv) == 3
    by_kind = {r[3]: r for r in rows_csv[1:]}
    assert set(by_kind) == {"RIGHTS", "DIVIDEND"}
    for r in rows_csv[1:]:
        assert len(r) == len(rd.COLUMNS)
        assert r[4].count(".") == 1 and len(r[4].split(".")[1]) == 6
        assert r[12] in ("fits", "LOOK BY HAND")
    assert by_kind["RIGHTS"][5] == "1" and by_kind["RIGHTS"][6] == "1" and by_kind["RIGHTS"][7] == "5"
    assert by_kind["RIGHTS"][8] == ""
    assert by_kind["DIVIDEND"][8] == "13" and by_kind["DIVIDEND"][5] == "" and by_kind["DIVIDEND"][7] == ""
    # round trip: copy the proposal to the data copy, load_list reads it, check says OK
    path = rd.data_copy(b)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as fh:
        fh.write(raw)
    df = rd.load_list(b)
    assert len(df) == 2
    r = rd.check(b)
    assert r["wrong"] == [] and r["new"] == [] and r["unreadable"] == [] and r["coming"] == []
    assert r["lines"][-1].startswith("OK;")
    assert rd.main(["check", "--folder", b]) == 0
    # existing file refused, contents unchanged
    before = out.read_bytes()
    assert rd.main(["propose", "--out", str(out), "--folder", b]) == 2
    assert out.read_bytes() == before
    assert "already exists" in capsys.readouterr().err
    # a relative --out is refused
    assert rd.main(["propose", "--out", "rel.csv", "--folder", b]) == 2
    # a path inside the data folder is refused and nothing is written there
    inside = os.path.join(b, "inside.csv")
    nested = os.path.join(b, "sub", "inside.csv")
    assert rd.main(["propose", "--out", inside, "--folder", b]) == 2
    assert rd.main(["propose", "--out", nested, "--folder", b]) == 2
    assert not os.path.exists(inside) and not os.path.exists(nested)
    assert not os.path.exists(inside + ".tmp")


def test_propose_prints_unreadable_rows(tmp_path, capsys):
    rows = stock("UNR", "INE000001011", 100.0, 50.0, 50.0)
    ca = [("UNR", "Rights 2:7", EX_DAY, "10")]
    data = tmp_path / "data"
    b = build(data, rows, ca=ca)
    out = tmp_path / "proposal.csv"
    assert rd.main(["propose", "--out", str(out), "--folder", b]) == 0
    printed = capsys.readouterr().out
    assert "unreadable 1" in printed and "no premium" in printed
    found = [f for _, _, fs in os.walk(b) for f in fs]
    assert "manual_rights_dividends.csv" not in found     # propose never writes the data copy
    assert out.read_text(encoding="utf-8").splitlines() == [LIST_HEADER]


def test_repo_manual_factors_has_mittal_row():
    path = os.path.join(config.BASE_DIR, "reference", "manual_factors.csv")
    with open(path, encoding="utf-8") as f:
        lines = f.read().splitlines()
    assert lines[-1] == ('S002017,2026-12-28,ADD,0.1,"consolidation 10:1 (Re 1 to Rs 10), record date '
                         '2026-12-15; NSE file has no row, price below 5 rupees"')


def test_import_rules_hold():
    path = os.path.join(os.path.dirname(__file__), "test_equity_imports.py")
    spec = importlib.util.spec_from_file_location("equity_imports_rules", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    with open(rd.__file__, encoding="utf-8") as f:
        source = f.read()
    assert mod.violations(source, "backfill.equity") == []
