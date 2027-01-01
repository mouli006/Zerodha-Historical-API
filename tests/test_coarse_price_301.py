"""backfill/equity/backtest_rules.py (#301): the COARSE_PRICE rule, on a synthetic world in tmp_path built with the
real builders (bhavcopy parquet, security master, adjustment factors, exit list, index files, audit folders) and
hand-written Kite / ICICI / Dhan stores whose days.parquet rows hold the minute_* conversion columns. The stored
prices, factors and NSE closes are made up. No network; .env is never read; every store is only read."""
import hashlib
import json
import os
import shutil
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
from backfill.equity import audit_minutes as am
from backfill.equity import backtest_rules as br
from backfill.equity import dhan_store as ds
from backfill.equity import exits as ex
from backfill.equity import icici_store as st
from backfill.equity import index_membership as im
from backfill.equity import minute_store as ms
from backfill.equity import security_master as sm
from backfill.equity import special_sessions as ss
from tests.test_equity_minute_download import COLUMNS, HEADERS


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    def refuse(*a, **k):
        raise AssertionError("a test tried to reach the network")
    monkeypatch.setattr(requests.Session, "request", refuse)
    monkeypatch.setattr(config, "load_env", lambda: {})


# ---- the synthetic world ----

def weekdays_between(a, b):
    out, d = [], a
    while d <= b:
        if d.weekday() < 5:
            out.append(d)
        d += timedelta(days=1)
    return out


RANDOM_DAYS = weekdays_between(date(2018, 11, 1), date(2019, 2, 28))

STOCK_DAYS = {
    "INDOTHAI": [date(2017, 1, 4)],
    "PRIVISCL": [date(2017, 4, 25)],
    "NMDC": [date(2017, 2, 15)],
    "CHEAP": [date(2017, 3, 15), date(2017, 3, 16), date(2017, 3, 17)],
    "LIMIT1": [date(2017, 5, 10)],
    "LIMIT2": [date(2017, 5, 11)],
    "MONTHS": [date(2017, 3, 20), date(2017, 3, 21), date(2017, 4, 12), date(2017, 5, 10)],
    "YEARONE": [date(2017, 6, 14)],
    "ICICISTOCK": [date(2017, 7, 5)],
    "DHANSTOCK": [date(2017, 7, 6), date(2017, 7, 7)],
    "MISSINGNSE": [date(2017, 8, 9)],
    "MISSINGCOL": [date(2017, 8, 10)],
    "MISSINGYEAR": [date(2017, 9, 13)],
    "COARSEHOLE": [date(2017, 10, 11)],
    "ZEROPRICE": [date(2017, 11, 8)],
    "INFHIGH": [date(2017, 11, 9)],
    "RANDOMA": RANDOM_DAYS,
    "RANDOMB": RANDOM_DAYS,
}
ISIN = {sym: f"INE3{n:02d}A01011" for n, sym in enumerate(STOCK_DAYS)}
BHAV_CLOSE = {
    ("INDOTHAI", date(2017, 1, 4)): 19.80,
    ("PRIVISCL", date(2017, 4, 25)): 529.10,
    ("NMDC", date(2017, 2, 15)): 20.00,
    ("LIMIT1", date(2017, 5, 10)): 10.00,
    ("LIMIT2", date(2017, 5, 11)): 20.00,
    ("MONTHS", date(2017, 3, 20)): 20.10,
    ("MONTHS", date(2017, 3, 21)): 20.10,
    ("MONTHS", date(2017, 4, 12)): 10.00,
    ("MONTHS", date(2017, 5, 10)): 10.00,
    ("YEARONE", date(2017, 6, 14)): 200.00,
    ("ICICISTOCK", date(2017, 7, 5)): 20.00,
    ("MISSINGNSE", date(2017, 8, 9)): 0.0,
    ("COARSEHOLE", date(2017, 10, 11)): 19.80,
    ("ZEROPRICE", date(2017, 11, 8)): 10000.0,
    ("INFHIGH", date(2017, 11, 9)): 19.80,
}
AUDIT_NAME = "audit_2030-12-31"
AUDIT_LAST = date(2030, 12, 31)


def bhav_close(sym, day):
    if (sym, day) in BHAV_CLOSE:
        return BHAV_CLOSE[(sym, day)]
    if sym == "CHEAP":
        return 3.00
    return 100.0


def bhav_rows():
    rows = []
    for sym, dates in STOCK_DAYS.items():
        for d in dates:
            p = bhav_close(sym, d)
            rows.append({"date": d, "symbol": sym, "series": "EQ", "isin": ISIN[sym], "open": p, "high": p,
                         "low": p, "close": p, "last": p, "prev_close": p, "volume": 1000,
                         "turnover": p * 1000, "trades": 10, "fin_id": "1", "format": "old"})
    return rows


def bars_for(day, prices):
    """One bar per stored price (open = high = low = close = price), minutes from 09:15."""
    out = []
    for k, p in enumerate(prices):
        t = 9 * 60 + 15 + k
        out.append({"date": datetime(day.year, day.month, day.day, t // 60, t % 60),
                    "open": p, "high": p, "low": p, "close": p, "volume": 0 if p == 0 else 100})
    return out


def kite_row(day, prices, factor=1.0):
    return {"date": day, "minute_rows": len(prices), "check": "OK", "minute_volume": 100.0 * len(prices),
            "kind": "MULTIPLICATIVE", "ratio": 1.0, "kite_multiplier": np.nan, "kite_difference": np.nan,
            "minute_scale": factor, "minute_volume_scale": 1.0, "vol_ratio": 1.0,
            "minute_open": prices[0], "minute_high": max(prices), "minute_low": min(prices),
            "minute_close": prices[-1]}


def icici_row(day, prices, scale=1.0):
    return {"date": day, "minute_rows": len(prices), "check": "OK", "minute_volume": 100.0 * len(prices),
            "icici_scale": scale, "icici_volume_scale": 1.0,
            "minute_open": prices[0], "minute_high": max(prices), "minute_low": min(prices),
            "minute_close": prices[-1]}


def write_source(folder, sid, source, rows, bars):
    path = ms.stock_dir(folder, sid) if source == "KITE" else st.stock_dir(folder, sid)
    os.makedirs(path, exist_ok=True)
    ms.write_days(pd.DataFrame(rows), os.path.join(path, ms.DAYS_FILE))
    by_year = {}
    for d, bs in bars.items():
        by_year.setdefault(d.year, []).extend(bs)
    for year, bs in by_year.items():
        bs = sorted(bs, key=lambda b: b["date"])
        if source == "KITE":
            frame = ms.minute_frame(bs)
        else:
            frame = st.minute_frame([{"datetime": b["date"].strftime("%Y-%m-%d %H:%M:%S"),
                                      **{k: b[k] for k in ("open", "high", "low", "close", "volume")}} for b in bs])
        ms.write_minutes(frame, os.path.join(path, f"{year}.parquet"))


def add_days(folder, sid, source, spec, with_bars=True):
    """spec: {day: (factor, [stored prices])}; one day row per day and the stored bars in the year file."""
    rows, bars = [], {}
    for day, (factor, prices) in spec.items():
        rows.append((kite_row if source == "KITE" else icici_row)(day, prices, factor))
        bars[day] = bars_for(day, prices)
    write_source(folder, sid, source, rows, bars if with_bars else {})


def mk_bars(day, times, price=100.0, volume=100):
    out = []
    for t in times:
        h, m = map(int, t.split(":"))
        out.append({"date": datetime(day.year, day.month, day.day, h, m), "open": price, "high": price + 0.5,
                    "low": price - 0.5, "close": price, "volume": volume})
    return out


def put_dhan(folder, sid, day, cands):
    frame = ds.minute_frame(cands)
    p = [c["close"] for c in cands]
    bhav = {"open": cands[0]["open"], "high": max(c["high"] for c in cands),
            "low": min(c["low"] for c in cands), "close": p[-1], "last": p[-1],
            "volume": sum(c["volume"] for c in cands)}
    info = {"date": day, "symbol": "X", "series": "EQ", "isin": "INE", "dhan_id": "1", "match": "ISIN"}
    row_ = ds.day_row(frame, info, bhav)
    ds.write_day(ds.out_dir(folder), sid, day, frame, row_)
    return row_


def write_minute_data(folder, sid):
    # (1) INDOTHAI 2017-01-04: stored step 0.10, factor 9.9 -> loaded step 0.99 on a close of 19.80 (5 %)
    add_days(folder, sid["INDOTHAI"], "KITE",
             {date(2017, 1, 4): (9.9, [round(1.90 + 0.10 * i, 2) for i in range(11)])})
    # (2) PRIVISCL 2017-04-25: factor 5,291, stored step 0.05 -> loaded step 264.55
    add_days(folder, sid["PRIVISCL"], "KITE",
             {date(2017, 4, 25): (5291.0, [round(0.05 * (i + 1), 2) for i in range(10)])})
    # (3) NMDC: converted, loaded step 0.5 % of 20.00 -> open
    add_days(folder, sid["NMDC"], "KITE",
             {date(2017, 2, 15): (2.0, [round(9.75 + 0.05 * i, 2) for i in range(10)])})
    # (4) CHEAP: no conversion at 3.00 (stored step 0.05); factor exactly 1.02; factor 1.03
    add_days(folder, sid["CHEAP"], "KITE", {
        date(2017, 3, 15): (1.0, [round(2.80 + 0.05 * i, 2) for i in range(10)]),
        date(2017, 3, 16): (1.02, [1.95, 2.00]),
        date(2017, 3, 17): (1.03, [1.95, 2.00]),
    })
    # (5) the limit: step 0.05 x 2 = 0.10, close 10.00 (exactly 1 %); step 0.101 x 2 = 0.202, close 20.00 (1.01 %)
    add_days(folder, sid["LIMIT1"], "KITE",
             {date(2017, 5, 10): (2.0, [round(1.55 + 0.05 * i, 2) for i in range(10)])})
    add_days(folder, sid["LIMIT2"], "KITE",
             {date(2017, 5, 11): (2.0, [round(1.000 + 0.101 * i, 3) for i in range(10)])})
    # (7) MONTHS: March has fine steps 0.01 and a quiet day with only two prices (10.00, 10.20); April has 9
    # different prices spaced 0.10 (takes the year's step 0.01); May has 10 different prices spaced 0.10 (its own)
    add_days(folder, sid["MONTHS"], "KITE", {
        date(2017, 3, 20): (1.0, [round(10.00 + 0.01 * i, 2) for i in range(10)]),
        date(2017, 3, 21): (2.0, [10.00, 10.20]),
        date(2017, 4, 12): (2.0, [round(10.00 + 0.10 * i, 2) for i in range(9)]),
        date(2017, 5, 10): (2.0, [round(10.00 + 0.10 * i, 2) for i in range(10)]),
    })
    # (9) YEARONE: the whole year holds one stored price
    add_days(folder, sid["YEARONE"], "KITE", {date(2017, 6, 14): (2.0, [100.00, 100.00, 100.00])})
    # (10) an ICICI day with a scale of 10
    add_days(folder, sid["ICICISTOCK"], "ICICI",
             {date(2017, 7, 5): (10.0, [round(9.75 + 0.05 * i, 2) for i in range(10)])})
    put_dhan(folder, sid["DHANSTOCK"], date(2017, 7, 6), mk_bars(date(2017, 7, 6), ["09:15", "15:29"], 100.0))
    # (11) missing NSE close (0 in the bhavcopy), missing column, missing year file
    add_days(folder, sid["MISSINGNSE"], "KITE",
             {date(2017, 8, 9): (2.0, [round(1.90 + 0.10 * i, 2) for i in range(10)])})
    path = ms.stock_dir(folder, sid["MISSINGCOL"])
    os.makedirs(path, exist_ok=True)
    row = {"date": date(2017, 8, 10), "minute_rows": 2, "check": "OK", "minute_volume": 200.0,
           "kind": "MULTIPLICATIVE", "ratio": 1.0, "kite_multiplier": np.nan, "kite_difference": np.nan,
           "minute_scale": 2.0, "minute_volume_scale": 1.0, "vol_ratio": 1.0,
           "minute_open": 10.0, "minute_low": 10.0, "minute_close": 10.0}       # no minute_high
    ms.write_days(pd.DataFrame([row]), os.path.join(path, ms.DAYS_FILE))
    add_days(folder, sid["MISSINGYEAR"], "KITE", {date(2017, 9, 13): (2.0, [1.90, 2.00])}, with_bars=False)
    # (12) COARSEHOLE: coarse and a hole in the audit
    add_days(folder, sid["COARSEHOLE"], "KITE",
             {date(2017, 10, 11): (9.9, [round(1.90 + 0.10 * i, 2) for i in range(11)])})
    # (13) ZEROPRICE: positive prices 10 and 100 (step 90), a bar with price 0 and one more: 0 is not a price
    add_days(folder, sid["ZEROPRICE"], "KITE", {date(2017, 11, 8): (2.0, [10.0, 100.0, 0.0])})
    # factor missing, zero or infinite counts as 1: an ADDITIVE day with stored minute_high 0 has loaded high 10.0
    # (factor infinite) -> not a converted day -> open, although a naive inf > 1.02 would close it
    day_inf = date(2017, 11, 9)
    row_inf = {"date": day_inf, "minute_rows": 2, "check": "OK", "minute_volume": 200.0, "kind": "ADDITIVE",
               "ratio": 1.0, "kite_multiplier": 1.0, "kite_difference": 10.0, "minute_scale": 1.0,
               "minute_volume_scale": 1.0, "vol_ratio": 1.0, "minute_open": 0.0, "minute_high": 0.0,
               "minute_low": 0.0, "minute_close": 0.0}
    write_source(folder, sid["INFHIGH"], "KITE", [row_inf],
                 {day_inf: bars_for(day_inf, [round(1.90 + 0.10 * i, 2) for i in range(10)])})


def hole_row(sid, sym, day, **kw):
    row = {c: "" for c in am.HOLE_COLUMNS}
    row.update(security_id=sid, symbol=sym, date=str(day), source="KITE", expected_from="09:15",
               expected_to="15:29", expected_bars=375, first_bar="09:15", last_bar="15:29", label="")
    row.update(kw)
    return row


def write_audit(folder, sid):
    out = os.path.join(folder, "analysis", AUDIT_NAME)
    os.makedirs(out, exist_ok=True)
    rows = [hole_row(sid["COARSEHOLE"], "COARSEHOLE", date(2017, 10, 11), longest_gap_from="10:00",
                     longest_gap_to="10:30", longest_gap_min=30, label="INSIDE_GAP")]
    pd.DataFrame(rows, columns=am.HOLE_COLUMNS).to_csv(os.path.join(out, "minute_holes.csv"), index=False,
                                                       lineterminator="\n")
    with open(os.path.join(out, "run_info.json"), "w", encoding="utf-8") as fh:
        json.dump({"minute_holes": {"ran": True, "errors": 0}}, fh)
    with open(os.path.join(out, "report.txt"), "w", encoding="utf-8") as fh:
        fh.write("  equity: stocks 3,162, traded stock-days 5,259,256, newest Kite day "
                 f"{AUDIT_LAST}\n")
    return out


def build_world(folder):
    store = os.path.join(folder, "NSE_CM_bhav")
    os.makedirs(store, exist_ok=True)
    df = pd.DataFrame(bhav_rows(), columns=COLUMNS)
    for year, part in df.groupby(df["date"].map(lambda x: x.year)):
        path = os.path.join(store, f"{year}.parquet")
        pq.write_table(pa.Table.from_pandas(part.reset_index(drop=True), preserve_index=False), path)
        old = time.time() - 600
        os.utime(path, (old, old))
    sm.build(folder, log=lambda *_: None)
    sid = {s: sm.lookup(s, folder)[0] for s in STOCK_DAYS}
    adj_dir = os.path.join(folder, "adjustments")
    os.makedirs(adj_dir, exist_ok=True)
    pd.DataFrame([], columns=adj.MANUAL_COLUMNS).to_csv(os.path.join(adj_dir, adj.MANUAL), index=False,
                                                         lineterminator="\n")
    adj.build(folder, log=lambda *_: None)
    ref = os.path.join(folder, "NSE_CM_bhav", "reference")
    os.makedirs(ref, exist_ok=True)
    for name, cols in HEADERS.items():
        pd.DataFrame([], columns=cols).to_csv(os.path.join(ref, name), index=False, lineterminator="\n")
    ex.build(folder, log=lambda *_: None)
    os.makedirs(os.path.dirname(ss.data_copy(folder)), exist_ok=True)
    with open(ss.data_copy(folder), "w", encoding="utf-8", newline="") as fh:
        fh.write(",".join(ss.COLUMNS) + "\n")
    out = im.out_dir(folder)
    os.makedirs(out, exist_ok=True)
    pq.write_table(pa.Table.from_pandas(pd.DataFrame(columns=im.MEMBERSHIP_COLUMNS), preserve_index=False),
                   os.path.join(out, "nifty_membership.parquet"))
    pq.write_table(pa.Table.from_pandas(pd.DataFrame(columns=im.AMFI_COLUMNS).astype(str), preserve_index=False),
                   os.path.join(out, "amfi.parquet"))
    cov = {i: {"first": None, "last": None, "why": "no current list"} for i in im.INDEXES}
    for i in ("NIFTY 50", "NIFTY 500"):
        cov[i] = {"first": str(date(2017, 1, 1)), "last": str(date(2019, 3, 1)),
                  "reliable_from": str(date(2017, 1, 1))}
    with open(os.path.join(out, "build_info.json"), "w", encoding="utf-8") as fh:
        json.dump({"coverage": cov}, fh)
    write_minute_data(folder, sid)
    write_audit(folder, sid)
    return sid


@pytest.fixture(scope="module")
def base(tmp_path_factory):
    folder = str(tmp_path_factory.mktemp("coarse301") / "data")
    mpatch = pytest.MonkeyPatch()
    mpatch.setattr(config, "load_env", lambda: {})
    build_world(folder)
    mpatch.undo()
    return folder


@pytest.fixture
def world(base, tmp_path):
    folder = str(tmp_path / "data")
    shutil.copytree(base, folder)
    return folder


def rules(folder, sym, day, **kw):
    return br.day_rules(sym, day, day, folder=folder, **kw)


def reason_of(t, d):
    hit = t[t["date"] == d]
    assert len(hit) == 1
    return hit.iloc[0]["reasons"], bool(hit.iloc[0]["tradable"])


def tree_hashes(folder):
    out = {}
    for root, _, names in os.walk(folder):
        for name in names:
            if name == ".lock":
                continue
            path = os.path.join(root, name)
            with open(path, "rb") as fh:
                out[os.path.relpath(path, folder)] = hashlib.sha256(fh.read()).hexdigest()
    return out


# ---- constants ----

def test_constants_and_reason_order():
    assert br.MAX_PRICE_STEP == 0.01
    assert br.CONVERTED_FROM == 1.02
    assert br.MIN_PRICES == 10
    assert br.COARSE_PRICE == "COARSE_PRICE"
    assert br.RULE_COLUMNS == ["date", "source", "tradable", "reasons", "source_reason"]
    assert br.REASON_ORDER.index(br.NO_TRADES) + 1 == br.REASON_ORDER.index(br.COARSE_PRICE)
    assert br.REASON_ORDER.index(br.COARSE_PRICE) + 1 == br.REASON_ORDER.index(br.NOT_AUDITED)


# ---- (1) INDOTHAI 2017-01-04 and (2) PRIVISCL 2017-04-25 ----

def test_indothai_closed(world):
    reasons, tradable = reason_of(rules(world, "INDOTHAI", date(2017, 1, 4)), date(2017, 1, 4))
    assert (reasons, tradable) == ("COARSE_PRICE", False)


def test_priviscl_closed(world):
    reasons, tradable = reason_of(rules(world, "PRIVISCL", date(2017, 4, 25)), date(2017, 4, 25))
    assert (reasons, tradable) == ("COARSE_PRICE", False)


# ---- (3) NMDC: converted, step 0.5 % ----

def test_nmdc_converted_fine_step_stays_open(world):
    reasons, tradable = reason_of(rules(world, "NMDC", date(2017, 2, 15)), date(2017, 2, 15))
    assert (reasons, tradable) == ("", True)


# ---- (4) no conversion at 3.00 rupees; factor exactly 1.02 stays open ----

def test_no_conversion_and_factor_exactly_1_02_stay_open(world):
    t = br.day_rules("CHEAP", date(2017, 3, 15), date(2017, 3, 17), folder=world)
    assert reason_of(t, date(2017, 3, 15)) == ("", True)      # factor 1.0: natural step 1.7 %, never closed
    assert reason_of(t, date(2017, 3, 16)) == ("", True)      # factor exactly 1.02: not above CONVERTED_FROM
    assert reason_of(t, date(2017, 3, 17)) == ("COARSE_PRICE", False)   # factor 1.03: converted, 1.7 %


# ---- (5) the limit: exactly 1 % stays open, 1.01 % closes ----

def test_limit_exactly_one_percent_open_and_1_01_closes(world):
    assert reason_of(rules(world, "LIMIT1", date(2017, 5, 10)), date(2017, 5, 10)) == ("", True)
    assert reason_of(rules(world, "LIMIT2", date(2017, 5, 11)), date(2017, 5, 11)) == ("COARSE_PRICE", False)


# ---- (6) max_step: 0.06 opens INDOTHAI, None is the old table, bad values are refused ----

def test_max_step_keyword(world):
    day = date(2017, 1, 4)
    assert reason_of(rules(world, "INDOTHAI", day, max_step=0.06), day) == ("", True)
    assert reason_of(rules(world, "INDOTHAI", day, max_step=0.05), day) == ("", True)       # exactly on the limit
    assert reason_of(rules(world, "INDOTHAI", day, max_step=0.049), day) == ("COARSE_PRICE", False)
    # None: exactly the table without the COARSE_PRICE rule
    hole_day = date(2017, 10, 11)
    t_def = rules(world, "COARSEHOLE", hole_day)
    t_none = rules(world, "COARSEHOLE", hole_day, max_step=None)
    expected = t_def.copy()
    expected["reasons"] = ["HOLE"]
    expected["tradable"] = [False]
    pd.testing.assert_frame_equal(t_none, expected)
    assert t_none.attrs == t_def.attrs
    t_months = br.day_rules("MONTHS", date(2017, 1, 1), date(2017, 12, 31), folder=world, max_step=None)
    assert list(t_months["reasons"]) == ["", "", "", ""]
    assert list(t_months["tradable"]) == [True, True, True, True]
    # refused values
    for bad in (0, 0.0, -1, -0.5, "0.01"):
        with pytest.raises(br.BacktestRulesError):
            rules(world, "INDOTHAI", day, max_step=bad)


# ---- (7) the month counts: quiet day, 9 prices take the year, 10 its own ----

def test_month_step_rules(world):
    t = br.day_rules("MONTHS", date(2017, 1, 1), date(2017, 12, 31), folder=world).set_index("date")
    # quiet day with two prices (10.00, 10.20) in a month whose stored bars have the fine step 0.01: open
    assert t.loc[date(2017, 3, 21), "reasons"] == ""
    assert bool(t.loc[date(2017, 3, 21), "tradable"]) is True
    # April: 9 different prices spaced 0.10 -> the year's step 0.01 -> open
    assert t.loc[date(2017, 4, 12), "reasons"] == ""
    # May: 10 different prices spaced 0.10 -> its own step 0.10 -> 2 % -> closed
    assert t.loc[date(2017, 5, 10), "reasons"] == "COARSE_PRICE"


# ---- (8) the same answer for one day, one month and the whole range ----

def test_same_answer_for_one_day_one_month_and_whole_range(world):
    for sym, day, want in (("MONTHS", date(2017, 3, 21), ""), ("MONTHS", date(2017, 5, 10), "COARSE_PRICE"),
                           ("INDOTHAI", date(2017, 1, 4), "COARSE_PRICE")):
        month_start = date(day.year, day.month, 1)
        month_end = date(day.year + (day.month == 12), day.month % 12 + 1, 1) - timedelta(days=1)
        year_end = date(day.year, 12, 31)
        for a, b in ((day, day), (month_start, month_end), (date(day.year, 1, 1), year_end)):
            t = br.day_rules(sym, a, b, folder=world)
            assert reason_of(t, day) == (want, want == ""), (sym, a, b)


# ---- (9) a whole year with one price: closed ----

def test_whole_year_with_one_price_is_closed(world):
    reasons, tradable = reason_of(rules(world, "YEARONE", date(2017, 6, 14)), date(2017, 6, 14))
    assert (reasons, tradable) == ("COARSE_PRICE", False)


# ---- (10) ICICI with a scale; DHAN and NO_MINUTES are not checked ----

def test_icici_day_with_scale_and_dhan_and_no_minutes(world):
    reasons, tradable = reason_of(rules(world, "ICICISTOCK", date(2017, 7, 5)), date(2017, 7, 5))
    assert (reasons, tradable) == ("COARSE_PRICE", False)
    t = rules(world, "DHANSTOCK", date(2017, 7, 6))
    r = t.iloc[0]
    assert (r["source"], r["reasons"], bool(r["tradable"])) == ("DHAN", "", True)
    t2 = rules(world, "DHANSTOCK", date(2017, 7, 7))
    r2 = t2.iloc[0]
    assert (r2["source"], r2["reasons"], bool(r2["tradable"])) == ("NONE", "NO_MINUTES", False)


# ---- (11) missing NSE close, missing columns, missing year file: no error ----

def test_missing_nse_close_missing_columns_missing_year_file(world):
    # no NSE close (close 0 in the bhavcopy): not closed by this rule
    reasons, tradable = reason_of(rules(world, "MISSINGNSE", date(2017, 8, 9)), date(2017, 8, 9))
    assert (reasons, tradable) == ("", True)
    # a days.parquet without minute_high: no day is checked, never an error
    reasons, tradable = reason_of(rules(world, "MISSINGCOL", date(2017, 8, 10)), date(2017, 8, 10))
    assert (reasons, tradable) == ("", True)
    # a converted day whose year file is missing: no error, the step cannot be measured -> closed
    reasons, tradable = reason_of(rules(world, "MISSINGYEAR", date(2017, 9, 13)), date(2017, 9, 13))
    assert (reasons, tradable) == ("COARSE_PRICE", False)


# ---- (12) two reasons in the fixed order ----

def test_two_reasons_fixed_order(world):
    reasons, tradable = reason_of(rules(world, "COARSEHOLE", date(2017, 10, 11)), date(2017, 10, 11))
    assert (reasons, tradable) == ("HOLE|COARSE_PRICE", False)
    aud = pd.DataFrame([], columns=am.HOLE_COLUMNS)
    aud.attrs["last_checked_day"] = date(2017, 1, 3)
    t = br.day_rules("INDOTHAI", date(2017, 1, 4), date(2017, 1, 4), folder=world, audit=aud)
    assert reason_of(t, date(2017, 1, 4)) == ("COARSE_PRICE|NOT_AUDITED", False)


# ---- (13) a bar with price 0 does not make a step ----

def test_zero_price_bar_does_not_make_a_step(world):
    # positive stored prices 10 and 100 (step 90), factor 2, close 10,000: 180 / 10,000 = 1.8 % -> closed.
    # If the zero bar counted, the smallest difference would be 10 and the day would wrongly stay open.
    reasons, tradable = reason_of(rules(world, "ZEROPRICE", date(2017, 11, 8)), date(2017, 11, 8))
    assert (reasons, tradable) == ("COARSE_PRICE", False)


# ---- an infinite factor (stored minute_high 0) counts as 1, not as a conversion ----

def test_infinite_factor_counts_as_one(world):
    reasons, tradable = reason_of(rules(world, "INFHIGH", date(2017, 11, 9)), date(2017, 11, 9))
    assert (reasons, tradable) == ("", True)


# ---- (14) each year file is read once per call, only the years of a converted day ----

def test_year_file_read_once_and_only_for_converted_days(world, monkeypatch):
    calls = []
    real = pq.read_table

    def spy(path, *a, **k):
        calls.append((str(path), list(k.get("columns") or (a[0] if a else []))))
        return real(path, *a, **k)

    monkeypatch.setattr(pq, "read_table", spy)
    months_dir = ms.stock_dir(world, sm.lookup("MONTHS", world)[0])
    # three converted days in three months of the same year: the 2017 file is read once, only the 5 needed columns
    t = br.day_rules("MONTHS", date(2017, 3, 20), date(2017, 5, 10), folder=world)
    mine = [c for p, c in calls if os.path.dirname(p) == months_dir and os.path.basename(p) == "2017.parquet"]
    assert len(mine) == 1
    assert mine[0] == ["ts", "open", "high", "low", "close"]
    assert set(t["reasons"]) == {"", "COARSE_PRICE"}
    calls.clear()
    # a range with no converted day (CHEAP 2017-03-15, factor 1.0) reads no year file at all
    cheap_dir = ms.stock_dir(world, sm.lookup("CHEAP", world)[0])
    rules(world, "CHEAP", date(2017, 3, 15))
    assert [p for p, _ in calls if os.path.dirname(p) == cheap_dir and os.path.basename(p) != "days.parquet"] == []
    calls.clear()
    # max_step=None reads no year file either
    rules(world, "MONTHS", date(2017, 5, 10), max_step=None)
    assert [p for p, _ in calls if os.path.dirname(p) == months_dir and os.path.basename(p) != "days.parquet"] == []


# ---- (15) summary counts the reason; the day command uses the rule ----

def test_summary_counts_coarse_price(world, tmp_path, capsys):
    out = str(tmp_path / "summary_301")
    assert br.summary(world, out, log=lambda *_: None) == 0
    summ = pd.read_csv(os.path.join(out, "summary.csv"), dtype=str).set_index("reason")
    closed = pd.read_csv(os.path.join(out, "closed_days.csv"), dtype=str, keep_default_na=False)
    assert int(summ.loc["COARSE_PRICE", "stock-days"]) == 10
    assert int(summ.loc["COARSE_PRICE", "stocks"]) == 10
    row = closed[(closed["symbol"] == "INDOTHAI") & (closed["date"] == "2017-01-04")]
    assert len(row) == 1 and row.iloc[0]["reasons"] == "COARSE_PRICE"
    row = closed[(closed["symbol"] == "COARSEHOLE") & (closed["date"] == "2017-10-11")]
    assert len(row) == 1 and row.iloc[0]["reasons"] == "HOLE|COARSE_PRICE"
    # the day command keeps its form and uses the rule by itself
    audit = os.path.join(world, "analysis", AUDIT_NAME)
    assert br.main(["day", "INDOTHAI", "2017-01-04", "--folder", world, "--audit", audit]) == 0
    text = capsys.readouterr().out.strip()
    assert text == "date=2017-01-04 source=KITE tradable=False reasons=COARSE_PRICE source_reason="


# ---- (16) stores byte for byte the same ----

def test_stores_byte_for_byte_same(world, tmp_path):
    before = tree_hashes(world)
    br.day_rules("INDOTHAI", date(2017, 1, 4), date(2017, 1, 4), folder=world)
    br.day_rules("INDOTHAI", date(2017, 1, 4), date(2017, 1, 4), folder=world, max_step=0.06)
    br.day_rules("INDOTHAI", date(2017, 1, 4), date(2017, 1, 4), folder=world, max_step=None)
    br.day_rules("MONTHS", date(2017, 1, 1), date(2017, 12, 31), folder=world)
    br.day_rules("ICICISTOCK", date(2017, 7, 5), date(2017, 7, 5), folder=world)
    br.day_rules("DHANSTOCK", date(2017, 7, 6), date(2017, 7, 7), folder=world)
    assert br.summary(world, str(tmp_path / "out_301"), log=lambda *_: None) == 0
    assert tree_hashes(world) == before


# ---- (17) random days against a slow, simple loop written from the rule text ----

def slow_price_step(prices):
    u = sorted(set(round(p, 4) for p in prices if p > 0))
    diffs = [round(b - a, 4) for a, b in zip(u, u[1:])]
    diffs = [x for x in diffs if x > 0.0005]
    return min(diffs) if diffs else None


def slow_coarse(day, bars_by_day, factor, nse_close):
    """The rule of TASK #301 as a slow Python loop from the text: True = COARSE_PRICE."""
    if not (factor > 1.02):
        return False
    if not (nse_close is not None and nse_close > 0):
        return False
    month = [p for d, bs in bars_by_day.items() if d.year == day.year and d.month == day.month
             for b in bs for p in (b["open"], b["high"], b["low"], b["close"]) if p > 0]
    step = None
    if len(set(round(p, 4) for p in month)) >= 10:
        step = slow_price_step(month)
    if step is None:
        year = [p for d, bs in bars_by_day.items() if d.year == day.year
                for b in bs for p in (b["open"], b["high"], b["low"], b["close"]) if p > 0]
        step = slow_price_step(year)
    if step is None:
        return True
    return step * factor / nse_close > 0.01 + 1e-9


def set_bhav_closes(folder, sym, closes):
    for year in sorted({d.year for d in closes}):
        p = os.path.join(folder, "NSE_CM_bhav", f"{year}.parquet")
        df = pq.read_table(p).to_pandas()
        dates = [sm.as_date(x) for x in df["date"]]
        for i, (isin, d) in enumerate(zip(df["isin"], dates)):
            if isin == ISIN[sym] and d in closes:
                df.at[i, "close"] = closes[d]
        pq.write_table(pa.Table.from_pandas(df, preserve_index=False), p)
        old = time.time() - 600
        os.utime(p, (old, old))


def test_random_days_match_slow_loop(world):
    f = world
    rng = np.random.default_rng(301)
    n_closed = n_open = 0
    for sym in ("RANDOMA", "RANDOMB"):
        sid = sm.lookup(sym, f)[0]
        all_dates = STOCK_DAYS[sym]
        picks = sorted(rng.choice(len(all_dates), size=45, replace=False).tolist())
        days = [all_dates[i] for i in picks]
        grids = {}
        for d in all_dates:
            ym = (d.year, d.month)
            if ym not in grids:
                base = float(rng.choice([3.0, 10.0, 25.0, 100.0, 500.0]))
                step = float(rng.choice([0.01, 0.05, 0.10, 0.25, 1.0]))
                n = int(rng.integers(1, 14))
                grids[ym] = [round(base + step * k, 4) for k in range(n)]
        plan = {}
        sources = {"KITE": ([], {}), "ICICI": ([], {})}
        for j, d in enumerate(days):
            source = "KITE" if sym == "RANDOMA" or j % 2 == 0 else "ICICI"
            levels = grids[(d.year, d.month)]
            prices = [levels[int(rng.integers(0, len(levels)))] for _ in range(int(rng.integers(1, 6)))]
            if rng.random() < 0.15:
                prices.append(0.0)
            factor = float(rng.choice([1.0, 1.01, 1.03, 1.5, 2.0, 3.5, 9.9, 50.0, 0.5]))
            bars = bars_for(d, prices)
            row = (kite_row if source == "KITE" else icici_row)(d, prices, factor)
            rows, bars_by_day = sources[source]
            rows.append(row)
            bars_by_day[d] = bars
            plan[d] = (source, factor, bars)
        bars_kite = sources["KITE"][1]
        bars_icici = sources["ICICI"][1]
        closes = {}
        for d in days:
            source, factor, bars = plan[d]
            bbd = bars_kite if source == "KITE" else bars_icici
            if rng.random() < 0.1:
                closes[d] = 0.0
                continue
            month_prices = [p for x, bs in bbd.items() if x.year == d.year and x.month == d.month
                            for b in bs for p in (b["open"], b["high"], b["low"], b["close"]) if p > 0]
            step = None
            if len(set(round(p, 4) for p in month_prices)) >= 10:
                step = slow_price_step(month_prices)
            if step is None:
                year_prices = [p for x, bs in bbd.items() if x.year == d.year
                               for b in bs for p in (b["open"], b["high"], b["low"], b["close"]) if p > 0]
                step = slow_price_step(year_prices)
            if step is None:
                closes[d] = 50.0
                continue
            ratio = float(rng.choice([0.002, 0.004, 0.008, 0.012, 0.02, 0.05, 0.2]))
            ratio *= float(rng.uniform(0.85, 1.15))
            if abs(ratio - 0.01) < 1e-4:
                ratio *= 1.5
            closes[d] = round(step * factor / ratio, 2) or 0.01
        set_bhav_closes(f, sym, closes)
        for source in ("KITE", "ICICI"):
            rows, bars_by_day = sources[source]
            if rows:
                write_source(f, sid, source, rows, bars_by_day)
        t = br.day_rules(sym, min(days), max(days), folder=f)
        got = {r.date: r.reasons for r in t.itertuples(index=False)}
        for d in days:
            source, factor, _ = plan[d]
            bbd = bars_kite if source == "KITE" else bars_icici
            want = slow_coarse(d, bbd, factor, closes[d])
            assert got[d] == ("COARSE_PRICE" if want else ""), (sym, d)
            if want:
                n_closed += 1
            else:
                n_open += 1
    assert n_closed >= 5 and n_open >= 5
