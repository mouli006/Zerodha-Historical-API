"""backfill/equity/backtest_rules.py (#297): the backtest rules, part 1 (read only), on a synthetic world in tmp_path
built with the real builders (bhavcopy parquet, security master, adjustment factors, exit list, index files),
hand-written Kite days.parquet rows, special sessions, exit values and audit folders. No network; .env is never read;
every store is only read."""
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
from backfill.equity import audit as audit_module
from backfill.equity import audit_minutes as am
from backfill.equity import backtest_rules as br
from backfill.equity import exit_values as ev
from backfill.equity import exits as ex
from backfill.equity import index_membership as im
from backfill.equity import minute_combined as mc
from backfill.equity import minute_plan as mp
from backfill.equity import minute_store as ms
from backfill.equity import security_master as sm
from backfill.equity import special_sessions as ss
from backfill.locks import RunLock
from tests.test_equity_minute_download import COLUMNS, HEADERS, weekdays


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    def refuse(*a, **k):
        raise AssertionError("a test tried to reach the network")
    monkeypatch.setattr(requests.Session, "request", refuse)
    monkeypatch.setattr(config, "load_env", lambda: {})


def weekdays_between(a, b):
    out, d = [], a
    while d <= b:
        if d.weekday() < 5:
            out.append(d)
        d += timedelta(days=1)
    return out


ALL_2026 = weekdays_between(date(2026, 1, 1), date(2026, 12, 31))
DEC1_IDX = ALL_2026.index(date(2026, 12, 1))
SHORT19_DATES = ALL_2026[DEC1_IDX - 19:DEC1_IDX + 1]        # 19 traded days before 2026-12-01, and the day
LAST_DAY = date(2027, 2, 26)
TEST_DAYS = weekdays_between(date(2026, 9, 1), date(2026, 12, 31))


def vol_fn(value, special=None, special_value=None):
    return lambda d: special_value if special is not None and d == special else value


STOCKS = {
    "VOLSTOCK": dict(isin="INE297A01011", dates=TEST_DAYS, close=100.0,
                     volume=vol_fn(1000, date(2026, 12, 1), 2000)),
    "SPLITIN": dict(isin="INE297A01012", dates=TEST_DAYS, close=50.0,
                    volume=lambda d: 1000 if d >= date(2026, 11, 20) else 500),
    "SPLITAFTER": dict(isin="INE297A01013", dates=TEST_DAYS, close=75.0,
                       volume=vol_fn(1000, date(2026, 12, 1), 1500)),
    "SHORT19": dict(isin="INE297A01014", dates=SHORT19_DATES, close=80.0, volume=vol_fn(1000)),
    "ELPROINTL": dict(isin="INE297A01015", dates=weekdays_between(date(2026, 1, 1), date(2026, 11, 17)),
                      close=123.45, volume=vol_fn(5000)),
    "BONDADA": dict(isin="INE297A01016", dates=weekdays_between(date(2026, 8, 10), LAST_DAY), close=200.0,
                    volume=vol_fn(10000)),
    "BPCL": dict(isin="INE297A01017", dates=weekdays_between(date(2025, 10, 15), date(2025, 10, 31)),
                 close=1500.0, volume=vol_fn(100000)),
    "BHARATFIN": dict(isin="INE297A01018", dates=weekdays_between(date(2015, 10, 1), date(2015, 10, 9)),
                      close=500.0, volume=vol_fn(20000)),
    "DATAPATTNS": dict(isin="INE297A01019", dates=weekdays_between(date(2023, 5, 10), date(2023, 5, 19)),
                       close=900.0, volume=vol_fn(30000)),
    "SYRMA": dict(isin="INE297A01020", dates=weekdays_between(date(2026, 10, 26), date(2026, 12, 8)),
                  close=400.0, volume=vol_fn(40000)),
    "THIN": dict(isin="INE297A01021",
                 dates=weekdays_between(date(2020, 3, 11), date(2020, 3, 13))
                 + weekdays_between(date(2021, 2, 22), date(2021, 2, 24)), close=10.0, volume=vol_fn(5)),
    "MWSTOCK": dict(isin="INE297A01022", dates=weekdays_between(date(2020, 3, 12), date(2020, 3, 13)),
                    close=20.0, volume=vol_fn(5000)),
    "GAPSTOCK": dict(isin="INE297A01023", dates=weekdays_between(date(2026, 11, 9), date(2026, 11, 12)),
                     close=30.0, volume=vol_fn(5000)),
    "P257STOCK": dict(isin="INE297A01024", dates=weekdays_between(date(2026, 11, 18), date(2026, 11, 23)),
                      close=40.0, volume=vol_fn(5000)),
    "ZEROSTOCK": dict(isin="INE297A01025", dates=weekdays_between(date(2026, 11, 23), date(2026, 11, 25)),
                         close=50.0, volume=vol_fn(5000)),
    "MULTISTOCK": dict(isin="INE297A01026", dates=weekdays_between(date(2026, 11, 25), date(2026, 11, 27)),
                       close=60.0, volume=vol_fn(5000)),
}
MISSING_KITE_DAY = ("MULTISTOCK", date(2026, 11, 26))


def bhav_rows():
    rows = []
    for sym, s in STOCKS.items():
        vol = s["volume"]
        for d in s["dates"]:
            p = s["close"]
            v = vol(d) if callable(vol) else vol
            rows.append({"date": d, "symbol": sym, "series": "EQ", "isin": s["isin"], "open": p, "high": p,
                         "low": p, "close": p, "last": p, "prev_close": p, "volume": v, "turnover": p * v,
                         "trades": 10, "fin_id": "1", "format": "old"})
    return rows


def write_kite(folder, sid):
    for sym, s in STOCKS.items():
        rows = []
        for d in s["dates"]:
            if (sym, d) == MISSING_KITE_DAY:
                continue
            rows.append({"date": d, "minute_rows": 375, "check": "OK",
                         "minute_volume": 999999.0 if sym == "VOLSTOCK" else 100.0,
                         "kind": "MULTIPLICATIVE", "ratio": 1.0, "kite_multiplier": np.nan,
                         "kite_difference": np.nan, "minute_scale": 1.0})
        path = ms.stock_dir(folder, sid[sym])
        os.makedirs(path, exist_ok=True)
        ms.write_days(pd.DataFrame(rows, columns=mc.KITE_COLUMNS), os.path.join(path, ms.DAYS_FILE))


def hole_row(sid, sym, day, **kw):
    row = {c: "" for c in am.HOLE_COLUMNS}
    row.update(security_id=sid, symbol=sym, date=str(day), source="KITE", expected_from="09:15",
               expected_to="15:29", expected_bars=375, first_bar="09:15", last_bar="15:29", label="")
    row.update(kw)
    return row


def audit_files(out, rows, last_checked="2026-12-08", check=None, columns=am.HOLE_COLUMNS, stocks="3,162", **info):
    os.makedirs(out, exist_ok=True)
    pd.DataFrame(rows, columns=columns).to_csv(os.path.join(out, "minute_holes.csv"), index=False,
                                               lineterminator="\n")
    with open(os.path.join(out, "run_info.json"), "w", encoding="utf-8") as fh:
        json.dump({"minute_holes": check or {"ran": True, "errors": 0}, **info}, fh)
    line = f"  equity: stocks {stocks}, traded stock-days 5,259,256"
    with open(os.path.join(out, "report.txt"), "w", encoding="utf-8") as fh:
        fh.write("Flags (not gaps):\n" + line + (f", newest Kite day {last_checked}" if last_checked else "") + "\n")
    return str(out)


def write_audit(folder, sid, name, rows, last_checked="2026-12-08"):
    return audit_files(os.path.join(folder, "analysis", name), rows, last_checked)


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
    sid = {s: sm.lookup(s, folder)[0] for s in STOCKS}
    adj_dir = os.path.join(folder, "adjustments")
    os.makedirs(adj_dir, exist_ok=True)
    pd.DataFrame([
        {"security_id": sid["SPLITIN"], "ex_date": "2026-11-20", "action": "ADD", "factor": "2", "note": "#297 test"},
        {"security_id": sid["SPLITAFTER"], "ex_date": "2026-12-15", "action": "ADD", "factor": "2",
         "note": "#297 test after day"},
    ], columns=adj.MANUAL_COLUMNS).to_csv(os.path.join(adj_dir, adj.MANUAL), index=False, lineterminator="\n")
    adj.build(folder, log=lambda *_: None)
    ref = os.path.join(folder, "NSE_CM_bhav", "reference")
    os.makedirs(ref, exist_ok=True)
    for name, cols in HEADERS.items():
        pd.DataFrame([], columns=cols).to_csv(os.path.join(ref, name), index=False, lineterminator="\n")
    ex.build(folder, log=lambda *_: None)
    # the exit value data copy: ELPROINTL zero after its last day (P207)
    with open(ev.data_copy(folder), "w", encoding="utf-8", newline="") as fh:
        fh.write(ev.FILE_HEADER if hasattr(ev, "FILE_HEADER") else "security_id,last_date,symbol,value,why\n")
        fh.write(f"{sid['ELPROINTL']},2026-11-17,ELPROINTL,ZERO,P207 test: no proof of value\n")
    # special sessions: BPCL Muhurat, THIN outage (P291), the two-reasons test day
    with open(ss.data_copy(folder), "w", encoding="utf-8", newline="") as fh:
        fh.write(",".join(ss.COLUMNS) + "\n")
        for d, kind, start, end in ((date(2025, 10, 21), "MUHURAT", "18:15", "19:15"),
                                    (date(2021, 2, 24), "OUTAGE", "09:15", "17:00"),
                                    (date(2026, 11, 26), "OUTAGE", "09:15", "15:30")):
            fh.write(f"{d},{ss.WEEKDAYS[d.weekday()]},{kind},{start},{end},yes,test,#297\n")
    out = im.out_dir(folder)
    os.makedirs(out, exist_ok=True)
    pq.write_table(pa.Table.from_pandas(pd.DataFrame(columns=im.MEMBERSHIP_COLUMNS), preserve_index=False),
                   os.path.join(out, "nifty_membership.parquet"))
    pq.write_table(pa.Table.from_pandas(pd.DataFrame(columns=im.AMFI_COLUMNS).astype(str), preserve_index=False),
                   os.path.join(out, "amfi.parquet"))
    cov = {i: {"first": None, "last": None, "why": "no current list"} for i in im.INDEXES}
    for i in ("NIFTY 50", "NIFTY 500"):
        cov[i] = {"first": str(date(2015, 10, 1)), "last": str(LAST_DAY), "reliable_from": str(date(2015, 10, 1))}
    with open(os.path.join(out, "build_info.json"), "w", encoding="utf-8") as fh:
        json.dump({"coverage": cov}, fh)
    write_kite(folder, sid)
    rows = [
        hole_row(sid["BHARATFIN"], "BHARATFIN", date(2015, 10, 6), first_bar="12:30", last_bar="15:29",
                 longest_gap_from="09:15", longest_gap_to="12:30", longest_gap_min=195, label="LATE_START"),
        hole_row(sid["DATAPATTNS"], "DATAPATTNS", date(2023, 5, 15), last_bar="15:29",
                 longest_gap_from="11:46", longest_gap_to="15:10", longest_gap_min=204, label="INSIDE_GAP"),
        hole_row(sid["SYRMA"], "SYRMA", date(2026, 11, 2), last_bar="15:14",
                 longest_gap_from="15:15", longest_gap_to="15:30", longest_gap_min=15, label="EARLY_END"),
        hole_row(sid["SYRMA"], "SYRMA", date(2026, 12, 7), last_bar="15:14",
                 longest_gap_from="15:15", longest_gap_to="15:30", longest_gap_min=15, label="EARLY_END"),
        hole_row(sid["MWSTOCK"], "MWSTOCK", date(2020, 3, 13), longest_gap_from="10:00",
                 longest_gap_to="13:20", longest_gap_min=200, label="MARKET_WIDE"),
        hole_row(sid["GAPSTOCK"], "GAPSTOCK", date(2026, 11, 10), longest_gap_from="10:00",
                 longest_gap_to="10:14", longest_gap_min=14, label="SHORT_DAY"),
        hole_row(sid["GAPSTOCK"], "GAPSTOCK", date(2026, 11, 11), longest_gap_from="10:00",
                 longest_gap_to="10:15", longest_gap_min=15, label="INSIDE_GAP"),
        hole_row(sid["P257STOCK"], "P257STOCK", date(2026, 11, 19), longest_gap_min=0, label="SHORT_DAY"),
        hole_row(sid["P257STOCK"], "P257STOCK", date(2026, 11, 20), longest_gap_min=0, label="CLOSING_AUCTION"),
        hole_row(sid["ZEROSTOCK"], "ZEROSTOCK", date(2026, 11, 24), longest_gap_min=0,
                 label="ALL_ZERO_VOLUME"),
        hole_row(sid["MULTISTOCK"], "MULTISTOCK", date(2026, 11, 26), longest_gap_from="10:00",
                 longest_gap_to="10:30", longest_gap_min=30, label="ALL_ZERO_VOLUME|INSIDE_GAP"),
        hole_row(sid["MWSTOCK"], "MWSTOCK", date(2026, 11, 26), longest_gap_min=120, label="MARKET_WIDE"),
    ]
    write_audit(folder, sid, "audit_2026-12-08", [], last_checked="2026-12-08")   # plain: older than _b
    write_audit(folder, sid, "audit_2026-12-08_b", rows, last_checked="2026-12-08")
    return sid


@pytest.fixture(scope="module")
def base(tmp_path_factory):
    folder = str(tmp_path_factory.mktemp("rules297") / "data")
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


def row_of(t, d):
    hit = t[t["date"] == d]
    assert len(hit) == 1
    return hit.iloc[0]


def tree_hashes(folder):
    out = {}
    for root, _, names in os.walk(folder):
        for name in names:
            path = os.path.join(root, name)
            with open(path, "rb") as fh:
                out[os.path.relpath(path, folder)] = hashlib.sha256(fh.read()).hexdigest()
    return out


# ---- P207: a held share after the last day ----

def test_p207_elprointl_exit_value(world):
    day = rules(world, "ELPROINTL", date(2026, 11, 17))
    r = day.iloc[0]
    assert (r["tradable"], r["reasons"]) == (True, "")
    on_last = br.held_value("ELPROINTL", date(2026, 11, 17), world)
    assert (on_last["source"], on_last["price"], on_last["as_of"]) == ("DAY", 123.45, date(2026, 11, 17))
    # a closed day before the last day: the last close before it
    before = br.held_value("ELPROINTL", date(2026, 11, 15), world)     # a Sunday
    assert before["source"] == "LAST_KNOWN" and before["price"] == 123.45
    assert before["as_of"] == date(2026, 11, 13)
    # after the last day of a stock in the exit list: exit_values decides (ZERO here), not the last close
    after = br.held_value("ELPROINTL", date(2026, 11, 18), world)
    assert (after["source"], after["price"], after["value"], after["as_of"]) == \
        ("EXIT", 0.0, "ZERO", date(2026, 11, 17))
    with pytest.raises(KeyError):
        br.held_value("S999999", date(2026, 11, 18), world)


def test_held_value_across_a_split_without_a_close(world):
    """No close from the ex-date 20 Nov on: the last close, of 19 Nov, is in old shares, so one new share is half."""
    sid = sm.lookup("SPLITIN", world)[0]
    path = os.path.join(world, "NSE_CM_bhav", "2026.parquet")
    df = pd.read_parquet(path)
    gone = (df["symbol"] == "SPLITIN") & df["date"].astype(str).between("2026-11-20", "2026-11-24")
    df = df[~gone].reset_index(drop=True)
    pq.write_table(pa.Table.from_pandas(df, preserve_index=False), path)
    before = br.held_value(sid, date(2026, 11, 19), world)
    after = br.held_value(sid, date(2026, 11, 20), world)
    assert (before["source"], before["price"]) == ("DAY", 50.0)
    assert (after["source"], after["as_of"], after["price"]) == ("LAST_KNOWN", date(2026, 11, 19), 25.0)


# ---- P41 / P67 / P85 / P170: NSE volume, never the minute volume ----

def test_p41_p67_p85_p170_minute_volume_not_used(world):
    sid = sm.lookup("VOLSTOCK", world)[0]
    days = pd.read_parquet(os.path.join(ms.stock_dir(world, sid), ms.DAYS_FILE))
    dec1 = days[days["date"].astype(str).str.startswith("2026-12-01")].iloc[0]
    assert float(dec1["minute_volume"]) == 999999.0             # differs from the NSE volume (2000)
    for share, want in ((0.1, 100), (0.25, 250), (0.5, 500), (1.0, 1000)):
        res = br.volume_limit("VOLSTOCK", date(2026, 12, 1), share, world)
        assert res["median_volume"] == 1000.0                   # the 20 earlier NSE days, never the minute bars
        assert res["day_volume"] == 2000.0                      # the NSE volume of the day itself
        assert res["shares"] == want                            # min(1000, 2000) x share, rounded down


# ---- P291: 13 March 2020 closes a thin stock too; 24 Feb 2021 is a special session ----

def test_p291_market_wide_closes_thin_stock_too(world):
    thin = rules(world, "THIN", date(2020, 3, 13)).iloc[0]
    assert (thin["tradable"], thin["reasons"], thin["source"]) == (False, "MARKET_WIDE", "KITE")
    mw = rules(world, "MWSTOCK", date(2020, 3, 13)).iloc[0]
    assert (mw["tradable"], mw["reasons"]) == (False, "MARKET_WIDE")
    open_day = rules(world, "THIN", date(2020, 3, 12)).iloc[0]
    assert (open_day["tradable"], open_day["reasons"]) == (True, "")
    outage = rules(world, "THIN", date(2021, 2, 24)).iloc[0]
    assert (outage["tradable"], outage["reasons"]) == (False, "SPECIAL_SESSION")


# ---- P293: 375 bars, 226 traded ----

def test_p293_375_bars_226_traded():
    ts = pd.date_range("2026-11-18 09:15", periods=375, freq="min")
    volume = [100 if i < 226 else 0 for i in range(375)]
    bars = pd.DataFrame({"ts": ts, "open": 10.0, "high": 10.0, "low": 10.0, "close": 10.0, "volume": volume})
    tm = br.traded_minutes(bars)
    assert tm.loc[date(2026, 11, 18)] == 226
    tb = br.traded_bars(bars)
    assert len(tb) == 226 and (tb["volume"] > 0).all()


# ---- P248: BHANDARI 2 Dec 2026 09:25 ----

def bhandari_bars():
    rows = [
        ("2026-12-02 09:24", 2.00, 100),
        ("2026-12-02 09:25", 2.50, 100),       # the minute ts itself: never used
        ("2026-12-02 09:26", 9.99, 0),         # zero volume: never fills
        ("2026-12-02 09:26", 2.60, 50),        # one source's 09:26
        ("2026-12-02 09:27", 2.23, 100),       # the other source's close
        ("2026-12-02 09:28", 8.00, 100),       # only the first two fill bars count
    ]
    return pd.DataFrame([{"ts": pd.Timestamp(t), "open": c, "high": c, "low": c, "close": c, "volume": v}
                         for t, c, v in rows])


def test_p248_bhandari_fill_price(world):
    bars = bhandari_bars()
    buy = br.fill_price(bars, "2026-12-02 09:25", "BUY")
    sell = br.fill_price(bars, "2026-12-02 09:25", "SELL")
    second = pd.Timestamp("2026-12-02 09:27")
    assert buy == (2.60, second)
    assert sell == (2.23, second)


# ---- P262: BPCL on a Muhurat day ----

def test_p262_bpcl_muhurat_day(world):
    m = rules(world, "BPCL", date(2025, 10, 21)).iloc[0]
    assert (m["tradable"], m["reasons"]) == (False, "SPECIAL_SESSION")
    normal = rules(world, "BPCL", date(2025, 10, 20)).iloc[0]
    assert (normal["tradable"], normal["reasons"]) == (True, "")


# ---- P257: CLOSING_AUCTION and SHORT_DAY alone stay open ----

def test_p257_closing_auction_alone_stays_tradable(world):
    ca = rules(world, "P257STOCK", date(2026, 11, 20)).iloc[0]
    assert (ca["tradable"], ca["reasons"]) == (True, "")
    sd = rules(world, "P257STOCK", date(2026, 11, 19)).iloc[0]
    assert (sd["tradable"], sd["reasons"]) == (True, "")


# ---- P92: BONDADA, first NSE date, not the age of the company ----

def test_p92_bondada_known_since(world):
    ks = br.known_since("BONDADA", world)
    assert ks["first_date"] == date(2026, 8, 10)
    assert ks["note"] == "first NSE date, not the age of the company"
    assert "new" not in ks["note"].lower()


# ---- P294 / P295: the audit's real holes ----

def test_p294_bharatfin_late_start_hole(world):
    r = rules(world, "BHARATFIN", date(2015, 10, 6)).iloc[0]
    assert (r["tradable"], r["reasons"]) == (False, "HOLE")


def test_p295_datapattns_inside_gap_hole(world):
    r = rules(world, "DATAPATTNS", date(2023, 5, 15)).iloc[0]
    assert (r["tradable"], r["reasons"]) == (False, "HOLE")


# ---- the hole threshold and the old-era F&O closing part ----

def test_gap_14_stays_open_and_15_closes(world):
    r14 = rules(world, "GAPSTOCK", date(2026, 11, 10)).iloc[0]
    assert (r14["tradable"], r14["reasons"]) == (True, "")
    r15 = rules(world, "GAPSTOCK", date(2026, 11, 11)).iloc[0]
    assert (r15["tradable"], r15["reasons"]) == (False, "HOLE")


def test_syrma_old_era_closing_part(world):
    open_day = rules(world, "SYRMA", date(2026, 11, 2)).iloc[0]
    assert (open_day["tradable"], open_day["reasons"]) == (True, "")
    closed_day = rules(world, "SYRMA", date(2026, 12, 7)).iloc[0]
    assert (closed_day["tradable"], closed_day["reasons"]) == (False, "HOLE")


# ---- reason order, NO_TRADES, NO_MINUTES source_reason ----

def test_two_reasons_fixed_order(world):
    r = rules(world, "MULTISTOCK", date(2026, 11, 26)).iloc[0]
    assert r["source"] == "NONE"
    assert r["reasons"] == "NO_MINUTES|SPECIAL_SESSION|MARKET_WIDE|HOLE|NO_TRADES"
    assert r["source_reason"] == "NO_KITE_ROW+NOT_IN_ICICI_PLAN"
    assert bool(r["tradable"]) is False
    one = rules(world, "ZEROSTOCK", date(2026, 11, 24)).iloc[0]
    assert (one["tradable"], one["reasons"]) == (False, "NO_TRADES")


# ---- NOT_AUDITED ----

def test_day_after_the_audit_is_not_audited(world):
    r = rules(world, "BONDADA", date(2026, 12, 9)).iloc[0]      # audit last checked day: 2026-12-08
    assert (r["tradable"], r["reasons"], r["source"]) == (False, "NOT_AUDITED", "KITE")
    same = rules(world, "BONDADA", date(2026, 12, 8)).iloc[0]
    assert (same["tradable"], same["reasons"]) == (True, "")


# ---- load_audit ----

def test_load_audit_newest_b_and_errors(world, tmp_path):
    aud = br.load_audit(world)
    assert aud.attrs["audit"] == "audit_2026-12-08_b"           # _b beats the plain name of the same day
    assert aud.attrs["last_checked_day"] == date(2026, 12, 8)
    assert len(aud) == 12
    assert list(aud["date"][:1]) == [date(2015, 10, 6)]
    # no audit at all
    empty = str(tmp_path / "no_audit")
    os.makedirs(empty)
    with pytest.raises(br.BacktestRulesError) as err:
        br.load_audit(empty)
    assert str(err.value) and not str(err.value).endswith("[]")
    def refused(name, **kw):
        path = audit_files(tmp_path / name, [], **kw)
        with pytest.raises(br.BacktestRulesError) as err:
            br.load_audit(world, audit=path)
        return str(err.value)
    assert br.load_audit(world, audit=audit_files(tmp_path / "good", [])).attrs["last_checked_day"] == date(2026, 12, 8)
    assert "longest_gap_min" in refused("col", columns=[c for c in am.HOLE_COLUMNS if c != "longest_gap_min"])
    # the report does not name the newest day, or names no date: an error, never a guess
    for name, last in (("nodate", None), ("none", "None")):
        assert "newest Kite day" in refused(name, last_checked=last)
    # the hole check did not run, or ended with errors: an empty list would open every day
    for name, check in (("notrun", {"ran": False, "errors": 0}), ("errors", {"ran": True, "errors": 2})):
        assert "did not run without errors" in refused(name, check=check)
    # the hole check ran out of time (13 Dec 2026: 200,437 suspect days not read): such days have no row
    assert "did not read 7 suspect days" in refused("notread", check={"ran": True, "errors": 0,
                                                                      "days": {"checked": 9, "not_read": 7}})
    audit_files(tmp_path / "allread", [], check={"ran": True, "errors": 0, "days": {"checked": 9, "not_read": 0}})
    assert len(br.load_audit(world, audit=str(tmp_path / "allread"))) == 0
    # a store changed during the audit (audit.py: NOT VALID, exit code 2)
    assert "not valid" in refused("moved", stores_changed=["Kite store"])
    assert "not valid" in refused("code2", stores_changed=[], exit_code=2)
    audit_files(tmp_path / "gaps", [], stores_changed=[], exit_code=1)              # 1 = gaps, a valid audit
    assert len(br.load_audit(world, audit=str(tmp_path / "gaps"))) == 0
    # an audit of one stock only (--stocks RELIANCE): every other stock would count as clean
    assert "run a full audit" in refused("partial", stocks="1")
    for name in br.AUDIT_FILES:
        path = audit_files(tmp_path / ("no_" + name), [])
        os.remove(os.path.join(path, name))
        with pytest.raises(br.BacktestRulesError, match="Missing audit file"):
            br.load_audit(world, audit=path)


def test_the_newest_day_line_is_the_audits_own():
    """The text load_audit looks for is the one audit.py writes into report.txt."""
    with open(audit_module.__file__, encoding="utf-8") as fh:
        text = fh.read()
    assert "equity: stocks {e['stocks']:,}, traded stock-days" in text and "newest Kite day {e['newest_kite']}" in text
    assert '"stores_changed": moved' in text and '"exit_code": code' in text


# ---- volume_limit: share, split / bonus, 19 earlier days ----

def test_share_refused(world):
    for bad in (0, 1.1, None, -0.5, 2.0):
        with pytest.raises(ValueError):
            br.volume_limit("VOLSTOCK", date(2026, 12, 1), bad, world)


def test_split_inside_20_days_and_split_after_day(world):
    inside = br.volume_limit("SPLITIN", date(2026, 12, 1), 0.5, world)
    assert (inside["median_volume"], inside["day_volume"], inside["shares"]) == (1000.0, 1000.0, 500)
    after = br.volume_limit("SPLITAFTER", date(2026, 12, 1), 0.5, world)
    assert (after["median_volume"], after["day_volume"], after["shares"]) == (1000.0, 1500.0, 500)


def test_a_quiet_day_is_the_limit(world):
    """The day's own NSE volume (400) is below the 20-day median (1,000): it limits the order."""
    path = os.path.join(world, "NSE_CM_bhav", "2026.parquet")
    df = pd.read_parquet(path)
    df.loc[(df["symbol"] == "VOLSTOCK") & (df["date"].astype(str) == "2026-12-01"), "volume"] = 400
    pq.write_table(pa.Table.from_pandas(df, preserve_index=False), path)
    res = br.volume_limit("VOLSTOCK", date(2026, 12, 1), 0.5, world)
    assert (res["median_volume"], res["day_volume"], res["shares"]) == (1000.0, 400.0, 200)


def test_volume_limit_exact_decimal(world):
    """0.29 x 1,000 is 290 shares, although 0.29 is not exact as a float (0.29 x 100 = 28.999...)."""
    assert br.volume_limit("VOLSTOCK", date(2026, 11, 30), 0.29, world)["shares"] == 290
    for share, want in ((0.29, 29), (0.57, 57), (0.58, 58)):
        assert int(br.Decimal(str(share)) * br.Decimal(str(100.0))) == want


def test_19_earlier_days_give_0(world):
    res = br.volume_limit("SHORT19", date(2026, 12, 1), 0.5, world)
    assert (res["shares"], res["day_volume"]) == (0, 1000.0)


# ---- fill_price: BUY / SELL, last minute, zero volume ----

def test_fill_price_buy_and_sell():
    ts = [pd.Timestamp("2026-12-02 09:30"), pd.Timestamp("2026-12-02 09:31")]
    bars = pd.DataFrame({"ts": ts, "open": [10.0, 11.0], "high": [10.0, 11.0], "low": [10.0, 11.0],
                         "close": [10.0, 11.0], "volume": [5, 5]})
    assert br.fill_price(bars, "2026-12-02 09:29", "BUY") == (11.0, ts[1])
    assert br.fill_price(bars, "2026-12-02 09:29", "SELL") == (10.0, ts[1])
    assert br.fill_price(bars, "2026-12-02 09:30", "BUY") is None        # only one bar left


def test_fill_price_last_minute_is_none():
    ts = pd.date_range("2026-12-02 09:15", periods=375, freq="min")      # 09:15 .. 15:29
    bars = pd.DataFrame({"ts": ts, "open": 10.0, "high": 10.0, "low": 10.0, "close": 10.0, "volume": 1})
    assert br.fill_price(bars, ts[-1], "BUY") is None
    assert br.fill_price(bars, ts[-1], "SELL") is None


def test_fill_never_on_the_next_day():
    ts = [pd.Timestamp("2026-12-02 15:29"), pd.Timestamp("2026-12-03 09:15"), pd.Timestamp("2026-12-03 09:16")]
    bars = pd.DataFrame({"ts": ts, "open": 10.0, "high": 10.0, "low": 10.0, "close": 10.0, "volume": 5})
    assert br.fill_price(bars, "2026-12-02 15:28", "BUY") is None


def test_fill_with_the_loaders_time_zone():
    """load_minute_best gives bars with the IST zone: a plain ts, an IST ts and a UTC ts mean the same minute."""
    bars = bhandari_bars()
    aware = bars.assign(ts=bars["ts"].dt.tz_localize("Asia/Kolkata"))
    want = (2.60, pd.Timestamp("2026-12-02 09:27", tz="Asia/Kolkata"))
    for ts in ("2026-12-02 09:25", pd.Timestamp("2026-12-02 09:25", tz="Asia/Kolkata"),
               pd.Timestamp("2026-12-02 03:55", tz="UTC")):
        assert br.fill_price(aware, ts, "BUY") == want
    assert br.fill_price(bars, pd.Timestamp("2026-12-02 03:55", tz="UTC"), "BUY") == (2.60, want[1].tz_localize(None))
    assert br.traded_minutes(aware).to_dict() == {date(2026, 12, 2): 5}


def test_zero_volume_bars_never_fill():
    rows = [
        ("2026-12-02 09:25", 9.00, 100),      # ts itself
        ("2026-12-02 09:26", 5.00, 0),        # zero volume
        ("2026-12-02 09:27", 6.00, 0),        # zero volume
        ("2026-12-02 09:28", 2.00, 10),
        ("2026-12-02 09:29", 3.00, 10),
    ]
    bars = pd.DataFrame([{"ts": pd.Timestamp(t), "open": c, "high": c, "low": c, "close": c, "volume": v}
                         for t, c, v in rows])
    assert br.fill_price(bars, "2026-12-02 09:25", "BUY") == (3.00, pd.Timestamp("2026-12-02 09:29"))
    only_zero = bars.iloc[[1, 2]]
    assert br.fill_price(only_zero, "2026-12-02 09:25", "SELL") is None


# ---- read only: the stores are byte for byte the same afterwards ----

def test_store_files_byte_for_byte_same(world, tmp_path):
    before = tree_hashes(world)
    br.day_rules("BPCL", date(2025, 10, 15), date(2025, 10, 31), folder=world)
    br.day_rules("MULTISTOCK", date(2026, 11, 25), date(2026, 11, 27), folder=world)
    br.load_audit(world)
    br.volume_limit("VOLSTOCK", date(2026, 12, 1), 0.25, world)
    br.known_since("BONDADA", world)
    br.held_value("ELPROINTL", date(2026, 11, 18), world)
    out = str(tmp_path / "out")
    assert br.summary(world, out, log=lambda *_: None) == 0
    assert tree_hashes(world) == before


# ---- summary, its refusals and the command ----

def test_summary_files_and_refuses_existing(tmp_path, world):
    out = str(tmp_path / "summary_297")
    assert not os.path.exists(out)
    assert br.summary(world, out, log=lambda *_: None) == 0
    summ = pd.read_csv(os.path.join(out, "summary.csv"), dtype=str)
    closed = pd.read_csv(os.path.join(out, "closed_days.csv"), dtype=str, keep_default_na=False)
    assert list(summ.columns) == ["reason", "stock-days", "stocks"]
    assert list(closed.columns) == ["security_id", "symbol", "date", "source", "reasons"]
    s = summ.set_index("reason")
    assert int(s.loc["MARKET_WIDE", "stock-days"]) >= 1
    assert int(s.loc["MARKET_WIDE", "stocks"]) >= 1
    row = closed[(closed["symbol"] == "THIN") & (closed["date"] == "2020-03-13")]
    assert len(row) == 1 and row.iloc[0]["reasons"] == "MARKET_WIDE"
    multi = closed[(closed["symbol"] == "MULTISTOCK") & (closed["date"] == "2026-11-26")]
    assert len(multi) == 1 and multi.iloc[0]["reasons"] == "NO_MINUTES|SPECIAL_SESSION|MARKET_WIDE|HOLE|NO_TRADES"
    # an existing output folder is refused
    before = tree_hashes(out)
    assert br.summary(world, out, log=lambda *_: None) == 2
    assert tree_hashes(out) == before


def test_summary_refuses_while_a_store_is_written(tmp_path, world):
    copy = str(tmp_path / "busy_data")
    shutil.copytree(world, copy)
    out = str(tmp_path / "busy_out")
    lock = RunLock(os.path.join(copy, "equity_1min", ".lock"))
    lock.acquire("test writer")
    try:
        assert br.summary(copy, out, log=lambda *_: None) == 2
        assert not os.path.exists(out)
    finally:
        lock.release()


def test_summary_refuses_when_a_writer_came_and_went(tmp_path, world, monkeypatch):
    copy, out = str(tmp_path / "went_data"), str(tmp_path / "went_out")
    shutil.copytree(world, copy)
    real, done = br.day_rules, []

    def day_rules(*a, **k):
        if not done:
            done.append(1)
            lock = RunLock(os.path.join(copy, "equity_1min", ".lock"))
            lock.acquire("test writer")
            lock.release()
        return real(*a, **k)
    monkeypatch.setattr(br, "day_rules", day_rules)
    said = []
    assert br.summary(copy, out, log=said.append) == 2
    assert not os.path.exists(out) and "a store was written during the run" in said[0]


# ---- one symbol, two security_ids (KAUSHALYA, VERTOZ) ----

def test_a_symbol_of_two_security_ids(world):
    """KAUSHALYA: the older security_id until 11 Jan 2024 (close 9.85), a later one with this symbol from 6 Feb 2024.
    Only the later one has minute data. Every rule must mean the one that had the symbol on that day."""
    rows = []
    for sym, isin, first, last, close, volume in (
            ("KAUSHALYA", "INE297B01011", date(2023, 11, 1), date(2024, 1, 11), 9.85, 1000),
            ("KAUSHALYA", "INE297B01029", date(2024, 2, 6), date(2024, 3, 29), 900.0, 50),
            ("OTHER2024", "INE297B01037", date(2023, 11, 1), date(2024, 3, 29), 10.0, 5)):    # keeps the market open
        rows += [{"date": d, "symbol": sym, "series": "EQ", "isin": isin, "open": close, "high": close,
                  "low": close, "close": close, "last": close, "prev_close": close, "volume": volume,
                  "turnover": close * volume, "trades": 10, "fin_id": "1", "format": "old"}
                 for d in weekdays_between(first, last)]
    df = pd.DataFrame(rows, columns=COLUMNS)
    for year, part in df.groupby(df["date"].map(lambda x: x.year)):
        p = os.path.join(world, "NSE_CM_bhav", f"{year}.parquet")
        if os.path.isfile(p):
            part = pd.concat([pd.read_parquet(p), part])
        pq.write_table(pa.Table.from_pandas(part.reset_index(drop=True), preserve_index=False), p)
        os.utime(p, (time.time() - 600,) * 2)
    sm.build(world, log=lambda *_: None)
    adj.build(world, log=lambda *_: None)
    ex.build(world, log=lambda *_: None)
    old, new = (sm.security_id_for("KAUSHALYA", d, world) for d in (date(2024, 1, 11), date(2024, 3, 1)))
    assert old and new and old != new and sm.lookup("KAUSHALYA", world) == sorted((old, new))
    os.makedirs(ms.stock_dir(world, new), exist_ok=True)
    ms.write_days(pd.DataFrame([], columns=mc.KITE_COLUMNS), os.path.join(ms.stock_dir(world, new), ms.DAYS_FILE))
    day = date(2024, 1, 11)
    value = br.held_value("KAUSHALYA", day, world)
    assert (value["security_id"], value["source"], value["price"]) == (old, "DAY", 9.85)
    limit = br.volume_limit("KAUSHALYA", day, 0.1, world)
    assert limit == {"shares": 100, "median_volume": 1000.0, "day_volume": 1000.0}
    assert br.day_rules("KAUSHALYA", day, day, folder=world).attrs["security_id"] == old
    assert br.held_value("KAUSHALYA", date(2024, 3, 1), world)["security_id"] == new
    # no day, or a day on which nobody had the symbol: an error, never a guess
    for ask in (lambda: br.known_since("KAUSHALYA", world), lambda: br.day_rules("KAUSHALYA", None, None, folder=world),
                lambda: br.held_value("KAUSHALYA", date(2020, 1, 1), world)):
        with pytest.raises(br.BacktestRulesError, match="pass the security_id"):
            ask()
    assert br.known_since(old, world)["first_date"] == date(2023, 11, 1)


def test_cli_day_and_summary(world, tmp_path, capsys):
    audit = os.path.join(world, "analysis", "audit_2026-12-08_b")
    for bad in (["NOSUCH", "2025-10-21"], ["BPCL", "21-10-2025x"]):
        assert br.main(["day", *bad, "--folder", world, "--audit", audit]) == 2
        assert "Not run:" in capsys.readouterr().out
    code = br.main(["day", "BPCL", "2025-10-21", "--folder", world, "--audit", audit])
    assert code == 0
    text = capsys.readouterr().out
    assert "SPECIAL_SESSION" in text and "tradable=False" in text
    out = str(tmp_path / "cli_summary")
    assert br.main(["summary", "--folder", world, "--out", out]) == 0
    assert os.path.isfile(os.path.join(out, "summary.csv"))
    assert os.path.isfile(os.path.join(out, "closed_days.csv"))
    assert br.main(["summary", "--folder", world, "--out", out]) == 2
