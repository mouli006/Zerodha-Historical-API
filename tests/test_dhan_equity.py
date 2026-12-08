"""#260 part 1: the Dhan equity client, scrip-master matching, store, daily update and the Dhan-vs-Kite compare
(backfill/equity/dhan_*.py, dhan_equity.py) on a synthetic world in tmp_path: a bhavcopy store, the security master
built with the real builder, a small Kite store, a fake scrip master and a fake Dhan client. No network (requests is
refused); the repo's secrets file is never read (conftest points config at a throwaway one)."""
import os
from datetime import date, datetime, timedelta

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import requests
from kiteconnect import exceptions as kex

import config
import dhan_equity as cli
from backfill import fetch
from backfill.equity import dhan_client as dc
from backfill.equity import dhan_scrip as dsc
from backfill.equity import dhan_store as ds
from backfill.equity import dhan_update as du
from backfill.equity import minute_plan as mp
from backfill.equity import minute_store as ms
from backfill.equity import security_master as sm
from backfill.locks import RunLock
from tests.test_equity_minute_download import COLUMNS, FastStop

IST = mp.IST
TOKEN = "SECRET-DHAN-EQ-TOKEN"
D1, D2 = date(2026, 12, 1), date(2026, 12, 2)
NOW = datetime(2026, 12, 2, 21, 0, tzinfo=IST)
# symbol: isin, series, Dhan rows [(security id, series)], bars on a day (375 normal, 360 = F&O stock ending 15:14)
STOCKS = {
    "RELI": dict(isin="INE001A01011", series="EQ", dhan=[("2885", "EQ")], bars=360, base=1500.0),
    "SMALL": dict(isin="INE002A01011", series="EQ", dhan=[("1001", "EQ")], bars=375, base=100.0),
    "BEONE": dict(isin="INE003A01011", series="BE", dhan=[("1002", "BE"), ("1003", "EQ")], bars=375, base=50.0),
    "GONE": dict(isin="INE004A01011", series="BZ", dhan=[], bars=375, base=10.0),
    "AMB": dict(isin="INE005A01011", series="EQ", dhan=[("1004", "EQ"), ("1005", "EQ")], bars=375, base=20.0),
    "ETFX": dict(isin="INF006A01011", series="EQ", dhan=[("1006", "EQ")], bars=375, base=30.0),
}
SCRIP_HEADER = "EXCH_ID,SEGMENT,SECURITY_ID,ISIN,INSTRUMENT,UNDERLYING_SYMBOL,SYMBOL_NAME,SERIES"


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    def refuse(*a, **k):
        raise AssertionError("a test tried to reach the network")
    monkeypatch.setattr(requests.Session, "request", refuse)
    monkeypatch.setattr(fetch, "STOP", FastStop())


def candles(day, n, base):
    """n Dhan candles from 09:15 (IST datetimes), close rising 0.05 a minute, volume 100 each."""
    t0 = datetime(day.year, day.month, day.day, 9, 15, tzinfo=IST)
    out = []
    for i in range(n):
        p = round(base + 0.05 * i, 2)
        out.append({"date": t0 + timedelta(minutes=i), "open": p, "high": round(p + 0.1, 2),
                    "low": round(p - 0.1, 2), "close": p, "volume": 100})
    return out


def bhav_of(day, sym):
    s = STOCKS[sym]
    c = candles(day, s["bars"], s["base"] + (1 if day == D2 else 0))
    high, low, last = max(x["high"] for x in c), min(x["low"] for x in c), c[-1]["close"]
    if s["bars"] == 360:
        last = round(last * 1.004, 2)          # the closing auction moved the last price (RELIANCE in the sample)
    return {"open": c[0]["open"], "high": high, "low": low, "close": last, "last": last, "volume": 100 * len(c) + 500}


def bhav_store_rows(days=(D1, D2)):
    rows = []
    for d in days:
        for sym, s in STOCKS.items():
            b = bhav_of(d, sym)
            rows.append({"date": d, "symbol": sym, "series": s["series"], "isin": s["isin"], **b, "prev_close": b["close"],
                         "turnover": 1e7, "trades": 1, "fin_id": "1", "format": "new"})
        rows.append({"date": d, "symbol": "DEBT1", "series": "N1", "isin": "INE999Z01011", "open": 1.0, "high": 1.0,
                     "low": 1.0, "close": 1.0, "last": 1.0, "prev_close": 1.0, "volume": 1, "turnover": 1.0,
                     "trades": 1, "fin_id": "1", "format": "new"})
    return rows


def build_world(folder, days=(D1, D2)):
    store = os.path.join(folder, "NSE_CM_bhav")
    os.makedirs(store, exist_ok=True)
    pq.write_table(pa.Table.from_pandas(pd.DataFrame(bhav_store_rows(days), columns=COLUMNS), preserve_index=False),
                   os.path.join(store, "2026.parquet"))
    sm.build(folder, log=lambda *_: None)
    return {s: sm.lookup(s, folder)[0] for s in STOCKS}


def scrip_csv():
    lines = [SCRIP_HEADER]
    for sym, s in STOCKS.items():
        for sid, ser in s["dhan"]:
            lines.append(f"NSE,E,{sid},{s['isin']},EQUITY,{sym},{sym} LTD,{ser}")
    lines.append(f"BSE,E,9001,{STOCKS['SMALL']['isin']},EQUITY,SMALL,SMALL LTD,A")       # another exchange
    lines.append(f"NSE,D,9002,{STOCKS['SMALL']['isin']},FUTSTK,SMALL,SMALL FUT,NA")      # another segment
    return ("\n".join(lines) + "\n").encode()


class Resp:
    def __init__(self, status, data=None, content=b""):
        self.status_code, self._data, self.content = status, data, content

    def json(self):
        if self._data is None:
            raise ValueError("no json")
        return self._data


def scrip_get(calls=None, fail=False):
    def get(url, timeout=None):
        if calls is not None:
            calls.append(url)
        if fail:
            raise requests.ConnectionError("down")
        return Resp(200, content=scrip_csv())
    return get


class FakeDhan:
    """historical_data like DhanEquityClient: candles per Dhan id; errors[id] = exception to raise."""

    def __init__(self, errors=None):
        self.calls = 0
        self.asked = []
        self.errors = errors or {}
        self.by_id = {sid: sym for sym, s in STOCKS.items() for sid, _ in s["dhan"]}

    def historical_data(self, token, start, end, interval="minute", continuous=False, oi=False):
        self.calls += 1
        self.asked.append((token, start, end))
        if token in self.errors:
            raise self.errors[token]
        sym = self.by_id[token]
        s = STOCKS[sym]
        return candles(start.date(), s["bars"], s["base"] + (1 if start.date() == D2 else 0))


@pytest.fixture
def world(tmp_path):
    folder = str(tmp_path / "data")
    sids = build_world(folder)
    return folder, sids


def run(folder, **kw):
    kw.setdefault("now", NOW)
    kw.setdefault("get", scrip_get())
    kw.setdefault("client", FakeDhan())
    kw.setdefault("log", lambda *a, **k: None)
    return du.update(folder, **kw)


# ---- client ----

@pytest.fixture
def http(monkeypatch):
    seen = {"post": [], "replies": []}

    def post(url, json=None, headers=None, timeout=None):
        seen["post"].append((url, json, headers))
        return seen["replies"].pop(0)

    monkeypatch.setattr(dc.requests, "post", post)
    return seen


def test_client_request_and_candles(http):
    ts = int(datetime(2026, 12, 1, 9, 15, tzinfo=IST).timestamp())
    http["replies"].append(Resp(200, {"open": [10], "high": [11], "low": [9], "close": [10.5], "volume": [7],
                                      "timestamp": [ts]}))
    c = dc.DhanEquityClient(TOKEN)
    out = c.intraday("2885", D1)
    url, body, headers = http["post"][0]
    assert url == "https://api.dhan.co/v2/charts/intraday"
    assert body == {"securityId": "2885", "exchangeSegment": "NSE_EQ", "instrument": "EQUITY", "interval": "1",
                    "oi": False, "fromDate": "2026-12-01 09:00:00", "toDate": "2026-12-01 16:00:00"}
    assert headers["access-token"] == TOKEN
    assert out == [{"date": datetime(2026, 12, 1, 9, 15, tzinfo=IST), "open": 10, "high": 11, "low": 9,
                    "close": 10.5, "volume": 7}]
    assert c.calls == 1 and TOKEN not in repr(c)


@pytest.mark.parametrize("status,data,exc,code", [
    (401, {}, kex.TokenException, 403),
    (400, {"errorCode": "DH-901", "errorMessage": "bad token"}, kex.TokenException, 403),
    (400, {"errorCode": "806", "errorMessage": "not subscribed"}, kex.TokenException, 403),
    (400, {"errorCode": "807", "errorMessage": "expired"}, kex.TokenException, 403),
    (403, {"errorCode": "DH-902", "errorMessage": "no plan"}, kex.PermissionException, 403),
    (429, {}, kex.KiteException, 429),
    (400, {"errorCode": "DH-904", "errorMessage": "slow down"}, kex.KiteException, 429),
    (400, {"errorCode": "805", "errorMessage": "too many"}, kex.KiteException, 429),
    (502, {}, kex.NetworkException, 503),
    (400, {"errorCode": "DH-908", "errorMessage": "server"}, kex.NetworkException, 503),
    (400, {"errorCode": "DH-905", "errorMessage": "bad input"}, kex.InputException, 400),
    (400, {"errorCode": "813", "errorMessage": "invalid SecurityId"}, kex.InputException, 400),
])
def test_client_error_map(http, status, data, exc, code):
    http["replies"].append(Resp(status, data))
    with pytest.raises(exc) as e:
        dc.DhanEquityClient(TOKEN).intraday("2885", D1)
    assert e.value.code == code
    assert TOKEN not in str(e.value)


def test_client_no_data_is_empty(http):
    http["replies"] += [Resp(400, {"errorCode": "DH-907", "errorMessage": "no data present"}),
                        Resp(200, {"open": [], "timestamp": []})]
    c = dc.DhanEquityClient(TOKEN)
    assert c.intraday("2885", D1) == [] and c.intraday("2885", D2) == []


def test_fetch_chunk_stops_retries_and_fails(http):
    lim = fetch.RateLimiter(100)
    c = dc.DhanEquityClient(TOKEN)
    http["replies"].append(Resp(401, {}))
    with pytest.raises(fetch.AuthStop) as e:
        fetch.fetch_chunk(c, lim, "2885", *du.day_window(D1), "minute")
    assert TOKEN not in str(e.value)
    http["replies"] += [Resp(429, {}), Resp(200, {"open": [], "timestamp": []})]
    assert fetch.fetch_chunk(c, lim, "2885", *du.day_window(D1), "minute") == []
    assert lim.rate < 100
    http["replies"].append(Resp(400, {"errorCode": "813", "errorMessage": "invalid"}))
    with pytest.raises(fetch.ChunkFailed):
        fetch.fetch_chunk(c, lim, "2885", *du.day_window(D1), "minute")


def test_token_rule_and_env_dir(tmp_path):
    now = datetime(2026, 12, 2, 12, 0, tzinfo=IST)
    assert dc.token_ok({}, now)[0] == ""
    assert dc.token_ok({"DHAN_ACCESS_TOKEN": TOKEN, "DHAN_TOKEN_EXPIRY": "2026-12-02T09:00:00"}, now)[0] == ""
    tok, why = dc.token_ok({"DHAN_ACCESS_TOKEN": TOKEN, "DHAN_TOKEN_EXPIRY": "2026-12-03T09:00:00"}, now)
    assert tok == TOKEN and why == ""
    assert TOKEN not in dc.token_ok({"DHAN_ACCESS_TOKEN": TOKEN, "DHAN_TOKEN_EXPIRY": "2026-12-01T09:00:00"}, now)[1]
    with open(tmp_path / dc.ENV_FILE, "w", encoding="utf-8") as f:
        f.write("# comment\nDHAN_ACCESS_TOKEN='abc'\nFNO_RAW_DHAN=D:\\x\n")
    assert dc.read_env(str(tmp_path)) == {"DHAN_ACCESS_TOKEN": "abc", "FNO_RAW_DHAN": "D:\\x"}
    assert dc.read_env(str(tmp_path / "none")) == {}
    assert dc.read_env() == config.load_env()


# ---- scrip master ----

def test_scrip_match_rules(tmp_path):
    frame = dsc.nse_equity(dsc.read(scrip_csv()))
    assert set(frame["SECURITY_ID"]) == {"2885", "1001", "1002", "1003", "1004", "1005", "1006"}
    uni = [{"security_id": f"S{i:06d}", "symbol": sym, "series": s["series"], "isin": s["isin"]}
           for i, (sym, s) in enumerate(STOCKS.items())]
    got = {r["symbol"]: r for r in dsc.match(uni, frame)}
    assert (got["RELI"]["match"], got["RELI"]["dhan_id"]) == ("ISIN", "2885")
    assert (got["BEONE"]["match"], got["BEONE"]["dhan_id"]) == ("ISIN", "1002")      # series BE kept
    assert "series BE kept" in got["BEONE"]["note"]
    assert (got["AMB"]["match"], got["AMB"]["dhan_id"]) == ("AMBIGUOUS", "1004|1005")
    assert (got["GONE"]["match"], got["GONE"]["dhan_id"]) == ("NOT_IN_DHAN", "")


def test_scrip_missing_column_refused():
    with pytest.raises(dsc.ScripError):
        dsc.read(b"EXCH_ID,SEGMENT,SECURITY_ID\nNSE,E,1\n")


def test_scrip_saved_reused_and_fallback(tmp_path):
    ref = str(tmp_path / "ref")
    calls = []
    f1, p1, how = dsc.get_master(ref, D1, get=scrip_get(calls), log=lambda *_: None)
    assert how == "downloaded" and os.path.isfile(p1) and len(calls) == 1
    with open(p1, "rb") as f:
        assert f.read() == scrip_csv()                                        # saved unchanged
    _, p2, how = dsc.get_master(ref, D1, get=scrip_get(calls), log=lambda *_: None)
    assert (p2, how, len(calls)) == (p1, "reused", 1)                         # same day: no download, no overwrite
    lines = []
    _, p3, how = dsc.get_master(ref, D2, get=scrip_get(fail=True), log=lines.append)
    assert (p3, how) == (p1, "fallback") and "download failed" in lines[0]
    with pytest.raises(dsc.ScripError):
        dsc.get_master(str(tmp_path / "empty"), D2, get=scrip_get(fail=True), log=lambda *_: None)


def test_scrip_dry_run_writes_nothing(tmp_path):
    ref = str(tmp_path / "ref")
    _, where, how = dsc.get_master(ref, D1, write=False, get=scrip_get(), log=lambda *_: None)
    assert (where, how) == ("memory", "downloaded") and not os.path.exists(ref)


# ---- store and labels ----

def info(sym, day=D1, match="ISIN"):
    s = STOCKS[sym]
    return {"date": day, "symbol": sym, "series": s["series"], "isin": s["isin"], "dhan_id": "1", "match": match}


def test_labels_normal_auction_and_others():
    ok = ds.day_row(ds.minute_frame(candles(D1, 375, 100.0)), info("SMALL"), bhav_of(D1, "SMALL"))
    assert ok["check"] == "OK" and ok["session_rows"] == 375 and ok["bars_outside"] == 0
    assert (ok["first_bar"], ok["last_bar"]) == ("09:15", "15:29")
    assert ok["high_off_pct"] == 0 and ok["low_off_pct"] == 0
    fo = ds.day_row(ds.minute_frame(candles(D1, 360, 1500.0)), info("RELI"), bhav_of(D1, "RELI"))
    assert fo["check"] == "CLOSING_AUCTION" and fo["last_bar"] == "15:14"
    b = dict(bhav_of(D1, "SMALL"), last=bhav_of(D1, "SMALL")["last"] * 1.01, high=200.0, volume=100)
    bad = ds.day_row(ds.minute_frame(candles(D1, 375, 100.0)), info("SMALL"), b)
    assert bad["check"] == "HIGHLOW_DIFF|CLOSE_DIFF|VOLUME_DIFF"
    extra = candles(D1, 375, 100.0) + [{"date": datetime(2026, 12, 1, 15, 45, tzinfo=IST), "open": 1.0,
                                        "high": 1.0, "low": 1.0, "close": 1.0, "volume": 1}]
    ex = ds.day_row(ds.minute_frame(extra), info("SMALL"), bhav_of(D1, "SMALL"))
    assert ex["check"] == "EXTRA_SESSION" and ex["bars_outside"] == 1 and ex["minute_rows"] == 376
    empty = ds.day_row(ds.empty_minutes(), info("SMALL"), bhav_of(D1, "SMALL"))
    assert empty["check"] == "MINUTE_EMPTY" and empty["minute_rows"] == 0
    nid = ds.day_row(ds.empty_minutes(), info("GONE", match="NOT_IN_DHAN"), bhav_of(D1, "GONE"))
    assert nid["check"] == "NOT_IN_DHAN" and nid["bhav_last"] == bhav_of(D1, "GONE")["last"]


def test_store_write_read_skip_refetch(tmp_path):
    root = str(tmp_path / "dhan")
    f1 = ds.minute_frame(candles(D1, 375, 100.0))
    r1 = ds.day_row(f1, info("SMALL"), bhav_of(D1, "SMALL"))
    assert ds.write_day(root, "S000001", D1, f1, r1) == 0
    f2 = ds.minute_frame(candles(D2, 375, 101.0))
    ds.write_day(root, "S000001", D2, f2, ds.day_row(f2, info("SMALL", D2), bhav_of(D2, "SMALL")))
    days = ds.read_days(root, "S000001")
    assert list(days["date"]) == [D1, D2] and list(days["minute_rows"]) == [375, 375]
    m = ds.load_minute_dhan("S000001", D1, D2, root)
    assert len(m) == 750 and set(m["source"]) == {"DHAN"} and m["ts"].is_monotonic_increasing
    assert len(ds.load_minute_dhan("S000001", D2, D2, root)) == 375
    with pytest.raises(FileExistsError):
        ds.write_day(root, "S000001", D1, f1, r1)
    f1b = ds.minute_frame(candles(D1, 370, 100.0))
    n = ds.write_day(root, "S000001", D1, f1b, ds.day_row(f1b, info("SMALL"), bhav_of(D1, "SMALL")), refetch=True,
                     stamp="T1")
    assert n == 375
    arch = os.path.join(ds.archive_dir(root), "refetch_T1")
    assert len(pq.read_table(os.path.join(arch, "S000001_2026-12-01.parquet"))) == 375
    assert len(pq.read_table(os.path.join(arch, "S000001_2026-12-01_days.parquet"))) == 1
    assert len(ds.load_minute_dhan("S000001", D1, D1, root)) == 370
    assert not [n for n in os.listdir(ds.stock_dir(root, "S000001")) if n.endswith(".tmp")]


def test_store_orphan_bars_replaced(tmp_path):
    """Bars of a day without a days row (a run killed between the two writes) are replaced, not doubled."""
    root = str(tmp_path / "dhan")
    path = ds.stock_dir(root, "S000001")
    os.makedirs(path)
    ms.write_minutes(ds.minute_frame(candles(D1, 375, 100.0)), os.path.join(path, "2026.parquet"))
    f = ds.minute_frame(candles(D1, 375, 100.0))
    assert ds.write_day(root, "S000001", D1, f, ds.day_row(f, info("SMALL"), bhav_of(D1, "SMALL"))) == 375
    assert len(ds.load_minute_dhan("S000001", D1, D1, root)) == 375


# ---- update ----

def test_update_happy_path(world):
    folder, sids = world
    lines = []
    fake = FakeDhan()
    res = run(folder, client=fake, log=lines.append)
    s = res["stats"]
    assert res["exit"] == 0 and s["target"] == "2026-12-02"                    # newest bhavcopy day
    assert (s["universe"], s["not_stock"]) == (5, 1)                          # ETFX left out, DEBT1 not EQ/BE/BZ
    assert (s["matched"], s["not_in_dhan"], s["ambiguous"]) == (3, 1, 1)
    assert (s["fetched"], s["empty"], s["failed"], s["calls"], s["not_in_dhan_rows"]) == (3, 0, 0, 3, 1)
    assert s["matched"] + s["not_in_dhan"] + s["ambiguous"] == s["universe"]
    assert sorted(t for t, _, _ in fake.asked) == ["1001", "1002", "2885"]
    assert all(a == datetime(2026, 12, 2, 9, 0) and b == datetime(2026, 12, 2, 16, 0) for _, a, b in fake.asked)
    root = ds.out_dir(folder)
    reli = ds.read_days(root, sids["RELI"]).iloc[0]
    assert (reli["session_rows"], reli["check"], reli["dhan_id"]) == (360, "CLOSING_AUCTION", "2885")
    assert ds.read_days(root, sids["SMALL"]).iloc[0]["check"] == "OK"
    assert ds.read_days(root, sids["GONE"]).iloc[0]["check"] == "NOT_IN_DHAN"
    assert ds.read_days(root, sids["AMB"]) is None and ds.read_days(root, sids["ETFX"]) is None
    ids = pd.read_csv(os.path.join(ds.reference_dir(root), "dhan_ids_2026-12-02.csv"), dtype=str,
                      keep_default_na=False)
    assert len(ids) == 5 and set(ids["match"]) == {"ISIN", "NOT_IN_DHAN", "AMBIGUOUS"}
    assert os.path.isfile(os.path.join(ds.reference_dir(root), "api-scrip-master-detailed_2026-12-02.csv"))
    db = ds.Progress(root)
    try:
        assert [r["status"] for r in db.runs()] == ["DONE"]
        assert sorted(r["status"] for r in db.days()) == ["AMBIGUOUS", "DONE", "DONE", "DONE", "NOT_IN_DHAN"]
    finally:
        db.close()
    text = "\n".join(map(str, lines))
    assert "Labels: CLOSING_AUCTION 1, OK 2" in text and TOKEN not in text


def test_update_rerun_fetches_only_missing_and_target(world):
    folder, sids = world
    run(folder, target=D1)
    fake = FakeDhan()
    res = run(folder, target=D1, client=fake)
    assert res["stats"]["calls"] == 0 and res["stats"]["skipped"] == 4      # 3 fetched + 1 NOT_IN_DHAN row
    res = run(folder, target=D2, client=fake)
    assert res["stats"]["calls"] == 3
    assert list(ds.read_days(ds.out_dir(folder), sids["SMALL"])["date"]) == [D1, D2]
    res = run(folder, target=D1, client=fake, refetch=True)
    assert res["stats"]["calls"] == 3 and res["stats"]["replaced_bars"] == 360 + 375 + 375
    assert os.listdir(ds.archive_dir(ds.out_dir(folder)))


def test_update_failed_stock_exit_1_and_retry(world):
    folder, sids = world
    fake = FakeDhan({"1001": kex.InputException("Dhan 813: invalid", code=400)})
    res = run(folder, client=fake)
    assert res["exit"] == 1 and res["stats"]["failed"] == 1 and res["stats"]["fetched"] == 2
    assert ds.read_days(ds.out_dir(folder), sids["SMALL"]) is None
    res = run(folder, client=FakeDhan())
    assert res["exit"] == 0 and res["stats"]["calls"] == 1


def test_update_stop_answer_exit_3_keeps_days(world):
    folder, sids = world
    fake = FakeDhan({"2885": kex.TokenException("Dhan DH-901: invalid", code=403)})
    lines = []
    res = run(folder, client=fake, log=lines.append)
    assert res["exit"] == 3 and res["stats"]["stop"]
    stored = [s for s in STOCKS if ds.read_days(ds.out_dir(folder), sids[s]) is not None]
    assert stored == ["BEONE", "GONE"]                    # AMB, BEONE, GONE, RELI (stop) ...: SMALL never asked
    assert [t for t, _, _ in fake.asked] == ["1002", "2885"]
    db = ds.Progress(ds.out_dir(folder))
    try:
        assert db.runs()[-1]["status"] == "STOPPED"
    finally:
        db.close()


def test_update_rate_limit_is_counted(world):
    folder, _ = world

    class Once(FakeDhan):
        def historical_data(self, token, *a, **k):
            if token == "1001" and not getattr(self, "done", False):
                self.done = True
                self.calls += 1
                raise kex.KiteException("Dhan DH-904: slow", code=429)
            return super().historical_data(token, *a, **k)
    res = run(folder, client=Once())
    assert res["exit"] == 0 and res["stats"]["n429"] == 1 and res["stats"]["calls"] == 4


def test_dry_run_no_calls_nothing_written(world):
    folder, _ = world
    fake, calls = FakeDhan(), []
    res = run(folder, client=fake, dry_run=True, get=scrip_get(calls))
    assert res["dry_run"] and fake.calls == 0 and len(calls) == 1
    assert res["stats"]["calls_planned"] == 3
    assert not os.path.exists(ds.out_dir(folder))


def test_update_refuses_missing_bhavcopy(world):
    folder, _ = world
    with pytest.raises(du.DhanUpdateError, match="No EQ / BE / BZ bhavcopy rows for 2026-12-03"):
        run(folder, target=date(2026, 12, 3))
    assert not os.path.exists(ds.out_dir(folder))


@pytest.mark.parametrize("lock", ["own", "kite", "update", "bhav", "master", "fno"])
def test_update_refuses_each_lock(world, monkeypatch, tmp_path, lock):
    folder, _ = world
    fno = str(tmp_path / "fno_dhan")
    monkeypatch.setattr(dc, "read_env", lambda env_dir=None: {"FNO_RAW_DHAN": fno})
    path = {"own": ds.lock_path(ds.out_dir(folder)), "kite": mp.lock_path(folder),
            "update": os.path.join(folder, "equity_update.lock"),
            "bhav": os.path.join(folder, "NSE_CM_bhav", ".lock"),
            "master": os.path.join(sm.out_dir(folder), ".lock"),
            "fno": os.path.join(fno, "with_zero_volume", "NIFTY_FnO_1min", ".lock")}[lock]
    held = RunLock(path).acquire("test")
    fake = FakeDhan()
    try:
        with pytest.raises(du.Busy):
            run(folder, client=fake)
        assert cli.main(["update", "--folder", folder]) == 4
    finally:
        held.release()
    assert fake.calls == 0


def test_cli_exit_codes(world, tmp_path):
    folder, _ = world
    root = ds.out_dir(folder)
    os.makedirs(ds.reference_dir(root))
    today = datetime.now(IST).date()
    with open(dsc.saved_path(ds.reference_dir(root), today), "wb") as f:
        f.write(scrip_csv())
    assert cli.main(["update", "--folder", folder]) == 3                     # no token in the throwaway settings
    assert cli.main(["update", "--folder", folder, "--target", "2026-12-05"]) == 2
    assert cli.main(["update", "--folder", folder, "--root", os.path.join(du.REPO, "x")]) == 2
    with pytest.raises(SystemExit) as e:
        cli.main(["update", "--folder", "relative"])
    assert e.value.code == 2
    with pytest.raises(SystemExit):
        cli.main(["update", "--speed", "6"])
    assert cli.main(["update", "--folder", folder, "--dry-run"]) == 0


# ---- compare ----

def write_kite(folder, sid, day, cands):
    path = ms.stock_dir(folder, sid)
    os.makedirs(path, exist_ok=True)
    ms.write_minutes(ms.minute_frame(cands), os.path.join(path, f"{day.year}.parquet"))
    days = pd.DataFrame([{"date": day, "symbol": "X", "series": "EQ", "minute_rows": len(cands),
                          "kind": "MULTIPLICATIVE", "ratio": 1.0, "kite_multiplier": 1.0, "kite_difference": 0.0,
                          "vol_ratio": 1.0, "minute_scale": 1.0, "minute_volume_scale": 1.0, "check": "OK"}])
    ms.write_days(days, os.path.join(path, ms.DAYS_FILE))


def test_compare_numbers_flags_and_free_folder(world):
    folder, sids = world
    run(folder, target=D1)
    write_kite(folder, sids["SMALL"], D1, candles(D1, 375, 100.0))                      # equal to Dhan
    moved = candles(D1, 375, 50.0)
    moved[-1] = dict(moved[-1], close=round(moved[-1]["close"] * 1.01, 2))              # last close 1 % up
    write_kite(folder, sids["RELI"], D1, candles(D1, 360, 1500.0)[:350])                # 10 bars fewer
    write_kite(folder, sids["AMB"], D1, candles(D1, 375, 20.0))                         # only Kite
    write_kite(folder, sids["BEONE"], D1, moved)
    lines = []
    res = du.compare(folder, D1, log=lines.append)
    assert res["out"].endswith("dhan_vs_kite_2026-12-01")
    df = pd.read_csv(os.path.join(res["out"], "days.csv"), dtype={"flags": str}, keep_default_na=False)
    by = df.set_index("security_id")
    small = by.loc[sids["SMALL"]]
    assert (small["dhan_bars"], small["kite_bars"], small["both_bars"], small["flags"]) == (375, 375, 375, "")
    assert float(small["dclose_max_pct"]) == 0 and float(small["dhan_high_vs_bhav_pct"]) == 0
    assert by.loc[sids["RELI"]]["flags"] == "BARS" and by.loc[sids["RELI"]]["only_dhan"] == 10
    assert by.loc[sids["AMB"]]["flags"] == "ONE_SOURCE"
    assert by.loc[sids["GONE"]]["dhan_check"] == "NOT_IN_DHAN"
    beone = by.loc[sids["BEONE"]]
    assert beone["flags"] == "LAST_CLOSE" and float(beone["dclose_max_pct"]) == pytest.approx(0.99, abs=0.01)
    flags = pd.read_csv(os.path.join(res["out"], "flags.csv"))
    assert len(flags) == res["flagged"] == 3
    text = open(os.path.join(res["out"], "summary.md"), encoding="utf-8").read()
    assert "stocks with 0 flags" in text and "worst rows" in text
    res2 = du.compare(folder, D1, log=lambda *_: None)
    assert res2["out"].endswith("dhan_vs_kite_2026-12-01_b")                           # never overwritten


def test_compare_refuses_while_writing(world):
    folder, _ = world
    held = RunLock(mp.lock_path(folder)).acquire("test")
    try:
        with pytest.raises(du.Busy):
            du.compare(folder, D1, log=lambda *_: None)
    finally:
        held.release()


def test_compare_never_writes_the_stores(world):
    folder, sids = world
    run(folder, target=D1)
    write_kite(folder, sids["SMALL"], D1, candles(D1, 375, 100.0))
    before = {p: os.path.getmtime(p) for base in (ms.data_dir(folder), ds.data_dir(ds.out_dir(folder)))
              for p in (os.path.join(r, n) for r, _, ns in os.walk(base) for n in ns)}
    du.compare(folder, D1, log=lambda *_: None)
    after = {p: os.path.getmtime(p) for base in (ms.data_dir(folder), ds.data_dir(ds.out_dir(folder)))
             for p in (os.path.join(r, n) for r, _, ns in os.walk(base) for n in ns)}
    assert before == after


# ---- fix round 1: P246 (console) and P247 (zero-volume fill bars) ----

def illiquid(day, n, base, traded):
    """n Dhan candles from 09:15: the minutes in traded have a trade (volume 100, price base + 0.05 * i); every other
    minute is a zero-volume fill bar flat at the last traded price (what Dhan sends, BHANDARI in the sample)."""
    t0 = datetime(day.year, day.month, day.day, 9, 15, tzinfo=IST)
    out, last = [], base
    for i in range(n):
        if i in traded:
            last = round(base + 0.05 * i, 2)
            out.append({"date": t0 + timedelta(minutes=i), "open": last, "high": round(last + 0.1, 2),
                        "low": round(last - 0.1, 2), "close": last, "volume": 100})
        else:
            out.append({"date": t0 + timedelta(minutes=i), "open": last, "high": last, "low": last, "close": last,
                        "volume": 0})
    return out


def cp1252_streams(monkeypatch):
    import io
    import sys
    out = io.TextIOWrapper(io.BytesIO(), encoding="cp1252", newline="\n")
    err = io.TextIOWrapper(io.BytesIO(), encoding="cp1252", newline="\n")
    monkeypatch.setattr(sys, "stdout", out)
    monkeypatch.setattr(sys, "stderr", err)
    return out, err


def test_console_safe_cp1252(monkeypatch):
    out, err = cp1252_streams(monkeypatch)
    with pytest.raises(UnicodeEncodeError):
        print("Δ close", file=out)                          # the P246 crash, before the fix
    cli.console_safe()
    print("Δ close", file=out)
    print("Δ err", file=err)
    out.flush()
    err.flush()
    assert out.buffer.getvalue().endswith(b"? close\n") and err.buffer.getvalue() == b"? err\n"


def test_cli_compare_on_cp1252_console(world, monkeypatch):
    folder, sids = world
    run(folder, target=D1)
    write_kite(folder, sids["SMALL"], D1, candles(D1, 375, 100.0))
    out, _ = cp1252_streams(monkeypatch)
    assert cli.main(["compare", "--date", "2026-12-01", "--folder", folder]) == 0
    out.flush()
    assert b"? close per minute" in out.buffer.getvalue()
    res = os.path.join(folder, "analysis", "dhan_vs_kite_2026-12-01", "summary.md")
    assert "Δ close per minute" in open(res, encoding="utf-8").read()     # the file keeps the character


def test_fill_rows_counted_check_stays_ok():
    traded = set(range(0, 375, 3))                                              # 125 traded, 250 fills
    bars = illiquid(D1, 375, 100.0, traded)
    clean_bhav = {"open": bars[0]["open"], "high": max(x["high"] for x in bars), "low": min(x["low"] for x in bars),
                  "close": bars[-1]["close"], "last": bars[-1]["close"], "volume": sum(x["volume"] for x in bars)}
    thin = ds.day_row(ds.minute_frame(bars), info("SMALL"), clean_bhav)
    assert (thin["session_rows"], thin["traded_rows"], thin["fill_rows"]) == (375, 125, 250)
    assert thin["fill_rows"] > 0 and thin["check"] == "OK"                      # fill bars are counted, never a label
    assert "ZERO_VOLUME_FILL" not in ds.CHECKS
    assert thin["session_volume"] == 12500                                       # session numbers unchanged
    ok = ds.day_row(ds.minute_frame(candles(D1, 375, 100.0)), info("SMALL"), bhav_of(D1, "SMALL"))
    assert (ok["traded_rows"], ok["fill_rows"], ok["check"]) == (375, 0, "OK")
    zero_not_flat = candles(D1, 3, 100.0)
    zero_not_flat[1] = dict(zero_not_flat[1], volume=0)                          # volume 0 but high != low: no fill
    z = ds.day_row(ds.minute_frame(zero_not_flat), info("SMALL"), None)
    assert (z["traded_rows"], z["fill_rows"]) == (2, 0)
    nid = ds.day_row(ds.empty_minutes(), info("GONE", match="NOT_IN_DHAN"), bhav_of(D1, "GONE"))
    assert (nid["traded_rows"], nid["fill_rows"]) == (0, 0)
    df = ds.days_frame([thin, ok, nid])
    assert str(df["traded_rows"].dtype) == "int64" and str(df["fill_rows"].dtype) == "int64"


def put_dhan(root, sid, day, cands, sym="SMALL"):
    f = ds.minute_frame(cands)
    ds.write_day(root, sid, day, f, ds.day_row(f, info(sym, day), None))


def test_compare_fills_on_dhan_only_no_bars_flag(world):
    folder, sids = world
    root = ds.out_dir(folder)
    traded = set(range(0, 375, 5))                                              # 75 traded, 300 fills
    dh = illiquid(D1, 375, 100.0, traded)
    put_dhan(root, sids["SMALL"], D1, dh)
    write_kite(folder, sids["SMALL"], D1, [c for c in dh if c["volume"] > 0])  # Kite: the traded minutes only
    res = du.compare(folder, D1, log=lambda *_: None)
    df = pd.read_csv(os.path.join(res["out"], "days.csv"), dtype={"flags": str}, keep_default_na=False)
    r = df.set_index("security_id").loc[sids["SMALL"]]
    assert (r["dhan_bars"], r["kite_bars"], r["only_dhan"]) == (375, 75, 300)    # all-bars view: as before
    assert (r["dhan_traded"], r["kite_traded"], r["both_traded"]) == (75, 75, 75)
    assert (r["only_dhan_traded"], r["only_kite_traded"], r["fill_bars"]) == (0, 0, 300)
    assert "BARS" not in r["flags"] and float(r["dclose_max_pct"]) == 0
    text = open(os.path.join(res["out"], "summary.md"), encoding="utf-8").read()
    assert "## All bars" in text and "## Traded bars" in text and "fill bars in all: 300" in text


def test_compare_dclose_traded_in_both_only(world):
    folder, sids = world
    root = ds.out_dir(folder)
    traded = set(range(0, 375, 5))
    dh = illiquid(D1, 375, 100.0, traded)
    put_dhan(root, sids["SMALL"], D1, dh)
    kite = [c for c in dh if c["volume"] > 0]
    fill = dh[201]                                                              # a Dhan fill minute (201 % 5 != 0)
    assert fill["volume"] == 0
    p = round(fill["close"] * 1.05, 2)                                          # Kite trades 5 % away there
    kite.append({"date": fill["date"], "open": p, "high": p, "low": p, "close": p, "volume": 10})
    write_kite(folder, sids["SMALL"], D1, sorted(kite, key=lambda c: c["date"]))
    res = du.compare(folder, D1, log=lambda *_: None)
    df = pd.read_csv(os.path.join(res["out"], "days.csv"), dtype={"flags": str}, keep_default_na=False)
    r = df.set_index("security_id").loc[sids["SMALL"]]
    assert float(r["dclose_max_pct"]) == 0 and float(r["dclose_median_pct"]) == 0   # the fill minute is not compared
    assert (r["only_kite_traded"], r["only_dhan_traded"], r["kite_traded"]) == (1, 0, 76)
    assert "BARS" not in r["flags"]


# ---- P257: CLOSING_AUCTION from 2026-12-07 by the day's F&O list (backfill/equity/fo_list.py) ----

from backfill.equity import fo_list as fl                                       # noqa: E402
from tests.test_fo_list import fo_env, write_fo_zip                             # noqa: E402,F401

D7, D8 = date(2026, 12, 7), date(2026, 12, 8)


def auction_bhav(c):
    """The bhavcopy row of candles c whose LAST came from the closing auction (0.4 % off the last bar)."""
    return {"open": c[0]["open"], "high": max(x["high"] for x in c), "low": min(x["low"] for x in c),
            "close": round(c[-1]["close"] * 1.004, 2), "last": round(c[-1]["close"] * 1.004, 2),
            "volume": 100 * len(c) + 500}


def test_labels_auction_by_fo_list_from_2026_12_07(fo_env):
    write_fo_zip(fo_env["kite"], D7, ["RELI"])
    # (a) before 2026-12-07: the last bar decides, no list read
    old = candles(D1, 360, 1500.0)
    assert ds.day_row(ds.minute_frame(old), info("RELI"), auction_bhav(old))["check"] == "CLOSING_AUCTION"
    full = candles(D1, 375, 1500.0)
    assert ds.day_row(ds.minute_frame(full), info("RELI"), auction_bhav(full))["check"] == "CLOSE_DIFF"
    # (b) from 2026-12-07: listed, 375 bars to 15:29, LAST off -> CLOSING_AUCTION
    c = candles(D7, 375, 1500.0)
    row = ds.day_row(ds.minute_frame(c), info("RELI", D7), auction_bhav(c))
    assert (row["check"], row["last_bar"], row["session_rows"]) == ("CLOSING_AUCTION", "15:29", 375)
    # (c) not listed -> CLOSE_DIFF
    c = candles(D7, 375, 100.0)
    assert ds.day_row(ds.minute_frame(c), info("SMALL", D7), auction_bhav(c))["check"] == "CLOSE_DIFF"
    assert ds.day_row(ds.minute_frame(c), info("SMALL", D7), bhav_of(D7, "SMALL"))["check"] == "OK"
    # (d) no list for the day -> CLOSE_DIFF, one warning, counted
    c = candles(D8, 375, 1500.0)
    assert ds.day_row(ds.minute_frame(c), info("RELI", D8), auction_bhav(c))["check"] == "CLOSE_DIFF"
    assert ds.day_row(ds.minute_frame(c), info("RELI", D8), auction_bhav(c))["check"] == "CLOSE_DIFF"
    assert [str(D8) in str(x) for x in fo_env["lines"]] == [True]
    assert fl.missing_days() == [D8]


def fo_world(tmp_path, name, listed):
    """A Dhan world whose newest bhavcopy day is Mon 2026-12-07, a settings file naming a fake F&O raw folder (with
    the day's F&O bhavcopy listing `listed`, or none)."""
    folder = str(tmp_path / name)
    sids = build_world(folder, days=(D1, D7))
    env_dir = tmp_path / f"{name}_env"
    env_dir.mkdir()
    raw = str(tmp_path / f"{name}_fno")
    with open(env_dir / dc.ENV_FILE, "w", encoding="utf-8") as f:
        f.write(f"FNO_RAW_KITE={raw}\n")
    if listed is not None:
        write_fo_zip(raw, D7, listed)
    return folder, sids, str(env_dir)


def test_update_end_block_counts_missing_fo_list(tmp_path):
    now = datetime(2026, 12, 7, 21, 30, tzinfo=IST)
    folder, sids, env_dir = fo_world(tmp_path, "listed", ["RELI"])
    lines = []
    res = run(folder, now=now, env_dir=env_dir, log=lines.append)
    assert res["exit"] == 0 and res["stats"]["target"] == "2026-12-07" and res["stats"]["fo_missing"] == ""
    assert ds.read_days(ds.out_dir(folder), sids["RELI"]).iloc[0]["check"] == "CLOSING_AUCTION"
    assert not any("F&O list missing" in str(x) for x in lines)
    folder, sids, env_dir = fo_world(tmp_path, "missing", None)
    lines = []
    res = run(folder, now=now, env_dir=env_dir, log=lines.append)
    assert ds.read_days(ds.out_dir(folder), sids["RELI"]).iloc[0]["check"] == "CLOSE_DIFF"
    text = "\n".join(map(str, lines))
    assert "WARNING: F&O stock list missing for 2026-12-07" in text
    assert "F&O list missing: 1 days (2026-12-07): their closes stay CLOSE_DIFF" in du.end_lines(res["stats"])
    assert text.count("F&O list missing: 1 days") == 1
    fl.begin()
