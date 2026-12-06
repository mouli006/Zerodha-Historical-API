"""#272: a stock Kite answers with no candles for days the bhavcopy says traded is named (log line, summary count,
end-block list, KITE_EMPTY errors row) instead of only counting as "already up to date"
(docs/dev/equity_minute_finished_days.md). Log only: nothing stored or retried differently. Synthetic world and fake
Kite of test_equity_minute_download.py; no network, .env never read (config.load_env stubbed)."""
from datetime import timedelta

import pandas as pd

from backfill.equity import minute_download as md
from test_equity_minute_download import (DAYS, FAST, MORNING_AFTER, N, FakeKite, days_of, done_copy,  # noqa: F401
                                         downloaded, extend, no_network, planned, q, sid)
from test_equity_minute_finished_days import minute_dates, rollback, stock_row, tree


class EmptyKite(FakeKite):
    """FakeKite answering [] (no minute bars, no day candle) for the given (symbol, day index) pairs."""

    def __init__(self, empty=(), **kw):
        super().__init__(**kw)
        self.empty = set(empty)

    def historical_data(self, token, start, end, interval, continuous=False, oi=False):
        out = super().historical_data(token, start, end, interval, continuous, oi)
        sym = self.by_token[token]
        return [c for c in out if (sym, DAYS.index(c["date"].date()) if c["date"].date() in DAYS else None)
                not in self.empty]


def run(f, kite, now=MORNING_AFTER):
    logs = []
    res = md.update(f, kite=kite, speed=FAST, now=now, log=lambda *a, **k: logs.append(" ".join(map(str, a))))
    return res["stats"], logs


def kite_empty_rows(f):
    return [e for e in md.read_errors(f) if e["kind"] == "KITE_EMPTY"]


# ---- the helper ----

def test_traded_days_unit():
    bhav = pd.DataFrame({"date": [DAYS[0], DAYS[1], DAYS[1], DAYS[2], DAYS[3]],
                         "volume": [10, 5, 7, 0, 3]})
    assert md.traded_days(bhav, DAYS[0], DAYS[3]) == [DAYS[0], DAYS[1], DAYS[3]]   # volume 0 not traded, dates once
    assert md.traded_days(bhav, DAYS[1], DAYS[2]) == [DAYS[1]]                       # both edges inclusive
    assert md.traded_days(bhav, DAYS[4], DAYS[5]) == []                              # no row: not traded
    assert md.traded_days(None, DAYS[0], DAYS[3]) == []


def test_kite_empty_text_lists_at_most_list_lines():
    rows = [(f"S{k:02d}", DAYS[1], DAYS[2], 2) for k in range(md.LIST_LINES + 5)] + [("ONE", DAYS[3], DAYS[3], 1)]
    lines = md.kite_empty_text({"kite_empty": sorted(rows)})
    assert lines[0] == f"Kite sent no candles for traded days (not stored, the next update tries again): {len(rows)}"
    assert len(lines) == 1 + md.LIST_LINES + 1 and lines[-1] == "  ... 6 more"
    assert lines[1] == f"  ONE {DAYS[3]}: 1 traded day"
    assert lines[2] == f"  S00 {DAYS[1]}..{DAYS[2]}: 2 traded days"
    assert md.kite_empty_text({"kite_empty": []}) == [] and md.kite_empty_text({}) == []


# ---- (a) two traded days, Kite answers nothing ----

def test_two_traded_days_named_counted_listed_and_kept_in_errors(done_copy):
    f = done_copy
    extend(f)                                          # the bhavcopy has DAYS[N]
    rollback(f, "BIG", N - 2)                          # BIG's new days: DAYS[N-1], DAYS[N] (both traded)
    before = tree(f)
    st, logs = run(f, EmptyKite(empty={("BIG", N - 1), ("BIG", N)}, last_day=N))
    line = (f"  BIG: Kite sent no candles for {DAYS[N - 1]}..{DAYS[N]} (bhavcopy has 2 traded days); "
            f"tried again next update")
    assert logs.count(line) == 1
    assert st["kite_empty_stocks"] == 1 and st["kite_empty"] == [("BIG", DAYS[N - 1], DAYS[N], 2)]
    assert st["up_to_date"] == 1 and st["failed_stocks"] == 0                      # (d) counted as before
    assert any("1 already up to date (1 of them with no Kite answer for traded days)" in x for x in logs)
    i = logs.index("Kite sent no candles for traded days (not stored, the next update tries again): 1")
    assert logs[i + 1] == f"  BIG {DAYS[N - 1]}..{DAYS[N]}: 2 traded days"
    rows = kite_empty_rows(f)
    assert [(e["security_id"], e["error"]) for e in rows] == [(sid(f, "BIG"), line.strip())]
    # nothing of BIG written: its files and its last_day are as before (no data change, no retry change)
    big = {k: v for k, v in tree(f).items() if sid(f, "BIG") in k}
    assert big == {k: v for k, v in before.items() if sid(f, "BIG") in k}
    assert stock_row(f, "BIG")["last_day"] == str(DAYS[N - 2])
    assert days_of(f, "MID").index[-1] == DAYS[N]                                  # the others stored
    rep = md.status(f, log=q)["report"]
    assert "KITE_EMPTY" in rep and "BIG" in rep
    # the next update gets the candles: both days stored, and status no longer lists the stock
    st2, logs2 = run(f, FakeKite(last_day=N), now=MORNING_AFTER + timedelta(hours=1))
    assert st2["kite_empty_stocks"] == 0 and st2["updated"] == 1
    assert list(days_of(f, "BIG").index[-2:]) == [DAYS[N - 1], DAYS[N]]
    assert stock_row(f, "BIG")["last_day"] == str(DAYS[N])
    assert "KITE_EMPTY" not in md.status(f, log=q)["report"]
    assert not any("Kite sent no candles" in x for x in logs2)


# ---- (b) no traded day: nothing named ----

def test_no_traded_day_names_nothing(done_copy, monkeypatch):
    f = done_copy
    extend(f)
    big = sid(f, "BIG")
    real = md.read_cached_bhav

    def without_big_day_n(paths, s):                   # BIG has no bhavcopy row on DAYS[N] (not traded)
        b = real(paths, s)
        return b[b["date"] != DAYS[N]].reset_index(drop=True) if s == big and b is not None else b

    monkeypatch.setattr(md, "read_cached_bhav", without_big_day_n)
    st, logs = run(f, EmptyKite(empty={("BIG", N)}, last_day=N))
    assert st["kite_empty_stocks"] == 0 and st["kite_empty"] == [] and st["up_to_date"] == 1
    assert not any("Kite sent no candles" in x for x in logs)
    assert any("1 already up to date (0 of them with no Kite answer for traded days)" in x for x in logs)
    assert kite_empty_rows(f) == []


# ---- (c) Kite answers some days but not all: unchanged behaviour ----

def test_partial_answer_at_the_end_stores_the_answered_day_and_retries_the_rest(done_copy):
    f = done_copy
    extend(f)
    rollback(f, "BIG", N - 2)
    st, logs = run(f, EmptyKite(empty={("BIG", N)}, last_day=N))           # DAYS[N-1] answered, DAYS[N] not
    assert st["kite_empty_stocks"] == 0 and not any("Kite sent no candles" in x for x in logs)
    assert kite_empty_rows(f) == []
    assert days_of(f, "BIG").index[-1] == DAYS[N - 1] and stock_row(f, "BIG")["last_day"] == str(DAYS[N - 1])
    kite = FakeKite(last_day=N)
    run(f, kite, now=MORNING_AFTER + timedelta(hours=1))                   # the next update asks DAYS[N] again
    big_token = 101
    assert [c for c in kite.calls if c[0] == big_token and c[3] == "minute"][0][1] == DAYS[N]
    assert days_of(f, "BIG").index[-1] == DAYS[N]


def test_partial_answer_inside_the_range_is_unchanged(done_copy):
    """Today's behaviour, kept (#272 changes no retry): a traded day Kite skips before a day it answers is not stored
    and not asked again, since last_day moves past it. Reported at STOP 2 as a new problem, not fixed here."""
    f = done_copy
    extend(f)
    rollback(f, "BIG", N - 2)
    st, logs = run(f, EmptyKite(empty={("BIG", N - 1)}, last_day=N))       # DAYS[N] answered, DAYS[N-1] not
    assert st["kite_empty_stocks"] == 0 and not any("Kite sent no candles" in x for x in logs)
    assert stock_row(f, "BIG")["last_day"] == str(DAYS[N])
    assert DAYS[N - 1] not in days_of(f, "BIG").index and DAYS[N - 1] not in minute_dates(f, "BIG")


# ---- (d) the old "already up to date" count ----

def test_up_to_date_count_unchanged_when_nothing_is_new(done_copy):
    f = done_copy
    extend(f)
    run(f, FakeKite(last_day=N))
    st, logs = run(f, FakeKite(last_day=N), now=MORNING_AFTER + timedelta(hours=1))
    assert st["up_to_date"] == 14 and st["updated"] == 0 and st["kite_empty_stocks"] == 0
    assert any("14 already up to date (0 of them with no Kite answer for traded days)" in x for x in logs)
    assert not any("Kite sent no candles" in x for x in logs)
