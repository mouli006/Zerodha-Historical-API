"""#285: the download time and the bhavcopy note after the longer F&O session of 2026-12-07 (P260, P232), the
re-download that searches every saved instrument list (P122), the known-gaps rows (#281), the websocket package
(P268). No network; synthetic files in tmp_path."""
import os
from datetime import date, datetime

import pandas as pd
import pytest

import dashboard
import dhan
from backfill import bhav, fno, fno_expiry
from backfill.equity import audit
from tests.test_bhav import kite_file, row
from tests.test_fno_redownload import FakeDhan, inst, world

assert world                                              # the fixture of test_fno_redownload.py
REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
IST = fno.IST
LAST_OLD, FIRST_NEW = date(2026, 12, 4), date(2026, 12, 7)


@pytest.mark.parametrize("day,early,ok", [(LAST_OLD, (15, 39), (15, 40)), (FIRST_NEW, (15, 44), (15, 45))])
def test_today_can_be_downloaded_after_the_session(day, early, ok):                       # P260
    at = lambda t: datetime(day.year, day.month, day.day, *t, tzinfo=IST)
    assert f"{ok[0]}:{ok[1]}" in fno.too_early(day, now=at(early))
    assert fno.too_early(day, now=at(ok)) == ""


def test_the_expiry_banner_names_the_new_time():                                          # P260
    now = datetime(2026, 12, 29, 10, 0, tzinfo=IST)
    red = fno_expiry.banner({"NIFTY": date(2026, 12, 29)}, now, lambda u, d: False)
    assert red["level"] == "red" and "After 15:45 download" in red["lines"][0]
    eve = fno_expiry.banner({"NIFTY": date(2026, 12, 29)}, now.replace(day=28), lambda u, d: False)
    assert eve["level"] == "yellow" and "after 15:45 download" in eve["lines"][0]


def test_both_pages_use_the_dated_time():                                                 # P260
    for mod in (dashboard, dhan):
        with open(mod.__file__, encoding="utf-8") as f:
            text = f.read()
        assert "fno.ready_at(fno.today_ist())" in text and "READY_AT" not in text


def price_diff_note(tmp_path, folder, expiry, name, last_bar):
    d = str(tmp_path / folder)
    kite_file(d, name, [50.0], first=last_bar, vol=100)
    kite_file(d, "NIFTY26JAN27", [22600.0], vol=50)
    items = bhav.parse_bhav([row("IDO", expiry, "25000.00", "CE", vol=2, last=60, oi=1000),
                             row("IDF", "2027-01-26", vol=1, last=22600, oi=1000)])
    r = {x["Contract"]: x for x in bhav.compare(items, d)[0]}[name]
    assert "PRICE_DIFF" in r["Status"] and r["Last_bar"] == last_bar + ":00"
    return r["Note"]


NOTE = "trades after Kite's last bar"


@pytest.mark.parametrize("folder,expiry,name,last_bar,note", [
    ("2026-12-04", "2026-12-08", "NIFTY2500008DEC26CE", "15:38", NOTE),
    ("2026-12-04", "2026-12-08", "NIFTY2500008DEC26CE", "15:39", ""),                      # was marked before #285
    ("2026-12-07", "2026-12-08", "NIFTY2500008DEC26CE", "15:43", NOTE),
    ("2026-12-07", "2026-12-08", "NIFTY2500008DEC26CE", "15:44", ""),
    ("2026-12-08", "2026-12-08", "NIFTY2500008DEC26CE", "15:28", NOTE),
    ("2026-12-08", "2026-12-08", "NIFTY2500008DEC26CE", "15:29", "")])
def test_the_note_only_when_trades_can_be_missing(tmp_path, folder, expiry, name, last_bar, note):     # P232
    assert price_diff_note(tmp_path, folder, expiry, name, last_bar) == note


def test_saved_lists_newest_first(tmp_path):                                              # P122
    names = ["instruments_NFO.csv", "instruments_NFO_fetched_2026-10-13.csv", "instruments_NFO_fetched_2026-10-14.csv"]
    for n in names:
        (tmp_path / n).write_text("", encoding="utf-8")
    assert [os.path.basename(p) for p in fno.saved_lists(str(tmp_path))] == names[::-1]


def redo(w, name, api):
    return fno.redownload_contract("", "", date(2026, 10, 12), w["folder"], name, kite=api, source="dhan",
                                   keep_zero=True, log=lambda m: None)


def test_a_strike_only_in_a_later_list_is_found(world, monkeypatch):                      # P122
    monkeypatch.setattr(fno, "today_ist", lambda now=None: date(2026, 10, 14))
    name = "NIFTY2520027OCT26CE"
    api = FakeDhan()
    saved, msg = redo(world, name, api)
    assert not saved and "is not in the instrument list" in msg and api.asked == []
    fno.save_instruments(str(world["day"] / "instruments_NSE_FNO_fetched_2026-10-14.csv"),
                         [inst("49999", "2026-10-27", "CE", 25200.0), inst("50002", "2026-10-27", "PE", 25000.0)])
    assert redo(world, name, api)[0] and api.asked == ["49999"]
    assert redo(world, "NIFTY2500027OCT26PE", api)[0] and api.asked[-1] == "50002"         # the newest list wins
    assert redo(world, "NIFTY2510027OCT26CE", api)[0] and api.asked[-1] == "40003"         # only in the day's own list


def test_known_gap_rows():                                                                # #281
    m = audit.Manual(audit.read_manual(os.path.join(REPO, "reference", "manual_known_gaps.csv")))
    for u, d, p in (("NIFTY", date(2026, 10, 12), "P201"), ("SENSEX", date(2026, 11, 8), "P219"),
                    ("NIFTY", date(2026, 12, 21), "P313")):
        hit = m.hit(audit.FNO_CONTRACT, u, d, date(2026, 12, 27))
        assert hit[0] == "LOST" and hit[1].startswith(p) and audit.kind_of(hit[0]) == "PERMANENT"
    assert m.hit(audit.FNO_CONTRACT, "SENSEX", date(2026, 12, 21), date(2026, 12, 27)) is None
    assert isinstance(m.df, pd.DataFrame)


def test_websocket_client_is_pinned():                                                    # P268
    with open(os.path.join(REPO, "requirements.txt"), encoding="utf-8") as f:
        assert "websocket-client==1.9.2" in f.read().split()
