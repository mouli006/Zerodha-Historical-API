"""#295: the LOST rows for the last missing equity days without a reason (P215, P216, P242, P266, P307)."""
import os
from datetime import date, datetime, timezone, timedelta

import pytest

from backfill.equity import audit

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
NOW = datetime(2026, 12, 29, 12, 0, tzinfo=timezone(timedelta(hours=5, minutes=30)))
NEW = {"P215": 1, "P216": 21, "P242": 3, "P266": 1, "P307": 1}


@pytest.fixture(scope="module")
def manual():
    return audit.Manual(audit.read_manual(os.path.join(REPO, "reference", "manual_known_gaps.csv")))


def reason(manual, sid, day, combined="NO_KITE_ROW+NOT_IN_ICICI_PLAN"):
    return audit.classify_equity(combined, day, sid, manual, date(2026, 12, 28), NOW)


def test_the_new_rows(manual):
    rows = manual.df[manual.df["problem_id"].isin(NEW)]
    assert rows.groupby("problem_id").size().to_dict() == NEW
    assert set(rows["store"]) == {"equity"} and set(rows["reason"]) == {"LOST"} and (rows["note"] != "").all()
    one_day = rows[rows["problem_id"] != "P242"]
    assert (one_day["from_date"] == one_day["to_date"]).all()
    assert not rows.duplicated(["security_id", "from_date"]).any()


@pytest.mark.parametrize("sid, day, problem", [
    ("S000138", date(2026, 11, 19), "P215"), ("S000027", date(2015, 2, 28), "P216"),
    ("S000635", date(2015, 4, 10), "P216"), ("S002660", date(2023, 11, 12), "P216"),
    ("S001992", date(2026, 12, 10), "P266"), ("S002017", date(2026, 12, 14), "P307")])
def test_a_lost_day_has_its_reason_and_the_next_day_is_not_covered(manual, sid, day, problem):
    got = reason(manual, sid, day)
    assert got[0] == "LOST" and got[1].startswith(problem) and audit.kind_of(got[0]) == "PERMANENT"
    for other in (day - timedelta(days=1), day + timedelta(days=1)):
        assert reason(manual, sid, other)[0] == "UNEXPLAINED"


@pytest.mark.parametrize("sid, first, last", [("S000520", date(2015, 1, 1), date(2015, 12, 23)),
                                              ("S001421", date(2015, 1, 1), date(2015, 1, 29)),
                                              ("S000205", date(2015, 1, 1), date(2015, 1, 23))])
def test_asked_and_empty_stocks_do_not_wait_for_icici(manual, sid, first, last):
    text = "NO_KITE_FOLDER+ICICI_NOT_YET_FETCHED"
    assert reason(manual, sid, first, text)[0] == reason(manual, sid, last, text)[0] == "LOST"
    assert reason(manual, sid, last + timedelta(days=1), text)[0] == "WAITING_ICICI"
    assert reason(manual, "S000001", first, text)[0] == "WAITING_ICICI"


@pytest.mark.parametrize("sid, symbol, day, problem", [
    ("S001694", "NAGAFERT", date(2026, 12, 14), "P65"), ("S000233", "HITECHCORP", date(2026, 12, 21), "P305")])
def test_the_two_days_that_kite_never_sent_are_lost_306(manual, sid, symbol, day, problem):
    """#306: open until the weekend update of 2 Jan 2027, which did not bring them."""
    got = reason(manual, sid, day, "NO_KITE_ROW+NOT_IN_ICICI_PLAN+NOT_IN_DHAN")
    assert got[0] == "LOST" and got[1].startswith(problem) and audit.kind_of(got[0]) == "PERMANENT"
    row = manual.df[(manual.df["security_id"] == sid) & (manual.df["reason"] == "LOST")]
    assert len(row) == 1 and row.iloc[0]["symbol"] == symbol
    for other in (day - timedelta(days=1), day + timedelta(days=1)):
        assert reason(manual, sid, other)[0] == "UNEXPLAINED"
