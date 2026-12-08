"""A transaction's risk score may only depend on what was known on its date.

Before this was enforced, the rules compared a transaction with the account's
whole history, including transactions dated after it. Scores then drifted as
new data arrived: a transaction flagged HIGH on day 1 could be LOW on day 30.
Each test here would fail against that version.
"""
from datetime import timedelta

from intelligence.risk_engine import score_transaction
from intelligence.tests.test_removed_transactions import TODAY, add_txn, event_for

D = TODAY - timedelta(days=30)  # the day of the transaction being scored


def history(session, days_before, amount="10.00", category="FOOD_AND_DRINK"):
    for i in range(days_before):
        add_txn(session, f"hist-{i}", amount, category=category, day=D - timedelta(days=i + 1))


def test_later_transactions_do_not_change_an_earlier_score(db_session):
    history(db_session, 5)  # average 10.00, never TRAVEL
    add_txn(db_session, "trip", "60.00", category="TRAVEL", day=D)

    first = score_transaction(db_session, event_for("trip", "60.00"))
    assert first.level == "HIGH", first.reasons  # 6x average + first TRAVEL

    # A month of later activity: more travel, much bigger amounts.
    for i in range(10):
        add_txn(db_session, f"later-{i}", "500.00", category="TRAVEL", day=D + timedelta(days=i + 1))

    again = score_transaction(db_session, event_for("trip", "60.00"))
    assert (again.score, again.level, again.reasons) == (first.score, first.level, first.reasons)


def test_first_in_category_means_first_by_date(db_session):
    history(db_session, 3)
    add_txn(db_session, "travel-1", "10.00", category="TRAVEL", day=D)
    add_txn(db_session, "travel-2", "10.00", category="TRAVEL", day=D + timedelta(days=5))

    first = score_transaction(db_session, event_for("travel-1", "10.00"))
    second = score_transaction(db_session, event_for("travel-2", "10.00"))

    assert any("First transaction in category 'TRAVEL'" in r for r in first.reasons), first.reasons
    assert not any("First transaction in category" in r for r in second.reasons), second.reasons


def test_same_day_transactions_are_not_in_the_average(db_session):
    # A huge purchase on the same day must not hide that 60.00 is 6x normal.
    # Plaid only gives a date, so neither same-day transaction is "before"
    # the other.
    history(db_session, 5)
    add_txn(db_session, "same-day-huge", "5000.00", day=D)
    add_txn(db_session, "target", "60.00", day=D)

    result = score_transaction(db_session, event_for("target", "60.00"))

    assert any("6.0x" in r for r in result.reasons), result.reasons


def test_amount_comes_from_the_stored_row_not_the_event(db_session):
    # The row says 60.00 (current). The event is a stale copy saying 10.00,
    # e.g. an old "added" replayed from the DLQ after a "modified".
    history(db_session, 5)
    add_txn(db_session, "changed", "60.00", day=D)

    result = score_transaction(db_session, event_for("changed", "10.00"))

    assert any("6.0x" in r for r in result.reasons), result.reasons
