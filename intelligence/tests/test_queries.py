"""Which transactions count as recent. Linking an account scores its whole
history at once, so when a row was scored says nothing about how recent the
transaction is."""
from datetime import timedelta
from decimal import Decimal

from intelligence import queries
from intelligence.models import RiskSignal
from intelligence.tests.test_removed_transactions import TODAY, add_txn


def flag(session, plaid_id, *, days_ago, level="MEDIUM"):
    add_txn(session, plaid_id, "50.00", day=TODAY - timedelta(days=days_ago))
    session.add(RiskSignal(plaid_transaction_id=plaid_id, risk_score=Decimal("20"), risk_level=level, reasons=["r"]))
    session.flush()


def test_seven_day_count_goes_by_when_the_transaction_happened(db_session):
    flag(db_session, "new", days_ago=2)
    flag(db_session, "old", days_ago=60)  # scored just now, like "new"
    assert queries.get_summary_stats(db_session)["flagged_medium_7d"] == 1


def test_flagged_transactions_are_newest_first_by_their_own_date(db_session):
    for plaid_id, days_ago in (("middle", 20), ("newest", 1), ("oldest", 90)):
        flag(db_session, plaid_id, days_ago=days_ago)
    rows = queries.get_flagged_transactions(db_session, "MEDIUM")
    assert [r["plaid_transaction_id"] for r in rows] == ["newest", "middle", "oldest"]
