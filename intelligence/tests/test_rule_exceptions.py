"""When a large amount or a new category adds no points (decision 74)."""
from datetime import timedelta

import pytest

from intelligence.models import Transaction
from intelligence.risk_engine import score_transaction_id
from intelligence.tests.test_removed_transactions import TODAY, add_txn


def pay(session, plaid_id, amount, *, days_ago=0, name="Parkview Apts", merchant_id=None, confidence=None, **kw):
    add_txn(session, plaid_id, amount, day=TODAY - timedelta(days=days_ago), **kw)
    txn = session.query(Transaction).filter_by(plaid_transaction_id=plaid_id).one()
    txn.merchant_name = name
    txn.raw_payload = {"merchant_entity_id": merchant_id,
                       "personal_finance_category": {"confidence_level": confidence}}
    session.flush()


def large_amount(session, plaid_id="now"):
    return any(r.startswith("Amount is") for r in score_transaction_id(session, plaid_id).reasons)


@pytest.fixture
def account(db_session):
    """Enough small purchases that 1,400 is far above the average, even after
    one earlier 1,400 payment."""
    for i in range(30):
        pay(db_session, f"small-{i}", "10.00", days_ago=40 + i, name="Cafe")
    return db_session


@pytest.mark.parametrize("earlier, days_ago, flagged", [
    ("1400.00", 30, False),   # last month's rent
    ("1400.00", 20, False),   # exactly the limit
    ("1400.00", 19, True),    # too soon to be the next monthly payment
    ("1400.00", 2, True),     # a quick repeat charge
    ("1166.67", 30, False),   # 1,400 is just within 20% of it
    ("1166.66", 30, True),    # just outside
    ("1750.00", 30, False),   # 20% below
    ("1750.01", 30, True),
    ("-1400.00", 30, True),   # money in isn't an earlier payment out
])
def test_repeat_payment_limits(account, earlier, days_ago, flagged):
    pay(account, "earlier", earlier, days_ago=days_ago)
    pay(account, "now", "1400.00")
    assert large_amount(account) is flagged


def test_first_payment_and_a_jump_in_amount_are_still_flagged(account):
    pay(account, "now", "1400.00")
    assert large_amount(account)
    pay(account, "earlier", "1400.00", days_ago=30)
    pay(account, "jump", "4000.00")
    assert large_amount(account, "jump")


@pytest.mark.parametrize("earlier, now, flagged", [
    ({"merchant_id": "m1", "name": "PARKVIEW 01"}, {"merchant_id": "m1"}, False),  # same ID, other name
    ({"merchant_id": "m1"}, {"merchant_id": "m2"}, True),                        # same name, different IDs
    ({"merchant_id": "m1"}, {}, False),                                          # one ID missing: use the name
    ({}, {"merchant_id": "m1"}, False),
    ({"name": "PARKVIEW APTS"}, {}, False),                                       # capitals don't matter
    ({"name": "Someone Else"}, {}, True),
    ({"name": None}, {"name": None}, True),                                       # unknown isn't a match
])
def test_which_merchants_count_as_the_same(account, earlier, now, flagged):
    pay(account, "earlier", "1400.00", days_ago=30, **earlier)
    pay(account, "now", "1400.00", **now)
    assert large_amount(account) is flagged


def test_other_accounts_and_removed_payments_do_not_count(account):
    pay(account, "other", "1400.00", days_ago=30, account="acct-2")
    pay(account, "removed", "1400.00", days_ago=30, removed=True)
    pay(account, "now", "1400.00")
    assert large_amount(account)


def test_velocity_still_runs_for_a_repeat_payment(account):
    pay(account, "earlier", "1400.00", days_ago=30)
    for i in range(4):
        pay(account, f"burst-{i}", "10.00")
    pay(account, "now", "1400.00")
    result = score_transaction_id(account, "now")
    assert (result.score, len(result.reasons)) == (25.0, 1)


@pytest.mark.parametrize("confidence, points", [
    ("LOW", 0), ("MEDIUM", 15), ("VERY_HIGH", 15), ("UNKNOWN", 15), (None, 15),
])
def test_new_category_needs_more_than_low_confidence(db_session, confidence, points):
    pay(db_session, "now", "10.00", confidence=confidence)
    assert score_transaction_id(db_session, "now").score == points
