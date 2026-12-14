"""Removed transactions are soft-deleted (transactions.removed_at is set), so
every rule and query must ignore them. Each test here builds a situation
where counting a removed row would change the answer, so a missing
is_live() filter makes the test fail.
"""
import asyncio
import uuid
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace

from intelligence import consumer, queries
from intelligence.models import Item, RiskSignal, Transaction
from intelligence.risk_engine import score_transaction
from intelligence.schemas import NormalizedTransactionEvent

TODAY = date.today()
REMOVED = datetime.now(timezone.utc)


def add_txn(session, plaid_id, amount, *, account="acct-1", item="item-1",
            category="FOOD_AND_DRINK", day=TODAY, removed=False):
    session.add(Transaction(
        id=uuid.uuid4(),
        item_id=item,
        account_id=account,
        plaid_transaction_id=plaid_id,
        raw_payload={},
        amount=Decimal(amount),
        iso_currency_code="USD",
        category=category,
        transaction_date=day,
        pending=False,
        removed_at=REMOVED if removed else None,
    ))
    session.flush()


def event_for(plaid_id, amount, event_type="added"):
    return NormalizedTransactionEvent(
        schema_version=2,
        event_type=event_type,
        account_id="acct-1",
        plaid_transaction_id=plaid_id,
        amount=amount,
        currency="USD",
        pending=False,
        pending_transaction_id=None,
        timestamp=datetime.now(timezone.utc),
        raw_payload={},
    )


# --- risk engine -------------------------------------------------------------

def test_average_ignores_removed_transactions(db_session):
    # Live history averages 10.00. A removed 1000.00 row would drag the
    # average up to 175.00 and hide that 50.00 is 5x normal. (Five live rows:
    # the rule needs MIN_AMOUNT_HISTORY of them.)
    for i in range(5):
        add_txn(db_session, f"live-{i}", "10.00", day=TODAY - timedelta(days=10 + i))
    add_txn(db_session, "removed-big", "1000.00", day=TODAY - timedelta(days=20), removed=True)
    add_txn(db_session, "new", "50.00", day=TODAY - timedelta(days=1))

    result = score_transaction(db_session, event_for("new", "50.00"))

    assert any("5.0x" in r for r in result.reasons), result.reasons


def test_velocity_ignores_removed_transactions(db_session):
    # 4 live transactions today (below the threshold of 5) plus 2 removed
    # ones. Counting the removed rows would fire the velocity rule.
    for i in range(4):
        add_txn(db_session, f"today-{i}", "10.00")
    for i in range(2):
        add_txn(db_session, f"today-removed-{i}", "10.00", removed=True)

    result = score_transaction(db_session, event_for("today-0", "10.00"))

    assert not any("transactions for this account on" in r for r in result.reasons), result.reasons


def test_new_category_ignores_removed_transactions(db_session):
    # The only earlier TRAVEL transaction was removed, so this is still the
    # account's first real one.
    add_txn(db_session, "old-travel", "200.00", category="TRAVEL",
            day=TODAY - timedelta(days=30), removed=True)
    add_txn(db_session, "new-travel", "200.00", category="TRAVEL")

    result = score_transaction(db_session, event_for("new-travel", "200.00"))

    assert any("First transaction in category 'TRAVEL'" in r for r in result.reasons), result.reasons


# --- read queries ------------------------------------------------------------

def test_spending_by_category_ignores_removed(db_session):
    # Pending 4.50 coffee that posted as a new transaction: only one counts.
    add_txn(db_session, "coffee-pending", "4.50", removed=True)
    add_txn(db_session, "coffee-posted", "4.50")

    result = queries.query_spending_by_category(db_session, "FOOD_AND_DRINK")

    assert result["transaction_count"] == 1
    assert result["total_amount"] == 4.50


def test_recent_transactions_hide_removed(db_session):
    add_txn(db_session, "coffee-pending", "4.50", removed=True)
    add_txn(db_session, "coffee-posted", "4.50")

    rows = queries.list_recent_transactions(db_session)

    assert [r["plaid_transaction_id"] for r in rows] == ["coffee-posted"]


def test_recent_transactions_carry_the_rules_reasons(db_session):
    # The dashboard shows these under Claude's summary, so a reader can check
    # the summary against what it was written from.
    add_txn(db_session, "scored", "900.00")
    add_txn(db_session, "unscored", "5.00")
    reasons = ["Amount is 6.0x the account's average", "5 transactions on the same day"]
    db_session.add(RiskSignal(plaid_transaction_id="scored", risk_score=65,
                              risk_level="HIGH", reasons=reasons))
    db_session.flush()

    rows = {r["plaid_transaction_id"]: r for r in queries.list_recent_transactions(db_session)}

    assert rows["scored"]["reasons"] == reasons
    assert rows["unscored"]["reasons"] == []


def test_recent_transactions_filter_by_risk(db_session):
    # A HIGH from months ago must still be found: the plain feed's latest
    # rows are often all LOW, which is why the dashboard needs the filter.
    old = TODAY - timedelta(days=90)
    add_txn(db_session, "old-high", "1850.00", day=old)
    add_txn(db_session, "old-high-removed", "1850.00", day=old, removed=True)
    add_txn(db_session, "medium", "90.00", day=TODAY - timedelta(days=2))
    add_txn(db_session, "low", "4.50")
    add_txn(db_session, "unscored", "3.00")
    for plaid_id, score, level in [("old-high", 55, "HIGH"), ("old-high-removed", 55, "HIGH"),
                                   ("medium", 20, "MEDIUM"), ("low", 0, "LOW")]:
        db_session.add(RiskSignal(plaid_transaction_id=plaid_id, risk_score=score,
                                  risk_level=level, reasons=[]))
    db_session.flush()

    def ids(risk, limit=50):
        return [r["plaid_transaction_id"]
                for r in queries.list_recent_transactions(db_session, limit, risk)]

    assert set(ids(None)) == {"old-high", "medium", "low", "unscored"}
    assert ids("flagged") == ["medium", "old-high"]  # newest first
    assert ids("high") == ["old-high"]
    # The limit applies after the filter, so a flag isn't crowded out by LOW rows.
    assert set(ids(None, limit=2)) == {"low", "unscored"}
    assert ids("high", limit=1) == ["old-high"]


def test_transactions_endpoint_rejects_an_unknown_risk_filter():
    from fastapi.testclient import TestClient
    from intelligence.main import app

    # No lifespan (no `with`): the consumer isn't started, and a bad
    # parameter is refused before any database work.
    response = TestClient(app).get("/transactions", params={"risk": "LOW"})

    assert response.status_code == 422


def test_flagged_transactions_hide_removed(db_session):
    add_txn(db_session, "big-removed", "900.00", removed=True)
    add_txn(db_session, "big-live", "900.00")
    for plaid_id in ("big-removed", "big-live"):
        db_session.add(RiskSignal(plaid_transaction_id=plaid_id, risk_score=60,
                                  risk_level="HIGH", reasons=[]))
    db_session.flush()

    rows = queries.get_flagged_transactions(db_session, "HIGH")

    assert [r["plaid_transaction_id"] for r in rows] == ["big-live"]


def test_accounts_count_live_transactions_and_keep_empty_items(db_session):
    db_session.add_all([
        Item(id=uuid.uuid4(), item_id="item-1"),
        Item(id=uuid.uuid4(), item_id="item-all-removed"),
    ])
    db_session.flush()
    add_txn(db_session, "a", "10.00", item="item-1")
    add_txn(db_session, "b", "10.00", item="item-1", removed=True)
    add_txn(db_session, "c", "10.00", item="item-all-removed", removed=True)

    counts = {a["item_id"]: a["transaction_count"] for a in queries.list_accounts(db_session)}

    # An item whose transactions were all removed is still listed, with 0.
    assert counts == {"item-1": 1, "item-all-removed": 0}


def test_summary_spend_ignores_removed(db_session):
    add_txn(db_session, "coffee-pending", "4.50", removed=True)
    add_txn(db_session, "coffee-posted", "4.50")

    stats = queries.get_summary_stats(db_session)

    assert stats["spend_30d"] == 4.50


# --- consumer ----------------------------------------------------------------

def test_consumer_does_not_score_removed_events():
    scored, dead = [], []

    async def process(event):
        scored.append(event)

    async def dead_letter(rec, **info):
        dead.append(info)

    def handle(event):
        rec = SimpleNamespace(topic="t", partition=0, offset=0, key=None,
                              value=event.model_dump_json().encode(), headers=[])
        return asyncio.run(consumer.handle_message(rec, process=process, dead_letter=dead_letter))

    assert handle(event_for("gone", "4.50", event_type="removed")) == consumer.SKIPPED
    assert scored == []

    assert handle(event_for("new", "4.50", event_type="added")) == consumer.PROCESSED
    assert [e.plaid_transaction_id for e in scored] == ["new"]
    assert dead == []
