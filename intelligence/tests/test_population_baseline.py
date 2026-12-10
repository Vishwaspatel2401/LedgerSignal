"""The amount rule's fallback to every account's history (decision 67).

When an account has too few transactions of its own, the rule compares the
amount with everyone's earlier transactions in the same category and
direction. Those come from category_daily_totals, which a trigger on
`transactions` keeps up to date (migration 000013). The trigger is the risky
part: if it drifts from the transactions table, scores drift with it. So the
first test puts it through every kind of write Go makes and checks it
against a total worked out from scratch.
"""
from datetime import timedelta

from sqlalchemy import text

from intelligence.risk_engine import score_transaction
from intelligence.tests.test_removed_transactions import TODAY, add_txn, event_for

DAY = TODAY - timedelta(days=3)

FROM_SCRATCH = """
    SELECT category, amount > 0, transaction_date, item_id, sum(abs(amount)), count(*)
    FROM transactions
    WHERE removed_at IS NULL AND category IS NOT NULL AND amount <> 0
    GROUP BY 1, 2, 3, 4
"""
KEPT = """
    SELECT category, money_out, day, item_id, total, count
    FROM category_daily_totals
    WHERE count <> 0
"""


def totals(session, sql):
    return sorted(tuple(r) for r in session.execute(text(sql)))


def test_the_trigger_matches_a_total_from_scratch_through_every_kind_of_write(db_session):
    add_txn(db_session, "a", "10.00", day=DAY)
    add_txn(db_session, "b", "20.00", day=DAY)
    add_txn(db_session, "c", "-30.00", day=DAY)                       # money in
    add_txn(db_session, "d", "40.00", day=DAY, item="item-2")         # another item
    add_txn(db_session, "e", "0.00", day=DAY)                         # no direction
    add_txn(db_session, "f", "50.00", day=DAY, category=None)         # no category
    add_txn(db_session, "g", "60.00", day=DAY, removed=True)          # removed on arrival
    db_session.flush()
    assert totals(db_session, KEPT) == totals(db_session, FROM_SCRATCH)

    # Plaid's `modified`: amount, category, date, even direction can change.
    for sql in (
        "UPDATE transactions SET amount = 15.00 WHERE plaid_transaction_id = 'a'",
        "UPDATE transactions SET category = 'TRAVEL' WHERE plaid_transaction_id = 'b'",
        "UPDATE transactions SET transaction_date = transaction_date - 1 WHERE plaid_transaction_id = 'c'",
        "UPDATE transactions SET amount = -40.00 WHERE plaid_transaction_id = 'd'",
        "UPDATE transactions SET category = 'TRAVEL' WHERE plaid_transaction_id = 'f'",
        # Plaid's `removed` is a soft delete.
        "UPDATE transactions SET removed_at = now() WHERE plaid_transaction_id = 'a'",
        # An update that changes nothing the totals count.
        "UPDATE transactions SET updated_at = now()",
        "DELETE FROM transactions WHERE plaid_transaction_id = 'c'",
    ):
        db_session.execute(text(sql))
        assert totals(db_session, KEPT) == totals(db_session, FROM_SCRATCH), sql


def test_a_new_accounts_first_large_purchase_is_compared_with_everyones(db_session):
    for i in range(5):
        add_txn(db_session, f"other-{i}", "20.00", account="acct-other", day=DAY - timedelta(days=i))
    add_txn(db_session, "first", "100.00", account="acct-1", day=TODAY)
    db_session.flush()

    result = score_transaction(db_session, event_for("first", "100.00"))

    assert result.reasons[0] == (
        "Amount is 5.0x the average of 5 earlier outgoing FOOD_AND_DRINK transactions across all"
        " accounts; this account has too few of its own to compare with"
    )
    # Medium points even at 5x: everyone's average is weaker evidence than
    # the account's own. Plus the new category: 35, MEDIUM.
    assert result.score == 35 and result.level == "MEDIUM"


def test_everyones_history_counts_only_earlier_days_and_live_rows(db_session):
    # Five 20.00s, but two are on the same day and one was removed: only two
    # are earlier and live, too few to compare with.
    for i in range(2):
        add_txn(db_session, f"earlier-{i}", "20.00", account="acct-other", day=DAY)
    for i in range(2):
        add_txn(db_session, f"same-day-{i}", "20.00", account="acct-other", day=TODAY)
    add_txn(db_session, "removed", "20.00", account="acct-other", day=DAY, removed=True)
    add_txn(db_session, "first", "1000.00", account="acct-1", day=TODAY)
    db_session.flush()

    result = score_transaction(db_session, event_for("first", "1000.00"))

    assert not any("across all accounts" in r for r in result.reasons)


def test_an_account_with_its_own_history_is_never_compared_with_everyones(db_session):
    # Its own five 100.00s make 150.00 ordinary, even though it's 7.5x
    # everyone else's 20.00s.
    for i in range(5):
        add_txn(db_session, f"own-{i}", "100.00", account="acct-1", day=DAY - timedelta(days=i))
        add_txn(db_session, f"other-{i}", "20.00", account="acct-other", day=DAY - timedelta(days=i))
    add_txn(db_session, "new", "150.00", account="acct-1", day=TODAY)
    db_session.flush()

    assert score_transaction(db_session, event_for("new", "150.00")).reasons == []


def test_money_in_is_compared_with_everyones_money_in(db_session):
    # Everyone's purchases are 1,000.00; everyone's deposits are 10.00.
    # A first 100.00 deposit is 10x deposits, not a tenth of purchases.
    for i in range(5):
        add_txn(db_session, f"buy-{i}", "1000.00", account="acct-other", day=DAY)
        add_txn(db_session, f"dep-{i}", "-10.00", account="acct-other", day=DAY)
    add_txn(db_session, "first-deposit", "-100.00", account="acct-1", day=TODAY)
    db_session.flush()

    result = score_transaction(db_session, event_for("first-deposit", "-100.00"))

    assert result.reasons[0].startswith("Amount is 10.0x the average of 5 earlier incoming FOOD_AND_DRINK")


def test_the_lookup_reads_the_totals_table_by_its_key(db_session):
    # One row per item per day, found by (category, direction, day): never a
    # scan of every account's transactions.
    plan = db_session.execute(text(
        "SET LOCAL enable_seqscan = off; EXPLAIN (FORMAT JSON) "
        "SELECT sum(total), sum(count) FROM category_daily_totals "
        "WHERE category = 'W' AND money_out AND day < now()::date"
    )).scalar()
    node = plan[0]["Plan"]
    while "Plans" in node:
        node = node["Plans"][0]
    assert node["Index Name"] == "category_daily_totals_pkey"



def test_the_dashboards_ratio_is_never_the_all_accounts_one():
    # The dashboard labels it "vs. account average".
    from intelligence.queries import _extract_ratio

    population = (
        "Amount is 9.0x the average of 40 earlier outgoing W transactions across all accounts;"
        " this account has too few of its own to compare with"
    )
    assert _extract_ratio([population]) is None
    assert _extract_ratio([population, "Amount is 3.5x the average of this account's 7 earlier outgoing transactions"]) == 3.5
