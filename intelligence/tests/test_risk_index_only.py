"""The risk engine's history queries must be answered from the index alone.

Each rule reads an account's earlier transactions. If a query needs a column
that isn't in the covering index (migration 000010), Postgres has to fetch
every one of those rows from the table, and on long histories that made each
score 4x slower (decision 57). The easy way to break it again is innocent:
count(Transaction.id) instead of count(*), or a new rule reading a new column.

This test applies the real migration, records the SQL the engine actually
runs, and checks the plan of every history query. The test table is tiny, so
the planner would rather scan it whole; table and bitmap scans are switched
off to make it pick an index, and then the only question left is whether
that index covers the query (Index Only Scan) or not (Index Scan).
"""
import json
from datetime import timedelta
from pathlib import Path

from sqlalchemy import event, text

from intelligence.risk_engine import score_transaction
from intelligence.tests.test_removed_transactions import TODAY, add_txn, event_for

MIGRATION = (
    Path(__file__).resolve().parents[2]
    / "ingestion" / "migrations" / "000010_cover_transaction_history_index.up.sql"
)
COVERING_INDEX = "idx_transactions_account_date_covering"


def scans_of_transactions(plan):
    """Every plan node that reads the transactions table, however deeply nested."""
    if plan.get("Relation Name") == "transactions":
        yield plan
    for child in plan.get("Plans", []):
        yield from scans_of_transactions(child)


def test_history_queries_are_index_only(db_session):
    conn = db_session.connection()
    # The real migration, minus CONCURRENTLY, which can't run inside the
    # test's transaction. Same index otherwise.
    conn.exec_driver_sql(MIGRATION.read_text().replace("CONCURRENTLY ", ""))

    for i in range(3):
        add_txn(db_session, f"hist-{i}", "10.00", day=TODAY - timedelta(days=i + 1))
    add_txn(db_session, "new", "50.00", category="TRAVEL", day=TODAY)

    history_queries = []

    def record(_conn, _cursor, statement, parameters, _context, _executemany):
        if "WHERE transactions.account_id = " in statement:
            history_queries.append((statement, parameters))

    event.listen(conn, "before_cursor_execute", record)
    try:
        score_transaction(db_session, event_for("new", "50.00"))
    finally:
        event.remove(conn, "before_cursor_execute", record)

    # Amount in this category, amount in this direction (the category has
    # fewer than MIN_AMOUNT_HISTORY rows, so it falls back), velocity (same
    # day), new category.
    assert len(history_queries) == 4, [q for q, _ in history_queries]

    conn.execute(text("SET LOCAL enable_seqscan = off"))
    conn.execute(text("SET LOCAL enable_bitmapscan = off"))
    for statement, parameters in history_queries:
        raw = conn.exec_driver_sql("EXPLAIN (FORMAT JSON) " + statement, parameters).scalar()
        plan = (raw if isinstance(raw, list) else json.loads(raw))[0]["Plan"]
        scans = list(scans_of_transactions(plan))
        assert scans, statement
        for scan in scans:
            assert (scan["Node Type"], scan.get("Index Name")) == ("Index Only Scan", COVERING_INDEX), (
                f"{statement}\nreads the table: {scan['Node Type']} on {scan.get('Index Name')}"
            )
