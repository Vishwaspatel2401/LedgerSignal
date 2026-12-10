"""Shared pytest fixtures.

db_session gives each test a real Postgres session inside a brand-new,
throwaway schema, wrapped in a transaction that is rolled back at the end.
So tests can run against the dev database without seeing or touching its
data, and they leave nothing behind, not even the tables.
"""
import os
import uuid
from pathlib import Path

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session

from intelligence import config
from intelligence.db import Base

MIGRATIONS = Path(__file__).resolve().parents[2] / "ingestion" / "migrations"
# Tables a migration creates along with something SQLAlchemy can't (a
# trigger), so the migration itself builds them in tests.
FROM_MIGRATIONS = {"category_daily_totals": "000013_create_category_daily_totals.up.sql"}


def apply_migration(connection, filename: str) -> None:
    """Run one of Go's migrations inside the test's transaction: without its
    own BEGIN/COMMIT (COMMIT would end the test's transaction) and without
    CONCURRENTLY (not allowed in a transaction). Same SQL otherwise."""
    sql = (MIGRATIONS / filename).read_text()
    lines = [line for line in sql.splitlines() if line.strip() not in ("BEGIN;", "COMMIT;")]
    connection.exec_driver_sql("\n".join(lines).replace("CONCURRENTLY ", ""))


@pytest.fixture
def db_session():
    engine = create_engine(config.DATABASE_URL)
    try:
        connection = engine.connect()
    except OperationalError as exc:
        # Same rule as the Go Kafka tests: skip on a laptop without Docker
        # running, but fail in CI, where a skipped test would look green.
        if os.environ.get("CI"):
            pytest.fail(f"Postgres not reachable in CI: {exc}")
        pytest.skip(f"Postgres not reachable ({exc}); start it with `docker compose up -d postgres`")

    outer = connection.begin()
    schema = f"test_{uuid.uuid4().hex[:12]}"
    connection.execute(text(f"CREATE SCHEMA {schema}"))
    # SET LOCAL only lasts until the end of this transaction.
    connection.execute(text(f"SET LOCAL search_path TO {schema}"))
    Base.metadata.create_all(
        connection,
        tables=[t for t in Base.metadata.sorted_tables if t.name not in FROM_MIGRATIONS],
    )
    for filename in FROM_MIGRATIONS.values():
        apply_migration(connection, filename)

    # create_savepoint: if code under test calls session.commit(), it commits
    # a savepoint inside our transaction, not the transaction itself.
    session = Session(bind=connection, join_transaction_mode="create_savepoint")
    try:
        yield session
    finally:
        session.close()
        outer.rollback()  # drops the schema, the tables and every row
        connection.close()
        engine.dispose()


@pytest.fixture
def kafka_brokers():
    """The broker address, after checking something is listening there.
    Skips locally if Redpanda isn't running; fails in CI."""
    import socket

    host, _, port = config.KAFKA_BROKERS.split(",")[0].rpartition(":")
    try:
        socket.create_connection((host, int(port)), timeout=2).close()
    except OSError as exc:
        if os.environ.get("CI"):
            pytest.fail(f"Kafka not reachable in CI: {exc}")
        pytest.skip(f"Kafka not reachable ({exc}); start it with `docker compose up -d redpanda`")
    return config.KAFKA_BROKERS
