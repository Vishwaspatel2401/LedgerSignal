"""Shared pytest fixtures.

db_session gives each test a real Postgres session inside a brand-new,
throwaway schema, wrapped in a transaction that is rolled back at the end.
So tests can run against the dev database without seeing or touching its
data, and they leave nothing behind, not even the tables.
"""
import os
import uuid

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session

from intelligence import config
from intelligence.db import Base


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
    Base.metadata.create_all(connection)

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
