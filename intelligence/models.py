"""SQLAlchemy ORM models — per the project's own tech stack decision (README
Section 4: "SQLAlchemy — ORM layer for this service's DB access"), the Python
side deliberately uses an ORM here, unlike Go's raw-SQL approach — a real,
per-service choice matching the polyglot architecture's own rationale
(matching language/tool strengths to workload, not using one style everywhere).
"""
import uuid

from sqlalchemy import BigInteger, Boolean, Column, Date, DateTime, Integer, Numeric, String, func
from sqlalchemy.dialects.postgresql import JSONB, UUID

from .db import Base


class Item(Base):
    """Read-only mapping onto the table Go's storage package owns writes to
    (SaveItem). Never maps access_token_encrypted — nothing on the Python
    side has any reason to touch the encrypted token at all, so it's simply
    not a column here; the ORM can't leak a field it was never told about."""

    __tablename__ = "items"

    id = Column(UUID(as_uuid=True), primary_key=True)
    item_id = Column(String, unique=True, nullable=False)
    created_at = Column(DateTime(timezone=True), server_default=func.now())


class Transaction(Base):
    """Read-mostly mapping onto the table Go's `storage` package owns writes
    to. The risk engine queries this for historical context (an account's
    past amounts/categories) — it never writes here; that stays Go's job."""

    __tablename__ = "transactions"

    id = Column(UUID(as_uuid=True), primary_key=True)
    item_id = Column(String, nullable=False)
    account_id = Column(String, nullable=False)
    plaid_transaction_id = Column(String, unique=True, nullable=False)
    raw_payload = Column(JSONB, nullable=False)
    amount = Column(Numeric(12, 2), nullable=False)
    iso_currency_code = Column(String)
    merchant_name = Column(String)
    category = Column(String)
    transaction_date = Column(Date, nullable=False)
    pending = Column(Boolean, nullable=False, default=False)
    # Migration 000006. Set by Go's sync when Plaid lists the transaction in
    # `removed`; NULL means it still exists at the bank.
    pending_transaction_id = Column(String)
    removed_at = Column(DateTime(timezone=True))
    created_at = Column(DateTime(timezone=True), server_default=func.now())
    updated_at = Column(DateTime(timezone=True), server_default=func.now())


def is_live():
    """SQL condition for transactions that still exist at the bank.

    Removed transactions are soft-deleted (decision 25 in docs/decisions.md),
    so every query that counts, sums or averages transactions must use this.
    Forgetting it double-counts a pending transaction and its posted version.
    """
    return Transaction.removed_at.is_(None)


class CategoryDailyTotal(Base):
    """Every account's live amounts added up per category, direction and day
    (migration 000013). A trigger on `transactions` keeps it current; this
    service only reads it. The amount rule uses it when an account has too
    little history of its own (decision 67)."""

    __tablename__ = "category_daily_totals"

    category = Column(String, primary_key=True)
    money_out = Column(Boolean, primary_key=True)
    day = Column(Date, primary_key=True)
    item_id = Column(String, primary_key=True)
    total = Column(Numeric(18, 2), nullable=False)
    count = Column(BigInteger, nullable=False)


class RiskSignal(Base):
    """This service's own table — the actual output of the risk engine."""

    __tablename__ = "risk_signals"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    plaid_transaction_id = Column(String, unique=True, nullable=False)
    risk_score = Column(Numeric(5, 2), nullable=False)
    risk_level = Column(String, nullable=False)
    reasons = Column(JSONB, nullable=False, default=list)
    # Phase 6 additions — populated by enrichment.py's Claude call, alongside
    # (not instead of) the rule engine's score/level/reasons above. Nullable
    # because rows scored before Phase 6 shipped won't have these until
    # they're re-enriched.
    risk_summary = Column(String)
    income_classification = Column(String)
    # Migration 000008. The enrichment worker's queue: NULL enriched_at means
    # the row still needs a summary. enrichment_attempts counts unusable
    # answers from Claude (not outages); the worker gives up at 3.
    enriched_at = Column(DateTime(timezone=True))
    enrichment_attempts = Column(Integer, nullable=False, default=0, server_default="0")
    created_at = Column(DateTime(timezone=True), server_default=func.now())
    updated_at = Column(DateTime(timezone=True), server_default=func.now())
