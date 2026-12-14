"""The read-only queries behind the dashboard's API (main.py), the MCP server
(mcp_server.py) and the Ask page (nl_query.py).

Every function takes an open `session`, so tests can pass one that's rolled
back afterwards and callers decide how long it lives.
"""
import re
from datetime import date, timedelta

from sqlalchemy import and_, func
from sqlalchemy.orm import Session

from .models import Item, RiskSignal, Transaction, is_live

# The Risk trends chart needs the ratio as a number. It's only stored inside
# the reason the engine wrote ("Amount is 3.4x the average of ..."), so it's
# read back out of there rather than kept in a second column.
_RATIO_PATTERN = re.compile(r"(\d+\.?\d*)x")


def _extract_ratio(reasons: list[str]) -> float | None:
    """The ratio to the account's own average. Not the all-accounts one
    (decision 67): the dashboard labels this "vs. account average"."""
    for reason in reasons or []:
        if "across all accounts" in reason:
            continue
        match = _RATIO_PATTERN.search(reason)
        if match:
            return float(match.group(1))
    return None


def get_transaction_risk_summary(session: Session, plaid_transaction_id: str) -> dict | None:
    """The full risk assessment for one transaction, or None if it hasn't
    been scored yet (or the ID doesn't exist)."""
    signal = (
        session.query(RiskSignal)
        .filter(RiskSignal.plaid_transaction_id == plaid_transaction_id)
        .one_or_none()
    )
    if signal is None:
        return None

    return {
        "plaid_transaction_id": signal.plaid_transaction_id,
        "risk_level": signal.risk_level,
        "risk_score": float(signal.risk_score),
        "reasons": signal.reasons,
        "risk_summary": signal.risk_summary,
        "income_classification": signal.income_classification,
    }


def query_spending_by_category(
    session: Session,
    category: str,
    start_date: date | None = None,
    end_date: date | None = None,
) -> dict:
    """Total spend and transaction count in one category, optionally
    restricted to a date range. Matches on Transaction.category exactly —
    the same normalized category storage.go writes on the Go side."""
    q = session.query(
        func.sum(Transaction.amount), func.count(Transaction.id)
    ).filter(Transaction.category == category, is_live())

    if start_date is not None:
        q = q.filter(Transaction.transaction_date >= start_date)
    if end_date is not None:
        q = q.filter(Transaction.transaction_date <= end_date)

    total, count = q.one()
    return {
        "category": category,
        "total_amount": float(total or 0),
        "transaction_count": count or 0,
    }


RISK_LEVELS = ("LOW", "MEDIUM", "HIGH")
# The most rows one call returns. They go back to Claude as input, which is
# paid for: a million-row request once came to 645,000 characters.
MAX_FLAGGED = 50


def get_flagged_transactions(
    session: Session, risk_level: str = "HIGH", limit: int = 20
) -> list[dict]:
    """The most recent transactions at exactly the given risk level, newest
    first. The caller is an AI model, so a level or limit that isn't allowed
    is an error that says what is: an empty list for "high" would read as
    "nothing is flagged"."""
    if risk_level not in RISK_LEVELS:
        raise ValueError(f"risk_level must be one of {', '.join(RISK_LEVELS)}")
    if not 1 <= limit <= MAX_FLAGGED:
        raise ValueError(f"limit must be from 1 to {MAX_FLAGGED}")
    rows = (
        session.query(RiskSignal, Transaction)
        .join(Transaction, RiskSignal.plaid_transaction_id == Transaction.plaid_transaction_id)
        .filter(RiskSignal.risk_level == risk_level, is_live())
        .order_by(Transaction.transaction_date.desc(), Transaction.id.desc())
        .limit(limit)
        .all()
    )

    return [
        {
            "plaid_transaction_id": rs.plaid_transaction_id,
            "merchant_name": txn.merchant_name,
            "amount": float(txn.amount),
            "category": txn.category,
            "transaction_date": str(txn.transaction_date),
            "risk_level": rs.risk_level,
            "risk_score": float(rs.risk_score),
            "risk_summary": rs.risk_summary,
        }
        for rs, txn in rows
    ]


# The dashboard's filters: which risk levels each one shows.
RISK_FILTERS = {"flagged": ("MEDIUM", "HIGH"), "high": ("HIGH",)}


def list_recent_transactions(session: Session, limit: int = 50, risk: str | None = None) -> list[dict]:
    """The most recent transactions with their risk signal. With no risk
    filter that's every live row, LOW and not-yet-scored included, since a
    feed shows everything. With "flagged" or "high" it's the most recent
    rows at those levels, however old: the latest 50 rows are often all LOW,
    which would hide every flag."""
    query = (
        session.query(Transaction, RiskSignal)
        .outerjoin(RiskSignal, RiskSignal.plaid_transaction_id == Transaction.plaid_transaction_id)
        .filter(is_live())
    )
    if risk is not None:
        query = query.filter(RiskSignal.risk_level.in_(RISK_FILTERS[risk]))
    rows = (
        query.order_by(Transaction.transaction_date.desc(), Transaction.id.desc())
        .limit(limit)
        .all()
    )

    return [
        {
            "plaid_transaction_id": txn.plaid_transaction_id,
            "merchant_name": txn.merchant_name,
            "amount": float(txn.amount),
            "category": txn.category,
            "transaction_date": str(txn.transaction_date),
            "risk_level": rs.risk_level if rs else None,
            "risk_score": float(rs.risk_score) if rs else None,
            "risk_summary": rs.risk_summary if rs else None,
            "ratio_to_average": _extract_ratio(rs.reasons) if rs else None,
            # The rules' own words, so the dashboard can show what Claude's
            # summary was written from, next to the summary.
            "reasons": list(rs.reasons) if rs else [],
        }
        for txn, rs in rows
    ]


def list_accounts(session: Session) -> list[dict]:
    """Every linked account, with a transaction count — enough for an
    Accounts view without exposing anything about the encrypted token
    itself (Item has no column for it at all)."""
    rows = (
        session.query(Item, func.count(Transaction.id))
        # is_live() goes in the JOIN condition, not a WHERE: a WHERE would
        # drop every item whose transactions were all removed (or that has
        # none yet), instead of listing it with a count of 0.
        .outerjoin(Transaction, and_(Transaction.item_id == Item.item_id, is_live()))
        .group_by(Item.id)
        .order_by(Item.created_at.desc())
        .all()
    )
    return [
        {
            "item_id": item.item_id,
            "created_at": item.created_at.isoformat(),
            "transaction_count": count,
        }
        for item, count in rows
    ]


def get_summary_stats(session: Session) -> dict:
    """The three numbers the Overview stat cards need, computed directly
    rather than the frontend re-deriving them from a full transaction list."""
    account_count = session.query(func.count(Item.id)).scalar() or 0

    # By when the transaction happened, not when it was scored: linking an
    # account scores its whole history at once.
    seven_days_ago = date.today() - timedelta(days=7)
    flagged_7d = (
        session.query(RiskSignal.risk_level, func.count(RiskSignal.id))
        .join(Transaction, Transaction.plaid_transaction_id == RiskSignal.plaid_transaction_id)
        .filter(
            Transaction.transaction_date >= seven_days_ago,
            RiskSignal.risk_level.in_(["MEDIUM", "HIGH"]),
            is_live(),
        )
        .group_by(RiskSignal.risk_level)
        .all()
    )
    flagged_by_level = {level: count for level, count in flagged_7d}

    thirty_days_ago = date.today() - timedelta(days=30)
    # Plaid convention: positive amount = money OUT of the account — summing
    # only positive amounts is "spend," not net cash flow.
    spend_30d = (
        session.query(func.sum(Transaction.amount))
        .filter(Transaction.transaction_date >= thirty_days_ago, Transaction.amount > 0, is_live())
        .scalar()
    )

    return {
        "account_count": account_count,
        "flagged_medium_7d": flagged_by_level.get("MEDIUM", 0),
        "flagged_high_7d": flagged_by_level.get("HIGH", 0),
        "spend_30d": float(spend_30d or 0),
    }
