"""Re-score stored transactions after the risk rules change.

Run from the repo root:

    intelligence/venv/bin/python -m intelligence.rescore --dry-run
    intelligence/venv/bin/python -m intelligence.rescore

What it does, for every live transaction that has a risk signal:
  - Scores it again with the current rules (risk_engine.score_transaction_id).
  - If score, level and reasons all match what's stored, it only records the
    current rule version: these rules agree with the stored score.
  - If anything differs, it writes the new score, level and reasons, and
    clears risk_summary. That summary was Claude's explanation of the *old*
    reasons; leaving it would show an explanation that contradicts the data
    next to it. No summary is better than a wrong one. The row goes back in
    the enrichment queue, so the worker writes a fresh one.
  - income_classification is never touched: it describes the transaction
    itself, not its risk reasons.

Removed transactions are skipped: their signal is kept as history and hidden
everywhere else (decision 30).

All updates happen in one database transaction, so a crash leaves nothing
half done. Running it twice changes nothing the second time. --dry-run
reports what would change and writes nothing.
"""
import argparse
import sys
from collections import Counter
from dataclasses import dataclass, field
from decimal import Decimal

from sqlalchemy import func
from sqlalchemy.orm import Session

from .db import SessionLocal
from .models import RiskSignal, Transaction, is_live
from .risk_engine import score_transaction_id


@dataclass
class RescoreResult:
    examined: int = 0
    changed: int = 0
    summaries_cleared: int = 0
    level_changes: Counter = field(default_factory=Counter)  # (old, new) -> count


def rescore(session: Session, *, dry_run: bool = False) -> RescoreResult:
    """Re-score every live transaction's risk signal. Commits unless dry_run."""
    result = RescoreResult()
    signals = (
        session.query(RiskSignal)
        .join(Transaction, Transaction.plaid_transaction_id == RiskSignal.plaid_transaction_id)
        .filter(is_live())
        .order_by(RiskSignal.plaid_transaction_id)
        .all()
    )

    for signal in signals:
        result.examined += 1
        new = score_transaction_id(session, signal.plaid_transaction_id)
        unchanged = (
            Decimal(signal.risk_score) == Decimal(str(new.score))
            and signal.risk_level == new.level
            and list(signal.reasons or []) == new.reasons
        )
        if not dry_run:
            signal.rule_version = new.rule_version
        if unchanged:
            continue

        result.changed += 1
        if signal.risk_level != new.level:
            result.level_changes[(signal.risk_level, new.level)] += 1
        if signal.risk_summary is not None:
            result.summaries_cleared += 1

        if not dry_run:
            signal.risk_score = new.score
            signal.risk_level = new.level
            signal.reasons = new.reasons
            signal.risk_summary = None
            signal.enriched_at = None
            signal.enrichment_attempts = 0
            signal.updated_at = func.now()

    if dry_run:
        session.rollback()
    else:
        session.commit()
    return result


def format_result(result: RescoreResult, dry_run: bool) -> str:
    verb = "would change" if dry_run else "changed"
    lines = [
        f"examined {result.examined} live risk signals; {verb} {result.changed}",
        f"  level changes: {sum(result.level_changes.values())}",
    ]
    for (old, new), n in sorted(result.level_changes.items()):
        lines.append(f"    {old:6} -> {new:6} {n}")
    lines.append(f"  Claude summaries {'to clear' if dry_run else 'cleared'}: {result.summaries_cleared}")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dry-run", action="store_true", help="report what would change; write nothing")
    args = parser.parse_args(argv)

    with SessionLocal() as session:
        result = rescore(session, dry_run=args.dry_run)
    print(format_result(result, args.dry_run))
    return 0


if __name__ == "__main__":
    sys.exit(main())
