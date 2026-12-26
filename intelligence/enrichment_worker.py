"""Fills in Claude summaries after scoring, off the scoring path.

The consumer saves each rule score with enriched_at = NULL. This worker picks
those rows up, asks Claude, and saves the summary. Runs in the background of
the intelligence service when ANTHROPIC_API_KEY is set, or by hand to drain
a backlog (for example after an outage, or after rescore cleared summaries):

    intelligence/venv/bin/python -m intelligence.enrichment_worker

Rules:
  - HIGH first, then MEDIUM, then LOW; oldest first within a level.
  - Removed transactions are skipped, and so are levels left out of
    CLAUDE_SUMMARY_LEVELS (config.py).
  - No database session is open while waiting for Claude.
  - Claude unavailable (outage, or the breaker is open): stop the batch and
    wait. The row keeps its place and loses nothing.
  - Claude answered with something unusable: count an attempt. After 3, the
    row is left without a summary for good.
  - A summary is only saved if the row's score, level and reasons are still
    the ones it was written for. If the consumer or rescore changed them
    meanwhile, the summary would explain the wrong thing, so it's dropped
    and the row stays queued.
"""
import argparse
import logging
import sys
import threading
import time
from collections.abc import Callable
from contextlib import AbstractContextManager
from dataclasses import dataclass

from sqlalchemy import case, func, update
from sqlalchemy.orm import Session

from . import config
from .claude import make_client
from .enrichment import EnrichmentInput, Enricher, Outcome
from .models import RiskSignal, Transaction, is_live

logger = logging.getLogger(__name__)

MAX_ATTEMPTS = 3
BATCH_SIZE = 20
IDLE_SECONDS = 2.0
DB_ERROR_BACKOFF_MAX = 60.0

SessionFactory = Callable[[], AbstractContextManager[Session]]


@dataclass
class BatchStats:
    enriched: int = 0
    unusable: int = 0
    unavailable: bool = False  # the batch stopped because Claude is unavailable
    stale: int = 0  # summary dropped: the row changed while Claude was answering
    fetched: int = 0


def awaiting(session: Session):
    """Rows still waiting for a summary, in the order the worker takes them."""
    priority = case((RiskSignal.risk_level == "HIGH", 0), (RiskSignal.risk_level == "MEDIUM", 1), else_=2)
    return (
        session.query(RiskSignal, Transaction)
        .join(Transaction, Transaction.plaid_transaction_id == RiskSignal.plaid_transaction_id)
        .filter(RiskSignal.enriched_at.is_(None))
        .filter(RiskSignal.enrichment_attempts < MAX_ATTEMPTS)
        .filter(RiskSignal.risk_level.in_(config.CLAUDE_SUMMARY_LEVELS))
        .filter(is_live())
        .order_by(priority, RiskSignal.created_at, RiskSignal.plaid_transaction_id)
    )


def backlog(session: Session) -> int:
    return awaiting(session).count()


def _fetch(session_factory: SessionFactory, limit: int) -> list[EnrichmentInput]:
    with session_factory() as session:
        return [
            EnrichmentInput(
                plaid_transaction_id=signal.plaid_transaction_id,
                merchant_name=txn.merchant_name,
                category=txn.category,
                amount=txn.amount,
                transaction_date=txn.transaction_date,
                risk_level=signal.risk_level,
                risk_score=signal.risk_score,
                reasons=list(signal.reasons or []),
            )
            for signal, txn in awaiting(session).limit(limit).all()
        ]


def _unchanged(inp: EnrichmentInput):
    """SQL guard: the row is still waiting, and still has the score, level
    and reasons this answer was about."""
    return (
        (RiskSignal.plaid_transaction_id == inp.plaid_transaction_id)
        & RiskSignal.enriched_at.is_(None)
        & (RiskSignal.risk_score == inp.risk_score)
        & (RiskSignal.risk_level == inp.risk_level)
        & (RiskSignal.reasons == inp.reasons)
    )


def run_batch(session_factory: SessionFactory, enricher: Enricher, limit: int = BATCH_SIZE) -> BatchStats:
    stats = BatchStats()
    batch = _fetch(session_factory, limit)
    stats.fetched = len(batch)

    for inp in batch:
        result = enricher.enrich(inp)  # no session open here
        if result.outcome is Outcome.UNAVAILABLE:
            stats.unavailable = True
            break

        with session_factory() as session:
            if result.outcome is Outcome.OK:
                values = {
                    "risk_summary": result.summary,
                    "income_classification": result.income_classification,
                    "enriched_at": func.now(),
                    "updated_at": func.now(),
                }
            else:
                values = {"enrichment_attempts": RiskSignal.enrichment_attempts + 1}
            updated = session.execute(update(RiskSignal).where(_unchanged(inp)).values(**values)).rowcount
            session.commit()

        if updated == 0:
            stats.stale += 1
        elif result.outcome is Outcome.OK:
            stats.enriched += 1
        else:
            stats.unusable += 1
    return stats


def run_forever(session_factory: SessionFactory, enricher: Enricher, stop: threading.Event) -> None:
    """Enrich until stop is set. Sleeps while there's nothing to do, while the
    breaker is open, and (with backoff) while the database is unreachable."""
    db_backoff = 1.0
    while not stop.is_set():
        try:
            stats = run_batch(session_factory, enricher)
            db_backoff = 1.0
        except Exception:
            logger.exception("enrichment worker: batch failed, retrying in %.0fs", db_backoff)
            stop.wait(db_backoff)
            db_backoff = min(db_backoff * 2, DB_ERROR_BACKOFF_MAX)
            continue

        if stats.enriched or stats.unusable or stats.stale:
            logger.info(
                "enrichment worker: enriched=%d unusable=%d stale=%d",
                stats.enriched, stats.unusable, stats.stale,
            )
        if stats.unavailable:
            # Breaker open (or about to be): sleep until the next trial is allowed.
            stop.wait(max(enricher.breaker.seconds_until_trial(), 1.0))
        elif stats.fetched < BATCH_SIZE:
            stop.wait(IDLE_SECONDS)


def drain(session_factory: SessionFactory, enricher: Enricher) -> BatchStats:
    """Enrich until nothing is waiting, or Claude is unavailable."""
    total = BatchStats()
    while True:
        stats = run_batch(session_factory, enricher)
        total.enriched += stats.enriched
        total.unusable += stats.unusable
        total.stale += stats.stale
        total.fetched += stats.fetched
        if stats.unavailable:
            total.unavailable = True
            return total
        if stats.fetched == 0:
            return total


def main(argv: list[str] | None = None) -> int:
    from .db import SessionLocal

    # No options, but --help works and a mistyped flag fails.
    argparse.ArgumentParser(description="Fill in every missing Claude summary, then exit.").parse_args(argv)
    logging.basicConfig(level=logging.INFO)

    client = make_client()
    if client is None:
        print("ANTHROPIC_API_KEY is not set; nothing to do.")
        return 1
    enricher = Enricher(client)

    with SessionLocal() as session:
        before = backlog(session)
    started = time.monotonic()
    total = drain(SessionLocal, enricher)
    with SessionLocal() as session:
        after = backlog(session)

    print(
        f"waiting before: {before}, enriched: {total.enriched}, unusable answers: {total.unusable}, "
        f"changed meanwhile: {total.stale}, waiting now: {after} ({time.monotonic() - started:.1f}s)"
    )
    if total.unavailable:
        print("stopped early: Claude is unavailable. Run again later.")
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
