"""Tests for the rescore backfill (intelligence/rescore.py)."""
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from intelligence.models import RiskSignal
from intelligence.rescore import rescore
from intelligence.tests.test_removed_transactions import TODAY, add_txn

D = TODAY - timedelta(days=30)


def add_signal(session, plaid_id, score, level, reasons, *, summary="old summary", income="salary"):
    session.add(RiskSignal(
        plaid_transaction_id=plaid_id, risk_score=Decimal(score), risk_level=level,
        reasons=reasons, risk_summary=summary, income_classification=income,
        enriched_at=datetime.now(timezone.utc) if summary else None,
        enrichment_attempts=1,
    ))
    session.flush()


def signal(session, plaid_id):
    session.expire_all()
    return session.query(RiskSignal).filter_by(plaid_transaction_id=plaid_id).one()


def setup_account(session):
    """Five ordinary 10.00 days, then a 60.00 purchase: 6x the average, so the
    correct score is 40 / MEDIUM with one reason."""
    for i in range(5):
        add_txn(session, f"hist-{i}", "10.00", day=D - timedelta(days=i + 1))
        add_signal(session, f"hist-{i}", "15.00", "LOW",
                   ["First transaction in category 'FOOD_AND_DRINK' for this account"] if i == 4 else [])
    add_txn(session, "big", "60.00", day=D)


CORRECT_BIG = (Decimal("40.00"), "MEDIUM",
               ["Amount is 6.0x the average of this account's 5 earlier outgoing FOOD_AND_DRINK transactions"])


def test_stale_signal_is_corrected_and_its_summary_cleared(db_session):
    setup_account(db_session)
    add_signal(db_session, "big", "55.00", "HIGH", ["something the old rules said"])
    db_session.commit()

    result = rescore(db_session)

    s = signal(db_session, "big")
    assert (s.risk_score, s.risk_level, s.reasons) == CORRECT_BIG
    assert s.risk_summary is None              # explained the old reasons
    assert (s.enriched_at, s.enrichment_attempts) == (None, 0)  # back in the enrichment queue
    assert s.income_classification == "salary"  # never touched
    assert result.level_changes[("HIGH", "MEDIUM")] == 1
    assert result.summaries_cleared >= 1


def test_correct_signal_is_left_alone(db_session):
    setup_account(db_session)
    add_signal(db_session, "big", *map(str, CORRECT_BIG[:2]), CORRECT_BIG[2])
    db_session.commit()
    before = signal(db_session, "big").updated_at

    rescore(db_session)

    s = signal(db_session, "big")
    assert s.risk_summary == "old summary"
    assert s.updated_at == before


def test_second_run_changes_nothing(db_session):
    setup_account(db_session)
    add_signal(db_session, "big", "55.00", "HIGH", ["stale"])
    db_session.commit()

    first = rescore(db_session)
    second = rescore(db_session)

    assert first.changed > 0
    assert second.changed == 0


def test_dry_run_reports_but_writes_nothing(db_session):
    setup_account(db_session)
    add_signal(db_session, "big", "55.00", "HIGH", ["stale"])
    db_session.commit()

    result = rescore(db_session, dry_run=True)

    assert result.level_changes[("HIGH", "MEDIUM")] == 1
    s = signal(db_session, "big")
    assert (s.risk_level, s.reasons, s.risk_summary) == ("HIGH", ["stale"], "old summary")


def test_removed_transactions_keep_their_old_signal(db_session):
    setup_account(db_session)
    add_txn(db_session, "gone", "60.00", day=D, removed=True)
    add_signal(db_session, "gone", "55.00", "HIGH", ["kept for history"])
    db_session.commit()

    rescore(db_session)

    s = signal(db_session, "gone")
    assert (s.risk_level, s.reasons, s.risk_summary) == ("HIGH", ["kept for history"], "old summary")
