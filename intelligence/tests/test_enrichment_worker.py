"""Scoring and enrichment as two separate steps, against real Postgres.

The consumer saves the rule score without Claude; the worker adds summaries
later. These tests pin down the contract between the two: what's queued,
what survives a redelivered message, and what happens to the queue when
Claude misbehaves.
"""
from contextlib import nullcontext
from datetime import timedelta
from decimal import Decimal

import pytest

from intelligence import config
from intelligence.circuit_breaker import CircuitBreaker
from intelligence.consumer import save_assessment
from intelligence.enrichment import EnrichmentResult, Outcome
from intelligence.enrichment_worker import MAX_ATTEMPTS, backlog, drain, run_batch
from intelligence.models import RiskSignal
from intelligence.risk_engine import RiskAssessment
from intelligence.tests.test_removed_transactions import TODAY, add_txn

BIG = RiskAssessment(score=40.0, level="MEDIUM", reasons=["Amount is 6.0x this account's average outgoing transaction"])
SMALL = RiskAssessment(score=0.0, level="LOW", reasons=[])


class ScriptedEnricher:
    """Stands in for Enricher: returns scripted outcomes, records what it saw.
    `during` runs once, mid-call, to simulate something changing the row
    while Claude is answering."""

    def __init__(self, *outcomes, during=None):
        self.outcomes = list(outcomes)
        self.seen = []
        self.during = during
        self.breaker = CircuitBreaker()

    def enrich(self, inp):
        self.seen.append(inp.plaid_transaction_id)
        if self.during:
            self.during()
            self.during = None
        outcome = self.outcomes.pop(0) if len(self.outcomes) > 1 else self.outcomes[0]
        if outcome is Outcome.OK:
            return EnrichmentResult(Outcome.OK, summary=f"summary of {inp.plaid_transaction_id}",
                                    income_classification=None)
        return EnrichmentResult(outcome)


@pytest.fixture
def factory(db_session):
    return lambda: nullcontext(db_session)


def signal(session, plaid_id):
    session.expire_all()
    return session.query(RiskSignal).filter_by(plaid_transaction_id=plaid_id).one()


def score(session, plaid_id, assessment, amount="60.00", **kw):
    if not kw.pop("exists", False):
        add_txn(session, plaid_id, amount, **kw)
    save_assessment(session, plaid_id, assessment)
    session.commit()


# --- the consumer side --------------------------------------------------------

def test_new_score_is_saved_and_queued_for_enrichment(db_session):
    score(db_session, "t1", BIG)
    s = signal(db_session, "t1")
    assert (s.risk_level, s.reasons, s.risk_summary, s.enriched_at) == ("MEDIUM", BIG.reasons, None, None)
    assert backlog(db_session) == 1


def test_redelivered_event_keeps_the_existing_summary(db_session, factory):
    score(db_session, "t1", BIG)
    run_batch(factory, ScriptedEnricher(Outcome.OK))
    enriched_at = signal(db_session, "t1").enriched_at

    save_assessment(db_session, "t1", BIG)   # same event again (at-least-once)
    db_session.commit()

    s = signal(db_session, "t1")
    assert s.risk_summary == "summary of t1"
    assert s.enriched_at == enriched_at
    assert backlog(db_session) == 0


def test_changed_reasons_clear_the_summary_and_requeue(db_session, factory):
    score(db_session, "t1", BIG)
    run_batch(factory, ScriptedEnricher(Outcome.OK))

    save_assessment(db_session, "t1", SMALL)
    db_session.commit()

    s = signal(db_session, "t1")
    assert (s.risk_level, s.risk_summary, s.enriched_at, s.enrichment_attempts) == ("LOW", None, None, 0)
    assert backlog(db_session) == 1


# --- the worker side ----------------------------------------------------------

def test_worker_enriches_high_then_medium_then_low_and_skips_removed(db_session, factory):
    day = TODAY - timedelta(days=10)
    score(db_session, "low", SMALL, day=day)
    score(db_session, "medium", BIG, day=day)
    score(db_session, "high", RiskAssessment(60.0, "HIGH", ["x"]), day=day)
    score(db_session, "gone", BIG, day=day, removed=True)
    enricher = ScriptedEnricher(Outcome.OK)

    stats = drain(factory, enricher)

    assert enricher.seen == ["high", "medium", "low"]
    assert stats.enriched == 3
    assert signal(db_session, "medium").risk_summary == "summary of medium"
    assert signal(db_session, "gone").risk_summary is None


def test_claude_unavailable_stops_the_batch_and_costs_nothing(db_session, factory):
    for i in range(3):
        score(db_session, f"t{i}", BIG)

    stats = run_batch(factory, ScriptedEnricher(Outcome.UNAVAILABLE))

    assert stats.unavailable
    assert stats.enriched == 0
    assert backlog(db_session) == 3
    assert all(signal(db_session, f"t{i}").enrichment_attempts == 0 for i in range(3))
    # The rule scores were never at risk:
    assert all(signal(db_session, f"t{i}").risk_level == "MEDIUM" for i in range(3))


def test_backlog_drains_once_claude_is_back(db_session, factory):
    for i in range(5):
        score(db_session, f"t{i}", BIG)
    assert drain(factory, ScriptedEnricher(Outcome.UNAVAILABLE)).unavailable
    assert backlog(db_session) == 5

    stats = drain(factory, ScriptedEnricher(Outcome.OK))

    assert (stats.enriched, stats.unavailable) == (5, False)
    assert backlog(db_session) == 0


def test_unusable_answers_count_attempts_and_give_up(db_session, factory):
    score(db_session, "t1", BIG)
    for attempt in range(1, MAX_ATTEMPTS + 1):
        stats = run_batch(factory, ScriptedEnricher(Outcome.UNUSABLE))
        assert stats.unusable == 1
        assert signal(db_session, "t1").enrichment_attempts == attempt

    assert backlog(db_session) == 0     # given up: no longer queued
    enricher = ScriptedEnricher(Outcome.OK)
    run_batch(factory, enricher)
    assert enricher.seen == []           # and never asked again


def test_summary_for_a_row_that_changed_meanwhile_is_dropped(db_session, factory):
    score(db_session, "t1", BIG)

    def rescored():  # the consumer re-scores t1 while Claude is still answering
        save_assessment(db_session, "t1", SMALL)
        db_session.commit()

    stats = run_batch(factory, ScriptedEnricher(Outcome.OK, during=rescored))

    assert stats.stale == 1
    s = signal(db_session, "t1")
    assert (s.risk_level, s.risk_summary) == ("LOW", None)  # no summary of the old reasons
    assert backlog(db_session) == 1                           # still queued for a fresh one


def test_risk_score_comparison_survives_numeric_rounding(db_session, factory):
    # risk_score is NUMERIC(5,2): the guard compares the stored value, not the float.
    score(db_session, "t1", RiskAssessment(score=33.333, level="MEDIUM", reasons=["r"]))
    assert signal(db_session, "t1").risk_score == Decimal("33.33")
    assert run_batch(factory, ScriptedEnricher(Outcome.OK)).enriched == 1


# Same score and level, different reasons: a 6x amount (40) and velocity plus
# a new category (25 + 15) are both 40 / MEDIUM. Only the reasons tell them
# apart, and a summary of one is wrong for the other.
SAME_SCORE_OTHER_REASONS = RiskAssessment(
    score=40.0, level="MEDIUM",
    reasons=["5 transactions on the same day", "First transaction in category 'TRAVEL' for this account"],
)


def test_consumer_requeues_when_only_the_reasons_change(db_session, factory):
    score(db_session, "t1", BIG)
    run_batch(factory, ScriptedEnricher(Outcome.OK))

    save_assessment(db_session, "t1", SAME_SCORE_OTHER_REASONS)
    db_session.commit()

    assert signal(db_session, "t1").risk_summary is None
    assert backlog(db_session) == 1


def test_worker_drops_a_summary_when_only_the_reasons_changed(db_session, factory):
    score(db_session, "t1", BIG)

    def rescored():
        save_assessment(db_session, "t1", SAME_SCORE_OTHER_REASONS)
        db_session.commit()

    stats = run_batch(factory, ScriptedEnricher(Outcome.OK, during=rescored))

    assert stats.stale == 1
    assert signal(db_session, "t1").risk_summary is None


def test_levels_left_out_get_no_summary_and_dont_count_as_waiting(db_session, factory, monkeypatch):
    score(db_session, "low", SMALL)
    score(db_session, "medium", BIG)
    assert backlog(db_session) == 2
    monkeypatch.setattr(config, "CLAUDE_SUMMARY_LEVELS", ["MEDIUM", "HIGH"])
    assert backlog(db_session) == 1
    enricher = ScriptedEnricher(Outcome.OK)
    drain(factory, enricher)
    assert enricher.seen == ["medium"]
    assert signal(db_session, "low").risk_summary is None
