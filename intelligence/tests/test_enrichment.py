"""The enricher against a fake Claude server, through the real anthropic SDK.

Each failure mode Claude can have in production, and what the enricher must
do with it: answer, call it unusable (the row's fault), or call it
unavailable (Claude's fault, which also feeds the circuit breaker).
"""
import time
from datetime import date
from decimal import Decimal

import anthropic
import pytest

from intelligence.circuit_breaker import OPEN, CircuitBreaker
from intelligence.enrichment import EnrichmentInput, Enricher, Outcome, parse_reply
from intelligence.fake_claude import FakeClaude

TIMEOUT = 0.5


@pytest.fixture
def fake():
    server = FakeClaude().start()
    yield server
    server.stop()


def make_enricher(fake, breaker=None):
    client = anthropic.Anthropic(api_key="test-key", base_url=fake.url, timeout=TIMEOUT, max_retries=1)
    return Enricher(client, breaker or CircuitBreaker(failure_threshold=3))


def inp(amount="-1200.00", level="HIGH", reasons=("Amount is 6.0x this account's average incoming transaction",)):
    return EnrichmentInput(
        plaid_transaction_id="t1", merchant_name="Acme Payroll", category="INCOME",
        amount=Decimal(amount), transaction_date=date(2026, 11, 1),
        risk_level=level, risk_score=Decimal("40"), reasons=list(reasons),
    )


def test_ok_reply_gives_summary_and_income_for_inflow(fake):
    result = make_enricher(fake).enrich(inp())
    assert result.outcome is Outcome.OK
    assert result.summary == "Fake summary for a HIGH risk transaction."
    assert result.income_classification == "other"


def test_outflow_gets_no_income_classification(fake):
    result = make_enricher(fake).enrich(inp(amount="25.00", level="LOW", reasons=()))
    assert result.outcome is Outcome.OK
    assert result.income_classification is None


def test_malformed_reply_is_unusable_and_does_not_trip_the_breaker(fake):
    fake.set_mode("malformed")
    enricher = make_enricher(fake)
    for _ in range(5):
        assert enricher.enrich(inp()).outcome is Outcome.UNUSABLE
    assert enricher.breaker.state != OPEN  # Claude is up; the answers are just bad


def test_bad_request_is_unusable_not_an_outage(fake):
    fake.set_mode("bad_request")
    enricher = make_enricher(fake)
    assert enricher.enrich(inp()).outcome is Outcome.UNUSABLE
    assert fake.requests == 1  # 400s aren't retried


@pytest.mark.parametrize("mode", ["spend_limit", "billing"])
def test_running_out_of_money_is_an_outage_not_a_bad_row(fake, mode):
    """Claude answers 400 when a spend limit is reached, like for a bad
    prompt. Counted against the row, 3 of them lost its summary for good."""
    fake.set_mode(mode)
    enricher = make_enricher(fake)
    for _ in range(3):
        assert enricher.enrich(inp()).outcome is Outcome.UNAVAILABLE
    assert enricher.breaker.state == OPEN


def test_the_log_says_why_claude_refused(fake, caplog):
    fake.set_mode("bad_request")
    make_enricher(fake).enrich(inp())
    assert "BadRequestError (400): fake invalid_request_error" in caplog.text


@pytest.mark.parametrize("mode", ["rate_limited", "overloaded", "server_error"])
def test_rate_limits_and_server_errors_are_unavailable_after_one_retry(fake, mode):
    fake.set_mode(mode)
    result = make_enricher(fake).enrich(inp())
    assert result.outcome is Outcome.UNAVAILABLE
    assert fake.requests == 2  # the first try plus the SDK's single retry


def test_hanging_claude_is_cut_off_by_the_timeout(fake):
    fake.set_mode("hang")
    started = time.monotonic()
    result = make_enricher(fake).enrich(inp())
    elapsed = time.monotonic() - started
    assert result.outcome is Outcome.UNAVAILABLE
    # Two attempts of 0.5s plus the SDK's backoff, not the 120s Claude takes.
    assert elapsed < 4, elapsed


def test_slow_but_within_the_timeout_still_succeeds(fake):
    fake.set_mode("slow:0.2")
    assert make_enricher(fake).enrich(inp()).outcome is Outcome.OK


def test_refused_connection_is_unavailable(fake):
    fake.set_mode("refuse")
    assert make_enricher(fake).enrich(inp()).outcome is Outcome.UNAVAILABLE


def test_open_breaker_stops_calls_entirely(fake):
    fake.set_mode("overloaded")
    enricher = make_enricher(fake)
    for _ in range(3):
        enricher.enrich(inp())
    assert enricher.breaker.state == OPEN
    calls = fake.requests

    started = time.monotonic()
    for _ in range(50):
        assert enricher.enrich(inp()).outcome is Outcome.UNAVAILABLE
    assert fake.requests == calls                  # not one more request
    assert time.monotonic() - started < 0.5        # and no waiting


def test_breaker_recovers_through_a_trial_call(fake):
    now = [0.0]
    enricher = make_enricher(fake, CircuitBreaker(failure_threshold=3, cooldown_seconds=30, clock=lambda: now[0]))
    fake.set_mode("overloaded")
    for _ in range(3):
        enricher.enrich(inp())
    assert enricher.breaker.state == OPEN

    fake.set_mode("ok")                             # Claude comes back
    assert enricher.enrich(inp()).outcome is Outcome.UNAVAILABLE  # still cooling down
    now[0] += 30
    assert enricher.enrich(inp()).outcome is Outcome.OK            # the trial
    assert enricher.breaker.state == "closed"


@pytest.mark.parametrize("text, summary, income", [
    ('{"summary": "S", "income_classification": "salary"}', "S", "salary"),
    ('```json\n{"summary": "S", "income_classification": null}\n```', "S", None),
    ('{"summary": "S", "income_classification": "lottery"}', "S", None),  # invented category
])
def test_parse_reply(text, summary, income):
    assert parse_reply(text) == (summary, income)


@pytest.mark.parametrize("text", ["not json", "[1, 2]", '{"summary": ""}', '{"income_classification": "salary"}'])
def test_parse_reply_rejects_unusable_answers(text):
    with pytest.raises(ValueError):
        parse_reply(text)
