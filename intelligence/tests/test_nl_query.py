"""The Ask page's loop: what it answers when Claude fails, and that it never
leaves the shared circuit breaker waiting."""
from types import SimpleNamespace

import pytest

from intelligence import claude, config, nl_query
from intelligence.circuit_breaker import CLOSED, HALF_OPEN, OPEN, CircuitBreaker
from intelligence.fake_claude import FakeClaude


@pytest.fixture
def now():
    return [0.0]  # a clock the test moves by hand


@pytest.fixture
def breaker(monkeypatch, now):
    b = CircuitBreaker(failure_threshold=1, cooldown_seconds=30, clock=lambda: now[0])
    monkeypatch.setattr(claude, "claude_breaker", b)
    return b


@pytest.fixture
def fake(monkeypatch):
    server = FakeClaude().start()
    monkeypatch.setattr(config, "ANTHROPIC_API_KEY", "test-key")
    monkeypatch.setenv("ANTHROPIC_BASE_URL", server.url)
    yield server
    server.stop()


def test_a_refused_trial_call_does_not_switch_claude_off_for_good(fake, breaker, now):
    """The bug: after an outage the breaker lets one trial call through. When
    that was a question Claude refused with a 400, nothing told the breaker,
    so it waited for the result until the service restarted."""
    breaker.record_failure()
    assert breaker.state == OPEN
    now[0] += 31  # the cooldown is over: the next call is the trial

    fake.set_mode("bad_request")
    assert nl_query.answer_question(None, "hi") == nl_query.CLAUDE_REFUSED
    assert breaker.state == CLOSED  # a 400 still means Claude is up

    fake.set_mode("ok")
    assert "Fake summary" in nl_query.answer_question(None, "hi")


def test_an_outage_during_the_trial_opens_the_breaker_again(fake, breaker, now):
    breaker.record_failure()
    now[0] += 31
    fake.set_mode("server_error")
    assert nl_query.answer_question(None, "hi") == nl_query.CLAUDE_UNAVAILABLE
    assert breaker.state == OPEN


def test_an_unexpected_error_still_reports_to_the_breaker(breaker, now):
    """Whatever goes wrong inside the SDK, the trial must not stay in flight."""
    def explode(**_):
        raise RuntimeError("not an anthropic error")

    client = SimpleNamespace(messages=SimpleNamespace(create=explode))
    breaker.record_failure()
    now[0] += 31
    with pytest.raises(claude.Unavailable):
        claude.send(client, breaker, max_tokens=1, messages=[])
    assert breaker.state != HALF_OPEN


def test_open_breaker_answers_without_calling_claude(fake, breaker):
    breaker.record_failure()
    assert nl_query.answer_question(None, "hi") == nl_query.CLAUDE_UNAVAILABLE
    assert fake.requests == 0


def test_tool_call_runs_and_its_result_goes_back_to_claude(monkeypatch, breaker):
    sent = []
    replies = iter([
        SimpleNamespace(stop_reason="tool_use", content=[
            SimpleNamespace(type="tool_use", id="1", name="query_spending_by_category", input={"category": "TRAVEL"}),
            SimpleNamespace(type="tool_use", id="2", name="drop_tables", input={}),
        ]),
        SimpleNamespace(stop_reason="end_turn", content=[SimpleNamespace(type="text", text="You spent $12.")]),
    ])

    def create(**request):
        sent.append(list(request["messages"]))
        return next(replies)

    monkeypatch.setattr(claude, "make_client", lambda: SimpleNamespace(messages=SimpleNamespace(create=create)))
    monkeypatch.setattr(nl_query.queries, "query_spending_by_category",
                        lambda session, category, start, end: {"category": category, "total_amount": 12.0})

    assert nl_query.answer_question(None, "travel?") == "You spent $12."
    known, unknown = sent[1][-1]["content"]
    assert "12.0" in known["content"]
    assert unknown["content"] == "{'error': 'drop_tables failed'}"  # a made-up tool runs nothing
