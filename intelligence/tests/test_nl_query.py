"""The Ask page's loop: what it answers when Claude fails, and that it never
leaves the shared circuit breaker waiting."""
from types import SimpleNamespace

import pytest
from sqlalchemy import text
from sqlalchemy.orm import Session

from intelligence import claude, config, nl_query
from intelligence.circuit_breaker import CLOSED, HALF_OPEN, OPEN, CircuitBreaker
from intelligence.fake_claude import FakeClaude
from intelligence.tests.test_removed_transactions import add_txn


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


class ScriptedClient:
    """A Claude that asks for these tools all at once, then answers. Records
    what came back from them."""

    def __init__(self, *calls, answer="done"):
        self.messages = self
        self.results = None
        tools = [SimpleNamespace(type="tool_use", id=str(i), name=name, input=args) for i, (name, args) in enumerate(calls)]
        self._replies = iter([
            SimpleNamespace(stop_reason="tool_use", content=tools),
            SimpleNamespace(stop_reason="end_turn", content=[SimpleNamespace(type="text", text=answer)]),
        ])

    def create(self, **request):
        if len(request["messages"]) > 1:
            self.results = [r["content"] for r in request["messages"][-1]["content"]]
        return next(self._replies)


def ask(monkeypatch, client, session_factory):
    monkeypatch.setattr(claude, "make_client", lambda: client)
    return nl_query.answer_question(session_factory, "?")


@pytest.fixture
def sessions(db_session):
    """Opens a new session each time, like SessionLocal, inside the test's
    own transaction."""
    connection = db_session.connection()
    return lambda: Session(bind=connection, join_transaction_mode="create_savepoint")


def test_tool_call_runs_and_its_result_goes_back_to_claude(monkeypatch, breaker, db_session, sessions):
    add_txn(db_session, "t1", "12.00", category="TRAVEL")
    client = ScriptedClient(
        ("query_spending_by_category", {"category": "TRAVEL"}), ("drop_tables", {}), answer="You spent $12.")

    assert ask(monkeypatch, client, sessions) == "You spent $12."
    known, unknown = client.results
    assert "'total_amount': 12.0" in known
    assert unknown == "{'error': 'unknown tool: drop_tables'}"  # a made-up tool runs nothing


def test_a_failed_lookup_does_not_break_the_next_one(monkeypatch, breaker, db_session, sessions):
    """The bug: the tools shared one session, and after an error Postgres
    refuses everything else on it."""
    add_txn(db_session, "t1", "12.00", category="TRAVEL")
    monkeypatch.setattr(nl_query.queries, "get_transaction_risk_summary",
                        lambda session, _: session.execute(text("SELECT 1/0")))
    client = ScriptedClient(
        ("get_transaction_risk_summary", {"plaid_transaction_id": "t1"}),
        ("query_spending_by_category", {"category": "TRAVEL"}))

    ask(monkeypatch, client, sessions)
    failed, after = client.results
    assert failed == "{'error': 'get_transaction_risk_summary failed'}"  # no SQL or details for Claude
    assert "'total_amount': 12.0" in after


@pytest.mark.parametrize("args, says", [
    ({"limit": 1_000_000}, "limit must be from 1 to 50"),
    ({"limit": -1}, "limit must be from 1 to 50"),
    ({"risk_level": "high"}, "risk_level must be one of LOW, MEDIUM, HIGH"),
])
def test_claude_is_told_what_is_wrong_with_a_flagged_request(monkeypatch, breaker, sessions, args, says):
    client = ScriptedClient(("get_flagged_transactions", args))
    ask(monkeypatch, client, sessions)
    assert says in client.results[0]
