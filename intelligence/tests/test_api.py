"""What the HTTP API refuses: other sites' pages, limits out of range, and too
many questions. And what it does when the Kafka consumer dies.

TestClient without a `with` block doesn't run the app's startup, so no Kafka
or Claude is needed."""
import asyncio
import signal

import pytest
from fastapi.testclient import TestClient

from intelligence import config, main
from intelligence.ask_limit import AskLimit

DASHBOARD = config.DASHBOARD_ORIGIN
EVIL = "https://evil.test"


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setattr(main.queries, "list_recent_transactions", lambda session, limit, risk: [])
    return TestClient(main.app)


def test_only_the_dashboard_origin_may_read_replies(client):
    allowed = client.get("/transactions", headers={"Origin": DASHBOARD})
    assert allowed.headers["access-control-allow-origin"] == DASHBOARD
    refused = client.get("/transactions", headers={"Origin": EVIL})
    assert "access-control-allow-origin" not in refused.headers


def test_another_site_cannot_ask_claude_questions(client, monkeypatch):
    """Not reading the reply isn't enough here: running the question is what
    costs money. JSON needs a preflight, which fails; a body sent without a
    JSON content type skips the preflight, so it must be refused outright."""
    monkeypatch.setattr(main, "answer_question", lambda *_: pytest.fail("the question ran"))
    preflight = client.options("/query", headers={
        "Origin": EVIL, "Access-Control-Request-Method": "POST", "Access-Control-Request-Headers": "content-type",
    })
    assert preflight.status_code == 400
    for headers in ({"Origin": EVIL}, {"Origin": EVIL, "Content-Type": "text/plain"}):
        assert client.post("/query", content=b'{"question": "hi"}', headers=headers).status_code == 422


@pytest.mark.parametrize("limit, status", [(-1, 422), (0, 422), (1, 200), (200, 200), (201, 422), (100000, 422)])
def test_transactions_limit_is_bounded(client, limit, status):
    assert client.get("/transactions", params={"limit": limit}).status_code == status


def test_questions_run_out_then_come_back(client, monkeypatch):
    now = [0.0]
    asked = []
    monkeypatch.setattr(main, "ask_limit", AskLimit(burst=2, seconds_per_question=60, clock=lambda: now[0]))
    monkeypatch.setattr(main, "answer_question", lambda _, question: asked.append(question) or "answer")

    def ask():
        return client.post("/query", json={"question": "hi"}).status_code

    assert [ask(), ask(), ask()] == [200, 200, 429]
    now[0] = 59.0
    assert ask() == 429
    now[0] = 61.0
    assert [ask(), ask()] == [200, 429]
    now[0] = 10_000.0  # a quiet night doesn't save up more than the burst
    assert [ask(), ask(), ask()] == [200, 200, 429]
    assert len(asked) == 5  # a refused question never reaches Claude


def test_a_long_question_is_refused(client, monkeypatch):
    monkeypatch.setattr(main, "answer_question", lambda *_: "answer")
    assert client.post("/query", json={"question": "x" * 500}).status_code == 200
    assert client.post("/query", json={"question": "x" * 501}).status_code == 422


@pytest.mark.parametrize("exit_when_stopped", [True, False])
def test_a_dead_consumer_stops_the_service_only_when_asked_to(monkeypatch, exit_when_stopped):
    sent = []
    monkeypatch.setattr(main.signal, "raise_signal", sent.append)
    monkeypatch.setattr(config, "EXIT_WHEN_CONSUMER_STOPS", exit_when_stopped)
    monkeypatch.setattr(main, "consumer_error", None)

    async def consumer_dies():
        async def fail():
            raise RuntimeError("DLQ unreachable")
        task = asyncio.create_task(fail())
        task.add_done_callback(main._on_consumer_done)
        await asyncio.wait([task])
        await asyncio.sleep(0)

    asyncio.run(consumer_dies())
    assert sent == ([signal.SIGTERM] if exit_when_stopped else [])
    assert isinstance(main.consumer_error, RuntimeError)
