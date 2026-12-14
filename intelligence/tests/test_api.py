"""What the HTTP API refuses: other sites' pages, and limits out of range.

TestClient without a `with` block doesn't run the app's startup, so no Kafka
or Claude is needed."""
import pytest
from fastapi.testclient import TestClient

from intelligence import config, main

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
