"""The one way this service calls Claude.

Both callers, the enrichment worker and the Ask page, go through send(), so
they agree on the model, the timeouts and what counts as an outage, and they
share one circuit breaker: if one of them finds Claude down, the other stops
waiting too.
"""
import logging

import anthropic

from . import config
from .circuit_breaker import CircuitBreaker

logger = logging.getLogger(__name__)

MODEL = "claude-haiku-4-5-20251001"

# HTTP statuses that mean "Claude (or our access to it) is down", not "this
# request was bad".
_UNAVAILABLE_STATUSES = {401, 403, 404, 408, 409, 429}

claude_breaker = CircuitBreaker()


class Unavailable(Exception):
    """Claude couldn't be asked, or didn't answer: an outage, a timeout, a
    bad key, or the circuit breaker is open."""


def make_client() -> anthropic.Anthropic | None:
    """A Claude client with bounded timeouts, or None if no key is set.
    ANTHROPIC_BASE_URL, if set, points it somewhere else (the fake Claude
    server used in drills)."""
    if not config.ANTHROPIC_API_KEY:
        return None
    return anthropic.Anthropic(
        api_key=config.ANTHROPIC_API_KEY,
        timeout=config.CLAUDE_TIMEOUT_SECONDS,
        max_retries=1,
    )


def send(client: anthropic.Anthropic, breaker: CircuitBreaker, **request) -> anthropic.types.Message:
    """Ask Claude once, if the breaker allows it.

    Every allowed call must end by telling the breaker how it went. After an
    outage the breaker lets a single trial call through and waits for its
    result; a trial that never reports back leaves Claude switched off until
    the service restarts.

    Raises Unavailable for an outage, and anthropic.APIStatusError when
    Claude is up but refused this request (a 400, for example).
    """
    if not breaker.allow():
        raise Unavailable("circuit open")
    try:
        response = client.messages.create(model=MODEL, **request)
    except Exception as exc:
        if isinstance(exc, anthropic.APIStatusError) and not _is_outage(exc.status_code):
            breaker.record_success()  # it answered, so it's up
            raise
        # An outage, or something unexpected: don't trust it, back off.
        breaker.record_failure()
        logger.warning("Claude unavailable (breaker %s): %s", breaker.state, describe(exc))
        raise Unavailable(describe(exc)) from exc
    breaker.record_success()
    return response


def _is_outage(status: int) -> bool:
    return status in _UNAVAILABLE_STATUSES or status >= 500


def describe(exc: Exception) -> str:
    status = getattr(exc, "status_code", None)
    return type(exc).__name__ + (f" ({status})" if status else "")
