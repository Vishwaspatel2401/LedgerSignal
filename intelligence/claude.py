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
_UNAVAILABLE_STATUSES = {401, 402, 403, 404, 408, 409, 429}

# Running out of money is an outage too, but Claude reports it as a 400, the
# status for a bad request, so only the message tells them apart. The first is
# documented, for a spend limit set in the Console (API docs, "Rate limits");
# the second, for a prepaid balance, isn't. If the wording changes, describe()
# still puts the message in the log.
_OUT_OF_MONEY = ("You have reached your specified", "Your credit balance is too low")

claude_breaker = CircuitBreaker()


class Unavailable(Exception):
    """Claude couldn't be asked, or didn't answer: an outage, a timeout, a
    bad key, a spend limit, or the circuit breaker is open."""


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
        if isinstance(exc, anthropic.APIStatusError) and not _is_outage(exc):
            breaker.record_success()  # it answered, so it's up
            raise
        # An outage, or something unexpected: don't trust it, back off.
        breaker.record_failure()
        logger.warning("Claude unavailable (breaker %s): %s", breaker.state, describe(exc))
        raise Unavailable(describe(exc)) from exc
    breaker.record_success()
    return response


def _is_outage(exc: anthropic.APIStatusError) -> bool:
    return (
        exc.status_code in _UNAVAILABLE_STATUSES
        or exc.status_code >= 500
        or _api_message(exc).startswith(_OUT_OF_MONEY)
    )


def _api_message(exc: anthropic.APIStatusError) -> str:
    """What Claude said was wrong, or "" if the reply wasn't its usual JSON."""
    error = exc.body.get("error") if isinstance(exc.body, dict) else None
    message = error.get("message") if isinstance(error, dict) else None
    return message if isinstance(message, str) else ""


def describe(exc: Exception) -> str:
    """One line for the log."""
    if not isinstance(exc, anthropic.APIStatusError):
        return type(exc).__name__
    message = _api_message(exc)
    return f"{type(exc).__name__} ({exc.status_code})" + (f": {message}" if message else "")
