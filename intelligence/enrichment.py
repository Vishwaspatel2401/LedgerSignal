"""Claude enrichment: a one-sentence risk summary, and for money coming in, an
income classification. Layered on top of the rule-based score, never
instead of it.

Enrichment is not on the scoring path. The consumer saves the rule score
without calling Claude; enrichment_worker.py fills in summaries afterwards.
So Claude being slow or down never delays or loses a score: summaries just
wait (decision 49).

This module makes one call and says what happened:
    OK           summary (and income classification) to save.
    UNUSABLE     Claude answered, but the answer can't be used (not JSON, a
                 400 for this prompt). Retrying this row a few times may help;
                 the worker counts these and gives up at 3.
    UNAVAILABLE  Claude didn't answer usefully: timeout, connection error,
                 429, 5xx/529, a bad key, or the circuit breaker is open. Not
                 this row's fault, so it costs the row nothing: it waits.

Calls are bounded: CLAUDE_TIMEOUT_SECONDS per attempt and one SDK retry.
The SDK's defaults are a 10-minute timeout and 2 retries.
"""
import json
import logging
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from enum import Enum

import anthropic

from . import config
from .circuit_breaker import CircuitBreaker

logger = logging.getLogger(__name__)

MODEL = "claude-haiku-4-5-20251001"

INCOME_CATEGORIES = ["salary", "gig_income", "transfer", "refund", "other"]

# HTTP statuses that mean "Claude (or our access to it) is down", not "this
# request was bad": the breaker counts these.
_UNAVAILABLE_STATUSES = {401, 403, 404, 408, 409, 429}


class Outcome(Enum):
    OK = "ok"
    UNUSABLE = "unusable"
    UNAVAILABLE = "unavailable"


@dataclass(frozen=True)
class EnrichmentInput:
    """Everything the prompt needs, as plain values, so no database session
    is open while waiting for Claude."""

    plaid_transaction_id: str
    merchant_name: str | None
    category: str | None
    amount: Decimal
    transaction_date: date
    risk_level: str
    risk_score: Decimal
    reasons: list[str]


@dataclass
class EnrichmentResult:
    outcome: Outcome
    summary: str | None = None
    income_classification: str | None = None
    error: str | None = None


# One breaker per process, shared by the enrichment worker and the NL query
# endpoint: if one of them finds Claude down, the other stops waiting too.
claude_breaker = CircuitBreaker()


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


def _strip_code_fence(text: str) -> str:
    """Claude often wraps JSON replies in a ```json fence even when asked not
    to. Stripping it is more reliable than fighting it in the prompt."""
    if not text.startswith("```"):
        return text
    lines = text.splitlines()[1:]  # drop the opening ``` or ```json line
    if lines and lines[-1].strip() == "```":
        lines = lines[:-1]
    return "\n".join(lines).strip()


# What each income class means. Without this, Claude went by the category
# label alone: an interest payment in TRANSFER_IN came back as "transfer"
# once the summary rules were added (decision 66).
_INCOME_GUIDE = """For income_classification, go by what the money is, not only the category:
salary is pay from an employer, gig_income is pay from a gig or delivery platform,
transfer is the account holder's own money moved from another account or app,
refund is money back for a purchase, and other is anything else.

"""


def build_prompt(inp: EnrichmentInput) -> str:
    # Plaid's convention: a negative amount is money coming IN. Only inflows
    # get an income classification; deciding that here keeps the rule
    # explicit and testable instead of buried in a prompt.
    is_inflow = inp.amount < 0
    schema_note = (
        f'"income_classification": one of {INCOME_CATEGORIES} (this is money coming IN, classify it)'
        if is_inflow
        else '"income_classification": null (this is money going OUT, not applicable)'
    )
    return f"""A transaction was flagged by a rule-based risk engine. Write a one-sentence,
plain-English summary of why, using the reasons given — don't invent new reasons.
In the summary, use only the facts and numbers given here: don't work out new
ones (such as an average amount), and don't add details they don't state (such
as where this transaction came in the day's order, or the merchant when the
reason names a category). Write it for the account holder: money as $1,234.56,
categories in plain lowercase words (GENERAL_MERCHANDISE is "general
merchandise"), and the day by its date, never "today": it will be read later.

Transaction:
- merchant: {inp.merchant_name or "unknown"}
- category: {inp.category or "unknown"}
- amount: {abs(inp.amount):.2f} ({"inflow" if is_inflow else "outflow"})
- date: {inp.transaction_date}

Risk engine output:
- level: {inp.risk_level}
- score: {inp.risk_score}
- reasons: {inp.reasons or ["none — this transaction did not trigger any rule"]}

{_INCOME_GUIDE if is_inflow else ""}Reply with ONLY a JSON object, no other text:
{{"summary": "one plain-English sentence", {schema_note}}}"""


def parse_reply(text: str) -> tuple[str, str | None]:
    """(summary, income_classification) from Claude's reply. Raises
    ValueError if there's no usable summary."""
    parsed = json.loads(_strip_code_fence(text.strip()))
    if not isinstance(parsed, dict):
        raise ValueError("reply is not a JSON object")
    summary = parsed.get("summary")
    if not isinstance(summary, str) or not summary.strip():
        raise ValueError("reply has no summary")
    income = parsed.get("income_classification")
    if income not in INCOME_CATEGORIES:
        income = None  # guards against a malformed or invented value
    return summary.strip(), income


class Enricher:
    def __init__(self, client: anthropic.Anthropic, breaker: CircuitBreaker = claude_breaker):
        self.client = client
        self.breaker = breaker

    def enrich(self, inp: EnrichmentInput) -> EnrichmentResult:
        """One enrichment attempt. Never raises."""
        if not self.breaker.allow():
            return EnrichmentResult(Outcome.UNAVAILABLE, error="circuit open")

        try:
            response = self.client.messages.create(
                model=MODEL,
                max_tokens=300,
                messages=[{"role": "user", "content": build_prompt(inp)}],
            )
        except anthropic.APIConnectionError as exc:  # includes timeouts
            return self._unavailable(inp, exc)
        except anthropic.APIStatusError as exc:
            if exc.status_code in _UNAVAILABLE_STATUSES or exc.status_code >= 500:
                return self._unavailable(inp, exc)
            # Any other 4xx: this request was the problem, not Claude.
            self.breaker.record_success()
            return self._unusable(inp, exc)
        except Exception as exc:  # anything unexpected: don't trust it, back off
            return self._unavailable(inp, exc)

        # Claude answered, so it's up, whatever the answer looks like.
        self.breaker.record_success()
        try:
            text = "".join(b.text for b in response.content if b.type == "text")
            summary, income = parse_reply(text)
        except (ValueError, AttributeError) as exc:
            return self._unusable(inp, exc)
        return EnrichmentResult(Outcome.OK, summary=summary, income_classification=income)

    def _unavailable(self, inp: EnrichmentInput, exc: Exception) -> EnrichmentResult:
        self.breaker.record_failure()
        logger.warning(
            "Claude unavailable for %s (breaker %s): %s",
            inp.plaid_transaction_id, self.breaker.state, _describe(exc),
        )
        return EnrichmentResult(Outcome.UNAVAILABLE, error=_describe(exc))

    def _unusable(self, inp: EnrichmentInput, exc: Exception) -> EnrichmentResult:
        logger.warning("unusable Claude answer for %s: %s", inp.plaid_transaction_id, _describe(exc))
        return EnrichmentResult(Outcome.UNUSABLE, error=_describe(exc))


def _describe(exc: Exception) -> str:
    status = getattr(exc, "status_code", None)
    return f"{type(exc).__name__}" + (f" ({status})" if status else "")
