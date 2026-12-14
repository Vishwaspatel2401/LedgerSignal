"""The Ask page: a question in plain English, answered by Claude from the
database.

Claude never writes SQL, which could read or change anything. It picks from
the same three read-only functions in queries.py that the MCP server offers,
and can do nothing else.

The flow is the usual tool-use loop: send the question and the tools; if
Claude asks for one, run it and send the result back; repeat until it answers.
"""
import logging
from collections.abc import Callable
from contextlib import AbstractContextManager
from datetime import date

import anthropic
from sqlalchemy.orm import Session

from . import claude, queries

logger = logging.getLogger(__name__)

CLAUDE_UNAVAILABLE = "Claude is unavailable right now, so I can't answer questions. Please try again in a minute."
CLAUDE_REFUSED = "Claude couldn't process that question. Please try asking it another way."

MAX_TOOL_ROUNDS = 5  # a safety cap — never loop forever if Claude keeps asking for tools

SYSTEM_PROMPT = """You answer questions about LedgerSignal's transaction and risk data.
You can only know what the tools tell you — never guess a transaction ID, category name,
or dollar amount. If a tool returns no data, say so plainly instead of inventing an answer.
Keep answers short and in plain English, not JSON. Plain text only — no markdown
formatting (no **bold**, no bullet lists, no headers); this renders in a plain chat bubble
that doesn't parse markdown."""

TOOLS = [
    {
        "name": "get_transaction_risk_summary",
        "description": "Get the risk assessment for one transaction: level, score, "
        "rule-engine reasons, and (if available) Claude's summary and income classification.",
        "input_schema": {
            "type": "object",
            "properties": {
                "plaid_transaction_id": {"type": "string"},
            },
            "required": ["plaid_transaction_id"],
        },
    },
    {
        "name": "query_spending_by_category",
        "description": "Get total amount spent and transaction count in one spending "
        "category, optionally restricted to a date range.",
        "input_schema": {
            "type": "object",
            "properties": {
                "category": {"type": "string", "description": "e.g. FOOD_AND_DRINK, TRAVEL, LOAN_PAYMENTS"},
                "start_date": {"type": "string", "description": "YYYY-MM-DD, optional"},
                "end_date": {"type": "string", "description": "YYYY-MM-DD, optional"},
            },
            "required": ["category"],
        },
    },
    {
        "name": "get_flagged_transactions",
        "description": "List the most recent transactions at a given risk level, newest first.",
        "input_schema": {
            "type": "object",
            "properties": {
                "risk_level": {"type": "string", "enum": list(queries.RISK_LEVELS)},
                "limit": {"type": "integer", "minimum": 1, "maximum": queries.MAX_FLAGGED},
            },
            "required": [],
        },
    },
]


def _run_tool(session: Session, name: str, tool_input: dict) -> dict | list | None:
    """Dispatches one tool call to the matching queries.py function. This is
    the one place a tool name (a string Claude produced) turns into an
    actual function call — kept narrow and explicit rather than something
    generic like getattr(queries, name), so an unexpected tool name fails
    loudly instead of silently calling something unintended."""
    if name == "get_transaction_risk_summary":
        return queries.get_transaction_risk_summary(session, tool_input["plaid_transaction_id"])

    if name == "query_spending_by_category":
        start = date.fromisoformat(tool_input["start_date"]) if tool_input.get("start_date") else None
        end = date.fromisoformat(tool_input["end_date"]) if tool_input.get("end_date") else None
        return queries.query_spending_by_category(session, tool_input["category"], start, end)

    if name == "get_flagged_transactions":
        return queries.get_flagged_transactions(
            session,
            tool_input.get("risk_level", "HIGH"),
            tool_input.get("limit", 20),
        )

    raise ValueError(f"unknown tool: {name}")


def answer_question(session_factory: Callable[[], AbstractContextManager[Session]], question: str) -> str:
    """Runs the ask-Claude / maybe-call-a-tool / ask-again loop until Claude
    replies with plain text instead of another tool request, or the round
    cap is hit. Returns a plain-English answer either way.

    Each tool call gets its own session. After an error Postgres refuses
    everything else on that session, so one failed lookup would fail the ones
    after it too. It also means no connection is held while Claude thinks."""
    client = claude.make_client()
    if client is None:
        return "The NL query interface needs ANTHROPIC_API_KEY set in intelligence/.env."

    messages = [{"role": "user", "content": question}]

    for _ in range(MAX_TOOL_ROUNDS):
        try:
            response = claude.send(
                client, claude.claude_breaker,
                max_tokens=1024,
                system=SYSTEM_PROMPT,
                tools=TOOLS,
                messages=messages,
            )
        except claude.Unavailable:
            return CLAUDE_UNAVAILABLE
        except anthropic.APIStatusError as exc:
            logger.error("Claude refused a question: %s", exc)
            return CLAUDE_REFUSED

        # Claude's reply becomes the next "assistant" turn in the conversation,
        # whether it's a final answer or a tool request — the API needs the
        # full back-and-forth history to stay coherent across rounds.
        messages.append({"role": "assistant", "content": response.content})

        if response.stop_reason != "tool_use":
            # response.content is a list of blocks; a plain-text reply is one
            # text block. Join defensively in case there's more than one.
            return "".join(block.text for block in response.content if block.type == "text")

        # One turn can request multiple tool calls at once — run all of them
        # and report every result back before asking again.
        tool_results = []
        for block in response.content:
            if block.type != "tool_use":
                continue
            try:
                with session_factory() as session:
                    result = _run_tool(session, block.name, block.input)
            except ValueError as exc:
                # Something wrong with what Claude asked for. Tell it what, so
                # it can ask again.
                logger.warning("tool call refused: %s(%s): %s", block.name, block.input, exc)
                result = {"error": str(exc)}
            except Exception:
                logger.exception("tool call failed: %s(%s)", block.name, block.input)
                result = {"error": f"{block.name} failed"}

            tool_results.append(
                {
                    "type": "tool_result",
                    "tool_use_id": block.id,
                    "content": str(result),
                }
            )

        messages.append({"role": "user", "content": tool_results})

    return "I wasn't able to settle on an answer within the allowed number of tool calls."
