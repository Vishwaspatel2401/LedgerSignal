"""An MCP server offering queries.py to any MCP client (Claude Code, Claude
Desktop, Cursor), so it can answer questions about risk and spending.

It's its own process, not part of main.py: an MCP client starts it and talks
to it over stdio. To try it by hand:

    intelligence/venv/bin/python -m intelligence.mcp_server

.mcp.json in the repository root registers it with Claude Code.
"""
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import date

from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from sqlalchemy.orm import Session

from . import queries
from .db import SessionLocal

mcp = MCPServer("ledgersignal")


@contextmanager
def _session() -> Iterator[Session]:
    """A session for one tool call. A ValueError means the client asked for
    something that isn't allowed; the library only passes its message on if
    it's a ToolError, and hides any other."""
    with SessionLocal() as session:
        try:
            yield session
        except ValueError as exc:
            raise ToolError(str(exc)) from exc


@mcp.tool()
def get_transaction_risk_summary(plaid_transaction_id: str) -> dict:
    """Get the risk assessment for one transaction: its risk level, score,
    the rule engine's reasons, and (if enrichment is configured) Claude's
    plain-English summary and income classification.

    Args:
        plaid_transaction_id: the transaction's Plaid transaction ID.
    """
    with _session() as session:
        result = queries.get_transaction_risk_summary(session, plaid_transaction_id)
        return result or {"error": f"no risk signal found for {plaid_transaction_id}"}


@mcp.tool()
def query_spending_by_category(
    category: str, start_date: str | None = None, end_date: str | None = None
) -> dict:
    """Get total amount spent and transaction count in one spending
    category, optionally restricted to a date range.

    Args:
        category: the normalized category name (e.g. "FOOD_AND_DRINK").
        start_date: optional start date, as YYYY-MM-DD.
        end_date: optional end date, as YYYY-MM-DD.
    """
    with _session() as session:
        parsed_start = date.fromisoformat(start_date) if start_date else None
        parsed_end = date.fromisoformat(end_date) if end_date else None
        return queries.query_spending_by_category(session, category, parsed_start, parsed_end)


@mcp.tool()
def get_flagged_transactions(risk_level: str = "HIGH", limit: int = 20) -> list[dict]:
    """List the most recent transactions at a given risk level, newest first.

    Args:
        risk_level: exactly "LOW", "MEDIUM", or "HIGH".
        limit: maximum number of transactions to return, from 1 to 50.
    """
    with _session() as session:
        return queries.get_flagged_transactions(session, risk_level, limit)


if __name__ == "__main__":
    mcp.run()
