"""What an MCP client is told when it asks for something that isn't allowed,
through a real MCP client and server in memory."""
import asyncio

import pytest
from mcp import Client

from intelligence.mcp_server import mcp


def call(tool, args):
    async def run():
        async with Client(mcp) as client:
            return await client.call_tool(tool, args)

    return asyncio.run(run())


@pytest.mark.parametrize("tool, args, says", [
    ("get_flagged_transactions", {"risk_level": "high"}, "risk_level must be one of LOW, MEDIUM, HIGH"),
    ("get_flagged_transactions", {"limit": 1000}, "limit must be from 1 to 50"),
    ("query_spending_by_category", {"category": "TRAVEL", "start_date": "last week"}, "Invalid isoformat string"),
])
def test_the_client_is_told_what_is_wrong(tool, args, says):
    result = call(tool, args)
    assert result.is_error
    assert says in result.content[0].text
