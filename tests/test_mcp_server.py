"""Contract tests for the read-only eBull MCP server."""

from app.mcp_server import MCP_TOOL_NAMES


def test_lists_only_v1_read_tools() -> None:
    """The conversational surface is restricted to the ticket's v1 readers."""
    assert MCP_TOOL_NAMES == frozenset(
        {
            "get_portfolio_summary",
            "get_top_ranked",
            "get_thesis",
            "get_score_history",
            "get_instrument_detail",
            "get_weekly_report",
            "get_job_status",
            "get_budget_status",
        }
    )
