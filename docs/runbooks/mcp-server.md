# eBull MCP server

The eBull MCP server is a read-only stdio process. It reads the same database
as the API but does not expose trades, orders, budget changes, or the kill
switch.

## Start and configure

Start it from the eBull checkout with the same environment used by the API:

```sh
uv run python -m app.mcp_server
```

For Claude Desktop or Claude Code, configure a stdio MCP server whose command
is `uv`, arguments are `run`, `python`, `-m`, and `app.mcp_server`, and whose
working directory is the eBull checkout. Supply the normal database environment
variables to that process.

The available tools are `get_portfolio_summary`, `get_top_ranked`,
`get_thesis`, `get_score_history`, `get_instrument_detail`,
`get_weekly_report`, `get_job_status`, and `get_budget_status`.

`get_instrument_detail` reports unavailable social-sentiment and forward-
earnings data explicitly. eBull does not currently ingest either source, so the
server must not present missing data as a negative signal or an empty calendar.
