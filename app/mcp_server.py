"""Read-only MCP server for the eBull data layer."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import date, datetime
from decimal import Decimal
from typing import Any

import psycopg
import psycopg.rows
from psycopg import IsolationLevel
from mcp.server.mcpserver import MCPServer

from app.config import settings

MCP_TOOL_NAMES = frozenset(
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

_MAX_RESULT_LIMIT = 100
_THESIS_SUMMARY_MAX_CHARS = 500


@contextmanager
def _read_connection() -> Iterator[psycopg.Connection[Any]]:
    """Open one read-only transaction, so a tool reads a consistent snapshot."""
    with psycopg.connect(
        settings.database_url,
        options="-c default_transaction_read_only=on",
    ) as conn:
        conn.isolation_level = IsolationLevel.REPEATABLE_READ
        conn.read_only = True
        with conn.transaction():
            yield conn


def _jsonable(value: Any) -> Any:
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, dict):
        return {str(key): _jsonable(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(item) for item in value]
    return value


def _read[T](reader: Callable[[psycopg.Connection[Any]], T]) -> T:
    with _read_connection() as conn:
        return reader(conn)


def _symbol(symbol: str) -> str:
    value = symbol.strip()
    if not value:
        raise ValueError("symbol must not be empty")
    return value


def _limit(limit: int) -> int:
    if isinstance(limit, bool) or not 1 <= limit <= _MAX_RESULT_LIMIT:
        raise ValueError(f"limit must be between 1 and {_MAX_RESULT_LIMIT}")
    return limit


def _instrument(conn: psycopg.Connection[Any], symbol: str) -> dict[str, Any] | None:
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            """
            SELECT instrument_id, symbol, company_name, currency, sector, industry, country
            FROM instruments
            WHERE UPPER(symbol) = UPPER(%(symbol)s)
            """,
            {"symbol": symbol.strip()},
        )
        return cur.fetchone()


def _portfolio_summary(conn: psycopg.Connection[Any]) -> dict[str, Any]:
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            """
            SELECT i.symbol, i.company_name, i.sector, COALESCE(i.currency, 'unknown') AS currency,
                   p.current_units, p.cost_basis,
                   q.last, p.unrealized_pnl,
                   CASE WHEN q.last IS NULL THEN p.cost_basis ELSE p.current_units * q.last END AS market_value
            FROM positions p
            JOIN instruments i USING (instrument_id)
            LEFT JOIN quotes q USING (instrument_id)
            WHERE p.current_units > 0
            ORDER BY market_value DESC, i.symbol ASC
            """
        )
        positions = cur.fetchall()
        cur.execute(
            """
            SELECT COALESCE(currency, 'unknown') AS currency, SUM(amount) AS cash_balance
            FROM cash_ledger
            GROUP BY COALESCE(currency, 'unknown')
            ORDER BY currency
            """
        )
        cash_rows = cur.fetchall()

    market_value_by_currency: dict[str, Decimal] = {}
    for row in positions:
        currency = row["currency"]
        market_value_by_currency[currency] = market_value_by_currency.get(currency, Decimal(0)) + Decimal(
            str(row["market_value"] or 0)
        )
    allocations = []
    for row in positions:
        currency = row["currency"]
        market_value = Decimal(str(row["market_value"] or 0))
        total_market_value = market_value_by_currency[currency]
        allocations.append(
            {
                "symbol": row["symbol"],
                "sector": row["sector"],
                "currency": currency,
                "market_value": row["market_value"],
                "allocation_pct": market_value / total_market_value * 100 if total_market_value else Decimal(0),
            }
        )
    return _jsonable(
        {
            "positions": positions,
            "position_count": len(positions),
            "market_value_by_currency": market_value_by_currency,
            "cash_balance_by_currency": {row["currency"]: row["cash_balance"] for row in cash_rows},
            "allocation": allocations,
        }
    )


def _top_ranked(conn: psycopg.Connection[Any], limit: int) -> dict[str, Any]:
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            """
            WITH latest AS (SELECT MAX(scored_at) AS scored_at FROM scores)
            SELECT i.symbol, i.company_name, s.rank, s.total_score, s.value_score,
                   s.quality_score, s.momentum_score, s.sentiment_score, s.explanation,
                   t.stance, LEFT(t.memo_markdown, %(summary_limit)s) AS thesis_summary
            FROM scores s
            JOIN latest l ON l.scored_at = s.scored_at
            JOIN instruments i USING (instrument_id)
            LEFT JOIN LATERAL (
                SELECT stance, memo_markdown
                FROM theses
                WHERE instrument_id = s.instrument_id
                ORDER BY created_at DESC, thesis_version DESC
                LIMIT 1
            ) t ON TRUE
            WHERE i.is_tradable = TRUE
            ORDER BY s.rank ASC NULLS LAST, s.total_score DESC NULLS LAST, i.symbol ASC
            LIMIT %(limit)s
            """,
            {"limit": limit, "summary_limit": _THESIS_SUMMARY_MAX_CHARS},
        )
        rows = cur.fetchall()
    return _jsonable({"items": rows, "limit": limit})


def _thesis(conn: psycopg.Connection[Any], symbol: str) -> dict[str, Any]:
    instrument = _instrument(conn, symbol)
    if instrument is None:
        return {"found": False, "symbol": symbol.upper()}
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            """
            SELECT to_jsonb(t) AS thesis
            FROM theses t
            WHERE t.instrument_id = %(instrument_id)s
            ORDER BY t.created_at DESC, t.thesis_version DESC
            LIMIT 1
            """,
            {"instrument_id": instrument["instrument_id"]},
        )
        row = cur.fetchone()
    return _jsonable({"found": row is not None, "instrument": instrument, "thesis": row["thesis"] if row else None})


def _score_history(conn: psycopg.Connection[Any], symbol: str, limit: int) -> dict[str, Any]:
    instrument = _instrument(conn, symbol)
    if instrument is None:
        return {"found": False, "symbol": symbol.upper(), "items": []}
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            """
            SELECT scored_at, total_score, quality_score, value_score, momentum_score,
                   sentiment_score, confidence_score, rank, rank_delta, model_version
            FROM scores
            WHERE instrument_id = %(instrument_id)s
            ORDER BY scored_at DESC
            LIMIT %(limit)s
            """,
            {"instrument_id": instrument["instrument_id"], "limit": limit},
        )
        rows = cur.fetchall()
    return _jsonable({"found": True, "instrument": instrument, "items": rows, "limit": limit})


def _instrument_detail(conn: psycopg.Connection[Any], symbol: str) -> dict[str, Any]:
    instrument = _instrument(conn, symbol)
    if instrument is None:
        return {"found": False, "symbol": symbol.upper()}
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        params = {"instrument_id": instrument["instrument_id"]}
        cur.execute(
            """SELECT as_of_date, revenue_ttm, gross_margin, operating_margin, fcf, cash,
                      debt, net_debt, shares_outstanding, book_value, eps
               FROM fundamentals_snapshot
               WHERE instrument_id = %(instrument_id)s ORDER BY as_of_date DESC LIMIT 1""",
            params,
        )
        fundamentals = cur.fetchone()
        cur.execute(
            """SELECT price_date, open, high, low, close, volume, return_1w, return_1m,
                      return_3m, return_6m, return_1y, volatility_30d, sma_20, sma_50,
                      sma_200, ema_12, ema_26, macd_line, macd_signal, macd_histogram,
                      rsi_14, stoch_k, stoch_d, bb_upper, bb_lower, atr_14
               FROM price_daily
               WHERE instrument_id = %(instrument_id)s ORDER BY price_date DESC LIMIT 1""",
            params,
        )
        technicals = cur.fetchone()
        cur.execute(
            """SELECT event_time, headline, sentiment_score, importance_score FROM news_events
               WHERE instrument_id = %(instrument_id)s ORDER BY event_time DESC LIMIT 10""",
            params,
        )
        sentiment = cur.fetchall()
    return _jsonable(
        {
            "found": True,
            "instrument": instrument,
            "fundamentals": fundamentals,
            "technical_signals": technicals,
            "social_sentiment": {"available": False, "reason": "No social-data source is configured."},
            "news_sentiment": sentiment,
            "earnings_dates": {"available": False, "reason": "No forward earnings calendar is ingested."},
        }
    )


def _weekly_report(conn: psycopg.Connection[Any]) -> dict[str, Any]:
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            """
            SELECT period_start, period_end, snapshot_json, computed_at
            FROM report_snapshots
            WHERE report_type = 'weekly'
            ORDER BY period_start DESC
            LIMIT 1
            """
        )
        row = cur.fetchone()
    return _jsonable({"available": row is not None, "report": row})


def _job_status(conn: psycopg.Connection[Any], limit: int) -> dict[str, Any]:
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            """
            SELECT job_name, started_at, finished_at, status, row_count, error_msg
            FROM job_runs
            ORDER BY started_at DESC
            LIMIT %(limit)s
            """,
            {"limit": limit},
        )
        rows = cur.fetchall()
    return _jsonable({"runs": rows, "limit": limit})


def _budget_status(conn: psycopg.Connection[Any]) -> dict[str, Any]:
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            """
            SELECT COALESCE(currency, 'unknown') AS currency, SUM(amount) AS cash_balance
            FROM cash_ledger
            GROUP BY COALESCE(currency, 'unknown')
            ORDER BY currency
            """
        )
        cash_rows = cur.fetchall()
        cur.execute(
            """
            SELECT COALESCE(i.currency, 'unknown') AS currency, SUM(p.cost_basis) AS deployed_capital
            FROM positions p
            JOIN instruments i USING (instrument_id)
            WHERE p.current_units > 0
            GROUP BY COALESCE(i.currency, 'unknown')
            ORDER BY COALESCE(i.currency, 'unknown')
            """
        )
        deployed_rows = cur.fetchall()
    return _jsonable(
        {
            "cash_balance_by_currency": {row["currency"]: row["cash_balance"] for row in cash_rows},
            "deployed_capital_by_currency": {row["currency"]: row["deployed_capital"] for row in deployed_rows},
            "tax_reserve": None,
            "tax_reserve_note": "Tax reserve is calculated by the tax ledger and is not stored as a budget balance.",
        }
    )


def get_portfolio_summary() -> dict[str, Any]:
    return _read(_portfolio_summary)


def get_top_ranked(limit: int = 10) -> dict[str, Any]:
    return _read(lambda conn: _top_ranked(conn, _limit(limit)))


def get_thesis(symbol: str) -> dict[str, Any]:
    return _read(lambda conn: _thesis(conn, _symbol(symbol)))


def get_score_history(symbol: str, limit: int = 30) -> dict[str, Any]:
    return _read(lambda conn: _score_history(conn, _symbol(symbol), _limit(limit)))


def get_instrument_detail(symbol: str) -> dict[str, Any]:
    return _read(lambda conn: _instrument_detail(conn, _symbol(symbol)))


def get_weekly_report() -> dict[str, Any]:
    return _read(_weekly_report)


def get_job_status(limit: int = 50) -> dict[str, Any]:
    return _read(lambda conn: _job_status(conn, _limit(limit)))


def get_budget_status() -> dict[str, Any]:
    return _read(_budget_status)


def create_mcp_server() -> MCPServer:
    """Build the stdio server with only the v1 read-only tools."""
    server = MCPServer(
        name="ebull",
        title="eBull data",
        description="Read-only conversational access to eBull portfolio and research data.",
    )
    server.tool()(get_portfolio_summary)
    server.tool()(get_top_ranked)
    server.tool()(get_thesis)
    server.tool()(get_score_history)
    server.tool()(get_instrument_detail)
    server.tool()(get_weekly_report)
    server.tool()(get_job_status)
    server.tool()(get_budget_status)
    return server


# Reader: docs/runbooks/mcp-server.md#start-and-configure (stdio deployment)
def main() -> None:
    create_mcp_server().run(transport="stdio")


if __name__ == "__main__":
    main()
