"""Contract tests for the read-only eBull MCP server."""

import asyncio
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import psycopg
import pytest

import app.mcp_server as mcp_server
from app.mcp_server import (
    MCP_TOOL_NAMES,
    _instrument_detail,
    _score_history,
    _thesis,
    create_mcp_server,
)
from scripts.verify_3046_consumer_exposure import _FROM_PRICE_DAILY, INVENTORY
from tests.fixtures.ebull_test_db import test_database_url

_READ_ONLY_TEST_INSTRUMENT_ID = 2_000_000_001
_REPO_ROOT = Path(__file__).resolve().parents[1]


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
    tools = asyncio.run(create_mcp_server().list_tools())
    assert {tool.name for tool in tools} == MCP_TOOL_NAMES


def test_instrument_detail_price_reader_inventory_pin() -> None:
    """The MCP price reader stays pinned to its raw price_daily SELECT."""
    occurrence = next(occurrence for occurrence in INVENTORY if occurrence.path == "app/mcp_server.py")
    line = (_REPO_ROOT / occurrence.path).read_text().splitlines()[occurrence.line - 1]
    assert _FROM_PRICE_DAILY.search(line) is not None


def test_read_connection_is_repeatable_read_and_read_only(
    ebull_test_conn: psycopg.Connection[tuple], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The production reader opens a consistent transaction that rejects writes."""
    assert not ebull_test_conn.closed
    monkeypatch.setattr(mcp_server.settings, "database_url", test_database_url())
    with mcp_server._read_connection() as conn:
        assert conn.execute("SHOW transaction_isolation").fetchone() == ("repeatable read",)
        assert conn.execute("SELECT 1").fetchone() == (1,)
        with pytest.raises(psycopg.errors.ReadOnlySqlTransaction):
            with conn.transaction():
                conn.execute(
                    """INSERT INTO instruments (instrument_id, symbol, company_name, is_tradable)
                       VALUES (%s, 'READONLY', 'Read only test plc', TRUE)""",
                    (_READ_ONLY_TEST_INSTRUMENT_ID,),
                )


def test_each_read_tool_returns_test_database_data(
    ebull_test_conn: psycopg.Connection[tuple], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Every MCP reader returns a JSON-ready answer from the isolated test DB."""
    now = datetime(2026, 12, 5, tzinfo=UTC)
    ebull_test_conn.execute(
        """INSERT INTO instruments (instrument_id, symbol, company_name, currency, sector, is_tradable)
           VALUES (20601, 'MCP', 'MCP Test plc', 'USD', 'Technology', TRUE)"""
    )
    ebull_test_conn.execute(
        """INSERT INTO positions (instrument_id, current_units, cost_basis, unrealized_pnl, source)
           VALUES (20601, 2, 20, 4, 'broker_sync')"""
    )
    ebull_test_conn.execute(
        """INSERT INTO quotes (instrument_id, quoted_at, bid, ask, last)
           VALUES (20601, %s, 11, 11.5, 12)""",
        (now,),
    )
    ebull_test_conn.execute(
        """INSERT INTO cash_ledger (event_time, event_type, amount, currency)
           VALUES (%s, 'deposit', 100, 'USD')""",
        (now,),
    )
    ebull_test_conn.execute(
        """INSERT INTO scores (instrument_id, scored_at, total_score, value_score, quality_score,
                                 momentum_score, sentiment_score, confidence_score, model_version)
           VALUES (20601, %s, 0.8, 0.9, 0.7, 0.6, 0.5, 0.8, 'mcp-test')""",
        (now,),
    )
    ebull_test_conn.execute(
        """INSERT INTO theses (instrument_id, thesis_version, thesis_type, stance, memo_markdown)
           VALUES (20601, 1, 'investment', 'buy', 'Test thesis')"""
    )
    # #541: the fundamentals block is the latest financial_periods_ttm_history row, summed over four quarters.
    for i, (end, revenue) in enumerate(
        (("2026-03-31", "10.5"), ("2026-06-30", "10.5"), ("2026-09-30", "10.5"), ("2026-12-04", "10.6234"))
    ):
        ebull_test_conn.execute(
            """INSERT INTO financial_periods (instrument_id, period_start_date, period_end_date, period_type,
                                              fiscal_year, source, source_ref, reported_currency,
                                              revenue, superseded_at, normalization_status)
               VALUES (20601, %s::date - 89, %s, %s, 2026, 'test', %s, 'USD', %s, NULL, 'normalized')""",
            (end, end, ("Q1", "Q2", "Q3", "Q4")[i], f"mcp{i}", revenue),
        )
    ebull_test_conn.execute(
        """INSERT INTO price_daily (instrument_id, price_date, close)
           VALUES (20601, '2026-12-04', 12)"""
    )
    ebull_test_conn.execute(
        """INSERT INTO news_events (instrument_id, event_time, headline, sentiment_score, importance_score, url_hash)
           VALUES (20601, %s, 'MCP test event', 0.5, 1, 'mcp-test-event')""",
        (now,),
    )
    ebull_test_conn.execute(
        """INSERT INTO report_snapshots (report_type, period_start, period_end, snapshot_json, computed_at)
           VALUES ('weekly', '2026-11-23', '2026-11-29', '{"performance": "test"}', %s)""",
        (now,),
    )
    ebull_test_conn.execute(
        """INSERT INTO job_runs (job_name, started_at, finished_at, status, row_count)
           VALUES ('mcp_test_job', %s, %s, 'success', 1)""",
        (now, now),
    )
    ebull_test_conn.commit()

    @contextmanager
    def test_connection() -> Iterator[Any]:
        yield ebull_test_conn

    monkeypatch.setattr(mcp_server, "_read_connection", test_connection)

    portfolio = mcp_server.get_portfolio_summary()
    assert portfolio["position_count"] == 1
    assert Decimal(portfolio["market_value_by_currency"]["USD"]) == Decimal("24")
    assert Decimal(portfolio["cash_balance_by_currency"]["USD"]) == Decimal("100")
    assert isinstance(portfolio["allocation"][0]["allocation_pct"], str)
    assert Decimal(portfolio["allocation"][0]["allocation_pct"]) == Decimal("100")
    assert mcp_server.get_top_ranked(10)["items"][0]["symbol"] == "MCP"
    assert mcp_server.get_thesis("MCP")["thesis"]["memo_markdown"] == "Test thesis"
    assert len(mcp_server.get_score_history("MCP", 10)["items"]) == 1
    detail = mcp_server.get_instrument_detail("MCP")
    assert detail["fundamentals"]["revenue_ttm"] == "42.1234"
    assert set(detail["fundamentals"]) == {
        "as_of_date",
        "revenue_ttm",
        "gross_margin",
        "operating_margin",
        "fcf",
        "cash",
        "debt",
        "net_debt",
        "shares_outstanding",
        "book_value",
        "eps",
    }
    assert set(detail["technical_signals"]) == {
        "price_date",
        "open",
        "high",
        "low",
        "close",
        "volume",
        "return_1w",
        "return_1m",
        "return_3m",
        "return_6m",
        "return_1y",
        "volatility_30d",
        "sma_20",
        "sma_50",
        "sma_200",
        "ema_12",
        "ema_26",
        "macd_line",
        "macd_signal",
        "macd_histogram",
        "rsi_14",
        "stoch_k",
        "stoch_d",
        "bb_upper",
        "bb_lower",
        "atr_14",
    }
    assert mcp_server.get_weekly_report()["report"]["snapshot_json"] == {"performance": "test"}
    assert mcp_server.get_job_status(10)["runs"][0]["job_name"] == "mcp_test_job"
    assert Decimal(mcp_server.get_budget_status()["cash_balance_by_currency"]["USD"]) == Decimal("100")


def test_jsonable_preserves_decimal_precision() -> None:
    assert mcp_server._jsonable(Decimal("123456789012.123456")) == "123456789012.123456"


def test_unknown_instrument_is_reported_without_mutation(ebull_test_conn: psycopg.Connection[tuple]) -> None:
    """Unknown symbols are read-only misses, never implicit instrument creation."""
    assert _thesis(ebull_test_conn, "MISSING") == {"found": False, "symbol": "MISSING"}
    assert _score_history(ebull_test_conn, "MISSING", 10) == {"found": False, "symbol": "MISSING", "items": []}
    assert _instrument_detail(ebull_test_conn, "MISSING") == {"found": False, "symbol": "MISSING"}
    count = ebull_test_conn.execute("SELECT COUNT(*) FROM instruments").fetchone()
    assert count == (0,)


def test_tool_inputs_are_bounded_before_database_access() -> None:
    """MCP callers cannot turn reader limits into unbounded database queries."""
    with pytest.raises(ValueError, match="symbol"):
        mcp_server.get_thesis("   ")
    with pytest.raises(ValueError, match="limit"):
        mcp_server.get_top_ranked(0)
    with pytest.raises(ValueError, match="limit"):
        mcp_server.get_job_status(101)
