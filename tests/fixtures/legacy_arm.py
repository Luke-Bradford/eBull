"""Seed the one normalized quarter that puts an instrument on ``instrument_valuation``'s legacy arm.

#541: the arm used to read a ``fundamentals_snapshot`` row; it now reads the latest row of
``financial_periods_ttm_history``, which is derived from normalized quarters. One quarter is not four adjacent ones, so
``financial_periods_ttm`` has no complete window and the arm applies. Its margins and fcf are NULL there by
construction (the history row has the same one-quarter window), so a test that needs them takes a complete-arm
instrument instead.
"""

from __future__ import annotations

from datetime import date, timedelta
from typing import Any

import psycopg


def seed_legacy_quarter(
    conn: psycopg.Connection[Any],
    instrument_id: int,
    as_of: date | str,
    *,
    cash: float | str | None = 1e10,
    debt: float | str | None = 2e10,
    shares: float | str | None = 1e10,
    equity: float | str | None = 3e11,
    period_type: str = "Q2",
) -> None:
    """One normalized quarter ending ``as_of``: cash, long-term debt ``debt``, ``shares`` outstanding and ``equity``."""
    end = as_of if isinstance(as_of, date) else date.fromisoformat(as_of)
    conn.execute(
        "INSERT INTO financial_periods (instrument_id, period_start_date, period_end_date, period_type, fiscal_year, "
        " source, source_ref, reported_currency, cash, long_term_debt, shares_outstanding, shareholders_equity, "
        " superseded_at, normalization_status) "
        "VALUES (%s, %s, %s, %s, %s, 'test', %s, 'USD', %s::numeric, %s::numeric, %s::numeric, %s::numeric, "
        " NULL, 'normalized')",
        (
            instrument_id,
            end - timedelta(days=89),
            end,
            period_type,
            end.year,
            f"legacy{instrument_id}{end}",
            cash,
            debt,
            shares,
            equity,
        ),
    )
