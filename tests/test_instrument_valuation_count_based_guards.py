"""#3920: every count-based column of ``instrument_valuation`` carries pb_ratio's two guards (sql/525).

The USD guard: a cap is set against an accounting value only when the instrument trades in USD (a NULL currency
refuses). The 18-month bound (JKP ``max_data_lag``): the value is usable through the month-end 18 months after its
period end, at the session. ROE and ROA carry the bound only. Frozen synthetic cases: a complete-arm instrument has
four adjacent quarters. (The legacy arm's only flow was the snapshot's fcf; since #541 its row is derived from a
single quarter and carries none, so no guard has anything to refuse there.)
Each has one #3841 PIT step at its session (close 50 x 1e8 shares, a 5e9 cap). The full-population wiring is
``scripts/ab_3920_count_based_guards.py``.
"""

from __future__ import annotations

from datetime import date, timedelta
from decimal import Decimal
from typing import Any

import psycopg
import psycopg.rows
import pytest

from tests.fixtures.pit_market_cap import BUILD_ID, seed_pit_step

SESSION = date(2026, 10, 16)
Q_END = date(2026, 6, 30)
# The bound for a period ending 2024-02-29 is 2025-08-31: 2024-02-29 + 18 months is 2025-08-29, whose month ends then.
LEAP_END = date(2024, 2, 29)
BOUND = date(2025, 8, 31)

# Columns that set the cap against a flow: both guards.
CAP_COLUMNS = (
    "enterprise_value",
    "pe_ratio",
    "price_sales",
    "p_fcf_ratio",
    "fcf_yield",
    "ev_revenue",
    "ev_ebitda",
    "dividend_yield",
)
# Accounting ratios with no cap: the bound only.
RETURN_COLUMNS = ("roe", "roa")

C_USD, C_EUR, C_NULL, C_IN, C_OUT = range(39201, 39206)
ALL_IDS = list(range(39201, 39206))
CURRENCY: dict[int, str | None] = {C_EUR: "EUR", C_NULL: None}
# (latest period end, session) per instrument.
CASES: dict[int, tuple[date, date]] = {
    C_USD: (Q_END, SESSION),
    C_EUR: (Q_END, SESSION),
    C_NULL: (Q_END, SESSION),
    C_IN: (LEAP_END, BOUND),
    C_OUT: (LEAP_END, BOUND + timedelta(days=1)),
}


def _quarter(conn: psycopg.Connection[Any], iid: int, end: date, qtype: str) -> None:
    conn.execute(
        "INSERT INTO financial_periods (instrument_id, period_start_date, period_end_date, period_type, fiscal_year, "
        " source, source_ref, reported_currency, revenue, net_income, operating_income, depreciation_amort, "
        " operating_cf, capex, dividends_paid, total_assets, shareholders_equity, cash, long_term_debt, "
        " shares_outstanding, superseded_at, normalization_status) "
        "VALUES (%s, %s, %s, %s, %s, 'test', %s, 'USD', 1e10, 1e9, 2e9, 5e8, 1.5e9, 5e8, 2.5e8, 5e10, 2e10, 1e9, 2e9, "
        " 1e8, NULL, 'normalized')",
        (iid, end - timedelta(days=89), end, qtype, end.year, f"g{iid}{end}"),
    )


@pytest.fixture
def _seed(ebull_test_conn: psycopg.Connection[Any]) -> psycopg.Connection[Any]:
    conn = ebull_test_conn
    for iid in ALL_IDS:
        conn.execute(
            "INSERT INTO instruments (instrument_id, symbol, company_name, is_tradable, currency) "
            "VALUES (%s, %s, %s, TRUE, %s)",
            (iid, f"G{iid}", f"Count Guard {iid}", CURRENCY.get(iid, "USD")),
        )
        end, session = CASES[iid]
        for back, qtype in ((273, "Q3"), (182, "Q4"), (91, "Q1")):
            _quarter(conn, iid, end - timedelta(days=back), qtype)
        _quarter(conn, iid, end, "Q2")
        # The boundary rows sit a year before SESSION: their own build, dated at their session, keeps #3923's age
        # refusal (sql/513) out of this test.
        build_id = BUILD_ID if session == SESSION else iid
        seed_pit_step(conn, iid, session=session, close=50, shares=1e8, build_id=build_id)
    conn.commit()
    return conn


def _rows(conn: psycopg.Connection[Any]) -> dict[int, dict[str, Any]]:
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        rows = cur.execute("SELECT * FROM instrument_valuation WHERE instrument_id = ANY(%s)", (ALL_IDS,)).fetchall()
    return {int(r["instrument_id"]): r for r in rows}


@pytest.mark.db
def test_a_usd_row_in_its_bound_publishes_every_column(_seed: psycopg.Connection[Any]) -> None:
    rows = _rows(_seed)
    for iid in (C_USD, C_IN):
        row = rows[iid]
        assert row["is_complete_ttm"] is True
        assert row["session"] == CASES[iid][1]
        assert row["market_cap_live"] == Decimal("5e9")
        assert {c: row[c] is not None for c in CAP_COLUMNS + RETURN_COLUMNS} == dict.fromkeys(
            CAP_COLUMNS + RETURN_COLUMNS, True
        )
        assert row["pe_ratio"] == Decimal("1.25")
        assert row["p_fcf_ratio"] == Decimal("1.25")
        assert row["roe"] == Decimal("0.2")


@pytest.mark.db
@pytest.mark.parametrize("iid", [C_EUR, C_NULL])
def test_a_non_usd_or_unknown_currency_refuses_every_cap_column(_seed: psycopg.Connection[Any], iid: int) -> None:
    row = _rows(_seed)[iid]
    assert row["market_cap_reason"] is None
    assert row["market_cap_live"] == Decimal("5e9")
    assert {c: row[c] for c in CAP_COLUMNS + ("pb_ratio",)} == dict.fromkeys(CAP_COLUMNS + ("pb_ratio",))
    # ROE and ROA set no cap against the accounts, so the trading currency does not enter.
    assert row["roe"] == Decimal("0.2")
    assert row["roa"] == Decimal("0.08")


@pytest.mark.db
def test_the_day_after_the_month_end_18_months_on_refuses(_seed: psycopg.Connection[Any]) -> None:
    rows = _rows(_seed)
    row = rows[C_OUT]
    assert row["session"] == BOUND + timedelta(days=1)
    assert row["market_cap_reason"] is None
    assert row["market_cap_live"] == Decimal("5e9")
    columns = CAP_COLUMNS + RETURN_COLUMNS + ("pb_ratio",)
    assert {c: row[c] for c in columns} == dict.fromkeys(columns)


@pytest.mark.db
def test_columns_outside_the_guards_do_not_move(_seed: psycopg.Connection[Any]) -> None:
    rows = _rows(_seed)
    for iid in (C_EUR, C_NULL, C_OUT):
        assert rows[iid]["revenue_ttm"] == Decimal("4e10")
        assert rows[iid]["net_margin"] == Decimal("0.1")
        assert rows[iid]["fcf_ttm"] == Decimal("4e9")
