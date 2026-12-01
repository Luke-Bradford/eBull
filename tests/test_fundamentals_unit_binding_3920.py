"""#3920 — the normaliser binds a fact's unit to the kind of column it fills.

A monetary column takes only the reported currency (``USD``) and a per-share column only ``USD/shares``. The extractor
admits ``USD``, ``USD/shares``, ``shares`` and ``pure`` for every concept, so before this check a concept tagged in the
wrong unit filled its column anyway. Share-count and ``pure`` columns are not monetary and are not checked.
"""

from __future__ import annotations

from datetime import date, timedelta
from decimal import Decimal

from app.services.fundamentals import FactRow, PeriodRow, _derive_periods_from_facts


def _fact(concept: str, unit: str, val: str, *, duration: bool = True) -> FactRow:
    end = date(2025, 3, 31)
    return FactRow(
        concept=concept,
        unit=unit,
        period_start=date(2025, 1, 1) if duration else None,
        period_end=end,
        val=Decimal(val),
        frame=None,
        form_type="10-Q",
        fiscal_year=2025,
        fiscal_period="Q1",
        accession_number="q1",
        filed_date=end + timedelta(days=40),
    )


def _q1(*facts: FactRow) -> PeriodRow:
    rows = [p for p in _derive_periods_from_facts([_fact("NetIncomeLoss", "USD", "50"), *facts])]
    [row] = [p for p in rows if p.period_type == "Q1"]
    return row


def test_matching_units_fill_their_columns() -> None:
    row = _q1(
        _fact("Revenues", "USD", "1000"),
        _fact("StockholdersEquity", "USD", "700", duration=False),
        _fact("EarningsPerShareBasic", "USD/shares", "0.5"),
        _fact("WeightedAverageNumberOfSharesOutstandingBasic", "shares", "100"),
        _fact("CommonStockSharesOutstanding", "shares", "100", duration=False),
    )
    assert row.revenue == Decimal("1000")
    assert row.shareholders_equity == Decimal("700")
    assert row.eps_basic == Decimal("0.5")
    assert row.shares_basic == Decimal("100")
    assert row.shares_outstanding == Decimal("100")
    assert row.net_income == Decimal("50")


def test_a_monetary_column_refuses_a_non_currency_unit() -> None:
    row = _q1(
        _fact("Revenues", "shares", "1000"),
        _fact("StockholdersEquity", "USD/shares", "700", duration=False),
        _fact("OperatingIncomeLoss", "pure", "0.2"),
    )
    assert row.revenue is None
    assert row.shareholders_equity is None
    assert row.operating_income is None
    assert row.net_income == Decimal("50")


def test_a_per_share_column_refuses_a_non_per_share_unit() -> None:
    row = _q1(
        _fact("EarningsPerShareBasic", "USD", "0.5"),
        _fact("EarningsPerShareDiluted", "shares", "0.5"),
    )
    assert row.eps_basic is None
    assert row.eps_diluted is None


def test_a_wrong_unit_fact_does_not_displace_the_right_one() -> None:
    """The same concept in two units for one period: the currency fact fills the column."""
    row = _q1(_fact("Revenues", "shares", "9"), _fact("Revenues", "USD", "1000"))
    assert row.revenue == Decimal("1000")
