"""#3913: JKP's NI* inputs (IB, discontinued operations, extraordinary items) are tracked and normalised.

NI* is IB, else NI − ``xido*``; our IB mapping is ``IncomeLossFromContinuingOperations``. The view side
(``financial_periods_ttm.ni_star_ttm`` and ``instrument_valuation.pe_ratio``) is pinned in
``tests/test_ni_star_concepts_3913_db.py``.
"""

from __future__ import annotations

from datetime import date, timedelta
from decimal import Decimal

from app.providers.implementations.sec_fundamentals import _ALL_TRACKED_TAGS, TRACKED_CONCEPTS
from app.services.fundamentals import _FLOW_COLUMNS, _TAG_TO_COLUMN, FactRow, _derive_periods_from_facts

IB = "IncomeLossFromContinuingOperations"
DO_PARENT = "IncomeLossFromDiscontinuedOperationsNetOfTaxAttributableToReportingEntity"
DO_CONSOLIDATED = "IncomeLossFromDiscontinuedOperationsNetOfTax"
XI = "ExtraordinaryItemNetOfTax"

#: (fiscal_period, period_start, period_end, frame, form, accession)
QUARTERS = (
    ("Q1", "2024-01-01", "2024-03-31", "CY2024Q1", "10-Q", "q1"),
    ("Q2", "2024-04-01", "2024-06-30", "CY2024Q2", "10-Q", "q2"),
    ("Q3", "2024-07-01", "2024-09-30", "CY2024Q3", "10-Q", "q3"),
)
FY = ("FY", "2024-01-01", "2024-12-31", "CY2024", "10-K", "fy")


def _fact(concept: str, val: str, period: tuple[str, str, str, str, str, str]) -> FactRow:
    fp, start, end, frame, form, accn = period
    return FactRow(
        concept=concept,
        unit="USD",
        period_start=date.fromisoformat(start),
        period_end=date.fromisoformat(end),
        val=Decimal(val),
        frame=frame,
        form_type=form,
        fiscal_year=2024,
        fiscal_period=fp,
        accession_number=accn,
        filed_date=date.fromisoformat(end) + timedelta(days=45),
    )


def test_tracked_concepts() -> None:
    assert TRACKED_CONCEPTS["income_continuing_ops"] == (IB,)
    # Parent before consolidated: NetIncomeLoss is the parent's, so its DO deduction is too when filed.
    assert TRACKED_CONCEPTS["discontinued_ops"] == (DO_PARENT, DO_CONSOLIDATED)
    assert TRACKED_CONCEPTS["extraordinary_items"] == (XI,)
    for tag in (IB, DO_PARENT, DO_CONSOLIDATED, XI):
        assert tag in _ALL_TRACKED_TAGS
    assert _TAG_TO_COLUMN[IB] == ("income_continuing_ops", 0)
    assert _TAG_TO_COLUMN[DO_PARENT] == ("discontinued_ops", 0)
    assert _TAG_TO_COLUMN[DO_CONSOLIDATED] == ("discontinued_ops", 1)
    assert _TAG_TO_COLUMN[XI] == ("extraordinary_items", 0)
    assert {"income_continuing_ops", "discontinued_ops", "extraordinary_items"} <= _FLOW_COLUMNS


def test_derive_projects_each_concept_on_its_quarter() -> None:
    q1 = QUARTERS[0]
    facts = [
        _fact("NetIncomeLoss", "100", q1),
        _fact(IB, "130", q1),
        _fact(DO_CONSOLIDATED, "-40", q1),
        _fact(XI, "10", q1),
    ]
    (p,) = _derive_periods_from_facts(facts, reported_currency="USD")
    assert p.period_type == "Q1"
    assert p.net_income == Decimal("100")
    assert p.income_continuing_ops == Decimal("130")
    assert p.discontinued_ops == Decimal("-40")
    assert p.extraordinary_items == Decimal("10")


def test_derive_discontinued_ops_prefers_the_parent_concept() -> None:
    q1 = QUARTERS[0]
    facts = [
        _fact("NetIncomeLoss", "100", q1),
        _fact(DO_CONSOLIDATED, "-50", q1),
        _fact(DO_PARENT, "-45", q1),
    ]
    (p,) = _derive_periods_from_facts(facts, reported_currency="USD")
    assert p.discontinued_ops == Decimal("-45")


def test_derive_q4_is_fy_minus_the_three_quarters() -> None:
    facts: list[FactRow] = []
    for period, ni, ib, do in zip(
        (*QUARTERS, FY),
        ("100", "120", "110", "500"),
        ("110", "125", "115", "530"),
        ("-10", "-5", "-5", "-30"),
        strict=True,
    ):
        facts += [_fact("NetIncomeLoss", ni, period), _fact(IB, ib, period), _fact(DO_PARENT, do, period)]
    periods = _derive_periods_from_facts(facts, reported_currency="USD")
    q4 = next(p for p in periods if p.period_type == "Q4")
    assert q4.is_derived is True
    assert q4.net_income == Decimal("170")
    assert q4.income_continuing_ops == Decimal("180")  # 530 − 110 − 125 − 115
    assert q4.discontinued_ops == Decimal("-10")  # −30 + 10 + 5 + 5
    assert q4.extraordinary_items is None
