"""#3913: JKP's NI* inputs (IB, discontinued operations, extraordinary items) are tracked and normalised.

NI* is IB, else NI − ``xido*``; our IB mapping is ``IncomeLossFromContinuingOperations``. The view side
(``financial_periods_ttm.ni_star_ttm`` and ``instrument_valuation.pe_ratio``) is pinned in
``tests/test_ni_star_concepts_3913_db.py``.
"""

from __future__ import annotations

from dataclasses import replace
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


#: The Q3 10-Q's nine months (first filed) and next year's Q3 10-Q, which carries the same nine months as a comparative.
NINE = ("Q3", "2024-01-01", "2024-09-30", "", "10-Q", "q3")
NINE_RECAST = ("Q3", "2024-01-01", "2024-09-30", "", "10-Q", "q3-next")


def _reclassed_year(*, recast: bool) -> list[FactRow]:
    """A segment earning 20 a quarter, moved to discontinued operations by the 10-K (the 10-K recasts FY IB and DO).

    The 10-Qs report it inside IB with no DO; NI never changes. With ``recast``, next year's Q3 10-Q recasts the
    nine months to the 10-K's basis; without it, that comparative repeats the first-filed figures.
    """
    facts: list[FactRow] = []
    for period in QUARTERS:
        facts += [_fact("NetIncomeLoss", "100", period), _fact(IB, "100", period), _fact(DO_PARENT, "0", period)]
    facts += [_fact("NetIncomeLoss", "300", NINE), _fact(IB, "300", NINE), _fact(DO_PARENT, "0", NINE)]
    facts += [_fact("NetIncomeLoss", "400", FY), _fact(IB, "320", FY), _fact(DO_PARENT, "80", FY)]
    later = [
        _fact("NetIncomeLoss", "300", NINE_RECAST),
        _fact(IB, "240" if recast else "300", NINE_RECAST),
        _fact(DO_PARENT, "60" if recast else "0", NINE_RECAST),
    ]
    return facts + [replace(f, fiscal_year=2025, filed_date=date(2025, 11, 14)) for f in later]


def test_derive_q4_refuses_ib_and_do_on_a_recast_nine_months() -> None:
    """FY IB (10-K, recast) − 9M IB (10-Q, first filed) would put the segment's nine months (60) into Q4's IB and
    take them out of its DO. A later filing recasting the nine months shows the two operands' bases differ."""
    periods = _derive_periods_from_facts(_reclassed_year(recast=True), reported_currency="USD")
    q4 = next(p for p in periods if p.period_type == "Q4")
    assert q4.income_continuing_ops is None  # not 320 − 300 = 20; the window quarter falls back to NI
    assert q4.discontinued_ops is None  # not 80 − 0 = 80
    assert q4.net_income == Decimal("100")  # a reclass does not move NI


def test_derive_q4_keeps_ib_and_do_when_the_nine_months_are_not_recast() -> None:
    periods = _derive_periods_from_facts(_reclassed_year(recast=False), reported_currency="USD")
    q4 = next(p for p in periods if p.period_type == "Q4")
    assert q4.income_continuing_ops == Decimal("20")
    assert q4.discontinued_ops == Decimal("80")
