"""#3916 — ``dividends_paid``: the common-stock concept first, one concept per derived Q4, and its concept recorded."""

from __future__ import annotations

from datetime import date, timedelta
from decimal import Decimal

from app.providers.implementations.sec_fundamentals import TRACKED_CONCEPTS
from app.services.fundamentals import FactRow, PeriodRow, _derive_periods_from_facts

COMMON = "PaymentsOfDividendsCommonStock"
GENERIC = "PaymentsOfDividends"


def _fact(
    concept: str,
    val: str,
    start: str,
    end: str,
    *,
    fp: str,
    accn: str,
    form: str = "10-Q",
    fy: int = 2025,
) -> FactRow:
    end_d = date.fromisoformat(end)
    return FactRow(
        concept=concept,
        unit="USD",
        period_start=date.fromisoformat(start),
        period_end=end_d,
        val=Decimal(val),
        frame=None,
        form_type=form,
        fiscal_year=fy,
        fiscal_period=fp,
        accession_number=accn,
        filed_date=end_d + timedelta(days=40),
    )


def _quarters(*extra: FactRow) -> list[FactRow]:
    """Q1–Q3 10-Qs whose cash flows are year to date (Q2, Q3 de-cumulate), each with a quarter revenue fact."""
    return [
        _fact("Revenues", "100", "2025-01-01", "2025-03-31", fp="Q1", accn="q1"),
        _fact("Revenues", "100", "2025-04-01", "2025-06-30", fp="Q2", accn="q2"),
        _fact("Revenues", "100", "2025-07-01", "2025-09-30", fp="Q3", accn="q3"),
        _fact(COMMON, "34736000", "2025-01-01", "2025-03-31", fp="Q1", accn="q1"),
        _fact(COMMON, "68945000", "2025-01-01", "2025-06-30", fp="Q2", accn="q2"),
        _fact(COMMON, "102764000", "2025-01-01", "2025-09-30", fp="Q3", accn="q3"),
        _fact("Revenues", "400", "2025-01-01", "2025-12-31", fp="FY", accn="k", form="10-K"),
        *extra,
    ]


def _by_type(periods: list[PeriodRow]) -> dict[str, PeriodRow]:
    return {p.period_type: p for p in periods}


def test_common_stock_concept_is_read_before_the_generic_concept() -> None:
    order = TRACKED_CONCEPTS["dividends_paid"]
    assert order.index(COMMON) < order.index(GENERIC)


def test_pri_shape_q4_is_on_the_common_concept() -> None:
    """PRI FY 2025: the 10-K files the generic total (271.7M) and the common figure (136.052M); Q1–Q3 file common."""
    facts = _quarters(
        _fact(GENERIC, "271700000", "2025-01-01", "2025-12-31", fp="FY", accn="k", form="10-K"),
        _fact(COMMON, "136052000", "2025-01-01", "2025-12-31", fp="FY", accn="k", form="10-K"),
    )
    rows = _by_type(_derive_periods_from_facts(facts))
    assert rows["FY"].dividends_paid == Decimal("136052000")
    assert rows["Q4"].dividends_paid == Decimal("33288000")
    assert {t: rows[t].dividends_paid_concept for t in ("Q1", "Q2", "Q3", "Q4", "FY")} == dict.fromkeys(
        ("Q1", "Q2", "Q3", "Q4", "FY"), COMMON
    )


def test_q4_across_two_concepts_records_the_weaker() -> None:
    """PPG shape: 10-Qs tag the line common, the 10-K tags it generic. Q4 = FY − ΣQ is kept; its provenance is the
    generic concept, so a reader can refuse it."""
    facts = _quarters(_fact(GENERIC, "136052000", "2025-01-01", "2025-12-31", fp="FY", accn="k", form="10-K"))
    rows = _by_type(_derive_periods_from_facts(facts))
    assert rows["FY"].dividends_paid_concept == GENERIC
    assert rows["Q4"].dividends_paid == Decimal("33288000")
    assert rows["Q4"].dividends_paid_concept == GENERIC


def test_q4_on_one_concept_still_derives_by_subtraction() -> None:
    """No nine-month fact on the FY basis: FY − Q1 − Q2 − Q3 on one concept is kept, with that concept."""
    facts = [
        _fact("Revenues", "100", "2025-01-01", "2025-03-31", fp="Q1", accn="q1"),
        _fact("Revenues", "100", "2025-04-01", "2025-06-30", fp="Q2", accn="q2"),
        _fact("Revenues", "100", "2025-07-01", "2025-09-30", fp="Q3", accn="q3"),
        _fact(GENERIC, "10", "2025-01-01", "2025-03-31", fp="Q1", accn="q1"),
        _fact(GENERIC, "11", "2025-04-01", "2025-06-30", fp="Q2", accn="q2"),
        _fact(GENERIC, "12", "2025-07-01", "2025-09-30", fp="Q3", accn="q3"),
        _fact(GENERIC, "50", "2025-01-01", "2025-12-31", fp="FY", accn="k", form="10-K"),
    ]
    rows = _by_type(_derive_periods_from_facts(facts))
    assert rows["Q4"].dividends_paid == Decimal("17")
    assert rows["Q4"].dividends_paid_concept == GENERIC


def test_ordinary_dividends_is_the_last_resort() -> None:
    """26 lost publications file only ``PaymentsOfOrdinaryDividends`` in a window quarter (#3903 section 7)."""
    order = TRACKED_CONCEPTS["dividends_paid"]
    assert order[-1] == "PaymentsOfOrdinaryDividends"
    (row,) = _derive_periods_from_facts(
        [_fact("PaymentsOfOrdinaryDividends", "7", "2025-01-01", "2025-03-31", fp="Q1", accn="q1")]
    )
    assert (row.dividends_paid, row.dividends_paid_concept) == (Decimal("7"), "PaymentsOfOrdinaryDividends")


def test_specials_deductions_and_declared_cash_are_raw_only() -> None:
    """Stored in ``financial_facts_raw`` for readers to screen with; never a ``dividends_paid`` value."""
    from app.providers.implementations.sec_fundamentals import _ALL_TRACKED_TAGS, RAW_ONLY_CONCEPTS
    from app.services.fundamentals import _TAG_TO_COLUMN

    for concept in (
        "PaymentsOfCapitalDistribution",
        "PaymentsOfDividendsPreferredStockAndPreferenceStock",
        "PaymentsOfDividendsMinorityInterest",
        "DividendsCommonStockCash",
    ):
        assert concept in RAW_ONLY_CONCEPTS
        assert concept in _ALL_TRACKED_TAGS
        assert concept not in _TAG_TO_COLUMN
    (row,) = _derive_periods_from_facts(
        [
            _fact("Revenues", "100", "2025-01-01", "2025-03-31", fp="Q1", accn="q1"),
            _fact("PaymentsOfCapitalDistribution", "9", "2025-01-01", "2025-03-31", fp="Q1", accn="q1"),
        ]
    )
    assert row.dividends_paid is None


def test_a_quarter_filing_both_concepts_stores_the_common_figure() -> None:
    """XRX shape: the generic concept includes preferred payments; the common figure is the one stored."""
    facts = [
        _fact(GENERIC, "29000000", "2025-01-01", "2025-03-31", fp="Q1", accn="q1"),
        _fact(COMMON, "15000000", "2025-01-01", "2025-03-31", fp="Q1", accn="q1"),
    ]
    (row,) = _derive_periods_from_facts(facts)
    assert row.dividends_paid == Decimal("15000000")
    assert row.dividends_paid_concept == COMMON
