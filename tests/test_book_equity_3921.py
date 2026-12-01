"""#3921: JKP book equity inputs (TXDB, ITCB, the preferred-stock chain, NCI) are tracked and normalised.

``be_x = seq_x + coalesce(txditc_x, 0) − coalesce(pstk_x, 0)`` (JKP ``accounting_chars.sas:208-218``). The
normaliser stores parent equity in ``shareholders_equity``: ``StockholdersEquity``, else the NCI-inclusive total
less ``MinorityInterest`` from the same filing, else the NCI-inclusive total. The concept that supplied it is
recorded. The view side (``book_equity``, ``pb_ratio``, ``roe``) is pinned in ``tests/test_book_equity_3921_db.py``.
"""

from __future__ import annotations

from datetime import date, timedelta
from decimal import Decimal

from app.providers.implementations.sec_fundamentals import (
    _ALL_TRACKED_TAGS,
    EQUITY_NCI_INCLUSIVE,
    EQUITY_PARENT,
    EQUITY_PARENT_FROM_NCI_INCLUSIVE,
    ITCB,
    MINORITY_INTEREST,
    PSTK,
    RAW_ONLY_CONCEPTS,
    TRACKED_CONCEPTS,
    TXDB,
)
from app.services import factor_panel
from app.services.fundamentals import _BALANCE_SHEET_COLUMNS, _TAG_TO_COLUMN, FactRow, _derive_periods_from_facts

Q1 = ("Q1", "2024-03-31", "10-Q", "q1")
FY = ("FY", "2024-12-31", "10-K", "fy")


def _fact(concept: str, val: str, period: tuple[str, str, str, str], *, accession: str | None = None) -> FactRow:
    fp, end, form, accn = period
    return FactRow(
        concept=concept,
        unit="USD",
        period_start=None,
        period_end=date.fromisoformat(end),
        val=Decimal(val),
        frame=None,
        form_type=form,
        fiscal_year=2024,
        fiscal_period=fp,
        accession_number=accession or accn,
        filed_date=date.fromisoformat(end) + timedelta(days=45),
    )


def test_tracked_concepts() -> None:
    assert TXDB == ("DeferredTaxLiabilitiesNoncurrent", "DeferredIncomeTaxLiabilitiesNet")
    assert ITCB == ("AccumulatedDeferredInvestmentTaxCredit",)
    assert PSTK == ("PreferredStockRedemptionAmount", "PreferredStockLiquidationPreferenceValue", "PreferredStockValue")
    assert MINORITY_INTEREST == ("MinorityInterest",)
    assert TRACKED_CONCEPTS["shareholders_equity"] == (EQUITY_PARENT, EQUITY_NCI_INCLUSIVE)
    assert TRACKED_CONCEPTS["deferred_tax_liabilities"] == TXDB
    assert TRACKED_CONCEPTS["investment_tax_credit"] == ITCB
    assert TRACKED_CONCEPTS["preferred_stock"] == PSTK
    assert TRACKED_CONCEPTS["minority_interest"] == MINORITY_INTEREST
    for tag in (*TXDB, *ITCB, *PSTK, *MINORITY_INTEREST):
        assert tag in _ALL_TRACKED_TAGS
        assert tag not in RAW_ONLY_CONCEPTS
    for i, tag in enumerate(PSTK):
        assert _TAG_TO_COLUMN[tag] == ("preferred_stock", i)
    assert {"deferred_tax_liabilities", "investment_tax_credit", "preferred_stock", "minority_interest"} <= (
        _BALANCE_SHEET_COLUMNS
    )
    # One source of truth: the research factor panel reads the same lists.
    assert factor_panel.PSTK is PSTK
    assert factor_panel.SEQ == (EQUITY_PARENT,)


def test_parent_equity_is_read_first() -> None:
    facts = [
        _fact(EQUITY_PARENT, "900", Q1),
        _fact(EQUITY_NCI_INCLUSIVE, "1000", Q1),
        _fact("MinorityInterest", "100", Q1),
    ]
    (p,) = _derive_periods_from_facts(facts)
    assert p.shareholders_equity == Decimal("900")
    assert p.shareholders_equity_concept == EQUITY_PARENT
    assert p.minority_interest == Decimal("100")


def test_nci_inclusive_total_less_minority_interest_from_the_same_filing() -> None:
    facts = [_fact(EQUITY_NCI_INCLUSIVE, "1000", Q1), _fact("MinorityInterest", "100", Q1)]
    (p,) = _derive_periods_from_facts(facts)
    assert p.shareholders_equity == Decimal("900")
    assert p.shareholders_equity_concept == EQUITY_PARENT_FROM_NCI_INCLUSIVE


def test_a_deficit_minority_interest_is_subtracted_as_filed() -> None:
    # A deficit NCI is legitimate (ASC 810-10-45-21): losses go on being attributed to it. us-gaap's calculation
    # total = parent + NCI holds with the signs as filed (98.7% of same-filing instants, spec "Concept
    # equivalence"), so a negative NCI raises the parent's share rather than being refused.
    facts = [_fact(EQUITY_NCI_INCLUSIVE, "1000", Q1), _fact("MinorityInterest", "-50", Q1)]
    (p,) = _derive_periods_from_facts(facts)
    assert p.shareholders_equity == Decimal("1050")
    assert p.shareholders_equity_concept == EQUITY_PARENT_FROM_NCI_INCLUSIVE


def test_nci_inclusive_total_alone_when_no_minority_interest() -> None:
    (p,) = _derive_periods_from_facts([_fact(EQUITY_NCI_INCLUSIVE, "1000", Q1)])
    assert p.shareholders_equity == Decimal("1000")
    assert p.shareholders_equity_concept == EQUITY_NCI_INCLUSIVE


def test_minority_interest_from_another_filing_is_not_subtracted() -> None:
    # Another accession may sit on another basis (a restatement); the identity holds within one filing.
    facts = [
        _fact(EQUITY_NCI_INCLUSIVE, "1000", Q1),
        _fact("MinorityInterest", "100", Q1, accession="other"),
    ]
    facts[1] = FactRow(**{**facts[1].__dict__, "filed_date": facts[0].filed_date - timedelta(days=1)})
    (p,) = _derive_periods_from_facts(facts)
    assert p.shareholders_equity == Decimal("1000")
    assert p.shareholders_equity_concept == EQUITY_NCI_INCLUSIVE


def test_book_equity_parts_on_their_instant() -> None:
    facts = [
        _fact(EQUITY_PARENT, "900", Q1),
        _fact("DeferredIncomeTaxLiabilitiesNet", "50", Q1),
        _fact("AccumulatedDeferredInvestmentTaxCredit", "7", Q1),
        _fact("PreferredStockValue", "20", Q1),
    ]
    (p,) = _derive_periods_from_facts(facts)
    assert p.deferred_tax_liabilities == Decimal("50")
    assert p.investment_tax_credit == Decimal("7")
    assert p.preferred_stock == Decimal("20")


def test_preferred_stock_follows_the_pstk_chain() -> None:
    facts = [
        _fact("PreferredStockValue", "20", Q1),
        _fact("PreferredStockRedemptionAmount", "25", Q1),
        _fact(EQUITY_PARENT, "900", Q1),
    ]
    (p,) = _derive_periods_from_facts(facts)
    assert p.preferred_stock == Decimal("25")  # PSTKRV before PSTK


def test_derived_q4_carries_the_fy_equity_concept() -> None:
    quarters = (
        ("Q1", "2024-01-01", "2024-03-31"),
        ("Q2", "2024-04-01", "2024-06-30"),
        ("Q3", "2024-07-01", "2024-09-30"),
    )
    facts = [
        FactRow(**{**_fact(EQUITY_PARENT, "800", (fp, end, "10-Q", fp)).__dict__, "period_start": None})
        for fp, _start, end in quarters
    ] + [
        FactRow(
            **{
                **_fact("NetIncomeLoss", "10", (fp, end, "10-Q", fp)).__dict__,
                "period_start": date.fromisoformat(start),
            }
        )
        for fp, start, end in quarters
    ]
    facts += [
        FactRow(**{**_fact("NetIncomeLoss", "40", FY).__dict__, "period_start": date(2024, 1, 1)}),
        _fact(EQUITY_NCI_INCLUSIVE, "1000", FY),
        _fact("MinorityInterest", "100", FY),
        _fact("AccumulatedDeferredInvestmentTaxCredit", "7", FY),
    ]
    rows = {p.period_type: p for p in _derive_periods_from_facts(facts)}
    assert rows["FY"].shareholders_equity_concept == EQUITY_PARENT_FROM_NCI_INCLUSIVE
    q4 = rows["Q4"]
    assert q4.is_derived
    assert q4.shareholders_equity == Decimal("900")
    assert q4.shareholders_equity_concept == EQUITY_PARENT_FROM_NCI_INCLUSIVE
    assert q4.investment_tax_credit == Decimal("7")
    assert q4.minority_interest == Decimal("100")


def test_an_off_period_part_never_moves_a_quarter() -> None:
    """A 10-Q tags preferred stock at a later instant (an issuance after quarter end): the quarter keeps its own end.

    The full-population A/B found this shape (and the FY one below) moving or minting period rows; the be_x parts and
    the NCI attach to a period at its end but never define one.
    """
    rows = _derive_periods_from_facts(
        [
            _fact(EQUITY_PARENT, "100", Q1),
            _fact(PSTK[2], "4", Q1),
            _fact(PSTK[2], "500", ("Q1", "2024-05-01", "10-Q", "q1")),
        ]
    )
    assert [(p.period_type, p.period_end_date, p.preferred_stock) for p in rows] == [
        ("Q1", date(2024, 3, 31), Decimal("4"))
    ]


def test_an_off_period_part_never_mints_an_fy_row() -> None:
    rows = _derive_periods_from_facts(
        [
            _fact(EQUITY_PARENT, "100", FY),
            _fact(MINORITY_INTEREST[0], "5", ("FY", "2025-02-14", "10-K", "fy")),
            _fact(TXDB[0], "9", ("FY", "2025-02-14", "10-K", "fy")),
        ]
    )
    fy = [p for p in rows if p.period_type == "FY"]
    assert [(p.period_end_date, p.shareholders_equity, p.minority_interest) for p in fy] == [
        (date(2024, 12, 31), Decimal("100"), None)
    ]
