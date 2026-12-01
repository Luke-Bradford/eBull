"""#3921: the be_x parts reach ``financial_periods`` and ``instrument_valuation`` divides P/B and ROE by be_x (sql/524).

JKP's book equity is ``be_x = seq_x + coalesce(txditc_x, 0) − coalesce(pstk_x, 0)`` with ``txditc_x = sum(txdb,
itcb)``. ``financial_periods_ttm.book_equity`` builds it from the row that supplied ``shareholders_equity``. Every
instrument has one #3841 PIT step at the session (cap = 150 × 1e9 = 1.5e11); dates sit relative to today so the
view's 18-month annual bound (``CURRENT_DATE``) holds whenever the suite runs. The full-population A/B is
``scripts/ab_3921_book_equity.py``.
"""

from __future__ import annotations

import re
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import psycopg
import psycopg.rows
import pytest

from app.providers.implementations.sec_fundamentals import EQUITY_NCI_INCLUSIVE, EQUITY_PARENT_FROM_NCI_INCLUSIVE
from app.services.fundamentals import PeriodRow, _canonical_merge_instrument, _upsert_period_raw
from tests.fixtures.pit_market_cap import seed_pit_step


def _quarter_end_before(day: date) -> date:
    """The last calendar quarter end strictly before ``day``."""
    first = date(day.year, 3 * ((day.month - 1) // 3) + 1, 1)
    return first - timedelta(days=1)


SESSION = date.today() - timedelta(days=10)
_Q4 = _quarter_end_before(SESSION - timedelta(days=45))
Q_ENDS = (
    _quarter_end_before(_quarter_end_before(_quarter_end_before(_Q4))),
    _quarter_end_before(_quarter_end_before(_Q4)),
    _quarter_end_before(_Q4),
    _Q4,
)
CAP = Decimal("1.5e11")
NI_TTM = Decimal("4e9")
SE = Decimal("50e9")
ROLLBACK = Path(__file__).resolve().parents[1] / "sql" / "rollback" / "524_financial_periods_book_equity.sql"
NEW_COLUMNS = {
    "minority_interest",
    "deferred_tax_liabilities",
    "investment_tax_credit",
    "preferred_stock",
    "shareholders_equity_concept",
}

PLAIN, ALL_PARTS, TXDB_ONLY, ITCB_ONLY, PSTK_ONLY, NEGATIVE, OLDER_PARTS, FY_SUPPLIES, LEGACY = range(392101, 392110)
#: Per instrument, the latest quarter's (shareholders_equity, txdb, itcb, pstk); earlier quarters carry SE alone.
Parts = tuple[str, str | None, str | None, str | None]
LATEST: dict[int, Parts] = {
    PLAIN: ("50e9", None, None, None),
    ALL_PARTS: ("50e9", "8e9", "2e9", "5e9"),
    TXDB_ONLY: ("50e9", "10e9", None, None),
    ITCB_ONLY: ("50e9", None, "4e9", None),
    PSTK_ONLY: ("50e9", None, None, "25e9"),
    # SEQ > 0 but be_x ≤ 0: preferred stock carries the whole equity.
    NEGATIVE: ("5e9", None, None, "10e9"),
    # The parts of an older quarter never reach the latest row's be_x.
    OLDER_PARTS: ("50e9", None, None, None),
    # The FY row at the latest quarter's end supplies shareholders_equity, so it supplies be_x too.
    FY_SUPPLIES: ("50e9", "2e9", None, None),
    LEGACY: ("50e9", "10e9", None, "20e9"),
}
#: The expected be_x per instrument.
BOOK_EQUITY: dict[int, Decimal] = {
    PLAIN: Decimal("50e9"),
    ALL_PARTS: Decimal("55e9"),  # 50 + 8 + 2 − 5
    TXDB_ONLY: Decimal("60e9"),
    ITCB_ONLY: Decimal("54e9"),
    PSTK_ONLY: Decimal("25e9"),
    NEGATIVE: Decimal("-5e9"),
    OLDER_PARTS: Decimal("50e9"),
    FY_SUPPLIES: Decimal("70e9"),  # the FY row: 60 + 10
    LEGACY: Decimal("40e9"),  # 50 + 10 − 20
}


def _insert_period(
    conn: psycopg.Connection[Any], iid: int, end: date, ptype: str, ref: str, parts: Parts, net_income: str | None
) -> None:
    se, txdb, itcb, pstk = parts
    conn.execute(
        "INSERT INTO financial_periods (instrument_id, period_end_date, period_type, fiscal_year, source, source_ref, "
        " reported_currency, revenue, net_income, shareholders_equity, deferred_tax_liabilities, "
        " investment_tax_credit, preferred_stock, superseded_at, normalization_status) "
        "VALUES (%s, %s, %s, %s, 'test', %s, 'USD', 1e10, %s::numeric, %s::numeric, %s::numeric, %s::numeric, "
        " %s::numeric, NULL, 'normalized')",
        (iid, end, ptype, end.year, ref, net_income, se, txdb, itcb, pstk),
    )


@pytest.fixture
def _seed(ebull_test_conn: psycopg.Connection[Any]) -> psycopg.Connection[Any]:
    conn = ebull_test_conn
    for iid, latest in LATEST.items():
        conn.execute(
            "INSERT INTO instruments (instrument_id, symbol, company_name, is_tradable, currency) "
            "VALUES (%s, %s, %s, TRUE, 'USD')",
            (iid, f"B{iid}", f"Book equity {iid}"),
        )
        # The legacy arm: three quarters, so no complete TTM window, and a fundamentals_snapshot row.
        ends = Q_ENDS[1:] if iid == LEGACY else Q_ENDS
        older: Parts = ("40e9", "30e9", "30e9", None) if iid == OLDER_PARTS else ("40e9", None, None, None)
        for i, end in enumerate(ends):
            parts = latest if end == Q_ENDS[-1] else older
            _insert_period(conn, iid, end, f"Q{i + 1}", f"b{iid}{i}", parts, "1e9")
        if iid == FY_SUPPLIES:
            _insert_period(conn, iid, Q_ENDS[-1], "FY", f"b{iid}fy", ("60e9", "10e9", None, None), "4e9")
        if iid == LEGACY:
            conn.execute(
                "INSERT INTO fundamentals_snapshot (instrument_id, as_of_date, revenue_ttm, gross_margin, "
                " operating_margin, fcf, cash, debt, net_debt, shares_outstanding, book_value, eps) "
                "VALUES (%s, %s, 1e10, 0.5, 0.3, 1e9, 1e9, 2e9, 1e9, 1e9, 50, 4)",
                (iid, Q_ENDS[-1]),
            )
        seed_pit_step(conn, iid, session=SESSION, close=150, shares=1e9)
    conn.commit()
    return conn


def _row(conn: psycopg.Connection[Any], iid: int) -> dict[str, Any]:
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        row = cur.execute(
            "SELECT t.book_equity, t.shareholders_equity AS ttm_equity, v.is_complete_ttm, v.shareholders_equity, "
            " v.pb_ratio, v.roe, v.debt_equity_ratio, v.market_cap_live, v.market_cap_reason "
            "FROM financial_periods_ttm t JOIN instrument_valuation v USING (instrument_id) "
            "WHERE t.instrument_id = %s",
            (iid,),
        ).fetchone()
    assert row is not None
    return row


def _columns(conn: psycopg.Connection[Any], table: str) -> list[str]:
    return [
        r[0]
        for r in conn.execute(
            "SELECT column_name FROM information_schema.columns WHERE table_name = %s ORDER BY ordinal_position",
            (table,),
        ).fetchall()
    ]


@pytest.mark.db
@pytest.mark.parametrize("iid", list(BOOK_EQUITY))
def test_book_equity_is_be_x_from_the_supplying_row(_seed: psycopg.Connection[Any], iid: int) -> None:
    assert _row(_seed, iid)["book_equity"] == BOOK_EQUITY[iid]


@pytest.mark.db
@pytest.mark.parametrize("iid", [ALL_PARTS, TXDB_ONLY, ITCB_ONLY, PSTK_ONLY, FY_SUPPLIES])
def test_complete_arm_pb_and_roe_divide_by_be_x(_seed: psycopg.Connection[Any], iid: int) -> None:
    row = _row(_seed, iid)
    assert row["is_complete_ttm"] is True
    assert row["market_cap_live"] == CAP
    # Postgres divides NUMERIC to its own scale, so the ratio is compared, not its last digit.
    assert row["pb_ratio"] == pytest.approx(CAP / BOOK_EQUITY[iid], rel=Decimal("1e-12"))
    assert row["roe"] == pytest.approx(NI_TTM / BOOK_EQUITY[iid], rel=Decimal("1e-12"))
    # The stored equity and the ratios built on it stay where they were.
    assert row["shareholders_equity"] == row["ttm_equity"]
    assert row["debt_equity_ratio"] == 0


@pytest.mark.db
def test_legacy_arm_pb_divides_by_be_x(_seed: psycopg.Connection[Any]) -> None:
    row = _row(_seed, LEGACY)
    assert row["is_complete_ttm"] is None
    assert row["pb_ratio"] == CAP / Decimal("40e9")
    assert row["roe"] is None


@pytest.mark.db
def test_unchanged_when_no_new_concept_is_filed(_seed: psycopg.Connection[Any]) -> None:
    row = _row(_seed, PLAIN)
    assert row["pb_ratio"] == CAP / SE
    assert row["roe"] == NI_TTM / SE


@pytest.mark.db
def test_non_positive_be_x_refuses_pb_and_roe(_seed: psycopg.Connection[Any]) -> None:
    row = _row(_seed, NEGATIVE)
    assert row["ttm_equity"] > 0
    assert row["pb_ratio"] is None
    assert row["roe"] is None


@pytest.mark.db
def test_rollback_restores_views(_seed: psycopg.Connection[Any]) -> None:
    valuation_524 = _columns(_seed, "instrument_valuation")
    ttm_524 = _columns(_seed, "financial_periods_ttm")
    assert ttm_524[-1] == "book_equity"
    body = re.sub(r"^(BEGIN|COMMIT);$", "", ROLLBACK.read_text(), flags=re.M)
    _seed.execute(body)  # type: ignore[arg-type]  # a reviewed file, not user input
    try:
        assert _columns(_seed, "instrument_valuation") == valuation_524
        assert _columns(_seed, "financial_periods_ttm") == ttm_524[:-1]
        for table in ("financial_periods", "financial_periods_raw"):
            assert not NEW_COLUMNS & set(_columns(_seed, table))
        with _seed.cursor(row_factory=psycopg.rows.dict_row) as cur:
            row = cur.execute(
                "SELECT pb_ratio, roe FROM instrument_valuation WHERE instrument_id = %s", (ALL_PARTS,)
            ).fetchone()
        assert row == {"pb_ratio": CAP / SE, "roe": NI_TTM / SE}
    finally:
        _seed.rollback()


@pytest.mark.db
def test_canonical_merge_carries_columns(ebull_test_conn: psycopg.Connection[Any]) -> None:
    conn = ebull_test_conn
    iid = 392199
    conn.execute(
        "INSERT INTO instruments (instrument_id, symbol, company_name, is_tradable) VALUES (%s, 'BEQ', 'x', TRUE)",
        (iid,),
    )

    def period(scale: int, concept: str) -> PeriodRow:
        return PeriodRow(
            period_end_date=date(2026, 3, 31),
            period_type="Q1",
            fiscal_year=2026,
            fiscal_quarter=1,
            period_start_date=date(2026, 1, 1),
            months_covered=3,
            shareholders_equity=Decimal(100 * scale),
            minority_interest=Decimal(7 * scale),
            deferred_tax_liabilities=Decimal(11 * scale),
            investment_tax_credit=Decimal(3 * scale),
            preferred_stock=Decimal(5 * scale),
            shareholders_equity_concept=concept,
            source_ref="accn-1",
            filed_date=date(2026, 5, 1),
        )

    def canonical() -> tuple[Any, ...]:
        row = conn.execute(
            "SELECT shareholders_equity, minority_interest, deferred_tax_liabilities, investment_tax_credit, "
            " preferred_stock, shareholders_equity_concept FROM financial_periods WHERE instrument_id = %s",
            (iid,),
        ).fetchone()
        assert row is not None
        return tuple(row)

    # The insert path, then the ON CONFLICT update path a re-normalise takes.
    _upsert_period_raw(conn, instrument_id=iid, period=period(1, EQUITY_PARENT_FROM_NCI_INCLUSIVE))
    _canonical_merge_instrument(conn, iid)
    assert canonical() == (100, 7, 11, 3, 5, EQUITY_PARENT_FROM_NCI_INCLUSIVE)
    _upsert_period_raw(conn, instrument_id=iid, period=period(2, EQUITY_NCI_INCLUSIVE))
    _canonical_merge_instrument(conn, iid)
    assert canonical() == (200, 14, 22, 6, 10, EQUITY_NCI_INCLUSIVE)
