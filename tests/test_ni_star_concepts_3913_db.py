"""#3913: the NI* inputs reach ``financial_periods`` and ``instrument_valuation.pe_ratio`` reads NI* (sql/522).

NI* is JKP's IB, else NI − ``xido*``. Per window quarter ``financial_periods_ttm.ni_star_ttm`` takes
``income_continuing_ops``, else ``net_income − discontinued_ops − extraordinary_items`` (an unfiled one is zero), and is
NULL unless all four quarters resolve. Every instrument is on the complete-TTM arm with one #3841 PIT step at the
session (cap = 150 × 1e9 = 1.5e11). The full-population A/B is ``scripts/ab_3913_ni_star.py``.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any

import psycopg
import psycopg.rows
import pytest

from app.services.fundamentals import PeriodRow, _canonical_merge_instrument, _upsert_period_raw
from tests.fixtures.pit_market_cap import seed_pit_step

SESSION = date(2026, 10, 16)
Q_ENDS = (date(2025, 9, 30), date(2025, 12, 31), date(2026, 3, 31), date(2026, 6, 30))
Q_TYPES = ("Q3", "Q4", "Q1", "Q2")
CAP = Decimal("1.5e11")
ROLLBACK = Path(__file__).resolve().parents[1] / "sql" / "rollback" / "522_ni_star_concepts.sql"

NI_ONLY, IB, XIDO, XIDO_PARTIAL, MIXED, IB_NEGATIVE, IB_POSITIVE, NOTHING = range(391301, 391309)
#: Per instrument, four quarters of (net_income, income_continuing_ops, discontinued_ops, extraordinary_items).
Q = tuple[str | None, str | None, str | None, str | None]
WINDOWS: dict[int, Sequence[Q]] = {
    NI_ONLY: [("1e9", None, None, None)] * 4,
    IB: [("1e9", "1.25e9", "-0.25e9", None)] * 4,
    XIDO: [("1e9", None, "0.5e9", "0.25e9")] * 4,
    XIDO_PARTIAL: [("1e9", None, "0.5e9", None)] * 2 + [("1e9", None, None, None)] * 2,
    MIXED: [("1e9", "1.5e9", None, None)] * 2 + [("1e9", None, "-0.5e9", None)] * 2,
    # NI > 0 but NI* ≤ 0: a gain on discontinued operations carries the whole profit.
    IB_NEGATIVE: [("1e9", "-0.5e9", "1.5e9", None)] * 4,
    # NI ≤ 0 but NI* > 0: the loss is discontinued operations'.
    IB_POSITIVE: [("-1e9", "0.5e9", "-1.5e9", None)] * 4,
    NOTHING: [("1e9", None, None, None)] * 3 + [(None, None, "1e9", None)],
}
#: The expected NI* TTM per instrument (None: no P/E).
NI_STAR: dict[int, Decimal | None] = {
    NI_ONLY: Decimal("4e9"),
    IB: Decimal("5e9"),
    XIDO: Decimal("1e9"),  # 4 × (1 − 0.5 − 0.25)
    XIDO_PARTIAL: Decimal("3e9"),  # 2 × 0.5 + 2 × 1
    MIXED: Decimal("6e9"),  # 2 × 1.5 + 2 × 1.5
    IB_NEGATIVE: Decimal("-2e9"),
    IB_POSITIVE: Decimal("2e9"),
    NOTHING: None,
}


@pytest.fixture
def _seed(ebull_test_conn: psycopg.Connection[Any]) -> psycopg.Connection[Any]:
    conn = ebull_test_conn
    for iid, quarters in WINDOWS.items():
        conn.execute(
            # #3920 (sql/525): USD keeps the count-based columns' currency guard out of these tests.
            "INSERT INTO instruments (instrument_id, symbol, company_name, is_tradable, currency) "
            "VALUES (%s, %s, %s, TRUE, 'USD')",
            (iid, f"N{iid}", f"NI star {iid}"),
        )
        for i, (end, qt, (ni, ib, do, xi)) in enumerate(zip(Q_ENDS, Q_TYPES, quarters, strict=True)):
            conn.execute(
                "INSERT INTO financial_periods (instrument_id, period_end_date, period_type, fiscal_year, source, "
                " source_ref, reported_currency, revenue, net_income, income_continuing_ops, discontinued_ops, "
                " extraordinary_items, superseded_at, normalization_status) "
                "VALUES (%s, %s, %s, %s, 'test', %s, 'USD', 1e10, %s::numeric, %s::numeric, %s::numeric, "
                " %s::numeric, NULL, 'normalized')",
                (iid, end, qt, end.year, f"n{iid}{i}", ni, ib, do, xi),
            )
        seed_pit_step(conn, iid, session=SESSION, close=150, shares=1e9)
    conn.commit()
    return conn


def _row(conn: psycopg.Connection[Any], iid: int) -> dict[str, Any]:
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        row = cur.execute(
            "SELECT t.ni_star_ttm, t.net_income_ttm, v.pe_ratio, v.market_cap_live, v.market_cap_reason "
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
@pytest.mark.parametrize("iid", list(NI_STAR))
def test_ni_star_ttm_per_quarter_rule(_seed: psycopg.Connection[Any], iid: int) -> None:
    assert _row(_seed, iid)["ni_star_ttm"] == NI_STAR[iid]


@pytest.mark.db
def test_pe_ratio_reads_ni_star(_seed: psycopg.Connection[Any]) -> None:
    row = _row(_seed, IB)
    assert row["market_cap_reason"] is None
    assert row["market_cap_live"] == CAP
    assert row["net_income_ttm"] == Decimal("4e9")
    assert row["pe_ratio"] == CAP / Decimal("5e9")


@pytest.mark.db
def test_pe_ratio_unchanged_without_the_new_concepts(_seed: psycopg.Connection[Any]) -> None:
    row = _row(_seed, NI_ONLY)
    assert row["pe_ratio"] == CAP / row["net_income_ttm"]


@pytest.mark.db
def test_pe_ratio_refused_when_ni_positive_but_ni_star_not(_seed: psycopg.Connection[Any]) -> None:
    row = _row(_seed, IB_NEGATIVE)
    assert row["net_income_ttm"] > 0
    assert row["pe_ratio"] is None


@pytest.mark.db
def test_pe_ratio_published_when_ni_negative_but_ni_star_positive(_seed: psycopg.Connection[Any]) -> None:
    row = _row(_seed, IB_POSITIVE)
    assert row["net_income_ttm"] < 0
    assert row["pe_ratio"] == CAP / Decimal("2e9")


@pytest.mark.db
def test_pe_ratio_null_when_a_quarter_has_neither_ib_nor_ni(_seed: psycopg.Connection[Any]) -> None:
    assert _row(_seed, NOTHING)["pe_ratio"] is None


@pytest.mark.db
def test_rollback_restores_views(_seed: psycopg.Connection[Any]) -> None:
    valuation_522 = _columns(_seed, "instrument_valuation")
    ttm_522 = _columns(_seed, "financial_periods_ttm")
    # sql/524 (#3921) appends book_equity after ni_star_ttm; the rollback drops both views and recreates sql/512's.
    assert ttm_522[-2:] == ["ni_star_ttm", "book_equity"]
    body = re.sub(r"^(BEGIN|COMMIT);$", "", ROLLBACK.read_text(), flags=re.M)
    _seed.execute(body)  # type: ignore[arg-type]  # a reviewed file, not user input
    try:
        assert _columns(_seed, "instrument_valuation") == valuation_522
        assert _columns(_seed, "financial_periods_ttm") == ttm_522[:-2]
        for table in ("financial_periods", "financial_periods_raw"):
            assert not {"income_continuing_ops", "discontinued_ops", "extraordinary_items"} & set(
                _columns(_seed, table)
            )
        with _seed.cursor(row_factory=psycopg.rows.dict_row) as cur:
            pe = cur.execute(
                "SELECT pe_ratio, net_income_ttm FROM instrument_valuation WHERE instrument_id = %s", (IB,)
            ).fetchone()
        assert pe is not None
        assert pe["pe_ratio"] == CAP / pe["net_income_ttm"]
    finally:
        _seed.rollback()


@pytest.mark.db
def test_canonical_merge_carries_columns(ebull_test_conn: psycopg.Connection[Any]) -> None:
    conn = ebull_test_conn
    iid = 391399
    conn.execute(
        "INSERT INTO instruments (instrument_id, symbol, company_name, is_tradable) VALUES (%s, 'NSTAR', 'x', TRUE)",
        (iid,),
    )

    def period(ib: str, do: str, xi: str) -> PeriodRow:
        return PeriodRow(
            period_end_date=date(2026, 3, 31),
            period_type="Q1",
            fiscal_year=2026,
            fiscal_quarter=1,
            period_start_date=date(2026, 1, 1),
            months_covered=3,
            net_income=Decimal("100"),
            income_continuing_ops=Decimal(ib),
            discontinued_ops=Decimal(do),
            extraordinary_items=Decimal(xi),
            source_ref="accn-1",
            filed_date=date(2026, 5, 1),
        )

    def canonical() -> tuple[Any, ...]:
        row = conn.execute(
            "SELECT income_continuing_ops, discontinued_ops, extraordinary_items FROM financial_periods "
            "WHERE instrument_id = %s",
            (iid,),
        ).fetchone()
        assert row is not None
        return tuple(row)

    # The insert path, then the ON CONFLICT update path a re-normalise takes.
    _upsert_period_raw(conn, instrument_id=iid, period=period("130", "-40", "10"))
    _canonical_merge_instrument(conn, iid)
    assert canonical() == (Decimal("130"), Decimal("-40"), Decimal("10"))
    _upsert_period_raw(conn, instrument_id=iid, period=period("140", "-35", "5"))
    _canonical_merge_instrument(conn, iid)
    assert canonical() == (Decimal("140"), Decimal("-35"), Decimal("5"))
