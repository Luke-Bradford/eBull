"""#3916 — ``dividends_paid_concept`` survives the raw upsert and the canonical merge (sql/521)."""

from __future__ import annotations

from datetime import date
from decimal import Decimal

import psycopg
import pytest
from psycopg import sql

from app.providers.fundamentals import XbrlFact
from app.services.fundamentals import normalize_financial_periods, start_ingestion_run, upsert_facts_for_instrument
from tests.fixtures.ebull_test_db import ebull_test_conn  # noqa: F401 (fixture re-export)
from tests.fixtures.ebull_test_db import test_db_available as _test_db_available

__all__ = ["ebull_test_conn"]

pytestmark = pytest.mark.skipif(not _test_db_available(), reason="ebull_test DB unavailable")

_IID = 3916


def _fact(concept: str, val: str) -> XbrlFact:
    return XbrlFact(
        concept=concept,
        taxonomy="us-gaap",
        unit="USD",
        period_start=date(2025, 1, 1),
        period_end=date(2025, 3, 31),
        val=Decimal(val),
        frame=None,
        accession_number="acc-q1",
        form_type="10-Q",
        filed_date=date(2025, 5, 8),
        fiscal_year=2025,
        fiscal_period="Q1",
        decimals="-3",
    )


def test_concept_is_stored_on_raw_and_canonical_rows(ebull_test_conn: psycopg.Connection[tuple]) -> None:
    conn = ebull_test_conn
    conn.execute(
        "INSERT INTO instruments (instrument_id, symbol, company_name, is_tradable) "
        "VALUES (%s, 'DIV', 'Dividend Inc.', TRUE) ON CONFLICT (instrument_id) DO NOTHING",
        (_IID,),
    )
    run_id = start_ingestion_run(conn, source="sec_edgar", endpoint="/test", instrument_count=1)
    upsert_facts_for_instrument(
        conn,
        instrument_id=_IID,
        facts=[_fact("PaymentsOfDividends", "29000000"), _fact("PaymentsOfDividendsCommonStock", "15000000")],
        ingestion_run_id=run_id,
    )
    conn.commit()

    normalize_financial_periods(conn, instrument_ids=[_IID])
    conn.commit()

    for table in ("financial_periods_raw", "financial_periods"):
        query = sql.SQL(
            "SELECT dividends_paid, dividends_paid_concept FROM {} WHERE instrument_id = %s AND period_type = 'Q1'"
        ).format(sql.Identifier(table))
        row = conn.execute(query, (_IID,)).fetchone()
        assert row == (Decimal("15000000"), "PaymentsOfDividendsCommonStock"), table
