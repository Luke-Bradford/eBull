"""``period_end`` of an as-of-less DEF 14A falls back to the filing date (#3937).

Item 403 (17 CFR 229.403) states ownership "as of the most recent
practicable date". When the parser finds no such date, the latest date the
table can be true of is the filing date. The old rule used the wall-clock
ingest date, so every rewash moved the observation's ``period_end`` forward.

The live ingest and the rewash path both call
``_record_def14a_observations_for_filing`` / ``_record_esop_observations_for_filing``;
the legacy bulk ``sync_def14a`` keeps the same rule (``period_end`` is part
of the observation key).
"""

from __future__ import annotations

from datetime import UTC, date, datetime
from decimal import Decimal

import psycopg
import pytest

from app.providers.implementations.sec_def14a import Def14ABeneficialHolder
from app.services.def14a_ingest import (
    _record_def14a_observations_for_filing,
    _record_esop_observations_for_filing,
)
from app.services.ownership_observations_sync import sync_def14a
from tests.fixtures.ebull_test_db import ebull_test_conn  # noqa: F401 — fixture re-export

pytestmark = pytest.mark.integration

_IID = 3_937_001
_ACCESSION = "0001234567-26-003937"
_FILING_DATE = date(2025, 4, 2)


def _seed_instrument(conn: psycopg.Connection[tuple]) -> None:
    conn.execute(
        """
        INSERT INTO instruments (instrument_id, symbol, company_name, exchange, currency, is_tradable)
        VALUES (%s, 'PEND', 'PEND Inc', '4', 'USD', TRUE)
        ON CONFLICT (instrument_id) DO NOTHING
        """,
        (_IID,),
    )


def _seed_filing_event(conn: psycopg.Connection[tuple]) -> None:
    conn.execute(
        """
        INSERT INTO filing_events (
            instrument_id, filing_date, filing_type,
            provider, provider_filing_id, primary_document_url
        ) VALUES (%s, %s, 'DEF 14A', 'sec', %s, 'https://www.sec.gov/test/proxy.htm')
        """,
        (_IID, _FILING_DATE, _ACCESSION),
    )


_HOLDERS = [
    Def14ABeneficialHolder(
        holder_name="Jane Smith",
        holder_role="director",
        shares=Decimal("250000"),
        percent_of_class=Decimal("1.0"),
    ),
    Def14ABeneficialHolder(
        holder_name="Vanguard Group, Inc.",
        holder_role="principal",
        shares=Decimal("3000000"),
        percent_of_class=Decimal("11.0"),
    ),
]

_ESOP_HOLDER = Def14ABeneficialHolder(
    holder_name="PEND Inc. 401 Plan, c/o Vanguard Fiduciary Trust as Trustee",
    holder_role="esop",
    shares=Decimal("2000000"),
    percent_of_class=Decimal("6.5"),
)


def _live_def14a_period_ends(conn: psycopg.Connection[tuple]) -> list[tuple[str, date]]:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT holder_name, period_end FROM ownership_def14a_observations
            WHERE instrument_id = %s AND source_document_id = %s AND known_to IS NULL
            ORDER BY holder_name
            """,
            (_IID, _ACCESSION),
        )
        return [(str(r[0]), r[1]) for r in cur.fetchall()]


def _live_esop_period_ends(conn: psycopg.Connection[tuple]) -> list[date]:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT period_end FROM ownership_esop_observations
            WHERE instrument_id = %s AND source_document_id = %s AND known_to IS NULL
            """,
            (_IID, _ACCESSION),
        )
        return [r[0] for r in cur.fetchall()]


class TestWriterFallback:
    def test_as_of_less_observations_take_filing_date(
        self,
        ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
    ) -> None:
        conn = ebull_test_conn
        _seed_instrument(conn)
        _seed_filing_event(conn)
        _record_def14a_observations_for_filing(
            conn, instrument_id=_IID, accession_number=_ACCESSION, as_of_date=None, holders=_HOLDERS
        )
        assert _live_def14a_period_ends(conn) == [
            ("Jane Smith", _FILING_DATE),
            ("Vanguard Group, Inc.", _FILING_DATE),
        ]

    def test_rewash_keeps_the_same_period_end(
        self,
        ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
    ) -> None:
        conn = ebull_test_conn
        _seed_instrument(conn)
        _seed_filing_event(conn)
        for _ in range(2):
            _record_def14a_observations_for_filing(
                conn, instrument_id=_IID, accession_number=_ACCESSION, as_of_date=None, holders=_HOLDERS
            )
        # One live row per holder, still dated to the filing.
        assert _live_def14a_period_ends(conn) == [
            ("Jane Smith", _FILING_DATE),
            ("Vanguard Group, Inc.", _FILING_DATE),
        ]

    def test_as_of_less_esop_observation_takes_filing_date(
        self,
        ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
    ) -> None:
        conn = ebull_test_conn
        _seed_instrument(conn)
        _seed_filing_event(conn)
        _record_esop_observations_for_filing(
            conn, instrument_id=_IID, accession_number=_ACCESSION, as_of_date=None, holders=[_ESOP_HOLDER]
        )
        assert _live_esop_period_ends(conn) == [_FILING_DATE]

    def test_parsed_as_of_date_wins_over_filing_date(
        self,
        ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
    ) -> None:
        conn = ebull_test_conn
        _seed_instrument(conn)
        _seed_filing_event(conn)
        as_of = date(2025, 3, 1)
        _record_def14a_observations_for_filing(
            conn, instrument_id=_IID, accession_number=_ACCESSION, as_of_date=as_of, holders=_HOLDERS
        )
        assert {pe for _, pe in _live_def14a_period_ends(conn)} == {as_of}

    def test_no_filing_event_falls_back_to_fetch_date(
        self,
        ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
    ) -> None:
        conn = ebull_test_conn
        _seed_instrument(conn)
        before = datetime.now(tz=UTC).date()
        _record_def14a_observations_for_filing(
            conn, instrument_id=_IID, accession_number=_ACCESSION, as_of_date=None, holders=_HOLDERS
        )
        after = datetime.now(tz=UTC).date()
        assert all(before <= pe <= after for _, pe in _live_def14a_period_ends(conn))


class TestLegacySyncFallback:
    def test_sync_def14a_as_of_less_row_takes_filing_date(
        self,
        ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
    ) -> None:
        conn = ebull_test_conn
        _seed_instrument(conn)
        _seed_filing_event(conn)
        conn.execute(
            """
            INSERT INTO def14a_beneficial_holdings (
                instrument_id, accession_number, issuer_cik, holder_name,
                holder_role, shares, percent_of_class, as_of_date
            ) VALUES (%s, %s, '0001234567', 'Jane Smith', 'director', 250000, 1.0, NULL)
            """,
            (_IID, _ACCESSION),
        )
        sync_def14a(conn)
        assert _live_def14a_period_ends(conn) == [("Jane Smith", _FILING_DATE)]
