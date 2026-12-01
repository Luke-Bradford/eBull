"""#3869: ``sec_filing_manifest.filing_date`` against the real schema. Pure tests: ``test_3869_filing_date.py``."""

from __future__ import annotations

from datetime import UTC, date, datetime

import psycopg
import pytest

from app.jobs.sec_atom_fast_lane import ResolvedSubject
from app.jobs.sec_daily_index_reconcile import run_daily_index_reconcile
from app.services.sec_manifest import get_manifest_row, record_manifest_entry
from app.services.strategy_shock_mechanism import load_material_sec_catalysts
from scripts.backfill_3869_filing_date import apply_filing_dates, dated_accessions
from tests.fixtures.ebull_test_db import ebull_test_conn  # noqa: F401

pytestmark = pytest.mark.integration

_IID = 3_869_001
_CIK = "0000386901"


def _seed(conn: psycopg.Connection[tuple]) -> None:
    conn.execute(
        """
        INSERT INTO instruments (instrument_id, symbol, company_name, exchange, currency, is_tradable)
        VALUES (%s, 'FD3869', 'Filing date fixture', 'NASDAQ', 'USD', TRUE)
        """,
        (_IID,),
    )


def _record(conn: psycopg.Connection[tuple], accession: str, *, filed_at: datetime, filing_date: date | None) -> None:
    record_manifest_entry(
        conn,
        accession,
        cik=_CIK,
        form="8-K",
        source="sec_8k",
        subject_type="issuer",
        subject_id=str(_IID),
        instrument_id=_IID,
        filed_at=filed_at,
        filing_date=filing_date,
    )


def test_migration_adds_a_nullable_date_column(ebull_test_conn: psycopg.Connection[tuple]) -> None:  # noqa: F811
    row = ebull_test_conn.execute(
        """
        SELECT data_type, is_nullable FROM information_schema.columns
         WHERE table_name = 'sec_filing_manifest' AND column_name = 'filing_date'
        """
    ).fetchone()
    assert row == ("date", "YES")


def test_rediscovery_without_a_date_keeps_the_stored_filing_date(
    ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
) -> None:
    conn = ebull_test_conn
    _seed(conn)
    _record(conn, "0000386901-26-000001", filed_at=datetime(2026, 11, 30, tzinfo=UTC), filing_date=date(2026, 11, 30))
    # An Atom rediscovery: an instant, no date. filed_at stays last-writer-wins; filing_date is kept.
    instant = datetime(2026, 12, 1, 2, 56, 15, tzinfo=UTC)
    _record(conn, "0000386901-26-000001", filed_at=instant, filing_date=None)
    row = get_manifest_row(conn, "0000386901-26-000001")
    assert row is not None
    assert row.filing_date == date(2026, 11, 30)
    assert row.filed_at == instant


def test_read_back_maps_filing_date_and_the_columns_after_it_by_name(
    ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
) -> None:
    # filing_date sits mid-SELECT but last in ManifestRow; the dict_row mapping must keep every later column in place.
    conn = ebull_test_conn
    _seed(conn)
    url = "https://www.sec.gov/Archives/edgar/data/386901/000038690126000002/x.htm"
    _record(conn, "0000386901-26-000001", filed_at=datetime(2026, 11, 27, tzinfo=UTC), filing_date=date(2026, 11, 27))
    record_manifest_entry(
        conn,
        "0000386901-26-000002",
        cik=_CIK,
        form="8-K/A",
        source="sec_8k",
        subject_type="issuer",
        subject_id=str(_IID),
        instrument_id=_IID,
        filed_at=datetime(2026, 11, 30, tzinfo=UTC),
        primary_document_url=url,
        is_amendment=True,
        amends_accession="0000386901-26-000001",
        filing_date=date(2026, 11, 30),
    )
    row = get_manifest_row(conn, "0000386901-26-000002")
    assert row is not None
    assert row.filing_date == date(2026, 11, 30)
    assert row.accepted_at is None
    assert row.primary_document_url == url
    assert row.is_amendment is True
    assert row.amends_accession == "0000386901-26-000001"
    assert row.ingest_status == "pending"


def test_daily_index_reconcile_writes_the_index_date(ebull_test_conn: psycopg.Connection[tuple]) -> None:  # noqa: F811
    conn = ebull_test_conn
    _seed(conn)
    body = (
        b"CIK|Company Name|Form Type|Date Filed|Filename\n----------\n"
        b"386901|Filing date fixture|8-K|20261130|edgar/data/386901/0000386901-26-000002.txt\n"
    )

    def _resolver(_conn: object, cik: str) -> ResolvedSubject | None:
        return ResolvedSubject(subject_type="issuer", subject_id=str(_IID), instrument_id=_IID) if cik == _CIK else None

    run_daily_index_reconcile(
        conn, http_get=lambda _url, _headers: (200, body), when=date(2026, 11, 30), subject_resolver=_resolver
    )
    row = get_manifest_row(conn, "0000386901-26-000002")
    assert row is not None
    assert row.filing_date == date(2026, 11, 30)


def test_backfill_writes_only_null_filing_dates_and_no_other_column(
    ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
) -> None:
    conn = ebull_test_conn
    _seed(conn)
    _record(conn, "0000386901-26-000003", filed_at=datetime(2026, 11, 13, 2, 56, tzinfo=UTC), filing_date=None)
    _record(conn, "0000386901-26-000004", filed_at=datetime(2026, 11, 2, tzinfo=UTC), filing_date=date(2026, 11, 2))
    before = conn.execute(
        "SELECT accession_number, filed_at, updated_at FROM sec_filing_manifest WHERE instrument_id = %s ORDER BY 1",
        (_IID,),
    ).fetchall()

    dated, conflicts = dated_accessions(
        [
            ("0000386901-26-000003", date(2026, 11, 12)),
            ("0000386901-26-000003", date(2026, 11, 12)),  # the same filing listed under a second CIK
            ("0000386901-26-000004", date(2026, 11, 3)),  # already dated: left alone
            ("0000386901-26-000009", None),  # an unparsed index date is not a filing date
        ]
    )
    assert conflicts == set()
    assert apply_filing_dates(conn, dated) == 1

    after = dict(
        conn.execute(
            "SELECT accession_number, filing_date FROM sec_filing_manifest WHERE instrument_id = %s", (_IID,)
        ).fetchall()
    )
    assert after == {"0000386901-26-000003": date(2026, 11, 12), "0000386901-26-000004": date(2026, 11, 2)}
    assert [r[:2] for r in before] == [
        r[:2]
        for r in conn.execute(
            "SELECT accession_number, filed_at FROM sec_filing_manifest WHERE instrument_id = %s ORDER BY 1", (_IID,)
        ).fetchall()
    ]


def test_dated_accessions_drops_an_accession_dated_two_ways() -> None:
    dated, conflicts = dated_accessions([("a", date(2026, 1, 2)), ("a", date(2026, 1, 3)), ("b", date(2026, 1, 2))])
    assert dated == {"b": date(2026, 1, 2)}
    assert conflicts == {"a"}


def test_shock_prefilter_keeps_an_event_accepted_before_decision_but_filed_at_after(
    ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
) -> None:
    conn = ebull_test_conn
    _seed(conn)
    # #3714 measured submissions-JSON acceptance values 4-5 h late; here filed_at is the late value, after the
    # decision, while the header acceptance is before it.
    conn.execute("SELECT set_config('ebull.acceptance_writer', 'header', true)")
    conn.execute(
        """
        INSERT INTO sec_filing_manifest (
          accession_number, cik, form, source, subject_type, subject_id, instrument_id,
          filed_at, accepted_at, filing_date
        ) VALUES
          ('0000386901-26-000005', %(cik)s, '10-Q', 'sec_10q', 'issuer', %(sid)s, %(iid)s,
           '2026-08-10T18:00:00Z', '2026-08-10T14:00:00Z', '2026-08-10'),
          ('0000386901-26-000006', %(cik)s, '10-Q', 'sec_10q', 'issuer', %(sid)s, %(iid)s,
           '2026-08-07T02:56:00Z', NULL, '2026-08-06')
        """,
        {"cik": _CIK, "sid": str(_IID), "iid": _IID},
    )
    catalysts = load_material_sec_catalysts(
        conn,
        instrument_id=_IID,
        event_window_start=datetime(2026, 8, 10, 13, 30, tzinfo=UTC),
        decision_at=datetime(2026, 8, 10, 15, 0, tzinfo=UTC),
    )
    # 000006 is dated Thursday 2026-08-06 (accepted 22:56 ET, Friday in UTC): known at Friday's open, before the
    # window. The v1 rule read Friday's UTC date and put it at Monday 13:30 UTC, inside the window.
    assert [(c.accession_number, c.knowledge_at) for c in catalysts] == [
        ("0000386901-26-000005", datetime(2026, 8, 10, 14, 0, tzinfo=UTC)),
    ]
