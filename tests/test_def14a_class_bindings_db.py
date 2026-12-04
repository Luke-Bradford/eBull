"""#2351 M3 — class-grain bindings against the real schema: ledger, views, line store."""

from __future__ import annotations

import hashlib
from datetime import date

import psycopg
import pytest

from app.services.def14a_class_bindings import run_class_bindings
from app.services.def14a_recipients import run_recipient_suppressions
from app.services.ownership_observations import refresh_def14a_current
from tests.fixtures.ebull_test_db import ebull_test_conn  # noqa: F401 — fixture re-export
from tests.fixtures.manifest_mirror import mirror_filing_events_manifest
from tests.test_def14a_recipients import cover_xml

pytestmark = pytest.mark.integration

CIK = "0001326801"
PROXY = "0001326801-25-000040"
COVER = "0001326801-25-000010"
COVER_URL = "https://www.sec.gov/Archives/edgar/data/1326801/000132680125000010/x-20241231.htm"
PROXY_URL = "https://www.sec.gov/Archives/edgar/data/1326801/000132680125000040/proxy.htm"
HOLDER = "Mark Founder"

BODY = """<html><body><p>Security Ownership of Certain Beneficial Owners and Management</p>
<table>
<tr><td>Name of Beneficial Owner</td><td colspan="2">Class A</td><td colspan="2">Class B</td></tr>
<tr><td>Name of Beneficial Owner</td><td>Shares</td><td>%</td><td>Shares</td><td>%</td></tr>
<tr><td>Mark Founder</td><td>141,000</td><td>*</td><td>342,606,985</td><td>99.8</td></tr>
<tr><td>Susan Officer</td><td>125,163</td><td>*</td><td>&#8212;</td><td>&#8212;</td></tr>
</table></body></html>"""
PAIRS = [("Class A Common Stock", "XA"), ("Class B Common Stock", "XB")]


def _seed(conn: psycopg.Connection[tuple], *, legacy_shares: int = 342606985) -> None:
    """Two sibling classes; the legacy row stores the holder's Class B count on both."""
    for iid, symbol in ((1, "XA"), (2, "XB")):
        conn.execute(
            "INSERT INTO instruments (instrument_id, symbol, company_name, exchange, currency, is_tradable)"
            " VALUES (%s, %s, 'Issuer', '4', 'USD', TRUE)",
            (iid, symbol),
        )
        conn.execute(
            "INSERT INTO external_identifiers (instrument_id, provider, identifier_type, identifier_value, is_primary)"
            " VALUES (%s, 'sec', 'cik', %s, TRUE)",
            (iid, CIK),
        )
        conn.execute(
            """
            INSERT INTO def14a_beneficial_holdings (
                instrument_id, accession_number, issuer_cik, holder_name, holder_role,
                shares, percent_of_class, as_of_date)
            VALUES (%s, %s, %s, %s, 'director', %s, 99.8, '2025-03-01')
            """,
            (iid, PROXY, CIK, HOLDER, legacy_shares),
        )
        conn.execute(
            """
            INSERT INTO ownership_def14a_observations (
                instrument_id, holder_name, holder_role, ownership_nature, source, source_document_id,
                source_accession, filed_at, period_end, known_from, ingest_run_id, shares, percent_of_class)
            VALUES (%s, %s, 'director', 'beneficial', 'def14a', %s, %s, '2025-04-01', '2025-03-01',
                    '2025-04-01', gen_random_uuid(), %s, 99.8)
            """,
            (iid, HOLDER, PROXY, PROXY, legacy_shares),
        )
    for iid, form, acc, filed, url in (
        (1, "DEF 14A", PROXY, date(2025, 4, 1), PROXY_URL),
        (1, "10-K", COVER, date(2025, 2, 19), COVER_URL),
    ):
        conn.execute(
            "INSERT INTO filing_events (instrument_id, filing_date, filing_type, provider, provider_filing_id,"
            " primary_document_url) VALUES (%s, %s, %s, 'sec', %s, %s)",
            (iid, filed, form, acc, url),
        )
    mirror_filing_events_manifest(conn)
    conn.execute(
        "INSERT INTO filing_raw_documents (accession_number, document_kind, payload, source_url)"
        " VALUES (%s, 'def14a_body', %s, %s)",
        (PROXY, BODY, PROXY_URL),
    )
    for iid in (1, 2):
        refresh_def14a_current(conn, instrument_id=iid)


def _fetch(url: str) -> str | None:
    return cover_xml(PAIRS, cik=CIK) if "000132680125000010" in url else None


def _run(conn: psycopg.Connection[tuple], fetch=_fetch):  # type: ignore[no-untyped-def]
    report = run_recipient_suppressions(conn, fetch)
    return run_class_bindings(conn, fetch, report.desired)  # type: ignore[arg-type]


def _shown(conn: psycopg.Connection[tuple]) -> dict[tuple[int, str], tuple[object, object]]:
    return {
        (int(r[0]), str(r[1])): (r[2], r[3])
        for r in conn.execute(
            "SELECT instrument_id, holder_name, shares, percent_of_class FROM def14a_beneficial_holdings_attributed"
        )
    }


def test_each_sibling_shows_its_own_class_and_none_shows_anothers(
    ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
) -> None:
    conn = ebull_test_conn
    conn.autocommit = True
    _seed(conn)

    report = _run(conn)
    assert report.inserted == 1 and not report.instruments_failed, report

    shown = _shown(conn)
    # XB (Class B) keeps the figure; XA (Class A) shows Class A's, with no percent.
    assert shown[(2, HOLDER)][0] == 342606985 and shown[(2, HOLDER)][1] is not None
    assert shown[(1, HOLDER)][0] == 141000 and shown[(1, HOLDER)][1] is None
    obs = {
        int(i): (s, p)
        for i, s, p in conn.execute(
            "SELECT instrument_id, shares, percent_of_class FROM ownership_def14a_observations_attributed"
        )
    }
    assert obs[1][0] == 141000 and obs[1][1] is None and obs[2][0] == 342606985
    current = dict(conn.execute("SELECT instrument_id, shares FROM ownership_def14a_current").fetchall())
    assert current[1] == 141000 and current[2] == 342606985

    # The line store holds both classes' lines of the holder, entity-level.
    assert conn.execute(
        "SELECT count(*) FROM def14a_item403_class_lines WHERE holder_name = %s", (HOLDER,)
    ).fetchone() == (2,)


def test_rerun_is_idempotent_and_an_unreadable_body_keeps_bindings(
    ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
) -> None:
    conn = ebull_test_conn
    conn.autocommit = True
    _seed(conn)
    _run(conn)
    again = _run(conn)
    assert again.inserted == again.updated == again.deleted == 0

    # Swept body whose re-fetch fails: the accession is unavailable, bindings stay.
    digest = hashlib.sha256(BODY.encode()).hexdigest()
    conn.execute("DELETE FROM def14a_class_line_bodies")
    conn.execute(
        "UPDATE filing_raw_documents SET payload = NULL, payload_sha256 = %s, payload_swept_at = now()", (digest,)
    )

    def boom(url: str) -> str | None:
        if "proxy" in url:
            raise RuntimeError("down")
        return _fetch(url)

    kept = _run(conn, boom)
    assert kept.accessions_unavailable == 1 and kept.deleted == 0
    assert _shown(conn)[(1, HOLDER)][0] == 141000


def test_a_binding_no_longer_desired_is_deleted(
    ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
) -> None:
    conn = ebull_test_conn
    conn.autocommit = True
    _seed(conn)
    _run(conn)
    # The legacy figure becomes Class A's own count: the row is confirmed, so no binding.
    conn.execute("UPDATE def14a_beneficial_holdings SET shares = 141000 WHERE instrument_id = 1")
    report = _run(conn)
    assert report.deleted == 1
    assert _shown(conn)[(1, HOLDER)][0] == 141000


def test_attributed_views_keep_the_table_column_lists(
    ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
) -> None:
    conn = ebull_test_conn
    for view, table in (
        ("def14a_beneficial_holdings_attributed", "def14a_beneficial_holdings"),
        ("ownership_def14a_observations_attributed", "ownership_def14a_observations"),
    ):
        cols = {
            name: [
                r[0]
                for r in conn.execute(
                    "SELECT column_name FROM information_schema.columns"
                    " WHERE table_schema = current_schema() AND table_name = %s ORDER BY ordinal_position",
                    (name,),
                )
            ]
            for name in (view, table)
        }
        assert cols[view] == cols[table]


def test_a_slice_3_suppression_without_a_binding_still_hides_the_row(
    ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
) -> None:
    """The rebind override must not un-hide a row that has no binding (NULL-safe join)."""
    conn = ebull_test_conn
    conn.autocommit = True
    _seed(conn)
    run_recipient_suppressions(conn, _fetch)
    assert conn.execute("SELECT count(*) FROM def14a_recipient_suppressions").fetchone() == (1,)
    assert conn.execute("SELECT count(*) FROM def14a_class_bindings").fetchone() == (0,)
    assert (1, HOLDER) not in _shown(conn)
    assert conn.execute(
        "SELECT count(*) FROM ownership_def14a_observations_attributed WHERE instrument_id = 1"
    ).fetchone() == (0,)
