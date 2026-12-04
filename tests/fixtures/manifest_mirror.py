"""#2126 — document fetchers read ``sec_filing_manifest.primary_document_url``.

Tests that seed ``filing_events`` with a document URL call this so the same
accession also carries that URL on the manifest, as the live manifest worker
leaves it.
"""

from __future__ import annotations

from typing import Any

import psycopg

from app.services.sec_manifest import map_form_to_source


def mirror_filing_events_manifest(conn: psycopg.Connection[Any], accession: str | None = None) -> None:
    """Upsert a ``parsed`` manifest row (so no worker picks it up) for each SEC filing_events row with a URL."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT DISTINCT ON (fe.provider_filing_id)
                   fe.provider_filing_id, fe.filing_type, fe.instrument_id, fe.filing_date,
                   fe.primary_document_url
              FROM filing_events fe
             WHERE fe.provider = 'sec' AND fe.primary_document_url IS NOT NULL
               AND (%s::text IS NULL OR fe.provider_filing_id = %s)
             ORDER BY fe.provider_filing_id, fe.instrument_id
            """,
            (accession, accession),
        )
        rows = cur.fetchall()
        for acc, form, instrument_id, filing_date, url in rows:
            source = map_form_to_source(form)
            if source is None:
                continue
            cur.execute(
                """
                INSERT INTO sec_filing_manifest (
                    accession_number, cik, form, source, subject_type, subject_id,
                    instrument_id, filed_at, filing_date, primary_document_url, ingest_status
                )
                VALUES (%s, '0000000001', %s, %s, 'issuer', %s, %s, %s::date, %s, %s, 'parsed')
                ON CONFLICT (accession_number) DO UPDATE
                    SET primary_document_url = EXCLUDED.primary_document_url
                """,
                (acc, form, source, str(instrument_id), instrument_id, filing_date, filing_date, url),
            )
