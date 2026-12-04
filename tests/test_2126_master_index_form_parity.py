"""#2126 — form-coverage parity gate for ``enable_filings_fetch_dedupe``.

Flipping the flag drops ``refresh_filings`` (``SEC_INGEST_KEEP_FORMS``)
from ``daily_research_refresh``; ``daily_financial_facts`` then owns
``filing_events`` via ``_upsert_filing_from_master_index``. That writer
must therefore accept every form the dropped path kept.
"""

from __future__ import annotations

from datetime import date
from unittest.mock import MagicMock

import pytest

from app.providers.implementations.sec_edgar import MasterIndexEntry
from app.services.filings import SEC_INGEST_KEEP_FORMS
from app.services.fundamentals import _upsert_filing_from_master_index


@pytest.mark.parametrize("form", sorted(SEC_INGEST_KEEP_FORMS))
def test_master_index_upsert_keeps_every_ingest_form(form: str) -> None:
    conn = MagicMock()
    entry = MasterIndexEntry(
        cik="0000320193",
        company_name="Example Co",
        form_type=form,
        date_filed=date.today().isoformat(),
        accession_number="0000320193-26-000042",
    )
    _upsert_filing_from_master_index(conn, instrument_id=1, entry=entry, symbol="EX")
    assert conn.execute.call_count == 1
    assert conn.execute.call_args.args[1]["filing_type"] == form
