"""#2126 — prerequisites for ``enable_filings_fetch_dedupe``.

* Document fetchers read ``sec_filing_manifest.primary_document_url``, not
  ``filing_events.primary_document_url`` (master-index rows carry only the
  generic ``-index.htm`` landing page there).
* A seed CIK's master-index entries reach ``filing_events``.
"""

from __future__ import annotations

from typing import cast

import psycopg
import pytest

from app.providers.implementations.sec_edgar import SecFilingsProvider
from app.providers.implementations.sec_fundamentals import SecFundamentalsProvider
from app.services.business_summary import ingest_business_summaries
from app.services.fundamentals import RefreshPlan, execute_refresh
from tests.fixtures.ebull_test_db import ebull_test_conn
from tests.fixtures.ebull_test_db import test_db_available as _test_db_available
from tests.fixtures.manifest_mirror import mirror_filing_events_manifest
from tests.test_business_summary_ingest import _ITEM_1_HTML, _seed_instrument, _StubFetcher
from tests.test_sec_incremental_executor import (
    StubFilingsProvider,
    StubFundamentalsProvider,
    _mk_entry,
    _sample_fact,
    _submissions_with_top,
)
from tests.test_sec_incremental_executor import _seed_instrument as _seed_cik_instrument

__all__ = ["ebull_test_conn"]

pytestmark = pytest.mark.skipif(not _test_db_available(), reason="ebull_test DB unavailable")

_ACC = "0000066740-26-000009"
_INDEX_URL = "https://www.sec.gov/Archives/edgar/data/66740/000006674026000009/0000066740-26-000009-index.htm"
_DOC_URL = "https://www.sec.gov/Archives/edgar/data/66740/000006674026000009/mmm-20251231.htm"


def test_business_summary_fetches_the_manifest_url_not_the_filing_events_url(
    ebull_test_conn: psycopg.Connection[tuple],
) -> None:
    iid = _seed_instrument(ebull_test_conn)
    # Master-index shape: filing_events holds only the landing page.
    ebull_test_conn.execute(
        "INSERT INTO filing_events (instrument_id, filing_date, filing_type, provider, provider_filing_id, "
        "primary_document_url) VALUES (%s, '2026-02-15', '10-K', 'sec', %s, %s)",
        (iid, _ACC, _INDEX_URL),
    )
    mirror_filing_events_manifest(ebull_test_conn)
    ebull_test_conn.execute(
        "UPDATE sec_filing_manifest SET primary_document_url = %s WHERE accession_number = %s", (_DOC_URL, _ACC)
    )
    ebull_test_conn.commit()
    fetcher = _StubFetcher({_DOC_URL: _ITEM_1_HTML})

    result = ingest_business_summaries(ebull_test_conn, cast("object", fetcher))  # type: ignore[arg-type]

    assert result.rows_inserted == 1
    assert _INDEX_URL not in fetcher.calls


def test_business_summary_skips_a_filing_with_no_manifest_row(ebull_test_conn: psycopg.Connection[tuple]) -> None:
    iid = _seed_instrument(ebull_test_conn)
    ebull_test_conn.execute(
        "INSERT INTO filing_events (instrument_id, filing_date, filing_type, provider, provider_filing_id, "
        "primary_document_url) VALUES (%s, '2026-02-15', '10-K', 'sec', %s, %s)",
        (iid, _ACC, _INDEX_URL),
    )
    ebull_test_conn.commit()
    fetcher = _StubFetcher({_INDEX_URL: _ITEM_1_HTML})

    result = ingest_business_summaries(ebull_test_conn, cast("object", fetcher))  # type: ignore[arg-type]

    assert result.filings_scanned == 0
    assert fetcher.calls == []


def test_seed_cik_master_index_entries_reach_filing_events(ebull_test_conn: psycopg.Connection[tuple]) -> None:
    _seed_cik_instrument(ebull_test_conn, instrument_id=1, symbol="TEST", cik="0000320193")
    plan = RefreshPlan(
        seeds=["0000320193"],
        new_filings_by_cik={"0000320193": [_mk_entry("0000320193-26-000042", "10-Q")]},
    )
    filings = StubFilingsProvider(submissions_by_cik={"0000320193": _submissions_with_top("0000320193-26-000042")})
    fundamentals = StubFundamentalsProvider(facts_by_cik={"0000320193": [_sample_fact("0000320193-26-000042")]})

    outcome = execute_refresh(
        ebull_test_conn,
        filings_provider=cast(SecFilingsProvider, filings),
        fundamentals_provider=cast(SecFundamentalsProvider, fundamentals),
        plan=plan,
    )

    assert outcome.seeded == 1
    rows = ebull_test_conn.execute(
        "SELECT filing_type FROM filing_events WHERE instrument_id = 1 AND provider_filing_id = %s",
        ("0000320193-26-000042",),
    ).fetchall()
    assert rows == [("10-Q",)]
