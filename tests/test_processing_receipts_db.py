"""DB tests for #2774 processing receipts and receipt-gated compaction.

Spec: docs/specs/etl/2026-11-27-2774-process-then-compact.md.

The new SQL mechanisms: the current-receipt lookup, receipt issue (idempotent,
version-selective), the per-row compare-and-null with a re-derived digest, and
the manifest flip once no live body remains.
"""

from __future__ import annotations

import hashlib
from datetime import UTC, date, datetime
from decimal import Decimal
from uuid import uuid4

import psycopg
import pytest

from app.services import processing_receipts as pr
from app.services.ownership_observations import record_institution_observation
from app.services.raw_payload_retention import RawPayloadIntegrityError, rehydrate_raw_document
from tests.fixtures.ebull_test_db import ebull_test_conn, test_database_url  # noqa: F401

_BODY = "<informationTable><infoTable><cusip>RCPT00001</cusip></infoTable></informationTable>"
_FILER_CIK = "0000277400"
_IID = 2_774_001
_CONTRACT = pr.EXTRACTION_CONTRACTS["infotable_13f"]


def _sha(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _url(accession: str) -> str:
    return f"https://www.sec.gov/Archives/edgar/data/277400/{accession.replace('-', '')}/infotable.xml"


def _seed_filer_and_instrument(conn: psycopg.Connection[tuple]) -> int:
    conn.execute(
        """
        INSERT INTO instruments (instrument_id, symbol, company_name, is_tradable)
        VALUES (%s, 'RCPT', 'Receipt test', TRUE) ON CONFLICT (instrument_id) DO NOTHING
        """,
        (_IID,),
    )
    conn.execute(
        "INSERT INTO institutional_filers (cik, name) VALUES (%s, 'Receipt Filer') ON CONFLICT (cik) DO NOTHING",
        (_FILER_CIK,),
    )
    row = conn.execute("SELECT filer_id FROM institutional_filers WHERE cik = %s", (_FILER_CIK,)).fetchone()
    assert row is not None
    return int(row[0])


def _seed_13f(
    conn: psycopg.Connection[tuple],
    accession: str,
    *,
    status: str = "success",
    parser_version: str | None = None,
    body: str = _BODY,
    manifest: bool = True,
) -> None:
    """One processed 13F accession: live raw body, one holding, one observation,
    an ingest-log row, and (optionally) a manifest row."""
    filer_id = _seed_filer_and_instrument(conn)
    conn.execute(
        """
        INSERT INTO filing_raw_documents (accession_number, document_kind, payload, parser_version, source_url)
        VALUES (%s, 'infotable_13f', %s, %s, %s)
        """,
        (accession, body, parser_version or _CONTRACT.parser_version, _url(accession)),
    )
    conn.execute(
        """
        INSERT INTO institutional_holdings (
            filer_id, instrument_id, accession_number, period_of_report,
            shares, market_value_usd, voting_authority, filed_at
        ) VALUES (%s, %s, %s, '2026-09-30', 100, 1000, 'SOLE', '2026-11-01')
        """,
        (filer_id, _IID, accession),
    )
    record_institution_observation(
        conn,
        instrument_id=_IID,
        filer_cik=_FILER_CIK,
        filer_name="Receipt Filer",
        filer_type=None,
        ownership_nature="economic",
        source="13f",
        source_document_id=accession,
        source_accession=accession,
        source_field=None,
        source_url=None,
        filed_at=datetime(2026, 11, 1, tzinfo=UTC),
        period_start=None,
        period_end=date(2026, 9, 30),
        ingest_run_id=uuid4(),
        shares=Decimal("100"),
        market_value_usd=Decimal("1000"),
        voting_authority="SOLE",
        exposure_kind="EQUITY",
    )
    conn.execute(
        """
        INSERT INTO institutional_holdings_ingest_log
            (accession_number, filer_cik, period_of_report, status, holdings_inserted, holdings_skipped)
        VALUES (%s, %s, '2026-09-30', %s, 1, %s)
        """,
        (accession, _FILER_CIK, status, 0 if status == "success" else 3),
    )
    if manifest:
        conn.execute(
            """
            INSERT INTO sec_filing_manifest
                (accession_number, cik, form, source, subject_type, subject_id,
                 instrument_id, filed_at, ingest_status, raw_status)
            VALUES (%s, %s, '13F-HR', 'sec_13f_hr', 'institutional_filer', %s, NULL,
                    TIMESTAMPTZ '2026-11-01 00:00:00+00', 'parsed', 'stored')
            """,
            (accession, _FILER_CIK, _FILER_CIK),
        )
    conn.commit()


def _payload(conn: psycopg.Connection[tuple], accession: str) -> tuple[str | None, str | None, datetime | None]:
    row = conn.execute(
        """
        SELECT payload, payload_sha256, payload_swept_at FROM filing_raw_documents
        WHERE accession_number = %s AND document_kind = 'infotable_13f'
        """,
        (accession,),
    ).fetchone()
    assert row is not None
    return row[0], row[1], row[2]


def _receipts(conn: psycopg.Connection[tuple], accession: str) -> int:
    row = conn.execute(
        "SELECT COUNT(*) FROM filing_processing_receipts WHERE accession_number = %s", (accession,)
    ).fetchone()
    assert row is not None
    return int(row[0])


def _admit(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pr, "COMPACTION_ADMITTED_KINDS", frozenset({"infotable_13f"}))


def _issue(after: str = "") -> pr.IssueSummary:
    return pr.issue_receipts(document_kind="infotable_13f", database_url=test_database_url(), after=after)


def _compact(*, execute: bool, max_rows: int = 5000) -> pr.CompactionSummary:
    return pr.compact_payloads(
        document_kind="infotable_13f", execute=execute, database_url=test_database_url(), max_rows=max_rows
    )


def test_compactable_requires_one_current_completed_receipt(
    ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ebull_test_conn
    _seed_13f(conn, "0000277400-26-000001")
    _admit(monkeypatch)

    summary = _issue()
    assert summary.outcomes == {"issued_completed": 1}
    current = pr.read_current_receipt(conn, accession_number="0000277400-26-000001", document_kind="infotable_13f")
    assert current is not None
    assert (current.state, current.payload_sha256, current.contract_version) == (
        "completed",
        _sha(_BODY),
        _CONTRACT.version,
    )
    assert current.output_census == {"institutional_holdings": 1, "ownership_institutions_observations": 1}

    result = _compact(execute=True)
    assert result.outcomes == {"compacted": 1}
    payload, sha, swept_at = _payload(conn, "0000277400-26-000001")
    assert (payload, sha) == (None, _sha(_BODY))
    assert swept_at is not None
    raw_status = conn.execute(
        "SELECT raw_status FROM sec_filing_manifest WHERE accession_number = '0000277400-26-000001'"
    ).fetchone()
    assert raw_status == ("compacted",)
    # Still exactly one receipt, and it now classifies as compacted.
    assert _receipts(conn, "0000277400-26-000001") == 1
    assert pr.classify(latest=current, payload_sha256=sha, swept=True, contract_version=_CONTRACT.version) == (
        "compacted"
    )
    # A second pass finds nothing to do.
    assert _compact(execute=True).outcomes == {}


def _seed_13f_empty_extraction(conn: psycopg.Connection[tuple], accession: str, body: str) -> None:
    """An accession ingest logged as ``success`` with no holdings written."""
    conn.execute(
        """
        INSERT INTO filing_raw_documents (accession_number, document_kind, payload, parser_version, source_url)
        VALUES (%s, 'infotable_13f', %s, %s, %s)
        """,
        (accession, body, _CONTRACT.parser_version, _url(accession)),
    )
    conn.execute(
        """
        INSERT INTO institutional_holdings_ingest_log
            (accession_number, filer_cik, period_of_report, status, holdings_inserted, holdings_skipped)
        VALUES (%s, %s, '2026-09-30', 'success', 0, 0)
        """,
        (accession, _FILER_CIK),
    )
    conn.commit()


def test_empty_extraction_from_a_body_with_rows_is_failed_and_kept(
    ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The 13F parser can return no rows for a body that has them, and ingest
    logs that as success with 0 inserted. The census agrees with the log (0 = 0),
    so only the body's own row count shows the loss: such a body must stay."""
    conn = ebull_test_conn
    prefixed = (
        '<ns1:informationTable xmlns:ns1="http://www.sec.gov/edgar/document/thirteenf/informationtable">'
        "<ns1:infoTable><ns1:cusip>RCPT00002</ns1:cusip></ns1:infoTable></ns1:informationTable>"
    )
    _seed_13f_empty_extraction(conn, "0000277400-26-000031", prefixed)
    _seed_13f_empty_extraction(conn, "0000277400-26-000032", "<informationTable></informationTable>")
    _admit(monkeypatch)

    assert _issue().outcomes == {"issued_failed": 1, "issued_completed": 1}
    lost = pr.read_current_receipt(conn, accession_number="0000277400-26-000031", document_kind="infotable_13f")
    assert lost is not None and lost.state == "failed"
    assert lost.detail is not None and "1 infoTable" in lost.detail

    assert _compact(execute=True).outcomes == {"compacted": 1}
    assert _payload(conn, "0000277400-26-000031")[0] == prefixed
    assert _payload(conn, "0000277400-26-000032")[0] is None


def test_swept_body_with_no_holdings_is_not_completed(
    ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
) -> None:
    """A swept body with 0 holdings: its rows cannot be counted, so the empty
    extraction cannot be shown to be right. It must not get a completed receipt."""
    conn = ebull_test_conn
    accession = "0000277400-26-000033"
    conn.execute(
        """
        INSERT INTO filing_raw_documents
            (accession_number, document_kind, payload, payload_sha256, payload_swept_at, parser_version, source_url)
        VALUES (%s, 'infotable_13f', NULL, %s, NOW(), %s, %s)
        """,
        (accession, _sha(_BODY), _CONTRACT.parser_version, _url(accession)),
    )
    conn.execute(
        """
        INSERT INTO institutional_holdings_ingest_log
            (accession_number, filer_cik, period_of_report, status, holdings_inserted, holdings_skipped)
        VALUES (%s, %s, '2026-09-30', 'success', 0, 0)
        """,
        (accession, _FILER_CIK),
    )
    conn.commit()

    assert _issue().outcomes == {"issued_failed": 1}
    receipt = pr.read_current_receipt(conn, accession_number=accession, document_kind="infotable_13f")
    assert receipt is not None and receipt.state == "failed"
    assert receipt.detail is not None and "swept" in receipt.detail


def test_one_erroring_row_does_not_stop_the_batch(
    ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A database error on one accession (a lock timeout, a deadlock) rolls back
    that row only. Issue and compaction both carry on with the next row."""
    conn = ebull_test_conn
    _seed_13f(conn, "0000277400-26-000034")
    _seed_13f(conn, "0000277400-26-000035", manifest=False)
    _admit(monkeypatch)

    real = _CONTRACT.outputs

    def deadlock_on_first(c: psycopg.Connection[tuple], accession: str) -> pr.ContractOutputs | None:
        if accession == "0000277400-26-000034":
            raise psycopg.errors.DeadlockDetected("synthetic deadlock")
        return real(c, accession)

    flaky = pr.ExtractionContract(
        document_kind="infotable_13f",
        parser_version=_CONTRACT.parser_version,
        outputs=deadlock_on_first,
        lock=_CONTRACT.lock,
    )
    monkeypatch.setitem(pr.EXTRACTION_CONTRACTS, "infotable_13f", flaky)
    assert _issue().outcomes == {"error": 1, "issued_completed": 1}
    assert _receipts(conn, "0000277400-26-000034") == 0

    # Give the first row a receipt, then make compaction hit the error on it.
    monkeypatch.setitem(pr.EXTRACTION_CONTRACTS, "infotable_13f", _CONTRACT)
    assert _issue().outcomes == {"issued_completed": 1}
    monkeypatch.setitem(pr.EXTRACTION_CONTRACTS, "infotable_13f", flaky)
    result = _compact(execute=True)
    assert result.outcomes == {"error": 1, "compacted": 1}
    assert result.unswept == [("0000277400-26-000034", "error")]
    assert _payload(conn, "0000277400-26-000034")[0] == _BODY
    assert _payload(conn, "0000277400-26-000035")[0] is None


def test_no_receipt_no_compaction(
    ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ebull_test_conn
    _seed_13f(conn, "0000277400-26-000002")
    _admit(monkeypatch)
    dry = _compact(execute=False)
    assert dry.population == {"net_new": 1}
    assert dry.eligible_rows == 0
    assert _compact(execute=True).outcomes == {}
    assert _payload(conn, "0000277400-26-000002")[0] == _BODY


def test_injected_partial_write_blocks_compaction(
    ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A typed row lost after the receipt was issued: the census no longer matches."""
    conn = ebull_test_conn
    _seed_13f(conn, "0000277400-26-000003")
    _issue()
    conn.execute("DELETE FROM institutional_holdings WHERE accession_number = '0000277400-26-000003'")
    conn.commit()
    _admit(monkeypatch)
    result = _compact(execute=True)
    assert result.outcomes == {"digest_mismatch": 1}
    assert result.unswept == [("0000277400-26-000003", "digest_mismatch")]
    assert _payload(conn, "0000277400-26-000003")[0] == _BODY


def test_stale_derivation_blocks_compaction(
    ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Same row count, one changed value: only the digest catches it."""
    conn = ebull_test_conn
    _seed_13f(conn, "0000277400-26-000004")
    _issue()
    conn.execute("UPDATE institutional_holdings SET shares = 101 WHERE accession_number = '0000277400-26-000004'")
    conn.commit()
    _admit(monkeypatch)
    assert _compact(execute=True).outcomes == {"digest_mismatch": 1}
    assert _payload(conn, "0000277400-26-000004")[0] == _BODY


def test_compaction_rolls_back_when_digest_fails_mid_batch(
    ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failure while deriving outputs (a crash stand-in) rolls the row's
    transaction back: the body stays, and the next row is still processed."""
    conn = ebull_test_conn
    _seed_13f(conn, "0000277400-26-000005")
    _seed_13f(conn, "0000277400-26-000006", manifest=False)
    _issue()
    _admit(monkeypatch)

    real = _CONTRACT.outputs

    def crash_on_first(c: psycopg.Connection[tuple], accession: str) -> pr.ContractOutputs | None:
        if accession == "0000277400-26-000005":
            raise psycopg.errors.QueryCanceled("synthetic crash")
        return real(c, accession)

    crashing = pr.ExtractionContract(
        document_kind="infotable_13f",
        parser_version=_CONTRACT.parser_version,
        outputs=crash_on_first,
        lock=_CONTRACT.lock,
    )
    monkeypatch.setitem(pr.EXTRACTION_CONTRACTS, "infotable_13f", crashing)
    result = _compact(execute=True)
    assert result.outcomes == {"race": 1, "compacted": 1}
    assert _payload(conn, "0000277400-26-000005")[0] == _BODY
    assert _payload(conn, "0000277400-26-000006")[0] is None


def test_deferred_and_failed_are_never_compacted(
    ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ebull_test_conn
    _seed_13f(conn, "0000277400-26-000007", status="partial")
    _seed_13f(conn, "0000277400-26-000008", status="failed", manifest=False)
    assert _issue().outcomes == {"issued_deferred": 1, "issued_failed": 1}
    _admit(monkeypatch)
    dry = _compact(execute=False)
    assert dry.population == {"deferred": 1, "failed": 1}
    assert _compact(execute=True).outcomes == {}
    assert _payload(conn, "0000277400-26-000007")[0] == _BODY
    assert _payload(conn, "0000277400-26-000008")[0] == _BODY


def test_issue_receipts_rerun_is_noop(
    ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
) -> None:
    conn = ebull_test_conn
    _seed_13f(conn, "0000277400-26-000009")
    _seed_13f(conn, "0000277400-26-000010", status="partial", manifest=False)
    first = _issue()
    assert first.outcomes == {"issued_completed": 1, "issued_deferred": 1}
    second = _issue()
    # The current receipt is not selected; the unchanged deferred one writes nothing.
    assert second.outcomes == {"unchanged": 1}
    assert _receipts(conn, "0000277400-26-000009") == 1
    assert _receipts(conn, "0000277400-26-000010") == 1


def test_deferred_receipt_completes_once_resolved(
    ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
) -> None:
    conn = ebull_test_conn
    _seed_13f(conn, "0000277400-26-000011", status="partial")
    _issue()
    conn.execute(
        "UPDATE institutional_holdings_ingest_log SET status = 'success', holdings_skipped = 0 "
        "WHERE accession_number = '0000277400-26-000011'"
    )
    conn.commit()
    assert _issue().outcomes == {"issued_completed": 1}
    assert _receipts(conn, "0000277400-26-000011") == 2
    current = pr.read_current_receipt(conn, accession_number="0000277400-26-000011", document_kind="infotable_13f")
    assert current is not None and current.state == "completed"


def test_contract_bump_selects_exactly_stale(
    ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ebull_test_conn
    _seed_13f(conn, "0000277400-26-000012")
    _seed_13f(conn, "0000277400-26-000013", manifest=False)
    _issue()
    # Bump the receipt revision: every prior receipt is now stale.
    monkeypatch.setattr(pr, "RECEIPT_REVISION", "receipt-v2")
    dry = _compact(execute=False)
    assert dry.population == {"stale": 2}
    assert dry.eligible_rows == 0
    assert _issue().outcomes == {"issued_completed": 2}
    assert _issue().outcomes == {}
    assert _compact(execute=False).population == {"current": 2}


def test_parser_stale_raw_row_gets_no_receipt(
    ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
) -> None:
    """Typed rows from an older parser are not evidence for the current contract."""
    conn = ebull_test_conn
    _seed_13f(conn, "0000277400-26-000014", parser_version="13f-infotable-v0")
    assert _issue().outcomes == {"parser_stale": 1}
    assert _receipts(conn, "0000277400-26-000014") == 0


def test_receipt_for_other_bytes_is_stale(
    ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A body replaced after the receipt (a re-fetch that changed bytes)."""
    conn = ebull_test_conn
    _seed_13f(conn, "0000277400-26-000015")
    _issue()
    conn.execute(
        "UPDATE filing_raw_documents SET payload = %s WHERE accession_number = '0000277400-26-000015'",
        (_BODY + " ",),
    )
    conn.commit()
    _admit(monkeypatch)
    assert _compact(execute=False).population == {"stale": 1}
    assert _compact(execute=True).outcomes == {}
    # The issue run selects it again and binds a receipt to the new bytes.
    assert _issue().outcomes == {"issued_completed": 1}
    current = pr.read_current_receipt(conn, accession_number="0000277400-26-000015", document_kind="infotable_13f")
    assert current is not None and current.payload_sha256 == _sha(_BODY + " ")
    assert _compact(execute=False).population == {"current": 1}


def test_dry_run_reports_rows_and_bytes_by_kind_and_writes_nothing(
    ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
) -> None:
    conn = ebull_test_conn
    _seed_13f(conn, "0000277400-26-000016")
    _seed_13f(conn, "0000277400-26-000017", manifest=False)
    _issue()
    dry = _compact(execute=False)
    assert dry.dry_run is True
    assert dry.population == {"current": 2}
    assert dry.eligible_rows == 2
    assert dry.eligible_logical_bytes == 2 * len(_BODY.encode("utf-8"))
    assert dry.eligible_physical_bytes > 0
    assert dry.outcomes == {}
    assert _payload(conn, "0000277400-26-000016")[0] == _BODY
    assert _payload(conn, "0000277400-26-000017")[0] == _BODY


def test_compaction_is_bounded_and_resumable(
    ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ebull_test_conn
    for n in (18, 19, 20):
        _seed_13f(conn, f"0000277400-26-0000{n}", manifest=False)
    _issue()
    _admit(monkeypatch)
    first = _compact(execute=True, max_rows=2)
    assert first.outcomes == {"compacted": 2}
    assert first.complete is False
    second = pr.compact_payloads(
        document_kind="infotable_13f",
        execute=True,
        database_url=test_database_url(),
        after=first.last_accession or "",
    )
    assert second.outcomes == {"compacted": 1}
    assert second.complete is True


def test_rehydrate_of_compacted_row_mismatch_fails_closed(
    ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ebull_test_conn
    _seed_13f(conn, "0000277400-26-000021")
    _issue()
    _admit(monkeypatch)
    assert _compact(execute=True).outcomes == {"compacted": 1}

    with pytest.raises(RawPayloadIntegrityError):
        rehydrate_raw_document(
            conn,
            accession_number="0000277400-26-000021",
            document_kind="infotable_13f",
            fetch_text=lambda _u: _BODY + "<!-- changed -->",
        )
    conn.rollback()
    assert _payload(conn, "0000277400-26-000021")[0] is None

    outcome = rehydrate_raw_document(
        conn, accession_number="0000277400-26-000021", document_kind="infotable_13f", fetch_text=lambda _u: _BODY
    )
    conn.commit()
    assert outcome.status == "restored"
    assert _payload(conn, "0000277400-26-000021")[0] == _BODY
    # The restored bytes are the receipted bytes, so the receipt is current again.
    assert _compact(execute=False).population == {"current": 1}
