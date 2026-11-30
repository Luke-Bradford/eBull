"""Processing receipts and receipt-gated payload compaction (#2774).

Spec: ``docs/specs/etl/2026-11-27-2774-process-then-compact.md``.

A raw filing body may be compacted (payload nulled, hash kept) only once its
typed outputs are durable and a receipt proves it. A receipt is one append-only
``filing_processing_receipts`` row binding:

* the exact input bytes (``payload_sha256``);
* the extraction contract that read them (``contract_version``: the parser
  version plus this module's receipt revision, so a parser bump makes every
  prior receipt stale on its own);
* the outcome (``started`` / ``completed`` / ``failed`` / ``deferred``);
* a census (row count per typed table) and a digest of the typed outputs.

The CURRENT receipt is the latest row per (provider, accession, kind). Net-new
is "no receipt", never "payload present". Compaction state stays where it was:
``filing_raw_documents.payload_swept_at`` + ``payload_sha256``.

Compaction re-derives the census and digest from the live typed tables, under
the kind's write lock and the raw row's lock, in the same transaction as the
null. A partial write or a stale derivation therefore leaves the body in place.
It is refused for any kind not in ``COMPACTION_ADMITTED_KINDS``, which is empty
until a kind's acceptance evidence is reviewed. Dry run is the default.

Connection ownership mirrors ``raw_payload_retention.sweep_verified``: the
entry points open their own ``autocommit=True`` connection and wrap each
accession in ``conn.transaction()``.
"""

from __future__ import annotations

import hashlib
import json
import logging
import time
from collections import Counter
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal

import psycopg
import psycopg.errors
import psycopg.rows
from psycopg.types.json import Jsonb

from app.config import settings
from app.services.raw_filings import DocumentKind

logger = logging.getLogger(__name__)

ReceiptState = Literal["started", "completed", "failed", "deferred"]
LifecycleState = Literal["net_new", "started", "current", "stale", "failed", "deferred", "compacted"]

PROVIDER_SEC = "sec"

# Bump when a contract's census/digest definition changes without a parser change.
RECEIPT_REVISION = "receipt-v1"

# Kinds whose bodies an executing ``compact_payloads`` may null. Empty: no kind's
# acceptance evidence (spec §6) has been reviewed yet. Admitting a kind is a
# one-line change here, reviewed with that evidence.
COMPACTION_ADMITTED_KINDS: frozenset[DocumentKind] = frozenset()


@dataclass(frozen=True)
class Receipt:
    receipt_id: int
    accession_number: str
    document_kind: str
    payload_sha256: str
    contract_version: str
    state: ReceiptState
    output_census: dict[str, int]
    output_digest: str | None
    recorded_at: datetime
    detail: str | None = None


def latest_receipt(receipts: Iterable[Receipt]) -> Receipt | None:
    """The current receipt: the latest appended row."""
    return max(receipts, key=lambda r: r.receipt_id, default=None)


def classify(
    *,
    latest: Receipt | None,
    payload_sha256: str | None,
    swept: bool,
    contract_version: str,
) -> LifecycleState:
    """Where one raw body stands. ``payload_sha256`` is the hash of the row's
    bytes (live payload hashed, or the recorded hash of a swept one); ``None``
    means the bytes cannot be identified, so no receipt can be shown to cover them.
    """
    if latest is None:
        return "net_new"
    if payload_sha256 is None or latest.payload_sha256 != payload_sha256 or latest.contract_version != contract_version:
        return "stale"
    if latest.state == "completed":
        return "compacted" if swept else "current"
    return latest.state


def output_digest(census: dict[str, int], rows: Iterable[tuple[str, Sequence[Any]]]) -> str:
    """SHA-256 over the census and the typed rows in canonical order.

    ``rows`` is ``(table, values)``; values are stringified so a Decimal, date or
    None hash the same however they were read. Row order does not matter."""
    canonical_rows = sorted([table, ["\x00" if v is None else str(v) for v in values]] for table, values in rows)
    blob = json.dumps({"census": sorted(census.items()), "rows": canonical_rows}, separators=(",", ":"))
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class ContractOutputs:
    """What the typed tables hold for one accession, read under the kind's lock."""

    state: Literal["completed", "failed", "deferred"]
    census: dict[str, int]
    digest: str
    detail: str | None = None


@dataclass(frozen=True)
class ExtractionContract:
    """The declared extraction contract for one document kind.

    ``outputs`` reads the accession's typed outputs, or returns ``None`` when
    the accession has no processing record yet (it stays net-new). ``lock``
    takes the same transaction-scoped lock the kind's writers take, so a
    rewash cannot interleave with a receipt or a compaction."""

    document_kind: DocumentKind
    parser_version: str
    outputs: Callable[[psycopg.Connection[Any], str], ContractOutputs | None]
    lock: Callable[[psycopg.Connection[Any], str], None]

    @property
    def version(self) -> str:
        return f"{self.parser_version}+{RECEIPT_REVISION}"


# ---------------------------------------------------------------------------
# infotable_13f
# ---------------------------------------------------------------------------

_13F_LOG_STATE: dict[str, Literal["completed", "failed", "deferred"]] = {
    "success": "completed",
    # Unresolved CUSIPs: the CUSIP sweep re-reads the stored body once they
    # resolve (rewash_filings._rewash_13f_accession). Retain until resolved.
    "partial": "deferred",
    "failed": "failed",
}


# ``<infoTable>`` opening tags in the body, any namespace prefix. NULL when swept.
_13F_SOURCE_ROWS_SQL = r"""
SELECT (SELECT COUNT(*) FROM regexp_matches(payload, '<([A-Za-z0-9_]+:)?infoTable[\s>]', 'g'))
FROM filing_raw_documents
WHERE accession_number = %s AND document_kind = 'infotable_13f' AND payload IS NOT NULL
"""


def _13f_source_rows(conn: psycopg.Connection[Any], accession_number: str) -> int | None:
    """``infoTable`` rows in the live body; ``None`` when no live body is left to count."""
    row = conn.execute(_13F_SOURCE_ROWS_SQL, (accession_number,)).fetchone()
    return None if row is None else int(row[0])


def _infotable_13f_outputs(conn: psycopg.Connection[Any], accession_number: str) -> ContractOutputs | None:
    log = conn.execute(
        "SELECT status, holdings_inserted FROM institutional_holdings_ingest_log WHERE accession_number = %s",
        (accession_number,),
    ).fetchone()
    if log is None:
        return None
    status, holdings_inserted = log
    holdings = conn.execute(
        """
        SELECT instrument_id, COALESCE(is_put_call, 'EQUITY'), filer_id, period_of_report,
               shares, market_value_usd, voting_authority, filed_at
        FROM institutional_holdings
        WHERE accession_number = %s
        """,
        (accession_number,),
    ).fetchall()
    observations = conn.execute(
        """
        SELECT instrument_id, exposure_kind, ownership_nature, filer_cik, period_end,
               shares, market_value_usd, voting_authority
        FROM ownership_institutions_observations
        WHERE source = '13f' AND source_document_id = %s
        """,
        (accession_number,),
    ).fetchall()
    # Every stored column is in the digest, filed_at included: a later backfill of
    # any value blocks compaction until the receipt is re-issued. Deliberately strict.
    census = {
        "institutional_holdings": len(holdings),
        "ownership_institutions_observations": len(observations),
    }
    rows = [("institutional_holdings", h) for h in holdings] + [
        ("ownership_institutions_observations", o) for o in observations
    ]
    rows.append(("institutional_holdings_ingest_log", (status, holdings_inserted)))
    digest = output_digest(census, rows)
    state = _13F_LOG_STATE.get(str(status), "failed")
    detail: str | None = None
    if state == "completed" and len(holdings) != int(holdings_inserted):
        # The log says the write finished with N rows; the table disagrees.
        state, detail = "failed", f"census {len(holdings)} holdings != ingest log {holdings_inserted}"
    elif state == "completed" and len(holdings) != len(observations):
        state, detail = "failed", f"census {len(holdings)} holdings != {len(observations)} observations"
    elif state == "completed" and not holdings:
        # The parser can return nothing for a body that has rows, and ingest logs
        # that as success with 0 inserted (#2774 audit). The census cannot see it.
        source_rows = _13f_source_rows(conn, accession_number)
        if source_rows is None:
            # Swept: an empty extraction cannot be checked against the body.
            # Failed keeps it out of compaction until it is rehydrated and re-read.
            state, detail = "failed", "0 holdings extracted and the body is swept, so its rows cannot be counted"
        elif source_rows:
            state, detail = "failed", f"0 holdings extracted from {source_rows} infoTable rows"
    elif state != "completed":
        detail = f"ingest log status {status}"
    return ContractOutputs(state=state, census=census, digest=digest, detail=detail)


def _lock_13f(conn: psycopg.Connection[Any], accession_number: str) -> None:
    from app.services.institutional_holdings import acquire_13f_accession_write_lock

    acquire_13f_accession_write_lock(conn, accession_number)


def _contracts() -> dict[DocumentKind, ExtractionContract]:
    from app.services.institutional_holdings import _PARSER_VERSION_13F_INFOTABLE

    return {
        "infotable_13f": ExtractionContract(
            document_kind="infotable_13f",
            parser_version=_PARSER_VERSION_13F_INFOTABLE,
            outputs=_infotable_13f_outputs,
            lock=_lock_13f,
        ),
    }


EXTRACTION_CONTRACTS: dict[DocumentKind, ExtractionContract] = _contracts()


# ---------------------------------------------------------------------------
# Receipt reads and writes (caller owns the transaction)
# ---------------------------------------------------------------------------

_RECEIPT_COLUMNS = (
    "receipt_id, accession_number, document_kind, payload_sha256, contract_version, "
    "state, output_census, output_digest, recorded_at, detail"
)


def _row_to_receipt(row: Sequence[Any]) -> Receipt:
    return Receipt(
        receipt_id=int(row[0]),
        accession_number=row[1],
        document_kind=row[2],
        payload_sha256=row[3],
        contract_version=row[4],
        state=row[5],
        output_census={str(k): int(v) for k, v in (row[6] or {}).items()},
        output_digest=row[7],
        recorded_at=row[8],
        detail=row[9],
    )


def read_current_receipt(conn: psycopg.Connection[Any], *, accession_number: str, document_kind: str) -> Receipt | None:
    row = conn.execute(
        f"""
        SELECT {_RECEIPT_COLUMNS}
        FROM filing_processing_receipts
        WHERE provider = %s AND accession_number = %s AND document_kind = %s
        ORDER BY receipt_id DESC
        LIMIT 1
        """,  # noqa: S608 — column list is a module constant
        (PROVIDER_SEC, accession_number, document_kind),
    ).fetchone()
    return None if row is None else _row_to_receipt(row)


def record_receipt(
    conn: psycopg.Connection[Any],
    *,
    accession_number: str,
    document_kind: str,
    payload_sha256: str,
    contract_version: str,
    state: ReceiptState,
    census: dict[str, int] | None = None,
    digest: str | None = None,
    detail: str | None = None,
) -> int:
    """Append one receipt. Call it in the same transaction as the typed writes it
    describes, so the two commit together or not at all."""
    row = conn.execute(
        """
        INSERT INTO filing_processing_receipts
            (provider, accession_number, document_kind, payload_sha256, contract_version,
             state, output_census, output_digest, detail)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        RETURNING receipt_id
        """,
        (
            PROVIDER_SEC,
            accession_number,
            document_kind,
            payload_sha256,
            contract_version,
            state,
            Jsonb(census or {}),
            digest,
            detail,
        ),
    ).fetchone()
    assert row is not None
    return int(row[0])


# The raw row, its bytes' hash (live: computed server-side; swept: recorded), and
# whether it is swept. ``FOR UPDATE`` pins the bytes for the rest of the transaction.
_RAW_ROW_SQL = """
SELECT parser_version,
       CASE WHEN payload IS NULL THEN payload_sha256
            ELSE encode(sha256(convert_to(payload, 'UTF8')), 'hex') END AS sha,
       payload IS NULL AS swept,
       byte_count
FROM filing_raw_documents
WHERE accession_number = %s AND document_kind = %s
FOR UPDATE
"""


# ---------------------------------------------------------------------------
# Issuing receipts for the existing corpus and after reprocessing
# ---------------------------------------------------------------------------

IssueOutcome = Literal[
    "issued_completed",
    "issued_deferred",
    "issued_failed",
    "unchanged",
    "unprocessed",
    "parser_stale",
    "no_hash",
    "error",
]


def _row_error(conn: psycopg.Connection[Any], what: str, accession_number: str, exc: psycopg.Error) -> None:
    """One accession's database error (lock timeout, deadlock, cancel) rolled back
    that row only; the batch carries on. A lost connection ends the batch."""
    if conn.broken or conn.closed:
        raise exc
    logger.warning("processing_receipts %s %s: %s: %s", what, accession_number, type(exc).__name__, exc)


_ISSUE_CANDIDATES_SQL = """
SELECT r.accession_number
FROM filing_raw_documents r
LEFT JOIN LATERAL (
    SELECT state, contract_version, payload_sha256
    FROM filing_processing_receipts p
    WHERE p.provider = %(provider)s AND p.accession_number = r.accession_number
      AND p.document_kind = r.document_kind
    ORDER BY p.receipt_id DESC
    LIMIT 1
) cur ON TRUE
WHERE r.document_kind = %(kind)s
  AND r.accession_number > %(after)s
  AND (
      cur.state IS DISTINCT FROM 'completed'
      OR cur.contract_version <> %(version)s
      -- a completed receipt for other bytes (the body was replaced) is stale too
      OR cur.payload_sha256 IS DISTINCT FROM (
          CASE WHEN r.payload IS NULL THEN r.payload_sha256
               ELSE encode(sha256(convert_to(r.payload, 'UTF8')), 'hex') END
      )
  )
ORDER BY r.accession_number
LIMIT %(limit)s
"""


@dataclass(frozen=True)
class IssueSummary:
    document_kind: str
    contract_version: str
    attempted: int = 0
    outcomes: dict[str, int] = field(default_factory=dict)
    last_accession: str | None = None
    complete: bool = False


def issue_one(conn: psycopg.Connection[Any], contract: ExtractionContract, accession_number: str) -> IssueOutcome:
    """Read the accession's typed outputs and append a receipt for them, if that
    changes what the current receipt says. Caller owns the transaction."""
    contract.lock(conn, accession_number)
    raw = conn.execute(_RAW_ROW_SQL, (accession_number, contract.document_kind)).fetchone()
    if raw is None:
        return "unprocessed"
    parser_version, sha, _swept, _bytes = raw
    if sha is None:
        return "no_hash"
    if parser_version != contract.parser_version:
        # Typed rows came from an older parser: reprocess first (rewash), then issue.
        return "parser_stale"
    outputs = contract.outputs(conn, accession_number)
    if outputs is None:
        return "unprocessed"
    current = read_current_receipt(conn, accession_number=accession_number, document_kind=contract.document_kind)
    if (
        current is not None
        and current.payload_sha256 == sha
        and current.contract_version == contract.version
        and current.state == outputs.state
        and current.output_census == outputs.census
        and (current.output_digest or "") == (outputs.digest if outputs.state == "completed" else "")
    ):
        return "unchanged"
    record_receipt(
        conn,
        accession_number=accession_number,
        document_kind=contract.document_kind,
        payload_sha256=sha,
        contract_version=contract.version,
        state=outputs.state,
        census=outputs.census,
        digest=outputs.digest if outputs.state == "completed" else None,
        detail=outputs.detail,
    )
    return f"issued_{outputs.state}"  # type: ignore[return-value]


def issue_receipts(
    *,
    document_kind: DocumentKind,
    database_url: str | None = None,
    max_rows: int = 5000,
    after: str = "",
) -> IssueSummary:
    """Append receipts for every raw row of the kind with no current completed
    receipt under the current contract. Current receipts are never selected, so
    a re-run over them writes nothing; a contract bump selects exactly the rows
    whose current receipt names an older contract."""
    contract = _contract_for(document_kind)
    if max_rows < 1:
        raise ValueError(f"max_rows must be >= 1, got {max_rows}")
    outcomes: Counter[str] = Counter()
    attempted = 0
    cursor = after
    complete = False
    with psycopg.connect(database_url or settings.database_url, autocommit=True) as conn:
        while attempted < max_rows:
            page = conn.execute(
                _ISSUE_CANDIDATES_SQL,
                {
                    "provider": PROVIDER_SEC,
                    "kind": document_kind,
                    "after": cursor,
                    "version": contract.version,
                    "limit": min(100, max_rows - attempted),
                },
            ).fetchall()
            if not page:
                complete = True
                break
            for (accession,) in page:
                cursor = accession
                attempted += 1
                try:
                    with conn.transaction():
                        outcome: IssueOutcome = issue_one(conn, contract, accession)
                except psycopg.Error as exc:
                    _row_error(conn, "issue", accession, exc)
                    outcome = "error"
                outcomes[outcome] += 1
    summary = IssueSummary(
        document_kind=document_kind,
        contract_version=contract.version,
        attempted=attempted,
        outcomes=dict(outcomes),
        last_accession=cursor or None,
        complete=complete,
    )
    logger.info("processing_receipts issue: %s", summary)
    return summary


# ---------------------------------------------------------------------------
# Compaction
# ---------------------------------------------------------------------------

CompactOutcome = Literal[
    "compacted", "no_receipt", "stale", "started", "failed", "deferred", "digest_mismatch", "race", "error"
]

# Every live row of the kind with its current receipt, sizes and lifecycle inputs.
# Logical bytes are octet_length; physical is pg_column_size (the stored, possibly
# TOAST-compressed datum), which is what VACUUM can give back.
_POPULATION_SQL = """
SELECT r.accession_number,
       encode(sha256(convert_to(r.payload, 'UTF8')), 'hex') AS sha,
       r.byte_count,
       pg_column_size(r.payload) AS physical_bytes,
       cur.receipt_id, cur.state, cur.contract_version, cur.payload_sha256
FROM filing_raw_documents r
LEFT JOIN LATERAL (
    SELECT receipt_id, state, contract_version, payload_sha256
    FROM filing_processing_receipts p
    WHERE p.provider = %(provider)s AND p.accession_number = r.accession_number
      AND p.document_kind = r.document_kind
    ORDER BY p.receipt_id DESC
    LIMIT 1
) cur ON TRUE
WHERE r.document_kind = %(kind)s
  AND r.payload IS NOT NULL
  AND r.accession_number > %(after)s
ORDER BY r.accession_number
LIMIT %(limit)s
"""

# Null the payload only while it is still exactly the receipted bytes. The manifest
# flips to 'compacted' only once no live body remains for the accession (a 13F
# stores two kinds under one accession-scoped raw_status).
_COMPACT_ROW_SQL = """
WITH swept AS (
    UPDATE filing_raw_documents
    SET payload_sha256 = %(sha)s, payload_swept_at = NOW(), payload = NULL
    WHERE accession_number = %(acc)s
      AND document_kind = %(kind)s
      AND payload IS NOT NULL
      AND encode(sha256(convert_to(payload, 'UTF8')), 'hex') = %(sha)s
    RETURNING accession_number
)
SELECT accession_number FROM swept
"""

_FLAG_MANIFEST_SQL = """
UPDATE sec_filing_manifest m
SET raw_status = 'compacted'
WHERE m.accession_number = %(acc)s
  AND m.raw_status = 'stored'
  AND NOT EXISTS (
      SELECT 1 FROM filing_raw_documents r
      WHERE r.accession_number = %(acc)s AND r.payload IS NOT NULL
  )
"""


@dataclass(frozen=True)
class CompactionSummary:
    """One compaction pass for one kind.

    ``population`` counts live rows by lifecycle state. ``eligible_*`` covers the
    ``current`` rows only. A dry run fills those and writes nothing; an executing
    run also fills ``outcomes`` and resumes from ``last_accession``."""

    document_kind: str
    contract_version: str
    dry_run: bool
    population: dict[str, int] = field(default_factory=dict)
    eligible_rows: int = 0
    eligible_logical_bytes: int = 0
    eligible_physical_bytes: int = 0
    attempted: int = 0
    outcomes: dict[str, int] = field(default_factory=dict)
    physical_bytes_released: int = 0
    unswept: list[tuple[str, str]] = field(default_factory=list)
    last_accession: str | None = None
    complete: bool = False


def _contract_for(document_kind: str) -> ExtractionContract:
    contract = EXTRACTION_CONTRACTS.get(document_kind)  # type: ignore[call-overload]
    if contract is None:
        raise ValueError(f"document_kind={document_kind!r} has no extraction contract")
    return contract


def _lifecycle(row: Sequence[Any], contract: ExtractionContract) -> LifecycleState:
    _acc, sha, _b, _p, receipt_id, state, version, receipt_sha = row
    latest = (
        None
        if receipt_id is None
        else Receipt(
            receipt_id=int(receipt_id),
            accession_number=_acc,
            document_kind=contract.document_kind,
            payload_sha256=receipt_sha,
            contract_version=version,
            state=state,
            output_census={},
            output_digest=None,
            recorded_at=datetime.min,
        )
    )
    return classify(latest=latest, payload_sha256=sha, swept=False, contract_version=contract.version)


def compact_one(conn: psycopg.Connection[Any], contract: ExtractionContract, accession_number: str) -> CompactOutcome:
    """Null one body if, and only if, its current receipt is completed for these
    exact bytes under the current contract AND the live typed outputs still match
    the receipt's census and digest. Caller owns the transaction."""
    contract.lock(conn, accession_number)
    raw = conn.execute(_RAW_ROW_SQL, (accession_number, contract.document_kind)).fetchone()
    if raw is None or raw[2]:
        return "race"
    _parser_version, sha, _swept, _bytes = raw
    current = read_current_receipt(conn, accession_number=accession_number, document_kind=contract.document_kind)
    state = classify(latest=current, payload_sha256=sha, swept=False, contract_version=contract.version)
    if state == "net_new":
        return "no_receipt"
    if state != "current":
        return state  # type: ignore[return-value]
    assert current is not None
    outputs = contract.outputs(conn, accession_number)
    if (
        outputs is None
        or outputs.state != "completed"
        or outputs.census != current.output_census
        or outputs.digest != current.output_digest
    ):
        return "digest_mismatch"
    swept = conn.execute(
        _COMPACT_ROW_SQL, {"sha": sha, "acc": accession_number, "kind": contract.document_kind}
    ).fetchall()
    if not swept:
        return "race"
    conn.execute(_FLAG_MANIFEST_SQL, {"acc": accession_number})
    return "compacted"


def compact_payloads(
    *,
    document_kind: DocumentKind,
    execute: bool = False,
    database_url: str | None = None,
    max_rows: int = 5000,
    max_seconds: float = 1800.0,
    after: str = "",
    _monotonic: Callable[[], float] = time.monotonic,
) -> CompactionSummary:
    """Dry-run (default) or execute receipt-gated compaction for one kind.

    Execution needs the kind in ``COMPACTION_ADMITTED_KINDS`` and is bounded by
    ``max_rows`` attempts and ``max_seconds`` (checked before each row); resume
    with ``after=last_accession``. A row that fails any check stays live and is
    listed in ``unswept``; a re-run over compacted rows finds nothing to do."""
    contract = _contract_for(document_kind)
    if execute and document_kind not in COMPACTION_ADMITTED_KINDS:
        raise ValueError(f"document_kind={document_kind!r} is not admitted to compaction (COMPACTION_ADMITTED_KINDS)")
    if max_rows < 1:
        raise ValueError(f"max_rows must be >= 1, got {max_rows}")
    if max_seconds <= 0:
        raise ValueError(f"max_seconds must be > 0, got {max_seconds}")

    population: Counter[str] = Counter()
    eligible_rows = eligible_logical = eligible_physical = 0
    outcomes: Counter[str] = Counter()
    unswept: list[tuple[str, str]] = []
    attempted = released = 0
    cursor = after
    complete = False
    started = _monotonic()
    params = {"provider": PROVIDER_SEC, "kind": document_kind}

    with psycopg.connect(database_url or settings.database_url, autocommit=True) as conn:
        stopped = False
        while not stopped:
            page = conn.execute(_POPULATION_SQL, {**params, "after": cursor, "limit": 200}).fetchall()
            if not page:
                complete = True
                break
            for row in page:
                accession, _sha, logical, physical = row[0], row[1], int(row[2] or 0), int(row[3] or 0)
                state = _lifecycle(row, contract)
                if not execute:
                    cursor = accession
                    population[state] += 1
                    if state == "current":
                        eligible_rows += 1
                        eligible_logical += logical
                        eligible_physical += physical
                    continue
                if attempted >= max_rows or _monotonic() - started >= max_seconds:
                    stopped = True
                    break
                cursor = accession
                population[state] += 1
                if state != "current":
                    continue
                eligible_rows += 1
                eligible_logical += logical
                eligible_physical += physical
                attempted += 1
                try:
                    with conn.transaction():
                        conn.execute("SET LOCAL statement_timeout = '60s'")
                        outcome = compact_one(conn, contract, accession)
                        if outcome != "compacted":
                            # Nothing written on refusal; roll back the locks' transaction.
                            raise _Refused(outcome)
                except _Refused as refused:
                    outcome = refused.outcome
                except psycopg.errors.QueryCanceled:
                    outcome = "race"
                except psycopg.Error as exc:
                    _row_error(conn, "compact", accession, exc)
                    outcome = "error"
                outcomes[outcome] += 1
                if outcome == "compacted":
                    released += physical
                else:
                    unswept.append((accession, outcome))

    summary = CompactionSummary(
        document_kind=document_kind,
        contract_version=contract.version,
        dry_run=not execute,
        population=dict(population),
        eligible_rows=eligible_rows,
        eligible_logical_bytes=eligible_logical,
        eligible_physical_bytes=eligible_physical,
        attempted=attempted,
        outcomes=dict(outcomes),
        physical_bytes_released=released,
        unswept=unswept,
        last_accession=cursor or None,
        complete=complete,
    )
    logger.info(
        "processing_receipts compact kind=%s dry_run=%s eligible=%d/%dB outcomes=%s complete=%s last=%s",
        document_kind,
        summary.dry_run,
        eligible_rows,
        eligible_physical,
        dict(outcomes),
        complete,
        summary.last_accession,
    )
    return summary


class _Refused(Exception):
    def __init__(self, outcome: CompactOutcome) -> None:
        super().__init__(outcome)
        self.outcome = outcome
