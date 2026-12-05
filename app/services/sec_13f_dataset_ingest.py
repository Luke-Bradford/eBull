"""C3 — bulk Form 13F Data Sets ingester (#1023).

Reads cached Form 13F Data Sets ZIPs (downloaded by Phase A3, #1021)
and writes ``ownership_institutions_observations`` rows for every
holding whose CUSIP resolves to a universe instrument.

Each ZIP contains TSVs:

  - ``SUBMISSION.tsv`` — one row per filing
    (CIK, accession, filing date, period of report).
  - ``COVERPAGE.tsv`` — one row per filing
    (filer name, total holdings value, etc).
  - ``INFOTABLE.tsv`` — one row per holding
    (CUSIP, value, shares, type, voting authority, PUT/CALL).

Replaces S13 (`sec_13f_quarterly_sweep`) entirely on a fresh install.
The bulk archive covers 100% of 13F filers — no top-N cohort cuts.

Spec: docs/superpowers/specs/2026-05-08-bulk-datasets-first-bootstrap.md

PR-3 (#1233 v3 §7) — per-archive COPY refactor (was per-row INSERT +
``with conn.transaction()`` savepoint, ~1500 rows/s ceiling). New shape
per archive:

    CREATE TEMP TABLE _stg_13f (...) ON COMMIT DROP;
    -- Python pre-validates every row + accumulates buffer
    cursor-level COPY _stg_13f ... FROM STDIN
                       WITH (FORMAT text, ON_ERROR ignore, LOG_VERBOSITY verbose)
    INSERT INTO ownership_institutions_observations
        SELECT ... FROM _stg_13f
        ON CONFLICT (...) DO UPDATE SET ...
    -- orchestrator commits → TEMP drops via ON COMMIT DROP

Cancel observation cost: per-row checkpoint (ms) → per-archive
checkpoint (10-60s on multi-million-row archives). Documented in
``.claude/skills/data-engineer/SKILL.md`` §3.5 and the spec §7.
"""

from __future__ import annotations

import csv
import io
import json
import logging
import re
import zipfile
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Final, Literal
from uuid import UUID, uuid4

import psycopg

from app.services.cusip_resolver import (
    flush_unresolved_cusips_bulk,
    load_bulk_cusip_map,
)
from app.services.institutional_holdings import thirteen_f_retention_cutoff
from app.services.option_class_underlying import contradicts_class, load_option_class_map
from app.services.ownership_observations import period_end_within_bounds
from app.services.thirteen_f_capture import (
    SEGMENTS_ON_CONFLICT_SQL,
    AccessionCapture,
    OtherManagerEntry,
    new_capture,
    normalise_discretion,
    other_managers_sort_key,
    parse_column7,
    write_captures,
)

# SEC FORM13F_metadata.json column description: "Starting on
# January 3, 2023, market value is reported rounded to the nearest
# dollar.  Previously, market value was reported in thousands."
# Single source of truth lives in thirteen_f_normalise (#1567) so the
# per-filing paths and this bulk path agree on the cutover date.
from app.services.thirteen_f_normalise import VALUE_DOLLARS_CUTOVER as _VALUE_DOLLARS_CUTOVER

logger = logging.getLogger(__name__)


# #1436 — flush the unresolved-CUSIP buffer in bounded chunks rather than
# accumulating millions of ``(cusip, filer_cik, period_end)`` triples in one
# Python list before a single end-of-archive flush. Parity: the flush helper
# (:func:`cusip_resolver.flush_unresolved_cusips_bulk`) aggregates
# ``COUNT(*) / MIN / MAX`` grouped by ``(cusip, source)`` and on conflict does
# ``observation_count += EXCLUDED``, ``first = LEAST(...)``, ``last =
# GREATEST(...)``, ``last_observed_at = NOW()`` — a commutative monoid with a
# tx-constant timestamp, so N chunked flushes within one archive transaction
# land byte-identical final rows to one batch flush. The flush MUST run with
# the connection OUT of COPY mode (a live ``cur.copy()`` owns the connection
# protocol), so the row loop tears down + reopens the staging COPY at each
# chunk boundary — a handful of times per multi-million-row archive, negligible
# cost. Multiple COPY appends to the same ``ON COMMIT DROP`` TEMP table are
# valid within the per-archive transaction.
_UNRESOLVED_FLUSH_CHUNK: Final = 100_000


@dataclass
class Form13FIngestResult:
    """Per-archive ingest outcome."""

    submissions_seen: int = 0
    coverpage_seen: int = 0
    infotable_seen: int = 0
    rows_written: int = 0
    rows_skipped_unresolved_cusip: int = 0
    rows_skipped_orphan_accession: int = 0
    rows_skipped_bad_data: int = 0
    rows_skipped_retention: int = 0  # PR6 #1233 §4.5
    parse_errors: int = 0
    figi_identifiers_seen: int = 0  # #1302 — distinct FIGIs collected this archive
    figi_identifiers_written: int = 0  # #1302 — newly inserted external_identifiers rows
    touched_instrument_ids: set[int] = field(default_factory=set)
    # #3227 (IM) — capture records written, by status; 0 when the archive has no OTHERMANAGER2.tsv.
    captures_by_status: dict[str, int] = field(default_factory=dict)
    column7_invalid_lines: int = 0


# #1302 — the 13F INFOTABLE gained a ``FIGI`` column on 2023-01-03 (NOT
# ``LEI`` — empirically verified against the published dataset header; there
# is no LEI anywhere in the 13F structured data). FIGI is the 12-char
# OpenFIGI/Bloomberg global security identifier; ISO/BBG form is uppercase
# alphanumeric exactly 12 long. Reject anything else (empty / malformed) so
# only clean values reach external_identifiers.
_FIGI_RE = re.compile(r"^[A-Z0-9]{12}$")


# Persist the distinct CUSIP-derived FIGI -> instrument mappings at INSTRUMENT
# grain (NOT per holding-row): FIGI identifies the security, so storing it
# per (filer, period) observation would denormalise the same value across
# millions of rows of an already-bloated partitioned table (#1219/#1349). The
# settled-decisions home for a provider-native security identifier is
# ``external_identifiers``. Bounded by distinct securities held in the archive
# (~thousands). ``DO NOTHING`` never clobbers a curated/prior mapping; a FIGI
# already bound to a DIFFERENT instrument is a data anomaly left for audit,
# not silently rebound. The ON CONFLICT predicate targets the non-CIK partial
# unique index ``uq_external_identifiers_provider_value_non_cik`` (#1102).
_FIGI_UPSERT_SQL = """
INSERT INTO external_identifiers (
    instrument_id, provider, identifier_type, identifier_value, is_primary
) VALUES (%(iid)s, 'sec', 'figi', %(figi)s, FALSE)
ON CONFLICT (provider, identifier_type, identifier_value)
    WHERE NOT (provider = 'sec' AND identifier_type = 'cik')
DO NOTHING
"""


def _persist_figi_external_identifiers(
    conn: psycopg.Connection[Any],
    figi_to_instrument: dict[str, int],
    *,
    result: Form13FIngestResult,
) -> None:
    """Batch-upsert collected FIGI -> instrument mappings (#1302).

    Idempotent + clobber-safe (DO NOTHING). Runs in the caller's per-archive
    transaction so it commits/rolls back atomically with the holdings drain.
    """
    if not figi_to_instrument:
        return
    result.figi_identifiers_seen += len(figi_to_instrument)
    params = [{"iid": iid, "figi": figi} for figi, iid in figi_to_instrument.items()]
    with conn.cursor() as cur:
        cur.executemany(_FIGI_UPSERT_SQL, params)
        if cur.rowcount and cur.rowcount > 0:
            result.figi_identifiers_written += cur.rowcount


def _parse_filing_date(value: str | None) -> datetime | None:
    """Parse a filing-date that may be ISO or SEC's ``DD-MMM-YYYY``.

    Real-world 13F dataset (verified 2026-05-08 against
    form13f_01dec2025-28feb2026.zip) emits ``FILING_DATE`` as
    ``31-DEC-2025``, NOT ISO. Without the fallback every 13F holding
    is rejected as bad_data — verified with a probe ingest that
    produced 0 rows_written.
    """
    if not value:
        return None
    text = value.strip()
    try:
        return datetime.fromisoformat(text).replace(tzinfo=UTC)
    except ValueError:
        pass
    try:
        return datetime.fromisoformat(text[:10]).replace(tzinfo=UTC)
    except ValueError:
        pass
    for fmt in ("%d-%b-%Y", "%d-%b-%y"):
        try:
            return datetime.strptime(text, fmt).replace(tzinfo=UTC)
        except ValueError:
            continue
    titled = text.title()
    for fmt in ("%d-%b-%Y", "%d-%b-%y"):
        try:
            return datetime.strptime(titled, fmt).replace(tzinfo=UTC)
        except ValueError:
            continue
    return None


def _parse_period_end(value: str | None) -> date | None:
    if not value:
        return None
    # Dataset uses ``DD-MMM-YYYY`` for some columns and ISO for others;
    # try ISO first then fall back.
    try:
        return date.fromisoformat(value[:10])
    except ValueError:
        for fmt in ("%d-%b-%Y", "%d-%b-%y"):
            try:
                return datetime.strptime(value, fmt).date()
            except ValueError:
                continue
        return None


def _parse_decimal(value: str | None) -> Decimal | None:
    if value is None or not value.strip():
        return None
    try:
        return Decimal(str(value).strip())
    # Bind ``as _`` so ruff format on Python 3.14 keeps the tuple
    # parens (PEP 758 unparenthesised except handlers strip them
    # otherwise — Codex / older parsers reject the bare form).
    except (InvalidOperation, ValueError) as _exc:
        del _exc
        return None


def _map_putcall(raw: str | None) -> Literal["EQUITY", "PUT", "CALL"]:
    """Map dataset's PUTCALL column to the schema's exposure_kind enum."""
    if not raw:
        return "EQUITY"
    upper = raw.strip().upper()
    if upper == "PUT":
        return "PUT"
    if upper == "CALL":
        return "CALL"
    return "EQUITY"


def _read_voting_components(row: dict[str, str]) -> tuple[Decimal, Decimal, Decimal]:
    """Read the three raw voting-authority sub-amounts (SOLE / SHARED / NONE).

    #1567 — the drain now SUMs these across a filer's multiple INFOTABLE
    rows for one position, then derives the canonical ``voting_authority``
    label from the summed components (SQL CASE in ``_INSERT_FROM_STG_SQL``,
    mirroring :func:`dominant_voting_authority`). Staging the components
    rather than the pre-derived label keeps the bulk path's derivation
    identical to the per-filing helper.

    Column-name resilience: the SEC dataset has historically used both
    ``VOTING_AUTH_<KIND>`` and ``VOTING_AUTHORITY_<KIND>`` in different
    publication runs; this helper accepts either spelling. Missing/blank
    columns read as 0 so the SUM stays well-defined.
    """

    def _read(*candidates: str) -> Decimal:
        for key in candidates:
            value = _parse_decimal(row.get(key))
            if value is not None:
                return value
        return Decimal(0)

    return (
        _read("VOTING_AUTH_SOLE", "VOTING_AUTHORITY_SOLE"),
        _read("VOTING_AUTH_SHARED", "VOTING_AUTHORITY_SHARED"),
        _read("VOTING_AUTH_NONE", "VOTING_AUTHORITY_NONE"),
    )


def _index_tsv_by_accession(zf: zipfile.ZipFile, name: str) -> tuple[dict[str, dict[str, str]], int]:
    """Stream a TSV and index its rows by ``ACCESSION_NUMBER`` (#1436).

    Replaces the prior ``_open_tsv`` (whole-file ``list(csv.DictReader)``)
    + dict-comprehension. SUBMISSION/COVERPAGE were materialised into a
    transient ``list[dict]`` held in worker RAM alongside the
    accession-keyed dict the caller actually used — O(rows) + O(accessions)
    peak. Streaming builds only the dict — O(accessions).

    Returns ``(index, total_rows)``. ``index`` keeps the LAST row per
    accession, identical to the overwriting dict-comprehension
    ``{r["ACCESSION_NUMBER"]: r for r in rows if "ACCESSION_NUMBER" in r}``
    it replaces. ``total_rows`` counts EVERY data row — including
    duplicates and rows missing ``ACCESSION_NUMBER`` — so the ``*_seen``
    telemetry stays byte-identical to the old ``len(list(...))``.
    """
    index: dict[str, dict[str, str]] = {}
    total = 0
    for row in _iter_tsv(zf, name):
        total += 1
        # Same predicate as the dict-comprehension it replaces — a short
        # row missing the column (DictReader restval=None) is excluded
        # by ``in``, matching the prior behaviour exactly.
        if "ACCESSION_NUMBER" in row:
            index[row["ACCESSION_NUMBER"]] = row
    return index, total


def _iter_tsv(zf: zipfile.ZipFile, name: str) -> Iterator[dict[str, str]]:
    """Yield rows of a TSV one at a time (used for INFOTABLE)."""
    if name not in zf.namelist():
        candidates = [n for n in zf.namelist() if n.endswith("/" + name) or n == name]
        if not candidates:
            return
        name = candidates[0]
    with zf.open(name) as fh:
        text = io.TextIOWrapper(fh, encoding="utf-8", newline="")
        yield from csv.DictReader(text, delimiter="\t")


# ---------------------------------------------------------------------------
# PR-3 — per-archive staging table lifecycle
# ---------------------------------------------------------------------------


# Column order MUST match the CREATE TEMP TABLE shape exactly. The
# INSERT...SELECT below uses positional projection so any drift here
# silently misaligns columns. scripts/check_bulk_ingest_copy_pattern.sh
# pins the COPY column list shape in the codebase.
_STG_COPY_COLUMNS = (
    "instrument_id",
    "filer_cik",
    "filer_name",
    "filer_type",
    "ownership_nature",
    "source",
    "source_document_id",
    "source_accession",
    "source_field",
    "source_url",
    "filed_at",
    "period_start",
    "period_end",
    "ingest_run_id",
    "shares",
    "market_value_usd",
    "voting_sole",
    "voting_shared",
    "voting_none",
    "exposure_kind",
    "capture_id",
    "cusip",
    "discretion",
    "om_json",
    "om_sort",
)


# CREATE TEMP TABLE shape mirrors ownership_institutions_observations
# minus the partition/CHECK/PK (staging is unconstrained — DB-side
# CHECKs fire on the INSERT...SELECT into the target). Same column
# types so COPY parses identically. ON COMMIT DROP releases the
# staging table when the orchestrator commits the per-archive tx,
# matching the spec invariant "TEMP table dies with the per-archive
# transaction so the next iteration starts clean."
_CREATE_STG_SQL = """
CREATE TEMP TABLE _stg_13f (
    instrument_id      BIGINT,
    filer_cik          TEXT,
    filer_name         TEXT,
    filer_type         TEXT,
    ownership_nature   TEXT,
    source             TEXT,
    source_document_id TEXT,
    source_accession   TEXT,
    source_field       TEXT,
    source_url         TEXT,
    filed_at           TIMESTAMPTZ,
    period_start       DATE,
    period_end         DATE,
    ingest_run_id      UUID,
    shares             NUMERIC(24, 4),
    market_value_usd   NUMERIC(20, 2),
    voting_sole        NUMERIC(24, 4),
    voting_shared      NUMERIC(24, 4),
    voting_none        NUMERIC(24, 4),
    exposure_kind      TEXT,
    capture_id         UUID,
    cusip              TEXT,
    discretion         TEXT,
    om_json            JSONB,
    om_sort            TEXT
) ON COMMIT DROP
"""


# Drain into observations table with ON CONFLICT shape matching the
# legacy ``record_institution_observation`` semantics 1:1. Conflict
# key + UPDATE SET clause copied verbatim from
# ``ownership_observations.py:record_institution_observation``.
#
# #1567 — GROUP BY + SUM (was DISTINCT ON ... ctid DESC keep-last). A
# 13F-HR legitimately splits ONE (instrument, exposure) position across
# multiple INFOTABLE rows by otherManager / discretion; the prior
# keep-last collapsed them to one row, undercounting every
# multi-sub-manager filer (Vanguard AAPL: 7 rows summing 1,426,283,914
# recorded as the single 1,279,051,701 SOLE row, -10.3%). GROUP BY both
# (a) sums the split rows into the correct total and (b) collapses
# duplicate conflict tuples to ONE row before the INSERT, so PG's
# ``cardinality_violation: ON CONFLICT DO UPDATE command cannot affect
# row a second time`` cannot fire (the role DISTINCT ON used to play).
# Amendments do NOT double-count: an amendment is a distinct
# accession_number → a distinct source_document_id → a separate group.
#
# Voting: SUM the three raw sub-amounts then derive the canonical label
# in a CASE that mirrors ``dominant_voting_authority``
# (app/providers/implementations/sec_13f.py) — all-zero → NULL, SOLE
# wins ties, then SHARED. The per-filing helper derives the same label
# from the same summed components; ``tests/test_thirteen_f_normalise.py``
# pins the parity. COALESCE guards nullable component sums.
#
# Constant-per-group columns (filer_name/type, source, source_accession,
# source_field, source_url, filed_at, period_start, ingest_run_id) are
# identical within a (filer, accession) group, so max() is a safe
# deterministic pick.
# #3227 (IM) — the position's segments (§ Change 1 of
# docs/specs/ownership/2026-10-22-3227-13f-included-managers.md), aggregated
# in SQL by (Column 6, Column 7) over the staged lines, sorted as
# ``thirteen_f_capture.segments_payload`` sorts them (``COLLATE "C"``; Column 7
# by ``om_sort``). NULL when the archive has no OTHERMANAGER2.tsv (no
# ``capture_id``). ``tests/test_thirteen_f_capture.py`` pins the parity.
_SEGMENTS_CTE_SQL = """
WITH seg AS (
    SELECT instrument_id, filer_cik, ownership_nature, period_end, source_document_id, exposure_kind,
           discretion, om_sort, om_json, SUM(shares) AS shares
    FROM _stg_13f
    GROUP BY instrument_id, filer_cik, ownership_nature, period_end, source_document_id, exposure_kind,
             discretion, om_sort, om_json
), lines AS (
    SELECT instrument_id, filer_cik, ownership_nature, period_end, source_document_id, exposure_kind,
           jsonb_agg(
               jsonb_build_object(
                   'discretion', discretion, 'other_managers', om_json, 'shares', trim_scale(shares)::text
               )
               ORDER BY COALESCE(discretion, '') COLLATE "C", om_sort COLLATE "C"
           ) AS lines
    FROM seg
    GROUP BY instrument_id, filer_cik, ownership_nature, period_end, source_document_id, exposure_kind
), cus AS (
    SELECT instrument_id, filer_cik, ownership_nature, period_end, source_document_id, exposure_kind,
           max(capture_id::text) AS capture_id,
           to_jsonb(array_agg(DISTINCT cusip COLLATE "C" ORDER BY cusip COLLATE "C")) AS cusips
    FROM _stg_13f
    GROUP BY instrument_id, filer_cik, ownership_nature, period_end, source_document_id, exposure_kind
), payload AS (
    SELECT c.instrument_id, c.filer_cik, c.ownership_nature, c.period_end, c.source_document_id, c.exposure_kind,
           c.cusips,
           CASE WHEN c.capture_id IS NULL THEN NULL
                ELSE jsonb_build_object('capture_id', c.capture_id, 'cusips', c.cusips, 'lines', l.lines)
           END AS segments
    FROM cus c
    JOIN lines l USING (instrument_id, filer_cik, ownership_nature, period_end, source_document_id, exposure_kind)
)
"""

_INSERT_FROM_STG_SQL: Final = (
    _SEGMENTS_CTE_SQL
    + """
INSERT INTO ownership_institutions_observations (
    instrument_id, filer_cik, filer_name, filer_type, ownership_nature,
    source, source_document_id, source_accession, source_field, source_url,
    filed_at, period_start, period_end, ingest_run_id,
    shares, market_value_usd, voting_authority, exposure_kind, thirteen_f_segments
)
SELECT
    g.instrument_id, g.filer_cik, max(g.filer_name), max(g.filer_type), g.ownership_nature,
    max(g.source), g.source_document_id, max(g.source_accession), max(g.source_field), max(g.source_url),
    max(g.filed_at), max(g.period_start), g.period_end,
    -- ingest_run_id is constant across a single archive drain; PG has no
    -- max(uuid), so pick the (identical) value via a text round-trip.
    max(g.ingest_run_id::text)::uuid,
    SUM(g.shares), SUM(g.market_value_usd),
    CASE
        WHEN COALESCE(SUM(g.voting_sole), 0) = 0
         AND COALESCE(SUM(g.voting_shared), 0) = 0
         AND COALESCE(SUM(g.voting_none), 0) = 0 THEN NULL
        WHEN COALESCE(SUM(g.voting_sole), 0) >= COALESCE(SUM(g.voting_shared), 0)
         AND COALESCE(SUM(g.voting_sole), 0) >= COALESCE(SUM(g.voting_none), 0) THEN 'SOLE'
        WHEN COALESCE(SUM(g.voting_shared), 0) >= COALESCE(SUM(g.voting_none), 0) THEN 'SHARED'
        ELSE 'NONE'
    END,
    g.exposure_kind,
    p.segments
FROM _stg_13f g
JOIN payload p USING (instrument_id, filer_cik, ownership_nature, period_end, source_document_id, exposure_kind)
GROUP BY
    g.instrument_id, g.filer_cik, g.ownership_nature, g.period_end,
    g.source_document_id, g.exposure_kind, p.segments
ON CONFLICT (
    instrument_id, filer_cik, ownership_nature, period_end,
    source_document_id, exposure_kind
)
DO UPDATE SET
    filer_name = EXCLUDED.filer_name,
    filer_type = EXCLUDED.filer_type,
    source_accession = EXCLUDED.source_accession,
    source_field = EXCLUDED.source_field,
    source_url = EXCLUDED.source_url,
    filed_at = EXCLUDED.filed_at,
    period_start = EXCLUDED.period_start,
    shares = EXCLUDED.shares,
    market_value_usd = EXCLUDED.market_value_usd,
    voting_authority = EXCLUDED.voting_authority,
    ingest_run_id = EXCLUDED.ingest_run_id,
    ingested_at = clock_timestamp(),
    """
    + SEGMENTS_ON_CONFLICT_SQL
)

# #3227 (IM) — an archive without OTHERMANAGER2.tsv cannot capture. Before its
# drain, clear the stored segments of every observation it rewrites under a
# different CUSIP set; the drain's ``SEGMENTS_ON_CONFLICT_SQL`` then keeps the
# rest only when shares are equal (risk 18's bulk fingerprint).
_CLEAR_SEGMENTS_ON_CUSIP_CHANGE_SQL: Final = (
    _SEGMENTS_CTE_SQL
    + """
UPDATE ownership_institutions_observations o
SET thirteen_f_segments = NULL
FROM payload p
WHERE o.instrument_id = p.instrument_id
  AND o.filer_cik = p.filer_cik
  AND o.ownership_nature = p.ownership_nature
  AND o.period_end = p.period_end
  AND o.source_document_id = p.source_document_id
  AND o.exposure_kind = p.exposure_kind
  AND o.thirteen_f_segments IS NOT NULL
  AND (o.thirteen_f_segments -> 'cusips') IS DISTINCT FROM p.cusips
"""
)

# #3227 (IM) — the capture-only backfill (``scripts/backfill_13f_included_managers.py``):
# writes ``thirteen_f_segments`` on the existing 13F observations and nothing else.
_UPDATE_SEGMENTS_FROM_STG_SQL: Final = (
    _SEGMENTS_CTE_SQL
    + """
UPDATE ownership_institutions_observations o
SET thirteen_f_segments = p.segments
FROM payload p
WHERE o.instrument_id = p.instrument_id
  AND o.filer_cik = p.filer_cik
  AND o.ownership_nature = p.ownership_nature
  AND o.period_end = p.period_end
  AND o.source_document_id = p.source_document_id
  AND o.exposure_kind = p.exposure_kind
  AND o.source = '13f'
"""
)


def _build_copy_row(
    *,
    instrument_id: int,
    filer_cik: str,
    filer_name: str,
    filer_type: str,
    ownership_nature: str,
    source: str,
    source_document_id: str,
    source_accession: str | None,
    source_field: str | None,
    source_url: str | None,
    filed_at: datetime,
    period_start: date | None,
    period_end: date,
    ingest_run_id: UUID,
    shares: Decimal | None,
    market_value_usd: Decimal | None,
    voting_sole: Decimal,
    voting_shared: Decimal,
    voting_none: Decimal,
    exposure_kind: str,
    capture_id: UUID | None,
    cusip: str,
    discretion: str | None,
    other_managers: tuple[int, ...] | None,
) -> tuple[Any, ...]:
    """Return one staged row in the column order _STG_COPY_COLUMNS expects.

    The wrapper exists to keep the per-row tuple build at the
    ingester's INFOTABLE loop terse and the column order single-sourced
    against _STG_COPY_COLUMNS.
    """
    return (
        instrument_id,
        filer_cik,
        filer_name,
        filer_type,
        ownership_nature,
        source,
        source_document_id,
        source_accession,
        source_field,
        source_url,
        filed_at,
        period_start,
        period_end,
        str(ingest_run_id),
        shares,
        market_value_usd,
        voting_sole,
        voting_shared,
        voting_none,
        exposure_kind,
        str(capture_id) if capture_id is not None else None,
        cusip,
        discretion,
        json.dumps(list(other_managers)) if other_managers is not None else "null",
        other_managers_sort_key(other_managers),
    )


def _control_int(text: str | None) -> int | None:
    value = (text or "").strip()
    return int(value) if value.isascii() and value.isdigit() else None


def _accession_captures(
    *,
    accessions: Iterable[str],
    summary_by_accession: dict[str, dict[str, str]],
    entries_by_accession: dict[str, list[OtherManagerEntry]],
    line_stats: dict[str, list[Any]],
    capture_ids: dict[str, UUID],
) -> list[AccessionCapture]:
    """#3227 (IM) — one capture per SUBMISSION accession, against SUMMARYPAGE's
    controls (Special Instructions 6.a-6.c). The line count and value total are
    over every INFOTABLE row of the accession, before any row is filtered."""
    captures: list[AccessionCapture] = []
    for accession in accessions:
        summary = summary_by_accession.get(accession) or {}
        count, value_total = line_stats.get(accession, (0, Decimal(0)))
        capture = new_capture(
            accession_number=accession,
            source="dataset",
            entries=entries_by_accession.get(accession, ()),
            expected_list_count=_control_int(summary.get("OTHERINCLUDEDMANAGERSCOUNT")),
            line_count=count,
            expected_line_count=_control_int(summary.get("TABLEENTRYTOTAL")),
            value_total=value_total,
            expected_value_total=_parse_decimal(summary.get("TABLEVALUETOTAL")),
        )
        captures.append(replace(capture, capture_id=capture_ids[accession]))
    return captures


def _index_other_managers(zf: zipfile.ZipFile) -> dict[str, list[OtherManagerEntry]]:
    """OTHERMANAGER2.tsv grouped by accession, entries in file order, as filed."""
    entries: dict[str, list[OtherManagerEntry]] = {}
    for row in _iter_tsv(zf, "OTHERMANAGER2.tsv"):
        accession = (row.get("ACCESSION_NUMBER") or "").strip()
        if not accession:
            continue
        entries.setdefault(accession, []).append(
            OtherManagerEntry(
                sequence_number_raw=(row.get("SEQUENCENUMBER") or "").strip() or None,
                cik=(row.get("CIK") or "").strip() or None,
                name=(row.get("NAME") or "").strip() or None,
                form13f_file_number=(row.get("FORM13FFILENUMBER") or "").strip() or None,
            )
        )
    return entries


def _has_member(zf: zipfile.ZipFile, name: str) -> bool:
    return any(n == name or n.endswith("/" + name) for n in zf.namelist())


def _flush_unresolved_buffer(
    conn: psycopg.Connection[Any],
    *,
    buffer: list[tuple[str, str, date]],
    source: Literal["bulk_13f_dataset", "bulk_nport_dataset"],
    cutoff: date,
    result: Form13FIngestResult,
) -> None:
    """Drain accumulated unresolved CUSIPs via the PR-1295 COPY helper.

    Pre-#1295: per-row INSERT + SAVEPOINT loop (~1k rows/s, dominated
    Phase C wall-clock when the unresolved set hit 2M+).
    Post-#1295: one COPY + INSERT...SELECT...ON CONFLICT pass via
    :func:`cusip_resolver.flush_unresolved_cusips_bulk`. Same
    idempotency on the bulk partial UNIQUE INDEX.

    Failure isolation: the helper is wrapped in ONE savepoint
    (``with conn.transaction():``) so a CHECK / FK / OOM raise
    inside it rolls back to the savepoint without poisoning the
    outer archive tx. This preserves the pre-#1295 contract that
    "the unresolved table is a hint for the PR-1b OpenFIGI sweep,
    not a source of truth — a flush failure must not abort the
    archive's observation writes". One savepoint per flush is the
    cheapest way to keep that invariant under the new single-call
    shape.

    Lint note: the savepoint lives OUTSIDE the main observations
    ``cur.copy()`` block (the flush runs post-stream), so the
    bulk-ingest lint guard at
    scripts/check_bulk_ingest_copy_pattern.sh invariant C.1 is
    satisfied (the awk walker only scans inside the COPY-cursor
    body).
    """
    if not buffer:
        return
    try:
        with conn.transaction():
            flush_unresolved_cusips_bulk(conn, buffer, source=source, cutoff=cutoff)
    except Exception as exc:  # noqa: BLE001
        logger.debug(
            "13F ingest: flush_unresolved_cusips_bulk failed (chunk=%d, source=%s): %s",
            len(buffer),
            source,
            exc,
        )
        result.parse_errors += 1


def ingest_13f_dataset_archive(
    *,
    conn: psycopg.Connection[Any],
    archive_path: Path,
    ingest_run_id: UUID | None = None,
    capture_only: bool = False,
) -> Form13FIngestResult:
    """Walk one Form 13F Data Set ZIP and append observations.

    #3227 (IM): an archive with OTHERMANAGER2.tsv also captures every
    accession (``institutional_13f_captures`` + the List of Other Included
    Managers) and writes each observation's ``thirteen_f_segments`` under its
    accession's ``capture_id``. ``capture_only=True`` is the backfill: it
    writes the captures and UPDATEs ``thirteen_f_segments`` on the existing
    13F observations, and writes nothing else (no observation upsert, no
    unresolved-CUSIP or FIGI write).

    The 13F dataset's three TSVs join on ``ACCESSION_NUMBER``. The
    primary loop iterates ``INFOTABLE.tsv`` (one row per holding) and
    looks up the matching SUBMISSION + COVERPAGE row by accession.

    Returns telemetry suitable for stage reporting. Per-row failures
    (unresolved CUSIP, bad period_end, etc) are counted on the result
    rather than raised.

    PR-3: per-archive lifecycle —

      1. CREATE TEMP TABLE _stg_13f (...) ON COMMIT DROP.
      2. Python pre-validates every INFOTABLE row, mirroring the
         legacy per-row gates (CUSIP map, retention, PRN-vs-SH,
         value-cutover).
      3. Validated rows are COPY'd into ``_stg_13f`` via
         cursor-level COPY (`... ON_ERROR ignore, LOG_VERBOSITY verbose`) so
         residual schema-drift on a single row skips that row + logs a
         NOTICE rather than aborting the bulk write.
      4. Single INSERT...SELECT...ON CONFLICT drains staging into
         ``ownership_institutions_observations`` preserving the legacy
         UPSERT semantics (conflict key + UPDATE SET copied from
         ``record_institution_observation``).
      5. Caller (orchestrator) commits → ``_stg_13f`` drops via
         ON COMMIT DROP, leaving a clean transaction boundary for the
         next archive.

    Cancel observation cost: per-row INSERT used to checkpoint cancel
    at sub-second latency. COPY drains atomically per archive, so
    cancel observed only at archive boundary (10-60s on
    multi-million-row archives). Acceptable trade-off documented in
    spec §7 + skill §3.5.
    """
    if ingest_run_id is None:
        ingest_run_id = uuid4()

    result = Form13FIngestResult()
    # Preload CUSIP → instrument map once. Per-row DB lookup would
    # otherwise dominate cost on multi-million-row INFOTABLE.tsv
    # (Codex sweep BLOCKING).
    cusip_map = load_bulk_cusip_map(conn)
    # #2419 — option-CLASS identifiers a filer put in Column 3, resolved to the underlying with the class's PUT/CALL.
    option_map = load_option_class_map(conn)

    # PR6 #1233 §4.5 — archive-level retention cutoff. Resolve once
    # OUTSIDE the per-row INFOTABLE loop so a multi-million-row drain
    # doesn't re-evaluate ``date.today()`` per row (and so a sentinel
    # mid-drain ``today`` boundary roll doesn't admit some rows and
    # reject others within the same archive).
    retention_cutoff = thirteen_f_retention_cutoff()

    # PR-3: CREATE TEMP TABLE _stg_13f ON COMMIT DROP — MUST live
    # inside the per-archive tx (the orchestrator opens a fresh conn
    # per archive and commits after this function returns). Drops
    # automatically when the orchestrator commits.
    with conn.cursor() as cur:
        cur.execute(_CREATE_STG_SQL)

    unresolved_buffer: list[tuple[str, str, date]] = []

    # #1302 — distinct FIGI -> instrument mappings collected across the
    # archive; batch-upserted into external_identifiers after the drain.
    figi_to_instrument: dict[str, int] = {}

    with zipfile.ZipFile(archive_path) as zf:
        # #1436 — stream-index SUBMISSION/COVERPAGE straight into the
        # accession-keyed dicts the loop joins against; never materialise
        # the whole TSV as a transient list first. ``*_seen`` counts every
        # row (parity with the old ``len(list(...))``).
        sub_by_accession, result.submissions_seen = _index_tsv_by_accession(zf, "SUBMISSION.tsv")
        cover_by_accession, result.coverpage_seen = _index_tsv_by_accession(zf, "COVERPAGE.tsv")

        # #3227 (IM) — capture inputs. An archive without OTHERMANAGER2.tsv
        # (form13f_01jun2025-31aug2025 and older) cannot capture.
        has_list = _has_member(zf, "OTHERMANAGER2.tsv")
        if capture_only and not has_list:
            raise ValueError(f"{archive_path.name} has no OTHERMANAGER2.tsv; nothing to capture")
        summary_by_accession: dict[str, dict[str, str]] = {}
        entries_by_accession: dict[str, list[OtherManagerEntry]] = {}
        capture_ids: dict[str, UUID] = {}
        if has_list:
            summary_by_accession, _ = _index_tsv_by_accession(zf, "SUMMARYPAGE.tsv")
            entries_by_accession = _index_other_managers(zf)
            capture_ids = {accession: uuid4() for accession in sub_by_accession}
        line_stats: dict[str, list[Any]] = {}

        # Stream INFOTABLE → pre-validate → COPY into _stg_13f. Single
        # cursor.copy() context spans every validated row in the
        # archive so the wire-level COPY drains in one pass. PG17
        # ON_ERROR ignore + LOG_VERBOSITY verbose skip residual
        # schema-drift rows + emit NOTICEs.
        copy_sql = (
            "COPY _stg_13f ("
            + ", ".join(_STG_COPY_COLUMNS)
            + ") FROM STDIN WITH (FORMAT text, ON_ERROR ignore, LOG_VERBOSITY verbose)"
        )
        copy_attempted = 0
        # #1436 — one shared INFOTABLE generator consumed across COPY
        # segments. When the unresolved-CUSIP buffer reaches a chunk
        # boundary the COPY context closes (so the connection leaves COPY
        # mode), the buffer flushes, then a fresh COPY context reopens and
        # the SAME generator resumes at the next row. Multiple COPY appends
        # to the ON COMMIT DROP _stg_13f are valid within the per-archive
        # tx. Generator exhaustion (the ``for`` ends without break) leaves
        # ``chunk_full`` False → the outer loop flushes the remainder and
        # breaks.
        infotable = _iter_tsv(zf, "INFOTABLE.tsv")
        while True:
            chunk_full = False
            with conn.cursor() as cur, cur.copy(copy_sql) as copy:
                for row in infotable:
                    result.infotable_seen += 1
                    accession = row.get("ACCESSION_NUMBER", "").strip()
                    if not accession:
                        result.rows_skipped_orphan_accession += 1
                        continue
                    if has_list:
                        stats = line_stats.setdefault(accession, [0, Decimal(0)])
                        stats[0] += 1
                        stats[1] += _parse_decimal(row.get("VALUE")) or Decimal(0)
                    sub = sub_by_accession.get(accession)
                    cover = cover_by_accession.get(accession)
                    if sub is None or cover is None:
                        result.rows_skipped_orphan_accession += 1
                        continue

                    cusip = (row.get("CUSIP") or "").strip().upper()
                    if not cusip:
                        result.rows_skipped_bad_data += 1
                        continue

                    filer_cik_raw = str(sub.get("CIK") or "").strip()
                    if not filer_cik_raw:
                        result.rows_skipped_bad_data += 1
                        continue
                    filer_cik = filer_cik_raw.zfill(10)

                    period_end = _parse_period_end(cover.get("REPORTCALENDARORQUARTER"))
                    # #1433 — reject a NULL or out-of-[1900,2100) period_end
                    # before it reaches the partitioned table. Mirrors the
                    # #1218 XBRL guard: a year-6016 / pre-1900 value would land
                    # in the DEFAULT partition and silently skew every
                    # period-bounded institutional rollup. A 13F-HR with no
                    # parseable cover period has nothing to rewash either, so
                    # this also keeps it out of the unresolved-CUSIP buffer.
                    if not period_end_within_bounds(period_end):
                        result.rows_skipped_bad_data += 1
                        continue
                    filed_at = _parse_filing_date(sub.get("FILING_DATE") or sub.get("DATE_FILED"))

                    instrument_id = cusip_map.get(cusip)
                    class_put_call: str | None = None
                    if instrument_id is None:
                        class_hit = option_map.get(cusip)
                        if class_hit is not None and not contradicts_class(class_hit[1], row.get("PUTCALL")):
                            instrument_id, class_put_call = class_hit
                    if instrument_id is None:
                        result.rows_skipped_unresolved_cusip += 1
                        if capture_only:
                            continue
                        # PR-1a — record (cusip, filer, period) so the
                        # PR-1b OpenFIGI sweep can rewash. period_end is
                        # guaranteed in-window (non-None) by the #1433 guard
                        # above, so the bulk-path index always has a period.
                        unresolved_buffer.append((cusip, filer_cik, period_end))
                        # #1436 — bounded-chunk flush: break out to drain
                        # this chunk (outside COPY mode) then resume.
                        if len(unresolved_buffer) >= _UNRESOLVED_FLUSH_CHUNK:
                            chunk_full = True
                            break
                        continue

                    # #1302 — capture the security's FIGI (12-char OpenFIGI id,
                    # new INFOTABLE column 2023-01-03) against the instrument it
                    # resolved to. Collected before the share/retention gates
                    # below: the FIGI<->instrument identity holds regardless of
                    # whether THIS holding row is a valid current position.
                    figi = (row.get("FIGI") or "").strip().upper()
                    # ⚠ Not for a recovered option class: its FIGI names the OPTION, not the underlying.
                    if figi and _FIGI_RE.match(figi) and class_put_call is None:
                        figi_to_instrument.setdefault(figi, instrument_id)

                    filer_name = (cover.get("FILINGMANAGER_NAME") or "").strip()
                    if not filer_name:
                        # Schema requires NOT NULL filer_name; fall back to
                        # the CIK to keep the row instead of dropping it.
                        filer_name = f"CIK{filer_cik}"

                    # period_end already validated in-window above (#1433); only
                    # filed_at remains to null-check here.
                    if filed_at is None:
                        result.rows_skipped_bad_data += 1
                        continue

                    # PR6 #1233 §4.5 — per-row retention gate. Bulk dataset
                    # archives can span 30+ years; the per-row check honours
                    # the calendar-quarter cap regardless of the archive's
                    # nominal coverage window.
                    #
                    # #3227 (IM) — the capture-only backfill describes observations
                    # that already exist, including late filings whose period has
                    # since fallen behind the cap; it writes no new observation.
                    if period_end < retention_cutoff and not capture_only:
                        result.rows_skipped_retention += 1
                        continue

                    # SSHPRNAMT carries shares OR principal-amount depending on
                    # SSHPRNAMTTYPE (SH | PRN). PRN rows hold bond principal in
                    # dollars, NOT shares — must skip to avoid silent
                    # corruption (PR #1054 finding: 20k PRN rows in 2026Q1).
                    shprn_type = (row.get("SSHPRNAMTTYPE") or "").strip().upper()
                    if shprn_type and shprn_type != "SH":
                        result.rows_skipped_bad_data += 1
                        continue
                    shares = _parse_decimal(row.get("SSHPRNAMT"))
                    # #1433 — an SH-type 13F holding must carry a positive share
                    # count. NULL / 0 / negative SSHPRNAMT is malformed (the
                    # schema column is nullable, sql/114, so the guard lives
                    # here at parse) and would otherwise be summed into the
                    # institutional ownership rollup as a phantom position.
                    if shares is None or shares <= 0:
                        result.rows_skipped_bad_data += 1
                        continue
                    # VALUE column unit changed 2023-01-03 — pre-cutover it
                    # was reported in $thousands, post-cutover in $dollars.
                    # See _VALUE_DOLLARS_CUTOVER constant at module top.
                    # Discriminate on FILED_AT (when the filer reported), NOT
                    # period_end — a 2022Q4 restatement filed in March 2023
                    # reports in dollars even though period_end is pre-cutover.
                    value_raw = _parse_decimal(row.get("VALUE"))
                    if value_raw is None:
                        market_value_usd = None
                    elif filed_at.date() >= _VALUE_DOLLARS_CUTOVER:
                        market_value_usd = value_raw
                    else:
                        market_value_usd = value_raw * Decimal("1000")

                    voting_sole, voting_shared, voting_none = _read_voting_components(row)
                    exposure_kind = class_put_call or _map_putcall(row.get("PUTCALL"))

                    other_managers = parse_column7(row.get("OTHERMANAGER"))
                    if other_managers is None:
                        result.column7_invalid_lines += 1

                    accession_no_dashes = accession.replace("-", "")
                    source_url = f"https://www.sec.gov/Archives/edgar/data/{int(filer_cik)}/{accession_no_dashes}/"

                    copy.write_row(
                        _build_copy_row(
                            instrument_id=instrument_id,
                            filer_cik=filer_cik,
                            filer_name=filer_name,
                            # Spec maps 13F filers to ``filer_type='INV'``
                            # (investment manager) by default. The schema
                            # CHECK accepts ETF/INV/INS/BD/OTHER. INV is
                            # the right default for typical 13F-HR filers.
                            filer_type="INV",
                            # ``ownership_nature`` for 13F-HR: pass
                            # ``'economic'`` for the full reported
                            # position. Mapping pinned in
                            # ``record_institution_observation`` docstring.
                            ownership_nature="economic",
                            source="13f",
                            source_document_id=accession,
                            source_accession=accession,
                            source_field=None,
                            source_url=source_url,
                            filed_at=filed_at,
                            period_start=None,
                            period_end=period_end,
                            ingest_run_id=ingest_run_id,
                            shares=shares,
                            market_value_usd=market_value_usd,
                            voting_sole=voting_sole,
                            voting_shared=voting_shared,
                            voting_none=voting_none,
                            exposure_kind=exposure_kind,
                            capture_id=capture_ids.get(accession),
                            cusip=cusip,
                            discretion=normalise_discretion(row.get("INVESTMENTDISCRETION")),
                            other_managers=other_managers,
                        )
                    )
                    copy_attempted += 1
                    result.touched_instrument_ids.add(instrument_id)

            # COPY context closed → connection is out of COPY mode. Flush
            # this chunk of unresolved CUSIPs (#1436). A partial flush at
            # the generator's end drains the remainder; the helper's
            # aggregation is order-independent so chunked == single-batch.
            if unresolved_buffer:
                _flush_unresolved_buffer(
                    conn,
                    buffer=unresolved_buffer,
                    source="bulk_13f_dataset",
                    cutoff=retention_cutoff,
                    result=result,
                )
                unresolved_buffer.clear()

            if not chunk_full:
                break

    # Drain staging into the partitioned observations table.
    #
    # ON_ERROR ignore at COPY time silently drops rows that fail
    # wire-level parse — those rows never reach _stg_13f. A row that
    # later violates a target-table CHECK constraint at INSERT raises;
    # the orchestrator records the archive as failed and rolls back
    # cleanly via the per-archive boundary.
    if has_list:
        captures = _accession_captures(
            accessions=sub_by_accession,
            summary_by_accession=summary_by_accession,
            entries_by_accession=entries_by_accession,
            line_stats=line_stats,
            capture_ids=capture_ids,
        )
        write_captures(conn, captures)
        for capture in captures:
            result.captures_by_status[capture.status] = result.captures_by_status.get(capture.status, 0) + 1
    if result.column7_invalid_lines:
        logger.warning(
            "13F dataset %s: %d staged lines carry a Column 7 outside the sequence-number grammar",
            archive_path.name,
            result.column7_invalid_lines,
        )

    accepted_via_copy = 0
    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM _stg_13f")
        row = cur.fetchone()
        accepted_via_copy = int(row[0]) if row else 0
        # Surface PG17 ON_ERROR-skipped count as rows_skipped_bad_data
        # so operator-visible telemetry stays consistent with the
        # legacy per-row path (where a bad row landed in
        # parse_errors). Bad-data accounting is the more honest bucket
        # because ON_ERROR ignore = pre-validated row hit a type-cast
        # issue at COPY time, not a schema CHECK violation.
        skipped_by_copy = copy_attempted - accepted_via_copy
        if skipped_by_copy > 0:
            result.rows_skipped_bad_data += skipped_by_copy
        if capture_only:
            cur.execute(_UPDATE_SEGMENTS_FROM_STG_SQL)
            result.rows_written = max(cur.rowcount, 0)
            return result
        if not has_list:
            cur.execute(_CLEAR_SEGMENTS_ON_CUSIP_CHANGE_SQL)
        cur.execute(_INSERT_FROM_STG_SQL)
        # cur.rowcount counts inserts + updates (ON CONFLICT DO UPDATE).
        # Both paths represent successful writes from the operator's
        # perspective, so attribute both to rows_written.
        if cur.rowcount >= 0:
            result.rows_written = cur.rowcount
        else:
            # Driver couldn't tag the result. Fall back to staged
            # count so the count is a lower bound rather than 0.
            result.rows_written = accepted_via_copy

    # #1302 — persist the archive's distinct FIGI -> instrument mappings.
    # Same per-archive transaction as the drain, so it commits/rolls back
    # atomically with the holdings.
    #
    # #1349 — the #1399 inline marker-delete that used to follow here is
    # gone: with per-(cusip, source) marker grain, mapped-CUSIP hygiene
    # is owned by ``sweep_bulk_cusips_resolved_via_extid`` in the
    # cadenced ``cusip_resolver_post_bulk_sweep`` job.
    _persist_figi_external_identifiers(conn, figi_to_instrument, result=result)
    return result
