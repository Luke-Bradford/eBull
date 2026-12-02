"""Per-instrument ownership ingest drillthrough.

Codex's Chain 2.5 substrate: when the operator opens an instrument
and the ownership card is sparse, they need ONE place to see why.
Today the answer is scattered across 6 tables. This service folds
them into a single read keyed on instrument_id.

Surfaces five pipeline states:

  1. **13F-HR institutional holdings** — count of holdings rows,
     latest period, count of unresolved CUSIPs blocking
     resolution, count of partial / failed accessions in
     ``institutional_holdings_ingest_log``.
  2. **13D/G blockholders** — count of filings rows, latest
     filed_at, count of partial / failed accessions in
     ``blockholder_filings_ingest_log``.
  3. **Form 4 insider transactions** — count of typed rows,
     latest period, count of tombstoned filings.
  4. **Form 3 initial holdings** — count of typed rows, latest
     period, tombstone count.
  5. **DEF 14A proxy beneficial-ownership** — count of holders,
     latest as_of_date, count of partial / failed accessions in
     ``def14a_ingest_log``.

Each pipeline also reports raw-body coverage from
``filing_raw_documents`` so the operator can distinguish "we have
the body but parser didn't yield rows" (rewash candidate) from
"we never fetched the body" (queue / discovery gap).

Out of scope for this service:
  * Re-running the ingester (operator endpoint + queue is already
    in :mod:`app.api.operator_ingest`).
  * UI rendering — this returns structured data; the admin page
    consumes it.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any, Literal

import psycopg
import psycopg.rows

PipelineKey = Literal[
    "institutional_holdings",
    "blockholder_filings",
    "insider_transactions",
    "insider_initial_holdings",
    "def14a_beneficial_holdings",
]


@dataclass(frozen=True)
class PipelineState:
    """Per-pipeline state for a single instrument."""

    key: PipelineKey
    typed_row_count: int
    latest_event_at: date | datetime | None
    raw_body_count: int
    tombstone_count: int  # partial + failed log rows
    notes: tuple[str, ...]


@dataclass(frozen=True)
class InstrumentDrillthrough:
    instrument_id: int
    symbol: str
    pipelines: tuple[PipelineState, ...]


def get_instrument_drillthrough(
    conn: psycopg.Connection[Any],
    *,
    instrument_id: int,
) -> InstrumentDrillthrough | None:
    """Return per-pipeline state for one instrument, or None when
    the instrument doesn't exist."""
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            "SELECT instrument_id, symbol FROM instruments WHERE instrument_id = %s",
            (instrument_id,),
        )
        row = cur.fetchone()
    if row is None:
        return None

    pipelines = (
        _institutional_state(conn, instrument_id),
        _blockholder_state(conn, instrument_id),
        _form4_state(conn, instrument_id),
        _form3_state(conn, instrument_id),
        _def14a_state(conn, instrument_id),
    )
    return InstrumentDrillthrough(
        instrument_id=instrument_id,
        symbol=str(row["symbol"]),  # type: ignore[arg-type]
        pipelines=pipelines,
    )


def _institutional_state(conn: psycopg.Connection[Any], instrument_id: int) -> PipelineState:
    """13F-HR holdings: row count + latest period + tombstones in
    institutional_holdings_ingest_log + raw body count."""
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            """
            SELECT COUNT(*) AS row_count, MAX(period_of_report) AS latest_period
            FROM institutional_holdings
            WHERE instrument_id = %s
            """,
            (instrument_id,),
        )
        holdings = cur.fetchone() or {"row_count": 0, "latest_period": None}

        # Tombstones: rows in ingest_log scoped to accessions that
        # name this instrument's holdings. Two-step join because
        # the log table doesn't carry instrument_id directly.
        cur.execute(
            """
            SELECT COUNT(*) AS tombstone_count
            FROM institutional_holdings_ingest_log log
            WHERE log.status IN ('partial', 'failed')
              AND log.accession_number IN (
                  SELECT accession_number FROM institutional_holdings
                  WHERE instrument_id = %s
                  UNION
                  -- accessions that wrote zero rows (all unresolved
                  -- CUSIPs) won't be in institutional_holdings, but
                  -- the log row IS scoped to a filer that filed
                  -- against this instrument. Best-effort: any log
                  -- row whose filer also has at least one resolved
                  -- holding for this instrument.
                  SELECT log2.accession_number
                  FROM institutional_holdings_ingest_log log2
                  WHERE log2.filer_cik IN (
                      SELECT f.cik FROM institutional_filers f
                      JOIN institutional_holdings h ON h.filer_id = f.filer_id
                      WHERE h.instrument_id = %s
                  )
              )
            """,
            (instrument_id, instrument_id),
        )
        tomb_row = cur.fetchone() or {"tombstone_count": 0}

        # COUNT(DISTINCT accession_number): a dense 13F has one
        # raw body per accession but many institutional_holdings
        # rows. Plain COUNT(*) over the join would inflate the
        # body count by the number of resolved holdings — Codex
        # pre-push review caught the fanout.
        cur.execute(
            """
            SELECT COUNT(DISTINCT r.accession_number) AS body_count
            FROM filing_raw_documents r
            JOIN institutional_holdings h ON h.accession_number = r.accession_number
            WHERE r.document_kind = 'infotable_13f' AND h.instrument_id = %s
            """,
            (instrument_id,),
        )
        body_row = cur.fetchone() or {"body_count": 0}

        # Unresolved CUSIPs surface separately so the operator
        # knows there's a #740-backfill-shaped gap. Provider filter
        # widened to ``('sec', 'openfigi')`` (#1233 PR-1b) so OpenFIGI-
        # promoted bulk rows surface in the same audit even if they
        # arrived via the post-bulk sweep rather than the curated
        # SEC backfill.
        cur.execute(
            """
            SELECT COUNT(*) AS unresolved_count
            FROM unresolved_13f_cusips u
            WHERE u.cusip IN (
                SELECT identifier_value FROM external_identifiers
                WHERE provider IN ('sec', 'openfigi') AND identifier_type = 'cusip'
                  AND instrument_id = %s
            )
            """,
            (instrument_id,),
        )
        unresolved_row = cur.fetchone() or {"unresolved_count": 0}

    return _institutional_from_row(
        {
            "row_count": holdings["row_count"],
            "latest_period": holdings.get("latest_period"),
            "tombstone_count": tomb_row["tombstone_count"],
            "body_count": body_row["body_count"],
            "unresolved_count": unresolved_row["unresolved_count"],
        }
    )


def _institutional_from_row(r: dict[str, Any]) -> PipelineState:
    notes: list[str] = []
    if r["row_count"] == 0:
        notes.append("no holdings rows")
    if r["tombstone_count"]:
        notes.append(f"{r['tombstone_count']} tombstoned accession(s)")
    if r["unresolved_count"]:
        # #1349 — per-(cusip, source) grain: the count is queue entries
        # (0-2 per instrument), not per-observation rows, and includes
        # resolved_via_* tombstones awaiting the retention purge. The
        # tombstones ARE the signal: the CUSIP sat unresolved during
        # past ingests, so observations may be unmaterialised until
        # re-ingest.
        notes.append(f"{r['unresolved_count']} CUSIP queue entr(y/ies) awaiting re-ingest (#740 backfill gap)")
    if r["body_count"] and not r["row_count"]:
        notes.append("raw bodies on file but zero typed rows — rewash candidate")

    return PipelineState(
        key="institutional_holdings",
        typed_row_count=int(r["row_count"]),
        latest_event_at=r["latest_period"],
        raw_body_count=int(r["body_count"]),
        tombstone_count=int(r["tombstone_count"]),
        notes=tuple(notes),
    )


def _blockholder_state(conn: psycopg.Connection[Any], instrument_id: int) -> PipelineState:
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            """
            SELECT COUNT(*) AS row_count, MAX(filed_at) AS latest_filed
            FROM blockholder_filings
            WHERE instrument_id = %s
            """,
            (instrument_id,),
        )
        rows = cur.fetchone() or {"row_count": 0, "latest_filed": None}

        # 13D/G partials with unresolved CUSIPs persist with
        # instrument_id IS NULL — those accessions still represent
        # data we tried to ingest for THIS issuer. Match them via
        # issuer_cusip → external_identifiers as a fallback so the
        # tombstone count reflects the full state. Codex pre-push
        # review caught the gap.
        #
        # Provider filter widened to ``('sec', 'openfigi')`` by #2329,
        # matching the 13F unresolved-count query above (widened at
        # #1233 PR-1b) and every other CUSIP consumer. Measured LATENT
        # on dev 2026-09-19: of the 9,861 ``blockholder_filings`` rows
        # with ``instrument_id IS NULL``, **26** carry a ``sec`` CUSIP
        # mapping and **0** an OpenFIGI-only one, so today the widening
        # changes no count. It is fixed because the narrowing had no
        # reason, not because it is currently biting. (The 26 are a
        # DIFFERENT defect — a ``sec`` mapping exists and the row was
        # still left NULL; see #2329.)
        #
        # ⚠ The widening is a LATERAL, not a bare ``IN``. Both queries
        # already de-duplicate accessions, so 1:N fan-out is harmless
        # here — but de-duplication is not provider AUTHORITY. A CUSIP
        # mapped to instrument A by SEC and instrument B by OpenFIGI
        # would attribute the filing to BOTH under a bare join, and
        # ``DISTINCT`` cannot express "SEC wins". The write-side
        # resolver picks SEC first, so the drill-through must agree or
        # it reports a tombstone against an issuer the ingester never
        # credited. (#2213's A/B found 0 such CUSIPs across all 68,694
        # and this run confirms 0 — the LATERAL is what keeps that a
        # property of the query rather than of today's data.)
        cur.execute(
            """
            SELECT COUNT(*) AS tombstone_count
            FROM blockholder_filings_ingest_log log
            WHERE log.status IN ('partial', 'failed')
              AND log.accession_number IN (
                  SELECT DISTINCT accession_number FROM blockholder_filings
                  WHERE instrument_id = %s
                  UNION
                  SELECT DISTINCT b2.accession_number
                  FROM blockholder_filings b2
                  JOIN LATERAL (
                      SELECT e.instrument_id
                      FROM external_identifiers e
                      WHERE e.identifier_value = b2.issuer_cusip
                        AND e.provider IN ('sec', 'openfigi')
                        AND e.identifier_type = 'cusip'
                      ORDER BY CASE e.provider WHEN 'sec' THEN 0 ELSE 1 END,
                               e.is_primary DESC,
                               e.external_identifier_id ASC
                      LIMIT 1
                  ) ei ON TRUE
                  WHERE b2.instrument_id IS NULL
                    AND ei.instrument_id = %s
              )
            """,
            (instrument_id, instrument_id),
        )
        tomb = cur.fetchone() or {"tombstone_count": 0}

        # Same instrument_id-or-cusip union for raw body coverage, and
        # the same SEC-first LATERAL for the same reason.
        cur.execute(
            """
            SELECT COUNT(DISTINCT r.accession_number) AS body_count
            FROM filing_raw_documents r
            JOIN blockholder_filings b ON b.accession_number = r.accession_number
            LEFT JOIN LATERAL (
                SELECT e.instrument_id
                FROM external_identifiers e
                WHERE e.identifier_value = b.issuer_cusip
                  AND e.provider IN ('sec', 'openfigi')
                  AND e.identifier_type = 'cusip'
                ORDER BY CASE e.provider WHEN 'sec' THEN 0 ELSE 1 END,
                         e.is_primary DESC,
                         e.external_identifier_id ASC
                LIMIT 1
            ) ei ON TRUE
            WHERE r.document_kind = 'primary_doc_13dg'
              AND (b.instrument_id = %s OR (b.instrument_id IS NULL AND ei.instrument_id = %s))
            """,
            (instrument_id, instrument_id),
        )
        body = cur.fetchone() or {"body_count": 0}

    return _blockholder_from_row(
        {
            "row_count": rows["row_count"],
            "latest_filed": rows.get("latest_filed"),
            "tombstone_count": tomb["tombstone_count"],
            "body_count": body["body_count"],
        }
    )


def _blockholder_from_row(r: dict[str, Any]) -> PipelineState:
    notes: list[str] = []
    if r["row_count"] == 0:
        notes.append("no blockholder filings")
    if r["tombstone_count"]:
        notes.append(f"{r['tombstone_count']} tombstoned accession(s)")
    if r["body_count"] and not r["row_count"]:
        notes.append("raw bodies on file but zero typed rows — rewash candidate")

    return PipelineState(
        key="blockholder_filings",
        typed_row_count=int(r["row_count"]),
        latest_event_at=r["latest_filed"],
        raw_body_count=int(r["body_count"]),
        tombstone_count=int(r["tombstone_count"]),
        notes=tuple(notes),
    )


def _form4_state(conn: psycopg.Connection[Any], instrument_id: int) -> PipelineState:
    """typed_row_count comes from ``insider_transactions`` (the
    canonical child table — one row per Form 4 transaction). Codex
    pre-push review caught the prior version which counted
    ``insider_filings`` HEADERS (one per accession), giving the
    wrong "typed rows" count by orders of magnitude on busy
    insiders.

    Form 5 (annual statement) shares the ``insider_transactions``
    table with ``document_type='5'``; both forms are included in the
    counts so the operator-visible "insider transactions" pipeline
    matches what's actually on file. Form 3 (initial holdings) lives
    in ``insider_initial_holdings`` and gets its own pipeline state."""
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        # Per-#1117 PR-B: insider_transactions + insider_filings are
        # entity-level (PK accession or accession+txn_row_num); the
        # per-instrument denormalised instrument_id points at the
        # canonical sibling. Bridge via filing_events for per-sibling
        # reads.
        cur.execute(
            """
            SELECT COUNT(*) AS row_count, MAX(f.period_of_report) AS latest_period
            FROM insider_transactions t
            JOIN insider_filings f ON f.accession_number = t.accession_number
            WHERE f.document_type IN ('4', '5', '5/A')
              AND f.is_tombstone = FALSE
              AND EXISTS (
                  SELECT 1 FROM filing_events fe
                  WHERE fe.provider_filing_id = t.accession_number
                    AND fe.provider = 'sec'
                    AND fe.instrument_id = %s
              )
            """,
            (instrument_id,),
        )
        rows = cur.fetchone() or {"row_count": 0, "latest_period": None}

        # #3227 — a holdings-only Form 4 or Form 5 is a live filing whose typed rows are in
        # ``insider_form4_holdings``: count them too, over the transactions' document types, so it
        # never reads as a rewash candidate.
        cur.execute(
            """
            SELECT COUNT(*) AS row_count, MAX(f.period_of_report) AS latest_period
            FROM insider_form4_holdings h
            JOIN insider_filings f ON f.accession_number = h.accession_number
            WHERE f.document_type IN ('4', '5', '5/A')
              AND f.is_tombstone = FALSE
              AND EXISTS (
                  SELECT 1 FROM filing_events fe
                  WHERE fe.provider_filing_id = h.accession_number
                    AND fe.provider = 'sec'
                    AND fe.instrument_id = %s
              )
            """,
            (instrument_id,),
        )
        held = cur.fetchone() or {"row_count": 0, "latest_period": None}

        cur.execute(
            """
            SELECT COUNT(*) AS tombstone_count
            FROM insider_filings i
            WHERE i.document_type IN ('4', '5', '5/A')
              AND i.is_tombstone = TRUE
              AND EXISTS (
                  SELECT 1 FROM filing_events fe
                  WHERE fe.provider_filing_id = i.accession_number
                    AND fe.provider = 'sec'
                    AND fe.instrument_id = %s
              )
            """,
            (instrument_id,),
        )
        tomb = cur.fetchone() or {"tombstone_count": 0}

        cur.execute(
            """
            SELECT COUNT(DISTINCT r.accession_number) AS body_count
            FROM filing_raw_documents r
            JOIN insider_filings i ON i.accession_number = r.accession_number
            WHERE r.document_kind IN ('form4_xml', 'form5_xml')
              AND i.is_tombstone = FALSE
              AND EXISTS (
                  SELECT 1 FROM filing_events fe
                  WHERE fe.provider_filing_id = i.accession_number
                    AND fe.provider = 'sec'
                    AND fe.instrument_id = %s
              )
            """,
            (instrument_id,),
        )
        body = cur.fetchone() or {"body_count": 0}

    return _form4_from_row(
        {
            "txn_count": rows["row_count"],
            "txn_latest": rows.get("latest_period"),
            "held_count": held["row_count"],
            "held_latest": held.get("latest_period"),
            "tombstone_count": tomb["tombstone_count"],
            "body_count": body["body_count"],
        }
    )


def _form4_from_row(r: dict[str, Any]) -> PipelineState:
    notes: list[str] = []
    # #3227 — holdings-only Form 4/5 rows count alongside the transactions.
    row_count = int(r["txn_count"]) + int(r["held_count"])
    latest = [p for p in (r["txn_latest"], r["held_latest"]) if p is not None]
    if row_count == 0:
        notes.append("no Form 4/5 transactions")
    if r["tombstone_count"]:
        notes.append(f"{r['tombstone_count']} tombstoned filing(s)")
    if r["body_count"] and not row_count:
        notes.append("raw bodies on file but zero typed rows — rewash candidate")

    return PipelineState(
        key="insider_transactions",
        typed_row_count=row_count,
        latest_event_at=max(latest, default=None),
        raw_body_count=int(r["body_count"]),
        tombstone_count=int(r["tombstone_count"]),
        notes=tuple(notes),
    )


def _form3_state(conn: psycopg.Connection[Any], instrument_id: int) -> PipelineState:
    """typed_row_count comes from ``insider_initial_holdings`` —
    canonical Form 3 child table. Codex pre-push review caught
    the prior header-count bug here too."""
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        # Per-#1117 PR-B: same bridge pattern as Form 4 — entity-level
        # tables route via filing_events for sibling visibility.
        cur.execute(
            """
            SELECT COUNT(*) AS row_count, MAX(f.period_of_report) AS latest_period
            FROM insider_initial_holdings h
            JOIN insider_filings f ON f.accession_number = h.accession_number
            WHERE f.document_type LIKE '3%%'
              AND f.is_tombstone = FALSE
              AND EXISTS (
                  SELECT 1 FROM filing_events fe
                  WHERE fe.provider_filing_id = h.accession_number
                    AND fe.provider = 'sec'
                    AND fe.instrument_id = %s
              )
            """,
            (instrument_id,),
        )
        rows = cur.fetchone() or {"row_count": 0, "latest_period": None}

        cur.execute(
            """
            SELECT COUNT(*) AS tombstone_count
            FROM insider_filings i
            WHERE i.document_type LIKE '3%%'
              AND i.is_tombstone = TRUE
              AND EXISTS (
                  SELECT 1 FROM filing_events fe
                  WHERE fe.provider_filing_id = i.accession_number
                    AND fe.provider = 'sec'
                    AND fe.instrument_id = %s
              )
            """,
            (instrument_id,),
        )
        tomb = cur.fetchone() or {"tombstone_count": 0}

        cur.execute(
            """
            SELECT COUNT(DISTINCT r.accession_number) AS body_count
            FROM filing_raw_documents r
            JOIN insider_filings i ON i.accession_number = r.accession_number
            WHERE r.document_kind = 'form3_xml'
              AND i.is_tombstone = FALSE
              AND EXISTS (
                  SELECT 1 FROM filing_events fe
                  WHERE fe.provider_filing_id = i.accession_number
                    AND fe.provider = 'sec'
                    AND fe.instrument_id = %s
              )
            """,
            (instrument_id,),
        )
        body = cur.fetchone() or {"body_count": 0}

    return _form3_from_row(
        {
            "row_count": rows["row_count"],
            "latest_period": rows.get("latest_period"),
            "tombstone_count": tomb["tombstone_count"],
            "body_count": body["body_count"],
        }
    )


def _form3_from_row(r: dict[str, Any]) -> PipelineState:
    notes: list[str] = []
    if r["row_count"] == 0:
        notes.append("no Form 3 baseline filings")
    if r["tombstone_count"]:
        notes.append(f"{r['tombstone_count']} tombstoned filing(s)")
    if r["body_count"] and not r["row_count"]:
        notes.append("raw bodies on file but zero typed rows — rewash candidate")

    return PipelineState(
        key="insider_initial_holdings",
        typed_row_count=int(r["row_count"]),
        latest_event_at=r["latest_period"],
        raw_body_count=int(r["body_count"]),
        tombstone_count=int(r["tombstone_count"]),
        notes=tuple(notes),
    )


def _def14a_state(conn: psycopg.Connection[Any], instrument_id: int) -> PipelineState:
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            """
            SELECT COUNT(*) AS row_count, MAX(as_of_date) AS latest_as_of
            FROM def14a_beneficial_holdings
            WHERE instrument_id = %s
            """,
            (instrument_id,),
        )
        rows = cur.fetchone() or {"row_count": 0, "latest_as_of": None}

        cur.execute(
            """
            -- DEF14A-CAP-EXEMPT: read-side drilldown diagnostic
            -- (tombstone-count). Not an ingest chokepoint.
            SELECT COUNT(*) AS tombstone_count
            FROM def14a_ingest_log log
            WHERE log.status IN ('partial', 'failed')
              AND log.accession_number IN (
                  SELECT accession_number FROM def14a_beneficial_holdings
                  WHERE instrument_id = %s
                  UNION
                  SELECT fe.provider_filing_id FROM filing_events fe
                  WHERE fe.provider = 'sec' AND fe.instrument_id = %s
                    AND fe.filing_type = 'DEF 14A'
              )
            """,
            (instrument_id, instrument_id),
        )
        tomb = cur.fetchone() or {"tombstone_count": 0}

        # Filter by filing_type = 'DEF 14A' so DEFA14A amendments
        # whose provider_filing_id collides with a def14a_body raw
        # document don't inflate the body count. Codex pre-push
        # review caught the gap.
        cur.execute(
            """
            -- DEF14A-CAP-EXEMPT: read-side drilldown diagnostic
            -- (raw-body count). Not an ingest chokepoint.
            SELECT COUNT(DISTINCT r.accession_number) AS body_count
            FROM filing_raw_documents r
            JOIN filing_events fe ON fe.provider_filing_id = r.accession_number
            WHERE r.document_kind = 'def14a_body'
              AND fe.provider = 'sec'
              AND fe.filing_type = 'DEF 14A'
              AND fe.instrument_id = %s
            """,
            (instrument_id,),
        )
        body = cur.fetchone() or {"body_count": 0}

    return _def14a_from_row(
        {
            "row_count": rows["row_count"],
            "latest_as_of": rows.get("latest_as_of"),
            "tombstone_count": tomb["tombstone_count"],
            "body_count": body["body_count"],
        }
    )


def _def14a_from_row(r: dict[str, Any]) -> PipelineState:
    notes: list[str] = []
    if r["row_count"] == 0:
        notes.append("no DEF 14A holders")
    if r["tombstone_count"]:
        notes.append(f"{r['tombstone_count']} tombstoned proxy filing(s)")
    if r["body_count"] and not r["row_count"]:
        notes.append("raw bodies on file but zero typed rows — rewash candidate")

    return PipelineState(
        key="def14a_beneficial_holdings",
        typed_row_count=int(r["row_count"]),
        latest_event_at=r["latest_as_of"],
        raw_body_count=int(r["body_count"]),
        tombstone_count=int(r["tombstone_count"]),
        notes=tuple(notes),
    )


# ---------------------------------------------------------------------------
# Batch path (#832)
#
# One statement per pipeline for ALL requested ids, instead of 3-4 per
# pipeline per instrument. Each statement drives off
# ``unnest(%(ids)s::bigint[])`` and ``CROSS JOIN LATERAL`` aggregates, so every
# requested id yields exactly one row (zero counts included) and the predicates
# are the same ones the per-instrument ``_*_state`` functions use. Keep the two
# in step: ``test_batch_matches_per_instrument_*`` pins the equivalence.
# ---------------------------------------------------------------------------

_BATCH_INSTITUTIONAL_SQL = """
    SELECT i.instrument_id,
           h.row_count, h.latest_period,
           t.tombstone_count, b.body_count, u.unresolved_count
    FROM unnest(%(ids)s::bigint[]) AS i(instrument_id)
    CROSS JOIN LATERAL (
        SELECT COUNT(*) AS row_count, MAX(period_of_report) AS latest_period
        FROM institutional_holdings
        WHERE instrument_id = i.instrument_id
    ) h
    CROSS JOIN LATERAL (
        SELECT COUNT(*) AS tombstone_count
        FROM institutional_holdings_ingest_log log
        WHERE log.status IN ('partial', 'failed')
          AND log.accession_number IN (
              SELECT accession_number FROM institutional_holdings
              WHERE instrument_id = i.instrument_id
              UNION
              SELECT log2.accession_number
              FROM institutional_holdings_ingest_log log2
              WHERE log2.filer_cik IN (
                  SELECT f.cik FROM institutional_filers f
                  JOIN institutional_holdings h2 ON h2.filer_id = f.filer_id
                  WHERE h2.instrument_id = i.instrument_id
              )
          )
    ) t
    CROSS JOIN LATERAL (
        SELECT COUNT(DISTINCT r.accession_number) AS body_count
        FROM filing_raw_documents r
        JOIN institutional_holdings h3 ON h3.accession_number = r.accession_number
        WHERE r.document_kind = 'infotable_13f' AND h3.instrument_id = i.instrument_id
    ) b
    CROSS JOIN LATERAL (
        SELECT COUNT(*) AS unresolved_count
        FROM unresolved_13f_cusips uc
        WHERE uc.cusip IN (
            SELECT identifier_value FROM external_identifiers
            WHERE provider IN ('sec', 'openfigi') AND identifier_type = 'cusip'
              AND instrument_id = i.instrument_id
        )
    ) u
"""

_BATCH_BLOCKHOLDER_SQL = """
    SELECT i.instrument_id,
           h.row_count, h.latest_filed,
           t.tombstone_count, b.body_count
    FROM unnest(%(ids)s::bigint[]) AS i(instrument_id)
    CROSS JOIN LATERAL (
        SELECT COUNT(*) AS row_count, MAX(filed_at) AS latest_filed
        FROM blockholder_filings
        WHERE instrument_id = i.instrument_id
    ) h
    CROSS JOIN LATERAL (
        SELECT COUNT(*) AS tombstone_count
        FROM blockholder_filings_ingest_log log
        WHERE log.status IN ('partial', 'failed')
          AND log.accession_number IN (
              SELECT DISTINCT accession_number FROM blockholder_filings
              WHERE instrument_id = i.instrument_id
              UNION
              SELECT DISTINCT b2.accession_number
              FROM blockholder_filings b2
              JOIN LATERAL (
                  SELECT e.instrument_id
                  FROM external_identifiers e
                  WHERE e.identifier_value = b2.issuer_cusip
                    AND e.provider IN ('sec', 'openfigi')
                    AND e.identifier_type = 'cusip'
                  ORDER BY CASE e.provider WHEN 'sec' THEN 0 ELSE 1 END,
                           e.is_primary DESC,
                           e.external_identifier_id ASC
                  LIMIT 1
              ) ei ON TRUE
              WHERE b2.instrument_id IS NULL
                AND ei.instrument_id = i.instrument_id
          )
    ) t
    CROSS JOIN LATERAL (
        SELECT COUNT(DISTINCT r.accession_number) AS body_count
        FROM filing_raw_documents r
        JOIN blockholder_filings b3 ON b3.accession_number = r.accession_number
        LEFT JOIN LATERAL (
            SELECT e.instrument_id
            FROM external_identifiers e
            WHERE e.identifier_value = b3.issuer_cusip
              AND e.provider IN ('sec', 'openfigi')
              AND e.identifier_type = 'cusip'
            ORDER BY CASE e.provider WHEN 'sec' THEN 0 ELSE 1 END,
                     e.is_primary DESC,
                     e.external_identifier_id ASC
            LIMIT 1
        ) ei ON TRUE
        WHERE r.document_kind = 'primary_doc_13dg'
          AND (b3.instrument_id = i.instrument_id
               OR (b3.instrument_id IS NULL AND ei.instrument_id = i.instrument_id))
    ) b
"""

_BATCH_FORM4_SQL = """
    SELECT i.instrument_id,
           x.row_count AS txn_count, x.latest_period AS txn_latest,
           hd.row_count AS held_count, hd.latest_period AS held_latest,
           t.tombstone_count, b.body_count
    FROM unnest(%(ids)s::bigint[]) AS i(instrument_id)
    CROSS JOIN LATERAL (
        SELECT COUNT(*) AS row_count, MAX(f.period_of_report) AS latest_period
        FROM insider_transactions t
        JOIN insider_filings f ON f.accession_number = t.accession_number
        WHERE f.document_type IN ('4', '5', '5/A')
          AND f.is_tombstone = FALSE
          AND EXISTS (
              SELECT 1 FROM filing_events fe
              WHERE fe.provider_filing_id = t.accession_number
                AND fe.provider = 'sec'
                AND fe.instrument_id = i.instrument_id
          )
    ) x
    CROSS JOIN LATERAL (
        SELECT COUNT(*) AS row_count, MAX(f.period_of_report) AS latest_period
        FROM insider_form4_holdings h
        JOIN insider_filings f ON f.accession_number = h.accession_number
        WHERE f.document_type IN ('4', '5', '5/A')
          AND f.is_tombstone = FALSE
          AND EXISTS (
              SELECT 1 FROM filing_events fe
              WHERE fe.provider_filing_id = h.accession_number
                AND fe.provider = 'sec'
                AND fe.instrument_id = i.instrument_id
          )
    ) hd
    CROSS JOIN LATERAL (
        SELECT COUNT(*) AS tombstone_count
        FROM insider_filings f
        WHERE f.document_type IN ('4', '5', '5/A')
          AND f.is_tombstone = TRUE
          AND EXISTS (
              SELECT 1 FROM filing_events fe
              WHERE fe.provider_filing_id = f.accession_number
                AND fe.provider = 'sec'
                AND fe.instrument_id = i.instrument_id
          )
    ) t
    CROSS JOIN LATERAL (
        SELECT COUNT(DISTINCT r.accession_number) AS body_count
        FROM filing_raw_documents r
        JOIN insider_filings f ON f.accession_number = r.accession_number
        WHERE r.document_kind IN ('form4_xml', 'form5_xml')
          AND f.is_tombstone = FALSE
          AND EXISTS (
              SELECT 1 FROM filing_events fe
              WHERE fe.provider_filing_id = f.accession_number
                AND fe.provider = 'sec'
                AND fe.instrument_id = i.instrument_id
          )
    ) b
"""

_BATCH_FORM3_SQL = """
    SELECT i.instrument_id,
           x.row_count, x.latest_period,
           t.tombstone_count, b.body_count
    FROM unnest(%(ids)s::bigint[]) AS i(instrument_id)
    CROSS JOIN LATERAL (
        SELECT COUNT(*) AS row_count, MAX(f.period_of_report) AS latest_period
        FROM insider_initial_holdings h
        JOIN insider_filings f ON f.accession_number = h.accession_number
        WHERE f.document_type LIKE '3%%'
          AND f.is_tombstone = FALSE
          AND EXISTS (
              SELECT 1 FROM filing_events fe
              WHERE fe.provider_filing_id = h.accession_number
                AND fe.provider = 'sec'
                AND fe.instrument_id = i.instrument_id
          )
    ) x
    CROSS JOIN LATERAL (
        SELECT COUNT(*) AS tombstone_count
        FROM insider_filings f
        WHERE f.document_type LIKE '3%%'
          AND f.is_tombstone = TRUE
          AND EXISTS (
              SELECT 1 FROM filing_events fe
              WHERE fe.provider_filing_id = f.accession_number
                AND fe.provider = 'sec'
                AND fe.instrument_id = i.instrument_id
          )
    ) t
    CROSS JOIN LATERAL (
        SELECT COUNT(DISTINCT r.accession_number) AS body_count
        FROM filing_raw_documents r
        JOIN insider_filings f ON f.accession_number = r.accession_number
        WHERE r.document_kind = 'form3_xml'
          AND f.is_tombstone = FALSE
          AND EXISTS (
              SELECT 1 FROM filing_events fe
              WHERE fe.provider_filing_id = f.accession_number
                AND fe.provider = 'sec'
                AND fe.instrument_id = i.instrument_id
          )
    ) b
"""

_BATCH_DEF14A_SQL = """
    -- DEF14A-CAP-EXEMPT: read-side drilldown diagnostic (batch of
    -- row / tombstone / raw-body counts). Not an ingest chokepoint.
    SELECT i.instrument_id,
           x.row_count, x.latest_as_of,
           t.tombstone_count, b.body_count
    FROM unnest(%(ids)s::bigint[]) AS i(instrument_id)
    CROSS JOIN LATERAL (
        SELECT COUNT(*) AS row_count, MAX(as_of_date) AS latest_as_of
        FROM def14a_beneficial_holdings
        WHERE instrument_id = i.instrument_id
    ) x
    CROSS JOIN LATERAL (
        SELECT COUNT(*) AS tombstone_count
        FROM def14a_ingest_log log
        WHERE log.status IN ('partial', 'failed')
          AND log.accession_number IN (
              SELECT accession_number FROM def14a_beneficial_holdings
              WHERE instrument_id = i.instrument_id
              UNION
              SELECT fe.provider_filing_id FROM filing_events fe
              WHERE fe.provider = 'sec' AND fe.instrument_id = i.instrument_id
                AND fe.filing_type = 'DEF 14A'
          )
    ) t
    CROSS JOIN LATERAL (
        SELECT COUNT(DISTINCT r.accession_number) AS body_count
        FROM filing_raw_documents r
        JOIN filing_events fe ON fe.provider_filing_id = r.accession_number
        WHERE r.document_kind = 'def14a_body'
          AND fe.provider = 'sec'
          AND fe.filing_type = 'DEF 14A'
          AND fe.instrument_id = i.instrument_id
    ) b
"""


def _fetch_by_instrument(conn: psycopg.Connection[Any], sql: str, ids: list[int]) -> dict[int, dict[str, Any]]:
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(sql, {"ids": ids})  # type: ignore[arg-type]
        return {int(r["instrument_id"]): r for r in cur.fetchall()}


def iter_drillthrough_summaries(
    conn: psycopg.Connection[Any],
    *,
    instrument_ids: Iterable[int],
) -> list[InstrumentDrillthrough]:
    """Batch entry point for the admin "ownership coverage" page.

    Returns one drillthrough per requested instrument that exists, in
    request order; unknown ids are skipped. Issues one symbol lookup plus
    one grouped query per pipeline (six statements) regardless of how
    many ids are requested; results equal ``get_instrument_drillthrough``
    per id."""
    requested = list(instrument_ids)
    if not requested:
        return []
    ids = sorted(set(requested))

    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            "SELECT instrument_id, symbol FROM instruments WHERE instrument_id = ANY(%s)",
            (ids,),
        )
        symbols = {int(r["instrument_id"]): str(r["symbol"]) for r in cur.fetchall()}  # type: ignore[arg-type]
    ids = [i for i in ids if i in symbols]
    if not ids:
        return []

    inst = _fetch_by_instrument(conn, _BATCH_INSTITUTIONAL_SQL, ids)
    bh = _fetch_by_instrument(conn, _BATCH_BLOCKHOLDER_SQL, ids)
    f4 = _fetch_by_instrument(conn, _BATCH_FORM4_SQL, ids)
    f3 = _fetch_by_instrument(conn, _BATCH_FORM3_SQL, ids)
    d14 = _fetch_by_instrument(conn, _BATCH_DEF14A_SQL, ids)

    out: list[InstrumentDrillthrough] = []
    for iid in requested:
        if iid not in symbols:
            continue
        out.append(
            InstrumentDrillthrough(
                instrument_id=iid,
                symbol=symbols[iid],
                pipelines=(
                    _institutional_from_row(inst[iid]),
                    _blockholder_from_row(bh[iid]),
                    _form4_from_row(f4[iid]),
                    _form3_from_row(f3[iid]),
                    _def14a_from_row(d14[iid]),
                ),
            )
        )
    return out
