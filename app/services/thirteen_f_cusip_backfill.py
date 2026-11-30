"""Recover 13F-HR holdings dropped at ingest whose CUSIP has since resolved (#2328).

A legacy 13F ingest drops every holding whose CUSIP has no ``external_identifiers``
mapping into ``unresolved_13f_cusips`` and logs the accession ``partial``. When the
mapping lands later, two existing paths fall short:

  * ``cusip_resolver.sweep_resolvable_unresolved_cusips`` rewashes only the CUSIP row's
    ``last_accession_number``, the one most recent filing. After #2213 that was 169
    filings for 1,503 CUSIPs.
  * ``rewash_filings._apply_13f_infotable`` defers the whole filing while ANY of its
    CUSIPs is still unresolved, which is nearly every 13F-HR: filers hold securities
    outside our universe. Pointing it at more accessions mostly yields "deferred".

This backfill walks every ``partial`` accession inside the 13F retention window and
re-applies only the holdings a now-resolved CUSIP points at, from the stored infotable
body. It is additive: it never deletes, and it writes only the instruments a target
CUSIP resolves to, as the per-instrument merged total the live ingest would have
written. Every write is an upsert, so a re-run lands the same rows. No SEC fetch.

Operator entry point: ``scripts/backfill_2328_13f_resolved_cusips.py``.
"""

from __future__ import annotations

import logging
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass, field, replace
from datetime import date, datetime
from typing import TYPE_CHECKING, Any, Final

import psycopg

from app.services import raw_filings
from app.services.institutional_holdings import (
    _record_13f_observations_for_filing,
    _upsert_holding,
    acquire_13f_accession_write_lock,
    thirteen_f_retention_cutoff,
    thirteen_f_within_retention,
)
from app.services.ownership_observations import refresh_institutions_current_batch
from app.services.thirteen_f_capture import recapture_from_stored
from app.services.thirteen_f_normalise import merge_resolved_by_instrument, normalise_13f_holdings

if TYPE_CHECKING:
    from app.providers.implementations.sec_13f import ThirteenFHolding

logger = logging.getLogger(__name__)

OUTCOME_WRITTEN: Final = "written"
OUTCOME_NO_TARGET_HOLDING: Final = "no_target_holding"
OUTCOME_NO_BODY: Final = "no_body"
OUTCOME_NO_LOG: Final = "no_log"
OUTCOME_OUT_OF_RETENTION: Final = "out_of_retention"

_PAGE: Final = 50
# Instruments per ``_current`` refresh MERGE: a widely held instrument carries tens of
# thousands of observations, so one MERGE over a whole page's instruments can outrun any
# sane statement timeout.
_REFRESH_CHUNK: Final = 10


@dataclass(frozen=True)
class AccessionOutcome:
    status: str
    instrument_ids: tuple[int, ...] = ()


@dataclass
class BackfillReport:
    """``rows_by_instrument`` counts holdings rows written per instrument (one per
    accession the instrument was recovered in). ``last_accession`` is the resume point
    for ``start_after``: only committed pages count. A failed accession can sit behind
    it, so ``failed_accessions`` names each one for a retry with ``accessions=``.
    ``stopped`` says why the walk ended early (a statement timeout), or is None."""

    accessions_seen: int = 0
    written: int = 0
    failed: int = 0
    failed_accessions: list[str] = field(default_factory=list)
    outcomes: Counter[str] = field(default_factory=Counter)
    rows_by_instrument: Counter[int] = field(default_factory=Counter)
    last_accession: str | None = None
    stopped: str | None = None


def load_target_cusips(conn: psycopg.Connection[Any], cusip_map: dict[str, int]) -> frozenset[str]:
    """Legacy-path CUSIPs some ingest dropped that the map now resolves.

    Any ``resolution_status``: the extid sweep marks the rows it promotes
    ``resolved_via_extid``, but a mapping written by any other route recovers the
    same dropped holdings."""
    with conn.cursor() as cur:
        cur.execute("SELECT cusip FROM unresolved_13f_cusips WHERE source IS NULL")
        return frozenset(c for (raw,) in cur.fetchall() if (c := str(raw).strip().upper()) in cusip_map)


def _filing_identity(conn: psycopg.Connection[Any], accession_number: str) -> tuple[int, date, datetime] | None:
    """(filer_id, period_of_report, filed_at) from the ingest log — the rewash rescue
    arm's query: ``filed_at`` is the SEC filing date, not the scan time."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT f.filer_id,
                   log.period_of_report,
                   COALESCE(fe.filing_date::timestamptz, log.fetched_at) AS filed_at
            FROM institutional_holdings_ingest_log log
            JOIN institutional_filers f ON f.cik = log.filer_cik
            LEFT JOIN filing_events fe
              ON fe.provider_filing_id = log.accession_number
             AND fe.provider = 'sec'
            WHERE log.accession_number = %s
            ORDER BY f.filer_id, log.period_of_report,
                     COALESCE(fe.filing_date::timestamptz, log.fetched_at)
            LIMIT 1
            """,
            (accession_number,),
        )
        row = cur.fetchone()
    if row is None:
        return None
    return int(row[0]), row[1], row[2]


def _existing_capture_id(conn: psycopg.Connection[Any], accession_number: str) -> Any:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT capture_id FROM institutional_13f_captures WHERE accession_number = %s",
            (accession_number,),
        )
        row = cur.fetchone()
    return None if row is None else row[0]


def backfill_accession(
    conn: psycopg.Connection[Any],
    *,
    accession_number: str,
    target_cusips: frozenset[str],
    cusip_map: dict[str, int],
    refresh_current: bool = True,
) -> AccessionOutcome:
    """Re-apply one accession's holdings for the instruments ``target_cusips`` resolve to.

    Runs in the caller's transaction. Holdings of other instruments are not touched,
    even when the re-parse disagrees with what is stored: this is a recovery of dropped
    rows, not a rewash.

    ``refresh_current=False`` leaves the ``ownership_institutions_current`` refresh of
    the returned instruments to the caller, which must run it in the same transaction:
    the driver batches it per page because one MERGE over a widely held instrument's
    observations costs far more than the rest of an accession."""
    from app.providers.implementations.sec_13f import parse_infotable_with_controls

    identity = _filing_identity(conn, accession_number)
    if identity is None:
        return AccessionOutcome(OUTCOME_NO_LOG)
    filer_id, period_of_report, filed_at = identity
    if not thirteen_f_within_retention(period_of_report):
        return AccessionOutcome(OUTCOME_OUT_OF_RETENTION)

    raw_doc = raw_filings.read_raw(conn, accession_number=accession_number, document_kind="infotable_13f")
    if raw_doc is None or raw_doc.payload is None:
        return AccessionOutcome(OUTCOME_NO_BODY)

    holdings, controls = parse_infotable_with_controls(raw_doc.payload)
    # Same normalise → resolve → merge chain as ``_ingest_single_accession``, so a
    # recovered row equals the row the live ingest would have written.
    normalised = normalise_13f_holdings(holdings, filed_at=filed_at)
    pre_merge: list[tuple[int, ThirteenFHolding]] = []
    target_instruments: set[int] = set()
    skipped = 0
    for holding in normalised:
        cusip = holding.cusip.strip().upper()
        instrument_id = cusip_map.get(cusip)
        if instrument_id is None:
            skipped += 1
            continue
        pre_merge.append((instrument_id, holding))
        if cusip in target_cusips:
            target_instruments.add(instrument_id)
    if not target_instruments:
        return AccessionOutcome(OUTCOME_NO_TARGET_HOLDING)
    to_write = [(iid, h) for iid, h in merge_resolved_by_instrument(pre_merge) if iid in target_instruments]

    acquire_13f_accession_write_lock(conn, accession_number)

    # Observations carry the accession's EXISTING capture_id: the capture record is not
    # rewritten here, so a fresh id would point the recovered segments at nothing.
    capture = None
    capture_id = _existing_capture_id(conn, accession_number)
    if capture_id is not None:
        stored = recapture_from_stored(
            conn,
            accession_number=accession_number,
            line_count=controls.line_count,
            value_total=controls.value_total,
        )
        if stored is not None:
            capture = replace(stored, capture_id=capture_id)

    for instrument_id, holding in to_write:
        _upsert_holding(
            conn,
            filer_id=filer_id,
            instrument_id=instrument_id,
            accession_number=accession_number,
            period_of_report=period_of_report,
            filed_at=filed_at,
            holding=holding,
        )
    _record_13f_observations_for_filing(
        conn,
        filer_id=filer_id,
        accession_number=accession_number,
        period_of_report=period_of_report,
        filed_at=filed_at,
        resolved_holdings=to_write,
        capture=capture,
    )
    if refresh_current:
        refresh_institutions_current_batch(conn, instrument_ids=sorted(target_instruments))

    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE institutional_holdings_ingest_log
               SET status = %(status)s,
                   holdings_inserted = (
                       SELECT count(*) FROM institutional_holdings WHERE accession_number = %(acc)s
                   ),
                   holdings_skipped = %(skipped)s,
                   error = %(error)s
             WHERE accession_number = %(acc)s
            """,
            {
                "acc": accession_number,
                "status": "partial" if skipped else "success",
                "skipped": skipped,
                "error": f"{skipped} unresolved CUSIPs (gated by #740 backfill)" if skipped else None,
            },
        )
    return AccessionOutcome(OUTCOME_WRITTEN, tuple(sorted(target_instruments)))


def _partial_accessions_page(conn: psycopg.Connection[Any], *, after: str, size: int) -> list[str]:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT accession_number
              FROM institutional_holdings_ingest_log
             WHERE status = 'partial'
               AND period_of_report >= %(cutoff)s
               AND accession_number > %(after)s
             ORDER BY accession_number
             LIMIT %(size)s
            """,
            {"cutoff": thirteen_f_retention_cutoff(), "after": after, "size": size},
        )
        return [str(r[0]) for r in cur.fetchall()]


def backfill_resolved_cusip_holdings(
    conn: psycopg.Connection[Any],
    *,
    limit: int | None = None,
    start_after: str | None = None,
    commit: bool = True,
    accessions: Sequence[str] | None = None,
) -> BackfillReport:
    """Walk every ``partial`` accession inside retention, in accession order, from
    ``start_after``, at most ``limit`` of them. ``accessions`` walks exactly that list
    instead (a retry of ``report.failed_accessions``) and ignores ``start_after``.

    Each accession runs in its own savepoint, so one bad body cannot undo the rest.
    The ``ownership_institutions_current`` refresh runs per page, in chunks of
    instruments, then (with ``commit``) the page commits, so a stopped run keeps its
    progress and resumes from ``report.last_accession``. A statement timeout in the
    refresh rolls the page back and ends the walk with ``report.stopped`` set.
    ``commit=False`` leaves everything in the caller's transaction (the script's
    ``--plan`` rolls it back)."""
    from app.services.cusip_resolver import load_bulk_cusip_map

    cusip_map = load_bulk_cusip_map(conn)
    targets = load_target_cusips(conn, cusip_map)
    report = BackfillReport(last_accession=start_after if accessions is None else None)
    if not targets:
        return report

    listed = sorted(set(accessions)) if accessions is not None else None
    after = (start_after or "") if listed is None else ""
    while limit is None or report.accessions_seen < limit:
        size = _PAGE if limit is None else min(_PAGE, limit - report.accessions_seen)
        if listed is None:
            page = _partial_accessions_page(conn, after=after, size=size)
        else:
            page = [a for a in listed if a > after][:size]
        if not page:
            break
        page_report = BackfillReport()
        try:
            # The page is one unit: a failed refresh takes the page's writes down with it
            # rather than commit holdings whose projection was never rebuilt.
            with conn.transaction():
                touched = _backfill_page(conn, page, targets, cusip_map, page_report)
                for i in range(0, len(touched), _REFRESH_CHUNK):
                    refresh_institutions_current_batch(conn, instrument_ids=touched[i : i + _REFRESH_CHUNK])
        except psycopg.errors.QueryCanceled as exc:
            # A statement timeout (the script sets one) ends the walk cleanly so the
            # operator can resume from ``last_accession`` rather than the run grinding on.
            logger.warning("13F cusip backfill: page after %s stopped: %s", after or "<start>", exc)
            report.stopped = f"statement timeout in the page after {after or '<start>'}: {exc}".strip()
            break
        if commit:
            conn.commit()
        report.accessions_seen += page_report.accessions_seen
        report.written += page_report.written
        report.failed += page_report.failed
        report.failed_accessions.extend(page_report.failed_accessions)
        report.outcomes.update(page_report.outcomes)
        report.rows_by_instrument.update(page_report.rows_by_instrument)
        report.last_accession = page[-1]
        after = page[-1]
    return report


def _backfill_page(
    conn: psycopg.Connection[Any],
    page: list[str],
    targets: frozenset[str],
    cusip_map: dict[str, int],
    page_report: BackfillReport,
) -> list[int]:
    """Back-fill each accession of ``page`` in its own savepoint; return the instruments
    whose ``_current`` projection needs a refresh."""
    touched: set[int] = set()
    for accession in page:
        page_report.accessions_seen += 1
        try:
            with conn.transaction():
                outcome = backfill_accession(
                    conn,
                    accession_number=accession,
                    target_cusips=targets,
                    cusip_map=cusip_map,
                    refresh_current=False,
                )
        except Exception:  # noqa: BLE001 — one accession's failure must not stop the walk
            logger.exception("13F cusip backfill: accession=%s failed", accession)
            page_report.failed += 1
            page_report.failed_accessions.append(accession)
            page_report.outcomes["failed"] += 1
        else:
            page_report.outcomes[outcome.status] += 1
            if outcome.status == OUTCOME_WRITTEN:
                page_report.written += 1
                page_report.rows_by_instrument.update(outcome.instrument_ids)
                touched.update(outcome.instrument_ids)
    return sorted(touched)
