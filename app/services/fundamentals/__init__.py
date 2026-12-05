"""Fundamentals pipeline — consolidated service module.

Per the 2026-04-19 research-tool refocus §1.1 (Chunk 4), this module merges:

- fundamentals.py — fundamentals_snapshot (Section 1; since #2008 a
  write-through derived from ``financial_periods``, not a provider fetch)
- financial_facts.py — XBRL fact storage + ingestion run tracking (Section 2)
- financial_normalization.py — period derivation + canonical merge (Section 3)
- sec_incremental.py — SEC change-driven planner/executor (Section 4)

External import contract: everything previously importable from the four
retired modules is now importable from ``app.services.fundamentals``.
"""

from __future__ import annotations

import json
import logging
import time
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from typing import TYPE_CHECKING, Any, Final, Literal

import psycopg
from psycopg import sql as pgsql

from app.config import settings
from app.providers.fundamentals import (
    XbrlConceptCatalogEntry,
    XbrlFact,
)
from app.providers.implementations.sec_edgar import (
    MasterIndexEntry,
    SecFilingsProvider,
    parse_master_index,
)
from app.providers.implementations.sec_fundamentals import (
    EQUITY_NCI_INCLUSIVE,
    EQUITY_PARENT_FROM_NCI_INCLUSIVE,
    RAW_ONLY_CONCEPTS,
    TRACKED_CONCEPTS,
)
from app.services.bootstrap_state import (
    resolve_progress_context,
    set_stage_processed,
    set_stage_target,
)
from app.services.dps_inline_scale_scan import SCOPE_START as _DPS_INLINE_SCOPE_START
from app.services.dps_inline_scale_scan import record_population as _record_dps_inline_population
from app.services.filings import (
    FILING_EVENTS_RETENTION_YEARS,
    filing_within_retention,
)
from app.services.filings_risk import score_filing_red_flag
from app.services.financial_facts_retention import SWEPT_FORMS as _SWEPT_FORMS
from app.services.financial_facts_retention import accessions_outside_retention
from app.services.inline_xbrl_dps import CONCEPT as _DPS_INLINE_CONCEPT
from app.services.inline_xbrl_dps import Occurrence
from app.services.ownership_observations import (
    record_treasury_observation,
    refresh_treasury_current,
)
from app.services.sec_entity_profile import parse_entity_profile, upsert_entity_profile
from app.services.sec_filing_items import (
    apply_8k_items_to_filing_events,
    parse_8k_items_by_accession,
)
from app.services.sync_orchestrator.progress import report_progress
from app.services.watermarks import get_watermark, set_watermark

if TYPE_CHECKING:
    from app.providers.implementations.sec_fundamentals import SecFundamentalsProvider

logger = logging.getLogger(__name__)


# ============================================================================
# Section 1: Fundamentals snapshot — write-through from financial_periods
# ============================================================================
#
# #2008: fundamentals_snapshot is DERIVED from the normalized
# financial_periods rows, one row per quarter anchor with
# as_of_date = period_end_date (settled-decisions §Fundamentals snapshot
# semantics). The previous implementation re-selected periods from the raw
# companyfacts JSON with first-tag-wins / no-dedup / annual-over-quarters
# rules and rotted across issuer tag migrations (NVDA snapshot = FY2022
# annual presented as current TTM). Spec:
# docs/specs/fundamentals/2026-07-12-2008-ttm-reconciliation.md.
#
# TTM rules mirror financial_periods_ttm (sql/220) exactly and MUST stay
# in sync with it and with fcf_yield.py::_QUARTERLY_SQL:
#   - window = 4 trailing quarter rows, adjacency span <= 330 days;
#   - statement-core flows (revenue, gross_profit, operating_income,
#     operating_cf, eps_diluted) are strict: present in all 4 rows or NULL;
#   - capex is sporadic (absence means "did not occur"): summed over
#     present members, NULL->0 at FCF composition (settled treatment).

_SNAPSHOT_WRITE_THROUGH_SQL = """
WITH quarters AS (
    -- Collapse fiscal-year-rekey duplicates (two period_type rows sharing
    -- one period_end_date, #1914 class — 133 instruments on dev) to ONE
    -- row per period_end BEFORE the trailing-4 window. Without this the
    -- window double-counts that quarter and under-spans the true 4 distinct
    -- quarters, producing a WRONG TTM instead of the strict NULL intended.
    -- Latest-filed wins — same tiebreak as the canonical merge + the view.
    SELECT DISTINCT ON (period_end_date) *
    FROM financial_periods
    WHERE instrument_id = %(instrument_id)s
      AND period_type IN ('Q1','Q2','Q3','Q4')
      AND superseded_at IS NULL
      AND normalization_status = 'normalized'
    ORDER BY period_end_date, filed_date DESC NULLS LAST
),
q AS (
    SELECT
        period_end_date,
        filed_date,
        COUNT(*)                 OVER w AS n_q,
        MIN(period_end_date)     OVER w AS win_start,
        SUM(revenue)             OVER w AS revenue_sum,
        COUNT(revenue)           OVER w AS revenue_cnt,
        SUM(gross_profit)        OVER w AS gross_profit_sum,
        COUNT(gross_profit)      OVER w AS gross_profit_cnt,
        SUM(operating_income)    OVER w AS operating_income_sum,
        COUNT(operating_income)  OVER w AS operating_income_cnt,
        SUM(operating_cf)        OVER w AS operating_cf_sum,
        COUNT(operating_cf)      OVER w AS operating_cf_cnt,
        SUM(capex)               OVER w AS capex_sum,
        SUM(eps_diluted)         OVER w AS eps_sum,
        COUNT(eps_diluted)       OVER w AS eps_cnt,
        cash,
        long_term_debt,
        short_term_debt,
        shares_outstanding,
        shareholders_equity
    FROM quarters
    WINDOW w AS (ORDER BY period_end_date ROWS BETWEEN 3 PRECEDING AND CURRENT ROW)
),
derived AS (
    SELECT
        period_end_date,
        filed_date,
        CASE WHEN n_q = 4 AND (period_end_date - win_start) <= 330
                  AND revenue_cnt = 4
             THEN revenue_sum END AS revenue_ttm,
        CASE WHEN n_q = 4 AND (period_end_date - win_start) <= 330
                  AND gross_profit_cnt = 4
             THEN gross_profit_sum END AS gross_profit_ttm,
        CASE WHEN n_q = 4 AND (period_end_date - win_start) <= 330
                  AND operating_income_cnt = 4
             THEN operating_income_sum END AS operating_income_ttm,
        CASE WHEN n_q = 4 AND (period_end_date - win_start) <= 330
                  AND operating_cf_cnt = 4
             THEN operating_cf_sum END AS operating_cf_ttm,
        CASE WHEN n_q = 4 AND (period_end_date - win_start) <= 330
             THEN capex_sum END AS capex_ttm,
        CASE WHEN n_q = 4 AND (period_end_date - win_start) <= 330
                  AND eps_cnt = 4
             THEN eps_sum END AS eps_ttm,
        cash,
        CASE WHEN long_term_debt IS NOT NULL OR short_term_debt IS NOT NULL
             THEN COALESCE(long_term_debt, 0) + COALESCE(short_term_debt, 0)
        END AS debt,
        shares_outstanding,
        shareholders_equity
    FROM q
)
INSERT INTO fundamentals_snapshot (
    instrument_id, as_of_date,
    revenue_ttm, gross_margin, operating_margin,
    fcf, cash, debt, net_debt,
    shares_outstanding, book_value, eps
)
-- One row per period_end already (deduped in the ``quarters`` CTE), so
-- the PK (instrument_id, as_of_date) never collides.
SELECT
    %(instrument_id)s,
    period_end_date,
    revenue_ttm,
    CASE WHEN revenue_ttm <> 0 THEN gross_profit_ttm / revenue_ttm END,
    CASE WHEN revenue_ttm <> 0 THEN operating_income_ttm / revenue_ttm END,
    CASE WHEN operating_cf_ttm IS NOT NULL
         THEN operating_cf_ttm - ABS(COALESCE(capex_ttm, 0)) END,
    cash,
    debt,
    CASE WHEN debt IS NOT NULL AND cash IS NOT NULL THEN debt - cash END,
    shares_outstanding,
    CASE WHEN shares_outstanding > 0
         THEN shareholders_equity / shares_outstanding END,
    eps_ttm
FROM derived
"""


def _write_snapshots_from_periods(
    conn: psycopg.Connection[tuple],
    *,
    instrument_id: int,
) -> int:
    """Rewash fundamentals_snapshot for one instrument from its
    normalized quarter rows (DELETE-then-INSERT, same idempotent
    pattern as the periods_raw rewash above). Returns rows written.
    """
    conn.execute(
        "DELETE FROM fundamentals_snapshot WHERE instrument_id = %(instrument_id)s",
        {"instrument_id": instrument_id},
    )
    cur = conn.execute(_SNAPSHOT_WRITE_THROUGH_SQL, {"instrument_id": instrument_id})
    return cur.rowcount


# ============================================================================
# Section 2: XBRL fact storage + ingestion runs (was financial_facts.py)
# ============================================================================


@dataclass(frozen=True)
class FactsRefreshSummary:
    symbols_attempted: int
    facts_upserted: int
    facts_skipped: int
    symbols_failed: int
    # #1620: the refresh normalises each instrument from its payload as it stores it.
    periods: NormalizationSummary = field(default_factory=lambda: NormalizationSummary(0, 0, 0))


def start_ingestion_run(
    conn: psycopg.Connection[tuple],
    *,
    source: str,
    endpoint: str | None = None,
    instrument_count: int | None = None,
) -> int:
    """Insert a new data_ingestion_runs row with status='running'. Returns the run ID."""
    cur = conn.execute(
        """
        INSERT INTO data_ingestion_runs (source, endpoint, instrument_count)
        VALUES (%(source)s, %(endpoint)s, %(instrument_count)s)
        RETURNING ingestion_run_id
        """,
        {"source": source, "endpoint": endpoint, "instrument_count": instrument_count},
    )
    row = cur.fetchone()
    assert row is not None
    return row[0]


def finish_ingestion_run(
    conn: psycopg.Connection[tuple],
    *,
    run_id: int,
    status: str,
    rows_upserted: int = 0,
    rows_skipped: int = 0,
    error: str | None = None,
) -> None:
    """Update an ingestion run with final status and counts."""
    conn.execute(
        """
        UPDATE data_ingestion_runs
        SET finished_at = NOW(),
            status = %(status)s,
            rows_upserted = %(rows_upserted)s,
            rows_skipped = %(rows_skipped)s,
            error = %(error)s
        WHERE ingestion_run_id = %(run_id)s
        """,
        {
            "run_id": run_id,
            "status": status,
            "rows_upserted": rows_upserted,
            "rows_skipped": rows_skipped,
            "error": error,
        },
    )


# Multi-row INSERT shape — one statement per chunk via genuine
# ``VALUES (...), (...), (...)`` expansion (positional ``%s`` params)
# rather than ``executemany`` over named-param rows. ``executemany``
# in psycopg3 sends individual statements when ON CONFLICT prevents
# auto-batching; the multi-row shape has Postgres parse + plan ONCE
# per chunk, dropping per-CIK upsert wall clock by another ~10x
# beyond the previous executemany shape (#763).
_UPSERT_FACT_COLUMNS: tuple[str, ...] = (
    "instrument_id",
    "taxonomy",
    "concept",
    "unit",
    "period_start",
    "period_end",
    "val",
    "frame",
    "accession_number",
    "form_type",
    "filed_date",
    "fiscal_year",
    "fiscal_period",
    "decimals",
    "ingestion_run_id",
)
# Hardcoded placeholder template — must match the count + order of
# ``_UPSERT_FACT_COLUMNS`` (15 placeholders for 15 columns).
# Hardcoded rather than ``"(" + ", ".join(...) + ")"`` so the string
# carries ``LiteralString`` type for ``psycopg.sql.SQL`` (pyright
# rejects runtime-built ``str`` as ``QueryNoTemplate``). The
# ``len(_UPSERT_FACT_COLUMNS) == 15`` assert below pins the
# invariant — adding/removing a column will fail-fast at import.
_UPSERT_FACT_PLACEHOLDER = "(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"
assert _UPSERT_FACT_PLACEHOLDER.count("%s") == len(_UPSERT_FACT_COLUMNS), (
    f"placeholder count {_UPSERT_FACT_PLACEHOLDER.count('%s')} != column count {len(_UPSERT_FACT_COLUMNS)}"
)
_UPSERT_FACT_SQL_PREFIX = """
INSERT INTO financial_facts_raw (
    instrument_id, taxonomy, concept, unit,
    period_start, period_end, val, frame,
    accession_number, form_type, filed_date,
    fiscal_year, fiscal_period, decimals,
    ingestion_run_id
) VALUES """
_UPSERT_FACT_SQL_SUFFIX = """
ON CONFLICT (
    instrument_id, concept, unit,
    COALESCE(period_start, '0001-01-01'::date),
    period_end, accession_number
)
DO UPDATE SET
    val = EXCLUDED.val,
    frame = EXCLUDED.frame,
    form_type = EXCLUDED.form_type,
    filed_date = EXCLUDED.filed_date,
    fiscal_year = EXCLUDED.fiscal_year,
    fiscal_period = EXCLUDED.fiscal_period,
    decimals = EXCLUDED.decimals,
    ingestion_run_id = EXCLUDED.ingestion_run_id,
    fetched_at = NOW()
WHERE financial_facts_raw.val IS DISTINCT FROM EXCLUDED.val
   OR financial_facts_raw.frame IS DISTINCT FROM EXCLUDED.frame
   -- #1620: the retention window ranks the payload's filed dates and the sweep ranks raw's,
   -- so a changed filed date must land or the two can disagree on the window.
   OR financial_facts_raw.filed_date IS DISTINCT FROM EXCLUDED.filed_date
"""


# Page size for the multi-row INSERT chunks. 15 columns × 1000 rows
# = 15000 placeholders/statement, well under Postgres's 65535
# parameter ceiling. Larger chunks would cross the ceiling; smaller
# would re-introduce per-round-trip latency. ADR 0004 measured 1000
# rows as the sweet spot for batched fundamentals upserts.
_UPSERT_PAGE_SIZE = 1000


_UPSERT_CATALOG_SQL = """
INSERT INTO sec_facts_concept_catalog (
    taxonomy, concept, label, description, units_seen
) VALUES (
    %(taxonomy)s, %(concept)s, %(label)s, %(description)s, %(units_seen)s
)
ON CONFLICT (taxonomy, concept) DO UPDATE SET
    -- Prefer the latest label/description when non-NULL — a later
    -- filing's wording supersedes an earlier vacuum.
    label       = COALESCE(EXCLUDED.label, sec_facts_concept_catalog.label),
    description = COALESCE(EXCLUDED.description, sec_facts_concept_catalog.description),
    -- Union the observed unit types so concepts that migrated from
    -- one unit to another over time still report the full set.
    units_seen  = ARRAY(
        SELECT DISTINCT unnest(
            sec_facts_concept_catalog.units_seen || EXCLUDED.units_seen
        )
    ),
    last_seen_at = NOW()
"""


def upsert_concept_catalog(
    conn: psycopg.Connection[tuple],
    *,
    entries: Sequence[XbrlConceptCatalogEntry],
) -> int:
    """Upsert per-concept metadata into ``sec_facts_concept_catalog``.

    Idempotent: re-upserting the same (taxonomy, concept) replaces
    label + description with the latest non-NULL values and unions
    the observed unit types so historical units accumulate. Runs
    alongside :func:`upsert_facts_for_instrument` on the same
    ingest-run transaction.

    Returns the number of rows affected by the operation.
    """
    if not entries:
        return 0
    rows = [
        {
            "taxonomy": e.taxonomy,
            "concept": e.concept,
            "label": e.label,
            "description": e.description,
            "units_seen": list(e.units_seen),
        }
        for e in entries
    ]
    # psycopg3's ``executemany`` reports the cumulative rowcount
    # across every parameter set — no per-chunk clamp needed. We
    # fall back to len(chunk) only when the driver signals "unknown"
    # via rowcount = -1 (never happens for ON CONFLICT in psycopg3
    # today but keeps the counter sane against a future driver-
    # behaviour change).
    affected = 0
    with conn.cursor() as cur:
        for i in range(0, len(rows), _UPSERT_PAGE_SIZE):
            chunk = rows[i : i + _UPSERT_PAGE_SIZE]
            cur.executemany(_UPSERT_CATALOG_SQL, chunk)
            affected += cur.rowcount if cur.rowcount and cur.rowcount >= 0 else len(chunk)
    return affected


def upsert_facts_for_instrument(
    conn: psycopg.Connection[tuple],
    *,
    instrument_id: int,
    facts: Sequence[XbrlFact],
    ingestion_run_id: int,
    complete_payload: bool = False,
    retention_window: bool = False,
) -> tuple[int, int]:
    """Upsert XBRL facts into ``financial_facts_raw``.

    #3947 A1 (1): in the same transaction, records the instrument's accessions holding
    ``CommonStockDividendsPerShareDeclared`` in ``sec_inline_scale_population`` (raw is a
    retention window; the population is durable), and, when ``complete_payload`` is True,
    marks the instrument discovered. Pass True only after fetching and parsing the CIK's
    whole companyfacts payload successfully; a partial write records population rows only.

    #1620: with ``retention_window`` True, facts in accessions the retention sweep would
    delete are not written. The accessions are ranked together with those raw already
    holds, so the next sweep deletes nothing of this write. Normalisation then cannot read
    the full history back from raw: a caller that normalises must pass the payload, as
    :func:`store_and_normalise_payload` does.

    Returns ``(upserted_count, skipped_count)``. "Upserted" means the
    row was either INSERTed fresh or UPDATEd in place because the WHERE
    guard on ``IS DISTINCT FROM`` matched a change; "skipped" means the
    ON CONFLICT fired but the WHERE filter short-circuited because the
    value was unchanged (idempotent re-upsert).

    Uses ``cur.executemany`` with a 1000-row page size — the DB path
    from ADR 0004. Same SQL as the previous row-loop shape; only the
    call shape changed, so the identity index, ON CONFLICT semantics,
    and `IS DISTINCT FROM` filter are unchanged.

    Connection-level rowcount after ``executemany`` aggregates across
    all parameter sets (psycopg3 contract), so ``upserted`` is
    ``sum(cur.rowcount)`` per chunk and ``skipped`` is
    ``len(facts) − upserted``.
    """
    dps_accessions: dict[str, date] = {}
    for fact in facts:
        if fact.concept == _DPS_INLINE_CONCEPT:
            known = dps_accessions.get(fact.accession_number, fact.filed_date)
            dps_accessions[fact.accession_number] = max(known, fact.filed_date)
    _record_dps_inline_population(
        conn, instrument_id=instrument_id, accessions=dps_accessions, complete_payload=complete_payload
    )
    if retention_window and facts:
        stored = conn.execute(
            """
            SELECT accession_number, form_type, MAX(filed_date)
            FROM financial_facts_raw
            WHERE instrument_id = %(iid)s AND form_type = ANY(%(forms)s)
            GROUP BY accession_number, form_type
            """,
            {"iid": instrument_id, "forms": list(_SWEPT_FORMS)},
        ).fetchall()
        evicted = accessions_outside_retention(
            [*((f.accession_number, f.form_type, f.filed_date) for f in facts), *stored]
        )
        facts = [f for f in facts if f.accession_number not in evicted]
    if not facts:
        return 0, 0

    # Dedupe by ON CONFLICT key BEFORE building the multi-row INSERT
    # statement. Postgres raises ``CardinalityViolation: ON CONFLICT
    # DO UPDATE command cannot affect row a second time`` if two rows
    # in the same statement collide — the prior ``executemany`` shape
    # processed rows individually so this couldn't happen. Keep last
    # occurrence so the resulting state matches what the sequential
    # ON CONFLICT DO UPDATE chain would produce (codex review medium).
    #
    # Conflict key shape:
    #   (instrument_id, concept, unit,
    #    COALESCE(period_start, '0001-01-01'), period_end,
    #    accession_number)
    # ``period_start`` ``None`` and ``date(1, 1, 1)`` are treated as
    # the same key by the unique index — mirror that here.
    _SENTINEL = date(1, 1, 1)
    deduped: dict[tuple[Any, ...], tuple[object, ...]] = {}
    for fact in facts:
        key = (
            fact.concept,
            fact.unit,
            fact.period_start if fact.period_start is not None else _SENTINEL,
            fact.period_end,
            fact.accession_number,
        )
        deduped[key] = (
            instrument_id,
            fact.taxonomy,
            fact.concept,
            fact.unit,
            fact.period_start,
            fact.period_end,
            fact.val,
            fact.frame,
            fact.accession_number,
            fact.form_type,
            fact.filed_date,
            fact.fiscal_year,
            fact.fiscal_period,
            fact.decimals,
            ingestion_run_id,
        )
    rows: list[tuple[object, ...]] = list(deduped.values())

    upserted = 0
    with conn.cursor() as cur:
        for start in range(0, len(rows), _UPSERT_PAGE_SIZE):
            chunk = rows[start : start + _UPSERT_PAGE_SIZE]
            # Compose: ``INSERT ... VALUES (..), (..), .. ON CONFLICT ..``
            # — Postgres parses + plans this once per chunk vs.
            # executemany which sends individual statements (psycopg3
            # cannot auto-batch INSERTs that have ON CONFLICT clauses).
            # Each segment is a literal string; ``pgsql.Composed``
            # joins them so pyright accepts the dynamically-sized
            # VALUES list (raw ``str`` concatenation would be
            # rejected as ``QueryNoTemplate``).
            values_clause = pgsql.SQL(", ").join(pgsql.SQL(_UPSERT_FACT_PLACEHOLDER) for _ in range(len(chunk)))
            stmt = pgsql.Composed(
                [
                    pgsql.SQL(_UPSERT_FACT_SQL_PREFIX),
                    values_clause,
                    pgsql.SQL(_UPSERT_FACT_SQL_SUFFIX),
                ]
            )
            # Flatten every row's positional tuple into a single
            # parameter sequence — psycopg substitutes left-to-right.
            params: list[object] = [v for row in chunk for v in row]
            cur.execute(stmt, params)
            # rowcount == -1 means the driver did not report a command
            # tag. Fail loudly — silent miscount would contaminate
            # downstream metrics (the watermark stays at its previous
            # value and the next run retries on raise).
            if cur.rowcount < 0:
                raise RuntimeError(
                    "upsert_facts_for_instrument: driver returned rowcount=-1 "
                    "after multi-row INSERT; unable to account for upsert/skip counts"
                )
            upserted += cur.rowcount

    skipped = len(rows) - upserted
    return upserted, skipped


def refresh_financial_facts(
    provider: SecFundamentalsProvider,
    conn: psycopg.Connection[tuple],
    symbols: Sequence[tuple[str, int, str]],
    *,
    fetch_workers: int = 8,
) -> FactsRefreshSummary:
    """Fetch and store XBRL facts for all given symbols.

    Parameters
    ----------
    symbols:
        List of (symbol, instrument_id, cik) tuples.
    fetch_workers:
        Threadpool size for the SEC fetch+parse phase. The shared
        process-wide throttle (``_PROCESS_RATE_LIMIT_CLOCK`` in
        ``sec_edgar.py``) keeps aggregate request rate at SEC's 10
        req/s ceiling regardless. Default 8 saturates the ceiling at
        the typical 0.11s floor + 800ms RTT (#728, #761).

    Pipeline shape:
      * **Fetch + parse** runs in parallel via ``concurrent_iter``.
        Each worker fetches one issuer's ``companyfacts`` JSON over
        HTTP (rate-limited by the shared throttle) and parses it
        into ``(facts, catalog)`` tuples. SEC response time (~800ms)
        overlaps across workers.
      * **Upsert** consumes results streaming-style as workers
        complete. ``psycopg.Connection`` is not thread-safe; per-
        instrument ``conn.transaction()`` blocks must remain on the
        caller's single thread. Each upsert is its own savepoint so
        a single bad row can't roll back the whole batch. It stores
        the retention window and normalises the instrument from the
        payload (#1620, :func:`store_and_normalise_payload`).

    Memory bound: only ``fetch_workers`` parsed payloads are
    in-flight at any moment — the streaming iterator yields each
    result as it completes and the upsert drains it before the next
    arrives. Pre-#761 streaming refactor, the implementation
    materialised every ``(facts, catalog)`` pair in a list before
    starting any upsert, scaling memory with the full batch.

    Transaction discipline: ``start_ingestion_run`` writes its row,
    then we ``commit()`` before the multi-second parallel fetch
    starts so the session is not idle-in-transaction across the
    whole batch (mirrors the per-CIK pattern in ``sec_incremental``).
    Each per-instrument upsert opens its own ``conn.transaction()``
    block; the final ``finish_ingestion_run`` updates the ledger row
    and is committed at function exit.

    Pre-#761 the loop ran fetch + upsert sequentially per CIK, using
    only ~10% of SEC's allowed budget. Smoke test on a 77-issuer
    slice: 17.3s wall clock = 4.45 req/s, ~10x sequential.
    """
    from app.providers.concurrent_fetch import concurrent_iter

    run_id = start_ingestion_run(
        conn,
        source="sec_edgar",
        endpoint="/api/xbrl/companyfacts",
        instrument_count=len(symbols),
    )
    # Commit the ledger row so the parallel fetch phase below does
    # not run inside an idle-in-transaction window. ``conn.commit()``
    # closes the implicit read tx the planner opened too — codex
    # review medium #1.
    conn.commit()

    total_upserted = 0
    total_skipped = 0
    failed = 0
    total = len(symbols)
    done = 0
    periods = NormalizationSummary(0, 0, 0)

    def _fetch_one(
        triple: tuple[str, int, str],
    ) -> tuple[list[Any], list[Any]] | None:
        symbol, _, cik = triple
        # #451 Phase A — combined fetch returns both facts and
        # catalogue entries from one HTTP round-trip. Fall back to
        # ``extract_facts`` for test stubs that haven't implemented
        # the combined helper yet.
        if hasattr(provider, "extract_facts_and_catalog"):
            facts, catalog = provider.extract_facts_and_catalog(symbol, cik)
            return list(facts), list(catalog)
        else:
            facts = provider.extract_facts(symbol, cik)  # type: ignore[attr-defined]
            return list(facts), []

    # Streaming pipeline — yields ``((symbol, instrument_id, cik),
    # (facts, catalog) | None)`` as each fetch completes. Memory
    # bounded to ``fetch_workers`` payloads in-flight.
    for triple, fetch_result in concurrent_iter(
        _fetch_one,
        list(symbols),
        max_workers=fetch_workers,
        log_label="refresh_financial_facts.fetch",
    ):
        done += 1
        symbol, instrument_id, cik = triple
        if fetch_result is None:
            failed += 1
            logger.warning(
                "SEC facts fetch failed for %s (CIK %s) — see prior traceback",
                symbol,
                cik,
            )
            report_progress(done, total)
            continue
        facts, catalog_entries = fetch_result
        if not facts:
            logger.info("No XBRL facts for %s (CIK %s)", symbol, cik)
            report_progress(done, total)
            continue
        try:
            with conn.transaction():
                upserted, skipped, normalised = store_and_normalise_payload(
                    conn, instrument_id=instrument_id, facts=facts, ingestion_run_id=run_id
                )
                if catalog_entries:
                    upsert_concept_catalog(conn, entries=catalog_entries)
                total_upserted += upserted
                total_skipped += skipped
                periods = _add_summaries(periods, normalised)
                logger.info(
                    "SEC facts for %s: %d upserted, %d skipped, %d catalog concepts",
                    symbol,
                    upserted,
                    skipped,
                    len(catalog_entries),
                )
        except NormaliseFailed:
            # #1620: the transaction rolled the window write back; the normaliser logged the traceback.
            failed += 1
            logger.warning("SEC facts for %s: normalisation failed; write rolled back", symbol)
        except Exception:
            failed += 1
            logger.exception("Failed to upsert SEC facts for %s", symbol)
        report_progress(done, total)

    report_progress(total, total, force=True)

    status = "success" if failed == 0 else ("partial" if total_upserted > 0 else "failed")
    finish_ingestion_run(
        conn,
        run_id=run_id,
        status=status,
        rows_upserted=total_upserted,
        rows_skipped=total_skipped,
        error=f"{failed} symbols failed" if failed > 0 else None,
    )

    return FactsRefreshSummary(
        symbols_attempted=len(symbols),
        facts_upserted=total_upserted,
        facts_skipped=total_skipped,
        symbols_failed=failed,
        periods=periods,
    )


# ============================================================================
# Section 3: Period normalization (was financial_normalization.py)
# ============================================================================


@dataclass(frozen=True)
class FactRow:
    """Minimal fact representation for normalization (subset of DB columns)."""

    concept: str
    unit: str
    period_start: date | None
    period_end: date
    val: Decimal
    frame: str | None
    form_type: str
    fiscal_year: int
    fiscal_period: str
    accession_number: str
    filed_date: date


# Build reverse map: XBRL tag -> (canonical_column, priority_index)
# Lower priority_index = higher priority.
_TAG_TO_COLUMN: dict[str, tuple[str, int]] = {}
for _col_name, _tags in TRACKED_CONCEPTS.items():
    for _idx, _tag in enumerate(_tags):
        _TAG_TO_COLUMN[_tag] = (_col_name, _idx)

# #3921 — the be_x parts and the NCI attach to a period at its end but never define one. Filers tag them at
# off-period instants (a preferred issuance after quarter end, an acquisition date); as boundary facts they moved a
# quarter's end and minted FY rows that displaced the real period in the merge (the full-population A/B).
_PERIOD_PART_COLUMNS: frozenset[str] = frozenset(
    {"minority_interest", "deferred_tax_liabilities", "investment_tax_credit", "preferred_stock"}
)


def _defines_period(concept: str) -> bool:
    """Whether a fact of ``concept`` can set a period's boundary: a mapped concept other than a #3921 part."""
    mapping = _TAG_TO_COLUMN.get(concept)
    return mapping is not None and mapping[0] not in _PERIOD_PART_COLUMNS


# DEI cover-page public-float concept (#735). Deliberately NOT in
# _TAG_TO_COLUMN — it is projected by an FY-only overlay so its
# cover-page period_end (issuer Q2-end) never lifts the FY anchor (#558).
_DEI_PUBLIC_FLOAT_CONCEPT = "EntityPublicFloat"

# Financial columns that are flow items (income/CF -- get summed in TTM).
# Balance sheet items are point-in-time (latest value used in TTM).
_FLOW_COLUMNS: frozenset[str] = frozenset(
    {
        "revenue",
        "cost_of_revenue",
        "gross_profit",
        "operating_income",
        "net_income",
        "eps_basic",
        "eps_diluted",
        "research_and_dev",
        "sga_expense",
        "depreciation_amort",
        "interest_expense",
        "income_tax",
        "sbc_expense",
        "operating_cf",
        "investing_cf",
        "financing_cf",
        "capex",
        "dividends_paid",
        "dps_declared",
        "buyback_spend",
        # shares_basic/shares_diluted are weighted averages for a period, so they
        # belong to the period, but TTM uses latest rather than sum.
        # Tier 1 + Tier 2 expansion (#732) — flow items.
        "comprehensive_income",
        "intangible_amortization",
        "deferred_income_tax",
        "other_nonoperating_income",
        # #3913 — JKP NI* inputs (IB, discontinued operations, extraordinary items).
        "income_continuing_ops",
        "discontinued_ops",
        "extraordinary_items",
    }
)

_BALANCE_SHEET_COLUMNS: frozenset[str] = frozenset(
    {
        "total_assets",
        "total_liabilities",
        "shareholders_equity",
        "cash",
        "long_term_debt",
        "short_term_debt",
        "shares_outstanding",
        "inventory",
        "receivables",
        "payables",
        "goodwill",
        "ppe_net",
        # Ownership / capital structure (#731).
        "treasury_shares",
        "shares_authorized",
        "shares_issued",
        "retained_earnings",
        # Tier 1 + Tier 2 expansion (#732) — point-in-time items.
        # antidilutive_securities is a weighted-average share-equivalent
        # count; treated as point-in-time so the Q4-derivation copy
        # loop carries the FY value forward without a Q4 = FY - Q123
        # subtraction (same handling as shares_basic / shares_diluted
        # via the explicit copy at lines ~935–938).
        "assets_current",
        "liabilities_current",
        "cash_restricted",
        "additional_paid_in_capital",
        "accumulated_oci",
        "antidilutive_securities",
        # #3921 — JKP be_x parts and the NCI subtracted from the NCI-inclusive equity fallback.
        "minority_interest",
        "deferred_tax_liabilities",
        "investment_tax_credit",
        "preferred_stock",
    }
)

# #2182 part B — the balance-sheet cells a row with ``balance_sheet_presented=False``
# must not overwrite in canonical. Excludes antidilutive_securities: it sits in
# _BALANCE_SHEET_COLUMNS only for the Q4 copy, but its concept is a DURATION fact
# (reported with every income statement, so it IS observed on a P−2 row).
_PRESERVED_WHEN_UNPRESENTED_COLUMNS: frozenset[str] = _BALANCE_SHEET_COLUMNS - {"antidilutive_securities"}

# #2182 — per-share columns and their storage bound: NUMERIC(12,4) (sql/032) holds
# |v| < 10^8. See _per_share_value_is_representable.
_PER_SHARE_COLUMNS: frozenset[str] = frozenset({"eps_basic", "eps_diluted", "dps_declared"})
_PER_SHARE_VALUE_BOUND = Decimal("1e8")
_PER_SHARE_SCALE = Decimal("0.0001")

# #3920 — the unit each column kind takes; see _fact_unit_fits_column. Every tracked column not named here as
# per-share, a share count or a ratio is monetary.
_PER_SHARE_UNIT_COLUMNS: frozenset[str] = _PER_SHARE_COLUMNS | {"dps_cash_paid", "dividends_payable_per_share"}
_SHARE_COUNT_COLUMNS: frozenset[str] = frozenset(
    {
        "shares_basic",
        "shares_diluted",
        "shares_outstanding",
        "shares_issued_new",
        "buyback_shares",
        "treasury_shares",
        "shares_authorized",
        "shares_issued",
        "antidilutive_securities",
    }
)
_RATIO_COLUMNS: frozenset[str] = frozenset({"effective_tax_rate"})
_MONETARY_COLUMNS: frozenset[str] = (
    frozenset(TRACKED_CONCEPTS) - _PER_SHARE_UNIT_COLUMNS - _SHARE_COUNT_COLUMNS - _RATIO_COLUMNS
)

# #3344 — EPS column -> the weighted-average share column it divides by (ASC 260).
# See _eps_facts_contradicting_identity.
_EPS_SHARES_COLUMN: dict[str, str] = {"eps_basic": "shares_basic", "eps_diluted": "shares_diluted"}
_EPS_IDENTITY_BOUND = Decimal("1e5")
_DEI_SHARES_OUTSTANDING_CONCEPT = "EntityCommonStockSharesOutstanding"
# #3922 — see _share_counts_contradicting_cover. Fixed by construction (no source rule exists):
# scripts/measure_3922_shares_vs_cover.py prints the population's excess bands.
_BALANCE_SHARES_CONCEPT = "CommonStockSharesOutstanding"
COVER_BRACKET_EXCESS_BOUND = Decimal("0.05")

# Fiscal period label -> (period_type, fiscal_quarter)
_FP_MAP: dict[str, tuple[str, int | None]] = {
    "Q1": ("Q1", 1),
    "Q2": ("Q2", 2),
    "Q3": ("Q3", 3),
    "Q4": ("Q4", 4),
    "FY": ("FY", None),
}

# #1835 — canonical XBRL context-duration window (days, inclusive) per period
# type, used to admit a duration fact's value to that period's flow columns.
# This is the authoritative YTD-disambiguation signal: the SEC Frames-API
# ``frame`` label is a cross-sectional "one fact per filer, last filed"
# comparability tag (data.sec.gov/api/xbrl/frames), NOT a per-issuer period
# key — 43% of genuine annual flow facts carry ``frame=NULL`` (full-pop scan
# 2026-06-29) and were wrongly dropped, while quarter-duration facts mislabeled
# fp=FY carried a quarterly frame and polluted FY rows. Quarter window
# [60,120] is the settled convention (sec_fundamentals._ttm_from_quarters);
# annual 365±30 = [335,395] is the SEC frames annual tolerance — together they
# reject 3mo (~91d), 6mo Q2-YTD (~182d) and 9mo Q3-YTD (~273d) durations.
_FLOW_DURATION_DAYS: dict[str, tuple[int, int]] = {
    "FY": (335, 395),
    "Q1": (60, 120),
    "Q2": (60, 120),
    "Q3": (60, 120),
    "Q4": (60, 120),
}


@dataclass
class PeriodRow:
    """Wide period row ready for insertion into financial_periods_raw."""

    period_end_date: date
    period_type: str
    fiscal_year: int
    fiscal_quarter: int | None
    period_start_date: date | None
    months_covered: int | None

    # Financial columns -- all optional
    revenue: Decimal | None = None
    cost_of_revenue: Decimal | None = None
    gross_profit: Decimal | None = None
    operating_income: Decimal | None = None
    net_income: Decimal | None = None
    eps_basic: Decimal | None = None
    eps_diluted: Decimal | None = None
    research_and_dev: Decimal | None = None
    sga_expense: Decimal | None = None
    depreciation_amort: Decimal | None = None
    interest_expense: Decimal | None = None
    income_tax: Decimal | None = None
    shares_basic: Decimal | None = None
    shares_diluted: Decimal | None = None
    sbc_expense: Decimal | None = None

    total_assets: Decimal | None = None
    total_liabilities: Decimal | None = None
    shareholders_equity: Decimal | None = None
    cash: Decimal | None = None
    long_term_debt: Decimal | None = None
    short_term_debt: Decimal | None = None
    shares_outstanding: Decimal | None = None
    inventory: Decimal | None = None
    receivables: Decimal | None = None
    payables: Decimal | None = None
    goodwill: Decimal | None = None
    ppe_net: Decimal | None = None

    operating_cf: Decimal | None = None
    investing_cf: Decimal | None = None
    financing_cf: Decimal | None = None
    capex: Decimal | None = None
    dividends_paid: Decimal | None = None
    dps_declared: Decimal | None = None
    buyback_spend: Decimal | None = None

    # Ownership / capital structure (#731). Treasury and authorised /
    # issued counts populate the ownership reporting card (#729);
    # retained_earnings rounds out the equity slice.
    treasury_shares: Decimal | None = None
    shares_authorized: Decimal | None = None
    shares_issued: Decimal | None = None
    retained_earnings: Decimal | None = None

    # DEI cover-page public float (#735). Annual-only — projected by an
    # FY-only overlay in _derive_periods_from_facts, NEVER via _TAG_TO_COLUMN
    # (its period_end is the issuer Q2-end, not the FY anchor — see #558).
    public_float_usd: Decimal | None = None

    # Tier 1 + Tier 2 allowlist expansion (#732). Working-capital,
    # liquidity, comprehensive income, intangible amortisation,
    # deferred-tax, paid-in capital, accumulated OCI, antidilutive
    # share-equivalent count.
    assets_current: Decimal | None = None
    liabilities_current: Decimal | None = None
    cash_restricted: Decimal | None = None
    comprehensive_income: Decimal | None = None
    intangible_amortization: Decimal | None = None
    deferred_income_tax: Decimal | None = None
    other_nonoperating_income: Decimal | None = None
    additional_paid_in_capital: Decimal | None = None
    accumulated_oci: Decimal | None = None
    antidilutive_securities: Decimal | None = None

    # #3913 — JKP NI* inputs; sql/522's financial_periods_ttm.ni_star_ttm combines them per quarter.
    income_continuing_ops: Decimal | None = None
    discontinued_ops: Decimal | None = None
    extraordinary_items: Decimal | None = None

    # #3921 — JKP be_x parts; sql/524's financial_periods_ttm.book_equity combines them with shareholders_equity.
    minority_interest: Decimal | None = None
    deferred_tax_liabilities: Decimal | None = None
    investment_tax_credit: Decimal | None = None
    preferred_stock: Decimal | None = None

    # Provenance
    source: str = "sec_edgar"
    source_ref: str = ""
    reported_currency: str = "USD"
    form_type: str | None = None
    filed_date: date | None = None
    is_restated: bool = False
    is_derived: bool = False
    # #2182 part B — False when no retained filing PRESENTS a balance sheet at this
    # period_end (Reg S-X 3-01(a)): the row's instant columns are then unobserved,
    # not absent, and the canonical merge must not overwrite durable history with them.
    balance_sheet_presented: bool = True
    # #3947 A3 — the facts a ``dps_declared`` value was computed from (selected fact, YTD resolver inputs, or a
    # derived Q4's FY and Q1–Q3 leaves). Not persisted.
    dps_leaves: tuple[FactRow, ...] = field(default=(), compare=False, repr=False)
    # #3914 — the fact that filled each non-DPS column, for the FY-basis Q4 derivation. Not persisted.
    leaves: dict[str, FactRow] = field(default_factory=dict, compare=False, repr=False)
    # #3916 — the us-gaap concept ``dividends_paid`` was read from (a derived Q4's weakest operand); None when NULL.
    dividends_paid_concept: str | None = None
    # #3921 — which of EQUITY_PARENT, EQUITY_PARENT_FROM_NCI_INCLUSIVE, EQUITY_NCI_INCLUSIVE supplied
    # ``shareholders_equity``; None when NULL.
    shareholders_equity_concept: str | None = None


def _months_between(start: date | None, end: date) -> int | None:
    """Approximate months between two dates."""
    if start is None:
        return None
    delta_days = (end - start).days
    if delta_days <= 0:
        return None
    return round(delta_days / 30.44)


# #2036 — the D&A component concept captured raw-only (see
# RAW_ONLY_CONCEPTS in sec_fundamentals.py). Resolved at derive time and
# summed with ``intangible_amortization``; never a PeriodRow column.
_DA_COMPONENT_CONCEPT = "Depreciation"

# Sanity bounds for cumulative candidates in the YTD pool: one quarter
# (60d) up to a mislabeled-annual (400d) span.
_YTD_POOL_DAYS = (60, 400)


def _build_ytd_pools(
    facts: Sequence[FactRow],
) -> dict[str, list[FactRow]]:
    """Collect duration facts usable as YTD cumulatives, keyed by canonical
    column name (for ``_TAG_TO_COLUMN`` flow concepts) or by the raw-only
    concept name itself.

    Source rule (#2036): interim cash-flow statements are YTD-only
    (17 CFR 210.10-01(c)(3)), so a 10-Q's cash-flow duration facts span
    FY-start → quarter-end (Q2 ≈ 182d, Q3 ≈ 273d) and are rejected by the
    #1835 per-period duration guard. They are not junk — they are the
    cumulatives ``_fill_from_ytd`` subtracts. Keyed purely by concept →
    pool; (fy, fp) labels are ignored here because comparative re-stamps
    (#682) make them unreliable — date arithmetic below is the truth.
    """
    pools: dict[str, list[FactRow]] = defaultdict(list)
    lo, hi = _YTD_POOL_DAYS
    for fact in facts:
        if fact.period_start is None:
            continue
        days = (fact.period_end - fact.period_start).days
        if not (lo <= days <= hi):
            continue
        if fact.concept in RAW_ONLY_CONCEPTS:
            pools[fact.concept].append(fact)
            continue
        mapping = _TAG_TO_COLUMN.get(fact.concept)
        if mapping is not None and mapping[0] in _FLOW_COLUMNS:
            pools[mapping[0]].append(fact)
    return pools


def _resolve_flow_value(
    candidates: list[FactRow] | None,
    *,
    period_type: str,
    period_end: date,
) -> Decimal | None:
    """Resolve a flow value for one period from a cumulative pool (see :func:`_resolve_flow_leaves`)."""
    resolved = _resolve_flow_leaves(candidates, period_type=period_type, period_end=period_end)
    return None if resolved is None else resolved[0]


def _resolve_flow_leaves(
    candidates: list[FactRow] | None,
    *,
    period_type: str,
    period_end: date,
) -> tuple[Decimal, tuple[FactRow, ...]] | None:
    """Resolve a flow value for one period from a cumulative pool, with the facts it combined (#3947 A3).

    Two branches, both anchored on facts whose ``period_end`` equals the
    row's canonical end:

    1. direct — a fact whose span matches the period's own
       ``_FLOW_DURATION_DAYS`` window (used by the component fallback,
       where no column pick ran);
    2. de-cumulated — ``cur − prev`` where prev shares concept, unit and
       ``period_start`` (the FY anchor) with cur and ends one quarter
       (60–120d) before it. Same-concept + same-unit is load-bearing:
       mixing alias concepts or units across the subtraction fabricates
       values (Codex ckpt-1 Medium).

    Candidate preference mirrors the canonical-facts rule: concept
    priority (``_TAG_TO_COLUMN`` index, raw-only concepts rank equal),
    then ``filed_date DESC`` so amendments win.
    """
    if not candidates:
        return None

    def _prio(fact: FactRow) -> int:
        mapping = _TAG_TO_COLUMN.get(fact.concept)
        return mapping[1] if mapping is not None else 0

    ending_here = sorted(
        (f for f in candidates if f.period_end == period_end),
        key=lambda f: (_prio(f), -f.filed_date.toordinal(), f.accession_number),
    )
    lo, hi = _FLOW_DURATION_DAYS[period_type]
    for cur in ending_here:
        days = (cur.period_end - cur.period_start).days  # type: ignore[operator]
        if lo <= days <= hi:
            return cur.val, (cur,)
    if period_type == "FY":
        return None
    for cur in ending_here:
        prevs = sorted(
            (
                p
                for p in candidates
                if p.concept == cur.concept
                and p.unit == cur.unit
                and p.period_start == cur.period_start
                and 60 <= (cur.period_end - p.period_end).days <= 120
            ),
            key=lambda p: (p.filed_date, p.accession_number),
            reverse=True,
        )
        if prevs:
            return cur.val - prevs[0].val, (cur, prevs[0])
    return None


# Plausible range for a DERIVED fiscal-year label (#2192). Must match the
# CHECK added in sql/243_fiscal_year_range_check.sql — a label outside it
# now fails the insert, so the normalizer has to refuse the stamp BEFORE it
# becomes a label or an anchor.
#
# Source rule: SEC companyfacts `fy` is the filing's DEI
# DocumentFiscalYearFocus (#682) and SEC republishes whatever the filer
# tagged, errors included — verified against data.sec.gov, which itself
# serves PRTH fy=43830 (the Excel serial for its own 2019-12-31 period end),
# WTBA fy=2107, and `fy: 0` for facts from filings with no fiscal-period
# focus. The stamp is therefore untrusted INPUT, not a given.
_FISCAL_YEAR_MIN = 1995
_FISCAL_YEAR_MAX = 2100


def _is_plausible_fiscal_year(fy: int | None) -> bool:
    """True when a SEC ``fy`` stamp can be used as a fiscal-year label (#2192)."""
    return fy is not None and _FISCAL_YEAR_MIN <= fy <= _FISCAL_YEAR_MAX


def _resolve_period_fiscal_year(
    anchor_fy: dict[tuple[str, date], int],
    period_type: str,
    period_end: date,
    stamped_fy: int,
) -> int:
    """Re-derive a fiscal period's fiscal_year from its own ``period_end`` (#1914).

    SEC XBRL re-stamps every prior-year comparative in a 10-K with the FILING's
    ``fy``, so the stamp is only reliable for the filing's OWN primary period.
    ``anchor_fy`` maps ``(period_type, primary_period_end) -> fy`` for every
    period_end that was some retained filing's primary (max) period — where the
    stamp is authoritative.

    - Exact hit: the ``period_end`` was itself a filing's primary → use that fy.
    - Comparative-only ``period_end`` (its own filing aged out of the raw store):
      carry the issuer's fiscal-year convention by calendar-year delta from the
      nearest same-``period_type`` anchor. This is correct for off-December
      (e.g. Feb) fiscal-year-enders because consecutive fiscal years' primary
      period_ends are ~one calendar year apart.
    - No anchor at all (degenerate — no primary of this period_type in store):
      fall back to the SEC stamp.

    Source rule: SEC companyfacts ``fy`` is the filing's context, not the fact's
    period (#682); DocumentFiscalYearFocus for a filing's own primary period is
    authoritative; Reg S-X 210.3-02 makes the comparatives real, consecutive
    annual periods.

    #2192: "authoritative" still means "as tagged by the filer", so both
    stamp-returning paths are guarded. ``anchor_fy`` is pre-filtered by the
    caller, so a direct hit is already plausible; the final fallback is not,
    and an implausible stamp with no anchor to fall back on degrades to the
    period_end's own calendar year rather than poisoning the label.
    """
    direct = anchor_fy.get((period_type, period_end))
    if direct is not None:
        return direct
    same_type = [(pe, fy) for (pt, pe), fy in anchor_fy.items() if pt == period_type]
    if same_type:
        pe, fy = min(same_type, key=lambda c: (abs(c[0].year - period_end.year), c[0]))
        return fy - (pe.year - period_end.year)
    return stamped_fy if _is_plausible_fiscal_year(stamped_fy) else period_end.year


def _resolve_quarter_label_conflicts(
    candidates: dict[tuple[str, date], list[tuple[int, list[FactRow]]]],
) -> list[tuple[str, date, int, list[FactRow]]]:
    """One quarter row per real period ``(period_type, period_end)`` (#2182 item 3).

    The quarter path builds one row per ``(stamped fy, fp)``. When two filings stamp
    the SAME quarter with different ``fy`` — a later 10-Q whose only retained facts
    for that fp are its prior-year comparative (Rule 10-01(c)), or a 10-Q/A that
    re-tags the year — both rows reach the canonical merge as winners of distinct
    labels with one primary key, and the upsert fails with ``CardinalityViolation``,
    dropping the whole instrument.

    The stamp is only authoritative for a filing's own primary period (#682), so it
    cannot arbitrate here. The label is the one the issuer's convention gives this
    period_end: the calendar-year delta from the nearest unconflicted quarter of the
    same period_type (``_resolve_period_fiscal_year``). If that names none of the
    candidates, the latest-filed candidate wins (the #1914 anchor tiebreak). Facts of
    every candidate merge into the one row, latest-filed first per concept, as the
    FY path does. Keys with a single candidate pass through unchanged.

    Input maps key -> [(fiscal_year, canonical_facts sorted filed DESC)]; output is
    (period_type, period_end, fiscal_year, canonical_facts) in input key order.
    """
    anchors = {key: cands[0][0] for key, cands in candidates.items() if len(cands) == 1}
    out: list[tuple[str, date, int, list[FactRow]]] = []
    for (period_type, period_end), cands in candidates.items():
        if len(cands) == 1:
            out.append((period_type, period_end, cands[0][0], cands[0][1]))
            continue
        latest_fy = max(cands, key=lambda c: (c[1][0].filed_date, c[1][0].accession_number))[0]
        expected = _resolve_period_fiscal_year(anchors, period_type, period_end, latest_fy)
        fiscal_year = expected if expected in {c[0] for c in cands} else latest_fy
        merged = sorted(
            (f for c in cands for f in c[1]), key=lambda f: (f.filed_date, f.accession_number), reverse=True
        )
        logger.info(
            "quarter fiscal_year conflict (#2182): %s %s stamped %s; keeping fy=%s",
            period_type,
            period_end,
            sorted(c[0] for c in cands),
            fiscal_year,
        )
        out.append((period_type, period_end, fiscal_year, merged))
    return out


def _fy_period_is_presented(facts: Sequence[FactRow], primary_end_by_accession: dict[str, date]) -> bool:
    """Whether any filing actually REPORTS this FY period, rather than only touching it (#2182).

    Source rule (Reg S-X): a 10-K presents balance sheets for the two most recent
    fiscal years (Rule 3-01(a)) and income / cash-flow statements for three
    (Rule 3-02(a)). The equity rollforward (Rule 3-04) and the cash-flow statement
    also carry the OPENING balance of the earliest year, i.e. an instant fact at an
    end date up to three years before the filing's primary year. Those opening
    balances are true figures but they do not report that year; with
    ``financial_facts_raw`` retention-swept to the latest 3 10-Ks, they are the only
    facts left for aged years, and minting a row from them overwrites the durable
    canonical history with a near-empty row (AAPL FY2020 from the FY2023 10-K).

    So a period is presented when any of its facts is an annual DURATION (always a
    reported statement — deliberately not distance-bounded, so transition periods
    and recast years are never dropped), or an INSTANT no more than one fiscal year
    before its own accession's primary end. "One fiscal year" is the annual window
    upper bound already used to admit annual durations, so 52/53-week years pass.
    Non-presented facts still contribute values to a row that a presented fact mints.
    """
    max_year_days = _FLOW_DURATION_DAYS["FY"][1]
    for fact in facts:
        # Any duration here is ANNUAL: the caller passes facts from the fp=FY
        # groups, which the #1835 duration guard already restricted to the
        # _FLOW_DURATION_DAYS["FY"] span.
        if fact.period_start is not None:
            return True
        primary_end = primary_end_by_accession.get(fact.accession_number)
        if primary_end is None or (primary_end - fact.period_end).days <= max_year_days:
            return True
    return False


def _fy_balance_sheet_is_presented(facts: Sequence[FactRow], primary_end_by_accession: dict[str, date]) -> bool:
    """Whether any retained filing presents a BALANCE SHEET at this FY period_end (#2182 part B).

    Rule 3-01(a) balance sheets cover the two most recent fiscal years, one year
    fewer than the Rule 3-02(a) income statements. So the earliest income-statement
    year of the oldest retained 10-K (P−2) mints a row whose only instants are
    3-04 / cash-flow opening balances, and whose balance-sheet columns are therefore
    UNOBSERVED in raw rather than absent from the filing record.

    Evidence of a presented balance sheet is an instant of a concept mapped to
    ``total_assets`` (today only ``Assets``: the Rule 5-02.18 total-assets caption; a
    3-04 rollforward reconciles equity captions only) within one fiscal year of
    its own accession's primary end, the same window ``_fy_period_is_presented``
    uses. Fail-closed: without a known primary end the answer is False, which only
    makes the canonical merge keep a cell it already holds, never NULL one.
    """
    max_year_days = _FLOW_DURATION_DAYS["FY"][1]
    for fact in facts:
        if fact.period_start is not None or _TAG_TO_COLUMN.get(fact.concept, ("",))[0] != "total_assets":
            continue
        primary_end = primary_end_by_accession.get(fact.accession_number)
        if primary_end is not None and 0 <= (primary_end - fact.period_end).days <= max_year_days:
            return True
    return False


def _per_share_value_is_representable(fact: FactRow) -> bool:
    """False for a per-share fact whose value cannot be a per-share amount.

    #2182 — some filers tag a weighted-average share count as
    ``EarningsPerShareDiluted`` (ICE 2016 10-Qs: 120,000,000; LNG 2012–2014:
    131,107,000…). SEC companyfacts carries the value as filed. No US-GAAP DQC rule
    checks EPS (XBRL US DQC_0130, EPS = earnings ÷ weighted-average shares, is
    IFRS-only), so the bound is fixed by construction: the per-share columns'
    declared domain, NUMERIC(12,4) (sql/032). A value outside that domain cannot be
    stored, and before this check it failed the whole instrument's normalization.
    Dropping the fact here, not the cell later, lets a correct fact for the same
    period (another filing, or a lower-priority tag) fill the column. It also
    keeps Q4 = FY − Q1 − Q2 − Q3 from subtracting a share count.
    """
    mapping = _TAG_TO_COLUMN.get(fact.concept)
    if mapping is None or mapping[0] not in _PER_SHARE_COLUMNS:
        return True
    # Postgres rounds half away from zero to the column scale, then requires the
    # rounded |value| < 10^8 — so 99999999.99995 overflows.
    return abs(fact.val).quantize(_PER_SHARE_SCALE, rounding=ROUND_HALF_UP) < _PER_SHARE_VALUE_BOUND


def _fact_period_ended_by_filing(fact: FactRow) -> bool:
    """False for a fact whose context ends after the filing that reports it.

    #3547 — a filing cannot report actuals for a period that has not ended when it
    is filed. ``xs:date`` contexts carry no semantic bound (sec-edgar skill §7.16),
    so future contexts arrive as valid XBRL: forward-looking disclosures (PMT
    ``LongTermDebt`` at debt-maturity instants through 2030, ASC 350 expected
    amortisation, an estimated annual ETR in a Q1 10-Q) and filer date typos
    (BCML 2034-06-30 in a 2024 10-Q). Left in, one such fact wins the
    ``max(period_end)`` primary-period anchor and relabels the whole filing — PMT's
    2024 quarters were stored at 2030. Rule fixed by construction; the raw layer
    keeps the fact as filed, only period derivation ignores it.
    """
    return fact.period_end <= fact.filed_date


def _fact_unit_fits_column(fact: FactRow, reported_currency: str) -> bool:
    """False for a monetary or per-share fact whose unit is not that kind's.

    #3920 — the extractor admits ``USD``, ``USD/shares``, ``shares`` and ``pure``
    for every concept (``_UNIT_PRIORITY``), so nothing bound a unit to the field
    it fills: a ``Revenues`` fact tagged in ``shares`` filled ``revenue``, and
    could displace the currency fact for the same period. A monetary column
    (and a raw-only concept, all monetary) takes only the reported currency; a
    per-share column only ``<currency>/shares``. Share-count and ``pure``
    columns are not checked.
    """
    if fact.concept in RAW_ONLY_CONCEPTS:
        return fact.unit == reported_currency
    mapping = _TAG_TO_COLUMN.get(fact.concept)
    if mapping is None:
        return True
    if mapping[0] in _PER_SHARE_UNIT_COLUMNS:
        return fact.unit == f"{reported_currency}/shares"
    if mapping[0] in _MONETARY_COLUMNS:
        return fact.unit == reported_currency
    return True


def _eps_facts_contradicting_identity(facts: Sequence[FactRow]) -> set[int]:
    """Indexes of EPS facts the same filing's own earnings and share count refute.

    #3344 — filers also tag EPS that fits NUMERIC(12,4) but is off by the
    statement's "in millions" scale (HAL 2024 10-Qs: 680,000 for $0.68; BBWI
    2010–2015; HIG, SKYT, WH, KLXE) or is a share count (SGRP, EPOW, NXPL). The
    unit is ``USD/shares`` on every one of them, so the unit cannot discriminate.

    Source rule: ASC 260-10-45-10 — basic EPS = income available to common ÷
    weighted-average shares (diluted: ASC 260-10-45-16). The check reads the
    same accession and period's ``NetIncomeLoss`` and weighted-average share
    count and drops the EPS fact when ``|EPS × shares ÷ NI| ≥ 10^5``.

    The bound is fixed by construction, one decade inside the 10^6 "in
    millions" scale error it targets. The 10^3 ("in thousands") class is NOT
    caught on purpose: NetIncomeLoss is not the ASC 260 numerator (preferred
    dividends and NCI sit between them, ASC 260-10-45-11), so a near-zero NI
    puts EPS-correct facts at 10^3–10^4 (GNLN, PSEC, LAND, BGDE).

    The identity says one of three facts is wrong, not which one. Most failures
    are a share count scaled by 10^3 or 10^6 with EPS correct (FRHC, AIG, BV).
    So EPS is dropped only when the cover page's
    ``dei:EntityCommonStockSharesOutstanding`` in the same accession is within
    10× of the share count. A split between the period end and the cover date
    breaks that match, and the fact is then kept. Missing inputs also keep it.
    """
    # A key holding two different values in one filing is ambiguous; it is skipped.
    numerators: dict[tuple[str, date | None, date], set[Decimal]] = defaultdict(set)
    shares: dict[tuple[str, str, date | None, date], set[Decimal]] = defaultdict(set)
    cover_shares: dict[str, set[Decimal]] = defaultdict(set)
    for f in facts:
        mapping = _TAG_TO_COLUMN.get(f.concept)
        column = mapping[0] if mapping is not None else None
        if column == "net_income" and f.unit == "USD":
            numerators[(f.accession_number, f.period_start, f.period_end)].add(f.val)
        elif column is not None and column in _EPS_SHARES_COLUMN.values() and f.unit == "shares":
            shares[(column, f.accession_number, f.period_start, f.period_end)].add(f.val)
        elif f.concept == _DEI_SHARES_OUTSTANDING_CONCEPT and f.unit == "shares" and f.val > 0:
            cover_shares[f.accession_number].add(f.val)

    refuted: set[int] = set()
    for i, f in enumerate(facts):
        mapping = _TAG_TO_COLUMN.get(f.concept)
        if mapping is None or mapping[0] not in _EPS_SHARES_COLUMN or f.unit != "USD/shares" or f.val == 0:
            continue
        ni_vals = numerators.get((f.accession_number, f.period_start, f.period_end), set())
        sh_vals = shares.get((_EPS_SHARES_COLUMN[mapping[0]], f.accession_number, f.period_start, f.period_end), set())
        covers = cover_shares.get(f.accession_number)
        if len(ni_vals) != 1 or len(sh_vals) != 1 or not covers:
            continue
        [ni], [sh] = ni_vals, sh_vals
        if ni == 0 or sh == 0:
            continue
        if abs(f.val * sh) < _EPS_IDENTITY_BOUND * abs(ni):
            continue
        # Several cover values (one per share class) must ALL corroborate.
        if max(covers) / 10 < abs(sh) < min(covers) * 10:
            refuted.add(i)
    return refuted


def cover_bracket_excess(balance: Decimal, previous_cover: Decimal, cover: Decimal) -> Decimal:
    """How far ``balance`` sits outside [min, max] of the two cover counts, over the nearer bound (0 inside)."""
    lo, hi = min(previous_cover, cover), max(previous_cover, cover)
    if balance < lo:
        return (lo - balance) / lo
    if balance > hi:
        return (balance - hi) / hi
    return Decimal(0)


def _share_counts_contradicting_cover(facts: Sequence[FactRow]) -> set[int]:
    """Indexes of balance-sheet share counts the issuer's own cover counts refute.

    #3922 — MTD's 10-Qs tag a stale ``CommonStockSharesOutstanding`` inside
    ``ix:hidden`` (the same 21,683,802 in four quarters), while the visible
    statement of equity shows the cover count. companyfacts strips that
    dimensioned visible fact, so only the stale one reaches us.

    Source rule: none fixes this test, so it is fixed by construction. Shares
    outstanding move only by issuance and buyback. A filing's balance date P
    lies between the issuer's previous cover date (on or before P, from an
    earlier-filed accession) and this filing's cover date, so a count that moved
    one way sits inside the two cover counts. The filing's count at P is dropped
    when it sits more than ``COVER_BRACKET_EXCESS_BOUND`` outside them. Getting
    there needs gross issuance plus buyback beyond that bound inside one window.

    Only the filing's own latest instant is tested, and only when the filing
    tags another mapped fact at that date. A filing or a previous
    cover with several cover values (share classes) keeps its count, and so
    does a filing with no previous cover. A split between the covers widens
    the bracket across both scales, so it never refutes.
    """
    covers: dict[str, set[tuple[date, Decimal]]] = defaultdict(set)
    filed: dict[str, date] = {}
    balances: dict[str, list[int]] = defaultdict(list)
    # Ends at which a filing tags another mapped fact: only a count dated at such an end is tested, so dropping it
    # never moves the period a filing's row reports.
    other_ends: dict[str, set[date]] = defaultdict(set)
    for i, f in enumerate(facts):
        if _defines_period(f.concept) and f.concept != _BALANCE_SHARES_CONCEPT:
            other_ends[f.accession_number].add(f.period_end)
        if f.unit != "shares" or f.period_start is not None:
            continue
        if f.concept == _DEI_SHARES_OUTSTANDING_CONCEPT:
            covers[f.accession_number].add((f.period_end, f.val))
            filed[f.accession_number] = f.filed_date
        elif f.concept == _BALANCE_SHARES_CONCEPT:
            balances[f.accession_number].append(i)
    single = {acc: max(vals) for acc, vals in covers.items() if len({v for _, v in vals}) == 1}

    refuted: set[int] = set()
    for acc, idxs in balances.items():
        if acc not in single:
            continue
        p = max(facts[i].period_end for i in idxs)
        at_p = [i for i in idxs if facts[i].period_end == p]
        if p not in other_ends[acc] or len({facts[i].val for i in at_p}) != 1:
            continue
        balance = facts[at_p[0]].val
        _, cover = single[acc]
        earlier = [(d, filed[a], a, v) for a, (d, v) in single.items() if (filed[a], a) < (filed[acc], acc) and d <= p]
        if not earlier or balance <= 0 or cover <= 0:
            continue
        *_, previous = max(earlier)
        if previous <= 0:
            continue
        if cover_bracket_excess(balance, previous, cover) > COVER_BRACKET_EXCESS_BOUND:
            refuted.update(at_p)
    return refuted


@dataclass(frozen=True)
class DpsScaleDecision:
    """How derivation reads one ``CommonStockDividendsPerShareDeclared`` fact (#3947).

    ``value`` is what the decisions-on derivation uses: the stored value on ``keep``, value ÷ 10^scale on
    ``restore``. ``occurrences`` are the ``(document, element_ordinal)`` keys of the inline elements the fact
    matched. Amendment 1 A3 made row 8 (``mixed_scale``) a keep: the fact stays in both derivations, unverified.
    """

    action: Literal["keep", "restore"]
    reason: str
    scale: int | None
    value: Decimal
    occurrences: tuple[tuple[str, int], ...] = ()


_DPS_USD_PER_SHARE: Final = "USD/shares"
# Amendment 1 A3: decisions under which a leaf's value is known to be what the filer displayed. Every other reason
# (``untested``, ``unresolved``, ``no_match``, ``entity_mismatch``, ``mixed_scale``, ``unsupported_unit``,
# ``out_of_scope``) is unverified, and so is a leaf of another ``dps_declared`` concept (``other_concept``).
_DPS_VERIFIED_REASONS: Final = frozenset({"scaled", "unscaled", "not_inline"})


@dataclass(frozen=True)
class DpsGroupOutcome:
    """Which derivation one fiscal-year label's ``dps_declared`` cells took (#3947 Amendment 1 A3).

    ``branch`` is ``on`` (decisions-on values), ``off`` (decisions-off values) or ``kept_stored`` (the stored
    ``financial_periods`` values, for an incomplete group). ``reason`` is ``verified`` for ``on``;
    ``unverified_leaf``, ``other_concept`` or ``negative_derived`` for ``off``; ``incomplete_group`` for
    ``kept_stored``; ``structure_mismatch`` when the two derivations did not produce the same rows.
    """

    fiscal_year: int
    branch: Literal["on", "off", "kept_stored"]
    reason: str


def _gate_dps_groups(
    off: Sequence[PeriodRow],
    on: Sequence[PeriodRow],
    decisions: Mapping[FactRow, DpsScaleDecision],
    stored: Mapping[tuple[int, str, date], Decimal | None],
) -> dict[int, DpsGroupOutcome]:
    """Set each ``off`` row's ``dps_declared`` to its group's gated value; return each group's outcome.

    Spec Amendment 1 A3. ``off`` and ``on`` are the decisions-off and decisions-on derivations of the same facts
    (same rows; only ``dps_declared`` differs); ``off`` carries the leaves. ``stored`` maps ``(fiscal_year,
    period_type, period_end_date)`` to the instrument's stored ``dps_declared``. A group is a fiscal-year label's FY
    and Q1–Q4 rows:

    * **incomplete** (a stored ``(fiscal_year, period_type)`` member this derivation does not produce): a produced
      row takes the stored value of the same row (same label, type and end date); any other produced row, such as a
      #1914/#541 collision row or a new member, keeps its decisions-off value, as today;
    * **complete**: decisions-on values only when every leaf of every cell is verified and no cell is negative
      where its decisions-off cell is not (DQC.US.0015 element 5748 as a regression gate); otherwise decisions-off.

    Gating the whole group keeps a derived Q4 equal to FY − Q1 − Q2 − Q3 over the cells shown beside it.
    """

    def key(row: PeriodRow) -> tuple[int, str, date]:
        return row.fiscal_year, row.period_type, row.period_end_date

    labels = sorted({r.fiscal_year for r in off})
    if [key(r) for r in off] != [key(r) for r in on]:
        logger.error("dps A3: decisions-off and decisions-on derivations differ in rows; every group keeps off")
        return {fy: DpsGroupOutcome(fy, "off", "structure_mismatch") for fy in labels}
    # Read before any row is mutated below: ``on`` may be ``off`` itself (nothing restored), and
    # tests/test_3947_dps_group_gate.py's same-row case passes one list as both.
    on_value = {key(r): r.dps_declared for r in on}
    stored_types: dict[int, set[str]] = defaultdict(set)
    for stored_fy, kind, _ in stored:
        stored_types[stored_fy].add(kind)
    rows_by_label: dict[int, list[PeriodRow]] = defaultdict(list)
    for row in off:
        rows_by_label[row.fiscal_year].append(row)

    outcomes: dict[int, DpsGroupOutcome] = {}
    for fy in labels:
        rows = rows_by_label[fy]
        produced = {r.period_type for r in rows}
        if not stored_types[fy] <= produced:
            for row in rows:
                if key(row) in stored:
                    row.dps_declared = stored[key(row)]
            outcomes[fy] = DpsGroupOutcome(fy, "kept_stored", "incomplete_group")
            continue
        reasons: set[str] = set()
        for row in rows:
            if row.dps_declared is None:
                continue
            # Every derivation writer of the cell sets its leaves (_build_period_row, the YTD fill, the Q4
            # derivation); a value without leaves would be a new writer, so it counts as unverified.
            if not row.dps_leaves:
                reasons.add("unverified_leaf")
            for leaf in row.dps_leaves:
                if leaf.concept != _DPS_INLINE_CONCEPT:
                    reasons.add("other_concept")
                elif (d := decisions.get(leaf)) is None or d.reason not in _DPS_VERIFIED_REASONS:
                    reasons.add("unverified_leaf")
            value_on = on_value[key(row)]
            if value_on is not None and value_on < 0 <= row.dps_declared:
                reasons.add("negative_derived")
        reason = next((r for r in ("other_concept", "unverified_leaf", "negative_derived") if r in reasons), None)
        if reason is not None:
            outcomes[fy] = DpsGroupOutcome(fy, "off", reason)
            continue
        for row in rows:
            row.dps_declared = on_value[key(row)]
        outcomes[fy] = DpsGroupOutcome(fy, "on", "verified")
    return outcomes


def _dps_fact_inline_scale_decisions(
    facts: Sequence[FactRow],
    scans: Mapping[str, str],
    ciks: frozenset[str],
    occurrences: Mapping[str, Sequence[Occurrence]],
) -> dict[FactRow, DpsScaleDecision]:
    """One decision per ``CommonStockDividendsPerShareDeclared`` fact; the first matching row wins.

    Spec ``docs/specs/fundamentals/2026-10-21-3947-dps-inline-scale.md`` §The correction, decision table rows
    1–10. Source rule: XBRL US DQC.US.0179.10141 flags an inline ``scale`` > 0 on this concept ("generally the
    amount per share are not scaled"); Inline XBRL 1.1 §10.2.3 forms the instance value as display × 10^scale, so
    value ÷ 10^scale is the amount the statement displays. A declared policy, not a proof: every doubt keeps
    today's value.

    ``scans`` maps an accession to its active generation's outcome (``inline`` / ``not_inline``); an accession
    with none is absent. ``ciks`` are the instrument's SEC CIKs, 10-digit zero-padded. ``occurrences`` are the
    active generation's elements per accession. Rows 5 and 6 are accession-wide on purpose: an unresolved
    occurrence has no reliable key, so it may be any fact.
    """
    decisions: dict[FactRow, DpsScaleDecision] = {}
    for fact in facts:
        if fact.concept != _DPS_INLINE_CONCEPT or fact in decisions:
            continue
        outcome = scans.get(fact.accession_number)
        elements = occurrences.get(fact.accession_number, ())
        matched = [
            o
            for o in elements
            if o.unit == _DPS_USD_PER_SHARE
            and o.dimensional is False
            and o.period_start == fact.period_start
            and o.period_end == fact.period_end
            and o.instance_value == fact.val
        ]
        scales = {o.scale for o in matched if o.scale is not None}
        if fact.filed_date < _DPS_INLINE_SCOPE_START:
            reason = "out_of_scope"
        elif fact.unit != _DPS_USD_PER_SHARE:
            reason = "unsupported_unit"
        elif outcome is None:
            reason = "untested"
        elif outcome != "inline":
            reason = "not_inline"
        elif any(o.entity_cik is not None and o.entity_cik not in ciks for o in elements):
            reason = "entity_mismatch"
        elif any(o.unresolved is not None for o in elements):
            reason = "unresolved"
        elif not matched:
            reason = "no_match"
        else:
            keys = tuple((o.document, o.element_ordinal) for o in matched)
            if len(scales) > 1 and max(scales) > 0:
                decisions[fact] = DpsScaleDecision("keep", "mixed_scale", None, fact.val, keys)
            elif len(scales) == 1 and (scale := next(iter(scales))) > 0:
                decisions[fact] = DpsScaleDecision("restore", "scaled", scale, fact.val.scaleb(-scale), keys)
            else:
                decisions[fact] = DpsScaleDecision("keep", "unscaled", None, fact.val, keys)
            continue
        decisions[fact] = DpsScaleDecision("keep", reason, None, fact.val)
    return decisions


def _load_dps_inline_scale_inputs(
    conn: psycopg.Connection[Any],
    instrument_id: int,
    accessions: Sequence[str],
) -> tuple[dict[str, str], frozenset[str], dict[str, list[Occurrence]]]:
    """The decision inputs for one instrument: active scans, SEC CIKs and occurrences of ``accessions``."""
    ciks = frozenset(
        str(r[0]).zfill(10)
        for r in conn.execute(
            "SELECT identifier_value FROM external_identifiers"
            " WHERE instrument_id = %s AND provider = 'sec' AND identifier_type = 'cik'",
            (instrument_id,),
        ).fetchall()
    )
    scans = {
        r[0]: r[1]
        for r in conn.execute(
            "SELECT accession_number, outcome FROM sec_inline_scale_scan"
            " WHERE accession_number = ANY(%s) AND outcome IS NOT NULL",
            (list(accessions),),
        ).fetchall()
    }
    occurrences: dict[str, list[Occurrence]] = defaultdict(list)
    for r in conn.execute(
        """
        SELECT accession_number, document, element_ordinal, fact_id, context_ref_raw, unit_ref_raw, scale_raw,
               sign_raw, format_raw, decimals_raw, display_text, entity_cik, period_start, period_end, dimensional,
               unit, scale, instance_value, unresolved
        FROM sec_inline_dps_occurrence
        WHERE accession_number = ANY(%s)
        ORDER BY accession_number, document, element_ordinal
        """,
        (list(scans),),
    ).fetchall():
        occurrences[r[0]].append(Occurrence(*r[1:]))
    return scans, ciks, dict(occurrences)


def _build_period_row(
    *,
    period_type: str,
    fiscal_quarter: int | None,
    fiscal_year: int,
    period_end: date,
    canonical_facts: list[FactRow],
    reported_currency: str,
    dps_values: Mapping[FactRow, Decimal],
) -> PeriodRow:
    """Build one ``PeriodRow`` from the facts at a single (period_type, period_end).

    ``canonical_facts`` must be pre-sorted ``filed_date`` DESC so the tag-priority
    "first write wins" pulls each concept's value from the latest filing that
    reports it (#682 restatement priority). Provenance (source_ref / filed_date /
    form_type) reflects the contributing accessions.

    ``dps_values`` (#3947) overrides a fact's value for ``dps_declared`` only: a
    restored value replaces it. The fact that fills the column is its leaf (A3).
    """
    starts = [f.period_start for f in canonical_facts if f.period_start is not None]
    period_start = min(starts) if starts else None
    months = _months_between(period_start, period_end)
    accession_numbers = sorted({f.accession_number for f in canonical_facts})
    source_ref = accession_numbers[0] if len(accession_numbers) == 1 else ",".join(accession_numbers)
    latest_filing = max(canonical_facts, key=lambda f: f.filed_date)
    row = PeriodRow(
        period_end_date=period_end,
        period_type=period_type,
        fiscal_year=fiscal_year,
        fiscal_quarter=fiscal_quarter,
        period_start_date=period_start,
        months_covered=months,
        source="sec_edgar",
        source_ref=source_ref,
        reported_currency=reported_currency,
        form_type=latest_filing.form_type,
        filed_date=latest_filing.filed_date,
    )
    col_priority: dict[str, int] = {}
    for fact in canonical_facts:
        mapping = _TAG_TO_COLUMN.get(fact.concept)
        if mapping is None:
            continue
        col_name, priority = mapping
        current_priority = col_priority.get(col_name)
        if current_priority is not None and priority >= current_priority:
            continue  # existing value has higher or equal priority
        if col_name == "dps_declared":
            row.dps_declared = dps_values.get(fact, fact.val)
            row.dps_leaves = (fact,)
        else:
            setattr(row, col_name, fact.val)
            row.leaves[col_name] = fact
            if col_name == "dividends_paid":
                row.dividends_paid_concept = fact.concept
        col_priority[col_name] = priority
    _separate_noncontrolling_interest(row)
    return row


def _separate_noncontrolling_interest(row: PeriodRow) -> None:
    """#3921 — ``shareholders_equity`` holds the parent's equity, with the concept that supplied it.

    Compustat SEQ, JKP's ``seq``, is the parent's equity: ``StockholdersEquity``. When only the NCI-inclusive total
    is filed, us-gaap's calculation (total = parent + ``MinorityInterest``) gives the parent's share when the same
    filing reports the NCI. Another filing may sit on another basis, so its NCI is not subtracted. With no NCI the
    total stands, as JKP's own NCI-inclusive last branch (``at − lt``) does.

    The NCI is subtracted with its sign as filed, and the result is not range-checked. A deficit NCI is legitimate
    (ASC 810-10-45-21), and so is a negative parent equity. Within one filing the identity holds with the filed
    signs at 109,237 of 110,642 instants in companyfacts (spec "Concept equivalence"), so a sign guard would refuse
    real values.
    """
    leaf = row.leaves.get("shareholders_equity")
    if leaf is None:
        return
    row.shareholders_equity_concept = leaf.concept
    nci = row.leaves.get("minority_interest")
    if leaf.concept == EQUITY_NCI_INCLUSIVE and nci is not None and nci.accession_number == leaf.accession_number:
        row.shareholders_equity = leaf.val - nci.val
        row.shareholders_equity_concept = EQUITY_PARENT_FROM_NCI_INCLUSIVE


def _q4_on_fy_basis(fy_fact: FactRow, facts: Sequence[FactRow], quarters_filed: date) -> Decimal | None:
    """#3914 — a fiscal Q4 flow value on the basis of the filing that reported the FY value; None when it has none.

    Source rule: interim statements report the year to date (17 CFR 210.10-01(c)), so the fourth quarter is the
    year less its first nine months, the same de-cumulation :func:`_resolve_flow_leaves` applies to Q2 and Q3. Both
    operands must share one basis: a 10-K's FY restated (a reverse merger, an error correction) minus the quarters as
    first filed puts the restatement of the earlier quarters into Q4. The FY fact must itself be a year long and the
    nine-month fact a year less one quarter. In order:

    1. the quarter-length fact ending at the FY end in the FY fact's own accession (the 10-K's own Q4), when that
       accession gives it one value; two different values leave no basis to pick, so the rule falls through;
    2. FY minus the nine-month fact of the same concept, unit and start, filed with or before the FY fact (its own
       accession first, then the latest filed): a later filing may recast the nine months on a basis the FY lacks.
       Another filing's nine months count only when filed on or after ``quarters_filed``, the latest filing of the
       Q1–Q3 rows inside the FY: a 10-Q/A filed after it amends the quarters that nine-month figure was built on.
    """
    lo, hi = _FLOW_DURATION_DAYS["Q4"]
    fy_lo, fy_hi = _FLOW_DURATION_DAYS["FY"]
    if fy_fact.period_start is None or not fy_lo <= (fy_fact.period_end - fy_fact.period_start).days <= fy_hi:
        return None
    same = [f for f in facts if f.concept == fy_fact.concept and f.unit == fy_fact.unit and f.period_start is not None]
    own = {
        f.val
        for f in same
        if f.accession_number == fy_fact.accession_number
        and f.period_end == fy_fact.period_end
        and lo <= (f.period_end - f.period_start).days <= hi  # type: ignore[operator]
    }
    if len(own) == 1:
        return own.pop()
    nine = [
        f
        for f in same
        if f.period_start == fy_fact.period_start
        and lo <= (fy_fact.period_end - f.period_end).days <= hi
        and fy_lo - hi <= (f.period_end - f.period_start).days <= fy_hi - lo  # type: ignore[operator]
        and f.filed_date <= fy_fact.filed_date
        and (f.accession_number == fy_fact.accession_number or f.filed_date >= quarters_filed)
    ]
    if not nine:
        return None
    rank = max((f.accession_number == fy_fact.accession_number, f.filed_date, f.accession_number) for f in nine)
    best = {
        f.val
        for f in nine
        if (f.accession_number == fy_fact.accession_number, f.filed_date, f.accession_number) == rank
    }
    return fy_fact.val - best.pop() if len(best) == 1 else None


#: #3913 — the columns a reclass to discontinued operations moves value between. NI is the sum of both, so it stays.
_RECLASS_COLUMNS: frozenset[str] = frozenset({"income_continuing_ops", "discontinued_ops"})


def _q4_nine_months_recast(fy_fact: FactRow, facts: Sequence[FactRow], q4_val: Decimal) -> bool:
    """#3913 — True when a derived Q4 subtracted nine months another filing reported and a later one recast.

    A 10-K that moves a segment to discontinued operations recasts the year's IB and DO, but the nine months it is
    reduced by were first filed in the Q3 10-Q, before the move: the segment's nine months land in Q4 (HON, Q4 2025:
    IB $835M against $2,855M on the recast basis). The 10-K's own Q4 or own nine months are one basis and are kept.
    Otherwise a nine-month fact filed after the 10-K that differs from the one subtracted shows the bases differ.
    """
    lo, hi = _FLOW_DURATION_DAYS["Q4"]
    fy_lo, fy_hi = _FLOW_DURATION_DAYS["FY"]
    same = [f for f in facts if f.concept == fy_fact.concept and f.unit == fy_fact.unit and f.period_start is not None]
    own_q4 = {
        f.val
        for f in same
        if f.accession_number == fy_fact.accession_number
        and f.period_end == fy_fact.period_end
        and lo <= (f.period_end - f.period_start).days <= hi  # type: ignore[operator]
    }
    nine_months = [
        f
        for f in same
        if f.period_start == fy_fact.period_start
        and lo <= (fy_fact.period_end - f.period_end).days <= hi
        and fy_lo - hi <= (f.period_end - f.period_start).days <= fy_hi - lo  # type: ignore[operator]
    ]
    # _q4_on_fy_basis's rules 1 and 2 on the 10-K's own accession.
    if len(own_q4) == 1 or any(f.accession_number == fy_fact.accession_number for f in nine_months):
        return False
    subtracted = fy_fact.val - q4_val
    return any(f.filed_date > fy_fact.filed_date and f.val != subtracted for f in nine_months)


def _weakest_dividends_paid_concept(rows: Sequence[PeriodRow]) -> str | None:
    """#3916 — the provenance of a Q4 derived as FY − Q1 − Q2 − Q3: the lowest-priority concept among its operands.

    Filers commonly tag one cash-flow line ``PaymentsOfDividends`` in their 10-Qs and
    ``PaymentsOfDividendsCommonStock`` in their 10-K (PPG, COST, BDX), so a mix is kept, not refused. The difference
    is no more common-only than its weakest operand, so that concept is recorded and a reader can refuse it.
    """
    concepts = [r.dividends_paid_concept for r in rows if r.dividends_paid_concept is not None]
    if not concepts:
        return None
    order = TRACKED_CONCEPTS["dividends_paid"]
    return max(concepts, key=lambda c: order.index(c) if c in order else len(order))


def _stronger_dividends_paid_pool(pool: list[FactRow] | None, concept: str | None) -> list[FactRow] | None:
    """#3916 — the YTD pool's facts on a concept read before ``concept``; None when there are none.

    A 10-Q may tag a three-month ``PaymentsOfDividends`` total (preferred and NCI inside) and give the common figure
    only year to date (BHM, ARR). The discrete pick fills the cell first, so the common de-cumulation must replace it.
    """
    order = TRACKED_CONCEPTS["dividends_paid"]
    if not pool or concept not in order:
        return None
    rank = order.index(concept)
    stronger = [f for f in pool if f.concept in order and order.index(f.concept) < rank]
    return stronger or None


def _dividends_paid_q4_on_another_fy_basis(
    fy_fact: FactRow, facts: Sequence[FactRow], quarters_filed: date
) -> tuple[Decimal, str] | None:
    """#3916 — Q4 on the FY basis of another ``dividends_paid`` concept the same 10-K files for the same year.

    The FY cell takes the common figure, but the 10-Qs may give nine months only on the generic concept (MAN). That
    concept's own FY less its own nine months is still one basis (#3914); its concept is recorded. Concepts are tried
    in priority order; one with two FY values that disagree is skipped.
    """
    for concept in TRACKED_CONCEPTS["dividends_paid"]:
        if concept == fy_fact.concept:
            continue
        values = {
            v
            for f in facts
            if f.concept == concept
            and f.unit == fy_fact.unit
            and f.accession_number == fy_fact.accession_number
            and f.period_end == fy_fact.period_end
            and (v := _q4_on_fy_basis(f, facts, quarters_filed)) is not None
        }
        if len(values) == 1:
            return values.pop(), concept
    return None


def _derive_periods_from_facts(
    facts: Sequence[FactRow],
    reported_currency: str = "USD",
    dps_values: Mapping[FactRow, Decimal] | None = None,
) -> list[PeriodRow]:
    """Derive wide period rows from individual XBRL facts.

    Groups facts by (fiscal_year, fiscal_period) and merges values into
    PeriodRow objects. Uses tag priority to pick the best value when
    multiple XBRL tags map to the same canonical column.

    YTD disambiguation: only facts with a non-null ``frame`` field are
    included for duration items (income/CF). Instant items (balance sheet)
    are always included regardless of frame.

    Q4 derivation: if FY exists but Q4 does not, derives Q4 = FY - Q1 - Q2 - Q3
    for all flow columns.

    ``dps_values`` (#3947, from ``_dps_fact_inline_scale_decisions``) maps a restored
    fact to the value ``dps_declared`` selection reads. It acts after the structural
    filters, grouping and anchoring, which read raw values, so no other column, period
    row or period date can change. Each ``dps_declared`` cell records its leaves
    (``PeriodRow.dps_leaves``) for :func:`_gate_dps_groups`.
    """
    dps_values = dps_values or {}
    # Filtered once here: the YTD pool below reads ``facts`` too, not only ``grouped``.
    facts = [
        f
        for f in facts
        if _per_share_value_is_representable(f)
        and _fact_period_ended_by_filing(f)
        and _fact_unit_fits_column(f, reported_currency)
    ]
    refuted = _eps_facts_contradicting_identity(facts) | _share_counts_contradicting_cover(facts)
    facts = [f for i, f in enumerate(facts) if i not in refuted]

    # Group facts by (fiscal_year, fiscal_period)
    grouped: dict[tuple[int, str], list[FactRow]] = defaultdict(list)
    for fact in facts:
        fp = fact.fiscal_period
        if fp not in _FP_MAP:
            continue  # skip unknown periods (e.g. 'H1', '9M')

        # #1835 — YTD disambiguation by XBRL context DURATION, not the SEC
        # Frames ``frame`` label (see _FLOW_DURATION_DAYS). For a duration fact
        # (period_start set), admit it to this fiscal period only when its span
        # matches the period's canonical window; this drops 6mo/9mo YTD
        # cumulatives and quarter-duration facts mislabeled fp=FY, while keeping
        # the genuine annual fact regardless of whether SEC framed it. Instant
        # (balance-sheet) facts carry no duration and are always kept.
        if fact.period_start is not None:
            lo, hi = _FLOW_DURATION_DAYS[_FP_MAP[fp][0]]
            days = (fact.period_end - fact.period_start).days
            if not (lo <= days <= hi):
                continue

        grouped[(fact.fiscal_year, fp)].append(fact)

    # #1914 — primary-period fiscal_year anchor. SEC re-stamps every prior-year
    # comparative in a 10-K with the FILING's fy, so bucketing by the stamp (above)
    # drops the comparatives. Build a map of each period_end that was some retained
    # filing's PRIMARY (max) period to that filing's stamp (authoritative there), so
    # the per-period loop can re-derive fiscal_year from period_end. Built from the
    # SAME _TAG_TO_COLUMN-mapped facts the boundary derivation uses (#558: DEI as-of
    # contexts must not lift the anchor to the filing date).
    _acc_fp_facts: dict[tuple[str, str], list[FactRow]] = defaultdict(list)
    for (_stamped_fy, fp), period_facts in grouped.items():
        for f in period_facts:
            if _defines_period(f.concept):
                _acc_fp_facts[(f.accession_number, fp)].append(f)
    # When two accessions each treat the same period_end as their primary but stamp
    # it with different ``fy`` (a fiscal-year re-label / source error), the
    # latest-filed accession's stamp wins — deterministic + restatement-priority
    # aligned, not DB read-order dependent (Codex ckpt-2). Tie-break key is
    # (filed_date, accession_number): on an identical filed_date the
    # lexicographically-larger accession wins — the same "lex-larger accession =
    # later in the filer-year sequence" rule the #682 canonical merge uses, so a
    # same-day 10-K/A amendment beats the original it corrects.
    _anchor_best: dict[tuple[str, date], tuple[date, str, int]] = {}
    for (_acc, fp), fs in _acc_fp_facts.items():
        primary = max(fs, key=lambda f: f.period_end)
        # #2192 — an implausible stamp must never BECOME an anchor. Anchors
        # are what the calendar-delta path extrapolates from, so one
        # mis-tagged DocumentFiscalYearFocus would otherwise poison the
        # neighbouring periods it anchors, not just its own.
        if not _is_plausible_fiscal_year(primary.fiscal_year):
            continue
        key = (_FP_MAP[fp][0], primary.period_end)
        cand = (primary.filed_date, primary.accession_number, primary.fiscal_year)
        current = _anchor_best.get(key)
        if current is None or (cand[0], cand[1]) > (current[0], current[1]):
            _anchor_best[key] = cand
    anchor_fy: dict[tuple[str, date], int] = {k: v[2] for k, v in _anchor_best.items()}

    # #2182 — each accession's primary FY end, from the SAME population the
    # anchors above use (mapped facts, fp=FY), so the minting gate below and the
    # fiscal-year anchor can never disagree about which period a filing reports.
    fy_primary_end: dict[str, date] = {
        acc: max(f.period_end for f in fs) for (acc, fp), fs in _acc_fp_facts.items() if fp == "FY"
    }
    # A 10-K/A amends the report for its own fiscal year (Exchange Act Rule 12b-15)
    # and need not repeat the primary statements, so its latest context can be a
    # comparative. Its ``fy`` stamp (the filing's DocumentFiscalYearFocus) names the
    # year it amends: take the latest primary among accessions sharing that stamp.
    primary_by_stamp: dict[int, date] = {}
    for (acc, fp), fs in _acc_fp_facts.items():
        if fp == "FY":
            stamp = fs[0].fiscal_year
            primary_by_stamp[stamp] = max(primary_by_stamp.get(stamp, date.min), fy_primary_end[acc])
    for (acc, fp), fs in _acc_fp_facts.items():
        if fp == "FY" and fs[0].form_type.endswith("/A"):
            fy_primary_end[acc] = primary_by_stamp[fs[0].fiscal_year]

    # Build period rows.
    #
    # Quarterly periods keep the original per-(stamped_fy, fp) single-row
    # (max period_end) behavior — the blank-prior-year bug is an FY phenomenon, and
    # TTM (sql/220) + the Q4 = FY − ΣQ derivation depend on the quarter SET staying
    # byte-identical. FY periods are #1914-recovered: gathered GLOBALLY by
    # period_end (loop below) so a prior year that one filing reports only as a
    # comparative merges — per-concept, latest-filed wins — with facts other
    # filings carry for the same period. That cross-filing union is essential: an
    # aged/partial primary 10-K may lack revenue that a later 10-K's comparative
    # column carries, and vice-versa; picking a single whole row would blank one.
    periods: list[PeriodRow] = []
    fy_facts_by_end: dict[date, list[FactRow]] = defaultdict(list)
    fy_float_facts: list[FactRow] = []
    quarter_candidates: dict[tuple[str, date], list[tuple[int, list[FactRow]]]] = defaultdict(list)
    _, _fy_fiscal_quarter = _FP_MAP["FY"]

    for (stamped_fy, fp), period_facts in grouped.items():
        period_type, _ = _FP_MAP[fp]

        # Boundary derivation uses financial-line-item facts only. DEI facts carry
        # an "as-of" context endDate = the filing date (~6 weeks after the real
        # fiscal period end); including them would lift max(period_end) to the
        # filing date and duplicate rows (#558). Restrict to _TAG_TO_COLUMN facts.
        mapped_facts = [f for f in period_facts if f.concept in _TAG_TO_COLUMN]

        if period_type == "FY":
            # Defer FY rows to the global-by-period_end merge below; also stash the
            # cover-page float facts (kept out of _TAG_TO_COLUMN per #558/#735).
            for f in mapped_facts:
                fy_facts_by_end[f.period_end].append(f)
            fy_float_facts.extend(
                f
                for f in period_facts
                if f.concept == _DEI_PUBLIC_FLOAT_CONCEPT and f.unit == "USD" and f.val is not None
            )
            continue

        boundary_facts = [f for f in mapped_facts if _defines_period(f.concept)]
        if not boundary_facts:
            # Group has only DEI / unmapped concepts (or #3921 parts) — no real fiscal
            # period to anchor; skip rather than fabricate one from filing-date metadata.
            continue
        # #682: the filing re-stamps its comparatives with its own fp, so keep only
        # the max period_end (the filing's own quarter); latest-filed wins per
        # concept on restatement (10-K/A amendments).
        period_end = max(f.period_end for f in boundary_facts)
        canonical_facts = sorted(
            [f for f in mapped_facts if f.period_end == period_end],
            key=lambda f: (f.filed_date, f.accession_number),
            reverse=True,
        )
        # #1914 confined fiscal_year re-derivation to FY rows so the quarter
        # SET stays byte-identical (TTM in sql/220 and the Q4 = FY − ΣQ
        # derivation depend on it). #2192 keeps that invariant exactly: a
        # PLAUSIBLE stamp is still passed through untouched, and only an
        # out-of-range one — which sql/243's CHECK would now reject outright —
        # falls through to the same anchor derivation the FY path uses. The
        # set of rows whose value changes is precisely the set that could not
        # be stored at all.
        quarter_fy = (
            stamped_fy
            if _is_plausible_fiscal_year(stamped_fy)
            else _resolve_period_fiscal_year(anchor_fy, period_type, period_end, stamped_fy)
        )
        quarter_candidates[(period_type, period_end)].append((quarter_fy, canonical_facts))

    for period_type, period_end, quarter_fy, canonical_facts in _resolve_quarter_label_conflicts(quarter_candidates):
        periods.append(
            _build_period_row(
                period_type=period_type,
                fiscal_quarter=_FP_MAP[period_type][1],
                fiscal_year=quarter_fy,
                period_end=period_end,
                canonical_facts=canonical_facts,
                reported_currency=reported_currency,
                dps_values=dps_values,
            )
        )

    # #1914 — one FY row per distinct period_end, merged across EVERY filing that
    # reports it (as its own primary or a later filing's comparative column), with
    # per-concept latest-filed priority. fiscal_year is re-derived from the
    # period_end itself (the SEC stamp is only reliable for a filing's own primary
    # period; comparatives inherit the filing's stamp — #682).
    for period_end, mapped_facts in fy_facts_by_end.items():
        # #3921: only boundary facts present a period; the parts join one that is.
        boundary_facts = [f for f in mapped_facts if _defines_period(f.concept)]
        if not _fy_period_is_presented(boundary_facts, fy_primary_end):
            continue
        canonical_facts = sorted(mapped_facts, key=lambda f: (f.filed_date, f.accession_number), reverse=True)
        stamp = max(boundary_facts, key=lambda f: (f.filed_date, f.accession_number)).fiscal_year
        fiscal_year = _resolve_period_fiscal_year(anchor_fy, "FY", period_end, stamp)
        fy_row = _build_period_row(
            period_type="FY",
            fiscal_quarter=_fy_fiscal_quarter,
            fiscal_year=fiscal_year,
            period_end=period_end,
            canonical_facts=canonical_facts,
            reported_currency=reported_currency,
            dps_values=dps_values,
        )
        fy_row.balance_sheet_presented = _fy_balance_sheet_is_presented(mapped_facts, fy_primary_end)
        periods.append(fy_row)

    # #735 — DEI public-float overlay. EntityPublicFloat is a 10-K cover-page fact
    # (period_end = issuer Q2-end, kept out of _TAG_TO_COLUMN per #558). It is a
    # current-snapshot metric with no per-historical-year meaning, so attach the
    # current float (max period_end, latest filed) to the most recent FY row only.
    # Value-only overlay — the float fact's accession is NOT added to source_ref;
    # USD-only guard so a non-USD float never lands in a USD column.
    if fy_float_facts:
        fy_rows = [p for p in periods if p.period_type == "FY"]
        if fy_rows:
            latest_fy = max(fy_rows, key=lambda p: p.period_end_date)
            chosen = max(fy_float_facts, key=lambda f: (f.period_end, f.filed_date, f.accession_number))
            latest_fy.public_float_usd = chosen.val

    # #1914 collision log — two DISTINCT period_ends re-deriving to the same
    # (fiscal_year, fiscal_quarter, period_type) are collapsed by the SQL
    # best-source merge (DISTINCT ON). These are the ~137 genuine fiscal-year-change
    # / stub-year collisions deferred to #541 (integer fiscal_year cannot key two
    # real periods). Surface the dropped period so nothing collapses silently;
    # winner selection itself stays in the SQL layer, this only mirrors its order
    # to name the loser. The SQL winner order is: source priority → filed_date DESC
    # → period_end DESC → source_ref ASC. Source priority is CONSTANT here (this
    # derivation emits only source='sec_edgar'), so it drops out; mirror the
    # remaining three keys exactly via negated ordinals (DESC) + source_ref (ASC).
    _collision_groups: dict[tuple[int, int | None, str], list[PeriodRow]] = defaultdict(list)
    for p in periods:
        _collision_groups[(p.fiscal_year, p.fiscal_quarter, p.period_type)].append(p)
    for (c_fy, _c_fq, c_type), group in _collision_groups.items():
        ends = {p.period_end_date for p in group}
        if len(ends) > 1:
            winner = min(
                group,
                key=lambda p: (
                    -(p.filed_date or date.min).toordinal(),
                    -p.period_end_date.toordinal(),
                    p.source_ref,
                ),
            )
            dropped = sorted(e for e in ends if e != winner.period_end_date)
            logger.warning(
                "financial_periods fiscal_year collision (#1914/#541): fy=%s %s maps "
                "%d distinct period_ends %s; SQL merge keeps %s, drops %s "
                "(distinct real periods sharing one integer fiscal_year label).",
                c_fy,
                c_type,
                len(ends),
                sorted(ends),
                winner.period_end_date,
                dropped,
            )

    # #2036 — YTD de-cumulation fill. Interim cash-flow statements are
    # YTD-only (17 CFR 210.10-01(c)(3)); their Q2/Q3 duration facts were
    # dropped by the #1835 guard above, so cash-flow columns (D&A,
    # operating_cf, capex, …) are None on Q2/Q3 rows for issuers that
    # report them nowhere else. Recover the discrete quarter as
    # YTD_n − YTD_{n−1} (same identity as the settled Q4 = FY − ΣQ
    # treatment, #682). Fill-only: a column with a reported discrete
    # fact is never touched. The component-sum fallback then covers
    # issuers that tag no total-semantics D&A concept at all:
    # D&A = Depreciation (raw-only concept) + intangible_amortization,
    # rule calibrated full-pop in the #2036 spec §2.3 (FLROU excluded —
    # degrades fit; Depreciation required — AmI-only would omit all
    # depreciation).
    ytd_pools = _build_ytd_pools(facts)
    if dps_values and (dps_pool := ytd_pools.get("dps_declared")):
        ytd_pools["dps_declared"] = [replace(f, val=dps_values.get(f, f.val)) for f in dps_pool]
    if ytd_pools:
        for row in periods:
            if row.period_type in ("Q1", "Q2", "Q3", "Q4"):
                for col in _FLOW_COLUMNS:
                    pool = ytd_pools.get(col)
                    if getattr(row, col) is not None:
                        if col != "dividends_paid":
                            continue
                        pool = _stronger_dividends_paid_pool(pool, row.dividends_paid_concept)
                        if pool is None:
                            continue
                    filled = _resolve_flow_leaves(
                        pool,
                        period_type=row.period_type,
                        period_end=row.period_end_date,
                    )
                    if filled is not None:
                        setattr(row, col, filled[0])
                        if col == "dps_declared":
                            row.dps_leaves = filled[1]
                        elif col == "dividends_paid":
                            # The resolver subtracts within one concept only, so its first leaf names it.
                            row.dividends_paid_concept = filled[1][0].concept
                            row.leaves.pop(col, None)  # a replaced discrete pick's leaf no longer fills it
            # Deliberately ALL period types incl. FY: the Q4 = FY − ΣQ
            # derivation below needs the FY row's depreciation_amort, so a
            # component-sum name whose FY D&A stayed None would never get a
            # derived Q4 and strict TTM (sql/220) would keep failing.
            if row.depreciation_amort is None:
                dep = _resolve_flow_value(
                    ytd_pools.get(_DA_COMPONENT_CONCEPT),
                    period_type=row.period_type,
                    period_end=row.period_end_date,
                )
                if dep is not None:
                    row.depreciation_amort = dep + (row.intangible_amortization or Decimal(0))

    # Q4 derivation: if FY exists but Q4 does not, derive Q4 = FY - Q1 - Q2 - Q3.
    # On a #1914/#541 fiscal_year collision (two FY period_ends → one label), pick
    # the SAME row the SQL best-source merge will keep (filed_date DESC, then
    # period_end DESC) so the derived Q4 is computed from the surviving FY row, not
    # a to-be-dropped loser (Codex ckpt-2).
    fy_periods: dict[int, PeriodRow] = {}
    for p in periods:
        if p.period_type != "FY":
            continue
        cur = fy_periods.get(p.fiscal_year)
        if cur is None or (p.filed_date or date.min, p.period_end_date) > (
            cur.filed_date or date.min,
            cur.period_end_date,
        ):
            fy_periods[p.fiscal_year] = p
    existing_quarters: dict[int, dict[str, PeriodRow]] = defaultdict(dict)
    for p in periods:
        if p.period_type in ("Q1", "Q2", "Q3", "Q4"):
            existing_quarters[p.fiscal_year][p.period_type] = p

    for fy_year, fy_row in fy_periods.items():
        quarters = existing_quarters.get(fy_year, {})
        if "Q4" in quarters:
            continue  # Q4 already exists
        if not all(q in quarters for q in ("Q1", "Q2", "Q3")):
            continue  # need all three quarters to derive Q4

        q1, q2, q3 = quarters["Q1"], quarters["Q2"], quarters["Q3"]

        # Determine Q4 period dates
        q3_end = q3.period_end_date
        q4_end = fy_row.period_end_date
        # #2182 — the quarters are matched to the FY row by fiscal_year label only.
        # When the label's FY row and quarters belong to different real years
        # (a fiscal-year relabel), the "Q4" would end before Q3 does and carry
        # fabricated flows. Derive only when the residual is itself a quarter.
        q4_lo, q4_hi = _FLOW_DURATION_DAYS["Q4"]
        if not q4_lo <= (q4_end - q3_end).days <= q4_hi:
            continue
        q4_start = date(q3_end.year, q3_end.month + 1, 1) if q3_end.month < 12 else date(q3_end.year + 1, 1, 1)

        q4 = PeriodRow(
            period_end_date=q4_end,
            period_type="Q4",
            fiscal_year=fy_year,
            fiscal_quarter=4,
            period_start_date=q4_start,
            months_covered=_months_between(q4_start, q4_end),
            source="sec_edgar",
            source_ref=fy_row.source_ref,
            reported_currency=reported_currency,
            form_type=fy_row.form_type,
            filed_date=fy_row.filed_date,
            is_derived=True,
            balance_sheet_presented=fy_row.balance_sheet_presented,
        )

        # A quarter row ending after the FY is another year's, mis-stamped (#3914: ORCL, CECO): it says nothing of
        # this year's nine months.
        quarters_filed = max(
            (q.filed_date or date.min for q in (q1, q2, q3) if q.period_end_date < q4_end), default=date.min
        )
        # Derive flow columns: Q4 on the FY filing's own basis (#3914, _q4_on_fy_basis), else Q4 = FY - Q1 - Q2 - Q3.
        # Per-share columns keep FY - ΣQ: their nine-month figure is not additive, and the DPS gate reads that identity.
        # The fallback derives only when FY AND all three quarters have the column (missing → skip, not zero).
        # EPS is included: while EPS isn't perfectly additive across periods with
        # changing share counts, the subtraction approximation (< 5% error typically)
        # is far better than assigning FY EPS to Q4 (which would cause TTM = Q1+Q2+Q3+FY).
        for col in _FLOW_COLUMNS:
            fy_val = getattr(fy_row, col)
            if fy_val is None:
                continue
            fy_leaf = fy_row.leaves.get(col)
            on_basis = (
                _q4_on_fy_basis(fy_leaf, facts, quarters_filed)
                if fy_leaf is not None and col not in _PER_SHARE_COLUMNS
                else None
            )
            if on_basis is not None:
                if col in _RECLASS_COLUMNS and fy_leaf is not None and _q4_nine_months_recast(fy_leaf, facts, on_basis):
                    continue  # the window quarter falls back to NI (#3913)
                setattr(q4, col, on_basis)
                if col == "dividends_paid":
                    q4.dividends_paid_concept = fy_row.dividends_paid_concept
                continue
            if col == "dividends_paid" and fy_leaf is not None:
                other = _dividends_paid_q4_on_another_fy_basis(fy_leaf, facts, quarters_filed)
                if other is not None:
                    q4.dividends_paid, q4.dividends_paid_concept = other
                    continue
            q1_val = getattr(q1, col)
            q2_val = getattr(q2, col)
            q3_val = getattr(q3, col)
            if q1_val is None or q2_val is None or q3_val is None:
                continue  # cannot derive — would overstate Q4
            derived = fy_val - q1_val - q2_val - q3_val
            if col in _RECLASS_COLUMNS and fy_leaf is not None and _q4_nine_months_recast(fy_leaf, facts, derived):
                continue  # the window quarter falls back to NI (#3913)
            setattr(q4, col, derived)
            if col == "dividends_paid":
                q4.dividends_paid_concept = _weakest_dividends_paid_concept((fy_row, q1, q2, q3))
            if col == "dps_declared":
                q4.dps_leaves = fy_row.dps_leaves + q1.dps_leaves + q2.dps_leaves + q3.dps_leaves

        # Balance sheet columns: use FY values (they're the same date as Q4 end)
        for col in _BALANCE_SHEET_COLUMNS:
            fy_val = getattr(fy_row, col)
            if fy_val is not None:
                setattr(q4, col, fy_val)
                # The be_x parts (minority_interest, deferred taxes, ITC, preferred stock) are balance columns, so
                # this loop copies them; the concept is copied only with the FY equity it describes.
                if col == "shareholders_equity":
                    q4.shareholders_equity_concept = fy_row.shareholders_equity_concept

        # Weighted average shares: use FY values for Q4 (approximate)
        for col in ("shares_basic", "shares_diluted"):
            fy_val = getattr(fy_row, col)
            if fy_val is not None:
                setattr(q4, col, fy_val)

        periods.append(q4)

    return periods


def _upsert_period_raw(
    conn: psycopg.Connection[tuple],
    *,
    instrument_id: int,
    period: PeriodRow,
    ingestion_run_id: int | None = None,
) -> bool:
    """Upsert a single period row into financial_periods_raw.

    Returns True if a row was inserted/updated, False if skipped (unchanged).
    """
    cur = conn.execute(
        """
        INSERT INTO financial_periods_raw (
            instrument_id, period_end_date, period_type,
            fiscal_year, fiscal_quarter, period_start_date, months_covered,
            revenue, cost_of_revenue, gross_profit, operating_income,
            net_income, eps_basic, eps_diluted, research_and_dev,
            sga_expense, depreciation_amort, interest_expense, income_tax,
            shares_basic, shares_diluted, sbc_expense,
            total_assets, total_liabilities, shareholders_equity, cash,
            long_term_debt, short_term_debt, shares_outstanding,
            inventory, receivables, payables, goodwill, ppe_net,
            operating_cf, investing_cf, financing_cf, capex,
            dividends_paid, dps_declared, buyback_spend,
            treasury_shares, shares_authorized, shares_issued, retained_earnings,
            public_float_usd,
            assets_current, liabilities_current, cash_restricted,
            comprehensive_income, intangible_amortization,
            deferred_income_tax, other_nonoperating_income,
            additional_paid_in_capital, accumulated_oci,
            antidilutive_securities,
            income_continuing_ops, discontinued_ops, extraordinary_items,
            minority_interest, deferred_tax_liabilities, investment_tax_credit, preferred_stock,
            source, source_ref, reported_currency,
            form_type, filed_date, is_restated, is_derived,
            balance_sheet_presented, ingestion_run_id, dividends_paid_concept, shareholders_equity_concept
        ) VALUES (
            %(instrument_id)s, %(period_end_date)s, %(period_type)s,
            %(fiscal_year)s, %(fiscal_quarter)s, %(period_start_date)s, %(months_covered)s,
            %(revenue)s, %(cost_of_revenue)s, %(gross_profit)s, %(operating_income)s,
            %(net_income)s, %(eps_basic)s, %(eps_diluted)s, %(research_and_dev)s,
            %(sga_expense)s, %(depreciation_amort)s, %(interest_expense)s, %(income_tax)s,
            %(shares_basic)s, %(shares_diluted)s, %(sbc_expense)s,
            %(total_assets)s, %(total_liabilities)s, %(shareholders_equity)s, %(cash)s,
            %(long_term_debt)s, %(short_term_debt)s, %(shares_outstanding)s,
            %(inventory)s, %(receivables)s, %(payables)s, %(goodwill)s, %(ppe_net)s,
            %(operating_cf)s, %(investing_cf)s, %(financing_cf)s, %(capex)s,
            %(dividends_paid)s, %(dps_declared)s, %(buyback_spend)s,
            %(treasury_shares)s, %(shares_authorized)s, %(shares_issued)s, %(retained_earnings)s,
            %(public_float_usd)s,
            %(assets_current)s, %(liabilities_current)s, %(cash_restricted)s,
            %(comprehensive_income)s, %(intangible_amortization)s,
            %(deferred_income_tax)s, %(other_nonoperating_income)s,
            %(additional_paid_in_capital)s, %(accumulated_oci)s,
            %(antidilutive_securities)s,
            %(income_continuing_ops)s, %(discontinued_ops)s, %(extraordinary_items)s,
            %(minority_interest)s, %(deferred_tax_liabilities)s, %(investment_tax_credit)s, %(preferred_stock)s,
            %(source)s, %(source_ref)s, %(reported_currency)s,
            %(form_type)s, %(filed_date)s, %(is_restated)s, %(is_derived)s,
            %(balance_sheet_presented)s, %(ingestion_run_id)s, %(dividends_paid_concept)s,
            %(shareholders_equity_concept)s
        )
        ON CONFLICT (instrument_id, period_end_date, period_type, source, source_ref)
        DO UPDATE SET
            revenue = EXCLUDED.revenue,
            cost_of_revenue = EXCLUDED.cost_of_revenue,
            gross_profit = EXCLUDED.gross_profit,
            operating_income = EXCLUDED.operating_income,
            net_income = EXCLUDED.net_income,
            eps_basic = EXCLUDED.eps_basic,
            eps_diluted = EXCLUDED.eps_diluted,
            research_and_dev = EXCLUDED.research_and_dev,
            sga_expense = EXCLUDED.sga_expense,
            depreciation_amort = EXCLUDED.depreciation_amort,
            interest_expense = EXCLUDED.interest_expense,
            income_tax = EXCLUDED.income_tax,
            shares_basic = EXCLUDED.shares_basic,
            shares_diluted = EXCLUDED.shares_diluted,
            sbc_expense = EXCLUDED.sbc_expense,
            total_assets = EXCLUDED.total_assets,
            total_liabilities = EXCLUDED.total_liabilities,
            shareholders_equity = EXCLUDED.shareholders_equity,
            cash = EXCLUDED.cash,
            long_term_debt = EXCLUDED.long_term_debt,
            short_term_debt = EXCLUDED.short_term_debt,
            shares_outstanding = EXCLUDED.shares_outstanding,
            inventory = EXCLUDED.inventory,
            receivables = EXCLUDED.receivables,
            payables = EXCLUDED.payables,
            goodwill = EXCLUDED.goodwill,
            ppe_net = EXCLUDED.ppe_net,
            operating_cf = EXCLUDED.operating_cf,
            investing_cf = EXCLUDED.investing_cf,
            financing_cf = EXCLUDED.financing_cf,
            capex = EXCLUDED.capex,
            dividends_paid = EXCLUDED.dividends_paid,
            dps_declared = EXCLUDED.dps_declared,
            buyback_spend = EXCLUDED.buyback_spend,
            treasury_shares = EXCLUDED.treasury_shares,
            shares_authorized = EXCLUDED.shares_authorized,
            shares_issued = EXCLUDED.shares_issued,
            retained_earnings = EXCLUDED.retained_earnings,
            public_float_usd = EXCLUDED.public_float_usd,
            assets_current = EXCLUDED.assets_current,
            liabilities_current = EXCLUDED.liabilities_current,
            cash_restricted = EXCLUDED.cash_restricted,
            comprehensive_income = EXCLUDED.comprehensive_income,
            intangible_amortization = EXCLUDED.intangible_amortization,
            deferred_income_tax = EXCLUDED.deferred_income_tax,
            other_nonoperating_income = EXCLUDED.other_nonoperating_income,
            additional_paid_in_capital = EXCLUDED.additional_paid_in_capital,
            accumulated_oci = EXCLUDED.accumulated_oci,
            antidilutive_securities = EXCLUDED.antidilutive_securities,
            income_continuing_ops = EXCLUDED.income_continuing_ops,
            discontinued_ops = EXCLUDED.discontinued_ops,
            extraordinary_items = EXCLUDED.extraordinary_items,
            minority_interest = EXCLUDED.minority_interest,
            deferred_tax_liabilities = EXCLUDED.deferred_tax_liabilities,
            investment_tax_credit = EXCLUDED.investment_tax_credit,
            preferred_stock = EXCLUDED.preferred_stock,
            form_type = EXCLUDED.form_type,
            filed_date = EXCLUDED.filed_date,
            is_restated = EXCLUDED.is_restated,
            is_derived = EXCLUDED.is_derived,
            balance_sheet_presented = EXCLUDED.balance_sheet_presented,
            ingestion_run_id = EXCLUDED.ingestion_run_id,
            dividends_paid_concept = EXCLUDED.dividends_paid_concept,
            shareholders_equity_concept = EXCLUDED.shareholders_equity_concept,
            fetched_at = NOW()
        """,
        {
            "instrument_id": instrument_id,
            "period_end_date": period.period_end_date,
            "period_type": period.period_type,
            "fiscal_year": period.fiscal_year,
            "fiscal_quarter": period.fiscal_quarter,
            "period_start_date": period.period_start_date,
            "months_covered": period.months_covered,
            "revenue": period.revenue,
            "cost_of_revenue": period.cost_of_revenue,
            "gross_profit": period.gross_profit,
            "operating_income": period.operating_income,
            "net_income": period.net_income,
            "eps_basic": period.eps_basic,
            "eps_diluted": period.eps_diluted,
            "research_and_dev": period.research_and_dev,
            "sga_expense": period.sga_expense,
            "depreciation_amort": period.depreciation_amort,
            "interest_expense": period.interest_expense,
            "income_tax": period.income_tax,
            "shares_basic": period.shares_basic,
            "shares_diluted": period.shares_diluted,
            "sbc_expense": period.sbc_expense,
            "total_assets": period.total_assets,
            "total_liabilities": period.total_liabilities,
            "shareholders_equity": period.shareholders_equity,
            "cash": period.cash,
            "long_term_debt": period.long_term_debt,
            "short_term_debt": period.short_term_debt,
            "shares_outstanding": period.shares_outstanding,
            "inventory": period.inventory,
            "receivables": period.receivables,
            "payables": period.payables,
            "goodwill": period.goodwill,
            "ppe_net": period.ppe_net,
            "operating_cf": period.operating_cf,
            "investing_cf": period.investing_cf,
            "financing_cf": period.financing_cf,
            "capex": period.capex,
            "dividends_paid": period.dividends_paid,
            "dps_declared": period.dps_declared,
            "buyback_spend": period.buyback_spend,
            "treasury_shares": period.treasury_shares,
            "shares_authorized": period.shares_authorized,
            "shares_issued": period.shares_issued,
            "retained_earnings": period.retained_earnings,
            "public_float_usd": period.public_float_usd,
            "assets_current": period.assets_current,
            "liabilities_current": period.liabilities_current,
            "cash_restricted": period.cash_restricted,
            "comprehensive_income": period.comprehensive_income,
            "intangible_amortization": period.intangible_amortization,
            "deferred_income_tax": period.deferred_income_tax,
            "other_nonoperating_income": period.other_nonoperating_income,
            "additional_paid_in_capital": period.additional_paid_in_capital,
            "accumulated_oci": period.accumulated_oci,
            "antidilutive_securities": period.antidilutive_securities,
            "income_continuing_ops": period.income_continuing_ops,
            "discontinued_ops": period.discontinued_ops,
            "extraordinary_items": period.extraordinary_items,
            "minority_interest": period.minority_interest,
            "deferred_tax_liabilities": period.deferred_tax_liabilities,
            "investment_tax_credit": period.investment_tax_credit,
            "preferred_stock": period.preferred_stock,
            "source": period.source,
            "source_ref": period.source_ref,
            "reported_currency": period.reported_currency,
            "form_type": period.form_type,
            "filed_date": period.filed_date,
            "is_restated": period.is_restated,
            "is_derived": period.is_derived,
            "balance_sheet_presented": period.balance_sheet_presented,
            "ingestion_run_id": ingestion_run_id,
            "dividends_paid_concept": period.dividends_paid_concept,
            "shareholders_equity_concept": period.shareholders_equity_concept,
        },
    )
    return cur.rowcount > 0


def _canonical_merge_instrument(
    conn: psycopg.Connection[tuple],
    instrument_id: int,
) -> int:
    """Merge financial_periods_raw into financial_periods for one instrument.

    Keys on the **fiscal label** ``(fiscal_year, fiscal_quarter,
    period_type)`` rather than ``(period_end_date, period_type)``
    (#624). Period_end_date is data, not identity — a late-arriving
    amendment with a different period_end_date than the row already
    on file used to insert as a NEW canonical row, leaving the
    original behind as a duplicate. Now:

      * Phase A: ``best_source`` CTE picks the winning raw row per
        ``(fiscal_year, fiscal_quarter, period_type)`` — source
        priority first (sec_edgar > companies_house > others), then
        ``filed_date DESC`` (latest filing wins regardless of
        arrival order), with ``period_end_date DESC`` as a final
        tiebreak so the latest (real fiscal end) wins on tied
        filed_date.

        Pre-#682 the tiebreak was ``period_end_date ASC`` on the
        assumption that "smallest period_end is the real fiscal
        end". That assumption was inverted for SEC's prior-year
        comparative re-stamping pattern: when a 2026-filed 10-K
        emits the same XBRL fact under ``fy=2025/fp=FY`` for THREE
        period_ends (2023/2024/2025-12-31), the smallest end-date
        (2023) is the comparative-year row, NOT the canonical FY
        2025 row. ``DESC`` picks the canonical year correctly. Pairs
        with the normaliser-side filter in
        ``_derive_periods_from_facts`` that drops comparative-year
        facts BEFORE they reach raw — DESC here is defence in depth
        for raw rows persisted before the normaliser fix landed.

      * Phase B: ``deletions`` CTE removes canonical rows whose
        fiscal label collides with a winner but whose
        ``period_end_date`` differs — those are stale leftovers
        from a prior arrival.

      * Phase C: INSERT the winners. ON CONFLICT on the PK
        ``(instrument_id, period_end_date, period_type)`` updates
        the row in place when period_end_date matches (a true
        same-date restatement); the partial unique index from
        migration 077 backstops the non-stale path so a same-label
        insert with a *different* period_end_date than any
        surviving row simply lands as a fresh row after the
        Phase B delete cleared the way.
    """
    # Phase B: delete canonical rows that share a fiscal label with a
    # raw winner but are NOT the winner itself.
    #
    # Two cases collapsed into the same predicate:
    #   * stale ``period_end_date`` for the winning source (e.g.
    #     amendment with a different period_end than the row already
    #     on file).
    #   * stale ghost row from a lower-priority source (e.g.
    #     companies_house won on a prior run when sec_edgar had no
    #     raw row; sec_edgar arrives later and outranks it). Without
    #     this delete the ghost row would survive alongside the
    #     sec_edgar winner, both showing up as separate rows on the
    #     instrument page.
    #
    # The winner is identified by its ``(source, period_end_date)``
    # tuple. Anything else matching the fiscal label is dropped.
    #
    # Running the DELETE as a separate statement before the INSERT is
    # mandatory: a combined data-modifying CTE doesn't expose its
    # DELETE rows to the sibling INSERT's snapshot, so the partial
    # unique index from migration 077 would still see the stale row
    # and raise UniqueViolation.
    conn.execute(
        """
        DELETE FROM financial_periods fp
        USING (
            SELECT DISTINCT ON (fiscal_year, fiscal_quarter, period_type)
                source, fiscal_year, fiscal_quarter, period_type, period_end_date
            FROM financial_periods_raw
            WHERE instrument_id = %(iid)s
            ORDER BY fiscal_year, fiscal_quarter, period_type,
                     CASE source
                         WHEN 'sec_edgar' THEN 1
                         WHEN 'companies_house' THEN 2
                         ELSE 99
                     END,
                     -- #682 tiebreak chain: latest filing wins, then
                     -- latest period_end (was ASC pre-fix; inverted
                     -- assumption broke restamped comparatives), then
                     -- source_ref ASC for the rare case where a
                     -- pre-fix compound source_ref ("A,B") coexists
                     -- with a post-fix single source_ref ("A") — the
                     -- single value is lexicographically smaller, so
                     -- ASC picks it deterministically.
                     filed_date DESC NULLS LAST,
                     period_end_date DESC,
                     source_ref ASC
        ) bs
        WHERE fp.instrument_id = %(iid)s
          AND fp.fiscal_year = bs.fiscal_year
          AND fp.fiscal_quarter IS NOT DISTINCT FROM bs.fiscal_quarter
          AND fp.period_type = bs.period_type
          AND NOT (fp.source = bs.source AND fp.period_end_date = bs.period_end_date)
        """,
        {"iid": instrument_id},
    )

    # Phase B2 (#1835): drop STRUCTURALLY-INVALID FY canonical rows — a
    # ``period_type='FY'`` row whose ``months_covered`` is sub-annual
    # (< 11 months) can never be a real annual period; it is a 3-month
    # fact that the pre-fix derivation mislabeled fp=FY (≈2,270 such rows
    # full-population). The duration guard prevents NEW ones, but the
    # already-persisted ones must be removed here; the Step-3 periods_raw
    # rewash guarantees ``best_source`` below will not re-create them
    # (FY periods_raw rows now always span ≥335 days).
    #
    # The predicate is intentionally STRUCTURAL, not "absent from raw":
    # ``financial_facts_raw`` is retention-swept (only the latest few
    # 10-K/10-Q accessions survive — financial_facts_retention.py), so a
    # legitimate older annual row's facts age out of raw while the
    # canonical row is the durable history. Deleting "labels absent from
    # raw" would truncate that history; deleting only ``months_covered <
    # 11`` FY rows touches only the impossible-duration rows and never a
    # valid ``months_covered≈12`` annual row. (Wrong-VALUE but
    # correct-duration rows for aged-out years are corrected when a full
    # ``sec_rebuild`` re-ingests their facts and re-derives — see runbook.)
    # Scoped to source='sec_edgar' (the only writer of this canonical path).
    conn.execute(
        """
        DELETE FROM financial_periods fp
        WHERE fp.instrument_id = %(iid)s
          AND fp.source = 'sec_edgar'
          AND fp.period_type = 'FY'
          AND fp.months_covered IS NOT NULL
          AND fp.months_covered < 11
        """,
        {"iid": instrument_id},
    )

    cur = conn.execute(
        """
        WITH best_source AS (
            SELECT DISTINCT ON (fiscal_year, fiscal_quarter, period_type)
                *
            FROM financial_periods_raw
            WHERE instrument_id = %(iid)s
            ORDER BY fiscal_year, fiscal_quarter, period_type,
                     CASE source
                         WHEN 'sec_edgar' THEN 1
                         WHEN 'companies_house' THEN 2
                         ELSE 99
                     END,
                     -- #682 tiebreak chain: latest filing wins, then
                     -- latest period_end (was ASC pre-fix; inverted
                     -- assumption broke restamped comparatives), then
                     -- source_ref ASC for the rare case where a
                     -- pre-fix compound source_ref ("A,B") coexists
                     -- with a post-fix single source_ref ("A") — the
                     -- single value is lexicographically smaller, so
                     -- ASC picks it deterministically.
                     filed_date DESC NULLS LAST,
                     period_end_date DESC,
                     source_ref ASC
        )
        INSERT INTO financial_periods (
            instrument_id, period_end_date, period_type,
            fiscal_year, fiscal_quarter, period_start_date, months_covered,
            revenue, cost_of_revenue, gross_profit, operating_income,
            net_income, eps_basic, eps_diluted, research_and_dev,
            sga_expense, depreciation_amort, interest_expense, income_tax,
            shares_basic, shares_diluted, sbc_expense,
            total_assets, total_liabilities, shareholders_equity, cash,
            long_term_debt, short_term_debt, shares_outstanding, inventory,
            receivables, payables, goodwill, ppe_net,
            treasury_shares, shares_authorized, shares_issued, retained_earnings,
            assets_current, liabilities_current, cash_restricted,
            additional_paid_in_capital, accumulated_oci,
            operating_cf, investing_cf, financing_cf, capex,
            dividends_paid, dps_declared, buyback_spend,
            public_float_usd,
            comprehensive_income, intangible_amortization,
            deferred_income_tax, other_nonoperating_income,
            antidilutive_securities,
            income_continuing_ops, discontinued_ops, extraordinary_items,
            minority_interest, deferred_tax_liabilities, investment_tax_credit, preferred_stock,
            source, source_ref, reported_currency,
            form_type, filed_date, is_restated, is_derived,
            dividends_paid_concept, shareholders_equity_concept, normalization_status
        )
        -- #2182 part B: a row whose balance sheet no retained filing presents
        -- (balance_sheet_presented = FALSE; the Rule 3-02 P−2 year) keeps the
        -- canonical balance-sheet cells and only FILLS a NULL from raw. A presented
        -- balance sheet overwrites every cell, NULLs included, so nothing sticks.
        -- The CASE columns are exactly _PRESERVED_WHEN_UNPRESENTED_COLUMNS (test-pinned).
        SELECT
            %(iid)s, b.period_end_date, b.period_type,
            b.fiscal_year, b.fiscal_quarter, b.period_start_date, b.months_covered,
            b.revenue, b.cost_of_revenue, b.gross_profit, b.operating_income,
            b.net_income, b.eps_basic, b.eps_diluted, b.research_and_dev,
            b.sga_expense, b.depreciation_amort, b.interest_expense, b.income_tax,
            b.shares_basic, b.shares_diluted, b.sbc_expense,
            CASE WHEN b.balance_sheet_presented THEN b.total_assets
                 ELSE COALESCE(c.total_assets, b.total_assets) END,
            CASE WHEN b.balance_sheet_presented THEN b.total_liabilities
                 ELSE COALESCE(c.total_liabilities, b.total_liabilities) END,
            CASE WHEN b.balance_sheet_presented THEN b.shareholders_equity
                 ELSE COALESCE(c.shareholders_equity, b.shareholders_equity) END,
            CASE WHEN b.balance_sheet_presented THEN b.cash
                 ELSE COALESCE(c.cash, b.cash) END,
            CASE WHEN b.balance_sheet_presented THEN b.long_term_debt
                 ELSE COALESCE(c.long_term_debt, b.long_term_debt) END,
            CASE WHEN b.balance_sheet_presented THEN b.short_term_debt
                 ELSE COALESCE(c.short_term_debt, b.short_term_debt) END,
            CASE WHEN b.balance_sheet_presented THEN b.shares_outstanding
                 ELSE COALESCE(c.shares_outstanding, b.shares_outstanding) END,
            CASE WHEN b.balance_sheet_presented THEN b.inventory
                 ELSE COALESCE(c.inventory, b.inventory) END,
            CASE WHEN b.balance_sheet_presented THEN b.receivables
                 ELSE COALESCE(c.receivables, b.receivables) END,
            CASE WHEN b.balance_sheet_presented THEN b.payables
                 ELSE COALESCE(c.payables, b.payables) END,
            CASE WHEN b.balance_sheet_presented THEN b.goodwill
                 ELSE COALESCE(c.goodwill, b.goodwill) END,
            CASE WHEN b.balance_sheet_presented THEN b.ppe_net
                 ELSE COALESCE(c.ppe_net, b.ppe_net) END,
            CASE WHEN b.balance_sheet_presented THEN b.treasury_shares
                 ELSE COALESCE(c.treasury_shares, b.treasury_shares) END,
            CASE WHEN b.balance_sheet_presented THEN b.shares_authorized
                 ELSE COALESCE(c.shares_authorized, b.shares_authorized) END,
            CASE WHEN b.balance_sheet_presented THEN b.shares_issued
                 ELSE COALESCE(c.shares_issued, b.shares_issued) END,
            CASE WHEN b.balance_sheet_presented THEN b.retained_earnings
                 ELSE COALESCE(c.retained_earnings, b.retained_earnings) END,
            CASE WHEN b.balance_sheet_presented THEN b.assets_current
                 ELSE COALESCE(c.assets_current, b.assets_current) END,
            CASE WHEN b.balance_sheet_presented THEN b.liabilities_current
                 ELSE COALESCE(c.liabilities_current, b.liabilities_current) END,
            CASE WHEN b.balance_sheet_presented THEN b.cash_restricted
                 ELSE COALESCE(c.cash_restricted, b.cash_restricted) END,
            CASE WHEN b.balance_sheet_presented THEN b.additional_paid_in_capital
                 ELSE COALESCE(c.additional_paid_in_capital, b.additional_paid_in_capital) END,
            CASE WHEN b.balance_sheet_presented THEN b.accumulated_oci
                 ELSE COALESCE(c.accumulated_oci, b.accumulated_oci) END,
            b.operating_cf, b.investing_cf, b.financing_cf, b.capex,
            b.dividends_paid, b.dps_declared, b.buyback_spend,
            b.public_float_usd,
            b.comprehensive_income, b.intangible_amortization,
            b.deferred_income_tax, b.other_nonoperating_income,
            b.antidilutive_securities,
            b.income_continuing_ops, b.discontinued_ops, b.extraordinary_items,
            CASE WHEN b.balance_sheet_presented THEN b.minority_interest
                 ELSE COALESCE(c.minority_interest, b.minority_interest) END,
            CASE WHEN b.balance_sheet_presented THEN b.deferred_tax_liabilities
                 ELSE COALESCE(c.deferred_tax_liabilities, b.deferred_tax_liabilities) END,
            CASE WHEN b.balance_sheet_presented THEN b.investment_tax_credit
                 ELSE COALESCE(c.investment_tax_credit, b.investment_tax_credit) END,
            CASE WHEN b.balance_sheet_presented THEN b.preferred_stock
                 ELSE COALESCE(c.preferred_stock, b.preferred_stock) END,
            b.source, b.source_ref, b.reported_currency,
            b.form_type, b.filed_date, b.is_restated, b.is_derived,
            b.dividends_paid_concept,
            -- #3921: the concept travels with the shareholders_equity value the CASE above keeps.
            CASE WHEN NOT b.balance_sheet_presented AND c.shareholders_equity IS NOT NULL
                 THEN c.shareholders_equity_concept ELSE b.shareholders_equity_concept END,
            'normalized'
        FROM best_source b
        LEFT JOIN financial_periods c
          ON c.instrument_id = %(iid)s
         AND c.period_end_date = b.period_end_date
         AND c.period_type = b.period_type
         AND c.superseded_at IS NULL
        ON CONFLICT (instrument_id, period_end_date, period_type)
        DO UPDATE SET
            fiscal_year = EXCLUDED.fiscal_year,
            fiscal_quarter = EXCLUDED.fiscal_quarter,
            period_start_date = EXCLUDED.period_start_date,
            months_covered = EXCLUDED.months_covered,
            reported_currency = EXCLUDED.reported_currency,
            revenue = EXCLUDED.revenue,
            cost_of_revenue = EXCLUDED.cost_of_revenue,
            gross_profit = EXCLUDED.gross_profit,
            operating_income = EXCLUDED.operating_income,
            net_income = EXCLUDED.net_income,
            eps_basic = EXCLUDED.eps_basic,
            eps_diluted = EXCLUDED.eps_diluted,
            research_and_dev = EXCLUDED.research_and_dev,
            sga_expense = EXCLUDED.sga_expense,
            depreciation_amort = EXCLUDED.depreciation_amort,
            interest_expense = EXCLUDED.interest_expense,
            income_tax = EXCLUDED.income_tax,
            shares_basic = EXCLUDED.shares_basic,
            shares_diluted = EXCLUDED.shares_diluted,
            sbc_expense = EXCLUDED.sbc_expense,
            total_assets = EXCLUDED.total_assets,
            total_liabilities = EXCLUDED.total_liabilities,
            shareholders_equity = EXCLUDED.shareholders_equity,
            cash = EXCLUDED.cash,
            long_term_debt = EXCLUDED.long_term_debt,
            short_term_debt = EXCLUDED.short_term_debt,
            shares_outstanding = EXCLUDED.shares_outstanding,
            inventory = EXCLUDED.inventory,
            receivables = EXCLUDED.receivables,
            payables = EXCLUDED.payables,
            goodwill = EXCLUDED.goodwill,
            ppe_net = EXCLUDED.ppe_net,
            operating_cf = EXCLUDED.operating_cf,
            investing_cf = EXCLUDED.investing_cf,
            financing_cf = EXCLUDED.financing_cf,
            capex = EXCLUDED.capex,
            dividends_paid = EXCLUDED.dividends_paid,
            dps_declared = EXCLUDED.dps_declared,
            buyback_spend = EXCLUDED.buyback_spend,
            treasury_shares = EXCLUDED.treasury_shares,
            shares_authorized = EXCLUDED.shares_authorized,
            shares_issued = EXCLUDED.shares_issued,
            retained_earnings = EXCLUDED.retained_earnings,
            public_float_usd = EXCLUDED.public_float_usd,
            assets_current = EXCLUDED.assets_current,
            liabilities_current = EXCLUDED.liabilities_current,
            cash_restricted = EXCLUDED.cash_restricted,
            comprehensive_income = EXCLUDED.comprehensive_income,
            intangible_amortization = EXCLUDED.intangible_amortization,
            deferred_income_tax = EXCLUDED.deferred_income_tax,
            other_nonoperating_income = EXCLUDED.other_nonoperating_income,
            additional_paid_in_capital = EXCLUDED.additional_paid_in_capital,
            accumulated_oci = EXCLUDED.accumulated_oci,
            antidilutive_securities = EXCLUDED.antidilutive_securities,
            income_continuing_ops = EXCLUDED.income_continuing_ops,
            discontinued_ops = EXCLUDED.discontinued_ops,
            extraordinary_items = EXCLUDED.extraordinary_items,
            minority_interest = EXCLUDED.minority_interest,
            deferred_tax_liabilities = EXCLUDED.deferred_tax_liabilities,
            investment_tax_credit = EXCLUDED.investment_tax_credit,
            preferred_stock = EXCLUDED.preferred_stock,
            source = EXCLUDED.source,
            source_ref = EXCLUDED.source_ref,
            form_type = EXCLUDED.form_type,
            filed_date = EXCLUDED.filed_date,
            is_restated = EXCLUDED.is_restated,
            is_derived = EXCLUDED.is_derived,
            dividends_paid_concept = EXCLUDED.dividends_paid_concept,
            shareholders_equity_concept = EXCLUDED.shareholders_equity_concept,
            normalization_status = 'normalized'
        """,
        {"iid": instrument_id},
    )
    upserted = cur.rowcount

    # Phase B3 (#3547): drop canonical rows whose period ends after the latest
    # filing that reports it — structurally impossible, same reasoning as B2.
    # ``_fact_period_ended_by_filing`` stops NEW ones; rows persisted before it
    # survive a rewash once their facts age out of the retention-swept raw layer,
    # so they must be removed here. Runs AFTER the insert so a stale
    # ``financial_periods_raw`` row (an instrument with no facts left to rewash
    # it) cannot re-insert one either. A row's ``filed_date`` is the LATEST filing
    # among its facts, so a later amendment only raises it: the predicate holds
    # only when every contributing filing predates the period end. NULL never
    # matches. Hard delete, like B and B2 — this table is derived state; I6
    # soft-close binds the observation tables.
    b3 = conn.execute(
        """
        DELETE FROM financial_periods fp
        WHERE fp.instrument_id = %(iid)s
          AND fp.source = 'sec_edgar'
          AND fp.period_end_date > fp.filed_date
        RETURNING fp.period_type, fp.period_end_date, fp.filed_date
        """,
        {"iid": instrument_id},
    ).fetchall()
    if b3:
        logger.info("financial_periods B3 (#3547): instrument %d dropped future-period rows %s", instrument_id, b3)

    return upserted


@dataclass(frozen=True)
class NormalizationSummary:
    instruments_processed: int
    periods_raw_upserted: int
    periods_canonical_upserted: int
    # Instruments whose transaction raised and rolled back (logged, not re-raised).
    instruments_failed: int = 0


def _record_treasury_observations_for_instrument(
    conn: psycopg.Connection[tuple],
    *,
    instrument_id: int,
) -> None:
    """Record one ``ownership_treasury_observations`` row per quarterly
    period_end with non-null treasury_shares for one instrument, then
    refresh ``ownership_treasury_current`` once.

    Mirrors the legacy batch-sync rule in
    ``ownership_observations_sync.sync_treasury``:

      - Filter: ``treasury_shares IS NOT NULL`` AND
        ``period_type IN ('Q1','Q2','Q3','Q4')`` (spec line: only
        Q1-Q4 periods carry the canonical treasury count; YTD / FY
        rollups would double-count).
      - Synthetic ``source_document_id``: ``f'{instrument_id}|{period_end}'``
        — the canonical financial_periods row doesn't carry an
        accession_number, and this id is stable across re-runs so
        re-normalize is idempotent on the observation natural key.
      - ``filed_at``: ``filed_date`` from financial_periods when known;
        else period_end-anchored midnight UTC.
      - ``ownership_nature``: pinned to ``'economic'`` (issuer-held
        shares — not Rule 13d-3 beneficial).
    """
    from uuid import uuid4

    run_id = uuid4()
    rows_recorded = 0
    cur = conn.execute(
        """
        SELECT period_end_date, treasury_shares, filed_date
        FROM financial_periods
        WHERE instrument_id = %(iid)s
          AND treasury_shares IS NOT NULL
          AND superseded_at IS NULL
          AND period_type IN ('Q1','Q2','Q3','Q4')
        ORDER BY period_end_date ASC
        """,
        {"iid": instrument_id},
    )
    for row in cur.fetchall():
        period_end, treasury_shares, filed_date = row[0], row[1], row[2]
        synthetic_doc_id = f"{instrument_id}|{period_end.isoformat()}"
        filed_at = (
            datetime.combine(filed_date, datetime.min.time(), tzinfo=UTC)
            if filed_date is not None
            else datetime.combine(period_end, datetime.min.time(), tzinfo=UTC)
        )
        record_treasury_observation(
            conn,
            instrument_id=instrument_id,
            source="xbrl_dei",
            source_document_id=synthetic_doc_id,
            source_accession=None,
            source_field="TreasuryStockShares",
            source_url=None,
            filed_at=filed_at,
            period_start=None,
            period_end=period_end,
            ingest_run_id=run_id,
            treasury_shares=Decimal(treasury_shares),
        )
        rows_recorded += 1

    if rows_recorded > 0:
        refresh_treasury_current(conn, instrument_id=instrument_id)


def derive_gated_dps_periods(
    conn: psycopg.Connection[Any],
    instrument_id: int,
    fact_rows: Sequence[FactRow],
    reported_currency: str = "USD",
) -> tuple[list[PeriodRow], dict[int, DpsGroupOutcome]]:
    """The flag-on derivation (#3947 Amendment 1 A3): both derivations, gated per fiscal-year group.

    Reads the decision inputs and the instrument's stored ``dps_declared`` cells (current ``sec_edgar`` rows).
    Returns the periods to write and each group's outcome, which the A/B reads.
    """
    decisions: dict[FactRow, DpsScaleDecision] = {}
    accessions = sorted({f.accession_number for f in fact_rows if f.concept == _DPS_INLINE_CONCEPT})
    if accessions:
        scans, ciks, occurrences = _load_dps_inline_scale_inputs(conn, instrument_id, accessions)
        decisions = _dps_fact_inline_scale_decisions(fact_rows, scans, ciks, occurrences)
    dps_values = {f: d.value for f, d in decisions.items() if d.action == "restore"}
    off = _derive_periods_from_facts(fact_rows, reported_currency)
    # Nothing restored: the on arm equals off, so copy the rows (the gate only reassigns ``dps_declared``).
    on = (
        _derive_periods_from_facts(fact_rows, reported_currency, dps_values)
        if dps_values
        else [replace(r) for r in off]
    )
    stored = {
        (r[0], r[1], r[2]): r[3]
        for r in conn.execute(
            "SELECT fiscal_year, period_type, period_end_date, dps_declared FROM financial_periods"
            " WHERE instrument_id = %s AND source = 'sec_edgar' AND superseded_at IS NULL",
            (instrument_id,),
        ).fetchall()
    }
    outcomes = _gate_dps_groups(off, on, decisions, stored)
    return off, outcomes


def lock_instrument_for_normalize(conn: psycopg.Connection[Any], instrument_id: int) -> None:
    """Serialise every writer of one instrument's periods (#3947), to the end of the current transaction.

    The re-normalise drain, ``daily_financial_facts``, force-refresh and bootstrap all reach it through
    :func:`normalize_financial_periods`. The key is a 64-bit hash of a namespaced text, so a BIGINT id is never
    narrowed; a hash collision only makes two instruments wait for each other.
    """
    conn.execute(
        "SELECT pg_advisory_xact_lock(hashtextextended('normalize_financial_periods:' || %s::text, 0))",
        (instrument_id,),
    )


def normalize_financial_periods(
    conn: psycopg.Connection[tuple],
    instrument_ids: Sequence[int] | None = None,
    *,
    dps_inline_scale: bool | None = None,
    payloads: Mapping[int, Sequence[XbrlFact]] | None = None,
) -> NormalizationSummary:
    """Full normalization pipeline: facts_raw -> periods_raw -> canonical.

    If ``instrument_ids`` is None, processes all instruments that have
    facts in financial_facts_raw.

    ``payloads`` maps an instrument to its fetched companyfacts payload; such an instrument
    derives from the payload instead of raw (#1620). Raw holds only the retention window,
    so deriving from it alone loses older periods and changes some in-window values.

    ``dps_inline_scale`` applies the #3947 DPS inline-scale decisions; ``None``
    reads ``EBULL_DPS_INLINE_SCALE_ENABLED``. The A/B passes it explicitly.
    """
    if dps_inline_scale is None:
        dps_inline_scale = settings.dps_inline_scale_enabled
    # Determine which instruments to process. Capture the caller's
    # original intent (None = full universe; supplied list = explicit
    # sub-cohort) BEFORE the None-defaulting overwrites the param so
    # the #1273 PR2 fingerprint can declare the correct scope.
    _instrument_scope = "universe_with_facts" if instrument_ids is None else "explicit_list"
    if instrument_ids is None:
        cur = conn.execute("SELECT DISTINCT instrument_id FROM financial_facts_raw")
        instrument_ids = [row[0] for row in cur.fetchall()]
    # One order for every caller: inside a caller's open transaction each instrument lock is held until that
    # transaction ends, so two overlapping calls taking them in different orders could deadlock (#3947).
    instrument_ids = sorted(set(instrument_ids))

    total_raw = 0
    total_canonical = 0
    total_failed = 0

    # #1273 PR2 — long-pole stage instrumentation (S25). Pin target +
    # fingerprint when called from the bootstrap dispatcher.
    progress_ctx = resolve_progress_context()
    if progress_ctx is not None:
        fingerprint = f"instrument_scope={_instrument_scope};source_table=financial_facts_raw"
        set_stage_target(
            run_id=progress_ctx.run_id,
            stage_key=progress_ctx.stage_key,
            target_count=len(instrument_ids),
            cohort_fingerprint=fingerprint,
        )
    _emit_every_n = max(1, len(instrument_ids) // 100) if instrument_ids else 0
    _last_progress_emit = time.monotonic()
    _processed_count = 0

    for iid in instrument_ids:
        try:
            with conn.transaction():
                # Held to the end of the instrument's transaction (the outer one when nested): two
                # normalisations of one instrument never interleave their rewash (#3947).
                lock_instrument_for_normalize(conn, iid)
                # Step 1: Read facts for this instrument: from the caller's payload when it has one (#1620: raw
                # holds only the retention window), else from raw.
                if payloads is not None and iid in payloads:
                    fact_rows = fact_rows_from_payload(payloads[iid])
                else:
                    cur = conn.execute(
                        """
                        SELECT concept, unit, period_start, period_end, val,
                               frame, form_type, fiscal_year, fiscal_period,
                               accession_number, filed_date
                        FROM financial_facts_raw
                        WHERE instrument_id = %(iid)s
                          AND fiscal_year IS NOT NULL
                          AND fiscal_period IS NOT NULL
                        ORDER BY period_end, concept
                        """,
                        {"iid": iid},
                    )
                    fact_rows = [
                        FactRow(
                            concept=r[0],
                            unit=r[1],
                            period_start=r[2],
                            period_end=r[3],
                            val=r[4],
                            frame=r[5],
                            form_type=r[6],
                            fiscal_year=r[7],
                            fiscal_period=r[8],
                            accession_number=r[9],
                            filed_date=r[10],
                        )
                        for r in cur.fetchall()
                    ]

                if not fact_rows:
                    continue

                # Determine reported currency (always USD for SEC)
                reported_currency = "USD"

                # Step 2: Derive periods from facts
                if dps_inline_scale:
                    periods, _ = derive_gated_dps_periods(conn, iid, fact_rows, reported_currency)
                else:
                    periods = _derive_periods_from_facts(fact_rows, reported_currency)

                # Step 3: Rewash financial_periods_raw for this instrument.
                # #1835 — DELETE-then-INSERT (the established rewash pattern,
                # cf. refresh_*_current / 13F / DEF14A) so re-normalization is
                # idempotent-REPLACING, not merely additive. Without this, raw
                # rows from a superseded derivation (e.g. a 3-month fact
                # mislabeled fp=FY, now dropped by the duration guard) would
                # linger in periods_raw and keep re-feeding the canonical merge.
                # Every row this path writes is source='sec_edgar'; scope the
                # delete to that source so a future companies_house fundamentals
                # path is untouched.
                conn.execute(
                    "DELETE FROM financial_periods_raw WHERE instrument_id = %(iid)s AND source = 'sec_edgar'",
                    {"iid": iid},
                )
                raw_count = 0
                for period in periods:
                    if _upsert_period_raw(conn, instrument_id=iid, period=period):
                        raw_count += 1
                total_raw += raw_count

                # Step 4: Canonical merge
                canonical_count = _canonical_merge_instrument(conn, iid)
                total_canonical += canonical_count

                # Step 5: Treasury write-through (#891 / spec
                # §"Eliminate periodic re-scan jobs"). Replaces nightly
                # ownership_observations_sync.sync_treasury read-from-
                # canonical-table path. Records one observation per
                # quarterly period_end with non-null treasury_shares,
                # then refreshes ownership_treasury_current once.
                _record_treasury_observations_for_instrument(conn, instrument_id=iid)

                # Step 6: fundamentals_snapshot write-through (#2008).
                # Same rewash discipline as steps 3-4: the snapshot is
                # derived state; re-normalization replaces it wholesale.
                snapshot_count = _write_snapshots_from_periods(conn, instrument_id=iid)

                logger.info(
                    "Normalized instrument %d: %d raw periods, %d canonical, %d snapshots",
                    iid,
                    raw_count,
                    canonical_count,
                    snapshot_count,
                )
        except psycopg.errors.SerializationFailure:
            # Only a REPEATABLE READ / SERIALIZABLE caller sees this (the #3947 A/B); every later statement of its
            # snapshot would fail the same way, so the caller retries the whole transaction instead.
            raise
        except Exception:
            logger.exception("Failed to normalize instrument %d", iid)
            total_failed += 1
        # #1273 PR2 — cadenced operator-progress emit. _processed_count
        # advances regardless of per-instrument success so the bar
        # tracks attempt progress (mirrors S22's filers_attempted).
        _processed_count += 1
        if progress_ctx is not None:
            _now = time.monotonic()
            if _processed_count % _emit_every_n == 0 or _now - _last_progress_emit > 30:
                set_stage_processed(
                    run_id=progress_ctx.run_id,
                    stage_key=progress_ctx.stage_key,
                    processed_count=_processed_count,
                )
                _last_progress_emit = _now

    # #1273 PR2 — final operator-progress emit on exit.
    if progress_ctx is not None:
        set_stage_processed(
            run_id=progress_ctx.run_id,
            stage_key=progress_ctx.stage_key,
            processed_count=_processed_count,
        )

    return NormalizationSummary(
        instruments_processed=len(instrument_ids),
        periods_raw_upserted=total_raw,
        periods_canonical_upserted=total_canonical,
        instruments_failed=total_failed,
    )


_FACT_VAL_QUANTUM: Final = Decimal("0.000001")  # financial_facts_raw.val is NUMERIC(30,6)


def fact_rows_from_payload(facts: Sequence[XbrlFact]) -> list[FactRow]:
    """The rows :func:`normalize_financial_periods` would read back from raw had the whole payload been
    upserted (#1620): one per raw identity key, the last occurrence winning as in the upsert, ``val``
    rounded to the column's scale, rows without a fiscal year or period dropped, in the read's order."""
    by_identity: dict[tuple[object, ...], XbrlFact] = {}
    for f in facts:
        by_identity[(f.concept, f.unit, f.period_start or date(1, 1, 1), f.period_end, f.accession_number)] = f
    rows = [
        FactRow(
            concept=f.concept,
            unit=f.unit,
            period_start=f.period_start,
            period_end=f.period_end,
            val=f.val.quantize(_FACT_VAL_QUANTUM, rounding=ROUND_HALF_UP),
            frame=f.frame,
            form_type=f.form_type,
            fiscal_year=f.fiscal_year,
            fiscal_period=f.fiscal_period,
            accession_number=f.accession_number,
            filed_date=f.filed_date,
        )
        for f in by_identity.values()
        if f.fiscal_year is not None and f.fiscal_period is not None
    ]
    rows.sort(key=lambda r: (r.period_end, r.concept))
    return rows


def _add_summaries(a: NormalizationSummary, b: NormalizationSummary) -> NormalizationSummary:
    return NormalizationSummary(
        instruments_processed=a.instruments_processed + b.instruments_processed,
        periods_raw_upserted=a.periods_raw_upserted + b.periods_raw_upserted,
        periods_canonical_upserted=a.periods_canonical_upserted + b.periods_canonical_upserted,
        instruments_failed=a.instruments_failed + b.instruments_failed,
    )


class NormaliseFailed(RuntimeError):
    """:func:`store_and_normalise_payload` could not normalise the payload; the caller's transaction must roll back."""


def store_and_normalise_payload(
    conn: psycopg.Connection[tuple],
    *,
    instrument_id: int,
    facts: Sequence[XbrlFact],
    ingestion_run_id: int,
    dps_inline_scale: bool | None = None,
) -> tuple[int, int, NormalizationSummary]:
    """Write one instrument's whole fetched companyfacts payload (#1620): store the retention window in raw and
    normalise its periods from the full payload, in the caller's transaction.

    Before #1620 the whole payload went to raw so normalisation could read it back, and the retention sweep then
    deleted most of it again (see ``docs/proposals/infra/2026-09-17-1620-facts-raw-footprint.md``).

    A normalisation failure raises :class:`NormaliseFailed` so the caller's transaction rolls the raw write back
    with it: raw keeps only the window, so a committed write whose payload never reached the canonical store could
    not be re-derived from raw later. The caller's watermark rolls back too, and the next run fetches again. An
    empty payload carries no history, so the instrument is normalised from raw as before. Returns
    ``(upserted, skipped, summary)``."""
    upserted, skipped = upsert_facts_for_instrument(
        conn,
        instrument_id=instrument_id,
        facts=facts,
        ingestion_run_id=ingestion_run_id,
        complete_payload=True,
        retention_window=True,
    )
    summary = normalize_financial_periods(
        conn, [instrument_id], dps_inline_scale=dps_inline_scale, payloads={instrument_id: facts} if facts else None
    )
    if summary.instruments_failed:
        raise NormaliseFailed(f"normalisation of instrument {instrument_id} failed")
    return upserted, skipped, summary


# ============================================================================
# Section 4: SEC change-driven planner/executor (was sec_incremental.py)
# ============================================================================


# 30-day rolling window covers typical outage / offline scenarios
# (weekend + holiday + a few days of developer laptop being off)
# without explicit backfill. Each day has its own watermark keyed by
# ISO date, so once a day's master-index has been committed the next
# run gets a 304 and pays only the conditional-GET round-trip. A
# 30-call burst at the 10 rps SEC cap is bounded at ~3s.
#
# Gaps longer than this window are handled by the stale-watermark
# submissions.json backfill path (issue #410) — see
# ``_stale_submission_ciks`` below.
LOOKBACK_DAYS = 30


# Per-run cap on the submissions.json backfill for stale-watermark
# CIKs (#410). This is a rare-path branch; in steady state zero CIKs
# are stale and the extra SQL query is a bounded no-op. After a long
# outage many CIKs may qualify — the cap bounds blast radius so a
# single run cannot burn the SEC rate budget on backfill alone. At
# 10 rps the SEC cap is 36,000 calls/hour, so 200 is generous without
# being reckless.
SUBMISSIONS_STALE_BACKFILL_CAP = 200

# 6-K (foreign-private-issuer interim reports) is deliberately
# excluded — typically lacks structured XBRL, so refreshing
# companyfacts on 6-K yields no new fundamentals rows.
FUNDAMENTALS_FORMS: frozenset[str] = frozenset(
    {
        "10-K",
        "10-K/A",
        "10-Q",
        "10-Q/A",
        "20-F",
        "20-F/A",
        "40-F",
        "40-F/A",
    }
)


@dataclass(frozen=True)
class RefreshPlan:
    """One run's worth of work for ``daily_financial_facts``.

    - ``seeds`` — CIKs with no prior watermark row; full backfill.
    - ``refreshes`` — CIKs that filed a fundamentals form in the window
      with an accession newer than the stored watermark.
    - ``submissions_only_advances`` — CIKs that filed a non-fundamentals
      form (e.g. 8-K). Advance ``sec.submissions`` watermark only; no
      companyfacts pull.
    - ``pending_master_index_writes`` — per-day master-index watermarks
      that the planner parsed but has NOT yet committed. The executor
      commits each one only when every covered CIK whose filing appeared
      in that day's hits has been processed successfully. A failed CIK
      leaves its day's watermark un-advanced so the next run re-fetches
      the master-index on 200, re-parses, and re-plans the failed CIK.
    - ``ciks_by_day`` — ISO-date to list-of-hit-CIKs mapping used by
      the executor to decide which pending master-index writes are safe
      to commit.
    - ``new_filings_by_cik`` — per-CIK list of master-index entries
      that landed in this cycle. Populated for every covered CIK that
      had at least one master-index hit in the 7-day window (including
      seeds that happened to file this week). The executor only
      consumes this dict on the refresh + submissions-only paths; the
      seed path ignores it because seeds need full historical backfill
      (#268 Chunk E), not just this week's entries.
    - ``submissions_by_cik`` — per-CIK ``submissions.json`` dict the
      planner already fetched while computing ``top_accession``.
      Populated for every CIK on the refresh / submissions-only /
      stale-watermark-backfill paths so the executor reuses the body
      to apply 8-K ``items[]`` and entity-profile extractions instead
      of re-fetching (or, worse, silently skipping the extractions —
      #675 was caused by the planner discarding this dict and the
      executor's extractions sitting inside an ``else`` branch that
      only fired on seed/first-time-refresh). Seed-path CIKs are
      absent here because the planner doesn't fetch submissions for
      seeds; the executor still fetches them directly in that case.
    """

    seeds: list[str] = field(default_factory=list)
    # refreshes carries (cik, top_accession) so the executor reuses
    # the accession the planner already fetched — no second
    # submissions.json request per refresh CIK.
    refreshes: list[tuple[str, str]] = field(default_factory=list)
    submissions_only_advances: list[tuple[str, str]] = field(default_factory=list)
    pending_master_index_writes: list[tuple[str, str, str]] = field(default_factory=list)
    ciks_by_day: dict[str, list[str]] = field(default_factory=dict)
    new_filings_by_cik: dict[str, list[MasterIndexEntry]] = field(default_factory=dict)
    submissions_by_cik: dict[str, dict[str, Any]] = field(default_factory=dict)
    # CIKs skipped during planning itself (fetch_submissions returned None
    # or filings.recent was empty). These never make it to
    # seeds/refreshes/submissions_only_advances, so the executor's
    # ``failed`` list does not capture them — but their master-index
    # day must still withhold. Executor unions this set into its
    # commit-gate so planner-phase transient skips block the watermark
    # advance exactly like executor-phase failures do.
    failed_plan_ciks: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class RefreshOutcome:
    """Per-category counters + per-CIK failure list for one run.

    ``failed`` is ``list[(cik, exception_class_name)]`` — a CIK appears
    here iff its per-CIK transaction was rolled back. Successful CIKs
    do not appear regardless of category.
    """

    seeded: int = 0
    refreshed: int = 0
    submissions_advanced: int = 0
    failed: list[tuple[str, str]] = field(default_factory=list)
    # #1620: every written CIK is normalised from its payload as it is written. A CIK whose
    # normalisation failed rolled back and is listed in ``failed``.
    periods_raw_upserted: int = 0
    periods_canonical_upserted: int = 0


def _load_covered_us_ciks(conn: psycopg.Connection[tuple]) -> list[str]:
    cur = conn.execute(
        """
        SELECT ei.identifier_value
        FROM instruments i
        JOIN external_identifiers ei
            ON ei.instrument_id = i.instrument_id
            AND ei.provider = 'sec'
            AND ei.identifier_type = 'cik'
            AND ei.is_primary = TRUE
        WHERE i.is_tradable = TRUE
        ORDER BY ei.identifier_value
        """
    )
    return [row[0] for row in cur.fetchall()]


def _lookback_dates(today: date) -> list[date]:
    return [today - timedelta(days=i) for i in range(LOOKBACK_DAYS)]


def _stale_submission_ciks(
    conn: psycopg.Connection[tuple],
    *,
    covered: list[str],
    today: date,
    exclude: set[str],
    limit: int,
) -> list[str]:
    """Covered CIKs whose ``sec.submissions`` watermark has not been
    refreshed in the last ``LOOKBACK_DAYS`` days.

    Steady-state (short outage, at most a few days) returns an empty
    list — every active CIK's watermark was touched on the last run.
    After a long outage — longer than ``LOOKBACK_DAYS`` — CIKs that
    filed during the gap are silently skipped by the master-index
    window because their filings fall outside the planner's lookback.
    Those CIKs are rescued here: the backfill path fetches
    ``submissions.json`` unconditionally and diffs the top accession
    against the stored watermark, enqueuing any new filings for a
    refresh.

    - ``covered`` is the list of covered US CIKs, already loaded by
      the caller.  Passed in so we do not re-query the cohort.
    - ``exclude`` is the set of CIKs already queued as a seed or
      refresh this run — they do not need a second backfill pass.
    - ``limit`` bounds the number of CIKs returned per run.  Returns
      the oldest-watermark CIKs first so a long-outage backfill
      progresses steadily rather than rotating through the same
      hundred CIKs forever.
    """
    if not covered or limit <= 0:
        return []
    cutoff = today - timedelta(days=LOOKBACK_DAYS)
    # Parameterise the IN clause via a single ARRAY param to avoid
    # fan-out over N placeholders and to stay safe against CIK lists
    # that grow to thousands of entries.
    rows = conn.execute(
        """
        SELECT key
        FROM external_data_watermarks
        WHERE source = 'sec.submissions'
          AND fetched_at < %s
          AND key = ANY(%s)
          AND NOT (key = ANY(%s))
        ORDER BY fetched_at ASC
        LIMIT %s
        """,
        (cutoff, covered, list(exclude), limit),
    ).fetchall()
    return [str(r[0]) for r in rows]


def _top_accession_from_submissions(
    submissions: dict[str, object],
) -> str | None:
    """Return the top accession number or None for empty submissions."""
    filings_block = submissions.get("filings")
    if not isinstance(filings_block, dict):
        return None
    recent = filings_block.get("recent")
    if not isinstance(recent, dict):
        return None
    accessions = recent.get("accessionNumber") or []
    if not accessions:
        return None
    return str(accessions[0])


def plan_refresh(
    conn: psycopg.Connection[tuple],
    provider: SecFilingsProvider,
    *,
    today: date,
) -> RefreshPlan:
    """Derive the work for a single daily_financial_facts run.

    Steps:

    1. Load covered-US CIKs (tradable instruments with a primary
       ``sec.cik`` external identifier).
    2. Fetch the 7-day master-index window with conditional GET. Each
       day has its own ``sec.master-index`` watermark keyed by ISO
       date. 304 and 404 both short-circuit (no watermark write).
    3. Intersect the master-index hits with the covered cohort.
    4. For each covered CIK, compare against its ``sec.submissions``
       watermark and bucket into seeds / refreshes /
       submissions_only_advances.

    The planner is pure (no data writes except watermark rows on the
    master-index). Actual companyfacts pulls happen in Task 5's
    ``execute_refresh``.
    """
    covered = _load_covered_us_ciks(conn)
    if not covered:
        return RefreshPlan()

    master_hits_by_cik: dict[str, list[MasterIndexEntry]] = {}
    # Per-day provenance so the executor can commit master-index
    # watermarks only when every CIK hit on that day was processed.
    ciks_by_day: dict[str, set[str]] = {}
    pending_master_index_writes: list[tuple[str, str, str]] = []

    for target in _lookback_dates(today):
        wm = get_watermark(conn, "sec.master-index", target.isoformat())
        if_modified_since = wm.watermark if wm else None
        result = provider.fetch_master_index(target, if_modified_since=if_modified_since)
        if result is None:
            # 304 Not Modified OR 404 (weekend / holiday): nothing to
            # parse, and no Last-Modified to persist on 404. The 304
            # path is safe — the stored watermark is still the correct
            # ``If-Modified-Since`` for next run.
            continue

        if wm is not None and wm.response_hash == result.body_hash:
            # Body identical to the last run but without a 304 —
            # watermark + hash are unchanged so no commit is required.
            # Skip re-parsing; next run still has a valid watermark.
            continue

        entries = parse_master_index(result.body)
        day_ciks: set[str] = set()
        for entry in entries:
            master_hits_by_cik.setdefault(entry.cik, []).append(entry)
            day_ciks.add(entry.cik)

        # Capture the watermark write as pending — executor commits it
        # only if every covered CIK on this day completes successfully.
        # A mid-run failure leaves the watermark un-advanced so the next
        # run re-fetches this day's master-index (200), re-parses, and
        # re-plans the missed CIK instead of 304-skipping it forever.
        iso = target.isoformat()
        pending_master_index_writes.append((iso, result.last_modified or "", result.body_hash))
        ciks_by_day[iso] = day_ciks

    seeds: list[str] = []
    refreshes: list[tuple[str, str]] = []
    submissions_only: list[tuple[str, str]] = []
    # #675: keep the planner-fetched submissions body alive so the
    # executor can apply 8-K items[] + entity profile without a second
    # fetch (or, worse, silently skipping the extraction). Populated
    # for every CIK that lands in refreshes / submissions_only /
    # stale-backfill refreshes.
    submissions_by_cik: dict[str, dict[str, Any]] = {}
    failed_plan_ciks: list[str] = []

    covered_set = set(covered)
    # Drop hits outside the cohort before the per-CIK loop so we never
    # issue a submissions fetch for a rogue master-index entry. The
    # ``.get(cik)`` lookup below would implicitly filter anyway, but
    # an explicit intersect documents intent.
    master_hits_by_cik = {cik: entries for cik, entries in master_hits_by_cik.items() if cik in covered_set}
    # Restrict per-day cohort tracking to covered CIKs too — the
    # executor's commit-if-all-succeeded check only cares about CIKs
    # that were actually planned this run.
    ciks_by_day_filtered: dict[str, list[str]] = {iso: sorted(ciks & covered_set) for iso, ciks in ciks_by_day.items()}

    for cik in covered:
        wm = get_watermark(conn, "sec.submissions", cik)
        if wm is None:
            seeds.append(cik)
            continue

        entries = master_hits_by_cik.get(cik)
        if not entries:
            continue

        submissions = provider.fetch_submissions(cik)
        if submissions is None:
            # Transient planner-phase skip — feed into failed_plan_ciks
            # so the executor's commit-gate withholds this day's
            # master-index watermark. Without this, the day would
            # commit, the next run would 304, and this CIK would be
            # permanently skipped.
            logger.warning(
                "plan_refresh: fetch_submissions returned None for cik=%s "
                "despite master-index hit — withholding master-index watermark",
                cik,
            )
            failed_plan_ciks.append(cik)
            continue
        top_accession = _top_accession_from_submissions(submissions)
        if top_accession is None:
            logger.warning(
                "plan_refresh: submissions.json for cik=%s has empty filings.recent "
                "despite master-index hit — withholding master-index watermark",
                cik,
            )
            failed_plan_ciks.append(cik)
            continue
        if top_accession == wm.watermark:
            # Amendment or re-listing of a filing we already have.
            # We still capture the submissions body — even when
            # ``top_accession`` is unchanged, the executor may want
            # the dict for items/entity-profile extraction. The
            # current main path returns above without enqueueing
            # this CIK, so we do too — extraction-only paths land
            # via stale-watermark backfill.
            continue

        # Capture the submissions body so the executor can apply 8-K
        # items[] + entity profile without a second fetch (#675). Set
        # before the form-type branching so both refreshes and
        # submissions-only land in ``submissions_by_cik``.
        submissions_by_cik[cik] = submissions
        hit_forms = {e.form_type for e in entries}
        if hit_forms & FUNDAMENTALS_FORMS:
            refreshes.append((cik, top_accession))
        else:
            submissions_only.append((cik, top_accession))

    # --- Stale-watermark backfill (#410) ------------------------------
    # Covered CIKs whose sec.submissions watermark is older than
    # LOOKBACK_DAYS AND that did not hit the master-index this window
    # would otherwise be silently skipped — they filed during a gap
    # longer than the window. Rescue them by fetching submissions.json
    # unconditionally and comparing top_accession against the stored
    # watermark. Rare-path branch: in steady state this SQL returns
    # zero rows and the extra work is bounded.
    #
    # Exclude every CIK the main loop already inspected — ``seeds``
    # covers CIKs with no watermark, and ``master_hits_by_cik`` covers
    # CIKs that went through the main-loop submissions.json lookup
    # (whether that produced a refresh, a submissions-only advance, a
    # failed-plan flag, or the "accession unchanged" no-op). Either
    # way, the main loop has already fetched submissions.json for them
    # this run; the backfill path must not double-fetch.
    already_handled = set(seeds) | set(master_hits_by_cik.keys())
    stale_ciks = _stale_submission_ciks(
        conn,
        covered=covered,
        today=today,
        exclude=already_handled,
        limit=SUBMISSIONS_STALE_BACKFILL_CAP,
    )
    if stale_ciks:
        logger.info(
            "plan_refresh: stale-watermark backfill for %d CIK(s) (cap=%d)",
            len(stale_ciks),
            SUBMISSIONS_STALE_BACKFILL_CAP,
        )
    for cik in stale_ciks:
        wm = get_watermark(conn, "sec.submissions", cik)
        if wm is None:
            # Belt-and-braces: _stale_submission_ciks guarantees this
            # CIK has a watermark row; a concurrent delete between the
            # SELECT and this lookup would fall here. Treat as seed so
            # the executor runs a full backfill.
            seeds.append(cik)
            continue
        submissions = provider.fetch_submissions(cik)
        if submissions is None:
            # Transient. Same invariant as the main loop: withhold the
            # master-index watermark by flagging this CIK so the next
            # run retries.
            logger.warning(
                "plan_refresh: backfill fetch_submissions returned None for cik=%s — will retry next run",
                cik,
            )
            failed_plan_ciks.append(cik)
            continue
        top_accession = _top_accession_from_submissions(submissions)
        if top_accession is None:
            logger.warning(
                "plan_refresh: backfill submissions.json for cik=%s has empty filings.recent",
                cik,
            )
            failed_plan_ciks.append(cik)
            continue
        if top_accession == wm.watermark:
            # No new filings since the last watermark — this CIK has
            # genuinely been idle during the outage. Advance
            # ``fetched_at`` so the ``ORDER BY fetched_at ASC LIMIT``
            # cap can make forward progress: without this, the same
            # oldest-fetched CIKs would monopolise the cap on every
            # run and newer stale CIKs would starve indefinitely. The
            # UPDATE is idempotent and touches a single row.
            conn.execute(
                "UPDATE external_data_watermarks SET fetched_at = NOW() WHERE source = 'sec.submissions' AND key = %s",
                (cik,),
            )
            continue
        # A new filing arrived during the outage. Enqueue as refresh —
        # the executor will fetch companyfacts and advance both
        # watermarks atomically. Capture the submissions body so the
        # executor extracts 8-K items + entity profile without a
        # second fetch (#675).
        submissions_by_cik[cik] = submissions
        refreshes.append((cik, top_accession))

    return RefreshPlan(
        seeds=sorted(seeds),
        refreshes=sorted(refreshes),
        submissions_only_advances=sorted(submissions_only),
        pending_master_index_writes=pending_master_index_writes,
        ciks_by_day=ciks_by_day_filtered,
        failed_plan_ciks=sorted(failed_plan_ciks),
        # master_hits_by_cik has already been intersected with the
        # covered cohort above; pass it through so the executor can
        # upsert each hit into filing_events.
        new_filings_by_cik=master_hits_by_cik,
        submissions_by_cik=submissions_by_cik,
    )


def _instrument_for_cik(
    conn: psycopg.Connection[tuple],
    cik: str,
) -> tuple[int, str] | None:
    """Resolve a CIK to (instrument_id, symbol) via external_identifiers.

    Returns None if no tradable instrument has a primary sec.cik
    identifier for this CIK. A non-None result guarantees the
    instrument is currently tradable.
    """
    row = conn.execute(
        """
        SELECT i.instrument_id, i.symbol
        FROM instruments i
        JOIN external_identifiers ei
            ON ei.instrument_id = i.instrument_id
            AND ei.provider = 'sec'
            AND ei.identifier_type = 'cik'
            AND ei.identifier_value = %s
            AND ei.is_primary = TRUE
        WHERE i.is_tradable = TRUE
        """,
        (cik,),
    ).fetchone()
    if row is None:
        return None
    return int(row[0]), str(row[1])


def _upsert_filing_from_master_index(
    conn: psycopg.Connection[tuple],
    *,
    instrument_id: int,
    entry: MasterIndexEntry,
    symbol: str,
) -> None:
    """Upsert a filing_events row from a master-index entry.

    Distinct from ``filings._upsert_filing`` on the ON CONFLICT path:
    when the row already exists, we DO NOT overwrite ``primary_document_url``
    or ``source_url``. Master-index only carries the generic
    ``{accession}-index.htm`` landing page, whereas the submissions-
    based ingest (``daily_research_refresh``) stores the specific
    primary document (e.g. ``aapl-20260330.htm``). A master-index
    upsert arriving after the richer ingest must not downgrade the URL.
    COALESCE preserves the existing value unless it is NULL.

    ``filing_date`` and ``filing_type`` still refresh on conflict —
    both are authoritative from either source and carry no loss-of-
    detail risk.
    """
    accession_no_dashes = entry.accession_number.replace("-", "")
    cik_int = int(entry.cik)
    master_index_url = (
        f"https://www.sec.gov/Archives/edgar/data/{cik_int}/{accession_no_dashes}/{entry.accession_number}-index.htm"
    )
    try:
        filed_at = datetime.fromisoformat(entry.date_filed).replace(tzinfo=UTC)
    except ValueError:
        # Master-index dates are always ISO; ValueError here indicates
        # corrupt data. Log loudly so operators can investigate rather
        # than silently substituting now().
        logger.warning(
            "sec_incremental: malformed date_filed %r for accession %s (cik=%s) — "
            "falling back to now() so upsert proceeds",
            entry.date_filed,
            entry.accession_number,
            entry.cik,
        )
        filed_at = datetime.now(UTC)
    # #1233 §4.2 — 10y rolling cap on filing_events. Master-index
    # reconcile walks every form in the quarterly index, including
    # decades-old filings that no current consumer renders. The
    # canonical helper in ``filings`` ensures all three writers
    # (this one + the two in ``filings.py``) share the same cutoff
    # semantics — a single grep for the constant catches any future
    # writer that needs the gate.
    if not filing_within_retention(filed_at.date()):
        logger.debug(
            "filing_events: skipping sec/%s — filing_date %s pre-%dy cutoff (#1233 §4.2)",
            entry.accession_number,
            filed_at.date().isoformat(),
            FILING_EVENTS_RETENTION_YEARS,
        )
        return
    conn.execute(
        """
        INSERT INTO filing_events (
            instrument_id, filing_date, filing_type,
            provider, provider_filing_id, source_url, primary_document_url,
            raw_payload_json, red_flag_score
        )
        VALUES (
            %(instrument_id)s, %(filing_date)s, %(filing_type)s,
            %(provider)s, %(provider_filing_id)s, %(source_url)s, %(primary_document_url)s,
            %(raw_payload_json)s, %(red_flag_score)s
        )
        ON CONFLICT (provider, provider_filing_id, instrument_id) DO UPDATE SET
            filing_date          = EXCLUDED.filing_date,
            filing_type          = EXCLUDED.filing_type,
            source_url           = COALESCE(filing_events.source_url, EXCLUDED.source_url),
            primary_document_url = COALESCE(filing_events.primary_document_url, EXCLUDED.primary_document_url),
            -- NT late-filing flag only (EXCLUDED is NT-or-NULL here); the 8-K
            -- score is owned by apply_8k_items_to_filing_events. #1748.
            red_flag_score       = COALESCE(EXCLUDED.red_flag_score, filing_events.red_flag_score)
        """,
        {
            "instrument_id": instrument_id,
            "filing_date": filed_at.date(),
            "filing_type": entry.form_type,
            "provider": "sec",
            "provider_filing_id": entry.accession_number,
            "source_url": master_index_url,
            "primary_document_url": master_index_url,
            # items unknown here (set later by the 8-K items path); only the
            # Form NT late-filing flag is computable at insert. #1748.
            "red_flag_score": score_filing_red_flag(entry.form_type, None, {}),
            "raw_payload_json": json.dumps(
                {
                    "source": "master-index",
                    "provider_filing_id": entry.accession_number,
                    "symbol": symbol,
                    "filed_at": filed_at.isoformat(),
                    "filing_type": entry.form_type,
                    "company_name": entry.company_name,
                    "date_filed": entry.date_filed,
                }
            ),
        },
    )


def _apply_submissions_extractions(
    conn: psycopg.Connection[tuple],
    *,
    cik: str,
    instrument_id: int,
    submissions: dict[str, Any],
) -> None:
    """Apply zero-extra-HTTP extractions derived from a fetched
    ``submissions.json`` dict.

    Two extractions land here:

    * #427 — entity profile (description, SIC, exchanges, former
      names, addresses).
    * #431 — 8-K ``items[]`` typing on existing ``filing_events``
      rows.

    Each extraction is wrapped in its own ``conn.transaction()``
    savepoint per #439 so a parse/write failure cannot poison the
    outer per-CIK transaction that still has XBRL facts to write.
    Failures are logged at WARNING + ``exc_info=True`` and do not
    propagate — these extractions are best-effort relative to the
    fact upsert (#675: even when both fail, the executor must still
    advance the watermarks for the CIKs whose facts wrote).
    """
    try:
        profile = parse_entity_profile(
            submissions,
            instrument_id=instrument_id,
            cik=cik,
        )
        with conn.transaction():
            upsert_entity_profile(conn, profile)
    except Exception:
        logger.warning(
            "sec_incremental: entity-profile upsert failed for cik=%s",
            cik,
            exc_info=True,
        )

    try:
        items_map = parse_8k_items_by_accession(submissions)
        if items_map:
            with conn.transaction():
                apply_8k_items_to_filing_events(conn, items_map)
    except Exception:
        logger.warning(
            "sec_incremental: 8-K items apply failed for cik=%s",
            cik,
            exc_info=True,
        )


def _run_cik_upsert(
    conn: psycopg.Connection[tuple],
    *,
    cik: str,
    filings_provider: SecFilingsProvider,
    fundamentals_provider: SecFundamentalsProvider,
    run_id: int,
    failed: list[tuple[str, str]],
    normalised: list[NormalizationSummary],
    known_top_accession: str | None = None,
    known_submissions: dict[str, Any] | None = None,
    new_filings: list[MasterIndexEntry] | None = None,
) -> int | None:
    """Per-CIK seed/refresh body.

    ``known_top_accession`` lets callers pass an accession the planner
    already fetched — avoids a second ``fetch_submissions`` call on the
    refresh path (planner fetches to decide refresh vs submissions-only;
    executor would otherwise re-fetch to read the top accession again).
    Seeds pass ``None`` because the planner has no prior watermark and
    doesn't call ``fetch_submissions`` for them.

    ``known_submissions`` carries the planner-fetched ``submissions.json``
    body. When supplied, the executor runs the entity-profile upsert and
    8-K items[] apply against it — these extractions are required on
    EVERY refresh, not just the seed path. Pre-#675 the extractions
    sat inside the seed-only ``else`` branch and the planner threw the
    submissions body away, leaving items[] universally NULL on 8-K
    rows and entity-profile rows stale forever after seed.

    Returns the number of fact rows upserted on success (``int >= 0``)
    or ``None`` on skip or failure. Failures additionally append
    ``(cik, ExceptionName)`` to ``failed``; skips do not. A committed
    write appends its normalisation summary to ``normalised``: the
    instrument is normalised from the fetched payload in the same
    transaction (#1620), since raw keeps only the retention window.

    All writes for one CIK happen inside one ``with conn.transaction()``
    block so on exception the facts upsert AND both watermark writes
    roll back together — watermarks never drift ahead of data.

    Emits a single ``fundamentals.cik_timing`` log line per invocation
    (success OR failure) carrying wall-clock seconds, facts_upserted,
    and seed-vs-refresh mode. This is the observability signal required
    by issue #418 — per-CIK timing isolates whether the Shape-B DB-path
    fix (ADR 0004) landed in production. ``data_ingestion_runs`` today
    is per provider batch, not per CIK, so log parsing is the smallest
    surface that answers the question without a schema change.
    """
    started = time.perf_counter()
    mode = "refresh" if known_top_accession is not None else "seed"
    facts_upserted = 0
    outcome = "unknown"

    try:
        inst = _instrument_for_cik(conn, cik)
        if inst is None:
            # Plan-time drift: CIK was covered during planning but no
            # longer resolves to a tradable instrument. Record as a
            # failure so the master-index watermark for this CIK's day
            # is WITHHELD — a future run re-checks after universe
            # reconciliation rather than 304-skipping forever.
            logger.warning(
                "sec_incremental: no tradable instrument found for cik=%s (plan drift?)",
                cik,
            )
            failed.append((cik, "InstrumentMissing"))
            outcome = "skip_instrument_missing"
            return None
        instrument_id, symbol = inst
        # Close the implicit read transaction opened by _instrument_for_cik
        # before the HTTP calls below so the session is not idle-in-
        # transaction for multi-second windows × hundreds of CIKs.
        conn.commit()

        # Resolve submissions body + top accession. Three valid input
        # combinations:
        #
        #   1. Refresh via planner: known_top_accession AND
        #      known_submissions both set. Skip fetch entirely.
        #   2. Stale-backfill / new-cycle refresh where the planner
        #      enqueued only top_accession (legacy callers): known_top_accession
        #      set, known_submissions None. Re-fetch so extractions can
        #      run. Cost: one extra HTTP per such CIK — uncommon path
        #      after #675's planner update propagates.
        #   3. Seed: neither set. Planner has no watermark for this
        #      CIK so didn't fetch. Executor fetches.
        submissions: dict[str, Any] | None
        top_accession: str | None
        if known_top_accession is not None and known_submissions is not None:
            top_accession = known_top_accession
            submissions = known_submissions
        else:
            submissions = filings_provider.fetch_submissions(cik)
            if submissions is None:
                # Transient: submissions endpoint unavailable (404 on a
                # CIK the master-index says filed today — private /
                # de-registered issuer, or a provider glitch). Record as
                # failure so the master-index watermark for this day is
                # NOT committed and the next run re-fetches + re-plans.
                logger.warning(
                    "sec_incremental: no submissions.json for cik=%s (private/de-registered?)",
                    cik,
                )
                failed.append((cik, "SubmissionsMissing"))
                outcome = "skip_submissions_missing"
                return None
            top_accession = known_top_accession or _top_accession_from_submissions(submissions)
            if top_accession is None:
                # Transient: submissions.json returned but filings.recent
                # is empty despite a master-index hit. Same invariant —
                # withhold the master-index watermark so next run retries.
                logger.warning(
                    "sec_incremental: submissions.json for cik=%s has empty filings.recent",
                    cik,
                )
                failed.append((cik, "EmptyFilingsRecent"))
                outcome = "skip_empty_filings"
                return None

        # #451 Phase A — single fetch returns both fact rows and
        # catalogue entries. Fall back to ``extract_facts`` when a
        # test stub provider doesn't yet implement the combined
        # helper.
        if hasattr(fundamentals_provider, "extract_facts_and_catalog"):
            facts, catalog_entries = fundamentals_provider.extract_facts_and_catalog(symbol, cik)
        else:
            facts = fundamentals_provider.extract_facts(symbol, cik)  # type: ignore[attr-defined]
            catalog_entries = []
        upserted_in_tx = 0

        normalised_in_tx: NormalizationSummary | None = None
        with conn.transaction():
            if facts:
                upserted, _skipped, normalised_in_tx = store_and_normalise_payload(
                    conn, instrument_id=instrument_id, facts=facts, ingestion_run_id=run_id
                )
                upserted_in_tx = upserted
            if catalog_entries:
                upsert_concept_catalog(conn, entries=catalog_entries)
            # Upsert each master-index entry for this CIK into
            # filing_events so downstream event-driven triggers
            # (#273 thesis, #276 cascade) have a timestamped signal.
            # Idempotent: ON CONFLICT preserves richer URLs stored by
            # the submissions-based ingest path. Atomic with the facts
            # upsert and watermark writes below.
            #
            # Order matters with the ``_apply_submissions_extractions``
            # call below: master-index inserts FIRST so the items
            # UPDATE has rows to match against (#675).
            if new_filings:
                for entry in new_filings:
                    _upsert_filing_from_master_index(
                        conn,
                        instrument_id=instrument_id,
                        entry=entry,
                        symbol=symbol,
                    )

            # #427 + #431 + #675: extract entity profile + 8-K items[]
            # from the submissions dict we have in memory. Zero extra
            # HTTP. Runs on EVERY executor invocation that has
            # submissions in hand — seed AND refresh. Pre-#675 these
            # blocks lived inside a seed-only ``else`` branch and the
            # planner discarded the submissions dict on the refresh
            # path, so 8-K items[] never populated in steady state and
            # entity-profile rows went stale silently. The #439
            # invariant (savepoint-scoped so a parse/write failure
            # cannot poison the outer per-CIK transaction) is
            # preserved by the ``with conn.transaction():`` wrappers
            # inside ``_apply_submissions_extractions`` — when called
            # from inside this outer transaction they nest as
            # SAVEPOINTs.
            _apply_submissions_extractions(
                conn,
                cik=cik,
                instrument_id=instrument_id,
                submissions=submissions,
            )
            set_watermark(
                conn,
                source="sec.submissions",
                key=cik,
                watermark=top_accession,
            )
            set_watermark(
                conn,
                source="sec.companyfacts",
                key=cik,
                watermark=top_accession,
            )
        conn.commit()
        # Only credit facts_upserted *after* the watermark writes and
        # the commit have succeeded — if any step inside the
        # transaction block raises, Postgres rolls back the fact
        # upserts with it and the timing log must report 0 (not the
        # count that was never actually committed).
        facts_upserted = upserted_in_tx
        if normalised_in_tx is not None:
            normalised.append(normalised_in_tx)
        outcome = "success"
        return facts_upserted
    except NormaliseFailed as exc:
        # #1620: the transaction rolled back the window write and both watermarks, so the next run
        # fetches this CIK again. The normaliser already logged the traceback.
        try:
            conn.rollback()
        except psycopg.Error:
            logger.debug("rollback suppressed after normalisation failure", exc_info=True)
        failed.append((cik, type(exc).__name__))
        logger.warning("sec_incremental: normalisation failed for cik=%s; write rolled back for retry", cik)
        outcome = f"error_{type(exc).__name__}"
        return None
    except Exception as exc:
        # ``with conn.transaction()`` already rolled back on exception;
        # the explicit rollback here covers the pre-transaction path
        # (fetch_submissions raising, extract_facts raising) where no
        # transaction block had been entered yet.
        try:
            conn.rollback()
        except psycopg.Error:
            logger.debug("rollback suppressed after executor exception", exc_info=True)
        failed.append((cik, type(exc).__name__))
        logger.exception("sec_incremental per-CIK upsert failed for cik=%s", cik)
        outcome = f"error_{type(exc).__name__}"
        return None
    finally:
        # Structured per-CIK timing log — required by #418 so
        # production ratios can be validated against the ADR 0004 bench
        # (Shape B was ~18x faster on the DB-path bench). Emits on
        # every exit path (success, skip, exception). Log keys are
        # machine-parseable so grep-based alerting still works even if
        # the persist path below fails.
        finished_ts = time.perf_counter()
        elapsed = finished_ts - started
        logger.info(
            "fundamentals.cik_timing cik=%s mode=%s outcome=%s facts_upserted=%d seconds=%.3f",
            cik,
            mode,
            outcome,
            facts_upserted,
            elapsed,
        )
        # Persist the timing row (#418 acceptance: p50/p95 per-CIK
        # timing surfaced in the admin UI without tailing logs). Writes
        # on the caller's connection inside its own transaction block;
        # by this point both the exception path and the success path
        # have called commit/rollback, so the connection is in a clean
        # state. Skip-path exits (no run body) pass ``run_id=None``
        # into a NULL FK; the DDL allows NULL + ON DELETE SET NULL for
        # safe ``data_ingestion_runs`` pruning.
        try:
            # Close any outstanding implicit read transaction (e.g.
            # the one opened by ``_instrument_for_cik`` on the
            # skip-path early returns) so ``conn.transaction()`` in
            # ``persist_cik_timing`` opens a real BEGIN/COMMIT pair
            # rather than nesting a savepoint that the caller's
            # later ``conn.rollback()`` would drop. Safe — by this
            # point the per-CIK success/error branches have already
            # committed or rolled back their own work, and a
            # rollback on a clean session is a no-op.
            try:
                conn.rollback()
            except psycopg.Error:
                logger.debug("pre-timing rollback suppressed", exc_info=True)
            persist_cik_timing(
                conn,
                cik=cik,
                ingestion_run_id=run_id,
                mode=mode,
                outcome=outcome,
                facts_upserted=facts_upserted,
                seconds=elapsed,
                started_at=_utc_from_perf(started),
                finished_at=_utc_from_perf(finished_ts),
            )
        except Exception:
            logger.warning("fundamentals.cik_timing persist failed", exc_info=True)


def _utc_from_perf(perf: float) -> datetime:
    """Convert ``time.perf_counter`` timestamp to a wall-clock UTC
    datetime by anchoring on ``datetime.now(tz=UTC)`` minus the
    perf-counter delta. Used only for the cik_upsert_timing audit row
    — elapsed seconds remain the source of truth for duration.
    """
    return datetime.now(tz=UTC) - timedelta(seconds=time.perf_counter() - perf)


def persist_cik_timing(
    conn: psycopg.Connection[tuple],
    *,
    cik: str,
    ingestion_run_id: int | None,
    mode: str,
    outcome: str,
    facts_upserted: int,
    seconds: float,
    started_at: datetime,
    finished_at: datetime,
) -> None:
    """Insert one ``cik_upsert_timing`` row on the caller-supplied
    connection. Uses its own transaction block so the write commits
    independently of whatever the surrounding logic does next.
    """
    with conn.transaction():
        conn.execute(
            """
            INSERT INTO cik_upsert_timing (
                ingestion_run_id, cik, mode, outcome,
                facts_upserted, seconds, started_at, finished_at
            ) VALUES (
                %(run_id)s, %(cik)s, %(mode)s, %(outcome)s,
                %(facts)s, %(seconds)s, %(started)s, %(finished)s
            )
            """,
            {
                "run_id": ingestion_run_id,
                "cik": cik,
                "mode": mode,
                "outcome": outcome,
                "facts": facts_upserted,
                "seconds": round(seconds, 3),
                "started": started_at,
                "finished": finished_at,
            },
        )


def execute_refresh(
    conn: psycopg.Connection[tuple],
    *,
    filings_provider: SecFilingsProvider,
    fundamentals_provider: SecFundamentalsProvider,
    plan: RefreshPlan,
) -> RefreshOutcome:
    """Execute a RefreshPlan against the database.

    Per-CIK isolation: each CIK's facts upsert + both watermark
    advances run inside a single ``with conn.transaction()`` block and
    commit atomically or roll back together. A per-CIK failure
    records the exception class name in ``RefreshOutcome.failed`` and
    continues — one bad CIK never aborts the layer. After each CIK's
    block we call ``conn.commit()`` so progress survives a later
    crash.

    The ``submissions_only_advances`` path skips both the submissions
    fetch AND the companyfacts fetch — the planner already decided
    that path is correct for 8-K-style hits where XBRL facts would
    not change.
    """
    total = len(plan.seeds) + len(plan.refreshes) + len(plan.submissions_only_advances)
    if total == 0:
        return RefreshOutcome()

    run_id = start_ingestion_run(
        conn,
        source="sec_edgar",
        endpoint="/api/xbrl/companyfacts",
        instrument_count=total,
    )
    conn.commit()

    seeded = 0
    refreshed = 0
    submissions_advanced = 0
    facts_upserted_total = 0
    failed: list[tuple[str, str]] = []
    normalised: list[NormalizationSummary] = []
    done = 0
    catastrophic_error: str | None = None

    try:
        # Seeds + refreshes share one per-CIK body. _run_cik_upsert
        # returns the fact-row count (int >= 0) on success, or None
        # on skip / failure. Failures additionally append to `failed`.
        #
        # Seeds pass ``new_filings`` too (#2126): a newly tradable CIK's
        # master-index hits this window must reach ``filing_events`` here,
        # because ``daily_research_refresh``'s SEC scan (the only other
        # writer) is skipped when ``enable_filings_fetch_dedupe`` is on.
        # Older history is still populated by the bootstrap / first-install
        # filings drain; this only adds the window's own entries.
        # Safe: _run_cik_upsert uses ``new_filings`` only to call
        # _upsert_filing_from_master_index (idempotent filing_events upsert);
        # it fires no event trigger or hook, so no "filing landed" signal.
        for cik in plan.seeds:
            done += 1
            upserted = _run_cik_upsert(
                conn,
                cik=cik,
                filings_provider=filings_provider,
                fundamentals_provider=fundamentals_provider,
                run_id=run_id,
                failed=failed,
                normalised=normalised,
                new_filings=plan.new_filings_by_cik.get(cik),
            )
            if upserted is not None:
                seeded += 1
                facts_upserted_total += upserted
            report_progress(done, total)

        for cik, top_accession in plan.refreshes:
            done += 1
            upserted = _run_cik_upsert(
                conn,
                cik=cik,
                filings_provider=filings_provider,
                fundamentals_provider=fundamentals_provider,
                run_id=run_id,
                failed=failed,
                normalised=normalised,
                known_top_accession=top_accession,
                known_submissions=plan.submissions_by_cik.get(cik),
                new_filings=plan.new_filings_by_cik.get(cik),
            )
            if upserted is not None:
                refreshed += 1
                facts_upserted_total += upserted
            report_progress(done, total)

        for cik, accession in plan.submissions_only_advances:
            done += 1
            try:
                inst = _instrument_for_cik(conn, cik)
                conn.commit()  # close implicit read tx from the SELECT
                if inst is None:
                    # Plan-drift: CIK fell out of the tradable-with-SEC
                    # cohort between planning and execution. Record as
                    # failed so the master-index watermark for this
                    # day is withheld.
                    logger.warning(
                        "sec_incremental: submissions-only path — no tradable instrument for cik=%s (plan drift?)",
                        cik,
                    )
                    failed.append((cik, "InstrumentMissing"))
                    report_progress(done, total)
                    continue
                instrument_id, symbol = inst
                new_filings = plan.new_filings_by_cik.get(cik)
                submissions_body = plan.submissions_by_cik.get(cik)
                # Codex residual finding (#675): if a hand-built /
                # legacy plan supplies ``submissions_only_advances``
                # without a matching ``submissions_by_cik`` entry, fall
                # back to a fresh fetch so extractions still run. Real
                # planner output always pairs them, but a
                # silently-skipped extraction is exactly the bug class
                # this PR exists to close. Mirrors the seed-path
                # fallback inside ``_run_cik_upsert``.
                if submissions_body is None:
                    fetched = filings_provider.fetch_submissions(cik)
                    if fetched is not None:
                        submissions_body = fetched
                with conn.transaction():
                    # Upsert filing_events for each master-index entry
                    # on this CIK so the 8-K (or similar) is visible to
                    # downstream event-driven triggers, even though we
                    # don't fetch companyfacts. Order matters: insert
                    # the master-index rows BEFORE applying items so
                    # the items UPDATE has rows to match against.
                    if new_filings:
                        for entry in new_filings:
                            _upsert_filing_from_master_index(
                                conn,
                                instrument_id=instrument_id,
                                entry=entry,
                                symbol=symbol,
                            )
                    # #675: apply 8-K items[] + entity profile inside
                    # the same per-CIK transaction, BEFORE the
                    # watermark commit. Codex flagged a silent-skip
                    # risk if extractions ran post-commit: a crash or
                    # DB error in the post-commit window would leave
                    # the accession marked done so the next planner
                    # run skips this CIK and items[] never applies.
                    # Inside the transaction, the helper's internal
                    # savepoints still soak up parse/write failures
                    # without rolling back the master-index inserts
                    # (#439 invariant); the watermark advance and the
                    # extraction attempt commit atomically.
                    if submissions_body is not None:
                        _apply_submissions_extractions(
                            conn,
                            cik=cik,
                            instrument_id=instrument_id,
                            submissions=submissions_body,
                        )
                    set_watermark(
                        conn,
                        source="sec.submissions",
                        key=cik,
                        watermark=accession,
                    )
                conn.commit()
                submissions_advanced += 1
            except Exception as exc:
                try:
                    conn.rollback()
                except psycopg.Error:
                    logger.debug("rollback suppressed after executor exception", exc_info=True)
                failed.append((cik, type(exc).__name__))
                logger.exception(
                    "sec_incremental submissions-only advance failed for cik=%s",
                    cik,
                )
            report_progress(done, total)

        report_progress(done, total, force=True)

        # Commit pending master-index watermarks ONLY for days where
        # every covered CIK that appeared in that day's hits was
        # processed without failure. A failed CIK leaves its day's
        # watermark un-advanced so the next run re-fetches that day's
        # master-index on 200, re-parses, and re-plans the failed CIK
        # instead of 304-skipping it forever.
        # Union executor-phase failures with planner-phase skips so
        # both sources withhold the master-index watermark for their day.
        failed_ciks = {cik for cik, _ in failed} | set(plan.failed_plan_ciks)
        for iso_date, last_modified, body_hash in plan.pending_master_index_writes:
            day_ciks = set(plan.ciks_by_day.get(iso_date, []))
            if day_ciks & failed_ciks:
                logger.info(
                    "sec_incremental: withholding master-index watermark for %s due to failed CIKs in its hit set (%s)",
                    iso_date,
                    sorted(day_ciks & failed_ciks),
                )
                continue
            try:
                with conn.transaction():
                    set_watermark(
                        conn,
                        source="sec.master-index",
                        key=iso_date,
                        watermark=last_modified,
                        response_hash=body_hash,
                    )
                conn.commit()
            except Exception:
                try:
                    conn.rollback()
                except psycopg.Error:
                    logger.debug(
                        "rollback suppressed after master-index watermark commit failure",
                        exc_info=True,
                    )
                logger.exception(
                    "sec_incremental: master-index watermark commit failed for %s",
                    iso_date,
                )
    except Exception as exc:
        # Non-per-CIK failure escaped (per-CIK exceptions are caught
        # inside _run_cik_upsert and the submissions-only try block).
        # Typical triggers: DB connection drop, unhandled programming
        # error. Record it so the audit trail still has a terminal
        # status instead of orphaning the run row in 'running'.
        catastrophic_error = f"{type(exc).__name__}: {exc}"
        logger.exception("sec_incremental: catastrophic failure in execute_refresh")
        raise
    finally:
        # Always record a terminal status — required by the audit
        # non-negotiable (settled-decisions.md Auditability).
        progressed = seeded + refreshed + submissions_advanced
        if catastrophic_error is not None:
            status = "failed"
            error_msg: str | None = catastrophic_error
        elif failed and progressed == 0:
            status = "failed"
            error_msg = f"{len(failed)} CIKs failed"
        elif failed:
            status = "partial"
            error_msg = f"{len(failed)} CIKs failed"
        else:
            status = "success"
            error_msg = None
        try:
            # Clear any aborted transaction state left over from a
            # catastrophic psycopg error before the audit write — an
            # InFailedSqlTransaction on the next execute would orphan
            # the run row. Rollback on a clean connection is a no-op.
            try:
                conn.rollback()
            except psycopg.Error:
                logger.debug("pre-finish rollback suppressed", exc_info=True)
            finish_ingestion_run(
                conn,
                run_id=run_id,
                status=status,
                rows_upserted=facts_upserted_total,
                error=error_msg,
            )
            conn.commit()
        except Exception:
            # Roll back the aborted tx so the next caller gets a clean
            # session, and log regardless of outcome.
            try:
                conn.rollback()
            except psycopg.Error:
                logger.debug(
                    "rollback after finish_ingestion_run failure suppressed",
                    exc_info=True,
                )
            logger.exception("sec_incremental: finish_ingestion_run failed")
            # On a clean run path (no catastrophic exception already
            # being re-raised) we MUST surface the audit failure so the
            # scheduler's _tracked_job marks the job failed. Swallowing
            # here would report job success despite an orphaned run row.
            # On the catastrophic path the original exception is already
            # re-raised by the `except` above; don't mask it.
            if catastrophic_error is None:
                raise

    return RefreshOutcome(
        seeded=seeded,
        refreshed=refreshed,
        submissions_advanced=submissions_advanced,
        failed=failed,
        periods_raw_upserted=sum(n.periods_raw_upserted for n in normalised),
        periods_canonical_upserted=sum(n.periods_canonical_upserted for n in normalised),
    )
