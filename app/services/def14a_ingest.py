"""SEC DEF 14A ingester (#769 PR 2 of N).

Walks ``filing_events`` for DEF 14A accessions, fetches each
filing's primary document, parses the beneficial-ownership table
via :mod:`app.providers.implementations.sec_def14a`, and persists
each holder row to ``def14a_beneficial_holdings``. Idempotent
re-ingest is guaranteed by the
``(accession_number, holder_name)`` UNIQUE INDEX from migration
097; ``ON CONFLICT DO UPDATE`` lets a re-parse with improved role
inference promote the existing row.

The drift-detector job (PR 3) is separate — this module only owns
the parse-and-persist path. The drift detector reads
``def14a_beneficial_holdings`` and ``insider_transactions`` and
writes flags to the ops monitor.

Tombstone semantics mirror the institutional / blockholder
ingesters: every accession we *attempt* — success, partial (no
recognisable table), failed (404 / parse error) — writes a row to
``def14a_ingest_log``. The next run skips already-attempted
accessions; the operator clears log rows to force retry.

Discovery selector reads from ``filing_events`` rather than walking
SEC archive indexes directly because the SEC ingest pipeline (#262)
already populates DEF 14A rows with ``primary_document_url`` and
``instrument_id`` — re-walking the archive would duplicate work and
risk drift between the two indexers.
"""

from __future__ import annotations

import logging
import xml.etree.ElementTree as ET  # noqa: S405 — only used to catch ET.ParseError; no untrusted input parsed here.
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any, Literal, Protocol
from uuid import uuid4

import psycopg
import psycopg.rows

from app.providers.implementations.sec_def14a import (
    Def14ABeneficialHolder,
    Def14ABeneficialOwnershipTable,
    Def14AExecCompRow,
    extract_plan_name_and_trustee,
    parse_beneficial_ownership_table,
    parse_summary_compensation_table,
)
from app.services import raw_filings
from app.services.bootstrap_state import (
    resolve_progress_context,
    set_stage_processed,
    set_stage_target,
)
from app.services.filings import bootstrap_filings_recency_floor
from app.services.fundamentals import finish_ingestion_run, start_ingestion_run
from app.services.ownership_observations import (
    record_def14a_observation,
    record_esop_observation,
    refresh_def14a_current,
    refresh_esop_current,
)
from app.services.sec_identity import siblings_for_issuer_cik

# v2 (#1945): body pass now also extracts the Item 402(c) Summary
# Compensation Table into def14a_exec_compensation, alongside the Item 403
# beneficial-ownership holdings. Bumping this string is the backfill vehicle:
# per settled-decisions.md:96 it flows through known_to supersession so the
# manifest re-evaluates the def14a_body cohort against the new version and the
# SCT-bearing bodies rewash + backfill comp automatically (no separate
# backfill script). ``rewash_filings`` imports THIS literal for its ParserSpec
# current_version so the two can't drift.
# v3 (#2086): Item 402 exec comp now runs on the ownership-tombstone path
# too — the tombstoned-with-stored-raw cohort must rewash to pick up SCTs
# the 402↔403 coupling previously skipped (GME class).
# v4 (#2094): SCT wrapped first-column cells no longer clobber executive_name.
# v5 (#2097): SCT name/title split is role-boundary-first — flatten intra-cell
# newlines (render wraps, not delimiters), split at the position-title onset,
# else whole cell = name; fixes bare-first-name truncation ("Sundar"→"Sundar
# Pichai") and the mid-title leak ("…Chief Executive Officer" absorbed).
# v6 (#2100 + #2099): `group`/`managing` join the title-modifier prefix
# ("Group President" / "Managing Director" split before the modifier), and
# single-token executive names are repaired from same-document evidence only
# (intra-SCT sibling superset, camel-verbatim spaced form, FY-gated Item
# 402(v) PvP iXBRL PeoName facts) with unanimity + (name, fy)-collision
# guards. Specs: docs/proposals/etl/2026-07-22-def14a-pvp-neo-name-oracle.md
# + …-def14a-sct-residual-name-classes.md.
# v7 (#2140): Item 403 column resolution + role classification. Percent is
# resolved first, then shares (percent column excluded from the tiering), then
# name — each excluding the already-claimed indices — and name discriminates on
# Item 403's name-side captions only, never bare "beneficial" (which appears in
# BOTH the name and amount captions, so a blank name caption made the SHARES
# header win name_idx and the share count was persisted as holder_name on
# 3,209 rows). Spanning-header promotion widened for the Name|Shares|Percent
# label row. Structural guard: a holder name must carry name evidence. The
# Item 403(b) "as a group" aggregate now overrides section context (it is
# NON-ADDITIVE with its constituents). Holder names flatten interior render
# wraps (holder_name_key is lower(trim(...)), so an interior newline split one
# person into two identities across 704 rows). Spec:
# docs/specs/etl/def14a-beneficial-ownership-column-and-role-resolution.md.
# v8 (#2140, post-A/B): the shares recovery no longer reads a bare percent as a
# share count (whole-number check + skip the cell percent actually came from),
# the Item 403 sibling gate is an absolute score rather than proximity to the
# best, address-only holder cells are dropped, and Item 402(d)/(f) award tables
# are disqualified from selection. Bumped separately from v7 so the corpus
# re-drives against the parser that actually shipped.
# v9 (#2158): a promoted column-label row is now folded into ``score_headers``
# in BOTH arms, so Item 403's prescribed captions score the table even when the
# issuer puts a share-class row above them (181 accessions returned zero rows);
# Item 402(g)'s "Option Exercises and Stock Vested" captions join the award
# disqualifier; a Rule 13d-3(d)(1)(i) "within 60 days" caption counts as a label
# rather than data; and a table with no data rows can no longer win selection.
# Full-population A/B: +11,652 distinct holders, Item 402(c) SCT +997 rows with
# zero losses.
# v10 (#2157): no parser change — the Item 403 REWASH arm now fans out over
# share-class siblings, so the corpus must re-drive to repair the 41
# (accession, instrument) pairs / 457 live observation rows a per-instrument
# rewash orphaned. A version bump is the only mechanism that re-drives
# rewash_filings, so the constant moves even though parse output is identical.
# v11 (#2164): Item 403 rows recovered from three defects on tables that were
# already being selected correctly. (a) Zero-width spacers (U+200B et al) are
# now stripped in ``_strip_inline_html`` — the Item 402(c) path has scrubbed
# them since #1945, the Item 403 path never learned, and a '<ZWSP> 17,464' value
# cell failed both value parsers so the whole table dropped. (b) 17 CFR
# 229.403(a)'s single "Name and address of beneficial owner" column rendered as
# two STACKED ROWS now merges — neither row survived alone. (c) A 5%-holder
# section heading whose noun precedes the threshold ('Other Shareowners that
# Beneficially Own More than 5%') now sets the 'principal' role instead of
# letting the management block's role leak onto the holders below it.
# v12 (#2163): 17 CFR 229.403 column 3 ("Amount and nature of beneficial
# ownership") is a COUNT, column 4 ("Percent of class") is a PERCENT. A header
# row carrying empty SPACER cells its data rows do not carry is wider than the
# data, so shares_idx lands on the percent column; the value still parses, the
# ragged-row recovery never fires, and the real count one cell to the left is
# discarded (0001308179-24-000672 stored BlackRock at 17.4 shares and threw away
# 6,236,345). A percent-signatured value at shares_idx is now held back so the
# recovery runs, and is read as the percent when the signature is decisive.
# Also: embedded Schedule 13D/G cover pages (17 CFR 240.13d-101/-102) are no
# longer parsed as Item 403 tables — their numbered rows stored the cover-page
# item labels as holder names and the ROW NUMBERS as share counts.
# v13 (#2160): Item 403 table SELECTION no longer turns on header score. A score
# is a sum of keyword weights and cannot separate a genuine Item 403 table from a
# comp / prose / capitalisation table that hits the same keywords. A table may now
# win its window, and join the sibling set, only if it passes BOTH limbs of the
# 17 CFR 229.403 eligibility test: >=50% of its extracted rows name a beneficial
# owner (Rule 13d-3), AND its headers carry Item 403's prescribed value columns —
# a CLASS-denominated percent (column 4) or the amount-and-nature
# voting/dispositive subdivision (column 3), never a comp-denominated percent.
# Both limbs gate WINNER selection, not only sibling membership: Item 402 comp
# tables' rows are people, so row identity alone scores them 1.00.
# `_SIBLING_SCORE_FLOOR` is deleted; header score is retained for window RANKING
# only.
# v14 (#2376): Item 403 column 4 is recovered from the HTML TABLE MODEL when the
# flat cell grid loses it. `_CELL_RE` reads a self-closing `<td/>` as an opening
# tag, so a spacer contributes no cell and the `colspan` of the cell after it is
# read off the wrong tag; header and data rows then sit in different index spaces
# and the resolved percent index lands on a blank. Every prior rescue works
# inside that grid and cannot accept a bare `14.33` — without knowing which
# caption covers the cell it is indistinguishable from a 14-share holding.
# `_layout_percent_by_row` rebuilds the table under the HTML Living Standard's
# model (§4.9.12, the only source rule available — DEF 14A has no structured-data
# mandate) and supplies exactly that missing fact. Strictly additive: it runs
# after the row-drop guard, only when the percent is still None, and never during
# the eligibility probe, so it cannot admit a row, move a share count, or change
# which table wins. Fails closed on more than one distinct percent caption, on
# two non-contiguous percent runs (dual-class), on an ambiguous name prefix, and
# on a percent equal to the row's own share count.
# v15 (#2350): the Item 402(c) SCT reads the HTML table model too. Its
# ``expand_spans=False`` pin is gone: a carried (rowspan) cell is never a new
# NEO name/title or the row's year, the Item 403 value-continuation row drop no
# longer removes an NEO's title row, and Total binds to the RIGHTMOST total
# caption (17 CFR 229.402(c)(2)(x)). Full-population A/B: 21 of 43,286 accessions
# change, no salary or total moves to a different value (#2350 PR).
# v16 (#2350 follow-up): an NEO owning one fiscal year twice in one SCT (17 CFR
# 229.402(c)(2)(ii) allows one row per NEO per year) proves a broken name carry;
# that NEO's rows are dropped, not upserted last-wins.
_PARSER_VERSION_DEF14A = "def14a-v16"
# Public contract for reparse runners and other consumers outside this module.
PARSER_VERSION_DEF14A = _PARSER_VERSION_DEF14A

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Provider contract
# ---------------------------------------------------------------------------


class SecDocFetcher(Protocol):
    """Subset of the SEC EDGAR provider this ingester relies on.

    Matches the contract used by :mod:`app.services.business_summary`
    and :mod:`app.services.blockholders` so the production binding
    (:class:`app.providers.implementations.sec_edgar.SecEdgarProvider`)
    drops in without an adapter.
    """

    def fetch_document_text(self, absolute_url: str) -> str | None: ...


# ---------------------------------------------------------------------------
# Public dataclasses
# ---------------------------------------------------------------------------


# DEF 14A and DEFA14A both list beneficial ownership; DEFM14A
# (merger proxies) typically don't but a few large-cap mergers
# include the table for the surviving entity. ``DEFR14A`` (revised
# definitive proxy, #939) is the amendment-style proxy that the
# manifest now classifies as ``sec_def14a`` — keep this set in lock-
# step with ``_FORM_TO_SOURCE`` in ``app.services.sec_manifest`` so
# the ingester sees every accession the manifest enqueues. The parser
# tombstones any accession whose body has no recognisable table.
_DEF14A_FORM_TYPES: frozenset[str] = frozenset(("DEF 14A", "DEFA14A", "DEFM14A", "DEFR14A"))


# ---------------------------------------------------------------------------
# Latest-N-primary-proxies-per-filer ingest cap (#1233 §4.7 PR5)
# ---------------------------------------------------------------------------


# Cap: keep latest 2 PRIMARY ``DEF 14A`` accessions per issuer CIK.
# Supplemental variants (DEFA14A, DEFR14A, DEFM14A) are NOT capped —
# they are amendments / merger proxies that would otherwise evict a
# prior-year primary from the cap window. See spec §4.7.
DEF14A_LATEST_PER_FILER_CAP: int = 2

# Form type the cap partitions on. Imported by the manifest-worker
# parser + lint guard so a future widening (e.g. include DEFA14A in
# the cap) only edits one place.
DEF14A_PRIMARY_FORM_TYPE: str = "DEF 14A"


@dataclass(frozen=True)
class AccessionRef:
    """One DEF 14A accession to ingest. Sourced from
    ``filing_events`` (provider='sec', filing_type IN _DEF14A_FORM_TYPES).
    """

    accession_number: str
    instrument_id: int
    filing_date: date
    primary_document_url: str | None


@dataclass(frozen=True)
class IngestSummary:
    """Per-batch rollup of one ingest pass.

    ``rows_inserted`` counts holder-row INSERTs; ``rows_updated``
    counts ON-CONFLICT promotions of existing rows (re-parse with
    improved role inference). Both contribute to the ops monitor's
    "rows touched" gauge but only inserts move the operator-facing
    coverage chip.

    ``accessions_partial`` is tracked separately from
    ``accessions_succeeded`` so a run consisting entirely of
    notice-only / no-table tombstones downgrades the
    ``data_ingestion_runs.status`` to ``partial`` rather than
    silently reporting ``success``. Codex pre-push review caught
    this on PR review.
    """

    accessions_seen: int
    accessions_succeeded: int
    accessions_partial: int
    accessions_failed: int
    rows_inserted: int
    rows_updated: int
    first_error: str | None = None
    # #1234 — exit reason for deadline-bound bootstrap loops
    # (``bootstrap_def14a``). ``None`` for single-chunk callers that
    # don't loop. ``drained`` = candidate query returned zero rows.
    # ``deadline`` = wall-clock cap fired before drain (silent
    # undercoverage signal; operator should re-trigger to finish).
    exit_reason: Literal["drained", "deadline"] | None = None

    @property
    def accessions_ingested(self) -> int:
        """Backwards-compatible counter — the legacy "ingested"
        bucket sums everything that reached the persistence layer
        (``success`` + ``partial``). Most call sites should prefer
        the explicit ``accessions_succeeded`` /
        ``accessions_partial`` fields; ``accessions_ingested`` is
        retained for the API surface that tests assert against."""
        return self.accessions_succeeded + self.accessions_partial


@dataclass(frozen=True)
class _AccessionOutcome:
    status: str  # 'success' | 'partial' | 'failed'
    rows_inserted: int
    rows_updated: int
    error: str | None
    # Resolved issuer CIK (or _CIK_MISSING_SENTINEL when no
    # ``instrument_sec_profile`` row exists). Threaded out of the
    # per-accession driver so the outer loop's tombstone log write
    # does not re-issue the same lookup. Bot review of the first
    # PR draft caught the double DB round-trip on every success.
    issuer_cik: str


# ---------------------------------------------------------------------------
# DB helpers
# ---------------------------------------------------------------------------


def discover_pending_def14a(
    conn: psycopg.Connection[tuple],
    *,
    instrument_id: int | None = None,
    limit: int = 100,
    min_filing_date: date | None = None,
) -> list[AccessionRef]:
    """Return DEF 14A accessions in ``filing_events`` that have not
    yet been attempted (no row in ``def14a_ingest_log``).

    ``min_filing_date`` (#1347) is an OPTIONAL recency floor: when set,
    only accessions with ``filing_date >= min_filing_date`` are
    considered. ``None`` (default) = full historical backlog. The
    bootstrap chunker passes the 13-month floor under an orchestrated
    first-install run; steady-state / weekly safety-net / per-instrument
    triage pass ``None`` (unbounded). Applied inside the rank CTE so it
    bounds the ``DEF14A_LATEST_PER_FILER_CAP`` universe before ranking.

    Filters on ``filing_type IN _DEF14A_FORM_TYPES`` and
    ``primary_document_url IS NOT NULL`` — accessions without a
    fetchable URL are skipped (the SEC ingest pipeline backfills
    those separately and we don't want to tombstone a row that may
    still get a URL on the next sync).

    Ordered ``filing_date DESC`` so the most recent proxies parse
    first — operators care most about current-year ownership
    snapshots.

    ``instrument_id`` filter scopes the discovery to a single
    issuer (used by ad-hoc re-ingest scripts and the per-instrument
    backfill in PR 3); ``None`` returns the full pending set.
    """
    # #1233 PR5 — latest-N-primary cap applied via inline rank CTE.
    # Per-instrument branch pre-scopes to target CIK in Python (one
    # round-trip) so the rank universe is bounded to the filer's
    # corpus. Universe-wide branch ranks every DEF 14A accession in
    # one CTE and returns directly from the de-duped row set (NO
    # outer JOIN back to filing_events — that would fan one accession
    # to N sibling rows and burn the LIMIT slot).
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        if instrument_id is not None:
            target_cik = _resolve_target_cik_for_cap(conn, instrument_id=instrument_id)
            if target_cik is None:
                # CIK-truly-missing — legacy uncapped path for the
                # calling instrument's own DEF 14A accessions. The
                # parser-side helper (``def14a_within_cap``) returns
                # ``True`` for these (CIK-missing carve-out at §3) so
                # the existing CIK-MISSING tombstone path runs.
                cur.execute(
                    """
                    -- DEF14A-CAP-EXEMPT: CIK-MISSING legacy uncapped
                    -- (#1233 PR5 §2.6 — calling instrument has no profile
                    -- and no sibling profile either; parser-side helper
                    -- short-circuits CIK-missing).
                    SELECT fe.provider_filing_id, fe.instrument_id,
                           fe.filing_date, m.primary_document_url
                    FROM filing_events fe
                    JOIN sec_filing_manifest m ON m.accession_number = fe.provider_filing_id
                    LEFT JOIN def14a_ingest_log log
                        ON log.accession_number = fe.provider_filing_id
                    WHERE fe.provider = 'sec'
                      AND fe.filing_type = ANY(%(forms)s)
                      AND m.primary_document_url IS NOT NULL
                      AND log.accession_number IS NULL
                      AND fe.instrument_id = %(iid)s
                      AND (%(min_filing_date)s::date IS NULL
                           OR fe.filing_date >= %(min_filing_date)s)
                    ORDER BY fe.filing_date DESC, fe.filing_event_id DESC
                    LIMIT %(limit)s
                    """,
                    {
                        "forms": list(_DEF14A_FORM_TYPES),
                        "iid": instrument_id,
                        "limit": limit,
                        "min_filing_date": min_filing_date,
                    },
                )
            else:
                cur.execute(
                    """
                    WITH per_accession AS (
                        SELECT DISTINCT ON (fe.provider_filing_id)
                            fe.provider_filing_id, fe.filing_date,
                            fe.filing_type, m.primary_document_url,
                            fe.filing_event_id
                        FROM filing_events fe
                        LEFT JOIN sec_filing_manifest m ON m.accession_number = fe.provider_filing_id
                        JOIN instrument_sec_profile isp
                            ON isp.instrument_id = fe.instrument_id
                        WHERE fe.provider = 'sec'
                          AND fe.filing_type = ANY(%(forms)s)
                          AND isp.cik = %(target_cik)s
                          AND m.primary_document_url IS NOT NULL
                          AND (%(min_filing_date)s::date IS NULL
                               OR fe.filing_date >= %(min_filing_date)s)
                        ORDER BY fe.provider_filing_id, fe.instrument_id
                    ),
                    ranked AS (
                        SELECT *,
                            ROW_NUMBER() OVER (
                                PARTITION BY filing_type
                                ORDER BY filing_date DESC, provider_filing_id DESC
                            ) AS rank_within_form
                        FROM per_accession
                    )
                    SELECT fe.provider_filing_id, fe.instrument_id,
                           fe.filing_date, m.primary_document_url
                    FROM ranked r
                    JOIN filing_events fe
                        ON fe.provider_filing_id = r.provider_filing_id
                       AND fe.provider = 'sec'
                    JOIN sec_filing_manifest m
                        ON m.accession_number = fe.provider_filing_id
                       AND m.primary_document_url IS NOT NULL
                    LEFT JOIN def14a_ingest_log log
                        ON log.accession_number = r.provider_filing_id
                    WHERE log.accession_number IS NULL
                      AND fe.instrument_id = %(iid)s
                      AND (r.filing_type <> 'DEF 14A'
                           OR r.rank_within_form <= %(cap)s)
                    ORDER BY fe.filing_date DESC, fe.filing_event_id DESC
                    LIMIT %(limit)s
                    """,
                    {
                        "forms": list(_DEF14A_FORM_TYPES),
                        "iid": instrument_id,
                        "target_cik": target_cik,
                        "cap": DEF14A_LATEST_PER_FILER_CAP,
                        "limit": limit,
                        "min_filing_date": min_filing_date,
                    },
                )
        else:
            cur.execute(
                """
                WITH per_accession AS (
                    -- ORDER BY ``(isp.cik IS NULL)`` prefers
                    -- profile-bearing siblings on DISTINCT ON
                    -- (#1233 PR5 §2.2); ``fe.instrument_id`` is the
                    -- deterministic tie-break across same-CIK
                    -- siblings.
                    SELECT DISTINCT ON (fe.provider_filing_id)
                        fe.provider_filing_id, fe.instrument_id, fe.filing_date,
                        fe.filing_type, m.primary_document_url,
                        fe.filing_event_id, isp.cik
                    FROM filing_events fe
                    LEFT JOIN sec_filing_manifest m ON m.accession_number = fe.provider_filing_id
                    LEFT JOIN instrument_sec_profile isp
                        ON isp.instrument_id = fe.instrument_id
                    WHERE fe.provider = 'sec'
                      AND fe.filing_type = ANY(%(forms)s)
                      AND m.primary_document_url IS NOT NULL
                      AND (%(min_filing_date)s::date IS NULL
                           OR fe.filing_date >= %(min_filing_date)s)
                    ORDER BY fe.provider_filing_id, (isp.cik IS NULL),
                             fe.instrument_id
                ),
                ranked AS (
                    SELECT *,
                        ROW_NUMBER() OVER (
                            PARTITION BY cik, filing_type
                            ORDER BY filing_date DESC, provider_filing_id DESC
                        ) AS rank_within_form
                    FROM per_accession
                )
                SELECT r.provider_filing_id, r.instrument_id,
                       r.filing_date, r.primary_document_url
                FROM ranked r
                LEFT JOIN def14a_ingest_log log
                    ON log.accession_number = r.provider_filing_id
                WHERE log.accession_number IS NULL
                  AND r.primary_document_url IS NOT NULL
                  AND (r.filing_type <> 'DEF 14A'
                       OR r.cik IS NULL
                       OR r.rank_within_form <= %(cap)s)
                ORDER BY r.filing_date DESC, r.filing_event_id DESC
                LIMIT %(limit)s
                """,
                {
                    "forms": list(_DEF14A_FORM_TYPES),
                    "cap": DEF14A_LATEST_PER_FILER_CAP,
                    "limit": limit,
                    "min_filing_date": min_filing_date,
                },
            )
        rows = cur.fetchall()

    return [
        AccessionRef(
            accession_number=str(r["provider_filing_id"]),  # type: ignore[arg-type]
            instrument_id=int(r["instrument_id"]),  # type: ignore[arg-type]
            filing_date=r["filing_date"],  # type: ignore[arg-type]
            primary_document_url=str(r["primary_document_url"]) if r["primary_document_url"] is not None else None,  # type: ignore[arg-type]
        )
        for r in rows
    ]


def _resolve_issuer_cik(
    conn: psycopg.Connection[tuple],
    *,
    instrument_id: int,
) -> str | None:
    """Look up the issuer's CIK via ``instrument_sec_profile``.

    Returns ``None`` when no profile row exists. The ingester still
    persists the holder rows in that case (with ``issuer_cik`` set
    to a sentinel ``"CIK-MISSING"`` so the schema's NOT NULL
    constraint is satisfied) — the audit value isn't strictly
    needed for downstream reads but the column is required by the
    schema. PR 3's drift detector ignores rows with the sentinel.
    """
    with conn.cursor() as cur:
        cur.execute(
            "SELECT cik FROM instrument_sec_profile WHERE instrument_id = %s LIMIT 1",
            (instrument_id,),
        )
        row = cur.fetchone()
    return str(row[0]) if row is not None else None


def _resolve_target_cik_for_cap(
    conn: psycopg.Connection[tuple],
    *,
    instrument_id: int,
) -> str | None:
    """Resolve the issuer CIK against which the latest-N cap is
    enforced for ``instrument_id``.

    Two-step lookup (#1233 PR5 §2.6.0):

    1. Direct profile row on ``instrument_id``.
    2. Sibling-via-filing_events fallback — find any DEF 14A
       accession that ``instrument_id`` has a filing_events row for,
       then locate a sibling instrument that DOES have a profile
       row, and return its CIK.

    Step 2 catches the #1102 PR-B fan-out gap: per-instrument-side
    discovery for a sibling without ``instrument_sec_profile`` would
    otherwise route through the legacy uncapped path even though
    its share-class siblings carry the CIK.

    Returns ``None`` only when NO sibling sharing any DEF 14A
    accession with the calling instrument has a profile (genuine
    CIK-MISSING — parser's CIK-MISSING sentinel handles it
    downstream).
    """
    with conn.cursor() as cur:
        # Step 1 — direct profile lookup. ``instrument_sec_profile.cik``
        # is currently ``TEXT NOT NULL`` (sql/051) so the ``cik IS NOT
        # NULL`` guard is defensive against a future migration that
        # relaxes the constraint; today it is a no-op.
        cur.execute(
            """
            SELECT cik
            FROM instrument_sec_profile
            WHERE instrument_id = %s AND cik IS NOT NULL
            LIMIT 1
            """,
            (instrument_id,),
        )
        row = cur.fetchone()
        if row is not None:
            return str(row[0])

        # Step 2 — sibling-via-filing_events fallback. ``ORDER BY
        # fe_sib.instrument_id LIMIT 1`` is the deterministic
        # tie-break (mirrors the DISTINCT ON ordering used by the
        # universe-wide discovery CTE).
        cur.execute(
            """
            SELECT isp.cik
            FROM filing_events fe_self
            JOIN filing_events fe_sib
                ON fe_sib.provider_filing_id = fe_self.provider_filing_id
               AND fe_sib.provider = 'sec'
               AND fe_sib.instrument_id <> fe_self.instrument_id
            JOIN instrument_sec_profile isp ON isp.instrument_id = fe_sib.instrument_id
            WHERE fe_self.instrument_id = %s
              AND fe_self.provider = 'sec'
              AND fe_self.filing_type = ANY(%s)
              AND isp.cik IS NOT NULL
            ORDER BY fe_sib.instrument_id
            LIMIT 1
            """,
            (instrument_id, list(_DEF14A_FORM_TYPES)),
        )
        row = cur.fetchone()
        return str(row[0]) if row is not None else None


def def14a_within_cap(
    conn: psycopg.Connection[tuple],
    *,
    accession_number: str,
    instrument_id: int,
) -> bool:
    """True iff ``accession_number`` is allowed to ingest under the
    latest-2-primary-proxies-per-filer cap (#1233 §4.7 PR5).

    Returns ``True`` for:
    - non-DEF-14A primary form (DEFA14A, DEFR14A, DEFM14A) —
      supplemental forms uncapped.
    - DEF 14A primary AND within rank ``DEF14A_LATEST_PER_FILER_CAP``
      for its issuer CIK.
    - DEF 14A primary AND issuer CIK is missing (CIK-MISSING
      tombstone path handled downstream).

    Returns ``False`` for:
    - DEF 14A primary AND rank > cap for its issuer CIK.
    - Accession not present in ``filing_events`` (out-of-corpus —
      safe default; manifest dispatched something we cannot rank).

    SQL mirrors the discovery CTE so a single rank source-of-truth
    is exercised at both discovery + per-row gate.
    """
    target_cik = _resolve_target_cik_for_cap(conn, instrument_id=instrument_id)

    with conn.cursor() as cur:
        # Locate this accession's filing_type from filing_events.
        # Out-of-corpus refusal: no row → False.
        cur.execute(
            """
            SELECT filing_type
            FROM filing_events
            WHERE provider = 'sec'
              AND provider_filing_id = %s
              AND filing_type = ANY(%s)
            LIMIT 1
            """,
            (accession_number, list(_DEF14A_FORM_TYPES)),
        )
        ft_row = cur.fetchone()
        if ft_row is None:
            return False
        filing_type = str(ft_row[0])

        # Supplemental forms — uncapped (spec §4.7).
        if filing_type != DEF14A_PRIMARY_FORM_TYPE:
            return True

        # CIK-truly-missing — legacy CIK-MISSING fast tombstone path
        # downstream; bypass cap.
        if target_cik is None:
            return True

        # Rank this accession against the CIK's primary DEF 14A
        # corpus (across siblings, de-duped by accession). Mirrors
        # the universe CTE in ``discover_pending_def14a``.
        cur.execute(
            """
            WITH per_accession AS (
                SELECT DISTINCT ON (fe.provider_filing_id)
                    fe.provider_filing_id, fe.filing_date
                FROM filing_events fe
                JOIN instrument_sec_profile isp
                    ON isp.instrument_id = fe.instrument_id
                WHERE fe.provider = 'sec'
                  AND fe.filing_type = %s
                  AND isp.cik = %s
                ORDER BY fe.provider_filing_id, fe.instrument_id
            ),
            ranked AS (
                SELECT provider_filing_id,
                       ROW_NUMBER() OVER (
                           ORDER BY filing_date DESC, provider_filing_id DESC
                       ) AS rank_within_form
                FROM per_accession
            )
            SELECT rank_within_form
            FROM ranked
            WHERE provider_filing_id = %s
            """,
            (DEF14A_PRIMARY_FORM_TYPE, target_cik, accession_number),
        )
        rank_row = cur.fetchone()

    if rank_row is None:
        # Accession exists in filing_events but its profile-bearing
        # sibling's CIK doesn't include it (data-integrity edge
        # case — the per_accession CTE filters by
        # ``isp.cik = target_cik``; if the accession's only
        # filing_events row points at an instrument without a
        # profile, that row is excluded here). Treat as
        # out-of-target-corpus → refuse (False).
        return False

    return int(rank_row[0]) <= DEF14A_LATEST_PER_FILER_CAP


def _record_ingest_attempt(
    conn: psycopg.Connection[tuple],
    *,
    accession_number: str,
    issuer_cik: str,
    status: str,
    rows_inserted: int = 0,
    rows_skipped: int = 0,
    error: str | None = None,
) -> None:
    """Idempotent upsert into ``def14a_ingest_log``."""
    conn.execute(
        """
        INSERT INTO def14a_ingest_log (
            accession_number, issuer_cik, status,
            rows_inserted, rows_skipped, error
        ) VALUES (
            %(accession)s, %(cik)s, %(status)s,
            %(inserted)s, %(skipped)s, %(error)s
        )
        ON CONFLICT (accession_number) DO UPDATE SET
            status = EXCLUDED.status,
            rows_inserted = EXCLUDED.rows_inserted,
            rows_skipped = EXCLUDED.rows_skipped,
            error = EXCLUDED.error,
            fetched_at = NOW()
        """,
        {
            "accession": accession_number,
            "cik": issuer_cik,
            "status": status,
            "inserted": rows_inserted,
            "skipped": rows_skipped,
            "error": error,
        },
    )


def _supersede_dropped_holdings(
    conn: psycopg.Connection[Any],
    *,
    accession_number: str,
    instrument_ids: Sequence[int],
    holder_names: Sequence[str],
) -> int:
    """Remove this filing's typed rows that the CURRENT parse no longer emits.

    ``_upsert_holding`` is keyed on ``(instrument_id, accession_number,
    holder_name)``, so a parser bump that CHANGES a holder name writes the
    corrected row under a new key and leaves the old one live — the same
    additive-reparse defect #2140 fixes on the observations layer (D6), but on
    the typed table that ``ownership_rollup`` / ``ownership_drillthrough`` /
    ``def14a_drift`` / the instruments API read. ``rewash_filings`` already
    deletes the accession's typed rows wholesale, but the MANIFEST re-drive
    path (which the v6->v7 bump triggers, invariant I9) did not. Codex pre-push
    review caught the gap.

    Deletes only the DROPPED names rather than replacing the whole accession,
    so re-ingesting unchanged content stays a pure UPSERT (no churn in the
    inserted/updated counters, no row-version bump for identical data).
    """
    if not instrument_ids or not holder_names:
        # ``holder_name <> ALL('{}')`` is VACUOUSLY TRUE in Postgres (verified:
        # SELECT 'x' <> ALL(ARRAY[]::text[]) -> true), so an empty name list
        # would delete EVERY row for the accession instead of preserving them —
        # turning a zero-row re-parse into silent data loss. A parse that finds
        # nothing must supersede nothing; the rewash guard
        # (``RewashParseError``) and the manifest tombstone path own that case.
        # Guarding HERE rather than at the call sites so every future caller
        # inherits it. Review bot BLOCKING on PR #2159.
        return 0
    with conn.cursor() as cur:
        cur.execute(
            """
            DELETE FROM def14a_beneficial_holdings
            WHERE accession_number = %(acc)s
              AND instrument_id = ANY(%(ids)s::bigint[])
              AND holder_name <> ALL(%(names)s::text[])
            """,
            {"acc": accession_number, "ids": list(instrument_ids), "names": list(holder_names)},
        )
        return cur.rowcount


def _upsert_holding(
    conn: psycopg.Connection[tuple],
    *,
    accession_number: str,
    issuer_cik: str,
    instrument_id: int,
    as_of_date: date | None,
    holder: Def14ABeneficialHolder,
) -> str:
    """UPSERT one ``def14a_beneficial_holdings`` row.

    Returns ``'inserted'`` when the row was new, ``'updated'`` when
    it promoted an existing row (e.g. re-parse with improved role
    inference). The schema's UNIQUE INDEX is keyed on
    ``(accession_number, holder_name)`` and excludes role on
    purpose (#769 PR 1 review fix), so role updates flow through
    the conflict path cleanly.
    """
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            """
            INSERT INTO def14a_beneficial_holdings (
                instrument_id, accession_number, issuer_cik,
                holder_name, holder_role, shares, percent_of_class,
                as_of_date
            ) VALUES (
                %(iid)s, %(accession)s, %(cik)s,
                %(name)s, %(role)s, %(shares)s, %(pct)s,
                %(as_of)s
            )
            ON CONFLICT (instrument_id, accession_number, holder_name) DO UPDATE SET
                issuer_cik = EXCLUDED.issuer_cik,
                holder_role = EXCLUDED.holder_role,
                shares = EXCLUDED.shares,
                percent_of_class = EXCLUDED.percent_of_class,
                as_of_date = EXCLUDED.as_of_date,
                fetched_at = NOW()
            RETURNING (xmax = 0) AS inserted
            """,
            {
                "iid": instrument_id,
                "accession": accession_number,
                "cik": issuer_cik,
                "name": holder.holder_name,
                "role": holder.holder_role,
                "shares": holder.shares,
                "pct": holder.percent_of_class,
                "as_of": as_of_date,
            },
        )
        row = cur.fetchone()
    # ``xmax = 0`` is true on a fresh INSERT, false when an UPDATE
    # path fires under ON CONFLICT. Standard psycopg recipe for
    # disambiguating insert vs update on UPSERT.
    assert row is not None
    return "inserted" if row["inserted"] else "updated"


def _upsert_comp(
    conn: psycopg.Connection[tuple],
    *,
    accession_number: str,
    issuer_cik: str,
    instrument_id: int,
    row: Def14AExecCompRow,
) -> str:
    """UPSERT one ``def14a_exec_compensation`` row (#1945).

    Returns ``'inserted'`` / ``'updated'``. The UNIQUE index is keyed on
    ``(instrument_id, accession_number, executive_name, fiscal_year)`` and
    excludes ``principal_position`` (heuristic free-text, like
    ``holder_role`` in :func:`_upsert_holding`) so a re-parse with better
    title inference flows through the conflict path cleanly.
    """
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            """
            INSERT INTO def14a_exec_compensation (
                instrument_id, accession_number, issuer_cik,
                executive_name, principal_position, fiscal_year,
                salary, bonus, stock_awards, option_awards,
                non_equity_incentive, pension_nqdc, other_comp, total_comp
            ) VALUES (
                %(iid)s, %(accession)s, %(cik)s,
                %(name)s, %(position)s, %(fy)s,
                %(salary)s, %(bonus)s, %(stock)s, %(option)s,
                %(neq)s, %(pension)s, %(other)s, %(total)s
            )
            ON CONFLICT (instrument_id, accession_number, executive_name, fiscal_year) DO UPDATE SET
                issuer_cik = EXCLUDED.issuer_cik,
                principal_position = EXCLUDED.principal_position,
                salary = EXCLUDED.salary,
                bonus = EXCLUDED.bonus,
                stock_awards = EXCLUDED.stock_awards,
                option_awards = EXCLUDED.option_awards,
                non_equity_incentive = EXCLUDED.non_equity_incentive,
                pension_nqdc = EXCLUDED.pension_nqdc,
                other_comp = EXCLUDED.other_comp,
                total_comp = EXCLUDED.total_comp,
                fetched_at = NOW()
            RETURNING (xmax = 0) AS inserted
            """,
            {
                "iid": instrument_id,
                "accession": accession_number,
                "cik": issuer_cik,
                "name": row.executive_name,
                "position": row.principal_position,
                "fy": row.fiscal_year,
                "salary": row.salary,
                "bonus": row.bonus,
                "stock": row.stock_awards,
                "option": row.option_awards,
                "neq": row.non_equity_incentive,
                "pension": row.pension_nqdc,
                "other": row.other_comp,
                "total": row.total_comp,
            },
        )
        result = cur.fetchone()
    assert result is not None
    return "inserted" if result["inserted"] else "updated"


# A plausible-SCT score floor used only for the "addressable but unparsed"
# yield-gap log (mirrors the provider's internal ``_SCT_SCORE_FLOOR``): a best
# table scoring at/above this that still produced zero rows is a real
# extraction gap worth surfacing; below it there was simply no SCT (a
# non-comp-voting proxy), which is expected and not logged.
_SCT_PLAUSIBLE_SCORE: int = 6


def apply_exec_comp_best_effort(
    conn: psycopg.Connection[tuple],
    *,
    accession_number: str,
    issuer_cik: str,
    body: str,
    instrument_ids: list[int],
) -> int:
    """Parse the Item 402(c) Summary Compensation Table from ``body`` and
    upsert one ``def14a_exec_compensation`` row per (instrument, exec, FY),
    fanned out across share-class siblings (#1945).

    SAVEPOINT-isolated + best-effort: the entire parse+upsert runs inside its
    own ``conn.transaction()`` so a comp failure rolls back comp ONLY and
    never poisons the caller's connection or aborts the already-applied Item
    403 holdings write (#1700 per-section failure isolation). Comp is a v1
    augment, not a gate on the holdings outcome. Comp absence is EXPECTED for
    many bodies (non-comp-voting proxies carry no SCT) — not an error.

    Returns the number of comp rows written. Emits a structured ``log()`` of
    the yield so the parsed-vs-addressable gap is never silent (spec).
    """
    try:
        comp = parse_summary_compensation_table(body)
    except Exception:  # noqa: BLE001 — best-effort augment; never propagate
        logger.exception("def14a exec-comp: parse raised accession=%s", accession_number)
        return 0

    if not comp.rows and not comp.withheld_rows:
        if comp.raw_table_score >= _SCT_PLAUSIBLE_SCORE:
            # A plausible SCT scored but no rows extracted — the real yield
            # gap against heterogeneous HTML. Surface it (no silent truncation).
            logger.info(
                "def14a exec-comp: addressable body yielded 0 SCT rows accession=%s (score=%d)",
                accession_number,
                comp.raw_table_score,
            )
        return 0

    written = 0
    try:
        with conn.transaction():
            # Serialise against a concurrent rewash DELETE+INSERT on the same
            # accession (same xact-lock key the holdings writers use).
            raw_filings.acquire_filing_accession_write_lock(conn, accession_number)
            for instrument_id in instrument_ids:
                # Replace, not upsert-only (#2350), as ``_rewash_exec_comp`` does:
                # an NEO/year row a newer parse no longer emits -- including one
                # withheld as misattributed -- would otherwise stay served on a
                # manifest re-drive (``sec_rebuild``). Reached only with rows to
                # write or rows deliberately withheld; an unexplained empty parse
                # returned above and leaves stored rows alone.
                conn.execute(
                    "DELETE FROM def14a_exec_compensation WHERE accession_number = %s AND instrument_id = %s",
                    (accession_number, instrument_id),
                )
                for comp_row in comp.rows:
                    _upsert_comp(
                        conn,
                        accession_number=accession_number,
                        issuer_cik=issuer_cik,
                        instrument_id=instrument_id,
                        row=comp_row,
                    )
                    written += 1
    except Exception:  # noqa: BLE001 — savepoint rolls back comp; holdings survive
        logger.exception("def14a exec-comp: upsert raised accession=%s", accession_number)
        return 0

    logger.info(
        "def14a exec-comp: wrote %d comp rows accession=%s (%d execs x %d instruments)",
        written,
        accession_number,
        len(comp.rows),
        len(instrument_ids),
    )
    return written


def run_drift_detection_best_effort(
    conn: psycopg.Connection[tuple],
    *,
    instrument_ids: list[int],
    accession_number: str,
) -> None:
    """Re-run the DEF 14A vs Form 4 drift detector for the instruments a
    filing just wrote (#966). Mirrors ``apply_exec_comp_best_effort``:
    SAVEPOINT-isolated + best-effort — a drift failure rolls back drift
    ONLY and never poisons the caller's connection or aborts the
    already-applied Item 403 holdings write (#1700 per-section failure
    isolation). Drift is a coverage-integrity augment, never a gate on
    the holdings outcome.
    """
    from app.services.def14a_drift import detect_drift

    try:
        with conn.transaction():
            for instrument_id in instrument_ids:
                report = detect_drift(conn, instrument_id=instrument_id)
                if report.alerts_emitted:
                    logger.info(
                        "def14a drift: instrument_id=%d accession=%s alerts=%d by_severity=%s",
                        instrument_id,
                        accession_number,
                        report.alerts_emitted,
                        report.alerts_by_severity,
                    )
    except Exception:  # noqa: BLE001 — best-effort augment; never propagate
        logger.exception("def14a drift: detector raised accession=%s", accession_number)


# ---------------------------------------------------------------------------
# Per-accession driver
# ---------------------------------------------------------------------------


_CIK_MISSING_SENTINEL = "CIK-MISSING"


def _ingest_single_accession(
    conn: psycopg.Connection[tuple],
    fetcher: SecDocFetcher,
    *,
    ref: AccessionRef,
) -> _AccessionOutcome:
    """Per-accession driver. Never raises — every fetch / parse
    failure resolves to an ``_AccessionOutcome`` with status='failed'
    so a single malformed accession does not abort the batch.

    Catches ``ET.ParseError`` alongside ``ValueError`` (the parser
    itself doesn't raise but the underlying tag-walker can on truly
    malformed input). Same defensive shape as
    :mod:`app.services.blockholders`.
    """
    # Resolve the issuer CIK once, up-front. Every outcome path
    # (success, partial, failed) carries it on the returned
    # ``_AccessionOutcome`` so the outer loop's tombstone log write
    # never has to re-issue the lookup. Bot review caught the
    # double round-trip on the success path.
    issuer_cik = _resolve_issuer_cik(conn, instrument_id=ref.instrument_id) or _CIK_MISSING_SENTINEL

    if ref.primary_document_url is None:
        # Should be filtered out by the discovery query, but defensive
        # in case a caller passes an ad-hoc ref with no URL.
        return _AccessionOutcome(
            status="failed",
            rows_inserted=0,
            rows_updated=0,
            error="primary_document_url is NULL",
            issuer_cik=issuer_cik,
        )

    body = fetcher.fetch_document_text(ref.primary_document_url)
    if body is None:
        logger.info(
            "DEF 14A ingest: primary doc 404/error for accession=%s url=%s",
            ref.accession_number,
            ref.primary_document_url,
        )
        return _AccessionOutcome(
            status="failed",
            rows_inserted=0,
            rows_updated=0,
            error="primary doc fetch failed",
            issuer_cik=issuer_cik,
        )
    # Persist raw body BEFORE parsing — re-wash workflows depend on
    # this row even if parsing fails. Operator audit 2026-05-03 +
    # PR #808 contract. Commit immediately so a later per-accession
    # exception that triggers the outer ``conn.rollback()`` cannot
    # take this row down with it (Codex pre-push review).
    raw_filings.store_raw(
        conn,
        accession_number=ref.accession_number,
        document_kind="def14a_body",
        payload=body,
        parser_version=_PARSER_VERSION_DEF14A,
        source_url=ref.primary_document_url,
    )
    conn.commit()

    try:
        parsed: Def14ABeneficialOwnershipTable = parse_beneficial_ownership_table(body)
    except (ValueError, ET.ParseError) as exc:
        logger.exception(
            "DEF 14A ingest: parse failed for accession=%s",
            ref.accession_number,
        )
        return _AccessionOutcome(
            status="failed",
            rows_inserted=0,
            rows_updated=0,
            error=f"parse failed: {exc}",
            issuer_cik=issuer_cik,
        )

    if not parsed.rows:
        # Parser couldn't confidently identify the beneficial-ownership
        # table. Tombstone with status=partial so the next run skips
        # this accession but the operator can clear the log row to
        # force a retry once the parser is improved. Surface the
        # diagnostic score so the ops monitor can correlate.
        return _AccessionOutcome(
            status="partial",
            rows_inserted=0,
            rows_updated=0,
            error=f"no beneficial-ownership table identified (best_score={parsed.raw_table_score})",
            issuer_cik=issuer_cik,
        )

    inserted = 0
    updated = 0

    # #817 — legacy per-accession ingest is a third writer of
    # def14a_beneficial_holdings (alongside the live manifest drain and rewash).
    # Acquire the per-accession lock here — AFTER the fetch+parse above (never
    # held across the SEC fetch at line ~715), BEFORE the write fan-out — so a
    # concurrent rewash DELETE+INSERT serialises against it.
    raw_filings.acquire_filing_accession_write_lock(conn, ref.accession_number)

    # Per-share-class fan-out (#1117 PR-B). Same DEF 14A document
    # describes the same issuer; each share-class sibling renders
    # its own copy of the per-instrument tables. Bulk path covered
    # by sec_submissions_ingest multimap; per-filing parser path
    # covered here.
    if issuer_cik != _CIK_MISSING_SENTINEL:
        siblings = siblings_for_issuer_cik(conn, issuer_cik)
        if not siblings:
            siblings = [ref.instrument_id]
    else:
        siblings = [ref.instrument_id]

    for sibling_iid in siblings:
        for holder in parsed.rows:
            outcome = _upsert_holding(
                conn,
                accession_number=ref.accession_number,
                issuer_cik=issuer_cik,
                instrument_id=sibling_iid,
                as_of_date=parsed.as_of_date,
                holder=holder,
            )
            if outcome == "inserted":
                inserted += 1
            else:
                updated += 1

    # Drop typed rows this parse no longer emits (#2140) — see
    # _supersede_dropped_holdings; without it a parser bump that RENAMES a
    # holder leaves the old name live beside the corrected one.
    _supersede_dropped_holdings(
        conn,
        accession_number=ref.accession_number,
        instrument_ids=siblings,
        holder_names=[h.holder_name for h in parsed.rows],
    )

    # Write-through observations + refresh _current (#891 / spec
    # §"Eliminate periodic re-scan jobs"). Replaces nightly
    # ownership_observations_sync.sync_def14a read-from-typed-tables
    # path. _record_def14a_observations_for_filing replaces this
    # (instrument, accession)'s prior observation rows before
    # inserting, so a re-ingest under a bumped parser is corrective
    # and not merely additive (#2140 D6 — the previous
    # "UPSERT refreshes in place" claim held only while the parser
    # kept producing the same holder NAME, which is the row key).
    # Fan out across share-class siblings post-#1117.
    if parsed.rows:
        for sibling_iid in siblings:
            _record_def14a_observations_for_filing(
                conn,
                instrument_id=sibling_iid,
                accession_number=ref.accession_number,
                as_of_date=parsed.as_of_date,
                holders=parsed.rows,
            )
            refresh_def14a_current(conn, instrument_id=sibling_iid)
            # ESOP write-through (#843). Mirrors the def14a
            # write-through above but lands rows in
            # ``ownership_esop_observations`` for the dedicated
            # funds-slice overlay path (#961). Same accession /
            # as_of semantics so the two slices reconcile against
            # one provenance.
            esop_rows_written = _record_esop_observations_for_filing(
                conn,
                instrument_id=sibling_iid,
                accession_number=ref.accession_number,
                as_of_date=parsed.as_of_date,
                holders=parsed.rows,
            )
            if esop_rows_written > 0:
                refresh_esop_current(conn, instrument_id=sibling_iid)

    # Item 402(c) exec-comp augment (#1945). Best-effort + savepoint-isolated
    # so a comp failure cannot abort the holdings write above.
    apply_exec_comp_best_effort(
        conn,
        accession_number=ref.accession_number,
        issuer_cik=issuer_cik,
        body=body,
        instrument_ids=siblings,
    )

    # DEF 14A vs Form 4 drift re-check (#966). Best-effort, same isolation
    # contract as exec-comp above.
    if parsed.rows:
        run_drift_detection_best_effort(
            conn,
            instrument_ids=siblings,
            accession_number=ref.accession_number,
        )

    return _AccessionOutcome(
        status="success",
        rows_inserted=inserted,
        rows_updated=updated,
        error=None,
        issuer_cik=issuer_cik,
    )


def _def14a_period_end_fallback(
    conn: psycopg.Connection[Any],
    *,
    accession_number: str,
    fetched_at: datetime,
) -> date:
    """``period_end`` for a DEF 14A whose Item 403 "as of" date was not parsed (#3937).

    Item 403 states ownership "as of the most recent practicable date"; when
    that date is unknown, the latest date the table can be true of is the
    filing date. Uses ``filing_events.filing_date`` for the accession, and the
    fetch date only when no filing event exists. A wall-clock fallback alone
    re-dated the observations on every rewash. Share-class siblings carry the
    same accession and filing date, so ``MIN`` just collapses them.
    """
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT MIN(filing_date) FROM filing_events
            WHERE provider = 'sec' AND provider_filing_id = %s
            """,
            (accession_number,),
        )
        row = cur.fetchone()
    if row is not None and row[0] is not None:
        return row[0]
    return fetched_at.date()


def _record_def14a_observations_for_filing(
    conn: psycopg.Connection[Any],
    *,
    instrument_id: int,
    accession_number: str,
    as_of_date: date | None,
    holders: list[Def14ABeneficialHolder],
) -> None:
    """Record one ``ownership_def14a_observations`` row per holder
    on this DEF 14A accession.

    Mirrors the legacy batch-sync rule in
    ``ownership_observations_sync.sync_def14a``:

      - Filter: ``shares IS NOT NULL`` (the typed table requires it
        and the legacy batch query enforces).
      - ``ownership_nature``: pinned to ``'beneficial'`` (DEF 14A's
        canonical table reports beneficial ownership per Rule 13d-3).
      - ``period_end``: ``as_of_date`` when present, else the
        accession's ``filing_events.filing_date``, else
        ``fetched_at.date()`` (#3937, see
        ``_def14a_period_end_fallback``) — matches the legacy
        ``sync_def14a`` rule. period_end is part of the DEF 14A
        observation conflict key, so any difference between legacy
        + inline produces a different observation identity.
      - ``filed_at``: ``fetched_at`` from the row we just wrote (the
        column default is ``NOW()`` so this is current-transaction
        wall clock). Same value the legacy batch would have read.
      - Identity: ``holder_name`` (normalised by the observations
        layer via ``holder_name_key`` GENERATED column). DEF 14A
        rows don't carry holder CIK; CIK match happens at rollup-read
        time.
    """
    fetched_at = datetime.now(tz=UTC)
    # Match legacy sync_def14a:
    #   filed_at = row.fetched_at OR (as_of midnight UTC fallback)
    #   period_end = as_of_date OR filing_events.filing_date OR row.fetched_at.date()
    # Inline path: ``fetched_at`` is current wall-clock (the typed
    # row we just wrote has the same value via column default).
    period_end: date = as_of_date or _def14a_period_end_fallback(
        conn, accession_number=accession_number, fetched_at=fetched_at
    )
    filed_at = fetched_at
    run_id = uuid4()

    # Supersede-then-reassert (#2140 D6). ``record_def14a_observation`` is an
    # UPSERT keyed on ``holder_name_key``, so it refreshes a row in place only
    # while the parser keeps producing the SAME NAME. A parser fix that changes
    # a name — which is exactly what #2140 does for 3,209 numeric-name rows and
    # 704 newline-split rows — writes the corrected row under a NEW key and
    # leaves the broken one live. ``refresh_def14a_current`` prunes via
    # ``WHEN NOT MATCHED BY SOURCE THEN DELETE``, but its source set is these
    # observations, so the stale rows keep their ``_current`` row alive
    # forever. Without this step a re-wash is additive, not corrective.
    #
    # Tombstone rather than DELETE, per invariant I6 (never hard-delete
    # observations). The #953 13F precedent chose DELETE for a purely
    # MECHANICAL reason — its writer's ON CONFLICT DO UPDATE never cleared
    # ``known_to``, so a re-asserted row would have stayed invisible forever.
    # ``record_def14a_observation`` clears ``known_to`` on conflict, which
    # removes that objection: every holder the new parse still emits is
    # revived by the INSERT below (same transaction), and only the rows the
    # new parse NO LONGER emits stay superseded — with their audit history
    # intact. That is precisely the desired semantics.
    #
    # Scoped to (instrument_id, source_document_id) — NOT the accession alone.
    # The caller fans this function out ONCE PER SHARE-CLASS SIBLING for the
    # same accession, so an accession-wide sweep would make each sibling's
    # write supersede the previous sibling's rows.
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE ownership_def14a_observations
               SET known_to = NOW()
             WHERE instrument_id = %(iid)s
               AND source = 'def14a'
               AND source_document_id = %(doc_id)s
               AND known_to IS NULL
            """,
            {"iid": instrument_id, "doc_id": accession_number},
        )
    for holder in holders:
        if holder.shares is None:
            continue
        if not holder.holder_name or not holder.holder_name.strip():
            continue
        # ESOP-role rows write through to ownership_esop_observations
        # via _record_esop_observations_for_filing INSTEAD of the
        # general def14a observations path. Routing them through both
        # would double-count in the rollup: the insider/blockholder
        # def14a slice would surface the plan AND the dedicated
        # funds-slice ESOP overlay (#961) would tag the matching
        # fund row. Codex pre-push review (#843) caught this.
        if holder.holder_role == "esop":
            continue
        record_def14a_observation(
            conn,
            instrument_id=instrument_id,
            holder_name=holder.holder_name,
            holder_role=holder.holder_role,
            ownership_nature="beneficial",
            source="def14a",
            source_document_id=accession_number,
            source_accession=accession_number,
            source_field=None,
            source_url=None,
            filed_at=filed_at,
            period_start=None,
            period_end=period_end,
            ingest_run_id=run_id,
            shares=Decimal(holder.shares),
            percent_of_class=Decimal(holder.percent_of_class) if holder.percent_of_class is not None else None,
        )


def _record_esop_observations_for_filing(
    conn: psycopg.Connection[Any],
    *,
    instrument_id: int,
    accession_number: str,
    as_of_date: date | None,
    holders: list[Def14ABeneficialHolder],
) -> int:
    """Record one ``ownership_esop_observations`` row per
    ``holder_role='esop'`` row from this DEF 14A accession (#843).

    Returns the number of ESOP rows AFFECTED — written plus superseded — so the
    caller can decide whether to call ``refresh_esop_current`` (skipping the
    refresh + its advisory lock when the filing has no ESOP rows and never had
    any, the common case for large-cap issuers whose plans don't cross the 5%
    threshold). "Affected", not "written": a re-parse that legitimately drops a
    plan to zero rows still needs the refresh, or the superseded plan keeps its
    ``ownership_esop_current`` row alive forever (#2157, Codex ckpt-2).

    ``plan_trustee_cik`` is left NULL — DEF 14A's trustee name (e.g.
    ``"Vanguard Fiduciary Trust Company"``) is a SEPARATE corporate
    entity from the fund-trust CIKs in ``sec_nport_filer_directory``
    (e.g. ``"VANGUARD INDEX FUNDS"``). Resolving trustee→CIK requires
    a fuzzy name match or a curated alias table; #961 (the funds-slice
    ESOP overlay consumer) is the right layer to build that — this
    layer just persists the trustee_name string for downstream lookup.

    Mirrors ``_record_def14a_observations_for_filing`` for
    period_end / filed_at semantics so the two slices reconcile
    against the same provenance.
    """
    fetched_at = datetime.now(tz=UTC)
    period_end: date = as_of_date or _def14a_period_end_fallback(
        conn, accession_number=accession_number, fetched_at=fetched_at
    )
    filed_at = fetched_at
    run_id = uuid4()

    # Supersede-then-reassert, same contract as
    # ``_record_def14a_observations_for_filing`` (#2140 D6) and for the same
    # reason: ``record_esop_observation`` conflicts on
    # ``(instrument_id, plan_name, period_end, source_document_id)`` and
    # ``plan_name`` is a PARSED value, so a parser fix that renames a plan
    # writes the corrected row under a NEW key and leaves the broken one live —
    # ``refresh_esop_current``'s source set is these observations, so its
    # ``NOT MATCHED BY SOURCE`` prune never sees it. Scoped to
    # ``(instrument_id, source_document_id)``, never the accession alone,
    # because the caller fans out over share-class siblings (#2157).
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE ownership_esop_observations
               SET known_to = NOW()
             WHERE instrument_id = %(iid)s
               AND source = 'def14a'
               AND source_document_id = %(doc_id)s
               AND known_to IS NULL
            """,
            {"iid": instrument_id, "doc_id": accession_number},
        )
        superseded = cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0

    written = 0
    for holder in holders:
        if holder.holder_role != "esop":
            continue
        if holder.shares is None or holder.shares <= 0:
            continue
        plan_name, trustee_name = extract_plan_name_and_trustee(holder.holder_name)
        if not plan_name:
            continue
        record_esop_observation(
            conn,
            instrument_id=instrument_id,
            plan_name=plan_name,
            plan_trustee_name=trustee_name,
            plan_trustee_cik=None,
            source_document_id=accession_number,
            source_accession=accession_number,
            source_field=None,
            source_url=None,
            filed_at=filed_at,
            period_start=None,
            period_end=period_end,
            ingest_run_id=run_id,
            shares=Decimal(holder.shares),
            percent_of_class=Decimal(holder.percent_of_class) if holder.percent_of_class is not None else None,
        )
        written += 1
    # ``superseded`` keeps a zero-ESOP re-parse of a filing that previously HAD
    # plans from silently skipping the refresh — see the docstring.
    return written + superseded


# ---------------------------------------------------------------------------
# Public batch entry point
# ---------------------------------------------------------------------------


def ingest_def14a(
    conn: psycopg.Connection[tuple],
    fetcher: SecDocFetcher,
    *,
    instrument_id: int | None = None,
    limit: int = 100,
    prefetch_urls: bool = False,
    prefetch_user_agent: str | None = None,
    min_filing_date: date | None = None,
) -> IngestSummary:
    """Discover pending DEF 14A accessions and ingest each.

    ``instrument_id=None`` ingests across all instruments;
    otherwise scopes to one. ``limit`` caps the number of
    accessions per call so a long-tail backfill cannot run forever
    against the SEC fair-use rate budget.

    Commits per-accession so a mid-batch crash leaves a partial
    persistent state (rows for the accessions already attempted +
    matching log entries). Mirrors the institutional-holdings
    ingester's commit cadence.
    """
    pending = discover_pending_def14a(conn, instrument_id=instrument_id, limit=limit, min_filing_date=min_filing_date)
    if not pending:
        return IngestSummary(
            accessions_seen=0,
            accessions_succeeded=0,
            accessions_partial=0,
            accessions_failed=0,
            rows_inserted=0,
            rows_updated=0,
        )

    # #1045 fast path: prefetch the cohort's primary documents via the
    # pipelined fetcher (4-way concurrent at the shared 7 req/s ceiling).
    # Wraps the sync fetcher so per-filing fetch_document_text reads
    # from cache when available; cache misses fall back to the
    # underlying fetcher transparently.
    if prefetch_urls:
        from app.services.sec_pipelined_fetcher import _CachedDocFetcher, prefetch_document_texts

        urls = [ref.primary_document_url for ref in pending if ref.primary_document_url]
        if urls:
            ua = prefetch_user_agent or "eBull research/1.0"
            cache = prefetch_document_texts(urls, user_agent=ua)
            fetcher = _CachedDocFetcher(fetcher, cache)  # type: ignore[assignment]

    run_id = start_ingestion_run(
        conn,
        source="sec_edgar_def14a",
        endpoint="filing_events / def14a primary doc",
        instrument_count=len(pending),
    )
    conn.commit()

    accessions_seen = len(pending)
    accessions_succeeded = 0
    accessions_partial = 0
    accessions_failed = 0
    rows_inserted = 0
    rows_updated = 0
    first_error: str | None = None
    crash_error: str | None = None

    try:
        for ref in pending:
            # Per-accession crash isolation wraps the FULL block —
            # parse, log write, commit. A DB error during the
            # tombstone or the commit must not abort the rest of the
            # batch. Codex pre-push review caught the prior version
            # which had only ``_ingest_single_accession`` inside the
            # try.
            try:
                outcome = _ingest_single_accession(conn, fetcher, ref=ref)
                # Issuer CIK travels on the outcome — it was
                # resolved once inside the per-accession driver
                # so the log write does not re-issue the lookup.
                _record_ingest_attempt(
                    conn,
                    accession_number=ref.accession_number,
                    issuer_cik=outcome.issuer_cik,
                    status=outcome.status,
                    rows_inserted=outcome.rows_inserted,
                    rows_skipped=0,
                    error=outcome.error,
                )
                conn.commit()
            except Exception as exc:  # noqa: BLE001 — per-accession crash must not abort batch
                logger.exception("DEF 14A ingest: accession %s raised; continuing batch", ref.accession_number)
                crash_error = f"{ref.accession_number}: {exc}"
                conn.rollback()
                # Tombstone the accession in a fresh transaction so
                # the bootstrap drain doesn't rediscover and re-crash
                # on the same row every chunk for the entire deadline.
                # Codex pre-push review for #839 caught the prior gap:
                # rolled-back accessions stayed PENDING (no log row),
                # so the next discovery query returned them again. In
                # bootstrap mode that wasted SEC calls + clock for
                # nothing. Use 'failed' status so an operator can clear
                # the row to retry once the underlying bug is fixed.
                # Always count the failure FIRST so the
                # ``seen == succeeded + partial + failed`` invariant
                # holds even on double-fault (crash + tombstone write
                # also fails). Bot review for #839 PR #850 caught the
                # prior version which only counted on successful
                # tombstone — a double-fault silently dropped the
                # accession from accounting and the bootstrap audit
                # trail couldn't be reconciled.
                accessions_failed += 1
                if first_error is None:
                    first_error = f"{ref.accession_number} (crash): {exc}"
                try:
                    _record_ingest_attempt(
                        conn,
                        accession_number=ref.accession_number,
                        issuer_cik="CIK-CRASH",  # canonical sentinel — no CIK lookup possible after rollback
                        status="failed",
                        rows_inserted=0,
                        rows_skipped=0,
                        error=f"crash: {type(exc).__name__}: {exc}",
                    )
                    conn.commit()
                except Exception:  # noqa: BLE001 — tombstone failure shouldn't abort batch
                    logger.exception(
                        "DEF 14A ingest: failed to tombstone crash for %s; row stays pending",
                        ref.accession_number,
                    )
                    conn.rollback()
                    # Still counted as failed above; the audit log
                    # just doesn't carry the row. Operator drains via
                    # log inspection + manual re-trigger.
                continue

            if outcome.status == "success":
                accessions_succeeded += 1
            elif outcome.status == "partial":
                accessions_partial += 1
                if outcome.error and first_error is None:
                    first_error = f"{ref.accession_number}: {outcome.error}"
            else:  # 'failed'
                accessions_failed += 1
                if outcome.error and first_error is None:
                    first_error = f"{ref.accession_number}: {outcome.error}"
            rows_inserted += outcome.rows_inserted
            rows_updated += outcome.rows_updated
    finally:
        # Status precedence:
        #   * any per-accession crash with zero persisted progress
        #     (no succeeded AND no partial — every attempt rolled
        #     back) -> failed
        #   * any crash / failure / partial -> partial
        #     (partial counts because a run that only tombstones
        #     no-table proxies is degraded, not success — the
        #     operator-facing run audit must surface that)
        #   * else -> success
        # A partial accession committed its tombstone row before any
        # later crash, so it represents persisted progress and the
        # batch should NOT report ``failed`` on its account. Codex
        # pre-push review caught the prior gate that ignored partial.
        if crash_error and accessions_succeeded == 0 and accessions_partial == 0:
            status = "failed"
        elif crash_error or accessions_failed > 0 or accessions_partial > 0:
            status = "partial"
        else:
            status = "success"
        error_parts: list[str] = []
        if crash_error:
            error_parts.append(f"crash: {crash_error}")
        if accessions_partial > 0:
            error_parts.append(f"{accessions_partial} accession(s) tombstoned partial (no recognisable table)")
        if first_error:
            error_parts.append(f"first: {first_error}")
        finish_ingestion_run(
            conn,
            run_id=run_id,
            status=status,
            rows_upserted=rows_inserted + rows_updated,
            rows_skipped=0,
            error="; ".join(error_parts) or None,
        )
        conn.commit()

    return IngestSummary(
        accessions_seen=accessions_seen,
        accessions_succeeded=accessions_succeeded,
        accessions_partial=accessions_partial,
        accessions_failed=accessions_failed,
        rows_inserted=rows_inserted,
        rows_updated=rows_updated,
        first_error=first_error,
    )


# ---------------------------------------------------------------------------
# Bootstrap drain (#839 — operator audit found def14a_beneficial_holdings empty)
# ---------------------------------------------------------------------------


def bootstrap_def14a(
    conn: psycopg.Connection[tuple],
    fetcher: SecDocFetcher,
    *,
    chunk_limit: int = 500,
    max_runtime_seconds: int = 3600,
    prefetch_urls: bool = False,
    prefetch_user_agent: str | None = None,
) -> IngestSummary:
    """One-shot drain of the entire DEF 14A candidate set.

    Calls :func:`ingest_def14a` repeatedly with a chunked limit until
    either the candidate query returns zero rows or the runtime
    deadline elapses. Mirrors the
    :func:`app.services.business_summary.bootstrap_business_summaries`
    pattern: idempotent — safe to re-run; subsequent invocations
    no-op fast once every accession has a row in ``def14a_ingest_log``.

    Designed for first-time backfill of the SEC DEF 14A universe
    (#839). Operator audit 2026-05-03 found
    ``def14a_beneficial_holdings`` empty across the dev DB despite
    44k+ DEF 14A filings on file in ``filing_events`` — the daily
    cron's ``limit=100`` is too slow to drain the historical backlog.
    This bootstrap processes the entire backlog in one bounded
    session under the SEC fair-use rate-limit budget.

    Returns aggregate :class:`IngestSummary` summing every chunk's
    counts. Tombstoned accessions stay tombstoned (the standard
    discovery filter excludes anything already in
    ``def14a_ingest_log``); operator clears log rows to force retry.
    """
    import time

    deadline = time.monotonic() + max_runtime_seconds
    total_seen = 0
    total_succeeded = 0
    total_partial = 0
    total_failed = 0
    total_inserted = 0
    total_updated = 0
    first_error: str | None = None
    # #1234 — track WHY the loop exits.
    exit_reason: Literal["drained", "deadline"] = "deadline"

    # #1273 PR2 — long-pole stage instrumentation (S17 streaming).
    # Pin fingerprint only (target_count=None per Codex 1 BLOCKING 2 —
    # upfront COUNT over the discovery CTE not defensible as ms-cost).
    # `_DEF14A_FORM_TYPES` cardinality (computed below) is included so
    # the operator can audit the cohort form-type set.
    progress_ctx = resolve_progress_context()
    # #1347 — the 13-month recency floor applies ONLY under an orchestrated
    # bootstrap run. The weekly safety-net auto-fire (Sun 02:30 UTC), manual
    # POST, and post-outage catch-up fire this chunker WITHOUT a bootstrap
    # context (progress_ctx None) → unbounded full-backlog drain, unchanged.
    min_filing_date = bootstrap_filings_recency_floor() if progress_ctx is not None else None
    if progress_ctx is not None:
        fingerprint = (
            f"chunk_limit={chunk_limit};"
            f"max_runtime_seconds={max_runtime_seconds};"
            f"form_types={len(_DEF14A_FORM_TYPES)};"
            f"cap_per_filer={DEF14A_LATEST_PER_FILER_CAP};"
            f"rank_scope=def14a_with_cik;"
            f"rank_predicate=type<>DEF14A_OR_cik_null_OR_rank<=cap;"
            f"url_filter=true;tombstone_filter=true;"
            f"pending_predicate_v1=true;"
            f"min_filing_date={min_filing_date.isoformat() if min_filing_date is not None else 'none'}"
        )
        set_stage_target(
            run_id=progress_ctx.run_id,
            stage_key=progress_ctx.stage_key,
            target_count=None,
            cohort_fingerprint=fingerprint,
        )
    _last_progress_emit = time.monotonic()

    while time.monotonic() < deadline:
        chunk = ingest_def14a(
            conn,
            fetcher,
            limit=chunk_limit,
            prefetch_urls=prefetch_urls,
            prefetch_user_agent=prefetch_user_agent,
            min_filing_date=min_filing_date,
        )
        total_seen += chunk.accessions_seen
        total_succeeded += chunk.accessions_succeeded
        total_partial += chunk.accessions_partial
        total_failed += chunk.accessions_failed
        total_inserted += chunk.rows_inserted
        total_updated += chunk.rows_updated
        if first_error is None and chunk.first_error is not None:
            first_error = chunk.first_error
        # #1273 PR2 — page-boundary cumulative emit. Streaming-style:
        # `total_seen` is the running cumulative-accessions-discovered
        # counter; operator sees "X processed" climbing across pages.
        if progress_ctx is not None:
            _now = time.monotonic()
            if _now - _last_progress_emit > 30 or chunk.accessions_seen == 0:
                set_stage_processed(
                    run_id=progress_ctx.run_id,
                    stage_key=progress_ctx.stage_key,
                    processed_count=total_seen,
                )
                _last_progress_emit = _now
        if chunk.accessions_seen == 0:
            exit_reason = "drained"
            break

    # #1273 PR2 — final operator-progress emit on exit.
    if progress_ctx is not None:
        set_stage_processed(
            run_id=progress_ctx.run_id,
            stage_key=progress_ctx.stage_key,
            processed_count=total_seen,
        )

    # Bot review for #839 PR #850: enforce the accounting invariant
    # so a future regression that drops accessions from one of the
    # outcome buckets trips here rather than silently undercounting.
    # Soft-assert via logger.warning rather than raise — a partial
    # accounting result is still useful operator output, but we want
    # the discrepancy to be visible in the run audit.
    accounted = total_succeeded + total_partial + total_failed
    if accounted != total_seen:
        logger.warning(
            "bootstrap_def14a accounting drift: seen=%d != succeeded(%d)+partial(%d)+failed(%d)=%d",
            total_seen,
            total_succeeded,
            total_partial,
            total_failed,
            accounted,
        )

    logger.info(
        "bootstrap_def14a complete: seen=%d succeeded=%d partial=%d failed=%d inserted=%d updated=%d exit=%s",
        total_seen,
        total_succeeded,
        total_partial,
        total_failed,
        total_inserted,
        total_updated,
        exit_reason,
    )
    # #1234 — deadline exit = silent undercoverage. Loud WARNING so the
    # operator log surface signals "stage marked SUCCESS but candidate
    # set may not be fully drained — re-trigger if you want full
    # coverage." Full warnings_count wiring through the _JobTracker is
    # a follow-up (would touch every tracked-job site).
    if exit_reason == "deadline":
        logger.warning(
            "bootstrap_def14a hit wall-clock deadline (max_runtime_seconds=%d) — "
            "candidate set may not be fully drained. Re-trigger the stage to "
            "process the remaining backlog. seen=%d inserted=%d updated=%d.",
            max_runtime_seconds,
            total_seen,
            total_inserted,
            total_updated,
        )

    return IngestSummary(
        accessions_seen=total_seen,
        accessions_succeeded=total_succeeded,
        accessions_partial=total_partial,
        accessions_failed=total_failed,
        rows_inserted=total_inserted,
        rows_updated=total_updated,
        first_error=first_error,
        exit_reason=exit_reason,
    )


# ---------------------------------------------------------------------------
# Iterator (exposed for ad-hoc reporting / debug)
# ---------------------------------------------------------------------------


def iter_holdings_for_instrument(
    conn: psycopg.Connection[tuple],
    *,
    instrument_id: int,
    limit: int = 1000,
) -> Iterator[dict[str, Any]]:
    """Yield the most recent holdings for one instrument."""
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            """
            SELECT accession_number, holder_name, holder_role,
                   shares, percent_of_class, as_of_date, fetched_at
            FROM def14a_beneficial_holdings
            WHERE instrument_id = %(iid)s
            ORDER BY as_of_date DESC NULLS LAST,
                     accession_number DESC,
                     shares DESC NULLS LAST
            LIMIT %(limit)s
            """,
            {"iid": instrument_id, "limit": limit},
        )
        for row in cur.fetchall():
            yield dict(row)
