"""Ownership observations + current refresh (#840 P1 Phase 1).

Two-layer ownership storage per the spec at
``docs/superpowers/specs/2026-05-04-ownership-full-decomposition-design.md``
(Phase 1, §Data model design):

- **Layer 1 — observations** (per-category, append-only, immutable):
  ``ownership_<category>_observations``. Every ingested filing fact
  lands here with the full provenance block. Source of truth for
  history queries. Partitioned by ``period_end`` quarterly.
- **Layer 2 — _current** (per-category, mutable, deterministic):
  ``ownership_<category>_current``. Rebuilt by
  ``refresh_<category>_current(instrument_id)`` under a per-instrument
  Postgres advisory lock so concurrent refreshes cannot race (Codex
  plan-review finding #3). Read by the rollup endpoint after #840.E.

Two-axis dedup model:
  1. ``source`` priority chain — form4 > form3 > 13d > 13g > def14a > 13f > nport > ncsr.
  2. ``ownership_nature`` enum — direct | indirect | beneficial | voting | economic.

Dedup is applied ONLY within compatible natures. Cohen's GME 13D/A
(beneficial 75M) and his Form 4 (direct 38M) BOTH render under the
new model.

This is sub-PR A — foundation + insiders only. Institutions (#840.B),
blockholders (#840.C), and treasury+def14a (#840.D) follow the same
pattern in subsequent sub-PRs.

JIT discipline (#1346)
----------------------

Every ``refresh_*_current`` helper opens with ``cur.execute("SET LOCAL
jit = off")`` as the first statement inside its ``with conn.transaction(),
conn.cursor() as cur:`` block. The partition-pruned MERGE plan compiles
~771 JIT functions for ~307 ms when ``jit_above_cost`` is crossed; the
actual query work is ~1 ms. 1.86× speedup verified at #1345.

Outer-transaction scope note: ``SET LOCAL`` is transaction-scoped, but
when a helper is invoked inside an existing ``with conn.transaction()``
block (e.g. callers under
``app/services/manifest_parsers/{sec_13f_hr,def14a,sec_n_port}.py``),
psycopg3's inner ``conn.transaction()`` becomes a SAVEPOINT, NOT a new
transaction. PG semantics: SET LOCAL changes inside a SAVEPOINT are
rolled back if the savepoint rolls back, but PERSIST to the outer
transaction if the savepoint commits. The leak is intentional and
benign here: outer-tx callers do not run JIT-amortising analytical
queries after the refresh helper returns (only further INSERTs / refresh
helpers, which themselves benefit from jit=off); the outer transaction
ends shortly afterwards and the connection-level GUC is unaffected.
Lint at ``scripts/check_jit_off_in_refresh_helpers.sh`` enforces the
``SET LOCAL`` literal at every helper-transaction entry.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Callable, Iterable, Iterator, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from typing import Any, Final, Literal, LiteralString, TypeGuard
from uuid import UUID

import psycopg
import psycopg.rows

from app.services.thirteen_f_capture import SEGMENTS_ON_CONFLICT_SQL, segments_jsonb

# Pinned to the SEC series identifier shape ``S0000xxxxx``. Used by
# the fund-observation write-side guard (Codex pre-impl review #2 +
# #8) and asserted by the ``ownership_funds_observations`` /
# ``sec_fund_series`` CHECK constraints — this regex is the
# application-side mirror so a guard violation surfaces as a clean
# ``ValueError`` instead of a Postgres CHECK error rolling the
# whole transaction.
_FUND_SERIES_ID_RE = re.compile(r"^S[0-9]{9}$")

# Sanity window for an ownership ``period_end`` before it reaches the
# partitioned observation tables (#1433). Mirrors the #1218 XBRL guard
# (``sec_fundamentals._PERIOD_MIN/_MAX``): EDGAR began 1993, so pre-1900
# has no filer use-case; the 2100 ceiling catches parser-bug junk (the
# year-6016 / pre-1900 shapes #1218 found in the wild) before it lands in
# the DEFAULT partition. Single source for both the 13F and N-PORT bulk
# ingesters. Half-open: ``[MIN, MAX)``.
OWNERSHIP_PERIOD_END_MIN: date = date(1900, 1, 1)
OWNERSHIP_PERIOD_END_MAX: date = date(2100, 1, 1)


def period_end_within_bounds(period_end: date | None) -> TypeGuard[date]:
    """True iff ``period_end`` is a non-NULL date in ``[1900, 2100)`` (#1433).

    A NULL or out-of-window ``period_end`` is malformed: the bulk ingesters
    skip the row rather than persist it into the DEFAULT partition where a
    year-6016 value would silently corrupt every period-bounded rollup.

    Declared as a ``TypeGuard[date]`` so a caller that bails on the False
    case (``if not period_end_within_bounds(pe): continue``) narrows ``pe``
    to a non-Optional ``date`` for the rest of the loop body.
    """
    if period_end is None:
        return False
    return OWNERSHIP_PERIOD_END_MIN <= period_end < OWNERSHIP_PERIOD_END_MAX


logger = logging.getLogger(__name__)


OwnershipNature = Literal["direct", "indirect", "beneficial", "voting", "economic"]
OwnershipSource = Literal[
    "form4", "form3", "13d", "13g", "def14a", "13f", "nport", "ncsr", "xbrl_dei", "10k_note", "finra_si", "derived"
]


# Source priority chain (lower = higher priority within same nature).
# Pinned here so a future sub-PR can't drift the chain across categories.
_SOURCE_PRIORITY: dict[OwnershipSource, int] = {
    "form4": 1,
    "form3": 2,
    "13d": 3,
    "13g": 3,
    "def14a": 4,
    "13f": 5,
    "nport": 6,
    "ncsr": 6,
    "xbrl_dei": 7,
    "10k_note": 8,
    "finra_si": 9,
    "derived": 10,
}


@dataclass(frozen=True)
class InsiderObservation:
    """Public dataclass mirroring one ``ownership_insiders_observations``
    row. Used by the round-trip helpers and tests; the writer takes
    discrete kwargs to keep the call site readable at the ingest
    boundary."""

    instrument_id: int
    holder_cik: str
    holder_name: str
    ownership_nature: OwnershipNature
    source: OwnershipSource
    source_document_id: str
    source_accession: str | None
    source_field: str | None
    source_url: str | None
    filed_at: datetime
    period_start: date | None
    period_end: date
    known_from: datetime
    known_to: datetime | None
    ingest_run_id: UUID
    shares: Decimal | None
    # #3227 item 2 — Table I line grain. Defaulted so existing constructions of
    # this dataclass (round-trip helpers, tests) are unchanged.
    security_title: str | None = None
    direct_indirect: str | None = None
    nature_of_ownership: str | None = None


# ---------------------------------------------------------------------------
# Insiders — record + refresh
# ---------------------------------------------------------------------------


def record_insider_observation(
    conn: psycopg.Connection[Any],
    *,
    instrument_id: int,
    holder_cik: str | None,
    holder_name: str,
    ownership_nature: OwnershipNature,
    source: OwnershipSource,
    source_document_id: str,
    source_accession: str | None,
    source_field: str | None,
    source_url: str | None,
    filed_at: datetime,
    period_start: date | None,
    period_end: date,
    ingest_run_id: UUID,
    shares: Decimal | None,
    security_title: str | None = None,
    direct_indirect: str | None = None,
    nature_of_ownership: str | None = None,
) -> None:
    """Append one observation. Idempotent on the natural key
    ``(instrument_id, holder_cik, ownership_nature, source, source_document_id, period_end)``
    via ON CONFLICT DO UPDATE — re-running an ingest on the same
    accession refreshes the row in place rather than appending a
    duplicate.

    The legacy ingester paths (insider_transactions, insider_initial_holdings)
    call this on every successful upsert so ``_current`` stays
    refreshable on demand. Backfill is the one-shot retro version of
    the same path (see ``scripts/backfill_840_insiders.py``).

    ``security_title`` / ``direct_indirect`` / ``nature_of_ownership`` are the
    #3227 Table I line-grain discriminators (Form 3 Instr. 5(b)(iii); Form 4 and
    5 Instr. 4(b)(iii)). They default to ``None`` so existing call sites are
    unchanged.

    ⚠ **Every current caller passes nothing, and that is a SCOPE decision rather
    than an impossibility.** The XML writers emit COLLAPSED groups — one
    observation row per ``(filer_cik, direct_indirect)``, so several Table I
    classes fold into one row — and ``ownership_observations_sync`` additionally
    groups transactions by filer name and iterates holdings with no ``ORDER BY``,
    leaving its conflict winner undefined. Those writers DO retain a selected
    line whose attributes are knowable; populating them belongs with #3227 item
    3, which is where the collapse is actually repaired. Writing one member's
    title onto a row that represents several would be the defect.

    ⚠ **``NULL`` here is overloaded and must not be read as "collapsed group".**
    It equally means a ``:NDT:`` row, a row written before the #3227 backfill, or
    a source cell that was genuinely empty. A consumer needing the distinction
    needs explicit grain metadata, not an inference from ``NULL``."""
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ownership_insiders_observations (
                instrument_id, holder_cik, holder_name, ownership_nature,
                source, source_document_id, source_accession, source_field, source_url,
                filed_at, period_start, period_end, ingest_run_id, shares,
                security_title, direct_indirect, nature_of_ownership
            ) VALUES (
                %(iid)s, %(cik)s, %(name)s, %(nature)s,
                %(source)s, %(doc_id)s, %(accession)s, %(field)s, %(url)s,
                %(filed_at)s, %(period_start)s, %(period_end)s, %(run_id)s, %(shares)s,
                %(security_title)s, %(direct_indirect)s, %(nature_of_ownership)s
            )
            ON CONFLICT (instrument_id, holder_identity_key, ownership_nature, source, source_document_id, period_end)
            DO UPDATE SET
                holder_name = EXCLUDED.holder_name,
                source_accession = EXCLUDED.source_accession,
                source_field = EXCLUDED.source_field,
                source_url = EXCLUDED.source_url,
                filed_at = EXCLUDED.filed_at,
                period_start = EXCLUDED.period_start,
                shares = EXCLUDED.shares,
                ingest_run_id = EXCLUDED.ingest_run_id,
                -- #3227 item 2 — COALESCE, NOT unconditional EXCLUDED, and the
                -- asymmetry with sec_insider_dataset_ingest's drain is
                -- deliberate. That writer always supplies the true source
                -- payload for the `:NDH:` row it is writing, so assigning
                -- EXCLUDED lets a source that clears a value clear ours. THIS
                -- writer supplies nothing for these three (see the docstring),
                -- so an unconditional assignment would be pure erase-risk with
                -- no upside: it could only ever blank evidence the DERA path or
                -- the #3227 backfill had written.
                --
                -- ⚠ Revisit with #3227 item 3. Once these callers DO pass real
                -- values, COALESCE becomes the wrong default for the same reason
                -- it is the right one now — it would pin a stale value that the
                -- source had legitimately cleared.
                security_title = COALESCE(EXCLUDED.security_title, ownership_insiders_observations.security_title),
                direct_indirect = COALESCE(EXCLUDED.direct_indirect, ownership_insiders_observations.direct_indirect),
                nature_of_ownership = COALESCE(
                    EXCLUDED.nature_of_ownership, ownership_insiders_observations.nature_of_ownership
                ),
                ingested_at = clock_timestamp()
            """,
            {
                "iid": instrument_id,
                "cik": holder_cik,
                "name": holder_name,
                "nature": ownership_nature,
                "source": source,
                "doc_id": source_document_id,
                "accession": source_accession,
                "field": source_field,
                "url": source_url,
                "filed_at": filed_at,
                "period_start": period_start,
                "period_end": period_end,
                "run_id": str(ingest_run_id),
                "shares": shares,
                "security_title": security_title,
                "direct_indirect": direct_indirect,
                "nature_of_ownership": nature_of_ownership,
            },
        )


# Dual-pipeline insider de-collision (#1805). The same Form 4/3 accession is written
# to ``ownership_insiders_observations`` by BOTH the XML manifest parser
# (bare-accession ``source_document_id``, Table-II ``direct``/``indirect``) AND the
# bulk SEC insider dataset (``:NDT:``/``:NDH:`` marker, relationship-relabelled
# nature). Because nature is in the DISTINCT-ON key the two survive as distinct
# ``_current`` rows — one stake stored twice. This filter relocates #1804 read-path
# fix B (``ownership_rollup._collect_canonical_holders_from_current``) to storage so
# ``_current`` carries one authoritative row set instead of leaving every reader to
# re-de-collide.
#
# CRITICAL: it filters the ``winners`` CTE — the post-DISTINCT-ON survivor set that
# IS the future ``_current`` — NOT the raw observations. Fix B keys on the rows that
# actually land in ``_current``; a pre-DISTINCT-ON filter on observations would also
# drop a ``:NDT:`` row whose plain sibling LOST its own ``ownership_nature`` slot to a
# newer filing (so the plain row is in observations but not ``_current``) — a row fix
# B keeps and the rollup counts, changing operator figures in BOTH directions (dev:
# JPM/PFE down, TM up). Mirrors fix B exactly (``holder_cik IS NOT DISTINCT FROM`` +
# same accession), so the removed set is provably identical to fix B's read-path drop
# (full-pop 3082 == 3082, symmetric diff 0). Source rule: prevention-log 1835 / #905 /
# Rule 13d-3. Used in both refresh functions after a CTE named ``winners`` exposing
# ``instrument_id, holder_cik, source_accession, source_document_id``.
# Spec: docs/specs/etl/2026-06-28-insider-dual-pipeline-decollision-refresh.md.
#
# #3227 — a second clause, storage-only (fix B has no counterpart, so the parity above covers the
# first clause alone). One Form 3 snapshot is sometimes on file under TWO accessions with the same
# ``period_end`` — a duplicate submission or a 3/A restating it (VFS ``0001185185-26-001269`` and
# ``0001193125-26-114080`` carry the same three lines). The XML winner then comes from one and the
# ``:NDH:`` winner from the other, so the same-accession clause misses the pair, and because the
# ``:NDH:`` nature is the relationship flag the two land on different keys and the rollup SUMs them
# (#905). The clause drops a ``:NDH:`` winner only when a plain ``form3`` winner for the same holder
# and ``period_end`` holds, in its own accession's ``insider_initial_holdings``, an IDENTICAL line —
# same title, D/I and shares — for EVERY live ``:NDH:`` line of the winner's accession under the
# winner's key, each line matched by the plain winner of the nature its own D/I maps to (so a
# snapshot with both D and I lines de-collides too — Codex ckpt-2). The winner's own line is in
# that set, so "no unmatched line" also means "at least one matched". And that plain winner must
# hold its whole D/I group's total in that accession — a line present in the accession is counted
# in the winner only then; where ``form3_observation_shares`` refused to sum (two classes, an
# equal amount) the winner is one line and nothing is dropped (Codex ckpt-2). Every line, not just the
# winner's own: ``INSIDER_HOLDING_LINE_SUM_LATERAL`` can make the winner carry the sum of all of
# them (Codex ckpt-2), and a partial match would drop the unmatched ones. That is the whole set
# restated, provably already counted by the XML winner; anything short of it is left alone.
# ``nature_of_ownership`` is deliberately NOT matched: the two VFS submissions word one line "By
# Vingroup" and "By Vingroup Joint Stock Company", and DERA and XML disagree on the nature of 18.5%
# of lines whose title, shares and D/I agree (#3227 item 2's cross-check).
_INSIDER_DUAL_PIPELINE_DECOLLISION: Final[str] = """
            WHERE NOT (
                w.source_document_id ~ ':(NDT|NDH):'
                AND EXISTS (
                    SELECT 1 FROM winners p
                     WHERE p.instrument_id = w.instrument_id
                       AND p.holder_cik IS NOT DISTINCT FROM w.holder_cik
                       AND p.source_accession = w.source_accession
                       AND p.source_document_id !~ ':(NDT|NDH):'
                )
            )
            AND NOT (
                w.source = 'form3'
                AND w.source_document_id ~ ':NDH:[0-9]+$'
                AND NOT EXISTS (
                    SELECT 1
                      FROM ownership_insiders_observations wl
                     WHERE wl.instrument_id       = w.instrument_id
                       AND wl.holder_identity_key = w.holder_identity_key
                       AND wl.ownership_nature    = w.ownership_nature
                       AND wl.source              = w.source
                       AND wl.period_end          = w.period_end
                       AND wl.known_to IS NULL
                       AND wl.source_document_id LIKE split_part(w.source_document_id, ':', 1) || ':NDH:%%'
                       AND NOT EXISTS (
                           SELECT 1
                             FROM winners p
                             JOIN insider_initial_holdings h
                               ON h.accession_number = p.source_accession
                              AND h.filer_cik IS NOT DISTINCT FROM p.holder_cik
                              AND NOT h.is_derivative
                              AND h.security_title  = wl.security_title
                              AND h.direct_indirect = wl.direct_indirect
                              AND h.shares          = wl.shares
                            WHERE p.instrument_id = w.instrument_id
                              AND p.holder_cik IS NOT DISTINCT FROM w.holder_cik
                              AND p.source = 'form3'
                              AND p.source_document_id !~ ':'
                              AND p.period_end = w.period_end
                              AND p.source_accession IS DISTINCT FROM w.source_accession
                              AND p.ownership_nature =
                                  CASE wl.direct_indirect WHEN 'I' THEN 'indirect' WHEN 'D' THEN 'direct' END
                              AND p.shares = (
                                  SELECT sum(g.shares)
                                    FROM insider_initial_holdings g
                                   WHERE g.accession_number = p.source_accession
                                     AND g.filer_cik IS NOT DISTINCT FROM p.holder_cik
                                     AND NOT g.is_derivative
                                     AND g.direct_indirect = wl.direct_indirect
                              )
                       )
                )
            )
"""

# Final ORDER BY keys of the insider winner set (#3146), shared by the single-instrument and
# batch projections so the two forms cannot diverge on tied rows (prevention-log: "DISTINCT ON
# / ROW_NUMBER without a UNIQUE final tie-break diverges between single-key and bulk plans").
#
# The problem it solves: when one filing reports several Table I lines for the same
# (holder_identity_key, ownership_nature) on the same date, every earlier key ties — same
# source, same period_end (= TRANS_DATE), same filed_at, same accession — so the balance that
# became "current" was decided by string order on a DERA surrogate key. 27,619 live keys.
#
# Source rule. Form 4 General Instruction 4(a)(i) fixes the TARGET: "Report total beneficial
# ownership following the reported transaction(s)" — i.e. the balance after ALL of the
# filing's transactions, not an intermediate line. It does NOT publish a line ORDER, and the
# DERA Insider Transactions readme §5.3 defines NONDERIV_TRANS_SK as a "surrogate key" with no
# ordinal column anywhere in NONDERIV_TRANS. So the order is fixed BY CONSTRUCTION: document
# order, which is what the XML path already uses (insider_transactions.py picks the greatest
# (txn_date, txn_row_num)), carried here by the SK. That the SK ascending IS document order is
# MEASURED, not assumed — `scripts/audit_3146_insider_line_order.py --order-rule`, which also
# runs a swapped-pair negative control so the check can fail.
#
# Three properties this shape is load-bearing on:
#   * keyed off ``source_document_id`` (a PK column, NOT NULL) rather than ``source_accession``
#     (nullable, and nothing constrains it to equal the doc-id prefix) — otherwise NULL
#     accessions sort last and cross-FILING winners move;
#   * the prefix key keeps cross-accession ordering exactly as it was, because accession
#     numbers are fixed-width and contain no ':' — the change is within-filing only;
#   * ':NDT:' ONLY. ':NDH:' rows are Form 3 / holdings lines — a simultaneous snapshot per
#     class and ownership form, not a sequence — and no ordinal has been established for
#     NONDERIV_HOLDING_SK. An XML row has no ':NDT:' segment, so the CASE yields NULL and DESC
#     (NULLS FIRST in Postgres) preserves today's XML-row-wins behaviour on a mixed tie;
#     NULLS LAST would hand the group to a DERA row the de-collision may then drop, deleting
#     the key outright via the MERGE's NOT MATCHED BY SOURCE prune.
# Spec: docs/proposals/ownership/2026-09-17-3146-insider-line-order.md
#
# ⚠ #3232 — THREE readers share this, not two. ``refresh_insiders_current``,
# ``refresh_insiders_current_batch`` and ``ownership_history._insiders_history`` (the
# operator's insider chart, ``GET /instruments/{symbol}/ownership-history``). The chart was
# left on the bare ``source_document_id ASC`` when #3146 landed, so for a year the projection
# and the chart could name different lines of the SAME filing — 693,492 of 2,616,746
# per-holder buckets, 680,027 of them a different share VALUE, over 3,748 instruments. Editing
# this constant now moves an operator-visible chart; re-run
# ``scripts/audit_3232_insider_history_line_order.py`` if you do.
#
# ⚠ PUBLIC name, deliberately (review NITPICK on PR #3233). It was ``_``-prefixed while it
# looked module-internal, but two #3146 scripts already imported it and #3232 made
# ``ownership_history`` a third consumer inside ``app/``. A leading underscore on a constant
# three modules depend on advertises the opposite of its real status — this is a shared
# contract, and renaming it says so.
#
# ⚠ ``LiteralString``, not ``str`` — psycopg3's injection guard is a TYPE, and interpolating a
# plain ``str`` into an f-string widens the whole query to ``str``, which pyright then rejects
# at every call site (#3232). Typing the constant for what it is keeps the guard intact for
# all three readers instead of pushing a ``cast`` into each one.
INSIDER_WINNER_ORDER_TAIL: Final[LiteralString] = """
                        split_part(source_document_id, ':', 1) ASC,
                        (CASE WHEN source_document_id ~ ':NDT:[0-9]+$'
                              THEN split_part(source_document_id, ':NDT:', 2)::numeric END) DESC,
                        source_document_id ASC
"""

# #3227 — an observation from an original Form 3/4 is NOT a candidate once a later amendment
# provably restates every one of its lines. ``AND``-fragment for a ``WHERE`` over an UNALIASED
# ``FROM ownership_insiders_observations``; it filters candidates BEFORE ``DISTINCT ON``, so on a key
# the amendment also reports the amendment's row wins. A key the amendment moved its lines OFF is
# the refreshers' ``_INSIDER_SUPERSEDED_KEY_DROP`` below.
#
# Why. A filing's ``_current`` keys are its D/I (XML) or its relationship flag (DERA ``:NDT:`` /
# ``:NDH:``). When an amendment moves a line to another key — RWT ``0001104659-26-109010``
# restates its original's one line (P 100,000 → 679,283) as ``D`` where the original said ``I``
# "by Trust" — the original's row and the amendment's row are both newest on their own key and the
# rollup SUMs them (#905): 1,358,566 rendered for a 679,283 holding. Same-key pairs were already
# right (``filed_at DESC`` lets the amendment win).
#
# Source rule. Form 4 General Instruction 9, and Form 3 General Instruction 8 word for word:
# an amendment that adds lines provides "each line being added"; one that amends lines provides
# "the complete line or lines being amended, as amended"; and "Do not repeat lines of transaction
# information that were disclosed in the original Form and are not being amended." So an
# amendment is PARTIAL by rule and does NOT supersede its original wholesale. A line it does carry
# is that line as amended; so when it carries a counterpart for EVERY original line, the original
# has no line left standing. But a line it carries may equally be an ADDED line (9(a) / 8(a)),
# which stands beside the original rather than replacing it, and the table does not say which.
# Line correspondence has no published key, so it is fixed BY CONSTRUCTION: the same document
# position (row number, Table I/II) carrying the same holding or transaction — security title,
# and for a Form 4 the transaction date, code and transacted shares; for a Form 3 the shares. A
# correction of D/I, nature, price or post-transaction balance keeps that identity; an added
# line is another transaction and does not (Codex ckpt-2: equal line COUNTS alone cannot tell an
# addition from a correction). Any other shape refuses: a corrected amount, code or date, and
# an amendment carrying fewer or more lines.
# Form 5 is out of scope: its amendment instruction is not cited here.
#
# A Form 4's XML observation is superseded only when its D/I has a transaction line in the
# original (a line with no D/I counts as ``D``, the writers' ``direct``). A holding-only
# observation (#3227, ``form4_holding_observations``) restates a holding line, which the
# transaction match above never compares and which the amendment need not repeat ("Do not repeat
# lines ... not being amended"). Without this, FUSE ``0001493152-26-001021``'s ``I`` holding
# (2,677,292) was excluded because its 4/A restated the ``D`` transaction, and
# ``_INSIDER_SUPERSEDED_KEY_DROP`` then deleted the key. DERA rows (``:`` in the id) keep the old
# rule: their nature is the relationship flag, not D/I.
#
# The link amendment → original is the filing's own ``<dateOfOriginalSubmission>``
# (``insider_filings.date_of_original_submission``) naming the original's SEC filing date, the
# same issuer, the same ``period_of_report`` and at least one shared reporting owner. The date
# names no accession, so when the owner filed another candidate base form for that period the
# link is ambiguous and refuses (Codex ckpt-2) — searched by issuer as well as instrument, since
# share-class siblings can carry different bookkeeping ``instrument_id`` values. The link itself
# stays on ``instrument_id`` (indexed); a sibling pair it misses refuses, which is today's
# behaviour (rare — counted in the prevention-log entry). And the
# outer row's holder must have a live observation from the amendment on this instrument, so the
# exclusion can only hand a holder from the original to its restatement, never leave it empty.
#
# The date is compared in a window, not for equality: no SEC filing date is stored, and
# ``sec_filing_manifest.filed_at`` is a date on most Form 3/4 rows but an acceptance time on some
# (count them with ``SELECT count(*) FILTER (WHERE (filed_at AT TIME ZONE 'UTC')::time <> '00:00')
# FROM sec_filing_manifest WHERE form IN ('3','4','3/A','4/A')``). An acceptance after 17:30 ET is dated
# the next business day, so the link accepts ``dateOfOriginalSubmission`` from the original's ET
# date to 3 days later (a Friday-evening acceptance dated Monday), and the ambiguity search
# mirrors that window so it sees every candidate the link could take (Codex ckpt-2).
#
# ⚠ Reach is the accessions both of whose XML we parsed (``insider_filings`` + the line tables);
# a DERA-only original or amendment never matches, so it keeps today's behaviour. An amendment
# of an amendment is out of scope (``document_type`` must be the base form + ``/A``).
#
# ⚠ ``OFFSET 0`` is load-bearing: it stops the planner pulling the ``NOT EXISTS`` up into an
# anti-join, which evaluated supersession for every Form 3/4 on file on EVERY refresh (MSFT
# 0.29s → 1.55s). Kept as a correlated subplan it is index lookups on the row's own accession.
#
# ⚠ THREE readers share this, like ``INSIDER_WINNER_ORDER_TAIL`` (#3232): both ``_current``
# refreshers and ``ownership_history._insiders_history``. The refreshers also apply
# ``_INSIDER_SUPERSEDED_KEY_DROP`` below. Re-derive the population with
#   PYTHONPATH=. uv run python -m scripts.ab_3227_amendment_restatement
INSIDER_SUPERSEDED_BY_AMENDMENT_FILTER: Final[LiteralString] = """
                  AND NOT EXISTS (
                      SELECT 1
                        FROM insider_filings o
                        JOIN sec_filing_manifest om ON om.accession_number = o.accession_number
                       WHERE o.accession_number = ownership_insiders_observations.source_accession
                         AND o.document_type IN ('3', '4')
                         AND NOT o.is_tombstone
                         AND EXISTS (
                             SELECT 1
                               FROM insider_filings a
                              WHERE a.instrument_id     = o.instrument_id
                                AND a.period_of_report  = o.period_of_report
                                AND a.document_type     = o.document_type || '/A'
                                AND a.date_of_original_submission
                                    BETWEEN (om.filed_at AT TIME ZONE 'America/New_York')::date
                                        AND (om.filed_at AT TIME ZONE 'America/New_York')::date + 3
                                AND NOT a.is_tombstone
                                AND EXISTS (
                                    SELECT 1
                                      FROM insider_filers fa
                                      JOIN insider_filers fo ON fo.filer_cik = fa.filer_cik
                                     WHERE fa.accession_number = a.accession_number
                                       AND fo.accession_number = o.accession_number
                                )
                                AND NOT EXISTS (
                                    SELECT 1
                                      FROM insider_filings o2
                                      JOIN sec_filing_manifest om2 ON om2.accession_number = o2.accession_number
                                      JOIN insider_filers f2 ON f2.accession_number = o2.accession_number
                                      JOIN insider_filers fa2
                                        ON fa2.accession_number = a.accession_number
                                       AND fa2.filer_cik = f2.filer_cik
                                     WHERE (o2.issuer_cik = o.issuer_cik OR o2.instrument_id = o.instrument_id)
                                       AND o2.period_of_report = o.period_of_report
                                       AND o2.document_type    = o.document_type
                                       AND o2.accession_number <> o.accession_number
                                       AND (om2.filed_at AT TIME ZONE 'America/New_York')::date
                                           BETWEEN a.date_of_original_submission - 3 AND a.date_of_original_submission
                                )
                                AND EXISTS (
                                    SELECT 1
                                      FROM ownership_insiders_observations ao
                                     WHERE ao.instrument_id       = ownership_insiders_observations.instrument_id
                                       AND ao.holder_identity_key = ownership_insiders_observations.holder_identity_key
                                       AND ao.source_accession    = a.accession_number
                                       AND ao.known_to IS NULL
                                )
                                AND CASE WHEN o.document_type = '3' THEN
                                        (SELECT count(*) FROM insider_initial_holdings h
                                          WHERE h.accession_number = o.accession_number) > 0
                                    AND (SELECT count(*) FROM insider_initial_holdings h
                                          WHERE h.accession_number = o.accession_number)
                                      = (SELECT count(*) FROM insider_initial_holdings h
                                          WHERE h.accession_number = a.accession_number)
                                    AND NOT EXISTS (
                                        SELECT 1 FROM insider_initial_holdings h
                                         WHERE h.accession_number = o.accession_number
                                           AND NOT EXISTS (
                                               SELECT 1 FROM insider_initial_holdings g
                                                WHERE g.accession_number = a.accession_number
                                                  AND g.row_num        = h.row_num
                                                  AND g.is_derivative  = h.is_derivative
                                                  AND g.security_title IS NOT DISTINCT FROM h.security_title
                                                  AND g.shares         IS NOT DISTINCT FROM h.shares
                                           )
                                    )
                                ELSE
                                        (SELECT count(*) FROM insider_transactions t
                                          WHERE t.accession_number = o.accession_number) > 0
                                    AND (SELECT count(*) FROM insider_transactions t
                                          WHERE t.accession_number = o.accession_number)
                                      = (SELECT count(*) FROM insider_transactions t
                                          WHERE t.accession_number = a.accession_number)
                                    AND NOT EXISTS (
                                        SELECT 1 FROM insider_transactions t
                                         WHERE t.accession_number = o.accession_number
                                           AND NOT EXISTS (
                                               SELECT 1 FROM insider_transactions u
                                                WHERE u.accession_number = a.accession_number
                                                  AND u.txn_row_num    = t.txn_row_num
                                                  AND u.is_derivative  = t.is_derivative
                                                  AND u.security_title IS NOT DISTINCT FROM t.security_title
                                                  AND u.txn_date       IS NOT DISTINCT FROM t.txn_date
                                                  AND u.txn_code       IS NOT DISTINCT FROM t.txn_code
                                                  AND u.shares         IS NOT DISTINCT FROM t.shares
                                           )
                                    )
                                    AND (
                                        ownership_insiders_observations.source_document_id ~ ':'
                                        OR EXISTS (
                                            SELECT 1 FROM insider_transactions t
                                             WHERE t.accession_number = o.accession_number
                                               AND NOT t.is_derivative
                                               AND (CASE WHEN t.direct_indirect = 'I' THEN 'indirect'
                                                         ELSE 'direct' END)
                                                   = ownership_insiders_observations.ownership_nature
                                        )
                                    )
                                END
                             OFFSET 0
                         )
                      OFFSET 0
                  )
"""

# #3227 — companion to ``INSIDER_SUPERSEDED_BY_AMENDMENT_FILTER`` for the two ``_current``
# refreshers: drop a winner that won only because a superseded observation on its key was
# excluded. ``AND``-fragment appended after ``_INSIDER_DUAL_PIPELINE_DECOLLISION`` (winner alias
# ``w``).
#
# Why. Excluding the original before ``DISTINCT ON`` hands a key the amendment also reports to the
# amendment, which is what same-key pairs need (an amendment filed the same day as its original
# used to lose the accession-order tie). But on a key the amendment moved its lines OFF, the key
# fell back to an older filing's value that the original had already superseded. RWT's
# ``indirect`` went to April's 579,283 beside the 4/A's ``direct`` 679,283, the same holding
# 100,000 shares later; TE's ``beneficial`` (a DERA
# relationship key, which a 4/A not yet in the dataset cannot refill) went to a stale 48,877,960.
# The original was the newest word on that key, and its every line now stands on other keys as
# amended; nothing newer re-establishes the old value, so the key goes.
#
# "Outranked" mirrors the winner ORDER BY for the two sources a superseded row can carry:
# ``form4`` before ``form3``, then ``period_end``, then ``filed_at``. Strictly: an amendment
# that ties its original on both dates stays. And the superseded row must have been FILED after
# the winner: a winner filed later is newer evidence, and that is what the amendment itself is.
# It guards an amendment row that ranks below its own original on one key — a DERA ``:NDT:``
# ``period_end`` is the line's transaction date, so the two pipelines' dates can differ. It
# changed no key on the 2026-10-17 population; it is there so the rule cannot drop a restatement.
#
# The clause does NOT re-run the filter, and needs not: ``w`` is the top candidate of its key
# among the live rows the filter kept, so a live ``form3``/``form4`` row of that key that outranks
# it can only be one the filter excluded. (Re-running it per winner took the A/B past 5× its
# runtime.) A row
# with a NULL ``period_end`` or ``filed_at`` compares NULL and never drops a key.
_INSIDER_SUPERSEDED_KEY_DROP: Final[LiteralString] = """
            AND NOT EXISTS (
                SELECT 1
                  FROM ownership_insiders_observations s
                 WHERE s.instrument_id       = w.instrument_id
                   AND s.holder_identity_key = w.holder_identity_key
                   AND s.ownership_nature    = w.ownership_nature
                   AND s.known_to IS NULL
                   AND s.source IN ('form3', 'form4')
                   AND (
                       (CASE s.source WHEN 'form4' THEN 1 ELSE 2 END)
                           < (CASE w.source WHEN 'form4' THEN 1 WHEN 'form3' THEN 2 ELSE 10 END)
                       OR (s.source = w.source AND (s.period_end, s.filed_at) > (w.period_end, w.filed_at))
                   )
                   AND s.filed_at > w.filed_at
            )
"""


def insider_entity_key(expr: LiteralString) -> LiteralString:
    """SQL that reduces a Table I "Nature of Indirect Ownership" text to the entity it names.

    Lower-cased, a leading "by" / "held by" / "held through" / "directly held by" dropped, and
    everything but letters and digits removed: "by Mini Investment Limited" and "Held by MINI
    Investment Limited." are one key. An empty result means no name, and the caller treats it as
    unnamed. ``expr`` is a fixed column expression or a ``%s`` placeholder, never user text."""
    return (
        "regexp_replace(lower(regexp_replace(btrim("
        + expr
        + "), '^((directly|indirectly)[[:space:]]+)?(held[[:space:]]+)?(by|through)[[:space:]]+', '', 'i')),"
        " '[^a-z0-9]', '', 'g')"
    )


# #3981 — an earlier I-marked ``:NDH:`` line is dropped from the ``direct`` key once the same holder
# has a LATER ``indirect`` total that names its entity. ``AND``-fragment appended after
# ``_INSIDER_SUPERSEDED_KEY_DROP`` in both refreshers (winner alias ``w``, CTE ``winners``).
#
# Why. A ``:NDH:`` line sits on the holder's relationship key (``direct`` for an officer or
# director), not on its own D/I (sec-edgar skill §2.3). With an ``indirect`` row on file the line sum
# refuses (``INSIDER_HOLDING_LINE_SUM_LATERAL``'s last guard), so one I line wins ``direct``, and the
# rollup ADDS ``direct`` + ``indirect`` (#905). MNSO's founder: the Form 3 line "by Mini Investment
# Limited" (314,290,482) stood beside the Form 4 indirect total (791,641,061) that already holds it —
# 1,105,931,543, 89% of shares outstanding. The same-accession de-collision cannot see it: the Form
# 3's own XML ``indirect`` row lost its key to the Form 4.
#
# Source rule. Forms 3/4/5 Instr. 4(b)(iii) / 5(b)(iii): each form of indirect ownership is its own
# line, and column 5 names it ("by ..."). Form 4 Instr. 4(a)(i): the balance column is the total
# holding of the class AFTER the filing. So a later filing that reports a line "by X" reports X's
# whole current holding, and the earlier line for X is superseded. A vehicle the later filing does not
# name is not in its figures, so the earlier line is a separate holding and stays.
#
# Why the key is not changed to D/I instead. ``_current`` holds one row per (holder, nature); an I
# line moved to ``indirect`` would lose to ANY Form 4 indirect row on source priority, an older one
# included, so a separate vehicle could never be kept. And it would move the ``beneficial`` rows the
# deemed-chain test reads. The clause reads the line's own ``direct_indirect`` instead.
#
# Every condition holds or the line stays:
#   * the winner is a ``:NDH:`` line on the ``direct`` key and is itself I. ``beneficial`` is MAXed
#     against the additive sum, never added, so it cannot double-count;
#   * no line of its accession under its key is anything but I: the key carries the holder's D line
#     too, and dropping it would lose that;
#   * the holder has an XML ``indirect`` winner (bare accession, Table I D/I) filed LATER;
#   * that winner's filing has a non-derivative I line for the same filer whose entity key
#     (:func:`insider_entity_key`) equals the line's. The line's name is read from the XML line of
#     its own accession with the same title, D/I and shares where there is one — DERA's
#     ``NATURE_OF_OWNERSHIP`` is positionally compacted (see ``INSIDER_HOLDING_LINE_SUM_LATERAL``) —
#     else from the row's own column. Every such name must match, and a blank name never does.
# Re-derive the population with
#   PYTHONPATH=. uv run python -m scripts.ab_3981_superseded_indirect_line
_INSIDER_SUPERSEDED_INDIRECT_LINE_DROP: Final[LiteralString] = (
    """
            AND NOT (
                w.ownership_nature = 'direct'
                AND w.source_document_id ~ ':NDH:[0-9]+$'
                AND NOT EXISTS (
                    SELECT 1
                      FROM ownership_insiders_observations d
                     WHERE d.instrument_id       = w.instrument_id
                       AND d.holder_identity_key = w.holder_identity_key
                       AND d.ownership_nature    = w.ownership_nature
                       AND d.known_to IS NULL
                       AND d.source_document_id LIKE split_part(w.source_document_id, ':', 1) || ':NDH:%%'
                       AND d.direct_indirect IS DISTINCT FROM 'I'
                )
                AND EXISTS (
                    SELECT 1
                      FROM ownership_insiders_observations wl
                      JOIN winners p
                        ON p.instrument_id       = wl.instrument_id
                       AND p.holder_identity_key = wl.holder_identity_key
                       AND p.ownership_nature    = 'indirect'
                       AND p.source_document_id !~ ':'
                       AND p.filed_at > w.filed_at
                     CROSS JOIN LATERAL (
                        SELECT COALESCE(
                            (SELECT array_agg(h.nature_of_ownership)
                               FROM (SELECT accession_number, filer_cik, is_derivative, direct_indirect,
                                            security_title, shares, nature_of_ownership
                                       FROM insider_initial_holdings
                                     UNION ALL
                                     SELECT accession_number, filer_cik, is_derivative, direct_indirect,
                                            security_title, shares, nature_of_ownership
                                       FROM insider_form4_holdings) h
                              WHERE h.accession_number = w.source_accession
                                AND h.filer_cik IS NOT DISTINCT FROM w.holder_cik
                                AND NOT h.is_derivative
                                AND h.direct_indirect = 'I'
                                AND h.security_title = wl.security_title
                                AND h.shares = wl.shares),
                            ARRAY[wl.nature_of_ownership]
                        ) AS names
                     ) ln
                     WHERE wl.instrument_id       = w.instrument_id
                       AND wl.holder_identity_key = w.holder_identity_key
                       AND wl.ownership_nature    = w.ownership_nature
                       AND wl.source_document_id  = w.source_document_id
                       AND wl.known_to IS NULL
                       AND wl.direct_indirect = 'I'
                       AND NOT EXISTS (
                           SELECT 1
                             FROM unnest(ln.names) AS nm(name)
                            WHERE COALESCE("""
    + insider_entity_key("nm.name")
    + """, '') = ''
                               OR NOT EXISTS (
                                   SELECT 1
                                     FROM (SELECT accession_number, filer_cik, is_derivative, direct_indirect,
                                                  nature_of_ownership
                                             FROM insider_transactions
                                           UNION ALL
                                           SELECT accession_number, filer_cik, is_derivative, direct_indirect,
                                                  nature_of_ownership
                                             FROM insider_form4_holdings
                                           UNION ALL
                                           SELECT accession_number, filer_cik, is_derivative, direct_indirect,
                                                  nature_of_ownership
                                             FROM insider_initial_holdings) l
                                    WHERE l.accession_number = p.source_accession
                                      AND l.filer_cik IS NOT DISTINCT FROM p.holder_cik
                                      AND NOT l.is_derivative
                                      AND l.direct_indirect = 'I'
                                      AND """
    + insider_entity_key("l.nature_of_ownership")
    + " = "
    + insider_entity_key("nm.name")
    + """
                               )
                       )
                )
            )
"""
)

# #3227 item 3a — a winning ``:NDH:`` (holdings) line is replaced by the SUM of its
# accession's Table I lines for that owner, when those lines are separate Table I lines of ONE
# class (not proof they never nest: an unequal line that includes another still sums, the
# accepted #3889 residual). ``LEFT JOIN LATERAL`` fragment; the caller aliases the winner row ``w`` (exposing
# ``instrument_id, holder_identity_key, ownership_nature, source, period_end,
# source_document_id``) and selects ``COALESCE(ls.line_sum, w.shares)``.
#
# Why. On a ``:NDH:`` row ``ownership_nature`` is the DERA relationship flag, not the line's D/I
# (sec-edgar skill §2.3), so every Table I line an owner reports on one accession lands on ONE
# ``_current`` key and DISTINCT ON kept one of them — MNSO's founder rendered 314,290,482 of
# the 789,541,061 his five holding vehicles report.
#
# Source rule. Form 3 General Instruction 5(b)(iii), and Forms 4/5 Instruction 4(b)(iii) to the
# same effect: "Report securities beneficially owned directly on a separate line from those
# beneficially owned indirectly. Report different forms of indirect ownership on separate
# lines." Table I's header: "Report on a separate line for each class of securities". So one
# person's holding of ONE class is the sum of that class's lines — the #905 rule (direct +
# indirect are distinct Section-16 holdings and SUM) applied at the line grain.
#
# Every condition is load-bearing; failing any one keeps the winner line's own value (the
# pre-#3227 behaviour), never a partial sum:
#   * >1 line — otherwise there is nothing to sum;
#   * every line carries non-negative shares, a non-blank title and a D/I — an unknown line
#     cannot be proved distinct;
#   * ONE ``security_title``, or several naming one class — lines of different classes never sum
#     (CNH's common + special voting shares; ADS vs ordinary). Form 3 Instr. 4(b) / Form 4
#     Instr. 3(b): "The title of the security should clearly identify the class". The class is
#     ``form4_title_class`` (#3889's frozen whitelist), computed in Python and joined in from
#     ``%(ndh_title)s`` / ``%(ndh_class)s`` (:func:`insider_ndh_title_class_params`) so the rule
#     has ONE copy; a title with no class has no row there and refuses. This is
#     ``form4_title_match``: one distinct title is equality, otherwise every line has a class and
#     all share it (#3227 Form 3 multi-title, spec ``2026-10-19-3227-form3-multi-title.md``);
#   * no two lines carry the same amount. Form 3 Instr. 5(b)(iv) lets an indirect line report
#     the entity's ENTIRE holding, so one block can legitimately appear twice — YPF's
#     ``0000903423-08-000197`` reports the same 58,603,606 ADSs once ``D`` and once ``I``
#     ("indirectly owned by shareholders of Petersen Energia"), and a sum would double it.
#     Equal amounts are the restatement shape the table alone cannot tell from two genuinely
#     equal holdings, so they refuse (a nested unequal line is not detected: the accepted
#     #3889 residual), fixed BY CONSTRUCTION — no
#     published rule separates them. The cost is real and accepted: LYEL's two ARCH funds
#     hold equal blocks and stay on today's single-line value;
#   * ONE reporting owner among the accession's ``:NDH:`` rows on this instrument — on a joint
#     filing ``<nonDerivativeTable>`` names no holder (TACO precedent, prevention-log), and the
#     owner fan-out writes every line against every co-filer, so a sum there would credit each
#     co-filer with the whole block. Holdings are written per ACCESSION (the ingest skips an
#     accession with transactions whole, never some of its lines), so a stored ``:NDH:``
#     accession carries all of its owners and lines;
#   * NOT a ``direct``-labelled winner whose holder has a live ``indirect`` observation here. A
#     ``:NDH:`` nature is ``direct`` or ``beneficial`` (the relationship flag), so the total
#     contains the owner's I lines while still reading ``direct`` — and the rollup SUMs
#     ``direct`` + ``indirect`` (#905, ``ownership_rollup._source_rows_and_total``), which would
#     count those indirect holdings twice against an XML ``indirect`` row from another filing
#     (Codex ckpt-1 on #3227). A ``beneficial`` winner is MAXed
#     against the additive sum there, so it needs no such guard.
# ``nature_of_ownership`` is deliberately NOT a condition (#3227, 2026-10-17). It used to be: the
# lines had to be pairwise distinct on ``(title, D/I, nature)``. Two reasons it went:
#   * the rule does not ask for it. Instr. 4(b)(iii) / 5(b)(iii) requires separate lines for
#     different forms; nothing in it limits a form to one line, and Form 4 Instr. 4(a)(i) asks for
#     "total beneficial ownership ... for each class", which is every line of the class. Two
#     unequal ``D`` lines (ASTE ``0001140361-18-001899``: 1,409 + 2,429) or two "By Trust" lines
#     (``0001209191-22-029116``: 350 + 50, by EDGAR) are read as two holdings. The restatement
#     shape the test was guarding is an EQUAL block (Instr. 4(b)(iv)), which the amount test refuses;
#   * on these rows the DERA column is not reliably the filing's. ``NONDERIV_HOLDING.NATURE_OF_OWNERSHIP``
#     is positionally COMPACTED: when a line has no ``<natureOfOwnership>`` element, the next
#     line's nature moves up onto it and the last line goes blank. MSBI ``0001466026-26-000008``
#     on EDGAR is ``D`` (none), ``I`` Red Bird, ``I`` Summit, ``I`` J.M. Schultz; DERA has ``D`` Red
#     Bird, ..., ``I`` blank. Over Form 3 accessions whose lines align with our XML parse, every
#     nature disagreement is exactly this (2026-10-17: 3,787 of 38,299). So a nature test here
#     decided eligibility on a shifted column; on the one-class ``_current`` groups whose answer
#     depended on where the blanks sit, EDGAR says it was wrong on 35 of 49. Re-derive both with
#       PYTHONPATH=. uv run python -m scripts.audit_3227_dera_nature_compaction --edgar
# The winner's provenance is unchanged: ``source_document_id`` still names one line of the
# accession, and ``shares`` becomes that accession's single-class total for the owner.
#
# ⚠ THREE readers share this, like ``INSIDER_WINNER_ORDER_TAIL`` (#3232): both ``_current``
# refreshers and ``ownership_history._insiders_history``, so the chart and the projection cannot
# disagree about the same filing. Re-derive the population with
#   PYTHONPATH=. uv run python -m scripts.census_3227_insider_holding_line_collapse
INSIDER_HOLDING_LINE_SUM_LATERAL: Final[LiteralString] = """
                LEFT JOIN LATERAL (
                    SELECT sum(o.shares) AS line_sum
                      FROM ownership_insiders_observations o
                      LEFT JOIN unnest(%(ndh_title)s::text[], %(ndh_class)s::text[]) AS tc(title, class_key)
                        ON tc.title = o.security_title
                     WHERE w.source_document_id ~ ':NDH:[0-9]+$'
                       AND o.instrument_id       = w.instrument_id
                       AND o.holder_identity_key = w.holder_identity_key
                       AND o.ownership_nature    = w.ownership_nature
                       AND o.source              = w.source
                       AND o.period_end          = w.period_end
                       AND o.known_to IS NULL
                       AND o.source_document_id LIKE split_part(w.source_document_id, ':', 1) || ':NDH:%%'
                    HAVING count(*) > 1
                       AND count(o.shares)          = count(*)
                       AND count(o.security_title)  = count(*)
                       AND count(o.direct_indirect) = count(*)
                       AND min(o.shares) >= 0
                       AND min(length(btrim(o.security_title))) > 0
                       AND (count(DISTINCT o.security_title) = 1
                            OR (count(tc.class_key) = count(*) AND count(DISTINCT tc.class_key) = 1))
                       AND count(DISTINCT o.shares) = count(*)
                       AND NOT EXISTS (
                           SELECT 1
                             FROM ownership_insiders_observations x
                            WHERE x.instrument_id = w.instrument_id
                              AND x.known_to IS NULL
                              AND x.source_document_id LIKE split_part(w.source_document_id, ':', 1) || ':NDH:%%'
                              AND x.holder_identity_key <> w.holder_identity_key
                       )
                       AND NOT (
                           w.ownership_nature = 'direct'
                           AND EXISTS (
                               SELECT 1
                                 FROM ownership_insiders_observations y
                                WHERE y.instrument_id       = w.instrument_id
                                  AND y.holder_identity_key = w.holder_identity_key
                                  AND y.ownership_nature    = 'indirect'
                                  AND y.known_to IS NULL
                           )
                       )
                ) ls ON TRUE
"""


def insider_ndh_title_class_params(
    conn: psycopg.Connection[Any], instrument_ids: Sequence[int]
) -> dict[str, list[str]]:
    """``INSIDER_HOLDING_LINE_SUM_LATERAL``'s ``ndh_title`` / ``ndh_class`` parameters.

    Every distinct live ``:NDH:`` title on ``instrument_ids`` that has a ``form4_title_class``,
    paired with that class's words joined by a space (no class word contains one, so two classes
    never join to the same string). Titles are distinct, so the lateral's join cannot fan out."""
    # Deferred: ``insider_transactions`` imports this module.
    from app.services.insider_transactions import form4_title_class

    with conn.cursor(row_factory=psycopg.rows.tuple_row) as cur:
        cur.execute(
            """
            SELECT DISTINCT security_title
              FROM ownership_insiders_observations
             WHERE instrument_id = ANY(%(ids)s::bigint[])
               AND known_to IS NULL
               AND source_document_id ~ ':NDH:'
               AND security_title IS NOT NULL
            """,
            {"ids": list(instrument_ids)},
        )
        titles = [str(t) for (t,) in cur.fetchall()]
    pairs = [(t, " ".join(k)) for t in titles if (k := form4_title_class(t)) is not None]
    return {"ndh_title": [t for t, _ in pairs], "ndh_class": [c for _, c in pairs]}


# Column list of the winner row with ``shares`` replaced by the #3227 line sum. Shared by both
# ``_current`` refreshers so the MERGE source shape cannot drift between them.
_INSIDER_WINNER_COLUMNS_WITH_LINE_SUM: Final[LiteralString] = """
                w.instrument_id, w.holder_cik, w.holder_name, w.holder_identity_key,
                w.ownership_nature, w.source, w.source_document_id, w.source_accession,
                w.source_url, w.filed_at, w.period_start, w.period_end,
                COALESCE(ls.line_sum, w.shares) AS shares
"""


def refresh_insiders_current(
    conn: psycopg.Connection[Any],
    *,
    instrument_id: int,
) -> int:
    """Diff-aware MERGE reconciler for ``ownership_insiders_current``.

    Spec: docs/superpowers/specs/2026-05-21-pr12-ownership-current-writer-merge.md §4.

    UPDATE only when business cols IS DISTINCT FROM the new set; INSERT
    new rows; DELETE rows that fall out of the latest set (NOT MATCHED
    BY SOURCE scope-clamped to this instrument). ``refreshed_at`` is
    advanced on the UPDATE path only; the operator-visible drift
    watermark for repair-sweep lives in ``ownership_refresh_state``
    (§3.3 — separates write-side dead-tuple budget from watermark
    semantics so no-op refreshes do not trigger forever-loops in
    the repair sweep).

    Source-priority CASE chain preserved verbatim from the prior
    DELETE+INSERT implementation (Codex 1b HIGH-1: ``holder_identity_key``
    is a schema-generated PK column — appears in ON clause + INSERT col
    list + DISTINCT ON, but NEVER in diff tuple or UPDATE SET).

    Watermark captured pre-MERGE in a Python var so the state UPSERT
    cannot advance past observations the MERGE did not see (Codex 1b
    HIGH-2 race fix)."""
    with conn.transaction(), conn.cursor() as cur:
        cur.execute("SET LOCAL jit = off")  # #1346 — partition-pruned MERGE too small for JIT; 1.86× verified #1345
        cur.execute(
            """
            SELECT pg_advisory_xact_lock(
                (hashtextextended('refresh_insiders_current', 0) # %s::bigint)
            )
            """,
            (instrument_id,),
        )
        cur.execute(
            "SELECT MAX(ingested_at) FROM ownership_insiders_observations WHERE instrument_id = %s",
            (instrument_id,),
        )
        wm_row = cur.fetchone()
        watermark = wm_row[0] if wm_row else None
        cur.execute(
            f"""
            MERGE INTO ownership_insiders_current AS tgt
            USING (
                WITH winners AS (
                    SELECT DISTINCT ON (holder_identity_key, ownership_nature)
                        instrument_id, holder_cik, holder_name, holder_identity_key,
                        ownership_nature, source, source_document_id, source_accession,
                        source_url, filed_at, period_start, period_end, shares
                    FROM ownership_insiders_observations
                    WHERE instrument_id = %(iid)s AND known_to IS NULL
                    {INSIDER_SUPERSEDED_BY_AMENDMENT_FILTER}
                    ORDER BY
                        holder_identity_key,
                        ownership_nature,
                        CASE source
                            WHEN 'form4'    THEN 1
                            WHEN 'form3'    THEN 2
                            WHEN '13d'      THEN 3
                            WHEN '13g'      THEN 3
                            WHEN 'def14a'   THEN 4
                            WHEN '13f'      THEN 5
                            WHEN 'nport'    THEN 6
                            WHEN 'ncsr'     THEN 6
                            WHEN 'xbrl_dei' THEN 7
                            WHEN '10k_note' THEN 8
                            WHEN 'finra_si' THEN 9
                            ELSE 10
                        END ASC,
                        period_end DESC,
                        filed_at DESC,
                        source ASC,
                        {INSIDER_WINNER_ORDER_TAIL}
                )
                SELECT {_INSIDER_WINNER_COLUMNS_WITH_LINE_SUM}
                  FROM winners w
                {INSIDER_HOLDING_LINE_SUM_LATERAL}
                {_INSIDER_DUAL_PIPELINE_DECOLLISION}
                {_INSIDER_SUPERSEDED_KEY_DROP}
                {_INSIDER_SUPERSEDED_INDIRECT_LINE_DROP}
            ) AS src
            ON tgt.instrument_id = %(iid)s
               AND tgt.holder_identity_key = src.holder_identity_key
               AND tgt.ownership_nature = src.ownership_nature
            WHEN MATCHED AND (
                tgt.holder_cik, tgt.holder_name,
                tgt.source, tgt.source_document_id, tgt.source_accession, tgt.source_url,
                tgt.filed_at, tgt.period_start, tgt.period_end,
                tgt.shares
            ) IS DISTINCT FROM (
                src.holder_cik, src.holder_name,
                src.source, src.source_document_id, src.source_accession, src.source_url,
                src.filed_at, src.period_start, src.period_end,
                src.shares
            ) THEN UPDATE SET
                holder_cik         = src.holder_cik,
                holder_name        = src.holder_name,
                source             = src.source,
                source_document_id = src.source_document_id,
                source_accession   = src.source_accession,
                source_url         = src.source_url,
                filed_at           = src.filed_at,
                period_start       = src.period_start,
                period_end         = src.period_end,
                shares             = src.shares,
                refreshed_at       = now()
            WHEN NOT MATCHED BY TARGET THEN INSERT (
                instrument_id, holder_cik, holder_name, holder_identity_key,
                ownership_nature, source, source_document_id, source_accession,
                source_url, filed_at, period_start, period_end, shares
            ) VALUES (
                src.instrument_id, src.holder_cik, src.holder_name, src.holder_identity_key,
                src.ownership_nature, src.source, src.source_document_id, src.source_accession,
                src.source_url, src.filed_at, src.period_start, src.period_end, src.shares
            )
            WHEN NOT MATCHED BY SOURCE AND tgt.instrument_id = %(iid)s THEN DELETE
            """,
            {"iid": instrument_id, **insider_ndh_title_class_params(conn, [instrument_id])},
        )
        cur.execute(
            """
            INSERT INTO ownership_refresh_state (
                instrument_id, category,
                last_drained_observations_max_ingested_at, last_refresh_attempted_at
            ) VALUES (%(iid)s, 'insiders', %(watermark)s, now())
            ON CONFLICT (instrument_id, category) DO UPDATE SET
                last_drained_observations_max_ingested_at = EXCLUDED.last_drained_observations_max_ingested_at,
                last_refresh_attempted_at = EXCLUDED.last_refresh_attempted_at
            """,
            {"iid": instrument_id, "watermark": watermark},
        )
        cur.execute(
            "SELECT COUNT(*) FROM ownership_insiders_current WHERE instrument_id = %s",
            (instrument_id,),
        )
        row = cur.fetchone()
        return int(row[0]) if row else 0


def tombstone_non_sibling_insider_observations(
    conn: psycopg.Connection[Any],
    *,
    source_accession: str,
    sibling_instrument_ids: list[int],
) -> list[int]:
    """#828 PR-1 — soft-delete an accession's insider observations on
    instruments OUTSIDE the issuer's sibling set.

    Called from the insider apply chokepoints when writer routing detects an
    owner-stream mislink and the accession already carries live observation
    rows on the wrong (owner) instrument — legacy pre-#1117 fan-out rows, or
    a rewash of a historically-mislinked accession. Tombstone via
    ``known_to`` (I6 — never hard-delete observations); the caller must run
    ``refresh_insiders_current`` for every returned instrument so the owner's
    ``_current`` snapshot drops the rows too.

    Returns the DISTINCT affected instrument_ids (empty when nothing was
    live on a non-sibling instrument — the common case for new filings).
    """
    if not sibling_instrument_ids:
        return []
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE ownership_insiders_observations
            SET known_to = NOW()
            WHERE source_accession = %(acc)s
              AND known_to IS NULL
              AND NOT (instrument_id = ANY(%(sibs)s::bigint[]))
            RETURNING instrument_id
            """,
            {"acc": source_accession, "sibs": sibling_instrument_ids},
        )
        return sorted({int(r[0]) for r in cur.fetchall()})


def tombstone_insider_observations_for_accession(
    conn: psycopg.Connection[Any],
    *,
    source_accession: str,
) -> list[int]:
    """#3854 — soft-delete EVERY live insider observation of an accession.

    For a foreign insider filing (issuer outside the universe) no instrument
    may carry its rows. Same ``known_to`` tombstone as
    :func:`tombstone_non_sibling_insider_observations`; the caller refreshes
    ``_current`` for every returned instrument.
    """
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE ownership_insiders_observations
            SET known_to = NOW()
            WHERE source_accession = %(acc)s
              AND known_to IS NULL
            RETURNING instrument_id
            """,
            {"acc": source_accession},
        )
        return sorted({int(r[0]) for r in cur.fetchall()})


# ---------------------------------------------------------------------------
# Institutions — record + refresh (#840.B)
# ---------------------------------------------------------------------------


def record_institution_observation(
    conn: psycopg.Connection[Any],
    *,
    instrument_id: int,
    filer_cik: str,
    filer_name: str,
    filer_type: str | None,
    ownership_nature: OwnershipNature,
    source: OwnershipSource,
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
    voting_authority: str | None,
    exposure_kind: Literal["EQUITY", "PUT", "CALL"] = "EQUITY",
    thirteen_f_segments: dict[str, Any] | None = None,
) -> None:
    """Append one institution observation. Idempotent on
    ``(instrument_id, filer_cik, ownership_nature, period_end, source_document_id, exposure_kind)``.

    ``exposure_kind`` (Codex review for #840.B): 13F-HR can carry up
    to three legal rows per ``(accession, instrument)`` — equity, PUT,
    CALL. Pass ``'EQUITY'`` (default) for the standard equity position;
    ``'PUT'`` / ``'CALL'`` for option exposure rows. Without this axis,
    ON CONFLICT would collapse the three legal rows into one.

    Identity contract (Codex plan-review finding #2): the legacy
    ``institutional_holdings`` table joins to ``institutional_filers``
    via ``filer_id``. Backfill (#840.E-prep) MUST resolve filer_id →
    cik before calling this helper. ``filer_cik`` is the canonical
    identity in the new model — orphans (filer_id with no
    institutional_filers row) must be rejected at the call site, not
    silently dropped here.

    ``ownership_nature`` for 13F-HR: pass ``'economic'`` for the
    full reported position. ``'voting'`` is reserved for an explicit
    voting-authority overlay row that operator UI gains in a future
    phase. Mapping pinned here so the per-source default is
    consistent across the codebase.

    ``thirteen_f_segments`` (#3227 (IM)): a capture-capable 13F writer passes
    the position's segments and replaces the stored ones; None is a write that
    cannot capture (the weekly ``sync_institutions``), which keeps the stored
    segments only when its shares are equal (``SEGMENTS_ON_CONFLICT_SQL``)."""
    if filer_cik is None or not filer_cik.strip():
        raise ValueError("record_institution_observation: filer_cik is required")
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ownership_institutions_observations (
                instrument_id, filer_cik, filer_name, filer_type, ownership_nature,
                source, source_document_id, source_accession, source_field, source_url,
                filed_at, period_start, period_end, ingest_run_id,
                shares, market_value_usd, voting_authority, exposure_kind, thirteen_f_segments
            ) VALUES (
                %(iid)s, %(cik)s, %(name)s, %(ftype)s, %(nature)s,
                %(source)s, %(doc_id)s, %(accession)s, %(field)s, %(url)s,
                %(filed_at)s, %(period_start)s, %(period_end)s, %(run_id)s,
                %(shares)s, %(mv)s, %(voting)s, %(exp)s, %(segments)s
            )
            ON CONFLICT (instrument_id, filer_cik, ownership_nature, period_end, source_document_id, exposure_kind)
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
            + SEGMENTS_ON_CONFLICT_SQL,
            {
                "iid": instrument_id,
                "cik": filer_cik.strip(),
                "name": filer_name,
                "ftype": filer_type,
                "nature": ownership_nature,
                "source": source,
                "doc_id": source_document_id,
                "accession": source_accession,
                "field": source_field,
                "url": source_url,
                "filed_at": filed_at,
                "period_start": period_start,
                "period_end": period_end,
                "run_id": str(ingest_run_id),
                "shares": shares,
                "mv": market_value_usd,
                "voting": voting_authority,
                "exp": exposure_kind,
                "segments": segments_jsonb(thirteen_f_segments),
            },
        )


def refresh_institutions_current(
    conn: psycopg.Connection[Any],
    *,
    instrument_id: int,
) -> int:
    """Diff-aware MERGE reconciler for ``ownership_institutions_current``.

    Spec: docs/superpowers/specs/2026-05-21-pr12-ownership-current-writer-merge.md §4.

    UPDATE only when business cols IS DISTINCT FROM the new set; INSERT
    new rows; DELETE rows that fall out of the latest set. ``refreshed_at``
    advanced on UPDATE path only. Drift watermark lives in
    ``ownership_refresh_state`` (§3.3).

    Watermark captured pre-MERGE in a Python var so the state UPSERT
    cannot advance past observations the MERGE did not see (Codex 1b
    HIGH-2 race fix).

    Bench-DB synthetic-fixture note: synthetic rows seeded by
    ``scripts/perf_bench/seed_synthetic_fixture`` use sentinel
    ``instrument_id >= 1_000_000_000`` and live ONLY in
    ``_current`` (never in ``_observations`` or
    ``ownership_refresh_state``). The drifted-set query at
    ``app/jobs/ownership_observations_repair.py:_drifted_instruments``
    is anchored on ``ownership_refresh_state``, so it never returns a
    sentinel id and this MERGE is never invoked for one. Synthetic
    rows therefore survive the ``WHEN NOT MATCHED BY SOURCE ... DELETE``
    clause indefinitely."""
    with conn.transaction(), conn.cursor() as cur:
        cur.execute("SET LOCAL jit = off")  # #1346 — partition-pruned MERGE too small for JIT; 1.86× verified #1345
        cur.execute(
            """
            SELECT pg_advisory_xact_lock(
                (hashtextextended('refresh_institutions_current', 0) # %s::bigint)
            )
            """,
            (instrument_id,),
        )
        cur.execute(
            "SELECT MAX(ingested_at) FROM ownership_institutions_observations WHERE instrument_id = %s",
            (instrument_id,),
        )
        wm_row = cur.fetchone()
        watermark = wm_row[0] if wm_row else None
        cur.execute(
            """
            MERGE INTO ownership_institutions_current AS tgt
            USING (
                SELECT DISTINCT ON (filer_cik, ownership_nature, exposure_kind)
                    instrument_id, filer_cik, filer_name, filer_type, ownership_nature,
                    source, source_document_id, source_accession, source_url,
                    filed_at, period_start, period_end,
                    shares, market_value_usd, voting_authority, exposure_kind
                FROM ownership_institutions_observations
                WHERE instrument_id = %(iid)s AND known_to IS NULL
                ORDER BY
                    filer_cik,
                    ownership_nature,
                    exposure_kind,
                    period_end DESC,
                    filed_at DESC,
                    source_document_id ASC
            ) AS src
            ON tgt.instrument_id = %(iid)s
               AND tgt.filer_cik = src.filer_cik
               AND tgt.ownership_nature = src.ownership_nature
               AND tgt.exposure_kind = src.exposure_kind
            WHEN MATCHED AND (
                tgt.filer_name, tgt.filer_type,
                tgt.source, tgt.source_document_id, tgt.source_accession, tgt.source_url,
                tgt.filed_at, tgt.period_start, tgt.period_end,
                tgt.shares, tgt.market_value_usd, tgt.voting_authority
            ) IS DISTINCT FROM (
                src.filer_name, src.filer_type,
                src.source, src.source_document_id, src.source_accession, src.source_url,
                src.filed_at, src.period_start, src.period_end,
                src.shares, src.market_value_usd, src.voting_authority
            ) THEN UPDATE SET
                filer_name         = src.filer_name,
                filer_type         = src.filer_type,
                source             = src.source,
                source_document_id = src.source_document_id,
                source_accession   = src.source_accession,
                source_url         = src.source_url,
                filed_at           = src.filed_at,
                period_start       = src.period_start,
                period_end         = src.period_end,
                shares             = src.shares,
                market_value_usd   = src.market_value_usd,
                voting_authority   = src.voting_authority,
                refreshed_at       = now()
            WHEN NOT MATCHED BY TARGET THEN INSERT (
                instrument_id, filer_cik, filer_name, filer_type, ownership_nature,
                source, source_document_id, source_accession, source_url,
                filed_at, period_start, period_end,
                shares, market_value_usd, voting_authority, exposure_kind
            ) VALUES (
                src.instrument_id, src.filer_cik, src.filer_name, src.filer_type, src.ownership_nature,
                src.source, src.source_document_id, src.source_accession, src.source_url,
                src.filed_at, src.period_start, src.period_end,
                src.shares, src.market_value_usd, src.voting_authority, src.exposure_kind
            )
            WHEN NOT MATCHED BY SOURCE AND tgt.instrument_id = %(iid)s THEN DELETE
            """,
            {"iid": instrument_id},
        )
        cur.execute(
            """
            INSERT INTO ownership_refresh_state (
                instrument_id, category,
                last_drained_observations_max_ingested_at, last_refresh_attempted_at
            ) VALUES (%(iid)s, 'institutions', %(watermark)s, now())
            ON CONFLICT (instrument_id, category) DO UPDATE SET
                last_drained_observations_max_ingested_at = EXCLUDED.last_drained_observations_max_ingested_at,
                last_refresh_attempted_at = EXCLUDED.last_refresh_attempted_at
            """,
            {"iid": instrument_id, "watermark": watermark},
        )
        cur.execute(
            "SELECT COUNT(*) FROM ownership_institutions_current WHERE instrument_id = %s",
            (instrument_id,),
        )
        row = cur.fetchone()
        return int(row[0]) if row else 0


def resolve_filer_cik_or_raise(
    conn: psycopg.Connection[Any],
    *,
    filer_id: int,
) -> tuple[str, str, str | None]:
    """Resolve a legacy ``institutional_holdings.filer_id`` to
    ``(cik, name, filer_type)`` for the new observations API.

    Codex plan-review finding #2: backfill MUST validate parent rows
    exist before recording observations. Raises ``ValueError`` on an
    orphan filer_id so the operator sees a loud failure rather than a
    silent drop. Use this as the single resolution path so behaviour
    is consistent across backfill + live ingester write-through."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT cik, name, filer_type FROM institutional_filers WHERE filer_id = %s",
            (filer_id,),
        )
        row = cur.fetchone()
    if row is None:
        raise ValueError(f"institutional_filers row missing for filer_id={filer_id}; refusing to drop holding silently")
    cik = str(row[0])
    if not cik.strip():
        raise ValueError(f"institutional_filers.cik is empty for filer_id={filer_id}")
    return cik, str(row[1]), (str(row[2]) if row[2] is not None else None)


# ---------------------------------------------------------------------------
# Blockholders — record + refresh (#840.C)
# ---------------------------------------------------------------------------


def record_blockholder_observation(
    conn: psycopg.Connection[Any],
    *,
    instrument_id: int,
    reporter_cik: str,
    reporter_name: str,
    ownership_nature: OwnershipNature,
    submission_type: str,
    status_flag: str | None,
    source: OwnershipSource,
    source_document_id: str,
    source_accession: str | None,
    source_field: str | None,
    source_url: str | None,
    filed_at: datetime,
    period_start: date | None,
    period_end: date,
    ingest_run_id: UUID,
    aggregate_amount_owned: Decimal | None,
    percent_of_class: Decimal | None,
) -> None:
    """Append one 13D/G blockholder observation. Idempotent on the
    natural key.

    ``reporter_cik`` is the resolved beneficial-owner identity for the
    accession (see
    :func:`app.services.blockholders.resolve_blockholder_reporter_identity`):
    the largest-aggregate reporting person's own per-reporter CIK, else
    the document filer of record. NEVER the manifest/subject CIK
    (#1638). Joint reporters on the same accession still collapse to one
    observation per the SEC convention that joint filers claim the same
    beneficial figure (#837)."""
    if reporter_cik is None or not reporter_cik.strip():
        raise ValueError("record_blockholder_observation: reporter_cik is required")
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ownership_blockholders_observations (
                instrument_id, reporter_cik, reporter_name, ownership_nature,
                submission_type, status_flag,
                source, source_document_id, source_accession, source_field, source_url,
                filed_at, period_start, period_end, ingest_run_id,
                aggregate_amount_owned, percent_of_class
            ) VALUES (
                %(iid)s, %(cik)s, %(name)s, %(nature)s,
                %(stype)s, %(sflag)s,
                %(source)s, %(doc_id)s, %(accession)s, %(field)s, %(url)s,
                %(filed_at)s, %(period_start)s, %(period_end)s, %(run_id)s,
                %(amount)s, %(pct)s
            )
            ON CONFLICT (instrument_id, reporter_cik, ownership_nature, source, source_document_id, period_end)
            DO UPDATE SET
                reporter_name = EXCLUDED.reporter_name,
                submission_type = EXCLUDED.submission_type,
                status_flag = EXCLUDED.status_flag,
                source_accession = EXCLUDED.source_accession,
                source_field = EXCLUDED.source_field,
                source_url = EXCLUDED.source_url,
                filed_at = EXCLUDED.filed_at,
                period_start = EXCLUDED.period_start,
                aggregate_amount_owned = EXCLUDED.aggregate_amount_owned,
                percent_of_class = EXCLUDED.percent_of_class,
                ingest_run_id = EXCLUDED.ingest_run_id,
                ingested_at = clock_timestamp()
            """,
            {
                "iid": instrument_id,
                "cik": reporter_cik.strip(),
                "name": reporter_name,
                "nature": ownership_nature,
                "stype": submission_type,
                "sflag": status_flag,
                "source": source,
                "doc_id": source_document_id,
                "accession": source_accession,
                "field": source_field,
                "url": source_url,
                "filed_at": filed_at,
                "period_start": period_start,
                "period_end": period_end,
                "run_id": str(ingest_run_id),
                "amount": aggregate_amount_owned,
                "pct": percent_of_class,
            },
        )


def refresh_blockholders_current(
    conn: psycopg.Connection[Any],
    *,
    instrument_id: int,
) -> int:
    """Diff-aware MERGE reconciler for ``ownership_blockholders_current``.

    Spec: docs/superpowers/specs/2026-05-21-pr12-ownership-current-writer-merge.md §4.

    UPDATE only when business cols IS DISTINCT FROM the new set; INSERT
    new rows; DELETE rows that fall out of the latest set. ``refreshed_at``
    advanced on UPDATE path only. Drift watermark lives in
    ``ownership_refresh_state`` (§3.3).

    Watermark captured pre-MERGE in a Python var so the state UPSERT
    cannot advance past observations the MERGE did not see (Codex 1b
    HIGH-2 race fix)."""
    with conn.transaction(), conn.cursor() as cur:
        cur.execute("SET LOCAL jit = off")  # #1346 — partition-pruned MERGE too small for JIT; 1.86× verified #1345
        cur.execute(
            """
            SELECT pg_advisory_xact_lock(
                (hashtextextended('refresh_blockholders_current', 0) # %s::bigint)
            )
            """,
            (instrument_id,),
        )
        cur.execute(
            "SELECT MAX(ingested_at) FROM ownership_blockholders_observations WHERE instrument_id = %s",
            (instrument_id,),
        )
        wm_row = cur.fetchone()
        watermark = wm_row[0] if wm_row else None
        cur.execute(
            """
            MERGE INTO ownership_blockholders_current AS tgt
            USING (
                SELECT DISTINCT ON (reporter_cik, ownership_nature)
                    instrument_id, reporter_cik, reporter_name, ownership_nature,
                    submission_type, status_flag,
                    source, source_document_id, source_accession, source_url,
                    filed_at, period_start, period_end,
                    aggregate_amount_owned, percent_of_class
                FROM ownership_blockholders_observations
                WHERE instrument_id = %(iid)s AND known_to IS NULL
                ORDER BY
                    reporter_cik,
                    ownership_nature,
                    filed_at DESC,
                    period_end DESC,
                    source_document_id ASC
            ) AS src
            ON tgt.instrument_id = %(iid)s
               AND tgt.reporter_cik = src.reporter_cik
               AND tgt.ownership_nature = src.ownership_nature
            WHEN MATCHED AND (
                tgt.reporter_name, tgt.submission_type, tgt.status_flag,
                tgt.source, tgt.source_document_id, tgt.source_accession, tgt.source_url,
                tgt.filed_at, tgt.period_start, tgt.period_end,
                tgt.aggregate_amount_owned, tgt.percent_of_class
            ) IS DISTINCT FROM (
                src.reporter_name, src.submission_type, src.status_flag,
                src.source, src.source_document_id, src.source_accession, src.source_url,
                src.filed_at, src.period_start, src.period_end,
                src.aggregate_amount_owned, src.percent_of_class
            ) THEN UPDATE SET
                reporter_name        = src.reporter_name,
                submission_type      = src.submission_type,
                status_flag          = src.status_flag,
                source               = src.source,
                source_document_id   = src.source_document_id,
                source_accession     = src.source_accession,
                source_url           = src.source_url,
                filed_at             = src.filed_at,
                period_start         = src.period_start,
                period_end           = src.period_end,
                aggregate_amount_owned = src.aggregate_amount_owned,
                percent_of_class     = src.percent_of_class,
                refreshed_at         = now()
            WHEN NOT MATCHED BY TARGET THEN INSERT (
                instrument_id, reporter_cik, reporter_name, ownership_nature,
                submission_type, status_flag,
                source, source_document_id, source_accession, source_url,
                filed_at, period_start, period_end,
                aggregate_amount_owned, percent_of_class
            ) VALUES (
                src.instrument_id, src.reporter_cik, src.reporter_name, src.ownership_nature,
                src.submission_type, src.status_flag,
                src.source, src.source_document_id, src.source_accession, src.source_url,
                src.filed_at, src.period_start, src.period_end,
                src.aggregate_amount_owned, src.percent_of_class
            )
            WHEN NOT MATCHED BY SOURCE AND tgt.instrument_id = %(iid)s THEN DELETE
            """,
            {"iid": instrument_id},
        )
        cur.execute(
            """
            INSERT INTO ownership_refresh_state (
                instrument_id, category,
                last_drained_observations_max_ingested_at, last_refresh_attempted_at
            ) VALUES (%(iid)s, 'blockholders', %(watermark)s, now())
            ON CONFLICT (instrument_id, category) DO UPDATE SET
                last_drained_observations_max_ingested_at = EXCLUDED.last_drained_observations_max_ingested_at,
                last_refresh_attempted_at = EXCLUDED.last_refresh_attempted_at
            """,
            {"iid": instrument_id, "watermark": watermark},
        )
        cur.execute(
            "SELECT COUNT(*) FROM ownership_blockholders_current WHERE instrument_id = %s",
            (instrument_id,),
        )
        row = cur.fetchone()
        return int(row[0]) if row else 0


# ---------------------------------------------------------------------------
# Treasury — record + refresh (#840.D)
# ---------------------------------------------------------------------------


def record_treasury_observation(
    conn: psycopg.Connection[Any],
    *,
    instrument_id: int,
    source: OwnershipSource,
    source_document_id: str,
    source_accession: str | None,
    source_field: str | None,
    source_url: str | None,
    filed_at: datetime,
    period_start: date | None,
    period_end: date,
    ingest_run_id: UUID,
    treasury_shares: Decimal | None,
) -> None:
    """Append one treasury observation. ``ownership_nature`` is fixed
    to ``'economic'`` (issuer-held shares — not Rule 13d-3 beneficial).
    Source is typically ``'xbrl_dei'`` (TreasuryStockShares /
    TreasuryStockCommonShares); ``'10k_note'`` for narrative
    fallbacks."""
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ownership_treasury_observations (
                instrument_id, source, source_document_id, source_accession, source_field, source_url,
                filed_at, period_start, period_end, ingest_run_id, treasury_shares
            ) VALUES (
                %(iid)s, %(source)s, %(doc_id)s, %(accession)s, %(field)s, %(url)s,
                %(filed_at)s, %(period_start)s, %(period_end)s, %(run_id)s, %(shares)s
            )
            ON CONFLICT (instrument_id, period_end, source_document_id)
            DO UPDATE SET
                source = EXCLUDED.source,
                source_accession = EXCLUDED.source_accession,
                source_field = EXCLUDED.source_field,
                source_url = EXCLUDED.source_url,
                filed_at = EXCLUDED.filed_at,
                period_start = EXCLUDED.period_start,
                treasury_shares = EXCLUDED.treasury_shares,
                ingest_run_id = EXCLUDED.ingest_run_id,
                ingested_at = clock_timestamp(),
                -- Revive (#3547, mirrors the def14a/esop clauses): the xbrl_dei
                -- synthetic id is ``instrument_id|period_end``, so a row closed as
                -- a phantom period would otherwise swallow the real quarter that
                -- later ends on the same date and keep it invisible to the refresh.
                known_to = NULL
            """,
            {
                "iid": instrument_id,
                "source": source,
                "doc_id": source_document_id,
                "accession": source_accession,
                "field": source_field,
                "url": source_url,
                "filed_at": filed_at,
                "period_start": period_start,
                "period_end": period_end,
                "run_id": str(ingest_run_id),
                "shares": treasury_shares,
            },
        )


def refresh_treasury_current(
    conn: psycopg.Connection[Any],
    *,
    instrument_id: int,
) -> int:
    """Diff-aware MERGE reconciler for ``ownership_treasury_current``.

    Spec: docs/superpowers/specs/2026-05-21-pr12-ownership-current-writer-merge.md §4.

    ``WHERE treasury_shares IS NOT NULL`` preserved — a NULL re-parse
    must not displace a prior non-null value. Single-column PK
    ``(instrument_id)`` — ON clause uses ``tgt.instrument_id =
    src.instrument_id`` (PG MERGE requires a column-to-column join
    condition; a bare constant predicate triggers FULL JOIN
    unsupported error). ``src.instrument_id`` is always ``%(iid)s``
    due to the USING WHERE clause so this is semantically equivalent.
    ``refreshed_at`` advanced on UPDATE path only. Drift watermark
    lives in ``ownership_refresh_state`` (§3.3).

    Watermark captured pre-MERGE in a Python var so the state UPSERT
    cannot advance past observations the MERGE did not see (Codex 1b
    HIGH-2 race fix)."""
    with conn.transaction(), conn.cursor() as cur:
        cur.execute("SET LOCAL jit = off")  # #1346 — partition-pruned MERGE too small for JIT; 1.86× verified #1345
        cur.execute(
            """
            SELECT pg_advisory_xact_lock(
                (hashtextextended('refresh_treasury_current', 0) # %s::bigint)
            )
            """,
            (instrument_id,),
        )
        cur.execute(
            "SELECT MAX(ingested_at) FROM ownership_treasury_observations WHERE instrument_id = %s",
            (instrument_id,),
        )
        wm_row = cur.fetchone()
        watermark = wm_row[0] if wm_row else None
        cur.execute(
            """
            MERGE INTO ownership_treasury_current AS tgt
            USING (
                SELECT DISTINCT ON (instrument_id)
                    instrument_id, ownership_nature,
                    source, source_document_id, source_accession, source_url,
                    filed_at, period_start, period_end, treasury_shares
                FROM ownership_treasury_observations
                WHERE instrument_id = %(iid)s
                  AND known_to IS NULL
                  AND treasury_shares IS NOT NULL
                ORDER BY
                    instrument_id,
                    period_end DESC,
                    filed_at DESC,
                    source_document_id ASC
            ) AS src
            -- PG MERGE FULL JOIN needs at least one equi-joinable tgt↔src
            -- condition; a const predicate alone errors with
            -- `FULL JOIN is only supported with merge-joinable or
            -- hash-joinable join conditions`. Treasury PK is single-col
            -- (instrument_id), so the ON clause IS the equi-join — the
            -- USING subquery already filters `WHERE instrument_id =
            -- %(iid)s` so 1×1 cardinality is preserved. The
            -- NOT MATCHED BY SOURCE clause below still carries the literal
            -- `tgt.instrument_id = %(iid)s` scope clamp for
            -- defence-in-depth. Lint D1 expected count for treasury is 0
            -- (no const literal in ON); D2 expected count is 1
            -- (const literal in NOT MATCHED BY SOURCE).
            ON tgt.instrument_id = src.instrument_id
            WHEN MATCHED AND (
                tgt.ownership_nature,
                tgt.source, tgt.source_document_id, tgt.source_accession, tgt.source_url,
                tgt.filed_at, tgt.period_start, tgt.period_end,
                tgt.treasury_shares
            ) IS DISTINCT FROM (
                src.ownership_nature,
                src.source, src.source_document_id, src.source_accession, src.source_url,
                src.filed_at, src.period_start, src.period_end,
                src.treasury_shares
            ) THEN UPDATE SET
                ownership_nature   = src.ownership_nature,
                source             = src.source,
                source_document_id = src.source_document_id,
                source_accession   = src.source_accession,
                source_url         = src.source_url,
                filed_at           = src.filed_at,
                period_start       = src.period_start,
                period_end         = src.period_end,
                treasury_shares    = src.treasury_shares,
                refreshed_at       = now()
            WHEN NOT MATCHED BY TARGET THEN INSERT (
                instrument_id, ownership_nature,
                source, source_document_id, source_accession, source_url,
                filed_at, period_start, period_end, treasury_shares
            ) VALUES (
                src.instrument_id, src.ownership_nature,
                src.source, src.source_document_id, src.source_accession, src.source_url,
                src.filed_at, src.period_start, src.period_end, src.treasury_shares
            )
            WHEN NOT MATCHED BY SOURCE AND tgt.instrument_id = %(iid)s THEN DELETE
            """,
            {"iid": instrument_id},
        )
        cur.execute(
            """
            INSERT INTO ownership_refresh_state (
                instrument_id, category,
                last_drained_observations_max_ingested_at, last_refresh_attempted_at
            ) VALUES (%(iid)s, 'treasury', %(watermark)s, now())
            ON CONFLICT (instrument_id, category) DO UPDATE SET
                last_drained_observations_max_ingested_at = EXCLUDED.last_drained_observations_max_ingested_at,
                last_refresh_attempted_at = EXCLUDED.last_refresh_attempted_at
            """,
            {"iid": instrument_id, "watermark": watermark},
        )
        cur.execute(
            "SELECT COUNT(*) FROM ownership_treasury_current WHERE instrument_id = %s",
            (instrument_id,),
        )
        row = cur.fetchone()
        return int(row[0]) if row else 0


# ---------------------------------------------------------------------------
# DEF 14A — record + refresh (#840.D)
# ---------------------------------------------------------------------------


def record_def14a_observation(
    conn: psycopg.Connection[Any],
    *,
    instrument_id: int,
    holder_name: str,
    holder_role: str | None,
    ownership_nature: OwnershipNature,
    source: OwnershipSource,
    source_document_id: str,
    source_accession: str | None,
    source_field: str | None,
    source_url: str | None,
    filed_at: datetime,
    period_start: date | None,
    period_end: date,
    ingest_run_id: UUID,
    shares: Decimal | None,
    percent_of_class: Decimal | None,
) -> None:
    """Append one DEF 14A bene-table observation. Identity is the
    normalised holder name (generated column ``holder_name_key`` =
    lower(trim(holder_name))) — DEF 14A doesn't carry CIK on the
    proxy so the resolver-to-CIK match happens at rollup-read time
    instead of here."""
    if not holder_name or not holder_name.strip():
        raise ValueError("record_def14a_observation: holder_name is required")
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ownership_def14a_observations (
                instrument_id, holder_name, holder_role, ownership_nature,
                source, source_document_id, source_accession, source_field, source_url,
                filed_at, period_start, period_end, ingest_run_id,
                shares, percent_of_class
            ) VALUES (
                %(iid)s, %(name)s, %(role)s, %(nature)s,
                %(source)s, %(doc_id)s, %(accession)s, %(field)s, %(url)s,
                %(filed_at)s, %(period_start)s, %(period_end)s, %(run_id)s,
                %(shares)s, %(pct)s
            )
            ON CONFLICT (instrument_id, holder_name_key, ownership_nature, period_end, source_document_id)
            DO UPDATE SET
                holder_name = EXCLUDED.holder_name,
                holder_role = EXCLUDED.holder_role,
                source_accession = EXCLUDED.source_accession,
                source_field = EXCLUDED.source_field,
                source_url = EXCLUDED.source_url,
                filed_at = EXCLUDED.filed_at,
                period_start = EXCLUDED.period_start,
                shares = EXCLUDED.shares,
                percent_of_class = EXCLUDED.percent_of_class,
                ingest_run_id = EXCLUDED.ingest_run_id,
                ingested_at = clock_timestamp(),
                -- Revive a superseded row when the parser re-asserts it
                -- (#2140). ``_record_def14a_observations_for_filing``
                -- tombstones the filing's prior rows and then re-inserts what
                -- the current parse produces, so a holder the new parse still
                -- reports must come back live; only the rows it no longer
                -- reports stay superseded. Without this clause the tombstone
                -- would be permanent and the re-asserted row invisible to
                -- ``refresh_def14a_current`` (which filters known_to IS NULL)
                -- forever — the exact trap that made #953 use a hard DELETE.
                known_to = NULL
            """,
            {
                "iid": instrument_id,
                "name": holder_name,
                "role": holder_role,
                "nature": ownership_nature,
                "source": source,
                "doc_id": source_document_id,
                "accession": source_accession,
                "field": source_field,
                "url": source_url,
                "filed_at": filed_at,
                "period_start": period_start,
                "period_end": period_end,
                "run_id": str(ingest_run_id),
                "shares": shares,
                "pct": percent_of_class,
            },
        )


_ESOP_HOLDER_NAME_SQL_REGEX = (
    r"\m(?:ESOP"
    r"|employee[[:space:]]+stock[[:space:]]+ownership[[:space:]]+plan"
    r"|401(?:[[:space:]]*\(?k\)?)?[[:space:]]+plan"
    r"|employee[[:space:]]+savings[[:space:]]+plan"
    r"|retirement[[:space:]]+savings[[:space:]]+plan"
    r"|profit[-[:space:]]sharing[[:space:]]+plan"
    r"|employee[[:space:]]+benefit[[:space:]]+plan"
    r"|company[[:space:]]+stock[[:space:]]+fund"
    r"|(?:savings|retirement|profit[-[:space:]]sharing)[[:space:]]+plan[[:space:]]+trust"
    r")\M"
)
"""SQL-side mirror of ``_ESOP_NAME_PATTERNS`` in
``app.providers.implementations.sec_def14a``. Used by
:func:`refresh_def14a_current` to filter out legacy ESOP-shape
observations that were ingested before the parser ESOP override
landed (#843). Without this defence, pre-existing observations with
``holder_role='principal'`` and an ESOP-pattern name would still
surface in the def14a slice alongside the new dedicated ESOP slice
— double-count. Codex pre-push review #843 round 3 caught this."""


def refresh_def14a_current(
    conn: psycopg.Connection[Any],
    *,
    instrument_id: int,
) -> int:
    """Diff-aware MERGE reconciler for ``ownership_def14a_current``.

    Spec: docs/superpowers/specs/2026-05-21-pr12-ownership-current-writer-merge.md §4.

    ESOP-shape rows excluded by 3-clause filter (shares IS NOT NULL +
    holder_role IS DISTINCT FROM 'esop' + holder_name !~* regex) —
    same semantics as the prior DELETE+INSERT implementation; regex
    bound via named placeholder ``%(esop_regex)s`` (psycopg3 cannot
    mix named + positional placeholders in one execute call — Codex 1b
    plan-rev2 MED-2).

    ``holder_name_key`` is a schema-generated PK column — appears in
    ON clause + INSERT col list + DISTINCT ON, but NEVER in diff tuple
    or UPDATE SET (Codex 1b plan-rev2 HIGH-1).

    ``refreshed_at`` advanced on UPDATE path only. Drift watermark
    lives in ``ownership_refresh_state`` (§3.3).

    Watermark captured pre-MERGE in a Python var so the state UPSERT
    cannot advance past observations the MERGE did not see (Codex 1b
    HIGH-2 race fix)."""
    with conn.transaction(), conn.cursor() as cur:
        cur.execute("SET LOCAL jit = off")  # #1346 — partition-pruned MERGE too small for JIT; 1.86× verified #1345
        cur.execute(
            """
            SELECT pg_advisory_xact_lock(
                (hashtextextended('refresh_def14a_current', 0) # %s::bigint)
            )
            """,
            (instrument_id,),
        )
        cur.execute(
            "SELECT MAX(ingested_at) FROM ownership_def14a_observations WHERE instrument_id = %s",
            (instrument_id,),
        )
        wm_row = cur.fetchone()
        watermark = wm_row[0] if wm_row else None
        cur.execute(
            """
            MERGE INTO ownership_def14a_current AS tgt
            USING (
                SELECT DISTINCT ON (holder_name_key, ownership_nature)
                    instrument_id, holder_name, holder_name_key, holder_role, ownership_nature,
                    source, source_document_id, source_accession, source_url,
                    filed_at, period_start, period_end,
                    shares, percent_of_class
                FROM ownership_def14a_observations_attributed
                WHERE instrument_id = %(iid)s
                  AND known_to IS NULL
                  AND shares IS NOT NULL
                  AND holder_role IS DISTINCT FROM 'esop'
                  AND holder_name !~* %(esop_regex)s
                ORDER BY
                    holder_name_key,
                    ownership_nature,
                    period_end DESC,
                    filed_at DESC,
                    source_document_id ASC
            ) AS src
            ON tgt.instrument_id = %(iid)s
               AND tgt.holder_name_key = src.holder_name_key
               AND tgt.ownership_nature = src.ownership_nature
            WHEN MATCHED AND (
                tgt.holder_name, tgt.holder_role,
                tgt.source, tgt.source_document_id, tgt.source_accession, tgt.source_url,
                tgt.filed_at, tgt.period_start, tgt.period_end,
                tgt.shares, tgt.percent_of_class
            ) IS DISTINCT FROM (
                src.holder_name, src.holder_role,
                src.source, src.source_document_id, src.source_accession, src.source_url,
                src.filed_at, src.period_start, src.period_end,
                src.shares, src.percent_of_class
            ) THEN UPDATE SET
                holder_name        = src.holder_name,
                holder_role        = src.holder_role,
                source             = src.source,
                source_document_id = src.source_document_id,
                source_accession   = src.source_accession,
                source_url         = src.source_url,
                filed_at           = src.filed_at,
                period_start       = src.period_start,
                period_end         = src.period_end,
                shares             = src.shares,
                percent_of_class   = src.percent_of_class,
                refreshed_at       = now()
            WHEN NOT MATCHED BY TARGET THEN INSERT (
                instrument_id, holder_name, holder_name_key, holder_role, ownership_nature,
                source, source_document_id, source_accession, source_url,
                filed_at, period_start, period_end,
                shares, percent_of_class
            ) VALUES (
                src.instrument_id, src.holder_name, src.holder_name_key, src.holder_role, src.ownership_nature,
                src.source, src.source_document_id, src.source_accession, src.source_url,
                src.filed_at, src.period_start, src.period_end,
                src.shares, src.percent_of_class
            )
            WHEN NOT MATCHED BY SOURCE AND tgt.instrument_id = %(iid)s THEN DELETE
            """,
            {"iid": instrument_id, "esop_regex": _ESOP_HOLDER_NAME_SQL_REGEX},
        )
        cur.execute(
            """
            INSERT INTO ownership_refresh_state (
                instrument_id, category,
                last_drained_observations_max_ingested_at, last_refresh_attempted_at
            ) VALUES (%(iid)s, 'def14a', %(watermark)s, now())
            ON CONFLICT (instrument_id, category) DO UPDATE SET
                last_drained_observations_max_ingested_at = EXCLUDED.last_drained_observations_max_ingested_at,
                last_refresh_attempted_at = EXCLUDED.last_refresh_attempted_at
            """,
            {"iid": instrument_id, "watermark": watermark},
        )
        cur.execute(
            "SELECT COUNT(*) FROM ownership_def14a_current WHERE instrument_id = %s",
            (instrument_id,),
        )
        row = cur.fetchone()
        return int(row[0]) if row else 0


# ---------------------------------------------------------------------------
# Funds — record + refresh (#917 — Phase 3 PR1, N-PORT)
# ---------------------------------------------------------------------------


def record_fund_observation(
    conn: psycopg.Connection[Any],
    *,
    instrument_id: int,
    fund_series_id: str,
    fund_series_name: str,
    fund_filer_cik: str,
    source_document_id: str,
    source_accession: str | None,
    source_field: str | None,
    source_url: str | None,
    filed_at: datetime,
    period_start: date | None,
    period_end: date,
    ingest_run_id: UUID,
    shares: Decimal,
    market_value_usd: Decimal | None,
    payoff_profile: str,
    asset_category: str,
) -> None:
    """Append one N-PORT fund-holding observation. Idempotent on
    ``(instrument_id, fund_series_id, period_end, source_document_id)``.

    Write-side guards (Codex pre-impl review #3, #4, #8 — moved into
    the helper so test seeders inherit the guards automatically per
    the prevention-log entry "Test seed mirrors must replicate
    production write-through guards"):

    * ``fund_series_id`` must match the SEC series-id regex. Filings
      missing a series_id are rejected upstream by the parser; this
      guard is the second-line catch.
    * ``asset_category`` must be ``'EC'`` (equity-common). N-PORT
      carries debt / preferred / derivative / cash positions in the
      same holdings array; only equity-common rows belong in the
      ownership decomposition.
    * ``payoff_profile`` must be ``'Long'``. A short fund position
      is a borrow artifact, not an ownership claim — it does NOT
      land in the ownership pie (per the spec §"Target chart
      decomposition").
    * ``shares`` must be positive. NULL / zero / negative are
      rejected at the helper boundary; the schema CHECK is the
      backstop.

    ``ownership_nature`` is fixed to ``'economic'`` and ``source`` to
    ``'nport'`` per the schema CHECK constraints — no per-call
    parameter so a buggy caller can't widen the CHECK by passing a
    different value.
    """
    if not _FUND_SERIES_ID_RE.match(fund_series_id):
        raise ValueError(
            f"record_fund_observation: invalid fund_series_id={fund_series_id!r} "
            "(expected SEC series identifier matching ^S[0-9]{9}$)"
        )
    if asset_category != "EC":
        raise ValueError(
            f"record_fund_observation: asset_category={asset_category!r} "
            "is not 'EC' (equity-common); refusing to record non-equity holding "
            "as ownership"
        )
    if payoff_profile != "Long":
        raise ValueError(
            f"record_fund_observation: payoff_profile={payoff_profile!r} "
            "is not 'Long'; short positions are memo overlays, not ownership "
            "rows (spec §Target chart decomposition)"
        )
    if shares is None or shares <= 0:
        raise ValueError(
            f"record_fund_observation: shares={shares!r} must be a positive "
            "Decimal — null/zero/negative are not ownership facts"
        )
    if not fund_filer_cik or not fund_filer_cik.strip():
        raise ValueError("record_fund_observation: fund_filer_cik is required")
    if not fund_series_name or not fund_series_name.strip():
        raise ValueError("record_fund_observation: fund_series_name is required")
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ownership_funds_observations (
                instrument_id, fund_series_id, fund_series_name, fund_filer_cik,
                ownership_nature,
                source, source_document_id, source_accession, source_field, source_url,
                filed_at, period_start, period_end, ingest_run_id,
                shares, market_value_usd, payoff_profile, asset_category
            ) VALUES (
                %(iid)s, %(sid)s, %(sname)s, %(fcik)s,
                'economic',
                'nport', %(doc_id)s, %(accession)s, %(field)s, %(url)s,
                %(filed_at)s, %(period_start)s, %(period_end)s, %(run_id)s,
                %(shares)s, %(mv)s, %(payoff)s, %(asset)s
            )
            ON CONFLICT (instrument_id, fund_series_id, period_end, source_document_id)
            DO UPDATE SET
                fund_series_name = EXCLUDED.fund_series_name,
                fund_filer_cik = EXCLUDED.fund_filer_cik,
                source_accession = EXCLUDED.source_accession,
                source_field = EXCLUDED.source_field,
                source_url = EXCLUDED.source_url,
                filed_at = EXCLUDED.filed_at,
                period_start = EXCLUDED.period_start,
                shares = EXCLUDED.shares,
                market_value_usd = EXCLUDED.market_value_usd,
                payoff_profile = EXCLUDED.payoff_profile,
                asset_category = EXCLUDED.asset_category,
                ingest_run_id = EXCLUDED.ingest_run_id,
                ingested_at = clock_timestamp()
            """,
            {
                "iid": instrument_id,
                "sid": fund_series_id,
                "sname": fund_series_name,
                "fcik": fund_filer_cik.strip(),
                "doc_id": source_document_id,
                "accession": source_accession,
                "field": source_field,
                "url": source_url,
                "filed_at": filed_at,
                "period_start": period_start,
                "period_end": period_end,
                "run_id": str(ingest_run_id),
                "shares": shares,
                "mv": market_value_usd,
                "payoff": payoff_profile,
                "asset": asset_category,
            },
        )


def refresh_funds_current(conn: psycopg.Connection[Any], *, instrument_id: int) -> int:
    """Diff-aware MERGE reconciler for ``ownership_funds_current``.

    Spec: docs/superpowers/specs/2026-05-21-pr12-ownership-current-writer-merge.md §4.

    UPDATE only when business cols IS DISTINCT FROM the new set; INSERT
    new rows; DELETE rows that fall out of the latest set (NOT MATCHED
    BY SOURCE scope-clamped to this instrument via the ON clause AND
    the DELETE clause for defence-in-depth). ``refreshed_at`` is
    advanced on the UPDATE path only; the operator-visible drift
    watermark for repair-sweep lives in ``ownership_refresh_state``
    (§3.3 — separates write-side dead-tuple budget from watermark
    semantics so no-op refreshes do not trigger forever-loops in
    the repair sweep).

    Watermark captured pre-MERGE in a Python var so the state UPSERT
    cannot advance past observations the MERGE did not see (Codex 1b
    HIGH-2 race fix)."""
    with conn.transaction(), conn.cursor() as cur:
        cur.execute("SET LOCAL jit = off")  # #1346 — partition-pruned MERGE too small for JIT; 1.86× verified #1345
        cur.execute(
            """
            SELECT pg_advisory_xact_lock(
                (hashtextextended('refresh_funds_current', 0) # %s::bigint)
            )
            """,
            (instrument_id,),
        )
        cur.execute(
            "SELECT MAX(ingested_at) FROM ownership_funds_observations WHERE instrument_id = %s",
            (instrument_id,),
        )
        wm_row = cur.fetchone()
        watermark = wm_row[0] if wm_row else None
        cur.execute(
            """
            MERGE INTO ownership_funds_current AS tgt
            USING (
                SELECT DISTINCT ON (fund_series_id)
                    instrument_id, fund_series_id, fund_series_name, fund_filer_cik,
                    ownership_nature,
                    source, source_document_id, source_accession, source_url,
                    filed_at, period_start, period_end,
                    shares, market_value_usd, payoff_profile, asset_category
                FROM ownership_funds_observations
                WHERE instrument_id = %(iid)s AND known_to IS NULL
                ORDER BY
                    fund_series_id,
                    filed_at DESC,
                    period_end DESC,
                    source_document_id ASC
            ) AS src
            ON tgt.instrument_id = %(iid)s
               AND tgt.fund_series_id = src.fund_series_id
            WHEN MATCHED AND (
                tgt.fund_series_name, tgt.fund_filer_cik, tgt.ownership_nature,
                tgt.source, tgt.source_document_id, tgt.source_accession, tgt.source_url,
                tgt.filed_at, tgt.period_start, tgt.period_end,
                tgt.shares, tgt.market_value_usd, tgt.payoff_profile, tgt.asset_category
            ) IS DISTINCT FROM (
                src.fund_series_name, src.fund_filer_cik, src.ownership_nature,
                src.source, src.source_document_id, src.source_accession, src.source_url,
                src.filed_at, src.period_start, src.period_end,
                src.shares, src.market_value_usd, src.payoff_profile, src.asset_category
            ) THEN UPDATE SET
                fund_series_name   = src.fund_series_name,
                fund_filer_cik     = src.fund_filer_cik,
                ownership_nature   = src.ownership_nature,
                source             = src.source,
                source_document_id = src.source_document_id,
                source_accession   = src.source_accession,
                source_url         = src.source_url,
                filed_at           = src.filed_at,
                period_start       = src.period_start,
                period_end         = src.period_end,
                shares             = src.shares,
                market_value_usd   = src.market_value_usd,
                payoff_profile     = src.payoff_profile,
                asset_category     = src.asset_category,
                refreshed_at       = now()
            WHEN NOT MATCHED BY TARGET THEN INSERT (
                instrument_id, fund_series_id, fund_series_name, fund_filer_cik,
                ownership_nature, source, source_document_id, source_accession, source_url,
                filed_at, period_start, period_end,
                shares, market_value_usd, payoff_profile, asset_category
            ) VALUES (
                src.instrument_id, src.fund_series_id, src.fund_series_name, src.fund_filer_cik,
                src.ownership_nature, src.source, src.source_document_id, src.source_accession, src.source_url,
                src.filed_at, src.period_start, src.period_end,
                src.shares, src.market_value_usd, src.payoff_profile, src.asset_category
            )
            WHEN NOT MATCHED BY SOURCE AND tgt.instrument_id = %(iid)s THEN DELETE
            """,
            {"iid": instrument_id},
        )
        cur.execute(
            """
            INSERT INTO ownership_refresh_state (
                instrument_id, category,
                last_drained_observations_max_ingested_at, last_refresh_attempted_at
            ) VALUES (%(iid)s, 'funds', %(watermark)s, now())
            ON CONFLICT (instrument_id, category) DO UPDATE SET
                last_drained_observations_max_ingested_at = EXCLUDED.last_drained_observations_max_ingested_at,
                last_refresh_attempted_at = EXCLUDED.last_refresh_attempted_at
            """,
            {"iid": instrument_id, "watermark": watermark},
        )
        cur.execute(
            "SELECT COUNT(*) FROM ownership_funds_current WHERE instrument_id = %s",
            (instrument_id,),
        )
        row = cur.fetchone()
        return int(row[0]) if row else 0


def record_esop_observation(
    conn: psycopg.Connection[Any],
    *,
    instrument_id: int,
    plan_name: str,
    plan_trustee_name: str | None,
    plan_trustee_cik: str | None,
    source_document_id: str,
    source_accession: str | None,
    source_field: str | None,
    source_url: str | None,
    filed_at: datetime,
    period_start: date | None,
    period_end: date,
    ingest_run_id: UUID,
    shares: Decimal,
    percent_of_class: Decimal | None,
) -> None:
    """Append one DEF-14A ESOP / employee-benefit-plan observation
    (#843). Idempotent on
    ``(instrument_id, plan_name, period_end, source_document_id)``.

    Write-side guards (mirror ``record_fund_observation`` shape):

    * ``shares`` must be positive — null/zero/negative are not
      ownership facts; the schema CHECK is the backstop.
    * ``plan_name`` must be non-empty after strip — the parser's
      plan_name extractor returns the canonicalised plan name; an
      empty value indicates a parser bug, not a legal-empty filing.

    ``ownership_nature`` is fixed to ``'beneficial'`` and ``source``
    to ``'def14a'`` per the schema CHECK constraints — no per-call
    parameter so a buggy caller can't widen the CHECK by passing a
    different value."""
    if shares is None or shares <= 0:
        raise ValueError(
            f"record_esop_observation: shares={shares!r} must be a positive "
            "Decimal — null/zero/negative are not ownership facts"
        )
    if not plan_name or not plan_name.strip():
        raise ValueError("record_esop_observation: plan_name is required (non-empty)")
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ownership_esop_observations (
                instrument_id, plan_name, plan_trustee_name, plan_trustee_cik,
                ownership_nature,
                source, source_document_id, source_accession, source_field, source_url,
                filed_at, period_start, period_end, ingest_run_id,
                shares, percent_of_class
            ) VALUES (
                %(iid)s, %(plan)s, %(trustee)s, %(trustee_cik)s,
                'beneficial',
                'def14a', %(doc_id)s, %(accession)s, %(field)s, %(url)s,
                %(filed_at)s, %(period_start)s, %(period_end)s, %(run_id)s,
                %(shares)s, %(pct)s
            )
            ON CONFLICT (instrument_id, plan_name, period_end, source_document_id)
            DO UPDATE SET
                plan_trustee_name = EXCLUDED.plan_trustee_name,
                plan_trustee_cik = EXCLUDED.plan_trustee_cik,
                source_accession = EXCLUDED.source_accession,
                source_field = EXCLUDED.source_field,
                source_url = EXCLUDED.source_url,
                filed_at = EXCLUDED.filed_at,
                period_start = EXCLUDED.period_start,
                shares = EXCLUDED.shares,
                percent_of_class = EXCLUDED.percent_of_class,
                ingest_run_id = EXCLUDED.ingest_run_id,
                ingested_at = clock_timestamp(),
                -- Revive: the caller supersedes this filing's prior ESOP rows
                -- before re-asserting, so a plan the new parse STILL emits must
                -- come back live in the same transaction and only the plans it
                -- no longer emits stay tombstoned (#2157, mirrors the def14a
                -- clause added by #2140 D6). Without this the conflict key —
                -- which contains the PARSED plan_name — leaves a renamed plan
                -- live beside its correction forever.
                known_to = NULL
            """,
            {
                "iid": instrument_id,
                "plan": plan_name.strip(),
                "trustee": plan_trustee_name.strip() if plan_trustee_name else None,
                "trustee_cik": plan_trustee_cik.strip() if plan_trustee_cik else None,
                "doc_id": source_document_id,
                "accession": source_accession,
                "field": source_field,
                "url": source_url,
                "filed_at": filed_at,
                "period_start": period_start,
                "period_end": period_end,
                "run_id": str(ingest_run_id),
                "shares": shares,
                "pct": percent_of_class,
            },
        )


def refresh_esop_current(
    conn: psycopg.Connection[Any],
    *,
    instrument_id: int,
) -> int:
    """Diff-aware MERGE reconciler for ``ownership_esop_current``.

    Spec: docs/superpowers/specs/2026-05-21-pr12-ownership-current-writer-merge.md §4.

    UPDATE only when business cols IS DISTINCT FROM the new set; INSERT
    new rows; DELETE rows that fall out of the latest set. ``refreshed_at``
    advanced on UPDATE path only. Drift watermark lives in
    ``ownership_refresh_state`` (§3.3).

    Dedup picks one row per ``plan_name`` ordered by
    ``filed_at DESC, period_end DESC, source_document_id ASC`` —
    DEF 14A amendments (DEFA14A) carry the same period_end as the
    original DEF 14A but are filed later, so ordering by
    ``filed_at DESC`` first ensures the amendment wins.

    Watermark captured pre-MERGE in a Python var so the state UPSERT
    cannot advance past observations the MERGE did not see (Codex 1b
    HIGH-2 race fix)."""
    with conn.transaction(), conn.cursor() as cur:
        cur.execute("SET LOCAL jit = off")  # #1346 — partition-pruned MERGE too small for JIT; 1.86× verified #1345
        cur.execute(
            """
            SELECT pg_advisory_xact_lock(
                (hashtextextended('refresh_esop_current', 0) # %s::bigint)
            )
            """,
            (instrument_id,),
        )
        cur.execute(
            "SELECT MAX(ingested_at) FROM ownership_esop_observations WHERE instrument_id = %s",
            (instrument_id,),
        )
        wm_row = cur.fetchone()
        watermark = wm_row[0] if wm_row else None
        cur.execute(
            """
            MERGE INTO ownership_esop_current AS tgt
            USING (
                SELECT DISTINCT ON (plan_name)
                    instrument_id, plan_name, plan_trustee_name, plan_trustee_cik,
                    ownership_nature,
                    source, source_document_id, source_accession, source_url,
                    filed_at, period_start, period_end,
                    shares, percent_of_class
                FROM ownership_esop_observations_attributed
                WHERE instrument_id = %(iid)s AND known_to IS NULL
                ORDER BY
                    plan_name,
                    filed_at DESC,
                    period_end DESC,
                    source_document_id ASC
            ) AS src
            ON tgt.instrument_id = %(iid)s
               AND tgt.plan_name = src.plan_name
            WHEN MATCHED AND (
                tgt.plan_trustee_name, tgt.plan_trustee_cik, tgt.ownership_nature,
                tgt.source, tgt.source_document_id, tgt.source_accession, tgt.source_url,
                tgt.filed_at, tgt.period_start, tgt.period_end,
                tgt.shares, tgt.percent_of_class
            ) IS DISTINCT FROM (
                src.plan_trustee_name, src.plan_trustee_cik, src.ownership_nature,
                src.source, src.source_document_id, src.source_accession, src.source_url,
                src.filed_at, src.period_start, src.period_end,
                src.shares, src.percent_of_class
            ) THEN UPDATE SET
                plan_trustee_name  = src.plan_trustee_name,
                plan_trustee_cik   = src.plan_trustee_cik,
                ownership_nature   = src.ownership_nature,
                source             = src.source,
                source_document_id = src.source_document_id,
                source_accession   = src.source_accession,
                source_url         = src.source_url,
                filed_at           = src.filed_at,
                period_start       = src.period_start,
                period_end         = src.period_end,
                shares             = src.shares,
                percent_of_class   = src.percent_of_class,
                refreshed_at       = now()
            WHEN NOT MATCHED BY TARGET THEN INSERT (
                instrument_id, plan_name, plan_trustee_name, plan_trustee_cik,
                ownership_nature,
                source, source_document_id, source_accession, source_url,
                filed_at, period_start, period_end,
                shares, percent_of_class
            ) VALUES (
                src.instrument_id, src.plan_name, src.plan_trustee_name, src.plan_trustee_cik,
                src.ownership_nature,
                src.source, src.source_document_id, src.source_accession, src.source_url,
                src.filed_at, src.period_start, src.period_end,
                src.shares, src.percent_of_class
            )
            WHEN NOT MATCHED BY SOURCE AND tgt.instrument_id = %(iid)s THEN DELETE
            """,
            {"iid": instrument_id},
        )
        cur.execute(
            """
            INSERT INTO ownership_refresh_state (
                instrument_id, category,
                last_drained_observations_max_ingested_at, last_refresh_attempted_at
            ) VALUES (%(iid)s, 'esop', %(watermark)s, now())
            ON CONFLICT (instrument_id, category) DO UPDATE SET
                last_drained_observations_max_ingested_at = EXCLUDED.last_drained_observations_max_ingested_at,
                last_refresh_attempted_at = EXCLUDED.last_refresh_attempted_at
            """,
            {"iid": instrument_id, "watermark": watermark},
        )
        cur.execute(
            "SELECT COUNT(*) FROM ownership_esop_current WHERE instrument_id = %s",
            (instrument_id,),
        )
        row = cur.fetchone()
        return int(row[0]) if row else 0


def upsert_sec_fund_series(
    conn: psycopg.Connection[Any],
    *,
    fund_series_id: str,
    fund_series_name: str,
    fund_filer_cik: str,
    last_seen_period_end: date | None,
) -> None:
    """Idempotent upsert into ``sec_fund_series`` reference table.

    Called once per ingested N-PORT accession. ``last_seen_period_end``
    is monotonically advanced via ``GREATEST`` so an out-of-order
    re-ingest of an older filing doesn't regress the value. Series
    name is refreshed unconditionally — the most recent ingest wins
    so a fund rename propagates."""
    if not _FUND_SERIES_ID_RE.match(fund_series_id):
        raise ValueError(f"upsert_sec_fund_series: invalid fund_series_id={fund_series_id!r}")
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO sec_fund_series (
                fund_series_id, fund_series_name, fund_filer_cik,
                last_seen_period_end
            ) VALUES (
                %(sid)s, %(sname)s, %(fcik)s, %(period)s
            )
            ON CONFLICT (fund_series_id) DO UPDATE SET
                fund_series_name = EXCLUDED.fund_series_name,
                fund_filer_cik = EXCLUDED.fund_filer_cik,
                last_seen_period_end = GREATEST(
                    COALESCE(sec_fund_series.last_seen_period_end, '1900-01-01'),
                    COALESCE(EXCLUDED.last_seen_period_end, '1900-01-01')
                ),
                updated_at = NOW()
            """,
            {
                "sid": fund_series_id,
                "sname": fund_series_name,
                "fcik": fund_filer_cik.strip(),
                "period": last_seen_period_end,
            },
        )


def iter_insider_observations(
    conn: psycopg.Connection[Any],
    *,
    instrument_id: int,
    holder_cik: str | None = None,
    limit: int = 1000,
) -> Iterator[dict[str, Any]]:
    """Yield observations for one instrument (and optional holder).
    Used by the history endpoint (#840.F) and by tests."""
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        if holder_cik is not None:
            cur.execute(
                """
                SELECT instrument_id, holder_cik, holder_name, ownership_nature,
                       source, source_document_id, source_accession, source_url,
                       filed_at, period_start, period_end, known_from, known_to,
                       shares
                FROM ownership_insiders_observations
                WHERE instrument_id = %s AND holder_cik = %s
                ORDER BY period_end DESC, filed_at DESC
                LIMIT %s
                """,
                (instrument_id, holder_cik, limit),
            )
        else:
            cur.execute(
                """
                SELECT instrument_id, holder_cik, holder_name, ownership_nature,
                       source, source_document_id, source_accession, source_url,
                       filed_at, period_start, period_end, known_from, known_to,
                       shares
                FROM ownership_insiders_observations
                WHERE instrument_id = %s
                ORDER BY period_end DESC, filed_at DESC
                LIMIT %s
                """,
                (instrument_id, limit),
            )
        for row in cur.fetchall():
            yield dict(row)


# ---------------------------------------------------------------------------
# Batched _current refreshers (#1233 PR-4)
# ---------------------------------------------------------------------------
#
# Spec: docs/superpowers/specs/2026-05-22-bootstrap-etl-optimisation-v2.md §8.
#
# The serial refresh loop `for iid in touched_ids: refresh_X_current(conn, iid)`
# inside `sec_bulk_orchestrator_jobs.py` costs one PG round-trip + one
# advisory-lock acquire + one MERGE per touched instrument. At ~10k touched
# instruments per 13F bulk run × 50 ms each = 5–10 min serial loop AFTER
# ingest, and the same shape for insider + N-PORT. The batched helpers below
# collapse the round-trips into a single statement per category while
# preserving the diff-aware MERGE semantics established by PR12.
#
# Deadlock safety
# ---------------
# The single-instrument helpers each acquire one advisory lock keyed by
# `hashtextextended('refresh_<category>_current', 0) # iid::bigint`. The
# hash is NOT monotonic in `iid` — two parallel batch calls with overlapping
# but un-sorted instrument sets would otherwise acquire locks in different
# orders and could deadlock. The batched helpers acquire ALL locks for their
# batch in a single server-side query sorted by the hashed lock key, so any
# two batch callers see the same lock-acquire order for the same instrument
# set. Sorting in SQL (not Python) avoids hashing the PG-side
# `hashtextextended` algorithm in client code.
#
# Idempotency
# -----------
# The MERGE writer is no-op-on-same-input (IS DISTINCT FROM diff predicate
# + WHEN NOT MATCHED BY SOURCE delete clamped to the batch). Re-running a
# batched refresh on the same instrument set produces zero dead tuples and
# leaves `refreshed_at` unchanged on every row that already matched (PR12
# §3.3 invariant — preserved verbatim).
#
# Empty input
# -----------
# An empty `instrument_ids` is a no-op (returns 0 rows updated). The bulk
# orchestrator already guards `if touched_ids:` upstream; the no-op here
# is defence-in-depth.


def _normalise_instrument_ids(instrument_ids: Iterable[int]) -> list[int]:
    """Return a de-duplicated, sorted-by-int list of instrument_ids.

    The MERGE writers downstream order locks by the hashed lock key
    (not raw int), but we de-duplicate here so a caller that passes a
    list rather than a set cannot inflate the lock-acquire count or
    feed duplicate src rows to MERGE."""
    return sorted({int(i) for i in instrument_ids})


def refresh_current_with_batch_fallback(
    conn: psycopg.Connection[Any],
    *,
    instrument_ids: Iterable[int],
    refresh_batch_fn: Callable[..., int],
    refresh_one_fn: Callable[..., int],
) -> tuple[int, list[tuple[int, Exception]]]:
    """Refresh ``_current`` for a whole instrument set via the batch
    MERGE writer, falling back to the per-instrument writer on failure.

    The batch MERGE is atomic — one poison instrument aborts all N. So
    on any batch exception we retry per-instrument to (a) isolate the
    poison id and (b) still refresh every healthy instrument. The
    ``try/except`` is OUTSIDE ``refresh_batch_fn``'s own ``with
    conn.transaction()`` (#1345 PR-A); when the batch raises, its
    SAVEPOINT has already rolled back to before the helper and the
    connection is usable for the fallback loop. (Both sweep callers run
    on non-autocommit connections, so the batch's ``conn.transaction()``
    is a SAVEPOINT and the outer sweep transaction survives the rollback
    — Codex ckpt1 BLOCKING, #1345 spec §4.3.)

    Returns ``(refreshed_count, failures)`` where ``refreshed_count`` is
    the number of INSTRUMENTS refreshed (not ``_current`` rows — the
    batch path cannot cheaply count rows) and ``failures`` is
    ``[(instrument_id, exc), ...]`` for ids that failed even the
    per-instrument fallback. Callers map ``failures`` to their own
    operator-visible sink (sync → ``SyncSummary.orphans``; repair →
    ``CategoryRepairStats.failed_instruments``)."""
    ids = _normalise_instrument_ids(instrument_ids)
    if not ids:
        return 0, []
    try:
        refresh_batch_fn(conn, instrument_ids=ids)
        return len(ids), []
    except Exception:
        # exc_info=True so the batch-level root cause survives even when
        # every per-instrument retry below succeeds (a transient batch
        # failure — e.g. a serialization/deadlock abort — would otherwise
        # leave zero record of WHY the batch failed). Bot review #1389.
        logger.warning(
            "batch refresh failed for %d instruments; falling back per-instrument",
            len(ids),
            exc_info=True,
        )
        n = 0
        failures: list[tuple[int, Exception]] = []
        for iid in ids:
            try:
                refresh_one_fn(conn, instrument_id=iid)
                n += 1
            except Exception as exc:
                logger.exception("refresh failed instrument_id=%d", iid)
                failures.append((iid, exc))
        return n, failures


def refresh_insiders_current_batch(
    conn: psycopg.Connection[Any],
    *,
    instrument_ids: Iterable[int],
) -> int:
    """Batched form of :func:`refresh_insiders_current`.

    Semantically equivalent to looping over ``instrument_ids`` and calling
    the single-instrument helper once per id, but collapses the per-id
    round-trip + lock + MERGE into one of each, scoped to the batch.

    Returns the number of distinct instrument_ids processed (0 if the
    input was empty)."""
    ids = _normalise_instrument_ids(instrument_ids)
    if not ids:
        return 0
    with conn.transaction(), conn.cursor() as cur:
        cur.execute("SET LOCAL jit = off")  # #1346 — partition-pruned MERGE too small for JIT; 1.86× verified #1345
        # Acquire ALL advisory locks for the batch in hash-key order
        # (deadlock safety — see module-level note). One server-side
        # query sorts the locks deterministically across callers.
        cur.execute(
            """
            SELECT pg_advisory_xact_lock(lk)
              FROM (
                SELECT (hashtextextended('refresh_insiders_current', 0) # iid::bigint) AS lk
                  FROM unnest(%(ids)s::bigint[]) AS iid
                 ORDER BY lk
              ) AS ordered_locks
            """,
            {"ids": ids},
        )
        # Capture per-instrument watermark BEFORE the MERGE so the state
        # UPSERT cannot advance past observations the MERGE did not see
        # (PR12 Codex 1b HIGH-2 race fix, preserved at batch scope).
        cur.execute(
            """
            SELECT instrument_id, MAX(ingested_at)
              FROM ownership_insiders_observations
             WHERE instrument_id = ANY(%(ids)s::bigint[])
             GROUP BY instrument_id
            """,
            {"ids": ids},
        )
        watermarks: dict[int, datetime | None] = {int(r[0]): r[1] for r in cur.fetchall()}
        cur.execute(
            f"""
            MERGE INTO ownership_insiders_current AS tgt
            USING (
                WITH winners AS (
                    SELECT DISTINCT ON (instrument_id, holder_identity_key, ownership_nature)
                        instrument_id, holder_cik, holder_name, holder_identity_key,
                        ownership_nature, source, source_document_id, source_accession,
                        source_url, filed_at, period_start, period_end, shares
                    FROM ownership_insiders_observations
                    WHERE instrument_id = ANY(%(ids)s::bigint[]) AND known_to IS NULL
                    {INSIDER_SUPERSEDED_BY_AMENDMENT_FILTER}
                    ORDER BY
                        instrument_id,
                        holder_identity_key,
                        ownership_nature,
                        CASE source
                            WHEN 'form4'    THEN 1
                            WHEN 'form3'    THEN 2
                            WHEN '13d'      THEN 3
                            WHEN '13g'      THEN 3
                            WHEN 'def14a'   THEN 4
                            WHEN '13f'      THEN 5
                            WHEN 'nport'    THEN 6
                            WHEN 'ncsr'     THEN 6
                            WHEN 'xbrl_dei' THEN 7
                            WHEN '10k_note' THEN 8
                            WHEN 'finra_si' THEN 9
                            ELSE 10
                        END ASC,
                        period_end DESC,
                        filed_at DESC,
                        source ASC,
                        {INSIDER_WINNER_ORDER_TAIL}
                )
                SELECT {_INSIDER_WINNER_COLUMNS_WITH_LINE_SUM}
                  FROM winners w
                {INSIDER_HOLDING_LINE_SUM_LATERAL}
                {_INSIDER_DUAL_PIPELINE_DECOLLISION}
                {_INSIDER_SUPERSEDED_KEY_DROP}
                {_INSIDER_SUPERSEDED_INDIRECT_LINE_DROP}
            ) AS src
            ON tgt.instrument_id = src.instrument_id
               AND tgt.holder_identity_key = src.holder_identity_key
               AND tgt.ownership_nature = src.ownership_nature
            WHEN MATCHED AND (
                tgt.holder_cik, tgt.holder_name,
                tgt.source, tgt.source_document_id, tgt.source_accession, tgt.source_url,
                tgt.filed_at, tgt.period_start, tgt.period_end,
                tgt.shares
            ) IS DISTINCT FROM (
                src.holder_cik, src.holder_name,
                src.source, src.source_document_id, src.source_accession, src.source_url,
                src.filed_at, src.period_start, src.period_end,
                src.shares
            ) THEN UPDATE SET
                holder_cik         = src.holder_cik,
                holder_name        = src.holder_name,
                source             = src.source,
                source_document_id = src.source_document_id,
                source_accession   = src.source_accession,
                source_url         = src.source_url,
                filed_at           = src.filed_at,
                period_start       = src.period_start,
                period_end         = src.period_end,
                shares             = src.shares,
                refreshed_at       = now()
            WHEN NOT MATCHED BY TARGET THEN INSERT (
                instrument_id, holder_cik, holder_name, holder_identity_key,
                ownership_nature, source, source_document_id, source_accession,
                source_url, filed_at, period_start, period_end, shares
            ) VALUES (
                src.instrument_id, src.holder_cik, src.holder_name, src.holder_identity_key,
                src.ownership_nature, src.source, src.source_document_id, src.source_accession,
                src.source_url, src.filed_at, src.period_start, src.period_end, src.shares
            )
            WHEN NOT MATCHED BY SOURCE AND tgt.instrument_id = ANY(%(ids)s::bigint[]) THEN DELETE
            """,
            {"ids": ids, **insider_ndh_title_class_params(conn, ids)},
        )
        # Batched UPSERT of ownership_refresh_state — one round-trip for
        # the whole batch. Watermarks come from the pre-MERGE snapshot:
        # any instrument with zero observations gets NULL watermark,
        # mirroring the single-instrument helper.
        rows = [(iid, watermarks.get(iid)) for iid in ids]
        cur.executemany(
            """
            INSERT INTO ownership_refresh_state (
                instrument_id, category,
                last_drained_observations_max_ingested_at, last_refresh_attempted_at
            ) VALUES (%s, 'insiders', %s, now())
            ON CONFLICT (instrument_id, category) DO UPDATE SET
                last_drained_observations_max_ingested_at = EXCLUDED.last_drained_observations_max_ingested_at,
                last_refresh_attempted_at = EXCLUDED.last_refresh_attempted_at
            """,
            rows,
        )
    return len(ids)


def refresh_institutions_current_batch(
    conn: psycopg.Connection[Any],
    *,
    instrument_ids: Iterable[int],
) -> int:
    """Batched form of :func:`refresh_institutions_current`.

    See :func:`refresh_insiders_current_batch` for the design contract."""
    ids = _normalise_instrument_ids(instrument_ids)
    if not ids:
        return 0
    with conn.transaction(), conn.cursor() as cur:
        cur.execute("SET LOCAL jit = off")  # #1346 — partition-pruned MERGE too small for JIT; 1.86× verified #1345
        cur.execute(
            """
            SELECT pg_advisory_xact_lock(lk)
              FROM (
                SELECT (hashtextextended('refresh_institutions_current', 0) # iid::bigint) AS lk
                  FROM unnest(%(ids)s::bigint[]) AS iid
                 ORDER BY lk
              ) AS ordered_locks
            """,
            {"ids": ids},
        )
        cur.execute(
            """
            SELECT instrument_id, MAX(ingested_at)
              FROM ownership_institutions_observations
             WHERE instrument_id = ANY(%(ids)s::bigint[])
             GROUP BY instrument_id
            """,
            {"ids": ids},
        )
        watermarks: dict[int, datetime | None] = {int(r[0]): r[1] for r in cur.fetchall()}
        cur.execute(
            """
            MERGE INTO ownership_institutions_current AS tgt
            USING (
                SELECT DISTINCT ON (instrument_id, filer_cik, ownership_nature, exposure_kind)
                    instrument_id, filer_cik, filer_name, filer_type, ownership_nature,
                    source, source_document_id, source_accession, source_url,
                    filed_at, period_start, period_end,
                    shares, market_value_usd, voting_authority, exposure_kind
                FROM ownership_institutions_observations
                WHERE instrument_id = ANY(%(ids)s::bigint[]) AND known_to IS NULL
                ORDER BY
                    instrument_id,
                    filer_cik,
                    ownership_nature,
                    exposure_kind,
                    period_end DESC,
                    filed_at DESC,
                    source_document_id ASC
            ) AS src
            ON tgt.instrument_id = src.instrument_id
               AND tgt.filer_cik = src.filer_cik
               AND tgt.ownership_nature = src.ownership_nature
               AND tgt.exposure_kind = src.exposure_kind
            WHEN MATCHED AND (
                tgt.filer_name, tgt.filer_type,
                tgt.source, tgt.source_document_id, tgt.source_accession, tgt.source_url,
                tgt.filed_at, tgt.period_start, tgt.period_end,
                tgt.shares, tgt.market_value_usd, tgt.voting_authority
            ) IS DISTINCT FROM (
                src.filer_name, src.filer_type,
                src.source, src.source_document_id, src.source_accession, src.source_url,
                src.filed_at, src.period_start, src.period_end,
                src.shares, src.market_value_usd, src.voting_authority
            ) THEN UPDATE SET
                filer_name         = src.filer_name,
                filer_type         = src.filer_type,
                source             = src.source,
                source_document_id = src.source_document_id,
                source_accession   = src.source_accession,
                source_url         = src.source_url,
                filed_at           = src.filed_at,
                period_start       = src.period_start,
                period_end         = src.period_end,
                shares             = src.shares,
                market_value_usd   = src.market_value_usd,
                voting_authority   = src.voting_authority,
                refreshed_at       = now()
            WHEN NOT MATCHED BY TARGET THEN INSERT (
                instrument_id, filer_cik, filer_name, filer_type, ownership_nature,
                source, source_document_id, source_accession, source_url,
                filed_at, period_start, period_end,
                shares, market_value_usd, voting_authority, exposure_kind
            ) VALUES (
                src.instrument_id, src.filer_cik, src.filer_name, src.filer_type, src.ownership_nature,
                src.source, src.source_document_id, src.source_accession, src.source_url,
                src.filed_at, src.period_start, src.period_end,
                src.shares, src.market_value_usd, src.voting_authority, src.exposure_kind
            )
            WHEN NOT MATCHED BY SOURCE AND tgt.instrument_id = ANY(%(ids)s::bigint[]) THEN DELETE
            """,
            {"ids": ids},
        )
        rows = [(iid, watermarks.get(iid)) for iid in ids]
        cur.executemany(
            """
            INSERT INTO ownership_refresh_state (
                instrument_id, category,
                last_drained_observations_max_ingested_at, last_refresh_attempted_at
            ) VALUES (%s, 'institutions', %s, now())
            ON CONFLICT (instrument_id, category) DO UPDATE SET
                last_drained_observations_max_ingested_at = EXCLUDED.last_drained_observations_max_ingested_at,
                last_refresh_attempted_at = EXCLUDED.last_refresh_attempted_at
            """,
            rows,
        )
    return len(ids)


def refresh_funds_current_batch(
    conn: psycopg.Connection[Any],
    *,
    instrument_ids: Iterable[int],
) -> int:
    """Batched form of :func:`refresh_funds_current`.

    See :func:`refresh_insiders_current_batch` for the design contract."""
    ids = _normalise_instrument_ids(instrument_ids)
    if not ids:
        return 0
    with conn.transaction(), conn.cursor() as cur:
        cur.execute("SET LOCAL jit = off")  # #1346 — partition-pruned MERGE too small for JIT; 1.86× verified #1345
        cur.execute(
            """
            SELECT pg_advisory_xact_lock(lk)
              FROM (
                SELECT (hashtextextended('refresh_funds_current', 0) # iid::bigint) AS lk
                  FROM unnest(%(ids)s::bigint[]) AS iid
                 ORDER BY lk
              ) AS ordered_locks
            """,
            {"ids": ids},
        )
        cur.execute(
            """
            SELECT instrument_id, MAX(ingested_at)
              FROM ownership_funds_observations
             WHERE instrument_id = ANY(%(ids)s::bigint[])
             GROUP BY instrument_id
            """,
            {"ids": ids},
        )
        watermarks: dict[int, datetime | None] = {int(r[0]): r[1] for r in cur.fetchall()}
        cur.execute(
            """
            MERGE INTO ownership_funds_current AS tgt
            USING (
                SELECT DISTINCT ON (instrument_id, fund_series_id)
                    instrument_id, fund_series_id, fund_series_name, fund_filer_cik,
                    ownership_nature,
                    source, source_document_id, source_accession, source_url,
                    filed_at, period_start, period_end,
                    shares, market_value_usd, payoff_profile, asset_category
                FROM ownership_funds_observations
                WHERE instrument_id = ANY(%(ids)s::bigint[]) AND known_to IS NULL
                ORDER BY
                    instrument_id,
                    fund_series_id,
                    filed_at DESC,
                    period_end DESC,
                    source_document_id ASC
            ) AS src
            ON tgt.instrument_id = src.instrument_id
               AND tgt.fund_series_id = src.fund_series_id
            WHEN MATCHED AND (
                tgt.fund_series_name, tgt.fund_filer_cik, tgt.ownership_nature,
                tgt.source, tgt.source_document_id, tgt.source_accession, tgt.source_url,
                tgt.filed_at, tgt.period_start, tgt.period_end,
                tgt.shares, tgt.market_value_usd, tgt.payoff_profile, tgt.asset_category
            ) IS DISTINCT FROM (
                src.fund_series_name, src.fund_filer_cik, src.ownership_nature,
                src.source, src.source_document_id, src.source_accession, src.source_url,
                src.filed_at, src.period_start, src.period_end,
                src.shares, src.market_value_usd, src.payoff_profile, src.asset_category
            ) THEN UPDATE SET
                fund_series_name   = src.fund_series_name,
                fund_filer_cik     = src.fund_filer_cik,
                ownership_nature   = src.ownership_nature,
                source             = src.source,
                source_document_id = src.source_document_id,
                source_accession   = src.source_accession,
                source_url         = src.source_url,
                filed_at           = src.filed_at,
                period_start       = src.period_start,
                period_end         = src.period_end,
                shares             = src.shares,
                market_value_usd   = src.market_value_usd,
                payoff_profile     = src.payoff_profile,
                asset_category     = src.asset_category,
                refreshed_at       = now()
            WHEN NOT MATCHED BY TARGET THEN INSERT (
                instrument_id, fund_series_id, fund_series_name, fund_filer_cik,
                ownership_nature, source, source_document_id, source_accession, source_url,
                filed_at, period_start, period_end,
                shares, market_value_usd, payoff_profile, asset_category
            ) VALUES (
                src.instrument_id, src.fund_series_id, src.fund_series_name, src.fund_filer_cik,
                src.ownership_nature, src.source, src.source_document_id, src.source_accession, src.source_url,
                src.filed_at, src.period_start, src.period_end,
                src.shares, src.market_value_usd, src.payoff_profile, src.asset_category
            )
            WHEN NOT MATCHED BY SOURCE AND tgt.instrument_id = ANY(%(ids)s::bigint[]) THEN DELETE
            """,
            {"ids": ids},
        )
        rows = [(iid, watermarks.get(iid)) for iid in ids]
        cur.executemany(
            """
            INSERT INTO ownership_refresh_state (
                instrument_id, category,
                last_drained_observations_max_ingested_at, last_refresh_attempted_at
            ) VALUES (%s, 'funds', %s, now())
            ON CONFLICT (instrument_id, category) DO UPDATE SET
                last_drained_observations_max_ingested_at = EXCLUDED.last_drained_observations_max_ingested_at,
                last_refresh_attempted_at = EXCLUDED.last_refresh_attempted_at
            """,
            rows,
        )
    return len(ids)


def refresh_blockholders_current_batch(
    conn: psycopg.Connection[Any],
    *,
    instrument_ids: Iterable[int],
) -> int:
    """Batched form of :func:`refresh_blockholders_current`.

    See :func:`refresh_insiders_current_batch` for the design contract.
    DISTINCT ON / ORDER BY / ON are prepended with ``instrument_id`` (the
    per-instrument helper omits it as partition-of-one — #1345 PR-A)."""
    ids = _normalise_instrument_ids(instrument_ids)
    if not ids:
        return 0
    with conn.transaction(), conn.cursor() as cur:
        cur.execute("SET LOCAL jit = off")  # #1346 — partition-pruned MERGE too small for JIT; 1.86× verified #1345
        cur.execute(
            """
            SELECT pg_advisory_xact_lock(lk)
              FROM (
                SELECT (hashtextextended('refresh_blockholders_current', 0) # iid::bigint) AS lk
                  FROM unnest(%(ids)s::bigint[]) AS iid
                 ORDER BY lk
              ) AS ordered_locks
            """,
            {"ids": ids},
        )
        cur.execute(
            """
            SELECT instrument_id, MAX(ingested_at)
              FROM ownership_blockholders_observations
             WHERE instrument_id = ANY(%(ids)s::bigint[])
             GROUP BY instrument_id
            """,
            {"ids": ids},
        )
        watermarks: dict[int, datetime | None] = {int(r[0]): r[1] for r in cur.fetchall()}
        cur.execute(
            """
            MERGE INTO ownership_blockholders_current AS tgt
            USING (
                SELECT DISTINCT ON (instrument_id, reporter_cik, ownership_nature)
                    instrument_id, reporter_cik, reporter_name, ownership_nature,
                    submission_type, status_flag,
                    source, source_document_id, source_accession, source_url,
                    filed_at, period_start, period_end,
                    aggregate_amount_owned, percent_of_class
                FROM ownership_blockholders_observations
                WHERE instrument_id = ANY(%(ids)s::bigint[]) AND known_to IS NULL
                ORDER BY
                    instrument_id,
                    reporter_cik,
                    ownership_nature,
                    filed_at DESC,
                    period_end DESC,
                    source_document_id ASC
            ) AS src
            ON tgt.instrument_id = src.instrument_id
               AND tgt.reporter_cik = src.reporter_cik
               AND tgt.ownership_nature = src.ownership_nature
            WHEN MATCHED AND (
                tgt.reporter_name, tgt.submission_type, tgt.status_flag,
                tgt.source, tgt.source_document_id, tgt.source_accession, tgt.source_url,
                tgt.filed_at, tgt.period_start, tgt.period_end,
                tgt.aggregate_amount_owned, tgt.percent_of_class
            ) IS DISTINCT FROM (
                src.reporter_name, src.submission_type, src.status_flag,
                src.source, src.source_document_id, src.source_accession, src.source_url,
                src.filed_at, src.period_start, src.period_end,
                src.aggregate_amount_owned, src.percent_of_class
            ) THEN UPDATE SET
                reporter_name        = src.reporter_name,
                submission_type      = src.submission_type,
                status_flag          = src.status_flag,
                source               = src.source,
                source_document_id   = src.source_document_id,
                source_accession     = src.source_accession,
                source_url           = src.source_url,
                filed_at             = src.filed_at,
                period_start         = src.period_start,
                period_end           = src.period_end,
                aggregate_amount_owned = src.aggregate_amount_owned,
                percent_of_class     = src.percent_of_class,
                refreshed_at         = now()
            WHEN NOT MATCHED BY TARGET THEN INSERT (
                instrument_id, reporter_cik, reporter_name, ownership_nature,
                submission_type, status_flag,
                source, source_document_id, source_accession, source_url,
                filed_at, period_start, period_end,
                aggregate_amount_owned, percent_of_class
            ) VALUES (
                src.instrument_id, src.reporter_cik, src.reporter_name, src.ownership_nature,
                src.submission_type, src.status_flag,
                src.source, src.source_document_id, src.source_accession, src.source_url,
                src.filed_at, src.period_start, src.period_end,
                src.aggregate_amount_owned, src.percent_of_class
            )
            WHEN NOT MATCHED BY SOURCE AND tgt.instrument_id = ANY(%(ids)s::bigint[]) THEN DELETE
            """,
            {"ids": ids},
        )
        rows = [(iid, watermarks.get(iid)) for iid in ids]
        cur.executemany(
            """
            INSERT INTO ownership_refresh_state (
                instrument_id, category,
                last_drained_observations_max_ingested_at, last_refresh_attempted_at
            ) VALUES (%s, 'blockholders', %s, now())
            ON CONFLICT (instrument_id, category) DO UPDATE SET
                last_drained_observations_max_ingested_at = EXCLUDED.last_drained_observations_max_ingested_at,
                last_refresh_attempted_at = EXCLUDED.last_refresh_attempted_at
            """,
            rows,
        )
    return len(ids)


def refresh_treasury_current_batch(
    conn: psycopg.Connection[Any],
    *,
    instrument_ids: Iterable[int],
) -> int:
    """Batched form of :func:`refresh_treasury_current`.

    See :func:`refresh_insiders_current_batch` for the design contract.
    Single-column PK ``(instrument_id)`` — DISTINCT ON already keys on
    ``instrument_id`` and the ON clause is the ``tgt.instrument_id =
    src.instrument_id`` equi-join (lint D1=0). ``treasury_shares IS NOT
    NULL`` filter preserved verbatim."""
    ids = _normalise_instrument_ids(instrument_ids)
    if not ids:
        return 0
    with conn.transaction(), conn.cursor() as cur:
        cur.execute("SET LOCAL jit = off")  # #1346 — partition-pruned MERGE too small for JIT; 1.86× verified #1345
        cur.execute(
            """
            SELECT pg_advisory_xact_lock(lk)
              FROM (
                SELECT (hashtextextended('refresh_treasury_current', 0) # iid::bigint) AS lk
                  FROM unnest(%(ids)s::bigint[]) AS iid
                 ORDER BY lk
              ) AS ordered_locks
            """,
            {"ids": ids},
        )
        cur.execute(
            """
            SELECT instrument_id, MAX(ingested_at)
              FROM ownership_treasury_observations
             WHERE instrument_id = ANY(%(ids)s::bigint[])
             GROUP BY instrument_id
            """,
            {"ids": ids},
        )
        watermarks: dict[int, datetime | None] = {int(r[0]): r[1] for r in cur.fetchall()}
        cur.execute(
            """
            MERGE INTO ownership_treasury_current AS tgt
            USING (
                SELECT DISTINCT ON (instrument_id)
                    instrument_id, ownership_nature,
                    source, source_document_id, source_accession, source_url,
                    filed_at, period_start, period_end, treasury_shares
                FROM ownership_treasury_observations
                WHERE instrument_id = ANY(%(ids)s::bigint[])
                  AND known_to IS NULL
                  AND treasury_shares IS NOT NULL
                ORDER BY
                    instrument_id,
                    period_end DESC,
                    filed_at DESC,
                    source_document_id ASC
            ) AS src
            ON tgt.instrument_id = src.instrument_id
            WHEN MATCHED AND (
                tgt.ownership_nature,
                tgt.source, tgt.source_document_id, tgt.source_accession, tgt.source_url,
                tgt.filed_at, tgt.period_start, tgt.period_end,
                tgt.treasury_shares
            ) IS DISTINCT FROM (
                src.ownership_nature,
                src.source, src.source_document_id, src.source_accession, src.source_url,
                src.filed_at, src.period_start, src.period_end,
                src.treasury_shares
            ) THEN UPDATE SET
                ownership_nature   = src.ownership_nature,
                source             = src.source,
                source_document_id = src.source_document_id,
                source_accession   = src.source_accession,
                source_url         = src.source_url,
                filed_at           = src.filed_at,
                period_start       = src.period_start,
                period_end         = src.period_end,
                treasury_shares    = src.treasury_shares,
                refreshed_at       = now()
            WHEN NOT MATCHED BY TARGET THEN INSERT (
                instrument_id, ownership_nature,
                source, source_document_id, source_accession, source_url,
                filed_at, period_start, period_end, treasury_shares
            ) VALUES (
                src.instrument_id, src.ownership_nature,
                src.source, src.source_document_id, src.source_accession, src.source_url,
                src.filed_at, src.period_start, src.period_end, src.treasury_shares
            )
            WHEN NOT MATCHED BY SOURCE AND tgt.instrument_id = ANY(%(ids)s::bigint[]) THEN DELETE
            """,
            {"ids": ids},
        )
        rows = [(iid, watermarks.get(iid)) for iid in ids]
        cur.executemany(
            """
            INSERT INTO ownership_refresh_state (
                instrument_id, category,
                last_drained_observations_max_ingested_at, last_refresh_attempted_at
            ) VALUES (%s, 'treasury', %s, now())
            ON CONFLICT (instrument_id, category) DO UPDATE SET
                last_drained_observations_max_ingested_at = EXCLUDED.last_drained_observations_max_ingested_at,
                last_refresh_attempted_at = EXCLUDED.last_refresh_attempted_at
            """,
            rows,
        )
    return len(ids)


def refresh_def14a_current_batch(
    conn: psycopg.Connection[Any],
    *,
    instrument_ids: Iterable[int],
) -> int:
    """Batched form of :func:`refresh_def14a_current`.

    See :func:`refresh_insiders_current_batch` for the design contract.
    Carries the 3-clause ESOP-exclusion filter verbatim (shares NOT NULL
    + holder_role != 'esop' + holder_name !~* regex) with the
    ``%(esop_regex)s`` named placeholder coexisting with the ``%(ids)s``
    array — psycopg3 named style throughout, never mixed with positional
    (#843 double-count guard; #1345 PR-A)."""
    ids = _normalise_instrument_ids(instrument_ids)
    if not ids:
        return 0
    with conn.transaction(), conn.cursor() as cur:
        cur.execute("SET LOCAL jit = off")  # #1346 — partition-pruned MERGE too small for JIT; 1.86× verified #1345
        cur.execute(
            """
            SELECT pg_advisory_xact_lock(lk)
              FROM (
                SELECT (hashtextextended('refresh_def14a_current', 0) # iid::bigint) AS lk
                  FROM unnest(%(ids)s::bigint[]) AS iid
                 ORDER BY lk
              ) AS ordered_locks
            """,
            {"ids": ids},
        )
        cur.execute(
            """
            SELECT instrument_id, MAX(ingested_at)
              FROM ownership_def14a_observations
             WHERE instrument_id = ANY(%(ids)s::bigint[])
             GROUP BY instrument_id
            """,
            {"ids": ids},
        )
        watermarks: dict[int, datetime | None] = {int(r[0]): r[1] for r in cur.fetchall()}
        cur.execute(
            """
            MERGE INTO ownership_def14a_current AS tgt
            USING (
                SELECT DISTINCT ON (instrument_id, holder_name_key, ownership_nature)
                    instrument_id, holder_name, holder_name_key, holder_role, ownership_nature,
                    source, source_document_id, source_accession, source_url,
                    filed_at, period_start, period_end,
                    shares, percent_of_class
                FROM ownership_def14a_observations_attributed
                WHERE instrument_id = ANY(%(ids)s::bigint[])
                  AND known_to IS NULL
                  AND shares IS NOT NULL
                  AND holder_role IS DISTINCT FROM 'esop'
                  AND holder_name !~* %(esop_regex)s
                ORDER BY
                    instrument_id,
                    holder_name_key,
                    ownership_nature,
                    period_end DESC,
                    filed_at DESC,
                    source_document_id ASC
            ) AS src
            ON tgt.instrument_id = src.instrument_id
               AND tgt.holder_name_key = src.holder_name_key
               AND tgt.ownership_nature = src.ownership_nature
            WHEN MATCHED AND (
                tgt.holder_name, tgt.holder_role,
                tgt.source, tgt.source_document_id, tgt.source_accession, tgt.source_url,
                tgt.filed_at, tgt.period_start, tgt.period_end,
                tgt.shares, tgt.percent_of_class
            ) IS DISTINCT FROM (
                src.holder_name, src.holder_role,
                src.source, src.source_document_id, src.source_accession, src.source_url,
                src.filed_at, src.period_start, src.period_end,
                src.shares, src.percent_of_class
            ) THEN UPDATE SET
                holder_name        = src.holder_name,
                holder_role        = src.holder_role,
                source             = src.source,
                source_document_id = src.source_document_id,
                source_accession   = src.source_accession,
                source_url         = src.source_url,
                filed_at           = src.filed_at,
                period_start       = src.period_start,
                period_end         = src.period_end,
                shares             = src.shares,
                percent_of_class   = src.percent_of_class,
                refreshed_at       = now()
            WHEN NOT MATCHED BY TARGET THEN INSERT (
                instrument_id, holder_name, holder_name_key, holder_role, ownership_nature,
                source, source_document_id, source_accession, source_url,
                filed_at, period_start, period_end,
                shares, percent_of_class
            ) VALUES (
                src.instrument_id, src.holder_name, src.holder_name_key, src.holder_role, src.ownership_nature,
                src.source, src.source_document_id, src.source_accession, src.source_url,
                src.filed_at, src.period_start, src.period_end,
                src.shares, src.percent_of_class
            )
            WHEN NOT MATCHED BY SOURCE AND tgt.instrument_id = ANY(%(ids)s::bigint[]) THEN DELETE
            """,
            {"ids": ids, "esop_regex": _ESOP_HOLDER_NAME_SQL_REGEX},
        )
        rows = [(iid, watermarks.get(iid)) for iid in ids]
        cur.executemany(
            """
            INSERT INTO ownership_refresh_state (
                instrument_id, category,
                last_drained_observations_max_ingested_at, last_refresh_attempted_at
            ) VALUES (%s, 'def14a', %s, now())
            ON CONFLICT (instrument_id, category) DO UPDATE SET
                last_drained_observations_max_ingested_at = EXCLUDED.last_drained_observations_max_ingested_at,
                last_refresh_attempted_at = EXCLUDED.last_refresh_attempted_at
            """,
            rows,
        )
    return len(ids)


def refresh_esop_current_batch(
    conn: psycopg.Connection[Any],
    *,
    instrument_ids: Iterable[int],
) -> int:
    """Batched form of :func:`refresh_esop_current`.

    See :func:`refresh_insiders_current_batch` for the design contract.
    DISTINCT ON / ON prepended with ``instrument_id`` — ``plan_name``
    alone is not instrument-scoped, so two issuers sharing a generic
    plan name would cross-match without the ``instrument_id`` equi-join
    (#1345 PR-A)."""
    ids = _normalise_instrument_ids(instrument_ids)
    if not ids:
        return 0
    with conn.transaction(), conn.cursor() as cur:
        cur.execute("SET LOCAL jit = off")  # #1346 — partition-pruned MERGE too small for JIT; 1.86× verified #1345
        cur.execute(
            """
            SELECT pg_advisory_xact_lock(lk)
              FROM (
                SELECT (hashtextextended('refresh_esop_current', 0) # iid::bigint) AS lk
                  FROM unnest(%(ids)s::bigint[]) AS iid
                 ORDER BY lk
              ) AS ordered_locks
            """,
            {"ids": ids},
        )
        cur.execute(
            """
            SELECT instrument_id, MAX(ingested_at)
              FROM ownership_esop_observations
             WHERE instrument_id = ANY(%(ids)s::bigint[])
             GROUP BY instrument_id
            """,
            {"ids": ids},
        )
        watermarks: dict[int, datetime | None] = {int(r[0]): r[1] for r in cur.fetchall()}
        cur.execute(
            """
            MERGE INTO ownership_esop_current AS tgt
            USING (
                SELECT DISTINCT ON (instrument_id, plan_name)
                    instrument_id, plan_name, plan_trustee_name, plan_trustee_cik,
                    ownership_nature,
                    source, source_document_id, source_accession, source_url,
                    filed_at, period_start, period_end,
                    shares, percent_of_class
                FROM ownership_esop_observations_attributed
                WHERE instrument_id = ANY(%(ids)s::bigint[]) AND known_to IS NULL
                ORDER BY
                    instrument_id,
                    plan_name,
                    filed_at DESC,
                    period_end DESC,
                    source_document_id ASC
            ) AS src
            ON tgt.instrument_id = src.instrument_id
               AND tgt.plan_name = src.plan_name
            WHEN MATCHED AND (
                tgt.plan_trustee_name, tgt.plan_trustee_cik, tgt.ownership_nature,
                tgt.source, tgt.source_document_id, tgt.source_accession, tgt.source_url,
                tgt.filed_at, tgt.period_start, tgt.period_end,
                tgt.shares, tgt.percent_of_class
            ) IS DISTINCT FROM (
                src.plan_trustee_name, src.plan_trustee_cik, src.ownership_nature,
                src.source, src.source_document_id, src.source_accession, src.source_url,
                src.filed_at, src.period_start, src.period_end,
                src.shares, src.percent_of_class
            ) THEN UPDATE SET
                plan_trustee_name  = src.plan_trustee_name,
                plan_trustee_cik   = src.plan_trustee_cik,
                ownership_nature   = src.ownership_nature,
                source             = src.source,
                source_document_id = src.source_document_id,
                source_accession   = src.source_accession,
                source_url         = src.source_url,
                filed_at           = src.filed_at,
                period_start       = src.period_start,
                period_end         = src.period_end,
                shares             = src.shares,
                percent_of_class   = src.percent_of_class,
                refreshed_at       = now()
            WHEN NOT MATCHED BY TARGET THEN INSERT (
                instrument_id, plan_name, plan_trustee_name, plan_trustee_cik,
                ownership_nature,
                source, source_document_id, source_accession, source_url,
                filed_at, period_start, period_end,
                shares, percent_of_class
            ) VALUES (
                src.instrument_id, src.plan_name, src.plan_trustee_name, src.plan_trustee_cik,
                src.ownership_nature,
                src.source, src.source_document_id, src.source_accession, src.source_url,
                src.filed_at, src.period_start, src.period_end,
                src.shares, src.percent_of_class
            )
            WHEN NOT MATCHED BY SOURCE AND tgt.instrument_id = ANY(%(ids)s::bigint[]) THEN DELETE
            """,
            {"ids": ids},
        )
        rows = [(iid, watermarks.get(iid)) for iid in ids]
        cur.executemany(
            """
            INSERT INTO ownership_refresh_state (
                instrument_id, category,
                last_drained_observations_max_ingested_at, last_refresh_attempted_at
            ) VALUES (%s, 'esop', %s, now())
            ON CONFLICT (instrument_id, category) DO UPDATE SET
                last_drained_observations_max_ingested_at = EXCLUDED.last_drained_observations_max_ingested_at,
                last_refresh_attempted_at = EXCLUDED.last_refresh_attempted_at
            """,
            rows,
        )
    return len(ids)
