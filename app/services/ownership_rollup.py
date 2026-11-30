"""Tier 0 ownership rollup (#789, parent #788).

Cross-channel deduped ownership snapshot for one instrument, derived
from Form 4 + Form 3 + 13D/G + DEF 14A + 13F under the SEC Rule
13d-3 beneficial-ownership semantic. Single denominator
(``shares_outstanding`` from XBRL DEI), explicit
``Public / unattributed`` residual wedge, and a coverage banner that
distinguishes *float concentration* from *universe coverage* — see
``docs/superpowers/specs/2026-05-03-ownership-tier0-and-cik-history-design.md``
for the full design.

Two ship-blockers from the codex audit (2026-05-03) that this module
closes:

  * **Wrong denominator** — the prior frontend math used
    ``shares_outstanding + treasury_shares``; the canonical
    denominator is ``shares_outstanding`` only, with treasury
    rendered as a separate wedge stacked on top of the ring.
    "On top" is a DRAWING instruction, not an arithmetic one:
    treasury is outside the denominator, outside the residual
    (#2217) and outside the CSV's additive reconciliation, where
    it is a ``__memo:treasury__`` row.
  * **No cross-channel dedup** — the prior pipeline summed Form 4 +
    13D/A + 13F + DEF 14A as a partition (e.g. Cohen on GME read as
    ~75M shares because his Form 4 cumulative AND his 13D/A row
    both contributed). Dedup priority is
    ``form4 > form3 > 13d/g > def14a > 13f`` per CIK match, with
    DEF 14A enriched via :mod:`app.services.holder_name_resolver`
    before dedup runs (DEF 14A has no filer_cik in the schema).

The reader uses :func:`app.db.snapshot.snapshot_read` at the FastAPI
handler layer to keep every read inside one REPEATABLE READ
transaction so the per-slice numbers, residual, and coverage all
reconcile.
"""

from __future__ import annotations

import functools
import logging
import re
from collections import Counter
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from types import MappingProxyType
from typing import Any, Final, Literal

import psycopg
import psycopg.rows

from app.services.holder_name_resolver import resolve_holder_to_filer
from app.services.insider_transactions import form4_retention_cutoff, form4_title_match
from app.services.institutional_families import (
    InstitutionalFamily,
    resolve_family,
)
from app.services.instrument_history import (
    SymbolHistoryEntry,
    historical_symbols_for,
)

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Public dataclasses (mirrored to Pydantic models in the API layer)
# ---------------------------------------------------------------------------


SliceCategory = Literal[
    "insiders",
    "blockholders",
    "institutions",
    "etfs",
    "def14a_unmatched",
    "funds",
    "esop",
    # #2215. NOT a seventh kind of holder: the 13D/G channel of an owner whose
    # cross-channel MAX was won by another source, so their >5% beneficial
    # position is rendered under ``insiders`` / ``institutions`` / ``etfs``
    # instead. Without it the ``blockholders`` category is simply absent, and
    # "no 13D/G filer holds >5%" is indistinguishable from "one does, but their
    # 13F won the dedup" — opposite conclusions from an identical rendering.
    "blockholders_restated",
]
SourceTag = Literal["form4", "form3", "13d", "13g", "def14a", "13f", "nport"]
CoverageState = Literal["no_data", "red", "unknown_universe", "amber", "green"]

# Denominator-basis tag per spec
# `docs/superpowers/specs/2026-05-04-ownership-full-decomposition-design.md`
# §"Target chart decomposition". `pie_wedge` slices contribute to the
# residual / concentration math (sum to ≤ shares_outstanding). Memo
# overlays render as additional surface area without affecting the
# pie — used by the funds slice (N-PORT rows are fund-level detail
# INSIDE the 13F-HR institutional aggregate; counting them additively
# would double-count) and the esop slice (#961; DEF 14A plan-trustee
# rows are a Rule 13d-3 deemed-ownership disclosure, same basis as
# def14a_unmatched — not a distinct institutional holding). Future
# DRS / short-interest overlays land here too.
#   * ``institution_subset`` — fund-level detail inside the 13F-HR
#     institutional aggregate (funds / N-PORT, #919).
#   * ``proxy_disclosure`` — DEF 14A "Security Ownership of Certain
#     Beneficial Owners" rows (#1659), including ESOP/employee-benefit-
#     plan rows (#961). A Rule 13d-3 deemed-ownership disclosure (SEC
#     Item 403) where the same securities are listed under multiple
#     owners (control groups, parent/sub, spouse attribution, "all
#     officers as a group" aggregates, plan trustees) — overlapping,
#     NOT additive. The real holders are already counted + de-duplicated
#     via 13D/G, 13F, Form 4; the proxy is a cross-check, not a wedge
#     (reverses #1627's additive treatment — see data-engineer I14/I16).
DenominatorBasis = Literal[
    "pie_wedge",
    "institution_subset",
    "proxy_disclosure",
    # #2215. The slice restates shares that a PIE-WEDGE slice of this same
    # rollup already counts once, under the channel that lost the Rule 13d-3
    # cross-channel MAX in :func:`_reconcile_owner_once`. Distinct from
    # ``institution_subset`` (finer-grained detail INSIDE one slice's aggregate)
    # and from ``proxy_disclosure`` (a separate Item 403 disclosure of holders
    # we could not match): here the owner IS matched and IS rendered — just in
    # another category.
    "cross_channel_restatement",
]

# Why an ``OwnershipRollup.no_data`` payload carries no usable denominator.
# ``absent`` — no shares-outstanding row on file at all.
# ``stale_denominator`` — a row exists but its ``as_of`` is too old to use
#   (the #1581 dual-class dimension-only trap, or an ingest-coverage gap);
#   percentages would be nonsense against it, so we suppress them.
# ``partial_class_denominator`` — a FRESH row exists but it does not cover the
#   whole entity (#2232): the issuer files no cover-page DEI count at all, and a
#   single disclosed beneficial owner exceeds the figure we would divide by.
# ``superseded_denominator`` — a cover-page row exists, but a holder's position
#   dated AFTER it is larger than the whole count (#2232): shares were issued since
#   (a listing, a merger) or the count was tagged wrongly.
NoDataReason = Literal["absent", "stale_denominator", "partial_class_denominator", "superseded_denominator"]


@dataclass(frozen=True)
class DroppedSource:
    """Provenance for a losing source in the dedup race. Surfaces in
    the provenance footer so the operator can see "Form 4 won; the
    13D/A you'd expect to see also reports 36.85M for the same
    filer". One row per losing source per holder.

    ⚠ ``filer_cik`` / ``filer_name`` are the identity that FILED this entry,
    which is NOT always the holder it hangs on (#3189 finding 15). Four passes
    append another identity's rows to a representative — the same-accession
    collapse (#1764), the Section-16 control group (#1652/#2230), the 13D/G
    group collapse (#1645) and the institutional family (#1644/#1649) — all
    correct arithmetic under Rule 13d-5(b)(1) / 16a-1(a)(2), all of them ONE
    block counted once. Before these fields existed, every consumer that
    published a dropped entry stamped the representative's name on another
    person's accession. Compare with :func:`_identity_key`, the same key the
    reconciliation passes group by; never assume ``rep.filer_cik``.

    ⚠ One granularity seam is pre-existing and deliberate: for a collapsed
    institutional FAMILY the identity is the family HOLDER's own pair — which is
    ``(winning constituent's filer_cik, family display_name)``, because the pass
    has no separate family CIK and a family is ONE unit of account (I16) — while
    ``accession_number`` cites the constituent whose filing the figure was read
    from, and ``shares`` is the family channel total rather than that row's."""

    source: SourceTag
    accession_number: str
    shares: Decimal
    as_of_date: date | None
    edgar_url: str | None  # Provenance link to the SEC archive index
    filer_cik: str | None  # Identity that filed THIS entry — see the ⚠ above
    filer_name: str


@dataclass(frozen=True)
class FamilyMember:
    """One constituent row inside a collapsed institutional family
    (#1644 + #1649). Display-only breakdown for the L2 filer table — a
    family's individual 13F sub-CIK holdings, carried on the family
    :class:`Holder` so the operator still sees which entities filed.

    NOT re-summed into residual / concentration: the family Holder's
    ``shares`` already IS the family figure (the within-channel
    aggregation), so these members are a breakdown, not additive shares."""

    filer_cik: str | None
    filer_name: str
    shares: Decimal
    source: SourceTag
    accession_number: str
    edgar_url: str | None
    as_of_date: date | None


@dataclass(frozen=True)
class CorrectionApplied:
    """A machine-readable record of a figure-changing correction applied at
    rollup-read time. The first kind (#1639) is ``suppressed_by_13f_nt``: a
    filer's stale 13F-HR was excluded because the filer filed a 13F-NT for a
    later quarter.

    This is the structured down-payment on the ownership machine-trust contract
    (#1647): a decision agent (or operator) sees not just the corrected figure
    but WHY it changed — which filer, how many shares left the institutions
    slice, and which channel folded. Distinct from :class:`DroppedSource` (which
    records same-owner dedup losers that are still counted once); a correction
    here REMOVES shares from the total.

    Closed ``kind`` vocab:
      * ``suppressed_by_13f_nt`` (#1639) — a filer's stale 13F-HR removed because
        the filer filed a 13F-NT for a later quarter. NT-specific fields set.
      * ``superseded_by_later_13f_hr`` (#2229) — a filer's stale 13F-HR removed
        because the filer filed a LATER holdings report that omits this security.
        Form 13F SI 5b makes a holdings report a complete statement of the Manager's
        §13(f) holdings, so the omission is affirmative evidence of an exit. Distinct
        from ``suppressed_by_13f_nt``: the Notice says the filer holds nothing
        reportable at all, this says it no longer holds THIS security. A row matching
        both is reported only under the NT kind. ``superseded_period`` set, NT fields
        None; the winning period is in ``detail``.
      * ``def14a_restates_institution`` (#1644) — a proxy 5%-holder figure folded
        under a larger 13F family sum (the channel restated, did not add).
      * ``institutional_family_collapse`` (#1649) — a family's 13F shell figure
        folded under a larger proxy/13G consolidated figure (gap-fill).
      * ``blockholder_group_collapse`` (#1645) — a Rule 13d-5 group's members each
        reported the same aggregate stake on separate 13D/G accessions; the group is
        counted once at MAX and the other members are folded. ``source_channel`` ==
        ``winning_source`` (intra-blockholder-channel collapse); the per-member fold
        detail is in ``detail`` + the surviving holder's ``dropped_sources``.
      * ``insider_beyond_form4_retention`` (#2788) — a Form 4 row whose SEC filing date
        precedes ``form4_retention_cutoff()`` removed from the insiders slice. NOT a claim
        that the holder sold: Form 4 is transaction-triggered, so silence is not evidence
        of an exit (unlike ``superseded_by_later_13f_hr``, which rests on Form 13F SI 5b
        making a holdings report a COMPLETE statement). It is the read side of the ingest
        retention cap #1233 §4.3 already enforces on every Form 4 writer — we no longer
        hold in-retention evidence of the position, so we stop asserting it, per the #790
        posture that the truthful state beats a fabricated one. ``superseded_period`` is
        the removed row's own period; NT fields None.
      * ``insider_control_group_collapse`` (#1652) — a sponsor's GP/LP chain reported the
        same deemed block under many related CIKs across Form 4 / Form 3 / 13D / 13G; the
        cross-channel group is counted once (insiders slice) and the other members folded.
        Folded member CIK+name+shares live in ``detail``.
      * ``cofiler_group_collapse`` (#3227) — a clique of identities that co-filed joint
        accessions counted once, at its largest member (a declared lower bound of the Rule
        13d-5(b)(1)(i) union; ``detail`` states the SUM beside it and the links). The folded
        members' rows are on the keeper's ``dropped_sources``.

    The NT-specific fields are ``Optional`` for the #1644/#1649/#1645 kinds (no NT
    quarters). The generic ``family_id`` / ``source_channel`` (the folded channel)
    / ``winning_source`` / ``winning_accession`` / ``detail`` make every kind's
    provenance non-lossy (Codex spec review F8). ``filer_cik`` is nullable: a
    proxy-name-only fold has no CIK."""

    kind: str
    filer_name: str
    shares_removed: Decimal
    filer_cik: str | None = None
    # NT-specific (suppressed_by_13f_nt only)
    superseded_period: date | None = None  # the excluded HR's quarter
    winning_nt_period: date | None = None  # the Notice quarter that superseded it
    winning_nt_accession: str | None = None
    # Generic provenance (all kinds)
    family_id: str | None = None
    source_channel: SourceTag | None = None  # the losing/folded channel
    winning_source: SourceTag | None = None
    winning_accession: str | None = None
    detail: str = ""


@dataclass(frozen=True)
class HolderLot:
    """One additive Section-16 lot (``direct`` / ``indirect``) of an owner
    collapsed to a single display line (#1942). Display-only drilldown breakdown:
    the lots SUM to the parent :class:`Holder`'s ``shares`` (Form 4 General
    Instruction 4(b) reports direct/indirect on separate lines; #905 keeps them
    additive), so they are NOT counted again. Distinct from ``family_members``
    (13F sub-CIKs of one manager family) and ``dropped_sources`` (channels NOT
    counted in the figure)."""

    ownership_nature: str | None
    shares: Decimal
    source: SourceTag
    accession_number: str
    edgar_url: str | None
    as_of_date: date | None
    # This lot's own :attr:`Holder.joint_filing_lines` (#3227 item 4), so the marker
    # names the lot it applies to rather than the summed owner figure.
    joint_filing_lines: int = 0


@dataclass(frozen=True)
class Holder:
    """A canonical holder after cross-channel dedup. ``winning_source``
    decides which slice this holder lands in (insiders /
    blockholders / institutions / etfs)."""

    filer_cik: str | None
    filer_name: str
    shares: Decimal
    pct_outstanding: Decimal
    winning_source: SourceTag
    winning_accession: str
    winning_edgar_url: str | None  # Direct link to the SEC archive index
    as_of_date: date | None
    filer_type: str | None  # 13F filer-type tag; None for non-13F survivors
    dropped_sources: tuple[DroppedSource, ...]
    # Constituent rows of a collapsed institutional family (#1644 + #1649);
    # display-only breakdown, NOT additive. Empty for ordinary holders.
    family_members: tuple[FamilyMember, ...] = ()
    # Form 4/3 ownership nature (``direct`` / ``indirect`` / ``beneficial``);
    # carried so :func:`_source_rows_and_total` can apply the within-source
    # additive-vs-overlapping regime (#905 / prevention-log 1835). ``None`` for
    # holders where nature is not meaningful (13F / family reps / treasury).
    ownership_nature: str | None = None
    # Form 3/4 relationship box "10% Owner" checkbox, carried from the winning
    # candidate so :func:`_reconcile_insider_control_groups` can gate the
    # deemed-chain tier on it (#2230). ``False`` for every non-Section-16 holder.
    is_ten_percent_owner: bool = False
    # ``True`` when this holder's ``ownership_nature`` came from Form 4/3 Table I
    # column 5 rather than from the DERA insider dataset's relationship flags
    # (#2386). ``ownership_nature`` has four writers and only three agree on its
    # meaning, so any read-path branch on the string must also check this flag —
    # see :func:`_is_deemed_chain`. ``False`` for every non-Section-16 holder.
    nature_from_table_i: bool = False
    # Per-lot breakdown when this owner's additive Section-16 lots (direct +
    # indirect) were collapsed to one display line (#1942). Display-only; the
    # lots SUM to ``shares`` (already counted once). Empty for single-lot owners.
    lots: tuple[HolderLot, ...] = ()
    # DEF 14A proxy role tag (``officer`` / ``director`` / ``principal`` /
    # ``group``), parser-derived from the SEC Item 403 sub-table the holder
    # appeared in (#2121). DISPLAY-LABEL ONLY — populated solely on the
    # non-additive ``def14a_unmatched`` memo overlay (never on matched holders
    # that land in insiders/blockholders), and never used in additive math: the
    # ``group`` row is the Item 403(b) "all directors & officers as a group"
    # aggregate of the individual rows, so summing it double-counts (I21/#1659).
    # ``None`` for every non-DEF-14A holder and for unlabelled proxy rows.
    holder_role: str | None = None
    # #3227 item 4 — non-zero when this figure was read from a joint Form 3/4/5 holdings
    # accession on which the owner has this many Table I lines. A joint filing names no
    # holder per line, so those lines are not attributed or summed; this is the visible
    # form of that refusal, NOT a claim the figure is understated (a line may be another
    # class, or the entity's whole holding). Taken from the winning row. A lot-collapsed
    # holder carries the largest of its lots' and each :class:`HolderLot` its own, so a
    # consumer can tell which counted component the flag belongs to. 0 otherwise.
    joint_filing_lines: int = 0
    # #3349 — ``True`` when this ``indirect`` row restates the same owner's ``direct`` block
    # on a joint accession (``_INSIDER_JOINT_DIRECT_LINES_SQL``), so it is never counted:
    # :func:`_source_rows_and_total` folds it into provenance. ``False`` otherwise.
    joint_di_restatement: bool = False
    # #3886 — the Form 4/3 Table I line balances that sum to ``shares`` when the observation
    # is a sum of ≥2 lines (#3227's line, vehicle, holding and mixed sums), so
    # :func:`_reconcile_insider_line_components` can match one line against another holder's
    # block. Empty for a one-line figure and for every non-Section-16 holder.
    line_components: tuple[Decimal, ...] = ()


@dataclass(frozen=True)
class OwnershipSlice:
    """One slice on the ownership card (insiders, blockholders, etc.).
    ``filer_count`` is the number of *deduped* holders contributing
    to ``total_shares`` — a category that resolved 7 holders shows
    7 here even when the underlying 13F filings had option exposure
    rows on top of the equity rows.

    ``denominator_basis`` (added with the funds slice in #919) tags
    whether this slice is part of the pie wedges that sum to
    shares_outstanding (``pie_wedge``) or a memo overlay rendered
    alongside the pie without contributing to its math
    (``institution_subset``). The residual + concentration computations
    only sum slices marked ``pie_wedge``."""

    category: SliceCategory
    label: str
    total_shares: Decimal
    pct_outstanding: Decimal
    filer_count: int
    dominant_source: SourceTag | None
    holders: tuple[Holder, ...]
    denominator_basis: DenominatorBasis = "pie_wedge"
    # As-of coherence envelope (#1647 part 1). The as-of span of this slice's
    # deduped holders, so a machine consumer can see the figure sums across
    # quarters (98.2% of dev instruments mix ≥2 13F quarters in the
    # institutions slice). Computed in :func:`_build_slice` from each holder's
    # ``as_of_date`` PLUS its ``family_members`` as-of dates — a collapsed
    # family is one Holder whose own ``as_of_date`` is ``min(member dates)``,
    # so looking only at the holder would hide an intra-family quarter spread
    # (Codex ckpt-1). NULL-as_of holders are ignored; an all-NULL slice keeps
    # the defaults (None / 0 / False).
    as_of_min: date | None = None
    as_of_max: date | None = None
    distinct_quarters: int = 0
    mixed_period: bool = False


@dataclass(frozen=True)
class ShortInterestCover:
    """The pie overage fits inside FINRA short interest (#2226).

    Form 13F reports LONG positions only (SEC 13F FAQ Q41) and a lender keeps
    reporting the shares it has loaned while the borrower does not (Q42). The short
    seller sells those borrowed shares to a buyer, who reports them too — so the
    same shares appear on two 13F-HRs and institutional totals can exceed shares
    outstanding by up to the open short interest without any error on our side.
    Set only when ``overage_shares <= short_interest_shares``; it attributes the
    overage, it does not prove the cause."""

    short_interest_shares: Decimal
    settlement_date: date
    overage_shares: Decimal


@dataclass(frozen=True)
class ResidualBlock:
    """``Public / unattributed`` wedge. ``oversubscribed=True`` when the
    deduped pie-wedge slices exceed shares_outstanding; residual clamps to 0
    in that case and the frontend renders the warning bar. Treasury is NOT
    part of this comparison — shares outstanding already excludes it (#2217).

    ⚠ The cause is NOT asserted as "stale 13F + fresh Form 4" (#2226). On
    2026-09-23 that mix explained a minority of the 1,888 oversubscribed
    instruments; the rest are short-lending double counts (see
    ``short_interest_cover``), 13F filers that stopped filing, and insider
    attribution. ``short_interest_cover`` is the one cause the read path can
    attribute from data."""

    shares: Decimal
    pct_outstanding: Decimal
    label: str
    tooltip: str
    oversubscribed: bool
    short_interest_cover: ShortInterestCover | None = None


@dataclass(frozen=True)
class CategoryCoverage:
    known_filers: int
    estimated_universe: int | None
    pct_universe: Decimal | None
    state: CoverageState
    # Honest machine completeness flag (#1647 part 2, shippable half).
    # ``True`` ⇔ no real filer-universe estimate exists for this category
    # (``estimated_universe is None``) → the figure is a floor, not a measured
    # share of a known universe. A real seeded ``estimate == 0`` (vacuously-
    # green, "we know the SEC universe here is empty") is NOT an estimate.
    # The real ``coverage_ratio`` gate is blocked on the per-instrument 13F
    # universe-count ingest → DEFERRED #790. Derived in :func:`_compute_coverage`.
    is_estimate: bool = True


@dataclass(frozen=True)
class CoverageReport:
    state: CoverageState
    categories: dict[str, CategoryCoverage]


@dataclass(frozen=True)
class ConcentrationInfo:
    """Float concentration shown as an info chip — NOT the banner
    driver. ``pct_outstanding_known`` is sum of deduped slices
    over outstanding; treasury is excluded from the numerator
    because the issuer doesn't 'invest' in itself."""

    pct_outstanding_known: Decimal
    info_chip: str


@dataclass(frozen=True)
class Def14ADriftInfo:
    """DEF 14A vs Form 4 cumulative drift summary for the chip (#966).

    Built from ``def14a_drift_alerts`` (written by
    ``def14a_drift.detect_drift`` at the ingest/rewash/weekly loci) —
    a read-only summary, never a detector invocation. ``info``-severity
    alerts (unmatched proxy names) are EXCLUDED: that population is
    already visible as the ``def14a_unmatched`` slice, and a chip
    restating it would double-signal. Drift is a COVERAGE-INTEGRITY
    signal (missed/late Form 4s, ingest gap) — never a holdings
    correction (Item 403 vs Section 16(a) restate the same shares;
    prevention-log #1851/#1852)."""

    worst_severity: Literal["warning", "critical"]
    alert_count: int
    chip: str
    holders: tuple[str, ...]  # top 3 holder names by |drift_pct| DESC


@dataclass(frozen=True)
class NonvestedAwardsInfo:
    """Unvested RSU/PSU memo line (#844) — absolute count from the latest
    10-K's ASC 718 note via the FSNDS loader (axis ``award_type``). Overlay
    ONLY: RSUs are not outstanding until vested, so this never joins the
    pie/residual/concentration. ``label`` is server-owned copy
    ("unvested RSUs" / "unvested awards" / "unvested <member>") chosen by
    ``select_nonvested_memo`` — the axis is non-additive (award types mix
    with plan names) so the figure is a single row, never a Σ."""

    shares: Decimal
    label: str
    period_end: date
    source_accession: str


@dataclass(frozen=True)
class DrsInfo:
    """Issuer-disclosed registered-vs-street (DRS) split (#844 PR-2) —
    overlay chip for the curated cohort (drs_disclosure.DRS_DISCLOSURE_CIKS).
    Voluntary narrative disclosure: absent for non-cohort instruments (no
    fabricated "0 DRS" state) and suppressed once the latest disclosure is
    older than 400 days (annual 10-K cadence + slack) — a parser miss on a
    newer filing degrades to visible absence, never a silently-stale
    "current" figure."""

    registered_shares: Decimal
    registered_pct: Decimal | None
    street_shares: Decimal | None
    street_pct: Decimal | None
    holders_of_record: int | None
    as_of_date: date
    source_accession: str


@dataclass(frozen=True)
class SanityChecks:
    """Raw plausibility facts over the pie-wedge slices (#1647 part 4).

    NOT pass/fail thresholds — measurable facts a decision agent or operator
    can reason over to catch the NEXT silent inflation bug. The only guard
    today (``residual.oversubscribed``) cannot express sub-residual
    granularity, so it never trips on a sub-100% inflation like #1639 (AAPL
    44.4%). Memo-overlay slices (``denominator_basis != "pie_wedge"``) are
    excluded everywhere — they are already-counted detail.

      * ``max_distinct_quarters`` — worst per-slice as-of spread; >1 means at
        least one slice sums filings from different quarters.
      * ``institutions_pct`` — Σ pie-wedge institutions+etfs / outstanding.
      * ``institutions_over_100pct`` — institutions own >100% (impossible).
      * ``largest_single_holder_pct`` — biggest single deduped pie-wedge
        holder / outstanding (a collapsed family is one holder, so this is
        the committee's "single-family plausibility").
      * ``any_pie_slice_over_100pct`` — any single slice exceeds 100%.

    ``outstanding <= 0`` → all pct ``Decimal(0)``, both booleans ``False``."""

    max_distinct_quarters: int
    institutions_pct: Decimal
    institutions_over_100pct: bool
    largest_single_holder_pct: Decimal
    any_pie_slice_over_100pct: bool

    @classmethod
    def empty(cls) -> SanityChecks:
        """Zeroed checks for the ``no_data`` path (no slices to measure)."""
        return cls(
            max_distinct_quarters=0,
            institutions_pct=Decimal(0),
            institutions_over_100pct=False,
            largest_single_holder_pct=Decimal(0),
            any_pie_slice_over_100pct=False,
        )


@dataclass(frozen=True)
class BannerCopy:
    state: CoverageState
    variant: Literal["error", "warning", "info", "success"]
    headline: str
    body: str


@dataclass(frozen=True)
class SharesOutstandingSource:
    accession_number: str | None
    concept: str | None
    form_type: str | None
    edgar_url: str | None  # Pre-computed archive index URL, NULL when accession is null


@dataclass(frozen=True)
class DualClassDenominator:
    """Honest-degradation marker (#1646): this instrument is one share class of a
    multi-class issuer whose classes share a single SEC CIK (GOOG/GOOGL, BRK.A/
    BRK.B), but the only shares-outstanding figure on file is the issuer's
    **combined all-class** count.

    The per-class ``dei:EntityCommonStockSharesOutstanding`` exists only in the
    per-filing XBRL instance, tagged with a ``us-gaap:StatementClassOfStockAxis``
    member — the SEC companyfacts/companyconcept API strips those dimensional
    facts, so for a multi-class issuer the per-class count is absent from our
    pipeline entirely (only the combined us-gaap ``CommonStockSharesOutstanding``
    survives). The precise per-class denominator rides on #1590 (DERA FSDS, whose
    ``num.tsv`` carries the dimensional ``segments`` column).

    Consequence: every percentage in this rollup is a combined-basis **lower
    bound** — the true per-class concentration is higher. The numerators are
    per-class-correct for the CUSIP-resolved channels (institutions / insiders /
    blockholders); only the denominator is coarse. This field flags the caveat so
    the chart's percentages are not silently misread as per-class figures. It
    removes no shares and is therefore NOT a :class:`CorrectionApplied`."""

    cik: str
    # All traded classes sharing the CIK (incl. self), symbol-sorted. Class B and
    # other untraded classes are absent — they have no ``instruments`` row.
    sibling_symbols: tuple[str, ...]
    note: str  # Server-owned copy for the FE caveat callout (single source).


@dataclass(frozen=True)
class PerClassDenominator:
    """The rollup was divided by a VERIFIED per-class share count from the SEC
    DERA FSDS (``instrument_class_shares_outstanding``, sql/200), not the issuer's
    combined all-class count — so every percentage is per-class-true and the #1646
    :class:`DualClassDenominator` caveat is SUPERSEDED (the two are mutually
    exclusive: when this is set, ``dual_class_denominator`` is None).

    Provenance only — it changes the operative denominator but removes no shares,
    so it is NOT a :class:`CorrectionApplied` (whose contract is share removal).
    The read-path applies it only when the fail-closed guards pass (period
    coherence with the combined ``shares_outstanding_as_of``; ``0 < per_class <
    combined``; no pie-wedge holder exceeds the per-class count); otherwise the
    combined denominator + the #1646 caveat are preserved (#788 per-class spec)."""

    cik: str
    class_member: str  # FSDS ClassOfStock localname (CommonClassA / CapitalClassC / …)
    period_end: date  # FSDS class period; == the combined as_of by the read-path guard
    per_class_shares: Decimal  # the denominator actually used
    combined_shares: Decimal  # what #1646 would have divided by (transparency)
    source_adsh: str
    source_fsds_qtr: str
    note: str  # Server-owned copy for the FE info callout (single source).


@dataclass(frozen=True)
class DenominatorCrossCheck:
    """Independent tie-out of the operative shares-outstanding denominator to a
    SECOND SEC-native figure (#1647 part 5). The denominator is the highest-leverage
    number in the rollup (every wedge % divides by it) and the one figure the as-of
    coherence (pt1) + sanity (pt4) layers structurally CANNOT validate: a
    wrong-but-self-consistent denominator (#1646's 2x dual-class error) passes every
    internal check. This reconciles it against an independent SEC disclosure of the
    same quantity, as facts (NOT a gate — it never changes a share count).

    ``primary_value`` / ``comparison_value`` are THE TWO FIGURES THIS CHECK COMPARES —
    NOT necessarily the rollup's operative denominator, so ``pct_diff`` is one uniform
    formula across methods. ``primary_concept`` names which is which:

      * ``independent_concept`` — single-class: ``primary`` = the denominator used
        (us-gaap ``CommonStockSharesOutstanding`` balance-sheet OR dei
        ``EntityCommonStockSharesOutstanding`` cover-page); ``comparison`` = the OTHER
        SEC concept, the row nearest ``primary``'s period (they are inherently
        different instants — cover-page is dated weeks after quarter-end — so
        ``as_of_delta_days`` surfaces the skew). A genuine independent cross-source.
      * ``per_class_subset_bound`` — dual-class: ``primary`` = Σ resolved per-class
        FSDS counts (sibling instruments); ``comparison`` = the combined all-class
        us-gaap count at the same FSDS instant. NOT independent (same FSDS family;
        omits untraded Class B) — only flags the IMPOSSIBLE (sum > combined). The
        operative per-class denominator was already cross-source-verified at #1623
        ingest + is structurally guarded (``_should_use_class_denominator``); this is
        a thin backstop. The rollup's actual per-class denominator is in
        ``OwnershipRollup.per_class_denominator``, not duplicated here.
      * ``unavailable`` — no_data / ``outstanding <= 0`` / no comparison figure on file
        / ``comparison_value <= 0``.

    The aggregate ownership PERCENTAGES (institutions / insiders / blockholders) have
    NO independent source — every vendor sums the same SEC 13F/Form 4/13D filings and
    disagrees only by method (GOOGL: Fintel 84.99% vs ours 79.78%). That single-source
    fact is a global contract truth documented in the metrics-analyst skill, NOT a
    per-response field."""

    method: Literal["independent_concept", "per_class_subset_bound", "unavailable"]
    primary_value: Decimal | None
    primary_concept: str | None
    comparison_value: Decimal | None
    comparison_concept: str | None
    primary_as_of: date | None
    comparison_as_of: date | None
    as_of_delta_days: int | None
    pct_diff: Decimal | None  # (primary_value - comparison_value) / comparison_value — uniform
    status: Literal["agrees", "minor_skew", "diverges", "plausible", "unavailable"]
    note: str  # Server-owned copy for the FE provenance caption (single source).

    @classmethod
    def unavailable(cls) -> DenominatorCrossCheck:
        """No comparison figure on file (no_data path, dimension-stripped dual-class
        with no combined sibling sum, thin single-concept issuer, or outstanding<=0)."""
        return cls(
            method="unavailable",
            primary_value=None,
            primary_concept=None,
            comparison_value=None,
            comparison_concept=None,
            primary_as_of=None,
            comparison_as_of=None,
            as_of_delta_days=None,
            pct_diff=None,
            status="unavailable",
            note="No independent SEC figure on file to cross-check the share-count denominator.",
        )


@dataclass(frozen=True)
class OwnershipRollup:
    symbol: str
    instrument_id: int
    shares_outstanding: Decimal | None
    shares_outstanding_as_of: date | None
    shares_outstanding_source: SharesOutstandingSource
    treasury_shares: Decimal | None
    treasury_as_of: date | None
    slices: tuple[OwnershipSlice, ...]
    residual: ResidualBlock
    concentration: ConcentrationInfo
    coverage: CoverageReport
    banner: BannerCopy
    # Historical symbols from ``instrument_symbol_history`` (#794
    # frontend finish, Batch 7 of #788). Empty for instruments
    # without a backfilled chain. Frontend renders a "Filed as X"
    # callout when the chain includes any symbol other than the
    # current one — useful for BBBY → BBBYQ ticker-change cases
    # where filings under the prior symbol still belong to this
    # instrument.
    historical_symbols: tuple[SymbolHistoryEntry, ...]
    computed_at: datetime
    # Figure-changing corrections applied at read time (#1639 / #1647). Today:
    # 13F-NT supersessions. Empty when no correction fired. First-class
    # structured JSON (NOT only the CSV ``__suppressed_by_13f_nt:`` memo) so a
    # machine consumer can see why the institutions total changed. Last field
    # with a default so existing constructors (CSV-test fixtures, ``no_data``)
    # need no change.
    corrections_applied: tuple[CorrectionApplied, ...] = ()
    # Multi-class denominator caveat (#1646). Non-None only when this instrument
    # shares its SEC CIK with another traded share class, so the rollup's
    # denominator is the combined all-class count and every percentage is a
    # combined-basis lower bound. None for single-class issuers and the no_data
    # path. Last field with a default so existing constructors need no change.
    dual_class_denominator: DualClassDenominator | None = None
    # Per-class denominator applied (#788). Non-None only when a verified FSDS
    # per-class share count replaced the combined denominator (so every pct is
    # per-class-true and ``dual_class_denominator`` is None). Mutually exclusive
    # with ``dual_class_denominator``. None on the no_data path + single-class
    # issuers. Last field with a default so existing constructors need no change.
    per_class_denominator: PerClassDenominator | None = None
    # Sanity-invariant facts over the pie-wedge slices (#1647 part 4). Raw
    # plausibility measurements (not pass/fail) so a machine consumer can
    # catch the next silent inflation. Zeroed on the no_data path. Last field
    # with a default so existing constructors need no change.
    sanity: SanityChecks = field(default_factory=SanityChecks.empty)
    # Independent denominator tie-out (#1647 part 5). Facts, not a gate. The two
    # real constructors (the main assembly + ``no_data``) set it explicitly; the
    # default_factory is only the safety net for CSV-test fixtures, mirroring how
    # ``sanity`` was added (Codex ckpt-1 LOW — no silent default masking a wiring miss).
    denominator_cross_check: DenominatorCrossCheck = field(default_factory=DenominatorCrossCheck.unavailable)
    # DEF 14A vs Form 4 drift chip (#966). None when the instrument has no
    # warning/critical drift alerts. Carried through BOTH the main assembly
    # and ``no_data`` — a coverage-integrity signal must not vanish exactly
    # when the rollup is otherwise degraded. Last field with a default so
    # existing constructors need no change.
    def14a_drift: Def14ADriftInfo | None = None
    # Unvested RSU/PSU memo (#844). None when no award facts, when the read
    # rule abstains, or when the latest note is staler than the 548-day
    # bound. Main assembly only (a no_data page has no chart to memo).
    nonvested_awards: NonvestedAwardsInfo | None = None
    # DRS registered-vs-street overlay (#844 PR-2). None off-cohort, on
    # extraction absence, or past the 400-day staleness bound.
    drs: DrsInfo | None = None
    # Why the denominator is unusable, on the ``no_data`` path only (#2232).
    # ``None`` on every rendering payload. Explicit because the FE previously
    # inferred the reason from ``shares_outstanding_as_of`` being non-null, which
    # cannot distinguish a third reason that also carries an as_of.
    no_data_reason: NoDataReason | None = None

    @classmethod
    def no_data(
        cls,
        symbol: str,
        instrument_id: int,
        historical_symbols: tuple[SymbolHistoryEntry, ...] = (),
        *,
        reason: NoDataReason = "absent",
        stale_as_of: date | None = None,
        def14a_drift: Def14ADriftInfo | None = None,
    ) -> OwnershipRollup:
        """Empty payload for the ``no_data`` state. 200 OK with the error
        banner, not 503 — the frontend renders a uniform empty state
        rather than crashing on a non-2xx response.

        Several reasons share this path, distinguished only by server-owned
        copy (the coverage state stays ``no_data`` either way, so the
        #840/#923 5-state machine is unchanged):

        * ``absent`` — no shares-outstanding row on file. Generic banner
          tells the operator to trigger a fundamentals sync.
        * ``stale_denominator`` — a row exists but its ``as_of`` is too
          old to use (#1581). Honest banner names the date; the stale
          ``as_of`` is RETAINED in ``shares_outstanding_as_of`` as the FE
          discriminator (``absent`` keeps it null). ``stale_as_of`` is
          required for this reason — it is the only provenance that
          survives once the denominator is nulled.
        * ``partial_class_denominator`` — a fresh row exists but does not
          cover the whole entity (#2232). ``stale_as_of`` is optional here
          and, when given, carries the (fresh) as_of of the partial figure.
        * ``superseded_denominator`` — a cover-page row exists but a holder's
          position dated after it exceeds it (#2232). ``stale_as_of`` is
          required: the banner names the date the count was taken.

        ⚠ The reason is now carried EXPLICITLY in ``no_data_reason``. Until
        #2232 the frontend inferred "stale" from ``shares_outstanding_as_of``
        being non-null on a ``no_data`` payload, which a third reason with a
        real as_of would silently mis-label (prevention log: two surfaces, one
        copy source). Consumers branch on ``no_data_reason``, not on as_of.

        ``historical_symbols`` is threaded through so the BBBY-style
        callout still renders on instruments missing
        ``shares_outstanding`` — that case is exactly when the operator
        wants the "filings before symbol change still belong here" hint.
        Codex pre-push review (Batch 7 of #788) caught the prior version
        dropping the chain on this path."""
        residual = ResidualBlock(
            shares=Decimal(0),
            pct_outstanding=Decimal(0),
            label="Public / unattributed",
            tooltip=_RESIDUAL_TOOLTIP,
            oversubscribed=False,
        )
        coverage = CoverageReport(state="no_data", categories={})
        if reason == "stale_denominator":
            if stale_as_of is None:
                raise ValueError("no_data(reason='stale_denominator') requires stale_as_of")
            banner = _stale_denominator_banner(stale_as_of)
            info_chip = "Shares-outstanding figure on file is too stale to use as a denominator."
            as_of_out: date | None = stale_as_of
        elif reason == "partial_class_denominator":
            banner = _partial_class_denominator_banner()
            info_chip = "Shares-outstanding figure on file does not cover the whole company."
            as_of_out = stale_as_of
        elif reason == "superseded_denominator":
            if stale_as_of is None:
                raise ValueError("no_data(reason='superseded_denominator') requires stale_as_of")
            banner = _superseded_denominator_banner(stale_as_of)
            info_chip = "A holder reported more shares after the share count's date than the count contains."
            as_of_out = stale_as_of
        else:
            banner = _banner_for_state("no_data", coverage, Decimal(0))
            info_chip = "No shares-outstanding figure on file."
            as_of_out = None
        return cls(
            symbol=symbol,
            instrument_id=instrument_id,
            shares_outstanding=None,
            shares_outstanding_as_of=as_of_out,
            shares_outstanding_source=SharesOutstandingSource(None, None, None, None),
            treasury_shares=None,
            treasury_as_of=None,
            slices=(),
            residual=residual,
            concentration=ConcentrationInfo(
                pct_outstanding_known=Decimal(0),
                info_chip=info_chip,
            ),
            coverage=coverage,
            banner=banner,
            historical_symbols=historical_symbols,
            corrections_applied=(),
            denominator_cross_check=DenominatorCrossCheck.unavailable(),
            computed_at=datetime.now(tz=UTC),
            def14a_drift=def14a_drift,
            no_data_reason=reason,
        )


# ---------------------------------------------------------------------------
# Internal helpers: candidate collection + dedup
# ---------------------------------------------------------------------------


@dataclass
class _Candidate:
    """One row in the canonical-holder union before dedup. Mutable so
    the DEF 14A enrichment step can append rows in Python after the
    SQL-side union has run.

    ``ownership_nature`` (#840.E): when reading from the new
    ``ownership_*_current`` tables, candidates carry the
    direct/indirect/beneficial/voting/economic axis explicitly. The
    legacy SQL path leaves this ``None`` (it implicitly only reads
    ``direct`` Form 4s + ``beneficial`` 13D/Gs). Codex pre-push
    review for #840.E caught a cross-nature collapse bug under the
    flag-ON path: identity-key-only dedup folded a holder's
    direct + indirect rows into one and lost the indirect side. The
    dedup identity key now includes ``ownership_nature`` whenever
    it's set."""

    source: SourceTag
    priority_rank: int
    filer_cik: str | None
    filer_name: str
    filer_type: str | None
    shares: Decimal
    as_of_date: date | None
    accession_number: str
    source_row_id: int
    ownership_nature: str | None = None
    # DEF 14A proxy role tag carried from ``ownership_def14a_current`` so the
    # unmatched slice-build can surface it as a display label (#2121). Only the
    # DEF 14A read path sets it; every other source leaves it ``None``.
    holder_role: str | None = None
    # Form 3/4 relationship box "10% Owner" checkbox (#2230), joined from
    # ``insider_filers``. Only the Section 16 read path sets it; every other
    # source leaves it ``False``. Fail-closed: a row whose accession/CIK does
    # not join carries ``False`` and cannot admit a deemed-chain collapse.
    is_ten_percent_owner: bool = False
    # Provenance of ``ownership_nature`` (#2386). ``True`` only when the value was
    # read off Form 4 Table I column 5 / Form 3 Table I ``directOrIndirectOwnership``
    # by one of the three XML ingest paths. ``False`` for a ``:NDT:``/``:NDH:`` row
    # from ``sec_insider_dataset_ingest``, whose ``_map_relationship`` writes the
    # DERA RELATIONSHIP flags into the same column (officer/director → ``direct``,
    # ten-percent-owner → ``beneficial``) and never reads the D/I field at all.
    # ``False`` for every non-Section-16 source, whose nature is not Table I either.
    nature_from_table_i: bool = False
    # Table I lines this owner reports on a joint ``:NDH:`` accession, of which
    # ``shares`` is one (#3227 item 4, ``_INSIDER_JOINT_FILING_LINES_SQL``). 0 otherwise.
    joint_filing_lines: int = 0
    # ``True`` on an ``indirect`` row restating the same owner's ``direct`` block on a joint
    # accession (#3349, ``_INSIDER_JOINT_DIRECT_LINES_SQL``). ``False`` otherwise.
    joint_di_restatement: bool = False
    # #3886 — the Table I line balances ``shares`` is the sum of, when it is a sum of ≥2
    # (``_INSIDER_LINE_COMPONENTS_SQL``). Empty otherwise.
    line_components: tuple[Decimal, ...] = ()


def edgar_archive_url(accession_number: str | None) -> str | None:
    """Return the SEC EDGAR archive index URL for an accession.

    Format: ``https://www.sec.gov/Archives/edgar/data/{cik}/{acc_no_dashes}/{accession}-index.htm``

    The filer CIK is derived from the accession's first segment (SEC
    accession format is ``{cik_padded}-{yy}-{seq}``). Returns
    ``None`` for malformed or missing accessions so callers can ship
    the field as a nullable provenance link.
    """
    if not accession_number:
        return None
    parts = accession_number.split("-", 1)
    if len(parts) != 2 or not parts[0]:
        return None
    try:
        cik_int = int(parts[0].lstrip("0") or "0")
    except ValueError:
        return None
    acc_no_dashes = accession_number.replace("-", "")
    return f"https://www.sec.gov/Archives/edgar/data/{cik_int}/{acc_no_dashes}/{accession_number}-index.htm"


def _identity_key(filer_cik: str | None, filer_name: str) -> str:
    """Cross-source dedup key.

    CIK when present (every modern Form 4 / 13F / 13D / Form 3 row);
    falls back to ``LOWER(TRIM(filer_name))`` for legacy NULL-CIK
    rows so two distinct NULL-CIK filers do not collapse into one
    bucket. Codex review (v3 spec pass) caught the prior over-collapse
    bug.
    """
    if filer_cik is not None and filer_cik.strip():
        return f"CIK:{filer_cik.strip()}"
    return f"NAME:{filer_name.strip().lower()}"


_PRIORITY_RANK: dict[SourceTag, int] = {
    "form4": 1,
    "form3": 2,
    "13d": 3,
    "13g": 3,
    "def14a": 4,
    "13f": 5,
    # N-PORT rows live in the funds memo-overlay slice (#919); they
    # never compete with the pie-wedge sources in cross-source dedup.
    # Lowest priority is defensive — if a row ever leaks into the
    # priority pool, the wedge sources still win.
    "nport": 6,
}

_RESIDUAL_TOOLTIP = (
    "Shares outstanding minus all known regulated filings and "
    "treasury. Includes retail, undeclared institutional, and any "
    "filer outside our coverage cohort."
)


# #2788 — a Form 4 row filed before the Form 4 ingest retention cutoff is not
# evidence of a CURRENT holding, and every other Form 4 writer already refuses to
# store one. Held as ONE fragment because the rollup's exclusion and
# :func:`_read_beyond_retention_insiders` must select exact complements; #2229
# shipped that pairing as two hand-kept-in-step predicates and said so in a comment,
# which is a drift hazard the constant removes.
#
# Form 3 is gated only once its exemption's premise fails. #1233 §4.3 exempts it
# ("Form 3 rows are NOT gated here — Form 3 is read-side latest-per-pair") because
# the initial statement is the only evidence for a holder who has never transacted.
# #2226: a holder with a LATER Form 4 on the same instrument has transacted, and the
# Form 3 stays frozen anyway — it is keyed by its own ownership nature, which the later
# Form 4s (often DERA rows keyed on relationship role) never overwrite. OPCH rendered
# 522% of outstanding from one 2019 sponsor Form 3. Such a Form 3 falls under the same
# cutoff as a Form 4; one with no later Form 4 keeps the exemption. "Later Form 4" is
# read from ``ownership_insiders_current`` at ANY nature and regardless of its own
# retention: the question is only whether the holder transacted. "Later" compares
# filing DATES, as the cutoff does, so a Form 4 filed the same day as the Form 3 never
# counts, whatever its timestamp.
#
# Form 5 has no separate ``source`` value in this layer —
# ``sec_insider_dataset_ingest._map_form_to_source`` folds 4/4-A/5/5-A into
# ``form4`` — so a Form 5 row is bounded by the 3y Form 4 cutoff rather than its own
# 18-month one. That is the conservative direction: the wider window removes fewer
# rows.
_INSIDER_BEYOND_RETENTION_SQL: Final = """
    oc.filed_at::date < %(form4_cutoff)s
    AND (
        oc.source = 'form4'
        OR (oc.source = 'form3'
            AND EXISTS (SELECT 1 FROM ownership_insiders_current l4
                         WHERE l4.instrument_id       = oc.instrument_id
                           AND l4.holder_identity_key = oc.holder_identity_key
                           AND l4.source              = 'form4'
                           AND l4.filed_at::date      > oc.filed_at::date))
    )
"""

# The holder's TIP period — the newest ``period_end`` this holder has on this instrument
# across BOTH ingest pipelines, because ``ownership_insiders_current`` is the projection of
# every observation. Held as its own fragment so the three arms of
# :data:`_INSIDER_SECTION16_EXIT_SQL` cannot drift apart on what "latest" means.
_INSIDER_TIP_PERIOD_SQL: Final = """
    (SELECT MAX(m.period_end) FROM ownership_insiders_current m
      WHERE m.instrument_id       = oc.instrument_id
        AND m.holder_identity_key = oc.holder_identity_key)
"""

# #2788 / #2226 M1 — the insider half of "no ``_current`` table can ever release a position".
#
# SOURCE RULE. SEC Form 4 General Instruction 1(b) (and Form 5's, identically):
# "A reporting person no longer subject to Section 16 of the Securities Exchange Act of 1934
# ... MUST CHECK THE EXIT BOX appearing on this Form." SEC's own name for it is the exit
# box; it rides the ownership XML as document-level ``<notSubjectToSection16>`` and is
# stored as ``insider_filings.not_subject_to_section_16`` (sql/057). Form 3 has no such box.
#
# ⚠ This does NOT contradict :func:`_read_beyond_retention_insiders`' docstring ("Section 16
# has no such rule"). That is true of SILENCE — Form 4 is transaction-triggered, so a filer
# who stops filing proves nothing. The exit box is a statement INSIDE a filing, which is the
# same class of evidence as a 13F-NT, and is the one affirmative exit signal Section 16
# publishes.
#
# ⚠ It declares a change of STATUS, never a disposal. The shares may still sit in the same
# hands; what ended is the holder's membership of the population this channel reports. They
# move to the unattributed residual, exactly as a beyond-retention row does (#790 posture).
#
# HOLDER-level, not row-level (Codex ckpt-1): 992 of the 4,135 row-level candidates left a
# sibling ``_current`` row for the same holder at another (nature, source) — 233 of them
# ``form3``, i.e. the INITIAL statement, an even older balance than the row removed. The
# declaration is about the person, so the release is too. Anchoring on the holder's tip also
# removes the self-match, later-amendment and repeat-exit edge cases by construction instead
# of by predicate.
#
# Five arms, and each one is load-bearing:
#   1. ``holder_cik IS NOT NULL`` — an unidentified holder cannot be guarded by arm 4, and a
#      NULL CIK silently SATISFIES a bare ``NOT EXISTS``. Without this line the least
#      identifiable rows would be the easiest to release. 0 such rows today.
#   2. POSITIVE arm — at least one tip row resolves to a live filing carrying the box, with
#      the holder among that filing's reporting owners. Arm 3 alone is satisfiable vacuously
#      (an empty tip set passes a NOT EXISTS), which is the ``x <> ALL('{}')`` failure mode.
#      ⚠ Joined on ACCESSION ALONE, which is ``insider_filings``' primary key. An earlier
#      revision also required ``tf.instrument_id = t.instrument_id``; that is redundant on a
#      PK join and it BREAKS share-class siblings — observations fan out to every sibling
#      instrument (#1117 PR-B) while the entity-level filing keeps one row, so the equality
#      silently excluded 1,284 of 74,154 resolvable rows. Evidence attribution is carried by
#      the ``insider_filers`` join, which is the check that actually matters.
#   3. UNANIMITY arm — no tip row FAILS to carry it. ``IS NOT TRUE`` deliberately covers
#      NULL as well as FALSE: 310,780 filings have a NULL flag, and a NULL is "we do not
#      know", never an exit. This is what makes an all-NULL tip fail closed.
#   4. NO-LATER-FILING arm — no live filing for this filer, on this instrument OR on any
#      instrument sharing the tip filing's ``issuer_cik``, at or after the tip period.
#      Three things it is deliberately NOT:
#        * not instrument-only — the same share-class fan-out would hide a later filing
#          stored under a sibling (1 holder measured);
#        * not filer-only — ``insider_filers.filer_cik`` is global, and a later filing about
#          a DIFFERENT issuer says nothing here (1,320 holders have one, correctly ignored);
#        * not strictly ``>`` — ``period_of_report`` is the covered transaction date, not
#          filing order, so a same-period amendment that clears the box would slip past
#          (93 holders measured). Hence ``>=`` minus the tip's own accessions.
#      ⚠ ``period_of_report`` is NULL on 28,173 rows, which would fail this comparison OPEN —
#      every one is a tombstone and the predicate excludes tombstones, but a future live NULL
#      reopens it.
#   5. DEREGISTRATION carve-out — Section 16 attaches to a class registered under Section 12,
#      so when an issuer's registration terminates EVERY reporting person becomes "no longer
#      subject to Section 16" while remaining a director or officer. There the box is right
#      and a release would be wrong, so a Form 25 issuer is refused. Date-free on purpose: a
#      window would be a fitted constant with no source rule (#2231).
_INSIDER_SECTION16_EXIT_SQL: Final = f"""
    oc.holder_cik IS NOT NULL
    AND EXISTS (
        SELECT 1
          FROM ownership_insiders_current t
          JOIN insider_filings tf
            ON tf.accession_number = t.source_accession
          JOIN insider_filers tfl
            ON tfl.accession_number = tf.accession_number
           AND tfl.filer_cik        = oc.holder_cik
         WHERE t.instrument_id       = oc.instrument_id
           AND t.holder_identity_key = oc.holder_identity_key
           AND t.period_end          = {_INSIDER_TIP_PERIOD_SQL}
           AND NOT tf.is_tombstone
           AND tf.not_subject_to_section_16 IS TRUE
    )
    AND NOT EXISTS (
        SELECT 1
          FROM ownership_insiders_current t2
          LEFT JOIN insider_filings tf2
            ON tf2.accession_number = t2.source_accession
           AND NOT tf2.is_tombstone
         WHERE t2.instrument_id       = oc.instrument_id
           AND t2.holder_identity_key = oc.holder_identity_key
           AND t2.period_end          = {_INSIDER_TIP_PERIOD_SQL}
           AND tf2.not_subject_to_section_16 IS NOT TRUE
    )
    AND NOT EXISTS (
        SELECT 1
          FROM insider_filers lfl
          JOIN insider_filings lf
            ON lf.accession_number = lfl.accession_number
         WHERE lfl.filer_cik = oc.holder_cik
           AND NOT lf.is_tombstone
           AND (
                 lf.instrument_id = oc.instrument_id
                 OR LPAD(lf.issuer_cik, 10, '0') IN (
                      SELECT LPAD(tfi.issuer_cik, 10, '0')
                        FROM ownership_insiders_current ti
                        JOIN insider_filings tfi
                          ON tfi.accession_number = ti.source_accession
                       WHERE ti.instrument_id       = oc.instrument_id
                         AND ti.holder_identity_key = oc.holder_identity_key
                         AND ti.period_end          = {_INSIDER_TIP_PERIOD_SQL}
                         AND tfi.issuer_cik IS NOT NULL
                 )
               )
           AND lf.period_of_report >= {_INSIDER_TIP_PERIOD_SQL}
           AND lf.accession_number NOT IN (
                 SELECT ta.source_accession
                   FROM ownership_insiders_current ta
                  WHERE ta.instrument_id       = oc.instrument_id
                    AND ta.holder_identity_key = oc.holder_identity_key
                    AND ta.period_end          = {_INSIDER_TIP_PERIOD_SQL}
           )
    )
    AND NOT EXISTS (
        SELECT 1
          FROM ownership_insiders_current t3
          JOIN insider_filings tf3
            ON tf3.accession_number = t3.source_accession
          JOIN sec_form25_common_equity_delistings d25
            ON LPAD(d25.issuer_cik, 10, '0') = LPAD(tf3.issuer_cik, 10, '0')
         WHERE t3.instrument_id       = oc.instrument_id
           AND t3.holder_identity_key = oc.holder_identity_key
           AND t3.period_end          = {_INSIDER_TIP_PERIOD_SQL}
    )
"""

# Dual-pipeline de-collision (#788), extracted so the insiders read and every producer
# that must agree with it share ONE copy. A DERA-dataset row (``:NDT:`` / ``:NDH:``
# marker) is dropped whenever an XML-manifest row exists for the same
# ``(holder_cik, source_accession)`` — the manifest parse is the authoritative
# full-Table-II view of that filing.
#
# ⚠ Any producer that reports rows the insiders read REMOVED must apply this too, or it
# double-reports: a stale accession present in BOTH pipelines contributes one row to the
# wedge but two to a naive complement, overstating ``shares_removed`` by the duplicate
# (Codex checkpoint 2 on #2788 — the telemetry shipped without it and would have told an
# operator that twice the actual shares had left).
_INSIDER_DUAL_PIPELINE_DECOLLISION_SQL: Final = """
    oc.source_document_id ~ ':(NDT|NDH):'
    AND EXISTS (
        SELECT 1 FROM ownership_insiders_current x
        WHERE x.instrument_id = oc.instrument_id
          AND x.holder_cik IS NOT DISTINCT FROM oc.holder_cik
          AND x.source_accession = oc.source_accession
          AND x.source_document_id !~ ':(NDT|NDH):'
    )
"""

# #3227 item 4 — a row whose accession is a JOINT holdings filing (live ``:NDH:`` lines from
# more than one reporting owner) on which this owner has more than one Table I line: the
# number of those lines, else 0. On a joint filing ``<nonDerivativeTable>`` is a sibling of
# ``<reportingOwner>`` and names no holder (prevention-log, TACO), so the figure cannot be
# the owner's attributed total: ``INSIDER_HOLDING_LINE_SUM_LATERAL`` refuses to sum there
# (its one-owner test), and the XML path gives every line to ``filers[0]``, one row per D/I.
# This column makes that visible instead of silent.
#
# Keyed on ``source_accession``, NOT on the winning row's document-id format: when both
# pipelines parsed the accession, the de-collision above keeps the XML row (a bare
# accession id) and drops the owner's ``:NDH:`` rows from the read, but the ambiguity is
# the filing's, not the pipeline's (Codex ckpt-2). The ``:NDH:`` rows are still the only
# per-line record, so they are what is counted.
#
# Not a claim of understatement: a line may be another class (CNH's common + special
# voting) or the entity's whole holding restated (Form 3 Instr. 5(b)(iv)).
#
# One aggregate over the instrument's ``:NDH:`` rows, joined in as ``jf``: a correlated
# scalar per ``_current`` row fanned out across every quarterly partition and cost ~0.4s a
# rollup (review NITPICK on #3356, measured against a constant-0 control).
_INSIDER_JOINT_FILING_LINES_SQL: Final = """
    WITH ndh AS (
        SELECT split_part(o.source_document_id, ':', 1) AS accession,
               o.holder_identity_key,
               count(*) AS lines
          FROM ownership_insiders_observations o
         WHERE o.instrument_id = %(iid)s
           AND o.known_to IS NULL
           AND o.source_document_id ~ ':NDH:'
         GROUP BY 1, 2
    )
    SELECT n.accession, n.holder_identity_key, n.lines
      FROM ndh n
     WHERE n.lines > 1
       AND EXISTS (SELECT 1 FROM ndh m
                    WHERE m.accession = n.accession
                      AND m.holder_identity_key <> n.holder_identity_key)
"""

# #3349 — the ``(accession, holder, shares)`` of every live XML ``direct`` line on a JOINT
# accession (≥2 reporting owners). A ``_current`` ``indirect`` row matching one of them, same
# accession and exactly the same shares, is a RESTATEMENT, not a second holding. Every Table I
# line of a joint filing goes to ``filers[0]`` (the ``_INSIDER_JOINT_FILING_LINES_SQL`` note
# above), and joint filers report the record holder's block on a ``D`` line and the co-filers'
# deemed ownership of that block on an ``I`` line (STAA 0000919574-26-001617, footnote F1:
# "directly owned by Broadwood Partners … may be deemed to be indirectly beneficially owned by
# Broadwood Capital … and Neal C. Bradsher"). Summing them as #905 lots counts the block twice.
# The evidence standard is the one :func:`_reconcile_same_accession_groups` already uses —
# co-filing proves the group, an exact equal value inside it carries "one block"
# (prevention-log, #2794) — applied to the single-identity pair that pass leaves to the
# additive SUM by design.
#
# Read from live OBSERVATIONS, not ``_current`` (Codex ckpt-2): ``_current`` keeps one row per
# nature, so a later direct-only filing replaces the ``D`` partner while the old ``I`` row
# stays, and a ``_current`` lookup would turn the restatement additive again. The ``:NDT:`` /
# ``:NDH:`` test is needed here because observations, unlike ``_current``, keep the dataset row
# beside the XML one, and a dataset ``direct`` is a relationship flag, not a ``D`` line
# (#2386). A single-owner filing is excluded: its lines are that owner's, and equal D/I
# amounts there are mostly distinct holdings (a spouse's 150,000 beside the filer's own on
# ASST; FWRD's two directors' equal grants). The measured population and its per-filing
# footnote reading are on #3349.
_INSIDER_JOINT_DIRECT_LINES_SQL: Final = """
    SELECT DISTINCT d.source_accession AS accession, d.holder_identity_key, d.shares
      FROM ownership_insiders_observations d
     WHERE d.instrument_id = %(iid)s
       AND d.known_to IS NULL
       AND d.ownership_nature = 'direct'
       AND d.source_document_id !~ ':(NDT|NDH):'
       AND d.shares > 0
       AND (SELECT count(DISTINCT x.filer_cik) FROM insider_filers x
             WHERE x.accession_number = d.source_accession) > 1
"""

# #3886 — the non-zero Table I balances a ``_current`` Form 4/3 row's accession reports for its
# holder, per ``(accession, filer, D/I)``, tagged ``T`` for a Form 4 transaction series' final
# (one series for ``D``, one per nature for ``I``, as
# :func:`app.services.insider_transactions.form4_form_key`; final by ``(txn_date, txn_row_num)``
# as the writers take it, chosen before zeros are dropped so a series ending at zero adds nothing)
# and ``H`` for a Form 4 or Form 3 holding line. Each row carries whether the scope a writer would
# have summed it in is summable — every line ``D``/``I`` with a non-blank title, and one title or
# several naming one class, which the caller tests in Python as the writers do (``form4_title_match``,
# #3227 multi-title; ``form4_fold_shares`` conditions 2 and 3, ``form3_observation_shares``):
#   * ``kind_ok`` — for ``T``, the filer's transaction lines in the accession (the ``I`` vehicle
#     sum's unit); for ``H``, the filer's holding lines of that D/I (the Form 3 line sum and the
#     holding-only sum);
#   * ``unit_ok`` — every line of the filer in the accession, transactions and holdings (the
#     mixed fold's unit).
# Joined on accession and filer only: the line tables are stored under the filing's entity
# instrument while ``_current`` fans out to every share-class sibling (Codex ckpt-2), and an
# accession names one issuer. :func:`_line_components` decides which sum ``shares`` is.
_INSIDER_LINE_COMPONENTS_SQL: Final = """
    WITH cur AS (
        SELECT DISTINCT oc.source_accession AS accession, oc.holder_cik AS cik
          FROM ownership_insiders_current oc
         WHERE oc.instrument_id = %(iid)s
           AND oc.source IN ('form4', 'form3')
           AND oc.holder_cik IS NOT NULL
           AND oc.shares > 0
           AND oc.source_document_id !~ ':(NDT|NDH):'
    ), txn AS (
        SELECT t.accession_number AS accession, t.filer_cik AS cik, t.direct_indirect AS di,
               t.security_title AS title, t.nature_of_ownership, t.txn_date, t.txn_row_num,
               t.post_transaction_shares AS shares
          FROM cur JOIN insider_transactions t ON t.accession_number = cur.accession AND t.filer_cik = cur.cik
         WHERE NOT t.is_derivative
    ), hold AS (
        SELECT h.accession_number AS accession, h.filer_cik AS cik, h.direct_indirect AS di,
               h.security_title AS title, h.shares, FALSE AS form3
          FROM cur JOIN insider_form4_holdings h ON h.accession_number = cur.accession AND h.filer_cik = cur.cik
          JOIN insider_filings f ON f.accession_number = h.accession_number
         WHERE NOT h.is_derivative
           -- A Form 5 line the observation writers refuse (a 5/A, an exit-box filing, a delinquent
           -- Form 3 line) is no evidence of a winning balance (#3227 Form 5 holdings, Change 2).
           -- Every term is non-null, so a NULL document type or flag never drops a line.
           AND NOT (f.document_type IS NOT DISTINCT FROM '5/A'
                    OR (f.document_type IS NOT DISTINCT FROM '5'
                        AND (coalesce(f.not_subject_to_section_16, FALSE)
                             OR h.holding_form_type IS NOT DISTINCT FROM '3')))
        UNION ALL
        SELECT h.accession_number, h.filer_cik, h.direct_indirect, h.security_title, h.shares, TRUE
          FROM cur JOIN insider_initial_holdings h ON h.accession_number = cur.accession AND h.filer_cik = cur.cik
         WHERE NOT h.is_derivative
           -- The lines ``form3_observation_lines`` builds from (``row_num`` is NOT NULL), so a
           -- shareless line's title cannot refuse a scope the writer summed (#3227 Form 3 multi-title).
           AND h.shares IS NOT NULL
    ), lines AS (
        SELECT accession, cik, di, title, 'T' AS kind, FALSE AS form3 FROM txn
        UNION ALL
        SELECT accession, cik, di, title, 'H', form3 FROM hold
    ), scope AS (
        -- coalesce: ``bool_and`` skips NULL, and a NULL D/I is exactly a line no writer sums.
        SELECT accession, cik, kind, CASE WHEN kind = 'H' THEN di END AS di,
               bool_and(coalesce(di IN ('D', 'I'), FALSE) AND btrim(coalesce(title, '')) <> '') AS lines_ok,
               array_agg(DISTINCT title) AS titles, bool_or(form3) AS form3
          FROM lines
         GROUP BY GROUPING SETS ((accession, cik), (accession, cik, kind, CASE WHEN kind = 'H' THEN di END))
    ), finals AS (
        SELECT DISTINCT ON (accession, cik, di, nature_key) accession, cik, di, shares
          FROM txn
         CROSS JOIN LATERAL (
               SELECT CASE WHEN di = 'I'
                           THEN lower(regexp_replace(coalesce(nature_of_ownership, ''), '[^a-zA-Z0-9]', '', 'g'))
                           ELSE '' END AS nature_key
         ) k
         WHERE di IN ('D', 'I')
         ORDER BY accession, cik, di, nature_key, txn_date DESC NULLS LAST, txn_row_num DESC
    ), terms AS (
        SELECT accession, cik, di, 'T' AS kind, shares FROM finals
        UNION ALL
        SELECT accession, cik, di, 'H', shares FROM hold WHERE di IN ('D', 'I')
    )
    SELECT x.accession, x.cik, x.di, x.kind, x.shares,
           coalesce(k.lines_ok, FALSE) AS kind_lines_ok, k.titles AS kind_titles, k.form3 AS kind_form3,
           coalesce(u.lines_ok, FALSE) AS unit_lines_ok, u.titles AS unit_titles, u.form3 AS unit_form3
      FROM terms x
      LEFT JOIN scope k ON k.accession = x.accession AND k.cik = x.cik AND k.kind = x.kind
                       AND k.di IS NOT DISTINCT FROM (CASE WHEN x.kind = 'H' THEN x.di END)
      LEFT JOIN scope u ON u.accession = x.accession AND u.cik = x.cik AND u.kind IS NULL
     WHERE x.shares > 0
"""

_TABLE_I_CODE_BY_NATURE: Final[Mapping[str, str]] = {"direct": "D", "indirect": "I"}


def _summable_scope(lines_ok: bool, titles: Sequence[str | None] | None, *, form3: bool | None, holdings: bool) -> bool:
    """A line scope a writer could have summed: every line usable, and the writer's title test.

    Every scope takes ``form4_title_match`` (one title, or several naming one class, #3227
    multi-title; Form 3 since #3227 Form 3 multi-title, as ``form3_observation_shares``), over
    stripped titles for a Form 4 holding group as ``form4_holding_observations`` strips them; a
    Form 3 writer compares its raw titles."""
    if not lines_ok or titles is None:
        return False
    if holdings and not form3:
        titles = [(t or "").strip() for t in titles]
    return form4_title_match(titles) is not None


def _line_components(lines: Sequence[tuple[str, Decimal, bool, bool]] | None, shares: Decimal) -> tuple[Decimal, ...]:
    """The line balances ``shares`` is the sum of, largest first, or ``()``.

    ``lines`` are one ``(accession, filer, D/I)``'s ``(kind, balance, kind_ok, unit_ok)`` rows from
    ``_INSIDER_LINE_COMPONENTS_SQL``. The writers store one of three sums (spec
    ``2026-10-18-3886-control-group-line-components.md``, Change 1): every line (the mixed fold,
    over a summable unit), the transaction finals alone (the ``I`` vehicle sum, kept when a mixed
    fold refuses, over summable transactions) or the holdings alone (the Form 3 line sum and the
    holding-only sum, over summable holdings of that D/I). The first of those with ≥2 terms whose
    scope is summable and that adds up to ``shares`` exactly is the decomposition. A repeated
    balance in it refuses: the writers refuse equal non-zero finals, and the pass could not tell
    how many to match."""
    if not lines:
        return ()
    candidates = (
        (lines, all(unit_ok for *_, unit_ok in lines)),
        ([ln for ln in lines if ln[0] == "T"], all(ln[2] for ln in lines if ln[0] == "T")),
        ([ln for ln in lines if ln[0] == "H"], all(ln[2] for ln in lines if ln[0] == "H")),
    )
    for chosen, summable in candidates:
        terms = [ln[1] for ln in chosen]
        if summable and len(terms) >= 2 and sum(terms, Decimal(0)) == shares:
            return tuple(sorted(terms, reverse=True)) if len(set(terms)) == len(terms) else ()
    return ()


#: Line balances per ``(accession, filer CIK, D/I)``: the input :func:`line_components` takes.
InsiderLineBalances = dict[tuple[str, str, str], list[tuple[str, Decimal, bool, bool]]]

# Public names for readers outside the rollup that must agree with its insiders read: the DEF 14A
# drift detector (#3883) decides from them whether a filer's ``_current`` rows add up to a total.
INSIDER_DUAL_PIPELINE_DECOLLISION_SQL: Final = _INSIDER_DUAL_PIPELINE_DECOLLISION_SQL
TABLE_I_CODE_BY_NATURE: Final = _TABLE_I_CODE_BY_NATURE
line_components = _line_components


def insider_line_balances(conn: psycopg.Connection[Any], instrument_id: int) -> InsiderLineBalances:
    """The instrument's ``_current`` insider rows' line balances, keyed ``(accession, CIK, D/I)``,
    each ``(kind, balance, kind_ok, unit_ok)`` (``_INSIDER_LINE_COMPONENTS_SQL``)."""
    out: InsiderLineBalances = {}
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(_INSIDER_LINE_COMPONENTS_SQL, {"iid": instrument_id})
        for r in cur.fetchall():
            out.setdefault((str(r["accession"]), str(r["cik"]), str(r["di"])), []).append(
                (
                    str(r["kind"]),
                    Decimal(r["shares"]),
                    _summable_scope(
                        r["kind_lines_ok"], r["kind_titles"], form3=r["kind_form3"], holdings=r["kind"] == "H"
                    ),
                    _summable_scope(r["unit_lines_ok"], r["unit_titles"], form3=r["unit_form3"], holdings=False),
                )
            )
    return out


def _collect_canonical_holders_from_current(conn: psycopg.Connection[Any], instrument_id: int) -> list[_Candidate]:
    """Build the canonical-holder candidate set from the per-source
    ``ownership_*_current`` snapshots populated by Phase 1 write-through
    (#888-#891) and primed by ``ownership_observations_backfill`` (#909).

    Maps:
      - ``ownership_insiders_current`` (form4, form3 + nature axis)
        → insiders candidates.
      - ``ownership_blockholders_current`` (13d, 13g, beneficial)
        → blockholders candidates.
      - ``ownership_institutions_current`` (13f, economic, EQUITY only;
        PUT / CALL exposures are option overlays, NOT pie wedges)
        → institutions / etfs candidates (filer_type drives bucket).

    Treasury is read separately via :func:`_read_treasury_from_current`.
    DEF 14A rows are fetched separately via
    :func:`_read_def14a_unmatched_from_current` and injected into
    :func:`_enrich_and_union_def14a` through its ``def14a_rows`` kwarg
    so the matched/unmatched routing stays one code path."""
    rows: list[_Candidate] = []
    next_row_id = iter(range(1, 1_000_000))

    # Insiders.
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        # Dual-pipeline de-collision (#788): the same Form 4/3 accession is
        # written by BOTH the XML manifest parser (plain ``source_document_id`` =
        # the bare accession, nature from Table II Direct/Indirect) AND the bulk
        # SEC insider dataset (``<accn>:NDT:<sk>`` for Form-4 transactions /
        # ``<accn>:NDH:<sk>`` for Form-3 holdings, nature relabelled from the
        # reporting person's relationship — ``_map_relationship``). Since
        # ``ownership_nature`` is in the MERGE key the two coexist, so the same
        # stake is counted under two natures (direct+beneficial, direct+indirect).
        # Drop the dataset row (its id carries a ``:NDT:`` / ``:NDH:`` marker)
        # whenever an XML-manifest row exists for the same ``(holder_cik,
        # source_accession)`` — the manifest parse is the authoritative
        # full-Table-II view of that filing; the dataset only fills accessions the
        # manifest never parsed.
        # #3349 — its own statement, not a join: the observations scan spans every quarterly
        # partition, and joined into the read below it lifted the plan past
        # ``jit_above_cost`` and JIT emission dominated the read (measured on #3349). Same lesson
        # as #1346's ``jit = off`` in the refresh helpers, solved here by keeping each plan small.
        cur.execute(_INSIDER_JOINT_DIRECT_LINES_SQL, {"iid": instrument_id})
        joint_direct_lines = {
            (str(r["accession"]), str(r["holder_identity_key"]), Decimal(r["shares"])) for r in cur.fetchall()
        }
        line_balances = insider_line_balances(conn, instrument_id)
        cur.execute(
            f"""
            SELECT oc.holder_cik, oc.holder_name, oc.holder_identity_key, oc.ownership_nature,
                   oc.source, oc.source_accession, oc.shares, oc.period_end,
                   COALESCE(f.is_ten_percent_owner, FALSE) AS is_ten_percent_owner,
                   -- #2386: same marker the de-collision predicate below uses, kept as a
                   -- COLUMN so the read path can tell a Table I nature from a DERA
                   -- relationship-derived one. A dataset row only survives that predicate
                   -- when no manifest parse of its accession exists, so the two are not
                   -- redundant: this flags the survivors.
                   (oc.source_document_id !~ ':(NDT|NDH):') AS nature_from_table_i,
                   COALESCE(jf.lines, 0) AS joint_filing_lines
            FROM ownership_insiders_current oc
            LEFT JOIN insider_filers f
              ON f.accession_number = oc.source_accession
             AND f.filer_cik = oc.holder_cik
            LEFT JOIN ({_INSIDER_JOINT_FILING_LINES_SQL}) jf
              ON jf.accession = oc.source_accession
             AND jf.holder_identity_key = oc.holder_identity_key
            WHERE oc.instrument_id = %(iid)s
              AND oc.shares IS NOT NULL
              AND NOT ({_INSIDER_DUAL_PIPELINE_DECOLLISION_SQL})
              -- #2788 — beyond-retention Form 4 rows (and, #2226, Form 3 rows of
              -- holders who later filed a Form 4) excluded; see
              -- _INSIDER_BEYOND_RETENTION_SQL and _read_beyond_retention_insiders,
              -- which lists exactly the rows this removes.
              AND NOT ({_INSIDER_BEYOND_RETENTION_SQL})
              -- #2788 / #2226 M1 — holders who declared a Section 16 exit on the form
              -- itself; see _INSIDER_SECTION16_EXIT_SQL and
              -- _read_section16_exit_insiders, which lists exactly the rows this removes.
              AND NOT ({_INSIDER_SECTION16_EXIT_SQL})
            """,
            {"iid": instrument_id, "form4_cutoff": form4_retention_cutoff()},
        )
        for row in cur.fetchall():
            source = str(row["source"])
            if source not in ("form4", "form3"):
                continue
            rows.append(
                _Candidate(
                    source=source,  # type: ignore[arg-type]
                    priority_rank=_PRIORITY_RANK[source],  # type: ignore[index]
                    filer_cik=str(row["holder_cik"]) if row["holder_cik"] else None,
                    filer_name=str(row["holder_name"]),
                    filer_type=None,
                    shares=Decimal(row["shares"]),
                    as_of_date=row.get("period_end"),  # type: ignore[arg-type]
                    accession_number=str(row.get("source_accession") or ""),
                    source_row_id=next(next_row_id),
                    ownership_nature=str(row["ownership_nature"]),
                    is_ten_percent_owner=bool(row["is_ten_percent_owner"]),
                    nature_from_table_i=bool(row["nature_from_table_i"]),
                    joint_filing_lines=int(row["joint_filing_lines"]),
                    joint_di_restatement=(
                        row["ownership_nature"] == "indirect"
                        and (
                            str(row.get("source_accession") or ""),
                            str(row["holder_identity_key"]),
                            Decimal(row["shares"]),
                        )
                        in joint_direct_lines
                    ),
                    line_components=(
                        _line_components(
                            line_balances.get(
                                (
                                    str(row.get("source_accession") or ""),
                                    str(row["holder_cik"]),
                                    _TABLE_I_CODE_BY_NATURE[str(row["ownership_nature"])],
                                )
                            ),
                            Decimal(row["shares"]),
                        )
                        if row["nature_from_table_i"]
                        and row["holder_cik"]
                        and str(row["ownership_nature"]) in _TABLE_I_CODE_BY_NATURE
                        else ()
                    ),
                )
            )

    # Blockholders (13D/G).
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            """
            SELECT reporter_cik, reporter_name, ownership_nature,
                   source, source_accession, aggregate_amount_owned, period_end
            FROM ownership_blockholders_current
            WHERE instrument_id = %s
              AND aggregate_amount_owned IS NOT NULL
            """,
            (instrument_id,),
        )
        for row in cur.fetchall():
            source = str(row["source"])
            if source not in ("13d", "13g"):
                continue
            rows.append(
                _Candidate(
                    source=source,  # type: ignore[arg-type]
                    priority_rank=_PRIORITY_RANK[source],  # type: ignore[index]
                    filer_cik=str(row["reporter_cik"]) if row["reporter_cik"] else None,
                    filer_name=str(row["reporter_name"]),
                    filer_type=None,
                    shares=Decimal(row["aggregate_amount_owned"]),
                    as_of_date=row.get("period_end"),  # type: ignore[arg-type]
                    accession_number=str(row.get("source_accession") or ""),
                    source_row_id=next(next_row_id),
                    ownership_nature=str(row["ownership_nature"]),
                )
            )

    # Institutions (13F-HR equity only — PUT / CALL exposures are
    # option overlays, not pie wedges; matches the legacy SQL's
    # ``is_put_call IS NULL`` filter).
    #
    # 13F-NT supersession (#1639): exclude a filer's HR when that filer filed a
    # 13F-NT for a LATER quarter. A Notice declares the filer holds nothing
    # reportable — its book is reported by other managers (post-reorg sub-entity
    # CIKs) — so its stale HR is dead. The predicate is on ``period_end`` (NOT
    # filed_at): an NT/A amending an old quarter can be filed after a resumed HR,
    # so file-time is the wrong axis. ``period_end`` is NOT NULL on
    # ``_current``, so the strict ``>`` is always well-defined. The companion
    # :func:`_read_notice_suppressions` lists exactly the rows this excludes for
    # the ``corrections_applied`` telemetry.
    #
    # 13F-HR supersession (#2229) generalises that from the Notice case to the
    # ordinary one. ``_current`` keeps the latest row per (instrument, filer,
    # nature, exposure) and its MERGE deletes only ``NOT MATCHED BY SOURCE`` — but
    # 13F reports an exit by OMISSION, never by a zero row, so a filer who sold out
    # kept contributing its last reported position forever. 96.7% of filers whose
    # row was stuck at 2025-12-31 had in fact filed later: they had stopped holding
    # THIS instrument, not stopped filing.
    #
    # Form 13F Special Instruction 5b: a "13F HOLDINGS REPORT" reports ALL securities
    # over which the Manager has investment discretion. A later report from the same
    # filer that omits this security is therefore affirmative evidence the position
    # is gone — no date threshold and no tuning constant, unlike the as-of bound this
    # ticket originally proposed.
    #
    # The evidence is read from ``ownership_institutions_current`` ITSELF, not from
    # the ``institutional_holdings`` landing table. Both were measured: they agree on
    # 9,067 filers, ``_current`` is NEWER on 148 and behind on 0, because ``_current``
    # is fed by the continuous manifest parser as well as the quarterly bulk dataset.
    # Using one table also makes the predicate self-consistent — a later ``period_end``
    # for this filer against some OTHER instrument means the filing existed and did
    # not contain this one, or ``_current`` would carry the later period for it.
    # (Needs ``idx_inst_current_filer_period``, sql/245: without it the MAX heap-fetches
    # every row of a filer like Vanguard and the lookup costs 7,651ms instead of 25ms
    # on AAPL. This runs at READ time on every rollup request.)
    #
    # ⚠ The guard matters as much as the predicate. Absence from a later filing can
    # also mean OUR CUSIP resolution failed on it. ``unresolved_13f_cusips`` holds
    # 109,683 rows, 1,650 of whose CUSIPs are resolvable via ``external_identifiers``
    # — the instrument is known to us but some filing's row never bound. Without the
    # guard this silently deletes real holders on exactly the instruments whose
    # ingest is weakest, so an instrument with any unresolved sighting at or after
    # the row's period is exempt from supersession entirely.
    #
    # The guard deliberately does NOT narrow by ``resolution_status``. Of the 3,227
    # sighting rows whose CUSIP binds to a known instrument, 1,724 are marked
    # ``resolved_via_openfigi`` / ``resolved_via_extid`` — but a resolution MARKING is
    # not proof the holdings were re-ingested (#2213: OpenFIGI resolution ran dark for
    # seven weeks behind success-reporting sweeps). Narrowing would fix more
    # instruments at the cost of silently deleting real holders where that assumption
    # is wrong, and the two errors are not symmetric: a false keep leaves an
    # instrument visibly oversubscribed, a false delete is invisible. Broad it is;
    # 1,648 instruments are exempted, which the A/B measures rather than assumes.
    #
    # Two Special Instructions checked and deliberately NOT guarded against:
    #   * COMBINATION reports (SI 5c) are not complete, and we cannot tell them apart
    #     (``sec_filing_manifest.form`` is only ``13F-HR``/``13F-HR/A``; the Report
    #     Type checkbox lives in ``primary_doc.xml``, which we do not retain
    #     queryably). Not a correctness risk: if manager B's holdings are reported by
    #     manager A, A's filing INCLUDES those shares, so dropping B's stale row
    #     removes a double count rather than a holder.
    #   * De minimis omission (SI 9) lets a Manager omit a holding under 10,000 shares
    #     AND under $200,000. Anything omitted on that basis is ≤10,000 shares, which
    #     is negligible against any pie wedge.
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            """
            WITH guard AS (
                SELECT MAX(u.last_period_end) AS max_unresolved
                FROM unresolved_13f_cusips u
                JOIN external_identifiers e
                  ON e.identifier_type = 'cusip'
                 AND e.identifier_value = u.cusip
                WHERE e.instrument_id = %(iid)s
            )
            SELECT c.filer_cik, c.filer_name, c.filer_type, c.ownership_nature,
                   c.source, c.source_accession, c.shares, c.period_end
            FROM ownership_institutions_current c
            CROSS JOIN guard g
            LEFT JOIN LATERAL (
                SELECT MAX(x.period_end) AS latest_filed_period
                FROM ownership_institutions_current x
                WHERE x.filer_cik = c.filer_cik
            ) n ON TRUE
            WHERE c.instrument_id = %(iid)s
              AND c.shares IS NOT NULL
              AND c.exposure_kind = 'EQUITY'
              AND NOT EXISTS (
                    SELECT 1 FROM institutional_filer_13f_notices nt
                    WHERE nt.filer_cik  = c.filer_cik
                      AND nt.period_end > c.period_end
              )
              AND NOT (
                    COALESCE(n.latest_filed_period > c.period_end, FALSE)
                    AND NOT COALESCE(g.max_unresolved >= c.period_end, FALSE)
              )
            """,
            {"iid": instrument_id},
        )
        for row in cur.fetchall():
            rows.append(
                _Candidate(
                    source="13f",
                    priority_rank=_PRIORITY_RANK["13f"],
                    filer_cik=str(row["filer_cik"]) if row["filer_cik"] else None,
                    filer_name=str(row["filer_name"]),
                    filer_type=(str(row["filer_type"]) if row["filer_type"] else None),
                    shares=Decimal(row["shares"]),
                    as_of_date=row.get("period_end"),  # type: ignore[arg-type]
                    accession_number=str(row.get("source_accession") or ""),
                    source_row_id=next(next_row_id),
                    ownership_nature=str(row["ownership_nature"]),
                )
            )

    return rows


def _read_notice_suppressions(conn: psycopg.Connection[Any], instrument_id: int) -> tuple[CorrectionApplied, ...]:
    """List the institution rows EXCLUDED by 13F-NT supersession (#1639), with
    the winning Notice, for the ``corrections_applied`` telemetry.

    The selection is the exact complement of the rollup institutions query's
    ``NOT EXISTS`` clause — these are the rows that filter removed. The lateral
    join picks the LATEST superseding Notice (``ORDER BY period_end DESC`` —
    never a bare ``LIMIT 1``, per the deterministic-pick rule). Without this an
    operator would see the institutions wedge shrink and the residual grow with
    no visible cause."""
    rows: list[CorrectionApplied] = []
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            """
            SELECT c.filer_cik, c.filer_name, c.shares,
                   c.period_end AS superseded_period,
                   n.period_end AS winning_nt_period,
                   n.accession_number AS winning_nt_accession
            FROM ownership_institutions_current c
            JOIN LATERAL (
                SELECT period_end, accession_number
                FROM institutional_filer_13f_notices nt
                WHERE nt.filer_cik = c.filer_cik
                  AND nt.period_end > c.period_end
                ORDER BY nt.period_end DESC, nt.accession_number DESC
                LIMIT 1
            ) n ON TRUE
            WHERE c.instrument_id = %s
              AND c.shares IS NOT NULL
              AND c.exposure_kind = 'EQUITY'
            ORDER BY c.shares DESC, c.filer_cik
            """,
            (instrument_id,),
        )
        for row in cur.fetchall():
            rows.append(
                CorrectionApplied(
                    kind="suppressed_by_13f_nt",
                    filer_cik=str(row["filer_cik"]),
                    filer_name=str(row["filer_name"]),
                    shares_removed=Decimal(row["shares"]),
                    superseded_period=row["superseded_period"],
                    winning_nt_period=row["winning_nt_period"],
                    winning_nt_accession=str(row["winning_nt_accession"]),
                    source_channel="13f",  # the folded channel (#1647 generic provenance)
                )
            )
    return tuple(rows)


def _read_hr_supersessions(conn: psycopg.Connection[Any], instrument_id: int) -> tuple[CorrectionApplied, ...]:
    """List the institution rows EXCLUDED by 13F-HR supersession (#2229), with the
    later filing that proves the exit, for the ``corrections_applied`` telemetry.

    The selection is the exact complement of the rollup institutions query's final
    ``NOT (...)`` clause — these are the rows that filter removed, so the two must be
    kept in step. Mirrors :func:`_read_notice_suppressions`: the lateral join picks
    the filer's LATEST subsequent period (``ORDER BY ... DESC`` on both keys, never a
    bare ``LIMIT 1``, per the deterministic-pick rule). Without this the operator
    would see the institutions wedge shrink with no visible cause — the same reason
    #1639 shipped its own producer.

    ``winning_accession`` is the LATER filing's accession, not the removed row's:
    Codex ckpt-2 caught it pointing at the superseded row while labelling it the
    winning source, which would send an operator auditing the correction to the
    losing filing.

    The 13F-NT exclusion is repeated here so a row suppressed by BOTH mechanisms is
    reported once, by :func:`_read_notice_suppressions` (the Notice is the stronger
    evidence: the filer declared it holds nothing reportable at all)."""
    rows: list[CorrectionApplied] = []
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            """
            WITH guard AS (
                SELECT MAX(u.last_period_end) AS max_unresolved
                FROM unresolved_13f_cusips u
                JOIN external_identifiers e
                  ON e.identifier_type = 'cusip'
                 AND e.identifier_value = u.cusip
                WHERE e.instrument_id = %(iid)s
            )
            SELECT c.filer_cik, c.filer_name, c.shares,
                   c.period_end AS superseded_period,
                   n.period_of_report AS winning_period,
                   n.accession_number AS winning_accession
            FROM ownership_institutions_current c
            CROSS JOIN guard g
            JOIN LATERAL (
                SELECT x.period_end AS period_of_report, x.source_accession AS accession_number
                FROM ownership_institutions_current x
                WHERE x.filer_cik = c.filer_cik
                  AND x.period_end > c.period_end
                ORDER BY x.period_end DESC, x.source_accession DESC
                LIMIT 1
            ) n ON TRUE
            WHERE c.instrument_id = %(iid)s
              AND c.shares IS NOT NULL
              AND c.exposure_kind = 'EQUITY'
              AND NOT EXISTS (
                    SELECT 1 FROM institutional_filer_13f_notices nt
                    WHERE nt.filer_cik  = c.filer_cik
                      AND nt.period_end > c.period_end
              )
              AND NOT COALESCE(g.max_unresolved >= c.period_end, FALSE)
            ORDER BY c.shares DESC, c.filer_cik
            """,
            {"iid": instrument_id},
        )
        for row in cur.fetchall():
            rows.append(
                CorrectionApplied(
                    kind="superseded_by_later_13f_hr",
                    filer_cik=str(row["filer_cik"]),
                    filer_name=str(row["filer_name"]),
                    shares_removed=Decimal(row["shares"]),
                    superseded_period=row["superseded_period"],
                    source_channel="13f",  # the folded channel (#1647 generic provenance)
                    winning_source="13f",
                    # The WINNER is the later filing that proves the exit, NOT the stale
                    # row being removed (Codex ckpt-2). Pointing this at
                    # ``c.source_accession`` would send an operator auditing the
                    # correction to the losing accession while labelling it the winner —
                    # mirrors ``winning_nt_accession`` on the NT kind, which names the
                    # Notice.
                    winning_accession=(str(row["winning_accession"]) if row["winning_accession"] else None),
                    detail=(
                        f"Filer reported holdings for {row['winning_period']} "
                        f"(accession {row['winning_accession']}) that omit this security; "
                        f"Form 13F Special Instruction 5b makes a holdings report a complete statement "
                        f"of the Manager's Section 13(f) holdings, so the {row['superseded_period']} "
                        f"position is closed."
                    ),
                )
            )
    return tuple(rows)


def _read_beyond_retention_insiders(conn: psycopg.Connection[Any], instrument_id: int) -> tuple[CorrectionApplied, ...]:
    """List the insider rows EXCLUDED as beyond the Form 4 ingest retention window
    (#2788), for the ``corrections_applied`` telemetry.

    The selection is the exact complement of the insiders query's exclusion because both
    interpolate the SAME :data:`_INSIDER_BEYOND_RETENTION_SQL` fragment — #2229 kept its
    pair in step by comment alone, and a comment does not fail when someone edits one
    side.

    ⚠ Read the ``detail`` string before quoting this correction as an exit. It is NOT
    ``superseded_by_later_13f_hr``. That one rests on a source rule — Form 13F Special
    Instruction 5b makes a holdings report a complete statement of the Manager's §13(f)
    holdings, so omitting a security is affirmative evidence of an exit. **Section 16 has
    no such rule.** Form 4 is transaction-triggered (Exchange Act §16(a); the transaction
    codes in ``data-sources/sec-edgar.md`` §2.3 — ``S``/``D``/``G``/``U`` — arrive as
    FILINGS, not as silence), and Rule 16a-2's obligation simply ENDS when the person
    ceases to be an insider, which is why a frozen row stops moving rather than going to
    zero. So this correction says only that we no longer hold in-retention evidence, and
    the operator-facing string must keep saying that.

    The rows this removes are dominated by one event rather than by attrition: the #2701
    research ingest ran ``ingest_insider_dataset_archive`` with
    ``retention_cutoff_override=2006-01-01`` on 2026-08-14 and wrote pre-retention Form 4
    rows into ``ownership_insiders_observations`` — the table
    ``ownership_insiders_current`` projects — while its own docstring asserted the
    override "CHANGES NO DEFAULT" for "the operator ALERTING path". The ownership rollup
    was the unguarded consumer. Reproduce the split with
    ``scripts/audit_2788_insider_retention.py --census``; do not hand-copy its figures
    here, they move with every ingest."""
    rows: list[CorrectionApplied] = []
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            f"""
            SELECT oc.holder_cik, oc.holder_name, oc.shares, oc.source,
                   oc.period_end, oc.filed_at::date AS filed_on,
                   oc.source_accession
            FROM ownership_insiders_current oc
            WHERE oc.instrument_id = %(iid)s
              AND oc.shares IS NOT NULL
              -- Same de-collision the insiders read applies. Without it a stale
              -- accession present in BOTH pipelines is reported twice and
              -- ``shares_removed`` doubles (Codex checkpoint 2).
              AND NOT ({_INSIDER_DUAL_PIPELINE_DECOLLISION_SQL})
              AND ({_INSIDER_BEYOND_RETENTION_SQL})
            ORDER BY oc.shares DESC, oc.holder_cik, oc.holder_name
            """,
            {"iid": instrument_id, "form4_cutoff": form4_retention_cutoff()},
        )
        for row in cur.fetchall():
            # Narrowed explicitly, as in _read_section16_exit_insiders: the fragment only
            # selects these two sources.
            is_form3 = str(row["source"]) == "form3"
            if is_form3:
                detail = (
                    f"This holder's Form 3 initial statement was filed {row['filed_on']} "
                    f"(accession {row['source_accession']}), before the "
                    f"{form4_retention_cutoff()} Form 4 ingest retention cutoff (#1233 §4.3). "
                    f"The holder has filed Form 4s on this instrument since, so the initial "
                    f"statement no longer stands as the only evidence of a holder who never "
                    f"transacted, and it is held to the same cutoff (#2226). The holder's Form 4 "
                    f"rows carry the position from here. NOT evidence the holder sold."
                )
            else:
                detail = (
                    f"Last Form 4 evidence for this holder was filed {row['filed_on']} "
                    f"(accession {row['source_accession']}), before the "
                    f"{form4_retention_cutoff()} Form 4 ingest retention cutoff "
                    f"(#1233 §4.3). NOT evidence the holder sold — Form 4 is "
                    f"transaction-triggered, so silence proves nothing; we no longer "
                    f"hold in-retention evidence of the position."
                )
            rows.append(
                CorrectionApplied(
                    kind="insider_beyond_form4_retention",
                    filer_cik=str(row["holder_cik"]) if row["holder_cik"] else None,
                    filer_name=str(row["holder_name"]),
                    shares_removed=Decimal(row["shares"]),
                    superseded_period=row["period_end"],
                    source_channel="form3" if is_form3 else "form4",
                    detail=detail,
                )
            )
    return tuple(rows)


def _read_section16_exit_insiders(conn: psycopg.Connection[Any], instrument_id: int) -> tuple[CorrectionApplied, ...]:
    """List the insider rows EXCLUDED because the holder declared a Section 16 exit on the
    form itself (#2788 / #2226 M1), for the ``corrections_applied`` telemetry.

    Selects the exact complement of the insiders read by interpolating the SAME
    :data:`_INSIDER_SECTION16_EXIT_SQL`, plus the rest of that query's selection —
    ``shares IS NOT NULL``, the instrument, and
    :data:`_INSIDER_DUAL_PIPELINE_DECOLLISION_SQL`. Without the de-collision an accession
    present in both ingest pipelines contributes one row to the wedge and two here, so
    ``shares_removed`` would tell an operator twice the shares had left (the #2788 ckpt-2
    finding recorded on :data:`_INSIDER_DUAL_PIPELINE_DECOLLISION_SQL`).

    A row matching BOTH this and :data:`_INSIDER_BEYOND_RETENTION_SQL` is reported ONCE,
    under retention — hence the ``AND NOT (retention)`` below. Retention is the weaker
    claim about the same row ("we no longer hold evidence") and is already shipped;
    reporting both would double-count the same shares in the telemetry. Mirrors
    :func:`_read_notice_suppressions` winning over :func:`_read_hr_supersessions`.

    ⚠ ``winning_accession`` here is the TIP filing carrying the exit box, and for this kind
    that is frequently the removed row's OWN accession. On
    ``superseded_by_later_13f_hr`` pointing the winner at the removed row was a defect
    (Codex ckpt-2 on #2229); here it is correct, because the evidence IS that row's filing.
    Do not "fix" it to point elsewhere.

    ⚠ The correction is NOT an exit from the stock. Section 16 status ended; the shares may
    still sit in the same hands and simply stop being attributable to this channel. The
    ``detail`` string below is the operator-facing contract for that and must keep saying
    it. Reproduce the census with
    ``PYTHONPATH=. uv run python -m scripts.audit_2788_section16_exit --census``; do not
    hand-copy its figures into prose, they move with every ingest."""
    rows: list[CorrectionApplied] = []
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            f"""
            SELECT oc.holder_cik, oc.holder_name, oc.shares, oc.period_end, oc.source,
                   (SELECT t.source_accession
                      FROM ownership_insiders_current t
                      JOIN insider_filings tf
                        ON tf.accession_number = t.source_accession
                     WHERE t.instrument_id       = oc.instrument_id
                       AND t.holder_identity_key = oc.holder_identity_key
                       AND t.period_end          = {_INSIDER_TIP_PERIOD_SQL}
                       AND NOT tf.is_tombstone
                       AND tf.not_subject_to_section_16 IS TRUE
                     ORDER BY t.source_accession DESC
                     LIMIT 1) AS evidence_accession,
                   {_INSIDER_TIP_PERIOD_SQL} AS tip_period
            FROM ownership_insiders_current oc
            WHERE oc.instrument_id = %(iid)s
              AND oc.shares IS NOT NULL
              AND NOT ({_INSIDER_DUAL_PIPELINE_DECOLLISION_SQL})
              AND NOT ({_INSIDER_BEYOND_RETENTION_SQL})
              AND ({_INSIDER_SECTION16_EXIT_SQL})
            ORDER BY oc.shares DESC, oc.holder_cik, oc.holder_name
            """,
            {"iid": instrument_id, "form4_cutoff": form4_retention_cutoff()},
        )
        for row in cur.fetchall():
            # The insiders projection only ever holds these two sources (its CHECK admits
            # more, but no writer uses them here). Narrowed explicitly rather than cast, so
            # a third source arriving surfaces as a visibly missing channel instead of a
            # Literal violation at serialization — the #2229 failure shape.
            removed_channel: SourceTag | None = "form3" if str(row["source"]) == "form3" else "form4"
            rows.append(
                CorrectionApplied(
                    kind="insider_section16_exit_declared",
                    filer_cik=str(row["holder_cik"]) if row["holder_cik"] else None,
                    filer_name=str(row["holder_name"]),
                    shares_removed=Decimal(row["shares"]),
                    superseded_period=row["period_end"],
                    # The REMOVED row's own channel, not the evidence's. A declared exit
                    # takes the holder's whole position, so an older form3 row goes with
                    # it — and reporting that as form4 would make it indistinguishable
                    # from a removed Form 4 row (Codex ckpt-2). ``winning_source`` below
                    # already records that the evidence itself is a Form 4/5.
                    source_channel=removed_channel,
                    # ``form4`` covers Form 5 too, and the distinction is genuinely lost
                    # here — but it was lost UPSTREAM, by design, not in this producer.
                    # :data:`SourceTag` has no ``form5`` member because
                    # ``sec_insider_dataset_ingest._map_form_to_source`` folds 4 / 4-A /
                    # 5 / 5-A into ``form4`` ("Form 5 is the annual catch-up of the same
                    # Form-4 transaction universe"). Both forms carry the exit box under
                    # the same General Instruction 1(b), so nothing about THIS rule turns
                    # on which one it was; 20 of the 3,270 flagged filings are a "5", and
                    # anyone who needs that reads ``insider_filings.document_type``.
                    winning_source="form4",
                    winning_accession=(str(row["evidence_accession"]) if row["evidence_accession"] else None),
                    detail=(
                        f"Reporting person checked the Form 4/5 exit box on accession "
                        f"{row['evidence_accession']} (period {row['tip_period']}), declaring "
                        f"they are no longer subject to Section 16 (Form 4 General Instruction "
                        f"1(b)). A change of STATUS, not a sale: these shares are no longer "
                        f"insider ownership and move to the unattributed residual."
                    ),
                )
            )
    return tuple(rows)


def _collect_funds_from_current(conn: psycopg.Connection[Any], instrument_id: int) -> list[Holder]:
    """Build the funds-slice holder set from ``ownership_funds_current``.

    Each row in ``ownership_funds_current`` is one (fund_series, instrument)
    position — already deduped by the table's ``(instrument_id, fund_series_id)``
    PRIMARY KEY (the refresh function picks the latest filing per series).
    No cross-source dedup needed: N-PORT is the only source and the funds
    slice is a memo overlay (``denominator_basis="institution_subset"``)
    that doesn't compete with the pie-wedge slices.

    Holders surface ``filer_name = fund_series_name`` (the operator-visible
    fund identity, e.g. "Vanguard 500 Index Fund") rather than
    ``fund_filer_cik`` / ``fund_filer_name`` (the trust/manager) — per
    the #919 acceptance "Fidelity Contrafund's AAPL position renders
    separately from Fidelity's 13F-HR aggregate".

    Funds always carry ``winning_source='nport'`` and ``filer_type=None``
    (filer-type is a 13F-HR notion; N-PORT's series-level identity has
    no analogous discriminator). ``pct_outstanding`` is filled in by
    :func:`_build_slice` once the denominator is known.
    """
    holders: list[Holder] = []
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            """
            SELECT fund_series_id, fund_series_name, fund_filer_cik,
                   shares, source_accession, period_end
            FROM ownership_funds_current
            WHERE instrument_id = %s
              AND shares IS NOT NULL
              AND shares > 0
            """,
            (instrument_id,),
        )
        for row in cur.fetchall():
            accession = str(row.get("source_accession") or "")
            holders.append(
                Holder(
                    filer_cik=str(row["fund_filer_cik"]) if row.get("fund_filer_cik") else None,
                    filer_name=str(row["fund_series_name"]),
                    shares=Decimal(row["shares"]),
                    pct_outstanding=Decimal(0),  # filled by _build_slice
                    winning_source="nport",
                    winning_accession=accession,
                    winning_edgar_url=edgar_archive_url(accession),
                    as_of_date=row.get("period_end"),  # type: ignore[arg-type]
                    filer_type=None,
                    dropped_sources=(),
                )
            )
    return holders


def _collect_esop_from_current(conn: psycopg.Connection[Any], instrument_id: int) -> list[Holder]:
    """Build the esop-slice holder set from ``ownership_esop_current`` (#961).

    Each row is one (instrument, plan_name) DEF 14A-disclosed ESOP /
    employee-benefit-plan holding — PK-deduped at the table level
    (``ownership_esop_current`` PK is ``(instrument_id, plan_name)``),
    same shape as :func:`_collect_funds_from_current`.

    #843's spec (`docs/proposals/etl/def14a-bene-table-extension.md`)
    originally called for tagging matching ``ownership_funds_current``
    rows via ``plan_trustee_cik = fund_filer_cik``. Full-population
    check (2026-07-03, all 15 populated rows) found ``plan_trustee_cik``
    is NULL on every row — the DEF 14A beneficial-ownership table gives
    free-text trustee names ("Kearny Bank ESOP Trust c/o Pentegra
    Services, Inc."), never a resolvable CIK, so that join can never
    match. Rendering ESOP as its own memo-overlay slice (mirroring
    funds/def14a_unmatched) surfaces the same already-validated data
    without depending on a join key that doesn't exist.

    Holders surface ``filer_name = plan_name`` (the operator-visible
    plan identity) with ``filer_cik=None`` (no resolvable trustee CIK)
    and ``winning_source='def14a'`` (the schema's fixed source value).
    ``pct_outstanding`` is filled in by :func:`_build_slice`.
    """
    holders: list[Holder] = []
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            """
            SELECT plan_name, shares, source_accession, period_end
            FROM ownership_esop_current
            WHERE instrument_id = %s
              AND shares IS NOT NULL
              AND shares > 0
            """,
            (instrument_id,),
        )
        for row in cur.fetchall():
            accession = str(row.get("source_accession") or "")
            holders.append(
                Holder(
                    filer_cik=None,
                    filer_name=str(row["plan_name"]),
                    shares=Decimal(row["shares"]),
                    pct_outstanding=Decimal(0),  # filled by _build_slice
                    winning_source="def14a",
                    winning_accession=accession,
                    winning_edgar_url=edgar_archive_url(accession),
                    as_of_date=row.get("period_end"),  # type: ignore[arg-type]
                    filer_type=None,
                    dropped_sources=(),
                )
            )
    return holders


def _read_treasury_from_current(
    conn: psycopg.Connection[Any], instrument_id: int
) -> tuple[Decimal | None, date | None]:
    """Read latest treasury from ``ownership_treasury_current`` instead
    of walking ``financial_periods``. Used when the rollup
    feature-flag selects the new read path (#840.E).

    ``ownership_treasury_current`` PK is ``(instrument_id)`` so there
    is at most one row per instrument by construction. The explicit
    ``ORDER BY period_end DESC LIMIT 1`` is defence in depth — bot
    review for #840.E PR #861 caught the prior version trusting
    ``fetchone()`` without an ORDER BY clause; that path would have
    returned an arbitrary row if the PK was ever weakened in a future
    migration."""
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            """
            SELECT treasury_shares, period_end
            FROM ownership_treasury_current
            WHERE instrument_id = %s
              AND treasury_shares IS NOT NULL
            ORDER BY period_end DESC
            LIMIT 1
            """,
            (instrument_id,),
        )
        row = cur.fetchone()
    if row is None:
        return None, None
    return Decimal(row["treasury_shares"]), row.get("period_end")  # type: ignore[arg-type]


def _read_def14a_unmatched_from_current(conn: psycopg.Connection[Any], instrument_id: int) -> list[dict[str, Any]]:
    """Return DEF 14A holdings from ``ownership_def14a_current`` in
    the same dict shape as the legacy ``def14a_beneficial_holdings``
    SELECT — so the existing ``_enrich_and_union_def14a`` enrichment
    can run against either source unchanged."""
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        # Bot review for #840.E PR #861: ``row_number() OVER ()`` with
        # no ORDER BY inside the window frame is non-deterministic
        # across executions. ``holder_id`` here is a synthetic id that
        # ``_enrich_and_union_def14a`` carries through to the
        # ``_Candidate.source_row_id`` field and the dedup tie-breaker
        # touches it on equal-priority/equal-date pairs. Pin the
        # ordering to ``holder_name_key`` (deterministic identity) so
        # the synthetic id is stable across runs.
        cur.execute(
            """
            SELECT
                row_number() OVER (ORDER BY holder_name_key, ownership_nature) AS holding_id,
                holder_name,
                holder_role,
                ownership_nature,
                shares,
                period_end AS as_of_date,
                source_accession AS accession_number
            FROM ownership_def14a_current
            WHERE instrument_id = %s
              AND shares IS NOT NULL
            """,
            (instrument_id,),
        )
        return [dict(r) for r in cur.fetchall()]


def _read_def14a_drift(conn: psycopg.Connection[Any], instrument_id: int) -> Def14ADriftInfo | None:
    """Summarise this instrument's warning/critical drift alerts for the
    chip (#966). Read-only over ``def14a_drift_alerts`` (the detector
    runs at the write loci, never here). ``info`` severity excluded —
    unmatched-name noise already renders as the ``def14a_unmatched``
    slice. Returns None when no warning/critical alerts exist.

    Uses the existing ``(instrument_id, detected_at)`` index for the
    instrument scope; the residual severity filter walks that
    instrument's handful of alert rows.
    """
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            """
            SELECT holder_name, severity, drift_pct
            FROM def14a_drift_alerts
            WHERE instrument_id = %(iid)s
              AND severity IN ('warning', 'critical')
            ORDER BY drift_pct DESC NULLS LAST, holder_name
            """,
            {"iid": instrument_id},
        )
        rows = cur.fetchall()
    if not rows:
        return None
    worst: Literal["warning", "critical"] = "critical" if any(r["severity"] == "critical" for r in rows) else "warning"
    n = len(rows)
    holders_phrase = f"{n} holder diverges" if n == 1 else f"{n} holders diverge"
    chip = (
        f"Proxy vs insider-stream drift: {holders_phrase} ≥5% between the "
        f"DEF 14A table and Form 4 cumulative positions — possible missed "
        f"or unreported insider filings."
    )
    return Def14ADriftInfo(
        worst_severity=worst,
        alert_count=n,
        chip=chip,
        holders=tuple(str(r["holder_name"]) for r in rows[:3]),
    )


def _read_nonvested_awards(
    conn: psycopg.Connection[Any], instrument_id: int, *, today: date
) -> NonvestedAwardsInfo | None:
    """Unvested-award memo (#844): winner accession = latest filed
    ``award_type`` filing; figure = the read-rule pick over the winner's
    latest-period rows (``select_nonvested_memo`` — never a Σ; the axis is
    non-additive). None on no data, read-rule abstention, or a note staler
    than the shared 548-day bound."""
    from app.services.fsnds_notes_facts import select_nonvested_memo

    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            """
            WITH winner AS (
                SELECT f.source_accession
                  FROM instrument_dimensional_facts f
                 WHERE f.instrument_id = %(iid)s AND f.axis = 'award_type' AND NOT f.is_subtotal
                 ORDER BY f.filed_at DESC, f.source_accession DESC
                 LIMIT 1
            ),
            latest AS (
                SELECT MAX(f.period_end) AS period_end
                  FROM instrument_dimensional_facts f
                  JOIN winner w ON w.source_accession = f.source_accession
                 WHERE f.instrument_id = %(iid)s AND f.axis = 'award_type' AND NOT f.is_subtotal
            )
            SELECT f.member_qname, f.member_label, f.val,
                   f.period_end, f.source_accession
              FROM instrument_dimensional_facts f
              JOIN winner w ON w.source_accession = f.source_accession
              JOIN latest l ON l.period_end = f.period_end
             WHERE f.instrument_id = %(iid)s AND f.axis = 'award_type' AND NOT f.is_subtotal
            """,
            {"iid": instrument_id},
        )
        rows = cur.fetchall()
    if not rows:
        return None
    period_end: date = rows[0]["period_end"]
    if _denominator_too_stale(period_end, today):
        return None
    memo = select_nonvested_memo([(str(r["member_qname"]), str(r["member_label"]), Decimal(r["val"])) for r in rows])
    if memo is None:
        return None
    return NonvestedAwardsInfo(
        shares=memo.shares,
        label=memo.label,
        period_end=period_end,
        source_accession=str(rows[0]["source_accession"]),
    )


_DRS_MAX_AGE_DAYS: Final[int] = 400


def _read_drs(conn: psycopg.Connection[Any], instrument_id: int, *, today: date) -> DrsInfo | None:
    """Latest DRS disclosure for the chip (#844 PR-2): newest row by the
    disclosure's own as-of date (falling back to filed date when the
    sentence carried none), suppressed past the 400-day bound."""
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            """
            SELECT registered_shares, registered_pct, street_shares, street_pct,
                   holders_of_record,
                   COALESCE(as_of_date, (filed_at AT TIME ZONE 'UTC')::date) AS effective_as_of,
                   source_accession
              FROM ownership_drs_observations
             WHERE instrument_id = %(iid)s
             ORDER BY COALESCE(as_of_date, (filed_at AT TIME ZONE 'UTC')::date) DESC, filed_at DESC
             LIMIT 1
            """,
            {"iid": instrument_id},
        )
        row = cur.fetchone()
    if row is None:
        return None
    effective: date = row["effective_as_of"]
    if (today - effective).days > _DRS_MAX_AGE_DAYS:
        return None
    return DrsInfo(
        registered_shares=Decimal(row["registered_shares"]),
        registered_pct=Decimal(row["registered_pct"]) if row["registered_pct"] is not None else None,
        street_shares=Decimal(row["street_shares"]) if row["street_shares"] is not None else None,
        street_pct=Decimal(row["street_pct"]) if row["street_pct"] is not None else None,
        holders_of_record=row["holders_of_record"],
        as_of_date=effective,
        source_accession=str(row["source_accession"]),
    )


def _enrich_and_union_def14a(
    conn: psycopg.Connection[Any],
    instrument_id: int,
    sql_candidates: list[_Candidate],
    *,
    def14a_rows: list[dict[str, Any]],
) -> tuple[list[_Candidate], list[_Candidate]]:
    """Resolve each DEF 14A holder to a filer_cik and union into the
    candidate set. Returns ``(matched_candidates, unmatched_candidates)``.

    Under the two-axis model (#840 P1 + #905 cutover) DEF 14A
    candidates carry ``ownership_nature='beneficial'`` and live in
    their own dedup group separate from same-CIK Form 4 (direct) /
    Form 3 (direct) rows. Matched DEF 14A rows therefore surface as
    independent holders in the insiders slice rather than collapsing
    into a Form 4 ``dropped_source``.

    Unmatched DEF 14A rows go directly to the ``def14a_unmatched``
    slice keyed on the holder name — no CIK is available to dedup
    against. These are mostly named officers in the proxy who never
    filed a Form 4 / Form 3.

    ``def14a_rows`` shape: ``{holding_id, holder_name, holder_role,
    ownership_nature, shares, as_of_date, accession_number}`` — supplied by
    :func:`_read_def14a_unmatched_from_current`. Codex pre-push review
    for #905 caught the prior shape that omitted ``ownership_nature``:
    ``ownership_def14a_current`` PK is
    ``(instrument_id, holder_name_key, ownership_nature)`` so a single
    holder can carry both a beneficial row and a voting row. Without
    ``ownership_nature`` on the candidate, those rows would collapse
    into one in :func:`_dedup_by_priority`.
    """
    matched: list[_Candidate] = list(sql_candidates)
    unmatched: list[_Candidate] = []
    for row in def14a_rows:
        is_matched, cik, _known_shares = resolve_holder_to_filer(
            conn,
            instrument_id=instrument_id,
            holder_name=str(row["holder_name"]),  # type: ignore[arg-type]
        )
        candidate = _Candidate(
            source="def14a",
            priority_rank=_PRIORITY_RANK["def14a"],
            filer_cik=cik,
            filer_name=str(row["holder_name"]),  # type: ignore[arg-type]
            filer_type=None,
            shares=Decimal(row["shares"]),  # type: ignore[arg-type]
            as_of_date=row.get("as_of_date"),  # type: ignore[arg-type]
            accession_number=str(row["accession_number"]),  # type: ignore[arg-type]
            source_row_id=int(row["holding_id"]),  # type: ignore[arg-type]
            ownership_nature=str(row["ownership_nature"]) if row.get("ownership_nature") else None,
            holder_role=str(row["holder_role"]) if row.get("holder_role") else None,
        )
        # Use the resolver's ``matched`` flag, not just ``cik is not
        # None``. The resolver returns ``matched=True, cik=None`` for a
        # legacy NULL-CIK Form 4 row that name-matches the holder; that
        # is a clean reconciliation, not a coverage gap. Routing it to
        # ``unmatched`` would have lost the holder twice — once from
        # the ``insiders`` slice (DEF 14A loses priority to the legacy
        # Form 4 it matched) and once again on the chart because the
        # resolver couldn't pin a CIK. Codex pre-push review (Batch 1
        # of #788) caught this.
        if is_matched:
            matched.append(candidate)
        else:
            unmatched.append(candidate)
    return matched, unmatched


def _dedup_by_priority(candidates: Iterable[_Candidate]) -> list[Holder]:
    """Group candidates by identity key, pick the highest-priority
    survivor per group, ship the losers as ``dropped_sources``.

    Tie-break sequence — applied via a chain of stable sorts (last
    sort = most significant):

      1. ``priority_rank`` ascending (lower wins: form4=1 beats 13f=5)
      2. ``as_of_date`` descending (newest wins; NULL last)
      3. ``accession_number`` descending (lex-larger = later in the
         filer-year sequence wins)
      4. ``source_row_id`` descending (final pin against ties)

    Matches the pinned spec sequence Codex reviewed.
    """
    # Codex pre-push review for #840.E: include ``ownership_nature``
    # in the dedup identity key. Without this, a holder's direct +
    # indirect rows from ``ownership_*_current`` collapse into one
    # and the second nature is silently dropped.
    groups: dict[str, list[_Candidate]] = {}
    for c in candidates:
        base_key = _identity_key(c.filer_cik, c.filer_name)
        key = f"{base_key}|{c.ownership_nature}" if c.ownership_nature else base_key
        groups.setdefault(key, []).append(c)

    survivors: list[Holder] = []
    for cands in groups.values():
        # Stable sorts applied bottom-up so the final ordering is
        # priority_rank → as_of_date desc → accession desc → row_id desc.
        cands.sort(key=lambda c: c.source_row_id, reverse=True)
        cands.sort(key=lambda c: c.accession_number, reverse=True)
        cands.sort(key=lambda c: c.as_of_date or date.min, reverse=True)
        cands.sort(key=lambda c: c.priority_rank)
        winner = cands[0]
        losers = cands[1:]
        survivors.append(
            Holder(
                filer_cik=winner.filer_cik,
                filer_name=winner.filer_name,
                shares=winner.shares,
                pct_outstanding=Decimal(0),  # filled by _build_slice once denom known
                winning_source=winner.source,
                winning_accession=winner.accession_number,
                winning_edgar_url=edgar_archive_url(winner.accession_number),
                as_of_date=winner.as_of_date,
                filer_type=winner.filer_type,
                ownership_nature=winner.ownership_nature,
                # ANY candidate row for this identity, not just the winning one:
                # a filer can check "10% Owner" on one accession and omit it on a
                # later amendment, and the relationship is a property of the
                # holder, not of the winning filing (#2230).
                is_ten_percent_owner=any(c.is_ten_percent_owner for c in cands),
                # ``any``, not ``all`` and not the WINNER's flag (#2386): the group is
                # already keyed on ``ownership_nature``, so every candidate here carries
                # the SAME string, and one XML-attested row means this holder did report
                # that D/I value on a Table I. Taking it from the winning candidate
                # instead (Codex ckpt-2 P2) would drop an attested ``direct`` out of
                # ``n_direct`` whenever a later dataset row won the tie-break — widening
                # :func:`_is_deemed_chain`, which counts ``direct`` AGAINST admission.
                # That is the false-positive direction #1652/#2230 exist to avoid, and
                # the class is empty anyway: no (instrument, identity, nature) group in
                # the corpus mixes the two provenances. Re-check with the mixed-group
                # query recorded on #2386 before assuming otherwise.
                nature_from_table_i=any(c.nature_from_table_i for c in cands),
                # The WINNER's, unlike the two flags above: it describes the row whose
                # ``shares`` is shown, and a loser's figure is not counted (#3227 item 4).
                joint_filing_lines=winner.joint_filing_lines,
                # The WINNER's too: it is a property of the counted row's shares.
                joint_di_restatement=winner.joint_di_restatement,
                line_components=winner.line_components,
                dropped_sources=tuple(
                    DroppedSource(
                        source=loser.source,
                        accession_number=loser.accession_number,
                        shares=loser.shares,
                        as_of_date=loser.as_of_date,
                        edgar_url=edgar_archive_url(loser.accession_number),
                        # Same identity as the winner by construction — the group key
                        # IS ``_identity_key`` — but taken from the loser so the field
                        # always means "who filed THIS entry" (#3189 finding 15).
                        filer_cik=loser.filer_cik,
                        filer_name=loser.filer_name,
                    )
                    for loser in losers
                ),
            )
        )
    return survivors


# ---------------------------------------------------------------------------
# Slice + residual + coverage assembly
# ---------------------------------------------------------------------------


_SLICE_LABELS: dict[SliceCategory, str] = {
    "insiders": "Insiders",
    "blockholders": "Blockholders",
    "institutions": "Institutions",
    "etfs": "ETFs",
    "def14a_unmatched": "Proxy-only (DEF 14A)",
    "funds": "Mutual funds (N-PORT)",
    "esop": "Employee benefit plans (ESOP)",
    # #2215. Named for WHY it is separate, following ``def14a_unmatched``:
    # these >5% filings are counted, just not here. "(counted elsewhere)" is the
    # whole point of the row — a label like "Blockholders (memo)" would read as
    # a second, uncounted stake.
    "blockholders_restated": "Blockholders counted elsewhere (13D/G)",
}


def _dedup_within_source(candidates: Iterable[_Candidate]) -> list[Holder]:
    """Per-CIK (or per-name fallback) dedup *within* a single source —
    used by the blockholders pipeline post-#837 so 13D/G filings are
    not eliminated by the cross-source ``form4 > 13d/g`` priority chain.

    Same identity-key + tie-break sequence as
    :func:`_dedup_by_priority` but no cross-source priority race —
    every input row is the same source, so the winner is just the
    latest amendment for that CIK / name. Cohen's 13D/A latest
    amendment wins over his 13D original; both Cohen Form 4 (direct)
    and Cohen 13D/A (beneficial) survive elsewhere because they no
    longer compete in the same dedup pool."""
    # Codex pre-push review for #840.E: include ``ownership_nature``
    # in the dedup identity key whenever it's set (always under the
    # flag-ON path, never under legacy). Without this, a holder's
    # direct + indirect rows from ``ownership_*_current`` collapse
    # into one and the second nature is silently dropped.
    groups: dict[str, list[_Candidate]] = {}
    for c in candidates:
        base_key = _identity_key(c.filer_cik, c.filer_name)
        key = f"{base_key}|{c.ownership_nature}" if c.ownership_nature else base_key
        groups.setdefault(key, []).append(c)

    survivors: list[Holder] = []
    for cands in groups.values():
        cands.sort(key=lambda c: c.source_row_id, reverse=True)
        cands.sort(key=lambda c: c.accession_number, reverse=True)
        cands.sort(key=lambda c: c.as_of_date or date.min, reverse=True)
        # Same-source: priority_rank ties (13d == 13g == 3); the prior
        # sorts decide.
        winner = cands[0]
        losers = cands[1:]
        survivors.append(
            Holder(
                filer_cik=winner.filer_cik,
                filer_name=winner.filer_name,
                shares=winner.shares,
                pct_outstanding=Decimal(0),
                winning_source=winner.source,  # type: ignore[arg-type]
                winning_accession=winner.accession_number,
                winning_edgar_url=edgar_archive_url(winner.accession_number),
                as_of_date=winner.as_of_date,
                filer_type=winner.filer_type,
                ownership_nature=winner.ownership_nature,
                # ANY candidate row for this identity, not just the winning one:
                # a filer can check "10% Owner" on one accession and omit it on a
                # later amendment, and the relationship is a property of the
                # holder, not of the winning filing (#2230).
                is_ten_percent_owner=any(c.is_ten_percent_owner for c in cands),
                # ``any``, not ``all`` and not the WINNER's flag (#2386): the group is
                # already keyed on ``ownership_nature``, so every candidate here carries
                # the SAME string, and one XML-attested row means this holder did report
                # that D/I value on a Table I. Taking it from the winning candidate
                # instead (Codex ckpt-2 P2) would drop an attested ``direct`` out of
                # ``n_direct`` whenever a later dataset row won the tie-break — widening
                # :func:`_is_deemed_chain`, which counts ``direct`` AGAINST admission.
                # That is the false-positive direction #1652/#2230 exist to avoid, and
                # the class is empty anyway: no (instrument, identity, nature) group in
                # the corpus mixes the two provenances. Re-check with the mixed-group
                # query recorded on #2386 before assuming otherwise.
                nature_from_table_i=any(c.nature_from_table_i for c in cands),
                dropped_sources=tuple(
                    DroppedSource(
                        source=loser.source,  # type: ignore[arg-type]
                        accession_number=loser.accession_number,
                        shares=loser.shares,
                        as_of_date=loser.as_of_date,
                        edgar_url=edgar_archive_url(loser.accession_number),
                        filer_cik=loser.filer_cik,
                        filer_name=loser.filer_name,
                    )
                    for loser in losers
                ),
            )
        )
    return survivors


# ---------------------------------------------------------------------------
# Owner-identity reconciliation — one beneficial owner, counted once (#1640)
# See docs/specs/etl/2026-06-15-ownership-owner-once-dedup.md
# ---------------------------------------------------------------------------

# Beneficial-restatement sources: each is an estimate of the SAME total
# beneficial stake (Rule 13d-3). DEF 14A beneficial ≈ Form-4 Section-16 total
# ≈ 13D/G beneficial — overlapping, so a single owner's contribution is the
# MAX across them (not the sum).
_BENEFICIAL_SOURCES: Final[frozenset[SourceTag]] = frozenset({"form4", "form3", "def14a", "13d", "13g"})
# Section-16 / management sources: presence of any one makes the owner an
# insider regardless of any other channel.
_INSIDER_SOURCES: Final[frozenset[SourceTag]] = frozenset({"form4", "form3", "def14a"})
# Sources whose per-owner nature rows ADD (Form 4 / Form 3 ``direct`` +
# ``indirect`` are distinct Section-16 holdings — the #905 JPM rule). Every
# other source's nature rows OVERLAP (DEF 14A ``beneficial`` vs ``voting``, a
# single 13D/G beneficial figure, a single 13F economic position) and so are
# collapsed to their largest representative, never summed (Codex #1640 ckpt-2).
_ADDITIVE_SOURCES: Final[frozenset[SourceTag]] = frozenset({"form4", "form3"})
# Within an additive source, only these natures are the distinct Section-16
# holdings that SUM (#905). A ``beneficial`` / ``voting`` / ``economic`` row is an
# OVERLAPPING restatement of the owner's total (Rule 13d-3, prevention-log 1835)
# and must MAX against the additive sum, never add to it. The bulk SEC insider
# dataset (`sec_insider_dataset_ingest._map_relationship`) relabels a 10%-owner's
# directly-held lot ``beneficial`` purely from the relationship flag, so the same
# Form-4 position lands under BOTH a ``direct``/``indirect`` (XML) and a
# ``beneficial`` (dataset) row; summing them double-counts one stake.
_ADDITIVE_NATURES: Final[frozenset[str]] = frozenset({"direct", "indirect"})
# Public for the DEF 14A drift detector (#3883), which totals a filer's rows by the same rule.
ADDITIVE_NATURES: Final = _ADDITIVE_NATURES


def _is_additive_lot(h: Holder) -> bool:
    """True when ``h`` is a distinct Section-16 lot that SUMs (#905): an additive nature,
    and not a joint filing's ``indirect`` restatement of the same owner's ``direct`` block
    (#3349), which :func:`_source_rows_and_total` never counts."""
    return (h.ownership_nature or "direct") in _ADDITIVE_NATURES and not h.joint_di_restatement


def _argmax_source(sources: Iterable[SourceTag], src_total: dict[SourceTag, Decimal]) -> SourceTag:
    """Source carrying the owner's largest total; tie-break to the
    higher-priority (lower ``_PRIORITY_RANK``) source so form4 beats 13d
    on equal shares.

    ⚠ The trailing ``s`` is what makes this DETERMINISTIC (#3189 finding 16).
    ``13d`` and ``13g`` share ``_PRIORITY_RANK`` 3 deliberately, and ``sources``
    is built from ``set(by_source)`` — ``str`` hashing is salted per process, so
    without a total key the owner's ``figure_src`` (and hence which filings even
    become ``dropped_sources``) varied between two renders of identical data. No
    published rule chooses between a 13D and a 13G at equal shares, so this is
    fixed BY CONSTRUCTION: lexicographically larger wins, matching the direction
    :func:`_dedup_by_priority` already uses for ``accession_number``.
    """
    return max(sources, key=lambda s: (src_total[s], -_PRIORITY_RANK[s], s))


def _source_rows_and_total(source: SourceTag, rows: list[Holder]) -> tuple[list[Holder], Decimal]:
    """The display rows + owner subtotal for one ``(owner, source)``.

    Additive sources (Form 4 / Form 3): the ``direct`` + ``indirect`` nature rows
    are distinct Section-16 holdings and SUM (#905); a ``beneficial`` (or
    ``voting`` / ``economic``) row is an OVERLAPPING restatement of the owner's
    total (Rule 13d-3, prevention-log 1835) and MAXes against that sum rather than
    adding to it — the within-source half of the regime the earlier source-level
    code missed (the dual-pipeline ``direct`` vs dataset-``beneficial`` collision,
    #788). Owner subtotal = ``MAX(additive_sum, overlap_max)``; this is monotone —
    it can only remove or hold counted shares vs the old blanket sum, never add
    (verified on the full dev population, all 1,206 same-accession both-nature
    groups). Overlapping sources (DEF 14A beneficial/voting, 13D/G, 13F): keep
    only the largest row — the others restate the same shares through a different
    lens (Codex #1640 ckpt-2 F3)."""
    if source not in _ADDITIVE_SOURCES:
        rep = max(rows, key=lambda h: h.shares)
        return [rep], rep.shares

    # #3349 — a joint filing's ``indirect`` restatement of this owner's ``direct`` block is
    # provenance only, never counted: not SUMmed (it is the same block), and not MAXed either,
    # because once a later filing moves the ``direct`` balance the restatement is a stale copy
    # of the old one. Kept only when it is the owner's sole row, as before.
    restated = [h for h in rows if h.joint_di_restatement]
    if restated and len(restated) < len(rows):
        keep, total = _source_rows_and_total(source, [h for h in rows if not h.joint_di_restatement])
        primary_idx = max(range(len(keep)), key=lambda i: keep[i].shares)
        keep[primary_idx] = _fold_overlap_into(keep[primary_idx], restated)
        return keep, total

    additive = [h for h in rows if _is_additive_lot(h)]
    overlap = [h for h in rows if not _is_additive_lot(h)]
    additive_sum = sum((h.shares for h in additive), Decimal(0))
    overlap_max = max((h.shares for h in overlap), default=Decimal(0))

    if additive and additive_sum >= overlap_max:
        # Additive lots dominate: keep them, fold the subsumed overlap
        # restatement(s) into the largest additive row's provenance.
        keep = list(additive)
        if overlap:
            primary_idx = max(range(len(keep)), key=lambda i: keep[i].shares)
            keep[primary_idx] = _fold_overlap_into(keep[primary_idx], overlap)
        return keep, additive_sum

    # Overlap exceeds the additive sum (XML under-captured the position) or no
    # additive row exists (dataset-only owner): the beneficial restatement is the
    # better total. Keep its largest row, fold the additive lots as provenance.
    rep = max(overlap, key=lambda h: h.shares)
    if additive:
        rep = _fold_overlap_into(rep, additive)
    return [rep], rep.shares


def _fold_overlap_into(rep: Holder, folded: list[Holder]) -> Holder:
    """Append ``folded`` rows to ``rep``'s ``dropped_sources`` (provenance only),
    de-duped on ``(source, accession, shares)`` against what is already recorded —
    so the subsumed same-source restatement (e.g. the dataset ``:NDT:`` beneficial
    row) stays auditable instead of vanishing. ``shares`` is in the key so two
    distinct lots on ONE accession (a folded ``direct`` + ``indirect`` when the
    overlap row wins) are BOTH preserved, not collapsed to one (Codex ckpt-2)."""
    dropped = list(rep.dropped_sources)
    # ⚠ The identity is part of the key (#3189 finding 15): a FOREIGN entry sharing
    # ``(source, accession, shares)`` — a co-filer on one joint accession is the
    # commonest case — would otherwise suppress this holder's own entry, and the two
    # are different facts.
    seen = {(d.filer_cik, d.filer_name, d.source, d.accession_number, d.shares) for d in dropped}
    for h in folded:
        key = (h.filer_cik, h.filer_name, h.winning_source, h.winning_accession, h.shares)
        if key in seen:
            continue
        seen.add(key)
        dropped.append(
            DroppedSource(
                source=h.winning_source,
                accession_number=h.winning_accession,
                shares=h.shares,
                as_of_date=h.as_of_date,
                edgar_url=h.winning_edgar_url,
                filer_cik=h.filer_cik,
                filer_name=h.filer_name,
            )
        )
    return replace(rep, dropped_sources=tuple(dropped))


def _section16_row_supersedes(new: Holder, cur: Holder) -> bool:
    """True when ``new`` should replace ``cur`` as the latest row for a *repeated*
    Section-16 additive nature: newer ``as_of_date`` wins (NULL last), tie-broken
    to the higher-priority form (Form 4 transaction over Form 3 snapshot). Only
    exercised in a degenerate identity merge — the ``ownership_insiders_current``
    PK ``(instrument, holder, nature)`` gives one form per nature on the real
    population — so this is a defensive dedup, never the common path."""
    new_key = (new.as_of_date or date.min, -_PRIORITY_RANK[new.winning_source])
    cur_key = (cur.as_of_date or date.min, -_PRIORITY_RANK[cur.winning_source])
    return new_key > cur_key


def _merge_section16_forms(by_source: dict[SourceTag, list[Holder]]) -> None:
    """Pool an owner's Form 3 + Form 4 rows into ONE Section-16 additive channel.

    Form 3 (initial-holdings snapshot) and Form 4 (subsequent transactions) carry
    DISTINCT additive natures for one owner — the latest ``direct`` may sit on a
    Form 4 while the latest ``indirect`` sits on a Form 3, because each nature
    keeps its own latest observation in ``ownership_insiders_current`` (PK
    ``(instrument, holder, nature)``, so ``source`` is a per-nature provenance
    stamp). Those are distinct Section-16 holdings that SUM (#905, prevention-log
    "Same owner across reporting channels"), NOT overlapping restatements. The
    prior read path kept form4/form3 as separate ``by_source`` buckets, so
    :func:`_reconcile_owner_once` MAXed the two form subtotals and dropped the
    smaller-form lot (#1941: AAPL / Khan Sabih — ``direct`` 1,073,895 on Form 4 +
    ``indirect`` 31,632 on Form 3, the indirect silently folded to
    ``dropped_sources`` instead of summed).

    Collapse both forms' rows under one representative key (``form4`` if present,
    else ``form3``) so the shared :func:`_source_rows_and_total` additive path SUMs
    them. Keep only the latest row per additive nature across the two forms (Form 4
    supersedes the Form 3 snapshot for a repeated nature — a defensive dedup; the
    real population has exactly one form per nature). Overlap ``beneficial`` rows
    from either form are retained for the within-channel MAX. Rows keep their own
    ``winning_source`` so provenance / EDGAR links stay per-filing accurate; the
    dict key is only a grouping label."""
    forms: list[SourceTag] = [s for s in ("form4", "form3") if s in by_source]
    if len(forms) < 2:
        return
    pooled = [h for s in forms for h in by_source[s]]
    latest_additive: dict[str, Holder] = {}
    overlap: list[Holder] = []
    for h in pooled:
        if not _is_additive_lot(h):
            overlap.append(h)
            continue
        nature = h.ownership_nature or "direct"
        cur = latest_additive.get(nature)
        if cur is None or _section16_row_supersedes(h, cur):
            latest_additive[nature] = h
    rep = forms[0]
    for s in forms:
        del by_source[s]
    by_source[rep] = list(latest_additive.values()) + overlap


def _reconcile_owner_once(holders: list[Holder]) -> dict[SliceCategory, list[Holder]]:
    """Collapse each beneficial owner to a single pie-wedge contribution.

    Input = the combined pie-wedge ``Holder`` set (insiders / institutions /
    etfs survivors + blockholders), already deduped per-(cik, nature) and
    per-source by the upstream passes. Output = per-category holder lists,
    each owner appearing in exactly one category.

    Rule (#1640, SEC proxy "beneficial owners and management" semantics):
    one owner (identity = CIK, name fallback), counted once, at their total
    beneficial ownership, classified by most-specific role. Beneficial-
    restatement sources (Form 4 / 3 / DEF 14A / 13D / 13G) are overlapping
    estimates of one stake → MAX; 13F is managed/economic exposure (often
    clients' assets), a different concept that never inflates an insider's
    figure. The losing sources become one ``dropped_sources`` entry each (at
    that source's owner subtotal) on the owner's largest surviving row.

    Note: a dropped source's own upstream ``dropped_sources`` (superseded
    amendments collapsed by :func:`_dedup_by_priority` /
    :func:`_dedup_within_source`) are not re-surfaced — they were never a
    top-level holder either, and the per-source subtotal is the channel's
    authoritative figure."""
    groups: dict[str, list[Holder]] = {}
    for h in holders:
        groups.setdefault(_identity_key(h.filer_cik, h.filer_name), []).append(h)

    by_category: dict[SliceCategory, list[Holder]] = {
        "insiders": [],
        "blockholders": [],
        "institutions": [],
        "etfs": [],
    }
    for group in groups.values():
        by_source: dict[SourceTag, list[Holder]] = {}
        for h in group:
            by_source.setdefault(h.winning_source, []).append(h)
        # Form 3 + Form 4 are ONE Section-16 additive channel, not two competing
        # restatements — pool them before the per-source subtotal so a ``direct``
        # on Form 4 and an ``indirect`` on Form 3 SUM instead of the smaller form
        # losing the cross-source MAX (#1941).
        _merge_section16_forms(by_source)
        # Per-source display rows + subtotal (additive vs overlapping natures).
        src_rows: dict[SourceTag, list[Holder]] = {}
        src_total: dict[SourceTag, Decimal] = {}
        for s, rows in by_source.items():
            src_rows[s], src_total[s] = _source_rows_and_total(s, rows)

        present = set(by_source)
        bene_sources: list[SourceTag] = [s for s in present if s in _BENEFICIAL_SOURCES]
        bene_max_source = _argmax_source(bene_sources, src_total) if bene_sources else None

        if present & _INSIDER_SOURCES:
            # Section-16 person: total beneficial = MAX of the beneficial
            # restatements. Any 13F for this CIK is managed assets → it stays
            # a dropped_source, never added to the insider's stake.
            category: SliceCategory = "insiders"
            figure_src = bene_max_source
        elif "13f" in present:
            biggest_13f = max(by_source["13f"], key=lambda h: h.shares)
            category = "etfs" if (biggest_13f.filer_type or "").upper() == "ETF" else "institutions"
            # A 13F manager that also filed a passive 13G/D reports the same
            # book through two lenses → count once at the larger.
            if bene_max_source is None or src_total["13f"] >= src_total[bene_max_source]:
                figure_src = "13f"
            else:
                figure_src = bene_max_source
        else:  # only 13d / 13g
            category = "blockholders"
            figure_src = bene_max_source

        if figure_src is None:
            # Unreachable for known sources (every pie-wedge holder is in
            # BENEFICIAL ∪ {13f}). Explicit raise, not assert, so a future
            # SourceTag can't silently None-deref src_rows under ``python -O``
            # (python-hygiene.md: never assert a production invariant).
            raise ValueError(f"no figure source for owner group: sources={present!r}")
        keep = list(src_rows[figure_src])
        losing_sources: list[SourceTag] = [s for s in present if s != figure_src]
        if losing_sources:
            primary_idx = max(range(len(keep)), key=lambda i: keep[i].shares)
            dropped = list(keep[primary_idx].dropped_sources)
            # Identity in the key for the same reason as :func:`_fold_overlap_into`
            # (#3189 finding 15) — every row in this group shares one identity key, but
            # ``dropped`` is seeded from entries an upstream group collapse may have
            # contributed under a DIFFERENT filer.
            seen = {(d.filer_cik, d.filer_name, d.source, d.accession_number) for d in dropped}
            for s in losing_sources:
                rep = max(by_source[s], key=lambda h: h.shares)  # link target for the channel
                # Stamp the dropped entry with the rep row's OWN source, not the
                # bucket key: after ``_merge_section16_forms`` folds Form 3 rows
                # under the ``form4`` key, ``s`` no longer names the rep's filing —
                # using it would emit a form4 label on a form3 accession/URL. For
                # every un-merged bucket ``rep.winning_source == s`` so this is a
                # no-op there.
                rep_source = rep.winning_source
                key = (rep.filer_cik, rep.filer_name, rep_source, rep.winning_accession)
                if key in seen:
                    continue
                seen.add(key)
                dropped.append(
                    DroppedSource(
                        source=rep_source,
                        accession_number=rep.winning_accession,
                        shares=src_total[s],  # the channel's owner subtotal, not one row
                        as_of_date=rep.as_of_date,
                        edgar_url=rep.winning_edgar_url,
                        # The whole group shares one ``_identity_key`` (that is what
                        # ``groups`` is keyed on), so this is the owner's own channel.
                        filer_cik=rep.filer_cik,
                        filer_name=rep.filer_name,
                    )
                )
            keep[primary_idx] = replace(keep[primary_idx], dropped_sources=tuple(dropped))
        by_category[category].extend(keep)

    return by_category


# ---------------------------------------------------------------------------
# Institutional family identity — count each manager family once (#1644 + #1649)
# See docs/specs/etl/2026-06-15-institutional-family-identity.md
# ---------------------------------------------------------------------------

# Channel tie-break when two channels report the same family figure: prefer the
# current 13F-HR, then the 13G/D consolidated, then the proxy (lower = preferred).
_CHANNEL_TIEBREAK: Final[dict[str, int]] = {"13f": 0, "13g": 1, "def14a": 2}


def _value_is_sane(shares: Decimal, outstanding: Decimal) -> bool:
    """A single beneficial owner cannot hold more than 100% of shares
    outstanding. Rejects DEF 14A parser-garbage values (#1644: LAMR's
    48-trillion-share row, GEF director-group rows) before they can win a
    family MAX or inflate the additive proxy wedge and detonate the rollup.

    Denominator-aware: compares against the same ``shares_outstanding`` the rest
    of the rollup trusts (post the ``_denominator_too_stale`` gate). The known
    soft spot is dual-class issuers (a holder's one-class shares can exceed
    another class's count) — precise per-class denominators are #1646's scope;
    the 300,000× garbage here is caught by any sane threshold."""
    return shares <= outstanding


def _reconcile_institutional_families(
    survivors: list[Holder],
    blockholders: list[Holder],
    unmatched_def14a: list[_Candidate],
    outstanding: Decimal,
) -> tuple[
    dict[SliceCategory, list[Holder]],
    list[Holder],
    list[Holder],
    list[_Candidate],
    list[CorrectionApplied],
]:
    """Collapse each curated institutional manager family to ONE holder at
    ``MAX(Σ 13F holdings, max proxy, max 13G/D)``, counted once (#1644 + #1649).

    Runs BEFORE :func:`_reconcile_owner_once` on its raw inputs — the per-(CIK,
    source) 13F survivors, the 13D/G blockholders, and the unmatched DEF 14A proxy
    candidates — because owner-once has already MAX-folded each CIK and buried the
    raw channel figures in ``dropped_sources`` (Codex plan review G1).

    Returns ``(family_by_category, rest_survivors, rest_blockholders,
    rest_unmatched, corrections)``. The ``rest_*`` flow into the normal pipeline
    unchanged (zero regression for non-curated holders); ``family_by_category``
    holders are injected into the corresponding slice category; ``corrections``
    record each cross-channel fold (the #1647 contract)."""
    fams: dict[str, InstitutionalFamily] = {}
    ch_13f: dict[str, list[Holder]] = {}
    ch_13g: dict[str, list[Holder]] = {}
    ch_proxy: dict[str, list[_Candidate]] = {}

    # Partition. Only 13F survivors are family-eligible on the survivor side;
    # Form 4 / Form 3 / matched-DEF14A survivors are persons, never families.
    rest_survivors: list[Holder] = []
    for h in survivors:
        fam = resolve_family(h.filer_cik, h.filer_name) if h.winning_source == "13f" else None
        if fam is None:
            rest_survivors.append(h)
        else:
            fams[fam.family_id] = fam
            ch_13f.setdefault(fam.family_id, []).append(h)

    rest_blockholders: list[Holder] = []
    for h in blockholders:
        fam = resolve_family(h.filer_cik, h.filer_name)
        if fam is None:
            rest_blockholders.append(h)
        else:
            fams[fam.family_id] = fam
            ch_13g.setdefault(fam.family_id, []).append(h)

    rest_unmatched: list[_Candidate] = []
    for c in unmatched_def14a:
        fam = resolve_family(c.filer_cik, c.filer_name)
        if fam is None:
            # Non-family proxy row stays in the additive wedge — but sanity-reject
            # parser garbage first (#1644: LAMR Kevin Reilly 48T, GEF groups).
            if _value_is_sane(c.shares, outstanding):
                rest_unmatched.append(c)
            else:
                logger.warning(
                    "ownership_rollup: rejected garbage proxy value %s for %r (outstanding=%s)",
                    c.shares,
                    c.filer_name,
                    outstanding,
                )
            continue
        fams[fam.family_id] = fam
        ch_proxy.setdefault(fam.family_id, []).append(c)

    family_by_category: dict[SliceCategory, list[Holder]] = {}
    corrections: list[CorrectionApplied] = []

    for fid, fam in fams.items():
        v13f = [h for h in ch_13f.get(fid, []) if _value_is_sane(h.shares, outstanding)]
        v13g = [h for h in ch_13g.get(fid, []) if _value_is_sane(h.shares, outstanding)]
        vproxy = [c for c in ch_proxy.get(fid, []) if _value_is_sane(c.shares, outstanding)]
        n_rejected = (
            len(ch_13f.get(fid, []))
            - len(v13f)
            + len(ch_13g.get(fid, []))
            - len(v13g)
            + len(ch_proxy.get(fid, []))
            - len(vproxy)
        )
        if n_rejected:
            logger.warning("ownership_rollup: family %s dropped %d garbage-value channel row(s)", fid, n_rejected)

        total_rows = len(v13f) + len(v13g) + len(vproxy)
        if total_rows == 0:
            continue
        # Even a single curated-family row is emitted as a family holder so it
        # lands in the family BUCKET (institutions) — NOT left to owner-once,
        # which would classify a lone 13G as blockholders or a lone proxy as the
        # def14a_unmatched wedge, contradicting the registry bucket (Codex ckpt-2
        # P1). A single 13F row collapses to itself (one member), same bucket and
        # shares as before — no math change, just a consistent family label.

        f_13f = sum((h.shares for h in v13f), Decimal(0))
        f_proxy = max((c.shares for c in vproxy), default=Decimal(0))
        f_13g = max((h.shares for h in v13g), default=Decimal(0))

        channel_figs: list[tuple[str, Decimal]] = []
        if v13f:
            channel_figs.append(("13f", f_13f))
        if v13g:
            channel_figs.append(("13g", f_13g))
        if vproxy:
            channel_figs.append(("def14a", f_proxy))
        # MAX figure; deterministic tie-break to the preferred (current) channel.
        winner_key, family_figure = max(channel_figs, key=lambda kv: (kv[1], -_CHANNEL_TIEBREAK[kv[0]]))

        # The family's 13F sub-CIK rows are the display breakdown regardless of
        # which channel wins the figure (review bot: the BlackRock/proxy-wins shape
        # must still surface its sub-books). When 13F wins they sum to the figure;
        # when a consolidated proxy/13G wins, they are the (folded, smaller) 13F
        # detail — non-additive either way.
        members: tuple[FamilyMember, ...] = tuple(
            FamilyMember(
                filer_cik=h.filer_cik,
                filer_name=h.filer_name,
                shares=h.shares,
                source=h.winning_source,
                accession_number=h.winning_accession,
                edgar_url=h.winning_edgar_url,
                as_of_date=h.as_of_date,
            )
            for h in sorted(v13f, key=lambda h: h.shares, reverse=True)
        )

        # Winning representative row → accession / edgar / as-of for the family holder.
        if winner_key == "13f":
            rep = max(v13f, key=lambda h: h.shares)
            win_source: SourceTag = "13f"
            win_acc, win_url, win_cik, filer_type = (
                rep.winning_accession,
                rep.winning_edgar_url,
                rep.filer_cik,
                rep.filer_type,
            )
            # Conservative as-of for an aggregated sum: the OLDEST member quarter
            # (never max — that overstates freshness). Codex plan review Q5.
            member_dates = [h.as_of_date for h in v13f if h.as_of_date is not None]
            as_of = min(member_dates) if member_dates else None
        elif winner_key == "13g":
            rep = max(v13g, key=lambda h: h.shares)
            win_source = rep.winning_source  # "13d" or "13g"
            win_acc, win_url, win_cik, filer_type, as_of = (
                rep.winning_accession,
                rep.winning_edgar_url,
                rep.filer_cik,
                None,
                rep.as_of_date,
            )
        else:  # def14a proxy
            repc = max(vproxy, key=lambda c: c.shares)
            win_source = "def14a"
            win_acc, win_url, win_cik, filer_type, as_of = (
                repc.accession_number,
                edgar_archive_url(repc.accession_number),
                None,
                None,
                repc.as_of_date,
            )

        # Folded (losing) channels → one correction each. The 13F channel's detail
        # lives in ``family_members`` (so a folded 13F is a correction only — no
        # duplicate dropped_source); the single-figure proxy / 13G channels fold to
        # a dropped_source as well.
        dropped: list[DroppedSource] = []
        # (source, figure, accession, edgar_url, as_of, emit_dropped_source)
        losers: list[tuple[SourceTag, Decimal, str, str | None, date | None, bool]] = []
        if winner_key != "13f" and v13f:
            r = max(v13f, key=lambda h: h.shares)
            losers.append(("13f", f_13f, r.winning_accession, r.winning_edgar_url, r.as_of_date, False))
        if winner_key != "13g" and v13g:
            r = max(v13g, key=lambda h: h.shares)
            losers.append((r.winning_source, f_13g, r.winning_accession, r.winning_edgar_url, r.as_of_date, True))
        if winner_key != "def14a" and vproxy:
            rc = max(vproxy, key=lambda c: c.shares)
            losers.append(
                ("def14a", f_proxy, rc.accession_number, edgar_archive_url(rc.accession_number), rc.as_of_date, True)
            )
        for src, fig, acc, url, loser_as_of, emit_dropped in losers:
            if emit_dropped:
                dropped.append(
                    DroppedSource(
                        source=src,
                        accession_number=acc,
                        shares=fig,
                        as_of_date=loser_as_of,
                        edgar_url=url,
                        # ⚠ Precisely: this is the FAMILY HOLDER's own identity pair —
                        # the same ``(win_cik, fam.display_name)`` stamped on
                        # ``family_holder`` below. There is NO separate family CIK;
                        # ``win_cik`` is the WINNING CONSTITUENT's ``filer_cik``, which
                        # this pass already uses as the family's identity because a family
                        # is ONE unit of account (I16). That is deliberate and not what
                        # this entry asserts about authorship: matching the holder is what
                        # keeps the #2215 overlay reading a folded family 13G as that
                        # holder's OWN channel rather than a foreign one. The constituent
                        # whose filing supplied ``acc`` / ``url`` can differ, and ``fig``
                        # is the family channel total rather than that row's ``shares`` —
                        # the granularity seam recorded on :class:`DroppedSource`.
                        filer_cik=win_cik,
                        filer_name=fam.display_name,
                    )
                )
            corrections.append(
                CorrectionApplied(
                    kind=("def14a_restates_institution" if src == "def14a" else "institutional_family_collapse"),
                    filer_name=fam.display_name,
                    shares_removed=fig,
                    filer_cik=win_cik,
                    family_id=fam.family_id,
                    source_channel=src,
                    winning_source=win_source,
                    winning_accession=win_acc,
                    detail=(
                        f"{fam.display_name}: {src} {fig} folded under {win_source} {family_figure}"
                        f" (as_of {loser_as_of} vs {as_of})"
                    ),
                )
            )

        family_holder = Holder(
            filer_cik=win_cik,
            filer_name=fam.display_name,
            shares=family_figure,
            pct_outstanding=Decimal(0),  # filled by _build_slice once denom known
            winning_source=win_source,
            winning_accession=win_acc,
            winning_edgar_url=win_url,
            as_of_date=as_of,
            filer_type=filer_type,
            dropped_sources=tuple(dropped),
            family_members=members,
        )
        family_by_category.setdefault(fam.bucket, []).append(family_holder)

    return family_by_category, rest_survivors, rest_blockholders, rest_unmatched, corrections


# ---------------------------------------------------------------------------
# 13D/G group collapse — count a Rule 13d-5 group once (#1645)
# See docs/specs/etl/2026-06-16-blockholder-13d-group-collapse.md
# ---------------------------------------------------------------------------

# A Rule 13d-5 group's members each report the IDENTICAL aggregate group stake on
# separate accessions/CIKs, so they sum N× in the blockholders wedge. The group is
# inferred from the only signal actually present in modern 13D/G XML: same issuer
# (the rollup scopes to one) + same period_end + a near-equal, non-round aggregate
# across distinct non-null CIKs. (The <memberOfGroup> Item-2 checkbox is empirically
# absent/blank in the source — see spec.) Three guards keep it conservative (it fails
# toward keeping holders separate):
#  - roundness: a round-lot shared figure (multiple of _ROUNDNESS_UNIT) is plausible
#    independent coincidence → never collapses;
#  - member-count tiered tolerance: a 3+-member cluster uses the loose _GROUP_REL_TOL
#    band (a 3-way numeric coincidence is negligible; this catches a control group
#    whose members carry small personal slivers, e.g. TKO 0.064%), but a 2-member
#    cluster — the coincidence-prone case — demands the tight _GROUP_PAIR_REL_TOL
#    (every genuine 2-member group on dev is exact or within ~1 share);
#  - a round seed never anchors a cluster, so it cannot swallow a genuine non-round
#    sub-group and then dissolve it (Codex ckpt-2 HIGH).
_GROUP_REL_TOL: Final[Decimal] = Decimal("0.001")  # 0.1% — cluster band + 3+-member collapse gate
_GROUP_PAIR_REL_TOL: Final[Decimal] = Decimal("0.00001")  # 0.001% — tighter gate for a 2-member cluster
_ROUNDNESS_UNIT: Final[int] = 100_000  # a shared figure that is a whole multiple is round-lot-coincidence-prone


def _is_group_block(shares: Decimal) -> bool:
    """A shared blockholder figure is 'improbably precise' — group evidence, not
    round-lot coincidence — when it is NOT a whole multiple of ``_ROUNDNESS_UNIT``.

    700,000 / 1,000,000 / 100,000 are plausible independent round lots (round → keep
    separate); 7,720,340 / 6,016,847 / 2,724,075 are not (collapse)."""
    return shares % _ROUNDNESS_UNIT != 0


def _is_collapsible_cluster(cluster: list[Holder], seed_shares: Decimal) -> bool:
    """Distinct-CIK, member-count tiered tolerance (Codex ckpt-2). The tier is keyed
    on the count of DISTINCT reporter CIKs (a group inference needs distinct-CIK
    evidence — duplicate-CIK rows are not a Rule 13d-5 group; ``_dedup_within_source``
    already collapses them upstream, this is the standalone guard). A cluster with ≥3
    distinct CIKs collapses on the loose band already applied (a 3-way same-period
    non-round coincidence is negligible; this preserves a control group whose members
    carry small personal slivers, e.g. TKO). Exactly 2 distinct CIKs — the
    coincidence-prone case — collapses only when the smallest member is within the
    tighter ``_GROUP_PAIR_REL_TOL`` of the seed (cluster max); every genuine 2-member
    group on dev is exact or within ~1 share."""
    n_distinct = len({h.filer_cik for h in cluster})
    if n_distinct < 2:
        return False
    if n_distinct >= 3:
        return True
    return min(h.shares for h in cluster) >= seed_shares - _GROUP_PAIR_REL_TOL * seed_shares


def _collapse_blockholder_group(cluster: list[Holder]) -> tuple[Holder, CorrectionApplied]:
    """Collapse a confirmed group ``cluster`` (≥2 members, sorted shares-descending
    by the caller) to ONE holder at the rep's shares (the max-share seed, Rule 13d-3
    total beneficial ownership). Non-rep members are appended to the rep's existing
    ``dropped_sources`` (the amendment-chain provenance is preserved, never replaced)
    and folded into one ``blockholder_group_collapse`` correction."""
    rep = cluster[0]
    losers = cluster[1:]
    dropped = list(rep.dropped_sources)
    for loser in losers:
        dropped.append(
            DroppedSource(
                source=loser.winning_source,
                accession_number=loser.winning_accession,
                shares=loser.shares,
                as_of_date=loser.as_of_date,
                edgar_url=loser.winning_edgar_url,
                # A DIFFERENT identity from ``rep`` — the group members are distinct
                # CIKs deemed to own one block (Rule 13d-5(b)(1) / 16a-1(a)(2)). This
                # is the case #3189 finding 15 was about.
                filer_cik=loser.filer_cik,
                filer_name=loser.filer_name,
            )
        )
    collapsed = replace(rep, dropped_sources=tuple(dropped))
    shares_removed = sum((loser.shares for loser in losers), Decimal(0))
    folded = "; ".join(f"{loser.filer_name} {loser.shares}" for loser in losers)
    correction = CorrectionApplied(
        kind="blockholder_group_collapse",
        filer_name=rep.filer_name,
        shares_removed=shares_removed,
        filer_cik=rep.filer_cik,
        source_channel=rep.winning_source,  # intra-channel collapse: winning == folded channel
        winning_source=rep.winning_source,
        winning_accession=rep.winning_accession,
        detail=(
            f"Rule 13d-5 group: {len(cluster)} members reporting ~{rep.shares} as of "
            f"{rep.as_of_date}; counted once at MAX under {rep.filer_name}. Folded: {folded}"
        ),
    )
    return collapsed, correction


def _reconcile_13d_groups(
    blockholders: list[Holder],
    survivor_keys: frozenset[str],
) -> tuple[list[Holder], list[CorrectionApplied]]:
    """Collapse each inferred Rule 13d-5 blockholder group to ONE holder at MAX,
    counted once (#1645). Pure read-path; scoped to the blockholders pie wedge.

    Predicate (see spec): distinct non-null reporter CIKs; same non-null
    ``period_end``; ``shares > 0``; ``aggregate_amount_owned`` within the
    member-count tiered tolerance of the cluster max (descending-greedy, max-anchored
    — never transitively chained; :func:`_is_collapsible_cluster`); the max non-round
    and never a round seed anchoring the cluster (:func:`_is_group_block`).

    A blockholder whose identity key is in ``survivor_keys`` (a CIK that also files
    Form 4 / Form 3 / 13F / matched DEF 14A — the non-blockholder candidate set
    ``_reconcile_owner_once`` reconciles by CIK) is EXCLUDED from clustering and
    passed through untouched. owner-once already merges that CIK's 13D with its other
    channels; folding it into a different rep would orphan those rows and re-count the
    block (Codex ckpt-1 HIGH-3). The cross-channel control-group case (a sponsor's GP/LP
    chain that Form-4s the same deemed block) is handled UPSTREAM by
    :func:`_reconcile_insider_control_groups` (#1652), which consumes those members'
    13D/G rows before this pass sees them; this pass owns the purely-blockholder
    co-investor group (no Form-4 footprint).

    Returns ``(survivors, corrections)``: the post-collapse blockholder list (each
    group folded to one MAX holder; non-group + excluded rows unchanged) and one
    ``blockholder_group_collapse`` correction per collapsed group."""
    survivors: list[Holder] = []
    by_period: dict[date, list[Holder]] = {}
    for h in blockholders:
        # Exclude null-period, non-positive-share, null/empty-CIK, and survivor-
        # overlapping rows from clustering; they pass through to owner-once exactly as
        # before. A group inference needs distinct CIK evidence — a null-CIK row gives
        # none (and reporter_cik is NOT NULL in _current, so this is defence-in-depth).
        cik = h.filer_cik
        if (
            h.as_of_date is None
            or h.shares <= 0
            or cik is None
            or not cik.strip()
            or _identity_key(cik, h.filer_name) in survivor_keys
        ):
            survivors.append(h)
        else:
            by_period.setdefault(h.as_of_date, []).append(h)

    corrections: list[CorrectionApplied] = []
    for rows in by_period.values():
        if len(rows) < 2:
            survivors.extend(rows)
            continue
        # Descending by shares, deterministic tie-break. Max-anchored greedy: each
        # unused NON-ROUND row (descending) seeds a cluster and pulls every later row
        # within the loose band OF THE SEED (the cluster max). A row below the band
        # seeds its own later cluster — no transitive chaining.
        rows_desc = sorted(
            rows,
            key=lambda h: (h.shares, h.filer_cik or "", h.winning_accession),
            reverse=True,
        )
        used = [False] * len(rows_desc)
        for i, seed in enumerate(rows_desc):
            if used[i]:
                continue
            used[i] = True
            # A round seed never anchors: pass it through as a standalone so it cannot
            # swallow a genuine non-round sub-group and then dissolve it (Codex ckpt-2
            # HIGH). The next unused non-round row seeds the next cluster.
            if not _is_group_block(seed.shares):
                survivors.append(seed)
                continue
            floor = seed.shares - _GROUP_REL_TOL * seed.shares
            cluster = [seed]
            for j in range(i + 1, len(rows_desc)):
                if used[j]:
                    continue
                if rows_desc[j].shares < floor:
                    break  # descending — nothing further is within the seed's band
                # A round member is coincidence-prone too — never group evidence, so it
                # can't inflate the cluster count past the tight 2-member gate (Codex
                # ckpt-2). Leave it unused so it is handled as its own standalone.
                if not _is_group_block(rows_desc[j].shares):
                    continue
                used[j] = True
                cluster.append(rows_desc[j])
            if len(cluster) >= 2 and _is_collapsible_cluster(cluster, seed.shares):
                collapsed, correction = _collapse_blockholder_group(cluster)
                survivors.append(collapsed)
                corrections.append(correction)
            else:
                survivors.extend(cluster)
    return survivors, corrections


# ---------------------------------------------------------------------------
# Insider control-group collapse — count a deemed-ownership block once (#1652)
# See docs/specs/etl/2026-06-16-insider-control-group-collapse.md
# ---------------------------------------------------------------------------
#
# In a sponsor-controlled issuer every entity in a PE fund's GP/LP chain files its
# own Form 4 for the SAME indirect-beneficial block (Rule 13d-3 deemed ownership),
# and the same related CIKs restate it on Schedule 13D/G (a >10% owner is both a
# Section-16 insider AND a 5% blockholder). Per-CIK dedup keeps every CIK, so the
# block sums N× and the insiders wedge explodes past 100% of float (AMTM 423%,
# VSAT 116%, LCID 1719%). Deemed ownership flows the BYTE-IDENTICAL number up the
# chain and across channels, so the signal is exact (not #1645's near-equal band):
# the same exact non-round value across ≥2 distinct CIKs on one instrument, spanning
# Form 4 / Form 3 / 13D / 13G. Validated zero false positives over 1,150 dev buckets
# (every one is a single genuine control group — Berkshire/Buffett, JAB/Reimann,
# KKR, Blackstone, Carlos Slim — even those reporting a static block across years, so
# NO period constraint: a window would wrongly split a long-held block).
_INSIDER_GROUP_SOURCES: Final[frozenset[SourceTag]] = frozenset({"form4", "form3"})
_BLOCK_GROUP_SOURCES: Final[frozenset[SourceTag]] = frozenset({"13d", "13g"})
# Eligibility scope = the CIK-keyed beneficial-restatement channels (precomputed union
# so _is_eligible doesn't rebuild it per holder).
_GROUP_ELIGIBLE_SOURCES: Final[frozenset[SourceTag]] = _INSIDER_GROUP_SOURCES | _BLOCK_GROUP_SOURCES
# Magnitude floor for the deemed-block signal. The non-round guard (_is_group_block,
# divisibility by _ROUNDNESS_UNIT) is magnitude-BLIND — it flags a 19,532-share director
# grant as "precise" exactly as it flags 45,026,743. Below ~1M, an exact non-round match
# across distinct CIKs is dominated by coincidental equal small grants (dev: ~1,800 such
# clusters, e.g. three EVEX directors each at 101,107 — independent, not a deemed block),
# whereas every ≥1M exact-match cluster on dev (1,144 of them) is a genuine control group
# (fund+principal, trust+person, parent/sub). A sub-1M deemed block also cannot
# meaningfully explode a normal float, so the floor sheds the coincidence-prone tail while
# keeping every explosion-causing block; the residual (a rare small real control group)
# stays un-collapsed, the conservative direction (matches the round-lot residual).
_INSIDER_GROUP_MIN_SHARES: Final[Decimal] = Decimal(1_000_000)

# --- Deemed-chain tier (#2230) -------------------------------------------------
# The magnitude floor and the roundness guard above are NOT truths about deemed
# ownership — they are stand-ins for group-membership evidence this pass has to
# INFER. :func:`_reconcile_same_accession_groups` says so explicitly: a shared
# accession "IS the group evidence", so that pass "needs NO magnitude floor or
# roundness proxy". The same logic licenses retiring them wherever equally direct
# evidence exists — and for a cross-accession Section 16 chain it does, in two
# structured Form 3/4 fields we already store:
#
#   * Form 3/4 relationship box, "10% Owner" checkbox (``insider_filers
#     .is_ten_percent_owner``). Rule 13d-5(b)(1) group members are 10% owners by
#     aggregation; a director or officer receiving an equal grant is not. Measured
#     on the full population: dropping this requirement admits 26 further clusters
#     that are overwhelmingly equal DIRECTOR grants (FLG 11,220 across 11 CIKs,
#     BBT 2,595 across 10, NWFL 825 across 8) — the #1659 false-positive class.
#   * Form 4 Table I column 5, "Ownership Form: Direct (D) or Indirect (I)"
#     (``ownership_nature``, counted on ``nature_from_table_i`` rows ONLY — the
#     column has a fourth writer that means something else by it, #2386).
#     A Rule 16a-1(a)(2) control chain has ONE direct
#     holder — the fund that actually holds — and N deemed owners restating the
#     same block INDIRECTLY. The false-positive class inverts that shape: four
#     family trusts each *fbo* a different beneficiary, or four individuals with
#     equal grants, each hold DIRECTLY (GSHD 9,787 × 4 trusts, 3 direct; ASST
#     150,000 × 4, all direct). So "≤1 direct AND ≥2 indirect" is not a threshold
#     picked to fit — it is the shape the rule prescribes.
#
# Cluster size stays gated at ≥3 distinct CIKs, matching the tier #1645/I17 already
# settled for the 13D channel: a 3-way exact coincidence is negligible, while the
# 2-member case is not separable from source data. The all-natural-person pair is
# the unresolvable residue and is deliberately left double-counted — TEAM's two
# co-founders hold near-identical stakes independently and BY DESIGN, and merging
# them would erase half of Atlassian's reported insider ownership, a worse error
# than the double-count this tier exists to remove.
#
# Full-population gain side: 40 clusters, every one inspected — Blackstone, NEA,
# KKR, Benchmark, ARCH, Lubert-Adler, Foresite, SPAC sponsor LLCs, and the
# Ledbetter family trust with its three deemed members. No false positive found.
_DEEMED_CHAIN_MIN_CIKS: Final[int] = 3
_DEEMED_CHAIN_MAX_DIRECT: Final[int] = 1
_DEEMED_CHAIN_MIN_INDIRECT: Final[int] = 2


def _is_deemed_chain(insiders: list[Holder]) -> bool:
    """True when ``insiders`` (the Section 16 members of one exact-value bucket)
    carry the structured Rule 16a-1(a)(2) control-chain signature, and the
    magnitude/roundness proxies can therefore be retired for this bucket (#2230).

    Requires ALL THREE: ≥``_DEEMED_CHAIN_MIN_CIKS`` distinct non-null CIKs; every
    member flagged ``is_ten_percent_owner`` on the Form 3/4 relationship box; and
    the chain's ownership-form shape — at most ``_DEEMED_CHAIN_MAX_DIRECT`` member
    reporting ``direct`` and at least ``_DEEMED_CHAIN_MIN_INDIRECT`` reporting
    ``indirect``. Fail-closed on every axis: an unjoined relationship row carries
    ``is_ten_percent_owner=False``, and a nature outside {direct, indirect}
    (legacy ``beneficial``) counts toward neither side, so it cannot satisfy the
    indirect floor.

    ⚠ The shape test counts only members whose nature is **Table I-attested**
    (``Holder.nature_from_table_i``), because ``ownership_nature`` is an OVERLOADED
    column (#2386). Three writers derive it from Form 4/3
    ``directOrIndirectOwnership`` — the field this gate is about — while
    ``sec_insider_dataset_ingest._map_relationship`` writes the DERA insider
    dataset's RELATIONSHIP flags into the same column (officer/director →
    ``direct``, ten-percent-owner → ``beneficial``) and never reads the D/I field.
    A DERA officer row is not a Rule 16a-1(a)(2) direct holder and must not count
    against ``_DEEMED_CHAIN_MAX_DIRECT``; a role-derived row counts toward neither
    side, the same posture already taken for legacy ``beneficial``. The provenance
    check is what makes the counters mean what the docstring says they mean — it is
    NOT a loosening of the thresholds, which are unchanged."""
    if len({h.filer_cik for h in insiders}) < _DEEMED_CHAIN_MIN_CIKS:
        return False
    if not all(h.is_ten_percent_owner for h in insiders):
        return False
    attested = [h for h in insiders if h.nature_from_table_i]
    n_direct = sum(1 for h in attested if h.ownership_nature == "direct")
    n_indirect = sum(1 for h in attested if h.ownership_nature == "indirect")
    return n_direct <= _DEEMED_CHAIN_MAX_DIRECT and n_indirect >= _DEEMED_CHAIN_MIN_INDIRECT


def _control_group_rep_key(h: Holder) -> tuple[bool, Decimal, str, str]:
    """Sort key selecting a control-group cluster's representative: prefer an insider
    source (so the rep routes to the insiders slice via owner-once), then a deterministic
    ``(shares, filer_cik, winning_accession)`` tie-break, all DESCENDING.

    Shared by :func:`_collapse_insider_control_group`, which performs the fold, and the
    release-hazard preview in :func:`_reconcile_insider_control_groups`, which must
    identify the SAME holder to know whose other-channel rows would be stranded. Kept in
    one place so the two cannot drift (review WARNING on PR #2384).

    ⚠ This is the INCUMBENT key only — every component after the source preference is an
    arbitrary tie-break, so on a real control chain it selects by highest CIK.
    :func:`_select_control_group_rep` is what the two callers actually use; this stays the
    fallback and the deterministic order within each preference tier."""
    return (h.winning_source in _INSIDER_GROUP_SOURCES, h.shares, h.filer_cik or "", h.winning_accession)


def _rows_by_identity(*holder_lists: Iterable[Holder]) -> dict[str, list[Holder]]:
    """Index every row entering a collapse pass by :func:`_identity_key`.

    A collapse pass needs to know, for a holder it is about to DEMOTE, whether that
    identity holds any row outside the cluster — because demotion removes the identity
    from ``survivors`` and releases those rows into their own wedges (see the release
    hazard in :func:`_reconcile_insider_control_groups`). That question is not answerable
    from the cluster, so both passes build this index over their own inputs and pass it
    down. Built per pass, not once at the call site: :func:`_reconcile_same_accession_groups`
    runs first and rewrites both lists, so the second pass must index what it actually
    receives."""
    index: dict[str, list[Holder]] = {}
    for holders in holder_lists:
        for h in holders:
            index.setdefault(_identity_key(h.filer_cik, h.filer_name), []).append(h)
    return index


def _stranded_rows(
    holder: Holder,
    cluster: Sequence[Holder],
    rows_by_identity: Mapping[str, list[Holder]],
) -> list[Holder]:
    """The rows ``holder``'s identity holds OUTSIDE ``cluster`` — what demoting it out of
    the cluster would leave behind.

    Identity, not object: ``rows_by_identity`` is keyed on :func:`_identity_key`, and
    cluster membership is tested by object id, so a row of the same identity that is not
    one of the cluster's own objects counts as stranded."""
    in_cluster = {id(h) for h in cluster}
    key = _identity_key(holder.filer_cik, holder.filer_name)
    return [row for row in rows_by_identity.get(key, ()) if id(row) not in in_cluster]


def _releases_other_rows(
    holder: Holder,
    cluster: Sequence[Holder],
    rows_by_identity: Mapping[str, list[Holder]],
) -> bool:
    """True when demoting ``holder`` out of ``cluster`` would strand rows it holds in
    OTHER channels — its 13F institutional row, most consequentially.

    ⚠ Strictly WIDER than the hazard the deemed-chain FOLD gate names; that gate asks
    :func:`_releases_into_another_wedge` instead (#2230).

    ⚠⚠ **:func:`_select_control_group_rep` clause 4 keeps asking THIS one, and #2785
    measured why** — the narrowing is right for the fold and wrong for a rep swap. Do not
    "finish the job" by pointing clause 4 at the narrow predicate; that was tried,
    A/B'd on the full population, and reverted. See clause 4's own docstring for the
    numbers and the mechanism."""
    return bool(_stranded_rows(holder, cluster, rows_by_identity))


def _releases_into_another_wedge(
    holder: Holder,
    cluster: Sequence[Holder],
    rows_by_identity: Mapping[str, list[Holder]],
) -> bool:
    """True when demoting ``holder`` out of ``cluster`` would move rows it holds in OTHER
    channels into a DIFFERENT pie wedge (#2230 residual).

    **Narrower than :func:`_releases_other_rows`, and the narrowing is the point.** A
    stranded row is only a *release* if it changes what :func:`_reconcile_owner_once`
    decides about the identity. That function branches on ``present & _INSIDER_SOURCES``:
    a Section-16 person is classified ``insiders`` at the MAX of its beneficial
    restatements, and *"any 13F for this CIK is managed assets → it stays a
    dropped_source, never added to the insider's stake"* (#1640). So an identity that
    retains **any** ``_INSIDER_SOURCES`` row outside the cluster is still a Section-16
    person after the fold — same category, 13F still suppressed — and nothing is
    released. Only an identity left with no insider row at all can change wedge.

    That case is also provably non-inflating, which is why it is safe to fold: the fold
    removes the cluster's rows from the identity's ``form4``/``form3`` pool and touches no
    other source, so the per-source MAX can only fall or stay. The category is unchanged
    and the figure cannot rise.

    ⚠ Keyed on ``winning_source``, deliberately — the SAME field
    :func:`_reconcile_owner_once` buckets on, so the two cannot disagree about what the
    identity is. Not on ``ownership_nature``, which has four writers and three meanings
    and would need the ``nature_from_table_i`` provenance gate (#2385/#2386):
    ``RYTM``'s stranded Form 4 for ``BARRIS PETER J`` is stored ``beneficial`` where the
    filing itself says ``I``, and it must still count as insider evidence.

    Measured on the full population by
    ``PYTHONPATH=. uv run python -m scripts.audit_2230_release_hazard`` (sharded 3 ways):
    of the deemed-chain clusters this gate refuses, the great majority are refused on
    stranded ``form4``/``form3``/``def14a`` rows that cannot trigger the mechanism above.
    Re-run the script rather than trusting a remembered figure."""
    stranded = _stranded_rows(holder, cluster, rows_by_identity)
    if not stranded:
        return False
    return not any(row.winning_source in _INSIDER_SOURCES for row in stranded)


def _attested_direct_holders(cluster: Sequence[Holder]) -> list[Holder]:
    """The cluster members that state Rule 16a-1(a)(2) DIRECT ownership on their own
    Form 3/4 Table I column 5.

    Three conditions, each removing a different way the raw ``ownership_nature == "direct"``
    string lies. Section 16 source, because ``nature_from_table_i`` survives the
    cross-source merge and a 13F-winning row must never become the rep. Table I provenance,
    because ``sec_insider_dataset_ingest._map_relationship`` writes DERA RELATIONSHIP flags
    into the same column and maps officer/director → ``direct`` (#2385/#2386). And the
    ``direct`` value itself."""
    return [
        h
        for h in cluster
        if h.winning_source in _INSIDER_GROUP_SOURCES and h.nature_from_table_i and h.ownership_nature == "direct"
    ]


# --- Record-holder evidence for a SAME-accession cluster (#2408) ---------------
# The Table I clause below cannot separate co-filers of ONE accession, because the
# ownership XML does not attribute a Table I line to a reporting owner and the parser
# gives every line to ``filers[0]``. The evidence that DOES name a holder of record on
# a joint filing is the ``natureOfOwnership`` free text on the INDIRECT lines, plus the
# footnotes those lines reference.
#
# ⚠ Two construction decisions, both forced by measurement rather than preference, and
# both stated here because SEC publishes no formulation for reading this field:
#
#   1. **The evidence is per-ROW, not per-accession.** One Form 4 carries a footnote set
#      covering many holdings, each naming a DIFFERENT record holder — a Battery Ventures
#      filing on dev names BV IX, BIP IX, BP IX, The Lee Family Trust and "Roger H. Lee
#      jointly with his spouse" across five footnotes of one accession. Pooling them and
#      asking "which member is named" is a category error. The link that exists is the
#      block VALUE, which is what the fold clusters on, so evidence is keyed
#      ``(accession, shares)`` against the Table I line's own reported amount.
#   2. **Names are matched VERBATIM, never rotated to First-Last.** EDGAR conformed names
#      for natural persons are ``LAST FIRST`` while prose writes ``FIRST LAST``, so adding
#      the rotated form makes individuals matchable — and measured against ground truth it
#      makes the rule WORSE, not better (see :func:`_named_record_holder`). Verbatim
#      matching is therefore not a shortcut; the rotated arm was built, priced and rejected.
_RECORD_HOLDER_NON_ALNUM: Final[re.Pattern[str]] = re.compile(r"[^A-Z0-9]+")
# Explicit empty default, so a caller that has not read the evidence degrades to the
# pre-#2408 behaviour rather than to a silent per-call rebuild of a mutable default.
_NO_RECORD_HOLDER_EVIDENCE: Final[Mapping[tuple[str, Decimal], tuple[str, ...]]] = MappingProxyType({})


def _normalise_holder_text(value: str) -> str:
    """Fold a filer name or a free-text ownership clause onto one comparable alphabet.

    Case, punctuation and ``&`` only. Entity suffixes are deliberately NOT stripped:
    ``ACME LP`` and ``ACME LLC`` stay two names, as ``BIOS FUND III LP`` and
    ``BIOS FUND IV LP`` do. Folding either pair would attribute a block to the wrong
    entity — the failure this pass exists to avoid, arriving from the other direction.
    Frozen as the 13G-covers name rule (docs/specs/ownership/2026-10-22-3227-13f-13g-covers.md)."""
    return _RECORD_HOLDER_NON_ALNUM.sub(" ", value.upper().replace("&", " AND ")).strip()


# The same few thousand filer names recur on every rollup; the 13F fold normalises one per candidate.
_normalised_name: Final = functools.lru_cache(maxsize=1 << 16)(_normalise_holder_text)


def _read_record_holder_evidence(
    conn: psycopg.Connection[Any],
    accessions: Sequence[str],
) -> dict[tuple[str, Decimal], tuple[str, ...]]:
    """``{(accession, shares): (text, …)}`` — every indirect-ownership statement a
    Section 16 Table I line makes about the block it reports, keyed by that line's own
    amount (#2408; see the construction note above :func:`_named_record_holder`).

    Every row table carries ``nature_of_ownership``: a Form 4 lands in
    ``insider_transactions`` and ``insider_form4_holdings`` (its holding lines, #3227) and a
    Form 3 in ``insider_initial_holdings``, so reading one alone silently loses evidence. The
    two Form 4 tables carry ``footnote_refs``; a Form 3's ``See footnote.`` cannot be
    resolved and contributes only the literal field — the honest asymmetry, not a gap to
    paper over.

    Value key: Form 4 reports the post-transaction holding in ``post_transaction_shares``
    (which is what ``ownership_insiders_current.shares`` holds for that source) and Form 3
    reports it in ``shares``. Every accession list passed here comes from holders already
    read for ONE instrument, so every query hits an ``accession_number``-leading
    index.

    ⚠ ``NOT is_derivative`` on both row queries (Codex checkpoint 2). Table II derivative
    rows carry their own ``nature_of_ownership`` and their own post-transaction amount, and
    the key is only ``(accession, shares)`` — so a derivative holding that happens to match
    the equity block's count would name a record holder for a DIFFERENT security. The
    rollup's insider rows are Table I equity, so the evidence must be too. Measured on the
    fold population: 11 of 1,425 evidence keys drew on a derivative row, every one of them
    alongside a non-derivative row at the same amount."""
    if not accessions:
        return {}
    acc = list(dict.fromkeys(accessions))
    texts: dict[tuple[str, Decimal], list[str]] = {}
    refs: dict[tuple[str, Decimal], set[str]] = {}
    footnotes: dict[tuple[str, str], str] = {}
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT accession_number, post_transaction_shares, nature_of_ownership, footnote_refs
              FROM insider_transactions
             WHERE accession_number = ANY(%s) AND direct_indirect = 'I'
               AND NOT is_derivative
               AND post_transaction_shares IS NOT NULL
            """,
            (acc,),
        )
        for accession, shares, nature, footnote_refs in cur.fetchall():
            key = (str(accession), Decimal(shares))
            if nature:
                texts.setdefault(key, []).append(str(nature))
            for ref in footnote_refs or ():
                if isinstance(ref, dict) and ref.get("footnote_id"):
                    refs.setdefault(key, set()).add(str(ref["footnote_id"]))
        cur.execute(
            """
            SELECT accession_number, shares, nature_of_ownership
              FROM insider_initial_holdings
             WHERE accession_number = ANY(%s) AND direct_indirect = 'I'
               AND NOT is_derivative
               AND shares IS NOT NULL AND nature_of_ownership IS NOT NULL
            """,
            (acc,),
        )
        for accession, shares, nature in cur.fetchall():
            texts.setdefault((str(accession), Decimal(shares)), []).append(str(nature))
        # #3227 — a Form 4's holding lines (column 5 alone) make the same statement as its
        # transaction lines, and carry ``footnote_refs`` like them.
        cur.execute(
            """
            SELECT accession_number, shares, nature_of_ownership, footnote_refs
              FROM insider_form4_holdings
             WHERE accession_number = ANY(%s) AND direct_indirect = 'I'
               AND NOT is_derivative
               AND shares IS NOT NULL
            """,
            (acc,),
        )
        for accession, shares, nature, footnote_refs in cur.fetchall():
            key = (str(accession), Decimal(shares))
            if nature:
                texts.setdefault(key, []).append(str(nature))
            for ref in footnote_refs or ():
                if isinstance(ref, dict) and ref.get("footnote_id"):
                    refs.setdefault(key, set()).add(str(ref["footnote_id"]))
        if refs:
            cur.execute(
                """
                SELECT accession_number, footnote_id, footnote_text
                  FROM insider_transaction_footnotes
                 WHERE accession_number = ANY(%s) AND footnote_text IS NOT NULL
                """,
                (sorted({a for a, _ in refs}),),
            )
            for accession, footnote_id, text in cur.fetchall():
                footnotes[(str(accession), str(footnote_id))] = str(text)
    for key, ids in refs.items():
        accession, _shares = key
        texts.setdefault(key, []).extend(
            footnotes[(accession, fid)] for fid in sorted(ids) if (accession, fid) in footnotes
        )
    return {key: tuple(values) for key, values in texts.items()}


def _named_record_holder(
    cluster: Sequence[Holder],
    evidence: Mapping[tuple[str, Decimal], tuple[str, ...]],
) -> Holder | None:
    """The ONE cluster member the filing's own indirect-ownership text names, or ``None``.

    **Source rule.** Form 3/4 Table I column 5 carries ``natureOfOwnership`` on every
    ``I`` line (Rule 16a-1(a)(2) deemed ownership), and the SEC's own instruction is that
    an indirect holder describe the nature of the indirect ownership — which in practice
    names the record holder ("Securities are held by BV IX", "Berto Acquisition Sponsor,
    LLC ... is the record holder of the securities reported herein"). No SEC rule
    prescribes a GRAMMAR for that sentence, so the reading rule below is fixed **by
    construction** and validated against ground truth rather than cited.

    **Validation — a labelled set from an independent channel.** Ground truth is not
    available for same-accession clusters by construction (that is the whole ticket), but
    it IS available for CROSS-accession ones: there each member files separately, so the
    Table I ``D`` line is attributed correctly and identifies the record holder per
    :func:`_select_control_group_rep`'s clause 1. Scoring this rule on the 408 such
    clusters on dev (``scripts/audit_2408_nature_record_holder.py --validate``):

    ==========================================  =====
    highest-CIK incumbent already correct         220  (53.9% — an arbitrary tie-break)
    rule fires (names exactly one member)         125
    ... agrees with the incumbent                  74
    ... SWAPS                                      51
    ......... swap moves to the TRUE holder        47
    ......... swap is wrong                         4  (3 of them break a correct incumbent)
    ==========================================  =====

    So the rule fires on 30.6% of clusters and its swaps are 92.2% correct against a 53.9%
    baseline — net **+44** correct representatives on the labelled set. ⚠ The measurement
    is on cross-accession clusters and the rule is APPLIED to same-accession ones; the
    evidence channel and the failure mode (a parent named where a subsidiary holds —
    ``Transocean Ltd.`` for ``TRANSOCEAN INTERNATIONAL Ltd``) are not accession-dependent,
    but this is an extrapolation and is recorded as one.

    **Fails closed on 0 or ≥2 named members.** A control-chain footnote routinely names
    every tier ("GEI Capital VI, LLC is the general partner of GEI VI"), and the
    uniqueness requirement is what keeps a manager from being read as the holder."""
    insiders = [h for h in cluster if h.winning_source in _INSIDER_GROUP_SOURCES]
    if not insiders:
        return None
    texts: list[str] = []
    for key in {(h.winning_accession, h.shares) for h in insiders}:
        texts.extend(evidence.get(key, ()))
    if not texts:
        return None
    # ⚠ Containment is RAW, not anchored on token boundaries, and that is a MEASURED
    # decision rather than an oversight — word-boundary anchoring was implemented, priced
    # and reverted. Both rules have a failure case in this corpus and they fail in
    # opposite directions:
    #
    #   * unanchored OVER-matches a sibling — ``LEGION PARTNERS L P I`` is a prefix of
    #     ``LEGION PARTNERS L P II``, so a footnote naming fund II also "names" fund I.
    #     6 folds of 1,434 carry a member pair with that shape. Such a cluster then fails
    #     the uniqueness guard and keeps its incumbent: a LOST promotion, never a wrong one.
    #   * anchored UNDER-matches an abbreviated conformed name — EDGAR carries
    #     ``Ayar Third Investment Co`` while that filer's own footnote says "By Ayar Third
    #     Investment Company", so the subsidiary that actually holds becomes unmatchable
    #     and its parent ``PUBLIC INVESTMENT FUND`` is left as the only named member. On
    #     ``LCID`` that promoted the parent over the record holder and moved the pie by
    #     280,992,324 shares — a WRONG answer, and the largest single mover in the A/B.
    #
    # Fail-closed is this pass's posture (#2230), so the over-matching rule wins.
    # ⚠ Nothing cheap separated these: both spellings scored an IDENTICAL 47 correct / 4
    # wrong on the 408 labelled clusters, and every unit test passed under both. Only the
    # paired full-population A/B distinguished them.
    blobs = [_normalise_holder_text(t) for t in texts]
    named = [h for h in insiders if (n := _normalise_holder_text(h.filer_name)) and any(n in b for b in blobs)]
    if len(named) != 1:
        return None
    return named[0]


def _select_control_group_rep(
    cluster: Sequence[Holder],
    rows_by_identity: Mapping[str, list[Holder]],
    record_holder_evidence: Mapping[tuple[str, Decimal], tuple[str, ...]] = _NO_RECORD_HOLDER_EVIDENCE,
) -> Holder:
    """Choose the holder a control-group fold keeps (#2385, #2408).

    ⚠ Every figure quoted below is reproduced by
    ``PYTHONPATH=. uv run python -m scripts.audit_2385_control_group_rep --out /tmp/a.jsonl``
    (full population, ~4 min sharded 3 ways), which computes one arm per clause so each is
    priced separately rather than reported as a total. Re-run it rather than trusting these
    numbers if the corpus has moved.

    **Source rule.** Form 4/3 Table I column 5 ``directOrIndirectOwnership`` — ``D`` =
    Direct, ``I`` = Indirect (sec-edgar skill §2.3). In a Rule 16a-1(a)(2) control chain
    exactly one member holds the block DIRECTLY — the fund or trust that actually holds
    it — and the deemed owners restate the same block INDIRECTLY, naming the direct holder
    in ``natureOfOwnership``. So the block's holder of record is the member reporting
    ``D``, and that is the identity the fold should keep. :func:`_control_group_rep_key`
    has no such component: past the insider-source preference every term is an arbitrary
    tie-break, so it labels the block with the highest-CIK member.

    Four clauses, each refusing a way the raw ``direct`` string misleads. Evidence for
    every one is in ``docs/review-prevention-log.md`` (2026-08-08 #2385 entry) and on the
    PR; the audit script above reprices them on demand.

    1. **Provenance** — ``ownership_nature`` has four writers and three meanings;
       ``sec_insider_dataset_ingest._map_relationship`` maps DERA officer/director →
       ``direct`` without reading Table I. See :func:`_attested_direct_holders`, which
       also restricts to insider sources: ``nature_from_table_i`` survives the cross-source
       merge, so a 13F-winning holder can carry it and would not route to the insiders
       slice.

    2. ⚠⚠ **A DIFFERENT accession from the incumbent**, and this is the load-bearing one.
       The ownership XML has no per-owner Table I attribution — ``<nonDerivativeHolding>``
       is a SIBLING of ``<reportingOwner>`` — so a joint filing does not say which
       co-filer holds the ``D`` line, and ``insider_transactions._extract_holdings``
       assigns every row to ``filers[0]`` (``app/services/insider_transactions.py:449``).
       **Within one accession "Table I-attested" means "listed first in the XML".** 6 of
       931 same-accession folds carry ≥2 attested members, against 378 of 503
       cross-accession. Such a cluster falls through to the ``natureOfOwnership``
       record-holder evidence (#2408, :func:`_named_record_holder`) and keeps its
       incumbent when that names nothing or names more than one member.

    3. **EXACTLY ONE attested direct holder.** Rule 16a-1(a)(2)'s chain has one holder of
       record, the shape ``_DEEMED_CHAIN_MAX_DIRECT`` already encodes. Two members each
       attesting ``D`` on their own filings is the #1659 equal-value coincidence class,
       where the choice falls through to arbitrary CIK order. ⚠ Blocks 0 further swaps
       today — all 33 such folds have the incumbent among the directs, and since
       ``attested_direct ⊆ cluster`` the incumbent is then maximal by the key, so the
       identity check already refuses. It states the rule; it is not load-bearing today.

    4. **Decline on release exposure.** The rep is not a label — it is the identity that
       survives into :func:`_reconcile_owner_once`, so demoting a member RELEASES its
       other-channel rows into their own wedges. The swap is therefore arithmetic: the
       promoted member's rows stop being released, the demoted one's would start.

       ⚠⚠ **Asks the WIDE :func:`_releases_other_rows`, deliberately — #2230's narrowing
       does NOT transfer here, and #2785 measured that rather than assuming it.** The
       obvious-looking follow-through (point clause 4 at :func:`_releases_into_another_wedge`,
       since an identity keeping any ``_INSIDER_SOURCES`` row stays Section-16 and changes
       no wedge) was implemented and A/B'd on the full population. It was **reverted**.

       Census — ``scripts.audit_2785_rep_swap_gate``, 3,108 instruments, 0 harness errors:
       5,283 clusters reach this selector, 203 reach clause 4, **81 declines**, of which
       **72 would flip** under the narrow predicate. The 9 that stay refused strand only
       ``13d``/``13g``/``13f`` and would genuinely change wedge.

       Paired A/B over those 72 (control = a worktree at ``origin/main`` ``8fc1b4ad``,
       treatment = that SHA plus this one predicate): 3,108 instruments per arm, 0 harness
       errors, net −385,131,434 shares — and the net hides the finding. **17 instruments
       GROW, by +82,886,088 in total**, against 26 shrinking and 3,065 unchanged.

       Mechanism, stated at the width it was measured: a swap's hazard is MAGNITUDE, not
       category. While the incumbent is rep, its stranded rows share an identity key with
       the block row, so :func:`_reconcile_owner_once` groups them — additively for pooled
       Section-16 forms (#1941), by MAX across competing beneficial restatements. Demoting
       the incumbent breaks that grouping, and which way the pie then moves depends on
       which interaction was in play. Two worked cases, offered as illustrations of the
       two ends and NOT as a population taxonomy: ``WBD`` is exactly pie-neutral
       (``Newhouse Steven O`` 184,070,739 becomes the partnership's 184,023,290 + his own
       47,449 — same total, block finally on the entity that holds it), and ``AIRS`` grows
       by 14,038,819, exactly the block value.

       ⚠ **No discriminator separates the grow side, and three were tried and killed on
       the full population** — that is the reason this stays wide rather than becoming a
       targeted fence. ``max(stranded) >= block`` fires on 11 of 17 growers and 14 of 55
       non-growers. "The instrument carries more than one collapse" (the ``AIRS`` shape)
       fires 14/17 GROW, 25/29 SHRINK, 13/26 NEUTRAL. "The incumbent is the kept rep of a
       collapse" is a tautology — it is true by construction in the control arm (17/17,
       29/29, 25/26). ``TTRX`` grows by 15,416,260 on an instrument carrying exactly ONE
       collapse, which is what refutes the ``AIRS`` story as the general explanation.
       Per the repo rule, repeated failed keys is the signal to question the MODEL rather
       than guess another: the criterion "neutral-or-better" is a statement about the
       owner-once GROUPING, and no predicate over one member's stranded rows can decide
       it.

       Flip outcomes by CALLING PASS — :func:`_reconcile_insider_control_groups` 20
       neutral / 16 shrink / 7 grow, :func:`_reconcile_same_accession_groups` 6 / 13 / 10.
       Both grow, so this is not fixable by scoping the narrowing to one of them.
       (Cluster-level attribution of an instrument-level delta, so an instrument carrying
       two flipped clusters is counted twice. ⚠ The first label is the caller, NOT the
       admission route: the #1652 value-proxy route and the #2230 deemed-chain tier share
       that function and only the latter has a fold-release gate.)

       This clause is therefore an ARITHMETIC fence, not a source rule, and its criterion
       is its own: neutral-or-better. It deliberately does NOT reverse #1652's
       exact-value-only consumption rule, which claiming the demoted member's rows would
       require. Re-measure rather than quoting these counts:
       ``PYTHONPATH=. uv run python -m scripts.audit_2785_rep_swap_gate --out /tmp/a.jsonl``,
       and inspect any mover with ``scripts.probe_2785_wedge_detail``.

    5. **The record-holder text, only where clause 2 refused** (#2408). Clauses 1-3 are
       tried first and unchanged: where the Table I attestation is admissible it IS the
       source rule, and the free text must not override it. The text tier runs only when
       they yield no candidate — which is exactly the same-accession case clause 2 exists
       to refuse. Clause 4 then gates whichever candidate survives, so the arithmetic
       posture is identical for both routes."""
    incumbent = max(cluster, key=_control_group_rep_key)
    attested_direct = _attested_direct_holders(cluster)
    candidate: Holder | None = None
    if len(attested_direct) == 1 and attested_direct[0].winning_accession != incumbent.winning_accession:
        candidate = attested_direct[0]
    if candidate is None:
        candidate = _named_record_holder(cluster, record_holder_evidence)
    if candidate is None:
        return incumbent
    if _identity_key(candidate.filer_cik, candidate.filer_name) == _identity_key(
        incumbent.filer_cik, incumbent.filer_name
    ):
        return incumbent
    if _releases_other_rows(incumbent, cluster, rows_by_identity):
        return incumbent
    return candidate


def _collapse_insider_control_group(
    cluster: list[Holder],
    rows_by_identity: Mapping[str, list[Holder]],
    record_holder_evidence: Mapping[tuple[str, Decimal], tuple[str, ...]] = _NO_RECORD_HOLDER_EVIDENCE,
) -> tuple[Holder, CorrectionApplied]:
    """Collapse a confirmed control-group ``cluster`` (≥2 distinct CIKs, ≥1 insider
    member, all at the same exact non-round block value) to ONE holder at that value
    (Rule 13d-3 total beneficial ownership, counted once).

    Representative = :func:`_select_control_group_rep` — the Rule 16a-1(a)(2) Table I
    ``direct`` holder where the cluster names one and the swap is release-safe, otherwise
    the insider-source-preferring ``(shares, filer_cik, winning_accession)`` tie-break.
    ``rows_by_identity`` is the pass's index of every row it received, which is what makes
    the release-safety half answerable (see :func:`_rows_by_identity`). Non-rep members
    (from BOTH channels) are appended to the rep's existing ``dropped_sources`` (amendment
    provenance preserved) and folded into one ``insider_control_group_collapse`` correction
    whose ``detail`` carries each folded member's CIK + name + shares (``DroppedSource`` has
    no CIK/name field — same limitation as #1645)."""
    rep = _select_control_group_rep(cluster, rows_by_identity, record_holder_evidence)
    losers = [h for h in cluster if h is not rep]
    dropped = list(rep.dropped_sources)
    for loser in losers:
        dropped.append(
            DroppedSource(
                source=loser.winning_source,
                accession_number=loser.winning_accession,
                shares=loser.shares,
                as_of_date=loser.as_of_date,
                edgar_url=loser.winning_edgar_url,
                # A DIFFERENT identity from ``rep`` — the group members are distinct
                # CIKs deemed to own one block (Rule 13d-5(b)(1) / 16a-1(a)(2)). This
                # is the case #3189 finding 15 was about.
                filer_cik=loser.filer_cik,
                filer_name=loser.filer_name,
            )
        )
    collapsed = replace(rep, dropped_sources=tuple(dropped))
    shares_removed = sum((loser.shares for loser in losers), Decimal(0))
    folded = "; ".join(f"{loser.filer_name} ({loser.filer_cik}) {loser.shares}" for loser in losers)
    correction = CorrectionApplied(
        kind="insider_control_group_collapse",
        filer_name=rep.filer_name,
        shares_removed=shares_removed,
        filer_cik=rep.filer_cik,
        source_channel=rep.winning_source,  # intra-insider-channel rep (cross-channel fold in detail)
        winning_source=rep.winning_source,
        winning_accession=rep.winning_accession,
        detail=(
            f"Control group: {len(cluster)} related CIKs reporting {rep.shares} (deemed "
            f"ownership) counted once under {rep.filer_name}. Folded: {folded}"
        ),
    )
    return collapsed, correction


def _collapse_same_accession_channel(
    holders: list[Holder],
    *,
    eligible: Callable[[Holder], bool],
    collapse: Callable[[list[Holder]], tuple[Holder, CorrectionApplied]],
    corrections: list[CorrectionApplied],
    sort_cluster_shares_desc: bool = False,
) -> list[Holder]:
    """Collapse same-(``winning_accession``, ``shares``) groups within one channel.

    Eligible holders are bucketed by ``(winning_accession, shares)``; a bucket with **≥2
    distinct** :func:`_identity_key` collapses via ``collapse`` (one rep + the folded
    members in ``dropped_sources`` + one ``corrections`` entry). Single-member buckets and
    ineligible holders pass through unchanged. ``sort_cluster_shares_desc`` pre-sorts the
    cluster shares-descending (with a deterministic ``(shares, filer_cik, accession)``
    tie-break) for collapsers that take the rep as ``cluster[0]``
    (:func:`_collapse_blockholder_group`); the insider collapser sorts internally."""
    groups: dict[tuple[str, Decimal], list[Holder]] = {}
    out: list[Holder] = []
    for h in holders:
        if eligible(h):
            groups.setdefault((h.winning_accession, h.shares), []).append(h)
        else:
            out.append(h)
    for cluster in groups.values():
        if len({_identity_key(h.filer_cik, h.filer_name) for h in cluster}) >= 2:
            if sort_cluster_shares_desc:
                cluster = sorted(
                    cluster,
                    key=lambda h: (h.shares, h.filer_cik or "", h.winning_accession),
                    reverse=True,
                )
            rep, correction = collapse(cluster)
            out.append(rep)
            corrections.append(correction)
        else:
            out.extend(cluster)
    return out


def _reconcile_same_accession_groups(
    survivors: list[Holder],
    blockholders: list[Holder],
    record_holder_evidence: Mapping[tuple[str, Decimal], tuple[str, ...]] = _NO_RECORD_HOLDER_EVIDENCE,
) -> tuple[list[Holder], list[Holder], list[CorrectionApplied]]:
    """Collapse a same-accession control-chain duplicate to ONE holder, counted once (#1764).

    A joint Form 4/3 (or 13D/G) accession reports the SAME deemed block under ≥2 distinct
    reporting owners (the controlling person + the controlled entity, or a fund GP/LP chain)
    — Rule 16a-1(a)(2) / Rule 13d-3 deemed beneficial ownership. Per-CIK dedup keeps all N
    rows and a ``SUM`` counts the one block N× (data-engineer I14: MAX overlapping, SUM
    additive). This is the PRECISE same-accession variant of the fuzzy cross-accession #1652
    pass: the accession itself is direct group-membership evidence (parties co-file ONE
    accession only when they ARE a group under Rule 16a-3(j) / Rule 13d-1(k)), so unlike
    #1652/#1645 it needs **NO magnitude floor or roundness proxy** — those guards exist only
    to substitute for the membership evidence that a shared accession already provides.

    Restricted to insider sources ``{form4, form3}`` (in ``survivors``) and the blockholder
    channel ``{13d, 13g}`` (in ``blockholders``) ONLY. DEF 14A is deliberately excluded: all
    proxy holders share ONE accession, so same-accession does NOT separate independent
    equal-grant executives there (the #1659 false-positive class) — and a def14a-source
    holder CAN reach ``survivors`` (matched proxy rows). 13F is excluded too (one filer per
    accession → no same-accession multi-holder dup by construction).

    Group key = ``(winning_accession, shares)`` with a NON-EMPTY accession (a NULL/'' accession
    coerces to '' and would wrongly bucket unrelated equal-share holders — Codex ckpt-2 #1),
    ``shares > 0``, and ≥2 distinct :func:`_identity_key`. Distinctness is keyed on holder
    identity, NOT rows, so a single person's direct+indirect on one accession (distinct count
    = 1) is untouched and flows to :func:`_reconcile_owner_once`'s additive SUM.

    **Cross-channel consume (Codex ckpt-2 #2, like #1652).** A folded insider member often ALSO
    restates the SAME deemed block on a 13D/G (226 such pairs on dev). If only the insider rows
    collapsed, the loser's matching blockholder row would orphan — it is no longer a survivor so
    ``survivor_keys`` cannot exclude it and owner-once would re-count it (relocating, not removing,
    the double-count). So each insider group ALSO pulls in every blockholder row whose
    ``(_identity_key, shares)`` matches a group member; those fold into the insider rep's
    ``dropped_sources`` and are removed from ``blockholders``. The blockholder-only same-accession
    pass then runs over the remainder (a purely-13D/G co-investor group with no insider member).

    Pure read-path; runs BEFORE the #1652 and #1645 fuzzy passes (so they see the single
    representative, never the N dups). The rep keeps its original ``_identity_key`` so the
    downstream survivor-key exclusion + owner-once see it correctly."""
    corrections: list[CorrectionApplied] = []
    # Every row this pass received, so the rep choice can tell whether demoting a member
    # would strand its other-channel rows (#2385). Built from the INPUTS, before the pass
    # rewrites either list.
    #
    # ⚠ The Table I clause cannot fire on THIS pass, by construction rather than by
    # accident: the bucket key is ``(winning_accession, shares)``, so every insider member
    # shares one accession, and :func:`_select_control_group_rep` refuses a candidate on
    # the incumbent's accession (the ownership XML does not attribute a Table I row to a
    # co-filer). The cross-channel members pulled in below are 13D/G-sourced and can never
    # be candidates either. What DOES fire here is #2408's ``natureOfOwnership`` tier,
    # which reads the record holder off the filing's own indirect-ownership text — the
    # same-accession discriminant this comment was written waiting for.
    rows_by_identity = _rows_by_identity(survivors, blockholders)

    # --- Insider side: bucket form4/form3 survivors by (accession, shares), pull matching
    #     cross-channel 13D/G restatements into the cluster so they fold into the rep. ---
    eligible_insider: dict[tuple[str, Decimal], list[Holder]] = {}
    survivors_out: list[Holder] = []
    for h in survivors:
        if h.winning_source in _INSIDER_GROUP_SOURCES and h.shares > 0 and h.winning_accession.strip():
            eligible_insider.setdefault((h.winning_accession, h.shares), []).append(h)
        else:
            survivors_out.append(h)

    blockholders_by_key: dict[tuple[str, Decimal], list[Holder]] = {}
    for b in blockholders:
        blockholders_by_key.setdefault((_identity_key(b.filer_cik, b.filer_name), b.shares), []).append(b)
    consumed_blockholders: set[int] = set()

    for (_acc, shares), cluster in eligible_insider.items():
        if len({_identity_key(h.filer_cik, h.filer_name) for h in cluster}) < 2:
            survivors_out.extend(cluster)
            continue
        cross_channel: list[Holder] = []
        for member in cluster:
            for b in blockholders_by_key.get((_identity_key(member.filer_cik, member.filer_name), shares), []):
                if id(b) not in consumed_blockholders:
                    cross_channel.append(b)
                    consumed_blockholders.add(id(b))
        rep, correction = _collapse_insider_control_group(
            cluster + cross_channel, rows_by_identity, record_holder_evidence
        )
        survivors_out.append(rep)
        corrections.append(correction)

    blockholders_remaining = [b for b in blockholders if id(b) not in consumed_blockholders]

    # --- Blockholder-only side: a purely-13D/G joint accession (Rule 13d-5 group, each member
    #     deemed to own the whole stake → identical aggregate) with no insider footprint. ---
    blockholders_out = _collapse_same_accession_channel(
        blockholders_remaining,
        eligible=lambda h: (
            h.winning_source in _BLOCK_GROUP_SOURCES and h.shares > 0 and bool(h.winning_accession.strip())
        ),
        collapse=_collapse_blockholder_group,
        corrections=corrections,
        sort_cluster_shares_desc=True,
    )
    return survivors_out, blockholders_out, corrections


def _reconcile_insider_control_groups(
    survivors: list[Holder],
    blockholders: list[Holder],
    record_holder_evidence: Mapping[tuple[str, Decimal], tuple[str, ...]] = _NO_RECORD_HOLDER_EVIDENCE,
) -> tuple[list[Holder], list[Holder], list[CorrectionApplied]]:
    """Collapse each inferred cross-channel control group to ONE insiders holder at the
    block value, counted once (#1652). Pure read-path.

    Operates on the union of insider survivors (``form4``/``form3``) and blockholders
    (``13d``/``13g``), bucketed by EXACT ``shares`` value. A purely-13D/G bucket (a
    co-investor group with no insider) is left untouched for
    :func:`_reconcile_13d_groups` (#1645); the two passes partition the work.

    A bucket with **≥1 insider-source member** collapses via EITHER route:

    * **Value proxies (#1652, original).** ≥2 distinct non-null CIKs at an exact
      **non-round** (:func:`_is_group_block`) value ≥ ``_INSIDER_GROUP_MIN_SHARES``.
      Membership is INFERRED from the improbable precision of the shared figure.
    * **Deemed chain (#2230).** The insider members carry the structured Rule
      16a-1(a)(2) signature — see :func:`_is_deemed_chain`. Membership is READ from
      the Form 3/4 relationship box and Table I column 5 rather than inferred, so the
      magnitude floor and roundness guard do not apply; they exist only to substitute
      for the evidence this route supplies directly (the same argument
      :func:`_reconcile_same_accession_groups` makes for a shared accession).

    Bucketing admission (:func:`_is_eligible`) is only positivity + non-null CIK +
    eligible source, so a bucket failing the value proxies can still be tested against
    the deemed-chain tier. A bucket satisfying neither is re-emitted to its origin
    channel unchanged.

    Consumption is **exact-value only**: a consumed CIK's 13D/G row at a *different* value
    (usually the larger full group block) stays in ``blockholders`` for #1645/owner-once —
    folding a member's entire 13D footprint would delete the genuine larger block (see
    spec, Codex ckpt-1 MED).

    Returns ``(survivors, blockholders, corrections)``: the bucket members removed from
    BOTH lists (nothing orphaned — the 13D rows of a collapsed group are consumed here, so
    neither #1645 nor owner-once can re-count the block) and the rep added back to
    ``survivors``; one ``insider_control_group_collapse`` correction per collapsed group."""
    survivors_out: list[Holder] = []
    blockholders_out: list[Holder] = []
    eligible_by_value: dict[Decimal, list[tuple[str, Holder]]] = {}

    def _is_eligible(h: Holder) -> bool:
        """Bucketing admission. Deliberately WIDER than the collapse gate: the
        magnitude floor and roundness guard moved down to :func:`_passes_value_proxies`
        so a bucket that fails them can still be re-examined under the deemed-chain
        tier (#2230). A bucket that satisfies neither tier is re-emitted to its origin
        list unchanged, so widening here is behaviour-preserving."""
        cik = h.filer_cik
        return h.shares > 0 and cik is not None and bool(cik.strip()) and h.winning_source in _GROUP_ELIGIBLE_SOURCES

    def _passes_value_proxies(shares: Decimal) -> bool:
        """The original #1652 inference gate: an exact non-round block at a magnitude
        that can actually explode a float."""
        return shares >= _INSIDER_GROUP_MIN_SHARES and _is_group_block(shares)

    # Every row this pass received, indexed by holder identity, so both the release hazard
    # below and the rep choice (#2385) can see a member's rows in OTHER channels.
    rows_by_identity = _rows_by_identity(survivors, blockholders)
    for origin, source_list, out_list in (
        ("s", survivors, survivors_out),
        ("b", blockholders, blockholders_out),
    ):
        for h in source_list:
            if _is_eligible(h):
                eligible_by_value.setdefault(h.shares, []).append((origin, h))
            else:
                out_list.append(h)

    corrections: list[CorrectionApplied] = []
    for shares, members in eligible_by_value.items():
        holders = [h for _, h in members]
        distinct_ciks = {h.filer_cik for h in holders}
        insiders = [h for h in holders if h.winning_source in _INSIDER_GROUP_SOURCES]
        has_insider = bool(insiders)
        # Two independent routes to the same collapse. The value proxies infer
        # membership from an improbably precise shared figure; the deemed-chain tier
        # reads it off the Form 3/4 relationship box and ownership-form column
        # instead, and so does not need them (#2230). Nature/10%-owner flags are
        # meaningful only on Section 16 rows, so the tier is evaluated over the
        # insider members; any 13D/G row in the same value bucket still folds into
        # the rep exactly as before.
        collapsible = len(distinct_ciks) >= 2 and has_insider and _passes_value_proxies(shares)
        if not collapsible and has_insider:
            collapsible = _is_deemed_chain(insiders)
        # --- Release hazard (#2230) ------------------------------------------------
        # Folding a member removes its identity from ``survivors`` and therefore from
        # the owner-once identity grouping downstream. Any OTHER row that identity holds
        # — most consequentially its 13F institutional row — is then no longer grouped
        # with an insider row, so :func:`_reconcile_owner_once` stops classifying it as
        # that insider and RELEASES it into the institutions wedge as a standalone
        # owner. The pass then removes a small block and adds a large position: measured
        # on CQP, folding Blackstone Group L.P. (CIK 0001393818) out of a 462,922 deemed
        # block released its 13F row and the PIE GREW by 101,420,487 shares — the exact
        # opposite of what this pass exists to do.
        #
        # Claiming the folded identity's other rows would fix it and is NOT available:
        # #1652 settled consumption as exact-value-only precisely so that a member's
        # larger genuine 13D block is not deleted (spec, Codex ckpt-1 MED; guarded by
        # ``test_non_exact_13d_residual_stays_for_1645`` and
        # ``test_rep_residual_split_documented``). Reversing that is a bigger decision
        # than this ticket.
        #
        # So the NEW tier fails closed instead: leave the whole cluster alone rather than
        # risk the release. The residual double-count is the conservative direction and
        # matches the posture the rest of this pass takes. The original value-proxy route
        # is deliberately NOT gated on this — its behaviour is unchanged from #1652.
        #
        # ⚠ The gate asks :func:`_releases_into_another_wedge`, NOT "are any rows
        # stranded". Those are different propositions, and the wider one refused most of
        # this tier for a hazard that cannot occur: a member whose stranded rows are
        # themselves ``_INSIDER_SOURCES`` rows keeps its Section-16 classification in
        # :func:`_reconcile_owner_once`, so its 13F stays a ``dropped_source`` and nothing
        # changes wedge. Reversing #1652's consumption rule was never needed for those —
        # the release the comment above describes requires the identity to be left with no
        # insider row at all. Full-population census:
        # ``PYTHONPATH=. uv run python -m scripts.audit_2230_release_hazard``.
        if collapsible and not (len(distinct_ciks) >= 2 and has_insider and _passes_value_proxies(shares)):
            # Same selector, same inputs, same winner as the fold itself — see
            # :func:`_select_control_group_rep`. Asking the selector rather than
            # re-spelling its key is what keeps the gate and the fold from drifting
            # (review WARNING on PR #2384); the rep is the one member EXEMPT from this
            # check, so a preview that disagreed with the fold would exempt the wrong one.
            rep_preview = _select_control_group_rep(holders, rows_by_identity, record_holder_evidence)
            rep_identity = _identity_key(rep_preview.filer_cik, rep_preview.filer_name)
            for member in holders:
                if _identity_key(member.filer_cik, member.filer_name) == rep_identity:
                    continue
                if _releases_into_another_wedge(member, holders, rows_by_identity):
                    collapsible = False
                    break
        if collapsible:
            collapsed, correction = _collapse_insider_control_group(holders, rows_by_identity, record_holder_evidence)
            # The rep is always an insider-source row (≥1 insider member + rep preference),
            # so it routes to the insiders slice via owner-once → goes to survivors.
            survivors_out.append(collapsed)
            corrections.append(correction)
        else:
            for origin, h in members:
                (survivors_out if origin == "s" else blockholders_out).append(h)
    return survivors_out, blockholders_out, corrections


def _reconcile_insider_line_components(
    survivors: list[Holder],
    blockholders: list[Holder],
    record_holder_evidence: Mapping[tuple[str, Decimal], tuple[str, ...]] = _NO_RECORD_HOLDER_EVIDENCE,
) -> tuple[list[Holder], list[Holder], list[CorrectionApplied]]:
    """#1652's exact-value collapse at Table I line grain (#3886). Pure read-path; runs on
    :func:`_reconcile_insider_control_groups`' output.

    Spec: ``docs/specs/ownership/2026-10-18-3886-control-group-line-components.md``. A #3227
    summed observation (``Holder.line_components``) hides the one line that equals another
    holder's block, so the exact-``shares`` bucketing above no longer sees it: SMMT's
    Zanganeh ``indirect`` (her "By Spouse" 573,883,879 plus two trusts and a family line)
    stopped matching Duggan's ``direct`` 573,883,879, and the block rendered twice.

    Each component value ``V`` that passes #1652's value proxies (≥ ``_INSIDER_GROUP_MIN_SHARES``,
    :func:`_is_group_block`) is a bucket, largest first. Its members are every eligible holder
    still standing whose remaining components include ``V`` (a *line* member) or whose
    unmodified ``shares`` equal ``V`` (a *whole* member, as above). A bucket with a line member
    and ≥2 distinct CIKs collapses — the same predicate as #1652's value-proxy route; the
    deemed-chain tier (#2230) is not extended to lines. The keeper is
    :func:`_select_control_group_rep` over the members, each line member seen at ``V``. Every
    other whole member is consumed, as in #1652, unless removing one would release its identity's
    other-channel rows (:func:`_releases_into_another_wedge`), which leaves the bucket alone; every
    other line member KEEPS its row with ``V`` subtracted, so its other lines still count and its
    identity stays in the owner-once grouping. A row may reach zero. One
    ``insider_control_group_collapse`` correction per bucket.
    """
    pool: list[tuple[str, Holder]] = [("s", h) for h in survivors] + [("b", h) for h in blockholders]
    state = [h for _, h in pool]
    alive = [True] * len(pool)
    modified = [False] * len(pool)
    remaining = [list(h.line_components) for h in state]

    def _eligible(h: Holder) -> bool:
        cik = h.filer_cik
        return h.shares > 0 and cik is not None and bool(cik.strip()) and h.winning_source in _GROUP_ELIGIBLE_SOURCES

    values = sorted(
        {v for comps in remaining for v in comps if v >= _INSIDER_GROUP_MIN_SHARES and _is_group_block(v)},
        reverse=True,
    )
    corrections: list[CorrectionApplied] = []
    for value in values:
        line_members = [i for i in range(len(pool)) if alive[i] and _eligible(state[i]) and value in remaining[i]]
        if not line_members:
            continue
        whole_members = [
            i
            for i in range(len(pool))
            if alive[i] and not modified[i] and _eligible(state[i]) and state[i].shares == value
        ]
        members = whole_members + line_members
        if len({state[i].filer_cik for i in members}) < 2:
            continue
        views = {i: (replace(state[i], shares=value) if i in line_members else state[i]) for i in members}
        view_index = {id(v): i for i, v in views.items()}
        others = [state[i] for i in range(len(pool)) if alive[i] and i not in views]
        # The selector's release check (clause 4) asks what demoting the incumbent strands. A
        # demoted line member keeps its row, so its own other Section 16 lots stay summed with it
        # in owner-once (#1941) and strand nothing; hide those. Its rows in any other channel stay
        # visible: a 13D/G restatement competes with the lot by MAX in owner-once, so demoting it
        # can be undone downstream, and the selector must keep it as #2785 measured.
        line_identities = {_identity_key(state[i].filer_cik, state[i].filer_name) for i in line_members}
        rows_by_identity = _rows_by_identity(
            views.values(),
            [
                h
                for h in others
                if not (
                    _identity_key(h.filer_cik, h.filer_name) in line_identities
                    and h.winning_source in _INSIDER_GROUP_SOURCES
                )
            ],
        )
        rep_view = _select_control_group_rep(list(views.values()), rows_by_identity, record_holder_evidence)
        rep = view_index[id(rep_view)]
        # A whole member is removed, as in #1652, which can RELEASE its identity's other-channel
        # rows (#2230's hazard). This pass is new, so it fails closed on that as #2230 does.
        full_index = _rows_by_identity(views.values(), others)
        cluster = list(views.values())
        if any(
            i != rep and i not in line_members and _releases_into_another_wedge(views[i], cluster, full_index)
            for i in members
        ):
            continue
        dropped = list(state[rep].dropped_sources)
        folded: list[str] = []
        removed = Decimal(0)
        for i in members:
            if i == rep:
                continue
            h = state[i]
            dropped.append(
                DroppedSource(
                    source=h.winning_source,
                    accession_number=h.winning_accession,
                    shares=value,
                    as_of_date=h.as_of_date,
                    edgar_url=h.winning_edgar_url,
                    filer_cik=h.filer_cik,
                    filer_name=h.filer_name,
                )
            )
            if i in line_members:
                state[i] = replace(h, shares=h.shares - value)
                remaining[i].remove(value)
                modified[i] = True
                folded.append(f"{h.filer_name} ({h.filer_cik}) line {value} of {h.shares}")
            else:
                alive[i] = False
                # Its own folded provenance (an earlier pass's losers) moves with it to the keeper.
                dropped.extend(h.dropped_sources)
                folded.append(f"{h.filer_name} ({h.filer_cik}) {h.shares}")
            removed += value
        state[rep] = replace(state[rep], dropped_sources=tuple(dropped))
        corrections.append(
            CorrectionApplied(
                kind="insider_control_group_collapse",
                filer_name=state[rep].filer_name,
                shares_removed=removed,
                filer_cik=state[rep].filer_cik,
                source_channel=state[rep].winning_source,
                winning_source=state[rep].winning_source,
                winning_accession=state[rep].winning_accession,
                detail=(
                    f"Control group at Table I line grain: {len(members)} rows of related CIKs report "
                    f"{value} (deemed ownership), counted once under {state[rep].filer_name}. Folded: "
                    + "; ".join(folded)
                ),
            )
        )
    # A subtracted line is no longer a component of its row; the rest still sum to its shares. A
    # keeper's components are unchanged, as its shares are.
    for i in range(len(pool)):
        if tuple(remaining[i]) != state[i].line_components:
            state[i] = replace(state[i], line_components=tuple(remaining[i]))
    survivors_out = [state[i] for i, (origin, _) in enumerate(pool) if alive[i] and origin == "s"]
    blockholders_out = [state[i] for i, (origin, _) in enumerate(pool) if alive[i] and origin == "b"]
    return survivors_out, blockholders_out, corrections


# ---------------------------------------------------------------------------
# Co-filer groups — a joint filing's reporting owners counted once (#3227)
# See docs/specs/ownership/2026-10-19-3227-cofiler-group-identity.md (#3895) and
# docs/specs/ownership/2026-10-19-3227-cofiler-links-widened.md (this revision)
# ---------------------------------------------------------------------------

# The categories whose identities can join a co-filer group, and whose winning accessions the
# caller reads co-filers for. An ``institutions`` identity joins only when none of its kept rows is
# a 13F figure (``_COFILER_EXCLUDED_SOURCES``): a 13F row is investment discretion (Rule 13f-1), not
# beneficial ownership, so it is not comparable with a co-filer's figure. A 13F identity is never a
# node; :func:`_fold_13f_duplicates` folds the one case the 13F position-scope spec defines before
# the graph is built. ``etfs`` hold curated family figures and never join.
_COFILER_CATEGORIES: Final[tuple[SliceCategory, ...]] = ("insiders", "blockholders", "institutions")
# #3895's categories: the guard rebuilds #3895's graph on them (``_cofiler_graph``).
_COFILER_BASE_CATEGORIES: Final[tuple[SliceCategory, ...]] = ("insiders", "blockholders")
# An identity with a kept row from one of these sources is never a node: a matched proxy figure can
# include holdings outside the group and its accession is not a co-filing (#3894); a 13F figure is a
# discretion count (spec, proposition 3; :func:`_fold_13f_duplicates` is the one 13F fold).
_COFILER_EXCLUDED_SOURCES: Final[frozenset[str]] = frozenset({"def14a", "13f"})

# accession → the canonical CIKs of its reporting owners, for accessions naming ≥2. Indexed on
# ``accession_number`` in both tables; the caller strips the accessions it passes.
_COFILERS_SQL: Final = """
    SELECT accession, array_agg(DISTINCT cik) AS ciks
      FROM (
        SELECT accession_number AS accession, nullif(ltrim(btrim(filer_cik), '0'), '') AS cik
          FROM insider_filers WHERE accession_number = ANY(%(accs)s::text[])
        UNION ALL
        SELECT accession_number, nullif(ltrim(btrim(reporter_cik), '0'), '')
          FROM blockholder_filings WHERE accession_number = ANY(%(accs)s::text[])
      ) x
     WHERE cik IS NOT NULL
     GROUP BY accession
    HAVING count(DISTINCT cik) >= 2
"""


def _canonical_cik(cik: str | None) -> str | None:
    """A CIK as the co-filer lookup compares it: whitespace and leading zeros stripped, or
    ``None`` for a blank or all-zero value."""
    stripped = (cik or "").strip().lstrip("0")
    return stripped or None


def _read_cofilers(conn: psycopg.Connection[Any], accessions: Iterable[str]) -> dict[str, frozenset[str]]:
    """The reporting owners of each joint accession among ``accessions`` (``insider_filers``
    plus ``blockholder_filings`` reporter CIKs), keyed by accession; single-owner accessions
    are absent. An empty input queries nothing."""
    accs = sorted({a.strip() for a in accessions if a and a.strip()})
    if not accs:
        return {}
    with conn.cursor() as cur:
        cur.execute(_COFILERS_SQL, {"accs": accs})
        return {acc: frozenset(ciks) for acc, ciks in cur.fetchall()}


@dataclass(frozen=True)
class _CofilerGraph:
    """The co-filer graph over owner-once's output (:func:`_cofiler_graph`). ``cliques`` are the
    collapses the pass makes, member identity keys keeper-first; ``chains`` are the widened
    components that got no collapse of their own (#3895 cliques inside them are in ``cliques``)."""

    rows_by_identity: dict[str, list[Holder]]
    category_of: dict[str, SliceCategory]
    totals: dict[str, Decimal]
    edges: dict[frozenset[str], set[str]]
    cliques: list[list[str]]
    chains: list[list[str]]


def _cofiler_components(nodes: Sequence[str], edges: Mapping[frozenset[str], set[str]]) -> list[list[str]]:
    """Connected components of ``nodes`` under ``edges``, each in ``nodes`` order."""
    parent = {k: k for k in nodes}

    def _find(k: str) -> str:
        while parent[k] != k:
            parent[k] = parent[parent[k]]
            k = parent[k]
        return k

    for pair in edges:
        a, b = sorted(pair)
        parent[_find(b)] = _find(a)
    components: dict[str, list[str]] = {}
    for k in nodes:
        components.setdefault(_find(k), []).append(k)
    return [m for m in components.values() if len(m) >= 2]


def _is_clique(members: Sequence[str], edges: Mapping[frozenset[str], set[str]]) -> bool:
    return all(frozenset((a, b)) in edges for i, a in enumerate(members) for b in members[i + 1 :])


def _cofiler_identities(
    by_category: Mapping[SliceCategory, Sequence[Holder]],
) -> tuple[dict[str, list[Holder]], dict[str, SliceCategory]]:
    """Owner-once's output by identity key: the rows of each ``_COFILER_CATEGORIES`` identity
    (input order), and every identity's category. Shared by :func:`_cofiler_graph` and
    :func:`_fold_13f_duplicates`, so the category check runs on the original input before the
    fold removes anything."""
    rows_by_identity: dict[str, list[Holder]] = {}
    category_of: dict[str, SliceCategory] = {}
    for category, holders in by_category.items():
        for h in holders:
            key = _identity_key(h.filer_cik, h.filer_name)
            # Unreachable by construction: ``_reconcile_owner_once`` groups by this same key
            # (``groups.setdefault(_identity_key(...))``) and, per group, extends exactly one
            # category (``by_category[category].extend(keep)``), and nothing between it and this pass
            # adds a row.
            # A breach is a programming error. It raises, as owner-once's own invariant does,
            # rather than serving a pie the grouping cannot vouch for (#3895 review).
            if category_of.setdefault(key, category) != category:
                raise ValueError(f"owner-once placed {key!r} in two categories: {category_of[key]!r}, {category!r}")
            if category in _COFILER_CATEGORIES:
                rows_by_identity.setdefault(key, []).append(h)
    return rows_by_identity, category_of


def _identity_canon(key: str) -> str | None:
    # From the identity key itself (``CIK:<stripped filer_cik>``, else ``NAME:``), so every row of
    # one identity shares it by construction.
    return _canonical_cik(key[4:]) if key.startswith("CIK:") else None


def _is_cofiler_node(rows: Sequence[Holder], total: Decimal, canon: str | None, excluded: frozenset[str]) -> bool:
    return total > 0 and canon is not None and not any(h.winning_source in excluded for h in rows)


def _cofiler_graph(
    by_category: Mapping[SliceCategory, Sequence[Holder]],
    cofilers: Mapping[str, frozenset[str]],
) -> _CofilerGraph:
    """Nodes, edges and the collapse list for :func:`_reconcile_cofiler_groups` (its docstring
    states the rules). Separate so the full-population A/B measures the pass's own cliques."""
    rows_by_identity, category_of = _cofiler_identities(by_category)
    totals = {k: sum((h.shares for h in rows), Decimal(0)) for k, rows in rows_by_identity.items()}
    canon = {k: _identity_canon(k) for k in rows_by_identity}

    def _is_node(k: str, excluded: frozenset[str]) -> bool:
        return _is_cofiler_node(rows_by_identity[k], totals[k], canon[k], excluded)

    # #3895's graph: its categories, its exclusion (``def14a``), and an edge only between the owner
    # of a row on the accession and another owner it names.
    base_nodes = sorted(
        k for k in rows_by_identity if category_of[k] in _COFILER_BASE_CATEGORIES and _is_node(k, frozenset({"def14a"}))
    )
    nodes = sorted(k for k in rows_by_identity if _is_node(k, _COFILER_EXCLUDED_SOURCES))
    # One canonical-CIK index per node set: #3895's edges must resolve against #3895's own nodes, or a
    # breach of the guard's invariant (below) would drop a #3895 link and the fallback would not be #3895.
    by_canon: dict[str, list[str]] = {}
    for k in nodes:
        by_canon.setdefault(canon[k] or "", []).append(k)
    base_by_canon: dict[str, list[str]] = {}
    for k in base_nodes:
        base_by_canon.setdefault(canon[k] or "", []).append(k)

    edges: dict[frozenset[str], set[str]] = {}
    base_edges: dict[frozenset[str], set[str]] = {}
    for k in base_nodes:
        for h in rows_by_identity[k]:
            accession = h.winning_accession.strip()
            ciks = cofilers.get(accession) if h.shares > 0 and accession else None
            if not ciks or canon[k] not in ciks:
                continue
            for cik in ciks:
                for other in base_by_canon.get(cik, ()):
                    if other != k:
                        base_edges.setdefault(frozenset((k, other)), set()).add(accession)
    # Widened: a node's own row on a joint accession links every pair of nodes the accession names.
    for k in nodes:
        for h in rows_by_identity[k]:
            accession = h.winning_accession.strip()
            ciks = cofilers.get(accession) if h.shares > 0 and accession else None
            if not ciks or canon[k] not in ciks:
                continue
            named = sorted({other for cik in ciks for other in by_canon.get(cik, ())})
            for i, a in enumerate(named):
                for b in named[i + 1 :]:
                    edges.setdefault(frozenset((a, b)), set()).add(accession)

    def _keeper_first(members: list[str]) -> list[str]:
        # Canonical CIKs are digit strings without leading zeros: compare them as numbers ("2" < "10").
        return sorted(members, key=lambda k: (-totals[k], category_of[k] != "insiders", int(canon[k] or 0), k))

    base_cliques = [m for m in _cofiler_components(base_nodes, base_edges) if _is_clique(m, base_edges)]
    # The guard needs every #3895 node to be a node here. It is, unless a #3895 node carries a 13F row,
    # which no rollup input has (spec, input invariants: 0 over the full population). Nothing upstream
    # makes that unreachable, so a breach falls back to #3895's result rather than raising.
    if not frozenset(base_nodes) <= frozenset(nodes):
        logger.warning(
            "ownership_rollup: co-filer guard invariant broken (a #3895 node carries a 13F row); "
            "using #3895's co-filer cliques for this rollup"
        )
        components = _cofiler_components(base_nodes, base_edges)
        return _CofilerGraph(
            rows_by_identity,
            category_of,
            totals,
            base_edges,
            [_keeper_first(m) for m in base_cliques],
            [m for m in components if not _is_clique(m, base_edges)],
        )

    cliques: list[list[str]] = []
    chains: list[list[str]] = []
    for members in _cofiler_components(nodes, edges):
        if _is_clique(members, edges):
            cliques.append(_keeper_first(members))
            continue
        # Guard (spec, Change 3): a widened non-clique component gets no collapse of its own, and
        # #3895's cliques inside it collapse as they do today, so the pie is never above #3895's.
        chains.append(members)
        inside = frozenset(members)
        # A #3895 clique is connected under #3895's edges, which are a subset of these, so it lies in one
        # widened component; testing every member states that rather than relying on it.
        cliques.extend(_keeper_first(m) for m in base_cliques if inside.issuperset(m))
    return _CofilerGraph(rows_by_identity, category_of, totals, edges, cliques, chains)


def _reconcile_cofiler_groups(
    by_category: dict[SliceCategory, list[Holder]],
    cofilers: Mapping[str, frozenset[str]],
) -> tuple[dict[SliceCategory, list[Holder]], list[CorrectionApplied]]:
    """Count each clique of co-filers once, at its largest member (#3227). Pure; runs on
    :func:`_reconcile_owner_once`'s output.

    Owners named on one joint filing (Form 4 Gen. Instr. 4(b)(v), Rule 13d-1(k)(1)) reported the
    same securities together, but carry different CIKs, so owner-once keeps each one, and wherever
    their figures overlap the shared shares are added once per member (TMUS: Deutsche Telekom
    Holding's Form 4 and Deutsche Telekom AG's 13D, 109% of the shares outstanding together).
    Nothing we extract says how their figures overlap, so this is a declared policy: MAX, which
    never adds one member's reported figure on top of another's. The specs record why it is chosen
    over today's SUM, and the accepted undercount when members hold apart.

    * Nodes: identities in ``_COFILER_CATEGORIES`` with a CIK and an owner total (the sum of their
      kept rows, what the pie adds) > 0, none of whose rows is a matched DEF 14A or a 13F figure. A
      13F identity is never a node; :func:`_fold_13f_duplicates` runs first and folds the one 13F
      case the 13F position-scope spec defines, which leaves this pass's nodes and edges unchanged.
    * Edges: when a node's row with ``shares > 0`` sits on an accession whose co-filers include
      that node's canonical CIK, every pair of nodes the accession names links. A NAME-keyed
      identity never links.
    * Only a clique collapses: every pair must share an edge, so a member that co-filed with two
      others who never co-filed does not join them. Guard: a component that is not a clique gets
      no collapse of its own, and #3895's cliques inside it collapse as before, so the pie is never
      above #3895's.
    * The keeper is the largest owner total (ties: an ``insiders`` member, then the lowest
      canonical CIK). Its rows and category are unchanged; no role moves between identities.
      Every other member's rows leave the pie and become ``DroppedSource`` entries on the
      keeper's largest row, one per row, followed by their own dropped entries.

    Returns the new per-category lists (input order kept) and one ``cofiler_group_collapse``
    correction per clique."""
    graph = _cofiler_graph(by_category, cofilers)
    rows_by_identity, totals, edges = graph.rows_by_identity, graph.totals, graph.edges
    removed: set[str] = set()
    replacements: dict[int, Holder] = {}
    corrections: list[CorrectionApplied] = []
    for members in graph.cliques:
        keeper, losers = members[0], members[1:]
        keeper_rows = rows_by_identity[keeper]
        primary = max(keeper_rows, key=lambda h: h.shares)
        folded: list[str] = []
        for k in losers:
            folded.append(f"{rows_by_identity[k][0].filer_name} ({rows_by_identity[k][0].filer_cik}) {totals[k]}")
            removed.add(k)
        replacements[id(primary)] = _fold_rows_into(primary, [h for k in losers for h in rows_by_identity[k]])
        group_sum = sum((totals[k] for k in members), Decimal(0))
        links = "; ".join(
            f"{rows_by_identity[a][0].filer_name} ↔ {rows_by_identity[b][0].filer_name} via {', '.join(sorted(accs))}"
            for pair, accs in sorted(edges.items(), key=lambda e: sorted(e[0]))
            if pair <= set(members)
            for a, b in [sorted(pair)]
        )
        largest_loser = max((h for k in losers for h in rows_by_identity[k]), key=lambda h: h.shares)
        corrections.append(
            CorrectionApplied(
                kind="cofiler_group_collapse",
                filer_name=primary.filer_name,
                shares_removed=group_sum - totals[keeper],
                filer_cik=primary.filer_cik,
                source_channel=largest_loser.winning_source,
                winning_source=primary.winning_source,
                winning_accession=primary.winning_accession,
                detail=(
                    f"Co-filers counted once at the largest member, {primary.filer_name} {totals[keeper]} "
                    f"(#3227 co-filer groups). The members' reported figures sum to {group_sum}; MAX treatment "
                    f"selected. Overlap, dates and class scope unverified. "
                    f"Links: {links}. Folded: {'; '.join(folded)}"
                ),
            )
        )

    if not removed:
        return by_category, corrections
    out: dict[SliceCategory, list[Holder]] = {}
    for category, holders in by_category.items():
        out[category] = [
            replacements.get(id(h), h)
            for h in holders
            if category not in _COFILER_CATEGORIES or _identity_key(h.filer_cik, h.filer_name) not in removed
        ]
    return out, corrections


def _fold_rows_into(primary: Holder, rows: Iterable[Holder]) -> Holder:
    """``primary`` with each of ``rows`` appended to its dropped sources, followed by that row's own
    dropped entries, de-duplicated on ``(filer_cik, filer_name, source, accession_number, shares)``
    with order kept."""
    dropped = list(primary.dropped_sources)
    seen = {(d.filer_cik, d.filer_name, d.source, d.accession_number, d.shares) for d in dropped}
    for h in rows:
        own = DroppedSource(
            source=h.winning_source,
            accession_number=h.winning_accession,
            shares=h.shares,
            as_of_date=h.as_of_date,
            edgar_url=h.winning_edgar_url,
            filer_cik=h.filer_cik,
            filer_name=h.filer_name,
        )
        for d in (own, *h.dropped_sources):
            key = (d.filer_cik, d.filer_name, d.source, d.accession_number, d.shares)
            if key not in seen:
                seen.add(key)
                dropped.append(d)
    return replace(primary, dropped_sources=tuple(dropped))


# ---------------------------------------------------------------------------
# 13F duplicates — a manager's 13F figure counted once when its own joint 13D/G
# reports the same block for a co-filer (#3227)
# See docs/specs/ownership/2026-10-21-3227-13f-position-scope.md (the 13D arm),
# docs/specs/ownership/2026-10-22-3227-13f-13g-covers.md (the 13G extension, tier (U)) and
# docs/specs/ownership/2026-10-22-3227-13f-13g-observation-block.md (tier (O)); every tier selects M's
# statement by its date of event (docs/specs/ownership/2026-10-22-3227-13f-statement-as-of.md)
# ---------------------------------------------------------------------------

# This instrument's Schedule 13D/G cover rows whose statement date (:attr:`_CoverRow.statement_date`) is at
# most a period end. ``LEAST`` is the fallback: a date of event after the filing date gives way to the
# filing date. ``LEAST`` ignores a NULL operand, so a row with no ``filed_at`` (the schema allows it; 0 of
# 122,225 rows on dev, 2026-10-22) is excluded explicitly, as the built filing-date bound excluded it. No
# filing-date bound, since a quarter-end 13G is filed after the date it reports
# (statement-as-of spec § Source rule), so only the instrument prefix of
# ``idx_blockholder_filings_instrument_filed_at`` serves it; ``filing_id`` makes the row order total. One
# read serves both arms: the 13D arm keys on ``reporter_cik``, the 13G extension on ``submission_type``
# and ``reporter_name`` (13G rows carry a NULL ``reporter_cik``; 13G-covers spec, Source rule).
_COVERS_13F_SQL: Final = """
    SELECT reporter_cik, accession_number, filed_at,
           sole_dispositive_power, shared_dispositive_power, aggregate_amount_owned,
           reporter_name, submission_type, date_of_event
      FROM blockholder_filings
     WHERE instrument_id = %(iid)s AND filed_at IS NOT NULL
       AND LEAST(COALESCE(date_of_event, (filed_at AT TIME ZONE 'UTC')::date),
                 (filed_at AT TIME ZONE 'UTC')::date) <= %(period)s
     ORDER BY filed_at, accession_number, filing_id
"""

_13G_SUBMISSION_TYPES: Final[frozenset[str]] = frozenset({"SCHEDULE 13G", "SCHEDULE 13G/A"})

# One current 13G observation as :func:`_read_13g_filers` returns it:
# ``(reporter_cik, reporter_name, aggregate_amount_owned)``.
_Observed13G = tuple[str | None, str | None, Decimal | None]

# The current 13G observations of the given accessions: ``reporter_cik`` is the filer of record when
# the accession's blocks carry no CIK (``resolve_blockholder_reporter_identity``, #1638), and
# ``reporter_name`` / ``aggregate_amount_owned`` are copied from the block the resolver chose, which
# tier (O) locates (observation-block spec, Source rule). Closed rows
# are excluded, as they can carry a pre-#1638 issuer CIK. The table is range-partitioned on
# ``period_end``, which both 13D/G observation writers set to ``filed_at.date()`` (``blockholders.py``,
# ``ownership_observations_sync.py``; 0 of 38,608 13G observations differ from the UTC filed date on dev,
# 2026-10-22), so the window over the accessions' filed dates (±1 day for the session time zone) prunes
# partitions and drops no row. Served by ``idx_block_obs_instrument_period``.
_FILERS_13G_SQL: Final = """
    SELECT source_accession, reporter_cik, reporter_name, aggregate_amount_owned
      FROM ownership_blockholders_observations
     WHERE instrument_id = %(iid)s AND period_end BETWEEN %(lo)s AND %(hi)s
       AND source_accession = ANY(%(accs)s::text[])
       AND source = '13g' AND known_to IS NULL
"""


@dataclass(frozen=True)
class _CoverRow:
    """One reporting person's block on a Schedule 13D/G cover (``blockholder_filings``), as
    :func:`_fold_13f_duplicates` reads it. ``reporter_cik`` is as stored; the fold canonicalises it."""

    reporter_cik: str | None
    accession_number: str
    filed_at: datetime
    sole_dispositive: Decimal | None
    shared_dispositive: Decimal | None
    aggregate: Decimal | None
    reporter_name: str | None = None
    submission_type: str | None = None
    date_of_event: date | None = None

    @property
    def statement_date(self) -> date:
        """The date the statement is selected by (statement-as-of spec § Rule): ``date_of_event`` when
        stored and not after the filing date (``filed_at`` as a UTC date), else the filing date. The
        fallback keeps the row's filing-date eligibility; it is not a repair. :data:`_COVERS_13F_SQL`'s
        bound computes the same date."""
        # ``filed_at`` is a non-optional ``datetime``; :data:`_COVERS_13F_SQL` excludes rows without one.
        filed = self.filed_at.astimezone(UTC).date()
        return filed if self.date_of_event is None else min(self.date_of_event, filed)

    def reports(self, t: Decimal) -> bool:
        """Both dispositive fields present, sole + shared = ``t``, and aggregate = ``t``."""
        return (
            self.sole_dispositive is not None
            and self.shared_dispositive is not None
            and self.sole_dispositive + self.shared_dispositive == t
            and self.aggregate == t
        )


def _digit_cik(cik: str | None) -> str | None:
    """:func:`_canonical_cik`, or ``None`` unless the result is all ASCII digits."""
    canon = _canonical_cik(cik)
    return canon if canon is not None and canon.isascii() and canon.isdigit() else None


def _13f_candidates(
    rows_by_identity: Mapping[str, Sequence[Holder]], category_of: Mapping[str, SliceCategory]
) -> dict[str, date]:
    """Candidate M (spec § Rule): an ``institutions`` identity with an all-digit canonical CIK,
    total > 0, every kept row a 13F row, and one non-NULL period end P across them. Identity key →
    P, input order."""
    out: dict[str, date] = {}
    for key, rows in rows_by_identity.items():
        if category_of[key] != "institutions" or _digit_cik(_identity_canon(key)) is None:
            continue
        if sum((h.shares for h in rows), Decimal(0)) <= 0 or any(h.winning_source != "13f" for h in rows):
            continue
        periods = {h.as_of_date for h in rows}
        period = next(iter(periods))
        if len(periods) == 1 and period is not None:
            out[key] = period
    return out


def _read_13f_covers(
    conn: psycopg.Connection[Any], instrument_id: int, by_category: Mapping[SliceCategory, Sequence[Holder]]
) -> list[_CoverRow]:
    """The cover rows :func:`_fold_13f_duplicates` needs: this instrument's ``blockholder_filings``
    rows whose statement date is at most the latest candidate's P. No candidate, no query."""
    periods = _13f_candidates(*_cofiler_identities(by_category)).values()
    if not periods:
        return []
    with conn.cursor(row_factory=psycopg.rows.tuple_row) as cur:
        cur.execute(_COVERS_13F_SQL, {"iid": instrument_id, "period": max(periods)})
        return [_CoverRow(*row) for row in cur.fetchall()]


def _read_13g_filers(
    conn: psycopg.Connection[Any], instrument_id: int, covers: Sequence[_CoverRow]
) -> dict[str, tuple[_Observed13G, ...]]:
    """Accession → each current 13G observation on it as ``(reporter_cik, reporter_name,
    aggregate_amount_owned)``, for the 13G accessions in ``covers``. :func:`_fold_13f_duplicates`
    derives the filer of record from the CIKs, and tier (O) locates the observation's block from the
    name and aggregate. No 13G accession, no query."""
    g13 = [c for c in covers if c.submission_type in _13G_SUBMISSION_TYPES]
    if not g13:
        return {}
    days = [c.filed_at.astimezone(UTC).date() for c in g13]
    params = {
        "iid": instrument_id,
        "lo": min(days) - timedelta(days=1),
        "hi": max(days) + timedelta(days=1),
        "accs": sorted({c.accession_number for c in g13}),
    }
    out: dict[str, list[_Observed13G]] = {}
    with conn.cursor(row_factory=psycopg.rows.tuple_row) as cur:
        cur.execute(_FILERS_13G_SQL, params)
        for accession, cik, name, aggregate in cur.fetchall():
            out.setdefault(accession, []).append((cik, name, aggregate))
    return {a: tuple(rows) for a, rows in out.items()}


@dataclass(frozen=True)
class _IMEvidence:
    """Tier (IM)'s evidence for one candidate M (included-managers spec § Rule 3-5), as
    :func:`_read_13f_im_evidence` reads it. ``observations`` are the ``(shares, thirteen_f_segments)`` of every
    current observation on § Rule 3's key; ``capture`` is A's capture record as ``(capture_id, status)``, or ``None``;
    ``entries`` are A's list entries with a parsed sequence number, as ``(sequence_number, cik as filed)``."""

    accession: str
    observations: tuple[tuple[Decimal, Mapping[str, Any] | None], ...]
    capture: tuple[str, str] | None
    entries: tuple[tuple[int, str | None], ...]


# § Rule 3's key for each candidate (canonical CIK, P, A), on this instrument. ``filer_cik`` is ten digits by
# ``chk_institutions_obs_filer_cik``, so the canonical CIK is padded to it (:func:`_im_keys` passes none longer) and the
# primary key serves the lookup; ``period_end = ANY`` gives plan-time partition pruning.
_IM_OBSERVATIONS_SQL: Final = """
    SELECT k.cik, k.period, k.acc, o.shares, o.thirteen_f_segments
      FROM unnest(%(ciks)s::text[], %(periods)s::date[], %(accs)s::text[]) AS k(cik, period, acc)
      JOIN ownership_institutions_observations o
        ON o.instrument_id = %(iid)s AND o.period_end = k.period AND o.source_document_id = k.acc
       AND o.filer_cik = lpad(k.cik, 10, '0')
     WHERE o.period_end = ANY(%(periods)s::date[])
       AND o.source = '13f' AND o.ownership_nature = 'economic' AND o.exposure_kind = 'EQUITY'
       AND o.known_to IS NULL
"""
_IM_CAPTURES_SQL: Final = """
    SELECT accession_number, capture_id::text, status
      FROM institutional_13f_captures WHERE accession_number = ANY(%(accs)s::text[])
"""
_IM_ENTRIES_SQL: Final = """
    SELECT accession_number, sequence_number, cik
      FROM institutional_13f_other_managers
     WHERE accession_number = ANY(%(accs)s::text[]) AND sequence_number IS NOT NULL
     ORDER BY accession_number, entry_index
"""


def _im_keys(by_category: Mapping[SliceCategory, Sequence[Holder]]) -> dict[str, tuple[str, date, str]]:
    """Candidate M → (canonical CIK, P, A) for each candidate tier (IM) could fold: M's kept rows all from one accession
    A (§ Rule 2), and some co-filer node other than M with an owner total of T (a precondition of § Rule 6). A canonical
    CIK above ten digits has no observation (``chk_institutions_obs_filer_cik``) and is not read. Pure."""
    rows_by_identity, category_of = _cofiler_identities(by_category)
    candidates = _13f_candidates(rows_by_identity, category_of)
    if not candidates:
        return {}
    totals = {k: sum((h.shares for h in rows), Decimal(0)) for k, rows in rows_by_identity.items()}
    node_totals: dict[Decimal, set[str]] = {}
    for k, rows in rows_by_identity.items():
        canon = _identity_canon(k)
        if canon is not None and _is_cofiler_node(rows, totals[k], canon, _COFILER_EXCLUDED_SOURCES):
            node_totals.setdefault(totals[k], set()).add(canon)
    out: dict[str, tuple[str, date, str]] = {}
    for m, period in candidates.items():
        m_cik = _digit_cik(_identity_canon(m))
        accessions = {h.winning_accession.strip() for h in rows_by_identity[m]}
        if m_cik is None or len(m_cik) > 10 or len(accessions) != 1 or not node_totals.get(totals[m], set()) - {m_cik}:
            continue
        accession = next(iter(accessions))
        if accession:
            out[m] = (m_cik, period, accession)
    return out


def _read_13f_im_evidence(
    conn: psycopg.Connection[Any], instrument_id: int, by_category: Mapping[SliceCategory, Sequence[Holder]]
) -> dict[str, _IMEvidence]:
    """Candidate M → :class:`_IMEvidence`, for the candidates :func:`_im_keys` selects. No such candidate, no query."""
    keys = _im_keys(by_category)
    if not keys:
        return {}
    # Distinct keys: two identity keys can share a canonical CIK (``CIK:0000000001`` and ``CIK:1``).
    unique = sorted(set(keys.values()))
    ciks, periods, accs = (list(x) for x in zip(*unique, strict=True))
    observed: dict[tuple[str, date, str], list[tuple[Decimal, Mapping[str, Any] | None]]] = {}
    entries: dict[str, list[tuple[int, str | None]]] = {}
    with conn.cursor(row_factory=psycopg.rows.tuple_row) as cur:
        cur.execute(_IM_OBSERVATIONS_SQL, {"iid": instrument_id, "ciks": ciks, "periods": periods, "accs": accs})
        for cik, period, acc, shares, segments in cur.fetchall():
            observed.setdefault((cik, period, acc), []).append((shares, segments))
        distinct = sorted(set(accs))
        cur.execute(_IM_CAPTURES_SQL, {"accs": distinct})
        captures = {acc: (capture_id, status) for acc, capture_id, status in cur.fetchall()}
        cur.execute(_IM_ENTRIES_SQL, {"accs": distinct})
        for acc, sequence_number, cik in cur.fetchall():
            entries.setdefault(acc, []).append((sequence_number, cik))
    return {
        m: _IMEvidence(acc, tuple(observed.get(key, ())), captures.get(acc), tuple(entries.get(acc, ())))
        for m, key in keys.items()
        for _, _, acc in [key]
    }


# Column 6 values that mark a line's discretion as shared (Form 13F Special Instruction 11.b.vi(B), (C)).
_IM_SHARED_DISCRETION: Final[frozenset[str]] = frozenset({"DFND", "OTR"})


def _im_named_ciks(evidence: _IMEvidence | None, t: Decimal) -> frozenset[str]:
    """N (included-managers spec § Rule 3-5): the canonical CIKs of the included Managers that every line of M's
    position names in Column 7, or empty when any condition fails. Pure.

    The single observation on § Rule 3's key has shares T and captured, self-consistent segments whose ``capture_id``
    is A's capture record's, and that record is ``complete``. Every line is ``DFND``/``OTR``; Q is the sequence numbers
    every line names (a line with an invalid Column 7, ``null``, names none); each maps through A's list to a digit
    CIK, or contributes nothing. A payload that is not of the stored shape refuses rather than raising."""
    if evidence is None or evidence.capture is None or len(evidence.observations) != 1:
        return frozenset()
    shares, segments = evidence.observations[0]
    capture_id, status = evidence.capture
    if shares != t or not isinstance(segments, Mapping) or status != "complete":
        return frozenset()
    lines = segments.get("lines")
    if segments.get("capture_id") != capture_id or not isinstance(lines, list) or not lines:
        return frozenset()
    try:
        # Text shares (``canonical_shares``), so Decimal; the sum must be the observation's own shares.
        if sum((Decimal(line["shares"]) for line in lines), Decimal(0)) != shares:
            return frozenset()
        if any(line["discretion"] not in _IM_SHARED_DISCRETION for line in lines):
            return frozenset()
        named = frozenset.intersection(*(frozenset(line["other_managers"] or ()) for line in lines))
    except KeyError, TypeError, ValueError, InvalidOperation:
        return frozenset()
    return frozenset(cik for number, raw in evidence.entries if number in named if (cik := _digit_cik(raw)))


def _13g_filer_of_record(blocks: Sequence[_CoverRow], observed: Sequence[_Observed13G]) -> str | None:
    """The 13G accession's filer of record (13G-covers spec § Rule), or ``None`` when undefined: every
    block has a NULL ``reporter_cik``, and the current observations are at least one, each a digit
    CIK, all one value. A NULL or non-digit value makes it undefined rather than being filtered out."""
    if any(b.reporter_cik is not None for b in blocks):
        return None
    ciks = {_digit_cik(c) for c, _, _ in observed}
    if len(ciks) != 1 or None in ciks:
        return None
    return next(iter(ciks))


def _o_cover_blocks(
    blocks: Sequence[_CoverRow], observed: Sequence[_Observed13G], t: Decimal, m_names: set[str]
) -> tuple[str, list[str]] | None:
    """Tier (O)'s conditions on C itself (observation-block spec § Rule, conditions 3–6), or ``None``
    when one fails. ``m_names`` are M's normalised 13F names. Returns the observation's name and the
    distinct stored names of the blocks named as M, sorted.

    Exactly one current observation of C, with aggregate T; exactly one stored block with the
    observation's ``reporter_name``, byte for byte, which :meth:`_CoverRow.reports` T; no stored
    block with a non-NULL aggregate above T; and at least one block named as M, every one of which
    reports T. The existence half of the last is unreachable through C's selection (C was found by a
    block named as M), and kept as a defensive predicate."""
    if len(observed) != 1 or observed[0][2] != t or observed[0][1] is None:
        return None
    obs_name = observed[0][1]
    # Byte for byte, not normalised (spec § Rule, condition 4): the name only locates the block the
    # observation was copied from, on the accession it was copied from, and identifies no entity. On
    # dev (2026-10-22) each of the 37,977 current 13G observations' names equals exactly one stored
    # block's on its accession and instrument (spec § Source rule). A drifted name refuses the fold.
    located = [b for b in blocks if b.reporter_name == obs_name]
    if len(located) != 1 or not located[0].reports(t):
        return None
    if any(b.aggregate is not None and b.aggregate > t for b in blocks):
        return None
    m_blocks = [b for b in blocks if _normalised_name(b.reporter_name or "") in m_names]
    if not m_blocks or not all(b.reports(t) for b in m_blocks):
        return None
    return obs_name, sorted({b.reporter_name or "" for b in m_blocks})


def _fold_13f_duplicates(
    by_category: dict[SliceCategory, list[Holder]],
    covers: Sequence[_CoverRow],
    filers_13g: Mapping[str, Sequence[_Observed13G]],
    im_evidence: Mapping[str, _IMEvidence] | None = None,
    *,
    matched_sets: dict[str, dict[str, list[str]]] | None = None,
) -> tuple[dict[SliceCategory, list[Holder]], list[CorrectionApplied]]:
    """Fold a manager's 13F figure onto its co-filer when the manager's own joint 13D/G reports the
    same block for both (#3227). Pure; runs on :func:`_reconcile_owner_once`'s output, before
    :func:`_reconcile_cofiler_groups`. ``filers_13g`` is :func:`_read_13g_filers`'s output and ``im_evidence``
    :func:`_read_13f_im_evidence`'s. ``matched_sets``, when given, receives each tier's pre-uniqueness matched set
    (``13d``, ``u``, ``o``, ``im``: candidate → twins), for tests and the A/B only.

    A declared policy, not a proof: no rule identifies a 13F position (investment discretion,
    Exchange Act §3(a)(35)) with a beneficial-ownership position (Rule 13d-3). The spec lists the
    accepted identification risk. The rule (spec § Rule, frozen):

    * Candidate M: :func:`_13f_candidates`, total T, period end P.
    * Cover C: M's own row in ``covers`` (canonical CIK, all digits on both sides), the latest by
      ``(statement_date, filed_at, accession_number)`` with :attr:`_CoverRow.statement_date` ≤ P
      (docs/specs/ownership/2026-10-22-3227-13f-statement-as-of.md § Rule, frozen, which applies to
      every selection below). A newer cover that does not match is not passed over for an older one
      that does. C matches when :meth:`_CoverRow.reports`
      T.
    * Twin k: a co-filer graph node (:func:`_cofiler_graph`'s widened node set) with a canonical CIK
      other than M's, a row on C's accession reporting T, and an owner total of T.
    * M is a duplicate when C matches, M has exactly one twin, and that twin is no other
      cover-matching candidate's twin.

    The 13G extension (docs/specs/ownership/2026-10-22-3227-13f-13g-covers.md § Rule, frozen) runs
    after that, and nothing in it feeds back into the 13D arm. A 13G block carries no CIK, so:

    * It considers only candidates outside the 13D arm's matched set (cover reports T and has a
      twin, before uniqueness); every twin in that set is reserved.
    * M's statements, with statement date ≤ P: its rows by CIK, the 13G accessions whose filer of
      record (:func:`_13g_filer_of_record`) is M, and the 13G accessions with a block named as one of
      M's 13F ``filer_name`` values (:func:`_normalise_holder_text` equality). C is the latest by
      ``(statement_date, filed_at, accession_number)``; if that is a row found by CIK, the extension does nothing.
    * C matches when every stored block on it :meth:`_CoverRow.reports` T.
    * Twin k: a node with a canonical CIK other than M's and an owner total of T. If M is C's filer
      of record, k has a Form 3/4/5 ``filer_name`` equal to a block name on C; otherwise k's
      canonical CIK is C's filer of record. A case never rests on two name identifications.
    * Duplicate: exactly one twin, no other 13G-matching candidate's twin, and not reserved.

    Tier (O) (docs/specs/ownership/2026-10-22-3227-13f-13g-observation-block.md § Rule, frozen) runs
    after the extension's folds, and nothing in it feeds back into the 13D arm or the extension
    (tier (U)). It locates the twin's block by the provenance of C's observation, not by position:

    * It considers candidates outside both matched sets whose C (selected as above) is a 13G that is
      not uniform at T, with a defined filer of record that is not M.
    * Twin k: a node on the filer's canonical CIK with an owner total of T whose every kept row is C's
      ``13g`` observation. C has exactly one current observation, with aggregate T; exactly one stored
      block has the observation's exact ``reporter_name``, and it :meth:`_CoverRow.reports` T; no
      stored block has a non-NULL aggregate above T; at least one block is named as M (M's 13F
      ``filer_name`` values, normalised), and every such block reports T.
    * Duplicate: exactly one twin, no other (O) candidate's twin, and no twin of either earlier
      matched set.

    Tier (IM) (docs/specs/ownership/2026-10-22-3227-13f-included-managers.md § Rule, frozen) runs after (O), and
    nothing in it feeds back into an earlier tier. It reads M's own 13F, not a 13D/G:

    * It considers candidates outside the three earlier matched sets whose kept rows all come from one 13F
      accession A.
    * N (:func:`_im_named_ciks`): M's one current observation on A has shares T and complete, coherent,
      self-consistent captured segments; every line is ``DFND``/``OTR``; N maps the Column 7 numbers every line
      names through A's List of Other Included Managers to digit CIKs.
    * Twin k: a node whose canonical CIK is in N and is not M's, with an owner total of T.
    * Duplicate: exactly one twin, no other (IM) candidate's twin, and no twin of an earlier matched set.

    For each duplicate, M's rows leave ``institutions`` and are appended to the dropped sources of
    k's largest row (shares, then the lowest ``winning_accession``, then input order), with one
    ``cofiler_group_collapse`` correction naming k. k keeps its rows and category here. M is not a
    node, so the co-filer pass that follows sees the same nodes and edges it would have without M."""
    rows_by_identity, category_of = _cofiler_identities(by_category)
    candidates = _13f_candidates(rows_by_identity, category_of)
    if not candidates:
        if matched_sets is not None:
            matched_sets.update({tier: {} for tier in ("13d", "u", "o", "im")})
        return by_category, []
    totals = {k: sum((h.shares for h in rows), Decimal(0)) for k, rows in rows_by_identity.items()}
    nodes_by_cik: dict[str, list[str]] = {}
    for k, rows in rows_by_identity.items():
        canon = _identity_canon(k)
        if canon is not None and _is_cofiler_node(rows, totals[k], canon, _COFILER_EXCLUDED_SOURCES):
            nodes_by_cik.setdefault(canon, []).append(k)
    by_reporter: dict[str, list[_CoverRow]] = {}
    by_accession: dict[str, list[tuple[str, _CoverRow]]] = {}
    for c in covers:
        cik = _digit_cik(c.reporter_cik)
        if cik is not None:
            by_reporter.setdefault(cik, []).append(c)
            by_accession.setdefault(c.accession_number, []).append((cik, c))

    matched: dict[str, tuple[list[str], _CoverRow]] = {}
    for m, period in candidates.items():
        t, m_cik = totals[m], _digit_cik(_identity_canon(m))
        in_force = [c for c in by_reporter.get(m_cik or "", ()) if c.statement_date <= period]
        if not in_force:
            continue
        cover = max(in_force, key=lambda c: (c.statement_date, c.filed_at, c.accession_number))
        if not cover.reports(t):
            continue
        twins = sorted(
            {
                k
                for cik, row in by_accession[cover.accession_number]
                if cik != m_cik and row.reports(t)
                for k in nodes_by_cik.get(cik, ())
                if totals[k] == t
            }
        )
        if twins:
            matched[m] = (twins, cover)
    twin_count: dict[str, int] = {}
    for twins, _ in matched.values():
        for k in twins:
            twin_count[k] = twin_count.get(k, 0) + 1

    removed: set[str] = set()
    replacements: dict[int, Holder] = {}
    corrections: list[CorrectionApplied] = []

    def _fold(m: str, k: str, detail: Callable[[Holder, Holder], str]) -> None:
        manager = rows_by_identity[m][0]
        _, primary = min(enumerate(rows_by_identity[k]), key=lambda ir: (-ir[1].shares, ir[1].winning_accession, ir[0]))
        replacements[id(primary)] = _fold_rows_into(primary, rows_by_identity[m])
        removed.add(m)
        corrections.append(
            CorrectionApplied(
                kind="cofiler_group_collapse",
                filer_name=primary.filer_name,
                shares_removed=totals[m],
                filer_cik=primary.filer_cik,
                source_channel="13f",
                winning_source=primary.winning_source,
                winning_accession=primary.winning_accession,
                detail=detail(manager, primary),
            )
        )

    def _filed(cover: _CoverRow) -> str:
        # The cover parenthetical's dates: the stored date of event as it is, only when stored (statement-as-of
        # spec § Rule, Wording, frozen). On a fallback row it is shown even though the filing date was the
        # selection key: the text reports what the cover says, and "date of event" after "filed" marks the fallback.
        filed = cover.filed_at.astimezone(UTC).date().isoformat()
        return filed if cover.date_of_event is None else f"{filed}, date of event {cover.date_of_event.isoformat()}"

    for m, (twins, cover) in matched.items():
        if len(twins) != 1 or twin_count[twins[0]] != 1:
            continue
        t = totals[m]
        _fold(
            m,
            twins[0],
            lambda manager, primary, t=t, p=candidates[m], cover=cover: (
                f"13F duplicate counted once (#3227): {manager.filer_name} ({manager.filer_cik}) 13F {t} "
                f"for {p.isoformat()}; on joint Schedule 13D/G {cover.accession_number} "
                f"(filed {_filed(cover)}) {manager.filer_name} and "
                f"{primary.filer_name} each report dispositive power and aggregate amount {t}. Counted once "
                "by policy: overlap on that statement, across dates and in class scope is not verified."
            ),
        )

    # The 13G extension. Its uniqueness count is its own; the 13D arm's matched twins are reserved.
    reserved = {k for twins, _ in matched.values() for k in twins}
    g13_blocks: dict[str, list[_CoverRow]] = {}
    for c in covers:
        if c.submission_type in _13G_SUBMISSION_TYPES:
            g13_blocks.setdefault(c.accession_number, []).append(c)
    g13_filer = {a: _13g_filer_of_record(blocks, filers_13g.get(a, ())) for a, blocks in g13_blocks.items()}
    g13_names = {
        a: {n for b in blocks if (n := _normalised_name(b.reporter_name or ""))} for a, blocks in g13_blocks.items()
    }
    # Indexes, so each candidate touches only the accessions that can be its statements.
    g13_by_filer: dict[str, list[str]] = {}
    g13_by_name: dict[str, list[str]] = {}
    for a, filer in g13_filer.items():
        if filer is not None:
            g13_by_filer.setdefault(filer, []).append(a)
        for n in g13_names[a]:
            g13_by_name.setdefault(n, []).append(a)

    def _names(k: str, sources: frozenset[str]) -> set[str]:
        # Name sources pair the name and the CIK in one reporting-owner record: a 13F filer, or a
        # Form 3/4/5 owner (``form4`` covers Form 5). A 13D/G observation's name may be another person's.
        return {n for h in rows_by_identity[k] if h.winning_source in sources if (n := _normalised_name(h.filer_name))}

    # Node → its Form 3/4/5 names, built on first use (only a candidate that is C's filer needs it).
    node_names: dict[str, set[str]] = {}

    g13_matched: dict[str, tuple[list[str], _CoverRow, str | None, bool]] = {}
    # Candidate → (C, its filer of record) when C is a non-uniform 13G that tier (O) may take.
    non_uniform: dict[str, tuple[str, str]] = {}
    for m, period in candidates.items() if g13_blocks else ():
        if m in matched:
            continue
        t, m_cik = totals[m], _digit_cik(_identity_canon(m))
        accs = {
            *g13_by_filer.get(m_cik or "", ()),
            *(a for n in _names(m, frozenset({"13f"})) for a in g13_by_name.get(n, ())),
        }
        by_cik = {
            (c.statement_date, c.filed_at, c.accession_number)
            for c in by_reporter.get(m_cik or "", ())
            if c.statement_date <= period
        }
        statements = by_cik | {
            (b.statement_date, b.filed_at, a) for a in accs for b in g13_blocks[a] if b.statement_date <= period
        }
        if not statements:
            continue
        latest = max(statements)
        if latest in by_cik:
            continue
        accession = latest[2]
        blocks = g13_blocks[accession]
        filer = g13_filer[accession]
        m_is_filer = filer is not None and filer == m_cik
        if not all(b.reports(t) for b in blocks):
            if filer is not None and not m_is_filer:
                non_uniform[m] = (accession, filer)
            continue
        if m_is_filer:
            # M is identified as the filer; k by name on C.
            if not node_names:
                node_names.update(
                    (k, _names(k, frozenset({"form3", "form4"}))) for keys in nodes_by_cik.values() for k in keys
                )
            pool = [
                k
                for canon, keys in nodes_by_cik.items()
                if canon != m_cik
                for k in keys
                if node_names[k] & g13_names[accession]
            ]
        else:
            # M is on C by name; k is the filer of record (none when undefined).
            pool = list(nodes_by_cik.get(filer, ())) if filer is not None else []
        twins = sorted(k for k in pool if totals[k] == t)
        if twins:
            g13_matched[m] = (twins, blocks[0], filer, m_is_filer)
    g13_count: dict[str, int] = {}
    for twins, *_ in g13_matched.values():
        for k in twins:
            g13_count[k] = g13_count.get(k, 0) + 1
    for m, (twins, cover, filer, m_is_filer) in g13_matched.items():
        if len(twins) != 1 or g13_count[twins[0]] != 1 or twins[0] in reserved:
            continue
        t = totals[m]
        _fold(
            m,
            twins[0],
            lambda manager, primary, t=t, p=candidates[m], cover=cover, filer=filer, m_is_filer=m_is_filer: (
                f"13F duplicate counted once (#3227): {manager.filer_name} ({manager.filer_cik}) 13F {t} "
                f"for {p.isoformat()}; on joint Schedule 13G {cover.accession_number} (filed {_filed(cover)}, "
                f"filer of record {filer}) every stored reporting-person block reports dispositive power and "
                f"aggregate amount {t}; {(manager if m_is_filer else primary).filer_name} is taken to be on it "
                f"as filer of record and {(primary if m_is_filer else manager).filer_name} is matched by name. "
                "Counted once by policy: the filer's presence on the statement, identity by name, completeness "
                "of the stored blocks, overlap on that statement, across dates and in class scope are not "
                "verified."
            ),
        )

    # Tier (O). Its uniqueness count is its own; both earlier matched sets' twins are reserved.
    reserved |= {k for twins, *_ in g13_matched.values() for k in twins}
    # Candidate → (twins, C's accession, C's filed date, filer of record, observation name, M block names).
    o_matched: dict[str, tuple[list[str], str, str, str, str, list[str]]] = {}
    for m, (accession, filer) in non_uniform.items():
        t, blocks = totals[m], g13_blocks[accession]
        located = _o_cover_blocks(blocks, filers_13g.get(accession, ()), t, _names(m, frozenset({"13f"})))
        if located is None:
            continue
        obs_name, m_block_names = located
        twins = sorted(
            k
            for k in nodes_by_cik.get(filer, ())
            if totals[k] == t
            and all(h.winning_source == "13g" and h.winning_accession == accession for h in rows_by_identity[k])
        )
        if twins:
            # ``filed_at`` and ``date_of_event`` are the accession's, so any block of C gives the same dates.
            o_matched[m] = (twins, accession, _filed(blocks[0]), filer, obs_name, m_block_names)
    o_count: dict[str, int] = {}
    for twins, *_ in o_matched.values():
        for k in twins:
            o_count[k] = o_count.get(k, 0) + 1
    for m, (twins, accession, filed, filer, obs_name, m_block_names) in o_matched.items():
        if len(twins) != 1 or o_count[twins[0]] != 1 or twins[0] in reserved:
            continue
        t = totals[m]
        # The observation-block spec's single wording; ``same`` marks the observation's block as one
        # of the blocks named as M.
        on_c = f"on joint Schedule 13G {accession} (filed {filed}, filer of record {filer}) the block of {obs_name}"
        named = "; ".join(m_block_names)
        same = " (one of them is that block)" if obs_name in m_block_names else ""
        _fold(
            m,
            twins[0],
            lambda manager, primary, t=t, p=candidates[m], on_c=on_c, named=named, same=same: (
                f"13F duplicate counted once (#3227): {manager.filer_name} ({manager.filer_cik}) 13F {t} "
                f"for {p.isoformat()}; {on_c}, counted here as {primary.filer_name}'s figure, reports "
                f"dispositive power and aggregate amount {t}; the block(s) named {named} each report the "
                f"same{same}; no stored block has a non-NULL aggregate above {t}; {manager.filer_name} is "
                "matched by name. Counted once by policy: identity by name, the observation's source block, "
                "completeness of the stored blocks, overlap on that statement, across dates and in class "
                "scope are not verified."
            ),
        )

    # Tier (IM). Its uniqueness count is its own; the three earlier matched sets' twins are reserved.
    reserved |= {k for twins, *_ in o_matched.values() for k in twins}
    considered = {m for m in candidates if m not in matched and m not in g13_matched and m not in o_matched}
    im_matched: dict[str, list[str]] = {}
    for m in sorted(considered & set(im_evidence or {})):
        evidence = (im_evidence or {})[m]
        t, m_cik = totals[m], _digit_cik(_identity_canon(m))
        if {h.winning_accession.strip() for h in rows_by_identity[m]} != {evidence.accession}:
            continue
        twins = sorted(
            k
            for cik in _im_named_ciks(evidence, t)
            if cik != m_cik
            for k in nodes_by_cik.get(cik, ())
            if totals[k] == t
        )
        if twins:
            im_matched[m] = twins
    im_count = Counter(k for twins in im_matched.values() for k in twins)
    for m, twins in im_matched.items():
        if len(twins) != 1 or im_count[twins[0]] != 1 or twins[0] in reserved:
            continue
        accession = (im_evidence or {})[m].accession
        _fold(
            m,
            twins[0],
            lambda manager, primary, t=totals[m], p=candidates[m], a=accession: (
                f"13F duplicate counted once (#3227): {manager.filer_name} ({manager.filer_cik}) 13F {t} for "
                f"{p.isoformat()}; its 13F {a} reports every line of the position as shared discretion with included "
                f"manager {primary.filer_name} ({primary.filer_cik}), Column 7. Counted once by policy: that the "
                "manager's own figure counts the same shares is not verified."
            ),
        )
    if matched_sets is not None:
        matched_sets.update(
            {
                "13d": {m: twins for m, (twins, _) in matched.items()},
                "u": {m: twins for m, (twins, *_) in g13_matched.items()},
                "o": {m: twins for m, (twins, *_) in o_matched.items()},
                "im": dict(im_matched),
            }
        )
    if not removed:
        return by_category, corrections
    return {
        category: [
            replacements.get(id(h), h)
            for h in holders
            if category != "institutions" or _identity_key(h.filer_cik, h.filer_name) not in removed
        ]
        for category, holders in by_category.items()
    }, corrections


def _bucket_into_slices(
    by_category: dict[SliceCategory, list[Holder]],
    unmatched_def14a: list[_Candidate],
    outstanding: Decimal,
    *,
    funds_holders: list[Holder] | None = None,
    esop_holders: list[Holder] | None = None,
) -> list[OwnershipSlice]:
    """Build slices from the per-category holder lists produced by
    :func:`_reconcile_owner_once` (each owner already in exactly one
    category).

    ``funds_holders`` (#919) arrives pre-deduped from
    :func:`_collect_funds_from_current` (PK-deduped at table level)
    and lands in the funds memo-overlay slice. Renders as a separate
    slice but does NOT contribute to residual / concentration math —
    N-PORT rows are fund-level detail of holdings already aggregated
    in the institutions slice via 13F-HR, so additive accounting would
    double-count.

    ``esop_holders`` (#961) arrives pre-deduped from
    :func:`_collect_esop_from_current` (PK-deduped at table level) and
    lands in its own ``esop`` memo-overlay slice, ``denominator_basis=
    "proxy_disclosure"`` — same basis as ``def14a_unmatched``, since
    ESOP rows are DEF 14A beneficial-ownership disclosure (SEC Item
    403), not a distinct institutional holding."""
    slices: list[OwnershipSlice] = []

    def _add(built: OwnershipSlice) -> None:
        # A slice whose holders are all zero-share becomes empty after
        # ``_build_slice`` drops them (#1916 Finding A) — skip it, mirroring
        # the "no holders → no slice" convention below.
        if built.holders:
            slices.append(built)

    for category in _CATEGORY_ORDER:
        holders = by_category.get(category)
        if not holders:
            continue
        _add(_build_slice(category, holders, outstanding))

    # #2215. Every slice appended so far is a pie wedge, and that is the exact
    # scope the restatement overlay needs (see the function docstring). Filter on
    # the basis anyway rather than on position, so inserting a memo overlay above
    # this line cannot silently widen it.
    restated = _blockholder_restatement_holders([s for s in slices if s.denominator_basis == "pie_wedge"])
    if restated:
        _add(
            _build_slice(
                "blockholders_restated",
                restated,
                outstanding,
                denominator_basis="cross_channel_restatement",
            )
        )

    if unmatched_def14a:
        unmatched_holders = [
            Holder(
                filer_cik=None,
                filer_name=c.filer_name,
                shares=c.shares,
                pct_outstanding=Decimal(0),
                winning_source="def14a",
                winning_accession=c.accession_number,
                winning_edgar_url=edgar_archive_url(c.accession_number),
                as_of_date=c.as_of_date,
                filer_type=None,
                dropped_sources=(),
                # #2121: display-label only. Populated here on the non-additive
                # memo overlay ALONE — matched DEF 14A rows go through
                # ``_dedup_by_priority`` into insiders/blockholders and leave
                # ``holder_role`` at its ``None`` default (I21/#1659 guarantee).
                holder_role=c.holder_role,
            )
            for c in unmatched_def14a
        ]
        # Non-additive memo overlay (#1659): DEF 14A beneficial ownership is a Rule
        # 13d-3 deemed/overlapping disclosure (SEC Item 403), not additive holdings —
        # so it does NOT contribute to the pie / residual / concentration. Renders as
        # a cross-check overlay (the additive math filters denominator_basis ==
        # "pie_wedge"; the memo paths filter != "pie_wedge").
        _add(
            _build_slice(
                "def14a_unmatched",
                unmatched_holders,
                outstanding,
                denominator_basis="proxy_disclosure",
            )
        )

    if funds_holders:
        _add(
            _build_slice(
                "funds",
                list(funds_holders),
                outstanding,
                denominator_basis="institution_subset",
            )
        )

    if esop_holders:
        _add(
            _build_slice(
                "esop",
                list(esop_holders),
                outstanding,
                denominator_basis="proxy_disclosure",
            )
        )
    return slices


def _calendar_quarter(d: date) -> tuple[int, int]:
    """``(year, quarter)`` with quarter in ``1..4`` (human convention).

    13F quarter-ends (03-31/06-30/09-30/12-31) map cleanly to Q1..Q4."""
    return (d.year, (d.month - 1) // 3 + 1)


def _slice_coherence(holders: Sequence[Holder]) -> tuple[date | None, date | None, int, bool]:
    """As-of span of a slice's holders (#1647 part 1).

    Gathers, per holder, ``holder.as_of_date`` PLUS every
    ``family_member.as_of_date`` — a collapsed family is one synthetic Holder
    whose own ``as_of_date`` is ``min(member dates)``, so looking only at the
    holder would hide an intra-family quarter spread (Codex ckpt-1). Dropped
    sources are NOT gathered — a dedup loser is not part of the counted
    figure's span.

    NULL as-of dates are ignored. Returns
    ``(as_of_min, as_of_max, distinct_quarters, mixed_period)``; an all-NULL
    (or empty) slice → ``(None, None, 0, False)``."""
    dates: list[date] = []
    for h in holders:
        if h.as_of_date is not None:
            dates.append(h.as_of_date)
        for m in h.family_members:
            if m.as_of_date is not None:
                dates.append(m.as_of_date)
        # A collapsed owner's lots (#1942) can span quarters (direct on a Form 4,
        # indirect on a Form 3) — gather them so the coherence envelope reflects
        # the real span rather than only the representative lot's date.
        for lot in h.lots:
            if lot.as_of_date is not None:
                dates.append(lot.as_of_date)
    if not dates:
        return (None, None, 0, False)
    quarters = {_calendar_quarter(d) for d in dates}
    distinct = len(quarters)
    return (min(dates), max(dates), distinct, distinct > 1)


def _collapse_owner_lots(holders: list[Holder]) -> list[Holder]:
    """Collapse each owner's multiple additive lots into ONE display line at the
    summed shares, preserving the per-lot split in ``lots`` for the drilldown
    (#1942). Item 403 (17 CFR 229.403) shows one beneficial owner on one line at
    total beneficial ownership; Form 4 General Instruction 4(b) splits direct /
    indirect onto separate lines, which ``_source_rows_and_total`` keeps additive
    (#905) — this denormalises them back to one row for display, figure-neutral.

    CALLER CONTRACT: only invoke for the ``insiders`` slice. Identity =
    :func:`_identity_key` — the SAME key :func:`_reconcile_owner_once` grouped by,
    so every same-key insider row here came from one reconcile group and is
    genuinely one owner's lot (never two distinct owners; no new merge risk). Only
    the insiders additive path yields multi-row same-identity groups (13F / 13D /
    13G survivors are a single rep, and those rows are pure ``direct`` /
    ``indirect`` — ``beneficial`` overlaps are folded to ``dropped_sources``
    upstream). The ``funds`` / ``def14a_unmatched`` slices must NOT be passed
    here: they bypass reconcile and are intentionally one row per fund_series / per
    proxy nature while sharing a filer CIK, so the CIK-first identity key would
    wrongly merge them (Codex ckpt-2 HIGH). Single-row owners pass through
    untouched with no ``lots``. Representative = the max-shares row, keeping the
    cross-source provenance :func:`_reconcile_owner_once` stamped on the largest
    row; each lot's own ``dropped_sources`` are merged in (de-duped)."""
    groups: dict[str, list[Holder]] = {}
    order: list[str] = []
    for h in holders:
        k = _identity_key(h.filer_cik, h.filer_name)
        if k not in groups:
            groups[k] = []
            order.append(k)
        groups[k].append(h)
    out: list[Holder] = []
    for k in order:
        rows = groups[k]
        if len(rows) == 1:
            out.append(rows[0])
            continue
        # Deterministic representative on equal shares: shares DESC, then the
        # higher-priority form (Form 4 over Form 3 via ``_PRIORITY_RANK``), then
        # accession — so the winning source/accession/provenance carried onto the
        # collapsed row does NOT depend on the upstream DB row order (Claude review
        # NITPICK, PR #1946). ``-_PRIORITY_RANK`` because ``reverse=True`` wants the
        # preferred (lower-rank) form to sort largest.
        rows_desc = sorted(
            rows,
            key=lambda h: (h.shares, -_PRIORITY_RANK[h.winning_source], h.winning_accession),
            reverse=True,
        )
        primary = rows_desc[0]
        total = sum((h.shares for h in rows_desc), Decimal(0))
        lots = tuple(
            HolderLot(
                ownership_nature=h.ownership_nature,
                shares=h.shares,
                source=h.winning_source,
                accession_number=h.winning_accession,
                edgar_url=h.winning_edgar_url,
                as_of_date=h.as_of_date,
                joint_filing_lines=h.joint_filing_lines,
            )
            for h in rows_desc
        )
        # Merge every lot's ``dropped_sources`` onto the representative so a
        # non-primary lot's provenance (a superseded amendment folded within its
        # own nature by the upstream dedup) stays auditable — ``replace`` would
        # otherwise keep only the primary's (Codex ckpt-2 MED). De-dup on
        # (source, accession, shares), preserving the primary's entries first.
        merged_dropped = list(primary.dropped_sources)
        seen = {(d.filer_cik, d.filer_name, d.source, d.accession_number, d.shares) for d in merged_dropped}
        for h in rows_desc[1:]:
            for d in h.dropped_sources:
                dkey = (d.filer_cik, d.filer_name, d.source, d.accession_number, d.shares)
                if dkey in seen:
                    continue
                seen.add(dkey)
                merged_dropped.append(d)
        out.append(
            replace(
                primary,
                shares=total,
                lots=lots,
                dropped_sources=tuple(merged_dropped),
                # Every lot is counted in ``total``, so a joint-filing lot anywhere in
                # the owner flags the collapsed figure; ``lots`` says which (#3227 item 4).
                joint_filing_lines=max(h.joint_filing_lines for h in rows_desc),
            )
        )
    return out


#: The two ``SourceTag`` values whose owners land in the ``blockholders`` slice.
_BLOCKHOLDER_SOURCES: frozenset[SourceTag] = frozenset({"13d", "13g"})


@dataclass(frozen=True)
class _RestatementCandidate:
    """One 13D/G filing that is rendered somewhere other than the ``blockholders``
    wedge — either as a surviving row's winning channel, or as a
    :class:`DroppedSource` on one. Internal to
    :func:`_blockholder_restatement_holders`."""

    filer_cik: str | None
    filer_name: str
    source: SourceTag
    accession_number: str
    shares: Decimal
    as_of_date: date | None
    edgar_url: str | None


def _restatement_sort_key(c: _RestatementCandidate) -> tuple[date, Decimal, str, SourceTag]:
    """Which of an owner's 13D/G filings the overlay publishes. Largest first under
    ``max`` / ``reverse=True``; total over the fields a :class:`DroppedSource` has.

    **``as_of_date`` leads, and that ordering is the fix for #3189 finding 14b.**
    A later filing SUPERSEDES an earlier one by the same person (Rule 13d-2), whatever
    direction the revision went, and ``_dedup_within_source`` already
    implements exactly that — it keeps the latest and ships the retired originals as
    ``dropped_sources``, still tagged ``13d``/``13g``. Selecting on shares first
    republishes a figure the amendment retired.

    ⚠⚠ It is deliberately NOT partitioned by source tag, and Codex checkpoint 2 caught
    the version that was. ``_dedup_within_source`` receives the 13D and 13G rows in ONE
    pool (its one call site inside :func:`get_ownership_rollup`, ``_dedup_within_source(
    block_candidates)``, where ``block_candidates`` is every ``13d``/``13g`` candidate)
    and groups them on ``_identity_key`` + ``ownership_nature``, NOT on
    source — so a filer who moved from a 13D to a 13G has a single amendment chain
    upstream, and treating the tags as independent chains resurrects the superseded
    13D's figure while the pie carries the 13G's.

    ``shares`` comes SECOND, which is where the overlapping-restatement regime lives: two
    filings of the same vintage for one owner are the same block through two lenses, so
    MAX, never SUM (prevention-log "One beneficial owner, counted once — MAX overlapping,
    SUM additive"; #1640/#1889).

    ``accession_number`` then ``source`` are the determinism pins (#3189 finding 16),
    reusing :func:`_dedup_by_priority`'s accession-desc direction and substituting
    ``source`` for its final ``source_row_id``, which a ``DroppedSource`` does not carry.
    ``source`` is needed because ``13d`` and ``13g`` share ``_PRIORITY_RANK`` 3
    deliberately, so rank cannot separate them, and ``accession_number`` is
    ``str(row["source_accession"] or "")`` upstream — empty accessions occur. No
    published rule chooses between a 13D and a 13G otherwise equal; this is fixed BY
    CONSTRUCTION, lexicographically larger winning. ``edgar_url`` needs no key — it is
    ``edgar_archive_url(accession)``, a function of a key already present."""
    return (c.as_of_date or date.min, c.shares, c.accession_number, c.source)


def _blockholder_restatement_holders(pie_slices: list[OwnershipSlice]) -> list[Holder]:
    """The 13D/G filings rendered OUTSIDE the ``blockholders`` wedge (#2215).

    A >5% beneficial owner who ALSO files Form 3/4, DEF 14A or a 13F is classified
    into that other category by :func:`_reconcile_owner_once` — one owner, counted
    once, by most-specific ROLE (Rule 13d-3; I14) — so the ``blockholders`` category
    can be omitted from ``slices`` entirely. An operator then cannot distinguish
    *"no 13D/G filer holds >5%"* from *"one does, but they are counted elsewhere"*.
    This returns one holder per such filer so the absence becomes legible as a
    non-additive memo overlay.

    **The arithmetic is not touched.** These shares are already counted once, under
    the winning channel, in a pie wedge; the overlay carries
    ``denominator_basis="cross_channel_restatement"`` and every additive consumer
    (residual, concentration, :class:`SanityChecks`,
    :func:`count_additive_institutional_holders`, the CSV sum invariant) branches on
    the basis. ⚠ The sunburst is the documented exception — a category ALLOW-LIST,
    not basis-driven (#2215) — and nothing here adds a category.

    TWO candidate routes, not one (#3189 finding 14). The original helper inspected
    ``dropped_sources`` only, which can answer for a 13D/G channel that LOST and
    nothing else. But :func:`_reconcile_owner_once` branches on ``"13f" in present``,
    not on "13f won": when the owner's 13D/G subtotal is the LARGER one, ``figure_src``
    becomes ``13d``/``13g`` while the category stays ``institutions`` / ``etfs`` (and
    an insider whose 13D beats their Form 4 lands in ``insiders`` the same way). The
    surviving row is then the 13D/G filing itself, carrying no dropped blockholder
    entry, and the old scan emitted nothing for the case #2215 exists to cover.

    TWO SELECTION REGIMES, applied in order per identity — they are different rules
    and collapsing them into one shares comparison is what shipped #3189 finding 14b:

    1. **Within one source tag, the latest SUPERSEDES** (Rule 13d-2).
       :func:`_dedup_within_source` ships the superseded originals of an amendment
       chain as ``dropped_sources``, still tagged ``13d``/``13g``, so a filer who
       reported 100 on a 13D and then 60 on the 13D/A that replaced it has both here.
       A shares-only MAX publishes 100 — a figure the amendment retired.
    2. **Across ``13d`` and ``13g``, MAX** — a 13D and a 13G from one filer are
       overlapping restatements of one block, never additive (prevention-log "One
       beneficial owner, counted once — MAX overlapping, SUM additive"; #1640/#1889).

    ⚠⚠ **Identity comes from the FILING, not from the holder it hangs on** (#3189
    finding 15). Four passes append another identity's rows to a representative — the
    same-accession collapse (#1764), the Section-16 control group (#1652/#2230), the
    13D/G group collapse (#1645) and the institutional family (#1644/#1649) — all
    correct arithmetic under Rule 13d-5(b)(1) / 16a-1(a)(2). Stamping the rep's name
    on a co-filer's accession published a clickable EDGAR link naming someone else
    (1,861 of 6,917 overlay rows, 1,348 instruments, on the 2026-09-18 dev corpus).
    Dropping those entries instead is NOT the fix and was killed at checkpoint 1: where
    a same-accession collapse consumed co-filer B's 13D into representative A and A
    wins on Form 4, B's filing is the only 13D/G evidence there is, so filtering it
    re-opens #2215 for that case.

    ⚠⚠ **ONE ROW PER SURVIVING HOLDER, not one per identity found**, and Codex
    checkpoint 2 caught the version that emitted per identity. Every 13D/G filing hanging
    off one surviving holder describes ONE block — that is *why* the collapses folded
    them onto that holder, each member being deemed to own the whole group's securities
    (Rule 13d-5(b)(1) / 16a-1(a)(2)). Emitting each member separately renders a
    two-member 10M group as two 10M rows and a 20M slice total against a pie carrying one
    10M block. So the cardinality is the one #2215 shipped; all that changes is WHICH
    NAME goes on the row.

    ⚠ The result is then de-duplicated GLOBALLY on ``(identity, accession)``: the same
    filing reached by two representatives is one filing, hence one row.

    ⚠ ``blockholders`` itself is EXCLUDED from the scan — an owner inside that wedge is
    already rendered as a blockholder, and re-listing them would show one stake twice in
    one panel.

    ⚠ Known residual, stated rather than silently accepted: where a group's block is
    rendered in the ``blockholders`` wedge under member B while member A's own 13G
    restating the same block lands in ``institutions``, A still emits a row. A did file
    that 13G, so the row is true; what it cannot say is that B's wedge row is the same
    block. Detecting that needs group membership this overlay does not carry.

    ⚠⚠ **The overlay MIRRORS the pie; it does not police it.** The A/B measured 15
    instruments (19 rows) where two or more overlay rows carry the identical share count
    — HSAI lists Kai Sun, Shaoqing Xiang and Yifan Li at 27,163,892 each. Checked rather
    than assumed: every one of those is a DISTINCT surviving pie holder whose own
    ``winning_source`` is 13D/G, and the ``insiders`` wedge already carries all three at
    that figure. Whether a deemed block should have been collapsed there is
    :func:`_reconcile_13d_groups` / :func:`_reconcile_insider_control_groups`' question
    (#1645/#1652) and is equally visible in the pie. Suppressing the route where a
    ``blockholders`` wedge happens to render would NOT fix it and would hide the #2215
    census's ``rendered_partial`` state — a wedge that is present and understated,
    which HSAI is: its wedge shows three names, none of them the three largest 13D
    filers.

    Scanning pie slices is exhaustive rather than convenient:
    :func:`_reconcile_owner_once` emits only ``insiders`` / ``blockholders`` /
    ``institutions`` / ``etfs``, all pie wedges, so no 13D/G filing can reach a
    memo-overlay holder. It is the same scope :func:`build_rollup_csv`'s ``__dropped:``
    loop already uses.
    """
    per_holder: list[_RestatementCandidate] = []
    for slice_ in pie_slices:
        if slice_.category == "blockholders":
            continue
        for holder in slice_.holders:
            candidates: list[_RestatementCandidate] = []
            # Route 1 — the survivor IS the 13D/G filing (#3189 finding 14).
            if holder.winning_source in _BLOCKHOLDER_SOURCES:
                candidates.append(
                    _RestatementCandidate(
                        filer_cik=holder.filer_cik,
                        filer_name=holder.filer_name,
                        source=holder.winning_source,
                        accession_number=holder.winning_accession,
                        shares=holder.shares,
                        as_of_date=holder.as_of_date,
                        edgar_url=holder.winning_edgar_url,
                    )
                )
            # Route 2 — the 13D/G channel lost the cross-channel MAX, or was folded onto
            # this holder by a group collapse. Identity comes from the ENTRY (finding 15).
            candidates.extend(
                _RestatementCandidate(
                    filer_cik=d.filer_cik,
                    filer_name=d.filer_name,
                    source=d.source,
                    accession_number=d.accession_number,
                    shares=d.shares,
                    as_of_date=d.as_of_date,
                    edgar_url=d.edgar_url,
                )
                for d in holder.dropped_sources
                if d.source in _BLOCKHOLDER_SOURCES
            )
            if candidates:
                # ONE block per surviving holder, so ONE row — see the ⚠⚠ above.
                per_holder.append(max(candidates, key=_restatement_sort_key))

    # Two representatives can carry the SAME filing (one accession reached by two
    # collapses). That is one filing, so one row; ``accession`` is in the key rather
    # than identity alone because one filer legitimately has several live filings
    # across the scanned slices only when they are genuinely different documents.
    best_by_filing: dict[tuple[str, str], _RestatementCandidate] = {}
    for candidate in per_holder:
        key = (_identity_key(candidate.filer_cik, candidate.filer_name), candidate.accession_number)
        incumbent = best_by_filing.get(key)
        if incumbent is None or _restatement_sort_key(candidate) > _restatement_sort_key(incumbent):
            best_by_filing[key] = candidate

    return [
        Holder(
            filer_cik=c.filer_cik,
            filer_name=c.filer_name,
            shares=c.shares,
            pct_outstanding=Decimal(0),  # recomputed by _build_slice
            winning_source=c.source,
            winning_accession=c.accession_number,
            winning_edgar_url=c.edgar_url,
            as_of_date=c.as_of_date,
            filer_type=None,
            dropped_sources=(),  # this row IS the restated filing
        )
        # Sorted so the rendered order is a property of the data, not of dict insertion
        # order, which inherits the slice/set ordering this fix exists to remove.
        for c in sorted(best_by_filing.values(), key=_restatement_sort_key, reverse=True)
    ]


def _build_slice(
    category: SliceCategory,
    holders: list[Holder],
    outstanding: Decimal,
    *,
    denominator_basis: DenominatorBasis = "pie_wedge",
) -> OwnershipSlice:
    # Drop zero-share holders (#1916 Finding A): a holder whose reconciled
    # current holding is 0 is not a holder of the issuer — rendering it produces
    # a duplicate-looking row (a live ``direct`` lot beside a stale 0-share
    # ``indirect`` lot showed the same person twice, e.g. AAPL / Katherine
    # Adams). Figure-neutral: zero-share rows contribute 0 to ``total`` /
    # ``pct`` / residual, and no ``ownership_*_current`` row is strictly
    # negative (full-population check on the dev DB). Corrects ``filer_count``.
    #
    # ``> 0`` also drops any strictly-negative row. That is impossible today,
    # but a negative row would silently INCREASE the slice total when removed
    # (it was reducing it), so surface it rather than dropping it silently —
    # the invariant is asserted by data, not code, so a regression must be
    # visible, not swallowed (Claude review NITPICK, PR #1940).
    negatives = [h for h in holders if h.shares < Decimal(0)]
    if negatives:
        logger.warning(
            "ownership_rollup %s slice: dropping %d negative-share holder(s) "
            "(unexpected — ownership_*_current should never be negative): %s",
            category,
            len(negatives),
            [(h.filer_cik or h.filer_name, str(h.shares)) for h in negatives],
        )
    holders = [h for h in holders if h.shares > Decimal(0)]
    holders.sort(key=lambda h: h.shares, reverse=True)
    total = sum((h.shares for h in holders), Decimal(0))
    pct_total = total / outstanding if outstanding > 0 else Decimal(0)
    # ``sources`` / ``dominant`` are computed from the PRE-collapse per-lot rows
    # (sorted shares-desc, as before) so the slice source-mix — and the tie order
    # of ``dominant`` — is unchanged by the #1942 display collapse: folding a Form
    # 3 indirect lot's shares under a Form 4 representative would otherwise skew
    # which source dominates (Codex ckpt-1 HIGH; ckpt-2 LOW on tie determinism).
    sources: dict[SourceTag, Decimal] = {}
    for h in holders:
        sources[h.winning_source] = sources.get(h.winning_source, Decimal(0)) + h.shares
    dominant: SourceTag | None = None
    if sources:
        dominant = max(sources.keys(), key=lambda s: sources[s])
    # Collapse an owner's additive direct/indirect lots to one display line at the
    # summed shares (#1942, Item 403). Figure-neutral: ``total`` == the summed
    # per-lot shares. INSIDERS ONLY: only the Section-16 additive path produces
    # multi-row same-identity groups that reached here via _reconcile_owner_once
    # (13F / 13D / 13G survivors are one rep per identity). The ``funds`` and
    # ``def14a_unmatched`` slices bypass reconcile and are intentionally one row
    # per fund_series / per proxy nature while SHARING a filer CIK
    # (``fund_filer_cik`` — 221,540 dev instrument×CIK groups have ≥2 distinct
    # series), so a CIK-keyed collapse there would wrongly merge distinct holders
    # and undercount ``filer_count`` (Codex ckpt-2 HIGH).
    if category == "insiders":
        holders = _collapse_owner_lots(holders)
        holders.sort(key=lambda h: h.shares, reverse=True)
    enriched_holders = tuple(
        Holder(
            filer_cik=h.filer_cik,
            filer_name=h.filer_name,
            shares=h.shares,
            pct_outstanding=(h.shares / outstanding) if outstanding > 0 else Decimal(0),
            winning_source=h.winning_source,
            winning_accession=h.winning_accession,
            winning_edgar_url=h.winning_edgar_url,
            as_of_date=h.as_of_date,
            filer_type=h.filer_type,
            dropped_sources=h.dropped_sources,
            family_members=h.family_members,  # display breakdown of a collapsed family (#1644/#1649)
            lots=h.lots,  # per-lot breakdown of a collapsed direct/indirect owner (#1942)
            holder_role=h.holder_role,  # DEF 14A proxy display label (#2121); None off the overlay
            joint_filing_lines=h.joint_filing_lines,  # unsummed joint-filing lines (#3227 item 4)
        )
        for h in holders
    )
    # Count a collapsed family as its constituent filers (the family_members ARE
    # the underlying filers), not as one row, so coverage % is not deflated by the
    # collapse (#1644/#1649). A collapsed owner's direct/indirect lots (#1942) are
    # ONE filer (empty ``family_members`` → counts 1), correcting the prior
    # over-count of one person's two lots as two filers.
    filer_count = sum(len(h.family_members) or 1 for h in holders)
    as_of_min, as_of_max, distinct_quarters, mixed_period = _slice_coherence(enriched_holders)
    return OwnershipSlice(
        category=category,
        label=_SLICE_LABELS[category],
        total_shares=total,
        pct_outstanding=pct_total,
        filer_count=filer_count,
        dominant_source=dominant,
        holders=enriched_holders,
        denominator_basis=denominator_basis,
        as_of_min=as_of_min,
        as_of_max=as_of_max,
        distinct_quarters=distinct_quarters,
        mixed_period=mixed_period,
    )


def _compute_residual(
    outstanding: Decimal,
    slices: Sequence[OwnershipSlice],
) -> ResidualBlock:
    """Compute the ``Public / unattributed`` residual.

    Treasury is NOT deducted (#2217). ``outstanding`` is
    ``dei:EntityCommonStockSharesOutstanding`` / ``us-gaap:CommonStockSharesOutstanding``
    (see :func:`_read_shares_outstanding`), and shares issued = shares outstanding
    + treasury — so treasury shares were never in this base and subtracting them
    removed a quantity that is not there. That is the design contract too: the
    denominator is outstanding only, with treasury drawn as a separate wedge on
    top of the ring (``docs/proposals/etl/ownership-tier0-cik-history.md``
    §OwnershipPanel; the module docstring's "wrong denominator" ship-blocker).
    That doc calls the wedge "additive" in the RENDERING sense — stacked above
    the ring — which is not a licence to add or subtract it anywhere in the
    arithmetic. The frontend was corrected then; this residual kept the
    mirror-image of the same error.

    Left uncorrected it read as a *negative* residual for any serial repurchaser
    — 9 of 20 sampled large caps, with Coca-Cola, Goldman, JPM, P&G and Exxon
    rendering a public float of exactly ZERO, and the warning bar below blaming
    snapshot lag for it. Goldman carries treasury equal to 199.9% of outstanding,
    which is only possible *because* the base excludes it.

    The raw residual can still go negative — we clamp to 0 and surface
    ``oversubscribed=True`` so the frontend renders a warning bar. With the
    treasury term gone the remaining paths are not arithmetic: 13F short-lending
    double counts (:func:`attribute_overage_to_short_interest`), holdings from
    filers that stopped filing, and Section 16 / 13D-G group attribution (#2226).

    :func:`_compute_concentration` below has always excluded treasury correctly;
    the two now agree."""
    # Memo-overlay slices (funds N-PORT; DEF 14A proxy_disclosure #1659; future
    # ESOP/DRS/short-interest) do NOT contribute to ``sum_known`` — they describe
    # positions already counted via a pie-wedge slice (N-PORT funds are fund-level
    # detail inside the 13F-HR institutional aggregate) or, for DEF 14A, a Rule
    # 13d-3 deemed/overlapping disclosure already counted via 13D/G + 13F + Form 4.
    sum_known = sum(
        (s.total_shares for s in slices if s.denominator_basis == "pie_wedge"),
        Decimal(0),
    )
    raw = outstanding - sum_known
    clamped = raw if raw > 0 else Decimal(0)
    pct = clamped / outstanding if outstanding > 0 else Decimal(0)
    return ResidualBlock(
        shares=clamped,
        pct_outstanding=pct,
        label="Public / unattributed",
        tooltip=_RESIDUAL_TOOLTIP,
        oversubscribed=raw < 0,
    )


def attribute_overage_to_short_interest(
    residual: ResidualBlock,
    *,
    outstanding: Decimal,
    slices: Sequence[OwnershipSlice],
    short_interest: tuple[Decimal, date] | None,
) -> ResidualBlock:
    """Attach :class:`ShortInterestCover` when the pie overage fits inside short
    interest (#2226). Pure; the reader is :func:`_read_short_interest_at`.

    The overage is recomputed from the same pie-wedge sum
    :func:`_compute_residual` used, because the block itself carries only the
    clamped residual. A missing short-interest figure attributes nothing — it is
    not evidence either way."""
    if not residual.oversubscribed or short_interest is None:
        return residual
    sum_known = sum(
        (s.total_shares for s in slices if s.denominator_basis == "pie_wedge"),
        Decimal(0),
    )
    overage = sum_known - outstanding
    si_shares, settlement_date = short_interest
    if overage > si_shares:
        return residual
    return replace(
        residual,
        short_interest_cover=ShortInterestCover(
            short_interest_shares=si_shares,
            settlement_date=settlement_date,
            overage_shares=overage,
        ),
    )


def _read_short_interest_at(
    conn: psycopg.Connection[Any],
    instrument_id: int,
    as_of: date,
) -> tuple[Decimal, date] | None:
    """FINRA short interest at the institutions slice's as-of (#2226).

    Latest settlement ON OR BEFORE ``as_of`` — the short-lending double count lives
    in the 13F positions, which are stocks measured at their period end, so the
    short interest must be the stock open at that date, not today's. Bounded to one
    month back: FINRA Rule 4560 reports short interest as of two settlement dates a
    month, so one month is two reporting cycles and tolerates exactly one missing
    cycle. An older figure describes a different book and attributes nothing."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT current_short_interest, settlement_date
              FROM finra_short_interest_observations
             WHERE instrument_id = %(iid)s
               AND settlement_date <= %(as_of)s
               AND settlement_date > %(as_of)s - INTERVAL '1 month'
             ORDER BY settlement_date DESC
             LIMIT 1
            """,
            {"iid": instrument_id, "as_of": as_of},
        )
        row = cur.fetchone()
    if row is None:
        return None
    return Decimal(row[0]), row[1]


def _compute_concentration(outstanding: Decimal, slices: Sequence[OwnershipSlice]) -> ConcentrationInfo:
    """Float concentration — sum-of-deduped-pie-wedge-slices / outstanding.
    Treasury excluded (the issuer doesn't invest in itself). Memo-overlay
    slices (funds; DEF 14A proxy_disclosure #1659) excluded so the chip counts
    only additive filings (13F + 13D/G + Form 4) and doesn't double-count a
    position surfaced via both a pie wedge and an overlay."""
    sum_known = sum(
        (s.total_shares for s in slices if s.denominator_basis == "pie_wedge"),
        Decimal(0),
    )
    pct = sum_known / outstanding if outstanding > 0 else Decimal(0)
    return ConcentrationInfo(
        pct_outstanding_known=pct,
        info_chip=f"Known filers hold {pct * 100:.2f}% of float.",
    )


_CATEGORY_ORDER: tuple[SliceCategory, ...] = (
    "insiders",
    "blockholders",
    "institutions",
    "etfs",
)


_INSTITUTIONAL_CATEGORIES: frozenset[SliceCategory] = frozenset({"institutions", "etfs"})


def _compute_sanity(slices: Sequence[OwnershipSlice], outstanding: Decimal) -> SanityChecks:
    """Raw plausibility facts over the pie-wedge slices (#1647 part 4).

    Measurements, not pass/fail. Memo-overlay slices are excluded — they are
    already-counted detail. ``outstanding <= 0`` → zeroed pct / False booleans.
    See :class:`SanityChecks`."""
    pie = [s for s in slices if s.denominator_basis == "pie_wedge"]
    max_distinct_quarters = max((s.distinct_quarters for s in pie), default=0)
    if outstanding <= 0:
        return SanityChecks(
            max_distinct_quarters=max_distinct_quarters,
            institutions_pct=Decimal(0),
            institutions_over_100pct=False,
            largest_single_holder_pct=Decimal(0),
            any_pie_slice_over_100pct=False,
        )
    inst_shares = sum(
        (s.total_shares for s in pie if s.category in _INSTITUTIONAL_CATEGORIES),
        Decimal(0),
    )
    institutions_pct = inst_shares / outstanding
    largest_holder_shares = max(
        (h.shares for s in pie for h in s.holders),
        default=Decimal(0),
    )
    largest_single_holder_pct = largest_holder_shares / outstanding
    # Recompute from this function's ``outstanding`` arg (not the slice's
    # precomputed ``pct_outstanding``) so all four facts share one denominator
    # and cannot disagree if a slice were ever built against a different one
    # (Codex ckpt-2). ``outstanding > 0`` guaranteed by the early return above.
    any_pie_slice_over_100pct = any(s.total_shares / outstanding > 1 for s in pie)
    return SanityChecks(
        max_distinct_quarters=max_distinct_quarters,
        institutions_pct=institutions_pct,
        institutions_over_100pct=institutions_pct > 1,
        largest_single_holder_pct=largest_single_holder_pct,
        any_pie_slice_over_100pct=any_pie_slice_over_100pct,
    )


def _compute_coverage(
    slices: Sequence[OwnershipSlice],
    estimates: dict[str, int | None],
) -> CoverageReport:
    """Build per-category coverage + the fold-up banner state.

    The fold uses ``no_data > red > unknown_universe > amber > green``
    where the worst-of across categories wins. ``unknown_universe``
    ranks worse than ``amber`` because a category without an
    estimate is genuinely unknown — Codex v2 review caught the prior
    rule that let one well-seeded category mask blind spots in the
    others.
    """
    by_category = {s.category: s for s in slices}
    cats: dict[str, CategoryCoverage] = {}
    for category in _CATEGORY_ORDER:
        slc = by_category.get(category)
        known = slc.filer_count if slc is not None else 0
        estimate = estimates.get(category)
        pct_universe: Decimal | None = None
        if estimate is not None and estimate > 0:
            pct_universe = Decimal(known) / Decimal(estimate)
        per_state = _per_category_state(known, estimate, pct_universe)
        cats[category] = CategoryCoverage(
            known_filers=known,
            estimated_universe=estimate,
            pct_universe=pct_universe,
            state=per_state,
            # Honest machine flag (#1647): no real universe estimate ⇒ the
            # figure is a floor. A real seeded estimate==0 is NOT an estimate.
            is_estimate=estimate is None,
        )
    fold_state = _worst_of(cats[c].state for c in _CATEGORY_ORDER)
    return CoverageReport(state=fold_state, categories=cats)


def _per_category_state(known: int, estimate: int | None, pct_universe: Decimal | None) -> CoverageState:
    if estimate is None:
        return "unknown_universe"
    # ``estimate=0`` is a real seeded value distinct from NULL — it
    # means "we know the SEC universe for this category on this
    # instrument is empty" (e.g. an issuer with no expected 13F
    # filers). Treat as vacuously green: 0 known of 0 expected =
    # complete coverage. Claude PR review (PR 798) caught the prior
    # collapse to ``unknown_universe`` that lost this distinction.
    if estimate == 0:
        return "green"
    if pct_universe is None:
        return "unknown_universe"
    if pct_universe < Decimal("0.50"):
        return "red"
    if pct_universe < Decimal("0.80"):
        return "amber"
    return "green"


_STATE_RANK: dict[CoverageState, int] = {
    "no_data": 0,
    "red": 1,
    "unknown_universe": 2,
    "amber": 3,
    "green": 4,
}


def _worst_of(states: Iterable[CoverageState]) -> CoverageState:
    """Lower rank = worse. Default green when there are no
    categories (vacuously satisfied) — but the caller never reaches
    this branch with the no_data short-circuit."""
    worst: CoverageState | None = None
    for s in states:
        if worst is None or _STATE_RANK[s] < _STATE_RANK[worst]:
            worst = s
    return worst if worst is not None else "green"


def _banner_for_state(
    state: CoverageState,
    coverage: CoverageReport,
    pct_concentration: Decimal,
) -> BannerCopy:
    if state == "no_data":
        return BannerCopy(
            state="no_data",
            variant="error",
            headline="Cannot compute ownership",
            body=(
                "XBRL shares outstanding not on file. Trigger fundamentals sync, or wait for the next scheduled run."
            ),
        )
    unknown_cats = sorted(cat for cat, cov in coverage.categories.items() if cov.state == "unknown_universe")
    if state == "red":
        worst = _worst_named_category(coverage)
        return BannerCopy(
            state="red",
            variant="error",
            headline="Coverage incomplete",
            body=(
                f"Coverage incomplete in {worst.category} — do not use for "
                f"investment decisions. {worst.known_filers} of "
                f"{worst.estimated_universe} known filers in "
                f"{worst.category}; {len(unknown_cats)} categories without "
                f"an estimate."
            ),
        )
    if state == "unknown_universe":
        return BannerCopy(
            state="unknown_universe",
            variant="warning",
            headline="Coverage estimate not available",
            body=(
                f"Coverage estimate not available for "
                f"{', '.join(unknown_cats) or 'all categories'}. Known "
                f"filings represent {pct_concentration * 100:.2f}% of float. "
                f"Treat as best-effort — the filer universe for these "
                f"categories has not been estimated yet."
            ),
        )
    if state == "amber":
        worst = _worst_named_category(coverage)
        return BannerCopy(
            state="amber",
            variant="warning",
            headline="Limited coverage",
            body=(f"Limited coverage in {worst.category} — verify against SEC EDGAR for major positions."),
        )
    return BannerCopy(
        state="green",
        variant="success",
        headline="Coverage sufficient",
        body="Universe coverage ≥ 80% across all four categories.",
    )


@dataclass(frozen=True)
class _WorstNamed:
    category: str
    known_filers: int
    estimated_universe: int


def _worst_named_category(coverage: CoverageReport) -> _WorstNamed:
    """Pick the category in worst state with non-null estimate. Used
    only when the fold returned red/amber, so at least one such
    category exists by construction.

    Iterates categories in declaration order so two categories tied
    on state pick the first one (deterministic, matches the
    ``_CATEGORY_ORDER`` tuple)."""
    best_rank = max(_STATE_RANK.values()) + 1
    chosen: _WorstNamed | None = None
    for cat_name in _CATEGORY_ORDER:
        cov = coverage.categories.get(cat_name)
        if cov is None or cov.estimated_universe is None:
            continue
        rank = _STATE_RANK[cov.state]
        if rank < best_rank:
            best_rank = rank
            chosen = _WorstNamed(
                category=cat_name,
                known_filers=cov.known_filers,
                estimated_universe=cov.estimated_universe,
            )
    if chosen is None:
        # Defensive fallback — caller only invokes this on red/amber
        # which by construction means at least one named category
        # has a non-null estimate.
        return _WorstNamed(category="unknown", known_filers=0, estimated_universe=0)
    return chosen


# ---------------------------------------------------------------------------
# Inputs: shares_outstanding + treasury
# ---------------------------------------------------------------------------


_STALE_DENOMINATOR_MAX_AGE_DAYS: Final[int] = 548
"""~18 months. A covered issuer's cover-page share count refreshes every
10-Q / 10-K, so 18 months clears even an annual-only filer's
between-filings gap and never false-positives on a normally-ingested
instrument (panel AAPL/GOOG/GME/MSFT/JPM/HD are all < 80 days). A
denominator older than this means we are missing recent filings
(ingest-coverage gap) OR the issuer reports per-share-class counts only
and the newest un-dimensioned row is ancient (the #1581 dual-class trap —
BRK.B's is 2011) — both render nonsense percentages, so honest no_data
wins. Self-healing: a fresh row (< this) restores rendering. Tunable;
fleet blast radius recorded in the PR."""


def _denominator_too_stale(as_of: date | None, today: date) -> bool:
    """Pure staleness policy for the shares-outstanding denominator (#1581).

    ``as_of is None`` → ``False``: denominator absence is the caller's
    separate ``outstanding is None or <= 0`` short-circuit, not this
    guard. A future ``as_of`` (``today - as_of < 0``) is treated as
    not-stale — corrupt-future-``period_end`` handling is out of scope
    here, but pinned by a test so it cannot silently start bypassing the
    guard."""
    if as_of is None:
        return False
    return (today - as_of).days > _STALE_DENOMINATOR_MAX_AGE_DAYS


def _snapshot_today(conn: psycopg.Connection[Any]) -> date:
    """Transaction-stable "today" for the staleness clock.

    ``get_ownership_rollup`` runs inside a REPEATABLE READ snapshot
    (``snapshot_read``). A wall-clock ``datetime.now()`` would let two reads
    over the same snapshot disagree at the exact staleness boundary across a
    UTC-midnight rollover. ``CURRENT_TIMESTAMP`` is ``transaction_timestamp()``
    — fixed for the life of the transaction — so the verdict is consistent
    within the snapshot. ``AT TIME ZONE 'UTC'`` pins it to the UTC calendar
    date, matching the prior ``datetime.now(tz=UTC)`` semantics and the naive
    ``period_end`` dates we compare against."""
    with conn.cursor() as cur:
        cur.execute("SELECT (CURRENT_TIMESTAMP AT TIME ZONE 'UTC')::date")
        row = cur.fetchone()
    assert row is not None  # SELECT of a constant always returns one row
    return row[0]


def _stale_denominator_banner(as_of: date) -> BannerCopy:
    """Honest ``no_data`` banner when a shares-outstanding row exists but
    is too old to use as a denominator (#1581).

    Cause-agnostic by design: the stale row may be the dual-class
    dimension-only trap (BRK.B's newest un-dimensioned count is 2011) OR
    an ingest-coverage gap — both produce nonsense percentages, so the
    copy states only what we know (the figure is stale), never why.
    Unlike the generic ``absent`` copy it does NOT tell the operator to
    trigger a fundamentals sync (which re-fetches the same ancient row for
    the dual-class case). State stays ``no_data``; only the copy differs."""
    as_of_txt = f"{as_of.day} {as_of:%b %Y}"  # en-GB short month, e.g. "29 Apr 2011"
    return BannerCopy(
        state="no_data",
        variant="error",
        headline="Cannot compute ownership",
        body=(
            f"Latest shares-outstanding on file ({as_of_txt}) is too stale to use as a "
            "denominator, so ownership percentages are suppressed rather than computed "
            "against an outdated share count. The breakdown returns once a current figure "
            "is on file."
        ),
    )


def _partial_class_denominator_banner() -> BannerCopy:
    """Honest ``no_data`` banner when the shares-outstanding row on file is fresh
    but does not cover the whole entity (#2232).

    Cause-named, unlike the ``stale_denominator`` copy, because here we DO know
    why: the issuer publishes no cover-page count we can read, and the balance-sheet
    count we fell back to is smaller than a single disclosed holder's position. Like
    #1581 it must NOT tell the operator to trigger a fundamentals sync — re-fetching
    companyfacts returns the same dimension-stripped payload (sec-edgar §7.17), so
    that instruction can never work."""
    return BannerCopy(
        state="no_data",
        variant="error",
        headline="Cannot compute ownership",
        body=(
            "The only shares-outstanding figure on file for this issuer is a "
            "balance-sheet count that does not cover the whole company — a single "
            "disclosed holder already reports more shares than it contains. "
            "Ownership percentages are suppressed rather than computed against a "
            "partial denominator. The breakdown returns once an entity-wide share "
            "count is on file."
        ),
    )


def _superseded_denominator_banner(as_of: date) -> BannerCopy:
    """Honest ``no_data`` banner when a holder's position dated after the share
    count is larger than the whole count (#2232).

    Names what we know — the count's date and that a later position exceeds it —
    and not which of the two causes it is (shares issued since, or a mis-tagged
    count), because the data cannot tell them apart. No fundamentals-sync advice:
    the re-fetch returns the same count until the issuer files a newer one."""
    as_of_txt = f"{as_of.day} {as_of:%b %Y}"
    return BannerCopy(
        state="no_data",
        variant="error",
        headline="Cannot compute ownership",
        body=(
            f"Since {as_of_txt}, a holder has reported owning more shares than the "
            f"shares-outstanding figure dated {as_of_txt} contains, so that figure no "
            "longer describes the company: shares were issued since, or the count "
            "was filed wrongly. Ownership percentages are suppressed rather than "
            "computed against it. The breakdown returns once the issuer files a newer "
            "share count."
        ),
    )


def _read_has_dei_cover_share_count(conn: psycopg.Connection[Any], instrument_id: int) -> bool:
    """Does this issuer have ANY cover-page ``dei:EntityCommonStockSharesOutstanding``
    fact on file (#2232)?

    Source rule: that element is a REQUIRED cover-page disclosure on Form 10-K /
    10-Q / 20-F — "the number of shares outstanding of each of the registrant's
    classes of common stock, as of the latest practicable date". So its total
    absence from ``financial_facts_raw`` is not "the issuer didn't say"; per
    sec-edgar §7.17 it means every cover value carried a
    ``us-gaap:StatementClassOfStockAxis`` member and companyfacts stripped it —
    i.e. the issuer is MULTI-CLASS and the undimensioned
    ``us-gaap:CommonStockSharesOutstanding`` we fell back to has unknown scope.

    Verified live 2026-08-08 against ``data.sec.gov/api/xbrl/companyconcept`` for
    AEVEX (CIK 0002096300), SOLV Energy (0002065636), Galaxy Digital (0001859392)
    and HMH Holding (0002021880) — HTTP 404 on the ``dei`` concept for all four,
    while AEVEX's rendered 10-Q cover reports Class A 50,744,176 + Class B
    63,297,524 against the 1,000-share undimensioned parenthetical we store.

    Deliberately NOT keyed on the winning row's taxonomy: an instrument whose
    LATEST period happens to come from us-gaap while a dei fact exists at an
    earlier period is a different (single-class, stale-cover) case, and the §7.17
    argument does not hold for it."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT EXISTS (
                SELECT 1
                FROM financial_facts_raw
                WHERE instrument_id = %(iid)s
                  AND taxonomy = 'dei'
                  AND concept = 'EntityCommonStockSharesOutstanding'
                  AND unit = 'shares'
                  AND val IS NOT NULL
            )
            """,
            {"iid": instrument_id},
        )
        row = cur.fetchone()
    assert row is not None  # SELECT EXISTS always returns one row
    return bool(row[0])


def count_additive_institutional_holders(slices: Sequence[OwnershipSlice]) -> int:
    """How many distinct 13F managers hold at least one WHOLE share (#2232 arm 3)?

    Arm 3's pigeonhole needs each counted holder to occupy a share no other counted
    holder occupies. That is a property of the SOURCE, not of holders in general,
    and exactly one of our channels has it:

    * **13F — yes.** Form 13F is additive across filers by design. Special
      Instruction 5 sends a manager whose holdings another reports to a 13F-NT
      (5a) or to a COMBINATION report covering only its own disjoint subset (5c),
      and Column 7 lists only the managers *"on whose behalf this Form 13F report
      is being filed"* — the source rule #2226 established when it ruled
      cross-filer double counting out as an explanation for the oversubscription
      cohort. Column 5 reports a whole number of shares.
    * **Section 16 and 13D/G — no, on BOTH counts.** Rule 13d-5(b)(1) deems every
      member of a group to own all securities held by the group, so N distinct
      reporting persons legitimately restate ONE block (that is #2230's entire
      mechanism). And Form 4 holdings are genuinely fractional — full population
      2026-08-20, ``ownership_insiders_current`` holds **13,017 of 170,941** rows
      with a fractional share count, the smallest positive being **0.0015**. Both
      break the pigeonhole, so neither channel is counted. Caught by the Codex
      checkpoint-2 pass on the first version of this guard, which counted all three.

    ``shares >= 1`` rather than ``> 0`` makes the whole-share premise hold BY
    CONSTRUCTION instead of by today's data (the institutions table currently has 0
    fractional rows and a minimum positive of exactly 1). :func:`_build_slice`
    already drops zero-and-negative holders (#1916 Finding A); this is the stricter
    bound the argument actually needs.

    Two upstream passes make the count conservative in the safe direction:
    :func:`_reconcile_institutional_families` has already collapsed each curated
    manager family to ONE holder (I16), and :func:`_reconcile_owner_once` classifies
    a filer that ALSO files Section 16 into ``insiders`` instead — so this
    undercounts 13F managers rather than over-counting them."""
    return sum(
        1
        for s in slices
        if s.denominator_basis == "pie_wedge" and s.category in _INSTITUTIONAL_CATEGORIES
        for h in s.holders
        if h.shares >= 1
    )


def denominator_is_partial_class(
    *,
    has_dei_cover_share_count: bool,
    largest_single_holder_pct: Decimal,
    per_class_denominator_applied: bool,
    additive_institutional_holders: int,
    outstanding: Decimal,
) -> bool:
    """Pure fail-closed policy: is the operative denominator provably NOT the whole
    entity's share count (#2232)? Table-tested without a DB.

    Every condition is an impossibility argument, not a threshold — the issue's own
    worked examples (``PKG`` 1,001x correction vs ``AVAL`` 1.08e9x error) show that
    magnitude cannot separate a bad denominator from a real reverse split, and the
    previous attempt's cross-check was ``unavailable`` for 24 of the 47 instruments
    in the cohort because those issuers file only ONE shares concept.

    **Scope arm** (both required), for a denominator of unknown scope:

      1. **No cover-page count exists** — see :func:`_read_has_dei_cover_share_count`.
         Establishes that the figure we are dividing by is a balance-sheet
         parenthetical of unknown scope, not the entity-wide cover disclosure.
      2. **Holdings-plausibility** — a single reconciled pie-wedge holder reports
         more shares than the denominator contains. Impossible under Rule 13d-3 /
         Section 16 for one beneficial owner of one class, so either the
         denominator is partial or the numerator is unadjusted; the percentage is
         unpublishable either way (#1662: fail closed, never publish the
         structurally-wrong product).

    **Pigeonhole arm** (sufficient on its own), for a denominator that IS the
    cover-page count and is nonetheless wrong:

      3. **More 13F managers than shares.** Each counted manager holds at least one
         whole share that no other counted manager holds — see
         :func:`count_additive_institutional_holders` for why that is true of 13F
         and false of Section 16 / 13D-G — so a share count below the NUMBER of
         them cannot be the whole company's. This reaches what arm 1 cannot: a
         cover-page value that EXISTS and is wrong. ``AVAL``'s FY2025 20-F reports
         ``7``, and SEC's own R1 rendering of ``0001104659-26-044493`` shows the
         same ``7`` undimensioned — so it is the issuer's tag, not a §7.17
         stripping artefact — while the SAME filing's equity note (``R297``) reports
         23,743,475,754 shares outstanding and 88 managers file against it.

         Arm 3 is a COUNT test, and that is the whole point: the three open
         numerator defects (#2229 staleness, #2230 deemed attribution, #2231
         unadjusted pre-split numerators) all inflate share AMOUNTS while leaving
         the manager COUNT at its true value, so none of them can produce this.
         Nor is it the falsified magnitude cut — the floor is per-instrument and
         supplied by an independent observation (how many managers filed at all),
         never chosen. Measured on the full population 2026-08-20 it fires on 3 of
         4,451 live denominators (``AVAL`` 88/7, ``GLXY`` 493/100, ``MWH``
         199/100, the last two already suppressed by arm 1); the closest non-firing
         instrument arm 1 does not already take is ``NVR`` at
         ``managers / shares = 0.000398``.

         ⚠ It does NOT reach every known bad denominator, and the gap is named
         rather than papered over: ``HQ`` (cover, balance-sheet issued and
         balance-sheet outstanding all report ``1`` for a predecessor entity) has
         ZERO 13F managers — its nine disclosed holders are all Section 16 / 13D-G,
         the channels this arm must exclude. Reproduce with
         ``scripts/audit_2232_denominator_residual.py``.

    Arm 1+2 is :func:`_should_use_class_denominator` condition 3 — already worded in
    this file as "no resolved pie-wedge holder owns more shares than exist in the
    class (catches a mis-mapped too-small denominator, the %-inflating direction)"
    — applied to the denominator the rollup ACTUALLY divides by, instead of only to
    the FSDS per-class swap it was written for.

    ``per_class_denominator_applied`` short-circuits the SCOPE arm to ``False``:
    that swap already ran this exact plausibility guard against the class count
    before taking it, so a verified per-class denominator is never the partial one.
    It deliberately does NOT short-circuit the pigeonhole arm — the swap's guard is
    a magnitude test and never ran a count test, so the claim behind the
    short-circuit is not available here."""
    # ``Decimal(...)`` on an int is exact, so this is a readability choice rather than a
    # correctness one — but the comparison decides a fail-closed guard, and a reader
    # should not have to reason about mixed-type ordering to trust it (review NITPICK).
    if Decimal(additive_institutional_holders) > outstanding:
        return True
    if per_class_denominator_applied:
        return False
    return not has_dei_cover_share_count and largest_single_holder_pct > 1


# Channels whose figure counts shares the holder actually holds on its own date: a
# 13F Column 5 position and a Form 3/4 Table I balance. 13D/G is NOT one — its
# aggregate amount includes shares the holder only has the right to acquire within
# 60 days (Rule 13d-3(d)(1)), which can exceed the shares outstanding for real; DEF
# 14A rows are non-additive restatements and never reach a pie wedge.
_HELD_SHARES_SOURCES: Final[frozenset[SourceTag]] = frozenset({"13f", "form4", "form3"})


def denominator_superseded_by_later_holding(
    slices: Sequence[OwnershipSlice],
    *,
    denominator_as_of: date | None,
    outstanding: Decimal,
) -> bool:
    """Pure fail-closed policy: does a position dated AFTER the share count hold
    more shares than the whole count (#2232)? Table-tested without a DB.

    Nobody can hold more shares than exist on the day they hold them. So a held-
    shares position (see ``_HELD_SHARES_SOURCES``) dated strictly after the count,
    and larger than it, proves the count no longer describes the company: shares
    were issued since (a listing or merger) or the issuer tagged the count wrongly.
    The percentage is unpublishable either way (#1662: fail closed).

    This reaches the residual :func:`denominator_is_partial_class` names and
    cannot touch — a cover-page count that EXISTS on an issuer with no 13F
    managers. Measured on dev 2026-11-30 that is ``HQ`` (cover count 1 for the
    pre-listing holdco at 2025-12-31; Form 4s from March 2026 hold 19,744,585) and
    ``LBGJ`` (an undimensioned count of 1 at 2026-03-27 inside a reorganisation; a
    later Form 4 lot holds 73,788). Reproduce with
    ``scripts/audit_2232_denominator_residual.py``.

    It also fires on counts that are real but out of date, which is the point: on
    the same day, running the real rollup over the 2,005 instruments where any
    holder or the 13F total exceeds the count, it suppressed 15 and moved nothing
    else. Besides HQ and LBGJ they are mergers and listings that issued shares
    after the count (FUBO 343M then Hulu's 948M; MCHB; TORO) and wrong counts (GENI
    reports 10,000,000).

    It is an ORDER test, not a magnitude cut, and the order is what keeps the open
    numerator tickets visible: #2229's stale 13F and #2231's unadjusted pre-split
    balance are positions dated BEFORE the count they are divided by, and a
    same-date over-100% holder is left to the partial-class guard. An undated
    position or an undated count proves nothing and never fires.

    A holder collapsed from Section 16 lots is read lot by lot: each lot is one
    filing's held balance on its own date, while the holder carries only the
    winning lot's date. ``LBGJ`` needs this — Huang Feng's Form 3 (2026-03-18)
    predates the count, his later Form 4 lot of 73,788 (2026-08-17) does not."""
    if denominator_as_of is None:
        return False
    for s in slices:
        if s.denominator_basis != "pie_wedge":
            continue
        for h in s.holders:
            positions = [(lot.source, lot.as_of_date, lot.shares) for lot in h.lots] or [
                (h.winning_source, h.as_of_date, h.shares)
            ]
            for source, as_of, shares in positions:
                if (
                    source in _HELD_SHARES_SOURCES
                    and as_of is not None
                    and as_of > denominator_as_of
                    and shares > outstanding
                ):
                    return True
    return False


def _read_shares_outstanding(
    conn: psycopg.Connection[Any], instrument_id: int
) -> tuple[Decimal | None, date | None, SharesOutstandingSource]:
    """Latest XBRL DEI / us-gaap shares-outstanding figure with full
    provenance.

    The view ``instrument_share_count_latest`` (migration 052) gives
    the canonical latest value + DEI/us-gaap source taxonomy + period
    end. Batch 3 of #788 (#792) extends the payload with the source
    accession + form_type by re-querying ``financial_facts_raw`` for
    the row that produced the value. The view does the
    DEI > us-gaap precedence work; this function just enriches.
    """
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            """
            SELECT latest_shares, as_of_date, source_taxonomy
            FROM instrument_share_count_latest
            WHERE instrument_id = %s
            """,
            (instrument_id,),
        )
        row = cur.fetchone()
    if row is None or row.get("latest_shares") is None:
        return None, None, SharesOutstandingSource(None, None, None, None)
    taxonomy = str(row["source_taxonomy"])
    concept = "EntityCommonStockSharesOutstanding" if taxonomy == "dei" else "CommonStockSharesOutstanding"
    as_of_date = row.get("as_of_date")
    # Pull the producing accession + form_type from
    # ``financial_facts_raw``. The view DISTINCT-ON's by
    # ``filed_date DESC, accession_number DESC``, so we pick the same
    # row by mirroring that ORDER BY here. The concept-name selection
    # is keyed by the view's ``source_taxonomy`` output.
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            """
            SELECT accession_number, form_type, filed_date
            FROM financial_facts_raw
            WHERE instrument_id = %s
              AND concept = %s
              AND period_end = %s
            ORDER BY filed_date DESC, accession_number DESC
            LIMIT 1
            """,
            (instrument_id, concept, as_of_date),
        )
        prov_row = cur.fetchone()
    accession = str(prov_row["accession_number"]) if prov_row is not None else None
    return (
        Decimal(row["latest_shares"]),  # type: ignore[arg-type]
        as_of_date,  # type: ignore[arg-type]
        SharesOutstandingSource(
            accession_number=accession,
            concept=concept,
            form_type=(str(prov_row["form_type"]) if prov_row is not None else None),
            # Backend computes the archive URL once so the frontend can't
            # roll its own with the wrong EDGAR endpoint shape. Claude PR
            # 800 review caught the prior frontend ``filenum=`` URL —
            # ``filenum`` expects a SEC file number (e.g. 001-12345),
            # not an accession.
            edgar_url=edgar_archive_url(accession),
        ),
    )


def _dual_class_note(symbols: tuple[str, ...]) -> str:
    """Server-owned copy for the multi-class denominator caveat (#1646). Single
    source — the FE renders this verbatim, never re-derives the copy."""
    joined = ", ".join(symbols)
    return (
        f"Percentages use the issuer's combined all-class share count — "
        f"{joined} are separate share classes filed under one SEC CIK. The "
        f"per-class share count is not yet available, so each figure is a "
        f"combined-basis lower bound; true per-class concentration is higher."
    )


@dataclass(frozen=True)
class _ClassShareRow:
    """One ``instrument_class_shares_outstanding`` row (latest period for the
    instrument). Carries the FSDS provenance the read-path needs to synthesize a
    :class:`SharesOutstandingSource` and a :class:`PerClassDenominator`."""

    shares: Decimal
    period_end: date
    class_member: str
    source_cik: str
    source_adsh: str
    source_form_type: str
    source_fsds_qtr: str


def _read_class_shares_outstanding(conn: psycopg.Connection[Any], instrument_id: int) -> _ClassShareRow | None:
    """Latest verified per-class share count for this instrument (FSDS, sql/200),
    or None when no per-class row exists. The read-path applies it only behind the
    fail-closed guards in :func:`get_ownership_rollup`."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT shares, period_end, class_member, source_cik, source_adsh,
                   source_form_type, source_fsds_qtr
            FROM instrument_class_shares_outstanding
            WHERE instrument_id = %s
            ORDER BY period_end DESC
            LIMIT 1
            """,
            (instrument_id,),
        )
        row = cur.fetchone()
    if row is None:
        return None
    return _ClassShareRow(
        shares=Decimal(row[0]),
        period_end=row[1],
        class_member=str(row[2]),
        source_cik=str(row[3]),
        source_adsh=str(row[4]),
        source_form_type=str(row[5]),
        source_fsds_qtr=str(row[6]),
    )


def class_shares_usable(
    *,
    class_shares: Decimal,
    class_period_end: date,
    combined_shares: Decimal,
    today: date,
) -> bool:
    """Freshness + structural gate on a verified FSDS per-class share count, shared
    by the ownership per-class denominator (:func:`_should_use_class_denominator`)
    and the per-class total-company market-cap path
    (``xbrl_derived_stats.compute_total_company_market_cap``, #1662). Single source
    of truth for the policy so the two consumers can never drift. Pure — table-tested
    without a DB.

      1. **Freshness coherence** — the per-class period clears the same staleness
         bound the combined denominator must clear (#1581
         ``_STALE_DENOMINATOR_MAX_AGE_DAYS`` = 548 days). Never multiply/divide a
         fresh figure by a STALE class count, but don't demand exact period-equality
         with the combined as_of — companyfacts (combined) updates a quarter ahead of
         DERA FSDS (per-class), so an equality gate would make the path essentially
         never fire. Bounding the per-class period by the repo's own settled
         denominator-freshness window is the principled middle (shares-outstanding
         drifts < a few % over that window).
      2. **Structural subset** — ``0 < class < combined``. A class is a strict subset
         of the combined all-class total when ≥2 classes exist; rejects a
         stale/garbage row ≥ combined."""
    return not _denominator_too_stale(class_period_end, today) and Decimal(0) < class_shares < combined_shares


def _should_use_class_denominator(
    *,
    class_shares: Decimal,
    class_period_end: date,
    combined_shares: Decimal,
    today: date,
    max_pie_holder_shares: Decimal,
) -> bool:
    """Fail-closed gate for swapping the combined denominator to a verified FSDS
    per-class count (#788). ALL must hold; any miss keeps the combined denominator
    + the #1646 caveat. Pure so the policy is table-tested without a DB.

    KEEP IN SYNC: ``docs/specs/etl/2026-06-17-per-class-shares-denominator.md`` §7
    step 5 describes these guards verbatim. If this signature or any condition
    changes, update that spec section in the SAME change (a v1 strict-equality
    coherence guard was relaxed here but the spec lagged → review BLOCKING; see
    review-prevention-log "Relaxing a guard mid-PR").

    Conditions 1–2 (freshness + structural subset) are :func:`class_shares_usable`;
    this adds:

      3. **Holdings-plausibility** — no resolved pie-wedge holder owns more shares
         than exist in the class (catches a mis-mapped too-small denominator, the
         %-inflating direction). Ownership-specific — the market-cap path has no pie
         holder, which is why this predicate is NOT in the shared
         :func:`class_shares_usable`."""
    return (
        class_shares_usable(
            class_shares=class_shares,
            class_period_end=class_period_end,
            combined_shares=combined_shares,
            today=today,
        )
        and max_pie_holder_shares <= class_shares
    )


def _humanize_class_member(class_member: str) -> str:
    """FSDS ``ClassOfStock`` localname → human label for user-facing copy. The
    localnames are XBRL technical strings (``CommonClassA``, ``CapitalClassC``,
    ``HeicoCommonStock``) — never render them verbatim (review WARNING). Maps the
    standard ``(Common|Capital|Preferred)Class<X>`` shape to ``Class X``; an
    issuer-specific localname (e.g. ``HeicoCommonStock``) falls back to a
    space-separated form (``Heico Common Stock``)."""
    m = re.fullmatch(r"(?:Common|Capital|Preferred)Class([A-Z])", class_member)
    if m is not None:
        return f"Class {m.group(1)}"
    # Fallback: split the CamelCase localname into spaced words.
    return re.sub(r"(?<=[a-z])(?=[A-Z])", " ", class_member)


def _per_class_note(symbol: str, class_member: str, per_class_shares: Decimal) -> str:
    """Server-owned copy for the per-class denominator info callout (#788). Single
    source — the FE renders this verbatim, never re-derives the copy. Names the
    instrument by its ``symbol`` + a humanized class label, never the raw FSDS
    localname (review WARNING)."""
    millions = per_class_shares / Decimal(1_000_000)
    return (
        f"Percentages use the verified per-class share count for {symbol} "
        f"({_humanize_class_member(class_member)}; {millions:,.0f}M shares), not "
        f"the issuer's combined all-class count — so each figure is per-class-true."
    )


def _detect_dual_class_denominator(
    conn: psycopg.Connection[Any], instrument_id: int, *, denominator_concept: str | None
) -> DualClassDenominator | None:
    """Detect that this instrument is one traded class of a multi-class issuer
    (GOOG/GOOGL, HEI/HEI.A, METC/METCB) whose classes share one SEC CIK and whose
    rollup denominator is therefore the combined all-class count (#1646).

    Three complementary gates, ALL required — empirically zero false positives
    across the dev universe (fires on exactly GOOG/GOOGL, HEI/HEI.A, METC/METCB):

    1. **Denominator is the combined us-gaap count** (``denominator_concept ==
       'CommonStockSharesOutstanding'``). This is the multi-class fingerprint: a
       true multi-class issuer reports every per-class
       ``dei:EntityCommonStockSharesOutstanding`` cover value with a
       ``StatementClassOfStockAxis`` member, which the SEC companyfacts API strips,
       so the ``instrument_share_count_latest`` view falls back to the combined
       us-gaap ``CommonStockSharesOutstanding``. A ``dei`` denominator means one
       non-dimensional cover value was reported — a single-class issuer, an
       ETF/ETN trust, or a same-security ``.US`` dual-listing — none of which are
       understated. Excludes every false positive (ProShares ETFs, iPath ETNs,
       ``.US`` listing dups) by construction.
    2. **≥2 tradable instruments share the CIK as their PRIMARY mapping** — the
       multi-class structure exists in the live universe (data-engineer §Q15 /
       settled fan-out rule: two instruments on one SEC CIK are share classes).
       Restricting to ``is_primary`` CIK rows + ``is_tradable`` instruments stops a
       stale/historical CIK mapping or a delisted instrument from manufacturing a
       spurious sibling (Codex #1646 MED).
    3. **≥2 of those siblings each carry a CUSIP, across ≥2 distinct CUSIP values**
       — the siblings are genuinely different securities, not a same-security
       ``.US`` listing dup (which shares or lacks a CUSIP). Counting distinct
       *instruments-with-a-CUSIP* (not just distinct CUSIP values) stops one
       instrument's two historical CUSIPs from passing the gate against a
       CUSIP-less sibling (Codex #1646 LOW). Self-healing: an issuer with only one
       class's CUSIP ingested (Brown-Forman BF.A/BF-B today) starts firing once the
       second class's CUSIP lands.

    The precise per-class denominator rides on #1590 (DERA FSDS ``num.tsv``
    ``segments`` column); when that lands, this detector is superseded by a
    per-class lookup. Limitation: a multi-class issuer with only ONE class in the
    universe (BRK.B alone — BRK.A not ingested) cannot be caught by the sibling
    test, so its combined-basis figures stay silently understated until #1590."""
    # Gate 1: only the combined us-gaap denominator is class-blind.
    if denominator_concept != "CommonStockSharesOutstanding":
        return None
    with conn.cursor() as cur:
        # Canonical primary CIK for this instrument (§12.A canonical pick).
        cur.execute(
            """
            SELECT identifier_value
            FROM external_identifiers
            WHERE provider = 'sec' AND identifier_type = 'cik'
              AND instrument_id = %s
            ORDER BY is_primary DESC, external_identifier_id ASC
            LIMIT 1
            """,
            (instrument_id,),
        )
        row = cur.fetchone()
        if row is None:
            return None
        cik = str(row[0])
        # Gate 2: tradable share-class siblings for which this CIK is their PRIMARY
        # mapping (incl. self). is_primary + is_tradable exclude a historical CIK
        # mapping or a delisted instrument from manufacturing a spurious sibling.
        cur.execute(
            """
            SELECT DISTINCT i.symbol
            FROM external_identifiers ei
            JOIN instruments i ON i.instrument_id = ei.instrument_id
            WHERE ei.provider = 'sec' AND ei.identifier_type = 'cik'
              AND ei.identifier_value = %s
              AND ei.is_primary = TRUE
              AND i.is_tradable = TRUE
            ORDER BY i.symbol
            """,
            (cik,),
        )
        symbols = tuple(str(r[0]) for r in cur.fetchall())
        if len(symbols) < 2:
            return None
        # Gate 3: ≥2 of those siblings each carry a CUSIP, across ≥2 distinct CUSIP
        # values — genuinely separate securities, not a same-security listing dup
        # and not one instrument's two historical CUSIPs standing in for a sibling.
        cur.execute(
            """
            SELECT COUNT(DISTINCT cu.instrument_id), COUNT(DISTINCT cu.identifier_value)
            FROM external_identifiers cu
            WHERE cu.provider IN ('sec', 'openfigi')
              AND cu.identifier_type = 'cusip'
              AND cu.instrument_id IN (
                  SELECT ei.instrument_id
                  FROM external_identifiers ei
                  JOIN instruments i ON i.instrument_id = ei.instrument_id
                  WHERE ei.provider = 'sec' AND ei.identifier_type = 'cik'
                    AND ei.identifier_value = %s
                    AND ei.is_primary = TRUE
                    AND i.is_tradable = TRUE
              )
            """,
            (cik,),
        )
        cusip_row = cur.fetchone()
        n_instruments_with_cusip = int(cusip_row[0])  # type: ignore[index]
        n_distinct_cusips = int(cusip_row[1])  # type: ignore[index]
    if n_instruments_with_cusip < 2 or n_distinct_cusips < 2:
        return None
    return DualClassDenominator(cik=cik, sibling_symbols=symbols, note=_dual_class_note(symbols))


# --- Denominator cross-check (#1647 part 5) -------------------------------------
# Single-class band on |pct_diff| between the two independent SEC concepts. 2% clears
# the inherent cover-page-vs-balance-sheet date skew (panel: AAPL 0.13%, JPM 0.62%);
# >5% is a real concern (the #1646 class: a 2x denominator error = 100%). Between =
# informative "minor_skew", not alarming (Codex ckpt-1 MED — 5%-agree was too loose).
_DENOM_CROSS_AGREE_TOL: Final[Decimal] = Decimal("0.02")
_DENOM_CROSS_DIVERGE_TOL: Final[Decimal] = Decimal("0.05")

# The two SEC shares-outstanding concepts the rollup uses as a denominator, each
# mapped to the OTHER (taxonomy, concept) for the independent tie-out.
_OPPOSITE_SHARES_CONCEPT: Final[dict[str, tuple[str, str]]] = {
    "CommonStockSharesOutstanding": ("dei", "EntityCommonStockSharesOutstanding"),
    "EntityCommonStockSharesOutstanding": ("us-gaap", "CommonStockSharesOutstanding"),
}


def _qualified_shares_concept(concept: str) -> str:
    """Prefix the bare concept name (as carried on ``SharesOutstandingSource``) with its
    taxonomy for the cross-check provenance field."""
    taxonomy = "dei" if concept == "EntityCommonStockSharesOutstanding" else "us-gaap"
    return f"{taxonomy}:{concept}"


def _humanize_shares_concept(concept: str) -> str:
    """Friendly label for the FE provenance caption."""
    if "EntityCommonStock" in concept:
        return "the SEC cover-page share count"
    if "CommonStockSharesOutstanding" in concept:
        return "the SEC balance-sheet share count"
    return concept


def _cross_check_note(
    method: str,
    status: str,
    pct_diff: Decimal,
    comparison_concept: str,
) -> str:
    """Server-owned copy for the FE provenance caption (single source)."""
    signed = f"{pct_diff * 100:+.2f}%"
    if method == "independent_concept":
        ref = _humanize_shares_concept(comparison_concept)
        if status == "agrees":
            return (
                f"Share-count denominator independently reconciled to {ref} (agrees within {abs(pct_diff) * 100:.2f}%)."
            )
        if status == "minor_skew":
            return (
                f"Denominator differs {signed} from {ref} — a cover-page vs "
                f"balance-sheet date skew, not a material disagreement."
            )
        return f"Denominator diverges {signed} from {ref} — the share-count figure is suspect."
    # per_class_subset_bound
    if status == "plausible":
        return (
            f"Resolved per-class share counts are a valid subset of the combined all-class total "
            f"({signed}); the untraded-class remainder is not independently verifiable."
        )
    return (
        "Resolved per-class share counts EXCEED the combined all-class total — "
        "an FSDS resolution error; per-class denominator is suspect."
    )


def _classify_cross_check(
    *,
    method: Literal["independent_concept", "per_class_subset_bound"],
    primary_value: Decimal | None,
    primary_concept: str,
    primary_as_of: date | None,
    comparison_value: Decimal | None,
    comparison_concept: str,
    comparison_as_of: date | None,
) -> DenominatorCrossCheck:
    """PURE (no DB) — given the two figures + method, compute the cross-check facts +
    status. Table-tested. Any missing / non-positive figure → ``unavailable`` (never
    divides; Codex ckpt-1 MED)."""
    if primary_value is None or primary_value <= 0 or comparison_value is None or comparison_value <= 0:
        return DenominatorCrossCheck.unavailable()
    pct_diff = (primary_value - comparison_value) / comparison_value
    as_of_delta = (
        abs((primary_as_of - comparison_as_of).days)
        if primary_as_of is not None and comparison_as_of is not None
        else None
    )
    status: Literal["agrees", "minor_skew", "diverges", "plausible"]
    if method == "independent_concept":
        magnitude = abs(pct_diff)
        if magnitude <= _DENOM_CROSS_AGREE_TOL:
            status = "agrees"
        elif magnitude <= _DENOM_CROSS_DIVERGE_TOL:
            status = "minor_skew"
        else:
            status = "diverges"
    else:
        # Dual-class subset bound: only the IMPOSSIBLE (traded classes exceed the
        # all-class total) diverges. The untraded-class remainder (Class B, no
        # instruments row) is unverifiable, so a valid subset is "plausible" — NO
        # arbitrary floor (Codex ckpt-1 BLOCKER: a material founder class / 49-51
        # split would falsely diverge; a wrong map at 55% would falsely agree).
        status = "diverges" if primary_value > comparison_value else "plausible"
    return DenominatorCrossCheck(
        method=method,
        primary_value=primary_value,
        primary_concept=primary_concept,
        comparison_value=comparison_value,
        comparison_concept=comparison_concept,
        primary_as_of=primary_as_of,
        comparison_as_of=comparison_as_of,
        as_of_delta_days=as_of_delta,
        pct_diff=pct_diff,
        status=status,
        note=_cross_check_note(method, status, pct_diff, comparison_concept),
    )


def _read_shares_outstanding_near(
    conn: psycopg.Connection[Any],
    instrument_id: int,
    *,
    taxonomy: str,
    concept: str,
    near_period: date,
) -> tuple[Decimal, date] | None:
    """The ``financial_facts_raw`` shares row for (instrument, taxonomy, concept) whose
    ``period_end`` is NEAREST ``near_period`` — an exact same-period row sorts first at
    delta 0 (Codex ckpt-1 HIGH: nearest, NOT latest, so we never compare different
    instants). ``None`` when the concept is not on file for this instrument."""
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            """
            SELECT val, period_end
            FROM financial_facts_raw
            WHERE instrument_id = %(iid)s
              AND taxonomy = %(tax)s
              AND concept = %(concept)s
              AND unit = 'shares'
              AND val IS NOT NULL
            ORDER BY ABS(period_end - %(near)s::date) ASC, filed_date DESC
            LIMIT 1
            """,
            {"iid": instrument_id, "tax": taxonomy, "concept": concept, "near": near_period},
        )
        row = cur.fetchone()
    if row is None or row.get("val") is None:
        return None
    return Decimal(row["val"]), row["period_end"]  # type: ignore[arg-type]


def _sum_sibling_class_shares(conn: psycopg.Connection[Any], source_cik: str, period_end: date) -> Decimal | None:
    """Σ of the per-class FSDS share count across every traded sibling sharing this
    issuer CIK, AT a single ``period_end`` (the dual-class subset-bound primary).

    Filtering to one instant is load-bearing: the sum is labelled with this
    ``period_end`` and compared to the combined us-gaap count at the same instant, so a
    sibling whose latest FSDS row is an OLDER quarter must not be mixed in at a stale
    figure (Codex ckpt-2 MED). The FSDS table PK is ``(instrument_id, period_end)`` so
    one row per sibling at this period — no DISTINCT ON needed. A sibling absent at this
    period simply drops out (the bound is over the classes we have at this instant).
    ``None`` when no rows / non-positive."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT COALESCE(SUM(shares), 0)
            FROM instrument_class_shares_outstanding
            WHERE source_cik = %(cik)s AND period_end = %(pe)s
            """,
            {"cik": source_cik, "pe": period_end},
        )
        row = cur.fetchone()
    if row is None or row[0] is None:
        return None
    total = Decimal(row[0])
    return total if total > 0 else None


def _cross_validate_denominator(
    conn: psycopg.Connection[Any],
    instrument_id: int,
    *,
    effective_outstanding: Decimal | None,
    effective_as_of: date | None,
    effective_concept: str | None,
    per_class_denominator: PerClassDenominator | None,
) -> DenominatorCrossCheck:
    """Independent tie-out of the operative denominator (#1647 part 5). Reads the
    comparison figure(s) from the snapshot connection, then defers to the pure
    :func:`_classify_cross_check`. See :class:`DenominatorCrossCheck`."""
    if per_class_denominator is not None:
        # Dual-class: Σ resolved sibling per-class FSDS counts vs the combined all-class
        # us-gaap count at the SAME FSDS balance-sheet instant (exact-period match sorts
        # first; nearest fallback exposes the gap via as_of_delta_days).
        sibling_sum = _sum_sibling_class_shares(conn, per_class_denominator.cik, per_class_denominator.period_end)
        combined = _read_shares_outstanding_near(
            conn,
            instrument_id,
            taxonomy="us-gaap",
            concept="CommonStockSharesOutstanding",
            near_period=per_class_denominator.period_end,
        )
        if combined is None:
            return DenominatorCrossCheck.unavailable()
        combined_val, combined_as_of = combined
        return _classify_cross_check(
            method="per_class_subset_bound",
            primary_value=sibling_sum,
            primary_concept="sum of resolved per-class FSDS counts (sibling instruments)",
            primary_as_of=per_class_denominator.period_end,
            comparison_value=combined_val,
            comparison_concept="us-gaap:CommonStockSharesOutstanding (combined all-class)",
            comparison_as_of=combined_as_of,
        )
    # Single-class: the OTHER SEC shares concept, nearest the primary's period.
    if effective_outstanding is None or effective_outstanding <= 0 or effective_concept is None:
        return DenominatorCrossCheck.unavailable()
    opposite = _OPPOSITE_SHARES_CONCEPT.get(effective_concept)
    if opposite is None or effective_as_of is None:
        return DenominatorCrossCheck.unavailable()
    cmp_taxonomy, cmp_concept = opposite
    comparison = _read_shares_outstanding_near(
        conn,
        instrument_id,
        taxonomy=cmp_taxonomy,
        concept=cmp_concept,
        near_period=effective_as_of,
    )
    if comparison is None:
        return DenominatorCrossCheck.unavailable()
    cmp_val, cmp_as_of = comparison
    return _classify_cross_check(
        method="independent_concept",
        primary_value=effective_outstanding,
        primary_concept=_qualified_shares_concept(effective_concept),
        primary_as_of=effective_as_of,
        comparison_value=cmp_val,
        comparison_concept=f"{cmp_taxonomy}:{cmp_concept}",
        comparison_as_of=cmp_as_of,
    )


def _read_universe_estimates(conn: psycopg.Connection[Any], instrument_id: int) -> dict[str, int | None]:
    """Per-category universe estimates — INTENTIONALLY all-NULL.

    #790 (disposed 2026-06-17, committee verdict): do NOT revive a universe
    denominator here. A filer-count ``coverage_ratio`` is the WRONG metric — our
    internal DERA universe is known by construction (ratio ≈ 1), and an external
    SEC full-text-search count is size-correlated (+0.55) so it reintroduces the
    very market-cap bias it claims to measure; both render as misleading-green.
    The honest completeness story is already shipped elsewhere: as-of/quarter
    coherence (#1647 pt1), value-plausibility sanity checks (#1647 pt4), NT
    supersessions (#1639), history coverage (#1648). ``is_estimate=True`` /
    ``unknown_universe`` IS the truthful state — faking a denominator is the lie.
    The one real gap (size-debiasing the ownership LEVEL) is a ranking-engine
    signal tracked in #1660, not a rollup denominator. GitHub #790 is CLOSED."""
    return {
        "insiders": None,
        "blockholders": None,
        "institutions": None,
        "etfs": None,
    }


# ---------------------------------------------------------------------------
# Public entry point
# ---------------------------------------------------------------------------


def get_ownership_rollup(conn: psycopg.Connection[Any], symbol: str, instrument_id: int) -> OwnershipRollup:
    """Build the rollup payload for one instrument.

    The caller MUST already be inside :func:`app.db.snapshot.snapshot_read`
    so every read in this function lands on the same REPEATABLE READ
    snapshot. The function does NOT open its own transaction; doing
    so on a pooled connection that already has an implicit READ
    COMMITTED tx open would produce a SAVEPOINT instead of a fresh
    snapshot, with the isolation change silently ignored. Codex spec
    review caught the v1 spec attempting the inner-transaction
    anti-pattern.

    Reads from the per-source ``ownership_*_current`` snapshots built
    by Phase 1 (#840) write-through and primed by the
    ``ownership_observations_backfill`` job (#909). #905 retires the
    legacy typed-table readers (``_collect_canonical_holders_sql``,
    ``_read_treasury``) — the new ``_current`` tables are the single
    source of truth for the rollup. ``_enrich_and_union_def14a`` still
    runs the holder-name resolver against ``ownership_def14a_current``
    so the matched/unmatched routing is preserved.
    """
    outstanding, outstanding_as_of, outstanding_source = _read_shares_outstanding(conn, instrument_id)
    historical_symbols = tuple(historical_symbols_for(conn, instrument_id))
    # Drift chip (#966) is denominator-independent — read it BEFORE the
    # no_data short-circuits so a coverage-integrity signal doesn't vanish
    # exactly when the rollup is otherwise degraded.
    def14a_drift = _read_def14a_drift(conn, instrument_id)
    if outstanding is None or outstanding <= 0:
        return OwnershipRollup.no_data(
            symbol=symbol,
            instrument_id=instrument_id,
            historical_symbols=historical_symbols,
            def14a_drift=def14a_drift,
        )
    # A denominator many years stale produces nonsense percentages — a
    # single 13F holding renders >100% of "outstanding" (BRK.B: 124% off a
    # 2011 count). Suppress to honest no_data rather than compute against
    # it. See _denominator_too_stale / #1581.
    if _denominator_too_stale(outstanding_as_of, _snapshot_today(conn)):
        return OwnershipRollup.no_data(
            symbol=symbol,
            instrument_id=instrument_id,
            historical_symbols=historical_symbols,
            reason="stale_denominator",
            stale_as_of=outstanding_as_of,
            def14a_drift=def14a_drift,
        )
    treasury, treasury_as_of = _read_treasury_from_current(conn, instrument_id)
    # Unvested-award memo (#844) — overlay only, denominator-independent,
    # but rendered only on the main (charted) path.
    nonvested_awards = _read_nonvested_awards(conn, instrument_id, today=_snapshot_today(conn))
    drs = _read_drs(conn, instrument_id, today=_snapshot_today(conn))
    sql_candidates = _collect_canonical_holders_from_current(conn, instrument_id)
    def14a_rows = _read_def14a_unmatched_from_current(conn, instrument_id)
    matched, unmatched_def14a = _enrich_and_union_def14a(conn, instrument_id, sql_candidates, def14a_rows=def14a_rows)
    # N-PORT mutual-fund holdings (#919). PK-deduped at the table level
    # so no cross-source dedup needed; lands in a memo-overlay slice
    # via _bucket_into_slices.
    funds_holders = _collect_funds_from_current(conn, instrument_id)
    # DEF-14A-disclosed ESOP / employee-benefit-plan holdings (#961). PK-deduped
    # at the table level; lands in its own memo-overlay slice via _bucket_into_slices.
    esop_holders = _collect_esop_from_current(conn, instrument_id)

    # Dedup in two stages: (1) per-source winner selection — Form 4 amendment
    # chains and 13D/G amendment chains each collapse to their latest filing;
    # (2) owner-identity reconciliation (#1640) — one beneficial owner is
    # counted ONCE across channels, classified by most-specific role, at their
    # total beneficial ownership (MAX of the Form 4 / DEF 14A / 13D/G
    # restatements; 13F managed assets excluded). This supersedes the #837/#788
    # P0b "show both as additive wedges" posture, whose premise (Cohen 38M
    # direct vs ~75M beneficial) the live data falsified (13D 36.85M ≈ Form 4
    # 38.35M — one stake). #837's intent is honored: the larger beneficial
    # figure is kept (via MAX) and the losing filing is preserved in
    # ``dropped_sources``, not discarded.
    # See docs/specs/etl/2026-06-15-ownership-owner-once-dedup.md.
    block_candidates = [c for c in matched if c.source in ("13d", "13g")]
    other_candidates = [c for c in matched if c.source not in ("13d", "13g")]

    survivors = _dedup_by_priority(other_candidates)
    blockholders = _dedup_within_source(block_candidates)
    # Institutional family identity (#1644 + #1649): collapse each curated manager
    # family (Vanguard, BlackRock, …) to ONE holder at MAX(Σ13F, proxy, 13G) BEFORE
    # owner-once, so the consolidated proxy 5%-holder figure neither double-counts
    # the 13F family sum (Vanguard) nor is dropped when it is the only complete
    # figure (BlackRock). Non-family holders pass through untouched. Also sanity-
    # rejects DEF 14A parser-garbage values. See the institutional-family spec.
    family_by_category, survivors, blockholders, unmatched_def14a, family_corrections = (
        _reconcile_institutional_families(survivors, blockholders, unmatched_def14a, outstanding)
    )
    # Insider control-group collapse (#1652): a sponsor's GP/LP chain Form-4s the SAME
    # deemed block under many related CIKs (and restates it on 13D/G), so the insiders
    # wedge explodes past 100% of float. Collapse the cross-channel union by EXACT
    # non-round value to ONE insiders holder before #1645 + owner-once, removing the
    # consumed rows from BOTH lists (nothing orphaned). Runs BEFORE #1645 so the control
    # group's 13D rows are consumed here; a purely-13D co-investor group (no insider
    # member) is left for #1645.
    # Same-accession control-group collapse (#1764): a joint Form 4/3 (or 13D/G) accession
    # reports the SAME deemed block under ≥2 distinct reporting owners (controlling person +
    # entity, or a fund chain). The fuzzy #1652 pass only fires ≥1M, so every sub-1M same-
    # accession dup leaks. Collapse the PRECISE same-accession signal first (no floor — the
    # shared accession IS the group evidence #1652/#1645 must infer); insiders restricted to
    # {form4,form3}, blockholders to {13d,13g}, never def14a (#1659 FP class).
    # #2408: the record-holder text a joint filing states about the block it reports.
    # Read once, from the accessions the Section 16 survivors actually carry, and shared by
    # both control-group passes — the same-accession pass is where it decides anything (the
    # Table I clause cannot separate co-filers of one accession), but the selector is one
    # implementation and both passes must ask it the same question.
    record_holder_evidence = _read_record_holder_evidence(
        conn, [h.winning_accession for h in survivors if h.winning_source in _INSIDER_GROUP_SOURCES]
    )
    survivors, blockholders, same_accession_corrections = _reconcile_same_accession_groups(
        survivors, blockholders, record_holder_evidence
    )
    survivors, blockholders, insider_group_corrections = _reconcile_insider_control_groups(
        survivors, blockholders, record_holder_evidence
    )
    # #3886: the same collapse where the matching block is one Table I line of a #3227
    # summed observation, which the exact-``shares`` bucketing above cannot see.
    survivors, blockholders, line_group_corrections = _reconcile_insider_line_components(
        survivors, blockholders, record_holder_evidence
    )
    # 13D/G group collapse (#1645): a Rule 13d-5 group's members each report the
    # identical aggregate stake on separate accessions/CIKs and otherwise sum N× in
    # the blockholders wedge. Collapse a near-equal, same-period, non-round cluster to
    # ONE holder at MAX before owner-once. survivor_keys excludes any blockholder CIK
    # that owner-once will reconcile cross-channel (so its other-channel rows are not
    # orphaned). Computed AFTER the #1652 pass so a consumed control-group CIK (no longer
    # a survivor) is not wrongly excluded from this clustering.
    survivor_keys = frozenset(_identity_key(h.filer_cik, h.filer_name) for h in survivors)
    blockholders, group_corrections = _reconcile_13d_groups(blockholders, survivor_keys)
    by_category = _reconcile_owner_once(survivors + blockholders)
    # #3227 co-filer groups: a joint filing's reporting owners are distinct CIKs, so owner-once
    # keeps each; count a clique of them once, at its largest member. Co-filers are read for every
    # category that can hold a node, ``institutions`` included. Before the family holders are
    # appended — those never join (``_reconcile_institutional_families`` took their rows out).
    cofilers = _read_cofilers(
        conn,
        [h.winning_accession for c in _COFILER_CATEGORIES for h in by_category.get(c, []) if h.shares > 0],
    )
    # #3227 13F duplicates: a manager's 13F figure folded onto the co-filer its own joint 13D/G
    # or 13G reports the same block for, or its own 13F names as an included manager. Before the
    # co-filer pass, which it leaves unchanged (M is no node).
    covers_13f = _read_13f_covers(conn, instrument_id, by_category)
    by_category, f13_corrections = _fold_13f_duplicates(
        by_category,
        covers_13f,
        _read_13g_filers(conn, instrument_id, covers_13f),
        _read_13f_im_evidence(conn, instrument_id, by_category),
    )
    by_category, cofiler_corrections = _reconcile_cofiler_groups(by_category, cofilers)
    for _cat, _fam_holders in family_by_category.items():
        by_category.setdefault(_cat, []).extend(_fam_holders)
    # Per-class denominator swap (#788): when a VERIFIED FSDS per-class share count
    # exists for this instrument and passes the fail-closed guards, divide by it so
    # a multi-class issuer's percentages are per-class-true, instead of the combined
    # all-class count + the #1646 caveat. Fail-closed: any guard miss keeps the
    # combined denominator + the caveat. Mutually exclusive with the #1646 caveat.
    effective_outstanding = outstanding
    effective_as_of = outstanding_as_of
    effective_source = outstanding_source
    per_class_denominator: PerClassDenominator | None = None
    dual_class_denominator: DualClassDenominator | None = None
    class_row = _read_class_shares_outstanding(conn, instrument_id)
    if class_row is not None:
        # Largest single pie-wedge holder. Only ADDITIVE pie wedges (the
        # by_category holders) count: funds (institution_subset) and DEF 14A /
        # esop (proxy_disclosure, #1659/#961) are non-additive memo overlays —
        # a deemed / overlapping figure must not veto the per-class denominator.
        # Denominator-independent.
        _pie_shares = [h.shares for _hs in by_category.values() for h in _hs]
        max_pie_holder_shares = max(_pie_shares, default=Decimal(0))
        if _should_use_class_denominator(
            class_shares=class_row.shares,
            class_period_end=class_row.period_end,
            combined_shares=outstanding,
            today=_snapshot_today(conn),
            max_pie_holder_shares=max_pie_holder_shares,
        ):
            effective_outstanding = class_row.shares
            effective_as_of = class_row.period_end
            # Synthesize the FSDS source — the reported source must NOT claim
            # companyfacts when the value came from FSDS (Codex ckpt-1 #1). The FSDS
            # accession yields a valid EDGAR archive URL.
            effective_source = SharesOutstandingSource(
                accession_number=class_row.source_adsh,
                concept="CommonStockSharesOutstanding",
                form_type=class_row.source_form_type,
                edgar_url=edgar_archive_url(class_row.source_adsh),
            )
            per_class_denominator = PerClassDenominator(
                cik=class_row.source_cik,
                class_member=class_row.class_member,
                period_end=class_row.period_end,
                per_class_shares=class_row.shares,
                combined_shares=outstanding,
                source_adsh=class_row.source_adsh,
                source_fsds_qtr=class_row.source_fsds_qtr,
                note=_per_class_note(symbol, class_row.class_member, class_row.shares),
            )
    # Only when we did NOT swap to a verified per-class denominator do we pay for
    # the #1646 detector — the dual-class issuers this feature targets pass the
    # guard, so the common case skips the extra DB round-trip (review WARNING).
    # Self-review for any future pre-swap lookup: is this query's result still
    # needed when the swap succeeds? If not, gate it like this.
    if per_class_denominator is None:
        dual_class_denominator = _detect_dual_class_denominator(
            conn, instrument_id, denominator_concept=outstanding_source.concept
        )
    slices = _bucket_into_slices(
        by_category,
        unmatched_def14a,
        effective_outstanding,
        funds_holders=funds_holders,
        esop_holders=esop_holders,
    )
    residual = _compute_residual(effective_outstanding, slices)
    # #2226 — only an oversubscribed pie pays for the read, and only against the
    # institutions slice's own as-of: the double count lives in those 13F positions.
    if residual.oversubscribed:
        inst_as_of = next((s.as_of_max for s in slices if s.category == "institutions"), None)
        residual = attribute_overage_to_short_interest(
            residual,
            outstanding=effective_outstanding,
            slices=slices,
            short_interest=(
                _read_short_interest_at(conn, instrument_id, inst_as_of) if inst_as_of is not None else None
            ),
        )
    concentration = _compute_concentration(effective_outstanding, slices)
    sanity = _compute_sanity(slices, effective_outstanding)
    # #2232 — the denominator is fresh but does not cover the whole entity. Placed
    # AFTER the pie is built on purpose: the plausibility test reads the RECONCILED
    # largest holder, not a raw table max, so a control-group collapse or an NT
    # supersession cannot leave a phantom over-100% row behind to fire on.
    #
    # The leading disjunction is a pure PERFORMANCE pre-filter — it restates
    # conditions :func:`denominator_is_partial_class` already owns, so that the ~94%
    # of instruments satisfying neither skip the extra DB round-trip. It is redundant
    # by construction and a revert-probe that removes it changes no output; the
    # policy's enforcement point is the pure function, pinned by its own table tests
    # (same shape as the sql/259 note on restated predicates).
    #
    # ⚠ It must stay a strict SUPERSET of the pure function's disjuncts. Arm 3 is NOT
    # implied by ``largest_single_holder_pct > 1`` — N managers of one share each in a
    # company reporting N-1 shares is arm 3 with a largest holder of 1/(N-1) — so the
    # pre-filter carries its own term. Narrow this and the guard goes silently dark on
    # exactly the cases arm 3 exists for.
    additive_institutional_holders = count_additive_institutional_holders(slices)
    if (
        sanity.largest_single_holder_pct > 1 or Decimal(additive_institutional_holders) > effective_outstanding
    ) and denominator_is_partial_class(
        has_dei_cover_share_count=_read_has_dei_cover_share_count(conn, instrument_id),
        largest_single_holder_pct=sanity.largest_single_holder_pct,
        per_class_denominator_applied=per_class_denominator is not None,
        additive_institutional_holders=additive_institutional_holders,
        outstanding=effective_outstanding,
    ):
        return OwnershipRollup.no_data(
            symbol=symbol,
            instrument_id=instrument_id,
            historical_symbols=historical_symbols,
            reason="partial_class_denominator",
            stale_as_of=effective_as_of,
            def14a_drift=def14a_drift,
        )
    # #2232 — the residual the partial-class arms cannot reach: a held-shares position
    # dated after the count exceeds it. Pure and cheap; no DB round-trip. Only an
    # over-100% largest holder can fire it, so that is its pre-filter.
    if sanity.largest_single_holder_pct > 1 and denominator_superseded_by_later_holding(
        slices, denominator_as_of=effective_as_of, outstanding=effective_outstanding
    ):
        return OwnershipRollup.no_data(
            symbol=symbol,
            instrument_id=instrument_id,
            historical_symbols=historical_symbols,
            reason="superseded_denominator",
            stale_as_of=effective_as_of,
            def14a_drift=def14a_drift,
        )
    # Independent denominator tie-out (#1647 part 5) — reads the comparison figure from
    # the same snapshot; facts only, never changes a share count. ``effective_*`` are the
    # post-swap denominator the rollup actually used; per_class set ⟹ dual-class path.
    denominator_cross_check = _cross_validate_denominator(
        conn,
        instrument_id,
        effective_outstanding=effective_outstanding,
        effective_as_of=effective_as_of,
        effective_concept=effective_source.concept,
        per_class_denominator=per_class_denominator,
    )
    estimates = _read_universe_estimates(conn, instrument_id)
    coverage = _compute_coverage(slices, estimates)
    banner = _banner_for_state(coverage.state, coverage, concentration.pct_outstanding_known)
    # 13F-NT supersession telemetry (#1639) + 13F-HR supersession telemetry (#2229):
    # the rows the institutions query excluded, so the shrunk wedge + grown residual
    # are explainable. Read from the same snapshot as everything else (caller is
    # inside snapshot_read). NT first — a row suppressed by both is reported once,
    # under the stronger evidence.
    corrections_applied = (
        *_read_notice_suppressions(conn, instrument_id),
        *_read_hr_supersessions(conn, instrument_id),
        # #2788 — the insider rows the retention bound excluded. Read the kind's
        # docstring before quoting it as an exit; it is a coverage statement, not one.
        *_read_beyond_retention_insiders(conn, instrument_id),
        # #2788 / #2226 M1 — the insider rows removed because the holder declared a
        # Section 16 exit on the form. Ordered AFTER retention deliberately: a row matching
        # both is reported once, under retention, and this producer excludes those.
        *_read_section16_exit_insiders(conn, instrument_id),
        *family_corrections,
        *same_accession_corrections,
        *insider_group_corrections,
        *line_group_corrections,
        *group_corrections,
        *f13_corrections,
        *cofiler_corrections,
    )
    return OwnershipRollup(
        symbol=symbol,
        instrument_id=instrument_id,
        shares_outstanding=effective_outstanding,
        shares_outstanding_as_of=effective_as_of,
        shares_outstanding_source=effective_source,
        treasury_shares=treasury,
        treasury_as_of=treasury_as_of,
        slices=tuple(slices),
        residual=residual,
        concentration=concentration,
        coverage=coverage,
        banner=banner,
        historical_symbols=historical_symbols,
        corrections_applied=corrections_applied,
        # Per-class denominator (#788) and the #1646 multi-class caveat are
        # mutually exclusive — both computed in the swap block above. When a
        # verified FSDS per-class count was applied, ``per_class_denominator`` is
        # set and ``dual_class_denominator`` is None; otherwise the caveat fires.
        dual_class_denominator=dual_class_denominator,
        per_class_denominator=per_class_denominator,
        sanity=sanity,
        denominator_cross_check=denominator_cross_check,
        computed_at=datetime.now(tz=UTC),
        def14a_drift=def14a_drift,
        nonvested_awards=nonvested_awards,
        drs=drs,
    )


# ---------------------------------------------------------------------------
# CSV export of the canonical rollup (Chain 2.8 of #788)
# ---------------------------------------------------------------------------


_CSV_HEADER: tuple[str, ...] = (
    "filer_cik",
    "filer_name",
    "category",
    "shares",
    "pct_outstanding",
    "winning_source",
    "winning_accession",
    "as_of_date",
    "filer_type",
    "edgar_url",
)


def build_rollup_csv(rollup: OwnershipRollup) -> str:
    """Flatten a deduped :class:`OwnershipRollup` into a CSV string.

    One row per surviving holder across all slices, plus:

      * ``__residual__`` — ``Public / unattributed`` block (clamped
        to 0 when oversubscribed). ADDITIVE.
      * ``__memo:treasury__`` — issuer treasury share count. NOT
        additive (#2217).

    The additive reconciliation an operator can run on the ``shares``
    column is::

        Σ (rows whose category is neither __memo:* nor __dropped:*)
            == shares_outstanding

    i.e. pie-wedge holders + residual. **Treasury is not a term.**
    ``shares_outstanding`` is the DEI/us-gaap OUTSTANDING count, which
    already excludes treasury (shares issued = outstanding + treasury),
    so adding treasury back would overshoot by exactly that amount —
    and treasury can exceed outstanding outright (Goldman: 199.9%).
    It moved from ``__treasury__`` to the established
    ``__memo:<category>__`` prefix so the one documented filter rule
    excludes it, the same way funds and unmatched DEF 14A rows are
    excluded. It keeps its historical emission position (immediately
    before ``__residual__``) rather than moving to the trailing memo
    block — only the category token changed, so a consumer keying on
    the prefix needs no positional rework.

    ⚠ **The folded 13D/G channel appears at TWO granularities (#2215), and
    neither enters the sum above.** ``__dropped:13d__`` / ``__dropped:13g__``
    rows are emitted per *dropped filing entry* at that channel's owner
    subtotal; the ``__memo:blockholders_restated__`` rows are emitted per
    *owner* at ``max(13d, 13g)`` — the figure the card renders. For an owner
    with one dropped blockholder channel these are the same number under two
    prefixes; with both, ``__dropped:`` emits two rows and the memo one.
    Summing memo rows ACROSS prefixes would therefore double-count. Both are
    kept because each carries something the other does not: the per-filing
    audit trail (#1640) and the per-owner card figure (#2215).

    Header always emitted so an automation pipe can be branchless on
    empty rollups (no_data state, pre-ingest instruments).

    Formula-injection guard: any cell value beginning with
    ``=``, ``+``, ``-``, ``@``, ``\\t``, or ``\\r`` is prefixed with a
    single quote. Mirrors the FE ``csvEscape`` rule and the existing
    insider-baseline CSV export.
    """
    import csv
    import io

    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    writer.writerow(_CSV_HEADER)

    # Emit pie-wedge slices first so the additive-sum invariant holds
    # against (residual.shares + Σ pie-wedge holders) = shares_outstanding.
    # Treasury is NOT a term (#2217). Memo-overlay slices (funds, esop, future
    # DRS / short-interest) are emitted in a trailing block with the
    # ``__memo:<category>__`` prefix so spreadsheet consumers can
    # filter them OUT of any SUM(shares) reconciliation. Codex
    # pre-push review (#919) flagged the prior build_rollup_csv that
    # blindly iterated ``rollup.slices`` — emitting funds inline would
    # break the documented invariant by adding the memo-overlay total
    # to the additive sum.
    pie_slices = [s for s in rollup.slices if s.denominator_basis == "pie_wedge"]
    memo_slices = [s for s in rollup.slices if s.denominator_basis != "pie_wedge"]

    for slc in pie_slices:
        for holder in slc.holders:
            writer.writerow(
                [
                    _csv_safe(holder.filer_cik or ""),
                    _csv_safe(holder.filer_name),
                    slc.category,
                    str(holder.shares),
                    f"{holder.pct_outstanding}",
                    holder.winning_source,
                    _csv_safe(holder.winning_accession),
                    holder.as_of_date.isoformat() if holder.as_of_date is not None else "",
                    _csv_safe(holder.filer_type or ""),
                    _csv_safe(holder.winning_edgar_url or ""),
                ]
            )

    if rollup.treasury_shares is not None and rollup.treasury_shares > 0:
        treasury_pct = (
            f"{rollup.treasury_shares / rollup.shares_outstanding}"
            if rollup.shares_outstanding is not None and rollup.shares_outstanding > 0
            else ""
        )
        writer.writerow(
            [
                "",
                "Treasury (memo)",
                "__memo:treasury__",
                str(rollup.treasury_shares),
                treasury_pct,
                "",
                "",
                rollup.treasury_as_of.isoformat() if rollup.treasury_as_of is not None else "",
                "",
                "",
            ]
        )

    writer.writerow(
        [
            "",
            "Public / unattributed",
            "__residual__",
            str(rollup.residual.shares),
            f"{rollup.residual.pct_outstanding}",
            "",
            "",
            "",
            "",
            "",
        ]
    )

    # Dropped-source provenance (#1640): when one beneficial owner is counted
    # once across channels, the losing filings (e.g. Cohen's 13D behind his
    # Form 4) become ``dropped_sources`` and would otherwise vanish from the
    # CSV audit. Emit them as ``__dropped:<source>__`` memo rows — excluded
    # from any SUM(shares) reconciliation (the sum invariant holds over the
    # pie-wedge rows + residual; treasury is a memo row, #2217), but visible so an operator can see
    # the full filing trail behind a deduped owner.
    # ⚠ The identity columns come from the DROPPED ENTRY, not from the holder it hangs
    # on (#3189 finding 15): a group collapse appends a co-filer's row to a
    # representative, and naming the representative on that accession is a false
    # provenance link in an audit artefact. Same field, same defect as the #2215 overlay.
    for slc in pie_slices:
        for holder in slc.holders:
            for dropped in holder.dropped_sources:
                writer.writerow(
                    [
                        _csv_safe(dropped.filer_cik or ""),
                        _csv_safe(dropped.filer_name),
                        f"__dropped:{dropped.source}__",
                        str(dropped.shares),
                        "",
                        dropped.source,
                        _csv_safe(dropped.accession_number),
                        dropped.as_of_date.isoformat() if dropped.as_of_date is not None else "",
                        "",
                        _csv_safe(dropped.edgar_url or ""),
                    ]
                )

    # Institutional family breakdown (#1644/#1649): a collapsed family
    # (e.g. "The Vanguard Group") shows ONE pie-wedge row at the family figure;
    # its constituent 13F sub-CIK holdings are carried as ``family_members``.
    # Emit them as ``__family_member:<family_winning_source>__`` memo rows so the
    # CSV keeps the sub-CIK breakdown the L2 table shows. Excluded from any
    # SUM(shares) reconciliation (the family figure already counts them once).
    for slc in pie_slices:
        for holder in slc.holders:
            for member in holder.family_members:
                writer.writerow(
                    [
                        _csv_safe(member.filer_cik or ""),
                        _csv_safe(member.filer_name),
                        f"__family_member:{holder.filer_name}__",
                        str(member.shares),
                        "",
                        member.source,
                        _csv_safe(member.accession_number),
                        member.as_of_date.isoformat() if member.as_of_date is not None else "",
                        "",
                        _csv_safe(member.edgar_url or ""),
                    ]
                )

    # 13F-NT supersession audit (#1639): a filer's stale 13F-HR was removed from
    # the institutions wedge because the filer filed a 13F-NT for a later
    # quarter — the removed shares flow into the residual. Emit one
    # ``__suppressed_by_13f_nt:<filer_cik>__`` memo row per correction so the
    # wedge shrink + residual growth are traceable. Excluded from any
    # SUM(shares) reconciliation (the sum invariant holds: removed shares land
    # in the residual). ``as_of_date`` = the superseded HR quarter; ``filer_type``
    # carries the winning Notice quarter so both quarters are visible.
    for corr in rollup.corrections_applied:
        if (
            corr.kind != "suppressed_by_13f_nt"
            or corr.superseded_period is None
            or corr.winning_nt_period is None
            or corr.winning_nt_accession is None
        ):
            continue
        writer.writerow(
            [
                _csv_safe(corr.filer_cik or ""),
                _csv_safe(corr.filer_name),
                f"__suppressed_by_13f_nt:{corr.filer_cik}__",
                str(corr.shares_removed),
                "",
                "13F-NT",
                _csv_safe(corr.winning_nt_accession),
                corr.superseded_period.isoformat(),
                f"nt_period={corr.winning_nt_period.isoformat()}",
                _csv_safe(edgar_archive_url(corr.winning_nt_accession) or ""),
            ]
        )

    # Institutional family fold audit (#1644/#1649): a manager family's losing
    # channel (proxy restating the 13F sum, or a 13F shell folded under a larger
    # consolidated proxy/13G) — emit one ``__family_fold:<source_channel>__`` memo
    # row per correction so the institutions figure change is traceable. Excluded
    # from any SUM(shares) reconciliation (the folded shares are restatements; the
    # family figure counts the owner once). The folded channel ALSO appears as a
    # ``__dropped:<source>__`` row; this memo adds the family + winning-channel why.
    for corr in rollup.corrections_applied:
        if corr.kind not in ("def14a_restates_institution", "institutional_family_collapse"):
            continue
        writer.writerow(
            [
                _csv_safe(corr.filer_cik or ""),
                _csv_safe(corr.filer_name),
                f"__family_fold:{corr.source_channel or 'unknown'}__",
                str(corr.shares_removed),
                "",
                _csv_safe(corr.source_channel or ""),
                _csv_safe(corr.winning_accession or ""),
                "",
                _csv_safe(corr.detail),
                "",
            ]
        )

    # 13D/G group collapse audit (#1645): a Rule 13d-5 group's members each reported
    # the same aggregate stake; the group is counted once at MAX and the others
    # folded. Emit one ``__group_collapse:<rep_cik>__`` memo row per correction so the
    # blockholders shrink is traceable. Excluded from any SUM(shares) reconciliation
    # (the folded shares were double-counts that were never real). The folded members
    # ALSO appear as ``__dropped:13d/g__`` rows; this memo adds the group + rep why.
    for corr in rollup.corrections_applied:
        if corr.kind != "blockholder_group_collapse":
            continue
        writer.writerow(
            [
                _csv_safe(corr.filer_cik or ""),
                _csv_safe(corr.filer_name),
                f"__group_collapse:{corr.filer_cik or 'unknown'}__",
                str(corr.shares_removed),
                "",
                _csv_safe(corr.source_channel or ""),
                _csv_safe(corr.winning_accession or ""),
                "",
                _csv_safe(corr.detail),
                "",
            ]
        )

    # Insider control-group collapse audit (#1652): a sponsor's GP/LP chain reported the
    # same deemed block under many related CIKs across Form 4 / 13D / 13G; counted once
    # in the insiders wedge, the others folded. Emit one ``__insider_group_collapse:<rep_cik>__``
    # memo row per correction (folded member CIK+name+shares are in ``detail``). Excluded
    # from any SUM(shares) reconciliation (the folded shares were never real).
    # #3227 co-filer groups share the shape: one ``__cofiler_group_collapse:<rep_cik>__`` row.
    for corr in rollup.corrections_applied:
        if corr.kind not in ("insider_control_group_collapse", "cofiler_group_collapse"):
            continue
        tag = "insider_group_collapse" if corr.kind == "insider_control_group_collapse" else "cofiler_group_collapse"
        writer.writerow(
            [
                _csv_safe(corr.filer_cik or ""),
                _csv_safe(corr.filer_name),
                f"__{tag}:{corr.filer_cik or 'unknown'}__",
                str(corr.shares_removed),
                "",
                _csv_safe(corr.source_channel or ""),
                _csv_safe(corr.winning_accession or ""),
                "",
                _csv_safe(corr.detail),
                "",
            ]
        )

    # Multi-class denominator caveat (#1646): one ``__dual_class_denominator__``
    # memo row so the export self-documents that every ``pct_outstanding`` above
    # is a combined-basis lower bound (the denominator is the issuer's combined
    # all-class count; per-class is not yet ingested). Zero shares — it removes
    # nothing — so it is inert under any SUM(shares) reconciliation.
    if rollup.dual_class_denominator is not None:
        dc = rollup.dual_class_denominator
        writer.writerow(
            [
                _csv_safe(dc.cik),
                _csv_safe(", ".join(dc.sibling_symbols)),
                "__dual_class_denominator__",
                "0",
                "",
                "",
                "",
                "",
                _csv_safe(dc.note),
                "",
            ]
        )

    # Per-class denominator (#788): one ``__per_class_denominator__`` memo row when
    # a verified FSDS per-class share count was applied (mutually exclusive with the
    # caveat above), so the export self-documents that ``pct_outstanding`` is
    # per-class-true and records the provenance. Zero shares — inert under any
    # SUM(shares) reconciliation.
    if rollup.per_class_denominator is not None:
        pc = rollup.per_class_denominator
        writer.writerow(
            [
                _csv_safe(pc.cik),
                _csv_safe(pc.class_member),
                "__per_class_denominator__",
                "0",
                "",
                "",
                _csv_safe(pc.source_adsh),
                pc.period_end.isoformat(),
                "",
                _csv_safe(pc.note),
            ]
        )

    # Denominator cross-check (#1647 pt5): one ``__denominator_cross_check__`` memo row
    # so the export self-documents the independent denominator tie-out (status + the two
    # figures' concepts + pct_diff). Zero shares — inert under any SUM(shares) recon.
    # Skipped on the ``unavailable`` path (no comparison figure → nothing to record).
    dcc = rollup.denominator_cross_check
    if dcc.method != "unavailable":
        writer.writerow(
            [
                "",
                _csv_safe(dcc.method),
                "__denominator_cross_check__",
                "0",
                f"{dcc.pct_diff}" if dcc.pct_diff is not None else "",
                _csv_safe(dcc.status),
                _csv_safe(dcc.comparison_concept or ""),
                dcc.comparison_as_of.isoformat() if dcc.comparison_as_of is not None else "",
                _csv_safe(dcc.primary_concept or ""),
                _csv_safe(dcc.note),
            ]
        )

    # Memo-overlay slices land AFTER the residual row. Each row's
    # ``category`` column carries the ``__memo:<original_category>__``
    # prefix so spreadsheet consumers know to filter them OUT of any
    # SUM(shares) reconciliation. Per #919 these are fund-level detail
    # of holdings already counted in pie-wedge slices via 13F-HR;
    # additive accounting would double-count.
    for slc in memo_slices:
        for holder in slc.holders:
            writer.writerow(
                [
                    _csv_safe(holder.filer_cik or ""),
                    _csv_safe(holder.filer_name),
                    f"__memo:{slc.category}__",
                    str(holder.shares),
                    f"{holder.pct_outstanding}",
                    holder.winning_source,
                    _csv_safe(holder.winning_accession),
                    holder.as_of_date.isoformat() if holder.as_of_date is not None else "",
                    _csv_safe(holder.filer_type or ""),
                    _csv_safe(holder.winning_edgar_url or ""),
                ]
            )
    return buf.getvalue()


def _csv_safe(value: str) -> str:
    """Formula-injection guard. ``csv.writer`` already handles RFC
    4180 quoting; this function only guards against spreadsheet
    formula triggers.

    Mirrors the frontend ``csvEscape`` rule + the existing
    insider-baseline CSV. Codex pre-push review caught the prior
    implementation which forgot ``\\t`` / ``\\r`` (Excel treats both
    as formula triggers in addition to ``=+-@``)."""
    if value and value[0] in ("=", "+", "-", "@", "\t", "\r"):
        return "'" + value
    return value
