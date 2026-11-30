/**
 * Client for /instruments/{symbol}/ownership-rollup (#789, parent
 * #788).
 *
 * Cross-channel deduped ownership snapshot: insiders + blockholders +
 * institutions + ETFs + def14a-unmatched, all keyed on a single
 * ``shares_outstanding`` denominator. The single endpoint replaces
 * three of the five fetches the prior ``OwnershipPanel`` made
 * (institutional / blockholders / insiders) so the panel can render
 * one consistent snapshot without race-induced double-counting.
 *
 * Banner state machine (driven server-side from per-category
 * universe coverage, NOT float concentration):
 *
 *   * ``no_data`` — XBRL ``shares_outstanding`` not on file.
 *   * ``unknown_universe`` — outstanding present but per-category
 *     universe estimates are NULL (Tier 0 default; #790 closed
 *     no-code).
 *   * ``red`` / ``amber`` / ``green`` — only once per-category
 *     estimates are seeded.
 *
 * Concentration (sum of slices / outstanding) ships as a separate
 * info chip — Codex review of the v2 spec caught the prior banner
 * design that conflated concentration with coverage.
 */

import { apiFetch } from "@/api/client";

export type OwnershipSourceTag =
  | "form4"
  | "form3"
  | "13d"
  | "13g"
  | "def14a"
  | "13f"
  | "nport";

export type OwnershipSliceCategory =
  | "insiders"
  | "blockholders"
  | "institutions"
  | "etfs"
  | "def14a_unmatched"
  | "funds"
  | "esop"
  // #2215 memo overlay. A >5% 13D/G filer who also files Form 3/4, DEF 14A or a
  // 13F loses the cross-channel MAX and is rendered under THAT category, which
  // made the ``blockholders`` wedge simply absent — indistinguishable from "no
  // 13D/G filer holds >5%".
  | "blockholders_restated";

/**
 * Tags whether a slice contributes to the pie wedges that sum to
 * ``shares_outstanding`` (``pie_wedge``) or is a non-additive memo overlay
 * rendered alongside without affecting the pie math (anything else).
 *
 * Overlays:
 *   * ``institution_subset`` (funds, #919) — N-PORT rows are fund-level
 *     detail INSIDE the 13F-HR institutional aggregate; additive accounting
 *     would double-count.
 *   * ``proxy_disclosure`` (DEF 14A, #1659) — a Rule 13d-3 deemed-ownership
 *     disclosure (SEC Item 403) where the same securities are listed under
 *     multiple owners (control groups, parent/sub, spouse attribution,
 *     "all officers as a group"); overlapping, not additive. The real
 *     holders are already counted via 13D/G, 13F, Form 4.
 *   * ``cross_channel_restatement`` (#2215) — shares a PIE-WEDGE slice of this
 *     same rollup already counts once, restated under the channel that lost the
 *     Rule 13d-3 cross-channel MAX. Unlike ``proxy_disclosure`` the owner IS
 *     matched and IS rendered; the overlay says WHERE.
 */
export type OwnershipDenominatorBasis =
  | "pie_wedge"
  | "institution_subset"
  | "proxy_disclosure"
  | "cross_channel_restatement";

export type OwnershipCoverageState =
  | "no_data"
  | "red"
  | "unknown_universe"
  | "amber"
  | "green";

export type OwnershipBannerVariant = "error" | "warning" | "info" | "success";

export interface OwnershipDroppedSource {
  readonly source: OwnershipSourceTag;
  readonly accession_number: string;
  /** Decimal-as-string. */
  readonly shares: string;
  readonly as_of_date: string | null;
  /** SEC archive index URL for the accession. ``null`` only when the
   *  accession is malformed (defensive). */
  readonly edgar_url: string | null;
}

export interface OwnershipHolder {
  readonly filer_cik: string | null;
  readonly filer_name: string;
  /** Decimal-as-string. */
  readonly shares: string;
  /** Decimal-as-string fraction (e.g. ``"0.0822"`` = 8.22%). */
  readonly pct_outstanding: string;
  readonly winning_source: OwnershipSourceTag;
  readonly winning_accession: string;
  /** SEC archive index URL for the winning accession — surfaces in
   *  the L2 holder table as a click-through to the source filing. */
  readonly winning_edgar_url: string | null;
  readonly as_of_date: string | null;
  /** 13F filer-type tag — only populated for 13F survivors. */
  readonly filer_type: string | null;
  /**
   * One row per losing source for this canonical holder. Surfaces
   * in the provenance footer so the operator can see the full set
   * of accessions that referred to this holder, even though only
   * one supplied the share count used.
   */
  readonly dropped_sources: readonly OwnershipDroppedSource[];
  /**
   * Constituent 13F sub-CIK rows of a collapsed institutional family
   * (#1644 / #1649) — e.g. the 10 Vanguard sub-entities under one
   * "The Vanguard Group" row. Display-only breakdown; their shares are
   * already counted once in this holder's ``shares``. Empty for ordinary
   * holders.
   */
  readonly family_members?: readonly OwnershipFamilyMember[];
  /**
   * Per-lot breakdown when an owner's additive Section-16 lots (direct +
   * indirect) were collapsed to one display line (#1942). Item 403 shows one
   * beneficial owner on one line at total ownership; Form 4 reports direct /
   * indirect on separate lines, which we SUM (#905) and split here for the
   * drilldown. Display-only; already counted once in this holder's ``shares``.
   * Empty/absent for single-lot holders.
   */
  readonly lots?: readonly OwnershipLot[];
  /**
   * DEF 14A proxy role tag (#2121) — ``officer`` / ``director`` / ``principal``
   * / ``group``, or null. Parser-derived from the SEC Item 403 sub-table the
   * holder appeared in. DISPLAY LABEL ONLY: present solely on the non-additive
   * ``def14a_unmatched`` memo overlay; the ``group`` row is the Item 403(b)
   * "directors & officers as a group" aggregate, so it is never summed.
   */
  readonly holder_role?: string | null;
  /**
   * #3227 item 4 — non-zero when this figure was read from a joint Form 3/4/5
   * holdings filing on which the owner has this many Table I lines. The filing
   * names no holder per line, so they are not attributed or summed. Not a claim
   * the figure is understated (a line may be another class). On a lot-collapsed
   * owner, ``lots[].joint_filing_lines`` names the lot. 0/absent otherwise.
   */
  readonly joint_filing_lines?: number;
}

/** One additive Section-16 lot (direct / indirect) of a collapsed owner
 *  (#1942). Display-only; NOT additive (summed into the holder's ``shares``). */
export interface OwnershipLot {
  readonly ownership_nature: string | null;
  /** Decimal-as-string. */
  readonly shares: string;
  readonly source: OwnershipSourceTag;
  readonly accession_number: string;
  readonly edgar_url: string | null;
  readonly as_of_date: string | null;
  /** #3227 item 4 — this lot's own joint-filing line count (see the holder's). */
  readonly joint_filing_lines?: number;
}

/** One constituent row inside a collapsed institutional family
 *  (#1644 / #1649). Display-only; NOT additive. */
export interface OwnershipFamilyMember {
  readonly filer_cik: string | null;
  readonly filer_name: string;
  /** Decimal-as-string. */
  readonly shares: string;
  readonly source: OwnershipSourceTag;
  readonly accession_number: string;
  readonly edgar_url: string | null;
  readonly as_of_date: string | null;
}

export interface OwnershipSlice {
  readonly category: OwnershipSliceCategory;
  readonly label: string;
  /** Decimal-as-string. */
  readonly total_shares: string;
  readonly pct_outstanding: string;
  readonly filer_count: number;
  readonly dominant_source: OwnershipSourceTag | null;
  readonly holders: readonly OwnershipHolder[];
  /** Pie-wedge slices contribute to residual / concentration math;
   *  ``institution_subset`` slices (e.g. funds) render as memo
   *  overlays. Defaults to ``pie_wedge`` when absent for backwards
   *  compatibility with older payloads. */
  readonly denominator_basis?: OwnershipDenominatorBasis;
  /** As-of coherence envelope (#1647 part 1). The as-of span of this slice's
   *  deduped holders (incl. collapsed-family members) — lets a consumer see the
   *  figure sums filings across quarters. ``mixed_period`` is
   *  ``distinct_quarters > 1``. A slice whose holders all have null as-of →
   *  ``as_of_min``/``as_of_max`` null, ``distinct_quarters`` 0, ``mixed_period``
   *  false. Optional for back-compat with pre-envelope payloads. */
  readonly as_of_min?: string | null;
  readonly as_of_max?: string | null;
  readonly distinct_quarters?: number;
  readonly mixed_period?: boolean;
}

export interface OwnershipResidual {
  readonly shares: string;
  readonly pct_outstanding: string;
  readonly label: string;
  readonly tooltip: string;
  /** True when pie-wedge slice totals exceed shares_outstanding. The
   *  renderer shows a warning bar in this case; residual itself is
   *  clamped to 0. The cause is NOT assumed (#2226) — see
   *  ``short_interest_cover`` for the one the server can attribute. */
  readonly oversubscribed: boolean;
  /** Set when the overage fits inside FINRA short interest at the 13F
   *  as-of: lent shares are reported by the lender AND the buyer
   *  (SEC 13F FAQ Q41/Q42), so the overage is expected, not an error. */
  readonly short_interest_cover?: OwnershipShortInterestCover | null;
}

export interface OwnershipShortInterestCover {
  readonly short_interest_shares: string;
  readonly settlement_date: string;
  readonly overage_shares: string;
}

export interface OwnershipCategoryCoverage {
  readonly known_filers: number;
  readonly estimated_universe: number | null;
  readonly pct_universe: string | null;
  readonly state: OwnershipCoverageState;
  /** Honest machine completeness flag (#1647 part 2). ``true`` ⇔ no real
   *  filer-universe estimate exists for this category, so the figure is a
   *  floor, not a measured share of a known universe. The real
   *  ``coverage_ratio`` gate is deferred to #790. Optional for back-compat;
   *  treat absent as ``true`` (the pre-envelope state was all-unknown). */
  readonly is_estimate?: boolean;
}

export interface OwnershipCoverage {
  /** Worst-of fold across the four tracked categories (insiders,
   *  blockholders, institutions, etfs). ``unknown_universe`` ranks
   *  worse than ``amber`` so a single well-seeded category cannot
   *  mask blind spots in the others. */
  readonly state: OwnershipCoverageState;
  readonly categories: Readonly<Record<string, OwnershipCategoryCoverage>>;
}

export interface OwnershipConcentration {
  readonly pct_outstanding_known: string;
  readonly info_chip: string;
}

export interface OwnershipBanner {
  readonly state: OwnershipCoverageState;
  readonly variant: OwnershipBannerVariant;
  readonly headline: string;
  readonly body: string;
}

/** DEF 14A vs Form 4 drift chip (#966). Present only when the
 *  instrument has warning/critical drift alerts. ``chip`` is
 *  server-owned copy rendered verbatim — no client-side threshold
 *  logic. */
export interface OwnershipDef14ADrift {
  readonly worst_severity: 'warning' | 'critical';
  readonly alert_count: number;
  readonly chip: string;
  readonly holders: readonly string[];
}

/** Unvested RSU/PSU memo line (#844) — absolute count from the latest
 *  10-K ASC 718 note. Overlay only (never a pie wedge — RSUs are not
 *  outstanding until vested). ``label`` is server-owned copy rendered
 *  verbatim (e.g. "unvested RSUs"). */
export interface OwnershipNonvestedAwards {
  /** Decimal-as-string share count. */
  readonly shares: string;
  readonly label: string;
  /** ISO ``YYYY-MM-DD`` — the note's balance date. */
  readonly period_end: string;
  readonly source_accession: string;
}

/** Issuer-disclosed DRS registered-vs-street split (#844 PR-2).
 *  Present only for the curated cohort with a fresh disclosure; the
 *  server owns cohort membership and staleness (400d). */
export interface OwnershipDrs {
  /** Decimal-as-string share count. */
  readonly registered_shares: string;
  /** Decimal-as-string percent (e.g. ``"15"``), or null. */
  readonly registered_pct: string | null;
  readonly street_shares: string | null;
  readonly street_pct: string | null;
  readonly holders_of_record: number | null;
  /** ISO ``YYYY-MM-DD``. */
  readonly as_of_date: string;
  readonly source_accession: string;
}

/** One row of ``instrument_symbol_history``, oldest-first. Frontend
 *  renders a "Filed as X" callout when the chain includes any symbol
 *  other than the current one (Batch 7 of #788). */
export interface OwnershipHistoricalSymbol {
  readonly symbol: string;
  /** ISO ``YYYY-MM-DD`` — when this symbol started representing the
   *  instrument. */
  readonly effective_from: string;
  /** ISO ``YYYY-MM-DD`` — when this symbol stopped representing the
   *  instrument. ``null`` marks the current symbol row. */
  readonly effective_to: string | null;
  /** ``imported`` | ``rebrand`` | ``delisting`` | ``relisting`` |
   *  ``manual`` — see migration 103. */
  readonly source_event: string;
}

export interface OwnershipSharesOutstandingSource {
  readonly accession_number: string | null;
  readonly concept: string | null;
  readonly form_type: string | null;
  /** Pre-computed SEC archive index URL — null when the accession is
   *  null. Backend-computed (Batch 3 of #788) so the frontend can't
   *  drift to the wrong EDGAR endpoint. */
  readonly edgar_url: string | null;
}

/** A figure-changing correction applied at read time (#1639 / #1647).
 *  First-class structured record so the UI / a machine consumer sees WHY the
 *  institutions total changed, not just the corrected number. ``kind`` is a
 *  closed vocabulary — keep it in step with the backend Literal in
 *  ``app/api/instruments.py::_CorrectionAppliedModel``, which is the one that
 *  500s the endpoint when a new kind is missing. */
export type OwnershipCorrectionKind =
  | "suppressed_by_13f_nt"
  | "def14a_restates_institution"
  | "institutional_family_collapse"
  | "blockholder_group_collapse"
  | "insider_control_group_collapse"
  /** #2229 — a filer's stale 13F-HR removed because the filer filed a LATER
   *  holdings report omitting this security (Form 13F Special Instruction 5b). */
  | "superseded_by_later_13f_hr"
  /** #2788 — a Form 4 row filed before the Form 4 ingest retention cutoff removed
   *  from the insiders slice. ⚠ NOT an exit claim: Form 4 is transaction-triggered,
   *  so silence is not evidence of a sale (unlike ``superseded_by_later_13f_hr``,
   *  which rests on a 13F holdings report being a COMPLETE statement). It says only
   *  that no in-retention evidence of the position remains, so any label shown for
   *  it must read as coverage rather than as a disposal.
   *  ⚠ Do not put a quoted string in this comment — the vocabulary contract test
   *  (tests/test_correction_kind_vocab_contract.py) reads the union by scanning
   *  quoted literals in this block and counts one as a declared kind. */
  | "insider_beyond_form4_retention"
  /** #2788 / #2226 M1 — a holder removed from the insiders wedge because their latest
   *  filing on this instrument carries the Form 4/5 exit box (SEC Form 4 General
   *  Instruction 1(b): a reporting person no longer subject to Section 16 MUST check it).
   *  ⚠ A change of STATUS, not a sale — the shares may still sit in the same hands and
   *  simply stop being attributable to this channel, so any label must read as a status
   *  change and never as a disposal. Same no-quoted-literal rule as above applies. */
  | "insider_section16_exit_declared"
  /** #3227 — a clique of co-filers of joint accessions counted once, at its largest
   *  member, a lower bound of the group's union. The detail states the SUM beside it. */
  | "cofiler_group_collapse";

export interface OwnershipCorrectionApplied {
  readonly kind: OwnershipCorrectionKind;
  /** ``null`` for a proxy-name-only family fold (no CIK). */
  readonly filer_cik: string | null;
  readonly filer_name: string;
  /** Decimal-as-string — shares removed from the institutions slice (they flow
   *  into the residual). */
  readonly shares_removed: string;
  /** ISO ``YYYY-MM-DD`` — the superseded 13F-HR quarter (NT kind only). */
  readonly superseded_period: string | null;
  /** ISO ``YYYY-MM-DD`` — the 13F-NT quarter that superseded it (NT kind only). */
  readonly winning_nt_period: string | null;
  readonly winning_nt_accession: string | null;
  /** Institutional-family fold provenance (#1644 / #1649). */
  readonly family_id: string | null;
  readonly source_channel: OwnershipSourceTag | null;
  readonly winning_source: OwnershipSourceTag | null;
  readonly winning_accession: string | null;
  readonly detail: string;
}

/** Multi-class denominator caveat (#1646). Present only when this instrument is
 *  one share class of a multi-class issuer (GOOG/GOOGL, HEI/HEI.A) whose classes
 *  share one SEC CIK, so the rollup denominator is the issuer's combined all-class
 *  share count and every percentage is a combined-basis LOWER BOUND. ``note`` is
 *  server-owned copy — render it verbatim, never re-derive the wording. */
export interface OwnershipDualClassDenominator {
  readonly cik: string;
  readonly sibling_symbols: readonly string[];
  readonly note: string;
}

/** Per-class denominator applied (#788). Present only when a verified FSDS
 *  per-class share count replaced the issuer's combined all-class count, so every
 *  percentage is per-class-TRUE and the #1646 caveat is superseded (the two are
 *  mutually exclusive). ``note`` is server-owned copy — render it verbatim. */
export interface OwnershipPerClassDenominator {
  readonly cik: string;
  readonly class_member: string;
  readonly period_end: string;
  /** Decimal-as-string: the per-class denominator actually used. */
  readonly per_class_shares: string;
  /** Decimal-as-string: what #1646 would have divided by (transparency). */
  readonly combined_shares: string;
  readonly source_adsh: string;
  readonly source_fsds_qtr: string;
  readonly note: string;
}

/** Raw plausibility facts over the pie-wedge slices (#1647 part 4). NOT
 *  pass/fail — measurements a machine consumer can reason over to catch the
 *  next silent inflation (the existing ``residual.oversubscribed`` guard
 *  cannot). Memo-overlay slices excluded; zeroed on the ``no_data`` path. All
 *  optional for back-compat with pre-envelope payloads. */
export interface OwnershipSanityChecks {
  /** Worst per-slice as-of spread; >1 ⇒ a slice sums different quarters. */
  readonly max_distinct_quarters?: number;
  /** Decimal-as-string fraction: Σ pie-wedge institutions+etfs / outstanding. */
  readonly institutions_pct?: string;
  readonly institutions_over_100pct?: boolean;
  /** Decimal-as-string: biggest single deduped pie-wedge holder / outstanding
   *  (a collapsed family is one holder). */
  readonly largest_single_holder_pct?: string;
  readonly any_pie_slice_over_100pct?: boolean;
}

/** Independent denominator tie-out (#1647 part 5). Facts, not a gate. ``method``
 *  encodes the comparison's strength: ``independent_concept`` (single-class dei
 *  cover-page vs us-gaap balance-sheet — a real independent cross-source) /
 *  ``per_class_subset_bound`` (dual-class structural backstop — only flags the
 *  impossible sibling-sum > combined) / ``unavailable``. ``primary_value`` &
 *  ``comparison_value`` are the two figures compared (``primary_concept`` names
 *  which); ``pct_diff`` = (primary - comparison) / comparison. Optional for
 *  back-compat with pre-envelope payloads. */
export interface OwnershipDenominatorCrossCheck {
  readonly method: "independent_concept" | "per_class_subset_bound" | "unavailable";
  /** Decimal-as-string; null when unavailable. */
  readonly primary_value: string | null;
  readonly primary_concept: string | null;
  /** Decimal-as-string; null when unavailable. */
  readonly comparison_value: string | null;
  readonly comparison_concept: string | null;
  readonly primary_as_of: string | null;
  readonly comparison_as_of: string | null;
  readonly as_of_delta_days: number | null;
  /** Decimal-as-string fraction (primary - comparison) / comparison; null when unavailable. */
  readonly pct_diff: string | null;
  readonly status: "agrees" | "minor_skew" | "diverges" | "plausible" | "unavailable";
  readonly note: string;
}

export interface OwnershipRollupResponse {
  readonly symbol: string;
  readonly instrument_id: number;
  /** Decimal-as-string; null when XBRL has no figure on file (= the
   *  ``no_data`` banner state). */
  readonly shares_outstanding: string | null;
  readonly shares_outstanding_as_of: string | null;
  readonly shares_outstanding_source: OwnershipSharesOutstandingSource;
  readonly treasury_shares: string | null;
  readonly treasury_as_of: string | null;
  readonly slices: readonly OwnershipSlice[];
  readonly residual: OwnershipResidual;
  readonly concentration: OwnershipConcentration;
  readonly coverage: OwnershipCoverage;
  readonly banner: OwnershipBanner;
  readonly historical_symbols: readonly OwnershipHistoricalSymbol[];
  /** Figure-changing corrections applied at read time (#1639 / #1647). Empty
   *  when none fired. ``suppressed_by_notice`` is the convenience count of the
   *  ``suppressed_by_13f_nt`` kind. */
  readonly corrections_applied: readonly OwnershipCorrectionApplied[];
  readonly suppressed_by_notice: number;
  /** Non-null only for one share class of a multi-class issuer; when set, every
   *  percentage in this rollup is a combined-basis lower bound (#1646). */
  readonly dual_class_denominator: OwnershipDualClassDenominator | null;
  /** Non-null only when a verified FSDS per-class denominator was applied (#788);
   *  mutually exclusive with ``dual_class_denominator``. When set, percentages are
   *  per-class-true and the FE renders the per-class info note, not the caveat. */
  readonly per_class_denominator?: OwnershipPerClassDenominator | null;
  /** Raw plausibility facts over the pie-wedge slices (#1647 part 4). Optional
   *  for back-compat with pre-envelope payloads. */
  readonly sanity?: OwnershipSanityChecks;
  /** Independent denominator tie-out (#1647 part 5). Optional for back-compat. */
  readonly denominator_cross_check?: OwnershipDenominatorCrossCheck;
  /** DEF 14A vs Form 4 drift chip (#966). Null when no warning/critical
   *  drift alerts; present on the no_data path too (denominator-
   *  independent). Optional for back-compat. */
  readonly def14a_drift?: OwnershipDef14ADrift | null;
  /** Unvested RSU/PSU memo (#844). Null when no award facts, when the
   *  server read-rule abstains, or when the note is stale. Optional for
   *  back-compat. */
  readonly nonvested_awards?: OwnershipNonvestedAwards | null;
  /** DRS registered-vs-street overlay (#844 PR-2). Null off-cohort /
   *  absent / stale. Optional for back-compat. */
  readonly drs?: OwnershipDrs | null;
  /** Why the denominator is unusable, on the ``no_data`` path only (#2232). Null
   *  on every rendering payload. Branch on THIS, never on
   *  ``shares_outstanding_as_of`` — ``partial_class_denominator`` also carries a
   *  (fresh) as_of, so the old "no_data + as_of ⇒ stale" inference mis-labels it.
   *  Optional for back-compat with pre-#2232 payloads. */
  readonly no_data_reason?:
    | "absent"
    | "stale_denominator"
    | "partial_class_denominator"
    | "superseded_denominator"
    | null;
  readonly computed_at: string;
}

export function fetchOwnershipRollup(
  symbol: string,
): Promise<OwnershipRollupResponse> {
  return apiFetch<OwnershipRollupResponse>(
    `/instruments/${encodeURIComponent(symbol)}/ownership-rollup`,
  );
}
