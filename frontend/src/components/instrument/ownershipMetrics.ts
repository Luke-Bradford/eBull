/**
 * Pure-math helpers for the ownership reporting card (#729).
 *
 * Slice computation contract:
 *
 *   denominator = shares_outstanding − treasury_shares  (free float)
 *
 *   institutions_pct = institutions_shares / denominator
 *   etfs_pct         = etfs_shares         / denominator
 *   insiders_pct     = insiders_shares     / denominator
 *   treasury_pct     = treasury_shares     / shares_outstanding   (memo line — uses TOTAL outstanding, not float, because treasury IS the diff between outstanding and float)
 *   unallocated_pct  = 1 − (institutions_pct + etfs_pct + insiders_pct)
 *
 * Empty-state semantics:
 *   * shares_outstanding missing → return null (the card renders the
 *     no-coverage fallback for the whole panel).
 *   * Per-slice input missing (e.g. no insider data) → that slice
 *     reports ``shares=null`` and ``pct=null``; the card renders
 *     "—" for that slice rather than fabricating a 0%.
 *   * Negative residual (slices sum > 100%) is clamped to 0 in
 *     ``unallocated_pct`` and surfaced via ``has_overflow``.
 *
 * All inputs are absolute share counts (never percentages). Decimal
 * inputs may arrive as either ``number`` or ``string`` (the API
 * returns NUMERICs as strings); :func:`parseShareCount` normalises.
 */

import type {
  OwnershipCoverageState,
  OwnershipHolder,
  OwnershipRollupResponse,
} from "@/api/ownership";

export interface OwnershipSliceInput {
  /** Sum of long-equity shares for this slice. ``null`` = no data. */
  readonly shares: number | null;
  /** Optional metadata for the per-slice link / empty-state copy. */
  readonly source_label?: string;
}

export interface OwnershipInputs {
  /** Total shares outstanding (denominator base). ``null`` = no data. */
  readonly shares_outstanding: number | null;
  /** Shares held in treasury — subtracted from outstanding for the float denominator. */
  readonly treasury_shares: number | null;
  readonly institutions: OwnershipSliceInput;
  readonly etfs: OwnershipSliceInput;
  readonly insiders: OwnershipSliceInput;
}

export interface OwnershipSlice {
  readonly label: string;
  readonly shares: number | null;
  readonly pct: number | null;
  readonly source_label: string | undefined;
}

export interface OwnershipBreakdown {
  /** Free-float denominator: shares_outstanding − treasury_shares. */
  readonly denominator: number;
  readonly slices: readonly OwnershipSlice[];
  /** Treasury memo line — uses TOTAL outstanding as denominator. */
  readonly treasury: OwnershipSlice;
  /** True when slices sum past 100% (rounding or stale data). */
  readonly has_overflow: boolean;
}

/**
 * Coerce a Decimal-as-string or number to a ``number`` share count.
 * Returns ``null`` for null / undefined / blank / non-numeric input.
 *
 * Uses ``Number()`` rather than ``parseFloat`` so input like
 * ``"1234abc"`` returns ``NaN`` (caught + mapped to null) rather than
 * silently parsing to ``1234``.
 */
export function parseShareCount(value: string | number | null | undefined): number | null {
  if (value === null || value === undefined) return null;
  if (typeof value === "number") {
    return Number.isFinite(value) ? value : null;
  }
  const trimmed = value.trim();
  if (trimmed === "") return null;
  const n = Number(trimmed);
  return Number.isFinite(n) ? n : null;
}

/**
 * Compute the ownership breakdown.
 *
 * Returns ``null`` when ``shares_outstanding`` is missing — the card
 * cannot derive any slice without a denominator.
 */
export function computeOwnership(input: OwnershipInputs): OwnershipBreakdown | null {
  if (input.shares_outstanding === null || input.shares_outstanding <= 0) return null;

  const treasury = input.treasury_shares ?? 0;
  const denominator = Math.max(0, input.shares_outstanding - treasury);
  if (denominator <= 0) return null;

  const sliceFrom = (label: string, slice: OwnershipSliceInput): OwnershipSlice => ({
    label,
    shares: slice.shares,
    pct: slice.shares === null ? null : slice.shares / denominator,
    source_label: slice.source_label,
  });

  const institutions = sliceFrom("Institutions", input.institutions);
  const etfs = sliceFrom("ETFs", input.etfs);
  const insiders = sliceFrom("Insiders", input.insiders);

  // Unallocated is residual = (1 − Σ slice_pct). Only meaningful
  // when every slice has a known share count; otherwise the
  // residual silently absorbs the unknown slices and overstates
  // genuine "unallocated equity". Render as null/"—" instead of
  // coercing null inputs to 0 — Codex caught this on PR review.
  const has_unknown_slice =
    institutions.shares === null || etfs.shares === null || insiders.shares === null;
  const allocated_pct =
    (institutions.pct ?? 0) + (etfs.pct ?? 0) + (insiders.pct ?? 0);
  const has_overflow = !has_unknown_slice && allocated_pct > 1;

  const unallocated_pct = has_unknown_slice ? null : Math.max(0, 1 - allocated_pct);
  const unallocated_shares =
    unallocated_pct === null ? null : Math.round(unallocated_pct * denominator);

  const unallocated: OwnershipSlice = {
    label: "Unallocated",
    shares: unallocated_shares,
    pct: unallocated_pct,
    source_label: has_unknown_slice ? "needs full slice coverage" : "residual",
  };

  return {
    denominator,
    slices: [institutions, etfs, insiders, unallocated],
    treasury: {
      label: "Treasury",
      shares: input.treasury_shares,
      pct: input.treasury_shares === null ? null : treasury / input.shares_outstanding,
      source_label: "10-K cover",
    },
    has_overflow,
  };
}

/**
 * Sum the latest post-transaction shares across distinct insider
 * filers. Insider data ships per-transaction; the slice contract
 * needs the most recent state per filer summed across the operator
 * group.
 *
 * Per the ownership-card spec: "Insiders (most-recent
 * post-transaction holdings from insider_transactions)". One row
 * per filer; pick the row with the latest ``txn_date`` per
 * ``filer_cik`` (or ``filer_name`` when CIK is null).
 */
export interface InsiderHoldingRow {
  readonly filer_cik: string | null;
  readonly filer_name: string;
  readonly txn_date: string;
  readonly post_transaction_shares: string | null;
  readonly is_derivative: boolean;
}

export function aggregateInsiderHoldings(
  rows: readonly InsiderHoldingRow[],
): number | null {
  // Latest non-derivative post-transaction-shares per filer.
  // Derivative positions (options) are excluded — same posture as
  // the institutional slice's PUT/CALL exclusion.
  const latestByFiler = new Map<string, { txn_date: string; shares: number }>();

  for (const row of rows) {
    if (row.is_derivative) continue;
    const shares = parseShareCount(row.post_transaction_shares);
    if (shares === null) continue;
    const key = row.filer_cik ?? `name:${row.filer_name}`;
    const existing = latestByFiler.get(key);
    if (existing === undefined || row.txn_date > existing.txn_date) {
      latestByFiler.set(key, { txn_date: row.txn_date, shares });
    }
  }

  if (latestByFiler.size === 0) return null;
  let total = 0;
  for (const entry of latestByFiler.values()) total += entry.shares;
  return total;
}

/**
 * Format a fractional ratio (0..1) as ``XX.XX%`` for display.
 * ``null`` -> ``"—"``. Used by the card.
 */
export function formatPct(pct: number | null): string {
  if (pct === null || !Number.isFinite(pct)) return "—";
  return `${(pct * 100).toFixed(2)}%`;
}

/**
 * Format an absolute share count with thousands separators.
 * ``null`` -> ``"—"``.
 */
export function formatShares(shares: number | null): string {
  if (shares === null || !Number.isFinite(shares)) return "—";
  return shares.toLocaleString("en-US", { maximumFractionDigits: 0 });
}

export interface TopHolders {
  /** Top ``n`` holders by parsed share count, largest-first. */
  readonly shown: readonly OwnershipHolder[];
  /** Count of positive-share holders beyond the top ``n`` (drives the
   *  "+N more" affordance). Never negative. */
  readonly remaining: number;
}

/**
 * Select the top ``n`` holders by share count for a memo overlay
 * (#1627 funds overlay). Holders with null / non-positive / unparseable
 * share counts are dropped first (same skip predicate the chart uses),
 * then the rest are sorted largest-first. Pure + table-tested — the
 * overlay renders ``shown`` as rows and ``remaining`` as a "+N more"
 * line. Does NOT mutate the input array.
 */
export function topHoldersByShares(
  holders: readonly OwnershipHolder[],
  n: number,
): TopHolders {
  const positive = holders.filter((h) => {
    const shares = parseShareCount(h.shares);
    return shares !== null && shares > 0;
  });
  const sorted = [...positive].sort(
    (a, b) => (parseShareCount(b.shares) ?? 0) - (parseShareCount(a.shares) ?? 0),
  );
  const shown = sorted.slice(0, Math.max(0, n));
  return { shown, remaining: sorted.length - shown.length };
}

/**
 * Empty-state copy for a ``no_data`` payload whose denominator EXISTS but is
 * unusable, or ``null`` when the no_data state is the ordinary "absent" case
 * (each surface keeps its own absent-case copy; this is the single source of
 * truth for the suppressed-denominator reasons).
 *
 * Three reasons, all of which must avoid telling the operator to trigger a
 * fundamentals sync — that instruction is futile for each of them:
 *
 * - ``stale_denominator`` (#1581) — a figure is on file but too old to divide
 *   by. Cause-agnostic copy: it may be the dual-class dimension-only trap
 *   (BRK.B's newest un-dimensioned count is 2011) or an ingest-coverage gap, so
 *   it states only what we know. A sync re-fetches the same ancient row.
 * - ``partial_class_denominator`` (#2232) — a FRESH figure is on file but it
 *   does not cover the whole entity, proved by a single disclosed holder
 *   exceeding it. A sync re-fetches the same dimension-stripped companyfacts
 *   payload (sec-edgar §7.17).
 * - ``superseded_denominator`` (#2232) — a holder's position dated AFTER the
 *   figure is larger than the whole figure: shares were issued since or the
 *   count was filed wrongly. A sync re-fetches the same count.
 *
 * ⚠ Branch on ``noDataReason``, never on ``sharesOutstandingAsOf``. Until #2232
 * this function inferred "stale" from a non-null as_of on a no_data payload,
 * which silently mis-labels the second reason (it carries a fresh as_of too).
 * The as_of argument survives ONLY as the back-compat fallback for a payload
 * predating the ``no_data_reason`` field.
 */
export function ownershipSuppressedDenominatorCopy(
  bannerState: OwnershipCoverageState,
  noDataReason: OwnershipRollupResponse["no_data_reason"],
  sharesOutstandingAsOf: string | null,
): string | null {
  if (bannerState !== "no_data") return null;
  const reason =
    noDataReason ?? (sharesOutstandingAsOf !== null ? "stale_denominator" : null);
  if (reason === "stale_denominator") {
    return "Shares-outstanding figure on file is too stale to use as a denominator — ownership percentages are suppressed until a current figure is ingested (next SEC filing or fundamentals refresh).";
  }
  if (reason === "partial_class_denominator") {
    return "Shares-outstanding figure on file does not cover the whole company — a single disclosed holder already reports more shares than it contains, so ownership percentages are suppressed until an entity-wide share count is on file.";
  }
  if (reason === "superseded_denominator") {
    return "A holder reported owning more shares than the shares-outstanding figure on file contains, after that figure's date — shares were issued since or the count was filed wrongly, so ownership percentages are suppressed until the issuer files a newer share count.";
  }
  return null;
}

/** Warning-bar copy when pie-wedge totals exceed shares outstanding (#2226).
 *
 * Shared by the instrument panel and the ownership page so the two surfaces
 * cannot drift. Returns ``null`` when the pie is not oversubscribed.
 *
 * ⚠ Do not name a cause the server did not attribute. The copy this replaced
 * told every oversubscribed instrument "stale 13F quarter + fresh Form 4 /
 * 13D — awaiting next 13F cycle"; measured 2026-09-23, that mix explained a
 * minority of the 1,888 cases and none of them resolve at the next cycle. The
 * one cause the server attributes from data is short-lending
 * (``short_interest_cover``): Form 13F reports long positions only and a
 * lender keeps reporting loaned shares (SEC 13F FAQ Q41/Q42), so the buyer of
 * a shorted share and its lender both report it. Its ABSENCE is not a
 * negative — no FINRA figure in window and a figure too small are both
 * ``null`` — so the generic copy makes no short-interest claim.
 */
export function oversubscribedCopy(
  residual: OwnershipRollupResponse["residual"],
): string | null {
  if (!residual.oversubscribed) return null;
  const cover = residual.short_interest_cover ?? null;
  if (cover !== null) {
    return `Category totals exceed shares outstanding by ${formatShares(parseShareCount(cover.overage_shares))} shares — within FINRA short interest of ${formatShares(parseShareCount(cover.short_interest_shares))} (settlement ${cover.settlement_date}). Shares lent to short sellers are reported on Form 13F by both the lender and the buyer, so institutional totals can legitimately exceed shares outstanding. Public float cannot be derived from filings here.`;
  }
  return "Category totals exceed shares outstanding, so public float cannot be derived from filings here. Known contributors: shares lent to short sellers (reported on Form 13F by both lender and buyer), holdings from filers that have stopped filing, and the same shares attributed to several reporting persons.";
}
