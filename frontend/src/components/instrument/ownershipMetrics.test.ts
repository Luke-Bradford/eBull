import { describe, expect, it } from "vitest";

import type { OwnershipHolder } from "@/api/ownership";

import {
  aggregateInsiderHoldings,
  computeOwnership,
  formatPct,
  formatShares,
  oversubscribedCopy,
  ownershipSuppressedDenominatorCopy,
  parseShareCount,
  topHoldersByShares,
} from "./ownershipMetrics";

describe("topHoldersByShares (#1627 funds overlay)", () => {
  function _h(name: string, shares: string, cik: string | null = null): OwnershipHolder {
    return {
      filer_cik: cik,
      filer_name: name,
      shares,
      pct_outstanding: "0.01",
      winning_source: "nport",
      winning_accession: "0000000000-26-000001",
      winning_edgar_url: null,
      as_of_date: "2026-03-31",
      filer_type: null,
      dropped_sources: [],
    };
  }

  it("returns the top n by shares, largest-first, with the remainder count", () => {
    const { shown, remaining } = topHoldersByShares(
      [_h("Small", "100"), _h("Biggest", "900"), _h("Middle", "500")],
      2,
    );
    expect(shown.map((h) => h.filer_name)).toEqual(["Biggest", "Middle"]);
    expect(remaining).toBe(1);
  });

  it("drops null / zero / unparseable share counts before ranking", () => {
    const { shown, remaining } = topHoldersByShares(
      [_h("Good", "300"), _h("Zero", "0"), _h("Bad", "not-a-number")],
      8,
    );
    expect(shown.map((h) => h.filer_name)).toEqual(["Good"]);
    expect(remaining).toBe(0);
  });

  it("returns remaining 0 when n covers every positive holder", () => {
    const { shown, remaining } = topHoldersByShares([_h("A", "10"), _h("B", "20")], 8);
    expect(shown).toHaveLength(2);
    expect(remaining).toBe(0);
  });

  it("does not mutate the input array", () => {
    const holders = [_h("A", "10"), _h("B", "20")];
    const before = holders.map((h) => h.filer_name);
    topHoldersByShares(holders, 1);
    expect(holders.map((h) => h.filer_name)).toEqual(before);
  });

  it("handles an empty array", () => {
    const { shown, remaining } = topHoldersByShares([], 8);
    expect(shown).toHaveLength(0);
    expect(remaining).toBe(0);
  });
});

describe("parseShareCount", () => {
  it("returns null for null / undefined / blank", () => {
    expect(parseShareCount(null)).toBeNull();
    expect(parseShareCount(undefined)).toBeNull();
    expect(parseShareCount("")).toBeNull();
    expect(parseShareCount("   ")).toBeNull();
  });

  it("returns null for non-numeric strings", () => {
    expect(parseShareCount("not-a-number")).toBeNull();
    expect(parseShareCount("1234abc")).toBeNull();
  });

  it("parses Decimal-style strings emitted by the API", () => {
    expect(parseShareCount("1000000")).toBe(1_000_000);
    expect(parseShareCount("1000000.0000")).toBe(1_000_000);
    expect(parseShareCount("1.5")).toBe(1.5);
  });

  it("passes finite numbers through", () => {
    expect(parseShareCount(42)).toBe(42);
    expect(parseShareCount(0)).toBe(0);
  });

  it("rejects non-finite numbers", () => {
    expect(parseShareCount(Number.NaN)).toBeNull();
    expect(parseShareCount(Number.POSITIVE_INFINITY)).toBeNull();
  });
});

describe("computeOwnership", () => {
  it("returns null when shares_outstanding is missing", () => {
    expect(
      computeOwnership({
        shares_outstanding: null,
        treasury_shares: 0,
        institutions: { shares: 100 },
        etfs: { shares: 50 },
        insiders: { shares: 25 },
      }),
    ).toBeNull();
  });

  it("returns null when shares_outstanding is zero or negative", () => {
    expect(
      computeOwnership({
        shares_outstanding: 0,
        treasury_shares: 0,
        institutions: { shares: 100 },
        etfs: { shares: 50 },
        insiders: { shares: 25 },
      }),
    ).toBeNull();
  });

  it("computes free-float denominator as outstanding − treasury", () => {
    const r = computeOwnership({
      shares_outstanding: 1000,
      treasury_shares: 100,
      institutions: { shares: 0 },
      etfs: { shares: 0 },
      insiders: { shares: 0 },
    });
    expect(r).not.toBeNull();
    expect(r!.denominator).toBe(900);
  });

  it("computes per-slice percentages against the float denominator", () => {
    const r = computeOwnership({
      shares_outstanding: 1000,
      treasury_shares: 0,
      institutions: { shares: 350 },
      etfs: { shares: 200 },
      insiders: { shares: 100 },
    });
    expect(r).not.toBeNull();
    const slices = r!.slices;
    expect(slices[0]!.label).toBe("Institutions");
    expect(slices[0]!.pct).toBeCloseTo(0.35);
    expect(slices[1]!.label).toBe("ETFs");
    expect(slices[1]!.pct).toBeCloseTo(0.2);
    expect(slices[2]!.label).toBe("Insiders");
    expect(slices[2]!.pct).toBeCloseTo(0.1);
  });

  it("residual lands in the Unallocated slice", () => {
    const r = computeOwnership({
      shares_outstanding: 1000,
      treasury_shares: 0,
      institutions: { shares: 350 },
      etfs: { shares: 200 },
      insiders: { shares: 100 },
    });
    expect(r).not.toBeNull();
    const unallocated = r!.slices[3]!;
    expect(unallocated.label).toBe("Unallocated");
    expect(unallocated.pct).toBeCloseTo(0.35);
    // Slice percentages sum to ~100% (rounding tolerance).
    const total = r!.slices.reduce((a, s) => a + (s.pct ?? 0), 0);
    expect(total).toBeCloseTo(1, 4);
  });

  it("missing per-slice input renders as pct=null, not 0", () => {
    const r = computeOwnership({
      shares_outstanding: 1000,
      treasury_shares: 0,
      institutions: { shares: null },
      etfs: { shares: 200 },
      insiders: { shares: null },
    });
    expect(r).not.toBeNull();
    expect(r!.slices[0]!.pct).toBeNull();
    expect(r!.slices[1]!.pct).toBeCloseTo(0.2);
    expect(r!.slices[2]!.pct).toBeNull();
    // Unallocated must be null when some inputs are missing — we
    // cannot distinguish "genuinely unallocated equity" from
    // "unknown institutional / insider float". Pre-fix this
    // silently absorbed the unknown slices into Unallocated and
    // produced a misleading shares column.
    expect(r!.slices[3]!.pct).toBeNull();
    expect(r!.slices[3]!.shares).toBeNull();
  });

  it("Unallocated shares are computed when every slice is populated", () => {
    const r = computeOwnership({
      shares_outstanding: 1000,
      treasury_shares: 0,
      institutions: { shares: 350 },
      etfs: { shares: 200 },
      insiders: { shares: 100 },
    });
    expect(r).not.toBeNull();
    expect(r!.slices[3]!.shares).toBe(350);
    expect(r!.slices[3]!.pct).toBeCloseTo(0.35);
  });

  it("flags overflow when slices sum past 100%", () => {
    const r = computeOwnership({
      shares_outstanding: 1000,
      treasury_shares: 0,
      institutions: { shares: 600 },
      etfs: { shares: 500 },
      insiders: { shares: 50 },
    });
    expect(r).not.toBeNull();
    expect(r!.has_overflow).toBe(true);
    // Unallocated clamped to 0.
    expect(r!.slices[3]!.pct).toBe(0);
  });

  it("treasury slice uses TOTAL outstanding as denominator (memo line)", () => {
    const r = computeOwnership({
      shares_outstanding: 1000,
      treasury_shares: 100,
      institutions: { shares: 0 },
      etfs: { shares: 0 },
      insiders: { shares: 0 },
    });
    expect(r).not.toBeNull();
    expect(r!.treasury.shares).toBe(100);
    // 100 / 1000 = 10% (NOT 100 / 900 = 11.1%).
    expect(r!.treasury.pct).toBeCloseTo(0.1);
  });

  it("treasury defaults to zero when missing — slices still compute", () => {
    const r = computeOwnership({
      shares_outstanding: 1000,
      treasury_shares: null,
      institutions: { shares: 350 },
      etfs: { shares: 200 },
      insiders: { shares: 100 },
    });
    expect(r).not.toBeNull();
    expect(r!.denominator).toBe(1000);
    expect(r!.treasury.shares).toBeNull();
    expect(r!.treasury.pct).toBeNull();
  });
});

describe("aggregateInsiderHoldings", () => {
  it("returns null on empty rows", () => {
    expect(aggregateInsiderHoldings([])).toBeNull();
  });

  it("sums latest post-transaction shares per filer", () => {
    const rows = [
      {
        filer_cik: "0000111",
        filer_name: "Alice",
        txn_date: "2024-12-01",
        post_transaction_shares: "100",
        is_derivative: false,
      },
      {
        filer_cik: "0000111",
        filer_name: "Alice",
        txn_date: "2024-12-15",
        post_transaction_shares: "150", // newer — wins
        is_derivative: false,
      },
      {
        filer_cik: "0000222",
        filer_name: "Bob",
        txn_date: "2024-11-20",
        post_transaction_shares: "300",
        is_derivative: false,
      },
    ];
    expect(aggregateInsiderHoldings(rows)).toBe(450); // 150 + 300
  });

  it("excludes derivative positions", () => {
    const rows = [
      {
        filer_cik: "0000111",
        filer_name: "Alice",
        txn_date: "2024-12-15",
        post_transaction_shares: "100",
        is_derivative: false,
      },
      {
        filer_cik: "0000111",
        filer_name: "Alice",
        txn_date: "2024-12-15",
        post_transaction_shares: "9999",
        is_derivative: true, // ignored
      },
    ];
    expect(aggregateInsiderHoldings(rows)).toBe(100);
  });

  it("falls back to filer_name when filer_cik is null", () => {
    const rows = [
      {
        filer_cik: null,
        filer_name: "Cathy",
        txn_date: "2024-12-15",
        post_transaction_shares: "75",
        is_derivative: false,
      },
      {
        filer_cik: null,
        filer_name: "Cathy",
        txn_date: "2024-11-15",
        post_transaction_shares: "10000", // older — ignored
        is_derivative: false,
      },
    ];
    expect(aggregateInsiderHoldings(rows)).toBe(75);
  });

  it("returns null when every row's shares are unparseable", () => {
    const rows = [
      {
        filer_cik: "0000111",
        filer_name: "Alice",
        txn_date: "2024-12-15",
        post_transaction_shares: null,
        is_derivative: false,
      },
    ];
    expect(aggregateInsiderHoldings(rows)).toBeNull();
  });
});

describe("formatPct + formatShares", () => {
  it("formatPct renders fractional ratio as XX.XX%", () => {
    expect(formatPct(0.3525)).toBe("35.25%");
    expect(formatPct(0.1)).toBe("10.00%");
    expect(formatPct(0)).toBe("0.00%");
  });

  it("formatPct renders null and non-finite as em-dash", () => {
    expect(formatPct(null)).toBe("—");
    expect(formatPct(Number.NaN)).toBe("—");
    expect(formatPct(Number.POSITIVE_INFINITY)).toBe("—");
  });

  it("formatShares renders integer with thousands separators", () => {
    expect(formatShares(1_234_567)).toBe("1,234,567");
    expect(formatShares(0)).toBe("0");
  });

  it("formatShares renders null and NaN as em-dash", () => {
    expect(formatShares(null)).toBe("—");
    expect(formatShares(Number.NaN)).toBe("—");
  });
});

describe("ownershipSuppressedDenominatorCopy (#1581, #2232)", () => {
  it("returns the stale-denominator copy for reason=stale_denominator", () => {
    const copy = ownershipSuppressedDenominatorCopy(
      "no_data",
      "stale_denominator",
      "2011-04-29",
    );
    expect(copy).not.toBeNull();
    expect(copy).toContain("too stale");
    // Cause-agnostic: must not claim multi-class, must not push a sync (futile
    // for the dual-class trap — re-fetches the same ancient row).
    expect(copy!.toLowerCase()).not.toContain("multi-class");
    expect(copy!.toLowerCase()).not.toContain("trigger a fundamentals sync");
  });

  it("returns null (use the surface's own absent copy) for reason=absent", () => {
    expect(ownershipSuppressedDenominatorCopy("no_data", "absent", null)).toBeNull();
  });

  it("returns null outside no_data even when a reason is present", () => {
    // The empty branch also fires when inputs/rings are null on a non-no_data
    // payload; neither the reason nor the as_of is a suppression signal then.
    expect(
      ownershipSuppressedDenominatorCopy("green", "stale_denominator", "2011-04-29"),
    ).toBeNull();
  });

  it("#2232: partial_class_denominator gets its OWN copy, not the stale one", () => {
    // The whole point of the explicit reason. This payload carries a FRESH as_of
    // (2026-03-31), so the pre-#2232 as_of inference would have called it stale.
    const copy = ownershipSuppressedDenominatorCopy(
      "no_data",
      "partial_class_denominator",
      "2026-03-31",
    );
    expect(copy).not.toBeNull();
    expect(copy!.toLowerCase()).not.toContain("too stale");
    expect(copy).toContain("does not cover the whole company");
    // Same prohibition as #1581 — a sync re-fetches the same dimension-stripped
    // companyfacts payload, so telling the operator to run one is a dead end.
    expect(copy!.toLowerCase()).not.toContain("trigger a fundamentals sync");
  });

  it("#2232: superseded_denominator gets its OWN copy, not the stale or partial one", () => {
    const copy = ownershipSuppressedDenominatorCopy(
      "no_data",
      "superseded_denominator",
      "2025-12-31",
    );
    expect(copy).not.toBeNull();
    expect(copy).toContain("more shares than");
    expect(copy!.toLowerCase()).not.toContain("too stale");
    expect(copy).not.toContain("does not cover the whole company");
    expect(copy!.toLowerCase()).not.toContain("trigger a fundamentals sync");
  });

  it("falls back to the as_of inference when the payload predates no_data_reason", () => {
    // Back-compat: an undefined/null reason on a no_data payload that still
    // carries an as_of is the pre-#2232 stale case.
    expect(
      ownershipSuppressedDenominatorCopy("no_data", undefined, "2011-04-29"),
    ).toContain("too stale");
    expect(ownershipSuppressedDenominatorCopy("no_data", null, null)).toBeNull();
  });
});

describe("oversubscribedCopy (#2226)", () => {
  const base = {
    shares: "0",
    pct_outstanding: "0",
    label: "Public / unattributed",
    tooltip: "",
  };

  it("returns null when the pie is not oversubscribed", () => {
    expect(oversubscribedCopy({ ...base, oversubscribed: false })).toBeNull();
  });

  it("names short lending only when the server attributed it", () => {
    const copy = oversubscribedCopy({
      ...base,
      oversubscribed: true,
      short_interest_cover: {
        short_interest_shares: "1500000",
        settlement_date: "2026-06-30",
        overage_shares: "1200000",
      },
    });
    expect(copy).toContain("1,200,000");
    expect(copy).toContain("1,500,000");
    expect(copy).toContain("2026-06-30");
    expect(copy).toContain("lender and the buyer");
  });

  it("never asserts the retired stale-13F cause", () => {
    for (const cover of [null, undefined]) {
      const copy = oversubscribedCopy({ ...base, oversubscribed: true, short_interest_cover: cover });
      expect(copy).not.toBeNull();
      expect(copy).not.toMatch(/stale 13F|snapshot lag|next 13F cycle/i);
      // null cover can mean "no FINRA figure", so the copy must not claim SI is insufficient.
      expect(copy).not.toMatch(/does not cover/i);
    }
  });
});
