import { describe, expect, it } from "vitest";

import type { HeatmapItem } from "@/api/heatmap";
import {
  buildTreemap,
  cellColor,
  divergingColor,
  NO_DATA_COLOR,
  NO_SECTOR_LABEL,
} from "@/lib/heatmap";

function item(over: Partial<HeatmapItem>): HeatmapItem {
  return {
    instrument_id: 1,
    symbol: "AAA",
    company_name: "Aaa Inc",
    gics_sector: "Financials",
    market_cap: 100,
    pct_change: 0.01,
    pct_source: "close",
    price: 10,
    currency: "USD",
    total_score: 0.7,
    data_completeness: 0.9,
    ...over,
  };
}

describe("buildTreemap", () => {
  it("groups by sector, sizes cells by market cap, largest sector first", () => {
    const tree = buildTreemap(
      [
        item({ symbol: "A", gics_sector: "Financials", market_cap: 10 }),
        item({ symbol: "B", gics_sector: "Energy", market_cap: 500 }),
        item({ symbol: "C", gics_sector: "Financials", market_cap: 20 }),
      ],
      "day_change",
    );
    expect(tree.map((s) => s.name)).toEqual(["Energy", "Financials"]);
    expect(tree[1]?.children.map((c) => [c.name, c.size])).toEqual([
      ["A", 10],
      ["C", 20],
    ]);
  });

  it("puts an unmapped sector under Unclassified", () => {
    const tree = buildTreemap([item({ gics_sector: null })], "day_change");
    expect(tree[0]?.name).toBe(NO_SECTOR_LABEL);
  });

  it("draws a cell with no market cap at the smallest real cap so it stays visible", () => {
    const tree = buildTreemap(
      [item({ symbol: "A", market_cap: 40 }), item({ symbol: "N", market_cap: null })],
      "completeness",
    );
    const sizes = Object.fromEntries((tree[0]?.children ?? []).map((c) => [c.name, c.size]));
    expect(sizes).toEqual({ A: 40, N: 40 });
  });
});

describe("cellColor", () => {
  it("is grey when day change is missing, not neutral", () => {
    expect(cellColor(item({ pct_change: null }), "day_change")).toBe(NO_DATA_COLOR);
    expect(cellColor(item({ pct_change: 0 }), "day_change")).not.toBe(NO_DATA_COLOR);
  });

  it("is grey when the score or completeness lens has no value", () => {
    expect(cellColor(item({ total_score: null }), "score")).toBe(NO_DATA_COLOR);
    expect(cellColor(item({ data_completeness: null }), "completeness")).toBe(NO_DATA_COLOR);
  });

  it("runs red for a fall and green for a rise, saturating at the ends", () => {
    expect(cellColor(item({ pct_change: -0.2 }), "day_change")).toBe(divergingColor(-1));
    expect(cellColor(item({ pct_change: 0.2 }), "day_change")).toBe(divergingColor(1));
    expect(divergingColor(-1)).toBe("rgb(185, 28, 28)");
    expect(divergingColor(1)).toBe("rgb(21, 128, 61)");
  });
});
