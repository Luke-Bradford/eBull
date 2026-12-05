/**
 * Universe heat map rules (#1912): grouping, sizing and colour. Pure, no React.
 *
 * Size is market cap, grouped into GICS sector blocks. Colour is one of three lenses; a cell with no value for the
 * chosen lens is grey, so a coverage hole is visible instead of reading as "flat".
 */
import type { HeatmapItem } from "@/api/heatmap";

export type ColorBy = "day_change" | "score" | "completeness";

export const NO_SECTOR_LABEL = "Unclassified";

/** Flat grey: "no data for this lens". Distinct from the pale neutral at the middle of the scale. */
export const NO_DATA_COLOR = "#6b7280";

// Day change saturates at ±3%: the colour tells direction and rough size, the tooltip tells the number.
export const DAY_CHANGE_SATURATION = 0.03;

const RED: [number, number, number] = [185, 28, 28];
const MID: [number, number, number] = [243, 244, 246];
const GREEN: [number, number, number] = [21, 128, 61];

function mix(a: [number, number, number], b: [number, number, number], t: number): string {
  const [r, g, bl] = a.map((v, i) => Math.round(v + ((b[i] ?? v) - v) * t));
  return `rgb(${r}, ${g}, ${bl})`;
}

/** Red (-1) through pale neutral (0) to green (+1). */
export function divergingColor(t: number): string {
  const x = Math.max(-1, Math.min(1, t));
  return x < 0 ? mix(MID, RED, -x) : mix(MID, GREEN, x);
}

/** The value a lens reads from a row, normalised to [-1, 1]; null when the row has none. */
export function lensPosition(item: HeatmapItem, by: ColorBy): number | null {
  switch (by) {
    case "day_change":
      return item.pct_change === null ? null : item.pct_change / DAY_CHANGE_SATURATION;
    case "score":
      // Scores and completeness are 0..1; 0.5 is the neutral middle.
      return item.total_score === null ? null : (item.total_score - 0.5) * 2;
    case "completeness":
      return item.data_completeness === null ? null : (item.data_completeness - 0.5) * 2;
  }
}

export function cellColor(item: HeatmapItem, by: ColorBy): string {
  const t = lensPosition(item, by);
  return t === null || Number.isNaN(t) ? NO_DATA_COLOR : divergingColor(t);
}

export interface HeatLeaf {
  name: string; // symbol
  size: number;
  fill: string;
  item: HeatmapItem;
}

export interface HeatSector {
  name: string;
  children: HeatLeaf[];
}

/**
 * Sector blocks, largest first, each with its cells. A cell with no market cap is drawn at the smallest real cap in
 * the set so it stays visible (and clickable) instead of vanishing from the lens that is meant to expose it.
 */
export function buildTreemap(items: readonly HeatmapItem[], by: ColorBy): HeatSector[] {
  const caps = items.map((i) => i.market_cap).filter((c): c is number => c !== null && c > 0);
  const floor = caps.length > 0 ? Math.min(...caps) : 1;
  const groups = new Map<string, HeatLeaf[]>();
  for (const item of items) {
    const sector = item.gics_sector ?? NO_SECTOR_LABEL;
    const leaf: HeatLeaf = {
      name: item.symbol,
      size: item.market_cap !== null && item.market_cap > 0 ? item.market_cap : floor,
      fill: cellColor(item, by),
      item,
    };
    const list = groups.get(sector);
    if (list) list.push(leaf);
    else groups.set(sector, [leaf]);
  }
  const total = (s: HeatSector) => s.children.reduce((sum, c) => sum + c.size, 0);
  return [...groups.entries()]
    .map(([name, children]) => ({ name, children }))
    .sort((a, b) => total(b) - total(a));
}
