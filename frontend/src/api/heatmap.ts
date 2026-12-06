import { apiFetch } from "@/api/client";

/** Which instruments the heat map draws (#1912). */
export type HeatmapScope = "universe" | "portfolio" | "watchlist" | "top_score";

export interface HeatmapItem {
  instrument_id: number;
  symbol: string;
  company_name: string;
  // Real GICS sector from the SEC SIC; null when unmapped.
  gics_sector: string | null;
  // Cell size. Null = no published market cap (drawn at a floor size).
  market_cap: number | null;
  // Fraction (-0.015 = -1.5%). Null = no verified change (grey).
  pct_change: number | null;
  pct_source: "quote" | "close" | null;
  // Native price, never FX-converted.
  price: number | null;
  currency: string | null;
  total_score: number | null;
  data_completeness: number | null;
}

export interface HeatmapResponse {
  scope: HeatmapScope;
  model_version: string;
  scored_at: string | null;
  items: HeatmapItem[];
  total_in_scope: number;
  omitted_count: number;
  without_market_cap: number;
}

export async function fetchHeatmap(scope: HeatmapScope, topN = 100): Promise<HeatmapResponse> {
  const params = new URLSearchParams({ scope });
  if (scope === "top_score") params.set("top_n", String(topN));
  return apiFetch<HeatmapResponse>(`/rankings/heatmap?${params.toString()}`);
}
