/**
 * Pure shaping for the app-shell status bar (#317).
 */
import type { CalendarEvents, LayerHealthResponse, MarketDayType } from "@/api/types";

export interface MarketStatusView {
  readonly label: string;
  readonly tone: "open" | "closed" | "unknown";
}

const DAY_LABEL: Record<MarketDayType, string> = {
  open: "US OPEN",
  half_day: "US HALF DAY",
  closed: "US CLOSED",
  not_modelled: "US ?",
};

/** Today's US-equity session from the calendar payload; unknown when absent. */
export function marketStatusView(events: CalendarEvents | null): MarketStatusView {
  const row = events?.market_status.find((r) => r.profile === "us_equity");
  const today = row?.week.find((d) => d.date === events?.as_of) ?? row?.week[0];
  if (!today) return { label: "MKT ?", tone: "unknown" };
  const tone =
    today.day_type === "open" || today.day_type === "half_day"
      ? "open"
      : today.day_type === "closed"
        ? "closed"
        : "unknown";
  return { label: DAY_LABEL[today.day_type], tone };
}

/** Newest layer timestamp (ISO) — the last time any data layer refreshed. */
export function lastSyncAt(layers: readonly LayerHealthResponse[]): string | null {
  let best: string | null = null;
  let bestMs = -Infinity;
  for (const l of layers) {
    if (!l.latest) continue;
    const ms = Date.parse(l.latest);
    if (Number.isFinite(ms) && ms > bestMs) {
      bestMs = ms;
      best = l.latest;
    }
  }
  return best;
}
