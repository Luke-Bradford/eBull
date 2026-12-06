/**
 * Summary strip for the fundamentals drill (#2183): six headline figures,
 * each with its year-over-year change and a sparkline, answering "how is
 * this business doing" before the reader scrolls into the nine charts.
 *
 * All numbers come from `buildSummary` (lib/fundamentalsMetrics), which
 * reuses the detail charts' own derivations. A tile with no data shows "—"
 * and its coverage, so sparse history reads as missing, not flat.
 */

import type { JSX } from "react";

import { Sparkline } from "@/components/instrument/Sparkline";
import { formatBigMoney, formatBigNumber } from "@/lib/format";
import type { SummaryTile } from "@/lib/fundamentalsMetrics";

export interface FundamentalsSummaryProps {
  readonly tiles: ReadonlyArray<SummaryTile>;
  readonly currency: string | null;
  readonly basis: "quarterly" | "annual";
}

function formatMoney(n: number | null, currency: string | null): string {
  return currency === null ? formatBigNumber(n) : formatBigMoney(n, currency);
}

function formatValue(t: SummaryTile, currency: string | null): string {
  if (t.latest === null) return "—";
  return t.unit === "pct" ? `${t.latest.toFixed(1)}%` : formatMoney(t.latest, currency);
}

function formatDelta(t: SummaryTile, currency: string | null): string | null {
  if (t.delta === null) return null;
  const sign = t.delta > 0 ? "+" : t.delta < 0 ? "−" : "";
  const mag = Math.abs(t.delta);
  if (t.deltaKind === "pct") return `${sign}${mag.toFixed(1)}% YoY`;
  if (t.deltaKind === "pp") return `${sign}${mag.toFixed(1)} pp YoY`;
  return `${sign}${formatMoney(mag, currency)} YoY`;
}

function toneClass(t: SummaryTile): string {
  if (t.delta === null || t.delta === 0) return "text-slate-500 dark:text-slate-400";
  const good = t.higherIsBetter ? t.delta > 0 : t.delta < 0;
  return good
    ? "text-emerald-600 dark:text-emerald-400"
    : "text-red-600 dark:text-red-400";
}

function periodLabel(iso: string | null, basis: "quarterly" | "annual"): string {
  if (iso === null) return "no data";
  return `${basis === "annual" ? "FY" : "Qtr"} to ${iso}`;
}

export function FundamentalsSummary({
  tiles,
  currency,
  basis,
}: FundamentalsSummaryProps): JSX.Element {
  return (
    <section
      aria-label="Summary"
      data-testid="fundamentals-summary"
      className="grid grid-cols-2 gap-x-6 gap-y-4 border-b border-slate-200 pb-4 dark:border-slate-800 md:grid-cols-3 lg:grid-cols-6"
    >
      {tiles.map((t) => {
        const delta = formatDelta(t, currency);
        return (
          <a
            key={t.key}
            href={`#fundamentals-band-${t.band}`}
            data-testid={`summary-tile-${t.key}`}
            className="block min-w-0 hover:bg-slate-50 dark:hover:bg-slate-900"
          >
            <div className="text-[11px] font-semibold uppercase tracking-wide text-slate-500">
              {t.label}
            </div>
            <div className="mt-0.5 text-xl font-semibold tabular-nums text-slate-900 dark:text-slate-100">
              {formatValue(t, currency)}
            </div>
            <div className={`text-xs tabular-nums ${toneClass(t)}`}>
              {delta ?? (t.latest === null ? "—" : "no year-ago period")}
            </div>
            <Sparkline
              values={t.series}
              width={110}
              height={28}
              className={toneClass(t)}
              formatValue={(v) =>
                t.unit === "pct" ? `${v.toFixed(1)}%` : formatMoney(v, currency)
              }
            />
            <div className="text-[10px] text-slate-500">
              {periodLabel(t.latestPeriodEnd, basis)} · {t.covered} of {t.total} periods
            </div>
          </a>
        );
      })}
    </section>
  );
}
