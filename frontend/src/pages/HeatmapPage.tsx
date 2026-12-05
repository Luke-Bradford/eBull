/**
 * /heatmap — treemap of the tradable universe (#1912).
 *
 * Cell size is market cap, colour is the chosen lens (day change, score or data completeness), blocks are GICS
 * sectors. Grey means "no data for this lens", so the map doubles as a coverage-hole detector. Day change is the
 * live quote when one is fresh, else the last two daily closes. Click a cell to open the instrument.
 */
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { useNavigate } from "react-router-dom";
import { Tooltip, Treemap } from "recharts";

import { fetchHeatmap, type HeatmapItem, type HeatmapScope } from "@/api/heatmap";
import { SectionError, SectionSkeleton } from "@/components/dashboard/Section";
import { EmptyState } from "@/components/states/EmptyState";
import { formatBigMoney, formatMoney, formatNumber, formatPct } from "@/lib/format";
import {
  buildTreemap,
  divergingColor,
  NO_DATA_COLOR,
  type ColorBy,
  type HeatLeaf,
} from "@/lib/heatmap";
import { useAsync } from "@/lib/useAsync";

const SCOPES: ReadonlyArray<{ key: HeatmapScope; label: string }> = [
  { key: "universe", label: "Universe" },
  { key: "portfolio", label: "Portfolio" },
  { key: "watchlist", label: "Watchlist" },
  { key: "top_score", label: "Top 100 by score" },
];

const LENSES: ReadonlyArray<{ key: ColorBy; label: string; low: string; high: string }> = [
  { key: "day_change", label: "Day change", low: "−3%", high: "+3%" },
  { key: "score", label: "Score", low: "0", high: "1" },
  { key: "completeness", label: "Completeness", low: "0", high: "1" },
];

const DEFAULT_LENS = { key: "day_change", label: "Day change", low: "−3%", high: "+3%" } as const;

const MAP_HEIGHT = 640;
// Used before the container is measured (and under jsdom, which has no layout).
const FALLBACK_WIDTH = 1000;
// Cells smaller than this carry no label; the tooltip still names them.
const MIN_LABEL_W = 44;
const MIN_LABEL_H = 22;

interface CellProps {
  x?: number;
  y?: number;
  width?: number;
  height?: number;
  depth?: number;
  name?: string;
  fill?: string;
  item?: HeatmapItem;
  onOpen: (symbol: string) => void;
}

function Cell(props: CellProps): JSX.Element | null {
  const { x = 0, y = 0, width = 0, height = 0, depth = 0, name = "", fill, item, onOpen } = props;
  if (depth === 0) return null;
  if (depth === 1) {
    // Sector block: an outline plus its label in the top-left corner.
    return (
      <g pointerEvents="none">
        <rect x={x} y={y} width={width} height={height} fill="none" stroke="#111827" strokeWidth={2} />
        {width > 70 && height > 18 ? (
          <text x={x + 4} y={y + 12} fontSize={11} fontWeight={600} fill="#111827" stroke="#ffffff" strokeWidth={3} paintOrder="stroke">
            {name}
          </text>
        ) : null}
      </g>
    );
  }
  const showLabel = width >= MIN_LABEL_W && height >= MIN_LABEL_H;
  return (
    <g
      data-testid={`heat-cell-${name}`}
      role="link"
      aria-label={`${name} — open instrument`}
      style={{ cursor: "pointer" }}
      onClick={() => item && onOpen(item.symbol)}
    >
      <rect x={x} y={y} width={width} height={height} fill={fill ?? NO_DATA_COLOR} stroke="#ffffff" strokeWidth={0.5} />
      {showLabel ? (
        <text x={x + width / 2} y={y + height / 2 + 4} textAnchor="middle" fontSize={11} fill="#111827" pointerEvents="none">
          {name}
        </text>
      ) : null}
    </g>
  );
}

function HeatTooltip({ active, payload }: { active?: boolean; payload?: ReadonlyArray<{ payload?: HeatLeaf }> }): JSX.Element | null {
  const item = active ? payload?.[0]?.payload?.item : undefined;
  if (!item) return null;
  const ccy = item.currency ?? "USD";
  return (
    <div className="rounded border border-slate-200 bg-white p-2 text-xs shadow dark:border-slate-700 dark:bg-slate-900">
      <div className="font-semibold text-slate-900 dark:text-slate-100">
        {item.symbol} <span className="font-normal text-slate-500">{item.company_name}</span>
      </div>
      <dl className="mt-1 grid grid-cols-[auto_auto] gap-x-3 gap-y-0.5 text-slate-700 dark:text-slate-300">
        <dt>Price</dt>
        <dd className="text-right tabular-nums">{item.price === null ? "—" : formatMoney(item.price, ccy)}</dd>
        <dt>Day change</dt>
        <dd className="text-right tabular-nums">
          {formatPct(item.pct_change)}
          {item.pct_source === "close" ? " (close)" : ""}
        </dd>
        <dt>Market cap</dt>
        <dd className="text-right tabular-nums">{item.market_cap === null ? "—" : formatBigMoney(item.market_cap, "USD")}</dd>
        <dt>Score</dt>
        <dd className="text-right tabular-nums">{item.total_score === null ? "—" : formatNumber(item.total_score, 2)}</dd>
        <dt>Completeness</dt>
        <dd className="text-right tabular-nums">{item.data_completeness === null ? "—" : formatNumber(item.data_completeness, 2)}</dd>
      </dl>
    </div>
  );
}

function useWidth(): [React.RefObject<HTMLDivElement>, number] {
  const ref = useRef<HTMLDivElement>(null);
  const [width, setWidth] = useState(FALLBACK_WIDTH);
  useEffect(() => {
    const el = ref.current;
    if (el === null || typeof ResizeObserver === "undefined") return;
    const apply = () => {
      const w = el.getBoundingClientRect().width;
      if (w > 0) setWidth(Math.floor(w));
    };
    apply();
    const ro = new ResizeObserver(apply);
    ro.observe(el);
    return () => ro.disconnect();
  }, []);
  return [ref, width];
}

function buttonClass(active: boolean): string {
  return `rounded px-2 py-1 text-xs ${
    active
      ? "bg-sky-600 text-white"
      : "bg-slate-100 text-slate-600 hover:bg-slate-200 dark:bg-slate-800 dark:text-slate-300"
  }`;
}

export function HeatmapPage(): JSX.Element {
  const [scope, setScope] = useState<HeatmapScope>("universe");
  const [by, setBy] = useState<ColorBy>("day_change");
  const navigate = useNavigate();
  const heat = useAsync(
    useCallback(() => fetchHeatmap(scope), [scope]),
    [scope],
  );
  const [wrapRef, width] = useWidth();

  const tree = useMemo(() => (heat.data ? buildTreemap(heat.data.items, by) : []), [heat.data, by]);
  const onOpen = useCallback((symbol: string) => navigate(`/instrument/${encodeURIComponent(symbol)}`), [navigate]);
  const lens = LENSES.find((l) => l.key === by) ?? DEFAULT_LENS;

  return (
    <div className="mx-auto max-w-screen-2xl space-y-3 p-4">
      <header className="border-b border-slate-200 pb-3 dark:border-slate-800">
        <h1 className="text-lg font-semibold text-slate-900 dark:text-slate-100">Heat map</h1>
        <p className="mt-1 text-xs text-slate-500">
          Cell size is market cap; blocks are GICS sectors. Day change is the live quote when fresh, else the last two
          daily closes. Grey cells have no data for the chosen colour.
        </p>
        <div className="mt-2 flex flex-wrap items-center gap-3">
          <div className="flex gap-1" role="group" aria-label="Scope">
            {SCOPES.map((s) => (
              <button key={s.key} type="button" aria-pressed={scope === s.key} onClick={() => setScope(s.key)} className={buttonClass(scope === s.key)}>
                {s.label}
              </button>
            ))}
          </div>
          <div className="flex gap-1" role="group" aria-label="Colour by">
            {LENSES.map((l) => (
              <button key={l.key} type="button" aria-pressed={by === l.key} onClick={() => setBy(l.key)} className={buttonClass(by === l.key)}>
                {l.label}
              </button>
            ))}
          </div>
          <div className="flex items-center gap-2 text-xs text-slate-500">
            <span>{lens.low}</span>
            <span
              aria-hidden
              className="h-2 w-24 rounded"
              style={{ background: `linear-gradient(to right, ${divergingColor(-1)}, ${divergingColor(0)}, ${divergingColor(1)})` }}
            />
            <span>{lens.high}</span>
            <span aria-hidden className="ml-2 inline-block h-2 w-3 rounded" style={{ background: NO_DATA_COLOR }} />
            <span>No data</span>
          </div>
        </div>
      </header>

      {heat.loading ? (
        <SectionSkeleton rows={6} />
      ) : heat.error !== null ? (
        <SectionError onRetry={heat.refetch} />
      ) : heat.data === null || heat.data.items.length === 0 ? (
        <EmptyState
          title="Nothing to show"
          description={
            scope === "watchlist"
              ? "Your watchlist is empty — add instruments to see them here."
              : scope === "portfolio"
                ? "No open positions in scope yet."
                : "No instruments in this scope."
          }
        />
      ) : (
        <>
          <p className="text-xs text-slate-500" data-testid="heatmap-summary">
            Showing {heat.data.items.length.toLocaleString("en-GB")} of {heat.data.total_in_scope.toLocaleString("en-GB")}
            {heat.data.omitted_count > 0 ? ` (${heat.data.omitted_count.toLocaleString("en-GB")} smallest by market cap left out)` : ""}
            {heat.data.without_market_cap > 0
              ? scope === "universe"
                ? ` · ${heat.data.without_market_cap.toLocaleString("en-GB")} tradable instruments have no published market cap and are not drawn`
                : ` · ${heat.data.without_market_cap.toLocaleString("en-GB")} without a market cap drawn at the smallest size`
              : ""}
          </p>
          <div ref={wrapRef} className="w-full overflow-hidden" data-testid="heatmap-canvas">
            <Treemap
              width={width}
              height={MAP_HEIGHT}
              data={tree}
              dataKey="size"
              isAnimationActive={false}
              content={<Cell onOpen={onOpen} />}
            >
              <Tooltip content={<HeatTooltip />} />
            </Treemap>
          </div>
        </>
      )}
    </div>
  );
}
