/**
 * StatusBar — bottom terminal-style strip (#317): market session, last
 * data sync, kill-switch state, demo/live.
 *
 * Kill switch + demo/live come from the shared /config only (the safety-state
 * rule: never silently show "off" while the state is unknown). Mounted inside
 * AppShell, so only on authenticated routes.
 */
import { useEffect } from "react";

import { fetchCalendarEvents } from "@/api/calendar";
import { fetchSystemStatus } from "@/api/system";
import { DemoLivePill } from "@/components/orders/DemoLivePill";
import { useConfig } from "@/lib/ConfigContext";
import { formatRelativeTime } from "@/lib/format";
import { lastSyncAt, marketStatusView } from "@/lib/statusBar";
import { useAsync } from "@/lib/useAsync";

const REFRESH_MS = 60_000;

const MARKET_TONE = {
  open: "text-emerald-600 dark:text-emerald-400",
  closed: "text-slate-500 dark:text-slate-400",
  unknown: "text-amber-600 dark:text-amber-400",
} as const;

export function StatusBar(): JSX.Element {
  const config = useConfig();
  const calendar = useAsync(() => fetchCalendarEvents("portfolio", 1), [], {
    preserveOnRefetch: true,
  });
  const system = useAsync(fetchSystemStatus, [], { preserveOnRefetch: true });

  const refetchCalendar = calendar.refetch;
  const refetchSystem = system.refetch;
  useEffect(() => {
    const id = window.setInterval(() => {
      refetchCalendar();
      refetchSystem();
    }, REFRESH_MS);
    return () => window.clearInterval(id);
  }, [refetchCalendar, refetchSystem]);

  const marketBase = marketStatusView(calendar.data);
  // A failed calendar fetch reads differently from "still loading".
  const market =
    calendar.error && !calendar.data ? { label: "MKT ERR", tone: "unknown" as const } : marketBase;
  const sync = system.data ? lastSyncAt(system.data.layers) : null;
  const killState = config.data?.kill_switch.active ?? null;

  return (
    <footer
      data-testid="status-bar"
      className="flex h-6 shrink-0 items-center justify-between border-t border-slate-200 bg-white px-3 font-mono text-[11px] text-slate-600 dark:border-slate-800 dark:bg-slate-900 dark:text-slate-400"
    >
      <div className="flex items-center gap-4">
        <span data-testid="status-market" className={MARKET_TONE[market.tone]}>
          {market.label}
        </span>
        <span data-testid="status-sync">
          SYNC {system.data ? (sync ? formatRelativeTime(sync) : "never") : "…"}
        </span>
      </div>
      <div className="flex items-center gap-3">
        <span
          data-testid="status-kill"
          className={
            killState === true
              ? "font-semibold text-red-600 dark:text-red-400"
              : killState === null
                ? "text-amber-600 dark:text-amber-400"
                : ""
          }
        >
          KILL {killState === null ? "?" : killState ? "ON" : "OFF"}
        </span>
        <DemoLivePill />
      </div>
    </footer>
  );
}
