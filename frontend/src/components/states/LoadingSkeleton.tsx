import { STATE_BOX } from "@/components/states/stateStyle";

export function LoadingSkeleton({ label = "Loading…" }: { label?: string }) {
  return (
    <div
      role="status"
      aria-live="polite"
      data-state="loading"
      className={`${STATE_BOX} animate-pulse text-slate-400 dark:text-slate-500`}
    >
      {label}
    </div>
  );
}
