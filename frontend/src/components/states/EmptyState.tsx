import type { ReactNode } from "react";

import { STATE_BOX } from "@/components/states/stateStyle";

export function EmptyState({
  title,
  description,
  children,
}: {
  title: string;
  description?: string;
  children?: ReactNode;
}) {
  return (
    <div data-state="empty" className={`${STATE_BOX} flex-col text-center`}>
      <h2 className="text-sm font-semibold text-slate-700 dark:text-slate-200">{title}</h2>
      {description ? (
        <p className="mt-1 max-w-md text-xs text-slate-500 dark:text-slate-400">{description}</p>
      ) : null}
      {children ? <div className="mt-3">{children}</div> : null}
    </div>
  );
}
