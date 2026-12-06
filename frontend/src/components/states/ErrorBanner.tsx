import { STATE_BOX } from "@/components/states/stateStyle";

export function ErrorBanner({ message }: { message: string }) {
  return (
    <div
      role="alert"
      data-state="error"
      className={`${STATE_BOX} !border-solid !border-red-200 !bg-red-50 text-red-700 dark:!border-red-900/60 dark:!bg-red-950/40 dark:text-red-300`}
    >
      {message}
    </div>
  );
}
