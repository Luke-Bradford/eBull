/**
 * /setup/data-sources — wizard steps b and c after the eToro step (#1280).
 *
 *   b. SEC contact email (mandatory). SEC's fair-use policy needs a real
 *      contact in every request's User-Agent; bootstrap refuses to start
 *      while the placeholder is in place.
 *   c. OpenFIGI API key (optional). Paste or skip: without a key the CUSIP
 *      sweep runs on the slower unkeyed tier.
 */

import { useState } from "react";
import type { FormEvent } from "react";
import { useNavigate } from "react-router-dom";

import { ApiError } from "@/api/client";
import { saveOpenFigiKey, saveSecUserAgentEmail } from "@/api/bootstrap";
import { useSession } from "@/lib/session";

const INPUT_CLASS =
  "w-full rounded border border-slate-300 dark:border-slate-700 px-2 py-1.5 text-sm dark:bg-slate-800 dark:text-slate-100";

function errorMessage(err: unknown, fallback: string): string {
  if (err instanceof ApiError && err.status === 422) {
    return "Enter a real contact email; example or placeholder addresses are not accepted by SEC.";
  }
  return fallback;
}

export function DataSourcesSetupPage(): JSX.Element {
  const { refreshBootstrapState } = useSession();
  const navigate = useNavigate();

  const [step, setStep] = useState<"sec" | "openfigi">("sec");
  const [email, setEmail] = useState("");
  const [apiKey, setApiKey] = useState("");
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(null);

  async function handleSecSubmit(e: FormEvent<HTMLFormElement>): Promise<void> {
    e.preventDefault();
    setError(null);
    setSubmitting(true);
    try {
      await saveSecUserAgentEmail(email.trim());
      setStep("openfigi");
    } catch (err: unknown) {
      setError(errorMessage(err, "Could not save the email. Try again."));
    } finally {
      setSubmitting(false);
    }
  }

  async function finish(): Promise<void> {
    await refreshBootstrapState();
    navigate("/", { replace: true });
  }

  async function handleOpenFigiSubmit(
    e: FormEvent<HTMLFormElement>,
  ): Promise<void> {
    e.preventDefault();
    setError(null);
    setSubmitting(true);
    try {
      await saveOpenFigiKey(apiKey.trim());
      await finish();
    } catch {
      setError("Could not save the key. Try again, or skip this step.");
    } finally {
      setSubmitting(false);
    }
  }

  const card =
    "w-full max-w-md rounded border border-slate-200 dark:border-slate-800 bg-white dark:bg-slate-900 p-6 shadow-sm";

  return (
    <div className="flex h-screen w-screen items-center justify-center bg-slate-50 dark:bg-slate-900/40">
      {step === "sec" ? (
        <form onSubmit={handleSecSubmit} className={card}>
          <h1 className="mb-1 text-lg font-semibold text-slate-800 dark:text-slate-100">
            SEC contact email
          </h1>
          <p className="mb-4 text-xs text-slate-500 dark:text-slate-400">
            SEC EDGAR requires a real contact email in every request (fair-use
            policy). It is sent only to sec.gov in the User-Agent header.
            Required before the first data bootstrap.
          </p>
          <label className="mb-4 block text-sm">
            <span className="mb-1 block text-slate-600 dark:text-slate-300">
              Contact email
            </span>
            <input
              type="email"
              autoComplete="email"
              value={email}
              onChange={(e) => setEmail(e.target.value)}
              required
              className={INPUT_CLASS}
            />
          </label>
          {error !== null && (
            <div
              role="alert"
              className="mb-3 rounded bg-red-50 dark:bg-red-900/30 px-2 py-1.5 text-xs text-red-700 dark:text-red-300"
            >
              {error}
            </div>
          )}
          <button
            type="submit"
            disabled={email.trim() === "" || submitting}
            className="w-full rounded bg-slate-800 dark:bg-slate-700 py-2 text-sm font-medium text-white disabled:bg-slate-400 dark:disabled:bg-slate-600"
          >
            {submitting ? "Saving…" : "Save & continue"}
          </button>
        </form>
      ) : (
        <form onSubmit={handleOpenFigiSubmit} className={card}>
          <h1 className="mb-1 text-lg font-semibold text-slate-800 dark:text-slate-100">
            OpenFIGI API key (optional)
          </h1>
          <p className="mb-4 text-xs text-slate-500 dark:text-slate-400">
            A free key from openfigi.com/api makes the CUSIP resolver about ten
            times faster. Skip for a slower bootstrap; you can add it later.
          </p>
          <label className="mb-4 block text-sm">
            <span className="mb-1 block text-slate-600 dark:text-slate-300">
              API key
            </span>
            <input
              type="password"
              autoComplete="off"
              value={apiKey}
              onChange={(e) => setApiKey(e.target.value)}
              className={INPUT_CLASS}
            />
          </label>
          {error !== null && (
            <div
              role="alert"
              className="mb-3 rounded bg-red-50 dark:bg-red-900/30 px-2 py-1.5 text-xs text-red-700 dark:text-red-300"
            >
              {error}
            </div>
          )}
          <div className="flex gap-2">
            <button
              type="button"
              onClick={() => void finish()}
              disabled={submitting}
              className="flex-1 rounded border border-slate-300 dark:border-slate-700 py-2 text-sm font-medium text-slate-700 dark:text-slate-200 disabled:opacity-50"
            >
              Skip
            </button>
            <button
              type="submit"
              disabled={apiKey.trim() === "" || submitting}
              className="flex-1 rounded bg-slate-800 dark:bg-slate-700 py-2 text-sm font-medium text-white disabled:bg-slate-400 dark:disabled:bg-slate-600"
            >
              {submitting ? "Saving…" : "Save & finish"}
            </button>
          </div>
        </form>
      )}
    </div>
  );
}
