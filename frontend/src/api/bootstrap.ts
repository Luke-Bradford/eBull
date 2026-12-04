import { apiFetch } from "@/api/client";

/**
 * First-install bootstrap API client (#997).
 *
 * Spec: docs/superpowers/specs/2026-05-07-first-install-bootstrap.md.
 * Backend: app/api/bootstrap.py.
 */

export type BootstrapStatus =
  | "pending"
  | "running"
  | "complete"
  | "partial_error";

export type BootstrapStageStatus =
  | "pending"
  | "running"
  | "success"
  | "error"
  | "skipped"
  // ``blocked`` (#1020): orchestrator never invoked the stage because
  // a `requires` upstream stage finished error/blocked.
  | "blocked"
  // ``cancelled`` (PR3c #1093): operator-cancelled mid-run. Distinct
  // from ``error`` so the Timeline can tone gray (operator-driven
  // termination) instead of red (genuine failure).
  | "cancelled";

export type BootstrapLane =
  | "init"
  | "etoro"
  | "sec"
  | "sec_rate"
  | "sec_bulk_download"
  | "db"
  // #1141 — Phase C bulk-ingest family lanes. Each owns exactly one
  // Phase C stage; the lane split exists so disjoint table-family
  // writes dispatch cross-source-parallel under separate JobLocks
  // (see docs/superpowers/specs/2026-05-13-db-lane-family-split.md).
  | "db_filings"
  | "db_fundamentals_raw"
  | "db_ownership_inst"
  | "db_ownership_insider"
  | "db_ownership_funds"
  // #1233 PR-1b — OpenFIGI CUSIP resolver post-bulk sweep (S13).
  // Bootstrap-only single-stage lane (cap=1). Mirrored from
  // ``app/api/bootstrap.py::LaneApi`` + ``app/jobs/sources.py::Lane``
  // + sql/165 ``bootstrap_stages.lane`` CHECK constraint extension.
  | "openfigi";

export interface BootstrapArchiveResultResponse {
  archive_name: string;
  rows_written: number;
  rows_skipped: Record<string, number>;
  completed_at: string | null;
}

export interface BootstrapStageResponse {
  stage_key: string;
  stage_order: number;
  lane: BootstrapLane;
  job_name: string;
  status: BootstrapStageStatus;
  started_at: string | null;
  completed_at: string | null;
  rows_processed: number | null;
  expected_units: number | null;
  units_done: number | null;
  last_error: string | null;
  attempt_count: number;
  // #1046: per-archive ingest progress for C-stages.
  archive_results: BootstrapArchiveResultResponse[];
}

export type BulkManifestMode = "bulk" | "fallback";

export interface BulkManifestResponse {
  present: boolean;
  mode: BulkManifestMode | null;
  bootstrap_run_id: number | null;
  archive_count: number;
}

export interface BootstrapStatusResponse {
  status: BootstrapStatus;
  current_run_id: number | null;
  last_completed_at: string | null;
  stages: BootstrapStageResponse[];
  bulk_manifest: BulkManifestResponse | null;
  // #1344 — whether OPENFIGI_API_KEY is configured server-side (presence
  // only, never the value — ADR 0001). Drives the pre-bootstrap
  // OpenFigiKeyNudgeBanner. Reflects the key as of API process start
  // (backend `settings` is process-global, not hot-reloaded).
  openfigi_key_present: boolean;
}

export interface BootstrapRunQueuedResponse {
  run_id: number;
  request_id: number;
}

export interface BootstrapMarkCompleteResponse {
  status: BootstrapStatus;
}

export function fetchBootstrapStatus(): Promise<BootstrapStatusResponse> {
  return apiFetch<BootstrapStatusResponse>("/system/bootstrap/status");
}

export function runBootstrap(): Promise<BootstrapRunQueuedResponse> {
  return apiFetch<BootstrapRunQueuedResponse>("/system/bootstrap/run", {
    method: "POST",
  });
}

export function retryFailedBootstrap(): Promise<BootstrapRunQueuedResponse> {
  return apiFetch<BootstrapRunQueuedResponse>(
    "/system/bootstrap/retry-failed",
    { method: "POST" },
  );
}

export function markBootstrapComplete(): Promise<BootstrapMarkCompleteResponse> {
  return apiFetch<BootstrapMarkCompleteResponse>(
    "/system/bootstrap/mark-complete",
    { method: "POST" },
  );
}

// ---------------------------------------------------------------------------
// Setup wizard: SEC contact email + OpenFIGI key (#1280)
// Backend: app/api/setup_external_identity.py
// ---------------------------------------------------------------------------

export function saveSecUserAgentEmail(
  email: string,
): Promise<{ sec_user_agent_configured: boolean }> {
  return apiFetch<{ sec_user_agent_configured: boolean }>(
    "/system/setup/sec-user-agent",
    { method: "PUT", body: JSON.stringify({ email }) },
  );
}

export function saveOpenFigiKey(
  apiKey: string,
): Promise<{ openfigi_key_present: boolean }> {
  return apiFetch<{ openfigi_key_present: boolean }>(
    "/system/setup/openfigi-key",
    { method: "PUT", body: JSON.stringify({ api_key: apiKey }) },
  );
}
