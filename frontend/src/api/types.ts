/**
 * Response-shape types mirroring the FastAPI backend.
 *
 * These mirror the Pydantic response_models in app/api/*.py as of the
 * scaffold PR (#59). Source files:
 *   - /config              -> app/api/config.py
 *   - /system/status       -> app/api/system.py
 *   - /system/jobs         -> app/api/system.py
 *   - /instruments         -> app/api/instruments.py
 *   - /portfolio           -> app/api/portfolio.py
 *   - /recommendations     -> app/api/recommendations.py
 *   - /audit              -> app/api/audit.py
 *   - /rankings            -> app/api/scores.py
 *   - /strategies/*        -> app/api/strategies.py
 *   - /ai-trial/status     -> app/api/ai_trial.py
 *
 * Rule: when a backend response_model changes, update this file in the same
 * PR. Drift here breaks every page silently. There is no codegen yet (#59
 * keeps the toolchain minimal); revisit if drift becomes a recurring problem.
 */

// ---------------------------------------------------------------------------
// /config (app/api/config.py)
// ---------------------------------------------------------------------------

export interface RuntimeFlagsResponse {
  enable_auto_trading: boolean;
  enable_live_trading: boolean;
  display_currency: string;
  llm_provider: string;
  llm_base_url: string;
  llm_model_writer: string;
  llm_model_critic: string;
  updated_at: string;
  updated_by: string;
  reason: string;
}

// Request body for PATCH /config (ConfigPatchRequest in app/api/config.py).
// Partial: omit any field to leave it unchanged. `updated_by` and `reason`
// are required on every mutation so runtime_config_audit always carries
// attribution. (Trading flags are intentionally NOT exposed here — the
// kill-switch/trading surfaces own those flows.)
export interface ConfigPatchRequest {
  updated_by: string;
  reason: string;
  display_currency?: string;
  llm_provider?: string;
  llm_base_url?: string;
  llm_model_writer?: string;
  llm_model_critic?: string;
}

export interface KillSwitchResponse {
  active: boolean;
  activated_at: string | null;
  activated_by: string | null;
  reason: string | null;
}

// Request body for POST /config/kill-switch (KillSwitchRequest in
// app/api/config.py). `reason` and `activated_by` are required non-empty
// on every transition — the backend model_validator rejects blanks (422)
// so the runtime_config_audit row always carries identity + justification.
export interface KillSwitchRequest {
  active: boolean;
  reason: string;
  activated_by: string;
}

export interface ConfigResponse {
  app_env: string;
  etoro_env: string;
  runtime: RuntimeFlagsResponse;
  kill_switch: KillSwitchResponse;
}

// ---------------------------------------------------------------------------
// /system/status, /system/jobs (app/api/system.py)
// ---------------------------------------------------------------------------

export type LayerStatus = "ok" | "stale" | "empty" | "error";
export type OverallStatus = "ok" | "degraded" | "down";
export type JobLastStatus =
  JobRunStatus | null;
export type CadenceKind =
  "hourly" | "daily" | "weekly" | "monthly" | "yearly" | "every_n_minutes";

export interface LayerHealthResponse {
  layer: string;
  status: LayerStatus;
  latest: string | null;
  max_age_seconds: number | null;
  age_seconds: number | null;
  detail: string;
}

export interface KillSwitchStateResponse {
  active: boolean;
  activated_at: string | null;
  activated_by: string | null;
  reason: string | null;
}

export interface JobHealthResponse {
  name: string;
  last_status: JobLastStatus;
  last_started_at: string | null;
  last_finished_at: string | null;
  detail: string;
}

export type CredentialHealthState =
  "valid" | "untested" | "rejected" | "missing";

export interface CredentialHealthSummary {
  state: CredentialHealthState;
  last_recovered_at: string | null;
  last_error: string | null;
}

// #3284 item 4b. The operator's standing mandate is a broker-side stop and target
// on EVERY engine-held position at all times; this is the verdict on whether that
// actually holds, one entry per ACTIVE strategy_position_ownership row.
//   ok            — observed carrying both levels on its last visit
//   never_checked — the fixed-exit arm has not evaluated it yet (non-alerting)
//   repairing     — refusals accruing, class budget not yet spent (non-alerting:
//                   one stale quote is an event, not a condition)
//   unrepairable  — budget spent; the position is unprotected and the repair is
//                   not fixing it. THIS is the alert-class state.
//   error         — the verdict could not be read
export type ExitProtectionStatus =
  "ok" | "never_checked" | "repairing" | "unrepairable" | "error";

export interface ExitProtectionResponse {
  ownership_id: number;
  strategy_trade_id: number;
  broker_position_id: number;
  status: ExitProtectionStatus;
  // Count against budget, both carried so the operator can tell "1 of 1, the broker
  // will not accept the edit at all" from "3 of 2, the quote has been unsafe all
  // morning" without opening a psql session.
  consecutive_refusals: number;
  refusal_budget: number;
  last_refusal_reason: string | null;
  // Dates the EPISODE, not the last refusal — "how long has it been naked".
  first_refused_at: string | null;
  // Last visit on which the fixed-exit arm EVALUATED this ownership. NOT a cycle
  // heartbeat: a visit that closes or ages out the position returns before the arm.
  last_checked_at: string | null;
  detail: string | null;
}

export interface SystemStatusResponse {
  checked_at: string;
  overall_status: OverallStatus;
  layers: LayerHealthResponse[];
  jobs: JobHealthResponse[];
  kill_switch: KillSwitchStateResponse;
  credential_health: CredentialHealthSummary;
  // #3284 item 4b. Additive; older clients ignore it. Optional on the type because
  // a response predating the field is a legitimate shape for a cached/mocked payload.
  strategy_exit_protection?: ExitProtectionResponse[];
  // True when the scheduler/worker process is not running (#1508 / C4 —
  // heartbeat table empty/all-stale, i.e. `jobs_process.state == "down"`).
  // When true the Processes page raises a hard-red "Jobs engine not running"
  // banner above the per-row clean-bill/attention summary, because every
  // per-row verdict is stale once the engine stops. Distinct from
  // `overall_status === "down"`, which also fires for kill-switch / layer error.
  engine_down: boolean;
}

export interface JobOverviewResponse {
  name: string;
  // Operator-facing label populated from `ScheduledJob.display_name`.
  // Render `display_name ?? name` — `null` means the job has no
  // dedicated label and falls back to the raw slug.
  display_name: string | null;
  description: string;
  cadence: string;
  cadence_kind: CadenceKind;
  next_run_time: string;
  // Backend currently emits the literal "declared"; will gain "scheduler"
  // when APScheduler is wired (#13). Typed as string so a new value does not
  // silently misrepresent the payload.
  next_run_time_source: string;
  last_status: JobLastStatus;
  last_started_at: string | null;
  last_finished_at: string | null;
  detail: string;
  // #1689 — the single computed verdict (same `compute_verdict` as the
  // Processes Hub). Render this as the status pill instead of the raw
  // `last_status` tone, so a transient/retrying/restart-reaped/aged-one-shot
  // run is never painted red. `last_status` stays for back-compat.
  health_verdict: HealthVerdict;
  self_healing: boolean;
  verdict_reason: string;
  // Page-scope role (#1530) for the collapsed Manual & backfill split; attempt
  // + next_retry_at (#1509) drive the "attempt N · next HH:MM" retrying label.
  role: ProcessRole;
  attempt: number | null;
  next_retry_at: string | null;
}

export interface JobsListResponse {
  checked_at: string;
  jobs: JobOverviewResponse[];
  jobs_process: {
    state: "healthy" | "degraded" | "down";
    subsystems: Array<{
      subsystem: string;
      last_beat_at: string | null;
      age_seconds: number | null;
      is_stale: boolean;
      notes: {
        execution_slot_wait_count?: number;
        execution_slot_waits?: Array<{
          job_name: string;
          lane: string;
          waiting_since: string;
          wait_age_seconds: number;
        }>;
      } | null;
    }>;
  };
}

// ---------------------------------------------------------------------------
// ParamMetadata (PR1a #1064 — operator-exposable parameter declarations)
// ---------------------------------------------------------------------------
//
// Mirror of ``app/services/processes/param_metadata.py::ParamMetadata``.
// Drift between the two is a PREVENTION-grade risk — PR2's Advanced
// disclosure renders one form field per entry based on ``field_type``,
// so a contract drift means operators see wrong inputs or no inputs at all.
//
// Round-trip test: ``frontend/src/api/types.test.ts`` covers one canonical
// job's metadata round-tripping through JSON. Full coverage gated by review
// bot reading both files.

export type ParamFieldType =
  | "string"
  | "int"
  | "float"
  | "date"
  | "quarter"
  | "ticker"
  | "cik"
  | "bool"
  | "enum"
  | "multi_enum";

export interface ParamMetadata {
  name: string;
  label: string;
  help_text: string;
  field_type: ParamFieldType;
  default: unknown | null;
  advanced_group: boolean;
  enum_values: readonly string[] | null;
  min_value: number | null;
  max_value: number | null;
}

// ---------------------------------------------------------------------------
// /jobs/runs (app/api/jobs.py — issue #13 PR B)
// ---------------------------------------------------------------------------

// #2218 — "degraded": the run completed and made no progress. "cancelled"
// was already reachable server-side (sql/137) and missing here.
export type JobRunStatus =
  | "running"
  | "success"
  | "failure"
  | "skipped"
  | "cancelled"
  | "degraded";

export interface JobRunResponse {
  run_id: number;
  job_name: string;
  started_at: string;
  finished_at: string | null;
  status: JobRunStatus;
  row_count: number | null;
  error_msg: string | null;
}

export interface JobRunsListResponse {
  items: JobRunResponse[];
  // Number of rows in this response — NOT a paginated total. The
  // backend deliberately does not paginate this endpoint; if a
  // future requirement adds pagination, it will introduce a new
  // ``total_matching`` field rather than repurposing ``count``.
  count: number;
  limit: number;
  job_name: string | null;
}

// ---------------------------------------------------------------------------
// /instruments (app/api/instruments.py)
// ---------------------------------------------------------------------------

export interface QuoteSnapshot {
  bid: number;
  ask: number;
  last: number | null;
  spread_pct: number | null;
  quoted_at: string;
}

export interface ExternalIdentifier {
  provider: string;
  identifier_type: string;
  identifier_value: string;
}

export interface InstrumentListItem {
  instrument_id: number;
  symbol: string;
  company_name: string;
  // Raw eToro exchangeId (opaque numeric text, e.g. "21"); the filter key.
  // Render `exchange_name`, not this (#1904).
  exchange: string | null;
  // Human exchange label from `exchanges.description`; null when the id has no
  // row yet — fall back to the raw `exchange` (#1904).
  exchange_name: string | null;
  currency: string | null;
  sector: string | null;
  // #1675: real GICS sector + sector-SPDR resolved on-read from the SEC SIC.
  // null for ETFs / non-filers / unmapped SIC. `sector` above is the deprecated
  // opaque 1-9 code.
  gics_sector: string | null;
  sector_spdr: string | null;
  is_tradable: boolean;
  coverage_tier: number | null;
  latest_quote: QuoteSnapshot | null;
  /** #1924: close-to-close day-change from `price_daily` (last two positive
   *  closes) — a SEPARATE source from `latest_quote`. A FRACTION (-0.015 =
   *  -1.5%), fed straight to `formatPct`. `day_change_as_of` is the latest
   *  close's date (ISO), stamped so a stale close reads honestly. Both null
   *  when <2 positive closes exist. */
  day_change_pct: string | null;
  day_change_as_of: string | null;
  /** #3046: the window's quarantine verdict — "ok" | "unverified" |
   *  "quarantined". `day_change_pct` is null on "quarantined" because the ratio
   *  between the two closes is not a return. "unverified" means the window is
   *  outside the evaluated interval, NOT that it is bad, and its value renders.
   *  Both null = fewer than two positive closes, which is absent data, not a
   *  verdict. */
  day_change_verdict?: string | null;
  day_change_reasons?: string[] | null;
}

export interface InstrumentListResponse {
  items: InstrumentListItem[];
  total: number;
  offset: number;
  limit: number;
}

export interface InstrumentDetail {
  instrument_id: number;
  symbol: string;
  company_name: string;
  exchange: string | null;
  currency: string | null;
  sector: string | null;
  industry: string | null;
  country: string | null;
  is_tradable: boolean;
  first_seen_at: string;
  last_seen_at: string;
  coverage_tier: number | null;
  /** Intraday-chart session-shading profile (#609). Mirrors the backend
   *  `SessionProfile` Literal — drives which session bands the chart
   *  paints. See `classifySession` in `lib/chartFormatters`. */
  session_profile: SessionProfile;
  latest_quote: QuoteSnapshot | null;
  external_identifiers: ExternalIdentifier[];
}

/** Session-shading profile for the intraday chart (#609 Phase A). Mirrors
 *  `app/api/instruments.py::SessionProfile`. */
export type SessionProfile =
  "us_equity" | "us_equity_rth" | "foreign_equity" | "continuous";

// Phase 2.2 — per-ticker research summary
export interface InstrumentIdentity {
  symbol: string;
  display_name: string | null;
  sector: string | null;
  /** #1599: resolved eToro industry name (the bare `sector` is the opaque eToro
   * numeric id). The display fallback when `gics_sector` is null (non-SEC). */
  sector_name: string | null;
  industry: string | null;
  /** #1634: real GICS sector + its sector-SPDR, resolved from the SEC SIC
   * (the bare `sector` is an opaque 1-9 code). null when the instrument has
   * no SIC (ETFs / non-filers) or no confident mapping. */
  gics_sector: string | null;
  sector_spdr: string | null;
  /** Raw eToro numeric exchange id (filter key); NEVER render — use
   * `exchange_name` (#1904/#1955). */
  exchange: string | null;
  /** #1955: human exchange label from `exchanges.description`; the summary
   * header renders this, never the opaque numeric `exchange`. */
  exchange_name: string | null;
  country: string | null;
  currency: string | null;
  market_cap: string | null;
  /** #3904: the PIT session of the effective-count market cap. */
  market_cap_as_of: string | null;
  /** #3904: why the effective-count market cap is unavailable. */
  market_cap_reason: string | null;
  /** #1665: per-class FLOAT value of THIS instrument's own share class — its
   * FSDS shares × price (GOOGL Class A ≈ $2.15T), a SEPARATE stat from
   * `market_cap` (the whole company, ≈ $4.45T, identical across siblings).
   * Non-null only on curated dual-class issuers where this instrument is a
   * priced per-class leg; null for single-class issuers. */
  class_market_value: string | null;
  /** #819: when set, this instrument is an operational duplicate
   * (e.g. ``AAPL.RTH``) of the named canonical symbol (``AAPL``).
   * The frontend redirects to the canonical symbol's page so
   * chart / ownership / fundamentals render under the security
   * with the actual SEC filings. */
  canonical_symbol: string | null;
}

export interface InstrumentPrice {
  /** Native listing price + currency — the tradable number, primary in the
   *  header. Never flips by quote path (#1906, operator decision 2026-07-04). */
  current: string | null;
  day_change: string | null;
  day_change_pct: string | null;
  /** #1924: date (ISO) of the latest `price_daily` close the day-change is
   *  computed from — stamped so a stale close reads honestly, not as "today".
   *  Null when no day-change is available. */
  day_change_as_of: string | null;
  /** #3046 — same contract as `InstrumentListItem.day_change_verdict`. */
  day_change_verdict?: string | null;
  day_change_reasons?: string[] | null;
  week_52_high: string | null;
  week_52_low: string | null;
  currency: string | null;
  /** FX-converted companion in the operator's display currency (secondary,
   *  muted). Null when no FX rate is available or native === display. */
  display_current: string | null;
  display_currency: string | null;
}

// Closed set of values emitted in InstrumentKeyStats.field_source.
// Mirrors KeyStatsFieldSource in app/api/instruments.py. yfinance was
// retired in #498/#499 — every key stat is either SEC-derived or
// honestly absent.
//   - "sec_xbrl"                 → SEC XBRL-derived (every ratio, the
//                                  dividend yield included, reads
//                                  instrument_valuation, #3942/#3943)
//   - "unavailable"              → field absent or refused
export type KeyStatsFieldSource = "sec_xbrl" | "unavailable";

export interface InstrumentKeyStats {
  pe_ratio: string | null;
  pb_ratio: string | null;
  dividend_yield: string | null;
  payout_ratio: string | null;
  roe: string | null;
  roa: string | null;
  debt_to_equity: string | null;
  revenue_growth_yoy: string | null;
  earnings_growth_yoy: string | null;
  field_source?: Record<string, KeyStatsFieldSource> | null;
}

/** One (capability × instrument) cell in the summary response.
 *  Mirrors `app.services.capabilities.CapabilityCell` (#515 PR 3).
 */
export interface CapabilityCell {
  /** Operator-decided source list (possibly empty if no source
   *  picked, possibly multi-source). Closed enum kept loose
   *  here as `string[]` so a future provider added in a follow-up
   *  PR doesn't force a frontend release at the same time. */
  providers: string[];
  /** Per-provider data-presence (keyed identically to providers).
   *  True iff at least one row has been ingested for this
   *  instrument from this provider. */
  data_present: Record<string, boolean>;
}

export interface InstrumentSummary {
  instrument_id: number;
  is_tradable: boolean;
  coverage_tier: number | null;
  /** Intraday-chart session-shading profile (#609). Mirrors the backend
   *  `SessionProfile` Literal. */
  session_profile: SessionProfile;
  identity: InstrumentIdentity;
  price: InstrumentPrice | null;
  key_stats: InstrumentKeyStats | null;
  source: Record<string, string>;
  /** True iff the instrument has a primary SEC CIK in
   *  external_identifiers. Frontend uses this to gate the
   *  remaining SEC-specific panels (SecProfile, BusinessSections)
   *  not yet refactored into provider-agnostic shells. Crypto +
   *  non-US instruments see false. Retired as a shim for the
   *  three capability panels (Dividends / InsiderActivity /
   *  EightKEvents — #515 PR 3b); a follow-up PR removes it
   *  altogether once SecProfile + BusinessSections also land
   *  provider-agnostic shells. */
  has_sec_cik: boolean;
  /** Legacy filings-coverage flag.
   *  Frontend no longer reads this — the Filings tab and
   *  right-rail widget gate via
   *  ``capabilities.filings.data_present`` instead (#515 PR 3b).
   *  Field still ships on the wire for one release; a follow-up
   *  PR drops it from the response model + this interface. */
  has_filings_coverage: boolean;
  /** Per-capability resolution (#515 PR 3). Keyed by capability
   *  name (one of the 11 v1 keys: filings / fundamentals /
   *  dividends / insider / analyst / ratings / esg / ownership /
   *  corporate_events / business_summary / officers). Frontend
   *  renders a panel iff `providers.length > 0` AND any
   *  `data_present` value is true. */
  capabilities: Record<string, CapabilityCell>;
}

// #316 Slice A — daily OHLCV bars (existing daily endpoint contract).
// Note: `1w` is legacy; the chart UI no longer uses it (#601 swapped it
// for `5d` served by the intraday endpoint). Kept on the backend Literal
// so any external consumer that still passes `?range=1w` keeps working.
export type CandleRange =
  "1w" | "1m" | "3m" | "6m" | "ytd" | "1y" | "5y" | "max";

export interface CandleBar {
  date: string;
  open: string | null;
  high: string | null;
  low: string | null;
  close: string | null;
  volume: string | null;
}

export interface InstrumentCandles {
  symbol: string;
  range: CandleRange;
  /** Resolved lookback in days; null when range="max". */
  days: number | null;
  rows: CandleBar[];
}

// ---------------------------------------------------------------------------
// /instruments/{symbol}/peer-comparison (app/api/instruments.py:277-305, #1751)
// ---------------------------------------------------------------------------

/** One radar factor: the instrument's value vs its SIC-cohort median. */
export interface PeerFactor {
  key: string;
  label: string;
  instrument_value: number | null;
  cohort_median: number | null;
  /** # cohort members with a non-null value (low n → noisy median). */
  cohort_n: number;
  /** True when thin (greyed + ⚠): price-gated (P/E) OR cohort coverage <20% (#1836). */
  dev_limited: boolean;
  better_when: "higher" | "lower";
}

/** A cohort peer with its factor row (for the heatmap). */
export interface PeerInstrument {
  instrument_id: number;
  symbol: string;
  company_name: string | null;
  size_proxy: number | null;
  factors: Record<string, number | null>;
}

export interface PeerComparison {
  symbol: string;
  instrument_id: number;
  /** The instrument's own 4-digit SEC SIC (#2023). */
  cohort_sic: string;
  /** Human-readable sic_description of that SIC (null if unmapped). */
  cohort_sic_label: string | null;
  /** SIC granularity the cohort walk resolved to: 4/3/2 cleared MIN_COHORT; 0 = SIC-2 fallback (thin). */
  cohort_sic_level: number;
  /** Complete-TTM peers in the cohort (median base). */
  cohort_member_count: number;
  factors: PeerFactor[];
  peers: PeerInstrument[];
}

// #600 — intraday OHLCV bars served live by the eToro provider.
// Distinct from CandleBar: bars carry a UTC ISO timestamp instead of
// a YYYY-MM-DD date. Not persisted in price_daily.
export type IntradayInterval =
  | "OneMinute"
  | "FiveMinutes"
  | "TenMinutes"
  | "FifteenMinutes"
  | "ThirtyMinutes"
  | "OneHour"
  | "FourHours";

export interface IntradayBar {
  /** UTC ISO-8601 timestamp at bar open. */
  timestamp: string;
  open: string | null;
  high: string | null;
  low: string | null;
  close: string | null;
  volume: number | null;
}

export interface InstrumentIntradayCandles {
  symbol: string;
  interval: IntradayInterval;
  /** Number of bars actually returned (not the requested count). */
  count: number;
  /** Always false in v1 — intraday data is not stored in any DB table. */
  persisted: false;
  rows: IntradayBar[];
}

// ---------------------------------------------------------------------------
// Risk metrics (#591 PR-B/PR-C) — mirrors RiskWindowMetrics / RiskSeries /
// InstrumentRiskMetrics in app/api/instruments.py. Every persisted scalar is a
// Pydantic `Decimal | None` → JSON string | null on the wire (never coerce to
// number until the chart boundary). Statuses pass through verbatim as `str`.
// ---------------------------------------------------------------------------

/** Per-metric quality flag. Persisted as a bare string; this union documents
 *  the closed vocabulary the FE branches on for empty states. */
export type RiskStatus =
  | "ok"
  | "insufficient_history"
  | "partial_window"
  | "benchmark_missing"
  | "benchmark_insufficient_history"
  | "invalid_price_chain"
  | "stale";

export interface RiskWindowMetrics {
  window_key: string;
  cagr: string | null;
  excess_cagr_vs_spy: string | null;
  max_drawdown: string | null;
  current_drawdown: string | null;
  vol_annualized: string | null;
  beta: string | null;
  beta_r2: string | null;
  calmar: string | null;
  skew: string | null;
  excess_kurtosis: string | null;
  var_5: string | null;
  worst_day: string | null;
  best_day: string | null;
  trailing_1m: string | null;
  trailing_3m: string | null;
  trailing_6m: string | null;
  trailing_1y: string | null;
  excess_trailing_1m: string | null;
  excess_trailing_3m: string | null;
  excess_trailing_6m: string | null;
  excess_trailing_1y: string | null;
  n_returns: number | null;
  beta_n_obs: number | null;
  window_days: number | null;
  cagr_status: string | null;
  vol_status: string | null;
  beta_status: string | null;
  drawdown_status: string | null;
  distribution_status: string | null;
  calmar_status: string | null;
  trailing_status: string | null;
  excess_cagr_status: string | null;
  sector_beta: string | null;
  sector_beta_r2: string | null;
  sector_beta_n_obs: number | null;
  sector_beta_status: string | null;
  sector_excess_cagr: string | null;
  sector_excess_cagr_status: string | null;
  /** Total return (#1635): price return + reinvested dividends. `tr_status`
   *  is its own axis: ok | tr_incomplete | no_dividends. */
  tr_cagr: string | null;
  tr_calmar: string | null;
  tr_status: string | null;
  tr_n_periods: number | null;
}

export interface DrawdownPoint {
  date: string;
  drawdown: string;
}

export interface RollingVolPoint {
  date: string;
  vol: string;
}

export interface HistogramBin {
  lower: string;
  upper: string;
  count: number;
}

export interface BetaScatterPoint {
  spy_return: string;
  inst_return: string;
}

export interface RiskSeries {
  drawdown_curve: DrawdownPoint[];
  rolling_vol: RollingVolPoint[];
  return_histogram: HistogramBin[];
  beta_scatter: BetaScatterPoint[];
  beta: string | null;
  beta_r2: string | null;
}

export interface InstrumentRiskMetrics {
  symbol: string;
  as_of_date: string | null;
  benchmark_symbol: string | null;
  sector_benchmark_symbol: string | null;
  metric_version: string;
  windows: RiskWindowMetrics[];
  series: RiskSeries | null;
}

export interface PortfolioExposureResponse {
  total_market_value: string;
  top_five_concentration: string | null;
  sectors: { sector: string; market_value: string; weight: string }[];
}

export interface PortfolioRiskMetricsResponse {
  status: string;
  observations: number;
  aligned_observations: number;
  beta: string | null;
  volatility: string | null;
  max_drawdown: string | null;
  sharpe: string | null;
}

/** FINRA Reg SHO daily short-sale volume, consolidated file (#3390). Mirrors
 *  RegShoDayModel / InstrumentShortVolume in app/api/instruments.py. Decimals
 *  → string; `days` newest first; `withheld_reason` set (with `days` empty)
 *  when two FINRA symbols resolve to this instrument (#3437). */
export interface RegShoDay {
  trade_date: string;
  short_volume: string;
  short_exempt_volume: string;
  total_volume: string;
  short_volume_share: string | null;
  facilities: string;
}

export interface InstrumentShortVolume {
  symbol: string;
  definition: string;
  caveats: string[];
  latest_trade_date: string | null;
  days: RegShoDay[];
  withheld_reason: string | null;
}

/** Share count + dilution (#435). Mirrors ShareCountPeriodModel /
 *  DilutionSummaryModel / InstrumentDilution in app/api/instruments.py.
 *  Decimals → string. `net_dilution_pct_yoy` is in PERCENT units (×100, sql/259),
 *  unlike the fraction convention elsewhere. `history` newest first. */
export interface ShareCountPeriod {
  period_end: string;
  fiscal_year: number | null;
  fiscal_period: string | null;
  shares_outstanding: string | null;
  shares_issued_new: string | null;
  buyback_shares: string | null;
}

export interface DilutionSummary {
  latest_shares: string | null;
  latest_as_of: string | null;
  yoy_shares: string | null;
  net_dilution_pct_yoy: string | null;
  ttm_shares_issued: string | null;
  ttm_buyback_shares: string | null;
  ttm_net_share_change: string | null;
  dilution_posture: "dilutive" | "buyback_heavy" | "stable";
}

export interface InstrumentDilution {
  symbol: string;
  summary: DilutionSummary;
  history: ShareCountPeriod[];
}

/** Deterministic fair-value band (#3390 slice 4, over #2009). Mirrors
 *  FairValueBandLeg / InstrumentFairValueBand in app/api/instruments.py.
 *  Per-share values are in `currency`; `available` only when all three exist. */
export interface FairValueBandLeg {
  multiple: string;
  contributed: boolean;
  base_value: number | null;
  cohort_n: number | null;
  own_points: number | null;
  sic_level: number | null;
  cohort_screened: boolean | null;
  earnings_nonrep: string | null;
  dropped_nonpositive: boolean;
}

export interface InstrumentFairValueBand {
  symbol: string;
  currency: string | null;
  method_version: string;
  label: string;
  definition: string;
  available: boolean;
  reason: string;
  quality_status: string | null;
  bear_value: string | null;
  base_value: string | null;
  bull_value: string | null;
  as_of_date: string | null;
  ttm_end: string | null;
  price_as_of: string | null;
  computed_at: string | null;
  stale: boolean;
  stale_after_days: number;
  target_basis: string | null;
  cross_leg_base_ratio: number | null;
  legs: FairValueBandLeg[];
}

/** Candidate-vs-current-book risk (#1636). Mirrors PortfolioRelativeRiskResponse
 *  in app/api/instruments.py. Decimals → string | null; figures are fractions,
 *  vols annualized. A current-exposure covariance estimate (today's weights over
 *  past returns), NOT realized book history. */
export type PortfolioRiskStatus =
  | "ok"
  | "empty_book"
  | "book_history_unavailable"
  | "insufficient_history"
  | "single_holding_is_candidate";

export interface PortfolioRelativeRisk {
  symbol: string;
  as_of_date: string | null;
  status: PortfolioRiskStatus;
  holdings_count: number;
  already_held: boolean;
  current_weight: string | null;
  portfolio_beta: string | null;
  correlation: string | null;
  candidate_vol: string | null;
  portfolio_vol: string | null;
  marginal_risk_contribution: string | null;
  n_obs: number;
}

// #601 — chart UI range token (the union the chart buttons render).
// Translates to either a daily range (existing endpoint) or an
// intraday (interval, count) pair via CHART_RANGE_PLAN. The API
// boundary keeps two separate shapes; the chart consumes a unified
// normalised stream.
export type ChartRange =
  "1d" | "5d" | "1m" | "3m" | "6m" | "ytd" | "1y" | "5y" | "max";

// Phase 2.3 — financials
export interface InstrumentFinancialRow {
  period_end: string;
  period_type: string;
  values: Record<string, string | null>;
}

export interface InstrumentFinancials {
  symbol: string;
  statement: "income" | "balance" | "cashflow";
  period: "quarterly" | "annual";
  currency: string | null;
  source: "financial_periods" | "unavailable";
  rows: InstrumentFinancialRow[];
}

// FCF yield trend (#671). Decimals → string | null on the wire (coerce at the
// chart boundary). `suppressed_reason` set → fail-closed (multi-class cap
// distortion #1662 / cross-currency FCF↔price); `points` is then empty.
export interface FcfYieldPoint {
  period_end: string;
  period_type: string;
  fcf_ttm: string | null;
  market_cap: string | null;
  fcf_yield_pct: string | null;
  price: string | null;
  price_as_of: string | null;
}

export interface FcfYieldSeries {
  symbol: string;
  suppressed_reason: "multiclass" | "currency_mismatch" | null;
  points: FcfYieldPoint[];
}

// ---------------------------------------------------------------------------
// /portfolio (app/api/portfolio.py)
// ---------------------------------------------------------------------------

export interface BrokerPositionItem {
  position_id: number;
  is_buy: boolean;
  units: number;
  amount: number;
  open_rate: number;
  open_date_time: string;
  current_price: number | null;
  market_value: number;
  unrealized_pnl: number;
  stop_loss_rate: number | null;
  take_profit_rate: number | null;
  is_tsl_enabled: boolean;
  leverage: number;
  total_fees: number;
  /** #2602 item 3 — what this position IS, from eToro's own `settlementTypeID`
   *  ("Position investment type. 0 - CFD, 1 - Real Asset, 2 - SWAP,
   *  3 - Crypto MarginTrade, 4 - Future Contract"). The provider's label,
   *  verbatim. `null` = the broker reported no type we recognise, which is a
   *  different fact from "it is a derivative" — render it as unknown, never as
   *  a product. */
  investment_type: string | null;
  /** `true` only for the real asset held outright; `null` when unobserved. */
  is_underlying: boolean | null;
  /** Currency the money fields above are actually in (#2129): the display
   *  currency normally, or the native currency on an FX-rate-missing degrade. */
  currency: string;
}

export interface PositionItem {
  instrument_id: number;
  symbol: string;
  company_name: string;
  open_date: string | null;
  avg_cost: number | null;
  current_price: number | null;
  current_units: number;
  cost_basis: number;
  market_value: number;
  unrealized_pnl: number;
  valuation_source: "quote" | "daily_close" | "cost_basis";
  source: string;
  updated_at: string;
  /** Currency the money fields above are actually in (#2129): the display
   *  currency normally, or the native currency on an FX-rate-missing degrade.
   *  Label each money cell with this; a row where it !== response.display_currency
   *  was left unconverted. */
  currency: string;
  trades: BrokerPositionItem[];
}

export interface FxRateUsed {
  rate: number;
  quoted_at: string;
}

export interface PortfolioMirrorItem {
  mirror_id: number;
  parent_username: string;
  active: boolean;
  funded: number;
  mirror_equity: number;
  /** Unrealised only — `mirror_equity - funded - closed_pnl` (#226). */
  unrealized_pnl: number;
  /** Realised P&L from positions the mirror has closed, so a row reconciles:
   *  `mirror_equity - funded === unrealized_pnl + closed_pnl` (#3084). */
  closed_pnl: number;
  position_count: number;
  started_copy_date: string;
}

export interface PortfolioResponse {
  positions: PositionItem[];
  mirrors: PortfolioMirrorItem[];
  position_count: number;
  total_aum: number;
  cash_balance: number | null;
  mirror_equity: number;
  display_currency: string;
  /** Currency of cash_balance AND mirror money (both USD-base, one conversion):
   *  display_currency normally, "USD" on an FX-degrade (#2129). Label the cash tile
   *  and mirror rows with this; positions carry their own per-row `currency`. */
  cash_currency: string;
  fx_rates_used: Record<string, FxRateUsed>;
  /** True when a position, cash, or mirror value was left in a non-display
   *  currency on an FX-degrade (#2129): totals mix currencies under one symbol.
   *  Drives the "mixed currencies" warning on the summary totals. */
  fx_incomplete: boolean;
  /** Held position ids ∪ active-mirror underlying ids. Drives the
   *  page-level LiveQuoteProvider so mirror equity recomputes as
   *  underlyings tick. */
  live_quote_instrument_ids: number[];
}

// /portfolio/rolling-pnl — #315 Phase 2 rolling unrealised P&L
export interface RollingPnlPeriod {
  period: string; // "1d" | "1w" | "1m"
  pnl: number;
  pnl_pct: number | null;
  coverage: number;
}

export interface RollingPnlResponse {
  display_currency: string;
  periods: RollingPnlPeriod[];
}

// /portfolio/value-history — #204 portfolio NAV over time
export type ValueHistoryRange = "1m" | "3m" | "6m" | "1y" | "5y" | "max";

export interface ValueHistoryPoint {
  date: string; // YYYY-MM-DD
  value: number;
}

// Buy/sell chart marker (#1594). Sourced from the trade_events ledger:
// an open event is a BUY, a close event is a SELL — same basis as the
// value line, so markers and the curve never disagree.
export interface ValueHistoryEvent {
  date: string; // YYYY-MM-DD
  symbol: string;
  side: "BUY" | "SELL";
  units: number;
  source: "open" | "close";
}

export interface ValueHistoryResponse {
  display_currency: string;
  range: ValueHistoryRange;
  days: number;
  fx_mode: string; // "historical" (#1594 PR-B) — per-day ECB FX from fx_rates_daily
  fx_skipped: number; // distinct FX pairs dropped (no dated rate on/before a day)
  // Earliest date cash_ledger has a row; before it the cash side is
  // incomplete (a data limit, not a bug). null when the ledger is empty.
  cash_tracking_since: string | null;
  points: ValueHistoryPoint[];
  events: ValueHistoryEvent[];
}

// /portfolio/activity — broker-observed trade ledger (#1593 PR-2).
// fees / realized_pnl are FX-converted to ActivityResponse.display_currency
// (#1906); price is in the instrument's NATIVE currency (unrelated to
// account currency). symbol null = instrument absent from the current
// universe (deep history) — render `#${etoro_instrument_id}`.
export interface ActivityEventItem {
  event_id: number;
  position_id: number;
  event_kind: "open" | "close";
  side: "buy" | "sell";
  symbol: string | null;
  etoro_instrument_id: number;
  units: number;
  price: number | null;
  executed_at: string;
  fees: number | null;
  realized_pnl: number | null;
  holding_period_days: number | null; // closes only; fractional days
  source: "etoro_sync" | "etoro_history";
  is_mirror: boolean;
}

export interface ActivityResponse {
  events: ActivityEventItem[];
  total: number; // rows matching the filter; events capped at `limit`
  include_mirrors: boolean;
  display_currency: string; // currency of every event's fees / realized_pnl
}

// /portfolio/instruments/:instrumentId — native currency drill-through
export interface NativeTradeItem {
  position_id: number;
  is_buy: boolean;
  units: number;
  amount: number;
  open_rate: number;
  open_date_time: string;
  current_price: number | null;
  market_value: number;
  unrealized_pnl: number;
  stop_loss_rate: number | null;
  take_profit_rate: number | null;
  is_tsl_enabled: boolean;
  leverage: number;
  total_fees: number;
  /** #2602 item 3 — what this position IS, from eToro's own `settlementTypeID`
   *  ("Position investment type. 0 - CFD, 1 - Real Asset, 2 - SWAP,
   *  3 - Crypto MarginTrade, 4 - Future Contract"). The provider's label,
   *  verbatim. `null` = the broker reported no type we recognise, which is a
   *  different fact from "it is a derivative" — render it as unknown, never as
   *  a product. */
  investment_type: string | null;
  /** `true` only for the real asset held outright; `null` when unobserved. */
  is_underlying: boolean | null;
}

export interface InstrumentPositionDetail {
  instrument_id: number;
  symbol: string;
  company_name: string;
  currency: string;
  current_price: number | null;
  total_units: number;
  avg_entry: number | null;
  total_invested: number;
  total_value: number;
  total_pnl: number;
  trades: NativeTradeItem[];
}

// ---------------------------------------------------------------------------
// /portfolio/orders, /portfolio/positions/{id}/close (app/api/orders.py)
// ---------------------------------------------------------------------------

export type OrderAction = "BUY" | "ADD";

export interface PlaceOrderRequest {
  instrument_id: number;
  action: OrderAction;
  amount: number | null;
  units: number | null;
  stop_loss_rate: number | null;
  take_profit_rate: number | null;
  is_tsl_enabled: boolean;
  leverage: number;
}

export interface ClosePositionRequest {
  units_to_deduct: number | null;
}

export interface OrderResponse {
  order_id: number;
  status: string;
  broker_order_ref: string | null;
  filled_price: number | null;
  filled_units: number | null;
  fees: number;
  explanation: string;
}

// ---------------------------------------------------------------------------
// /recommendations (app/api/recommendations.py)
// ---------------------------------------------------------------------------

export type RecommendationAction =
  "BUY" | "ADD" | "HOLD" | "EXIT" | "CONSIDERED";
export type RecommendationStatus =
  | "proposed"
  | "approved"
  | "rejected"
  | "executed"
  | "execution_pending"
  | "execution_failed"
  | "timing_deferred"
  | "timing_expired"
  | "cancelled"
  | "considered";

// Data-completeness tier (#1815 §4 / #1820): how well-evidenced the instrument
// is. `insufficient_data` (C<0.40) caps the action layer at HOLD.
export type CompletenessTier = "insufficient_data" | "thin_data" | "full";

export interface RecommendationListItem {
  recommendation_id: number;
  instrument_id: number;
  symbol: string;
  company_name: string;
  // action/status are typed as `str` on the backend (not Literal), so mirror
  // that here. RecommendationAction / RecommendationStatus above are the
  // closed sets the backend currently emits — use them when narrowing.
  action: string;
  status: string;
  rationale: string;
  score_id: number | null;
  model_version: string | null;
  suggested_size_pct: number | null;
  target_entry: number | null;
  cash_balance_known: boolean | null;
  // Data-completeness from the linked score (#1820); null for rows with no
  // score_id or a pre-migration score row.
  data_completeness: number | null;
  completeness_tier: string | null;
  created_at: string;
}

export interface RecommendationsListResponse {
  items: RecommendationListItem[];
  total: number;
  offset: number;
  limit: number;
}

export interface RecommendationDetail {
  recommendation_id: number;
  instrument_id: number;
  symbol: string;
  company_name: string;
  action: string;
  status: string;
  rationale: string;
  score_id: number | null;
  model_version: string | null;
  suggested_size_pct: number | null;
  target_entry: number | null;
  cash_balance_known: boolean | null;
  total_score: number | null;
  data_completeness: number | null;
  completeness_tier: string | null;
  created_at: string;
}

// ---------------------------------------------------------------------------
// /audit (app/api/audit.py)
// ---------------------------------------------------------------------------

// decision_audit.stage / .pass_fail are written by six independent subsystems
// (#1808). These unions enumerate the known vocabulary for the FILTER inputs
// (AuditQuery) + the label/tone maps only. The RESPONSE fields below are typed
// `string` to mirror the BE (which sends them as bare `str`) — the audit display
// must render any value a writer logged, so callers must never assume a closed
// set. The row renderer falls back to the raw string for unknown values.
export type AuditPassFail = "PASS" | "FAIL" | "KICK" | "RETRY" | "DEFER";
export type AuditStage =
  | "execution_guard"
  | "order_client"
  | "manual_order"
  | "liveness_kick"
  | "retry_backoff"
  | "entry_timing";

export interface AuditListItem {
  decision_id: number;
  decision_time: string;
  instrument_id: number | null;
  symbol: string | null;
  company_name: string | null;
  recommendation_id: number | null;
  stage: string;
  model_version: string | null;
  pass_fail: string;
  explanation: string;
}

export interface AuditDetail {
  decision_id: number;
  decision_time: string;
  instrument_id: number | null;
  symbol: string | null;
  company_name: string | null;
  recommendation_id: number | null;
  stage: string;
  model_version: string | null;
  pass_fail: string;
  explanation: string;
  evidence_json: Record<string, unknown> | Record<string, unknown>[] | null;
}

export interface AuditListResponse {
  items: AuditListItem[];
  total: number;
  offset: number;
  limit: number;
}

/**
 * One entry of `scores.penalties_json`. Written by
 * `app/services/scoring.py::_insert_score` — the column carries BOTH penalties
 * and rewards, disambiguated by `kind` (#1635).
 *
 * `kind` is OPTIONAL because rows written before #1635 carry only
 * `{name, deduction, reason}`. Read the discriminator through
 * `lib/scoreExplanation.ts::isReward`, never by testing `kind` directly.
 *
 * Both magnitudes are POSITIVE: `deduction` is subtracted from the score,
 * `addition` is added. Keeping rewards out of `deduction` is deliberate — a
 * negative penalty would corrupt `total_penalty` and the explanation string.
 */
export interface ScorePenaltyItem {
  name: string;
  reason: string;
  kind?: string;
  deduction?: number;
  addition?: number;
}

// ---------------------------------------------------------------------------
// /rankings (app/api/scores.py)
// ---------------------------------------------------------------------------

export interface RankingItem {
  instrument_id: number;
  symbol: string;
  company_name: string;
  sector: string | null;
  // #1675: real GICS sector resolved on-read from the SEC SIC (null for
  // ETFs / non-filers / unmapped SIC). `sector` is the deprecated opaque code.
  gics_sector: string | null;
  coverage_tier: number | null;
  rank: number | null;
  rank_delta: number | null;
  total_score: number | null;
  raw_total: number | null;
  quality_score: number | null;
  value_score: number | null;
  turnaround_score: number | null;
  momentum_score: number | null;
  sentiment_score: number | null;
  confidence_score: number | null;
  // #1825: data-completeness surfaced so high-ranked thin-coverage names are
  // visibly flagged (on `scores` since #1820).
  data_completeness: number | null;
  completeness_tier: string | null;
  penalties_json: ScorePenaltyItem[] | null;
  explanation: string | null;
  model_version: string;
  scored_at: string;
}

export interface RankingsListResponse {
  items: RankingItem[];
  total: number;
  offset: number;
  limit: number;
  model_version: string;
  scored_at: string | null;
}

// ---------------------------------------------------------------------------
// /rankings/coverage (app/api/scores.py) — ranked-vs-universe denominator (#1918)
// ---------------------------------------------------------------------------

export interface RankingsCoverageBucket {
  reason: string;
  label: string;
  count: number;
}

export interface RankingsCoverage {
  model_version: string;
  scored_at: string | null;
  // Tradable universe.
  universe: number;
  // Exactly the count `GET /rankings` returns unfiltered for this run.
  ranked: number;
  // MECE breakdown of (universe - ranked) by exclusion cause.
  not_ranked: RankingsCoverageBucket[];
}

// ---------------------------------------------------------------------------
// /rankings/history/{instrument_id} (app/api/scores.py)
// ---------------------------------------------------------------------------

export interface ScoreHistoryItem {
  scored_at: string;
  total_score: number | null;
  raw_total: number | null;
  quality_score: number | null;
  value_score: number | null;
  turnaround_score: number | null;
  momentum_score: number | null;
  sentiment_score: number | null;
  confidence_score: number | null;
  penalties_json: ScorePenaltyItem[] | null;
  explanation: string | null;
  rank: number | null;
  rank_delta: number | null;
  model_version: string;
}

export interface ScoreHistoryResponse {
  instrument_id: number;
  items: ScoreHistoryItem[];
}

// ---------------------------------------------------------------------------
// /rankings/verdict/{instrument_id} (app/api/scores.py — #1824, P3 of #1815)
//
// The Instrument Analytical Record (IAR, `iar_v1`) shipped by #1823 as the
// nullable JSONB `scores.analytics_json`. EVERY field below is OPTIONAL, not
// merely nullable: the real branches are sparse — a suppressed F/Z emits only
// `{suppressed, reason}` (no `score`/`components`), a missing-input F/Z emits
// `{score:null, reason}`, a standalone `peer_grade` omits `peer_key`/`peer_n`.
// The renderer guards each field's PRESENCE, never assumes a key. Absent /
// null signals render honestly ("not available") — never neutral-filled.
// ---------------------------------------------------------------------------

export interface IarPiotroski {
  score?: number | null;
  components_available?: number;
  band?: string | null;
  components?: Record<string, boolean>;
  suppressed?: boolean;
  reason?: string | null;
}

export interface IarAltmanZ {
  z?: number | null;
  band?: string | null;
  suppressed?: boolean;
  reason?: string | null;
}

export interface IarPositioningSignal {
  signal?: number | null;
  reason?: string | null;
  caveat?: string | null;
  source?: string;
  asof?: string;
  // insider
  net_shares?: number | null;
  shares_outstanding?: number;
  // 13F
  delta_shares_pct?: number;
  // short interest
  short_pct?: number;
  days_to_cover?: number;
  falling?: boolean;
  // freshness gates (instrument_analytics._short_interest_from_row)
  max_age_days?: number;
  shares_outstanding_asof?: string;
}

export interface IarPeerFamily {
  absolute?: number;
  percentile?: number | null;
  hybrid?: number;
}

export interface IarPeerGrade {
  peer_key?: string;
  peer_n?: number;
  basis?: string;
  reason?: string;
  families?: Record<string, IarPeerFamily>;
}

export interface IarAnalytics {
  schema?: string;
  piotroski?: IarPiotroski;
  altman_z?: IarAltmanZ;
  positioning?: {
    insider_net_90d?: IarPositioningSignal;
    inst_13f_qoq?: IarPositioningSignal;
    short_interest?: IarPositioningSignal;
  };
  peer_grade?: IarPeerGrade;
}

/** Why an instrument carries no current rank (#3389), in the backend's precedence order. */
export type NotRankedReason = "not_tradable" | "not_analysable" | "not_in_latest_run" | "no_rank";

/** One family's share of `raw_total`: weight × score under the row's model_version. */
export interface FamilyContribution {
  family: string;
  weight: number;
  score: number;
  contribution: number;
}

/** Per-family data usability recorded at scoring time (#3389 c). `missing` = the family
 *  observed no input and its stored score is the default fill, not a verdict. */
export type FamilyUsability = "usable" | "missing" | "stale" | "quarantined";

/** One family's evidence status under the row's model_version (#3389 c). */
export interface FamilyEvidenceItem {
  family: string;
  maturity:
    | "untested"
    | "under_test"
    | "inconclusive"
    | "failed"
    | "passed_backtest"
    | "passed_forward"
    | "retired";
  purpose: "return_signal" | "risk_avoid_signal" | "eligibility_constraint" | "context";
  evidence_ref: string;
  /** `null` on rows scored before usability was recorded: unknown, never usable. */
  usability: FamilyUsability | null;
}

export interface VerdictScore {
  scored_at: string;
  model_version: string;
  /** Stored rank — may belong to an older run. Read it only when `ranked`. */
  rank: number | null;
  rank_delta: number | null;
  /** True iff `GET /rankings` would list this row (latest run, tradable, analysable, ranked). */
  ranked: boolean;
  not_ranked_reason: NotRankedReason | null;
  filings_status: string | null;
  /** Largest first; sums to `raw_total`. */
  contributions: FamilyContribution[];
  /** One per family; empty for a model_version with no registry. */
  families: FamilyEvidenceItem[];
  total_score: number | null;
  raw_total: number | null;
  quality_score: number | null;
  value_score: number | null;
  turnaround_score: number | null;
  momentum_score: number | null;
  sentiment_score: number | null;
  confidence_score: number | null;
  data_completeness: number | null;
  completeness_tier: string | null;
  penalties_json: ScorePenaltyItem[] | null;
  explanation: string | null;
  analytics_json: IarAnalytics | null;
}

export type NotScoredReason =
  | "not_tradable"
  | "not_a_stock"
  | "not_analysable"
  | "no_inputs"
  | "eligible_unscored";

/** Why an instrument has no score row — the ranking engine's eligibility gate (#3389 d). */
export interface NotScored {
  reason: NotScoredReason;
  filings_status: string | null;
  /** eToro instrument type description, e.g. "ETF". */
  instrument_type: string | null;
}

export interface VerdictResponse {
  instrument_id: number;
  score: VerdictScore | null;
  /** Set only when `score` is null and the instrument exists. */
  not_scored: NotScored | null;
}

// ---------------------------------------------------------------------------
// /theses/{instrument_id} (app/api/theses.py)
// ---------------------------------------------------------------------------

// #2013 — structured what-changed vs the prior thesis version. Mirrors
// app/services/thesis_diff.ThesisDiff via ThesisDiffModel (app/api/theses.py);
// computed on read from the two append-only rows, never stored.
export interface ThesisFieldChange {
  from_value: string | null;
  to_value: string | null;
}

export interface ThesisConfidenceChange {
  from_value: number | null;
  to_value: number | null;
  delta: number | null;
}

export interface ThesisTargetChange {
  field: string;
  from_value: number | null;
  to_value: number | null;
  kind: "added" | "removed" | "moved";
  rel_move: number | null;
}

export interface ThesisDiff {
  prev_version: number;
  curr_version: number;
  stance: ThesisFieldChange | null;
  thesis_type: ThesisFieldChange | null;
  confidence: ThesisConfidenceChange | null;
  targets: ThesisTargetChange[];
  break_conditions_added: string[];
  break_conditions_removed: string[];
  memo_sections_added: string[];
  memo_sections_removed: string[];
  memo_sections_changed: string[];
  prompt_version: ThesisFieldChange | null;
  model: ThesisFieldChange | null;
  material: boolean;
  summary: string;
}

/** #2051 — machine-checkable break predicate (#2012). `predicate_index`
 *  aligns with `break_conditions_json`; conditions without a predicate row
 *  are prose (unmonitored). `fired_at`/`observed_value` non-null iff the
 *  predicate's at-most-one break event exists. */
export interface ThesisBreakPredicate {
  predicate_index: number;
  metric: string;
  op: string; // '<' | '>'
  threshold: number | null; // null for the two regime metrics
  unit: string;
  /** 'pending' | 'armed' | 'already_true' | 'already_true_after_gap' */
  baseline_state: string;
  baselined_at: string | null;
  fired_at: string | null;
  observed_value: number | null;
}

export interface ThesisDetail {
  thesis_id: number;
  instrument_id: number;
  thesis_version: number;
  thesis_type: string;
  stance: string;
  confidence_score: number | null;
  buy_zone_low: number | null;
  buy_zone_high: number | null;
  base_value: number | null;
  bull_value: number | null;
  bear_value: number | null;
  break_conditions_json: string[] | null;
  memo_markdown: string;
  critic_json: Record<string, unknown> | null;
  created_at: string;
  /** Provenance (#2000): stamped at insert since #1919 PR-A; null on
   *  pre-#1919 rows. prompt_version "v1" memos priced targets with NO
   *  current price in context (#1987) — the pane surfaces this. */
  prompt_version?: string | null;
  model?: string | null;
  provider?: string | null;
  /** #2436 stored subject-identity verdict; surfaced by #2306. NOT a filter —
   *  the row stays visible as the truthful record. `false` = the memo never
   *  names its own instrument, so its figures may belong to another company;
   *  `null` = never checked. Both are refused by portfolio / scoring /
   *  entry-timing / alerts / reporting. Read it via
   *  `@/lib/thesisQuarantine`, never by comparing to `false` — NULL refuses
   *  too. */
  subject_identity_ok: boolean | null;
  /** Server-computed staleness (#1902 single source: find_stale_instruments).
   *  Populated only on the latest-thesis GET; null on history/POST payloads. */
  is_stale?: boolean | null;
  stale_reason?: string | null;
  /** #2071 — magnitude for data-driven reasons (price_move/band_exit/news_spike). */
  stale_detail?: string | null;
  /** #2013 — diff vs the version-1 predecessor; null on v1 rows. */
  diff?: ThesisDiff | null;
  /** #2051 — index-aligned machine-checkable predicates; empty when the
   *  thesis is unscanned or all conditions are prose. */
  break_predicates?: ThesisBreakPredicate[];
}

export interface ThesisHistoryResponse {
  instrument_id: number;
  items: ThesisDetail[];
  total: number;
  offset: number;
  limit: number;
}

// #1902 — GET /theses (library: latest thesis per instrument + context).
// Thesis fields are null on the "held but no thesis yet" rows the library
// prepends so the dashboard staleness alert always lands on visible rows.
export interface ThesisLibraryItem {
  instrument_id: number;
  symbol: string;
  company_name: string;
  thesis_id: number | null;
  thesis_version: number | null;
  thesis_type: string | null;
  stance: string | null;
  confidence_score: number | null;
  buy_zone_low: number | null;
  buy_zone_high: number | null;
  created_at: string | null;
  critic_verdict: string | null;
  /** null = fresh, or outside refresh scope (not tradable / not analysable). */
  stale_reason: string | null;
  /** #2071 — magnitude for data-driven reasons; null otherwise. */
  stale_detail: string | null;
  is_held: boolean;
  latest_score: number | null;
  latest_rank: number | null;
  run_status: string | null; // 'running' | 'ok' | 'failed' (DB CHECK) | null pre-#1919
  run_error: string | null;
  run_trigger: string | null;
  run_started_at: string | null;
  /** #2013 — compact field-level what-changed vs the predecessor version;
   *  null/false on v1 rows, gap rows, or an unchanged regen. */
  last_change_summary: string | null;
  last_change_material: boolean;
  /** #2436 verdict; see `ThesisDetail.subject_identity_ok`.
   *  ⚠ null ALSO on the held-but-unthesised rows this list deliberately
   *  includes, where `thesis_id` is null too — gate any marker on
   *  `thesis_id !== null` or "no thesis yet" renders as "quarantined". */
  subject_identity_ok: boolean | null;
}

export interface ThesisLibraryResponse {
  items: ThesisLibraryItem[];
  total: number;
  offset: number;
  limit: number;
}

// Phase 2.4 — POST /instruments/{symbol}/thesis
export interface GenerateThesisResponse {
  cached: boolean;
  thesis: ThesisDetail;
}

// ---------------------------------------------------------------------------
// /filings/{instrument_id} (app/api/filings.py)
// ---------------------------------------------------------------------------

/** Parsed Form 12b-25 fields for an NT 10-K / NT 10-Q row (#1015).
 *  Mirrors app/api/filings.py NtNoticeSummary. */
export interface NtNoticeSummary {
  late_form: string; // '10-K' | '10-Q'
  period_of_report: string | null;
  grace_period_days: number; // 15 for 10-K, 5 for 10-Q (Rule 12b-25(b))
  reason_excerpt: string | null;
  results_change_anticipated: boolean | null;
}

/** Parsed PRE 14A / PRER14A meeting-agenda proposal signal (#1892).
 *  Mirrors app/api/filings.py Pre14aSignalSummary. */
export interface Pre14aSignalSummary {
  proposal_count: number;
  reverse_stock_split_proposal: boolean;
  authorized_share_increase_proposal: boolean;
  say_on_pay_advisory_vote: boolean;
  agenda_items: string[];
}

/** Parsed 424B cover offering (Reg S-K Item 501(b)(3)) — #1816.
 *  Mirrors app/api/filings.py OfferingSummary. Every money field is
 *  nullable: NULL means the cover presentation was not resolvable
 *  (percent-of-principal notes, resale shelves, non-tabular covers) —
 *  never a guessed value. */
export interface OfferingSummary {
  subtype: string;
  is_issuer_offering: boolean | null;
  price_per_unit: number | null;
  unit_label: string | null;
  aggregate_offering_amount: number | null;
  underwriting_discount: number | null;
  net_proceeds_to_issuer: number | null;
  proceeds_to_selling_holders: number | null;
  currency: string;
  security_type: string | null;
}

/** Parsed tender-offer / going-private event (Reg M-A: Schedule TO / 14D-9 / 13E-3) — #1982.
 *  Mirrors app/api/filings.py TenderEventSummary. One row per (accession, instrument); only
 *  `role` + `subject_company_name` are non-null. The four transaction-type checkboxes are
 *  orthogonal tri-state flags (true/false/null) stored uncollapsed by design — null means the
 *  cover box was unresolvable, never a guessed value. `board_recommendation` is the SEC Item
 *  1012(a) position (accept/reject/neutral/unable); kept `string | null` to mirror the Pydantic
 *  `str | None` exactly. */
export interface TenderEventSummary {
  role: "subject" | "offeror";
  subject_company_name: string;
  offeror_names: string[] | null;
  is_third_party_tender: boolean | null;
  is_issuer_tender: boolean | null;
  is_going_private: boolean | null;
  amends_13d: boolean | null;
  is_final_amendment: boolean | null;
  amendment_no: number | null;
  offer_price_per_unit: number | null;
  unit_label: string | null;
  currency: string | null;
  expiration_date: string | null;
  board_recommendation: string | null;
}

export interface FilingItem {
  filing_event_id: number;
  instrument_id: number;
  filing_date: string;
  filing_type: string | null;
  provider: string;
  /**
   * Provider's primary filing identifier (#565). For SEC filings this
   * is the accession number; FilingsPane appends `?accession=...` to
   * the 10-K drilldown so non-latest rows route to their specific
   * filing instead of always landing on the latest.
   */
  accession_number: string | null;
  source_url: string | null;
  primary_document_url: string | null;
  extracted_summary: string | null;
  red_flag_score: number | null;
  created_at: string;
  /** Form 12b-25 detail for NT 10-K / NT 10-Q rows (#1015); null otherwise. */
  nt_notice: NtNoticeSummary | null;
  /** Meeting-agenda proposal signal for PRE 14A / PRER14A rows (#1892);
   *  null otherwise. */
  pre14a_signal: Pre14aSignalSummary | null;
  /** Parsed 424B cover offering for tier-1 424B rows (#1816); null otherwise. */
  offering: OfferingSummary | null;
  /** Parsed tender-offer / going-private event for Schedule TO / 14D-9 / 13E-3 rows (#1982);
   *  null otherwise. */
  tender: TenderEventSummary | null;
}

export interface FilingsListResponse {
  instrument_id: number;
  symbol: string | null;
  items: FilingItem[];
  total: number;
  offset: number;
  limit: number;
}

// Per-(quarter, filing_type) counts for the filings-analytics drill (#592).
export interface FilingQuarterCount {
  quarter: string; // "YYYY-Qn"
  filing_type: string;
  count: number;
}

export interface FilingQuarterlyCounts {
  instrument_id: number;
  symbol: string | null;
  counts: FilingQuarterCount[];
}

export interface RedFlagTrendPoint {
  quarter: string; // "YYYY-Qn"
  avg_score: number; // mean red_flag_score over scored filings that quarter
  n: number; // number of scored (non-null) filings in the quarter
}

export interface RedFlagTrend {
  instrument_id: number;
  symbol: string | null;
  points: RedFlagTrendPoint[];
}

// #1754 calendar-of-events
export type CalendarScope = "portfolio" | "watchlist" | "all";
export type MarketDayType = "open" | "half_day" | "closed" | "not_modelled";

export interface MarketStatusDay {
  date: string; // YYYY-MM-DD
  day_type: MarketDayType;
  reason: string | null; // why non-open (holiday / "Weekend"); null on open days
}

export interface MarketStatusRow {
  profile: SessionProfile;
  label: string;
  timezone: string;
  holidays_modelled: boolean;
  week: MarketStatusDay[];
}

export interface UpcomingExDividend {
  symbol: string;
  instrument_id: number;
  ex_date: string; // YYYY-MM-DD
  pay_date: string | null;
}

export interface UpcomingExpectedFiling {
  symbol: string;
  instrument_id: number;
  filing_type: string; // "10-Q" | "10-K"
  window_start: string; // YYYY-MM-DD — expected-window start (not an exact date)
  window_end: string; // YYYY-MM-DD
}

export interface CalendarEvents {
  scope: CalendarScope;
  as_of: string; // YYYY-MM-DD
  market_status: MarketStatusRow[];
  ex_dividends: UpcomingExDividend[];
  expected_filings: UpcomingExpectedFiling[];
}

// ---------------------------------------------------------------------------
// /news/{instrument_id} (app/api/news.py)
// ---------------------------------------------------------------------------

export interface NewsItem {
  news_event_id: number;
  instrument_id: number;
  event_time: string;
  source: string | null;
  headline: string;
  category: string | null;
  sentiment_score: number | null;
  importance_score: number | null;
  snippet: string | null;
  url: string | null;
}

export interface NewsListResponse {
  instrument_id: number;
  symbol: string | null;
  items: NewsItem[];
  total: number;
  offset: number;
  limit: number;
}

// ---------------------------------------------------------------------------
// /portfolio/copy-trading (app/api/copy_trading.py)
// ---------------------------------------------------------------------------

export interface MirrorPositionItem {
  position_id: number;
  instrument_id: number;
  symbol: string | null;
  company_name: string | null;
  is_buy: boolean;
  units: number;
  amount: number;
  open_rate: number;
  open_conversion_rate: number;
  open_date_time: string;
  current_price: number | null;
  market_value: number;
  unrealized_pnl: number;
}

export interface MirrorSummary {
  mirror_id: number;
  active: boolean;
  initial_investment: number;
  deposit_summary: number;
  withdrawal_summary: number;
  available_amount: number;
  closed_positions_net_profit: number;
  mirror_equity: number;
  position_count: number;
  positions: MirrorPositionItem[];
  started_copy_date: string;
  closed_at: string | null;
}

export interface CopyTraderSummary {
  parent_cid: number;
  parent_username: string;
  mirrors: MirrorSummary[];
  total_equity: number;
}

export interface CopyTradingResponse {
  traders: CopyTraderSummary[];
  total_mirror_equity: number;
  display_currency: string;
}

/** A copied position the trader closed while we copied them (#1927).
 *  Surfaced as an exit event, not a valuation — we hold entry size +
 *  observed-close time but NOT the trader's exit price, so there is no
 *  current_price / realized_pnl. `amount` is in display currency;
 *  `open_rate` is intentionally absent. Mirrors
 *  app/api/copy_trading.py::MirrorClosedPositionItem. */
export interface MirrorClosedPositionItem {
  position_id: number;
  instrument_id: number;
  symbol: string | null;
  company_name: string | null;
  is_buy: boolean;
  units: number;
  amount: number;
  open_date_time: string;
  closed_detected_at: string;
}

export interface MirrorDetailResponse {
  parent_username: string;
  mirror: MirrorSummary;
  closed_positions: MirrorClosedPositionItem[];
  display_currency: string;
}

// ---------------------------------------------------------------------------
// Budget (mirrors app/api/budget.py)
// ---------------------------------------------------------------------------

export interface TaxReserveFlagRow {
  ref: string;
  detail: string[];
  years: string[] | null;
}

export interface TaxReserveFlag {
  code: string;
  omission: boolean;
  count: number;
  rows: TaxReserveFlagRow[];
}

export interface TaxReserveYear {
  tax_year: string;
  cgt_gbp: string;
  income_buffer_gbp: string;
  total_gbp: string;
  complete: boolean;
}

/**
 * The budget's tax reserve (#3616 slice 3d-4a, Design 7). Every GBP amount is an exact decimal string; an
 * unavailable reserve has no amounts (`total_gbp` null), not zeros.
 */
export interface TaxReserve {
  status: "available" | "incomplete" | "unavailable";
  reason:
    | "environment_mismatch"
    | "ledger_scope_not_demo"
    | "no_effective_run"
    | "year_unsupported"
    | null;
  reason_years: string[];
  matching_run_id: number | null;
  scenario: "basic" | "higher";
  labels: string[];
  figure_class: "provisional";
  reasons: string[];
  assumption_ids: string[];
  assumption_definitions: Record<string, string>;
  flags: TaxReserveFlag[];
  years: TaxReserveYear[];
  total_gbp: string | null;
}

export interface BudgetStateResponse {
  cash_balance: number | null;
  deployed_capital: number;
  mirror_equity: number;
  working_budget: number | null;
  /** Null when the reserve is unavailable. */
  estimated_tax_gbp: number | null;
  /** Null when the reserve is unavailable or the GBP→USD conversion failed. */
  estimated_tax_usd: number | null;
  gbp_usd_rate: number | null;
  cash_buffer_reserve: number;
  available_for_deployment: number | null;
  cash_buffer_pct: number;
  cgt_scenario: "basic" | "higher";
  tax_year: string;
  tax_reserve: TaxReserve;
  conversion_diagnostic: "fx_rate_unavailable" | null;
}

export interface CapitalEventResponse {
  event_id: number;
  event_time: string;
  event_type: "injection" | "withdrawal" | "tax_provision" | "tax_release";
  amount: number;
  currency: "USD" | "GBP";
  source: "operator" | "system" | "broker_sync";
  note: string | null;
  created_by: string | null;
}

export interface BudgetConfigResponse {
  cash_buffer_pct: number;
  cgt_scenario: "basic" | "higher";
  updated_at: string;
  updated_by: string;
  reason: string;
}

// ---------------------------------------------------------------------------
// /coverage (app/api/coverage.py) — admin coverage surface (#268 Chunk H)
// ---------------------------------------------------------------------------

export type FilingsStatus =
  | "analysable"
  | "insufficient"
  | "fpi"
  | "no_primary_sec_cik"
  | "structurally_young"
  | "unknown";

export interface CoverageSummaryResponse {
  checked_at: string;
  analysable: number;
  insufficient: number;
  fpi: number;
  no_primary_sec_cik: number;
  structurally_young: number;
  unknown: number;
  null_rows: number;
  total_tradable: number;
}

export interface InsufficientRow {
  instrument_id: number;
  symbol: string;
  company_name: string | null;
  cik: string | null;
  filings_status: "insufficient" | "structurally_young";
  filings_backfill_attempts: number;
  filings_backfill_last_at: string | null;
  filings_backfill_reason: string | null;
  earliest_sec_filing_date: string | null;
}

export interface InsufficientListResponse {
  checked_at: string;
  rows: InsufficientRow[];
}

// Capability-override drift (#531). Wraps GET /admin/capability-overrides —
// exchange rows whose ``capabilities`` JSONB diverges from the migration-071
// seed default for their asset_class.
export interface CapabilityCellDiff {
  capability: string;
  seed_providers: string[];
  current_providers: string[];
}

export interface ExchangeOverrideRow {
  exchange_id: string;
  exchange_name: string | null;
  asset_class: string | null;
  diffs: CapabilityCellDiff[];
}

export interface OverridesListResponse {
  checked_at: string;
  total_overrides: number;
  rows: ExchangeOverrideRow[];
}

// ---------------------------------------------------------------------------
// /sync/layers/v2 (app/api/sync.py — A.5 chunk 0+)
// ---------------------------------------------------------------------------

export type LayerStateStr =
  | "healthy"
  | "running"
  | "retrying"
  | "degraded"
  | "action_needed"
  | "secret_missing"
  | "cascade_waiting"
  | "disabled";

export interface LayerEntry {
  layer: string;
  display_name: string;
  state: LayerStateStr;
  last_updated: string | null;
  plain_language_sla: string;
}

export interface ActionNeededItem {
  root_layer: string;
  display_name: string;
  category:
    | "auth_expired"
    | "rate_limited"
    | "source_down"
    | "schema_drift"
    | "db_constraint"
    | "data_gap"
    | "upstream_waiting"
    | "master_key_missing"
    | "internal_error";
  operator_message: string;
  operator_fix: string | null;
  self_heal: boolean;
  consecutive_failures: number;
  affected_downstream: string[];
  /**
   * First line of the most recent captured exception
   * (sync_layer_progress.error_message). Populated by #645 forensics.
   * Null when the layer has never recorded a forensic message — older
   * pre-#645 rows stay null until the next failure is recorded.
   */
  error_excerpt?: string | null;
}

export interface SecretMissingItem {
  layer: string;
  display_name: string;
  missing_secret: string;
  operator_fix: string;
}

export interface LayerSummaryV2 {
  layer: string;
  display_name: string;
  last_updated: string | null;
}

export interface CascadeGroup {
  root: string;
  affected: string[];
}

export interface SyncLayersV2Response {
  generated_at: string;
  system_state: "ok" | "catching_up" | "needs_attention";
  system_summary: string;
  action_needed: ActionNeededItem[];
  degraded: LayerSummaryV2[];
  secret_missing: SecretMissingItem[];
  healthy: LayerSummaryV2[];
  disabled: LayerSummaryV2[];
  cascade_groups: CascadeGroup[];
  layers: LayerEntry[];
}

// ---------------------------------------------------------------------------
// /sync/layers/{name}/enabled (app/api/sync.py — A.5 chunk 2)
// ---------------------------------------------------------------------------

export interface LayerEnabledResponse {
  layer: string;
  display_name: string;
  is_enabled: boolean;
  warning: string | null;
}

// ---------------------------------------------------------------------------
// #315 Phase 3 — alerts strip (app/api/alerts.py)
// ---------------------------------------------------------------------------

export type GuardRejectionAction = "BUY" | "ADD" | "HOLD" | "EXIT";

export interface GuardRejection {
  decision_id: number;
  decision_time: string; // ISO TIMESTAMPTZ
  instrument_id: number | null;
  symbol: string | null;
  action: GuardRejectionAction | null;
  explanation: string;
}

export interface GuardRejectionsResponse {
  alerts_last_seen_decision_id: number | null;
  unseen_count: number;
  rejections: GuardRejection[];
}

// ---------------------------------------------------------------------------
// #396/#401 position alerts (app/api/alerts.py)
// ---------------------------------------------------------------------------

export type PositionAlertType = "sl_breach" | "tp_breach" | "thesis_break";

export interface PositionAlert {
  alert_id: number;
  alert_type: PositionAlertType;
  instrument_id: number;
  symbol: string;
  opened_at: string;
  resolved_at: string | null;
  detail: string;
  current_bid: string | null; // Decimal serialized as string by pydantic
}

export interface PositionAlertsResponse {
  alerts_last_seen_position_alert_id: number | null;
  unseen_count: number;
  alerts: PositionAlert[];
}

// ---------------------------------------------------------------------------
// #397/#402 coverage status drops (app/api/alerts.py)
// ---------------------------------------------------------------------------

export interface CoverageStatusDrop {
  event_id: number;
  instrument_id: number;
  symbol: string;
  changed_at: string;
  old_status: string;
  new_status: string | null;
}

export interface CoverageStatusDropsResponse {
  alerts_last_seen_coverage_event_id: number | null;
  unseen_count: number;
  drops: CoverageStatusDrop[];
}

// ---------------------------------------------------------------------------
// #1922 rank moves on held instruments (app/api/alerts.py)
// ---------------------------------------------------------------------------

export interface RankMove {
  score_id: number;
  instrument_id: number;
  symbol: string;
  scored_at: string;
  rank: number;
  rank_delta: number; // prior_rank - new_rank: positive = moved up the board
}

export interface RankMovesResponse {
  alerts_last_seen_rank_event_id: number | null;
  unseen_count: number;
  moves: RankMove[];
}

// ---------------------------------------------------------------------------
// #2013 thesis-change alert feed (app/api/alerts.py)
// ---------------------------------------------------------------------------

export interface ThesisChange {
  thesis_id: number;
  instrument_id: number;
  symbol: string;
  thesis_version: number;
  created_at: string;
  summary: string; // deterministic one-liner from thesis_diff (stance/type/targets)
  stance_from: string | null;
  stance_to: string | null;
}

export interface ThesisChangesResponse {
  alerts_last_seen_thesis_change_id: number | null;
  unseen_count: number;
  changes: ThesisChange[];
}

// ---------------------------------------------------------------------------
// #2051 thesis-break alert feed (app/api/alerts.py, PR-B of #2012)
// ---------------------------------------------------------------------------

export interface ThesisBreakEventAlert {
  break_event_id: number;
  thesis_id: number;
  instrument_id: number;
  symbol: string;
  predicate_index: number;
  metric: string;
  op: string; // '<' | '>'
  threshold: number | null; // null for the two regime metrics
  observed_value: number;
  observed_as_of: string | null;
  source_text: string; // the writer's verbatim break condition
  fired_at: string;
}

export interface ThesisBreaksResponse {
  alerts_last_seen_break_event_id: number | null;
  unseen_count: number;
  breaks: ThesisBreakEventAlert[];
}

// ---------------------------------------------------------------------------
// #1902 thesis-staleness snapshot (app/api/alerts.py)
// ---------------------------------------------------------------------------

/** Standing-condition snapshot — no cursor/seen semantics. The card clears
 *  when the thesis regenerates, not when the operator acknowledges it. */
export interface ThesisStalenessItem {
  instrument_id: number;
  symbol: string;
  reason: string; // find_stale_instruments StaleReason (open string)
  detail: string | null; // #2071 — magnitude for data-driven reasons
  latest_thesis_at: string | null; // null = held instrument has no thesis at all
}

export interface ThesisStalenessResponse {
  items: ThesisStalenessItem[];
}

// ---------------------------------------------------------------------------
// #1076 / #1064 admin control hub (app/api/processes.py)
// ---------------------------------------------------------------------------
//
// Mirrors the Pydantic response models in app/api/processes.py at PR4
// (commit f6a9ac4). Drift from this shape silently breaks the
// ProcessesTable; keep the two in sync — see api-shape-and-types.md.

export type ProcessLane =
  | "setup"
  | "universe"
  | "candles"
  | "sec"
  | "ownership"
  | "fundamentals"
  | "ops"
  | "ai";

export type ProcessMechanism = "bootstrap" | "scheduled_job" | "ingest_sweep";

/**
 * #1530 C7 — page-scope role. Mirrors backend
 * `app/services/processes/__init__.py::ProcessRole`. The Processes page
 * shows only `steady_state` jobs (the ones that keep the system current)
 * in its main view; `bootstrap` / `backfill` rows (run at install or
 * manually) fold into a separate collapsed "Bootstrap & backfill" section.
 */
export type ProcessRole = "steady_state" | "bootstrap" | "backfill";

export type ProcessStatus =
  | "idle"
  | "pending_first_run"
  | "running"
  | "ok"
  // #2218 — the run COMPLETED and made no progress. Not `ok` (that is what
  // OpenFIGI resolution reported for seven weeks while it was dark) and not
  // `failed` (nothing raised, so there is no error to show).
  | "degraded"
  | "failed"
  | "pending_retry"
  | "cancelled"
  | "disabled";

/**
 * #1512 — single computed health verdict that collapses the two
 * orthogonal axes (`status` + `stale_reasons`) into one signal. The
 * main Processes row renders this pill, not the raw axes, so
 * contradictory combos ("ok + schedule missed") are impossible. Derived
 * by `app/services/processes/health_verdict.py::compute_verdict`.
 */
export type HealthVerdict =
  | "current"
  | "working"
  | "self_healing"
  | "attention"
  // #1689 — muted: an aged, exhausted one-shot (bootstrap/backfill) failure.
  // Folds into the collapsed Manual & backfill section; not a steady-state red.
  | "stale_manual"
  // #1831 — grey: disabled by the global kill switch. The halt is the normal
  // unattended-loop state, so a paused job is NOT a "problem" (the banner
  // conveys the halt); a genuinely-failed halted job still reads `attention`.
  | "paused";

export type ProcessRunStatus =
  "success" | "failure" | "partial" | "cancelled" | "skipped" | "degraded";

export type CursorKind =
  | "filed_at"
  | "accession"
  | "instrument_offset"
  | "stage_index"
  | "epoch"
  | "atom_etag";

export interface ErrorClassSummaryResponse {
  error_class: string;
  count: number;
  last_seen_at: string;
  sample_message: string;
  sample_subject: string | null;
}

export interface ProcessRunSummaryResponse {
  run_id: number;
  started_at: string;
  finished_at: string;
  duration_seconds: number;
  rows_processed: number | null;
  rows_skipped_by_reason: Record<string, number>;
  rows_errored: number;
  /**
   * #3111 slice 5 — positive `JobProgress.errors` buckets. A SECOND error
   * counter, disjointly written from `rows_errored` and NOT summable with it.
   * `null` = the run reports no JobProgress at all (sql/254: NULL is not the
   * same as reporting zero); `{}` = reported, none positive.
   */
  progress_errors: Record<string, number> | null;
  status: ProcessRunStatus;
  cancelled_by_operator_id: string | null;
}

export interface ActiveRunSummaryResponse {
  run_id: number;
  /**
   * #2274 — which table `run_id` keys. The orchestrator wrapper rows publish a
   * `sync_runs.sync_run_id` in the same slot every other scheduled row
   * publishes a `job_runs.run_id`, so the bare number is ambiguous without it.
   */
  run_kind: "job_run" | "sync_run" | "bootstrap_run";
  started_at: string;
  rows_processed_so_far: number | null;
  progress_units_done: number | null;
  progress_units_total: number | null;
  last_progress_at: string | null;
  is_cancelling: boolean;
}

/**
 * Operator-amendment §A1 four-case stale model (PR8 / #1083).
 * Multiple reasons can fire on one row simultaneously; empty array
 * means the row is not stale.
 */
export type StaleReason =
  | "schedule_missed"
  | "watermark_gap"
  | "queue_stuck"
  | "mid_flight_stuck"
  // #2274 — the run has been `running` past its whole-run wall-clock ceiling.
  // Unlike mid_flight_stuck it ignores the heartbeat, so a job that ticks
  // forever cannot mute it.
  | "runtime_ceiling";

export interface ProcessWatermarkResponse {
  cursor_kind: CursorKind;
  cursor_value: string;
  human: string;
  last_advanced_at: string;
}

export interface ProcessRowResponse {
  process_id: string;
  display_name: string;
  lane: ProcessLane;
  mechanism: ProcessMechanism;
  // #1530 C7 — page-scope role (steady_state | bootstrap | backfill).
  // The main Processes view shows only steady_state rows; bootstrap /
  // backfill rows fold into the collapsed "Bootstrap & backfill" section.
  role: ProcessRole;
  status: ProcessStatus;
  last_run: ProcessRunSummaryResponse | null;
  active_run: ActiveRunSummaryResponse | null;
  cadence_human: string;
  cadence_cron: string | null;
  next_fire_at: string | null;
  watermark: ProcessWatermarkResponse | null;
  can_iterate: boolean;
  can_full_wash: boolean;
  can_cancel: boolean;
  last_n_errors: ErrorClassSummaryResponse[];
  stale_reasons: StaleReason[];
  // #1512 — single computed health verdict + inline reason. The main
  // row renders `health_verdict`; `status` + `stale_reasons` stay on the
  // payload for the drill-in. `verdict_reason` is the inline explanation
  // (folds #1230 — reason visible without hover).
  health_verdict: HealthVerdict;
  self_healing: boolean;
  verdict_reason: string;
  // PR2 #1064 — operator-exposable params for the drill-in Advanced
  // disclosure. Empty list for bootstrap + ingest_sweep mechanisms.
  // Non-empty only for scheduled jobs that declare
  // ``ScheduledJob.params_metadata`` (e.g. sec_13f_quarterly_sweep).
  params_metadata: ParamMetadata[];
  // PR4 #1082 — operator-facing description for the ⓘ tooltip. Empty
  // when the registry entry has no description; the FE hides the
  // icon on empty rather than showing a blank popover.
  description: string;
  // #2274 — HISTORICAL orphan-reap counts over the backend's trailing
  // window (`scheduled_adapter.RECENT_REAP_WINDOW_DAYS`, 7 days).
  //
  // `events` counts reap INCIDENTS, not rows: one boot reaps every orphaned
  // row in a single UPDATE, so `runs` can be much larger than `events` (one
  // `thesis_refresh` boot wrote off 25 runs in one instant). `runs` is how
  // much work was lost; `events` is how often it happened. Render `events`
  // as the count and `runs` only when the two differ, or the chip claims 25
  // failures where there was one.
  //
  // ⚠ Not a health claim and NOT part of `health_verdict` — a chronic,
  // largely deploy-caused condition must not repaint the row red (#1831).
  // Render it muted and historical so it can never read as a second status
  // disagreeing with the verdict pill. 0 for bootstrap / ingest_sweep rows,
  // which are not backed by `job_runs`.
  recent_reap_events: number;
  recent_reap_runs: number;
}

/**
 * #2274 — one job that would carry the reap chip but has no row in `rows`.
 *
 * "Uncovered" means exactly one thing: no row whose `process_id` equals
 * `job_name`. Most of the residual is sync-orchestrator layer jobs, which are
 * reachable through `/sync/layers/v2` and the DAG drill-in (those carry data
 * freshness, not reap recurrence) — but the filter is "any job_name with no
 * row", so an outside-DAG or recently-renamed job can enter the list.
 *
 * ⚠ So the copy says "not in this table" and promises nothing about where
 * else to look. Both overclaims are defects: "nowhere else" is false for the
 * layer jobs, and "look at the sync layers" is false for the rest.
 */
export interface UncoveredReapResponse {
  job_name: string;
  /** Reap incidents — one boot's batch is ONE event, however many rows it wrote off. */
  events: number;
  /** `job_runs` rows those incidents wrote off. */
  runs: number;
}

export interface ProcessListResponse {
  rows: ProcessRowResponse[];
  partial: boolean;
  /**
   * ⚠ `null` is NOT `[]`. `[]` means "measured, none"; `null` means "not
   * evaluated" — an adapter raised (so the covered set would be short and the
   * residual would name well-covered jobs), or the residual read itself
   * failed. Render nothing for either, but never report `null` as an
   * all-clear.
   *
   * ⚠ `null` does NOT imply `partial`. That flag means "some lanes are
   * omitted", and a failed disclosure read omits no lanes — conflating them
   * would show a false outage banner.
   *
   * Optional as well as nullable so a cached payload predating the field does
   * not break the page; treat absent exactly as `null`.
   */
  uncovered_reaps?: UncoveredReapResponse[] | null;
}

export type TriggerMode = "iterate" | "full_wash";
export type CancelMode = "cooperative" | "terminate";

export interface TriggerRequestBody {
  mode: TriggerMode;
}

export interface TriggerResponse {
  request_id: number | null;
  mode: TriggerMode;
}

export interface CancelRequestBody {
  mode: CancelMode;
  /**
   * #2274 — the run the operator was looking at when they opened the confirm
   * dialog. The server refuses with `run_changed` rather than cancelling a
   * different run that started while the dialog was open. Always send it when
   * the row has an `active_run`; omitting it restores the old take-whatever-
   * is-running behaviour, which is only correct for a caller with no row.
   */
  target_run_id?: number;
}

export interface CancelResponse {
  target_run_kind: "bootstrap_run" | "job_run" | "sync_run";
  target_run_id: number;
}

// Reasons emitted by app/api/processes.py 409 paths. The FE renders one
// tooltip per reason — anything else falls back to a generic copy.
export type TriggerConflictReason =
  | "kill_switch_active"
  | "bootstrap_already_running"
  | "bootstrap_state_missing"
  | "bootstrap_not_resumable"
  | "iterate_already_pending"
  | "full_wash_already_pending"
  | "active_run_in_progress"
  | "shared_source_active_run"
  | "shared_source_full_wash_pending"
  | "no_active_run"
  | "stop_already_pending"
  // #2274 — the caller pinned a target_run_id and the run that is
  // actually holding the slot is a different one (the confirm dialog was
  // open while the run ended and another started).
  | "run_changed"
  // PR6 (#1078) — ingest_sweep rows are READ-ONLY; trigger / cancel
  // surface these reasons to point the operator at the underlying
  // scheduled job.
  | "trigger_not_supported"
  | "cancel_not_supported"
  // PR1b-2 (#1064) — universal bootstrap-state gate. Emitted by the
  // jobs-process listener (NOT a synchronous API 409) when a manual
  // job request is rejected because bootstrap_state.status !=
  // 'complete' and no override flag was set. Surfaces to the operator
  // via the rejected pending_job_requests row's error_msg.
  | "bootstrap_not_complete"
  // #1139 — bootstrap "Re-run failed" (iterate) preconditions, raised as
  // synchronous 409s by app/api/processes.py::_apply_bootstrap_iterate_reset.
  // `bootstrap_not_resettable`: singleton status not in {partial_error,
  // cancelled}. `bootstrap_no_failed_stages`: latest run had no failed
  // stages to iterate (the common "Re-run failed on a clean bootstrap" case).
  | "bootstrap_not_resettable"
  | "bootstrap_no_failed_stages";

// ---------------------------------------------------------------------------
// Orchestrator DAG drill-in (#1078, umbrella #1064 — PR6)
// ---------------------------------------------------------------------------
//
// Mirrors app/api/processes.py::OrchestratorDagResponse. Only used on
// the /admin/processes/orchestrator_full_sync detail page; the fetch is
// gated on (process_id === "orchestrator_full_sync") AND (tab === "dag")
// so non-orchestrator detail pages never hit the endpoint.

export type OrchestratorSyncRunStatus =
  "running" | "complete" | "partial" | "failed" | "cancelled";

export type OrchestratorLayerStatus =
  | "pending"
  | "running"
  | "complete"
  | "failed"
  | "skipped"
  | "partial"
  | "cancelled";

export interface OrchestratorDagSyncRunResponse {
  sync_run_id: number;
  scope: string;
  scope_detail: string | null;
  trigger: string;
  started_at: string;
  finished_at: string | null;
  status: OrchestratorSyncRunStatus;
  layers_planned: number;
  layers_done: number;
  layers_failed: number;
  layers_skipped: number;
  error_category: string | null;
  cancel_requested_at: string | null;
}

export interface OrchestratorDagLayerResponse {
  name: string;
  display_name: string;
  tier: number | null;
  status: OrchestratorLayerStatus;
  started_at: string | null;
  finished_at: string | null;
  items_total: number | null;
  items_done: number | null;
  row_count: number | null;
  error_category: string | null;
  skip_reason: string | null;
  error_message: string | null;
}

export interface OrchestratorDagResponse {
  sync_run: OrchestratorDagSyncRunResponse | null;
  layers: OrchestratorDagLayerResponse[];
}

// ---------------------------------------------------------------------------
// Bootstrap timeline drill-in (#1080, umbrella #1064 — PR7)
// ---------------------------------------------------------------------------
//
// Mirrors app/api/processes.py::BootstrapTimelineResponse. Only used on
// the /admin/processes/bootstrap detail page; the fetch is gated on
// (process_id === "bootstrap") AND (tab === "timeline") so non-bootstrap
// detail pages never hit the endpoint.

export type BootstrapRunStatus =
  "running" | "complete" | "partial_error" | "cancelled";

export type BootstrapStageStatus =
  | "pending"
  | "running"
  | "success"
  | "error"
  | "skipped"
  | "blocked"
  // PR3c #1093: operator-cancelled mid-run. Distinct from ``error`` so
  // the Timeline can tone gray (operator-driven termination) instead
  // of red (genuine failure). Mirrors ``app/services/bootstrap_state.py``
  // sql/142 CHECK constraint extension.
  | "cancelled";

export interface BootstrapTimelineArchiveResponse {
  archive_name: string;
  rows_written: number;
  rows_skipped_by_reason: Record<string, number>;
  completed_at: string;
}

export interface BootstrapTimelineStageResponse {
  stage_key: string;
  display_name: string;
  stage_order: number;
  lane: string;
  job_name: string;
  status: BootstrapStageStatus;
  started_at: string | null;
  completed_at: string | null;
  last_error: string | null;
  rows_processed: number | null;
  processed_count: number;
  target_count: number | null;
  // #1409 P5 — live-timeline fields (server-computed). `last_progress_at`
  // is the per-stage heartbeat. `rate` is rows/sec, null when not
  // measurable (processed_count 0 / no window). `eta_seconds` is the
  // projected seconds-to-target, null when target unknown or already
  // met (no fake 100% / negative ETA). `heartbeat_age_seconds` is
  // now()−last_progress_at on the DB clock. `is_stale` is true only for
  // a running stage whose heartbeat exceeds the 1800s bootstrap
  // threshold — "slow but alive" vs "wedged".
  last_progress_at: string | null;
  rate: number | null;
  eta_seconds: number | null;
  heartbeat_age_seconds: number | null;
  is_stale: boolean;
  // #1273 PR2 — operator-readable cohort-definition fingerprint. Set
  // by `set_stage_target` at stage entry; null on legacy rows and on
  // stages that never instrument. Rendered as a `title=` tooltip on
  // the progress-bar wrapper.
  target_cohort_fingerprint: string | null;
  archives: BootstrapTimelineArchiveResponse[];
  // #1140 Task C — set when stage finished `success` but its
  // rows_processed fell short of a strict-gate capability floor it
  // provides. Frontend renders an amber chip + tooltip alongside the
  // success tick when present.
  warning: string | null;
}

export interface BootstrapTimelineRunResponse {
  run_id: number;
  status: BootstrapRunStatus;
  triggered_at: string;
  completed_at: string | null;
  cancel_requested_at: string | null;
  // #1140 Task C — derived: true iff any stage in the run carries a
  // non-null `warning`. Frontend renders an amber dot beside a
  // `complete` status when set; suppressed for `partial_error` runs
  // (the red signal is louder).
  has_warnings: boolean;
}

export interface BootstrapTimelineResponse {
  run: BootstrapTimelineRunResponse | null;
  stages: BootstrapTimelineStageResponse[];
}

// ---------------------------------------------------------------------------
// /strategies (app/api/strategies.py, #2447)
// ---------------------------------------------------------------------------

export type StrategyRegimeLabel =
  | "bull_quiet"
  | "bull_volatile"
  | "bear_quiet"
  | "bear_volatile"
  | "unclassified";

/** One arm's realised trades split by the regime that held when they fired (#2437).
 *
 * ⚠ Explains the arm; NOT independently promotable. Drawdown and every other
 * path statistic stay on the arm — filtering closed trades cannot reconstruct
 * overlapping marked paths.
 *
 * Two absences that must render differently:
 * - **A regime with no entry had no realised trade in this arm.** Every stored
 *   cohort carries `trade_count >= 1`, so a short list is a measurement, not a
 *   gap.
 * - **`profit_factor` is null exactly when `losing_trade_count === 0`** — no
 *   denominator. That is the strongest cohort there is; a blank cell says the
 *   opposite.
 */
export interface StrategyRegimeCohort {
  regime: StrategyRegimeLabel;
  trade_count: number;
  instrument_count: number;
  decision_date_count: number;
  losing_trade_count: number;
  expectancy_pct: string;
  expectancy_ci_low_pct: string | null;
  expectancy_ci_high_pct: string | null;
  profit_factor: string | null;
  worst_trade_pct: string;
  /** ⚠ Null as a GROUP with the two CI bounds — the writer refuses a partial
   *  bootstrap — so all three null means "not bootstrapped", not a lost figure. */
  effective_sample_size: string | null;
}

/** Why a card carries no split. Named rather than blank, because a silent
 *  absence and a measured zero look identical to a reader (#2823).
 *
 * - `no_in_sample_result` — no in-sample result under the current identity
 *   pins. The usual state for a version whose backtest has not been re-run;
 *   it does NOT mean the split was skipped.
 * - `no_split_stored` — the run happened and the split never reached storage.
 * - `invariant_violated` — the stored rows contradict the writer's contract.
 *   Describes US, not the evidence.
 */
export type StrategySplitUnavailableReason =
  | "no_in_sample_result"
  | "no_split_stored"
  | "invariant_violated";

/** One block of criterion 5's split.
 *
 * ⚠ `first_date` / `last_date` bound the **test** block, NOT a training
 * interval.
 *
 * ⚠ The four counts are ONE population re-classified by this fold. Summing any
 * of them across folds counts the same observations `fold_count` times, so a
 * column total is always wrong and must never be rendered.
 *
 * ⚠ There is no per-fold return, score or Sharpe, by design — the split is a
 * validity gate, not a training loop. Do not present these counts as
 * performance.
 *
 * Two legitimate zeroes: `test_count` can be 0 on a fold spanning a thin era,
 * and `embargo_bars` 0 means "nothing to measure on this fold's training side",
 * never that the embargo was skipped.
 */
export interface StrategyWalkForwardFold {
  fold_index: number;
  first_date: string;
  last_date: string;
  bar_count: number;
  /** MEASURED, on the PANEL-date axis — not instrument bars, not calendar days,
   *  and not a declared holding period. Varies per fold. */
  embargo_bars: number;
  test_count: number;
  train_count: number;
  /** Training observations whose LABEL WINDOW overlaps the test block. */
  purged_count: number;
  /** Training observations STARTING in the window immediately after the test
   *  block. A separate verdict from `purged_count`, never merged with it. */
  embargoed_count: number;
}

/** The strategy's stored split, or the named reason it has none (#2823).
 *
 * ⚠ The construction is **purged K-fold over contiguous blocks**, not an
 * anchored or rolling walk-forward — both sides of a test block carry training
 * data, which is what leaves room for the embargo at all. Label it accordingly.
 *
 * `folds` is non-empty exactly when `unavailable_reason` is null.
 */
export interface StrategyWalkForwardSplit {
  folds: StrategyWalkForwardFold[];
  /** The STORED construction id, never today's constant. */
  walk_forward_model_id: string | null;
  fold_count: number | null;
  /** Whose census the counts are. Geometry is arm-invariant; the census is not. */
  quarantine_arm: string | null;
  window_start: string | null;
  window_end: string | null;
  unavailable_reason: StrategySplitUnavailableReason | null;
}

export interface StrategyResultArm {
  result_version: string;
  purpose: "harness_validation" | "capital_candidate";
  ambiguity_arm: string;
  quarantine_arm: string;
  universe_basis: string;
  corpus_version: string;
  cost_model_id: string;
  sizing_rule: string;
  benchmark_rule: string;
  return_basis: string;
  ambiguity_rule_version: string;
  position_rule_set_version: string;
  outcome_rule_set_version: string;
  input_rule_set_version: string;
  evaluated_instrument_count: number;
  trade_count: number;
  losing_trade_count: number;
  open_trade_count: number;
  unpriced_trade_count: number;
  expectancy_per_trade_pct: string;
  expectancy_ci_low_pct: string | null;
  expectancy_ci_high_pct: string | null;
  total_return_pct: string;
  cagr_pct: string;
  sharpe: string;
  sortino: string | null;
  max_drawdown_pct: string;
  profit_factor: string | null;
  exposure_time_pct: string;
  turnover_annualised: string;
  return_vs_buy_and_hold_pct: string;
  deflated_sharpe: string | null;
  /** Which metric set produced this row (#2623 gap 1). `criterion7-v1` predates
   *  the holding-period measurement, so its null hold figures mean "not measured
   *  for this result version" — NOT zero and NOT a defect. Every stored row reads
   *  `criterion7-v1` today; the columns populate forward only, as backtests run. */
  metric_set_id: string;
  /** ⚠ Never render alone. Right-censored, and the bias direction is not
   *  determinable a priori, so `open_trade_count` AND `unpriced_trade_count`
   *  belong beside it — separate exclusions, neither implying the other. */
  median_hold_days: string | null;
  hold_days_p25: string | null;
  hold_days_p75: string | null;
  promotion_refusals: string[];
  /** Ordered bull→bear, quiet→volatile, `unclassified` last. Server-ordered;
   *  do not re-sort.
   *
   *  ⚠ EMPTY IS TWO STATEMENTS, separated on `trade_count`: empty with
   *  `trade_count === 0` means the arm realised no trade; empty with
   *  `trade_count > 0` means the row predates the cohort writer (#2726) and was
   *  never split — NOT "no trades in any regime". Backfilling would mean
   *  re-running the backtest and charging the trial register, so those rows stay
   *  empty permanently. */
  regime_cohorts: StrategyRegimeCohort[];
}

export interface StrategyEvidenceWindow {
  window_id: string;
  label: string;
  window_start: string;
  window_end: string;
  status: "missing" | "partial" | "complete";
  arms: StrategyResultArm[];
}

/** The scan belonging to the version this one replaced (#2624 scope 2). */
export interface StrategyScanRotation {
  previous_version: string;
  previous_frontier_date: string | null;
  previous_scanned_at: string | null;
}

/** A version this strategy used to run under, and why its numbers are absent.
 *
 * ⚠ Deliberately carries no result arms. Measured across every stored result
 * row: each version replaced before today differs from the current measurement
 * basis on at least `cost_model_id` and `return_basis`, and those pins ARE the
 * result identity — so showing an old expectancy beside a new one would be a
 * cross-basis splice. `promotion_refusals` is also computed from TODAY's gate
 * and was never stored, so it cannot be reconstructed for a historical row.
 * This names the refusal instead, per #2602 item 5's posture. */
export interface StrategyPriorVersion {
  strategy_version: string;
  result_count: number;
  last_scan_frontier_date: string | null;
  last_scan_at: string | null;
  comparable: boolean;
  incomparable_reasons: string[];
}

export interface StrategyOverview {
  strategy_id: string;
  strategy_version: string;
  purpose: "harness_validation" | "capital_candidate";
  title: string;
  description: string;
  exit_timing: string;
  runnable: boolean;
  forward_outcome_supported: boolean;
  exclusion_reason: string | null;
  scan: {
    frontier_date: string | null;
    updated_at: string | null;
    /** `rotated` (#2624): the CURRENT version has never scanned but a previous
     *  one did — the strategy HAS run and its track record started over. Used
     *  to be reported as `never_run`, which is the operator-facing lie. */
    status: "never_run" | "rotated" | "current" | "stale";
    /** Non-null iff `status === "rotated"`. */
    rotation: StrategyScanRotation | null;
    fired_entries: number;
    fired_exits: number;
    not_fired: number;
    not_evaluable: number;
    exclusions_by_reason: Record<string, number>;
  };
  evidence_windows: StrategyEvidenceWindow[];
  /** Criterion 5's split — per STRATEGY, not per window (#2823). */
  walk_forward_split: StrategyWalkForwardSplit;
  prior_versions: StrategyPriorVersion[];
  /** ⚠ NOT a prior-version summary despite the name — counts rows under the
   *  CURRENT version matching no declared window. Use `prior_versions`. */
  legacy_result_count: number;
  all_recent_evidence_complete: boolean;
  stage: string | null;
  attribution: StrategyAttribution;
  fire_rate: StrategyFireRate;
  pnl: StrategyPnl;
  allocation: StrategyAllocation;
  allocation_ready: boolean;
  allocation_refusals: string[];
  /** The one ordered promotion step available from this stage (#2770).
   *
   * ⚠ NAMED ALONGSIDE its refusals rather than nulled by them — an operator who
   * cannot act needs to know WHICH step is blocked. `null` means a terminal stage.
   * ⚠ Advisory: the transaction re-checks everything, so a stale page gets a 409. */
  next_operator_action: StrategyOperatorAction | null;
  next_operator_action_refusals: string[];
  /** Where this version is proven to work and when it abstains (#2508).
   *  ⚠ Research only: never an allocation control. */
  operating_domain: StrategyOperatingDomain;
}

/** Source: `app/services/strategy_operating_domain.py` via `GET /strategies/overview`.
 *
 * `proven_cohorts` lists only declared cohorts that stayed economically positive in
 * two walk-forward folds and a later untouched or prospective interval. No such
 * evidence is stored yet, so today every card is `not_proven` with
 * `no_stored_cohort_evidence`. Decision counts are point-in-time decision contexts
 * for the current scan version; `abstention_conditions` counts decisions refused
 * for each named missing input (one decision can carry several). */
export interface StrategyOperatingDomain {
  status: "proven" | "not_proven";
  not_proven_reason: "no_stored_cohort_evidence" | "no_cohort_stable" | null;
  /** `all` for the whole population, else `dimension=value|...`. */
  proven_cohorts: string[];
  failed_cohorts: { cohort: string; refusals: string[] }[];
  decisions_recorded: number;
  eligible_decisions: number;
  refused_decisions: number;
  abstention_conditions: { reason: string; decision_count: number }[];
  research_only: true;
}

export type StrategyOperatorAction =
  | "register_research_candidate"
  | "validate_historical"
  | "start_forward_observation"
  | "enable_paper";

export interface StrategyAdvanceResponse {
  strategy_id: string;
  strategy_version: string;
  from_stage: string | null;
  stage: string;
  promotion_id: number;
  evidence_ref: string | null;
  /** 24 for the two result-evidence stages; 0 for registration and paper enable. */
  pinned_result_count: number;
}

/** How often the entry rule fires, from the durable census (#2623 gap 2).
 *
 * ⚠ `fired_share_of_evaluable` is the COMPARABLE number — dimensionless, so a
 * growing universe does not move it. `entries_per_calendar_week` is throughput
 * and is universe-size-dependent by design, so it must not be the headline.
 *
 * ⚠ The two nulls are INDEPENDENT and carry their own reasons: a version scanned
 * across several days on which every bar was `not_evaluable` has a real 0.00/week
 * rate and no share at all. Render each reason; never collapse them to a blank. */
export interface StrategyFireRate {
  universe: string;
  scanned_days: number;
  /** ⚠ `scanned_days` is COVERAGE; this is OPPORTUNITY, and the four counts below are
   *  measured on it (#2811). `null` means no published decision calendar — a per-series
   *  strategy acts on every bar it is evaluable at — which is NOT `0`, meaning it has a
   *  calendar and the scan has reached none of it. */
  decision_days: number | null;
  fired_days: number;
  fired_entry_signals: number;
  evaluable_entry_decisions: number;
  not_evaluable_entry_decisions: number;
  fired_share_of_evaluable: string | null;
  entries_per_calendar_week: string | null;
  first_scanned_bar: string | null;
  last_scanned_bar: string | null;
  share_unavailable_reason:
    | "never_scanned"
    | "no_decision_date_scanned"
    | "no_evaluable_decisions"
    | "invariant_violated"
    | null;
  weekly_rate_unavailable_reason:
    | "never_scanned"
    | "single_scan_day"
    | "invariant_violated"
    | null;
}

export interface StrategyAttribution {
  fired_entries: number;
  funded_entries: number;
  rejected_entries: number;
  resolved_entries: number;
  winning_entries: number;
  win_rate: string | null;
  median_days_to_outcome: string | null;
  signals_last_30_days: number;
  shadow_average_return_pct: string | null;
  funded_shadow_average_return_pct: string | null;
  rejected_shadow_average_return_pct: string | null;
  opportunity_gap_pct: string | null;
  funded_capture_rate: string | null;
  filled_entries: number;
  broker_rejected_entries: number;
  fill_rate: string | null;
  broker_rejection_rate: string | null;
  average_slippage_pct: string | null;
  average_stressed_cost_usd: string | null;
  max_observed_pot_drawdown_pct: string | null;
}

export interface StrategyPnl {
  currency: "USD";
  strategy_trade_count: number;
  owned_position_count: number;
  active_position_count: number;
  close_event_count: number;
  invested_capital: string | null;
  realised_pnl: string | null;
  unrealised_pnl: string | null;
  total_pnl: string | null;
  observed_fees: string | null;
  complete: boolean;
  incomplete_reasons: string[];
}

export interface StrategyAllocation {
  deployment_id: number | null;
  capital_limit: string;
  currency: string;
  enabled: boolean;
  revision: number | null;
  reserved_capital: string;
  invested_capital: string | null;
  remaining_capital: string;
  policy_configured: boolean;
  max_drawdown_limit_pct: string | null;
  ticket_sizing_mode: "percent" | "fixed" | null;
  ticket_value: string | null;
  max_ticket_amount: string | null;
}

export interface StrategyEntryBlock {
  new_entries_blocked: boolean;
  global_kill_active: boolean;
  global_kill_reason: string | null;
  global_kill_activated_at: string | null;
  global_kill_activated_by: string | null;
  execution_block_reasons: string[];
}

export interface StrategyOverviewResponse {
  as_of: string;
  demo_connection: boolean;
  execution_enabled: boolean;
  live_execution_enabled: boolean;
  live_strategy_activation_available: false;
  live_strategy_activation_blocker: "live_strategy_broker_contract_not_validated";
  storage_policy: "fired_signals_and_material_mutations_only";
  entry_block: StrategyEntryBlock;
  paper_pool: StrategyPaperPool;
  automation_readiness: {
    ready: boolean;
    state:
      | "no_capital_candidates"
      | "historical_validation_incomplete"
      | "assessment_policy_missing"
      | "prospective_evidence_missing"
      | "prospective_evidence_failed"
      | "prospective_evidence_stale"
      | "candidate_evidence_incomplete"
      | "ready";
    capital_candidate_count: number;
    historically_ready_candidate_count: number;
    prospectively_ready_candidate_count: number;
    assessment_policy_id: string | null;
    assessed_scope_count: number;
    passed_scope_count: number;
    fresh_passed_scope_count: number;
    resolved_forecasts: number;
    target_first_count: number;
    stop_first_count: number;
    timeout_count: number;
    latest_checked_at: string | null;
    worst_normalized_brier_score: string | null;
    weakest_brier_skill_score: string | null;
    worst_classwise_calibration_error: string | null;
    blockers: string[];
  };
  account_equity_evidence: {
    status: "unavailable" | "collecting";
    // `difference` is measured against `official_comparand`, not `official_equity`:
    // eToro folds copy-trader mirrors and pending orders into the account totals and
    // the local book does not hold them. `residual_not_in_local_book` is what that
    // folding adds — a residual, never an attribution.
    reconciliation_state: "unavailable" | "refused" | "reconciled" | "diverged";
    reconciliation_rule_version: string;
    days_collected: number;
    snapshot_date: string | null;
    observed_at: string | null;
    account_currency_id: number | null;
    currency: string | null;
    official_equity: string | null;
    official_available_cash: string | null;
    official_total_invested: string | null;
    official_unrealised_pnl: string | null;
    official_direct_long_market_value: string | null;
    official_comparand: string | null;
    residual_not_in_local_book: string | null;
    local_eod_currency: string | null;
    local_eod_value: string | null;
    local_eod_value_in_account_currency: string | null;
    // The local book re-priced at the broker's own per-position marks — the left operand
    // of `difference` since `f0-reconcile-v2` (#3068). The field above stays the stored
    // end-of-day total merely converted, so both are needed for the subtraction to check.
    local_eod_value_at_official_marks: string | null;
    local_eod_positions_priced: number | null;
    local_eod_stale_mark_positions: number | null;
    difference: string | null;
    tolerance: string | null;
    comparable: boolean;
    incomplete_reasons: string[];
    // #2844 clause 3 — the consecutive-green countdown before live enablement.
    // These describe a DIFFERENT object from every field above: those are the latest
    // broker day recomputed live, this is frozen history over the countdown calendar.
    // They can legitimately disagree, because the latest day is usually the one the
    // 0-3 day local-snapshot lag has not decided yet.
    countdown_green_days: number;
    countdown_required_days: number;
    countdown_newest_counted_date: string | null;
    countdown_stop_reason: string | null;
    countdown_rule_version: string;
  };
  evidence_refresh: {
    frozen_through: string;
    completed_windows: number;
    partial_windows: number;
    total_windows: number;
    status: "idle" | "queued" | "running" | "failed" | "complete";
    request_id: number | null;
    requested_at: string | null;
    finished_at: string | null;
    last_error: string | null;
    progress: Record<string, unknown> | null;
  };
  benchmark_refusals: BenchmarkRefusal[];
  strategies: StrategyOverview[];
}

/**
 * #2602 item 5. Why a benchmark field carries no number.
 *
 * ⚠ `detail` is server-supplied and must be RENDERED, never re-authored here:
 * it carries a claim about a third party's licence terms, and a client-side
 * `code -> sentence` map is a second copy of that claim that nobody re-reads.
 */
export interface BenchmarkRefusalReason {
  code: "benchmark_source_unlicensed" | "benchmark_identity_unverified" | "benchmark_series_not_ingested";
  detail: string;
}

export interface BenchmarkRefusal {
  benchmark: string;
  label: string;
  reasons: BenchmarkRefusalReason[];
}

export interface StrategyEvidenceRefreshResponse {
  request_id: number;
  status: "queued" | "running";
  already_active: boolean;
}

export interface StrategyPaperPool {
  configured: boolean;
  enabled: boolean;
  capital_limit: string;
  capital_mode: "fixed" | "compound";
  /** #2843. Who may approve a stage promotion under this authority. */
  approval_mode: "manual" | "autonomous";
  /** #3471 §8. Demo-only pool override; null = the mandate's own cap. */
  max_concurrent_positions_override: number | null;
  /** What the executor enforces: the override when set, else the mandate's cap. */
  effective_max_concurrent_positions: number | null;
  effective_capital: string | null;
  currency: "USD";
  reserved_capital: string;
  invested_capital: string | null;
  remaining_capital: string | null;
  capital_observation_complete: boolean;
  mandate: StrategyPortfolioMandate;
  available_mandates: StrategyPortfolioMandate[];
}

export interface CoreMandate {
  configured: boolean;
  event_id: number | null;
  revision: number | null;
  enabled: boolean | null;
  base_currency: string | null;
  core_instrument_id: number | null;
  core_target_pct: string | null;
  cash_target_pct: string | null;
  liquidity_reserve_pct: string | null;
  rebalance_band_pct: string | null;
  min_rebalance_amount: string | null;
  policy_version: string | null;
}

export interface CoreSleeveResponse {
  state: "evidence_collecting" | "awaiting_verdict" | "ready" | "cash" | "unavailable";
  declared_outcome: "pass" | "cash" | null;
  selected_instrument_id: number | null;
  selected_symbol: string | null;
  evidence_ref: string | null;
  required_trading_days: number;
  observed_trading_days: number;
  earliest_possible_verdict_at: string;
  max_cost_bps: number;
  candidates: Array<{
    instrument_id: number;
    symbol: string;
    observed_trading_days: number;
    first_observed_date: string | null;
    last_observed_date: string | null;
  }>;
  mandate: CoreMandate;
  can_configure: boolean;
  can_enable_pool: boolean;
  can_rebalance: boolean;
  can_resume: boolean;
  pending_order_id: number | null;
  execution_action: "blocked" | "rebalance" | "resume";
  blockers: Array<{
    code: "core_evidence_collecting" | "core_verdict_untranscribed" | "core_verdict_cash" | "core_candidates_missing" | "core_selection_invalid" | "core_mandate_unconfigured" | "core_mandate_disabled" | "core_mandate_policy_unsupported" | "core_mandate_selection_mismatch" | "core_demo_required" | "core_order_unresolved" | "core_order_unresolved_lookup_missed" | "core_capital_authority_incomplete" | "core_live_snapshot_required" | "core_paper_pool_unconfigured" | "core_paper_pool_disabled" | "core_sandbox_exceeded";
    detail: string;
  }>;
  environment: "demo" | "real";
  buy_only: boolean;
  alpha_input_used: boolean;
  household_tax_caveat: string;
  household_currency_caveat: string;
}

export interface CoreMandateUpdate {
  enabled: boolean;
  core_instrument_id: number | null;
  core_target_pct: string;
  liquidity_reserve_pct: string;
  rebalance_band_pct: string;
  min_rebalance_amount: string;
  reason: string;
  provider: "etoro";
  environment: "demo";
}

export interface CoreRebalanceResponse {
  state:
    | "held"
    | "refused"
    | "submitted"
    | "submission_uncertain"
    | "closed"
    | "reconcile_required";
  reason_code: string;
  intent_id: number | null;
  trade_id: number | null;
  order_id: number | null;
  amount: string;
  submission_policy_version: string;
  preflight_policy_version: string;
  broker_preflight_policy_version: string;
}

export interface StrategyPortfolioMandate {
  configured: boolean;
  policy_version: string;
  risk_profile: "unconfigured" | "cautious" | "balanced" | "growth";
  target_volatility_pct: string | null;
  max_portfolio_drawdown_pct: string | null;
  max_loss_per_position_pct: string | null;
  max_daily_loss_pct: string | null;
  active_risk_budget_pct: string | null;
  cash_reserve_pct: string | null;
  max_concurrent_positions: number | null;
  shorts_allowed: boolean;
  leverage_allowed: boolean;
}

export interface StrategySizingUpdateResponse {
  strategy_id: string;
  strategy_version: string;
  deployment_id: number;
  revision: number;
  ticket_sizing_mode: "percent" | "fixed";
  ticket_value: string;
  max_ticket_amount: string;
}

export interface StrategyPnlHistoryPoint {
  date: string;
  principal: string;
  external_flow: string;
  realised_pnl: string | null;
  unrealised_pnl: string | null;
  total_pnl: string | null;
  pot_value: string | null;
  complete: boolean;
  incomplete_reasons: string[];
  /**
   * #3334 item 3 — time-weighted returns as FRACTIONS. `period_return` runs
   * from the `period_start` close to this close (more than one session when an
   * incomplete point was bridged). Null where no honest return exists.
   */
  period_return: string | null;
  period_start: string | null;
  cumulative_return: string | null;
}

/**
 * ⚠ Named "Pnl" but mirrors the `/strategies/wealth-history` payload, which is
 * what `fetchStrategyPnlHistory` actually calls. The SHAPE is right (basis,
 * principal, pot_value); only the name is stale. Do not "fix" it by editing the
 * fields to match `/pnl-history` — that endpoint returns a different point type.
 */
export interface StrategyPnlHistoryResponse {
  basis: "exact_owned_mark_to_market_nav";
  /** Describes the LAST COMPLETE point; the return runs from `return_since`. */
  total_return_available: boolean;
  return_basis: "time_weighted_start_of_period_flows";
  return_since: string | null;
  return_unavailable_reason: "no_complete_point" | "unfunded" | "insufficient_history" | "chain_broken" | null;
  benchmark_comparison_available: false;
  /** #2602 item 5 — the flag above says there is no benchmark; this says why. */
  benchmark_refusals: BenchmarkRefusal[];
  /** #3616 slice 1 — always present; NOT the refused S&P 500 TR index. */
  comparator: StrategyUcitsComparator;
  points: StrategyPnlHistoryPoint[];
}

/**
 * #3616 slice 1 — the pot against an investable UCITS S&P 500 fund (CSPX.L)
 * and the active hurdle under today's mandate. Returns are unrounded
 * cumulative FRACTIONS. Spec: docs/specs/metrics/2026-10-12-3616-investable-comparator.md
 */
export interface StrategyUcitsComparator {
  symbol: string;
  instrument_id: number | null;
  label: string;
  basis: "accumulating_ucits_market_price_return_usd";
  window_start: string | null;
  window_end: string | null;
  start_close_date: string | null;
  end_close_date: string | null;
  return: string | null;
  unavailable_reason:
    | "comparator_instrument_missing"
    | "comparator_instrument_mismatch"
    | "pot_return_unavailable"
    | "comparator_close_missing"
    | "comparator_stale"
    | null;
  engine_excess: string | null;
  hurdle: {
    /** `core_target_pct` / 100: a share of the core allocator's sleeve, not of the pot. */
    core_target_weight: string | null;
    /** The core's share of the pot: target × (1 − active_weight). */
    core_weight: string | null;
    active_weight: string | null;
    core_mandate_event_id: number | null;
    pool_event_id: number | null;
    multiplier: string | null;
    hurdle_return: string | null;
    required_active_excess: string | null;
    unavailable_reason:
      | "mandate_unconfigured"
      | "mandate_weights_invalid"
      | "no_active_budget"
      | "comparator_return_unavailable"
      | "hurdle_infeasible"
      | null;
  };
  /**
   * #3616 slice 2 — the returns above restated in GBP at ECB rates; NOT after tax.
   * Spec: docs/specs/metrics/2026-10-12-3616-gbp-isa-comparator.md
   */
  gbp: {
    fx_source: "ecb_reference_fx_rates_daily";
    fx_start_date: string | null;
    fx_end_date: string | null;
    /** `φ_E / φ_S`, dimensionless. */
    fx_multiplier: string | null;
    comparator_return: string | null;
    engine_return: string | null;
    engine_excess: string | null;
    unavailable_reason: "comparator_unavailable" | "fx_rate_missing" | "fx_rate_stale" | null;
  };
}

export interface StrategyOwnedPosition {
  strategy_trade_id: number;
  broker_position_id: number;
  /**
   * Null on the core/cash arm (#2603): a mandate holding is authorised by a
   * rebalance intent, not a signal, so it has no strategy identity. Use
   * `strategy_title`, which is never null and carries the mandate label.
   */
  strategy_id: string | null;
  strategy_version: string | null;
  strategy_title: string;
  instrument_id: number;
  symbol: string;
  company_name: string | null;
  direction: "long" | "short" | null;
  units: string | null;
  assigned_value: string | null;
  current_value: string | null;
  unrealised_pnl: string | null;
  unrealised_return_pct: string | null;
  open_rate: string | null;
  current_price: string | null;
  stop_loss_rate: string | null;
  take_profit_rate: string | null;
  opened_at: string | null;
  currency: string;
  trade_status: "open" | "closing" | "reconcile_required";
  valuation_available: boolean;
}

export interface StrategyOwnedPositionsResponse {
  positions: StrategyOwnedPosition[];
  live_quote_instrument_ids: number[];
}

/** One broker-observed open/close of an engine-owned position (#3334). */
export interface StrategyFill {
  event_id: number;
  broker_position_id: number;
  strategy_trade_id: number;
  /** Null on the core/cash arm; `strategy_title` carries the mandate label. */
  strategy_id: string | null;
  strategy_title: string;
  instrument_id: number;
  symbol: string;
  event_kind: "open" | "close";
  side: "buy" | "sell";
  units: string;
  /** Instrument-native; `price_currency` is the instrument's, not the pot's. */
  price: string | null;
  price_currency: string | null;
  executed_at: string;
  /** In `StrategyOrderActivityResponse.money_currency`. */
  realised_pnl: string | null;
  fees: string | null;
}

/** An alpha entry the engine planned or submitted that has not filled yet. */
export interface StrategyPendingEntry {
  strategy_trade_id: number;
  strategy_id: string;
  strategy_title: string;
  instrument_id: number;
  symbol: string;
  trade_status: "planned" | "submitted" | "reconcile_required";
  /** Null only before an order row exists. A `planned` trade with an order id
   *  may already be at the broker — never read it as "not sent". */
  order_id: number | null;
  order_status: string | null;
  funded_amount: string | null;
  created_at: string;
}

export interface StrategyOrderActivityResponse {
  money_currency: "USD";
  fills: StrategyFill[];
  pending_entries: StrategyPendingEntry[];
  /** More working entries exist than were returned — the list is NOT complete. */
  pending_entries_truncated: boolean;
}

export interface StrategyPositionCloseResponse {
  strategy_trade_id: number;
  broker_position_id: number;
  state: "submitted" | "pending" | "applied";
  reason_code: string;
  operation_id: number | null;
}

export interface StrategyTradeLifecycle {
  trade_status: "planned" | "submitted" | "open" | "closing" | "closed" | "failed" | "reconcile_required" | null;
  ownership_count: number;
  broker_position_id: number | null;
  ownership_status: "active" | "released" | null;
  position_claimed_at: string | null;
  position_released_at: string | null;
  position_release_reason: string | null;
  latest_operation_type: "fixed_exit_repair" | "stop_ratchet" | "close" | null;
  latest_operation_id: number | null;
  latest_operation_order_id: number | null;
  latest_operation_trigger: string | null;
  // "submitting" (#2979) means the broker verb was entered and its outcome is not
  // yet known — distinct from "intent_persisted", which proves it never was.
  latest_operation_status:
    | "intent_persisted"
    | "submitting"
    | "submitted"
    | "applied"
    | "rejected"
    | "reconcile_required"
    | null;
  latest_operation_created_at: string | null;
  latest_operation_submitted_at: string | null;
  latest_operation_resolved_at: string | null;
  latest_operation_error: string | null;
  latest_reconciliation_state: "unresolved" | "pending" | "resolved" | "rejected" | "not_found" | "ambiguous" | "error" | null;
  latest_reconciliation_broker_status: string | null;
  latest_reconciliation_attempt_count: number | null;
  latest_reconciliation_updated_at: string | null;
  latest_reconciliation_error: string | null;
  close_event_count: number | null;
  realised_pnl_usd: string | null;
  observed_fees_usd: string | null;
  close_history_status: "not_applicable" | "not_closed" | "complete" | "incomplete" | "unavailable";
  incomplete_reasons: string[];
}

export interface FiredSignal {
  signal_id: number;
  strategy_id: string;
  strategy_version: string;
  instrument_id: number;
  symbol: string;
  company_name: string | null;
  signal_bar_date: string;
  signal_kind: string;
  fill_bar_date: string;
  fill_price: string;
  universe: string;
  outcome: string | null;
  exit_bar_date: string | null;
  exit_price: string | null;
  gross_return_pct: string | null;
  outcome_reason: string | null;
  funding_status: "funded" | "rejected" | "not_applicable";
  funding_reason: string;
  funded_amount: string | null;
  strategy_trade_id: number | null;
  execution_status: string | null;
  actual_fill_price: string | null;
  slippage_pct: string | null;
  trade_lifecycle: StrategyTradeLifecycle | null;
}

export interface FiredSignalsResponse {
  items: FiredSignal[];
  next_cursor: number | null;
}

export interface AllocationUpdateRequest {
  strategy_version: string;
  capital_limit: string;
  enabled: boolean;
  reason: string;
}

export interface AllocationUpdateResponse {
  strategy_id: string;
  strategy_version: string;
  deployment_id: number;
  capital_limit: string;
  currency: string;
  enabled: boolean;
  revision: number;
}

// ---------------------------------------------------------------------------
// /ai-trial/status (app/api/ai_trial.py, #3514). Decimals → string | null.
// ---------------------------------------------------------------------------

export type AiTrialState =
  | "not_declared"
  | "not_started"
  | "active"
  | "halted_harm"
  | "halted_loss"
  | "halted_mandate"
  | "halted_operator"
  | "completed";
export type AiTrialDecisionState =
  | "not_run"
  | "no_run_recorded"
  | "deciding"
  | "refused"
  | "abstained"
  | "no_valid_plan"
  | "legs_published";
export type AiTrialExecutionState = "submitted" | "refused" | "awaiting_execution" | "not_run";

export interface AiTrialJobFire {
  job_name: string;
  next_fire_at: string;
  last_started_at: string | null;
  last_finished_at: string | null;
  last_status: string | null;
  last_note: string | null;
}

export interface AiTrialDecision {
  state: AiTrialDecisionState;
  label: string;
  legs: number;
  refusal_reason: string | null;
  decision_refusals: Record<string, number>;
  /** `no_run_recorded` only: the latest decision-job fire that targeted the session (#3515). */
  job_status: string | null;
  job_note: string | null;
}

export interface AiTrialExecution {
  state: AiTrialExecutionState;
  label: string;
  count: number;
  reason: string | null;
}

export interface AiTrialSession {
  session_date: string;
  decision: AiTrialDecision;
  execution: AiTrialExecution[];
}

export interface AiTrialOpenLeg {
  leg: string;
  pair_seq: number;
  strategy_trade_id: number;
  symbol: string;
  trade_status: string;
  entry_price: string | null;
  requested_stop: string | null;
  requested_target: string | null;
  broker_observed: boolean;
  broker_stop: string | null;
  broker_target: string | null;
  pnl_usd: string | null;
  exit_deadline_session: string | null;
}

export interface AiTrialLegLoss {
  leg: string;
  pnl_usd: string;
  unmeasured: number;
  limit_usd: string;
  headroom_usd: string;
}

export interface AiTrialStatusResponse {
  arm_strategy_id: string;
  strategy_version: string;
  state: AiTrialState;
  declaration_id: number | null;
  state_reason: string | null;
  state_at: string | null;
  decision_job: AiTrialJobFire;
  execute_job: AiTrialJobFire;
  sessions: AiTrialSession[];
  open_legs: AiTrialOpenLeg[];
  loss: AiTrialLegLoss[];
}

// #2842 slice 7 — `GET /ranking-pot/status` and `/ranking-pot/readout`
// (`app/api/ranking_pot.py`). Decimals arrive as strings.
export interface RankingPotDeclaration {
  declaration_id: number;
  frozen_at: string;
  /** Latest state event (`shadow_only`, `executing`, `halted_*`, `winding_down`, …); null = no event. */
  state: string | null;
  state_reason: string | null;
  state_at: string | null;
  pot_capital: string | null;
}

export interface RankingPotRebalance {
  month: string;
  target_session: string;
  outcome: string;
  refusal: string | null;
  fired_at: string;
  executed_state: string | null;
  entries_allowed: boolean | null;
  v1_active: boolean | null;
}

export interface RankingPotStep {
  latest_session: string | null;
  refusal_session: string | null;
  refusal_reason: string | null;
  refusal_at: string | null;
}

export interface RankingPotLook {
  look_months: number;
  endpoint_session: string;
  kind: string;
  verdict: string;
  harm: boolean;
  reasons: string[];
  computed_at: string;
}

/** The §6 trade ticket as written before any order (`ranking_pot.entry_ticket`). */
export interface RankingPotTicket {
  rule_id: string;
  r_rank: number | null;
  f_rank: number | null;
  score: {
    model_version: string;
    total_score: string | number | null;
    raw_total: string | number | null;
    families: Record<string, string | number | null>;
    penalties: unknown[];
    rewards: unknown[];
    reconciles: boolean;
  };
  thesis: { thesis_id: number; age_days: number; model: string; prompt_version: string } | null;
  exit_rule: unknown;
  planned_levels: { stop_loss?: string; take_profit?: string; refused?: string; atr14: string };
  [key: string]: unknown;
}

export type RankingPotPositionStatus = "entry_pending" | "expired" | "refused" | "open" | "failed" | "closed";

export interface RankingPotPosition {
  lifecycle_id: number;
  slot: number;
  instrument_id: number;
  symbol: string | null;
  status: RankingPotPositionStatus;
  trade_status: string | null;
  target_session: string;
  funding_reason: string | null;
  exit_session: string | null;
  exit_reason: string | null;
  amount: string | null;
  ask: string | null;
  quote_at: string | null;
  sent_stop_loss: string | null;
  sent_take_profit: string | null;
  held_observed_at: string | null;
  held_stop_loss: string | null;
  held_take_profit: string | null;
  held_no_stop_loss: boolean | null;
  held_no_take_profit: boolean | null;
  realized_pnl_usd: string | null;
  unrealized_pnl_usd: string | null;
  marked_on: string | null;
  ticket: RankingPotTicket;
  ticket_verified: boolean;
}

export interface RankingPotStatusResponse {
  strategy_id: string;
  strategy_version: string;
  build_complete: boolean;
  declaration: RankingPotDeclaration | null;
  jobs: AiTrialJobFire[];
  rebalances: RankingPotRebalance[];
  step: RankingPotStep | null;
  looks: RankingPotLook[];
  held: RankingPotPosition[];
  recent: RankingPotPosition[];
}

/** The fields the panel headlines; the full document is shown raw beneath them. */
export interface RankingPotReadoutDoc {
  endpoint: string;
  sessions: number;
  policy_drift: boolean;
  lifecycles: {
    count: number;
    mean: string | null;
    median: string | null;
    profit_factor: { value: string | null; wins: number; losses: number; flat: number };
  };
  turnover_occupancy: {
    window: {
      shadow_turnover_mean: string | null;
      controls_median_turnover_mean: string | null;
      shadow_occupancy: string | null;
      controls_median_occupancy: string | null;
    };
  };
  variant: { nav_return: { shadow: string | null; variant: string | null } };
  deflated_sharpe: { dsr: string | null; reason: string | null };
  executed:
    | { activated: false }
    | {
        activated: true;
        nav_vs_spy: {
          last: { snapshot_date: string; nav: string | null; spy: string | null; difference: string | null } | null;
        };
      };
  [key: string]: unknown;
}

export interface RankingPotReadoutResponse {
  declaration_id: number | null;
  endpoint: string | null;
  readout: RankingPotReadoutDoc | null;
  /** `not_declared` · `not_stepped` · `invariant_violation` (figures withheld, see the server log). */
  reason: string | null;
}

// #3592 slice 4c — `GET /ranking-pot/v2/status` and `/ranking-pot/v2/readout`
// (`app/services/ranking_pot_status_v2.py`). Shadow-only: no positions, tickets or P&L.
export interface RankingPotV2Look {
  look_id: number;
  look_months: number;
  endpoint: string;
  /** `research_pass` · `not_passed` · `unevaluable` (v1's verdict is never headlined for v2). */
  v2_verdict: string;
  harm: boolean;
  reasons: string[];
  /** Condition 6 (beats the v1-reference book) and 7 (turnover bar); null = unevaluable. */
  reference_condition: boolean | null;
  turnover_condition: boolean | null;
  invalidated_by: number | null;
  invalidated_note: string | null;
}

/** §5's per-entry reasons as stored by the step (`Rebalance.explain`); percentiles are exact `p/q` strings. */
export interface RankingPotV2EntryReasons {
  instrument_id: number;
  u_score: string;
  u_dtc: string;
  u_ins: string;
  composite: string;
  dtc: string | null;
  dtc_missing: string | null;
  dtc_settlement_date: string | null;
  dtc_source_document_id: number | null;
  accessions: string[];
  /** [filer CIK, issuer CIK, purchase year, class, the (year, month) cells it was classed from]. */
  pairs: [string, string, number, string, [number, number][]][];
}

export interface RankingPotV2Holding {
  instrument_id: number;
  symbol: string | null;
  state: "held" | "pending";
  slot: number | null;
  entry_session: string;
  entry_fill: string | null;
  invested: string | null;
  value: string | null;
  last_close: string | null;
  last_close_session: string | null;
  stop_loss: string | null;
  take_profit: string | null;
  reasons: RankingPotV2EntryReasons | null;
}

export interface RankingPotV2StatusResponse {
  strategy_id: string;
  strategy_version: string;
  build_complete: boolean;
  declaration: RankingPotDeclaration | null;
  jobs: AiTrialJobFire[];
  rebalances: RankingPotRebalance[];
  step: RankingPotStep | null;
  /** The shadow book's NAV (starts at 1) at `step.latest_session`. */
  shadow_nav: string | null;
  looks: RankingPotV2Look[];
  /** A stored look failed to decode: the looks are withheld (server log). */
  looks_withheld: boolean;
  holdings: RankingPotV2Holding[];
  /** The shadow's checkpoint or its stored reasons did not decode: the holdings are withheld (server log). */
  holdings_withheld: boolean;
}

/** The fields the v2 panel headlines; the full document is shown raw beneath them. */
export interface RankingPotV2ReadoutDoc {
  endpoint: string;
  sessions: number;
  policy_drift: boolean;
  lifecycles: {
    count: number;
    mean: string | null;
    median: string | null;
    profit_factor: { value: string | null; wins: number; losses: number; flat: number };
  };
  reference: {
    nav_return: { shadow: string | null; reference: string | null; shadow_minus_reference: string | null };
    t: { shadow: string | null; reference: string | null };
  };
  deflated_sharpe: { dsr: string | null; reason: string | null };
  [key: string]: unknown;
}

export interface RankingPotV2ReadoutResponse {
  declaration_id: number | null;
  endpoint: string | null;
  readout: RankingPotV2ReadoutDoc | null;
  reason: string | null;
}

// #3543 slice 2 — `GET /strategies/engine-book-risk` (`app/api/strategies.py`).
// Measurement only. Decimals arrive as strings; every `*_pct` is in percent POINTS.
export interface EngineBookRiskCheck {
  /** `evaluated` | `unknown` (no measure) | `no_limit` (mandate unconfigured or limit NULL). */
  status: string;
  value: string | null;
  limit: string | null;
  flagged: boolean;
}

export interface EngineBookRiskPosition {
  trade_id: number;
  position_id: number;
  instrument_id: number;
  symbol: string | null;
  /** `broker_positions.is_buy`; a short is an x1 CFD (engine-book-risk-v3). */
  side: "long" | "short";
  units: string;
  mark: string | null;
  /** ISO date of the close used, or `"cost"` when no close exists. */
  mark_date: string;
  /** Signed: negative for a short. */
  market_value_usd: string;
  /** Signed: negative for a short. */
  weight_of_capital_pct: string;
  /** Instrument beta to SPY, or `"defaulted"` (stress uses `beta_assumed`). */
  beta: string;
  /** β used for stress when `beta` is `"defaulted"`: "1" for a net-long instrument, "0" for net-short; else null. */
  beta_assumed: string | null;
  beta_n_obs: number;
}

export interface EngineBookRiskLatest {
  session_date: string;
  measured_at: string;
  pool_event_id: number;
  capital_usd: string;
  /** Sum of every position's |market value|. */
  gross_usd: string;
  /** Signed sum of position market values; below gross when the book holds shorts. */
  net_usd: string;
  position_count: number;
  instrument_count: number;
  open_trade_count: number;
  cost_marked_count: number;
  stale_count: number;
  largest_share_pct: string | null;
  top5_share_pct: string | null;
  hhi: string | null;
  hist_vol_pct: string | null;
  ewma_vol_pct: string | null;
  beta: string | null;
  vol_n_obs: number;
  beta_n_obs: number;
  sample_first: string | null;
  sample_last: string | null;
  history_status: "ok" | "insufficient_history" | "degenerate" | "empty_book";
  beta_defaulted_count: number;
  beta_defaulted_weight_pct: string;
  stress_2008_pct: string;
  stress_2020_pct: string;
  stress_2022_pct: string;
  checks: Record<string, EngineBookRiskCheck>;
  positions: EngineBookRiskPosition[];
}

export interface EngineBookRiskRecent {
  session_date: string;
  measured_at: string;
  capital_usd: string;
  gross_usd: string;
  hist_vol_pct: string | null;
  ewma_vol_pct: string | null;
  beta: string | null;
  stress_2008_pct: string;
  stress_2020_pct: string;
  stress_2022_pct: string;
  stale_count: number;
  history_status: string;
  flagged: string[];
}

export interface EngineBookRiskResponse {
  policy_version: string;
  job: AiTrialJobFire;
  latest: EngineBookRiskLatest | null;
  recent: EngineBookRiskRecent[];
}

/** One formation of the momentum book, scored (`app/services/momentum_book_scorecard.py::PeriodScore`).
 *  Returns are FRACTIONS (0.1 = 10%), gross price returns on every side. */
export interface MomentumPeriodScore {
  formation_month: string;
  start: string;
  end: string;
  /** "formation", "reconstructed" (rebuilt after the fact), or null when not recorded yet. */
  universe_source: string | null;
  names_priced: number;
  names_stale: number;
  book_return: number | null;
  spy_return: number | null;
  control_median: number | null;
  control_p05: number | null;
  control_p95: number | null;
  /** Share of random baskets that returned less than the book. */
  book_percentile: number | null;
  /** Price return plus dividends net of 15% withholding (#3844); null when any dividend is unknown. */
  book_total_return: number | null;
  /** Null when an SPY ex-date falls inside the period (no amount source yet). */
  spy_total_return: number | null;
  control_total_median: number | null;
  /** Days in the period with no dividend-calendar capture. */
  dividend_days_uncaptured: number | null;
}

/** `GET /strategies/momentum-book/scorecard` (#3822). */
export interface MomentumScorecardResponse {
  periods: MomentumPeriodScore[];
  book_cumulative: number | null;
  spy_cumulative: number | null;
  control_cumulative_median: number | null;
  book_cumulative_percentile: number | null;
  control_draws: number;
  pending: string[];
  book_total_cumulative: number | null;
  spy_total_cumulative: number | null;
}
