"""Job runtime: APScheduler + manual trigger glue.

Owns one ``BackgroundScheduler`` for the lifetime of the FastAPI app.
The scheduler runs job functions on its own thread pool; the manual
trigger endpoint also routes through the same wrapper so a manual run
and a scheduled fire are indistinguishable from a tracking standpoint.

Features:

* All ``SCHEDULED_JOBS`` are registered with APScheduler cron triggers.
* Catch-up-on-boot fires overdue jobs (based on ``job_runs`` history).
* Prerequisite checks gate scheduled fires and catch-up.
* Manual triggers run on a dedicated ``ThreadPoolExecutor``.
* ``get_next_run_times()`` exposes live APScheduler fire times for the
  ``/system/jobs`` endpoint.

Why ``BackgroundScheduler`` and not ``AsyncIOScheduler``:

The job functions in ``app/workers/scheduler.py`` are synchronous
psycopg3 code that opens its own connections. ``AsyncIOScheduler``
would force every job to be wrapped in an executor anyway, and would
entangle the scheduler with the FastAPI event loop. A
``BackgroundScheduler`` runs jobs on its own thread pool, leaves the
event loop alone, and matches the synchronous shape of the jobs.

Why a separate ``ThreadPoolExecutor`` for manual triggers:

A manual trigger should return immediately (202 Accepted) and run the
job in the background. Routing manual runs through ``add_job(...,
trigger='date', run_date=now())`` would also work, but mixes the
"recurring schedule" namespace with one-shot manual runs and makes
the scheduled-jobs view harder to reason about. A small dedicated
``ThreadPoolExecutor`` (max_workers=1) is the simpler and more
honest tool: at most one manual run is in flight at a time, the
scheduler's recurring jobs run on their own pool, and the per-job
``JobLock`` still serialises both code paths against each other.
"""

from __future__ import annotations

import contextvars
import logging
import os
import threading
import time
from collections.abc import Callable, Iterator, Mapping
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Final, TypedDict, get_args

import psycopg
import psycopg.sql
from apscheduler.events import (
    EVENT_JOB_MAX_INSTANCES,
    EVENT_JOB_MISSED,
    JobExecutionEvent,
    JobSubmissionEvent,
)

# ⚠ NOT ``concurrent.futures.ThreadPoolExecutor`` — that name is already imported
# above for ``_manual_executor``.  APScheduler needs its own wrapper class, and
# handing it the stdlib one raises at scheduler construction.
from apscheduler.executors.pool import ThreadPoolExecutor as APSchedulerThreadPoolExecutor
from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.util import undefined
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

from app.config import settings
from app.db.background_write import background_write_connection
from app.db.pg_settings import (
    JOBS_GENERAL_NON_SEC_MAX_CONCURRENCY,
    JOBS_PAPER_LIFECYCLE_MAX_CONCURRENCY,
    JOBS_QUOTE_OBSERVATION_MAX_CONCURRENCY,
)
from app.jobs.background_pool import BackgroundConnectionPool
from app.jobs.locks import JobAlreadyRunning, JobLock
from app.jobs.sec_lane_gate import SEC_LANE_MAX_CONCURRENCY
from app.jobs.sources import JobInvoker, source_for
from app.services.ops_monitor import (
    LANE_BUSY_SKIP_PREFIX,
    MISFIRE_SKIP_PREFIX,
    RETRY_BASE_SECONDS,
    fetch_latest_successful_runs,
    record_job_skip,
)
from app.services.process_stop import acquire_prelude_lock
from app.services.processes.bootstrap_gate import check_bootstrap_state_gate
from app.services.processes.param_metadata import (
    ParamValidationError,
    materialise_scheduled_params,
    validate_job_params,
)
from app.services.sync_orchestrator.types import OrchestratorFenceHeld
from app.workers.scheduler import (
    JOB_ACCOUNT_RECONCILIATION_CHECK,
    JOB_AI_TRIAL_DECISION_RUN,
    JOB_AI_TRIAL_EXECUTE,
    JOB_AI_TRIAL_FUND_DECISION_RUN,
    JOB_AQR_REFERENCE_REFRESH,
    JOB_ATTRIBUTION_SUMMARY,
    JOB_BLOCKHOLDER_LINK_SWEEP,
    JOB_CBOE_VIX_REFRESH,
    JOB_COPY_TRADER_DISCOVERY,
    JOB_CORE_CANDIDATE_QUOTE_REFRESH,
    JOB_CORE_ELIGIBILITY_REFRESH,
    JOB_CORE_REBALANCE_EXECUTION,
    JOB_CORE_REBALANCE_OBSERVATION,
    JOB_CUSIP_EXTID_SWEEP,
    JOB_CUSIP_UNIVERSE_BACKFILL,
    JOB_DAILY_CANDLE_REFRESH,
    JOB_DAILY_CIK_REFRESH,
    JOB_DAILY_DELISTINGS_SYNC,
    JOB_DAILY_FINANCIAL_FACTS,
    JOB_DAILY_NEWS_REFRESH,
    JOB_DAILY_PORTFOLIO_SYNC,
    JOB_DAILY_RESEARCH_REFRESH,
    JOB_DAILY_SOCIAL_SENTIMENT_REFRESH,
    JOB_DAILY_TAX_RECONCILIATION,
    JOB_DRS_DISCLOSURE_REFRESH,
    JOB_ETORO_CLOSING_PRICE_CAPTURE,
    JOB_ETORO_CROWD_SNAPSHOT,
    JOB_ETORO_DIVIDEND_CALENDAR_CAPTURE,
    JOB_ETORO_INVESTOR_SNAPSHOT,
    JOB_ETORO_LOOKUPS_REFRESH,
    JOB_ETORO_PERISHABLES_SNAPSHOT,
    JOB_ETORO_SESSION_RATES_CAPTURE,
    JOB_EXCHANGES_METADATA_REFRESH,
    JOB_EXECUTE_APPROVED_ORDERS,
    JOB_FACTOR_LIBRARY_REFERENCE_REFRESH,
    JOB_FAIR_VALUE_BAND_REFRESH,
    JOB_FINANCIAL_FACTS_RETENTION_SWEEP,
    JOB_FRED_REFERENCE_REFRESH,
    JOB_FRENCH_REFERENCE_REFRESH,
    JOB_FUNDAMENTALS_SYNC,
    JOB_FX_HISTORY_BACKFILL,
    JOB_FX_RATES_REFRESH,
    JOB_IBKR_BORROW_ARCHIVE,
    JOB_LIVENESS_WATCHDOG,
    JOB_MARKET_CAP_PIT_REBUILD,
    JOB_MOMENTUM_BOOK,
    JOB_MONITOR_POSITIONS,
    JOB_MONTHLY_REPORT,
    JOB_MORNING_CANDIDATE_REVIEW,
    JOB_NCEN_CLASSIFIER,
    JOB_NIGHTLY_UNIVERSE_SYNC,
    JOB_ORCHESTRATOR_FULL_SYNC,
    JOB_ORCHESTRATOR_HIGH_FREQUENCY_SYNC,
    JOB_ORPHAN_TEST_DB_REAP,
    JOB_OWNERSHIP_OBSERVATIONS_BACKFILL,
    JOB_OWNERSHIP_OBSERVATIONS_SYNC,
    JOB_PG_SIZE_SAMPLE,
    JOB_PORTFOLIO_EOD_SNAPSHOT,
    JOB_PRICE_QUARANTINE_REFRESH,
    JOB_QUOTES_REFRESH,
    JOB_RANKING_POT_EXECUTE,
    JOB_RANKING_POT_REBALANCE,
    JOB_RANKING_POT_STEP,
    JOB_RANKING_POT_V2_REBALANCE,
    JOB_RANKING_POT_V2_STEP,
    JOB_RAW_DATA_RETENTION_SWEEP,
    JOB_RECOMMENDATION_ORDER_RECONCILE,
    JOB_RESEARCH_PRICE_QUARANTINE_REFRESH,
    JOB_RETRY_DEFERRED,
    JOB_RETRY_SWEEPER,
    JOB_RISK_METRICS_REFRESH,
    JOB_SEC_8K_EVENTS_INGEST,
    JOB_SEC_13F_FILER_DIRECTORY_SYNC,
    JOB_SEC_13F_QUARTERLY_SWEEP,
    JOB_SEC_ACCEPTANCE_REFILL,
    JOB_SEC_BUSINESS_SUMMARY_BOOTSTRAP,
    JOB_SEC_DEF14A_BOOTSTRAP,
    JOB_SEC_DEF14A_INGEST,
    JOB_SEC_DPS_INLINE_SCALE_SCAN,
    JOB_SEC_FILING_DOCUMENTS_INGEST,
    JOB_SEC_FORM3_INGEST,
    JOB_SEC_INSIDER_TRANSACTIONS_BACKFILL,
    JOB_SEC_INSIDER_TRANSACTIONS_INGEST,
    JOB_SEC_MANIFEST_PRE_RETENTION_SWEEP,
    JOB_SEC_MANIFEST_TOMBSTONE_STALE,
    JOB_SEC_MANIFEST_WORKER,
    JOB_SEC_N_PORT_INGEST,
    JOB_SEC_NPORT_FILER_DIRECTORY_SYNC,
    JOB_SEC_PERIODIC_REPORT_SECTIONS,
    JOB_SEED_COST_MODELS,
    JOB_STRATEGY_AUTONOMOUS_PROMOTION,
    JOB_STRATEGY_BACKTEST_RUN,
    JOB_STRATEGY_HALT_FEED_REFRESH,
    JOB_STRATEGY_INTRADAY_HARVEST,
    JOB_STRATEGY_OBSERVATION_RETENTION,
    JOB_STRATEGY_OUTCOME_RESOLUTION,
    JOB_STRATEGY_PAPER_CYCLE,
    JOB_STRATEGY_SIGNAL_SCAN,
    JOB_TAX_BROKER_EVIDENCE_REFRESH,
    JOB_TAX_FX_REFRESH,
    JOB_THESIS_BREAK_SCAN,
    JOB_THESIS_DQ_AUDIT,
    JOB_THESIS_OUTCOME_CAPTURE,
    JOB_THESIS_REFRESH,
    JOB_WEEKLY_REPORT,
    SCHEDULED_JOBS,
    Cadence,
    CadenceKind,
    ScheduledJob,
    account_reconciliation_check_job,
    ai_trial_decision_run,
    ai_trial_execute,
    ai_trial_fund_decision_run,
    aqr_reference_refresh,
    attribution_summary_job,
    blockholder_link_sweep,
    cboe_vix_refresh,
    compute_next_run,
    copy_trader_discovery,
    core_candidate_quote_refresh,
    core_eligibility_refresh,
    core_rebalance_execution,
    core_rebalance_observation,
    cusip_extid_sweep,
    cusip_universe_backfill,
    daily_candle_refresh,
    daily_cik_refresh,
    daily_delistings_sync,
    daily_financial_facts,
    daily_news_refresh,
    daily_portfolio_sync,
    daily_research_refresh,
    daily_social_sentiment_refresh,
    daily_tax_reconciliation,
    drs_disclosure_refresh,
    etoro_closing_price_capture,
    etoro_crowd_snapshot,
    etoro_dividend_calendar_capture,
    etoro_investor_snapshot,
    etoro_lookups_refresh,
    etoro_perishables_snapshot,
    etoro_session_rates_capture,
    exchanges_metadata_refresh,
    execute_approved_orders,
    factor_library_reference_refresh,
    fair_value_band_refresh,
    financial_facts_retention_sweep,
    fred_reference_refresh,
    french_reference_refresh,
    fundamentals_sync,
    fx_history_backfill_job,
    fx_rates_refresh,
    ibkr_borrow_archive,
    jobs_liveness_watchdog,
    jobs_retry_sweeper,
    market_cap_pit_rebuild,
    momentum_book,
    monitor_positions_job,
    monthly_report,
    morning_candidate_review,
    ncen_classifier_yearly,
    nightly_universe_sync,
    orchestrator_full_sync,
    orchestrator_high_frequency_sync,
    orphan_test_db_reap,
    ownership_observations_backfill,
    ownership_observations_sync,
    pg_size_sample,
    portfolio_eod_snapshot_job,
    price_quarantine_refresh,
    quotes_refresh,
    ranking_pot_execute,
    ranking_pot_rebalance,
    ranking_pot_step,
    ranking_pot_v2_rebalance,
    ranking_pot_v2_step,
    raw_data_retention_sweep,
    recommendation_order_reconcile,
    research_price_quarantine_refresh,
    retry_deferred_recommendations_job,
    risk_metrics_refresh,
    sec_8k_events_ingest,
    sec_13f_filer_directory_sync,
    sec_13f_quarterly_sweep,
    sec_acceptance_refill,
    sec_business_summary_bootstrap,
    sec_def14a_bootstrap,
    sec_def14a_ingest,
    sec_dps_inline_scale_scan,
    sec_filing_documents_ingest,
    sec_form3_ingest,
    sec_insider_transactions_backfill,
    sec_insider_transactions_ingest,
    sec_manifest_pre_retention_sweep,
    sec_manifest_tombstone_stale,
    sec_manifest_worker_tick,
    sec_n_port_ingest,
    sec_nport_filer_directory_sync,
    sec_periodic_report_sections,
    seed_cost_models,
    strategy_autonomous_promotion,
    strategy_backtest_run,
    strategy_halt_feed_refresh,
    strategy_intraday_harvest,
    strategy_observation_retention,
    strategy_outcome_resolution,
    strategy_paper_cycle,
    strategy_signal_scan,
    tax_broker_evidence_refresh,
    tax_fx_refresh,
    thesis_break_scan,
    thesis_dq_audit,
    thesis_outcome_capture,
    thesis_refresh,
    weekly_report,
)

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Process stop signal (#2274 M1)
# ---------------------------------------------------------------------------
#
# "This process has been told to stop" is genuinely process-global — the one
# SIGTERM handler in ``app.jobs.__main__.serve`` owns it — so it lives at
# module scope rather than being threaded through every admission layer.
# ``_run_prelude`` is a module function called from three paths; plumbing an
# Event through all of them to reach the one INSERT that matters would be the
# larger change, not the smaller one.
#
# ``None`` means "no signal is wired", which is NOT the same as "not stopping
# yet": the in-process API runtime and the unit tests install no handler of
# their own and must keep the pre-#2274 behaviour.
_process_stop_event: threading.Event | None = None


def set_process_stop_event(event: threading.Event | None) -> None:
    """Register the owning process's stop signal. ``serve`` calls this once."""
    global _process_stop_event
    _process_stop_event = event


def process_is_stopping() -> bool:
    """True once this process has been signalled to stop (#2274 M1)."""
    return _process_stop_event is not None and _process_stop_event.is_set()


# ---------------------------------------------------------------------------
# Job invoker registry
# ---------------------------------------------------------------------------
#
# Maps job names from ``SCHEDULED_JOBS`` to the actual callable that
# performs the work. A manual trigger or a scheduled fire is a single
# call into the registry.
#
# Keeping the registry as a single ``dict[str, Callable[[], None]]``
# rather than a class hierarchy is deliberate: every job has the same
# zero-argument shape, the wrapper is identical, and there is nothing
# job-specific to abstract over yet. If a future job needs arguments
# (it should not, per the design notes in #13), reach for a richer
# shape then -- not pre-emptively.
#
# Drift guard: ``JobRuntime.start()`` registers only the intersection of
# this map with ``SCHEDULED_JOBS``, and ``test_jobs_runtime.py`` asserts
# the two are equal so a job declared in the registry without an invoker
# (or vice versa) fails the test rather than silently no-opping.
#
# Contract widening (#1064 PR1b-2): the registry stores ``JobInvoker``
# (``Callable[[Mapping[str, Any]], None]``). Existing zero-arg bodies
# are adapted at registration via ``_adapt_zero_arg`` — the body still
# ignores params; PR1c lifts the bespoke bootstrap wrappers and
# migrates the three affected bodies (``filings_history_seed``,
# ``sec_first_install_drain``, ``sec_13f_quarterly_sweep``) to consume
# the params dict directly. Adapting at the registration boundary keeps
# the body diff zero for the ~35 jobs that PR1c will not touch.


def _adapt_zero_arg(fn: Callable[[], None]) -> JobInvoker:
    """Wrap a zero-arg invoker into the ``JobInvoker`` contract.

    Discards the params dict and calls the underlying function. Used
    only at the registration boundary so ``_INVOKERS`` keeps its
    uniform ``JobInvoker`` shape without forcing a body-level rewrite
    on every scheduled-job function. PR1c's bespoke-wrapper lift will
    drop the adapter on the three jobs whose bodies start consuming
    params; everything else keeps its zero-arg body indefinitely.
    """

    def _adapted(params: Mapping[str, Any]) -> None:
        del params  # PR1b-2 widening; PR1c lifts adapter on consuming jobs.
        fn()

    _adapted.__wrapped__ = fn  # type: ignore[attr-defined]
    return _adapted


def _tracked_zero_arg(job_name: str, fn: Callable[[], object]) -> JobInvoker:
    """Adapt a bare zero-arg invoker like :func:`_adapt_zero_arg` BUT run the
    body inside ``_tracked_job`` so the manual-dispatch prelude's ``running``
    ``job_runs`` row is finalised (#1573).

    Without this, a bare bulk-dataset invoker returns without adopting the
    prelude's pre-allocated ``run_id`` (it never calls
    ``consume_prelude_run_id``), so ``run_with_prelude`` leaves the row
    ``running`` forever — admin Processes shows it wedged; only the #1510
    aged-running boot reaper later marks it ``failure`` ("orphaned: reaped
    at boot"). Reproduced on dev: a no-op manual ``sec_submissions_ingest``
    left ``job_runs`` stuck ``running`` while the queue row showed
    ``completed``.

    This mirrors the ``populate_canonical_redirects`` fix (a scheduler-side
    ``_tracked_job`` wrapper), collapsed into one registration-boundary
    helper because the 9 bulk wrappers would otherwise be byte-identical.

    ``row_count`` is intentionally NOT stamped (the bodies return ``None`` —
    there is no count to report; the operator-facing per-archive figures
    live in the job logs + ``bootstrap_archive_results``). This is also the
    bootstrap-safe choice: these jobs are ALSO bootstrap stages, and
    ``bootstrap_orchestrator._resolve_stage_rows`` resolves ``rows_processed``
    from ``bootstrap_archive_results`` (Sources 1/2) BEFORE the ``job_runs``
    window (Source 3), where a NULL-``row_count`` row is skipped — so the new
    row keeps bootstrap ``rows_processed`` byte-identical. ``_tracked_job``'s
    spike check is gated on ``row_count is not None`` so it stays inert too.
    """

    def _adapted(params: Mapping[str, Any]) -> None:
        del params  # bulk bodies are zero-arg; params are not consumed.
        # Lazy import: app.workers.scheduler imports this module's contextvars
        # at module load, so the reverse import has to be at call time.
        from app.workers.scheduler import _tracked_job

        with _tracked_job(job_name):
            fn()

    _adapted.__wrapped__ = fn  # type: ignore[attr-defined]
    # Explicit finalisation marker. ``inspect.getsource`` follows
    # ``__wrapped__`` (→ the bare body, which has no ``_tracked_job``), so a
    # source-grep cannot see the wrapper here. The #1573 regression-guard
    # invariant (``tests/test_layer_123_wiring.py``) reads this marker to
    # confirm a reach-prelude invoker finalises its prelude ``job_runs`` row.
    _adapted.__finalises_prelude_row__ = True  # type: ignore[attr-defined]
    return _adapted


_INVOKERS: Final[dict[str, JobInvoker]] = {
    JOB_NIGHTLY_UNIVERSE_SYNC: _adapt_zero_arg(nightly_universe_sync),
    JOB_DAILY_DELISTINGS_SYNC: _adapt_zero_arg(daily_delistings_sync),
    JOB_DAILY_CANDLE_REFRESH: _adapt_zero_arg(daily_candle_refresh),
    JOB_ETORO_LOOKUPS_REFRESH: _adapt_zero_arg(etoro_lookups_refresh),
    JOB_EXCHANGES_METADATA_REFRESH: _adapt_zero_arg(exchanges_metadata_refresh),
    JOB_FX_RATES_REFRESH: _adapt_zero_arg(fx_rates_refresh),
    JOB_QUOTES_REFRESH: _adapt_zero_arg(quotes_refresh),
    JOB_CORE_CANDIDATE_QUOTE_REFRESH: _adapt_zero_arg(core_candidate_quote_refresh),
    JOB_DAILY_RESEARCH_REFRESH: _adapt_zero_arg(daily_research_refresh),
    JOB_DAILY_NEWS_REFRESH: _adapt_zero_arg(daily_news_refresh),
    JOB_DAILY_SOCIAL_SENTIMENT_REFRESH: _adapt_zero_arg(daily_social_sentiment_refresh),
    JOB_DAILY_PORTFOLIO_SYNC: _adapt_zero_arg(daily_portfolio_sync),
    JOB_EXECUTE_APPROVED_ORDERS: _adapt_zero_arg(execute_approved_orders),
    JOB_MORNING_CANDIDATE_REVIEW: _adapt_zero_arg(morning_candidate_review),
    JOB_FUNDAMENTALS_SYNC: _adapt_zero_arg(fundamentals_sync),
    JOB_DAILY_TAX_RECONCILIATION: _adapt_zero_arg(daily_tax_reconciliation),
    JOB_RECOMMENDATION_ORDER_RECONCILE: _adapt_zero_arg(recommendation_order_reconcile),
    JOB_RETRY_DEFERRED: _adapt_zero_arg(retry_deferred_recommendations_job),
    JOB_MONITOR_POSITIONS: _adapt_zero_arg(monitor_positions_job),
    # #1919 PR-B — hourly scheduled + Admin "Run now". The body carries its
    # own provider-resolvable PREREQ_SKIP guard so the manual path (which
    # bypasses ScheduledJob.prerequisite) is equally gated.
    JOB_THESIS_BREAK_SCAN: _adapt_zero_arg(thesis_break_scan),
    JOB_THESIS_DQ_AUDIT: _adapt_zero_arg(thesis_dq_audit),
    JOB_THESIS_OUTCOME_CAPTURE: _adapt_zero_arg(thesis_outcome_capture),
    JOB_THESIS_REFRESH: _adapt_zero_arg(thesis_refresh),
    JOB_PORTFOLIO_EOD_SNAPSHOT: _adapt_zero_arg(portfolio_eod_snapshot_job),
    JOB_ACCOUNT_RECONCILIATION_CHECK: _adapt_zero_arg(account_reconciliation_check_job),
    JOB_FX_HISTORY_BACKFILL: _adapt_zero_arg(fx_history_backfill_job),
    # #591 PR-B — risk-metrics recompute. Orchestrator-driven (DAG layer
    # "risk_metrics") + manual-trigger-only; NOT in SCHEDULED_JOBS (the
    # layer cadence/freshness gate the DAG walk — a scheduled row would
    # double-fire). Source-lock "risk_metrics" in MANUAL_TRIGGER_JOB_SOURCES;
    # empty params in MANUAL_TRIGGER_JOB_METADATA.
    JOB_PRICE_QUARANTINE_REFRESH: _adapt_zero_arg(price_quarantine_refresh),
    # #3040 — research-corpus re-quarantine. Orchestrator-driven (DAG layer
    # "research_price_quarantine") + manual-trigger-only; NOT in SCHEDULED_JOBS
    # (the layer gates the DAG walk — a scheduled row would double-fire).
    # Source-lock "research_price_quarantine" in MANUAL_TRIGGER_JOB_SOURCES;
    # empty params in MANUAL_TRIGGER_JOB_METADATA.
    JOB_RESEARCH_PRICE_QUARANTINE_REFRESH: _adapt_zero_arg(research_price_quarantine_refresh),
    JOB_RISK_METRICS_REFRESH: _adapt_zero_arg(risk_metrics_refresh),
    # #2009 — fair-value band recompute. Orchestrator-driven (DAG layer
    # "fair_value_band") + manual-trigger-only; NOT in SCHEDULED_JOBS (the
    # layer's 24h cadence/freshness gate the DAG walk — a scheduled row would
    # double-fire). Source-lock "fair_value_band" in MANUAL_TRIGGER_JOB_SOURCES;
    # empty params in MANUAL_TRIGGER_JOB_METADATA.
    JOB_FAIR_VALUE_BAND_REFRESH: _adapt_zero_arg(fair_value_band_refresh),
    # #2394 §3.1 — the daily signal scan. SCHEDULED (daily 06:45 UTC), not
    # orchestrator-driven: "after the candle refresh" is enforced structurally by
    # the frontier watermark rather than by a DAG edge. Own "strategy_scan" lane,
    # resolved from SCHEDULED_JOBS, so no MANUAL_TRIGGER_JOB_SOURCES entry.
    JOB_STRATEGY_SIGNAL_SCAN: _adapt_zero_arg(strategy_signal_scan),
    JOB_AQR_REFERENCE_REFRESH: _adapt_zero_arg(aqr_reference_refresh),
    JOB_CBOE_VIX_REFRESH: _adapt_zero_arg(cboe_vix_refresh),
    JOB_FACTOR_LIBRARY_REFERENCE_REFRESH: _adapt_zero_arg(factor_library_reference_refresh),
    JOB_FRED_REFERENCE_REFRESH: _adapt_zero_arg(fred_reference_refresh),
    JOB_FRENCH_REFERENCE_REFRESH: _adapt_zero_arg(french_reference_refresh),
    JOB_IBKR_BORROW_ARCHIVE: _adapt_zero_arg(ibkr_borrow_archive),
    JOB_ETORO_DIVIDEND_CALENDAR_CAPTURE: _adapt_zero_arg(etoro_dividend_calendar_capture),
    JOB_TAX_FX_REFRESH: _adapt_zero_arg(tax_fx_refresh),
    JOB_MARKET_CAP_PIT_REBUILD: _adapt_zero_arg(market_cap_pit_rebuild),
    JOB_SEC_ACCEPTANCE_REFILL: _adapt_zero_arg(sec_acceptance_refill),
    JOB_TAX_BROKER_EVIDENCE_REFRESH: _adapt_zero_arg(tax_broker_evidence_refresh),
    JOB_ETORO_CLOSING_PRICE_CAPTURE: _adapt_zero_arg(etoro_closing_price_capture),
    JOB_STRATEGY_HALT_FEED_REFRESH: _adapt_zero_arg(strategy_halt_feed_refresh),
    JOB_STRATEGY_INTRADAY_HARVEST: _adapt_zero_arg(strategy_intraday_harvest),
    JOB_STRATEGY_OUTCOME_RESOLUTION: _adapt_zero_arg(strategy_outcome_resolution),
    JOB_STRATEGY_OBSERVATION_RETENTION: _adapt_zero_arg(strategy_observation_retention),
    JOB_STRATEGY_PAPER_CYCLE: _adapt_zero_arg(strategy_paper_cycle),
    JOB_CORE_REBALANCE_OBSERVATION: _adapt_zero_arg(core_rebalance_observation),
    JOB_CORE_REBALANCE_EXECUTION: _adapt_zero_arg(core_rebalance_execution),
    JOB_ETORO_CROWD_SNAPSHOT: _adapt_zero_arg(etoro_crowd_snapshot),
    JOB_COPY_TRADER_DISCOVERY: _adapt_zero_arg(copy_trader_discovery),
    JOB_ETORO_INVESTOR_SNAPSHOT: _adapt_zero_arg(etoro_investor_snapshot),
    JOB_ETORO_PERISHABLES_SNAPSHOT: _adapt_zero_arg(etoro_perishables_snapshot),
    JOB_ETORO_SESSION_RATES_CAPTURE: _adapt_zero_arg(etoro_session_rates_capture),
    JOB_AI_TRIAL_DECISION_RUN: _adapt_zero_arg(ai_trial_decision_run),
    JOB_AI_TRIAL_EXECUTE: _adapt_zero_arg(ai_trial_execute),
    JOB_AI_TRIAL_FUND_DECISION_RUN: _adapt_zero_arg(ai_trial_fund_decision_run),
    JOB_MOMENTUM_BOOK: _adapt_zero_arg(momentum_book),
    JOB_RANKING_POT_EXECUTE: _adapt_zero_arg(ranking_pot_execute),
    JOB_RANKING_POT_REBALANCE: _adapt_zero_arg(ranking_pot_rebalance),
    JOB_RANKING_POT_STEP: _adapt_zero_arg(ranking_pot_step),
    JOB_RANKING_POT_V2_REBALANCE: _adapt_zero_arg(ranking_pot_v2_rebalance),
    JOB_RANKING_POT_V2_STEP: _adapt_zero_arg(ranking_pot_v2_step),
    JOB_CORE_ELIGIBILITY_REFRESH: _adapt_zero_arg(core_eligibility_refresh),
    JOB_STRATEGY_AUTONOMOUS_PROMOTION: _adapt_zero_arg(strategy_autonomous_promotion),
    # #2394 §3.2 — the backtest run. MANUAL-TRIGGER-ONLY and NOT in
    # SCHEDULED_JOBS: criterion 5 requires a hold-out purpose no cron fire can
    # supply. ⚠ Registered NATIVELY, not through ``_adapt_zero_arg`` — the body
    # takes params, and the zero-arg adapter would silently discard the
    # ``holdout_*`` pair that decides whether the withheld side is measured at
    # all. Source-lock "strategy_backtest" in MANUAL_TRIGGER_JOB_SOURCES; params
    # in MANUAL_TRIGGER_JOB_METADATA.
    JOB_STRATEGY_BACKTEST_RUN: strategy_backtest_run,
    JOB_ATTRIBUTION_SUMMARY: _adapt_zero_arg(attribution_summary_job),
    JOB_SEED_COST_MODELS: _adapt_zero_arg(seed_cost_models),
    JOB_WEEKLY_REPORT: _adapt_zero_arg(weekly_report),
    JOB_MONTHLY_REPORT: _adapt_zero_arg(monthly_report),
    JOB_ORCHESTRATOR_FULL_SYNC: _adapt_zero_arg(orchestrator_full_sync),
    JOB_ORCHESTRATOR_HIGH_FREQUENCY_SYNC: _adapt_zero_arg(orchestrator_high_frequency_sync),
    JOB_RAW_DATA_RETENTION_SWEEP: _adapt_zero_arg(raw_data_retention_sweep),
    JOB_PG_SIZE_SAMPLE: _adapt_zero_arg(pg_size_sample),
    JOB_FINANCIAL_FACTS_RETENTION_SWEEP: _adapt_zero_arg(financial_facts_retention_sweep),
    JOB_ORPHAN_TEST_DB_REAP: _adapt_zero_arg(orphan_test_db_reap),
    JOB_LIVENESS_WATCHDOG: _adapt_zero_arg(jobs_liveness_watchdog),
    JOB_RETRY_SWEEPER: _adapt_zero_arg(jobs_retry_sweeper),
    JOB_SEC_BUSINESS_SUMMARY_BOOTSTRAP: _adapt_zero_arg(sec_business_summary_bootstrap),
    JOB_SEC_PERIODIC_REPORT_SECTIONS: _adapt_zero_arg(sec_periodic_report_sections),
    JOB_SEC_DPS_INLINE_SCALE_SCAN: _adapt_zero_arg(sec_dps_inline_scale_scan),
    JOB_SEC_MANIFEST_WORKER: _adapt_zero_arg(sec_manifest_worker_tick),
    JOB_SEC_MANIFEST_TOMBSTONE_STALE: _adapt_zero_arg(sec_manifest_tombstone_stale),
    JOB_SEC_MANIFEST_PRE_RETENTION_SWEEP: _adapt_zero_arg(sec_manifest_pre_retention_sweep),
    JOB_SEC_INSIDER_TRANSACTIONS_INGEST: _adapt_zero_arg(sec_insider_transactions_ingest),
    JOB_SEC_INSIDER_TRANSACTIONS_BACKFILL: _adapt_zero_arg(sec_insider_transactions_backfill),
    JOB_SEC_FORM3_INGEST: _adapt_zero_arg(sec_form3_ingest),
    JOB_SEC_DEF14A_INGEST: _adapt_zero_arg(sec_def14a_ingest),
    JOB_SEC_DEF14A_BOOTSTRAP: _adapt_zero_arg(sec_def14a_bootstrap),
    JOB_DRS_DISCLOSURE_REFRESH: _adapt_zero_arg(drs_disclosure_refresh),
    JOB_SEC_8K_EVENTS_INGEST: _adapt_zero_arg(sec_8k_events_ingest),
    JOB_SEC_FILING_DOCUMENTS_INGEST: _adapt_zero_arg(sec_filing_documents_ingest),
    JOB_BLOCKHOLDER_LINK_SWEEP: _adapt_zero_arg(blockholder_link_sweep),
    JOB_CUSIP_EXTID_SWEEP: _adapt_zero_arg(cusip_extid_sweep),
    JOB_CUSIP_UNIVERSE_BACKFILL: _adapt_zero_arg(cusip_universe_backfill),
    JOB_OWNERSHIP_OBSERVATIONS_SYNC: _adapt_zero_arg(ownership_observations_sync),
    JOB_OWNERSHIP_OBSERVATIONS_BACKFILL: _adapt_zero_arg(ownership_observations_backfill),
    JOB_SEC_13F_FILER_DIRECTORY_SYNC: _adapt_zero_arg(sec_13f_filer_directory_sync),
    # PR1c #1064 — sec_13f_quarterly_sweep migrated to native JobInvoker
    # (params-aware). No _adapt_zero_arg wrap; bootstrap stage 21 passes
    # ``min_period_of_report`` + ``source_label`` via StageSpec.params.
    JOB_SEC_13F_QUARTERLY_SWEEP: sec_13f_quarterly_sweep,
    JOB_SEC_NPORT_FILER_DIRECTORY_SYNC: _adapt_zero_arg(sec_nport_filer_directory_sync),
    JOB_NCEN_CLASSIFIER: _adapt_zero_arg(ncen_classifier_yearly),
    # PR7 #1233 §4.6 — sec_n_port_ingest migrated to native JobInvoker
    # (params-aware). Bootstrap stage 22 passes ``min_last_seen_filed_at``
    # via StageSpec.params; daily / Admin path dispatches with an empty
    # params dict → full cohort (#1010 precedent for 13F-HR stage 21).
    JOB_SEC_N_PORT_INGEST: sec_n_port_ingest,
    # Registered for #994 (first-install bootstrap orchestrator) — these
    # were callable as scheduled-only paths before but the orchestrator
    # needs them in _INVOKERS so it can dispatch them via JobLock.
    # ``daily_cik_refresh`` seeds external_identifiers SEC CIK rows;
    # ``daily_financial_facts`` walks the SEC daily master-index.
    # Both are also wired into SCHEDULED_JOBS unchanged.
    JOB_DAILY_CIK_REFRESH: _adapt_zero_arg(daily_cik_refresh),
    JOB_DAILY_FINANCIAL_FACTS: _adapt_zero_arg(daily_financial_facts),
}


# ---------------------------------------------------------------------------
# Bootstrap orchestrator invokers (#994)
# ---------------------------------------------------------------------------
#
# Imported lazily and added to ``_INVOKERS`` below so the runtime
# module's own import does not pull in the bootstrap orchestrator
# transitively (the orchestrator imports from this module via
# ``from app.jobs.runtime import _INVOKERS`` at call time).
from app.services import bootstrap_orchestrator as _bootstrap_orchestrator  # noqa: E402

# #1021 — bulk-archive download stage A3 of the bulk-datasets-first
# bootstrap (#1020). ``sec_bulk_download`` is now registered (tracked) in the
# consolidated Phase A3/C bulk block below; the duplicate bare registration
# that used to sit here was removed (#1573 — it would have shadowed the
# tracked one with a row-orphaning bare invoker depending on import order).
_INVOKERS[_bootstrap_orchestrator.JOB_BOOTSTRAP_ORCHESTRATOR] = _adapt_zero_arg(
    _bootstrap_orchestrator.run_bootstrap_orchestrator
)
# PR1c #1064 — promoted bodies (params-aware natively, no
# ``_adapt_zero_arg``). Replace the three deleted bespoke wrappers:
#
#   * ``bootstrap_filings_history_seed`` → ``filings_history_seed``
#   * ``sec_first_install_drain_job``    → ``sec_first_install_drain``
#   * ``bootstrap_sec_13f_recent_sweep_job`` → existing
#     ``sec_13f_quarterly_sweep`` (params-aware, honours
#     ``min_period_of_report`` + ``source_label``)
#
# The third no longer needs a separate registry entry — bootstrap
# stage 21 dispatches ``sec_13f_quarterly_sweep`` with a bootstrap-
# scoped params dict, the same body the weekly cron fires with no
# params.
from app.workers import scheduler as _scheduler  # noqa: E402

_INVOKERS[_scheduler.JOB_FILINGS_HISTORY_SEED] = _scheduler.filings_history_seed
_INVOKERS[_scheduler.JOB_SEC_FIRST_INSTALL_DRAIN] = _scheduler.sec_first_install_drain

# #1788 (#677 Part B) — expected-filings seed + poller. Both zero-arg bodies
# defined in scheduler.py; registered here (lazy ``_scheduler.`` access) so the
# scheduler's SCHEDULED_JOBS rows have dispatchable invokers.
_INVOKERS[_scheduler.JOB_EXPECTED_FILINGS_SEED] = _adapt_zero_arg(_scheduler.expected_filings_seed)
_INVOKERS[_scheduler.JOB_EXPECTED_FILINGS_POLLER] = _adapt_zero_arg(_scheduler.expected_filings_poller)

# #1174 — dedicated MF directory refresh + N-CSR fund-scoped bootstrap
# drain. Both invokers are params-aware natively (no ``_adapt_zero_arg``).
# Both discard params: ``mf_directory_sync`` never honoured any, and
# ``sec_n_csr_bootstrap_drain`` had its ``horizon_days`` param removed
# in PR8 (#1233 §4.12) when N_CSR_RETENTION_DAYS became the single
# source of truth for the 730d cap.
_INVOKERS[_scheduler.JOB_MF_DIRECTORY_SYNC] = _scheduler.mf_directory_sync
_INVOKERS[_scheduler.JOB_SEC_N_CSR_BOOTSTRAP_DRAIN] = _scheduler.sec_n_csr_bootstrap_drain

# Stream A PR-C2 T1.2 (#1233) — bootstrap-only fundamentals derivation
# entrypoint. Separately-registered job_name from the steady-state
# ``fundamentals_sync`` (scheduler.py:JOB_FUNDAMENTALS_SYNC) so the
# bootstrap dispatch lane (``db_fundamentals_raw``) and steady-state
# scheduled source (``db``) can coexist without tripping the
# lane-source registry cross-check at ``app/jobs/sources.py``.
# Wraps a no-arg derivation function; discards the params dict.
from app.services.fundamentals import bootstrap as _fundamentals_bootstrap  # noqa: E402

# #1712 — wrap in ``_tracked_job`` so a manual "Run now" finalises the
# prelude's ``running`` ``job_runs`` row instead of orphaning it (#1573 class).
# The invoker accepts zero args (``_params`` defaults to None), so
# ``_tracked_zero_arg`` calls it directly — no adapter needed. The NULL
# ``row_count`` row is inert to the bootstrap cap-eval: ``_resolve_stage_rows``
# resolves S25 ``rows_processed`` from the ``__job__`` archive row (Source 2,
# ``normalize_periods_canonical_upserted``) when >0, and Source 3 returns None
# both before (no row) and after (NULL ``row_count`` → ``row[0] is None``) when
# ==0 — see ``bootstrap_orchestrator._resolve_stage_rows``.
_INVOKERS[_fundamentals_bootstrap.JOB_FUNDAMENTALS_SYNC_BOOTSTRAP] = _tracked_zero_arg(
    _fundamentals_bootstrap.JOB_FUNDAMENTALS_SYNC_BOOTSTRAP,
    _fundamentals_bootstrap.fundamentals_sync_bootstrap_invoker,
)

# #1233 PR-1b — OpenFIGI CUSIP resolver post-bulk sweep (Phase D, S13).
# Params-aware natively (discards the params dict; no params honoured).
# Owns the dedicated ``openfigi`` Lane — see ``app/jobs/sources.py``.
_INVOKERS[_scheduler.JOB_CUSIP_RESOLVER_POST_BULK_SWEEP] = _scheduler.cusip_resolver_post_bulk_sweep

# #1155 — Layer 1 / 2 / 3 freshness redesign wiring + sec_rebuild
# manual triage. Layers 1/2/3 are scheduled (SCHEDULED_JOBS rows in
# scheduler.py); sec_rebuild is manual-trigger-only (params declared
# in MANUAL_TRIGGER_JOB_METADATA at param_metadata.py; source-lock
# binding in MANUAL_TRIGGER_JOB_SOURCES at sources.py).
_INVOKERS[_scheduler.JOB_SEC_ATOM_FAST_LANE] = _adapt_zero_arg(_scheduler.sec_atom_fast_lane)
_INVOKERS[_scheduler.JOB_SEC_DAILY_INDEX_RECONCILE] = _adapt_zero_arg(_scheduler.sec_daily_index_reconcile)
_INVOKERS[_scheduler.JOB_DEF14A_RECIPIENT_SUPPRESSIONS] = _adapt_zero_arg(_scheduler.def14a_recipient_suppressions)
_INVOKERS[_scheduler.JOB_SEC_PER_CIK_POLL] = _adapt_zero_arg(_scheduler.sec_per_cik_poll)
# #1639 — daily 13F-NT supersession capture (scheduled, lane sec_rate).
_INVOKERS[_scheduler.JOB_SEC_13F_NOTICE_SYNC] = _adapt_zero_arg(_scheduler.sec_13f_notice_sync)
# G12 — Layer-4 cross-quarter discovery (weekly Sun 05:15 UTC).
_INVOKERS[_scheduler.JOB_SEC_MASTER_IDX_QUARTERLY_SWEEP] = _adapt_zero_arg(_scheduler.sec_master_idx_quarterly_sweep)
# #1415 — bootstrap S15 recent-window gap-close (filing-metadata scoped).
_INVOKERS[_scheduler.JOB_SEC_MASTER_IDX_GAP_CLOSE] = _adapt_zero_arg(_scheduler.sec_master_idx_gap_close)
# #1419 (P4) — terminal load-time validation gate (bootstrap-only, lane db).
# Zero-arg; reads the active run from the bootstrap contextvar. Raises on a
# hard-floor breach so the stage errors → finalize_run → partial_error.
from app.services import bootstrap_validation as _bootstrap_validation  # noqa: E402

# #1712 — wrap in ``_tracked_job`` so a manual dispatch finalises the prelude's
# ``running`` ``job_runs`` row (#1573 class). Bootstrap-only and "provides
# nothing" (status-only validation gate), so there is no ``rows_processed``
# path to perturb; the NULL ``row_count`` row is purely the prelude finaliser.
_INVOKERS[_bootstrap_orchestrator.JOB_BOOTSTRAP_VALIDATION] = _tracked_zero_arg(
    _bootstrap_orchestrator.JOB_BOOTSTRAP_VALIDATION,
    _bootstrap_validation.run_bootstrap_validation,
)
_INVOKERS[_scheduler.JOB_SEC_REBUILD] = _scheduler.sec_rebuild  # params-taking, no _adapt_zero_arg
# #1013 — one-shot skip-tier filing_events cleanup. Manual-trigger-only
# (not in SCHEDULED_JOBS); zero-param. Source-lock in
# MANUAL_TRIGGER_JOB_SOURCES; empty params in MANUAL_TRIGGER_JOB_METADATA.
_INVOKERS[_scheduler.JOB_FILING_EVENTS_SKIP_TIER_CLEANUP] = _adapt_zero_arg(_scheduler.filing_events_skip_tier_cleanup)
# #1639 — one-shot 13F-NT backfill over the 8-quarter retention horizon.
# Manual-trigger-only (not in SCHEDULED_JOBS); zero-param (computes its own
# floor). Source-lock sec_rate in MANUAL_TRIGGER_JOB_SOURCES; empty params in
# MANUAL_TRIGGER_JOB_METADATA.
_INVOKERS[_scheduler.JOB_INSTITUTIONAL_13F_NOTICE_BACKFILL] = _adapt_zero_arg(
    _scheduler.institutional_13f_notice_backfill
)
# #1014 — raw-payload retention sweep. Manual-trigger-only triangle;
# params-taking (dry_run, default true) — no _adapt_zero_arg. Source-lock
# db_raw_sweep in MANUAL_TRIGGER_JOB_SOURCES; params in
# MANUAL_TRIGGER_JOB_METADATA.
_INVOKERS[_scheduler.JOB_RAW_PAYLOAD_RETENTION_SWEEP] = _scheduler.raw_payload_retention_sweep
# G6/#915 — FINRA bimonthly short interest (daily 12:00 UTC). Zero-param
# manual surface; extended-window backfill via REPL runbook.
_INVOKERS[_scheduler.JOB_FINRA_SHORT_INTEREST_REFRESH] = _adapt_zero_arg(_scheduler.finra_short_interest_refresh)
# G6/#916 — FINRA RegSHO daily short volume (daily 23:00 UTC). Same
# shape — zero-param manual surface; extended-window backfill via REPL.
_INVOKERS[_scheduler.JOB_FINRA_REGSHO_DAILY_REFRESH] = _adapt_zero_arg(_scheduler.finra_regsho_daily_refresh)
# #3543 — daily engine-book risk snapshot (09:00 UTC). Zero-param manual surface.
_INVOKERS[_scheduler.JOB_ENGINE_BOOK_RISK_SNAPSHOT] = _adapt_zero_arg(_scheduler.engine_book_risk_snapshot)
# #3614 slice 3 — monthly kill-switch drill (06:12 UTC on the 3rd). Zero-param manual surface.
_INVOKERS[_scheduler.JOB_KILL_SWITCH_DRILL] = _adapt_zero_arg(_scheduler.kill_switch_drill)

# #1233 PR-8 — Daily bulk-archive refresh (ETag-conditional).
# Each invoker HEADs the SEC URL once per fire and re-downloads
# only when the ETag has changed since the local sidecar. Lane is
# ``sec_bulk_download`` (registered automatically via SCHEDULED_JOBS).
_INVOKERS[_scheduler.JOB_SEC_SUBMISSIONS_BULK_REFRESH] = _adapt_zero_arg(_scheduler.sec_submissions_bulk_refresh)
_INVOKERS[_scheduler.JOB_SEC_COMPANYFACTS_BULK_REFRESH] = _adapt_zero_arg(_scheduler.sec_companyfacts_bulk_refresh)
_INVOKERS[_scheduler.JOB_SEC_QUARTERLY_DATASETS_BULK_REFRESH] = _adapt_zero_arg(
    _scheduler.sec_quarterly_datasets_bulk_refresh
)

# ---------------------------------------------------------------------------
# Bulk-archive Phase C ingester invokers (#1027 — #1020)
# ---------------------------------------------------------------------------
# Each ingester is a zero-arg wrapper that opens its own connection
# and reads cached archives from ``resolve_data_dir() / "sec" / "bulk"``.
# Skip silently if the archive is missing (slow-connection fallback
# bypassed Phase A3).
from app.services import sec_bulk_download as _sec_bulk_download  # noqa: E402
from app.services import sec_bulk_orchestrator_jobs as _bulk_jobs  # noqa: E402
from app.services import sec_submissions_files_walk as _files_walk  # noqa: E402

# Phase A3 bulk download + Phase C bulk-dataset ingesters. All registered
# via ``_tracked_zero_arg`` (NOT ``_adapt_zero_arg``): each is a bare
# zero-arg body that, on manual dispatch ("Run now" / POST /jobs/{name}/run),
# would otherwise orphan the prelude's ``running`` job_runs row forever
# (#1573 — the populate_canonical_redirects defect class). The ``_tracked_job``
# wrapper finalises the row. This is the SOLE registration of
# ``sec_bulk_download`` (a prior duplicate near the bootstrap-orchestrator
# block was removed — #1573). row_count is left unstamped (bodies return
# ``None``); bootstrap ``rows_processed`` is unaffected — see
# ``_tracked_zero_arg``.
_INVOKERS[_sec_bulk_download.JOB_SEC_BULK_DOWNLOAD] = _tracked_zero_arg(
    _sec_bulk_download.JOB_SEC_BULK_DOWNLOAD, _sec_bulk_download.sec_bulk_download_job
)
_INVOKERS[_bulk_jobs.JOB_SEC_SUBMISSIONS_INGEST] = _tracked_zero_arg(
    _bulk_jobs.JOB_SEC_SUBMISSIONS_INGEST, _bulk_jobs.sec_submissions_ingest_job
)
_INVOKERS[_bulk_jobs.JOB_SEC_COMPANYFACTS_INGEST] = _tracked_zero_arg(
    _bulk_jobs.JOB_SEC_COMPANYFACTS_INGEST, _bulk_jobs.sec_companyfacts_ingest_job
)
_INVOKERS[_bulk_jobs.JOB_SEC_13F_INGEST_FROM_DATASET] = _tracked_zero_arg(
    _bulk_jobs.JOB_SEC_13F_INGEST_FROM_DATASET, _bulk_jobs.sec_13f_ingest_from_dataset_job
)
_INVOKERS[_bulk_jobs.JOB_SEC_INSIDER_INGEST_FROM_DATASET] = _tracked_zero_arg(
    _bulk_jobs.JOB_SEC_INSIDER_INGEST_FROM_DATASET, _bulk_jobs.sec_insider_ingest_from_dataset_job
)
_INVOKERS[_bulk_jobs.JOB_SEC_NPORT_INGEST_FROM_DATASET] = _tracked_zero_arg(
    _bulk_jobs.JOB_SEC_NPORT_INGEST_FROM_DATASET, _bulk_jobs.sec_nport_ingest_from_dataset_job
)
_INVOKERS[_bulk_jobs.JOB_SEC_FSDS_CLASS_SHARES_INGEST] = _tracked_zero_arg(
    _bulk_jobs.JOB_SEC_FSDS_CLASS_SHARES_INGEST, _bulk_jobs.sec_fsds_class_shares_ingest_job
)
_INVOKERS[_bulk_jobs.JOB_SEC_FSDS_DIMENSIONAL_INGEST] = _tracked_zero_arg(
    _bulk_jobs.JOB_SEC_FSDS_DIMENSIONAL_INGEST, _bulk_jobs.sec_fsds_dimensional_ingest_job
)
_INVOKERS[_bulk_jobs.JOB_SEC_FSNDS_NOTES_INGEST] = _tracked_zero_arg(
    _bulk_jobs.JOB_SEC_FSNDS_NOTES_INGEST, _bulk_jobs.sec_fsnds_notes_ingest_job
)
_INVOKERS[_files_walk.JOB_SEC_SUBMISSIONS_FILES_WALK] = _tracked_zero_arg(
    _files_walk.JOB_SEC_SUBMISSIONS_FILES_WALK, _files_walk.sec_submissions_files_walk_job
)

# #819 — canonical-instrument redirect populate. Idempotent one-shot
# the operator triggers after a universe sync introduces new
# ``.RTH``-style variants. Registered via the SCHEDULER tracked
# wrapper, not the bare service function: manual dispatch runs the
# lock+fence prelude which writes a ``running`` job_runs row that only
# the invoker's ``_tracked_job`` finalises — the bare service body
# orphaned that row forever (run 6994, 2026-06-11).
from app.services import canonical_instrument_redirects as _canonical_redirects  # noqa: E402

_INVOKERS[_canonical_redirects.JOB_POPULATE_CANONICAL_REDIRECTS] = _adapt_zero_arg(
    _scheduler.populate_canonical_redirects
)


# Public registry of valid job names. The API layer (#719) imports this
# to validate ``POST /jobs/{name}/run`` before writing a queue row, so
# unknown names return 404 from the API rather than landing as a
# ``rejected`` row the operator must reconcile.
VALID_JOB_NAMES: Final[frozenset[str]] = frozenset(_INVOKERS.keys())

# #1472 PR-visibility — scheduled jobs are added with APScheduler id
# ``recurring:{job.name}`` (see ``JobRuntime.start``); the max-instances
# listener strips this prefix to recover the job_name for the skip row.
_RECURRING_JOB_ID_PREFIX: Final[str] = "recurring:"
# job_runs.error_msg reason for a fire suppressed by ``max_instances=1``. NOT
# 'wedged' — the event fires for ANY suppression (a legitimately slow-but-
# running job triggers it too), so the honest label is "an instance is already
# active"; the operator tells wedge from slow via the running row's age.
_MAX_INSTANCES_SKIP_REASON: Final[str] = "max_instances_active"

EXECUTION_LANE_SEC: Final[str] = "sec_rate"
EXECUTION_LANE_PAPER: Final[str] = "paper_lifecycle_reserved"
EXECUTION_LANE_QUOTE: Final[str] = "quote_observation_reserved"
EXECUTION_LANE_GENERAL: Final[str] = "general_non_sec"

#: Lane → how many job bodies may execute on it at once.  The connection budget in
#: ``app/db/pg_settings.py`` is computed from these same constants, so this mapping
#: is a re-expression of that budget and not a second opinion on it.
EXECUTION_LANE_PERMITS: Final[Mapping[str, int]] = {
    EXECUTION_LANE_SEC: SEC_LANE_MAX_CONCURRENCY,
    EXECUTION_LANE_GENERAL: JOBS_GENERAL_NON_SEC_MAX_CONCURRENCY,
    EXECUTION_LANE_PAPER: JOBS_PAPER_LIFECYCLE_MAX_CONCURRENCY,
    EXECUTION_LANE_QUOTE: JOBS_QUOTE_OBSERVATION_MAX_CONCURRENCY,
}

#: Lane → its execution semaphore.  ``execution_lane_for`` is the ONLY producer of
#: these keys, so the semaphore layer and the APScheduler-executor layer read one
#: predicate rather than two copies of it (#2985).
_EXECUTION_SLOTS_BY_LANE: Final[Mapping[str, threading.BoundedSemaphore]] = {
    lane: threading.BoundedSemaphore(permits) for lane, permits in EXECUTION_LANE_PERMITS.items()
}

_SEC_EXECUTION_SLOTS = _EXECUTION_SLOTS_BY_LANE[EXECUTION_LANE_SEC]
_GENERAL_NON_SEC_EXECUTION_SLOTS = _EXECUTION_SLOTS_BY_LANE[EXECUTION_LANE_GENERAL]
_PAPER_LIFECYCLE_EXECUTION_SLOTS = _EXECUTION_SLOTS_BY_LANE[EXECUTION_LANE_PAPER]
_QUOTE_OBSERVATION_EXECUTION_SLOTS = _EXECUTION_SLOTS_BY_LANE[EXECUTION_LANE_QUOTE]


@dataclass(frozen=True, slots=True)
class _ExecutionSlotWait:
    job_name: str
    lane: str
    waiting_since: datetime
    started_monotonic: float


_EXECUTION_SLOT_WAITS_LOCK = threading.Lock()
_EXECUTION_SLOT_WAITS: dict[int, _ExecutionSlotWait] = {}


class ExecutionSlotWaitView(TypedDict):
    job_name: str
    lane: str
    waiting_since: str
    wait_age_seconds: float


class ExecutionSlotWaitSnapshot(TypedDict):
    execution_slot_wait_count: int
    execution_slot_waits: list[ExecutionSlotWaitView]


def execution_slot_wait_snapshot() -> ExecutionSlotWaitSnapshot:
    """Return heartbeat-safe visibility for work waiting before ``job_runs``.

    Slot admission deliberately precedes every database connection, so a
    waiting fire cannot write a ``job_runs`` row without defeating the
    connection ceiling. The scheduler heartbeat publishes this process-local
    snapshot instead; logs also record the wait immediately and on admission.
    """
    observed_monotonic = time.monotonic()
    with _EXECUTION_SLOT_WAITS_LOCK:
        waits = tuple(_EXECUTION_SLOT_WAITS.values())
    payload: list[ExecutionSlotWaitView] = [
        {
            "job_name": wait.job_name,
            "lane": wait.lane,
            "waiting_since": wait.waiting_since.isoformat(),
            "wait_age_seconds": round(max(0.0, observed_monotonic - wait.started_monotonic), 3),
        }
        for wait in sorted(waits, key=lambda item: (item.waiting_since, item.job_name))
    ]
    return {
        "execution_slot_wait_count": len(payload),
        "execution_slot_waits": payload,
    }


#: Lanes whose MEMBERSHIP is a reviewed allow-list rather than a fallthrough.  A job
#: joining one of these takes a share of a single-permit reservation that exists for a
#: named freshness bound, so the assignment is a deliberate act (pinned by
#: ``test_reserved_lane_membership_is_an_explicit_allow_list``).  ``sec_rate`` and
#: ``general_non_sec`` are NOT here: they are where ``execution_lane_for`` sends
#: everything it does not recognise, so "membership" is not a scarce resource on them.
#:
#: ⚠ Distinct from ``_DISPATCH_POOL_LANES`` below since #3220.  The two used to be one
#: constant, which conflated "this lane's membership is reviewed" with "this lane has
#: its own thread pool" — and it was the SECOND property that every lane needed.
_RESTRICTED_LANES: Final[tuple[str, ...]] = (
    EXECUTION_LANE_PAPER,
    EXECUTION_LANE_QUOTE,
)

#: Lanes that get their own APScheduler executor (#2985, widened to every lane by
#: #3220).  A job parked on its lane's semaphore still OWNS the APScheduler worker
#: thread it was dispatched on, while holding no database connection at all — so a
#: shared pool is spent by whichever lane is jammed and every other lane's fires queue
#: behind it and are discarded as misfires.
#:
#: ⚠⚠ #2985 fixed this for two lanes and left ``general_non_sec`` (50 members) and
#: ``sec_rate`` (11 members) sharing the 10-thread ``default`` pool — 61 of 65 jobs on
#: ten threads.  The failure is in the daemon log verbatim, 2026-09-18 (BST stamps):
#:
#:     04:23:00,791 Job "orchestrator_full_sync" executed successfully
#:     04:23:00,792 Run time of job "monitor_positions" was missed by 0:08:00.792096
#:     04:23:00,795 Run time of job "sec_atom_fast_lane" was missed by 0:08:00.795448
#:     04:23:00,792 job 'orchestrator_high_frequency_sync' acquired general_non_sec
#:                  execution capacity after 1380.646s
#:
#: Four fires were declared missed in the same millisecond a ``default`` worker freed,
#: because they had been sitting in that pool's QUEUE.  ``sec_atom_fast_lane`` is on
#: ``sec_rate``, which had 4 free permits throughout: it lost its fire to a pool, not
#: to a semaphore.  ⚠ The identical lateness is what identifies the mechanism — a
#: semaphore releases one waiter at a time, a freed pool worker drains the queue at
#: once.  The ``job_runs`` timestamps alone do NOT show this (``_on_job_missed`` stamps
#: the row at ``scheduled_run_time``, so a shared timestamp only means a shared slot);
#: the log does, which is why it is quoted here rather than a query.
#:
#: Sized ``max(permits, members)`` — see ``build_scheduler_executors``.
_DISPATCH_POOL_LANES: Final[tuple[str, ...]] = tuple(EXECUTION_LANE_PERMITS)

#: APScheduler's own default when no executor is configured (3.11.2,
#: ``BaseScheduler._create_default_executor`` → ``ThreadPoolExecutor()``).  Named
#: here because #2985 now registers the executor map explicitly, so a size that
#: used to come from the library is now ours to state.  ⚠ Pinned to the library's
#: actual default by
#: ``test_default_pool_size_still_matches_apschedulers_own_default`` — an upstream
#: change must fail a test rather than silently re-size the pool.
#:
#: ⚠ Since #3220 no REGISTERED job resolves to ``default``: ``execution_lane_for`` is
#: total (its ``KeyError`` branch returns ``general_non_sec``), so every name reaches a
#: lane and every lane has a pool.  ``default`` is kept because APScheduler requires it
#: — ``BaseScheduler.add_job`` defaults ``executor='default'``, and the scheduler's own
#: internal submissions use it — not as a fallback for our routing.
_DEFAULT_EXECUTOR_MAX_WORKERS: Final[int] = 10

#: The producers whose freshness bounds gate a core submission, held off the general
#: lane so unrelated work cannot starve them.  ``decide_core_preflight`` refuses on
#: exactly three ages -- ``CORE_MAX_QUOTE_AGE_SECONDS`` (the two quote producers) and
#: ``CORE_MAX_HALT_FEED_AGE_SECONDS`` (the halt feed) -- so membership here is that
#: refusal surface, not a data-source family.
#:
#: ⚠ The lane's VALUE is still ``quote_observation_reserved``.  It is an in-process
#: semaphore key and an APScheduler executor alias, and renaming it would churn a
#: shared symbol for no behavioural gain; this frozenset carries the meaning instead.
#:
#: #3159 added ``strategy_halt_feed_refresh``, on the same argument #3118 made for
#: ``core_candidate_quote_refresh`` and the same measurement that motivated it.  It is
#: a 5-minutely producer whose own body takes 0.50 s on average (291 successes, 7 d)
#: and whose bound tolerates NO lost fire -- yet on the general lane it shared ONE
#: permit with 49 other jobs including ``sec_filing_documents_ingest`` (127 runs/7 d,
#: mean 346 s, max 1,989 s) and ``ownership_observations_backfill`` (4,181 s).  Because
#: ``_job_execution_slot``'s fallback acquire is an UNBOUNDED block that still owns the
#: fire's executor thread and its APScheduler instance slot, a parked fire suppressed
#: its own successors with ``max_instances_active``: 119 such skips in 7 days, 105 of
#: them (88%) spanned by a concurrent general-lane run, driving in-session gaps to
#: 1,572 s against a 450 s bound.  Reproduce both figures with::
#:
#:     scripts/measure_3159_halt_feed_lane.py
#:
#: ⚠ This does not make the wait impossible, it bounds it.  The lane's worst measured
#: occupant is ``quotes_refresh`` at 85 s (122 runs, 7 d), against 150 s of slack above
#: one cadence period (450 - 300).  ``test_the_quote_lane_cannot_starve_the_halt_feed``
#: pins that relationship so a slower lane member fails a test rather than silently
#: re-opening the halt gate.
_CORE_PREFLIGHT_FRESHNESS_PRODUCERS: Final[frozenset[str]] = frozenset(
    {JOB_QUOTES_REFRESH, JOB_CORE_CANDIDATE_QUOTE_REFRESH, JOB_STRATEGY_HALT_FEED_REFRESH}
)


def execution_lane_for(job_name: str) -> str:
    """Return the execution lane *job_name* runs on.

    Single source of truth for both admission layers: the connection-budget
    semaphore (``_job_execution_slot``) and the APScheduler executor a recurring
    fire is dispatched to (``_scheduler_executor_alias``).  Precedence is
    SEC-source first, then the paper reservation, then
    ``_CORE_PREFLIGHT_FRESHNESS_PRODUCERS``, then general.
    """
    try:
        source = source_for(job_name)
    except KeyError:
        # Preserve the runtime's existing registry-drift handling: the
        # bootstrap gate and later JobLock remain responsible for surfacing an
        # unknown name.  For connection budgeting, the conservative safe
        # classification is the smaller non-SEC allowance.
        source = None
    if source == "sec_rate":
        return EXECUTION_LANE_SEC
    if job_name == JOB_STRATEGY_PAPER_CYCLE:
        return EXECUTION_LANE_PAPER
    if job_name in (
        JOB_AI_TRIAL_DECISION_RUN,
        JOB_AI_TRIAL_EXECUTE,
        JOB_AI_TRIAL_FUND_DECISION_RUN,
        JOB_MOMENTUM_BOOK,
        JOB_RANKING_POT_EXECUTE,
    ):
        # #3471 — the AI trial's jobs are paper-lifecycle work and join its reserved lane
        # rather than taking one (zero connection headroom, see below). On the single general
        # permit the decision run's up-to-10-minute model call would park every other
        # non-SEC job each night. Here it delays at most three after-hours paper cycles, and
        # the execute job's few legs serialise with the cycle under the allocator lock anyway.
        return EXECUTION_LANE_PAPER
    if job_name in _CORE_PREFLIGHT_FRESHNESS_PRODUCERS:
        # #3118 — the five-minute core producer joins the quote lane rather than
        # taking one of its own.  Measured on dev 2026-09-16: the connection budget
        # has ZERO headroom (usable 27, demand 27), so a new lane would add
        # `1 permit x JOBS_NON_SEC_CONNECTIONS_PER_EXECUTION = 2` and fail boot with
        # `ConnectionBudgetExceeded` -- whose own message rejects raising
        # `max_connections` as a remediation.  Sharing the lane leaves PERMITS at 1,
        # so demand is unchanged and the two jobs serialise on the semaphore exactly
        # as they already do on the `etoro_quotes` source lock.  What it buys is the
        # DISPATCH thread: on the general lane a five-minute fire queues behind a
        # multi-hour backfill holding the single general permit and is discarded as a
        # misfire, which is the failure this job exists to prevent (Codex ckpt-2 P1).
        return EXECUTION_LANE_QUOTE
    return EXECUTION_LANE_GENERAL


def build_scheduler_executors() -> dict[str, APSchedulerThreadPoolExecutor]:
    """The recurring scheduler's executor map — one pool per lane (#2985, #3220).

    A job parked on its lane's semaphore still OWNS its APScheduler worker thread,
    so a lane that shares a pool loses its fires to whichever lane is jammed.  A
    pool smaller than the lane's permit count would become the tighter bound and
    re-create the starvation inside the lane.

    ⚠ Sized ``max(permits, members)`` since #3118, not ``permits``.  Permits bound
    how many bodies may RUN (and therefore the connection budget); members bound how
    many fires may be waiting to DISPATCH.  ``job_defaults['max_instances'] = 1``
    makes ``members`` an exact ceiling rather than an estimate: a job can have at
    most one fire in flight, so a lane can have at most ``members`` fires parked, and
    a pool of that size cannot be exhausted by its own membership.

    ⚠ Raising PERMITS instead would buy the same thread at the cost of a connection
    slot the dev profile does not have (measured 2026-09-16: usable 27, demand 27).
    Threads are the affordable half of the pair precisely because a parked fire holds
    NO database connection — ``_job_execution_slot`` admission precedes every
    connection this runtime opens.

    ⚠ Residual, stated rather than hidden (Codex ckpt-1 finding 6, reproduced):
    ``BaseExecutor._run_job_success`` decrements ``_instances`` BEFORE dispatching
    the job's events, and that dispatch runs on the worker thread.  So a worker can
    still be occupied by a finishing callback while a new fire for the same job is
    accepted and queued behind it.  ``members`` therefore bounds parked BODIES
    exactly and worker occupancy only approximately; a listener that blocked for
    longer than ``misfire_grace_time`` could still cost that one fire.  Not padded
    with a ``+1``, because the right size for that failure is not derivable and our
    listeners are bounded short writes.

    Exposed (not inlined) so the regression tests configure the SAME map production
    does rather than a copy of it.
    """
    executors: dict[str, APSchedulerThreadPoolExecutor] = {
        "default": APSchedulerThreadPoolExecutor(_DEFAULT_EXECUTOR_MAX_WORKERS),
    }
    for lane in _DISPATCH_POOL_LANES:
        executors[lane] = APSchedulerThreadPoolExecutor(max(EXECUTION_LANE_PERMITS[lane], lane_member_count(lane)))
    return executors


def lane_member_count(lane: str) -> int:
    """How many REGISTERED jobs dispatch on *lane*.

    Read off ``SCHEDULED_JOBS`` rather than maintained by hand: a lane's pool has
    to grow when a job joins it, and a hand-kept count is the thing that does not.
    Imported locally to keep ``app.jobs.runtime`` free of an import-time cycle with
    the scheduler module.
    """
    from app.workers.scheduler import SCHEDULED_JOBS

    return sum(1 for job in SCHEDULED_JOBS if execution_lane_for(job.name) == lane)


def _scheduler_executor_alias(job_name: str) -> str:
    """Return the APScheduler executor alias for *job_name*'s recurring fire.

    Every lane has its own pool since #3220, and ``execution_lane_for`` is total, so
    this never returns ``"default"`` for a name the runtime routes.  The conditional
    remains because ``_DISPATCH_POOL_LANES`` is derived from ``EXECUTION_LANE_PERMITS``
    and a future lane added to one and not the other must degrade to a real executor
    rather than raise at first fire — APScheduler resolves the alias when the fire is
    DUE, so an unregistered alias silently removes the job.
    """
    lane = execution_lane_for(job_name)
    return lane if lane in _DISPATCH_POOL_LANES else "default"


@contextmanager
def _job_execution_slot(job_name: str) -> Iterator[None]:
    """Bound every runtime entry path before it opens lock/body connections."""
    lane = execution_lane_for(job_name)
    slots = _EXECUTION_SLOTS_BY_LANE[lane]

    waited_seconds = 0.0
    acquired = slots.acquire(blocking=False)
    if not acquired:
        thread_id = threading.get_ident()
        wait = _ExecutionSlotWait(
            job_name=job_name,
            lane=lane,
            waiting_since=datetime.now(UTC),
            started_monotonic=time.monotonic(),
        )
        with _EXECUTION_SLOT_WAITS_LOCK:
            _EXECUTION_SLOT_WAITS[thread_id] = wait
        logger.warning("job %r waiting for %s execution capacity", job_name, lane)
        try:
            slots.acquire()
            acquired = True
        finally:
            with _EXECUTION_SLOT_WAITS_LOCK:
                _EXECUTION_SLOT_WAITS.pop(thread_id, None)
            waited_seconds = max(0.0, time.monotonic() - wait.started_monotonic)
        logger.info(
            "job %r acquired %s execution capacity after %.3fs",
            job_name,
            lane,
            waited_seconds,
        )
    # #3159 clause 2 — publish the wait for the prelude's ``job_runs`` INSERT.
    #
    # The reset is what makes ``None`` mean "no slot is held". APScheduler's
    # ThreadPoolExecutor reuses worker threads and a ContextVar's value lives in
    # the thread's top-level context, so without the reset every read taken on
    # that thread AFTER this fire returns the previous fire's figure — and the
    # column's NULL, which reports its own coverage, would be unreachable for any
    # reader outside a slot. Pinned by
    # ``test_an_immediate_admission_publishes_a_zero_wait_not_none``.
    #
    # ⚠ It is NOT what stops one fire's wait being attributed to the next fire on
    # the same thread: the ``set`` below is unconditional, so a later slot entry
    # always overwrites. Revert-probed — deleting the reset fails the assertion
    # above and does NOT fail the leak test, which the first version of this
    # comment claimed it would.
    #
    # Token-based reset (rather than ``set(None)``) matches the idiom
    # ``_run_scheduled_body`` already uses for ``_params_snapshot_var`` and keeps
    # a nested slot entry from clearing its caller's value.
    #
    # ⚠⚠ The OWNER's name travels with the figure (#3189 finding 13). A slot can
    # enclose another job's ``job_runs`` write: the sync orchestrators hold their
    # slot and dispatch LAYER jobs that write their own rows through
    # ``_tracked_job`` -> ``record_job_start``. A bare float would attribute the
    # orchestrator's admission to every layer beneath it, and
    # ``docs/proposals/infra/2026-09-18-durable-execution-slot-wait.md`` settled
    # the opposite: *"The layer's NULL is correct: it holds no slot of its own."*
    # Readers name the job they are writing for, so that attribution is not
    # expressible rather than merely discouraged.
    wait_token = _execution_slot_wait_seconds.set((job_name, waited_seconds))
    try:
        yield
    finally:
        _execution_slot_wait_seconds.reset(wait_token)
        if acquired:
            slots.release()


# ---------------------------------------------------------------------------
# Lane-busy retry (#1538)
# ---------------------------------------------------------------------------
#
# ``JobLock`` is ONE advisory lock per lane (``source``), shared by every job on
# that lane. The acquire is non-blocking, so a scheduled fire that loses the
# race to a DIFFERENT job on the same lane raised ``JobAlreadyRunning`` and
# skipped its WHOLE cadence period — e.g. an hourly producer firing at :00 lost
# to ``sec_atom_fast_lane`` (every 5 min) and read red "schedule missed" with a
# successful-looking last run, even though nothing was actually wrong. Per-job
# lane extraction (#1534) fixed that one job at a time; this fixes the mechanism
# for every lane: retry the ACQUIRE a few times so the loser re-acquires once
# the peer (typically <1s) releases, and runs the same period.
_LANE_BUSY_RETRY_BACKOFF: Final[tuple[float, ...]] = (0.25, 0.5, 1.0)  # 3 retries, ~1.75s max
# Cap concurrent retry-sleepers so the bounded waits can never drain the
# APScheduler worker pool (executor size 10, misfire_grace_time=1). When all
# slots are taken a colliding fire skips immediately — exactly the pre-#1538
# behaviour, never worse.
_MAX_CONCURRENT_LANE_WAITERS: Final[int] = 3
_LANE_WAIT_SLOTS: Final[threading.BoundedSemaphore] = threading.BoundedSemaphore(_MAX_CONCURRENT_LANE_WAITERS)

# Acquire-backoff by cadence. The default ~1.75s window suits FREQUENT jobs: a
# 5-min job that loses the lane race just runs next cadence (5 min later), no
# harm. It is WRONG for a DAILY (or coarser) job — skipping "next cadence" means
# skipping a whole DAY+ (settled-decisions: "lost-forever reconcile"). Daily
# jobs co-fire with ``orchestrator_high_frequency_sync`` (every 5 min) on the
# shared sync gate; high-freq holds it ~2-5s, so the ~1.75s window expires first
# and the daily fire skips. ``orchestrator_full_sync`` was starved 7/7 days
# (#1707); ``raw_data_retention_sweep`` (02:00) + ``fundamentals_sync`` (02:30)
# were then starved 2+ days because #1707 hardcoded ONLY full_sync into the
# override (#1710). A daily job can afford to WAIT out the brief high-freq run
# (running ~10s late once a day is irrelevant), so give EVERY daily-or-coarser
# job a longer, "patient" window that outlasts high-freq's hold. Derived from
# the registered cadence (not a hand-maintained name list) so a newly-added
# daily job is protected automatically and the set can't silently drift from the
# schedule. Bounded by ``_MAX_CONCURRENT_LANE_WAITERS`` exactly like the default,
# so it can never drain the scheduler pool. General rule: acquire patience scales
# with cadence — frequent jobs skip cheaply, daily+ jobs wait.
_LANE_BACKOFF_DAILY_PATIENT: Final[tuple[float, ...]] = (0.5, 1.0, 2.0, 4.0, 4.0)  # ~11.5s

# Cadence kinds whose missed "next cadence" loses a long window → patient wait.
# Frequent kinds (every_n_minutes, hourly) skip cheaply and keep the default.
_PATIENT_BACKOFF_CADENCE_KINDS: Final[frozenset[CadenceKind]] = frozenset({"daily", "weekly", "monthly", "yearly"})


def _lane_backoff_for(job_name: str) -> tuple[float, ...]:
    """Acquire-retry backoff for *job_name*'s scheduled fire (#1538/#1707/#1710).

    Patience scales with cadence: a daily-or-coarser job waits out a brief
    lane-holder (its missed window is lost for a day+); a frequent job skips
    cheaply. Derived from the registered cadence so the protected set can never
    drift from the schedule. Unknown names (no ``SCHEDULED_JOBS`` row) fall back
    to the cheap default — they are not grid-aligned daily fires.
    """
    job = _scheduler._JOBS_BY_NAME.get(job_name)
    if job is not None and job.cadence.kind in _PATIENT_BACKOFF_CADENCE_KINDS:
        return _LANE_BACKOFF_DAILY_PATIENT
    return _LANE_BUSY_RETRY_BACKOFF


#: Lower bound, in seconds, on the gap between two consecutive fires of each
#: cadence kind. A LOWER BOUND is deliberate and sufficient: the only consumer
#: compares it ``> _RETRY_BASE_SECONDS``, so understating a gap can only make
#: the re-arm guard stricter, never looser. ``monthly`` uses 28 days because
#: ``Cadence.monthly`` caps ``day`` at 28; ``yearly`` uses 365.
_CADENCE_MIN_GAP_SECONDS: Final[dict[CadenceKind, int]] = {
    "hourly": 3_600,
    "daily": 86_400,
    "weekly": 7 * 86_400,
    "monthly": 28 * 86_400,
    "yearly": 365 * 86_400,
}

#: The cadence kinds whose gap above is EXACT rather than a lower bound — i.e. a
#: true period, so ``lateness % gap`` is meaningful.  The scheduler runs in UTC,
#: where a day and a week are constant; ``monthly`` and ``yearly`` are NOT, and
#: their entries above understate a real 29-31 day month or a leap year.
#:
#: ⚠⚠ The distinction exists because a lower bound survives SUBTRACTION and does
#: NOT survive MODULO. ``G_min - lateness`` understates the remaining gap, which
#: is the safe direction the constant's own comment relies on. ``lateness %
#: G_min`` lands anywhere inside the real period, so it can OVERstate the
#: remaining gap and arm a retry that the next natural fire beats — measured by
#: Codex ckpt-3 on a monthly cadence: real next fire 100 s away, the guard armed
#: for 300 s. Latent today (both opted-in jobs are hourly/daily) and fixed here
#: rather than left for whoever opts a monthly job in.
_EXACTLY_PERIODIC_CADENCE_KINDS: Final[frozenset[CadenceKind]] = frozenset(
    {"every_n_minutes", "hourly", "daily", "weekly"}
)

#: The complement, stated rather than implied — every kind whose gap constant is
#: a LOWER BOUND and which therefore must not be used as a modulus.
_LOWER_BOUND_CADENCE_KINDS: Final[frozenset[CadenceKind]] = frozenset({"monthly", "yearly"})

# ⚠ Import-time completeness check (review NITPICK on PR #3219). Without it a new
# ``CadenceKind`` added in ``scheduler.py`` would fall silently into the
# subtraction branch. That branch is the SAFE one, which is exactly why the drift
# would go unnoticed — a new calendar kind would be handled correctly by accident
# while a new EXACTLY-PERIODIC kind would be handled conservatively and quietly
# refuse arms it should allow. Classifying is a deliberate act, so an unclassified
# kind fails at import rather than at a test someone might not run.
assert _EXACTLY_PERIODIC_CADENCE_KINDS | _LOWER_BOUND_CADENCE_KINDS == set(get_args(CadenceKind)), (
    "every CadenceKind must be classified as exactly-periodic or lower-bound: "
    f"unclassified={set(get_args(CadenceKind)) - _EXACTLY_PERIODIC_CADENCE_KINDS - _LOWER_BOUND_CADENCE_KINDS}"
)


def min_cadence_gap_seconds(cadence: Cadence) -> int:
    """Lower bound on the seconds between two consecutive fires of *cadence*.

    ``every_n_minutes`` is computed from its own interval; every other kind is
    a constant. Pure — no registry, no clock, no DB.
    """
    if cadence.kind == "every_n_minutes":
        return cadence.interval_minutes * 60
    return _CADENCE_MIN_GAP_SECONDS[cadence.kind]


def lost_fire_rearm_delay_seconds(job: ScheduledJob | None, *, lateness_seconds: float = 0.0) -> int | None:
    """Delay before re-firing *job* after it LOST a fire, or ``None``.

    ``None`` means "do not arm", and it is the answer for every job that has
    not explicitly opted in. Two conditions, both required:

    1. ``job.rearm_on_lost_fire`` — the per-job assertion that this body is
       idempotent, side-effect-bounded and indifferent to its own fire time.
       ⚠ This is the load-bearing one and it is NOT derivable from cadence:
       ``execute_approved_orders`` is a daily job whose contract is that
       execution happens at its scheduled time and never as a catch-up. The
       registry field's docstring carries the full argument.
    2. The job's own next fire is further away than the first retry would be.
       Below that the natural fire always wins, so arming could only add load.

    ⚠ Condition 2 is NOMINAL, not a recovery-latency guarantee.
    ``jobs_retry_sweeper`` is itself a scheduled job, so real dispatch is later
    than ``next_retry_at`` — by its own cadence, plus any admission delay. This
    is a cheap dominance check that rejects a pointless arm; nothing here
    bounds how late the re-fire actually lands.

    ``lateness_seconds`` is how long after its scheduled slot the lost fire was
    OBSERVED, and it exists because the two callers differ (#2603):

    * a ``lane_busy`` skip is recorded at about its own fire time, so 0 is the
      truth and condition 2 reads the plain cadence gap;
    * a ``misfire`` can be recorded HOURS after the slot it represents — the
      whole reason it misfired is that the APScheduler pool was saturated (max
      observed on dev: 10,946.3 s). By then intermediate slots have gone by.

    ⚠⚠ For an exactly-periodic cadence the debit is MODULO, not subtraction,
    and that is not a detail. Plain subtraction measures distance from a slot
    the scheduler has already abandoned: at 10,946.3 s late on an hourly job it
    yields -7,346.3 s and refuses to arm, while the next real fire is 3,453.7 s
    away and arming is correct. The remaining gap is periodic in the cadence::

        remaining = gap - (lateness % gap)

    ⚠⚠ ``monthly`` and ``yearly`` are NOT exactly periodic — their entries in
    ``_CADENCE_MIN_GAP_SECONDS`` are lower bounds, and a modulo over a lower
    bound can OVERSTATE the remaining gap (Codex ckpt-3, on a monthly cadence:
    real next fire 100 s away, a modulo guard arming for 300 s). For those kinds
    the debit falls back to clamped SUBTRACTION, which understates the remaining
    gap and is therefore safe in the direction the constant's own comment
    relies on::

        remaining = max(0, gap_lower_bound - lateness)

    ⚠ ``lateness_seconds=0`` gives ``0 % gap == 0`` under either branch and
    therefore ``remaining == gap``, so the lane-busy caller's answers are
    byte-identical to the pre-#2603 ones. That identity is what makes widening
    this function in place safe rather than forking it.

    ⚠ This NARROWS a collision window, it does not close one. Near the boundary
    the test still passes with little room — an hourly ``:20`` slot observed
    3,299 s late leaves 301 s, so the retry falls due at ``:19:59`` and the
    5-minute sweeper can reach it alongside the successor fire. The source lane
    serialises the two bodies; it does not prevent two sequential runs.
    """
    if job is None or not job.rearm_on_lost_fire:
        return None
    gap = min_cadence_gap_seconds(job.cadence)
    if gap <= RETRY_BASE_SECONDS:
        return None
    late = max(0.0, lateness_seconds)
    if job.cadence.kind in _EXACTLY_PERIODIC_CADENCE_KINDS:
        remaining = gap - (late % gap)
    else:
        remaining = max(0.0, gap - late)
    if remaining <= RETRY_BASE_SECONDS:
        return None
    return RETRY_BASE_SECONDS


#: The scheduler-wide ``misfire_grace_time``, named so the late-admission check and
#: ``job_defaults`` cannot drift apart.  ⚠ ``1`` is the smallest positive integer
#: APScheduler accepts (``0`` raises ``TypeError``); see ``JobRuntime.__init__`` for
#: why the default is right for frequent jobs and lossy for daily ones.
SCHEDULER_DEFAULT_MISFIRE_GRACE_SECONDS: Final[int] = 1


def _grace_for(job: ScheduledJob | None) -> int:
    """``effective_misfire_grace_seconds`` for a job already in hand.

    Split out so ``late_admission_seconds`` does not repeat the registry lookup it
    has already done (review NITPICK on PR #3221).  ``None`` is the unknown-name
    case and gets the default — an unregistered name is not a scheduled fire and
    cannot have overridden it.
    """
    if job is not None and job.misfire_grace_seconds is not None:
        return job.misfire_grace_seconds
    return SCHEDULER_DEFAULT_MISFIRE_GRACE_SECONDS


def effective_misfire_grace_seconds(job_name: str) -> int:
    """The grace APScheduler actually applied to *job_name*'s dispatch.

    ``ScheduledJob.misfire_grace_seconds`` when the job set one, else the
    scheduler-wide default.  Kept name-keyed because its other callers — the
    refusal's own log line and the tests — hold a name and not a job.
    """
    return _grace_for(_scheduler._JOBS_BY_NAME.get(job_name))


def previous_scheduled_run(cadence: Cadence, at: datetime) -> datetime | None:
    """The most recent slot of *cadence* at or before *at*, or ``None``.

    Derived from ``compute_next_run`` rather than a second implementation of the
    calendar: for an EXACTLY-periodic cadence the slots are ``gap`` apart, so the
    first slot strictly after ``at - gap`` is the last slot at or before ``at``.

    ``None`` for ``monthly`` / ``yearly``, whose ``_CADENCE_MIN_GAP_SECONDS`` entry
    is a lower bound — stepping back by 28 days does not land in the previous
    period, so the same trick would return the wrong slot rather than no slot.
    The caller degrades to the wait-only bound, which is never LOOSER than the
    behaviour before this function existed.
    """
    if cadence.kind not in _EXACTLY_PERIODIC_CADENCE_KINDS:
        return None
    return compute_next_run(cadence, at - timedelta(seconds=min_cadence_gap_seconds(cadence)))


def late_admission_seconds(job_name: str, *, now: datetime | None = None) -> float | None:
    """How late *job_name*'s fire is, if that is too late to run it (#3220).

    ``None`` means "run it" and is the answer for every job that has not set
    ``refuse_late_admission``.  Three conditions, all required:

    1. the job is registered and declares ``refuse_late_admission`` — the same
       opt-in predicate as ``misfire_grace_seconds`` and ``rearm_on_lost_fire``,
       stated from the other side: this body's lateness is a defect, not a
       recovery;
    2. the call is inside ``_job_execution_slot`` for THIS job.  ``None`` from
       ``current_execution_slot_wait_seconds`` means no slot of its own (a direct
       or bootstrap invocation, or another job's enclosing slot), and refusing on
       an unknown wait would refuse the fires we know least about;
    3. the lateness exceeds the grace APScheduler already applied.

    ⚠⚠ Lateness is measured from the fire's own SLOT, not from the wait — the two
    sources COMPOSE and bounding them separately does not bound the sum (Codex
    ckpt-2 round 3).  ``portfolio_eod_snapshot`` is the worked case: a 22:30 fire
    dispatched at 02:20 is inside its 4 h grace, and a further 20-minute wait is
    also inside it, yet admission at 02:40 is past the 02:30 ceiling that grace
    exists to express.

    ⚠ ``max(wait, now - slot)`` rather than ``now - slot`` alone, because a fire
    admitted more than one full period late would find ``previous_scheduled_run``
    returning a NEWER slot and read as barely late.  The wait cannot be
    understated that way, so the maximum is monotone in both and closes the
    wraparound.  It is also what makes the ``monthly``/``yearly`` degradation safe.

    ⚠ The bound is the job's OWN grace, not a new constant, and the comparison is
    strictly greater-than — a fire admitted on time into a free slot can never be
    refused however small the grace.
    """
    job = _scheduler._JOBS_BY_NAME.get(job_name)
    if job is None or not job.refuse_late_admission:
        return None
    waited = current_execution_slot_wait_seconds(job_name)
    if waited is None:
        return None
    observed_at = now if now is not None else datetime.now(UTC)
    slot = previous_scheduled_run(job.cadence, observed_at)
    late = waited if slot is None else max(waited, (observed_at - slot).total_seconds())
    if late <= _grace_for(job):
        return None
    return late


def _record_lane_busy_skip(
    database_url: str,
    job_name: str,
    detail: str,
    params: Mapping[str, Any] | None,
) -> None:
    """Best-effort ``status='skipped'`` job_runs row for a lane-busy skip (#2052).

    Pre-#2052 both lane-busy exits in ``_fire_scheduled_with_lane_retry`` were
    log-only — the ONLY silent skips on the scheduled-fire path (param/gate/
    prereq blocks all write rows). ``thesis_dq_audit`` starved every night with
    zero trace (#1707 class made worse by an unbounded db-lane holder). The
    reason carries the machine-checkable ``LANE_BUSY_SKIP_PREFIX`` so the
    Processes adapter can EXCLUDE these rows from the ``expected_fire_at``
    anchor — a lane-busy skip is "work was due, couldn't start", and must not
    reset the schedule-missed clock the way a benign prereq skip does.

    Never raises: a telemetry write must not replace the skip's normal return
    path (same posture as ``_wrap_invoker``'s param-validation skip writer).
    Written only when the body never ran — outside any ``_tracked_job``
    (prevention-log L848).

    #2603 — for a job that opted into ``rearm_on_lost_fire``, the skip row is
    also STAMPED with ``next_retry_at`` so the existing ``jobs_retry_sweeper``
    re-dispatches the lost fire. See ``lost_fire_rearm_delay_seconds`` for who
    qualifies and why it is not derivable from cadence.

    ⚠ Arming is BEST-EFFORT, not durable, and the ordering makes that visible:
    ``record_job_skip`` commits its INSERT before this function can stamp the
    row, so a crash in between leaves an unarmed skip — which is the pre-#2603
    behaviour and therefore a safe floor, not a new failure mode. The stamp
    shares this function's existing ``except`` for the same reason the INSERT
    does: this runs outside ``_tracked_job`` while a lane-waiter slot is held,
    and a recovery nicety must never raise into the scheduler or cost the
    skip's own telemetry.
    """
    try:
        with psycopg.connect(database_url, autocommit=True) as conn:
            run_id = record_job_skip(
                conn,
                job_name,
                LANE_BUSY_SKIP_PREFIX + detail,
                params_snapshot=dict(params) if params is not None else None,
            )
            # ``lateness_seconds`` defaults to 0 and that is the literal truth
            # here: this runs on the fire's own thread, moments after the lane
            # refused it. The misfire caller is the one that must pass a value.
            delay = lost_fire_rearm_delay_seconds(_scheduler._JOBS_BY_NAME.get(job_name))
            if delay is not None:
                # ``attempt = 1`` is the literal truth for this row and not a
                # placeholder: ``attempt`` means "position in the consecutive-
                # failure streak", ``record_job_skip`` has just created the
                # FIRST row for this lost fire, and a skip breaks a streak
                # rather than continuing one. It is written rather than left to
                # the column default so the row is explicit about which fire it
                # represents. ⚠ It is NOT a dispatch counter — the re-dispatch
                # cap counts ``decision_audit`` rows instead
                # (``job_retry._dispatch_count``), precisely so this operator-
                # visible value is never overwritten.
                conn.execute(
                    """
                    UPDATE job_runs
                       SET next_retry_at = %(now)s + make_interval(secs => %(delay)s),
                           attempt = 1
                     WHERE run_id = %(id)s
                    """,
                    {"now": datetime.now(UTC), "delay": delay, "id": run_id},
                )
                logger.info(
                    "scheduled fire of %r re-armed: retry in %ss (run %s)",
                    job_name,
                    delay,
                    run_id,
                )
    except Exception:
        logger.exception("failed to record lane-busy skip for %r", job_name)


def _fire_scheduled_with_lane_retry(
    database_url: str,
    job_name: str,
    run: Callable[[], None],
    *,
    backoff: tuple[float, ...] = _LANE_BUSY_RETRY_BACKOFF,
    sleep: Callable[[float], None] = time.sleep,
    params: Mapping[str, Any] | None = None,
) -> None:
    """Run a scheduled fire under its source-level ``JobLock``, retrying ONLY a
    failed lock ACQUIRE on lane contention (#1538).

    On lane-busy the fire re-tries the acquire a few times (``backoff``) so it
    can run the same cadence period instead of skipping until next cadence.

    Invariants:
      * Retries ONLY the acquire. ``JobAlreadyRunning`` raised by
        ``JobLock.__enter__`` (acquire) is retried; the same exception raised
        from inside ``run`` (the body) is RE-RAISED, never replayed — the body
        may have partially executed. The ``acquired`` flag distinguishes them.
      * A module-level ``BoundedSemaphore`` caps concurrent waiters; with no
        free slot the fire skips immediately (== pre-#1538 behaviour), so retry
        sleeps cannot starve the scheduler pool.
      * Worst case (lane held longer than the retry window, or no slot free) is
        the old skip exactly — no new failure mode.

    Returns normally on a lane-contention skip — after logging AND a
    best-effort ``lane_busy`` skip row (#2052; both skip exits were previously
    the only silent skips on the scheduled path). Propagates
    ``JobAlreadyRunning`` ONLY when ``run`` itself raised it (body-origin), plus
    any exception ``run`` raises — the caller's existing handlers own those.
    ``params`` is only used for the skip row's ``params_snapshot``.
    """
    slot_held = False
    try:
        for attempt in range(len(backoff) + 1):
            acquired = False
            try:
                with JobLock(database_url, job_name):
                    acquired = True
                    run()
                return  # ran this period
            except JobAlreadyRunning:
                if acquired:
                    # Raised from the body, not the acquire — not a lane skip.
                    raise
                if attempt == 0:
                    if not _LANE_WAIT_SLOTS.acquire(blocking=False):
                        detail = (
                            f"lane is busy and all {_MAX_CONCURRENT_LANE_WAITERS} "
                            "lane-retry slots are in use; will fire next cadence"
                        )
                        logger.info("scheduled fire of %r skipped: %s", job_name, detail)
                        _record_lane_busy_skip(database_url, job_name, detail, params)
                        return
                    slot_held = True
                if attempt < len(backoff):
                    sleep(backoff[attempt])
                    continue
                detail = f"lane stayed busy through the ~{sum(backoff):.2f}s retry window; will fire next cadence"
                logger.info("scheduled fire of %r skipped: %s", job_name, detail)
                _record_lane_busy_skip(database_url, job_name, detail, params)
                return
    finally:
        if slot_held:
            _LANE_WAIT_SLOTS.release()


# ---------------------------------------------------------------------------
# Tracked-job prelude (#1071 — admin control hub PR3)
# ---------------------------------------------------------------------------
#
# Spec: docs/superpowers/specs/2026-05-08-admin-control-hub-rewrite.md
#       §Full-wash execution fence + §Scheduled run interaction.
#
# Every entry path that opens a ``job_runs`` row (scheduled fire via
# ``_wrap_invoker``, manual trigger via ``_run_manual``) routes through
# ``run_with_prelude`` first. The prelude opens ONE transaction that:
#
#   1. acquires ``pg_advisory_xact_lock(hashtext(process_id)::bigint)``
#      — same key as the full-wash trigger, so the fence-check + active
#      marker publish happens atomically against any concurrent path,
#   2. checks the durable full-wash fence on
#      ``pending_job_requests`` (sql/138 partial UNIQUE),
#   3. writes the ``job_runs`` INSERT — either ``status='running'`` (no
#      fence held) or ``status='skipped'`` with
#      ``error_msg='full-wash in progress for this process'`` (fence
#      held). R5-W1: the skip row is COMMITTED, not rolled back, so the
#      audit trail survives.
#
# The pre-allocated ``run_id`` is stashed in a ``ContextVar`` so the
# inner ``_tracked_job`` (in ``app/workers/scheduler.py``) reuses it
# rather than opening a second ``job_runs`` row. This is R5-W2 — one
# writer per run, no double-write between the prelude tx and the
# tracker tx.
#
# Direct invocation of ``_tracked_job`` outside of the prelude
# wrappers (legacy / tests) still works — the tracker falls back to the
# pre-#1071 ``record_job_start`` path when the ContextVar is unset.

_FENCE_HELD_ERROR_MSG = "full-wash in progress for this process"


# Jobs whose invokers do NOT use ``_tracked_job`` and therefore must not
# go through the lock+fence prelude (Codex round 2). The prelude opens a
# ``job_runs`` row that the invoker never finalises — orphan-row source.
# These jobs own their own canonical state machine outside ``job_runs``:
#
# * ``bootstrap_orchestrator`` writes ``bootstrap_state`` + ``bootstrap_runs``
#   directly. The bootstrap fence is ``bootstrap_state.status='running'``,
#   not the ``pending_job_requests`` partial UNIQUE — the trigger handler's
#   atomic lock+precondition+INSERT is what enforces "no two bootstrap
#   triggers in flight"; the worker prelude has nothing to add.
#
# Opting out keeps the runtime honest: the queue-row fence semantics still
# enforce against scheduled-job mechanisms (where ``process_id`` ==
# ``job_name``), and bootstrap stays governed by its own state machine.

_PRELUDE_OPT_OUT_JOBS: frozenset[str] = frozenset(
    {
        _bootstrap_orchestrator.JOB_BOOTSTRAP_ORCHESTRATOR,
        # #1078 — admin control hub PR6. Orchestrator full / HF sync
        # write ``sync_runs``, not ``job_runs``. Routing them through
        # the runtime prelude would orphan a ``job_runs`` row with no
        # finaliser (the orchestrator's invoker never writes job_runs).
        # The fence-check + advisory lock for orchestrator runs lives
        # in ``_start_sync_run`` (spec §"sync_runs analogue") so the
        # fence covers both code paths without double-write.
        JOB_ORCHESTRATOR_FULL_SYNC,
        JOB_ORCHESTRATOR_HIGH_FREQUENCY_SYNC,
    }
)


# #1472 PR4a-bis — scoped statement_timeout for the scheduled-fire
# bootstrap-gate + prerequisite checks. These are fast singleton-row /
# existence reads; the bound is generous (won't false-kill under load)
# yet caps a pathological hang on the shared check connection. It is
# applied per-connection via ``SET statement_timeout`` and reset on
# return (see ``JobRuntime._scheduled_fire_check_connection``) — NEVER a
# process-global ``PGOPTIONS``, which would also kill legitimate long ETL
# (bulk SEC downloads run minutes, large MERGEs, multi-minute bootstrap
# stages). See docs/proposals/infra/2026-06-04-db-connection-discipline.md
# GAP-A/GAP-B.
_SCHEDULED_FIRE_CHECK_STATEMENT_TIMEOUT_MS: Final[int] = 15_000


# Carries the prelude-allocated run_id into ``_tracked_job``. Module-
# scoped ContextVar so async refactors stay safe; under the current
# synchronous BackgroundScheduler / ThreadPoolExecutor model each worker
# thread runs one invoker at a time and the var lives only for the
# duration of that invoker call.
_prelude_run_id: contextvars.ContextVar[int | None] = contextvars.ContextVar("_prelude_run_id", default=None)


# #1064 PR1b-2 — carries the validated params snapshot into ``_tracked_job``
# for the prelude-fallback path (``record_job_start``). The prelude itself
# writes the snapshot inline in its ``INSERT INTO job_runs``; this var
# covers invokers that bypass the prelude (bootstrap stage invokers,
# direct test invocations) so their ``record_job_start`` call can persist
# the same snapshot.
_params_snapshot_var: contextvars.ContextVar[Mapping[str, Any] | None] = contextvars.ContextVar(
    "_params_snapshot_var", default=None
)


# #1078 — admin control hub PR6. Plumbs the listener-decoded
# ``(linked_request_id, mode)`` into prelude-opt-out invokers. The
# orchestrator's wrapper (``orchestrator_full_sync()``) consumes this
# and passes through to ``run_sync(linked_request_id=..., request_mode=...)``
# so ``_start_sync_run`` can bypass its own fence when the run IS the
# fence holder. Scheduled-fire path leaves the var unset → wrappers
# get ``(None, None)`` and ``run_sync`` defaults apply.
_invoker_request_context: contextvars.ContextVar[tuple[int | None, str | None]] = contextvars.ContextVar(
    "_invoker_request_context", default=(None, None)
)


# #3159 clause 2 — carries the execution-slot wait into the prelude's
# ``INSERT INTO job_runs``. ``_job_execution_slot`` is the outermost boundary of
# every runtime entry path, so the wait happens BEFORE any connection exists and
# cannot write itself down: you cannot open a connection to record that you are
# waiting for permission to open a connection. Set for the duration of the slot
# and reset with its token on exit.
#: ``(owning job_name, seconds waited)`` for the innermost slot currently held,
#: or ``None``. The NAME is half the value — see ``_job_execution_slot``.
_execution_slot_wait_seconds: contextvars.ContextVar[tuple[str, float] | None] = contextvars.ContextVar(
    "_execution_slot_wait_seconds", default=None
)


def consume_prelude_run_id() -> int | None:
    """Pop the prelude-allocated ``job_runs.run_id`` for this invoker.

    ``_tracked_job`` calls this on entry. Returns the pre-allocated id
    (and clears it so a nested ``_tracked_job`` does not reuse), or
    ``None`` when the invoker was started outside the prelude wrappers
    (legacy direct call / tests). The ``None`` case falls back to the
    pre-#1071 ``record_job_start`` path inside ``_tracked_job``.
    """
    run_id = _prelude_run_id.get()
    if run_id is not None:
        _prelude_run_id.set(None)
    return run_id


def consume_params_snapshot() -> Mapping[str, Any] | None:
    """Pop the validated params snapshot for the current invoker call.

    Issue #1064 PR1b-2 — admin control hub job-registry refactor.

    ``_tracked_job`` calls this on entry from the prelude-fallback
    path so ``record_job_start`` can persist the snapshot alongside
    the new ``job_runs`` row. Returns ``None`` when the invoker was
    started outside the runtime wrappers (direct test invocation)
    — the column default ``'{}'`` then applies.

    Idempotent: clears the contextvar after read so a nested
    ``_tracked_job`` cannot reuse the same snapshot.
    """
    snapshot = _params_snapshot_var.get()
    if snapshot is not None:
        _params_snapshot_var.set(None)
    return snapshot


def current_execution_slot_wait_seconds(job_name: str) -> float | None:
    """How long ``job_name``'s own fire waited for its execution slot, or ``None``.

    Issue #3159 clause 2.  ``None`` means this call is NOT inside
    ``_job_execution_slot`` — a direct or bootstrap invocation.  ``0.0`` means a
    slot was held and admission was immediate; the two are different facts and
    the column keeps them apart.

    ⚠⚠ #3189 finding 13 made that contract TRUE. It previously also listed "the
    three ``_PRELUDE_OPT_OUT_JOBS``" and "a ``record_job_skip`` written outside
    the prelude" as ``None`` cases — but those fires DO hold a slot (the slot is
    the outermost boundary; gate and prerequisite checks run inside it), so the
    column was reading NULL for waits that had actually been incurred and the
    telemetry was biased toward fires that ran. ``record_job_start`` and
    ``record_job_skip`` now both persist it, so ``None`` again means what it
    says.

    ⚠⚠ ``job_name`` is REQUIRED, and it is the guard rather than a convenience
    (#3189 finding 13). A slot can enclose ANOTHER job's ``job_runs`` write — the
    sync orchestrators hold theirs and dispatch layer jobs that write their own
    rows — and reading the ambient figure would stamp the orchestrator's
    admission onto every layer. The proposal doc settles it: *"The layer's NULL
    is correct: it holds no slot of its own."* A mismatch returns ``None``.

    ⚠ Deliberately NOT a ``consume_*`` popper like its three neighbours above.
    The value's lifetime is the slot's — ``_job_execution_slot`` sets it and
    resets its token — so a reader that cleared it would silently zero any
    second reader added later, and would defeat the reset token's own purpose.
    """
    held = _execution_slot_wait_seconds.get()
    if held is None or held[0] != job_name:
        return None
    return held[1]


def consume_invoker_request_context() -> tuple[int | None, str | None]:
    """Pop the listener-dispatched ``(linked_request_id, mode)`` context.

    Issue #1078 (umbrella #1064) — admin control hub PR6.

    Prelude-opt-out invokers (orchestrator full / HF sync) call this on
    entry to plumb the listener-decoded request context into their own
    fence-handling code (e.g. ``run_sync(linked_request_id=...,
    request_mode=...)``). Scheduled fires + legacy direct calls return
    ``(None, None)``; orchestrator's defaults then apply.

    Idempotent — clears the contextvar after read so a nested invoker
    cannot reuse the same context.
    """
    ctx = _invoker_request_context.get()
    if ctx != (None, None):
        _invoker_request_context.set((None, None))
    return ctx


class _ProcessStoppingAbort(Exception):
    """Internal: unwind the prelude transaction when the process is stopping.

    Raised INSIDE ``conn.transaction()`` on purpose — that rolls the
    ``job_runs`` INSERT back, so a fire abandoned at shutdown leaves nothing
    for the next boot's orphan reaper to find. Never escapes ``_run_prelude``.
    """


def _run_prelude(
    database_url: str,
    job_name: str,
    *,
    bypass_fence_check: bool = False,
    linked_request_id: int | None = None,
    params_snapshot: Mapping[str, Any] | None = None,
    abort_if_stopping: bool = False,
) -> int | None:
    """One-tx prelude: acquire lock, check fence, write job_runs INSERT.

    Returns the ``run_id`` of the newly opened ``job_runs`` row when no
    fence is held (or ``bypass_fence_check`` is True). Returns ``None``
    when the fence rejects the run — the caller MUST NOT invoke the
    underlying job in that case (the ``status='skipped'`` row is already
    committed for audit).

    ``abort_if_stopping`` (#2274 M1) also returns ``None`` when this process
    has been signalled to stop, with NO row written. ⚠ It defaults to False
    and the SCHEDULED path is the only caller that sets it, because ``None``
    is otherwise the fence verdict: ``_run_manual_bounded`` reads it as
    "full-wash in progress" and marks the durable ``pending_job_requests``
    row ``rejected``, which boot recovery does not replay — a deploy would
    silently discard an operator's queued request (Codex ckpt-2 round 4 P1).
    A manual fire that IS orphaned by a deploy already self-heals: its
    request stays ``claimed`` and boot recovery replays it. A scheduled fire
    has no such record, which is why it is the one that needs this.

    Process_id == job_name for scheduled jobs. The advisory-lock key is
    ``hashtext(process_id)::bigint`` so the same key is acquired by every
    path that mutates this process's state (full-wash trigger, Iterate
    handler, scheduled prelude).

    ``linked_request_id`` is populated on both branches (running + skipped)
    when supplied so boot-recovery's ``reset_stale_in_flight`` NOT EXISTS
    clause sees the terminal/in-flight job_runs row and suppresses
    double-replay of the queue request.
    """
    process_id = job_name
    # autocommit=False so ``BEGIN`` opens an explicit top-level tx. The
    # default ``with conn.transaction():`` block COMMITS on clean exit
    # and ROLLBACKs on exception — same shape as the bootstrap cancel
    # path and the snapshot_read read path.
    fence_held = False
    fence_holder = process_id
    with psycopg.connect(database_url) as conn:
        with conn.transaction():
            acquire_prelude_lock(conn, process_id)
            # Lazy-import to avoid a top-level cycle (api/processes
            # imports app.jobs.runtime.VALID_JOB_NAMES).
            from app.services.processes.watermarks import (
                acquire_shared_source_locks as _acquire_shared_source_locks,
            )
            from app.services.processes.watermarks import (
                freshness_source_for as _freshness_source_for,
            )
            from app.services.processes.watermarks import (
                jobs_sharing_freshness_source,
                jobs_sharing_manifest_source,
            )
            from app.services.processes.watermarks import (
                manifest_source_for as _manifest_source_for,
            )

            # Codex pre-push round 7 BLOCKING: take source-keyed
            # advisory locks BEFORE the fence-check query. A full-wash
            # trigger holds these locks while it INSERTs the durable
            # fence row; the prelude blocks here until that trigger
            # commits, then sees the committed fence row when it
            # queries below. Without these locks, the prelude can read
            # the pre-INSERT state, write ``job_runs.running``, and
            # start the body against the just-reset shared scheduler
            # source.
            _acquire_shared_source_locks(conn, process_id=process_id)

            # ⚠ #2274 M1, the TERMINAL check (Codex ckpt-2 round 3 P1). The
            # three above it are early exits; this is the one that holds the
            # invariant, because it is the last point before the row exists.
            # Everything between the caller's check and here BLOCKS — opening
            # the connection (this box's cluster runs at its usable
            # ``max_connections`` ceiling and has refused with "too many
            # clients"), ``acquire_prelude_lock``, and the shared-source
            # advisory locks — so a stop signal can arrive in any of them and
            # the row would then be INSERTed into a process that is 2 seconds
            # from exit, to be reaped as an orphan at the next boot.
            #
            # Returning ``None`` reuses the fence contract the caller already
            # honours: ``run_with_prelude`` returns False and never invokes.
            # Nothing is written — unlike the fence skip, there is no audit
            # value in a row recording that a fire did not happen while the
            # process was dying, and writing one needs the connection we are
            # about to lose.
            if abort_if_stopping and process_is_stopping():
                raise _ProcessStoppingAbort

            with conn.cursor() as cur:
                if not bypass_fence_check:
                    fence_candidates: list[str] = [process_id]
                    fresh = _freshness_source_for(process_id)
                    if fresh is not None:
                        for sibling in jobs_sharing_freshness_source(fresh):
                            if sibling != process_id:
                                fence_candidates.append(sibling)
                    manifest = _manifest_source_for(process_id)
                    if manifest is not None:
                        for sibling in jobs_sharing_manifest_source(manifest):
                            if sibling != process_id and sibling not in fence_candidates:
                                fence_candidates.append(sibling)
                    # PR4 #1075 fix (Codex review): a sibling job sharing
                    # the same scheduler source can hold the fence under
                    # a different ``process_id``. Probe each candidate
                    # so an APScheduler fire of ``fundamentals_sync`` self-
                    # skips while ``daily_financial_facts`` has a queued
                    # full-wash over ``sec_xbrl_facts``.
                    cur.execute(
                        """
                        SELECT process_id
                          FROM pending_job_requests
                         WHERE process_id = ANY(%s)
                           AND mode       = 'full_wash'
                           AND status     IN ('pending', 'claimed', 'dispatched')
                         LIMIT 1
                        """,
                        (fence_candidates,),
                    )
                    holder_row = cur.fetchone()
                    if holder_row is not None:
                        fence_held = True
                        fence_holder = str(holder_row[0])
                # PR1b-2 (#1064): write ``params_snapshot`` inline on both
                # branches (running + skipped). Passing ``None`` falls back
                # to the column default ``'{}'`` so the legacy paths stay
                # forward-compatible. Jsonb wraps the dict for psycopg's
                # JSONB adapter; ``to_jsonsafe_params`` materialises ``date``
                # values as ISO strings (PR1c #1064 — stage 21 + manual
                # ``sec_13f_quarterly_sweep`` carry a ``min_period_of_report``
                # ``date`` that ``json.dumps`` cannot serialize natively).
                from app.services.processes.json_safe import to_jsonsafe_params

                snapshot_json = (
                    Jsonb(to_jsonsafe_params(dict(params_snapshot))) if params_snapshot is not None else None
                )
                # #3159 clause 2 — the semaphore wait that preceded this
                # ``started_at``. ``None`` on the paths that hold no slot; the
                # column is nullable with no default so those stay
                # distinguishable from an immediate admission (0.000).
                slot_wait_seconds = current_execution_slot_wait_seconds(job_name)
                if fence_held:
                    # When a sibling holds the fence, surface the holder
                    # in the audit row so the operator can see WHY this
                    # job skipped (e.g. ``fundamentals_sync`` skipped
                    # because ``daily_financial_facts`` is mid-wash on
                    # the shared XBRL source).
                    error_msg = (
                        _FENCE_HELD_ERROR_MSG
                        if fence_holder == process_id
                        else f"full-wash in progress on shared scheduler source (held by {fence_holder!r})"
                    )
                    if snapshot_json is None:
                        cur.execute(
                            """
                            INSERT INTO job_runs (
                                job_name, started_at, finished_at, status, row_count,
                                error_msg, linked_request_id, execution_slot_wait_seconds
                            ) VALUES (
                                %s, now(), now(), 'skipped', 0, %s, %s, %s
                            )
                            RETURNING run_id
                            """,
                            (job_name, error_msg, linked_request_id, slot_wait_seconds),
                        )
                    else:
                        cur.execute(
                            """
                            INSERT INTO job_runs (
                                job_name, started_at, finished_at, status, row_count,
                                error_msg, linked_request_id, params_snapshot,
                                execution_slot_wait_seconds
                            ) VALUES (
                                %s, now(), now(), 'skipped', 0, %s, %s, %s, %s
                            )
                            RETURNING run_id
                            """,
                            (job_name, error_msg, linked_request_id, snapshot_json, slot_wait_seconds),
                        )
                else:
                    if snapshot_json is None:
                        cur.execute(
                            """
                            INSERT INTO job_runs (
                                job_name, started_at, status, linked_request_id,
                                execution_slot_wait_seconds
                            ) VALUES (%s, now(), 'running', %s, %s)
                            RETURNING run_id
                            """,
                            (job_name, linked_request_id, slot_wait_seconds),
                        )
                    else:
                        cur.execute(
                            """
                            INSERT INTO job_runs (
                                job_name, started_at, status, linked_request_id, params_snapshot,
                                execution_slot_wait_seconds
                            ) VALUES (%s, now(), 'running', %s, %s, %s)
                            RETURNING run_id
                            """,
                            (job_name, linked_request_id, snapshot_json, slot_wait_seconds),
                        )
                row = cur.fetchone()
                if row is None:
                    raise RuntimeError("prelude: job_runs INSERT returned no row")
                run_id = int(row[0])
                # ⚠ The LAST word (Codex ckpt-2 round 4 P1). The fence SELECT
                # and this INSERT both run after the check above, so a stop
                # signal can still land between them. Raising here rolls the
                # row back inside the open transaction — the row never
                # existed, rather than existing and needing to be reaped.
                if abort_if_stopping and process_is_stopping():
                    raise _ProcessStoppingAbort
    if fence_held:
        logger.info(
            "prelude: skipping %r — %s (job_runs.run_id=%d committed)",
            job_name,
            _FENCE_HELD_ERROR_MSG,
            run_id,
        )
        return None
    return run_id


def run_with_prelude(
    database_url: str,
    job_name: str,
    invoker: JobInvoker,
    *,
    bypass_fence_check: bool = False,
    linked_request_id: int | None = None,
    params: Mapping[str, Any] | None = None,
    abort_if_stopping: bool = False,
) -> bool:
    """Run ``invoker`` after the lock+fence prelude.

    Returns True when the invoker was called, False when the prelude
    wrote a ``status='skipped'`` row and the invoker was not called
    (full-wash fence held). Caller uses the return to decide queue-row
    transitions — a skipped run must NOT be marked completed (PR #1072
    review BLOCKING — `mark_request_completed` after skip).

    No-op when the fence is held. The caller (``_wrap_invoker`` /
    ``_run_manual``) does not need to handle the skip path — this
    function returns cleanly and the invoker is never called.

    ``bypass_fence_check=True`` skips the full-wash fence query: this is
    the path used when the listener dispatches a ``mode='full_wash'``
    request — the worker IS the fence holder, so the fence row matches
    its own request_id. Without bypass the worker would self-skip and
    the full-wash work would never run. The advisory lock is still
    acquired so the prelude serialises against concurrent triggers.

    Prelude failure handling: any exception inside the prelude
    propagates to the caller — we do NOT fall through to the invoker.
    The prelude is the FENCE for full-wash safety, not an opportunistic
    telemetry write; silently running the invoker on prelude failure
    would let a scheduled / iterate run race past an active full-wash
    when the fence query happens to error. The caller (``_wrap_invoker``
    / ``_run_manual``) catches Exception around this call and logs the
    failure.

    ``linked_request_id`` (when supplied — the listener-dispatched
    manual_job path) is written into the new ``job_runs.linked_request_id``
    so boot-recovery's ``reset_stale_in_flight`` NOT EXISTS clause can
    suppress double-replay of completed runs. Scheduled fires pass
    ``None``.
    """
    effective_params: Mapping[str, Any] = params if params is not None else {}
    try:
        run_id = _run_prelude(
            database_url,
            job_name,
            bypass_fence_check=bypass_fence_check,
            linked_request_id=linked_request_id,
            params_snapshot=effective_params,
            abort_if_stopping=abort_if_stopping,
        )
    except _ProcessStoppingAbort:
        # #2274 M1. Raised inside the prelude transaction, so any row it had
        # already INSERTed is rolled back — there is nothing to reap and
        # nothing to finalise. Caught HERE rather than inside the prelude
        # because the prelude's body is one tx block and the unwind IS the
        # mechanism; letting it escape would surface at the caller's generic
        # ``except Exception`` as a scheduled-fire failure.
        logger.info(
            "prelude for %r abandoned: the process was signalled to stop. No job_runs row written.",
            job_name,
        )
        return False
    if run_id is None:
        return False  # fence held; skipped row already committed
    token = _prelude_run_id.set(run_id)
    snapshot_token = _params_snapshot_var.set(effective_params)
    try:
        invoker(effective_params)
    finally:
        _prelude_run_id.reset(token)
        _params_snapshot_var.reset(snapshot_token)
    return True


class UnknownJob(KeyError):
    """Raised when a manual trigger names a job not in the invoker registry."""

    def __init__(self, job_name: str) -> None:
        super().__init__(job_name)
        self.job_name = job_name


# ---------------------------------------------------------------------------
# Cadence -> APScheduler trigger
# ---------------------------------------------------------------------------


def _trigger_for(cadence: Cadence) -> CronTrigger:
    """Translate a declared :class:`Cadence` into an APScheduler trigger.

    The translation is a pure mapping -- no defaults, no fallbacks --
    so a future cadence kind that is not handled raises ``ValueError``
    rather than silently picking a wrong default.
    """
    if cadence.kind == "every_n_minutes":
        return CronTrigger(minute=f"*/{cadence.interval_minutes}", timezone="UTC")
    if cadence.kind == "hourly":
        return CronTrigger(minute=cadence.minute, timezone="UTC")
    if cadence.kind == "daily":
        return CronTrigger(hour=cadence.hour, minute=cadence.minute, timezone="UTC")
    if cadence.kind == "weekly":
        # APScheduler day_of_week: mon..sun. Cadence weekday: 0=Mon..6=Sun.
        weekday_names = ["mon", "tue", "wed", "thu", "fri", "sat", "sun"]
        return CronTrigger(
            day_of_week=weekday_names[cadence.weekday],
            hour=cadence.hour,
            minute=cadence.minute,
            timezone="UTC",
        )
    if cadence.kind == "monthly":
        return CronTrigger(
            day=cadence.day,
            hour=cadence.hour,
            minute=cadence.minute,
            timezone="UTC",
        )
    if cadence.kind == "yearly":
        return CronTrigger(
            month=cadence.month,
            day=cadence.day,
            hour=cadence.hour,
            minute=cadence.minute,
            timezone="UTC",
        )
    raise ValueError(f"unsupported cadence kind: {cadence.kind!r}")


# ---------------------------------------------------------------------------
# JobRuntime
# ---------------------------------------------------------------------------


class JobRuntime:
    """Owns the scheduler + manual-trigger executor for one app instance.

    Built once during FastAPI lifespan startup, attached to
    ``app.state.job_runtime``, and shut down before the connection
    pool closes so any in-flight job can still write to ``job_runs``.

    The default constructor wires the production registry. Tests can
    inject a custom invoker map via the ``invokers`` argument so they
    do not need to bring up real provider clients.
    """

    def __init__(
        self,
        *,
        database_url: str | None = None,
        invokers: dict[str, JobInvoker] | None = None,
        pool: ConnectionPool[psycopg.Connection[Any]] | None = None,
        background_pool: BackgroundConnectionPool | None = None,
    ) -> None:
        self._database_url = database_url or settings.database_url
        # #1472 PR4b — the jobs-process bounded background pool
        # (``__main__.serve`` owns its lifetime and passes it here). PR4b is
        # pure infrastructure: the pool exists + is lifecycle-managed + budget-
        # counted, but no writer borrows from it yet. PR4c sweeps the eligible
        # high-frequency raw-connect background writers onto it. None in the
        # in-process API runtime / unit tests.
        self.background_pool: BackgroundConnectionPool | None = background_pool
        # #1472 PR4a-bis — the jobs-process pool (``__main__.serve`` passes
        # the already-open ``jobs_pool``). The scheduled-fire gate +
        # prerequisite checks borrow ONE pooled connection per fire instead
        # of opening two fresh raw ``psycopg.connect()`` — removing the
        # per-fire-per-job SCRAM-auth connection herd at cadence boundaries
        # that slowed auth and wedged SEC discovery (#1474). When None (the
        # in-process API runtime, direct unit tests) the checks fall back to
        # a single owned raw connection — still collapsed two→one. The pool
        # is reused, NOT created here (settled #719: no third raw pool; PR4b
        # adds the dedicated bounded background pool later).
        self._pool: ConnectionPool[psycopg.Connection[Any]] | None = pool
        # Copy so callers cannot mutate after construction.
        self._invokers: dict[str, JobInvoker] = dict(invokers if invokers is not None else _INVOKERS)
        # Per-job in-process lock for synchronous 409 detection on
        # manual triggers. The advisory ``JobLock`` (Postgres) is the
        # cross-process source of truth and is acquired on the worker
        # thread; this in-process lock is what lets ``trigger()``
        # return 409 *synchronously* to the API caller without ever
        # touching the database connection on the request thread.
        # See PR #131 round 1 review (BLOCKING 1) for the rationale --
        # we deliberately avoid handing a ``psycopg.Connection`` across
        # threads, even sequentially, because the assumption that the
        # handoff is safe is load-bearing and untested.
        self._inflight: dict[str, threading.Lock] = {name: threading.Lock() for name in self._invokers}
        self._scheduler = BackgroundScheduler(
            timezone="UTC",
            # #2985 — one executor per RESERVED lane, so a reserved job's fire can
            # never queue behind jobs parked on another lane's semaphore.  Sized
            # FROM the lane's own permit count, never a literal: a lane's pool must
            # be at least its semaphore, or the pool becomes the tighter bound and
            # re-creates the starvation inside the lane.  ``default`` keeps
            # APScheduler's own size so general + sec_rate behaviour is unchanged.
            executors=build_scheduler_executors(),
            job_defaults={
                # Collapse multiple missed fires of the same recurring
                # job into a single run. Without this a scheduler that
                # restarts after a long downtime would attempt to fire
                # every missed instance.
                "coalesce": True,
                # ``misfire_grace_time=1`` -- the smallest positive
                # integer APScheduler accepts (0 raises TypeError).
                # Combined with the absence of a persistent jobstore,
                # a fire that is more than 1 second late is dropped.
                # BOOT catch-up is driven by ``_catch_up()`` reading
                # ``job_runs``, not by APScheduler grace windows, and
                # raising the grace cannot change that: with the default
                # ``MemoryJobStore`` there is no pre-boot ``run_time`` for
                # the executor to test — ``scheduler.start()`` computes
                # ``next_run_time`` from ``now`` (APScheduler 3.11.2,
                # ``BaseScheduler._real_add_job``).
                #
                # ⚠ #2880 — this default is right for the FREQUENT jobs it
                # was chosen for and lossy for the daily ones: a 5-minute
                # producer that loses a fire runs again in 5 minutes, while
                # a daily one loses its whole slot with no row to show it.
                # A job that can tolerate a late fire opts in per-job via
                # ``ScheduledJob.misfire_grace_seconds``; see the field's
                # docstring for why this is NOT derived from cadence kind.
                "misfire_grace_time": SCHEDULER_DEFAULT_MISFIRE_GRACE_SECONDS,
                # One concurrent instance per job. The per-job
                # advisory lock is the source of truth for
                # serialisation; this is a defensive second layer.
                "max_instances": 1,
            },
        )
        # #1472 PR-visibility (GAP-C) — make the silent max_instances freeze
        # VISIBLE. When a fire wedges (``wrapped()`` never returns), APScheduler
        # never decrements ``_instances[job]`` → ``max_instances=1`` silently
        # skips every later fire (no row, no thread, no log) — the #1474 RCA's
        # ~21h invisible freeze. This listener records each suppressed fire as a
        # ``job_runs`` 'skipped' row so the operator console shows it. It is
        # ALERT/MARK-ONLY: it cannot decrement ``_instances`` or un-wedge (that
        # is PR0's connect-timeout + a jobs restart).
        self._scheduler.add_listener(self._on_job_max_instances, EVENT_JOB_MAX_INSTANCES)
        # #2880 — the THIRD way a fire can be declined, and the only one that
        # was invisible. ``EVENT_JOB_MAX_INSTANCES`` above covers "a prior
        # instance is still active"; ``_record_lane_busy_skip`` covers "the lane
        # advisory lock stayed held". Neither covers ``EVENT_JOB_MISSED``, which
        # APScheduler raises from ``executors/base.py::run_job`` when the WORKER
        # finally reaches the fire more than ``misfire_grace_time`` after its
        # scheduled run time — the whole batch queued behind saturated executor
        # threads. That path wrote no ``job_runs`` row at all, so a once-daily
        # job lost its whole day while the schedule still read green off
        # yesterday's success. Measured: ``portfolio_eod_snapshot`` has no row
        # for 2026-08-12 / 08-15 / 08-21 22:30 UTC, in windows where nine other
        # jobs DID record ``max_instances_active`` at the same instant.
        self._scheduler.add_listener(self._on_job_missed, EVENT_JOB_MISSED)
        # Manual-trigger executor sized so that distinct jobs do NOT
        # queue behind each other -- one slot per wired invoker means
        # every wired job can be in flight simultaneously without
        # head-of-line blocking. The per-job in-process lock above
        # already prevents two instances of the *same* job from
        # running, so a larger pool only ever buys "unrelated jobs
        # run concurrently", which is the correct semantics: a 202
        # response means the job is being executed now, not queued.
        # See PR #131 round 1 review (BLOCKING 2).
        self._manual_executor = ThreadPoolExecutor(
            max_workers=max(1, len(self._invokers)),
            thread_name_prefix="job-manual",
        )
        self._started = False
        # Name → ScheduledJob lookup for prerequisite checks in the
        # scheduled-fire path.
        self._job_registry: dict[str, ScheduledJob] = {
            job.name: job for job in SCHEDULED_JOBS if job.name in self._invokers
        }

    # -- lifecycle ---------------------------------------------------------

    def start(self) -> None:
        """Register every wired invoker with the scheduler and start it.

        Only jobs whose names appear in *both* ``SCHEDULED_JOBS`` and
        ``self._invokers`` are registered. The intersection is the
        right semantics for the PR-by-PR slicing -- the registry is
        the declared truth, the invoker map is what is currently
        wired, and the runtime fires the overlap.
        """
        if self._started:
            raise RuntimeError("JobRuntime.start() called twice")
        registered = 0
        for job in SCHEDULED_JOBS:
            invoker = self._invokers.get(job.name)
            if invoker is None:
                continue
            self._scheduler.add_job(
                func=self._wrap_invoker(job.name, invoker),
                trigger=_trigger_for(job.cadence),
                id=f"recurring:{job.name}",
                name=job.name,
                replace_existing=True,
                # #2985 — reserved lanes dispatch on their own pool. ⚠ APScheduler
                # resolves the alias when the fire is DUE, not here, so an alias
                # that is not registered above survives ``add_job`` and then
                # removes the job at its first fire. ``test_jobs_runtime`` asserts
                # every alias used here exists in the scheduler's executor map.
                executor=_scheduler_executor_alias(job.name),
                # #2880 — per-job override of the 1-second ``job_defaults``
                # grace, for the jobs that can afford a late fire more than
                # they can afford a lost one. ``undefined`` is APScheduler's
                # own "inherit the default" sentinel: ``add_job`` strips every
                # ``undefined`` kwarg before applying ``job_defaults``, so this
                # is not the same as passing ``None`` (which would mean "never
                # misfire" and disable the check entirely).
                misfire_grace_time=(job.misfire_grace_seconds if job.misfire_grace_seconds is not None else undefined),
            )
            registered += 1
        self._scheduler.start()
        self._started = True
        # #1508 / C6 — persist a per-job first-seen anchor once per process
        # start. The never-started verdict (scheduled_adapter) measures "overdue
        # past its first expected fire" from THIS persisted timestamp, not a
        # volatile process-start clock (which would reset the grace window every
        # restart and let long-cadence never-run jobs lie green forever).
        # ``ON CONFLICT DO NOTHING`` keeps the FIRST-ever boot's timestamp.
        # The whole batch runs in ONE transaction (atomic): a mid-loop crash
        # rolls back every insert rather than leaving a partial anchor set that
        # ``ON CONFLICT`` would then freeze across restarts (review #1531
        # BLOCKING). All anchors therefore share this boot's single ``now()``.
        # Best-effort: a failure here must not abort scheduler startup.
        try:
            with (
                psycopg.connect(self._database_url, autocommit=True) as conn,
                conn.transaction(),
            ):
                for _job in SCHEDULED_JOBS:
                    conn.execute(
                        "INSERT INTO job_first_seen (job_name) VALUES (%(n)s) ON CONFLICT (job_name) DO NOTHING",
                        {"n": _job.name},
                    )
        except Exception:
            logger.exception("JobRuntime.start: failed to seed job_first_seen anchors")
        logger.info(
            "JobRuntime started: registered=%d wired=%s",
            registered,
            sorted(self._invokers.keys()),
        )
        # Log next-fire times for operator visibility.
        for name, nrt in self.get_next_run_times().items():
            logger.info("  %s → next fire at %s", name, nrt)
        # Gate: EBULL_SKIP_CATCH_UP=1 skips the catch-up loop. Used by
        # tests/conftest.py so pytest's TestClient(app) lifespan entries
        # don't fire overdue APScheduler jobs against the dev DB (300s+
        # teardown waits otherwise).
        #
        # Gated at the call site in start() (not inside _catch_up() body)
        # so direct unit tests in TestCatchUpOnBoot that call
        # rt._catch_up() bypass this gate and continue to exercise the
        # catch-up loop in isolation.
        if os.environ.get("EBULL_SKIP_CATCH_UP") == "1":
            logger.debug("EBULL_SKIP_CATCH_UP=1; skipping catch-up on boot")
        else:
            self._catch_up()

    def _on_job_max_instances(self, event: JobSubmissionEvent) -> None:
        """APScheduler ``EVENT_JOB_MAX_INSTANCES`` handler (#1472 PR-visibility).

        Runs on the scheduler thread whenever a scheduled fire is suppressed
        because an instance is already running (``max_instances=1``). Records a
        ``job_runs`` 'skipped' row so the otherwise-silent suppression is
        operator-visible. Kept short — a blocked DB borrow here delays scheduler
        dispatch — and fully fail-safe: a listener that raised would break
        APScheduler's event dispatch, so EVERY path (id parsing + DB write) is
        wrapped. The write uses the PR4c background-write seam (autocommit,
        bounded pool when registered, raw fallback otherwise)."""
        try:
            job_id = getattr(event, "job_id", None)
            if not isinstance(job_id, str) or not job_id.startswith(_RECURRING_JOB_ID_PREFIX):
                # Manual / non-recurring add_job ids are not scheduled fires.
                return
            job_name = job_id.removeprefix(_RECURRING_JOB_ID_PREFIX)
            with background_write_connection() as conn:
                record_job_skip(conn, job_name, _MAX_INSTANCES_SKIP_REASON)
            logger.warning(
                "scheduled job %s: fire suppressed (max_instances active) — recorded 'skipped' job_runs row",
                job_name,
            )
        except Exception:
            logger.exception(
                "max-instances listener failed for event job_id=%r",
                getattr(event, "job_id", "?"),
            )

    def _on_job_missed(self, event: JobExecutionEvent) -> None:
        """APScheduler ``EVENT_JOB_MISSED`` handler (#2880).

        Runs on the executor's callback thread (``run_job`` returns the event
        and ``_run_job_success`` dispatches it) whenever a worker reached a fire
        later than its ``misfire_grace_time`` and therefore did NOT run the
        body. Records a ``job_runs`` 'skipped' row so the loss is visible.

        The row is stamped at ``event.scheduled_run_time``, not at detection
        time: the fact worth keeping is WHICH slot was lost, and a
        detection-time stamp would put the row wherever the pool happened to
        drain. The reason carries ``MISFIRE_SKIP_PREFIX`` so
        ``scheduled_adapter`` excludes it from the ``expected_fire_at`` anchor —
        a misfire is "work was due, couldn't start", so it must not reset the
        schedule-missed clock the way a benign prereq skip does.

        Kept short and fully fail-safe for the same reason as
        ``_on_job_max_instances``: a listener that raised would break
        APScheduler's event dispatch. ⚠ The write happens on a pool thread
        during exactly the congestion that caused the misfire, so it uses the
        bounded background-write seam and swallows its own failure — losing the
        telemetry row is strictly better than turning it into a second fault.
        """
        try:
            job_id = getattr(event, "job_id", None)
            if not isinstance(job_id, str) or not job_id.startswith(_RECURRING_JOB_ID_PREFIX):
                # Manual / non-recurring add_job ids are not scheduled fires.
                return
            job_name = job_id.removeprefix(_RECURRING_JOB_ID_PREFIX)
            scheduled_for = getattr(event, "scheduled_run_time", None)
            # ONE clock reading, used for the lateness, the dominance test and
            # the arm, so those three cannot disagree if the DB checkout is slow.
            observed_at = datetime.now(UTC)
            lateness = (observed_at - scheduled_for).total_seconds() if scheduled_for is not None else None
            reason = MISFIRE_SKIP_PREFIX + (
                f"fire due {scheduled_for.isoformat()} discarded by APScheduler; "
                f"worker reached it {lateness:.1f}s late, past misfire_grace_time"
                if scheduled_for is not None and lateness is not None
                else "fire discarded by APScheduler past misfire_grace_time (no scheduled_run_time on event)"
            )
            with background_write_connection() as conn:
                run_id = record_job_skip(conn, job_name, reason, now=scheduled_for)
                self._arm_missed_fire(
                    conn,
                    job_name=job_name,
                    run_id=run_id,
                    lateness_seconds=lateness,
                    observed_at=observed_at,
                )
            logger.warning(
                "scheduled job %s: fire due %s MISSED (%.1fs late) — recorded 'skipped' job_runs row",
                job_name,
                scheduled_for,
                lateness if lateness is not None else float("nan"),
            )
        except Exception:
            logger.exception(
                "misfire listener failed for event job_id=%r",
                getattr(event, "job_id", "?"),
            )

    def _arm_missed_fire(
        self,
        conn: psycopg.Connection[Any],
        *,
        job_name: str,
        run_id: int,
        lateness_seconds: float | None,
        observed_at: datetime,
    ) -> None:
        """Stamp ``next_retry_at`` on a misfire skip row for an opted-in job (#2603).

        ``ff6a6afa`` armed a ``lane_busy`` skip and deliberately EXCLUDED this
        class, on the ground that ``MISFIRE_SKIP_PREFIX``'s own comment settled
        misfire recovery as ``ScheduledJob.misfire_grace_seconds``. That comment
        is #2880's, and it states the only recovery that existed when it was
        written rather than forbidding another. Measured afterwards on the full
        set of recorded misfires (76 rows, median 959.6 s late, max 10,946.3 s),
        a grace is the worse instrument HERE for a reason that is structural and
        not a preference:

        a misfire on the general lane means the APScheduler pool was saturated,
        and ``wrapped()``'s outermost statement is ``_job_execution_slot``, whose
        fallback is an UNBOUNDED blocking acquire. Raising the grace admits the
        fire, which then owns a worker thread while parked on the general permit
        — exactly the pathology (#2985, prevention-log L1780) that exhausts the
        pool and costs OTHER jobs their fires. The re-dispatch does not touch
        that pool: ``_refire_one`` publishes a manual request and the manual path
        runs on ``self._manual_executor``, one slot per wired invoker.

        ⚠ Admission is the SAME per-job flag, with no second route. A job that
        has not asserted ``rearm_on_lost_fire`` is not armed here either, so
        ``execute_approved_orders`` — whose contract is that order submission
        happens at its scheduled time and never as a catch-up — stays excluded.

        ⚠ Anchored to ``observed_at``, NOT to the lost slot. The ROW is
        backdated to the slot on purpose (#2880: the fact worth keeping is which
        slot was lost), but an arm backdated the same way would fall due in the
        past — for a 3-h-late misfire, three hours in the past.

        ⚠ Best-effort, and it swallows its own failure for the same reason the
        listener does: this runs on a pool thread during exactly the congestion
        that caused the misfire, and losing an arm must never cost the skip row
        its telemetry or raise into APScheduler's event dispatch. An unarmed
        skip is the pre-#2603 behaviour, i.e. a safe floor.
        """
        try:
            if lateness_seconds is None:
                # ⚠ No ``scheduled_run_time`` on the event — the malformed-event
                # branch, which exists ONLY to preserve telemetry. Treating an
                # unknown lateness as 0.0 would arm on no evidence: nothing says
                # which fire was lost, nor whether a retry would beat the next
                # natural one, which is the whole dominance test. The row is
                # already written; not arming is the pre-#2603 floor.
                return
            delay = lost_fire_rearm_delay_seconds(
                self._job_registry.get(job_name),
                lateness_seconds=lateness_seconds,
            )
            if delay is None:
                return
            conn.execute(
                """
                UPDATE job_runs
                   SET next_retry_at = %(observed)s + make_interval(secs => %(delay)s),
                       attempt = 1
                 WHERE run_id = %(id)s
                """,
                # ``attempt = 1`` for the same reason the lane-busy path writes
                # it: ``attempt`` is the position in the consecutive-FAILURE
                # streak, this is the first row for this lost fire, and a skip
                # breaks a streak rather than continuing one. It is NOT a
                # dispatch counter — ``job_retry._dispatch_count`` counts
                # ``decision_audit`` rows so this operator-visible value survives.
                {"observed": observed_at, "delay": delay, "id": run_id},
            )
            logger.info(
                "missed fire of %r re-armed: retry in %ss (run %s)",
                job_name,
                delay,
                run_id,
            )
        except Exception:
            logger.exception("failed to arm missed fire for %r (run %s)", job_name, run_id)

    def _catch_up(self) -> None:
        """Fire overdue jobs after startup (fire-and-forget).

        For each registered job with ``catch_up_on_boot=True``:

        * If the job has never run successfully, it is overdue.
        * If the job's last successful run's next scheduled fire
          (per ``compute_next_run``) is at or before ``now``, it is
          overdue.

        Overdue jobs whose prerequisite check returns ``False`` are
        skipped with a ``job_runs`` row of status='skipped' and a
        single INFO log line.

        The DB query is a single round trip (one SELECT for all job
        names). The connection is opened, used, and closed within this
        method — it is not shared with any other thread.
        """
        # Build a lookup of registered jobs that opt in to catch-up.
        catch_up_jobs: dict[str, ScheduledJob] = {}
        for job in SCHEDULED_JOBS:
            if job.name in self._invokers and job.catch_up_on_boot:
                catch_up_jobs[job.name] = job
        if not catch_up_jobs:
            return

        now = datetime.now(UTC)

        try:
            with psycopg.connect(self._database_url) as conn:
                latest = fetch_latest_successful_runs(
                    conn,
                    list(catch_up_jobs.keys()),
                )
        except Exception:
            logger.exception("catch-up: failed to query job_runs; skipping catch-up")
            return

        overdue: list[str] = []
        for name, job in catch_up_jobs.items():
            last_success = latest.get(name)
            if last_success is None:
                # Never run successfully — overdue.
                overdue.append(name)
                continue
            # Ensure timezone-aware for compute_next_run.
            if last_success.tzinfo is None:
                last_success = last_success.replace(tzinfo=UTC)
            next_fire = compute_next_run(job.cadence, last_success)
            if next_fire <= now:
                overdue.append(name)

        if not overdue:
            logger.info("catch-up: all jobs are current; nothing to fire")
            return

        # Check prerequisites for overdue jobs and split into
        # fire-list vs skip-list.  ``processed`` tracks jobs that have
        # already been categorised so the fallback path does not
        # re-fire already-skipped jobs.
        #
        # ``processed.add(name)`` is called BEFORE ``record_job_skip``
        # so that if the skip recording raises after committing the
        # row, the job is still marked as processed and won't be
        # double-fired in the fallback path.
        firing: list[str] = []
        skipped: list[tuple[str, str]] = []  # (name, reason)
        processed: set[str] = set()
        try:
            with psycopg.connect(self._database_url, autocommit=True) as conn:
                for name in overdue:
                    job = catch_up_jobs[name]
                    # PR1b-2 (#1064): materialise + validate registry-default
                    # params so any pre-skip path persists the same snapshot
                    # the eventual run would have. Validation failure here is
                    # treated as a skip with the validation message — same
                    # posture as ``_wrap_invoker``.
                    raw_defaults = materialise_scheduled_params(name)
                    try:
                        params_dict = validate_job_params(
                            name,
                            raw_defaults,
                            allow_internal_keys=False,
                        )
                    except ParamValidationError as exc:
                        processed.add(name)
                        # Snapshot raw materialised defaults so the audit row
                        # preserves the same shape as successful catch-up
                        # fires (Codex pre-push round 2 NIT).
                        record_job_skip(
                            conn,
                            name,
                            f"registry default params invalid: {exc}",
                            params_snapshot=dict(raw_defaults),
                        )
                        skipped.append((name, f"registry default params invalid: {exc}"))
                        continue

                    # PR1b-2 (#1064): universal bootstrap_state gate runs
                    # BEFORE the per-job prereq so the actionable reason
                    # ``bootstrap_not_complete`` wins when both would block.
                    # Catch-up is the boot-time scheduled fire equivalent
                    # — never an operator-driven path, so override is
                    # never present.
                    #
                    # #1181 carve-out: exempt jobs bypass the gate
                    # entirely. ``job`` here is ``catch_up_jobs[name]``
                    # (always non-None inside the overdue loop), so the
                    # bare ``not job.exempt...`` guard is safe. See
                    # spec
                    # docs/superpowers/specs/2026-05-16-lane-b-discovery-firing.md
                    # §4.2.
                    if not job.exempt_from_universal_bootstrap_gate:
                        gate_allowed, gate_reason = check_bootstrap_state_gate(
                            conn,
                            job_name=name,
                            invocation_path="scheduled",
                            override_present=False,
                        )
                        if not gate_allowed:
                            processed.add(name)
                            record_job_skip(conn, name, gate_reason, params_snapshot=dict(params_dict))
                            skipped.append((name, gate_reason))
                            continue

                    if job.prerequisite is not None:
                        met, reason = job.prerequisite(conn)
                        if not met:
                            processed.add(name)
                            record_job_skip(conn, name, reason, params_snapshot=dict(params_dict))
                            skipped.append((name, reason))
                            continue
                    firing.append(name)
                    processed.add(name)
        except Exception:
            logger.exception("catch-up: prerequisite check failed; firing unprocessed overdue jobs")
            # Only fire jobs that were not already processed (skipped
            # jobs already have committed job_runs rows).
            firing = [n for n in overdue if n not in processed]

        for name, reason in skipped:
            logger.info("catch-up: skipping %s — prerequisite not met: %s", name, reason)

        total = len(firing) + len(skipped)
        if firing:
            logger.info(
                "catch-up: firing %d of %d overdue job(s) (%d skipped): %s",
                len(firing),
                total,
                len(skipped),
                sorted(firing),
            )
        elif skipped:
            logger.info(
                "catch-up: all %d overdue job(s) skipped (no upstream data)",
                total,
            )

        for name in firing:
            invoker = self._invokers[name]
            wrapped = self._wrap_invoker(name, invoker)
            fut = self._manual_executor.submit(wrapped)
            fut.add_done_callback(self._log_future_exception)

    def shutdown(self, *, timeout_s: float = 5.0) -> None:
        """Stop the scheduler quickly; rely on the boot reaper for recovery.

        Called from the FastAPI lifespan teardown *before* the
        connection pool is closed.

        Recovery model (#657):

        eBull treats shutdown as best-effort and crash recovery as
        authoritative — the same pattern Postgres uses for its own
        WAL replay, Kubernetes for ReplicaSet failover, Sidekiq for
        ReliableFetch, etc. Two consequences:

        1. We do NOT block waiting for in-flight jobs. APScheduler is
           stopped with ``wait=False`` so it stops accepting new jobs
           and returns immediately; in-flight scheduled jobs get
           hard-killed by process exit and Postgres rolls back their
           open transactions when the connection drops. The manual
           ThreadPoolExecutor likewise stops with
           ``shutdown(wait=False, cancel_futures=True)`` so queued
           manual triggers do not delay teardown.

        2. The orchestrator boot reaper
           (``app.services.sync_orchestrator.reaper.reap_orphaned_syncs``,
           called with ``reap_all=True`` from the lifespan startup) is
           the authoritative cleanup. It transitions any
           ``status='running'`` ``sync_runs`` row + its leftover
           ``pending``/``running`` layer rows to terminal status with
           ``error_category='orchestrator_crash'`` (or ``'cancelled'``
           per #645 for never-started rows). This recovery runs on
           every boot, regardless of how the prior process exited
           (clean reload, SIGKILL, OOM, host reboot).

        Pre-fix history (#131 → #657): the original implementation
        used ``wait=True`` to drain jobs. A hung job blocked teardown
        for the full timeout, and a uvicorn ``--reload`` cycle that
        runs into an in-flight long-running job (SEC ingest,
        fundamentals refresh) would routinely abandon the daemon
        thread after 30s — slow enough that uvicorn's reload
        supervisor often gave up and left the dev server dead with
        no follow-up "Started server process" log. The fix lets
        shutdown return in milliseconds and shifts trust onto the
        boot reaper that already exists.

        Idempotency requirement: any long-running job MUST be safe
        under mid-flight kill. This already holds for orchestrator-
        managed layers (UPSERT semantics + the reaper). Future jobs
        added via APScheduler must not assume they'll always finish.

        ``timeout_s`` (default 5.0) is the belt-and-suspenders cap.
        With ``wait=False`` the underlying call should return in
        milliseconds; the timeout exists in case APScheduler /
        ThreadPoolExecutor itself hangs in cleanup.
        """
        if not self._started:
            return
        import threading

        def _graceful_scheduler() -> None:
            try:
                # wait=False per #657 — do not block on in-flight jobs.
                # The boot reaper handles their orphaned state on the
                # next process startup.
                self._scheduler.shutdown(wait=False)
            except Exception:
                logger.exception("JobRuntime scheduler shutdown raised")

        def _graceful_executor() -> None:
            try:
                # cancel_futures=True drops queued manual triggers
                # that haven't started yet; in-flight ones get
                # hard-killed by process exit.
                self._manual_executor.shutdown(wait=False, cancel_futures=True)
            except Exception:
                logger.exception("JobRuntime manual executor shutdown raised")

        # Daemon-thread isolation kept from the prior impl so the
        # join timeout cannot trap the lifespan teardown if either
        # underlying ``shutdown`` itself wedges (rare; should not
        # happen with wait=False but cheap insurance).
        sched_thread = threading.Thread(target=_graceful_scheduler, daemon=True)
        sched_thread.start()
        sched_thread.join(timeout=timeout_s)
        if sched_thread.is_alive():
            logger.warning(
                "JobRuntime scheduler shutdown(wait=False) wedged for %.0fs — "
                "abandoning daemon and proceeding; boot reaper will reconcile "
                "any orphaned sync_runs on next startup",
                timeout_s,
            )

        exec_thread = threading.Thread(target=_graceful_executor, daemon=True)
        exec_thread.start()
        exec_thread.join(timeout=timeout_s)
        if exec_thread.is_alive():
            logger.warning(
                "JobRuntime manual executor shutdown(wait=False) wedged for %.0fs — "
                "abandoning daemon and proceeding; queued manual triggers are dropped",
                timeout_s,
            )

        self._started = False
        logger.info("JobRuntime stopped")

    # -- introspection -----------------------------------------------------

    def get_next_run_times(self) -> dict[str, datetime | None]:
        """Return the live next-fire time for each registered job.

        Queries APScheduler's in-memory job store. Returns ``None`` for
        a job name if the scheduler has no record of it (e.g. it was
        paused or removed). On-demand-only jobs are not included.
        """
        result: dict[str, datetime | None] = {}
        for job in SCHEDULED_JOBS:
            if job.name not in self._invokers:
                continue
            aps_job = self._scheduler.get_job(f"recurring:{job.name}")
            result[job.name] = aps_job.next_run_time if aps_job is not None else None
        return result

    # -- triggers ----------------------------------------------------------

    def trigger(self, job_name: str) -> None:
        """Submit a manual run of *job_name* to the executor.

        Returns as soon as the run is queued. Does NOT wait for the
        job to finish -- the API endpoint returns 202 Accepted with
        no body and the operator polls ``/system/status`` for
        results.

        Raises:
            UnknownJob: ``job_name`` is not in the invoker registry.
            JobAlreadyRunning: another in-process manual trigger of
                this job is already in flight on this app instance.

        The synchronous 409 path uses an in-process
        ``threading.Lock`` per job name, *not* the Postgres advisory
        lock. The advisory lock is held by the worker thread for the
        duration of the run -- the request thread never touches a
        ``psycopg.Connection``. See PR #131 round 1 review
        (BLOCKING 1): the previous design acquired the advisory lock
        on the request thread and handed the connection off to the
        worker, which assumed sequential cross-thread access to a
        ``psycopg.Connection`` was safe. The assumption is technically
        defensible (executor.submit provides a happens-before barrier
        and the connection is never accessed concurrently) but
        load-bearing and untested -- one future refactor away from a
        real bug. The in-process-lock approach eliminates the
        cross-thread access entirely.

        Edge case acknowledged: if a *scheduled* fire is currently
        running this job, the in-process lock is free (scheduled
        fires never touch ``_inflight``), so ``trigger()`` returns
        202 and the worker thread will then find the advisory lock
        held by the scheduler, log a warning, and no-op. The API
        caller sees a 202 for a run that did nothing. The
        ``/system/jobs`` endpoint surfaces this honestly. This edge
        case is rare in practice (manual triggers during scheduled
        fires are unusual).
        """
        invoker = self._invokers.get(job_name)
        if invoker is None:
            raise UnknownJob(job_name)

        inflight = self._inflight[job_name]
        if not inflight.acquire(blocking=False):
            raise JobAlreadyRunning(job_name)
        try:
            fut = self._manual_executor.submit(self._run_manual, job_name, invoker, None, None, {})
            fut.add_done_callback(self._log_future_exception)
        except Exception:
            # Submission failed before the worker took ownership --
            # release the in-process lock so a retry can acquire.
            inflight.release()
            raise

    def submit_manual_with_request(
        self,
        job_name: str,
        *,
        request_id: int,
        mode: str | None = None,
        params: Mapping[str, Any] | None = None,
    ) -> None:
        """Submit a manual run associated with a queue request_id (#719).

        Like :meth:`trigger` but routes through a wrapper that ALSO
        manages the ``pending_job_requests`` row lifecycle: opens the
        ``job_runs`` row with ``linked_request_id=request_id``,
        transitions the request to ``dispatched`` AFTER the run row
        exists, and to ``completed`` after the invoker returns.

        Used by the listener (#719). API-side callers should keep using
        :meth:`trigger` — the listener is the only path that holds a
        request_id.

        ``mode`` (#1071) is the ``pending_job_requests.mode`` value the
        listener decoded from the claimed row (``'iterate'`` or
        ``'full_wash'``; ``None`` for legacy rows). When ``mode`` is
        ``'full_wash'`` the invoker IS the fence holder, so the prelude
        bypasses the fence check (otherwise the worker would self-skip
        because its own queue row matches the fence query).

        Unlike :meth:`trigger`, this method does NOT raise
        ``JobAlreadyRunning`` when the in-process inflight lock is
        held: a contested manual run claimed from the queue marks the
        request rejected rather than failing loud. That keeps the
        cross-process semantics symmetrical with the existing
        scheduler-vs-manual race documented in the trigger() docstring.
        """
        invoker = self._invokers.get(job_name)
        if invoker is None:
            from app.services.sync_orchestrator.dispatcher import mark_request_rejected

            with psycopg.connect(self._database_url, autocommit=True) as conn:
                mark_request_rejected(
                    conn,
                    request_id,
                    error_msg=f"unknown job name: {job_name!r}",
                )
            return

        inflight = self._inflight[job_name]
        if not inflight.acquire(blocking=False):
            from app.services.sync_orchestrator.dispatcher import mark_request_rejected

            with psycopg.connect(self._database_url, autocommit=True) as conn:
                mark_request_rejected(
                    conn,
                    request_id,
                    error_msg="another manual trigger already in flight",
                )
            return

        try:
            fut = self._manual_executor.submit(
                self._run_manual,
                job_name,
                invoker,
                request_id,
                mode,
                params if params is not None else {},
            )
            fut.add_done_callback(self._log_future_exception)
        except Exception:
            inflight.release()
            raise

    # -- internals ---------------------------------------------------------

    @staticmethod
    def _log_future_exception(fut: object) -> None:
        """Done-callback for fire-and-forget executor submissions.

        ``_wrap_invoker`` and ``_run_manual`` already catch all
        exceptions internally, so this callback should never fire in
        normal operation. It exists as a defensive last-resort so that
        an unexpected executor-level failure (e.g. interpreter
        shutdown race) is logged rather than silently swallowed.
        """
        # concurrent.futures.Future, but typed as object to avoid
        # importing the type for a one-liner callback.
        try:
            exc = getattr(fut, "exception", lambda: None)()
        except Exception:
            # CancelledError (or any other unexpected state) — log and
            # move on; done-callbacks must not propagate.
            logger.warning("executor future was cancelled or in unexpected state", exc_info=True)
            return
        if exc is not None:
            logger.error("executor future raised unexpectedly: %s", exc, exc_info=exc)

    @contextmanager
    def _scheduled_fire_check_connection(self) -> Iterator[psycopg.Connection[Any]]:
        """Yield ONE ``autocommit=True`` connection for the scheduled-fire
        bootstrap-gate + prerequisite checks (#1472 PR4a-bis).

        Collapses the previous *two* raw ``psycopg.connect()`` per fire
        (gate + prereq, both pre-``record_job_start``) into a single
        connection reused for both checks, removing the cadence-boundary
        connection herd that slowed SCRAM auth and wedged SEC discovery
        (#1474).

        * ``autocommit=True`` — each check's read auto-commits, so the
          shared connection NEVER accumulates one long implicit
          transaction spanning both checks (Codex ckpt-1 #6).
        * ``statement_timeout`` is SCOPED to this connection only and
          reset before it returns to the pool — never a process-global
          ``PGOPTIONS`` (which would kill legitimate long ETL). psycopg_pool
          3.3 ``_reset_connection`` rolls back open transactions only; it
          does NOT reset session GUCs or ``autocommit`` — so this method
          restores both itself before the connection re-enters the pool.

        When ``self._pool`` is None (in-process API runtime / unit tests)
        a single owned raw connection is used instead — still collapsed
        two→one; ``with`` closes it so no session reset is needed.
        """
        # ``SET`` is a Postgres utility statement — it rejects bound
        # protocol parameters (``SET ... = $1`` → syntax error), so the
        # timeout is composed as a server-side literal. Injection-safe:
        # the value is a trusted module-level int, never user input. Reset
        # uses ``DEFAULT`` (no params). Verified against dev PG: the literal
        # form yields ``statement_timeout='15s'``, ``DEFAULT`` → ``'0'``.
        set_timeout = psycopg.sql.SQL("SET statement_timeout = {}").format(
            psycopg.sql.Literal(_SCHEDULED_FIRE_CHECK_STATEMENT_TIMEOUT_MS)
        )
        if self._pool is not None:
            with self._pool.connection() as conn:
                prev_autocommit = conn.autocommit
                # The setup (autocommit + SET) is INSIDE the try so the
                # restore ``finally`` runs even if ``SET`` raises after
                # ``autocommit`` was flipped — otherwise the connection
                # could re-enter ``jobs_pool`` with ``autocommit=True``
                # (psycopg_pool does not reset GUCs / autocommit on return).
                try:
                    conn.autocommit = True
                    conn.execute(set_timeout)
                    yield conn
                finally:
                    # Restore session state for the next pool borrower
                    # (e.g. the credential-health scan that shares
                    # ``jobs_pool``).
                    try:
                        conn.execute("SET statement_timeout = DEFAULT")
                    finally:
                        conn.autocommit = prev_autocommit
        else:
            with psycopg.connect(self._database_url, autocommit=True) as conn:
                conn.execute(set_timeout)
                yield conn

    def _wrap_invoker(self, job_name: str, invoker: JobInvoker) -> Callable[[], None]:
        """Wrap a scheduled invoker with prerequisite check + advisory lock.

        The scheduled fire path checks the prerequisite (if any) before
        acquiring the lock.  If the prerequisite is not met, a
        ``job_runs`` row with status='skipped' is recorded and the
        invoker is not called.

        Lock contention is a normal condition -- a scheduled fire that
        overlaps a still-running manual trigger -- and is logged at INFO
        and skipped, not raised, because APScheduler would otherwise log
        a noisy traceback for an expected race.

        PR1b-2 (#1064) additions:

        * ``check_bootstrap_state_gate`` runs BEFORE the per-job
          prerequisite. Both write a ``status='skipped'`` ``job_runs``
          row OUTSIDE ``_tracked_job`` (prevention-log L791). On gate
          block the operator-actionable reason ``bootstrap_not_complete``
          wins over any downstream prereq message.
        * Validated registry-default params are materialised via
          ``materialise_scheduled_params`` + ``validate_job_params``
          and persisted as ``job_runs.params_snapshot`` on every entry
          (running, prereq-skip, gate-skip).
        """
        database_url = self._database_url
        job = self._job_registry.get(job_name)

        def run_bounded() -> None:
            # Materialise + validate the registry-default params for this
            # scheduled fire. ParamValidationError here means the
            # registry itself is misconfigured (a default that violates
            # its own bounds) — fail-closed by skipping with the error
            # in the audit row, since running a misconfigured job risks
            # incorrect downstream rows.
            params: Mapping[str, Any]
            raw_defaults = materialise_scheduled_params(job_name)
            try:
                params = validate_job_params(
                    job_name,
                    raw_defaults,
                    allow_internal_keys=False,
                )
            except ParamValidationError as exc:
                logger.error(
                    "scheduled fire of %r aborted — registry default params failed validation: %s",
                    job_name,
                    exc,
                )
                try:
                    with psycopg.connect(database_url, autocommit=True) as conn:
                        # Snapshot the RAW materialised defaults so the
                        # operator audit row preserves the same shape as
                        # successful scheduled fires (Codex pre-push NIT).
                        record_job_skip(
                            conn,
                            job_name,
                            f"registry default params invalid: {exc}",
                            params_snapshot=dict(raw_defaults),
                        )
                except Exception:
                    logger.exception(
                        "failed to record scheduled-fire skip for %r after param-validation error",
                        job_name,
                    )
                return

            # Bootstrap-state gate (#1064 PR1b-2). Runs BEFORE the per-job
            # prereq so the operator-visible reason
            # ``bootstrap_not_complete`` is the actionable signal when
            # both would block. Scheduled fires never override.
            #
            # #1181 carve-out: exempt registered jobs bypass the gate
            # entirely (no ``decision_audit`` row). Applies only when
            # the job is BOTH registered AND flagged exempt — the
            # ``job is None`` registry-drift case continues to gate
            # (preserves today's fail-closed posture). See spec
            # docs/superpowers/specs/2026-05-16-lane-b-discovery-firing.md
            # §4.2.
            is_exempt = job is not None and job.exempt_from_universal_bootstrap_gate
            prerequisite = job.prerequisite if job is not None else None
            needs_gate = not is_exempt
            needs_prereq = prerequisite is not None
            # #1472 PR4a-bis — both pre-``record_job_start`` checks share
            # ONE pooled, autocommit, statement_timeout-scoped connection
            # instead of opening two fresh raw ``psycopg.connect()`` per
            # fire. The outer ``try`` fails open if the connection itself
            # cannot be obtained (e.g. ``PoolTimeout`` under load, connect
            # failure): a slow/failed connect must let the job RUN, never
            # pin APScheduler ``max_instances=1`` forever (#1474 / PR0).
            # Each check keeps its OWN inner fail-open so a gate error does
            # not bypass the prereq skip (semantics preserved from the two
            # prior independent ``try`` blocks).
            if needs_gate or needs_prereq:
                try:
                    with self._scheduled_fire_check_connection() as conn:
                        # Bootstrap-state gate (#1064 PR1b-2). Runs BEFORE
                        # the per-job prereq so the operator-visible reason
                        # ``bootstrap_not_complete`` is the actionable
                        # signal when both would block. Scheduled fires
                        # never override.
                        if needs_gate:
                            try:
                                allowed, reason = check_bootstrap_state_gate(
                                    conn,
                                    job_name=job_name,
                                    invocation_path="scheduled",
                                    override_present=False,
                                )
                                if not allowed:
                                    record_job_skip(conn, job_name, reason, params_snapshot=dict(params))
                                    logger.info(
                                        "scheduled fire of %r skipped — %s",
                                        job_name,
                                        reason,
                                    )
                                    return
                            except Exception:
                                # Fail-open — silently dropping a real run is
                                # worse than running against a half-installed
                                # DB; the body's own checks then surface the
                                # issue.
                                logger.warning(
                                    "bootstrap_state gate for %r failed; running anyway",
                                    job_name,
                                    exc_info=True,
                                )

                        # Prerequisite gate (scheduled fires only — manual
                        # triggers bypass prerequisites so the operator can
                        # force a run).
                        if prerequisite is not None:
                            try:
                                met, reason = prerequisite(conn)
                                if not met:
                                    record_job_skip(
                                        conn,
                                        job_name,
                                        reason,
                                        params_snapshot=dict(params),
                                    )
                                    logger.info(
                                        "scheduled fire of %r skipped — prerequisite not met: %s",
                                        job_name,
                                        reason,
                                    )
                                    return
                            except Exception:
                                # Failing open is safer than silently
                                # skipping real work.
                                logger.warning(
                                    "prerequisite check for %r failed; running job anyway",
                                    job_name,
                                    exc_info=True,
                                )
                except Exception:
                    # The shared check connection could not be obtained or
                    # configured (e.g. ``PoolTimeout``, connect failure).
                    # Fail open — never wedge the schedule on an infra blip.
                    logger.warning(
                        "scheduled-fire gate/prereq connection for %r failed; running anyway",
                        job_name,
                        exc_info=True,
                    )

            # #1071 — admin control hub PR3: route through the lock+fence
            # prelude. Scheduled fires never bypass the fence (they are not the
            # full-wash holder), so the default ``bypass_fence_check=False``
            # applies. Self-tracked invokers opt out of the prelude.
            def _run_scheduled_body() -> None:
                # ⚠ The LAST of the three admission layers (Codex ckpt-2 round 2
                # P1). The execution semaphore and the source-level ``JobLock``
                # are independent admissions (prevention log, "a source lock is
                # not an execution permit"), and between the slot re-check above
                # and this line sit the gate/prereq connection I/O and
                # ``_fire_scheduled_with_lane_retry``'s ~1.75 s backoff window
                # (~10 s for daily-or-coarser cadences, #1710). A lock that frees
                # inside the drain would otherwise start the body after SIGTERM
                # and recreate the orphan this whole change exists to remove.
                if process_is_stopping():
                    logger.info(
                        "fire of %r acquired its source lane after the stop signal; not started.",
                        job_name,
                    )
                    return
                if job_name in _PRELUDE_OPT_OUT_JOBS:
                    # Set both contextvars so the opt-out invoker's
                    # ``_tracked_job`` (if any) reuses the snapshot.
                    snap_token = _params_snapshot_var.set(params)
                    try:
                        invoker(params)
                    finally:
                        _params_snapshot_var.reset(snap_token)
                else:
                    # ``abort_if_stopping`` is set on the SCHEDULED path only —
                    # see ``_run_prelude`` for why the manual path must not.
                    run_with_prelude(
                        database_url,
                        job_name,
                        invoker,
                        params=params,
                        abort_if_stopping=True,
                    )

            try:
                # #1538 — retry the source-level lane acquire on transient
                # cross-job contention so a fire that loses the shared-lane race
                # runs the SAME period instead of skipping the whole cadence.
                # Daily-or-coarser jobs use a longer "patient" window
                # (cadence-derived, #1710) so a 5-min peer holding the gate
                # can't starve them for a day+.
                _fire_scheduled_with_lane_retry(
                    database_url,
                    job_name,
                    _run_scheduled_body,
                    backoff=_lane_backoff_for(job_name),
                    params=params,
                )
            except JobAlreadyRunning:
                # The helper retries the ACQUIRE, so this is reached ONLY when
                # the body raised it — the same job is already running in this
                # process (a manual trigger or an overrunning prior fire).
                logger.info(
                    "scheduled fire of %r skipped: the same job is already "
                    "running in this process; will fire next cadence",
                    job_name,
                )
            except OrchestratorFenceHeld as exc:
                # #1078 — admin control hub PR6. Orchestrator opt-out
                # invokers raise this on fence held. Log INFO (an
                # expected fence skip is not an error) so APScheduler
                # doesn't surface a noisy traceback (Codex round 3
                # nit).
                logger.info(
                    "scheduled fire of %r skipped: orchestrator fence held by %r",
                    job_name,
                    exc.holder_process_id,
                )
            except Exception:
                logger.exception(
                    "scheduled fire of %r raised; will run again at next cadence",
                    job_name,
                )

        def wrapped() -> None:
            # #2274 M1 — refuse to START a fire once this process has been told
            # to stop.  The deploy idiom fires a DOUBLE reload (an ``app/**``
            # edit, then ``touch app/__init__.py``), so the second SIGTERM lands
            # on the new child 1.5-3.5 s old, mid boot catch-up.  Without this
            # the fire proceeds, ``run_with_prelude`` writes a ``job_runs`` row,
            # the child exits ~2 s later (``sync_executor.shutdown(wait=False,
            # cancel_futures=True)`` does not wait for it), and the next boot's
            # ``reap_orphaned_job_runs`` transitions the row to ``failure``.
            #
            # ⚠ The check is HERE and not in ``_catch_up``.  The jobs whose rows
            # are reaped this way are mostly orchestrator LAYER jobs
            # (``daily_portfolio_sync``, ``daily_candle_refresh``,
            # ``fx_rates_refresh``) — they are not in ``SCHEDULED_JOBS`` at all,
            # so they have no ``catch_up_on_boot`` flag to test; they run
            # beneath a dispatched orchestrator and write their own rows via
            # ``_tracked_job``.  This closure is the one object BOTH dispatch
            # paths funnel through — ``_catch_up`` submits it and ``start()``
            # registers it with APScheduler — so refusing the orchestrator here
            # also stops every layer beneath it.  The population that motivated
            # it is on #2274 with the query that reproduces it.
            #
            # ⚠ ``extend_while_live`` cannot cover this by construction — it
            # engages only when the 180 s drain budget EXPIRES, and these
            # children exit in ~2 s.
            #
            # No ``job_runs`` row is written: the pool is closing, and the
            # alternative to a lost fire here is a row that dies anyway and
            # reads as a failure. The job simply stays overdue, which is the
            # state the next boot's catch-up is built to resolve.
            if process_is_stopping():
                logger.info(
                    "fire of %r not started: this process is shutting down. The job stays "
                    "overdue and the next boot's catch-up re-fires it; starting it here "
                    "would write a job_runs row the drain kills and the next boot reaps.",
                    job_name,
                )
                return
            # The execution budget is the outermost boundary: parameter-error
            # audit writes, gate/prerequisite checks, advisory locks, the job
            # body, and terminal writes all occur only after a slot is held.
            # Catch-up reuses this wrapper, so it has the same bound as the
            # regular APScheduler path.
            with _job_execution_slot(job_name):
                # ⚠ Re-checked AFTER admission, not only before (Codex ckpt-2 P1).
                # The general lane's acquire is unbounded and its measured waits
                # run to many minutes, so a fire can pass the check above, park
                # on the permit, and be admitted inside the drain window — which
                # is the same race one level down. Setting the event does not
                # wake a parked acquire, so the re-check is the only thing that
                # sees it.
                if process_is_stopping():
                    logger.info(
                        "fire of %r admitted to its execution slot after the stop signal; "
                        "not started. Same reason as above — the row would not survive the drain.",
                        job_name,
                    )
                    return
                # ⚠ #3220 — the SECOND way a fire arrives late, and the one
                # ``misfire_grace_time`` cannot see. APScheduler tests the grace in
                # ``run_job``, before this wrapper; the wait that follows happens
                # inside it. A job that declares its lateness a defect is refused
                # here rather than running hours after its slot.
                late = late_admission_seconds(job_name)
                if late is not None:
                    detail = (
                        f"the execution slot admitted this fire {late:.1f}s late, past its own "
                        f"{effective_misfire_grace_seconds(job_name)}s misfire grace; this job "
                        "refuses a late admission and will fire next cadence"
                    )
                    logger.warning("scheduled fire of %r skipped: %s", job_name, detail)
                    # ``params`` is deliberately ``None``: the refusal precedes
                    # ``run_bounded``'s param materialisation, so there is no snapshot
                    # to record and inventing one would misreport what was attempted.
                    _record_lane_busy_skip(database_url, job_name, detail, None)
                    return
                run_bounded()

        return wrapped

    def _run_manual(
        self,
        job_name: str,
        invoker: JobInvoker,
        request_id: int | None,
        mode: str | None = None,
        params: Mapping[str, Any] | None = None,
    ) -> None:
        """Hold the connection-budget slot across the full manual lifecycle."""
        entered = False
        try:
            with _job_execution_slot(job_name):
                entered = True
                self._run_manual_bounded(job_name, invoker, request_id, mode, params)
        finally:
            # The bounded implementation normally owns the in-flight release.
            # If slot acquisition itself raises, it never gets control, so the
            # submission lock must be returned here.
            if not entered:
                self._inflight[job_name].release()

    def _run_manual_bounded(
        self,
        job_name: str,
        invoker: JobInvoker,
        request_id: int | None,
        mode: str | None = None,
        params: Mapping[str, Any] | None = None,
    ) -> None:
        """Worker-thread entry point for manual triggers.

        Single-threaded with respect to the ``JobLock`` connection:
        we acquire, hold, and release the advisory lock entirely on
        this thread. The in-process ``_inflight`` lock that was
        acquired on the request thread is released here in
        ``finally`` so a retry can run.

        ``request_id`` is populated when the manual trigger came from
        the queue (#719): the wrapper transitions the queue row to
        ``dispatched`` after acquiring the advisory lock and
        ``completed`` / ``rejected`` on the way out. The
        ``linked_request_id`` foreign key on ``job_runs`` is populated
        by the invoker's own ``record_job_start`` call when the
        invoker reads it from a thread-local set just before
        invocation; the queue row's `dispatched` transition is the
        canonical signal that work is in flight.

        When ``request_id`` is None the wrapper preserves the original
        in-process semantics — no queue transitions, just JobLock +
        invoke.
        """
        from app.services.sync_orchestrator.dispatcher import (
            mark_request_completed,
            mark_request_rejected,
        )

        # PR #719 review BLOCKING: do NOT mark the queue row as
        # ``dispatched`` before invoker() runs. The wrapper has no
        # visibility into when the invoker writes its `job_runs` row
        # via ``record_job_start``, so any pre-invoker UPDATE creates
        # a window where ``pending_job_requests.status='dispatched'``
        # but no `job_runs` row exists with `linked_request_id` —
        # operator confusion AND a violation of the boot-recovery
        # contract. The row goes ``claimed`` → ``completed`` /
        # ``rejected`` directly. The recovery query in
        # ``reset_stale_in_flight`` already accepts both 'claimed' and
        # 'dispatched' in its WHERE, so dropping the intermediate
        # transition is forwards-compatible.
        # #1071 — admin control hub PR3: route through the lock+fence
        # prelude. ``mode='full_wash'`` is the listener-decoded marker that
        # this worker IS the fence holder, so bypass the fence check
        # (otherwise the worker would self-skip on its own queue row).
        bypass_fence_check = mode == "full_wash"
        effective_params: Mapping[str, Any] = params if params is not None else {}
        try:
            try:
                with JobLock(self._database_url, job_name):
                    if job_name in _PRELUDE_OPT_OUT_JOBS:
                        # Self-tracked invoker; running the prelude
                        # would orphan a ``job_runs`` row the invoker
                        # never finalises. Bootstrap's fence is
                        # ``bootstrap_state.status``; orchestrator's
                        # fence lives in ``_start_sync_run`` (#1078).
                        # Plumb (request_id, mode) via contextvar so the
                        # invoker can pass through to its own fence
                        # handling.
                        token = _invoker_request_context.set((request_id, mode))
                        snap_token = _params_snapshot_var.set(effective_params)
                        try:
                            invoker(effective_params)
                        finally:
                            _invoker_request_context.reset(token)
                            _params_snapshot_var.reset(snap_token)
                        invoked = True
                    else:
                        invoked = run_with_prelude(
                            self._database_url,
                            job_name,
                            invoker,
                            bypass_fence_check=bypass_fence_check,
                            linked_request_id=request_id,
                            params=effective_params,
                        )
                    if request_id is not None and not invoked:
                        # Prelude wrote a 'skipped' job_runs row +
                        # returned without invoking. Mark the queue row
                        # rejected so the operator's `/jobs/requests`
                        # view reflects reality (PR #1072 review BLOCKING
                        # — `mark_request_completed` after skip masks
                        # the audit trail).
                        with psycopg.connect(self._database_url, autocommit=True) as conn:
                            mark_request_rejected(
                                conn,
                                request_id,
                                error_msg=_FENCE_HELD_ERROR_MSG,
                            )
                    elif request_id is not None:
                        with psycopg.connect(self._database_url, autocommit=True) as conn:
                            mark_request_completed(conn, request_id)
            except OrchestratorFenceHeld as exc:
                # #1078 — admin control hub PR6. Orchestrator opt-out
                # invoker raised on fence held. Listener-dispatched
                # path → mark_request_rejected so the queue row reflects
                # reality (PREVENTION-log #1199 — mark_request_completed
                # after fence-skip masks the audit trail). Scheduled-
                # fire path has no request_id; just log INFO.
                logger.info(
                    "manual trigger of %r skipped: orchestrator fence held by %r",
                    job_name,
                    exc.holder_process_id,
                )
                if request_id is not None:
                    try:
                        with psycopg.connect(self._database_url, autocommit=True) as conn:
                            mark_request_rejected(
                                conn,
                                request_id,
                                error_msg=(f"orchestrator fence held by {exc.holder_process_id!r}"),
                            )
                    except Exception:
                        logger.exception(
                            "failed to mark manual request_id=%d rejected after orchestrator fence",
                            request_id,
                        )
            except JobAlreadyRunning:
                # Logged at INFO -- this is an expected race (manual
                # trigger landed during a scheduled fire or peer
                # process run), not an operational fault.
                logger.info(
                    "manual trigger of %r no-opped: advisory lock held by "
                    "another runner (scheduled fire or peer process); the "
                    "202 response was returned but the job did not run",
                    job_name,
                )
                if request_id is not None:
                    try:
                        with psycopg.connect(self._database_url, autocommit=True) as conn:
                            mark_request_rejected(
                                conn,
                                request_id,
                                error_msg="advisory lock held by another runner",
                            )
                    except Exception:
                        logger.exception("failed to mark manual request_id=%d rejected", request_id)
            except Exception as exc:
                logger.exception("manual trigger of %r raised", job_name)
                if request_id is not None:
                    try:
                        with psycopg.connect(self._database_url, autocommit=True) as conn:
                            mark_request_rejected(
                                conn,
                                request_id,
                                error_msg=f"{type(exc).__name__}: {exc}",
                            )
                    except Exception:
                        logger.exception("failed to mark manual request_id=%d rejected", request_id)
        finally:
            self._inflight[job_name].release()


# ---------------------------------------------------------------------------
# Lifespan helpers
# ---------------------------------------------------------------------------


def start_runtime() -> JobRuntime:
    """Build and start a production :class:`JobRuntime`.

    Called from the FastAPI lifespan after the connection pool is
    open. Returns the started runtime so the caller can store it on
    ``app.state`` and shut it down later.
    """
    runtime = JobRuntime()
    runtime.start()
    return runtime


def shutdown_runtime(runtime: JobRuntime | None) -> None:
    """Shut down a :class:`JobRuntime`, tolerating ``None``.

    The ``None`` tolerance is so the lifespan teardown can call this
    unconditionally even if startup failed before the runtime was
    built.
    """
    if runtime is None:
        return
    runtime.shutdown()
