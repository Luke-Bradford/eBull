"""Scheduled job functions and declared schedule registry.

Each function represents one scheduled job. The ``JobRuntime`` in
``app.jobs.runtime`` registers them with APScheduler and handles
catch-up, prerequisite checks, and manual triggers.

This module owns the **declared schedule registry** (``SCHEDULED_JOBS``),
which is the single source of truth for:

* job names — referenced from each ``_tracked_job(...)`` call site so the
  ``job_runs.job_name`` value cannot drift from what the system reports.
* declared cadences — APScheduler ``CronTrigger`` instances are derived
  from these via ``_trigger_for()`` in ``runtime.py``.

The ``/system/jobs`` endpoint uses live APScheduler introspection for
``next_run_time``; ``compute_next_run`` remains as a pure utility for
catch-up-on-boot and tests.
"""

from __future__ import annotations

import contextlib
import hashlib
import logging
import time
from collections.abc import Callable, Generator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from datetime import time as dt_time
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, Literal, LiteralString, cast
from uuid import UUID
from zoneinfo import ZoneInfo

import psycopg
import psycopg.rows
import psycopg.sql
from psycopg.types.json import Jsonb

if TYPE_CHECKING:
    from app.services.reference_data import ReferenceRefreshReport
    from app.services.strategy_halts import HaltSnapshot

from app.config import settings
from app.db.background_write import background_write_connection
from app.jobs.job_connection import connect_job, job_application_name, job_statement_timeout_ms
from app.jobs.sources import Lane
from app.providers.implementations.companies_house import CompaniesHouseFilingsProvider
from app.providers.implementations.etoro import BROAD_MARKET_SEARCH_REQUEST, EtoroMarketDataProvider
from app.providers.implementations.etoro_perishables import (
    ELIGIBILITY_PATH,
    RATES_PATH,
    WHAT_IF_PATH,
    EtoroPerishablesProvider,
)
from app.providers.implementations.etoro_social import LIVE_PORTFOLIO_PATH, RANKINGS_PATH, EtoroSocialProvider
from app.providers.implementations.sec_edgar import SecFilingsProvider
from app.providers.implementations.sec_fundamentals import SecFundamentalsProvider
from app.services.broker_credentials import (
    CredentialNotFound,
    LoadedCredential,
    load_credential_for_provider_use,
    load_credential_with_id_for_provider_use,
)
from app.services.canonical_instrument_redirects import JOB_POPULATE_CANONICAL_REDIRECTS
from app.services.copy_trader_discovery import DiscoveryPartial
from app.services.copy_trader_discovery import run_discovery as run_copy_trader_discovery
from app.services.coverage import (
    bootstrap_missing_coverage_rows,
    review_coverage,
    review_frequency_for_tier,
    seed_coverage,
)
from app.services.crowd_recorder import record_crowd_snapshot
from app.services.deferred_retry import retry_deferred_recommendations
from app.services.entry_timing import evaluate_entry_conditions
from app.services.etoro_lookups import refresh_etoro_lookups
from app.services.exchange_directory import refresh_exchange_directory
from app.services.exchanges import refresh_exchanges_metadata
from app.services.execution_guard import evaluate_recommendation
from app.services.filings import FilingsRefreshSummary, refresh_filings, upsert_cik_mapping
from app.services.investor_cohort_recorder import record_investor_snapshot
from app.services.job_heartbeat import REPORTING_WRITE_TIMEOUT_MS
from app.services.job_progress import JobProgress, degradation_reason
from app.services.job_telemetry import JobTelemetryAggregator, flush_to_job_run
from app.services.kill_switch_drill_schedule import DRILL_DAY, DRILL_HOUR, DRILL_MINUTE, occurrence_at_or_before
from app.services.llm_client import LLMProviderNotConfigured, make_llm_clients, release_local_models
from app.services.market_calendar import latest_completed_us_session, us_market_status
from app.services.market_data import refresh_market_data, refresh_quotes, refresh_signal_quotes
from app.services.mf_directory import refresh_mf_directory
from app.services.operators import AmbiguousOperatorError, NoOperatorError, sole_operator_id
from app.services.ops_monitor import (
    record_job_finish,
    record_job_skip,
    record_job_start,
)
from app.services.order_client import (
    BrokerSubmissionUncertainError,
    ConcurrentSubmissionInFlightError,
    PriorSubmissionUnresolvedError,
    SubmissionControlsRevokedError,
    execute_order,
)
from app.services.perishables_recorder import record_perishables_snapshot
from app.services.portfolio import run_portfolio_review
from app.services.portfolio_sync import sync_portfolio
from app.services.position_monitor import (
    check_position_health,
    persist_position_alerts,
)
from app.services.processes.param_metadata import ParamMetadata
from app.services.return_attribution import (
    SUMMARY_WINDOWS,
    compute_attribution_summary,
    persist_attribution_summary,
)
from app.services.scoring import _DEFAULT_MODEL_VERSION, compute_rankings
from app.services.session_rate_capture import capture_session_rates, session_open
from app.services.strategy_core_eligibility import CORE_ELIGIBILITY_PASS_VERDICT
from app.services.sync_orchestrator import prereq_skip_reason
from app.services.sync_orchestrator.progress import report_progress
from app.services.sync_orchestrator.row_count_spikes import check_row_count_spike
from app.services.thesis import StaleInstrument, find_stale_instruments, generate_thesis, instrument_lock
from app.services.trade_events import compute_history_min_date, fetch_trade_history_safely, ledger_environment
from app.services.universe import sync_universe
from app.services.watermarks import get_watermark, set_watermark

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Declared schedule registry
# ---------------------------------------------------------------------------
#
# Cadence semantics (UTC throughout):
#
#   hourly  — runs every hour at ``minute`` past the hour. ``next_run_time``
#             is the next future occurrence of that minute, regardless of
#             whether the previous run actually fired.
#   daily   — runs once per day at ``hour:minute`` UTC. ``next_run_time`` is
#             today's occurrence if it is still in the future, otherwise
#             tomorrow's.
#   weekly  — runs once per week on ``weekday`` (0=Monday … 6=Sunday) at
#             ``hour:minute`` UTC.
#
# These cadences feed the APScheduler ``CronTrigger`` registration in
# ``app.jobs.runtime``. The ``/system/jobs`` endpoint reads the live
# next-fire-time from APScheduler; ``compute_next_run`` is retained as
# a pure utility for catch-up-on-boot and tests.

CadenceKind = Literal["every_n_minutes", "hourly", "daily", "weekly", "monthly", "yearly"]


@dataclass(frozen=True)
class Cadence:
    """Small typed cadence model.

    Only the fields relevant to the cadence ``kind`` are consulted; the rest
    default to zero. Constructed via the helper classmethods so call sites do
    not have to remember which fields apply where.
    """

    kind: CadenceKind
    minute: int = 0
    hour: int = 0
    weekday: int = 0  # 0=Mon (matches datetime.weekday())
    day: int = 0  # 1..28 for monthly + yearly cadence
    month: int = 0  # 1..12 for yearly cadence
    interval_minutes: int = 0  # every_n_minutes cadence (e.g. 5 for every 5 min)

    @classmethod
    def every_n_minutes(cls, *, interval: int) -> Cadence:
        """Cron-style sub-hourly cadence — e.g. interval=5 fires at
        :00, :05, :10, … every hour. Used by orchestrator_high_frequency_sync."""
        if interval < 1 or interval > 30:
            raise ValueError(f"every_n_minutes interval must be 1..30, got {interval}")
        if 60 % interval != 0:
            raise ValueError(f"every_n_minutes interval must divide 60 evenly, got {interval}")
        return cls(kind="every_n_minutes", interval_minutes=interval)

    @classmethod
    def hourly(cls, *, minute: int = 0) -> Cadence:
        if not 0 <= minute <= 59:
            raise ValueError(f"hourly minute must be 0..59, got {minute}")
        return cls(kind="hourly", minute=minute)

    @classmethod
    def daily(cls, *, hour: int, minute: int = 0) -> Cadence:
        if not 0 <= hour <= 23:
            raise ValueError(f"daily hour must be 0..23, got {hour}")
        if not 0 <= minute <= 59:
            raise ValueError(f"daily minute must be 0..59, got {minute}")
        return cls(kind="daily", hour=hour, minute=minute)

    @classmethod
    def weekly(cls, *, weekday: int, hour: int, minute: int = 0) -> Cadence:
        if not 0 <= weekday <= 6:
            raise ValueError(f"weekly weekday must be 0..6, got {weekday}")
        if not 0 <= hour <= 23:
            raise ValueError(f"weekly hour must be 0..23, got {hour}")
        if not 0 <= minute <= 59:
            raise ValueError(f"weekly minute must be 0..59, got {minute}")
        return cls(kind="weekly", weekday=weekday, hour=hour, minute=minute)

    @classmethod
    def monthly(cls, *, day: int, hour: int, minute: int = 0) -> Cadence:
        if not 1 <= day <= 28:
            raise ValueError(f"monthly day must be 1..28, got {day}")
        if not 0 <= hour <= 23:
            raise ValueError(f"monthly hour must be 0..23, got {hour}")
        if not 0 <= minute <= 59:
            raise ValueError(f"monthly minute must be 0..59, got {minute}")
        return cls(kind="monthly", day=day, hour=hour, minute=minute)

    @classmethod
    def yearly(cls, *, month: int, day: int, hour: int, minute: int = 0) -> Cadence:
        """Annual cadence — fires once a year on ``month``/``day`` at
        ``hour``:``minute`` UTC. ``day`` capped at 28 so the fire date
        exists in every month (no Feb-29 / 30-vs-31 ambiguity)."""
        if not 1 <= month <= 12:
            raise ValueError(f"yearly month must be 1..12, got {month}")
        if not 1 <= day <= 28:
            raise ValueError(f"yearly day must be 1..28, got {day}")
        if not 0 <= hour <= 23:
            raise ValueError(f"yearly hour must be 0..23, got {hour}")
        if not 0 <= minute <= 59:
            raise ValueError(f"yearly minute must be 0..59, got {minute}")
        return cls(kind="yearly", month=month, day=day, hour=hour, minute=minute)

    @property
    def label(self) -> str:
        """Human-readable label for API responses."""
        if self.kind == "every_n_minutes":
            return f"every {self.interval_minutes}m"
        if self.kind == "hourly":
            return f"hourly at :{self.minute:02d} UTC"
        if self.kind == "daily":
            return f"daily at {self.hour:02d}:{self.minute:02d} UTC"
        if self.kind == "weekly":
            weekday_names = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
            return f"weekly on {weekday_names[self.weekday]} at {self.hour:02d}:{self.minute:02d} UTC"
        if self.kind == "yearly":
            month_names = [
                "Jan",
                "Feb",
                "Mar",
                "Apr",
                "May",
                "Jun",
                "Jul",
                "Aug",
                "Sep",
                "Oct",
                "Nov",
                "Dec",
            ]
            return f"yearly on {month_names[self.month - 1]} {self.day} at {self.hour:02d}:{self.minute:02d} UTC"
        # monthly
        return f"monthly on day {self.day} at {self.hour:02d}:{self.minute:02d} UTC"


def hourly_bucket_grace_seconds(minute: int) -> int:
    """Largest misfire grace that still admits a fire inside its OWN hourly bucket.

    For a producer whose output is keyed by the hour it was sampled in (#2985:
    ``strategy_core_quote_observations.sample_bucket`` truncates ``observed_at`` to
    the hour), a fire is only useful before the next hour begins. APScheduler admits
    a late fire while ``now - run_time <= misfire_grace_time``, so the grace must be
    STRICTLY under the seconds remaining to the boundary — ``<=`` at exactly the
    boundary would admit a fire whose sample can only land in the next bucket.

    Same counting rule as #2946's rolling-window off-by-one: an inclusive comparison
    against a window edge admits one more than the window holds.
    """
    if not 0 <= minute <= 59:
        raise ValueError(f"hourly minute must be 0..59, got {minute}")
    return (60 - minute) * 60 - 1


PrerequisiteResult = tuple[bool, str]
"""(met, reason) — True if the prerequisite is satisfied; reason explains why not."""

# Type alias for prerequisite callables.  Each takes a psycopg connection
# and returns (met, reason).  The connection is opened by the caller
# (catch-up or scheduled-fire path) and closed after the check.
PrerequisiteFn = Callable[[psycopg.Connection[Any]], PrerequisiteResult]


# #1690 — default per-job statement_timeout (ms) for a steady-state job body.
# Generous: bounds a single *statement* (incl. lock-wait time), NOT whole-job
# wall-clock, so a long sweep made of many short statements is safe. Exceeds
# the longest legitimate single statement for steady-state keepers; heavy
# bootstrap/backfill bodies that may run a single >cap bulk statement set
# ``statement_timeout_ms=None`` (unbounded) explicitly. See
# docs/specs/infra/job-statement-timeout.md.
_DEFAULT_JOB_STATEMENT_TIMEOUT_MS: Final[int] = 30 * 60 * 1000


@dataclass(frozen=True)
class ScheduledJob:
    """A registered scheduled job."""

    name: str
    description: str
    cadence: Cadence
    # PR1a #1064 — source-level JobLock bucket. Operator-locked decision:
    # same-source jobs serialise; cross-source run parallel. Required.
    # See app/jobs/sources.py::Lane for the bucket vocabulary and
    # docs/wiki/job-registry-audit.md §1 for the per-job source mapping.
    source: Lane
    # When True, the job runtime will trigger this job at startup if it
    # is overdue (last successful run's next scheduled fire <= now, or
    # no successful run exists at all).  Set to False for jobs that are
    # too expensive or have side-effects that make cold-start firing
    # undesirable.
    catch_up_on_boot: bool = True
    # Optional prerequisite check.  When set, the catch-up and
    # scheduled-fire paths call this before running the job.  If
    # the check returns (False, reason), the job is skipped and a
    # ``job_runs`` row with status='skipped' is recorded.
    prerequisite: PrerequisiteFn | None = None
    # #1181 — opt-out from the universal ``check_bootstrap_state_gate``
    # (PR1b-2 of #1064). When True, every dispatch path (scheduled
    # fire, catch-up, manual-queue) BYPASSES the install-state gate.
    # Per-job ``prerequisite`` still runs. The carve-out is an
    # "unaudited design bypass" — no ``decision_audit`` row is
    # written; the static registry allow-list is the audit trail.
    #
    # Eligibility (enforced by
    # ``tests/test_universal_gate_carve_out.py`` allow-list +
    # invariant assertions):
    #   1. ``catch_up_on_boot=True`` (carve-out exists for the
    #      boot-time-only catch_up evaluation trap).
    #   2. ``prerequisite is None``.
    #   3. Body is empty-DB safe (natural no-op).
    #   4. Bounded cost per fire (single-digit MB fetch max).
    # Adding a new exempt job requires a new spec + Codex review +
    # update to ``test_exempt_allowlist_is_explicit``. See spec
    # docs/superpowers/specs/2026-05-16-lane-b-discovery-firing.md
    # §4.2.
    exempt_from_universal_bootstrap_gate: bool = False
    # PR1a #1064 — operator-exposable parameter surface. Empty tuple =
    # no operator-tunable params. Populated per audit doc §2; PR1b's
    # validate_job_params reads this; PR2's FE Advanced disclosure
    # renders one form field per entry. Consumed via the deferred
    # ParamMetadata import to avoid an import cycle (param_metadata
    # itself doesn't import scheduler).
    params_metadata: tuple[ParamMetadata, ...] = ()
    # PR1a #1064 — operator-facing label. PR4 (#1082) renders this in
    # the admin ProcessesTable next to the ⓘ tooltip; populated now to
    # avoid a separate registry-touching pass later. ``None`` falls
    # back to ``name`` at render time.
    display_name: str | None = None
    # C7 (#1530) — page-scope classification. The Processes page shows
    # ONLY ``steady_state`` jobs (recurring keepers that hold a source /
    # data current) by default; ``bootstrap`` (one-time install drains)
    # and ``backfill`` (historical catch-up) jobs move to a collapsed
    # "Bootstrap & backfill" section. Default ``steady_state`` so an
    # untagged keeper is NEVER silently hidden — an over-shown job is
    # safe, but a hidden steady-state keeper makes the page read green
    # while a real keeper is dead. Carried onto the wire via ProcessRow
    # so the FE can partition.
    role: Literal["steady_state", "bootstrap", "backfill"] = "steady_state"
    # #1690 — per-job statement_timeout (ms) applied to body connections opened
    # via ``app.jobs.job_connection.connect_job``. ``_tracked_job`` reads this
    # off ``_JOBS_BY_NAME`` and sets the ContextVar for the body's duration so a
    # wedged SQL statement self-aborts and the existing retry/self-heal path
    # fires (a ``QueryCanceled`` is ``source_down``/transient). ``None`` =
    # unbounded (explicit exemption for heavy bootstrap/backfill bodies whose
    # single bulk statement may legitimately exceed the cap). Manual-trigger
    # jobs not in ``SCHEDULED_JOBS`` resolve to ``None`` (no registry row) and
    # so are unbounded — the desired exemption for the heavy operator-initiated
    # jobs. See docs/specs/infra/job-statement-timeout.md.
    statement_timeout_ms: int | None = _DEFAULT_JOB_STATEMENT_TIMEOUT_MS
    # #2880 — per-job APScheduler ``misfire_grace_time`` (seconds). ``None``
    # keeps the global ``job_defaults`` value of 1 second, which is correct for
    # the frequent jobs it was chosen for: a 5-minute producer that loses a fire
    # runs again in 5 minutes.
    #
    # ⚠ Deliberately OPT-IN per job, NOT derived from ``cadence.kind``. A
    # cadence-wide rule looks principled and is unsafe, because ``coalesce=True``
    # does NOT collapse a fire that has already been handed to the executor:
    # APScheduler advances ``next_run_time`` at SUBMISSION
    # (``BaseExecutor.submit_job`` increments ``_instances`` before the body
    # runs), so a long grace lets a stale fire execute hours later while its
    # successor is suppressed with ``max_instances_active``. For
    # ``execute_approved_orders`` — whose contract is that execution happens at
    # its scheduled time, never as a surprise catch-up — that is a defect, not a
    # recovery. Only a job that is idempotent, side-effect-bounded and
    # indifferent to its own fire time may set this.
    misfire_grace_seconds: int | None = None
    # #2603 — opt in to re-arming a fire this job LOST. Both admitted classes
    # mean "work was due and could not start", and with ``catch_up_on_boot=
    # False`` nothing re-fires them, so a daily job loses the whole day
    # (measured: ``core_rebalance_observation`` lost 4 days in 30 to the first):
    #
    #   * ``lane_busy`` — the source lane was held. Stamped by
    #     ``app.jobs.runtime._record_lane_busy_skip``.
    #   * ``misfire`` — APScheduler discarded the fire past
    #     ``misfire_grace_time``, i.e. no worker thread reached it in time.
    #     Stamped by ``app.jobs.runtime.JobRuntime._arm_missed_fire``.
    #
    # Either way the existing ``jobs_retry_sweeper`` re-dispatches the row
    # through the audited manual queue.
    #
    # ⚠ ``max_instances_active`` is deliberately NOT admitted: it means a prior
    # instance may still be RUNNING, so re-dispatching could overlap live work.
    # A misfire is the safest of the three — APScheduler raises
    # ``EVENT_JOB_MISSED`` before it calls the body, so that slot provably never
    # ran (verified against the installed 3.11.2; a failure after invocation
    # raises ``EVENT_JOB_ERROR`` instead).
    #
    # ⚠⚠ OPT-IN for the SAME reason ``misfire_grace_seconds`` above is, and the
    # predicate is the same one: only a job that is idempotent, side-effect-
    # bounded and indifferent to its own fire time may set this. A rule derived
    # from ``cadence.kind`` looks principled and is unsafe — it admits
    # ``execute_approved_orders``, a daily job whose contract is that execution
    # happens at its scheduled time and never as a surprise catch-up, and the
    # thing it would re-fire late is order submission. Enforced by
    # ``tests/test_job_lane_rearm.py``, not by memory.
    #
    # ⚠ "Re-arm" does NOT mean replay: the re-fire runs the job's body at the
    # time it is dispatched, with no params and no record of the original fire
    # time. Admit a job because a late run is better than no run, never because
    # the late run reconstructs the missed one.
    rearm_on_lost_fire: bool = False
    # #3220 — refuse a fire the EXECUTION SLOT admitted too late, for a job whose
    # contract is that it runs at its scheduled time. The predicate is the exact
    # inverse of the two fields above, and the same one: a job that is idempotent,
    # side-effect-bounded and indifferent to its own fire time must NOT set this;
    # a job whose lateness is a defect must.
    #
    # ⚠⚠ It closes a hole that ``misfire_grace_time`` cannot see. APScheduler tests
    # the grace in ``run_job``, i.e. BEFORE the wrapper runs, and the wrapper's
    # outermost statement is an unbounded ``_job_execution_slot`` acquire — so a
    # fire can pass the one-second grace, park on the general permit for the 990 -
    # 1410s waits measured on 2026-09-18, and then submit orders. Nothing rechecked
    # its age. Granting every lane its own dispatch pool (#3220) makes that
    # admission MORE likely, which is why the check lands in the same change.
    #
    # The bound is not a new constant: it is this job's own effective
    # ``misfire_grace_time`` — ``misfire_grace_seconds`` when set, else the
    # scheduler-wide default — applied a second time, to the delay the slot added.
    # Enforced by ``tests/test_jobs_runtime.py``, not by memory.
    refuse_late_admission: bool = False


# Job-name constants. Every ``_tracked_job(...)`` call site below references
# one of these so the literal cannot drift from the registry / job_runs row.
JOB_NIGHTLY_UNIVERSE_SYNC = "nightly_universe_sync"
# #287 — thin daily pass that closes the weekly universe sync's stale window.
JOB_DAILY_DELISTINGS_SYNC = "daily_delistings_sync"
JOB_DAILY_CANDLE_REFRESH = "daily_candle_refresh"
JOB_DAILY_CIK_REFRESH = "daily_cik_refresh"
JOB_DAILY_RESEARCH_REFRESH = "daily_research_refresh"
JOB_DAILY_NEWS_REFRESH = "daily_news_refresh"
JOB_DAILY_SOCIAL_SENTIMENT_REFRESH = "daily_social_sentiment_refresh"
# #1919 PR-B — revived from the dormant ``daily_thesis_refresh`` (never in
# SCHEDULED_JOBS/_INVOKERS, zero job_runs rows ever recorded), renamed at
# re-registration. Hourly, held ∪ top-ranked scope, batch-bounded.
JOB_THESIS_REFRESH = "thesis_refresh"
JOB_THESIS_DQ_AUDIT = "thesis_dq_audit"
JOB_THESIS_BREAK_SCAN = "thesis_break_scan"
JOB_THESIS_OUTCOME_CAPTURE = "thesis_outcome_capture"
JOB_MORNING_CANDIDATE_REVIEW = "morning_candidate_review"
JOB_DAILY_TAX_RECONCILIATION = "daily_tax_reconciliation"
JOB_DAILY_PORTFOLIO_SYNC = "daily_portfolio_sync"
JOB_EXECUTE_APPROVED_ORDERS = "execute_approved_orders"
JOB_FX_RATES_REFRESH = "fx_rates_refresh"
# #2271 — the scheduled writer for the ``quotes`` table. Restores the
# headless quote refresh that #502 removed along with the FX cadence cut:
# that PR dropped fx_rates_refresh's batch-quote phase as "redundant for
# visibility-driven workflows", which is true of the browser and false of
# scoring, portfolio, execution_guard, position_monitor, valuation,
# transaction_cost and coverage — all of which read ``quotes`` headless.
JOB_QUOTES_REFRESH = "quotes_refresh"
#: Minute past each hour that ``quotes_refresh`` fires. Named because #2985's
#: misfire ceiling is DERIVED from it — the two must not drift apart.
QUOTES_REFRESH_MINUTE: Final[int] = 23
#: #3118. The core cohort alone, at a cadence that can reach a session OPEN --
#: ``quotes_refresh``'s :23 fire is seven minutes before the 13:30Z NYSE open and
#: its next is 53 minutes after it. Named separately from the minute above
#: because this one has no fire-minute to drift against.
JOB_CORE_CANDIDATE_QUOTE_REFRESH = "core_candidate_quote_refresh"
#: Minutes between ``core_candidate_quote_refresh`` fires. Named because the
#: freshness bound it will eventually be DERIVED from lives in
#: ``strategy_core_preflight``; today that bound still comes from the hourly job.
CORE_QUOTE_REFRESH_INTERVAL_MINUTES: Final[int] = 5
JOB_RETRY_DEFERRED = "retry_deferred_recommendations"
JOB_MONITOR_POSITIONS = "monitor_positions"
JOB_PORTFOLIO_EOD_SNAPSHOT = "portfolio_eod_snapshot"
JOB_ACCOUNT_RECONCILIATION_CHECK = "account_reconciliation_check"
# Manual-trigger-only (triangle, like sec_rebuild): full-range Frankfurter
# historical FX backfill into fx_rates_daily. Not in SCHEDULED_JOBS — the
# eod-snapshot job self-backfills on first run; this is the operator re-run.
JOB_FX_HISTORY_BACKFILL = "fx_history_backfill"
# Risk metrics (#591 PR-B). Orchestrator-driven (DAG layer "risk_metrics",
# dependency on candles) + manual-trigger-only — deliberately NOT in
# SCHEDULED_JOBS (the layer's own weekly cadence + freshness gate the DAG
# walk; a ScheduledJob row would double-fire alongside the orchestrator).
JOB_RISK_METRICS_REFRESH = "risk_metrics_refresh"
# #2009 — deterministic fair-value band recompute. Same orchestrator-driven +
# manual-trigger-only shape as JOB_RISK_METRICS_REFRESH (NOT in SCHEDULED_JOBS;
# the DAG layer's 24h cadence + freshness gate the walk).
JOB_FAIR_VALUE_BAND_REFRESH = "fair_value_band_refresh"
# #2261 — impossible-bar quarantine recompute (phase 0a of #2240). Same
# orchestrator-driven + manual-trigger-only shape as JOB_RISK_METRICS_REFRESH.
# Must follow candles: the verdicts are derived from price_daily and a refresh
# that rewrote bars leaves them describing a series that no longer exists.
JOB_PRICE_QUARANTINE_REFRESH = "price_quarantine_refresh"
# #3040 — the same recompute for the 76M-bar research corpus, which had no job
# at all: two operator scripts were the only callers of run_quarantine, so a
# RULE_SET_VERSION bump left the whole backtest substrate reading zero bars
# until somebody ran one by hand. Orchestrator-driven (DAG layer
# "research_price_quarantine") + manual-trigger-only. NO candles dependency —
# the corpus is two frozen archive files, not a layer any job produces.
JOB_RESEARCH_PRICE_QUARANTINE_REFRESH = "research_price_quarantine_refresh"
# #2394 §3.1 — the daily signal scan. SCHEDULED (not orchestrator-driven): its
# "after the candle refresh" prerequisite is structural rather than a DAG edge —
# if candles have not moved, the frontier has not moved, and the watermark makes
# the run a no-op. See app/services/strategy_signal_scan.py.
JOB_STRATEGY_SIGNAL_SCAN = "strategy_signal_scan"
# #2474 — bounded forward outcome resolver. Shares ``strategy_scan`` so it
# cannot race the signal producer or retention while selecting immutable fills.
JOB_STRATEGY_OUTCOME_RESOLUTION = "strategy_outcome_resolution"
# #2448 — range-partition retention. Shares ``strategy_scan`` so a partition
# cannot be dropped while the scanner is inserting into it.
JOB_STRATEGY_OBSERVATION_RETENTION = "strategy_observation_retention"
# #2477 -- prospective, bounded eToro intraday research collection.  Shares
# the provider lane (not strategy_scan): the eToro client's request floor is
# the rate budget, while the storage writer carries its own tier locks.
JOB_STRATEGY_INTRADAY_HARVEST = "strategy_intraday_harvest"
# #2507 — primary-source Nasdaq halt state. Safety input only: a fresh
# snapshot can refuse an order but can never create trading authority.
JOB_STRATEGY_HALT_FEED_REFRESH = "strategy_halt_feed_refresh"
# #2574 — one bounded official daily Cboe VIX context refresh.
JOB_CBOE_VIX_REFRESH = "cboe_vix_refresh"
# #2912 — immutable public reference datasets used to validate factor
# construction and supply macro context. Separate invokers preserve each
# source's refresh receipt; one shared low-volume lane serialises their jobs.
JOB_FRENCH_REFERENCE_REFRESH = "french_reference_refresh"
JOB_AQR_REFERENCE_REFRESH = "aqr_reference_refresh"
JOB_FRED_REFERENCE_REFRESH = "fred_reference_refresh"
# #3623 — global-q q5 and JKP factor returns, same shared reference lane.
JOB_FACTOR_LIBRARY_REFERENCE_REFRESH = "factor_library_reference_refresh"
# #3622 — daily forward archive of IBKR's public borrow file (no history exists upstream).
JOB_IBKR_BORROW_ARCHIVE = "ibkr_borrow_archive"
# #3740 slice F — daily raw capture of eToro's public dividend calendar page (no archive exists upstream).
JOB_ETORO_DIVIDEND_CALENDAR_CAPTURE = "etoro_dividend_calendar_capture"
# #3616 slice 3b — Bank of England XUDLUSS tax FX source, verified against the GOV.UK bank-holiday calendar.
JOB_TAX_FX_REFRESH = "tax_fx_refresh"
JOB_TAX_BROKER_EVIDENCE_REFRESH = "tax_broker_evidence_refresh"
# #3841 slice 2 — point-in-time market cap steps on a measured price basis.
JOB_MARKET_CAP_PIT_REBUILD = "market_cap_pit_rebuild"
# #3714 — sole writer of sec_filing_manifest.accepted_at, from the EDGAR header.
JOB_SEC_ACCEPTANCE_REFILL = "sec_acceptance_refill"
# #2450 — bounded demo execution/reconciliation/owned-position health loop.
JOB_STRATEGY_PAPER_CYCLE = "strategy_paper_cycle"
# #2942 half 2 slice B — ask the broker about recommendation orders stuck at
# `pending`. Until this consumer existed nothing looked at such a row again,
# while `idx_orders_recommendation_open_attempt` kept the recommendation
# unsubmittable for ever. Informational (`lookup_order`); mutates no broker
# state and must never reach a method that does.
JOB_RECOMMENDATION_ORDER_RECONCILE = "recommendation_order_reconcile"
#: Poll verdicts that are work the job COULD NOT DO, not outcomes it produced —
#: so they belong on ``JobProgress.errors``, whose non-zero value degrades the
#: run (#3189). On the outcome axis a run in which EVERY row hit one of these
#: and nothing resolved would still record ``success``, which is the #2218
#: shape. Named here rather than inline so the wiring is assertable without
#: credentials, a broker and a database
#: (``tests/test_order_client.py::TestContainedPollErrorsAreNotSilent``).
#:
#:   poll_error          -- an unpredicted exception the batch contained.
#:   identity_mismatch   -- the broker answered about a DIFFERENT order, a
#:                          violation of the contract the whole path rests on.
#:   environment_mismatch-- the row was submitted to another broker environment,
#:                          so this process refuses to look it up. ⚠ It is an
#:                          ERROR and not an expected refusal (Codex ckpt-2, P1):
#:                          the row still holds a submission claim and nothing
#:                          will resolve it while the deployment points
#:                          elsewhere, so "correctly declined" and "silently
#:                          stalled" are the same state and the operator has to
#:                          see it.
RECONCILE_ERROR_VERDICTS: Final[tuple[str, ...]] = (
    "poll_error",
    "identity_mismatch",
    "environment_mismatch",
)
# #2603 item 3 step 3b-3 — observe the core sleeve and store one rebalance
# verdict. Produces submission-gate INPUT, never authority: nothing invokes
# the gate, and the only provider call is informational.
JOB_CORE_REBALANCE_OBSERVATION = "core_rebalance_observation"
# #3359 — the core sleeve rebalances itself: once per US session, demo-only,
# through the same executor as the attended endpoint. The ACTING consumer of
# the submission gate that the observation above only feeds.
JOB_CORE_REBALANCE_EXECUTION = "core_rebalance_execution"
# #3381 — the forward-only eToro crowd-positioning record. eToro serves no
# history for it, so a day this job does not run is a day the dataset lacks.
JOB_ETORO_CROWD_SNAPSHOT = "etoro_crowd_snapshot"
# #3381 slice 2 — the forward-only top-investor cohort record (ranking + live
# positions). Same reason as above: eToro serves no position history.
JOB_ETORO_INVESTOR_SNAPSHOT = "etoro_investor_snapshot"
# #189 Track 2 — daily trader discovery (people/search), per-trader stats snapshots and gain series.
JOB_COPY_TRADER_DISCOVERY = "copy_trader_discovery"
# #3381 slice 3 — the forward-only daily record of rates, eligibility (incl. x1
# short availability) and what-if open costs. eToro serves no history for any of them.
JOB_ETORO_PERISHABLES_SNAPSHOT = "etoro_perishables_snapshot"
# #3545 — hourly eToro bid/ask for the validated universe while the NYSE session is open.
JOB_ETORO_SESSION_RATES_CAPTURE = "etoro_session_rates_capture"
# #3740 slice F — daily raw capture of eToro's official closing prices (no history served upstream).
JOB_ETORO_CLOSING_PRICE_CAPTURE = "etoro_closing_price_capture"
# #3471 — the AI-discretionary-v1 demo trial: the after-close decision run (claim, pack, one
# tool-less model call, one-transaction publish) and the in-session execution of its legs.
JOB_AI_TRIAL_DECISION_RUN = "ai_trial_decision_run"
JOB_AI_TRIAL_EXECUTE = "ai_trial_execute"
JOB_AI_TRIAL_FUND_DECISION_RUN = "ai_trial_fund_decision_run"
# #2842 — ranking-pot-v1's monthly rebalance: its own scoring run and the published input snapshot.
JOB_RANKING_POT_REBALANCE = "ranking_pot_rebalance"
# #2842 — ranking-pot-v1's online step: the shadow and the K controls advanced one session at a time.
JOB_RANKING_POT_STEP = "ranking_pot_step"
# #2842 — ranking-pot-v1's executed-book entries, submitted to demo on the target session.
JOB_RANKING_POT_EXECUTE = "ranking_pot_execute"
JOB_MOMENTUM_BOOK = "momentum_book"
# #3592 — ranking-pot-v2's monthly rebalance (shadow-only; v1's orchestration copied, v2's factor gates and snapshot).
JOB_RANKING_POT_V2_REBALANCE = "ranking_pot_v2_rebalance"
# #3592 — ranking-pot-v2's online step: shadow, controls, variant and the v1-reference book.
JOB_RANKING_POT_V2_STEP = "ranking_pot_v2_step"
# #2603 item 2, the revalidation half — re-ask the broker about instruments
# already proved on this account, so a proof does not age past
# CORE_ELIGIBILITY_MAX_AGE with no producer to renew it. Informational
# (check_instrument_eligibility) and NON-WIDENING: only instruments already in
# strategy_core_eligibility_proofs.
JOB_CORE_ELIGIBILITY_REFRESH = "core_eligibility_refresh"
# #2843 — the policy approver. Advances each eligible strategy by at most one
# stage when the mandate carries approval_mode='autonomous'. Reads a flag and
# calls the existing evidence-bound path; evaluates no evidence of its own.
JOB_STRATEGY_AUTONOMOUS_PROMOTION = "strategy_autonomous_promotion"
# #2394 §3.2 — the backtest run. MANUAL-TRIGGER-ONLY, and NOT because it is
# expensive: half an hour is a scheduled job's workload. The reasons are
# governance — criterion 5 requires a hold-out purpose a cron fire cannot
# supply, and a stored row is meaningless if its identity moved between runs.
# Source-lock "strategy_backtest" in MANUAL_TRIGGER_JOB_SOURCES; params in
# MANUAL_TRIGGER_JOB_METADATA. See app/services/backtest_run.py.
JOB_STRATEGY_BACKTEST_RUN = "strategy_backtest_run"
JOB_ATTRIBUTION_SUMMARY = "attribution_summary"
JOB_WEEKLY_REPORT = "weekly_report"
# JOB_WEEKLY_COVERAGE_AUDIT + JOB_WEEKLY_COVERAGE_REVIEW retired in Chunk 2 of
# the 2026-04-19 research-tool refocus; their work is now part of
# JOB_FUNDAMENTALS_SYNC. See docs/superpowers/specs/2026-04-19-research-tool-refocus.md.
JOB_MONTHLY_REPORT = "monthly_report"
JOB_SEED_COST_MODELS = "seed_cost_models"
JOB_DAILY_FINANCIAL_FACTS = "daily_financial_facts"
JOB_RAW_DATA_RETENTION_SWEEP = "raw_data_retention_sweep"
JOB_FINANCIAL_FACTS_RETENTION_SWEEP = "financial_facts_retention_sweep"
# #1564 — daily pg_database_size snapshot into pg_size_sample, read by the
# postgres-health db_size_growth_7d trend signal. Own ``db_size_sample`` lane.
JOB_PG_SIZE_SAMPLE = "pg_size_sample"
# #1788 (#677 Part B) — event-driven fundamentals catch-up. The seed derives
# the next expected 10-Q/10-K window per high-value instrument; the poller
# force-refreshes fundamentals the moment that filing appears (own
# ``sec_expected_filings`` lane).
JOB_EXPECTED_FILINGS_SEED = "expected_filings_seed"
JOB_EXPECTED_FILINGS_POLLER = "expected_filings_poller"
# #1013 — one-shot retroactive cleanup of skip-tier filing_events rows.
# Manual-trigger-only (NOT in SCHEDULED_JOBS): a one-shot delete must
# never auto-fire. Source-lock binding in MANUAL_TRIGGER_JOB_SOURCES,
# params (none) in MANUAL_TRIGGER_JOB_METADATA.
JOB_FILING_EVENTS_SKIP_TIER_CLEANUP = "filing_events_skip_tier_cleanup"
# #1014 — raw-payload retention sweep (manual-trigger-only triangle,
# same shape as filing_events_skip_tier_cleanup). dry_run param in
# MANUAL_TRIGGER_JOB_METADATA; own lane in MANUAL_TRIGGER_JOB_SOURCES.
JOB_RAW_PAYLOAD_RETENTION_SWEEP = "raw_payload_retention_sweep"
JOB_ORPHAN_TEST_DB_REAP = "orphan_test_db_reap"
JOB_LIVENESS_WATCHDOG = "jobs_liveness_watchdog"
JOB_RETRY_SWEEPER = "jobs_retry_sweeper"
JOB_ORCHESTRATOR_FULL_SYNC = "orchestrator_full_sync"
JOB_ORCHESTRATOR_HIGH_FREQUENCY_SYNC = "orchestrator_high_frequency_sync"
JOB_FUNDAMENTALS_SYNC = "fundamentals_sync"
JOB_SEC_BUSINESS_SUMMARY_BOOTSTRAP = "sec_business_summary_bootstrap"
# #3518 — MD&A text (10-K Item 7 / 10-Q Part I Item 2) of each tradable US name's current periodic report, the
# store the fund-v1 `mdna` pack block reads.
JOB_SEC_PERIODIC_REPORT_SECTIONS = "sec_periodic_report_sections"
JOB_SEC_DPS_INLINE_SCALE_SCAN = "sec_dps_inline_scale_scan"
JOB_SEC_INSIDER_TRANSACTIONS_INGEST = "sec_insider_transactions_ingest"
JOB_SEC_INSIDER_TRANSACTIONS_BACKFILL = "sec_insider_transactions_backfill"
JOB_SEC_FORM3_INGEST = "sec_form3_ingest"
JOB_SEC_DEF14A_INGEST = "sec_def14a_ingest"
JOB_SEC_DEF14A_BOOTSTRAP = "sec_def14a_bootstrap"
JOB_DEF14A_RECIPIENT_SUPPRESSIONS = "def14a_recipient_suppressions"
JOB_DRS_DISCLOSURE_REFRESH = "drs_disclosure_refresh"
JOB_SEC_8K_EVENTS_INGEST = "sec_8k_events_ingest"
JOB_SEC_FILING_DOCUMENTS_INGEST = "sec_filing_documents_ingest"
JOB_CUSIP_EXTID_SWEEP = "cusip_extid_sweep"
JOB_BLOCKHOLDER_LINK_SWEEP = "blockholder_link_sweep"
JOB_OWNERSHIP_OBSERVATIONS_SYNC = "ownership_observations_sync"
JOB_OWNERSHIP_OBSERVATIONS_BACKFILL = "ownership_observations_backfill"
JOB_SEC_13F_FILER_DIRECTORY_SYNC = "sec_13f_filer_directory_sync"
JOB_SEC_13F_QUARTERLY_SWEEP = "sec_13f_quarterly_sweep"
JOB_SEC_13F_NOTICE_SYNC = "sec_13f_notice_sync"
JOB_INSTITUTIONAL_13F_NOTICE_BACKFILL = "institutional_13f_notice_backfill"
JOB_SEC_NPORT_FILER_DIRECTORY_SYNC = "sec_nport_filer_directory_sync"
JOB_SEC_N_PORT_INGEST = "sec_n_port_ingest"
JOB_NCEN_CLASSIFIER = "ncen_classifier_yearly"
JOB_CUSIP_UNIVERSE_BACKFILL = "cusip_universe_backfill"
JOB_EXCHANGES_METADATA_REFRESH = "exchanges_metadata_refresh"
JOB_ETORO_LOOKUPS_REFRESH = "etoro_lookups_refresh"
# #873 — manifest worker tick. Drains pending + retryable
# ``sec_filing_manifest`` rows by dispatching the registered parser
# for each row's source. Cadence is frequent (every 5 min) so atom-
# discovered + per-CIK-polled new accessions are parsed promptly.
JOB_SEC_MANIFEST_WORKER = "sec_manifest_worker"
# #1131 — one-shot sweep that tombstones manifest rows stuck in
# ``failed`` with a pre-#1131-shape ``upsert error:...`` message older
# than 24h. Stops the legacy retry loop that hammered SEC every hour
# for deterministic constraint violations on Form 4 / 8-K / 13D/G /
# DEF 14A ingest. Operator-triggered + auto-fires once per day until
# the legacy backlog drains.
JOB_SEC_MANIFEST_TOMBSTONE_STALE = "sec_manifest_tombstone_stale"
# #1686 — daily bulk pre-retention tombstone sweep. Tombstones pending
# manifest rows older than their source's PRE-FETCH retention cutoff
# (Form 4 / 13D / 13G only) in bulk SQL, so the worker's scarce per-tick
# budget is spent on fetchable rows rather than free no-HTTP tombstones.
# catch_up_on_boot clears the standing backlog on first restart.
JOB_SEC_MANIFEST_PRE_RETENTION_SWEEP = "sec_manifest_pre_retention_sweep"

# PR1c #1064 — promoted from bespoke wrappers in
# ``app/services/bootstrap_orchestrator.py``. Each is now a registered
# ``JobInvoker`` (params-aware) so bootstrap dispatch and operator
# manual-trigger share a single body. The bootstrap stage spec
# carries the per-stage hardcoded values via ``StageSpec.params``.
JOB_FILINGS_HISTORY_SEED = "filings_history_seed"
JOB_SEC_FIRST_INSTALL_DRAIN = "sec_first_install_drain"
# #1174 — dedicated MF directory refresh + N-CSR fund-scoped bootstrap drain.
JOB_MF_DIRECTORY_SYNC = "mf_directory_sync"
JOB_SEC_N_CSR_BOOTSTRAP_DRAIN = "sec_n_csr_bootstrap_drain"
# #1233 PR-1b — OpenFIGI CUSIP resolver post-bulk sweep stage (S13).
# Owns the dedicated ``openfigi`` Lane (cap=1). Walks bulk-source
# rows in ``unresolved_13f_cusips`` and promotes resolvable ones into
# ``external_identifiers`` (provider='openfigi'). Writes
# ``bootstrap_runs.coverage_floor_met`` informationally post-sweep.
JOB_CUSIP_RESOLVER_POST_BULK_SWEEP = "cusip_resolver_post_bulk_sweep"

# #1155 — Layer 1 / 2 / 3 freshness redesign wiring + sec_rebuild
# manual triage. Implementation entrypoints existed since #867/#868/#870
# (Layer wrappers) and the #863-#873 spec (sec_rebuild) but were never
# registered with _INVOKERS or SCHEDULED_JOBS until this PR.
JOB_SEC_ATOM_FAST_LANE = "sec_atom_fast_lane"
JOB_SEC_DAILY_INDEX_RECONCILE = "sec_daily_index_reconcile"
JOB_SEC_PER_CIK_POLL = "sec_per_cik_poll"
JOB_SEC_MASTER_IDX_QUARTERLY_SWEEP = "sec_master_idx_quarterly_sweep"
# #1415 — bootstrap-only recent-window gap-close (filing-metadata scoped).
JOB_SEC_MASTER_IDX_GAP_CLOSE = "sec_master_idx_gap_close"
JOB_SEC_REBUILD = "sec_rebuild"
JOB_FINRA_SHORT_INTEREST_REFRESH = "finra_short_interest_refresh"
JOB_FINRA_REGSHO_DAILY_REFRESH = "finra_regsho_daily_refresh"
# #3543 — daily engine-book risk snapshot vs mandate (measurement only).
JOB_ENGINE_BOOK_RISK_SNAPSHOT = "engine_book_risk_snapshot"
# #3614 slice 3 — monthly recorded kill-switch drill (sandbox: never commits a kill-switch change).
JOB_KILL_SWITCH_DRILL = "kill_switch_drill"

# #1233 PR-8 — Daily bulk-archive refresh (ETag-conditional).
# Closes the post-bootstrap freshness drift: bulk archives are
# downloaded ONLY at bootstrap time today, then stale forever.
# Each invoker HEADs the SEC URL, compares against the local
# ``.zip.etag`` sidecar, and re-downloads only when changed.
# Bootstrap-fenced — skips while ``bootstrap_state.status='running'``.
# Lane = ``sec_bulk_download`` (disjoint from sec_rate by host
# resource profile — these are large fixed-URL downloads).
JOB_SEC_SUBMISSIONS_BULK_REFRESH = "sec_submissions_bulk_refresh"
JOB_SEC_COMPANYFACTS_BULK_REFRESH = "sec_companyfacts_bulk_refresh"
JOB_SEC_QUARTERLY_DATASETS_BULK_REFRESH = "sec_quarterly_datasets_bulk_refresh"

# ---------------------------------------------------------------------------
# Prerequisite checks
# ---------------------------------------------------------------------------
#
# Each returns (met: bool, reason: str).  The reason is recorded in the
# job_runs.error_msg column when the job is skipped and in the boot
# catch-up summary log line.


def _exists(conn: psycopg.Connection[Any], sql: psycopg.sql.SQL) -> bool:
    """Run a ``SELECT EXISTS(...)`` query and return the boolean result.

    Uses an explicit ``tuple_row`` factory so the result is always
    positional, regardless of the connection-level ``row_factory``.
    """
    with conn.cursor(row_factory=psycopg.rows.tuple_row) as cur:
        row = cur.execute(sql).fetchone()
    return row is not None and bool(row[0])


def _has_coverage_tier12(conn: psycopg.Connection[Any]) -> PrerequisiteResult:
    """True if at least one Tier 1 or Tier 2 coverage row exists."""
    if _exists(conn, psycopg.sql.SQL("SELECT EXISTS(SELECT 1 FROM coverage WHERE coverage_tier IN (1, 2))")):
        return (True, "")
    return (False, "no Tier 1/2 coverage rows")


def _has_any_coverage(conn: psycopg.Connection[Any]) -> PrerequisiteResult:
    """True if the coverage table has at least one row."""
    if _exists(conn, psycopg.sql.SQL("SELECT EXISTS(SELECT 1 FROM coverage)")):
        return (True, "")
    return (False, "coverage table is empty")


def _has_scores(conn: psycopg.Connection[Any]) -> PrerequisiteResult:
    """True if at least one score row exists."""
    if _exists(conn, psycopg.sql.SQL("SELECT EXISTS(SELECT 1 FROM scores)")):
        return (True, "")
    return (False, "no scores rows")


def _has_scoreable_instruments(conn: psycopg.Connection[Any]) -> PrerequisiteResult:
    """True if at least one tradable instrument has data to score.

    Mirrors the eligibility query in compute_rankings (scoring.py) so the
    prerequisite passes if and only if scoring would find at least one
    instrument to score.  This replaces _has_scores for
    morning_candidate_review to break the bootstrap deadlock where
    scoring cannot run because no scores exist yet.

    Must include the #268 analysability gate — coverage.filings_status =
    'analysable' — to stay in lockstep with compute_rankings. Otherwise
    the prerequisite could report "scoreable" while the downstream query
    filters every candidate out, producing a confusing empty-scoring run.
    """
    if _exists(
        conn,
        psycopg.sql.SQL(
            """
            SELECT EXISTS(
                SELECT 1
                FROM instruments i
                JOIN coverage c ON c.instrument_id = i.instrument_id
                WHERE i.is_tradable = TRUE
                  AND c.filings_status = 'analysable'
                  AND (
                      EXISTS (SELECT 1 FROM theses t WHERE t.instrument_id = i.instrument_id)
                      OR EXISTS (SELECT 1 FROM financial_periods f
                              WHERE f.instrument_id = i.instrument_id AND f.period_type IN ('Q1', 'Q2', 'Q3', 'Q4')
                                AND f.superseded_at IS NULL AND f.normalization_status = 'normalized')
                      OR EXISTS (SELECT 1 FROM price_daily p WHERE p.instrument_id = i.instrument_id)
                  )
            )
            """
        ),
    ):
        return (True, "")
    return (False, "no scoreable instruments")


def _llm_provider_resolvable(conn: psycopg.Connection[Any]) -> PrerequisiteResult:
    """True when the configured LLM provider can be constructed (#1919 PR-B).

    The local-first ``openai_compatible`` default always resolves (no key
    needed — Ollama ignores it); only ``llm_provider='anthropic'`` with no
    ``ANTHROPIC_API_KEY`` fails. Construction is config resolution plus, on
    a LOCAL endpoint, at most ONE cached ``/api/version`` probe per process
    (#2431 — it decides whether the endpoint is Ollama, which decides whether
    ``num_ctx`` can be set at all). ⚠ The probe cannot turn this config gate
    into a connectivity gate: it swallows every transport error and falls back
    to the OpenAI provider, so an unreachable server resolves clients exactly
    as before rather than raising here. ``RuntimeConfigCorrupt`` deliberately
    propagates so a corrupt config surfaces as a failure, never a silent skip
    (fail closed, PR-A contract).
    """
    try:
        make_llm_clients(conn)
    except LLMProviderNotConfigured as exc:
        # Marker-wrapped so the scheduled-fire path's record_job_skip row
        # classifies as PREREQ_SKIP (fresh_by_audit counts ONLY marked
        # skips — types.py:PREREQ_SKIP_MARKER) — identical classification
        # to the in-body manual-path guard, which applies the same marker
        # via _record_prereq_skip. Codex ckpt-2 finding.
        return (False, prereq_skip_reason(str(exc)))
    return (True, "")


def _all_of(*prereqs: PrerequisiteFn) -> PrerequisiteFn:
    """Compose multiple prerequisite checks into a single one.

    Returns ``(True, "")`` only if every wrapped check returns
    ``(True, "")``. The first failing check's reason is returned
    so the operator sees a deterministic explanation rather than a
    concatenation that mutates with check order.
    """

    def composed(conn: psycopg.Connection[Any]) -> PrerequisiteResult:
        for check in prereqs:
            met, reason = check(conn)
            if not met:
                return (False, reason)
        return (True, "")

    return composed


def _bootstrap_complete(conn: psycopg.Connection[Any]) -> PrerequisiteResult:
    """True if first-install bootstrap has finalised in the ``complete`` state.

    Spec: docs/superpowers/specs/2026-05-07-first-install-bootstrap.md.

    Returns ``(False, ...)`` while bootstrap is ``pending``,
    ``running``, or ``partial_error`` so dependent SEC / fundamentals
    / orchestrator-DAG jobs stay quiet against an empty / half-populated
    DB. Operator releases the gate by either:

      1. Running the bootstrap from the admin panel until every stage
         is ``success``, OR
      2. Pressing "Mark complete" after manually fixing the cause of
         a stage failure.

    Per #719 the connection is opened by the caller (catch-up /
    scheduled-fire path) and closed after the check.
    """
    if _exists(
        conn,
        psycopg.sql.SQL("SELECT EXISTS(SELECT 1 FROM bootstrap_state WHERE id = 1 AND status = 'complete')"),
    ):
        return (True, "")
    return (False, "first-install bootstrap not complete; visit /admin to run")


_NEW_YORK = ZoneInfo("America/New_York")

#: #3529 — the AI trial's decision window. It opens at the frozen 23:30 UTC fire, after the close
#: in both EDT (20:00) and EST (21:00) and after the 21:52 crowd snapshot the run reads, and runs
#: until New York midnight of that same New York evening (04:00 UTC in EDT, 05:00 in EST). On a
#: session night that is where the job body starts refusing ``target_session_date``.
AI_TRIAL_DECISION_WINDOW_OPENS: Final = dt_time(23, 30)
#: The retry interval inside the window: fires at :00 and :30, so the first is the frozen 23:30.
AI_TRIAL_DECISION_RETRY_MINUTES: Final = 30
#: The fund-v1 decision job's daily fire (#3515): 15 minutes after v1's window opens.
AI_TRIAL_FUND_DECISION_FIRE: Final = dt_time(23, 45)
#: #2842 — the ranking pot's hourly fire minute: a copy of ``ranking_pot_job.FIRE_MINUTE`` (policy-hashed
#: there; ``tests/test_ranking_pot_job.py`` pins the two equal). Kept here so importing the scheduler
#: does not import the pot's policy hash.
RANKING_POT_FIRE_MINUTE: Final = 40
#: #2842 slice 6a — the step job's hourly minute. Not policy-relevant: a session is stepped once it is due and its
#: gate passes, at whichever fire first sees that; the minute only keeps it clear of the rebalance (:40) on the lane.
RANKING_POT_STEP_FIRE_MINUTE: Final = 10
#: #2842 slice 5b — the pot's entry fire minute (the window itself is the executor's, policy-hashed).
RANKING_POT_EXECUTE_FIRE_MINUTE: Final = 5
#: #3822 — :10, clear of `ranking_pot_execute` (:05) and `ai_trial_execute` (:00) on the paper lane.
MOMENTUM_BOOK_FIRE_MINUTE: Final = 10
#: #3592 — ranking-pot-v2's hourly rebalance minute: a copy of ``ranking_pot_v2_job.FIRE_MINUTE`` (policy-hashed there;
#: ``tests/test_ranking_pot_v2_job.py`` pins the two equal). After v1's :40 on the same lane (v2 spec §4).
RANKING_POT_V2_FIRE_MINUTE: Final = 50
#: #3592 slice 4a — v2's step minute. Not policy-relevant (v1's step reasoning): a session is stepped at whichever fire
#: first finds it due; :25 keeps it clear of v1's :05 / :10 / :40 and v2's :50 on the lane.
RANKING_POT_V2_STEP_FIRE_MINUTE: Final = 25


def ai_trial_decision_window_open(now: datetime) -> bool:
    """Whether ``now`` falls between the latest 23:30 UTC opening and the end of that opening's
    New York date. Both ends are derived from ``AI_TRIAL_DECISION_WINDOW_OPENS``, so moving it
    moves the window, never desynchronises it."""
    if now.tzinfo is None:
        raise ValueError("the AI-trial decision window requires an aware datetime")
    utc = now.astimezone(UTC)
    opened = datetime.combine(utc.date(), AI_TRIAL_DECISION_WINDOW_OPENS, tzinfo=UTC)
    if opened > utc:
        opened -= timedelta(days=1)
    # Holds because 23:30 UTC is always New York evening (19:30 EDT / 18:30 EST): the opening's
    # New York date ends at the next New York midnight, hours before the next opening, so the
    # match is true from the opening to that midnight and false through the New York daytime.
    return utc.astimezone(_NEW_YORK).date() == opened.astimezone(_NEW_YORK).date()


def _ai_trial_decision_in_window(_conn: psycopg.Connection[Any]) -> PrerequisiteResult:
    """The decision job retries through its window (#3529); outside it a fire is a no-op."""
    if not ai_trial_decision_window_open(datetime.now(tz=UTC)):
        return (False, "outside the AI-trial decision window (23:30 UTC to New York midnight)")
    return (True, "")


def _strategy_intraday_collection_window_open(now: datetime) -> bool:
    """Whether a scheduled harvest can collect a newly completed US bar.

    The provider returns extended-hours candles, but this evidence panel owns
    NYSE regular-session bars only.  Start at 09:35 ET, after the first 5m bar
    can have completed, and leave ten minutes after the regular/early close for
    provider publication lag.  Manual ``Run now`` bypasses prerequisites, so an
    operator can still repair a gap outside this automatic request window.
    """
    if now.tzinfo is None:
        raise ValueError("intraday collection window requires an aware datetime")
    local = now.astimezone(_NEW_YORK)
    status = us_market_status(local.date())
    if status == "closed":
        return False
    minute = local.hour * 60 + local.minute
    close_minute = 13 * 60 if status == "half_day" else 16 * 60
    return 9 * 60 + 35 <= minute <= close_minute + 10


def _strategy_intraday_collection_due(conn: psycopg.Connection[Any]) -> PrerequisiteResult:
    """Gate automatic provider calls to bootstrap-complete US sessions."""
    bootstrap_met, reason = _bootstrap_complete(conn)
    if not bootstrap_met:
        return (False, reason)
    if not _strategy_intraday_collection_window_open(datetime.now(tz=UTC)):
        return (False, "outside the completed US regular-session bar collection window")
    return (True, "")


def _strategy_halt_collection_window_open(now: datetime) -> bool:
    """Bound automatic halt polling to the US pre-open/RTH safety window."""
    if now.tzinfo is None:
        raise ValueError("halt collection window requires an aware datetime")
    local = now.astimezone(_NEW_YORK)
    status = us_market_status(local.date())
    if status == "closed":
        return False
    minute = local.hour * 60 + local.minute
    close_minute = 13 * 60 if status == "half_day" else 16 * 60
    return 9 * 60 <= minute <= close_minute + 15


def _strategy_halt_collection_due(conn: psycopg.Connection[Any]) -> PrerequisiteResult:
    """Gate scheduled polls while manual repair remains available off-hours."""
    bootstrap_met, reason = _bootstrap_complete(conn)
    if not bootstrap_met:
        return (False, reason)
    if not _strategy_halt_collection_window_open(datetime.now(tz=UTC)):
        return (False, "outside the US pre-open/regular-session halt safety window")
    return (True, "")


def _nyse_session_open_now(_conn: psycopg.Connection[Any]) -> PrerequisiteResult:
    """#3545: the NYSE regular session is open now (the job re-checks it in its body)."""
    if not session_open(datetime.now(tz=UTC)):
        return (False, "the NYSE regular session is not open")
    return (True, "")


def _has_actionable_recommendations(conn: psycopg.Connection[Any]) -> PrerequisiteResult:
    """True if at least one proposed or approved recommendation exists."""
    if _exists(
        conn,
        psycopg.sql.SQL("SELECT EXISTS(SELECT 1 FROM trade_recommendations WHERE status IN ('proposed', 'approved'))"),
    ):
        return (True, "")
    return (False, "no proposed or approved recommendations")


def _has_pending_recommendation_orders(conn: psycopg.Connection[Any]) -> PrerequisiteResult:
    """True if a recommendation order is waiting on a broker verdict (#2942).

    Gates the poller so a dormant path spends no lane time and no share of the
    eToro request budget.

    ⚠⚠ **Calls the service's own counter rather than mirroring its SQL**, unlike
    the prerequisites above it. An inlined copy drifted within one PR (#3168
    review): the park column landed in the service's predicate and not here, so
    every parked row would have kept this gate open and fired the job hourly for
    ever to select nothing — precisely the unbounded polling the park exists to
    stop. A prerequisite that can disagree with the selection it guards is worse
    than no prerequisite, because it looks like a bound.

    Imported locally, matching every job body in this module: the scheduler must
    stay importable without pulling the execution stack in at module load.
    """
    from app.services.order_client import count_pending_recommendation_orders

    if count_pending_recommendation_orders(conn) > 0:
        return (True, "")
    return (False, "no pending recommendation orders awaiting a broker verdict")


def _has_deferred_recommendations(conn: psycopg.Connection[Any]) -> PrerequisiteResult:
    """True if at least one timing_deferred BUY/ADD recommendation exists."""
    if _exists(
        conn,
        psycopg.sql.SQL(
            "SELECT EXISTS(SELECT 1 FROM trade_recommendations "
            "WHERE status = 'timing_deferred' AND action IN ('BUY', 'ADD'))"
        ),
    ):
        return (True, "")
    return (False, "no timing_deferred BUY/ADD recommendations")


def _has_open_positions(conn: psycopg.Connection[Any]) -> PrerequisiteResult:
    """True if at least one open position exists."""
    if _exists(
        conn,
        psycopg.sql.SQL("SELECT EXISTS(SELECT 1 FROM positions WHERE current_units > 0)"),
    ):
        return (True, "")
    return (False, "no open positions")


def _has_tier1_stale_theses(conn: psycopg.Connection[Any]) -> PrerequisiteResult:
    """True if at least one Tier 1 instrument exists (thesis staleness is checked by the job itself)."""
    if _exists(conn, psycopg.sql.SQL("SELECT EXISTS(SELECT 1 FROM coverage WHERE coverage_tier = 1)")):
        return (True, "")
    return (False, "no Tier 1 instruments")


def _has_tier1_coverage(conn: psycopg.Connection[Any]) -> PrerequisiteResult:
    """True if at least one instrument has Tier 1 coverage."""
    if _exists(conn, psycopg.sql.SQL("SELECT EXISTS(SELECT 1 FROM coverage WHERE coverage_tier = 1)")):
        return (True, "")
    return (False, "no Tier 1 instruments yet")


def _has_attributions(conn: psycopg.Connection[Any]) -> PrerequisiteResult:
    """True if at least one attributed position exists."""
    if _exists(conn, psycopg.sql.SQL("SELECT EXISTS(SELECT 1 FROM return_attribution)")):
        return (True, "")
    return (False, "no attributed positions yet")


def _has_positions_or_attributions(conn: psycopg.Connection[Any]) -> PrerequisiteResult:
    """True if there are open positions or any attributed positions."""
    if _exists(
        conn,
        psycopg.sql.SQL(
            "SELECT EXISTS(SELECT 1 FROM positions WHERE current_units > 0) OR EXISTS(SELECT 1 FROM return_attribution)"
        ),
    ):
        return (True, "")
    return (False, "no positions or attributions to report on")


# Declared schedule. Hours/minutes are deliberate-but-arbitrary placeholders
# until APScheduler is wired — the values are stable enough for operator UI
# planning but should not be treated as the live truth. See module docstring.
SCHEDULED_JOBS: list[ScheduledJob] = [
    # -- Orchestrator triggers (Phase 4 — replaces 12 legacy cron jobs) --
    # Single daily full-DAG sync at 03:00 UTC. The orchestrator plans
    # which layers are stale and refreshes only those, in topological
    # order. Replaces the 12 removed legacy entries that mapped to
    # non-empty JOB_TO_LAYERS values (see spec §4.5). The 13th in-DAG
    # adapter is nightly_universe_sync, which was already on-demand
    # only before Phase 4 — it remains in _INVOKERS for the Admin UI.
    ScheduledJob(
        name=JOB_ORCHESTRATOR_FULL_SYNC,
        display_name="Orchestrator full sync",
        source="db",
        description="Orchestrator full sync — walks the DAG and refreshes stale layers.",
        cadence=Cadence.daily(hour=3, minute=0),
        # Never catch up on boot. A full sync runs ~45min (research refresh
        # dominates) and holds DB connections the HTTP layer needs. Every
        # dev-stack restart would otherwise fire a catch-up and wedge the
        # site until it finishes. If the 03:00 UTC slot is missed, the
        # operator can click "Sync now" in the admin UI.
        catch_up_on_boot=False,
        # #996 — gated until first-install bootstrap is complete. The
        # full-sync DAG walk fires every credential-using and
        # filings-using layer; against an empty DB those layers
        # produce a flood of misleading "instruments=0" log lines.
        prerequisite=_bootstrap_complete,
    ),
    # Every-5-minutes refresh of independent high-frequency layers
    # (portfolio_sync + fx_rates). The orchestrator's partial unique
    # index gate ensures this cannot overlap with a still-running FULL
    # sync — the wrapper catches SyncAlreadyRunning and logs.
    #
    # #1435 — universal-bootstrap-gate carve-out (motivation b, settled-
    # decisions §"Safety-net catch-up gate carve-out"). Without this the
    # broker portfolio + FX dashboard stays blank for the entire multi-
    # hour SEC bootstrap, since the universal gate skips every dispatch
    # path until bootstrap_state='complete'. Portfolio/FX depend only on
    # the eToro universe (available early), not SEC ingestion. Empty-DB
    # safety holds without the gate: the portfolio_sync layer carries
    # requires_layer_initialized=("universe",) so the executor PREREQ_SKIPs
    # it (FK-safe) until the universe commits; fx_rates is independent.
    # catch_up_on_boot=True is required by the carve-out invariant AND
    # fires the job at boot so the dashboard populates immediately. NOTE:
    # this job writes sync_runs (prelude opt-out), so the job_runs-based
    # boot catch-up always treats it as never-run — it therefore fires on
    # every controller boot, not just after a missed window. Intended +
    # bounded (one portfolio + FX fetch per fire).
    ScheduledJob(
        name=JOB_ORCHESTRATOR_HIGH_FREQUENCY_SYNC,
        display_name="Orchestrator high-frequency sync",
        source="db",
        description="Orchestrator high-frequency sync — portfolio_sync + fx_rates every 5 minutes.",
        cadence=Cadence.every_n_minutes(interval=5),
        catch_up_on_boot=True,
        exempt_from_universal_bootstrap_gate=True,
    ),
    # -- Outside-DAG jobs (own cron triggers) ----------------------------
    # These have empty JOB_TO_LAYERS entries and remain independently
    # scheduled; they do not participate in the orchestrator DAG.
    #
    # The count that used to sit in this banner ("5 kept") was the Phase-4
    # migration tally, not a description of the section, and had already
    # drifted well past 5 before #2271 added another. Dropped rather than
    # bumped: a hand-maintained count in a section header is a comment that
    # goes stale on the next append, silently, and nothing reads it.
    ScheduledJob(
        name=JOB_QUOTES_REFRESH,
        display_name="Quote refresh",
        source="etoro_quotes",
        description="Refresh the quotes table for held + benchmark + Tier 1/2 instruments.",
        # Hourly, NOT every_n_minutes, for two reasons. (1) Cadence: hourly is
        # what quote freshness had before #502, and the headless readers are
        # slower than that — the execution guard fires daily, position monitor
        # and portfolio hourly. (2) The #1526/#1527 lane tick-race: a 5-min-
        # aligned slot loses its lane tick to a same-lane every_5min job.
        # #2934 gives this collector its own job-overlap lane as well as a
        # reserved execution slot. The :23 offset remains useful scheduling
        # hygiene, but cannot protect a frozen hourly population from a
        # multi-hour candle sweep. Concurrent market-data calls retain one
        # process-wide HTTP throttle in EtoroMarketDataProvider.
        #
        # Cost: ~1,390 instruments / 50 IDs per rates request = ~28 GETs per
        # fire, i.e. ~0.5 req/min against eToro's 120 GET/min shared market-data
        # budget. Source: the live portal index reverified 2026-08-11 and
        # recorded in docs/etoro-api-reference.md §Rate limits.
        cadence=Cadence.hourly(minute=QUOTES_REFRESH_MINUTE),
        # #2985 — SECOND layer, and deliberately not the fix. The 1-second
        # ``job_defaults`` grace discards a lost-forever evidence bucket on any
        # dispatch delay above a second, and sub-2s misfires are real in this
        # process (``strategy_paper_cycle`` has one at 1.1s). The ceiling is
        # derived from the bucket, not chosen: a fire at :MM is only useful
        # inside its own hour and APScheduler admits while
        # ``now - run_time <= grace``, so the grace must be strictly under the
        # seconds remaining to the hour boundary.
        #
        # ⚠ It would NOT have saved the 2026-09-13 03:00 bucket — that fire was
        # dequeued 2801.5s late, past any within-bucket ceiling. The executor
        # reservation in ``app/jobs/runtime.py`` is what removes that cause;
        # this covers the seconds-scale dispatch delays it cannot.
        #
        # ⚠ It does not GUARANTEE the bucket either: grace gates wrapper
        # admission, and the body then runs a further ~40-90s (n=244: median
        # 40.2s, p95 76.3s), so a very late admission can stamp the next
        # bucket. The insert is ON CONFLICT (instrument_id, sample_bucket) DO
        # NOTHING, so that is wasteful, never corrupting.
        misfire_grace_seconds=hourly_bucket_grace_seconds(QUOTES_REFRESH_MINUTE),
        # Fire on boot when overdue — a process restart otherwise leaves every
        # headless reader on quotes up to an hour old for no reason, and the
        # fetch is bounded (28 GETs).
        catch_up_on_boot=True,
    ),
    ScheduledJob(
        name=JOB_CORE_CANDIDATE_QUOTE_REFRESH,
        display_name="Core candidate quote refresh (#3118)",
        source="etoro_quotes",
        description=(
            "Every five minutes — re-quote ONLY the enabled core mandate's instrument and the "
            "proved core candidates, so a core evaluation inside a venue session is not reading "
            "a price stamped before the open. Writes `quotes` and nothing else."
        ),
        cadence=Cadence.every_n_minutes(interval=CORE_QUOTE_REFRESH_INTERVAL_MINUTES),
        # Same lane as `quotes_refresh` deliberately (#2934 gave that lane to the
        # hourly job so the core-sleeve population could not wait behind the
        # multi-hour candle sweep). This job is ~1 batched GET and ten upserts, so
        # it cannot reintroduce that starvation; and the #1526/#1527 same-lane tick
        # race needs an ALIGNED slot, which :23 against multiples of five is not.
        #
        # Cost: the cohort is ten instruments against `quote_batch_size` 100, so one
        # upstream request per fire — 288/day against eToro's 120-per-60s shared
        # market-data budget. The process-wide HTTP clock in
        # `implementations/etoro.py` still bounds the combined rate.
        #
        # No `prerequisite`: a session predicate on the producer is precisely the
        # coupling #3118 is about, and out-of-session fires are cheap.
        #
        # Grace DERIVED from the interval, never written down: half a period, so a
        # fire can be admitted after a dispatch delay but can never outlive its own
        # slot and run alongside its successor. The delay this absorbs is real and
        # bounded — `quotes_refresh` shares this lane's single permit and its body
        # runs ~40-90s (n=244: median 40.2s, p95 76.3s), so a fire landing during
        # the :23 sweep waits rather than being discarded by the 1-second
        # `job_defaults` grace.
        #
        # ⚠ The COMPOSED worst case, since the two halves are easy to read
        # separately and get wrong (review NITPICK): what the grace has to cover is
        # only the wait to ADMISSION, which is the lanemate's body (p95 76.3s, tail
        # ~90s) plus this job's own dispatch. This job's provider latency is spent
        # AFTER admission and does not consume the grace at all. 150s therefore
        # leaves ~60s over the measured tail. If `quotes_refresh`'s body ever grows
        # past ~150s the right response is a bigger PERMIT count or a lane split —
        # not a wider grace, which would start admitting a fire while its successor
        # is already due.
        misfire_grace_seconds=CORE_QUOTE_REFRESH_INTERVAL_MINUTES * 60 // 2,
        catch_up_on_boot=True,
    ),
    ScheduledJob(
        name=JOB_EXECUTE_APPROVED_ORDERS,
        display_name="Execute approved orders",
        source="etoro",
        description="Guard and execute actionable trade recommendations.",
        cadence=Cadence.daily(hour=6, minute=30),
        prerequisite=_has_actionable_recommendations,
        # Do not fire on cold boot — order execution must only happen at
        # the scheduled time, not as a surprise catch-up hours later.
        catch_up_on_boot=False,
        # #3220 — and the same sentence binds the OTHER way a late run arrives.
        # `catch_up_on_boot=False` closes the boot path and `rearm_on_lost_fire`
        # is left False for the same reason, but neither reaches a fire that was
        # dispatched on time and then waited on the general permit. This job is on
        # `general_non_sec` (50 members, 1 permit), where admissions of 990-1410s
        # were measured on 2026-09-18. Its own two recorded admissions both waited
        # 0.000s, so the refusal costs nothing observed and bounds the case that
        # submits orders hours late.
        refuse_late_admission=True,
    ),
    ScheduledJob(
        name=JOB_RECOMMENDATION_ORDER_RECONCILE,
        display_name="Reconcile pending recommendation orders (#2942)",
        # ⚠⚠ ``source`` IS NOT A LANE (#3189 finding 9). This comment used to
        # read "joining an existing lane buys a dispatch thread", and that
        # conflates two budgets. ``source`` buys a share of the eToro REQUEST
        # budget (``app/jobs/sources.py``); the EXECUTION lane is decided
        # separately by ``execution_lane_for``, which knows ``sec_rate``, the
        # paper cycle and the core-preflight producers — and nothing else. So
        # this job dispatches on the GENERAL executor and takes a general
        # semaphore permit. Measured, not read:
        # ``execution_lane_for("recommendation_order_reconcile")`` ->
        # ``general_non_sec``, and ``test_an_etoro_source_buys_no_lane``
        # pins it, because a comment that was wrong once will be wrong again.
        #
        # ⚠ What the general lane costs, from ``execution_slot_wait_seconds``
        # (#3159 clause 2), 7 days to 2026-09-18: lanemates waited up to 1032.7 s
        # (`sec_manifest_worker`), 939.9 s (`strategy_intraday_harvest`) and
        # 734.3 s (`jobs_retry_sweeper`) for admission. This job had no recorded
        # wait of its own, because 36 of 36 fires were prerequisite SKIPS.
        #
        # ⚠⚠ CORRECTED (#3189 finding 13). This comment first said skips "return
        # before the slot". They do not: `_job_execution_slot` is the OUTERMOST
        # boundary, so a skip has already waited for admission — it simply did
        # not record what it waited, until finding 13 made both `job_runs`
        # writers persist it. The figures above are therefore biased toward
        # fires that RAN, and this job's own exposure is understated by exactly
        # the skips. Re-measure before quoting them again.
        #
        # ⚠ Suppression is NOT among the costs: ``max_instances=1``
        # only drops a fire if a wait exceeds the hourly interval, and the
        # largest observed anywhere on the lane is 29% of it.
        #
        # ⚠ A reserved lane is barred by a measurement, not a preference: the
        # cluster is at its usable ``max_connections`` ceiling (usable 27, demand
        # 27, dev 2026-09-16), so a new lane costs
        # ``1 permit x JOBS_NON_SEC_CONNECTIONS_PER_EXECUTION = 2`` and fails
        # boot — the same reason #3118 put the core quote producer on an
        # existing lane.
        source="etoro",
        description=(
            "Hourly — ask the broker about recommendation orders stuck at "
            "'pending' and release the submission claim on any the broker has "
            "rejected. Read-only at the broker; books no fill."
        ),
        # ⚠ Hourly at :07, NOT every 5 minutes. A 5-minute job on a shared lane
        # takes the 5-min-aligned slots from its lanemates (#1526/#1527, the
        # race already written on this lane's core_rebalance_observation), and
        # :07 collides with no current etoro lanemate (execute_approved_orders
        # 06:30, core_rebalance_observation 22:45). The cost is stated rather
        # than hidden: worst-case one hour to notice an asynchronous rejection.
        cadence=Cadence.hourly(minute=7),
        # Bootstrap-gated as well as work-gated: the poller reads broker
        # credentials, and a pre-bootstrap fire would burn a credential read
        # to discover there is nothing to reconcile.
        prerequisite=_all_of(_bootstrap_complete, _has_pending_recommendation_orders),
        # A restart is exactly when a pending order deserves a look, and the
        # job mutates no broker state.
        catch_up_on_boot=True,
    ),
    ScheduledJob(
        name=JOB_RETRY_DEFERRED,
        display_name="Retry deferred recommendations",
        source="db",
        description="Re-evaluate timing_deferred recommendations with fresh TA data.",
        cadence=Cadence.hourly(minute=30),
        prerequisite=_has_deferred_recommendations,
        catch_up_on_boot=False,
    ),
    ScheduledJob(
        name=JOB_DAILY_NEWS_REFRESH,
        display_name="Daily news refresh",
        # Catch-all ``db`` lane — no ``news`` lane exists and a lane bounds
        # job-overlap, not request rate (Yahoo RSS has no shared budget). Daily
        # @ :17 is NOT a 5-min-aligned slot, so it cannot lose the db-lane
        # tick-race to orchestrator_high_frequency_sync (every_5min) the way a
        # :00/:05/... slot would (#1526/#1527 class).
        source="db",
        description="Fetch + dedup + sentiment-score news_events for Tier 1/2 instruments (Yahoo RSS).",
        cadence=Cadence.daily(hour=7, minute=17),
        # catch_up_on_boot=True = the first-load run over Tier 1/2 (RSS is
        # recent-only; there is no deeper historical bulk source for news).
        catch_up_on_boot=True,
    ),
    ScheduledJob(
        name=JOB_DAILY_SOCIAL_SENTIMENT_REFRESH,
        display_name="Daily social sentiment refresh",
        # Catch-all ``db`` lane, :47 off the 5-min grid (same reasoning as daily_news_refresh).
        source="db",
        description=(
            "Fetch aggregate Reddit/Twitter mention counts and sentiment per Tier 1/2 instrument "
            "(Finnhub) into social_sentiment, with a 7-day volume delta. Signal input only; never a trade trigger."
        ),
        cadence=Cadence.daily(hour=7, minute=47),
        catch_up_on_boot=True,
        # Scope is the Tier 1/2 coverage set, which bootstrap produces.
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_MONITOR_POSITIONS,
        display_name="Monitor open positions",
        # Own single-job lane (#1527). Hourly @ :15 is a 5-min-aligned slot,
        # so on the catch-all ``db`` lane this lost the ``job_source:db`` race
        # to orchestrator_high_frequency_sync (every_5min, ``db``) and skipped.
        # Reads ``positions`` (MVCC-safe vs the orchestrator's portfolio write)
        # and writes only ``position_alerts`` — disjoint, so ``db_positions``
        # runs concurrently with orchestrator ingest.
        source="db_positions",
        description="Check open positions for SL/TP breaches and thesis breaks.",
        cadence=Cadence.hourly(minute=15),
        prerequisite=_has_open_positions,
        catch_up_on_boot=False,
    ),
    ScheduledJob(
        name=JOB_THESIS_REFRESH,
        display_name="Thesis refresh (LLM writer + critic)",
        # #1919 PR-B — own single-job lane (#1526/#1527 class): a batch of
        # ≤5 local-LLM generations holds the lane for most of the hour,
        # which would starve any lanemate. ⚠ Do not quote the per-thesis
        # seconds from here — it was wrong by a factor of ~2.5 until
        # #2855; the reproducing query is in thesis_refresh's docstring.
        # Its write set
        # (theses / thesis_runs / coverage.last_reviewed_at / rankings
        # retry-queue demote) is shared only with the filing cascade and
        # the manual POST path — all three serialise per-instrument via
        # the K.3 ``instrument_lock`` advisory lock, not via the lane.
        source="llm_thesis",
        description=(
            "Hourly LLM thesis generation (#1919): held ∪ top-20-ranked "
            "instruments, filtered by the #273 staleness predicate (no "
            "thesis / review_frequency elapsed / superseding 10-K, 10-Q, "
            "8-K), bounded to 5 generations per run. The hourly cadence × "
            "batch bound is the bounded bootstrap drain — no separate "
            "bulk job (spec §6)."
        ),
        # :07 — not 5-min-aligned (daily_news_refresh precedent hygiene);
        # the dedicated lane already removes any tick-race exposure.
        cadence=Cadence.hourly(minute=7),
        # A missed slot is re-covered within the hour; a boot catch-up
        # would fire a multi-minute LLM batch on every dev-stack restart.
        catch_up_on_boot=False,
        prerequisite=_llm_provider_resolvable,
    ),
    ScheduledJob(
        name=JOB_THESIS_DQ_AUDIT,
        display_name="Thesis DQ audit",
        # #2052 — own single-job lane. On the catch-all ``db`` lane the 02:30
        # fundamentals_sync held the lock 6-11h+ nightly (released only by the
        # next daemon restart) and this job had ZERO scheduled fires ever —
        # the patient acquire-retry window (~11.5s) is no match for an
        # hours-long holder. Read-only body → write-disjoint by construction.
        source="db_thesis_dq",
        description=(
            "Nightly full-population DQ scan of the latest stored thesis "
            "per instrument (#2014): target ordering, buy-zone sanity, "
            "zoneless buys, base-vs-anchor-close distance, availability "
            "claim-lint vs the run's context summary, stale price anchors. "
            "Read-only; findings are operator-triage candidates (no "
            "auto-regen). row_count = total violations."
        ),
        # 05:12 UTC — after the 02:30 fundamentals_sync + 03:30 ownership
        # repair window so the scan reads the freshest nightly data (the slot
        # is data-readiness, not lane-contention: since #2052 the job owns its
        # lane and no longer races the db-lane holders).
        cadence=Cadence.daily(hour=5, minute=12),
        # A missed night is re-covered next night; nothing accumulates.
        catch_up_on_boot=False,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_THESIS_BREAK_SCAN,
        display_name="Thesis break scan",
        # #2052 — own single-job lane (same starvation as thesis_dq_audit;
        # SEPARATE lane, not shared with it — boot catch-up / manual triggers
        # co-fire the two scans despite the 05:12/05:22 stagger, the
        # db_liveness/db_retry #1526 lesson). Sole writer of the
        # thesis_break_* tables; see app/jobs/sources.py::Lane.
        source="db_thesis_break",
        description=(
            "Nightly evaluation of machine-checkable thesis break "
            "predicates (#2012): extract closed-vocabulary predicates "
            "from the latest thesis per instrument, baseline/arm them, "
            "and emit at most one break event per predicate per thesis "
            "version on a genuine false→true transition. Fired events "
            "mark the thesis stale (break_fired) for the existing "
            "thesis_refresh drain. row_count = events emitted."
        ),
        # 05:22 UTC — same post-fundamentals data-readiness window as
        # thesis_dq_audit's 05:12 slot; the stagger is layout hygiene only
        # since #2052 (each scan owns its lane, so they cannot contend).
        cadence=Cadence.daily(hour=5, minute=22),
        # A missed night is re-covered next night; nothing accumulates.
        catch_up_on_boot=False,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_DAILY_DELISTINGS_SYNC,
        display_name="Daily delistings sync",
        source="etoro",
        description=(
            "Thin daily pass between weekly universe syncs (#287): asks eToro's "
            "search endpoint for delisted instruments only and marks them "
            "is_tradable = FALSE locally. One small request. "
            "row_count = instruments deactivated (0 = healthy steady state)."
        ),
        # 04:47 UTC, non-5-minute-aligned (#1707).
        cadence=Cadence.daily(hour=4, minute=47),
        # A missed day is re-covered the next day; nothing accumulates.
        catch_up_on_boot=False,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_THESIS_OUTCOME_CAPTURE,
        display_name="Thesis outcome capture",
        # Own single-job lane per the #2052/#1526 lesson (boot catch-up /
        # manual triggers co-fire the 05:1x-05:3x scans despite the
        # stagger). Sole writer of thesis_outcomes; see
        # app/jobs/sources.py::Lane.
        source="db_thesis_outcomes",
        description=(
            "Nightly calibration-ledger capture (#2002): insert realized "
            "returns per thesis version at 30/90/365d horizons into the "
            "append-only thesis_outcomes table. Maturity is data-anchored "
            "(max price_date >= anchor + horizon), anchors re-read from "
            "price_daily — deterministic, no LLM. row_count = outcome rows "
            "inserted (0 = healthy steady state)."
        ),
        # 05:32 UTC — post-fundamentals data-readiness window, offset from
        # dq_audit 05:12 / break_scan 05:22, non-5-minute-aligned (#1707).
        cadence=Cadence.daily(hour=5, minute=32),
        # A missed night is re-covered next night; nothing accumulates.
        catch_up_on_boot=False,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_PORTFOLIO_EOD_SNAPSHOT,
        display_name="Portfolio EOD snapshot",
        # Own single-job lane (#1594; #1527 class). Daily at any minute
        # collides with orchestrator_high_frequency_sync (every_5min, ``db``)
        # on the non-blocking advisory lock → would skip. Writes ONLY
        # fx_rates_daily + portfolio_eod_snapshots(+_position_snapshots) — no
        # other job writes these, and reads (broker_positions / cash_ledger /
        # price_daily) are MVCC-safe vs the orchestrator's portfolio write, so
        # db_eod_snapshot runs concurrently with ingest with no write race.
        source="db_eod_snapshot",
        description="Persist daily portfolio equity (value, cash, per-position) + dated FX.",
        # 22:30 UTC — after US market close (~21:00 UTC). snapshot_date is
        # data-anchored, not this fire time. ⚠ The bars for the session that just
        # closed frequently are NOT in yet: the sweep that advances
        # ``MAX(price_daily.price_date)`` for held instruments is
        # ``orchestrator_full_sync`` at 03:00 UTC, so this fire routinely stamps
        # the PREVIOUS session and the current one is captured by tomorrow's
        # fire. Measured on ``portfolio_eod_snapshots`` (#2880): 32 rows at
        # lag 0, 6 at lag 1, 9 at lag 2, 1 at lag 3 —
        #   select (computed_at at time zone 'UTC')::date - snapshot_date,
        #          count(*) from portfolio_eod_snapshots group by 1;
        cadence=Cadence.daily(hour=22, minute=30),
        # #2880 — this job is the one registered job that is genuinely
        # indifferent to WHEN it runs, so it opts in to a late fire rather than
        # losing the session. Losing one is permanent: ``snapshot_date`` is
        # ``MAX(price_daily.price_date)`` over held instruments, so the next
        # night's fire writes a LATER date and nothing ever backfills the gap.
        # Two of the nine weekday sessions carrying a demo broker snapshot had
        # no local row for exactly this reason (2026-08-12, 2026-08-20), and
        # #2844's last acceptance clause needs five CONSECUTIVE reconciled days.
        #
        # 4h by construction, not by taste: the fire is due 22:30 and the next
        # frontier-advancing sweep (``orchestrator_full_sync``) is due 03:00, so
        # a window expiring 02:30 is the largest one that cannot let a late fire
        # leap onto the following session. The body is ON CONFLICT-idempotent
        # and mutates no broker state, so running it late is a strictly better
        # outcome than not running it.
        misfire_grace_seconds=4 * 60 * 60,
        # #3220 (Codex ckpt-2 P2) — and the 02:30 ceiling above is only a ceiling if
        # something enforces it AFTER admission. APScheduler tests the 4h grace in
        # ``run_job``, before the wrapper; this job is on ``general_non_sec`` (50
        # members, 1 permit), so it can pass that test at 22:30 and then park on the
        # permit past 03:00 — resolving a LATER ``snapshot_date`` and missing the
        # session permanently, which is exactly the 2026-08-12 / 08-20 gap the grace
        # was added to close. The refusal uses this same 4h figure, so the sentence
        # above is now load-bearing in both directions rather than only one.
        refuse_late_admission=True,
        prerequisite=_bootstrap_complete,
        catch_up_on_boot=False,
    ),
    ScheduledJob(
        name=JOB_ACCOUNT_RECONCILIATION_CHECK,
        display_name="Account reconciliation countdown",
        # Reads broker_account_equity_snapshots + portfolio_eod_snapshots, writes only
        # account_reconciliation_days. No other job writes that table.
        source="db_reconciliation_ledger",
        description=(
            "Judge every undecided demo broker day against the local end-of-day book "
            "(#2844 clause 3) and store the verdict. row_count = days recorded; 0 is the "
            "healthy steady state once the backlog is judged."
        ),
        # 22:45 UTC, after portfolio_eod_snapshot at 22:30.
        #
        # ⚠ The offset is convenience, NOT a dependency: the job never evaluates the
        # current UTC day (a same-day broker row is still mutable) and it re-judges every
        # undecided day in its window on each fire, so a late or missed local snapshot is
        # picked up by a later fire rather than lost. Nothing here needs the 22:30 job to
        # have finished.
        cadence=Cadence.daily(hour=22, minute=45),
        # A missed night is re-covered by the next fire -- undecided days stay candidates.
        catch_up_on_boot=False,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_FUNDAMENTALS_SYNC,
        display_name="Fundamentals research refresh",
        source="db",
        description=(
            "Daily fundamentals research refresh: re-classify every "
            "tradable instrument's coverage.filings_status, backfill "
            "eligible instruments via SEC EDGAR, then re-evaluate "
            "coverage tier promote/demote rules. Collapses the previous "
            "weekly_coverage_audit + weekly_coverage_review pair into a "
            "single job per the 2026-04-19 research-tool refocus. "
            "Cadence 02:30 UTC lands ~30 min after SEC's nightly XBRL "
            "publish window (~22:00 ET / 02:00 UTC) so new filings are "
            "picked up the same night rather than up to seven days "
            "later (#414)."
        ),
        cadence=Cadence.daily(hour=2, minute=30),
        # #996 — compose with bootstrap gate. ``_bootstrap_complete``
        # is strictly stronger than ``_has_any_coverage`` (bootstrap
        # finalises only after universe sync + Tier 3 coverage seed),
        # but keeping the original check as a defense-in-depth means
        # an operator who forces ``mark-complete`` on an empty DB
        # still doesn't get a fundamentals run that returns
        # ``instruments_attempted=0``.
        prerequisite=_all_of(_bootstrap_complete, _has_any_coverage),
        # Never catch up on boot. The job pulls SEC EDGAR data for every
        # covered CIK (tens of minutes, holds DB-pool workers and hits
        # SEC's 10 rps cap). Every dev-stack restart would otherwise
        # fire a catch-up and make the site unresponsive until it
        # finishes. A missed 02:30 run rolls forward to the next day —
        # the incremental watermark design (#420) picks up skipped
        # filings on the following run.
        catch_up_on_boot=False,
    ),
    # attribution_summary retired from scheduling in Phase 1.4 of the
    # 2026-04-19 research-tool refocus — no UI consumer today. The
    # function body stays in scheduler.py + _INVOKERS so the operator
    # can still manually fire it from Admin "Run now" if needed.
    # `sec_dividend_calendar_ingest` retired post-#1155 (#1166):
    # Layer 1/2/3 + sec_manifest_worker + manifest_parsers/eight_k.py
    # (#1158, PR #1166) carry every 8-K dividend extraction. The
    # legacy daily 03:00 UTC cron + its `ingest_dividend_events`
    # service path is full-deleted — `sec_rebuild` covers operator
    # manual backfill via re-pending 8-K manifest rows.
    # `sec_business_summary_ingest` retired post-#1155: Layer 1/2/3
    # discovery + `sec_manifest_worker` + `manifest_parsers/sec_10k.py`
    # (#1152) carry every 10-K Item 1 write to `instrument_business_summary`
    # + `instrument_business_summary_sections`. The weekly Sunday safety-net
    # bootstrap (`sec_business_summary_bootstrap` below) stays for
    # one-shot drain + operator manual backfill.
    # `sec_insider_transactions_ingest` — RE-INSTATED to SCHEDULED_JOBS
    # (2026-06-20). #1155 retired it on the premise that "Layer 1/2/3 +
    # sec_manifest_worker" keeps recent Form 4 fresh. FALSIFIED on dev: the
    # manifest worker drains `filed_at ASC` (oldest-first) against a ~1.46M-row
    # pending backlog at 10 req/s, so recent Form 4s sit at the back of the queue
    # and never parse — operator-reported eBay insider sales were ~3 months stale.
    # This newest-first ingester (reads filing_events newest-first, correct
    # form4.xml URLs, bounded 500/tick) is the recent keeper; the round-robin
    # `sec_insider_transactions_backfill` stays for the historical tail. Both run
    # concurrently + write-safe (per-instrument advisory lock in
    # refresh_insiders_current; SEC 10 req/s is a process-global clock).
    # Spec: docs/specs/ingest/2026-06-20-insider-recent-first-drain.md
    ScheduledJob(
        name=JOB_SEC_INSIDER_TRANSACTIONS_INGEST,
        display_name="SEC Form 4 newest-first ingest",
        # Own single-job lane (#1540 pattern) — runs concurrently with the @:45
        # backfill on its own lock; the global SEC clock bounds combined req/s.
        source="sec_insider_ingest",
        description=(
            "Universe-wide newest-first Form 4 ingester (#456). Reads "
            "filing_events newest-first, canonicalises to the raw form4.xml "
            "URL, parses into insider_transactions / insider_filings / "
            "insider_filers, bounded 500/tick. The steady-state RECENT keeper "
            "(the oldest-first manifest worker + backfill cannot keep recent "
            "fresh against a deep pending backlog). Re-instated 2026-06-20."
        ),
        cadence=Cadence.hourly(minute=15),
        catch_up_on_boot=False,
        prerequisite=_bootstrap_complete,  # #996 — gated until first-install bootstrap is complete
    ),
    ScheduledJob(
        name=JOB_SEC_FILING_DOCUMENTS_INGEST,
        display_name="SEC filing-documents manifest ingest",
        # #1540 — own lane: this @:35 producer holds the lane ~96s/tick (sole
        # writer of filing_documents), far past #1538's ~1.75s retry window, so
        # on sec_rate it starved the @:35 atom tick. See app/jobs/sources.py.
        source="sec_filing_docs",
        description=(
            "Parse SEC filing-index JSON (``{accession}-index.json``) "
            "into the filing_documents manifest table (#452). Captures "
            "every document in every filing (primary + exhibits + "
            "XBRL + graphics) as structured SQL rows so the long-tail "
            "disk dump under data/raw/sec/sec_filing_*.json can be "
            "retired. Bounded to 500 filings per run."
        ),
        cadence=Cadence.hourly(minute=35),
        catch_up_on_boot=False,
        prerequisite=_bootstrap_complete,  # #996 — gated until first-install bootstrap is complete
    ),
    # `sec_8k_events_ingest` retired from SCHEDULED_JOBS post-#1155:
    # Layer 1/2/3 + sec_manifest_worker + manifest_parsers/eight_k.py
    # (#1126) carry every 8-K write to eight_k_filings / eight_k_items
    # / eight_k_exhibits + (#1158, PR #1166) dividend_events. Function
    # body + _INVOKERS entry preserved — bootstrap stage 20 dispatches
    # this job_name via _INVOKERS, plus sweep-adapter sec_8k_sweep +
    # Admin "Run now" remain operator-callable.
    ScheduledJob(
        name=JOB_SEC_BUSINESS_SUMMARY_BOOTSTRAP,
        display_name="SEC business-summary bootstrap drain",
        # C7 (#1530) — one-shot 10-K Item 1 candidate drain (weekly Sunday
        # fire is a safety net, not steady-state freshness). Layer 1/2/3 +
        # sec_manifest_worker carry ongoing 10-K freshness.
        role="bootstrap",
        # #1690 — heavy install drain; a single bulk candidate-resolve
        # statement may legitimately exceed the steady-state cap.
        statement_timeout_ms=None,
        source="sec_rate",
        description=(
            "One-shot drain of the 10-K Item 1 candidate set (#535). "
            "Loops the standard ingester at a higher chunk limit "
            "until the queue empties or the deadline (1 hour) elapses. "
            "Designed for first-time backfill of the SEC-CIK universe "
            "and operator-driven catch-up. Manual trigger via "
            "POST /jobs/sec_business_summary_bootstrap/run; auto-fires "
            "weekly Sunday 04:00 UTC as a safety net."
        ),
        cadence=Cadence.weekly(weekday=6, hour=4, minute=0),
        catch_up_on_boot=False,
        prerequisite=_bootstrap_complete,  # #996 — gated until first-install bootstrap is complete
    ),
    ScheduledJob(
        name=JOB_SEC_PERIODIC_REPORT_SECTIONS,
        display_name="SEC periodic-report MD&A sections (#3518)",
        source="sec_rate",
        description=(
            "Daily — extract the MD&A of each tradable US name's newest original 10-K / 10-Q into "
            "periodic_report_sections (docs/proposals/etl/2026-09-30-3518-periodic-report-sections.md). "
            "State-based: only targets never attempted, or whose retryable failure is past its backoff, are "
            "fetched; at most 500 accessions and 45 minutes of starts per run, the rest deferred to the next."
        ),
        # 22:30 UTC: clear of the filing_events arrival windows measured in spec §8.1 (query stated there) and an
        # hour before the fund-v1 23:30 decision (spec §5).
        cadence=Cadence.daily(hour=22, minute=30),
        # State-based and idempotent: a late run extracts the same due set, so a missed fire is worth recovering.
        catch_up_on_boot=True,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_SEC_DPS_INLINE_SCALE_SCAN,
        display_name="SEC DPS inline-scale scan (#3947)",
        source="sec_rate",
        description=(
            "Daily — read the inline XBRL scale of every CommonStockDividendsPerShareDeclared occurrence in each "
            "accession filed since 2019-06-15 (XBRL US DQC.US.0179.10141) into sec_inline_dps_occurrence "
            "(docs/specs/fundamentals/2026-10-21-3947-dps-inline-scale.md). State-based: unscanned accessions and "
            "retryable failures past their backoff; no accession started after 45 minutes, the rest deferred."
        ),
        # 00:30 UTC: clear of every daily/weekly sec_rate job (22:30 + 45 min of starts, then 04:00). Like #3518, a run
        # holds the sec_rate lane while it fetches, so sec_atom_fast_lane fires skip until it ends.
        cadence=Cadence.daily(hour=0, minute=30),
        # A boot-time catch-up would start a 45-minute SEC fetch at an arbitrary hour; the next fire recovers it.
        catch_up_on_boot=False,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_SEC_INSIDER_TRANSACTIONS_BACKFILL,
        display_name="SEC Form 4 round-robin backfill",
        # C7 (#1530) — historical-tail catch-up (drains deep Form 4 backlogs
        # oldest-first). The hourly universe-wide ingester (Layer 1/2/3 +
        # sec_manifest_worker) is the steady-state keeper for new Form 4s.
        role="backfill",
        # #1690 — heavy historical-tail drain; unbounded statement timeout.
        statement_timeout_ms=None,
        # #1540 — own lane: this @:45 tail drainer collided with the @:45 atom
        # tick every hour; #1538's retry can't cover the long holds. Write-safe
        # concurrently with sec_insider_transactions_ingest (own sec_insider_ingest
        # lane @:15, re-instated 2026-06-20) via the per-instrument advisory lock
        # in refresh_insiders_current.
        source="sec_insider_backfill",
        description=(
            "Round-robin backfill of Form 4 filings for instruments "
            "with deep historical backlogs (#456). Complements the "
            "hourly universe-wide ingester: that job runs newest-first "
            "across every ticker, so a specific instrument with 400+ "
            "pending Form 4s can starve for days. This job picks the "
            "25 instruments with the most un-ingested candidates and "
            "clears up to 50 per instrument per run, oldest-first, so "
            "the historical tail drains predictably."
        ),
        cadence=Cadence.hourly(minute=45),
        catch_up_on_boot=False,
        prerequisite=_bootstrap_complete,  # #996 — gated until first-install bootstrap is complete
    ),
    # `sec_form3_ingest` retired from SCHEDULED_JOBS post-#1155:
    # Layer 1/2/3 + sec_manifest_worker + manifest_parsers/insider_345.py
    # (#1130) carry every Form 3 write to insider_initial_holdings.
    # Function body + _INVOKERS entry preserved — bootstrap stage 19
    # (sec_form3_ingest) dispatches via _INVOKERS[job_name], plus
    # sweep-adapter sec_form3_sweep + Admin "Run now" remain
    # operator-callable.
    # `sec_def14a_ingest` retired from SCHEDULED_JOBS post-#1155:
    # Layer 1/2/3 discovery + `sec_manifest_worker` + `manifest_parsers/
    # def14a.py` (#1128) carry every DEF 14A write to
    # `def14a_beneficial_holdings`. Weekly `sec_def14a_bootstrap` Sunday
    # safety-net stays for one-shot drain. Function body + `_INVOKERS`
    # entry + sweep-adapter `sec_def14a_sweep` kept so Admin "Run now"
    # + the per-source sweep UI remain operator-callable.
    ScheduledJob(
        name=JOB_OWNERSHIP_OBSERVATIONS_SYNC,
        display_name="Ownership repair sweep",
        # Own single-job lane (#1527). Daily @ :30 is a 5-min-aligned slot, so
        # on the catch-all ``db`` lane it lost the ``job_source:db`` race to
        # orchestrator_high_frequency_sync (every_5min) and skipped a full day
        # per collision. Refreshes ``ownership_*_current``. That table's other
        # writers (live ingesters + bulk paths) run on ``db_ownership_*`` /
        # ``sec_rate`` — already off ``db`` — so the sweep was never lane-
        # serialised against them; extraction adds no new race. The only
        # writer it shared the ``db`` lane with is
        # ``ownership_observations_backfill`` (kept on ``db`` — an S24
        # bootstrap stage), and both already serialise the only shared write
        # (``refresh_*_current`` DELETE-then-INSERT) per-instrument via
        # pg_advisory_xact_lock (schedules staggered too: backfill Sun 03:00,
        # this sweep 03:30). So ``db_ownership_obs`` is safe.
        source="db_ownership_obs",
        description=(
            "Self-healing repair sweep for ownership_*_current (#892). "
            "Live ingesters now write observations + refresh _current "
            "inline (#888-#891 873.A-D), so this job is a safety net: "
            "scans for drift between _current.refreshed_at and "
            "max(observations.ingested_at), refreshes drifted "
            "instruments. On a healthy install: zero rows, <100ms. "
            "Cadence: daily 03:30 UTC."
        ),
        cadence=Cadence.daily(hour=3, minute=30),
        catch_up_on_boot=True,
        prerequisite=_bootstrap_complete,  # #996 — gated until first-install bootstrap is complete
    ),
    ScheduledJob(
        name=JOB_DEF14A_RECIPIENT_SUPPRESSIONS,
        display_name="DEF 14A recipient suppressions",
        # #2351 — fetches 10-K/10-Q/20-F cover instances from SEC, so it rides the
        # shared ``sec_rate`` lane (no new lane). Steady state is all cache hits.
        source="sec_rate",
        description=(
            "#2351 — a warrant / preferred sibling of a multi-instrument issuer CIK "
            "does not own the DEF 14A Item 403 rows its CIK fans out to it. "
            "Recomputes def14a_recipient_suppressions from each proxy's point-in-time "
            "cover 12(b) table (cached in sec_cover_12b_*), diffs against the ledger, "
            "and per changed instrument refreshes ownership_def14a_current / "
            "ownership_esop_current and DEF 14A drift alerts. Positive evidence only: "
            "an unresolvable cover never creates or removes a suppression. "
            "Cadence: daily 04:15 UTC."
        ),
        cadence=Cadence.daily(hour=4, minute=15),
        catch_up_on_boot=True,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_OWNERSHIP_OBSERVATIONS_BACKFILL,
        display_name="Legacy → observations backfill",
        # C7 (#1530) — one-shot legacy → observations backfill (weekly Sunday
        # fire is a self-heal safety net; retired once legacy tables drop).
        # Write-through (#888-#891) + the daily ownership_observations_sync
        # repair sweep are the steady-state keepers.
        role="backfill",
        # #1690 — heavy one-shot legacy backfill; unbounded statement timeout.
        statement_timeout_ms=None,
        source="db",
        description=(
            "One-shot legacy → ownership_*_observations backfill (#909). "
            "Phase 1 write-through (#888-#891) only fires on new "
            "ingestion; the historical rows already in legacy typed "
            "tables (insider_filings, institutional_holdings, "
            "blockholder_filings, fundamentals.treasury_shares, "
            "def14a_beneficial_holdings) never went through write-"
            "through, so observations + _current stay empty until this "
            "runs. Calls ownership_observations_sync.sync_all with no "
            "since/limit, which is idempotent on the natural keys "
            "(ON CONFLICT DO UPDATE). Operator-triggered via "
            "POST /jobs/ownership_observations_backfill/run; auto-fires "
            "weekly Sunday 03:00 UTC as a safety net so a fresh clone "
            "self-heals without a manual trigger. The 03:00 slot lands "
            "30 min after ``sec_def14a_bootstrap`` (Sun 02:30) finishes "
            "and 30 min before the daily ``ownership_observations_sync`` "
            "repair sweep (03:30) — that ordering means observations "
            "land first, the repair sweep then sees zero drift, and the "
            "two windows never overlap. Once the legacy tables are "
            "dropped post-#905, this job can also be retired."
        ),
        cadence=Cadence.weekly(weekday=6, hour=3, minute=0),
        catch_up_on_boot=False,
    ),
    ScheduledJob(
        name=JOB_CUSIP_EXTID_SWEEP,
        display_name="CUSIP rewash sweep",
        # Own single-job lane (#1527). Daily @ :50 is a 5-min-aligned slot, so
        # on the catch-all ``db`` lane it lost the ``job_source:db`` race to
        # orchestrator_high_frequency_sync (every_5min) and skipped a full day
        # per collision (consistent with it not truly running since 2026-06-03).
        # Writes ``unresolved_13f_cusips`` + ``institutional_holdings``; the 13F
        # ingest writers run on ``sec_rate`` / ``db_ownership_inst`` (never
        # ``db``), so ``db_cusip`` introduces no new race — the sweep already
        # ran concurrently with them.
        source="db_cusip",
        description=(
            "Sweep ``unresolved_13f_cusips`` for rows whose CUSIP "
            "already has a matching ``external_identifiers`` row, mark "
            "them ``resolved_via_extid``, and rewash the source 13F-HR "
            "accession so the previously-stranded holdings land in "
            "``institutional_holdings`` (#836). Closes the race-loss "
            "path between 13F ingest and the CUSIP backfill — operator "
            "audit 2026-05-03 found 119 Fortune-100 names stranded by "
            "this race. Cheap (one indexed JOIN, bounded to 1000 "
            "rows/pass); daily 04:50 UTC schedules ~15min after the "
            "DEF 14A ingest finishes."
        ),
        cadence=Cadence.daily(hour=4, minute=50),
        # Catch up on boot so a fresh deployment promotes any backlog
        # without waiting for the next 04:50 UTC. Cost is bounded —
        # the sweep is one indexed JOIN; even with the full ~119-row
        # backlog the rewash work is per-accession and the LIMIT 1000
        # cap holds.
        catch_up_on_boot=True,
    ),
    ScheduledJob(
        name=JOB_BLOCKHOLDER_LINK_SWEEP,
        display_name="13D/G link re-resolution sweep",
        # The 13D/G twin of ``cusip_extid_sweep`` (#3236). Writes
        # ``blockholder_filings`` (one column), ``ownership_blockholders_*``.
        # Its OWN single-job lane, mirroring ``db_cusip``. NOT
        # ``db_ownership_inst``: that is a single-job FAMILY lane owned by
        # ``sec_13f_ingest_from_dataset``, and adding a second job to it would
        # re-introduce exactly the intra-family serialisation #1527 removed
        # (pinned by tests/test_db_lane_family_split.py, which caught this).
        source="db_blockholder_link",
        description=(
            "Re-resolve ``blockholder_filings`` rows stranded with a "
            "NULL ``instrument_id`` and write the ownership "
            "observation their ingest skipped (#3236). Closes the "
            "13D/G half of the race ``cusip_extid_sweep`` closes for "
            "13F-HR: a 13D/G accession ingested BEFORE the issuer's "
            "``external_identifiers`` mapping lands gets every reporter "
            "row written with a NULL link, and because the observation "
            "write-through is gated on a non-NULL instrument_id the "
            "filing is absent from the ownership layer outright — not "
            "merely unjoinable. #3235 lets a LATER re-ingest heal the "
            "link; an accession that is never re-ingested needs this. "
            "Repairs from the STORED raw body with the same parser "
            "ingest used, gated on agreement with the already-stored "
            "typed rows; it never DELETEs a reporter row. Cheap (one "
            "grouped index scan, bounded to 200 accessions/pass); "
            "daily 05:10 UTC, 20 min after the CUSIP sweep."
        ),
        cadence=Cadence.daily(hour=5, minute=10),
        # Catch up on boot so a fresh deployment drains the backlog without
        # waiting for the next 05:10. Bounded by the same 200-accession cap.
        catch_up_on_boot=True,
    ),
    ScheduledJob(
        name=JOB_SEC_DEF14A_BOOTSTRAP,
        display_name="SEC DEF 14A bootstrap drain",
        # C7 (#1530) — one-shot DEF 14A candidate drain (weekly Sunday fire
        # is a safety net for the historical backlog). Layer 1/2/3 +
        # sec_manifest_worker carry ongoing DEF 14A freshness.
        role="bootstrap",
        # #1690 — heavy install drain; a single bulk candidate-resolve
        # statement may legitimately exceed the steady-state cap.
        statement_timeout_ms=None,
        source="sec_rate",
        description=(
            "One-shot drain of the DEF 14A candidate set (#839). "
            "Loops ``ingest_def14a`` at chunk_limit=500 until the "
            "candidate query empties or the per-run deadline (1 hour) "
            "elapses. Operator audit 2026-05-03 found "
            "``def14a_beneficial_holdings`` empty despite 44k+ DEF 14A "
            "filings on file — daily limit=100 is too slow to drain "
            "historical backlog. Manual trigger via "
            "POST /jobs/sec_def14a_bootstrap/run; auto-fires Sunday "
            "02:30 UTC as a safety net. Cadence leaves a 2-hour "
            "buffer before the daily ``sec_def14a_ingest`` fires at "
            "04:35 UTC so the two jobs cannot overlap and "
            "double-fetch from SEC (Codex pre-push review for #839 "
            "caught the prior 04:30 cadence sharing the same window "
            "as the daily ingester)."
        ),
        cadence=Cadence.weekly(weekday=6, hour=2, minute=30),
        catch_up_on_boot=False,
        prerequisite=_bootstrap_complete,  # #996 — gated until first-install bootstrap is complete
    ),
    ScheduledJob(
        name=JOB_DRS_DISCLOSURE_REFRESH,
        display_name="DRS disclosure refresh",
        source="sec_rate",
        description=(
            "Weekly refresh of the issuer-disclosed registered-vs-street "
            "(DRS) share split for the curated cohort "
            "(drs_disclosure.DRS_DISCLOSURE_CIKS — GME + AMC at v1, #844). "
            "Monotone frontier per CIK: parses manifest 10-K/10-K/A/10-Q "
            "filings newer than the newest stored observation (a "
            "non-disclosing filing costs at most one re-fetch per run). "
            "Bounded: ≤ a handful of primary-doc fetches per fire via the "
            "shared SEC rate budget. Deliberately NOT a manifest parser — "
            "the sec_10q synth no-op is a defended decision and a "
            "parser-version bump would rescope the whole 10-K lane for a "
            "2-issuer feature (spec "
            "docs/specs/etl/2026-07-23-drs-rsu-issuer-disclosures.md)."
        ),
        cadence=Cadence.weekly(weekday=6, hour=5, minute=10),
        catch_up_on_boot=False,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_RAW_DATA_RETENTION_SWEEP,
        display_name="Raw data retention sweep",
        source="db",
        description=(
            "Per-source compaction + age-based sweep of data/raw/**. Reclaims "
            "disk from byte-identical duplicates and (per-source) ages-out old "
            "files. Dry-run by default; operator flips settings.raw_retention_dry_run "
            "after observing one cycle."
        ),
        cadence=Cadence.daily(hour=2, minute=0),  # 02:00 UTC, before orchestrator_full_sync at 03:00
        # catch_up_on_boot=False so restarts don't trigger an expensive
        # 225 GB rehash unnecessarily — a missed window waits for the
        # next natural fire.
        catch_up_on_boot=False,
    ),
    ScheduledJob(
        name=JOB_FINANCIAL_FACTS_RETENTION_SWEEP,
        display_name="Financial facts retention sweep",
        source="db",
        description=(
            "Evicts financial_facts_raw rows outside the §13 retention "
            "horizons (10-K family = last 3 annual filings, 10-Q family "
            "= last 8 quarterly filings; amendments share the family "
            "budget). Idempotent — no-op on an already-swept DB. "
            "Required after the #1208 Phase 3 partition migration to "
            "bound the post-migration table footprint."
        ),
        # 02:45 UTC: post raw_data_retention_sweep (02:00) + pre
        # orchestrator_full_sync (03:00). The 15-min gap leaves
        # headroom for raw_data_retention_sweep's filesystem rehash.
        cadence=Cadence.daily(hour=2, minute=45),
        catch_up_on_boot=False,
        prerequisite=_bootstrap_complete,  # no-op on empty DB pre-bootstrap
    ),
    ScheduledJob(
        name=JOB_PG_SIZE_SAMPLE,
        display_name="DB size sample",
        # Own single-job ``db_size_sample`` lane (#1564). A daily-precision
        # snapshot on the catch-all ``db`` lane would lose the JobLock race to
        # raw_data_retention_sweep's @02:00 filesystem rehash overrunning past
        # 02:15 and skip a day — the #1526/#1527 starvation class. See
        # app/jobs/sources.py::Lane.
        source="db_size_sample",
        description=(
            "#1564 — daily snapshot of pg_database_size(current_database()) "
            "into pg_size_sample (upsert on sampled_on). Feeds the "
            "/system/postgres-health db_size_growth_7d trend signal "
            "(informational, no alarm). Trivial one-row INSERT; empty-DB safe."
        ),
        # 02:15 UTC — between the retention sweeps; the own lane removes the
        # contention the slot would otherwise create.
        cadence=Cadence.daily(hour=2, minute=15),
        # catch_up_on_boot=True so a restart of an already-bootstrapped install
        # lands the next sample promptly (the growth field needs ≥7d of history
        # to populate). NOT exempt from the universal bootstrap gate: on a fresh
        # PRE-bootstrap install the gate defers dispatch until bootstrap
        # completes — harmless, the DB is tiny then and there is no trend to
        # track yet.
        catch_up_on_boot=True,
    ),
    ScheduledJob(
        name=JOB_EXPECTED_FILINGS_SEED,
        display_name="Expected-filings seed",
        # #1788 — derive the next-expected 10-Q/10-K window per high-value
        # instrument (watchlist + open positions) from financial_periods.
        # Reads financial_periods + sec_filing_manifest only (no SEC HTTP) →
        # the fundamentals-raw DB lane. Daily refresh because scope membership
        # (watchlist/positions) is operator-mutable and rolls forward as new
        # filings land. catch_up_on_boot so a bootstrapped install self-seeds
        # within one cycle of bootstrap completion (prevention:
        # backfills-belong-in-bootstrap — the surface ships seeded, not
        # per-tick only).
        source="db_fundamentals_raw",
        description=(
            "#1788 (#677 Part B) — upsert the next expected periodic filing "
            "(10-Q/10-K) per high-value instrument, period-end anchored from "
            "financial_periods. Conditional re-seed on anchor advance; feeds "
            "the expected_filings_poller."
        ),
        cadence=Cadence.daily(hour=6, minute=0),
        catch_up_on_boot=True,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_EXPECTED_FILINGS_POLLER,
        display_name="Expected-filings poller",
        # #1788 — own lane so the 15-min cadence can't lose the JobLock race
        # to the hourly sec_per_cik poll / manifest worker. The shared 10 req/s
        # SEC HTTP floor is enforced process-wide in sec_edgar regardless of
        # lane; this lane only serialises job overlap.
        source="sec_expected_filings",
        description=(
            "#1788 (#677 Part B) — 15-min targeted submissions.json poll for "
            "instruments in an expected 10-Q/10-K window; on a strictly-newer, "
            "exact-form, non-amendment accession records the manifest row and "
            "force-refreshes fundamentals (Part A run_force_refresh). "
            "Budget-bounded (max 100 subjects/run, most-stale-first)."
        ),
        cadence=Cadence.every_n_minutes(interval=15),
        catch_up_on_boot=False,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_ORPHAN_TEST_DB_REAP,
        display_name="Orphan test-DB reap",
        source="db",
        description=(
            "#1444 — daily reap of leaked ``ebull_test_*`` / ``ebull_mig*`` "
            "databases (SIGKILL'd pytest workers, interrupted migration "
            "replays). Dev-only: a hard no-op when app_env != dev. Force-"
            "drops datconnlimit=-2 corpses then force-sweeps stale-named "
            "inactive orphans (3 rails: name regex + pg_stat_activity + "
            "age). Bounds the file-count an unclean shutdown's crash-"
            "recovery fsync pass must walk. The boot path (jobs Step 10b) "
            "reaps on every process start; this catches leaks accumulated "
            "while a long-lived jobs process stays up."
        ),
        # 03:15 UTC — after the retention sweeps, low-traffic window.
        cadence=Cadence.daily(hour=3, minute=15),
        catch_up_on_boot=False,  # Step 10b already reaps at boot
    ),
    ScheduledJob(
        name=JOB_LIVENESS_WATCHDOG,
        display_name="Jobs liveness watchdog",
        # Own single-job lane (#1526). On the catch-all ``db`` lane this
        # 15-min watchdog lost the ``job_source:db`` advisory-lock race to
        # orchestrator_high_frequency_sync (every_5min, ``db``) at every
        # :00/:15/:30/:45 tick and never ran on schedule (#1508 self-healing
        # infra was itself starved). ``db_liveness`` is disjoint, so it runs
        # concurrently with orchestrator ingest; its per-job
        # pg_advisory_xact_lock (job_liveness_act) still bounds double-kicks.
        source="db_liveness",
        description=(
            "#1500 (GAP-D) — per-job stall detector. Every 15m, flags any "
            "scheduled job that has recorded ZERO job_runs rows over K=3 "
            "cadence cycles despite firing historically, and surfaces the "
            "oldest still-'running' row per job. Catches the silent class the "
            "EVENT_JOB_MAX_INSTANCES listener (#1501) does not: a job that "
            "stops firing for ANY reason. Any-status rows count as a fire (a "
            "gate 'skipped' row proves the scheduler fired), so bootstrap-"
            "gated jobs are not false-flagged. Self-tracked orchestrator jobs "
            "(sync_runs) are excluded. Scheduler/process-wide death is OUT of "
            "scope — owned by the job_runtime_heartbeat / supervisor path "
            "(#719); a watchdog that is itself a scheduled job cannot report "
            "its own stall."
        ),
        cadence=Cadence.every_n_minutes(interval=15),
        # No per-job prerequisite: gated by the universal bootstrap gate
        # like any non-exempt job (so it pauses cleanly during bootstrap,
        # writing 'skipped' rows). Listed in the bootstrap-gating drift
        # test's NON_GATED_SCHEDULED accordingly.
    ),
    ScheduledJob(
        name=JOB_RETRY_SWEEPER,
        display_name="Jobs retry sweeper",
        # Own single-job lane (#1526). On the catch-all ``db`` lane this
        # every_5min sweeper co-fired orchestrator_high_frequency_sync
        # (every_5min, ``db``) on the SAME grid every tick and lost the lane
        # race → never ran on schedule. ``db_retry`` is disjoint from
        # orchestrator ingest; the manual-queue dispatch it issues is itself
        # idempotent + advisory-locked, so concurrency with ingest is safe.
        source="db_retry",
        description=(
            "#1509 (T3 of #1508) — re-fires transiently-failed jobs. Every "
            "5m, scans job_runs for due next_retry_at (set by "
            "record_job_finish when a failure is transient — "
            "REMEDIES[category].self_heal — and attempts are not exhausted) "
            "and re-enqueues each via the audited manual-queue path "
            "(pending_job_requests + decision_audit). Permanent failures "
            "(auth/schema-drift/db-constraint/missing-key) carry no "
            "next_retry_at and are never touched. An in-flight request or a "
            "running row defers a candidate (no double-dispatch); a newer "
            "terminal run clears a superseded row. Self-tracked orchestrator "
            "jobs (sync_runs) are out of scope."
        ),
        cadence=Cadence.every_n_minutes(interval=5),
        # No per-job prerequisite: gated by the universal bootstrap gate
        # like any non-exempt job (pauses cleanly during bootstrap). Listed
        # in the bootstrap-gating drift test's NON_GATED_SCHEDULED.
    ),
    ScheduledJob(
        name=JOB_EXCHANGES_METADATA_REFRESH,
        display_name="eToro exchanges metadata refresh",
        source="etoro",
        description=(
            "Weekly refresh of the eToro exchanges catalogue. Pulls "
            "/api/v1/market-data/exchanges and upserts ``description`` "
            "on the ``exchanges`` table. Operator-curated ``country`` / "
            "``asset_class`` are NOT touched. New exchange ids land as "
            "``asset_class='unknown'`` so the operator audit query sees "
            "them and the SEC mapper still excludes them until manually "
            "classified (#503 PR 4)."
        ),
        # Sundays 04:00 UTC — well after orchestrator_full_sync (03:00)
        # and before the working week begins. Catalogue churn is rare
        # so even a missed week is harmless; catch-up on boot is on so
        # a fresh DB picks up real descriptions instead of NULLs without
        # waiting for the next Sunday.
        cadence=Cadence.weekly(weekday=6, hour=4, minute=0),
        catch_up_on_boot=True,
    ),
    ScheduledJob(
        name=JOB_CUSIP_UNIVERSE_BACKFILL,
        display_name="CUSIP universe backfill",
        source="sec_rate",
        description=(
            "Quarterly CUSIP coverage backfill (#914 / #841 PR3). "
            "Walks SEC's Official List of Section 13(f) Securities "
            "(the canonical free regulated source — CUSIP + issuer "
            "name + description, ~12k rows per quarter), fuzzy-matches "
            "each row against ``instruments.company_name``, INSERTs "
            "confident matches into ``external_identifiers``. "
            "Post-batch ``sweep_resolvable_unresolved_cusips`` "
            "promotes previously-stranded 13F holdings into "
            "``institutional_holdings``. Closes the chain: PR1 #912 "
            "discovers filers, PR2 #913 ingests their holdings (most "
            "of which strand on unresolved CUSIP), PR3 (this job) "
            "populates the CUSIP map and drains the strand. "
            "Cadence: weekly Sunday 05:00 UTC — 30 min after "
            "ownership_observations_backfill (03:00) and 30 min after "
            "etoro_lookups_refresh (04:30). Idempotent: already-"
            "mapped instruments are filtered at SELECT; re-runs on a "
            "populated install are cheap reads."
        ),
        cadence=Cadence.weekly(weekday=6, hour=5, minute=0),
        # Catch up on boot — fresh install with empty external_identifiers
        # benefits from running this immediately so the next 13F sweep
        # has CUSIP coverage to work with. Cost is bounded: one
        # ~600KB SEC fetch + a Python-side fuzzy match over ~12k rows
        # (~10s wall-clock).
        catch_up_on_boot=True,
    ),
    ScheduledJob(
        name=JOB_CUSIP_RESOLVER_POST_BULK_SWEEP,
        display_name="OpenFIGI CUSIP resolver sweep",
        source="openfigi",
        description=(
            "Steady-state OpenFIGI drain of bulk-source "
            "``unresolved_13f_cusips`` (#740, spec docs/specs/etl/"
            "2026-06-11-openfigi-sweep-negative-status.md). "
            "CUSIP→ticker via OpenFIGI v3, normalised ticker matched "
            "against ``instruments.symbol``; promotions land in "
            "``external_identifiers (provider='openfigi')`` and "
            "negative verdicts tombstone ``openfigi_unknown`` / "
            "``openfigi_no_instrument`` / ``openfigi_invalid_identifier`` so the selection cursor "
            "advances (pre-#740 the sweep re-scanned the same "
            "alphabet-head 1000 forever). Also runs the pre-sweep "
            "extid tombstone, the post-sweep coverage compute, and "
            "the #1349 retention purge. Cadence: weekly Sunday 06:00 "
            "UTC — one hour after cusip_universe_backfill (05:00), "
            "whose SEC-list inserts feed the pre-sweep extid "
            "tombstone. Dual-registered: bootstrap stage S13 "
            "dispatches the same invoker; both declare the "
            "``openfigi`` lane so the source-registry conflict check "
            "passes. Idempotent — a drained backlog is a no-op run."
        ),
        cadence=Cadence.weekly(weekday=6, hour=6, minute=0),
        catch_up_on_boot=False,
        prerequisite=_bootstrap_complete,
    ),
    # `sec_13f_quarterly_sweep` retired from SCHEDULED_JOBS post-#1155:
    # Layer 1/2/3 + sec_manifest_worker + manifest_parsers/sec_13f_hr.py
    # (#1133) carry every 13F-HR write to institutional_holdings.
    # Function body + _INVOKERS entry preserved — bootstrap stage 21
    # dispatches this job_name (with min_period_of_report +
    # source_label params) via _INVOKERS. Operator-API params now live
    # in MANUAL_TRIGGER_JOB_METADATA (`min_period_of_report`);
    # `source_label` stays in JOB_INTERNAL_KEYS (bootstrap-only).
    # Sweep-adapter `sec_13f_sweep` + Admin "Run now" remain
    # operator-callable.
    ScheduledJob(
        name=JOB_SEC_13F_FILER_DIRECTORY_SYNC,
        display_name="13F filer-directory sync",
        source="sec_rate",
        description=(
            "Discovery sweep of SEC's quarterly form.idx for every "
            "active 13F-HR filer (#912 / #841 PR1). Pre-Phase-2 the "
            "``institutional_filers`` directory holds 14 curated rows; "
            "the real US 13F-HR universe is ~5,000 filers per quarter, "
            "so AAPL institutional rollup is stuck at 5.94% (real "
            "~62%). Walks the last 4 closed quarters' form.idx, "
            "harvests every distinct 13F-HR / 13F-HR/A / 13F-NT filer "
            "CIK + canonical name, UPSERTs into ``institutional_filers``. "
            "Idempotent — re-run on the same quarter set produces "
            "zero new rows but refreshes name + last_filing_at. "
            "Cadence: weekly Sunday 04:15 UTC — staggered after the "
            "existing 04:00 UTC slot (sec_business_summary_bootstrap "
            "+ exchanges_metadata_refresh) and before "
            "etoro_lookups_refresh at 04:30 so the SEC bandwidth "
            "spike isn't aligned with the eToro slot. Does NOT "
            "ingest holdings — that's PR2 (#913)."
        ),
        cadence=Cadence.weekly(weekday=6, hour=4, minute=15),
        # Don't catch up on boot — the sweep fetches ~4×50MB of
        # form.idx text and runs a few minutes; firing on every dev
        # restart would burn SEC bandwidth + dev wall-clock for no
        # operator benefit (the directory churns slowly). A missed
        # window rolls forward to the next Sunday.
        catch_up_on_boot=False,
    ),
    ScheduledJob(
        name=JOB_SEC_NPORT_FILER_DIRECTORY_SYNC,
        display_name="N-PORT filer-directory sync",
        source="sec_rate",
        description=(
            "Discovery sweep — populate ``sec_nport_filer_directory`` "
            "from SEC's quarterly form.idx (#963). N-PORT files under "
            "RIC TRUST CIKs (Vanguard Index Funds, iShares Trust, etc.) "
            "which are disjoint from the 13F-MANAGER CIKs in "
            "``institutional_filers`` (#912). Walks the last 4 closed "
            "quarters' form.idx, harvests every distinct NPORT-P / "
            "NPORT-P/A filer CIK + canonical trust name, UPSERTs into "
            "``sec_nport_filer_directory``. Idempotent — re-run on the "
            "same quarter set produces zero new rows but refreshes "
            "fund_trust_name + last_seen_filed_at on existing rows. "
            "Cadence: weekly Sunday 04:20 UTC — staggered 5 min after "
            "``sec_13f_filer_directory_sync`` so the two SEC bandwidth "
            "spikes don't overlap. Does NOT ingest holdings — that's "
            "``sec_n_port_ingest`` reading off this directory."
        ),
        cadence=Cadence.weekly(weekday=6, hour=4, minute=20),
        # Same rationale as the 13F directory sync — directory churns
        # slowly, ~4×50MB form.idx fetches per run, no operator
        # benefit from firing on every dev restart.
        catch_up_on_boot=False,
    ),
    ScheduledJob(
        name=JOB_NCEN_CLASSIFIER,
        display_name="N-CEN filer classifier (annual)",
        source="sec_rate",
        description=(
            "Annual sweep that classifies every active institutional filer "
            "(broker-dealer / investment-manager / fund) from its latest "
            "N-CEN census filing (#782), populating "
            "``ncen_filer_classifications`` — the table "
            "``ncen_classifier.compose_filer_type`` reads to resolve "
            "``institutional_filers.filer_type`` (#1303). Walks active "
            "``institutional_filer_seeds``; per filer fetches submissions.json "
            "+ the latest N-CEN primary doc via the shared sec_rate budget "
            "(10 req/s). Empty seeds = natural no-op. Without this schedule "
            "the classification table only refreshed on an ad-hoc operator "
            "trigger, so new filers stayed unclassified for a year+ (drift). "
            "Cadence: yearly Apr 1 05:00 UTC — most N-CEN filings (75 days "
            "after fiscal-year-end; Dec-FYE funds dominate) have landed by "
            "end of Q1. Idempotent (latest-only UPSERT per CIK, #1245)."
        ),
        cadence=Cadence.yearly(month=4, day=1, hour=5, minute=0),
        # Annual cadence: a missed Apr-1 fire cannot roll forward cheaply
        # (a weekly job's missed window costs 7 days; this one costs a YEAR
        # of classification drift). catch_up_on_boot=True re-fires only when
        # genuinely overdue (last success > 1y ago, or never run) — after a
        # successful run next_fire is ~12 months out so a routine restart
        # does NOT re-trigger the heavy sweep.
        #
        # NOT exempt from the universal bootstrap gate, and it CANNOT be: the
        # carve-out (#1181) requires bounded single-digit-MB cost, but this is
        # a heavy per-filer SEC sweep. Consequence (the boot-time catch_up
        # evaluation trap): if the jobs process boots mid-bootstrap, the
        # catch-up is skipped with ``bootstrap_not_complete`` and does NOT
        # auto-re-fire when bootstrap later flips complete — it waits for the
        # next jobs-process restart (catch-up re-evaluates, now unblocked) or
        # the next Apr 1. Acceptable for an annual classifier: compose_filer_type
        # degrades to the 'INV' default until then, and the operator can
        # manually trigger it post-bootstrap (it is in _INVOKERS).
        catch_up_on_boot=True,
    ),
    # `sec_n_port_ingest` retired from SCHEDULED_JOBS post-#1155:
    # Layer 1/2/3 + sec_manifest_worker + manifest_parsers/sec_n_port.py
    # (#1133) carry every NPORT-P write to ownership_funds_observations
    # + ownership_funds_current. Function body + _INVOKERS entry
    # preserved — bootstrap stage 22 dispatches this job_name via
    # _INVOKERS, plus sweep-adapter nport_sweep + Admin "Run now"
    # remain operator-callable.
    ScheduledJob(
        name=JOB_ETORO_LOOKUPS_REFRESH,
        display_name="eToro lookup catalogues refresh",
        source="etoro",
        description=(
            "Weekly refresh of eToro's instrument-types + "
            "stocks-industries lookup catalogues into "
            "``etoro_instrument_types`` / ``etoro_stocks_industries`` "
            "(#515 PR 1). Frontend joins on these tables so the "
            "instrument page renders 'Stocks' / 'Healthcare' instead "
            "of numeric ids. Catalogues rarely churn; ~10s rows total "
            "across both endpoints so the refresh is bounded."
        ),
        # Sundays 04:30 UTC — staggered 30 min after
        # exchanges_metadata_refresh so both jobs don't hit eToro
        # back-to-back. Catch-up on boot for the same reason as the
        # exchanges refresh: fresh DB picks up labels without waiting
        # a week.
        cadence=Cadence.weekly(weekday=6, hour=4, minute=30),
        catch_up_on_boot=True,
    ),
    # #873 — Manifest worker tick.
    #
    # Drains pending + retryable ``sec_filing_manifest`` rows by
    # dispatching the registered parser for each row's source. Without
    # this entry the worker is module-imported but never invoked, so
    # every atom-discovered / per-CIK-polled / daily-index-reconciled
    # manifest row sits in ``pending`` forever and the ``/coverage/
    # manifest-parsers`` audit shows the full backlog as stuck.
    #
    # Cadence: every 5 min so fresh accessions parse within minutes of
    # discovery. The worker self-bounds to ``max_rows=100`` per tick,
    # so a single fire is short. Pre-#873 nothing registered any
    # parser, so this scheduler entry was deferred until at least one
    # parser is wired.
    ScheduledJob(
        name=JOB_SEC_MANIFEST_WORKER,
        display_name="SEC manifest worker tick",
        # #1478: own lane (not sec_rate). The drainer runs 20-37s mostly on DB
        # tombstoning; holding the producers' sec_rate lane that long starved
        # them (7/7 vs 0/7). Its own lane runs concurrently with the producers
        # — the per-IP 10 req/s budget is still enforced by the HTTP-layer
        # throttle (sec_edgar.py _PROCESS_RATE_LIMIT_*), not by this lane.
        source="sec_manifest",
        description=(
            "Drain pending + retryable sec_filing_manifest rows. "
            "Per-tick dispatch fetches the body, persists raw, parses, "
            "and writes typed observation rows for every source with a "
            "registered parser. Sources without a parser are debug-"
            "skipped and surface in /coverage/manifest-parsers."
        ),
        cadence=Cadence.every_n_minutes(interval=5),
        # Catch-up on boot: a fresh dev stack would otherwise wait
        # 5 min before processing any manifest backlog. The tick is
        # bounded at max_rows=100 so the boot cost is small.
        catch_up_on_boot=True,
    ),
    ScheduledJob(
        name=JOB_SEC_MANIFEST_PRE_RETENTION_SWEEP,
        display_name="SEC manifest pre-retention sweep",
        source="sec_manifest",
        description=(
            "Bulk-tombstone pending sec_filing_manifest rows older than "
            "their source's PRE-FETCH retention cutoff (Form 4 = today-3y; "
            "13D/13G = max(today-3y, 2024-12-18 XML-mandate)). Identical "
            "transition to the per-row parser gate, done in batched SQL "
            "with no HTTP — frees the worker's per-tick budget for "
            "fetchable rows. Reversible via sec_rebuild. #1686."
        ),
        # Daily 03:30 UTC keeps the rolling cutoff boundary swept; the
        # boot run clears the standing pre-retention backlog. Own lane is
        # the sec_manifest lane (DB-only, no SEC HTTP).
        cadence=Cadence.daily(hour=3, minute=30),
        catch_up_on_boot=True,
        prerequisite=_bootstrap_complete,  # no-op on empty DB pre-bootstrap
    ),
    # -- #1155 Layer 1 / 2 / 3 freshness redesign wiring -------------------
    ScheduledJob(
        name=JOB_SEC_ATOM_FAST_LANE,
        display_name="SEC Atom fast lane (Layer 1)",
        source="sec_rate",
        description=(
            "#1155 — Layer 1 of the #863-#873 freshness redesign. "
            "Every 5 min polls SEC's getcurrent Atom feed; filters to "
            "(cik IN data_freshness_index.cik) + (form mapped to "
            "ManifestSource); UPSERTs sec_filing_manifest rows for the "
            "manifest worker to drain. Single ~1 KB HTTP call covers the "
            "entire SEC universe — fastest discovery layer for 8-K / "
            "Form 4 / 13D/G."
        ),
        cadence=Cadence.every_n_minutes(interval=5),
        # Missed 5-min window = next fire picks up; no catch-up needed.
        catch_up_on_boot=False,
        # Gated until bootstrap completes — until then the universe is
        # empty and every Atom row's subject_resolver returns None, but
        # the gate saves the wasted HTTP fetch.
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_SEC_DAILY_INDEX_RECONCILE,
        display_name="SEC daily-index reconcile (Layer 2)",
        source="sec_rate",
        description=(
            "#1155 — Layer 2 of the #863-#873 freshness redesign. "
            "Daily 04:00 UTC reconcile reads yesterday's daily-index "
            "master.idx (~1 MB), filters to (cik IN universe) + (form "
            "mapped to ManifestSource), UPSERTs any sec_filing_manifest "
            "rows the Atom feed missed. Safety net against transient "
            "Atom outages."
        ),
        cadence=Cadence.daily(hour=4, minute=0),
        # Catch up on boot is the ENTIRE POINT of this safety net — a
        # stack restart at 06:00 UTC after a missed 04:00 fire must
        # still reconcile yesterday's index.
        catch_up_on_boot=True,
        # NO per-job prereq AND exempt from the universal bootstrap-
        # state gate (#1181). Layer 2 is the safety net against
        # missed Atom windows; daily-04:00-UTC cadence +
        # ``catch_up_on_boot`` means missing a fire = losing
        # yesterday's reconcile permanently. The universal gate
        # (PR1b-2 of #1064) would otherwise block every fire while
        # ``bootstrap_state != 'complete'``. Daily-index against an
        # empty/partial universe is a natural no-op
        # (``subject_resolver`` filters every unknown CIK). See spec
        # docs/superpowers/specs/2026-05-16-lane-b-discovery-firing.md
        # §4.2 for the carve-out eligibility contract.
        prerequisite=None,
        exempt_from_universal_bootstrap_gate=True,
    ),
    ScheduledJob(
        name=JOB_SEC_13F_NOTICE_SYNC,
        display_name="13F-NT supersession capture",
        source="sec_rate",
        description=(
            "#1639 — daily capture of 13F-NT (Notice) filings. A Notice "
            "declares the filer holds nothing reportable this quarter "
            "(its book is reported by other managers after a reorg), "
            "superseding the filer's prior 13F-HR. Reads yesterday's "
            "daily-index, fetches each Notice's primary_doc.xml for its "
            "<periodOfReport>, and upserts institutional_filer_13f_notices. "
            "The ownership rollup excludes a filer's stale HR when an NT "
            "for a later quarter exists — stops the Vanguard-style ~2x "
            "institutional double-count across filer reorgs."
        ),
        cadence=Cadence.daily(hour=5, minute=30),
        # Quarterly figure → daily latency is irrelevant, and a boot-time
        # fetch would compete for the sec_rate budget during startup. Skip
        # catch-up; the next daily fire suffices, and multi-day gaps are
        # covered by the manual ``institutional_13f_notice_backfill``.
        catch_up_on_boot=False,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_SEC_PER_CIK_POLL,
        display_name="SEC per-CIK poll (Layer 3)",
        # #1534 — own single-job lane. On ``sec_rate`` (shared by 25 jobs)
        # the hourly @ :00 fire lost the non-blocking advisory-lock race to
        # whichever sibling held the lane at :00 and skipped the whole hour
        # (starved 17h+ on dev; the #1510 watchdog kick hit the same lock and
        # no-opped). The SEC 10 req/s cap is the HTTP floor, not the lane, so
        # extraction is rate-safe. Disjointness: its only shared write target
        # (``sec_filing_manifest`` via idempotent ON CONFLICT upsert) is already
        # written concurrently by ``sec_manifest_worker`` from its own lane
        # since #1478. See app/jobs/sources.py ``sec_per_cik`` docstring.
        source="sec_per_cik",
        description=(
            "#1155 — Layer 3 of the #863-#873 freshness redesign. "
            "Hourly per-CIK reconcile reads data_freshness_index for "
            "subjects past expected_next_at (poll path) AND past "
            "next_recheck_at (recheck path for never_filed/error rows "
            "— #1155 G13). For each due subject calls submissions.json "
            "and UPSERTs new manifest rows. Bounded total budget split "
            "2/3 poll + ~1/3 recheck (default max_ciks=100 → 66+34) "
            "so error/never_filed backlog cannot starve scheduled "
            "polls. #3109: the budget counts CIKs, not subjects — "
            "submissions.json is entity-wide, so one fetch serves "
            "every due source of that CIK."
        ),
        cadence=Cadence.hourly(minute=0),
        catch_up_on_boot=False,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_SEC_MASTER_IDX_QUARTERLY_SWEEP,
        display_name="SEC master.idx quarterly sweep (G12)",
        source="sec_rate",
        description=(
            "G12 — cross-quarter discovery safety net. Weekly Sun "
            "05:15 UTC walks the current AND previous calendar "
            "quarter master.idx files (~250-300k rows / ~50 MB each), "
            "filters to (cik IN universe) + (form mapped to "
            "ManifestSource), UPSERTs any sec_filing_manifest rows the "
            "Atom + daily-index + per-CIK layers missed. Catches "
            "late-arriving amendments + tombstoned-CIK accessions. "
            ">1-quarter outage recovery is a Python REPL runbook — "
            "see spec docs/superpowers/specs/2026-05-17-g12-"
            "master-idx-quarterly-walker.md §3.1."
        ),
        cadence=Cadence.weekly(weekday=6, hour=5, minute=15),
        catch_up_on_boot=False,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_FINRA_SHORT_INTEREST_REFRESH,
        display_name="FINRA bimonthly short interest refresh (#915)",
        source="finra",
        description=(
            "G6 — bimonthly Equity Short Interest ingest. Daily 12:00 "
            "UTC probes the FINRA CDN for new settlement-date files at "
            "https://cdn.finra.org/equity/otcmarket/biweekly/ (15th + "
            "last business day of each month). Skips manifest-parsed "
            "settlement dates EXCEPT the two most-recent (revision "
            "window — FINRA publishes in-place revisionFlag='Y' "
            "corrections within 1-2 cycles). Per-file: store_raw (raw "
            "payload before parse, #1168) → conn.commit() → with "
            "conn.transaction(): parse pipe-delim → preloaded symbol "
            "resolver (~13k instruments) → bulk-UPSERT "
            "finra_short_interest_observations + "
            "finra_short_interest_current → manifest UPSERT 'parsed' "
            "(synth no-op parser dispatch shape, G7 sec_xbrl_facts "
            "precedent). Per-file failure isolated; partial success "
            "durable. v1 manual-trigger surface is zero-param; "
            "extended-window backfill (>400 days) via REPL runbook."
        ),
        cadence=Cadence.daily(hour=12, minute=0),
        catch_up_on_boot=False,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_ENGINE_BOOK_RISK_SNAPSHOT,
        display_name="Engine book risk snapshot (#3543)",
        source="risk_metrics",
        description=(
            "Daily 09:00 UTC, after the 03:00 full sync's candles — one row per completed NYSE "
            "session: the engine book's volatility (historical + EWMA), beta to SPY, concentration, "
            "2020/2022 stress and stale marks over the effective pot capital, compared with the "
            "mandate. Measurement only: nothing refuses, sizes or pages on it. A second run for a "
            "session is a no-op; no SPY close for the session yet fails the run with its reason, and "
            "the next daily fire (or a manual trigger) retries."
        ),
        cadence=Cadence.daily(hour=9, minute=0),
        catch_up_on_boot=True,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_KILL_SWITCH_DRILL,
        display_name="Kill-switch drill (#3614)",
        source="risk_metrics",
        description=(
            "Monthly on the 3rd at 06:12 UTC — activates the kill switch inside a transaction it always "
            "rolls back, checks that every broker-entry chokepoint refuses, and records the verdict, the "
            "book's SL/TP state and an estimated time-to-flat. With the switch already on it only observes. "
            "Never commits a kill-switch change; calls no broker method. A failed verdict is paged by the "
            "operator alert watch, not by this job; the run fails only when nothing was recorded."
        ),
        cadence=Cadence.monthly(day=DRILL_DAY, hour=DRILL_HOUR, minute=DRILL_MINUTE),
        catch_up_on_boot=True,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_FINRA_REGSHO_DAILY_REFRESH,
        display_name="FINRA RegSHO daily short volume refresh (#916)",
        source="finra",
        description=(
            "G6 — daily Short Sale Volume ingest. Daily 23:00 UTC "
            "probes the FINRA RegSHO daily CDN for new (trade_date, "
            "prefix) files at "
            "https://cdn.finra.org/equity/regsho/daily/. Six prefixes "
            "per trading day (CNMS / FNQC / FNRA / FNSQ / FNYX / "
            "FORF). Skips manifest-parsed (trade_date, prefix) pairs "
            "EXCEPT the two most-recent trade dates × 6 prefixes "
            "(revision window — FINRA corrects daily files in-place "
            "within 1-2 cycles). Per-file: store_raw (raw payload "
            "before parse, #1168) → parse pipe-delim → preloaded "
            "symbol resolver (~13k instruments) → bulk-UPSERT "
            "finra_regsho_daily_observations → manifest UPSERT "
            "'parsed' (synth no-op parser dispatch shape, G6/#915 + "
            "G7 sec_xbrl_facts precedent). Per-file failure isolated. "
            "Default backfill window 30 days; extended-window backfill "
            "via REPL runbook. Reuses the `finra` Lane + module-global "
            "throttle clock so combined bimonthly + daily fetch never "
            "exceeds 1 req/s polite floor."
        ),
        cadence=Cadence.daily(hour=23, minute=0),
        catch_up_on_boot=False,
        prerequisite=_bootstrap_complete,
    ),
    # -- #1233 PR-8 — Daily bulk-archive refresh (ETag-conditional) -------
    # All three target the same ``sec_bulk_download`` Lane so they
    # serialise behind the bootstrap downloader and behind each other
    # — the shared SEC per-IP budget is honoured by the rate limiter
    # inside ``refresh_bulk_archive_if_stale`` regardless.
    #
    # Cron schedules cluster post-SEC's nightly publish window (~03:00
    # ET / 07:00-08:00 UTC) so HEAD races are minimal and a fresh ETag
    # is available when the job fires.
    ScheduledJob(
        name=JOB_SEC_SUBMISSIONS_BULK_REFRESH,
        display_name="SEC submissions.zip daily refresh",
        source="sec_bulk_download",
        description=(
            "#1233 PR-8 — HEAD the SEC ``submissions.zip`` archive "
            "daily and re-download only when the server ETag has "
            "changed since the local sidecar. Closes the post-"
            "bootstrap freshness drift on the bulk plane. Daily 08:00 "
            "UTC lands ~1 h after SEC's 03:00 ET nightly rebuild. "
            "Skips silently while a bootstrap is running so PR-5b's "
            "reuse path is not raced. Skips on SEC 5xx + on missing "
            "ETag header — local file is never corrupted. Most fires "
            "transfer zero bytes; only when SEC re-publishes does the "
            "full ~1.5 GB stream."
        ),
        cadence=Cadence.daily(hour=8, minute=0),
        # No catch-up on boot — a missed 08:00 window naturally rolls
        # forward to the next day. Catching up on every dev-stack
        # restart could trigger a ~1.5 GB transfer on the boot path,
        # which violates the "bounded cost per fire" criterion of the
        # universal-gate carve-out and would burn SEC bandwidth on
        # operator workflow steps that don't need it.
        catch_up_on_boot=False,
        # Gated by the standard bootstrap-complete prerequisite so the
        # job stays quiet during first-install — the body's own
        # ``bootstrap_running`` fence is belt-and-braces for the case
        # where an operator re-runs bootstrap after first-install
        # already finished (status flips from ``complete`` →
        # ``running``).
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_STRATEGY_SIGNAL_SCAN,
        display_name="Strategy signal scan (#2394 §3.1)",
        source="strategy_scan",
        description=(
            "Daily 06:45 UTC — evaluates every strategy in "
            "STRATEGY_MANIFEST over the validated universe, on the "
            "manifest-declared completed_daily_bar cadence (COMPLETED bars "
            "only; no sub-day responsiveness, #2465). Fired signals are "
            "durable; routine detail is retained 90 days with durable counts. "
            "Runs one bar in ARREARS: a signal on "
            "the last bar of a series has no t+1, so it is "
            "not_evaluable/no_fill_bar, and the stores have no ON "
            "CONFLICT to correct it with — a same-day scan would "
            "record 6,185 real fired decisions a day as permanently "
            "unevaluable (measured, full population). The date it "
            "writes is the bar before the MODAL last bar across the "
            "loadable universe, not max(price_date), and the day is "
            "REFUSED if the modal share is below 2/3 — a refresh "
            "still in flight would otherwise be recorded as terminal "
            "refusals. Resumes from a per-(strategy_id, "
            "strategy_version) frontier watermark, so a re-run on the "
            "same frontier is a no-op and a market holiday neither "
            "writes nor wedges. Signals only: the 06:55 outcome job "
            "consumes manifest-owned level brackets and leaves immature "
            "windows pending rather than storing a false terminal result. Spec "
            "docs/proposals/ta/2026-08-08-strategy-signal-scan.md."
        ),
        # After the 03:00 orchestrator_full_sync has driven candles →
        # price_quarantine. The gap is generous on purpose: the scan reads
        # through the quarantine coverage table, so a run that overtakes the
        # quarantine recompute would see a stale rule-set version and load
        # fail-closed zeros for the affected instruments.
        cadence=Cadence.daily(hour=6, minute=45),
        # A missed window rolls forward: the next run's watermark is behind the
        # new frontier, so it writes the whole gap. Catching up on boot would
        # fire a ~2-minute full-corpus pass on every dev-stack restart for a day
        # the next scheduled fire covers anyway.
        catch_up_on_boot=False,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_STRATEGY_OUTCOME_RESOLUTION,
        display_name="Strategy forward outcome resolution (#2474)",
        source="strategy_scan",
        description=(
            "Daily 06:55 UTC — after the signal scan, resolves mature current-version "
            "level-based fills and immutable opportunity forecasts against the fail-closed "
            "live corpus. Incomplete windows remain pending without a database write; "
            "terminal outcomes are one immutable row per decision and rule-version pair, "
            "processed round-robin in bounded batches."
        ),
        cadence=Cadence.daily(hour=6, minute=55),
        catch_up_on_boot=False,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_STRATEGY_INTRADAY_HARVEST,
        display_name="Strategy intraday evidence harvest (#2477)",
        source="etoro",
        description=(
            "Every five minutes during the US regular-session collection window -- fetches at "
            "most twelve predeclared eToro research windows, "
            "retains completed NYSE-RTH bars only, removes watermark overlap and records gaps "
            "without imputation. One batch also records best bid/ask or an explicit missing/invalid "
            "coverage row for each unique panel instrument, at most once per five-minute bucket. "
            "The active versioned panel is deliberately small; storage remains retention-capped. "
            "Operator Run uses the same collector and can repair bars outside the automatic window."
        ),
        cadence=Cadence.every_n_minutes(interval=5),
        catch_up_on_boot=False,
        prerequisite=_strategy_intraday_collection_due,
    ),
    ScheduledJob(
        name=JOB_STRATEGY_OBSERVATION_RETENTION,
        display_name="Strategy observation retention (#2448)",
        source="strategy_scan",
        description=(
            "Daily 07:05 UTC — after the 06:45 scan and 06:55 outcome pass, drops whole expired "
            "range partitions: negative signal detail after 90 days, 30m bars "
            "after 24 months, 5m bars after 12 months and 1m bars after 30 days. "
            "Prospective five-minute quote samples expire after 24 months. Fired signals and "
            "daily counts are durable; quote outcomes retain their compact cost attribution."
        ),
        cadence=Cadence.daily(hour=7, minute=5),
        catch_up_on_boot=False,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_STRATEGY_AUTONOMOUS_PROMOTION,
        display_name="Autonomous stage promotion (#2843)",
        # Lane `strategy_scan` and not `strategy_execution`: this is DB-only
        # governance work with no broker call, and `strategy_execution` is held by
        # strategy_paper_cycle every five minutes, so a daily job landing there is a
        # daily job that skips. 07:20 puts it behind the 06:45 scan / 06:55 outcome /
        # 07:05 retention passes rather than racing them.
        source="strategy_scan",
        description=(
            "Daily 07:20 UTC — when the mandate carries approval_mode='autonomous', "
            "advance each eligible strategy by at most one declared stage on the "
            "evidence advance_strategy assembles, stamping promoted_by="
            "policy@<autonomy version> instead of an operator username. Skips the "
            "whole cycle under manual approval, an unconfigured mandate or a "
            "disabled pool. Relaxes no evidence bar and never reaches live_enabled."
        ),
        cadence=Cadence.daily(hour=7, minute=20),
        catch_up_on_boot=False,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_STRATEGY_HALT_FEED_REFRESH,
        display_name="Nasdaq strategy halt safety feed (#2507)",
        source="nasdaq",
        description=(
            "Every five minutes from 09:00 ET through the regular/early close plus 15 minutes — "
            "refreshes Nasdaq Trader's primary-source halt RSS into one current feed-state row "
            "and a 90-day provider-identity history. Missing, malformed or stale publication "
            "timestamps fail visibly; this safety feed can refuse but never create a trade."
        ),
        cadence=Cadence.every_n_minutes(interval=5),
        catch_up_on_boot=False,
        prerequisite=_strategy_halt_collection_due,
    ),
    ScheduledJob(
        name=JOB_CBOE_VIX_REFRESH,
        display_name="Cboe VIX daily context (#2574)",
        source="cboe",
        description=(
            "Daily 02:12 UTC — fetches Cboe official VIX daily OHLC history once, "
            "retains only 2021 onward as an internal non-tradable research series, "
            "and records source hash/freshness. Historical decisions may use only "
            "a close from an earlier New York date; no rolling indicators are stored."
        ),
        cadence=Cadence.daily(hour=2, minute=12),
        catch_up_on_boot=True,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_FRENCH_REFERENCE_REFRESH,
        display_name="Kenneth French factor references (#2912)",
        source="reference_data",
        description=(
            "Monthly day 10 at 03:05 UTC — conditionally fetches the official "
            "French monthly five-factor, momentum and reversal ZIPs, the "
            "value-weighted univariate-sort portfolios (B/M, E/P, CF/P, OP, INV, "
            "accruals, net issues, variance, residual variance, beta) and the 49 "
            "industries (#3623), retains exact raw responses, and normalizes "
            "percent returns to decimal returns."
        ),
        cadence=Cadence.monthly(day=10, hour=3, minute=5),
        catch_up_on_boot=True,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_AQR_REFERENCE_REFRESH,
        display_name="AQR factor references (#2912, #3623)",
        source="reference_data",
        description=(
            "Monthly day 10 at 03:15 UTC — conditionally fetches AQR's official "
            "Value and Momentum Everywhere, Quality Minus Junk, Betting Against "
            "Beta and Time Series Momentum monthly workbooks, retaining the raw "
            "XLSX and its typed factor observations."
        ),
        cadence=Cadence.monthly(day=10, hour=3, minute=15),
        catch_up_on_boot=True,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_FRED_REFERENCE_REFRESH,
        display_name="FRED macro references (#2912)",
        source="reference_data",
        description=(
            "Daily 03:25 UTC — conditionally fetches official no-key FRED CSVs "
            "for DGS3MO and USREC, and the Federal Reserve's Excess Bond Premium CSV "
            "(every re-estimated release kept, #3622), retaining exact responses "
            "with explicit units."
        ),
        cadence=Cadence.daily(hour=3, minute=25),
        catch_up_on_boot=True,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_FACTOR_LIBRARY_REFERENCE_REFRESH,
        display_name="Published factor libraries (#3623)",
        source="reference_data",
        description=(
            "Monthly day 10 at 03:35 UTC — conditionally fetches the global-q q5 "
            "monthly factors (newest year-stamped file) and the JKP USA monthly "
            "capped-value-weight factor returns and the OSAP predictor long-short "
            "returns (file resolved from the OSAP data page), retaining exact raw responses and "
            "typed decimal returns, for construction validation."
        ),
        cadence=Cadence.monthly(day=10, hour=3, minute=35),
        catch_up_on_boot=True,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_IBKR_BORROW_ARCHIVE,
        display_name="IBKR borrow-fee archive (#3622)",
        source="reference_data",
        description=(
            "Daily 20:45 UTC — downloads IBKR's anonymous shortstock usa.txt (borrow "
            "fee, rebate and availability per US name; no upstream history), keeps the "
            "gzip payload and typed rows. FAILS on a file with broken framing, and "
            "when the feed serves an already-archived file stamped over 24h ago."
        ),
        cadence=Cadence.daily(hour=20, minute=45),
        catch_up_on_boot=True,
        # No upstream history and an idempotent, self-stamped append: a late fire beats a lost day.
        rearm_on_lost_fire=True,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_ETORO_DIVIDEND_CALENDAR_CAPTURE,
        display_name="eToro dividend calendar capture (#3740)",
        source="reference_data",
        description=(
            "Daily 12:40 UTC (before the US open) — stores eToro's public dividend "
            "calendar page exactly as served (status, headers, gzip body), with no "
            "parsing. eToro keeps no history. FAILS, after storing the response, on a "
            "non-200 or a page with no calendar rows."
        ),
        cadence=Cadence.daily(hour=12, minute=40),
        catch_up_on_boot=True,
        # No upstream history and an append stamped with its own fetch clocks: a late fire beats a lost day.
        rearm_on_lost_fire=True,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_TAX_FX_REFRESH,
        display_name="Tax FX refresh, Bank of England (#3616)",
        source="db",
        description=(
            "Daily 11:43 UTC (after the Bank's 10:00 London update aim) — fetches XUDLUSS "
            "from 2019 and the GOV.UK bank-holiday calendar, stores both bodies, and "
            "accepts a rate only once two consecutive eligible responses agree. FAILS on "
            "a skipped or refused run, or when the accepted horizon falls more than 4 "
            "working days behind."
        ),
        cadence=Cadence.daily(hour=11, minute=43),
        catch_up_on_boot=True,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_MARKET_CAP_PIT_REBUILD,
        display_name="Point-in-time market cap rebuild (#3841)",
        source="db",
        description=(
            "Daily 08:20 UTC (after the nightly daily_candle_refresh, measured finishing by 06:50) — rebuilds the "
            "share-count steps behind instrument_market_cap_pit for the validated US universe: SEC share counts "
            "timed by EDGAR acceptance, on a price basis measured from 13F value / shares, checked against Form 4 "
            "trade prices and the public float. One transaction; a failed build leaves the previous one active."
        ),
        cadence=Cadence.daily(hour=8, minute=20),
        catch_up_on_boot=True,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_SEC_ACCEPTANCE_REFILL,
        display_name="SEC acceptance time from the EDGAR header (#3714)",
        # Own lane: a fire holds it for its whole request budget, which would starve the sec_rate producers.
        source="sec_acceptance",
        description=(
            "Every 10 minutes — fetches up to 500 archived EDGAR submission headers and writes each one's "
            "<ACCEPTANCE-DATETIME> (Eastern local time) to sec_filing_manifest.accepted_at, with the check stored "
            "beside it. New priority-form filings first, then the frozen pre-#3714 values, oldest accession first. "
            "Nothing else can write that column. FAILS when it attempted rows and none got a final answer."
        ),
        cadence=Cadence.every_n_minutes(interval=10),
        catch_up_on_boot=False,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_TAX_BROKER_EVIDENCE_REFRESH,
        display_name="Tax evidence from the broker record (#3616 slice 3c)",
        source="db",
        description=(
            "Daily 12:13 UTC (after tax_fx_refresh and the morning portfolio syncs) — asks the "
            "broker's order lookup about the ledger's orders, at most 40 per run, and stores "
            "every response as received; lookups may expire, so capture runs early. FAILS on "
            "a refused run (no ledger scope, or a scope in another environment)."
        ),
        cadence=Cadence.daily(hour=12, minute=13),
        catch_up_on_boot=True,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_STRATEGY_PAPER_CYCLE,
        display_name="Strategy paper lifecycle (#2450)",
        source="strategy_execution",
        description=(
            "Every five minutes — demo-only reconciliation, current health "
            "blocks, exact owned-position protection and at most five newest "
            "eligible fired entries. Real credentials are refused; health "
            "polling updates five bounded rows rather than appending heartbeats."
        ),
        cadence=Cadence.every_n_minutes(interval=5),
        catch_up_on_boot=False,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_AI_TRIAL_DECISION_RUN,
        display_name="AI trial decision run (#3471)",
        source="ai_trial",
        description=(
            "Every 30 minutes from 23:30 UTC until New York midnight — the AI-discretionary-v1 demo "
            "trial's decision for the next NYSE session: the shortlist's bars brought to the last "
            "session first (not there yet → no claim, retried next fire), then one claimed run, a "
            "point-in-time pack, one tool-less claude -p call, a validated response and the random "
            "control drawn, all published in one transaction. Refused runs are recorded. Does nothing "
            "without a frozen declaration, and never runs while the regular session is open."
        ),
        # #3529: retried through the window, because the first fire can precede the session's bars
        # and the claim is one per session. Every day, not Mon-Fri: a fire whose target session
        # already has a run returns `duplicate` from a read before any fetch or broker call. :00
        # and :30 only, so no fire lands on the fund-v1 job's 23:45 in the shared lane.
        cadence=Cadence.every_n_minutes(interval=AI_TRIAL_DECISION_RETRY_MINUTES),
        # A post-close boot catch-up is the same decision a little later; one on the target
        # session's own date is skipped by the service (it would read that session's bars).
        catch_up_on_boot=True,
        # The body is idempotent (one claim per session) and bounds its own lateness (the
        # target-date guard), so a delayed fire is still worth running — but only within its own
        # slot: half the interval, so a late fire can never run alongside its successor.
        misfire_grace_seconds=AI_TRIAL_DECISION_RETRY_MINUTES * 60 // 2,
        prerequisite=_all_of(_bootstrap_complete, _ai_trial_decision_in_window),
    ),
    ScheduledJob(
        name=JOB_AI_TRIAL_FUND_DECISION_RUN,
        display_name="AI trial fund-v1 decision run (#3515)",
        source="ai_trial",
        description=(
            "Daily 23:45 UTC — the AI-discretionary-fund-v1 demo trial's decision run: v1's run with two "
            "extra pack blocks (periodic-report figures and MD&A). Does nothing without its own frozen "
            "declaration, and refuses v1_not_wound_down on every fire until the v1 trial is terminal with "
            "nothing outstanding (fund-v1 spec §0 rule 2)."
        ),
        # 15 minutes after v1's run so the two never contend for the lane in the normal case; they
        # never both have work (fund-v1 runs only after v1 is wound down).
        cadence=Cadence.daily(hour=AI_TRIAL_FUND_DECISION_FIRE.hour, minute=AI_TRIAL_FUND_DECISION_FIRE.minute),
        # Same lateness bound and idempotence as v1's decision run (the target-date guard, one
        # claim per session).
        catch_up_on_boot=True,
        misfire_grace_seconds=4 * 60 * 60,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_RANKING_POT_REBALANCE,
        display_name="Ranking pot monthly rebalance (#2842)",
        # The scheduled scorer's lane: the pot's own `compute_rankings` run (§4 step 1) must never
        # overlap it. :40 keeps clear of retry_deferred_recommendations (:30) on the same lane.
        source="db",
        description=(
            "Hourly — ranking-pot-v1's monthly rebalance. Acts only in the first five NYSE sessions of a "
            "month, between 23:30 UTC after a session and 12:00 UTC the next day, once that session's bars "
            "have landed: its own scoring run, the input gates, and the published input snapshot. Closes "
            "any month that can no longer be decided as skipped. Does nothing without a frozen declaration."
        ),
        cadence=Cadence.hourly(minute=RANKING_POT_FIRE_MINUTE),
        # A late fire is the next hourly fire's work: the body re-derives the window and the month.
        catch_up_on_boot=False,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_RANKING_POT_STEP,
        display_name="Ranking pot daily step (#2842)",
        # The rebalance's lane, so a step never overlaps the publication it may consume.
        source="db",
        description=(
            "Hourly — ranking-pot-v1's online books: from 09:00 UTC after each NYSE session, advances the shadow "
            "and the 9,999 controls one session from that session's stored bars, applying a published monthly "
            "rebalance first when one targets the session. Refuses (and retries) when too many bars are missing. "
            "Does nothing before the first decided rebalance."
        ),
        cadence=Cadence.hourly(minute=RANKING_POT_STEP_FIRE_MINUTE),
        # The body steps every due session in order, so a missed fire is the next fire's work.
        catch_up_on_boot=False,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_RANKING_POT_V2_REBALANCE,
        display_name="Ranking pot v2 monthly rebalance (#3592)",
        # v1's lane (the scheduled scorer's): v2's own `compute_rankings` run never overlaps it or v1's. No new
        # lane — the dev cluster has no connection headroom (v2 spec §4).
        source="db",
        description=(
            "Hourly — ranking-pot-v2's monthly rebalance (shadow only). v1's window and due rule; before scoring, "
            "the days-to-cover and insider-history gates against the frozen baselines; then its own scoring run, "
            "the input gates, the insider and short-interest read, and the published input snapshot. Closes any "
            "month that can no longer be decided as skipped. Does nothing without a frozen v2 declaration."
        ),
        cadence=Cadence.hourly(minute=RANKING_POT_V2_FIRE_MINUTE),
        # A late fire is the next hourly fire's work: the body re-derives the window and the month.
        catch_up_on_boot=False,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_RANKING_POT_V2_STEP,
        display_name="Ranking pot v2 daily step (#3592)",
        # The rebalances' lane, so a step never overlaps the publication it may consume.
        source="db",
        description=(
            "Hourly — ranking-pot-v2's online books (shadow only): from 09:00 UTC after each NYSE session, advances "
            "the shadow, the 9,999 stratified controls, the no-SL/TP variant and the v1-reference book one session "
            "from that session's stored bars, applying a published v2 rebalance first when one targets the session. "
            "Refuses (and retries) when too many bars are missing. Does nothing before the first decided rebalance."
        ),
        cadence=Cadence.hourly(minute=RANKING_POT_V2_STEP_FIRE_MINUTE),
        # The body steps every due session in order, so a missed fire is the next fire's work.
        catch_up_on_boot=False,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_RANKING_POT_EXECUTE,
        display_name="Ranking pot entry execution (#2842)",
        # The AI trial's lane: both submit demo entries under the allocator lock (`runtime.execution_lane_for`).
        source="ai_trial",
        description=(
            "Hourly — submits ranking-pot-v1's executed-book entries for today's session to demo through the "
            "pot executor's gates, in entry order, from 15:00 UTC while the regular session is open. An entry "
            "whose slot is still held by a closing position is retried by a later fire that session. Demo only; "
            "does nothing before the pot is activated."
        ),
        # :05, clear of `ai_trial_execute` (15:00) and the decision runs (:00 / :30) on the same lane.
        cadence=Cadence.hourly(minute=RANKING_POT_EXECUTE_FIRE_MINUTE),
        # The body refuses outside the session and before 15:00 UTC, and the executor is idempotent per signal.
        catch_up_on_boot=False,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_MOMENTUM_BOOK,
        display_name="Momentum book (#3822)",
        source="ai_trial",
        description=(
            "Hourly — on a NYSE session from 15:00 UTC: forms the month's momentum book if it is due (risk-adjusted "
            "12-1 momentum, top 30 US large caps), closes held names that left the book, then submits the "
            "formation's entries to demo through the momentum executor's gates. Demo only; does nothing before "
            "the momentum-30 deployment is activated."
        ),
        cadence=Cadence.hourly(minute=MOMENTUM_BOOK_FIRE_MINUTE),
        # The body refuses outside the session and before 15:00 UTC; formation and execution are idempotent.
        catch_up_on_boot=False,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_AI_TRIAL_EXECUTE,
        display_name="AI trial leg execution (#3471)",
        source="ai_trial",
        description=(
            "Daily 15:00 UTC (in session in both EDT and EST) — submits each published AI-trial leg "
            "for today's session to demo through the trial executor's gates, arm before control; a leg "
            "whose session has passed is refused as decision_expired. Demo only; skips outside the "
            "regular session."
        ),
        cadence=Cadence.daily(hour=15, minute=0),
        catch_up_on_boot=True,
        # Same argument: the body refuses outside the session and before 15:00 UTC, and the
        # executor is idempotent per signal, so a late fire can only execute in-window legs.
        misfire_grace_seconds=4 * 60 * 60,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_CORE_REBALANCE_OBSERVATION,
        display_name="Core/cash rebalance observation (#2603)",
        # Own lane, NOT ``etoro`` and NOT ``strategy_execution``.
        #
        # ``strategy_execution`` is held by strategy_paper_cycle every five
        # minutes, so a daily job landing there is a daily job that skips. The
        # original ``etoro`` choice then hit the identical failure one lane
        # over, and harder: ``daily_candle_refresh`` runs as an orchestrator
        # layer whose ``_run_legacy`` holds ``job_source:etoro`` across its
        # WHOLE body — 3.2-3.8 h, measured 09-15 -> 09-18 — and it spans 22:45
        # every day. The ~11.5 s patient backoff (#1710) cannot outlast that, so
        # 4 of 4 fires recorded ``lane_busy`` and this job had NEVER completed a
        # run (0 ``success`` rows in 28 days).
        #
        # ⚠ The lane was never what bounded the request budget — ``Lane``'s own
        # docstring says a lane is a job-overlap bucket, not a rate limiter
        # (#1478). This job's ONE ``get_account_risk_snapshot`` call sits in
        # eToro's documented ``E_account_read`` pool (60/min,
        # ``etoro_quota_lanes.py``) — up to 4 ATTEMPTS once a day
        # (``ResilientClient`` defaults to ``max_retries=3``), against a
        # co-tenant already paced at 1.1 s. It cannot breach the pool.
        source="etoro_core_rebalance",
        description=(
            "Daily — observe the core sleeve from one informational eToro "
            "account-risk snapshot and store one append-only rebalance "
            "verdict, including holds and refusals. Demo-only. Skips without "
            "any broker call when no mandate carries a core instrument."
        ),
        # 22:45 UTC — after the US close (~21:00 UTC), the same anchor
        # db_eod_snapshot records for its 22:30 slot, and 15 min after it.
        # ⚠ The offset is scheduling hygiene, not an invariant: overrun,
        # catch-up and manual dispatch can still overlap and the LANE is what
        # serialises. ⚠ Daily means each CALENDAR day, so this also fires on
        # weekends and holidays; those ticks record a true flat re-observation.
        # Gating on us_market_status would be wrong — settled-decisions permits
        # a non-US core instrument whose venue we have no calendar for.
        cadence=Cadence.daily(hour=22, minute=45),
        catch_up_on_boot=False,
        # #2603 — the lane split above removed the CAUSE of the 4 lost days;
        # this covers the CLASS, because a daily fire lost to any future lane
        # holder is still a day with no rebalance verdict on a live sleeve.
        #
        # The predicate on the field is met: the body sizes nothing, quotes no
        # cost and submits nothing (see ``core_rebalance_observation``'s own
        # docstring), it appends to ``strategy_core_rebalance_intents``, and the
        # submission gate reads the latest intent — so a duplicate is an extra
        # append, not a double-spend.
        #
        # ⚠ A re-fire at 23:45 observes the sleeve at 23:45. It does NOT
        # reconstruct the 22:45 observation, and nothing here should be read as
        # claiming it does. Admitted because one verdict an hour late beats the
        # zero verdicts this job produced on each of those 4 days.
        rearm_on_lost_fire=True,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_CORE_REBALANCE_EXECUTION,
        display_name="Core/cash rebalance execution (#3359)",
        # Shares ``etoro_core_rebalance`` with the observation, deliberately: both
        # evaluate the same sleeve and write the same intents table, and 14:57 vs
        # 22:45 never overlap on schedule. Still dispatched on the GENERAL execution
        # lane (a source buys no lane -- ``execution_lane_for``), where admission
        # waits of up to ~1033 s were measured on 2026-09-18. A late admission is
        # SAFE here: the executor re-proves quote age, account-risk age and the open
        # session under the submission lock, so a fire admitted after the close is
        # refused ``core_market_session_closed`` rather than acted on.
        source="etoro_core_rebalance",
        description=(
            "Daily, acting only while the core venue's session is open — settle an unresolved core order, else "
            "evaluate the core sleeve against its mandate and submit at most one "
            "guarded rebalance order through the same executor as the attended "
            "endpoint. Demo-only; skips without credentials or a broker call when "
            "no enabled mandate exists or the core venue is closed."
        ),
        # 14:57 UTC is inside EVERY NYSE regular session AND every full LSE session
        # (#3781: the core may move to CSPX.L). The UTC window open in both venues
        # under every DST combination is 14:30-15:30: NYSE opens 14:30 UTC in EST,
        # and the LSE closes 15:30 UTC in BST (16:30 London). The US and UK change
        # clocks on different dates, and those weeks only widen the window. The old
        # 15:37 was 16:37 London in BST, after the LSE close. 14:57 sits near the
        # middle, so a late lane admission (~1033 s measured) still lands before
        # 15:30. Both half days are fine for the NYSE (13:00 ET is 17:00/18:00 UTC);
        # the LSE's 12:30 half day closes before any NYSE open, so it skips.
        # It is off the five-minute grid so it does not land on the same tick as
        # ``strategy_paper_cycle`` (the other core-order reconciler), and two minutes
        # after a ``core_candidate_quote_refresh`` fire, so the quote the preflight
        # reads is post-open (the 09-23 acceptance's pre-open POST refused
        # ``core_quote_stale``).
        cadence=Cadence.daily(hour=14, minute=57),
        # Submits orders: never as a surprise catch-up on boot, and never re-armed
        # (``rearm_on_lost_fire`` stays False -- same contract as
        # ``execute_approved_orders``). A lost fire costs one session's evaluation.
        catch_up_on_boot=False,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_ETORO_CROWD_SNAPSHOT,
        display_name="eToro crowd positioning snapshot (#3381)",
        # Its own SOURCE lane: a source is a job-overlap bucket, not an execution
        # permit, so it costs no pool connection (#1472 has zero headroom on
        # permits, none on sources), and no other job can hold it at fire time.
        # One paged search on market-data quota F, ~6 s. 21:52 UTC is after the
        # NYSE close in both DST regimes (20:00 / 21:00 UTC) and off the 5-minute
        # grid.
        source="etoro_crowd",
        description=(
            "Daily after the US close — record eToro's per-instrument crowd positioning (buy/sell/holding %, "
            "popularity and trader-change windows) with each row's raw item and page fetch time. Forward-only: "
            "eToro serves no history, so the recording clock is the dataset. Failed collections are recorded too."
        ),
        cadence=Cadence.daily(hour=21, minute=52),
        # A late snapshot is honestly stamped by its own fetch time and appends a
        # new row, never an edit, so a missed day is better recorded late than lost.
        catch_up_on_boot=True,
        rearm_on_lost_fire=True,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_ETORO_INVESTOR_SNAPSHOT,
        display_name="eToro top-investor cohort snapshot (#3381)",
        # Reuses the crowd recorder's SOURCE lane (#3381: no new lane), which
        # serialises the two recorders. 22:07 UTC follows the 21:52 crowd fire,
        # is after the NYSE close in both DST regimes and is off the 5-minute grid.
        source="etoro_crowd",
        description=(
            "Daily — record eToro's popular-investor ranking and the live positions of a sticky top-investor "
            "cohort (docs/proposals/etl/2026-09-25-3381-investor-cohort-recorder.md). Forward-only: eToro serves "
            "no position history. Failed and partial collections are recorded too."
        ),
        cadence=Cadence.daily(hour=22, minute=7),
        # Same argument as the crowd snapshot: a late snapshot is honestly
        # stamped and appended, a lost day is unrecoverable.
        catch_up_on_boot=True,
        rearm_on_lost_fire=True,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_COPY_TRADER_DISCOVERY,
        display_name="eToro trader discovery + gain history (#189)",
        # Shares the #3381 recorders' SOURCE lane: the lane serialises everything that spends eToro's
        # social quotas. 22:37 UTC is after the 22:07 investor snapshot and off the 5-minute grid.
        source="etoro_crowd",
        description=(
            "Daily — sweep eToro people/search for popular investors, upsert them into copy_traders "
            "(traders we do not copy included), snapshot their stats with a quality score and pull the "
            "monthly/yearly gain series of the best-scored. Read-only; a human still approves who to copy."
        ),
        cadence=Cadence.daily(hour=22, minute=37),
        catch_up_on_boot=True,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_ETORO_PERISHABLES_SNAPSHOT,
        display_name="eToro perishables snapshot — rates, eligibility, what-if costs (#3381)",
        # Same SOURCE lane as the other two #3381 recorders (no new lane). 19:07 UTC is
        # inside NYSE regular hours on a full day in both DST regimes, off the 5-minute
        # grid, and runs eligibility first so it normally clears the :20 fire of
        # core_eligibility_refresh, the other lane-B client (spec §Quota).
        source="etoro_crowd",
        description=(
            "Daily — record rates for the sticky instrument universe, account eligibility (incl. x1 short "
            "availability) and what-if open costs for a sticky cohort-held panel "
            "(docs/proposals/etl/2026-09-25-3381-perishables-recorder.md). Forward-only: eToro serves no "
            "history. Failed and partial collections are recorded too."
        ),
        cadence=Cadence.daily(hour=19, minute=7),
        # Same argument as the other recorders: a late snapshot is honestly stamped,
        # a lost day is unrecoverable.
        catch_up_on_boot=True,
        rearm_on_lost_fire=True,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_ETORO_SESSION_RATES_CAPTURE,
        display_name="eToro session rates capture — hourly bid/ask for the cost model's universe (#3545)",
        # Same SOURCE lane as the #3381 recorders (no new lane). :37 UTC is :37 ET in both DST
        # regimes, so the session fires are 09:37-15:37 ET (7 a full day, 4 a half day). Clear of
        # core_eligibility_refresh (:20), quotes_refresh (:23) and the daily recorder (19:07,
        # measured <= 23 min). Spec: docs/proposals/etl/2026-10-03-3545-session-rate-capture.md.
        source="etoro_crowd",
        description=(
            "Hourly while the NYSE regular session is open — record eToro bid/ask for the validated "
            "universe (the cost model's calibration population), so a recalibration can see every hour "
            "of the session rather than the one the daily recorder samples. Forward-only."
        ),
        cadence=Cadence.hourly(minute=37),
        # No catch-up and no rearm: a capture late enough to miss its hour is not that hour's
        # sample. A lost hour stays absent and the coverage report shows it.
        catch_up_on_boot=False,
        prerequisite=_all_of(_bootstrap_complete, _nyse_session_open_now),
    ),
    ScheduledJob(
        name=JOB_ETORO_CLOSING_PRICE_CAPTURE,
        display_name="eToro official closing price capture (#3740)",
        # Same SOURCE lane as the #3381 recorders (no new lane), after its 22:07 fire. 23:17 UTC is after
        # the US close in both DST regimes and before the next Asian open, so `officialClosingPrice` is the
        # session just ended for US names. One request on lane F.
        source="etoro_crowd",
        description=(
            "Daily 23:17 UTC — stores eToro's official closing prices for every instrument (latest, "
            "previous day, week and month-end) exactly as served (gzip body, status, clocks), without "
            "transformation; the JSON is decoded only to count rows. eToro keeps no history. FAILS, after "
            "storing the response, on a non-200 or a body with no instrument rows."
        ),
        cadence=Cadence.daily(hour=23, minute=17),
        catch_up_on_boot=True,
        # No upstream history and an append stamped with its own fetch clocks: a late fire beats a lost day.
        # This covers LOST fires (lane_busy, misfire). A fire that runs and fails on a transport error stores
        # nothing and fails the run; `record_job_finish` stamps a transient failure's `next_retry_at` and
        # `jobs_retry_sweeper` re-fires it (#1509), as for every scheduled job.
        rearm_on_lost_fire=True,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_CORE_ELIGIBILITY_REFRESH,
        display_name="Core eligibility revalidation (#2603)",
        # Own lane. This entry previously read ``etoro``, "the lane that owns
        # that budget", and noted that the shared lane also serialised this job
        # with ``core_rebalance_observation`` "so neither holds the broker
        # session while the other is mid-batch". BOTH halves are revised here,
        # deliberately and with the evidence, rather than quietly dropped:
        #
        # 1. ``etoro`` cost this job 18 fires between 09-14 and 09-18, all 18
        #    inside a ``daily_candle_refresh`` sweep holding the lane for 3.2-3.8
        #    h. A lane is a job-overlap bucket, not a rate limiter (``Lane``
        #    docstring, #1478), so it never was what owned the budget.
        # 2. The serialisation it bought was protecting against an overlap that
        #    cannot contend *with the observation*: eToro documents this job's
        #    endpoint as a DEDICATED 20/min quota
        #    (``etoro_quota_lanes.LANES['B_eligibility']``), while the
        #    observation's call draws on ``E_account_read``. Two separate
        #    quotas, so those two cannot exhaust each other. eToro auth is a
        #    per-request header pair, not an exclusive session.
        #    ⚠ "Dedicated" is per ENDPOINT, not per JOB — ``strategy_position_
        #    manager.check_instrument_n`` hits the same endpoint and always did,
        #    so this lane is not a private budget and must not be read as one.
        #    ⚠ The bound is ATTEMPTS: ``ResilientClient`` defaults to
        #    ``max_retries=3``, so the 100-instrument cap is up to 400 attempts.
        #
        # SEPARATE from ``etoro_core_rebalance`` rather than one shared lane:
        # this job is capped at 100 requests x 3.33 s (~333 s of sleeps before
        # any HTTP; one observed failure ran 1022.8 s), so a :20 fire can still
        # be running at :45 and a shared lane would re-create exactly the
        # starvation being fixed — the ``db_liveness`` / ``db_retry`` call
        # (#1526), not one ``db_infra``.
        source="etoro_core_eligibility",
        description=(
            "Hourly — re-ask eToro about instruments already proved on this "
            "account whose latest proof has passed half of "
            "CORE_ELIGIBILITY_MAX_AGE, or was observed under superseded "
            "credentials. Informational and NON-WIDENING: it can never add an "
            "instrument the proofs table does not already carry. Demo-only. "
            "Skips without any broker call when nothing is due."
        ),
        # Hourly at :20, clear of the :45 core observation and of the top of the
        # hour where most other jobs cluster.
        #
        # ⚠ The cadence is not cosmetic and is READ BY A TEST:
        # CORE_ELIGIBILITY_REFRESH_AGE + one tick must stay under
        # CORE_ELIGIBILITY_MAX_AGE, and the test resolves "one tick" from THIS
        # entry rather than from a literal hour -- so moving this to `daily`
        # fails the test instead of silently deleting the margin.
        cadence=Cadence.hourly(minute=20),
        catch_up_on_boot=False,
        # #2603 — this job lost 18 fires between 09-14 and 09-18 to the lane
        # described above. The predicate on the field is met and this entry
        # makes the strongest case of the two: the body is explicitly
        # "informational and NON-WIDENING", it re-asks about instruments the
        # proofs table already carries, and when nothing is due it skips with
        # ``prereq_missing`` before any broker call — so a late or duplicate run
        # costs one no-op.
        #
        # ⚠ A lost fire here is not merely late work, it eats the proof-age
        # margin the cadence comment above is pinned to: the test requires
        # CORE_ELIGIBILITY_REFRESH_AGE + one tick to stay under
        # CORE_ELIGIBILITY_MAX_AGE, and a silently-dropped tick spends that
        # margin without anything recording that it did.
        rearm_on_lost_fire=True,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_SEC_COMPANYFACTS_BULK_REFRESH,
        display_name="SEC companyfacts.zip daily refresh",
        source="sec_bulk_download",
        description=(
            "#1233 PR-8 — HEAD the SEC ``companyfacts.zip`` archive "
            "daily and re-download on ETag change. Daily 08:30 UTC "
            "staggers 30 min after the submissions refresh so the two "
            "potential ~1.4-1.5 GB transfers don't share the SEC "
            "stream budget. Same bootstrap fence + skip semantics as "
            "the submissions job."
        ),
        cadence=Cadence.daily(hour=8, minute=30),
        catch_up_on_boot=False,
        prerequisite=_bootstrap_complete,
    ),
    ScheduledJob(
        name=JOB_SEC_QUARTERLY_DATASETS_BULK_REFRESH,
        display_name="SEC quarterly datasets bulk refresh",
        source="sec_bulk_download",
        description=(
            "#1233 PR-8 — HEAD every quarterly SEC dataset archive "
            "(Form 13F rolling windows + Insider Transactions + "
            "Form N-PORT) and re-download those whose ETag changed. "
            "Monthly on the 5th at 06:00 UTC — after SEC's quarterly "
            "publication cycle has settled (publishes typically land "
            "within the first few business days of each new quarter; "
            "the 5th gives the catalogue time to stabilise before we "
            "probe). Same bootstrap fence + per-archive skip "
            "semantics. Most months no quarterly archive will have "
            "changed and the job transfers zero bytes — the HEADs are "
            "the only SEC traffic."
        ),
        cadence=Cadence.monthly(day=5, hour=6, minute=0),
        catch_up_on_boot=False,
        prerequisite=_bootstrap_complete,
    ),
    # -- On-demand jobs are NOT listed here.  They stay in _INVOKERS
    # (runtime.py) so "Run now" in the Admin UI works, but they are
    # not registered with APScheduler and do not participate in
    # catch-up.  Currently on-demand:
    #   * daily_tax_reconciliation
    #   * sec_manifest_tombstone_stale (#1614) — the #1131 stale-failed-
    #     upsert backfill.  Drained: zero candidates, rows_tombstoned=0 on
    #     every run, and the source bug (#1131 split transient vs
    #     deterministic) means the candidate shape cannot recur, so the
    #     job self-deactivates by design.  Retired from the daily 05:30
    #     cadence because each zero-candidate no-op lost the db-lane
    #     tick-race against its siblings (#1526/#1527/#1534 class) and
    #     surfaced a false-red "schedule missed" verdict on the admin
    #     Processes page.  Kept manual-trigger-only via
    #     POST /jobs/sec_manifest_tombstone_stale/run for the (unlikely)
    #     resurfacing of a pre-#1131 row; source-lock ("db") in
    #     app/jobs/sources.py::MANUAL_TRIGGER_JOB_SOURCES + zero-param
    #     metadata in param_metadata.py::MANUAL_TRIGGER_JOB_METADATA
    #     complete the manual-only triangle.
]


# #1690 — name → ScheduledJob lookup for the per-job statement_timeout.
# ``_tracked_job`` reads ``statement_timeout_ms`` off this. A name not present
# (manual-trigger jobs not registered in ``SCHEDULED_JOBS``) resolves to no
# bound — the intended exemption for heavy operator-initiated jobs.
_JOBS_BY_NAME: dict[str, ScheduledJob] = {job.name: job for job in SCHEDULED_JOBS}


def compute_next_run(cadence: Cadence, now: datetime) -> datetime:
    """Return the next future occurrence of ``cadence`` after ``now``.

    The returned datetime is strictly greater than ``now`` — if ``now`` lands
    exactly on a fire time we return the *following* one, which matches how
    APScheduler reports ``next_run_time`` immediately after a fire.

    ``now`` must be timezone-aware (UTC). The result is also UTC.

    See module docstring for cadence semantics. This is a pure function so it
    can be unit-tested without DB or scheduler setup.
    """
    if now.tzinfo is None:
        raise ValueError("compute_next_run requires a timezone-aware 'now'")
    now_utc = now.astimezone(UTC)

    if cadence.kind == "every_n_minutes":
        # Next slot is the smallest k*interval minute past the current hour
        # that is strictly after now.
        interval = cadence.interval_minutes
        candidate = now_utc.replace(second=0, microsecond=0)
        next_minute = ((now_utc.minute // interval) + 1) * interval
        if next_minute >= 60:
            candidate = candidate.replace(minute=0) + timedelta(hours=1)
        else:
            candidate = candidate.replace(minute=next_minute)
        return candidate

    if cadence.kind == "hourly":
        candidate = now_utc.replace(minute=cadence.minute, second=0, microsecond=0)
        if candidate <= now_utc:
            candidate += timedelta(hours=1)
        return candidate

    if cadence.kind == "daily":
        candidate = now_utc.replace(hour=cadence.hour, minute=cadence.minute, second=0, microsecond=0)
        if candidate <= now_utc:
            candidate += timedelta(days=1)
        return candidate

    if cadence.kind == "weekly":
        candidate = now_utc.replace(hour=cadence.hour, minute=cadence.minute, second=0, microsecond=0)
        days_ahead = (cadence.weekday - candidate.weekday()) % 7
        candidate += timedelta(days=days_ahead)
        if candidate <= now_utc:
            candidate += timedelta(days=7)
        return candidate

    if cadence.kind == "yearly":
        candidate = now_utc.replace(
            month=cadence.month,
            day=cadence.day,
            hour=cadence.hour,
            minute=cadence.minute,
            second=0,
            microsecond=0,
        )
        if candidate <= now_utc:
            candidate = candidate.replace(year=candidate.year + 1)
        return candidate

    # monthly
    candidate = now_utc.replace(day=cadence.day, hour=cadence.hour, minute=cadence.minute, second=0, microsecond=0)
    if candidate <= now_utc:
        # Advance to next month
        if candidate.month == 12:
            candidate = candidate.replace(year=candidate.year + 1, month=1)
        else:
            candidate = candidate.replace(month=candidate.month + 1)
    return candidate


# ---------------------------------------------------------------------------
# Job tracking helper
# ---------------------------------------------------------------------------


@contextlib.contextmanager
def _tracked_job(job_name: str) -> Generator[_JobTracker]:
    """
    Context manager that records a job_runs row on entry (status=running)
    and updates it on exit (status=success or failure).

    Usage::

        with _tracked_job(JOB_NIGHTLY_UNIVERSE_SYNC) as tracker:
            # ... do work ...
            tracker.row_count = summary.inserted + summary.updated

    If the body raises, the job is recorded as failure with the error message.

    Prelude integration (#1071): when invoked from
    ``app.jobs.runtime.run_with_prelude`` (the standard wrapper for
    scheduled fires + queue-dispatched manual triggers), the prelude has
    already opened the ``job_runs`` row in a single tx that also acquired
    the per-process advisory lock + ran the full-wash fence check. The
    pre-allocated ``run_id`` is exposed via
    ``app.jobs.runtime.consume_prelude_run_id`` so this context manager
    reuses it instead of opening a second row (R5-W2: one writer per
    run, no double-write). When invoked outside the prelude wrappers
    (legacy direct call, tests with no runtime), the pre-allocated id
    is ``None`` and we fall back to ``record_job_start``.
    """
    tracker = _JobTracker(job_name)
    # Function-local import: app.jobs.runtime imports this module's
    # invokers at top level, so the reverse import has to be lazy.
    from app.jobs.runtime import consume_params_snapshot, consume_prelude_run_id

    # Function-local for the same reason as ``exception_classifier``
    # below: ``job_heartbeat`` imports ``sync_orchestrator.progress``,
    # and importing that package executes its ``__init__``, which pulls
    # the adapters back into this module. #2274 — installs the
    # ``job_runs`` heartbeat listener around the body so a job whose loop
    # already calls ``report_progress`` produces ``last_progress_at``.
    # A no-op when the run has no row or when no background pool is
    # registered (i.e. outside the jobs daemon) — see its docstring.
    from app.services.job_heartbeat import job_heartbeat

    pre_allocated_run_id = consume_prelude_run_id()
    # Always consume the snapshot context so a nested ``_tracked_job``
    # cannot reuse a stale value. Only used on the prelude-fallback path
    # below (``record_job_start``); the prelude branch already wrote the
    # snapshot in its own INSERT.
    fallback_params_snapshot = consume_params_snapshot()
    # #1280 — pick up a wizard-saved SEC email / OpenFIGI key without a jobs restart.
    from app.services.external_identity import refresh_from_database

    refresh_from_database()
    # #1690 — bound this job body's statement_timeout so a wedged SQL
    # statement self-aborts and the retry/self-heal path fires. Read off
    # the registry; manual jobs absent from SCHEDULED_JOBS resolve to None
    # (unbounded). connect_job() reads this var. The record_job_* infra
    # writes below stay RAW psycopg.connect so the finalize write itself is
    # never bounded by the per-job cap (Codex ckpt-1 #1). Token set/reset
    # nests for the orchestrator inner-adapter re-entry.
    _job = _JOBS_BY_NAME.get(job_name)
    _timeout_token = job_statement_timeout_ms.set(_job.statement_timeout_ms if _job is not None else None)
    _application_name_token = job_application_name.set(job_name)
    try:
        if pre_allocated_run_id is not None:
            tracker.run_id = pre_allocated_run_id
            # Advance straight to the body — the prelude already wrote the
            # ``status='running'`` row in its own committed tx.
            #
            # ⚠ The heartbeat is installed HERE as well as on the fallback
            # branch below. This branch RETURNS, so an install placed only
            # after ``record_job_start`` would miss scheduled fires and
            # queue-dispatched manual triggers entirely — i.e. the primary
            # path (#2274 predecessor spec, finding 1).
            try:
                with job_heartbeat(tracker.run_id):
                    yield tracker
            except Exception as exc:
                try:
                    from app.services.sync_orchestrator.exception_classifier import (
                        classify_exception,
                    )

                    with background_write_connection(autocommit=False) as conn:
                        record_job_finish(
                            conn,
                            tracker.run_id,
                            status="failure",
                            error_msg=str(exc),
                            error_category=classify_exception(exc),
                        )
                except Exception:
                    logger.error("Failed to record job failure for %s", job_name, exc_info=True)
                raise
            else:
                try:
                    with background_write_connection(autocommit=False) as conn:
                        _finish_tracked(conn, tracker)
                        if tracker.row_count is not None:
                            spike = check_row_count_spike(
                                conn,
                                job_name,
                                tracker.row_count,
                                exclude_run_id=tracker.run_id,
                            )
                            if spike.flagged:
                                logger.warning("Row-count spike detected: %s", spike.detail)
                except Exception:
                    logger.error("Failed to record job success for %s", job_name, exc_info=True)
            return

        try:
            with background_write_connection(autocommit=False) as conn:
                tracker.run_id = record_job_start(
                    conn,
                    job_name,
                    params_snapshot=dict(fallback_params_snapshot) if fallback_params_snapshot is not None else None,
                )
        except Exception:
            logger.error("Failed to record job start for %s", job_name, exc_info=True)
            # Still run the job even if tracking fails.
            yield tracker
            return

        try:
            with job_heartbeat(tracker.run_id):
                yield tracker
        except Exception as exc:
            try:
                # Function-local import: scheduler is above classify_exception in the orchestrator graph.
                from app.services.sync_orchestrator.exception_classifier import classify_exception

                with background_write_connection(autocommit=False) as conn:
                    record_job_finish(
                        conn,
                        tracker.run_id,
                        status="failure",
                        error_msg=str(exc),
                        error_category=classify_exception(exc),
                    )
            except Exception:
                logger.error("Failed to record job failure for %s", job_name, exc_info=True)
            raise
        else:
            try:
                with background_write_connection(autocommit=False) as conn:
                    _finish_tracked(conn, tracker)
                    # Check for row-count spikes after recording the successful run.
                    # Exclude the current run_id so we compare against the *previous*
                    # successful run, not the one we just wrote.
                    if tracker.row_count is not None:
                        spike = check_row_count_spike(conn, job_name, tracker.row_count, exclude_run_id=tracker.run_id)
                        if spike.flagged:
                            logger.warning("Row-count spike detected: %s", spike.detail)
            except Exception:
                logger.error("Failed to record job success for %s", job_name, exc_info=True)
    finally:
        job_application_name.reset(_application_name_token)
        job_statement_timeout_ms.reset(_timeout_token)


class _JobTracker:
    """Mutable bag passed into the tracked_job context so the caller can set row_count.

    ``note`` — optional operator-visible string forwarded to
    ``job_runs.error_msg`` on the SUCCESS path. Use it for soft-skip
    digests (e.g. "bootstrap_running" or "all archives fresh") where
    the body ran cleanly but the operator should know nothing happened.
    Leaving it ``None`` records the success row with NULL error_msg
    (the historical contract).

    ``progress`` (#2218) — optional :class:`JobProgress` the body fills in
    with what it SAW versus what it PRODUCED. When set and
    ``degradation_reason`` fires, the terminal row is written
    ``status='degraded'`` instead of ``'success'``. Leaving it ``None``
    keeps the historical contract exactly, so this is opt-in per job and
    inert for every job that has not been wired.
    """

    def __init__(self, job_name: str) -> None:
        self.job_name = job_name
        self.run_id: int = 0
        self.row_count: int | None = None
        self.note: str | None = None
        self.progress: JobProgress | None = None

    def checkpoint_progress(self) -> None:
        """Persist an in-flight aggregate before a long, partial-commit sweep.

        ⚠⚠ THE COMMIT IS THE WHOLE POINT, AND IT WAS MISSING (#2274).
        ``background_write_connection(autocommit=False)`` yields a POOLED
        connection whose seam rolls back any non-IDLE transaction on exit
        (``app/db/background_write.py``: *"Return only an idle,
        autocommit-restored connection to this shared pool"*). So without an
        explicit commit this UPDATE was **discarded on the pooled path** — the
        path the jobs process always takes — while the raw fallback, which
        ``psycopg.connect`` commits on clean exit, made it land in a CLI run.
        Same code, opposite outcome, decided by whether a pool is registered.

        Measured on the dev DB before the fix: over 60 days ``daily_candle_refresh``
        carried ``progress_json`` on 105 of 262 successes and on **0 of 105
        failures, 0 of 21 skips and 0 of 1 running** — every stored value written
        by the TERMINAL path, none by this one.

        That falsified the guarantee its own call site claims: *"Persist the
        denominator first so an orphaned sweep cannot leave partial bars with no
        population identity"* (#2572). An orphaned sweep is precisely the run with
        no terminal write, and ``_resolve_candle_offset``
        (``app/services/processes/watermarks.py``) then falls back to raw
        ``MAX(price_date)`` — which its docstring warns "can be a forming or
        partial newest date after an orphaned per-instrument-commit sweep". The
        guard was called, and did nothing on the one path it exists for.

        ``record_job_start`` and ``record_job_finish`` (``ops_monitor.py:637`` and
        ``:714``) both commit internally; this was the one writer in the family
        that did not.

        ⚠ ``AND status = 'running'`` mirrors the strategy-evidence telemetry
        writer's guard: a checkpoint that lands after the run has terminalised
        must not stamp a finished row with in-flight state.
        """
        if self.run_id <= 0 or self.progress is None:
            return
        with background_write_connection(autocommit=False) as conn:
            conn.execute(
                """
                UPDATE job_runs SET progress_json = %(progress)s
                 WHERE run_id = %(run_id)s AND status = 'running'
                """,
                {"progress": Jsonb(self.progress.as_json()), "run_id": self.run_id},
            )
            conn.commit()


def _finish_tracked(conn: psycopg.Connection[Any], tracker: _JobTracker) -> None:
    """Write the non-failure terminal row for a tracked job (#2218).

    Both of ``_tracked_job``'s success paths route through here so the
    degraded verdict cannot apply on one and not the other — the early-return
    branch and the main branch were byte-identical duplicates, which is
    exactly how a rule ends up enforced in one place and not the other.

    ⚠ The reason goes into ``error_msg`` on purpose: that is the field the
    admin row and ``/system/jobs`` already surface, so a degraded run explains
    itself without a second read. ``tracker.note`` still wins when the body
    set one — a soft-skip digest is a deliberate operator message and must not
    be overwritten by a derived string.

    ``or`` rather than ``is not None`` is deliberate: an EMPTY note is not a
    message, so falling through to the reason is the better outcome. Writing
    ``""`` into ``error_msg`` would leave a degraded row with no explanation at
    all, which is the one thing this function exists to prevent.
    """
    reason = degradation_reason(tracker.progress)
    record_job_finish(
        conn,
        tracker.run_id,
        status="degraded" if reason else "success",
        row_count=tracker.row_count,
        error_msg=tracker.note or reason,
        progress=tracker.progress.as_json() if tracker.progress is not None else None,
    )
    if reason:
        logger.warning("%s: DEGRADED — %s", tracker.job_name, reason)


def _load_etoro_credentials(job_name: str) -> tuple[str, str] | None:
    """Load (api_key, user_key) for ``settings.etoro_env``.

    Returns ``None`` if either credential is missing. Failures are logged
    at ERROR with the specific missing label and environment.

    Each credential load is committed individually so audit rows are
    durable even if the second load fails (e.g. user_key not found
    must not silently roll back the api_key audit row).
    """
    try:
        # #1690 — deliberately RAW (not connect_job): a quick credential
        # read+commit on the auth path; left unbounded by the per-job cap.
        with psycopg.connect(settings.database_url) as conn:
            # #1265 — lazily (re)load the broker-encryption key if this
            # process booted before broker creds existed (clean-DB jobs
            # process + creds added later via the API). Read-only resolve
            # from the env key / root-secret file; no mutation. If no key
            # is derivable the decrypt below still raises
            # MasterKeyNotLoadedError and propagates as a loud stage error
            # (NOT converted to a clean skip — a genuine no-key must not
            # let a bootstrap-dispatched universe_sync "succeed" empty).
            from app.security.master_key import ensure_broker_key_loaded

            ensure_broker_key_loaded(conn)
            op_id = sole_operator_id(conn)
            api_key = load_credential_for_provider_use(
                conn,
                operator_id=op_id,
                provider="etoro",
                label="api_key",
                environment=settings.etoro_env,
                caller=job_name,
            )
            conn.commit()  # api_key audit row durable
            user_key = load_credential_for_provider_use(
                conn,
                operator_id=op_id,
                provider="etoro",
                label="user_key",
                environment=settings.etoro_env,
                caller=job_name,
            )
            conn.commit()  # user_key audit row durable
    except (NoOperatorError, AmbiguousOperatorError) as exc:
        logger.error("%s: %s, skipping", job_name, exc)
        return None
    except CredentialNotFound as exc:
        logger.error("%s: %s, skipping", job_name, exc)
        return None
    return (api_key, user_key)


def _load_etoro_credentials_with_ids(job_name: str) -> tuple[LoadedCredential, LoadedCredential] | None:
    """``_load_etoro_credentials`` plus each credential's immutable row id (#2942).

    ``execute_approved_orders`` builds its broker from these two objects'
    plaintext and passes their ids to ``execute_order`` in the same function,
    so the ids recorded on a claim row are, by construction, those of the
    account the attempt was sent to. Same transaction and failure model as
    ``_load_etoro_credentials``, which stays unchanged for its other callers.
    """
    try:
        with psycopg.connect(settings.database_url) as conn:
            from app.security.master_key import ensure_broker_key_loaded

            ensure_broker_key_loaded(conn)
            op_id = sole_operator_id(conn)
            api_key = load_credential_with_id_for_provider_use(
                conn,
                operator_id=op_id,
                provider="etoro",
                label="api_key",
                environment=settings.etoro_env,
                caller=job_name,
            )
            conn.commit()  # api_key audit row durable
            user_key = load_credential_with_id_for_provider_use(
                conn,
                operator_id=op_id,
                provider="etoro",
                label="user_key",
                environment=settings.etoro_env,
                caller=job_name,
            )
            conn.commit()  # user_key audit row durable
    except (NoOperatorError, AmbiguousOperatorError) as exc:
        logger.error("%s: %s, skipping", job_name, exc)
        return None
    except CredentialNotFound as exc:
        logger.error("%s: %s, skipping", job_name, exc)
        return None
    return (api_key, user_key)


def _record_prereq_skip(job_name: str, detail: str) -> None:
    """Write a PREREQ_SKIP-marked job_runs row for a job that cannot run
    due to a missing prerequisite (credentials, API key, etc.).

    Called BEFORE entering `_tracked_job` so exactly one job_runs row is
    written. The orchestrator's fresh_by_audit rule counts this row as
    ran-to-prerequisite-check (spec §1.3) so the layer doesn't look
    stale-forever while the prerequisite is missing.

    ⚠⚠ "exactly one row" was NOT true on the scheduled path until #2972, and the
    docstring said it anyway. `run_with_prelude` pre-allocates a `job_runs` row
    and only `_tracked_job` consumed the id, so every body-level skip left that
    row `running` forever and `reap_orphaned_job_runs` later rewrote it as
    `status='failure'` / INTERNAL_ERROR / "orphaned: reaped at boot". A clean,
    intentional skip became a recorded FAILURE whose message was false in every
    particular. Measured on dev 2026-09-13: `core_rebalance_observation` carried
    one such pair per skipped fire back to 08-24, and the hourly
    `core_eligibility_refresh` (#2603) would have produced ~22/day.

    ⚠ Counting stranded `running` rows is the WRONG detector and reports almost
    nothing — the reaper has already converted them. Count
    `orphaned: reaped at boot` instead.

    So the prelude id is consumed here and its row CLOSED. `consume_prelude_run_id`
    clears the contextvar, which is safe because every call site returns
    immediately after this (23 of them, all checked); a caller that continued into
    `_tracked_job` would get a fresh row rather than a corrupted one.
    """
    try:
        # Function-local, mirroring `_tracked_job`: app.jobs.runtime imports this
        # module's invokers at top level, so the reverse import has to be lazy.
        from app.jobs.runtime import consume_prelude_run_id

        run_id = consume_prelude_run_id()
    except Exception:
        # A missing prelude id is not a reason to lose the audit row — fall back
        # to the historical insert.
        run_id = None
    try:
        # #1690 — deliberately RAW (not connect_job): runs BEFORE _tracked_job
        # sets the timeout var; a short audit write, left unbounded.
        with psycopg.connect(settings.database_url, autocommit=True) as conn:
            record_job_skip(conn, job_name, prereq_skip_reason(detail), run_id=run_id)
    except Exception:
        logger.error("%s: failed to write prereq-skip audit row", job_name, exc_info=True)


def _promote_held_to_tier1(conn: psycopg.Connection[Any]) -> int:
    """Promote instruments with open positions to coverage Tier 1.

    Returns the number of instruments promoted. Idempotent — instruments
    already at Tier 1 are untouched. Must be called inside an open
    transaction (the caller commits).
    """
    result = conn.execute(
        """
        UPDATE coverage
        SET coverage_tier = 1, review_frequency = %(freq)s
        WHERE instrument_id IN (
            SELECT instrument_id FROM positions WHERE current_units > 0
        )
          AND coverage_tier != 1
        """,
        {"freq": review_frequency_for_tier(1)},
    )
    return result.rowcount


def nightly_universe_sync() -> None:
    """
    Sync the eToro tradable instrument universe to the local DB.

    Runs nightly. Idempotent — safe to re-run.
    """
    creds = _load_etoro_credentials("nightly_universe_sync")
    if creds is None:
        _record_prereq_skip(JOB_NIGHTLY_UNIVERSE_SYNC, "etoro credentials missing")
        return
    api_key, user_key = creds

    with _tracked_job(JOB_NIGHTLY_UNIVERSE_SYNC) as tracker:
        with (
            EtoroMarketDataProvider(api_key=api_key, user_key=user_key, env=settings.etoro_env) as provider,
            connect_job() as conn,
        ):
            # Two separate transactions so a coverage-seeding failure
            # does not roll back a completed universe sync.  Each
            # function opens its own conn.transaction() (savepoints)
            # internally; the outer transaction ensures a clean,
            # well-defined connection state for each call.
            #
            # All variable references stay inside the transaction block
            # that defines them to avoid UnboundLocalError if __exit__
            # raises (prevention-log entry from PR #148 round 1).
            # row_count accumulates across blocks without cross-block
            # reads of tracker.row_count.
            row_count = 0

            with conn.transaction():
                summary = sync_universe(provider, conn)
                row_count = summary.inserted + summary.updated
                tracker.row_count = row_count
                logger.info(
                    "Universe sync: inserted=%d updated=%d deactivated=%d",
                    summary.inserted,
                    summary.updated,
                    summary.deactivated,
                )

            # #1055: auto-classify exchanges.asset_class='unknown' rows
            # from the now-populated instrument suffix patterns. The
            # one-shot migration sql/068 ran at install when the
            # instruments table was empty so its dominance computation
            # produced nothing — every exchange stayed 'unknown' and
            # downstream us_equity-cohort filters returned 0 rows.
            # Operator-curated rows are preserved (filter scopes to
            # asset_class='unknown' only).
            from app.services.exchanges import reclassify_unknown_exchanges

            with conn.transaction():
                reclass = reclassify_unknown_exchanges(conn)
                logger.info(
                    "Universe sync: reclassified %d exchanges from 'unknown'",
                    reclass.classified,
                )

            # #3322: the venue default just written is wrong for LSE pence
            # lines and for USD/EUR lines on GBP/EUR venues. Re-derive from
            # the broker's conversion rate; unclassifiable rows keep their value.
            from app.services.instrument_price_currency import derive_instrument_price_currencies

            # A rates-endpoint failure must not roll back the universe sync
            # above; the previous derived values stand until the next night.
            try:
                ccy_counts = derive_instrument_price_currencies(conn, provider, lambda: datetime.now(UTC))
                logger.info("Universe sync: instrument price currency %s", dict(ccy_counts))
            except Exception:
                logger.exception("Universe sync: instrument price currency derivation failed")

            # First-run bootstrap: if the coverage table is empty after a
            # successful universe sync, seed all tradable instruments at
            # Tier 3.  This is a no-op on subsequent runs (seed_coverage
            # checks for existing rows and skips if non-empty).
            with conn.transaction():
                seed_result = seed_coverage(conn)
                row_count += seed_result.seeded
                tracker.row_count = row_count
                logger.info(
                    "Coverage seed: seeded=%d already_populated=%s",
                    seed_result.seeded,
                    seed_result.already_populated,
                )

            # Post-bootstrap gap filler: insert Tier 3 rows for any
            # tradable instrument that joined the universe after the
            # initial seed and therefore has no coverage row. seed_coverage
            # no-ops once the table is populated; without this step, such
            # instruments would never get a coverage row and every
            # UPDATE-based coverage audit / gate would silently no-op on
            # them. See #292.
            #
            # bootstrap_missing_coverage_rows opens its own conn.transaction()
            # which becomes a savepoint under the outer connection's
            # implicit transaction. If a later step in nightly_universe_sync
            # raises, the connection context manager rolls back the outer
            # transaction — including this savepoint's inserts. That's
            # intended: coverage bootstrap is a dependent side effect of a
            # successful universe sync. A rolled-back bootstrap is harmless
            # because the missing-row predicate is idempotent and the next
            # nightly run re-inserts. The row_count contribution reflects
            # rows staged inside the connection's transaction; it is
            # accurate for "work attempted this run" even if the outer tx
            # later rolls back.
            bootstrap_result = bootstrap_missing_coverage_rows(conn)
            row_count += bootstrap_result.bootstrapped
            tracker.row_count = row_count
            if bootstrap_result.bootstrapped > 0:
                logger.info(
                    "Coverage bootstrap: inserted %d missing rows at Tier 3",
                    bootstrap_result.bootstrapped,
                )

            tracker.row_count = row_count


def daily_delistings_sync() -> None:
    """Daily thin delistings pass (#287). Thin wrapper over ``sync_delistings``."""
    from app.services.delistings import DelistingsSanityError, sync_delistings

    creds = _load_etoro_credentials("daily_delistings_sync")
    if creds is None:
        _record_prereq_skip(JOB_DAILY_DELISTINGS_SYNC, "etoro credentials missing")
        return
    api_key, user_key = creds

    with _tracked_job(JOB_DAILY_DELISTINGS_SYNC) as tracker:
        with (
            EtoroMarketDataProvider(api_key=api_key, user_key=user_key, env=settings.etoro_env) as provider,
            connect_job() as conn,
        ):
            try:
                with conn.transaction():
                    summary = sync_delistings(provider, conn)
            except DelistingsSanityError:
                # The message carries reported vs tradable counts; log before the job_run fails.
                logger.exception("daily_delistings_sync: provider delisted list refused as implausible")
                raise
        tracker.row_count = summary.deactivated
        tracker.note = f"reported={summary.reported} deactivated={summary.deactivated}"


# Ceiling on T3 instruments fetched per candle-refresh run (#2254).
#
# This is a SAFETY CEILING, not a rationing device. It was 200 while the
# T3 branch was seed-only; a cap below the T3 population would now mean
# permanent partial coverage with a rotating fresh set, which is the
# defect #2254 is fixing rather than a smaller version of the fix.
#
# Sized from two independent bounds, whichever is tighter:
#   * population — 3,838 priced T3 + 27 still-unseeded gate-passers
#     (measured 2026-08-04, full population), so 5,000 leaves ~29% growth
#     headroom before the cap can bind;
#   * wall clock — the provider paces reads at 1.1s (_ETORO_READ_INTERVAL_S,
#     ≈55 req/min under eToro's 60/min limit), so 5,000 is ~92 min worst
#     case, on top of ~26 min for held + T1/T2 + benchmark.
#
# RAISED 5,000 -> 12,000 (#2262), and this is the deliberate cost decision
# the comment above said it would be, not a side effect. Replacing the
# fundamentals-shaped seeding gate with design decision 9's price-eligibility
# predicate admits 7,242 instruments, taking the T3 population to ~11,100.
# At 5,000 the cap would have BOUND on the very first run — the branch would
# have logged its WARNING nightly and left an unknown remainder stale, which
# reads as "everything is current" to every coverage number that counts it.
#
#   * population — measured on the full dev population 2026-08-04, the T3
#     scope query returns 10,483 rows under the new predicate (the seed arm
#     goes 27 -> 7,269, admitting exactly the 7,242), so 12,000 leaves ~13%
#     headroom;
#   * wall clock — ~2.2h of the 55 req/min budget for the one-off seeding
#     sweep. Thereafter these join #2254's freshness-based maintenance arm at
#     ~1.1s each per night, and the supply-less exclusion above removes the
#     ~108 that will never advance.
#
# Headroom is thinner than the previous 29% by design: the population is now
# the whole price-eligible universe rather than a filtered slice of it, so it
# grows with eToro's catalogue rather than with SEC coverage. When the cap
# binds, daily_candle_refresh logs a WARNING — a silently truncated sweep
# would read as "everything is current" when it is not.
_T3_CANDLE_BATCH_SIZE = 12000

# #2262 — supply-less exclusion parameters, mirroring
# ``market_data._SUPPLY_LESS_CONSECUTIVE_MISSES``. The re-check interval is what
# makes the exclusion EXPIRE rather than LATCH.
_T3_SUPPLY_LESS_MISSES = 5
_T3_SUPPLY_LESS_RECHECK = "7 days"

# Benchmark instruments (S&P 500 + Nasdaq-100 + 11 GICS sector SPDRs)
# always candle-refreshed regardless of coverage tier so the risk layer
# (#591) has a benchmark series for beta/excess. Keyed by symbol
# (env-agnostic; resolved to ids at runtime). Candle-scope only — NOT
# promoted into scoring/ranking/thesis universe.
#
# SPX500 (eToro S&P 500 price-index instrument) is the REPORTING benchmark
# (`reporting.py::BENCHMARK_SYMBOL`, spec docs/proposals/ui/2026-06-12-report-ia.md
# §"Benchmark basis" — deliberately a price index, dividend-excluding). It is a
# tier-3, never-held instrument, so without this entry NO refresh scope covers it
# and its closes froze at 2026-06-04 (#1818) — the spec's "2022-07→present in
# price_daily" assumption was a dev-data observation, not a maintained invariant.
# Listing it here makes that invariant real. It is DISTINCT from SPY (the risk
# layer's beta benchmark, a tradable ETF): the two S&P 500 series serve separately
# specced purposes (beta regression vs the report comparison line) and are not
# interchangeable. CSPX.L is #3616's investable UCITS comparator
# (``strategy_comparator.COMPARATOR_SYMBOL``), kept fresh for the same reason.
BENCHMARK_SYMBOLS: frozenset[str] = frozenset(
    {"SPX500", "SPY", "QQQ", "XLB", "XLC", "XLE", "XLF", "XLI", "XLK", "XLP", "XLRE", "XLU", "XLV", "XLY", "CSPX.L"}
)

# T3 candle eligibility query.
# Module-level constant so the test suite imports the same SQL the
# scheduler executes — eliminates the drift risk Codex flagged on
# PR 0 (#515): a copy-pasted test SQL could stay green after a
# production regression. Tests import _T3_CANDLE_SELECT directly.
#
# TWO ARMS, deliberately carrying DIFFERENT predicates (#2254):
#
#   SEED arm — tier 3, no candles at all, and PRICE-ELIGIBLE per design
#   decision 9 (settled by S6 #2246): tradable, on an exchange whose
#   asset_class is known and is not 'unknown'.
#
#   ⚠ REPLACED the fundamentals-shaped gate (#2262). The old predicate
#   was "has a fundamentals_snapshot row OR sits in a
#   non-fundamentals-bearing asset class". coverage_tier and
#   fundamentals_snapshot are SEC-fed, so keying price seeding on them
#   made the price universe US-FILER ONLY while presenting as "the
#   market" — 7,242 price-eligible instruments (4,749 non-US equity +
#   2,493 us_equity carrying no fundamentals row) were unpriced for that
#   reason alone. Price-data eligibility is defined on the PRICE path;
#   it is orthogonal to fundamentals coverage. The gap was an accident,
#   not a scope boundary — eToro serves the international set (27 of 28
#   probed non-US instruments returned bars current to the prior close).
#
#   Instruments on exchanges with asset_class='unknown' stay gated (194:
#   CME 192 + 2); the operator curates the exchange row first via the
#   #503 PR 4 admin path. That is the ONE thing this narrowing keeps
#   rejecting, and it renders as "no data", not as absent.
#
#   MAINTENANCE arm — tier 3 that ALREADY has a series and is behind
#   the most recent trading day. NO eligibility gate: the seeding gate
#   answers "is a first fetch worth spending", which is a question
#   already settled for an instrument that has bars. Applying it here
#   would strand 274 priced us_equity T3 that carry no
#   fundamentals_snapshot row (259 of them already >30d stale,
#   measured 2026-08-04 on the full population).
#
# WHY the split exists at all (#2254): this query previously carried a
# single `NOT EXISTS (price_daily)` for both purposes, which selects on
# the ABSENCE of the rows the job writes — so a T3 left candle-refresh
# scope permanently on its first bar and nothing took over. 3,523 of
# 3,838 priced T3 had no bar in 30 days and every crypto / FX /
# commodity series in the DB was ~2 months stale. A stale close is not
# an absent value; it renders, scores and backtests as a wrong one.
#
# The maintenance predicate must stay FRESHNESS-based, never
# existence-based: an exclusion that expires keeps the instrument in
# scope tomorrow, an exclusion that latches makes this a seeder again.
# `%(fresh_through)s` is the last officially completed US session — the SAME
# boundary passed to `_candles_are_fresh` when deciding whether to fetch — so
# scope membership and the per-instrument freshness skip cannot drift.
# SUPPLY-LESS DE-PRIORITISATION (#2262). An instrument whose series has
# not advanced on %(supply_misses)s consecutive attempted fetches stops
# consuming a nightly slot — but the exclusion EXPIRES, it does not
# LATCH: after %(supply_recheck)s it is probed again, and one advancing
# fetch resets the counter to zero. A latching exclusion would make this
# a seeder again (the #2254 defect), and a relisted or newly-supplied
# instrument would never come back on its own.
_T3_CANDLE_SELECT = """
SELECT i.instrument_id, i.symbol
FROM instruments i
JOIN coverage c ON c.instrument_id = i.instrument_id
LEFT JOIN exchanges e ON e.exchange_id = i.exchange
LEFT JOIN instrument_price_supply s ON s.instrument_id = i.instrument_id
LEFT JOIN LATERAL (
    SELECT MAX(p.price_date) AS last_bar
    FROM price_daily p
    WHERE p.instrument_id = i.instrument_id
) pd ON TRUE
WHERE i.is_tradable = TRUE
  AND c.coverage_tier = 3
  AND i.symbol <> ALL(%(benchmark_symbols)s)
  AND (
      (pd.last_bar IS NOT NULL AND pd.last_bar < %(fresh_through)s)
      OR (
          pd.last_bar IS NULL
          AND e.asset_class IS NOT NULL
          AND e.asset_class <> 'unknown'
      )
  )
  AND (
      s.instrument_id IS NULL
      OR s.consecutive_no_advance < %(supply_misses)s
      OR s.last_attempt_at < now() - %(supply_recheck)s::interval
  )
ORDER BY pd.last_bar ASC NULLS FIRST, i.symbol, i.instrument_id
LIMIT %(limit)s
"""


def daily_candle_refresh() -> None:
    """
    Refresh candles for the scoped instrument set.

    Scope (per 2026-04-19 research-tool refocus §1.3):
      1. All currently-held positions (regardless of coverage tier) —
         the operator needs current price context for anything in the
         portfolio even if it's been demoted below T2.
      2. All Tier 1/2 covered instruments (uncapped).
      3. Up to ``_T3_CANDLE_BATCH_SIZE`` Tier 3 instruments, stalest
         first (see ``_T3_CANDLE_SELECT``): those with no candles yet
         and eligible for a first fetch (seeds history, enabling T3→T2
         promotion), PLUS those whose existing series is behind the
         most recent trading day (#2254 — the branch used to drop an
         instrument permanently once it had its first bar, freezing
         3,523 series).

    Fetches up to 1000 daily candles per instrument (post-#603 — eToro's
    hard ceiling, ≈4 calendar years of trading-day price points).
    Quotes are skipped (owned by the hourly job).

    Fired by the orchestrator full sync (03:00 UTC) as the ``candles``
    DataLayer — NOT the "22:00 UTC after US close" this docstring used
    to claim; there is no ``ScheduledJob`` entry for it. The run freezes the
    last officially completed NYSE session, so it neither requires nor stores
    a forming same-day bar merely because the UTC civil date advanced.
    Watchlist scope
    (spec §1.3 bullet 2) lands once the watchlist table exists
    (Phase 3.2). High-frequency held-position refresh (5-min cadence
    during market hours) is Phase 4 (live quotes).
    """
    creds = _load_etoro_credentials("daily_candle_refresh")
    if creds is None:
        _record_prereq_skip(JOB_DAILY_CANDLE_REFRESH, "etoro credentials missing")
        return
    api_key, user_key = creds

    with _tracked_job(JOB_DAILY_CANDLE_REFRESH) as tracker:
        with (
            EtoroMarketDataProvider(api_key=api_key, user_key=user_key, env=settings.etoro_env) as provider,
            # autocommit=True is LOAD-BEARING (#2269), not a style choice.
            # ``refresh_market_data`` wraps each instrument's fetch + upsert +
            # feature-compute in ``with conn.transaction()`` and documents that
            # as a per-instrument commit boundary. Under the default
            # autocommit=False that claim is FALSE: the scope SELECTs below
            # open an implicit transaction, so psycopg3 downgrades every
            # ``transaction()`` to a SAVEPOINT and the whole ~12k-instrument
            # sweep commits once, at connection close. Measured on dev PG17:
            # zero rows visible to a concurrent session for the entire run.
            # The jobs daemon restarts on any ``app/**`` edit
            # (``app.jobs.dev_reload``), so four consecutive sweeps were reaped
            # mid-run and lost 100% of their work; a fifth survived 3h53m only
            # because nothing happened to restart it. Prevention log:
            # "``conn.transaction()`` savepoint release does not commit the
            # outer transaction" / "``with conn.transaction()`` inside an open
            # implicit psycopg3 tx is SAVEPOINT not COMMIT".
            connect_job(autocommit=True) as conn,
        ):
            # Held positions — always included, regardless of coverage
            # tier OR is_tradable status. A delisted/suspended instrument
            # still in the portfolio needs candle updates so P&L and
            # exit-timing logic keep working. If the provider 404s on
            # delisted symbols, refresh_market_data logs and continues
            # per-instrument.
            held_rows = conn.execute(
                """
                SELECT DISTINCT i.instrument_id, i.symbol
                FROM positions p
                JOIN instruments i ON i.instrument_id = p.instrument_id
                WHERE p.current_units > 0
                ORDER BY i.symbol, i.instrument_id
                """
            ).fetchall()

            # T1/T2: all covered instruments (minus any already picked up
            # via held_rows, to avoid duplicate fetches in this batch).
            tier12_rows = conn.execute(
                """
                SELECT i.instrument_id, i.symbol
                FROM instruments i
                JOIN coverage c ON c.instrument_id = i.instrument_id
                WHERE i.is_tradable = TRUE
                  AND c.coverage_tier IN (1, 2)
                ORDER BY i.symbol, i.instrument_id
                """
            ).fetchall()

            # Benchmark instruments (#591): always included regardless of
            # coverage tier, like held_rows. Excluded from the T3 SQL
            # above so they never consume a LIMIT-bounded bootstrap slot.
            benchmark_rows = conn.execute(
                """
                SELECT DISTINCT ON (symbol) instrument_id, symbol
                FROM instruments
                WHERE symbol = ANY(%(symbols)s)
                  AND is_tradable = TRUE
                ORDER BY symbol, is_primary_listing DESC, instrument_id
                """,
                {"symbols": sorted(BENCHMARK_SYMBOLS)},
            ).fetchall()

            # T3: seed + maintenance batch (see _T3_CANDLE_SELECT comment).
            # refresh_market_data fetches up to 1000 candles per
            # instrument in a single API call (post-#603), so a
            # "partial" seed still gives enough data for momentum
            # scoring, and a stale series with a gap wider than the
            # incremental window is healed in one call by
            # _candles_fetch_count's backfill fallback. If the API call
            # fails entirely, no rows are inserted and the instrument
            # retries next run.
            #
            # T3 is deliberately LAST in `ordered` below: held / T1/T2 /
            # benchmark are fetched first, so if the batch circuit-breaker
            # (#1833) trips part-way through a long T3 sweep, the scoped
            # instruments that must be current already are.
            # The run fires at 03:00 UTC, before the same civil day's US
            # session. A weekday label is therefore not a completed-session
            # watermark. Freeze the official last completed NYSE session once
            # for scope selection and the aggregate population record (#2572).
            completed_session = latest_completed_us_session(datetime.now(UTC))
            t3_rows = conn.execute(
                _T3_CANDLE_SELECT,
                {
                    "limit": _T3_CANDLE_BATCH_SIZE,
                    "benchmark_symbols": sorted(BENCHMARK_SYMBOLS),
                    "fresh_through": completed_session,
                    "supply_misses": _T3_SUPPLY_LESS_MISSES,
                    "supply_recheck": _T3_SUPPLY_LESS_RECHECK,
                },
            ).fetchall()
            if len(t3_rows) == _T3_CANDLE_BATCH_SIZE:
                # #2254 "no silent caps" — a truncated sweep leaves an
                # unknown number of T3 series stale while the run still
                # reports success. Surface it; the cap is a safety
                # ceiling and binding means the population outgrew it.
                logger.warning(
                    "daily_candle_refresh: T3 scope hit the %d-instrument cap "
                    "(_T3_CANDLE_BATCH_SIZE) — an unknown number of T3 series stay stale "
                    "this run. Stalest are fetched first; raise the cap or add cadence.",
                    _T3_CANDLE_BATCH_SIZE,
                )

            # Dedupe across scopes. A held T1 instrument must not be
            # fetched twice; set semantics keyed on instrument_id preserve
            # the symbol tuple from the first scope that introduced it.
            seen: set[int] = set()
            ordered: list[tuple[int, str]] = []
            for row in held_rows + tier12_rows + benchmark_rows + t3_rows:
                iid = int(row[0])
                if iid in seen:
                    continue
                seen.add(iid)
                ordered.append((iid, str(row[1])))

            if not ordered:
                # #1293 — S2 is gated on ``universe_seeded`` (cap requirement),
                # and the daily job normally has held + T1/T2 + benchmark + T3
                # scope, so an empty refresh set is anomalous (empty universe /
                # coverage not seeded). Surface as a WARNING, not a silent info,
                # so a bootstrap S2 that completes with rows=0 because the scope
                # was empty is distinguishable from a healthy run in the log.
                logger.warning(
                    "daily_candle_refresh: refresh scope is EMPTY (0 held + 0 T1/T2 + 0 benchmark + 0 T3) — "
                    "nothing to fetch; universe/coverage may not be seeded"
                )
                tracker.row_count = 0
                return

            logger.info(
                "daily_candle_refresh: %d held + %d T1/T2 + %d benchmark + %d T3 (seed + stale) "
                "= %d unique instruments",
                len(held_rows),
                len(tier12_rows),
                len(benchmark_rows),
                len(t3_rows),
                len(ordered),
            )

            instruments = ordered
            scope_fingerprint = hashlib.sha256(
                ",".join(str(instrument_id) for instrument_id, _ in instruments).encode()
            ).hexdigest()[:16]
            watermark_context: dict[str, object] = {
                "contract_version": "candle-population-watermark-v1",
                "source_version": f"etoro/{settings.etoro_env}/daily-candles-v1",
                "scope_version": "daily-candle-refresh-resolved-v1",
                "scope_fingerprint": scope_fingerprint,
                "provider_session": completed_session.isoformat(),
                "population_status": "running",
            }
            tracker.progress = JobProgress(
                candidates_seen=len(instruments),
                outcomes={"attempted": 0, "successful": 0, "usable": 0, "unavailable": 0},
                errors={"failed": 0},
                context=watermark_context,
            )
            # Per-instrument commits intentionally survive a worker restart.
            # Persist the denominator first so an orphaned sweep cannot leave
            # partial bars with no population identity.
            tracker.checkpoint_progress()
            # skip_quotes=True: quote freshness is owned by ``quotes_refresh``
            # (hourly @ :23, #2271) — NOT by fx_rates_refresh, which gave up
            # its batch-quote phase in #502 and which this comment named as
            # the owner for months afterwards. Keeping quotes out of this job
            # is still right on its own merits: a 70-minute candle sweep would
            # stamp instruments quoted at wildly different times, and the
            # instruments it touches last would carry the stalest marks.
            summary = refresh_market_data(
                provider,
                conn,
                instruments,
                skip_quotes=True,
                fresh_through=completed_session,
            )
            usable_row = conn.execute(
                """
                SELECT COUNT(*)
                FROM (
                    SELECT instrument_id
                    FROM price_daily
                    WHERE instrument_id = ANY(%(instrument_ids)s)
                      AND price_date >= %(provider_session)s
                    GROUP BY instrument_id
                ) AS usable
                """,
                {
                    "instrument_ids": [instrument_id for instrument_id, _ in instruments],
                    "provider_session": completed_session,
                },
            ).fetchone()
            usable = int(usable_row[0]) if usable_row is not None else 0
            attempted = len(instruments) - summary.candles_skipped
            successful = attempted - summary.candles_failed
            unavailable = len(instruments) - usable
            tracker.progress = JobProgress(
                candidates_seen=len(instruments),
                outcomes={
                    "attempted": attempted,
                    "successful": successful,
                    "usable": usable,
                    "unavailable": unavailable,
                },
                errors={"failed": summary.candles_failed},
                context={
                    **watermark_context,
                    "population_status": "partial" if summary.candles_failed or unavailable else "complete",
                    # #2414 — bars whose stored OHLCV this run OVERWROTE with a
                    # different value, as opposed to appended. Persisted here
                    # rather than left in the summary because the counter is
                    # transient and ``price_daily`` keeps no prior value: once
                    # this function returns, nothing anywhere can establish that
                    # a bar was ever revised. ⚠ In ``context`` and not
                    # ``outcomes`` deliberately — every key there counts
                    # INSTRUMENTS, and this counts BARS.
                    "bars_revised": summary.candle_rows_revised,
                    # #2414 — the same revisions split by how far back the
                    # overwritten bar was, and the single deepest one. The rate
                    # alone cannot choose the fix: an embargo is sufficient iff
                    # revisions never reach past the correction buffer, and a
                    # corpus stamp in the signal key is required if they do.
                    # Persisted for the same reason as `bars_revised` — after
                    # this function returns, nothing can establish it.
                    "bars_revised_age_days": summary.candle_revision_age_days,
                    "bars_revised_max_age_days": summary.candle_revision_max_age_days,
                    # #2414 — the same revisions attributed to the WRITE BRANCH
                    # that produced them. Age could not do it: an incremental
                    # fetch is bounded in BARS not days, a heal can revise a
                    # handful of rows, and a stale re-observation can rewrite
                    # four years — so depth does not invert to a branch, and a
                    # run aggregate cannot say which instrument a maximum
                    # belongs to either. ⚠ The branch is an UPPER BOUND on
                    # attribution, not the economic cause: one fetch can rewrite
                    # bars for more than one reason at once. It narrows the
                    # population #2414's supersession question must examine; it
                    # does not classify it.
                    "bars_revised_by_cause": summary.candle_revisions_by_cause,
                    "bars_revised_max_age_days_by_cause": summary.candle_revision_max_age_by_cause,
                    # #2414 — on the summary since #2066 and persisted nowhere
                    # until now; a grep returned its definition, its increment
                    # and one log line. ⚠ Narrower than its name: heals whose
                    # re-fetch returned at least one in-window bar AND whose
                    # per-instrument transaction then committed. A detected
                    # adjustment whose re-fetch came back empty counts zero.
                    "adjustment_refetches": summary.adjustment_refetches,
                },
            )
        tracker.row_count = summary.candle_rows_upserted

    logger.info(
        "Market refresh complete: instruments=%d candles=%d bars_revised=%d features=%d quotes=%d "
        "quotes_skipped=%d spread_flags=%d candles_fresh_skipped=%d candles_failed=%d",
        summary.instruments_refreshed,
        summary.candle_rows_upserted,
        summary.candle_rows_revised,
        summary.features_computed,
        summary.quotes_updated,
        summary.quotes_skipped,
        summary.spread_flags_set,
        summary.candles_skipped,
        summary.candles_failed,
    )

    # #1293 — disambiguate the outcome. Run #6 completed S2 in 9s with
    # rows_processed=0; without this a healthy "all fresh" run and a broken
    # "every refresh failed" run both look like a clean SUCCESS.
    if summary.candles_failed > 0:
        # Any refresh failures — partial OR total. The per-instrument
        # transaction wraps fetch + upsert + feature compute, so the cause is
        # an eToro session lapse / API outage OR a DB write error; do not
        # over-attribute. NOT a healthy no-op: the candles for the failed
        # instruments were not written.
        logger.warning(
            "daily_candle_refresh: %d/%d instrument refreshes FAILED "
            "(eToro session lapse / API outage or a DB write error) — "
            "%d candles written, %d already fresh. Investigate; the expected "
            "candles for the failed instruments are missing.",
            summary.candles_failed,
            len(instruments),
            summary.candle_rows_upserted,
            summary.candles_skipped,
        )
    elif summary.candle_rows_upserted == 0 and len(instruments) > 0:
        if summary.candles_skipped == len(instruments):
            # Every instrument's candles were already fresh — a legitimate
            # no-op (e.g. S2 re-run shortly after a prior run).
            logger.info(
                "daily_candle_refresh: 0 candles written — all %d instruments already fresh (no fetch needed)",
                len(instruments),
            )
        else:
            # Non-empty scope, no failures, not all fresh → instruments were
            # fetched successfully but returned no new bars (benign: no new
            # trading data since the last run). Surfaced so it is not mistaken
            # for the failure case above.
            logger.info(
                "daily_candle_refresh: 0 candles written — %d instrument(s) returned no new bars, "
                "%d already fresh, 0 failed",
                len(instruments) - summary.candles_skipped,
                summary.candles_skipped,
            )


#: ``quotes_refresh``'s scope, at module level so the tests that pin each arm
#: execute the SAME text the job does.  Until #2833 this lived inline and
#: ``tests/test_2603_core_preflight_db.py`` carried a hand-copy plus a substring
#: guard to catch the copy drifting; extracting it retires both.
#:
#: Params: ``benchmarks`` (``BENCHMARK_SYMBOLS``), ``pass_verdict``
#: (``CORE_ELIGIBILITY_PASS_VERDICT``).
#: Arm 4 of :data:`QUOTES_REFRESH_SCOPE_SQL` — the ENABLED core mandate's own
#: instrument — as a reusable predicate over an ``instruments i``.
#:
#: Extracted (#3118) because a SECOND job now needs exactly arms 4 and 5:
#: ``core_candidate_quote_refresh``.  A hand-copy is the failure this repo has
#: already paid for once — ``tests/test_2603_core_preflight_db.py`` used to carry
#: one, plus a substring guard to catch it drifting.
#:
#: ``ORDER BY revision DESC LIMIT 1`` (no WHERE) matches ``load_core_mandate``:
#: THE mandate is the latest revision, not the latest ENABLED one.  The CASE
#: yields NULL when that revision is disabled, and ``instrument_id = NULL`` is
#: never true — so a disabled mandate drops out of scope without a second
#: subquery.
_CORE_MANDATE_INSTRUMENT_PREDICATE_SQL: Final[LiteralString] = """(i.is_tradable = TRUE AND i.instrument_id = (
    SELECT CASE WHEN m.enabled THEN m.core_instrument_id END
    FROM strategy_core_mandate_events m
    ORDER BY m.revision DESC
    LIMIT 1
))"""

#: Arm 5 of :data:`QUOTES_REFRESH_SCOPE_SQL` — a core CANDIDATE, i.e. one whose
#: LATEST eligibility proof per environment passes (#2833 step 1, #2603 item 2).
#:
#: Membership is the latest proof, so re-proving is also how a candidate LEAVES
#: scope.  Bounded by deliberate action: only ``prove`` writes proofs (``census``
#: records nothing), so this arm cannot widen to the universe on its own.
#:
#: ⚠ ``observed_at DESC, core_eligibility_proof_id DESC`` is NOT belt-and-braces
#: and matches ``load_latest_core_eligibility_proof`` deliberately: ``observed_at``
#: DEFAULTs to ``now()``, which is the TRANSACTION timestamp, so two proofs written
#: in one transaction TIE and ``observed_at DESC`` alone picks either one.  Two
#: readers of "the latest proof" that break the tie differently are two
#: definitions, and the disagreement only shows up on the row that matters.
#:
#: ⚠ Unkeyed on operator/provider, unlike that reader: quoting is an app-wide side
#: effect, not a per-account one, and ``provider`` is CHECK-pinned to 'etoro'.  Any
#: account's passing proof is enough to quote.
_CORE_CANDIDATE_PREDICATE_SQL: Final[LiteralString] = """(i.is_tradable = TRUE AND EXISTS (
    SELECT 1
    FROM (
        SELECT DISTINCT ON (e.environment) e.verdict
        FROM strategy_core_eligibility_proofs e
        WHERE e.instrument_id = i.instrument_id
        ORDER BY e.environment, e.observed_at DESC, e.core_eligibility_proof_id DESC
    ) latest
    WHERE latest.verdict = %(pass_verdict)s
))"""

QUOTES_REFRESH_SCOPE_SQL: Final[LiteralString] = f"""
SELECT DISTINCT ON (i.instrument_id) i.instrument_id, i.symbol,
       -- #2833 step 2: does this instrument ALSO satisfy the core-candidate
       -- predicate (arm 5 below)?  Selected here rather than asked in a
       -- second statement so scope and candidacy come from ONE snapshot --
       -- two autocommit queries can disagree if a proof lands between them,
       -- which would silently cost a newly proved candidate an hour of its
       -- sample (Codex ckpt-3).  This is a plain boolean about ONE predicate,
       -- not a claim about which OR'd arm admitted the row, so it needs no
       -- arm precedence to stay honest.
       {_CORE_CANDIDATE_PREDICATE_SQL} AS is_core_candidate
FROM instruments i
LEFT JOIN coverage c ON c.instrument_id = i.instrument_id
LEFT JOIN positions p ON p.instrument_id = i.instrument_id AND p.current_units > 0
WHERE p.instrument_id IS NOT NULL
   OR (i.is_tradable = TRUE AND c.coverage_tier IN (1, 2))
   OR (i.is_tradable = TRUE AND i.symbol = ANY(%(benchmarks)s))
   -- #2603 step 3b-1: the ENABLED core mandate's instrument, which
   -- none of the three arms above reaches on the first rebalance.
   -- The first core buy is by definition not yet HELD, and a
   -- mandate may name any tradable instrument -- measured on dev,
   -- IVV / VTI / SPY.RTH are all Tier 3, unheld and absent from
   -- BENCHMARK_SYMBOLS, so a mandate naming one of them would
   -- never be quoted and `core_quote_missing` would be PERMANENT
   -- rather than transient (strategy_core_preflight.py).
   -- Mechanics (the revision rule, the NULL trick) are on the fragment.
   OR {_CORE_MANDATE_INSTRUMENT_PREDICATE_SQL}
   -- #2833 step 1: a core CANDIDATE -- one with a recorded PASSING eligibility
   -- proof (#2603 item 2).  Arm 4 covers the instrument a mandate already
   -- NAMES; nothing covered the instrument being MEASURED for one, and the
   -- sleeve's acceptance bar is a spread percentile over ~5 trading days of
   -- stored quote snapshots.  So the measurement that decides the mandate
   -- needed quotes that only began accruing once the mandate was enabled --
   -- a cycle whose only exit was adopting the sleeve before evaluating its
   -- pass bar, which is the shortcut #2833 exists to avoid.  Measured on dev
   -- 2026-08-22: `select count(*) from quotes where instrument_id in
   -- (3417, 3434, 3075)` returned 0 for all three proved candidates.
   -- Membership, tie-breaking and the operator/provider scoping are on the
   -- fragment.
   OR {_CORE_CANDIDATE_PREDICATE_SQL}
ORDER BY i.instrument_id, i.symbol
"""


def quotes_refresh() -> None:
    """Refresh the ``quotes`` table for every instrument read headlessly.

    #2271. The ``quotes`` table had no scheduled writer at all. Its only two
    writers are the WS subscriber — which is visibility-driven by design
    (#498: "Boots quiet … no Subscribe frame until an SSE stream lands"), so
    it writes nothing unless an operator has the page open — and
    ``market_data._upsert_quote``, which was unreachable because both callers
    of ``refresh_market_data`` pass ``skip_quotes=True``.

    Meanwhile eight non-browser services read the table: scoring,
    portfolio, execution_guard, position_monitor, valuation,
    transaction_cost, coverage and the quotes-gated valuation view. None of
    them bounds ``quoted_at``, so a stale row is indistinguishable from a
    fresh one — measured 2026-08-04, all five held positions were marked from
    quotes 14-22 hours old. The settled "AUM basis" rule covers a *missing*
    quote ("fall back to cost basis"); a stale one never triggers it.

    Scope mirrors the readers, not the universe:
      1. Held positions — portfolio marks, the execution guard's spread gate,
         and position monitoring all price these.
      2. Benchmarks — the reporting comparison (same reasoning as
         ``daily_candle_refresh``).
      3. Tier 1/2 — the scored set; scoring reads ``spread_flag``/``last``/
         ``bid``/``ask`` per instrument.
      4. The enabled core mandate's instrument (#2603) — the first core buy is
         by definition not yet held.
      5. Core CANDIDATES (#2833) — anything carrying a passing eligibility
         proof, because the sleeve's pass bar is measured FROM these quotes.

    Tier 3 is deliberately excluded: nothing scores it, and it would take the
    fetch from ~28 to ~240 requests per fire for data no headless reader
    consumes. A T3 instrument the operator actually opens still gets live WS
    ticks, which is the visibility-driven path working as intended.

    ⚠ Arms 4 and 5 are both Tier-3 exemptions and both exist because a GATE
    reads a row this job is the only producer of. See ``QUOTES_REFRESH_SCOPE_SQL``.
    """
    creds = _load_etoro_credentials(JOB_QUOTES_REFRESH)
    if creds is None:
        _record_prereq_skip(JOB_QUOTES_REFRESH, "etoro credentials missing")
        return
    api_key, user_key = creds

    with _tracked_job(JOB_QUOTES_REFRESH) as tracker:
        with (
            EtoroMarketDataProvider(api_key=api_key, user_key=user_key, env=settings.etoro_env) as provider,
            # autocommit=True for the same reason as daily_candle_refresh
            # (#2269): the scope SELECT below opens an implicit transaction,
            # which would turn refresh_quotes' per-instrument
            # ``with conn.transaction()`` into a savepoint and make the whole
            # batch commit once, at connection close.
            connect_job(autocommit=True) as conn,
        ):
            rows = conn.execute(
                QUOTES_REFRESH_SCOPE_SQL,
                {
                    "benchmarks": sorted(BENCHMARK_SYMBOLS),
                    "pass_verdict": CORE_ELIGIBILITY_PASS_VERDICT,
                },
            ).fetchall()

            instruments = [(int(r[0]), str(r[1])) for r in rows]
            # #2833 step 2 — same row, same snapshot as the scope above, so a
            # proof landing mid-tick cannot make the two disagree.
            candidate_ids = frozenset(int(r[0]) for r in rows if r[2])
            if not instruments:
                # Same reasoning as daily_candle_refresh's empty-scope branch
                # (#1293): an empty scope here is anomalous (no held positions,
                # no T1/T2 coverage, no benchmarks) and must not read as a
                # healthy no-op.
                logger.warning(
                    "quotes_refresh: scope is EMPTY (0 held + 0 T1/T2 + 0 benchmark + no enabled core "
                    "mandate) — nothing to quote; universe/coverage may not be seeded"
                )
                tracker.row_count = 0
                return

            summary = refresh_quotes(provider, conn, instruments, observe_instrument_ids=candidate_ids)
            if summary.batch_error is not None:
                # #2218 shape — a total upstream failure must NOT report as a
                # clean run that simply found no quotes. This has to raise
                # INSIDE the ``_tracked_job`` block: once the context exits,
                # the job_runs row is already stamped success/row_count=0 and
                # the job's success state has advanced (Codex round 2).
                #
                # Re-raising the provider's original exception (rather than
                # logging and returning) lets ``classify_exception`` recover
                # AUTH_EXPIRED / RATE_LIMITED / SOURCE_DOWN from the httpx
                # type, so the existing retry + operator-remedy paths fire.
                logger.warning(
                    "quotes_refresh: eToro batch quote fetch FAILED for all %d instruments — "
                    "no quotes written; every headless reader (scoring, portfolio, execution "
                    "guard) continues on the previously stored values",
                    summary.instruments_requested,
                )
                raise summary.batch_error
        tracker.row_count = summary.quotes_updated

    logger.info(
        # ``wide_spreads_fetched``, not ``spread_flags``: the count is of quotes
        # eToro returned with a wide spread, which is not the same as rows now
        # flagged in the table — a stale snapshot rejected by the monotonicity
        # guard still counts here (review NITPICK on #2275).
        "quotes_refresh complete: requested=%d updated=%d no_quote=%d wide_spreads_fetched=%d "
        "core_observations=%d core_observation_failures=%d",
        summary.instruments_requested,
        summary.quotes_updated,
        summary.quotes_skipped,
        summary.spread_flags_set,
        summary.core_observations_written,
        summary.core_observation_failures,
    )
    if summary.core_observation_failures:
        # Escalated above the per-instrument log line: the evidence lane is
        # deliberately isolated from the quote refresh, so a fault here is
        # invisible in the job's own success state (#2833).
        logger.warning(
            "quotes_refresh: %d core quote observation write(s) FAILED — the candidate spread "
            "sample is not accruing; #2833's pass bar cannot be measured until this is fixed",
            summary.core_observation_failures,
        )


#: Arms 4 and 5 of :data:`QUOTES_REFRESH_SCOPE_SQL` and NOTHING else — the two
#: instruments a core evaluation can actually be about.
#:
#: Built from the SAME predicate constants that query uses, so the two cannot
#: drift into disagreeing about what a candidate is.
#:
#: Param: ``pass_verdict`` (``CORE_ELIGIBILITY_PASS_VERDICT``).  No
#: ``benchmarks`` — neither arm reads it.
CORE_QUOTE_REFRESH_SCOPE_SQL: Final[LiteralString] = f"""
SELECT i.instrument_id, i.symbol
FROM instruments i
WHERE {_CORE_MANDATE_INSTRUMENT_PREDICATE_SQL}
   OR {_CORE_CANDIDATE_PREDICATE_SQL}
ORDER BY i.instrument_id
"""


def core_candidate_quote_refresh() -> None:
    """Quote the core cohort every five minutes, so a session OPEN is covered.

    #3118.  ``quotes.quoted_at`` stores eToro's ``date`` field — documented as
    "the date-time of the price in the system" (live portal
    ``market-data/get-instrument-market-rates``, re-read 2026-09-16), i.e. a
    PRICE time and not a fetch time.  ``quotes_refresh`` fires hourly at :23 and
    NYSE opens at 13:30 UTC, so the newest scheduled fetch before a US open is
    SEVEN MINUTES EARLY and still carries the previous session's stamp.  For the
    53 minutes from the open to the 14:23 fire, ``decide_core_preflight`` refuses
    ``core_quote_stale`` on a quote that is genuinely ~17.5 h old — the bound
    working, and the cadence failing to reach the moment an evaluation happens.

    Measured over ``strategy_core_quote_observations`` (159 hourly ticks × 10
    candidates since 2026-08-23; ``scripts/census_3118_core_quote_freshness.py``):
    SPY.RTH's ``observed`` ticks are exactly the 14:00-20:00 UTC buckets, 7 of 7
    on each of the four days the lane covered it, and the 13:00 bucket is
    ``observed`` on zero of them.

    ⚠⚠ THE BOUND NOW FOLLOWS THIS JOB (#3157), and the order was deliberate.
    #3118 left ``CORE_MAX_QUOTE_AGE_SECONDS`` at 5400 s — derived from
    ``quotes_refresh``'s hourly period — because a bound tightened ahead of any run
    history for the producer it newly depends on can refuse for a reason nobody has
    observed.  #3157 re-derived it once that history existed: 750 s, this job's
    300 s period with ONE lost fire tolerated, as a ``CORE_PREFLIGHT_POLICY_VERSION``
    bump (v2 -> v3) rather than an edit to the constant.

    ⚠ The naive re-derivation was falsified by that history and the reason is here:
    2 of this job's first 352 slots wrote NO ``job_runs`` row of any status, so its
    realised inter-arrival reaches 600 s and a 1.5-period (450 s) bound would refuse
    a healthy state for ~150 s after each loss.  Diagnosing the loss is not #3157's
    scope; tolerating it is why ``tolerated_missed_fires=1``.

    ⚠ No session prerequisite, on purpose.  A session predicate on the producer
    is the coupling that caused #3118 in the first place, and the cost of running
    it around the clock is one batched request per fire: the cohort is ten
    instruments against ``quote_batch_size`` 100, i.e. 288 requests/day on eToro's
    120-per-60 s shared market-data budget.

    ⚠ It does NOT write ``strategy_core_quote_observations``.  That lane's primary
    key is an hourly ``sample_bucket`` (sql/366) and ``quotes_refresh`` is its sole
    writer; a five-minute producer would either collide with the scheduled sample
    or displace it, and the #2833 pass bar reads it.
    """
    creds = _load_etoro_credentials(JOB_CORE_CANDIDATE_QUOTE_REFRESH)
    if creds is None:
        _record_prereq_skip(JOB_CORE_CANDIDATE_QUOTE_REFRESH, "etoro credentials missing")
        return
    api_key, user_key = creds

    with _tracked_job(JOB_CORE_CANDIDATE_QUOTE_REFRESH) as tracker:
        with (
            EtoroMarketDataProvider(api_key=api_key, user_key=user_key, env=settings.etoro_env) as provider,
            # autocommit for the same reason as quotes_refresh (#2269): the scope
            # SELECT opens an implicit transaction otherwise, and refresh_quotes'
            # per-instrument `with conn.transaction()` would degrade to a savepoint.
            connect_job(autocommit=True) as conn,
        ):
            rows = conn.execute(
                CORE_QUOTE_REFRESH_SCOPE_SQL,
                {"pass_verdict": CORE_ELIGIBILITY_PASS_VERDICT},
            ).fetchall()
            instruments = [(int(r[0]), str(r[1])) for r in rows]
            if not instruments:
                # NOT anomalous, unlike quotes_refresh's empty scope: with no
                # mandate and no passing proof there is genuinely no core cohort,
                # which is the state this repo is in until #2833 concludes.
                logger.info("core_candidate_quote_refresh: no core mandate and no proved candidate — nothing to quote")
                tracker.row_count = 0
                return

            summary = refresh_quotes(provider, conn, instruments)
            if summary.batch_error is not None:
                # Same #2218 shape as quotes_refresh: a total upstream failure must
                # not report as a clean run that simply found no quotes. Raised
                # INSIDE the tracked block so the job records the failure.
                logger.warning(
                    "core_candidate_quote_refresh: eToro batch quote fetch FAILED for all %d instrument(s) — "
                    "no quotes written; the core preflight continues on the previously stored values",
                    summary.instruments_requested,
                )
                raise summary.batch_error
            tracker.row_count = summary.quotes_updated

    logger.info(
        "core_candidate_quote_refresh complete: requested=%d updated=%d no_quote=%d",
        summary.instruments_requested,
        summary.quotes_updated,
        summary.quotes_skipped,
    )


def _cik_destination_is_empty(conn: psycopg.Connection) -> bool:  # type: ignore[type-arg]
    """Return True when ``external_identifiers`` has zero SEC CIK rows.

    Extracted for testability — daily_cik_refresh's force-full-upsert
    decision pivots on this query result. Empty destination after a
    data wipe must trigger an unconditional fetch + upsert regardless
    of any surviving watermark / body-hash. (#1056)
    """
    row = conn.execute(
        "SELECT COUNT(*) FROM external_identifiers WHERE provider = 'sec' AND identifier_type = 'cik'"
    ).fetchone()
    return row is not None and int(row[0]) == 0


def daily_cik_refresh() -> None:
    """
    Refresh SEC ticker → CIK mapping and upsert into external_identifiers.

    Runs daily. Idempotent — safe to re-run.

    Conditional-fetch path (#270): sends If-Modified-Since against the
    prior Last-Modified watermark. When the server returns 304, skips
    the upsert loop entirely — most days this is a zero-byte no-op.
    On 200 with an unchanged body (defensive — SEC could serve 200
    with identical bytes), the sha256 body-hash watermark lets us skip
    anyway. Only when the body genuinely changed do we do the full
    upsert and advance the watermark.
    """
    SOURCE = "sec.tickers"
    WATERMARK_KEY = "global"

    # Pre-bind so any reference after the inner `with` blocks is always
    # bound — a future refactor that moves these assignments deeper
    # cannot produce an UnboundLocalError under an exception path.
    upserted = 0
    mapping_size = 0
    # G8: explicit skip flag replaces the prior `return`-based early
    # exits. The early returns silently skipped Stage 6 (MF) and would
    # have skipped Stage 7 (exchange) on every warm-watermark day.
    # Sibling enrichments now ALWAYS run regardless of which equity
    # branch was taken — see the unconditional try/except blocks at
    # the end of the body.
    skip_equity_upsert = False

    with _tracked_job(JOB_DAILY_CIK_REFRESH) as tracker:
        with (
            SecFilingsProvider(user_agent=settings.sec_user_agent) as provider,
            connect_job() as conn,
        ):
            # #1056: detect empty destination. If the operator wiped
            # external_identifiers but the watermark survived (the
            # admin-wipe doesn't currently clear watermarks), the
            # 304/hash-skip branch below would silently no-op forever
            # and AAPL/MSFT would never get CIKs. Force a full
            # unconditional fetch + upsert when destination is empty.
            dest_empty = _cik_destination_is_empty(conn)

            prior = get_watermark(conn, SOURCE, WATERMARK_KEY)
            # Explicit truthy check: an empty-string watermark from a
            # prior run where Last-Modified was absent must NOT be sent
            # as `If-Modified-Since: ` (invalid HTTP date).
            # On dest_empty, send no conditional header so the SEC
            # cannot return 304 against a stale validator.
            if_modified_since = None if dest_empty else (prior.watermark if (prior and prior.watermark) else None)

            result = provider.build_cik_mapping_conditional(
                if_modified_since=if_modified_since,
            )

            if result is None:
                if dest_empty:
                    # Should be unreachable — when dest is empty we
                    # send no If-Modified-Since header so SEC cannot
                    # legitimately return 304. Codex pre-push MEDIUM
                    # for #1056: enforce the invariant explicitly so
                    # a future provider/refactor that silently sends
                    # IMS doesn't leave dest empty forever.
                    raise RuntimeError(
                        "daily_cik_refresh: provider returned 304 despite empty destination "
                        "(no If-Modified-Since header sent). Refusing to skip upsert — investigate."
                    )
                # 304 — nothing changed. Equity-side skip; sibling
                # enrichments below still fire (G8 restructure).
                logger.info("daily_cik_refresh: 304 Not Modified, skipping equity upsert")
                skip_equity_upsert = True
            elif not dest_empty and prior and prior.response_hash == result.body_hash:
                # 200 with identical bytes AND destination already has
                # rows — advance fetched_at only. When destination is
                # empty we MUST upsert regardless of hash (the data
                # was wiped; the hash-skip branch would leave it empty).
                logger.info("daily_cik_refresh: 200 but body hash unchanged, skipping equity upsert")
                with conn.transaction():
                    set_watermark(
                        conn,
                        source=SOURCE,
                        key=WATERMARK_KEY,
                        watermark=result.last_modified or prior.watermark,
                        response_hash=result.body_hash,
                    )
                mapping_size = len(result.mapping)
                skip_equity_upsert = True

            if not skip_equity_upsert:
                # Narrowed by branches above: `result is None` set the
                # skip flag (then raised or fell through), and the
                # hash-unchanged elif also set the skip flag. The only
                # surviving path here has `result is not None`. The
                # assert keeps pyright honest and locks the invariant.
                assert result is not None  # narrowing for type-checker

                if dest_empty:
                    logger.warning(
                        "daily_cik_refresh: destination external_identifiers (sec/cik) is empty — "
                        "forcing full upsert regardless of watermark / body hash."
                    )

                mapping_size = len(result.mapping)

                # #475: Scope to US-listed exchanges only. SEC's
                # company_tickers.json only covers US-registered companies;
                # the mapper used to match every tradable instrument by
                # symbol, which stamped unrelated US-company CIKs onto
                # eToro crypto coins that happened to share a ticker
                # (e.g. BTC crypto got Grayscale Bitcoin Mini Trust's
                # CIK because both answer to "BTC").
                #
                # #503 PR 3: filter migrates from a hardcoded list to the
                # ``exchanges`` table (sql/067) so adding / correcting
                # an exchange's classification is a single row update.
                # Crypto (asset_class='crypto'), unknown ids
                # (asset_class='unknown'), and non-US classes are
                # excluded by the join.
                rows = conn.execute(
                    "SELECT i.symbol, i.instrument_id::text FROM instruments i "
                    "JOIN exchanges e ON e.exchange_id = i.exchange "
                    "WHERE i.is_tradable = TRUE "
                    "AND e.asset_class = 'us_equity'"
                ).fetchall()
                instrument_symbols = [(row[0], row[1]) for row in rows]

                # Upsert + watermark advance must land atomically — if the
                # watermark committed but the upserts didn't (crash), the
                # next run would skip and the data would drift.
                with conn.transaction():
                    upserted = upsert_cik_mapping(conn, result.mapping, instrument_symbols)
                    set_watermark(
                        conn,
                        source=SOURCE,
                        key=WATERMARK_KEY,
                        # Empty string when Last-Modified is absent is the
                        # "no validator available" sentinel — next run's
                        # truthy check above will fall back to no-header.
                        # The body_hash still works for dedup in that case.
                        watermark=result.last_modified or "",
                        response_hash=result.body_hash,
                    )

            # --- Sibling enrichments — ALWAYS fire, fail-soft each ---
            # G8 restructure: pre-fix, MF (Stage 6) only fired on the
            # full-upsert branch; the 304 / hash-unchanged early
            # returns silently skipped it. Stage 7 (exchange directory)
            # inherits the always-fire contract from day one.
            #
            # Transaction structure (spec §2.1.2): psycopg3's outer
            # `with psycopg.connect(...) as conn:` autocommits at exit;
            # inner `conn.transaction()` blocks are SAVEPOINTs. Equity +
            # MF + exchange writes all land in one transaction. Per-
            # sibling failure rolls back ONLY that sibling's SAVEPOINT
            # via the try/except; the outer txn continues so equity
            # writes survive. Conn-level catastrophe (network drop
            # mid-transaction) still rolls everything back — that's a
            # caveat MF has carried since #1171.

            # Stage 6 (#1171) — MF / ETF classId directory refresh.
            # Populates cik_refresh_mf_directory + external_identifiers
            # (identifier_type='class_id') for the N-CSR fund-metadata
            # parser. Logged-but-not-raised on failure: a directory-
            # refresh error MUST NOT block the equity-side CIK refresh.
            try:
                mf_result = refresh_mf_directory(conn, provider=provider)
                logger.info(
                    "mf_directory refresh: fetched=%s directory_rows=%s ext_ids=%s",
                    mf_result["fetched"],
                    mf_result["directory_rows"],
                    mf_result["external_identifier_rows"],
                )
            except Exception:  # noqa: BLE001 — fail-soft for #1171 bundling
                logger.exception("mf_directory refresh failed; equity CIK refresh result preserved")

            # Stage 7 (G8) — exchange directory refresh. Populates
            # cik_refresh_exchange_directory keyed by (cik, ticker).
            # Same fail-soft contract as Stage 6.
            try:
                exch_result = refresh_exchange_directory(conn, provider=provider)
                logger.info(
                    "exchange_directory refresh: fetched=%s directory_rows=%s",
                    exch_result["fetched"],
                    exch_result["directory_rows"],
                )
            except Exception:  # noqa: BLE001 — fail-soft for G8 bundling
                logger.exception("exchange_directory refresh failed; equity CIK refresh result preserved")

        tracker.row_count = upserted

    logger.info(
        "CIK refresh complete: mapping_size=%d upserted=%d",
        mapping_size,
        upserted,
    )


def daily_research_refresh() -> None:
    """
    Refresh fundamentals and filings for all tradable instruments.

    Runs daily. Fetches:
      - SEC XBRL fundamentals (primary, free) for US instruments with a CIK
      - SEC EDGAR filing metadata for US instruments with a known CIK
      - Companies House filing metadata for UK instruments with a company_number

    No tier gate — fundamentals and filings are cheap batch operations.
    Hydrating data for the full universe lets scoring produce scores for
    T3 instruments, enabling the weekly coverage review to promote them
    to T2 on deterministic signals alone.
    """
    if not settings.companies_house_stream_api_key:
        logger.warning("daily_research_refresh: COMPANIES_HOUSE_STREAM_API_KEY not set, skipping CH stream")

    with _tracked_job(JOB_DAILY_RESEARCH_REFRESH) as tracker:
        with connect_job() as conn:
            rows = conn.execute(
                """
                SELECT i.symbol, i.instrument_id::text
                FROM instruments i
                WHERE i.is_tradable = TRUE
                ORDER BY i.symbol
                """
            ).fetchall()

        if not rows:
            logger.info("daily_research_refresh: no tradable instruments found, skipping")
            tracker.row_count = 0
            return

        instrument_ids = [row[1] for row in rows]
        from_date = date.today() - timedelta(days=30)
        to_date = date.today()

        total_rows = 0

        # Fundamentals: no SEC snapshot sweep here anymore (#2008).
        # Per-quarter TTM rows are the ``financial_periods_ttm_history`` view over the
        # normalized financial_periods rows (#541; ``daily_financial_facts`` keeps them
        # current via ``normalize_financial_periods``); the former
        # ``refresh_fundamentals`` companyfacts sweep re-selected periods
        # JSON-side and rotted across issuer tag migrations.

        # Filings — SEC EDGAR
        # Chunk L: when ``enable_filings_fetch_dedupe`` is True, skip
        # this call entirely. ``daily_financial_facts`` already upserts
        # every master-index entry into ``filing_events`` via
        # ``_upsert_filing_from_master_index`` — strictly broader
        # coverage (all form types, including amendments) than this
        # path's hardcoded {10-K, 10-Q, 8-K} filter. Companies House
        # filings (below) are unaffected — CH has no analogous
        # master-index path.
        if settings.enable_filings_fetch_dedupe:
            logger.info(
                "SEC filings refresh: skipped (enable_filings_fetch_dedupe=True); "
                "relying on daily_financial_facts master-index path for filing_events"
            )
        else:
            with (
                SecFilingsProvider(user_agent=settings.sec_user_agent) as sec,
                # autocommit=True is load-bearing (#2273): refresh_filings
                # commits per instrument only on an autocommit connection.
                connect_job(autocommit=True) as conn,
            ):
                # #1011 — daily incremental uses the same three-tier
                # allow-list as the bootstrap. Pre-fix this was
                # ``["10-K", "10-Q", "8-K"]`` (narrower than bootstrap),
                # so first-install + nightly diverged in coverage.
                # ``SEC_INGEST_KEEP_FORMS`` is the canonical union of
                # parse-and-raw + metadata-only forms.
                from app.services.filings import SEC_INGEST_KEEP_FORMS

                sec_summary = refresh_filings(
                    provider=sec,
                    provider_name="sec",
                    identifier_type="cik",
                    conn=conn,
                    instrument_ids=instrument_ids,
                    start_date=from_date,
                    end_date=to_date,
                    filing_types=sorted(SEC_INGEST_KEEP_FORMS),
                )
            total_rows += sec_summary.filings_upserted
            logger.info(
                "SEC filings refresh: attempted=%d upserted=%d skipped=%d",
                sec_summary.instruments_attempted,
                sec_summary.filings_upserted,
                sec_summary.instruments_skipped,
            )

        # Filings — Companies House Streaming API.  The bounded consumer resumes
        # from its global timepoint and replaces the former full-universe REST
        # polling loop.  A persistent worker is unnecessary while the daily
        # delivery delay remains acceptable.
        if settings.companies_house_stream_api_key:
            from app.services.companies_house_stream import CompaniesHouseStreamClient, consume_filing_stream

            # Fail-soft: a stream failure must not skip the REST backfill or
            # the rest of the job.  The window is capped (MAX_CONSUME_SECONDS).
            try:
                with connect_job(autocommit=True) as conn:
                    stream_summary = consume_filing_stream(
                        conn,
                        CompaniesHouseStreamClient(settings.companies_house_stream_api_key),
                    )
                total_rows += stream_summary.filings_upserted
            except Exception:
                # Error level: a revoked stream key (StreamFatalError) must be visible.
                logger.error("CH filing stream failed; continuing with the rest of the job", exc_info=True)

        # REST remains only for the one-time history backfill immediately after
        # an identifier was seeded for a newly discovered UK company.
        if settings.companies_house_api_key:
            with (
                CompaniesHouseFilingsProvider(api_key=settings.companies_house_api_key) as ch,
                connect_job(autocommit=True) as conn,  # #2273, as above
            ):
                # #509: resolve company_number for uk_equity instruments first;
                # unmatched names are logged, never guessed.
                from app.services.companies_house_seed import (
                    find_instruments_needing_filing_backfill,
                    mark_filing_backfill_done,
                    seed_company_numbers,
                )

                try:
                    seed_summary = seed_company_numbers(conn, ch)
                except Exception:
                    logger.warning("CH seed failed; skipping REST history backfill", exc_info=True)
                else:
                    # Newly seeded companies plus any not yet backfilled (earlier
                    # failure, seeded before the stream, or a stream cursor reset).
                    backfill_ids = list(
                        dict.fromkeys(
                            [*seed_summary.seeded_instrument_ids, *find_instruments_needing_filing_backfill(conn)]
                        )
                    )
                    # One call per instrument so the done marker follows a per-item
                    # success: a skipped (provider error) company is retried tomorrow.
                    for backfill_id in backfill_ids:
                        ch_summary: FilingsRefreshSummary = refresh_filings(
                            provider=ch,
                            provider_name="companies_house",
                            identifier_type="company_number",
                            conn=conn,
                            instrument_ids=[backfill_id],
                            start_date=None,
                            end_date=None,
                        )
                        total_rows += ch_summary.filings_upserted
                        # Terminal state: only a skipped (provider error / unresolved) call is
                        # retried tomorrow. The finder lists ids that already have a company
                        # number, so a call that ran with nothing to do must not hold a daily slot.
                        if not ch_summary.instruments_skipped:
                            mark_filing_backfill_done(conn, [backfill_id])
                    if backfill_ids:
                        logger.info("CH REST history backfill: instruments=%d", len(backfill_ids))

        tracker.row_count = total_rows


def daily_financial_facts() -> None:
    """Incremental SEC facts refresh driven by the daily master-index
    + per-CIK watermarks. See app.services.sec_incremental."""
    with _tracked_job(JOB_DAILY_FINANCIAL_FACTS) as tracker:
        with connect_job() as conn:
            from app.services.fundamentals import execute_refresh, plan_refresh

            today = datetime.now(UTC).date()
            with (
                SecFilingsProvider(user_agent=settings.sec_user_agent) as filings,
                SecFundamentalsProvider(user_agent=settings.sec_user_agent) as fundamentals,
            ):
                plan = plan_refresh(conn, filings, today=today)
                logger.info(
                    "daily_financial_facts plan: seeds=%d refreshes=%d submissions_only=%d",
                    len(plan.seeds),
                    len(plan.refreshes),
                    len(plan.submissions_only_advances),
                )
                outcome = execute_refresh(
                    conn,
                    filings_provider=filings,
                    fundamentals_provider=fundamentals,
                    plan=plan,
                )
                logger.info(
                    "daily_financial_facts outcome: seeded=%d refreshed=%d submissions_advanced=%d failed=%d",
                    outcome.seeded,
                    outcome.refreshed,
                    outcome.submissions_advanced,
                    len(outcome.failed),
                )

            if outcome.seeded + outcome.refreshed > 0:
                # #1620: each written CIK was normalised from its fetched payload in its own
                # transaction. Raw keeps only the retention window, so a separate pass over raw
                # here would lose the periods the payload carried. A CIK whose normalisation
                # failed rolled back and is counted in ``outcome.failed`` above.
                logger.info(
                    "Normalization: %d raw periods, %d canonical",
                    outcome.periods_raw_upserted,
                    outcome.periods_canonical_upserted,
                )
                tracker.row_count = outcome.seeded + outcome.refreshed + outcome.periods_canonical_upserted
            else:
                # No facts written this run. Submissions-only advances are
                # watermark bookkeeping, not data ingestion — excluded from
                # row_count so ops-monitor spike detection reflects actual
                # data volume, not conditional-GET activity. status='success'
                # remains the liveness signal.
                tracker.row_count = 0

            # (Former Phase 3 — LLM cascade refresh — removed by #2065.
            # New-filing thesis staleness drains through the hourly
            # ``thesis_refresh`` job's bounded batch on the ``llm_thesis``
            # lane; thesis LLM failures surface on ``thesis_runs`` rows,
            # not on this data job. The commit persists Phase 1+2 state.)
            conn.commit()

            # Surface every partial-failure channel in a single combined raise
            # AFTER the commit so successful CIKs' facts land durably.
            # Channels:
            #   - outcome.failed        — per-CIK XBRL extract failures (#353)
            #   - plan.failed_plan_ciks — planner-phase skips (transient
            #                             submissions.json fetches that never
            #                             reached the executor)
            # Without a combined raise, a day where 20% of CIKs fail XBRL
            # leaves tracker status='success', phase-1 failed_phases empty,
            # and Admin health green — masking a real partial outage.
            # Re-entry path: un-advanced master-index watermarks re-plan the
            # planner-skipped CIKs, so both failure channels converge back to
            # green without manual intervention once the upstream source
            # recovers.
            if outcome.failed or plan.failed_plan_ciks:
                raise RuntimeError(
                    "daily_financial_facts: "
                    f"xbrl_failed={len(outcome.failed)} ({outcome.failed}); "
                    f"planner_skipped={len(plan.failed_plan_ciks)} ({plan.failed_plan_ciks}); "
                    "facts/normalization writes for successful CIKs were committed"
                )


def daily_news_refresh() -> None:
    """
    Fetch, deduplicate, and score news events for all covered Tier 1/2 instruments.

    Runs daily (or on-demand). Idempotent — safe to re-run (dedup keyed on
    (instrument_id, url_hash)). Source is keyless Yahoo Finance per-ticker RSS
    (#1750). Sentiment uses Claude Haiku when ANTHROPIC_API_KEY is set, else a
    keyless lexicon fallback — the refresh never hard-blocks on Anthropic.
    """
    from app.providers.implementations.yahoo_rss_news import YahooRssNewsProvider
    from app.services.news import refresh_news, select_tier12_instruments
    from app.services.sentiment import make_sentiment_scorer

    with _tracked_job(JOB_DAILY_NEWS_REFRESH) as tracker:
        provider = YahooRssNewsProvider()
        scorer = make_sentiment_scorer()
        to_dt = datetime.now(UTC)
        from_dt = to_dt - timedelta(days=7)  # RSS is recent-only

        with connect_job() as conn:
            symbols = select_tier12_instruments(conn)
            if not symbols:
                logger.info("daily_news_refresh: no covered Tier 1/2 instruments in scope")
                tracker.row_count = 0
                return
            logger.info("daily_news_refresh: refreshing news for %d Tier 1/2 instrument(s)", len(symbols))
            summary = refresh_news(provider, scorer, conn, symbols, from_dt, to_dt)

        tracker.row_count = summary.articles_upserted
        tracker.note = (
            f"instruments={summary.instruments_attempted} "
            f"fetched={summary.articles_fetched} "
            f"upserted={summary.articles_upserted} "
            f"exact_dupes={summary.exact_duplicates_skipped} "
            f"near_dupes={summary.near_duplicates_skipped} "
            f"instruments_skipped={summary.instruments_skipped}"
        )


# Finnhub's free limit is 60 requests/minute; one request per instrument, so 1.1 s spacing stays under it.
_SOCIAL_SENTIMENT_PAUSE_S = 1.1
_SOCIAL_SENTIMENT_LOOKBACK_DAYS = 7


def daily_social_sentiment_refresh() -> None:
    """
    Fetch daily aggregate social sentiment for covered Tier 1/2 instruments (#201).

    Idempotent: rows upsert on (instrument_id, as_of_date, source). Skips with a prerequisite
    row when FINNHUB_API_KEY is unset. A key whose plan lacks the endpoint raises, so the run
    is recorded as a failure with that reason instead of a silent empty success.
    """
    from app.providers.implementations.finnhub_social import FinnhubSocialProvider
    from app.services.news import select_tier12_instruments
    from app.services.social_sentiment import refresh_social_sentiment

    if not settings.finnhub_api_key:
        _record_prereq_skip(JOB_DAILY_SOCIAL_SENTIMENT_REFRESH, "FINNHUB_API_KEY not set")
        return

    with _tracked_job(JOB_DAILY_SOCIAL_SENTIMENT_REFRESH) as tracker:
        provider = FinnhubSocialProvider(api_key=settings.finnhub_api_key)
        to_date = datetime.now(UTC).date()
        from_date = to_date - timedelta(days=_SOCIAL_SENTIMENT_LOOKBACK_DAYS)
        # autocommit so each per-instrument ``conn.transaction()`` is a real commit, not a savepoint inside
        # an implicit transaction, and no connection sits idle-in-transaction during the HTTP calls.
        with connect_job(autocommit=True) as conn:
            symbols = select_tier12_instruments(conn)
            if not symbols:
                logger.info("daily_social_sentiment_refresh: no covered Tier 1/2 instruments in scope")
                tracker.row_count = 0
                return
            summary = refresh_social_sentiment(
                provider, conn, symbols, from_date, to_date, pause_s=_SOCIAL_SENTIMENT_PAUSE_S
            )
        tracker.row_count = summary.rows_upserted
        tracker.note = f"instruments={summary.instruments_attempted} skipped={summary.instruments_skipped}"


# #1919 PR-B — thesis_refresh scope + batch bounds (spec §6). Volume on dev
# (2026-07-09): held=5, top-20 ranked → ≤25 candidates; ≈260s per generation
# on a local 14B ⇒ a full batch ≈ 22 min/run worst case. Naive T1+T2
# enablement (674 theses ≈ 17-40h serial) is exactly what the candidate
# scope exists to avoid.
_THESIS_REFRESH_TOP_N = 20
_THESIS_REFRESH_BATCH_LIMIT = 5


def _thesis_refresh_candidates(conn: psycopg.Connection[Any]) -> list[int]:
    """Candidate instrument_ids: held, then top-N ranked, then has-thesis.

    Held = ``positions.current_units > 0`` — the portfolio manager needs
    held theses fresh first (thesis-break monitoring + EXIT evaluation).
    Top-N = the current ranked cohort: rows from the LATEST scoring run
    (``MAX(scored_at)``) for the default model_version, rank ascending —
    the same cohort definition as ``GET /scores``
    (``app/api/scores.py``). A per-instrument latest-row shape would
    resurrect names from older runs that are no longer ranked (Codex
    ckpt-2 finding). Order is the batch priority order.

    Has-thesis (#2065, third leg) = every tradable instrument with an
    existing thesis, symbol-ordered — replaces the removed
    fundamentals_sync cascade's refresh coverage for names outside
    held ∪ top-N whose thesis a new filing supersedes.
    ``is_tradable = TRUE`` mirrors the cascade's own
    ``changed_instruments_from_outcome`` filter (behaviour parity; the
    held leg keeps including non-tradable held names, unchanged). By
    construction this leg adds zero ``no_thesis`` first-mints — the
    wide-backfill operator gate stays intact.
    """
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT p.instrument_id
            FROM positions p
            JOIN instruments i ON i.instrument_id = p.instrument_id
            WHERE p.current_units > 0
            ORDER BY i.symbol
            """
        )
        held = [int(row[0]) for row in cur.fetchall()]
        cur.execute(
            """
            SELECT s.instrument_id
            FROM scores s
            WHERE s.model_version = %(mv)s
              AND s.rank IS NOT NULL
              AND s.scored_at = (
                  SELECT MAX(scored_at) FROM scores WHERE model_version = %(mv)s
              )
            ORDER BY s.rank
            LIMIT %(top_n)s
            """,
            {"mv": _DEFAULT_MODEL_VERSION, "top_n": _THESIS_REFRESH_TOP_N},
        )
        ranked = [int(row[0]) for row in cur.fetchall()]
        # Deliberately un-LIMITed: candidates are only an ORDERING input.
        # Cost is bounded downstream — find_stale_instruments filters to
        # actually-stale rows and _select_thesis_batch caps generations at
        # _THESIS_REFRESH_BATCH_LIMIT per run; the query itself is one
        # indexed scan over ~hundreds of thesis-bearing instruments.
        cur.execute(
            """
            SELECT i.instrument_id
            FROM instruments i
            WHERE i.is_tradable = TRUE
              AND EXISTS (
                  SELECT 1 FROM theses t
                  WHERE t.instrument_id = i.instrument_id
              )
            ORDER BY i.symbol, i.instrument_id
            """
        )
        has_thesis = [int(row[0]) for row in cur.fetchall()]
    ordered: list[int] = []
    seen: set[int] = set()
    for iid in held + ranked + has_thesis:
        if iid not in seen:
            seen.add(iid)
            ordered.append(iid)
    return ordered


def _select_thesis_batch(
    candidate_ids: Sequence[int],
    stale: Sequence[StaleInstrument],
) -> tuple[list[StaleInstrument], int]:
    """Order stale items by candidate priority and apply the batch bound.

    Returns ``(batch, deferred_count)``. Pure — table-tested without a
    DB. Candidates that ``find_stale_instruments`` did not return (fresh
    thesis, or filtered by the #268 analysability gate) drop out here.
    """
    by_id = {item.instrument_id: item for item in stale}
    queue = [by_id[iid] for iid in candidate_ids if iid in by_id]
    batch = queue[:_THESIS_REFRESH_BATCH_LIMIT]
    return batch, len(queue) - len(batch)


def thesis_refresh() -> None:
    """
    Hourly LLM thesis generation for held ∪ top-ranked stale instruments
    (#1919 PR-B, spec §6 of docs/specs/thesis/2026-07-09-byo-llm-thesis-live.md).

    Scope: held positions ∪ top-N ranked, intersected with the existing
    staleness predicate (``find_stale_instruments``: no thesis /
    review_frequency elapsed / superseding 10-K, 10-Q, 8-K per #273),
    bounded to ``_THESIS_REFRESH_BATCH_LIMIT`` generations per run,
    serial, per-instrument advisory-locked (K.3). The hourly cadence ×
    batch bound IS the bounded bootstrap drain — there is no separate
    bulk job.

    ⚠ **Do not quote a throughput or residency figure from this
    docstring — run the query.** Until #2855 this paragraph asserted
    "a 25-name first load drains in <1 day", sized against a candidate
    set that has since grown by more than an order of magnitude, and
    ``app/jobs/sources.py`` asserted "≈260s/thesis". Both went stale
    silently, and two sessions then reasoned from them to opposite
    wrong conclusions — #2855 treated the model residency as an
    intermittent spike, #2842 treated throughput as a hard blocker on
    a monthly rebalance. The measurement is one query::

        with instrumented as (
          select row_count, started_at, finished_at,
                 (regexp_match(error_msg, 'writer_loaded_s=(\\d+)'))[1]::numeric
                   as loaded_s
          from job_runs
          where job_name='thesis_refresh' and status='success'
            and error_msg like '%writer_loaded_s=%'
            and started_at > now() - interval '14 days')
        select count(*) as runs,
               sum(row_count) as memos,
               round(sum(loaded_s) / nullif(sum(row_count), 0)) as s_per_memo,
               round(100.0 * sum(loaded_s)
                     / extract(epoch from (max(finished_at)-min(started_at))), 1)
                 as loaded_pct,
               round(sum(row_count)::numeric
                     / (extract(epoch from (max(finished_at)-min(started_at)))
                        / 86400.0), 1) as memos_per_day
        from instrumented;

    ``loaded_pct`` is the operative number and the one nothing else
    reports: the share of wall-clock time this job held a writer model
    loaded. A batch bound caps work per run, not load time — the two are
    only related through the cadence, which is why raising the batch
    bound cannot fix a memory problem and lowering it cannot fix a
    throughput one.

    ⚠ The ``like`` filter is load-bearing, not tidiness. Rows written
    before #2855 carry no ``writer_loaded_s``, and coalescing them to 0
    returns a confident, wrong, LOW duty cycle for any window spanning
    the change — the reassuring direction, on the exact question this
    instrumentation exists to answer. Filtered, an uninstrumented window
    returns ``runs=0`` and nulls, which is unmistakable.

    ⚠ ``writer_loaded_s`` is *residency* only when the writer is local,
    which is why the note records ``provider=`` beside it: a cloud writer
    holds no weights on this box, and the same integer then means request
    time.

    Gate: configured LLM provider resolvable via ``make_llm_clients`` —
    no longer ANTHROPIC_API_KEY-gated; the local-first default needs no
    key. Each instrument is processed independently — a failure on one
    does not abort the rest of the batch, and every attempt lands on a
    ``thesis_runs`` row (trigger='scheduled') via ``generate_thesis``.
    """
    # PREREQ_SKIP before _tracked_job (prevention-log rule) — this also
    # covers the manual-trigger path, which does not run
    # ScheduledJob.prerequisite. Raw autocommit connect, matching
    # _record_prereq_skip's own style (#1690: runs before _tracked_job
    # sets the statement-timeout var). Catches the exception directly
    # (not via _llm_provider_resolvable, whose reason is already
    # marker-wrapped for the scheduled path — _record_prereq_skip wraps
    # again). A raised RuntimeConfigCorrupt propagates — fail closed,
    # never a silent skip.
    # The guard's clients are reused for the whole run — providers hold no
    # connection after construction (make_llm_clients only reads config).
    with psycopg.connect(settings.database_url, autocommit=True) as conn:
        try:
            clients = make_llm_clients(conn)
        except LLMProviderNotConfigured as exc:
            logger.error("thesis_refresh: %s, skipping", exc)
            _record_prereq_skip(JOB_THESIS_REFRESH, str(exc))
            return

    with _tracked_job(JOB_THESIS_REFRESH) as tracker:
        with connect_job() as conn:
            candidates = _thesis_refresh_candidates(conn)
            stale = find_stale_instruments(conn, tier=None, instrument_ids=candidates) if candidates else []

        batch, deferred = _select_thesis_batch(candidates, stale)
        if not batch:
            logger.info(
                "thesis_refresh: no stale candidates (candidates=%d)",
                len(candidates),
            )
            tracker.row_count = 0
            # Explicit zeros, not absent fields: the duty-cycle query
            # divides by wall-clock time, so a run that legitimately loaded
            # nothing must still be visible as a run. Leaving `writer_loaded_s`
            # off would make "no stale work" indistinguishable from a
            # pre-#2855 row. The remaining counters are zero by construction
            # on this branch — nothing ran, so nothing failed, was locked or
            # was deferred — and are emitted anyway so both notes carry the
            # SAME field set and no reader needs a special case for this
            # branch (review bot, round 2).
            tracker.note = (
                f"candidates={len(candidates)} stale={len(stale)} "
                f"generated=0 failed=0 "
                f"locked_skipped=0 deferred={deferred} "
                f"provider={clients.writer.provider_name} writer_loaded_s=0"
            )
            return

        # No silent caps: everything past the batch bound is counted in
        # the log + note and picked up on the next hourly fire.
        logger.info(
            "thesis_refresh: candidates=%d stale=%d batch=%d deferred_to_next_run=%d provider=%s writer=%s critic=%s",
            len(candidates),
            len(stale),
            len(batch),
            deferred,
            clients.writer.provider_name,
            clients.writer.model,
            clients.critic.model,
        )

        generated = 0
        skipped = 0
        locked_skipped = 0
        total = len(batch)
        # #2187: the local model stays warm for the whole batch (a reload
        # per generation would cost seconds each), then is released in
        # ``finally`` — including when the batch dies mid-way, which is
        # exactly when the weights would otherwise sit resident until the
        # next hourly fire.
        #
        # Gated on ``load_attempted``, set immediately before the ONLY
        # call that can pull a model into memory. A non-empty batch is
        # not sufficient: a batch that is entirely LOCKED_BY_SIBLING
        # never generates here, and on this shared box the sibling
        # holding those locks is plausibly mid-generation with the same
        # local model — an unconditional release would de-warm it
        # (Codex ckpt-2).
        load_attempted = False
        # #2855: the LOAD WINDOW, not the run duration. They are not the
        # same — the candidate and staleness queries above run before any
        # model is pulled into memory, and a batch that is entirely
        # LOCKED_BY_SIBLING never loads one at all. Recorded per run so the
        # duty cycle is derivable from ``job_runs`` alone: nothing else
        # reports how long a 10 GB local writer was held, which is the
        # quantity that decides whether this job is safe to leave scheduled.
        #
        # ⚠ Named for what it measures. It is *residency* only when the
        # writer is local, so the note carries ``provider=`` beside it —
        # a cloud writer holds no weights on this box and the same integer
        # then means request time (Codex ckpt-2).
        loaded_start: float | None = None
        loaded_s = 0
        try:
            for idx, item in enumerate(batch, start=1):
                try:
                    with connect_job() as conn:
                        with instrument_lock(conn, item.instrument_id) as acquired:
                            if not acquired:
                                logger.info(
                                    "thesis_refresh: LOCKED_BY_SIBLING symbol=%s instrument_id=%d",
                                    item.symbol,
                                    item.instrument_id,
                                )
                                locked_skipped += 1
                            else:
                                if not load_attempted:
                                    loaded_start = time.monotonic()
                                load_attempted = True
                                generate_thesis(
                                    instrument_id=item.instrument_id,
                                    conn=conn,
                                    clients=clients,
                                    trigger="scheduled",
                                )
                                # Thesis row is committed by generate_thesis
                                # (#293). Rankings pick the fresh thesis up at
                                # the next morning_candidate_review scoring
                                # run (#2065 — the cascade rerank path is
                                # gone; that daily recompute was already the
                                # only rerank landing in practice).
                                generated += 1
                except Exception:
                    logger.warning(
                        "thesis_refresh: failed for symbol=%s instrument_id=%d, skipping",
                        item.symbol,
                        item.instrument_id,
                        exc_info=True,
                    )
                    skipped += 1
                report_progress(idx, total)
        finally:
            # Nested so the measurement survives BOTH the batch loop and
            # the release itself. `release_local_models` is documented as
            # never raising — but that is a promise in another module's
            # docstring, and this ticket exists because such promises go
            # stale silently. Recorded in its own `finally`, the
            # instrumentation does not depend on it staying true (review
            # bot, round 1).
            try:
                if load_attempted:
                    release_local_models(clients)
            finally:
                # Taken AFTER the release, so the window spans the whole
                # time the weights were held. Survives an exception out of
                # the batch loop — the run that dies mid-batch is the one
                # whose load time matters most, and computing this below
                # the try would lose exactly that case (Codex ckpt-2).
                # Stays 0 when nothing loaded: an honest zero, not a
                # missing value.
                if loaded_start is not None:
                    loaded_s = round(time.monotonic() - loaded_start)
                tracker.note = (
                    f"candidates={len(candidates)} stale={len(stale)} "
                    f"generated={generated} failed={skipped} "
                    f"locked_skipped={locked_skipped} deferred={deferred} "
                    f"provider={clients.writer.provider_name} writer_loaded_s={loaded_s}"
                )

        report_progress(total, total, force=True)
        tracker.row_count = generated

    logger.info(
        "thesis_refresh complete: generated=%d failed=%d locked_skipped=%d deferred=%d writer_loaded_s=%d",
        generated,
        skipped,
        locked_skipped,
        deferred,
        loaded_s,
    )


def daily_portfolio_sync() -> None:
    """Sync positions and cash from eToro to local state.

    Runs before morning_candidate_review so recommendations use fresh
    portfolio data. Requires eToro broker credentials; skips gracefully
    if credentials are missing.
    """
    from app.providers.implementations.etoro_broker import EtoroBrokerProvider
    from app.services.account_equity_evidence import record_account_equity_snapshot, record_session_close_snapshot

    creds = _load_etoro_credentials(JOB_DAILY_PORTFOLIO_SYNC)
    if creds is None:
        _record_prereq_skip(JOB_DAILY_PORTFOLIO_SYNC, "etoro credentials missing")
        return

    api_key, user_key = creds
    with _tracked_job(JOB_DAILY_PORTFOLIO_SYNC) as tracker:
        # Watermark read on its own short-lived conn BEFORE the provider
        # session — no DB conn held across HTTP (#1593 spec PR-1 plan).
        with connect_job() as wm_conn:
            history_min_date = compute_history_min_date(wm_conn)

        with EtoroBrokerProvider(
            api_key=api_key,
            user_key=user_key,
            env=settings.etoro_env,
        ) as broker:
            portfolio = broker.get_portfolio()
            portfolio_fetched_at = datetime.now(UTC)
            # rows None on fetch failure — positions still sync; the
            # unmoved watermark re-covers the window next tick.
            trade_history = fetch_trade_history_safely(broker, history_min_date)
            account_snapshot = None
            if settings.etoro_env == "demo":
                try:
                    account_snapshot = broker.get_account_risk_snapshot()
                except Exception:
                    logger.warning(
                        "Portfolio sync: official account-equity evidence unavailable; portfolio sync will continue",
                        exc_info=True,
                    )

        with connect_job() as conn:
            result = sync_portfolio(
                conn,
                portfolio,
                trade_history=trade_history,
                environment=ledger_environment(settings.etoro_env),
                portfolio_fetched_at=portfolio_fetched_at,
            )
            if account_snapshot is not None:
                try:
                    # sync_portfolio has already opened the outer transaction;
                    # this nested context is a savepoint so evidence failure
                    # cannot roll back the primary portfolio refresh.
                    with conn.transaction():
                        record_account_equity_snapshot(conn, environment="demo", snapshot=account_snapshot)
                except Exception:
                    logger.warning(
                        "Portfolio sync: official account-equity evidence could not be stored; "
                        "portfolio sync will continue",
                        exc_info=True,
                    )
                try:
                    # #3612 slice 2: the session-close anchor S of the marked daily-loss
                    # check, in its own savepoint. Insert-once; a missing S refuses entries.
                    with conn.transaction():
                        record_session_close_snapshot(conn, environment="demo", snapshot=account_snapshot)
                except Exception:
                    logger.error(
                        "Portfolio sync: session-close anchor could not be stored; portfolio sync will continue",
                        exc_info=True,
                    )

            # Auto-promote held instruments to Tier 1 so market data,
            # FX rates, and downstream jobs fire for them. Without this,
            # newly synced positions stay at Tier 3 and all jobs skip.
            promoted = _promote_held_to_tier1(conn)
            conn.commit()

        if promoted:
            logger.info("Portfolio sync: auto-promoted %d held instruments to Tier 1", promoted)

        tracker.row_count = (
            result.positions_updated + result.positions_opened_externally + result.positions_closed_externally
        )
        logger.info(
            "Portfolio sync complete: updated=%d opened_ext=%d closed_ext=%d "
            "mirrors_up=%d mirrors_closed=%d mirror_positions_up=%d "
            "broker_cash=%.2f local_cash=%.2f delta=%.2f",
            result.positions_updated,
            result.positions_opened_externally,
            result.positions_closed_externally,
            result.mirrors_upserted,
            result.mirrors_closed,
            result.mirror_positions_upserted,
            result.broker_cash,
            result.local_cash,
            result.cash_delta,
        )


def morning_candidate_review() -> None:
    """
    Re-score, rank, and generate trade recommendations for Tier 1 candidates.

    Steps (run sequentially on the same connection for each phase):
      1. Score all eligible Tier 1 instruments (default model version).
      2. Run portfolio review to produce BUY/ADD/HOLD/EXIT recommendations.

    Each phase opens its own connection so a failure in recommendations
    does not roll back the completed scoring run.
    """
    # Restructured: do not reference `result` outside the `_tracked_job`
    # block. This matches the prevention-log entry "Unbound variable
    # after context-manager exit" added in this same PR — exception
    # paths from compute_morning_recommendations re-raise through
    # _tracked_job before the post-block code, so the pattern was
    # safe-as-written, but referencing inside the block removes the
    # fragility entirely and gives future readers a consistent shape.
    rec_result: Any | None = None
    with _tracked_job(JOB_MORNING_CANDIDATE_REVIEW) as tracker:
        result = compute_morning_recommendations()
        tracker.row_count = len(result.ranking_result.scored) + (
            len(result.review_result.recommendations) if result.review_result is not None else 0
        )
        rec_result = result.review_result  # None or PortfolioReviewResult

    # No-score path: nothing to log further, nothing to execute.
    if rec_result is None:
        return

    logger.info(
        "morning_candidate_review: recommendations=%d (BUY=%d ADD=%d HOLD=%d EXIT=%d) aum=%.2f",
        len(rec_result.recommendations),
        sum(1 for r in rec_result.recommendations if r.action == "BUY"),
        sum(1 for r in rec_result.recommendations if r.action == "ADD"),
        sum(1 for r in rec_result.recommendations if r.action == "HOLD"),
        sum(1 for r in rec_result.recommendations if r.action == "EXIT"),
        rec_result.total_aum,
    )

    # --- Pipeline trigger: if recs were generated, run the execution pipeline ---
    # Gate on kill switch and auto-trading flag before invoking the execution
    # path — the guard inside execute_approved_orders is a second line of
    # defence, not a substitute for checking at the call site.
    #
    # CRITICAL: this side-effect lives ONLY on the legacy scheduled path.
    # The sync orchestrator's morning_candidate_review adapter calls
    # compute_morning_recommendations() directly (no order execution).
    actionable_count = sum(1 for r in rec_result.recommendations if r.action in ("BUY", "ADD", "EXIT"))
    if actionable_count > 0:
        try:
            from app.services.ops_monitor import get_kill_switch_status
            from app.services.runtime_config import get_runtime_config

            with connect_job() as conn:
                ks = get_kill_switch_status(conn)
                config = get_runtime_config(conn)

            if ks.get("is_active"):
                logger.warning("morning_candidate_review: kill switch active, skipping pipeline trigger")
            elif not config.enable_auto_trading:
                logger.info("morning_candidate_review: auto_trading disabled, skipping pipeline trigger")
            else:
                logger.info(
                    "morning_candidate_review: %d actionable recs → triggering execute_approved_orders",
                    actionable_count,
                )
                execute_approved_orders()
        except Exception:
            logger.error(
                "morning_candidate_review: pipeline trigger to execute_approved_orders failed",
                exc_info=True,
            )


@dataclass(frozen=True)
class MorningComputeResult:
    """Result of compute_morning_recommendations.

    review_result is None when scoring produced no eligible instruments —
    portfolio review is skipped in that case (preserving the legacy
    no-score path). The orchestrator adapter maps None review_result to
    LayerOutcome.NO_WORK for the recommendations layer."""

    ranking_result: Any  # RankingResult — avoid top-level import cycle
    review_result: Any | None  # PortfolioReviewResult | None


def compute_morning_recommendations() -> MorningComputeResult:
    """Run scoring + portfolio review. Does NOT call execute_approved_orders.

    Used by the sync orchestrator's morning_candidate_review adapter,
    which must not trigger order execution as a side effect of a data
    refresh. The legacy `morning_candidate_review` scheduled job retains
    its execute trigger during Phase 1–3; Phase 4 removes that scheduled
    path entirely.

    Opens TWO separate `psycopg.connect()` blocks — one per phase — so a
    recommendation failure cannot roll back the completed scoring run.

    No-score path: if scoring produces an empty `scored` list, portfolio
    review does NOT run and `review_result` is None.
    """
    logger.info("compute_morning_recommendations: starting scoring run")
    with connect_job() as conn:
        score_result = compute_rankings(conn)

    if not score_result.scored:
        logger.info("compute_morning_recommendations: no eligible instruments to score")
        return MorningComputeResult(ranking_result=score_result, review_result=None)

    top5 = score_result.scored[:5]
    top5_summary = ", ".join(f"instrument_id={r.instrument_id} score={r.total_score:.3f} rank={r.rank}" for r in top5)
    logger.info(
        "compute_morning_recommendations: scored %d instruments [model=%s] top5=[%s]",
        len(score_result.scored),
        score_result.model_version,
        top5_summary,
    )

    logger.info("compute_morning_recommendations: starting portfolio review")
    with connect_job() as conn:
        rec_result = run_portfolio_review(conn, model_version=score_result.model_version)

    return MorningComputeResult(ranking_result=score_result, review_result=rec_result)


def _timing_error_defer(
    rec_id: int,
    instrument_id: int,
    explanation: str,
) -> bool:
    """Atomically defer a rec that could not be timing-evaluated.

    Writes a decision_audit row + sets status='timing_deferred' with
    timing_verdict='error' in one transaction.  Returns True if the
    commit succeeded, False if the fallback itself failed (rec left as
    'proposed' — logged by caller).
    """
    try:
        with connect_job() as conn:
            conn.execute(
                """
                INSERT INTO decision_audit
                    (decision_time, instrument_id, recommendation_id,
                     stage, pass_fail, explanation)
                VALUES
                    (NOW(), %(iid)s, %(rid)s,
                     'entry_timing', 'FAIL', %(expl)s)
                """,
                {"iid": instrument_id, "rid": rec_id, "expl": explanation},
            )
            conn.execute(
                """
                UPDATE trade_recommendations
                SET status = 'timing_deferred',
                    timing_verdict = 'error',
                    timing_rationale = %(rationale)s,
                    timing_deferred_at = COALESCE(timing_deferred_at, NOW())
                WHERE recommendation_id = %(rid)s
                """,
                {"rid": rec_id, "rationale": explanation},
            )
            conn.commit()
        return True
    except Exception:
        logger.error(
            "execute_approved_orders: failed to defer rec=%d after timing error",
            rec_id,
            exc_info=True,
        )
        return False


def execute_approved_orders() -> None:
    """Guard and execute actionable trade recommendations.

    Three phases, run sequentially:

    Phase 0 — Entry timing: evaluate TA conditions for BUY/ADD recs.
    If conditions are unfavorable, set status='timing_deferred' and
    write SL/TP + rationale.  If favorable, write SL/TP and leave as
    'proposed'.  EXIT/HOLD recs are untouched.  Inline (not a separate
    scheduled job) to guarantee ordering and eliminate scheduler race.

    Phase 1 — Guard: query all remaining ``proposed`` recommendations.
    For each, call ``evaluate_recommendation`` to run the execution
    guard.  PASS transitions to ``approved``; FAIL transitions to
    ``rejected``.

    Phase 2 — Execute: query all ``approved`` recommendations (includes
    newly approved from phase 1 plus any pre-existing approved rows).
    For each, look up the guard's ``decision_id`` from ``decision_audit``
    and call ``execute_order``.

    Each recommendation gets its own connection so a single failure
    does not roll back others.  The broker provider is opened once for
    the entire run (live mode only).
    """
    from app.providers.implementations.etoro_broker import EtoroBrokerProvider

    with _tracked_job(JOB_EXECUTE_APPROVED_ORDERS) as tracker:
        # --- Phase 0: entry timing — evaluate TA conditions for BUY/ADD ---
        # Inline timing check (not a separate scheduled job) guarantees
        # ordering: timing → guard → execute. Eliminates scheduler race.
        timing_passed = 0
        timing_deferred = 0
        timing_skipped = 0
        timing_candidates: list[tuple[Any, ...]] = []

        try:
            with connect_job() as conn:
                timing_candidates = conn.execute(
                    """
                    SELECT recommendation_id, action, instrument_id
                    FROM trade_recommendations
                    WHERE status = 'proposed'
                    ORDER BY recommendation_id
                    """,
                ).fetchall()
        except Exception:
            # DB failure fetching timing candidates must not kill Phase 1/2.
            logger.error(
                "execute_approved_orders: timing candidate fetch failed",
                exc_info=True,
            )

        for row in timing_candidates:
            rec_id, action, instrument_id = row[0], row[1], row[2]
            # EXIT/HOLD recs skip timing — never gate protective exits
            # (settled decision). The inner evaluate_entry_conditions also
            # handles this, but skipping here avoids opening a per-rec DB
            # connection for actions that are guaranteed to be skipped.
            if action in ("EXIT", "HOLD"):
                timing_skipped += 1
                continue
            try:
                with connect_job() as conn:
                    evaluation = evaluate_entry_conditions(conn, rec_id)

                    pass_fail = "DEFER" if evaluation.verdict == "defer" else "PASS"
                    new_status = "timing_deferred" if evaluation.verdict == "defer" else None

                    if evaluation.verdict in ("pass", "defer"):
                        # Atomic: audit row + rec update in one transaction.
                        # If either statement fails, both roll back and the
                        # outer except catches it → _timing_error_defer.
                        with conn.transaction():
                            conn.execute(
                                """
                                INSERT INTO decision_audit
                                    (decision_time, instrument_id, recommendation_id,
                                     stage, pass_fail, explanation, evidence_json)
                                VALUES
                                    (NOW(), %(iid)s, %(rid)s,
                                     'entry_timing', %(pf)s, %(expl)s, %(ev)s)
                                """,
                                {
                                    "iid": instrument_id,
                                    "rid": rec_id,
                                    "pf": pass_fail,
                                    "expl": evaluation.rationale,
                                    "ev": Jsonb(evaluation.condition_details),
                                },
                            )
                            update_params: dict[str, Any] = {
                                "sl": evaluation.stop_loss_rate,
                                "tp": evaluation.take_profit_rate,
                                "verdict": evaluation.verdict,
                                "rationale": evaluation.rationale,
                                "rid": rec_id,
                            }
                            if new_status is not None:
                                conn.execute(
                                    """
                                    UPDATE trade_recommendations
                                    SET status = 'timing_deferred',
                                        stop_loss_rate = %(sl)s,
                                        take_profit_rate = %(tp)s,
                                        timing_verdict = %(verdict)s,
                                        timing_rationale = %(rationale)s,
                                        timing_deferred_at = COALESCE(timing_deferred_at, NOW())
                                    WHERE recommendation_id = %(rid)s
                                    """,
                                    update_params,
                                )
                            else:
                                conn.execute(
                                    """
                                    UPDATE trade_recommendations
                                    SET stop_loss_rate = %(sl)s,
                                        take_profit_rate = %(tp)s,
                                        timing_verdict = %(verdict)s,
                                        timing_rationale = %(rationale)s
                                    WHERE recommendation_id = %(rid)s
                                    """,
                                    update_params,
                                )

                        # Commit the transaction (savepoint released above,
                        # but the outer implicit txn needs an explicit commit).
                        conn.commit()

                        # Counter increment AFTER commit (reached only if
                        # both writes succeeded).
                        if new_status is not None:
                            timing_deferred += 1
                        else:
                            timing_passed += 1

                        logger.info(
                            "execute_approved_orders: timing %s rec=%d rationale=%s",
                            pass_fail,
                            rec_id,
                            evaluation.rationale,
                        )
                    else:
                        # verdict == "skip" for a BUY/ADD rec — should not
                        # happen, but must not let an uninspected rec reach
                        # the guard. Defer it as a safety measure.
                        skip_ok = _timing_error_defer(
                            rec_id,
                            instrument_id,
                            "evaluate_entry_conditions returned 'skip' for BUY/ADD rec — deferred as safety fallback",
                        )
                        if skip_ok:
                            timing_deferred += 1
                        else:
                            # Defer failed — rec stays proposed. Log at
                            # CRITICAL: this is the last safety path before
                            # the execution guard (which is the final gate).
                            logger.critical(
                                "execute_approved_orders: rec=%d could not be deferred after skip verdict; "
                                "rec remains proposed — execution guard is the final safety net",
                                rec_id,
                            )
                            timing_skipped += 1
            except Exception:
                # Timing failure must not let an uninspected BUY/ADD rec
                # reach the guard without SL/TP. Mark as timing_deferred
                # so Phase 1 excludes it.
                logger.error(
                    "execute_approved_orders: timing evaluation failed for rec=%d, deferring",
                    rec_id,
                    exc_info=True,
                )
                deferred_ok = _timing_error_defer(
                    rec_id,
                    instrument_id,
                    "timing evaluation raised an exception; deferred to prevent SL/TP-absent execution",
                )
                if deferred_ok:
                    timing_deferred += 1
                else:
                    timing_skipped += 1

        logger.info(
            "execute_approved_orders: timing phase — candidates=%d passed=%d deferred=%d skipped=%d",
            len(timing_candidates),
            timing_passed,
            timing_deferred,
            timing_skipped,
        )

        # --- Phase 1: guard proposed recommendations ---
        # Re-query proposed recs (timing_deferred ones are now excluded).
        with connect_job() as conn:
            proposed = conn.execute(
                """
                SELECT recommendation_id
                FROM trade_recommendations
                WHERE status = 'proposed'
                ORDER BY recommendation_id
                """,
            ).fetchall()

        guarded = 0
        rejected = 0
        for row in proposed:
            rec_id = row[0]
            try:
                with connect_job() as conn:
                    result = evaluate_recommendation(conn, rec_id)
                    conn.commit()
                if result.verdict == "PASS":
                    guarded += 1
                    logger.info(
                        "execute_approved_orders: recommendation_id=%d PASS (decision_id=%d)",
                        rec_id,
                        result.decision_id,
                    )
                else:
                    rejected += 1
                    logger.info(
                        "execute_approved_orders: recommendation_id=%d FAIL rules=%s",
                        rec_id,
                        result.failed_rules,
                    )
            except Exception:
                rejected += 1
                logger.error(
                    "execute_approved_orders: guard failed for recommendation_id=%d",
                    rec_id,
                    exc_info=True,
                )

        logger.info(
            "execute_approved_orders: guard phase complete — proposed=%d approved=%d rejected=%d",
            len(proposed),
            guarded,
            rejected,
        )

        # --- Phase 2: execute approved recommendations ---
        with connect_job() as conn:
            # Use DISTINCT ON to pick the latest PASS decision per
            # recommendation (in case the guard was run more than once).
            approved = conn.execute(
                """
                SELECT DISTINCT ON (tr.recommendation_id)
                       tr.recommendation_id, da.decision_id
                FROM trade_recommendations tr
                JOIN decision_audit da
                    ON da.recommendation_id = tr.recommendation_id
                   AND da.stage = 'execution_guard'
                   AND da.pass_fail = 'PASS'
                WHERE tr.status = 'approved'
                ORDER BY tr.recommendation_id, da.decision_id DESC
                """,
            ).fetchall()

        if not approved:
            logger.info("execute_approved_orders: no approved recommendations to execute")
            tracker.row_count = guarded + rejected
            return

        # Open the broker provider once for the entire execution phase.
        # When credentials are absent broker stays None — execute_order
        # reads enable_live_trading from runtime_config and generates
        # synthetic fills when live trading is disabled.
        creds = _load_etoro_credentials_with_ids(JOB_EXECUTE_APPROVED_ORDERS)
        broker: EtoroBrokerProvider | None = None
        broker_ctx: EtoroBrokerProvider | None = None
        # #2942 Delta 3 construction contract: the ids passed to execute_order
        # are those of the SAME two objects whose plaintext built the broker.
        broker_credential_ids: tuple[UUID, UUID] | None = None

        if creds is not None:
            api_cred, user_cred = creds
            broker_ctx = EtoroBrokerProvider(
                api_key=api_cred.plaintext,
                user_key=user_cred.plaintext,
                env=settings.etoro_env,
            )
            broker = broker_ctx.__enter__()
            broker_credential_ids = (api_cred.id, user_cred.id)

        try:
            executed = 0
            pending = 0
            failed = 0
            refused = 0
            unresolved = 0
            uncertain = 0
            for row in approved:
                rec_id, decision_id = row[0], row[1]
                try:
                    with connect_job() as conn:
                        result = execute_order(
                            conn,
                            recommendation_id=rec_id,
                            decision_id=decision_id,
                            broker=broker,
                            # #3189 finding 4b: recorded on the durable intent
                            # row so the poller can prove which environment's
                            # id namespace the broker ref belongs to. `None`
                            # when no broker was opened, which is also the
                            # branch that never writes an intent row.
                            broker_env=settings.etoro_env if broker is not None else None,
                            broker_credential_ids=broker_credential_ids,
                        )
                        # #2942: a committed execution whose key cleanup failed
                        # comes back with its connection CLOSED (so no key
                        # survives). Its step-4/5 work already committed.
                        if not conn.closed:
                            conn.commit()
                    if result.outcome == "filled":
                        executed += 1
                        logger.info(
                            "execute_approved_orders: recommendation_id=%d executed order_id=%d ref=%s",
                            rec_id,
                            result.order_id,
                            result.broker_order_ref,
                        )
                    elif result.outcome == "pending":
                        pending += 1
                        logger.info(
                            "execute_approved_orders: recommendation_id=%d pending order_id=%d ref=%s",
                            rec_id,
                            result.order_id,
                            result.broker_order_ref,
                        )
                    else:
                        failed += 1
                        logger.warning(
                            "execute_approved_orders: recommendation_id=%d failed order_id=%d explanation=%s",
                            rec_id,
                            result.order_id,
                            result.explanation,
                        )
                except SubmissionControlsRevokedError as exc:
                    # #2943: the operator closed a control between approval and
                    # submission. Not an error — a refusal, already audited by
                    # execute_order. Counted apart from `failed` so a kill-switch
                    # batch does not read as a broker outage.
                    refused += 1
                    logger.warning(
                        "execute_approved_orders: recommendation_id=%d refused rules=%s",
                        rec_id,
                        exc.failed_rules,
                    )
                except PriorSubmissionUnresolvedError as exc:
                    # #2942: an earlier attempt still holds the submission
                    # claim. Refusing is the point — submitting again would
                    # create a second economic order. Counted apart from
                    # `failed` so a parked recommendation does not read as a
                    # broker outage; already audited by execute_order.
                    unresolved += 1
                    logger.warning(
                        "execute_approved_orders: recommendation_id=%d parked — unresolved attempt order_id=%s",
                        rec_id,
                        exc.order_id,
                    )
                except ConcurrentSubmissionInFlightError as exc:
                    # #2942 Delta 4: another session holds this recommendation's
                    # submission key (a live submitter, the pending-order poller or
                    # an attended release). Nothing was submitted; the next pass
                    # re-evaluates. Not a broker failure.
                    unresolved += 1
                    logger.warning(
                        "execute_approved_orders: recommendation_id=%d skipped — %s",
                        rec_id,
                        exc,
                    )
                except BrokerSubmissionUncertainError as exc:
                    # #2942: the broker call's outcome is unknown. The intent
                    # row is parked `uncertain` with its response evidence and
                    # keeps the claim, so nothing re-submits.
                    uncertain += 1
                    logger.error(
                        "execute_approved_orders: recommendation_id=%d uncertain order_id=%d — %s",
                        rec_id,
                        exc.order_id,
                        exc,
                    )
                except Exception:
                    failed += 1
                    logger.error(
                        "execute_approved_orders: execution failed for recommendation_id=%d",
                        rec_id,
                        exc_info=True,
                    )

            tracker.row_count = (
                timing_passed
                + timing_deferred
                + timing_skipped
                + guarded
                + rejected
                + executed
                + pending
                + failed
                + refused
                + unresolved
                + uncertain
            )

        finally:
            if broker_ctx is not None:
                broker_ctx.__exit__(None, None, None)

    logger.info(
        "execute_approved_orders complete: "
        "timing(passed=%d deferred=%d skipped=%d) "
        "guard(proposed=%d approved=%d rejected=%d) "
        "exec(approved=%d executed=%d pending=%d failed=%d refused=%d unresolved=%d uncertain=%d)",
        timing_passed,
        timing_deferred,
        timing_skipped,
        len(proposed),
        guarded,
        rejected,
        len(approved),
        executed,
        pending,
        failed,
        refused,
        unresolved,
        uncertain,
    )


def retry_deferred_recommendations_job() -> None:
    """Re-evaluate timing_deferred recommendations hourly.

    Checks kill switch and auto-trading flag before proceeding.
    Deferred recs that now pass timing are transitioned to 'proposed'
    so they enter the next execute_approved_orders cycle.
    """
    from app.services.ops_monitor import get_kill_switch_status
    from app.services.runtime_config import get_runtime_config

    with _tracked_job(JOB_RETRY_DEFERRED) as tracker:
        # Single connection for config check + service call so the kill
        # switch state cannot change between the gate and the work.
        try:
            with connect_job() as conn:
                # Safety gate: kill switch + auto-trading check
                ks = get_kill_switch_status(conn)
                config = get_runtime_config(conn)

                if ks.get("is_active"):
                    logger.warning("retry_deferred: kill switch active, skipping")
                    tracker.row_count = 0
                    return

                if not config.enable_auto_trading:
                    logger.info("retry_deferred: auto_trading disabled, skipping")
                    tracker.row_count = 0
                    return

                result = retry_deferred_recommendations(conn)
        except Exception:
            logger.error("retry_deferred: service call failed", exc_info=True)
            tracker.row_count = 0
            return

        tracker.row_count = result.retried + result.expired + result.errors
        logger.info(
            "retry_deferred: retried=%d re_proposed=%d re_deferred=%d expired=%d errors=%d",
            result.retried,
            result.re_proposed,
            result.re_deferred,
            result.expired,
            result.errors,
        )


def monitor_positions_job() -> None:
    """Hourly position health check.

    Detects SL/TP breaches and thesis breaks between daily sync cycles.
    Writes one row per breach ONSET to ``position_alerts`` (#396);
    existing open episodes are resolved when the breach clears. Alerts
    also logged for operator visibility via journalctl.

    Read-only with respect to orders — does not place orders or modify
    positions. Writes only to ``position_alerts`` via
    ``persist_position_alerts``.
    """
    with _tracked_job(JOB_MONITOR_POSITIONS) as tracker:
        # Connection lifecycle: one autocommit connection shared by
        # check_position_health (read-only) and persist_position_alerts
        # (owns its own conn.transaction()). autocommit=True is required so
        # the writer's transaction block is the outer transaction (not a
        # savepoint) — see prevention log entry "conn.transaction() savepoint
        # release does not commit the outer transaction".
        with connect_job(autocommit=True) as conn:
            result = check_position_health(conn)
            # Report row_count BEFORE the risky persist call so that if the
            # writer raises, _tracked_job still records the count of
            # positions we actually checked alongside the failure row. The
            # exception is NOT swallowed here: it propagates out of the
            # `with _tracked_job(...)` block, which marks the job as
            # failure in job_runs (prevention: silent success on partial
            # failure hides broken alert ingestion from ops dashboards).
            tracker.row_count = result.positions_checked
            stats = persist_position_alerts(conn, result)

        if result.alerts:
            for alert in result.alerts:
                logger.warning(
                    "monitor_positions: ALERT %s on %s (instrument_id=%d): %s",
                    alert.alert_type,
                    alert.symbol,
                    alert.instrument_id,
                    alert.detail,
                )

        logger.info(
            "monitor_positions: %d checked, episodes: +%d opened / -%d resolved / %d unchanged",
            result.positions_checked,
            stats.opened,
            stats.resolved,
            stats.unchanged,
        )


def fundamentals_sync() -> None:
    """Daily fundamentals research refresh.

    Per the 2026-04-19 research-tool refocus
    (docs/superpowers/specs/2026-04-19-research-tool-refocus.md §1.1), this
    job owns the SEC research data pipeline end-to-end. Runs daily at
    02:30 UTC (#414 — landed just after the SEC nightly XBRL publish
    window so newly-submitted 10-K/10-Q/8-K filings are ingested the
    same night rather than up to seven days later).

    Four phases, in order:

    0. **CIK refresh.** Pull SEC ticker→CIK mapping and upsert into
       ``external_identifiers`` (via the legacy ``daily_cik_refresh``
       helper). Runs even if the map is unchanged — the conditional-fetch
       path short-circuits to a no-op on 304/identical-body.
    1. **SEC XBRL facts + normalization.** Pull 10-K/10-Q XBRL facts for
       eligible instruments and normalize them into ``financial_periods``
       (via the legacy ``daily_financial_facts`` helper).
    2. **Coverage audit + backfill.** Re-classify every tradable
       instrument's ``coverage.filings_status`` via the bulk audit, then
       drive any non-terminal one toward terminal state via
       ``backfill_filings``.
    3. **Tier review.** Evaluate all instruments with coverage rows
       against the deterministic promote/demote rules and enforce the
       Tier 1 cap.

    Failure isolation: phase 0 and phase 1 wrap their legacy-helper calls
    in ``try/except`` so a CIK pull blip or XBRL outage does not
    cannibalise the audit/review work. If phase 2 raises, the whole job
    fails. Phase 3 is isolated too — a transient review error leaves
    phase-2 writes committed and the job succeeded.
    """
    # Operator pause switch (#414 design goal F). Operator flips
    # ``layer_enabled[fundamentals_ingest]`` to False via the admin UI /
    # SQL to pause ingest during a demo or when SEC is rate-limiting us,
    # without restarting the server. Default behaviour is enabled — an
    # absent row counts as enabled, so first-time deploys are not gated
    # by a missing migration.
    #
    # Checked BEFORE entering ``_tracked_job`` and written as a
    # ``status='skipped'`` row via ``record_job_skip`` so the admin UI
    # can distinguish an operator-initiated pause from a regular
    # zero-row success (same pattern as ``_write_prereq_skip_row``).
    from app.services.layer_enabled import is_layer_enabled

    # Fail-open posture: if the gate read itself errors (DB unavailable,
    # table missing on a first-boot), fall through to ``_tracked_job`` so
    # the run still lands a job_runs row — either success or a real
    # failure from the body — rather than vanishing silently. Mirrors
    # the runtime's prerequisite-check policy in
    # ``app/jobs/runtime.py``.
    ingest_paused = False
    try:
        with connect_job(autocommit=True) as gate_conn:
            if not is_layer_enabled(gate_conn, "fundamentals_ingest"):
                ingest_paused = True
                logger.info(
                    "fundamentals_sync: skipped (layer_enabled[fundamentals_ingest]=False); "
                    "operator paused ingest — flip to True via the admin UI to resume"
                )
                try:
                    record_job_skip(
                        gate_conn,
                        JOB_FUNDAMENTALS_SYNC,
                        "paused by operator: layer_enabled[fundamentals_ingest]=False",
                    )
                except Exception:
                    logger.error(
                        "fundamentals_sync: failed to write operator-pause skip row",
                        exc_info=True,
                    )
    except Exception:
        logger.error(
            "fundamentals_sync: operator-pause gate read failed — falling open and running job",
            exc_info=True,
        )
    if ingest_paused:
        return

    with _tracked_job(JOB_FUNDAMENTALS_SYNC) as tracker:
        from app.services.coverage import BackfillOutcome, audit_all_instruments, backfill_filings

        logger.info("fundamentals_sync: starting")

        # Track phase 0/1 failures so we can raise at the end — the outer
        # _tracked_job then records the job as failed so the health
        # surfaces (/system/status, Admin UI) see the problem. Without
        # this, a CIK/XBRL outage writes an internal job_runs failure
        # but fundamentals_sync would still mark itself succeeded, and
        # there is no orchestrator SEC layer left to surface the state.
        failed_phases: list[str] = []

        # --- Phase 0: CIK refresh ----------------------------------------
        # Isolated so a failure here does not prevent the audit/review
        # from running on whatever CIK map was previously persisted.
        try:
            daily_cik_refresh()
        except Exception:
            logger.error(
                "fundamentals_sync phase 0 (CIK refresh) failed — continuing "
                "with stale CIK map; later phases may skip instruments without "
                "a mapping",
                exc_info=True,
            )
            failed_phases.append("phase 0 (CIK refresh)")

        # --- Phase 1: SEC XBRL facts + normalization ---------------------
        # Isolated for the same reason — stale XBRL still beats skipping
        # the audit and leaving the UI blind to coverage state drift.
        try:
            daily_financial_facts()
        except Exception:
            logger.error(
                "fundamentals_sync phase 1 (XBRL + normalization) failed — "
                "continuing to audit/review so coverage state still advances",
                exc_info=True,
            )
            failed_phases.append("phase 1 (XBRL + normalization)")

        # (Former phase 1b — SEC snapshot sweep — removed by #2008.
        # The per-quarter TTM rows are the ``financial_periods_ttm_history`` view over the
        # normalized financial_periods rows phase 1's normalize step writes (#541); the
        # second daily companyfacts sweep it replaced is gone with it.)

        # --- Phase 2: coverage audit + eligibility-gated backfill --------
        outcomes: dict[BackfillOutcome, int] = {o: 0 for o in BackfillOutcome}
        eligible_count = 0
        with connect_job() as conn:
            pre_audit = audit_all_instruments(conn)

            eligible_rows = conn.execute(
                """
                SELECT c.instrument_id, ei.identifier_value AS cik
                FROM coverage c
                JOIN external_identifiers ei
                    ON ei.instrument_id = c.instrument_id
                   AND ei.provider = 'sec'
                   AND ei.identifier_type = 'cik'
                   AND ei.is_primary = TRUE
                WHERE c.filings_status IN ('insufficient', 'unknown', 'structurally_young')
                """
            ).fetchall()
            conn.commit()
            eligible_count = len(eligible_rows)

            with SecFilingsProvider(user_agent=settings.sec_user_agent) as provider:
                for row in eligible_rows:
                    iid, cik = int(row[0]), str(row[1])
                    try:
                        result = backfill_filings(conn, provider, cik, iid)
                    except Exception:
                        logger.exception(
                            "fundamentals_sync: backfill raised for instrument_id=%d",
                            iid,
                        )
                        try:
                            conn.rollback()
                        except Exception:
                            logger.exception(
                                "fundamentals_sync: rollback failed after "
                                "instrument_id=%d — later instruments may fail",
                                iid,
                            )
                        continue
                    outcomes[result.outcome] += 1

        non_skipped_backfill_writes = sum(
            outcomes[o]
            for o in (
                BackfillOutcome.COMPLETE_OK,
                BackfillOutcome.COMPLETE_FPI,
                BackfillOutcome.STILL_INSUFFICIENT_STRUCTURALLY_YOUNG,
                BackfillOutcome.STILL_INSUFFICIENT_EXHAUSTED,
                BackfillOutcome.STILL_INSUFFICIENT_HTTP_ERROR,
                BackfillOutcome.STILL_INSUFFICIENT_PARSE_ERROR,
            )
        )
        audit_rows = pre_audit.total_updated + non_skipped_backfill_writes
        logger.info(
            "fundamentals_sync phase 2 (audit) complete: "
            "pre_analysable=%d eligible=%d "
            "complete_ok=%d complete_fpi=%d structurally_young=%d "
            "exhausted=%d http_err=%d parse_err=%d "
            "skipped_cap=%d skipped_backoff=%d null_anomalies=%d",
            pre_audit.analysable,
            eligible_count,
            outcomes[BackfillOutcome.COMPLETE_OK],
            outcomes[BackfillOutcome.COMPLETE_FPI],
            outcomes[BackfillOutcome.STILL_INSUFFICIENT_STRUCTURALLY_YOUNG],
            outcomes[BackfillOutcome.STILL_INSUFFICIENT_EXHAUSTED],
            outcomes[BackfillOutcome.STILL_INSUFFICIENT_HTTP_ERROR],
            outcomes[BackfillOutcome.STILL_INSUFFICIENT_PARSE_ERROR],
            outcomes[BackfillOutcome.SKIPPED_ATTEMPTS_CAP],
            outcomes[BackfillOutcome.SKIPPED_BACKOFF_WINDOW],
            pre_audit.null_anomalies,
        )

        # --- Phase 3: coverage tier review -------------------------------
        # Isolate phase 3 failures from phase 2 success: if review_coverage
        # raises, log and continue so the committed audit+backfill writes
        # from phase 2 still mark the job as succeeded. Mirrors the
        # "try/except + return" semantics of the retired weekly_coverage_review.
        review_rows = 0
        try:
            with connect_job() as conn:
                review_result = review_coverage(conn)
            review_rows = len(review_result.promotions) + len(review_result.demotions)
            logger.info(
                "fundamentals_sync phase 3 (review) complete: promotions=%d demotions=%d blocked=%d unchanged=%d",
                len(review_result.promotions),
                len(review_result.demotions),
                len(review_result.blocked),
                review_result.unchanged,
            )
        except Exception:
            logger.error("fundamentals_sync phase 3 (review) failed", exc_info=True)
            failed_phases.append("phase 3 (review)")

        tracker.row_count = audit_rows + review_rows

        # Raise at the end so all phases ran first, but the outer
        # _tracked_job marks the job failed and the health surfaces
        # pick it up. Phases 0, 1, 3 are isolated by try/except; phase 2
        # (audit) propagates immediately so it never reaches here if it
        # failed.
        #
        # Each failing phase has already logged its own exc_info=True
        # traceback. The message below names the subsystems so alerting
        # rules can distinguish SEC-upstream outages (phases 0/1) from
        # coverage-review logic failures (phase 3); operators grep the
        # logs by phase name to find the captured traceback.
        if failed_phases:
            raise RuntimeError(
                "fundamentals_sync completed with phase failures: "
                + "; ".join(failed_phases)
                + " (individual tracebacks logged at ERROR level; "
                + "grep logs for 'fundamentals_sync phase <N>')"
            )


def fx_rates_refresh() -> None:
    """Refresh live FX rates from Frankfurter (ECB reference rates).

    Per the visibility-driven live-prices spec
    (docs/proposals/etl/visibility-driven-live-prices.md — moved from
    docs/superpowers/specs/, see docs/_archive/path-migration-map.md):

    - Cadence cut from hourly to once daily at 17:00 CET. ECB
      publishes reference rates once per working day ~16:00 CET, so
      hourly polling was burning >95% as 304 Not Modified hits.
      Daily matches the actual publish cadence.
    - Phase 2 (eToro batch quotes) **dropped**. The WS live-tick
      pipeline (#274) writes to the ``quotes`` table directly for
      every instrument an SSE stream subscribes to, making the
      batch-quote path redundant for visibility-driven workflows.

      ⚠ That last clause was load-bearing and only half true (#2271).
      It holds for the browser and fails for everything else: scoring,
      portfolio, execution_guard, position_monitor, valuation,
      transaction_cost and coverage all read ``quotes`` with no browser
      involved, and the WS writes nothing for them because it only
      subscribes to what is on screen. Dropping phase 2 therefore left
      the table with NO scheduled writer for ~3 months. Restored as the
      dedicated ``quotes_refresh`` job (hourly @ :23) rather than
      re-added here — the FX cadence cut in #502 was correct and daily
      is the right cadence for ECB rates, but wrong for marks.

    Conditional ETag (#275): sends If-None-Match against the last
    persisted ETag. A 304 is a no-op upsert.

    The lifespan also runs an inline "bootstrap" call (see
    ``app.main._bootstrap_fx_rates``) when the ``live_fx_rates``
    table is empty at boot, so a fresh DB has rates available
    before the first request lands without waiting for the
    daily cron.
    """
    from app.providers.implementations.frankfurter import fetch_latest_rates_conditional
    from app.services.fx import upsert_live_fx_rate
    from app.services.runtime_config import SUPPORTED_CURRENCIES

    FX_SOURCE = "frankfurter.latest"
    FX_WATERMARK_KEY = "global"

    with _tracked_job(JOB_FX_RATES_REFRESH) as tracker:
        fx_rows_written = 0

        # --- Phase 1: Frankfurter ECB rates (conditional GET) ---
        # Fetch USD → every other supported currency.
        targets = sorted(c for c in SUPPORTED_CURRENCIES if c != "USD")
        try:
            with connect_job() as conn:
                prior = get_watermark(conn, FX_SOURCE, FX_WATERMARK_KEY)
                if_none_match = prior.watermark if (prior and prior.watermark) else None

            result = fetch_latest_rates_conditional("USD", targets, if_none_match=if_none_match)

            if result is None:
                # 304 — ECB hasn't published a new rate since last fetch.
                logger.info("fx_rates_refresh: Frankfurter 304 Not Modified, skipping upsert")
            else:
                # Use the ECB publication date for quoted_at so freshness
                # checks reflect when the rate was actually set, not when
                # we fetched it (matters on weekends/holidays).
                if result.ecb_date is not None:
                    ecb_quoted_at = datetime.fromisoformat(result.ecb_date).replace(tzinfo=UTC)
                else:
                    ecb_quoted_at = datetime.now(UTC)
                with connect_job() as conn:
                    # Upsert + watermark advance inside one transaction so
                    # a crash between them can't leave the watermark ahead
                    # of the data (next run would skip unfinished work).
                    with conn.transaction():
                        for (from_ccy, to_ccy), rate in result.rates.items():
                            upsert_live_fx_rate(
                                conn,
                                from_currency=from_ccy,
                                to_currency=to_ccy,
                                rate=rate,
                                quoted_at=ecb_quoted_at,
                            )
                            fx_rows_written += 1
                        # Always advance the watermark on 200 — prefer ETag
                        # (what Frankfurter's server actually validates),
                        # fall back to the ecb_date when ETag is absent
                        # (content-based fingerprint: next run comparing
                        # result.ecb_date against prior.watermark still
                        # detects "same publication"). An empty string is
                        # the last-ditch sentinel meaning "no validator
                        # available" — next run's truthy check skips
                        # If-None-Match altogether.
                        set_watermark(
                            conn,
                            source=FX_SOURCE,
                            key=FX_WATERMARK_KEY,
                            watermark=result.etag or result.ecb_date or "",
                        )
                logger.info(
                    "fx_rates_refresh: Frankfurter ECB rates written: %d pairs (date=%s, etag=%s)",
                    fx_rows_written,
                    result.ecb_date,
                    result.etag,
                )
        except Exception:
            logger.warning("fx_rates_refresh: Frankfurter fetch failed", exc_info=True)

        tracker.row_count = fx_rows_written

    logger.info("fx_rates_refresh complete: fx_pairs=%d", fx_rows_written)


def portfolio_eod_snapshot_job() -> None:
    """Persist the portfolio's end-of-day equity for the latest closed session.

    Forward-only capture (#1594 PR-A): records positions × EOD close + cash in
    display currency, stamped to ``MAX(price_daily.price_date)`` (data-anchored,
    idempotent). Ensures dated FX (``fx_rates_daily``) exists up to that date
    first — bulk on first run, gap-fill thereafter. ON CONFLICT overwrites a
    same-day re-run. Own ``db_eod_snapshot`` lane (write-disjoint).
    """
    from app.services.portfolio_eod import compute_and_store_eod_snapshot

    with _tracked_job(JOB_PORTFOLIO_EOD_SNAPSHOT) as tracker:
        with connect_job() as conn:
            equity = compute_and_store_eod_snapshot(conn)
        tracker.row_count = equity.positions_priced


def account_reconciliation_check_job() -> None:
    """Store a per-day official/local reconciliation verdict (#2844 clause 3).

    The countdown clause needs five consecutive reconciled days, and before this job the
    verdict was computed on page load and discarded -- there was no record to count.

    ⚠ It judges every UNDECIDED day in the window, not just the latest. The latest broker
    day is precisely the one that cannot be decided: the local comparand is stamped
    ``MAX(price_daily.price_date)`` and lands 0-3 days late.
    """
    from app.services.account_reconciliation_ledger import run_reconciliation_check

    with _tracked_job(JOB_ACCOUNT_RECONCILIATION_CHECK) as tracker:
        # ⚠ autocommit=True is REQUIRED, not stylistic. The body reads the candidate list
        # on this same connection before its per-day `with conn.transaction()` blocks;
        # under autocommit=False that read opens an implicit transaction and every block
        # below silently degrades to a SAVEPOINT, so one failure late in the run would
        # discard the verdicts already written. Prevention log: "a single pre-loop commit
        # is NOT sufficient when the loop body itself reads on the same connection".
        with connect_job(autocommit=True) as conn:
            tracker.row_count = run_reconciliation_check(conn)


def fx_history_backfill_job() -> None:
    """Operator re-run of the full Frankfurter historical FX backfill (#1594).

    Manual-trigger-only (triangle). Fetches USD→{GBP,EUR} from the earliest
    ledger activity → today into ``fx_rates_daily``. Idempotent
    (``ON CONFLICT DO NOTHING``; ECB rates immutable per date). The scheduled
    eod-snapshot job already self-backfills on first run — this is the explicit
    re-fetch path (e.g. after older trades are backfilled).
    """
    from app.services.fx_history import ensure_fx_history

    with _tracked_job(JOB_FX_HISTORY_BACKFILL) as tracker:
        with connect_job() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT CURRENT_DATE")
                row = cur.fetchone()
            # SELECT without FROM always yields one row in Postgres; the
            # guard keeps a driver anomaly from raising on a live path.
            today = row[0] if row else date.today()
            written = ensure_fx_history(conn, until=today)
            conn.commit()
        tracker.row_count = written


def risk_metrics_refresh() -> None:
    """Recompute + persist per-instrument risk metrics from price history (#591).

    DB-only producer (no external I/O): reads ``price_daily`` (+ benchmark
    candles), computes the windowed risk-metric set (CAGR, vol, drawdown,
    Calmar, beta, …), and write-throughs to the risk-metrics store.
    Orchestrator-driven via the ``risk_metrics`` DAG layer (weekly cadence,
    depends on ``candles``) and operator-triggerable via the
    ``risk_metrics`` manual lane. Mirrors ``portfolio_eod_snapshot_job``'s
    ``_tracked_job`` + own-connection + ``tracker.row_count`` shape.
    """
    from app.services.risk_metrics import compute_and_store_risk_metrics

    with _tracked_job(JOB_RISK_METRICS_REFRESH) as tracker:
        with connect_job() as conn:
            tracker.row_count = compute_and_store_risk_metrics(conn)


def fair_value_band_refresh() -> None:
    """Recompute + persist the deterministic fair-value band for the full
    universe (#2009).

    DB-only producer (no external I/O): resolves the single price-anchored
    as-of date, materializes the SIC cohort percentiles (pass-1), then
    per-instrument synthesises + write-throughs the two-layer
    ``fair_value_band_observations`` / ``fair_value_band_current`` band.
    Orchestrator-driven via the ``fair_value_band`` DAG layer (24h cadence,
    depends on candles + fundamentals) and operator-triggerable via the
    ``fair_value_band`` manual lane. Mirrors ``risk_metrics_refresh``'s
    ``_tracked_job`` + own-connection + ``tracker.row_count`` shape.

    ``row_count`` counts every persisted row (real bands + statused-absent
    rows, #1632) so a universe that computes only absence rows still reports
    SUCCESS (work done), not NO_WORK.
    """
    from app.services.fair_value_band import refresh_fair_value_band_batch

    with _tracked_job(JOB_FAIR_VALUE_BAND_REFRESH) as tracker:
        with connect_job() as conn:
            result = refresh_fair_value_band_batch(conn, instrument_ids=None)
            tracker.row_count = result["written"] + result["statused"]


def price_quarantine_refresh() -> None:
    """Recompute + persist bar/transition quarantine verdicts (#2261).

    DB-only producer (no external I/O): reads ``price_daily``, runs the pure
    rule set in ``app.services.price_quarantine`` over each instrument's series,
    and replaces the derived verdicts in ``price_bar_quarantine`` /
    ``price_transition_quarantine`` / ``price_series_break``. Orchestrator-driven
    via the ``price_quarantine`` DAG layer (24h cadence, depends on candles) and
    operator-triggerable via the ``price_quarantine`` manual lane. Mirrors
    ``risk_metrics_refresh``'s ``_tracked_job`` + own-connection +
    ``tracker.row_count`` shape.

    ``row_count`` counts INSTRUMENTS evaluated, not rows written. The verdict
    tables are sparse by design (492 bar rows on a 3.2M-bar corpus), so a
    row-count would report a near-zero number for a completely successful run
    and read as NO_WORK.
    """
    from app.services.price_quarantine_store import refresh_price_quarantine

    with _tracked_job(JOB_PRICE_QUARANTINE_REFRESH) as tracker:
        with connect_job() as conn:
            tracker.row_count = refresh_price_quarantine(conn).instruments


def research_price_quarantine_refresh() -> None:
    """Re-evaluate the research corpus when it is off its declared policy (#3040).

    DB-only producer (no external I/O): reads ``research_price_daily``, runs the
    same pure rule set as ``price_quarantine_refresh``, and replaces the derived
    verdicts in ``research_bar_quarantine`` / ``research_transition_quarantine``
    / ``research_price_quarantine_coverage``. Orchestrator-driven via the
    ``research_price_quarantine`` DAG layer and operator-triggerable via the
    ``research_price_quarantine`` manual lane.

    ⚠ The service SKIPS a vendor already at the current
    ``(RULE_SET_VERSION, quarantine_as_of)``, so the steady state is two cheap
    queries rather than an eight-minute rewrite. That guard is inside the
    service and not in the layer's freshness predicate on purpose — a ``behind``
    scope bypasses ``is_fresh``, and a layer degrades on age alone, so a
    predicate-only guard would be skipped exactly when the job fires.

    ``row_count`` counts SERIES evaluated, and **0 is a success**: the archives
    are frozen, so "nothing to do" is the healthy state. It is not a row count
    for the same reason ``price_quarantine_refresh`` gives — the verdict tables
    are sparse (66,887 rows over 75.97M bars), so rows-written would read as
    NO_WORK on a completely successful run.

    ⚠ No transaction wrapper. ``run_quarantine`` commits per series, so this
    publishes incrementally and an interruption leaves a partially re-evaluated
    vendor — safe under the fail-closed reader, but the reason the gate before a
    signal scan is the coverage reconciliation rather than a counter (#3028).
    """
    from app.services.research_corpus_ingest import refresh_research_quarantine

    with _tracked_job(JOB_RESEARCH_PRICE_QUARANTINE_REFRESH) as tracker:
        with connect_job() as conn:
            result = refresh_research_quarantine(conn)
            tracker.row_count = result.series_evaluated


def strategy_signal_scan() -> None:
    """Write one day of the shadow track record (#2394 §3.1).

    DB-only (no external I/O): reads ``price_daily`` through the fail-closed
    masked loader, runs every ``STRATEGY_MANIFEST`` entry over the validated
    universe, and writes ``strategy_signals`` one bar behind the corpus frontier.

    ⚠⚠ ``autocommit=True`` IS LOAD-BEARING, NOT TIDINESS. ``run_signal_scan``
    commits per ``(strategy_id, frontier)`` via ``conn.transaction()``, and on a
    non-autocommit connection the reads it does first open an implicit
    transaction — which turns every one of those into a SAVEPOINT and collapses
    the per-strategy boundary into a single batch (prevention log: *"psycopg3
    savepoint ≠ commit"*). The service refuses a non-autocommit connection
    rather than trusting this call site.

    ⚠ ``row_count`` is signals WRITTEN, and zero is a legitimate success: a
    holiday leaves the frontier unmoved and a same-day re-run is a watermark
    no-op. The status to read is in the logged report, not in the row count.
    """
    from app.services.strategy_signal_scan import run_signal_scan

    with _tracked_job(JOB_STRATEGY_SIGNAL_SCAN) as tracker:
        with connect_job(autocommit=True) as conn:
            report = run_signal_scan(conn)
            tracker.row_count = report.rows_written
            # #2845 — say how many of the manifest actually ran. A row count alone
            # cannot distinguish "ten strategies, quiet day" from "eight retired",
            # and after the retirement that difference is most of the number.
            retired = sum(1 for result in report.per_strategy if result.status == "refused_retired")
            tracker.note = (
                f"status={report.status} rows={report.rows_written} "
                f"evaluated={len(report.per_strategy) - retired}/{len(report.per_strategy)} retired={retired}"
            )
            failed = sorted(result.strategy_id for result in report.per_strategy if result.status == "failed")
        # ⚠ INSIDE the tracker, so a per-strategy failure fails the JOB — while
        # every healthy strategy's batch stays committed, which is the isolation
        # §8 asks for made visible rather than swallowed. Raised outside it, the
        # run would be recorded green with a strategy silently dark.
        if failed:
            raise RuntimeError(f"strategy_signal_scan: {len(failed)} strategy(ies) failed: {failed}")


def strategy_outcome_resolution() -> None:
    """Resolve mature forward brackets without persisting immature windows."""
    from app.services.strategy_forecast_assessment import run_forecast_assessments
    from app.services.strategy_forecast_outcome_resolution import run_forecast_outcome_resolution
    from app.services.strategy_outcome_resolution import run_outcome_resolution

    with _tracked_job(JOB_STRATEGY_OUTCOME_RESOLUTION) as tracker:
        with connect_job(autocommit=True) as conn:
            report = run_outcome_resolution(conn)
            forecast_report = run_forecast_outcome_resolution(conn)
            assessment_report = run_forecast_assessments(conn)
        tracker.row_count = report.written + forecast_report.written + assessment_report.evidence_rows_written
        tracker.note = (
            f"selected={report.selected} written={report.written} "
            f"immature={report.immature} ambiguous={report.ambiguous}; "
            f"forecasts_selected={forecast_report.selected} "
            f"forecasts_written={forecast_report.written} "
            f"forecasts_immature={forecast_report.immature} "
            f"forecasts_ambiguous={forecast_report.ambiguous}; "
            f"assessment_policy={assessment_report.policy_id or 'missing'} "
            f"assessment_scopes={assessment_report.scopes_selected} "
            f"assessment_passed={assessment_report.passed_scopes}"
        )


def strategy_observation_retention() -> None:
    """Drop only complete expired #2448 observation partitions."""
    from datetime import UTC, datetime

    from app.services.strategy_observation_storage import drop_expired_partitions
    from app.services.strategy_quote_observation import retire_quote_observations

    with _tracked_job(JOB_STRATEGY_OBSERVATION_RETENTION) as tracker:
        with connect_job() as conn:
            as_of = datetime.now(tz=UTC)
            plan = drop_expired_partitions(conn, as_of=as_of, dry_run=False)
            quote_rows = retire_quote_observations(conn, as_of=as_of, dry_run=False)
            tracker.row_count = len(plan.partitions) + plan.intraday_gap_rows + quote_rows
        logger.info(
            "strategy_observation_retention: dropped %d signal + %d intraday partitions + %d gap rows + %d quote rows",
            len(plan.signal_partitions),
            len(plan.intraday_partitions),
            plan.intraday_gap_rows,
            quote_rows,
        )


def strategy_intraday_harvest() -> None:
    """Collect bounded completed bars and prospective eToro quote evidence."""
    from app.services.strategy_intraday_harvest import run_intraday_harvest
    from app.services.strategy_quote_observation import capture_active_universe_quotes

    creds = _load_etoro_credentials(JOB_STRATEGY_INTRADAY_HARVEST)
    if creds is None:
        _record_prereq_skip(JOB_STRATEGY_INTRADAY_HARVEST, "etoro credentials missing")
        return
    api_key, user_key = creds
    with _tracked_job(JOB_STRATEGY_INTRADAY_HARVEST) as tracker:
        with (
            EtoroMarketDataProvider(api_key=api_key, user_key=user_key, env=settings.etoro_env) as provider,
            # Each instrument is an independent durable unit: a bad/unsupported
            # member must not roll back bars already collected for its peers.
            connect_job(autocommit=True) as conn,
        ):
            observed_at = datetime.now(tz=UTC)
            report = run_intraday_harvest(conn, provider, observed_at=observed_at)
            quote_report = capture_active_universe_quotes(conn, provider)
        tracker.row_count = report.written + quote_report.rows_written
        tracker.note = (
            f"universe={report.universe_version} selected={report.selected} fetched={report.fetched} "
            f"completed_rth={report.completed_rth} written={report.written} "
            f"compared={report.compared} diverged={report.diverged} "
            f"gaps={report.gaps_recorded} quote_expected={quote_report.expected} "
            f"quote_observed={quote_report.observed} quote_missing={quote_report.missing} "
            f"quote_invalid={quote_report.invalid} quote_written={quote_report.rows_written} "
            f"failures={len(report.failures) + len(quote_report.failures)}"
        )
        if report.failures or quote_report.failures:
            detail = "; ".join(
                [f"{failure.timeframe}/{failure.symbol}: {failure.reason}" for failure in report.failures]
                + [f"quote/{failure.symbol}: {failure.reason}" for failure in quote_report.failures]
            )
            raise RuntimeError(
                "strategy_intraday_harvest: "
                f"{len(report.failures) + len(quote_report.failures)} member(s) failed: {detail}"
            )


def _refresh_strategy_halt_feed() -> HaltSnapshot:
    """Fetch without a DB connection, then atomically store the snapshot."""
    import httpx

    from app.services.strategy_halts import fetch_halt_snapshot, store_halt_snapshot

    with httpx.Client(follow_redirects=True) as client:
        snapshot = fetch_halt_snapshot(client)
    fetched_at = datetime.now(tz=UTC)
    with connect_job() as conn, conn.transaction():
        store_halt_snapshot(conn, snapshot=snapshot, fetched_at=fetched_at)
    return snapshot


def strategy_halt_feed_refresh() -> None:
    """Refresh the bounded Nasdaq halt safety observation."""
    with _tracked_job(JOB_STRATEGY_HALT_FEED_REFRESH) as tracker:
        snapshot = _refresh_strategy_halt_feed()
        tracker.row_count = len(snapshot.halts)
        tracker.note = f"source_pub_at={snapshot.source_pub_at.isoformat()} items={len(snapshot.halts)}"


def cboe_vix_refresh() -> None:
    """Refresh the bounded primary-source VIX regime series (#2574)."""
    import httpx

    from app.services.cboe_vix import refresh_cboe_vix

    with _tracked_job(JOB_CBOE_VIX_REFRESH) as tracker:
        with (
            httpx.Client(timeout=20.0, follow_redirects=True) as client,
            connect_job(autocommit=True) as conn,
        ):
            report = refresh_cboe_vix(conn, client=client)
        tracker.row_count = report.retained_bars
        tracker.note = (
            f"status={report.status} retained={report.retained_bars} "
            f"range={report.first_bar or '-'}..{report.last_bar or '-'}"
        )


def _reference_data_refresh(dataset_keys: tuple[str, ...]) -> tuple[ReferenceRefreshReport, ...]:
    """Fetch one bounded #2912 source group through its shared service path."""
    import httpx

    from app.services.reference_data import refresh_reference_group

    with (
        httpx.Client(timeout=30.0, follow_redirects=True) as client,
        connect_job(autocommit=True) as conn,
    ):
        return refresh_reference_group(conn, client=client, dataset_keys=dataset_keys)


def _record_reference_reports(tracker: _JobTracker, reports: tuple[ReferenceRefreshReport, ...]) -> None:
    """Attach the bounded source receipts to the owning job run."""
    tracker.row_count = sum(report.row_count for report in reports if report.status == "accepted")
    tracker.note = "; ".join(
        f"{report.dataset_key}={report.status}:{report.row_count}:{report.response_sha256[:12]}" for report in reports
    )


def french_reference_refresh() -> None:
    """Refresh official Kenneth French monthly factors (#2912)."""
    from app.services.reference_data import FRENCH_DATASET_KEYS

    with _tracked_job(JOB_FRENCH_REFERENCE_REFRESH) as tracker:
        _record_reference_reports(tracker, _reference_data_refresh(FRENCH_DATASET_KEYS))


def aqr_reference_refresh() -> None:
    """Refresh official AQR VME monthly factors (#2912)."""
    from app.services.reference_data import AQR_DATASET_KEYS

    with _tracked_job(JOB_AQR_REFERENCE_REFRESH) as tracker:
        _record_reference_reports(tracker, _reference_data_refresh(AQR_DATASET_KEYS))


def fred_reference_refresh() -> None:
    """Refresh official FRED macro references (#2912) and the Fed EBP release archive (#3622)."""
    from app.services.reference_data import FRED_DATASET_KEYS

    with _tracked_job(JOB_FRED_REFERENCE_REFRESH) as tracker:
        reports = _reference_data_refresh(FRED_DATASET_KEYS)
        _record_reference_reports(tracker, reports)
        from app.services.macro_regime import MACRO_REGIME_DATASET_KEYS, record_current_macro_regime

        snapshot_ids = {
            report.dataset_key: report.snapshot_id
            for report in reports
            if report.dataset_key in MACRO_REGIME_DATASET_KEYS and isinstance(report.snapshot_id, int)
        }
        try:
            with connect_job(autocommit=True) as conn:
                regime = record_current_macro_regime(conn, snapshot_ids=snapshot_ids)
        except Exception as exc:  # noqa: BLE001 - derived signal must not discard accepted source snapshots.
            logger.exception("fred_reference_refresh: macro regime derivation failed")
            tracker.note = f"{tracker.note}; macro_regime=unavailable:{type(exc).__name__}"
        else:
            tracker.note = f"{tracker.note}; macro_regime={regime.value if regime is not None else 'unavailable'}"


def ibkr_borrow_archive() -> None:
    """Archive today's IBKR borrow file (#3622)."""
    from app.services.ibkr_borrow_archive import archive_borrow_file, fetch_borrow_file

    with _tracked_job(JOB_IBKR_BORROW_ARCHIVE) as tracker:
        # Download first: no DB connection is held across the FTP transfer (the dev cluster has no headroom).
        payload = fetch_borrow_file()
        with connect_job(autocommit=True) as conn:
            report = archive_borrow_file(conn, fetch=lambda: payload)
        tracker.row_count = report.row_count if report.status == "archived" else 0
        tracker.note = (
            f"status={report.status} snapshot={report.snapshot_id} rows={report.row_count} "
            f"as_of={report.provider_as_of.isoformat()} sha={report.response_sha256[:12]}"
        )


def market_cap_pit_rebuild() -> None:
    """Rebuild the point-in-time market cap steps (#3841; ``app/services/pit_market_cap_build.py``)."""
    from app.security.master_key import resolve_data_dir
    from app.services.pit_fundamentals import NEW_YORK
    from app.services.pit_market_cap_build import run_market_cap_pit_rebuild

    submissions_path = resolve_data_dir() / "sec" / "bulk" / "submissions.zip"
    if not submissions_path.exists():
        # The first-install drain purges the archive; sec_submissions_bulk_refresh (daily 08:00 UTC) restores it.
        _record_prereq_skip(JOB_MARKET_CAP_PIT_REBUILD, "submissions.zip absent until sec_submissions_bulk_refresh")
        return
    with _tracked_job(JOB_MARKET_CAP_PIT_REBUILD) as tracker:
        # Autocommit: the build lock is a session lock taken before the build's REPEATABLE READ snapshot opens.
        with connect_job(autocommit=True) as conn:
            report = run_market_cap_pit_rebuild(
                conn,
                submissions_path=submissions_path,
                build_date=datetime.now(NEW_YORK).date(),
            )
        tracker.row_count = report.steps
        tracker.note = f"build={report.build_id} instruments={report.instruments} steps={report.steps}"


def sec_acceptance_refill() -> None:
    """Write ``accepted_at`` from the EDGAR header (#3714; ``app/services/sec_acceptance_refill.py``)."""
    from app.providers.implementations.sec_header import fetch_header_acceptance
    from app.services.sec_acceptance_refill import run_sec_acceptance_refill

    with _tracked_job(JOB_SEC_ACCEPTANCE_REFILL) as tracker:
        # Autocommit: each row's check and accepted_at commit together in their own transaction.
        with connect_job(autocommit=True) as conn, SecFilingsProvider(user_agent=settings.sec_user_agent) as provider:
            report = run_sec_acceptance_refill(
                conn, lambda cik, accession: fetch_header_acceptance(provider, cik, accession)
            )
        tracker.row_count = report.final
        tracker.note = f"selected={report.selected} results={dict(report.results)}"
        if report.attempted and not report.final:
            raise RuntimeError(
                f"sec_acceptance_refill: no final header answer in {report.attempted} rows: {tracker.note}"
            )


def tax_fx_refresh() -> None:
    """Fetch and verify the Bank of England tax FX series (#3616 slice 3b)."""
    import httpx

    from app.services.tax_fx import run_tax_fx_refresh

    with _tracked_job(JOB_TAX_FX_REFRESH) as tracker:
        # A dedicated connection: the run holds its session advisory lock on it from start to end.
        with connect_job(autocommit=True) as conn, httpx.Client() as client:
            report = run_tax_fx_refresh(conn, client)
        tracker.row_count = report.inserted + report.revised
        tracker.note = (
            f"run={report.run_id} inserted={report.inserted} revised={report.revised} "
            f"awaiting={report.awaiting_confirmation} calendar_years={report.calendar_years_changed} "
            f"accepted_through={report.accepted_through}"
        )


def tax_broker_evidence_refresh() -> None:
    """Capture the broker's order lookups, publish a generation of tax evidence (#3616 slice 3c, Design 6-7), fetch
    the cover instances its tax characters read (slice 3d-3a, Design 1), observe its held funds (slice 3d-3c-1), apply
    the reviewed fund determinations to those observations (slice 3d-3c-2), then match the effective generation (slice
    3d-2, Design 10).

    Each later step runs even when an earlier one failed: matching then runs on what is stored, matching the
    still-effective earlier generation if no run exists for its key. The job fails if any step was refused, failed a
    cover or raised, with every outcome in the message.
    """
    from app.providers.implementations.etoro_broker import EtoroBrokerProvider
    from app.services.tax_broker_evidence import run_tax_broker_evidence

    creds = _load_etoro_credentials(JOB_TAX_BROKER_EVIDENCE_REFRESH)
    if creds is None:
        _record_prereq_skip(JOB_TAX_BROKER_EVIDENCE_REFRESH, "etoro credentials missing")
        return
    api_key, user_key = creds
    with _tracked_job(JOB_TAX_BROKER_EVIDENCE_REFRESH) as tracker:
        evidence_failure: str | None = None
        evidence_note: str
        try:
            # One autocommit connection: the run holds its session advisory lock on it, and each lookup commits as
            # it lands. Lookups are informational reads on the D_order_info quota lane.
            with (
                connect_job(autocommit=True) as conn,
                EtoroBrokerProvider(api_key=api_key, user_key=user_key, env=settings.etoro_env) as broker,
            ):
                report = run_tax_broker_evidence(conn, broker, settings.etoro_env)
        except Exception as exc:
            logger.error("tax_broker_evidence_refresh: evidence step failed", exc_info=True)
            evidence_failure = evidence_note = f"evidence raised {type(exc).__name__}: {exc}"
        else:
            capture = report.capture
            captured = (
                f" attempted={capture.attempted} deferred={capture.deferred} stopped_by={capture.stopped_by} "
                f"outcomes={capture.outcomes}"
                if capture is not None
                else ""
            )
            if report.state == "skipped":
                evidence_note = f"evidence=skipped reason={report.reason}"
            elif report.state == "refused":
                evidence_failure = evidence_note = f"evidence run {report.run_id} refused: {report.reason}{captured}"
            else:
                tracker.row_count = report.counts.get("acquisitions", 0) + report.counts.get("disposals", 0)
                evidence_note = f"evidence=published run={report.run_id} counts={report.counts}{captured}"
        cover_failure, cover_note = _run_cover_refresh_step()
        fund_failure, fund_note, fund_observed_at = _run_fund_evidence_step()
        det_failure, det_note = _run_fund_determination_step(fund_observed_at, tracker.run_id or None)
        matching_failure, matching_note = _run_tax_matching_step()
        notes = f"{evidence_note}; {cover_note}; {fund_note}; {det_note}; {matching_note}"
        tracker.note = notes
        if any(f is not None for f in (evidence_failure, cover_failure, fund_failure, det_failure, matching_failure)):
            raise RuntimeError(f"tax_broker_evidence_refresh failed: {notes}")


def _run_cover_refresh_step() -> tuple[str | None, str]:
    """Fetch the cover instances the effective generation's characters read (#3616 slice 3d-3a, Design 1), on a
    fresh autocommit connection: (failure or None, note). A failed cover or an exception is a failure."""
    from app.services.tax_matching import refresh_cover_instances

    try:
        with connect_job(autocommit=True) as conn:
            report = refresh_cover_instances(conn)
    except Exception as exc:
        logger.error("tax cover refresh failed", exc_info=True)
        note = f"covers raised {type(exc).__name__}: {exc}"
        return note, note
    note = (
        f"covers selected={report.selected} already_stored={report.already_stored} stored={report.stored} "
        f"no_instance_url={report.no_instance_url} failures={list(report.failures)}"
    )
    return (note if report.failures else None), note


def _run_fund_evidence_step() -> tuple[str | None, str, datetime | None]:
    """Capture the held funds' public evidence and record their observations (#3616 slice 3d-3c-1, Design 4), on a
    fresh autocommit connection: (failure or None, note, the ``observed_at`` it wrote or None). Any recorded failure
    or an exception is a failure, and a failed step hands no ``observed_at`` on (slice 3d-3c-2 Design 2); stored
    evidence is never rolled back, and matching still runs."""
    from collections import Counter

    from app.services.tax_fund_refresh import refresh_fund_evidence

    try:
        with connect_job(autocommit=True) as conn:
            report = refresh_fund_evidence(conn)
    except Exception as exc:
        logger.error("tax fund evidence refresh failed", exc_info=True)
        note = f"funds raised {type(exc).__name__}: {exc}"
        return note, note, None
    note = (
        f"funds={report.funds} stored={dict(report.stored)} assessed={report.assessed} searched={report.searched} "
        f"observations={dict(Counter(f'{o}/{so}' if so else o for _s, o, so in report.observations))} "
        f"failures={list(report.failures)}"
    )
    if report.failures:
        return note, note, None
    return None, note, report.observed_at


def _run_fund_determination_step(fund_observed_at: datetime | None, job_run_id: int | None) -> tuple[str | None, str]:
    """Apply the reviewed fund determinations to the fund observations at ``fund_observed_at`` (#3616 slice 3d-3c-2,
    Design 2), on a fresh autocommit connection: (failure or None, note). A fetch failure, a failed run or an
    exception is a failure; matching still runs."""
    from collections import Counter

    from app.services.tax_fund_determination_refresh import refresh_fund_determinations

    try:
        with connect_job(autocommit=True) as conn:
            report = refresh_fund_determinations(conn, fund_observed_at, job_run_id=job_run_id)
    except Exception as exc:
        logger.error("tax fund determinations failed", exc_info=True)
        note = f"determinations raised {type(exc).__name__}: {exc}"
        return note, note
    note = (
        f"determinations run={report.run_id} loaded={list(report.loaded)} stored={dict(report.stored)} "
        f"discovered={report.discovered} observations={dict(Counter(o for _s, o, _r in report.observations))} "
        f"failures={list(report.failures)}"
    )
    return (note if report.failures else None), note


def _run_tax_matching_step() -> tuple[str | None, str]:
    """One matching run on a fresh autocommit connection: (failure or None, note). A refusal or exception is a
    failure; ``published``, ``already_published`` and ``no_generation`` are not."""
    from app.services.tax_matching import run_tax_matching

    try:
        with connect_job(autocommit=True) as conn:
            report = run_tax_matching(conn)
    except Exception as exc:
        logger.error("tax matching failed", exc_info=True)
        note = f"matching raised {type(exc).__name__}: {exc}"
        return note, note
    note = (
        f"matching={report.outcome} run={report.matching_run_id} evidence_run={report.evidence_run_id} "
        f"reason={report.reason} counts={dict(report.counts)}"
    )
    return (note if report.outcome == "refused" else None), note


def etoro_dividend_calendar_capture() -> None:
    """Capture eToro's public dividend calendar page (#3740 slice F)."""
    from app.services.etoro_dividend_calendar_capture import fetch_dividend_calendar, store_capture

    with _tracked_job(JOB_ETORO_DIVIDEND_CALENDAR_CAPTURE) as tracker:
        # Fetch first: no DB connection is held across the HTTP request (the dev cluster has no headroom).
        response = fetch_dividend_calendar()
        with connect_job(autocommit=True) as conn:
            # A refused or empty page raises here after its row commits. ``_tracked_job`` records only
            # ``error_msg`` on failure (never ``note``), and that message names the capture id, status and
            # calendar-row count, so the failed run still points at its stored evidence.
            report = store_capture(conn, response)
        tracker.row_count = 1
        tracker.note = (
            f"capture={report.capture_id} status={report.http_status} rows={report.ex_date_marker_count} "
            f"bytes={report.payload_bytes} sha={report.response_sha256[:12]}"
        )


def factor_library_reference_refresh() -> None:
    """Refresh the global-q, JKP and OSAP published factor libraries (#3623)."""
    from app.services.reference_data import FACTOR_LIBRARY_DATASET_KEYS

    with _tracked_job(JOB_FACTOR_LIBRARY_REFERENCE_REFRESH) as tracker:
        _record_reference_reports(tracker, _reference_data_refresh(FACTOR_LIBRARY_DATASET_KEYS))


def strategy_paper_cycle() -> None:
    """Run the bounded demo strategy lifecycle; never select live credentials."""
    from app.providers.implementations.etoro_broker import EtoroBrokerProvider
    from app.services.strategy_halts import HaltFeedError
    from app.services.strategy_paper_runtime import run_strategy_paper_cycle

    if settings.etoro_env != "demo":
        _record_prereq_skip(JOB_STRATEGY_PAPER_CYCLE, "strategy paper lifecycle requires demo environment")
        return
    creds = _load_etoro_credentials(JOB_STRATEGY_PAPER_CYCLE)
    if creds is None:
        _record_prereq_skip(JOB_STRATEGY_PAPER_CYCLE, "etoro credentials missing")
        return
    api_key, user_key = creds
    with _tracked_job(JOB_STRATEGY_PAPER_CYCLE) as tracker:
        # Refresh immediately before any entry evaluation. The independent
        # scheduled poll keeps monitoring alive when automation is disabled;
        # this second fail-closed read prevents same-tick job ordering or a
        # tight policy age from making the execution cycle use stale state.
        # ⚠ #3546: a failed refresh withholds ENTRIES only. Reconciliation,
        # de-risking and the AI-trial halts below reduce risk, and the halt feed
        # gates new risk alone -- `manage_owned_position` is not blocked even by
        # the kill switch. Aborting the whole cycle on a feed outage turned an
        # entry input into an exit outage.
        # The note names the failure: an outage and a regressed publication (a
        # data-integrity verdict) withhold entries alike but are different events.
        halt_failure: str | None = None
        try:
            halt_snapshot: HaltSnapshot | None = _refresh_strategy_halt_feed()
        except Exception as exc:
            logger.exception("strategy_paper_cycle: halt feed refresh failed; entries withheld this cycle")
            halt_snapshot = None
            halt_failure = str(exc) if isinstance(exc, HaltFeedError) else type(exc).__name__
        # #3546 gap B: the AI-trial pair events and loss halts run on their OWN connection,
        # after the cycle whatever it did. The cycle contains its per-item failures; one that
        # still escapes (or a connection it broke) must not also skip the halts. Its
        # exception is re-raised afterwards, so the run is still recorded as failed.
        cycle_failure: BaseException | None = None
        result = None
        # The try spans the provider context too: its construction or teardown failing must
        # not skip the halts either (Codex ckpt-2).
        try:
            with (
                contextlib.ExitStack() as stack,
                EtoroBrokerProvider(api_key=api_key, user_key=user_key, env="demo") as broker,
                connect_job() as conn,
            ):
                # #3611: the quote fetched just before each close, for transaction-cost analysis. Evidence only:
                # a provider that cannot be built costs the evidence, never the cycle.
                arrival_quote = None
                try:
                    market = stack.enter_context(
                        EtoroMarketDataProvider(api_key=api_key, user_key=user_key, env="demo")
                    )
                    arrival_quote = market.get_quote
                except Exception:
                    logger.warning("strategy_paper_cycle: no arrival-quote source; exits record no TCA", exc_info=True)
                result = run_strategy_paper_cycle(
                    conn, broker=broker, entries=halt_snapshot is not None, arrival_quote=arrival_quote
                )
        except Exception as exc:
            logger.exception("strategy_paper_cycle: cycle failed; AI-trial halts still run")
            cycle_failure = exc
        # Both helpers contain their own failures; this catches the connection itself, which
        # would otherwise replace the cycle's exception with its own. Recorded as `error`.
        pair_events: int | None = None
        trial_halts: str | None = None
        try:
            with connect_job() as conn:
                pair_events = _record_trial_pair_lifecycle(conn)
                trial_halts = _enforce_trial_halts(conn)
        except Exception:
            logger.exception("strategy_paper_cycle: AI-trial halt connection failed")
        if cycle_failure is not None:
            raise cycle_failure
        if result is None:
            raise RuntimeError("strategy paper cycle returned no result")
        tracker.row_count = result.reconciled_orders + result.managed_positions + result.evaluated_signals
        halt_note = (
            f"error ({halt_failure}; entries withheld)"
            if halt_snapshot is None
            else halt_snapshot.source_pub_at.isoformat()
        )
        management = ",".join(f"{state}:{n}" for state, n in sorted(result.management.items())) or "none"
        tracker.note = (
            f"reconciled={result.reconciled_orders} managed={result.managed_positions} ({management}) "
            f"evaluated={result.evaluated_signals} "
            f"deferred={','.join(f'{code}:{n}' for code, n in sorted(result.deferred.items())) or 'none'} "
            f"active_blocks={'error' if result.active_health_blocks is None else result.active_health_blocks} "
            f"trial_pair_events={'error' if pair_events is None else pair_events} "
            f"trial_halts={'error' if trial_halts is None else trial_halts} "
            f"halt_source_pub_at={halt_note}"
        )
        errors = dict(result.errors)
        errors.update(
            {
                name: 1
                for name, failed in (
                    ("halt_feed_refresh", halt_snapshot is None),
                    ("trial_pair_lifecycle", pair_events is None),
                    ("trial_halts", trial_halts is None),
                )
                if failed
            }
        )
        if errors:
            tracker.progress = JobProgress(errors=errors)


def _record_trial_pair_lifecycle(conn: psycopg.Connection[Any]) -> int | None:
    """#3471: record the AI trial's pair events after a paper cycle; ``None`` if it failed.

    The events derive from the state the cycle just reconciled and managed (spec O11). A
    secondary step: the cycle's own work is committed first and survives a failure here, which
    is logged and returned as ``None`` so the run is degraded on the errors axis rather than
    failed (hiding the cycle's counts) or recorded clean (hiding the failure). The cycle can end
    inside its ranking read, and the writer needs an idle connection.
    """
    from app.services.ai_trial_pair_lifecycle import record_pair_lifecycle

    try:
        conn.commit()
        return record_pair_lifecycle(conn)
    except Exception:
        logger.exception("strategy_paper_cycle: AI-trial pair lifecycle failed; the cycle's work is committed")
        conn.rollback()
        return None


def _enforce_trial_halts(conn: psycopg.Connection[Any]) -> str | None:
    """#3471 §9: the loss halt and the harm stop, after the pair events they read; ``None`` if any
    check failed (degraded on the errors axis, as the lifecycle step above; a declaration that
    raised is logged by ``enforce_trial_halts`` and the others' halts are still committed).
    Returns ``checked=<n> halted=<states> unmeasured=<n>`` for the cycle's note."""
    from app.services.ai_trial_halts import enforce_trial_halts

    try:
        conn.commit()
        checks = enforce_trial_halts(conn)
        conn.commit()
    except Exception:
        logger.exception("strategy_paper_cycle: AI-trial halt check failed")
        conn.rollback()
        return None
    if any(check.failed for check in checks):
        return None
    halted = ",".join(f"{check.declaration_id}:{check.halted}" for check in checks if check.halted) or "none"
    return f"checked={len(checks)} halted={halted} unmeasured={sum(check.unmeasured for check in checks)}"


def ai_trial_decision_run() -> None:
    """The AI trial's after-close decision run (#3471 spec §3 steps 0-5).

    Informational broker reads only (the account-risk snapshot and intraday candles); the model
    call is the tool-less subprocess in ``ai_trial_invocation``. Nothing here submits an order.
    """
    from app.services.ai_trial_jobs import run_decision_job

    creds = _ai_trial_decision_creds(JOB_AI_TRIAL_DECISION_RUN)
    if creds is not None:
        with _tracked_job(JOB_AI_TRIAL_DECISION_RUN) as tracker:
            _ai_trial_decision(JOB_AI_TRIAL_DECISION_RUN, tracker, creds, run_decision_job)


def ai_trial_fund_decision_run() -> None:
    """fund-v1's decision run (#3515): v1's, under fund-v1's descriptor and start gate."""
    from app.services.ai_trial_jobs import run_fund_decision_job

    creds = _ai_trial_decision_creds(JOB_AI_TRIAL_FUND_DECISION_RUN)
    if creds is not None:
        with _tracked_job(JOB_AI_TRIAL_FUND_DECISION_RUN) as tracker:
            _ai_trial_decision(JOB_AI_TRIAL_FUND_DECISION_RUN, tracker, creds, run_fund_decision_job)


def ranking_pot_rebalance() -> None:
    """ranking-pot-v1's monthly rebalance fire (#2842 spec §4; ``app/services/ranking_pot_job.py``)."""
    from app.services.ranking_pot_job import run_rebalance_job, scoring_step

    with _tracked_job(JOB_RANKING_POT_REBALANCE) as tracker:
        with connect_job(autocommit=True) as conn:
            result = run_rebalance_job(conn, score=lambda: scoring_step(connect_job))
        tracker.row_count = (1 if result.attempt_id is not None else 0) + result.skipped_months
        tracker.note = result.note
        logger.info("%s: %s", JOB_RANKING_POT_REBALANCE, result.note)


def ranking_pot_v2_rebalance() -> None:
    """ranking-pot-v2's monthly rebalance fire (#3592 spec §4; ``app/services/ranking_pot_v2_job.py``)."""
    from app.services.ranking_pot_v2_job import run_rebalance_job, scoring_step

    with _tracked_job(JOB_RANKING_POT_V2_REBALANCE) as tracker:
        with connect_job(autocommit=True) as conn:
            result = run_rebalance_job(conn, score=lambda: scoring_step(connect_job))
        tracker.row_count = (1 if result.attempt_id is not None else 0) + result.skipped_months
        tracker.note = result.note
        logger.info("%s: %s", JOB_RANKING_POT_V2_REBALANCE, result.note)


def ranking_pot_v2_step() -> None:
    """ranking-pot-v2's online step (#3592 spec §4; ``app/services/ranking_pot_v2_step.py``)."""
    from app.services.ranking_pot_v2_step import run_step_job

    with _tracked_job(JOB_RANKING_POT_V2_STEP) as tracker:
        with connect_job(autocommit=True) as conn:
            result = run_step_job(conn)
        tracker.row_count = result.stepped
        tracker.note = result.note
        logger.info("%s: %s", JOB_RANKING_POT_V2_STEP, result.note)


def ranking_pot_step() -> None:
    """ranking-pot-v1's online step (#2842 spec §9.1; ``app/services/ranking_pot_step.py``)."""
    from app.services.ranking_pot_step import run_step_job

    with _tracked_job(JOB_RANKING_POT_STEP) as tracker:
        with connect_job(autocommit=True) as conn:
            result = run_step_job(conn)
        tracker.row_count = result.stepped
        tracker.note = result.note
        logger.info("%s: %s", JOB_RANKING_POT_STEP, result.note)


def _ai_trial_decision_creds(job_name: str) -> tuple[str, str] | None:
    if settings.etoro_env != "demo":
        _record_prereq_skip(job_name, "the AI trial is demo-only")
        return None
    creds = _load_etoro_credentials(job_name)
    if creds is None:
        _record_prereq_skip(job_name, "etoro credentials missing")
    return creds


def _ai_trial_decision(job_name: str, tracker: _JobTracker, creds: tuple[str, str], run: Callable[..., Any]) -> None:
    """One decision job's body inside its caller's ``_tracked_job`` (each caller opens its own, so
    the manual-dispatch prelude row is finalised — ``tests/test_layer_123_wiring.py``)."""
    from app.providers.implementations.etoro_broker import EtoroBrokerProvider

    api_key, user_key = creds
    with (
        EtoroBrokerProvider(api_key=api_key, user_key=user_key, env="demo") as broker,
        EtoroMarketDataProvider(api_key=api_key, user_key=user_key, env="demo") as market,
        connect_job() as conn,
    ):
        result = run(conn, broker=broker, market=market, get_intraday_candles=market.get_intraday_candles)
    tracker.row_count = 0 if result.outcome is None else len(result.outcome.pair_ids)
    tracker.note = result.note
    errors: dict[str, int] = {}
    if result.orphans_killed is None:
        errors["orphan_sweep"] = 1
    if result.readiness is not None and result.readiness.fetch_failed:
        # #3529: retried next fire, but a failing fetch must not read as a clean `bars_not_ready`.
        errors["bar_fetch"] = 1
    if errors:
        tracker.progress = JobProgress(errors=errors)
    logger.info("%s: %s", job_name, result.note)


def _execution_market_refresh(
    job_name: str, creds: tuple[str, str], due: Callable[..., list[int]]
) -> Callable[[], None]:
    """The executors' pre-batch ``refresh_halts`` hook, widened to the quotes the batch is gated on (#3578).

    ``quotes_refresh`` fires at :23 and these batches at :00/:05, so without this the spread,
    plan-invalidation and sizing gates read a quote up to an hour old — after 2026-11-02 (NYSE opens
    14:30Z) a PRE-open one. Composed here, not in the executors, because ``ranking_pot_executor.py``
    is policy-hashed: the batch calls this hook only when entries are due, immediately before them.

    ``due`` is the executor's own due-query, re-run for today's New York session. A total failure —
    the fetch raised, or not one due instrument's quote was stored — raises, exactly as a halt-feed
    failure does: the fire aborts with nothing decided and the next fire retries, rather than
    deciding on the stale quote this exists to replace.

    ⚠ A PARTIAL refresh does not abort (Codex ckpt-2 raised it). An instrument eToro omits is
    usually omitted on every fire, and an undecided entry expires at the session's end, so one
    unquoted name would veto every other entry for the month. Its entry is instead decided on the
    stored quote under the executor's own ``max_quote_age_seconds`` — the pre-#3578 behaviour, for
    that name only — and the shortfall is logged at WARNING.
    """

    def refresh() -> None:
        _refresh_strategy_halt_feed()
        api_key, user_key = creds
        today = datetime.now(tz=UTC).astimezone(_NEW_YORK).date()
        with (
            EtoroMarketDataProvider(api_key=api_key, user_key=user_key, env="demo") as market,
            connect_job(autocommit=True) as conn,
        ):
            summary = refresh_signal_quotes(market, conn, due(conn, today=today))
        if summary.batch_error is not None:
            raise summary.batch_error
        if summary.instruments_requested and not summary.quotes_updated:
            raise RuntimeError(
                f"{job_name}: no execution-time quote stored for any of {summary.instruments_requested} due "
                f"instrument(s) (no_quote={summary.quotes_skipped}); aborting the batch"
            )
        if summary.quotes_updated < summary.instruments_requested:
            logger.warning(
                "%s: execution-time quotes refreshed for %d of %d due instrument(s); the rest are decided on "
                "their stored quote, if any, under the executor's age gate",
                job_name,
                summary.quotes_updated,
                summary.instruments_requested,
            )
        logger.info(
            "%s: execution-time quotes requested=%d updated=%d no_quote=%d wide_spreads_fetched=%d",
            job_name,
            summary.instruments_requested,
            summary.quotes_updated,
            summary.quotes_skipped,
            summary.spread_flags_set,
        )

    return refresh


def ai_trial_execute() -> None:
    """Submit today's published AI-trial legs to demo (#3471 spec §3 step 6, §8)."""
    from app.providers.implementations.etoro_broker import EtoroBrokerProvider
    from app.services.ai_trial_jobs import due_trial_legs, run_trial_execution

    if settings.etoro_env != "demo":
        _record_prereq_skip(JOB_AI_TRIAL_EXECUTE, "the AI trial is demo-only")
        return
    creds = _load_etoro_credentials(JOB_AI_TRIAL_EXECUTE)
    if creds is None:
        _record_prereq_skip(JOB_AI_TRIAL_EXECUTE, "etoro credentials missing")
        return
    api_key, user_key = creds
    with _tracked_job(JOB_AI_TRIAL_EXECUTE) as tracker:
        with EtoroBrokerProvider(api_key=api_key, user_key=user_key, env="demo") as broker, connect_job() as conn:
            result = run_trial_execution(
                conn,
                broker=broker,
                refresh_halts=_execution_market_refresh(JOB_AI_TRIAL_EXECUTE, creds, due_trial_legs),
            )
        tracker.row_count = result.legs
        tracker.note = result.note
        if result.errors:
            tracker.progress = JobProgress(
                candidates_seen=result.legs + result.errors,
                outcomes=dict(result.verdicts),
                errors={"leg_raised": result.errors},
            )
        logger.info("ai_trial_execute: %s", result.note)


def ranking_pot_execute() -> None:
    """Submit today's ranking-pot executed-book entries to demo (#2842 spec §7.2;
    ``app/services/ranking_pot_executor.py``)."""
    from app.providers.implementations.etoro_broker import EtoroBrokerProvider
    from app.services.ranking_pot_executor import due_pot_entries, run_pot_execution

    if settings.etoro_env != "demo":
        _record_prereq_skip(JOB_RANKING_POT_EXECUTE, "the ranking pot is demo-only")
        return
    creds = _load_etoro_credentials(JOB_RANKING_POT_EXECUTE)
    if creds is None:
        _record_prereq_skip(JOB_RANKING_POT_EXECUTE, "etoro credentials missing")
        return
    api_key, user_key = creds
    with _tracked_job(JOB_RANKING_POT_EXECUTE) as tracker:
        with EtoroBrokerProvider(api_key=api_key, user_key=user_key, env="demo") as broker, connect_job() as conn:
            result = run_pot_execution(
                conn,
                broker=broker,
                refresh_halts=_execution_market_refresh(JOB_RANKING_POT_EXECUTE, creds, due_pot_entries),
            )
        tracker.row_count = result.entries
        tracker.note = result.note
        if result.errors:
            tracker.progress = JobProgress(
                candidates_seen=result.entries + result.errors,
                outcomes=dict(result.verdicts),
                errors={"entry_raised": result.errors},
            )
        logger.info("ranking_pot_execute: %s", result.note)


def momentum_book() -> None:
    """Form, rebalance and execute the momentum book in demo (#3822; ``app/services/momentum_book_executor.py``)."""
    from app.providers.implementations.etoro_broker import EtoroBrokerProvider
    from app.services.momentum_book_executor_job import due_entries, run_momentum_book

    if settings.etoro_env != "demo":
        _record_prereq_skip(JOB_MOMENTUM_BOOK, "the momentum book is demo-only")
        return
    creds = _load_etoro_credentials(JOB_MOMENTUM_BOOK)
    if creds is None:
        _record_prereq_skip(JOB_MOMENTUM_BOOK, "etoro credentials missing")
        return
    api_key, user_key = creds
    with _tracked_job(JOB_MOMENTUM_BOOK) as tracker:
        with (
            EtoroBrokerProvider(api_key=api_key, user_key=user_key, env="demo") as broker,
            EtoroMarketDataProvider(api_key=api_key, user_key=user_key, env="demo") as market,
            connect_job() as conn,
        ):
            result = run_momentum_book(
                conn,
                broker=broker,
                refresh_market=_execution_market_refresh(JOB_MOMENTUM_BOOK, creds, due_entries),
                # #3833: eToro delays some names' quotes; their latest OneMinute candle prices the entry instead.
                # No raw payload is persisted, by rule. docs/review-prevention-log.md, "Persist error response
                # body before swallowing HTTP exceptions in providers", reads: "Scope narrowed (#470,
                # 2026-04-24): the 'raw payload persistence' imperative only applies to sources whose SQL
                # normalisation is incomplete" and "Further narrowed (#471, 2026-04-24): `etoro` +
                # `etoro_broker` SQL coverage audit completed and provider-side raw writes dropped". The same
                # holds for `get_quotes`, which prices every
                # strategy order. The fields that price this order (bar open, close) land in
                # strategy_entry_preflights (quote_at, quote_ask, price_reference = 'candle_close'; sql/497).
                latest_bar=lambda instrument_id: next(
                    iter(reversed(market.get_intraday_candles(instrument_id, "OneMinute", 1))), None
                ),
                # #3611: the quote fetched just before each submission, for transaction-cost analysis. The fields
                # that measure it (rate timestamp, bid, ask) land in strategy_order_arrival_quotes (sql/500).
                arrival_quote=market.get_quote,
            )
        tracker.row_count = result.entries
        tracker.note = result.note
        if result.errors:
            tracker.progress = JobProgress(
                candidates_seen=result.entries + result.errors,
                outcomes=dict(result.verdicts),
                errors={"raised": result.errors},
            )
        logger.info("momentum_book: %s", result.note)


def recommendation_order_reconcile() -> None:
    """Ask the broker about recommendation orders stuck at ``pending`` (#2942).

    ⚠ Deliberately NOT demo-gated, unlike ``strategy_paper_cycle``. Every call
    this makes is an informational ``lookup_order`` read, and the order it is
    asking about was placed on ``settings.etoro_env`` — so refusing to look at a
    live-environment order would leave exactly the row that matters most wedged.
    It mutates no broker state and must never reach a method that does.

    ⚠ The job's completed unit of work is the POLL, so ``row_count`` counts
    orders polled, not orders terminalised. #3111 measured what the intuitive
    choice costs: bucketing a poller's outcome on discoveries degraded 98.9% of
    healthy runs.
    """
    from app.providers.implementations.etoro_broker import EtoroBrokerProvider
    from app.services.order_client import reconcile_pending_recommendation_orders

    creds = _load_etoro_credentials(JOB_RECOMMENDATION_ORDER_RECONCILE)
    if creds is None:
        _record_prereq_skip(JOB_RECOMMENDATION_ORDER_RECONCILE, "etoro credentials missing")
        return
    api_key, user_key = creds
    with _tracked_job(JOB_RECOMMENDATION_ORDER_RECONCILE) as tracker:
        with EtoroBrokerProvider(api_key=api_key, user_key=user_key, env=settings.etoro_env) as broker:
            with connect_job() as conn:
                results = reconcile_pending_recommendation_orders(conn, broker=broker, env=settings.etoro_env)
        tracker.row_count = len(results)
        verdicts: dict[str, int] = {}
        for result in results:
            verdicts[result.verdict] = verdicts.get(result.verdict, 0) + 1
        breakdown = " ".join(f"{name}={count}" for name, count in sorted(verdicts.items())) or "no_due_orders"
        tracker.note = f"polled={len(results)} {breakdown}"
        # ⚠⚠ #3189 (Codex checkpoint 2): `poll_error` is a row the poller could
        # not process for a reason nobody predicted. Before per-row containment
        # existed that exception failed the whole run, so containing it without
        # this would trade a loud failure for a silent `success` — the #2218
        # shape exactly. `errors` is the axis whose non-zero value degrades the
        # run, so the containment keeps every other order resolvable and the
        # operator still sees that something went wrong.
        #
        # ⚠ `tracker.note` wins over the derived reason in `_finish_tracked`, so
        # the degraded row explains itself with the full verdict breakdown —
        # which names `poll_error=N` — rather than a generic string.
        #
        # ⚠⚠ `identity_mismatch` sits on the SAME axis (#3189 finding 4, Codex
        # checkpoint 2). It means the broker answered about a different order or
        # a different instrument — a violation of the contract the whole path
        # rests on, not an ordinary outcome. On the outcome axis a run in which
        # EVERY lookup broke that contract and resolved nothing would still be
        # recorded `success`, which is precisely the self-consistent health
        # signal this repo's instructions call out: a job that no-ops and
        # reports success is invisible to every automated check we have. The
        # verdict keeps its own name in the breakdown either way.
        tracker.progress = JobProgress(
            candidates_seen=len(results),
            outcomes={name: count for name, count in verdicts.items() if name not in RECONCILE_ERROR_VERDICTS},
            errors={name: verdicts.get(name, 0) for name in RECONCILE_ERROR_VERDICTS},
        )
        logger.info("recommendation_order_reconcile: %s", tracker.note)


def core_rebalance_observation() -> None:
    """Observe the core sleeve and store one rebalance verdict (#2603 step 3b-3).

    The chain ``get_account_risk_snapshot -> observe_core_sleeve ->
    record_core_rebalance_intent`` was complete and had no caller; this is that
    caller and the whole of it.  It sizes nothing, quotes no cost and submits
    nothing.

    ⚠ It produces submission-gate INPUT, not authority.
    ``strategy_core_submission_gate`` reads ``strategy_core_rebalance_intents``
    (that module's own SELECT, and ``sql/349``'s FK from ``strategy_trades``),
    so the "no module reads it" line in ``sql/348`` is stale. The attended
    executor is now the acting consumer; this scheduled producer remains
    informational and deliberately never reaches
    ``refuse_broker_mutation_if_unattended`` (#2645).

    Failures PROPAGATE rather than being caught and noted.  An unobservable
    sleeve and an unavailable broker are both genuine faults, and there is no
    primary work here to protect by swallowing them -- the observation IS the
    work.  A job that no-ops and reports success is invisible to every
    automated check this repo has.  Consequence, so it is not later read as a
    defect: those ticks are visible in ``job_runs`` and NOT in
    ``strategy_core_rebalance_intents``, because no ``CoreSleeveState`` can be
    constructed at all and the table requires an observed sleeve.

    Spec: ``docs/proposals/ta/2026-08-22-core-rebalance-observation-job.md``
    """
    from app.providers.implementations.etoro_broker import EtoroBrokerProvider
    from app.services.strategy_control_plane import PAPER_ALLOCATOR_ADVISORY_LOCK
    from app.services.strategy_core_mandate import CORE_MANDATE_ADVISORY_LOCK, load_core_mandate
    from app.services.strategy_core_rebalance_intent import record_core_rebalance_intent
    from app.services.strategy_core_sleeve import observe_core_sleeve
    from app.services.strategy_engine_capital import (
        load_engine_capital_authority,
        resolve_engine_capital_usage,
    )

    # `strategy_core_mandate_events.mode` is CHECK-pinned to 'paper' (sql/349),
    # so observing a REAL account would attribute a live book's drift to a
    # paper policy. `get_account_risk_snapshot` already refuses a non-demo
    # provider outright; this check exists so that case records a clean
    # PREREQ_SKIP instead of an exception.
    if settings.etoro_env != "demo":
        _record_prereq_skip(JOB_CORE_REBALANCE_OBSERVATION, "core rebalance observation requires demo environment")
        return
    # Mandate read on its own short-lived conn BEFORE the provider session — no
    # DB conn held across HTTP (#1593 spec PR-1 plan).
    #
    # ⚠ BEFORE the credential load, and that ordering is deliberate rather than
    # incidental (review nitpick on PR #2853). `_load_etoro_credentials`
    # decrypts two secrets and writes a credential-access audit row for each,
    # so running it first makes every no-mandate tick — which is EVERY tick
    # until #2833 declares the sleeve — touch secrets storage and append audit
    # noise for a job that was always going to skip. It also picks the better
    # reason when both are true: "no core mandate configured" is the actionable
    # fact, where "etoro credentials missing" would send triage at the wrong
    # thing.
    with connect_job() as mandate_conn:
        mandate = load_core_mandate(mandate_conn)
        capital_authority = (
            None
            if mandate is None or mandate.core_instrument_id is None
            else load_engine_capital_authority(mandate_conn)
        )

    # ⚠ The skip is recorded from the BODY, not only via the registry
    # `prerequisite`, because manual dispatch bypasses the registry path.
    #
    # ⚠ `enabled` is deliberately NOT part of this test. A disabled mandate
    # still has an instrument, so the sleeve is observable, and the record that
    # accumulates while a mandate is disabled is what an operator needs at the
    # moment they re-enable it. Skipping here would also leave
    # `core_mandate_disabled` producible by the allocator and reachable from no
    # producer — the shape step 3b-2 item 1 already had to delete once.
    if mandate is None or mandate.core_instrument_id is None:
        # Reaching `core_mandate_absent` / `core_instrument_unset` would need a
        # fabricated CoreSleeveState — an invented instrument id and two
        # invented valuations — purely to hang a reason code on. It is the
        # FABRICATION that is refused, not the recording: both facts are fully
        # derivable from `strategy_core_mandate_events` without a broker call.
        detail = "no core mandate configured" if mandate is None else "core mandate has no core instrument"
        _record_prereq_skip(JOB_CORE_REBALANCE_OBSERVATION, detail)
        return
    if capital_authority is None:
        _record_prereq_skip(JOB_CORE_REBALANCE_OBSERVATION, "no assigned paper pot configured")
        return

    creds = _load_etoro_credentials(JOB_CORE_REBALANCE_OBSERVATION)
    if creds is None:
        _record_prereq_skip(JOB_CORE_REBALANCE_OBSERVATION, "etoro credentials missing")
        return

    core_instrument_id = mandate.core_instrument_id
    with _tracked_job(JOB_CORE_REBALANCE_OBSERVATION) as tracker:
        # `env="demo"` literally, not `settings.etoro_env` again: re-reading a
        # mutable setting between check and use is the gap strategy_paper_cycle
        # closes the same way.
        with EtoroBrokerProvider(api_key=creds[0], user_key=creds[1], env="demo") as broker:
            snapshot = broker.get_account_risk_snapshot()

        usage = resolve_engine_capital_usage(
            capital_authority,
            snapshot,
            core_instrument_id=core_instrument_id,
        )
        state = observe_core_sleeve(
            snapshot,
            core_instrument_id=core_instrument_id,
            exact_owned_market_value=usage.core_market_value,
            assigned_cash_available=min(snapshot.available_cash, usage.headroom.remaining),
        )

        with connect_job() as conn:
            # ⚠⚠ The sleeve was observed for the mandate read BEFORE the HTTP
            # call, and `record_core_rebalance_intent` loads the mandate again.
            # A revision landing in between would be evaluated and ATTRIBUTED to
            # the newer one -- and only the instrument-changing case is caught by
            # `sleeve_instrument_mismatch`. A revision that moves the target, the
            # band, the reserve or the floor while keeping the instrument would
            # produce a verdict that looks entirely normal and describes a sleeve
            # nobody observed under it.
            #
            # `configure_core_mandate` takes this same xact lock, so taking it
            # here serialises the two. Re-reading WITHOUT it would not fix the
            # race: READ COMMITTED gives each statement a fresh snapshot, so a
            # writer can still commit between the re-read and the INSERT. Held
            # for two fast reads and one INSERT, NEVER across the broker
            # round-trip -- which is why the mandate is pre-read on a separate
            # connection rather than under this lock.
            conn.execute("SELECT pg_advisory_xact_lock(%s, %s)", PAPER_ALLOCATOR_ADVISORY_LOCK)
            conn.execute("SELECT pg_advisory_xact_lock(%s, %s)", CORE_MANDATE_ADVISORY_LOCK)
            current = load_core_mandate(conn)
            current_capital = load_engine_capital_authority(conn)
            if current_capital != capital_authority:
                raise RuntimeError("assigned-capital authority changed during core observation")
            if current is None or current.event_id != mandate.event_id:
                # Not a fault, so nothing raises: the operator reconfigured the
                # mandate during the round-trip and the next tick is correct.
                # The tick is dropped rather than misattributed, and the note
                # says which -- a zero-row success here is a REPORTED skip, not
                # the silent no-op the failure paths above refuse to become.
                conn.rollback()
                was = "removed" if current is None else f"revision {current.revision}"
                logger.warning(
                    "%s: mandate moved to %s during the broker round-trip; dropping this observation",
                    JOB_CORE_REBALANCE_OBSERVATION,
                    was,
                )
                tracker.row_count = 0
                tracker.note = f"skipped: mandate event {mandate.event_id} -> {was} during observation"
                return
            intent = record_core_rebalance_intent(
                conn,
                state=state,
                recorded_by=JOB_CORE_REBALANCE_OBSERVATION,
            )
            conn.commit()

        tracker.row_count = 1
        tracker.note = (
            f"intent_id={intent.core_rebalance_intent_id} action={intent.decision.action} "
            f"reason={intent.decision.reason_code or '-'} instrument={core_instrument_id} "
            f"mandate_event={intent.core_mandate_event_id}"
        )


#: ``e.asset_class`` via ``i.exchange`` -- the same join ``_PREFLIGHT_SQL`` uses,
#: because the session question must be answered for the venue the preflight
#: will later answer it for.
_CORE_VENUE_ASSET_CLASS_SQL: Final[LiteralString] = """
SELECT e.asset_class
FROM instruments i
LEFT JOIN exchanges e ON e.exchange_id = i.exchange
WHERE i.instrument_id = %s
"""


def core_venue_skip_reason(asset_class: str | None, now: datetime) -> str | None:
    """Why the scheduled core execution should not run now, or ``None`` to run.

    Pure, so the calendar decision is table-tested without a database. Uses the
    SAME predicates as ``preflight_core_submission`` (``session_support_reason``
    then ``venue_session_is_open``), so this skip can never admit a session the
    preflight would refuse or refuse one it would admit; it only moves the answer
    ahead of the credential decrypt and the broker round-trip.
    """
    from app.services.market_session_support import session_support_reason, venue_session_is_open

    unsupported = session_support_reason(asset_class)
    if unsupported is not None:
        return f"core venue is not session-supported: {unsupported}"
    if not venue_session_is_open(asset_class, now):
        return "core venue session is closed"
    return None


def core_rebalance_execution() -> None:
    """Rebalance the core sleeve on a schedule, unattended, demo-only (#3359).

    Until this job, ``execute_core_rebalance`` had one caller -- the attended
    ``POST /strategies/core-sleeve/rebalance`` -- so nothing traded on its own.
    This body is that endpoint's dispatch, verbatim in shape: load the one
    unresolved core order; if there is one, reconcile it with the credentials
    that own it (``resume_core_submission`` -- a broker LOOKUP, never a retried
    mutation); otherwise run ``execute_core_rebalance``, whose own step 0 drives
    an in-flight rebalance close. ⚠ It is mirrored rather than shared because the
    endpoint's tests patch those three names on ``app.api.strategies``; a change
    to either dispatch must be made to both.

    Every trading guard is the EXECUTOR's, not this job's: kill switch,
    ``enable_auto_trading``, the execution block, session, halt, quote and
    account-risk freshness, the #2844 sandbox bound, the drawdown limit and the
    #3284 exit levels are all re-proved under ``core_submission_lock``. What this
    job adds is only the ordering of cheap refusals ahead of the secrets decrypt
    (never applied to already-sent work -- ``core_recovery_pending``), and one
    gate that is its own: ``settings.etoro_env == 'demo'``, with the
    provider pinned to the literal ``"demo"`` so the setting is not re-read
    between check and use. Live execution is a separate #2843/#2844 decision.

    Outcomes. ``held`` / ``refused`` / ``submitted`` / ``submission_uncertain`` /
    ``closed`` are normal results and finish the run as a success whose note
    carries the state and ``reason_code``. ``reconcile_required`` RAISES after the
    note is written: it is the one state no later cycle clears on its own, and a
    failed ``job_runs`` row is the refusal surface the admin health verdict
    already reads. Any exception propagates for the same reason
    ``core_rebalance_observation`` gives: a job that no-ops and reports success is
    invisible to every automated check this repo has.

    ⚠ The broker session holds this job's DB connection across HTTP. That is the
    executor's contract (the observation, preflight and mutation must share one
    ``core_submission_lock`` hold), not an oversight of #1593's rule.
    """
    from app.providers.implementations.etoro_broker import EtoroBrokerProvider
    from app.services.strategy_core_executor import (
        core_recovery_pending,
        execute_core_rebalance,
        load_core_resume_authority,
        resume_core_submission,
    )
    from app.services.strategy_core_mandate import load_core_mandate

    if settings.etoro_env != "demo":
        _record_prereq_skip(JOB_CORE_REBALANCE_EXECUTION, "scheduled core execution requires demo environment")
        return

    # Everything that can refuse without a secret or a request, on one short-lived
    # connection, BEFORE the credential load (same ordering reason as
    # `core_rebalance_observation`: the load decrypts two secrets and appends two
    # audit rows).
    skip: str | None = None
    with connect_job() as pre_conn:
        mandate = load_core_mandate(pre_conn)
        # ⚠ Already-sent work is settled FIRST and is exempt from every skip below
        # (Codex ckpt-2 P2). The executor's step 0 and the resume path both run
        # before its own mandate block, precisely so a disabled or revised mandate
        # cannot strand a close or an order that already reached the broker; a
        # mandate or session skip here would re-create that hole one layer up.
        if core_recovery_pending(pre_conn):
            pass
        elif mandate is None or mandate.core_instrument_id is None:
            skip = "no core mandate configured" if mandate is None else "core mandate has no core instrument"
        elif not mandate.enabled:
            # ⚠ Unlike the observation, a DISABLED mandate skips: this job acts, and
            # the executor would only raise "an enabled core mandate is required".
            # The observation still records the disabled window.
            skip = "core mandate is disabled"
        else:
            row = pre_conn.execute(_CORE_VENUE_ASSET_CLASS_SQL, (mandate.core_instrument_id,)).fetchone()
            skip = core_venue_skip_reason(None if row is None else row[0], datetime.now(UTC))
    if skip is not None:
        _record_prereq_skip(JOB_CORE_REBALANCE_EXECUTION, skip)
        return

    # ⚠ No separate "no single operator" skip (review WARNING, PR #3365): it would
    # sit outside the recovery exemption above. Credentials are per-operator and
    # this loader resolves `sole_operator_id` itself, so "no operator" already
    # arrives here as "credentials missing" -- the one refusal that genuinely
    # applies to recovery too, because without an account there is nothing to
    # reconcile against.

    creds = _load_etoro_credentials_with_ids(JOB_CORE_REBALANCE_EXECUTION)
    if creds is None:
        _record_prereq_skip(JOB_CORE_REBALANCE_EXECUTION, "etoro credentials missing")
        return
    api_key, user_key = creds

    with _tracked_job(JOB_CORE_REBALANCE_EXECUTION) as tracker:
        with connect_job() as conn:
            # Resolved here, after the credential load proved a single operator
            # exists; a race that removes it fails this tracked run loudly.
            operator_id = sole_operator_id(conn)
            # Commits (its own read and the one above), so `conn` is idle again --
            # both executor entry points refuse a connection with an open transaction.
            resume_authority = load_core_resume_authority(conn)
            if resume_authority is not None and (api_key.id, user_key.id) != (
                resume_authority.api_key_credential_id,
                resume_authority.user_key_credential_id,
            ):
                raise RuntimeError(
                    f"unresolved core order {resume_authority.order_id} belongs to credentials that are no "
                    "longer live; reconciliation against a different account is refused"
                )
            with EtoroBrokerProvider(api_key=api_key.plaintext, user_key=user_key.plaintext, env="demo") as broker:
                if resume_authority is not None:
                    result = resume_core_submission(conn, broker=broker, authority=resume_authority)
                else:
                    result = execute_core_rebalance(
                        conn,
                        broker=broker,
                        operator_id=operator_id,
                        api_key_credential_id=api_key.id,
                        user_key_credential_id=user_key.id,
                        recorded_by=JOB_CORE_REBALANCE_EXECUTION,
                    )

        tracker.row_count = 0 if result.intent_id is None and result.order_id is None else 1
        tracker.note = (
            f"state={result.state} reason={result.reason_code} "
            f"path={'resume' if resume_authority is not None else 'rebalance'} "
            f"intent_id={result.intent_id} order_id={result.order_id} amount={result.amount}"
        )
        if result.state == "reconcile_required":
            raise RuntimeError(f"core order needs reconciliation: {tracker.note}")


class _CredentialsRotatedMidBatch(RuntimeError):
    """The live credential pair changed while an eligibility batch was in flight.

    Its own type so ``core_eligibility_refresh``'s per-instrument
    ``except Exception`` cannot swallow it: every remaining request in the batch
    would still be made with the superseded plaintext keys, so this is a run-level
    abort and not one instrument's failure.
    """


def copy_trader_discovery() -> None:
    """Sweep trader discovery and gain history (#189 Track 2). Read-only against the broker.

    A sweep that committed but lost some gain fetches raises ``DiscoveryPartial`` after the commit, so
    the run is recorded as a failure without discarding what was collected.
    """
    creds = _load_etoro_credentials(JOB_COPY_TRADER_DISCOVERY)
    if creds is None:
        _record_prereq_skip(JOB_COPY_TRADER_DISCOVERY, "etoro credentials missing")
        return
    api_key, user_key = creds

    with _tracked_job(JOB_COPY_TRADER_DISCOVERY) as tracker:
        with (
            EtoroSocialProvider(api_key=api_key, user_key=user_key, env=settings.etoro_env) as provider,
            connect_job() as conn,
        ):
            try:
                result = run_copy_trader_discovery(conn, provider)
            except DiscoveryPartial as exc:
                tracker.row_count = exc.result.snapshots_written + exc.result.gain_rows_written
                raise
        tracker.row_count = result.snapshots_written + result.gain_rows_written
        logger.info(
            "copy_trader_discovery: %d traders (%d new), %d snapshots, gain for %d traders (%d rows)",
            result.traders_seen,
            result.traders_new,
            result.snapshots_written,
            result.gain_traders_fetched,
            result.gain_rows_written,
        )


def etoro_investor_snapshot() -> None:
    """Append one top-investor cohort snapshot (#3381 slice 2).

    Read-only: the popular-investor ranking plus each cohort member's public live portfolio. A failed run
    commits its own ``failed`` snapshot with everything it collected; a ``partial`` one commits and then
    raises, so the run never reports success for lost members.
    """
    creds = _load_etoro_credentials(JOB_ETORO_INVESTOR_SNAPSHOT)
    if creds is None:
        _record_prereq_skip(JOB_ETORO_INVESTOR_SNAPSHOT, "etoro credentials missing")
        return
    api_key, user_key = creds

    with _tracked_job(JOB_ETORO_INVESTOR_SNAPSHOT) as tracker:
        with (
            EtoroSocialProvider(api_key=api_key, user_key=user_key, env=settings.etoro_env) as provider,
            connect_job() as conn,
        ):
            result = record_investor_snapshot(
                conn,
                provider,
                request_params={"rankings_path": RANKINGS_PATH, "live_portfolio_path": LIVE_PORTFOLIO_PATH},
            )
        tracker.row_count = result.positions_recorded
        logger.info(
            "etoro_investor_snapshot: snapshot %d — ranking %d rows, %d of %d members fetched "
            "(%d unavailable), %d positions",
            result.snapshot_id,
            result.ranking_recorded,
            result.investors_fetched,
            result.investors_expected,
            result.investors_unavailable,
            result.positions_recorded,
        )


def etoro_perishables_snapshot() -> None:
    """Append one perishables snapshot (#3381 slice 3).

    Read-only: market-data rates plus the informational eligibility and what-if endpoints. A failed run
    commits its own ``failed`` snapshot with everything it collected; a ``partial`` one commits and then
    raises, so the run never reports success for lost requests.
    """
    creds = _load_etoro_credentials(JOB_ETORO_PERISHABLES_SNAPSHOT)
    if creds is None:
        _record_prereq_skip(JOB_ETORO_PERISHABLES_SNAPSHOT, "etoro credentials missing")
        return
    api_key, user_key = creds

    with _tracked_job(JOB_ETORO_PERISHABLES_SNAPSHOT) as tracker:
        with (
            EtoroPerishablesProvider(api_key=api_key, user_key=user_key, env=settings.etoro_env) as provider,
            connect_job() as conn,
        ):
            result = record_perishables_snapshot(
                conn,
                provider,
                request_params={
                    "environment": settings.etoro_env,
                    "rates_path": RATES_PATH,
                    "eligibility_path": ELIGIBILITY_PATH,
                    "what_if_path": WHAT_IF_PATH,
                },
            )
        tracker.row_count = result.row_count
        logger.info(
            "etoro_perishables_snapshot: snapshot %d — universe %d, %d eligibility rows, %d rate rows, "
            "%d what-if costs",
            result.snapshot_id,
            result.universe_size,
            result.eligibility_rows,
            result.rate_rows,
            result.whatif_ok,
        )


def etoro_session_rates_capture() -> None:
    """Append one session rates capture (#3545 slice 1), or skip when the session is not open.

    Read-only: market-data rates only. A failed capture commits its own ``failed`` row; a ``partial`` one
    commits and then raises, so the run never reports success for lost requests.
    """
    creds = _load_etoro_credentials(JOB_ETORO_SESSION_RATES_CAPTURE)
    if creds is None:
        _record_prereq_skip(JOB_ETORO_SESSION_RATES_CAPTURE, "etoro credentials missing")
        return
    api_key, user_key = creds
    if settings.etoro_env != "demo":
        # The client is the perishables recorder's, which records the demo account only and refuses any
        # other environment at construction. A visible skip, not a crash with no capture row.
        _record_prereq_skip(JOB_ETORO_SESSION_RATES_CAPTURE, f"etoro_env {settings.etoro_env!r} is not demo")
        return
    if not session_open(datetime.now(tz=UTC)):
        _record_prereq_skip(JOB_ETORO_SESSION_RATES_CAPTURE, "the NYSE regular session is not open")
        return

    with _tracked_job(JOB_ETORO_SESSION_RATES_CAPTURE) as tracker:
        with (
            EtoroPerishablesProvider(api_key=api_key, user_key=user_key, env=settings.etoro_env) as provider,
            connect_job() as conn,
        ):
            result = capture_session_rates(conn, provider)
        tracker.row_count = result.row_count
        logger.info(
            "etoro_session_rates_capture: capture %s %s — universe %d, %d served, %d quoted",
            result.capture_id,
            result.status,
            result.universe_size,
            result.instruments_served,
            result.instruments_quoted,
        )


def etoro_closing_price_capture() -> None:
    """Capture eToro's official closing prices for every instrument (#3740 slice F). Read-only."""
    from app.services.etoro_closing_price_capture import store_capture

    creds = _load_etoro_credentials(JOB_ETORO_CLOSING_PRICE_CAPTURE)
    if creds is None:
        _record_prereq_skip(JOB_ETORO_CLOSING_PRICE_CAPTURE, "etoro credentials missing")
        return
    api_key, user_key = creds
    if settings.etoro_env != "demo":
        # Same client and refusal as etoro_session_rates_capture.
        _record_prereq_skip(JOB_ETORO_CLOSING_PRICE_CAPTURE, f"etoro_env {settings.etoro_env!r} is not demo")
        return

    with _tracked_job(JOB_ETORO_CLOSING_PRICE_CAPTURE) as tracker:
        # Fetch first: no DB connection is held across the HTTP request (the dev cluster has no headroom).
        with EtoroPerishablesProvider(api_key=api_key, user_key=user_key, env=settings.etoro_env) as provider:
            response = provider.get_closing_prices()
        with connect_job(autocommit=True) as conn:
            # A refused or empty response raises here after its row commits; the message names the capture.
            report = store_capture(conn, response)
        tracker.row_count = 1
        tracker.note = (
            f"capture={report.capture_id} status={report.http_status} rows={report.instrument_rows} "
            f"bytes={report.payload_bytes} sha={report.response_sha256[:12]}"
        )


def etoro_crowd_snapshot() -> None:
    """Append one eToro crowd-positioning snapshot (#3381).

    Read-only: one paged ``/api/v1/market-data/search`` collection. A failed collection commits its own
    ``failed`` snapshot row and fails the run.
    """
    creds = _load_etoro_credentials(JOB_ETORO_CROWD_SNAPSHOT)
    if creds is None:
        _record_prereq_skip(JOB_ETORO_CROWD_SNAPSHOT, "etoro credentials missing")
        return
    api_key, user_key = creds

    with _tracked_job(JOB_ETORO_CROWD_SNAPSHOT) as tracker:
        with (
            EtoroMarketDataProvider(api_key=api_key, user_key=user_key, env=settings.etoro_env) as provider,
            connect_job() as conn,
        ):
            result = record_crowd_snapshot(
                conn, provider.get_broad_market_snapshot, request_params=BROAD_MARKET_SEARCH_REQUEST
            )
        tracker.row_count = result.recorded_items
        logger.info(
            "etoro_crowd_snapshot: snapshot %d recorded %d instruments (%d with buy and sell %%)",
            result.snapshot_id,
            result.recorded_items,
            result.buy_sell_covered,
        )


def core_eligibility_refresh() -> None:
    """Re-ask the broker about already-proved instruments (#2603 item 2).

    #2603 item 2 asked for a proof *"with a declared freshness/revalidation rule"*.
    The freshness half shipped -- ``require_core_eligibility`` refuses a proof past
    ``CORE_ELIGIBILITY_MAX_AGE`` -- and the revalidator did not, so the only writer
    was a hand-run script and the two age-bounded consumers (the attended executor
    and #2947's feasibility screen) could not pass 24h after it.

    ⚠⚠ NON-WIDENING.  Only instruments already present in
    ``strategy_core_eligibility_proofs`` are re-asked, because proof membership
    also drives ``QUOTES_REFRESH_SCOPE_SQL`` arm 5, whose comment records that it
    *"cannot widen to the universe on its own"*.  ⚠ It does not follow that quote
    scope can only shrink: a ``not_underlying`` proof superseded by an
    ``underlying`` one ADMITS that instrument.  Bounded by the invariant above, and
    the correct direction, but a real behaviour change -- see the selector.

    ⚠ Informational only.  ``check_instrument_eligibility`` posts to the v2 INFO
    prefix and is deliberately outside ``refuse_broker_mutation_if_unattended``
    (#2645: guarding the transport rather than the five mutating methods was the
    other half of that error).  This job reaches no mutating method, and
    ``tests/test_2603_core_eligibility_refresh.py`` asserts it.

    Spec: ``docs/proposals/execution/2026-09-13-core-eligibility-revalidation.md``
    """
    import time

    from app.providers.implementations.etoro_broker import EtoroBrokerProvider
    from app.services.strategy_core_eligibility import (
        CORE_ELIGIBILITY_REQUEST_CURRENCY,
        CoreEligibilityError,
        evaluate_core_eligibility,
        live_credential_ids,
        live_credential_ids_unlocked,
        record_core_eligibility_proof,
    )
    from app.services.strategy_core_eligibility_refresh import (
        REQUEST_INTERVAL_S,
        select_proofs_to_revalidate,
    )
    from app.services.strategy_core_submission_gate import core_submission_lock

    provider_name = "etoro"

    # Mirrors `core_rebalance_observation`: proofs are per-environment and the
    # credentials this job can load are `settings.etoro_env`'s. ⚠ The reason is
    # NOT "a real proof has no consumer" -- quote scope reads proofs in any
    # environment and `screen_portfolio_feasibility.py` accepts `--environment
    # real`. It is that scheduling unattended eligibility traffic against a real
    # account is not this job's call to make.
    if settings.etoro_env != "demo":
        _record_prereq_skip(JOB_CORE_ELIGIBILITY_REFRESH, "core eligibility refresh requires demo environment")
        return

    # ⚠ The DB predicates run BEFORE `_load_etoro_credentials`, for the reason
    # already recorded on `core_rebalance_observation`: the credential load
    # decrypts two secrets and appends two audit rows, so every no-op tick would
    # otherwise touch secrets storage for a job that was always going to skip.
    with connect_job() as scope_conn:
        operator_id = sole_operator_id(scope_conn)
        # UNLOCKED reader: this decides WHAT TO ASK and authorises nothing. The
        # locked reader is used at record time, as its own docstring requires for
        # anything writing a proof-backed authority.
        #
        # ⚠ `live_credential_ids_unlocked` RAISES when either credential is
        # missing or revoked -- it is not a "return None" reader. Without this
        # guard the intended credentials-missing skip further down is
        # unreachable, and an idle box with no demo credentials would record an
        # hourly FAILURE instead of an hourly skip (Codex ckpt-2 P2). Reading
        # credential METADATA decrypts nothing, so this stays above the
        # secrets-touching load.
        try:
            advisory_pair = live_credential_ids_unlocked(
                scope_conn,
                operator_id=operator_id,
                provider=provider_name,
                environment=settings.etoro_env,
            )
        except CoreEligibilityError as exc:
            _record_prereq_skip(JOB_CORE_ELIGIBILITY_REFRESH, f"etoro credentials missing: {exc}")
            return
        scope = select_proofs_to_revalidate(
            scope_conn,
            operator_id=operator_id,
            provider=provider_name,
            environment=settings.etoro_env,
            live_credential_ids=advisory_pair,
        )

    if not scope.due:
        # ⚠ Two causes, two messages. "no instrument has ever been proved" and
        # "every proof is fresh" are different operator-facing situations, and
        # one message for both would make the dev-verify re-run report a false
        # explanation.
        detail = (
            "no instrument has ever been proved on this account"
            if scope.proved_instrument_count == 0
            else f"all {scope.proved_instrument_count} proved instrument(s) are fresh"
        )
        _record_prereq_skip(JOB_CORE_ELIGIBILITY_REFRESH, detail)
        return

    creds = _load_etoro_credentials(JOB_CORE_ELIGIBILITY_REFRESH)
    if creds is None:
        _record_prereq_skip(JOB_CORE_ELIGIBILITY_REFRESH, "etoro credentials missing")
        return

    # ⚠⚠ The pair is captured ONCE, immediately after the plaintext load, and
    # every row in this batch is attributed to it. An earlier draft re-read the
    # live pair inside the loop "so the write uses the locked reader", which was
    # strictly WORSE (Codex ckpt-2 P1): the plaintext keys are loaded once before
    # the loop, so a rotation mid-batch left later responses -- still made with
    # the OLD keys -- stamped with the NEW credential ids. That is old-account
    # evidence passing `require_core_eligibility` for the new account, which is
    # the exact failure the credential columns exist to prevent.
    #
    # Read order (plaintext, then ids) matches
    # `prove_2603_core_eligibility::_credentials` rather than inventing a third
    # shape. The residual window between the two reads is that helper's and is
    # not closed here; what IS closed is the far wider in-loop one, and the
    # per-record check below turns a rotation into a loud abort.
    with connect_job() as pair_conn:
        try:
            request_pair = live_credential_ids_unlocked(
                pair_conn,
                operator_id=operator_id,
                provider=provider_name,
                environment=settings.etoro_env,
            )
        except CoreEligibilityError as exc:
            _record_prereq_skip(JOB_CORE_ELIGIBILITY_REFRESH, f"etoro credentials missing: {exc}")
            return

    with _tracked_job(JOB_CORE_ELIGIBILITY_REFRESH) as tracker:
        written = 0
        failed: list[int] = []
        transitions: list[str] = []
        last_error: Exception | None = None

        # ⚠⚠ autocommit is LOAD-BEARING, not a copied default.
        # `core_submission_lock` owns its own transaction boundaries -- it
        # commits after acquiring the three keys and, in its `finally`, ROLLS
        # BACK anything left uncommitted before unlocking. On a transactional
        # connection there is an ambient transaction at both of those points and
        # the rollback would discard the proof just written. Under autocommit the
        # connection is IDLE except inside the explicit `conn.transaction()`
        # block below, which commits before the lock's finally runs (verified:
        # `commit()` and `rollback()` are safe no-ops in autocommit and leave
        # `transaction_status` at IDLE).
        #
        # It also keeps each proof in its OWN transaction, which is what keeps
        # `observed_at` distinct per row -- the column DEFAULTs to `now()`, which
        # is transaction-START time, so a shared transaction would stamp every
        # row identically and leave the readers' ordering on the id tiebreak.
        with connect_job(autocommit=True) as conn:
            for stale in scope.due:
                try:
                    # One instrument per request, deliberately: `response_digest`
                    # digests the WHOLE response, which its docstring says is
                    # "only sound because a proof requests exactly one
                    # instrument". Batching would need a digest rule change and
                    # buys nothing at this population.
                    # ⚠ `env="demo"` LITERALLY, not `settings.etoro_env` again,
                    # and this is the same deliberate choice `core_rebalance_
                    # observation` makes two functions up: re-reading a mutable
                    # setting between the check at the top of this function and
                    # its use here is the check-then-use gap `strategy_paper_cycle`
                    # closes the same way. ⚠ Review nitpick on PR #2971 read the
                    # literal as coupling correctness to that gate; it is the
                    # opposite -- the literal is what makes the broker call
                    # independent of a setting that could be reloaded mid-run. The
                    # DB reads keep `settings.etoro_env` because they must agree
                    # with the value the SELECTION used.
                    with EtoroBrokerProvider(api_key=creds[0], user_key=creds[1], env="demo") as broker:
                        response = broker.check_instrument_eligibility([stale.instrument_id])
                    assessment = evaluate_core_eligibility(
                        response,
                        instrument_id=stale.instrument_id,
                        requested_currency=CORE_ELIGIBILITY_REQUEST_CURRENCY,
                    )
                    # ⚠⚠ Inside `core_submission_lock`: without it a proof can
                    # commit between the attended executor's binding re-read and
                    # its trade INSERT, which is the window that lock exists to
                    # close. Held around ONE insert, never across the broker
                    # round-trip above.
                    #
                    # ⚠⚠ `conn.transaction()` INSIDE the lock, and it is not
                    # decoration. `live_credential_ids` takes `FOR SHARE`, which
                    # is TRANSACTION-scoped -- under autocommit each statement is
                    # its own transaction, so the share lock would be released
                    # before the INSERT and guard nothing (Codex ckpt-2). The
                    # explicit block holds it across the check and the write.
                    # psycopg3's `transaction()` issues a real BEGIN even on an
                    # autocommit connection, and commits on exit, so the lock's
                    # `finally` sees IDLE and does not roll the proof back.
                    #
                    # ⚠ The locked read is a CHECK, not the attribution: the row
                    # is attributed to `request_pair`, the credentials that
                    # actually produced the response.
                    with core_submission_lock(conn), conn.transaction():
                        if (
                            live_credential_ids(
                                conn,
                                operator_id=operator_id,
                                provider=provider_name,
                                environment=settings.etoro_env,
                            )
                            != request_pair
                        ):
                            # Loud, and it aborts the whole run rather than this
                            # instrument: the plaintext keys in hand belong to the
                            # previous account, so every REMAINING request would
                            # be made with them too.
                            raise _CredentialsRotatedMidBatch(
                                "etoro credentials rotated during the eligibility refresh batch; "
                                "the responses in flight were made with the previous pair"
                            )
                        record_core_eligibility_proof(
                            conn,
                            assessment=assessment,
                            instrument_id=stale.instrument_id,
                            operator_id=operator_id,
                            provider=provider_name,
                            environment=settings.etoro_env,
                            api_key_credential_id=request_pair[0],
                            user_key_credential_id=request_pair[1],
                            recorded_by=JOB_CORE_ELIGIBILITY_REFRESH,
                        )
                except _CredentialsRotatedMidBatch:
                    # ⚠ NOT swallowed by the per-instrument handler below. A
                    # rotation invalidates the plaintext keys every REMAINING
                    # request would use, so continuing would keep asking the old
                    # account. Propagates and fails the run.
                    raise
                except Exception as exc:  # noqa: BLE001 - see below
                    # ⚠ Broad by intent, and it does NOT rename the failure into a
                    # domain vocabulary -- the distinguisher the prevention log
                    # draws. Nothing synthesises an eligibility verdict from an
                    # exception: `record_core_eligibility_proof`'s own contract is
                    # that "a transport failure writes NOTHING ... absence of
                    # evidence stored as an observation turns 'we could not ask'
                    # into 'the broker said'".
                    last_error = exc
                    failed.append(stale.instrument_id)
                    logger.error(
                        "%s: instrument %s (%s) failed: %s: %s",
                        JOB_CORE_ELIGIBILITY_REFRESH,
                        stale.instrument_id,
                        stale.symbol or "?",
                        type(exc).__name__,
                        exc,
                    )
                else:
                    written += 1
                    if assessment.verdict != stale.prior_verdict:
                        transitions.append(
                            f"{stale.symbol or stale.instrument_id}:{stale.prior_verdict}->{assessment.verdict}"
                        )
                    # ⚠ Progress is published AS THE LOOP RUNS. `_tracked_job`'s
                    # failure branch does not populate these, so a late failure
                    # would otherwise hide proofs already committed.
                    tracker.row_count = written
                finally:
                    # ⚠ After EVERY attempt, success or not. A `continue` that
                    # skips the sleep turns a failing endpoint into an unspaced
                    # retry storm against a 20/min budget.
                    time.sleep(REQUEST_INTERVAL_S)

        note = (
            f"written={written} failed={len(failed)} deferred={scope.deferred_count} "
            f"proved={scope.proved_instrument_count}"
        )
        if transitions:
            note += " transitions=" + ",".join(transitions)
        if failed:
            # ⚠ A partial failure still reports SUCCESS, which is right for the
            # run and wrong as a freshness signal -- a permanently failing
            # instrument expires while runs stay green. The ids are in the note so
            # the condition is legible in `job_runs`; a per-instrument freshness
            # alarm belongs with the other ops-monitor staleness checks.
            note += " failed_ids=" + ",".join(str(i) for i in failed)
        if scope.deferred_count:
            logger.info(
                "%s: %d instrument(s) deferred to the next tick by the per-run cap",
                JOB_CORE_ELIGIBILITY_REFRESH,
                scope.deferred_count,
            )
        tracker.row_count = written
        tracker.note = note

        if written == 0 and last_error is not None:
            # ⚠ Re-raise the CAUSE, not a fresh RuntimeError: `_tracked_job`'s
            # classifier inspects it, and a generic wrapper turns an actionable
            # auth or rate-limit failure into INTERNAL_ERROR. A job that no-ops
            # and reports success is invisible to every automated check here.
            raise last_error


def strategy_autonomous_promotion() -> None:
    """Advance eligible strategies on policy authority (#2843).

    DB only.  No broker call and no external lane -- this decides WHO approved a
    stage promotion, not whether anything trades.  The evidence bars all live inside
    ``advance_strategy`` and this job relaxes none of them.

    ⚠⚠ ``autocommit=True`` IS LOAD-BEARING, not a default copied from a neighbour.
    ``run_autonomous_promotion_cycle`` opens one transaction per strategy, and on a
    transactional connection psycopg would make each of those a SAVEPOINT inside one
    outer transaction instead -- promotions would stop committing independently and
    the per-strategy allocator lock would be held for the whole cycle.  The service
    refuses a non-autocommit connection rather than trusting this call site.

    A per-strategy fault does not stop the other strategies (#3546 gap H); it is
    never swallowed either.  The run is recorded degraded with the fault count on
    the errors axis, and a cycle in which every strategy faulted re-raises, so a
    no-op stays distinguishable from success.
    """
    from app.services.strategy_autonomous_promotion import run_autonomous_promotion_cycle

    with _tracked_job(JOB_STRATEGY_AUTONOMOUS_PROMOTION) as tracker:
        with connect_job(autocommit=True) as conn:
            report = run_autonomous_promotion_cycle(conn, as_of=datetime.now(UTC))
        tracker.row_count = len(report.advanced)
        if report.errors:
            tracker.progress = JobProgress(errors={"strategy_fault": len(report.errors)})
        faulted = f" faulted={','.join(sid for sid, _ in report.errors)}" if report.errors else ""
        if report.skipped_reason is not None:
            tracker.note = f"skipped={report.skipped_reason} approval_mode={report.approval_mode}{faulted}"
            return
        # A cycle that advanced nothing must say WHY rather than report a bare zero.
        tracker.note = (
            f"advanced={len(report.advanced)} refused={len(report.refusals)} "
            f"codes={','.join(report.refusal_codes) or '-'}{faulted}"
        )


_BACKTEST_PROGRESS_FLUSH_SECONDS: Final = 5.0


class _BacktestProgressWriter:
    """Best-effort transient telemetry on a connection outside evidence work."""

    def __init__(
        self,
        conn: psycopg.Connection[Any],
        *,
        run_id: int,
        total_windows: int,
        already_complete: int,
    ) -> None:
        self._conn: psycopg.Connection[Any] | None = conn
        self._run_id = run_id
        self._total_windows = total_windows
        self._already_complete = already_complete
        self._completed = 0
        self._window_id: str | None = None
        self._last_flush = 0.0
        self._last_stage: tuple[object, ...] | None = None
        self._stage_started_at: float | None = None
        self._stage_started_seen = 0

    def start_window(self, window_id: str) -> None:
        self._window_id = window_id
        self._last_stage = None
        self._stage_started_at = None
        self._stage_started_seen = 0

    def __call__(self, event: object) -> None:
        from app.services.backtest_run import BacktestProgressEvent

        if not isinstance(event, BacktestProgressEvent) or self._conn is None:
            return
        stage = (
            event.phase,
            event.strategy_id,
            event.quarantine_arm,
            event.ambiguity_arm,
        )
        now = time.monotonic()
        stage_changed = stage != self._last_stage
        if stage_changed:
            self._stage_started_at = now
            self._stage_started_seen = event.series_seen
        elapsed_s = 0.0 if self._stage_started_at is None else max(0.0, now - self._stage_started_at)
        advanced = max(0, event.series_seen - self._stage_started_seen)
        rate_per_s = advanced / elapsed_s if elapsed_s > 0.0 and advanced > 0 else None
        remaining = None if event.series_total is None else max(0, event.series_total - event.series_seen)
        eta_s = remaining / rate_per_s if remaining is not None and rate_per_s is not None else None
        final_tick = event.series_total is not None and event.series_seen == event.series_total
        if not stage_changed and not final_tick and now - self._last_flush < _BACKTEST_PROGRESS_FLUSH_SECONDS:
            return
        payload = self._payload(
            active={
                "window_id": self._window_id,
                "phase": event.phase,
                "strategy_id": event.strategy_id,
                "quarantine_arm": event.quarantine_arm,
                "ambiguity_arm": event.ambiguity_arm,
                "series_seen": event.series_seen,
                "series_total": event.series_total,
                "work_unit": "members" if event.phase == "synthetic_control" else "series",
                "elapsed_s": elapsed_s,
                "rate_per_s": rate_per_s,
                "eta_s": eta_s,
                "control_seen": event.control_seen,
                "control_total": event.control_total,
            }
        )
        try:
            self._conn.execute(
                """
                UPDATE job_runs
                   SET progress_json = %(progress)s,
                       processed_count = %(processed)s,
                       target_count = %(target)s,
                       last_progress_at = now()
                 WHERE run_id = %(run_id)s AND status = 'running'
                """,
                {
                    "progress": Jsonb(payload),
                    "processed": event.series_seen,
                    "target": event.series_total,
                    "run_id": self._run_id,
                },
            )
        except Exception:
            # Telemetry happens after the job row exists and is never evidence.
            # Disabling it cannot turn committed or in-flight evidence into a
            # failure, and avoids repeated pool/lock pressure after one fault.
            logger.warning("strategy evidence progress telemetry disabled after write failure", exc_info=True)
            self.close()
            return
        self._last_flush = now
        self._last_stage = stage

    def record_window_commit(self, *, rows_written: int, completed: int) -> bool:
        """Publish only a checkpoint the evidence connection already committed."""
        if self._conn is None:
            return False
        self._completed = completed
        try:
            self._conn.execute(
                """
                UPDATE job_runs
                   SET row_count = %(rows)s,
                       progress_json = %(progress)s,
                       processed_count = 0,
                       target_count = NULL,
                       last_progress_at = now()
                 WHERE run_id = %(run_id)s AND status = 'running'
                """,
                {
                    "rows": rows_written,
                    "progress": Jsonb(self._payload(active=None)),
                    "run_id": self._run_id,
                },
            )
        except Exception:
            logger.warning("strategy evidence checkpoint telemetry disabled after write failure", exc_info=True)
            self.close()
            return False
        return True

    def _payload(self, *, active: Mapping[str, object] | None) -> dict[str, object]:
        return {
            "candidates_seen": self._total_windows,
            "outcomes": {
                "already_complete": self._already_complete,
                "completed": self._completed,
            },
            "errors": {},
            "active": None if active is None else dict(active),
        }

    def close(self) -> None:
        conn, self._conn = self._conn, None
        if conn is None:
            return
        try:
            conn.close()
        except Exception:
            logger.warning("failed to close strategy evidence progress connection", exc_info=True)


def _open_backtest_progress_writer(
    *,
    run_id: int,
    total_windows: int,
    already_complete: int,
) -> _BacktestProgressWriter | None:
    if run_id <= 0:
        return None
    try:
        # One short-lived connection for the refresh, not one connection per
        # heartbeat. Tight SQL/lock bounds make telemetry unable to queue behind
        # the evidence writer or amplify a saturated connection pool.
        conn = connect_job(
            autocommit=True,
            connect_timeout=3,
            options="-c statement_timeout=2000 -c lock_timeout=500",
        )
    except Exception:
        logger.warning("strategy evidence progress telemetry unavailable", exc_info=True)
        return None
    return _BacktestProgressWriter(
        conn,
        run_id=run_id,
        total_windows=total_windows,
        already_complete=already_complete,
    )


def strategy_backtest_run(params: Mapping[str, Any]) -> None:
    """Persist criterion 9's arm pairs for every runnable strategy (#2394 §3.2).

    DB-only (no external I/O): reads the frozen corpus selected by
    ``backtest_run.BACKTEST_UNIVERSE`` and stamps its matching corpus version;
    writes ``strategy_results`` / ``strategy_results_store`` +
    ``strategy_holdout_accesses`` through ``result_ledger``. It touches no
    broker path and no live-data path.

    ⚠⚠ ONE INVOCATION IS THE WHOLE STRATEGY SET. Criterion 6's Deflated Sharpe
    deflates by the variance of Sharpes ACROSS the measured trials, and
    ``deflated_sharpe.MIN_MEASURED_TRIALS`` is 2 — so a per-strategy run writes
    rows the gate refuses with ``deflated_sharpe_not_computed``, a refusal no
    re-run of that one strategy can clear. ``strategy_id`` narrows the set for a
    debugging run and the report then DECLARES the deflation absent with its
    reason.

    Honoured params (declared in ``MANUAL_TRIGGER_JOB_METADATA``):

    * ``strategy_id`` (enum) — narrow to one runnable strategy. See above.
    * ``holdout_purpose`` / ``holdout_accessed_by`` (string) — REQUIRED TOGETHER
      and non-empty, or the withheld side is neither computed nor written (§4).
      ``ParamMetadata`` has no conditional model, so the pairing is checked in
      the service body before any corpus work.
    * ``trial_register_version`` (string) — optional assertion. A run cannot
      silently deflate against a register that has moved.
    * ``evidence_window`` (enum) — one pinned recent-evidence window. Raw dates
      are never accepted; selecting one also requires the audited hold-out pair.
    * ``refresh_recent`` (bool) — complete every missing pinned recent window.
      Each window commits independently, so a killed process resumes at the
      next missing identity. Existing evidence is immutable and skipped.
    * ``synthetic_control`` (bool) — compute §9's random-entry cohort per arm
      and store it, closing ``synthetic_control_not_run`` (#2601). ⚠ REFUSED in
      combination with ``refresh_recent``: that path runs every pinned window in
      one invocation, so a control there would multiply the run's dominant cost
      by the window count. Ask for one window at a time via ``evidence_window``.

    ⚠ ``row_count`` is RESULT ROWS written. Zero is never a success here: the
    service raises if a runnable strategy produced no row, because an absent row
    indexes to nothing and a short write would otherwise read as a clean run.

    ⚠ NOT autocommit, unlike ``strategy_signal_scan``. ``result_ledger``'s pair
    writers own their own ``conn.transaction()`` and their whole claim is that
    the lone-arm state is unreachable; on an autocommit connection the first
    insert of a pair would commit before the second failed.
    """
    from app.services.backtest_run import run_backtest
    from app.services.strategy_recent_evidence import RECENT_EVIDENCE_WINDOWS, recent_evidence_window

    with _tracked_job(JOB_STRATEGY_BACKTEST_RUN) as tracker:
        refresh_recent = params.get("refresh_recent") is True
        evidence_window_id = _optional_str(params.get("evidence_window"))
        synthetic_control = params.get("synthetic_control") is True
        if refresh_recent and (evidence_window_id is not None or _optional_str(params.get("strategy_id")) is not None):
            raise ValueError("refresh_recent cannot be combined with evidence_window or strategy_id")
        if refresh_recent and synthetic_control:
            # ⚠ REFUSED, not ignored. `refresh_recent` runs every pinned window
            # in one invocation and the control is the run's dominant cost, so
            # honouring it here would multiply that by the window count; and
            # silently dropping it would hand back rows that say
            # `synthetic_control_not_run` to an operator who asked for one.
            raise ValueError(
                "refresh_recent cannot be combined with synthetic_control — the control is a per-arm cohort and "
                "this path runs every pinned window; ask for one window at a time through evidence_window"
            )
        if evidence_window_id is not None:
            recent_evidence_window(evidence_window_id)
        with connect_job() as conn:
            if refresh_recent:
                complete, partial = _recent_evidence_completion(conn)
                # That census reads the strategy result relations and so opened
                # this connection's transaction. Close it here: `run_backtest`
                # refuses `release_read_locks` on a connection that is already in
                # one, precisely so it can never discard a caller's pending work.
                conn.rollback()
                if partial:
                    raise RuntimeError(
                        "recent evidence contains partial immutable windows "
                        f"{sorted(partial)}; operator repair is required before a safe resume"
                    )
                rows_written = 0
                newly_completed = 0
                progress_writer = _open_backtest_progress_writer(
                    run_id=tracker.run_id,
                    total_windows=len(RECENT_EVIDENCE_WINDOWS),
                    already_complete=len(complete),
                )
                try:
                    for window_id, item in RECENT_EVIDENCE_WINDOWS.items():
                        if window_id in complete:
                            continue
                        if progress_writer is not None:
                            progress_writer.start_window(window_id)
                        report = run_backtest(
                            conn,
                            holdout_purpose=_optional_str(params.get("holdout_purpose")),
                            holdout_accessed_by=_optional_str(params.get("holdout_accessed_by")),
                            trial_register_version=_optional_str(params.get("trial_register_version")),
                            evidence_window_id=window_id,
                            progress=progress_writer,
                            release_read_locks=True,
                        )
                        # A window is the restart boundary. The ledger identities
                        # are immutable, so keeping earlier windows uncommitted
                        # would make an hours-long refresh start from zero.
                        # ⚠ A no-op since #2628 — `run_backtest` now commits its
                        # own write phase — and kept because it is the statement
                        # of that boundary and holds if the flag is ever dropped.
                        conn.commit()
                        rows_written += report.rows_written
                        newly_completed += 1
                        tracker.row_count = rows_written
                        tracker.progress = JobProgress(
                            candidates_seen=len(RECENT_EVIDENCE_WINDOWS),
                            outcomes={
                                "already_complete": len(complete),
                                "completed": newly_completed,
                            },
                        )
                        checkpoint_recorded = progress_writer is not None and progress_writer.record_window_commit(
                            rows_written=rows_written,
                            completed=newly_completed,
                        )
                        if tracker.run_id and not checkpoint_recorded:
                            # Fallback after telemetry connection failure. This
                            # runs only after the evidence commit and therefore
                            # cannot expose a partial immutable window.
                            conn.execute(
                                """
                                UPDATE job_runs
                                SET row_count = %(rows)s,
                                    progress_json = %(progress)s,
                                    last_progress_at = now()
                                WHERE run_id = %(run_id)s AND status = 'running'
                                """,
                                {
                                    "rows": rows_written,
                                    "progress": Jsonb(tracker.progress.as_json()),
                                    "run_id": tracker.run_id,
                                },
                            )
                            conn.commit()
                finally:
                    if progress_writer is not None:
                        progress_writer.close()
                tracker.row_count = rows_written
                tracker.progress = JobProgress(
                    candidates_seen=len(RECENT_EVIDENCE_WINDOWS),
                    outcomes={
                        "already_complete": len(complete),
                        "completed": newly_completed,
                    },
                )
                tracker.note = (
                    "all pinned recent evidence was already complete"
                    if newly_completed == 0
                    else f"completed {newly_completed} missing recent evidence window(s)"
                )
                return
            progress_writer = _open_backtest_progress_writer(
                run_id=tracker.run_id,
                total_windows=1,
                already_complete=0,
            )
            if progress_writer is not None:
                progress_writer.start_window(evidence_window_id or "in_sample")
            try:
                report = run_backtest(
                    conn,
                    strategy_id=_optional_str(params.get("strategy_id")),
                    holdout_purpose=_optional_str(params.get("holdout_purpose")),
                    holdout_accessed_by=_optional_str(params.get("holdout_accessed_by")),
                    trial_register_version=_optional_str(params.get("trial_register_version")),
                    evidence_window_id=evidence_window_id,
                    synthetic_control=synthetic_control,
                    progress=progress_writer,
                    release_read_locks=True,
                )
                tracker.row_count = report.rows_written
                if report.control_refusals:
                    # ⚠ ON THE JOB ROW AND NOT ONLY IN THE LOG (#2778). The
                    # `refresh_recent` refusal above exists so an operator who
                    # asked for a control never silently gets rows saying
                    # `synthetic_control_not_run`; a scale refusal is discovered
                    # mid-run rather than up front, so it cannot be refused
                    # up front — but it must not be silent either.
                    refused = ", ".join(sorted(report.control_refusals))
                    tracker.note = (
                        f"the synthetic-control scale gate refused {len(report.control_refusals)} arm(s) "
                        f"({refused}); their rows carry synthetic_control_not_run and the rest of the run stands"
                    )
                if progress_writer is not None:
                    progress_writer.record_window_commit(rows_written=report.rows_written, completed=1)
            finally:
                if progress_writer is not None:
                    progress_writer.close()


def _recent_evidence_completion(
    conn: psycopg.Connection[Any],
) -> tuple[set[str], set[str]]:
    """Return structurally complete and partial pinned recent windows.

    Expected result versions use the writer's complete immutable identity.
    Counting dates alone could mistake stale cost, corpus or rule-set rows for
    current evidence.
    """
    from app.services.backtest_run import (
        BACKTEST_UNIVERSE,
        RESULT_SCOPE,
        corpus_version_for,
        load_corpus,
        runnable_strategies,
    )
    from app.services.cost_model import COST_MODEL_ID
    from app.services.equity_curve import BENCHMARK_RULE_ID, SIZING_RULE_ID
    from app.services.outcome_resolver import RULE_SET_VERSION as OUTCOME_RULE_SET_VERSION
    from app.services.position_builder import RULE_SET_VERSION as POSITION_RULE_SET_VERSION
    from app.services.research_price_structure_store import (
        QUARANTINE_ARMS,
        QUARANTINE_RULE_SET_VERSION,
        QuarantineArm,
    )
    from app.services.strategy_manifest import STRATEGY_MANIFEST
    from app.services.strategy_recent_evidence import RECENT_EVIDENCE_WINDOWS
    from app.services.strategy_result import (
        AMBIGUITY_ARMS,
        METRIC_AXIS_RULE_VERSION,
        TOTAL_RETURN_BASIS,
        AmbiguityArm,
        ResultIdentity,
        metric_axis_sha256,
    )
    from app.services.strategy_result_ambiguity import AMBIGUITY_RULE_VERSION
    from app.services.strategy_result_universe import record_sha256

    runnable, _excluded = runnable_strategies()
    expected: dict[str, set[str]] = {}
    for window_id, item in RECENT_EVIDENCE_WINDOWS.items():
        corpus = load_corpus(conn, universe_basis=BACKTEST_UNIVERSE, evaluation_window=item.window)
        axis = corpus.axis
        opportunity_digest = record_sha256(corpus.opportunity_records["hold_out"])
        versions: set[str] = set()
        for strategy_id in runnable:
            entry = STRATEGY_MANIFEST[strategy_id]
            strategy_version = entry.identity(universe=BACKTEST_UNIVERSE, cost_model_id=COST_MODEL_ID).version
            for ambiguity_arm in AMBIGUITY_ARMS:
                for quarantine_arm in QUARANTINE_ARMS:
                    versions.add(
                        ResultIdentity(
                            strategy_id=strategy_id,
                            strategy_version=strategy_version,
                            result_scope=RESULT_SCOPE,
                            namespace="hold_out",
                            ambiguity_arm=cast(AmbiguityArm, ambiguity_arm),
                            quarantine_arm=cast(QuarantineArm, quarantine_arm),
                            sizing_rule=SIZING_RULE_ID,
                            benchmark_rule=BENCHMARK_RULE_ID,
                            cost_model_id=COST_MODEL_ID,
                            corpus_version=corpus_version_for(BACKTEST_UNIVERSE),
                            window_start=item.window.start,
                            window_end=item.window.end,
                            position_rule_set_version=POSITION_RULE_SET_VERSION,
                            outcome_rule_set_version=OUTCOME_RULE_SET_VERSION,
                            input_rule_set_version=QUARANTINE_RULE_SET_VERSION,
                            return_basis=TOTAL_RETURN_BASIS,
                            ambiguity_rule_version=AMBIGUITY_RULE_VERSION,
                            metric_axis_rule_version=METRIC_AXIS_RULE_VERSION,
                            metric_axis_dates=axis,
                            metric_axis_start=axis[0],
                            metric_axis_end=axis[-1],
                            metric_axis_digest=metric_axis_sha256(axis),
                            opportunity_set_digest=opportunity_digest,
                            evidence_window_id=window_id,
                        ).version
                    )
        expected[window_id] = versions

    all_versions = [version for versions in expected.values() for version in versions]
    existing = {
        str(row[0])
        for row in conn.execute(
            "SELECT result_version FROM strategy_results_store WHERE result_version = ANY(%s)",
            (all_versions,),
        ).fetchall()
    }
    complete = {window_id for window_id, versions in expected.items() if versions and versions <= existing}
    partial = {
        window_id for window_id, versions in expected.items() if versions & existing and not versions <= existing
    }
    return complete, partial


def _optional_str(value: object) -> str | None:
    """A params value as a non-empty string, or ``None``.

    ⚠ A BLANK IS ``None`` AND NOT ``""``. The #2286 shape: a present-but-empty
    field passes a presence check, and here that would let a hold-out run start
    with an audit record whose purpose is the empty string. The service refuses
    a half-supplied pair, so this collapses "absent" and "blank" into the one
    state it can judge.
    """
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def exchanges_metadata_refresh() -> None:
    """Refresh ``exchanges.description`` from eToro's exchanges endpoint.

    Weekly cron — eToro's exchange catalogue rarely churns (~tens of
    rows; new exchange ids land maybe a few times a year). Operator-
    curated columns (``country``, ``asset_class``) are left alone; only
    ``description`` is upserted from the API.

    See ``app.services.exchanges.refresh_exchanges_metadata`` for the
    upsert semantics and the no-clobber-on-empty guard.
    """
    creds = _load_etoro_credentials(JOB_EXCHANGES_METADATA_REFRESH)
    if creds is None:
        _record_prereq_skip(JOB_EXCHANGES_METADATA_REFRESH, "etoro credentials missing")
        return
    api_key, user_key = creds

    with _tracked_job(JOB_EXCHANGES_METADATA_REFRESH) as tracker:
        with (
            EtoroMarketDataProvider(api_key=api_key, user_key=user_key, env=settings.etoro_env) as provider,
            connect_job() as conn,
        ):
            summary = refresh_exchanges_metadata(provider, conn)
            tracker.row_count = summary.inserted + summary.description_updated
            logger.info(
                "exchanges_metadata_refresh complete: fetched=%d inserted=%d description_updated=%d",
                summary.fetched,
                summary.inserted,
                summary.description_updated,
            )


def etoro_lookups_refresh() -> None:
    """Refresh ``etoro_instrument_types`` + ``etoro_stocks_industries``
    reference tables from eToro's public lookup endpoints.

    Weekly cron — both catalogues rarely churn (a few rows added
    per year at most). The refresh is bounded (10s of rows total)
    so it doesn't compete with the universe sync. See
    ``app.services.etoro_lookups.refresh_etoro_lookups`` for the
    upsert semantics.
    """
    creds = _load_etoro_credentials(JOB_ETORO_LOOKUPS_REFRESH)
    if creds is None:
        _record_prereq_skip(JOB_ETORO_LOOKUPS_REFRESH, "etoro credentials missing")
        return
    api_key, user_key = creds

    with _tracked_job(JOB_ETORO_LOOKUPS_REFRESH) as tracker:
        with (
            EtoroMarketDataProvider(api_key=api_key, user_key=user_key, env=settings.etoro_env) as provider,
            connect_job() as conn,
        ):
            summary = refresh_etoro_lookups(provider, conn)
            tracker.row_count = (
                summary.instrument_types_inserted
                + summary.instrument_types_updated
                + summary.industries_inserted
                + summary.industries_updated
            )
            logger.info(
                "etoro_lookups_refresh complete: types=%d/%d/%d industries=%d/%d/%d (fetched/inserted/updated)",
                summary.instrument_types_fetched,
                summary.instrument_types_inserted,
                summary.instrument_types_updated,
                summary.industries_fetched,
                summary.industries_inserted,
                summary.industries_updated,
            )


def daily_tax_reconciliation() -> None:
    """Fetch the cover instances tax characters read, observe the held funds, apply the reviewed fund determinations,
    then run statutory matching over the effective generation of tax evidence, on demand (#3616 slices 3d-3a Design 1,
    3d-3c-1, 3d-3c-2, 3d-2 Design 10).

    ``tax_broker_evidence_refresh`` runs the same four steps after each evidence run; this is the on-demand invoker.
    Idempotent: a stored cover is not fetched again, and a run already stored for the inputs is returned as it stands.
    Matching runs after a failed cover, fund or determination step; the job fails on any of those failing, a refusal
    or an exception.
    """
    with _tracked_job(JOB_DAILY_TAX_RECONCILIATION) as tracker:
        cover_failure, cover_note = _run_cover_refresh_step()
        fund_failure, fund_note, fund_observed_at = _run_fund_evidence_step()
        det_failure, det_note = _run_fund_determination_step(fund_observed_at, tracker.run_id or None)
        failure, note = _run_tax_matching_step()
        notes = f"{cover_note}; {fund_note}; {det_note}; {note}"
        tracker.note = notes
        if any(f is not None for f in (cover_failure, fund_failure, det_failure, failure)):
            raise RuntimeError(f"daily_tax_reconciliation failed: {notes}")


def attribution_summary_job() -> None:
    """Compute and persist attribution summaries for all configured windows."""
    with _tracked_job(JOB_ATTRIBUTION_SUMMARY) as tracker:
        with connect_job() as conn:
            total_positions = 0
            for window in SUMMARY_WINDOWS:
                summary = compute_attribution_summary(conn, window)
                persist_attribution_summary(conn, summary)
                total_positions = max(total_positions, summary.positions_attributed)
                logger.info(
                    "attribution_summary: window=%dd positions=%d avg_alpha=%.4f",
                    window,
                    summary.positions_attributed,
                    float(summary.avg_model_alpha_pct or 0),
                )
            conn.commit()
            tracker.row_count = total_positions


def weekly_report() -> None:
    """Generate and persist the weekly performance report."""
    from app.services.reporting import generate_weekly_report, persist_report_snapshot

    with _tracked_job(JOB_WEEKLY_REPORT) as tracker:
        # Period: previous Monday through Sunday
        today = datetime.now(tz=UTC).date()
        # Saturday run → report covers Mon–Sun of the week just ended
        period_end = today - timedelta(days=(today.weekday() + 1) % 7)  # last Sunday
        period_start = period_end - timedelta(days=6)  # Monday of that week

        with connect_job() as conn:
            # The report's tax reserve reads the effective tax matching run, so the whole report is one
            # REPEATABLE READ snapshot; the only write after generation is the snapshot insert.
            conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
            report = generate_weekly_report(conn, period_start, period_end)
            persist_report_snapshot(
                conn,
                report_type="weekly",
                period_start=period_start,
                period_end=period_end,
                snapshot=report,
            )
            conn.commit()
        tracker.row_count = 1


def monthly_report() -> None:
    """Generate and persist the monthly performance report."""
    from app.services.reporting import generate_monthly_report, persist_report_snapshot

    with _tracked_job(JOB_MONTHLY_REPORT) as tracker:
        # Period: previous full calendar month
        today = datetime.now(tz=UTC).date()
        period_end = today.replace(day=1) - timedelta(days=1)  # last day of prev month
        period_start = period_end.replace(day=1)  # first day of prev month

        with connect_job() as conn:
            # The report's tax reserve reads the effective tax matching run, so the whole report is one
            # REPEATABLE READ snapshot; the only write after generation is the snapshot insert.
            conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
            report = generate_monthly_report(conn, period_start, period_end)
            persist_report_snapshot(
                conn,
                report_type="monthly",
                period_start=period_start,
                period_end=period_end,
                snapshot=report,
            )
            conn.commit()
        tracker.row_count = 1


def seed_cost_models() -> None:
    """Scheduled job: refresh cost_model rows from current quotes."""
    from app.services.transaction_cost import seed_cost_models_from_quotes

    with _tracked_job(JOB_SEED_COST_MODELS) as tracker:
        with connect_job() as conn:
            result = seed_cost_models_from_quotes(conn)
            conn.commit()
        tracker.row_count = result["processed"]
        logger.info(
            "seed_cost_models: processed=%d skipped=%d",
            result["processed"],
            result["skipped"],
        )


def orchestrator_full_sync() -> None:
    """Scheduled job: full DAG sync via the orchestrator.

    Replaces 12 legacy cron triggers removed in Phase 4. Runs
    `run_sync(FULL, trigger='scheduled')` which plans, executes, and
    finalizes synchronously in this worker thread. Any layer failure
    is recorded in `sync_runs` / `sync_layer_progress`; the
    `_safe_run_and_finalize` wrapper ensures the partial unique index
    gate always releases, even on crash.

    #1078 — admin control hub PR6. Listener-dispatched manual_job
    runs (operator clicks Iterate / Full-wash on the
    `orchestrator_full_sync` row) plumb `(linked_request_id, mode)`
    via the invoker contextvar so `_start_sync_run`'s fence-check can
    bypass on `mode='full_wash'` (the run IS the fence holder).
    Scheduled fires + tests pass `(None, None)` → defaults apply.
    """
    from app.jobs.runtime import consume_invoker_request_context
    from app.services.sync_orchestrator import SyncScope, run_sync

    linked_request_id, request_mode = consume_invoker_request_context()
    logger.info("orchestrator_full_sync: starting")
    result = run_sync(
        SyncScope.full(),
        trigger="scheduled",
        linked_request_id=linked_request_id,
        request_mode=request_mode,
    )
    logger.info(
        "orchestrator_full_sync complete: sync_run_id=%d outcomes=%d",
        result.sync_run_id,
        len(result.outcomes),
    )


def orchestrator_high_frequency_sync() -> None:
    """Scheduled job: refresh portfolio_sync + fx_rates every 5 minutes
    via the orchestrator. Runs `run_sync(HIGH_FREQUENCY, trigger='scheduled')`.

    The orchestrator's partial unique index gate ensures this cannot
    overlap with a still-running FULL sync — it returns early via
    SyncAlreadyRunning, which this wrapper catches and logs.
    """
    from app.jobs.runtime import consume_invoker_request_context
    from app.services.sync_orchestrator import (
        SyncAlreadyRunning,
        SyncScope,
        run_sync,
    )

    linked_request_id, request_mode = consume_invoker_request_context()
    try:
        result = run_sync(
            SyncScope.high_frequency(),
            trigger="scheduled",
            linked_request_id=linked_request_id,
            request_mode=request_mode,
        )
        logger.info(
            "orchestrator_high_frequency_sync complete: sync_run_id=%d outcomes=%d",
            result.sync_run_id,
            len(result.outcomes),
        )
    except SyncAlreadyRunning as exc:
        logger.info(
            "orchestrator_high_frequency_sync skipped: sync %s already running",
            exc.active_sync_run_id,
        )


def pg_size_sample() -> None:
    """Daily on-disk DB-size snapshot for the db_size_growth_7d trend (#1564).

    Upserts one row per calendar day into ``pg_size_sample`` keyed on
    ``sampled_on`` — a same-day re-run / boot catch-up refreshes the value
    rather than duplicating. ``pg_database_size(current_database())`` is the
    authoritative on-disk size (same source as ``_q_db_size`` + the pre-push
    bloat-warn hook). The INSERT body itself is empty-DB safe; the job is
    non-exempt from the universal bootstrap gate, so dispatch is deferred until
    bootstrap completes on a fresh install (no trend to track pre-bootstrap
    anyway). The ``with connect_job()`` block commits on clean exit.
    """
    with _tracked_job(JOB_PG_SIZE_SAMPLE), connect_job() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO pg_size_sample (sampled_on, db_size_bytes) "
                "VALUES (CURRENT_DATE, pg_database_size(current_database())) "
                "ON CONFLICT (sampled_on) DO UPDATE "
                "  SET db_size_bytes = EXCLUDED.db_size_bytes, sampled_at = NOW()"
            )
        logger.info("pg_size_sample: recorded daily db_size snapshot")


def raw_data_retention_sweep() -> None:
    """Daily compaction + age-based sweep across every registered
    raw-data source (#268 follow-up Plan A PR 3).

    Two phases per source:

    - **Compaction** (expensive, content-hash scan). Runs only when
      ``last_compacted_at`` is older than ``COMPACTION_STALENESS``
      (7 days) or NULL. Without this throttle the job rehashes
      225 GB daily.
    - **Sweep** (cheap, mtime glob). Runs every day per source.
      No-op when policy.max_age_days is None.

    Dry-run mode (``settings.raw_retention_dry_run=True`` by default):
    logs counts, makes zero filesystem mutations, does NOT update
    ``raw_persistence_state``. Operator flips the flag after
    observing one dry-run cycle's output.

    Observability: per-source structured log lines cover source,
    phase (compact/sweep), files_deleted, bytes_reclaimed. Job-level
    row lands in ``job_runs`` via ``_tracked_job``.

    ``catch_up_on_boot=False`` at the schedule registration so
    restarts don't trigger an unnecessary rehash.
    """
    from app.services.raw_persistence import (
        _RETENTION_POLICY,
        compact_source,
        load_state,
        needs_compaction,
        sweep_source,
        update_compaction_state,
        update_sweep_state,
    )

    dry_run = settings.raw_retention_dry_run
    with _tracked_job(JOB_RAW_DATA_RETENTION_SWEEP) as tracker:
        total_deleted = 0
        total_bytes = 0

        with connect_job() as conn:
            for source in _RETENTION_POLICY:
                # --- Compaction phase (throttled by staleness) ---
                # A compaction error MUST NOT skip the sweep phase
                # for the same source — they are independent
                # operations. Bug caught in pre-merge review: the
                # earlier `continue` on compaction raise silently
                # suppressed every subsequent sweep for recurring
                # compaction errors, defeating retention.
                state = load_state(conn, source)
                if needs_compaction(state):
                    try:
                        result = compact_source(source, dry_run=dry_run)
                        if not dry_run:
                            update_compaction_state(conn, source, result)
                        logger.info(
                            "raw_data_retention_sweep: source=%s phase=compact "
                            "scanned=%d deleted=%d reclaimed=%d elapsed=%.2f "
                            "dry_run=%s",
                            source,
                            result.files_scanned,
                            result.files_deleted,
                            result.bytes_reclaimed,
                            result.elapsed_seconds,
                            dry_run,
                        )
                        total_deleted += result.files_deleted
                        total_bytes += result.bytes_reclaimed
                    except Exception:
                        logger.exception(
                            "raw_data_retention_sweep: compact raised for source=%s — "
                            "sweep phase still runs for this source",
                            source,
                        )

                # --- Sweep phase (daily, cheap, independent of compaction) ---
                try:
                    sweep = sweep_source(source, dry_run=dry_run)
                except Exception:
                    logger.exception(
                        "raw_data_retention_sweep: sweep raised for source=%s",
                        source,
                    )
                    continue
                if not dry_run:
                    update_sweep_state(conn, source)
                logger.info(
                    "raw_data_retention_sweep: source=%s phase=sweep deleted=%d reclaimed=%d elapsed=%.2f dry_run=%s",
                    source,
                    sweep.files_deleted,
                    sweep.bytes_reclaimed,
                    sweep.elapsed_seconds,
                    dry_run,
                )
                total_deleted += sweep.files_deleted
                total_bytes += sweep.bytes_reclaimed

        tracker.row_count = total_deleted
        logger.info(
            "raw_data_retention_sweep complete: total_deleted=%d total_bytes_reclaimed=%d dry_run=%s",
            total_deleted,
            total_bytes,
            dry_run,
        )


def filing_events_skip_tier_cleanup() -> None:
    """One-shot retroactive delete of skip-tier ``filing_events`` rows
    (#1013 — #1011 PR2). Manual-trigger-only.

    Thin scheduler-side wrapper around
    :func:`app.services.filing_events_cleanup.cleanup_skip_tier_filing_events`.
    The service owns transaction shape (autocommit conn + per-batch
    ``with conn.transaction()``); this wrapper only adds job-runs
    telemetry. Idempotent: a drained DB deletes 0 rows on a re-run.
    """
    from app.services.filing_events_cleanup import cleanup_skip_tier_filing_events

    with _tracked_job(JOB_FILING_EVENTS_SKIP_TIER_CLEANUP) as tracker:
        summary = cleanup_skip_tier_filing_events()
        tracker.row_count = summary.total_deleted
        logger.info(
            "filing_events_skip_tier_cleanup complete: deleted=%d batches=%d by_form_type=%s",
            summary.total_deleted,
            summary.batches,
            dict(sorted(summary.by_form_type.items(), key=lambda kv: kv[1], reverse=True)),
        )


def populate_canonical_redirects() -> None:
    """Bind ``.RTH`` operational-duplicate variants to their canonical
    base instrument (#819). Manual-trigger-only.

    Thin scheduler-side wrapper around
    :func:`app.services.canonical_instrument_redirects.populate_canonical_redirects_job`.
    The service owns the connection + commit; this wrapper only adds
    job-runs telemetry. Without it the manual-dispatch prelude's
    ``running`` job_runs row has no finaliser and orphans forever
    (found 2026-06-11 on the job's first-ever successful trigger:
    run 6994 stuck ``running`` after the body completed in <1s).
    ``row_count`` = redirects newly set this run (idempotent re-run
    reports 0 with the bindings counted as already-correct).
    """
    from app.services.canonical_instrument_redirects import (
        populate_canonical_redirects_job,
    )

    with _tracked_job(JOB_POPULATE_CANONICAL_REDIRECTS) as tracker:
        stats = populate_canonical_redirects_job()
        tracker.row_count = stats.redirects_set


def raw_payload_retention_sweep(params: Mapping[str, Any]) -> None:
    """Null parsed 10-K / 8-K ``primary_doc`` payloads after recording
    SHA-256 (#1014). Manual-trigger-only.

    Thin scheduler-side wrapper around
    :func:`app.services.raw_payload_retention.sweep_raw_payloads`. The
    service owns transaction shape (autocommit conn + per-batch
    ``with conn.transaction()``); this wrapper only adds job-runs
    telemetry. Idempotent: a drained DB sweeps 0 rows.

    Honoured params (declared in ``MANUAL_TRIGGER_JOB_METADATA``):

    * ``dry_run`` (bool, default TRUE) — count + byte-total only, zero
      writes. Deliberate safety default for a destructive job: the
      operator reads the dry-run figures, then re-triggers with
      ``dry_run=false`` (mirrors the raw_data_retention_sweep posture).
    """
    from app.services.raw_payload_retention import (
        DEFAULT_VERIFIED_SWEEP_STATUSES,
        sweep_raw_payloads,
        sweep_verified,
    )

    dry_run = bool(params.get("dry_run", True))
    if params.get("verified"):
        # #3899 verified arm (spec D2): DEF 14A / PRE 14A only, each body re-fetched
        # and hash-matched before it is nulled. The jobs process holds the
        # cross-process SEC rate gate, which is why this runs here, not in a script.
        from app.config import settings
        from app.providers.implementations.sec_edgar import SecFilingsProvider

        with _tracked_job(JOB_RAW_PAYLOAD_RETENTION_SWEEP) as tracker:
            with SecFilingsProvider(user_agent=settings.sec_user_agent) as provider:
                verified = sweep_verified(
                    fetch_text=provider.fetch_document_text,
                    # Default only when omitted: an explicit empty list must reach
                    # sweep_verified's validation, never widen to the default.
                    statuses=(
                        DEFAULT_VERIFIED_SWEEP_STATUSES if params.get("statuses") is None else list(params["statuses"])
                    ),
                    max_rows=int(params.get("max_rows") or 5000),
                    max_seconds=float(params.get("max_seconds") or 1800),
                    after=str(params.get("after") or ""),
                    dry_run=dry_run,
                )
            tracker.row_count = verified.outcomes.get("swept", 0)
            logger.info(
                "raw_payload_retention_sweep verified: dry_run=%s statuses=%s eligible=%s attempted=%d "
                "outcomes=%s bytes_reclaimed=%d complete=%s last=%s unswept=%s",
                verified.dry_run,
                verified.statuses,
                verified.eligible_rows,
                verified.attempted,
                verified.outcomes,
                verified.bytes_reclaimed,
                verified.complete,
                verified.last_accession,
                verified.unswept,
            )
        return

    with _tracked_job(JOB_RAW_PAYLOAD_RETENTION_SWEEP) as tracker:
        summary = sweep_raw_payloads(dry_run=dry_run)
        tracker.row_count = summary.rows_swept
        logger.info(
            "raw_payload_retention_sweep complete: rows_swept=%d batches=%d bytes_reclaimed=%d by_source=%s dry_run=%s",
            summary.rows_swept,
            summary.batches,
            summary.bytes_reclaimed,
            dict(sorted(summary.by_source.items(), key=lambda kv: kv[1], reverse=True)),
            summary.dry_run,
        )


def thesis_dq_audit() -> None:
    """Nightly full-population DQ scan of stored theses (#2014).

    Thin wrapper around
    :func:`app.services.thesis_dq_audit.compute_thesis_dq_report` —
    read-only, no writes beyond job_runs telemetry. ``row_count`` is the
    total violation+flag+candidate count (info classes excluded) so ops
    health / /system/jobs surfaces the number without a new table.
    Findings themselves are served compute-on-read via
    ``GET /theses/dq-audit``.
    """
    from app.services.thesis_dq_audit import compute_thesis_dq_report

    with _tracked_job(JOB_THESIS_DQ_AUDIT) as tracker:
        with connect_job() as conn:
            report = compute_thesis_dq_report(conn)
        tracker.row_count = report.total_violations
        summary = ", ".join(f"{k}={v}" for k, v in sorted(report.class_counts.items())) or "clean"
        if report.total_violations:
            logger.warning(
                "thesis_dq_audit: %d violation(s) across %d theses — %s",
                report.total_violations,
                report.scanned,
                summary,
            )
        else:
            logger.info("thesis_dq_audit: clean — scanned=%d (%s)", report.scanned, summary)


def thesis_break_scan() -> None:
    """Nightly machine-checkable break-predicate scan (#2012).

    Thin wrapper around
    :func:`app.services.thesis_break_scan.run_thesis_break_scan`.
    ``row_count`` is the number of break events EMITTED this run (0 on a
    healthy night — every fire costs a re-thesis, so a quiet scan is the
    steady state). The full census (baseline states, eval statuses,
    sector-gated count) lands in the tracker note for /system/jobs.
    """
    from app.services.thesis_break_scan import run_thesis_break_scan

    with _tracked_job(JOB_THESIS_BREAK_SCAN) as tracker:
        with connect_job() as conn:
            report = run_thesis_break_scan(conn)
        tracker.row_count = report.fired
        states = ", ".join(f"{k}={v}" for k, v in sorted(report.state_counts.items())) or "none"
        evals = ", ".join(f"{k}={v}" for k, v in sorted(report.eval_counts.items())) or "none"
        tracker.note = (
            f"theses={report.scanned_theses} predicates={report.predicates_total} "
            f"inserted={report.predicates_inserted} sector_gated={report.sector_gated} "
            f"fired={report.fired}; states: {states}; evals: {evals}"
        )
        if report.fired:
            logger.warning("thesis_break_scan: %d break event(s) fired — states: %s", report.fired, states)
        else:
            logger.info("thesis_break_scan: no fires — predicates=%d (%s)", report.predicates_total, states)


def thesis_outcome_capture() -> None:
    """Nightly calibration-ledger outcome capture (#2002).

    Thin wrapper around
    :func:`app.services.thesis_outcomes.capture_thesis_outcomes`.
    ``row_count`` is the number of outcome rows INSERTED this run (0 is
    the healthy steady state — pairs mature slowly by design). The full
    census (anchorless, immature split, dead series, skips) lands in the
    tracker note for /system/jobs.
    """
    from app.services.thesis_outcomes import capture_thesis_outcomes

    with _tracked_job(JOB_THESIS_OUTCOME_CAPTURE) as tracker:
        with connect_job() as conn:
            report = capture_thesis_outcomes(conn)
        tracker.row_count = report.inserted
        tracker.note = (
            f"theses={report.scanned_theses} anchorless={report.anchorless} "
            f"mature={report.mature_pairs} inserted={report.inserted} "
            f"immature_current={report.immature_data_current} "
            f"immature_stalled={report.immature_series_stalled} "
            f"series_dead={report.series_dead} "
            f"missing_close={report.skipped_missing_close} "
            f"nonpositive_close={report.skipped_nonpositive_close}"
        )
        logger.info("thesis_outcome_capture: %s", tracker.note)


def financial_facts_retention_sweep() -> None:
    """Daily eviction of `financial_facts_raw` rows outside §13 horizons
    (#1208 Phase 3 Sub 3).

    Thin scheduler-side wrapper around
    :func:`app.services.financial_facts_retention.sweep_retention_all_instruments`.
    The service owns transaction shape (autocommit conn + per-instrument
    ``with conn.transaction()``); this wrapper only adds job-runs
    telemetry.

    Idempotent: a swept DB deletes 0 rows on the next fire. Bootstrap
    gate prevents running against an empty universe.
    """
    from app.services.financial_facts_retention import (
        sweep_retention_all_instruments,
    )

    with _tracked_job(JOB_FINANCIAL_FACTS_RETENTION_SWEEP) as tracker:
        summary = sweep_retention_all_instruments()
        tracker.row_count = summary.rows_deleted
        logger.info(
            "financial_facts_retention_sweep complete: instruments=%d rows_deleted=%d",
            summary.instruments,
            summary.rows_deleted,
        )


def sec_manifest_pre_retention_sweep() -> None:
    """Daily bulk pre-retention tombstone sweep (#1686).

    Thin scheduler-side wrapper around
    :func:`app.services.manifest_pre_retention_sweep.sweep_pre_retention`.
    The service owns transaction shape (autocommit conn + per-batch
    ``with conn.transaction()``); this wrapper only adds job-runs
    telemetry. Idempotent — a swept boundary tombstones 0 rows on the
    next fire.
    """
    from app.services.manifest_pre_retention_sweep import sweep_pre_retention

    with _tracked_job(JOB_SEC_MANIFEST_PRE_RETENTION_SWEEP) as tracker:
        summary = sweep_pre_retention()
        tracker.row_count = summary.total
        logger.info(
            "sec_manifest_pre_retention_sweep complete: tombstoned=%d by_source=%s",
            summary.total,
            dict(sorted(summary.by_source.items())),
        )


def orphan_test_db_reap() -> None:
    """Daily reap of leaked test databases (#1444).

    Thin scheduler-side wrapper around
    :func:`app.db.dev_test_db_reaper.run_orphan_test_db_reap`, which is a
    hard no-op outside a dev-like ``app_env``. Adds job-runs telemetry
    (``row_count`` = number of DBs reaped). Idempotent — a clean cluster
    reaps 0.
    """
    from app.db.dev_test_db_reaper import run_orphan_test_db_reap

    with _tracked_job(JOB_ORPHAN_TEST_DB_REAP) as tracker:
        result = run_orphan_test_db_reap()
        tracker.row_count = result.total_reaped
        logger.info(
            "orphan_test_db_reap complete: skipped=%s reaped=%d invalid=%r orphans=%r",
            result.skipped,
            result.total_reaped,
            result.invalid,
            result.orphans,
        )


def jobs_liveness_watchdog() -> None:
    """#1500 (GAP-D) — per-job stall watchdog.

    Flags scheduled jobs that have gone silent (zero ``job_runs`` rows
    over K cadence cycles despite firing before, and not currently
    running) and logs the oldest still-``running`` row per job. Read-only
    + idempotent: an empty DB yields no stalls. See
    :mod:`app.services.job_liveness` for the detection contract.
    """
    from datetime import UTC, datetime

    from app.services.job_liveness import evaluate_liveness
    from app.services.job_liveness_act import act_on_stalled_jobs
    from app.services.processes.stale_detection import RUNTIME_CEILING_S

    # Self-tracked jobs write ``sync_runs`` not ``job_runs`` — excluding
    # them avoids a permanent false-stall (Codex ckpt-1).
    excluded = {JOB_ORCHESTRATOR_FULL_SYNC, JOB_ORCHESTRATOR_HIGH_FREQUENCY_SYNC}
    eligible = {j.name: j.cadence for j in SCHEDULED_JOBS if j.name not in excluded}
    jobs = list(eligible.items())

    with _tracked_job(JOB_LIVENESS_WATCHDOG) as tracker:
        now = datetime.now(UTC)
        with connect_job(autocommit=True) as conn:
            stalled, active = evaluate_liveness(conn, jobs, now)
            # T4 (#1510): act — re-enqueue each stalled job once via the audited
            # manual queue (bounded by in-tx stall recheck + in-flight dedup +
            # cooldown). Same autocommit conn so each candidate tx is a real
            # BEGIN/COMMIT.
            act_on_stalled_jobs(conn, stalled=stalled, eligible=eligible, now=now)
        tracker.row_count = len(stalled)
        for job in stalled:
            logger.warning(
                "liveness: job %r STALLED — 0 fires in %.0fs (last fire %s)",
                job.job_name,
                job.window_seconds,
                job.last_fire_at,
            )
        # Aged-running visibility: log runs older than 2h (the same
        # threshold check_job_health treats as "likely crashed").
        #
        # ⚠ This used to claim "the #1474 reaper will terminalise it past its
        # threshold". That was FALSE (#2274): ``reap_orphaned_job_runs`` has
        # exactly one production caller — ``app/jobs/__main__.py`` at boot,
        # with ``reap_all=True`` — and its steady-state ``timeout`` predicate
        # is documented as existing "for a future periodic watchdog" that was
        # never written. Nothing terminalises a wedged row short of a restart.
        # The signal that does exist is the ``runtime_ceiling`` stale reason
        # (``stale_detection`` rule 5), which is a VERDICT and deliberately
        # does not rewrite the row — see that rule's comment for why.
        for run in active:
            if run.age_seconds > 2 * 3600:
                logger.warning(
                    "liveness: job %r has a run still 'running' for %.0fs "
                    "(since %s) — possible wedge; nothing terminalises it short "
                    "of a restart. Past %ds it also reads 'runtime_ceiling' on "
                    "the admin Processes page.",
                    run.job_name,
                    run.age_seconds,
                    run.started_at,
                    RUNTIME_CEILING_S,
                )
        logger.info(
            "jobs_liveness_watchdog: %d stalled, %d active run(s)",
            len(stalled),
            len(active),
        )


def jobs_retry_sweeper() -> None:
    """#1509 (T3 of #1508) — re-fire transiently-failed jobs that are due.

    Scans ``job_runs`` for due ``next_retry_at`` and re-enqueues each through
    the audited manual queue. Idempotent: an in-flight request / running row
    defers a candidate, a superseded row is cleared. See
    :mod:`app.services.job_retry` for the dispatch contract. Eligibility is
    bounded to ``SCHEDULED_JOBS`` minus the sync-runs-tracked orchestrator
    jobs (same exclusion as the liveness watchdog) — those do not flow
    through ``record_job_finish`` and so never carry a ``next_retry_at``.
    """
    from datetime import UTC, datetime

    from app.services.job_retry import sweep_due_retries

    excluded = {JOB_ORCHESTRATOR_FULL_SYNC, JOB_ORCHESTRATOR_HIGH_FREQUENCY_SYNC}
    eligible = frozenset(j.name for j in SCHEDULED_JOBS if j.name not in excluded)

    with _tracked_job(JOB_RETRY_SWEEPER) as tracker:
        now = datetime.now(UTC)
        with connect_job(autocommit=True) as conn:
            refired = sweep_due_retries(conn, eligible_job_names=eligible, now=now)
        tracker.row_count = len(refired)


def _flush_manifest_worker_telemetry(
    conn: psycopg.Connection[Any],
    *,
    run_id: int,
    agg: JobTelemetryAggregator,
) -> None:
    """Persist the manifest worker's per-run error/skip aggregate (#3111 slice 2).

    ⚠⚠ THIS MUST NEVER RAISE INTO THE JOB. It runs in a ``finally``, so a raise
    here would REPLACE the real exception on the failure path, and on the
    success path it would turn completed business work — rows already committed
    — into a recorded job failure, which the retry classifier would then act on.
    Telemetry is a report about the work, never a gate on it.

    ``conn`` is rolled back first: on the raising path it may be sitting in a
    failed transaction, where every statement errors out. Rolling back costs
    nothing (``_dispatch_rows`` commits per row, so there is no pending work to
    lose) and is what makes the flush reachable at all on that path.

    ``run_id == 0`` means ``_tracked_job`` never got a row (start-recording
    failed and the body ran anyway, by design). Skipped rather than issuing an
    UPDATE that matches nothing.

    ⚠ The UPDATE carries its OWN short ``statement_timeout``. This connection
    inherits the job's bound (``job_statement_timeout_ms``, 30 minutes for this
    job), so a row-lock wait on the telemetry write could park an otherwise
    FINISHED tick for half an hour — the tick's work is already committed at
    this point. The bound is ``job_heartbeat.REPORTING_WRITE_TIMEOUT_MS``, the
    same constant ``JobRunHeartbeat``'s writer uses, because it encodes the same
    rule: a write that REPORTS on a job body must never outlast it. ``SET
    LOCAL`` reverts with the surrounding transaction, which is what we want.
    """
    if not run_id:
        return
    try:
        conn.rollback()
        conn.execute(
            psycopg.sql.SQL("SET LOCAL statement_timeout = {ms}").format(
                ms=psycopg.sql.Literal(REPORTING_WRITE_TIMEOUT_MS)
            )
        )
        flush_to_job_run(conn, run_id=run_id, agg=agg)
        conn.commit()
    except Exception:
        logger.exception(
            "sec_manifest_worker: telemetry flush failed for run_id=%s; the tick's own outcome is unaffected",
            run_id,
        )
        # ⚠ Swallowing the exception is not on its own enough to keep the
        # promise above. The caller's ``with connect_job() as conn`` COMMITS on
        # a clean exit, so a connection left mid-failed-transaction by the
        # attempt would raise there instead — outside this handler, and after
        # the work is done. Put it back to idle so that exit commit is a no-op.
        # Nested, because on a genuinely broken connection this can raise too.
        try:
            conn.rollback()
        except Exception:
            logger.exception("sec_manifest_worker: telemetry rollback also failed for run_id=%s", run_id)


def sec_manifest_worker_tick() -> None:
    """#873 — One drain pass over ``sec_filing_manifest``.

    Reads up to 200 pending / retryable rows (across all sources),
    dispatches the registered parser for each row's source, and lets
    the worker handle the manifest state transitions. Sources with
    no parser are debug-skipped and surface in
    ``GET /coverage/manifest-parsers``.

    Bounded at ``max_rows=200`` per tick (#1703 raise, from 100). The
    cheap single-doc sources (form4/form3/10q/def14a/13d/13g — ~0.2-0.3s/
    filing) are the real backlog (form4 alone ~443k pending) and want the
    extra rows. The one heavy source is 13F: its ``infotable.xml`` fetch+
    parse is SERIAL (post-primary retention gate, NOT prefetch-overlapped)
    at ~3-4.4s/filing — measured 2026-06-22, 200 oldest in-retention 13F =
    878s. #1700 tried raising max_rows naked and dev-verify FALSIFIED it:
    when the global-oldest top-up shifts onto 13F, a 150-row slice ran
    439s/461s → OVERRAN the 300s cadence → next tick skipped (singleton
    lane) → LOWER effective throughput. The fix that unblocks the raise:
    PR1 (de443459) drained the out-of-retention 13F fetch-storm; PR2
    (535b2462) batched the per-holding ``_current`` refresh; and this
    change keeps 13F OFF the Phase B top-up flood
    (``_TOPUP_EXCLUDED_SOURCES``) so 13F drains by its fair quota only
    (~13-16/tick at max_rows=200) and can never saturate a tick. Worst
    fairness tick ≈ the measured 54s. A further max_rows raise must
    re-check 13F's quota-share slice cost against the cadence.
    """
    from app.jobs.sec_manifest_worker import run_manifest_worker

    with _tracked_job(JOB_SEC_MANIFEST_WORKER) as tracker:
        # #3111 slice 2 — per-run error/skip aggregate. `row_count` says how
        # much work landed; this says what did NOT, on the surface that already
        # renders it (`scheduled_adapter` → the Processes drill-in Errors tab).
        telemetry = JobTelemetryAggregator()
        with connect_job() as conn:
            try:
                # tick_id=None → run_manifest_worker pulls next value from
                # the module-global _TICK_COUNTER (per-process +1-per-tick
                # rotation). Tests inject explicitly via the helper signature.
                stats = run_manifest_worker(conn, source=None, max_rows=200, tick_id=None, telemetry=telemetry)
                conn.commit()
            finally:
                # ⚠ In a `finally`, because `_dispatch_rows` commits PER ROW: a
                # raise escaping the selection/prefetch/commit path would
                # otherwise discard the aggregate for rows that already landed.
                _flush_manifest_worker_telemetry(conn, run_id=tracker.run_id, agg=telemetry)

        # ⚠ `dispatch_errors` is deliberately NOT added to `row_count`. That
        # column means rows whose status actually TRANSITIONED, and a dispatch
        # error is exactly the case where none did — the row keeps its prior
        # status. `scheduled_adapter` maps `row_count` to the operator's
        # `rows_processed`, so widening it here would report untouched rows as
        # processed work. Making dispatch errors operator-visible is #3111
        # slice 2, on `JobTelemetryAggregator`, which has its own `rows_errored`.
        tracker.row_count = stats.parsed + stats.tombstoned + stats.failed
        # #3111 slice 4 — the verdict. Until now a tick in which EVERY row
        # failed wrote `status='success', error_msg=NULL`, because
        # `_finish_tracked` reports success whenever `progress` is absent. The
        # mapping itself is a pure projection of the counters and lives on
        # `WorkerStats.to_job_progress`, where it is table-tested.
        tracker.progress = stats.to_job_progress()
        logger.info(
            "sec_manifest_worker tick: processed=%d parsed=%d tombstoned=%d "
            "failed=%d skipped_no_parser=%d dispatch_errors=%d processed_by_source=%s",
            stats.rows_processed,
            stats.parsed,
            stats.tombstoned,
            stats.failed,
            stats.skipped_no_parser,
            stats.dispatch_errors,
            dict(sorted(stats.processed_by_source.items())),
        )


def sec_manifest_tombstone_stale() -> None:
    """#1131 — promote stale-failed manifest rows to ``tombstoned``.

    Pre-#1131 every per-source parser treated an upsert exception as
    ``failed`` with a 1h retry. Deterministic constraint violations
    looped against SEC on every tick for the same dead XML. PR #1131
    split transient (OperationalError) from deterministic (everything
    else); this job promotes the pre-#1131 retry-stuck rows to
    ``tombstoned`` so the worker stops re-fetching them.

    Heuristic: 24h continuous failure ≥ 24 retries at the 1h cadence
    ≈ "not recovering". Skips post-#1131 transient-shape rows by
    class-name match in the ``error`` text so genuine retries are not
    masked. Self-deactivates: once the backlog drains, every run is a
    no-op (zero scanned, zero tombstoned).
    """
    from app.services.sec_manifest import tombstone_stale_failed_upserts

    with _tracked_job(JOB_SEC_MANIFEST_TOMBSTONE_STALE) as tracker:
        with connect_job() as conn:
            result = tombstone_stale_failed_upserts(conn)
            conn.commit()

        tracker.row_count = result.rows_tombstoned
        logger.info(
            "sec_manifest_tombstone_stale: scanned=%d tombstoned=%d skipped_transient=%d skipped_race=%d",
            result.rows_scanned,
            result.rows_tombstoned,
            result.rows_skipped_transient,
            result.rows_skipped_race,
        )


def _record_bulk_refresh_outcome(
    tracker: _JobTracker,
    results: list,  # list[RefreshResult] — annotation lazy to avoid import
    *,
    job_name: str,
) -> None:
    """Translate a list of ``RefreshResult`` into tracker state + a
    single operator-visible log line.

    Convention (per spec):
      * ``row_count``  = total bytes downloaded across the archive set.
      * ``tracker.note`` = a comma-joined ``name:reason`` digest when
        ANY archive was skipped; ``None`` when every archive's outcome
        was either a no-op or a fresh download. ``_tracked_job``
        forwards ``tracker.note`` to ``job_runs.error_msg`` on the
        SUCCESS path so a bootstrap-fence / SEC-5xx / missing-ETag
        skip is operator-visible in the admin UI without raising
        (the refresh itself ran fine, it just had nothing to do).

    The function intentionally does NOT raise on a per-archive
    skip — partial-success is the contractual mode for the quarterly
    job (one 13F window can be stale while the others are fresh).
    """
    total_bytes = sum(r.bytes_downloaded for r in results)
    tracker.row_count = total_bytes

    skip_digest = ", ".join(f"{r.archive_name}:{r.skipped_reason}" for r in results if r.skipped_reason is not None)
    if skip_digest:
        tracker.note = skip_digest

    changed = [r.archive_name for r in results if r.etag_changed]
    fresh = [r.archive_name for r in results if not r.etag_changed and r.skipped_reason is None]
    skipped = [r.archive_name for r in results if r.skipped_reason is not None]

    logger.info(
        "%s: changed=%s fresh_noop=%s skipped=%s bytes_downloaded=%d skip_digest=%s",
        job_name,
        changed,
        fresh,
        skipped,
        total_bytes,
        skip_digest or "-",
    )


def sec_submissions_bulk_refresh() -> None:
    """#1233 PR-8 — Daily refresh of ``submissions.zip``.

    HEADs the SEC URL once, compares ETag against the local sidecar,
    re-downloads only when changed. Bootstrap-fenced inside
    ``refresh_bulk_archive_if_stale`` so PR-5b's reuse path is not
    raced.

    Records ``tracker.row_count = bytes_downloaded`` so the operator
    can see at a glance whether any transfer occurred. A no-op fire
    (ETag match) records ``row_count=0`` with no error_msg — the
    operator UI surfaces this as a clean SUCCESS.
    """
    from app.services.sec_bulk_refresh import _submissions_archive_names, refresh_archive_set

    with _tracked_job(JOB_SEC_SUBMISSIONS_BULK_REFRESH) as tracker:
        results = refresh_archive_set(_submissions_archive_names())
        _record_bulk_refresh_outcome(tracker, results, job_name=JOB_SEC_SUBMISSIONS_BULK_REFRESH)


def sec_companyfacts_bulk_refresh() -> None:
    """#1233 PR-8 — Daily refresh of ``companyfacts.zip``."""
    from app.services.sec_bulk_refresh import _companyfacts_archive_names, refresh_archive_set

    with _tracked_job(JOB_SEC_COMPANYFACTS_BULK_REFRESH) as tracker:
        results = refresh_archive_set(_companyfacts_archive_names())
        _record_bulk_refresh_outcome(tracker, results, job_name=JOB_SEC_COMPANYFACTS_BULK_REFRESH)


def sec_quarterly_datasets_bulk_refresh() -> None:
    """#1233 PR-8 — Monthly refresh of quarterly bulk datasets.

    Covers Form 13F rolling-window archives + Insider Transactions
    quarterly archives + Form N-PORT quarterly archives. The exact
    file set is computed from ``build_bulk_archive_inventory`` so
    the refresh job targets the same files the bootstrap downloader
    would write.
    """
    from app.services.sec_bulk_refresh import _quarterly_dataset_archive_names, refresh_archive_set

    with _tracked_job(JOB_SEC_QUARTERLY_DATASETS_BULK_REFRESH) as tracker:
        results = refresh_archive_set(_quarterly_dataset_archive_names())
        _record_bulk_refresh_outcome(tracker, results, job_name=JOB_SEC_QUARTERLY_DATASETS_BULK_REFRESH)


def sec_business_summary_bootstrap() -> None:
    """One-shot drain of the 10-K Item 1 candidate set (#535).

    Calls :func:`bootstrap_business_summaries`, which loops the
    standard ingester at a higher chunk limit until the queue
    empties or the per-run deadline (1 hour) elapses. Bounded by
    the SEC fair-use rate-limit budget and the candidate query's
    backoff filter (quarantined rows stay excluded).

    Designed for first-time backfill of the SEC-CIK universe and
    operator-driven catch-up after extended outages. Manual-trigger
    only via ``POST /jobs/sec_business_summary_bootstrap/run``;
    auto-fires weekly Sunday 04:00 UTC as a safety net to catch
    anything the daily cron's bounded limit can't keep up with.
    """
    from app.providers.implementations.sec_edgar import SecFilingsProvider
    from app.services.business_summary import bootstrap_business_summaries

    with _tracked_job(JOB_SEC_BUSINESS_SUMMARY_BOOTSTRAP) as tracker:
        with (
            connect_job() as conn,
            SecFilingsProvider(user_agent=settings.sec_user_agent) as provider,
        ):
            # #1045: prefetch cohort URLs via PipelinedSecFetcher for
            # 4-way concurrent in-flight fetches at the shared 7 req/s
            # ceiling. Bootstrap-only — steady-state per-filing path
            # now runs through the manifest worker + `sec_10k.py` parser
            # (#1152, post-#1155 retirement of `sec_business_summary_ingest`),
            # which the worker rate-limits at its own per-tick budget.
            result = bootstrap_business_summaries(
                conn,
                provider,
                prefetch_urls=True,
                prefetch_user_agent=settings.sec_user_agent,
            )

        tracker.row_count = result.rows_inserted + result.rows_updated
        logger.info(
            "sec_business_summary_bootstrap complete: "
            "scanned=%d inserted=%d updated=%d fetch_errors=%d parse_misses=%d",
            result.filings_scanned,
            result.rows_inserted,
            result.rows_updated,
            result.fetch_errors,
            result.parse_misses,
        )


def sec_periodic_report_sections() -> None:
    """Extract due MD&A sections into ``periodic_report_sections`` (#3518).

    One fetch per due accession through the shared SEC client (process-wide ``sec_rate_gate``), one parse in
    the isolated worker child, one transaction per accession. The run's counters land in ``job_runs.error_msg``
    as the success note, so a bootstrap batch can be read off the run row.
    """
    from app.providers.implementations.sec_edgar import SecFilingsProvider
    from app.services.mdna_parse_worker import ParseWorker
    from app.services.periodic_report_sections import run_periodic_report_sections

    with _tracked_job(JOB_SEC_PERIODIC_REPORT_SECTIONS) as tracker:
        with (
            connect_job() as conn,
            SecFilingsProvider(user_agent=settings.sec_user_agent) as provider,
            ParseWorker() as worker,
        ):
            result = run_periodic_report_sections(conn, provider, worker)
        tracker.row_count = result.rows_written
        tracker.note = result.digest()
        logger.info("sec_periodic_report_sections complete: %s", result.digest())


def sec_dps_inline_scale_scan() -> None:
    """Scan due accessions' inline DPS scale into ``sec_inline_dps_occurrence`` (#3947).

    One run is :func:`app.services.dps_inline_scale_scan.run_dps_inline_scale_scan`: the re-normalise drain when
    ``EBULL_DPS_INLINE_SCALE_ENABLED`` is on, the population seed, companyfacts discovery, then the scan. Every
    request goes through the shared SEC client, one transaction per accession or discovered instrument. The counters
    land in ``job_runs.error_msg`` as the note.
    """
    from app.providers.implementations.sec_edgar import SecFilingsProvider
    from app.services.dps_inline_scale_scan import run_dps_inline_scale_scan

    with _tracked_job(JOB_SEC_DPS_INLINE_SCALE_SCAN) as tracker:
        with (
            connect_job(autocommit=True) as conn,
            SecFilingsProvider(user_agent=settings.sec_user_agent) as provider,
            SecFundamentalsProvider(user_agent=settings.sec_user_agent) as facts_provider,
        ):
            # The re-normalise drain is the correction's half: it waits on the flag (spec §The scan, "Draining").
            result = run_dps_inline_scale_scan(
                conn, provider, facts_provider=facts_provider, drain=settings.dps_inline_scale_enabled
            )
        tracker.row_count = result.succeeded
        tracker.note = result.digest()
        logger.info("sec_dps_inline_scale_scan complete: %s", result.digest())


def sec_insider_transactions_ingest() -> None:
    """Parse Form 4 filings into ``insider_transactions`` (#429).

    Same shape as the dividend / business-summary ingesters. Runs
    hourly because Form 4 is filed within two business days of a
    trade — stale insider data is low-value. Bounded per run and
    idempotent via the (accession, row_num) UNIQUE key so a quiet
    hour costs nothing.
    """
    from app.providers.implementations.sec_edgar import SecFilingsProvider
    from app.services.insider_transactions import ingest_insider_transactions

    with _tracked_job(JOB_SEC_INSIDER_TRANSACTIONS_INGEST) as tracker:
        with (
            connect_job() as conn,
            SecFilingsProvider(user_agent=settings.sec_user_agent) as provider,
        ):
            result = ingest_insider_transactions(conn, provider)

        tracker.row_count = result.rows_inserted
        logger.info(
            "sec_insider_transactions_ingest: scanned=%d parsed=%d inserted=%d fetch_errors=%d"
            " parse_misses=%d transient_upsert_errors=%d",
            result.filings_scanned,
            result.filings_parsed,
            result.rows_inserted,
            result.fetch_errors,
            result.parse_misses,
            result.transient_upsert_errors,
        )


def sec_form3_ingest() -> None:
    """Parse SEC Form 3 filings into ``insider_initial_holdings`` (#768).

    Form 3 is the per-officer initial-snapshot filing — one per
    Section-16 appointment, no transactions. Without this ingest,
    insiders who get an RSU grant on appointment and never trade
    after are invisible to the ownership card's per-officer ring
    (no Form 4 events for them). Daily cadence is plenty: Form 3
    volume is bounded (~5-30 lifetime per issuer) and the snapshot
    isn't time-sensitive once captured.
    """
    from app.providers.implementations.sec_edgar import SecFilingsProvider
    from app.services.insider_form3_ingest import ingest_form_3_filings

    with _tracked_job(JOB_SEC_FORM3_INGEST) as tracker:
        with (
            connect_job() as conn,
            SecFilingsProvider(user_agent=settings.sec_user_agent) as provider,
        ):
            result = ingest_form_3_filings(conn, provider)

        tracker.row_count = result.rows_inserted
        logger.info(
            "sec_form3_ingest: scanned=%d parsed=%d inserted=%d fetch_errors=%d"
            " parse_misses=%d transient_upsert_errors=%d",
            result.filings_scanned,
            result.filings_parsed,
            result.rows_inserted,
            result.fetch_errors,
            result.parse_misses,
            result.transient_upsert_errors,
        )


def sec_def14a_ingest() -> None:
    """Parse SEC DEF 14A proxy statements into
    ``def14a_beneficial_holdings`` (#769 / #805).

    Operator audit 2026-05-03 found this ingester was authored under
    #769 (PRs #771-#774) but never had a periodic invocation wired up,
    leaving ``def14a_beneficial_holdings`` empty in dev DB. The DEF
    14A drift detector and the ownership rollup's
    ``def14a_unmatched`` slice both depend on this data.

    Daily cadence is plenty — proxy filings are quarterly-ish per
    issuer; daily catches new ones within a cycle. Idempotent via
    the ``(accession, holder_name)`` UNIQUE key + the
    ``def14a_ingest_log`` tombstone.
    """
    from app.providers.implementations.sec_edgar import SecFilingsProvider
    from app.services.def14a_ingest import ingest_def14a

    with _tracked_job(JOB_SEC_DEF14A_INGEST) as tracker:
        with (
            connect_job() as conn,
            SecFilingsProvider(user_agent=settings.sec_user_agent) as provider,
        ):
            result = ingest_def14a(conn, provider)

        tracker.row_count = result.rows_inserted
        logger.info(
            "sec_def14a_ingest: scanned=%d succeeded=%d partial=%d failed=%d rows_inserted=%d rows_updated=%d",
            result.accessions_seen,
            result.accessions_succeeded,
            result.accessions_partial,
            result.accessions_failed,
            result.rows_inserted,
            result.rows_updated,
        )


def sec_def14a_bootstrap() -> None:
    """One-shot drain of the DEF 14A candidate set (#839).

    Calls :func:`bootstrap_def14a`, which loops the standard ingester
    at a higher chunk limit until the queue empties or the per-run
    deadline (1 hour) elapses. Bounded by the SEC fair-use rate-limit
    budget and the discovery selector's tombstone filter (already-
    attempted rows stay excluded).

    Designed for first-time backfill of the SEC DEF 14A universe:
    operator audit 2026-05-03 found ``def14a_beneficial_holdings``
    empty across the dev DB despite 44k+ DEF 14A filings on file in
    ``filing_events``. The daily cron's ``limit=100`` is too slow to
    drain the historical backlog; this bootstrap processes the
    backlog in one bounded session.

    Manual-trigger only via ``POST /jobs/sec_def14a_bootstrap/run``;
    auto-fires weekly Sunday 02:30 UTC as a safety net to catch
    anything the daily cron's bounded limit can't keep up with. The
    cadence leaves a 2-hour buffer before ``sec_def14a_ingest`` fires
    at 04:35 UTC so the bootstrap's 1-hour deadline cannot overlap
    the daily run (Claude review for #839 caught the prior 04:30
    cadence sharing the daily ingester's window).
    Mirrors :func:`sec_business_summary_bootstrap` design (#535).
    """
    from app.providers.implementations.sec_edgar import SecFilingsProvider
    from app.services.def14a_ingest import bootstrap_def14a

    with _tracked_job(JOB_SEC_DEF14A_BOOTSTRAP) as tracker:
        with (
            connect_job() as conn,
            SecFilingsProvider(user_agent=settings.sec_user_agent) as provider,
        ):
            # #1045: prefetch DEF 14A primary docs via PipelinedSecFetcher.
            result = bootstrap_def14a(
                conn,
                provider,
                prefetch_urls=True,
                prefetch_user_agent=settings.sec_user_agent,
            )

        tracker.row_count = result.rows_inserted + result.rows_updated
        logger.info(
            "sec_def14a_bootstrap: seen=%d succeeded=%d partial=%d failed=%d rows_inserted=%d rows_updated=%d",
            result.accessions_seen,
            result.accessions_succeeded,
            result.accessions_partial,
            result.accessions_failed,
            result.rows_inserted,
            result.rows_updated,
        )


def def14a_recipient_suppressions() -> None:
    """``_INVOKERS['def14a_recipient_suppressions']`` — #2351 slice 2 (daily 04:15 UTC)."""
    from app.services.def14a_recipients import run_with_sec_provider

    with _tracked_job(JOB_DEF14A_RECIPIENT_SUPPRESSIONS) as tracker:
        with connect_job(autocommit=True) as conn:
            report = run_with_sec_provider(conn)
        bound = report.bindings
        tracker.row_count = report.inserted + report.updated + report.deleted
        if bound is not None:
            tracker.row_count += bound.inserted + bound.updated + bound.deleted
        logger.info("def14a_recipient_suppressions: %s bindings=%s", report, bound)
        if report.instruments_failed:
            raise RuntimeError(
                f"def14a_recipient_suppressions: apply failed for instruments {report.instruments_failed}"
            )
        if bound is not None and bound.instruments_failed:
            raise RuntimeError(f"def14a_class_bindings: apply failed for instruments {bound.instruments_failed}")


def drs_disclosure_refresh() -> None:
    """Weekly DRS registered-vs-street split refresh (#844 PR-2).

    Frontier-based over the curated cohort; see
    :func:`app.services.drs_disclosure.refresh_drs_disclosures` for the
    extraction contract (corpus-verified 18/18 disclosing filings, zero
    false positives on the 9 non-disclosing era filings).
    """
    from app.providers.implementations.sec_edgar import SecFilingsProvider
    from app.services.drs_disclosure import refresh_drs_disclosures

    with _tracked_job(JOB_DRS_DISCLOSURE_REFRESH) as tracker:
        with (
            # autocommit=True (#2273): each filing's write commits on its own,
            # so the stored-observation frontier advances as the run goes and a
            # restart resumes instead of re-fetching every filing.
            connect_job(autocommit=True) as conn,
            SecFilingsProvider(user_agent=settings.sec_user_agent) as provider,
        ):
            result = refresh_drs_disclosures(conn, provider)
        tracker.row_count = result.filings_extracted


def ownership_observations_sync() -> None:
    """Self-healing repair sweep for ``ownership_*_current`` (#892 / #873).

    Replaces the legacy nightly read-from-typed-tables sync. The live
    ingesters (#888 insiders, #889 institutions, #890 blockholders,
    #891 treasury+def14a) now write observations + refresh ``_current``
    inline at parse time, so the new role of this scheduled job is a
    self-healing safety net: scan for instruments where _current is
    staler than max(observations.ingested_at) and refresh those that
    drifted.

    **All 7 ownership categories covered** via
    :data:`app.jobs.ownership_observations_repair._CATEGORIES`:
    insiders, institutions, blockholders, treasury, def14a, funds,
    esop. This is the integrity floor.

    Distinct from the one-shot ``JOB_OWNERSHIP_OBSERVATIONS_BACKFILL``
    job (``ownership_observations_backfill`` below) which calls
    :func:`app.services.ownership_observations_sync.sync_all` and
    dispatches only the 5 legacy-mirror categories — funds + esop are
    handled here, not there.

    On a healthy install this finds zero rows and exits in <100ms.

    The function name + ``JOB_OWNERSHIP_OBSERVATIONS_SYNC`` constant
    are preserved so existing scheduler config keeps working without
    a config migration. The job_runs audit row label is unchanged.

    Cadence kept on the daily 03:30 UTC slot (operator can flip to
    weekly via cadence config — repair sweeps don't need daily
    cadence on healthy systems but daily is cheap and catches
    drift faster).
    """
    from app.jobs.ownership_observations_repair import run_observations_repair_sweep

    with _tracked_job(JOB_OWNERSHIP_OBSERVATIONS_SYNC) as tracker:
        with connect_job() as conn:
            stats = run_observations_repair_sweep(conn)
            conn.commit()

        # #1345 PR-B: ``refreshed_instruments`` (instruments refreshed),
        # not ``_current`` row count — the batch MERGE path can't cheaply
        # count rows. ``failed_instruments`` surfaces poison ids that
        # failed even the per-instrument fallback.
        tracker.row_count = sum(c.refreshed_instruments for c in stats.per_category)
        logger.info(
            "ownership_observations_sync (repair-sweep): total_drifted=%d total_failed=%d %s",
            stats.total_drifted,
            stats.total_failed,
            ", ".join(
                f"{c.category}=drifted{c.drifted_instruments}"
                f"/refreshed{c.refreshed_instruments}/failed{c.failed_instruments}"
                for c in stats.per_category
            ),
        )


def ownership_observations_backfill() -> None:
    """One-shot legacy → ownership_*_observations backfill (#909).

    Calls ``ownership_observations_sync.sync_all`` with no ``since`` /
    ``limit`` so every legacy row is mirrored into the new
    ``ownership_*_observations`` tables and ``ownership_*_current`` is
    refreshed for every touched instrument. Idempotent: re-running on a
    populated install is a no-op (the underlying ``record_*_observation``
    helpers ON CONFLICT DO UPDATE on the natural keys, and the
    ``refresh_*_current`` helpers DELETE-then-INSERT under a per-instrument
    advisory lock).

    Why this is its own job rather than a one-time bootstrap script:

      - Operator can trigger from the UI / API after a fresh clone,
        before #909 ships, or after a parser-version bump.
      - Re-runnable on demand if a downstream regression empties
        ``_current`` again.
      - Auto-fires weekly as a defensive safety net so a future clone
        without an explicit operator action still self-heals.

    Cost on the dev panel today: ~427k insider_transactions +
    ~1280 insider_initial_holdings + ~5882 institutional_holdings +
    ~924 blockholder_filings + a few thousand DEF 14A rows + a few
    thousand treasury concept snapshots. Single-pass UPSERTs at
    psycopg INSERT throughput; expected wall-clock < 5 min on a warm
    dev box. No external network calls — pure DB work.

    Distinct from ``ownership_observations_sync`` (the daily repair
    sweep), which only refreshes ``_current`` and assumes
    ``_observations`` is already populated.
    """
    from app.services.def14a_drift import DriftReport, detect_drift
    from app.services.ownership_observations_sync import sync_all

    with _tracked_job(JOB_OWNERSHIP_OBSERVATIONS_BACKFILL) as tracker:
        with connect_job() as conn:
            result = sync_all(conn)
            # Weekly global DEF 14A vs Form 4 drift repair (#966) — the
            # convergence net behind the three per-filing hooks. Drift is
            # an AUGMENT: savepoint-isolated + best-effort (same #1700
            # contract as run_drift_detection_best_effort) so a detector
            # failure rolls back drift ONLY and never aborts sync_all's
            # already-applied batch (review round-3 WARNING).
            drift = DriftReport(
                holders_evaluated=0,
                alerts_emitted=0,
                alerts_by_severity={"info": 0, "warning": 0, "critical": 0},
            )
            try:
                with conn.transaction():
                    drift = detect_drift(conn)
            except Exception:  # noqa: BLE001 — best-effort augment; never propagate
                logger.exception("ownership_observations_backfill: drift repair failed")

        tracker.row_count = result.total_observations_recorded
        logger.info(
            "ownership_observations_backfill: total_observations=%d "
            "insiders=%d institutions=%d blockholders=%d treasury=%d def14a=%d "
            "drift_holders=%d drift_alerts=%d",
            result.total_observations_recorded,
            result.insiders.observations_recorded,
            result.institutions.observations_recorded,
            result.blockholders.observations_recorded,
            result.treasury.observations_recorded,
            result.def14a.observations_recorded,
            drift.holders_evaluated,
            drift.alerts_emitted,
        )


def cusip_universe_backfill() -> None:
    """Quarterly CUSIP coverage backfill (#914 / #841 PR3).

    Walks SEC's Official List of Section 13(f) Securities (the
    canonical free regulated source — CUSIP + issuer name + description,
    ~12k rows per quarter), fuzzy-matches each row against
    ``instruments.company_name``, INSERTs confident matches into
    ``external_identifiers``. Post-batch
    :func:`sweep_resolvable_unresolved_cusips` promotes previously-
    stranded 13F holdings into ``institutional_holdings``.
    """
    from app.services.cusip_bridge_13dg import BridgeResult, bind_13dg_cusips
    from app.services.sec_13f_securities_list import backfill_cusip_coverage, ensure_window_lists

    with _tracked_job(JOB_CUSIP_UNIVERSE_BACKFILL) as tracker:
        with connect_job() as conn:
            # #2327 — the 13D/G bridge runs ahead of the fuzzy pass, which selects only instruments without a
            # `sec` CUSIP and so skips what the bridge mapped. A bridge refusal is an abstention; the other
            # routes run as before.
            # A bridge failure must not cost the fuzzy pass: it is caught, the fuzzy pass runs, and the failure is
            # re-raised after it so the run still records as failed.
            bridge: BridgeResult | None = None
            bridge_error: Exception | None = None
            if settings.cusip_13dg_bridge_enabled:
                try:
                    lists = ensure_window_lists(conn)
                    conn.commit()  # the lists are raw SEC bodies; each bridge write is then its own transaction
                    bridge = bind_13dg_cusips(conn, lists=lists, job_run_id=tracker.run_id)
                except Exception as exc:  # noqa: BLE001 — re-raised below, after the fuzzy pass
                    conn.rollback()
                    logger.exception("cusip_universe_backfill: 13D/G bridge failed; running the fuzzy pass")
                    bridge_error = exc
            try:
                result = backfill_cusip_coverage(conn)
            except Exception as exc:
                if bridge_error is None:
                    raise
                # job_runs.error_msg is str(exc): name both failures, or the fuzzy one hides the bridge's.
                raise RuntimeError(
                    f"fuzzy pass failed: {exc!r}; the 13D/G bridge had already failed: {bridge_error!r}"
                ) from exc

        tracker.row_count = result.inserted + (sum(bridge.inserted.values()) if bridge is not None else 0)
        notes: list[str] = []
        if result.unpublished_quarter is not None:
            # #3630 — publication lag, not a failure: say which list ran.
            uy, uq = result.unpublished_quarter
            notes.append(f"{uy}Q{uq} Official List not yet published; used the prior quarter's list")
        if bridge is not None:
            notes.append(bridge.note())
        tracker.note = "; ".join(notes) or None
        logger.info(
            "cusip_universe_backfill: list_rows=%d instruments_seen=%d "
            "inserted=%d already_mapped=%d unresolvable=%d ambiguous=%d "
            "conflict=%d option_pseudo_cusip=%d sweep_promoted=%d sweep_rewashed=%d",
            result.list_rows,
            result.instruments_seen,
            result.inserted,
            result.skipped_already_mapped,
            result.tombstoned_unresolvable,
            result.tombstoned_ambiguous,
            result.tombstoned_conflict,
            result.tombstoned_option_pseudo_cusip,
            result.sweep.promoted,
            result.sweep.rewashed,
        )
        if bridge_error is not None:
            raise bridge_error


def sec_13f_quarterly_sweep(params: Mapping[str, Any]) -> None:
    """Quarterly sweep — walk every CIK in ``institutional_filers``
    (populated by ``sec_13f_filer_directory_sync`` #912) and ingest
    each filer's pending 13F-HR / 13F-HR/A accessions through the
    existing ``ingest_filer_13f`` per-filer pipeline (#913 / #841 PR2).

    Soft 6h deadline budget — already-ingested accessions are
    tombstoned in ``institutional_holdings_ingest_log`` so a
    deadline-interrupted sweep resumes the tail on the next fire.

    Honoured params (PR1c #1064 + #1010):

    * ``min_period_of_report`` (date) — recency floor; accessions whose
      ``period_of_report`` is older are skipped. Default ``None`` = no
      floor (full historical sweep). Bootstrap stage 21 dispatches with
      ``today() - 380d`` so first-install completes in ~30-45 min
      instead of 11+h.
    * ``min_last_13f_hr_at`` (datetime, #1010) — cohort filter; only
      filers whose most recent 13F-HR / 13F-HR/A in
      ``institutional_filers.last_13f_hr_at`` is at or after this
      cutoff are iterated. Default ``None`` = full cohort (manual /
      sweep-adapter / Admin "Run now" safety-net path). Bootstrap
      stage 21 dispatches with ``today() - 380d`` at UTC midnight so
      first-install completes in ≤ 3 h vs the unbounded ~8 h. Internal
      key — operator-API path REJECTS this via ``JOB_INTERNAL_KEYS``.
    * ``source_label`` (str, audit-only) — provenance tag on each
      ingested holding row. Default ``"sec_edgar_13f_directory"``;
      bootstrap stage 21 overrides with
      ``"sec_edgar_13f_directory_bootstrap"`` so audit history
      distinguishes bootstrap-bounded sweeps from the standalone
      manual / sweep-adapter path. Operator-API path REJECTS this key
      via ``JOB_INTERNAL_KEYS`` allow-list (#1064 PR1a).
    """
    from app.providers.implementations.sec_edgar import SecFilingsProvider
    from app.services.institutional_holdings import (
        ingest_all_active_filers,
        list_directory_filer_ciks,
    )

    deadline_seconds = settings.sec_13f_sweep_deadline_seconds
    min_period_of_report_param = params.get("min_period_of_report")
    min_period_of_report: date | None
    if min_period_of_report_param is None:
        min_period_of_report = None
    elif isinstance(min_period_of_report_param, date):
        min_period_of_report = min_period_of_report_param
    else:
        # Validator should have coerced; defensive against direct invocation.
        min_period_of_report = date.fromisoformat(str(min_period_of_report_param))

    # #1010 — HR-recency cohort filter. The bootstrap resolver always
    # produces a tz-aware UTC datetime; the explicit naive-value tag
    # below is defence-in-depth for direct invocation / future callers
    # so psycopg never falls back to the server's local zone (Codex 1b
    # minor).
    min_last_13f_hr_at_param = params.get("min_last_13f_hr_at")
    min_last_13f_hr_at: datetime | None
    if min_last_13f_hr_at_param is None:
        min_last_13f_hr_at = None
    elif isinstance(min_last_13f_hr_at_param, datetime):
        min_last_13f_hr_at = (
            min_last_13f_hr_at_param
            if min_last_13f_hr_at_param.tzinfo is not None
            else min_last_13f_hr_at_param.replace(tzinfo=UTC)
        )
    else:
        parsed = datetime.fromisoformat(str(min_last_13f_hr_at_param))
        min_last_13f_hr_at = parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)

    source_label = str(params.get("source_label") or "sec_edgar_13f_directory")

    with _tracked_job(JOB_SEC_13F_QUARTERLY_SWEEP) as tracker:
        with (
            SecFilingsProvider(user_agent=settings.sec_user_agent) as sec,
            connect_job() as conn,
        ):
            ciks = list_directory_filer_ciks(conn, min_last_13f_hr_at=min_last_13f_hr_at)
            # #1273 PR2 — long-pole stage instrumentation (S22). Pin
            # target + fingerprint at the scheduler boundary because
            # every cohort knob (min_period_of_report,
            # min_last_13f_hr_at, deadline_seconds, source_label) is
            # in scope HERE; ingest_all_active_filers only sees the
            # post-resolution subset. Codex 2 pre-push BLOCKING fold.
            from app.services.bootstrap_state import (
                resolve_progress_context as _resolve_progress_context_s22,
            )
            from app.services.bootstrap_state import (
                set_stage_target as _set_stage_target_s22,
            )

            _progress_ctx_s22 = _resolve_progress_context_s22()
            if _progress_ctx_s22 is not None:
                _fp_s22 = (
                    f"min_period_of_report="
                    f"{min_period_of_report.isoformat() if min_period_of_report else 'none'};"
                    f"min_last_13f_hr_at="
                    f"{min_last_13f_hr_at.date().isoformat() if min_last_13f_hr_at else 'none'};"
                    f"deadline_seconds={deadline_seconds if deadline_seconds is not None else 'none'};"
                    f"source_label={source_label}"
                )
                _set_stage_target_s22(
                    run_id=_progress_ctx_s22.run_id,
                    stage_key=_progress_ctx_s22.stage_key,
                    target_count=len(ciks),
                    cohort_fingerprint=_fp_s22,
                )
            summaries = ingest_all_active_filers(
                conn,
                sec,
                ciks=ciks,
                deadline_seconds=deadline_seconds,
                source_label=source_label,
                min_period_of_report=min_period_of_report,
            )

        total_filers = len(ciks)
        processed = len(summaries)
        rows_upserted = sum(s.holdings_inserted for s in summaries)
        rows_skipped = sum(s.holdings_skipped_no_cusip for s in summaries)
        accessions_ingested = sum(s.accessions_ingested for s in summaries)
        tracker.row_count = rows_upserted
        logger.info(
            "sec_13f_quarterly_sweep: filers=%d processed=%d "
            "accessions_ingested=%d holdings_inserted=%d "
            "holdings_skipped_no_cusip=%d "
            "source_label=%s min_period_of_report=%s "
            "min_last_13f_hr_at=%s",
            total_filers,
            processed,
            accessions_ingested,
            rows_upserted,
            rows_skipped,
            source_label,
            min_period_of_report,
            min_last_13f_hr_at,
        )


# ---------------------------------------------------------------------------
# PR1c #1064 — promoted bodies (formerly bespoke wrappers in
# app/services/bootstrap_orchestrator.py).
# ---------------------------------------------------------------------------
#
# Each function below is registered in ``_INVOKERS`` directly under the
# new (PR1c) job name and dispatched by the bootstrap orchestrator via
# ``StageSpec.params``. The hardcoded values that used to live inside
# the deleted wrapper bodies now live in the bootstrap stage spec as
# data, so a single body serves both the bootstrap stage and the
# operator manual-trigger path.

# Default historical depth window for the broad filings sweep. Two
# years matches what most operators want for first-install ranking;
# the practical depth is bounded by SEC submissions.json's inline
# ``recent`` block (typically ~12 months) since
# ``SecFilingsProvider.list_filings`` does not currently walk
# secondary submissions pages.
_FILINGS_HISTORY_DAYS_DEFAULT = 730


def filings_history_seed(params: Mapping[str, Any]) -> None:
    """``_INVOKERS['filings_history_seed']`` — broad filings sweep.

    Promoted from the deleted ``bootstrap_filings_history_seed``
    bespoke wrapper (PR1c #1064). Walks each CIK-mapped tradable
    instrument's submissions.json via ``refresh_filings`` with the
    configured window and form-type allow-list, populating
    ``filing_events`` for every form type. The typed-form parsers
    later in the SEC lane (``sec_def14a_bootstrap``,
    ``sec_business_summary_bootstrap``,
    ``sec_insider_transactions_backfill``, etc.) read from
    ``filing_events`` and would otherwise no-op on a fresh DB.

    Honoured params:

    * ``days_back`` (int) — historical window. Default 730.
    * ``filing_types`` (multi_enum) — form-type allow-list. Default
      ``sorted(SEC_INGEST_KEEP_FORMS)`` (the curated three-tier set).
    * ``instrument_id`` (int) — narrow scope to a single instrument
      (operator triage path). Default ``None`` = full
      CIK-mapped-tradable universe.
    """
    from app.services.filings import SEC_INGEST_KEEP_FORMS

    days_back = int(params.get("days_back", _FILINGS_HISTORY_DAYS_DEFAULT))
    filing_types_param = params.get("filing_types") or sorted(SEC_INGEST_KEEP_FORMS)
    filing_types = list(filing_types_param)
    instrument_id_param = params.get("instrument_id")

    with _tracked_job(JOB_FILINGS_HISTORY_SEED) as tracker:
        with connect_job() as conn:
            if instrument_id_param is not None:
                # Operator-triage path: single instrument, validated
                # CIK-mapped tradable. We resolve through the same
                # filter as the bulk path so an instrument without an
                # SEC primary CIK row is rejected rather than silently
                # producing zero filings.
                cik_rows = conn.execute(
                    """
                    SELECT i.symbol, i.instrument_id::text
                      FROM external_identifiers ei
                      JOIN instruments i ON i.instrument_id = ei.instrument_id
                     WHERE ei.provider = 'sec'
                       AND ei.identifier_type = 'cik'
                       AND ei.is_primary = TRUE
                       AND i.is_tradable = TRUE
                       AND i.instrument_id = %(iid)s
                    """,
                    {"iid": int(instrument_id_param)},
                ).fetchall()
            else:
                cik_rows = conn.execute(
                    """
                    SELECT i.symbol, i.instrument_id::text
                      FROM external_identifiers ei
                      JOIN instruments i ON i.instrument_id = ei.instrument_id
                     WHERE ei.provider = 'sec'
                       AND ei.identifier_type = 'cik'
                       AND ei.is_primary = TRUE
                       AND i.is_tradable = TRUE
                    """
                ).fetchall()

        if not cik_rows:
            logger.info("filings_history_seed: no CIK-mapped instruments; ensure daily_cik_refresh ran first")
            tracker.row_count = 0
            return

        instrument_ids = [row[1] for row in cik_rows]
        from_date = date.today() - timedelta(days=days_back)
        to_date = date.today()

        # #1273 PR2 — long-pole stage instrumentation (S15). Pin
        # target + fingerprint at the scheduler boundary because the
        # `instrument_id` triage knob is in scope HERE (refresh_filings
        # only sees the post-resolution subset). Codex 2 pre-push
        # IMPORTANT fold.
        from app.services.bootstrap_state import (
            resolve_progress_context as _resolve_progress_context_s15,
        )
        from app.services.bootstrap_state import (
            set_stage_target as _set_stage_target_s15,
        )

        _progress_ctx_s15 = _resolve_progress_context_s15()
        if _progress_ctx_s15 is not None:
            _fp_s15 = (
                f"days_back={days_back};"
                f"filing_types={len(filing_types)};"
                f"instrument_id={instrument_id_param if instrument_id_param is not None else 'all'}"
            )
            _set_stage_target_s15(
                run_id=_progress_ctx_s15.run_id,
                stage_key=_progress_ctx_s15.stage_key,
                target_count=len(instrument_ids),
                cohort_fingerprint=_fp_s15,
            )

        with (
            SecFilingsProvider(user_agent=settings.sec_user_agent) as sec,
            # autocommit=True is load-bearing (#2273): without it the whole
            # CIK-mapped walk commits once, and an operator cancel or a
            # restart throws every instrument's filings away.
            connect_job(autocommit=True) as conn,
        ):
            summary = refresh_filings(
                provider=sec,
                provider_name="sec",
                identifier_type="cik",
                conn=conn,
                instrument_ids=instrument_ids,
                start_date=from_date,
                end_date=to_date,
                filing_types=filing_types,
            )
        tracker.row_count = summary.filings_upserted
        logger.info(
            "filings_history_seed: instruments=%d filings_upserted=%d skipped=%d days_back=%d",
            summary.instruments_attempted,
            summary.filings_upserted,
            summary.instruments_skipped,
            days_back,
        )


def sec_first_install_drain(params: Mapping[str, Any]) -> None:
    """``_INVOKERS['sec_first_install_drain']`` — drain the SEC
    submissions.json manifest backlog for first-install bootstrap.

    Promoted from the deleted ``sec_first_install_drain_job`` bespoke
    wrapper (PR1c #1064). The underlying ``run_first_install_drain``
    takes an ``http_get`` callable that the wrapper adapts from the
    SecFilingsProvider's ResilientClient (``HttpGet = Callable[[str,
    dict[str, str]], tuple[int, bytes]]``).

    Honoured params:

    * ``max_subjects`` (int) — cap the number of CIKs processed.
      Default ``None`` = full universe. Operator-triage path for
      "iterate just N more CIKs from the queue head".
    * ``use_bulk_zip`` (bool, bootstrap-only via JOB_INTERNAL_KEYS) —
      route PRIMARY ``submissions.json`` reads through the local
      ``submissions.zip`` archive S7 landed. Provenance-verified
      against the current bootstrap-run manifest. Secondary
      ``CIK<10>-submissions-<NNN>.json`` pages still hit HTTP (not
      in the bulk archive). Default ``False``. Spec: #1277.
    * ``follow_pagination`` (bool, bootstrap-only via JOB_INTERNAL_KEYS) —
      whether to fetch secondary ``CIK<10>-submissions-<NNN>.json`` pages
      when ``has_more_in_files``. Default ``True`` (steady-state
      safety-net keeps deep-history coverage). Bootstrap dispatch passes
      ``False`` (#1413) so the bootstrap path makes ZERO secondary-page
      HTTP calls — the last per-CIK source in the bootstrap lane; recent
      deep history is deferred to steady-state Layer 2/3.

    Disk-hygiene note: #1340 had moved the post-drain ``submissions.zip``
    deletion to S23 ``sec_n_port_ingest`` (the then-last bootstrap reader).
    #1413 dropped S23 from the bootstrap stage set, so S16 is again the last
    bootstrap consumer and owns the delete on its success path — see
    ``_cleanup_submissions_zip_after_drain``.
    """
    from app.jobs.sec_first_install_drain import run_first_install_drain
    from app.security.master_key import resolve_data_dir
    from app.services.bootstrap_state import resolve_progress_context
    from app.services.sec_bulk_download import assert_archive_belongs_to_run

    max_subjects_param = params.get("max_subjects")
    max_subjects = int(max_subjects_param) if max_subjects_param is not None else None

    # IMPORTANT-2 fold: strict bool — reject "false" / 0 / None coercion
    # at the job-param boundary. Bootstrap dispatch passes a bool today;
    # this guards future regressions (e.g. JSON-deserialised string).
    use_bulk_zip_param = params.get("use_bulk_zip", False)
    if isinstance(use_bulk_zip_param, bool):
        use_bulk_zip = use_bulk_zip_param
    else:
        logger.warning(
            "sec_first_install_drain: use_bulk_zip must be bool, got %r — treating as False",
            use_bulk_zip_param,
        )
        use_bulk_zip = False

    # #1413 Step 2.3 — strict bool, default True (steady-state safety-net
    # walks secondary deep-history pages). Bootstrap dispatch passes
    # ``follow_pagination=False`` via the StageSpec params (allow-listed in
    # JOB_INTERNAL_KEYS) so the secondary ``CIK<10>-submissions-<NNN>.json``
    # HTTP walk — the last per-CIK source in the bootstrap lane — is
    # collapsed; recent deep history is deferred to steady-state Layer 2/3.
    # A non-bool (e.g. JSON "false" string) must NOT silently disable
    # pagination → falls back to the safe default True (mirror use_bulk_zip).
    follow_pagination_param = params.get("follow_pagination", True)
    if isinstance(follow_pagination_param, bool):
        follow_pagination = follow_pagination_param
    else:
        logger.warning(
            "sec_first_install_drain: follow_pagination must be bool, got %r — treating as True",
            follow_pagination_param,
        )
        follow_pagination = True

    # Resolve candidate UNCONDITIONALLY so the post-drain cleanup fires
    # regardless of which drain path was taken (IMPORTANT-4 fold).
    target_dir = resolve_data_dir() / "sec" / "bulk"
    candidate = target_dir / "submissions.zip"

    archive_path: Path | None = None
    if use_bulk_zip:
        if not candidate.exists():
            logger.warning(
                "sec_first_install_drain: use_bulk_zip=True but %s missing — HTTP fallback",
                candidate,
            )
            use_bulk_zip = False
        else:
            ctx = resolve_progress_context()
            if ctx is None:
                logger.warning("sec_first_install_drain: use_bulk_zip=True outside bootstrap dispatch — HTTP fallback")
                use_bulk_zip = False
            else:
                try:
                    assert_archive_belongs_to_run(target_dir, "submissions.zip", bootstrap_run_id=ctx.run_id)
                    archive_path = candidate
                except Exception as exc:  # noqa: BLE001 — downgrade safety
                    logger.warning(
                        "sec_first_install_drain: archive provenance mismatch (%s) — HTTP fallback",
                        exc,
                    )
                    use_bulk_zip = False

    with _tracked_job(JOB_SEC_FIRST_INSTALL_DRAIN) as tracker:
        with (
            SecFilingsProvider(user_agent=settings.sec_user_agent) as sec,
            connect_job() as conn,
        ):
            stats = run_first_install_drain(
                conn,
                http_get=_make_sec_http_get(sec),  # type: ignore[arg-type]
                follow_pagination=follow_pagination,
                use_bulk_zip=use_bulk_zip,
                archive_path=archive_path,
                max_subjects=max_subjects,
            )
        tracker.row_count = stats.manifest_rows_upserted
        logger.info(
            "sec_first_install_drain: ciks_processed=%d skipped=%d "
            "manifest_rows=%d errors=%d max_subjects=%s use_bulk_zip=%s",
            stats.ciks_processed,
            stats.ciks_skipped,
            stats.manifest_rows_upserted,
            stats.errors,
            max_subjects,
            use_bulk_zip,
        )
        # #1413 — S23 sec_n_port_ingest was dropped from the bootstrap stage
        # set (bulk-only), so S16 is again the LAST bootstrap consumer of
        # submissions.zip (S8 + S16's use_bulk_zip path both read it; nothing
        # after S16 does). #1340 had moved this delete to S23; restore it here
        # so a fresh bootstrap doesn't leak the ~1.5GB archive. Idempotent /
        # missing-ok. Only the success path reaches here — an errored drain
        # re-raises out of ``_tracked_job`` first, leaving the zip for retry.
        _cleanup_submissions_zip_after_drain(candidate)


def _cleanup_submissions_zip_after_drain(archive_path: Path) -> None:
    """Delete ``submissions.zip`` post-drain. Idempotent missing-ok.

    Mirrors ``_delete_archive_after_success`` semantics
    (`app/services/sec_bulk_orchestrator_jobs.py:136`). Lifecycle moved
    S8 → S16 (#1277), then S16 → S23 (#1340), then BACK to S16 (#1413 —
    S23 ``sec_n_port_ingest`` dropped from bootstrap, so S16 is once more
    the last bootstrap consumer). Called on S16's SUCCESS path. The S23
    invoker still calls it too (line below) for the steady-state / manual
    ``sec_n_port_ingest`` path, where it remains idempotent + missing-ok.

    #3113: "mirrors ``_delete_archive_after_success``" is now literal —
    both delegate to ``sec_bulk_download.purge_archive_artifacts`` so
    the sidecars go with the ``.zip``. One rule written twice is how two
    expressions drift apart (#3110).
    """
    from app.services.sec_bulk_download import purge_archive_artifacts

    purge_archive_artifacts(archive_path.parent, archive_path.name)


def mf_directory_sync(params: Mapping[str, Any]) -> None:
    """``_INVOKERS['mf_directory_sync']`` — dedicated bootstrap-side
    MF directory refresh (#1174 / S25).

    Calls :func:`refresh_mf_directory` in a fresh provider + conn
    context. **No fail-soft on this path**: if the fetch fails, the
    stage transitions to ``error``, the ``class_id_mapping_ready``
    capability is not advertised, and S26
    (``sec_n_csr_bootstrap_drain``) transitions to ``blocked``.

    The daily cron ``daily_cik_refresh`` retains its bundled
    ``refresh_mf_directory`` call (with fail-soft preserved) as the
    drift-heal safety net — this dedicated stage is the bootstrap-side
    truthful-capability provider.

    No operator-tweakable params.
    """
    del params  # No params honoured.
    with _tracked_job(JOB_MF_DIRECTORY_SYNC) as tracker:
        with (
            SecFilingsProvider(user_agent=settings.sec_user_agent) as provider,
            connect_job() as conn,
        ):
            result = refresh_mf_directory(conn, provider=provider)
        tracker.row_count = int(result["directory_rows"])
        logger.info(
            "mf_directory_sync: fetched=%s directory_rows=%s ext_id_rows=%s",
            result["fetched"],
            result["directory_rows"],
            result["external_identifier_rows"],
        )


def sec_n_csr_bootstrap_drain(params: Mapping[str, Any]) -> None:
    """``_INVOKERS['sec_n_csr_bootstrap_drain']`` — fund-scoped manifest
    bootstrap drain for N-CSR / N-CSRS (#1174 / T8 deferred from #1171).

    Walks distinct trust CIKs from ``cik_refresh_mf_directory`` +
    enqueues N-CSR + N-CSRS accessions per trust to
    ``sec_filing_manifest`` within the 730d retention window. The
    manifest worker drains via the #1171 fund-metadata parser.

    Subject identity at every enqueue:
    ``subject_type='institutional_filer'`` + ``subject_id=trust_cik`` +
    ``instrument_id=None`` (matches the manifest CHECK constraint
    ``chk_manifest_issuer_has_instrument`` + N-PORT precedent).

    No params honoured. The 730d retention window is hard-pinned at
    ``app/services/manifest_parsers/sec_n_csr.py::N_CSR_RETENTION_DAYS``
    (#1233 §4.12 / PR8); the previous ``horizon_days`` param was
    removed so every writer chokepoint shares one source of truth.
    """
    del params  # no params honoured post-PR8 (#1233 §4.12)
    from app.jobs.sec_first_install_drain import bootstrap_n_csr_drain

    with _tracked_job(JOB_SEC_N_CSR_BOOTSTRAP_DRAIN) as tracker:
        with (
            SecFilingsProvider(user_agent=settings.sec_user_agent) as sec,
            connect_job() as conn,
        ):
            stats = bootstrap_n_csr_drain(
                conn,
                http_get=_make_sec_http_get(sec),  # type: ignore[arg-type]
            )
        tracker.row_count = stats.manifest_rows_upserted
        logger.info(
            "sec_n_csr_bootstrap_drain: trusts=%d skipped=%d manifest_rows=%d "
            "errors=%d secondary_pages=%d outside_horizon=%d",
            stats.trusts_processed,
            stats.trusts_skipped,
            stats.manifest_rows_upserted,
            stats.errors,
            stats.secondary_pages_fetched,
            stats.accessions_outside_horizon,
        )


def cusip_resolver_post_bulk_sweep(params: Mapping[str, Any]) -> None:
    """``_INVOKERS['cusip_resolver_post_bulk_sweep']`` — Phase D / S13
    (#1233 PR-1b).

    Drives the OpenFIGI sweep over bulk-source rows in
    ``unresolved_13f_cusips`` (``source IN ('bulk_13f_dataset',
    'bulk_nport_dataset')``), promotes successful CUSIP → ticker
    resolutions into ``external_identifiers (provider='openfigi',
    identifier_type='cusip')``, tombstones the corresponding bulk
    rows with ``resolution_status='resolved_via_openfigi'``, then
    computes the post-sweep CUSIP coverage and stamps the active
    ``bootstrap_runs.coverage_floor_met`` boolean against the 0.80
    floor.

    ``coverage_floor_met`` is **informational only** — the run still
    transitions to ``status='complete'`` regardless. The admin panel
    renders an amber chip when the column is FALSE. See spec §15
    (acceptance criteria) and SD-1 (settled-decisions) for rationale.

    No operator-tweakable params. The 1000-row LIMIT in
    ``sweep_unresolved_cusips_via_openfigi`` is the per-pass cap;
    the daily / on-bootstrap cadence drains larger backlogs across
    multiple invocations.
    """
    del params  # No params honoured.

    from app.services.bootstrap_preconditions import compute_cusip_coverage
    from app.services.cusip_resolver import sweep_unresolved_cusips_via_openfigi
    from app.services.openfigi_resolver import OpenFigiResolver

    # Coverage floor — the spec acceptance threshold below which the
    # admin panel surfaces an amber "informational" chip on the
    # bootstrap_runs row. NOT a hard block — the run still completes.
    coverage_floor: Final[float] = 0.80

    with _tracked_job(JOB_CUSIP_RESOLVER_POST_BULK_SWEEP) as tracker:
        with (
            OpenFigiResolver.from_env() as resolver,
            connect_job() as conn,
        ):
            # #1349 — tombstone bulk rows whose CUSIP got mapped by ANY
            # route (SEC curated backfill, fuzzy resolver, prior OpenFIGI
            # pass) since the last sweep. Replaces the #1399 inline
            # delete; runs BEFORE the OpenFIGI sweep so freshly-mapped
            # cusips never burn rate-limit budget. Cheap by construction
            # (per-(cusip, source) grain, ~55k rows).
            from app.services.cusip_resolver import sweep_bulk_cusips_resolved_via_extid

            extid_tombstoned = sweep_bulk_cusips_resolved_via_extid(conn)
            conn.commit()

            # #740 — tier-derived drain budget. Keyed (100 jobs/POST,
            # 25 req/6s): 60 passes × 1000 cusips = ≤600 POSTs ≈ 2.5
            # min, covers the whole measured backlog (~55k) in one run.
            # Unkeyed (10 jobs/POST, 25 req/min): 3 passes = 300 POSTs
            # ≈ 12 min on the dedicated ``openfigi`` lane; the weekly
            # cadence drains the rest over subsequent runs.
            max_passes = 60 if resolver.keyed else 3
            report = sweep_unresolved_cusips_via_openfigi(conn, resolver=resolver, max_passes=max_passes)
            conn.commit()

            # Post-sweep coverage compute + run-scoped writeback. Reads
            # the latest running bootstrap_runs row — the orchestrator's
            # at-most-one-running invariant
            # (``bootstrap_runs_one_running_idx``) guarantees a single
            # row matches when the invoker is dispatched from the
            # orchestrator stage. Outside-of-bootstrap manual triggers
            # (admin "Run now") find no running row and skip the
            # column update — coverage_floor_met stays NULL.
            coverage = compute_cusip_coverage(conn)
            with conn.cursor() as cur:
                cur.execute("SELECT id FROM bootstrap_runs WHERE status='running' ORDER BY id DESC LIMIT 1")
                row = cur.fetchone()
                run_id = int(row[0]) if row else None
                if run_id is not None:
                    floor_met = coverage.ratio >= coverage_floor
                    cur.execute(
                        "UPDATE bootstrap_runs SET coverage_floor_met = %s WHERE id = %s",
                        (floor_met, run_id),
                    )
            conn.commit()

            # #1349 — age out bulk rows whose latest sighting
            # (last_period_end) fell behind the per-source retention
            # floor. Such a CUSIP will never be re-recorded (writers
            # gate on the same cutoff) nor materialised, so the row —
            # pending or tombstoned — is dead weight. Single plain
            # DELETE per source: per-(cusip, source) grain bounds the
            # table at ~55k rows, so the pre-grain-change ctid-batched
            # multi-pass drain is gone.
            from app.services.cusip_resolver import (
                BulkCusipSource,
                purge_unresolved_bulk_rows_outside_retention,
            )
            from app.services.institutional_holdings import thirteen_f_retention_cutoff
            from app.services.n_port_ingest import n_port_retention_cutoff

            purged_total = 0
            purge_specs: tuple[tuple[BulkCusipSource, date], ...] = (
                ("bulk_13f_dataset", thirteen_f_retention_cutoff()),
                ("bulk_nport_dataset", n_port_retention_cutoff()),
            )
            for purge_source, purge_cutoff in purge_specs:
                purged_total += purge_unresolved_bulk_rows_outside_retention(
                    conn, source=purge_source, cutoff=purge_cutoff
                )
                conn.commit()

        tracker.row_count = report.promoted
        # #2218 — the counters below were logged and nothing else. A pass where
        # every CUSIP errored recorded `success / row_count 0`, which is how
        # OpenFIGI resolution stayed dark from 2026-06-18 to 2026-08-02 (#2213).
        # `resolved`, `no_instrument_match` and `unresolved_by_openfigi` are ALL
        # outcomes: a CUSIP the resolver answered for is work completed, whatever
        # the answer was. Each one tombstones the row, which is what makes it
        # terminal.
        #
        # ⚠ `unresolved_by_openfigi` is the one worth defending, because it looks
        # like a miss. It cannot mean a transport/HTTP failure —
        # `OpenFigiResolver` raises `OpenFigiTransportError` / `OpenFigiRateLimited`
        # on those, so they land in `api_errors`.
        #
        # #2304 CLOSED the caveat this comment used to carry. It read: the counter
        # "is NOT exclusively 'OpenFIGI said no' — `_parse_entry` returns None for a
        # per-item `{"error": ...}` too", so the justification rested on the
        # DISTRIBUTION rather than purity. `_entry_to_outcome` now discriminates,
        # and `unresolved_by_openfigi` counts ONLY `OpenFigiNoMatch` — OpenFIGI
        # accepted the identifier and has no US-primary mapping. It is a clean
        # outcome on purity now, not on volume.
        #
        # `invalid_identifier` joins it as an outcome: OpenFIGI rejected the
        # identifier, the row is tombstoned terminally, the work is complete.
        # The other three are ERRORS and SHOULD degrade the run — each leaves its
        # row pending, so nothing was decided. `item_errors` in particular is the
        # tripwire for OpenFIGI returning a per-item error shape we have not
        # classified; if it fires, do not widen the classifier without probing.
        tracker.progress = JobProgress(
            candidates_seen=report.candidates_seen,
            outcomes={
                "resolved": report.resolved,
                "promoted": report.promoted,
                "no_instrument_match": report.no_instrument_match,
                "unresolved_by_openfigi": report.unresolved_by_openfigi,
                "invalid_identifier": report.invalid_identifier,
            },
            errors={
                "api_errors": report.api_errors,
                "item_errors": report.item_errors,
                "malformed_entries": report.malformed_entries,
                "not_returned": report.not_returned,
            },
        )
        logger.info(
            "cusip_resolver_post_bulk_sweep: passes=%d candidates=%d resolved=%d promoted=%d "
            "no_instrument_match=%d unresolved_by_openfigi=%d invalid_identifier=%d "
            "item_errors=%d malformed_entries=%d not_returned=%d api_errors=%d "
            "coverage=%d/%d=%.2f%% floor=%.0f%% met=%s",
            report.passes,
            report.candidates_seen,
            report.resolved,
            report.promoted,
            report.no_instrument_match,
            report.unresolved_by_openfigi,
            report.invalid_identifier,
            report.item_errors,
            report.malformed_entries,
            report.not_returned,
            report.api_errors,
            coverage.mapped,
            coverage.cohort,
            coverage.ratio * 100,
            coverage_floor * 100,
            coverage.ratio >= coverage_floor,
        )
        logger.info(
            "cusip_resolver_post_bulk_sweep: extid-tombstoned %d mapped bulk rows, "
            "purged %d out-of-retention bulk rows (#1349)",
            extid_tombstoned,
            purged_total,
        )


def sec_atom_fast_lane() -> None:
    """``_INVOKERS['sec_atom_fast_lane']`` — Layer 1 (5-min Atom).

    #1155 wiring. Polls SEC's getcurrent Atom feed, filters to
    (cik IN universe) + (form mapped to ManifestSource), UPSERTs
    sec_filing_manifest rows for the worker to drain. Idempotent —
    accession PK + ON CONFLICT preserves any in-flight ingest_status.
    """
    from app.jobs.sec_atom_fast_lane import run_atom_fast_lane

    with _tracked_job(JOB_SEC_ATOM_FAST_LANE) as tracker:
        with (
            SecFilingsProvider(user_agent=settings.sec_user_agent) as sec,
            connect_job() as conn,
        ):
            stats = run_atom_fast_lane(conn, http_get=_make_sec_http_get(sec))  # type: ignore[arg-type]
            conn.commit()
        tracker.row_count = stats.upserted
        logger.info(
            "sec_atom_fast_lane: feed=%d matched=%d upserted=%d unmapped_form=%d unknown_subject=%d",
            stats.feed_rows,
            stats.matched_in_universe,
            stats.upserted,
            stats.skipped_unmapped_form,
            stats.skipped_unknown_subject,
        )


def sec_daily_index_reconcile() -> None:
    """``_INVOKERS['sec_daily_index_reconcile']`` — Layer 2 (daily 04:00 UTC).

    #1155 wiring. Reads yesterday's daily-index master.idx, filters
    to (cik IN universe) + (form mapped to ManifestSource), UPSERTs
    sec_filing_manifest rows for accessions the Atom feed missed.

    NO ``_bootstrap_complete`` prereq + ``catch_up_on_boot=true``:
    JobRuntime evaluates ``catch_up_on_boot`` only at boot; a
    prereq-blocked catch-up cannot re-fire when bootstrap completes
    later. Without this exception a stack that boots mid-bootstrap
    loses yesterday's reconcile permanently. Daily-index against an
    empty universe is a natural no-op (subject_resolver filters every
    CIK).
    """
    from app.jobs.sec_daily_index_reconcile import run_daily_index_reconcile

    with _tracked_job(JOB_SEC_DAILY_INDEX_RECONCILE) as tracker:
        with (
            SecFilingsProvider(user_agent=settings.sec_user_agent) as sec,
            connect_job() as conn,
        ):
            stats = run_daily_index_reconcile(conn, http_get=_make_sec_http_get(sec))  # type: ignore[arg-type]
            conn.commit()
        tracker.row_count = stats.upserted
        logger.info(
            "sec_daily_index_reconcile: index=%d matched=%d upserted=%d unmapped_form=%d unknown_subject=%d",
            stats.index_rows,
            stats.matched_in_universe,
            stats.upserted,
            stats.skipped_unmapped_form,
            stats.skipped_unknown_subject,
        )


def sec_13f_notice_sync() -> None:
    """``_INVOKERS['sec_13f_notice_sync']`` — daily 13F-NT capture (#1639).

    Reads yesterday's daily-index, filters to 13F-NT / 13F-NT/A, fetches each
    Notice's primary_doc.xml for its ``<periodOfReport>``, and upserts
    ``institutional_filer_13f_notices``. The ownership rollup excludes a filer's
    stale 13F-HR when an NT for a later quarter exists. Natural no-op on an
    empty index; gated on ``_bootstrap_complete``.
    """
    from app.services.sec_13f_notice_sync import sync_13f_notices

    with _tracked_job(JOB_SEC_13F_NOTICE_SYNC) as tracker:
        with (
            SecFilingsProvider(user_agent=settings.sec_user_agent) as sec,
            connect_job() as conn,
        ):
            result = sync_13f_notices(
                conn,
                _make_sec_http_get(sec),  # type: ignore[arg-type]
                user_agent=settings.sec_user_agent,
            )
            conn.commit()
        tracker.row_count = result.upserted
        logger.info("sec_13f_notice_sync: %s", result.as_log_dict())


def institutional_13f_notice_backfill() -> None:
    """``_INVOKERS['institutional_13f_notice_backfill']`` — one-shot 13F-NT backfill (#1639).

    Manual-only (the ``sec_rebuild`` triangle). Scans the daily-index from the
    oldest 13F-HR quarter (``MIN(period_end)``, NOT ``filed_at``) still in
    ``ownership_institutions_current`` (capped at the 8-quarter retention
    horizon) to yesterday, capturing every Notice in that window. Shares the
    per-day capture (``_scan_days`` → ``_process_day``) with
    :func:`sync_13f_notices` so it cannot drift from the steady-state path,
    but commits per-day for durability.
    """
    from app.services.sec_13f_notice_sync import backfill_13f_notices

    with _tracked_job(JOB_INSTITUTIONAL_13F_NOTICE_BACKFILL) as tracker:
        with (
            SecFilingsProvider(user_agent=settings.sec_user_agent) as sec,
            connect_job() as conn,
        ):
            result = backfill_13f_notices(
                conn,
                _make_sec_http_get(sec),  # type: ignore[arg-type]
                user_agent=settings.sec_user_agent,
            )
            conn.commit()
        tracker.row_count = result.upserted
        logger.info("institutional_13f_notice_backfill: %s", result.as_log_dict())


def sec_per_cik_poll() -> None:
    """``_INVOKERS['sec_per_cik_poll']`` — Layer 3 (hourly per-CIK).

    #1155 wiring. Reads ``data_freshness_index`` for subjects past
    their ``expected_next_at`` (poll path) AND past ``next_recheck_at``
    (recheck path for never_filed/error rows — #1155 G13). For each
    due subject calls submissions.json and UPSERTs new manifest rows.

    Bounded total budget: poll=2/3, recheck=~1/3 of ``max_subjects``
    (default 100 → 66+34).
    """
    from app.jobs.sec_per_cik_poll import progress_for as per_cik_progress_for
    from app.jobs.sec_per_cik_poll import run_per_cik_poll

    with _tracked_job(JOB_SEC_PER_CIK_POLL) as tracker:
        with (
            SecFilingsProvider(user_agent=settings.sec_user_agent) as sec,
            connect_job() as conn,
        ):
            # Item 7 (#1233): conditional-GET path via Last-Modified
            # watermark namespace ``sec.last_modified.per_cik_poll``.
            stats = run_per_cik_poll(
                conn,
                http_get_with_meta=_make_sec_http_get_with_meta(sec),  # type: ignore[arg-type]
            )
            conn.commit()
        tracker.row_count = stats.new_filings_recorded + stats.recheck_new_filings_recorded
        # #3111 slice 6 — outcome reporting. ``polled`` is the SUCCESSFUL-PROBE
        # count, NOT the discovery count: a CIK polled cleanly whose issuer has
        # filed nothing is completed work, and using discovery here would have
        # degraded 1,940 of this job's 1,961 successful runs (spec §10c).
        # ``polled`` certifies the PROBE STAGE only — not that every downstream
        # write for the subject succeeded, which is why ``manifest_rejected``
        # can be non-zero alongside a full ``polled`` (§10d/§10e).
        tracker.progress = per_cik_progress_for(stats)
        logger.info(
            "sec_per_cik_poll: poll_subjects=%d poll_new=%d errors=%d recheck_subjects=%d "
            "recheck_new=%d recheck_errors=%d manifest_rejected=%d",
            stats.subjects_polled,
            stats.new_filings_recorded,
            stats.poll_errors,
            stats.recheck_subjects_polled,
            stats.recheck_new_filings_recorded,
            stats.recheck_poll_errors,
            stats.manifest_rejected,
        )


def expected_filings_seed() -> None:
    """``_INVOKERS['expected_filings_seed']`` — #1788 daily seed.

    Derives the next expected 10-Q/10-K window per high-value instrument
    (watchlist + open positions) from financial_periods and upserts
    expected_filings. Reads only the DB (no SEC HTTP)."""
    from app.jobs.expected_filings_poller import seed_expected_filings

    with _tracked_job(JOB_EXPECTED_FILINGS_SEED) as tracker:
        with connect_job() as conn:
            stats = seed_expected_filings(conn)
        tracker.row_count = stats.rows_upserted
        logger.info(
            "expected_filings_seed: scoped=%d upserted=%d",
            stats.instruments_scoped,
            stats.rows_upserted,
        )


def expected_filings_poller() -> None:
    """``_INVOKERS['expected_filings_poller']`` — #1788 15-min targeted poll.

    Polls submissions.json for instruments in an expected filing window;
    on a strictly-newer exact-form non-amendment accession records the
    manifest row + force-refreshes fundamentals (Part A)."""
    from app.jobs.expected_filings_poller import progress_for as expected_filings_progress_for
    from app.jobs.expected_filings_poller import run_expected_filings_poller

    with _tracked_job(JOB_EXPECTED_FILINGS_POLLER) as tracker:
        with (
            SecFilingsProvider(user_agent=settings.sec_user_agent) as sec,
            connect_job() as conn,
        ):
            stats = run_expected_filings_poller(
                conn,
                http_get=_make_sec_http_get(sec),  # type: ignore[arg-type]
                now=datetime.now(UTC),
                user_agent=settings.sec_user_agent,
            )
        tracker.row_count = stats.fulfilled
        # #3111 slice 6 — see the sibling block in ``sec_per_cik_poll``.
        # ``fulfilled`` is NOT the outcome bucket: 5,698 of this job's 5,701
        # successful runs fulfilled nothing, because an open expectation whose
        # issuer has not filed yet is the normal state (spec §10c).
        tracker.progress = expected_filings_progress_for(stats)
        logger.info(
            "expected_filings_poller: subjects=%d fulfilled=%d errors=%d refresh_failed=%d",
            stats.subjects_polled,
            stats.fulfilled,
            stats.poll_errors,
            stats.fundamentals_refresh_failed,
        )


def sec_master_idx_quarterly_sweep() -> None:
    """``_INVOKERS['sec_master_idx_quarterly_sweep']`` — G12 cross-quarter sweep.

    Walks ``[CQ, CQ-1]`` from the fire-time UTC moment. No operator
    params. >1-quarter outage backfill is a Python REPL runbook
    against ``run_master_idx_quarterly_sweep(conn, ..., quarters=...)``
    — see spec docs/superpowers/specs/2026-05-17-g12-master-idx-
    quarterly-walker.md §3.1.

    Per-quarter commit / rollback isolation lives inside
    ``run_master_idx_quarterly_sweep`` so the invoker's terminal
    ``conn.commit()`` is intentionally omitted — whatever state remains
    is already settled.

    Failure surfacing: any per-quarter failure surfaces as a
    ``RuntimeError`` from the invoker so ``_tracked_job`` records
    ``job_runs.status='failure'`` with the failed-quarter detail.
    Without this, /system/processes would show success with row_count=0
    even when every quarter 404'd / 5xx'd (Codex 2 pre-push HIGH-2).
    Successful quarters still commit before the raise — partial work
    is durable; the failure signal is for operator visibility only.
    """
    from app.jobs.sec_master_idx_quarterly_sweep import (
        run_master_idx_quarterly_sweep,
    )

    with _tracked_job(JOB_SEC_MASTER_IDX_QUARTERLY_SWEEP) as tracker:
        with (
            SecFilingsProvider(user_agent=settings.sec_user_agent) as sec,
            connect_job() as conn,
        ):
            stats = run_master_idx_quarterly_sweep(
                conn,
                http_get=_make_sec_http_get(sec),  # type: ignore[arg-type]
            )
        tracker.row_count = stats.total_upserted
        logger.info(
            "sec_master_idx_quarterly_sweep: quarters=%d total_upserted=%d failed=%d",
            len(stats.quarters),
            stats.total_upserted,
            stats.failed_quarters,
        )
        if stats.failed_quarters > 0:
            failed_details = [
                f"{q.year}Q{q.quarter}: {q.error_detail or 'unknown'}" for q in stats.quarters if q.failed
            ]
            raise RuntimeError(
                f"sec_master_idx_quarterly_sweep: {stats.failed_quarters} of "
                f"{len(stats.quarters)} quarters failed; "
                f"total_upserted={stats.total_upserted}; "
                f"failed: {'; '.join(failed_details)}"
            )


def sec_master_idx_gap_close() -> None:
    """``_INVOKERS['sec_master_idx_gap_close']`` — #1415 bootstrap stage S15.

    Recent-window gap-close: walks the current + previous calendar quarter
    ``full-index/{year}/QTR{q}/form.idx`` ONCE per quarter (two ~50MB
    downloads, ZERO per-CIK HTTP) to close the gap between the bulk-archive
    cutoff and ~now in FILING-METADATA coverage. Reuses
    ``run_master_idx_quarterly_sweep`` but scoped via
    ``GAP_CLOSE_FILING_METADATA_SOURCES`` so it NEVER seeds a manifest /
    freshness row for a bulk-dataset ownership source (13F-HR / N-PORT /
    Form-3/4/5) — advancing those watermarks from discovery would push the
    steady-state cursor ahead of the parsed observations (silent gap, spec
    §4.3 pillar 3). Bootstrap-only; the unscoped weekly G12
    ``sec_master_idx_quarterly_sweep`` stays full-discovery.

    Per-quarter commit / rollback isolation lives inside
    ``run_master_idx_quarterly_sweep``; failure surfaces as a
    ``RuntimeError`` so ``_tracked_job`` records ``status='failure'`` with
    the failed-quarter detail (mirror of the G12 invoker).
    """
    from app.jobs.sec_master_idx_quarterly_sweep import (
        GAP_CLOSE_FILING_METADATA_SOURCES,
        run_master_idx_quarterly_sweep,
    )

    with _tracked_job(JOB_SEC_MASTER_IDX_GAP_CLOSE) as tracker:
        with (
            SecFilingsProvider(user_agent=settings.sec_user_agent) as sec,
            connect_job() as conn,
        ):
            stats = run_master_idx_quarterly_sweep(
                conn,
                http_get=_make_sec_http_get(sec),  # type: ignore[arg-type]
                source_allowlist=GAP_CLOSE_FILING_METADATA_SOURCES,
            )
        tracker.row_count = stats.total_upserted
        logger.info(
            "sec_master_idx_gap_close: quarters=%d total_upserted=%d failed=%d (filing-metadata only)",
            len(stats.quarters),
            stats.total_upserted,
            stats.failed_quarters,
        )
        if stats.failed_quarters > 0:
            failed_details = [
                f"{q.year}Q{q.quarter}: {q.error_detail or 'unknown'}" for q in stats.quarters if q.failed
            ]
            raise RuntimeError(
                f"sec_master_idx_gap_close: {stats.failed_quarters} of "
                f"{len(stats.quarters)} quarters failed; "
                f"total_upserted={stats.total_upserted}; "
                f"failed: {'; '.join(failed_details)}"
            )


def finra_short_interest_refresh() -> None:
    """``_INVOKERS['finra_short_interest_refresh']`` — G6/#915.

    Daily 12:00 UTC; opens its own DB connection. Per-file commit /
    rollback ownership lives inside ``run_finra_short_interest_refresh``
    (mirror G12 sec_master_idx_quarterly_sweep shape). No operator
    params at v1 — extended-window backfill is a REPL runbook against
    ``run_finra_short_interest_refresh(conn, backfill_window_days=N)``
    per spec §13 acceptance #8.

    Failure surfacing: any per-file failure inside the job raises
    ``RuntimeError`` so ``_tracked_job`` records
    ``job_runs.status='failure'`` with the failed-file detail.
    Successful files still commit before the raise — partial work is
    durable; the failure signal is for operator visibility only.
    """
    from app.jobs.finra_short_interest_refresh import (
        run_finra_short_interest_refresh,
    )

    with _tracked_job(JOB_FINRA_SHORT_INTEREST_REFRESH) as tracker:
        with connect_job() as conn:
            stats = run_finra_short_interest_refresh(conn)
        tracker.row_count = stats.total_upserted
        logger.info(
            "finra_short_interest_refresh: files=%d total_upserted=%d failed=%d",
            len(stats.settlement_files),
            stats.total_upserted,
            stats.failed_files,
        )
        # RuntimeError on partial failure lives inside
        # run_finra_short_interest_refresh so _tracked_job records
        # status='failure'; this block just surfaces operator-visible
        # row_count + summary log.


def engine_book_risk_snapshot() -> None:
    """``_INVOKERS['engine_book_risk_snapshot']`` — #3543. Measurement only; a refusal fails the run
    with its reason code and writes no row."""
    from app.services.engine_book_risk import run_engine_book_risk_snapshot

    with _tracked_job(JOB_ENGINE_BOOK_RISK_SNAPSHOT) as tracker:
        with connect_job() as conn:
            snap = run_engine_book_risk_snapshot(conn, datetime.now(UTC))
        tracker.row_count = 0 if snap is None else 1


def kill_switch_drill() -> None:
    """``_INVOKERS['kill_switch_drill']`` — #3614 slice 3, trigger ``scheduled``.

    Records the occurrence it serves as ``scheduled_for``: the latest slot at or before now, so a
    catch-up fire names the slot it is catching up. The overdue notice judges a slot by when a drill
    STARTED, never by this field, so a late fire does not satisfy an earlier slot.
    """
    from app.services.kill_switch_drill import DRILL_ACTOR, run_kill_switch_drill

    with _tracked_job(JOB_KILL_SWITCH_DRILL) as tracker:
        # Two fresh connections per run (lock + evaluation), each closed by the drill itself.
        run = run_kill_switch_drill(
            lambda: connect_job(connect_timeout=5),
            trigger="scheduled",
            actor=DRILL_ACTOR,
            scheduled_for=occurrence_at_or_before(datetime.now(UTC)),
            # 0 when ``record_job_start`` failed: no ``job_runs`` row exists to reference.
            job_run_id=tracker.run_id or None,
        )
        if run is None:
            raise RuntimeError("another kill drill holds the drill lock; nothing recorded")
        tracker.row_count = 1
        tracker.note = (
            f"event={run.event_id} mode={run.mode} entry_verdict={run.entry_verdict} run_failure={run.run_failure}"
        )


def finra_regsho_daily_refresh() -> None:
    """``_INVOKERS['finra_regsho_daily_refresh']`` — G6/#916.

    Daily 23:00 UTC; opens its own DB connection. Per-file commit /
    rollback ownership lives inside ``run_finra_regsho_daily_refresh``
    (mirror G6/#915 + G12 shapes). No operator params at v1 —
    extended-window backfill is a REPL runbook against
    ``run_finra_regsho_daily_refresh(conn, backfill_window_days=N)``.

    Failure surfacing: any per-file failure inside the job raises
    ``RuntimeError`` so ``_tracked_job`` records
    ``job_runs.status='failure'`` with the failed-file detail.
    Successful files still commit before the raise — partial work is
    durable; the failure signal is for operator visibility only.
    """
    from app.jobs.finra_regsho_daily_refresh import (
        run_finra_regsho_daily_refresh,
    )

    with _tracked_job(JOB_FINRA_REGSHO_DAILY_REFRESH) as tracker:
        with connect_job() as conn:
            stats = run_finra_regsho_daily_refresh(conn)
        tracker.row_count = stats.total_upserted
        logger.info(
            "finra_regsho_daily_refresh: files=%d total_upserted=%d failed=%d",
            len(stats.daily_files),
            stats.total_upserted,
            stats.failed_files,
        )
        # RuntimeError on partial failure lives inside
        # run_finra_regsho_daily_refresh so _tracked_job records
        # status='failure'.


def sec_rebuild(params: Mapping[str, Any]) -> None:
    """``_INVOKERS['sec_rebuild']`` — operator manual triage (#1155).

    Resets manifest + scheduler rows for a scope and (default) runs a
    discovery pass via SEC submissions.json to fill missed accessions.
    The manifest worker drains the resulting pending rows.

    Honoured params (declared in ``MANUAL_TRIGGER_JOB_METADATA``):

    * ``instrument_id`` (int, optional) — issuer scope
    * ``filer_cik`` (str, optional) — institutional / blockholder filer scope
    * ``source`` (str, optional) — ManifestSource literal
    * ``discover`` (bool, default true) — run history-scan discovery pass

    At least one of instrument_id / filer_cik / source must be set;
    ``_resolve_scope`` raises ValueError otherwise (surfaces in
    ``job_runs.status='error'``).
    """
    from app.jobs.sec_rebuild import RebuildScope, run_sec_rebuild

    instrument_id_raw = params.get("instrument_id")
    filer_cik_raw = params.get("filer_cik")
    source_raw = params.get("source")
    discover = bool(params.get("discover", True))

    scope = RebuildScope(
        instrument_id=int(instrument_id_raw) if instrument_id_raw is not None else None,
        filer_cik=str(filer_cik_raw) if filer_cik_raw is not None else None,
        source=source_raw,  # type: ignore[arg-type]
    )

    with _tracked_job(JOB_SEC_REBUILD) as tracker:
        with (
            SecFilingsProvider(user_agent=settings.sec_user_agent) as sec,
            connect_job() as conn,
        ):
            stats = run_sec_rebuild(
                conn,
                scope,
                http_get=_make_sec_http_get(sec),  # type: ignore[arg-type]
                discover=discover,
            )
            conn.commit()
        tracker.row_count = stats.scope_triples
        logger.info(
            "sec_rebuild: triples=%d manifest_reset=%d scheduler_reset=%d discovery_new=%d",
            stats.scope_triples,
            stats.manifest_rows_reset,
            stats.scheduler_rows_reset,
            stats.discovery_new_manifest_rows,
        )


def _make_sec_http_get(sec_provider: object) -> Callable[[str, dict[str, str]], tuple[int, bytes]]:
    """Adapt ``SecFilingsProvider._http`` (a ``ResilientClient``) into
    the ``HttpGet`` callable shape the drain / poll / rebuild call
    sites consume (see ``app/providers/implementations/sec_submissions.py``).

    Lifted from the deleted ``sec_first_install_drain_job`` wrapper
    (PR1c #1064). The closure routes through the rate-limited shared
    client so SEC's 10 req/s bucket is honoured.
    """

    def _impl(url: str, headers: dict[str, str]) -> tuple[int, bytes]:
        response = sec_provider._http.get(url, headers=headers)  # type: ignore[attr-defined]
        return response.status_code, response.content

    return _impl


def _make_sec_http_get_with_meta(
    sec_provider: object,
) -> Callable[[str, dict[str, str]], tuple[int, bytes, str | None]]:
    """Item 7 (#1233 run-8-readiness) variant of ``_make_sec_http_get``
    that ALSO returns the response ``Last-Modified`` header so the
    caller can round-trip it through ``external_data_watermarks``
    under the ``sec.last_modified.*`` namespace and short-circuit on
    HTTP 304.

    Same rate-limited shared client as the legacy adapter — the SEC
    10 req/s cap remains process-wide.
    """

    def _impl(url: str, headers: dict[str, str]) -> tuple[int, bytes, str | None]:
        response = sec_provider._http.get(url, headers=headers)  # type: ignore[attr-defined]
        return response.status_code, response.content, response.headers.get("Last-Modified")

    return _impl


def sec_13f_filer_directory_sync() -> None:
    """Discovery sweep — populate ``institutional_filers`` from SEC's
    quarterly form.idx (#912 / #841 PR1).

    Walks the last 4 closed quarters' ``form.idx``, harvests every
    distinct 13F-HR / 13F-HR/A / 13F-NT filer CIK + canonical name,
    UPSERTs into ``institutional_filers``. ``filer_type`` resolved
    via the curated ETF list + N-CEN classifier (same priority as
    :func:`app.services.ncen_classifier.compose_filer_type`),
    defaulting to ``'INV'`` so the ≥95% non-NULL acceptance is
    structurally satisfied.

    Does NOT ingest holdings — that's PR2 (#913). This job builds
    the operand the next two PRs operate against.
    """
    from app.services.sec_13f_filer_directory import sync_filer_directory

    with _tracked_job(JOB_SEC_13F_FILER_DIRECTORY_SYNC) as tracker:
        with connect_job() as conn:
            result = sync_filer_directory(conn)

        tracker.row_count = result.filers_inserted
        logger.info(
            "sec_13f_filer_directory_sync: quarters_attempted=%d "
            "quarters_failed=%d filers_seen=%d inserted=%d "
            "refreshed=%d skipped_empty_name=%d",
            result.quarters_attempted,
            result.quarters_failed,
            result.filers_seen,
            result.filers_inserted,
            result.filers_refreshed,
            result.skipped_empty_name,
        )


def sec_nport_filer_directory_sync() -> None:
    """Discovery sweep — populate ``sec_nport_filer_directory`` from
    SEC's quarterly form.idx (#963).

    Walks the last 4 closed quarters' ``form.idx``, harvests every
    distinct NPORT-P / NPORT-P/A filer CIK + canonical trust name,
    UPSERTs into ``sec_nport_filer_directory``. Sibling of
    :func:`sec_13f_filer_directory_sync` (#912) but for the disjoint
    N-PORT trust-CIK universe.

    Does NOT ingest holdings — that's ``sec_n_port_ingest`` reading
    off this directory.
    """
    from app.services.sec_nport_filer_directory import sync_nport_filer_directory

    with _tracked_job(JOB_SEC_NPORT_FILER_DIRECTORY_SYNC) as tracker:
        with connect_job() as conn:
            result = sync_nport_filer_directory(conn)

        tracker.row_count = result.filers_inserted
        logger.info(
            "sec_nport_filer_directory_sync: quarters_attempted=%d "
            "quarters_failed=%d filers_seen=%d inserted=%d "
            "refreshed=%d skipped_empty_name=%d",
            result.quarters_attempted,
            result.quarters_failed,
            result.filers_seen,
            result.filers_inserted,
            result.filers_refreshed,
            result.skipped_empty_name,
        )


def ncen_classifier_yearly() -> None:
    """Annual N-CEN filer-classification sweep (#1303).

    Classifies every active institutional filer from its latest N-CEN
    census filing into ``ncen_filer_classifications``, the table
    :func:`app.services.ncen_classifier.compose_filer_type` reads to
    resolve ``institutional_filers.filer_type``. Previously orphaned —
    the classifier existed but had no ``ScheduledJob``, so the
    classification table only refreshed on an ad-hoc operator trigger.

    Empty filer-seed list = natural no-op (the classifier logs and
    returns early), so this is safe to fire post-bootstrap on a
    partially-populated directory.
    """
    from app.services.ncen_classifier import classify_filers_via_ncen

    with _tracked_job(JOB_NCEN_CLASSIFIER) as tracker:
        with (
            SecFilingsProvider(user_agent=settings.sec_user_agent) as sec,
            connect_job() as conn,
        ):
            report = classify_filers_via_ncen(conn, sec)

        tracker.row_count = report.classifications_written
        # #2218 — this job ran ONCE (2026-06-04), reported success, wrote 0
        # rows, and on a yearly cadence would not have fired again until 2027
        # while `classify_filer_type` fell through to INV for all 11,464 filers
        # (#2214). `no_ncen_found` is an OUTCOME, not an error: a filer with no
        # N-CEN census filing is a resolved question, and the docstring's
        # "empty filer-seed list = natural no-op" case is preserved because
        # `filers_seen` is then 0 and the stall rule does not fire.
        tracker.progress = JobProgress(
            candidates_seen=report.filers_seen,
            outcomes={
                "classifications_written": report.classifications_written,
                "no_ncen_found": report.no_ncen_found,
            },
            errors={
                "parse_failures": report.parse_failures,
                "fetch_failures": report.fetch_failures,
                "crash_failures": report.crash_failures,
            },
        )
        logger.info(
            "ncen_classifier_yearly: filers_seen=%d classifications_written=%d "
            "no_ncen_found=%d parse_failures=%d fetch_failures=%d crash_failures=%d",
            report.filers_seen,
            report.classifications_written,
            report.no_ncen_found,
            report.parse_failures,
            report.fetch_failures,
            report.crash_failures,
        )


def sec_n_port_ingest(params: Mapping[str, Any]) -> None:
    """Monthly NPORT-P fund-holdings sweep (#917 — Phase 3 PR1).

    Walks the fund-filer CIK universe and ingests each filer's pending
    NPORT-P / NPORT-P/A accessions into ``ownership_funds_observations``
    + ``ownership_funds_current``. Per-filer crashes isolated; soft
    deadline budget; resumable via ``n_port_ingest_log`` tombstones.

    Universe (post-#963): ``sec_nport_filer_directory`` — the dedicated
    RIC trust-CIK directory populated by
    :func:`sec_nport_filer_directory_sync`. Pre-#963 this read from
    ``institutional_filers`` (the 13F-manager CIK directory) which is
    the WRONG entity for N-PORT — N-PORT is filed by trust CIKs, not
    manager CIKs, leaving the standing job producing zero rows on dev
    until #919 worked around with a hardcoded panel-targeted CIK list.

    PR7 #1233 §4.6 — params-aware (mirror of #1064 PR1c lift for
    ``sec_13f_quarterly_sweep``). Accepts:

      * ``min_last_seen_filed_at`` — optional recency cutoff. The
        bootstrap stage that used to pass ``today - 380d`` via a
        dispatch-time sentinel was dropped by #1413 (and the sentinel
        machinery removed by #1437); daily / Admin "Run now" / manual
        sweep paths pass an empty dict, which resolves to ``None``
        here → full cohort (safety-net for previously-inactive trusts
        re-emerging — #1010 precedent).
      * ``use_bulk_zip`` (bool, bootstrap-only via JOB_INTERNAL_KEYS) —
        route the PRIMARY per-CIK ``submissions/CIK<10>.json`` reads
        (the S23 enumeration long-pole) through the local
        ``submissions.zip`` that S7 landed (and S8/S16 left on disk per
        the #1340 deletion deferral) instead of HTTP. NPORT-P document
        bodies + any zip miss still hit HTTP. Provenance-verified
        against the current bootstrap-run manifest. Default ``False``.
        Spec: #1340.

    Disk-hygiene side effect: on SUCCESS, ``submissions.zip`` is deleted
    from ``<data>/sec/bulk/`` (S23 is the last bootstrap consumer of the
    archive; #1340 moved the deletion here from S16). Unconditional on
    the success path regardless of which enumeration path ran.
    """
    import zipfile

    # ``SecFilingsProvider`` is imported at module scope (top of file); the S16
    # invoker uses the module-level name too. No local re-import (keeps it
    # patchable via ``scheduler.SecFilingsProvider`` and avoids shadowing).
    from app.security.master_key import resolve_data_dir
    from app.services.bootstrap_state import resolve_progress_context
    from app.services.n_port_ingest import ingest_all_fund_filers
    from app.services.sec_bulk_download import assert_archive_belongs_to_run
    from app.services.sec_nport_filer_directory import list_nport_filer_ciks
    from app.services.sec_submissions_zip import ZipBackedArchiveFetcher

    min_last_seen_filed_at = params.get("min_last_seen_filed_at")
    if min_last_seen_filed_at is not None and not isinstance(min_last_seen_filed_at, datetime):
        raise TypeError(
            "sec_n_port_ingest: ``min_last_seen_filed_at`` must be a datetime; "
            f"got {type(min_last_seen_filed_at).__name__}"
        )

    # #1340 IMPORTANT-2 mirror — strict bool; reject "false"/0/None coercion at
    # the param boundary. Bootstrap dispatch passes a bool; this guards a future
    # JSON-deserialised string regression.
    use_bulk_zip_param = params.get("use_bulk_zip", False)
    if isinstance(use_bulk_zip_param, bool):
        use_bulk_zip = use_bulk_zip_param
    else:
        logger.warning(
            "sec_n_port_ingest: use_bulk_zip must be bool, got %r — treating as False",
            use_bulk_zip_param,
        )
        use_bulk_zip = False

    target_dir = resolve_data_dir() / "sec" / "bulk"
    candidate = target_dir / "submissions.zip"
    # Whether this is a bootstrap dispatch — gates BOTH the zip provenance
    # check AND the post-drain cleanup. Unlike S16 (bootstrap-only),
    # ``sec_n_port_ingest`` ALSO runs monthly + via Admin "Run now"; outside
    # bootstrap the submissions.zip lifecycle is owned by the bulk-download
    # path, so S23 must not delete an archive it never managed.
    progress_ctx = resolve_progress_context()
    in_bootstrap = progress_ctx is not None

    archive_path: Path | None = None
    if use_bulk_zip:
        if not candidate.exists():
            logger.warning(
                "sec_n_port_ingest: use_bulk_zip=True but %s missing — HTTP fallback",
                candidate,
            )
            use_bulk_zip = False
        elif progress_ctx is None:
            logger.warning("sec_n_port_ingest: use_bulk_zip=True outside bootstrap dispatch — HTTP fallback")
            use_bulk_zip = False
        else:
            try:
                assert_archive_belongs_to_run(target_dir, "submissions.zip", bootstrap_run_id=progress_ctx.run_id)
                archive_path = candidate
            except Exception as exc:  # noqa: BLE001 — downgrade safety
                logger.warning(
                    "sec_n_port_ingest: archive provenance mismatch (%s) — HTTP fallback",
                    exc,
                )
                use_bulk_zip = False

    deadline_seconds = settings.sec_n_port_sweep_deadline_seconds

    with _tracked_job(JOB_SEC_N_PORT_INGEST) as tracker:
        with (
            SecFilingsProvider(user_agent=settings.sec_user_agent) as sec,
            connect_job() as conn,
        ):
            ciks = list_nport_filer_ciks(
                conn,
                min_last_seen_filed_at=min_last_seen_filed_at,
            )
            # #1273 PR2 — long-pole stage instrumentation (S23). Pin
            # target + fingerprint at the scheduler boundary because
            # min_last_seen_filed_at is in scope HERE; the helper
            # ingest_all_fund_filers only sees min_period_of_report.
            # Codex 2 pre-push BLOCKING fold.
            from app.services.bootstrap_state import (
                set_stage_target as _set_stage_target_s23,
            )

            if progress_ctx is not None:
                _fp_s23 = (
                    f"min_last_seen_filed_at="
                    f"{min_last_seen_filed_at.date().isoformat() if min_last_seen_filed_at else 'none'};"
                    f"deadline_seconds={deadline_seconds if deadline_seconds is not None else 'none'};"
                    f"use_bulk_zip={use_bulk_zip};"
                    f"directory=sec_nport_filer_directory"
                )
                _set_stage_target_s23(
                    run_id=progress_ctx.run_id,
                    stage_key=progress_ctx.stage_key,
                    target_count=len(ciks),
                    cohort_fingerprint=_fp_s23,
                )

            # #1340 — wrap the real fetcher so PRIMARY submissions reads hit the
            # local zip; the ZipFile lifecycle is caller-owned (try/finally).
            # A corrupt/truncated archive that passed exists()+provenance must
            # NOT fail S23 — open errors downgrade to HTTP (zip = pure
            # accelerator, never a hard dependency). Codex 2 BLOCKING fold.
            fetcher: Any = sec
            zip_handle: zipfile.ZipFile | None = None
            if archive_path is not None:
                try:
                    zip_handle = zipfile.ZipFile(archive_path)
                    fetcher = ZipBackedArchiveFetcher(zip_handle, fallback=sec)
                except (zipfile.BadZipFile, OSError) as exc:
                    logger.warning(
                        "sec_n_port_ingest: submissions.zip unreadable (%s) — HTTP fallback",
                        exc,
                    )
                    zip_handle = None
                    fetcher = sec
            try:
                summaries = ingest_all_fund_filers(
                    conn,
                    fetcher,
                    ciks=ciks,
                    deadline_seconds=deadline_seconds,
                    source_label="sec_n_port_ingest",
                )
            finally:
                if zip_handle is not None:
                    zip_handle.close()

        # #1340 — post-drain disk-hygiene on the SUCCESS path (after the
        # with-block; bypassed when the body raises). BOOTSTRAP ONLY: S23 is
        # the last bootstrap consumer of submissions.zip and owns its deletion
        # there. Outside bootstrap the archive belongs to the bulk-download
        # lifecycle — S23 must not delete it (Codex 2 IMPORTANT fold).
        if in_bootstrap:
            _cleanup_submissions_zip_after_drain(candidate)

        total_filers = len(ciks)
        processed = len(summaries)
        rows_upserted = sum(s.holdings_inserted for s in summaries)
        rows_skipped = sum(
            s.holdings_skipped_no_cusip
            + s.holdings_skipped_non_equity
            + s.holdings_skipped_short
            + s.holdings_skipped_non_share_units
            + s.holdings_skipped_zero_shares
            for s in summaries
        )
        accessions_ingested = sum(s.accessions_ingested for s in summaries)
        tracker.row_count = rows_upserted
        logger.info(
            "sec_n_port_ingest: filers=%d processed=%d accessions_ingested=%d holdings_inserted=%d holdings_skipped=%d",
            total_filers,
            processed,
            accessions_ingested,
            rows_upserted,
            rows_skipped,
        )


def cusip_extid_sweep() -> None:
    """Sweep ``unresolved_13f_cusips`` for rows whose CUSIP already
    matches an ``external_identifiers`` row, mark them
    ``resolved_via_extid``, and trigger 13F rewash so the previously
    stranded holdings land in ``institutional_holdings`` (#788 / #836).

    Closes the race-loss path between 13F-HR ingest (#730) and the
    CUSIP backfill (#740): when a 13F filing parses BEFORE the CUSIP
    backfill populates the issuer's ``external_identifiers`` row, the
    holding is tombstoned in ``unresolved_13f_cusips`` and never
    rejoins ``institutional_holdings`` even after the mapping later
    lands. Operator audit 2026-05-03 found 119 Fortune-100 names in
    that state — every blue-chip rollup is materially under-counted
    until this sweep runs.

    Cadence: daily 04:50 UTC, ~15 min after sec_def14a_ingest finishes
    so any extids that proxy ingest just published are visible. The
    sweep is cheap (one indexed JOIN; bounded to 1000 rows per pass)
    so daily is plenty — the backlog drains on the first run and
    subsequent passes only see new race-loss arrivals.
    """
    from app.services.cusip_resolver import sweep_resolvable_unresolved_cusips

    with _tracked_job(JOB_CUSIP_EXTID_SWEEP) as tracker:
        with connect_job() as conn:
            report = sweep_resolvable_unresolved_cusips(conn)
            conn.commit()

        # ``promoted`` is the headline rowcount: how many backlog rows
        # we transitioned. The rewash counters are derivative — bookkept
        # in the log line so an operator can spot a regression where
        # rewash mass-defers, but tracker.row_count uses ``promoted``
        # for ops_monitor's spike detection.
        tracker.row_count = report.promoted
        logger.info(
            "cusip_extid_sweep: candidates=%d promoted=%d rewashed=%d rewash_deferred=%d rewash_failed=%d",
            report.candidates_seen,
            report.promoted,
            report.rewashed,
            report.rewash_deferred,
            report.rewash_failed,
        )


def blockholder_link_sweep() -> None:
    """Re-resolve stranded 13D/G links and write the missing ownership
    observations (#3236).

    ``repaired`` is the headline rowcount — accessions fully repaired
    (link + observation + ``_current`` refresh, all committed together).
    ``rows_linked`` and the per-reason skip counts are bookkept in the log
    line so a regression where the sweep mass-skips is visible: a pass that
    repairs nothing because every candidate is ``drifted`` must not read the
    same as a pass with nothing to do.
    """
    from app.services.blockholders import sweep_unlinked_blockholder_filings

    with _tracked_job(JOB_BLOCKHOLDER_LINK_SWEEP) as tracker:
        with connect_job() as conn:
            report = sweep_unlinked_blockholder_filings(conn)
            conn.commit()

        tracker.row_count = report.repaired
        logger.info(
            "blockholder_link_sweep: candidates=%d repaired=%d rows_linked=%d skipped=%s",
            report.candidates_seen,
            report.repaired,
            report.rows_linked,
            report.skipped or "{}",
        )


def sec_filing_documents_ingest() -> None:
    """Populate the filing_documents manifest table (#452).

    Captures the per-document list from each SEC filing's
    ``{accession}-index.json`` — primary doc + exhibits + XBRL +
    graphics + cover — as structured SQL rows so the long-tail
    ``data/raw/sec/sec_filing_*.json`` disk dump can be retired.
    """
    from app.providers.implementations.sec_edgar import SecFilingsProvider
    from app.services.filing_documents import ingest_filing_documents

    with _tracked_job(JOB_SEC_FILING_DOCUMENTS_INGEST) as tracker:
        with (
            connect_job() as conn,
            SecFilingsProvider(user_agent=settings.sec_user_agent) as provider,
        ):
            result = ingest_filing_documents(conn, provider)

        tracker.row_count = result.documents_inserted
        logger.info(
            "sec_filing_documents_ingest: scanned=%d parsed=%d docs=%d fetch_errors=%d parse_misses=%d",
            result.filings_scanned,
            result.filings_parsed,
            result.documents_inserted,
            result.fetch_errors,
            result.parse_misses,
        )


def sec_8k_events_ingest() -> None:
    """Parse 8-K filings into structured SQL tables (#450).

    Complements the Item 8.01 dividend parser (#434) by capturing
    every 8-K's header, per-item bodies, and exhibits list. Runs
    hourly so material 8-Ks (officer departures, acquisition
    agreements, cybersecurity incidents) land in SQL within one
    cycle of hitting EDGAR.
    """
    from app.providers.implementations.sec_edgar import SecFilingsProvider
    from app.services.eight_k_events import ingest_8k_events

    with _tracked_job(JOB_SEC_8K_EVENTS_INGEST) as tracker:
        with (
            connect_job() as conn,
            SecFilingsProvider(user_agent=settings.sec_user_agent) as provider,
        ):
            # #1045: prefetch 8-K primary docs via PipelinedSecFetcher
            # for 4-way concurrent fetches at the shared 7 req/s ceiling.
            result = ingest_8k_events(
                conn,
                provider,
                prefetch_urls=True,
                prefetch_user_agent=settings.sec_user_agent,
            )

        tracker.row_count = result.items_inserted
        logger.info(
            "sec_8k_events_ingest: scanned=%d parsed=%d items=%d fetch_errors=%d parse_misses=%d",
            result.filings_scanned,
            result.filings_parsed,
            result.items_inserted,
            result.fetch_errors,
            result.parse_misses,
        )


def sec_insider_transactions_backfill() -> None:
    """Round-robin backfill for instruments with deep Form 4 backlogs.

    The universe-wide hourly job (``sec_insider_transactions_ingest``)
    runs newest-first and is bounded at 500 filings per tick. An
    instrument with 400+ historical filings can sit starved for days
    because newer filings on other tickers saturate the budget every
    hour. This job targets the 25 instruments with the most
    un-ingested Form 4 candidates and clears up to 50 oldest filings
    per instrument per tick — the historical tail drains predictably
    without contention against the newest-first job.
    """
    from app.providers.implementations.sec_edgar import SecFilingsProvider
    from app.services.insider_transactions import ingest_insider_transactions_backfill

    with _tracked_job(JOB_SEC_INSIDER_TRANSACTIONS_BACKFILL) as tracker:
        with (
            connect_job() as conn,
            SecFilingsProvider(user_agent=settings.sec_user_agent) as provider,
        ):
            totals = ingest_insider_transactions_backfill(conn, provider)

        tracker.row_count = totals["rows_inserted"]
        logger.info(
            "sec_insider_transactions_backfill: instruments=%d parsed=%d inserted=%d fetch_errors=%d"
            " parse_misses=%d transient_upsert_errors=%d",
            totals["instruments_processed"],
            totals["filings_parsed"],
            totals["rows_inserted"],
            totals["fetch_errors"],
            totals["parse_misses"],
            totals["transient_upsert_errors"],
        )
