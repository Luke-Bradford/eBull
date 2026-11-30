"""Strategy evidence, exact-owned P&L, attribution and allocation (#2447/#2453)."""

from __future__ import annotations

import logging
from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import asdict
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Annotated, Any, Final, Literal, cast, get_args

import psycopg
import psycopg.rows
from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from psycopg.pq import TransactionStatus
from pydantic import BaseModel, ConfigDict, Field, StringConstraints, model_validator

from app.api.ai_trial import JobFireResponse
from app.api.auth import require_session, require_session_or_service_token
from app.api.portfolio import get_portfolio
from app.config import settings
from app.db import get_conn
from app.db.snapshot import snapshot_read
from app.providers.implementations.etoro_broker import EtoroBrokerProvider
from app.security.master_key import MasterKeyError, ensure_broker_key_loaded
from app.security.secrets_crypto import CredentialCryptoConfigError
from app.security.sessions import SessionRow
from app.security.unattended_guard import BrokerRefusedBeforeIo
from app.services.account_equity_evidence import load_account_equity_evidence
from app.services.account_reconciliation_ledger import (
    COUNTDOWN_RULE_VERSION,
    load_reconciliation_streak,
)
from app.services.backtest_run import BACKTEST_UNIVERSE, corpus_version_for, runnable_strategies
from app.services.broker_credentials import (
    CredentialDecryptError,
    CredentialNotFound,
    CredentialValidationError,
    load_credential_for_provider_use,
    load_credential_with_id_for_provider_use,
    normalise_environment,
    normalise_provider,
)
from app.services.cost_model import COST_MODEL_ID
from app.services.deflated_sharpe import DSR_MODEL_ID
from app.services.engine_book_risk_status import load_engine_book_risk_status
from app.services.equity_curve import BENCHMARK_RULE_ID, SIZING_RULE_ID
from app.services.momentum_book_scorecard import BenchmarkInstrumentError
from app.services.momentum_book_scorecard import load_scorecard as load_momentum_scorecard
from app.services.outcome_resolver import RULE_SET_VERSION as OUTCOME_RULE_SET_VERSION
from app.services.position_builder import RULE_SET_VERSION as POSITION_RULE_SET_VERSION
from app.services.price_masked_bars import load_bar_spans, load_recent_last_bar_counts
from app.services.research_price_structure_store import QUARANTINE_RULE_SET_VERSION
from app.services.runtime_config import (
    RuntimeConfigCorrupt,
    RuntimeConfigNoOp,
    get_runtime_config,
    update_runtime_config,
)
from app.services.strategies.s12_cheapest_band_price_gated_breakout import CHEAPEST_BAND as S12_BAND
from app.services.strategies.validated_universe import load_validated_universe
from app.services.strategy_ambiguity_policy import AMBIGUITY_RULE_VERSION
from app.services.strategy_base_currency import (
    DEPLOYMENT_CURRENCY_UNSUPPORTED,
    SUPPORTED_DEPLOYMENT_CURRENCIES,
)
from app.services.strategy_capital_sandbox import sandbox_bound, sandbox_headroom
from app.services.strategy_comparator import (
    ComparatorUnavailableReason,
    GbpUnavailableReason,
    HurdleUnavailableReason,
    load_comparator,
)
from app.services.strategy_control_plane import (
    PAPER_ALLOCATOR_ADVISORY_LOCK,
    StrategyControlError,
    StrategyOwnershipError,
    configure_deployment,
    configure_execution_policy,
    configure_paper_pool,
    current_stage,
    is_risk_reducing_deployment_change,
    load_paper_pool,
    lock_strategy_control,
    mandate_for_profile,
    promote_strategy,
    resolve_approval_mode,
)
from app.services.strategy_core_eligibility import CoreEligibilityError
from app.services.strategy_core_executor import (
    CoreExecutionResult,
    StrategyCoreExecutionError,
    core_authority_is_stranded,
    execute_core_rebalance,
    load_core_resume_authority,
    resume_core_submission,
)
from app.services.strategy_core_mandate import (
    CORE_MANDATE_ADVISORY_LOCK,
    CORE_MANDATE_POLICY_VERSION,
    CORE_MANDATE_SERIES_ID,
    CORE_MANDATE_SERIES_TITLE,
    CoreMandate,
    CoreMandateError,
    configure_core_mandate,
    load_core_mandate,
)
from app.services.strategy_core_selection import (
    CoreSelection,
    CoreSelectionError,
    load_core_selection,
)
from app.services.strategy_engine_capital import (
    EngineCapitalObservationError,
    load_engine_capital_authority,
)
from app.services.strategy_live_gate import (
    REQUIRED_KILL_DRILLS,
    LiveGateReport,
    assess_live_gate,
    record_live_promotion_attempt,
    register_live_gate_policy,
    run_kill_drill,
)
from app.services.strategy_manifest import STRATEGY_MANIFEST
from app.services.strategy_monitoring import (
    ShareUnavailableReason,
    StrategyAttribution,
    StrategyControlState,
    StrategyFireRate,
    StrategyPnl,
    WeeklyRateUnavailableReason,
    load_attribution,
    load_control_state,
    load_entry_block_state,
    load_fire_rate,
    load_owned_pnl,
    pool_owned_pnl_by_strategy,
)
from app.services.strategy_operating_domain import (
    EMPTY_COUNTS,
    DecisionContextCounts,
    DomainStatus,
    NotProvenReason,
    derive_operating_domain,
    load_decision_context_counts,
)
from app.services.strategy_operator_promotion import (
    EvidenceRow,
    OperatorAction,
    advance_strategy,
    evidence_refusal_summary,
    next_operator_action_view,
    recent_evidence_refusals,
    select_latest_rows,
)
from app.services.strategy_order_reconciliation import StrategyReconciliationBusy
from app.services.strategy_position_manager import (
    StrategyPositionManagerError,
    manage_owned_position,
)
from app.services.strategy_recent_evidence import RECENT_EVIDENCE_WINDOWS
from app.services.strategy_regime_evidence import RegimeCohortLabel
from app.services.strategy_result import (
    DSR_PROMOTION_THRESHOLD,
    MIN_EFFECTIVE_SAMPLE_SIZE,
    TOTAL_RETURN_BASIS,
    finite_decimal,
)
from app.services.strategy_result_ambiguity import (
    AmbiguityRecord,
    ComparisonBasis,
    ambiguity_promotion_refusals,
    composed_holdout_ambiguity_refusals,
    record_sha256,
)
from app.services.strategy_result_identity import current_identity_pins, current_result_versions
from app.services.strategy_signal_scan import (
    SCAN_UNIVERSE,
    choose_frontier,
    modal_bar_date,
    window_decides_the_mode,
)
from app.services.strategy_walk_forward_evidence import (
    SplitUnavailableReason,
    StrategyWalkForwardSplit,
    derive_walk_forward_split,
)
from app.services.strategy_wealth import ReturnUnavailableReason, load_strategy_wealth_history, time_weighted_returns
from app.services.sync_orchestrator.dispatcher import publish_manual_job_request_with_conn
from app.services.trial_register import TRIAL_REGISTER, TRIAL_REGISTER_VERSION

router = APIRouter(
    prefix="/strategies",
    tags=["strategies"],
    dependencies=[Depends(require_session_or_service_token)],
)

logger = logging.getLogger(__name__)

_STRATEGY_BACKTEST_JOB = "strategy_backtest_run"

_TITLES = {
    "s1-time-series-momentum": "Time-series momentum",
    "s2-cross-sectional-momentum": "Cross-sectional momentum",
    "s3-mean-reversion-in-trend": "Mean reversion in trend",
    "s4-volatility-compression-breakout": "Volatility compression breakout",
    "s5-support-bounce": "Support bounce",
    "s6-resistance-breakout": "Resistance breakout",
    "s7-trend-pullback": "Trend pullback",
    "s8-range-mean-reversion": "Range mean reversion",
    "s9-squeeze-expansion": "Squeeze expansion",
    "s10-relative-strength-leader": "Relative-strength leader",
    "s11-volatile-regime-gated-breakout": "Volatility breakout (volatile markets only)",
    "s12-cheapest-band-price-gated-breakout": f"Volatility breakout (shares over ${S12_BAND.lower})",
}

_PRESENTATION = {
    "s1-time-series-momentum": (
        "Follows established price trends and exits when the trend turns.",
        "Until the trend turns",
    ),
    "s2-cross-sectional-momentum": (
        "Selects the strongest shares and refreshes them on the monthly rebalance.",
        "Next monthly rebalance",
    ),
    "s3-mean-reversion-in-trend": (
        "Buys short pullbacks that occur inside longer-term uptrends.",
        "Up to 10 market days",
    ),
    "s4-volatility-compression-breakout": (
        "Looks for price breakouts after volatility has contracted.",
        "Up to 40 market days",
    ),
    "s5-support-bounce": (
        "Buys a rejection back above established support in bullish regimes.",
        "Up to 30 market days",
    ),
    "s6-resistance-breakout": (
        "Buys a volume-confirmed close through established resistance in quiet bull markets.",
        "Up to 40 market days",
    ),
    "s7-trend-pullback": (
        "Buys RSI recoveries inside established uptrends and exits when the trend weakens.",
        "Up to 60 market days",
    ),
    "s8-range-mean-reversion": (
        "Buys rebounds from below the lower Bollinger band when ADX indicates a range.",
        "Up to 15 market days",
    ),
    "s9-squeeze-expansion": (
        "Buys 20-day price breakouts after Bollinger BandWidth reaches a six-month squeeze.",
        "Up to 40 market days",
    ),
    "s10-relative-strength-leader": (
        "Holds top-decile 63-day leaders above their 50-day average in quiet bull markets.",
        "Reviewed at each monthly rebalance",
    ),
    "s11-volatile-regime-gated-breakout": (
        "The same volatility-compression breakout, but it only trades while the wider "
        "market is volatile — the conditions where the rule has historically paid.",
        "Up to 40 market days",
    ),
    #: ⚠ The band is INTERPOLATED, not described. Review flagged the first draft's
    #: "higher-priced shares only": a recalibration that moved the cheapest band's
    #: edge would leave the copy importable, true-ish and stale, which is the
    #: hardcoded-derived-statistic rule applied to operator-facing text. The
    #: strategy refuses to import unless that band is open-above, so "$``lower`` or
    #: more" is accurate by construction whatever the edge becomes.
    #:
    #: ⚠ ``lower`` AND NOT ``label``. The label already carries its own comparator
    #: (``>=$100``), so interpolating it after the word "priced" rendered
    #: "priced >=$100 or more" — the comparator stated twice. The bound is the
    #: number; the prose supplies the relation.
    "s12-cheapest-band-price-gated-breakout": (
        f"The same volatility-compression breakout, but it only trades shares priced at ${S12_BAND.lower} "
        f"or more — the cheapest dealing-cost band we charge ({S12_BAND.p75_spread_pct}% round trip).",
        "Up to 40 market days",
    ),
}


class ScanRotation(BaseModel):
    """The scan that belongs to the version this one replaced (#2624 scope 2).

    Present exactly when ``ScanHealth.status == "rotated"``. Both dates come from
    the same ``strategy_scan_watermark`` row, so neither can be null in practice;
    they stay optional only because the column types are.
    """

    previous_version: str
    previous_frontier_date: date | None
    previous_scanned_at: datetime | None


class ScanHealth(BaseModel):
    frontier_date: date | None
    updated_at: datetime | None
    # ``rotated`` (#2624 scope 2): the CURRENT version has never scanned but a
    # previous one did. Previously indistinguishable from ``never_run``, which
    # is the operator-facing lie — after any registry-touching merge the page
    # said a strategy with a full history had never run.
    status: Literal["never_run", "rotated", "current", "stale"]
    rotation: ScanRotation | None = None
    fired_entries: int = 0
    fired_exits: int = 0
    not_fired: int = 0
    not_evaluable: int = 0
    exclusions_by_reason: dict[str, int] = Field(default_factory=dict)


class PriorVersionTrackRecord(BaseModel):
    """A version this strategy used to run under, and why its numbers are absent.

    ⚠ Deliberately carries NO ``ResultArm``, and that is a measurement, not a
    simplification (#2624 scope 1, spec
    ``docs/proposals/ta/2026-08-13-prior-version-track-records.md``):

    * **A prior version need not be on the current measurement basis, and today
      none is.** Grouping every stored row by its identity pins, the ones that
      match today's constants are exactly the four CURRENT versions; each version
      they replaced differs on at least ``cost_model_id`` and ``return_basis``.
      Those pins ARE the result identity, so putting an old expectancy beside a
      new one is a cross-basis splice. ⚠ This is a property of the data, not of
      rotation: immediately after a registry-only merge the version just replaced
      IS comparable, which is why ``comparable`` is computed per version rather
      than assumed.
    * **``promotion_refusals`` cannot be reconstructed.** ``_promotion_refusals``
      computes it at read time from TODAY's gate, and what was true when the row
      was written is not stored — so reusing ``ResultArm`` would re-judge history
      under rules it never faced.

    So this answers "where did my track record go?" and names the refusal, in the
    posture #2602 item 5 sets for benchmark fields: never substitute.
    """

    strategy_version: str
    result_count: int
    last_scan_frontier_date: date | None
    last_scan_at: datetime | None
    comparable: bool
    incomparable_reasons: list[str]


class ResultRegimeCohort(BaseModel):
    """One arm's realised trades, split by the regime that held when it fired (#2437).

    ⚠ Explains a parent arm; NOT independently promotable. Portfolio path
    statistics — drawdown above all — stay on the arm, because filtering closed
    trades cannot reconstruct overlapping marked paths
    (``app/services/strategy_regime_evidence.py`` module docstring).

    Two absences the reader must render differently, both enforced by
    ``RegimeCohort.__post_init__`` on the writer side:

    - **A regime with no row had no realised trade in this arm.** Every stored
      cohort carries ``trade_count >= 1``, so the five labels are never all
      present. "No trades in bear_volatile" is a measurement, not a gap.
    - **``profit_factor`` is null exactly when ``losing_trade_count == 0``** —
      the ratio has no denominator. That is the strongest possible cohort, and
      rendering it as a blank cell says the opposite.

    ``unclassified`` is its own label, not an error: the regime is classified on
    the entry SIGNAL date, and a date the regime series does not cover cannot be
    labelled without conditioning on state the strategy did not have.
    """

    # The producer's own alias, not a copy of its members: a label added there
    # must not need a matching edit here to be renderable.
    regime: RegimeCohortLabel
    trade_count: int
    instrument_count: int
    decision_date_count: int
    losing_trade_count: int
    expectancy_pct: Decimal
    expectancy_ci_low_pct: Decimal | None
    expectancy_ci_high_pct: Decimal | None
    profit_factor: Decimal | None
    worst_trade_pct: Decimal
    # ⚠ NULL AS A GROUP, never singly: `RegimeCohort.__post_init__` refuses a
    # partially-populated bootstrap, so a null CI and a null effective sample
    # mean "this cohort was not bootstrapped", not "one number went missing".
    effective_sample_size: Decimal | None


class ResultArm(BaseModel):
    result_version: str
    purpose: Literal["harness_validation", "capital_candidate"]
    ambiguity_arm: str
    quarantine_arm: str
    universe_basis: str
    corpus_version: str
    cost_model_id: str
    sizing_rule: str
    benchmark_rule: str
    return_basis: str
    ambiguity_rule_version: str
    position_rule_set_version: str
    outcome_rule_set_version: str
    input_rule_set_version: str
    evaluated_instrument_count: int
    trade_count: int
    losing_trade_count: int
    open_trade_count: int
    unpriced_trade_count: int
    expectancy_per_trade_pct: Decimal
    expectancy_ci_low_pct: Decimal | None
    expectancy_ci_high_pct: Decimal | None
    total_return_pct: Decimal
    cagr_pct: Decimal
    sharpe: Decimal
    sortino: Decimal | None
    max_drawdown_pct: Decimal
    profit_factor: Decimal | None
    exposure_time_pct: Decimal
    turnover_annualised: Decimal
    return_vs_buy_and_hold_pct: Decimal
    deflated_sharpe: Decimal | None
    # #2623 gap 1. ⚠ The three hold figures are null for every one of the 324
    # stored rows and stay that way: they populate FORWARD ONLY, because
    # backfilling means re-running the backtests, which charges the trial
    # register (#2599/#2616). `metric_set_id` is what makes that null readable —
    # `criterion7-v1` is a row written before the measurement existed, whereas a
    # null under `criterion7-v2` is a writer defect (`sql/347` CHECKs it). The
    # reader must render those two differently, so the id ships with them.
    #
    # ⚠ `median_hold_days` must never be displayed alone. It is right-censored
    # and the direction of the bias is NOT determinable a priori — a position
    # opened just before the window end is still open and short — so
    # `open_trade_count` and `unpriced_trade_count` belong beside it. They are
    # separate exclusions and neither implies the other.
    metric_set_id: str
    median_hold_days: Decimal | None
    hold_days_p25: Decimal | None
    hold_days_p75: Decimal | None
    promotion_refusals: list[str]
    # Ordered by `REGIME_COHORT_DISPLAY_ORDER`, never by the storage order.
    # Short of five whenever a regime saw no trade, because a cohort row needs
    # `trade_count >= 1`.
    #
    # ⚠ EMPTY IS TWO DIFFERENT STATEMENTS and the reader must separate them on
    # `trade_count`, exactly as `metric_set_id` separates the hold-period nulls:
    # empty with `trade_count == 0` means the arm realised no trade; empty with
    # `trade_count > 0` means the row PREDATES the cohort writer (#2726) and was
    # never split — not "no trades in any regime". Backfilling is not available
    # either way, since it means re-running the backtest and charging the trial
    # register (#2599/#2616), so these rows stay empty forever.
    regime_cohorts: list[ResultRegimeCohort]


# Fields on `ResultArm` that are COMPUTED rather than selected, and so must not
# be read off the result row. Named once: the row-splat below skips exactly this
# set, so adding a computed field cannot leave a `KeyError` behind.
_RESULT_ARM_COMPUTED_FIELDS: Final[frozenset[str]] = frozenset({"promotion_refusals", "regime_cohorts"})

# Bull before bear, quiet before volatile, `unclassified` last — the producer's
# own declaration order (`RegimeCohortLabel`), taken rather than restated so a
# label added there lands in a defined slot instead of an arbitrary one.
# ⚠ NOT the storage order: `build_regime_cohorts` writes `sorted(grouped)`,
# which is alphabetical and puts bear before bull.
REGIME_COHORT_DISPLAY_ORDER: Final[tuple[str, ...]] = get_args(RegimeCohortLabel)


class EvidenceWindow(BaseModel):
    window_id: str
    label: str
    window_start: date
    window_end: date
    status: Literal["missing", "partial", "complete"]
    arms: list[ResultArm]


class WalkForwardFold(BaseModel):
    """One block of criterion 5's split (#2823).

    ⚠ ``first_date`` / ``last_date`` bound the **test** block, not a training
    interval — ``app/services/walk_forward.py``: *"One contiguous block of the
    panel axis, held out for testing."*

    ⚠ The four counts are ONE population re-classified by this fold, and
    ``FoldCensus.total`` asserts exactly that. Summing any of them across folds
    counts the same observations ``fold_count`` times, so no total is exposed
    here and none may be rendered.

    ⚠ NO PER-FOLD PERFORMANCE FIELD EXISTS AND NONE MAY BE ADDED. §5.3: the
    split is a validity GATE, not a training loop, and a per-fold number *"would
    invite exactly the 'which fold did best' search criterion 6 exists to
    bound"*.

    Two legitimate zeroes (``sql/269``): ``test_count`` may be 0 on a fold that
    spans real dates when no observation STARTS inside a thin era, and
    ``embargo_bars`` 0 means *"nothing to measure on this fold's training
    side"* — never that the embargo was skipped.
    """

    fold_index: int
    first_date: date
    last_date: date
    bar_count: int
    #: MEASURED, on the PANEL-date axis — not instrument bars, not calendar days
    #: and not a declared holding period. It is the maximum panel-axis label span
    #: over this fold's own post-purge training set, so it varies per fold and
    #: needs no constant from any strategy.
    embargo_bars: int
    test_count: int
    train_count: int
    #: Training observations whose LABEL WINDOW overlaps the test block.
    purged_count: int
    #: Training observations that START in the window immediately FOLLOWING the
    #: test block. A separate verdict from ``purged_count`` and not a second
    #: symmetric purge — collapsing the two would make §5.3's finding about
    #: their relative size unreportable.
    embargoed_count: int


class WalkForwardSplit(BaseModel):
    """The strategy's stored split, or the named reason it has none (#2823).

    Grain is the STRATEGY CARD, not the arm and not the evidence window: the
    geometry is identical across all four stored arms (measured — see
    ``strategy_walk_forward_evidence``), and the folds sit inside the in-sample
    prefix, so they belong to no hold-out window.

    ⚠ The construction is **purged K-fold over contiguous blocks**, NOT an
    anchored or rolling walk-forward, whatever the table's name suggests. Both
    sides of a test block carry training data; that is what leaves room for the
    embargo at all.
    """

    folds: list[WalkForwardFold]
    #: The STORED id, never today's constant — a split cut under a superseded
    #: construction stays readable as that construction.
    walk_forward_model_id: str | None
    fold_count: int | None
    #: Which arm's census the counts are. The geometry is arm-invariant; the
    #: census is not, because masking changes the universe.
    quarantine_arm: str | None
    window_start: date | None
    window_end: date | None
    #: Non-null exactly when ``folds`` is empty.
    unavailable_reason: SplitUnavailableReason | None


class AbstentionConditionView(BaseModel):
    #: A named input the candidate refused without, e.g. ``as_traded_price_basis``.
    reason: str
    decision_count: int


class FailedCohortView(BaseModel):
    #: ``all`` for the unpooled population, else ``dimension=value|...``.
    cohort: str
    refusals: list[str]


class StrategyOperatingDomainView(BaseModel):
    """Where this version is proven to work and when it abstains (#2508).

    Source: ``app/services/strategy_operating_domain.py``. Proven cohorts come
    only from stored two-fold-plus-untouched stability evidence; none is stored
    yet, so every card reads ``not_proven`` / ``no_stored_cohort_evidence``.
    Decision counts are on the SCAN basis, from ``strategy_decision_contexts``.

    ⚠ RESEARCH ONLY: never read by ``allocation_ready`` or ``allocation_refusals``.
    """

    status: DomainStatus
    not_proven_reason: NotProvenReason | None
    proven_cohorts: list[str]
    failed_cohorts: list[FailedCohortView]
    decisions_recorded: int
    eligible_decisions: int
    refused_decisions: int
    abstention_conditions: list[AbstentionConditionView]
    research_only: Literal[True] = True


class StrategyOverview(BaseModel):
    strategy_id: str
    strategy_version: str
    purpose: Literal["harness_validation", "capital_candidate"]
    title: str
    description: str
    exit_timing: str
    runnable: bool
    forward_outcome_supported: bool
    exclusion_reason: str | None
    scan: ScanHealth
    evidence_windows: list[EvidenceWindow]
    #: Criterion 5's split for this version, per strategy rather than per window
    #: — the folds partition the in-sample prefix and belong to no hold-out
    #: window (#2823).
    walk_forward_split: WalkForwardSplit
    prior_versions: list[PriorVersionTrackRecord]
    # ⚠ NOT a prior-version summary, despite the name: `_RESULT_COUNTS_SQL`
    # filters on the CURRENT versions, so this counts rows under the current
    # version that match no declared window. Reads 0 for all four strategies.
    legacy_result_count: int
    all_recent_evidence_complete: bool
    stage: str | None
    attribution: StrategyAttributionView
    fire_rate: StrategyFireRateView
    pnl: StrategyPnlView
    allocation: StrategyAllocationView
    allocation_ready: bool
    allocation_refusals: list[str]
    #: The one ordered step `POST /{id}/advance` would take from this stage (#2770),
    #: NAMED ALONGSIDE its refusals rather than nulled by them — an operator who
    #: cannot act needs to know which step is blocked, not that there is no step.
    #: `null` means a terminal stage with no forward edge.
    #: ⚠ ADVISORY. A page cannot be transactionally coupled to a later request, so
    #: the transaction stays authoritative and a stale page gets a 409 to render.
    next_operator_action: OperatorAction | None
    next_operator_action_refusals: list[str]
    operating_domain: StrategyOperatingDomainView


class StrategyAttributionView(BaseModel):
    fired_entries: int
    funded_entries: int
    rejected_entries: int
    resolved_entries: int
    winning_entries: int
    win_rate: Decimal | None
    median_days_to_outcome: Decimal | None
    signals_last_30_days: int
    shadow_average_return_pct: Decimal | None
    funded_shadow_average_return_pct: Decimal | None
    rejected_shadow_average_return_pct: Decimal | None
    opportunity_gap_pct: Decimal | None
    funded_capture_rate: Decimal | None
    filled_entries: int
    broker_rejected_entries: int
    fill_rate: Decimal | None
    broker_rejection_rate: Decimal | None
    average_slippage_pct: Decimal | None
    average_stressed_cost_usd: Decimal | None
    max_observed_pot_drawdown_pct: Decimal | None


class StrategyFireRateView(BaseModel):
    """Entry fire evidence for the current version, from the durable census.

    Source and construction: ``app/services/strategy_monitoring.py::derive_fire_rate``
    and ``docs/proposals/ta/2026-08-14-strategy-fire-rate.md``. #2623 gap 2.

    ⚠ ``fired_share_of_evaluable`` is the comparable number — dimensionless, so
    universe size does not move it. ``entries_per_calendar_week`` is throughput and
    is universe-size-dependent by design; it is ``None`` until the version has a
    bar-date axis that can carry a rate.

    ⚠ Each nullable value carries its OWN reason, because the two nulls are
    independent: a version scanned over several days on which every bar was
    ``not_evaluable`` rates at ``0.00``/week and has no share at all.
    """

    universe: str
    scanned_days: int
    #: ⚠ ``scanned_days`` is COVERAGE and ``decision_days`` is OPPORTUNITY, and the
    #: four counts below are measured on the second (#2811). ``None`` means the
    #: version has no published decision calendar — a per-series strategy acts on
    #: every bar it is evaluable at — and is NOT the same as ``0``, which means it
    #: has one and the scan has reached none of it.
    decision_days: int | None
    fired_days: int
    fired_entry_signals: int
    evaluable_entry_decisions: int
    not_evaluable_entry_decisions: int
    fired_share_of_evaluable: Decimal | None
    entries_per_calendar_week: Decimal | None
    first_scanned_bar: date | None
    last_scanned_bar: date | None
    share_unavailable_reason: ShareUnavailableReason | None
    weekly_rate_unavailable_reason: WeeklyRateUnavailableReason | None


class StrategyPnlView(BaseModel):
    currency: Literal["USD"] = "USD"
    strategy_trade_count: int
    owned_position_count: int
    active_position_count: int
    close_event_count: int
    invested_capital: Decimal | None
    realised_pnl: Decimal | None
    unrealised_pnl: Decimal | None
    total_pnl: Decimal | None
    #: Fees AND distributions, netted into one signed figure, POSITIVE = cost
    #: (#2602 item 1). eToro reports overnight fees and dividends as a single
    #: `totalFees` per position and documents no way to separate them, so this
    #: **may be negative** when distributions exceed carry. Do not render it as a
    #: magnitude, and do not label it "fees" alone.
    #:
    #: ⚠ NOT deducted from `total_pnl`.
    observed_fees: Decimal | None
    complete: bool
    incomplete_reasons: list[str]


class StrategyAllocationView(BaseModel):
    deployment_id: int | None
    capital_limit: Decimal
    currency: str
    enabled: bool
    revision: int | None
    reserved_capital: Decimal
    invested_capital: Decimal | None
    remaining_capital: Decimal
    policy_configured: bool
    max_drawdown_limit_pct: Decimal | None
    ticket_sizing_mode: Literal["percent", "fixed"] | None
    ticket_value: Decimal | None
    max_ticket_amount: Decimal | None


class StrategyEntryBlockView(BaseModel):
    new_entries_blocked: bool
    global_kill_active: bool
    global_kill_reason: str | None
    global_kill_activated_at: datetime | None
    global_kill_activated_by: str | None
    execution_block_reasons: list[str]


class StrategyPortfolioMandateView(BaseModel):
    configured: bool
    policy_version: str
    risk_profile: Literal["unconfigured", "cautious", "balanced", "growth"]
    target_volatility_pct: Decimal | None
    max_portfolio_drawdown_pct: Decimal | None
    max_loss_per_position_pct: Decimal | None
    max_daily_loss_pct: Decimal | None
    active_risk_budget_pct: Decimal | None
    cash_reserve_pct: Decimal | None
    max_concurrent_positions: int | None
    shorts_allowed: bool
    leverage_allowed: bool


class StrategyPaperPoolView(BaseModel):
    configured: bool
    enabled: bool
    capital_limit: Decimal
    capital_mode: Literal["fixed", "compound"]
    #: #2843. Who may approve a stage promotion under this authority.
    approval_mode: Literal["manual", "autonomous"]
    #: #3471 §8. Demo-only; ``None`` = the mandate's own ``max_concurrent_positions``.
    max_concurrent_positions_override: int | None = None
    effective_max_concurrent_positions: int | None = None
    effective_capital: Decimal | None
    currency: Literal["USD"] = "USD"
    reserved_capital: Decimal
    invested_capital: Decimal | None
    remaining_capital: Decimal | None
    capital_observation_complete: bool
    mandate: StrategyPortfolioMandateView
    available_mandates: list[StrategyPortfolioMandateView]


def _mandate_view(
    risk_profile: Literal["unconfigured", "cautious", "balanced", "growth"],
) -> StrategyPortfolioMandateView:
    mandate = mandate_for_profile(risk_profile)
    return StrategyPortfolioMandateView(
        configured=mandate.configured,
        policy_version=mandate.policy_version,
        risk_profile=mandate.risk_profile,
        target_volatility_pct=mandate.target_volatility_pct,
        max_portfolio_drawdown_pct=mandate.max_portfolio_drawdown_pct,
        max_loss_per_position_pct=mandate.max_loss_per_position_pct,
        max_daily_loss_pct=mandate.max_daily_loss_pct,
        active_risk_budget_pct=mandate.active_risk_budget_pct,
        cash_reserve_pct=mandate.cash_reserve_pct,
        max_concurrent_positions=mandate.max_concurrent_positions,
        shorts_allowed=mandate.shorts_allowed,
        leverage_allowed=mandate.leverage_allowed,
    )


class EvidenceRefreshView(BaseModel):
    frozen_through: date
    completed_windows: int
    partial_windows: int
    total_windows: int
    status: Literal["idle", "queued", "running", "failed", "complete"]
    request_id: int | None
    requested_at: datetime | None
    finished_at: datetime | None
    last_error: str | None
    progress: dict[str, object] | None


AutomationReadinessState = Literal[
    "no_capital_candidates",
    "historical_validation_incomplete",
    "assessment_policy_missing",
    "prospective_evidence_missing",
    "prospective_evidence_failed",
    "prospective_evidence_stale",
    "candidate_evidence_incomplete",
    "ready",
]


class AutomationReadinessView(BaseModel):
    ready: bool
    state: AutomationReadinessState
    capital_candidate_count: int
    historically_ready_candidate_count: int
    prospectively_ready_candidate_count: int
    assessment_policy_id: str | None
    assessed_scope_count: int
    passed_scope_count: int
    fresh_passed_scope_count: int
    resolved_forecasts: int
    target_first_count: int
    stop_first_count: int
    timeout_count: int
    latest_checked_at: datetime | None
    worst_normalized_brier_score: Decimal | None
    weakest_brier_skill_score: Decimal | None
    worst_classwise_calibration_error: Decimal | None
    blockers: list[str]


class AccountEquityEvidenceView(BaseModel):
    status: Literal["unavailable", "collecting"]
    #: ⚠ `difference` is measured against `official_comparand`, NOT against
    #: `official_equity` — eToro folds copy-trader mirrors and pending orders into
    #: `official_total_invested`, which the local book does not hold. What that folding
    #: adds is reported separately as `residual_not_in_local_book` (#2602 item 4).
    reconciliation_state: Literal["unavailable", "refused", "reconciled", "diverged"]
    reconciliation_rule_version: str
    days_collected: int
    snapshot_date: date | None
    observed_at: datetime | None
    account_currency_id: int | None
    currency: str | None
    official_equity: Decimal | None
    official_available_cash: Decimal | None
    official_total_invested: Decimal | None
    official_unrealised_pnl: Decimal | None
    official_direct_long_market_value: Decimal | None
    official_comparand: Decimal | None
    residual_not_in_local_book: Decimal | None
    local_eod_currency: str | None
    local_eod_value: Decimal | None
    local_eod_value_in_account_currency: Decimal | None
    #: The local book re-priced at the broker's own per-position marks — the left operand
    #: of `difference` since `f0-reconcile-v2` (#3068). Distinct from the field above,
    #: which stays the stored end-of-day total merely converted; the panel needs both for
    #: the subtraction to be checkable.
    local_eod_value_at_official_marks: Decimal | None
    local_eod_positions_priced: int | None
    local_eod_stale_mark_positions: int | None
    difference: Decimal | None
    tolerance: Decimal | None
    comparable: bool
    incomplete_reasons: list[str]
    #: #2844 clause 3 — the consecutive-green countdown before live enablement.
    #:
    #: ⚠ These describe a DIFFERENT object from every field above. The fields above are
    #: the LATEST broker day, recomputed live on this request; the countdown is FROZEN
    #: history over the countdown calendar, which excludes weekends and every day the
    #: broker sync missed. They can legitimately disagree — `reconciliation_state` can read
    #: `refused` beside a five-day streak, because the latest day is typically the one the
    #: 0-3 day local-snapshot lag has not decided yet. `countdown_newest_counted_date` is
    #: what the streak is as-of; `countdown_stop_reason` is why it stopped where it did.
    countdown_green_days: int
    countdown_required_days: int
    countdown_newest_counted_date: date | None
    countdown_stop_reason: str | None
    countdown_rule_version: str


#: #2602 item 5.  Named refusal states for the two benchmark fields F-0 owes the
#: operator — S&P 500 total return in base currency, and CPIH real return.  The
#: rendering IS the v1 deliverable for those fields: no splice, and no price-only
#: substitution labelled as total return.
#:
#: ⚠ A refusal code can itself be a false claim, which is the same dishonesty
#: read backwards.  The two codes the ticket names are attached only where they
#: are TRUE; where neither is, the third code below says what is actually the
#: case.  See ``BENCHMARK_REFUSALS`` for the per-benchmark reasoning.
#:
#: ⚠⚠ Each code's meaning is its DEFINITION here, not its English connotation —
#: a consumer acting on the token alone must be acting on the line beneath it.
#: This block is the contract; ``detail`` is the evidence for one application of
#: it (Codex ckpt-2 P2, which read ``unlicensed`` as a finding about a licensor).

#: NOT "this source's licence forbids us". It asserts OUR review state: no free
#: total-return source has been reviewed and found legally usable. #2602's own
#: wording defines it that way — *"until a legal free source passes review"*.
BENCHMARK_SOURCE_UNLICENSED: Final = "benchmark_source_unlicensed"
#: A candidate series exists but is not the thing the field names.
BENCHMARK_IDENTITY_UNVERIFIED: Final = "benchmark_identity_unverified"
#: Neither of the above applies: nothing is ingested, so there is no candidate
#: series whose licence or identity could be at issue. A fact about our schema.
BENCHMARK_SERIES_NOT_INGESTED: Final = "benchmark_series_not_ingested"

BENCHMARK_REFUSAL_CODES: Final = (
    BENCHMARK_SOURCE_UNLICENSED,
    BENCHMARK_IDENTITY_UNVERIFIED,
    BENCHMARK_SERIES_NOT_INGESTED,
)


class BenchmarkRefusalReason(BaseModel):
    """One named reason a benchmark comparison is refused, with its evidence.

    ``detail`` travels with the code deliberately.  The alternative — the client
    mapping code to sentence — puts a claim about a third party's licence terms
    in two places, and the copy nobody re-reads is the one that goes stale.
    """

    model_config = ConfigDict(frozen=True)

    code: str
    detail: str


class BenchmarkRefusal(BaseModel):
    """Why one benchmark field carries no number.

    Shape follows the codebase's existing capability idiom —
    ``live_strategy_activation_available: Literal[False]`` paired with
    ``live_strategy_activation_blocker`` on :class:`StrategyOverviewResponse` —
    generalised to N benchmarks with N reasons, because more than one blocker
    genuinely applies to the S&P field.
    """

    model_config = ConfigDict(frozen=True)

    benchmark: str
    label: str
    reasons: tuple[BenchmarkRefusalReason, ...]


BENCHMARK_REFUSALS: Final = (
    BenchmarkRefusal(
        benchmark="sp500_total_return",
        label="S&P 500 total return",
        reasons=(
            BenchmarkRefusalReason(
                code=BENCHMARK_SOURCE_UNLICENSED,
                detail=(
                    "We have reviewed no free S&P 500 total-return source and found it "
                    "legally usable. This states our review status, not a finding about "
                    "any licensor's terms — the index licensor's terms page refuses "
                    "automated fetches and has not been read here."
                ),
            ),
            BenchmarkRefusalReason(
                code=BENCHMARK_IDENTITY_UNVERIFIED,
                detail=(
                    "Every S&P series we hold is a tracking ETF's PRICE (SPY, IVV, VOO) "
                    "or eToro's SPX500 price index, not the index's total return. "
                    "Substituting one is the mislabelling this refusal exists to prevent."
                ),
            ),
        ),
    ),
    BenchmarkRefusal(
        benchmark="cpih_real_return",
        label="CPIH real return",
        # ⚠ NOT `benchmark_source_unlicensed`.  ONS publishes most of its website
        # content under the Open Government Licence, which permits commercial
        # reuse with attribution — so "unlicensed" is not established, and a code
        # asserting it would be the mirror image of a price-only splice.  We also
        # cannot claim the converse: "most content" is not the same as "this
        # series".  What IS verifiable is a fact about our own system, and that is
        # what the code states.
        reasons=(
            BenchmarkRefusalReason(
                code=BENCHMARK_SERIES_NOT_INGESTED,
                detail=(
                    "No CPI/CPIH series is ingested — no inflation table exists in "
                    "the schema. This is an unbuilt ingest, not a licensing or "
                    "identity blocker."
                ),
            ),
        ),
    ),
)


class StrategyOverviewResponse(BaseModel):
    as_of: datetime
    demo_connection: bool
    execution_enabled: bool
    live_execution_enabled: bool
    live_strategy_activation_available: Literal[False] = False
    live_strategy_activation_blocker: Literal["live_strategy_broker_contract_not_validated"] = (
        "live_strategy_broker_contract_not_validated"
    )
    storage_policy: Literal["fired_signals_and_material_mutations_only"] = "fired_signals_and_material_mutations_only"
    entry_block: StrategyEntryBlockView
    paper_pool: StrategyPaperPoolView
    automation_readiness: AutomationReadinessView
    account_equity_evidence: AccountEquityEvidenceView
    evidence_refresh: EvidenceRefreshView
    #: #2602 item 5.  Page-level, not per-series: the operator must learn why
    #: there is no benchmark even when the P&L history request is the one that
    #: failed, and this payload is the one the Strategies workspace cannot render
    #: without.  The two history responses carry the same constant so a client
    #: reading either alone still gets the reason next to the flag.
    benchmark_refusals: tuple[BenchmarkRefusal, ...] = BENCHMARK_REFUSALS
    strategies: list[StrategyOverview]


class EvidenceRefreshRequestResponse(BaseModel):
    request_id: int
    status: Literal["queued", "running"]
    already_active: bool


class StrategyPaperPoolUpdateRequest(BaseModel):
    enabled: bool
    capital_limit: Decimal = Field(ge=0, max_digits=18, decimal_places=6)
    capital_mode: Literal["fixed", "compound"] = "fixed"
    risk_profile: Literal["unconfigured", "cautious", "balanced", "growth"]
    #: #2843. ⚠⚠ ``None`` means CARRY THE CURRENT VALUE FORWARD, resolved from
    #: ``load_paper_pool`` inside the same locked transaction. It does NOT mean
    #: ``"manual"``. Omission is the common case for every existing client and for
    #: every edit that is not about approval; making it a reset would let an
    #: unrelated capital-limit change silently revoke autonomy and report success.
    approval_mode: Literal["manual", "autonomous"] | None = None
    #: #3471 §8. OMITTED carries the current value forward, same reason as ``approval_mode``;
    #: an explicit ``null`` clears it. Demo-only, enforced by ``configure_paper_pool``.
    max_concurrent_positions_override: int | None = Field(default=None, gt=0)
    reason: str = Field(min_length=1, max_length=1000)

    def resolve_concurrency_override(self, current: int | None) -> int | None:
        """Omitted -> ``current``; present (a value or ``null``) -> as sent."""
        if "max_concurrent_positions_override" in self.model_fields_set:
            return self.max_concurrent_positions_override
        return current

    @model_validator(mode="after")
    def enabled_requires_capital(self) -> StrategyPaperPoolUpdateRequest:
        if self.enabled and self.capital_limit <= 0:
            raise ValueError("enabled paper pool requires positive capital")
        if self.enabled and self.risk_profile == "unconfigured":
            raise ValueError("enabled paper pool requires a configured portfolio risk mandate")
        # ⚠ NO autonomous-needs-a-mandate CHECK HERE, deliberately (review NITPICK on
        # PR #2856). The rule cannot be stated completely at this layer: a request may
        # OMIT `approval_mode` and carry an existing `autonomous` forward while setting
        # `risk_profile="unconfigured"`, and a validator cannot see the stored value.
        # A check that fires on the literal field only would enforce the rule on one
        # path and not the other — worse than absent, because it reads as coverage.
        # `configure_paper_pool` owns it in full, against the RESOLVED mode, and its
        # StrategyControlError is already mapped to a 409 here. Same reasoning
        # `CoreMandateUpdateRequest` gives for carrying shape and no invariants.
        return self


class CoreMandateUpdateRequest(BaseModel):
    """One core/cash mandate revision, plus the ACCOUNT to prove it against.

    ⚠ The mandate itself is account-agnostic — one series of revisions, no
    account column — but its eligibility proof is not: ``require_core_eligibility``
    resolves the live credential pair for ``(operator, provider, environment)``
    and refuses a proof observed under any other. So the account has to be named
    on the request. Same shape as ``app/api/broker_credentials.py``, including
    the ``"demo"`` default, rather than a second convention.

    ⚠⚠ NO MANDATE INVARIANT IS RESTATED HERE. The percentage bounds, the
    complement rule and the enabled-needs-an-instrument rule all live in
    ``validate_core_mandate``, which is also what the tests and any future caller
    exercise. A Pydantic copy would be a second place for them to drift, and the
    #2623 lesson is that the copy nobody edits is the one that goes wrong. These
    fields carry SHAPE only.
    """

    enabled: bool
    core_instrument_id: int | None = None
    core_target_pct: Decimal = Field(max_digits=9, decimal_places=6)
    liquidity_reserve_pct: Decimal = Field(max_digits=9, decimal_places=6)
    rebalance_band_pct: Decimal = Field(max_digits=9, decimal_places=6)
    min_rebalance_amount: Decimal = Field(max_digits=18, decimal_places=6)
    reason: str = Field(min_length=1, max_length=1000)
    provider: str = Field(default="etoro", min_length=1, max_length=64)
    environment: str = Field(default="demo", min_length=1, max_length=16)


class CoreMandateResponse(BaseModel):
    """The stored mandate, or its absence.

    ⚠ ``cash_target_pct`` is the service's derived complement, never a stored
    second column — rendering it beside the target is what stops a reader
    inventing their own subtraction against a different basis.
    """

    configured: bool
    event_id: int | None = None
    revision: int | None = None
    enabled: bool | None = None
    base_currency: str | None = None
    core_instrument_id: int | None = None
    core_target_pct: Decimal | None = None
    cash_target_pct: Decimal | None = None
    liquidity_reserve_pct: Decimal | None = None
    rebalance_band_pct: Decimal | None = None
    min_rebalance_amount: Decimal | None = None
    policy_version: str | None = None


class CoreCandidateCoverageResponse(BaseModel):
    instrument_id: int
    symbol: str
    observed_trading_days: int
    first_observed_date: date | None
    last_observed_date: date | None


class CoreSleeveBlockerResponse(BaseModel):
    code: Literal[
        "core_evidence_collecting",
        "core_verdict_untranscribed",
        "core_verdict_cash",
        "core_candidates_missing",
        "core_selection_invalid",
        "core_mandate_unconfigured",
        "core_mandate_disabled",
        "core_mandate_policy_unsupported",
        "core_mandate_selection_mismatch",
        "core_demo_required",
        "core_order_unresolved",
        "core_order_unresolved_lookup_missed",
        "core_capital_authority_incomplete",
        "core_live_snapshot_required",
        "core_paper_pool_unconfigured",
        "core_paper_pool_disabled",
        "core_sandbox_exceeded",
    ]
    detail: str


class CoreSleeveResponse(BaseModel):
    state: Literal["evidence_collecting", "awaiting_verdict", "ready", "cash", "unavailable"]
    declared_outcome: Literal["pass", "cash"] | None = None
    """What #2833's reviewed verdict ANSWERED, on its own axis (#3037).

    Separate from ``state`` because the two come apart: a reviewed ``pass`` naming a venue
    the execution path cannot session-check is operationally ``unavailable``, and a single
    axis could not then say a verdict had been reached at all."""
    selected_instrument_id: int | None
    selected_symbol: str | None
    evidence_ref: str | None
    required_trading_days: int
    observed_trading_days: int
    earliest_possible_verdict_at: datetime
    max_cost_bps: int
    candidates: list[CoreCandidateCoverageResponse]
    mandate: CoreMandateResponse
    can_configure: bool
    can_enable_pool: bool
    can_rebalance: bool
    can_resume: bool
    pending_order_id: int | None
    execution_action: Literal["blocked", "rebalance", "resume"]
    blockers: list[CoreSleeveBlockerResponse]
    environment: Literal["demo", "real"]
    buy_only: bool = True
    alpha_input_used: bool = False
    household_tax_caveat: str = (
        "No supported public-API route into eToro's Stocks & Shares ISA is established. "
        "Compare an ISA elsewhere using personal tax, FX and dealing costs, and expected turnover; "
        "#2915's £50,000 sensitivity was mixed, not a universal ISA advantage."
    )
    #: #2833's caveat (b), not carried verbatim. What each clause rests on, the
    #: two claims already retracted from it, and the conversion boundary on this
    #: route: ``docs/proposals/ta/2026-09-21-core-sleeve-currency-caveat.md``.
    #:
    #: ⚠ Do not widen this sentence from that page or from this comment. Both
    #: retractions were scope claims taken on someone's word, which is the
    #: failure ``docs/review-prevention-log.md`` records under "A negative claim
    #: is only as wide as the thing you grepped". Re-run the checks named there.
    #: ⚠ #3274 asked whether the broker's `GBP` label is correct for a USD-quoted
    #: instrument. Measured 2026-09-21: it is, and the third retraction in the doc
    #: is the fallout. `£` here is OURS -- `display_currency` from
    #: `get_runtime_config` -- because `_parse_direct_position`
    #: (`app/providers/implementations/etoro_broker.py:1840`) maps no currency key
    #: off the position payload. ⚠ That is a statement about OUR PARSER, not about
    #: what eToro sends; anything it does send survives only in `raw_payload`.
    household_currency_caveat: str = (
        "Sterling is not the unit this sleeve is run in. Where the core sleeve holds a "
        "USD-quoted instrument, a household measuring it in GBP carries GBP/USD exposure "
        "on the whole position value and not only on its return, and this engine does "
        "not hedge it. Where the positions table shows £ against that holding, the "
        "figure is this engine's own conversion, at a stored rate of GBP per USD that "
        "this read does not transact at and that can be older than the last FX refresh. "
        "Converting when you fund or withdraw is a household cost that the "
        "preregistered ceiling, which prices round-trip spread, does not include."
    )


def _core_pool_activation_ready(
    *,
    selection: CoreSelection,
    mandate: CoreMandate | None,
    environment: str,
) -> bool:
    """Whether core evidence can authorise the shared paper pot's first enable.

    This deliberately excludes the pot itself: requiring an enabled pot here
    would make the only endpoint that enables it unreachable. It also grants no
    order authority. The attended executor separately re-proves current broker
    eligibility, capital headroom, kill-switch state and every submission guard.
    """
    return (
        selection.ready
        and mandate is not None
        and mandate.enabled
        and mandate.policy_version == CORE_MANDATE_POLICY_VERSION
        and mandate.core_instrument_id == selection.selected_instrument_id
        and environment == "demo"
    )


class CoreRebalanceResponse(BaseModel):
    state: Literal["held", "refused", "submitted", "submission_uncertain", "closed", "reconcile_required"]
    reason_code: str
    intent_id: int | None
    trade_id: int | None
    order_id: int | None
    amount: Decimal
    submission_policy_version: str
    preflight_policy_version: str
    broker_preflight_policy_version: str


def _core_mandate_response(mandate: CoreMandate | None) -> CoreMandateResponse:
    if mandate is None:
        return CoreMandateResponse(configured=False)
    return CoreMandateResponse(
        configured=True,
        event_id=mandate.event_id,
        revision=mandate.revision,
        enabled=mandate.enabled,
        base_currency=mandate.base_currency,
        core_instrument_id=mandate.core_instrument_id,
        core_target_pct=mandate.core_target_pct,
        cash_target_pct=mandate.cash_target_pct,
        liquidity_reserve_pct=mandate.liquidity_reserve_pct,
        rebalance_band_pct=mandate.rebalance_band_pct,
        min_rebalance_amount=mandate.min_rebalance_amount,
        policy_version=mandate.policy_version,
    )


class StrategyPnlHistoryPoint(BaseModel):
    date: date
    total_pnl: Decimal
    strategy_pnl: dict[str, Decimal]


class StrategyPnlHistoryResponse(BaseModel):
    basis: Literal["exact_owned_realised_pnl_only"] = "exact_owned_realised_pnl_only"
    total_return_available: Literal[False] = False
    benchmark_comparison_available: Literal[False] = False
    #: #2602 item 5 — the flag above says there is no benchmark; this says why.
    benchmark_refusals: tuple[BenchmarkRefusal, ...] = BENCHMARK_REFUSALS
    points: list[StrategyPnlHistoryPoint]


class StrategyWealthHistoryPoint(BaseModel):
    date: date
    principal: Decimal
    external_flow: Decimal
    realised_pnl: Decimal | None
    unrealised_pnl: Decimal | None
    total_pnl: Decimal | None
    pot_value: Decimal | None
    complete: bool
    incomplete_reasons: list[str]
    #: #3334 item 3 — time-weighted, as FRACTIONS (0.01 = 1%).  ``period_return``
    #: spans ``period_start`` close → this close, which is more than one session
    #: when an incomplete point was bridged.
    period_return: Decimal | None = None
    period_start: date | None = None
    cumulative_return: Decimal | None = None


class StrategyComparatorHurdle(BaseModel):
    #: Built from ``strategy_comparator.Hurdle`` via ``asdict``: a field on one
    #: side and not the other fails validation instead of being dropped.
    model_config = ConfigDict(extra="forbid")

    #: ``core_target_pct`` / 100, a share of the core allocator's sleeve.
    core_target_weight: Decimal | None
    #: The core's share of the pot: target × (1 − active_weight).
    core_weight: Decimal | None
    active_weight: Decimal | None
    core_mandate_event_id: int | None
    pool_event_id: int | None
    multiplier: Decimal | None
    hurdle_return: Decimal | None
    required_active_excess: Decimal | None
    unavailable_reason: HurdleUnavailableReason | None


class StrategyComparatorGbp(BaseModel):
    """#3616 slice 2 — slice 1's returns restated in GBP at ECB rates; NOT after tax.

    Spec: docs/specs/metrics/2026-10-12-3616-gbp-isa-comparator.md
    """

    #: Built from ``strategy_comparator.GbpComparison`` via ``asdict``, like the hurdle.
    model_config = ConfigDict(extra="forbid")

    fx_source: Literal["ecb_reference_fx_rates_daily"]
    fx_start_date: date | None
    fx_end_date: date | None
    #: ``φ_E / φ_S``, dimensionless.
    fx_multiplier: Decimal | None
    comparator_return: Decimal | None
    engine_return: Decimal | None
    engine_excess: Decimal | None
    unavailable_reason: GbpUnavailableReason | None


class StrategyComparator(BaseModel):
    """#3616 slice 1 — the pot against an investable UCITS S&P 500 fund.

    NOT the S&P 500 total-return index ``benchmark_refusals`` refuses.  Returns
    are unrounded cumulative FRACTIONS.  Spec:
    docs/specs/metrics/2026-10-12-3616-investable-comparator.md
    """

    model_config = ConfigDict(populate_by_name=True, extra="forbid")

    symbol: str
    instrument_id: int | None
    label: str
    basis: Literal["accumulating_ucits_market_price_return_usd"]
    window_start: date | None
    window_end: date | None
    start_close_date: date | None
    end_close_date: date | None
    comparator_return: Decimal | None = Field(alias="return")
    unavailable_reason: ComparatorUnavailableReason | None
    engine_excess: Decimal | None
    hurdle: StrategyComparatorHurdle
    gbp: StrategyComparatorGbp


class StrategyWealthHistoryResponse(BaseModel):
    basis: Literal["exact_owned_mark_to_market_nav"] = "exact_owned_mark_to_market_nav"
    #: #3334 item 3 — describes the LAST COMPLETE point.  The return runs from
    #: ``return_since``, which is inception only when inception is inside the
    #: ``days`` window.  Spec: docs/specs/metrics/2026-09-23-3334-pot-time-weighted-return.md
    total_return_available: bool = False
    return_basis: Literal["time_weighted_start_of_period_flows"] = "time_weighted_start_of_period_flows"
    return_since: date | None = None
    return_unavailable_reason: ReturnUnavailableReason | None = None
    benchmark_comparison_available: Literal[False] = False
    #: #2602 item 5 — the flag above says there is no benchmark; this says why.
    benchmark_refusals: tuple[BenchmarkRefusal, ...] = BENCHMARK_REFUSALS
    comparator: StrategyComparator
    points: list[StrategyWealthHistoryPoint]


class StrategyOwnedPosition(BaseModel):
    strategy_trade_id: int
    broker_position_id: int
    # NULL on the core/cash arm (#2603, sql/349): a mandate holding is authorised
    # by a rebalance intent, not by a signal, so it has no strategy identity to
    # report.  `strategy_title` stays non-null and carries a mandate label
    # instead, because the column is what the operator reads to tell the two
    # populations apart -- a blank there would render as an unexplained gap.
    strategy_id: str | None
    strategy_version: str | None
    strategy_title: str
    instrument_id: int
    symbol: str
    company_name: str | None
    direction: Literal["long", "short"] | None
    units: Decimal | None
    assigned_value: Decimal | None
    current_value: Decimal | None
    unrealised_pnl: Decimal | None
    unrealised_return_pct: Decimal | None
    open_rate: Decimal | None
    current_price: Decimal | None
    stop_loss_rate: Decimal | None
    take_profit_rate: Decimal | None
    opened_at: datetime | None
    currency: str
    trade_status: Literal["open", "closing", "reconcile_required"]
    valuation_available: bool


class StrategyOwnedPositionsResponse(BaseModel):
    positions: list[StrategyOwnedPosition]
    live_quote_instrument_ids: list[int]


class StrategyFill(BaseModel):
    """One broker-observed open/close of an engine-owned position (#3334)."""

    event_id: int
    broker_position_id: int
    strategy_trade_id: int
    # NULL on the core arm, as on `StrategyOwnedPosition`; the title carries the label.
    strategy_id: str | None
    strategy_title: str
    instrument_id: int
    symbol: str
    event_kind: Literal["open", "close"]
    side: Literal["buy", "sell"]
    units: Decimal
    # Instrument-native price; `price_currency` is the instrument's, not the pot's.
    price: Decimal | None
    price_currency: str | None
    executed_at: datetime
    # USD at rest (`trade_events.*_usd`), which is the pot's contract currency.
    realised_pnl: Decimal | None
    fees: Decimal | None


class StrategyPendingEntry(BaseModel):
    """An alpha entry the engine has planned or submitted but not yet filled."""

    strategy_trade_id: int
    strategy_id: str
    strategy_title: str
    instrument_id: int
    symbol: str
    trade_status: Literal["planned", "submitted", "reconcile_required"]
    # NULL only before an order row exists.  ⚠ A `planned` trade CAN carry one:
    # the executor commits the order row before the broker call and flips the
    # trade to `submitted` only on the response, so `planned` + order id means
    # "possibly at the broker", never "not sent".
    order_id: int | None
    order_status: str | None
    funded_amount: Decimal | None
    created_at: datetime


class StrategyOrderActivityResponse(BaseModel):
    money_currency: Literal["USD"] = "USD"
    fills: list[StrategyFill]
    pending_entries: list[StrategyPendingEntry]
    # True when more working entries exist than `limit` returned.
    pending_entries_truncated: bool


class StrategyPositionCloseResponse(BaseModel):
    strategy_trade_id: int
    broker_position_id: int
    state: Literal["submitted", "pending", "applied"]
    reason_code: str
    operation_id: int | None


StrategyTradeStatus = Literal["planned", "submitted", "open", "closing", "closed", "failed", "reconcile_required"]
StrategyOperationStatus = Literal[
    "intent_persisted", "submitting", "submitted", "applied", "rejected", "reconcile_required"
]
StrategyReconciliationState = Literal[
    "unresolved", "pending", "resolved", "rejected", "not_found", "ambiguous", "error"
]
StrategyCloseHistoryStatus = Literal["not_applicable", "not_closed", "complete", "incomplete", "unavailable"]


class StrategyTradeLifecycle(BaseModel):
    trade_status: StrategyTradeStatus | None
    ownership_count: int
    broker_position_id: int | None
    ownership_status: Literal["active", "released"] | None
    position_claimed_at: datetime | None
    position_released_at: datetime | None
    position_release_reason: str | None
    latest_operation_type: Literal["fixed_exit_repair", "stop_ratchet", "close"] | None
    latest_operation_id: int | None
    latest_operation_order_id: int | None
    latest_operation_trigger: str | None
    latest_operation_status: StrategyOperationStatus | None
    latest_operation_created_at: datetime | None
    latest_operation_submitted_at: datetime | None
    latest_operation_resolved_at: datetime | None
    latest_operation_error: str | None
    latest_reconciliation_state: StrategyReconciliationState | None
    latest_reconciliation_broker_status: str | None
    latest_reconciliation_attempt_count: int | None
    latest_reconciliation_updated_at: datetime | None
    latest_reconciliation_error: str | None
    close_event_count: int | None
    realised_pnl_usd: Decimal | None
    observed_fees_usd: Decimal | None
    close_history_status: StrategyCloseHistoryStatus
    incomplete_reasons: list[str]


class FiredSignal(BaseModel):
    signal_id: int
    strategy_id: str
    strategy_version: str
    instrument_id: int
    symbol: str
    company_name: str | None
    signal_bar_date: date
    signal_kind: str
    fill_bar_date: date
    fill_price: Decimal
    universe: str
    outcome: str | None
    exit_bar_date: date | None
    exit_price: Decimal | None
    gross_return_pct: Decimal | None
    outcome_reason: str | None
    funding_status: Literal["funded", "rejected", "not_applicable"]
    funding_reason: str
    funded_amount: Decimal | None
    strategy_trade_id: int | None
    execution_status: str | None
    actual_fill_price: Decimal | None
    slippage_pct: Decimal | None
    trade_lifecycle: StrategyTradeLifecycle | None


class FiredSignalsResponse(BaseModel):
    items: list[FiredSignal]
    next_cursor: int | None


class AllocationUpdateRequest(BaseModel):
    strategy_version: str = Field(min_length=1, max_length=200)
    capital_limit: Decimal = Field(ge=0, max_digits=18, decimal_places=6)
    enabled: bool
    reason: str = Field(min_length=1, max_length=1000)

    @model_validator(mode="after")
    def enabled_requires_capital(self) -> AllocationUpdateRequest:
        if self.enabled and self.capital_limit <= 0:
            raise ValueError("enabled allocation requires positive capital")
        return self


class AllocationUpdateResponse(BaseModel):
    strategy_id: str
    strategy_version: str
    deployment_id: int
    capital_limit: Decimal
    currency: str
    enabled: bool
    revision: int


class StrategyInitialPaperSetupRequest(BaseModel):
    """#2859 — every limit on the first paper policy, supplied explicitly.

    ⚠ No defaults, deliberately, matching ``configure_execution_policy``'s own
    rule: every number here can authorise or refuse capital, so it has to be an
    operator decision that appears in the audit stream rather than a constant
    nobody chose. That is why this model is long.
    """

    strategy_version: str = Field(min_length=1, max_length=200)
    capital_limit: Decimal = Field(gt=0, max_digits=18, decimal_places=6)
    ticket_sizing_mode: Literal["percent", "fixed"]
    ticket_value: Decimal = Field(gt=0, max_digits=18, decimal_places=6)
    max_ticket_amount: Decimal = Field(gt=0, max_digits=18, decimal_places=6)
    stop_loss_pct: Decimal = Field(gt=0, lt=100)
    take_profit_pct: Decimal = Field(gt=0)
    max_quote_age_seconds: int = Field(gt=0)
    max_scan_age_seconds: int = Field(gt=0)
    max_halt_feed_age_seconds: int = Field(gt=0)
    max_cost_age_seconds: int = Field(gt=0)
    max_reconciliation_age_seconds: int = Field(gt=0)
    max_instrument_exposure_pct: Decimal = Field(gt=0, le=100)
    max_portfolio_exposure_pct: Decimal = Field(gt=0, le=100)
    max_drawdown_pct: Decimal = Field(gt=0, lt=100)
    min_net_expectancy_pct: Decimal = Field(ge=0)
    cost_stress_multiplier: Decimal = Field(ge=1)
    reason: str = Field(min_length=1, max_length=1000)

    @model_validator(mode="after")
    def valid_ticket_shape(self) -> StrategyInitialPaperSetupRequest:
        if self.ticket_sizing_mode == "percent" and self.ticket_value > 100:
            raise ValueError("percent ticket value must be in (0, 100]")
        if self.ticket_sizing_mode == "fixed" and self.ticket_value > self.max_ticket_amount:
            raise ValueError("fixed ticket value cannot exceed its hard maximum")
        if self.max_ticket_amount > self.capital_limit:
            raise ValueError("hard ticket maximum cannot exceed the strategy capital limit")
        return self


class StrategyInitialPaperSetupResponse(BaseModel):
    strategy_id: str
    strategy_version: str
    deployment_id: int
    deployment_revision: int
    policy_revision: int
    capital_limit: Decimal
    #: Never anything else. Setup is not an enable — see the route's docstring.
    enabled: Literal[False]


class StrategySizingUpdateRequest(BaseModel):
    strategy_version: str = Field(min_length=1, max_length=200)
    ticket_sizing_mode: Literal["percent", "fixed"]
    ticket_value: Decimal = Field(gt=0, max_digits=18, decimal_places=6)
    max_ticket_amount: Decimal = Field(gt=0, max_digits=18, decimal_places=6)
    reason: str = Field(min_length=1, max_length=1000)

    @model_validator(mode="after")
    def valid_shape(self) -> StrategySizingUpdateRequest:
        if self.ticket_sizing_mode == "percent" and self.ticket_value > 100:
            raise ValueError("percent ticket value must be in (0, 100]")
        if self.ticket_sizing_mode == "fixed" and self.max_ticket_amount < self.ticket_value:
            raise ValueError("fixed ticket value cannot exceed its hard maximum")
        return self


class StrategySizingUpdateResponse(BaseModel):
    strategy_id: str
    strategy_version: str
    deployment_id: int
    revision: int
    ticket_sizing_mode: Literal["percent", "fixed"]
    ticket_value: Decimal
    max_ticket_amount: Decimal


class LiveGatePolicyRequest(BaseModel):
    strategy_version: str = Field(min_length=1, max_length=200)
    min_forward_resolved_signals: int = Field(gt=0)
    min_forward_days: int = Field(gt=0)
    min_paper_closed_trades: int = Field(gt=0)
    min_paper_days: int = Field(gt=0)
    max_reconciliation_age_seconds: int = Field(gt=0)
    min_shadow_alpha_pct: Decimal
    max_cost_drift_pct: Decimal = Field(ge=0)
    max_average_slippage_pct: Decimal = Field(ge=0)
    max_drawdown_pct: Decimal = Field(gt=0, lt=100)
    max_scan_age_seconds: int = Field(gt=0)
    max_quote_age_seconds: int = Field(gt=0)
    max_broker_health_age_seconds: int = Field(gt=0)
    max_live_capital: Decimal = Field(gt=0, max_digits=18, decimal_places=6)
    reason: str = Field(min_length=1, max_length=1000)


class LiveGatePolicyView(BaseModel):
    live_gate_policy_id: int
    strategy_id: str
    strategy_version: str
    min_forward_resolved_signals: int
    min_forward_days: int
    min_paper_closed_trades: int
    min_paper_days: int
    max_reconciliation_age_seconds: int
    min_shadow_alpha_pct: Decimal
    max_cost_drift_pct: Decimal
    max_average_slippage_pct: Decimal
    max_drawdown_pct: Decimal
    max_scan_age_seconds: int
    max_quote_age_seconds: int
    max_broker_health_age_seconds: int
    max_live_capital: Decimal
    currency: str
    leverage: int
    registered_at: datetime
    #: #2599 — the frozen preregistration declaration this policy is bound to.
    #: None on a policy registered before #2599, which the gate refuses.
    declaration_id: int | None


class ForwardShadowFloorView(BaseModel):
    """#2599's contract-frozen forward-shadow floor, as the gate read it."""

    min_independent_decision_dates: int
    min_calendar_weeks: int
    derivation: str


class LiveGateFactsView(BaseModel):
    stage: str | None
    forward_resolved_signals: int
    forward_decision_dates: int
    forward_days: int
    paper_closed_trades: int
    paper_days: int
    #: #2612 — the single-entry arrival counts the two windows above are anchored
    #: on. Mirrored here deliberately: `LiveGateFactsView(**facts.__dict__)`
    #: splats every field, so a fact absent from this sibling model is dropped
    #: silently rather than loudly (the #1955 class), and an operator reading
    #: `forward_window_ambiguous` needs the count that produced it.
    forward_observation_entries: int
    paper_enabled_entries: int
    funded_shadow_average_return_pct: Decimal | None
    unfunded_shadow_average_return_pct: Decimal | None
    shadow_alpha_pct: Decimal | None
    average_slippage_pct: Decimal | None
    cost_drift_pct: Decimal | None
    max_observed_drawdown_pct: Decimal | None
    reconciliation_order_count: int
    reconciliation_breach_count: int
    scan_age_seconds: Decimal | None
    active_owned_instrument_count: int
    oldest_owned_quote_age_seconds: Decimal | None
    halt_feed_age_seconds: Decimal | None
    broker_health_age_seconds: Decimal | None
    broker_health_active_block: bool | None
    paper_pnl_complete: bool
    completed_kill_drills: list[str]
    auto_trading_enabled: bool
    live_trading_enabled: bool
    global_kill_active: bool
    active_execution_block_count: int
    #: #2844 clause 3. Account-level, not strategy-level: every strategy on this account
    #: shares one broker book, so the boundary's evidence is one number.
    account_reconciliation_green_days: int
    account_reconciliation_required_days: int


class LiveGateResponse(BaseModel):
    strategy_id: str
    strategy_version: str
    requested_capital: Decimal
    policy: LiveGatePolicyView | None
    facts: LiveGateFactsView
    required_kill_drills: list[str]
    passed: bool
    refusal_codes: list[str]
    #: None means no floor was frozen for this policy — the gate refuses with
    #: `forward_shadow_floor_missing` rather than treating it as unbounded.
    forward_shadow_floor: ForwardShadowFloorView | None


class LivePromotionAttemptRequest(BaseModel):
    strategy_version: str = Field(min_length=1, max_length=200)
    requested_capital: Decimal = Field(gt=0, max_digits=18, decimal_places=6)
    reason: str = Field(min_length=1, max_length=1000)


class LivePromotionAttemptResponse(BaseModel):
    assessment_id: int
    report: LiveGateResponse


class KillDrillRequest(BaseModel):
    strategy_version: str = Field(min_length=1, max_length=200)
    reason: str = Field(min_length=1, max_length=1000)


class KillDrillResponse(BaseModel):
    kill_drill_event_id: int
    drill_kind: str
    passed: bool


class StrategyLifecycleRequest(BaseModel):
    strategy_version: str = Field(min_length=1, max_length=200)
    action: Literal["pause", "retire"]
    reason: str = Field(min_length=1, max_length=1000)


class StrategyLifecycleResponse(BaseModel):
    strategy_id: str
    strategy_version: str
    stage: Literal["paused", "retired"]
    promotion_id: int


class StrategyAdvanceRequest(BaseModel):
    """⚠ NO `strategy_version`, NO `to_stage`, NO `result_ids` — deliberately (#2770).

    Those are the three inputs that would let a browser choose its own promotion
    denominator. `promote_strategy` validates caller-supplied `result_ids`
    INDIVIDUALLY, so a favourable subset passes every per-row check while the
    promotion rests on a cherry-picked set. The version and evidence are resolved
    inside the locked transaction instead.
    """

    action: OperatorAction
    # ⚠ `strip_whitespace` BEFORE `min_length`, which is the order pydantic applies
    # and the reason a bare `Field(min_length=1)` is not enough: `" "` is one
    # character, so it validates, and the audit row then records a blank rationale
    # for a promotion. `promote_strategy._require_text` also refuses it, but that
    # surfaces as a 409 on a well-formed-looking request rather than a 422 on the
    # input that is actually wrong.
    reason: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=500)]


class StrategyAdvanceResponse(BaseModel):
    strategy_id: str
    strategy_version: str
    from_stage: str | None
    stage: str
    promotion_id: int
    evidence_ref: str | None
    #: 24 for the two result-evidence stages; 0 for `research_candidate` (no evidence)
    #: and for `paper_enabled`, which pins an assessment rather than results.
    pinned_result_count: int


def _live_gate_view(report: LiveGateReport) -> LiveGateResponse:
    return LiveGateResponse(
        strategy_id=report.strategy_id,
        strategy_version=report.strategy_version,
        requested_capital=report.requested_capital,
        policy=(LiveGatePolicyView(**report.policy.__dict__) if report.policy else None),
        facts=LiveGateFactsView(
            **{
                **report.facts.__dict__,
                "completed_kill_drills": list(report.facts.completed_kill_drills),
            }
        ),
        required_kill_drills=list(REQUIRED_KILL_DRILLS),
        passed=report.passed,
        refusal_codes=list(report.refusal_codes),
        forward_shadow_floor=(
            None
            if report.forward_shadow_floor is None
            else ForwardShadowFloorView(**report.forward_shadow_floor.__dict__)
        ),
    )


# ⚠ MOVED TO `app.services.strategy_result_identity` (#2770) and aliased here, not
# reimplemented. `strategy_operator_promotion` binds the same basis to assemble the
# promotion denominator, and a service may not import an API module. The alias keeps
# this module's own call sites and the tests that monkeypatch
# `app.api.strategies._current_versions` working unchanged.
_current_versions = current_result_versions


def _current_scan_versions() -> dict[str, str]:
    """The identities the LIVE SCAN writes — the scan basis (#2803).

    ⚠⚠ ``universe`` IS PART OF ``StrategyIdentity``, and the two bases are
    different universes: results are measured on ``BACKTEST_UNIVERSE``
    (``survivorship_free``) while ``strategy_signal_scan`` stamps
    ``SCAN_UNIVERSE`` (``survivor_only``, ``strategy_signal_scan.py:484``). So
    the two version sets are DISJOINT — measured, not assumed: the intersection
    over the full manifest is 0, and of the 28 rows in
    ``strategy_scan_watermark``, 0 match the backtest basis and 10 match the
    scan basis.

    ⚠ Filtering a scan relation by ``_current_versions()`` therefore does not
    merely risk a miss, it can never match. That is the #2803 defect: every
    strategy read ``scan.status = "rotated"`` with zero counts immediately after
    a scan that wrote 81,485 rows, because the panel and the scanner disagreed
    about which identity "current" means. Route ``strategy_scan_watermark`` and
    ``strategy_signal_daily_counts`` through THIS function; keep
    ``strategy_results*`` on ``_current_versions``.
    """
    return {
        strategy_id: entry.identity(universe=SCAN_UNIVERSE, cost_model_id=COST_MODEL_ID).version
        for strategy_id, entry in STRATEGY_MANIFEST.items()
    }


def _corpus_frontier(conn: psycopg.Connection[Any], *, as_of: date) -> date | None:
    """The bar date a scan run RIGHT NOW would choose, i.e. what ``current`` means.

    The scan card's freshness bar. Reads the same population the scanner reads
    (the validated universe, through the quarantine-masked predicate) and applies
    the scanner's own tie-break, ``modal_bar_date`` — so ``frontier >=
    _corpus_frontier()`` says "the stored scan sits on the frontier a new run
    would pick", which is the only claim the card can honestly make.

    ⚠⚠ THIS REPLACED ``MAX(last_bar) FROM research_price_series`` (#2809), which
    was wrong three ways at once and reported all 10 strategies ``stale`` while
    every one of them sat exactly on the frontier:

    1. **Wrong table.** ``research_price_series`` is the backtest archive; the
       scan reads ``price_daily``. Its ``MAX`` was ONE row — CBOE VIX, refreshed
       on its own path — against a corpus whose next-newest series ended six
       weeks earlier.
    2. **Wrong statistic.** ``strategy_signal_scan``'s module docstring item 2 is
       explicit: *"The frontier is the MODAL last bar, never ``max(price_date)``"*,
       because a max is set by whichever handful of series refreshed first. On
       ``price_daily`` at the time of the fix that max was 2026-08-20, held by
       1,563 rows of an in-flight ``daily_candle_refresh`` against ~11,000 on
       each completed day.
    3. **Wrong population.** The whole archive rather than the validated
       universe the scan is scored on.

    The old comment justified the choice as an optimisation — *"avoids a full
    scan of the multi-million-row bar corpus on every Strategies page load"* —
    and the cost was real: the honest statistic unbounded is 0.60s on a 30-66ms
    endpoint. The windowed read buys it back at 0.036s, and
    ``window_decides_the_mode`` is what keeps it from buying a different answer.
    """
    universe = load_validated_universe(conn)
    counts = load_recent_last_bar_counts(conn, universe, since=as_of - _CORPUS_FRESHNESS_WINDOW)
    modal = modal_bar_date(counts)
    if modal is not None and window_decides_the_mode(
        modal_count=modal[1], seen=sum(counts.values()), universe_size=len(universe)
    ):
        return modal[0]
    # The window cannot settle it, so pay for the whole distribution rather than
    # answer from the part of the corpus that happened to refresh recently.
    frontier = choose_frontier(
        {instrument_id: span.last_bar for instrument_id, span in load_bar_spans(conn, universe).items()}
    )
    return None if frontier is None else frontier.bar_date


def _ambiguity_record_from_result_row(
    row: dict[str, object],
    *,
    prefix: str = "",
) -> AmbiguityRecord | None:
    """Rebuild one API query's frozen ambiguity payload.

    The API query aliases the local and exact-support records into the same
    field shape. Keeping one constructor prevents the operator surface from
    interpreting the two records under subtly different null or numeric rules.
    """
    rule = row.get(f"{prefix}ambiguity_record_rule_version")
    if rule is None:
        return None
    record = AmbiguityRecord(
        ambiguity_rule_version=str(rule),
        comparison_basis=cast(ComparisonBasis, row[f"{prefix}ambiguity_comparison_basis"]),
        best_case_sharpe=(
            None
            if row.get(f"{prefix}ambiguity_best_case_sharpe") is None
            else float(cast(Decimal, row[f"{prefix}ambiguity_best_case_sharpe"]))
        ),
        worst_case_sharpe=(
            None
            if row.get(f"{prefix}ambiguity_worst_case_sharpe") is None
            else float(cast(Decimal, row[f"{prefix}ambiguity_worst_case_sharpe"]))
        ),
        cohort_gap_threshold=(
            None
            if row.get(f"{prefix}ambiguity_cohort_gap_threshold") is None
            else float(cast(Decimal, row[f"{prefix}ambiguity_cohort_gap_threshold"]))
        ),
    )
    payload_key = f"{prefix}ambiguity_payload_sha256"
    if payload_key in row and record_sha256(record) != str(row[payload_key]):
        raise RuntimeError(f"strategy overview {prefix or 'local '}ambiguity payload hash mismatch")
    return record


def _promotion_refusals(
    row: dict[str, object],
    *,
    ambiguity_complete: bool,
    quarantine_complete: bool,
    accesses_complete: bool,
) -> list[str]:
    """Reproduce every gate input recoverable from a compact stored result.

    The writer already proved evaluated membership against the validated
    universe before insert; the table intentionally stores only its count.  We
    do not fabricate a second population snapshot here. Hold-out controls are
    composed from the same exact in-sample support view promotion and execution
    use; the withheld row itself correctly keeps its control columns empty.
    """
    refusals: list[str] = []
    if row["purpose"] == "harness_validation":
        refusals.append("harness_validation_only")
    if not row["universe_basis"]:
        refusals.append("universe_basis_absent")
    elif row["universe_basis"] != "survivorship_free":
        refusals.append("universe_basis_not_survivorship_free")
    if row["carry_unmodelled"]:
        refusals.append("carry_unmodelled")
    if row["fx_unmodelled"]:
        refusals.append("fx_unmodelled")
    if cast(int, row["evaluated_instrument_count"]) == 0:
        refusals.append("no_instruments_evaluated")
    if not accesses_complete:
        refusals.append("holdout_accesses_unrecorded")
    if row["deflated_sharpe"] is None:
        refusals.append("deflated_sharpe_not_computed")
    if row["trial_count"] is None:
        refusals.append("trial_count_undeclared")
    if row["deflated_sharpe"] is not None and (
        row.get("trial_register_version") != TRIAL_REGISTER_VERSION
        or (row.get("trial_count") is not None and row.get("trial_count") != TRIAL_REGISTER.declared_count)
    ):
        refusals.append("trial_register_superseded")
    # #2364 — criterion 6's verdict and criterion 3's floor. ⚠ Both are ALSO in
    # `strategy_result.deflation_promotion_refusals`; this function is a second
    # hand-written copy of the deflation block (it reconstructs from a compact
    # row rather than a `StrategyResult`), so a rule added there and not here
    # would make the operator surface disagree with the gate.
    deflated_sharpe = row["deflated_sharpe"]
    if deflated_sharpe is not None:
        probability = finite_decimal(deflated_sharpe)
        if probability is None or not (Decimal(0) <= probability <= Decimal(1)):
            refusals.append("deflated_sharpe_invalid")
        elif probability <= DSR_PROMOTION_THRESHOLD:
            refusals.append("deflated_sharpe_below_threshold")
    # #2364's named residual, mirrored for the same reason the block above is.
    # ⚠ The row-shaped form of the gate's ``deflated is not None`` guard is
    # ``dsr_model_id IS NOT NULL``: `result_ledger._result_from_row` decides
    # whether the DSR block reconstructs at all on that ONE probe, and `sql/266`
    # makes the block all-or-nothing (`CHECK (dsr_model_id IS NULL OR
    # dsr_model_id <> '')` plus the companion clauses), so the two guards select
    # the same rows. A NULL id is a row with no DSR object, which the register
    # clause above has already refused.
    if row.get("dsr_model_id") is not None and row["dsr_model_id"] != DSR_MODEL_ID:
        refusals.append("deflated_sharpe_model_unrecognised")
    if row["effective_sample_size"] is None:
        refusals.append("effective_sample_size_not_computed")
    else:
        sample_size = finite_decimal(row["effective_sample_size"])
        if sample_size is None or sample_size <= MIN_EFFECTIVE_SAMPLE_SIZE:
            refusals.append("effective_sample_size_below_minimum")
    is_holdout = row.get("namespace") == "hold_out"
    if not ambiguity_complete:
        refusals.append("ambiguity_arms_not_compared")
    else:
        local_record = _ambiguity_record_from_result_row(row)
        if is_holdout:
            support_record = (
                _ambiguity_record_from_result_row(row, prefix="support_")
                if row.get("control_support_candidate_count") == 1
                else None
            )
            refusals.extend(composed_holdout_ambiguity_refusals(local_record, support_record))
        else:
            refusals.extend(ambiguity_promotion_refusals(local_record))
    if not quarantine_complete:
        refusals.append("quarantine_arms_not_compared")
    control_prefix = "control_" if is_holdout else ""
    support_is_unique = row.get("control_support_candidate_count") == 1 if is_holdout else True
    if not support_is_unique or row.get(f"{control_prefix}synthetic_control_model_id") is None:
        refusals.append("synthetic_control_not_run")
    else:
        ci_low = cast(Decimal, row[f"{control_prefix}synthetic_control_mean_return_ci_low_pct"])
        ci_high = cast(Decimal, row[f"{control_prefix}synthetic_control_mean_return_ci_high_pct"])
        strategy_sharpe = cast(Decimal, row[f"{control_prefix}sharpe"])
        cohort_threshold = cast(Decimal, row[f"{control_prefix}synthetic_control_sharpe_threshold"])
        if ci_low > 0 or ci_high < 0:
            refusals.append("synthetic_control_cohort_shows_edge")
        if strategy_sharpe <= cohort_threshold:
            refusals.append("synthetic_control_sharpe_below_cohort")
    return refusals


_RESULTS_SQL = """
    SELECT
        r.*,
        COALESCE(a.accesses, 0) AS accesses,
        COALESCE(a.evaluations, 0) AS evaluations,
        COALESCE(control_support.candidate_count, 0) AS control_support_candidate_count,
        control_result.synthetic_control_model_id AS control_synthetic_control_model_id,
        control_result.synthetic_control_mean_return_ci_low_pct
            AS control_synthetic_control_mean_return_ci_low_pct,
        control_result.synthetic_control_mean_return_ci_high_pct
            AS control_synthetic_control_mean_return_ci_high_pct,
        control_result.sharpe AS control_sharpe,
        control_result.synthetic_control_sharpe_threshold
            AS control_synthetic_control_sharpe_threshold,
        ambiguity.ambiguity_rule_version AS ambiguity_record_rule_version,
        ambiguity.comparison_basis AS ambiguity_comparison_basis,
        ambiguity.best_case_sharpe AS ambiguity_best_case_sharpe,
        ambiguity.worst_case_sharpe AS ambiguity_worst_case_sharpe,
        ambiguity.cohort_gap_threshold AS ambiguity_cohort_gap_threshold,
        ambiguity.payload_sha256 AS ambiguity_payload_sha256,
        support_ambiguity.ambiguity_rule_version AS support_ambiguity_record_rule_version,
        support_ambiguity.comparison_basis AS support_ambiguity_comparison_basis,
        support_ambiguity.best_case_sharpe AS support_ambiguity_best_case_sharpe,
        support_ambiguity.worst_case_sharpe AS support_ambiguity_worst_case_sharpe,
        support_ambiguity.cohort_gap_threshold AS support_ambiguity_cohort_gap_threshold,
        support_ambiguity.payload_sha256 AS support_ambiguity_payload_sha256
    FROM strategy_results_store r
    LEFT JOIN (
        SELECT strategy_id, strategy_version,
               COUNT(*) FILTER (WHERE access_kind = 'evaluate') AS evaluations,
               COUNT(*) AS accesses
        FROM strategy_holdout_accesses
        GROUP BY strategy_id, strategy_version
    ) a USING (strategy_id, strategy_version)
    LEFT JOIN strategy_result_control_support control_support
      ON control_support.holdout_result_id = r.result_id
    LEFT JOIN strategy_results_store control_result
      ON control_result.result_id = control_support.control_result_id
    LEFT JOIN strategy_result_ambiguity ambiguity
      ON ambiguity.result_id = r.result_id
    LEFT JOIN strategy_result_ambiguity support_ambiguity
      ON support_ambiguity.result_id = control_support.control_result_id
    WHERE r.strategy_version = ANY(%(versions)s)
      AND r.namespace = 'hold_out'
      AND r.corpus_version = %(corpus_version)s
      AND r.cost_model_id = %(cost_model_id)s
      AND r.sizing_rule = %(sizing_rule)s
      AND r.benchmark_rule = %(benchmark_rule)s
      AND r.return_basis = %(return_basis)s
      AND r.ambiguity_rule_version = %(ambiguity_rule_version)s
      AND r.position_rule_set_version = %(position_version)s
      AND r.outcome_rule_set_version = %(outcome_version)s
      AND r.input_rule_set_version = %(input_version)s
    ORDER BY r.strategy_id, r.window_start, r.window_end, r.ambiguity_arm, r.quarantine_arm
"""

_RESULT_COUNTS_SQL = """
    SELECT strategy_id, COUNT(*) AS count
    FROM strategy_results_store
    WHERE strategy_version = ANY(%(versions)s)
    GROUP BY strategy_id
"""

# ⚠ Keyed on the result ids `_RESULTS_SQL` ACTUALLY RETURNED, not on a second
# copy of its ten identity pins. Restating the pins here is the #2806 defect
# shape: the two predicates drift, the join silently returns nothing, and a
# panel that reads "no regime evidence" is indistinguishable from one measuring
# a strategy that never traded. Deriving the key from the producer's own output
# makes the two sets equal by construction.
_REGIME_COHORTS_SQL = """
    SELECT
        result_id,
        regime,
        trade_count,
        instrument_count,
        decision_date_count,
        losing_trade_count,
        expectancy_pct,
        expectancy_ci_low_pct,
        expectancy_ci_high_pct,
        profit_factor,
        worst_trade_pct,
        effective_sample_size
    FROM strategy_result_regime_cohorts
    WHERE result_id = ANY(%(result_ids)s::bigint[])
"""

# Criterion 5's stored split (#2823). ⚠ THE ONE PREDICATE THAT DIFFERS FROM
# `_RESULTS_SQL` IS `namespace`, AND IT HAS TO: folds hang off `in_sample`
# results while the card's arms are `hold_out` ones. Keying this on the result
# ids `_RESULTS_SQL` returned — #2817's pattern, and the right one there — would
# match nothing at all, forever, and read as "no strategy has a split".
# `strategy_result_control_support` does not bridge the two either: it holds 0
# rows on dev, and its `control_result_id` is the control ARM, not the in-sample
# companion. So the link is the identity pins.
#
# ⚠ Restating those pins is the #2806 shape — two copies drift, the join
# silently empties, and a panel reading "no walk-forward evidence" becomes
# indistinguishable from a split that was never cut. They are not restated: this
# statement binds THE SAME `params` dict as `_RESULTS_SQL`, with the same
# placeholder names, so the two pin sets are equal by construction and a new pin
# added to one is a `ProgrammingError` on the other rather than a silent drift.
#
# ⚠ LEFT JOIN, not INNER. An in-sample result carrying no folds must still
# arrive, or `no_split_stored` collapses into `no_in_sample_result` and the two
# states stop being distinguishable — which is the whole point of naming them.
_WALK_FORWARD_SPLIT_SQL = """
    SELECT
        r.strategy_id,
        r.result_id,
        r.quarantine_arm,
        r.window_start,
        r.window_end,
        f.fold_index,
        f.walk_forward_model_id,
        f.fold_count,
        f.first_date,
        f.last_date,
        f.bar_count,
        f.embargo_bars,
        f.test_count,
        f.train_count,
        f.purged_count,
        f.embargoed_count
    FROM strategy_results_store r
    LEFT JOIN strategy_result_folds f ON f.result_id = r.result_id
    WHERE r.strategy_version = ANY(%(versions)s)
      AND r.namespace = 'in_sample'
      AND r.corpus_version = %(corpus_version)s
      AND r.cost_model_id = %(cost_model_id)s
      AND r.sizing_rule = %(sizing_rule)s
      AND r.benchmark_rule = %(benchmark_rule)s
      AND r.return_basis = %(return_basis)s
      AND r.ambiguity_rule_version = %(ambiguity_rule_version)s
      AND r.position_rule_set_version = %(position_version)s
      AND r.outcome_rule_set_version = %(outcome_version)s
      AND r.input_rule_set_version = %(input_version)s
    ORDER BY r.strategy_id, r.result_id, f.fold_index
"""

_SCAN_SQL = """
    SELECT
        w.strategy_id,
        w.strategy_version,
        w.frontier_date,
        w.updated_at,
        COALESCE(SUM(s.row_count) FILTER (
            WHERE s.verdict = 'fired' AND s.signal_kind = 'entry'
        ), 0) AS fired_entries,
        COALESCE(SUM(s.row_count) FILTER (
            WHERE s.verdict = 'fired' AND s.signal_kind = 'exit'
        ), 0) AS fired_exits,
        COALESCE(SUM(s.row_count) FILTER (WHERE s.verdict = 'not_fired'), 0) AS not_fired,
        COALESCE(SUM(s.row_count) FILTER (WHERE s.verdict = 'not_evaluable'), 0) AS not_evaluable
    FROM strategy_scan_watermark w
    LEFT JOIN strategy_signal_daily_counts s USING (strategy_id, strategy_version)
    WHERE w.strategy_version = ANY(%(versions)s)
    GROUP BY w.strategy_id, w.strategy_version, w.frontier_date, w.updated_at
"""

# Every stored result row for a manifest strategy that is NOT under its current
# version, grouped by the identity pins so the reader can say WHICH pins differ
# rather than silently dropping the row (#2624 scope 1).
#
# ⚠ Keyed on the PAIR `(strategy_id, strategy_version)`, not on version alone.
# The identity hash is over registry bytes, so nothing structurally prevents two
# strategies sharing one; `= ANY(versions)` would then leak rows across cards.
#
# Cheap by construction, not by luck: `strategy_results_store` is written only
# through `result_ledger` (`:460`), i.e. once per deliberate, trial-register
# charged run — 324 rows on dev in total, against 6.7M in `price_daily`.
_PRIOR_VERSION_RESULTS_SQL = """
    SELECT
        r.strategy_id,
        r.strategy_version,
        r.namespace,
        r.corpus_version,
        r.cost_model_id,
        r.sizing_rule,
        r.benchmark_rule,
        r.return_basis,
        r.ambiguity_rule_version,
        r.position_rule_set_version,
        r.outcome_rule_set_version,
        r.input_rule_set_version,
        COUNT(*) AS count
    FROM strategy_results_store r
    WHERE r.strategy_id = ANY(%(strategy_ids)s)
      AND NOT EXISTS (
          SELECT 1 FROM unnest(%(strategy_ids)s::text[], %(versions)s::text[]) AS cur(id, version)
          WHERE cur.id = r.strategy_id AND cur.version = r.strategy_version
      )
    GROUP BY 1,2,3,4,5,6,7,8,9,10,11,12
"""

# Watermarks for versions OTHER than the current one, newest frontier first.
# Same pair-keying rationale as above.
_PRIOR_VERSION_SCANS_SQL = """
    SELECT w.strategy_id, w.strategy_version, w.frontier_date, w.updated_at
    FROM strategy_scan_watermark w
    WHERE w.strategy_id = ANY(%(strategy_ids)s)
      AND NOT EXISTS (
          SELECT 1 FROM unnest(%(strategy_ids)s::text[], %(versions)s::text[]) AS cur(id, version)
          WHERE cur.id = w.strategy_id AND cur.version = w.strategy_version
      )
    ORDER BY w.strategy_id, w.frontier_date DESC, w.strategy_version DESC
"""

_EXCLUSIONS_SQL = """
    SELECT strategy_id, strategy_version, reason_code AS not_evaluable_reason,
           SUM(row_count) AS count
    FROM strategy_signal_daily_counts
    WHERE strategy_version = ANY(%(versions)s) AND verdict = 'not_evaluable'
    GROUP BY strategy_id, strategy_version, reason_code
"""

#: How far back ``_corpus_frontier`` looks for the corpus's modal last bar.
#:
#: BY CONSTRUCTION, no published rule: the window has to outlast the longest
#: exchange closure, or a real holiday week empties it and the card reports a
#: stale corpus that is merely shut. The longest modern NYSE closures are four
#: sessions (9/11) and two (Sandy); with the weekends either side that is ~9
#: calendar days, so 10 clears it with a session to spare while staying far
#: short of the ~30 days at which a genuinely dead refresh would still look
#: alive. Widening it costs latency (0.036s at 10d, 0.072s at 30d, measured on
#: the 6,773-instrument corpus); narrowing it risks the holiday case.
_CORPUS_FRESHNESS_WINDOW = timedelta(days=10)

_LATEST_EVIDENCE_REFRESH_SQL = """
    SELECT p.request_id, p.status AS request_status, p.requested_at, p.error_msg AS request_error,
           j.status AS run_status, j.finished_at, j.error_msg AS run_error, j.progress_json
    FROM pending_job_requests p
    LEFT JOIN LATERAL (
        SELECT status, finished_at, error_msg, progress_json
        FROM job_runs
        WHERE linked_request_id = p.request_id
        ORDER BY run_id DESC
        LIMIT 1
    ) j ON true
    WHERE p.job_name = %(job_name)s
      AND p.request_kind = 'manual_job'
      AND p.payload -> 'params' ->> 'refresh_recent' = 'true'
    ORDER BY p.request_id DESC
    LIMIT 1
"""

_CURRENT_FORECAST_ASSESSMENTS_SQL = """
    SELECT p.policy_id,p.max_assessment_age_days,
           c.strategy_id,c.strategy_version,c.checked_at,
           a.passed,a.resolved_forecasts,a.target_first_count,a.stop_first_count,a.timeout_count,
           a.normalized_brier_score,a.brier_skill_score,a.max_classwise_calibration_error
    FROM strategy_forecast_assessment_policies p
    JOIN strategy_forecast_assessment_current c ON c.policy_id=p.policy_id
    JOIN strategy_forecast_assessments a
      ON a.assessment_id=c.assessment_id
     AND a.policy_id=c.policy_id
     AND a.strategy_id=c.strategy_id
     AND a.strategy_version=c.strategy_version
     AND a.forecast_policy_version=c.forecast_policy_version
     AND a.model_version=c.model_version
     AND a.calibration_id=c.calibration_id
     AND a.setup_version=c.setup_version
     AND a.exit_policy_version=c.exit_policy_version
     AND a.resolver_version=c.resolver_version
     AND a.input_rule_set_version=c.input_rule_set_version
    WHERE p.policy_id = (
        SELECT policy_id FROM strategy_forecast_assessment_policies
        WHERE effective_from <= %(as_of)s
        ORDER BY effective_from DESC LIMIT 1
    )
"""


def _evidence_refresh_status(
    row: dict[str, object] | None,
) -> tuple[Literal["idle", "queued", "running", "failed", "complete"], str | None]:
    if row is None:
        return "idle", None
    run_status = row["run_status"]
    request_status = row["request_status"]
    if run_status == "failure" or request_status == "rejected":
        return "failed", cast(str | None, row["run_error"] or row["request_error"])
    if run_status == "running":
        return "running", None
    if request_status == "completed" and run_status in {"success", "degraded"}:
        return "complete", cast(str | None, row["run_error"])
    if request_status in {"pending", "claimed", "dispatched"}:
        return "queued", None
    return "idle", None


def _evidence_window_counts(strategies: list[StrategyOverview]) -> tuple[int, int]:
    """Return complete and partial pinned windows across runnable strategies.

    A missing member is missing evidence, never an exception. With no runnable
    strategies there is no evidence population, so the completed denominator
    is zero rather than vacuously all declared windows.
    """
    statuses = [
        {window.window_id: window.status for window in strategy.evidence_windows}
        for strategy in strategies
        if strategy.runnable
    ]
    if not statuses:
        return 0, 0
    completed = sum(
        all(strategy_windows.get(window_id) == "complete" for strategy_windows in statuses)
        for window_id in RECENT_EVIDENCE_WINDOWS
    )
    partial = sum(
        any(strategy_windows.get(window_id) == "partial" for strategy_windows in statuses)
        for window_id in RECENT_EVIDENCE_WINDOWS
    )
    return completed, partial


def _walk_forward_split_view(split: StrategyWalkForwardSplit) -> WalkForwardSplit:
    """The derivation's dataclass as the response model, field by field.

    ⚠ EXPLICIT RATHER THAN ``**split.__dict__``, which is the house pattern two
    lines below on ``StrategyAttributionView``. The splat is fine where the two
    shapes are flat and parallel; this one also has to rebuild ``folds`` into a
    different type on the way through, so the splat hid a nested conversion
    inside a dict literal and would have reported a later field rename at
    request time instead of at review time. ``tests/test_strategy_walk_forward
    _evidence.py`` pins the two field sets equal so drift fails at the fast tier
    rather than here.
    """
    return WalkForwardSplit(
        folds=[
            WalkForwardFold(
                fold_index=fold.fold_index,
                first_date=fold.first_date,
                last_date=fold.last_date,
                bar_count=fold.bar_count,
                embargo_bars=fold.embargo_bars,
                test_count=fold.test_count,
                train_count=fold.train_count,
                purged_count=fold.purged_count,
                embargoed_count=fold.embargoed_count,
            )
            for fold in split.folds
        ],
        walk_forward_model_id=split.walk_forward_model_id,
        fold_count=split.fold_count,
        quarantine_arm=split.quarantine_arm,
        window_start=split.window_start,
        window_end=split.window_end,
        unavailable_reason=split.unavailable_reason,
    )


# ⚠ MOVED TO `app.services.strategy_result_identity` (#2770), same reason as
# `_current_versions` above. The docstring there carries the additional load this
# dict now bears: it is also the cross-row coherence rule for a promotion
# denominator, so a second copy would be a correctness defect and not just churn.
_current_identity_pins = current_identity_pins


def build_prior_versions(
    *,
    result_groups: Sequence[Mapping[str, object]],
    scan_rows: Sequence[Mapping[str, object]],
    pins: Mapping[str, str],
) -> dict[str, list[PriorVersionTrackRecord]]:
    """Group prior-version evidence into one record per ``(strategy_id, version)``.

    Pure so it can be table-tested without Postgres. ``result_groups`` is
    ``_PRIOR_VERSION_RESULTS_SQL``'s output (one row per identity-pin combination),
    ``scan_rows`` is ``_PRIOR_VERSION_SCANS_SQL``'s.

    ⚠ **Stored results are the qualifier; a watermark is not.** A version that
    scanned and stored nothing has no track record — it has a scan, and the scan
    is what ``ScanHealth.rotation`` carries. This is also what BOUNDS the list:
    ``strategy_results_store`` gains rows once per deliberate, trial-register
    charged run, whereas ``strategy_scan_watermark`` gains one per scan-day per
    version, so admitting watermark-only versions would grow the payload with
    every registry version ever scanned. ``scan_rows`` therefore only ENRICHES a
    result-bearing version (and separately selects the rotation at the call site).
    Measured on dev: ``+6c7cff76dcde`` is exactly this case — scanned 2026-08-07,
    zero stored rows.

    ``comparable`` is conservative: true only when the version HAS stored rows and
    every one of them matches every pin. A version with a mix is reported
    incomparable, because "partly on the current basis" is not a state an operator
    can act on. The ``has rows`` half of that is belt-and-braces given the
    qualifier above — "comparable" over an empty set is vacuously true, and that
    would read on the page as a track record that exists.

    Ordering is ``(last_scan_at, strategy_version)`` descending, nulls last, so
    the list is deterministic when two versions share a scan time or neither ever
    scanned — a bare date sort is not (Codex checkpoint 1).
    """
    counts: dict[tuple[str, str], int] = defaultdict(int)
    reasons: dict[tuple[str, str], set[str]] = defaultdict(set)
    for group in result_groups:
        key = (str(group["strategy_id"]), str(group["strategy_version"]))
        counts[key] += int(cast(int, group["count"]))
        reasons[key].update(name for name, expected in pins.items() if group.get(name) != expected)

    # One row per pair: `(strategy_id, strategy_version)` is the PRIMARY KEY of
    # `strategy_scan_watermark` (sql/272:59), so this is a lookup, not a dedup.
    scans: dict[tuple[str, str], Mapping[str, object]] = {
        (str(row["strategy_id"]), str(row["strategy_version"])): row for row in scan_rows
    }

    by_strategy: dict[str, list[PriorVersionTrackRecord]] = defaultdict(list)
    for strategy_id, version in sorted(counts):
        scan = scans.get((strategy_id, version))
        by_strategy[strategy_id].append(
            PriorVersionTrackRecord(
                strategy_version=version,
                result_count=counts.get((strategy_id, version), 0),
                last_scan_frontier_date=None if scan is None else cast(date | None, scan["frontier_date"]),
                last_scan_at=None if scan is None else cast(datetime | None, scan["updated_at"]),
                comparable=bool(counts.get((strategy_id, version), 0)) and not reasons.get((strategy_id, version)),
                incomparable_reasons=sorted(reasons.get((strategy_id, version), set())),
            )
        )

    for records in by_strategy.values():
        records.sort(
            key=lambda record: (
                record.last_scan_at is not None,
                record.last_scan_at or datetime.min.replace(tzinfo=UTC),
                record.strategy_version,
            ),
            reverse=True,
        )
    return by_strategy


def _operating_domain_view(counts: DecisionContextCounts) -> StrategyOperatingDomainView:
    # No producer stores cohort stability evidence yet, so no verdicts are
    # passed: the domain reads `no_stored_cohort_evidence` rather than a guess.
    domain = derive_operating_domain((), counts)
    return StrategyOperatingDomainView(
        status=domain.status,
        not_proven_reason=domain.not_proven_reason,
        proven_cohorts=list(domain.proven_cohorts),
        failed_cohorts=[
            FailedCohortView(cohort=item.cohort, refusals=list(item.refusals)) for item in domain.failed_cohorts
        ],
        decisions_recorded=domain.decisions_recorded,
        eligible_decisions=domain.eligible_decisions,
        refused_decisions=domain.refused_decisions,
        abstention_conditions=[
            AbstentionConditionView(reason=item.reason, decision_count=item.decision_count)
            for item in domain.abstention_conditions
        ],
    )


@router.get("/overview", response_model=StrategyOverviewResponse)
def get_strategy_overview(
    conn: psycopg.Connection[object] = Depends(get_conn),
) -> StrategyOverviewResponse:
    as_of = datetime.now(tz=UTC)
    versions = _current_versions()
    version_values = list(versions.values())
    # ⚠ A SECOND, DISJOINT VERSION SET — not a convenience alias (#2803). The
    # scan relations are keyed by the scan basis and share no identity with the
    # result basis, so binding `version_values` to them matches nothing at all.
    scan_versions = _current_scan_versions()
    scan_version_values = list(scan_versions.values())
    scan_params = {"versions": scan_version_values}
    params = {
        "versions": version_values,
        "corpus_version": corpus_version_for(BACKTEST_UNIVERSE),
        "cost_model_id": COST_MODEL_ID,
        "sizing_rule": SIZING_RULE_ID,
        "benchmark_rule": BENCHMARK_RULE_ID,
        "return_basis": TOTAL_RETURN_BASIS,
        "ambiguity_rule_version": AMBIGUITY_RULE_VERSION,
        "position_version": POSITION_RULE_SET_VERSION,
        "outcome_version": OUTCOME_RULE_SET_VERSION,
        "input_version": QUARANTINE_RULE_SET_VERSION,
    }
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(_RESULTS_SQL, params)
        result_rows = list(cur.fetchall())
        cur.execute(_REGIME_COHORTS_SQL, {"result_ids": [row["result_id"] for row in result_rows]})
        regime_cohort_rows = list(cur.fetchall())
        # ⚠ `params`, deliberately — the SAME pin dict `_RESULTS_SQL` binds. See
        # the statement's own header for why it is not a second copy.
        cur.execute(_WALK_FORWARD_SPLIT_SQL, params)
        walk_forward_rows = list(cur.fetchall())
        cur.execute(_RESULT_COUNTS_SQL, params)
        result_count_rows = list(cur.fetchall())
        # ⚠ SCAN RELATIONS TAKE `scan_params`, RESULT RELATIONS TAKE `params`.
        cur.execute(_SCAN_SQL, scan_params)
        scan_rows = list(cur.fetchall())
        cur.execute(_EXCLUSIONS_SQL, scan_params)
        exclusion_rows = list(cur.fetchall())
        # Two parallel arrays `unnest`ed into current `(id, version)` pairs. Built
        # from one `items()` pass so the pairing cannot drift on a later edit.
        prior_params = {
            "strategy_ids": [strategy_id for strategy_id, _ in versions.items()],
            "versions": [version for _, version in versions.items()],
        }
        # The "everything that is NOT current" predicate has to exclude the
        # CURRENT SCAN identity, or the live version is itself reported as a
        # prior one — which is what manufactured #2803's bogus `rotation` block.
        prior_scan_params = {
            "strategy_ids": [strategy_id for strategy_id, _ in scan_versions.items()],
            "versions": [version for _, version in scan_versions.items()],
        }
        cur.execute(_PRIOR_VERSION_RESULTS_SQL, prior_params)
        prior_result_rows = list(cur.fetchall())
        cur.execute(_PRIOR_VERSION_SCANS_SQL, prior_scan_params)
        prior_scan_rows = list(cur.fetchall())
        # ⚠ The freshness bar is the frontier a scan run NOW would choose, not a
        # MAX over a different corpus (#2809). `None` means no universe member
        # carried a bar inside the window at all, which the status below reads as
        # `stale` — a corpus nothing has refreshed in ten days IS stale.
        latest_corpus_date = _corpus_frontier(conn, as_of=as_of.date())
        cur.execute(_LATEST_EVIDENCE_REFRESH_SQL, {"job_name": _STRATEGY_BACKTEST_JOB})
        refresh_row = cur.fetchone()
        cur.execute(
            """
            SELECT policy_id,max_assessment_age_days
            FROM strategy_forecast_assessment_policies
            WHERE effective_from <= %s
            ORDER BY effective_from DESC LIMIT 1
            """,
            (as_of,),
        )
        assessment_policy_row = cur.fetchone()
        cur.execute(_CURRENT_FORECAST_ASSESSMENTS_SQL, {"as_of": as_of})
        assessment_rows = list(cur.fetchall())
        cur.execute("SELECT DISTINCT strategy_id,strategy_version FROM strategy_deployments WHERE mode='paper'")
        paper_deployment_keys = [(str(row["strategy_id"]), str(row["strategy_version"])) for row in cur.fetchall()]

    # ⚠ SCAN BASIS, not the result basis (#2806). All three of these loaders
    # filter a relation the LIVE SCAN writes — `load_attribution` and
    # `load_owned_pnl` on `strategy_signals.strategy_version`, `load_fire_rate`
    # on `strategy_signal_daily_counts` — so they are the same #2803 defect one
    # module over. #2803 rebound the queries executed as `cur.execute(_X_SQL,
    # scan_params)` inside this file and could not reach these, which take their
    # versions as a keyword argument. Measured on dev before the fix: of 56,835
    # `strategy_signals` rows, 0 matched the result basis and 33,655 the scan
    # basis; of 428 `strategy_signal_daily_counts` rows, 0 and 216.
    attribution_by_strategy = load_attribution(
        conn,
        versions=scan_version_values,
        outcome_version=OUTCOME_RULE_SET_VERSION,
        input_version=QUARANTINE_RULE_SET_VERSION,
    )
    # Current versions only: a strategy_version is a rule set, so pooling two
    # would average two arithmetics into one rate (#2670's lesson).
    fire_rate_by_strategy = load_fire_rate(conn, versions=scan_version_values)
    # Scan basis: a decision context hangs off `strategy_signals`.
    decision_counts = load_decision_context_counts(conn, versions=scan_version_values)
    # ⚠⚠ THE DEPLOYMENT VERSIONS STAY IN THE FILTER. The per-strategy card
    # below still pools owned P&L over every deployed version, including retired
    # ones. Dropping them would not raise: a missing key defaults to
    # `StrategyPnl()`, so a deployed strategy's realised P&L would read as a
    # confident zero. The shared capital service separately owns the sandbox's
    # cross-arm realised-P&L calculation.
    #
    # ⚠ That the lookup succeeds at all also fixes the basis question here: the
    # rows are keyed by `strategy_signals.strategy_version`, so a deployment key
    # can only ever match when a deployment carries the version its SIGNALS
    # carry — the scan basis. Untestable today at 0 deployment rows.
    scan_pnl_versions = sorted({*scan_version_values, *(version for _strategy_id, version in paper_deployment_keys)})
    pnl_by_strategy = load_owned_pnl(conn, versions=scan_pnl_versions)
    # #2807: pooled per strategy, so a deployment held at a PRIOR scan version
    # keeps its P&L on the card instead of only in the capital base. The pool is
    # exactly `scan_pnl_versions` — current scan ∪ paper deployments — so the
    # card's contribution and the capital base's are drawn from one set of rows.
    pooled_pnl_by_strategy = pool_owned_pnl_by_strategy(pnl_by_strategy)
    control_by_strategy = load_control_state(conn, versions=version_values)
    entry_block = load_entry_block_state(conn)
    paper_pool = load_paper_pool(conn)
    capital_observation_failed = False
    try:
        engine_capital = load_engine_capital_authority(conn)
    except EngineCapitalObservationError:
        # Monitoring remains available when the exact capital population is not.
        # Every derived money field below is withheld, so this cannot advertise
        # headroom while the execution paths fail closed on the same condition.
        engine_capital = None
        capital_observation_failed = True
    account_equity = load_account_equity_evidence(
        conn,
        environment=cast(Literal["demo", "real"], settings.etoro_env),
    )
    # ⚠ Demo only, regardless of `settings.etoro_env` above. `portfolio_eod_snapshots`
    # carries no environment column, so a `real` countdown would silently consume the demo
    # comparand — see `account_reconciliation_ledger.COUNTDOWN_ENVIRONMENT`.
    reconciliation_streak = load_reconciliation_streak(conn)

    results_by_strategy: dict[str, list[dict[str, object]]] = defaultdict(list)
    for row in result_rows:
        results_by_strategy[str(row["strategy_id"])].append(row)
    cohorts_by_result: dict[int, list[ResultRegimeCohort]] = defaultdict(list)
    for row in regime_cohort_rows:
        cohorts_by_result[int(row["result_id"])].append(
            ResultRegimeCohort(**{field: row[field] for field in ResultRegimeCohort.model_fields})
        )
    for cohorts in cohorts_by_result.values():
        cohorts.sort(key=lambda cohort: REGIME_COHORT_DISPLAY_ORDER.index(cohort.regime))
    walk_forward_by_strategy: dict[str, list[Mapping[str, object]]] = defaultdict(list)
    for row in walk_forward_rows:
        walk_forward_by_strategy[str(row["strategy_id"])].append(row)
    result_counts = {str(row["strategy_id"]): int(row["count"]) for row in result_count_rows}
    scan_by_strategy = {str(row["strategy_id"]): row for row in scan_rows}
    exclusions: dict[str, Counter[str]] = defaultdict(Counter)
    for row in exclusion_rows:
        exclusions[str(row["strategy_id"])][str(row["not_evaluable_reason"])] += int(row["count"])

    prior_versions_by_strategy = build_prior_versions(
        result_groups=prior_result_rows,
        scan_rows=prior_scan_rows,
        pins=_current_identity_pins(),
    )
    # The rotation SELECTION rule is scope 3's, not a second one: the greatest
    # frontier date wins, which is what `assess_scan_freshness` computes into its
    # `fallback` basis. `_PRIOR_VERSION_SCANS_SQL` orders to match, and breaks a
    # frontier tie on the version so the choice is deterministic.
    previous_scan_by_strategy: dict[str, Mapping[str, object]] = {}
    for row in prior_scan_rows:
        previous_scan_by_strategy.setdefault(str(row["strategy_id"]), row)

    runnable, excluded = runnable_strategies()
    excluded_by_id = {item.strategy_id: item.reason for item in excluded}
    assessments_by_strategy: dict[tuple[str, str], list[dict[str, object]]] = defaultdict(list)
    for row in assessment_rows:
        assessments_by_strategy[(str(row["strategy_id"]), str(row["strategy_version"]))].append(row)
    assessment_policy_id = None if assessment_policy_row is None else str(assessment_policy_row["policy_id"])
    historically_ready_keys: set[tuple[str, str]] = set()
    strategies: list[StrategyOverview] = []
    for strategy_id in sorted(STRATEGY_MANIFEST):
        entry = STRATEGY_MANIFEST[strategy_id]
        strategy_rows = results_by_strategy[strategy_id]
        exact = defaultdict(list)
        declared_pairs = {(item.window.start, item.window.end): item for item in RECENT_EVIDENCE_WINDOWS.values()}
        for row in strategy_rows:
            key = (row["window_start"], row["window_end"])
            if key in declared_pairs:
                exact[key].append(row)

        windows: list[EvidenceWindow] = []
        for item in RECENT_EVIDENCE_WINDOWS.values():
            rows = exact[(item.window.start, item.window.end)]
            arm_keys = {(row["ambiguity_arm"], row["quarantine_arm"]) for row in rows}
            expected_arm_keys = {
                ("best_case", "masked"),
                ("best_case", "admitted"),
                ("worst_case", "masked"),
                ("worst_case", "admitted"),
            }
            arms_complete = arm_keys == expected_arm_keys
            ambiguity_complete = all(
                {(ambiguity, quarantine) for ambiguity in ("best_case", "worst_case")}.issubset(arm_keys)
                for quarantine in ("masked", "admitted")
                if any(key[1] == quarantine for key in arm_keys)
            ) and bool(arm_keys)
            quarantine_complete = all(
                {(ambiguity, quarantine) for quarantine in ("masked", "admitted")}.issubset(arm_keys)
                for ambiguity in ("best_case", "worst_case")
                if any(key[0] == ambiguity for key in arm_keys)
            ) and bool(arm_keys)
            status: Literal["missing", "partial", "complete"] = (
                "complete" if arms_complete else "partial" if rows else "missing"
            )
            arms = []
            for row in rows:
                accesses_complete = int(row["accesses"]) >= int(row["evaluations"]) > 0
                arms.append(
                    ResultArm(
                        **{
                            field: row[field]
                            for field in ResultArm.model_fields
                            if field not in _RESULT_ARM_COMPUTED_FIELDS
                        },
                        promotion_refusals=_promotion_refusals(
                            row,
                            ambiguity_complete=ambiguity_complete,
                            quarantine_complete=quarantine_complete,
                            accesses_complete=accesses_complete,
                        ),
                        regime_cohorts=cohorts_by_result.get(int(row["result_id"]), []),
                    )
                )
            windows.append(
                EvidenceWindow(
                    window_id=item.window_id,
                    label=item.label,
                    window_start=item.window.start,
                    window_end=item.window.end,
                    status=status,
                    arms=arms,
                )
            )

        scan_row = scan_by_strategy.get(strategy_id)
        frontier = None if scan_row is None else scan_row["frontier_date"]
        # #2624 scope 2 — `rotated` splits the two states that both used to read
        # `never_run`: the current version has no watermark, but a previous one
        # does, so the strategy HAS run and its track record started over. The
        # discriminator is the WATERMARK and not stored results, because results
        # and watermarks are independent (a version can hold one without the
        # other) and it is the scan this field describes.
        previous_scan = previous_scan_by_strategy.get(strategy_id)
        rotation = (
            ScanRotation(
                previous_version=str(previous_scan["strategy_version"]),
                previous_frontier_date=cast(date | None, previous_scan["frontier_date"]),
                previous_scanned_at=cast(datetime | None, previous_scan["updated_at"]),
            )
            if frontier is None and previous_scan is not None
            else None
        )
        scan_status: Literal["never_run", "rotated", "current", "stale"] = (
            ("rotated" if rotation is not None else "never_run")
            if frontier is None
            else "current"
            if latest_corpus_date is not None and frontier >= latest_corpus_date
            else "stale"
        )
        scan = ScanHealth(
            frontier_date=frontier,
            updated_at=None if scan_row is None else scan_row["updated_at"],
            status=scan_status,
            rotation=rotation,
            fired_entries=0 if scan_row is None else int(scan_row["fired_entries"]),
            fired_exits=0 if scan_row is None else int(scan_row["fired_exits"]),
            not_fired=0 if scan_row is None else int(scan_row["not_fired"]),
            not_evaluable=0 if scan_row is None else int(scan_row["not_evaluable"]),
            exclusions_by_reason=dict(exclusions[strategy_id]),
        )
        all_complete = all(window.status == "complete" for window in windows)
        evidence_refused = any(arm.promotion_refusals for window in windows for arm in window.arms)
        evidence_not_positive = (
            any(
                arm.expectancy_ci_low_pct is None or arm.expectancy_ci_low_pct <= 0
                for window in windows
                for arm in window.arms
            )
            or not windows
        )
        key = (strategy_id, versions[strategy_id])
        # ⚠ The three scan-basis loaders return dicts keyed by the version their
        # OWN relation carries, so reading them at `key` would miss every row the
        # rebinding above just made reachable — half a fix is indistinguishable
        # from none here, because both halves fail closed to the same empty card.
        scan_key = (strategy_id, scan_versions[strategy_id])
        attribution = attribution_by_strategy.get(scan_key, StrategyAttribution())
        # A key absent from the census has never been scanned, which the default
        # `rate_unavailable_reason` states rather than reading as a zero rate.
        fire_rate = fire_rate_by_strategy.get(scan_key, StrategyFireRate())
        # ⚠ NOT keyed by version (#2807) — unlike `fire_rate` and `attribution`
        # above, which stay single-version because a rate pools two arithmetics.
        # Cash does not: a position opened before a rotation is still owned, so
        # its dollars belong on the card as well as in the capital base.
        pnl = pooled_pnl_by_strategy.get(strategy_id, StrategyPnl())
        control = control_by_strategy.get(key, StrategyControlState())
        allocation_refusals: list[str] = []
        if entry.purpose == "harness_validation":
            allocation_refusals.append("harness_validation_only")
        if strategy_id not in runnable:
            allocation_refusals.append("strategy_not_runnable")
        if not all_complete:
            allocation_refusals.append("recent_evidence_incomplete")
        if evidence_refused:
            allocation_refusals.append("recent_evidence_gate_refused")
        if evidence_not_positive:
            allocation_refusals.append("recent_net_expectancy_not_positive")
        if control.stage not in {"paper_enabled", "live_enabled"}:
            allocation_refusals.append("paper_promotion_missing")
        if not control.pinned_evidence_ready:
            allocation_refusals.append("pinned_promotion_evidence_invalid")
        if not control.policy_configured:
            allocation_refusals.append("execution_policy_missing")
        if scan.status != "current":
            allocation_refusals.append("scan_not_current")
        # ⚠ CANNOT FIRE TODAY, DELIBERATELY KEPT (#2653). `control.currency` is
        # 'USD' for every strategy, by three independent routes: `sql/338`'s
        # `CHECK (currency = 'USD')` on `strategy_deployments` when a row exists,
        # `load_control_state`'s `str(row["currency"] or "USD")` when the LEFT
        # JOIN misses, and `StrategyControlState.currency`'s own default when the
        # key is absent entirely. So this reads as live protection in the
        # refusal vocabulary while being unreachable — which is the cost #2653
        # filed, and the reason it is named here rather than left to be
        # rediscovered.
        #
        # It stays because it is the chokepoint a WIDENING is supposed to trip.
        # `strategy_base_currency` lists this line among the sites to revisit
        # when support grows; widen the CHECK to two currencies while the
        # constant names one and this is the branch that refuses the third.
        # `test_the_deployment_currency_refusal_and_its_constraint_agree` fails
        # the moment either side moves alone.
        if control.currency not in SUPPORTED_DEPLOYMENT_CURRENCIES:
            allocation_refusals.append(DEPLOYMENT_CURRENCY_UNSUPPORTED)
        if entry.purpose == "capital_candidate" and not allocation_refusals:
            historically_ready_keys.add(key)
        if entry.purpose == "capital_candidate":
            current_assessments = assessments_by_strategy[key]
            if assessment_policy_row is None:
                allocation_refusals.append("prospective_assessment_policy_missing")
            elif not current_assessments:
                allocation_refusals.append("prospective_assessment_missing")
            else:
                passed_assessments = [row for row in current_assessments if bool(row["passed"])]
                if not passed_assessments:
                    allocation_refusals.append("prospective_assessment_not_passed")
                elif not any(
                    cast(datetime, row["checked_at"])
                    >= as_of - timedelta(days=cast(int, row["max_assessment_age_days"]))
                    and cast(datetime, row["checked_at"]) <= as_of + timedelta(seconds=5)
                    for row in passed_assessments
                ):
                    allocation_refusals.append("prospective_assessment_stale")
        remaining = max(control.capital_limit - control.reserved_capital, Decimal("0"))
        split = derive_walk_forward_split(walk_forward_by_strategy.get(strategy_id, []))
        # ⚠ Built from `strategy_rows` — the SAME population `advance_strategy` loads,
        # because `_RESULTS_SQL` binds `current_identity_pins()` and this filters the
        # NULL `evidence_window_id` rows the loader's WHERE excludes. It then runs the
        # SAME `select_latest_rows`, so the card and the transaction cannot disagree
        # about which row is current. (`_RESULTS_SQL` itself does not de-duplicate:
        # the `arm_keys` set above reads eight rows on four identities as `complete`.)
        next_operator_action, next_operator_action_refusals = next_operator_action_view(
            stage=control.stage,
            purpose=entry.purpose,
            evidence_refusals=evidence_refusal_summary(
                recent_evidence_refusals(
                    select_latest_rows(
                        EvidenceRow(
                            window_id=str(row["evidence_window_id"]),
                            ambiguity_arm=str(row["ambiguity_arm"]),
                            quarantine_arm=str(row["quarantine_arm"]),
                            result_id=int(cast(int, row["result_id"])),
                        )
                        for row in strategy_rows
                        if row["evidence_window_id"] is not None
                    )
                )
            ),
            # The assessment refusals this loop has already established, reused rather
            # than recomputed — otherwise the paper step renders as available whenever
            # a strategy reaches `forward_observation`, however stale its assessment.
            assessment_refusals=[
                refusal for refusal in allocation_refusals if refusal.startswith("prospective_assessment")
            ],
        )
        strategies.append(
            StrategyOverview(
                strategy_id=strategy_id,
                strategy_version=versions[strategy_id],
                purpose=entry.purpose,
                title=_TITLES.get(strategy_id, strategy_id),
                description=_PRESENTATION.get(strategy_id, ("Evidence-backed automated strategy.", "Rule based"))[0],
                exit_timing=_PRESENTATION.get(strategy_id, ("Evidence-backed automated strategy.", "Rule based"))[1],
                runnable=strategy_id in runnable,
                forward_outcome_supported=entry.exit_levels is not None,
                exclusion_reason=excluded_by_id.get(strategy_id),
                scan=scan,
                evidence_windows=windows,
                walk_forward_split=_walk_forward_split_view(split),
                prior_versions=prior_versions_by_strategy.get(strategy_id, []),
                legacy_result_count=result_counts.get(strategy_id, 0) - sum(len(rows) for rows in exact.values()),
                all_recent_evidence_complete=all_complete,
                stage=control.stage,
                attribution=StrategyAttributionView(**attribution.__dict__),
                fire_rate=StrategyFireRateView(**fire_rate.__dict__),
                pnl=StrategyPnlView(
                    currency="USD",
                    strategy_trade_count=pnl.strategy_trade_count,
                    owned_position_count=pnl.owned_position_count,
                    active_position_count=pnl.active_position_count,
                    close_event_count=pnl.close_event_count,
                    invested_capital=pnl.invested_capital,
                    realised_pnl=pnl.realised_pnl,
                    unrealised_pnl=pnl.unrealised_pnl,
                    total_pnl=pnl.total_pnl,
                    observed_fees=pnl.observed_fees,
                    complete=pnl.complete,
                    incomplete_reasons=list(pnl.incomplete_reasons),
                ),
                allocation=StrategyAllocationView(
                    deployment_id=control.deployment_id,
                    capital_limit=control.capital_limit,
                    currency=control.currency,
                    enabled=control.enabled,
                    revision=control.revision,
                    reserved_capital=control.reserved_capital,
                    invested_capital=pnl.invested_capital,
                    remaining_capital=remaining,
                    policy_configured=control.policy_configured,
                    max_drawdown_limit_pct=control.max_drawdown_limit_pct,
                    ticket_sizing_mode=cast(
                        Literal["percent", "fixed"] | None,
                        control.ticket_sizing_mode,
                    ),
                    ticket_value=(
                        control.ticket_fraction * Decimal("100")
                        if control.ticket_sizing_mode == "percent" and control.ticket_fraction is not None
                        else control.fixed_ticket_amount
                    ),
                    max_ticket_amount=control.max_ticket_amount,
                ),
                allocation_ready=not allocation_refusals,
                allocation_refusals=allocation_refusals,
                next_operator_action=next_operator_action,
                next_operator_action_refusals=list(next_operator_action_refusals),
                operating_domain=_operating_domain_view(
                    decision_counts.get((strategy_id, scan_versions[strategy_id]), EMPTY_COUNTS)
                ),
            )
        )
    reserved_total = (
        Decimal("0")
        if engine_capital is None
        else engine_capital.alpha_committed
        + engine_capital.core_pending_committed
        + engine_capital.core_active_recorded_committed
    )
    invested_values = [item.allocation.invested_capital for item in strategies]
    invested_total = (
        sum((value for value in invested_values if value is not None), Decimal("0"))
        if not capital_observation_failed
        and all(value is not None for value in invested_values)
        and (engine_capital is None or not engine_capital.core_active_position_ids)
        else None
    )
    capital_observation_complete = not capital_observation_failed and (
        engine_capital is None or not engine_capital.core_active_position_ids
    )
    realised_delta = None if engine_capital is None else engine_capital.realised_delta
    # One arithmetic with the executor and the withdrawal check (#2844). This figure
    # is what the card promises the operator as headroom, so a private copy here
    # could advertise capacity the executor refuses — with both internally
    # consistent and nothing to fail on.
    effective_pool_capital = (
        sandbox_bound(
            capital_limit=paper_pool.capital_limit,
            capital_mode=paper_pool.capital_mode,
            realised_delta=realised_delta,
        )
        if realised_delta is not None
        else None
    )
    completed_windows, partial_windows = _evidence_window_counts(strategies)
    refresh_status, refresh_error = _evidence_refresh_status(refresh_row)
    capital_candidates = [item for item in strategies if item.purpose == "capital_candidate"]
    capital_candidate_keys = {(item.strategy_id, item.strategy_version) for item in capital_candidates}
    candidate_assessments = [
        row for key, rows in assessments_by_strategy.items() if key in capital_candidate_keys for row in rows
    ]
    passed_assessments = [row for row in candidate_assessments if bool(row["passed"])]
    fresh_passed_assessments = [
        row
        for row in passed_assessments
        if cast(datetime, row["checked_at"]) >= as_of - timedelta(days=cast(int, row["max_assessment_age_days"]))
        and cast(datetime, row["checked_at"]) <= as_of + timedelta(seconds=5)
    ]
    prospectively_ready_count = sum(item.allocation_ready for item in capital_candidates)
    if not capital_candidates:
        readiness_state: AutomationReadinessState = "no_capital_candidates"
        readiness_blockers = ["no_capital_candidates"]
    elif not historically_ready_keys:
        readiness_state = "historical_validation_incomplete"
        readiness_blockers = ["historical_validation_incomplete"]
    elif assessment_policy_row is None:
        readiness_state = "assessment_policy_missing"
        readiness_blockers = ["prospective_assessment_policy_missing"]
    elif not candidate_assessments:
        readiness_state = "prospective_evidence_missing"
        readiness_blockers = ["prospective_assessment_missing"]
    elif not passed_assessments:
        readiness_state = "prospective_evidence_failed"
        readiness_blockers = ["prospective_assessment_not_passed"]
    elif not fresh_passed_assessments:
        readiness_state = "prospective_evidence_stale"
        readiness_blockers = ["prospective_assessment_stale"]
    elif not prospectively_ready_count:
        readiness_state = "candidate_evidence_incomplete"
        readiness_blockers = ["no_historically_ready_candidate_has_fresh_prospective_evidence"]
    else:
        readiness_state = "ready"
        readiness_blockers = []

    def _metric_values(field: str) -> list[Decimal]:
        return [Decimal(str(row[field])) for row in candidate_assessments if row[field] is not None]

    brier_scores = _metric_values("normalized_brier_score")
    skill_scores = _metric_values("brier_skill_score")
    calibration_errors = _metric_values("max_classwise_calibration_error")
    return StrategyOverviewResponse(
        as_of=as_of,
        demo_connection=settings.etoro_env == "demo",
        execution_enabled=entry_block.auto_trading_enabled,
        live_execution_enabled=entry_block.live_trading_enabled,
        entry_block=StrategyEntryBlockView(
            new_entries_blocked=entry_block.new_entries_blocked,
            global_kill_active=entry_block.global_kill_active,
            global_kill_reason=entry_block.global_kill_reason,
            global_kill_activated_at=entry_block.global_kill_activated_at,
            global_kill_activated_by=entry_block.global_kill_activated_by,
            execution_block_reasons=list(entry_block.execution_block_reasons),
        ),
        paper_pool=StrategyPaperPoolView(
            configured=paper_pool.event_id is not None,
            enabled=paper_pool.enabled,
            capital_limit=paper_pool.capital_limit,
            capital_mode=paper_pool.capital_mode,
            approval_mode=paper_pool.approval_mode,
            max_concurrent_positions_override=paper_pool.max_concurrent_positions_override,
            effective_max_concurrent_positions=paper_pool.effective_max_concurrent_positions,
            effective_capital=effective_pool_capital,
            reserved_capital=reserved_total,
            invested_capital=invested_total,
            remaining_capital=(
                max(effective_pool_capital - reserved_total, Decimal("0"))
                if effective_pool_capital is not None and capital_observation_complete
                else None
            ),
            capital_observation_complete=capital_observation_complete,
            mandate=StrategyPortfolioMandateView(
                configured=paper_pool.mandate.configured,
                policy_version=paper_pool.mandate.policy_version,
                risk_profile=paper_pool.mandate.risk_profile,
                target_volatility_pct=paper_pool.mandate.target_volatility_pct,
                max_portfolio_drawdown_pct=paper_pool.mandate.max_portfolio_drawdown_pct,
                max_loss_per_position_pct=paper_pool.mandate.max_loss_per_position_pct,
                max_daily_loss_pct=paper_pool.mandate.max_daily_loss_pct,
                active_risk_budget_pct=paper_pool.mandate.active_risk_budget_pct,
                cash_reserve_pct=paper_pool.mandate.cash_reserve_pct,
                max_concurrent_positions=paper_pool.mandate.max_concurrent_positions,
                shorts_allowed=paper_pool.mandate.shorts_allowed,
                leverage_allowed=paper_pool.mandate.leverage_allowed,
            ),
            available_mandates=[_mandate_view(profile) for profile in ("cautious", "balanced", "growth")],
        ),
        automation_readiness=AutomationReadinessView(
            ready=readiness_state == "ready",
            state=readiness_state,
            capital_candidate_count=len(capital_candidates),
            historically_ready_candidate_count=len(historically_ready_keys),
            prospectively_ready_candidate_count=prospectively_ready_count,
            assessment_policy_id=assessment_policy_id,
            assessed_scope_count=len(candidate_assessments),
            passed_scope_count=len(passed_assessments),
            fresh_passed_scope_count=len(fresh_passed_assessments),
            resolved_forecasts=sum(cast(int, row["resolved_forecasts"]) for row in candidate_assessments),
            target_first_count=sum(cast(int, row["target_first_count"]) for row in candidate_assessments),
            stop_first_count=sum(cast(int, row["stop_first_count"]) for row in candidate_assessments),
            timeout_count=sum(cast(int, row["timeout_count"]) for row in candidate_assessments),
            latest_checked_at=max(
                (cast(datetime, row["checked_at"]) for row in candidate_assessments),
                default=None,
            ),
            worst_normalized_brier_score=max(brier_scores, default=None),
            weakest_brier_skill_score=min(skill_scores, default=None),
            worst_classwise_calibration_error=max(calibration_errors, default=None),
            blockers=readiness_blockers,
        ),
        account_equity_evidence=AccountEquityEvidenceView(
            status=account_equity.status,
            reconciliation_state=account_equity.reconciliation_state,
            reconciliation_rule_version=account_equity.reconciliation_rule_version,
            days_collected=account_equity.days_collected,
            snapshot_date=account_equity.snapshot_date,
            observed_at=account_equity.observed_at,
            account_currency_id=account_equity.account_currency_id,
            currency=account_equity.currency,
            official_equity=account_equity.official_equity,
            official_available_cash=account_equity.official_available_cash,
            official_total_invested=account_equity.official_total_invested,
            official_unrealised_pnl=account_equity.official_unrealised_pnl,
            official_direct_long_market_value=account_equity.official_direct_long_market_value,
            official_comparand=account_equity.official_comparand,
            residual_not_in_local_book=account_equity.residual_not_in_local_book,
            local_eod_currency=account_equity.local_eod_currency,
            local_eod_value=account_equity.local_eod_value,
            local_eod_value_in_account_currency=account_equity.local_eod_value_in_account_currency,
            local_eod_value_at_official_marks=account_equity.local_eod_value_at_official_marks,
            local_eod_positions_priced=account_equity.local_eod_positions_priced,
            local_eod_stale_mark_positions=account_equity.local_eod_stale_mark_positions,
            difference=account_equity.difference,
            tolerance=account_equity.tolerance,
            comparable=account_equity.comparable,
            incomplete_reasons=list(account_equity.incomplete_reasons),
            countdown_green_days=reconciliation_streak.green_days,
            countdown_required_days=reconciliation_streak.required_days,
            countdown_newest_counted_date=reconciliation_streak.newest_counted_date,
            countdown_stop_reason=reconciliation_streak.stop_reason,
            countdown_rule_version=COUNTDOWN_RULE_VERSION,
        ),
        evidence_refresh=EvidenceRefreshView(
            frozen_through=max(item.window.end for item in RECENT_EVIDENCE_WINDOWS.values()),
            completed_windows=completed_windows,
            partial_windows=partial_windows,
            total_windows=len(RECENT_EVIDENCE_WINDOWS),
            status=refresh_status,
            request_id=None if refresh_row is None else int(refresh_row["request_id"]),
            requested_at=None if refresh_row is None else cast(datetime, refresh_row["requested_at"]),
            finished_at=None if refresh_row is None else cast(datetime | None, refresh_row["finished_at"]),
            last_error=refresh_error,
            progress=None
            if refresh_row is None or refresh_row["progress_json"] is None
            else cast(dict[str, object], refresh_row["progress_json"]),
        ),
        strategies=strategies,
    )


@router.post(
    "/evidence-refresh",
    response_model=EvidenceRefreshRequestResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
def request_evidence_refresh(
    session: SessionRow = Depends(require_session),
    conn: psycopg.Connection[object] = Depends(get_conn),
) -> EvidenceRefreshRequestResponse:
    """Queue completion of the declared recent-regime evidence denominator.

    There are deliberately no window or date inputs on this surface. The job
    skips immutable completed identities, commits each missing pinned window as
    a restart boundary, and refuses partial identities rather than overwriting
    an audit record.
    """
    with conn.transaction():
        conn.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", ("strategy-evidence-refresh",))
        active = conn.execute(
            """
            SELECT p.request_id, p.status,
                   EXISTS (
                       SELECT 1 FROM job_runs j
                       WHERE j.linked_request_id = p.request_id AND j.status = 'running'
                   ) AS running
            FROM pending_job_requests p
            WHERE p.job_name = %(job_name)s
              AND p.request_kind = 'manual_job'
              AND p.status IN ('pending', 'claimed', 'dispatched')
              AND p.payload -> 'params' ->> 'refresh_recent' = 'true'
              AND NOT EXISTS (
                  SELECT 1 FROM job_runs j
                  WHERE j.linked_request_id = p.request_id
                    AND j.status IN ('success', 'failure', 'degraded')
              )
            ORDER BY p.request_id DESC
            LIMIT 1
            FOR UPDATE OF p
            """,
            {"job_name": _STRATEGY_BACKTEST_JOB},
        ).fetchone()
        if active is not None:
            active_row = cast(tuple[object, object, object], active)
            return EvidenceRefreshRequestResponse(
                request_id=int(cast(int, active_row[0])),
                status="running" if active_row[2] else "queued",
                already_active=True,
            )
        request_id = publish_manual_job_request_with_conn(
            conn,
            _STRATEGY_BACKTEST_JOB,
            requested_by=session.username,
            payload={
                "params": {
                    "refresh_recent": True,
                    "holdout_purpose": "complete declared recent-regime evidence denominator",
                    "holdout_accessed_by": session.username,
                },
                "control": {"override_bootstrap_gate": False},
            },
        )
    return EvidenceRefreshRequestResponse(request_id=request_id, status="queued", already_active=False)


_FIRED_SIGNALS_SQL = """
    WITH entry_execution AS (
        SELECT sto.strategy_trade_id,
               SUM(e.opening_units * e.average_price)
                   / NULLIF(SUM(e.opening_units), 0) AS average_price
        FROM strategy_trade_orders sto
        JOIN strategy_order_position_executions e ON e.order_id = sto.order_id
        WHERE sto.purpose = 'entry'
          AND e.opening_units > 0 AND e.average_price > 0
        GROUP BY sto.strategy_trade_id
    ), entry_order AS (
        SELECT DISTINCT ON (sto.strategy_trade_id)
               sto.strategy_trade_id, sto.order_id, ord.status
        FROM strategy_trade_orders sto
        JOIN orders ord ON ord.order_id = sto.order_id
        WHERE sto.purpose = 'entry'
        ORDER BY sto.strategy_trade_id, sto.linked_at DESC, sto.order_id DESC
    ), ownership_rollup AS (
        SELECT t.strategy_trade_id,
               COUNT(own.ownership_id)::integer AS ownership_count,
               CASE WHEN COUNT(own.ownership_id) = 1 THEN MAX(own.broker_position_id) END
                   AS broker_position_id,
               CASE WHEN COUNT(own.ownership_id) = 1 THEN MAX(own.status) END AS ownership_status,
               CASE WHEN COUNT(own.ownership_id) = 1 THEN MAX(own.claimed_at) END AS claimed_at,
               CASE WHEN COUNT(own.ownership_id) = 1 THEN MAX(own.released_at) END AS released_at,
               CASE WHEN COUNT(own.ownership_id) = 1 THEN MAX(own.release_reason) END AS release_reason
        FROM strategy_trades t
        LEFT JOIN strategy_position_ownership own ON own.strategy_trade_id = t.strategy_trade_id
        GROUP BY t.strategy_trade_id
    ), latest_operation AS (
        SELECT DISTINCT ON (own.strategy_trade_id)
               own.strategy_trade_id, op.position_operation_id, op.order_id,
               op.operation_type, op.trigger_code, op.status,
               op.created_at, op.submitted_at, op.resolved_at, op.last_error_code
        FROM strategy_position_ownership own
        JOIN strategy_position_operations op ON op.ownership_id = own.ownership_id
        ORDER BY own.strategy_trade_id, op.position_operation_id DESC
    ), close_history AS (
        SELECT own.strategy_trade_id,
               COUNT(event.event_id)::integer AS close_event_count,
               SUM(event.realized_pnl_usd) AS realised_pnl_usd,
               SUM(event.fees_usd) AS observed_fees_usd,
               BOOL_AND(event.realized_pnl_usd IS NOT NULL)
                   FILTER (WHERE event.event_id IS NOT NULL) AS pnl_complete,
               BOOL_AND(event.fees_usd IS NOT NULL)
                   FILTER (WHERE event.event_id IS NOT NULL) AS fees_complete
        FROM strategy_position_ownership own
        LEFT JOIN trade_events event
          ON event.position_id = own.broker_position_id
         AND event.event_kind = 'close'
        GROUP BY own.strategy_trade_id
    )
    SELECT
        s.signal_id, s.strategy_id, s.strategy_version, s.instrument_id,
        i.symbol, i.company_name, s.signal_bar_date, s.signal_kind,
        s.fill_bar_date, s.fill_price, s.universe,
        o.outcome, o.exit_bar_date, o.exit_price, o.gross_return_pct,
        o.reason AS outcome_reason,
        CASE
            WHEN s.signal_kind <> 'entry' THEN 'not_applicable'
            WHEN fd.verdict = 'allocated' THEN 'funded'
            ELSE 'rejected'
        END AS funding_status,
        CASE
            WHEN s.signal_kind <> 'entry' THEN 'capital_not_required_for_exit'
            ELSE COALESCE(fd.reason_code, 'not_evaluated_by_allocator')
        END AS funding_reason,
        fd.amount AS funded_amount,
        t.strategy_trade_id,
        CASE
            WHEN ee.average_price IS NOT NULL THEN 'filled'
            ELSE COALESCE(eo.status, t.status)
        END AS execution_status,
        ee.average_price AS actual_fill_price,
        ((ee.average_price - s.fill_price) / NULLIF(s.fill_price, 0)) * 100 AS slippage_pct,
        t.status AS lifecycle_trade_status,
        COALESCE(ownership.ownership_count, 0) AS lifecycle_ownership_count,
        ownership.broker_position_id AS lifecycle_broker_position_id,
        ownership.ownership_status AS lifecycle_ownership_status,
        ownership.claimed_at AS lifecycle_claimed_at,
        ownership.released_at AS lifecycle_released_at,
        ownership.release_reason AS lifecycle_release_reason,
        operation.operation_type AS lifecycle_operation_type,
        operation.position_operation_id AS lifecycle_operation_id,
        operation.order_id AS lifecycle_operation_order_id,
        operation.trigger_code AS lifecycle_operation_trigger,
        operation.status AS lifecycle_operation_status,
        operation.created_at AS lifecycle_operation_created_at,
        operation.submitted_at AS lifecycle_operation_submitted_at,
        operation.resolved_at AS lifecycle_operation_resolved_at,
        operation.last_error_code AS lifecycle_operation_error,
        reconciliation.state AS lifecycle_reconciliation_state,
        reconciliation.broker_status AS lifecycle_reconciliation_broker_status,
        reconciliation.attempt_count AS lifecycle_reconciliation_attempt_count,
        reconciliation.updated_at AS lifecycle_reconciliation_updated_at,
        reconciliation.last_error_code AS lifecycle_reconciliation_error,
        COALESCE(history.close_event_count, 0) AS lifecycle_close_event_count,
        history.realised_pnl_usd AS lifecycle_realised_pnl_usd,
        history.observed_fees_usd AS lifecycle_observed_fees_usd,
        history.pnl_complete AS lifecycle_pnl_complete,
        history.fees_complete AS lifecycle_fees_complete
    FROM strategy_signals s
    JOIN instruments i ON i.instrument_id = s.instrument_id
    LEFT JOIN strategy_outcomes o
      ON o.signal_id = s.signal_id
     AND o.rule_set_version = %(outcome_version)s
     AND o.input_rule_set_version = %(input_version)s
    LEFT JOIN strategy_funding_decisions fd ON fd.signal_id = s.signal_id
    LEFT JOIN strategy_trades t ON t.funding_decision_id = fd.funding_decision_id
    LEFT JOIN entry_execution ee ON ee.strategy_trade_id = t.strategy_trade_id
    LEFT JOIN entry_order eo ON eo.strategy_trade_id = t.strategy_trade_id
    LEFT JOIN ownership_rollup ownership ON ownership.strategy_trade_id = t.strategy_trade_id
    LEFT JOIN latest_operation operation
      ON operation.strategy_trade_id = t.strategy_trade_id
     AND ownership.ownership_count = 1
    LEFT JOIN strategy_order_reconciliation_state reconciliation
      ON reconciliation.order_id = COALESCE(operation.order_id, eo.order_id)
    LEFT JOIN close_history history ON history.strategy_trade_id = t.strategy_trade_id
    WHERE s.verdict = 'fired'
      AND s.strategy_version = ANY(%(versions)s)
      AND (%(strategy_id)s::text IS NULL OR s.strategy_id = %(strategy_id)s)
      AND (%(cursor)s::bigint IS NULL OR s.signal_id < %(cursor)s)
    ORDER BY s.signal_id DESC
    LIMIT %(limit)s
"""


def _trade_lifecycle(row: Mapping[str, object]) -> StrategyTradeLifecycle | None:
    if row["funding_status"] != "funded":
        return None

    trade_status = cast(str | None, row["lifecycle_trade_status"])
    ownership_count = int(cast(int, row["lifecycle_ownership_count"]))
    raw_close_event_count = int(cast(int, row["lifecycle_close_event_count"]))
    ownership_status = cast(str | None, row["lifecycle_ownership_status"])
    reasons: list[str] = []
    history_reasons: list[str] = []

    if row["strategy_trade_id"] is None:
        reasons.append("funding_not_reconciled_to_trade")
    elif ownership_count == 0:
        if trade_status not in {"planned", "submitted", "failed"}:
            reasons.append("trade_not_reconciled_to_position")
    elif ownership_count > 1:
        reasons.append("position_ownership_ambiguous")
    else:
        if row["lifecycle_broker_position_id"] is None or ownership_status is None:
            reasons.append("position_ownership_incomplete")
        if raw_close_event_count == 0 and ownership_status == "released":
            history_reasons.append("released_position_missing_close_history")
        if raw_close_event_count > 0:
            if row["lifecycle_pnl_complete"] is not True:
                history_reasons.append("realised_pnl_missing_from_history")
            if row["lifecycle_fees_complete"] is not True:
                history_reasons.append("fees_missing_from_history")
        if trade_status == "closed" and ownership_status == "active":
            reasons.append("closed_trade_has_active_ownership")
        if ownership_status == "released" and trade_status not in {"closed", "failed"}:
            reasons.append("released_ownership_trade_not_closed")

    operation_status = row["lifecycle_operation_status"]
    reconciliation_state = row["lifecycle_reconciliation_state"]
    reconciliation_scope = "position_operation" if row["lifecycle_operation_order_id"] is not None else "entry_order"
    if operation_status == "rejected":
        reasons.append("position_operation_rejected")
    elif operation_status == "reconcile_required":
        reasons.append("position_operation_reconciliation_required")
    if row["lifecycle_operation_error"] is not None:
        reasons.append("position_operation_error")
    if reconciliation_state in {"not_found", "ambiguous", "error", "rejected"}:
        reasons.append(f"{reconciliation_scope}_reconciliation_{reconciliation_state}")
    if row["lifecycle_reconciliation_error"] is not None and reconciliation_state not in {
        "not_found",
        "ambiguous",
        "error",
    }:
        reasons.append(f"{reconciliation_scope}_reconciliation_error")
    reasons.extend(history_reasons)

    if trade_status == "failed" and ownership_count == 0:
        close_history_status: StrategyCloseHistoryStatus = "not_applicable"
    elif ownership_count == 0 and trade_status in {"planned", "submitted"}:
        close_history_status = "not_closed"
    elif row["strategy_trade_id"] is None or ownership_count != 1:
        close_history_status = "unavailable"
    elif history_reasons:
        close_history_status = "incomplete"
    elif raw_close_event_count == 0:
        close_history_status = "not_closed"
    else:
        close_history_status = "complete"

    history_complete = (
        ownership_count == 1
        and raw_close_event_count > 0
        and row["lifecycle_pnl_complete"] is True
        and row["lifecycle_fees_complete"] is True
    )
    return StrategyTradeLifecycle(
        trade_status=cast(StrategyTradeStatus | None, trade_status),
        ownership_count=ownership_count,
        broker_position_id=(
            int(cast(int, row["lifecycle_broker_position_id"]))
            if ownership_count == 1 and row["lifecycle_broker_position_id"] is not None
            else None
        ),
        ownership_status=cast(Literal["active", "released"] | None, ownership_status),
        position_claimed_at=cast(datetime | None, row["lifecycle_claimed_at"]),
        position_released_at=cast(datetime | None, row["lifecycle_released_at"]),
        position_release_reason=cast(str | None, row["lifecycle_release_reason"]),
        latest_operation_type=cast(
            Literal["fixed_exit_repair", "stop_ratchet", "close"] | None,
            row["lifecycle_operation_type"],
        ),
        latest_operation_id=(
            int(cast(int, row["lifecycle_operation_id"])) if row["lifecycle_operation_id"] is not None else None
        ),
        latest_operation_order_id=(
            int(cast(int, row["lifecycle_operation_order_id"]))
            if row["lifecycle_operation_order_id"] is not None
            else None
        ),
        latest_operation_trigger=cast(str | None, row["lifecycle_operation_trigger"]),
        latest_operation_status=cast(StrategyOperationStatus | None, row["lifecycle_operation_status"]),
        latest_operation_created_at=cast(datetime | None, row["lifecycle_operation_created_at"]),
        latest_operation_submitted_at=cast(datetime | None, row["lifecycle_operation_submitted_at"]),
        latest_operation_resolved_at=cast(datetime | None, row["lifecycle_operation_resolved_at"]),
        latest_operation_error=cast(str | None, row["lifecycle_operation_error"]),
        latest_reconciliation_state=cast(StrategyReconciliationState | None, row["lifecycle_reconciliation_state"]),
        latest_reconciliation_broker_status=cast(str | None, row["lifecycle_reconciliation_broker_status"]),
        latest_reconciliation_attempt_count=(
            int(cast(int, row["lifecycle_reconciliation_attempt_count"]))
            if row["lifecycle_reconciliation_attempt_count"] is not None
            else None
        ),
        latest_reconciliation_updated_at=cast(datetime | None, row["lifecycle_reconciliation_updated_at"]),
        latest_reconciliation_error=cast(str | None, row["lifecycle_reconciliation_error"]),
        close_event_count=(
            raw_close_event_count
            if ownership_count == 1 or (ownership_count == 0 and trade_status in {"planned", "submitted", "failed"})
            else None
        ),
        realised_pnl_usd=(Decimal(str(row["lifecycle_realised_pnl_usd"])) if history_complete else None),
        observed_fees_usd=(Decimal(str(row["lifecycle_observed_fees_usd"])) if history_complete else None),
        close_history_status=close_history_status,
        incomplete_reasons=reasons,
    )


def _fired_signal(row: Mapping[str, object]) -> FiredSignal:
    base = {key: value for key, value in row.items() if not key.startswith("lifecycle_")}
    return FiredSignal.model_validate({**base, "trade_lifecycle": _trade_lifecycle(row)})


@router.get("/signals", response_model=FiredSignalsResponse)
def get_fired_signals(
    cursor: int | None = Query(default=None, ge=1),
    limit: int = Query(default=50, ge=1, le=100),
    strategy_id: str | None = Query(default=None, min_length=1, max_length=200),
    conn: psycopg.Connection[object] = Depends(get_conn),
) -> FiredSignalsResponse:
    # Direct service/test callers do not receive FastAPI's default coercion.
    selected_strategy = strategy_id if isinstance(strategy_id, str) else None
    # ⚠ SCAN basis, not the result basis (#2814). ``_FIRED_SIGNALS_SQL`` reads
    # ``strategy_signals``, whose only writer is ``signal_ledger`` under
    # ``SCAN_UNIVERSE``; the two bases are disjoint, so the result basis returns
    # an empty page forever rather than a partial one. Measured at the fix: 0
    # rows on the result basis against 33,655 fired rows on the scan basis.
    scan_params = {
        "versions": list(_current_scan_versions().values()),
        "cursor": cursor,
        "limit": limit,
        "strategy_id": selected_strategy,
        "outcome_version": OUTCOME_RULE_SET_VERSION,
        "input_version": QUARANTINE_RULE_SET_VERSION,
    }
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(_FIRED_SIGNALS_SQL, scan_params)
        rows = list(cur.fetchall())
    items = [_fired_signal(row) for row in rows]
    return FiredSignalsResponse(items=items, next_cursor=items[-1].signal_id if len(items) == limit else None)


@router.get("/positions", response_model=StrategyOwnedPositionsResponse)
def get_strategy_owned_positions(
    conn: psycopg.Connection[object] = Depends(get_conn),
) -> StrategyOwnedPositionsResponse:
    """Return only exact, active automated positions.

    Valuation is deliberately sourced through the Portfolio contract so the
    same broker position cannot show a different assigned value or P&L on the
    two pages.  Ownership metadata remains visible if the local broker snapshot
    is temporarily missing; that is a reconciliation state, not a reason to
    infer ownership from another position in the same instrument.
    """
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            """
            SELECT ownership.strategy_trade_id,ownership.broker_position_id,
                   trade.status AS trade_status,
                   trade.core_rebalance_intent_id,
                   signal.strategy_id,signal.strategy_version,
                   instrument.instrument_id,instrument.symbol,instrument.company_name
            FROM strategy_position_ownership ownership
            JOIN strategy_trades trade
              ON trade.strategy_trade_id=ownership.strategy_trade_id
            LEFT JOIN strategy_funding_decisions funding
              ON funding.funding_decision_id=trade.funding_decision_id
            LEFT JOIN strategy_signals signal ON signal.signal_id=funding.signal_id
            JOIN instruments instrument ON instrument.instrument_id=trade.instrument_id
            WHERE ownership.status='active'
              AND trade.status IN ('open','closing','reconcile_required')
            ORDER BY ownership.claimed_at DESC,ownership.ownership_id DESC
            """
        )
        rows = list(cur.fetchall())

    portfolio = get_portfolio(conn)
    broker_positions = {trade.position_id: trade for position in portfolio.positions for trade in position.trades}
    positions: list[StrategyOwnedPosition] = []
    for row in rows:
        broker_position_id = int(row["broker_position_id"])
        broker_position = broker_positions.get(broker_position_id)
        assigned = Decimal(str(broker_position.amount)) if broker_position is not None else None
        unrealised = Decimal(str(broker_position.unrealized_pnl)) if broker_position is not None else None
        return_pct = (
            unrealised / assigned * Decimal("100")
            if unrealised is not None and assigned is not None and assigned != 0
            else None
        )
        # The core arm is identified by its AUTHORISATION column, not by
        # strategy_id being NULL -- the two would coincide today, but only the
        # former stays true if a signal row ever goes missing.
        is_core = row["core_rebalance_intent_id"] is not None
        strategy_id = None if row["strategy_id"] is None else str(row["strategy_id"])
        positions.append(
            StrategyOwnedPosition(
                strategy_trade_id=int(row["strategy_trade_id"]),
                broker_position_id=broker_position_id,
                strategy_id=strategy_id,
                strategy_version=(None if row["strategy_version"] is None else str(row["strategy_version"])),
                strategy_title=(
                    CORE_MANDATE_SERIES_TITLE if is_core else _TITLES.get(strategy_id or "", strategy_id or "")
                ),
                instrument_id=int(row["instrument_id"]),
                symbol=str(row["symbol"]),
                company_name=(str(row["company_name"]) if row["company_name"] is not None else None),
                direction=("long" if broker_position.is_buy else "short") if broker_position is not None else None,
                units=Decimal(str(broker_position.units)) if broker_position is not None else None,
                assigned_value=assigned,
                current_value=(Decimal(str(broker_position.market_value)) if broker_position is not None else None),
                unrealised_pnl=unrealised,
                unrealised_return_pct=return_pct,
                open_rate=Decimal(str(broker_position.open_rate)) if broker_position is not None else None,
                current_price=(
                    Decimal(str(broker_position.current_price))
                    if broker_position is not None and broker_position.current_price is not None
                    else None
                ),
                stop_loss_rate=(
                    Decimal(str(broker_position.stop_loss_rate))
                    if broker_position is not None and broker_position.stop_loss_rate is not None
                    else None
                ),
                take_profit_rate=(
                    Decimal(str(broker_position.take_profit_rate))
                    if broker_position is not None and broker_position.take_profit_rate is not None
                    else None
                ),
                opened_at=broker_position.open_date_time if broker_position is not None else None,
                # ⚠ NOT the broker's label, however much the name suggests it (#3274).
                # `BrokerPositionItem.currency` is `trade_currency` in
                # `app/api/portfolio.py`: `display_currency` from `get_runtime_config`
                # on success, the instrument's native currency only on an FX degrade.
                # Every money field on this row has been converted to match it there.
                # ⚠ The `"USD"` arm labels nothing the FE RENDERS -- `valuation_available`
                # is False in that branch and all seven money fields (`assigned_value`,
                # `current_value`, `unrealised_pnl`, `open_rate`, `current_price`,
                # `stop_loss_rate`, `take_profit_rate`) are None, so every cell is a dash.
                # It is still serialised, so a non-FE consumer can read it as observed.
                # ⚠ The REST figures are not the whole story either: `StrategyPositions.tsx`
                # overrides `current_price` with the SSE tick, converted independently in
                # `app/api/sse_quotes.py` at a rate snapshotted when the stream opened.
                currency=broker_position.currency if broker_position is not None else "USD",
                trade_status=cast(Literal["open", "closing", "reconcile_required"], row["trade_status"]),
                valuation_available=broker_position is not None,
            )
        )
    return StrategyOwnedPositionsResponse(
        positions=positions,
        live_quote_instrument_ids=sorted({position.instrument_id for position in positions}),
    )


@router.get("/order-activity", response_model=StrategyOrderActivityResponse)
def get_strategy_order_activity(
    limit: int = Query(default=20, ge=1, le=200),
    conn: psycopg.Connection[object] = Depends(get_conn),
) -> StrategyOrderActivityResponse:
    """Recent engine fills plus alpha entries the broker has not filled yet (#3334).

    Fills are broker-observed ``trade_events`` rows reached ONLY through
    ``strategy_position_ownership`` -- the exact-ownership rule every other
    strategy read uses, so a manual trade in the same instrument never appears.
    ``broker_position_id`` is UNIQUE there, so the join cannot duplicate an event.

    Pending entries are alpha trades still ``planned`` or ``submitted``, plus
    ``reconcile_required`` ones that own no position (outcome unknown).  The core
    arm is excluded on purpose: its one unresolved order is already published as
    ``/strategies/core-sleeve`` ``pending_order_id``, and listing it twice would
    show the operator two orders where the engine has one.
    """
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        fill_rows = list(
            cur.execute(
                """
                SELECT event.event_id, event.position_id, event.event_kind, event.side,
                       event.units, event.price, event.executed_at,
                       event.realized_pnl_usd, event.fees_usd,
                       ownership.strategy_trade_id, trade.core_rebalance_intent_id,
                       signal.strategy_id, instrument.instrument_id, instrument.symbol,
                       instrument.currency AS price_currency
                FROM strategy_position_ownership ownership
                JOIN strategy_trades trade ON trade.strategy_trade_id=ownership.strategy_trade_id
                LEFT JOIN strategy_funding_decisions funding
                  ON funding.funding_decision_id=trade.funding_decision_id
                LEFT JOIN strategy_signals signal ON signal.signal_id=funding.signal_id
                JOIN trade_events event ON event.position_id=ownership.broker_position_id
                JOIN instruments instrument ON instrument.instrument_id=trade.instrument_id
                ORDER BY event.executed_at DESC, event.event_id DESC
                LIMIT %(limit)s
                """,
                {"limit": limit},
            ).fetchall()
        )
    # Separate cursor: the two reads are independent (prevention log, "Shared
    # cursor across unrelated queries").
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        pending_rows = list(
            cur.execute(
                """
                SELECT trade.strategy_trade_id, trade.status, trade.created_at,
                       funding.amount AS funded_amount, signal.strategy_id,
                       instrument.instrument_id, instrument.symbol,
                       entry.order_id, entry.order_status
                FROM strategy_trades trade
                JOIN strategy_funding_decisions funding
                  ON funding.funding_decision_id=trade.funding_decision_id
                JOIN strategy_signals signal ON signal.signal_id=funding.signal_id
                JOIN instruments instrument ON instrument.instrument_id=trade.instrument_id
                LEFT JOIN LATERAL (
                    SELECT sto.order_id, ord.status AS order_status
                    FROM strategy_trade_orders sto
                    JOIN orders ord ON ord.order_id=sto.order_id
                    WHERE sto.strategy_trade_id=trade.strategy_trade_id AND sto.purpose='entry'
                    ORDER BY sto.linked_at DESC, sto.order_id DESC
                    LIMIT 1
                ) entry ON TRUE
                -- `reconcile_required` WITHOUT an owned position is an entry
                -- whose broker outcome is unknown (the executor parks an
                -- uncertain submission there): the broker may hold it, so it
                -- is listed, not hidden.  With a position it is a holding and
                -- already shows on `/strategies/positions`.
                WHERE trade.status IN ('planned','submitted')
                   OR (trade.status='reconcile_required' AND NOT EXISTS (
                        SELECT 1 FROM strategy_position_ownership ownership
                        WHERE ownership.strategy_trade_id=trade.strategy_trade_id))
                ORDER BY trade.created_at DESC, trade.strategy_trade_id DESC
                LIMIT %(limit)s + 1
                """,
                {"limit": limit},
            ).fetchall()
        )
    # One row past the cap proves truncation without a COUNT; the flag is
    # published because a silently cut working-order list hides live orders.
    pending_truncated = len(pending_rows) > limit
    pending_rows = pending_rows[:limit]

    def _title(strategy_id: str | None, is_core: bool) -> str:
        if is_core:
            return CORE_MANDATE_SERIES_TITLE
        return _TITLES.get(strategy_id or "", strategy_id or "")

    fills = [
        StrategyFill(
            event_id=int(row["event_id"]),
            broker_position_id=int(row["position_id"]),
            strategy_trade_id=int(row["strategy_trade_id"]),
            strategy_id=None if row["strategy_id"] is None else str(row["strategy_id"]),
            strategy_title=_title(
                None if row["strategy_id"] is None else str(row["strategy_id"]),
                row["core_rebalance_intent_id"] is not None,
            ),
            instrument_id=int(row["instrument_id"]),
            symbol=str(row["symbol"]),
            event_kind=cast(Literal["open", "close"], row["event_kind"]),
            side=cast(Literal["buy", "sell"], row["side"]),
            units=Decimal(str(row["units"])),
            price=None if row["price"] is None else Decimal(str(row["price"])),
            price_currency=None if row["price_currency"] is None else str(row["price_currency"]),
            executed_at=row["executed_at"],
            realised_pnl=None if row["realized_pnl_usd"] is None else Decimal(str(row["realized_pnl_usd"])),
            fees=None if row["fees_usd"] is None else Decimal(str(row["fees_usd"])),
        )
        for row in fill_rows
    ]
    pending = [
        StrategyPendingEntry(
            strategy_trade_id=int(row["strategy_trade_id"]),
            strategy_id=str(row["strategy_id"]),
            strategy_title=_title(str(row["strategy_id"]), False),
            instrument_id=int(row["instrument_id"]),
            symbol=str(row["symbol"]),
            trade_status=cast(Literal["planned", "submitted", "reconcile_required"], row["status"]),
            order_id=None if row["order_id"] is None else int(row["order_id"]),
            order_status=None if row["order_status"] is None else str(row["order_status"]),
            funded_amount=None if row["funded_amount"] is None else Decimal(str(row["funded_amount"])),
            created_at=row["created_at"],
        )
        for row in pending_rows
    ]
    return StrategyOrderActivityResponse(
        fills=fills, pending_entries=pending, pending_entries_truncated=pending_truncated
    )


def _load_strategy_broker_credentials(
    conn: psycopg.Connection[object],
    *,
    request: Request,
    session: SessionRow,
) -> tuple[str, str]:
    audit_pool = getattr(request.app.state, "audit_pool", None)
    try:
        if not ensure_broker_key_loaded(conn):
            raise CredentialCryptoConfigError("broker credential key is unavailable")
        api_key = load_credential_for_provider_use(
            conn,
            operator_id=session.operator_id,
            provider="etoro",
            label="api_key",
            environment="demo",
            caller="strategy_operator_close",
            audit_pool=audit_pool,
        )
        conn.commit()
        user_key = load_credential_for_provider_use(
            conn,
            operator_id=session.operator_id,
            provider="etoro",
            label="user_key",
            environment="demo",
            caller="strategy_operator_close",
            audit_pool=audit_pool,
        )
        conn.commit()
    except CredentialNotFound as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Demo broker credentials are not configured.",
        ) from exc
    except (CredentialDecryptError, CredentialCryptoConfigError, MasterKeyError) as exc:
        logger.error("strategy operator close: credential loading failed", exc_info=True)
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Demo broker credentials could not be loaded.",
        ) from exc
    return api_key, user_key


@router.post(
    "/positions/{strategy_trade_id}/{broker_position_id}/close",
    response_model=StrategyPositionCloseResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
def close_strategy_owned_position(
    strategy_trade_id: int,
    broker_position_id: int,
    request: Request,
    session: SessionRow = Depends(require_session),
    conn: psycopg.Connection[object] = Depends(get_conn),
) -> StrategyPositionCloseResponse:
    """Submit a full close for one exact demo strategy-owned position."""
    if settings.etoro_env != "demo":
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Strategy position close is available only for the demo account.",
        )
    owned = conn.execute(
        """
        SELECT 1
        FROM strategy_position_ownership ownership
        JOIN strategy_trades trade
          ON trade.strategy_trade_id=ownership.strategy_trade_id
        WHERE ownership.strategy_trade_id=%s
          AND ownership.broker_position_id=%s
          AND ownership.status='active'
          AND trade.status IN ('open','closing','reconcile_required')
        """,
        (strategy_trade_id, broker_position_id),
    ).fetchone()
    if owned is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Strategy-owned position not found.")

    api_key, user_key = _load_strategy_broker_credentials(conn, request=request, session=session)
    conn.commit()
    try:
        with EtoroBrokerProvider(api_key=api_key, user_key=user_key, env="demo") as broker:
            result = manage_owned_position(
                conn,
                broker=broker,
                strategy_trade_id=strategy_trade_id,
                broker_position_id=broker_position_id,
                close_reason="operator_close",
            )
    except (StrategyOwnershipError, StrategyPositionManagerError) as exc:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc

    if result.state not in ("submitted", "pending", "applied"):
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=result.reason_code)
    return StrategyPositionCloseResponse(
        strategy_trade_id=result.strategy_trade_id,
        broker_position_id=result.broker_position_id,
        state=result.state,
        reason_code=result.reason_code,
        operation_id=result.position_operation_id,
    )


@router.get("/pnl-history", response_model=StrategyPnlHistoryResponse)
def get_strategy_pnl_history(
    days: int = Query(default=365, ge=30, le=1825),
    conn: psycopg.Connection[object] = Depends(get_conn),
) -> StrategyPnlHistoryResponse:
    """Return bounded cumulative realised P&L for every exact-owned lifecycle.

    This is not portfolio return: capital revisions are external flows and open
    positions need historical marks.  Old/retired strategy versions remain in
    the shared pot, so history is deliberately not filtered to the manifest's
    current versions.
    """
    rows = cast(
        list[tuple[date, str, Decimal]],
        conn.execute(
            """
        -- A core close has no signal, so the arm is folded into one presentation
        -- series rather than dropped -- this endpoint's docstring promises EVERY
        -- exact-owned lifecycle, and an INNER JOIN to funding quietly broke that
        -- promise the moment sql/349 made a core trade storable.
        --
        -- GROUP BY / ORDER BY use ORDINALS, not a repeated COALESCE: repeating it
        -- would need the same positional parameter three times, and a positional
        -- list that has to stay aligned across three sites is the exact shape
        -- that shipped #2623's wrong-column bug. Naming the output column here
        -- would be worse -- Postgres resolves an ambiguous GROUP BY name to the
        -- INPUT column, so `GROUP BY strategy_id` would silently mean
        -- `signal.strategy_id`.
        SELECT (event.executed_at AT TIME ZONE 'UTC')::date AS pnl_date,
               COALESCE(signal.strategy_id, %(core_series)s) AS strategy_id,
               SUM(event.realized_pnl_usd) AS daily_pnl
        FROM strategy_position_ownership ownership
        JOIN strategy_trades trade ON trade.strategy_trade_id=ownership.strategy_trade_id
        LEFT JOIN strategy_funding_decisions funding ON funding.funding_decision_id=trade.funding_decision_id
        LEFT JOIN strategy_signals signal ON signal.signal_id=funding.signal_id
        JOIN trade_events event ON event.position_id=ownership.broker_position_id
        WHERE event.event_kind='close' AND event.realized_pnl_usd IS NOT NULL
          AND event.executed_at >= now() - make_interval(days => %(days)s)
        GROUP BY 1,2
        ORDER BY 1,2
        """,
            {"core_series": CORE_MANDATE_SERIES_ID, "days": days},
        ).fetchall(),
    )
    daily: dict[date, dict[str, Decimal]] = defaultdict(dict)
    for pnl_date, strategy_id, value in rows:
        daily[cast(date, pnl_date)][str(strategy_id)] = Decimal(str(value))
    running: dict[str, Decimal] = defaultdict(lambda: Decimal("0"))
    points: list[StrategyPnlHistoryPoint] = []
    for pnl_date in sorted(daily):
        for strategy_id, value in daily[pnl_date].items():
            running[strategy_id] += value
        points.append(
            StrategyPnlHistoryPoint(
                date=pnl_date,
                total_pnl=sum(running.values(), Decimal("0")),
                strategy_pnl=dict(running),
            )
        )
    return StrategyPnlHistoryResponse(points=points)


@router.get("/wealth-history", response_model=StrategyWealthHistoryResponse)
def get_strategy_wealth_history(
    days: int = Query(default=365, ge=30, le=1825),
    conn: psycopg.Connection[object] = Depends(get_conn),
) -> StrategyWealthHistoryResponse:
    """Return principal plus realised and historical open marks for the sleeve."""
    # One snapshot (#3616): a candle heal that rebases CSPX.L between the two
    # endpoint reads would otherwise mix price bases into one comparator return.
    with snapshot_read(conn):
        history = load_strategy_wealth_history(conn, days=days)
        returns = time_weighted_returns(history)
        comparator = load_comparator(conn, history, returns)
    return StrategyWealthHistoryResponse(
        total_return_available=returns.total_return_available,
        return_since=returns.return_since,
        return_unavailable_reason=returns.unavailable_reason,
        comparator=StrategyComparator.model_validate(asdict(comparator)),
        points=[
            StrategyWealthHistoryPoint(
                date=point.date,
                principal=point.principal,
                external_flow=point.external_flow,
                realised_pnl=point.realised_pnl,
                unrealised_pnl=point.unrealised_pnl,
                total_pnl=point.total_pnl,
                pot_value=point.pot_value,
                complete=point.complete,
                incomplete_reasons=list(point.incomplete_reasons),
                period_return=twr.period_return,
                period_start=twr.period_start,
                cumulative_return=twr.cumulative_return,
            )
            for point, twr in zip(history, returns.points, strict=True)
        ],
    )


@router.put("/paper-pool", response_model=StrategyPaperPoolView)
def update_strategy_paper_pool(
    body: StrategyPaperPoolUpdateRequest,
    session: SessionRow = Depends(require_session),
    conn: psycopg.Connection[object] = Depends(get_conn),
) -> StrategyPaperPoolView:
    """Set the shared strategy ceiling and its higher-level automation flag."""
    try:
        # #2859 — the live/paper AUTHORITY boundary, restored from the unpushed
        # 2026-08-15 branch. ⚠ Both refusals fire ONLY on enable: disabling is
        # risk reduction and is never blocked, the same asymmetry the execution
        # guard applies to EXIT.
        #
        # ⚠ These are DEFENCE IN DEPTH, not the layer that stops a real order.
        # `EtoroBrokerProvider.place_demo_strategy_order` already refuses when
        # `self._env != "demo"`, hardcodes the demo endpoint, and runs
        # `refuse_broker_mutation_if_unattended` first. What was missing is
        # honesty at the CONTROL PLANE: without these, the operator can switch
        # automation to "enabled" in a real environment, or alongside
        # system-wide live trading, and every resulting order fails at the
        # broker instead of the state being refused where it is set.
        if body.enabled and settings.etoro_env != "demo":
            raise StrategyControlError("paper automation can only be enabled in the demo environment")
        readiness = get_strategy_overview(conn).automation_readiness if body.enabled else None
        conn.rollback()
        with conn.transaction():
            conn.execute("SELECT pg_advisory_xact_lock(%s, %s)", PAPER_ALLOCATOR_ADVISORY_LOCK)
            current_pool = load_paper_pool(conn)
            if body.enabled and not current_pool.enabled and readiness is not None and not readiness.ready:
                # Core and alpha are independent evidence lanes into this ONE
                # capital boundary. Read the core mandate under the same lock
                # order used by its writer (paper, then mandate), so a
                # concurrent disable cannot slip between this decision and the
                # pool event. Enabling the pool still submits no broker order.
                conn.execute("SELECT pg_advisory_xact_lock(%s, %s)", CORE_MANDATE_ADVISORY_LOCK)
                core_ready = _core_pool_activation_ready(
                    selection=load_core_selection(conn),
                    mandate=load_core_mandate(conn),
                    environment=settings.etoro_env,
                )
                if not core_ready:
                    raise StrategyControlError(
                        "automation cannot be enabled: "
                        + ", ".join([*readiness.blockers, "core_sleeve_not_activation_ready"])
                    )
            runtime = get_runtime_config(conn)
            # ⚠ Read INSIDE the advisory lock, and that only closes the race
            # because `app.api.config.patch_config` takes the SAME lock to
            # enforce the inverse rule (refuse live enable while paper is on).
            # One-sided, this check is bypassed by enabling paper first and live
            # second — Codex caught exactly that at checkpoint 2. The two halves
            # are one invariant; do not remove either without the other.
            if body.enabled and runtime.enable_live_trading:
                raise StrategyControlError(
                    "paper automation cannot be enabled while system-wide live trading is enabled"
                )
            # #2843: omitted means UNCHANGED, so the resolved value -- never the raw
            # request field -- is what both the change test and the INSERT see. The
            # rule is a named function so it has a test surface; see its docstring.
            approval_mode = resolve_approval_mode(body.approval_mode, current_pool.approval_mode)
            concurrency_override = body.resolve_concurrency_override(current_pool.max_concurrent_positions_override)
            pool_changed = (
                current_pool.enabled != body.enabled
                or current_pool.capital_limit != body.capital_limit
                or current_pool.capital_mode != body.capital_mode
                or current_pool.mandate.risk_profile != body.risk_profile
                or current_pool.approval_mode != approval_mode
                or current_pool.max_concurrent_positions_override != concurrency_override
            )
            automation_changed = runtime.enable_auto_trading != body.enabled
            if not pool_changed and not automation_changed:
                raise StrategyControlError(
                    "automation change must alter enabled state, capital limit, capital mode, mandate, "
                    "approval mode, or concurrency override"
                )
            if pool_changed:
                configure_paper_pool(
                    conn,
                    enabled=body.enabled,
                    capital_limit=body.capital_limit,
                    capital_mode=body.capital_mode,
                    risk_profile=body.risk_profile,
                    approval_mode=approval_mode,
                    max_concurrent_positions_override=concurrency_override,
                    changed_by=session.username,
                    reason=body.reason,
                )
            if automation_changed:
                update_runtime_config(
                    conn,
                    updated_by=session.username,
                    reason=body.reason,
                    enable_auto_trading=body.enabled,
                )
    except (StrategyControlError, RuntimeConfigCorrupt, RuntimeConfigNoOp) as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return get_strategy_overview(conn).paper_pool


class EngineBookRiskRecentResponse(BaseModel):
    session_date: date
    measured_at: datetime
    capital_usd: Decimal
    gross_usd: Decimal
    hist_vol_pct: Decimal | None
    ewma_vol_pct: Decimal | None
    beta: Decimal | None
    stress_2008_pct: Decimal
    stress_2020_pct: Decimal
    stress_2022_pct: Decimal
    stale_count: int
    history_status: str
    flagged: list[str]


class EngineBookRiskLatestResponse(BaseModel):
    session_date: date
    measured_at: datetime
    pool_event_id: int
    capital_usd: Decimal
    gross_usd: Decimal
    net_usd: Decimal
    position_count: int
    instrument_count: int
    open_trade_count: int
    cost_marked_count: int
    stale_count: int
    largest_share_pct: Decimal | None
    top5_share_pct: Decimal | None
    hhi: Decimal | None
    hist_vol_pct: Decimal | None
    ewma_vol_pct: Decimal | None
    beta: Decimal | None
    vol_n_obs: int
    beta_n_obs: int
    sample_first: date | None
    sample_last: date | None
    history_status: str
    beta_defaulted_count: int
    beta_defaulted_weight_pct: Decimal
    stress_2008_pct: Decimal
    stress_2020_pct: Decimal
    stress_2022_pct: Decimal
    checks: dict[str, dict[str, Any]]
    positions: list[dict[str, Any]]


class EngineBookRiskResponse(BaseModel):
    policy_version: str
    job: JobFireResponse
    latest: EngineBookRiskLatestResponse | None
    recent: list[EngineBookRiskRecentResponse]


@router.get("/engine-book-risk", response_model=EngineBookRiskResponse, status_code=status.HTTP_200_OK)
def read_engine_book_risk(
    conn: psycopg.Connection[object] = Depends(get_conn),
) -> EngineBookRiskResponse:
    """The engine book's stored daily risk snapshots (#3543). Measurement only: it grants and refuses nothing.

    No snapshot yet is a 200 with ``latest = null``; the job's last fire carries any refusal reason
    (``benchmark_not_ready`` / ``book_shape_unsupported`` / ``pot_exhausted`` / ``no_pool``).
    """
    return EngineBookRiskResponse.model_validate(load_engine_book_risk_status(conn), from_attributes=True)


@router.get("/core-mandate", response_model=CoreMandateResponse, status_code=status.HTTP_200_OK)
def read_core_mandate(
    conn: psycopg.Connection[object] = Depends(get_conn),
) -> CoreMandateResponse:
    """The current core/cash mandate revision, or ``configured=false``.

    ⚠ Absence is a 200, not a 404. "No mandate has ever been configured" is a
    legitimate steady state of this system — it is where every install starts,
    and it is where the tree stood until this endpoint existed — so a reader must
    be able to distinguish it from a broken lookup. A 404 conflates the two.
    """
    return _core_mandate_response(load_core_mandate(conn))


@router.get("/core-sleeve", response_model=CoreSleeveResponse, status_code=status.HTTP_200_OK)
def read_core_sleeve(
    conn: psycopg.Connection[object] = Depends(get_conn),
) -> CoreSleeveResponse:
    """Canonical operator state for the deterministic fallback sleeve."""
    selection = load_core_selection(conn)
    mandate = load_core_mandate(conn)
    resume_authority = load_core_resume_authority(conn)
    blockers: list[CoreSleeveBlockerResponse] = []
    # ⚠ This is "may the operator ask the ENDPOINT to evaluate", NOT "has this page proved
    # headroom" (#3123).  The two were one flag, and the active-commitment branch below --
    # which cannot prove headroom, because the position's committed amount is a broker fact
    # -- therefore withdrew the allocator's only attended affordance in exactly the state it
    # exists to manage.  A readiness flag on a READ endpoint grants no order authority
    # (`_core_pool_activation_ready`'s docstring makes the same point about the pot), and the
    # boundary's named safety net is the execution guard's `sandbox_exceeded` refusal
    # (settled decision 2026-08-22), not a button.
    capital_permits_rebalance = False
    try:
        capital_authority = load_engine_capital_authority(conn)
    except EngineCapitalObservationError as exc:
        capital_authority = None
        blockers.append(
            CoreSleeveBlockerResponse(
                code="core_capital_authority_incomplete",
                detail=f"The assigned-capital boundary is incomplete: {exc}",
            )
        )
    if capital_authority is None:
        if not any(item.code == "core_capital_authority_incomplete" for item in blockers):
            blockers.append(
                CoreSleeveBlockerResponse(
                    code="core_paper_pool_unconfigured",
                    detail="Assign a paper pot before core execution can be enabled.",
                )
            )
    elif not capital_authority.enabled:
        blockers.append(
            CoreSleeveBlockerResponse(
                code="core_paper_pool_disabled",
                detail="The assigned paper pot is disabled; existing holdings remain owned but no entry is allowed.",
            )
        )
    elif capital_authority.core_active_position_ids:
        # The blocker still reports what this page cannot do.  What changed (#3123) is that
        # it no longer also withdraws the affordance.
        #
        # ⚠⚠ This branch SKIPS the recorded-headroom calculation below, so a state whose
        # recorded commitment already exhausts the bound now reports `can_rebalance=True`
        # with no `core_sandbox_exceeded` blocker.  That is deliberate: the recorded figure
        # omits the active position's committed amount, so it was never the authority here.
        # `execute_core_rebalance` recomputes `within_bound` from the exact snapshot and
        # refuses `sandbox_exceeded` before any order authority exists.
        #
        # ⚠ The detail deliberately carries no "rebalance to evaluate" instruction: this
        # blocker is emitted independently of mandate, selection, environment and resume
        # state, so an instruction here would be wrong in several combinations.
        capital_permits_rebalance = True
        blockers.append(
            CoreSleeveBlockerResponse(
                code="core_live_snapshot_required",
                detail=(
                    "Active core commitment needs an exact broker snapshot; "
                    "the read-only page cannot advertise rebalance headroom."
                ),
            )
        )
    else:
        recorded_commitment = capital_authority.alpha_committed + capital_authority.core_pending_committed
        recorded_headroom = sandbox_headroom(
            capital_limit=capital_authority.capital_limit,
            capital_mode=capital_authority.capital_mode,
            realised_delta=capital_authority.realised_delta,
            committed=recorded_commitment,
        )
        capital_permits_rebalance = recorded_headroom.within_bound and recorded_headroom.remaining > 0
        if not capital_permits_rebalance:
            blockers.append(
                CoreSleeveBlockerResponse(
                    code="core_sandbox_exceeded",
                    detail="The assigned paper pot has no deployable core headroom; no new core entry is allowed.",
                )
            )
    if not selection.ready:
        # ⚠ `cash` is checked FIRST, before missing coverage (Codex checkpoint 2). A cash
        # verdict deliberately SURVIVES a missing candidate row -- the study already
        # answered "no sleeve", so nothing about the answer depends on the row any more --
        # and letting `core_candidates_missing` win told the operator a completed study
        # "cannot collect evidence". Coverage is still reported, as an additional fact.
        if selection.state == "cash":
            # Not "failed the cost bar": `verify_2833_core_selection.py` also refuses on
            # `incomplete_population`, `spread_unmeasured`, `fx_unmodelled` and
            # `not_proved_real_long_x1`, so a candidate can be cheap and still fail.
            # ⚠ This blocks new core ENTRY only. Recovery of a pending order does not key
            # on selection readiness, so `execution_action="resume"` stays reachable.
            blockers.append(
                CoreSleeveBlockerResponse(
                    code="core_verdict_cash",
                    detail=(
                        "#2833's reviewed verdict is cash: no candidate passed every declared rule, so no "
                        "core sleeve is adopted. Recovery of an already-submitted order is unaffected."
                    ),
                )
            )
            if selection.missing_candidate_ids:
                blockers.append(
                    CoreSleeveBlockerResponse(
                        code="core_candidates_missing",
                        detail=(
                            "Candidate instrument ids are missing, so coverage cannot be described: "
                            + ", ".join(str(value) for value in selection.missing_candidate_ids)
                            + ". This does not change the recorded verdict."
                        ),
                    )
                )
        elif selection.configuration_error is not None:
            blockers.append(
                CoreSleeveBlockerResponse(
                    code="core_selection_invalid",
                    detail=selection.configuration_error,
                )
            )
        elif selection.missing_candidate_ids:
            blockers.append(
                CoreSleeveBlockerResponse(
                    code="core_candidates_missing",
                    detail=(
                        "#2833 cannot collect evidence because candidate instrument ids are missing: "
                        + ", ".join(str(value) for value in selection.missing_candidate_ids)
                        + "."
                    ),
                )
            )
        elif selection.state == "awaiting_verdict":
            blockers.append(
                CoreSleeveBlockerResponse(
                    code="core_verdict_untranscribed",
                    detail=(
                        f"#2833's five-date window closed at "
                        f"{selection.earliest_possible_verdict_at.isoformat()}. The sealed verifier can be "
                        "opened; no reviewed outcome has been recorded yet."
                    ),
                )
            )
        else:
            blockers.append(
                CoreSleeveBlockerResponse(
                    code="core_evidence_collecting",
                    detail=(
                        f"#2833 has observations on {selection.observed_trading_days} of "
                        f"{selection.required_trading_days} required common dates. The sealed verifier checks "
                        "the complete populations after the fifth date closes; cash remains the fallback."
                    ),
                )
            )
    if mandate is None:
        blockers.append(
            CoreSleeveBlockerResponse(
                code="core_mandate_unconfigured",
                detail="No core/cash mandate has been configured.",
            )
        )
    elif not mandate.enabled:
        blockers.append(
            CoreSleeveBlockerResponse(
                code="core_mandate_disabled",
                detail="The current core/cash mandate is disabled.",
            )
        )
    elif mandate.policy_version != CORE_MANDATE_POLICY_VERSION:
        blockers.append(
            CoreSleeveBlockerResponse(
                code="core_mandate_policy_unsupported",
                detail="The current core/cash mandate uses a superseded policy; save a reviewed revision.",
            )
        )
    elif selection.ready and mandate.core_instrument_id != selection.selected_instrument_id:
        blockers.append(
            CoreSleeveBlockerResponse(
                code="core_mandate_selection_mismatch",
                detail=(
                    "The enabled mandate names a different instrument from the reviewed core selection; "
                    "save a reviewed mandate revision before rebalancing."
                ),
            )
        )
    if settings.etoro_env != "demo":
        blockers.append(
            CoreSleeveBlockerResponse(
                code="core_demo_required",
                detail="Core sleeve execution is available only while the broker environment is demo.",
            )
        )
    if resume_authority is not None:
        if core_authority_is_stranded(conn, order_id=resume_authority.order_id):
            # The generic wording below promises that resuming resolves the order.
            # For this shape it provably cannot, and would say so forever: a lookup
            # has already missed and `_apply_detail` is reached only from a
            # SUCCESSFUL lookup. Resume is still offered -- a late-appearing order
            # would be found -- but the operator must not be told resolution is
            # forthcoming.
            #
            # ⚠ #2962 put the core arm into `reconcile_backlog`, so this row IS now
            # re-checked unattended every cycle under the #2948 cooldown. That
            # changes who repeats the lookup and NOT whether a repeated miss can
            # resolve it, which is why the sentence below moved rather than went.
            blockers.append(
                CoreSleeveBlockerResponse(
                    code="core_order_unresolved_lookup_missed",
                    detail=(
                        f"Order {resume_authority.order_id} was never recorded as accepted and a broker "
                        "lookup has already returned no such order. The scheduled reconciler re-checks it "
                        "and will resolve it if it appears, as will resuming, but a repeated miss cannot "
                        "resolve it and no terminalisation surface exists yet (#2961). A miss is not proof "
                        "the broker never received it, so resubmission stays refused and no new core "
                        "rebalance can be created until this is settled."
                    ),
                )
            )
        else:
            blockers.append(
                CoreSleeveBlockerResponse(
                    code="core_order_unresolved",
                    detail=(
                        f"Order {resume_authority.order_id} is unresolved; the next attended action resumes or "
                        "reconciles that exact order and cannot create a new rebalance."
                    ),
                )
            )
    core_pool_ready = _core_pool_activation_ready(
        selection=selection,
        mandate=mandate,
        environment=settings.etoro_env,
    )
    base_ready = core_pool_ready and capital_permits_rebalance
    can_rebalance = base_ready and resume_authority is None
    # ⚠⚠ #3222 residual 1, ANSWERED: this deliberately does NOT consult the
    # backend's trading refusals (`automatic trading disabled`, and the two
    # fail-closed unknowns `runtime configuration unavailable` /
    # `kill switch state unavailable`), nor the kill switch itself. Gating it on
    # them would WEDGE an unresolved order at exactly the moment resolving it
    # matters most, and it would contradict what the engine already does
    # unattended. The evidence, all in-repo:
    #
    #   * `strategy_core_executor.resume_core_submission` --- "Reconcile one
    #     committed authority WITHOUT EVER RETRYING ITS MUTATION". It reaches
    #     `_reconcile_core_authority` -> `reconcile_strategy_order`, a broker
    #     LOOKUP. It cannot submit, so it cannot create exposure, so there is
    #     nothing for a trading refusal to refuse.
    #   * `strategy_paper_runtime.run_strategy_paper_cycle` calls
    #     `reconcile_backlog` as its FIRST statement --- before
    #     `refresh_strategy_health`, before any block is read. Reconciliation is
    #     already unconditional every five minutes (#2962 put the core arm in it).
    #   * `strategy_paper_executor._execute_signal` reconciles an uncertain
    #     submission BEFORE it reads `enable_auto_trading` or `kill_switch`; those
    #     two gate the ENTRY path only.
    #
    # So the honest reading of the header saying "Not trading" beside a live
    # settle button is that both are TRUE and they are about different things.
    # That is a naming problem, fixed in the UI (#3222 round 2: the affordance
    # says "Settle", matching the "Settling a core order" headline), not a gate
    # to add here. ⚠ If a future change ever makes resume able to SUBMIT, this
    # comment stops being true and the refusals have to be consulted.
    can_resume = settings.etoro_env == "demo" and resume_authority is not None
    execution_action: Literal["blocked", "rebalance", "resume"] = (
        "resume" if can_resume else "rebalance" if can_rebalance else "blocked"
    )
    return CoreSleeveResponse(
        state=selection.state,
        declared_outcome=selection.declared_outcome,
        selected_instrument_id=selection.selected_instrument_id,
        selected_symbol=selection.selected_symbol,
        evidence_ref=selection.evidence_ref,
        required_trading_days=selection.required_trading_days,
        observed_trading_days=selection.observed_trading_days,
        earliest_possible_verdict_at=selection.earliest_possible_verdict_at,
        max_cost_bps=selection.max_cost_bps,
        candidates=[
            CoreCandidateCoverageResponse(
                instrument_id=candidate.instrument_id,
                symbol=candidate.symbol,
                observed_trading_days=candidate.observed_trading_days,
                first_observed_date=candidate.first_observed_date,
                last_observed_date=candidate.last_observed_date,
            )
            for candidate in selection.candidates
        ],
        mandate=_core_mandate_response(mandate),
        can_configure=selection.ready,
        can_enable_pool=core_pool_ready,
        can_rebalance=can_rebalance,
        can_resume=can_resume,
        pending_order_id=None if resume_authority is None else resume_authority.order_id,
        execution_action=execution_action,
        blockers=blockers,
        environment=cast(Literal["demo", "real"], settings.etoro_env),
    )


def _core_rebalance_response(result: CoreExecutionResult) -> CoreRebalanceResponse:
    return CoreRebalanceResponse(
        state=result.state,
        reason_code=result.reason_code,
        intent_id=result.intent_id,
        trade_id=result.trade_id,
        order_id=result.order_id,
        amount=result.amount,
        submission_policy_version=result.submission_policy_version,
        preflight_policy_version=result.preflight_policy_version,
        broker_preflight_policy_version=result.broker_preflight_policy_version,
    )


@router.post(
    "/core-sleeve/rebalance",
    response_model=CoreRebalanceResponse,
    status_code=status.HTTP_200_OK,
)
def rebalance_core_sleeve(
    request: Request,
    session: SessionRow = Depends(require_session),
    conn: psycopg.Connection[object] = Depends(get_conn),
) -> CoreRebalanceResponse:
    """Run one operator-attended, demo-only core rebalance evaluation."""
    if settings.etoro_env != "demo":
        raise HTTPException(status_code=409, detail="Core sleeve execution is available only for the demo account.")
    audit_pool = getattr(request.app.state, "audit_pool", None)
    resume_authority = load_core_resume_authority(conn)
    try:
        with conn.transaction():
            if not ensure_broker_key_loaded(conn):
                raise CredentialCryptoConfigError("broker credential key is unavailable")
            api_key = load_credential_with_id_for_provider_use(
                conn,
                operator_id=session.operator_id,
                provider="etoro",
                label="api_key",
                environment="demo",
                caller="strategy_core_rebalance",
                audit_pool=audit_pool,
            )
            user_key = load_credential_with_id_for_provider_use(
                conn,
                operator_id=session.operator_id,
                provider="etoro",
                label="user_key",
                environment="demo",
                caller="strategy_core_rebalance",
                audit_pool=audit_pool,
            )
            if resume_authority is not None and (
                api_key.id,
                user_key.id,
            ) != (
                resume_authority.api_key_credential_id,
                resume_authority.user_key_credential_id,
            ):
                raise StrategyCoreExecutionError(
                    "the unresolved core order belongs to credentials that are no longer live; "
                    "reconciliation against a different account is refused"
                )
    except CredentialNotFound as exc:
        raise HTTPException(status_code=503, detail="Demo broker credentials are not configured.") from exc
    except StrategyCoreExecutionError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except (CredentialDecryptError, CredentialCryptoConfigError, MasterKeyError) as exc:
        logger.error("core rebalance: credential loading failed", exc_info=True)
        raise HTTPException(status_code=503, detail="Demo broker credentials could not be loaded.") from exc

    try:
        with EtoroBrokerProvider(api_key=api_key.plaintext, user_key=user_key.plaintext, env="demo") as broker:
            if resume_authority is not None:
                result = resume_core_submission(conn, broker=broker, authority=resume_authority)
            else:
                result = execute_core_rebalance(
                    conn,
                    broker=broker,
                    operator_id=session.operator_id,
                    api_key_credential_id=api_key.id,
                    user_key_credential_id=user_key.id,
                    recorded_by=session.username,
                )
    except StrategyReconciliationBusy as exc:
        # #2964 item 2. Contention is retryable, not a server fault: another
        # reconciler holds this order right now. Without this arm it would have
        # surfaced as a 500, because StrategyReconciliationBusy is not a
        # StrategyCoreExecutionError.
        #
        # ⚠ #2962 made this reachable in ordinary operation rather than only under
        # two attended clicks: the scheduled backlog now covers the core arm, so
        # the other holder is usually `strategy_paper_cycle`. `str(exc)` alone
        # ("order 42 is already being reconciled") is true and tells an operator
        # neither who holds it nor that retrying is the right move, so the detail
        # is worded here rather than in the exception the batch also logs.
        #
        # ⚠ The exception text is KEPT rather than replaced (review nitpick, round
        # 1): it carries the order id, and a UI message and a triage identifier are
        # not alternatives. The id is read off the exception and not off
        # `resume_authority`, which is None on the fresh-submission path.
        logger.info("core rebalance: order held by another reconciler (%s)", exc)
        raise HTTPException(
            status_code=409,
            detail=(
                "This core order is being checked with the broker right now, normally by the "
                "scheduled strategy cycle. Nothing is wrong and nothing was lost — try again "
                f"in a moment. ({exc})"
            ),
        ) from exc
    except (CoreEligibilityError, CoreSelectionError, StrategyCoreExecutionError, BrokerRefusedBeforeIo) as exc:
        # BrokerRefusedBeforeIo: a checkout guard (#2645, #3614) refused before any request left; its
        # message names the fix, so it is a 409 like the other refusals here, not a 500.
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return _core_rebalance_response(result)


@router.put("/core-mandate", response_model=CoreMandateResponse, status_code=status.HTTP_200_OK)
def update_core_mandate(
    body: CoreMandateUpdateRequest,
    session: SessionRow = Depends(require_session),
    conn: psycopg.Connection[object] = Depends(get_conn),
) -> CoreMandateResponse:
    """Append one operator-authenticated core/cash mandate revision.

    This is the operator-authenticated entry condition for the attended core
    executor. Saving a mandate submits no order: execution separately re-proves
    the selected instrument, eligibility, capital ownership and every preflight
    and submission guard.

    ⚠ ``require_session``, not the router's ``require_session_or_service_token``.
    A mandate revision is an operator authorisation and is recorded with a named
    ``changed_by``; a service token has no operator identity to attribute it to,
    and ``configure_core_mandate`` needs a real ``operator_id`` to select the
    right eligibility proof.

    Both refusal families are 409 rather than 400: the request may be perfectly
    well formed and still be refused because the eligibility proof is stale, was
    observed under swapped credentials, or because nothing material changed.
    Those are states of the system, not faults in the payload.
    """
    # ⚠ NORMALISED BEFORE THE TRANSACTION, AND CAUGHT SEPARATELY (Codex ckpt-2).
    # `normalise_provider` / `normalise_environment` raise
    # `CredentialValidationError` on an unrecognised value, which is a 400 — a
    # malformed selector — and NOT one of the 409s below. Folding it into that
    # clause would report "the mandate was refused" for a typo in the account
    # name, and leaving it uncaught returned a 500 for ordinary bad input.
    # Hoisting it out of the transaction also keeps a pure-validation failure
    # from opening and rolling back a transaction for nothing.
    try:
        provider = normalise_provider(body.provider)
        environment = normalise_environment(body.environment)
    except CredentialValidationError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    try:
        with conn.transaction():
            mandate = configure_core_mandate(
                conn,
                enabled=body.enabled,
                core_instrument_id=body.core_instrument_id,
                core_target_pct=body.core_target_pct,
                liquidity_reserve_pct=body.liquidity_reserve_pct,
                rebalance_band_pct=body.rebalance_band_pct,
                min_rebalance_amount=body.min_rebalance_amount,
                changed_by=session.username,
                reason=body.reason,
                operator_id=session.operator_id,
                provider=provider,
                environment=environment,
            )
    except (CoreMandateError, CoreEligibilityError, CoreSelectionError) as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return _core_mandate_response(mandate)


@router.post(
    "/{strategy_id}/paper-setup",
    response_model=StrategyInitialPaperSetupResponse,
    status_code=status.HTTP_201_CREATED,
)
def create_strategy_paper_setup(
    strategy_id: str,
    body: StrategyInitialPaperSetupRequest,
    session: SessionRow = Depends(require_session),
    conn: psycopg.Connection[object] = Depends(get_conn),
) -> StrategyInitialPaperSetupResponse:
    """Create the first disabled paper deployment and its explicit risk policy.

    #2859 — recovered from ``feature/2770-operator-promotion``, which the 08-21
    rebuild lost. Without it the paper lane is unreachable, and not merely
    awkward: ``configure_execution_policy`` holds the only INSERT into
    ``strategy_execution_policies``, its sole caller ``PUT /{id}/sizing`` first
    SELECTs the policy it is about to revise, and ``PUT /{id}/allocation``
    refuses unless ``allocation_ready``, which is ``not allocation_refusals`` and
    so is false while ``execution_policy_missing`` is one of them. Each route
    requires the other's output. This is the only way in.

    ⚠⚠ Setup is NOT an enable, and the ``enabled=False`` is the load-bearing
    part rather than a conservative default. Enabling paper automation is
    ``PUT /strategies/paper-pool``, which carries the demo-environment and
    live-trading exclusivity guards added in #2859's first half — both taken
    under ``PAPER_ALLOCATOR_ADVISORY_LOCK``. A setup route that could enable
    would be a second door into the same authority with none of those checks on
    it, which is exactly the "one-sided guard is decorative" shape that half
    already had to fix once.

    ⚠ The pool-ceiling comparison below is an EARLY refusal, not the
    authoritative one. ``strategy_paper_executor`` reads ``pool.capital_limit``
    as the hard cap at execution time and that stays the enforcement; refusing
    here only means an operator finds out at setup instead of at the first
    fired signal. The same caveat applies to the whole pre-flight: the control
    lock is per strategy-version, so the overview and the pool it reads are not
    frozen against a concurrent ``configure_paper_pool``. Nothing here is the
    last line of defence, and none of it is written as if it were.
    """
    _require_current_strategy_version(strategy_id, body.strategy_version)
    try:
        with conn.transaction():
            # Lock first, then read — the other order decides against a stage a
            # concurrent request may already have moved, the same ordering
            # `advance_strategy` documents.
            lock_strategy_control(conn, strategy_id, body.strategy_version)
            if current_stage(conn, strategy_id, body.strategy_version) != "paper_enabled":
                raise StrategyControlError("strategy must be paper-approved before initial setup")
            overview = get_strategy_overview(conn)
            strategy = next((item for item in overview.strategies if item.strategy_id == strategy_id), None)
            if strategy is None:
                raise StrategyControlError("strategy overview changed; refresh required")
            if strategy.allocation.policy_configured:
                raise StrategyControlError("paper execution policy is already configured")
            # ⚠⚠ FIRST setup, asserted rather than assumed. `configure_deployment`
            # UPSERTs on (strategy_id, strategy_version, mode), so without this an
            # existing deployment that happens to have no policy would be silently
            # revised here — taking `body.capital_limit` with it. That is a bypass,
            # not a cosmetic one: `PUT /{id}/allocation` requires `allocation_ready`
            # (no refusals at all) to move a ceiling, whereas this route deliberately
            # tolerates `execution_policy_missing`. A strategy in exactly that state
            # could therefore have its capital ceiling RAISED through the setup door
            # with the allocation gate never consulted. Refusing keeps the route's
            # name true and leaves ceiling changes to the route that gates them.
            if strategy.allocation.deployment_id is not None:
                raise StrategyControlError(
                    "a paper deployment already exists; revise it via the allocation and sizing routes"
                )
            # `execution_policy_missing` is the refusal this route exists to
            # clear, so it is the one code that must not block it. Every other
            # refusal is a real prerequisite and still applies.
            blocking = [code for code in strategy.allocation_refusals if code != "execution_policy_missing"]
            if blocking:
                raise StrategyControlError(f"paper setup prerequisites failed: {', '.join(blocking)}")
            pool = load_paper_pool(conn)
            if pool.capital_limit <= 0:
                raise StrategyControlError("paper pool capital limit must be configured first")
            if body.capital_limit > pool.capital_limit:
                raise StrategyControlError("strategy capital limit cannot exceed the paper pool limit")
            deployment = configure_deployment(
                conn,
                strategy_id=strategy_id,
                strategy_version=body.strategy_version,
                mode="paper",
                capital_limit=body.capital_limit,
                enabled=False,
                changed_by=session.username,
                reason=body.reason,
            )
            policy = configure_execution_policy(
                conn,
                deployment_id=deployment.deployment_id,
                ticket_sizing_mode=body.ticket_sizing_mode,
                ticket_fraction=(body.ticket_value / Decimal("100") if body.ticket_sizing_mode == "percent" else None),
                fixed_ticket_amount=(body.ticket_value if body.ticket_sizing_mode == "fixed" else None),
                max_ticket_amount=body.max_ticket_amount,
                stop_loss_pct=body.stop_loss_pct,
                take_profit_pct=body.take_profit_pct,
                max_quote_age_seconds=body.max_quote_age_seconds,
                max_scan_age_seconds=body.max_scan_age_seconds,
                max_halt_feed_age_seconds=body.max_halt_feed_age_seconds,
                max_cost_age_seconds=body.max_cost_age_seconds,
                max_reconciliation_age_seconds=body.max_reconciliation_age_seconds,
                max_instrument_exposure_pct=body.max_instrument_exposure_pct,
                max_portfolio_exposure_pct=body.max_portfolio_exposure_pct,
                max_drawdown_pct=body.max_drawdown_pct,
                min_net_expectancy_pct=body.min_net_expectancy_pct,
                cost_stress_multiplier=body.cost_stress_multiplier,
                changed_by=session.username,
                reason=body.reason,
            )
    except StrategyControlError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return StrategyInitialPaperSetupResponse(
        strategy_id=strategy_id,
        strategy_version=body.strategy_version,
        deployment_id=deployment.deployment_id,
        deployment_revision=deployment.revision,
        policy_revision=policy.revision,
        capital_limit=deployment.capital_limit,
        enabled=False,
    )


@router.put(
    "/{strategy_id}/allocation",
    response_model=AllocationUpdateResponse,
    status_code=status.HTTP_200_OK,
)
def update_strategy_allocation(
    strategy_id: str,
    body: AllocationUpdateRequest,
    session: SessionRow = Depends(require_session),
    conn: psycopg.Connection[object] = Depends(get_conn),
) -> AllocationUpdateResponse:
    """Apply one operator-authenticated paper capital ceiling revision.

    Evidence-invalid strategies may only move toward safety by disabling and
    not increasing their existing ceiling.  The service appends the immutable
    deployment event in the same transaction as the current-state update.
    """
    current_version = _current_versions().get(strategy_id)
    if current_version is None:
        raise HTTPException(status_code=404, detail="strategy not found")
    if body.strategy_version != current_version:
        raise HTTPException(status_code=409, detail="strategy version changed; refresh required")

    try:
        with conn.transaction():
            lock_strategy_control(conn, strategy_id, current_version)
            overview = get_strategy_overview(conn)
            row = next(item for item in overview.strategies if item.strategy_id == strategy_id)
            risk_reducing = row.allocation.deployment_id is not None and is_risk_reducing_deployment_change(
                current_capital_limit=row.allocation.capital_limit,
                current_enabled=row.allocation.enabled,
                current_currency=row.allocation.currency,
                capital_limit=body.capital_limit,
                enabled=body.enabled,
                currency=row.allocation.currency,
            )
            if not row.allocation_ready and not risk_reducing:
                raise HTTPException(
                    status_code=409,
                    detail={
                        "reason": "allocation_unavailable",
                        "refusals": row.allocation_refusals,
                    },
                )
            deployment = configure_deployment(
                conn,
                strategy_id=strategy_id,
                strategy_version=current_version,
                mode="paper",
                capital_limit=body.capital_limit,
                enabled=body.enabled,
                changed_by=session.username,
                reason=body.reason,
                currency=row.allocation.currency,
            )
    except StrategyControlError as exc:
        raise HTTPException(status_code=409, detail="allocation update refused") from exc
    return AllocationUpdateResponse(
        strategy_id=strategy_id,
        strategy_version=current_version,
        deployment_id=deployment.deployment_id,
        capital_limit=deployment.capital_limit,
        # The persisted, normalised value -- not the pre-call `row.allocation.currency`,
        # which could disagree with the row configure_deployment actually wrote.
        currency=deployment.currency,
        enabled=deployment.enabled,
        revision=deployment.revision,
    )


@router.put(
    "/{strategy_id}/sizing",
    response_model=StrategySizingUpdateResponse,
)
def update_strategy_sizing(
    strategy_id: str,
    body: StrategySizingUpdateRequest,
    session: SessionRow = Depends(require_session),
    conn: psycopg.Connection[object] = Depends(get_conn),
) -> StrategySizingUpdateResponse:
    """Revise only an existing policy's per-signal sizing semantics."""
    _require_current_strategy_version(strategy_id, body.strategy_version)
    overview = get_strategy_overview(conn)
    strategy = next((item for item in overview.strategies if item.strategy_id == strategy_id), None)
    if strategy is None:
        conn.rollback()
        raise HTTPException(status_code=409, detail="strategy overview changed; refresh required")
    if not strategy.allocation_ready:
        conn.rollback()
        raise HTTPException(
            status_code=409,
            detail="sizing cannot be revised while strategy evidence or controls are invalid",
        )
    # End the read-only overview transaction before taking the control lock so
    # the lock is held only for the one policy row revision below.
    conn.rollback()
    try:
        with conn.transaction():
            lock_strategy_control(conn, strategy_id, body.strategy_version)
            if current_stage(conn, strategy_id, body.strategy_version) not in {"paper_enabled", "live_enabled"}:
                raise StrategyControlError("strategy is no longer approved for sizing")
            with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
                cur.execute(
                    """
                    SELECT p.*
                    FROM strategy_deployments d
                    JOIN strategy_execution_policies p USING (deployment_id)
                    WHERE d.strategy_id=%s AND d.strategy_version=%s AND d.mode='paper'
                    FOR UPDATE OF d,p
                    """,
                    (strategy_id, body.strategy_version),
                )
                current = cur.fetchone()
            if current is None:
                raise StrategyControlError("paper execution policy is unavailable")
            deployment_id = int(current["deployment_id"])
            policy = configure_execution_policy(
                conn,
                deployment_id=deployment_id,
                ticket_sizing_mode=body.ticket_sizing_mode,
                ticket_fraction=(body.ticket_value / Decimal("100") if body.ticket_sizing_mode == "percent" else None),
                fixed_ticket_amount=(body.ticket_value if body.ticket_sizing_mode == "fixed" else None),
                max_ticket_amount=body.max_ticket_amount,
                stop_loss_pct=Decimal(str(current["stop_loss_pct"])),
                take_profit_pct=Decimal(str(current["take_profit_pct"])),
                max_quote_age_seconds=int(current["max_quote_age_seconds"]),
                max_scan_age_seconds=int(current["max_scan_age_seconds"]),
                max_halt_feed_age_seconds=int(current["max_halt_feed_age_seconds"]),
                max_cost_age_seconds=int(current["max_cost_age_seconds"]),
                max_reconciliation_age_seconds=int(current["max_reconciliation_age_seconds"]),
                max_instrument_exposure_pct=Decimal(str(current["max_instrument_exposure_pct"])),
                max_portfolio_exposure_pct=Decimal(str(current["max_portfolio_exposure_pct"])),
                max_drawdown_pct=Decimal(str(current["max_drawdown_pct"])),
                min_net_expectancy_pct=Decimal(str(current["min_net_expectancy_pct"])),
                cost_stress_multiplier=Decimal(str(current["cost_stress_multiplier"])),
                changed_by=session.username,
                reason=body.reason,
            )
    except StrategyControlError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return StrategySizingUpdateResponse(
        strategy_id=strategy_id,
        strategy_version=body.strategy_version,
        deployment_id=deployment_id,
        revision=policy.revision,
        ticket_sizing_mode=body.ticket_sizing_mode,
        ticket_value=body.ticket_value,
        max_ticket_amount=body.max_ticket_amount,
    )


def _require_current_strategy_version(strategy_id: str, strategy_version: str) -> None:
    current_version = _current_versions().get(strategy_id)
    if current_version is None:
        raise HTTPException(status_code=404, detail="strategy not found")
    if strategy_version != current_version:
        raise HTTPException(status_code=409, detail="strategy version changed; refresh required")


@router.get("/{strategy_id}/live-gate", response_model=LiveGateResponse)
def get_live_gate(
    strategy_id: str,
    requested_capital: Decimal = Query(default=Decimal("0"), ge=0),
    conn: psycopg.Connection[object] = Depends(get_conn),
) -> LiveGateResponse:
    version = _current_versions().get(strategy_id)
    if version is None:
        raise HTTPException(status_code=404, detail="strategy not found")
    report = assess_live_gate(
        conn,
        strategy_id=strategy_id,
        strategy_version=version,
        requested_capital=requested_capital,
    )
    return _live_gate_view(report)


@router.post("/{strategy_id}/live-gate/policy", response_model=LiveGatePolicyView, status_code=201)
def create_live_gate_policy(
    strategy_id: str,
    body: LiveGatePolicyRequest,
    session: SessionRow = Depends(require_session),
    conn: psycopg.Connection[object] = Depends(get_conn),
) -> LiveGatePolicyView:
    _require_current_strategy_version(strategy_id, body.strategy_version)
    try:
        with conn.transaction():
            policy = register_live_gate_policy(
                conn,
                strategy_id=strategy_id,
                strategy_version=body.strategy_version,
                min_forward_resolved_signals=body.min_forward_resolved_signals,
                min_forward_days=body.min_forward_days,
                min_paper_closed_trades=body.min_paper_closed_trades,
                min_paper_days=body.min_paper_days,
                max_reconciliation_age_seconds=body.max_reconciliation_age_seconds,
                min_shadow_alpha_pct=body.min_shadow_alpha_pct,
                max_cost_drift_pct=body.max_cost_drift_pct,
                max_average_slippage_pct=body.max_average_slippage_pct,
                max_drawdown_pct=body.max_drawdown_pct,
                max_scan_age_seconds=body.max_scan_age_seconds,
                max_quote_age_seconds=body.max_quote_age_seconds,
                max_broker_health_age_seconds=body.max_broker_health_age_seconds,
                max_live_capital=body.max_live_capital,
                registered_by=session.username,
                reason=body.reason,
            )
    except StrategyControlError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return LiveGatePolicyView(**policy.__dict__)


@router.post("/{strategy_id}/live-gate/drills/{drill_kind}", response_model=KillDrillResponse)
def execute_live_kill_drill(
    strategy_id: str,
    drill_kind: Literal["quote_lag", "scan_lag", "broker_outage", "reconciliation_backlog", "drawdown"],
    body: KillDrillRequest,
    session: SessionRow = Depends(require_session),
    conn: psycopg.Connection[object] = Depends(get_conn),
) -> KillDrillResponse:
    _require_current_strategy_version(strategy_id, body.strategy_version)
    # The drill commits a synthetic block so concurrent workers can observe it.
    # End any dependency/read transaction before handing it the connection.
    if conn.info.transaction_status != TransactionStatus.IDLE:
        conn.rollback()
    try:
        event_id = run_kill_drill(
            conn,
            strategy_id=strategy_id,
            strategy_version=body.strategy_version,
            drill_kind=drill_kind,
            run_by=session.username,
            reason=body.reason,
        )
    except StrategyControlError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    event = cast(
        tuple[bool] | None,
        conn.execute(
            "SELECT passed FROM strategy_kill_drill_events WHERE kill_drill_event_id=%s",
            (event_id,),
        ).fetchone(),
    )
    if event is None:
        raise HTTPException(status_code=500, detail="kill drill audit result unavailable")
    return KillDrillResponse(kill_drill_event_id=event_id, drill_kind=drill_kind, passed=bool(event[0]))


@router.post("/{strategy_id}/live-promotion-attempt", response_model=LivePromotionAttemptResponse)
def attempt_live_promotion(
    strategy_id: str,
    body: LivePromotionAttemptRequest,
    session: SessionRow = Depends(require_session),
    conn: psycopg.Connection[object] = Depends(get_conn),
) -> LivePromotionAttemptResponse:
    """Audit an explicit live request; real execution remains fail-closed."""
    _require_current_strategy_version(strategy_id, body.strategy_version)
    report = assess_live_gate(
        conn,
        strategy_id=strategy_id,
        strategy_version=body.strategy_version,
        requested_capital=body.requested_capital,
    )
    try:
        with conn.transaction():
            assessment_id = record_live_promotion_attempt(
                conn,
                report=report,
                assessed_by=session.username,
                reason=body.reason,
            )
    except StrategyControlError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return LivePromotionAttemptResponse(assessment_id=assessment_id, report=_live_gate_view(report))


@router.post("/{strategy_id}/advance", response_model=StrategyAdvanceResponse)
def advance_strategy_stage(
    strategy_id: str,
    body: StrategyAdvanceRequest,
    session: SessionRow = Depends(require_session),
    conn: psycopg.Connection[object] = Depends(get_conn),
) -> StrategyAdvanceResponse:
    """Advance one strategy by one declared step, on evidence assembled server-side.

    ⚠ ``require_session``, not the router's ``require_session_or_service_token``. A
    promotion is an operator authorisation recorded with a named ``promoted_by``, and
    a service token has no operator identity to attribute one to — the same reasoning
    ``update_core_mandate`` gives.

    ⚠ ``UniqueViolation`` is deliberately NOT caught. Two concurrent submissions
    serialise on the per-version advisory lock ``advance_strategy`` takes, so the
    second reads the advanced stage and refuses with an invalid-transition 409 before
    reaching an INSERT. Catching the violation instead would need constraint-name
    discrimination (``idx_strategy_promotions_one_initial`` and
    ``..._one_successor`` mean different things) and a savepoint to avoid leaving the
    transaction aborted — all to handle a race the lock already excludes. The indexes
    stay the backstop they were designed to be (#2612).

    So two identical submissions give one 200 and one 409. That is duplicate
    PREVENTION, which is what is wanted here; it is not idempotent replay, which would
    need a request key and is not offered.
    """
    if strategy_id not in STRATEGY_MANIFEST:
        raise HTTPException(status_code=404, detail="strategy not found")
    try:
        with conn.transaction():
            outcome = advance_strategy(
                conn,
                strategy_id=strategy_id,
                action=body.action,
                advanced_by=session.username,
                reason=body.reason,
                as_of=datetime.now(UTC),
            )
    except StrategyControlError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return StrategyAdvanceResponse(
        strategy_id=outcome.strategy_id,
        strategy_version=outcome.strategy_version,
        from_stage=outcome.from_stage,
        stage=outcome.stage,
        promotion_id=outcome.promotion.promotion_id,
        evidence_ref=outcome.evidence_ref,
        pinned_result_count=outcome.pinned_result_count,
    )


@router.post("/{strategy_id}/lifecycle", response_model=StrategyLifecycleResponse)
def change_strategy_lifecycle(
    strategy_id: str,
    body: StrategyLifecycleRequest,
    session: SessionRow = Depends(require_session),
    conn: psycopg.Connection[object] = Depends(get_conn),
) -> StrategyLifecycleResponse:
    """Pause new entries or permanently retire an already-paused version."""
    _require_current_strategy_version(strategy_id, body.strategy_version)
    target: Literal["paused", "retired"] = "paused" if body.action == "pause" else "retired"
    try:
        with conn.transaction():
            lock_strategy_control(conn, strategy_id, body.strategy_version)
            stage = current_stage(conn, strategy_id, body.strategy_version)
            if target == "paused" and stage not in {
                "research_candidate",
                "historical_validated",
                "forward_observation",
                "paper_enabled",
                "live_enabled",
            }:
                raise StrategyControlError(f"strategy cannot be paused from stage {stage!r}")
            if target == "retired":
                if stage != "paused":
                    raise StrategyControlError("strategy must be paused before retirement")
                active = conn.execute(
                    """
                    SELECT 1
                    FROM strategy_position_ownership own
                    JOIN strategy_trades t ON t.strategy_trade_id=own.strategy_trade_id
                    JOIN strategy_funding_decisions fd ON fd.funding_decision_id=t.funding_decision_id
                    JOIN strategy_deployments d ON d.deployment_id=fd.deployment_id
                    WHERE d.strategy_id=%s AND d.strategy_version=%s AND own.status='active'
                    LIMIT 1
                    """,
                    (strategy_id, body.strategy_version),
                ).fetchone()
                if active is not None:
                    raise StrategyControlError("owned positions must be closed before retirement")
            deployments = conn.execute(
                """
                SELECT mode,capital_limit,currency,enabled
                FROM strategy_deployments
                WHERE strategy_id=%s AND strategy_version=%s
                ORDER BY mode
                """,
                (strategy_id, body.strategy_version),
            ).fetchall()
            for deployment_row in deployments:
                mode, capital, currency, enabled = cast(tuple[object, object, object, object], deployment_row)
                if enabled:
                    configure_deployment(
                        conn,
                        strategy_id=strategy_id,
                        strategy_version=body.strategy_version,
                        mode=cast(Literal["paper", "live"], mode),
                        capital_limit=Decimal(str(capital)),
                        currency=str(currency),
                        enabled=False,
                        changed_by=session.username,
                        reason=f"{body.action}: {body.reason}",
                    )
            promotion = promote_strategy(
                conn,
                strategy_id=strategy_id,
                strategy_version=body.strategy_version,
                to_stage=target,
                promoted_by=session.username,
                reason=body.reason,
            )
    except StrategyControlError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return StrategyLifecycleResponse(
        strategy_id=strategy_id,
        strategy_version=body.strategy_version,
        stage=target,
        promotion_id=promotion.promotion_id,
    )


class MomentumPeriodScoreResponse(BaseModel):
    formation_month: date
    start: date
    end: date
    universe_source: str | None
    names_priced: int
    names_stale: int
    book_return: float | None
    spy_return: float | None
    control_median: float | None
    control_p05: float | None
    control_p95: float | None
    book_percentile: float | None
    book_total_return: float | None
    spy_total_return: float | None
    control_total_median: float | None
    dividend_days_uncaptured: int | None


class MomentumScorecardResponse(BaseModel):
    periods: list[MomentumPeriodScoreResponse]
    book_cumulative: float | None
    spy_cumulative: float | None
    control_cumulative_median: float | None
    book_cumulative_percentile: float | None
    control_draws: int
    pending: list[date]
    book_total_cumulative: float | None
    spy_total_cumulative: float | None


@router.get("/momentum-book/scorecard", response_model=MomentumScorecardResponse)
def get_momentum_book_scorecard(
    conn: psycopg.Connection[object] = Depends(get_conn),
) -> MomentumScorecardResponse:
    """The momentum book's rule, per formation and chained, against SPY and random 30-name baskets from its own
    universe (#3822). Gross of costs on every side; see ``app.services.momentum_book_scorecard``."""
    try:
        with snapshot_read(conn):
            card = load_momentum_scorecard(cast(psycopg.Connection[Any], conn))
    except BenchmarkInstrumentError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    return MomentumScorecardResponse.model_validate(asdict(card))


__all__ = ["router"]
