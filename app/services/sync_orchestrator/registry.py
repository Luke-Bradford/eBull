"""LAYERS and JOB_TO_LAYERS registries.

Adapter functions are wired in Task 10 (adapters.py); the registry
here declares the DAG structure. is_blocking, dependencies, and
display_name all come from spec §1.1 + §2.4.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import psycopg

from app.services.sync_orchestrator.adapters import (
    refresh_candles,
    refresh_cost_models,
    refresh_fair_value_band,
    refresh_fundamentals,
    refresh_fx_rates,
    refresh_monthly_reports,
    refresh_portfolio_sync,
    refresh_price_quarantine,
    refresh_research_price_quarantine,
    refresh_risk_metrics,
    refresh_scoring_and_recommendations,
    refresh_universe,
    refresh_weekly_reports,
)
from app.services.sync_orchestrator.content_predicates import (
    candles_content_ok,
    fundamentals_content_ok,
    research_price_quarantine_content_ok,
)
from app.services.sync_orchestrator.freshness import (
    candles_is_fresh,
    cost_models_is_fresh,
    fair_value_band_is_fresh,
    fundamentals_is_fresh,
    fx_rates_is_fresh,
    monthly_reports_is_fresh,
    portfolio_sync_is_fresh,
    price_quarantine_is_fresh,
    recommendations_is_fresh,
    research_price_quarantine_is_fresh,
    risk_metrics_is_fresh,
    scoring_is_fresh,
    universe_is_fresh,
    weekly_reports_is_fresh,
)
from app.services.sync_orchestrator.layer_types import (
    DEFAULT_RETRY_POLICY,
    Cadence,
    ContentPredicate,
    RetryPolicy,
    SecretRef,
)
from app.services.sync_orchestrator.types import LayerRefresh


@dataclass(frozen=True)
class DataLayer:
    name: str
    display_name: str
    tier: int
    cadence: Cadence
    # Legacy combined audit-age + content predicate. Retained until chunk 7
    # retires freshness.py; the new state machine (chunk 4) calls
    # `content_predicate` + its own age check separately.
    is_fresh: Callable[[psycopg.Connection[Any]], tuple[bool, str]]
    refresh: LayerRefresh
    dependencies: tuple[str, ...] = ()
    is_blocking: bool = True
    grace_multiplier: float = 1.25
    retry_policy: RetryPolicy = DEFAULT_RETRY_POLICY
    secret_refs: tuple[SecretRef, ...] = ()
    content_predicate: ContentPredicate | None = None
    plain_language_sla: str = ""
    # Credential-health gate (#977 / #974/C). When True, the
    # orchestrator pre-flight gate at executor.py PREREQ_SKIPs this
    # layer when operator credential health != VALID. Layers whose
    # refresh path calls eToro must set this to True; layers that
    # only read DB-resident data leave it False.
    requires_broker_credential: bool = False
    # Layer-initialization gate (#977 / #974/C). Each named dep must
    # have its data table content-initialized (per INIT_CHECKS) before
    # this layer is eligible. Stricter than `dependencies` (per-tick).
    # Used by portfolio_sync to wait until `instruments` is non-empty
    # so writing positions doesn't FK-violate. Codex r2.5/r3.3.
    requires_layer_initialized: tuple[str, ...] = ()


# Content-initialization predicates per layer name. Each is a SQL
# EXISTS query that returns a single boolean column. The orchestrator
# pre-flight gate calls these to decide whether a dependent layer
# tagged ``requires_layer_initialized=("dep_name",)`` is eligible.
#
# Map keys are layer names; the SQL must be plain `SELECT EXISTS(...)`
# returning one row, one column. Tested by
# tests/test_sync_orchestrator_credential_gate.py.
INIT_CHECKS: dict[str, str] = {
    "universe": "SELECT EXISTS (SELECT 1 FROM instruments WHERE is_tradable = true)",
    # risk_metrics declares ``requires_layer_initialized=("candles",)`` — the
    # pre-flight gate raises if a named dep has no INIT_CHECKS entry, so the
    # candles initialization predicate must exist (#591 / Codex ckpt-1 HIGH).
    "candles": "SELECT EXISTS (SELECT 1 FROM price_daily)",
    # fair_value_band declares ``requires_layer_initialized=("candles",
    # "fundamentals")`` — the pre-flight gate raises on a named dep with no
    # INIT_CHECKS entry (#591 / #2009), so the fundamentals initialization
    # predicate must exist. Normalized quarter periods are the strict-TTM source
    # (#2008) the band reads via financial_periods_ttm (#541: the snapshot table is gone).
    "fundamentals": (
        "SELECT EXISTS (SELECT 1 FROM financial_periods "
        "WHERE period_type IN ('Q1', 'Q2', 'Q3', 'Q4') "
        "AND superseded_at IS NULL AND normalization_status = 'normalized')"
    ),
}


MINUTE_LAYER_RETRY = RetryPolicy(max_attempts=5, backoff_seconds=(30, 60, 120, 300, 600))

LAYERS: dict[str, DataLayer] = {
    "universe": DataLayer(
        name="universe",
        display_name="Tradable Universe",
        tier=0,
        cadence=Cadence(interval=timedelta(days=7)),
        is_fresh=universe_is_fresh,
        refresh=refresh_universe,
        dependencies=(),
        requires_broker_credential=True,
        plain_language_sla="Refreshed weekly — eToro instrument list.",
    ),
    "candles": DataLayer(
        name="candles",
        display_name="Daily Price Candles",
        tier=1,
        cadence=Cadence(interval=timedelta(hours=24)),
        is_fresh=candles_is_fresh,
        refresh=refresh_candles,
        dependencies=("universe",),
        requires_broker_credential=True,
        content_predicate=candles_content_ok,
        plain_language_sla="Refreshed every trading day after market close.",
    ),
    "fundamentals": DataLayer(
        name="fundamentals",
        display_name="Fundamentals Snapshot",
        tier=1,
        cadence=Cadence(interval=timedelta(days=90)),
        is_fresh=fundamentals_is_fresh,
        refresh=refresh_fundamentals,
        dependencies=("universe",),
        content_predicate=fundamentals_content_ok,
        plain_language_sla="Refreshed quarterly alongside earnings.",
    ),
    "scoring": DataLayer(
        name="scoring",
        display_name="Ranking Scores",
        tier=3,
        cadence=Cadence(interval=timedelta(hours=24)),
        is_fresh=scoring_is_fresh,
        refresh=refresh_scoring_and_recommendations,
        dependencies=("candles", "fundamentals"),
        plain_language_sla="Refreshed every morning pre-market.",
    ),
    "fair_value_band": DataLayer(
        name="fair_value_band",
        display_name="Fair-Value Bands",
        tier=3,
        cadence=Cadence(interval=timedelta(hours=24)),
        is_fresh=fair_value_band_is_fresh,
        refresh=refresh_fair_value_band,
        dependencies=("candles", "fundamentals"),
        # Stricter than per-tick ``dependencies``: the band reads
        # price_daily (candles) + financial_periods_ttm (fundamentals
        # snapshot) — INIT_CHECKS gate keeps it off a fresh install until
        # both tables have content, so a first-morning run statuses absence
        # (#1632) rather than computing on empty inputs.
        requires_layer_initialized=("candles", "fundamentals"),
        plain_language_sla="Refreshed every morning after fundamentals + candles.",
    ),
    "recommendations": DataLayer(
        name="recommendations",
        display_name="Trade Recommendations",
        tier=3,
        cadence=Cadence(interval=timedelta(hours=24)),
        is_fresh=recommendations_is_fresh,
        refresh=refresh_scoring_and_recommendations,
        dependencies=("scoring",),
        plain_language_sla="Refreshed every morning after scoring.",
    ),
    "portfolio_sync": DataLayer(
        name="portfolio_sync",
        display_name="Portfolio Sync",
        tier=0,
        cadence=Cadence(interval=timedelta(minutes=5)),
        is_fresh=portfolio_sync_is_fresh,
        refresh=refresh_portfolio_sync,
        dependencies=(),
        is_blocking=False,
        requires_broker_credential=True,
        # Wait for `instruments` to have at least one tradable row
        # before writing to `positions`. Without this gate
        # portfolio_sync FK-violates on a fresh install when eToro
        # returns positions for instruments universe hasn't ingested
        # yet (Codex r1.7 / r2.5).
        requires_layer_initialized=("universe",),
        retry_policy=MINUTE_LAYER_RETRY,
        plain_language_sla="Synced every 5 minutes against eToro.",
    ),
    "fx_rates": DataLayer(
        name="fx_rates",
        display_name="FX Rates",
        tier=0,
        cadence=Cadence(interval=timedelta(minutes=5)),
        is_fresh=fx_rates_is_fresh,
        refresh=refresh_fx_rates,
        dependencies=(),
        is_blocking=False,
        # FX rates come from Frankfurter (free public API), NOT eToro.
        # Don't gate on broker credential health.
        retry_policy=MINUTE_LAYER_RETRY,
        plain_language_sla="Refreshed every 5 minutes for live valuation.",
    ),
    "cost_models": DataLayer(
        name="cost_models",
        display_name="Transaction Cost Models",
        tier=2,
        cadence=Cadence(interval=timedelta(hours=24)),
        is_fresh=cost_models_is_fresh,
        refresh=refresh_cost_models,
        dependencies=("universe",),
        plain_language_sla="Re-seeded nightly.",
    ),
    "risk_metrics": DataLayer(
        name="risk_metrics",
        display_name="Risk Metrics",
        # Tier 2 — one below candles (tier 1), which it derives from.
        tier=2,
        cadence=Cadence(interval=timedelta(days=7)),
        is_fresh=risk_metrics_is_fresh,
        refresh=refresh_risk_metrics,
        dependencies=("candles",),
        # Layer-initialization gate: candles must have at least one
        # price_daily row before risk metrics can compute. Stricter than
        # the per-tick ``dependencies`` so a fresh install doesn't compute
        # on an empty price table. INIT_CHECKS["candles"] backs this.
        requires_layer_initialized=("candles",),
        is_blocking=False,
        plain_language_sla="Recomputed weekly from price history.",
    ),
    "price_quarantine": DataLayer(
        name="price_quarantine",
        display_name="Price Quarantine",
        # Tier 2 — one below candles (tier 1), which it derives from. It must
        # run AFTER candles: a candle refresh that rewrote bars (or healed a
        # series after a #2066 adjustment re-fetch) leaves the stored verdicts
        # describing a series that no longer exists.
        tier=2,
        cadence=Cadence(interval=timedelta(hours=24)),
        is_fresh=price_quarantine_is_fresh,
        refresh=refresh_price_quarantine,
        dependencies=("candles",),
        # Same layer-initialization gate as risk_metrics: there is nothing to
        # quarantine before price_daily has a row.
        requires_layer_initialized=("candles",),
        is_blocking=False,
        plain_language_sla="Recomputed daily after candles refresh.",
    ),
    "research_price_quarantine": DataLayer(
        name="research_price_quarantine",
        display_name="Research Corpus Quarantine",
        # Tier 2 alongside price_quarantine, but with NO dependencies: the
        # research corpus is two frozen archive files loaded by operator script,
        # so no layer produces it and there is nothing for it to run after.
        # An empty requires_layer_initialized also keeps it out of INIT_CHECKS,
        # which raises on a named dep with no entry.
        tier=2,
        # 24h, and the daily fire is DELIBERATE rather than tolerated: the
        # corpus rewrite is gated inside refresh_research_quarantine (which
        # skips a vendor already at its declared rule set + as_of), so a fire
        # against a current corpus costs two queries. Letting it fire also keeps
        # the audit timestamp moving, without which layer_state rule 9 would
        # park a perfectly covered corpus at DEGRADED — see
        # research_price_quarantine_is_fresh.
        cadence=Cadence(interval=timedelta(hours=24)),
        is_fresh=research_price_quarantine_is_fresh,
        content_predicate=research_price_quarantine_content_ok,
        refresh=refresh_research_price_quarantine,
        dependencies=(),
        is_blocking=False,
        plain_language_sla="Recomputed only when the quarantine rule set changes.",
    ),
    "weekly_reports": DataLayer(
        name="weekly_reports",
        display_name="Weekly Performance Report",
        tier=3,
        cadence=Cadence(interval=timedelta(days=7)),
        is_fresh=weekly_reports_is_fresh,
        refresh=refresh_weekly_reports,
        dependencies=(),
        is_blocking=False,
        plain_language_sla="Published every Monday morning.",
    ),
    "monthly_reports": DataLayer(
        name="monthly_reports",
        display_name="Monthly Performance Report",
        tier=3,
        # Calendar-anchored monthly cadence (#335). A flat
        # ``timedelta(days=31)`` drifts against calendar months
        # (Feb undershoots, 30-day months overshoot); the calendar
        # form anchors freshness to "produced this calendar month
        # in UTC" via ``monthly_reports_is_fresh``.
        cadence=Cadence(calendar_months=1),
        is_fresh=monthly_reports_is_fresh,
        refresh=refresh_monthly_reports,
        dependencies=(),
        is_blocking=False,
        plain_language_sla="Published on the 1st of every month.",
    ),
}


# Mapping: legacy job name (matches _INVOKERS key in app/jobs/runtime.py)
# to tuple of emitted layer names. Empty tuple = outside-DAG job (stays
# as-is in Phase 1–3, dashboard shows in "Background tasks" panel).
JOB_TO_LAYERS: dict[str, tuple[str, ...]] = {
    # In-DAG (9 entries, non-empty tuples):
    "nightly_universe_sync": ("universe",),
    "daily_candle_refresh": ("candles",),
    "daily_research_refresh": ("fundamentals",),
    "daily_portfolio_sync": ("portfolio_sync",),
    "morning_candidate_review": ("scoring", "recommendations"),
    "seed_cost_models": ("cost_models",),
    "weekly_report": ("weekly_reports",),
    "monthly_report": ("monthly_reports",),
    "fx_rates_refresh": ("fx_rates",),
    "risk_metrics_refresh": ("risk_metrics",),
    "price_quarantine_refresh": ("price_quarantine",),
    "research_price_quarantine_refresh": ("research_price_quarantine",),
    "fair_value_band_refresh": ("fair_value_band",),
    # Outside-DAG (6 entries, empty tuples):
    "execute_approved_orders": (),
    "fundamentals_sync": (),
    "retry_deferred_recommendations": (),
    "monitor_positions": (),
    "attribution_summary": (),
    "daily_tax_reconciliation": (),
}
