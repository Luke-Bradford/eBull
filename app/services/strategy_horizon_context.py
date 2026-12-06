"""Compact horizon-aware market/sector context for a candidate decision (#2523).

The rolling maths lives in ``strategy_regime_context`` and the mechanism state
in ``strategy_shock_mechanism``; both read bounded raw sources and persist
nothing.  This module only freezes the identity of what a decision consumed and
copies one aggregate row per fired/refused candidate (one row per
``strategy_decision_contexts`` row, never per bar, indicator or instrument-day).

Every missing, partial or non-causal input yields a ``refused`` row with a named
reason and NULL measures.  Nothing becomes zero or false.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from typing import Any, Final, Literal
from zoneinfo import ZoneInfo

import psycopg
import psycopg.sql

from app.services.strategy_decision_context import MarketClassification
from app.services.strategy_regime_context import (
    REGIME_VERSION,
    CompletedSessionRegime,
    HorizonAggregate,
    SectorRegime,
)
from app.services.strategy_shock_mechanism import CLASSIFIER_VERSION, MechanismDecision

HorizonVerdict = Literal["usable", "refused"]
IntradayState = Literal["not_consumed", "complete", "refused"]

_NEW_YORK: Final = ZoneInfo("America/New_York")


@dataclass(frozen=True)
class HorizonContextDefinition:
    horizons: tuple[int, ...] = (1, 3, 5, 10, 20)
    # Frozen before any outcome is opened; callers must measure the regime with these.
    minimum_coverage: Decimal = Decimal("0.80")
    minimum_sector_members: int = 5
    intraday_minimum_coverage: Decimal = Decimal("0.95")
    return_formula: str = "simple_close_to_close:close_t/close_t_minus_h-1"
    weighting: str = "equal_weight_valid_point_in_time_members"
    trend_formula: str = "close_t>arithmetic_mean(close_t_minus_20...close_t_minus_1)"
    decomposition: str = "market+(sector-market)+(instrument-sector)"
    session_rule: str = "latest_completed_session_strictly_before_decision_new_york_date"
    sector_semantics: str = "point_in_time_provider_industry_not_current_metadata"
    missing_semantics: str = "refuse_with_named_reason_never_zero_or_false"


DEFINITION: Final = HorizonContextDefinition()


# Bump when build_horizon_context changes what it computes; replaces hashing source text.
BUILDER_REVISION: Final = "builder-r1"


def horizon_context_version(definition: HorizonContextDefinition, regime_version: str, classifier_version: str) -> str:
    payload = "|".join(
        (
            repr(definition),
            regime_version,
            classifier_version,
            BUILDER_REVISION,
        )
    )
    return "horizon-context-v1:" + hashlib.sha256(payload.encode()).hexdigest()[:16]


def _measure_columns(horizons: tuple[int, ...]) -> tuple[str, ...]:
    names: list[str] = []
    for scope in ("market", "sector"):
        for h in horizons:
            names += [f"{scope}_return_{h}", f"{scope}_dispersion_{h}", f"{scope}_advance_share_{h}"]
        names += [f"{scope}_pct_above_trend", f"{scope}_common_movement", f"{scope}_min_coverage"]
    return tuple(names)


HORIZON_MEASURE_COLUMNS: Final = _measure_columns(DEFINITION.horizons)


@dataclass(frozen=True)
class IntradayCoverage:
    source_version: str
    coverage: Decimal
    expected_bars: int
    observed_bars: int

    def __post_init__(self) -> None:
        if not self.source_version:
            raise ValueError("intraday source_version must be non-empty")
        if self.expected_bars <= 0 or not 0 <= self.observed_bars <= self.expected_bars:
            raise ValueError("intraday bar counts are inconsistent")
        if abs(self.coverage - Decimal(self.observed_bars) / Decimal(self.expected_bars)) > Decimal("0.005"):
            raise ValueError("intraday coverage must equal observed/expected bars")


@dataclass(frozen=True)
class HorizonContext:
    horizon_context_version: str
    regime_version: str
    cohort_version: str
    source_version: str
    mechanism_classifier_version: str
    knowledge_session: date
    minimum_coverage: Decimal
    minimum_sector_members: int
    provider_industry_id: int | None
    verdict: HorizonVerdict
    refusal_reason: str | None
    mechanism: str | None
    mechanism_reason: str | None
    intraday_state: IntradayState
    intraday_source_version: str | None
    intraday_coverage: Decimal | None
    measures: dict[str, Decimal | None]


def _empty_measures() -> dict[str, Decimal | None]:
    return dict.fromkeys(HORIZON_MEASURE_COLUMNS)


def _fill_horizons(
    measures: dict[str, Decimal | None],
    scope: Literal["market", "sector"],
    aggregates: tuple[HorizonAggregate, ...],
    problems: list[str],
) -> None:
    for item in aggregates:
        h = item.horizon_sessions
        if item.verdict != "usable":
            problems.append(f"{scope}_horizon_{h}:{item.refusal_reason}")
            continue
        measures[f"{scope}_return_{h}"] = item.equal_weight_return
        measures[f"{scope}_dispersion_{h}"] = item.return_dispersion
        measures[f"{scope}_advance_share_{h}"] = item.advance_share
    measures[f"{scope}_min_coverage"] = min((item.coverage for item in aggregates), default=None)


def build_horizon_context(
    *,
    decision_at: datetime,
    classification: MarketClassification | None,
    regime: CompletedSessionRegime,
    mechanism: MechanismDecision | None,
    intraday: IntradayCoverage | None,
    requires_intraday: bool,
    definition: HorizonContextDefinition = DEFINITION,
) -> HorizonContext:
    if decision_at.tzinfo is None or decision_at.utcoffset() is None:
        raise ValueError("decision_at must be timezone-aware")
    if regime.minimum_coverage != definition.minimum_coverage:
        raise ValueError("regime minimum_coverage differs from the frozen minimum_coverage")
    if regime.minimum_sector_members != definition.minimum_sector_members:
        raise ValueError("regime minimum_sector_members differs from the frozen minimum_sector_members")
    if tuple(item.horizon_sessions for item in regime.market_horizons) != definition.horizons:
        raise ValueError("regime horizons differ from the declared horizons")

    problems: list[str] = []
    measures = _empty_measures()
    industry = None if classification is None else classification.provider_industry_id

    # Incomplete-session guard: the decision date's own bars are never complete.
    decision_date = decision_at.astimezone(_NEW_YORK).date()
    if regime.latest_completed_session >= decision_date:
        problems.append(
            f"incomplete_session:{regime.latest_completed_session.isoformat()}>={decision_date.isoformat()}"
        )
    elif classification is None:
        problems.append("point_in_time_classification")
    elif industry is None:
        problems.append("provider_industry_id")
    else:
        sector: SectorRegime | None = next((s for s in regime.sectors if s.provider_industry_id == industry), None)
        if sector is None:
            problems.append(f"sector_not_in_cohort:{industry}")
        else:
            _fill_horizons(measures, "market", regime.market_horizons, problems)
            _fill_horizons(measures, "sector", sector.horizons, problems)
            for scope, trend, common in (
                ("market", regime.prior_trend, regime.common_movement),
                ("sector", sector.prior_trend, sector.common_movement),
            ):
                if trend.verdict == "usable":
                    measures[f"{scope}_pct_above_trend"] = trend.share
                else:
                    problems.append(f"{scope}_trend:{trend.refusal_reason}")
                if common.verdict == "usable":
                    measures[f"{scope}_common_movement"] = common.variance_share
                else:
                    problems.append(f"{scope}_common_movement:{common.refusal_reason}")

    if mechanism is None:
        problems.append("event_mechanism_missing")

    intraday_state: IntradayState = "not_consumed"
    if requires_intraday:
        if intraday is None:
            intraday_state = "refused"
            problems.append("intraday_coverage_missing")
        elif Decimal(intraday.observed_bars) / Decimal(intraday.expected_bars) < definition.intraday_minimum_coverage:
            intraday_state = "refused"
            problems.append(f"intraday_coverage:{intraday.observed_bars}/{intraday.expected_bars}")
        else:
            intraday_state = "complete"

    return HorizonContext(
        horizon_context_version=horizon_context_version(definition, REGIME_VERSION, CLASSIFIER_VERSION),
        regime_version=regime.version,
        cohort_version=regime.cohort_version,
        source_version=regime.source_version,
        mechanism_classifier_version=CLASSIFIER_VERSION if mechanism is None else mechanism.classifier_version,
        knowledge_session=regime.latest_completed_session,
        minimum_coverage=regime.minimum_coverage,
        minimum_sector_members=regime.minimum_sector_members,
        provider_industry_id=industry,
        verdict="refused" if problems else "usable",
        refusal_reason="missing:" + ",".join(problems) if problems else None,
        mechanism=None if mechanism is None else mechanism.mechanism,
        mechanism_reason=None if mechanism is None else mechanism.reason_code,
        intraday_state=intraday_state,
        intraday_source_version=intraday.source_version if requires_intraday and intraday is not None else None,
        intraday_coverage=(
            Decimal(intraday.observed_bars) / Decimal(intraday.expected_bars)
            if requires_intraday and intraday is not None
            else None
        ),
        measures=measures,
    )


HORIZON_CONTEXT_VERSION: Final = horizon_context_version(DEFINITION, REGIME_VERSION, CLASSIFIER_VERSION)

_SCALAR_COLUMNS: Final = (
    "horizon_context_version",
    "regime_version",
    "cohort_version",
    "source_version",
    "mechanism_classifier_version",
    "knowledge_session",
    "minimum_coverage",
    "minimum_sector_members",
    "provider_industry_id",
    "verdict",
    "refusal_reason",
    "mechanism",
    "mechanism_reason",
    "intraday_state",
    "intraday_source_version",
    "intraday_coverage",
)


def store_horizon_context(conn: psycopg.Connection[Any], context_id: int, context: HorizonContext) -> None:
    """Insert the compact row for an already-stored decision context."""
    columns = ("context_id", *_SCALAR_COLUMNS, *HORIZON_MEASURE_COLUMNS)
    values: dict[str, Any] = {"context_id": context_id}
    values.update({name: getattr(context, name) for name in _SCALAR_COLUMNS})
    values.update(context.measures)
    # Column names are module constants, never caller input.
    query = psycopg.sql.SQL("INSERT INTO strategy_decision_horizon_contexts ({cols}) VALUES ({params})").format(
        cols=psycopg.sql.SQL(", ").join(psycopg.sql.Identifier(c) for c in columns),
        params=psycopg.sql.SQL(", ").join(psycopg.sql.Placeholder(c) for c in columns),
    )
    conn.execute(query, values)


__all__ = [
    "DEFINITION",
    "HORIZON_CONTEXT_VERSION",
    "HORIZON_MEASURE_COLUMNS",
    "HorizonContext",
    "HorizonContextDefinition",
    "IntradayCoverage",
    "build_horizon_context",
    "horizon_context_version",
    "store_horizon_context",
]
