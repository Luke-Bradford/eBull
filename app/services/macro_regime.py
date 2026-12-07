"""Deterministic macro-cycle classification for the alternative-data layer.

The four quadrants follow the OECD business-cycle-clock convention: the level
against trend and its direction classify expansion, late-cycle, contraction and
recovery.  Source: OECD, *Composite Leading Indicators: Reference Turning
Points and Component Series*, https://www.oecd.org/sdd/leading-indicators/

This module only produces an auditable descriptive signal.  It does not set
portfolio weights or alter order decisions.
"""

from __future__ import annotations

from calendar import monthrange
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from decimal import Decimal, localcontext
from enum import StrEnum
from typing import Final

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Json

RULE_SET_VERSION: Final = "oecd-business-cycle-clock-v1"
TREND_LEVEL: Final = Decimal("0")
THREE_MONTH_DIRECTION_NEUTRAL: Final = Decimal("0")
GROWTH_COMPOSITE_COMPONENTS: Final = Decimal("3")
MACRO_REGIME_REQUIRED_DATASETS: Final = {
    "fred_dgs3mo": "DGS3MO",
    "fred_dgs10": "DGS10",
    "fred_pmi": "NAPM",
    "fred_initial_claims": "ICSA",
}
_OPTIONAL_CONTEXT_DATASETS: Final = {
    "fred_cpi": "CPIAUCSL",
    "fred_breakeven_inflation": "T10YIE",
    "fred_vix": "VIXCLS",
}
MACRO_REGIME_DATASET_KEYS: Final = tuple(MACRO_REGIME_REQUIRED_DATASETS | _OPTIONAL_CONTEXT_DATASETS)


@dataclass(frozen=True)
class DerivedMacroRegime:
    """One deterministic classification and the source-observation cutoff."""

    as_of_date: date
    regime: MacroRegime


class MacroRegime(StrEnum):
    EXPANSION = "expansion"
    LATE_CYCLE = "late_cycle"
    CONTRACTION = "contraction"
    RECOVERY = "recovery"


def classify_macro_regime(*, level: Decimal, three_month_change: Decimal) -> MacroRegime | None:
    """Return the OECD clock quadrant, or None for an unclassifiable boundary.

    Exact trend and flat-direction observations have no unique quadrant, so
    they remain unavailable instead of being assigned a plausible state.
    """
    if level == TREND_LEVEL or three_month_change == THREE_MONTH_DIRECTION_NEUTRAL:
        return None
    if level > TREND_LEVEL:
        return MacroRegime.EXPANSION if three_month_change > THREE_MONTH_DIRECTION_NEUTRAL else MacroRegime.LATE_CYCLE
    return MacroRegime.RECOVERY if three_month_change > THREE_MONTH_DIRECTION_NEUTRAL else MacroRegime.CONTRACTION


def z_score(*, value: Decimal, trailing_values: Sequence[Decimal]) -> Decimal | None:
    """Standardize one observation against its own trailing history.

    A one-observation or zero-variance history cannot produce a meaningful
    standardized value, so the caller must treat it as unavailable.
    """
    if len(trailing_values) < 2:
        return None
    with localcontext() as context:
        context.prec += 12
        count = Decimal(len(trailing_values))
        mean = sum(trailing_values, start=Decimal("0")) / count
        variance = sum(((item - mean) ** 2 for item in trailing_values), start=Decimal("0")) / count
        if variance == 0:
            return None
        return (value - mean) / variance.sqrt()


def growth_composite(
    *,
    pmi_z_score: Decimal,
    claims_z_score: Decimal,
    yield_curve_z_score: Decimal,
) -> Decimal:
    """Return the equal-weighted growth composite with claims inverted.

    Higher claims signal weaker growth, unlike PMI and the yield-curve slope.
    """
    return (pmi_z_score - claims_z_score + yield_curve_z_score) / GROWTH_COMPOSITE_COMPONENTS


def yield_curve_slopes(
    *, long_yields: Sequence[tuple[date, Decimal]], short_yields: Sequence[tuple[date, Decimal]]
) -> tuple[tuple[date, Decimal], ...]:
    """Return matched-date 10-year minus 3-month Treasury slopes.

    FRED series can omit a holiday or correction date independently.  Joining
    by observation date avoids treating the next available short yield as the
    same observation as a missing one.
    """
    short_by_date = {when: value for when, value in short_yields}
    return tuple((when, value - short_by_date[when]) for when, value in long_yields if when in short_by_date)


def _latest_at_or_before(series: Sequence[tuple[date, Decimal]], cutoff: date) -> Decimal | None:
    return next((value for when, value in reversed(series) if when <= cutoff), None)


def _three_months_before(value: date) -> date:
    month = value.month - 3
    year = value.year
    if month <= 0:
        year -= 1
        month += 12
    return date(year, month, min(value.day, monthrange(year, month)[1]))


def derive_macro_regime(
    observations: Mapping[str, Sequence[tuple[date, Decimal]]],
) -> DerivedMacroRegime | None:
    """Derive a regime from one complete, date-aligned FRED snapshot set.

    Each component is standardized against the same history through the
    selected cutoff; the direction then compares that standardized level with
    the level three calendar months earlier.
    """
    if not set(MACRO_REGIME_REQUIRED_DATASETS).issubset(observations):
        return None
    values = {key: tuple(sorted(observations[key])) for key in MACRO_REGIME_REQUIRED_DATASETS}
    if any(not values[key] for key in MACRO_REGIME_REQUIRED_DATASETS):
        return None
    as_of = min(values[key][-1][0] for key in MACRO_REGIME_REQUIRED_DATASETS)
    pmi_history = tuple((when, value) for when, value in values["fred_pmi"] if when <= as_of)
    claims_history = tuple((when, value) for when, value in values["fred_initial_claims"] if when <= as_of)
    slopes = tuple(
        (when, value)
        for when, value in yield_curve_slopes(long_yields=values["fred_dgs10"], short_yields=values["fred_dgs3mo"])
        if when <= as_of
    )
    pmi = _latest_at_or_before(pmi_history, as_of)
    claims = _latest_at_or_before(claims_history, as_of)
    slope = _latest_at_or_before(slopes, as_of)
    if pmi is None or claims is None or slope is None:
        return None
    pmi_values = tuple(value for _, value in pmi_history)
    claims_values = tuple(value for _, value in claims_history)
    slope_values = tuple(value for _, value in slopes)
    pmi_z = z_score(value=pmi, trailing_values=pmi_values)
    claims_z = z_score(value=claims, trailing_values=claims_values)
    slope_z = z_score(value=slope, trailing_values=slope_values)
    if pmi_z is None or claims_z is None or slope_z is None:
        return None
    prior_cutoff = _three_months_before(as_of)
    prior_pmi = _latest_at_or_before(pmi_history, prior_cutoff)
    prior_claims = _latest_at_or_before(claims_history, prior_cutoff)
    prior_slope = _latest_at_or_before(slopes, prior_cutoff)
    if prior_pmi is None or prior_claims is None or prior_slope is None:
        return None
    prior_pmi_z = z_score(value=prior_pmi, trailing_values=pmi_values)
    prior_claims_z = z_score(value=prior_claims, trailing_values=claims_values)
    prior_slope_z = z_score(value=prior_slope, trailing_values=slope_values)
    if prior_pmi_z is None or prior_claims_z is None or prior_slope_z is None:
        return None
    level = growth_composite(pmi_z_score=pmi_z, claims_z_score=claims_z, yield_curve_z_score=slope_z)
    prior_level = growth_composite(
        pmi_z_score=prior_pmi_z,
        claims_z_score=prior_claims_z,
        yield_curve_z_score=prior_slope_z,
    )
    regime = classify_macro_regime(level=level, three_month_change=level - prior_level)
    return DerivedMacroRegime(as_of_date=as_of, regime=regime) if regime is not None else None


def record_current_macro_regime(
    conn: psycopg.Connection[object], *, snapshot_ids: Mapping[str, int]
) -> MacroRegime | None:
    """Classify and persist one auditable daily regime, refusing incomplete input."""
    snapshot_ids = {key: value for key, value in snapshot_ids.items() if key in MACRO_REGIME_REQUIRED_DATASETS}
    if set(snapshot_ids) != set(MACRO_REGIME_REQUIRED_DATASETS):
        return None
    with conn.cursor(row_factory=dict_row) as cursor:
        cursor.execute(
            """SELECT s.dataset_key, o.observation_date, o.value FROM reference_data_observations o
               JOIN reference_data_snapshots s ON s.snapshot_id = o.snapshot_id
               WHERE o.snapshot_id = ANY(%(snapshot_ids)s) AND s.dataset_key = ANY(%(datasets)s)
               ORDER BY s.dataset_key, o.observation_date""",
            {"snapshot_ids": list(snapshot_ids.values()), "datasets": list(MACRO_REGIME_REQUIRED_DATASETS)},
        )
        rows = cursor.fetchall()
    values: dict[str, list[tuple[date, Decimal]]] = {key: [] for key in MACRO_REGIME_REQUIRED_DATASETS}
    for row in rows:
        dataset_key = str(row["dataset_key"])
        if dataset_key in values:
            values[dataset_key].append((row["observation_date"], Decimal(row["value"])))
    if any(not values[key] for key in MACRO_REGIME_REQUIRED_DATASETS):
        return None
    derived = derive_macro_regime(values)
    if derived is None:
        return None
    with conn.cursor() as cursor:
        cursor.execute(
            """INSERT INTO macro_regime_daily
                (as_of_date, regime, rule_set_version, source_snapshot_ids, source_snapshot_fingerprint)
            VALUES (%(as_of_date)s, %(regime)s, %(rule_set_version)s, %(source_snapshot_ids)s,
                    md5(%(source_snapshot_ids)s::jsonb::text))
            ON CONFLICT (as_of_date, source_snapshot_fingerprint, rule_set_version) DO NOTHING""",
            {
                "as_of_date": derived.as_of_date,
                "regime": derived.regime.value,
                "rule_set_version": RULE_SET_VERSION,
                "source_snapshot_ids": Json(dict(snapshot_ids)),
            },
        )
    return derived.regime


def read_current_macro_regime(conn: psycopg.Connection[object]) -> Mapping[str, object] | None:
    """Return the latest persisted regime with its immutable source identity."""
    with conn.cursor(row_factory=dict_row) as cursor:
        cursor.execute(
            """SELECT as_of_date, regime, rule_set_version, source_snapshot_ids, created_at
                FROM macro_regime_daily
                WHERE rule_set_version = %(rule_set_version)s
                ORDER BY as_of_date DESC, created_at DESC LIMIT 1""",
            {"rule_set_version": RULE_SET_VERSION},
        )
        return cursor.fetchone()


__all__ = [
    "MacroRegime",
    "DerivedMacroRegime",
    "GROWTH_COMPOSITE_COMPONENTS",
    "MACRO_REGIME_DATASET_KEYS",
    "MACRO_REGIME_REQUIRED_DATASETS",
    "RULE_SET_VERSION",
    "THREE_MONTH_DIRECTION_NEUTRAL",
    "TREND_LEVEL",
    "classify_macro_regime",
    "derive_macro_regime",
    "growth_composite",
    "record_current_macro_regime",
    "read_current_macro_regime",
    "yield_curve_slopes",
    "z_score",
]
