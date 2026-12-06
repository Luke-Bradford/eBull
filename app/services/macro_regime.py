"""Deterministic macro-cycle classification for the alternative-data layer.

The four quadrants follow the OECD business-cycle-clock convention: the level
against trend and its direction classify expansion, late-cycle, contraction and
recovery.  Source: OECD, *Composite Leading Indicators: Reference Turning
Points and Component Series*, https://www.oecd.org/sdd/leading-indicators/

This module only produces an auditable descriptive signal.  It does not set
portfolio weights or alter order decisions.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date
from decimal import Decimal, localcontext
from enum import StrEnum
from typing import Final

import psycopg
from psycopg.rows import dict_row

RULE_SET_VERSION: Final = "oecd-business-cycle-clock-v1"
TREND_LEVEL: Final = Decimal("0")
THREE_MONTH_DIRECTION_NEUTRAL: Final = Decimal("0")
GROWTH_COMPOSITE_COMPONENTS: Final = Decimal("3")
_REQUIRED_DATASETS: Final = {
    "fred_dgs3mo": "DGS3MO",
    "fred_dgs10": "DGS10",
    "fred_pmi": "NAPM",
    "fred_initial_claims": "ICSA",
    "fred_cpi": "CPIAUCSL",
    "fred_breakeven_inflation": "T10YIE",
    "fred_vix": "VIXCLS",
}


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


def record_current_macro_regime(
    conn: psycopg.Connection[object], *, snapshot_ids: Mapping[str, int]
) -> MacroRegime | None:
    """Classify and persist one auditable daily regime, refusing incomplete input."""
    snapshot_ids = {key: value for key, value in snapshot_ids.items() if key in _REQUIRED_DATASETS}
    if set(snapshot_ids) != set(_REQUIRED_DATASETS):
        return None
    with conn.cursor(row_factory=dict_row) as cursor:
        cursor.execute(
            """SELECT s.dataset_key, o.observation_date, o.value FROM reference_data_observations o
               JOIN reference_data_snapshots s ON s.snapshot_id = o.snapshot_id
               WHERE o.snapshot_id = ANY(%(snapshot_ids)s) AND s.dataset_key = ANY(%(datasets)s)
               ORDER BY s.dataset_key, o.observation_date""",
            {"snapshot_ids": list(snapshot_ids.values()), "datasets": list(_REQUIRED_DATASETS)},
        )
        rows = cursor.fetchall()
    values: dict[str, list[tuple[date, Decimal]]] = {key: [] for key in _REQUIRED_DATASETS}
    for row in rows:
        values[str(row["dataset_key"])].append((row["observation_date"], Decimal(row["value"])))
    if any(not values[key] for key in _REQUIRED_DATASETS):
        return None
    as_of = min(series[-1][0] for series in values.values())

    def latest(series: list[tuple[date, Decimal]], cutoff: date) -> Decimal | None:
        return next((value for when, value in reversed(series) if when <= cutoff), None)

    pmi = latest(values["fred_pmi"], as_of)
    claims = latest(values["fred_initial_claims"], as_of)
    short = latest(values["fred_dgs3mo"], as_of)
    long = latest(values["fred_dgs10"], as_of)
    if pmi is None or claims is None or short is None or long is None:
        return None
    pmi_history = [v for d, v in values["fred_pmi"] if d <= as_of]
    claims_history = [v for d, v in values["fred_initial_claims"] if d <= as_of]
    pmi_z = z_score(value=pmi, trailing_values=pmi_history)
    claims_z = z_score(value=claims, trailing_values=claims_history)
    paired = zip(values["fred_dgs10"], values["fred_dgs3mo"], strict=False)
    slopes = [long_value - short_value for (_, long_value), (_, short_value) in paired]
    slope_z = z_score(value=slopes[-1], trailing_values=slopes)
    if pmi_z is None or claims_z is None or slope_z is None:
        return None
    if min(len(pmi_history), len(claims_history), len(slopes)) < 4:
        return None
    level = growth_composite(pmi_z_score=pmi_z, claims_z_score=claims_z, yield_curve_z_score=slope_z)
    prior_pmi = z_score(value=pmi_history[-4], trailing_values=pmi_history[:-3])
    prior_claims = z_score(value=claims_history[-4], trailing_values=claims_history[:-3])
    prior_slope = z_score(value=slopes[-4], trailing_values=slopes[:-3])
    if prior_pmi is None or prior_claims is None or prior_slope is None:
        return None
    prior_level = growth_composite(pmi_z_score=prior_pmi, claims_z_score=prior_claims, yield_curve_z_score=prior_slope)
    three_month_change = level - prior_level
    regime = classify_macro_regime(level=level, three_month_change=three_month_change)
    if regime is None:
        return None
    with conn.cursor() as cursor:
        cursor.execute(
            """INSERT INTO macro_regime_daily (as_of_date, regime, rule_set_version, source_snapshot_ids)
            VALUES (%(as_of_date)s, %(regime)s, %(rule_set_version)s, %(source_snapshot_ids)s)
            ON CONFLICT (as_of_date) DO UPDATE SET regime=EXCLUDED.regime, rule_set_version=EXCLUDED.rule_set_version,
            source_snapshot_ids=EXCLUDED.source_snapshot_ids""",
            {
                "as_of_date": as_of,
                "regime": regime.value,
                "rule_set_version": RULE_SET_VERSION,
                "source_snapshot_ids": dict(snapshot_ids),
            },
        )
    return regime


def read_current_macro_regime(conn: psycopg.Connection[object]) -> Mapping[str, object] | None:
    """Return the latest persisted regime with its immutable source identity."""
    with conn.cursor(row_factory=dict_row) as cursor:
        cursor.execute(
            """SELECT as_of_date, regime, rule_set_version, source_snapshot_ids, created_at
                FROM macro_regime_daily ORDER BY as_of_date DESC LIMIT 1"""
        )
        return cursor.fetchone()


__all__ = [
    "MacroRegime",
    "GROWTH_COMPOSITE_COMPONENTS",
    "RULE_SET_VERSION",
    "THREE_MONTH_DIRECTION_NEUTRAL",
    "TREND_LEVEL",
    "classify_macro_regime",
    "growth_composite",
    "record_current_macro_regime",
    "read_current_macro_regime",
    "z_score",
]
