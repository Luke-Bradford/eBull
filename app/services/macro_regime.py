"""Deterministic macro-cycle classification for the alternative-data layer.

The four quadrants follow the OECD business-cycle-clock convention: the level
against trend and its direction classify expansion, slowdown, contraction and
recovery.  Source: OECD, *Composite Leading Indicators: Reference Turning
Points and Component Series*, https://www.oecd.org/sdd/leading-indicators/

This module only produces an auditable descriptive signal.  It does not set
portfolio weights or alter order decisions.
"""

from __future__ import annotations

from collections.abc import Sequence
from decimal import Decimal, localcontext
from enum import StrEnum
from typing import Final

RULE_SET_VERSION: Final = "oecd-business-cycle-clock-v1"
TREND_LEVEL: Final = Decimal("0")
THREE_MONTH_DIRECTION_NEUTRAL: Final = Decimal("0")
GROWTH_COMPOSITE_COMPONENTS: Final = Decimal("3")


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


__all__ = [
    "MacroRegime",
    "GROWTH_COMPOSITE_COMPONENTS",
    "RULE_SET_VERSION",
    "THREE_MONTH_DIRECTION_NEUTRAL",
    "TREND_LEVEL",
    "classify_macro_regime",
    "growth_composite",
    "z_score",
]
