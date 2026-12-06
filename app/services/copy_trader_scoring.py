"""Trader-quality scoring for discovered eToro traders (#189 Track 2).

Pure and deterministic: the same metrics always give the same score. The score is the
ranking feature for copy-trader candidates; it never selects a trader to copy (a human
operator still approves that) and it does not touch the instrument scoring families.

Components, each mapped to [0, 1] with higher = better:

* ``risk``        — eToro's 1..10 risk score (the worse of current and max-monthly): 1 → 1.0, 10 → 0.0.
* ``consistency`` — share of profitable weeks / months, blended with the share of positive
                    months in the monthly gain history when we hold it.
* ``cohort_size`` — copier count on a log scale (10 000 copiers → 1.0).
* ``cohort_gain`` — the copiers' own gain, % : -10 → 0.0, +30 → 1.0.
* ``drawdown``    — peak-to-valley depth, %: 0 → 1.0, 50 or worse → 0.0.

A component with no input is left out and the remaining weights renormalise; fewer than
``MIN_COMPONENTS`` available components gives no score rather than a guess.
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Final

import psycopg
import psycopg.rows

QUALITY_SCORE_VERSION: Final = "tq_v1"

MIN_COMPONENTS: Final = 2

#: Monthly gain history rows that feed the consistency component (the most recent N).
CONSISTENCY_MONTHS: Final = 12

WEIGHTS: Final[Mapping[str, float]] = {
    "risk": 0.25,
    "consistency": 0.25,
    "cohort_size": 0.15,
    "cohort_gain": 0.15,
    "drawdown": 0.20,
}

_COPIERS_FULL: Final = 10_000
_COPIER_GAIN_FLOOR: Final = -10.0
_COPIER_GAIN_FULL: Final = 30.0
_DRAWDOWN_ZERO_AT: Final = 50.0


@dataclass(frozen=True)
class TraderMetrics:
    """The stored stats of one trader snapshot, plus the optional monthly gain series."""

    risk_score: int | None = None
    max_monthly_risk_score: int | None = None
    copiers: int | None = None
    copiers_gain: float | None = None
    profitable_weeks_pct: float | None = None
    profitable_months_pct: float | None = None
    peak_to_valley: float | None = None
    monthly_gains: Sequence[float] = ()


def _clip(value: float) -> float:
    return max(0.0, min(1.0, value))


def _fraction(pct: float) -> float:
    """eToro serves these as 0..100 percentages; tolerate a 0..1 fraction."""
    return _clip(pct / 100.0 if pct > 1.0 else pct)


def _risk(m: TraderMetrics) -> float | None:
    scores = [s for s in (m.risk_score, m.max_monthly_risk_score) if s is not None and s > 0]
    if not scores:
        return None
    return _clip((10 - max(scores)) / 9.0)


def _consistency(m: TraderMetrics) -> float | None:
    parts: list[float] = []
    if m.profitable_weeks_pct is not None:
        parts.append(_fraction(m.profitable_weeks_pct))
    if m.profitable_months_pct is not None:
        parts.append(_fraction(m.profitable_months_pct))
    recent = list(m.monthly_gains)[-CONSISTENCY_MONTHS:]
    if recent:
        parts.append(sum(1 for g in recent if g > 0) / len(recent))
    if not parts:
        return None
    return sum(parts) / len(parts)


def _cohort_size(m: TraderMetrics) -> float | None:
    if m.copiers is None or m.copiers < 0:
        return None
    return _clip(math.log10(1 + m.copiers) / math.log10(1 + _COPIERS_FULL))


def _cohort_gain(m: TraderMetrics) -> float | None:
    if m.copiers_gain is None:
        return None
    return _clip((m.copiers_gain - _COPIER_GAIN_FLOOR) / (_COPIER_GAIN_FULL - _COPIER_GAIN_FLOOR))


def _drawdown(m: TraderMetrics) -> float | None:
    if m.peak_to_valley is None:
        return None
    return _clip(1.0 - abs(m.peak_to_valley) / _DRAWDOWN_ZERO_AT)


def trader_quality_score(metrics: TraderMetrics) -> float | None:
    """The weighted quality score in [0, 1], or ``None`` when too few components are available."""
    components = {
        "risk": _risk(metrics),
        "consistency": _consistency(metrics),
        "cohort_size": _cohort_size(metrics),
        "cohort_gain": _cohort_gain(metrics),
        "drawdown": _drawdown(metrics),
    }
    present = {name: v for name, v in components.items() if v is not None}
    if len(present) < MIN_COMPONENTS:
        return None
    total_weight = sum(WEIGHTS[name] for name in present)
    return sum(WEIGHTS[name] * v for name, v in present.items()) / total_weight


def _num(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    return float(value)


def _int(value: Any) -> int | None:
    return None if value is None else int(value)


_RANK_SQL = """
SELECT s.parent_cid, t.parent_username, s.captured_on, s.risk_score, s.max_monthly_risk_score,
       s.copiers, s.copiers_gain, s.profitable_weeks_pct, s.profitable_months_pct, s.peak_to_valley,
       COALESCE((
           SELECT array_agg(g.gain ORDER BY g.period_start)
           FROM (
               SELECT gain, period_start FROM copy_trader_gain_history
               WHERE parent_cid = s.parent_cid AND granularity = 'monthly'
               ORDER BY period_start DESC LIMIT %(months)s
           ) g
       ), ARRAY[]::numeric[]) AS monthly_gains
FROM copy_trader_snapshots s
JOIN copy_traders t USING (parent_cid)
WHERE s.period = %(period)s
  AND s.captured_on = (
      SELECT max(captured_on) FROM copy_trader_snapshots WHERE parent_cid = s.parent_cid AND period = %(period)s
  )
"""


@dataclass(frozen=True)
class RankedTrader:
    parent_cid: int
    parent_username: str
    quality_score: float


def rank_traders(conn: psycopg.Connection[Any], period: str, *, limit: int | None = None) -> list[RankedTrader]:
    """Score every trader's latest ``period`` snapshot from stored data and rank best first.

    Traders with too little data to score are left out. Ties break on ``parent_cid`` so the order is total.
    """
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(_RANK_SQL, {"period": period, "months": CONSISTENCY_MONTHS})
        rows = cur.fetchall()
    ranked: list[RankedTrader] = []
    for r in rows:
        score = trader_quality_score(
            TraderMetrics(
                risk_score=_int(r["risk_score"]),
                max_monthly_risk_score=_int(r["max_monthly_risk_score"]),
                copiers=_int(r["copiers"]),
                copiers_gain=_num(r["copiers_gain"]),
                profitable_weeks_pct=_num(r["profitable_weeks_pct"]),
                profitable_months_pct=_num(r["profitable_months_pct"]),
                peak_to_valley=_num(r["peak_to_valley"]),
                monthly_gains=[float(g) for g in r["monthly_gains"]],
            )
        )
        if score is not None:
            ranked.append(RankedTrader(int(r["parent_cid"]), str(r["parent_username"]), score))
    ranked.sort(key=lambda t: (-t.quality_score, t.parent_cid))
    return ranked[:limit] if limit is not None else ranked


__all__ = [
    "CONSISTENCY_MONTHS",
    "MIN_COMPONENTS",
    "QUALITY_SCORE_VERSION",
    "WEIGHTS",
    "RankedTrader",
    "TraderMetrics",
    "rank_traders",
    "trader_quality_score",
]
