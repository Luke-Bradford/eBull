"""#189 Track 2: the pure trader-quality score."""

from __future__ import annotations

import pytest

from app.services.copy_trader_scoring import TraderMetrics, trader_quality_score

GOOD = TraderMetrics(
    risk_score=2,
    max_monthly_risk_score=3,
    copiers=5000,
    copiers_gain=20.0,
    profitable_weeks_pct=70.0,
    profitable_months_pct=80.0,
    peak_to_valley=-8.0,
)


def test_score_is_in_unit_interval() -> None:
    score = trader_quality_score(GOOD)
    assert score is not None
    assert 0.0 <= score <= 1.0


def test_lower_risk_scores_higher() -> None:
    risky = TraderMetrics(**{**GOOD.__dict__, "risk_score": 9, "max_monthly_risk_score": 9})
    assert trader_quality_score(GOOD) > trader_quality_score(risky)  # type: ignore[operator]


def test_more_copiers_scores_higher() -> None:
    small = TraderMetrics(**{**GOOD.__dict__, "copiers": 10})
    assert trader_quality_score(GOOD) > trader_quality_score(small)  # type: ignore[operator]


def test_deeper_drawdown_scores_lower() -> None:
    deep = TraderMetrics(**{**GOOD.__dict__, "peak_to_valley": -45.0})
    assert trader_quality_score(GOOD) > trader_quality_score(deep)  # type: ignore[operator]


def test_gain_history_feeds_consistency() -> None:
    steady = TraderMetrics(**{**GOOD.__dict__, "monthly_gains": [1.0] * 12})
    erratic = TraderMetrics(**{**GOOD.__dict__, "monthly_gains": [-1.0] * 12})
    assert trader_quality_score(steady) > trader_quality_score(erratic)  # type: ignore[operator]


def test_missing_components_renormalise() -> None:
    only_risk_and_copiers = TraderMetrics(risk_score=1, copiers=10_000)
    assert trader_quality_score(only_risk_and_copiers) == pytest.approx(1.0)


def test_too_little_data_gives_no_score() -> None:
    assert trader_quality_score(TraderMetrics(risk_score=3)) is None
    assert trader_quality_score(TraderMetrics()) is None


def test_deterministic() -> None:
    assert trader_quality_score(GOOD) == trader_quality_score(GOOD)
