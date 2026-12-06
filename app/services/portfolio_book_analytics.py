"""Read-only calculations for the Portfolio page Book analytics section."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Literal

_ZERO = Decimal("0")
_ANNUAL_DAYS = Decimal("252")
_MIN_OBSERVATIONS = 20


@dataclass(frozen=True)
class SectorExposure:
    sector: str
    market_value: Decimal
    weight: Decimal


@dataclass(frozen=True)
class ExposureSummary:
    total_market_value: Decimal
    top_five_concentration: Decimal | None
    sectors: list[SectorExposure]


@dataclass(frozen=True)
class RiskSummary:
    status: Literal["ok", "insufficient_history"]
    observations: int
    volatility: Decimal | None
    beta: Decimal | None
    max_drawdown: Decimal | None
    sharpe: Decimal | None


def exposure_summary(holdings: list[tuple[str | None, Decimal]]) -> ExposureSummary:
    """Aggregate live marked holdings; unknown labels remain visible, never dropped."""
    total = sum((value for _, value in holdings if value > _ZERO), _ZERO)
    groups: dict[str, Decimal] = {}
    for sector, value in holdings:
        if value <= _ZERO:
            continue
        label = sector or "Unknown"
        groups[label] = groups.get(label, _ZERO) + value
    sectors = (
        [
            SectorExposure(sector, value, value / total)
            for sector, value in sorted(groups.items(), key=lambda item: (-item[1], item[0]))
        ]
        if total > _ZERO
        else []
    )
    top_five = sum(sorted((value for _, value in holdings if value > _ZERO), reverse=True)[:5], _ZERO)
    return ExposureSummary(total, top_five / total if total > _ZERO else None, sectors)


def risk_summary(returns: list[Decimal], benchmark_returns: list[Decimal] | None = None) -> RiskSummary:
    """Annualised volatility and excess-free Sharpe plus peak-to-trough drawdown."""
    n = len(returns)
    if n == 0:
        return RiskSummary("insufficient_history", 0, None, None, None, None)
    index = peak = Decimal("1")
    drawdown = _ZERO
    for value in returns:
        index *= Decimal("1") + value
        peak = max(peak, index)
        if peak > _ZERO:
            drawdown = min(drawdown, index / peak - Decimal("1"))
    mean = sum(returns, _ZERO) / n
    beta: Decimal | None = None
    if benchmark_returns is not None and len(benchmark_returns) == n and n >= 2:
        benchmark_mean = sum(benchmark_returns, _ZERO) / n
        benchmark_variance = sum(((value - benchmark_mean) ** 2 for value in benchmark_returns), _ZERO) / (n - 1)
        if benchmark_variance:
            covariance = sum(
                (
                    (portfolio - mean) * (benchmark - benchmark_mean)
                    for portfolio, benchmark in zip(returns, benchmark_returns, strict=True)
                ),
                _ZERO,
            ) / (n - 1)
            beta = covariance / benchmark_variance
    if n < _MIN_OBSERVATIONS:
        return RiskSummary("insufficient_history", n, None, beta, drawdown if n else None, None)
    variance = sum(((value - mean) ** 2 for value in returns), _ZERO) / (n - 1)
    daily_vol = variance.sqrt()
    annual_scale = _ANNUAL_DAYS.sqrt()
    vol = daily_vol * annual_scale
    sharpe = mean / daily_vol * annual_scale if daily_vol else None
    return RiskSummary("ok", n, vol, beta, drawdown, sharpe)
