"""Frozen shareholder-yield construction for R6 arm #2917.

The signal credits repurchase cash only when the issuer's outstanding share
count fell over the same observation interval.  That makes ``buyback_spend`` a
net-capital-return measure rather than a gross repurchase headline that can be
offset by issuance.  Every component is divided by the formation-date market
capitalisation; incomplete observations stay unranked.
"""

from __future__ import annotations

import bisect
import math
from dataclasses import dataclass
from decimal import Decimal
from typing import Final, cast

PORTFOLIO_COUNT: Final = 10
_ZERO: Final = Decimal(0)


@dataclass(frozen=True)
class ShareholderYieldInput:
    """One issuer's point-in-time TTM cash flows and balance-sheet comparison."""

    symbol: str
    exchange: str
    dividends_paid: Decimal | None
    buyback_spend: Decimal | None
    current_shares: Decimal | None
    prior_shares: Decimal | None
    current_debt: Decimal | None
    prior_debt: Decimal | None
    market_cap: Decimal | None

    @property
    def shareholder_yield(self) -> Decimal | None:
        """Return dividends + net buybacks + debt paydown, as a market-cap fraction."""
        values = (
            self.dividends_paid,
            self.buyback_spend,
            self.current_shares,
            self.prior_shares,
            self.current_debt,
            self.prior_debt,
            self.market_cap,
        )
        if any(value is None or not value.is_finite() for value in values):
            return None
        dividends, buybacks, current_shares, prior_shares, current_debt, prior_debt, market_cap = (
            cast(Decimal, value) for value in values
        )
        if (
            market_cap <= _ZERO
            or dividends < _ZERO
            or buybacks < _ZERO
            or current_shares <= _ZERO
            or prior_shares <= _ZERO
            or current_debt < _ZERO
            or prior_debt < _ZERO
        ):
            return None
        net_buybacks = buybacks if current_shares < prior_shares else _ZERO
        debt_paydown = max(prior_debt - current_debt, _ZERO)
        return (dividends + net_buybacks + debt_paydown) / market_cap


def _nearest_rank_breakpoints(values: list[Decimal]) -> tuple[Decimal, ...]:
    if len(values) < PORTFOLIO_COUNT:
        raise ValueError(f"need at least {PORTFOLIO_COUNT} NYSE observations, got {len(values)}")
    ordered = sorted(values)
    return tuple(
        ordered[((portfolio * len(ordered) + PORTFOLIO_COUNT - 1) // PORTFOLIO_COUNT) - 1]
        for portfolio in range(1, PORTFOLIO_COUNT)
    )


def assign_portfolios(
    rows: tuple[ShareholderYieldInput, ...],
    *,
    nyse_exchange_names: frozenset[str],
) -> dict[str, int | None]:
    """Assign 1--10 shareholder-yield portfolios with NYSE breakpoints."""
    if not nyse_exchange_names:
        raise ValueError("NYSE exchange-name set must be non-empty")
    values = {row.symbol: row.shareholder_yield for row in rows}
    breakpoints = _nearest_rank_breakpoints(
        [value for row in rows if row.exchange in nyse_exchange_names and (value := values[row.symbol]) is not None]
    )
    return {
        row.symbol: None if (value := values[row.symbol]) is None else 1 + bisect.bisect_left(breakpoints, value)
        for row in rows
    }


def membership_correlation(
    universe: frozenset[str],
    left: frozenset[str],
    right: frozenset[str],
) -> float:
    """Pearson correlation of two membership flags over one fixed formation universe."""
    if not universe:
        raise ValueError("membership universe must be non-empty")
    if not left <= universe or not right <= universe:
        raise ValueError("membership contains a symbol outside the universe")
    n = len(universe)
    left_mean = len(left) / n
    right_mean = len(right) / n
    left_variance = left_mean * (1 - left_mean)
    right_variance = right_mean * (1 - right_mean)
    if left_variance == 0 or right_variance == 0:
        raise ValueError("membership correlation has zero variance")
    covariance = len(left & right) / n - left_mean * right_mean
    return covariance / math.sqrt(left_variance * right_variance)


__all__ = ["PORTFOLIO_COUNT", "ShareholderYieldInput", "assign_portfolios", "membership_correlation"]
