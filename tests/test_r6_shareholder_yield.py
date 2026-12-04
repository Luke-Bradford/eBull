from __future__ import annotations

from decimal import Decimal

import pytest

from app.services.r6_shareholder_yield import ShareholderYieldInput, assign_portfolios, membership_correlation


def _row(
    symbol: str,
    *,
    dividends: int = 10,
    buybacks: int = 20,
    current_shares: int = 90,
    prior_shares: int = 100,
    current_debt: int = 40,
    prior_debt: int = 50,
    market_cap: int = 1_000,
    exchange: str = "NYSE",
) -> ShareholderYieldInput:
    return ShareholderYieldInput(
        symbol=symbol,
        exchange=exchange,
        dividends_paid=Decimal(dividends),
        buyback_spend=Decimal(buybacks),
        current_shares=Decimal(current_shares),
        prior_shares=Decimal(prior_shares),
        current_debt=Decimal(current_debt),
        prior_debt=Decimal(prior_debt),
        market_cap=Decimal(market_cap),
    )


def test_shareholder_yield_requires_observed_inputs_and_credits_net_capital_return() -> None:
    row = _row("RETURNER")
    assert row.shareholder_yield == Decimal("0.04")
    assert _row("DILUTER", current_shares=110).shareholder_yield == Decimal("0.02")
    assert _row("BORROWER", current_debt=60).shareholder_yield == Decimal("0.03")
    assert _row("ZERO_CAP", market_cap=0).shareholder_yield is None
    assert (
        ShareholderYieldInput(
            "MISSING", "NYSE", None, Decimal(1), Decimal(1), Decimal(1), Decimal(1), Decimal(1), Decimal(1)
        ).shareholder_yield
        is None
    )


def test_portfolios_use_nyse_breakpoints_and_leave_missing_rows_unranked() -> None:
    rows = tuple(_row(f"N{i}", dividends=i * 10, buybacks=0, current_debt=50, prior_debt=50) for i in range(1, 11))
    missing = ShareholderYieldInput(
        "MISSING", "NASDAQ", None, Decimal(1), Decimal(1), Decimal(1), Decimal(1), Decimal(1), Decimal(1)
    )
    nasdaq = _row("NASDAQ", dividends=100, buybacks=0, current_debt=50, prior_debt=50, exchange="NASDAQ")

    portfolios = assign_portfolios((*rows, missing, nasdaq), nyse_exchange_names=frozenset({"NYSE"}))

    assert [portfolios[f"N{i}"] for i in range(1, 11)] == list(range(1, 11))
    assert portfolios["NASDAQ"] == 10
    assert portfolios["MISSING"] is None


def test_membership_correlation_uses_the_same_formation_universe() -> None:
    universe = frozenset({"A", "B", "C", "D"})
    assert membership_correlation(universe, frozenset({"A", "B"}), frozenset({"A", "C"})) == pytest.approx(0.0)
    with pytest.raises(ValueError, match="zero variance"):
        membership_correlation(universe, universe, frozenset({"A"}))
    with pytest.raises(ValueError, match="outside the universe"):
        membership_correlation(universe, frozenset({"A", "E"}), frozenset({"A"}))
