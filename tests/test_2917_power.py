"""Pure-logic tests for the shareholder-yield power-first proxy."""

from __future__ import annotations

import math
from typing import Final

import pytest

from scripts.measure_2903_power import ALL_CAP
from scripts.measure_2917_power import DP_UNIVERSE, active_returns, expected_months, validated_ni_active_returns

Month = tuple[int, int]
MONTH: Final[Month] = (1963, 7)


def _valid_sections() -> tuple[dict[Month, dict[str, float]], dict[Month, dict[str, float]]]:
    returns = {
        month: {"Lo 20": 1.0, "Qnt 2": 2.0, "Qnt 3": 3.0, "Qnt 4": 4.0, "Hi 20": 5.0} for month in expected_months()
    }
    counts = {
        month: {"Lo 20": 4.0, "Qnt 2": 3.0, "Qnt 3": 2.0, "Qnt 4": 1.0, "Hi 20": 1.0} for month in expected_months()
    }
    return returns, counts


def _valid_ni_sections() -> tuple[dict[Month, dict[str, float]], dict[Month, dict[str, float]]]:
    returns = {month: {column: 1.5 for column in ALL_CAP} for month in expected_months()}
    counts = {month: {column: 1.0 for column in ALL_CAP} for month in expected_months()}
    return returns, counts


def test_high_dividend_proxy_uses_the_count_weighted_full_universe() -> None:
    returns, counts = _valid_sections()

    assert active_returns(returns, counts, DP_UNIVERSE) == [(5.0 - 25.0 / 11.0) / 100] * len(expected_months())


def test_high_dividend_proxy_refuses_a_non_contiguous_header() -> None:
    returns, counts = _valid_sections()
    counts[MONTH] = dict(reversed(list(counts[MONTH].items())))

    with pytest.raises(SystemExit, match="contiguous"):
        active_returns(returns, counts, DP_UNIVERSE)


def test_high_dividend_proxy_refuses_an_empty_section() -> None:
    with pytest.raises(SystemExit, match="empty"):
        active_returns({}, {}, DP_UNIVERSE)


def test_high_dividend_proxy_refuses_a_non_finite_count() -> None:
    returns, counts = _valid_sections()
    counts[MONTH]["Lo 20"] = math.inf

    with pytest.raises(SystemExit, match="invalid count"):
        active_returns(returns, counts, DP_UNIVERSE)


def test_high_dividend_proxy_refuses_months_outside_the_pre_window_sequence() -> None:
    returns, counts = _valid_sections()
    returns.pop(MONTH)
    counts.pop(MONTH)

    with pytest.raises(SystemExit, match="contiguous pre-window"):
        active_returns(returns, counts, DP_UNIVERSE)


def test_high_dividend_proxy_refuses_a_post_window_month() -> None:
    returns, counts = _valid_sections()
    returns[(2013, 7)] = dict(returns[MONTH])
    counts[(2013, 7)] = dict(counts[MONTH])

    with pytest.raises(SystemExit, match="contiguous pre-window"):
        active_returns(returns, counts, DP_UNIVERSE)


def test_net_share_proxy_refuses_empty_or_non_finite_sections() -> None:
    with pytest.raises(SystemExit, match="empty"):
        validated_ni_active_returns({}, {})

    returns, counts = _valid_ni_sections()
    returns[MONTH]["< 0"] = math.inf

    with pytest.raises(SystemExit, match="non-finite"):
        validated_ni_active_returns(returns, counts)


def test_net_share_proxy_refuses_a_missing_pre_window_month() -> None:
    returns, counts = _valid_ni_sections()
    returns.pop(MONTH)
    counts.pop(MONTH)

    with pytest.raises(SystemExit, match="contiguous pre-window"):
        validated_ni_active_returns(returns, counts)
