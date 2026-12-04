"""Pure-logic tests for the shareholder-yield power-first proxy."""

from __future__ import annotations

from typing import Final

from scripts.measure_2917_power import DP_UNIVERSE, active_returns

Month = tuple[int, int]
MONTH: Final[Month] = (1963, 7)


def test_high_dividend_proxy_uses_the_count_weighted_full_universe() -> None:
    returns: dict[Month, dict[str, float]] = {
        MONTH: {"Lo 20": 1.0, "Qnt 2": 2.0, "Qnt 3": 3.0, "Qnt 4": 4.0, "Hi 20": 5.0}
    }
    counts: dict[Month, dict[str, float]] = {
        MONTH: {"Lo 20": 4.0, "Qnt 2": 3.0, "Qnt 3": 2.0, "Qnt 4": 1.0, "Hi 20": 1.0}
    }

    assert active_returns(returns, counts, DP_UNIVERSE) == [(5.0 - 25.0 / 11.0) / 100]


def test_high_dividend_proxy_refuses_a_non_contiguous_header() -> None:
    returns: dict[Month, dict[str, float]] = {
        MONTH: {"Lo 20": 1.0, "Qnt 2": 2.0, "Qnt 3": 3.0, "Qnt 4": 4.0, "Hi 20": 5.0}
    }
    counts: dict[Month, dict[str, float]] = {
        MONTH: {"Lo 20": 1.0, "Qnt 2": 1.0, "Qnt 3": 1.0, "Qnt 4": 1.0, "Hi 20": 1.0}
    }
    counts[MONTH] = dict(reversed(list(counts[MONTH].items())))

    try:
        active_returns(returns, counts, DP_UNIVERSE)
    except SystemExit as exc:
        assert "contiguous" in str(exc)
    else:
        raise AssertionError("expected header refusal")
