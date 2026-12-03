"""#3612: the engine book replayed on each instrument's own closes (pure core, no DB)."""

from __future__ import annotations

from datetime import date
from decimal import Decimal

from app.services.engine_book_risk_replay import REPLAY_2008, REPLAY_2020, replay_book

P, T = date(2020, 2, 19), date(2020, 3, 23)


def test_scenario_dates_are_the_spy_peak_and_trough() -> None:
    assert (REPLAY_2008.peak, REPLAY_2008.trough) == (date(2007, 10, 9), date(2009, 3, 9))
    assert (REPLAY_2020.peak, REPLAY_2020.trough) == (P, T)


def test_a_covered_instrument_is_replayed_on_its_own_closes_not_beta() -> None:
    result = replay_book(P, T, {1: Decimal("0.5")}, {1: {P: Decimal("100"), T: Decimal("40")}}, {1: Decimal("-0.34")})
    assert result.replay_pct == Decimal("-30")  # 0.5 * (40/100 - 1) * 100
    assert result.covered_pct == Decimal("100")


def test_an_uncovered_instrument_uses_the_fallback_and_lowers_coverage() -> None:
    closes = {1: {P: Decimal("100"), T: Decimal("50")}}  # instrument 2 has no bars
    result = replay_book(P, T, {1: Decimal("0.3"), 2: Decimal("0.1")}, closes, {1: Decimal("-0.3"), 2: Decimal("-0.2")})
    assert result.replay_pct == Decimal("-17")  # 0.3 * -0.5 + 0.1 * -0.2 = -0.17
    assert result.covered_pct == Decimal("75")  # 0.3 / 0.4


def test_an_invalid_close_on_either_date_is_uncovered() -> None:
    for bad in (None, Decimal("0"), Decimal("NaN"), Decimal("-1")):
        closes = {1: {P: Decimal("100"), T: bad}}
        result = replay_book(P, T, {1: Decimal("1")}, closes, {1: Decimal("-0.1")})
        assert result.replay_pct == Decimal("-10")
        assert result.covered_pct == Decimal("0")


def test_a_short_gains_when_its_instrument_falls_and_loses_uncapped_when_it_rises() -> None:
    fall = replay_book(P, T, {1: Decimal("-0.2")}, {1: {P: Decimal("100"), T: Decimal("50")}}, {})
    assert fall.replay_pct == Decimal("10")
    rise = replay_book(P, T, {1: Decimal("-0.2")}, {1: {P: Decimal("100"), T: Decimal("400")}}, {})
    assert rise.replay_pct == Decimal("-60")


def test_a_total_loss_is_floored_at_minus_one_by_the_price() -> None:
    result = replay_book(P, T, {1: Decimal("1")}, {1: {P: Decimal("100"), T: Decimal("0.0001")}}, {})
    assert result.replay_pct > Decimal("-100")


def test_an_empty_or_fully_netted_book_replays_to_zero_and_is_fully_covered() -> None:
    for weights in ({}, {1: Decimal("0")}):
        result = replay_book(P, T, weights, {}, {})
        assert result.replay_pct == Decimal("0")
        assert result.covered_pct == Decimal("100")


def test_an_uncovered_instrument_without_a_fallback_is_refused_not_guessed() -> None:
    import pytest

    with pytest.raises(ValueError, match="no fallback"):
        replay_book(P, T, {1: Decimal("1")}, {}, {})
