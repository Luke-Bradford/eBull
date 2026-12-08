"""#3740 slice 5: the forward report's grid, lifecycle and verdict order, on synthetic months only."""

from __future__ import annotations

import numpy as np
import pytest

from app.services.factor_book_path import Month
from scripts.report_3609_baselines import FACTOR_REGRESSORS
from scripts.report_3740_forward import (
    ACCRUAL_GAP_LIMIT,
    FORWARD_MONTHS,
    ForwardError,
    accrual_refusal,
    check_grid,
    forward_grid,
    g1_forward,
    verdict,
)


def test_the_grid_is_24_formations_and_the_24_holding_months_after_them() -> None:
    formations, holding = forward_grid((2026, 12))
    assert len(formations) == len(holding) == FORWARD_MONTHS
    assert formations[0] == (2026, 12)
    assert formations[-1] == (2028, 11)
    assert holding[0] == (2027, 1)
    assert holding[-1] == (2028, 12)


def test_a_path_whose_formations_differ_from_the_grid_refuses() -> None:
    formations, _ = forward_grid((2026, 12))
    check_grid(formations, (2026, 12))
    with pytest.raises(ForwardError, match="grid"):
        check_grid(formations[1:], (2026, 12))


def test_the_third_missed_formation_refuses_the_trial_at_that_month() -> None:
    formations, _ = forward_grid((2026, 12))
    statuses = dict.fromkeys(formations, "formation_captured")
    assert accrual_refusal(statuses) is None
    missed = [formations[2], formations[5], formations[9]]
    for m in missed[:2]:
        statuses[m] = "formation_missed:SESSION_MISSING"
    assert accrual_refusal(statuses) is None
    statuses[missed[2]] = "formation_missed:PRICE_INVALID"
    assert ACCRUAL_GAP_LIMIT == 3
    assert accrual_refusal(statuses) == ("ACCRUAL_GAPS", missed[2])


def _forward(loading: float, seed: int) -> tuple[dict[Month, float], dict[str, dict[Month, float]], list[Month]]:
    rng = np.random.default_rng(seed)
    _, months = forward_grid((2026, 12))
    names = (*FACTOR_REGRESSORS, "RF")
    factors = {n: dict(zip(months, rng.normal(0.0, 0.03, len(months)).tolist(), strict=True)) for n in names}
    returns = {
        m: factors["RF"][m] + factors["Mkt-RF"][m] + loading * factors["HML"][m] + rng.normal(0.0, 0.002)
        for m in months
    }
    return returns, factors, list(months)


def test_g1_reads_each_intended_loading_against_its_frozen_bar_not_a_normal_quantile() -> None:
    returns, factors, months = _forward(0.8, seed=3)
    passed = g1_forward(returns, factors, months, bars={"HML": 2.0})
    assert passed.passed
    strict = g1_forward(returns, factors, months, bars={"HML": 1e6})
    assert not strict.passed
    assert strict.failing == ("HML",)


def test_a_bar_for_a_loading_g1_does_not_fit_refuses_as_a_forward_error() -> None:
    returns, factors, months = _forward(0.8, seed=3)
    with pytest.raises(ForwardError, match="NOT_A_FACTOR"):
        g1_forward(returns, factors, months, bars={"NOT_A_FACTOR": 2.0})


def test_the_verdict_order_puts_refusals_before_insufficient_before_g1_before_g2() -> None:
    assert verdict(refusal="ACCRUAL_GAPS", insufficient=True, g1_passed=False, g2_failing=("B1",), turnover=True) == (
        "REFUSED",
        "ACCRUAL_GAPS",
    )
    assert verdict(refusal=None, insufficient=True, g1_passed=False, g2_failing=(), turnover=False) == (
        "INSUFFICIENT",
        "",
    )
    refused = verdict(
        refusal=None, insufficient=False, g1_passed=False, g2_failing=(), turnover=False, g1_refusal="rank_deficient"
    )
    assert refused == ("G1_REFUSED", "rank_deficient")
    assert verdict(refusal=None, insufficient=False, g1_passed=False, g2_failing=(), turnover=False) == (
        "FAIL",
        "G1",
    )
    assert verdict(refusal=None, insufficient=False, g1_passed=True, g2_failing=("B1",), turnover=False) == (
        "FAIL",
        "G2 vs B1",
    )
    assert verdict(refusal=None, insufficient=False, g1_passed=True, g2_failing=(), turnover=True) == (
        "FAIL",
        "TURNOVER_BENEFIT_UNSHOWN",
    )
    assert verdict(refusal=None, insufficient=False, g1_passed=True, g2_failing=(), turnover=False) == ("PASS", "")
