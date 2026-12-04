"""Pure-logic tests for the #2910 power-first script. No DB.

The verdict rests on the arm/control split (the control must be the count-weighted universe, the arm its first
member) and on the tail statistics, so those are what is pinned. The pre-window parser is #2902's and tested there.
"""

from __future__ import annotations

import math

import pytest

from scripts.measure_2902_power import expected_months
from scripts.measure_2910_power import (
    DECILES,
    QUINTILES,
    arm_and_control,
    excess_kurtosis,
    max_drawdown,
    skewness,
    tail_readout,
)


def _section(values: dict[str, float]) -> dict[tuple[int, int], dict[str, float]]:
    return {month: dict(values) for month in expected_months()}


class TestArmAndControl:
    def test_arm_is_first_member_and_control_is_count_weighted(self) -> None:
        returns = _section({"Lo 20": 1.5, "Qnt 2": 2.5, "Qnt 3": 3.5, "Qnt 4": 4.5, "Hi 20": 5.5})
        counts = _section({"Lo 20": 100.0, "Qnt 2": 100.0, "Qnt 3": 100.0, "Qnt 4": 100.0, "Hi 20": 200.0})
        arm, control = arm_and_control(returns, counts, QUINTILES)
        assert arm[0] == pytest.approx(0.015)
        # (1.5+2.5+3.5+4.5)*100 + 5.5*200 = 2300 over 600 firms = 3.8333%
        assert control[0] == pytest.approx(0.0383333, abs=1e-6)

    def test_wrong_header_run_refuses(self) -> None:
        returns = _section({"Lo 10": 1.5, "Dec 2": 2.5})
        counts = _section({"Lo 10": 10.0, "Dec 2": 10.0})
        with pytest.raises(SystemExit):
            arm_and_control(returns, counts, DECILES)


class TestTailStatistics:
    def test_symmetric_series_has_zero_skew(self) -> None:
        assert skewness([-2.0, -1.0, 0.0, 1.0, 2.0]) == pytest.approx(0.0)

    def test_left_tail_is_negative_skew(self) -> None:
        assert skewness([0.01] * 20 + [-0.30]) < -1.0

    def test_normal_like_kurtosis_is_near_zero_and_fat_tails_positive(self) -> None:
        assert excess_kurtosis([-1.0, 1.0] * 50) == pytest.approx(-2.0)
        assert excess_kurtosis([0.0] * 98 + [10.0, -10.0]) > 10.0

    def test_max_drawdown_is_peak_to_trough_of_the_compounded_path(self) -> None:
        # up 100%, down 50%, down 50%: peak 2.0, trough 0.5 -> 75%
        assert max_drawdown([1.0, -0.5, -0.5]) == pytest.approx(0.75)
        assert max_drawdown([0.1, 0.1]) == 0.0

    def test_tail_readout_reports_worst_month_of_each_leg(self) -> None:
        arm = [0.01, -0.20, 0.02, 0.03]
        control = [0.0, -0.10, 0.01, 0.02]
        out = tail_readout(arm, control)
        assert out["arm_worst_month"] == -0.20
        assert out["control_worst_month"] == -0.10
        assert math.isfinite(out["diff_skew"])
