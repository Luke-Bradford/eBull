"""Pure-logic tests for the #2916 power-first script. No DB.

Pinned: the decile/control construction, and the volatility scaling (past-only, unlevered, burn-in). The pre-window
parser is #2902's and tested there.
"""

from __future__ import annotations

import pytest

from scripts.measure_2902_power import expected_months
from scripts.measure_2916_power import (
    DECILES,
    LONG_WINDOW,
    compound,
    decile_series,
    max_drawdown,
    scale_weights,
    scaled_active,
)


def _section(values: dict[str, float]) -> dict[tuple[int, int], dict[str, float]]:
    return {month: dict(values) for month in expected_months()}


class TestDecileSeries:
    def test_control_is_count_weighted_and_arm_is_top_decile(self) -> None:
        returns = _section({d: float(i) + 0.5 for i, d in enumerate(DECILES)})
        counts = _section({d: 100.0 for d in DECILES})
        deciles, control = decile_series(returns, counts)
        assert deciles["Hi PRIOR"][0] == pytest.approx(0.095)
        assert control[0] == pytest.approx(0.05)  # mean of 0.5..9.5 percent

    def test_wrong_header_refuses(self) -> None:
        with pytest.raises(SystemExit):
            decile_series(_section({"Lo PRIOR": 1.5, "Hi PRIOR": 2.5}), _section({"Lo PRIOR": 5.0, "Hi PRIOR": 5.0}))


class TestVolScaling:
    def test_burn_in_has_no_weight(self) -> None:
        w = scale_weights([0.01, -0.01] * 40)
        assert all(x is None for x in w[:LONG_WINDOW])
        assert all(x is not None for x in w[LONG_WINDOW:])

    def test_quiet_after_turbulence_is_capped_at_one_not_levered(self) -> None:
        w = scale_weights([0.1, -0.1] * 15 + [0.001, -0.001] * 15)
        assert w[-1] == 1.0

    def test_turbulence_cuts_exposure_and_uses_only_the_past(self) -> None:
        calm = [0.01, -0.01] * 30
        shock = [0.2, -0.2, 0.2, -0.2, 0.2, -0.2]
        w = scale_weights(calm + shock + [0.01])
        assert w[len(calm)] == pytest.approx(w[len(calm) - 1])  # the shock month itself is not yet seen
        after = w[len(calm) + len(shock)]
        assert after is not None
        assert after < 0.5  # after six violent months exposure is cut

    def test_scaled_active_is_weight_times_active(self) -> None:
        arm = [0.1, -0.1] * 15 + [0.001, -0.001] * 15
        control = [0.0] * len(arm)
        out = scaled_active(arm, control)
        assert len(out) == len(arm) - LONG_WINDOW
        assert out[0] == pytest.approx(arm[LONG_WINDOW])  # w = 1 in the quiet tail


class TestPathStatistics:
    def test_drawdown_and_compound(self) -> None:
        assert max_drawdown([1.0, -0.5, -0.5]) == pytest.approx(0.75)
        assert compound([0.1, 0.1]) == pytest.approx(0.21)
