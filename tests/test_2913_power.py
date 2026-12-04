"""Pure-logic tests for the #2913 short-interest power-first script. No DB."""

from __future__ import annotations

import math

from scripts.measure_2902_power import power
from scripts.measure_2913_power import (
    EDGE,
    FLAG_FRACTION,
    exclusion_tracking_error,
    max_spread_sd_monthly,
    min_detectable_edge,
)


def test_min_detectable_edge_is_half_power() -> None:
    te = exclusion_tracking_error(0.1, 0.05)
    edge = min_detectable_edge(te, 3.0, 3.0)
    assert math.isclose(power(edge, te, 3.0, 3.0), 0.5)


def test_max_spread_sd_is_the_half_power_boundary() -> None:
    sd = max_spread_sd_monthly(EDGE, 38 / 12, 3.0, FLAG_FRACTION)
    te = exclusion_tracking_error(FLAG_FRACTION, sd)
    assert math.isclose(power(EDGE, te, 38 / 12, 3.0), 0.5)


def test_declared_edge_fails_gate_for_realistic_spreads() -> None:
    for sd in (0.03, 0.05, 0.08):
        te = exclusion_tracking_error(FLAG_FRACTION, sd)
        assert power(EDGE, te, 38 / 12, 3.0) < 0.5
