"""#2913 short-interest exclusion screen: power-first statement, from committed #3621 numbers only.

Queue rule 1 (#2437): before an arm is declared, power at the smallest worthwhile net edge must be shown >= 0.5 at
the bar. No FINRA short-interest history exists before 2021-06 (the free file's June 2021 format change, #3621 slice
5), so no pre-window proxy like French's portfolios is available. The statement is therefore parametric: it derives
what tracking error an exclusion of a fraction ``p`` of the universe must have for the declared edge to reach the bar
over the covered window, then compares that to what a ``p`` exclusion can plausibly have.

An exclusion screen holds the universe minus the flagged fraction ``p``. Its active return against the full universe
is ``-p * (r_flagged - r_rest)``, so its tracking error is ``p * sd(r_flagged - r_rest)``.

Usage::

    uv run python -m scripts.measure_2913_power
"""

from __future__ import annotations

import math
from typing import Final

from scripts.measure_2902_power import T_BARS, power

EDGE: Final = 0.015  # 1.5%/yr net, the rule's example edge for a long-only selection arm
FLAG_FRACTION: Final = 327 / 3296.5  # #3621 slice 5 premise 3: median flagged / admitted, SIR decile
# #3621 slice 5: SI flags from formation 2021-06 .. 2024-07, held to 2024-08 .. 2024-09-27
WINDOW_MONTHS: Final = (38, 39)
# Monthly sd of a decile-minus-rest spread, as assumptions: 3% would be below the market's own monthly sd.
SPREAD_SD_MONTHLY: Final = (0.03, 0.05, 0.08)
OBSERVED_STAGE_B_DELTA_G: Final = 0.0154  # #3621 v2 verdicts, si|all, worst case, base cost, per year


def min_detectable_edge(tracking_error: float, years: float, t_bar: float) -> float:
    """Annual edge at which expected t equals the bar (power 0.5)."""
    return t_bar * tracking_error / math.sqrt(years)


def exclusion_tracking_error(fraction: float, spread_sd_monthly: float) -> float:
    """Annual TE of excluding ``fraction`` of the universe, IID months."""
    return fraction * spread_sd_monthly * math.sqrt(12)


def max_spread_sd_monthly(edge: float, years: float, t_bar: float, fraction: float) -> float:
    """Largest monthly flagged-minus-rest sd for which ``edge`` still has power >= 0.5."""
    return edge * math.sqrt(years) / t_bar / fraction / math.sqrt(12)


def main() -> int:
    for months in WINDOW_MONTHS:
        years = months / 12
        for t_bar in T_BARS:
            print(
                f"window {months} months t>{t_bar}: max spread sd for 50% power at {EDGE:.3%}/yr "
                f"{max_spread_sd_monthly(EDGE, years, t_bar, FLAG_FRACTION):.4f}/month"
            )
            for sd in SPREAD_SD_MONTHLY:
                te = exclusion_tracking_error(FLAG_FRACTION, sd)
                mde = min_detectable_edge(te, years, t_bar)
                p_declared = power(EDGE, te, years, t_bar)
                p_observed = power(OBSERVED_STAGE_B_DELTA_G, te, years, t_bar)
                print(
                    f"  spread sd {sd:.2f}/month: TE {te:.4f}, min detectable {mde:.4f}/yr, "
                    f"power at {EDGE:.3%} {p_declared:.4f}, at observed {OBSERVED_STAGE_B_DELTA_G:.3%} {p_observed:.4f}"
                )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
