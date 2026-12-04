"""#2910 defensive-equity (betting against beta) power-first statement, from PRE-WINDOW published data only.

Queue rule 1 (#2437): before an arm is declared, power at the smallest worthwhile net edge must be shown >= 0.5.
Same method and window as ``scripts.measure_2902_power`` (whose reader this reuses, so every month on or after
2013-07 is discarded before any value is used). Source: Kenneth French's ``Portfolios_Formed_on_BETA`` (CRSP,
equal-weight, formed each June on 60-month Scholes-Williams beta, so the formation is annual and the turnover low).

Proxies, each against the firm-count-weighted average of the equal-weight portfolios that partition the universe
(the monthly-rebalanced equal-weight universe):

- ``low-beta quintile``: ``Lo 20`` against the five beta quintiles.
- ``low-beta decile``: ``Lo 10`` against the ten beta deciles.

Besides power, the readout the ticket asks for: skewness, excess kurtosis, worst month and maximum drawdown of the
arm, of the control, and of their difference, because the leading counter-explanation is that the premium is paid
for in tail risk.

Usage::

    uv run python -m scripts.measure_2910_power --beta <Portfolios_Formed_on_BETA_CSV.zip> --beta-sha256 <sha>
"""

from __future__ import annotations

import argparse
import math
import statistics
from pathlib import Path
from typing import Final

from scripts.measure_2902_power import EDGES, MISSING, T_BARS, WINDOW_YEARS, expected_months, power, read_section

QUINTILES: Final = ("Lo 20", "Qnt 2", "Qnt 3", "Qnt 4", "Hi 20")
DECILES: Final = ("Lo 10", "Dec 2", "Dec 3", "Dec 4", "Dec 5", "Dec 6", "Dec 7", "Dec 8", "Dec 9", "Hi 10")
RETURNS_TITLE: Final = "Equal Weighted Returns -- Monthly"
COUNTS_TITLE: Final = "Number of Firms in Portfolios"


def skewness(series: list[float]) -> float:
    """Population skewness (third standardised moment)."""
    mean = statistics.fmean(series)
    sd = statistics.pstdev(series)
    return statistics.fmean((x - mean) ** 3 for x in series) / sd**3


def excess_kurtosis(series: list[float]) -> float:
    mean = statistics.fmean(series)
    sd = statistics.pstdev(series)
    return statistics.fmean((x - mean) ** 4 for x in series) / sd**4 - 3.0


def max_drawdown(series: list[float]) -> float:
    """Largest peak-to-trough fall of the compounded wealth path, as a positive fraction."""
    wealth = peak = 1.0
    worst = 0.0
    for r in series:
        wealth *= 1.0 + r
        peak = max(peak, wealth)
        worst = max(worst, 1.0 - wealth / peak)
    return worst


def arm_and_control(
    returns: dict[tuple[int, int], dict[str, float]],
    counts: dict[tuple[int, int], dict[str, float]],
    universe: tuple[str, ...],
) -> tuple[list[float], list[float]]:
    """Monthly arm (the universe's first member) and count-weighted control returns, as fractions. The universe
    must be a contiguous run of both sections' header (the quintiles and deciles share one file), so a
    wrong-but-existing column refuses instead of silently re-weighting the control."""
    for section in (returns, counts):
        header = list(next(iter(section.values())))
        start = header.index(universe[0]) if universe[0] in header else -1
        if start < 0 or tuple(header[start : start + len(universe)]) != universe:
            raise SystemExit(f"universe {universe} is not a contiguous header run")
    if all(v == int(v) for row in returns.values() for v in row.values()):
        raise SystemExit("every return is an integer: a count section was read as returns")
    arm: list[float] = []
    control: list[float] = []
    for month in expected_months():
        r, n = returns[month], counts[month]
        if any(r[c] in MISSING or n[c] <= 0 or n[c] != int(n[c]) for c in universe):
            raise SystemExit(f"missing return or invalid count at {month}")
        arm.append(r[universe[0]] / 100.0)
        control.append(sum(r[c] * n[c] for c in universe) / sum(n[c] for c in universe) / 100.0)
    return arm, control


def tail_readout(arm: list[float], control: list[float]) -> dict[str, float]:
    diff = [a - c for a, c in zip(arm, control, strict=True)]
    return {
        "arm_skew": skewness(arm),
        "control_skew": skewness(control),
        "diff_skew": skewness(diff),
        "arm_excess_kurtosis": excess_kurtosis(arm),
        "control_excess_kurtosis": excess_kurtosis(control),
        "arm_worst_month": min(arm),
        "control_worst_month": min(control),
        "arm_max_drawdown": max_drawdown(arm),
        "control_max_drawdown": max_drawdown(control),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--beta", type=Path, required=True)
    parser.add_argument("--beta-sha256", required=True)
    args = parser.parse_args()

    returns = read_section(args.beta, args.beta_sha256, RETURNS_TITLE)
    counts = read_section(args.beta, args.beta_sha256, COUNTS_TITLE)
    months = expected_months()
    print(f"pre-window months {months[0]}..{months[-1]} n={len(months)}")
    for years in WINDOW_YEARS:
        for bar in T_BARS:
            print(f"window {years:.3f} years t>{bar}: information ratio for 50% power {bar / math.sqrt(years):.4f}")
    for label, universe in (("low-beta quintile", QUINTILES), ("low-beta decile", DECILES)):
        arm, control = arm_and_control(returns, counts, universe)
        active = [a - c for a, c in zip(arm, control, strict=True)]
        te = statistics.stdev(active) * math.sqrt(12)
        mean = statistics.fmean(active) * 12
        print(f"{label}: TE={te:.4f} gross_mean={mean:.4f} gross_IR={mean / te:.4f}")
        for edge in (*EDGES, mean):
            for years in WINDOW_YEARS:
                cells = ", ".join(f"t>{bar} {power(edge, te, years, bar):.4f}" for bar in T_BARS)
                print(f"  edge {edge:.4f} (IR {edge / te:.4f}) over {years:.3f}y: power {cells}")
        for name, value in tail_readout(arm, control).items():
            print(f"  tail {name}: {value:.4f}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
