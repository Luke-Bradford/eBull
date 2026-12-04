"""#2916 cross-sectional momentum (12-1, volatility-scaled) power-first statement, from PRE-WINDOW published data only.

Queue rule 1 (#2437): before an arm is declared, power at the smallest worthwhile net edge must be shown >= 0.5.
Same method and window as ``scripts.measure_2902_power`` (whose reader this reuses, so every month on or after
2013-07 is discarded before any value is used). Source: Kenneth French's ``10_Portfolios_Prior_12_2`` (CRSP,
equal-weight, deciles on the 12-1 return, formed every month, so its turnover is higher than the quarterly arm's).

Proxies, each against the firm-count-weighted average of the ten deciles (the equal-weight universe):

- ``winner decile``: ``Hi PRIOR`` (unscaled).
- ``winner quintile``: ``PRIOR 9`` + ``Hi PRIOR``, count-weighted (unscaled).
- ``vol-scaled winner decile``: arm weight w and control weight 1 - w, so the active return is w x (arm - control),
  with w = min(1, sigma_target / sigma_arm), sigma_arm the stdev of the arm's own previous 6 monthly returns and
  sigma_target the stdev of its previous 36. Long-only and unlevered (w <= 1); the first 36 months are burn-in.

Readout the ticket asks for: worst month and maximum drawdown of the active series, and the winner / loser decile
return through the 2009 rebound (the ticket's crash), for the unscaled and scaled arm.

Usage::

    uv run python -m scripts.measure_2916_power --mom <10_Portfolios_Prior_12_2_CSV.zip> --mom-sha256 <sha>
"""

from __future__ import annotations

import argparse
import math
import statistics
from pathlib import Path
from typing import Final

from scripts.measure_2902_power import EDGES, MISSING, T_BARS, WINDOW_YEARS, expected_months, power, read_section

DECILES: Final = (
    "Lo PRIOR",
    "PRIOR 2",
    "PRIOR 3",
    "PRIOR 4",
    "PRIOR 5",
    "PRIOR 6",
    "PRIOR 7",
    "PRIOR 8",
    "PRIOR 9",
    "Hi PRIOR",
)
QUINTILE_TOP: Final = DECILES[-2:]
RETURNS_TITLE: Final = "Average Equal Weighted Returns -- Monthly"
COUNTS_TITLE: Final = "Number of Firms in Portfolios"
SHORT_WINDOW: Final = 6
LONG_WINDOW: Final = 36
REBOUND: Final = ((2009, 3), (2009, 4), (2009, 5))


def max_drawdown(series: list[float]) -> float:
    """Largest peak-to-trough fall of the compounded path, as a positive fraction."""
    wealth = peak = 1.0
    worst = 0.0
    for r in series:
        wealth *= 1.0 + r
        peak = max(peak, wealth)
        worst = max(worst, 1.0 - wealth / peak)
    return worst


def compound(series: list[float]) -> float:
    out = 1.0
    for r in series:
        out *= 1.0 + r
    return out - 1.0


def decile_series(
    returns: dict[tuple[int, int], dict[str, float]],
    counts: dict[tuple[int, int], dict[str, float]],
) -> tuple[dict[str, list[float]], list[float]]:
    """Each decile's monthly return (fractions) and the count-weighted control. Refuses a header that is not the
    ten deciles in order, a missing return, or a section of integers read as returns."""
    for section in (returns, counts):
        if tuple(next(iter(section.values()))) != DECILES:
            raise SystemExit("header is not the ten momentum deciles in order")
    if all(v == int(v) for row in returns.values() for v in row.values()):
        raise SystemExit("every return is an integer: a count section was read as returns")
    deciles: dict[str, list[float]] = {d: [] for d in DECILES}
    control: list[float] = []
    for month in expected_months():
        r, n = returns[month], counts[month]
        if any(r[d] in MISSING or n[d] <= 0 or n[d] != int(n[d]) for d in DECILES):
            raise SystemExit(f"missing return or invalid count at {month}")
        for d in DECILES:
            deciles[d].append(r[d] / 100.0)
        control.append(sum(r[d] * n[d] for d in DECILES) / sum(n[d] for d in DECILES) / 100.0)
    return deciles, control


def quintile_top(
    returns: dict[tuple[int, int], dict[str, float]], counts: dict[tuple[int, int], dict[str, float]]
) -> list[float]:
    return [
        sum(returns[m][d] * counts[m][d] for d in QUINTILE_TOP) / sum(counts[m][d] for d in QUINTILE_TOP) / 100.0
        for m in expected_months()
    ]


def scale_weights(arm: list[float]) -> list[float | None]:
    """w_t = min(1, stdev(arm[t-36:t]) / stdev(arm[t-6:t])) from returns strictly before t; None in burn-in."""
    out: list[float | None] = []
    for t in range(len(arm)):
        if t < LONG_WINDOW:
            out.append(None)
            continue
        short = statistics.stdev(arm[t - SHORT_WINDOW : t])
        out.append(min(1.0, statistics.stdev(arm[t - LONG_WINDOW : t]) / short) if short > 0 else 1.0)
    return out


def scaled_active(arm: list[float], control: list[float]) -> list[float]:
    """Active return w x (arm - control) after burn-in, with w from the arm's own past only."""
    weights = scale_weights(arm)
    return [w * (a - c) for w, a, c in zip(weights, arm, control, strict=True) if w is not None]


def summarise(label: str, active: list[float]) -> None:
    te = statistics.stdev(active) * math.sqrt(12)
    mean = statistics.fmean(active) * 12
    print(f"{label}: months={len(active)} TE={te:.4f} gross_mean={mean:.4f} gross_IR={mean / te:.4f}")
    for edge in (*EDGES, mean):
        for years in WINDOW_YEARS:
            cells = ", ".join(f"t>{bar} {power(edge, te, years, bar):.4f}" for bar in T_BARS)
            print(f"  edge {edge:.4f} (IR {edge / te:.4f}) over {years:.3f}y: power {cells}")
    print(f"  active worst_month {min(active):.4f} max_drawdown {max_drawdown(active):.4f}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--mom", type=Path, required=True)
    parser.add_argument("--mom-sha256", required=True)
    args = parser.parse_args()

    returns = read_section(args.mom, args.mom_sha256, RETURNS_TITLE)
    counts = read_section(args.mom, args.mom_sha256, COUNTS_TITLE)
    deciles, control = decile_series(returns, counts)
    months = expected_months()
    print(f"pre-window months {months[0]}..{months[-1]} n={len(months)}")
    for years in WINDOW_YEARS:
        for bar in T_BARS:
            print(f"window {years:.3f} years t>{bar}: information ratio for 50% power {bar / math.sqrt(years):.4f}")
    winner, loser = deciles["Hi PRIOR"], deciles["Lo PRIOR"]
    summarise("winner decile (unscaled)", [a - c for a, c in zip(winner, control, strict=True)])
    summarise(
        "winner quintile (unscaled)", [a - c for a, c in zip(quintile_top(returns, counts), control, strict=True)]
    )
    summarise("vol-scaled winner decile", scaled_active(winner, control))
    idx = [months.index(m) for m in REBOUND]
    print(
        "2009-03..05 compounded: "
        f"loser {compound([loser[i] for i in idx]):.4f} winner {compound([winner[i] for i in idx]):.4f} "
        f"control {compound([control[i] for i in idx]):.4f}"
    )
    weights = scale_weights(winner)
    print(f"2009-03..05 scale weights: {[round(weights[i] or 0.0, 3) for i in idx]}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
