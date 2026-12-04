"""Shareholder-yield power-first statement from PRE-WINDOW French portfolios.

This does not construct or test the intended arm.  It reads only months before
the R6 window, using high dividend/price and net-share-issuance repurchasers as
separate published components of shareholder yield.  Each proxy is measured
against its own count-weighted full-universe control.
"""

from __future__ import annotations

import argparse
import math
import statistics
from pathlib import Path
from typing import Final

from scripts.measure_2902_power import EDGES, MISSING, T_BARS, WINDOW_YEARS, expected_months, power, read_section
from scripts.measure_2903_power import ALL_CAP
from scripts.measure_2903_power import active_returns as ni_active_returns

DP_UNIVERSE: Final = ("Lo 20", "Qnt 2", "Qnt 3", "Qnt 4", "Hi 20")


def active_returns(
    returns: dict[tuple[int, int], dict[str, float]],
    counts: dict[tuple[int, int], dict[str, float]],
    universe: tuple[str, ...],
) -> list[float]:
    """Highest-D/P member minus the count-weighted universe, in decimal returns."""
    if not returns or not counts:
        raise SystemExit("return or count section is empty")
    # read_section enforces this too; retain it here for direct callers of this pure helper.
    if set(returns) != set(expected_months()) or set(counts) != set(expected_months()):
        raise SystemExit("sections are not the contiguous pre-window sequence")
    for section in (returns, counts):
        header = tuple(next(iter(section.values())))
        start = header.index(universe[0]) if universe[0] in header else -1
        if start < 0 or header[start : start + len(universe)] != universe:
            raise SystemExit(f"universe {universe} is not a contiguous header run")
    if set(returns) != set(counts):
        raise SystemExit("return and count sections have different months")
    out: list[float] = []
    for month in sorted(returns):
        r, n = returns[month], counts[month]
        if any(
            r[column] in MISSING
            or not math.isfinite(r[column])
            or not math.isfinite(n[column])
            or n[column] <= 0
            or n[column] != int(n[column])
            for column in universe
        ):
            raise SystemExit(f"missing return or invalid count at {month}")
        control = sum(r[column] * n[column] for column in universe) / sum(n[column] for column in universe)
        out.append((r[universe[-1]] - control) / 100)
    return out


def validated_ni_active_returns(
    returns: dict[tuple[int, int], dict[str, float]], counts: dict[tuple[int, int], dict[str, float]]
) -> list[float]:
    """Apply the D/P reader's boundary guards before the shared NI calculation."""
    if not returns or not counts:
        raise SystemExit("return or count section is empty")
    if set(returns) != set(expected_months()) or set(counts) != set(expected_months()):
        raise SystemExit("sections are not the contiguous pre-window sequence")
    if any(
        not math.isfinite(value) for section in (returns, counts) for row in section.values() for value in row.values()
    ):
        raise SystemExit("return or count section contains non-finite values")
    return ni_active_returns(returns, counts, ALL_CAP)


def _print_proxy(label: str, active: list[float]) -> None:
    te = statistics.stdev(active) * math.sqrt(12)
    print(f"{label}: TE={te:.4f}")
    for edge in EDGES:
        for years in WINDOW_YEARS:
            cells = ", ".join(f"t>{bar} {power(edge, te, years, bar):.4f}" for bar in T_BARS)
            print(f"  edge {edge:.4f} (IR {edge / te:.4f}) over {years:.3f}y: power {cells}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dp", type=Path, required=True)
    parser.add_argument("--dp-sha256", required=True)
    parser.add_argument("--ni", type=Path, required=True)
    parser.add_argument("--ni-sha256", required=True)
    args = parser.parse_args()

    dp = active_returns(
        read_section(args.dp, args.dp_sha256, "Equal Weighted Returns -- Monthly"),
        read_section(args.dp, args.dp_sha256, "Number of Firms in Portfolios"),
        DP_UNIVERSE,
    )
    ni = validated_ni_active_returns(
        read_section(args.ni, args.ni_sha256, "Equal Weighted Returns -- Monthly"),
        read_section(args.ni, args.ni_sha256, "Number of Firms in Portfolios"),
    )
    months = expected_months()
    print(f"pre-window months {months[0]}..{months[-1]} n={len(months)}")
    _print_proxy("high dividend/price", dp)
    _print_proxy("net-share repurchasers", ni)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
