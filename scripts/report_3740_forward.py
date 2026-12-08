"""#3740 slice 5: the forward report's grid, lifecycle and verdict order (step 2's report generalised).

Spec: ``docs/research/2026-10-10-3740-step3-vw-book.md`` §"Forward accrual" (grid and endpoints), §"Decision rule"
and §"Lifecycle and verdict table". Pure functions; fixture tests only. Nothing here reads a capture or a return: the
accrual has not started (slice F's dry run has not passed), and these functions run only in the verdict run, after
the 24th holding month's inputs are bound (invariant 7).

What step 2's report does not already cover:

* **The forward grid** (:func:`forward_grid`, :func:`check_grid`): formations M_0 .. M_23 and holding months
  M_0 + 1 .. M_0 + 24, fixed at the declaration. A path on any other grid refuses, as step 2's ``STAGE_GRIDS``.
* **The accrual limit** (:func:`accrual_refusal`): the third missed formation is terminal ``ACCRUAL_GAPS``.
* **G1 with frozen bars** (:func:`g1_forward`): step 2's G1 regression and refusals, each intended loading's t read
  against its bar from the plan file (premise 5), not z(0.95).
* **The verdict order** (:func:`verdict`): ``REFUSED``, ``INSUFFICIENT``, G1, G2, the turnover veto, ``PASS``. G2
  itself is step 2's (:func:`scripts.report_3609_step2_verdict.log_growth` and ``G2Result``); value weighting, caps
  and cash are already in the path (:mod:`app.services.vw_factor_book_path`).
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Final

from app.services.factor_book_path import Month, next_month
from scripts.report_3609_step2_verdict import g1

FORWARD_MONTHS: Final = 24
#: §"Lifecycle and verdict table": a third missed formation stops the accrual.
ACCRUAL_GAP_LIMIT: Final = 3
MISSED_PREFIX: Final = "formation_missed"


class ForwardError(RuntimeError):
    """A forward path that is not the declared one (a ``ReportError`` in step 2's terms)."""


def forward_grid(m0: Month) -> tuple[tuple[Month, ...], tuple[Month, ...]]:
    """(formations M_0 .. M_23, holding months M_0 + 1 .. M_0 + 24)."""
    formations = [m0]
    while len(formations) < FORWARD_MONTHS:
        formations.append(next_month(formations[-1]))
    return tuple(formations), tuple(next_month(m) for m in formations)


def check_grid(formations: Sequence[Month], m0: Month) -> None:
    expected, _ = forward_grid(m0)
    if tuple(formations) != expected:
        raise ForwardError(f"the path's formations are not the declared grid {expected[0]} .. {expected[-1]}")


def accrual_refusal(statuses: Mapping[Month, str]) -> tuple[str, Month] | None:
    """``("ACCRUAL_GAPS", month)`` at the third missed formation, in month order; ``None`` before it."""
    missed = 0
    for month in sorted(statuses):
        if statuses[month].startswith(MISSED_PREFIX):
            missed += 1
            if missed == ACCRUAL_GAP_LIMIT:
                return "ACCRUAL_GAPS", month
    return None


@dataclass(frozen=True)
class G1Forward:
    refusal: str | None
    t_stats: Mapping[str, float]
    #: Intended loadings whose t is not above their bar.
    failing: tuple[str, ...]

    @property
    def passed(self) -> bool:
        return self.refusal is None and not self.failing


def g1_forward(
    returns: Mapping[Month, float],
    factors: Mapping[str, Mapping[Month, float]],
    months: Sequence[Month],
    bars: Mapping[str, float],
) -> G1Forward:
    """Step 2's G1 regression on the forward months; each loading in ``bars`` must have t above its bar."""
    result = g1(returns, factors, months)
    if result.refusal is not None:
        return G1Forward(result.refusal, {}, tuple(bars))
    unfitted = sorted(set(bars) - set(result.t_stats))
    if unfitted:
        raise ForwardError(f"G1 fits no loading for the frozen bars {unfitted}")
    ts = {name: result.t_stats[name] for name in bars}
    return G1Forward(None, ts, tuple(name for name, bar in bars.items() if not ts[name] > bar))


def verdict(
    *,
    refusal: str | None,
    insufficient: bool,
    g1_passed: bool,
    g2_failing: Sequence[str],
    turnover: bool,
    g1_refusal: str | None = None,
) -> tuple[str, str]:
    """(status, reason) in the table's order. ``g1_refusal`` is G1's numerical refusal in either arm; ``g2_failing``
    names the comparators not beaten ("B1", "control median"); ``turnover`` is the veto (a forward formation above 50%
    one-way turnover in either arm)."""
    if refusal is not None:
        return "REFUSED", refusal
    if insufficient:
        return "INSUFFICIENT", ""
    if g1_refusal is not None:
        return "G1_REFUSED", g1_refusal
    if not g1_passed:
        return "FAIL", "G1"
    if g2_failing:
        return "FAIL", "; ".join(f"G2 vs {name}" for name in g2_failing)
    if turnover:
        return "FAIL", "TURNOVER_BENEFIT_UNSHOWN"
    return "PASS", ""


__all__ = [
    "ACCRUAL_GAP_LIMIT",
    "FORWARD_MONTHS",
    "ForwardError",
    "G1Forward",
    "accrual_refusal",
    "check_grid",
    "forward_grid",
    "g1_forward",
    "verdict",
]
