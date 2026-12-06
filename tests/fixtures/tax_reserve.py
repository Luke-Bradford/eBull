"""A ``TaxReserve`` for tests of the budget's callers (#3616 slice 3d-4a part B2)."""

from __future__ import annotations

from decimal import Decimal

from app.services.budget import BudgetState, ConversionDiagnostic
from app.services.tax_view_reader import ReserveStatus, ReserveUnavailable, TaxReserve
from app.services.tax_year_view import LABELS, Flag, ReserveYear, Scenario

D = Decimal


def make_reserve(
    status: ReserveStatus = "incomplete",
    total: str | None = "0",
    *,
    reason: ReserveUnavailable | None = None,
    reason_years: tuple[str, ...] = (),
    scenario: Scenario = "higher",
) -> TaxReserve:
    """``incomplete`` carries the one always-raised omission flag and, with a positive total, one reserved year."""
    if status == "unavailable":
        return TaxReserve(
            status="unavailable",
            reason=reason or "no_effective_run",
            reason_years=reason_years,
            matching_run_id=None,
            scenario=scenario,
            labels=LABELS,
            figure_class="provisional",
            reasons=(),
            assumption_ids=(),
            flags=(),
            years=(),
            total_gbp=None,
        )
    amount = D(total if total is not None else "0")
    years = (ReserveYear("2026/27", amount, D(0), amount, True),) if amount > 0 else ()
    flags = () if status == "available" else (Flag("dividends_not_computed", True, ()),)
    return TaxReserve(
        status=status,
        reason=None,
        reason_years=(),
        matching_run_id=8,
        scenario=scenario,
        labels=LABELS,
        figure_class="provisional",
        reasons=("history_coverage_unestablished",),
        assumption_ids=("A1",),
        flags=flags,
        years=years,
        total_gbp=amount,
    )


def make_state(
    reserve: TaxReserve,
    *,
    usd: str | None = "150.00",
    diagnostic: ConversionDiagnostic | None = None,
) -> BudgetState:
    """A budget state around ``reserve``: cash 10,000, deployed 5,000, mirrors 2,000; ``usd=None`` is an unknown
    USD reserve (unavailable, or the conversion failed), which leaves ``available_for_deployment`` None."""
    return BudgetState(
        cash_balance=D("10000"),
        deployed_capital=D("5000"),
        mirror_equity=D("2000"),
        working_budget=D("17000"),
        estimated_tax_gbp=reserve.total_gbp,
        estimated_tax_usd=None if usd is None else D(usd),
        gbp_usd_rate=D("1.25") if usd is not None else None,
        cash_buffer_reserve=D("850"),
        available_for_deployment=None if usd is None else D("9000"),
        cash_buffer_pct=D("0.05"),
        cgt_scenario="higher",
        tax_reserve=reserve,
        conversion_diagnostic=diagnostic,
    )
