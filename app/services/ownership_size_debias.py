"""Size-debiased institutional-ownership residual (#1660).

Raw institutional ownership % is mechanically size-correlated (#790's committee
measured ``corr(ln filer-count, ln market-cap) ≈ +0.55``), so a cross-sectional
factor on the raw level mostly re-ranks by market cap. This module strips size
out: it fits pct on ln(market cap) across one cross-section and returns each
instrument's residual (ownership relative to what its size predicts) plus
``size_debiased_available``, the explicit-uncertainty flag a portfolio consumer
gates on.

Hard precondition (#1660): a row whose institutional slices sum holders from more
than one 13F quarter (``mixed_period``, #1647 part 1) neither gets a residual nor
enters the fit — its level is not a single-period figure.

Source rule: none. No SEC rule or published formulation governs this
residualisation, so it is fixed by construction — ordinary least squares of pct
on ln(market cap) over the eligible rows, the regressor the ticket names — and
frozen in :data:`SIZE_DEBIAS_VERSION`. Change the method, change the version.

Pure: the caller supplies the cross-section (one instrument per row, one as-of).
No engine consumer reads this yet; wiring it into scoring is a model change that
needs its own full-population A/B.
"""

from __future__ import annotations

import math
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from decimal import Decimal
from typing import Final, Literal

from app.services.ownership_rollup import INSTITUTIONAL_CATEGORIES, OwnershipSlice

SIZE_DEBIAS_VERSION: Final = "ols-ln-mcap-v1"

# Fewer eligible rows than this and the fit is not trusted: every row is
# unavailable (fail-closed). Fixed by construction, like the method.
MIN_CROSS_SECTION: Final = 30

# ln-cap variance at or below this is float noise, not a size spread: the slope
# would be unstable, so every row is unavailable. Fixed by construction: two caps
# only 1% apart already give an ln-cap variance of (ln 1.01 / 2)^2 ≈ 2.5e-5.
_MIN_LN_CAP_VARIANCE: Final = 1e-12

UnavailableReason = Literal[
    "mixed_period",
    "no_ownership",
    "no_market_cap",
    "non_finite_input",
    "cross_section_too_small",
    "constant_market_cap",
]


@dataclass(frozen=True)
class SizeDebiasInput:
    instrument_id: int
    # Institutional ownership as a fraction of shares outstanding (see institutional_inputs).
    institutional_pct: Decimal | None
    market_cap: Decimal | None
    mixed_period: bool


@dataclass(frozen=True)
class SizeDebiasedOwnership:
    residual: float | None
    size_debiased_available: bool
    unavailable_reason: UnavailableReason | None
    version: str = SIZE_DEBIAS_VERSION


def institutional_inputs(
    slices: Sequence[OwnershipSlice], *, shares_outstanding: Decimal | None
) -> tuple[Decimal | None, bool]:
    """``(institutional_pct, mixed_period)`` from one rollup's slices.

    Sums ``pct_outstanding`` over the pie-wedge institutions + ETFs slices (memo
    overlays such as ``funds`` already sit inside those totals). ``mixed_period``
    is True if any of them spans quarters. ``(None, False)`` without a positive
    denominator or without an institutional slice."""
    inst = [s for s in slices if s.denominator_basis == "pie_wedge" and s.category in INSTITUTIONAL_CATEGORIES]
    if shares_outstanding is None or shares_outstanding <= 0 or not inst:
        return (None, False)
    return (sum((s.pct_outstanding for s in inst), Decimal(0)), any(s.mixed_period for s in inst))


def _unavailable(reason: UnavailableReason) -> SizeDebiasedOwnership:
    return SizeDebiasedOwnership(residual=None, size_debiased_available=False, unavailable_reason=reason)


def size_debias_institutional_ownership(rows: Iterable[SizeDebiasInput]) -> dict[int, SizeDebiasedOwnership]:
    """Residual of institutional pct after an OLS fit on ln(market cap), per instrument.

    Raises ``ValueError`` on a repeated ``instrument_id``: the input is one
    cross-section, and a repeated row would be counted twice in the fit. A
    non-finite pct or cap (NaN, infinity, a pct beyond float range) fails closed
    for that row alone, so one bad value cannot poison the fit. ln(cap) is taken
    in Decimal, so a cap beyond float range still fits."""
    out: dict[int, SizeDebiasedOwnership] = {}
    eligible: list[tuple[int, float, float]] = []  # (instrument_id, ln cap, pct)
    seen: set[int] = set()
    for r in rows:
        if r.instrument_id in seen:
            raise ValueError(f"duplicate instrument_id {r.instrument_id} in one cross-section")
        seen.add(r.instrument_id)
        pct, cap = r.institutional_pct, r.market_cap
        if r.mixed_period:
            out[r.instrument_id] = _unavailable("mixed_period")
        elif pct is None:
            out[r.instrument_id] = _unavailable("no_ownership")
        elif cap is None:
            out[r.instrument_id] = _unavailable("no_market_cap")
        elif not pct.is_finite() or not cap.is_finite() or not math.isfinite(float(pct)):
            out[r.instrument_id] = _unavailable("non_finite_input")
        elif cap <= 0:
            out[r.instrument_id] = _unavailable("no_market_cap")
        else:
            # Decimal.ln of any finite positive cap is finite and does not raise, even at
            # exponents past the context's Emax (1e±999999999 give ln ≈ ±2.3e9);
            # pinned by test_cap_beyond_float_range_does_not_raise.
            eligible.append((r.instrument_id, float(cap.ln()), float(pct)))

    n = len(eligible)
    if n < MIN_CROSS_SECTION:
        for iid, _, _ in eligible:
            out[iid] = _unavailable("cross_section_too_small")
        return out
    mean_x = sum(x for _, x, _ in eligible) / n
    mean_y = sum(y for _, _, y in eligible) / n
    sxx = sum((x - mean_x) ** 2 for _, x, _ in eligible)
    if sxx / n <= _MIN_LN_CAP_VARIANCE:
        for iid, _, _ in eligible:
            out[iid] = _unavailable("constant_market_cap")
        return out

    slope = sum((x - mean_x) * (y - mean_y) for _, x, y in eligible) / sxx
    intercept = mean_y - slope * mean_x
    for iid, x, y in eligible:
        out[iid] = SizeDebiasedOwnership(
            residual=y - (intercept + slope * x), size_debiased_available=True, unavailable_reason=None
        )
    return out
