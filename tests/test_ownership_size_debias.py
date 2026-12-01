"""Size-debiased institutional-ownership residual (#1660). Pure, no DB."""

from __future__ import annotations

import math
from decimal import Decimal

import pytest

from app.services.ownership_rollup import DenominatorBasis, OwnershipSlice, SliceCategory
from app.services.ownership_size_debias import (
    MIN_CROSS_SECTION,
    SizeDebiasInput,
    institutional_inputs,
    size_debias_institutional_ownership,
)


def _size_correlated_rows(n: int) -> list[SizeDebiasInput]:
    """Raw pct rises with ln(cap), plus an alternating idiosyncratic term."""
    rows = []
    for i in range(n):
        cap = Decimal(str(10 ** (6 + i * 6 / n)))  # $1m .. $1t
        noise = -0.05 if i % 4 in (0, 3) else 0.05  # orthogonal to i over each block of 4
        pct = 0.02 * math.log(float(cap)) - 0.2 + noise
        rows.append(
            SizeDebiasInput(instrument_id=i, institutional_pct=Decimal(str(pct)), market_cap=cap, mixed_period=False)
        )
    return rows


def _corr(xs: list[float], ys: list[float]) -> float:
    mx, my = sum(xs) / len(xs), sum(ys) / len(ys)
    sxy = sum((x - mx) * (y - my) for x, y in zip(xs, ys, strict=True))
    sxx = sum((x - mx) ** 2 for x in xs)
    syy = sum((y - my) ** 2 for y in ys)
    return sxy / math.sqrt(sxx * syy)


def test_residual_is_uncorrelated_with_size() -> None:
    rows = _size_correlated_rows(60)
    ln_caps = [math.log(float(r.market_cap)) for r in rows if r.market_cap is not None]
    raw = [float(r.institutional_pct) for r in rows if r.institutional_pct is not None]
    assert _corr(ln_caps, raw) > 0.8

    out = size_debias_institutional_ownership(rows)

    assert all(out[r.instrument_id].size_debiased_available for r in rows)
    residuals = [out[r.instrument_id].residual for r in rows]
    assert all(res is not None for res in residuals)
    assert abs(_corr(ln_caps, [float(res) for res in residuals if res is not None])) < 1e-9
    # The residual keeps the idiosyncratic term: what is left is the +/-0.05 noise.
    assert out[1].residual == pytest.approx(0.05, abs=1e-9)
    assert out[0].residual == pytest.approx(-0.05, abs=1e-9)


def test_mixed_period_row_gets_no_residual_and_does_not_move_the_fit() -> None:
    rows = _size_correlated_rows(60)
    mixed = SizeDebiasInput(
        instrument_id=999, institutional_pct=Decimal("5"), market_cap=Decimal(10) ** 9, mixed_period=True
    )

    without = size_debias_institutional_ownership(rows)
    with_mixed = size_debias_institutional_ownership([*rows, mixed])

    assert with_mixed[999].residual is None
    assert with_mixed[999].size_debiased_available is False
    assert with_mixed[999].unavailable_reason == "mixed_period"
    for r in rows:
        assert with_mixed[r.instrument_id].residual == without[r.instrument_id].residual


@pytest.mark.parametrize(
    ("pct", "cap", "reason"),
    [
        (None, Decimal(10) ** 9, "no_ownership"),
        (Decimal("0.5"), None, "no_market_cap"),
        (Decimal("0.5"), Decimal(0), "no_market_cap"),
        (Decimal("0.5"), Decimal(-1), "no_market_cap"),
    ],
)
def test_missing_inputs_are_unavailable(pct: Decimal | None, cap: Decimal | None, reason: str) -> None:
    rows = _size_correlated_rows(60)
    bad = SizeDebiasInput(instrument_id=999, institutional_pct=pct, market_cap=cap, mixed_period=False)

    out = size_debias_institutional_ownership([*rows, bad])

    assert out[999].residual is None
    assert out[999].size_debiased_available is False
    assert out[999].unavailable_reason == reason
    assert out[0].size_debiased_available is True


def test_too_small_cross_section_is_unavailable_everywhere() -> None:
    out = size_debias_institutional_ownership(_size_correlated_rows(MIN_CROSS_SECTION - 1))

    assert len(out) == MIN_CROSS_SECTION - 1
    assert all(not v.size_debiased_available and v.residual is None for v in out.values())
    assert {v.unavailable_reason for v in out.values()} == {"cross_section_too_small"}


def test_constant_market_cap_is_unavailable_everywhere() -> None:
    rows = [
        SizeDebiasInput(
            instrument_id=i, institutional_pct=Decimal(i) / 100, market_cap=Decimal(10) ** 9, mixed_period=False
        )
        for i in range(MIN_CROSS_SECTION + 5)
    ]

    out = size_debias_institutional_ownership(rows)

    assert all(not v.size_debiased_available for v in out.values())
    assert {v.unavailable_reason for v in out.values()} == {"constant_market_cap"}


def test_near_constant_market_cap_is_unavailable_everywhere() -> None:
    # Caps differing in the 15th significant digit: ln-cap variance is float noise, not size.
    rows = [
        SizeDebiasInput(
            instrument_id=i,
            institutional_pct=Decimal(i) / 100,
            market_cap=Decimal(10) ** 9 + Decimal(i) / 10**6,
            mixed_period=False,
        )
        for i in range(MIN_CROSS_SECTION + 5)
    ]

    out = size_debias_institutional_ownership(rows)

    assert {v.unavailable_reason for v in out.values()} == {"constant_market_cap"}


def test_duplicate_instrument_id_is_refused() -> None:
    rows = _size_correlated_rows(60)

    with pytest.raises(ValueError, match="duplicate instrument_id 0"):
        size_debias_institutional_ownership([*rows, rows[0]])


@pytest.mark.parametrize(
    ("pct", "cap"),
    [
        (Decimal("NaN"), Decimal(10) ** 9),
        (Decimal("Infinity"), Decimal(10) ** 9),
        (Decimal("0.5"), Decimal("Infinity")),
        (Decimal("0.5"), Decimal("NaN")),
        (Decimal("0.5"), Decimal("-Infinity")),  # non-finite wins over the <= 0 check
        (Decimal("1e400"), Decimal(10) ** 9),  # finite Decimal, but float() gives inf
    ],
)
def test_non_finite_input_fails_closed_for_that_row_only(pct: Decimal, cap: Decimal) -> None:
    rows = _size_correlated_rows(60)
    bad = SizeDebiasInput(instrument_id=999, institutional_pct=pct, market_cap=cap, mixed_period=False)

    without = size_debias_institutional_ownership(rows)
    out = size_debias_institutional_ownership([*rows, bad])

    assert out[999].residual is None
    assert out[999].unavailable_reason == "non_finite_input"
    for r in rows:
        assert out[r.instrument_id].residual == without[r.instrument_id].residual


@pytest.mark.parametrize("cap", [Decimal("1e400"), Decimal("1e999999999"), Decimal("1e-999999999")])
def test_cap_beyond_float_range_does_not_raise(cap: Decimal) -> None:
    # float(Decimal("1e400")) is inf; ln is taken in Decimal, which stays finite even at
    # exponents beyond the default context's Emax, so the row still fits.
    rows = _size_correlated_rows(60)
    huge = SizeDebiasInput(instrument_id=999, institutional_pct=Decimal("0.5"), market_cap=cap, mixed_period=False)

    out = size_debias_institutional_ownership([*rows, huge])

    assert out[999].size_debiased_available is True
    assert out[999].residual is not None and math.isfinite(out[999].residual)


def _slice(
    category: SliceCategory, pct: str, *, basis: DenominatorBasis = "pie_wedge", mixed: bool = False
) -> OwnershipSlice:
    return OwnershipSlice(
        category=category,
        label=category,
        total_shares=Decimal(1),
        pct_outstanding=Decimal(pct),
        filer_count=1,
        dominant_source=None,
        holders=(),
        denominator_basis=basis,
        mixed_period=mixed,
    )


def test_institutional_inputs_sum_institutional_pie_wedges_only() -> None:
    slices = [
        _slice("insiders", "0.10"),
        _slice("institutions", "0.50", mixed=True),
        _slice("etfs", "0.20"),
        _slice("funds", "0.30", basis="institution_subset"),
    ]

    assert institutional_inputs(slices, shares_outstanding=Decimal(1000)) == (Decimal("0.70"), True)
    assert institutional_inputs([_slice("etfs", "0.20")], shares_outstanding=Decimal(1000)) == (Decimal("0.20"), False)


def test_institutional_inputs_none_without_denominator_or_slices() -> None:
    slices = [_slice("institutions", "0.50")]

    assert institutional_inputs(slices, shares_outstanding=None) == (None, False)
    assert institutional_inputs(slices, shares_outstanding=Decimal(0)) == (None, False)
    assert institutional_inputs([_slice("insiders", "0.10")], shares_outstanding=Decimal(1000)) == (None, False)
