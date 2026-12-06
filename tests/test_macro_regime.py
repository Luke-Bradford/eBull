from __future__ import annotations

from decimal import Decimal

import pytest

from app.services.macro_regime import MacroRegime, classify_macro_regime, growth_composite, z_score


@pytest.mark.parametrize(
    ("level", "three_month_change", "expected"),
    [
        (Decimal("0.2"), Decimal("0.1"), MacroRegime.EXPANSION),
        (Decimal("0.2"), Decimal("-0.1"), MacroRegime.LATE_CYCLE),
        (Decimal("-0.2"), Decimal("-0.1"), MacroRegime.CONTRACTION),
        (Decimal("-0.2"), Decimal("0.1"), MacroRegime.RECOVERY),
    ],
)
def test_oecd_business_cycle_clock_classifies_all_four_states(
    level: Decimal,
    three_month_change: Decimal,
    expected: MacroRegime,
) -> None:
    assert classify_macro_regime(level=level, three_month_change=three_month_change) is expected


def test_oecd_business_cycle_clock_refuses_an_exactly_on_trend_or_flat_signal() -> None:
    assert classify_macro_regime(level=Decimal("0"), three_month_change=Decimal("0.1")) is None
    assert classify_macro_regime(level=Decimal("0.1"), three_month_change=Decimal("0")) is None


def test_growth_composite_equally_weights_pmi_inverted_claims_and_yield_slope() -> None:
    assert growth_composite(
        pmi_z_score=Decimal("1.5"),
        claims_z_score=Decimal("-0.5"),
        yield_curve_z_score=Decimal("2"),
    ) == Decimal("4") / Decimal("3")


def test_z_score_returns_none_for_insufficient_or_constant_history() -> None:
    assert z_score(value=Decimal("1"), trailing_values=(Decimal("1"),)) is None
    assert z_score(value=Decimal("1"), trailing_values=(Decimal("1"), Decimal("1"))) is None
