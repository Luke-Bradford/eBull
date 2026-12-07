from __future__ import annotations

from datetime import date
from decimal import Decimal

import pytest

from app.services import macro_regime
from app.services.macro_regime import (
    DerivedMacroRegime,
    MacroRegime,
    classify_macro_regime,
    derive_macro_regime,
    growth_composite,
    yield_curve_slopes,
    z_score,
)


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


def test_yield_curve_slopes_align_observations_by_date_not_position() -> None:
    long_yields = (
        (date(2026, 1, 1), Decimal("2")),
        (date(2026, 1, 2), Decimal("4")),
        (date(2026, 1, 3), Decimal("6")),
    )
    short_yields = (
        (date(2026, 1, 1), Decimal("1")),
        (date(2026, 1, 3), Decimal("3")),
    )

    assert yield_curve_slopes(long_yields=long_yields, short_yields=short_yields) == (
        (date(2026, 1, 1), Decimal("1")),
        (date(2026, 1, 3), Decimal("3")),
    )


def test_derive_macro_regime_refuses_incomplete_yield_curve_evidence() -> None:
    values = {
        "fred_dgs3mo": (),
        "fred_dgs10": (),
        "fred_pmi": ((date(2026, 4, 1), Decimal("50")),),
        "fred_initial_claims": ((date(2026, 4, 1), Decimal("200000")),),
        "fred_cpi": ((date(2026, 4, 1), Decimal("300")),),
        "fred_breakeven_inflation": ((date(2026, 4, 1), Decimal("2")),),
        "fred_vix": ((date(2026, 4, 1), Decimal("20")),),
    }

    assert derive_macro_regime(values) is None


def test_derive_macro_regime_does_not_require_optional_inflation_or_volatility_context() -> None:
    dates = tuple(date(2026, month, 1) for month in range(1, 5))

    def series(*values: str) -> tuple[tuple[date, Decimal], ...]:
        return tuple(zip(dates, map(Decimal, values), strict=True))

    derived = derive_macro_regime(
        {
            "fred_dgs3mo": series("0", "0", "0", "0"),
            "fred_dgs10": series("1", "2", "3", "4"),
            "fred_pmi": series("1", "2", "3", "4"),
            "fred_initial_claims": series("4", "3", "2", "1"),
        }
    )

    assert derived is not None
    assert derived.regime is MacroRegime.EXPANSION


def test_derive_macro_regime_ignores_empty_or_lagging_optional_context() -> None:
    dates = tuple(date(2026, month, 1) for month in range(1, 5))

    def series(*values: str) -> tuple[tuple[date, Decimal], ...]:
        return tuple(zip(dates, map(Decimal, values), strict=True))

    derived = derive_macro_regime(
        {
            "fred_dgs3mo": series("0", "0", "0", "0"),
            "fred_dgs10": series("1", "2", "3", "4"),
            "fred_pmi": series("1", "2", "3", "4"),
            "fred_initial_claims": series("4", "3", "2", "1"),
            "fred_cpi": ((date(2026, 1, 1), Decimal("1")),),
            "fred_breakeven_inflation": (),
        }
    )

    assert derived is not None
    assert derived.as_of_date == date(2026, 4, 1)
    assert derived.regime is MacroRegime.EXPANSION


def test_derive_macro_regime_uses_a_single_historical_baseline_for_direction() -> None:
    dates = tuple(date(2026, month, 1) for month in range(1, 5))

    def series(*values: str) -> tuple[tuple[date, Decimal], ...]:
        return tuple(zip(dates, map(Decimal, values), strict=True))

    derived = derive_macro_regime(
        {
            "fred_dgs3mo": series("0", "0", "0", "0"),
            "fred_dgs10": series("1", "2", "3", "4"),
            "fred_pmi": series("1", "2", "3", "4"),
            "fred_initial_claims": series("4", "3", "2", "1"),
            "fred_cpi": series("1", "2", "3", "4"),
            "fred_breakeven_inflation": series("1", "2", "3", "4"),
            "fred_vix": series("4", "3", "2", "1"),
        }
    )

    assert derived is not None
    assert derived.as_of_date == date(2026, 4, 1)
    assert derived.regime is MacroRegime.EXPANSION


def test_recording_a_regime_keeps_rule_set_versions_distinct(monkeypatch: pytest.MonkeyPatch) -> None:
    statements: list[str] = []

    class Cursor:
        def __enter__(self) -> Cursor:
            return self

        def __exit__(self, *_: object) -> None:
            return None

        def execute(self, statement: str, _params: object = None) -> None:
            statements.append(statement)

        def fetchall(self) -> list[dict[str, object]]:
            return [
                {"dataset_key": dataset_key, "observation_date": date(2026, 4, 1), "value": "1"}
                for dataset_key in macro_regime.MACRO_REGIME_DATASET_KEYS
            ]

    class Connection:
        def cursor(self, **_: object) -> Cursor:
            return Cursor()

    monkeypatch.setattr(
        macro_regime,
        "derive_macro_regime",
        lambda _observations: DerivedMacroRegime(date(2026, 4, 1), MacroRegime.EXPANSION),
    )

    assert (
        macro_regime.record_current_macro_regime(
            Connection(),  # type: ignore[arg-type]
            snapshot_ids={key: index for index, key in enumerate(macro_regime.MACRO_REGIME_DATASET_KEYS, start=1)},
        )
        is MacroRegime.EXPANSION
    )

    assert "source_snapshot_fingerprint" in statements[-1]
    assert "ON CONFLICT (as_of_date, source_snapshot_fingerprint, rule_set_version) DO NOTHING" in statements[-1]


def test_current_regime_reader_only_returns_the_active_rule_set() -> None:
    statements: list[str] = []
    parameters: list[object] = []

    class Cursor:
        def __enter__(self) -> Cursor:
            return self

        def __exit__(self, *_: object) -> None:
            return None

        def execute(self, statement: str, params: object = None) -> None:
            statements.append(statement)
            parameters.append(params)

        def fetchone(self) -> None:
            return None

    class Connection:
        def cursor(self, **_: object) -> Cursor:
            return Cursor()

    assert macro_regime.read_current_macro_regime(Connection()) is None  # type: ignore[arg-type]

    assert "WHERE rule_set_version = %(rule_set_version)s" in statements[-1]
    assert parameters[-1] == {"rule_set_version": macro_regime.RULE_SET_VERSION}
