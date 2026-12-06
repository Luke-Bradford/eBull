from __future__ import annotations

import dataclasses
from collections.abc import Sequence
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any

import pytest

from app.services.strategy_decision_context import MarketClassification
from app.services.strategy_horizon_context import (
    BUILDER_REVISION,
    DEFINITION,
    HORIZON_CONTEXT_VERSION,
    HORIZON_MEASURE_COLUMNS,
    IntradayCoverage,
    build_horizon_context,
    horizon_context_version,
)
from app.services.strategy_regime_context import (
    REGIME_VERSION,
    CompletedSessionPanel,
    CompletedSessionRegime,
    RegimeMember,
    decompose_return,
    measure_completed_session_regime,
)
from app.services.strategy_shock_mechanism import CLASSIFIER_VERSION, MechanismDecision

_DECISION_AT = datetime(2026, 7, 25, 14, 35, tzinfo=UTC)  # session dates below end 2026-07-21
_SECTOR = 10


def _dates(count: int = 21) -> tuple[date, ...]:
    return tuple(date(2026, 7, 1) + timedelta(days=index) for index in range(count))


def _member(instrument_id: int, industry_id: int, closes: Sequence[str | None]) -> RegimeMember:
    return RegimeMember(
        instrument_id=instrument_id,
        provider_industry_id=industry_id,
        closes=tuple(None if value is None else Decimal(value) for value in closes),
        return_links=(False,) + (True,) * (len(closes) - 1),
    )


def _path(start: int, step: float) -> list[str]:
    # Mildly non-linear so daily variance is positive and members are not identical.
    return [str(round(start * (1 + step * index + (0.003 if index % 2 else -0.002)), 6)) for index in range(21)]


def _regime(*, extra_sector_members: int = 4, gaps: int = 0) -> CompletedSessionRegime:
    members = [_member(1 + i, _SECTOR, _path(100 + i, 0.004 - 0.001 * i)) for i in range(extra_sector_members + 1)]
    members += [_member(100 + i, 20, _path(50 + i, 0.002 + 0.0005 * i)) for i in range(5)]
    for index in range(gaps):  # members with no usable closes lower coverage
        members.append(_member(200 + index, 20, [None] * 21))
    panel = CompletedSessionPanel(
        session_dates=_dates(),
        members=tuple(members),
        cohort_version="liquid-us-common-v1",
        source_version="fixture-source-v1",
        price_basis="quarantine_joinable_vendor_close",
    )
    return measure_completed_session_regime(
        panel,
        minimum_coverage=DEFINITION.minimum_coverage,
        minimum_sector_members=DEFINITION.minimum_sector_members,
    )


def _mechanism(kind: str = "no_known_catalyst_liquidity_candidate") -> MechanismDecision:
    return MechanismDecision(kind, "fixture", CLASSIFIER_VERSION, 2.5, (), ())  # type: ignore[arg-type]


def _classification(industry: int | None = _SECTOR) -> MarketClassification:
    return MarketClassification(date(2026, 7, 1), "common_stock", "nyse", "4", 5, industry)


def _build(**overrides: Any):
    kwargs: dict[str, Any] = {
        "decision_at": _DECISION_AT,
        "classification": _classification(),
        "regime": _regime(),
        "mechanism": _mechanism(),
        "intraday": None,
        "requires_intraday": False,
    }
    kwargs.update(overrides)
    return build_horizon_context(**kwargs)


def test_complete_context_is_usable_with_every_measure_present() -> None:
    ctx = _build()
    assert ctx.verdict == "usable", ctx.refusal_reason
    assert ctx.refusal_reason is None
    assert all(ctx.measures[name] is not None for name in HORIZON_MEASURE_COLUMNS)
    assert ctx.knowledge_session == date(2026, 7, 21)
    assert ctx.provider_industry_id == _SECTOR
    assert ctx.intraday_state == "not_consumed"
    assert ctx.horizon_context_version == HORIZON_CONTEXT_VERSION
    assert ctx.regime_version == REGIME_VERSION
    assert ctx.source_version == "fixture-source-v1"


def test_horizon_version_changes_with_each_identity_part() -> None:
    base = horizon_context_version(DEFINITION, REGIME_VERSION, CLASSIFIER_VERSION)
    assert base == HORIZON_CONTEXT_VERSION
    for change in (
        {"minimum_coverage": Decimal("0.9")},
        {"minimum_sector_members": 7},
        {"horizons": (1, 3, 5, 10)},
        {"trend_formula": "other"},
        {"session_rule": "same_day_close"},
        {"intraday_minimum_coverage": Decimal("0.5")},
    ):
        assert (
            horizon_context_version(dataclasses.replace(DEFINITION, **change), REGIME_VERSION, CLASSIFIER_VERSION)
            != base
        )
    assert horizon_context_version(DEFINITION, "other-regime", CLASSIFIER_VERSION) != base
    assert horizon_context_version(DEFINITION, REGIME_VERSION, "other-classifier") != base


def test_components_reconcile_to_instrument_return() -> None:
    regime = _regime()
    market = regime.market_horizons[2].equal_weight_return
    sector = next(s for s in regime.sectors if s.provider_industry_id == _SECTOR).horizons[2].equal_weight_return
    assert market is not None and sector is not None
    instrument = Decimal("0.0734")
    a, b, c = decompose_return(instrument_return=instrument, market_return=market, sector_return=sector)
    assert abs((a + b + c) - instrument) < Decimal("1e-12")
    ctx = _build(regime=regime)
    assert ctx.measures["market_return_5"] == market
    assert ctx.measures["sector_return_5"] == sector


def test_session_not_strictly_before_decision_date_refuses() -> None:
    same_day = datetime(2026, 7, 21, 20, 0, tzinfo=UTC)
    ctx = _build(decision_at=same_day)
    assert ctx.verdict == "refused"
    assert ctx.refusal_reason is not None and "incomplete_session" in ctx.refusal_reason
    assert all(value is None for value in ctx.measures.values())


def test_missing_classification_or_sector_refuses_without_current_metadata() -> None:
    none_ctx = _build(classification=None)
    assert none_ctx.verdict == "refused" and "point_in_time_classification" in (none_ctx.refusal_reason or "")
    no_industry = _build(classification=_classification(None))
    assert no_industry.verdict == "refused" and "provider_industry_id" in (no_industry.refusal_reason or "")
    unseen = _build(classification=_classification(999))
    assert unseen.verdict == "refused" and "sector_not_in_cohort" in (unseen.refusal_reason or "")
    assert unseen.provider_industry_id == 999


def test_sector_comes_from_the_supplied_classification_only() -> None:
    a = _build(classification=_classification(_SECTOR))
    b = _build(classification=_classification(20))
    assert a.measures["sector_return_5"] != b.measures["sector_return_5"]
    assert a.measures["market_return_5"] == b.measures["market_return_5"]


def test_partial_cross_section_refuses_not_zero() -> None:
    ctx = _build(regime=_regime(gaps=10))
    assert ctx.verdict == "refused"
    assert ctx.refusal_reason is not None and "coverage" in ctx.refusal_reason
    assert ctx.measures["market_advance_share_1"] is None and ctx.measures["market_dispersion_1"] is None
    assert ctx.measures["market_return_1"] is None


def test_thin_sector_refuses() -> None:
    ctx = _build(regime=_regime(extra_sector_members=2))
    assert ctx.verdict == "refused"
    assert "sector_members" in (ctx.refusal_reason or "")
    assert ctx.measures["sector_return_1"] is None


def test_mechanism_missing_refuses_and_unknown_is_carried_explicitly() -> None:
    missing = _build(mechanism=None)
    assert missing.verdict == "refused" and "event_mechanism" in (missing.refusal_reason or "")
    unknown = _build(mechanism=_mechanism("unknown"))
    assert unknown.verdict == "usable"
    assert unknown.mechanism == "unknown"
    assert unknown.mechanism_classifier_version == CLASSIFIER_VERSION


def test_intraday_state_fails_closed() -> None:
    absent = _build(requires_intraday=True)
    assert absent.verdict == "refused" and "intraday" in (absent.refusal_reason or "")
    assert absent.intraday_state == "refused"
    thin = _build(requires_intraday=True, intraday=IntradayCoverage("harvest-v1", Decimal("0.5"), 390, 195))
    assert thin.verdict == "refused" and thin.intraday_state == "refused"
    ok = _build(requires_intraday=True, intraday=IntradayCoverage("harvest-v1", Decimal("1"), 390, 390))
    assert ok.verdict == "usable"
    assert (ok.intraday_state, ok.intraday_source_version, ok.intraday_coverage) == (
        "complete",
        "harvest-v1",
        Decimal(1),
    )
    with pytest.raises(ValueError):
        IntradayCoverage("", Decimal("1"), 390, 390)
    with pytest.raises(ValueError):
        IntradayCoverage("harvest-v1", Decimal("0.9"), 390, 390)


def test_frozen_threshold_is_enforced() -> None:
    panel = CompletedSessionPanel(
        session_dates=_dates(),
        members=tuple(_member(i, _SECTOR, _path(100 + i, 0.001 * i)) for i in range(1, 6)),
        cohort_version="c",
        source_version="s",
        price_basis="quarantine_joinable_vendor_close",
    )
    loose = measure_completed_session_regime(panel, minimum_coverage=Decimal("0.5"), minimum_sector_members=5)
    with pytest.raises(ValueError, match="minimum_coverage"):
        _build(regime=loose)


def test_rounded_intraday_coverage_is_accepted() -> None:
    cov = IntradayCoverage("harvest-v1", Decimal("0.666667"), 3, 2)
    assert cov.observed_bars == 2


def test_misstated_coverage_cannot_pass_the_threshold() -> None:
    # Stated 0.953 is within rounding tolerance of the true 0.948, but the
    # threshold is judged on the raw bar counts, so this must refuse.
    ctx = _build(requires_intraday=True, intraday=IntradayCoverage("harvest-v1", Decimal("0.953"), 1000, 948))
    assert ctx.verdict == "refused"
    assert ctx.refusal_reason is not None and "intraday_coverage" in ctx.refusal_reason


def test_stored_intraday_coverage_is_the_ratio_judged() -> None:
    ctx = _build(requires_intraday=True, intraday=IntradayCoverage("harvest-v1", Decimal("0.9801"), 1000, 980))
    assert ctx.verdict == "usable", ctx.refusal_reason
    assert ctx.intraday_coverage == Decimal(980) / Decimal(1000)


def test_unconsumed_intraday_is_never_recorded_or_refused() -> None:
    ctx = _build(intraday=IntradayCoverage("harvest-v1", Decimal("0.5"), 390, 195))
    assert ctx.verdict == "usable", ctx.refusal_reason
    assert (ctx.intraday_state, ctx.intraday_source_version, ctx.intraday_coverage) == ("not_consumed", None, None)


def test_builder_output_is_pinned_so_logic_changes_force_a_revision_bump() -> None:
    import hashlib

    ctx = _build()
    digest = hashlib.sha256(
        repr(sorted((name, str(ctx.measures[name])) for name in HORIZON_MEASURE_COLUMNS)).encode()
    ).hexdigest()[:16]
    # If this fails the builder's output changed: bump BUILDER_REVISION in
    # app/services/strategy_horizon_context.py, then update this pin.
    assert (ctx.verdict, BUILDER_REVISION, digest) == ("usable", "builder-r1", "ddaee6dfdc3fcab9")
