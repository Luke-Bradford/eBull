"""#2465 — near-trigger state is observation-only, per-conjunct, gated and bounded (pure tier)."""

from __future__ import annotations

import re
from dataclasses import replace
from datetime import date
from pathlib import Path

import pytest

from app.services.strategy_manifest import STRATEGY_MANIFEST
from app.services.strategy_pretrigger import (
    NEAR_TRIGGER_DEFINITION_VERSION,
    PRETRIGGER_MAX_ROW_BYTES,
    PRETRIGGER_STATES,
    ConjunctDistance,
    PreTriggerRefused,
    PreTriggerRow,
    assert_pretrigger_eligible,
    classify_pretrigger,
    distances_bytes,
    upsert_pretrigger_state,
)

_APP = Path(__file__).resolve().parent.parent / "app"
S1 = "s1-time-series-momentum"


def _d(name: str, distance: float, band: float = 1.0) -> ConjunctDistance:
    return ConjunctDistance(
        conjunct=name, value=10.0, threshold=10.0 + distance, distance=distance, near_band=band, unit="%"
    )


def test_distance_is_per_conjunct_and_versioned() -> None:
    assert NEAR_TRIGGER_DEFINITION_VERSION
    fields = set(ConjunctDistance.__dataclass_fields__)
    assert {"conjunct", "distance", "near_band", "unit"} <= fields
    # No composite / proximity / percentage field exists anywhere on the row.
    for cls in (ConjunctDistance, PreTriggerRow):
        assert not [f for f in cls.__dataclass_fields__ if re.search(r"score|proximity|pct|percent|prob", f)]


def test_classification_is_per_conjunct_with_each_own_band() -> None:
    assert classify_pretrigger([_d("a", -1.0), _d("b", 0.5)], fired=False) == "near"
    assert classify_pretrigger([_d("a", 0.5), _d("b", 3.0)], fired=False) == "not_near"  # b outside ITS band
    assert classify_pretrigger([_d("a", -1.0)], fired=False) == "not_near"  # nothing pending is not "near"
    assert classify_pretrigger([_d("a", 0.5)], fired=True) == "fired"
    assert classify_pretrigger([_d("a", 0.5)], fired=False, evaluable=False) == "not_evaluable"


def test_conjunct_distance_refuses_non_finite_and_blank() -> None:
    with pytest.raises(ValueError, match="finite"):
        ConjunctDistance(conjunct="a", value=float("nan"), threshold=1, distance=1, near_band=1, unit="%")
    with pytest.raises(ValueError, match="name and a unit"):
        ConjunctDistance(conjunct=" ", value=1, threshold=1, distance=1, near_band=1, unit="%")


def test_pretrigger_module_not_imported_by_execution() -> None:
    """Observation-only: no module in app/ imports it (the one exception is itself)."""
    importers = [
        path.relative_to(_APP.parent).as_posix()
        for path in _APP.rglob("*.py")
        if path.name != "strategy_pretrigger.py" and "strategy_pretrigger" in path.read_text()
    ]
    assert importers == []


def test_harness_validation_strategy_refused() -> None:
    for strategy_id, entry in STRATEGY_MANIFEST.items():
        if entry.purpose == "harness_validation":
            with pytest.raises(PreTriggerRefused, match="not capital_candidate"):
                assert_pretrigger_eligible(strategy_id, entry.evaluation_cadence)


def test_wrong_cadence_and_unknown_strategy_refused() -> None:
    manifest = {S1: replace(STRATEGY_MANIFEST[S1], purpose="capital_candidate", retired_reason=None)}
    assert assert_pretrigger_eligible(S1, "completed_daily_bar", manifest).strategy_id == S1
    with pytest.raises(PreTriggerRefused, match="refusing state"):
        assert_pretrigger_eligible(S1, "intraday_5m", manifest)
    with pytest.raises(PreTriggerRefused, match="not a registered"):
        assert_pretrigger_eligible("nope", "completed_daily_bar", manifest)
    retired = {S1: replace(STRATEGY_MANIFEST[S1], purpose="capital_candidate", retired_reason="x")}
    with pytest.raises(PreTriggerRefused, match="retired"):
        assert_pretrigger_eligible(S1, "completed_daily_bar", retired)


def test_oversize_row_refused_before_any_write() -> None:
    manifest = {S1: replace(STRATEGY_MANIFEST[S1], purpose="capital_candidate", retired_reason=None)}
    big = tuple(_d(f"conjunct_{i}_" + "x" * 40, 0.5) for i in range(12))
    assert distances_bytes(big) > PRETRIGGER_MAX_ROW_BYTES
    row = PreTriggerRow(S1, "v", 1, "completed_daily_bar", "near", date(2026, 1, 2), big)

    class _NoConn:
        def __getattr__(self, name: str) -> object:  # any DB touch fails the test
            raise AssertionError(f"unexpected DB access: {name}")

    from datetime import UTC, datetime

    with pytest.raises(PreTriggerRefused, match="budget"):
        upsert_pretrigger_state(_NoConn(), [row], evaluated_at=datetime.now(UTC), manifest=manifest)  # type: ignore[arg-type]


def test_state_disagreeing_with_distances_refused_before_any_write() -> None:
    manifest = {S1: replace(STRATEGY_MANIFEST[S1], purpose="capital_candidate", retired_reason=None)}
    far = (_d("trend", 5.0),)  # distance 5 vs band 1: classifies as not_near
    row = PreTriggerRow(S1, "v", 1, "completed_daily_bar", "near", date(2026, 1, 2), far)

    class _NoConn:
        def __getattr__(self, name: str) -> object:
            raise AssertionError(f"unexpected DB access: {name}")

    from datetime import UTC, datetime

    with pytest.raises(PreTriggerRefused, match="disagrees"):
        upsert_pretrigger_state(_NoConn(), [row], evaluated_at=datetime.now(UTC), manifest=manifest)  # type: ignore[arg-type]


def test_state_vocabulary_matches_migration() -> None:
    sql = (_APP.parent / "sql" / "533_strategy_pretrigger_state.sql").read_text()
    in_sql = set(re.findall(r"'(near|not_near|fired|not_evaluable)'", sql))
    assert in_sql == set(PRETRIGGER_STATES)
