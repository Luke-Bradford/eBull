"""#2465 — evaluation cadence and confirmation basis are declared, identity-bearing
execution semantics, and the daily-close cadence never claims sub-day responsiveness."""

from __future__ import annotations

from dataclasses import replace

import pytest

from app.services.cost_model import COST_MODEL_ID
from app.services.strategy_cadence import (
    CADENCE_SPECS,
    DEFAULT_CADENCE,
    DEFAULT_CONFIRMATION_BASIS,
    EVALUATION_CADENCES,
    IDENTITY_CADENCE_KEY,
    IDENTITY_CONFIRMATION_KEY,
    CadenceSpec,
    cadence_identity_violations,
    cadence_spec,
    validate_declaration,
)
from app.services.strategy_manifest import STRATEGY_MANIFEST
from app.services.strategy_signal_scan import SCAN_UNIVERSE


def test_every_manifest_entry_declares_cadence() -> None:
    assert STRATEGY_MANIFEST
    for strategy_id, entry in STRATEGY_MANIFEST.items():
        assert entry.evaluation_cadence in EVALUATION_CADENCES, strategy_id
        assert entry.confirmation_basis == cadence_spec(entry.evaluation_cadence).confirmation_basis, strategy_id


def test_manifest_entry_refuses_unknown_or_mismatched_declaration() -> None:
    entry = next(iter(STRATEGY_MANIFEST.values()))
    with pytest.raises(ValueError, match="unknown evaluation_cadence"):
        replace(entry, evaluation_cadence="intraday_5m")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="unknown confirmation_basis"):
        replace(entry, confirmation_basis="forming_bar")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="unknown evaluation_cadence"):
        validate_declaration("x", "", "completed_bar_close")


def test_daily_spec_targets_next_executable_fill_and_is_not_intraday() -> None:
    spec = cadence_spec("completed_daily_bar")
    assert spec.fill_basis == "next_executable_fill"
    assert spec.confirmation_basis == "completed_bar_close"
    assert spec.intraday is False
    assert spec.interval_minutes >= 24 * 60


def test_non_intraday_spec_cannot_claim_sub_day_interval() -> None:
    with pytest.raises(ValueError, match="cannot evaluate more often than daily"):
        CadenceSpec(
            cadence="completed_daily_bar",
            confirmation_basis="completed_bar_close",
            fill_basis="next_executable_fill",
            intraday=False,
            job_name="strategy_signal_scan",
            interval_minutes=15,
            grace_evaluations=1,
        )


def test_no_intraday_cadence_is_registered() -> None:
    """A new intraday cadence is a new spec AND a new pre-registered version; until then none exists."""
    assert [name for name, spec in CADENCE_SPECS.items() if spec.intraday] == []
    assert set(CADENCE_SPECS) == set(EVALUATION_CADENCES)


def test_cadence_job_is_the_scheduled_scan() -> None:
    from app.workers.scheduler import JOB_STRATEGY_SIGNAL_SCAN

    assert cadence_spec(DEFAULT_CADENCE).job_name == JOB_STRATEGY_SIGNAL_SCAN


def test_existing_versions_unchanged_by_cadence_field() -> None:
    """The default adds nothing to identity params, so no stored strategy_version rotates."""
    for strategy_id, entry in STRATEGY_MANIFEST.items():
        identity = entry.identity(universe=SCAN_UNIVERSE, cost_model_id=COST_MODEL_ID)
        assert IDENTITY_CADENCE_KEY not in identity.params, strategy_id
        assert IDENTITY_CONFIRMATION_KEY not in identity.params, strategy_id
        assert (
            cadence_identity_violations(
                strategy_id=strategy_id,
                cadence=entry.evaluation_cadence,
                confirmation_basis=entry.confirmation_basis,
                params=identity.params,
            )
            == []
        )


def test_non_default_cadence_must_be_in_identity_params() -> None:
    kwargs = {"strategy_id": "s-x", "cadence": "intraday_15m", "confirmation_basis": "completed_15m_bar"}
    assert len(cadence_identity_violations(params={}, **kwargs)) == 2
    assert (
        cadence_identity_violations(
            params={IDENTITY_CADENCE_KEY: "intraday_15m", IDENTITY_CONFIRMATION_KEY: "completed_15m_bar"},
            **kwargs,
        )
        == []
    )


def test_default_cadence_in_identity_params_is_refused() -> None:
    """Putting the default in params would rotate every stored version for nothing."""
    out = cadence_identity_violations(
        strategy_id="s-x",
        cadence=DEFAULT_CADENCE,
        confirmation_basis=DEFAULT_CONFIRMATION_BASIS,
        params={IDENTITY_CADENCE_KEY: DEFAULT_CADENCE},
    )
    assert len(out) == 1
