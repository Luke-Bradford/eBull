"""#2465 — scheduler freshness and missed-evaluation telemetry, per cadence (pure)."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest

from app.services.strategy_cadence import CADENCE_SPECS
from app.services.strategy_cadence_freshness import assess_cadence_freshness
from app.workers.scheduler import _JOBS_BY_NAME, Cadence

SPEC = CADENCE_SPECS["completed_daily_bar"]
DAILY = Cadence.daily(hour=6, minute=45)


def _at(day: int, hour: int, minute: int = 0) -> datetime:
    return datetime(2026, 3, day, hour, minute, tzinfo=UTC)


def test_every_cadence_names_a_scheduled_job_with_its_own_schedule() -> None:
    for name, spec in CADENCE_SPECS.items():
        assert spec.job_name in _JOBS_BY_NAME, name


def test_ok_after_the_latest_fire_ran() -> None:
    out = assess_cadence_freshness(SPEC, DAILY, last_success_at=_at(10, 6, 47), now=_at(10, 12))
    assert (out.status, out.missed_evaluations, out.is_alerting) == ("ok", 0, False)
    assert out.next_evaluation_at == _at(11, 6, 45)


def test_late_while_one_fire_is_outstanding() -> None:
    out = assess_cadence_freshness(SPEC, DAILY, last_success_at=_at(9, 6, 47), now=_at(10, 6, 50))
    assert (out.status, out.missed_evaluations, out.is_alerting) == ("late", 1, False)


def test_missed_counts_every_overdue_fire() -> None:
    out = assess_cadence_freshness(SPEC, DAILY, last_success_at=_at(5, 6, 47), now=_at(10, 7))
    assert (out.status, out.missed_evaluations, out.is_alerting) == ("missed", 5, True)


def test_grace_is_per_cadence_spec() -> None:
    strict = replace(SPEC, grace_evaluations=0)
    out = assess_cadence_freshness(strict, DAILY, last_success_at=_at(9, 6, 47), now=_at(10, 6, 50))
    assert out.status == "missed"


def test_never_run_has_no_invented_count() -> None:
    out = assess_cadence_freshness(SPEC, DAILY, last_success_at=None, now=_at(10, 7))
    assert (out.status, out.missed_evaluations) == ("never_run", None)


def test_count_is_capped_for_a_long_dead_job() -> None:
    out = assess_cadence_freshness(SPEC, DAILY, last_success_at=_at(1, 6, 47) - timedelta(days=4000), now=_at(10, 7))
    assert out.status == "missed" and out.count_capped and out.missed_evaluations == 1000


def test_naive_now_refused() -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        assess_cadence_freshness(SPEC, DAILY, last_success_at=None, now=datetime(2026, 3, 10))
