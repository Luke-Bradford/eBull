"""Scheduler freshness and missed-evaluation telemetry, per evaluation cadence (#2465).

``strategy_scan_freshness`` measures the BAR lag of the daily scan against the price
corpus.  This module answers a different, cadence-keyed question: how many scheduled
evaluations of a cadence were due and did not complete?  It is what lets a future
intraday cadence be monitored on its own clock instead of inheriting "one bar in
arrears" as an unstated assumption.

Pure verdict (:func:`assess_cadence_freshness`) over a scheduler ``Cadence`` and the
last successful run; the reader (:func:`check_cadence_freshness`) feeds it from
``job_runs``.  The scheduler import is lazy: the scheduler imports services, not the
reverse.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Final, Literal

import psycopg

from app.services.strategy_cadence import CADENCE_SPECS, CadenceSpec

if TYPE_CHECKING:
    from app.workers.scheduler import Cadence

CadenceFreshnessStatus = Literal["ok", "late", "missed", "never_run"]

#: Counting stops here.  A cadence this far behind is ``missed`` by any threshold, and
#: the loop must not scale with how long a dead job has been dead.
_MAX_COUNTED: Final = 1000


@dataclass(frozen=True)
class CadenceFreshness:
    cadence: str
    job_name: str
    status: CadenceFreshnessStatus
    last_success_at: datetime | None
    next_evaluation_at: datetime
    #: Scheduled fires after the last success that are already in the past.  ``None``
    #: for ``never_run``: with no baseline the number would be a guess.
    missed_evaluations: int | None
    grace_evaluations: int
    #: ``True`` when counting stopped at the cap (the true number is at least this).
    count_capped: bool = False

    @property
    def is_alerting(self) -> bool:
        return self.status == "missed"


def assess_cadence_freshness(
    spec: CadenceSpec,
    schedule: Cadence,
    *,
    last_success_at: datetime | None,
    now: datetime,
) -> CadenceFreshness:
    """Verdict for one cadence.

    ``due`` is the number of scheduled fires in ``(last_success_at, now]``.  Zero is
    ``ok``; up to ``spec.grace_evaluations`` is ``late`` (one run may simply be in
    flight); more is ``missed`` and alerting.
    """
    from app.workers.scheduler import compute_next_run

    if now.tzinfo is None:
        raise ValueError("assess_cadence_freshness requires a timezone-aware 'now'")
    now_utc = now.astimezone(UTC)
    upcoming = compute_next_run(schedule, now_utc)

    def _result(status: CadenceFreshnessStatus, missed: int | None, capped: bool = False) -> CadenceFreshness:
        return CadenceFreshness(
            cadence=spec.cadence,
            job_name=spec.job_name,
            status=status,
            last_success_at=last_success_at,
            next_evaluation_at=upcoming,
            missed_evaluations=missed,
            grace_evaluations=spec.grace_evaluations,
            count_capped=capped,
        )

    if last_success_at is None:
        return _result("never_run", None)

    due = 0
    cursor = last_success_at.astimezone(UTC)
    while due < _MAX_COUNTED:
        fire = compute_next_run(schedule, cursor)
        if fire > now_utc:
            break
        due += 1
        cursor = fire
    capped = due >= _MAX_COUNTED
    if due == 0:
        return _result("ok", 0)
    return _result("late" if due <= spec.grace_evaluations else "missed", due, capped)


_LAST_SUCCESS = """
SELECT max(started_at) FROM job_runs WHERE job_name = %(job)s AND status = 'success'
"""


def check_cadence_freshness(conn: psycopg.Connection[Any], *, now: datetime) -> list[CadenceFreshness]:
    """One verdict per declared cadence, read from ``job_runs``."""
    from app.workers.scheduler import _JOBS_BY_NAME

    out: list[CadenceFreshness] = []
    for name in sorted(CADENCE_SPECS):
        spec = CADENCE_SPECS[name]
        row = conn.execute(_LAST_SUCCESS, {"job": spec.job_name}).fetchone()
        out.append(
            assess_cadence_freshness(
                spec,
                _JOBS_BY_NAME[spec.job_name].cadence,
                last_success_at=row[0] if row else None,
                now=now,
            )
        )
    return out


__all__ = [
    "CadenceFreshness",
    "CadenceFreshnessStatus",
    "assess_cadence_freshness",
    "check_cadence_freshness",
]
