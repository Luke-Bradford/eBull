"""Bounded, observation-only pre-trigger state (#2465).

Spec: ``docs/proposals/ta/2026-12-06-strategy-cadence-and-pretrigger.md``.

⚠⚠ OBSERVATION ONLY.  Nothing in this module is, or may become, an execution gate.
A near-trigger reading is computed from a COMPLETED bar of the strategy's declared
cadence; acting on it would attach an unvalidated decision to evidence sampled on
the fired rule alone.  ``tests/test_strategy_pretrigger.py`` pins that no execution,
sizing or order module imports this one.

⚠ THE GATE.  S-1..S-4 are harness-validation controls (#2443) and are permanently
ineligible for capital, so :func:`assert_pretrigger_eligible` refuses them: building
immediacy around a rule that can never be traded is the cost this ticket exists to
prevent.  The table stays empty until a ``capital_candidate`` is registered and has
passed the evidence gates.

DISTANCE DEFINITION (``NEAR_TRIGGER_DEFINITION_VERSION``)
---------------------------------------------------------
Per CONJUNCT, never composite.  For a conjunct that holds when ``value`` reaches
``threshold`` in some direction, ``distance`` is the remaining move, in the
conjunct's own unit, until it holds: ``<= 0`` means the conjunct already holds.
``near_band`` is the conjunct's own declared tolerance, in the same unit.  A state
is ``near`` only when the strategy has not fired, at least one conjunct does not
hold, and EVERY non-holding conjunct is within its own band.  There is no UI
proximity score and no percentage: a number blended across conjuncts has no unit
and would invite being read as a probability.  Changing any of the above bumps the
version, and the stored row names the version it was computed under.

STORAGE: one row per ``(strategy_version, instrument_id, cadence)``, upserted in
place; an evaluation of an OLDER bar never overwrites a newer one.  Row and byte
budgets are constants below and are enforced by the writer.
"""

from __future__ import annotations

import json
import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Any, Final, Literal, get_args

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from app.services.strategy_cadence import EVALUATION_CADENCES
from app.services.strategy_manifest import STRATEGY_MANIFEST, StrategyEntry

NEAR_TRIGGER_DEFINITION_VERSION: Final = "near-trigger-v1"

PreTriggerState = Literal["near", "not_near", "fired", "not_evaluable"]
PRETRIGGER_STATES: Final[frozenset[str]] = frozenset(get_args(PreTriggerState))

#: Budgets.  The table's CHECK caps ``distances`` at 1024 bytes of jsonb text.  The writer
#: refuses at 768 so a number that jsonb re-renders longer (``1e-05`` -> ``0.00001``)
#: cannot pass here and then fail the CHECK mid-batch.  ``PRETRIGGER_MAX_ROWS`` bounds the whole table
#: (measured need is in the proposal
#: doc: the validated universe is ~6.5k instruments, and only capital candidates write).
PRETRIGGER_MAX_ROW_BYTES: Final = 768
PRETRIGGER_MAX_ROWS: Final = 100_000
#: Rows whose bar is older than this are pruned; the table holds LATEST state only.
PRETRIGGER_RETENTION_DAYS: Final = 14
#: A drill-through page can never return more than this many instrument rows.
PRETRIGGER_DRILLDOWN_MAX: Final = 200


class PreTriggerRefused(ValueError):
    """The write would break the gate, the declared cadence or a budget."""


@dataclass(frozen=True)
class ConjunctDistance:
    """One conjunct's distance, in its own unit.  No composite exists."""

    conjunct: str
    value: float
    threshold: float
    #: Remaining move until the conjunct holds; ``<= 0`` means it already holds.
    distance: float
    near_band: float
    unit: str

    def __post_init__(self) -> None:
        if not self.conjunct.strip() or not self.unit.strip():
            raise ValueError("a conjunct distance needs a name and a unit")
        if not all(math.isfinite(x) for x in (self.value, self.threshold, self.distance, self.near_band)):
            raise ValueError(f"{self.conjunct}: distances must be finite")
        if self.near_band < 0:
            raise ValueError(f"{self.conjunct}: near_band must be >= 0")

    @property
    def holds(self) -> bool:
        return self.distance <= 0

    @property
    def within_band(self) -> bool:
        return self.distance <= self.near_band

    def as_json(self) -> dict[str, object]:
        return {
            "conjunct": self.conjunct,
            "value": self.value,
            "threshold": self.threshold,
            "distance": self.distance,
            "near_band": self.near_band,
            "unit": self.unit,
        }


def classify_pretrigger(
    distances: Sequence[ConjunctDistance], *, fired: bool, evaluable: bool = True
) -> PreTriggerState:
    """Observation state from per-conjunct distances.  See the module docstring."""
    if not evaluable:
        return "not_evaluable"
    if fired:
        return "fired"
    pending = [d for d in distances if not d.holds]
    if pending and all(d.within_band for d in pending):
        return "near"
    return "not_near"


@dataclass(frozen=True)
class PreTriggerRow:
    strategy_id: str
    strategy_version: str
    instrument_id: int
    cadence: str
    state: PreTriggerState
    #: The COMPLETED bar of ``cadence`` the state was computed for.
    evaluated_for: date
    distances: tuple[ConjunctDistance, ...] = ()

    def distances_json(self) -> list[dict[str, object]]:
        return [d.as_json() for d in self.distances]


def distances_bytes(distances: Sequence[ConjunctDistance]) -> int:
    """Bytes of the JSON text the table's CHECK measures (Postgres jsonb text form)."""
    return len(json.dumps([d.as_json() for d in distances], separators=(", ", ": ")).encode())


def assert_pretrigger_eligible(
    strategy_id: str, cadence: str, manifest: Mapping[str, StrategyEntry] = STRATEGY_MANIFEST
) -> StrategyEntry:
    """The gate: only a live ``capital_candidate`` at its declared cadence may write."""
    entry = manifest.get(strategy_id)
    if entry is None:
        raise PreTriggerRefused(f"{strategy_id} is not a registered strategy")
    if entry.purpose != "capital_candidate":
        raise PreTriggerRefused(
            f"{strategy_id} is {entry.purpose}, not capital_candidate: near-trigger state is not built for rules "
            "that are permanently ineligible for capital (#2465 gate)"
        )
    if entry.retired_reason is not None:
        raise PreTriggerRefused(f"{strategy_id} is retired")
    if cadence not in EVALUATION_CADENCES or cadence != entry.evaluation_cadence:
        raise PreTriggerRefused(
            f"{strategy_id} declares cadence {entry.evaluation_cadence!r}; refusing state for {cadence!r}"
        )
    return entry


_UPSERT = """
INSERT INTO strategy_pretrigger_state (
    strategy_version, instrument_id, cadence, strategy_id, state,
    evaluated_for, evaluated_at, definition_version, distances
) VALUES (
    %(strategy_version)s, %(instrument_id)s, %(cadence)s, %(strategy_id)s, %(state)s,
    %(evaluated_for)s, %(evaluated_at)s, %(definition_version)s, %(distances)s
)
ON CONFLICT (strategy_version, instrument_id, cadence) DO UPDATE SET
    strategy_id        = EXCLUDED.strategy_id,
    state              = EXCLUDED.state,
    evaluated_for      = EXCLUDED.evaluated_for,
    evaluated_at       = EXCLUDED.evaluated_at,
    definition_version = EXCLUDED.definition_version,
    distances          = EXCLUDED.distances
WHERE strategy_pretrigger_state.evaluated_for <= EXCLUDED.evaluated_for
RETURNING (xmax = 0) AS inserted
"""


def upsert_pretrigger_state(
    conn: psycopg.Connection[Any],
    rows: Sequence[PreTriggerRow],
    *,
    evaluated_at: datetime,
    manifest: Mapping[str, StrategyEntry] = STRATEGY_MANIFEST,
) -> int:
    """Upsert the LATEST state per key; return rows inserted or refreshed.

    Validates every row before writing any (the gate, the declared cadence, the
    per-row byte budget), then enforces the table-wide row budget inside the same
    transaction so an overshoot rolls the batch back.  A row for an OLDER bar than
    the stored one is skipped, never applied.
    """
    for row in rows:
        assert_pretrigger_eligible(row.strategy_id, row.cadence, manifest)
        if row.state not in PRETRIGGER_STATES:
            raise PreTriggerRefused(f"unknown pre-trigger state {row.state!r}")
        # near / not_near are derived from the distances; a caller cannot label them otherwise.
        # fired and not_evaluable come from the signal scan, not from the distances.
        if row.state in ("near", "not_near") and row.state != classify_pretrigger(row.distances, fired=False):
            raise PreTriggerRefused(
                f"{row.strategy_id}/{row.instrument_id}: state {row.state!r} disagrees with its distances"
            )
        size = distances_bytes(row.distances)
        if size > PRETRIGGER_MAX_ROW_BYTES:
            raise PreTriggerRefused(
                f"{row.strategy_id}/{row.instrument_id}: distances are {size} bytes, "
                f"over the {PRETRIGGER_MAX_ROW_BYTES} budget"
            )
    written = 0
    inserted = 0
    with conn.transaction():
        for row in rows:
            cur = conn.execute(
                _UPSERT,
                {
                    "strategy_version": row.strategy_version,
                    "instrument_id": row.instrument_id,
                    "cadence": row.cadence,
                    "strategy_id": row.strategy_id,
                    "state": row.state,
                    "evaluated_for": row.evaluated_for,
                    "evaluated_at": evaluated_at,
                    "definition_version": NEAR_TRIGGER_DEFINITION_VERSION,
                    "distances": Jsonb(row.distances_json()),
                },
            )
            written += cur.rowcount
            returned = cur.fetchone()
            if returned is not None and returned[0]:
                inserted += 1
        # Refreshing existing keys cannot grow the table: only count when a new key was added.
        # The budget is per strategy, so another strategy's rows never reject this batch.
        if inserted:
            for strategy_id, n in conn.execute(
                "SELECT strategy_id, count(*) FROM strategy_pretrigger_state "
                "WHERE strategy_id = ANY(%s) GROUP BY strategy_id",
                ([r.strategy_id for r in rows],),
            ).fetchall():
                if int(n) > PRETRIGGER_MAX_ROWS:
                    raise PreTriggerRefused(
                        f"{strategy_id} would hold {n} pre-trigger rows, over the {PRETRIGGER_MAX_ROWS} budget"
                    )
    return written


def prune_pretrigger_state(conn: psycopg.Connection[Any], *, today: date) -> int:
    """Delete rows whose bar is older than the retention horizon; return the count."""
    cutoff = today - timedelta(days=PRETRIGGER_RETENTION_DAYS)
    return conn.execute("DELETE FROM strategy_pretrigger_state WHERE evaluated_for < %s", (cutoff,)).rowcount


@dataclass(frozen=True)
class CadenceSummary:
    """Aggregate operator view for one cadence: counts and the next evaluation, no rows."""

    cadence: str
    counts: Mapping[str, int]
    total: int
    latest_evaluated_for: date | None
    next_evaluation_at: datetime


def next_evaluation_at(cadence: str, now: datetime) -> datetime:
    """When the cadence's scheduler job next fires (UTC), from the scheduler's own cadence."""
    from app.services.strategy_cadence import cadence_spec
    from app.workers.scheduler import _JOBS_BY_NAME, compute_next_run

    return compute_next_run(_JOBS_BY_NAME[cadence_spec(cadence).job_name].cadence, now.astimezone(UTC))


def read_pretrigger_summary(conn: psycopg.Connection[Any], *, now: datetime) -> list[CadenceSummary]:
    """One summary per DECLARED cadence (a cadence with no rows still reports its next time)."""
    counts: dict[str, dict[str, int]] = {c: dict.fromkeys(sorted(PRETRIGGER_STATES), 0) for c in EVALUATION_CADENCES}
    latest: dict[str, date | None] = dict.fromkeys(EVALUATION_CADENCES)
    for cadence, state, n, newest in conn.execute(
        "SELECT cadence, state, count(*), max(evaluated_for) FROM strategy_pretrigger_state GROUP BY cadence, state"
    ).fetchall():
        if cadence not in counts:
            continue
        counts[cadence][state] = int(n)
        if latest[cadence] is None or newest > latest[cadence]:  # type: ignore[operator]
            latest[cadence] = newest
    return [
        CadenceSummary(
            cadence=cadence,
            counts=counts[cadence],
            total=sum(counts[cadence].values()),
            latest_evaluated_for=latest[cadence],
            next_evaluation_at=next_evaluation_at(cadence, now),
        )
        for cadence in sorted(EVALUATION_CADENCES)
    ]


def read_pretrigger_drilldown(
    conn: psycopg.Connection[Any], *, strategy_id: str, cadence: str, limit: int = 50
) -> list[dict[str, Any]]:
    """The deliberate per-instrument drill-through: one strategy, one cadence, bounded."""
    capped = max(1, min(limit, PRETRIGGER_DRILLDOWN_MAX))
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(
            """
            SELECT instrument_id, state, evaluated_for, definition_version, distances
            FROM strategy_pretrigger_state
            WHERE strategy_id = %(strategy_id)s AND cadence = %(cadence)s
            ORDER BY (state = 'near') DESC, evaluated_for DESC, instrument_id
            LIMIT %(limit)s
            """,
            {"strategy_id": strategy_id, "cadence": cadence, "limit": capped},
        )
        return list(cur.fetchall())


__all__ = [
    "NEAR_TRIGGER_DEFINITION_VERSION",
    "PRETRIGGER_DRILLDOWN_MAX",
    "PRETRIGGER_MAX_ROWS",
    "PRETRIGGER_MAX_ROW_BYTES",
    "PRETRIGGER_RETENTION_DAYS",
    "PRETRIGGER_STATES",
    "CadenceSummary",
    "ConjunctDistance",
    "PreTriggerRefused",
    "PreTriggerRow",
    "PreTriggerState",
    "assert_pretrigger_eligible",
    "classify_pretrigger",
    "distances_bytes",
    "next_evaluation_at",
    "prune_pretrigger_state",
    "read_pretrigger_drilldown",
    "read_pretrigger_summary",
    "upsert_pretrigger_state",
]
