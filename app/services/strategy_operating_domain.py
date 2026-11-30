"""Where a strategy candidate is proven to work, and when it abstains (#2508).

The proven domain is only what ``assess_recent_stability`` passed: a declared
cohort that stayed economically positive in two walk-forward folds and a later
untouched or prospective interval. Failed cohorts are kept beside it. The
abstention conditions are the named refusals in ``strategy_decision_contexts``.

⚠ RESEARCH ONLY. This readout is rendered beside ``allocation_ready`` and never
feeds it. A cohort shown as proven here is not a filter on what the engine may
hold; using it as one would select a cell on its own discovery outcomes.
``tests/test_strategy_operating_domain.py`` pins the overview endpoint as the
only importer.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Final, Literal

import psycopg
import psycopg.rows

from app.services.strategy_cohort_report import CohortStability, StabilityRefusal

DomainStatus = Literal["proven", "not_proven"]
NotProvenReason = Literal["no_stored_cohort_evidence", "no_cohort_stable"]

#: ``build_decision_context`` writes ``missing:<input>,<input>,...``.
_MISSING_PREFIX: Final = "missing:"


@dataclass(frozen=True)
class AbstentionCondition:
    """One named reason the candidate refused, and how many decisions it refused."""

    reason: str
    decision_count: int


@dataclass(frozen=True)
class FailedCohort:
    cohort: str
    refusals: tuple[StabilityRefusal, ...]


@dataclass(frozen=True)
class DecisionContextCounts:
    eligible: int
    refused: int
    conditions: tuple[AbstentionCondition, ...]


EMPTY_COUNTS: Final = DecisionContextCounts(eligible=0, refused=0, conditions=())


@dataclass(frozen=True)
class OperatingDomain:
    status: DomainStatus
    not_proven_reason: NotProvenReason | None
    proven_cohorts: tuple[str, ...]
    failed_cohorts: tuple[FailedCohort, ...]
    decisions_recorded: int
    eligible_decisions: int
    refused_decisions: int
    abstention_conditions: tuple[AbstentionCondition, ...]
    research_only: Literal[True] = True


def abstention_conditions_for(reason_counts: Mapping[str, int]) -> tuple[AbstentionCondition, ...]:
    """Split stored refusal reasons (with their decision counts) into one count per condition.

    A condition's own detail after ``:`` (the VIX bar dates) is dropped, so a
    stale source on two different days is one condition, not two.
    """
    counts: Counter[str] = Counter()
    for reason, decisions in reason_counts.items():
        body = reason.removeprefix(_MISSING_PREFIX)
        for name in {part.split(":", 1)[0] for part in body.split(",") if part}:
            counts[name] += decisions
    return tuple(AbstentionCondition(name, counts[name]) for name in sorted(counts))


def derive_operating_domain(
    stabilities: Sequence[CohortStability],
    counts: DecisionContextCounts,
) -> OperatingDomain:
    proven = tuple(sorted(item.key.label for item in stabilities if item.stable))
    failed = tuple(
        FailedCohort(item.key.label, item.refusals)
        for item in sorted(stabilities, key=lambda item: item.key)
        if not item.stable
    )
    reason: NotProvenReason | None
    if proven:
        reason = None
    elif not stabilities:
        reason = "no_stored_cohort_evidence"
    else:
        reason = "no_cohort_stable"
    return OperatingDomain(
        status="proven" if proven else "not_proven",
        not_proven_reason=reason,
        proven_cohorts=proven,
        failed_cohorts=failed,
        decisions_recorded=counts.eligible + counts.refused,
        eligible_decisions=counts.eligible,
        refused_decisions=counts.refused,
        abstention_conditions=counts.conditions,
    )


_COUNTS_SQL: Final = """
    SELECT strategy_id, strategy_version, candidate_verdict, refusal_reason, count(*) AS decisions
      FROM strategy_decision_contexts
     WHERE (strategy_id, strategy_version) IN (
               SELECT * FROM unnest(%(strategy_ids)s::text[], %(versions)s::text[])
           )
     GROUP BY strategy_id, strategy_version, candidate_verdict, refusal_reason
"""


def load_decision_context_counts(
    conn: psycopg.Connection[Any], *, versions: Mapping[str, str]
) -> Mapping[tuple[str, str], DecisionContextCounts]:
    """Eligible/refused counts and abstention conditions per (strategy, version).

    ``versions`` maps strategy id to its SCAN version (contexts hang off
    ``strategy_signals``). Only those exact pairs are read, so a version string
    another strategy also uses is not pulled in.
    """
    eligible: Counter[tuple[str, str]] = Counter()
    refused: Counter[tuple[str, str]] = Counter()
    reasons: dict[tuple[str, str], Counter[str]] = {}
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            _COUNTS_SQL,
            {"strategy_ids": list(versions), "versions": list(versions.values())},
        )
        for row in cur.fetchall():
            key = (str(row["strategy_id"]), str(row["strategy_version"]))
            decisions = int(row["decisions"])
            # sql/302 CHECKs: the verdict is 'eligible' or 'refused', and
            # refusal_reason is non-NULL exactly when the verdict is 'refused'.
            if row["candidate_verdict"] == "eligible":
                eligible[key] += decisions
            else:
                refused[key] += decisions
                reasons.setdefault(key, Counter())[str(row["refusal_reason"])] += decisions
    return {
        key: DecisionContextCounts(
            eligible=eligible[key],
            refused=refused[key],
            conditions=abstention_conditions_for(reasons.get(key, Counter())),
        )
        for key in eligible.keys() | refused.keys()
    }


__all__ = [
    "EMPTY_COUNTS",
    "AbstentionCondition",
    "DecisionContextCounts",
    "FailedCohort",
    "OperatingDomain",
    "abstention_conditions_for",
    "derive_operating_domain",
    "load_decision_context_counts",
]
