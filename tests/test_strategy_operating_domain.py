"""Operating domain and abstention readout (#2508)."""

from __future__ import annotations

import ast
from pathlib import Path

from app.services.strategy_cohort_report import UNPOOLED_KEY, CohortKey, CohortStability, StabilityRefusal
from app.services.strategy_operating_domain import (
    AbstentionCondition,
    DecisionContextCounts,
    abstention_conditions_for,
    derive_operating_domain,
)

_PRICE_KEY = CohortKey(("price_band",), ("20_to_50",))
_NO_CONTEXTS = DecisionContextCounts(eligible=0, refused=0, conditions=())


def _stability(key: CohortKey, *, stable: bool) -> CohortStability:
    refusals: tuple[StabilityRefusal, ...] = () if stable else ("cohort_not_economically_positive_in_every_window",)
    return CohortStability(key=key, stable=stable, window_count=3, refusals=refusals)


def test_no_stored_cohort_evidence_is_named_not_assumed() -> None:
    domain = derive_operating_domain((), _NO_CONTEXTS)

    assert domain.status == "not_proven"
    assert domain.not_proven_reason == "no_stored_cohort_evidence"
    assert domain.proven_cohorts == ()
    assert domain.failed_cohorts == ()
    assert domain.research_only is True


def test_only_a_stable_declared_cohort_is_proven_and_failures_stay_visible() -> None:
    domain = derive_operating_domain(
        (_stability(_PRICE_KEY, stable=True), _stability(UNPOOLED_KEY, stable=False)),
        _NO_CONTEXTS,
    )

    assert domain.status == "proven"
    assert domain.not_proven_reason is None
    assert domain.proven_cohorts == ("price_band=20_to_50",)
    assert [(item.cohort, item.refusals) for item in domain.failed_cohorts] == [
        ("all", ("cohort_not_economically_positive_in_every_window",))
    ]
    assert domain.research_only is True


def test_every_cohort_unstable_is_not_proven_with_its_own_reason() -> None:
    domain = derive_operating_domain((_stability(UNPOOLED_KEY, stable=False),), _NO_CONTEXTS)

    assert domain.status == "not_proven"
    assert domain.not_proven_reason == "no_cohort_stable"
    assert domain.proven_cohorts == ()


def test_refusal_reasons_split_into_counted_conditions_without_dates() -> None:
    conditions = abstention_conditions_for(
        {
            "missing:as_traded_price_basis,spread_bps": 4,
            "missing:as_traded_price_basis,vix_stale_source:2026-09-07<expected:2026-09-04": 2,
            "missing:as_traded_price_basis,vix_stale_source:2026-11-27<expected:2026-11-26": 1,
            "missing:point_in_time_classification": 1,
        }
    )

    assert conditions == (
        AbstentionCondition("as_traded_price_basis", 7),
        AbstentionCondition("point_in_time_classification", 1),
        AbstentionCondition("spread_bps", 4),
        AbstentionCondition("vix_stale_source", 3),
    )


def test_decision_counts_pass_through_to_the_domain() -> None:
    counts = DecisionContextCounts(
        eligible=2,
        refused=3,
        conditions=(AbstentionCondition("spread_bps", 3),),
    )
    domain = derive_operating_domain((), counts)

    assert domain.decisions_recorded == 5
    assert domain.eligible_decisions == 2
    assert domain.refused_decisions == 3
    assert domain.abstention_conditions == (AbstentionCondition("spread_bps", 3),)


def test_the_readout_is_never_an_allocation_control() -> None:
    """Research-only slices must not reach allocation, promotion or execution.

    The overview endpoint is the one permitted reader; it renders the domain
    beside `allocation_ready` and never feeds it into that verdict.
    """
    app_root = Path(__file__).resolve().parents[1] / "app"
    importers: set[str] = set()
    for path in app_root.rglob("*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            names: list[str] = []
            if isinstance(node, ast.ImportFrom) and node.module:
                names = [node.module]
            elif isinstance(node, ast.Import):
                names = [alias.name for alias in node.names]
            if any(name == "app.services.strategy_operating_domain" for name in names):
                importers.add(path.relative_to(app_root.parent).as_posix())

    assert importers == {"app/api/strategies.py"}
