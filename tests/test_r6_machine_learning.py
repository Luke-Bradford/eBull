from __future__ import annotations

from datetime import date

import pytest

from app.services.r6_machine_learning import (
    FROZEN_FEATURES,
    LINEAR_BASELINE,
    NEURAL_NETWORK,
    TEMPORAL_SPLITS,
    ComparisonOutcome,
    DeclaredDecisionSession,
    run_declared_evaluation,
)
from app.services.research_point_in_time import PointInTimeUnavailableError


def test_declaration_freezes_published_feature_families_and_architecture() -> None:
    assert tuple(feature.family for feature in FROZEN_FEATURES) == (
        "momentum",
        "liquidity",
        "volatility",
    )
    assert len({feature.name for feature in FROZEN_FEATURES}) == len(FROZEN_FEATURES)
    assert NEURAL_NETWORK.hidden_layers == (32, 16)
    assert NEURAL_NETWORK.activation == "relu"


def test_temporal_splits_are_ordered_disjoint_and_walk_forward_only() -> None:
    assert tuple(split.name for split in TEMPORAL_SPLITS) == ("train", "validation", "sealed_test")
    assert all(split.start <= split.end for split in TEMPORAL_SPLITS)
    assert all(left.end < right.start for left, right in zip(TEMPORAL_SPLITS, TEMPORAL_SPLITS[1:]))


def test_linear_baseline_uses_the_identical_frozen_feature_set() -> None:
    assert LINEAR_BASELINE.features == FROZEN_FEATURES
    assert NEURAL_NETWORK.features == FROZEN_FEATURES


def test_evaluation_refuses_before_any_trainer_runs() -> None:
    trained: list[str] = []

    def train_linear() -> None:
        trained.append("linear")

    def train_neural_network() -> None:
        trained.append("neural_network")

    with pytest.raises(PointInTimeUnavailableError, match="no admissible historical read path"):
        run_declared_evaluation(
            decision_sessions=(
                DeclaredDecisionSession(split="train", session=date(2019, 12, 31)),
                DeclaredDecisionSession(split="validation", session=date(2021, 12, 31)),
                DeclaredDecisionSession(split="sealed_test", session=date(2024, 8, 30)),
            ),
            train_linear=train_linear,
            train_neural_network=train_neural_network,
            report_comparison=lambda _outcome: None,
        )

    assert trained == []


def test_evaluation_rejects_a_session_outside_its_declared_split() -> None:
    with pytest.raises(ValueError, match="must fall inside its declared temporal split"):
        run_declared_evaluation(
            decision_sessions=(
                DeclaredDecisionSession(split="train", session=date(1999, 1, 4)),
                DeclaredDecisionSession(split="validation", session=date(2021, 12, 31)),
                DeclaredDecisionSession(split="sealed_test", session=date(2024, 8, 30)),
            ),
            train_linear=lambda: None,
            train_neural_network=lambda: None,
            report_comparison=lambda _outcome: None,
        )


def test_evaluation_runs_linear_then_neural_then_reports(monkeypatch: pytest.MonkeyPatch) -> None:
    import app.services.r6_machine_learning as machine_learning

    order: list[str] = []
    monkeypatch.setattr(machine_learning, "execute_r6_ranking", lambda _request: None)

    outcome = run_declared_evaluation(
        decision_sessions=tuple(
            DeclaredDecisionSession(split=split.name, session=split.start) for split in TEMPORAL_SPLITS
        ),
        train_linear=lambda: order.append("linear"),
        train_neural_network=lambda: order.append("neural"),
        report_comparison=lambda _result: order.append("report"),
    )

    assert order == ["linear", "neural", "report"]
    assert isinstance(outcome, ComparisonOutcome)
