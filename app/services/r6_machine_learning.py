"""Frozen, fail-closed protocol for the R6 machine-learning ranking arm.

This module intentionally contains no feature reader or trainer.  The R6
point-in-time gate currently refuses the complete input family set, so fitting
either model would turn mutable historical rows into a performance claim.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import date
from typing import Final

from app.services.research_point_in_time import R6RankingIdentity, R6RankingRequest, execute_r6_ranking


@dataclass(frozen=True)
class Feature:
    """One preregistered input; names are stable identifiers, not SQL fields."""

    name: str
    family: str


@dataclass(frozen=True)
class TemporalSplit:
    """An inclusive, chronological evaluation interval."""

    name: str
    start: date
    end: date


@dataclass(frozen=True)
class ModelDeclaration:
    name: str
    features: tuple[Feature, ...]
    hidden_layers: tuple[int, ...]
    activation: str | None


@dataclass(frozen=True)
class DeclaredDecisionSession:
    """One gated session, explicitly assigned to one frozen temporal split."""

    split: str
    session: date


@dataclass(frozen=True)
class ComparisonOutcome:
    """The ordered comparison that must be recorded before model selection."""

    linear_features: tuple[Feature, ...]
    neural_features: tuple[Feature, ...]


FROZEN_FEATURES: Final = (
    Feature(name="momentum_12m_skip_1m", family="momentum"),
    Feature(name="turnover_21d", family="liquidity"),
    Feature(name="realized_volatility_21d", family="volatility"),
)
"""Published dominant families, fixed before any R6 historical outcome is read."""

TEMPORAL_SPLITS: Final = (
    TemporalSplit(name="train", start=date(2015, 1, 2), end=date(2019, 12, 31)),
    TemporalSplit(name="validation", start=date(2020, 1, 2), end=date(2021, 12, 31)),
    TemporalSplit(name="sealed_test", start=date(2022, 1, 3), end=date(2024, 8, 30)),
)
"""Strict train, validation and sealed-test order; no shuffling or k-folds."""

LINEAR_BASELINE: Final = ModelDeclaration(
    name="linear_rank", features=FROZEN_FEATURES, hidden_layers=(), activation=None
)
NEURAL_NETWORK: Final = ModelDeclaration(
    name="mlp_rank", features=FROZEN_FEATURES, hidden_layers=(32, 16), activation="relu"
)


def _validate_declaration() -> None:
    if not FROZEN_FEATURES or len({feature.name for feature in FROZEN_FEATURES}) != len(FROZEN_FEATURES):
        raise ValueError("machine-learning features must be non-empty and unique")
    if LINEAR_BASELINE.features != FROZEN_FEATURES or NEURAL_NETWORK.features != FROZEN_FEATURES:
        raise ValueError("linear baseline and neural network must share the frozen features")
    if any(split.start > split.end for split in TEMPORAL_SPLITS):
        raise ValueError("machine-learning temporal splits must have a valid date range")
    if any(left.end >= right.start for left, right in zip(TEMPORAL_SPLITS, TEMPORAL_SPLITS[1:], strict=False)):
        raise ValueError("machine-learning temporal splits must be disjoint and chronological")


_validate_declaration()


def run_declared_evaluation(
    *,
    decision_sessions: tuple[DeclaredDecisionSession, ...],
    train_linear: Callable[[], None],
    train_neural_network: Callable[[], None],
    report_comparison: Callable[[ComparisonOutcome], None],
) -> ComparisonOutcome:
    """Gate every declared split, then order baseline, neural model and report."""
    _validate_declaration()
    expected_splits = {split.name: split for split in TEMPORAL_SPLITS}
    if {session.split for session in decision_sessions} != set(expected_splits) or len(decision_sessions) != len(
        expected_splits
    ):
        raise ValueError("machine-learning evaluation requires one decision session for every temporal split")
    for declared in decision_sessions:
        split = expected_splits[declared.split]
        if type(declared.session) is not date or not split.start <= declared.session <= split.end:
            raise ValueError("decision session must fall inside its declared temporal split")
    for declared in decision_sessions:
        execute_r6_ranking(
            R6RankingRequest(identity=R6RankingIdentity.MACHINE_LEARNING, decision_session=declared.session)
        )
    train_linear()
    train_neural_network()
    outcome = ComparisonOutcome(
        linear_features=LINEAR_BASELINE.features,
        neural_features=NEURAL_NETWORK.features,
    )
    report_comparison(outcome)
    return outcome


__all__ = [
    "ComparisonOutcome",
    "DeclaredDecisionSession",
    "FROZEN_FEATURES",
    "LINEAR_BASELINE",
    "NEURAL_NETWORK",
    "TEMPORAL_SPLITS",
    "Feature",
    "ModelDeclaration",
    "TemporalSplit",
    "run_declared_evaluation",
]
