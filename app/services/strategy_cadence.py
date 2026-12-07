"""Strategy evaluation cadence and confirmation basis (#2465).

Spec: ``docs/proposals/ta/2026-12-06-strategy-cadence-and-pretrigger.md``.

THE DEFECT THIS CLOSES
----------------------
``strategy_signal_scan`` evaluates COMPLETED ``price_daily`` bars one bar in
arrears, and nothing in the manifest said so.  A reader (or a UI) could therefore
believe the system responds intra-day.  It does not: the sampled rule is "the bar
closed and the condition held", and the backtest evidence was produced on exactly
that rule.  Showing or acting on a FORMING bar changes the rule, and attaches an
unvalidated decision to daily-close evidence.

So cadence and confirmation basis are declared per manifest entry and are
execution semantics, not presentation.

⚠⚠ IDENTITY WITHOUT ROTATION.  ``StrategyIdentity.version`` hashes the bytes of
``strategy_registry.py`` and the strategy's ``params``.  Editing the registry would
rotate every stored version, stranding every track record for a field none of them
changed.  The daily default therefore adds NOTHING to ``params`` (every existing
version is unchanged — pinned by a test), and any OTHER cadence must put itself in
``params`` (:func:`cadence_identity_violations`), so an intraday strategy is
necessarily a different version with its own evidence.

⚠ NO INTRADAY CADENCE IS REGISTERED.  Adding one is a new :class:`CadenceSpec`
plus a new pre-registered strategy version, backtested and forward-validated on
the same bar cadence, spread/cost model and session rules it will execute.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Final, Literal, get_args

#: Closed vocabulary, derived everywhere via ``get_args`` (no restated lists).
EvaluationCadence = Literal["completed_daily_bar"]
ConfirmationBasis = Literal["completed_bar_close"]
#: What a fired signal executes against: the already-declared next executable
#: fill (``signal_ledger.resolve_fills``), never the bar that confirmed it.
FillBasis = Literal["next_executable_fill"]

EVALUATION_CADENCES: Final[frozenset[str]] = frozenset(get_args(EvaluationCadence))
CONFIRMATION_BASES: Final[frozenset[str]] = frozenset(get_args(ConfirmationBasis))

#: The cadence every strategy had before #2465.  Adds nothing to identity params.
DEFAULT_CADENCE: Final[EvaluationCadence] = "completed_daily_bar"
DEFAULT_CONFIRMATION_BASIS: Final[ConfirmationBasis] = "completed_bar_close"

#: Params keys an identity must carry when its cadence is not the default.
IDENTITY_CADENCE_KEY: Final = "evaluation_cadence"
IDENTITY_CONFIRMATION_KEY: Final = "confirmation_basis"


@dataclass(frozen=True)
class CadenceSpec:
    """One cadence's contract.  ``job_name`` is the scheduler job that evaluates it."""

    cadence: EvaluationCadence
    confirmation_basis: ConfirmationBasis
    fill_basis: FillBasis
    #: ``True`` only for sub-day cadences.  A daily-close cadence never claims
    #: sub-day responsiveness.
    intraday: bool
    job_name: str
    #: Expected spacing between evaluations, in minutes, for missed-run telemetry.
    #: Daily cadences are calendar-day spaced; the scheduler's own Cadence decides
    #: the actual fire times, this is the grace unit.
    interval_minutes: int
    #: Evaluations that may be late before the cadence reads ``late`` / ``missed``.
    grace_evaluations: int

    def __post_init__(self) -> None:
        if self.cadence not in EVALUATION_CADENCES:
            raise ValueError(f"unknown evaluation cadence {self.cadence!r}")
        if self.confirmation_basis not in CONFIRMATION_BASES:
            raise ValueError(f"unknown confirmation basis {self.confirmation_basis!r}")
        if self.interval_minutes < 1 or self.grace_evaluations < 0:
            raise ValueError(f"{self.cadence}: interval_minutes must be >= 1 and grace_evaluations >= 0")
        if not self.intraday and self.interval_minutes < 24 * 60:
            raise ValueError(f"{self.cadence}: a non-intraday cadence cannot evaluate more often than daily")


#: The scheduler job name is restated here rather than imported: the scheduler
#: imports services lazily and this module sits below it.  ``test_strategy_cadence``
#: pins it equal to ``scheduler.JOB_STRATEGY_SIGNAL_SCAN``.
CADENCE_SPECS: Mapping[str, CadenceSpec] = MappingProxyType(
    {
        "completed_daily_bar": CadenceSpec(
            cadence="completed_daily_bar",
            confirmation_basis="completed_bar_close",
            fill_basis="next_executable_fill",
            intraday=False,
            job_name="strategy_signal_scan",
            interval_minutes=24 * 60,
            grace_evaluations=1,
        ),
    }
)


def cadence_spec(cadence: str) -> CadenceSpec:
    try:
        return CADENCE_SPECS[cadence]
    except KeyError:
        raise ValueError(f"unknown evaluation cadence {cadence!r}; must be one of {sorted(CADENCE_SPECS)}") from None


def validate_declaration(strategy_id: str, cadence: str, confirmation_basis: str) -> None:
    """Refuse an unknown cadence/basis or a pair the cadence's spec does not allow."""
    if cadence not in EVALUATION_CADENCES:
        raise ValueError(
            f"{strategy_id} declares unknown evaluation_cadence {cadence!r}; must be one of "
            f"{sorted(EVALUATION_CADENCES)}"
        )
    if confirmation_basis not in CONFIRMATION_BASES:
        raise ValueError(
            f"{strategy_id} declares unknown confirmation_basis {confirmation_basis!r}; must be one of "
            f"{sorted(CONFIRMATION_BASES)}"
        )
    spec = cadence_spec(cadence)
    if confirmation_basis != spec.confirmation_basis:
        raise ValueError(
            f"{strategy_id} pairs cadence {cadence!r} with confirmation_basis {confirmation_basis!r}; "
            f"that cadence confirms on {spec.confirmation_basis!r}"
        )


def cadence_identity_violations(
    *, strategy_id: str, cadence: str, confirmation_basis: str, params: Mapping[str, object]
) -> list[str]:
    """Reasons an identity does not carry its declared cadence (empty = fine).

    The default cadence must add NOTHING (so no stored version rotates); any other
    must carry both keys with the declared values.
    """
    if cadence == DEFAULT_CADENCE and confirmation_basis == DEFAULT_CONFIRMATION_BASIS:
        stray = [key for key in (IDENTITY_CADENCE_KEY, IDENTITY_CONFIRMATION_KEY) if key in params]
        return [f"{strategy_id}: default cadence must not appear in identity params ({key})" for key in stray]
    problems: list[str] = []
    if params.get(IDENTITY_CADENCE_KEY) != cadence:
        problems.append(f"{strategy_id}: non-default cadence {cadence!r} missing from identity params")
    if params.get(IDENTITY_CONFIRMATION_KEY) != confirmation_basis:
        problems.append(f"{strategy_id}: confirmation_basis {confirmation_basis!r} missing from identity params")
    return problems


__all__ = [
    "CADENCE_SPECS",
    "CONFIRMATION_BASES",
    "DEFAULT_CADENCE",
    "DEFAULT_CONFIRMATION_BASIS",
    "EVALUATION_CADENCES",
    "IDENTITY_CADENCE_KEY",
    "IDENTITY_CONFIRMATION_KEY",
    "CadenceSpec",
    "ConfirmationBasis",
    "EvaluationCadence",
    "FillBasis",
    "cadence_identity_violations",
    "cadence_spec",
    "validate_declaration",
]
