"""The strategy manifest — enumeration that cannot be forgotten (#2394 §2).

Spec: ``docs/proposals/ta/2026-08-08-strategy-runner-and-manifest.md`` §2.
Registry contract: ``app/services/strategy_registry.py`` (phase 3a). Refs #2240.

THE DEFECT THIS CLOSES
----------------------
There was no enumeration of strategies anywhere — no ``__all__``, no registry
list. Every caller imported modules by name, so the strategy set was whatever a
given script happened to import. Measured on this tree by
``scripts/verify_2394_strategy_manifest.py --census`` (nothing here is
hardcoded): the per-module import counts are lopsided, which is why every
phase-5 run report carries S-1 and S-3 figures and not S-2 and S-4. **Not a
decision — an import list.** Adding S-5 means finding every one of those sites,
and forgetting one produces a silently smaller population rather than an error,
which is criterion 9's *"exclusion is visible rather than assumed harmless"*
failing one layer up from where it was fixed.

⚠⚠ THIS IS A SEPARATE MODULE AND **NOT** ``strategy_registry.py``, WHICH IS
WHERE SPEC §2 PUT IT. Three reasons, the first of which is measurable:

1. ``StrategyIdentity.version`` hashes ``_module_hash()`` — the bytes of
   ``strategy_registry.py``. A manifest living there would move **every stored
   strategy version every time a strategy is added**, so registering S-5 would
   invalidate S-1's entire track record for no reason of S-1's. This module
   leaves those bytes untouched, and that is checkable rather than asserted:
   ``verify_2394_strategy_manifest.py --identity`` diffs the file against
   ``origin/main`` and re-derives all four versions.
2. The registry is imported **by** every strategy module, so it cannot import
   them back. A bottom-of-file import would work only by accident of ordering.
3. ``ExitRegime`` lives in ``position_builder``. Putting the manifest in the
   registry would couple the pure signal contract to the position layer, and
   every strategy module would then import the backtester transitively.

⚠⚠ AND IT IS NOT INSIDE ``app/services/strategies/`` EITHER, WHICH IS WHERE IT
WAS FIRST WRITTEN. ``tests/test_strategy_registry.py::TestInputRuleSetsAre
Complete`` walks every module in that package and requires any imported
``app.services`` module carrying a ``RULE_SET_VERSION`` to be inside
``INPUT_RULE_SETS``. This module imports ``position_builder``, which has one — so
the guard failed, correctly, on the first run of the fast tier.

The two obvious answers are both wrong. Adding ``position_builder`` to
``INPUT_RULE_SETS`` would move every strategy identity, which is reason 1 above
happening by another route. Excluding this file from the walk would weaken a
guard that is working. The manifest is not a strategy — it computes no verdict —
so it belongs outside the package the guard scopes to, and the guard's reach is
left exactly as it was.

⚠ A CORRECTION TO SPEC §1, which says *"``STRATEGY_SET_ID`` … Adding or removing
a strategy changes the set, so the manifest is versioned by it."* It does not,
and must not: ``STRATEGY_SET_ID`` is a literal in the registry, and no field of
``StrategyIdentity`` is a function of manifest membership. S-1's signals are not
changed by S-5 existing, so S-1's version must not move when S-5 lands. The set
id names the **contract** version, not the membership.

⚠ WHAT THE MANIFEST DOES NOT CARRY: per-strategy *tuning*. No thresholds, no
windows, no cost overrides. That is #2333's stance inherited verbatim — *"a
field they must remember to fill is the same omission with a nicer name"*.

⚠ WHAT IT DOES CARRY, AND WHY THAT IS NOT TUNING: the OPERATIONAL CONTRACT. A
runner cannot invoke a strategy at all without knowing whether it is
``per_series`` or ``cross_sectional``, which ``signal_kind`` legs it emits, and
which exit regime resolves its outcomes. Omitting those forces the runner back
into per-strategy ``if`` branches — the same defect in a new location.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence, Set
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from types import MappingProxyType
from typing import Final, Literal, Protocol, get_args

from app.services.indicator_series import BarSeries, Universe
from app.services.market_regime import RegimeSeries
from app.services.outcome_resolver import ExitLevels, UnresolvedReason, exit_levels_are_orderable
from app.services.position_builder import ExitRegime
from app.services.strategies.s1_time_series_momentum import S1_STRATEGY_ID, s1_identity, s1_signals
from app.services.strategies.s2_cross_sectional_momentum import (
    MIN_CROSS_SECTION,
    S2_STRATEGY_ID,
    rebalance_dates,
    s2_identity,
    s2_member,
    s2_select,
)
from app.services.strategies.s3_mean_reversion_in_trend import MAX_HOLD_BARS as S3_MAX_HOLD_BARS
from app.services.strategies.s3_mean_reversion_in_trend import S3_STRATEGY_ID, s3_identity, s3_signals
from app.services.strategies.s4_volatility_compression_breakout import MAX_HOLD_BARS as S4_MAX_HOLD_BARS
from app.services.strategies.s4_volatility_compression_breakout import (
    S4_STRATEGY_ID,
    s4_exit_bracket,
    s4_identity,
    s4_signals,
)
from app.services.strategies.s5_support_bounce import (
    MAX_HOLD_BARS as S5_MAX_HOLD_BARS,
)
from app.services.strategies.s5_support_bounce import (
    S5_STRATEGY_ID,
    s5_exit_bracket,
    s5_identity,
    s5_signals,
)
from app.services.strategies.s6_resistance_breakout import (
    MAX_HOLD_BARS as S6_MAX_HOLD_BARS,
)
from app.services.strategies.s6_resistance_breakout import (
    S6_STRATEGY_ID,
    s6_exit_bracket,
    s6_identity,
    s6_signals,
)
from app.services.strategies.s7_trend_pullback import (
    MAX_HOLD_BARS as S7_MAX_HOLD_BARS,
)
from app.services.strategies.s7_trend_pullback import (
    S7_STRATEGY_ID,
    s7_exit_bracket,
    s7_identity,
    s7_signals,
)
from app.services.strategies.s8_range_mean_reversion import (
    MAX_HOLD_BARS as S8_MAX_HOLD_BARS,
)
from app.services.strategies.s8_range_mean_reversion import (
    S8_STRATEGY_ID,
    s8_exit_bracket,
    s8_identity,
    s8_signals,
)
from app.services.strategies.s9_squeeze_expansion import (
    MAX_HOLD_BARS as S9_MAX_HOLD_BARS,
)
from app.services.strategies.s9_squeeze_expansion import (
    S9_STRATEGY_ID,
    s9_exit_bracket,
    s9_identity,
    s9_signals,
)
from app.services.strategies.s10_relative_strength_leader import (
    MIN_CROSS_SECTION as S10_MIN_CROSS_SECTION,
)
from app.services.strategies.s10_relative_strength_leader import (
    S10_STRATEGY_ID,
    s10_entry_member,
    s10_entry_select,
    s10_exit_member,
    s10_exit_select,
    s10_identity,
    s10_rebalance_dates,
)
from app.services.strategies.s11_volatile_regime_gated_breakout import (
    S11_STRATEGY_ID,
    s11_exit_bracket,
    s11_identity,
    s11_signals,
)
from app.services.strategies.s12_cheapest_band_price_gated_breakout import (
    S12_STRATEGY_ID,
    s12_exit_bracket,
    s12_identity,
    s12_signals,
)
from app.services.strategy_cadence import ConfirmationBasis, EvaluationCadence, validate_declaration
from app.services.strategy_exit_levels_batch import (
    s4_exit_levels_batch,
    s5_exit_levels_batch,
    s6_exit_levels_batch,
    s7_exit_levels_batch,
    s8_exit_levels_batch,
    s9_exit_levels_batch,
)
from app.services.strategy_price_basis import PriceBasisSeries
from app.services.strategy_registry import (
    SIGNAL_KINDS,
    CrossSectionalMember,
    CrossSectionalSelect,
    NotEvaluableReason,
    SignalKind,
    StrategyIdentity,
    StrategySignal,
)

#: How the runner has to invoke this strategy. ``per_series`` takes one
#: instrument's bars; ``cross_sectional`` needs a whole panel on a date, because
#: "hold the top decile" is a statement about the cross-section and not about
#: any one member (see ``strategy_registry.evaluate_cross_sectional``).
StrategyClass = Literal["per_series", "cross_sectional"]
StrategyPurpose = Literal["harness_validation", "capital_candidate"]

#: ⚠ DERIVED, never restated — the closed-vocabulary-in-N-places defect the
#: registry already fixed with ``get_args`` (#2218).
STRATEGY_CLASSES: frozenset[str] = frozenset(get_args(StrategyClass))
STRATEGY_PURPOSES: frozenset[str] = frozenset(get_args(StrategyPurpose))

#: #3471 spec §8. The AI-discretionary-v1 trial's two legs carry a THIRD purpose, ``demo_trial``.
#: They are deliberately NOT manifest entries: they have no signal function or runner, and every
#: backtest and evidence path iterates ``STRATEGY_MANIFEST``. ``registered_strategy_purpose`` reads
#: this set after the manifest, so every capital and promotion chokepoint — all of which already
#: consult it and require ``capital_candidate`` — refuses them with no change of its own. The
#: control plane's two narrow branches (``promote_strategy`` refuses every advancing stage;
#: ``configure_deployment`` admits a paper deployment only) are the whole of what they may do.
DemoTrialPurpose = Literal["demo_trial"]
#: #3515 adds fund-v1's two legs (fund-v1 spec §7), under the same restriction. #2842 adds
#: ``ranking-pot-v1`` (ranking-pot spec §7.1): one placed book; its shadow and controls are computed, so they
#: have no strategy id. ⚠ Membership here is the PURPOSE only: the AI-trial loader still refuses a pot signal
#: (it has no AI-trial pair), and the AI-trial start gate counts pot lifecycles as non-trial (spec §7.3).
#: #3822 adds ``momentum-30``, the monthly momentum book (``app.services.momentum_book``), demo only.
DEMO_TRIAL_STRATEGY_IDS: Final[frozenset[str]] = frozenset(
    {
        "ai-discretionary-v1",
        "ai-discretionary-v1-control",
        "ai-discretionary-fund-v1",
        "ai-discretionary-fund-v1-control",
        "ranking-pot-v1",
        "momentum-30",
    }
)
#: The purpose any registered strategy id resolves to: a manifest purpose, or ``demo_trial``.
RegisteredPurpose = StrategyPurpose | DemoTrialPurpose


class IdentityFactory(Protocol):
    """``s*_identity``. Both arguments are required — criterion 11 puts the
    universe and the cost model *inside* the identity."""

    def __call__(self, *, universe: Universe, cost_model_id: str) -> StrategyIdentity: ...


class PerSeriesSignals(Protocol):
    """The uniform per-series call. Every leg the strategy emits, in one list.

    ⚠ ``masked_reason`` is one name for what the catalogue spells two ways:
    ``s1_signals``/``s3_signals`` take ``close_reason`` (they read only closes),
    ``s4_signals`` takes ``masked_reason`` (it reads all four OHLC fields). The
    adapters below are exactly where that difference is absorbed — a runner
    passing ``close_reason=`` to S-4 is a ``TypeError`` at call time, which is
    the 19-call-site problem wearing a keyword.
    """

    def __call__(
        self,
        series: BarSeries,
        *,
        universe: Universe,
        masked_reason: NotEvaluableReason,
        regime: RegimeSeries,
        price_basis: PriceBasisSeries,
    ) -> list[StrategySignal]: ...

    # ⚠⚠ ``regime`` IS ON THE UNIFORM CALL, NOT ON THE STRATEGIES THAT USE IT.
    # S-1..S-4 ignore it; S-5..S-10 gate on it. Putting it here rather than
    # branching per strategy is the same choice this module already made for
    # ``masked_reason``: the adapters absorb the difference, and a runner cannot
    # forget to supply it for the one strategy that needs it.
    #
    # ⚠ The alternative — a ``requires_regime`` flag with a runner branch —
    # reintroduces exactly the per-strategy ``if`` this module exists to delete,
    # and the branch would be the thing nobody updates when S-11 arrives.
    #
    # ⚠ Safe for identities: ``StrategyIdentity.version`` hashes
    # ``strategy_registry.py``, NOT this module (see the module docstring,
    # reason 1). Editing the manifest moves no stored strategy version.
    #
    # ⚠⚠ ``price_basis`` (#2840) JOINS FOR THE SAME REASON, and it is the second
    # test of the decision above. S-1..S-11 ignore it; S-12 declares it as its
    # FIRST ``StrategyInput``. The rejected alternative here was not a flag but
    # an S-12-only keyword, which is worse: both runners dispatch through
    # ``strategy_segmented_evaluation.segmented_signals``, whose single
    # ``entry.signals(...)`` call cannot carry a per-strategy argument at all.
    #
    # ⚠ NO DEFAULT, on either protocol. A default would have to be either a
    # certifying carrier — which silently admits every un-migrated call site,
    # the exact fail-open ``strategy_price_basis`` exists to refuse — or a
    # refusing one, which silently stops S-12 trading. Both are decisions
    # wearing a convenience, so the argument is required and the 38 call sites
    # were migrated by hand.


class MemberStager(Protocol):
    """The uniform cross-sectional call: one member's contribution to the panel.

    ⚠ This is the MEMBER entry point, not ``s2_signals``. ``s2_signals`` holds
    the whole panel in memory and says so; a full-corpus runner must stream one
    series at a time through this and ``select``, which is what
    ``StagedMember`` is public for.

    ⚠⚠ ``regime`` IS ON THE UNIFORM CALL — the same decision
    ``PerSeriesSignals`` records above, for the same reason: S-2 ignores it,
    S-10's entry leg gates on it, and the adapters absorb the difference so a
    runner cannot forget to supply it for the one member that needs it.

    ⚠⚠ ``ratio_basis`` IS ``BarSeries | None`` AND HAS NO DEFAULT (#2834 §7
    item 2). ``None`` means "this path did not build a split-consistent basis",
    and a member that needs one (S-2) refuses on it. A bare default of
    ``series`` would re-open the silent class ``s2_member``'s own no-default
    ``ratio_basis`` closes: an as-traded ratio across a split is the split.
    ``RATIO_BASIS_CONSUMERS`` names the members that read it.
    """

    def __call__(
        self,
        series: BarSeries,
        *,
        panel_decision_dates: Set[date],
        universe: Universe,
        masked_reason: NotEvaluableReason,
        regime: RegimeSeries,
        price_basis: PriceBasisSeries,
        ratio_basis: BarSeries | None,
    ) -> CrossSectionalMember: ...


class DecisionCalendar(Protocol):
    """The panel dates this strategy may act on, from the panel's union calendar.

    ⚠ Returns ``None`` for a strategy with no calendar, rather than being absent
    for one. That is what makes the runner branch-free::

        regime = entry.exit_regime(entry.decision_calendar(calendar))

    "No calendar" and "a calendar with no dates" stay distinguishable, which is
    the same distinction ``ExitRegime.__post_init__`` already refuses to lose.
    """

    def __call__(self, calendar: Iterable[date]) -> frozenset[date] | None: ...


class ExitRegimeFactory(Protocol):
    """Which close sources this strategy declares — spec §3's table, executable.

    ⚠ The table exists today only as prose in ``ExitRegime``'s docstring, and
    every caller hand-builds the dataclass from it (``verify_2240_position_
    builder.py`` builds S-1's and S-3's; nothing builds S-2's or S-4's). A
    docstring cannot be iterated and cannot be wrong-in-CI, which is the same
    reason this manifest exists at all.
    """

    def __call__(self, decision_dates: frozenset[date] | None) -> ExitRegime: ...


class ExitLevelsFactory(Protocol):
    """A level strategy's causal bracket construction at one filled entry."""

    def __call__(
        self,
        series: BarSeries,
        *,
        signal_index: int,
        entry_price: Decimal,
        universe: Universe,
    ) -> ExitLevels | UnresolvedReason: ...


class ExitLevelsBatchFactory(Protocol):
    """A level strategy's brackets for several fills in one immutable series."""

    def __call__(
        self,
        series: BarSeries,
        *,
        requests: Sequence[tuple[int, Decimal]],
        universe: Universe,
    ) -> Sequence[ExitLevels | UnresolvedReason]: ...


@dataclass(frozen=True)
class CrossSectionalLeg:
    """One additional ranked leg of a cross-sectional strategy — S-10's exit.

    A LEG OBJECT rather than parallel ``exit_member`` / ``exit_select`` /
    ``exit_min_participants`` fields on ``StrategyEntry`` (Codex ckpt-1): the
    three are meaningless apart, and parallel optional columns are an
    increasingly unvalidated two-column structure the tagged-union
    ``__post_init__`` below would have to keep re-learning.

    ``min_participants`` is PER LEG deliberately — S-10 sets both legs to the
    same floor, but an exit band and an entry decile protect different things
    and a future strategy may need them apart.
    """

    member: MemberStager
    select: CrossSectionalSelect
    min_participants: int

    def __post_init__(self) -> None:
        if self.min_participants < 1:
            raise ValueError(f"min_participants must be at least 1, got {self.min_participants}")


@dataclass(frozen=True)
class StrategyEntry:
    """One registered strategy: how to identify it, how to invoke it, how it exits.

    ⚠ A TAGGED UNION, checked rather than documented. ``strategy_class`` selects
    which invocation fields must be present, and ``__post_init__`` refuses an
    entry that populates the other arm — an entry declaring ``per_series`` while
    carrying a ``select`` is a registration whose two halves disagree, and the
    runner would honour whichever half it happened to read.
    """

    strategy_id: str
    purpose: StrategyPurpose
    identity: IdentityFactory
    strategy_class: StrategyClass
    #: The legs this strategy emits. S-1/S-3 emit entry AND exit; S-2/S-4 entry
    #: only. A runner reading this knows whether an absent exit row is a missing
    #: write or the strategy's design.
    signal_kinds: frozenset[SignalKind]
    exit_regime: ExitRegimeFactory
    decision_calendar: DecisionCalendar
    #: #2465. How often, and on what confirmed state, this strategy is evaluated.
    #: Execution semantics, not presentation: a daily-close strategy evaluates only
    #: AFTER the completed bar and targets the already-declared next executable fill.
    #: Required, so no strategy can be registered without saying so. Identity-bearing
    #: via ``strategy_cadence.cadence_identity_violations`` (the default adds nothing
    #: to params, so no stored version rotates).
    evaluation_cadence: EvaluationCadence
    confirmation_basis: ConfirmationBasis
    #: ``per_series`` only.
    signals: PerSeriesSignals | None = None
    #: ``cross_sectional`` only, all three together.
    member: MemberStager | None = None
    select: CrossSectionalSelect | None = None
    min_participants: int | None = None
    #: ``cross_sectional`` only, optional — a SECOND ranked leg (S-10's exit).
    #: Present iff ``"exit"`` is among ``signal_kinds``: a cross-sectional
    #: strategy's exit verdicts can only come from a ranked leg, so declaring
    #: one without the other is a registration whose halves disagree.
    exit_leg: CrossSectionalLeg | None = None
    #: Level-based only. Its absence is a named runner exclusion rather than a
    #: silent max-hold fallback.
    exit_levels: ExitLevelsFactory | None = None
    #: Optional result-equivalent batch form. It may share immutable indicator
    #: work, never entry-specific prices or signal indices.
    exit_levels_batch: ExitLevelsBatchFactory | None = None
    #: #2845. Set iff this strategy is retired: it produces NO new evidence, and
    #: this string is the named reason every surface reports instead of a silent
    #: skip. ``None`` is the live state.
    #:
    #: ⚠⚠ A retired entry STAYS IN THE MANIFEST. Membership is what keeps its
    #: stored results resolvable -- ``registered_strategy_purpose``,
    #: ``current_result_versions`` and the ``/strategies`` card all key on it, and
    #: deleting the entry would strand immutable result rows at a version the code
    #: no longer produces. Only RUNNABILITY changes.
    #:
    #: ⚠ Deliberately NOT part of the identity hash, which comes from the
    #: ``identity`` factory rather than from this dataclass. If it ever entered,
    #: retiring a strategy would rotate its version and falsify exactly the claim
    #: above. Pinned by a test rather than left as a reading.
    retired_reason: str | None = None

    def __post_init__(self) -> None:
        if not self.strategy_id.strip():
            raise ValueError("strategy_id must be a non-empty declaration")
        if self.retired_reason is not None and not self.retired_reason.strip():
            # Blank and whitespace-only are the same defect: both render an empty
            # exclusion in the UI and in a job note, which reads as "retired for no
            # reason" -- the silent skip this field exists to prevent.
            raise ValueError(f"{self.strategy_id} declares a blank retired_reason; retirement must name its reason")
        validate_declaration(self.strategy_id, self.evaluation_cadence, self.confirmation_basis)
        if self.purpose not in STRATEGY_PURPOSES:
            raise ValueError(f"unknown strategy purpose {self.purpose!r}; must be one of {sorted(STRATEGY_PURPOSES)}")
        if self.strategy_class not in STRATEGY_CLASSES:
            raise ValueError(
                f"unknown strategy class {self.strategy_class!r}; must be one of {sorted(STRATEGY_CLASSES)}"
            )
        # ⚠ A comprehension rather than set difference: ``signal_kinds`` is
        # typed ``frozenset[SignalKind]`` and ``SIGNAL_KINDS`` is the runtime
        # ``frozenset[str]``, and set operators are invariant in the element
        # type. The membership test is what is actually wanted — an untyped
        # caller can pass any string, which is the case being refused.
        unknown = {kind for kind in self.signal_kinds if kind not in SIGNAL_KINDS}
        if unknown:
            raise ValueError(f"unknown signal kinds {sorted(unknown)}; must be within {sorted(SIGNAL_KINDS)}")
        if "entry" not in self.signal_kinds:
            raise ValueError(
                f"{self.strategy_id} declares {sorted(self.signal_kinds)} and no entry leg — an exit-only "
                "strategy has no position to close, and outcome resolution consumes fired ENTRIES"
            )
        cross_sectional_fields = (self.member, self.select, self.min_participants)
        if self.strategy_class == "per_series":
            if self.signals is None:
                raise ValueError(f"{self.strategy_id} is per_series and declares no signals function")
            if any(field is not None for field in cross_sectional_fields) or self.exit_leg is not None:
                raise ValueError(
                    f"{self.strategy_id} is per_series but carries cross-sectional fields — the runner would "
                    "invoke whichever half it read first"
                )
        else:
            if self.signals is not None:
                raise ValueError(f"{self.strategy_id} is cross_sectional but carries a per-series signals function")
            if any(field is None for field in cross_sectional_fields):
                raise ValueError(
                    f"{self.strategy_id} is cross_sectional and must declare member, select and "
                    "min_participants together — a panel runner needs all three to rank anything"
                )
            if (self.exit_leg is not None) != ("exit" in self.signal_kinds):
                raise ValueError(
                    f"{self.strategy_id} declares signal_kinds {sorted(self.signal_kinds)} with "
                    f"exit_leg {'present' if self.exit_leg is not None else 'absent'} — a cross-sectional "
                    "exit verdict can only come from a ranked exit leg, so the two must agree"
                )
        if self.min_participants is not None and self.min_participants < 1:
            raise ValueError(f"min_participants must be at least 1, got {self.min_participants}")
        if self.exit_levels_batch is not None and self.exit_levels is None:
            raise ValueError(
                f"{self.strategy_id} declares batch exit levels without the scalar factory used as its oracle"
            )


def _no_decision_calendar(calendar: Iterable[date]) -> frozenset[date] | None:
    """A per-series strategy acts on every bar it is evaluable at, not on a calendar."""
    return None


def _s1_signals(
    series: BarSeries,
    *,
    universe: Universe,
    masked_reason: NotEvaluableReason,
    regime: RegimeSeries,  # noqa: ARG001 - uniform call; S-1 does not gate on regime
    price_basis: PriceBasisSeries,  # noqa: ARG001 - uniform call; see PerSeriesSignals
) -> list[StrategySignal]:
    return s1_signals(series, universe=universe, close_reason=masked_reason)


def _s3_signals(
    series: BarSeries,
    *,
    universe: Universe,
    masked_reason: NotEvaluableReason,
    regime: RegimeSeries,  # noqa: ARG001 - uniform call; S-3 does not gate on regime
    price_basis: PriceBasisSeries,  # noqa: ARG001 - uniform call; see PerSeriesSignals
) -> list[StrategySignal]:
    return s3_signals(series, universe=universe, close_reason=masked_reason)


def _s4_signals(
    series: BarSeries,
    *,
    universe: Universe,
    masked_reason: NotEvaluableReason,
    regime: RegimeSeries,  # noqa: ARG001 - uniform call; S-4 does not gate on regime
    price_basis: PriceBasisSeries,  # noqa: ARG001 - uniform call; see PerSeriesSignals
) -> list[StrategySignal]:
    return s4_signals(series, universe=universe, masked_reason=masked_reason)


def _s2_member(
    series: BarSeries,
    *,
    panel_decision_dates: Set[date],
    universe: Universe,
    masked_reason: NotEvaluableReason,
    regime: RegimeSeries,  # noqa: ARG001 - uniform call; S-2 does not gate on regime
    price_basis: PriceBasisSeries,  # noqa: ARG001 - uniform call; S-2 reads ratio_basis, not the carrier
    ratio_basis: BarSeries | None,
) -> CrossSectionalMember:
    # ⚠⚠ #2834 §7 item 2 — THE CALLER BUILDS THE RATIO BASIS, BECAUSE ONLY THE
    # CALLER KNOWS THE CORPUS. This adapter serves two:
    #
    # * LIVE SCAN — ``price_daily``. eToro back-adjusts its candles, so the bars
    #   are already split-consistent and the scan passes ``ratio_basis=series``
    #   as a declaration; a second correction would apply the split twice.
    # * RESEARCH BACKTEST — ``research_price_daily``. ``backtest_run`` builds the
    #   basis with ``research_split_corrected_reader.load_ratio_basis``, which
    #   corrects an `unadjusted` + stamped archive (Intrader) and returns the
    #   series itself for a `split_adjusted` one, and refuses the rest.
    #
    # ``None`` is a path that built neither, and it REFUSES rather than falling
    # back to ``series``. ⚠ The refusal this replaces compared carrier VALUES
    # (``observed_unadjusted``) against archive BASES (``unadjusted``) and so
    # could never fire — and S-2 is not a ``PRICE_BASIS_CONSUMERS`` member, so
    # its carrier was all-``None`` anyway. Every S-2 backtest on the Intrader
    # pin silently scored the as-traded ratio. Keying on the ratio basis itself
    # removes the inference from a second object.
    if ratio_basis is None:
        raise ValueError(
            "S-2 needs a split-consistent ratio basis and this path supplied none: build it with "
            "research_split_corrected_reader.load_ratio_basis, or pass the series itself where the corpus is "
            "already split-adjusted (#2834 §7 item 2)"
        )
    return s2_member(
        series,
        ratio_basis=ratio_basis,
        panel_rebalance_dates=panel_decision_dates,
        universe=universe,
        close_reason=masked_reason,
    )


def _s10_entry_member(
    series: BarSeries,
    *,
    panel_decision_dates: Set[date],
    universe: Universe,
    masked_reason: NotEvaluableReason,
    regime: RegimeSeries,
    price_basis: PriceBasisSeries,  # noqa: ARG001 - uniform call; see PerSeriesSignals
    ratio_basis: BarSeries | None,  # noqa: ARG001 - uniform call; S-10 is not a RATIO_BASIS_CONSUMERS member
) -> CrossSectionalMember:
    """S-10's entry leg is the first cross-sectional member that reads ``regime``."""
    return s10_entry_member(
        series,
        panel_decision_dates=panel_decision_dates,
        universe=universe,
        close_reason=masked_reason,
        regime=regime,
    )


def _s10_exit_member(
    series: BarSeries,
    *,
    panel_decision_dates: Set[date],
    universe: Universe,
    masked_reason: NotEvaluableReason,
    regime: RegimeSeries,  # noqa: ARG001 - deliberate: a missing benchmark must never refuse an exit (S-7's rule)
    price_basis: PriceBasisSeries,  # noqa: ARG001 - uniform call; see PerSeriesSignals
    ratio_basis: BarSeries | None,  # noqa: ARG001 - uniform call; S-10 is not a RATIO_BASIS_CONSUMERS member
) -> CrossSectionalMember:
    return s10_exit_member(
        series,
        panel_decision_dates=panel_decision_dates,
        universe=universe,
        close_reason=masked_reason,
    )


def _reject_decision_dates(strategy_id: str, decision_dates: frozenset[date] | None) -> None:
    """A per-series strategy handed a calendar is a runner bug, not a no-op.

    Silently ignoring it would let a caller believe S-1 rebalances monthly.
    """
    if decision_dates is not None:
        raise ValueError(
            f"{strategy_id} declares no decision calendar, so it cannot be given {len(decision_dates)} "
            "decision dates — pass the result of its own decision_calendar()"
        )


def _s1_exit_regime(decision_dates: frozenset[date] | None) -> ExitRegime:
    """§4 gives S-1 no holding bound, so ``signal_pair`` is its only close source.

    ⚠ Spec §5.3 flags that as a genuine open problem for the walk-forward
    embargo and recommends giving S-1 a declared bound. That would be a NEW
    strategy version and is not this ticket's to make — the manifest records
    what S-1 is today, not what it should become.
    """
    _reject_decision_dates(S1_STRATEGY_ID, decision_dates)
    return ExitRegime(signal_pair=True, level_based=False, max_hold_bars=None, rebalance_dates=None)


def _s2_exit_regime(decision_dates: frozenset[date] | None) -> ExitRegime:
    """S-2 closes on the calendar: its hold is *"until the next rebalance"*.

    ⚠ It declares NO ``max_hold_bars`` on purpose — approximating a month as 21
    bars would invent a parameter §4 does not give.
    """
    if decision_dates is None:
        raise ValueError(
            f"{S2_STRATEGY_ID} closes on its rebalance calendar and cannot be built without one — "
            "pass rebalance_dates(panel calendar)"
        )
    return ExitRegime(signal_pair=False, level_based=False, max_hold_bars=None, rebalance_dates=decision_dates)


def _s3_exit_regime(decision_dates: frozenset[date] | None) -> ExitRegime:
    """S-3 exits on its own exit leg OR on the hold cap.

    ⚠ ``level_based=False``: S-3 has no stop and no target — its exit is
    ``rsi_14 > 50`` — so ``ExitLevels`` cannot be constructed for it. That is
    ``ExitRegime``'s own correction to the catalogue's prose, carried here.
    """
    _reject_decision_dates(S3_STRATEGY_ID, decision_dates)
    return ExitRegime(signal_pair=True, level_based=False, max_hold_bars=S3_MAX_HOLD_BARS, rebalance_dates=None)


def _s4_exit_regime(decision_dates: frozenset[date] | None) -> ExitRegime:
    """S-4 exits on an ATR stop/target fixed at signal time, or on the hold cap.

    ``level_based=True`` and ``StrategyEntry.exit_levels`` move together: the
    regime tells the position builder an outcome is mandatory, while the
    manifest supplies the strategy-owned causal factory that can produce one.
    """
    _reject_decision_dates(S4_STRATEGY_ID, decision_dates)
    return ExitRegime(signal_pair=False, level_based=True, max_hold_bars=S4_MAX_HOLD_BARS, rebalance_dates=None)


def _s4_exit_levels(
    series: BarSeries,
    *,
    signal_index: int,
    entry_price: Decimal,
    universe: Universe,
) -> ExitLevels | UnresolvedReason:
    """Adapt S-4's hashed scalar oracle to the outcome reason contract.

    The batch adapter owns the typed refusal because changing the hashed S-4
    module merely to add an exception class would mint a new strategy version.
    For an orderable bracket the original scalar factory is still called and
    compared exactly, so the optimisation cannot silently become the formula.
    """
    (batched,) = s4_exit_levels_batch(
        series,
        requests=((signal_index, entry_price),),
        universe=universe,
    )
    if batched == "unorderable_exit_levels":
        return batched

    target, stop, max_hold = s4_exit_bracket(
        series,
        signal_index=signal_index,
        entry_price=entry_price,
        universe=universe,
    )
    scalar = ExitLevels(take_profit=target, stop_loss=stop, max_hold_bars=max_hold)
    if scalar != batched:
        raise RuntimeError("S-4 scalar and batch exit-level factories disagree")
    return scalar


def _s11_signals(
    series: BarSeries,
    *,
    universe: Universe,
    masked_reason: NotEvaluableReason,
    regime: RegimeSeries,
    price_basis: PriceBasisSeries,  # noqa: ARG001 - uniform call; see PerSeriesSignals
) -> list[StrategySignal]:
    """⚠ PASSES THE REGIME THROUGH. Copying ``_s4_signals`` — which drops it with
    a ``noqa: ARG001`` because S-4 does not gate — would silently un-gate S-11 and
    leave every test of the strategy module itself still passing.
    ``test_2840_manifest_adapter_gates`` asserts this directly.
    """
    return s11_signals(series, universe=universe, masked_reason=masked_reason, regime=regime)


def _s11_exit_regime(decision_dates: frozenset[date] | None) -> ExitRegime:
    """S-11's exits are S-4's — the gate conditions entry only."""
    _reject_decision_dates(S11_STRATEGY_ID, decision_dates)
    return ExitRegime(signal_pair=False, level_based=True, max_hold_bars=S4_MAX_HOLD_BARS, rebalance_dates=None)


def _s11_exit_levels(
    series: BarSeries,
    *,
    signal_index: int,
    entry_price: Decimal,
    universe: Universe,
) -> ExitLevels | UnresolvedReason:
    """S-11's bracket is S-4's, so the S-4 batch factory is its oracle too.

    ⚠ ``s11_exit_bracket`` is called rather than ``s4_exit_bracket`` even though
    it delegates: the comparison has to be against the factory the MANIFEST
    registered for this strategy, or a future divergence in S-11's bracket would
    pass a check that only ever looked at S-4's.
    """
    (batched,) = s4_exit_levels_batch(
        series,
        requests=((signal_index, entry_price),),
        universe=universe,
    )
    if batched == "unorderable_exit_levels":
        return batched

    target, stop, max_hold = s11_exit_bracket(
        series,
        signal_index=signal_index,
        entry_price=entry_price,
        universe=universe,
    )
    scalar = ExitLevels(take_profit=target, stop_loss=stop, max_hold_bars=max_hold)
    if scalar != batched:
        raise RuntimeError("S-11 scalar and batch exit-level factories disagree")
    return scalar


def _s12_signals(
    series: BarSeries,
    *,
    universe: Universe,
    masked_reason: NotEvaluableReason,
    regime: RegimeSeries,  # noqa: ARG001 - uniform call; S-12 gates on price, not regime
    price_basis: PriceBasisSeries,
) -> list[StrategySignal]:
    """⚠ DISCARDS the regime, unlike ``_s11_signals``, and that is correct here.

    S-12's gate reads the bar's own close. Passing the regime through would not
    change a verdict — ``s12_signals`` takes no such argument — but the ``noqa``
    is the honest marker that the omission is deliberate rather than the
    un-gating slip ``test_2840_manifest_adapter_gates`` exists to catch for S-11.
    ``test_2840_arm2_manifest_adapter_gates`` asserts the PRICE gate survives this
    adapter, which is the equivalent check for this strategy.

    ⚠⚠ ``price_basis`` IS THE ONE UNIFORM ARGUMENT THIS ADAPTER FORWARDS (#2840).
    S-12 is the only rule in the catalogue with an ABSOLUTE price threshold, so
    it is the only one for which a re-based level changes the answer — every
    other rule compares prices to prices. Carrying it on the uniform call rather
    than as an S-12 keyword is ``regime``'s decision for ``regime``'s reason: an
    S-12-only keyword is undeliverable through ``segmented_signals``.
    """
    return s12_signals(series, universe=universe, masked_reason=masked_reason, price_basis=price_basis)


def _s12_exit_regime(decision_dates: frozenset[date] | None) -> ExitRegime:
    """S-12's exits are S-4's — the gate conditions entry only."""
    _reject_decision_dates(S12_STRATEGY_ID, decision_dates)
    return ExitRegime(signal_pair=False, level_based=True, max_hold_bars=S4_MAX_HOLD_BARS, rebalance_dates=None)


def _s12_exit_levels(
    series: BarSeries,
    *,
    signal_index: int,
    entry_price: Decimal,
    universe: Universe,
) -> ExitLevels | UnresolvedReason:
    """S-12's bracket is S-4's, so the S-4 batch factory is its oracle too.

    ⚠ ``s12_exit_bracket`` is called rather than ``s4_exit_bracket`` even though it
    delegates: the comparison has to be against the factory the MANIFEST registered
    for this strategy, or a future divergence in S-12's bracket would pass a check
    that only ever looked at S-4's.
    """
    (batched,) = s4_exit_levels_batch(
        series,
        requests=((signal_index, entry_price),),
        universe=universe,
    )
    if batched == "unorderable_exit_levels":
        return batched

    target, stop, max_hold = s12_exit_bracket(
        series,
        signal_index=signal_index,
        entry_price=entry_price,
        universe=universe,
    )
    scalar = ExitLevels(take_profit=target, stop_loss=stop, max_hold_bars=max_hold)
    if scalar != batched:
        raise RuntimeError("S-12 scalar and batch exit-level factories disagree")
    return scalar


def _s9_signals(
    series: BarSeries,
    *,
    universe: Universe,
    masked_reason: NotEvaluableReason,
    regime: RegimeSeries,
    price_basis: PriceBasisSeries,  # noqa: ARG001 - uniform call; see PerSeriesSignals
) -> list[StrategySignal]:
    return s9_signals(series, universe=universe, masked_reason=masked_reason, regime=regime)


def _s9_exit_regime(decision_dates: frozenset[date] | None) -> ExitRegime:
    """S-9 exits on an entry-anchored ATR bracket fixed at signal time, or the hold cap."""
    _reject_decision_dates(S9_STRATEGY_ID, decision_dates)
    return ExitRegime(signal_pair=False, level_based=True, max_hold_bars=S9_MAX_HOLD_BARS, rebalance_dates=None)


def _s9_exit_levels(
    series: BarSeries,
    *,
    signal_index: int,
    entry_price: Decimal,
    universe: Universe,
) -> ExitLevels | UnresolvedReason:
    """Adapt S-9's bracket to the outcome reason contract."""
    try:
        target, stop, max_hold = s9_exit_bracket(
            series, signal_index=signal_index, entry_price=entry_price, universe=universe
        )
    except ValueError, IndexError:
        return "unorderable_exit_levels"
    if not exit_levels_are_orderable(entry_price=entry_price, take_profit=target, stop_loss=stop):
        return "unorderable_exit_levels"
    return ExitLevels(take_profit=target, stop_loss=stop, max_hold_bars=max_hold)


def _s7_signals(
    series: BarSeries,
    *,
    universe: Universe,
    masked_reason: NotEvaluableReason,
    regime: RegimeSeries,
    price_basis: PriceBasisSeries,  # noqa: ARG001 - uniform call; see PerSeriesSignals
) -> list[StrategySignal]:
    return s7_signals(series, universe=universe, masked_reason=masked_reason, regime=regime)


def _s7_exit_regime(decision_dates: frozenset[date] | None) -> ExitRegime:
    """S-7 exits on its own exit leg, an entry-anchored ATR stop, or the hold cap.

    ⚠⚠ THE FIRST REGIME DECLARING ``signal_pair`` AND ``level_based`` TOGETHER.
    That is S-7's §3 shape — a stop with no target plus a ``close < 50-SMA``
    exit rule — not a contradiction: ``build_positions`` evaluates every
    declared close source together and the earliest wins, so the two compose
    exactly as S-3's signal pair composes with its hold cap.
    """
    _reject_decision_dates(S7_STRATEGY_ID, decision_dates)
    return ExitRegime(signal_pair=True, level_based=True, max_hold_bars=S7_MAX_HOLD_BARS, rebalance_dates=None)


def _s7_exit_levels(
    series: BarSeries,
    *,
    signal_index: int,
    entry_price: Decimal,
    universe: Universe,
) -> ExitLevels | UnresolvedReason:
    """Adapt S-7's stop-only bracket to the outcome reason contract.

    ⚠ ``take_profit=None`` is the STOP-ONLY bracket ``outcome_resolver``
    documents — rules 2/3/5 of its precedence table are unreachable and the
    target-side close comes from the exit leg or the hold cap instead.
    ⚠ With no target, orderability still requires ``0 < stop < entry``. A
    low-priced high-ATR name can produce a non-positive stop, while a gap down
    can fill at or below the signal-time stop. Both mean the setup was already
    consumed before entry and become typed refusals rather than exceptions that
    abort the whole batch.
    """
    try:
        target, stop, max_hold = s7_exit_bracket(
            series, signal_index=signal_index, entry_price=entry_price, universe=universe
        )
    except ValueError, IndexError:
        # ⚠ BOTH, deliberately — `ValueError` is the bracket's own refusal (no
        # ATR); `IndexError` is an out-of-range `signal_index` inside
        # `atr_series`. A narrow except that reads as exhaustive is worse than
        # none (S-5's recorded lesson).
        return "unorderable_exit_levels"
    if not exit_levels_are_orderable(entry_price=entry_price, take_profit=target, stop_loss=stop):
        return "unorderable_exit_levels"
    return ExitLevels(take_profit=target, stop_loss=stop, max_hold_bars=max_hold)


def _s8_signals(
    series: BarSeries,
    *,
    universe: Universe,
    masked_reason: NotEvaluableReason,
    regime: RegimeSeries,
    price_basis: PriceBasisSeries,  # noqa: ARG001 - uniform call; see PerSeriesSignals
) -> list[StrategySignal]:
    return s8_signals(series, universe=universe, masked_reason=masked_reason, regime=regime)


def _s8_exit_regime(decision_dates: frozenset[date] | None) -> ExitRegime:
    """S-8 exits on the signal bar's middle band / an entry-anchored ATR stop, or the hold cap."""
    _reject_decision_dates(S8_STRATEGY_ID, decision_dates)
    return ExitRegime(signal_pair=False, level_based=True, max_hold_bars=S8_MAX_HOLD_BARS, rebalance_dates=None)


def _s8_exit_levels(
    series: BarSeries,
    *,
    signal_index: int,
    entry_price: Decimal,
    universe: Universe,
) -> ExitLevels | UnresolvedReason:
    """Adapt S-8's bracket to the outcome reason contract.

    ⚠ S-8's target is the signal bar's middle band while its stop is anchored
    to the fill. A gap up through the band on the open of ``t+1`` can therefore
    put the target at or below entry even when target remains above stop. The
    rule's thesis was consumed before the position existed, and an unresolved
    outcome is the truthful record of that.
    """
    try:
        target, stop, max_hold = s8_exit_bracket(
            series, signal_index=signal_index, entry_price=entry_price, universe=universe
        )
    except ValueError, IndexError:
        return "unorderable_exit_levels"
    if not exit_levels_are_orderable(entry_price=entry_price, take_profit=target, stop_loss=stop):
        return "unorderable_exit_levels"
    return ExitLevels(take_profit=target, stop_loss=stop, max_hold_bars=max_hold)


def _s5_signals(
    series: BarSeries,
    *,
    universe: Universe,
    masked_reason: NotEvaluableReason,
    regime: RegimeSeries,
    price_basis: PriceBasisSeries,  # noqa: ARG001 - uniform call; see PerSeriesSignals
) -> list[StrategySignal]:
    return s5_signals(series, universe=universe, masked_reason=masked_reason, regime=regime)


def _s5_exit_regime(decision_dates: frozenset[date] | None) -> ExitRegime:
    """S-5 exits on a level-anchored stop / ATR target fixed at signal time, or the hold cap."""
    _reject_decision_dates(S5_STRATEGY_ID, decision_dates)
    return ExitRegime(signal_pair=False, level_based=True, max_hold_bars=S5_MAX_HOLD_BARS, rebalance_dates=None)


def _s5_exit_levels(
    series: BarSeries,
    *,
    signal_index: int,
    entry_price: Decimal,
    universe: Universe,
) -> ExitLevels | UnresolvedReason:
    """Adapt S-5's bracket to the outcome reason contract. No ``regime`` — see `_s6_exit_levels`."""
    try:
        target, stop, max_hold = s5_exit_bracket(
            series, signal_index=signal_index, entry_price=entry_price, universe=universe
        )
    except ValueError, IndexError:
        # ⚠ BOTH, deliberately. `ValueError` is the bracket's own refusal (no ATR,
        # no level); `IndexError` is what an out-of-range `signal_index` produces
        # inside `atr_series` / `levels_at`. Catching only the first let a
        # per-bar failure abort the WHOLE outcome batch — a narrow except that
        # reads as exhaustive is worse than no except at all.
        return "unorderable_exit_levels"
    if not exit_levels_are_orderable(entry_price=entry_price, take_profit=target, stop_loss=stop):
        return "unorderable_exit_levels"
    return ExitLevels(take_profit=target, stop_loss=stop, max_hold_bars=max_hold)


def _s6_signals(
    series: BarSeries,
    *,
    universe: Universe,
    masked_reason: NotEvaluableReason,
    regime: RegimeSeries,
    price_basis: PriceBasisSeries,  # noqa: ARG001 - uniform call; see PerSeriesSignals
) -> list[StrategySignal]:
    """S-6 is the first strategy that actually reads ``regime`` — passed through."""
    return s6_signals(series, universe=universe, masked_reason=masked_reason, regime=regime)


def _s6_exit_regime(decision_dates: frozenset[date] | None) -> ExitRegime:
    """S-6 exits on a level-anchored stop / ATR target fixed at signal time, or the hold cap."""
    _reject_decision_dates(S6_STRATEGY_ID, decision_dates)
    return ExitRegime(signal_pair=False, level_based=True, max_hold_bars=S6_MAX_HOLD_BARS, rebalance_dates=None)


def _s6_exit_levels(
    series: BarSeries,
    *,
    signal_index: int,
    entry_price: Decimal,
    universe: Universe,
) -> ExitLevels | UnresolvedReason:
    """Adapt S-6's bracket to the outcome reason contract.

    ⚠ NO ``regime`` PARAMETER, and that is deliberate rather than an omission.
    A bracket is only ever requested for a signal that ALREADY FIRED, so the
    regime was permitted by construction at signal time. Threading it here would
    let a regime that has since moved refuse to produce a stop for a position
    that is already open — a gate that can retroactively remove an open
    position's exit is not a safety control. See `_resistance_below`.
    """
    try:
        target, stop, max_hold = s6_exit_bracket(
            series, signal_index=signal_index, entry_price=entry_price, universe=universe
        )
    except ValueError, IndexError:
        # The level or ATR is unevaluable at the signal bar. Typed refusal rather
        # than a raise: the outcome runner records an unresolved outcome, which is
        # the truthful state, and a raise would abort the whole batch for one bar.
        #
        # ⚠ BOTH exception types, deliberately. `ValueError` is the bracket's own
        # refusal; `IndexError` is what an out-of-range `signal_index` produces
        # inside `atr_series` / `levels_at`. A narrow except that reads as
        # exhaustive is worse than none.
        return "unorderable_exit_levels"
    if not exit_levels_are_orderable(entry_price=entry_price, take_profit=target, stop_loss=stop):
        # Reachable, and not a bug to prevent: the stop is anchored to the LEVEL
        # while the target is anchored to the ENTRY, so a fill far below the
        # level can put the stop at or above entry. That asymmetry is the rule
        # (see the S-6 module docstring), so an already-triggered bracket is a
        # real state to refuse.
        return "unorderable_exit_levels"
    return ExitLevels(take_profit=target, stop_loss=stop, max_hold_bars=max_hold)


def _s10_exit_regime(decision_dates: frozenset[date] | None) -> ExitRegime:
    """S-10 closes on its own ranked exit leg — ``signal_pair`` alone.

    ⚠ ``rebalance_dates`` stays ``None`` even though S-10 has a calendar: C4
    closes at "the next rebalance NOT RESELECTED", which is ENTRY-set
    retention, and S-10's retention is the wider top-three-decile band the
    exit leg carries. Declaring both would close band-surviving positions a
    month early. The calendar argument is still accepted (and ignored)
    because the runner hands every cross-sectional strategy its own
    ``decision_calendar`` output.
    """
    if decision_dates is None:
        raise ValueError(
            f"{S10_STRATEGY_ID} is cross_sectional and its runner must pass its decision calendar — "
            "a None here means the runner skipped decision_calendar()"
        )
    return ExitRegime(signal_pair=True, level_based=False, max_hold_bars=None, rebalance_dates=None)


# ---------------------------------------------------------------------------
# Retirement reasons (#2845)
# ---------------------------------------------------------------------------
#
# The operator's cut-and-reset (2026-08-22) retires eight of the ten on #2827's
# measurement.  Three verdict classes, because #2827 measured three and a single
# uniform string would throw that away.
#
# ⚠⚠ NO FIGURE FROM #2827 IS COPIED HERE.  A derived statistic written by hand
# goes stale silently in the place a reader trusts most, so these name the
# verdict CLASS and the ticket that holds the reproducible numbers.  Read them
# there: `gh issue view 2827 --comments`.
#
# ⚠ Retirement stops NEW evidence.  It deletes nothing, and it does not stop
# `run_outcome_resolution` draining already-fired signals -- see its own note.

_RETIRED_GROSS_NEGATIVE = (
    "retired 2026-08-22: measured gross-negative per trade at ZERO cost, so no cost "
    "reduction can reach the deflation bar (#2827, #2832)"
)

_RETIRED_NOT_A_COST_PROBLEM = (
    "retired 2026-08-22: measured gross-negative per trade at ZERO cost, and cost accounts "
    "for a minority of the loss -- the band sensitivity is far narrower than the loss "
    "itself, so this is not a cost problem in any arm (#2827, #2832)"
)

_RETIRED_SHORT_OF_THE_BAR = (
    "retired 2026-08-22: gross-POSITIVE but its gross trade Sharpe is an order below the "
    "deflation bar, and it is not one of the two candidates -- break-even at a realistic "
    "cost band, or an edge that is mostly an ambiguity-arm assumption (#2827, #2832)"
)


#: Every strategy in the catalogue, keyed by ``strategy_id``.
#:
#: ⚠⚠ COMPLETENESS IS A TEST, NOT A CONVENTION.
#: ``tests/test_strategy_manifest.py::TestManifestIsComplete`` walks every module
#: under ``app.services.strategies`` and fails if one exposing a
#: ``*_STRATEGY_ID`` is missing from here — the same pattern
#: ``TestInputRuleSetsAreComplete`` already proves for ``INPUT_RULE_SETS``. So a
#: strategy present in the tree but absent here **fails CI** rather than quietly
#: not running.
STRATEGY_MANIFEST: Mapping[str, StrategyEntry] = MappingProxyType(
    {
        S1_STRATEGY_ID: StrategyEntry(
            strategy_id=S1_STRATEGY_ID,
            purpose="harness_validation",
            identity=s1_identity,
            strategy_class="per_series",
            signal_kinds=frozenset({"entry", "exit"}),
            exit_regime=_s1_exit_regime,
            decision_calendar=_no_decision_calendar,
            evaluation_cadence="completed_daily_bar",
            confirmation_basis="completed_bar_close",
            signals=_s1_signals,
            retired_reason=_RETIRED_GROSS_NEGATIVE,
        ),
        S2_STRATEGY_ID: StrategyEntry(
            strategy_id=S2_STRATEGY_ID,
            purpose="harness_validation",
            identity=s2_identity,
            strategy_class="cross_sectional",
            signal_kinds=frozenset({"entry"}),
            exit_regime=_s2_exit_regime,
            decision_calendar=rebalance_dates,
            evaluation_cadence="completed_daily_bar",
            confirmation_basis="completed_bar_close",
            member=_s2_member,
            select=s2_select,
            min_participants=MIN_CROSS_SECTION,
            retired_reason=_RETIRED_NOT_A_COST_PROBLEM,
        ),
        S3_STRATEGY_ID: StrategyEntry(
            strategy_id=S3_STRATEGY_ID,
            purpose="harness_validation",
            identity=s3_identity,
            strategy_class="per_series",
            signal_kinds=frozenset({"entry", "exit"}),
            exit_regime=_s3_exit_regime,
            decision_calendar=_no_decision_calendar,
            evaluation_cadence="completed_daily_bar",
            confirmation_basis="completed_bar_close",
            signals=_s3_signals,
            retired_reason=_RETIRED_SHORT_OF_THE_BAR,
        ),
        S4_STRATEGY_ID: StrategyEntry(
            strategy_id=S4_STRATEGY_ID,
            purpose="harness_validation",
            identity=s4_identity,
            strategy_class="per_series",
            signal_kinds=frozenset({"entry"}),
            exit_regime=_s4_exit_regime,
            decision_calendar=_no_decision_calendar,
            evaluation_cadence="completed_daily_bar",
            confirmation_basis="completed_bar_close",
            signals=_s4_signals,
            exit_levels=_s4_exit_levels,
            exit_levels_batch=s4_exit_levels_batch,
        ),
        S5_STRATEGY_ID: StrategyEntry(
            strategy_id=S5_STRATEGY_ID,
            purpose="harness_validation",
            identity=s5_identity,
            strategy_class="per_series",
            signal_kinds=frozenset({"entry"}),
            exit_regime=_s5_exit_regime,
            decision_calendar=_no_decision_calendar,
            evaluation_cadence="completed_daily_bar",
            confirmation_basis="completed_bar_close",
            signals=_s5_signals,
            exit_levels=_s5_exit_levels,
            exit_levels_batch=s5_exit_levels_batch,
            retired_reason=_RETIRED_SHORT_OF_THE_BAR,
        ),
        S6_STRATEGY_ID: StrategyEntry(
            strategy_id=S6_STRATEGY_ID,
            purpose="harness_validation",
            identity=s6_identity,
            strategy_class="per_series",
            signal_kinds=frozenset({"entry"}),
            exit_regime=_s6_exit_regime,
            decision_calendar=_no_decision_calendar,
            evaluation_cadence="completed_daily_bar",
            confirmation_basis="completed_bar_close",
            signals=_s6_signals,
            exit_levels=_s6_exit_levels,
            exit_levels_batch=s6_exit_levels_batch,
            retired_reason=_RETIRED_GROSS_NEGATIVE,
        ),
        S7_STRATEGY_ID: StrategyEntry(
            strategy_id=S7_STRATEGY_ID,
            purpose="harness_validation",
            identity=s7_identity,
            strategy_class="per_series",
            signal_kinds=frozenset({"entry", "exit"}),
            exit_regime=_s7_exit_regime,
            decision_calendar=_no_decision_calendar,
            evaluation_cadence="completed_daily_bar",
            confirmation_basis="completed_bar_close",
            signals=_s7_signals,
            exit_levels=_s7_exit_levels,
            exit_levels_batch=s7_exit_levels_batch,
            retired_reason=_RETIRED_GROSS_NEGATIVE,
        ),
        S8_STRATEGY_ID: StrategyEntry(
            strategy_id=S8_STRATEGY_ID,
            purpose="harness_validation",
            identity=s8_identity,
            strategy_class="per_series",
            signal_kinds=frozenset({"entry"}),
            exit_regime=_s8_exit_regime,
            decision_calendar=_no_decision_calendar,
            evaluation_cadence="completed_daily_bar",
            confirmation_basis="completed_bar_close",
            signals=_s8_signals,
            exit_levels=_s8_exit_levels,
            exit_levels_batch=s8_exit_levels_batch,
        ),
        S9_STRATEGY_ID: StrategyEntry(
            strategy_id=S9_STRATEGY_ID,
            purpose="harness_validation",
            identity=s9_identity,
            strategy_class="per_series",
            signal_kinds=frozenset({"entry"}),
            exit_regime=_s9_exit_regime,
            decision_calendar=_no_decision_calendar,
            evaluation_cadence="completed_daily_bar",
            confirmation_basis="completed_bar_close",
            signals=_s9_signals,
            exit_levels=_s9_exit_levels,
            exit_levels_batch=s9_exit_levels_batch,
            retired_reason=_RETIRED_GROSS_NEGATIVE,
        ),
        S10_STRATEGY_ID: StrategyEntry(
            strategy_id=S10_STRATEGY_ID,
            purpose="harness_validation",
            identity=s10_identity,
            strategy_class="cross_sectional",
            signal_kinds=frozenset({"entry", "exit"}),
            exit_regime=_s10_exit_regime,
            decision_calendar=s10_rebalance_dates,
            evaluation_cadence="completed_daily_bar",
            confirmation_basis="completed_bar_close",
            member=_s10_entry_member,
            select=s10_entry_select,
            min_participants=S10_MIN_CROSS_SECTION,
            exit_leg=CrossSectionalLeg(
                member=_s10_exit_member,
                select=s10_exit_select,
                min_participants=S10_MIN_CROSS_SECTION,
            ),
            retired_reason=_RETIRED_NOT_A_COST_PROBLEM,
        ),
        #: #2840 (R5 candidate S-H). S-4's rule gated to the two volatile
        #: regimes — a research seat, NOT one of the ten. ⚠ Not retired: it
        #: exists precisely to produce new evidence, which is what retirement
        #: forbids. Its bracket is S-4's, hence the shared batch factory.
        S11_STRATEGY_ID: StrategyEntry(
            strategy_id=S11_STRATEGY_ID,
            #: ⚠ ``harness_validation`` like every other entry, and NOT
            #: ``capital_candidate``. It runs on the survivor-only,
            #: carry-unmodelled corpus, whose stamps make any result
            #: structurally unpromotable — the matching preregistration is
            #: ``falsification_only`` for the same reason
            #: (``prereg_contract.declaration_refusals``).
            purpose="harness_validation",
            identity=s11_identity,
            strategy_class="per_series",
            signal_kinds=frozenset({"entry"}),
            exit_regime=_s11_exit_regime,
            decision_calendar=_no_decision_calendar,
            evaluation_cadence="completed_daily_bar",
            confirmation_basis="completed_bar_close",
            signals=_s11_signals,
            exit_levels=_s11_exit_levels,
            exit_levels_batch=s4_exit_levels_batch,
        ),
        #: #2840 arm 2 (R5 candidate S-H). S-4's rule gated to the cheapest
        #: CHARGED cost band — a research seat, NOT one of the ten, and not
        #: retired for S-11's reason: it exists to produce new evidence, which is
        #: what retirement forbids. Its bracket is S-4's, hence the shared batch
        #: factory.
        S12_STRATEGY_ID: StrategyEntry(
            strategy_id=S12_STRATEGY_ID,
            #: ⚠ ``harness_validation``, never ``capital_candidate`` — S-11's
            #: reasoning, plus one of its own: the band table is a 2026
            #: calibration applied to 1962-2021 prices, so no run on this corpus
            #: can promote. The matching preregistration is ``falsification_only``.
            purpose="harness_validation",
            identity=s12_identity,
            strategy_class="per_series",
            signal_kinds=frozenset({"entry"}),
            exit_regime=_s12_exit_regime,
            decision_calendar=_no_decision_calendar,
            evaluation_cadence="completed_daily_bar",
            confirmation_basis="completed_bar_close",
            signals=_s12_signals,
            exit_levels=_s12_exit_levels,
            exit_levels_batch=s4_exit_levels_batch,
        ),
    }
)

# A demo-trial id that were also a manifest entry would resolve to the manifest's purpose and
# silently lose the demo_trial restriction's meaning; refuse the collision at import.
_DEMO_TRIAL_COLLISIONS = DEMO_TRIAL_STRATEGY_IDS & STRATEGY_MANIFEST.keys()
if _DEMO_TRIAL_COLLISIONS:
    raise RuntimeError(f"demo-trial ids collide with the manifest: {sorted(_DEMO_TRIAL_COLLISIONS)}")


#: The strategies whose VERDICTS depend on the price-basis carrier (#2840 §8b).
#:
#: ⚠⚠ THIS IS A COST ROUTE, NOT A PERMISSION. Every adapter still RECEIVES a
#: carrier and every alignment check still runs; this decides only whether the
#: caller bothers to build a CERTIFYING one. Codex checkpoint 2 caught why it is
#: needed: ``backtest_run._signals_for`` builds a carrier per strategy per
#: quarantine arm, so binding every bar for all twelve made eleven of them pay
#: ~1.6 µs/bar (measured) to encode and re-check a value they discard.
#:
#: ⚠ FAIL-CLOSED when it drifts. A strategy that starts reading the carrier while
#: absent from this set receives ``from_undeclared_source``'s all-refusing carrier
#: and refuses every bar — visibly wrong, never silently certified. Two tests
#: catch the drift first: ``tests/test_2840_price_basis_carrier.py::
#: test_s12_is_the_only_consumer_while_the_rule_stays_out_of_input_rule_sets``
#: greps the strategy modules, and ``tests/test_2840_s12_price_basis_gate.py``
#: calls every adapter twice — once certified, once not — and requires the
#: non-consumers to return identical results.
PRICE_BASIS_CONSUMERS: Final[frozenset[str]] = frozenset({S12_STRATEGY_ID})

#: The cross-sectional members whose score reads ``MemberStager``'s
#: ``ratio_basis`` (#2834 §7 item 2). ``backtest_run`` builds the split-corrected
#: basis for these only — two extra reads per series — and hands every other
#: member ``None``. ⚠ FAIL-CLOSED when it drifts: a member that starts reading the
#: basis while absent from this set receives ``None``, and S-2's adapter shows
#: the shape — it raises rather than falling back to the as-traded bars.
RATIO_BASIS_CONSUMERS: Final[frozenset[str]] = frozenset({S2_STRATEGY_ID})


__all__ = [
    "PRICE_BASIS_CONSUMERS",
    "RATIO_BASIS_CONSUMERS",
    "DEMO_TRIAL_STRATEGY_IDS",
    "STRATEGY_CLASSES",
    "STRATEGY_MANIFEST",
    "CrossSectionalLeg",
    "DecisionCalendar",
    "ExitRegimeFactory",
    "ExitLevelsBatchFactory",
    "ExitLevelsFactory",
    "IdentityFactory",
    "MemberStager",
    "PerSeriesSignals",
    "RegisteredPurpose",
    "StrategyClass",
    "StrategyEntry",
    "StrategyPurpose",
]
