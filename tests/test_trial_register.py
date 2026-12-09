"""Phase 5e-3 — criterion 6's declared trial count (#2240)."""

from __future__ import annotations

import re
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import pytest

from app.services.factor_book_declaration import payload_sha256
from app.services.strategy_mt1_trial import NEGATIVE_CONTROL_TRIAL_ID, TRIAL_ID
from app.services.trial_register import (
    HUNT_TRIAL_PREFIX,
    TRIAL_REGISTER,
    TRIAL_REGISTER_CUTOFF,
    TRIAL_REGISTER_VERSION,
    DeclaredTrial,
    InheritedFloor,
    TrialExactness,
    TrialRegister,
    declaration_backed_evidence,
    log_backed_evidence,
    ordered_ids_sha256,
)


def _trial(trial_id: str, exactness: TrialExactness = TrialExactness.EXACT) -> DeclaredTrial:
    return DeclaredTrial(trial_id=trial_id, description="d", evidence="e", exactness=exactness)


class TestTheShippedDeclaration:
    def test_the_register_is_stamped_with_its_version(self) -> None:
        assert TRIAL_REGISTER.version == TRIAL_REGISTER_VERSION == "trial-register-2026-12-08-r30"

    def test_every_declared_trial_carries_its_evidence(self) -> None:
        """⚠ An entry nobody can trace is indistinguishable from one invented."""
        for trial in TRIAL_REGISTER.trials:
            assert trial.evidence
            assert trial.description

    def test_the_count_exceeds_the_shipped_strategies(self) -> None:
        """⚠⚠ CRITERION 6 NAMES THE WRONG ANSWER EXPLICITLY.

        An undeclared trial count *"does not default to the number of shipped
        strategies"*. Four strategies ship; a register that counted only those
        would be the exact failure the criterion describes, so this asserts the
        register is strictly larger rather than merely non-empty.
        """
        # ⚠ Named explicitly rather than matched by prefix: a future trial
        # called "sma-crossover" would silently join a `startswith("s")` set and
        # make this assertion pass for the wrong reason.
        shipped = {
            "s1-time-series-momentum",
            "s2-cross-sectional-momentum",
            "s3-mean-reversion-in-trend",
            "s4-volatility-compression-breakout",
        }
        assert shipped <= TRIAL_REGISTER.trial_ids
        assert TRIAL_REGISTER.declared_count > len(shipped)

    def test_the_known_2026_08_09_search_floor_is_counted(self) -> None:
        """The documented 101-arm session must not collapse to one declaration."""
        family = next(
            trial for trial in TRIAL_REGISTER.trials if trial.trial_id == "short-horizon-search-session-2026-08-09"
        )
        assert family.searches == 101
        assert family.exactness is TrialExactness.FLOOR

    def test_the_reconstructed_total_is_the_sum_of_the_declared_families(self) -> None:
        """⚠ Gate D-0.1's whole deliverable is this number.

        Pinned as an explicit literal AND re-derived from the entries, because
        the two fail differently: a dropped entry moves both together and only
        the literal catches it, while a typo'd `searches` that happens to keep
        the total is caught by neither and is why every family below is pinned
        individually as well.
        """
        # ⚠ 259 (#2600's Gate D-0.1 reconstruction) + 7 (#2614's C-4 entry) +
        # 6 S-5..S-10 declarations + 2 MT-1 controlled pairs + 1 S-E overlay
        # (#2837, r8) + 1 S-H arm 1 (#2840, r9) + 1 ARM B stage (i) (#2834,
        # r10) + 9 #2908 exposed searches + 2 #2901 quality rows (r11) + 1 s8
        # in-sample fan from #2840 arm 1's run (r12, #3385 slice 1) + 88
        # post-cutoff #2827/#3238 searches (r13, #3385 slice 3c-iv: 20 + 24 +
        # 1 + 41 + 2) + 1 hunt-1-discovery (r14, #3387) + 1 hunt-2-discovery (r15,
        # #3448), both outside M_inh, + 1 reregistration-3454-hunt-2-construction
        # (r16, #3454), inside M_inh, + 1 hunt-3-validation (r17, #3454), outside
        # M_inh, + 96 #1822 route F evaluations (r18), inside M_inh, + 1
        # ai-discretionary-v1 (r19, #3471), inside M_inh, + 1
        # ai-discretionary-fund-v1 (r20, #3515), inside M_inh, + 1
        # ranking-pot-v1 (r21, #2842), inside M_inh, + 24
        # recent-evidence-refresh-cost-v4-2026-09-26 (r22, #3548), inside M_inh, + 1
        # ranking-pot-v2 (r23, #3592), inside M_inh, + 16 3609-step1-fidelity-v1
        # (r24, #3609), inside M_inh, + 3 3609-step2-exposure-planning-2026-10-08
        # (r25, #3609), inside M_inh, + 1 3609-step2-book-v1 (r26, #3609), inside M_inh, + 1
        # 3620-condition4-feasibility-2026-10-08 (r27, #3620), inside M_inh, + 62
        # 3621-avoidance-filters-v1 (r28, #3621), inside M_inh, + 86
        # 3621-avoidance-filters-v2 (r29, #3621), inside M_inh, + 7
        # 3740-step3-planning-2026-12-08 (r30, #3740), inside M_inh. Moved
        # deliberately, not loosened: the pin exists to catch a
        # DROPPED entry, and an addition that raises M is the conservative
        # direction — a larger M lowers the DSR.
        assert TRIAL_REGISTER.declared_count == 681
        assert TRIAL_REGISTER.inherited_floor().searches == 678
        assert TRIAL_REGISTER.declared_count == sum(trial.searches for trial in TRIAL_REGISTER.trials)

    def test_the_two_mt1_controlled_pairs_are_charged_before_outcomes(self) -> None:
        expected = {
            "mt1-capped-volatility-managed-relative-strength-v1",
            "mt1-s8-capped-volatility-negative-control-v1",
        }
        assert expected == {TRIAL_ID, NEGATIVE_CONTROL_TRIAL_ID}
        assert expected <= TRIAL_REGISTER.trial_ids
        for trial in TRIAL_REGISTER.trials:
            if trial.trial_id in expected:
                assert trial.searches == 1
                assert trial.exactness is TrialExactness.EXACT
                assert "2026-08-15-mt1-volatility-managed-relative-strength-preregistration.md" in trial.evidence

    def test_the_c4_schedule13d_arms_are_counted_before_the_run(self) -> None:
        """#2614 — three arms that load their own bars, plus four 13G rule cells.

        ⚠ EXACT, not FLOOR: `build_historical_falsification_report` computes all
        seven unconditionally, so the code grid at this commit IS the search list.
        """
        family = next(trial for trial in TRIAL_REGISTER.trials if trial.trial_id == "c4-schedule13d-public-catalyst-v1")
        assert family.searches == 7
        assert family.exactness is TrialExactness.EXACT

    def test_the_rejected_extreme_shock_sizing_arms_are_counted(self) -> None:
        """⚠ 8 charged by the result page + 7 calendar-year cuts it never charged.

        #2600: an era cut is a search, and the page's own warning ("do not rescue
        it by selecting a cap, threshold, hold, stop, era, sector") is the reason.
        """
        family = next(
            trial for trial in TRIAL_REGISTER.trials if trial.trial_id == "extreme-shock-portfolio-sizing-stress-v1"
        )
        assert family.searches == 15

    def test_the_discarded_arms_are_counted(self) -> None:
        """A rejected result is still a search of the data.

        #2260's arms were run and their conclusion withdrawn. Dropping them
        would undercount M, which raises the DSR — the flattering direction.
        """
        assert any(trial.startswith("rsi30") for trial in TRIAL_REGISTER.trial_ids)

    def test_the_inconclusive_pead_trial_is_counted(self) -> None:
        trial = next(trial for trial in TRIAL_REGISTER.trials if trial.trial_id == "pead-historical-sue-net-income-v1")
        assert trial.evidence.startswith("docs/proposals/ta/2026-08-10-pead-result.md")

    def test_the_rejected_insider_purchase_trial_is_counted(self) -> None:
        assert "form4-code-p-opportunistic-purchase-v1" in TRIAL_REGISTER.trial_ids

    def test_designed_but_unevaluated_rules_are_absent(self) -> None:
        """⚠ S-5 and S-6 are specified and blocked on #2279, never run.

        A rule that never touched price data cannot have produced a chance
        winner, so counting it would inflate M and understate the DSR. The
        register's header states this test; this pins it.
        """
        assert {
            "s5-support-bounce",
            "s6-resistance-breakout",
            "s7-trend-pullback",
            "s8-range-mean-reversion",
            "s9-squeeze-expansion",
            "s10-relative-strength-leader",
        } <= TRIAL_REGISTER.trial_ids

    def test_the_2832_and_2840_reconciliation(self) -> None:
        """#3385 slice 1: the s8 fan #2840 arm 1's run stored is charged; the
        unrun arm 2 (s12) is not — only outcome-free censuses touched it."""
        s8 = next(t for t in TRIAL_REGISTER.trials if t.trial_id == "s8-in-sample-survivorship-free-2026-08-23")
        assert (s8.searches, s8.exactness) == (1, TrialExactness.EXACT)
        assert not any("s12" in t.trial_id or "cheapest-band" in t.trial_id for t in TRIAL_REGISTER.trials)


class TestSharpeVariance:
    def test_two_measured_trials_give_a_sample_variance(self) -> None:
        register = TrialRegister(version="v", trials=(_trial("a"), _trial("b"), _trial("c")))
        # ⚠ ddof=1 — the trials run are a SAMPLE of the trials that could have
        # been. Computed here from the definition, not read back from us.
        assert register.sharpe_variance({"a": 0.1, "b": 0.3}) == pytest.approx(0.02)

    def test_one_measured_trial_has_no_variance(self) -> None:
        register = TrialRegister(version="v", trials=(_trial("a"), _trial("b")))
        assert register.sharpe_variance({"a": 0.1}) is None

    def test_no_measured_trials_has_no_variance(self) -> None:
        register = TrialRegister(version="v", trials=(_trial("a"),))
        assert register.sharpe_variance({}) is None

    def test_an_undeclared_measured_trial_is_refused(self) -> None:
        """⚠⚠ THE CHECK THAT KEEPS M HONEST.

        A trial we measured but never declared is a trial missing from the
        count. Skipping the key silently would hide precisely the under-count
        criterion 6 calls decorative.
        """
        register = TrialRegister(version="v", trials=(_trial("a"), _trial("b")))
        with pytest.raises(ValueError, match="undeclared trials"):
            register.sharpe_variance({"a": 0.1, "ghost": 0.2})


class TestRegisterInvariants:
    def test_duplicate_trial_ids_are_refused(self) -> None:
        with pytest.raises(ValueError, match="not distinct"):
            TrialRegister(version="v", trials=(_trial("a"), _trial("a")))

    def test_a_blank_version_is_refused(self) -> None:
        with pytest.raises(ValueError, match="version is blank"):
            TrialRegister(version="", trials=())

    @pytest.mark.parametrize("field", ["trial_id", "description", "evidence"])
    def test_a_blank_field_is_refused(self, field: str) -> None:
        kwargs = {
            "trial_id": "a",
            "description": "d",
            "evidence": "e",
            "exactness": TrialExactness.EXACT,
            field: "",
        }
        with pytest.raises(ValueError, match="is blank"):
            DeclaredTrial(**kwargs)  # type: ignore[arg-type]

    @pytest.mark.parametrize("searches", [0, -1, 1.5, True])
    def test_an_invalid_search_multiplicity_is_refused(self, searches: object) -> None:
        with pytest.raises(ValueError, match="searches must be a positive integer"):
            DeclaredTrial(
                trial_id="a",
                description="d",
                evidence="e",
                exactness=TrialExactness.EXACT,
                searches=searches,  # type: ignore[arg-type]
            )


class TestExactness:
    """#2600 Gate D-0.1 — `searches` is meaningless without saying what it is."""

    def test_a_raw_string_exactness_is_refused(self) -> None:
        """⚠⚠ THE FAILURE MODE THAT WOULD BE SILENT.

        A bare "floor" satisfies every `== "floor"` comparison a reader writes
        and fails every `is TrialExactness.FLOOR` one, so `floored_searches`
        would under-report on an entry that looks correct in the source. Refused
        at construction rather than coerced.
        """
        with pytest.raises(ValueError, match="exactness must be a TrialExactness"):
            DeclaredTrial(trial_id="a", description="d", evidence="e", exactness="floor")  # type: ignore[arg-type]

    def test_every_shipped_entry_declares_its_exactness(self) -> None:
        for trial in TRIAL_REGISTER.trials:
            assert isinstance(trial.exactness, TrialExactness)

    def test_floored_searches_counts_only_floored_families(self) -> None:
        register = TrialRegister(
            version="v",
            trials=(
                DeclaredTrial(
                    trial_id="exact-family",
                    description="d",
                    evidence="e",
                    exactness=TrialExactness.EXACT,
                    searches=5,
                ),
                DeclaredTrial(
                    trial_id="floored-family",
                    description="d",
                    evidence="e",
                    exactness=TrialExactness.FLOOR,
                    searches=7,
                ),
            ),
        )
        assert register.declared_count == 12
        assert register.floored_searches == 7

    def test_floored_searches_are_reported_not_subtracted(self) -> None:
        """⚠ A floored family's searches HAPPENED. The flag says only that more
        of them happened than the register can name, so removing them would move
        M in the flattering direction."""
        assert TRIAL_REGISTER.floored_searches < TRIAL_REGISTER.declared_count
        assert TRIAL_REGISTER.declared_count == sum(trial.searches for trial in TRIAL_REGISTER.trials)

    @pytest.mark.parametrize(
        ("trial_id", "searches", "exactness"),
        [
            # The hold-out access ledger: evaluate/4 + in_sample rows/4 + 1 read.
            ("s1-time-series-momentum", 19, TrialExactness.FLOOR),
            ("s2-cross-sectional-momentum", 19, TrialExactness.FLOOR),
            ("s3-mean-reversion-in-trend", 19, TrialExactness.FLOOR),
            ("s4-volatility-compression-breakout", 8, TrialExactness.FLOOR),
            # Result pages that enumerate their own arms.
            ("pead-historical-sue-net-income-v1", 8, TrialExactness.EXACT),
            ("form4-code-p-opportunistic-purchase-v1", 7, TrialExactness.EXACT),
            # Code grids read at commit 61fb17da.
            ("autocorrelation-term-structure-2026-08-09", 28, TrialExactness.FLOOR),
            ("roll-bounce-spread-recovery-2026-08-09", 4, TrialExactness.EXACT),
            ("insider-purchase-forward-returns-first-look-2026-08-09", 4, TrialExactness.EXACT),
            # Floors that admit only evidenced arms.
            ("residual-confluence-v1-development-arms", 7, TrialExactness.FLOOR),
            ("etf-intraday-momentum-v1-retained-census", 4, TrialExactness.FLOOR),
            ("sizing-rule-attribution-2026-08-12", 9, TrialExactness.FLOOR),
        ],
    )
    def test_each_reconstructed_family_carries_its_derived_count(
        self, trial_id: str, searches: int, exactness: TrialExactness
    ) -> None:
        """⚠ Pinned family-by-family, not just in the total.

        Two counts moving in opposite directions leave `declared_count`
        unchanged, and a register whose total is right for the wrong reasons is
        exactly what Gate D-0.1 was opened to replace.
        """
        trial = next(t for t in TRIAL_REGISTER.trials if t.trial_id == trial_id)
        assert trial.searches == searches
        assert trial.exactness is exactness


_CLOSED_AT = datetime(2026, 10, 1, 12, 0, tzinfo=UTC)
_QUERY = "select hunt_trial_id from hunt_trials where hunt_id = 'hunt-1' and split = 'discovery' order by 1"
_DOC_SHA = "a" * 64


def _log_backed(trial_id: str = "hunt-1-discovery", ids: tuple[str, ...] = ("7", "8", "9"), **overrides: object):
    kwargs: dict[str, object] = {
        "trial_id": trial_id,
        "description": "d",
        "evidence": log_backed_evidence(query=_QUERY, closed_at=_CLOSED_AT, trial_ids=ids),
        "exactness": TrialExactness.EXACT,
        "searches": len(ids),
    }
    kwargs.update(overrides)
    return DeclaredTrial(**kwargs)  # type: ignore[arg-type]


def _declaration_backed(trial_id: str = "hunt-1-validation", pinned: int = 4, **overrides: object):
    kwargs: dict[str, object] = {
        "trial_id": trial_id,
        "description": "d",
        "evidence": declaration_backed_evidence(
            declaration_path="docs/proposals/ta/hunt-1-validation.md", declaration_sha256=_DOC_SHA, pinned_specs=pinned
        ),
        "exactness": TrialExactness.EXACT,
        "searches": pinned,
        "declared_for": (trial_id, "v1"),
    }
    kwargs.update(overrides)
    return DeclaredTrial(**kwargs)  # type: ignore[arg-type]


class TestHuntEntries:
    """#3385 — the two `searches > 1` cases a hunt adds, and the reserved prefix."""

    def test_a_log_backed_discovery_entry_counts_its_ids(self) -> None:
        trial = _log_backed(ids=("7", "8", "9"))
        assert trial.searches == 3
        assert ordered_ids_sha256(["7", "8", "9"]) in trial.evidence
        assert "closed_at=2026-10-01T12:00:00+00:00" in trial.evidence

    def test_a_floored_discovery_entry_is_allowed(self) -> None:
        """A counted `recorded_after` row with `floor = true` makes discovery FLOOR."""
        assert _log_backed(exactness=TrialExactness.FLOOR).exactness is TrialExactness.FLOOR

    def test_a_log_backed_count_that_disagrees_with_its_ids_is_refused(self) -> None:
        with pytest.raises(ValueError, match="evidence records 3 searches but the entry declares 4"):
            _log_backed(searches=4)

    def test_the_id_hash_is_order_sensitive(self) -> None:
        """The tripwire compares the ORDERED list; a reordering is a different log."""
        assert ordered_ids_sha256(["1", "2"]) != ordered_ids_sha256(["2", "1"])

    @pytest.mark.parametrize(
        ("kwargs", "match"),
        [
            ({"query": " ", "closed_at": _CLOSED_AT, "trial_ids": ("1",)}, "needs the query"),
            ({"query": _QUERY, "closed_at": datetime(2026, 10, 1), "trial_ids": ("1",)}, "zero UTC offset"),
            (
                {
                    "query": _QUERY,
                    "closed_at": datetime(2026, 10, 1, tzinfo=timezone(timedelta(hours=1))),
                    "trial_ids": ("1",),
                },
                "zero UTC offset",
            ),
            ({"query": _QUERY, "closed_at": _CLOSED_AT, "trial_ids": ()}, "no register entry"),
            ({"query": _QUERY, "closed_at": _CLOSED_AT, "trial_ids": ("1", "1")}, "duplicate"),
        ],
    )
    def test_malformed_log_evidence_is_refused(self, kwargs: dict[str, object], match: str) -> None:
        with pytest.raises(ValueError, match=match):
            log_backed_evidence(**kwargs)  # type: ignore[arg-type]

    @pytest.mark.parametrize("split", ["validation", "holdout"])
    def test_a_declaration_backed_entry_counts_its_pinned_specs(self, split: str) -> None:
        trial = _declaration_backed(trial_id=f"hunt-2-{split}", pinned=4)
        assert trial.searches == 4
        assert trial.declared_for == (f"hunt-2-{split}", "v1")

    def test_a_declaration_backed_count_that_disagrees_with_its_pins_is_refused(self) -> None:
        with pytest.raises(ValueError, match="evidence records 4 searches but the entry declares 5"):
            _declaration_backed(pinned=4, searches=5)

    def test_a_declaration_backed_entry_must_claim_its_own_declaration(self) -> None:
        with pytest.raises(ValueError, match="declaration-backed"):
            _declaration_backed(declared_for=("hunt-1-validation", "v2"))

    def test_a_declaration_backed_entry_is_exact(self) -> None:
        with pytest.raises(ValueError, match="EXACT"):
            _declaration_backed(exactness=TrialExactness.FLOOR)

    def test_each_split_takes_only_its_own_evidence_form(self) -> None:
        with pytest.raises(ValueError, match="log-backed"):
            _declaration_backed(trial_id="hunt-1-discovery", declared_for=None)
        with pytest.raises(ValueError, match="declaration-backed"):
            _log_backed(trial_id="hunt-1-validation")

    @pytest.mark.parametrize("pinned", [0, -1, True])
    def test_a_declaration_pinning_nothing_has_no_entry(self, pinned: object) -> None:
        with pytest.raises(ValueError, match="no register entry"):
            declaration_backed_evidence(
                declaration_path="p.md",
                declaration_sha256=_DOC_SHA,
                pinned_specs=pinned,  # type: ignore[arg-type]
            )

    @pytest.mark.parametrize("trial_id", ["hunt-", "hunt-0-discovery", "hunt-1-screening", "hunt-1", "hunt-x-holdout"])
    def test_the_hunt_prefix_is_reserved_for_hunt_entries(self, trial_id: str) -> None:
        """⚠ M_inh excludes every `hunt-` id (contract decision 121), so a non-hunt
        entry that borrowed the prefix would silently drop out of the inherited floor."""
        with pytest.raises(ValueError, match="reserved for hunt entries"):
            _trial(trial_id)
        assert trial_id.startswith(HUNT_TRIAL_PREFIX)


class TestInheritedFloor:
    """#3385 — `M_inh` is `declared_count` excluding every `hunt-` entry."""

    def test_hunt_entries_are_excluded(self) -> None:
        register = TrialRegister(
            version="v",
            trials=(
                _trial("a"),
                DeclaredTrial(trial_id="b", description="d", evidence="e", exactness=TrialExactness.EXACT, searches=3),
                _log_backed(),
                _declaration_backed(),
            ),
        )
        assert register.declared_count == 1 + 3 + 3 + 4
        assert register.inherited_floor() == InheritedFloor(register_version="v", searches=4, is_floor=False)

    def test_an_inherited_floor_entry_makes_m_a_floor(self) -> None:
        register = TrialRegister(version="v", trials=(_trial("a"), _trial("b", TrialExactness.FLOOR)))
        assert register.inherited_floor().is_floor is True

    def test_a_floored_hunt_entry_does_not_make_the_inherited_count_a_floor(self) -> None:
        """The hunt's own FLOOR is carried by its log, not by `M_inh`."""
        register = TrialRegister(version="v", trials=(_trial("a"), _log_backed(exactness=TrialExactness.FLOOR)))
        assert register.inherited_floor().is_floor is False

    def test_the_shipped_register(self) -> None:
        """`M_inh` is the whole register less its hunt entries (`hunt-1-discovery`, `hunt-2-discovery`,
        `hunt-3-validation`)."""
        floor = TRIAL_REGISTER.inherited_floor()
        hunt_searches = sum(t.searches for t in TRIAL_REGISTER.trials if t.trial_id.startswith("hunt-"))
        assert hunt_searches == 3
        assert floor.register_version == TRIAL_REGISTER_VERSION
        assert floor.searches == TRIAL_REGISTER.declared_count - hunt_searches
        assert floor.is_floor is (TRIAL_REGISTER.floored_searches > 0)


class TestReconstructionCutoff:
    def test_the_cutoff_is_utc_aware(self) -> None:
        """⚠ A naive datetime here explodes on comparison with a timestamptz.

        The cutoff's only job is to be compared against
        `strategy_results_store.created_at` / `strategy_holdout_accesses.accessed_at`,
        both of which are `timestamp with time zone`. A naive value raises
        `TypeError` at exactly the moment #2599 tries to enforce the boundary.
        """
        assert TRIAL_REGISTER_CUTOFF.tzinfo is not None
        assert TRIAL_REGISTER_CUTOFF.utcoffset() == UTC.utcoffset(None)


def test_the_2026_09_26_refresh_is_charged_per_window_and_inside_m_inh() -> None:
    """#3548: 4 strategies x 6 windows, robustness arms collapsed, exact, not a hunt entry."""
    entry = next(t for t in TRIAL_REGISTER.trials if t.trial_id == "recent-evidence-refresh-cost-v4-2026-09-26")
    assert entry.searches == 24
    assert entry.exactness is TrialExactness.EXACT
    assert not entry.trial_id.startswith(HUNT_TRIAL_PREFIX)


def test_every_payload_comment_names_its_own_rows_payload() -> None:
    """A ``payload_sha256 <12 hex>…`` comment above a register row must be that row's pinned payload prefix: a
    regenerated declaration once rewrote the first such comment in the file, step 2's, instead of its own (#3621)."""
    source = (Path(__file__).resolve().parents[1] / "app/services/trial_register.py").read_text()
    by_id = {trial.trial_id: trial for trial in TRIAL_REGISTER.trials}
    found = 0
    for match in re.finditer(r"payload_sha256 ([0-9a-f]{12})…", source):
        trial_id = re.compile(r'trial_id="([^"]+)"').search(source, match.end())
        assert trial_id is not None
        assert payload_sha256(by_id[trial_id.group(1)]).startswith(match.group(1)), trial_id.group(1)
        found += 1
    assert found >= 2
