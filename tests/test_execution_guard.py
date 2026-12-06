"""
Tests for app.services.execution_guard.

Structure:
  - TestCheckKillSwitch        — _check_kill_switch pure logic
  - TestCheckConfigFlags       — _check_auto_trading / _check_live_trading
  - TestCheckCoverage          — _check_coverage
  - TestCheckThesisFreshness   — _check_thesis_freshness
  - TestCheckSpread            — _check_spread
  - TestCheckBudget            — _check_budget
  - TestCheckConcentration     — _check_concentration
  - TestBuildExplanation       — _build_explanation
  - TestEvaluateRecommendation — end-to-end via evaluate_recommendation with mock DB

Mock DB approach mirrors test_portfolio.py:
  - _make_cursor(rows) builds a context-manager cursor mock
  - _make_conn(cursors) builds a connection mock whose cursor() calls consume
    a sequence of pre-built cursors in order
  - conn.execute() is a no-op mock (for UPDATE and INSERT without RETURNING)
  - conn.transaction() is a no-op context manager

Cursor call order inside evaluate_recommendation (BUY):
  1. _load_recommendation          — fetchone
  2. _load_kill_switch             — fetchone
  3. get_runtime_config            — fetchone (runtime_config singleton)
  4. _load_coverage                — fetchone
  5. _load_latest_thesis           — fetchone
  6. _load_quote                   — fetchone
  7. get_transaction_cost_config   — fetchone (cost config singleton)
  8. load_instrument_cost          — fetchone (cost_model lookup)
  9-13. compute_budget_state       — 5 cursors:
         budget_config, cash_balance, deployed_capital,
         mirror_equity, gbp_usd_rate (the tax reserve is patched: ``tax_reserve``)
  15. _load_sector_exposure        — 4 cursors: instruments, positions,
                                     cash_ledger, mirror_equity
                                     (the mirror_equity cursor is consumed
                                     by _load_mirror_equity, wired into
                                     total_aum by Track 1b / #187).
  16. _write_audit                 — 1 cursor (INSERT RETURNING decision_id)
      + conn.execute (UPDATE status)

Note: for EXIT actions, cursors 4-14 (coverage through sector_exposure) are
skipped, so the sequence is shorter.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from app.services.budget import BudgetState
from app.services.execution_guard import (
    GuardResult,
    RuleResult,
    _build_explanation,
    _check_auto_trading,
    _check_budget,
    _check_concentration,
    _check_coverage,
    _check_kill_switch,
    _check_live_trading,
    _check_spread,
    _check_thesis_freshness,
    _check_transaction_cost,
    decide_submission_controls,
    evaluate_recommendation,
)
from app.services.runtime_config import RuntimeConfig
from app.services.tax_view_reader import TaxReserve
from tests.fixtures.tax_reserve import make_reserve

# ---------------------------------------------------------------------------
# Fixtures / helpers
# ---------------------------------------------------------------------------

_NOW = datetime(2026, 4, 6, 9, 0, 0, tzinfo=UTC)


def _make_cursor(rows: list[dict[str, Any]]) -> MagicMock:
    cur = MagicMock()
    cur.fetchall.return_value = rows
    cur.fetchone.return_value = rows[0] if rows else None
    cur.__enter__ = MagicMock(return_value=cur)
    cur.__exit__ = MagicMock(return_value=False)
    return cur


def _make_conn(cursor_sequence: list[MagicMock]) -> MagicMock:
    """
    Build a fake psycopg connection.
    conn.cursor() calls consume cursor_sequence in order.
    conn.execute() is a no-op mock (UPDATE only).
    conn.transaction() is a no-op context manager.
    """
    conn = MagicMock()
    conn.cursor.side_effect = cursor_sequence
    conn.execute.return_value = MagicMock()
    conn.transaction.return_value.__enter__ = MagicMock(return_value=None)
    conn.transaction.return_value.__exit__ = MagicMock(return_value=False)
    return conn


def _rec_cursor(
    action: str = "BUY",
    instrument_id: int = 1,
    recommendation_id: int = 42,
    model_version: str | None = "v1-balanced",
) -> MagicMock:
    return _make_cursor(
        [
            {
                "recommendation_id": recommendation_id,
                "instrument_id": instrument_id,
                "action": action,
                "model_version": model_version,
            }
        ]
    )


def _runtime_cursor(
    enable_auto_trading: bool = True,
    enable_live_trading: bool = True,
) -> MagicMock:
    """Cursor returning a runtime_config row.

    Pass an empty list to _make_cursor to simulate a missing singleton row
    (configuration corruption).
    """
    return _make_cursor(
        [
            {
                "enable_auto_trading": enable_auto_trading,
                "enable_live_trading": enable_live_trading,
                "display_currency": "USD",
                "llm_provider": "openai_compatible",
                "llm_base_url": "http://localhost:11434/v1",
                "llm_model_writer": "qwen3:14b",
                "llm_model_critic": "qwen3:14b",
                "updated_at": _NOW,
                "updated_by": "test",
                "reason": "test",
            }
        ]
    )


def _ks_cursor(is_active: bool = False, reason: str | None = None) -> MagicMock:
    return _make_cursor(
        [
            {
                "is_active": is_active,
                "activated_at": _NOW if is_active else None,
                "reason": reason,
            }
        ]
    )


def _coverage_cursor(tier: int = 1, frequency: str = "weekly") -> MagicMock:
    return _make_cursor([{"coverage_tier": tier, "review_frequency": frequency}])


def _thesis_cursor(age_days: int = 3) -> MagicMock:
    created_at = _NOW - timedelta(days=age_days)
    return _make_cursor([{"created_at": created_at}])


def _quote_cursor(spread_flag: bool | None = False, spread_pct: Decimal | None = Decimal("0.20")) -> MagicMock:
    return _make_cursor([{"spread_flag": spread_flag, "spread_pct": spread_pct}])


def _budget_config_cursor() -> MagicMock:
    return _make_cursor(
        [
            {
                "cash_buffer_pct": Decimal("0.0500"),
                "cgt_scenario": "higher",
                "updated_at": _NOW,
                "updated_by": "system",
                "reason": "initial seed",
            }
        ]
    )


def _budget_cash_cursor(balance: float | None = 10_000.0) -> MagicMock:
    return _make_cursor([{"balance": Decimal(str(balance)) if balance is not None else None}])


def _budget_deployed_cursor(deployed: float = 0.0) -> MagicMock:
    return _make_cursor([{"deployed": Decimal(str(deployed))}])


def _budget_mirror_cursor(equity: float = 0.0) -> MagicMock:
    return _make_cursor([{"total": Decimal(str(equity))}])


def _budget_fx_cursor(rate: float = 1.27) -> MagicMock:
    return _make_cursor([{"rate": Decimal(str(rate))}])


def _sector_cursors(
    sector: str | None = "Technology",
    sector_market_value: float = 0.0,
    total_positions: float = 0.0,
    instrument_missing: bool = False,
    mirror_equity: float = 0.0,
) -> list[MagicMock]:
    """Return the cursors consumed by _load_sector_exposure.

    When instrument_missing=True the instruments cursor returns no rows and
    _load_sector_exposure returns early — only 1 cursor is consumed.
    Otherwise 3 cursors are returned (instruments, positions, mirror_equity).
    The cash_ledger cursor was removed in #46 — cash is now a parameter
    passed by the caller (evaluate_recommendation reads it once via
    compute_budget_state and hands the snapshot to _load_sector_exposure).
    """
    if instrument_missing:
        return [_make_cursor([])]
    instrument_cur = _make_cursor([{"sector": sector}])
    if sector is not None and sector_market_value > 0:
        positions_cur = _make_cursor([{"sector": sector, "market_value": sector_market_value}])
    else:
        positions_cur = _make_cursor([])
    mirror_cur = _make_cursor([{"total": mirror_equity}])
    return [instrument_cur, positions_cur, mirror_cur]


def _cost_config_cursor(
    max_total_cost_bps: Decimal = Decimal("150"),
    min_return_vs_cost_ratio: Decimal = Decimal("3.0"),
    default_hold_days: int = 90,
) -> MagicMock:
    return _make_cursor(
        [
            {
                "max_total_cost_bps": max_total_cost_bps,
                "min_return_vs_cost_ratio": min_return_vs_cost_ratio,
                "default_hold_days": default_hold_days,
            }
        ]
    )


def _cost_model_cursor(row: dict[str, Any] | None = None) -> MagicMock:
    """Known-complete cost row by default; callers can override its values."""
    if row is None:
        row = {
            "spread_bps": Decimal("20"),
            "overnight_rate": Decimal("0"),
            "fx_pair": None,
            "fx_markup_bps": Decimal("0"),
            "carry_cost_known": True,
            "fx_cost_known": True,
        }
    return _make_cursor([row])


def _audit_cursor(decision_id: int = 99) -> MagicMock:
    return _make_cursor([{"decision_id": decision_id}])


def _budget_cursors_list(
    *,
    cash_balance: float | None = 10_000.0,
    budget_corrupt: bool = False,
    fallback_cash: float | None = 10_000.0,
) -> list[MagicMock]:
    """Return the cursor sequence consumed by compute_budget_state.

    When budget_corrupt=True, budget_config returns no rows which
    triggers BudgetConfigCorrupt.  Otherwise 6 cursors are returned:
      0: budget_config (get_budget_config)
      1: cash_balance (_load_cash_balance)
      2: deployed_capital (_load_deployed_capital)
      3: mirror_equity (consumed by portfolio._load_mirror_equity call-through)
      4: gbp_usd_rate (_load_gbp_usd_rate)

    #46: when the budget path cannot supply cash (corrupt budget OR
    ``cash_balance=None``), execution_guard falls back to ``_load_cash``
    to avoid zeroing out the sector-concentration denominator. An extra
    cash_ledger cursor is appended in those cases; the ``fallback_cash``
    arg controls what ``_load_cash`` returns.

    Note: test_budget.py patches _load_mirror_equity directly, so its _budget_conn() helper omits cursor 3.
    The tax reserve reads the effective matching run, not a cursor: ``_eval`` patches ``tax_reserve``.
    """
    if budget_corrupt:
        return [
            _make_cursor([]),  # empty budget_config -> BudgetConfigCorrupt
            _make_cursor([{"balance": fallback_cash}]),  # execution_guard fallback _load_cash
        ]
    cursors = [
        _budget_config_cursor(),
        _budget_cash_cursor(balance=cash_balance),
        _budget_deployed_cursor(),
        _budget_mirror_cursor(),
        _budget_fx_cursor(),
    ]
    # cash_balance=None means compute_budget_state returns cash_balance=None,
    # triggering the execution_guard fallback _load_cash read.
    if cash_balance is None:
        cursors.append(_make_cursor([{"balance": fallback_cash}]))
    return cursors


def _buy_cursors(
    *,
    ks_active: bool = False,
    runtime_auto: bool = True,
    runtime_live: bool = True,
    runtime_corrupt: bool = False,
    coverage_tier: int = 1,
    coverage_frequency: str = "weekly",
    thesis_age_days: int = 3,
    spread_flag: bool | None = False,
    spread_pct: Decimal | None = Decimal("0.20"),
    cost_config_corrupt: bool = False,
    cost_model_row: dict[str, Any] | None = None,
    cash_balance: float | None = 10_000.0,
    budget_corrupt: bool = False,
    sector: str | None = "Technology",
    sector_mv: float = 0.0,
    total_positions: float = 0.0,
    instrument_missing: bool = False,
    decision_id: int = 99,
) -> list[MagicMock]:
    """Convenience: build the full cursor sequence for a BUY evaluation."""
    runtime = (
        _make_cursor([])
        if runtime_corrupt
        else _runtime_cursor(enable_auto_trading=runtime_auto, enable_live_trading=runtime_live)
    )
    return [
        _rec_cursor(action="BUY"),
        _ks_cursor(is_active=ks_active),
        runtime,
        _coverage_cursor(tier=coverage_tier, frequency=coverage_frequency),
        _thesis_cursor(age_days=thesis_age_days),
        _quote_cursor(spread_flag=spread_flag, spread_pct=spread_pct),
        # Transaction cost check cursors
        _make_cursor([]) if cost_config_corrupt else _cost_config_cursor(),
        _cost_model_cursor(cost_model_row),
        *_budget_cursors_list(cash_balance=cash_balance, budget_corrupt=budget_corrupt),
        *_sector_cursors(
            sector=sector,
            sector_market_value=sector_mv,
            total_positions=total_positions,
            instrument_missing=instrument_missing,
        ),
        _audit_cursor(decision_id=decision_id),
    ]


def _exit_cursors(
    *,
    ks_active: bool = False,
    runtime_auto: bool = True,
    runtime_live: bool = True,
    runtime_corrupt: bool = False,
    decision_id: int = 99,
) -> list[MagicMock]:
    """Convenience: build the full cursor sequence for an EXIT evaluation."""
    runtime = (
        _make_cursor([])
        if runtime_corrupt
        else _runtime_cursor(enable_auto_trading=runtime_auto, enable_live_trading=runtime_live)
    )
    return [
        _rec_cursor(action="EXIT"),
        _ks_cursor(is_active=ks_active),
        runtime,
        _audit_cursor(decision_id=decision_id),
    ]


# ---------------------------------------------------------------------------
# TestCheckKillSwitch
# ---------------------------------------------------------------------------


class TestCheckKillSwitch:
    def test_row_missing_fails_closed(self) -> None:
        result = _check_kill_switch(None)
        assert result.passed is False
        assert result.rule == "kill_switch_config_corrupt"
        assert "corrupt" in result.detail

    def test_active_kill_switch_fails(self) -> None:
        row = {"is_active": True, "activated_at": _NOW, "reason": "emergency"}
        result = _check_kill_switch(row)
        assert result.passed is False
        assert result.rule == "kill_switch"
        assert "emergency" in result.detail

    def test_inactive_kill_switch_passes(self) -> None:
        row = {"is_active": False, "activated_at": None, "reason": None}
        result = _check_kill_switch(row)
        assert result.passed is True
        assert result.rule == "kill_switch"


# ---------------------------------------------------------------------------
# TestCheckConfigFlags
# ---------------------------------------------------------------------------


class TestCheckConfigFlags:
    def test_auto_trading_disabled_fails(self) -> None:
        result = _check_auto_trading(False)
        assert result.passed is False
        assert result.rule == "auto_trading"

    def test_auto_trading_enabled_passes(self) -> None:
        result = _check_auto_trading(True)
        assert result.passed is True

    def test_live_trading_disabled_fails(self) -> None:
        result = _check_live_trading(False)
        assert result.passed is False
        assert result.rule == "live_trading"

    def test_live_trading_enabled_passes(self) -> None:
        result = _check_live_trading(True)
        assert result.passed is True


# ---------------------------------------------------------------------------
# TestCheckCoverage
# ---------------------------------------------------------------------------


class TestCheckCoverage:
    def test_no_coverage_row_fails(self) -> None:
        result = _check_coverage(None)
        assert result.passed is False
        assert result.rule == "no_coverage_row"

    def test_tier_2_fails(self) -> None:
        result = _check_coverage({"coverage_tier": 2, "review_frequency": "weekly"})
        assert result.passed is False
        assert result.rule == "coverage_not_tier1"
        assert "2" in result.detail

    def test_tier_1_passes(self) -> None:
        result = _check_coverage({"coverage_tier": 1, "review_frequency": "weekly"})
        assert result.passed is True


# ---------------------------------------------------------------------------
# TestCheckThesisFreshness
# ---------------------------------------------------------------------------


class TestCheckThesisFreshness:
    def test_no_thesis_fails(self) -> None:
        result = _check_thesis_freshness(None, {"review_frequency": "weekly"}, _NOW)
        assert result.passed is False
        assert result.rule == "no_thesis"

    def test_unknown_frequency_fails_conservative(self) -> None:
        thesis = {"created_at": _NOW - timedelta(days=1)}
        result = _check_thesis_freshness(thesis, {"review_frequency": "unknown"}, _NOW)
        assert result.passed is False
        assert result.rule == "thesis_stale"

    def test_null_frequency_fails_conservative(self) -> None:
        thesis = {"created_at": _NOW - timedelta(days=1)}
        result = _check_thesis_freshness(thesis, {"review_frequency": None}, _NOW)
        assert result.passed is False
        assert result.rule == "thesis_stale"

    def test_fresh_weekly_thesis_passes(self) -> None:
        thesis = {"created_at": _NOW - timedelta(days=3)}
        result = _check_thesis_freshness(thesis, {"review_frequency": "weekly"}, _NOW)
        assert result.passed is True

    def test_stale_weekly_thesis_fails(self) -> None:
        thesis = {"created_at": _NOW - timedelta(days=8)}
        result = _check_thesis_freshness(thesis, {"review_frequency": "weekly"}, _NOW)
        assert result.passed is False
        assert result.rule == "thesis_stale"

    def test_fresh_daily_passes(self) -> None:
        thesis = {"created_at": _NOW - timedelta(hours=12)}
        result = _check_thesis_freshness(thesis, {"review_frequency": "daily"}, _NOW)
        assert result.passed is True

    def test_stale_daily_fails(self) -> None:
        thesis = {"created_at": _NOW - timedelta(days=2)}
        result = _check_thesis_freshness(thesis, {"review_frequency": "daily"}, _NOW)
        assert result.passed is False

    def test_fresh_monthly_passes(self) -> None:
        thesis = {"created_at": _NOW - timedelta(days=15)}
        result = _check_thesis_freshness(thesis, {"review_frequency": "monthly"}, _NOW)
        assert result.passed is True

    def test_stale_monthly_fails(self) -> None:
        thesis = {"created_at": _NOW - timedelta(days=31)}
        result = _check_thesis_freshness(thesis, {"review_frequency": "monthly"}, _NOW)
        assert result.passed is False

    def test_naive_datetime_treated_as_utc(self) -> None:
        # Thesis with a naive datetime should not raise; treated as UTC
        naive_created_at = (_NOW - timedelta(days=3)).replace(tzinfo=None)
        thesis = {"created_at": naive_created_at}
        result = _check_thesis_freshness(thesis, {"review_frequency": "weekly"}, _NOW)
        assert result.passed is True


# ---------------------------------------------------------------------------
# TestCheckSpread
# ---------------------------------------------------------------------------


class TestCheckSpread:
    def test_no_quote_row_fails(self) -> None:
        result = _check_spread(None)
        assert result.passed is False
        assert result.rule == "spread_unavailable"

    def test_null_spread_flag_fails(self) -> None:
        result = _check_spread({"spread_flag": None})
        assert result.passed is False
        assert result.rule == "spread_unavailable"

    def test_spread_flag_true_fails(self) -> None:
        result = _check_spread({"spread_flag": True})
        assert result.passed is False
        assert result.rule == "spread_wide"

    def test_spread_flag_false_passes(self) -> None:
        result = _check_spread({"spread_flag": False})
        assert result.passed is True


# ---------------------------------------------------------------------------
# TestCheckBudget
# ---------------------------------------------------------------------------


class TestCheckBudget:
    def _budget(
        self,
        available: Decimal | None = Decimal("9250"),
        cash: Decimal | None = Decimal("10000"),
        reserve: TaxReserve | None = None,
    ) -> BudgetState:
        reserve = reserve or make_reserve("incomplete", "0")
        return BudgetState(
            cash_balance=cash,
            deployed_capital=Decimal("5000"),
            mirror_equity=Decimal("0"),
            working_budget=Decimal("15000") if cash is not None else None,
            estimated_tax_gbp=reserve.total_gbp,
            estimated_tax_usd=None if reserve.total_gbp is None else Decimal("0"),
            gbp_usd_rate=Decimal("1.27"),
            cash_buffer_reserve=Decimal("750"),
            available_for_deployment=available,
            cash_buffer_pct=Decimal("0.05"),
            cgt_scenario="higher",
            tax_reserve=reserve,
        )

    def test_positive_available_passes(self) -> None:
        result = _check_budget(self._budget(available=Decimal("9250")))
        assert result.passed is True
        assert result.rule == "budget_available"

    def test_none_available_fails(self) -> None:
        result = _check_budget(self._budget(available=None, cash=None))
        assert result.passed is False
        assert result.rule == "budget_available"

    def test_zero_available_fails(self) -> None:
        result = _check_budget(self._budget(available=Decimal("0")))
        assert result.passed is False
        assert result.rule == "budget_available"

    def test_negative_available_fails(self) -> None:
        result = _check_budget(self._budget(available=Decimal("-7450")))
        assert result.passed is False
        assert "budget exhausted" in result.detail

    def test_unavailable_reserve_fails_with_its_reason(self) -> None:
        # Even with plenty of cash the reserve has no figure, so the tax to hold back is unknown.
        reserve = make_reserve("unavailable", reason="environment_mismatch")
        result = _check_budget(self._budget(available=None, reserve=reserve))
        assert result.passed is False
        assert result.rule == "budget_available"
        assert "tax reserve unavailable: environment_mismatch" in result.detail

    def test_unavailable_reserve_names_its_unsupported_years(self) -> None:
        reserve = make_reserve("unavailable", reason="year_unsupported", reason_years=("2022/23", "2023/24"))
        result = _check_budget(self._budget(available=None, reserve=reserve))
        assert "tax reserve unavailable: year_unsupported (2022/23, 2023/24)" in result.detail

    def test_incomplete_reserve_alone_does_not_fail(self) -> None:
        result = _check_budget(self._budget(available=Decimal("9250"), reserve=make_reserve("incomplete", "0")))
        assert result.passed is True
        assert "tax reserve incomplete" in result.detail
        assert "dividends_not_computed" in result.detail

    @pytest.mark.parametrize("available", [Decimal("0"), Decimal("-1"), None])
    def test_incomplete_reserve_with_no_positive_availability_still_fails(self, available: Decimal | None) -> None:
        result = _check_budget(self._budget(available=available, reserve=make_reserve("incomplete", "0")))
        assert result.passed is False


# ---------------------------------------------------------------------------
# TestCheckConcentration
# ---------------------------------------------------------------------------


class TestCheckConcentration:
    def test_instrument_missing_fails(self) -> None:
        # Missing instrument row is a data-integrity failure — must not silently pass
        result = _check_concentration(False, None, 0.0, 100_000.0)
        assert result.passed is False
        assert result.rule == "instrument_missing"

    def test_null_sector_fails(self) -> None:
        # Instrument exists but has NULL sector — cannot verify concentration
        result = _check_concentration(True, None, 0.0, 100_000.0)
        assert result.passed is False
        assert result.rule == "sector_missing"

    def test_zero_aum_passes(self) -> None:
        result = _check_concentration(True, "Technology", 0.0, 0.0)
        assert result.passed is True
        assert "total_aum=0" in result.detail

    def test_within_cap_passes(self) -> None:
        # 20% current + 5% alloc = 25% — exactly at cap, not over (> not >=)
        result = _check_concentration(True, "Technology", 0.20, 100_000.0)
        assert result.passed is True

    def test_breach_fails(self) -> None:
        # 21% current + 5% alloc = 26% > 25%
        result = _check_concentration(True, "Technology", 0.21, 100_000.0)
        assert result.passed is False
        assert result.rule == "concentration_breach"
        assert "Technology" in result.detail


# ---------------------------------------------------------------------------
# TestTransactionCostRule
# ---------------------------------------------------------------------------


class TestTransactionCostRule:
    """Tests for the transaction_cost_prohibitive guard rule."""

    def test_quote_only_cost_fails_when_below_spread_threshold(self) -> None:
        result = _check_transaction_cost(
            quote={"spread_pct": Decimal("0.20"), "spread_flag": False},
            cost_model_row=None,
            cost_config={
                "max_total_cost_bps": Decimal("150"),
                "min_return_vs_cost_ratio": Decimal("3.0"),
                "default_hold_days": 90,
            },
        )
        assert result.passed is False
        assert result.rule == "transaction_cost_prohibitive"
        assert "carry and FX" in result.detail

    def test_cost_rule_fails_when_above_threshold(self) -> None:
        result = _check_transaction_cost(
            quote={"spread_pct": Decimal("2.0"), "spread_flag": True},
            cost_model_row={
                "spread_bps": Decimal("200"),
                "overnight_rate": Decimal("0"),
                "fx_pair": None,
                "fx_markup_bps": Decimal("0"),
                "carry_cost_known": True,
                "fx_cost_known": True,
            },
            cost_config={
                "max_total_cost_bps": Decimal("150"),
                "min_return_vs_cost_ratio": Decimal("3.0"),
                "default_hold_days": 90,
            },
        )
        assert result.passed is False
        assert "200" in result.detail

    def test_quote_spread_cannot_stand_in_for_missing_cost_components(self) -> None:
        result = _check_transaction_cost(
            quote={"spread_pct": Decimal("1.2"), "spread_flag": True},
            cost_model_row=None,
            cost_config={
                "max_total_cost_bps": Decimal("150"),
                "min_return_vs_cost_ratio": Decimal("3.0"),
                "default_hold_days": 90,
            },
        )
        assert result.passed is False
        assert "carry and FX" in result.detail

    def test_cost_rule_fails_via_quote_spread_fallback(self) -> None:
        """Quote spread exceeds threshold when no cost_model row exists."""
        result = _check_transaction_cost(
            quote={"spread_pct": Decimal("2.0"), "spread_flag": True},
            cost_model_row=None,
            cost_config={
                "max_total_cost_bps": Decimal("150"),
                "min_return_vs_cost_ratio": Decimal("3.0"),
                "default_hold_days": 90,
            },
        )
        assert result.passed is False
        assert "carry and FX" in result.detail

    def test_cost_rule_fails_closed_when_no_quote(self) -> None:
        result = _check_transaction_cost(
            quote=None,
            cost_model_row=None,
            cost_config={
                "max_total_cost_bps": Decimal("150"),
                "min_return_vs_cost_ratio": Decimal("3.0"),
                "default_hold_days": 90,
            },
        )
        assert result.passed is False
        assert "unavailable" in result.detail.lower()

    def test_cost_rule_fails_when_quote_has_null_spread(self) -> None:
        result = _check_transaction_cost(
            quote={"spread_pct": None, "spread_flag": False},
            cost_model_row=None,
            cost_config={
                "max_total_cost_bps": Decimal("150"),
                "min_return_vs_cost_ratio": Decimal("3.0"),
                "default_hold_days": 90,
            },
        )
        assert result.passed is False
        assert "unavailable" in result.detail.lower()

    def test_cost_rule_passes_when_cost_model_has_low_spread(self) -> None:
        result = _check_transaction_cost(
            quote={"spread_pct": Decimal("5.0"), "spread_flag": True},
            cost_model_row={
                "spread_bps": Decimal("30"),
                "overnight_rate": Decimal("0"),
                "fx_pair": None,
                "fx_markup_bps": Decimal("0"),
                "carry_cost_known": True,
                "fx_cost_known": True,
            },
            cost_config={
                "max_total_cost_bps": Decimal("150"),
                "min_return_vs_cost_ratio": Decimal("3.0"),
                "default_hold_days": 90,
            },
        )
        assert result.passed is True

    def test_numeric_zero_is_not_cost_evidence(self) -> None:
        result = _check_transaction_cost(
            quote={"spread_pct": Decimal("0.2"), "spread_flag": False},
            cost_model_row={
                "spread_bps": Decimal("20"),
                "overnight_rate": Decimal("0"),
                "fx_pair": None,
                "fx_markup_bps": Decimal("0"),
                "carry_cost_known": False,
                "fx_cost_known": False,
            },
            cost_config={
                "max_total_cost_bps": Decimal("150"),
                "min_return_vs_cost_ratio": Decimal("3.0"),
                "default_hold_days": 90,
            },
        )
        assert result.passed is False
        assert "carry, FX" in result.detail


# ---------------------------------------------------------------------------
# TestBuildExplanation
# ---------------------------------------------------------------------------


class TestBuildExplanation:
    def test_all_passed_returns_all_pass(self) -> None:
        results = [
            RuleResult(rule="kill_switch", passed=True),
            RuleResult(rule="live_trading", passed=True),
        ]
        assert _build_explanation(results) == "All rules passed"

    def test_single_failure_named(self) -> None:
        results = [
            RuleResult(rule="kill_switch", passed=True),
            RuleResult(rule="budget_available", passed=False, detail="ledger empty"),
        ]
        explanation = _build_explanation(results)
        assert "FAIL" in explanation
        assert "budget_available" in explanation
        assert "ledger empty" in explanation

    def test_multiple_failures_all_listed(self) -> None:
        results = [
            RuleResult(rule="kill_switch", passed=False, detail="active"),
            RuleResult(rule="live_trading", passed=False, detail="flag=False"),
        ]
        explanation = _build_explanation(results)
        assert "kill_switch" in explanation
        assert "live_trading" in explanation


# ---------------------------------------------------------------------------
# TestEvaluateRecommendation
# ---------------------------------------------------------------------------


class TestEvaluateRecommendation:
    def _eval(
        self,
        cursors: list[MagicMock],
        recommendation_id: int = 42,
        reserve: TaxReserve | None = None,
    ) -> GuardResult:
        conn = _make_conn(cursors)
        with (
            patch("app.services.execution_guard._utcnow", return_value=_NOW),
            patch("app.services.budget.tax_reserve", return_value=reserve or make_reserve("incomplete", "0")),
        ):
            return evaluate_recommendation(conn, recommendation_id)

    # --- Happy path ---

    def test_all_rules_pass_buy_returns_pass(self) -> None:
        result = self._eval(_buy_cursors())
        assert result.verdict == "PASS"
        assert result.failed_rules == []
        assert result.recommendation_id == 42

    def test_all_rules_pass_exit_returns_pass(self) -> None:
        result = self._eval(_exit_cursors())
        assert result.verdict == "PASS"
        assert result.failed_rules == []

    # --- Kill switch ---

    def test_kill_switch_active_fails_buy(self) -> None:
        cursors = _buy_cursors(ks_active=True)
        result = self._eval(cursors)
        assert result.verdict == "FAIL"
        assert "kill_switch" in result.failed_rules

    def test_kill_switch_active_fails_exit(self) -> None:
        cursors = _exit_cursors(ks_active=True)
        result = self._eval(cursors)
        assert result.verdict == "FAIL"
        assert "kill_switch" in result.failed_rules

    def test_kill_switch_row_missing_fails_closed(self) -> None:
        # Override: kill_switch cursor returns no rows
        cursors = _buy_cursors()
        cursors[1] = _make_cursor([])  # empty = no kill_switch row
        result = self._eval(cursors)
        assert result.verdict == "FAIL"
        assert "kill_switch_config_corrupt" in result.failed_rules

    # --- Runtime config flags ---

    def test_auto_trading_disabled_fails_buy(self) -> None:
        result = self._eval(_buy_cursors(runtime_auto=False))
        assert result.verdict == "FAIL"
        assert "auto_trading" in result.failed_rules

    def test_live_trading_disabled_fails_buy(self) -> None:
        result = self._eval(_buy_cursors(runtime_live=False))
        assert result.verdict == "FAIL"
        assert "live_trading" in result.failed_rules

    def test_both_runtime_flags_off_both_appear_in_failed_rules(self) -> None:
        result = self._eval(_buy_cursors(runtime_auto=False, runtime_live=False))
        assert result.verdict == "FAIL"
        assert "auto_trading" in result.failed_rules
        assert "live_trading" in result.failed_rules

    def test_runtime_config_row_missing_fails_closed_buy(self) -> None:
        # Missing runtime_config singleton -> fail closed; auto/live rules
        # are NOT emitted because the corrupt-config rule supersedes them.
        result = self._eval(_buy_cursors(runtime_corrupt=True))
        assert result.verdict == "FAIL"
        assert "runtime_config_corrupt" in result.failed_rules
        assert "auto_trading" not in result.failed_rules
        assert "live_trading" not in result.failed_rules

    def test_runtime_config_row_missing_fails_closed_exit(self) -> None:
        # Even an EXIT, which skips most checks, must fail when config is corrupt
        result = self._eval(_exit_cursors(runtime_corrupt=True))
        assert result.verdict == "FAIL"
        assert "runtime_config_corrupt" in result.failed_rules

    # --- Coverage ---

    def test_non_tier1_coverage_fails_buy(self) -> None:
        cursors = _buy_cursors(coverage_tier=2)
        result = self._eval(cursors)
        assert result.verdict == "FAIL"
        assert "coverage_not_tier1" in result.failed_rules

    def test_no_coverage_row_fails_buy(self) -> None:
        cursors = _buy_cursors()
        cursors[3] = _make_cursor([])  # no coverage row
        result = self._eval(cursors)
        assert result.verdict == "FAIL"
        assert "no_coverage_row" in result.failed_rules
        # thesis_stale must not appear — review_frequency is unknowable without
        # a coverage row; emitting it alongside no_coverage_row is audit noise
        assert "thesis_stale" not in result.failed_rules

    def test_coverage_not_tier1_does_not_fail_exit(self) -> None:
        # EXIT skips coverage check entirely
        result = self._eval(_exit_cursors())
        assert result.verdict == "PASS"

    # --- Thesis freshness ---

    def test_stale_thesis_fails_buy(self) -> None:
        cursors = _buy_cursors(thesis_age_days=10, coverage_frequency="weekly")
        result = self._eval(cursors)
        assert result.verdict == "FAIL"
        assert "thesis_stale" in result.failed_rules

    def test_no_thesis_row_fails_buy(self) -> None:
        cursors = _buy_cursors()
        cursors[4] = _make_cursor([])  # no thesis row
        result = self._eval(cursors)
        assert result.verdict == "FAIL"
        assert "no_thesis" in result.failed_rules

    def test_stale_thesis_does_not_fail_exit(self) -> None:
        result = self._eval(_exit_cursors())
        assert result.verdict == "PASS"

    # --- Spread ---

    def test_spread_flag_true_fails_buy(self) -> None:
        cursors = _buy_cursors(spread_flag=True)
        result = self._eval(cursors)
        assert result.verdict == "FAIL"
        assert "spread_wide" in result.failed_rules

    def test_spread_unavailable_fails_buy(self) -> None:
        cursors = _buy_cursors()
        cursors[5] = _make_cursor([])  # no quotes row
        result = self._eval(cursors)
        assert result.verdict == "FAIL"
        assert "spread_unavailable" in result.failed_rules

    def test_spread_does_not_fail_exit(self) -> None:
        result = self._eval(_exit_cursors())
        assert result.verdict == "PASS"

    # --- Budget ---

    def test_budget_unavailable_fails_buy(self) -> None:
        cursors = _buy_cursors(cash_balance=None)
        result = self._eval(cursors)
        assert result.verdict == "FAIL"
        assert "budget_available" in result.failed_rules

    def test_zero_cash_budget_exhausted_fails_buy(self) -> None:
        cursors = _buy_cursors(cash_balance=0.0)
        result = self._eval(cursors)
        assert result.verdict == "FAIL"
        assert "budget_available" in result.failed_rules

    def test_budget_config_corrupt_fails_buy(self) -> None:
        cursors = _buy_cursors(budget_corrupt=True)
        result = self._eval(cursors)
        assert result.verdict == "FAIL"
        assert "budget_available" in result.failed_rules

    def test_cost_config_corrupt_fails_buy(self) -> None:
        cursors = _buy_cursors(cost_config_corrupt=True)
        result = self._eval(cursors)
        assert result.verdict == "FAIL"
        assert "transaction_cost_prohibitive" in result.failed_rules

    def test_budget_does_not_fail_exit(self) -> None:
        result = self._eval(_exit_cursors())
        assert result.verdict == "PASS"

    @pytest.mark.parametrize("action", ["BUY", "ADD"])
    def test_unavailable_tax_reserve_fails_buy_and_add_with_its_reason(self, action: str) -> None:
        cursors = _buy_cursors()
        cursors[0] = _rec_cursor(action=action)
        reserve = make_reserve("unavailable", reason="no_effective_run")
        result = self._eval(cursors, reserve=reserve)
        assert result.verdict == "FAIL"
        assert result.failed_rules == ["budget_available"]
        assert "tax reserve unavailable: no_effective_run" in result.explanation

    def test_incomplete_tax_reserve_alone_does_not_fail_buy(self) -> None:
        result = self._eval(_buy_cursors(), reserve=make_reserve("incomplete", "0"))
        assert result.verdict == "PASS"

    def test_incomplete_tax_reserve_with_zero_cash_still_fails_buy(self) -> None:
        result = self._eval(_buy_cursors(cash_balance=0.0), reserve=make_reserve("incomplete", "0"))
        assert result.verdict == "FAIL"
        assert "budget_available" in result.failed_rules

    def test_exit_is_evaluated_without_the_budget_in_every_reserve_state(self) -> None:
        for reserve in (make_reserve("unavailable"), make_reserve("incomplete", "5"), make_reserve("available")):
            conn = _make_conn(_exit_cursors())
            with (
                patch("app.services.execution_guard._utcnow", return_value=_NOW),
                patch("app.services.budget.tax_reserve", return_value=reserve) as read,
            ):
                result = evaluate_recommendation(conn, 42)
            assert result.verdict == "PASS"
            read.assert_not_called()

    def test_buy_loads_its_state_inside_one_snapshot_and_exit_opens_none(self) -> None:
        with patch("app.services.execution_guard.snapshot_read") as snap:
            self._eval(_buy_cursors())
            assert snap.call_count == 1
            snap.reset_mock()
            self._eval(_exit_cursors())
            snap.assert_not_called()

    # --- Concentration ---

    def test_concentration_breach_fails_buy(self) -> None:
        # sector already at 21% of AUM; adding 5% → 26% > 25%
        # total_aum = sector_mv + cash = 10_500 + 39_500 = 50_000
        # sector_pct = 10_500 / 50_000 = 21%
        cursors = _buy_cursors(
            sector="Technology",
            sector_mv=10_500.0,
            cash_balance=39_500.0,
        )
        result = self._eval(cursors)
        assert result.verdict == "FAIL"
        assert "concentration_breach" in result.failed_rules

    def test_concentration_at_cap_passes_buy(self) -> None:
        # Exactly at 20% current + 5% alloc = 25% — not >, so passes
        # total_aum = 10_000 + 40_000 = 50_000; sector_pct = 10_000 / 50_000 = 20%
        cursors = _buy_cursors(
            sector="Technology",
            sector_mv=10_000.0,
            cash_balance=40_000.0,
        )
        result = self._eval(cursors)
        assert result.verdict == "PASS"

    def test_instrument_missing_fails_buy(self) -> None:
        # Instrument not in instruments table → hard FAIL, not silent pass
        cursors = _buy_cursors(instrument_missing=True)
        result = self._eval(cursors)
        assert result.verdict == "FAIL"
        assert "instrument_missing" in result.failed_rules

    def test_null_sector_fails_buy(self) -> None:
        # Instrument exists but sector is NULL → sector_missing FAIL
        cursors = _buy_cursors(sector=None)
        result = self._eval(cursors)
        assert result.verdict == "FAIL"
        assert "sector_missing" in result.failed_rules

    # --- Audit writing ---

    def test_audit_written_on_pass(self) -> None:
        result = self._eval(_buy_cursors(decision_id=77))
        assert result.decision_id == 77

    def test_audit_written_on_fail(self) -> None:
        cursors = _buy_cursors(ks_active=True, decision_id=55)
        result = self._eval(cursors)
        assert result.verdict == "FAIL"
        assert result.decision_id == 55

    def test_status_update_execute_called(self) -> None:
        """conn.execute() must fire the UPDATE — ensures the status write cannot be silently dropped.

        The safety_layers_enabled rule also calls conn.execute() twice (once
        per safety-critical layer), so we assert the UPDATE was called at all
        rather than exactly once. The SQL check pinpoints the correct call via
        call_args_list.
        """
        conn = _make_conn(_buy_cursors(decision_id=99))
        with (
            patch("app.services.execution_guard._utcnow", return_value=_NOW),
            patch("app.services.budget.tax_reserve", return_value=make_reserve("incomplete", "0")),
        ):
            evaluate_recommendation(conn, 42)
        conn.execute.assert_called()
        # Verify the UPDATE was among the calls (last non-is_layer_enabled call).
        update_calls = [c for c in conn.execute.call_args_list if "UPDATE trade_recommendations" in str(c)]
        assert update_calls, "UPDATE trade_recommendations was not called"
        call_sql: str = update_calls[0][0][0]
        assert "status" in call_sql

    def test_db_write_and_return_decision_id_match(self) -> None:
        """GuardResult.decision_id reflects the value returned from the INSERT."""
        result = self._eval(_buy_cursors(decision_id=123))
        assert result.decision_id == 123

    def test_audit_recommendation_fk(self) -> None:
        """recommendation_id on the result matches the input."""
        result = self._eval(_buy_cursors(), recommendation_id=42)
        assert result.recommendation_id == 42

    # --- Multiple failures ---

    def test_multiple_failed_rules_all_listed(self) -> None:
        # Kill switch active + both config flags off
        cursors = _buy_cursors(ks_active=True, runtime_auto=False, runtime_live=False)
        result = self._eval(cursors)
        assert result.verdict == "FAIL"
        assert "kill_switch" in result.failed_rules
        assert "auto_trading" in result.failed_rules
        assert "live_trading" in result.failed_rules
        # All three must appear in the explanation string too
        assert "kill_switch" in result.explanation
        assert "auto_trading" in result.explanation
        assert "live_trading" in result.explanation

    # --- Error paths ---

    def test_recommendation_not_found_raises_value_error(self) -> None:
        conn = _make_conn([_make_cursor([])])  # fetchone returns None
        with pytest.raises(ValueError, match="recommendation_id=42 not found"):
            with patch("app.services.execution_guard._utcnow", return_value=_NOW):
                evaluate_recommendation(conn, 42)

    def test_recommendation_not_found_does_not_write_audit(self) -> None:
        conn = _make_conn([_make_cursor([])])
        with pytest.raises(ValueError):
            with patch("app.services.execution_guard._utcnow", return_value=_NOW):
                evaluate_recommendation(conn, 42)
        # transaction() should never have been entered
        conn.transaction.assert_not_called()


# ---------------------------------------------------------------------------
# TestDecideSubmissionControls (#2943)
# ---------------------------------------------------------------------------


def _runtime(*, auto: bool = True, live: bool = True) -> RuntimeConfig:
    return RuntimeConfig(
        enable_auto_trading=auto,
        enable_live_trading=live,
        display_currency="USD",
        llm_provider="openai_compatible",
        llm_base_url="http://localhost:11434/v1",
        llm_model_writer="qwen3:14b",
        llm_model_critic="qwen3:14b",
        updated_at=_NOW,
        updated_by="test",
        reason="test",
    )


_KS_OFF: dict[str, Any] = {"is_active": False, "activated_at": None, "reason": None}
_KS_ON: dict[str, Any] = {"is_active": True, "activated_at": _NOW, "reason": "halt"}


class TestDecideSubmissionControls:
    """The rule shared by the guard (approval time) and order_client
    (submission time). Pure — no DB, no connection.
    """

    @pytest.mark.parametrize(
        ("ks_row", "runtime", "corrupt", "expected_failures"),
        [
            (_KS_OFF, _runtime(), False, []),
            (_KS_ON, _runtime(), False, ["kill_switch"]),
            (None, _runtime(), False, ["kill_switch_config_corrupt"]),
            (_KS_OFF, _runtime(auto=False), False, ["auto_trading"]),
            (_KS_ON, _runtime(auto=False), False, ["kill_switch", "auto_trading"]),
            (_KS_OFF, None, True, ["runtime_config_corrupt"]),
            (_KS_OFF, _runtime(), True, ["runtime_config_corrupt"]),
        ],
    )
    def test_failure_set(
        self,
        ks_row: dict[str, Any] | None,
        runtime: RuntimeConfig | None,
        corrupt: bool,
        expected_failures: list[str],
    ) -> None:
        results = decide_submission_controls(ks_row, runtime, corrupt)
        assert [r.rule for r in results if not r.passed] == expected_failures

    def test_live_trading_is_not_a_submission_control(self) -> None:
        """enable_live_trading selects the execution MODE — order_client
        consumes it to choose broker vs synthetic fill. Including it here
        would make the demo branch unreachable, which is a separate decision.
        """
        results = decide_submission_controls(_KS_OFF, _runtime(live=False), False)
        assert [r.rule for r in results] == ["kill_switch", "auto_trading"]
        assert all(r.passed for r in results)

    def test_corrupt_config_reports_no_opinion_on_auto_trading(self) -> None:
        """Fail closed: a corrupt row yields the corruption rule alone, never
        a default-valued auto_trading PASS alongside it.
        """
        results = decide_submission_controls(_KS_OFF, None, True)
        assert [r.rule for r in results] == ["kill_switch", "runtime_config_corrupt"]
