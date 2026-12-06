"""
Execution guard.

Responsibilities:
  - Consume a recommendation_id and re-evaluate it against current DB state.
  - Enforce all non-negotiable hard rules before any order can be staged.
  - Write exactly one decision_audit row per invocation, regardless of verdict.
  - Update trade_recommendations.status to 'approved' or 'rejected' atomically
    with the audit write.
  - Never trust stale recommendation state — all constraints are re-checked
    against live DB data.

Rule application by action:

  All actions (BUY, ADD, EXIT, HOLD):
    - kill_switch              — DB-backed runtime flag; missing row = config corrupt
    - runtime_config_corrupt   — runtime_config singleton row missing (fail closed)
    - auto_trading             — runtime_config.enable_auto_trading must be True
    - live_trading             — runtime_config.enable_live_trading must be True

  BUY / ADD only:
    - coverage_not_tier1    — instrument must have coverage_tier = 1
    - no_coverage_row       — no coverage row exists at all
    - thesis_stale          — latest thesis older than freshness window
    - no_thesis             — no thesis row exists
    - spread_wide                  — quotes.spread_flag is TRUE
    - spread_unavailable           — no quotes row or spread_flag is NULL
    - transaction_cost_prohibitive — estimated cost exceeds threshold or return/cost ratio too low
    - budget_available             — budget exhausted or unknown (accounts for tax + buffer)
    - concentration_breach         — post-action sector exposure would exceed 25% AUM

  EXIT:
    - above kill switch / config rules only; thesis, coverage, spread, and
      cash checks are intentionally skipped (do not block a protective exit)

This service produces PASS / FAIL verdicts only.
Nothing is sent to eToro here.
"""

from __future__ import annotations

import logging
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Literal

import psycopg
import psycopg.rows
from psycopg.types.json import Jsonb

from app.db.snapshot import snapshot_read
from app.services.budget import BudgetConfigCorrupt, BudgetState, FxRateUnavailable, compute_budget_state
from app.services.portfolio import _load_mirror_equity
from app.services.runtime_config import RuntimeConfig, RuntimeConfigCorrupt, get_runtime_config
from app.services.transaction_cost import (
    TransactionCostConfigCorrupt,
    estimate_cost,
    get_transaction_cost_config,
    load_instrument_cost,
    missing_cost_components,
)

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

STAGE: str = "execution_guard"

# Sector cap mirrors portfolio manager policy
_MAX_SECTOR_EXPOSURE_PCT: float = 0.25
_MAX_INITIAL_POSITION_PCT: float = 0.05

# Freshness windows per review_frequency value
_FRESHNESS_DAYS: dict[str, int] = {
    "daily": 1,
    "weekly": 7,
    "monthly": 30,
}

# ---------------------------------------------------------------------------
# Public types
# ---------------------------------------------------------------------------

Verdict = Literal["PASS", "FAIL"]

RuleName = Literal[
    "kill_switch",
    "kill_switch_config_corrupt",
    "runtime_config_corrupt",
    "auto_trading",
    "live_trading",
    "coverage_not_tier1",
    "no_coverage_row",
    "thesis_stale",
    "no_thesis",
    "spread_wide",
    "spread_unavailable",
    "transaction_cost_prohibitive",
    "budget_available",
    "instrument_missing",
    "sector_missing",
    "concentration_breach",
    "safety_layers_enabled",
]


@dataclass(frozen=True)
class RuleResult:
    rule: RuleName
    passed: bool
    detail: str = ""


@dataclass(frozen=True)
class GuardResult:
    recommendation_id: int
    instrument_id: int
    verdict: Verdict
    failed_rules: list[RuleName]
    explanation: str
    decision_id: int  # PK of the written decision_audit row


# Actions the guard is allowed to evaluate. CONSIDERED (#1820) is informational
# only and must never be flipped to approved/rejected — see the guard at the top
# of evaluate_recommendation.
EXECUTABLE_ACTIONS: frozenset[str] = frozenset({"BUY", "ADD", "HOLD", "EXIT"})


# ---------------------------------------------------------------------------
# DB loaders (all read-only; called before any transaction is opened)
# ---------------------------------------------------------------------------


def _load_recommendation(
    conn: psycopg.Connection[Any],
    recommendation_id: int,
) -> dict[str, Any]:
    """
    Load the recommendation row.  Raises ValueError if not found — this is a
    programmer error (the caller passed a non-existent ID).
    """
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            """
            SELECT recommendation_id, instrument_id, action, model_version
            FROM trade_recommendations
            WHERE recommendation_id = %(rid)s
            """,
            {"rid": recommendation_id},
        )
        row = cur.fetchone()
    if row is None:
        raise ValueError(f"evaluate_recommendation: recommendation_id={recommendation_id} not found")
    return dict(row)


def load_kill_switch(conn: psycopg.Connection[Any]) -> dict[str, Any] | None:
    """
    Load the kill_switch row.  Returns None if the row is missing (treated as
    configuration corruption by the caller — fail closed).
    """
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute("SELECT is_active, activated_at, reason FROM kill_switch ORDER BY id DESC LIMIT 1")
        row = cur.fetchone()
    return dict(row) if row is not None else None


def _load_coverage(
    conn: psycopg.Connection[Any],
    instrument_id: int,
) -> dict[str, Any] | None:
    # coverage.instrument_id is PRIMARY KEY — at most one row per instrument.
    # ORDER BY instrument_id LIMIT 1 is stated for consistency with the
    # fetchone invariant; the PK guarantees determinism regardless.
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            """
            SELECT coverage_tier, review_frequency
            FROM coverage
            WHERE instrument_id = %(iid)s
            ORDER BY instrument_id
            LIMIT 1
            """,
            {"iid": instrument_id},
        )
        row = cur.fetchone()
    return dict(row) if row is not None else None


def _load_latest_thesis(
    conn: psycopg.Connection[Any],
    instrument_id: int,
) -> dict[str, Any] | None:
    """Return the most recent thesis row or None."""
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            """
            SELECT created_at
            FROM theses
            WHERE instrument_id = %(iid)s
            ORDER BY created_at DESC
            LIMIT 1
            """,
            {"iid": instrument_id},
        )
        row = cur.fetchone()
    return dict(row) if row is not None else None


def _load_quote(
    conn: psycopg.Connection[Any],
    instrument_id: int,
) -> dict[str, Any] | None:
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            """
            SELECT spread_flag, spread_pct
            FROM quotes
            WHERE instrument_id = %(iid)s
            ORDER BY quoted_at DESC
            LIMIT 1
            """,
            {"iid": instrument_id},
        )
        row = cur.fetchone()
    return dict(row) if row is not None else None


def _load_cash(conn: psycopg.Connection[Any]) -> float | None:
    """Return current cash balance, or None if the ledger is empty."""
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute("SELECT SUM(amount) AS balance FROM cash_ledger")
        row = cur.fetchone()
    if row is None or row["balance"] is None:
        return None
    return float(row["balance"])


def _load_sector_exposure(
    conn: psycopg.Connection[Any],
    instrument_id: int,
    cash: float,
) -> tuple[bool, str | None, float, float]:
    """
    Return (instrument_found, sector, current_sector_pct, total_aum).

    instrument_found is False when the instrument has no row in instruments —
    the caller must treat this as a hard failure, not a pass.
    current_sector_pct is the fraction of AUM currently in the same sector as
    instrument_id (excluding the instrument itself, since it is unowned for BUY).
    total_aum = SUM(position mark-to-market, **excluding the queried
    instrument**) + ``cash`` + active mirror equity. The positions SELECT at
    line ~269 filters `p.instrument_id != %(iid)s` (added in c006ae6 as a
    bug fix for #9 — without this, ADD actions on an already-held position
    would double-count the existing holding). This exclusion therefore
    applies to the whole total_aum figure the caller sees, not just to the
    sector numerator. Returns 0.0 when unknown. Mirrors expand the
    denominator only — the sector numerator is untouched (spec §4, #187).

    ``cash`` is passed in by the caller (from the single ``compute_budget_state``
    read) rather than re-queried here — prevents the #46 snapshot drift
    where ``compute_budget_state`` and this function read ``cash_ledger``
    independently within the same guard invocation and could observe
    different totals if a row is inserted between them.
    """
    # Instrument sector
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            "SELECT sector FROM instruments WHERE instrument_id = %(iid)s",
            {"iid": instrument_id},
        )
        row = cur.fetchone()
    if row is None:
        return False, None, 0.0, 0.0
    sector: str | None = row["sector"]

    # Portfolio mark-to-market
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            """
            SELECT
                i.sector,
                SUM(
                    -- #1428: a non-positive q.last is not a valid mark
                    -- (eToro persists last=0.00 for un-freshly-traded
                    -- instruments); treat it as missing so sector exposure
                    -- is not undervalued, weakening the concentration check.
                    COALESCE(NULLIF(GREATEST(q.last, 0), 0), p.cost_basis / NULLIF(p.current_units, 0))
                    * p.current_units
                ) AS market_value
            FROM positions p
            JOIN instruments i ON i.instrument_id = p.instrument_id
            LEFT JOIN LATERAL (
                SELECT last FROM quotes
                WHERE instrument_id = p.instrument_id
                ORDER BY quoted_at DESC
                LIMIT 1
            ) q ON TRUE
            WHERE p.current_units > 0
              AND p.instrument_id != %(iid)s
            GROUP BY i.sector
            """,
            {"iid": instrument_id},
        )
        rows = cur.fetchall()

    sector_values: dict[str | None, float] = {}
    total_positions: float = 0.0
    for r in rows:
        mv = float(r["market_value"]) if r["market_value"] is not None else 0.0
        sector_values[r["sector"]] = mv
        total_positions += mv

    # Cash is passed in by the caller — read once per evaluate_recommendation
    # invocation via compute_budget_state rather than re-queried here (#46).
    mirror_equity = _load_mirror_equity(conn)
    total_aum = total_positions + cash + mirror_equity
    current_sector_pct = (sector_values.get(sector, 0.0) / total_aum) if total_aum > 0 else 0.0

    return True, sector, current_sector_pct, total_aum


# ---------------------------------------------------------------------------
# Rule evaluators
# ---------------------------------------------------------------------------


def _check_kill_switch(ks_row: dict[str, Any] | None) -> RuleResult:
    if ks_row is None:
        return RuleResult(
            rule="kill_switch_config_corrupt",
            passed=False,
            detail="kill_switch row missing — configuration corrupt",
        )
    if ks_row["is_active"]:
        activated_at = ks_row.get("activated_at")
        reason = ks_row.get("reason") or ""
        detail = "kill switch active"
        if activated_at:
            detail += f" since {activated_at}"
        if reason:
            detail += f"; reason: {reason}"
        return RuleResult(rule="kill_switch", passed=False, detail=detail)
    return RuleResult(rule="kill_switch", passed=True)


def _check_auto_trading(enabled: bool) -> RuleResult:
    if not enabled:
        return RuleResult(
            rule="auto_trading",
            passed=False,
            detail="runtime_config.enable_auto_trading is False",
        )
    return RuleResult(rule="auto_trading", passed=True)


def _check_live_trading(enabled: bool) -> RuleResult:
    if not enabled:
        return RuleResult(
            rule="live_trading",
            passed=False,
            detail="runtime_config.enable_live_trading is False",
        )
    return RuleResult(rule="live_trading", passed=True)


def decide_submission_controls(
    ks_row: dict[str, Any] | None,
    runtime: RuntimeConfig | None,
    runtime_corrupt: bool,
) -> list[RuleResult]:
    """The operator's standing trading authority, as a pure decision (#2943).

    These are the controls an operator can revoke at any moment: the kill
    switch, ``enable_auto_trading``, and the integrity of the row both live
    in.  They are evaluated TWICE against live state — once by the guard at
    approval time, and again by ``order_client.execute_order`` immediately
    before it takes any entry authority.  Sharing one function is the point:
    an approval granted minutes ago is not evidence the operator still
    consents, and two hand-copied rule blocks drift.

    ``enable_live_trading`` is deliberately NOT here.  It selects the
    execution MODE (``execute_order`` consumes it to choose broker vs
    synthetic fill), it is not a standing authority — so the guard appends
    it separately below.  See the module docstring's rule table.

    Fail-closed on a missing runtime_config row: no defaults are assumed.
    """
    results: list[RuleResult] = [_check_kill_switch(ks_row)]
    if runtime_corrupt or runtime is None:
        results.append(
            RuleResult(
                rule="runtime_config_corrupt",
                passed=False,
                detail="runtime_config singleton row missing — configuration corrupt",
            )
        )
    else:
        results.append(_check_auto_trading(runtime.enable_auto_trading))
    return results


def _check_safety_layers_enabled(
    conn: psycopg.Connection[Any],
) -> RuleResult:
    """Refuse BUY/ADD when fx_rates or portfolio_sync is operator-disabled.

    FX disabled → USD valuations + budget drift silently.
    Portfolio sync disabled → position baseline goes stale, exposure
    and concentration checks lie. Blocking only BUY/ADD preserves the
    emergency-EXIT path operators need when intentionally de-risking.
    """
    from app.services.layer_enabled import is_layer_enabled

    disabled = [name for name in ("fx_rates", "portfolio_sync") if not is_layer_enabled(conn, name)]
    if disabled:
        return RuleResult(
            rule="safety_layers_enabled",
            passed=False,
            detail=(f"{' + '.join(disabled)} disabled — BUY/ADD blocked; re-enable the layer to clear."),
        )
    return RuleResult(rule="safety_layers_enabled", passed=True)


def _check_coverage(coverage: dict[str, Any] | None) -> RuleResult:
    if coverage is None:
        return RuleResult(
            rule="no_coverage_row",
            passed=False,
            detail="no coverage row for instrument",
        )
    tier = coverage.get("coverage_tier")
    if tier != 1:
        return RuleResult(
            rule="coverage_not_tier1",
            passed=False,
            detail=f"coverage_tier={tier}",
        )
    return RuleResult(rule="coverage_not_tier1", passed=True)


def _check_thesis_freshness(
    thesis: dict[str, Any] | None,
    coverage: dict[str, Any] | None,
    now: datetime,
) -> RuleResult:
    if thesis is None:
        return RuleResult(rule="no_thesis", passed=False, detail="no thesis row found")

    review_frequency: str | None = coverage.get("review_frequency") if coverage else None
    max_age_days = _FRESHNESS_DAYS.get(review_frequency or "", None)  # type: ignore[arg-type]
    if max_age_days is None:
        # Unknown frequency — treat as stale (conservative)
        return RuleResult(
            rule="thesis_stale",
            passed=False,
            detail=f"review_frequency={review_frequency!r} unknown; treating as stale",
        )

    created_at: datetime = thesis["created_at"]
    # Ensure timezone-aware comparison
    if created_at.tzinfo is None:
        created_at = created_at.replace(tzinfo=UTC)
    age = now - created_at
    if age > timedelta(days=max_age_days):
        return RuleResult(
            rule="thesis_stale",
            passed=False,
            detail=f"thesis age={age.days}d > max={max_age_days}d (frequency={review_frequency!r})",
        )
    return RuleResult(rule="thesis_stale", passed=True)


def _check_spread(quote: dict[str, Any] | None) -> RuleResult:
    if quote is None:
        return RuleResult(
            rule="spread_unavailable",
            passed=False,
            detail="no quotes row for instrument",
        )
    spread_flag = quote.get("spread_flag")
    if spread_flag is None:
        return RuleResult(
            rule="spread_unavailable",
            passed=False,
            detail="quotes.spread_flag is NULL",
        )
    if spread_flag:
        return RuleResult(rule="spread_wide", passed=False, detail="spread_flag=TRUE")
    return RuleResult(rule="spread_wide", passed=True)


def _check_transaction_cost(
    quote: dict[str, Any] | None,
    cost_model_row: dict[str, Any] | None,
    cost_config: dict[str, Any],
) -> RuleResult:
    """Check whether the estimated transaction cost is prohibitive."""
    if cost_model_row is not None:
        unknown = missing_cost_components(cost_model_row)
        if unknown:
            return RuleResult(
                rule="transaction_cost_prohibitive",
                passed=False,
                detail=f"cost unavailable: costs not established for {', '.join(unknown)}",
            )
        spread_bps = cost_model_row["spread_bps"]
        overnight_rate = cost_model_row["overnight_rate"]
        fx_markup_bps = cost_model_row["fx_markup_bps"]
    elif quote is not None and quote.get("spread_pct") is not None:
        return RuleResult(
            rule="transaction_cost_prohibitive",
            passed=False,
            detail="cost unavailable: quote supplies spread only; carry and FX cost not established",
        )
    else:
        return RuleResult(
            rule="transaction_cost_prohibitive",
            passed=False,
            detail="cost unavailable: no cost_model row and no quote spread_pct",
        )

    estimate = estimate_cost(
        spread_bps=spread_bps,
        overnight_rate=overnight_rate,
        fx_markup_bps=fx_markup_bps,
        hold_days=cost_config["default_hold_days"],
        max_total_cost_bps=cost_config["max_total_cost_bps"],
        min_return_vs_cost_ratio=cost_config["min_return_vs_cost_ratio"],
        expected_return_pct=None,
    )

    if estimate.is_cost_prohibitive:
        return RuleResult(
            rule="transaction_cost_prohibitive",
            passed=False,
            detail=(
                f"cost prohibitive: total={estimate.total_cost_bps} bps "
                f"(spread={estimate.spread_bps}, carry={estimate.total_carry_cost_bps}, "
                f"fx={estimate.fx_markup_bps}\u00d72)"
                + (f"; {estimate.prohibitive_reason}" if estimate.prohibitive_reason else "")
            ),
        )
    return RuleResult(
        rule="transaction_cost_prohibitive",
        passed=True,
        detail=(
            f"cost ok: total={estimate.total_cost_bps} bps "
            f"(spread={estimate.spread_bps}, carry={estimate.total_carry_cost_bps}, "
            f"fx={estimate.fx_markup_bps}\u00d72)"
        ),
    )


def _check_budget(budget: BudgetState) -> RuleResult:
    """Check budget availability for BUY/ADD orders.

    Replaces the raw cash > 0 check with budget-aware logic that accounts
    for tax provisions and cash buffer reserve. An unavailable tax reserve
    has no figure to hold back, so it blocks like an unknown cash balance
    (fail closed); an incomplete one does not (the demo policy, 3d-4a
    Design 7), but its availability must still be positive.
    """
    reserve = budget.tax_reserve
    if reserve.status == "unavailable":
        years = f" ({', '.join(reserve.reason_years)})" if reserve.reason_years else ""
        return RuleResult(
            rule="budget_available",
            passed=False,
            detail=f"tax reserve unavailable: {reserve.reason}{years}; cannot verify budget availability",
        )
    if budget.available_for_deployment is None or budget.estimated_tax_usd is None:
        return RuleResult(
            rule="budget_available",
            passed=False,
            detail="cash_ledger is empty; cannot verify budget availability",
        )
    if budget.available_for_deployment <= 0:
        return RuleResult(
            rule="budget_available",
            passed=False,
            detail=(
                f"budget exhausted: available_for_deployment="
                f"{budget.available_for_deployment:.2f} "
                f"(cash={budget.cash_balance}, tax_reserved={budget.estimated_tax_usd:.2f}, "
                f"buffer={budget.cash_buffer_reserve:.2f})"
            ),
        )
    flags = ", ".join(f.code for f in reserve.flags) or "none"
    return RuleResult(
        rule="budget_available",
        passed=True,
        detail=(
            f"budget ok: available_for_deployment={budget.available_for_deployment:.2f}; "
            f"tax reserve {reserve.status} (flags: {flags})"
        ),
    )


def _check_concentration(
    instrument_found: bool,
    sector: str | None,
    current_sector_pct: float,
    total_aum: float,
) -> RuleResult:
    if not instrument_found:
        return RuleResult(
            rule="instrument_missing",
            passed=False,
            detail="instrument_id not found in instruments table",
        )
    if sector is None:
        return RuleResult(
            rule="sector_missing",
            passed=False,
            detail="instruments.sector is NULL; cannot verify concentration",
        )
    if total_aum <= 0:
        return RuleResult(rule="concentration_breach", passed=True, detail="total_aum=0; concentration check skipped")
    post_action_pct = current_sector_pct + _MAX_INITIAL_POSITION_PCT
    if post_action_pct > _MAX_SECTOR_EXPOSURE_PCT:
        return RuleResult(
            rule="concentration_breach",
            passed=False,
            detail=(
                f"sector={sector!r}: current={current_sector_pct:.1%} "
                f"+ alloc={_MAX_INITIAL_POSITION_PCT:.0%} "
                f"= {post_action_pct:.1%} > max={_MAX_SECTOR_EXPOSURE_PCT:.0%}"
            ),
        )
    return RuleResult(rule="concentration_breach", passed=True)


# ---------------------------------------------------------------------------
# Explanation builder
# ---------------------------------------------------------------------------


def _build_explanation(results: Sequence[RuleResult]) -> str:
    failed = [r for r in results if not r.passed]
    if not failed:
        return "All rules passed"
    parts = [f"{r.rule}: {r.detail}" if r.detail else r.rule for r in failed]
    return "FAIL — " + "; ".join(parts)


# ---------------------------------------------------------------------------
# Audit writer
# ---------------------------------------------------------------------------


def _write_audit(
    conn: psycopg.Connection[Any],
    recommendation_id: int,
    instrument_id: int,
    model_version: str | None,
    verdict: Verdict,
    explanation: str,
    rule_results: Sequence[RuleResult],
    now: datetime,
) -> int:
    """
    Write one decision_audit row and update trade_recommendations.status.
    Both writes are inside a single transaction.
    Returns the decision_id of the inserted audit row.
    """
    evidence = [{"rule": r.rule, "passed": r.passed, "detail": r.detail} for r in rule_results]
    status = "approved" if verdict == "PASS" else "rejected"

    with conn.transaction():
        with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
            cur.execute(
                """
                INSERT INTO decision_audit
                    (decision_time, instrument_id, recommendation_id, stage,
                     model_version, pass_fail, explanation, evidence_json)
                VALUES
                    (%(dt)s, %(iid)s, %(rid)s, %(stage)s,
                     %(mv)s, %(pf)s, %(expl)s, %(ev)s)
                RETURNING decision_id
                """,
                {
                    "dt": now,
                    "iid": instrument_id,
                    "rid": recommendation_id,
                    "stage": STAGE,
                    "mv": model_version,
                    "pf": verdict,
                    "expl": explanation,
                    "ev": Jsonb(evidence),
                },
            )
            audit_row = cur.fetchone()

        conn.execute(
            """
            UPDATE trade_recommendations
            SET status = %(status)s
            WHERE recommendation_id = %(rid)s
            """,
            {"status": status, "rid": recommendation_id},
        )

    if audit_row is None:  # pragma: no cover — INSERT … RETURNING always returns a row
        raise RuntimeError("decision_audit INSERT returned no row — this should never happen")
    return int(audit_row["decision_id"])


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------


def _utcnow() -> datetime:
    return datetime.now(tz=UTC)


def evaluate_recommendation(
    conn: psycopg.Connection[Any],
    recommendation_id: int,
) -> GuardResult:
    """
    Evaluate a trade recommendation against all hard rules and write one
    decision_audit row.

    Raises ValueError if recommendation_id is not found (programmer error).
    Never raises for rule failures — those produce a FAIL verdict.

    Steps:
      1. Load the recommendation row.
      2. Load all required state from DB (kill switch, coverage, thesis,
         quote, budget state, sector exposure).
      3. Evaluate rules in order; collect results.
      4. Write audit row + update recommendation status atomically.
      5. Return GuardResult.

    No external I/O is performed inside any DB transaction.
    """
    now = _utcnow()

    # --- Step 1: load recommendation (raises if missing) ---
    rec = _load_recommendation(conn, recommendation_id)
    instrument_id: int = int(rec["instrument_id"])
    action: str = str(rec["action"])
    model_version: str | None = rec.get("model_version")

    # Defense-in-depth (#1820): the guard flips status to approved/rejected
    # unconditionally in _write_audit, so it must never run on an
    # informational, non-executable action (e.g. CONSIDERED). The scheduler
    # only ever passes status='proposed' rows, but a stray manual/admin call
    # with a CONSIDERED id would otherwise make it executable. Treat as a
    # programmer error — same class as the not-found raise above.
    if action not in EXECUTABLE_ACTIONS:
        raise ValueError(
            f"evaluate_recommendation: recommendation_id={recommendation_id} "
            f"has non-executable action={action!r}; the guard only evaluates {sorted(EXECUTABLE_ACTIONS)}"
        )

    # --- Step 2: load all state (no transaction open yet) ---
    # Always load kill switch and runtime config (apply to every action).
    ks_row = load_kill_switch(conn)
    try:
        runtime = get_runtime_config(conn)
        runtime_corrupt = False
    except RuntimeConfigCorrupt:
        runtime = None
        runtime_corrupt = True

    # BUY / ADD require additional state; EXIT intentionally skips these checks
    # (do not block a protective exit on stale thesis, off-tier coverage, etc.).
    coverage: dict[str, Any] | None = None
    thesis: dict[str, Any] | None = None
    quote: dict[str, Any] | None = None
    budget: BudgetState | None = None
    instrument_found: bool = True
    sector: str | None = None
    current_sector_pct: float = 0.0
    total_aum: float = 0.0

    cost_config: dict[str, Any] | None = None
    cost_config_corrupt: bool = False
    cost_model_row: dict[str, Any] | None = None
    budget_fx_unavailable: bool = False

    if action in ("BUY", "ADD"):
        # One REPEATABLE READ snapshot for every BUY/ADD load: the budget reads the effective tax matching run,
        # which must agree with the cash, positions and concentration read beside it (3d-4a Design 1). EXIT opens none.
        with snapshot_read(conn):
            coverage = _load_coverage(conn, instrument_id)
            thesis = _load_latest_thesis(conn, instrument_id)
            quote = _load_quote(conn, instrument_id)
            # Transaction cost state
            try:
                cost_config = get_transaction_cost_config(conn)
            except TransactionCostConfigCorrupt:
                cost_config_corrupt = True
            cost_model_row = load_instrument_cost(conn, instrument_id)
            # Budget-aware cash check: replaces raw _load_cash(conn).
            # compute_budget_state reads budget_config, cash_ledger, positions,
            # copy_mirrors, the effective tax matching run, and live_fx_rates. We then hand
            # the resolved cash figure to _load_sector_exposure so both checks
            # share a single cash_ledger snapshot (#46).
            #
            # If budget_config is corrupt we still need a real cash figure for
            # the concentration check — falling back to 0.0 would report a
            # spurious concentration_breach alongside the real budget_available
            # failure and muddy the audit trail. Read cash_ledger directly in
            # that one path.
            try:
                budget = compute_budget_state(conn)
            except BudgetConfigCorrupt:
                budget = None
            except FxRateUnavailable:
                # Fail closed on missing FX rate (#502 PR C). The budget
                # check below treats this as a hard "block BUY/ADD"
                # outcome — better than silently degrading
                # ``estimated_tax_usd = 0`` and letting an order through
                # with no tax provision. The guard surfaces a clear
                # ``fx_rate_unavailable`` rule failure on the audit row.
                budget = None
                budget_fx_unavailable = True
            if budget is not None and budget.cash_balance is not None:
                cash_for_aum = float(budget.cash_balance)
            else:
                fallback_cash = _load_cash(conn)
                cash_for_aum = fallback_cash if fallback_cash is not None else 0.0
            instrument_found, sector, current_sector_pct, total_aum = _load_sector_exposure(
                conn, instrument_id, cash_for_aum
            )

    # --- Step 3: evaluate rules ---
    rule_results: list[RuleResult] = []

    # Rules that apply to every action.
    #
    # kill_switch / runtime_config_corrupt / auto_trading come from the SHARED
    # submission-control rule (#2943) — order_client re-evaluates the identical
    # function immediately before it submits, so the two cannot drift.  Fail
    # closed on a missing runtime_config row: we do NOT fall through to the
    # auto/live checks with default values, which would silently bypass
    # operator intent (prevention-log #46).
    rule_results.extend(decide_submission_controls(ks_row, runtime, runtime_corrupt))
    if not runtime_corrupt and runtime is not None:
        # Mode requirement, guard-only: execute_order consumes this flag to
        # choose broker vs synthetic fill rather than treating it as authority.
        rule_results.append(_check_live_trading(runtime.enable_live_trading))

    # Rules that apply to BUY / ADD only
    if action in ("BUY", "ADD"):
        rule_results.append(_check_safety_layers_enabled(conn))
        coverage_result = _check_coverage(coverage)
        rule_results.append(coverage_result)

        # Skip thesis freshness when coverage is absent — review_frequency is
        # unknowable without a coverage row, and no_coverage_row is already a
        # FAIL.  Emitting thesis_stale alongside it would be misleading noise
        # in the audit trail.
        if coverage is not None:
            rule_results.append(_check_thesis_freshness(thesis, coverage, now))
        rule_results.append(_check_spread(quote))

        # Transaction cost check
        if cost_config_corrupt or cost_config is None:
            rule_results.append(
                RuleResult(
                    rule="transaction_cost_prohibitive",
                    passed=False,
                    detail="transaction_cost_config singleton row missing",
                )
            )
        else:
            rule_results.append(_check_transaction_cost(quote, cost_model_row, cost_config))

        if budget_fx_unavailable:
            rule_results.append(
                RuleResult(
                    rule="budget_available",
                    passed=False,
                    detail=(
                        "FX rate (GBP→USD) unavailable; cannot compute estimated tax "
                        "reserve in USD. Refusing BUY/ADD until live_fx_rates is "
                        "populated (Frankfurter cron or lifespan bootstrap)."
                    ),
                )
            )
        elif budget is None:
            rule_results.append(
                RuleResult(
                    rule="budget_available",
                    passed=False,
                    detail="budget_config singleton row missing — cannot verify budget",
                )
            )
        else:
            rule_results.append(_check_budget(budget))
        rule_results.append(_check_concentration(instrument_found, sector, current_sector_pct, total_aum))

    # --- Step 4: derive verdict ---
    failed = [r for r in rule_results if not r.passed]
    verdict: Verdict = "FAIL" if failed else "PASS"
    failed_rule_names: list[RuleName] = [r.rule for r in failed]
    explanation = _build_explanation(rule_results)

    logger.info(
        "execution_guard: recommendation_id=%d instrument_id=%d action=%s verdict=%s failed=%s",
        recommendation_id,
        instrument_id,
        action,
        verdict,
        failed_rule_names or "none",
    )

    # --- Step 5: write audit (always, regardless of verdict) ---
    decision_id = _write_audit(
        conn,
        recommendation_id=recommendation_id,
        instrument_id=instrument_id,
        model_version=model_version,
        verdict=verdict,
        explanation=explanation,
        rule_results=rule_results,
        now=now,
    )

    return GuardResult(
        recommendation_id=recommendation_id,
        instrument_id=instrument_id,
        verdict=verdict,
        failed_rules=failed_rule_names,
        explanation=explanation,
        decision_id=decision_id,
    )
