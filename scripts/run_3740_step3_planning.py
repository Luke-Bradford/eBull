"""#3740 slice 3: premise 5's planning run on the historical path, and the plan file it writes.

Spec: ``docs/research/2026-10-10-3740-step3-vw-book.md`` premise 5 and §"Slices" item 3. Run:

    PYTHONPATH=. uv run python -m scripts.run_3740_step3_planning \\
        --stage-a <stage A artefact> --stage-b <stage B artefact> --capture <step 2 capture manifest> [--out PATH]

Inputs, each checked by sha256 before use:

* **Stage A:** the pinned artefact (``report_3609_step2.STAGE_A_MANIFEST_SHA256``).
* **Stage B:** step 2's capture manifest (``run_3621_avoidance.STAGE_B_CAPTURE_SHA256``) names the stage-B manifest
  digest and the SUB manifest digest that stage B's pins include. The stage-B artefact is verified against both.
  The SUB artefact's own files are not re-read; its digest is bound through stage B's pins.
* **Factors:** FF5, momentum and RF from snapshots 39 and 40, 2014-10..2024-08, each month exactly once (step 2's
  planner's read, extended to stage B's months).

Per candidate set (in the preference order of :mod:`scripts.plan_3740_step3`), it assembles both stages' formations
(:func:`scripts.report_3740_step3.assemble_loaded`, each stage parsed once), runs the step-3 holdings rule and path
at base cost in both arms (:mod:`app.services.vw_factor_book_decisions`, :mod:`app.services.vw_factor_book_path`),
fits G1's regression over the 119 months and hands the fits to :func:`scripts.plan_3740_step3.plan`, which stops at
the first set that passes.

Printed and written: each loading with its Newey-West standard error and t, the residual standard deviation, R², the
holding, cap, cash and MAX-filter counts, the bars and the powers. **No mean return, intercept, growth or comparison
is printed or written** (premise 5); :data:`FORBIDDEN_KEYS` is checked on the document before it is written.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
from collections.abc import Mapping, Sequence
from fractions import Fraction
from pathlib import Path
from typing import Any, Final

import numpy as np
import psycopg

from app.config import settings
from app.services.factor_book_path import Month
from app.services.factor_book_series import ARMS
from app.services.vw_factor_book_decisions import Formation, book_decisions
from app.services.vw_factor_book_path import value_path
from scripts.build_3609_factor_panel import read_verified_artefact, stage_b_pins
from scripts.plan_3740_step3 import (
    HISTORICAL_GRID,
    INTENDED,
    REPLICATIONS,
    ArmFit,
    PlanError,
    SetPlan,
    arm_fit,
    plan,
)
from scripts.report_3609_baselines import COSTS, FACTOR_REGRESSORS, FACTOR_UNIT
from scripts.report_3609_step2 import STAGE_A_MANIFEST_SHA256
from scripts.report_3740_step3 import KEEP, assemble_loaded, load
from scripts.run_3621_avoidance import STAGE_B_CAPTURE_SHA256, STAGE_B_MANIFEST_SHA256

PLAN_PATH: Final = Path(__file__).resolve().parents[1] / "docs/research/3740-step3-plan.json"
#: Step 0's FF5 + RF and momentum snapshots, as step 2's planner read them.
FACTOR_SNAPSHOTS: Final = (39, 40)
#: Keys that would carry a return statistic; the document may hold none of them.
FORBIDDEN_KEYS: Final = frozenset({"alpha", "mean", "mean_return", "growth", "G", "excess", "sharpe", "ir"})
SUPPORTED: Final = ("value", "GP/A", "investment")


def jsonable(obj: Any) -> Any:
    """Fractions as exact strings, tuples as lists, numpy floats as floats."""
    if isinstance(obj, Fraction):
        return f"{obj.numerator}/{obj.denominator}"
    if isinstance(obj, Mapping):
        return {str(k): jsonable(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [jsonable(v) for v in obj]
    if isinstance(obj, np.floating):
        return float(obj)
    return obj


def exposure_block(fit: ArmFit) -> dict[str, Any]:
    """Every factor loading (coefficient, NW standard error, t), the residual sd and R²; never the intercept."""
    x = fit.rows[:, :-1]
    coefficients = np.array([fit.coefficients[n] for n in FACTOR_REGRESSORS])
    # The excess return rebuilt from the fit; R² only needs its deviations, so the intercept never leaves here.
    excess = x @ coefficients + fit.coefficients["alpha"] + fit.residuals
    sse = float(fit.residuals @ fit.residuals)
    sst = float(((excess - excess.mean()) ** 2).sum())
    dof = len(fit.residuals) - x.shape[1] - 1
    return {
        "loadings": {
            n: [fit.coefficients[n], fit.standard_errors[n], fit.coefficients[n] / fit.standard_errors[n]]
            for n in FACTOR_REGRESSORS
        },
        "residual_sd": math.sqrt(sse / dof),
        "r2": 1.0 - sse / sst,
    }


def _set_block(result: SetPlan, fits: Mapping[str, ArmFit], counts: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "label": result.label,
        "intended": {f: INTENDED[f] for f in result.label.split("+")},
        "exposures": {arm: exposure_block(fits[arm]) for arm in ARMS},
        "counts": counts,
        "bars": result.bars,
        "power": result.power,
        "conjunction_bound": result.conjunction_bound,
        "passes": result.passes,
        "analytic_planned_t_and_power": result.analytic,
        "power_at_lower_bounds": result.power_at_lower_bounds,
        "refused_null_and_power": result.refused,
    }


def plan_document(
    *,
    evaluated: Sequence[tuple[SetPlan, Mapping[str, ArmFit], Mapping[str, Any]]],
    chosen: tuple[str, ...] | None,
    pins: Mapping[str, str],
    replications: int,
) -> dict[str, Any]:
    document = jsonable(
        {
            "spec": "docs/research/2026-10-10-3740-step3-vw-book.md premise 5",
            "label": "historical path 2014-10..2024-08 (stage A development, stage B reused validation); "
            "no eToro rule applies; planning figures, not a test",
            "pins": pins,
            "replications": replications,
            "cost": "base (COSTS['net'])",
            "evaluated": [_set_block(r, f, c) for r, f, c in evaluated],
            "chosen": None if chosen is None else "+".join(chosen),
            "outcome": "condition 3 cannot be powered on 24 months" if chosen is None else "set chosen",
        }
    )

    def keys(obj: Any) -> set[str]:
        if isinstance(obj, dict):
            return set(obj) | {k for v in obj.values() for k in keys(v)}
        if isinstance(obj, list):
            return {k for v in obj for k in keys(v)}
        return set()

    leaked = keys(document) & FORBIDDEN_KEYS
    if leaked:
        raise PlanError(f"the plan document would carry return statistics: {sorted(leaked)}")
    return document


def stage_b_binding(capture: bytes, digest: str, *, expected_stage_b: str) -> tuple[str, str]:
    """(stage-B manifest digest, SUB manifest digest) from step 2's capture manifest, after its digest check."""
    if hashlib.sha256(capture).hexdigest() != digest:
        raise PlanError("the capture manifest's digest is not step 2's pinned one")
    recorded = json.loads(capture)
    stage_b, sub = recorded["stage_b"]["manifest_sha256"], recorded["sub"]["manifest_sha256"]
    if stage_b != expected_stage_b:
        raise PlanError(f"the capture binds stage-B manifest {stage_b}, not {expected_stage_b}")
    return stage_b, sub


def read_factors(conn: psycopg.Connection[Any]) -> dict[str, dict[Month, float]]:
    """Every factor and RF month in one SELECT, so one statement snapshot; the panel is read from frozen files.

    The rows sit under the pinned FACTOR_SNAPSHOTS ids, and each series must cover HISTORICAL_GRID exactly,
    so RF and the regressors are aligned to the panel months and a rerun reads the same values.
    """
    rows = conn.execute(
        "SELECT series_key, observation_date, value, unit FROM reference_data_observations "
        "WHERE snapshot_id = ANY(%s) AND observation_date BETWEEN '2014-10-01' AND '2024-08-31'",
        (list(FACTOR_SNAPSHOTS),),
    ).fetchall()
    out: dict[str, dict[Month, float]] = {}
    for key, day, value, unit in rows:
        if key not in (*FACTOR_REGRESSORS, "RF"):
            continue
        if unit != FACTOR_UNIT:
            raise PlanError(f"factor {key} {day} is in {unit!r}, not {FACTOR_UNIT}")
        month = (day.year, day.month)
        series = out.setdefault(key, {})
        if month in series:
            raise PlanError(f"factor {key} repeats {month}")
        series[month] = float(value)
    for key in (*FACTOR_REGRESSORS, "RF"):
        if tuple(sorted(out.get(key, {}))) != HISTORICAL_GRID:
            raise PlanError(f"factor {key} does not cover the 119 historical months exactly")
    return out


def _counts(formations: Sequence[Formation], decisions: Any, holdings: Mapping[Month, int]) -> dict[str, Any]:
    caps = decisions.caps.values()
    held = sorted(holdings.values())
    return {
        "formations": len(formations),
        "insufficient": len(decisions.insufficient),
        "holdings_min_median_max": [held[0], held[len(held) // 2], held[-1]],
        "formations_with_cash": sum(1 for c in caps if c.cash > 0),
        "max_cash_weight": max(c.cash for c in caps),
        "formations_with_a_sector_cap": sum(1 for c in caps if c.sector_capped),
        "formations_with_a_name_cap": sum(1 for c in caps if c.name_capped),
        "max_flagged_median": sorted(len(f.max_flagged) for f in formations)[len(formations) // 2],
    }


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--stage-a", type=Path, required=True)
    parser.add_argument("--stage-b", type=Path, required=True)
    parser.add_argument("--capture", type=Path, required=True)
    parser.add_argument("--replications", type=int, default=REPLICATIONS)
    parser.add_argument("--out", type=Path, default=PLAN_PATH)
    args = parser.parse_args(argv)

    stage_b_sha, sub_sha = stage_b_binding(
        args.capture.read_bytes(), STAGE_B_CAPTURE_SHA256, expected_stage_b=STAGE_B_MANIFEST_SHA256
    )
    stages = (
        read_verified_artefact(args.stage_a, STAGE_A_MANIFEST_SHA256, keep=KEEP),
        read_verified_artefact(args.stage_b, stage_b_sha, pins=stage_b_pins(sub_sha), keep=KEEP),
    )
    with psycopg.connect(settings.database_url) as conn:
        factors = read_factors(conn)
    loaded = [load(verified) for verified in stages]

    counts: dict[tuple[str, ...], dict[str, Any]] = {}
    fits_cache: dict[tuple[str, ...], dict[str, ArmFit]] = {}

    def fits_for(chosen: tuple[str, ...]) -> Mapping[str, ArmFit]:
        formations = [f for stage in loaded for f in assemble_loaded(stage, chosen)]
        decisions = book_decisions(formations)
        if decisions.insufficient:
            raise PlanError(f"{len(decisions.insufficient)} INSUFFICIENT formations, first {decisions.insufficient[0]}")
        fits: dict[str, ArmFit] = {}
        holdings: Mapping[Month, int] = {}
        for arm in ARMS:
            path = value_path(decisions.steps, arm=arm, cost_multiplier=COSTS["net"])
            months = tuple(sorted(path.returns))
            fits[arm] = arm_fit(path.returns, factors, months)
            holdings = path.holdings
        counts[chosen] = _counts(formations, decisions, holdings)
        fits_cache[chosen] = fits
        print(f"fitted {'+'.join(chosen)}", flush=True)
        return fits

    result = plan(SUPPORTED, fits_for, args.replications)
    document = plan_document(
        evaluated=[
            (r, fits_cache[tuple(r.label.split("+"))], counts[tuple(r.label.split("+"))]) for r in result.evaluated
        ],
        chosen=result.chosen,
        pins={
            "stage_a_manifest_sha256": STAGE_A_MANIFEST_SHA256,
            "stage_b_capture_sha256": STAGE_B_CAPTURE_SHA256,
            "stage_b_manifest_sha256": stage_b_sha,
            "sub_manifest_sha256": sub_sha,
            "factor_snapshots": ",".join(str(s) for s in FACTOR_SNAPSHOTS),
            "planner_sha256": hashlib.sha256(Path(__file__).with_name("plan_3740_step3.py").read_bytes()).hexdigest(),
        },
        replications=args.replications,
    )
    args.out.write_text(json.dumps(document, indent=1) + "\n")
    print(json.dumps({"chosen": document["chosen"], "evaluated": [e["label"] for e in document["evaluated"]]}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
