"""#3740 slice 3: the planning run's glue, on synthetic fits and a synthetic capture manifest only."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterator
from fractions import Fraction
from typing import Any

import numpy as np
import pytest

from app.services.factor_book_path import Month, next_month
from scripts.plan_3740_step3 import HISTORICAL_MONTHS, PlanError, arm_fit, plan_set
from scripts.report_3609_baselines import FACTOR_REGRESSORS
from scripts.run_3740_step3_planning import (
    FORBIDDEN_KEYS,
    exposure_block,
    jsonable,
    plan_document,
    stage_b_binding,
)

COLUMNS = (*FACTOR_REGRESSORS, "RF")


def _fit(seed: int = 0) -> Any:
    rng = np.random.default_rng(seed)
    months: list[Month] = [(2014, 10)]
    while len(months) < HISTORICAL_MONTHS:
        months.append(next_month(months[-1]))
    factors = {n: dict(zip(months, rng.normal(0.0, 0.03, len(months)).tolist(), strict=True)) for n in COLUMNS}
    returns = {
        m: factors["RF"][m] + 0.9 * factors["Mkt-RF"][m] + 0.5 * factors["HML"][m] + rng.normal(0.0, 0.01)
        for m in months
    }
    return arm_fit(returns, factors, months)


def _keys(obj: Any) -> Iterator[str]:
    if isinstance(obj, dict):
        for k, v in obj.items():
            yield str(k)
            yield from _keys(v)
    elif isinstance(obj, list):
        for v in obj:
            yield from _keys(v)


def test_the_exposure_block_prints_loadings_but_no_intercept() -> None:
    block = exposure_block(_fit())
    assert set(block["loadings"]) == set(FACTOR_REGRESSORS)
    assert "alpha" not in block["loadings"]
    coefficient, se, t = block["loadings"]["HML"]
    assert t == pytest.approx(coefficient / se)
    assert 0.0 < block["r2"] < 1.0
    assert block["residual_sd"] > 0.0


def test_the_plan_document_holds_no_return_statistic_anywhere() -> None:
    fits = {"best_case": _fit(1), "worst_case": _fit(2)}
    result = plan_set(fits, ("value",), replications=40)
    document = plan_document(
        evaluated=[(result, fits, {"formations": 119})],
        chosen=None,
        pins={"stage_a_manifest_sha256": "a" * 64},
        replications=40,
    )
    keys = set(_keys(document))
    assert not keys & FORBIDDEN_KEYS
    assert document["chosen"] is None
    assert document["evaluated"][0]["label"] == "value"
    json.dumps(document)


def test_fractions_become_exact_strings_and_floats_stay_floats() -> None:
    assert jsonable({"p": Fraction(1, 3), "x": [1.5, (2, 3)]}) == {"p": "1/3", "x": [1.5, [2, 3]]}


def test_stage_b_binding_reads_the_artefact_and_sub_pins_from_a_capture_whose_digest_matches() -> None:
    capture = json.dumps(
        {
            "schema": "x",
            "stage_b": {"artefact": "/elsewhere/stageB", "manifest_sha256": "b" * 64},
            "sub": {"artefact": "/elsewhere/sub", "manifest_sha256": "c" * 64},
        }
    ).encode()
    digest = hashlib.sha256(capture).hexdigest()
    assert stage_b_binding(capture, digest, expected_stage_b="b" * 64) == ("b" * 64, "c" * 64)
    with pytest.raises(PlanError, match="digest"):
        stage_b_binding(capture, "0" * 64, expected_stage_b="b" * 64)
    with pytest.raises(PlanError, match="stage-B"):
        stage_b_binding(capture, digest, expected_stage_b="d" * 64)
