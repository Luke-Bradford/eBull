"""#3616 slice 3d-4a part B2: ``GET /budget`` returns the whole tax reserve (spec Design 7, Consumers).

The handler is called directly with ``compute_budget_state`` and the snapshot replaced, so no database is needed.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from fastapi import HTTPException

from app.api.budget import get_budget
from app.services.budget import BudgetConfigCorrupt, BudgetState, FxRateUnavailable
from tests.fixtures.tax_reserve import make_reserve, make_state


@contextmanager
def _computed(result: BudgetState | Exception) -> Iterator[MagicMock]:
    compute = MagicMock()
    if isinstance(result, Exception):
        compute.side_effect = result
    else:
        compute.return_value = result
    with patch("app.api.budget.snapshot_read") as snap, patch("app.api.budget.compute_budget_state", compute):
        yield snap


def _get(result: BudgetState | Exception) -> dict[str, Any]:
    with _computed(result) as snap:
        body = get_budget(conn=MagicMock())
        snap.assert_called_once()  # the reserve reads one snapshot of the effective run
    return json.loads(body.model_dump_json())


def test_incomplete_reserve_is_returned_whole() -> None:
    out = _get(make_state(make_reserve("incomplete", "120")))
    assert (out["estimated_tax_gbp"], out["estimated_tax_usd"], out["available_for_deployment"]) == (
        120.0,
        150.0,
        9000.0,
    )
    assert out["conversion_diagnostic"] is None
    reserve = out["tax_reserve"]
    assert (reserve["status"], reserve["reason"], reserve["scenario"], reserve["matching_run_id"]) == (
        "incomplete",
        None,
        "higher",
        8,
    )
    # Every GBP amount inside the reserve is an exact decimal string.
    assert reserve["total_gbp"] == "120"
    assert reserve["years"] == [
        {"tax_year": "2026/27", "cgt_gbp": "120", "income_buffer_gbp": "0", "total_gbp": "120", "complete": True}
    ]
    assert [f["code"] for f in reserve["flags"]] == ["dividends_not_computed"]
    assert reserve["labels"] == ["demo", "account_only_hypothetical"]
    assert reserve["figure_class"] == "provisional"
    # Definitions, not bare ids.
    assert set(reserve["assumption_definitions"]) == set(reserve["assumption_ids"])
    assert all(len(text) > 10 for text in reserve["assumption_definitions"].values())


def test_unavailable_reserve_has_null_amounts_and_its_reason() -> None:
    reserve = make_reserve("unavailable", reason="year_unsupported", reason_years=("2022/23",))
    out = _get(make_state(reserve, usd=None))
    assert (out["estimated_tax_gbp"], out["estimated_tax_usd"], out["available_for_deployment"]) == (None, None, None)
    assert out["tax_reserve"]["status"] == "unavailable"
    assert out["tax_reserve"]["reason"] == "year_unsupported"
    assert out["tax_reserve"]["reason_years"] == ["2022/23"]
    assert (out["tax_reserve"]["total_gbp"], out["tax_reserve"]["years"]) == (None, [])
    assert out["conversion_diagnostic"] is None  # nothing to convert: not a conversion failure


def test_a_missing_fx_rate_keeps_the_reserve_and_reports_the_diagnostic() -> None:
    reserve = make_reserve("incomplete", "120")
    state = make_state(reserve, usd=None, diagnostic="fx_rate_unavailable")
    out = _get(FxRateUnavailable("no rate", reserve, state))
    assert out["tax_reserve"]["total_gbp"] == "120"
    assert out["estimated_tax_gbp"] == 120.0
    assert (out["estimated_tax_usd"], out["available_for_deployment"]) == (None, None)
    assert out["conversion_diagnostic"] == "fx_rate_unavailable"
    assert out["cash_balance"] == 10000.0


def test_corrupt_config_is_still_a_503() -> None:
    with _computed(BudgetConfigCorrupt("gone")), pytest.raises(HTTPException) as exc:
        get_budget(conn=MagicMock())
    assert exc.value.status_code == 503
