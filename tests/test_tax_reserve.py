"""#3616 slice 3d-4a part B2: ``tax_reserve`` statuses, precedence and serialisation (spec Design 7, Test 10).

No database: ``resolve_tax_run`` and ``read_tax_run`` are replaced by a fixed resolution and run, so each case
states its own figures.
"""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from typing import Any
from unittest.mock import MagicMock

import pytest

from app.services import tax_view_reader
from app.services.tax_matching import EffectiveMatching, TaxRunResolution
from app.services.tax_view_reader import TaxRunData, reserve_json, tax_reserve
from app.services.tax_year_view import RunRows
from tests.test_tax_year_view import _fund, _rows, _share

D = Decimal
CURRENT = "2026/27"


def _data(rows: RunRows) -> TaxRunData:
    return TaxRunData(
        matching_run_id=8,
        evidence_run_id=3,
        matching_policy_id="m",
        class_policy_id="c",
        character_policy_id="ch",
        rows=rows,
        symbols={},
        share_details=(),
        fund_details=(),
        holdings=(),
    )


def _patch(
    monkeypatch: pytest.MonkeyPatch,
    *,
    rows: RunRows | None = None,
    environment: str | None = "demo",
    reason: Any = None,
) -> None:
    run = None if rows is None else EffectiveMatching(8, 3)
    resolution = TaxRunResolution(environment, run, reason if run is None else None)
    data = None if rows is None else _data(rows)
    monkeypatch.setattr(tax_view_reader, "resolve_tax_run", lambda conn: resolution)
    monkeypatch.setattr(tax_view_reader, "read_tax_run", lambda conn, res: data)
    monkeypatch.setattr(tax_view_reader, "current_tax_year", lambda: CURRENT)


def test_incomplete_reserve_of_one_year(monkeypatch: pytest.MonkeyPatch) -> None:
    # 3,500 - 3,000 AEA = 500 * 24% = 120 GBP; no income lines.
    _patch(monkeypatch, rows=_rows(share_disposals=(_share("3500"),)))
    r = tax_reserve(MagicMock(), "higher", etoro_env="demo")
    assert (r.status, r.reason, r.matching_run_id, r.scenario) == ("incomplete", None, 8, "higher")
    assert r.total_gbp == D(120)
    assert [(y.tax_year, y.cgt_gbp, y.income_buffer_gbp, y.total_gbp) for y in r.years] == [
        ("2026/27", D(120), D(0), D(120))
    ]
    assert r.figure_class == "provisional"
    assert "dividends_not_computed" in {f.code for f in r.flags}
    assert r.labels == ("demo", "account_only_hypothetical")


def test_basic_scenario_uses_the_basic_rate(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch(monkeypatch, rows=_rows(share_disposals=(_share("3500"),)))
    # 500 * 18% = 90.
    assert tax_reserve(MagicMock(), "basic", etoro_env="demo").total_gbp == D(90)


def test_run_with_no_disposal_is_incomplete_with_zero(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch(monkeypatch, rows=_rows())
    r = tax_reserve(MagicMock(), "higher", etoro_env="demo")
    assert (r.status, r.years, r.total_gbp) == ("incomplete", (), D(0))


def test_income_lines_are_reserved_whole(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch(monkeypatch, rows=_rows(fund_disposals=(_fund("offshore_income_gain", "100"),)))
    r = tax_reserve(MagicMock(), "higher", etoro_env="demo")
    assert (r.years[0].cgt_gbp, r.years[0].income_buffer_gbp, r.total_gbp) == (D(0), D(100), D(100))


@pytest.mark.parametrize(
    ("environment", "etoro_env", "reason", "expected"),
    [
        # Precedence: the environment mismatch is reported before a non-demo scope, before no run.
        ("real", "demo", "ledger_scope_not_demo", "environment_mismatch"),
        ("real", "real", "ledger_scope_not_demo", "ledger_scope_not_demo"),
        ("demo", "demo", "no_effective_run", "no_effective_run"),
        (None, "demo", "no_effective_run", "no_effective_run"),
    ],
)
def test_unavailable_reasons_and_precedence(
    monkeypatch: pytest.MonkeyPatch, environment: str | None, etoro_env: str, reason: str, expected: str
) -> None:
    _patch(monkeypatch, rows=None, environment=environment, reason=reason)
    r = tax_reserve(MagicMock(), "higher", etoro_env=etoro_env)
    assert (r.status, r.reason, r.total_gbp, r.years, r.matching_run_id) == ("unavailable", expected, None, (), None)


def test_year_unsupported_names_its_years(monkeypatch: pytest.MonkeyPatch) -> None:
    rows = _rows(share_disposals=(_share("5", uk_date=date(2023, 5, 1)), _share("5", uk_date=date(2022, 5, 1), sid=2)))
    _patch(monkeypatch, rows=rows)
    r = tax_reserve(MagicMock(), "higher", etoro_env="demo")
    assert (r.status, r.reason, r.reason_years, r.total_gbp) == (
        "unavailable",
        "year_unsupported",
        ("2022/23", "2023/24"),
        None,
    )
    assert r.matching_run_id == 8


def test_json_carries_exact_decimal_strings_and_flag_years(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch(monkeypatch, rows=_rows(fund_disposals=(_fund("oig_or_capital_unresolved", "1.10443720572584"),)))
    out = reserve_json(tax_reserve(MagicMock(), "higher", etoro_env="demo"))
    assert out["status"] == "incomplete"
    assert out["total_gbp"] == "1.10443720572584"
    assert out["years"][0]["income_buffer_gbp"] == "1.10443720572584"
    assert out["figure_class"] == "provisional"
    assert all(isinstance(f["rows"], list) for f in out["flags"])
    assert set(out["assumption_ids"]) <= set(out["assumption_definitions"])


def test_json_of_an_unavailable_reserve_has_no_amounts(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch(monkeypatch, rows=None, reason="no_effective_run")
    out = reserve_json(tax_reserve(MagicMock(), "basic", etoro_env="demo"))
    assert (out["status"], out["reason"], out["total_gbp"], out["years"], out["flags"]) == (
        "unavailable",
        "no_effective_run",
        None,
        [],
        [],
    )
