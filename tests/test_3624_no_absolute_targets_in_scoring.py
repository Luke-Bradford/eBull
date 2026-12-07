"""#3624 — no absolute LLM price target enters the scoring model.

Lineage pin: ``app/services/scoring.py`` neither selects a per-share target
column from ``theses`` nor passes one into a family function. Absolute targets
are uninformative (Bradshaw, Brown & Huang 2013; Levy 2024); the memo keeps
them for display only. See docs/research/2026-10-06-3624-llm-research-component.md §1.
"""

from __future__ import annotations

import ast
import inspect
from pathlib import Path

from app.services import scoring

#: Every per-share target field the theses / fair-value-band tables carry.
_TARGET_FIELDS = frozenset({"base_value", "bear_value", "bull_value", "price_target_mean", "target_mean"})

_SCORING_SRC = Path(scoring.__file__).read_text(encoding="utf-8")


def test_value_score_takes_no_target_argument() -> None:
    params = set(inspect.signature(scoring._value_score).parameters)
    assert not params & _TARGET_FIELDS


def test_scoring_reads_no_target_column() -> None:
    """No SQL string and no row subscript in scoring.py names a target field."""
    tree = ast.parse(_SCORING_SRC)
    docstrings = {
        id(node.body[0].value)
        for node in ast.walk(tree)
        if isinstance(node, (ast.Module, ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef))
        and node.body
        and isinstance(node.body[0], ast.Expr)
        and isinstance(node.body[0].value, ast.Constant)
    }
    offenders = [
        (node.lineno, field)
        for node in ast.walk(tree)
        if isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) not in docstrings
        for field in _TARGET_FIELDS
        if field in node.value
    ]
    assert offenders == []


def test_thesis_fed_families_exclude_value() -> None:
    assert "value" not in scoring.THESIS_FAMILIES


def test_every_value_branch_writes_the_3624_marker() -> None:
    """Every return path of ``_value_score`` carries "fundamentals only", so the ablation reader never
    counts a #3624 row (missing price, no components, or scored) as a pre-#3624 thesis-targets row."""
    from app.services import ranking_ablation_reader as reader

    cases = [
        scoring._value_score(None),
        scoring._value_score(0.0, thesis_stance="avoid"),
        scoring._value_score(100.0),
        scoring._value_score(100.0, pe_ratio=15.0, fcf_yield=0.05, thesis_stance="buy"),
    ]
    for _, notes in cases:
        assert reader.value_branch("; ".join(notes)) == "fundamentals_only", notes
