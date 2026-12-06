"""#4077 — scripts/ci_lint_gate.sh runs CI's `lint` job, minus the database.

A crew push never runs `.githooks/pre-push`, so the hub runs this script as a
check instead. These tests pin that it stays the same list as the CI job:
same lints in the same order, and the fast pytest tier it exists to run.

Pure file reads — no DB, no network, no subprocess.
"""

from __future__ import annotations

import re
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
GATE = REPO_ROOT / "scripts" / "ci_lint_gate.sh"
CI = REPO_ROOT / ".github" / "workflows" / "ci.yml"

_LINT_RE = re.compile(r"bash scripts/(check_[a-z0-9_]+\.sh)")


def _lint_job(ci_text: str) -> str:
    start = ci_text.index("\n  lint:\n")
    end = ci_text.index("\n  supply-chain:\n")
    return ci_text[start:end]


def _lints(text: str) -> list[str]:
    return _LINT_RE.findall(text)


def test_gate_runs_the_ci_lints_in_ci_order() -> None:
    gate = _lints(GATE.read_text(encoding="utf-8"))
    ci = _lints(_lint_job(CI.read_text(encoding="utf-8")))
    assert gate == ci, "scripts/ci_lint_gate.sh must run the lint job's check_*.sh scripts in its order"


def test_gate_runs_the_python_checks_before_the_lints() -> None:
    gate = GATE.read_text(encoding="utf-8")
    ruff = gate.index("uv run ruff check .")
    fmt = gate.index("uv run ruff format --check .")
    pyright = gate.index("uv run pyright")
    first_lint = gate.index("\nbash scripts/check_")
    assert ruff < fmt < pyright < first_lint


def test_gate_ends_with_the_fast_pytest_tier_on_two_workers() -> None:
    gate = GATE.read_text(encoding="utf-8")
    pytest_lines = [line for line in gate.splitlines() if line.startswith("uv run pytest")]
    assert pytest_lines == ['uv run pytest -m "not db" -n "${PYTEST_WORKERS}" --tb=short -q']
    assert 'PYTEST_WORKERS="${CI_LINT_GATE_PYTEST_WORKERS:-2}"' in gate
    assert gate.rindex("uv run pytest") > gate.rindex("\nbash scripts/check_")
