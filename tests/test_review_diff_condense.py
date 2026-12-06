"""#3791: a PR carrying big committed data outputs must not blow the review prompt's token limit."""

from __future__ import annotations

import hashlib
from pathlib import Path

import pytest
import yaml

from scripts import review_diff_condense as rdc

WORKFLOW_PATH = Path(__file__).resolve().parents[1] / ".github" / "workflows" / "claude-review.yml"


def _block(path: str, added: list[str]) -> str:
    body = "".join(f"+{line}\n" for line in added)
    return (
        f"diff --git a/{path} b/{path}\nnew file mode 100644\nindex 0000000..1111111\n"
        f"--- /dev/null\n+++ b/{path}\n@@ -0,0 +1,{len(added)} @@\n{body}"
    )


def test_large_data_file_is_summarised_with_path_lines_and_sha() -> None:
    rows = [f'  "k{i}": {i},' for i in range(50)]
    data = _block("docs/research/out.json", rows)
    code = _block("app/x.py", ["def f():", "    return 1"])
    out = rdc.condense_diff(data + code, max_data_lines=10)
    sha = hashlib.sha256(("\n".join(rows) + "\n").encode()).hexdigest()
    assert "docs/research/out.json" in out
    assert "50 lines" in out
    assert sha in out
    assert '"k49"' not in out
    # the code hunk survives verbatim
    assert code in out


def test_small_data_file_and_code_are_kept_whole() -> None:
    small = _block("docs/research/small.json", ['{"a": 1}'])
    big_code = _block("app/big.py", [f"x{i} = {i}" for i in range(500)])
    diff = small + big_code
    assert rdc.condense_diff(diff, max_data_lines=10) == diff


def test_non_data_extension_is_never_summarised() -> None:
    big_md = _block("docs/spec.md", [f"line {i}" for i in range(500)])
    assert rdc.condense_diff(big_md, max_data_lines=10) == big_md


def test_too_large_after_condensing_raises_actionable_error() -> None:
    code = _block("app/big.py", ["x = 1" * 50] * 400)
    with pytest.raises(rdc.DiffTooLarge, match="split the PR"):
        rdc.condense_diff(code, max_data_lines=10, max_chars=1000)


def test_workflow_runs_the_condenser_before_building_the_prompt() -> None:
    wf = yaml.safe_load(WORKFLOW_PATH.read_text())
    steps = wf["jobs"]["review"]["steps"]
    runs = [s.get("run", "") for s in steps]
    idx = next(i for i, r in enumerate(runs) if "review_diff_condense.py" in r)
    build = next(i for i, r in enumerate(runs) if "build_prompt.py" in r)
    assert idx < build
