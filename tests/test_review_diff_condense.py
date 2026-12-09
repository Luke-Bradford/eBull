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


def test_minified_one_line_data_file_is_summarised_by_chars() -> None:
    blob = '{"k": "' + "x" * 5000 + '"}'
    data = _block("docs/research/min.json", [blob])
    out = rdc.condense_diff(data, max_data_lines=10, max_data_chars=1000)
    assert "docs/research/min.json" in out
    assert "1 lines added" in out
    assert "xxxxx" not in out


def test_deleting_a_big_data_file_is_summarised_not_too_large() -> None:
    rows = [f'  "k{i}": {i},' for i in range(50)]
    body = "".join(f"-{r}\n" for r in rows)
    deleted = (
        "diff --git a/docs/research/out.json b/docs/research/out.json\ndeleted file mode 100644\n"
        f"index 1111111..0000000\n--- a/docs/research/out.json\n+++ /dev/null\n@@ -1,50 +0,0 @@\n{body}"
    )
    out = rdc.condense_diff(deleted, max_data_lines=10, max_chars=1000)
    assert "50 lines removed" in out
    assert '"k49"' not in out


def test_quoted_path_data_block_is_summarised() -> None:
    rows = [f'  "k{i}": {i},' for i in range(50)]
    path = 'docs/research/caf\\303\\251 "x".json'
    body = "".join(f"+{r}\n" for r in rows)
    data = (
        f'diff --git "a/{path}" "b/{path}"\nnew file mode 100644\nindex 0000000..1111111\n'
        f'--- /dev/null\n+++ "b/{path}"\n@@ -0,0 +1,50 @@\n{body}'
    )
    code = _block("app/x.py", ["def f():", "    return 1"])
    out = rdc.condense_diff(data + code, max_data_lines=10)
    assert "50 lines added" in out
    assert '"k49"' not in out
    assert code in out


def test_changed_lines_starting_with_plus_or_minus_markers_still_count() -> None:
    rows = ["+ x", "- y"] * 10
    data = _block("docs/research/out.json", rows)  # added lines "++ x" and "+- y"
    out = rdc.condense_diff(data, max_data_lines=15)
    assert "20 lines added" in out


def test_carriage_return_inside_a_line_does_not_split_it() -> None:
    data = _block("docs/research/out.json", ["a\rb\x0bc"] * 3)
    assert rdc.condense_diff(data, max_data_lines=10) == data


def test_pure_deletion_hashes_the_removed_lines() -> None:
    rows = [f'  "k{i}": {i},' for i in range(50)]
    body = "".join(f"-{r}\n" for r in rows)
    deleted = (
        "diff --git a/docs/research/out.json b/docs/research/out.json\ndeleted file mode 100644\n"
        f"index 1111111..0000000\n--- a/docs/research/out.json\n+++ /dev/null\n@@ -1,50 +0,0 @@\n{body}"
    )
    out = rdc.condense_diff(deleted, max_data_lines=10)
    assert hashlib.sha256(("\n".join(rows) + "\n").encode()).hexdigest() in out
    assert "sha256 of removed lines" in out


def test_path_containing_b_slash_keeps_its_own_extension() -> None:
    assert rdc._new_path("diff --git a/dir b/x.json b/dir b/x.json") == "dir b/x.json"
    assert rdc._new_path("diff --git a/old.txt b/new.json") == "new.json"  # rename: sides differ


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


def test_main_condenses_every_file_and_limits_their_combined_size(tmp_path: Path) -> None:
    rows = [f'  "k{i}": {i},' for i in range(3000)]
    full = tmp_path / "pr.diff"
    incremental = tmp_path / "incremental.diff"
    full.write_text(_block("docs/research/out.json", rows) + _block("app/x.py", ["y = 1"]))
    incremental.write_text(_block("docs/research/out.json", rows))
    assert rdc.main(["review_diff_condense.py", str(full), str(incremental)]) == 0
    for path in (full, incremental):
        text = path.read_text()
        assert "generated data file omitted from review: docs/research/out.json, 3000 lines added" in text
        assert '"k2999"' not in text


def test_combined_size_over_the_limit_raises_split_the_pr() -> None:
    half = _block("app/big.py", ["x = 1" * 20] * 10)
    with pytest.raises(rdc.DiffTooLarge, match="split the PR"):
        rdc.condense_diffs([half, half], max_data_lines=10, max_chars=len(half) + 10)


def test_workflow_condenses_the_incremental_diff_too() -> None:
    wf = yaml.safe_load(WORKFLOW_PATH.read_text())
    steps = wf["jobs"]["review"]["steps"]
    runs = [s.get("run", "") for s in steps]
    condense = next(i for i, r in enumerate(runs) if "review_diff_condense.py" in r)
    incremental = next(i for i, r in enumerate(runs) if "> incremental.diff" in r)
    assert "incremental.diff" in runs[condense]
    assert incremental < condense
