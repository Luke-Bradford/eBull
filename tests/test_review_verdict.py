"""#3613 item 1: the review check's verdict parse (a copy of safe_merge's ``review_verdict``)."""

from __future__ import annotations

import io
from pathlib import Path
from typing import Any, cast

import pytest
import yaml

from scripts import review_verdict as rv

WORKFLOW_PATH = Path(__file__).resolve().parents[1] / ".github" / "workflows" / "claude-review.yml"

APPROVE = "### [NITPICK] — optional\n`a.py:1` — tidy.\n\n### Verdict\n**APPROVE** — all prior findings resolved.\n"


@pytest.mark.parametrize(
    ("body", "verdict"),
    [
        (APPROVE, "approve"),
        ("### Verdict\nAPPROVE\n", "approve"),
        ("Verdict: **APPROVE** — fine.\n", "approve"),
        ("**Verdict:** APPROVE\n", "approve"),
        ("### Verdict\n**REQUEST CHANGES** — one prior finding OPEN.\n", "block"),
        ("### [BLOCKING] — must fix before merge\n`a.py:1` — wrong.\n\n### Verdict\n**APPROVE**\n", "block"),
        ("### Verdict\n**NEEDS DISCUSSION** — scope.\n", "none"),
        # First-round shape that once lacked the header (10-03 #3599): no marker, no verdict.
        ("**APPROVE** — no confirmed problems.\n", "none"),
        ("### Verdict\nCannot **APPROVE** until the test lands.\n", "none"),
        ("Verdict only covers the diff.\n\n### Verdict\n**REQUEST CHANGES**\n", "block"),
        # The last marker wins: a later verdict closes the review.
        ("### Verdict\n**REQUEST CHANGES**\n\n### Verdict\n**APPROVE**\n", "approve"),
        # A prior-findings line naming a blocking item without the header tag does not block.
        ("### Prior findings\n- `a.py` blocking-class issue: RESOLVED.\n\n### Verdict\n**APPROVE**\n", "approve"),
        # The verdict section ends at the next heading.
        ("### Verdict\n\n### Notes\nAPPROVE\n", "none"),
    ],
)
def test_verdicts(body: str, verdict: str) -> None:
    assert rv.review_verdict(body) == verdict


@pytest.mark.parametrize(("body", "code"), [(APPROVE, 0), ("### Verdict\n**REQUEST CHANGES**\n", 1), ("", 1)])
def test_exit_code_is_zero_only_for_approve(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], body: str, code: int
) -> None:
    monkeypatch.setattr("sys.stdin", io.StringIO(body))
    assert rv.main() == code
    assert capsys.readouterr().out.strip() == rv.review_verdict(body)


def test_the_review_job_gates_on_this_script_for_every_reviewed_pr() -> None:
    workflow = cast(dict[str, Any], yaml.safe_load(WORKFLOW_PATH.read_text()))
    job = cast(dict[str, Any], workflow["jobs"]["review"])
    steps = cast(list[dict[str, Any]], job["steps"])
    names = [step.get("name") for step in steps]
    # #4020: the job has its own name, so the required `review` check is only the posted one.
    assert job["name"] != "review"
    assert job["permissions"]["checks"] == "write"
    gate = steps[names.index("Read the review verdict")]
    assert "python3 scripts/review_verdict.py < review.txt" in gate["run"]
    # Anything but APPROVE becomes action_required, which blocks the merge without a failed run.
    assert "conclusion=success" in gate["run"]
    assert "conclusion=action_required" in gate["run"]
    assert "exit 1" not in gate["run"]
    # Runs whenever a review was produced, i.e. under the same condition as the posting step, and after it.
    post = steps[names.index("Post review comment")]
    assert gate["if"] == post["if"]
    assert names.index("Read the review verdict") > names.index("Post review comment")
    # Inserted after the truncation step without taking its trailing stop_reason echo (PR #3669 review).
    truncated = steps[names.index("Fail workflow on truncated review")]
    assert truncated["run"].rstrip().endswith('echo "stop_reason=$STOP_REASON"')
    assert "STOP_REASON" not in gate["run"]
    # The required `review` check is always posted last, from the verdict; failure when none was reached.
    check = steps[names.index("Post the review check")]
    # Not always(): a cancelled run must not post a false failure (PR #4065 review).
    assert check["if"] == "${{ !cancelled() }}"
    assert names.index("Post the review check") == len(steps) - 1
    assert "-f name=review" in check["run"]
    assert "steps.verdict.outputs.conclusion" in check["env"]["CONCLUSION"]
    assert "CONCLUSION=failure" in check["run"]


def test_the_review_job_condenses_both_diffs_from_the_base_branch_before_the_prompt() -> None:
    """#3791: large data hunks are summarised before the prompt is built, by the base branch's script."""
    workflow = cast(dict[str, Any], yaml.safe_load(WORKFLOW_PATH.read_text()))
    steps = cast(list[dict[str, Any]], workflow["jobs"]["review"]["steps"])
    names = [step.get("name") for step in steps]
    condense = steps[names.index("Condense large data hunks in the diff")]
    run = condense["run"]
    # Skipped for doc-only PRs, like the other diff steps.
    assert condense["if"] == "steps.docs_only.outputs.docs_only != 'true'"
    # After both diffs exist, before the prompt is built.
    assert names.index("Condense large data hunks in the diff") > names.index(
        "Get incremental diff (changes since last push)"
    )
    assert names.index("Condense large data hunks in the diff") < names.index("Build request body")
    # Read from the base branch, never the PR's own copy.
    assert "origin/$BASE_REF:scripts/review_diff_condense.py" in run
    assert "python3 scripts/review_diff_condense.py" not in run
    # One call over both files, so the size limit covers their sum.
    assert 'condense.py" pr.diff incremental.diff' in run
    # An unfetched base ref fails loudly instead of passing as "script missing".
    assert 'git rev-parse --verify --quiet "origin/$BASE_REF"' in run
    assert "2>/dev/null" not in run
