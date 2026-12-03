"""The P0 back-off audit pairs a blocked-queue run against PRs CREATED in its window.

#3277: the first version matched PR wording in the run's own prose, so a run that
backed off correctly and merely mentioned an older PR read as a violation, and a
violation phrased unusually slipped past. The PR activity half now comes from the
GitHub API, not the verdict text. `gh` is a stub on PATH here.
"""

from __future__ import annotations

import json
import os
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[1]
SCRIPT = REPO / "scripts" / "audit_loop_discipline.sh"

_STUB = """#!/usr/bin/env bash
echo "$*" >> "$STUB_LOG"
case "$*" in
  *"--state all"*)
    [ "${STUB_WINDOW_RC:-0}" != "0" ] && exit "$STUB_WINDOW_RC"
    printf '%s' "${STUB_WINDOW_OUT:-}"; exit 0 ;;
  *"api "*) echo '[]'; exit 0 ;;
esac
exit 0
"""


def _write_iteration(state: Path, start: datetime, verdict: str, *, duration: bool = True) -> None:
    name = f"iteration-{start.strftime('%Y%m%dT%H%M%SZ')}-1.log"
    event: dict[str, object] = {"type": "result", "result": verdict}
    if duration:
        event["duration_ms"] = 600_000
    (state / name).write_text(json.dumps(event, separators=(",", ":")) + "\n")


def _run(tmp_path: Path, verdict: str, *, window_out: str = "", window_rc: int = 0, duration: bool = True):
    state = tmp_path / "state"
    state.mkdir()
    _write_iteration(state, datetime.now(UTC) - timedelta(hours=2), verdict, duration=duration)
    bindir = tmp_path / "bin"
    bindir.mkdir()
    gh = bindir / "gh"
    gh.write_text(_STUB)
    gh.chmod(0o755)
    log = tmp_path / "gh.log"
    log.write_text("")
    env = {
        **os.environ,
        "PATH": f"{bindir}{os.pathsep}{os.environ['PATH']}",
        "TA_LOOP_STATE": str(state),
        "STUB_LOG": str(log),
        "STUB_WINDOW_OUT": window_out,
        "STUB_WINDOW_RC": str(window_rc),
    }
    proc = subprocess.run(["bash", str(SCRIPT), "7"], env=env, capture_output=True, text=True, check=False)
    return proc, log.read_text()


pytestmark = pytest.mark.skipif(
    subprocess.run(["which", "jq"], capture_output=True).returncode != 0,
    reason="jq not installed",
)


def test_prose_mention_of_an_old_pr_is_not_a_contradiction(tmp_path: Path) -> None:
    proc, _ = _run(
        tmp_path,
        "Queue blocked; backed off. Last week I merged `#3100`, nothing to do now.",
        window_out="",
    )
    assert "CONTRADICTION" not in proc.stdout, proc.stdout
    assert proc.returncode == 0, proc.stdout


def test_pr_created_in_window_is_a_contradiction_whatever_the_wording(tmp_path: Path) -> None:
    proc, _ = _run(
        tmp_path,
        "Queue blocked, so I shipped a small cleanup instead.",
        window_out="4242\n",
    )
    assert "CONTRADICTION" in proc.stdout, proc.stdout
    assert "4242" in proc.stdout
    assert proc.returncode == 1


def test_gh_failure_on_a_flagged_run_is_unchecked_not_clean(tmp_path: Path) -> None:
    proc, _ = _run(tmp_path, "Queue blocked; backed off.", window_rc=1)
    assert "CONTRADICTION" not in proc.stdout
    assert "UNCHECKED" in proc.stdout, proc.stdout
    assert proc.returncode == 3, proc.stdout


def test_unblocked_run_makes_no_window_call(tmp_path: Path) -> None:
    proc, calls = _run(tmp_path, "Picked a ticket and opened PR 99.", window_out="99\n")
    assert "--state all" not in calls
    assert "CONTRADICTION" not in proc.stdout
    assert proc.returncode == 0, proc.stdout


def test_missing_duration_falls_back_to_log_mtime_window(tmp_path: Path) -> None:
    proc, calls = _run(tmp_path, "Queue blocked; backed off.", window_out="7\n", duration=False)
    assert "UNCHECKED" not in proc.stdout, proc.stdout
    assert "CONTRADICTION" in proc.stdout, proc.stdout
    assert "created:" in calls


def test_window_end_is_start_plus_duration_ms(tmp_path: Path) -> None:
    """Pins the primary path: with duration_ms present the range is start..start+duration.

    The log mtime is ~2h after the start, so a dead duration_ms read (silent mtime
    fallback) would produce a different end bound.
    """
    start = (datetime.now(UTC) - timedelta(hours=2)).replace(microsecond=0)
    state = tmp_path / "state"
    state.mkdir()
    _write_iteration(state, start, "Queue blocked; backed off.")
    bindir = tmp_path / "bin"
    bindir.mkdir()
    gh = bindir / "gh"
    gh.write_text(_STUB)
    gh.chmod(0o755)
    log = tmp_path / "gh.log"
    log.write_text("")
    env = {
        **os.environ,
        "PATH": f"{bindir}{os.pathsep}{os.environ['PATH']}",
        "TA_LOOP_STATE": str(state),
        "STUB_LOG": str(log),
    }
    subprocess.run(["bash", str(SCRIPT), "7"], env=env, capture_output=True, text=True, check=False)
    fmt = "%Y-%m-%dT%H:%M:%SZ"
    expected = f"created:{start.strftime(fmt)}..{(start + timedelta(milliseconds=600_000)).strftime(fmt)}"
    assert expected in log.read_text()
