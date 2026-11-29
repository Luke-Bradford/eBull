"""SIGTERM must stop the jobs worker within a minute, after its current job.

On 2026-11-29 the worker took SIGTERM, drained, and kept running. ``serve()``
returns once the scheduler and executors are stopped with ``wait=False``, but
``sys.exit`` then runs ``concurrent.futures``' atexit hook, which joins every
pool thread, so an in-flight job held the process up for as long as it ran.

These tests run the real ``main()`` in a subprocess, with ``serve`` replaced by
one that keeps a job running on a ``ThreadPoolExecutor`` the way the scheduler
does, and send it a real SIGTERM.
"""

from __future__ import annotations

import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[2]

_CHILD = """
import sys, threading, time
from concurrent.futures import ThreadPoolExecutor

import app.jobs.__main__ as entry

job_s, grace_s = float(sys.argv[1]), float(sys.argv[2])
entry.SHUTDOWN_GRACE_S = grace_s
entry.install_build_stamp = lambda: None


def _job() -> None:
    time.sleep(job_s)
    print("job finished", flush=True)


def _serve(stop_event=None) -> int:
    stop_event = threading.Event()
    entry._install_signal_handlers(stop_event)
    executor = ThreadPoolExecutor(max_workers=1)
    executor.submit(_job)
    print("ready", flush=True)
    stop_event.wait()
    executor.shutdown(wait=False, cancel_futures=True)
    return 0


entry.serve = _serve
entry.main()
"""


def _run_and_terminate(job_s: float, grace_s: float, *, wait_s: float) -> tuple[int | None, float, str]:
    proc = subprocess.Popen(
        [sys.executable, "-c", _CHILD, str(job_s), str(grace_s)],
        cwd=_REPO_ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    try:
        assert proc.stdout is not None
        lines: list[str] = []
        for line in proc.stdout:
            lines.append(line)
            if line.strip() == "ready":
                break
        else:
            pytest.fail(f"child never got ready: {''.join(lines)}")
        sent = time.monotonic()
        proc.send_signal(signal.SIGTERM)
        try:
            out, _ = proc.communicate(timeout=wait_s)
        except subprocess.TimeoutExpired:
            return None, time.monotonic() - sent, "".join(lines)
        return proc.returncode, time.monotonic() - sent, "".join(lines) + out
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()


def test_sigterm_exits_within_the_grace_even_when_a_job_is_still_running() -> None:
    code, elapsed, out = _run_and_terminate(job_s=600.0, grace_s=2.0, wait_s=20.0)
    assert code is not None, f"worker still running {elapsed:.0f}s after SIGTERM:\n{out}"
    assert code == 0, out
    assert elapsed < 20.0
    assert "job finished" not in out


def test_sigterm_lets_a_job_that_ends_inside_the_grace_finish_first() -> None:
    code, elapsed, out = _run_and_terminate(job_s=3.0, grace_s=30.0, wait_s=25.0)
    assert code == 0, f"worker did not exit cleanly ({code}) after {elapsed:.0f}s:\n{out}"
    assert "job finished" in out, out
    assert elapsed < 25.0
