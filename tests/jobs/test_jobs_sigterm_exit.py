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

import queue
import signal
import subprocess
import sys
import threading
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


# Bound on the child's import + boot before it reports ready. Every wait in this
# file is bounded: a child that never gets ready must fail the test, not hang CI.
_READY_TIMEOUT_S = 90.0
_REAP_TIMEOUT_S = 10.0


def _run_and_terminate(job_s: float, grace_s: float, *, wait_s: float) -> tuple[int | None, float, str]:
    proc = subprocess.Popen(
        [sys.executable, "-c", _CHILD, str(job_s), str(grace_s)],
        cwd=_REPO_ROOT,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        start_new_session=True,
    )
    # stdout is drained on a daemon thread so no read here can block without a
    # timeout; the test waits on the queue and on proc.wait, both bounded.
    lines: queue.Queue[str | None] = queue.Queue()
    seen: list[str] = []

    def _drain() -> None:
        assert proc.stdout is not None
        for line in proc.stdout:
            lines.put(line)
        lines.put(None)

    reader = threading.Thread(target=_drain, daemon=True)
    reader.start()

    def _collect(timeout_s: float) -> None:
        deadline = time.monotonic() + timeout_s
        while (remaining := deadline - time.monotonic()) > 0:
            try:
                line = lines.get(timeout=remaining)
            except queue.Empty:
                return
            if line is None:
                return
            seen.append(line)

    try:
        deadline = time.monotonic() + _READY_TIMEOUT_S
        ready = False
        while not ready and (remaining := deadline - time.monotonic()) > 0:
            try:
                line = lines.get(timeout=remaining)
            except queue.Empty:
                break
            if line is None:
                break
            seen.append(line)
            ready = line.strip() == "ready"
        if not ready:
            pytest.fail(f"child never got ready within {_READY_TIMEOUT_S:.0f}s: {''.join(seen)}")
        sent = time.monotonic()
        proc.send_signal(signal.SIGTERM)
        try:
            code: int | None = proc.wait(timeout=wait_s)
        except subprocess.TimeoutExpired:
            code = None
        elapsed = time.monotonic() - sent
        _collect(_REAP_TIMEOUT_S if code is not None else 0.5)
        return code, elapsed, "".join(seen)
    finally:
        if proc.poll() is None:
            proc.kill()
            try:
                proc.wait(timeout=_REAP_TIMEOUT_S)
            except subprocess.TimeoutExpired:
                pass
        reader.join(timeout=_REAP_TIMEOUT_S)
        if proc.stdout is not None:
            proc.stdout.close()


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
