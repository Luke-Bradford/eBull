"""Unit tests for ``app.jobs.runtime.JobRuntime``.

These tests use stub invokers and a stub database URL via dependency
injection on the constructor -- they do NOT touch Postgres or
APScheduler timing. The lock primitive itself is exercised by
``tests/test_jobs_locks.py`` against a real DB.

Coverage:
  * Unknown job name -> UnknownJob
  * Manual trigger queues the invoker and runs it
  * Double trigger while in flight -> JobAlreadyRunning on the second
    call (the in-process per-job ``threading.Lock`` is acquired
    synchronously by ``trigger()`` -- the advisory ``JobLock`` lives
    on the worker thread)
  * Distinct-job manual triggers run concurrently (no head-of-line
    blocking on the manual executor -- BLOCKING 2 regression target)
  * Wrapped scheduled-fire path swallows JobAlreadyRunning
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock

import psycopg
import pytest

from app.jobs import runtime
from app.jobs.locks import JobAlreadyRunning
from app.jobs.runtime import JobRuntime, UnknownJob
from app.workers.scheduler import Cadence, ScheduledJob


class _FakeLock:
    """Drop-in replacement for ``JobLock`` used in unit tests.

    Tracks per-name "held" state in a class-level dict so two
    instances constructed with the same name can collide. Avoids
    needing a real database connection in unit tests.
    """

    _held: dict[str, threading.Lock] = {}
    _registry_lock = threading.Lock()

    def __init__(self, _database_url: str, job_name: str) -> None:
        self._job_name = job_name
        with _FakeLock._registry_lock:
            if job_name not in _FakeLock._held:
                _FakeLock._held[job_name] = threading.Lock()
        self._lock = _FakeLock._held[job_name]
        self._acquired = False

    def __enter__(self) -> _FakeLock:
        if not self._lock.acquire(blocking=False):
            raise JobAlreadyRunning(self._job_name)
        self._acquired = True
        return self

    def __exit__(self, *_args: object) -> None:
        if self._acquired:
            self._lock.release()
            self._acquired = False


@pytest.fixture(autouse=True)
def _reset_fake_locks() -> Iterator[None]:
    # Pre-clear guards against a previous test that crashed before
    # its teardown ran (post-clear is the normal teardown path).
    _FakeLock._held.clear()
    yield
    _FakeLock._held.clear()


@pytest.fixture
def patched_runtime(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("app.jobs.runtime.JobLock", _FakeLock)

    @contextmanager
    def unbounded_test_slot(_job_name: str) -> Iterator[None]:
        yield

    # Most unit cases use synthetic unregistered names and exercise locking,
    # not the production connection-budget gate. Dedicated tests below use the
    # real gate with registered names.
    monkeypatch.setattr("app.jobs.runtime._job_execution_slot", unbounded_test_slot)
    # #1071 — admin control hub PR3 added a lock+fence prelude inside
    # _wrap_invoker / _run_manual that opens its own DB connection.
    # Tests in this module pass a stub URL ("postgresql://stub/stub")
    # and exercise the JobRuntime shape without staging a real DB —
    # bypass the prelude entirely so the invoker still runs.
    # PR1b-2 (#1064) widened the JobInvoker contract to accept a params
    # Mapping; the fake forwards an empty dict so tests remain agnostic.
    monkeypatch.setattr(
        "app.jobs.runtime.run_with_prelude",
        lambda _url, _name, invoker, **_kw: invoker(_kw.get("params") or {}) or True,
    )
    # _wrap_invoker also runs check_bootstrap_state_gate before the
    # prereq check; tests with a stub URL never seed the bootstrap_state
    # singleton, so allow by default. PR1b-2.
    monkeypatch.setattr(
        "app.jobs.runtime.check_bootstrap_state_gate",
        lambda _conn, **_kw: (True, ""),
    )
    # _wrap_invoker materialises + validates registry-default params
    # before the gate. Stub both so tests can use lambda invokers
    # registered under arbitrary names not in SCHEDULED_JOBS.
    monkeypatch.setattr(
        "app.jobs.runtime.materialise_scheduled_params",
        lambda _name: {},
    )
    monkeypatch.setattr(
        "app.jobs.runtime.validate_job_params",
        lambda _name, params, **_kw: dict(params),
    )


def _make_runtime(invokers: dict[str, object]) -> JobRuntime:
    # The mypy/pyright complaint about object vs Callable is silenced
    # by the cast at construction; the test invokers are all callables.
    # PR1b-2 (#1064) widened the JobInvoker contract to accept a params
    # Mapping; tests pass zero-arg callables so we adapt them here so
    # individual cases stay focused on the runtime shape under test.
    from app.jobs.runtime import _adapt_zero_arg

    adapted: dict[str, object] = {
        name: _adapt_zero_arg(fn)  # type: ignore[arg-type]
        if callable(fn) and _is_zero_arg(fn)
        else fn
        for name, fn in invokers.items()
    }
    return JobRuntime(
        database_url="postgresql://stub/stub",
        invokers=adapted,  # type: ignore[arg-type]
    )


def _patch_prelude_stubs(monkeypatch: pytest.MonkeyPatch) -> None:
    """The subset of ``patched_runtime`` that a case installing its own
    execution slot still needs: the stub URL never reaches a real DB."""
    monkeypatch.setattr("app.jobs.runtime.JobLock", _FakeLock)
    monkeypatch.setattr(
        "app.jobs.runtime.run_with_prelude",
        lambda _url, _name, invoker, **_kw: invoker(_kw.get("params") or {}) or True,
    )
    monkeypatch.setattr("app.jobs.runtime.check_bootstrap_state_gate", lambda _conn, **_kw: (True, ""))
    monkeypatch.setattr("app.jobs.runtime.materialise_scheduled_params", lambda _name: {})
    monkeypatch.setattr("app.jobs.runtime.validate_job_params", lambda _name, params, **_kw: dict(params))


def _is_zero_arg(fn: object) -> bool:
    """Return True when the callable's positional arity is zero.

    Used to distinguish legacy zero-arg test invokers (which we adapt)
    from PR1b-2-shaped invokers (``Callable[[Mapping], None]``) that
    would double-wrap if adapted again.
    """
    import inspect

    try:
        sig = inspect.signature(fn)  # type: ignore[arg-type]
    except TypeError, ValueError:
        return False
    positional = [p for p in sig.parameters.values() if p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD)]
    return len(positional) == 0


class TestUnknownJob:
    def test_trigger_unknown_raises(self, patched_runtime: None) -> None:
        rt = _make_runtime({"known_job": lambda: None})
        with pytest.raises(UnknownJob) as exc_info:
            rt.trigger("unknown_job")
        assert exc_info.value.job_name == "unknown_job"


class TestManualTrigger:
    def test_trigger_runs_invoker(self, patched_runtime: None) -> None:
        called = threading.Event()

        def invoker() -> None:
            called.set()

        rt = _make_runtime({"my_job": invoker})
        try:
            rt.trigger("my_job")
            # Manual executor is single-thread, daemon. Wait briefly
            # for the worker to pick up and run.
            assert called.wait(timeout=2.0), "invoker was not called"
        finally:
            rt._manual_executor.shutdown(wait=True)

    def test_double_trigger_raises_already_running(self, patched_runtime: None) -> None:
        # Block the first invoker so the lock is held when the second
        # trigger arrives. The second trigger acquires synchronously
        # on the calling thread and must raise immediately.
        first_started = threading.Event()
        release_first = threading.Event()

        def slow_invoker() -> None:
            first_started.set()
            release_first.wait(timeout=2.0)

        rt = _make_runtime({"slow_job": slow_invoker})
        try:
            rt.trigger("slow_job")
            assert first_started.wait(timeout=2.0), "first run did not start"

            with pytest.raises(JobAlreadyRunning) as exc_info:
                rt.trigger("slow_job")
            assert exc_info.value.job_name == "slow_job"
        finally:
            release_first.set()
            rt._manual_executor.shutdown(wait=True)


class TestDistinctJobConcurrency:
    def test_distinct_jobs_do_not_queue(self, patched_runtime: None) -> None:
        # BLOCKING 2 regression target: with the previous
        # ``max_workers=1`` executor, triggering job B while job A was
        # still running would queue B behind A and the API caller's
        # 202 response would be a lie. Both jobs must be in flight
        # simultaneously.
        a_started = threading.Event()
        b_started = threading.Event()
        release = threading.Event()

        def a() -> None:
            a_started.set()
            release.wait(timeout=2.0)

        def b() -> None:
            b_started.set()
            release.wait(timeout=2.0)

        rt = _make_runtime({"a": a, "b": b})
        try:
            rt.trigger("a")
            assert a_started.wait(timeout=2.0), "a did not start"
            rt.trigger("b")
            assert b_started.wait(timeout=2.0), "b queued behind a -- head-of-line blocking regressed"
        finally:
            release.set()
            rt._manual_executor.shutdown(wait=True)


class TestConnectionBudgetExecutionGate:
    def test_reserved_work_enters_while_general_work_waits(self) -> None:
        from app.jobs.runtime import _job_execution_slot, execution_slot_wait_snapshot

        release = threading.Event()
        entered = [threading.Event() for _ in range(4)]

        def hold(job_name: str, marker: threading.Event) -> None:
            with _job_execution_slot(job_name):
                marker.set()
                release.wait(timeout=2.0)

        threads = [
            threading.Thread(target=hold, args=("thesis_refresh", entered[0]), daemon=True),
            threading.Thread(target=hold, args=("pg_size_sample", entered[1]), daemon=True),
            threading.Thread(target=hold, args=("strategy_paper_cycle", entered[2]), daemon=True),
            threading.Thread(target=hold, args=("quotes_refresh", entered[3]), daemon=True),
        ]
        try:
            threads[0].start()
            assert entered[0].wait(timeout=1.0)
            threads[1].start()
            assert not entered[1].wait(timeout=0.1), "second general job bypassed the one-slot budget"
            snapshot = execution_slot_wait_snapshot()
            assert snapshot["execution_slot_wait_count"] == 1
            assert snapshot["execution_slot_waits"] == [
                {
                    "job_name": "pg_size_sample",
                    "lane": "general_non_sec",
                    "waiting_since": snapshot["execution_slot_waits"][0]["waiting_since"],
                    "wait_age_seconds": snapshot["execution_slot_waits"][0]["wait_age_seconds"],
                }
            ]
            assert snapshot["execution_slot_waits"][0]["wait_age_seconds"] >= 0
            threads[2].start()
            assert entered[2].wait(timeout=1.0), "paper lifecycle was starved by general jobs"
            threads[3].start()
            assert entered[3].wait(timeout=1.0), "quote observation was starved by general jobs"
        finally:
            release.set()
            for thread in threads:
                if thread.ident is not None:
                    thread.join(timeout=1.0)
        assert entered[1].is_set()
        assert execution_slot_wait_snapshot()["execution_slot_waits"] == []

    def test_second_quote_observation_waits_for_reserved_slot(self) -> None:
        from app.jobs.runtime import _job_execution_slot

        release = threading.Event()
        entered = [threading.Event(), threading.Event()]

        def hold(marker: threading.Event) -> None:
            with _job_execution_slot("quotes_refresh"):
                marker.set()
                release.wait(timeout=2.0)

        threads = [threading.Thread(target=hold, args=(marker,), daemon=True) for marker in entered]
        try:
            threads[0].start()
            assert entered[0].wait(timeout=1.0)
            threads[1].start()
            assert not entered[1].wait(timeout=0.1)
        finally:
            release.set()
            for thread in threads:
                thread.join(timeout=1.0)
        assert entered[1].is_set()

    def test_second_paper_lifecycle_waits_for_reserved_slot(self) -> None:
        from app.jobs.runtime import _job_execution_slot

        release = threading.Event()
        entered = [threading.Event(), threading.Event()]

        def hold(marker: threading.Event) -> None:
            with _job_execution_slot("strategy_paper_cycle"):
                marker.set()
                release.wait(timeout=2.0)

        threads = [threading.Thread(target=hold, args=(marker,), daemon=True) for marker in entered]
        try:
            threads[0].start()
            assert entered[0].wait(timeout=1.0)
            threads[1].start()
            assert not entered[1].wait(timeout=0.1)
        finally:
            release.set()
            for thread in threads:
                thread.join(timeout=1.0)
        assert entered[1].is_set()

    def test_fifth_sec_execution_waits_for_one_of_four_slots(self) -> None:
        from app.jobs.runtime import _job_execution_slot

        release = threading.Event()
        entered = [threading.Event() for _ in range(5)]

        def hold(marker: threading.Event) -> None:
            with _job_execution_slot("daily_research_refresh"):
                marker.set()
                release.wait(timeout=2.0)

        threads = [threading.Thread(target=hold, args=(marker,), daemon=True) for marker in entered]
        try:
            for thread in threads[:4]:
                thread.start()
            assert all(marker.wait(timeout=1.0) for marker in entered[:4])
            threads[4].start()
            assert not entered[4].wait(timeout=0.1)
        finally:
            release.set()
            for thread in threads:
                if thread.ident is not None:
                    thread.join(timeout=1.0)
        assert entered[4].is_set()

    def test_an_immediate_admission_publishes_a_zero_wait_not_none(self) -> None:
        """#3159 clause 2 — 0.0 and None are DIFFERENT facts.

        Leaving the non-blocking acquire unpublished would collapse "admitted
        instantly" into "this row was never written from inside a slot", and the
        ``job_runs`` column would be unable to distinguish its own absence.
        """
        from app.jobs.runtime import _job_execution_slot, current_execution_slot_wait_seconds

        assert current_execution_slot_wait_seconds("pg_size_sample") is None
        with _job_execution_slot("pg_size_sample"):
            assert current_execution_slot_wait_seconds("pg_size_sample") == 0.0
            # ⚠ #3189 finding 13 — the figure belongs to the job that took the
            # slot, and a nested write for ANOTHER job must not inherit it. The
            # sync orchestrators make this a live path, not a hypothetical: they
            # hold their slot and dispatch layer jobs that write their own rows.
            assert current_execution_slot_wait_seconds("daily_portfolio_sync") is None
        assert current_execution_slot_wait_seconds("pg_size_sample") is None

    def test_a_blocked_admission_publishes_the_wait_it_spent(self) -> None:
        """#3159 clause 2 — the wait is readable INSIDE the slot, where the
        prelude runs. ``started_at`` is stamped after this point, so this is the
        only place the figure exists."""
        from app.jobs.runtime import _job_execution_slot, current_execution_slot_wait_seconds

        holder_in = threading.Event()
        release = threading.Event()
        waiter_in = threading.Event()
        observed: list[float | None] = []

        def holder() -> None:
            with _job_execution_slot("thesis_refresh"):
                observed.append(current_execution_slot_wait_seconds("thesis_refresh"))
                holder_in.set()
                release.wait(timeout=5.0)

        def waiter() -> None:
            with _job_execution_slot("pg_size_sample"):
                observed.append(current_execution_slot_wait_seconds("pg_size_sample"))
                waiter_in.set()

        threads = [
            threading.Thread(target=holder, daemon=True),
            threading.Thread(target=waiter, daemon=True),
        ]
        try:
            threads[0].start()
            assert holder_in.wait(timeout=2.0), "holder never entered the general slot"
            threads[1].start()
            assert not waiter_in.wait(timeout=0.3), "the waiter bypassed the one-slot general budget"
            release.set()
            assert waiter_in.wait(timeout=2.0), "the waiter never acquired after the holder released"
        finally:
            release.set()
            for thread in threads:
                thread.join(timeout=2.0)

        assert observed[0] == 0.0, "the holder was admitted immediately and must read 0.0"
        waited = observed[1]
        assert waited is not None
        assert waited >= 0.3, f"the waiter blocked for >=0.3s but published {waited}"

    def test_a_wait_does_not_leak_into_the_next_slot_entry(self) -> None:
        """#3159 clause 2 — the pooled-thread case.

        APScheduler's ``ThreadPoolExecutor`` reuses worker threads, so two fires
        share one thread's ContextVar context. The second must report its OWN
        admission, not the first's starvation.

        ⚠ What this discriminates, measured by revert-probe rather than assumed:
        a fast path that publishes ``None`` instead of ``0.0``, and a constant
        published in place of the measurement. It does NOT discriminate a missing
        ``reset`` — the ``set`` in ``_job_execution_slot`` is unconditional, so a
        later entry always overwrites. The reset is pinned by
        ``test_an_immediate_admission_publishes_a_zero_wait_not_none`` instead.
        """
        from app.jobs.runtime import _job_execution_slot, current_execution_slot_wait_seconds

        holder_in = threading.Event()
        release = threading.Event()
        done = threading.Event()
        observed: list[float | None] = []

        def holder() -> None:
            with _job_execution_slot("thesis_refresh"):
                holder_in.set()
                release.wait(timeout=5.0)

        def reused_worker() -> None:
            # First fire on this thread blocks behind the holder.
            with _job_execution_slot("pg_size_sample"):
                observed.append(current_execution_slot_wait_seconds("pg_size_sample"))
            # Second fire on the SAME thread is admitted immediately.
            with _job_execution_slot("pg_size_sample"):
                observed.append(current_execution_slot_wait_seconds("pg_size_sample"))
            done.set()

        threads = [
            threading.Thread(target=holder, daemon=True),
            threading.Thread(target=reused_worker, daemon=True),
        ]
        try:
            threads[0].start()
            assert holder_in.wait(timeout=2.0)
            threads[1].start()
            assert not done.wait(timeout=0.3)
            release.set()
            assert done.wait(timeout=2.0)
        finally:
            release.set()
            for thread in threads:
                thread.join(timeout=2.0)

        first, second = observed
        assert first is not None and first >= 0.3, f"the first fire waited but published {first}"
        assert second == 0.0, f"the second fire was admitted immediately but inherited {second}"

    def test_scheduled_gate_precedes_check_connection(
        self,
        monkeypatch: pytest.MonkeyPatch,
        patched_runtime: None,
    ) -> None:
        active = False

        @contextmanager
        def tracked_slot(_job_name: str) -> Iterator[None]:
            nonlocal active
            assert not active
            active = True
            try:
                yield
            finally:
                active = False

        @contextmanager
        def checked_connection() -> Iterator[MagicMock]:
            assert active, "scheduled check connection opened before execution slot"
            yield MagicMock()

        monkeypatch.setattr("app.jobs.runtime._job_execution_slot", tracked_slot)
        rt = _make_runtime({"strategy_paper_cycle": lambda: None})
        monkeypatch.setattr(rt, "_scheduled_fire_check_connection", checked_connection)

        rt._wrap_invoker("strategy_paper_cycle", rt._invokers["strategy_paper_cycle"])()

    def test_manual_gate_precedes_advisory_lock(
        self,
        monkeypatch: pytest.MonkeyPatch,
        patched_runtime: None,
    ) -> None:
        active = False
        invoked = threading.Event()

        @contextmanager
        def tracked_slot(_job_name: str) -> Iterator[None]:
            nonlocal active
            assert not active
            active = True
            try:
                yield
            finally:
                active = False

        class CheckedLock(_FakeLock):
            def __enter__(self) -> _FakeLock:
                assert active, "manual advisory lock opened before execution slot"
                return super().__enter__()

        monkeypatch.setattr("app.jobs.runtime._job_execution_slot", tracked_slot)
        monkeypatch.setattr("app.jobs.runtime.JobLock", CheckedLock)
        rt = _make_runtime({"strategy_paper_cycle": invoked.set})
        try:
            rt.trigger("strategy_paper_cycle")
            assert invoked.wait(timeout=2.0)
        finally:
            rt._manual_executor.shutdown(wait=True)

    def test_manual_failure_audit_stays_inside_budget_gate(
        self,
        monkeypatch: pytest.MonkeyPatch,
        patched_runtime: None,
    ) -> None:
        active = False
        rejected = False

        @contextmanager
        def tracked_slot(_job_name: str) -> Iterator[None]:
            nonlocal active
            active = True
            try:
                yield
            finally:
                active = False

        def reject(_conn: object, request_id: int, *, error_msg: str) -> None:
            nonlocal rejected
            assert request_id == 7
            assert error_msg == "RuntimeError: failed"
            assert active, "manual failure write happened after execution slot release"
            rejected = True

        def fail() -> None:
            raise RuntimeError("failed")

        mock_conn = MagicMock()
        mock_conn.__enter__ = MagicMock(return_value=mock_conn)
        mock_conn.__exit__ = MagicMock(return_value=False)
        monkeypatch.setattr("app.jobs.runtime._job_execution_slot", tracked_slot)
        monkeypatch.setattr("app.jobs.runtime.psycopg.connect", lambda *_args, **_kwargs: mock_conn)
        monkeypatch.setattr("app.services.sync_orchestrator.dispatcher.mark_request_rejected", reject)

        rt = _make_runtime({"strategy_paper_cycle": fail})
        assert rt._inflight["strategy_paper_cycle"].acquire(blocking=False)
        rt._run_manual("strategy_paper_cycle", rt._invokers["strategy_paper_cycle"], 7)

        assert rejected
        assert not active


class TestScheduledFireWrapper:
    def test_wrapped_invoker_swallows_already_running(self, patched_runtime: None) -> None:
        # The wrapped (scheduled-fire) path must NOT raise on lock
        # contention -- it logs and skips so APScheduler does not
        # produce a noisy traceback for an expected race.
        invocations = []

        def invoker() -> None:
            invocations.append(1)

        rt = _make_runtime({"j": invoker})
        # PR1b-2 widened JobInvoker; _wrap_invoker calls invoker(params).
        # Adapt for direct invocation through the wrapper.
        from app.jobs.runtime import _adapt_zero_arg

        adapted = _adapt_zero_arg(invoker)

        # Hold the fake lock externally to simulate a manual run in
        # flight.
        held = _FakeLock("ignored", "j")
        held.__enter__()
        try:
            wrapped = rt._wrap_invoker("j", adapted)
            wrapped()  # must not raise
            assert invocations == []  # invoker did not run
        finally:
            held.__exit__()

        # After release, the wrapper should run the invoker normally.
        wrapped = rt._wrap_invoker("j", adapted)
        wrapped()
        assert invocations == [1]

    def test_wrapped_invoker_swallows_general_exception(self, patched_runtime: None) -> None:
        # A scheduled-fire failure must be logged but not propagated
        # -- otherwise APScheduler treats the job as broken and stops
        # firing it. We want it to retry on the next cadence.
        def boom() -> None:
            raise RuntimeError("boom")

        rt = _make_runtime({"boom_job": boom})
        from app.jobs.runtime import _adapt_zero_arg

        wrapped = rt._wrap_invoker("boom_job", _adapt_zero_arg(boom))
        wrapped()  # must not raise


class TestNoDispatchWhileDraining:
    """#2274 M1 — a fire must not START after the process is told to stop.

    The deploy idiom fires a double reload, so the second SIGTERM lands on a
    child that is 1.5-3.5 s old and still in boot catch-up.  A fire begun then
    writes a ``job_runs`` row, dies in the ~2 s drain, and is transitioned to
    ``failure`` by the next boot's orphan reaper.

    Four admission layers sit between dispatch and the row, and each one
    BLOCKS, so each gets its own case below.  The prelude layer — the terminal
    one, which is what actually holds the invariant — is DB-backed and lives in
    ``tests/test_jobs_runtime_fence.py``.
    """

    @staticmethod
    def _arm(monkeypatch: pytest.MonkeyPatch) -> threading.Event:
        """Wire a process stop signal for the duration of one test."""
        stop = threading.Event()
        monkeypatch.setattr(runtime, "_process_stop_event", stop)
        return stop

    def test_a_fire_dispatched_after_the_stop_signal_does_not_start(
        self, patched_runtime: None, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        invocations: list[int] = []

        def invoker() -> None:
            invocations.append(1)

        stop = self._arm(monkeypatch)
        rt = _make_runtime({"j": invoker})
        wrapped = rt._wrap_invoker("j", runtime._adapt_zero_arg(invoker))

        # Control FIRST, on the same wrapper: without it a broken wrapper that
        # never runs anything would pass the assertion below for free.
        wrapped()
        assert invocations == [1]

        stop.set()
        wrapped()
        assert invocations == [1], "the fire ran after the stop signal"

    def test_the_refusal_precedes_the_execution_slot(self, monkeypatch: pytest.MonkeyPatch) -> None:
        # Discriminates the fix's PLACEMENT, not just its effect.  A check
        # inside ``run_bounded`` would still park the fire on the lane
        # semaphore first, which is the one resource a draining child is
        # least able to give back.
        entered: list[str] = []

        @contextmanager
        def counting_slot(job_name: str) -> Iterator[None]:
            entered.append(job_name)
            yield

        monkeypatch.setattr("app.jobs.runtime._job_execution_slot", counting_slot)
        _patch_prelude_stubs(monkeypatch)

        self._arm(monkeypatch).set()
        rt = _make_runtime({"j": lambda: None})
        rt._wrap_invoker("j", runtime._adapt_zero_arg(lambda: None))()

        assert entered == [], "the refused fire still acquired an execution slot"

    def test_a_stop_signal_arriving_during_the_slot_wait_still_refuses(self, monkeypatch: pytest.MonkeyPatch) -> None:
        # Codex ckpt-2 P1.  The general lane's acquire is unbounded and its
        # measured waits run to many minutes, so a fire can pass the pre-slot
        # check, park on the permit, and be admitted inside the drain window.
        # Setting the event does not wake a parked acquire — only a re-check
        # after admission sees it.
        invocations: list[int] = []
        stop = self._arm(monkeypatch)

        @contextmanager
        def slot_that_frees_during_the_drain(_job_name: str) -> Iterator[None]:
            # Stands in for a permit that frees only after SIGTERM arrives.
            stop.set()
            yield

        monkeypatch.setattr("app.jobs.runtime._job_execution_slot", slot_that_frees_during_the_drain)
        _patch_prelude_stubs(monkeypatch)

        def invoker() -> None:
            invocations.append(1)

        rt = _make_runtime({"j": invoker})
        assert not stop.is_set(), "the pre-slot check must be the one that passes here"
        rt._wrap_invoker("j", runtime._adapt_zero_arg(invoker))()

        assert invocations == [], "the fire ran after being admitted during the drain"

    def test_a_stop_signal_arriving_during_the_lane_retry_still_refuses(
        self, patched_runtime: None, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # Codex ckpt-2 round 2 P1.  The source-level JobLock is a SECOND,
        # independent admission layer, and its retry window sits after the
        # execution-slot re-check.  A lane that frees inside the drain would
        # otherwise start the body after SIGTERM.
        invocations: list[int] = []
        stop = self._arm(monkeypatch)

        def lane_that_frees_during_the_drain(_url: str, _job_name: str, body: object, **_kw: object) -> None:
            stop.set()
            assert callable(body)
            body()

        monkeypatch.setattr(
            "app.jobs.runtime._fire_scheduled_with_lane_retry",
            lane_that_frees_during_the_drain,
        )

        def invoker() -> None:
            invocations.append(1)

        rt = _make_runtime({"j": invoker})
        rt._wrap_invoker("j", runtime._adapt_zero_arg(invoker))()

        assert invocations == [], "the body ran after the lane freed inside the drain"

    def test_no_registered_stop_signal_is_not_a_stopping_process(self, patched_runtime: None) -> None:
        # The in-process API runtime and the unit tests register no signal.
        # ``None`` must read as "not wired", never as "stopping" — the failure
        # in that direction wedges every job in the API process silently.
        assert runtime._process_stop_event is None
        assert runtime.process_is_stopping() is False

        invocations: list[int] = []
        rt = _make_runtime({"j": lambda: invocations.append(1)})
        rt._wrap_invoker("j", runtime._adapt_zero_arg(lambda: invocations.append(1)))()
        assert invocations == [1]


class TestStartWiring:
    def test_start_only_registers_intersection(self, patched_runtime: None, monkeypatch: pytest.MonkeyPatch) -> None:
        # Wire an invoker for a name that IS in SCHEDULED_JOBS, plus
        # one that is not. start() should register the first and
        # silently ignore the second.
        from app.workers.scheduler import JOB_ORCHESTRATOR_FULL_SYNC

        added: list[str] = []

        rt = _make_runtime(
            {
                JOB_ORCHESTRATOR_FULL_SYNC: lambda: None,
                "not_in_registry": lambda: None,
            }
        )

        def fake_add_job(*args: object, **kwargs: object) -> None:
            added.append(str(kwargs.get("id", "")))

        monkeypatch.setattr(rt._scheduler, "add_job", fake_add_job)
        monkeypatch.setattr(rt._scheduler, "start", lambda: None)
        monkeypatch.setattr(rt, "_catch_up", lambda: None)

        rt.start()

        assert added == [f"recurring:{JOB_ORCHESTRATOR_FULL_SYNC}"]

    def test_double_start_raises(self, patched_runtime: None) -> None:
        rt = _make_runtime({})
        rt._started = True  # simulate already started
        with pytest.raises(RuntimeError):
            rt.start()


class TestGetNextRunTimes:
    def test_returns_live_fire_times_from_scheduler(
        self, patched_runtime: None, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """get_next_run_times queries APScheduler's in-memory jobs."""
        from app.workers.scheduler import JOB_ORCHESTRATOR_FULL_SYNC

        fire_time = datetime(2026, 4, 11, 3, 0, 0, tzinfo=UTC)

        fake_aps_job = MagicMock()
        fake_aps_job.next_run_time = fire_time

        rt = _make_runtime({JOB_ORCHESTRATOR_FULL_SYNC: lambda: None})
        monkeypatch.setattr(
            rt._scheduler,
            "get_job",
            lambda job_id: fake_aps_job if job_id == f"recurring:{JOB_ORCHESTRATOR_FULL_SYNC}" else None,
        )

        result = rt.get_next_run_times()
        assert result[JOB_ORCHESTRATOR_FULL_SYNC] == fire_time

    def test_returns_none_for_missing_scheduler_job(
        self, patched_runtime: None, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """If APScheduler doesn't know about a job, return None."""
        from app.workers.scheduler import JOB_ORCHESTRATOR_FULL_SYNC

        rt = _make_runtime({JOB_ORCHESTRATOR_FULL_SYNC: lambda: None})
        monkeypatch.setattr(rt._scheduler, "get_job", lambda _job_id: None)

        result = rt.get_next_run_times()
        assert result[JOB_ORCHESTRATOR_FULL_SYNC] is None

    def test_excludes_unwired_scheduled_jobs(self, patched_runtime: None, monkeypatch: pytest.MonkeyPatch) -> None:
        """SCHEDULED_JOBS entries not in the invoker map are excluded.

        Uses JOB_EXECUTE_APPROVED_ORDERS as the 'unwired' case — it IS
        still in SCHEDULED_JOBS after Phase 4 but is deliberately NOT
        passed to _make_runtime. A scheduled job with no invoker must
        be excluded from get_next_run_times(), otherwise the Admin UI
        would show a next-run time for a job that would silently 404
        on manual trigger.
        """
        from app.workers.scheduler import (
            JOB_EXECUTE_APPROVED_ORDERS,
            JOB_ORCHESTRATOR_FULL_SYNC,
        )

        # Wire only one of the two scheduled jobs — the unwired one
        # (execute_approved_orders) must be absent from the result.
        rt = _make_runtime({JOB_ORCHESTRATOR_FULL_SYNC: lambda: None})
        monkeypatch.setattr(rt._scheduler, "get_job", lambda _job_id: None)

        result = rt.get_next_run_times()
        assert JOB_ORCHESTRATOR_FULL_SYNC in result
        assert JOB_EXECUTE_APPROVED_ORDERS not in result


class TestProductionInvokerRegistry:
    """Every scheduled job must have an invoker; on-demand jobs may exist
    in ``_INVOKERS`` without a ``SCHEDULED_JOBS`` entry.

    Drift guard: a job declared in the registry without an invoker
    would silently 404 on the manual trigger endpoint.
    """

    def test_every_scheduled_job_has_an_invoker(self) -> None:
        from app.jobs.runtime import _INVOKERS
        from app.workers.scheduler import SCHEDULED_JOBS

        registry_names = {job.name for job in SCHEDULED_JOBS}
        invoker_names = set(_INVOKERS.keys())
        missing = registry_names - invoker_names
        assert not missing, f"Scheduled jobs without invokers (would never fire): {sorted(missing)}"

    def test_every_invoker_is_scheduled_or_on_demand(self) -> None:
        """On-demand jobs live in _INVOKERS but not SCHEDULED_JOBS.

        This test documents the expected on-demand set so adding a new
        invoker without scheduling it is a deliberate, visible choice.
        """
        from app.jobs.runtime import _INVOKERS
        from app.workers.scheduler import SCHEDULED_JOBS

        registry_names = {job.name for job in SCHEDULED_JOBS}
        invoker_names = set(_INVOKERS.keys())
        on_demand = invoker_names - registry_names
        # Phase 4: 12 former-scheduled jobs are now driven by the
        # orchestrator_full_sync DAG walk. They stay in _INVOKERS so
        # POST /jobs/{name}/run continues to work, but they are
        # no longer independently scheduled.
        expected_on_demand = {
            # Pre-Phase-4 on-demand (unchanged):
            "daily_tax_reconciliation",
            "nightly_universe_sync",
            # Phase-4 moved from SCHEDULED_JOBS to orchestrator-driven:
            "daily_candle_refresh",
            "daily_portfolio_sync",
            "daily_research_refresh",
            "fx_rates_refresh",
            "monthly_report",
            "morning_candidate_review",
            "seed_cost_models",
            "weekly_report",
            # Phase 1.4: attribution_summary retired from SCHEDULED_JOBS
            # (no UI consumer). Function stays in _INVOKERS for manual
            # trigger from Admin "Run now".
            "attribution_summary",
            # #1155 legacy-cron retirement sweep — moved from
            # SCHEDULED_JOBS to on-demand. Steady-state writes now come
            # from manifest worker + per-source parsers. Function bodies
            # + _INVOKERS entries kept so Admin "Run now" + sweep-adapter
            # + bootstrap-stage dispatch continue to work.
            "sec_8k_events_ingest",
            "sec_13f_quarterly_sweep",
            "sec_def14a_ingest",
            "sec_form3_ingest",
            # sec_insider_transactions_ingest RE-INSTATED to SCHEDULED_JOBS
            # 2026-06-20 (recent-first Form 4 keeper) — no longer on-demand-only.
            "sec_n_port_ingest",
            # #994 (first-install bootstrap orchestrator) — these jobs
            # are dispatched by the bootstrap orchestrator (not SCHEDULED)
            # but registered in _INVOKERS so the orchestrator can call
            # them via JobLock + so admin Run-now still works:
            "bootstrap_orchestrator",
            # #1419 — terminal bootstrap_validation stage. Dispatched as the
            # final bootstrap stage; registered in _INVOKERS, not SCHEDULED.
            "bootstrap_validation",
            # PR1c #1064 — promoted from bespoke wrappers:
            #   bootstrap_filings_history_seed   → filings_history_seed
            #   sec_first_install_drain_job      → sec_first_install_drain (same name)
            #   bootstrap_sec_13f_recent_sweep   → folded into sec_13f_quarterly_sweep
            "filings_history_seed",
            "sec_first_install_drain",
            # #994 also un-retired these for bootstrap dispatch. They
            # are NOT in SCHEDULED_JOBS — daily_cik_refresh and
            # daily_financial_facts run only when the bootstrap
            # orchestrator dispatches them or when the operator
            # triggers them manually:
            "daily_cik_refresh",
            "daily_financial_facts",
            # daily_news_refresh retired from _INVOKERS in Phase 1.2 —
            # news is deferred pending a concrete NewsProvider wiring.
            # (daily_thesis_refresh was also retired then; #1919 PR-B
            # revived it as the SCHEDULED ``thesis_refresh``, so it is
            # no longer on-demand-only and does not belong in this set.)
            # #1020 / #1027 / #1029 — bulk-archive Phase A3/C ingesters.
            # Registered in _INVOKERS so the bootstrap orchestrator can
            # dispatch them; NOT in SCHEDULED_JOBS (only fire via
            # bootstrap-driven dispatch or operator Run-now).
            "sec_bulk_download",
            "sec_submissions_ingest",
            "sec_submissions_files_walk",
            "sec_companyfacts_ingest",
            "sec_13f_ingest_from_dataset",
            "sec_insider_ingest_from_dataset",
            "sec_nport_ingest_from_dataset",
            "sec_fsds_class_shares_ingest",  # #788 — bootstrap Phase-C stage + standalone operator trigger
            "sec_fsds_dimensional_ingest",  # #1590 — bootstrap dimensional-facts stage + standalone operator trigger
            "sec_fsnds_notes_ingest",  # #844 — FSNDS unvested-award counts, standalone operator trigger
            # #1155 — manual-trigger-only operator triage. Registered in
            # _INVOKERS so POST /jobs/sec_rebuild/run works; intentionally
            # NOT in SCHEDULED_JOBS (no cadence). Params declared in
            # MANUAL_TRIGGER_JOB_METADATA; source-lock in
            # MANUAL_TRIGGER_JOB_SOURCES.
            "sec_rebuild",
            # #1013 — one-shot retroactive skip-tier filing_events cleanup.
            # Registered in _INVOKERS so POST
            # /jobs/filing_events_skip_tier_cleanup/run works; intentionally
            # NOT in SCHEDULED_JOBS (a one-shot delete must never auto-fire).
            # Zero params (empty MANUAL_TRIGGER_JOB_METADATA entry);
            # source-lock "db" in MANUAL_TRIGGER_JOB_SOURCES.
            "filing_events_skip_tier_cleanup",
            # #1014 — raw-payload retention sweep. Registered in _INVOKERS
            # so POST /jobs/raw_payload_retention_sweep/run works;
            # intentionally NOT in SCHEDULED_JOBS (a payload-destroying
            # sweep must never auto-fire). dry_run param (default TRUE)
            # in MANUAL_TRIGGER_JOB_METADATA; source-lock "db_raw_sweep"
            # in MANUAL_TRIGGER_JOB_SOURCES.
            "raw_payload_retention_sweep",
            # #1594 — fx_history_backfill. Operator re-run of the full
            # Frankfurter historical FX backfill into fx_rates_daily.
            # Registered in _INVOKERS for "Run now"; NOT in SCHEDULED_JOBS
            # (the portfolio_eod_snapshot scheduled job self-backfills on
            # first run). Empty MANUAL_TRIGGER_JOB_METADATA; source-lock
            # "db_eod_snapshot" (shared with the snapshot job so the two
            # fx_rates_daily writers serialise).
            "fx_history_backfill",
            # #1639 — one-shot 13F-NT backfill over the 8-quarter retention
            # horizon. Registered in _INVOKERS for "Run now"; NOT in
            # SCHEDULED_JOBS (the steady-state path is the separate
            # ``sec_13f_notice_sync`` daily job). Zero params (empty
            # MANUAL_TRIGGER_JOB_METADATA); source-lock "sec_rate".
            "institutional_13f_notice_backfill",
            # #819 — canonical-instrument redirect populate. Idempotent
            # one-shot the operator triggers after a universe sync
            # introduces new .RTH-style variants. Registered in
            # _INVOKERS for "Run now"; NOT in SCHEDULED_JOBS (manual
            # trigger only). Pre-existing drift fixed in #1155's
            # registry guard sweep.
            "populate_canonical_redirects",
            # #1174 — bootstrap-only fund-stages. The daily cron path
            # for the MF directory refresh is bundled into
            # ``daily_cik_refresh``; ``mf_directory_sync`` is the
            # dedicated bootstrap-stage path (no fail-soft). The N-CSR
            # drain is bootstrap-only (no scheduled cadence).
            "mf_directory_sync",
            "sec_n_csr_bootstrap_drain",
            # #1233 PR-1b / #740 — cusip_resolver_post_bulk_sweep moved
            # OUT of this on-demand cohort: it now carries a weekly
            # scheduled cadence (Sun 06:00 UTC, ``openfigi`` lane) in
            # addition to its bootstrap S13 dispatch.
            # #1233 Stream A PR-C2 (#1397) — bootstrap-only fundamentals
            # derivation entrypoint dispatched by the orchestrator at
            # stage 25 (``db_fundamentals_raw`` lane). Separately-registered
            # job_name from the steady-state ``fundamentals_sync``
            # SCHEDULED_JOB so the bootstrap dispatch lane and the
            # scheduled ``db`` source coexist without tripping the
            # lane-source cross-check at ``app/jobs/sources.py``. No
            # cadence → on-demand/bootstrap-only, like its S13 sibling.
            "fundamentals_sync_bootstrap",
            # #1415 (P3) — bootstrap-only recent-window gap-close (S15 slot).
            # Reuses the G12 sweep logic but scoped to filing-metadata sources
            # (source_allowlist guard). Separate job_name from the weekly
            # SCHEDULED G12 ``sec_master_idx_quarterly_sweep`` so the
            # filing-metadata-scoped bootstrap dispatch and the unscoped
            # weekly cron coexist. No cadence → on-demand/bootstrap-only.
            "sec_master_idx_gap_close",
            # #1614 — sec_manifest_tombstone_stale retired from
            # SCHEDULED_JOBS to manual-only. The drained #1131 backfill
            # (zero candidates; rows_tombstoned=0 every run; #1131 source
            # fix means the shape cannot recur) lost the db-lane tick-race
            # as a scheduled no-op and read false-red "schedule missed".
            # Stays in _INVOKERS for operator drain of a resurfaced
            # pre-#1131 row; source-lock "db" + empty param metadata
            # complete the manual-only triangle.
            "sec_manifest_tombstone_stale",
            # #591 PR-B — risk_metrics_refresh. Orchestrator-driven (DAG
            # layer "risk_metrics") + manual-trigger-only. Stays in
            # _INVOKERS for the orchestrator adapter inner-JobLock + Admin
            # "Run now"; intentionally NOT in SCHEDULED_JOBS (the layer
            # cadence/freshness gate the DAG walk — a scheduled row would
            # double-fire). Source-lock "risk_metrics" + empty param
            # metadata complete the manual-only triangle.
            "risk_metrics_refresh",
            # #2009 — fair_value_band_refresh. Orchestrator-driven (DAG
            # layer "fair_value_band") + manual-trigger-only. Same rationale
            # as risk_metrics_refresh: stays in _INVOKERS for the orchestrator
            # adapter inner-JobLock + Admin "Run now"; NOT in SCHEDULED_JOBS
            # (the layer cadence/freshness gate the DAG walk). Source-lock
            # "fair_value_band" + empty param metadata complete the triangle.
            "fair_value_band_refresh",
            # #2261 — price_quarantine_refresh. Orchestrator-driven (DAG layer
            # "price_quarantine") + manual-trigger-only. Same rationale as
            # risk_metrics_refresh: in _INVOKERS for the orchestrator adapter
            # inner-JobLock + Admin "Run now"; NOT in SCHEDULED_JOBS (the layer
            # cadence/freshness gate the DAG walk). Source-lock
            # "price_quarantine" + empty param metadata complete the triangle.
            "price_quarantine_refresh",
            # #3040 — research_price_quarantine_refresh. Same triangle as
            # price_quarantine_refresh (invoker + own source-lock + empty param
            # metadata, absent from SCHEDULED_JOBS), for the frozen research
            # corpus. The job that did NOT exist before #3040 is why a
            # RULE_SET_VERSION bump left 30,572 series reading zero bars with
            # no alarm; the two operator scripts were run_quarantine's only
            # callers.
            "research_price_quarantine_refresh",
            # #2394 §3.2 — strategy_backtest_run. MANUAL-TRIGGER-ONLY, and the
            # absence from SCHEDULED_JOBS is the deliberate visible choice this
            # test exists to force: criterion 5 requires a hold-out purpose and
            # an accessor that a cron fire cannot supply, so a scheduled fire
            # could only ever produce in-sample rows. Source-lock
            # "strategy_backtest" + five params in MANUAL_TRIGGER_JOB_METADATA
            # complete the triangle. ⚠ It does NOT share strategy_signal_scan's
            # lane — that one IS scheduled, and blocking the daily shadow track
            # record behind a ~30-50 minute backtest is the coupling §3 of the
            # runner spec split the two jobs to avoid.
            "strategy_backtest_run",
        }
        assert on_demand == expected_on_demand, (
            f"Unexpected on-demand invokers (update this test if intentional): "
            f"unexpected={sorted(on_demand - expected_on_demand)} "
            f"missing={sorted(expected_on_demand - on_demand)}"
        )


# ---------------------------------------------------------------------------
# Catch-up on boot
# ---------------------------------------------------------------------------

# Frozen "now" used across all catch-up tests so cadence arithmetic is
# deterministic.  Chosen to be after the daily 02:00 fire so a daily
# job with hour=2 whose last success is >24 h ago is overdue.
_NOW = datetime(2026, 4, 10, 3, 0, 0, tzinfo=UTC)

_DAILY_JOB = ScheduledJob(
    name="daily_job",
    description="test daily",
    cadence=Cadence.daily(hour=2, minute=0),
    source="db",  # PR1a — required field; arbitrary safe choice for test fixture
    catch_up_on_boot=True,
)

_NO_CATCHUP_JOB = ScheduledJob(
    name="no_catchup_job",
    description="test no catchup",
    cadence=Cadence.daily(hour=2, minute=0),
    source="db",
    catch_up_on_boot=False,
)

_PREREQ_MET_JOB = ScheduledJob(
    name="prereq_met_job",
    description="test with met prerequisite",
    cadence=Cadence.daily(hour=2, minute=0),
    source="db",
    catch_up_on_boot=True,
    prerequisite=lambda _conn: (True, ""),
)

_PREREQ_UNMET_JOB = ScheduledJob(
    name="prereq_unmet_job",
    description="test with unmet prerequisite",
    cadence=Cadence.daily(hour=2, minute=0),
    source="db",
    catch_up_on_boot=True,
    prerequisite=lambda _conn: (False, "no coverage rows"),
)


def _make_catchup_runtime(
    jobs: list[ScheduledJob],
    invokers: dict[str, object],
    monkeypatch: pytest.MonkeyPatch,
    latest_runs: dict[str, datetime] | None = None,
) -> tuple[JobRuntime, list[str]]:
    """Build a runtime wired for catch-up testing.

    Returns ``(runtime, fired)`` where ``fired`` accumulates the names
    of jobs submitted to the executor by ``_catch_up``.
    """
    # Replace SCHEDULED_JOBS with only the test jobs so the registry
    # lookup inside _catch_up finds them.
    monkeypatch.setattr("app.jobs.runtime.SCHEDULED_JOBS", jobs)

    # Stub the DB query.
    monkeypatch.setattr(
        "app.jobs.runtime.fetch_latest_successful_runs",
        lambda _conn, _names: latest_runs or {},
    )

    # Stub record_job_skip so catch-up can record skips without a real DB.
    # PR1b-2 (#1064): widened to accept ``params_snapshot`` kwarg.
    monkeypatch.setattr(
        "app.jobs.runtime.record_job_skip",
        lambda _conn, _name, _reason, **_kw: 0,
    )

    # PR1b-2 (#1064): stub the universal bootstrap_state gate to allow
    # so the per-job prereq path under test still executes. Tests for
    # the gate path itself live in tests/test_pr1b2_envelope_and_gate.py.
    monkeypatch.setattr(
        "app.jobs.runtime.check_bootstrap_state_gate",
        lambda _conn, **_kw: (True, ""),
    )
    # PR1b-2 (#1064): stub registry-default params materialiser +
    # validator so the catch-up loop's pre-skip path doesn't choke on
    # synthetic test job names not registered in SCHEDULED_JOBS.
    monkeypatch.setattr(
        "app.jobs.runtime.materialise_scheduled_params",
        lambda _name: {},
    )
    monkeypatch.setattr(
        "app.jobs.runtime.validate_job_params",
        lambda _name, params, **_kw: dict(params),
    )

    # Stub psycopg.connect so _catch_up gets a no-op connection.
    mock_conn = MagicMock()
    mock_conn.__enter__ = MagicMock(return_value=mock_conn)
    mock_conn.__exit__ = MagicMock(return_value=False)
    monkeypatch.setattr("app.jobs.runtime.psycopg.connect", lambda _url, **_kw: mock_conn)
    # #1071 — bypass the lock+fence prelude in catch-up tests; this
    # fixture's mocked psycopg.connect would otherwise return a
    # MagicMock whose ``cur.fetchone()`` reads as truthy and triggers
    # a false "fence held" branch, skipping every catch-up invoker.
    # PR1b-2 widened the JobInvoker contract; forward an empty params
    # dict to the test invoker.
    monkeypatch.setattr(
        "app.jobs.runtime.run_with_prelude",
        lambda _url, _name, invoker, **_kw: invoker(_kw.get("params") or {}) or True,
    )

    # Pin the clock.
    monkeypatch.setattr(
        "app.jobs.runtime.datetime",
        type("_FakeDT", (), {"now": staticmethod(lambda tz: _NOW)}),
    )

    # PR1b-2 (#1064): adapt zero-arg test invokers to the widened
    # JobInvoker contract. The catch-up loop calls invoker(params).
    from app.jobs.runtime import _adapt_zero_arg

    adapted = {
        name: _adapt_zero_arg(fn)  # type: ignore[arg-type]
        if callable(fn) and _is_zero_arg(fn)
        else fn
        for name, fn in invokers.items()
    }

    rt = JobRuntime(
        database_url="postgresql://stub/stub",
        invokers=adapted,  # type: ignore[arg-type]
    )

    # The caller tracks invocations via side-effects in the invoker
    # closures; the second return value is kept for signature compat.
    return rt, []


class TestCatchUpOnBoot:
    """Tests for ``JobRuntime._catch_up()``.

    Each test calls ``_catch_up()`` directly (not via ``start()``) so
    the scheduler registration path is not exercised — that is already
    covered by ``TestStartWiring``.
    """

    def test_catch_up_execution_uses_outer_budget_gate(
        self,
        patched_runtime: None,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        active = False
        fired = threading.Event()

        @contextmanager
        def tracked_slot(_job_name: str) -> Iterator[None]:
            nonlocal active
            assert not active
            active = True
            try:
                yield
            finally:
                active = False

        def invoker() -> None:
            assert active, "catch-up invoker ran outside execution slot"
            fired.set()

        monkeypatch.setattr("app.jobs.runtime._job_execution_slot", tracked_slot)
        rt, _ = _make_catchup_runtime(
            [_DAILY_JOB],
            {"daily_job": invoker},
            monkeypatch,
            latest_runs={},
        )
        rt._catch_up()
        rt._manual_executor.shutdown(wait=True)
        assert fired.is_set()

    def test_never_run_job_is_fired(
        self,
        patched_runtime: None,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        fired: list[str] = []

        def invoker() -> None:
            fired.append("daily_job")

        rt, _ = _make_catchup_runtime(
            [_DAILY_JOB],
            {"daily_job": invoker},
            monkeypatch,
            latest_runs={},  # no successful runs
        )
        rt._catch_up()
        rt._manual_executor.shutdown(wait=True)
        assert fired == ["daily_job"]

    def test_overdue_job_is_fired(
        self,
        patched_runtime: None,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        fired: list[str] = []

        def invoker() -> None:
            fired.append("daily_job")

        # Last success was 2 days ago — next fire would have been
        # yesterday at 02:00, which is before _NOW.
        two_days_ago = _NOW - timedelta(days=2)
        rt, _ = _make_catchup_runtime(
            [_DAILY_JOB],
            {"daily_job": invoker},
            monkeypatch,
            latest_runs={"daily_job": two_days_ago},
        )
        rt._catch_up()
        rt._manual_executor.shutdown(wait=True)
        assert fired == ["daily_job"]

    def test_current_job_is_not_fired(
        self,
        patched_runtime: None,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        fired: list[str] = []

        def invoker() -> None:
            fired.append("daily_job")

        # Last success was 30 minutes ago — next fire is tomorrow at
        # 02:00, which is after _NOW.
        recent = _NOW - timedelta(minutes=30)
        rt, _ = _make_catchup_runtime(
            [_DAILY_JOB],
            {"daily_job": invoker},
            monkeypatch,
            latest_runs={"daily_job": recent},
        )
        rt._catch_up()
        rt._manual_executor.shutdown(wait=True)
        assert fired == []

    def test_catch_up_on_boot_false_skips_never_run(
        self,
        patched_runtime: None,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        fired: list[str] = []

        def invoker() -> None:
            fired.append("no_catchup_job")

        rt, _ = _make_catchup_runtime(
            [_NO_CATCHUP_JOB],
            {"no_catchup_job": invoker},
            monkeypatch,
            latest_runs={},
        )
        rt._catch_up()
        rt._manual_executor.shutdown(wait=True)
        assert fired == []

    def test_db_failure_logs_and_does_not_crash(
        self,
        patched_runtime: None,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        monkeypatch.setattr("app.jobs.runtime.SCHEDULED_JOBS", [_DAILY_JOB])
        monkeypatch.setattr(
            "app.jobs.runtime.psycopg.connect",
            MagicMock(side_effect=RuntimeError("connection refused")),
        )
        monkeypatch.setattr(
            "app.jobs.runtime.datetime",
            type("_FakeDT", (), {"now": staticmethod(lambda tz: _NOW)}),
        )

        rt = JobRuntime(
            database_url="postgresql://stub/stub",
            invokers={"daily_job": lambda: None},  # type: ignore[dict-item]
        )
        # Must not raise; must log the failure.
        with caplog.at_level(logging.ERROR, logger="app.jobs.runtime"):
            rt._catch_up()
        assert "failed to query job_runs" in caplog.text

    def test_mixed_overdue_and_current(
        self,
        patched_runtime: None,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Only the overdue job fires; the current one is skipped."""
        fired: list[str] = []

        hourly_job = ScheduledJob(
            name="hourly_job",
            description="test hourly",
            cadence=Cadence.hourly(minute=5),
            source="db",  # PR1a — required field; arbitrary safe choice for test fixture
            catch_up_on_boot=True,
        )

        def daily_invoker() -> None:
            fired.append("daily_job")

        def hourly_invoker() -> None:
            fired.append("hourly_job")

        # daily_job: last success 2 days ago → overdue
        # hourly_job: last success 30 min ago → current
        rt, _ = _make_catchup_runtime(
            [_DAILY_JOB, hourly_job],
            {"daily_job": daily_invoker, "hourly_job": hourly_invoker},
            monkeypatch,
            latest_runs={
                "daily_job": _NOW - timedelta(days=2),
                "hourly_job": _NOW - timedelta(minutes=30),
            },
        )
        rt._catch_up()
        rt._manual_executor.shutdown(wait=True)
        assert fired == ["daily_job"]


# ---------------------------------------------------------------------------
# Catch-up with prerequisites
# ---------------------------------------------------------------------------


class TestCatchUpPrerequisites:
    """Tests for prerequisite-gated catch-up on boot."""

    def test_unmet_prerequisite_skips_overdue_job(
        self,
        patched_runtime: None,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        fired: list[str] = []

        def invoker() -> None:
            fired.append("prereq_unmet_job")

        rt, _ = _make_catchup_runtime(
            [_PREREQ_UNMET_JOB],
            {"prereq_unmet_job": invoker},
            monkeypatch,
            latest_runs={},  # never run → overdue
        )
        rt._catch_up()
        rt._manual_executor.shutdown(wait=True)
        assert fired == []  # skipped, not fired

    def test_met_prerequisite_fires_overdue_job(
        self,
        patched_runtime: None,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        fired: list[str] = []

        def invoker() -> None:
            fired.append("prereq_met_job")

        rt, _ = _make_catchup_runtime(
            [_PREREQ_MET_JOB],
            {"prereq_met_job": invoker},
            monkeypatch,
            latest_runs={},
        )
        rt._catch_up()
        rt._manual_executor.shutdown(wait=True)
        assert fired == ["prereq_met_job"]

    def test_mixed_prerequisites_only_met_jobs_fire(
        self,
        patched_runtime: None,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        fired: list[str] = []

        def met_invoker() -> None:
            fired.append("prereq_met_job")

        def unmet_invoker() -> None:
            fired.append("prereq_unmet_job")

        rt, _ = _make_catchup_runtime(
            [_PREREQ_MET_JOB, _PREREQ_UNMET_JOB],
            {"prereq_met_job": met_invoker, "prereq_unmet_job": unmet_invoker},
            monkeypatch,
            latest_runs={},
        )
        rt._catch_up()
        rt._manual_executor.shutdown(wait=True)
        assert fired == ["prereq_met_job"]

    def test_no_prerequisite_job_fires_normally(
        self,
        patched_runtime: None,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Jobs without a prerequisite (None) are always fired when overdue."""
        fired: list[str] = []

        def invoker() -> None:
            fired.append("daily_job")

        rt, _ = _make_catchup_runtime(
            [_DAILY_JOB],
            {"daily_job": invoker},
            monkeypatch,
            latest_runs={},
        )
        rt._catch_up()
        rt._manual_executor.shutdown(wait=True)
        assert fired == ["daily_job"]

    def test_prerequisite_check_records_skip(
        self,
        patched_runtime: None,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """When a prerequisite is unmet, record_job_skip is called."""
        skip_calls: list[tuple[str, str]] = []

        monkeypatch.setattr("app.jobs.runtime.SCHEDULED_JOBS", [_PREREQ_UNMET_JOB])
        monkeypatch.setattr(
            "app.jobs.runtime.fetch_latest_successful_runs",
            lambda _conn, _names: {},
        )
        monkeypatch.setattr(
            "app.jobs.runtime.record_job_skip",
            lambda _conn, name, reason, **_kw: skip_calls.append((name, reason)) or 0,
        )

        mock_conn = MagicMock()
        mock_conn.__enter__ = MagicMock(return_value=mock_conn)
        mock_conn.__exit__ = MagicMock(return_value=False)
        monkeypatch.setattr("app.jobs.runtime.psycopg.connect", lambda _url, **_kw: mock_conn)
        monkeypatch.setattr(
            "app.jobs.runtime.datetime",
            type("_FakeDT", (), {"now": staticmethod(lambda tz: _NOW)}),
        )

        from app.jobs.runtime import _adapt_zero_arg

        rt = JobRuntime(
            database_url="postgresql://stub/stub",
            invokers={"prereq_unmet_job": _adapt_zero_arg(lambda: None)},  # type: ignore[dict-item]
        )
        rt._catch_up()
        rt._manual_executor.shutdown(wait=True)
        assert len(skip_calls) == 1
        assert skip_calls[0] == ("prereq_unmet_job", "no coverage rows")


# ---------------------------------------------------------------------------
# Scheduled-fire prerequisite gate
# ---------------------------------------------------------------------------


class TestScheduledFirePrerequisite:
    """Tests for prerequisite checking in the scheduled-fire wrapper."""

    def test_unmet_prerequisite_skips_scheduled_fire(
        self,
        patched_runtime: None,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        invocations: list[int] = []

        def invoker() -> None:
            invocations.append(1)

        # Stub record_job_skip.
        monkeypatch.setattr(
            "app.jobs.runtime.record_job_skip",
            lambda _conn, _name, _reason, **_kw: 0,
        )

        # Stub psycopg.connect for the prerequisite check.
        mock_conn = MagicMock()
        mock_conn.__enter__ = MagicMock(return_value=mock_conn)
        mock_conn.__exit__ = MagicMock(return_value=False)
        monkeypatch.setattr("app.jobs.runtime.psycopg.connect", lambda _url, **_kw: mock_conn)
        monkeypatch.setattr("app.jobs.runtime.SCHEDULED_JOBS", [_PREREQ_UNMET_JOB])

        rt = _make_runtime({"prereq_unmet_job": invoker})
        from app.jobs.runtime import _adapt_zero_arg

        wrapped = rt._wrap_invoker("prereq_unmet_job", _adapt_zero_arg(invoker))
        wrapped()
        assert invocations == []  # invoker was NOT called

    def test_met_prerequisite_runs_scheduled_fire(
        self,
        patched_runtime: None,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        invocations: list[int] = []

        def invoker() -> None:
            invocations.append(1)

        mock_conn = MagicMock()
        mock_conn.__enter__ = MagicMock(return_value=mock_conn)
        mock_conn.__exit__ = MagicMock(return_value=False)
        monkeypatch.setattr("app.jobs.runtime.psycopg.connect", lambda _url, **_kw: mock_conn)
        monkeypatch.setattr("app.jobs.runtime.SCHEDULED_JOBS", [_PREREQ_MET_JOB])

        rt = _make_runtime({"prereq_met_job": invoker})
        # PR1b-2 widened JobInvoker; adapt for direct _wrap_invoker call.
        from app.jobs.runtime import _adapt_zero_arg

        wrapped = rt._wrap_invoker("prereq_met_job", _adapt_zero_arg(invoker))
        wrapped()
        assert invocations == [1]


# ---------------------------------------------------------------------------
# #1472 PR4a-bis — scheduled-fire gate + prereq share ONE connection
# ---------------------------------------------------------------------------


class _FakeCheckConn:
    """Stand-in for the pooled connection used by the scheduled-fire checks.

    Records the *rendered* SQL of ``execute`` calls (so the scoped
    ``statement_timeout`` set/reset can be asserted) and lets the test
    observe ``autocommit`` toggling. Crucially it mimics Postgres
    rejecting a bound protocol parameter on a ``SET`` utility statement
    (``SET ... = $1`` → syntax error) — that is the regression a pure
    MagicMock hides, since SET does not accept ``%s`` params.
    """

    def __init__(self, *, raise_on_set_timeout: bool = False) -> None:
        self.autocommit = False
        self.executed: list[str] = []
        self._raise_on_set_timeout = raise_on_set_timeout

    def execute(self, sql: object, params: object = None) -> MagicMock:
        as_string = getattr(sql, "as_string", None)
        text = str(as_string(None)) if callable(as_string) else str(sql)
        if params is not None and text.lstrip().upper().startswith("SET "):
            raise psycopg.errors.SyntaxError("cannot bind parameter in SET utility statement")
        if self._raise_on_set_timeout and text.startswith("SET statement_timeout = 1"):
            # Simulate the scoped-timeout SET failing AFTER autocommit was
            # flipped, to pin the restore-on-setup-failure discipline.
            raise psycopg.OperationalError("connection broke during SET")
        self.executed.append(text)
        return MagicMock()

    def __enter__(self) -> _FakeCheckConn:
        return self

    def __exit__(self, *exc: object) -> bool:
        return False


class _FakePool:
    """Minimal ``ConnectionPool`` stand-in: counts checkouts and can raise
    on ``__enter__`` to simulate ``PoolTimeout``."""

    def __init__(self, conn: _FakeCheckConn, *, enter_exc: BaseException | None = None) -> None:
        self._conn = conn
        self._enter_exc = enter_exc
        self.connection_calls = 0

    def connection(self) -> object:
        self.connection_calls += 1
        pool = self

        class _CM:
            def __enter__(self) -> _FakeCheckConn:
                if pool._enter_exc is not None:
                    raise pool._enter_exc
                return pool._conn

            def __exit__(self, *exc: object) -> bool:
                return False

        return _CM()


def _scheduled_job(
    name: str,
    *,
    prerequisite: object = None,
    exempt: bool = False,
) -> ScheduledJob:
    return ScheduledJob(
        name=name,
        description=f"PR4a-bis test job {name}",
        cadence=Cadence.daily(hour=2, minute=0),
        source="db",
        catch_up_on_boot=True,
        prerequisite=prerequisite,  # type: ignore[arg-type]
        exempt_from_universal_bootstrap_gate=exempt,
    )


class TestScheduledFireSharedCheckConnection:
    """#1472 PR4a-bis: the bootstrap-gate + prerequisite checks must reuse a
    single connection per fire (not two raw ``psycopg.connect()``), with a
    scoped+reset ``statement_timeout``, and must fail OPEN on any infra blip
    so a slow/failed connect can never pin ``max_instances`` forever."""

    def _build(
        self,
        monkeypatch: pytest.MonkeyPatch,
        job: ScheduledJob,
        *,
        pool: _FakePool | None,
        invocations: list[int],
    ) -> JobRuntime:
        from app.jobs.runtime import _adapt_zero_arg

        monkeypatch.setattr("app.jobs.runtime.SCHEDULED_JOBS", [job])

        def invoker() -> None:
            invocations.append(1)

        return JobRuntime(
            database_url="postgresql://stub/stub",
            invokers={job.name: _adapt_zero_arg(invoker)},  # type: ignore[dict-item]
            pool=pool,  # type: ignore[arg-type]  # _FakePool is a structural stand-in
        )

    def test_gate_and_prereq_share_one_pooled_connection(
        self,
        patched_runtime: None,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        conn = _FakeCheckConn()
        pool = _FakePool(conn)
        gate_conns: list[object] = []
        prereq_conns: list[object] = []

        monkeypatch.setattr(
            "app.jobs.runtime.check_bootstrap_state_gate",
            lambda c, **_kw: (gate_conns.append(c), (True, ""))[1],
        )
        monkeypatch.setattr("app.jobs.runtime.record_job_skip", lambda *_a, **_kw: 0)
        job = _scheduled_job(
            "shared_conn_job",
            prerequisite=lambda c: (prereq_conns.append(c), (True, ""))[1],
        )
        invocations: list[int] = []
        rt = self._build(monkeypatch, job, pool=pool, invocations=invocations)

        rt._wrap_invoker(job.name, rt._invokers[job.name])()

        # ONE checkout served BOTH checks (collapsed two raw connects → one).
        assert pool.connection_calls == 1
        assert len(gate_conns) == 1 and len(prereq_conns) == 1
        assert gate_conns[0] is conn and prereq_conns[0] is conn
        # Job ran (both checks passed).
        assert invocations == [1]
        # statement_timeout scoped to this connection then reset; autocommit
        # restored so the next pool borrower is not polluted. The value is
        # composed as a server-side LITERAL (15000), never a bound %s param
        # (SET rejects bound params — regression guard in _FakeCheckConn).
        assert "SET statement_timeout = 15000" in conn.executed
        assert "SET statement_timeout = DEFAULT" in conn.executed
        assert conn.autocommit is False

    def test_pool_open_failure_fails_open(
        self,
        patched_runtime: None,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        from psycopg_pool import PoolTimeout

        pool = _FakePool(_FakeCheckConn(), enter_exc=PoolTimeout("pool exhausted"))
        monkeypatch.setattr("app.jobs.runtime.record_job_skip", lambda *_a, **_kw: 0)
        job = _scheduled_job("pool_timeout_job", prerequisite=lambda _c: (True, ""))
        invocations: list[int] = []
        rt = self._build(monkeypatch, job, pool=pool, invocations=invocations)

        rt._wrap_invoker(job.name, rt._invokers[job.name])()

        # Connection never obtained → fail OPEN → job runs (never wedge).
        assert invocations == [1]

    def test_gate_exception_does_not_bypass_unmet_prereq(
        self,
        patched_runtime: None,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        # A gate-check error must fail open for the GATE only — the prereq
        # still runs on the shared connection and can still skip the fire
        # (semantics preserved from the two prior independent try blocks).
        conn = _FakeCheckConn()
        pool = _FakePool(conn)
        skips: list[str] = []

        def _boom_gate(_c: object, **_kw: object) -> tuple[bool, str]:
            raise RuntimeError("gate check blew up")

        monkeypatch.setattr("app.jobs.runtime.check_bootstrap_state_gate", _boom_gate)
        monkeypatch.setattr(
            "app.jobs.runtime.record_job_skip",
            lambda _c, _n, reason, **_kw: skips.append(reason) or 0,
        )
        job = _scheduled_job(
            "gate_boom_prereq_unmet_job",
            prerequisite=lambda _c: (False, "no coverage rows"),
        )
        invocations: list[int] = []
        rt = self._build(monkeypatch, job, pool=pool, invocations=invocations)

        rt._wrap_invoker(job.name, rt._invokers[job.name])()

        assert pool.connection_calls == 1  # still ONE connection
        assert invocations == []  # prereq skip still wins
        assert skips == ["no coverage rows"]

    def test_setup_failure_restores_autocommit_and_fails_open(
        self,
        patched_runtime: None,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        # If the scoped-timeout SET raises AFTER autocommit was flipped, the
        # connection must NOT re-enter the pool with autocommit=True
        # (psycopg_pool does not reset it), and the fire must run (fail open).
        conn = _FakeCheckConn(raise_on_set_timeout=True)
        pool = _FakePool(conn)
        monkeypatch.setattr("app.jobs.runtime.record_job_skip", lambda *_a, **_kw: 0)
        job = _scheduled_job("setup_fail_job", prerequisite=lambda _c: (True, ""))
        invocations: list[int] = []
        rt = self._build(monkeypatch, job, pool=pool, invocations=invocations)

        rt._wrap_invoker(job.name, rt._invokers[job.name])()

        assert conn.autocommit is False  # restored despite setup failure
        assert invocations == [1]  # failed open → job ran

    def test_exempt_no_prereq_opens_no_connection(
        self,
        patched_runtime: None,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        conn = _FakeCheckConn()
        pool = _FakePool(conn)
        job = _scheduled_job("exempt_no_prereq_job", exempt=True, prerequisite=None)
        invocations: list[int] = []
        rt = self._build(monkeypatch, job, pool=pool, invocations=invocations)

        rt._wrap_invoker(job.name, rt._invokers[job.name])()

        # No gate (exempt) + no prereq → no check connection opened at all.
        assert pool.connection_calls == 0
        assert invocations == [1]

    def test_fallback_collapses_to_single_raw_connect(
        self,
        patched_runtime: None,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        # pool=None (in-process API runtime / unit tests): the checks fall
        # back to a single OWNED raw connection reused for both — still
        # collapsed two→one (the prior code opened two).
        connect_calls: list[object] = []
        conn = _FakeCheckConn()

        def _fake_connect(_url: object, **_kw: object) -> _FakeCheckConn:
            connect_calls.append(_url)
            return conn

        monkeypatch.setattr("app.jobs.runtime.psycopg.connect", _fake_connect)
        monkeypatch.setattr("app.jobs.runtime.check_bootstrap_state_gate", lambda _c, **_kw: (True, ""))
        monkeypatch.setattr("app.jobs.runtime.record_job_skip", lambda *_a, **_kw: 0)
        job = _scheduled_job("fallback_single_connect_job", prerequisite=lambda _c: (True, ""))
        invocations: list[int] = []
        rt = self._build(monkeypatch, job, pool=None, invocations=invocations)

        rt._wrap_invoker(job.name, rt._invokers[job.name])()

        assert len(connect_calls) == 1  # ONE connect for both checks
        assert invocations == [1]


class TestStartCatchUpEnvGate:
    """Tests for the ``EBULL_SKIP_CATCH_UP`` env-var gate on ``start()``.

    The gate wraps the ``self._catch_up()`` call at the end of ``start()``
    so pytest sessions can enter the FastAPI lifespan without firing real
    overdue APScheduler jobs. Direct calls to ``rt._catch_up()`` are
    NOT gated (covered in ``TestCatchUpOnBoot``).
    """

    def test_env_var_set_skips_catch_up_in_start(
        self,
        patched_runtime: None,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        from app.jobs import runtime as rt_mod

        calls: list[str] = []
        monkeypatch.setattr(
            rt_mod.JobRuntime,
            "_catch_up",
            lambda self: calls.append("called"),
        )
        monkeypatch.setenv("EBULL_SKIP_CATCH_UP", "1")

        rt = rt_mod.JobRuntime(database_url="postgresql://stub/stub")
        try:
            rt.start()
            assert calls == [], "start() must skip _catch_up() when EBULL_SKIP_CATCH_UP=1"
        finally:
            rt.shutdown()

    def test_env_var_unset_runs_catch_up_in_start(
        self,
        patched_runtime: None,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        from app.jobs import runtime as rt_mod

        calls: list[str] = []
        monkeypatch.setattr(
            rt_mod.JobRuntime,
            "_catch_up",
            lambda self: calls.append("called"),
        )
        monkeypatch.delenv("EBULL_SKIP_CATCH_UP", raising=False)

        rt = rt_mod.JobRuntime(database_url="postgresql://stub/stub")
        try:
            rt.start()
            assert calls == ["called"], "start() must invoke _catch_up() when env var unset"
        finally:
            rt.shutdown()

    def test_env_var_zero_runs_catch_up_in_start(
        self,
        patched_runtime: None,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Exact-match gate: only '1' skips. Any other value fires catch-up.

        Lets a developer override the conftest.py default with
        EBULL_SKIP_CATCH_UP=0 pytest to reproduce catch-up bugs.
        """
        from app.jobs import runtime as rt_mod

        calls: list[str] = []
        monkeypatch.setattr(
            rt_mod.JobRuntime,
            "_catch_up",
            lambda self: calls.append("called"),
        )
        monkeypatch.setenv("EBULL_SKIP_CATCH_UP", "0")

        rt = rt_mod.JobRuntime(database_url="postgresql://stub/stub")
        try:
            rt.start()
            assert calls == ["called"], "EBULL_SKIP_CATCH_UP=0 must still fire catch-up"
        finally:
            rt.shutdown()


class TestShutdownBoundedWait:
    """Bounded shutdown — a hung scheduler/executor must NOT block
    lifespan teardown indefinitely. The shutdown call escalates to
    ``wait=False`` after ``timeout_s`` seconds and returns.
    """

    def test_hung_scheduler_does_not_block_shutdown(
        self, patched_runtime: None, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """When ``shutdown(wait=True)`` hangs, ``JobRuntime.shutdown``
        abandons the daemon thread after ``timeout_s`` and returns.
        No concurrent ``shutdown(wait=False)`` re-entry — that's
        unsafe for APScheduler (Codex review)."""
        import time

        rt = _make_runtime({"j1": lambda: None})
        rt.start()

        def _hang(*args: object, **kwargs: object) -> None:
            threading.Event().wait()  # blocks forever

        monkeypatch.setattr(rt._scheduler, "shutdown", _hang)
        monkeypatch.setattr(rt._manual_executor, "shutdown", lambda *a, **kw: None)

        start = time.monotonic()
        rt.shutdown(timeout_s=0.5)
        elapsed = time.monotonic() - start
        # Bounded by 0.5s timeout + thread join overhead. Without the
        # fix this would hang forever; allow generous slack.
        assert elapsed < 5.0, f"shutdown took {elapsed:.2f}s, expected <5s"

    def test_hung_executor_does_not_block_shutdown(
        self, patched_runtime: None, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Same bounded wait + abandon for the manual executor."""
        import time

        rt = _make_runtime({"j1": lambda: None})
        rt.start()

        def _hang(*args: object, **kwargs: object) -> None:
            threading.Event().wait()

        monkeypatch.setattr(rt._scheduler, "shutdown", lambda *a, **kw: None)
        monkeypatch.setattr(rt._manual_executor, "shutdown", _hang)

        start = time.monotonic()
        rt.shutdown(timeout_s=0.5)
        elapsed = time.monotonic() - start
        assert elapsed < 5.0, f"shutdown took {elapsed:.2f}s"


class TestShutdownDoesNotBlockOnInflightJobs:
    """#657 — shutdown must NOT wait for in-flight jobs. APScheduler is
    stopped with wait=False; the manual executor with wait=False +
    cancel_futures=True. Recovery is the boot reaper's job."""

    def test_scheduler_shutdown_uses_wait_false(self, patched_runtime: None, monkeypatch: pytest.MonkeyPatch) -> None:
        """The previous impl used wait=True and routinely hit the 30s
        cap on edits-during-fundamentals-sync, causing the uvicorn
        --reload supervisor to give up and exit dirty. wait=False
        means in-flight jobs get hard-killed by process exit and the
        boot reaper transitions their orphaned sync_runs / layer rows
        on the next startup."""
        rt = _make_runtime({"j1": lambda: None})
        rt.start()

        captured: dict[str, object] = {}

        def fake_scheduler_shutdown(*args: object, **kwargs: object) -> None:
            captured["scheduler_kwargs"] = kwargs
            captured["scheduler_args"] = args

        monkeypatch.setattr(rt._scheduler, "shutdown", fake_scheduler_shutdown)
        monkeypatch.setattr(rt._manual_executor, "shutdown", lambda *a, **kw: None)

        rt.shutdown()

        assert captured["scheduler_kwargs"] == {"wait": False}

    def test_executor_shutdown_uses_wait_false_and_cancel_futures(
        self, patched_runtime: None, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """cancel_futures=True drops manual triggers that are still
        queued so they don't keep the executor alive past shutdown.
        In-flight ones get hard-killed by process exit."""
        rt = _make_runtime({"j1": lambda: None})
        rt.start()

        captured: dict[str, object] = {}

        def fake_executor_shutdown(*args: object, **kwargs: object) -> None:
            captured["executor_kwargs"] = kwargs

        monkeypatch.setattr(rt._scheduler, "shutdown", lambda *a, **kw: None)
        monkeypatch.setattr(rt._manual_executor, "shutdown", fake_executor_shutdown)

        rt.shutdown()

        assert captured["executor_kwargs"] == {"wait": False, "cancel_futures": True}

    def test_inflight_job_does_not_delay_shutdown(self, patched_runtime: None, monkeypatch: pytest.MonkeyPatch) -> None:
        """Real-process simulation: a manual trigger submits a job that
        sleeps long; shutdown must return promptly because we no longer
        wait for it. The previous wait=True path would have blocked
        until the sleep completed."""
        import time

        slept_for = 60.0  # job would sleep 60s if waited on
        rt = _make_runtime({"slow": lambda: time.sleep(slept_for)})
        rt.start()
        rt._manual_executor.submit(lambda: time.sleep(slept_for))

        start = time.monotonic()
        rt.shutdown()
        elapsed = time.monotonic() - start
        assert elapsed < 2.0, (
            f"shutdown took {elapsed:.2f}s — should be sub-second with wait=False; "
            f"a value near {slept_for}s would mean wait=True regressed"
        )

    def test_default_timeout_is_short(self, patched_runtime: None) -> None:
        """Default timeout is the belt-and-suspenders cap for the case
        where the underlying shutdown(wait=False) call ITSELF wedges
        (very rare). 5s is short enough that the uvicorn supervisor
        does not give up on the relaunch but long enough to absorb
        any cleanup the libraries do."""
        import inspect

        sig = inspect.signature(JobRuntime.shutdown)
        default = sig.parameters["timeout_s"].default
        assert default <= 10.0, (
            f"shutdown default timeout is {default}s — should be <=10s so "
            f"the uvicorn --reload supervisor does not abandon the relaunch"
        )


# ---------------------------------------------------------------------------
# #1174 — fund-stage invoker registration (R1-R4)
# ---------------------------------------------------------------------------


class TestFundStageInvokerRegistration:
    """Spec §6 R1-R4: the two new fund-stage invokers (``mf_directory_sync``
    + ``sec_n_csr_bootstrap_drain``) are registered in ``_INVOKERS`` BEFORE
    ``VALID_JOB_NAMES`` is derived, so the listener boundary at
    ``app/jobs/listener.py:114`` (which validates against ``VALID_JOB_NAMES``)
    accepts both job names.
    """

    def test_r1_mf_directory_sync_registered(self) -> None:
        from app.jobs.runtime import _INVOKERS
        from app.workers.scheduler import (
            JOB_MF_DIRECTORY_SYNC,
            mf_directory_sync,
        )

        assert JOB_MF_DIRECTORY_SYNC in _INVOKERS
        assert _INVOKERS[JOB_MF_DIRECTORY_SYNC] is mf_directory_sync

    def test_r2_sec_n_csr_bootstrap_drain_registered(self) -> None:
        from app.jobs.runtime import _INVOKERS
        from app.workers.scheduler import (
            JOB_SEC_N_CSR_BOOTSTRAP_DRAIN,
            sec_n_csr_bootstrap_drain,
        )

        assert JOB_SEC_N_CSR_BOOTSTRAP_DRAIN in _INVOKERS
        assert _INVOKERS[JOB_SEC_N_CSR_BOOTSTRAP_DRAIN] is sec_n_csr_bootstrap_drain

    def test_r3_both_in_valid_job_names(self) -> None:
        from app.jobs.runtime import VALID_JOB_NAMES

        assert "mf_directory_sync" in VALID_JOB_NAMES
        assert "sec_n_csr_bootstrap_drain" in VALID_JOB_NAMES

    def test_r4_listener_boundary_accepts_both_job_names(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Exercise the actual listener dispatch boundary at
        ``app/jobs/listener.py:_dispatch_manual_job``.

        The listener rejects unknown job names via
        ``mark_request_rejected`` before reaching the runtime; accepted
        names land at ``runtime.submit_manual_with_request``. We patch
        both branches and assert each new job name reaches the
        accepted path.

        Codex 2 WARNING — the prior R4 only checked membership/callability,
        not the dispatch boundary itself.
        """
        from app.jobs import listener as listener_module

        rejected_calls: list[tuple[int, str]] = []
        accepted_calls: list[str] = []

        def fake_reject(conn, request_id, *, error_msg):
            del conn
            rejected_calls.append((request_id, error_msg))

        def fake_submit_manual_with_request(job_name, *, request_id, mode, params):
            del request_id, mode, params
            accepted_calls.append(job_name)

        monkeypatch.setattr(listener_module, "mark_request_rejected", fake_reject)

        fake_runtime = MagicMock(spec=listener_module.JobRuntime)
        fake_runtime.submit_manual_with_request = fake_submit_manual_with_request

        for i, name in enumerate(("mf_directory_sync", "sec_n_csr_bootstrap_drain")):
            listener_module._dispatch_manual_job(
                runtime=fake_runtime,
                request_id=1000 + i,
                job_name=name,
                payload=None,
                mode=None,
            )

        # Both names reached the runtime — neither rejected at the listener gate.
        assert sorted(accepted_calls) == ["mf_directory_sync", "sec_n_csr_bootstrap_drain"]
        assert rejected_calls == []


class TestMisfireVisibilityAndGrace:
    """#2880 — an APScheduler ``EVENT_JOB_MISSED`` must leave a row behind.

    Before this, a fire the executor reached later than ``misfire_grace_time``
    was discarded with no ``job_runs`` row, no retry candidate and no reset of
    the schedule-missed clock — so a once-daily job lost its whole slot while
    the console still read green off yesterday's success.
    """

    def test_per_job_grace_reaches_add_job_only_when_set(
        self, patched_runtime: None, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """``misfire_grace_seconds`` is an opt-in override, not a default."""
        from app.workers.scheduler import JOB_ORCHESTRATOR_FULL_SYNC, JOB_PORTFOLIO_EOD_SNAPSHOT

        kwargs_by_id: dict[str, dict[str, object]] = {}

        rt = _make_runtime(
            {
                JOB_ORCHESTRATOR_FULL_SYNC: lambda: None,
                JOB_PORTFOLIO_EOD_SNAPSHOT: lambda: None,
            }
        )

        def fake_add_job(*args: object, **kwargs: object) -> None:
            kwargs_by_id[str(kwargs.get("id", ""))] = dict(kwargs)

        monkeypatch.setattr(rt._scheduler, "add_job", fake_add_job)
        monkeypatch.setattr(rt._scheduler, "start", lambda: None)
        monkeypatch.setattr(rt, "_catch_up", lambda: None)

        rt.start()

        from apscheduler.util import undefined

        eod = kwargs_by_id[f"recurring:{JOB_PORTFOLIO_EOD_SNAPSHOT}"]
        assert eod["misfire_grace_time"] == 4 * 60 * 60
        # Every other job inherits the 1-second ``job_defaults`` value.
        # ``undefined`` is the sentinel ``add_job`` strips before applying
        # ``job_defaults``; ``None`` would mean "never misfire" and is a
        # different, much worse, thing to pass by accident.
        assert kwargs_by_id[f"recurring:{JOB_ORCHESTRATOR_FULL_SYNC}"]["misfire_grace_time"] is undefined

    def test_missed_fire_records_skip_stamped_at_the_lost_slot(
        self, patched_runtime: None, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from apscheduler.events import EVENT_JOB_MISSED, JobExecutionEvent

        from app.services.ops_monitor import MISFIRE_SKIP_PREFIX

        scheduled_for = datetime(2026, 8, 21, 22, 30, tzinfo=UTC)
        recorded: list[tuple[str, str, datetime | None]] = []

        @contextmanager
        def fake_conn() -> Iterator[object]:
            yield object()

        monkeypatch.setattr("app.jobs.runtime.background_write_connection", fake_conn)
        monkeypatch.setattr(
            "app.jobs.runtime.record_job_skip",
            lambda _conn, name, reason, **kw: recorded.append((name, reason, kw.get("now"))) or 1,
        )

        rt = _make_runtime({})
        rt._on_job_missed(
            JobExecutionEvent(EVENT_JOB_MISSED, "recurring:portfolio_eod_snapshot", "default", scheduled_for)
        )

        assert len(recorded) == 1
        name, reason, now = recorded[0]
        assert name == "portfolio_eod_snapshot"
        assert reason.startswith(MISFIRE_SKIP_PREFIX)
        assert scheduled_for.isoformat() in reason
        # Stamped at the LOST slot, not at detection time — the row has to sit
        # where the fire belonged or it says nothing about which slot was lost.
        assert now == scheduled_for

    def test_missed_fire_without_a_scheduled_time_still_records(
        self, patched_runtime: None, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The defensive branch: APScheduler always supplies
        ``scheduled_run_time`` on ``EVENT_JOB_MISSED``, so this path exists only
        so a malformed event degrades to a row rather than to nothing. The row
        must still land — losing the fire silently is the defect being fixed —
        and ``now=None`` lets ``record_job_skip`` stamp its own clock, because
        there is no lost slot to point at.
        """
        from apscheduler.events import EVENT_JOB_MISSED, JobExecutionEvent

        from app.services.ops_monitor import MISFIRE_SKIP_PREFIX

        recorded: list[tuple[str, str, datetime | None]] = []

        @contextmanager
        def fake_conn() -> Iterator[object]:
            yield object()

        monkeypatch.setattr("app.jobs.runtime.background_write_connection", fake_conn)
        monkeypatch.setattr(
            "app.jobs.runtime.record_job_skip",
            lambda _conn, name, reason, **kw: recorded.append((name, reason, kw.get("now"))) or 1,
        )

        rt = _make_runtime({})
        rt._on_job_missed(JobExecutionEvent(EVENT_JOB_MISSED, "recurring:portfolio_eod_snapshot", "default", None))

        assert len(recorded) == 1
        name, reason, now = recorded[0]
        assert name == "portfolio_eod_snapshot"
        assert reason.startswith(MISFIRE_SKIP_PREFIX)
        assert "no scheduled_run_time" in reason
        assert now is None

    def test_missed_listener_ignores_manual_job_ids(
        self, patched_runtime: None, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from apscheduler.events import EVENT_JOB_MISSED, JobExecutionEvent

        recorded: list[str] = []
        monkeypatch.setattr(
            "app.jobs.runtime.record_job_skip",
            lambda _conn, name, _reason, **_kw: recorded.append(name) or 1,
        )

        rt = _make_runtime({})
        rt._on_job_missed(JobExecutionEvent(EVENT_JOB_MISSED, "manual:whatever", "default", datetime.now(UTC)))

        assert recorded == []

    def test_missed_listener_never_raises_into_event_dispatch(
        self, patched_runtime: None, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A listener that raised would break APScheduler's dispatch loop.

        The write runs on a pool thread during exactly the congestion that
        caused the misfire, so its failure must stay contained.
        """
        from apscheduler.events import EVENT_JOB_MISSED, JobExecutionEvent

        @contextmanager
        def exploding_conn() -> Iterator[object]:
            raise RuntimeError("pool exhausted")
            yield  # pragma: no cover

        monkeypatch.setattr("app.jobs.runtime.background_write_connection", exploding_conn)

        rt = _make_runtime({})
        rt._on_job_missed(
            JobExecutionEvent(EVENT_JOB_MISSED, "recurring:portfolio_eod_snapshot", "default", datetime.now(UTC))
        )

    def test_missed_fire_arms_an_opted_in_job_anchored_at_observation(
        self, patched_runtime: None, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """#2603 — a misfire on an opted-in job stamps ``next_retry_at``.

        ⚠ The ARM is anchored at observation time while the ROW stays backdated
        to the lost slot. Both halves are asserted here because they pull in
        opposite directions and a future edit is likely to "tidy" them into
        agreement: a slot-anchored arm on a 3-hour-late misfire would fall due
        three hours in the past.
        """
        from apscheduler.events import EVENT_JOB_MISSED, JobExecutionEvent

        from app.services.ops_monitor import RETRY_BASE_SECONDS
        from app.workers.scheduler import JOB_CORE_REBALANCE_OBSERVATION

        # Three hours late, so a slot-anchored arm would be visibly in the past.
        scheduled_for = datetime.now(UTC) - timedelta(hours=3)
        executed: list[tuple[str, dict[str, object]]] = []
        recorded: list[datetime | None] = []

        class _Conn:
            def execute(self, sql: str, params: dict[str, object]) -> None:
                executed.append((sql, params))

        @contextmanager
        def fake_conn() -> Iterator[object]:
            yield _Conn()

        monkeypatch.setattr("app.jobs.runtime.background_write_connection", fake_conn)
        monkeypatch.setattr(
            "app.jobs.runtime.record_job_skip",
            lambda _conn, _name, _reason, **kw: recorded.append(kw.get("now")) or 4242,
        )

        rt = _make_runtime({JOB_CORE_REBALANCE_OBSERVATION: lambda: None})
        rt._on_job_missed(
            JobExecutionEvent(EVENT_JOB_MISSED, f"recurring:{JOB_CORE_REBALANCE_OBSERVATION}", "default", scheduled_for)
        )

        assert recorded == [scheduled_for]  # the ROW sits at the lost slot
        assert len(executed) == 1
        sql, params = executed[0]
        assert "next_retry_at" in sql
        assert params["id"] == 4242
        assert params["delay"] == RETRY_BASE_SECONDS
        # The ARM is anchored at observation, i.e. ~now, NOT three hours ago.
        observed = params["observed"]
        assert isinstance(observed, datetime)
        assert observed > scheduled_for + timedelta(hours=2)

    def test_missed_fire_does_not_arm_a_job_that_did_not_opt_in(
        self, patched_runtime: None, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """``portfolio_eod_snapshot`` takes the GRACE route, not the re-arm one.

        Admission is the per-job flag and #2603 added a second caller, not a
        second route — so a job without ``rearm_on_lost_fire`` still records its
        misfire and is not armed.
        """
        from apscheduler.events import EVENT_JOB_MISSED, JobExecutionEvent

        from app.workers.scheduler import JOB_PORTFOLIO_EOD_SNAPSHOT

        executed: list[str] = []

        class _Conn:
            def execute(self, sql: str, _params: dict[str, object]) -> None:
                executed.append(sql)

        @contextmanager
        def fake_conn() -> Iterator[object]:
            yield _Conn()

        monkeypatch.setattr("app.jobs.runtime.background_write_connection", fake_conn)
        monkeypatch.setattr("app.jobs.runtime.record_job_skip", lambda *_a, **_kw: 7)

        rt = _make_runtime({JOB_PORTFOLIO_EOD_SNAPSHOT: lambda: None})
        rt._on_job_missed(
            JobExecutionEvent(EVENT_JOB_MISSED, f"recurring:{JOB_PORTFOLIO_EOD_SNAPSHOT}", "default", datetime.now(UTC))
        )

        assert executed == []

    def test_missed_fire_without_a_scheduled_time_records_but_does_not_arm(
        self, patched_runtime: None, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An unknown slot is not an on-time slot (Codex ckpt-2).

        The malformed-event branch exists only to preserve telemetry. With no
        ``scheduled_run_time`` there is no lateness, so the dominance test has
        nothing to test — arming there would re-dispatch on no evidence at all.
        The row must still land; not arming is the pre-#2603 floor.
        """
        from apscheduler.events import EVENT_JOB_MISSED, JobExecutionEvent

        from app.workers.scheduler import JOB_CORE_REBALANCE_OBSERVATION

        recorded: list[str] = []
        executed: list[str] = []

        class _Conn:
            def execute(self, sql: str, _params: dict[str, object]) -> None:
                executed.append(sql)

        @contextmanager
        def fake_conn() -> Iterator[object]:
            yield _Conn()

        monkeypatch.setattr("app.jobs.runtime.background_write_connection", fake_conn)
        monkeypatch.setattr(
            "app.jobs.runtime.record_job_skip",
            lambda _conn, name, _reason, **_kw: recorded.append(name) or 1,
        )

        rt = _make_runtime({JOB_CORE_REBALANCE_OBSERVATION: lambda: None})
        rt._on_job_missed(
            JobExecutionEvent(EVENT_JOB_MISSED, f"recurring:{JOB_CORE_REBALANCE_OBSERVATION}", "default", None)
        )

        assert recorded == [JOB_CORE_REBALANCE_OBSERVATION]
        assert executed == []

    def test_a_failing_arm_still_leaves_the_committed_skip_row(
        self, patched_runtime: None, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Arming is best-effort: an unarmed skip is the pre-#2603 safe floor.

        The telemetry row is the thing that must survive — losing the fire
        SILENTLY is the defect this whole path exists to fix, so a stamping
        failure must not cost the row or raise into APScheduler's dispatch.
        """
        from apscheduler.events import EVENT_JOB_MISSED, JobExecutionEvent

        from app.workers.scheduler import JOB_CORE_REBALANCE_OBSERVATION

        recorded: list[str] = []

        class _Conn:
            def execute(self, _sql: str, _params: dict[str, object]) -> None:
                raise RuntimeError("stamp failed")

        @contextmanager
        def fake_conn() -> Iterator[object]:
            yield _Conn()

        monkeypatch.setattr("app.jobs.runtime.background_write_connection", fake_conn)
        monkeypatch.setattr(
            "app.jobs.runtime.record_job_skip",
            lambda _conn, name, _reason, **_kw: recorded.append(name) or 1,
        )

        rt = _make_runtime({JOB_CORE_REBALANCE_OBSERVATION: lambda: None})
        rt._on_job_missed(
            JobExecutionEvent(
                EVENT_JOB_MISSED, f"recurring:{JOB_CORE_REBALANCE_OBSERVATION}", "default", datetime.now(UTC)
            )
        )

        assert recorded == [JOB_CORE_REBALANCE_OBSERVATION]

    def test_grace_opt_in_is_an_explicit_allow_list(self) -> None:
        """A late fire is only safe for a job indifferent to its own fire time.

        ``execute_approved_orders`` is the counter-example the policy exists
        for: its contract is that execution happens at the scheduled time, not
        as a surprise catch-up hours later. Adding a name here is a deliberate
        act — assert the set so one cannot be opted in silently.
        """
        from app.workers.scheduler import SCHEDULED_JOBS

        opted_in = {j.name for j in SCHEDULED_JOBS if j.misfire_grace_seconds is not None}
        # #2985 added ``quotes_refresh``: its hourly sample is keyed by the bucket
        # it lands in, so a discarded fire is a permanently missing #2833
        # observation. Its ceiling is derived in
        # ``test_quotes_refresh_grace_cannot_reach_the_next_bucket``.
        #
        # #3118 added ``core_candidate_quote_refresh``, and the reason is the
        # opposite shape: it is INDIFFERENT to its own fire time — any fire inside
        # the slot refreshes the same ten quotes — while being the only producer
        # that covers a venue session's opening window. It shares the quote lane's
        # single permit with ``quotes_refresh``, whose body runs ~40-90s, so the
        # 1-second default would discard a fire that landed during the :23 sweep for
        # no reason at all. Ceiling derived in
        # ``test_the_core_quote_grace_cannot_reach_the_next_fire``.
        #
        # #3471 added the two AI-trial jobs: each body bounds its own lateness (the decision
        # run refuses on its target session's date; execution refuses outside the session and
        # before 15:00 UTC) and is idempotent (one claim per session, one funding decision per
        # signal), so a delayed fire can only do in-window work.
        assert opted_in == {
            "portfolio_eod_snapshot",
            "quotes_refresh",
            "core_candidate_quote_refresh",
            "ai_trial_decision_run",
            "ai_trial_execute",
            # #3515 — fund-v1's decision run: the same target-date guard and one claim per session.
            "ai_trial_fund_decision_run",
        }

    def test_grace_cannot_reach_the_next_frontier_advance(self) -> None:
        """The EOD grace must expire before the sweep that moves its anchor.

        ``portfolio_eod_snapshot`` stamps ``MAX(price_daily.price_date)`` over
        held instruments. ``orchestrator_full_sync`` is what advances that
        frontier, so a grace window reaching past it would let a late fire
        write the FOLLOWING session under the previous slot's identity.
        """
        from app.workers.scheduler import (
            JOB_ORCHESTRATOR_FULL_SYNC,
            JOB_PORTFOLIO_EOD_SNAPSHOT,
            SCHEDULED_JOBS,
            compute_next_run,
        )

        by_name = {j.name: j for j in SCHEDULED_JOBS}
        eod = by_name[JOB_PORTFOLIO_EOD_SNAPSHOT]
        full_sync = by_name[JOB_ORCHESTRATOR_FULL_SYNC]
        assert eod.misfire_grace_seconds is not None

        anchor = datetime(2026, 1, 1, tzinfo=UTC)
        eod_fire = compute_next_run(eod.cadence, anchor)
        next_sweep = compute_next_run(full_sync.cadence, eod_fire)
        assert eod.misfire_grace_seconds < (next_sweep - eod_fire).total_seconds()


class TestReservedLaneSchedulerExecutors:
    """#2985 — a reserved lane needs its own APScheduler executor, not just a semaphore.

    Measured 2026-09-13: ``quotes_refresh``'s 03:23 fire was dequeued **2801.5s**
    late and discarded as a misfire, losing the 03:00 quote-observation bucket for
    good. It never reached its reserved semaphore or its own source lock — both of
    which were free. 50 of the 63 registered jobs share ONE general permit, and a
    job blocked on that permit still owns the APScheduler worker thread it was
    dispatched on, so ten parked fires exhaust the 10-thread default pool and every
    other lane's fires queue behind them.
    """

    def test_reserved_lane_runs_while_every_default_worker_is_parked(self) -> None:
        """The exact shape that failed at 03:23 — and it must now pass."""
        for lane in runtime._DISPATCH_POOL_LANES:
            assert self._fires_with_pool_parked("default", lane), f"{lane} starved by the default pool"

    def test_default_lane_is_starved_by_the_same_setup(self) -> None:
        """Control arm: proves the harness reproduces the bug it claims to fix.

        Without this, a test that passes for an unrelated reason (the pool never
        actually filled, the hogs returned early) reads as a green reservation.
        """
        assert not self._fires_with_pool_parked("default", "default")

    def test_a_sec_fire_survives_a_fully_parked_general_pool(self) -> None:
        """#3220's regression, reproducing the 2026-09-18 04:23:00,792 log line.

        ``sec_atom_fast_lane`` is on ``sec_rate``, which had 4 free permits at the
        time, and it still lost its 03:15 fire — dequeued 480.8 s late in the same
        millisecond ``orchestrator_full_sync`` released a ``default`` worker, because
        every one of those ten workers was parked on the single ``general_non_sec``
        permit. Both lanes are now their own pool, so filling one cannot reach the
        other.
        """
        assert self._fires_with_pool_parked(runtime.EXECUTION_LANE_GENERAL, runtime.EXECUTION_LANE_SEC), (
            "a general-lane pool jam still reaches the sec lane"
        )

    def test_the_general_pool_jam_is_real(self) -> None:
        """Control arm for the above — the same jam DOES block another general fire.

        Without it, ``test_a_sec_fire_survives_a_fully_parked_general_pool`` passes
        whenever the harness fails to fill the pool at all.
        """
        assert not self._fires_with_pool_parked(runtime.EXECUTION_LANE_GENERAL, runtime.EXECUTION_LANE_GENERAL)

    @staticmethod
    def _fires_with_pool_parked(jammed_alias: str, probe_alias: str) -> bool:
        """Fill every worker of *jammed_alias*, then fire one job on *probe_alias*."""
        from apscheduler.schedulers.background import BackgroundScheduler

        release = threading.Event()
        parked = threading.Semaphore(0)
        ran = threading.Event()

        def hog() -> None:
            parked.release()
            release.wait(timeout=30)

        executors = runtime.build_scheduler_executors()
        workers = executors[jammed_alias]._pool._max_workers
        scheduler = BackgroundScheduler(
            timezone="UTC",
            executors=executors,
            job_defaults={"coalesce": True, "misfire_grace_time": 1, "max_instances": 1},
        )
        scheduler.start()
        try:
            now = datetime.now(UTC)
            # One hog per worker of the jammed pool, plus two that must queue behind
            # them — the queue is what carried the misfire in the production case.
            for index in range(workers + 2):
                scheduler.add_job(
                    hog,
                    "date",
                    run_date=now,
                    id=f"hog-{index}",
                    executor=jammed_alias,
                    misfire_grace_time=3600,
                )
            for _ in range(workers):
                assert parked.acquire(timeout=30), f"{jammed_alias} pool never filled — harness is not reproducing"

            scheduler.add_job(
                ran.set,
                "date",
                run_date=datetime.now(UTC),
                id="probe",
                executor=probe_alias,
                misfire_grace_time=3600,
            )
            return ran.wait(timeout=3)
        finally:
            release.set()
            scheduler.shutdown(wait=False)

    def test_every_alias_used_is_registered_on_the_scheduler(self) -> None:
        """⚠ APScheduler resolves the alias when the fire is DUE, not at ``add_job``.

        An unregistered alias therefore survives registration and removes the job at
        its first fire. Asserting ``job.executor`` alone would not catch that, so
        this checks the alias against the executor map production builds.
        """
        from app.workers.scheduler import SCHEDULED_JOBS

        registered = set(runtime.build_scheduler_executors())
        for job in SCHEDULED_JOBS:
            assert runtime._scheduler_executor_alias(job.name) in registered, job.name

    def test_reserved_pool_is_at_least_its_lane_permits(self) -> None:
        """A pool smaller than the semaphore would re-create the starvation inside the lane."""
        executors = runtime.build_scheduler_executors()
        for lane in runtime._DISPATCH_POOL_LANES:
            permits = runtime.EXECUTION_LANE_PERMITS[lane]
            assert executors[lane]._pool._max_workers >= permits, lane

    def test_every_reserved_lane_has_a_dispatch_thread_per_member(self) -> None:
        """A reserved lane needs a worker for every job that can queue on it.

        ⚠ This replaces #2985's "exactly one job per reserved lane" (#3118).  That
        assertion pinned the COUNT, but the property it was protecting is the one
        its own docstring named: *"one worker per reserved lane is sufficient ONLY
        while one job uses it"*.  Stated as ``workers >= members`` the condition is
        explicit rather than implied by a literal, and a second member is admitted
        only together with the thread that keeps it from queueing against the first
        — which is what ``build_scheduler_executors`` now sizes for.

        It does NOT relax the concurrency bound: PERMITS are unchanged, so the
        members still serialise on the lane semaphore and the connection budget is
        untouched.
        """
        from app.workers.scheduler import SCHEDULED_JOBS

        executors = runtime.build_scheduler_executors()
        for lane in runtime._DISPATCH_POOL_LANES:
            members = [j.name for j in SCHEDULED_JOBS if runtime.execution_lane_for(j.name) == lane]
            assert members, f"{lane} has no registered job — a reserved lane with no member is dead capacity"
            assert executors[lane]._pool._max_workers >= len(members), f"{lane} has {members}"

    def test_an_etoro_source_buys_no_lane(self) -> None:
        """#3189 finding 9 — ``source`` and the execution lane are different budgets.

        A ``source`` buys a JOB-OVERLAP bucket — one ``JobLock`` shared by that
        lane's members (``app/jobs/sources.py``). It buys nothing from
        ``execution_lane_for``, which knows ``sec_rate``, the paper cycle and
        the core-preflight producers and nothing else — so every job listed
        below dispatches on the GENERAL executor and takes a general semaphore
        permit, whichever source lane it sits on.

        ⚠ Nor does a ``source`` buy a share of the eToro request budget, which
        this docstring used to claim. ``Lane``'s own text has recorded since
        #1478 that a lane is a job-overlap bucket and not a rate limiter, and
        #2603 leaned on exactly that to move the two core jobs onto their own
        lanes.

        A comment on ``recommendation_order_reconcile`` claimed the opposite
        ("joining an existing lane buys a dispatch thread"), which is how a
        reader ends up believing the hourly claim release is insulated from
        general-lane contention. It is not: lanemates waited up to 1032.7 s for
        admission in the 7 days to 2026-09-18. Asserted rather than commented,
        because this repo has already been here — "a comment saying a predicate
        is shared is not a shared predicate" (#2942, PR #3168 round 2).
        """
        from app.jobs.sources import source_for
        from app.workers.scheduler import (
            JOB_CORE_ELIGIBILITY_REFRESH,
            JOB_CORE_REBALANCE_OBSERVATION,
            JOB_EXECUTE_APPROVED_ORDERS,
            JOB_RECOMMENDATION_ORDER_RECONCILE,
        )

        # ⚠ The two core jobs LEFT ``etoro`` in #2603 (2026-09-19) — the candle
        # sweep holds that lane 3.2-3.8h a day and the daily observation had
        # never completed a run. They are kept here, on their new lanes, because
        # the invariant this test guards is not about the string "etoro": it is
        # that a SOURCE lane buys nothing from ``execution_lane_for``, which
        # knows only ``sec_rate``, the paper cycle and the core-preflight
        # producers. Minting two new source lanes and still landing on the
        # general executor is the sharpest available statement of that, and it
        # doubles as the #1472 guard — if either mover had bought a lane, the
        # connection budget (usable 27, demand 27) would fail boot.
        expected_sources = {
            JOB_RECOMMENDATION_ORDER_RECONCILE: "etoro",
            JOB_EXECUTE_APPROVED_ORDERS: "etoro",
            JOB_CORE_REBALANCE_OBSERVATION: "etoro_core_rebalance",
            JOB_CORE_ELIGIBILITY_REFRESH: "etoro_core_eligibility",
        }
        for name, expected_source in expected_sources.items():
            assert source_for(name) == expected_source
            assert runtime.execution_lane_for(name) == runtime.EXECUTION_LANE_GENERAL, (
                f"{name} is sourced {expected_source!r} and must still run on the general "
                "lane — if it moved, the connection budget was re-reviewed and this test's "
                "premise (and the comment beside `source=`) needs rewriting"
            )

    def test_reserved_lane_membership_is_an_explicit_allow_list(self) -> None:
        """⚠ The pool now GROWS to fit its members, so membership must be the reviewed act.

        Review WARNING on #3118: with ``max(permits, members)`` sizing, a future job
        assigned to a reserved lane would enlarge that lane's dispatch pool silently,
        with no pass over the semaphore and connection-budget assumptions the
        assignment rests on (dev profile, measured 2026-09-16: usable 27, demand 27 —
        ZERO headroom, so raising a lane's PERMITS is not currently affordable).

        This restores what #2985's ``len(members) == 1`` was really buying — the
        decision surfacing in review — without pinning the count to a literal that
        was only ever incidentally 1. Adding a name here is a deliberate act; the
        same shape as ``NON_GATED_SCHEDULED`` and the misfire-grace allow list.
        """
        from app.workers.scheduler import (
            JOB_AI_TRIAL_DECISION_RUN,
            JOB_AI_TRIAL_EXECUTE,
            JOB_AI_TRIAL_FUND_DECISION_RUN,
            JOB_CORE_CANDIDATE_QUOTE_REFRESH,
            JOB_MOMENTUM_BOOK,
            JOB_QUOTES_REFRESH,
            JOB_RANKING_POT_EXECUTE,
            JOB_STRATEGY_HALT_FEED_REFRESH,
            JOB_STRATEGY_PAPER_CYCLE,
            SCHEDULED_JOBS,
        )

        expected = {
            # #3471 — the AI trial's jobs are paper-lifecycle work; on the single general
            # permit the nightly model call would park every other non-SEC job.
            runtime.EXECUTION_LANE_PAPER: {
                JOB_STRATEGY_PAPER_CYCLE,
                JOB_AI_TRIAL_DECISION_RUN,
                JOB_AI_TRIAL_EXECUTE,
                # #3515 — fund-v1's decision run, the same paper-lifecycle work as v1's.
                JOB_AI_TRIAL_FUND_DECISION_RUN,
                # #2842 — the ranking pot's entries, the same submission path under the allocator lock.
                JOB_RANKING_POT_EXECUTE,
                # #3822 — the momentum book's exits and entries, the same path under the allocator lock.
                # Reviewed against PERMITS (unchanged at 1) and the connection budget (unchanged: membership
                # costs a dispatch thread, not a permit). Its ~30 formation-day entries hold the lane for a
                # few minutes once a month, delaying the 5-minute paper cycle as the pot's entries do.
                JOB_MOMENTUM_BOOK,
            },
            runtime.EXECUTION_LANE_QUOTE: {
                JOB_QUOTES_REFRESH,
                JOB_CORE_CANDIDATE_QUOTE_REFRESH,
                # #3159 — the third core-preflight freshness producer. Reviewed against
                # PERMITS (unchanged at 1) and the connection budget (unchanged, because
                # membership costs a dispatch thread and not a permit).
                JOB_STRATEGY_HALT_FEED_REFRESH,
            },
        }
        assert set(expected) == set(runtime._RESTRICTED_LANES), (
            "a restricted lane was added or removed without updating this allow list"
        )
        for lane, names in expected.items():
            actual = {j.name for j in SCHEDULED_JOBS if runtime.execution_lane_for(j.name) == lane}
            assert actual == names, (
                f"{lane} membership is {sorted(actual)}, expected {sorted(names)} — "
                "a job joining a reserved lane grows its dispatch pool and must be reviewed "
                "against EXECUTION_LANE_PERMITS and the connection budget first"
            )

    def test_the_core_quote_producer_is_on_the_reserved_quote_lane(self) -> None:
        """#3118 Codex ckpt-2 P1 — on the general lane a five-minute fire queues
        behind whatever holds the single general permit, which includes multi-hour
        backfills. A producer that exists to cover a 53-minute session-open window
        cannot be starved for hours by unrelated work.
        """
        from app.workers.scheduler import JOB_CORE_CANDIDATE_QUOTE_REFRESH, JOB_QUOTES_REFRESH

        assert runtime.execution_lane_for(JOB_CORE_CANDIDATE_QUOTE_REFRESH) == runtime.EXECUTION_LANE_QUOTE
        assert runtime._scheduler_executor_alias(JOB_CORE_CANDIDATE_QUOTE_REFRESH) == runtime.EXECUTION_LANE_QUOTE
        # ⚠ And it did NOT buy that by taking the hourly job's reservation.
        assert runtime.execution_lane_for(JOB_QUOTES_REFRESH) == runtime.EXECUTION_LANE_QUOTE
        assert runtime.EXECUTION_LANE_PERMITS[runtime.EXECUTION_LANE_QUOTE] == 1

    def test_the_halt_feed_producer_is_on_the_reserved_lane(self) -> None:
        """#3159 — the halt feed is a core-preflight freshness producer like the quotes.

        On the general lane its fire shared ONE permit with 49 other jobs, including
        ``sec_filing_documents_ingest`` (mean 346 s, max 1,989 s over 7 days) and a
        4,181 s ownership backfill.  ``_job_execution_slot``'s fallback acquire is an
        unbounded block that still owns the fire's executor thread and its APScheduler
        instance slot, so a parked fire suppressed its own successors with
        ``max_instances_active`` — 119 times in 7 days, 105 of them spanned by a
        concurrent general-lane run — and drove in-session feed age to 1,560 s against
        a 450 s bound.  Reproduce with ``scripts/measure_3159_halt_feed_lane.py``.
        """
        from app.workers.scheduler import JOB_STRATEGY_HALT_FEED_REFRESH

        assert runtime.execution_lane_for(JOB_STRATEGY_HALT_FEED_REFRESH) == runtime.EXECUTION_LANE_QUOTE
        assert runtime._scheduler_executor_alias(JOB_STRATEGY_HALT_FEED_REFRESH) == runtime.EXECUTION_LANE_QUOTE
        assert JOB_STRATEGY_HALT_FEED_REFRESH in runtime._CORE_PREFLIGHT_FRESHNESS_PRODUCERS

    def test_the_halt_feed_bound_still_leaves_slack_for_one_lane_peer(self) -> None:
        """The lane move BOUNDS the wait; it does not remove it.

        Permits stay at 1, so a halt-feed fire that collides with a lane peer waits for
        that peer's whole body before its own 0.50 s run.  The budget for that wait is
        the slack between the bound and one cadence period, and the fix is only sound
        while the slack exceeds the peer's runtime (worst measured: ``quotes_refresh``
        at 85 s against 150 s of slack — ``scripts/measure_3159_halt_feed_lane.py``).

        ⚠ This asserts the DERIVATION, not the peer's runtime, which no constant
        declares.  Inputs that fail it: re-cadencing the job to at or above its bound,
        lowering ``CORE_MAX_HALT_FEED_AGE_SECONDS`` below one period, or raising the
        lane's permits so two bodies contend for the connection budget this lane was
        sized against.  A peer that merely becomes SLOWER is caught by the measurement
        script, not here, and that is stated rather than papered over.
        """
        from app.services.strategy_core_preflight import CORE_MAX_HALT_FEED_AGE_SECONDS
        from app.workers.scheduler import JOB_STRATEGY_HALT_FEED_REFRESH, SCHEDULED_JOBS

        job = next(j for j in SCHEDULED_JOBS if j.name == JOB_STRATEGY_HALT_FEED_REFRESH)
        assert job.cadence.interval_minutes is not None
        period_seconds = job.cadence.interval_minutes * 60
        slack = CORE_MAX_HALT_FEED_AGE_SECONDS - period_seconds
        assert slack > 0, (
            f"the halt-feed bound ({CORE_MAX_HALT_FEED_AGE_SECONDS}s) is not above one cadence "
            f"period ({period_seconds}s), so a healthy feed refuses in the tail of every cycle"
        )
        assert runtime.EXECUTION_LANE_PERMITS[runtime.EXECUTION_LANE_QUOTE] == 1, (
            "the lane move assumed members SERIALISE on one permit; raising permits changes "
            "the connection budget and must be reviewed against it (dev: usable 27, demand 27)"
        )

    def test_an_etoro_outage_cannot_hold_the_quote_lane_past_the_halt_feed_slack(self) -> None:
        """#3189 finding 2 — the slack must cover the peers' COMBINED hold, not one peer.

        The peers serialise, so a halt-feed fire can wait for every body ahead of it.
        Healthy bodies fit (30 d on dev: ``quotes_refresh`` max 89 s, the core quote job
        24 s). An eToro 5xx outage did not: ``quotes_refresh`` retried all 28 chunks and
        held the permit 286 s, and the halt feed waited 175 s behind it (2026-11-22).

        This pins the outage half from constants: the breaker's chunk count times one
        chunk's retry backoff, charged once for EACH eToro peer, must leave room in the
        slack. ⚠ It counts backoff sleeps, not request latency, and a transport TIMEOUT
        outage costs up to 30 s per attempt: that residual is stated at
        ``_RATES_CONSECUTIVE_FAILURE_LIMIT``, not hidden here.
        """
        from app.providers.implementations.etoro import _RATES_CONSECUTIVE_FAILURE_LIMIT
        from app.providers.resilient_client import _DEFAULT_BACKOFF
        from app.services.strategy_core_preflight import CORE_MAX_HALT_FEED_AGE_SECONDS
        from app.workers.scheduler import (
            JOB_CORE_CANDIDATE_QUOTE_REFRESH,
            JOB_QUOTES_REFRESH,
            JOB_STRATEGY_HALT_FEED_REFRESH,
            SCHEDULED_JOBS,
        )

        job = next(j for j in SCHEDULED_JOBS if j.name == JOB_STRATEGY_HALT_FEED_REFRESH)
        assert job.cadence.interval_minutes is not None
        slack = CORE_MAX_HALT_FEED_AGE_SECONDS - job.cadence.interval_minutes * 60
        etoro_peers = [
            name
            for name in (JOB_QUOTES_REFRESH, JOB_CORE_CANDIDATE_QUOTE_REFRESH)
            if runtime.execution_lane_for(name) == runtime.execution_lane_for(JOB_STRATEGY_HALT_FEED_REFRESH)
        ]
        outage_hold = len(etoro_peers) * _RATES_CONSECUTIVE_FAILURE_LIMIT * sum(_DEFAULT_BACKOFF)
        assert outage_hold < slack / 2, (
            f"an eToro outage can hold the quote lane for {outage_hold}s of backoff alone, which "
            f"leaves under half of the {slack}s halt-feed slack for request latency"
        )

    def test_the_core_quote_grace_cannot_reach_the_next_fire(self) -> None:
        """DERIVED from the interval, so a re-cadence cannot leave it overlapping.

        A grace at or above the period would admit a fire while its successor is
        already due, putting two bodies on a lane whose semaphore holds one.
        """
        from app.workers.scheduler import (
            CORE_QUOTE_REFRESH_INTERVAL_MINUTES,
            JOB_CORE_CANDIDATE_QUOTE_REFRESH,
            SCHEDULED_JOBS,
        )

        job = next(j for j in SCHEDULED_JOBS if j.name == JOB_CORE_CANDIDATE_QUOTE_REFRESH)
        period_seconds = CORE_QUOTE_REFRESH_INTERVAL_MINUTES * 60
        assert job.cadence.interval_minutes == CORE_QUOTE_REFRESH_INTERVAL_MINUTES
        assert job.misfire_grace_seconds is not None
        assert 0 < job.misfire_grace_seconds < period_seconds

    def test_default_pool_size_still_matches_apschedulers_own_default(self) -> None:
        """Before #2985 the default pool was IMPLICIT — registering the executor map
        made it explicit, so the literal must be pinned to the library's own default
        rather than to a remembered value. If APScheduler changes it, this fails here
        instead of silently re-sizing the pool every non-reserved job shares.
        """
        import inspect

        from apscheduler.executors.pool import ThreadPoolExecutor as APSchedulerThreadPoolExecutor

        library_default = inspect.signature(APSchedulerThreadPoolExecutor.__init__).parameters["max_workers"].default
        assert runtime._DEFAULT_EXECUTOR_MAX_WORKERS == library_default

    def test_no_registered_job_dispatches_on_the_shared_default_pool(self) -> None:
        """#3220 inverts #2985's ``test_non_reserved_lanes_stay_on_the_default_executor``.

        That test pinned ``sec_rate`` and ``general_non_sec`` to ``default`` and said
        so explicitly — *"this PR does not re-shape them"*. Re-shaping them IS this
        change, so the assertion is inverted rather than deleted: a job silently
        falling back to the shared pool is the defect, and 61 of 65 doing it is what
        cost ``sec_atom_fast_lane`` its fire while its own lane was idle.

        ``default`` still exists — APScheduler's ``add_job`` defaults to it — it just
        has no registered member.
        """
        from app.workers.scheduler import SCHEDULED_JOBS

        assert SCHEDULED_JOBS, "no registered jobs — this assertion would be vacuous"
        for job in SCHEDULED_JOBS:
            assert runtime._scheduler_executor_alias(job.name) != "default", job.name

    def test_every_lane_with_a_permit_has_a_dispatch_pool(self) -> None:
        """The two constants are derived from each other and must not drift apart.

        A lane present in ``EXECUTION_LANE_PERMITS`` but absent from
        ``_DISPATCH_POOL_LANES`` would silently route its members back onto the
        shared pool — the state this ticket fixes, re-entered by omission.
        """
        assert set(runtime._DISPATCH_POOL_LANES) == set(runtime.EXECUTION_LANE_PERMITS)
        assert set(runtime._RESTRICTED_LANES) <= set(runtime._DISPATCH_POOL_LANES)

    def test_execution_lane_precedence_and_unknown_name_fallback(self) -> None:
        """SEC source wins over the reserved job names; an unregistered name → general."""
        from app.workers.scheduler import (
            JOB_QUOTES_REFRESH,
            JOB_SEC_ATOM_FAST_LANE,
            JOB_STRATEGY_PAPER_CYCLE,
        )

        assert runtime.execution_lane_for(JOB_SEC_ATOM_FAST_LANE) == runtime.EXECUTION_LANE_SEC
        assert runtime.execution_lane_for(JOB_QUOTES_REFRESH) == runtime.EXECUTION_LANE_QUOTE
        assert runtime.execution_lane_for(JOB_STRATEGY_PAPER_CYCLE) == runtime.EXECUTION_LANE_PAPER
        # ``source_for`` raises KeyError — the conservative classification is the
        # smaller non-SEC allowance, which is what it was before #2985 too.
        assert runtime.execution_lane_for("no-such-job-2985") == runtime.EXECUTION_LANE_GENERAL

    def test_lane_permits_match_the_connection_budget_constants(self) -> None:
        """This mapping re-expresses ``pg_settings``' budget; it must not become a second opinion."""
        from app.db.pg_settings import (
            JOBS_GENERAL_NON_SEC_MAX_CONCURRENCY,
            JOBS_PAPER_LIFECYCLE_MAX_CONCURRENCY,
            JOBS_QUOTE_OBSERVATION_MAX_CONCURRENCY,
        )
        from app.jobs.sec_lane_gate import SEC_LANE_MAX_CONCURRENCY

        assert runtime.EXECUTION_LANE_PERMITS == {
            runtime.EXECUTION_LANE_SEC: SEC_LANE_MAX_CONCURRENCY,
            runtime.EXECUTION_LANE_GENERAL: JOBS_GENERAL_NON_SEC_MAX_CONCURRENCY,
            runtime.EXECUTION_LANE_PAPER: JOBS_PAPER_LIFECYCLE_MAX_CONCURRENCY,
            runtime.EXECUTION_LANE_QUOTE: JOBS_QUOTE_OBSERVATION_MAX_CONCURRENCY,
        }

    def test_quotes_refresh_grace_cannot_reach_the_next_bucket(self) -> None:
        """The ceiling is DERIVED from the cadence minute, never written down.

        ``sample_bucket`` truncates ``observed_at`` to the hour, so a fire admitted
        at or after the boundary can only land in the next bucket. APScheduler
        admits while ``now - run_time <= grace``, hence the strict inequality.
        """
        from app.workers.scheduler import (
            JOB_QUOTES_REFRESH,
            QUOTES_REFRESH_MINUTE,
            SCHEDULED_JOBS,
            hourly_bucket_grace_seconds,
        )

        job = next(j for j in SCHEDULED_JOBS if j.name == JOB_QUOTES_REFRESH)
        assert job.cadence.kind == "hourly"
        # The registered cadence is the source of truth for the derivation.
        assert job.cadence.minute == QUOTES_REFRESH_MINUTE
        seconds_to_bucket_end = (60 - job.cadence.minute) * 60
        grace = job.misfire_grace_seconds
        assert grace is not None, "quotes_refresh must opt out of the 1-second default"
        assert grace == hourly_bucket_grace_seconds(job.cadence.minute)
        assert grace < seconds_to_bucket_end

    def test_scheduler_wide_fire_policy_is_unchanged(self) -> None:
        """#2985 re-shapes dispatch only — coalescing, instances and the default grace hold."""
        runtime_obj = JobRuntime(invokers={}, database_url="postgresql://stub/stub")
        defaults = runtime_obj._scheduler._job_defaults
        assert defaults["coalesce"] is True
        assert defaults["max_instances"] == 1
        assert defaults["misfire_grace_time"] == 1


class TestLateAdmissionRefusal:
    """#3220 — the second way a fire arrives late, and the one grace cannot see.

    APScheduler tests ``misfire_grace_time`` inside ``run_job``, i.e. BEFORE the
    wrapper runs, and the wrapper's outermost statement is an unbounded
    ``_job_execution_slot`` acquire. Admissions of 990-1410 s were measured on the
    general lane on 2026-09-18, so a fire can pass the one-second grace and then
    submit orders 23 minutes later with nothing rechecking its age.

    ⚠ Every arm pins ``now`` to the job's own slot. Reading the wall clock would
    make the result depend on the hour the suite runs, which for a daily job is a
    24-hour swing across the very boundary under test.
    """

    ORDER_SLOT = datetime(2026, 9, 19, 6, 30, tzinfo=UTC)
    EOD_SLOT = datetime(2026, 9, 18, 22, 30, tzinfo=UTC)

    @staticmethod
    @contextmanager
    def _slot_wait(job_name: str, seconds: float) -> Iterator[None]:
        """Publish the wait the way ``_job_execution_slot`` does."""
        token = runtime._execution_slot_wait_seconds.set((job_name, seconds))
        try:
            yield
        finally:
            runtime._execution_slot_wait_seconds.reset(token)

    def _verdict(self, job_name: str, slot: datetime, *, waited: float, dispatch_late: float = 0.0):
        """Run the check for a fire dispatched ``dispatch_late`` after ``slot`` that
        then waited ``waited`` seconds for admission."""
        with self._slot_wait(job_name, waited):
            return runtime.late_admission_seconds(job_name, now=slot + timedelta(seconds=dispatch_late + waited))

    def test_a_job_that_has_not_opted_in_is_never_refused(self) -> None:
        """The default must stay "run it" — most general-lane jobs park for minutes
        and running late is the better outcome for them."""
        from app.workers.scheduler import JOB_SEC_MANIFEST_WORKER

        with self._slot_wait(JOB_SEC_MANIFEST_WORKER, 1_410.0):
            assert runtime.late_admission_seconds(JOB_SEC_MANIFEST_WORKER) is None

    def test_the_order_job_is_refused_past_its_own_grace(self) -> None:
        from app.workers.scheduler import JOB_EXECUTE_APPROVED_ORDERS

        assert self._verdict(JOB_EXECUTE_APPROVED_ORDERS, self.ORDER_SLOT, waited=1_380.6) == pytest.approx(1_380.6)

    def test_an_immediate_or_within_grace_admission_is_not_refused(self) -> None:
        """Both boundary arms. ``0.0`` is the only admission this job has ever
        actually recorded, so refusing it would refuse the observed case."""
        from app.workers.scheduler import JOB_EXECUTE_APPROVED_ORDERS

        grace = runtime.effective_misfire_grace_seconds(JOB_EXECUTE_APPROVED_ORDERS)
        for waited in (0.0, float(grace)):
            assert self._verdict(JOB_EXECUTE_APPROVED_ORDERS, self.ORDER_SLOT, waited=waited) is None, waited

    def test_an_unknown_wait_is_not_refused(self) -> None:
        """``None`` means no slot of this job's own — a direct or bootstrap
        invocation, or another job's enclosing slot. Refusing on an unknown wait
        would refuse the fires we know least about."""
        from app.workers.scheduler import JOB_EXECUTE_APPROVED_ORDERS

        assert runtime.current_execution_slot_wait_seconds(JOB_EXECUTE_APPROVED_ORDERS) is None
        assert runtime.late_admission_seconds(JOB_EXECUTE_APPROVED_ORDERS, now=self.ORDER_SLOT) is None

    def test_another_jobs_slot_does_not_supply_the_wait(self) -> None:
        """#3189 finding 13 — a slot can enclose another job's work, and the
        orchestrator's admission must not be attributed to the layer beneath it."""
        from app.workers.scheduler import JOB_EXECUTE_APPROVED_ORDERS, JOB_ORCHESTRATOR_FULL_SYNC

        with self._slot_wait(JOB_ORCHESTRATOR_FULL_SYNC, 1_380.6):
            assert runtime.late_admission_seconds(JOB_EXECUTE_APPROVED_ORDERS, now=self.ORDER_SLOT) is None

    def test_dispatch_lateness_and_admission_wait_compose(self) -> None:
        """⚠⚠ Codex ckpt-2 round 3 — the defect this class was first written with.

        The two sources add up, and bounding them separately does not bound the sum.
        A 22:30 EOD fire dispatched at 02:20 is inside its 4 h grace, and a further
        20-minute wait is inside it too — but admission at 02:40 is past the 02:30
        ceiling the grace exists to express, and a longer one crosses the 03:00
        sweep and resolves a LATER snapshot_date.
        """
        from app.workers.scheduler import JOB_PORTFOLIO_EOD_SNAPSHOT

        grace = runtime.effective_misfire_grace_seconds(JOB_PORTFOLIO_EOD_SNAPSHOT)
        dispatch_late = grace - 600.0  # 03:50 after the 22:30 slot — inside the grace
        waited = 1_200.0  # also inside the grace on its own
        assert dispatch_late <= grace and waited <= grace
        assert self._verdict(
            JOB_PORTFOLIO_EOD_SNAPSHOT, self.EOD_SLOT, waited=waited, dispatch_late=dispatch_late
        ) == pytest.approx(dispatch_late + waited)

    def test_the_eod_snapshots_ceiling_is_enforced_after_admission(self) -> None:
        """The 4 h grace is a CEILING chosen by construction — due 22:30, next
        frontier-advancing sweep at 03:00. Enforced only at dispatch it bounds
        nothing, because the wait comes after it."""
        from app.workers.scheduler import JOB_PORTFOLIO_EOD_SNAPSHOT

        grace = runtime.effective_misfire_grace_seconds(JOB_PORTFOLIO_EOD_SNAPSHOT)
        assert grace == 4 * 60 * 60
        assert self._verdict(JOB_PORTFOLIO_EOD_SNAPSHOT, self.EOD_SLOT, waited=float(grace)) is None
        assert self._verdict(JOB_PORTFOLIO_EOD_SNAPSHOT, self.EOD_SLOT, waited=grace + 1.0) == pytest.approx(
            grace + 1.0
        )

    def test_a_fire_more_than_one_period_late_is_still_refused(self) -> None:
        """``previous_scheduled_run`` would return a NEWER slot and read as barely
        late, which is why the check takes ``max(wait, now - slot)``."""
        from app.workers.scheduler import JOB_EXECUTE_APPROVED_ORDERS

        waited = 25 * 60 * 60.0  # more than the daily period
        assert self._verdict(JOB_EXECUTE_APPROVED_ORDERS, self.ORDER_SLOT, waited=waited) == pytest.approx(waited)

    def test_refuse_late_admission_is_an_explicit_allow_list(self) -> None:
        """Adding a name here is a deliberate act — the same shape as the
        ``rearm_on_lost_fire`` and restricted-lane allow lists. A job that refuses a
        late admission LOSES that fire, so the field is not a safe default.

        ⚠ Deliberately NOT every job carrying a ``misfire_grace_seconds``. The two
        quote producers set one because their fire must not be admitted while its
        successor is due, and they sit on the quote lane where the longest admission
        measured is 13.1 s — refusing them would trade a bounded wait for the lost
        observation bucket #2934 exists to prevent.
        """
        from app.workers.scheduler import (
            JOB_EXECUTE_APPROVED_ORDERS,
            JOB_PORTFOLIO_EOD_SNAPSHOT,
            SCHEDULED_JOBS,
        )

        assert {j.name for j in SCHEDULED_JOBS if j.refuse_late_admission} == {
            JOB_EXECUTE_APPROVED_ORDERS,
            JOB_PORTFOLIO_EOD_SNAPSHOT,
        }

    def test_a_refusing_job_must_have_an_exactly_periodic_cadence(self) -> None:
        """``previous_scheduled_run`` returns ``None`` for monthly/yearly, which
        degrades the check to the wait-only bound. Safe, but it would silently stop
        enforcing the deadline the opt-in was added for."""
        from app.workers.scheduler import SCHEDULED_JOBS

        for job in SCHEDULED_JOBS:
            if job.refuse_late_admission:
                assert job.cadence.kind in runtime._EXACTLY_PERIODIC_CADENCE_KINDS, job.name

    def test_the_two_opt_ins_are_never_set_together(self) -> None:
        """They are inverse predicates, and the code path makes it concrete: the
        refusal writes its skip through ``_record_lane_busy_skip``, which ARMS the
        row when ``rearm_on_lost_fire`` is set — so a job asserting both would
        re-dispatch the very fire it just refused, later still."""
        from app.workers.scheduler import SCHEDULED_JOBS

        both = [j.name for j in SCHEDULED_JOBS if j.rearm_on_lost_fire and j.refuse_late_admission]
        assert not both, both

    def test_the_grace_used_is_the_jobs_own_and_falls_back_to_the_scheduler_default(self) -> None:
        from app.workers.scheduler import JOB_EXECUTE_APPROVED_ORDERS, JOB_QUOTES_REFRESH, SCHEDULED_JOBS

        quotes = next(j for j in SCHEDULED_JOBS if j.name == JOB_QUOTES_REFRESH)
        assert quotes.misfire_grace_seconds is not None
        assert runtime.effective_misfire_grace_seconds(JOB_QUOTES_REFRESH) == quotes.misfire_grace_seconds

        orders = next(j for j in SCHEDULED_JOBS if j.name == JOB_EXECUTE_APPROVED_ORDERS)
        assert orders.misfire_grace_seconds is None
        assert (
            runtime.effective_misfire_grace_seconds(JOB_EXECUTE_APPROVED_ORDERS)
            == runtime.SCHEDULER_DEFAULT_MISFIRE_GRACE_SECONDS
        )
        assert runtime.effective_misfire_grace_seconds("no-such-job-3220") == (
            runtime.SCHEDULER_DEFAULT_MISFIRE_GRACE_SECONDS
        )

    def test_the_named_default_is_the_one_the_scheduler_configures(self) -> None:
        """Otherwise the check could bound against a grace APScheduler never applied."""
        runtime_obj = JobRuntime(invokers={}, database_url="postgresql://stub/stub")
        assert (
            runtime_obj._scheduler._job_defaults["misfire_grace_time"]
            == runtime.SCHEDULER_DEFAULT_MISFIRE_GRACE_SECONDS
        )


class TestPreviousScheduledRun:
    """#3220 — derived from ``compute_next_run`` rather than a second calendar."""

    @pytest.mark.parametrize(
        ("cadence", "at", "expected"),
        [
            (
                Cadence.daily(hour=22, minute=30),
                datetime(2026, 9, 19, 2, 40, tzinfo=UTC),
                datetime(2026, 9, 18, 22, 30, tzinfo=UTC),
            ),
            (
                Cadence.daily(hour=22, minute=30),
                datetime(2026, 9, 18, 23, 0, tzinfo=UTC),
                datetime(2026, 9, 18, 22, 30, tzinfo=UTC),
            ),
            (
                Cadence.hourly(minute=23),
                datetime(2026, 9, 18, 4, 5, tzinfo=UTC),
                datetime(2026, 9, 18, 3, 23, tzinfo=UTC),
            ),
            (
                Cadence.every_n_minutes(interval=5),
                datetime(2026, 9, 18, 3, 17, 42, tzinfo=UTC),
                datetime(2026, 9, 18, 3, 15, tzinfo=UTC),
            ),
            (
                Cadence.weekly(weekday=6, hour=7, minute=0),
                datetime(2026, 9, 18, 12, 0, tzinfo=UTC),  # Friday
                datetime(2026, 9, 13, 7, 0, tzinfo=UTC),  # the preceding Sunday
            ),
        ],
    )
    def test_it_returns_the_slot_at_or_before(self, cadence: Cadence, at: datetime, expected: datetime) -> None:
        assert runtime.previous_scheduled_run(cadence, at) == expected

    def test_a_time_exactly_on_a_slot_returns_that_slot(self) -> None:
        """The fire being checked IS that slot's fire, so the answer must be itself
        and the computed lateness must be zero rather than a whole period."""
        cadence = Cadence.daily(hour=6, minute=30)
        at = datetime(2026, 9, 19, 6, 30, tzinfo=UTC)
        assert runtime.previous_scheduled_run(cadence, at) == at

    @pytest.mark.parametrize(
        "cadence",
        [Cadence.monthly(day=1, hour=3), Cadence.yearly(month=1, day=2, hour=4)],
    )
    def test_lower_bound_cadences_refuse_to_answer(self, cadence: Cadence) -> None:
        """Their ``_CADENCE_MIN_GAP_SECONDS`` entry is a lower bound, so stepping
        back by it does not land in the previous period — returning the wrong slot
        would be worse than returning none."""
        assert runtime.previous_scheduled_run(cadence, datetime(2026, 9, 18, 12, 0, tzinfo=UTC)) is None
