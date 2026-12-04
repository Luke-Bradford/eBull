"""Jobs process entrypoint (#719).

Runs as ``python -m app.jobs``. Owns the JobRuntime (APScheduler +
manual ThreadPoolExecutor), the sync orchestrator's executor, the
reaper, the queue dispatcher, the listener supervisor, and the
heartbeat writer. The FastAPI process serves HTTP only and never
imports any of this.

Locked startup order (per spec; every previous in-process attempt
got bitten by a different ordering bug):

    1.  Logger + signal handlers + stop_event installed.
    2.  Hardened DB pool opened.
    3.  SINGLETON FENCE acquired on a dedicated long-lived
        psycopg.Connection. FATAL exit if held — boot recovery's
        "claimed by stale boot id" reset is only safe under that
        invariant.
    4.  Reaper transitions stale 'running' sync_runs to terminal so
        prereq checks read clean state.
    5.  JobRuntime CONSTRUCTED (no scheduler.start yet — just object
        init). Sync ThreadPoolExecutor created.
    6.  Queue stale-row recovery: reset 'claimed' / 'dispatched' rows
        from prior boots back to 'pending'.
    7.  Queue boot-drain: tight loop claiming all pending rows and
        submitting them through the executors.
    8.  scheduler.start() — registers cron triggers, kicks
        BackgroundScheduler.
    9.  JobRuntime._catch_up() (already wired into start()).
    10. Heartbeat threads started (one per supervised subsystem) —
        #1479: BEFORE the best-effort boot freshness sweep, so a
        slow/hung sweep can never gate process liveness.
    11. Boot freshness sweep (best-effort `scope='behind'`) —
        #1479: dispatched FIRE-AND-FORGET onto a dedicated daemon
        thread, never run inline on the boot thread.
    12. Listener thread started (via the supervisor).
    13. Main loop sleeps on stop_event with periodic supervision.

Shutdown reverses, with the singleton fence connection closing LAST
so Postgres releases the advisory lock only after every other
resource has stopped.
"""

from __future__ import annotations

import contextlib
import logging
import os
import signal
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from typing import Any, Final, NoReturn

import psycopg

# #873: importing this package at the worker entry's module-import
# time side-effect-populates ``sec_manifest_worker._PARSERS``. The
# manifest worker dispatches parsers from that dict, so this import
# is load-bearing — without it the worker debug-skips every manifest
# row even when parser modules exist on disk.
import app.services.manifest_parsers  # noqa: F401, E402
from app.config import settings
from app.db.background_write import set_background_pool
from app.db.build_stamp import install_build_stamp
from app.db.dev_test_db_reaper import run_orphan_test_db_reap
from app.db.pg_settings import JOBS_CREDENTIAL_HEALTH_LISTENER_APPLICATION_NAME
from app.db.pool import JOBS_POOL_MAX_SIZE, open_pool
from app.jobs.background_pool import BackgroundConnectionPool
from app.jobs.boot_sweep import run_boot_freshness_sweep
from app.jobs.credential_health_listener import (
    listener_loop as credential_health_listener_loop,
)
from app.jobs.heartbeat import HeartbeatWriter, heartbeat_loop
from app.jobs.listener import ListenerState, listener_loop
from app.jobs.locks import JOBS_PROCESS_LOCK_KEY
from app.jobs.memory_watch import MEMORY_CEILING_EXIT_CODE, MemoryWatch
from app.jobs.runtime import JobRuntime, execution_slot_wait_snapshot, set_process_stop_event
from app.jobs.supervisor import supervise
from app.security import master_key
from app.security.secrets_crypto import set_active_key as set_broker_encryption_key
from app.services.credential_health_cache import CredentialHealthCache
from app.services.ops_monitor import reap_orphaned_job_runs
from app.services.sync_orchestrator.dispatcher import (
    claim_oldest_pending,
    reset_stale_in_flight,
)
from app.services.sync_orchestrator.reaper import reap_orphaned_syncs
from app.system.api_wedge_probe import run_periodic_probe

logger = logging.getLogger(__name__)

#: Set when a signal asked the process to stop. A worker asked to stop must not
#: exit with ``MEMORY_CEILING_EXIT_CODE``, or ``dev_reload`` would respawn it.
_STOP_SIGNALLED = threading.Event()


def _install_signal_handlers(stop_event: threading.Event) -> None:
    """Translate SIGTERM / SIGINT (and SIGBREAK on Windows) into stop_event.

    Windows note: VS Code task termination sends CTRL_BREAK_EVENT to
    process groups created with CREATE_NEW_PROCESS_GROUP; signal.SIGBREAK
    catches that. POSIX uses SIGTERM/SIGINT. We register every signal
    that is defined on the current platform.
    """

    def _handler(signum: int, _frame: Any) -> None:
        logger.info("jobs entrypoint: received signal %d, requesting stop", signum)
        _STOP_SIGNALLED.set()
        stop_event.set()

    for name in ("SIGTERM", "SIGINT", "SIGBREAK"):
        sig = getattr(signal, name, None)
        if sig is not None:
            try:
                signal.signal(sig, _handler)
            except ValueError, OSError:
                logger.debug("jobs entrypoint: signal %s not registrable on this platform", name)


# #1290: application_name stamped on the singleton-fence connection
# so the stale-lock reaper can identify "our" idle-in-transaction
# holder PIDs in ``pg_stat_activity``. Any third-party connection
# that happened to acquire JOBS_PROCESS_LOCK_KEY (vanishingly
# unlikely given its 64-bit ASCII-bytes value) is excluded by the
# application_name filter so we never terminate a process that is
# not ours.
SINGLETON_FENCE_APPLICATION_NAME: Final[str] = "ebull-jobs-singleton-fence"

# #1290: idle-grace window. A holder that's been ``state='idle'`` for
# at least this long is assumed dead — its TCP socket from the old
# python process never sent FIN, so the backend stays around until
# kernel keepalive (default ~2h). Five minutes is short enough that
# the operator doesn't twiddle their thumbs after ``kill -9``, long
# enough that a genuinely starting concurrent boot whose first query
# happens to be slow does not get terminated.
#
# CRITICAL: this only safely identifies a stale holder because the
# live jobs process runs a fence-heartbeat thread that touches the
# fence connection every ``SINGLETON_FENCE_HEARTBEAT_PERIOD_SECONDS``.
# A live process's fence connection therefore advances ``state_change``
# every period and never crosses the grace boundary. A dead process's
# fence connection stops advancing the moment the python process
# dies, and crosses the grace boundary after the configured window.
# DO NOT REMOVE THE HEARTBEAT — Codex 2 pre-push BLOCKING on #1290:
# without it, the reaper terminates the live singleton fence.
SINGLETON_STALE_HOLDER_GRACE_SECONDS: Final[int] = 300

# #1290: fence-heartbeat period. Must be < grace_seconds so a live
# fence never stays idle long enough to qualify. 30s chosen for the
# same reasons as the other supervised heartbeat loops: short enough
# that the grace can be 5-10× without operator-perceptible delay,
# long enough that the connection is at rest >99% of the time.
SINGLETON_FENCE_HEARTBEAT_PERIOD_SECONDS: Final[float] = 30.0


# #3979: how long a stopping worker waits for in-flight jobs before it exits
# anyway. Under a minute so SIGTERM always ends the process inside one; the
# dev-reload supervisor's own drain budget (180 s) is well above it.
SHUTDOWN_GRACE_S: float = 45.0

# #3757: bound on the re-acquire connect, so a hung network cannot hold the
# heartbeat thread past the shutdown join.
SINGLETON_FENCE_REACQUIRE_CONNECT_TIMEOUT_SECONDS: Final[int] = 10

# #3757: retry cadence while the fence is lost. Shorter than the heartbeat
# period because the process is unfenced until the lock is back; a boot of a
# second jobs process inside that window would take the lock.
SINGLETON_FENCE_REACQUIRE_RETRY_SECONDS: Final[float] = 5.0


class SingletonFence:
    """The live fence connection plus the identity of its backend.

    The connection is replaced when the heartbeat re-acquires the lock
    (#3757), so holders read ``conn`` under the fence lock rather than
    keeping their own reference. ``backend_pid`` and ``backend_start``
    together identify the backend: a pid alone can be reused after a
    server restart.
    """

    def __init__(self, conn: psycopg.Connection[Any]) -> None:
        row = conn.execute("SELECT pid, backend_start FROM pg_stat_activity WHERE pid = pg_backend_pid()").fetchone()
        if row is None:
            raise RuntimeError("fence backend missing from pg_stat_activity")
        self.conn = conn
        self.backend_pid: int = int(row[0])
        self.backend_start: datetime = row[1]


def _try_reacquire_singleton_fence(
    fence: SingletonFence,
    fence_lock: threading.Lock,
    stop_event: threading.Event,
    database_url: str,
    *,
    lock_key: int,
) -> bool | None:
    """Re-take the singleton lock on a new connection after the fence was lost.

    Returns ``True`` once the lock is held again and ``fence`` points at the
    new connection, ``False`` when a different backend holds it (another jobs
    process: this one must stand down), and ``None`` when the outcome is not
    known yet (database unreachable, or our own old backend still exiting), so
    the caller retries after
    ``SINGLETON_FENCE_REACQUIRE_RETRY_SECONDS``.

    A holder that is our OLD fence backend (same pid and ``backend_start``) is
    a socket that died client-side while its backend lived on. It is
    terminated, as ``_acquire_singleton_fence`` does for a stale holder, rather
    than mistaken for a rival process.
    """
    with fence_lock:
        with contextlib.suppress(Exception):
            fence.conn.close()
    try:
        new = psycopg.connect(
            database_url,
            autocommit=True,
            application_name=SINGLETON_FENCE_APPLICATION_NAME,
            connect_timeout=SINGLETON_FENCE_REACQUIRE_CONNECT_TIMEOUT_SECONDS,
        )
    except Exception:
        logger.warning("jobs entrypoint: fence re-acquire cannot connect yet; retrying", exc_info=True)
        return None
    installed = False
    classid = (lock_key >> 32) & 0xFFFF_FFFF
    objid = lock_key & 0xFFFF_FFFF
    try:
        terminated = False
        # Bounded: the old backend may release between the try and the holder
        # lookup, or still be exiting after pg_terminate_backend (which only
        # signals). Either way, retry here rather than run unfenced a period.
        for _ in range(20):
            if _try_advisory_lock(new, lock_key):
                break
            holder = new.execute(
                """
                SELECT a.pid, a.backend_start
                  FROM pg_locks l
                  JOIN pg_stat_activity a ON a.pid = l.pid
                  JOIN pg_database d      ON d.oid = l.database
                 WHERE l.locktype = 'advisory'
                   AND l.objsubid = 1
                   AND l.granted
                   AND d.datname = current_database()
                   AND l.classid = %(classid)s::oid
                   AND l.objid   = %(objid)s::oid
                """,
                {"classid": classid, "objid": objid},
            ).fetchone()
            if holder is not None:
                if (int(holder[0]), holder[1]) != (fence.backend_pid, fence.backend_start):
                    logger.error(
                        "jobs entrypoint: singleton lock (key=%d) is held by another backend (pid=%d); "
                        "this jobs process lost its fence and is standing down",
                        lock_key,
                        int(holder[0]),
                    )
                    return False
                if not terminated:
                    new.execute("SELECT pg_terminate_backend(%(pid)s)", {"pid": fence.backend_pid})
                    terminated = True
            time.sleep(0.1)
        else:
            return None
        replacement = SingletonFence(new)
        with fence_lock:
            if stop_event.is_set():
                # Shutdown began while we were re-acquiring; it has already
                # closed (or is about to close) the old connection.
                return None
            fence.conn = replacement.conn
            fence.backend_pid = replacement.backend_pid
            fence.backend_start = replacement.backend_start
            installed = True
        logger.warning("jobs entrypoint: singleton fence re-acquired (backend pid=%d)", fence.backend_pid)
        return True
    except Exception:
        logger.warning("jobs entrypoint: fence re-acquire failed; retrying", exc_info=True)
        return None
    finally:
        if not installed:
            with contextlib.suppress(Exception):
                new.close()


def _try_advisory_lock(conn: psycopg.Connection[Any], lock_key: int) -> bool:
    row = conn.execute("SELECT pg_try_advisory_lock(%s)", (lock_key,)).fetchone()
    return bool(row and row[0])


def _fence_heartbeat_loop(
    fence: SingletonFence,
    fence_lock: threading.Lock,
    stop_event: threading.Event,
    *,
    database_url: str,
    process_stop: threading.Event,
    lock_key: int = JOBS_PROCESS_LOCK_KEY,
    period_seconds: float = SINGLETON_FENCE_HEARTBEAT_PERIOD_SECONDS,
) -> None:
    """Periodically touch the singleton-fence connection to advance
    ``pg_stat_activity.state_change``, and re-take the lock if it is lost.

    Without the touch, the fence backend goes idle immediately after
    boot's ``fence.commit()`` and STAYS idle. Five minutes later it
    looks indistinguishable from a stale post-kill -9 holder, so a
    parallel jobs-process boot would happily reap the live fence and
    acquire the lock — two jobs processes running concurrently.

    The touch is a trivial ``SELECT 1`` issued under the fence lock so it
    does not race with the shutdown close.

    #3757: a failed touch means the fence backend is gone (terminated, or
    the server restarted), and the session-level lock went with it. The
    process would otherwise run unfenced until restarted, and exiting does
    not help on the dev stack, where ``dev_reload`` respawns its child on an
    ``app/**`` change and not on child death. So the loop tries to re-take the
    lock on a new connection every ``SINGLETON_FENCE_REACQUIRE_RETRY_SECONDS``
    until it succeeds. If another
    backend holds it, a second jobs process is running, and this one sets
    ``process_stop`` to shut down.
    """
    lost = False
    while not stop_event.wait(
        timeout=min(period_seconds, SINGLETON_FENCE_REACQUIRE_RETRY_SECONDS) if lost else period_seconds
    ):
        if not lost:
            try:
                with fence_lock:
                    if fence.conn.closed:
                        raise psycopg.OperationalError("fence connection closed")
                    # Fence opens with autocommit=True so this trivial
                    # SELECT transitions active → idle WITHOUT a
                    # transaction-bracketed phase. The reaper's
                    # ``state='idle'`` filter then catches a truly dead
                    # fence; a healthy fence's state_change keeps advancing.
                    fence.conn.execute("SELECT 1").fetchone()
                continue
            except Exception:
                logger.exception(
                    "jobs entrypoint: fence heartbeat failed; the singleton lock is "
                    "treated as lost and will be re-acquired on a new connection"
                )
                lost = True
        outcome = _try_reacquire_singleton_fence(fence, fence_lock, stop_event, database_url, lock_key=lock_key)
        if outcome is True:
            lost = False
        elif outcome is False:
            process_stop.set()
            return


def _reap_stale_singleton_fence_holder(
    database_url: str,
    *,
    lock_key: int,
    grace_seconds: int = SINGLETON_STALE_HOLDER_GRACE_SECONDS,
) -> int | None:
    """Probe for a stale holder of the singleton advisory lock and
    terminate it. Returns the reaped PID, or ``None`` if no eligible
    holder exists.

    Eligibility criteria — ALL must hold:

      * The PID owns an advisory lock with ``locktype='advisory'``,
        ``objsubid=1`` (session-scope), matching ``classid``/``objid``
        halves of ``lock_key`` in the CURRENT database.
      * ``pg_stat_activity.application_name = SINGLETON_FENCE_APPLICATION_NAME``
        — only stale holders from a prior eBull jobs process are
        candidates. Third-party connections that happen to have
        acquired this exact 64-bit advisory key are excluded.
      * ``pg_stat_activity.state = 'idle'`` AND
        ``state_change < NOW() - INTERVAL '{grace}'`` — actively-busy
        holders (state='active') or recently-changed-state holders
        (potentially still booting) are excluded.

    The probe + terminate happen on a dedicated short-lived
    connection so the implicit autocommit semantics are explicit.

    Notes:
      * ``pg_terminate_backend`` requires superuser OR the
        ``pg_signal_backend`` role membership. In the eBull dev/prod
        setup the app user has been granted this role (sql/153);
        without it the call returns ``false`` and the reaper logs +
        bails. Either way, we never raise.
      * Idempotent: the reaper is a no-op when no eligible PID
        exists. Caller retries the lock acquire ONCE after a
        successful reap — see :func:`_acquire_singleton_fence`.
    """
    classid = (lock_key >> 32) & 0xFFFF_FFFF
    objid = lock_key & 0xFFFF_FFFF
    try:
        with psycopg.connect(database_url, autocommit=True) as probe:
            row = probe.execute(
                """
                SELECT a.pid
                  FROM pg_locks l
                  JOIN pg_stat_activity a ON a.pid = l.pid
                  JOIN pg_database d      ON d.oid = l.database
                 WHERE l.locktype = 'advisory'
                   AND l.objsubid = 1
                   AND d.datname = current_database()
                   AND l.classid = %(classid)s::oid
                   AND l.objid   = %(objid)s::oid
                   AND a.application_name = %(app_name)s
                   AND a.state    = 'idle'
                   AND a.state_change < NOW() - make_interval(secs => %(grace)s)
                 LIMIT 1
                """,
                {
                    "classid": classid,
                    "objid": objid,
                    "app_name": SINGLETON_FENCE_APPLICATION_NAME,
                    "grace": grace_seconds,
                },
            ).fetchone()
            if row is None:
                return None
            stale_pid = int(row[0])
            term_row = probe.execute(
                "SELECT pg_terminate_backend(%(pid)s)",
                {"pid": stale_pid},
            ).fetchone()
            if not (term_row and term_row[0]):
                logger.warning(
                    "jobs entrypoint: pg_terminate_backend(%d) returned false "
                    "— singleton-lock holder remains. Reap requires superuser "
                    "or pg_signal_backend membership.",
                    stale_pid,
                )
                return None
            logger.info(
                "jobs entrypoint: reaped stale singleton-fence holder (pid=%d, idle ≥ %ds, application_name=%r)",
                stale_pid,
                grace_seconds,
                SINGLETON_FENCE_APPLICATION_NAME,
            )
            return stale_pid
    except Exception:
        logger.exception("jobs entrypoint: stale-holder reap probe failed; treating as no-op")
        return None


def _acquire_singleton_fence(database_url: str) -> psycopg.Connection[Any]:
    """Acquire the session-scoped advisory lock on a dedicated connection.

    Returned connection is held for the lifetime of the process. Caller
    closes it LAST during shutdown so Postgres releases the lock only
    after every other subsystem has stopped.

    Exits the process with code 2 when the lock is already held AND
    no stale holder could be reaped (#1290). On first failure we
    consult :func:`_reap_stale_singleton_fence_holder` — if a prior
    jobs-process backend is idle-in-postgres past the grace window,
    terminate it and retry the lock acquire ONE more time. A
    genuine concurrent boot (busy backend) is preserved.

    The fence connection is opened with ``autocommit=True`` (Codex 2
    round 2 BLOCKING on #1290): without it, ``SELECT
    pg_try_advisory_lock(...)`` runs inside an implicit transaction and
    the backend reports ``state='idle in transaction'`` until
    ``.commit()`` lands. The reaper SQL filters on ``state='idle'``
    only — a dead fence stuck mid-statement would be invisible to it
    and the lock would be unreapable. Autocommit removes the
    in-transaction window entirely.

    The fence connection carries ``application_name='ebull-jobs-singleton-fence'``
    so the reaper has a precise key to identify "our" stale backends.
    """
    fence = psycopg.connect(
        database_url,
        autocommit=True,
        application_name=SINGLETON_FENCE_APPLICATION_NAME,
    )
    try:
        row = fence.execute("SELECT pg_try_advisory_lock(%s)", (JOBS_PROCESS_LOCK_KEY,)).fetchone()
        acquired = bool(row and row[0])
        if not acquired:
            # #1290: try once to reap a stale holder before refusing.
            # The reaper uses its own short-lived connection so a
            # failure there cannot corrupt the fence we still hold
            # half-open here.
            reaped = _reap_stale_singleton_fence_holder(database_url, lock_key=JOBS_PROCESS_LOCK_KEY)
            if reaped is not None:
                # Codex 2 round 3 HIGH on #1290: ``pg_terminate_backend``
                # is ASYNCHRONOUS — it queues a SIGTERM for the target
                # backend, returning ``true`` once the signal is sent
                # but BEFORE the backend has actually exited. The
                # backend's session-scope advisory lock is released
                # only on exit. An immediate retry of
                # ``pg_try_advisory_lock`` will still see the lock
                # held until the OS scheduler runs the doomed backend
                # one last time. Poll-retry for up to two seconds at
                # 100 ms intervals — well above the kernel's
                # SIGTERM-deliver-to-backend-exit latency in practice
                # but bounded so a non-cooperative backend cannot
                # delay startup indefinitely.
                for _ in range(20):
                    row = fence.execute("SELECT pg_try_advisory_lock(%s)", (JOBS_PROCESS_LOCK_KEY,)).fetchone()
                    acquired = bool(row and row[0])
                    if acquired:
                        break
                    time.sleep(0.1)
        if not acquired:
            logger.error(
                "jobs entrypoint: another app.jobs process holds the singleton "
                "advisory lock (key=%d); refusing to start a second instance",
                JOBS_PROCESS_LOCK_KEY,
            )
            fence.close()
            sys.exit(2)
    except SystemExit:
        raise
    except Exception:
        logger.exception("jobs entrypoint: singleton fence acquisition failed")
        try:
            fence.close()
        except Exception:
            pass
        sys.exit(2)
    return fence


def _bootstrap_master_key(pool: Any) -> None:
    """Mirror the API lifespan's master-key bootstrap.

    Pre-fix the jobs process opened the pool, started the scheduler,
    and let the first ``daily_portfolio_sync`` / ``daily_candle_refresh``
    tick raise ``MasterKeyNotLoadedError`` from inside
    ``_load_etoro_credentials`` because no one had ever called
    ``master_key.bootstrap(conn)`` in this process. The API process's
    lifespan at ``app/main.py`` did the bootstrap correctly; the jobs
    entrypoint silently skipped it.

    Must run AFTER ``open_pool`` (we need a connection to verify
    ciphertext) and BEFORE ``runtime.start()`` / boot-drain (so the
    key is installed before the first job fires).

    Never raises on a missing ``EBULL_SECRETS_KEY`` — a clean install
    is a valid post-boot condition and the operator clears it through
    the API setup flow. Raises only on EBULL_SECRETS_KEY mismatch with
    existing ciphertext (fail-loud per ADR-0003 §9).

    Factored out as a module-level helper so the smoke test can drive
    it without acquiring the singleton advisory lock — the live dev
    jobs daemon holds that lock so a parallel ``serve()`` call would
    abort.
    """
    with pool.connection() as conn:
        boot = master_key.bootstrap(conn)
    if boot.broker_encryption_key is not None:
        set_broker_encryption_key(boot.broker_encryption_key)
    logger.info(
        "jobs entrypoint: master-key bootstrap state=%s broker_key_loaded=%s",
        boot.state,
        boot.broker_encryption_key is not None,
    )


def _drain_pending_at_boot(
    *,
    runtime: JobRuntime,
    sync_executor: ThreadPoolExecutor,
    boot_id: str,
    state: ListenerState,
) -> int:
    """Boot-drain step 2 — claim every currently-pending row.

    Runs on the main thread before the listener starts. Same atomic
    claim path the listener uses on its 5s poll fallback, so the
    semantics match: oldest-pending wins, FOR UPDATE SKIP LOCKED keeps
    concurrent runs tidy (the singleton fence prevents the concurrency
    here, but the SQL is shared with the listener for consistency).
    """
    from app.jobs.listener import _route_claim  # local import to avoid cycle at module load

    drained = 0
    while True:
        with psycopg.connect(settings.database_url, autocommit=True) as conn:
            claim = claim_oldest_pending(conn, boot_id=boot_id)
        if claim is None:
            return drained
        _route_claim(claim, runtime=runtime, sync_executor=sync_executor, state=state)
        drained += 1


def _enforce_pg_locks_with_cleanup(
    fence_conn: psycopg.Connection[Any],
    pool: Any,
) -> None:
    """Run the #1187 PG ``max_locks_per_transaction`` guard with
    fence + pool cleanup on raise.

    The guard runs BEFORE the jobs entrypoint's main try/finally
    block. A raise here must release the singleton-fence advisory
    lock + close the pool so the next jobs-process boot is not
    blocked by stale resources. Extracted from the inline guard for
    unit-testability (`tests/test_pg_settings_call_sites.py`).
    """
    from app.db.pg_settings import enforce_max_locks_floor

    try:
        with psycopg.connect(settings.database_url) as guard_conn:
            enforce_max_locks_floor(guard_conn)
    except BaseException:
        with contextlib.suppress(Exception):
            fence_conn.close()
        with contextlib.suppress(Exception):
            pool.close()
        raise


def _enforce_connection_budget_with_cleanup(
    fence_conn: psycopg.Connection[Any],
    pool: Any,
) -> None:
    """Run the #1472 PR1 connection-budget guard with fence + pool
    cleanup on raise.

    Same cleanup invariant as ``_enforce_pg_locks_with_cleanup``: the
    guard runs BEFORE the jobs entrypoint's main try/finally, so a raise
    must release the singleton-fence advisory lock + close the pool —
    else the next jobs-process boot is blocked by a stale lock on the
    singleton key. Extracted for the same unit-testability reason
    (`tests/test_pg_settings_call_sites.py`).
    """
    from app.db.pg_settings import enforce_connection_budget

    try:
        with psycopg.connect(settings.database_url) as guard_conn:
            enforce_connection_budget(guard_conn, process="jobs")
    except BaseException:
        # Close the pool BEFORE releasing the singleton fence: on a
        # boot-guard raise a waiting successor jobs-process can acquire
        # the fence the instant it is released, so dropping our pooled
        # connections first keeps peak concurrent demand lower during the
        # handoff — on-theme for #1472 (Codex ckpt-2). Both are
        # best-effort (suppressed) so either still runs if the other
        # raises.
        with contextlib.suppress(Exception):
            pool.close()
        with contextlib.suppress(Exception):
            fence_conn.close()
        raise


def _ensure_runtime_config_singleton_with_cleanup(
    fence_conn: psycopg.Connection[Any],
    pool: Any,
) -> None:
    """Run the #1208 runtime_config singleton-vanish guard with fence
    + pool cleanup on raise.

    Mirrors ``_enforce_pg_locks_with_cleanup``: on raise, release the
    singleton-fence advisory lock + close the pool so the next
    jobs-process boot is not blocked by stale resources.

    Pre-condition: ``run_migrations()`` has already applied
    ``sql/015_runtime_config.sql`` (API-first migration contract — jobs
    has not called ``run_migrations()`` since #719). On a totally fresh
    DB the helper's SELECT will fail with ``UndefinedTable``, which is
    the correct fail-loud signal that the operator launched jobs before
    the API ever ran migrations.
    """
    from app.services.external_identity import apply_runtime_overrides
    from app.services.runtime_config import ensure_runtime_config_singleton

    try:
        with psycopg.connect(settings.database_url, autocommit=True) as guard_conn:
            ensure_runtime_config_singleton(guard_conn)
            apply_runtime_overrides(guard_conn)  # #1280
    except BaseException:
        with contextlib.suppress(Exception):
            fence_conn.close()
        with contextlib.suppress(Exception):
            pool.close()
        raise


def _ensure_kill_switch_singleton_with_cleanup(
    fence_conn: psycopg.Connection[Any],
    pool: Any,
) -> None:
    """Run the #1232 kill_switch singleton-vanish guard with fence + pool
    cleanup on raise. Mirror of the runtime_config wrapper above; same
    API-first migration pre-condition (jobs reads what API migrated).

    Without this jobs-side mirror, the kill_switch boot-recovery only
    happens on API restart — a jobs-process restart after the seed row
    vanished would leave every scheduled fire rejected with
    ``kill_switch_active`` until the API process happens to restart.
    Codex 2 pre-push review caught this gap.
    """
    from app.services.ops_monitor import ensure_kill_switch_singleton

    try:
        with psycopg.connect(settings.database_url, autocommit=True) as guard_conn:
            ensure_kill_switch_singleton(guard_conn)
    except BaseException:
        with contextlib.suppress(Exception):
            fence_conn.close()
        with contextlib.suppress(Exception):
            pool.close()
        raise


def _ensure_bootstrap_state_singleton_with_cleanup(
    fence_conn: psycopg.Connection[Any],
    pool: Any,
) -> None:
    """Run the #1232 bootstrap_state singleton-vanish guard with fence +
    pool cleanup on raise. Mirror of the runtime_config wrapper above.

    Without this jobs-side mirror, every scheduled-job path that calls
    ``check_bootstrap_state_gate`` would raise ``RuntimeError`` until
    the API restarts and re-seeds the row. Codex 2 pre-push review
    caught this gap.
    """
    from app.services.bootstrap_state import ensure_bootstrap_state_singleton

    try:
        with psycopg.connect(settings.database_url, autocommit=True) as guard_conn:
            ensure_bootstrap_state_singleton(guard_conn)
    except BaseException:
        with contextlib.suppress(Exception):
            fence_conn.close()
        with contextlib.suppress(Exception):
            pool.close()
        raise


def _ensure_budget_config_singleton_with_cleanup(
    fence_conn: psycopg.Connection[Any],
    pool: Any,
) -> None:
    """Run the #1232 follow-up budget_config singleton-vanish guard.

    Without this jobs-side mirror, scheduled-job paths that consume
    ``get_budget_config`` (e.g. execution_guard, portfolio_sync)
    would raise ``BudgetConfigCorrupt`` until API restarts and
    re-seeds. Discovered post-dev-DB-wipe.
    """
    from app.services.budget import ensure_budget_config_singleton

    try:
        with psycopg.connect(settings.database_url, autocommit=True) as guard_conn:
            ensure_budget_config_singleton(guard_conn)
    except BaseException:
        with contextlib.suppress(Exception):
            fence_conn.close()
        with contextlib.suppress(Exception):
            pool.close()
        raise


def _ensure_transaction_cost_config_singleton_with_cleanup(
    fence_conn: psycopg.Connection[Any],
    pool: Any,
) -> None:
    """Run the #1232 follow-up transaction_cost_config singleton-vanish guard.

    Without this jobs-side mirror, every execution_guard cost-check
    raises ``TransactionCostConfigCorrupt`` until API restarts.
    """
    from app.services.transaction_cost import ensure_transaction_cost_config_singleton

    try:
        with psycopg.connect(settings.database_url, autocommit=True) as guard_conn:
            ensure_transaction_cost_config_singleton(guard_conn)
    except BaseException:
        with contextlib.suppress(Exception):
            fence_conn.close()
        with contextlib.suppress(Exception):
            pool.close()
        raise


def _ensure_exchanges_seeded_with_cleanup(
    fence_conn: psycopg.Connection[Any],
    pool: Any,
) -> None:
    """#1270 — reseed canonical ``exchanges`` rows if the table is empty.

    This jobs-side mirror is the load-bearing one: ``daily_cik_refresh``
    (a bootstrap stage) runs in THIS process and joins ``exchanges`` to
    pick the ``us_equity`` cohort. An empty table → zero CIKs stamped →
    all issuer-side SEC ingest processes zero issuers. ``exchanges`` is
    reference data seeded once by sql/067, not in any clean-DB-wipe
    preserve list, so a wipe leaves it empty with no reseed path.
    """
    from app.services.exchanges import ensure_exchanges_seeded

    try:
        with psycopg.connect(settings.database_url, autocommit=True) as guard_conn:
            ensure_exchanges_seeded(guard_conn)
    except BaseException:
        with contextlib.suppress(Exception):
            fence_conn.close()
        with contextlib.suppress(Exception):
            pool.close()
        raise


def _check_operator_exists_with_cleanup(
    fence_conn: psycopg.Connection[Any],
    pool: Any,
) -> None:
    """Stream A PR-A T1.8 (#1233): hard-fail jobs-process boot when no
    operator row exists.

    Operator absence means ``POST /auth/setup`` has not been run yet.
    Every scheduled fire would silently reject with
    ``bootstrap_not_complete`` (operator sees no ingestion + no error
    until they grep stderr). Surfacing the gap at boot time gives an
    operator-actionable message AND persists a breadcrumb to
    ``bootstrap_state.last_jobs_boot_error`` (sql/171) for
    ``/system/status`` visibility.

    Escape hatch: ``EBULL_JOBS_SKIP_OPERATOR_CHECK=1`` env var skips
    the check for cold-start scenarios (CI bootstrap, ops automation
    that creates the operator AFTER jobs starts). Env var deliberately
    chosen over CLI flag — harder to set in error per
    docs/proposals/etl/stream-a-run-8-fixes.md §1 T1.8 + §21.

    Semantically distinct from sibling ``_ensure_*_with_cleanup``
    helpers (which RE-SEED missing default singletons): operator
    existence cannot be re-seeded — the operator must run
    ``/auth/setup`` manually. Named ``_check_*`` not ``_ensure_*``
    to signal "verify; fail if missing" vs "create if missing"
    (per spec Architect-lens IMPORTANT).

    On hard-fail:
      1. Persist ``bootstrap_state.last_jobs_boot_error`` so
         ``/system/status`` surfaces the failure cause.
      2. Release the singleton fence advisory lock.
      3. Close the pool.
      4. ``raise SystemExit(2)``.

    On clean exit (operator present): clear any stale breadcrumb so a
    recovered boot does not leave a misleading error visible.
    """
    from app.jobs.boot_guard import (
        OPERATOR_MISSING_ERROR_MESSAGE,
        BootGuardOutcome,
        read_boot_gate_snapshot,
    )

    skip_env_set = os.environ.get("EBULL_JOBS_SKIP_OPERATOR_CHECK") == "1"

    # Architect IMPORTANT: env-skip path MUST NOT dial the DB. Cold-start
    # is the documented escape-hatch use case — the DB may not yet be
    # reachable when the operator sets the env var. Returning before
    # ANY ``psycopg.connect`` call honours that contract.
    if skip_env_set:
        logger.info(
            "jobs entrypoint: operator-existence check skipped via EBULL_JOBS_SKIP_OPERATOR_CHECK=1 "
            "(env-skip path does not dial DB; stale breadcrumb NOT cleared on this path)",
        )
        return

    # Issue #1363 (Codex 2 P2 fold): both facts (operator presence +
    # bootstrap_state.status) MUST be read in a single SELECT. Under
    # autocommit + READ COMMITTED two separate SELECTs on the same
    # connection can sample different points in time — a concurrent
    # /auth/setup + Re-run all sequence committing between the probes
    # would produce a stale gate decision (e.g. OPERATOR_ABSENT +
    # status='running' would hard-fail incorrectly). One SELECT with
    # nested EXISTS + sub-query evaluates within a single statement-
    # level snapshot — atomic by construction without REPEATABLE READ.
    try:
        with psycopg.connect(settings.database_url, autocommit=True) as guard_conn:
            operator_present, cold_start = read_boot_gate_snapshot(guard_conn)
    except BaseException:
        with contextlib.suppress(Exception):
            fence_conn.close()
        with contextlib.suppress(Exception):
            pool.close()
        raise

    outcome = BootGuardOutcome.OPERATOR_PRESENT if operator_present else BootGuardOutcome.OPERATOR_ABSENT

    if outcome is BootGuardOutcome.OPERATOR_PRESENT:
        # Clear any stale breadcrumb from a prior failed boot. Bounded
        # WHERE keeps this a no-op when nothing to clear (cheap +
        # auditable in pg_stat_statements). Reviewer + DE IMPORTANT:
        # log a warning if the clear UPDATE fails so the silent swallow
        # is visible in stderr — the operator otherwise sees a stale
        # breadcrumb in /system/status with no explanation.
        try:
            with psycopg.connect(settings.database_url, autocommit=True) as clear_conn:
                with clear_conn.cursor() as cur:
                    cur.execute(
                        "UPDATE bootstrap_state "
                        "SET last_jobs_boot_error = NULL, last_jobs_boot_error_at = NULL "
                        "WHERE id = 1 AND last_jobs_boot_error IS NOT NULL",
                    )
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "jobs entrypoint: failed to clear stale last_jobs_boot_error breadcrumb: %s",
                exc,
            )
        return

    # SKIPPED_BY_ENV cannot occur here — the early-return above handles
    # env-skip without opening a connection. Defensive closed-set check
    # in case ``boot_guard.BootGuardOutcome`` ever gains a 4th member
    # (the catalogue test in tests/test_jobs_boot_guard.py would also
    # catch this, but defence-in-depth is cheap).
    if outcome is not BootGuardOutcome.OPERATOR_ABSENT:
        raise RuntimeError(
            f"unhandled BootGuardOutcome {outcome!r}; boot_guard module out of sync with wrapper",
        )

    # Issue #1363 — cold-start tolerance. When bootstrap_state.status is
    # 'pending' the application has never completed first-install setup;
    # operator absence is the expected initial state, not a defect. Log
    # INFO + return cleanly so jobs process boots alongside backend +
    # frontend (the operator can then run /auth/setup via UI without
    # racing against a dead jobs process). Scheduled fires that
    # subsequently run in this window will reject with
    # ``bootstrap_not_complete`` (the original docstring concern from
    # Stream A PR-A T1.8) — that is the correct shape: the rejection is
    # visible per-fire instead of taking the whole jobs process down.
    if cold_start:
        # Codex 2 P2 fold: clear ONLY a matching OPERATOR_MISSING
        # breadcrumb left over from a prior hard-fail boot. Without
        # this, /system/status would report "jobs boot blocked: no
        # operators row in DB" while the jobs process is in fact
        # running, deferred-cleanly under the cold-start branch. Other
        # breadcrumbs (different boot-failure causes) are NOT touched —
        # the cold-start gate only knows about its own prior-hard-fail
        # artefact. The WHERE matches on exact message string so a
        # future unrelated breadcrumb persisted by another guard is
        # left visible.
        try:
            with psycopg.connect(settings.database_url, autocommit=True) as clear_conn:
                with clear_conn.cursor() as cur:
                    cur.execute(
                        "UPDATE bootstrap_state "
                        "SET last_jobs_boot_error = NULL, last_jobs_boot_error_at = NULL "
                        "WHERE id = 1 AND last_jobs_boot_error = %s",
                        (OPERATOR_MISSING_ERROR_MESSAGE,),
                    )
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "jobs entrypoint: cold-start clear of stale OPERATOR_MISSING breadcrumb failed: %s",
                exc,
            )

        logger.info(
            "jobs entrypoint: cold-start detected (bootstrap_state.status='pending'); "
            "operator absence expected pre-/auth/setup, deferring boot guard. "
            "Scheduled fires will reject with bootstrap_not_complete until setup runs.",
        )
        return

    # Hard-fail body: persist breadcrumb (best-effort with warning),
    # then cleanup + SystemExit(2). Wrapped in try/finally so cleanup
    # + exit ALWAYS run even if breadcrumb write raises something
    # exotic — matches sibling helpers' except BaseException pattern
    # (Architect IMPORTANT).
    #
    # Reviewer IMPORTANT: ``logger.critical`` not ``logger.error`` —
    # hard-fail boot is syslog-grade visibility, not a recoverable
    # runtime error.
    logger.critical("jobs entrypoint: %s", OPERATOR_MISSING_ERROR_MESSAGE)
    try:
        try:
            with psycopg.connect(settings.database_url, autocommit=True) as breadcrumb_conn:
                with breadcrumb_conn.cursor() as cur:
                    cur.execute(
                        "UPDATE bootstrap_state "
                        "SET last_jobs_boot_error = %s, last_jobs_boot_error_at = clock_timestamp() "
                        "WHERE id = 1",
                        (OPERATOR_MISSING_ERROR_MESSAGE,),
                    )
                    if cur.rowcount == 0:
                        # bootstrap_state row missing despite the earlier
                        # _ensure_bootstrap_state_singleton_with_cleanup
                        # guard. DE IMPORTANT: surface via warning — the
                        # boot still hard-fails on SystemExit + stderr
                        # log, but /system/status will not show the
                        # cause without the breadcrumb row.
                        logger.warning(
                            "jobs entrypoint: bootstrap_state singleton row absent at breadcrumb write; "
                            "/system/status will not show this failure cause",
                        )
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "jobs entrypoint: failed to persist last_jobs_boot_error breadcrumb: %s",
                exc,
            )
    finally:
        with contextlib.suppress(Exception):
            fence_conn.close()
        with contextlib.suppress(Exception):
            pool.close()
    raise SystemExit(2)


def _boot_id() -> str:
    """Per-process identifier used as ``claimed_by`` on queue rows.

    pid + ISO start time is unique-enough for boot recovery: a future
    process can identify which rows it (uniquely) owns vs which were
    left behind by a prior boot.
    """
    return f"jobs-{os.getpid()}-{datetime.now(UTC).isoformat()}"


def _run_boot_freshness_sweep_thread() -> None:
    """Thread target running the best-effort boot freshness sweep (#1479).

    The sweep runs on a dedicated ``daemon=True`` thread (NOT inline on
    the boot thread, and NOT on a ``ThreadPoolExecutor`` whose
    ``concurrent.futures`` atexit join would block interpreter exit on a
    hung sweep). A daemon thread:

      * never blocks the boot thread (fire-and-forget), so a slow/hung
        outbound call inside the sweep can no longer wedge startup; and
      * never blocks shutdown/exit — if the sweep is still mid-flight
        when the process is asked to stop, the daemon thread is
        abandoned. A sweep abandoned mid-write leaves an orphaned
        ``sync_runs`` 'running' row, which the next boot's
        ``reap_orphaned_syncs(reap_all=True)`` (step 4) transitions to a
        terminal state — the same recovery path a SIGKILL mid-sweep
        already relied on.

    ``run_boot_freshness_sweep`` already swallows ``SyncAlreadyRunning``
    and honours ``EBULL_SKIP_BOOT_SWEEP``; the broad guard here only
    catches an unanticipated escape so it lands in the log rather than
    an unraisable-thread-exception traceback.
    """
    try:
        run_boot_freshness_sweep()
    except Exception:
        logger.exception("jobs entrypoint: boot freshness sweep thread raised")


def serve(stop_event: threading.Event | None = None) -> int:
    """Run the jobs process until ``stop_event`` (or signal) fires.

    Returns the process exit code. Refactored to a callable so the
    smoke test in ``tests/smoke/test_jobs_process_boots.py`` can drive
    it under a controlled stop event without forking a subprocess.
    """
    if stop_event is None:
        # Never None past here: MemoryWatch (#3979) sets and reads it.
        stop_event = threading.Event()
        _install_signal_handlers(stop_event)

    process_started_at = datetime.now(UTC)
    boot_id = _boot_id()
    logger.info("jobs entrypoint: starting (boot_id=%s)", boot_id)

    pool = open_pool(
        "jobs_pool",
        min_size=1,
        max_size=JOBS_POOL_MAX_SIZE,
        application_name="ebull-jobs-pool",
    )

    # #1484: install the cross-process SEC rate gate, backed by the jobs
    # pool, BEFORE any SEC provider is constructed in this process.
    from app.providers.postgres_rate_gate import PostgresFloorGate
    from app.providers.rate_gate import SEC_MIN_REQUEST_INTERVAL_S
    from app.providers.sec_rate_gate_holder import set_sec_rate_gate

    set_sec_rate_gate(PostgresFloorGate(pool, budget="sec", floor_s=SEC_MIN_REQUEST_INTERVAL_S))
    logger.info("SEC cross-process rate gate installed (jobs process).")

    fence_conn = _acquire_singleton_fence(settings.database_url)
    logger.info("jobs entrypoint: singleton fence acquired")
    # #1290: fence-liveness infrastructure. The lock + stop-event are
    # constructed UP-FRONT so the cleanup paths in the startup-guard
    # wrappers can reference them — but the heartbeat THREAD itself
    # starts AFTER every guard has passed. Codex 2 round 2 HIGH on
    # #1290: if the heartbeat is already running while a guard raises
    # and calls ``fence_conn.close()`` directly, the heartbeat's next
    # ``execute()`` races against close on the same psycopg
    # connection. Delaying the thread start until all guards pass
    # avoids that race entirely. The startup window (every guard
    # combined < 1 min on a healthy DB) is well inside the reaper
    # grace, so a concurrent boot cannot incorrectly reap us during
    # this pre-thread window.
    fence_lock = threading.Lock()
    fence_heartbeat_stop = threading.Event()
    fence_heartbeat_thread: threading.Thread | None = None
    fence: SingletonFence | None = None

    # PR1a #1064 — fail-fast at jobs entrypoint if SCHEDULED_JOBS and
    # _BOOTSTRAP_STAGE_SPECS disagree on a job_name's source. Mirrors
    # the FastAPI lifespan guard in app/main.py — surfaces conflicts
    # before any APScheduler fire or queue dispatch can mark a stage
    # 'running' against a misresolved lock.
    from app.jobs.sources import get_job_name_to_source

    get_job_name_to_source()
    logger.info("jobs entrypoint: source registry validated")

    # #1187 — fail-fast if PG ``max_locks_per_transaction`` is below the
    # floor calibrated for eBull's quarterly-partitioned ownership
    # schema. Spec
    # ``docs/superpowers/specs/2026-05-17-pg-max-locks-per-tx-guard.md``.
    # The guard runs BEFORE the main try/finally block below, so a
    # raise must release the singleton fence + pool manually — else
    # the next jobs-process boot is blocked by a stale advisory lock.
    # The cleanup-on-raise pattern is extracted to
    # ``_enforce_pg_locks_with_cleanup`` so the cleanup invariant is
    # unit-testable; without that extraction, an in-place try/except
    # could regress to leak the fence without any test catching it.
    _enforce_pg_locks_with_cleanup(fence_conn, pool)
    logger.info("jobs entrypoint: max_locks_per_transaction guard passed")

    # #1472 PR1 — fail-fast if configured connection demand cannot fit
    # the dev co-deployment's usable budget (max_connections −
    # superuser_reserved_connections). Same cleanup-on-raise contract as
    # the locks guard above (release fence + close pool so a stale
    # advisory lock cannot block the next boot).
    _enforce_connection_budget_with_cleanup(fence_conn, pool)
    logger.info("jobs entrypoint: connection-budget guard passed")

    # #1208 Sub 6 — defensive re-seed of runtime_config singleton in case
    # it vanished after the API applied migrations. API-first contract
    # (jobs does not call run_migrations since #719); helper raises
    # ``UndefinedTable`` if migrations have not run, which is the
    # correct fail-loud signal.
    _ensure_runtime_config_singleton_with_cleanup(fence_conn, pool)
    logger.info("jobs entrypoint: runtime_config singleton guard passed")

    # #1232 — same singleton-vanish posture for kill_switch +
    # bootstrap_state. Without these mirrors, the jobs process is stuck
    # in the pre-#1232 failure mode (every fire rejected with
    # kill_switch_active OR every bootstrap-state-gated path raising
    # RuntimeError) until the API restarts. Codex 2 pre-push review on
    # PR #1232 caught the gap.
    _ensure_kill_switch_singleton_with_cleanup(fence_conn, pool)
    logger.info("jobs entrypoint: kill_switch singleton guard passed")

    _ensure_bootstrap_state_singleton_with_cleanup(fence_conn, pool)
    logger.info("jobs entrypoint: bootstrap_state singleton guard passed")

    # #1233 Stream A PR-A T1.8 — hard-fail boot when no operator row
    # exists. Operator absence means /auth/setup has not run; every
    # scheduled fire would reject silently with bootstrap_not_complete.
    # Persists ``bootstrap_state.last_jobs_boot_error`` on hard-fail so
    # ``/system/status`` surfaces the cause. Escape hatch:
    # ``EBULL_JOBS_SKIP_OPERATOR_CHECK=1`` env var.
    #
    # Runs AFTER ``_ensure_bootstrap_state_singleton_with_cleanup``
    # because the breadcrumb-write path depends on the
    # ``bootstrap_state`` row being seeded.
    _check_operator_exists_with_cleanup(fence_conn, pool)
    logger.info("jobs entrypoint: operator-existence guard passed")

    # #1232 follow-up — same singleton-vanish posture for budget_config
    # and transaction_cost_config. Without these mirrors, execution-
    # guard / portfolio-sync paths would raise (Budget|TransactionCost)
    # ConfigCorrupt until API restarts. Discovered post-dev-DB-wipe.
    _ensure_budget_config_singleton_with_cleanup(fence_conn, pool)
    logger.info("jobs entrypoint: budget_config singleton guard passed")

    _ensure_transaction_cost_config_singleton_with_cleanup(fence_conn, pool)
    logger.info("jobs entrypoint: transaction_cost_config singleton guard passed")

    # #1270 — reseed canonical exchanges rows if empty. Load-bearing for
    # the bootstrap: daily_cik_refresh's us_equity cohort JOIN runs in
    # this process; an empty exchanges table → zero CIKs → all
    # issuer-side SEC ingest no-ops.
    _ensure_exchanges_seeded_with_cleanup(fence_conn, pool)
    logger.info("jobs entrypoint: exchanges seed guard passed")

    _bootstrap_master_key(pool)
    # #1280 — the OpenFIGI key is encrypted; apply it now the master key is loaded.
    from app.services.external_identity import refresh_from_database

    refresh_from_database()

    sync_executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="jobs-sync")

    listener_state = ListenerState()
    listener_stop = threading.Event()
    # #1472 PR4a-bis — hand the already-open jobs_pool to the runtime so the
    # scheduled-fire bootstrap-gate + prerequisite checks borrow ONE pooled
    # connection per fire instead of opening two fresh raw psycopg.connect()
    # at every cadence boundary (the SCRAM-auth connection herd that wedged
    # SEC discovery, #1474). Pool is reused, not a new one (settled #719).
    # #2274 M1 — publish this process's stop signal to the job runtime, which
    # refuses to START a fire once it is set. The double reload the deploy
    # idiom fires lands on the new child mid boot catch-up, and a fire begun
    # then dies in the ~2 s drain and is reaped as an orphan at the next boot.
    # Registered BEFORE the runtime is constructed so no fire can be dispatched
    # against an unset signal.
    set_process_stop_event(stop_event)
    runtime = JobRuntime(pool=pool)
    heartbeat = HeartbeatWriter(
        settings.database_url,
        pid=os.getpid(),
        process_started_at=process_started_at,
    )
    heartbeat_threads: list[threading.Thread] = []
    # #3979: read on every main tick; over the ceiling it sets stop_event, so the
    # worker stops exactly as on SIGTERM and exits for its launcher to restart.
    # ``stop_event`` is a real Event here: a ``None`` was replaced at the top of serve().
    memory = MemoryWatch(settings.jobs_memory_ceiling_mb * 1024 * 1024, stop_event)

    # Pre-declare the credential-health listener handles so the
    # finally: clean-up block can reference them even if construction
    # raises during startup.
    credential_health_stop: threading.Event | None = None
    credential_health_thread: threading.Thread | None = None

    # #1472 PR4b — pre-declare the bounded background pool so the finally:
    # clean-up block can close it even if the try-body raises before it is
    # opened. Opened INSIDE the try (Codex PR4b-ckpt-1b): the pre-try boot
    # guards above clean up only fence_conn + jobs_pool on raise, so opening
    # the bg pool there would leak it; inside the try the finally closes it.
    background_pool: BackgroundConnectionPool | None = None

    try:
        # #1472 PR4b — open the bounded background pool now that every boot
        # guard has passed (Postgres is reachable, budget fits). PR4c — register
        # it as the process-global BEFORE any sync work can dispatch (reaper /
        # boot-drain / runtime.start / listener all come below), so the
        # orchestrator audit/progress writers borrow from it instead of opening
        # a fresh raw connection per write.
        background_pool = BackgroundConnectionPool()
        runtime.background_pool = background_pool
        set_background_pool(background_pool)
        logger.info("jobs entrypoint: background pool opened")

        # #1290: start the fence heartbeat INSIDE the main try block
        # so the finally-shutdown path stops it on every exit (Codex 2
        # round 3 MEDIUM). Every startup guard above has passed, so
        # the heartbeat thread can run safely; if anything in the
        # try-body raises (queue boot-drain, runtime.start(), etc.),
        # the finally clause sets fence_heartbeat_stop + joins the
        # thread under fence_lock before closing the fence.
        fence = SingletonFence(fence_conn)
        fence_heartbeat_thread = threading.Thread(
            target=_fence_heartbeat_loop,
            args=(fence, fence_lock, fence_heartbeat_stop),
            kwargs={"database_url": settings.database_url, "process_stop": stop_event},
            name="jobs-fence-heartbeat",
            daemon=True,
        )
        fence_heartbeat_thread.start()
        logger.info("jobs entrypoint: fence heartbeat started")
        # Step 4 — reaper.
        try:
            reaped = reap_orphaned_syncs(reap_all=True)
            if reaped:
                logger.info("jobs entrypoint: reaper transitioned %d sync_runs row(s)", reaped)
        except Exception:
            logger.exception("jobs entrypoint: reaper failed; continuing")

        # Step 4a (#1474) — orphaned job_runs 'running' reaper. A worker
        # thread that died without writing a terminal status leaves a
        # job_runs row stuck 'running' across the restart → the operator
        # console shows "RUNNING / NO PROGRESS NNNNm" forever (e.g.
        # sec_daily_index_reconcile run_id 67). job_runs carries no
        # boot-id, but at THIS step (before boot-drain / runtime.start /
        # _catch_up dispatch anything) no live-process job has started a
        # row yet, so reap_all is safe — mirrors reap_orphaned_syncs above.
        try:
            with psycopg.connect(settings.database_url, autocommit=True) as conn:
                reaped_jobs = reap_orphaned_job_runs(conn, reap_all=True)
            if reaped_jobs:
                logger.info("jobs entrypoint: reaper transitioned %d orphaned job_runs row(s)", reaped_jobs)
        except Exception:
            logger.exception("jobs entrypoint: job_runs reaper failed; continuing")

        # Step 4b — bootstrap recovery (#994 + #1296).
        #
        # If a previous jobs process crashed mid-bootstrap,
        # ``bootstrap_state.status='running'`` is now stale — no live
        # thread is executing the run.
        #
        # Pre-#1296: this step terminated the run to ``partial_error``
        # so the operator could retry-failed from the admin panel.
        # Operator-friendly for genuine bugs, painful for transient
        # crashes (OOM, kill -9, segfault) where the desired behaviour
        # is to resume where the dead process left off.
        #
        # Post-#1296: first try :func:`attempt_boot_resume` —
        #   * ``resumed`` → counter bumped + ``bootstrap_orchestrator``
        #     queue row enqueued. The orchestrator's PR-6
        #     ``reap_orphaned_running_stages`` resets stuck ``running``
        #     stages to ``pending`` so the dispatcher picks them up.
        # SKIP the terminate reaper — the run is recoverable.
        #   * ``terminated_max_attempts`` → resume cap exhausted (i.e.
        #     the prior boot already auto-resumed and the process
        #     crashed AGAIN). Fall through to the terminate reaper so
        #     the operator can intervene rather than entering an
        #     infinite resume loop.
        #   * ``no_in_flight_run`` → no-op.
        try:
            from app.services.bootstrap_state import (
                attempt_boot_resume,
                reap_orphaned_running,
            )

            with psycopg.connect(settings.database_url, autocommit=True) as conn:
                decision = attempt_boot_resume(conn, requested_by=boot_id)
            if decision.decision == "resumed":
                # Source the cap from bootstrap_state so the log line
                # tracks widening of the cap automatically. Bot
                # NITPICK on PR #1301.
                from app.services.bootstrap_state import _MAX_BOOT_RESUMES

                logger.info(
                    "jobs entrypoint: bootstrap auto-resume enqueued (run_id=%d, attempt=%d/%d)",
                    decision.run_id or -1,
                    decision.attempts,
                    _MAX_BOOT_RESUMES,
                )
            else:
                if decision.decision == "terminated_max_attempts":
                    logger.warning(
                        "jobs entrypoint: bootstrap auto-resume cap reached "
                        "(run_id=%d, attempts=%d) — falling through to terminate reaper",
                        decision.run_id or -1,
                        decision.attempts,
                    )
                with psycopg.connect(settings.database_url, autocommit=True) as conn:
                    if reap_orphaned_running(conn):
                        logger.info(
                            "jobs entrypoint: bootstrap reaper transitioned a stuck running run to partial_error"
                        )
        except Exception:
            logger.exception("jobs entrypoint: bootstrap recovery failed; continuing")

        # Step 5 — process_stop boot-recovery (#1065). Sweep abandoned
        # cooperative-cancel signals (>6h, never observed) and stuck
        # full-wash fence rows (dispatched >6h). Frees partial-unique
        # slots for future operator triggers.
        try:
            from app.services.process_stop import boot_recovery_sweep

            with psycopg.connect(settings.database_url) as conn:
                orphaned, observed_unfinished, stuck = boot_recovery_sweep(conn)
            if orphaned or observed_unfinished or stuck:
                logger.info(
                    "jobs entrypoint: process_stop swept %d orphaned / %d observed-unfinished / %d stuck fence row(s)",
                    orphaned,
                    observed_unfinished,
                    stuck,
                )
        except Exception:
            logger.exception("jobs entrypoint: process_stop boot-recovery failed; continuing")

        # Step 6 — queue stale-row recovery.
        try:
            with psycopg.connect(settings.database_url, autocommit=True) as conn:
                reset_count = reset_stale_in_flight(conn, current_boot_id=boot_id)
            if reset_count:
                logger.info(
                    "jobs entrypoint: reset %d stale claimed/dispatched queue row(s) from prior boot",
                    reset_count,
                )
        except Exception:
            logger.exception("jobs entrypoint: queue stale-row recovery failed; continuing")

        # #3471 O4 — pin the AI trial's run environment (claude binary, CLI version, git sha)
        # at deploy time, before any job can run. Best-effort: a failure here leaves the
        # decision job to resolve it on first use, and to fail loudly if it still cannot.
        try:
            from app.services.ai_trial_jobs import deployed_run_environment

            deployed_run_environment()
        except Exception:
            logger.exception("jobs entrypoint: AI trial run environment unresolved at boot; continuing")

        # Step 7 — boot-drain pending rows BEFORE scheduler.start().
        try:
            drained = _drain_pending_at_boot(
                runtime=runtime,
                sync_executor=sync_executor,
                boot_id=boot_id,
                state=listener_state,
            )
            if drained:
                logger.info("jobs entrypoint: boot-drained %d pending queue row(s)", drained)
        except Exception:
            logger.exception("jobs entrypoint: boot-drain raised; continuing")

        # Steps 8-9 — scheduler.start() (which calls _catch_up).
        try:
            runtime.start()
        except Exception:
            logger.exception("jobs entrypoint: runtime.start() raised; continuing without scheduler")

        # Step 10 (#1479) — heartbeat threads come up RIGHT AFTER the
        # scheduler is started and BEFORE the best-effort boot freshness
        # sweep, so a slow/hung sweep can never gate process liveness.
        #
        # Pre-#1479 the fan-out started AFTER a SYNCHRONOUS
        # ``run_boot_freshness_sweep()`` that could block the boot thread
        # ~43 min on an unbounded outbound read (the behind-sweep can fire
        # ``daily_research_refresh`` → an Anthropic call with no explicit
        # timeout). While blocked, every subsystem's heartbeat row stayed
        # frozen at the PRIOR boot's pid → the operator console saw a
        # dead/stale process even though the new process was alive. See
        # docs/proposals/infra/2026-06-05-jobs-boot-liveness-and-outbound-timeouts.md.
        #
        # ``manual_listener`` / ``queue_drainer`` necessarily beat before
        # the blocking ``supervise()`` loop actually wires the listener —
        # this is the same tolerance the pre-#1479 ordering already had
        # (the fan-out ran before ``supervise()`` then too); the only
        # change is that it now runs ahead of the sweep instead of behind
        # it. The fresh beats also overwrite the prior boot's stale rows
        # immediately, so a restart no longer shows a stale pid.
        for subsystem in ("scheduler", "manual_listener", "queue_drainer", "main"):
            notes_provider = execution_slot_wait_snapshot if subsystem == "scheduler" else None
            t = threading.Thread(
                target=heartbeat_loop,
                args=(heartbeat, subsystem, stop_event),
                kwargs={"tick_seconds": 10.0, "notes_provider": notes_provider},
                name=f"jobs-heartbeat-{subsystem}",
                daemon=True,
            )
            t.start()
            heartbeat_threads.append(t)

        # Step 11 (#1479) — boot freshness sweep, now FIRE-AND-FORGET on a
        # dedicated ``daemon=True`` thread instead of running inline on the
        # boot thread. Daemon (not a ThreadPoolExecutor) so a hung sweep
        # blocks neither boot nor shutdown — see
        # ``_run_boot_freshness_sweep_thread`` for the abandon-and-reap
        # rationale. Isolated from ``sync_executor`` (the listener's
        # sync-request queue) so it can never block real sync requests.
        threading.Thread(
            target=_run_boot_freshness_sweep_thread,
            name="jobs-boot-sweep",
            daemon=True,
        ).start()

        # #3119 — dev-only API wedge / stale-code probe. A plain daemon thread,
        # NOT a ScheduledJob: the scheduled path waits on the single general
        # execution permit and a Postgres JobLock + prelude before running, and
        # either can stall the one detector of a wedge. It touches no DB; see
        # ``run_periodic_probe``. Exits on stop_event; a no-op outside dev.
        threading.Thread(
            target=run_periodic_probe,
            args=(stop_event,),
            name="jobs-api-wedge-probe",
            daemon=True,
        ).start()

        # Step 10b — reap leaked test DBs (#1444). Dev-only (no-op in
        # prod); the long-lived jobs process is the one place a sweep can
        # run while no pytest invocation is active, breaking the
        # chicken-and-egg where the test-session-start reaper cannot run
        # because PG is wedged in crash recovery over the very bloat it
        # would clear. Best-effort: never block boot on hygiene.
        try:
            run_orphan_test_db_reap()
        except Exception:
            logger.exception("orphan test-DB reap raised at boot; continuing")

        # Credential-health listener (#976 / #974/B). Process-local
        # cache populated by initial full-scan + LISTEN/NOTIFY +
        # 5s poll fallback. The orchestrator pre-flight gate (#977)
        # reads this cache to skip credential-using layers when
        # operator health != VALID.
        credential_health_cache = CredentialHealthCache()
        credential_health_stop = threading.Event()
        credential_health_thread = threading.Thread(
            target=credential_health_listener_loop,
            kwargs={
                "cache": credential_health_cache,
                "pool": pool,
                "stop_event": credential_health_stop,
                # #1472 PR3 — label the jobs process's LISTEN conn distinctly
                # from the API's so pg_stat_activity / the cardinality probe
                # can tell the two ebull_credential_health listeners apart.
                "application_name": JOBS_CREDENTIAL_HEALTH_LISTENER_APPLICATION_NAME,
            },
            name="jobs-credential-health-listener",
            daemon=True,
        )
        credential_health_thread.start()

        # Step 11+13 — listener via the supervisor (so a stalled
        # listener gets restarted automatically).
        def _listener_thread_factory() -> threading.Thread:
            return threading.Thread(
                target=listener_loop,
                kwargs={
                    "runtime": runtime,
                    "sync_executor": sync_executor,
                    "stop_event": listener_stop,
                    "boot_id": boot_id,
                    "state": listener_state,
                },
                name="jobs-listener",
                daemon=True,
            )

        def _on_main_tick() -> None:
            heartbeat.beat(
                "main",
                notes={
                    "listener_restarts": listener_state.restart_count,
                    "memory_mb": memory.tick(),
                },
            )

        last_listener = supervise(
            listener_state=listener_state,
            listener_stop=listener_stop,
            listener_thread_factory=_listener_thread_factory,
            main_stop=stop_event,
            on_main_tick=_on_main_tick,
        )
        if last_listener is not None and last_listener.is_alive():
            last_listener.join(timeout=10.0)

    finally:
        # Reverse-order shutdown.
        listener_stop.set()
        if credential_health_stop is not None:
            try:
                credential_health_stop.set()
                if credential_health_thread is not None:
                    credential_health_thread.join(timeout=5.0)
            except Exception:
                logger.exception("jobs entrypoint: credential_health listener stop raised")
        try:
            runtime.shutdown()
        except Exception:
            logger.exception("jobs entrypoint: runtime.shutdown raised")
        try:
            sync_executor.shutdown(wait=False, cancel_futures=True)
        except Exception:
            logger.exception("jobs entrypoint: sync_executor.shutdown raised")
        for t in heartbeat_threads:
            t.join(timeout=2.0)
        # #1290: stop the fence heartbeat BEFORE closing the fence,
        # under the fence_lock, so the heartbeat does not race with
        # close (psycopg's cursor is not thread-safe). The thread may
        # be None if a startup guard raised before we reached the
        # thread.start() call — in that case there is nothing to stop.
        try:
            fence_heartbeat_stop.set()
            if fence_heartbeat_thread is not None:
                fence_heartbeat_thread.join(timeout=2.0)
        except Exception:
            logger.exception("jobs entrypoint: fence heartbeat shutdown raised")
        # #1472 PR4c — clear the process-global BEFORE closing the pool so a
        # NEW background write degrades to the raw fallback. sync_executor.
        # shutdown above uses wait=False, so a sync may still be FINALIZING
        # here; a write that already read the pool can still race close() —
        # the seam (background_write_connection) catches BackgroundPoolClosed /
        # PoolClosed and falls back to raw, so a late audit write is never lost
        # (Codex PR4c-ckpt-2).
        set_background_pool(None)
        # #1472 PR4b — close the background pool before the main jobs_pool.
        # Pre-declared None, so this is a no-op if the try-body raised before
        # the pool was opened.
        if background_pool is not None:
            try:
                background_pool.close()
            except Exception:
                logger.exception("jobs entrypoint: background_pool.close raised")
        try:
            pool.close()
        except Exception:
            logger.exception("jobs entrypoint: pool.close raised")
        try:
            with fence_lock:
                # LAST — releases the singleton lock. The heartbeat may have
                # swapped in a re-acquired connection (#3757).
                (fence.conn if fence is not None else fence_conn).close()
            logger.info("jobs entrypoint: singleton fence released")
        except Exception:
            logger.exception("jobs entrypoint: fence_conn.close raised")

    return _serve_exit_code(memory_tripped=memory.tripped)


def _serve_exit_code(*, memory_tripped: bool) -> int:
    """``MEMORY_CEILING_EXIT_CODE`` asks the launcher for a restart; a signal asked for a stop, which wins."""
    return MEMORY_CEILING_EXIT_CODE if memory_tripped and not _STOP_SIGNALLED.is_set() else 0


def _exit_after_drain(code: int) -> NoReturn:
    """Give in-flight jobs ``SHUTDOWN_GRACE_S`` to finish, then exit the process.

    #3979: ``sys.exit`` alone never returned while a job ran. ``serve()`` stops the
    scheduler and executors with ``wait=False``, but interpreter exit then runs
    ``concurrent.futures``' atexit hook, which joins every pool thread without a
    timeout. A SIGTERM'd worker drained and kept running for as long as its job
    took. ``os._exit`` skips that join once the grace is spent; jobs are already
    required to survive a mid-flight kill (``JobRuntime.shutdown``), and the boot
    reapers write off what they leave behind.
    """
    deadline = time.monotonic() + SHUTDOWN_GRACE_S
    current = threading.current_thread()
    for thread in threading.enumerate():
        if thread is current or thread.daemon:
            continue
        thread.join(timeout=max(0.0, deadline - time.monotonic()))
    abandoned = [t.name for t in threading.enumerate() if t is not current and not t.daemon and t.is_alive()]
    logger.info("jobs entrypoint: exiting with code %d", code)
    if not abandoned:
        # Nothing left to join, so a normal exit cannot hang. It also keeps
        # ``SystemExit`` for in-process callers: ``os._exit`` here killed the
        # pytest worker that drives ``main()`` and hung CI (#3979).
        sys.exit(code)
    logger.warning(
        "jobs entrypoint: %d thread(s) still running after %.0fs shutdown grace, exiting anyway: %s",
        len(abandoned),
        SHUTDOWN_GRACE_S,
        ", ".join(abandoned),
    )
    logging.shutdown()
    sys.stdout.flush()
    sys.stderr.flush()
    os._exit(code)


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    # #3614: before the first connection. Here and not in ``serve()``, which the
    # smoke test drives in-process and must not rewrite the test runner's env.
    install_build_stamp()
    _exit_after_drain(serve())


if __name__ == "__main__":
    main()
