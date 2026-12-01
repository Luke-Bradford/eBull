"""Shared pytest configuration for eBull tests.

Four responsibilities:

1. Auth bypass for the broad set of pre-existing API tests
   (``require_session_or_service_token`` no-op override). The
   dedicated auth tests in ``test_api_auth_session.py`` clear this
   override per-test to exercise the real dependency.
2. Per-invocation pytest infra (#893): build the
   ``ebull_test_template`` once in the controller, give every xdist
   worker a private DB derived from it, and route ``--basetemp``
   outside the repo so concurrent runs don't share locked tmp dirs.
3. Session-wide dev-DB-size tripwire (#1208 Sub 6): record
   ``pg_database_size('ebull')`` at session start, assert <1 MB growth
   at session end. Catches a test that opens a raw
   ``psycopg.connect(settings.database_url)`` outside the fixture and
   writes through it. Tripwire only — see the fixture docstring.
4. Per-test redirect of ``settings.database_url`` to the worker test DB,
   and refusal of any connection to the dev cluster (#3788,
   ``tests/fixtures/dev_db_guard.py``), which also catches production
   functions that open their own connection on ``settings.database_url``.
   Exempt: ``tests/smoke/`` and tests marked ``dev_db``.
"""

from __future__ import annotations

import functools
import os
import pathlib
import shutil
import tempfile
from collections.abc import Iterator
from types import SimpleNamespace
from typing import Any, cast

# Skip lifespan catch-up in every TestClient(app) enter/exit cycle.
# Without this, each test that enters the FastAPI lifespan fires real
# overdue APScheduler jobs against the dev DB, which then block the
# shutdown(wait=True) path for hundreds of seconds per test. Gated at
# the start() call site in app/jobs/runtime.py so direct catch-up unit
# tests in tests/test_jobs_runtime.py::TestCatchUpOnBoot are unaffected.
# setdefault (not hard-set) lets a developer run
# EBULL_SKIP_CATCH_UP=0 pytest to reproduce catch-up bugs.
os.environ.setdefault("EBULL_SKIP_CATCH_UP", "1")

# Skip the #649A boot freshness sweep in every TestClient(app) enter
# cycle. Without this, every test that enters the FastAPI lifespan
# would dispatch a `scope='behind'` sync that holds the partial-
# unique-index gate; subsequent POST /sync scope='behind' tests in
# unrelated test modules would 409 against it.
os.environ.setdefault("EBULL_SKIP_BOOT_SWEEP", "1")

import psycopg  # noqa: E402
import pytest  # noqa: E402

from app.api.auth import require_session_or_service_token  # noqa: E402
from app.main import app  # noqa: E402
from app.security import unattended_guard  # noqa: E402
from tests.fixtures.dev_db_guard import DEV_DB_MARKER  # noqa: E402
from tests.fixtures.dev_db_guard import (  # noqa: E402
    _refuse_dev_db_connections as _refuse_dev_db_connections,  # noqa: F401 — autouse; #3788
)
from tests.fixtures.ebull_test_db import (  # noqa: E402, F401
    _force_drop_invalid_test_dbs,  # noqa: E402 — #1455 session-start corpse sweep
    _run_id,  # noqa: E402
    build_template_if_stale,
    drop_worker_database,
    test_database_url,  # noqa: E402 — #1274 redirect driver worker conns to test DB
    test_db_available,  # noqa: E402
)
from tests.fixtures.ebull_test_db import (
    _worker_db_keepalive as _worker_db_keepalive,  # noqa: F401 — autouse; #1208 Phase 2 Rail 1
)
from tests.fixtures.ebull_test_db import (
    ebull_test_conn as ebull_test_conn,
)


@pytest.fixture
def registered_strategy_test_candidates(monkeypatch: pytest.MonkeyPatch) -> None:
    """Register synthetic strategy IDs used by execution integration tests.

    Production has no capital candidates today.  Tests that exercise the
    post-admission lifecycle need explicit test-only candidates; treating an
    unknown ID as one would hide the fail-closed boundary those tests protect.

    ⚠ This stands in for a ``StrategyEntry``, so it must carry EVERY field the
    control plane reads off one.  ``retired_reason`` was added by #2845 and its
    absence raised ``AttributeError`` from ``promote_strategy`` — a stub missing a
    field the production type has fails in a way that looks like a code bug rather
    than a fixture gap.  Add new fields here when the entry gains them.
    """
    from app.services import strategy_control_plane

    manifest = dict(strategy_control_plane.STRATEGY_MANIFEST)
    for strategy_id in ("S-ALLOC", "S-GOV", "S-LIVE-GATE", "S-OWN", "S-REC"):
        manifest[strategy_id] = cast(Any, SimpleNamespace(purpose="capital_candidate", retired_reason=None))
    monkeypatch.setattr(strategy_control_plane, "STRATEGY_MANIFEST", manifest)


@pytest.fixture
def seeded_instrument_id(ebull_test_conn: psycopg.Connection[tuple]) -> int:
    """Insert a single fresh instruments row and return its instrument_id.

    Uses a fixed ID (1) — safe because ebull_test_conn TRUNCATEs
    instruments between every test (instruments is in _PLANNER_TABLES).
    """
    ebull_test_conn.execute(
        "INSERT INTO instruments (instrument_id, symbol, company_name, is_tradable) "
        "VALUES (1, 'PR12A', 'PR12 Test Co A', TRUE)"
    )
    ebull_test_conn.commit()
    return 1


@pytest.fixture
def two_seeded_instrument_ids(ebull_test_conn: psycopg.Connection[tuple]) -> tuple[int, int]:
    """Insert two fresh instruments rows and return their instrument_ids.

    Uses fixed IDs (1, 2) — safe because ebull_test_conn TRUNCATEs
    instruments between every test (instruments is in _PLANNER_TABLES).
    """
    ebull_test_conn.execute(
        "INSERT INTO instruments (instrument_id, symbol, company_name, is_tradable) "
        "VALUES (1, 'PR12A', 'PR12 Test Co A', TRUE), "
        "       (2, 'PR12B', 'PR12 Test Co B', TRUE)"
    )
    ebull_test_conn.commit()
    return (1, 2)


def _noop_auth() -> None:  # pragma: no cover - trivial override
    return None


# Module-import-time install so non-fixtured tests see the bypass.
app.dependency_overrides[require_session_or_service_token] = _noop_auth


# Defense-in-depth (#655): re-assert the auth bypass at the start of
# every test. A test fixture elsewhere can call
# ``app.dependency_overrides.clear()`` and forget to restore — that
# wipes this module-global install and any subsequent test (notably
# the smoke test) hits real auth and 401s. Re-installing here makes
# the bypass robust against any other test that mutates the global
# override dict, regardless of test ordering.
@pytest.fixture(autouse=True)
def _reassert_auth_bypass() -> None:
    app.dependency_overrides[require_session_or_service_token] = _noop_auth


# #2224 cause 1 — the same defect class as #655 above, for a key that has no
# single correct value, so re-asserting one is not available.
#
# ``app.dependency_overrides`` is a plain dict on the process-global ``app``.
# Eleven API test modules install their own ``get_conn`` fallback at IMPORT
# time via ``setdefault``, and their non-overriding tests (the 4xx validation
# cases) depend on that key still being there when they run. Nine other
# modules ``pop(get_conn, None)`` in teardown. Under xdist, ungrouped tests
# from different modules are distributed individually to the same worker, so
# a popping test can land immediately before a victim — which then falls
# through to the REAL ``get_conn`` and gets 503 "db pool absent" instead of
# its expected 4xx. That is the issue's "~2 failures per full run, different
# tests each time".
#
# Snapshot-and-restore rather than re-assert: each module's fallback is its
# own, and the fixture must not impose one module's choice on another. It
# tears down AFTER ``teardown_method``, so it undoes teardown damage too, and
# it holds for mutation dialects nobody has written yet — which is why the
# fix is here and not 11 module rewrites or 61 ``xdist_group`` pins.
#
# ⚠ Function-scoped, so it runs INSIDE any module/class-scoped fixture that
# installs an override: that install is already in the snapshot and survives.
@pytest.fixture(autouse=True)
def _restore_dependency_overrides() -> Iterator[None]:
    saved = dict(app.dependency_overrides)
    yield
    app.dependency_overrides.clear()
    app.dependency_overrides.update(saved)


# #2224 residual 4 — the same shape as the fixture above, on a different global.
#
# ``sec_manifest_worker._PARSERS`` is a module-global registry that
# ``app/main.py`` and ``app/jobs/__main__.py`` both populate at startup by
# importing ``app.services.manifest_parsers``. ``clear_registered_parsers()``
# empties it, and 21 test modules call that. Eighteen of them re-register in
# teardown; THREE never do — ``test_sec_manifest_worker.py``,
# ``test_def14a_latest_n_cap.py`` and ``test_manifest_topup_exclusion.py`` —
# so on those workers every later test saw an empty registry.
#
# The victim was ``test_stream_a_stream_c_gate_integration.py::
# test_check_c4_fails_when_a_registered_source_has_no_manifest_drain``, which
# failed roughly once per three full tier runs with "registered_parser_sources()
# returned empty frozenset". Exactly the issue's "~2 per run, different tests
# each time" — and, like the overrides case, only ``clear`` leaks, which is why
# 18 of the 21 callers are harmless and a blanket module rewrite would be wrong.
#
# ⚠ Restore-only, and deliberately NOT "register if empty". Populating would
# mean importing ``app.services.manifest_parsers`` here, measured at 586 ms per
# process against 52 ms for the worker module alone — a cost the pure-logic
# fast tier (the push gate) would pay on every run for a registry it never
# reads. Restoring the pre-test snapshot contains the leak at its source, which
# is enough: a test that needs the registry populated on a cold worker imports
# the package itself, as ``test_manifest_parser_sec_424b.py`` already does.
# ⚠ Bound through the MODULE, not by importing the dict (review bot WARNING on
# PR #3065). ``from ... import _PARSERS`` captures the object, so a test that
# REBINDS ``sec_manifest_worker._PARSERS = {...}`` instead of mutating it would
# leave this fixture restoring a dict nobody reads any more — the restore would
# appear to run and the leak would survive, which is the failure mode this
# fixture exists to make impossible. No test does that today; the point is that
# the fixture must not depend on none ever doing it.
@pytest.fixture(autouse=True)
def _restore_manifest_parser_registry() -> Iterator[None]:
    from app.jobs import sec_manifest_worker

    original = sec_manifest_worker._PARSERS  # noqa: SLF001 — the registry under restore
    saved = dict(original)
    yield
    if sec_manifest_worker._PARSERS is not original:  # noqa: SLF001
        sec_manifest_worker._PARSERS = original  # noqa: SLF001
    if original != saved:
        original.clear()
        original.update(saved)


@pytest.fixture(autouse=True)
def _disarm_unattended_broker_guard(monkeypatch: pytest.MonkeyPatch) -> None:
    """#2645 — pin the unattended-worktree refusal OFF for the suite.

    ``refuse_broker_mutation_if_unattended`` raises when the checkout is a
    linked ``git worktree``, which is where the autonomy loop runs. Long-running
    and experimental work is *supposed* to happen in worktrees (see
    ``.claude/CLAUDE.md``), so without this the ~25 broker tests that drive
    ``place_order`` / ``close_position`` against a mocked transport would pass in
    ``~/Dev/eBull`` and fail in every worktree. A suite whose result depends on
    which checkout it runs in is worse than the flaky timing assertion #2610
    removed: it is deterministic per-environment and inconsistent across them.

    Those tests mock ``_http_write``, so no request can reach a broker and the
    refusal has nothing to protect there.

    ⚠ PINNED FALSE, NOT LEFT AMBIENT. Both branches are still proved — the
    detection itself is table-tested against a real temp directory in
    ``tests/test_unattended_broker_mutation_guard.py``, and one test there
    re-arms this explicitly and drives ``EtoroBrokerProvider.place_order`` to
    show the refusal fires through the shipped method. Disarming without that
    re-arming test would be the fail-open default that disarms an
    absence-asserting test (#2647).
    """
    monkeypatch.setattr(unattended_guard, "is_linked_worktree", lambda *_a, **_k: False)
    # #3614: entries also refuse unmerged or modified code, which every feature branch is.
    # Re-armed and driven through the shipped methods in tests/test_unattended_broker_mutation_guard.py.
    monkeypatch.setattr(unattended_guard, "unmerged_code_reason", lambda *_a, **_k: None)


@pytest.fixture(autouse=True)
def _filer_ingest_worker_conns_use_test_db(monkeypatch: pytest.MonkeyPatch) -> None:
    """#1274 — the parallel filer-ingest driver opens its OWN per-worker
    connections via ``connect_job()`` (psycopg conns are not thread-safe), and
    ``connect_job`` reads ``settings.database_url`` = the operator's DEV DB.
    ``ebull_test_conn`` does NOT redirect that global, so without this fixture a
    test exercising ``ingest_all_active_filers`` / ``ingest_all_fund_filers``
    would open worker conns against the dev DB — a wrong-DB correctness failure
    AND a dev-DB write (the size tripwire is warn-only while the jobs daemon
    holds the lock). Redirect ONLY the driver's ``connect_job`` reference
    (narrow: no other module imports it from there) to the per-worker test DB.
    No-op when no test DB is available (pure-logic runs)."""
    if not test_db_available():
        return
    import app.services.sec_filer_concurrency as _sfc

    monkeypatch.setattr(_sfc, "connect_job", lambda: psycopg.connect(test_database_url()))


# #1208 Sub 6 — session-wide tripwire on dev DB growth.
#
# THIS IS A TRIPWIRE, NOT PROOF of no dev writes. Primary defense
# remains ``tests/fixtures/ebull_test_db.py::assert_test_db`` (rejects
# destructive ops against any DB not matching ``ebull_test_*``) +
# ``tests/smoke/test_no_settings_url_in_destructive_paths.py`` (static
# bug-shape grep). This fixture catches the residual case where a test
# opens a raw ``psycopg.connect(settings.database_url)`` outside the
# fixture path and writes through it — exactly the failure mode that
# almost certainly nuked the ``runtime_config`` singleton on 2026-05-18.
#
# Limits: misses deletes (size flat or shrinks), HOT updates (in-place
# page rewrites), and may false-positive on autovacuum / vacuum / stats
# work running concurrently. Additionally (#1455): when a live jobs
# process holds JOBS_PROCESS_LOCK_KEY on 'ebull', its legitimate writes
# are indistinguishable by size from a leak, so the assertion is skipped
# (warn-only) for that session. This is a conscious tradeoff — the
# exemption is coarse (jobs-running, not jobs-attributed), so a genuine
# leak that coincides with a running jobs process is downgraded to a
# warning rather than a failure. Acceptable because this is a secondary
# tripwire: the PRIMARY defenses (assert_test_db + the static grep smoke
# test above) still fail hard on any destructive op against a non-test DB.
# When this tripwire fires, grep the tests directory for raw
# ``psycopg.connect(settings.database_url)`` and route each use through
# ``tests/fixtures/ebull_test_db.py::test_database_url``.
# Never silence by raising the threshold — fix the offending test.
_DEV_DB_GROWTH_TOLERANCE_BYTES = 1_000_000


def _jobs_process_running() -> bool:
    """True iff a jobs process holds ``JOBS_PROCESS_LOCK_KEY`` on the dev DB.

    When the operator's local jobs process (``python -m app.jobs``) is alive
    during a long full-suite run, it legitimately writes to ``ebull``
    (heartbeat, job_runs, sync_runs, ingested rows) — tens of MB across a
    78-minute run. That growth is NOT a leaked ``psycopg.connect(
    settings.database_url)`` from a test, so the size tripwire must not fail
    on it (#1455).

    Detection reads ``pg_locks`` directly rather than calling
    ``probe_jobs_process_running`` (which momentarily *acquires* the fence):
    a passive tripwire must never perturb lock state — an acquire-probe has a
    sub-ms window where a cold-starting ``python -m app.jobs`` could lose the
    race for its own fence and refuse startup (Codex #1455). A ``bigint``
    advisory lock splits across ``pg_locks`` as ``classid = key>>32``,
    ``objid = key & 0xffffffff``, ``objsubid = 1``. Advisory locks are
    per-database, so we read on the same DB the jobs process fences.

    Best-effort: any error → False (fall through to the normal assertion
    rather than masking a real leak).
    """
    try:
        import psycopg

        from app.config import settings
        from app.jobs.locks import JOBS_PROCESS_LOCK_KEY

        # Decode assumes a non-negative key: Python's arbitrary-precision
        # >> on a negative int would yield a negative high half that the
        # mask silently "corrects". The key is a fixed positive constant;
        # assert it so a future sign change fails loud, not silently
        # mis-decoded (bot #1455 NITPICK).
        assert JOBS_PROCESS_LOCK_KEY >= 0, "JOBS_PROCESS_LOCK_KEY must be non-negative for pg_locks decode"
        classid = (JOBS_PROCESS_LOCK_KEY >> 32) & 0xFFFFFFFF
        objid = JOBS_PROCESS_LOCK_KEY & 0xFFFFFFFF
        with psycopg.connect(settings.database_url, connect_timeout=2) as conn:
            row = conn.execute(
                "SELECT 1 FROM pg_locks "
                "WHERE locktype = 'advisory' AND classid = %s AND objid = %s "
                "  AND objsubid = 1 AND granted "
                "LIMIT 1",
                (classid, objid),
            ).fetchone()
        return row is not None
    except Exception:
        return False


def _read_dev_db_size() -> int | None:
    """Read ``pg_database_size('ebull')`` once.

    Returns None if the dev DB is unreachable (CI, no Postgres, etc.) —
    in that case the tripwire is silently skipped because there's
    nothing to invariant-check.
    """
    try:
        import psycopg  # local import; conftest must load even without psycopg

        from app.config import settings

        dev_db_url = settings.database_url
        with psycopg.connect(dev_db_url, connect_timeout=2) as conn:
            row = conn.execute("SELECT pg_database_size('ebull')").fetchone()
        if row is None or row[0] is None:
            return None
        return int(row[0])
    except Exception:
        return None


@pytest.fixture(scope="session", autouse=True)
def _dev_db_size_tripwire() -> Iterator[None]:
    if os.getenv("CI") == "true":
        yield
        return
    start_size = _read_dev_db_size()
    if start_size is None:
        yield
        return
    yield
    end_size = _read_dev_db_size()
    if end_size is None:
        return
    delta_bytes = end_size - start_size
    if delta_bytes >= _DEV_DB_GROWTH_TOLERANCE_BYTES and _jobs_process_running():
        # A live jobs process holds JOBS_PROCESS_LOCK_KEY on 'ebull' and is
        # the expected author of this growth (#1455). Skip the hard assertion
        # but WARN, so a genuine leak coinciding with a running jobs process
        # is still surfaced in the log rather than silently exempted.
        import warnings

        warnings.warn(
            f"dev DB 'ebull' grew by {delta_bytes} bytes during the session, "
            f"but a jobs process holds JOBS_PROCESS_LOCK_KEY on it — growth "
            f"attributed to the live jobs process; size tripwire skipped "
            f"(#1455). If no jobs process should be running, investigate.",
            stacklevel=2,
        )
        return
    assert delta_bytes < _DEV_DB_GROWTH_TOLERANCE_BYTES, (
        f"TRIPWIRE: dev DB 'ebull' grew by {delta_bytes} bytes during "
        f"the test session (tolerance {_DEV_DB_GROWTH_TOLERANCE_BYTES}). "
        "A test likely opened a raw psycopg.connect(settings.database_url) "
        "and wrote to ebull instead of ebull_test_*. Grep tests/ for "
        "`psycopg.connect(settings.database_url)` and route each use "
        "through `tests/fixtures/ebull_test_db.py::test_database_url`."
    )


def _is_xdist_worker(config: pytest.Config) -> bool:
    return hasattr(config, "workerinput")


def _set_basetemp(config: pytest.Config) -> pathlib.Path:
    """Route pytest tmp dirs outside the repo, partitioned by run id.

    Avoids the Windows-specific lock-leak smell from the legacy
    ``tmp_pytest/`` directory in repo root and lets concurrent
    invocations have non-overlapping tmp trees.
    """
    base = pathlib.Path(tempfile.gettempdir()) / "ebull_pytest" / _run_id()
    base.mkdir(parents=True, exist_ok=True)
    config.option.basetemp = str(base)
    return base


# ---------------------------------------------------------------------------
# DB-backed test auto-classification (test-gate fast tier)
# ---------------------------------------------------------------------------
#
# The pre-push gate runs only the fast tier (`-m "not db"`): pure-logic tests
# that need no Postgres. DB-backed integration tests are the slow, xdist-flaky
# majority (~280 files) and move OFF the per-push critical path — run them with
# `uv run pytest -m db` on demand / pre-merge. Rather than hand-annotate every
# file, classify at collection: a test is DB-backed if it pulls a real-DB
# fixture OR its module source references a real-DB entrypoint (raw
# psycopg.connect, the test-DB URL, run_migrations, or a TestClient lifespan
# that drives the dev DB).
_DB_FIXTURE_NAMES: frozenset[str] = frozenset(
    {
        "ebull_test_conn",
        "ebull_test_db",
        "db_conn",
        "test_pool",
        "test_conn",
        "seeded_instrument_id",
        "two_seeded_instrument_ids",
    }
)
# Strong real-DB signals only. Bare ``psycopg.connect`` is deliberately NOT
# here: hundreds of tests import it solely to build a MagicMock connection and
# never touch Postgres — marking those ``db`` would wrongly exclude fast,
# deterministic mock tests from the gate. A REAL connection always pairs
# ``psycopg.connect(`` with ``settings.database_url`` / ``test_database_url``,
# both already covered below.
_DB_SOURCE_MARKERS: tuple[str, ...] = (
    "ebull_test_conn",
    "test_database_url",
    "run_migrations(",
    # Ephemeral-DB helpers from tests/fixtures/ebull_test_db.py: a module that
    # builds an admin DB or applies migrations against the 5433 cluster IS a DB
    # test. Missing these let test_migration_156 / test_dev_test_db_reaper leak
    # into the fast tier, breaking the "no DB ⇒ no xdist contention" invariant
    # the pre-push gate relies on (#1808 follow-up).
    "_admin_database_url",
    "_apply_migrations(",
    "settings.database_url",
    "TestClient",
)


@functools.cache
def _module_source_touches_db(path: str) -> bool:
    try:
        source = pathlib.Path(path).read_text(encoding="utf-8")
    except OSError:
        return False
    return any(marker in source for marker in _DB_SOURCE_MARKERS)


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    """Auto-apply the ``db`` marker so the fast gate can deselect DB tests."""
    for item in items:
        if _DB_FIXTURE_NAMES & set(getattr(item, "fixturenames", ())):
            item.add_marker("db")
        elif _module_source_touches_db(str(item.path)):
            item.add_marker("db")


def pytest_configure(config: pytest.Config) -> None:
    """Build the test-DB template + set basetemp.

    Runs only in the xdist controller process. Workers inherit the
    template (fully migrated) and the run id (env propagation), so
    they never repeat this work.

    Errors building the template are not fatal: the per-test
    ``ebull_test_conn`` fixture skips cleanly if the DB stack is
    unavailable. We still log a warning via ``test_db_available``
    when a worker actually tries to use it.
    """
    # Registered in every process (controller + workers) so `-m db` /
    # `-m "not db"` selection is honoured regardless of run mode.
    config.addinivalue_line(
        "markers",
        "db: test needs a real Postgres connection (auto-applied at collection). "
        "Excluded from the fast pre-push gate; run the integration tier with `-m db`.",
    )
    config.addinivalue_line(
        "markers",
        f"{DEV_DB_MARKER}: test connects to the operator's dev DB on purpose; exempt from the "
        "#3788 test-DB redirect and dev-cluster refusal in tests/fixtures/dev_db_guard.py. "
        "Say why next to the marker.",
    )

    if _is_xdist_worker(config):
        return

    # #1455 — force-drop datconnlimit=-2 corpses UNCONDITIONALLY at session
    # start, BEFORE build_template_if_stale opens its admin connection. A
    # SIGKILL'd / OOM'd worker (the #1444 18h-crash-loop signature) leaves a
    # -2 corpse that pg_database_size() hangs on, which both wedges
    # postgres_health-backed tests and causes collateral failures across
    # unrelated tests in the same run. build_template_if_stale runs its own
    # corpse sweep, but only AFTER acquiring the template lock + the orphan
    # sweep — and the whole call is best-effort: if any earlier step raises
    # against a degraded cluster, the exception is swallowed as a warning
    # below and the inner sweep never runs. Sweeping first, unconditionally,
    # un-degrades the cluster before any size query or template work.
    try:
        dropped = _force_drop_invalid_test_dbs()
        if dropped:
            import warnings

            warnings.warn(
                f"Swept {len(dropped)} datconnlimit=-2 test-DB corpse(s) at session start (#1455): {dropped}",
                stacklevel=2,
            )
    except Exception:  # pragma: no cover - best-effort; inner sweep retries
        pass

    try:
        build_template_if_stale()
    except AssertionError:
        # #1208 Phase 2 — the orphan sweep's ``_NEVER_DROP`` rail
        # raises ``AssertionError`` on a regex regression that could
        # target the operator dev DB or the test template. MUST
        # escape every outer handler so the failure is loud, not
        # demoted to a warning.
        raise
    except Exception as exc:  # pragma: no cover - best-effort
        # Don't crash the whole pytest invocation just because
        # Postgres is unreachable; tests that need the real DB will
        # skip individually via ``test_db_available``.
        import warnings

        warnings.warn(
            f"Could not build ebull_test_template: {type(exc).__name__}: {exc}",
            stacklevel=2,
        )

    _set_basetemp(config)


def pytest_sessionfinish(session: pytest.Session, exitstatus: int) -> None:
    """Drop this worker's private DB and prune its basetemp dir.

    Runs in every process — controller and workers. The controller
    has no private DB (worker_id == "main" only if no workers ran);
    the drop is a no-op when the DB doesn't exist.

    The template stays so the next invocation reuses it for free.
    """
    drop_worker_database()

    if _is_xdist_worker(session.config):
        return

    # Controller-only: best-effort cleanup of the run's basetemp tree.
    try:
        base = pathlib.Path(tempfile.gettempdir()) / "ebull_pytest" / _run_id()
        if base.exists():
            shutil.rmtree(base, ignore_errors=True)
    except Exception:  # pragma: no cover - best-effort
        pass


# ---------------------------------------------------------------------------
# #2829 — assume criterion 6's M counts whatever a module freezes.
#
# `freeze_preregistration` refuses a declaration no `TRIAL_REGISTER` trial
# claims, so that M cannot be an assertion. Several test modules freeze
# SYNTHETIC identities while testing a different gate entirely (immutability,
# supersession, cost stamps, the live-gate policy). Mapping their fixtures into
# the production register would put fake trials in the artefact that feeds every
# Deflated Sharpe, so they opt into a permissive register instead:
#
#     pytestmark = pytest.mark.usefixtures("assume_trial_registered")
#
# ⚠ NOT autouse. A module that opts in is NOT exercising the #2829 gate, and
# that has to be a visible line in the file rather than a global default —
# otherwise the gate is off everywhere and only its own tests would notice.
# Those live in `tests/test_2829_declaration_trial_binding.py`, which
# deliberately does NOT opt in.
# ---------------------------------------------------------------------------
class _RegisterClaimingAnything:
    """Stands in for `TRIAL_REGISTER` and claims every identity asked of it."""

    version = "test-register-claims-anything"

    def trial_for_declaration(self, strategy_id: str, strategy_version: str) -> Any:
        from app.services.trial_register import DeclaredTrial, TrialExactness

        return DeclaredTrial(
            trial_id=f"{strategy_id}@{strategy_version}",
            description="synthetic fixture trial (#2829 gate not under test here)",
            evidence="tests only",
            exactness=TrialExactness.EXACT,
            declared_for=(strategy_id, strategy_version),
        )

    def freeze_power_record(self, trial: Any) -> dict[str, object]:
        """#3610's power gate is not under test either; ``tests/test_3610_power_check*.py`` own it."""
        return {"fixture": "assume_trial_registered"}


@pytest.fixture
def assume_trial_registered(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("app.services.result_ledger.TRIAL_REGISTER", _RegisterClaimingAnything())


# #3610 — the same opt-in shape for the power gate. Modules that freeze a REAL or hunt-shaped
# claim with no ``TrialDesign`` (every pre-rule register entry, synthetic hunt entries) while
# testing something else opt in; ``tests/test_3610_power_check*.py`` do not. NOT autouse, for the
# reason above.
@pytest.fixture
def assume_trial_powered(monkeypatch: pytest.MonkeyPatch) -> None:
    from app.services.trial_register import TrialRegister

    monkeypatch.setattr(TrialRegister, "freeze_power_record", lambda self, trial: {"fixture": "assume_trial_powered"})


# #3612 slice 2: the paper executor's marked daily-loss gate needs a session-close anchor S
# that matches the engine book at the decision. Suites that drive the trial / pot legs through
# the executor, and do not test that gate, opt in to a flat figure. The gate itself is tested
# in tests/test_3612_marked_daily_loss*.py and tests/test_strategy_paper_executor.py.
@pytest.fixture
def marked_daily_loss_neutral(monkeypatch: pytest.MonkeyPatch) -> None:
    from decimal import Decimal

    from app.services import strategy_paper_executor

    monkeypatch.setattr(strategy_paper_executor, "observe_daily_marked_pnl", lambda *_a, **_k: Decimal("0"))
