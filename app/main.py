from __future__ import annotations

import asyncio
import logging
import threading
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import psycopg
from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
from psycopg_pool import ConnectionPool
from pydantic import BaseModel, Field

# #873: importing this package side-effect-populates
# ``sec_manifest_worker._PARSERS`` so the ``/coverage/manifest-parsers``
# audit endpoint reads the same registry the worker process sees.
# Without this import the API would always report
# ``has_registered_parser=False`` while the worker actually parses,
# producing a false-stuck operator signal.
import app.services.manifest_parsers  # noqa: F401, E402
from app.api._debug_ws import router as debug_ws_router
from app.api.ai_trial import router as ai_trial_router
from app.api.alerts import router as alerts_router
from app.api.attribution import router as attribution_router
from app.api.audit import router as audit_router
from app.api.auth import require_session_or_service_token
from app.api.auth_bootstrap import router as auth_bootstrap_router
from app.api.auth_session import router as auth_session_router
from app.api.auth_setup import router as auth_setup_router
from app.api.bootstrap import router as bootstrap_router
from app.api.broker_credentials import router as broker_credentials_router
from app.api.budget import router as budget_router
from app.api.business_summary_admin import router as business_summary_admin_router
from app.api.calendar import router as calendar_router
from app.api.capability_overrides_admin import router as capability_overrides_admin_router
from app.api.config import KillSwitchRequest, KillSwitchResponse, post_kill_switch
from app.api.config import router as config_router
from app.api.copy_trading import router as copy_trading_router
from app.api.coverage import router as coverage_router
from app.api.filings import router as filings_router
from app.api.fund_metadata import router as fund_metadata_router
from app.api.fundamentals_admin import router as fundamentals_admin_router
from app.api.instruments import router as instruments_router
from app.api.jobs import router as jobs_router
from app.api.market_calendar import router as market_calendar_router
from app.api.news import router as news_router
from app.api.operator_ingest import router as operator_ingest_router
from app.api.operators import router as operators_router
from app.api.orders import router as orders_router
from app.api.portfolio import router as portfolio_router
from app.api.price_quarantine import router as price_quarantine_router
from app.api.processes import router as processes_router
from app.api.ranking_pot import router as ranking_pot_router
from app.api.recommendations import router as recommendations_router
from app.api.reports import router as reports_router
from app.api.scores import router as scores_router
from app.api.sse_quotes import router as sse_quotes_router
from app.api.strategies import router as strategies_router
from app.api.sync import router as sync_router
from app.api.system import router as system_router
from app.api.tax import router as tax_router
from app.api.theses import instrument_thesis_router
from app.api.theses import router as theses_router
from app.api.watchlist import router as watchlist_router
from app.config import DEV_LIKE_ENVS, settings
from app.db import get_conn
from app.db.build_stamp import install_build_stamp
from app.db.migrations import migration_status, run_migrations
from app.db.pg_settings import API_CREDENTIAL_HEALTH_LISTENER_APPLICATION_NAME
from app.db.pool import AUDIT_POOL_MAX_SIZE, DB_POOL_MAX_SIZE, open_pool
from app.jobs.credential_health_listener import listener_loop as credential_health_listener_loop
from app.security import master_key
from app.security.secrets_crypto import set_active_key as set_broker_encryption_key
from app.services.broker_credentials import (
    CredentialNotFound,
    load_credential_for_provider_use,
)
from app.services.coverage import override_tier
from app.services.credential_health_cache import CredentialHealthCache
from app.services.etoro_websocket import EtoroWebSocketSubscriber
from app.services.operator_setup import ensure_startup_token, operators_empty
from app.services.operators import (
    AmbiguousOperatorError,
    NoOperatorError,
    sole_operator_id,
)
from app.services.quote_stream import QuoteBus, QuoteDistribution, WsSubscriberLock
from app.services.sync_orchestrator.layer_state import compute_layer_states_from_db
from app.services.sync_orchestrator.layer_types import LayerState
from app.system import served_build

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")

# Third-party loggers default to INFO, which is far too noisy for our
# workload. The SEC ingester fan-out emits 500-1000 httpx requests
# per hourly tick; without this hoist, every fetch logs an INFO line
# to stdout. Under sustained load the resulting print-throughput
# starves the asyncio event loop on stdout I/O — unrelated request
# handlers go unresponsive while the SEC backfill is mid-run.
# WARNING preserves error visibility (4xx/5xx, retries) without the
# per-request flood.
logging.getLogger("httpx").setLevel(logging.WARNING)
# httpcore is the connection-level layer underneath httpx; its
# DEBUG/INFO is even noisier (one line per socket event).
logging.getLogger("httpcore").setLevel(logging.WARNING)

logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    # #3119 — FIRST, before migrations or any other startup work. The 2026-09-16
    # wedge had no detector for either half (stale code, then no responses), and
    # a startup that hangs is one of the shapes it could have been. Registering
    # after the expensive work would leave exactly that shape uncovered.
    #
    # The two halves are dispatched differently on purpose. Registering the
    # SIGUSR1 handler opens one file and is what a startup wedge actually needs,
    # so it is awaited. Publishing the sidecar runs three git subprocesses whose
    # bounds sum to 15s, so it is fired into the background — a slow filesystem
    # must not be able to delay every boot through the feature that exists to
    # detect stalls (review WARNING on PR #3133).
    #
    # Skipped under test: every in-process client harness drives this lifespan,
    # and the sidecar names a single serving worker, so a test process must not
    # overwrite the real one's pid. See served_build.running_under_test.
    if not served_build.running_under_test():
        dump_handler_ready = served_build.register_dump_handler()
        # Held on app.state because a bare create_task reference may be
        # garbage-collected mid-flight, which cancels the task silently.
        app.state.served_build_task = asyncio.create_task(
            asyncio.to_thread(served_build.publish_identity, faulthandler_ready=dump_handler_ready)
        )
        # #3614: awaited, unlike the sidecar, because it must land before the first
        # connection (migrations, next) for that connection's rows to carry it.
        await asyncio.to_thread(install_build_stamp)

    logger.info("Running pending migrations...")
    applied = await asyncio.to_thread(run_migrations)
    if applied:
        logger.info("Applied %d migration(s): %s", len(applied), applied)
    else:
        logger.info("No pending migrations.")

    # PR1a #1064 — fail-fast at lifespan startup if SCHEDULED_JOBS and
    # _BOOTSTRAP_STAGE_SPECS disagree on a job_name's source. Codex
    # round-1 BLOCKING: silent fallback violates the source-lock
    # decision; lazy resolution defers the failure to first JobLock
    # acquisition (after a bootstrap stage may already be marked
    # running). Forcing here surfaces the conflict at boot, before any
    # job dispatch.
    from app.jobs.sources import get_job_name_to_source

    get_job_name_to_source()

    # #1187 — fail-fast if PG ``max_locks_per_transaction`` is below the
    # floor calibrated for eBull's quarterly-partitioned ownership
    # schema. Spec
    # ``docs/superpowers/specs/2026-05-17-pg-max-locks-per-tx-guard.md``.
    # ``asyncio.to_thread`` keeps the synchronous psycopg connect off
    # the event loop (Claude bot WARNING on PR #1188 round-2). Mirrors
    # the ``run_migrations`` invocation at the top of this function.
    from app.db.pg_settings import enforce_max_locks_floor

    def _probe_pg_locks_floor() -> None:
        with psycopg.connect(settings.database_url) as guard_conn:
            enforce_max_locks_floor(guard_conn)

    await asyncio.to_thread(_probe_pg_locks_floor)

    # #1472 PR1 — fail-fast if configured connection demand cannot fit
    # the dev co-deployment's usable budget (max_connections −
    # superuser_reserved_connections). Mirrors the locks-floor probe
    # above (``asyncio.to_thread`` keeps the sync connect off the event
    # loop). A mathematically-impossible pool config refuses to boot here
    # instead of silently degrading into a cadence-boundary connection
    # herd at runtime. Spec:
    # ``docs/proposals/infra/2026-06-04-db-connection-discipline.md`` PR1.
    from app.db.pg_settings import enforce_connection_budget

    def _probe_connection_budget() -> None:
        with psycopg.connect(settings.database_url) as guard_conn:
            enforce_connection_budget(guard_conn, process="api")

    await asyncio.to_thread(_probe_connection_budget)

    # #1233 PR12 — fail-fast if PG < 17. PR12 rewrote every
    # ``refresh_*_current`` helper to PG17 ``MERGE … WHEN NOT MATCHED
    # BY SOURCE``; PG15/16 only have ``WHEN NOT MATCHED [BY TARGET]``
    # and would crash at first refresh with ``syntax error at or near
    # "BY"``. Spec
    # ``docs/superpowers/specs/2026-05-21-pr12-ownership-current-writer-merge.md`` §7.
    # ``asyncio.to_thread`` keeps the synchronous psycopg connect off
    # the event loop (mirror of the locks-floor probe above).
    from app.system.postgres_version_guard import assert_postgres_min_version

    def _probe_pg_min_version() -> None:
        with psycopg.connect(settings.database_url) as guard_conn:
            assert_postgres_min_version(guard_conn)

    await asyncio.to_thread(_probe_pg_min_version)

    # #1208 Sub 6 — runtime_config singleton vanish guard. Migration
    # sql/015_runtime_config.sql seeds the singleton via
    # ``INSERT ... ON CONFLICT DO NOTHING``; if the row is later lost
    # (manual DELETE, snapshot restore from pre-seed era, future
    # bootstrap reset script) every endpoint that reads runtime_config
    # fail-closes with 503. Boot-time guard re-seeds with safe defaults
    # so the live system tolerates losing the row. See
    # docs/review-prevention-log.md section 'Singleton-row migrations
    # need a boot-time presence guard'.
    # ``autocommit=True`` at connect time so no implicit tx is opened
    # before the helper's ``conn.transaction()`` BEGIN.
    from app.services.runtime_config import ensure_runtime_config_singleton

    def _ensure_runtime_config_singleton_probe() -> None:
        with psycopg.connect(settings.database_url, autocommit=True) as guard_conn:
            ensure_runtime_config_singleton(guard_conn)

    await asyncio.to_thread(_ensure_runtime_config_singleton_probe)

    # #1232 — same singleton-vanished posture for ``kill_switch`` +
    # ``bootstrap_state``. Both seed rows ship via one-time
    # ``INSERT ... ON CONFLICT DO NOTHING`` migrations (sql/010 and
    # sql/129); if the row is later lost (manual DELETE, snapshot
    # restore from pre-seed era, dev DB wipe script), service callers
    # fail-closed with no programmatic recovery path. Auto-reseed at
    # lifespan mirrors the ``runtime_config`` precedent above — WARNING
    # log surfaces the recovery + (for kill_switch) a single
    # runtime_config_audit row records the boot-recovery write.
    # Provenance: 2026-05-19 T9-POST drive (Phase C of #1208) lost the
    # kill_switch seed row → every operator trigger rejected for hours
    # of wall-clock before the row was manually re-inserted.
    from app.services.bootstrap_state import ensure_bootstrap_state_singleton
    from app.services.ops_monitor import ensure_kill_switch_singleton

    def _ensure_kill_switch_singleton_probe() -> None:
        with psycopg.connect(settings.database_url, autocommit=True) as guard_conn:
            ensure_kill_switch_singleton(guard_conn)

    await asyncio.to_thread(_ensure_kill_switch_singleton_probe)

    def _ensure_bootstrap_state_singleton_probe() -> None:
        with psycopg.connect(settings.database_url, autocommit=True) as guard_conn:
            ensure_bootstrap_state_singleton(guard_conn)

    await asyncio.to_thread(_ensure_bootstrap_state_singleton_probe)

    # #1232 follow-up — same singleton-vanish posture for budget_config
    # and transaction_cost_config. Discovered post-dev-DB-wipe: a
    # TRUNCATE that purged these tables left /budget/config 503-ing
    # ("Failed to load") in the SettingsPage with no programmatic
    # recovery. Auto-reseed at lifespan with column defaults.
    from app.services.budget import ensure_budget_config_singleton
    from app.services.transaction_cost import ensure_transaction_cost_config_singleton

    def _ensure_budget_config_singleton_probe() -> None:
        with psycopg.connect(settings.database_url, autocommit=True) as guard_conn:
            ensure_budget_config_singleton(guard_conn)

    await asyncio.to_thread(_ensure_budget_config_singleton_probe)

    def _ensure_transaction_cost_config_singleton_probe() -> None:
        with psycopg.connect(settings.database_url, autocommit=True) as guard_conn:
            ensure_transaction_cost_config_singleton(guard_conn)

    await asyncio.to_thread(_ensure_transaction_cost_config_singleton_probe)

    # #1270 — reseed the canonical ``exchanges`` rows if the table is
    # empty. Unlike the singletons above this is reference data seeded
    # once by sql/067; a clean-DB wipe (exchanges is not in any preserve
    # list) leaves it empty → the us_equity cohort JOIN in
    # daily_cik_refresh returns zero rows → zero CIKs stamped → ALL
    # issuer-side SEC ingest processes zero issuers and a bootstrap
    # either hard-errors on the cohort guard or "completes" empty.
    from app.services.exchanges import ensure_exchanges_seeded

    def _ensure_exchanges_seeded_probe() -> None:
        with psycopg.connect(settings.database_url, autocommit=True) as guard_conn:
            ensure_exchanges_seeded(guard_conn)

    await asyncio.to_thread(_ensure_exchanges_seeded_probe)

    # #2436 — give every stored thesis a subject-identity verdict under the
    # CURRENT rule. Same self-heal posture as the probes above, and load-bearing
    # for the same reason: sql/332 can only add NULL columns, every consumer
    # reads NULL as quarantined, so a migrate-and-deploy without this would
    # silently strip the whole historical thesis corpus out of portfolio
    # decisions, scoring, take-profit and reporting. Steady state writes zero
    # rows; a rule-hash change re-verdicts the corpus on the next boot.
    from app.services.thesis_subject_identity import ensure_subject_identity_verdicts

    def _ensure_subject_identity_verdicts_probe() -> None:
        with psycopg.connect(settings.database_url, autocommit=True) as guard_conn:
            written = ensure_subject_identity_verdicts(guard_conn)
        if written:
            logger.warning("Thesis subject-identity verdicts (re)computed for %d row(s) (#2436).", written)

    await asyncio.to_thread(_ensure_subject_identity_verdicts_probe)

    # Open the connection pool after migrations so the schema is up to date.
    pool = open_pool(
        "db_pool",
        min_size=1,
        max_size=DB_POOL_MAX_SIZE,
        application_name="ebull-api-db-pool",
    )
    logger.info("Connection pool opened (min=1, max=%d).", DB_POOL_MAX_SIZE)
    app.state.db_pool = pool

    # #1484: install the cross-process SEC rate gate, backed by the request
    # pool, BEFORE any SEC provider is constructed in this process.
    from app.providers.postgres_rate_gate import PostgresFloorGate
    from app.providers.rate_gate import SEC_MIN_REQUEST_INTERVAL_S
    from app.providers.sec_rate_gate_holder import set_sec_rate_gate

    set_sec_rate_gate(PostgresFloorGate(pool, budget="sec", floor_s=SEC_MIN_REQUEST_INTERVAL_S))
    logger.info("SEC cross-process rate gate installed (API process).")

    # #111: dedicated small pool for durable credential-access audit
    # writes. Using the request pool risks losing audit rows under
    # saturation (the request handler holds one slot for the read,
    # acquires another for the audit, and a saturated request pool
    # would drop the audit). Sized at min=1, max=AUDIT_POOL_MAX_SIZE
    # (1 after #1472 PR2b) — audit writes are short-lived single-row
    # INSERTs that don't need parallelism. ADR 0001 requires audit-on-
    # every-decryption to be durable independent of caller outcome.
    audit_pool = open_pool(
        "audit_pool",
        min_size=1,
        max_size=AUDIT_POOL_MAX_SIZE,
        application_name="ebull-api-audit-pool",
    )
    logger.info("Audit pool opened (min=1, max=%d).", AUDIT_POOL_MAX_SIZE)
    app.state.audit_pool = audit_pool

    # First-run bootstrap token (issue #106 / ADR 0002).
    with pool.connection() as conn:
        ensure_startup_token(operators_empty=operators_empty(conn))

        # Master-key bootstrap (#114 / ADR-0003, amended 2026-05-07).
        # Must run AFTER the pool is open (we need the connection to
        # verify ciphertext + run stale-cipher soft-revoke) and BEFORE
        # yield (so the boot state is fixed before the first request
        # lands). Never raises on a missing file. Does raise on
        # EBULL_SECRETS_KEY mismatch with existing ciphertext
        # (fail-loud, ADR-0003 §9).
        boot = master_key.bootstrap(conn)
    app.state.boot_state = boot.state
    app.state.broker_key_loaded = boot.broker_encryption_key is not None
    if boot.broker_encryption_key is not None:
        set_broker_encryption_key(boot.broker_encryption_key)
    logger.info(
        "Master-key bootstrap: state=%s broker_key_loaded=%s",
        boot.state,
        boot.broker_encryption_key is not None,
    )

    # Reaper relocates to the jobs entrypoint in #719. The API
    # process must not start the orchestrator and must not reap on
    # behalf of a process it no longer owns.

    # FX bootstrap (#502). Some non-SSE handlers (portfolio, copy-
    # trading, budget/execution) read ``live_fx_rates`` synchronously
    # during request handling and degrade or fail-closed if the
    # table is empty. After PR C cut the cron from hourly to daily,
    # a fresh DB or wiped table would have no rates available until
    # the next 17:00 CET tick. Fire one inline Frankfurter fetch
    # here so the operator's first request post-boot has rates ready.
    #
    # #719 race note: the jobs process also runs a boot-time freshness
    # sweep that may call ``fx_rates_refresh`` if the layer is past its
    # freshness target. The API's ``_bootstrap_fx_rates`` and the
    # orchestrator both check the table is empty / stale before
    # fetching, and the Frankfurter UPSERT keys on (asof, base, quote)
    # so a concurrent double-fetch is at worst one wasted HTTP call —
    # not a correctness bug. The API-side path is preserved because
    # API request-handlers cannot wait on the jobs process to boot.
    try:
        _bootstrap_fx_rates(pool)
    except Exception:
        logger.exception("fx bootstrap failed — continuing startup, daily cron will retry")

    # JobRuntime, sync orchestrator executor registration, reaper, and
    # boot freshness sweep all moved to the out-of-process jobs runtime
    # in #719 (`python -m app.jobs`). The API process serves HTTP only.
    # Smoke tests assert ``app.state.job_runtime`` is not set.

    # In-process quote-tick fan-out bus (#274 Slice 3). Created here
    # so it lives for the full app lifetime; the WS subscriber
    # publishes to it, the SSE endpoint reads from it. Always
    # constructed even if the WS subscriber fails to start — the
    # bus is harmless when nothing publishes, and the SSE endpoint
    # simply emits heartbeats until ticks flow.
    quote_bus = QuoteBus()
    app.state.quote_bus = quote_bus
    quote_distribution = QuoteDistribution(quote_bus)
    app.state.quote_distribution = quote_distribution

    # Credential health cache + listener (#976 / #974/B). The cache
    # is process-local and starts in pre-initialized state — every
    # read returns MISSING until the listener completes its first
    # full-table scan. Consumers (admin UI, future WS subscriber
    # reload after #978) treat MISSING as "fail-safe; do not
    # connect / run".
    credential_health_cache = CredentialHealthCache()
    app.state.credential_health_cache = credential_health_cache
    credential_health_stop = threading.Event()
    app.state.credential_health_stop = credential_health_stop
    credential_health_thread = threading.Thread(
        target=credential_health_listener_loop,
        kwargs={
            "cache": credential_health_cache,
            "pool": pool,
            "stop_event": credential_health_stop,
            # #1472 PR3 — label the API's LISTEN conn in pg_stat_activity.
            "application_name": API_CREDENTIAL_HEALTH_LISTENER_APPLICATION_NAME,
        },
        name="api-credential-health-listener",
        daemon=True,
    )
    credential_health_thread.start()
    app.state.credential_health_thread = credential_health_thread

    # eToro WebSocket live-price subscriber (#274 Slice 1+2+3). Starts
    # only when broker credentials are loadable — otherwise the
    # operator hasn't completed setup yet and there's nothing to
    # subscribe to. WS failures must NOT block the rest of the app.
    # Exactly one API worker may connect to the eToro WS. The lock's dedicated
    # session remains open while this lifespan is live; PostgreSQL releases it
    # automatically if the holder process dies, allowing a restarted worker to
    # acquire on its next startup.
    ws_lock = WsSubscriberLock()
    ws_lock_retry_stop = asyncio.Event()
    app.state.etoro_ws_lock_retry_stop = ws_lock_retry_stop
    try:
        is_ws_holder = await asyncio.to_thread(ws_lock.try_acquire)
    except Exception:
        logger.exception("eToro WS subscriber lock unavailable; continuing without WS subscriber")
        is_ws_holder = False
    app.state.etoro_ws_lock = ws_lock
    ws_subscriber = (
        await _maybe_start_etoro_ws(pool, audit_pool, quote_bus, quote_distribution, credential_health_cache)
        if is_ws_holder
        else None
    )
    if not is_ws_holder:
        logger.info("eToro WS subscriber not started: another API worker holds the advisory lock")
    if ws_subscriber is not None:
        quote_distribution.set_subscription_handler(
            ws_subscriber.add_instruments,
            ws_subscriber.remove_instruments,
        )
    ws_lock_retry_task: asyncio.Task[None] | None = None
    if not is_ws_holder:

        async def _retry_ws_subscriber_start() -> None:
            nonlocal ws_subscriber
            try:
                while await ws_lock.wait_for_acquire(ws_lock_retry_stop):
                    candidate = await _maybe_start_etoro_ws(
                        pool,
                        audit_pool,
                        quote_bus,
                        quote_distribution,
                        credential_health_cache,
                    )
                    if candidate is not None:
                        ws_subscriber = candidate
                        quote_distribution.set_subscription_handler(
                            candidate.add_instruments,
                            candidate.remove_instruments,
                        )
                        app.state.etoro_ws = candidate
                        logger.info("eToro WS subscriber lock acquired after failover")
                        return
                    await asyncio.to_thread(ws_lock.close)
                    logger.warning("eToro WS lock acquired but subscriber did not start; retrying")
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("eToro WS subscriber failover retry stopped")

        ws_lock_retry_task = asyncio.create_task(_retry_ws_subscriber_start())
        app.state.etoro_ws_lock_retry_task = ws_lock_retry_task
    # A non-holder still needs to relay the SSE stream's visibility-driven
    # subscribe/unsubscribe calls to the holder; otherwise its local clients
    # would receive heartbeats forever because no worker requested their topics.
    app.state.etoro_ws = ws_subscriber or quote_distribution

    # Listener startup is isolated so a partially-started listener is cleaned
    # up before this lifespan can fail its startup path. Its normal shutdown
    # stays below the direct ``yield`` with the other owned resources.
    listener_started = False
    try:
        quote_distribution.start_listener()
        listener_started = True
    finally:
        if not listener_started:
            quote_distribution.stop_listener()

    yield

    # #3119 — settle the background sidecar write. It is normally finished long
    # before shutdown, but a slow git leaves a pending task at exit, which
    # asyncio reports as "Task was destroyed but it is pending" — a scary line
    # in the logs of the one process whose logs are being read precisely
    # because something is wrong with it (review WARNING round 2 on PR #3133).
    #
    # Bounded and then CANCELLED rather than awaited to completion: the sidecar
    # is a diagnostic, and nothing downstream waits on it, so it must never be
    # able to hold a shutdown open. Doing so would also make this the second
    # unbounded wait in a teardown path, which is close to the shape the ticket
    # is about.
    served_build_task = getattr(app.state, "served_build_task", None)
    if served_build_task is not None:
        try:
            await asyncio.wait_for(asyncio.shield(served_build_task), timeout=5.0)
        except TimeoutError:
            served_build_task.cancel()
            logger.info("served_build: sidecar write did not settle within 5s — cancelled at teardown")
        except asyncio.CancelledError:
            # ⚠⚠ The shield means a CancelledError arriving here is NOT the
            # background task timing out — it is THIS lifespan task being
            # cancelled from outside. Swallowing it would stop the cancellation
            # propagating through the generator and could hang the very
            # shutdown path #3119 exists to detect (review WARNING round 3 on
            # PR #3133). Drop the diagnostic and re-raise: the caller's
            # cancellation outranks a sidecar write.
            served_build_task.cancel()
            raise
        except Exception:
            logger.warning("served_build: sidecar write failed", exc_info=True)

    ws_lock_retry_stop.set()
    if ws_lock_retry_task is not None:
        ws_lock_retry_task.cancel()
        await asyncio.gather(ws_lock_retry_task, return_exceptions=True)

    if ws_subscriber is not None:
        try:
            # Bound the WS stop. ``EtoroWebSocketSubscriber.stop()``
            # already has internal 30s caps on its reconcile-thread
            # wait, but a stuck WS task cancel (rare but observed
            # during watcher-driven reload races) would otherwise
            # block the lifespan teardown indefinitely. 35s gives the
            # internal 30s wait headroom + a 5s outer envelope.
            await asyncio.wait_for(ws_subscriber.stop(), timeout=35.0)
        except TimeoutError:
            logger.warning("EtoroWebSocketSubscriber.stop exceeded 35s — proceeding with teardown")
        except Exception:
            logger.exception("EtoroWebSocketSubscriber.stop failed")

    quote_distribution.stop_listener()
    await asyncio.to_thread(ws_lock.close)

    # Stop the credential-health listener before closing the pool so
    # the inner LISTEN loop's connection close doesn't race a pool
    # shutdown. Daemon thread auto-joins on process exit, but we wait
    # briefly for clean teardown logs.
    try:
        credential_health_stop.set()
        credential_health_thread.join(timeout=5.0)
    except Exception:
        logger.exception("credential-health listener stop raised")

    audit_pool.close()
    logger.info("Audit pool closed.")
    pool.close()
    logger.info("Connection pool closed.")


def _bootstrap_fx_rates(pool: ConnectionPool[Any]) -> None:
    """Populate ``live_fx_rates`` synchronously when the table is empty.

    Per the visibility-driven live-prices spec
    (docs/proposals/etl/visibility-driven-live-prices.md, PR C — moved from
    docs/superpowers/specs/, see docs/_archive/path-migration-map.md), the
    daily Frankfurter cron does not guarantee rates are
    in the table at boot — a fresh DB, a wiped table, or a process
    restart between ECB publishes would all leave readers seeing
    no rows. Non-SSE handlers (``/portfolio``, ``/portfolio/copy-trading``,
    ``budget``) read ``live_fx_rates`` synchronously and either
    degrade or fail-closed if it is empty.

    Strategy: count the table; if non-empty, no-op. If empty, call
    ``fx_rates_refresh`` directly. Calling the actual job (rather
    than duplicating its body) means the FX watermark + ``job_runs``
    audit row advance the same way they would on a normal cron tick
    — so APScheduler's boot catch-up sees the job as fresh and
    does not fire a second back-to-back Frankfurter hit (Codex
    round 2 finding 1 on PR for #502).

    Runs BEFORE ``start_runtime()`` so the scheduler boot path
    cannot race this call on the same row (spec v3 ordering pin).
    """
    from app.workers.scheduler import fx_rates_refresh

    with pool.connection() as conn:
        row = conn.execute("SELECT COUNT(*) FROM live_fx_rates").fetchone()
        existing = int(row[0]) if row and row[0] is not None else 0
        if existing > 0:
            logger.info("fx bootstrap: %d existing rows, skipping inline fetch", existing)
            return

    logger.info("fx bootstrap: live_fx_rates is empty, running fx_rates_refresh inline")
    try:
        fx_rates_refresh()
    except Exception:
        logger.warning(
            "fx bootstrap: fx_rates_refresh raised; daily cron will retry",
            exc_info=True,
        )


async def _maybe_start_etoro_ws(
    pool: ConnectionPool[Any],
    audit_pool: ConnectionPool[Any],
    bus: QuoteBus,
    distribution: QuoteDistribution,
    credential_cache: CredentialHealthCache,
) -> EtoroWebSocketSubscriber | None:
    """Boot the WS subscriber when credentials are available.

    Pulled out of ``lifespan`` so the credential-load + subscriber
    start runs under a single broad try/except — a missing or
    invalid credential pair must not crash startup. Returns ``None``
    when credentials aren't loadable yet (pre-setup flow).
    """
    try:
        with pool.connection() as conn:
            op_id = sole_operator_id(conn)
            # #111: pass the dedicated audit pool so the audit row
            # is written on a side connection from a separate pool
            # — durable independent of this conn's transaction state
            # AND independent of request-pool saturation.
            api_key = load_credential_for_provider_use(
                conn,
                operator_id=op_id,
                provider="etoro",
                label="api_key",
                environment=settings.etoro_env,
                caller="etoro_ws_subscriber",
                audit_pool=audit_pool,
            )
            user_key = load_credential_for_provider_use(
                conn,
                operator_id=op_id,
                provider="etoro",
                label="user_key",
                environment=settings.etoro_env,
                caller="etoro_ws_subscriber",
                audit_pool=audit_pool,
            )
    except (NoOperatorError, AmbiguousOperatorError, CredentialNotFound) as exc:
        logger.info(
            "EtoroWebSocketSubscriber not started (%s): %s",
            type(exc).__name__,
            exc,
        )
        return None
    except Exception:
        logger.exception("EtoroWebSocketSubscriber credential load failed")
        return None

    subscriber = EtoroWebSocketSubscriber(
        api_key=api_key,
        user_key=user_key,
        env=settings.etoro_env,
        pool=pool,
        bus=bus,
        distribution=distribution,
        # Credential-aware mode (#978 / #974/D): pre-flight on cache,
        # exponential backoff on auth failure, write-through on every
        # auth outcome. Falls back to legacy fixed-5s reconnect when
        # any of these is None.
        operator_id=op_id,
        credential_cache=credential_cache,
        audit_pool=audit_pool,
    )
    try:
        await subscriber.start()
    except Exception:
        logger.exception("EtoroWebSocketSubscriber.start failed")
        return None
    return subscriber


app = FastAPI(title="eBull", version="0.1.0", lifespan=lifespan)
app.include_router(alerts_router)
app.include_router(attribution_router)
app.include_router(auth_setup_router)
app.include_router(auth_bootstrap_router)
app.include_router(auth_session_router)
app.include_router(operators_router)
app.include_router(audit_router)
app.include_router(budget_router)
app.include_router(calendar_router)
app.include_router(broker_credentials_router)
app.include_router(config_router)
app.include_router(copy_trading_router)
app.include_router(coverage_router)
app.include_router(price_quarantine_router)
app.include_router(business_summary_admin_router)
app.include_router(fund_metadata_router)  # #1171 fund-metadata endpoints
app.include_router(fundamentals_admin_router)  # #677 fundamentals force-refresh
# Debug router is dev/test-only — exposes operator-credentialled
# pass-throughs to eToro (`/_debug/etoro-candles-probe`,
# `/_debug/etoro-instrument-raw`) plus internal subscriber state
# (`/_debug/etoro-ws`). Allowlist (NOT denylist on `prod`) so future
# environments like `staging`/`qa`/`uat` are denied by default and
# never silently expose operator credentials. Add new envs here
# explicitly when they need diagnostic access. PR #610 review.
if settings.app_env in DEV_LIKE_ENVS:
    app.include_router(debug_ws_router)
app.include_router(capability_overrides_admin_router)
app.include_router(filings_router)
app.include_router(instruments_router)
app.include_router(jobs_router)
app.include_router(market_calendar_router)
app.include_router(operator_ingest_router)
app.include_router(news_router)
app.include_router(orders_router)
app.include_router(portfolio_router)
app.include_router(processes_router)
app.include_router(recommendations_router)
app.include_router(reports_router)
app.include_router(scores_router)
app.include_router(sse_quotes_router)
app.include_router(strategies_router)
app.include_router(ai_trial_router)
app.include_router(ranking_pot_router)
app.include_router(sync_router)
app.include_router(system_router)
app.include_router(tax_router)
app.include_router(bootstrap_router)
app.include_router(theses_router)
app.include_router(instrument_thesis_router)
app.include_router(watchlist_router)


@app.get("/health")
def health(request: Request) -> JSONResponse:
    """Liveness + layer-state rollup.

    200 when every layer is HEALTHY / DEGRADED / RUNNING / RETRYING /
    CASCADE_WAITING / DISABLED (self-healing or operator-gated states).
    503 when ANY layer is ACTION_NEEDED or SECRET_MISSING — external
    monitoring should alert.
    Falls through to 503 with system_state="error" when the state
    machine itself cannot be evaluated (DB pool exhausted, DB down,
    etc.). Acquires the connection inline rather than via
    `Depends(get_conn)` so pool checkout failures map to the same
    503 JSON shape instead of FastAPI's default 500 HTML.

    Trading-mode flags intentionally NOT returned here.  They live in
    runtime_config (DB-backed) and are exposed via /config — surfacing the
    env-backed values would be misleading and stale (issue #56).
    """
    base: dict[str, object] = {
        "env": settings.app_env,
        "etoro_env": settings.etoro_env,
    }
    try:
        pool = getattr(request.app.state, "db_pool", None)
        if pool is None:
            # No pool on app.state — either the lifespan hasn't run
            # (test harness) or the app booted into a degraded mode.
            # Treat as "cannot evaluate" and fall through to the
            # 503 error branch so external monitoring sees it.
            raise RuntimeError("db_pool not initialised on app.state")
        with pool.connection() as conn:
            states = compute_layer_states_from_db(conn)
    except Exception:
        logger.exception("/health: compute_layer_states_from_db failed")
        return JSONResponse(
            {"status": "error", "system_state": "error", **base},
            status_code=503,
        )
    needs_attention = any(s in {LayerState.ACTION_NEEDED, LayerState.SECRET_MISSING} for s in states.values())
    return JSONResponse(
        {
            "status": "ok",
            "system_state": "needs_attention" if needs_attention else "ok",
            **base,
        },
        status_code=503 if needs_attention else 200,
    )


@app.get("/health/live")
async def health_live() -> dict:
    """Event-loop liveness, with no dependency of any kind (#3119).

    ``async def`` with no ``Depends``, no DB and no threadpool hop, so it
    answers iff the event loop is still scheduling. Every other probe on this
    app — ``/health`` and ``/auth/login`` included — is ``def``, and therefore
    dispatched through the AnyIO worker threadpool. On 2026-09-16 both of those
    hung and there was no way to tell a blocked loop from a starved sync path.

    Pairs with ``/health`` as a two-bit discriminator:

    ======================  ==========  ==================================
    ``/health/live``        ``/health``  reading
    ======================  ==========  ==================================
    answers                 answers      both paths live (``/health`` may
                                         legitimately answer 503)
    answers                 hangs        loop alive, sync path not completing
    hangs                   hangs        loop blocked, OR no live worker — the
                                         reload parent owns the listening
                                         socket, so the kernel backlog accepts
                                         connections either way
    hangs                   answers      the probes straddled a restart;
                                         re-probe
    ======================  ==========  ==================================

    ⚠ This narrows the candidate set; it does not name a cause. Row 2 also fits
    ``/health``'s own DB work being slow, and row 3 also fits startup, drain or
    process suspension. The ``SIGUSR1`` thread dump discriminates within a row
    (``app/system/served_build.py``); this endpoint only says which one.

    Returns liveness and uptime ONLY. Build identity (commit, pid, start time)
    goes to the on-disk sidecar instead — a wedged worker cannot answer HTTP
    about its own wedge anyway, and publishing that here would widen the same
    fingerprint surface ``health_db`` below was narrowed to close (#240).
    """
    return {"alive": True, "uptime_s": round(served_build.uptime_s(), 3)}


@app.get("/health/db")
def health_db(conn: psycopg.Connection[object] = Depends(get_conn)) -> dict:
    """Public liveness probe for the DB layer.

    Returns ONLY ``{"db_reachable": bool}`` to unauthenticated callers
    (#240). Earlier revisions echoed the full ``public`` schema's table
    list, the migration history, and raw ``str(exc)`` error text — all
    useful fingerprints for an attacker once the app is reachable
    off-loopback. Schema state and migration history have moved
    behind operator auth in the existing observability endpoints
    (``/sync/layers``, ``/sync/layers/v2``); the public probe is now a
    binary up/down signal only.

    Any exception during the probe is logged at warning level
    (framework + ``logger.warning`` so the operator can still
    investigate) but is NEVER echoed in the response body.
    """
    try:
        # ``migration_status`` itself runs a SELECT against
        # schema_migrations — sufficient to verify the pool is up
        # and the bootstrap table exists, which is all a liveness
        # probe needs to assert.
        migration_status(conn)
        return {"db_reachable": True}
    except Exception:
        logger.warning("/health/db: probe failed", exc_info=True)
        return {"db_reachable": False}


# ---------------------------------------------------------------------------
# Coverage tier override
# ---------------------------------------------------------------------------


class TierOverrideRequest(BaseModel):
    instrument_id: int
    new_tier: int = Field(ge=1, le=3)
    rationale: str = Field(min_length=1)


@app.post("/coverage/override", dependencies=[Depends(require_session_or_service_token)])
def coverage_override(
    body: TierOverrideRequest,
    conn: psycopg.Connection[object] = Depends(get_conn),
) -> dict:
    """Manually override an instrument's coverage tier."""
    try:
        change = override_tier(
            conn=conn,
            instrument_id=body.instrument_id,
            new_tier=body.new_tier,
            rationale=body.rationale,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    return {
        "instrument_id": change.instrument_id,
        "old_tier": change.old_tier,
        "new_tier": change.new_tier,
        "change_type": change.change_type,
        "rationale": change.rationale,
    }


# ---------------------------------------------------------------------------
# Kill switch — deprecated alias
# ---------------------------------------------------------------------------
#
# The canonical route is POST /config/kill-switch (issue #56).  This alias is
# kept temporarily so any existing operator scripts do not break in this
# release.  It delegates to the same handler, so behaviour and audit writes
# are identical.  Remove once the settings UI (#65) lands.


@app.post(
    "/kill-switch",
    dependencies=[Depends(require_session_or_service_token)],
    deprecated=True,
    tags=["config"],
)
def set_kill_switch_deprecated(
    body: KillSwitchRequest,
    conn: psycopg.Connection[object] = Depends(get_conn),
) -> KillSwitchResponse:
    """Deprecated alias for POST /config/kill-switch."""
    return post_kill_switch(body, conn)
