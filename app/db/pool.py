"""Hardened ``psycopg_pool.ConnectionPool`` factory.

Extracted from ``app/main.py`` (#719) so both the FastAPI process and the
out-of-process jobs runtime can share a single source of truth for the
defences that #717 introduced. Adding a third pool elsewhere with a raw
``ConnectionPool(...)`` call is the regression shape the prevention-log
entry guards against.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any, Final

import psycopg
from psycopg_pool import ConnectionPool

from app.config import settings

# Pool hardening (#717). The dev stack went unresponsive after ~6h of
# uptime when a Docker port-forwarder socket silently died — the pool
# kept handing out the half-open conn and every request then blocked
# on a TCP read that would never complete. Defence is layered:
#
#   1. TCP keepalives (libpq-level) so the OS detects dead peers in
#      ~60s rather than the default ~2h.
#   2. ``check=ConnectionPool.check_connection`` runs SELECT 1 on every
#      checkout (~1ms) — catches conns the OS hasn't yet flagged dead.
#   3. ``max_idle`` / ``max_lifetime`` proactively recycle conns so
#      one bad conn cannot wedge the pool for the rest of uptime.
#   4. ``timeout`` caps how long ``pool.connection()`` will wait, so a
#      saturated or wedged pool surfaces as a 503 instead of hanging
#      the asyncio event loop forever.
_POOL_CONNECTION_KWARGS: dict[str, int] = {
    "keepalives": 1,
    "keepalives_idle": 30,
    "keepalives_interval": 10,
    "keepalives_count": 3,
}


# Pool max-sizes as named constants (#1472 PR1) — single source of truth
# shared by the ``open_pool`` call sites and the connection-budget boot
# guard (``app/db/pg_settings.py``), so the guard's arithmetic can never
# silently drift from the pools it is meant to bound. PR2 of #1472 shrinks
# the API pools once the connection-lifetime audit is clean.
#
# Adding a NEW pool: add its max here AND into
# ``pg_settings._dev_profile_connection_demand`` — otherwise the budget
# guard under-counts and stops bounding real demand. (Settled decision
# #719 already discourages a third raw pool; this keeps the two in lockstep
# if one is added through ``open_pool``.)
DB_POOL_MAX_SIZE: Final[int] = 2
"""API request pool (``app/main.py``). The multi-worker quote distributor
holds two dedicated connections per API worker, so this shrinks 4→2 to preserve
the fixed 27-connection dev-box budget. No request holds a pooled connection
across external I/O (#1492); a bounded two-connection pool therefore fails fast
with PoolTimeout instead of exhausting PostgreSQL."""

AUDIT_POOL_MAX_SIZE: Final[int] = 1
"""API credential-audit pool (``app/main.py``, #111). #1472 PR2b shrank
2→1: audit rows are written on a short side connection, one at a time."""

JOBS_POOL_MAX_SIZE: Final[int] = 2
"""Jobs-process control pool (``app/jobs/__main__.py``).

#2934 shrank 4→2 as an aggregate connection-budget trade: the independent
non-SEC raw-connection term grows by two when the reserved quote lane is added,
while this configured pool maximum falls by two. Job bodies and their source
locks do not borrow this pool; scheduled gate/prerequisite checks and the SEC
floor gate borrow it only for bounded, short statements and release before
external I/O or sleep. The complete old/new arithmetic lives beside
``JOBS_NON_SEC_MAX_CONCURRENCY`` in ``pg_settings.py``."""

BACKGROUND_POOL_MAX_SIZE: Final[int] = 2
"""Jobs-process bounded background pool (#1472 PR4b,
``app/jobs/background_pool.py``). High-frequency short-lived background
WRITES (progress/result/audit rows) borrow from this dedicated pool so
the jobs process's concurrent connection footprint is capped regardless
of cadence concurrency — instead of opening a fresh raw
``psycopg.connect`` per write (the cadence-boundary herd PR4 removes).
Sized small: these are sub-millisecond upserts, not long transactions.
Add to ``pg_settings._dev_profile_connection_demand`` (done) so the boot
budget guard counts it."""


def open_pool(
    name: str,
    *,
    min_size: int,
    max_size: int,
    autocommit: bool = False,
    application_name: str | None = None,
) -> ConnectionPool[psycopg.Connection[Any]]:
    """Open a hardened psycopg ConnectionPool. Caller owns the pool's lifetime.

    The settings module's ``database_url`` is read at call time, so a
    test that monkey-patches it before invoking ``open_pool`` gets a
    pool against the override URL — no caching, no closure capture.

    ``autocommit`` (#1472 PR4b): when True, a ``configure`` callback sets
    ``conn.autocommit = True`` on every pooled connection. Background
    WRITERS rely on this — on a NON-autocommit pooled conn,
    ``with conn.transaction()`` becomes a SAVEPOINT (psycopg3 quirk)
    instead of a real BEGIN/COMMIT, silently breaking write durability /
    rollback isolation. Default False preserves existing pool behaviour.

    ``application_name`` (#1472 PR4b, PR3 labelling convention): stamps the
    pooled connections in ``pg_stat_activity`` so the pool's footprint is
    attributable. Merged into the libpq connection kwargs.
    """
    kwargs: dict[str, Any] = dict(_POOL_CONNECTION_KWARGS)
    if application_name is not None:
        kwargs["application_name"] = application_name

    configure: Callable[[psycopg.Connection[Any]], None] | None = None
    if autocommit:

        def _set_autocommit(conn: psycopg.Connection[Any]) -> None:
            conn.autocommit = True

        configure = _set_autocommit

    pool: ConnectionPool[psycopg.Connection[Any]] = ConnectionPool(
        settings.database_url,
        min_size=min_size,
        max_size=max_size,
        kwargs=kwargs,
        configure=configure,
        check=ConnectionPool.check_connection,
        max_idle=600.0,
        max_lifetime=1800.0,
        timeout=15.0,
        name=name,
    )
    pool.wait()
    return pool
