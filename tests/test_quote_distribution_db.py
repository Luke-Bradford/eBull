"""Real-Postgres failover coverage for the eToro WS singleton fence."""

from __future__ import annotations

from typing import Any

import psycopg
import pytest

from app.services.quote_stream import ETORO_WS_SUBSCRIBER_LOCK_KEY
from tests.fixtures.ebull_test_db import test_database_url, test_db_available

pytestmark = pytest.mark.skipif(
    not test_db_available(),
    reason="ebull_test DB unavailable -- skipping quote-distribution DB tests",
)


def test_holder_connection_death_releases_the_ws_lock_for_failover() -> None:
    """A replacement worker acquires immediately after the holder dies."""
    holder = psycopg.connect(test_database_url(), autocommit=True)
    contender = psycopg.connect(test_database_url(), autocommit=True)
    failover: psycopg.Connection[Any] | None = None
    try:
        holder_result = holder.execute(
            "SELECT pg_try_advisory_lock(%s)",
            (ETORO_WS_SUBSCRIBER_LOCK_KEY,),
        ).fetchone()
        contender_result = contender.execute(
            "SELECT pg_try_advisory_lock(%s)",
            (ETORO_WS_SUBSCRIBER_LOCK_KEY,),
        ).fetchone()
        assert holder_result == (True,)
        assert contender_result == (False,)

        # Closing models a killed worker: no explicit unlock is possible, but
        # PostgreSQL releases every session-scoped advisory lock on disconnect.
        holder.close()
        failover = psycopg.connect(test_database_url(), autocommit=True)
        failover_result = failover.execute(
            "SELECT pg_try_advisory_lock(%s)",
            (ETORO_WS_SUBSCRIBER_LOCK_KEY,),
        ).fetchone()
        assert failover_result == (True,)
    finally:
        if not holder.closed:
            holder.close()
        contender.close()
        if failover is not None:
            failover.close()
