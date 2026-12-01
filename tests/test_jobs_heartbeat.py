"""HeartbeatWriter unit coverage (#719).

Drives ``HeartbeatWriter.beat`` against the per-worker test DB so the
SQL upsert (ON CONFLICT (subsystem) DO UPDATE) is exercised. The
``heartbeat_loop`` driver is exercised structurally via a stop_event
that fires after one tick — a longer integration runs lives in the
smoke gate against the running jobs process.

Per #893, points at the worker's ``ebull_test_<run>_<worker>`` DB.
"""

from __future__ import annotations

import threading
from collections.abc import Generator
from datetime import UTC, datetime
from typing import Any

import psycopg
import pytest

from app.jobs.heartbeat import HeartbeatWriter, heartbeat_loop
from tests.fixtures.ebull_test_db import test_database_url, test_db_available

pytestmark = pytest.mark.skipif(
    not test_db_available(),
    reason="ebull_test DB unavailable; heartbeat tests require a real DB",
)


@pytest.fixture()
def _cleanup_subsystems() -> Generator[list[str]]:
    """Track subsystem rows the test wrote so teardown can delete them."""
    written: list[str] = []
    yield written
    if written:
        with psycopg.connect(test_database_url(), autocommit=True) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "DELETE FROM job_runtime_heartbeat WHERE subsystem = ANY(%s)",
                    (written,),
                )


def test_beat_inserts_then_updates_row(_cleanup_subsystems: list[str]) -> None:
    subsystem = "test_beat_subsystem"
    _cleanup_subsystems.append(subsystem)
    writer = HeartbeatWriter(test_database_url(), pid=99999, process_started_at=datetime.now(UTC))

    writer.beat(subsystem, notes={"first": True})
    writer.beat(subsystem, notes={"first": False, "second": True})

    with psycopg.connect(test_database_url(), autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT pid, notes FROM job_runtime_heartbeat WHERE subsystem=%s",
                (subsystem,),
            )
            row = cur.fetchone()
    assert row is not None
    assert row[0] == 99999
    # Latest beat overwrites — second notes payload wins.
    assert row[1]["second"] is True


def test_beat_swallows_db_errors() -> None:
    """A heartbeat write that fails must not raise — the next tick resyncs."""
    # Port 1 refuses the connection. Not the dev cluster: the #3788 guard
    # refuses any test connection to it, even one meant to fail.
    writer = HeartbeatWriter(
        "postgresql://postgres:wrongpw@127.0.0.1:1/ebull",
        pid=99999,
        process_started_at=datetime.now(UTC),
    )
    # Should NOT raise — error is logged and swallowed.
    writer.beat("test_swallow")


def test_heartbeat_loop_stops_on_event(_cleanup_subsystems: list[str]) -> None:
    """The loop honours stop_event and exits cleanly."""
    subsystem = "test_loop_stop"
    _cleanup_subsystems.append(subsystem)
    writer = HeartbeatWriter(test_database_url(), pid=99999, process_started_at=datetime.now(UTC))
    stop_event = threading.Event()

    def _provider() -> dict[str, Any]:
        # Set the stop_event after the first beat so the loop exits quickly.
        stop_event.set()
        return {"tick": 1}

    heartbeat_loop(
        writer,
        subsystem,
        stop_event,
        tick_seconds=0.01,
        notes_provider=_provider,
    )

    # The first beat ran (notes_provider was called); after that the
    # stop_event interrupted the wait.
    with psycopg.connect(test_database_url(), autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT notes FROM job_runtime_heartbeat WHERE subsystem=%s",
                (subsystem,),
            )
            row = cur.fetchone()
    assert row is not None
    assert row[0] == {"tick": 1}
