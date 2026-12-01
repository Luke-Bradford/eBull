"""#2273 — the psycopg rule the per-row ``conn.transaction()`` audit rests on.

``docs/audits/2026-12-01-2273-per-row-transaction-loops.md`` classifies every
``with conn.transaction()`` inside a loop by ONE question: is an implicit
transaction already open when the block is entered? This module asserts that
rule against a real server, from a SECOND session — the only place the
difference is observable (in-process, every write succeeds either way).

* non-autocommit, connection IDLE at block entry → real ``BEGIN``/``COMMIT``:
  the row is visible to another session as soon as the block exits;
* non-autocommit, a read ran since the last commit → ``SAVEPOINT``/``RELEASE``:
  the row is invisible until the caller commits;
* autocommit, a read ran first → still a real ``BEGIN``/``COMMIT``.
"""

from __future__ import annotations

from collections.abc import Iterator

import psycopg
import pytest

from tests.fixtures.ebull_test_db import (
    ebull_test_conn,  # noqa: F401 — fixture re-export
    test_database_url,
)

_PROBE = "t2273_tx_probe"


@pytest.fixture
def probe(ebull_test_conn: psycopg.Connection[tuple]) -> Iterator[psycopg.Connection[tuple]]:  # noqa: F811
    """A probe table, plus an autocommit OBSERVER session to read it from."""
    ebull_test_conn.execute(f"CREATE TABLE IF NOT EXISTS {_PROBE} (n int NOT NULL)")
    ebull_test_conn.execute(f"TRUNCATE {_PROBE}")
    ebull_test_conn.commit()
    observer = psycopg.connect(test_database_url(), autocommit=True)
    try:
        yield observer
    finally:
        observer.close()
        ebull_test_conn.rollback()
        ebull_test_conn.execute(f"DROP TABLE IF EXISTS {_PROBE}")
        ebull_test_conn.commit()


def _visible(observer: psycopg.Connection[tuple]) -> int:
    row = observer.execute(f"SELECT count(*) FROM {_PROBE}").fetchone()
    assert row is not None
    return int(row[0])


def test_idle_non_autocommit_block_commits_on_exit(
    ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
    probe: psycopg.Connection[tuple],
) -> None:
    writer = ebull_test_conn
    assert not writer.autocommit
    for n in range(3):
        with writer.transaction():
            writer.execute(f"INSERT INTO {_PROBE} (n) VALUES (%s)", (n,))
        # Nothing ran between blocks, so each one was top-level and committed.
        assert _visible(probe) == n + 1


def test_read_before_block_on_non_autocommit_degrades_to_savepoint(
    ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
    probe: psycopg.Connection[tuple],
) -> None:
    writer = ebull_test_conn
    for n in range(3):
        writer.execute("SELECT 1")  # e.g. a per-row freshness check or watermark read
        with writer.transaction():
            writer.execute(f"INSERT INTO {_PROBE} (n) VALUES (%s)", (n,))
        assert _visible(probe) == 0, "a read re-opened the implicit tx, so the block was a SAVEPOINT"
    writer.commit()
    assert _visible(probe) == 3


def test_autocommit_block_commits_even_after_a_read(
    ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
    probe: psycopg.Connection[tuple],
) -> None:
    writer = psycopg.connect(test_database_url(), autocommit=True)
    try:
        for n in range(3):
            writer.execute("SELECT 1")
            with writer.transaction():
                writer.execute(f"INSERT INTO {_PROBE} (n) VALUES (%s)", (n,))
            assert _visible(probe) == n + 1
    finally:
        writer.close()
