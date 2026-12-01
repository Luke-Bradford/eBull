"""#3788 — the per-test refusal of connections to the operator's dev cluster.

The static grep in ``tests/smoke/test_no_settings_url_in_destructive_paths.py``
only sees a test that opens the dev URL itself. It cannot see a test that calls
a production function which opens its OWN connection on the configured dev URL
and UPDATEs (``reap_orphaned_syncs``, #3785; ``_tracked_job``, #2218). The
guard in ``tests/fixtures/dev_db_guard.py`` refuses the connection instead,
wherever it is opened.

⚠ This module needs no Postgres, so it stays in the fast tier that CI runs:
keep the db-tier source markers listed in ``tests/conftest.py`` out of it.

Every dev-cluster URL here names a database that does not exist, so if the
guard were missing the connect fails on "database does not exist" and no row
on the dev DB can be touched.
"""

from __future__ import annotations

import psycopg
import pytest
from psycopg.conninfo import conninfo_to_dict
from psycopg_pool import ConnectionPool

from app.config import settings
from app.services.sync_orchestrator.reaper import reap_orphaned_syncs
from tests.fixtures.dev_db_guard import (
    DevDbConnectionRefused,
    take_violations,
    targets_dev_cluster,
)
from tests.fixtures.ebull_test_db import _DEV_DATABASE_URL, _swap_database, _swap_port

_PROBE_DB = "ebull_3788_guard_probe_absent"
_DEV_PROBE_URL = _swap_database(_DEV_DATABASE_URL, _PROBE_DB)


def test_reaper_on_dev_cluster_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    """The #3785 shape: a production writer that opens its own connection."""
    monkeypatch.setattr(settings, "database_url", _DEV_PROBE_URL)

    with pytest.raises(DevDbConnectionRefused):
        reap_orphaned_syncs()

    assert len(take_violations()) == 1


def test_swallowed_refusal_is_recorded() -> None:
    """Best-effort writers catch ``Exception``; the refusal must survive that."""
    try:
        psycopg.connect(_DEV_PROBE_URL)
    except Exception:
        pass

    violations = take_violations()
    assert len(violations) == 1
    assert _PROBE_DB in violations[0]


def test_keyword_and_pool_connects_refused() -> None:
    dev = conninfo_to_dict(_DEV_DATABASE_URL)

    with pytest.raises(DevDbConnectionRefused):
        psycopg.connect(host=dev.get("host", "localhost"), port=dev.get("port", "5432"), dbname=_PROBE_DB)
    assert len(take_violations()) == 1

    # The app's pool connects through ``Connection.connect`` in a worker thread.
    pool = ConnectionPool(_DEV_PROBE_URL, min_size=1, open=False)
    try:
        with pytest.raises(Exception):  # noqa: B017 — PoolTimeout; the refusal is in the worker thread
            pool.open(wait=True, timeout=1)
    finally:
        pool.close()
    assert take_violations(), "a pool connect to the dev cluster was not refused"


def test_test_cluster_not_flagged() -> None:
    assert targets_dev_cluster(_DEV_DATABASE_URL)
    assert targets_dev_cluster(_swap_database(_DEV_DATABASE_URL, "postgres"))
    assert not targets_dev_cluster(_swap_port(_DEV_DATABASE_URL, "5433"))
    assert not targets_dev_cluster("postgresql://u@db.example.invalid:5432/ebull")


@pytest.mark.dev_db
def test_dev_db_marker_exempts() -> None:
    """A ``dev_db`` test reaches the server: the error is libpq's, not the guard's."""
    with pytest.raises(psycopg.OperationalError):
        psycopg.connect(_DEV_PROBE_URL, connect_timeout=2)
    assert take_violations() == []
