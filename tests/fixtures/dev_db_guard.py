"""Refuse any connection a test opens to the operator's dev cluster (#3788).

Why this exists
---------------
``tests/smoke/test_no_settings_url_in_destructive_paths.py`` greps test files
for a direct connect on the dev URL, and the session size tripwire in
``tests/conftest.py`` measures growth only. Neither sees a test that calls a
production function which opens its OWN connection on
``app.config.settings.database_url`` and UPDATEs or DELETEs —
``reap_orphaned_syncs`` (#3785) and ``_tracked_job`` (#2218) did exactly that
against the operator's ``ebull``.

This guard works at the connection instead of the source: while a test runs,
``psycopg.connect`` and ``psycopg.Connection.connect`` (the path
``psycopg_pool`` uses) refuse any target on the dev cluster's host and port,
before a socket is opened. Matching the CLUSTER, not the database name, also
covers the dev cluster's ``postgres`` admin DB; the test cluster is a separate
one by contract (C1, ``_assert_not_dev_cluster``), so nothing a test needs is
on it.

When the test cluster is up, the fixture also points
``settings.database_url`` at the worker's test DB, which is what the ~40
modules that used to redirect it by hand were doing. Measured on the db tier
(#3788): the refusal alone failed 69 tests in 22 files, almost all of them
``TestClient(app)`` lifespans whose boot reaper and pool ran on the dev DB.
The redirect fixes those without a per-file edit; the refusal still catches
anything that reached the dev cluster some other way (a URL captured before
the test started, an explicit dev URL).

Production code often wraps its writes in ``except Exception`` (best-effort
audit rows, ``_tracked_job``), which would swallow the refusal. So every
refusal is also recorded, and the conftest fixture fails the test at teardown
when any were.

Exemptions: ``tests/smoke/`` drives the real lifespan against the dev DB by
contract, and a test marked ``@pytest.mark.dev_db`` reads the dev DB on
purpose — give the reason next to the marker.
"""

from __future__ import annotations

import threading
from collections.abc import Iterator
from typing import Any
from urllib.parse import urlparse, urlunparse

import psycopg
import pytest
from psycopg.conninfo import conninfo_to_dict

from app.config import settings
from tests.fixtures.ebull_test_db import _DEV_DATABASE_URL, test_database_url, test_db_available

DEV_DB_MARKER = "dev_db"


class DevDbConnectionRefused(RuntimeError):
    """A test tried to connect to the operator's dev cluster."""


_LOOPBACK = frozenset({"localhost", "127.0.0.1", "::1", "0.0.0.0", ""})


def _cluster_hostports(conninfo: str = "", **kwargs: Any) -> set[tuple[str, int]]:
    """Every (host, port) libpq may reach for these connection parameters.

    ``conninfo_to_dict`` folds URL, ``?host=`` / ``?port=`` query and keyword
    forms into one dict, so all of them are compared the same way. Loopback
    aliases and Unix-socket directories name this machine, as in
    ``_assert_not_dev_cluster``.
    """
    params = conninfo_to_dict(conninfo, **kwargs)
    hosts = str(params.get("host") or "").split(",")
    ports = str(params.get("port") or "").split(",")
    result: set[tuple[str, int]] = set()
    for i, raw_host in enumerate(hosts):
        host = raw_host.strip().lower()
        if host.startswith("/") or host in _LOOPBACK:
            host = "localhost"
        raw_port = (ports[i] if i < len(ports) else ports[-1]).strip()
        result.add((host, int(raw_port) if raw_port.isdigit() else 5432))
    return result


_DEV_HOSTPORTS = _cluster_hostports(_DEV_DATABASE_URL)


def targets_dev_cluster(conninfo: str = "", **kwargs: Any) -> bool:
    """True when a connection with these parameters could land on the dev cluster."""
    return bool(_cluster_hostports(conninfo, **kwargs) & _DEV_HOSTPORTS)


def _redact(conninfo: str) -> str:
    parsed = urlparse(conninfo)
    if parsed.password:
        return urlunparse(parsed._replace(netloc=parsed.netloc.replace(f":{parsed.password}@", ":***@")))
    return conninfo


_violations: list[str] = []
_lock = threading.Lock()


def take_violations() -> list[str]:
    """Return and clear the refusals recorded since the last call."""
    with _lock:
        taken = list(_violations)
        _violations.clear()
    return taken


def _refuse_if_dev(conninfo: str, kwargs: dict[str, Any]) -> None:
    try:
        is_dev = targets_dev_cluster(conninfo, **kwargs)
    except psycopg.ProgrammingError:
        return  # unparseable: libpq raises its own error on connect
    if not is_dev:
        return
    dbname = conninfo_to_dict(conninfo, **kwargs).get("dbname", "?")
    message = (
        f"#3788: refused a connection to the dev cluster (database {dbname!r}, "
        f"target {_redact(conninfo) or kwargs!r}). Something under test opened "
        "its own connection on settings.database_url. Point it at the worker "
        "test DB (monkeypatch settings.database_url to test_database_url()), or "
        "mark the test `dev_db` if it reads the dev DB on purpose."
    )
    with _lock:
        _violations.append(message)
    raise DevDbConnectionRefused(message)


@pytest.fixture(autouse=True)
def _refuse_dev_db_connections(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Install the refusal for one test; fail it if anything was refused."""
    if "smoke" in request.node.path.parts or request.node.get_closest_marker(DEV_DB_MARKER):
        yield
        return

    connect_cm = psycopg.Connection.__dict__["connect"]
    original = connect_cm.__func__

    def guarded(cls: type[psycopg.Connection[Any]], conninfo: str = "", **kwargs: Any) -> Any:
        _refuse_if_dev(conninfo, kwargs)
        return original(cls, conninfo, **kwargs)

    take_violations()  # a refusal from a thread outliving an earlier test is not this test's
    if test_db_available():
        # The redirect makes the common case work (a lifespan, a listener, a
        # writer that reads the setting when called); the refusal below
        # catches whatever still reaches the dev cluster.
        monkeypatch.setattr(settings, "database_url", test_database_url())
    monkeypatch.setattr(psycopg.Connection, "connect", classmethod(guarded))
    monkeypatch.setattr(psycopg, "connect", psycopg.Connection.connect)
    yield
    violations = take_violations()
    if violations:
        pytest.fail("\n".join(violations), pytrace=False)
