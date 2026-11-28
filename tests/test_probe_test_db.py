"""#3975 — the pre-push hook's database probe connects through the test URL.

The hook used to probe ``socket.create_connection(('localhost', 5433))``,
which a setup reaching Postgres through a Unix socket can never satisfy.
``scripts/probe_test_db.py`` connects the way the db tier does: through the
fixture's resolved test-cluster URL, with a short ``connect_timeout``.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from scripts import probe_test_db
from tests.fixtures import ebull_test_db

_REPO_ROOT = Path(__file__).resolve().parents[1]
_SOCKET_URL = "postgresql://postgres@/ebull_test?host=/tmp/relay-dir&port=5433"


def test_probe_connects_through_the_socket_url(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("EBULL_TEST_DATABASE_URL", _SOCKET_URL)
    seen: dict[str, Any] = {}

    class _Conn:
        def close(self) -> None:
            seen["closed"] = True

    def _connect(conninfo: str, **kwargs: Any) -> _Conn:
        seen["conninfo"] = conninfo
        seen["kwargs"] = kwargs
        return _Conn()

    monkeypatch.setattr(probe_test_db.psycopg, "connect", _connect)

    assert probe_test_db.main() == 0
    assert seen["conninfo"] == "postgresql://postgres@/postgres?host=/tmp/relay-dir&port=5433"
    assert seen["kwargs"] == {"connect_timeout": probe_test_db.CONNECT_TIMEOUT_SECONDS}
    assert seen["closed"] is True
    assert capsys.readouterr().err == ""


def test_socket_url_is_not_mistaken_for_the_dev_cluster() -> None:
    # No netloc host: before #3975 the guard read this as localhost:5432 and
    # refused it as the default dev cluster.
    ebull_test_db._assert_not_dev_cluster(_SOCKET_URL, dev_url="postgresql://postgres:postgres@localhost:5432/ebull")


def test_guard_still_refuses_the_dev_cluster_through_a_socket() -> None:
    dev = "postgresql://postgres@/ebull?host=/tmp/relay-dir&port=5432"
    with pytest.raises(RuntimeError, match="dev cluster"):
        ebull_test_db._assert_not_dev_cluster("postgresql://postgres@/ebull_test?host=/tmp/relay-dir", dev_url=dev)


def test_probe_reports_an_unreachable_database(tmp_path: Path) -> None:
    missing = tmp_path / "no-such-socket-dir"
    env = {**os.environ, "EBULL_TEST_DATABASE_URL": f"postgresql://postgres@/ebull_test?host={missing}&port=5433"}
    result = subprocess.run(
        [sys.executable, "scripts/probe_test_db.py"],
        capture_output=True,
        text=True,
        cwd=_REPO_ROOT,
        env=env,
        timeout=30,
        check=False,
    )
    assert result.returncode != 0
    assert result.stderr.startswith("OperationalError: "), result.stderr
    assert str(missing) in result.stderr
