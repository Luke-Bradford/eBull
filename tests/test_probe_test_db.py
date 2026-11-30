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
        def __enter__(self) -> _Conn:
            return self

        def __exit__(self, *exc: object) -> None:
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


_TCP_DEV_URL = "postgresql://postgres:postgres@localhost:5432/ebull"


@pytest.mark.parametrize(
    "test_url",
    [
        # A socket directory is always on this machine, so it is the local
        # cluster on whatever port it names (5432 by default).
        "postgresql://postgres@/ebull_test?host=/tmp",
        "postgresql://postgres@/ebull_test?host=/var/run/postgresql&port=5432",
        # A host list reaches the dev cluster if ANY entry does.
        "postgresql://postgres@/ebull_test?host=localhost,127.0.0.1&port=5432",
        "postgresql://postgres@/ebull_test?host=db.example,/tmp&port=5432",
    ],
)
def test_guard_refuses_a_socket_or_host_list_url_on_the_dev_port(test_url: str) -> None:
    with pytest.raises(RuntimeError, match="dev cluster"):
        ebull_test_db._assert_not_dev_cluster(test_url, dev_url=_TCP_DEV_URL)


def test_guard_refuses_a_multi_port_url_clearly() -> None:
    with pytest.raises(RuntimeError, match="port list"):
        ebull_test_db._assert_not_dev_cluster(
            "postgresql://postgres@/ebull_test?host=localhost,localhost&port=5433,5434", dev_url=_TCP_DEV_URL
        )


@pytest.mark.parametrize(
    ("test_url", "match"),
    [
        ("postgresql://postgres@/ebull_test?host=/tmp&port=abc", "port 'abc'"),
        ("postgresql://postgres@/ebull_test?host=/tmp&port=", None),
    ],
)
def test_guard_reads_a_bad_or_blank_port_clearly(test_url: str, match: str | None) -> None:
    # A blank port is libpq's default (5432), so it is the dev cluster; a
    # non-numeric one is refused with a message naming it, not a bare ValueError.
    with pytest.raises(RuntimeError, match=match or "dev cluster"):
        ebull_test_db._assert_not_dev_cluster(test_url, dev_url=_TCP_DEV_URL)


def test_guard_reads_a_blank_host_as_the_local_socket() -> None:
    # libpq treats ``host=`` as its default socket, which is this machine.
    with pytest.raises(RuntimeError, match="dev cluster"):
        ebull_test_db._assert_not_dev_cluster(
            "postgresql://postgres@db.example/ebull_test?host=&port=5432", dev_url=_TCP_DEV_URL
        )


@pytest.mark.parametrize(
    ("exc", "line"),
    [
        (ValueError(""), "ValueError"),
        (RuntimeError("first line\n  second line\n"), "RuntimeError: first line second line"),
    ],
)
def test_probe_prints_one_line_for_any_error(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], exc: Exception, line: str
) -> None:
    def _connect(*_args: Any, **_kwargs: Any) -> None:
        raise exc

    monkeypatch.setattr(probe_test_db.psycopg, "connect", _connect)
    assert probe_test_db.main() == 1
    assert capsys.readouterr().err == line + "\n"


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
