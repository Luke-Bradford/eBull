"""Pre-push probe: can the db tier reach the test cluster? (#3975)

Connects the way the db-tier fixtures do — through the URL
``tests/fixtures/ebull_test_db.py`` resolves (``EBULL_TEST_DATABASE_URL``, or the
dev ``database_url`` with the test port) — so a cluster reached through a Unix
socket passes as well as one on TCP. Exits 0 when a connection opens; otherwise
prints ``<ExceptionType>: <message>`` to stderr and exits 1. The hook echoes
that line after "probe said:".
"""

from __future__ import annotations

import sys
from pathlib import Path

import psycopg

# Run as ``python scripts/probe_test_db.py`` puts scripts/ on sys.path, not the
# repo root, so the fixture import below needs the root added.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from tests.fixtures.ebull_test_db import _admin_database_url  # noqa: E402

CONNECT_TIMEOUT_SECONDS = 3


def main() -> int:
    try:
        psycopg.connect(_admin_database_url(), connect_timeout=CONNECT_TIMEOUT_SECONDS).close()
    except Exception as exc:
        print(f"{type(exc).__name__}: {exc}".strip(), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
