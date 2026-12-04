"""Regression tests for the #2377 targeted DEF 14A reparse runner."""

from __future__ import annotations

from typing import Any, cast

from app.services.def14a_ingest import PARSER_VERSION_DEF14A


class _Cursor:
    def __init__(self, rows: list[tuple[str]]) -> None:
        self.rows = rows
        self.rowcount = 1
        self.executed: list[tuple[str, tuple[Any, ...]]] = []

    def execute(self, query: str, params: tuple[Any, ...]) -> _Cursor:
        self.executed.append((query, params))
        return self

    def fetchall(self) -> list[tuple[str]]:
        return self.rows


class _Conn:
    def __init__(self, rows: list[tuple[str]]) -> None:
        self.cursor = _Cursor(rows)

    def execute(self, query: str, params: tuple[Any, ...]) -> _Cursor:
        return self.cursor.execute(query, params)


def test_cohort_is_only_parsed_stale_def14a_rows() -> None:
    from scripts.backfill_2377_def14a_v16 import _cohort

    conn = _Conn([("0000320193-26-000001",)])

    assert _cohort(cast(Any, conn), limit=25) == ["0000320193-26-000001"]
    query, params = conn.cursor.executed[0]
    assert "source = 'sec_def14a'" in query
    assert "ingest_status = 'parsed'" in query
    assert "parser_version IS DISTINCT FROM %s" in query
    assert params == (PARSER_VERSION_DEF14A, 25)


def test_reset_rechecks_the_exact_cohort_predicate_for_each_accession() -> None:
    from scripts.backfill_2377_def14a_v16 import _reset

    conn = _Conn([])

    _reset(cast(Any, conn), ["0000320193-26-000001"])

    query, params = conn.cursor.executed[0]
    assert "WHERE accession_number = %s" in query
    assert "source = 'sec_def14a'" in query
    assert "ingest_status = 'parsed'" in query
    assert "parser_version IS DISTINCT FROM %s" in query
    assert params == ("0000320193-26-000001", PARSER_VERSION_DEF14A)
