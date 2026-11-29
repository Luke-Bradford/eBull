"""The parsed-capture cache holds only the captures the last read asked for (#3979).

The captures table is append-only and the jobs worker runs for weeks, so a
cache keyed by every capture ever parsed grows for the life of the process.
"""

from __future__ import annotations

import gzip
from datetime import UTC, date, datetime
from typing import Any, cast

import pytest

from app.services import etoro_dividend_calendar as calendar


class _Result:
    def __init__(self, rows: list[tuple[Any, ...]]) -> None:
        self._rows = rows

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self._rows


class _Conn:
    """Answers the three queries ``load_calendar_dividends`` makes."""

    def __init__(self, capture_ids: list[int]) -> None:
        self.capture_ids = capture_ids

    def execute(self, sql: str, params: tuple[Any, ...]) -> _Result:
        if "payload_gzip" in sql:
            return _Result([(cid, gzip.compress(b"<html></html>")) for cid in params[0]])
        if "etoro_dividend_calendar_captures" in sql:
            observed = datetime(2026, 11, 1, tzinfo=UTC)
            return _Result([(cid, observed, 0) for cid in self.capture_ids])
        return _Result([])


@pytest.fixture(autouse=True)
def _empty_cache(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(calendar, "_PARSED", {})


def test_captures_outside_the_last_read_leave_the_cache() -> None:
    calendar.load_calendar_dividends(cast(Any, _Conn(list(range(1, 51)))), since=date(2026, 10, 1))
    assert len(calendar._PARSED) == 50
    calendar.load_calendar_dividends(cast(Any, _Conn([49, 50, 51])), since=date(2026, 11, 1))
    assert set(calendar._PARSED) == {49, 50, 51}


def test_a_cached_capture_is_not_fetched_again() -> None:
    conn = _Conn([1, 2])
    calendar.load_calendar_dividends(cast(Any, conn), since=date(2026, 10, 1))
    first = calendar._PARSED[1]
    calendar.load_calendar_dividends(cast(Any, conn), since=date(2026, 10, 1))
    assert calendar._PARSED[1] is first
