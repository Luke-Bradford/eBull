"""The parsed-capture cache is bounded, least recently used out first (#3979).

The captures table is append-only and the jobs worker runs for weeks, so a
cache keyed by every capture ever parsed grows for the life of the process.
"""

from __future__ import annotations

import gzip
from collections import OrderedDict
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
    monkeypatch.setattr(calendar, "_PARSED", OrderedDict())


def test_the_cache_never_holds_more_than_its_cap(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(calendar, "_PARSED_MAX", 10)
    calendar.load_calendar_dividends(cast(Any, _Conn(list(range(1, 51)))), since=date(2026, 10, 1))
    assert set(calendar._PARSED) == set(range(41, 51))
    calendar.load_calendar_dividends(cast(Any, _Conn([1, 2])), since=date(2026, 11, 1))
    assert len(calendar._PARSED) == 10
    assert {1, 2} <= set(calendar._PARSED)


def test_reads_with_different_windows_do_not_evict_each_other() -> None:
    wide, narrow = _Conn(list(range(1, 21))), _Conn([19, 20])
    calendar.load_calendar_dividends(cast(Any, wide), since=date(2026, 10, 1))
    calendar.load_calendar_dividends(cast(Any, narrow), since=date(2026, 11, 1))
    assert set(calendar._PARSED) == set(range(1, 21))


def test_a_cached_capture_is_not_fetched_again() -> None:
    conn = _Conn([1, 2])
    calendar.load_calendar_dividends(cast(Any, conn), since=date(2026, 10, 1))
    first = calendar._PARSED[1]
    calendar.load_calendar_dividends(cast(Any, conn), since=date(2026, 10, 1))
    assert calendar._PARSED[1] is first
