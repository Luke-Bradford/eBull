"""The jobs worker's memory ceiling (#3979).

The worker reached 59 GB over three weeks, almost all of it compressed or
swapped. RSS leaves those pages out, so the reading must be the footprint
``top`` reports, and a worker over its ceiling must stop itself.
"""

from __future__ import annotations

import logging
import sys
import threading

import pytest

from app.jobs import memory_watch
from app.jobs.memory_watch import MemoryWatch, process_memory_bytes

_MB = 1024 * 1024


@pytest.mark.skipif(sys.platform not in ("darwin", "linux"), reason="footprint is read on macOS and Linux only")
def test_the_reading_follows_an_allocation() -> None:
    before = process_memory_bytes()
    assert before is not None and before > 0
    # Written, not zeroed: Linux maps a large zeroed block lazily, so RSS would not move.
    block = bytearray(b"\x01") * (200 * _MB)
    after = process_memory_bytes()
    assert after is not None
    assert after - before >= 180 * _MB, f"200 MB allocation moved the reading by {(after - before) // _MB} MB"
    del block


def _watch(ceiling_mb: int, readings: list[int | None], stop: threading.Event) -> MemoryWatch:
    values = iter(readings)
    return MemoryWatch(ceiling_mb * _MB, stop, reader=lambda: next(values))


def test_under_the_ceiling_the_worker_keeps_running() -> None:
    stop = threading.Event()
    watch = _watch(2048, [1500 * _MB], stop)
    assert watch.tick() == 1500
    assert not stop.is_set()
    assert not watch.tripped


def test_over_the_ceiling_the_worker_stops_itself(caplog: pytest.LogCaptureFixture) -> None:
    stop = threading.Event()
    watch = _watch(2048, [2049 * _MB], stop)
    with caplog.at_level(logging.WARNING, logger=memory_watch.__name__):
        watch.tick()
    assert stop.is_set()
    assert watch.tripped
    assert any("ceiling" in r.message and "threads" in r.message for r in caplog.records)


def test_a_zero_ceiling_turns_the_backstop_off() -> None:
    stop = threading.Event()
    watch = _watch(0, [60_000 * _MB], stop)
    assert watch.tick() == 60_000
    assert not stop.is_set()


def test_an_unreadable_footprint_never_stops_the_worker() -> None:
    stop = threading.Event()
    watch = _watch(2048, [None], stop)
    assert watch.tick() is None
    assert not stop.is_set()


def test_the_diagnostic_names_what_the_heap_holds() -> None:
    hoard = [_Hoarded() for _ in range(300_000)]
    text = memory_watch.memory_diagnostic(123 * _MB)
    assert "123 MB" in text
    assert "_Hoarded=" in text
    del hoard


class _Hoarded:
    pass


def _refuse_census() -> list[object]:
    raise AssertionError("gc.get_objects() ran on the supervision tick")


def test_the_trip_logs_without_walking_the_heap(monkeypatch: pytest.MonkeyPatch) -> None:
    # Walking a heap of tens of GB on the tick would stall the heartbeat.
    monkeypatch.setattr(memory_watch.gc, "get_objects", _refuse_census)
    stop = threading.Event()
    watch = _watch(2048, [60_000 * _MB], stop)
    watch.tick()
    assert watch.tripped and stop.is_set()


def test_the_hourly_diagnostic_skips_the_census_on_a_large_heap(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(memory_watch.gc, "get_objects", _refuse_census)
    stop = threading.Event()
    clock = iter([0.0, memory_watch.DIAGNOSTIC_PERIOD_S, memory_watch.DIAGNOSTIC_PERIOD_S])
    watch = MemoryWatch(0, stop, reader=lambda: 60_000 * _MB, clock=lambda: next(clock))
    assert watch.tick() == 60_000
    assert not stop.is_set()


def test_a_stop_already_asked_for_is_not_a_ceiling_trip() -> None:
    stop = threading.Event()
    stop.set()
    watch = _watch(2048, [2049 * _MB], stop)
    watch.tick()
    assert not watch.tripped
