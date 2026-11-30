"""Which code the worker exits with after a ceiling trip (#3979).

``dev_reload`` respawns a worker that exits with ``MEMORY_CEILING_EXIT_CODE``.
A worker that was also sent SIGTERM was asked to stop, so it must exit 0.
"""

from __future__ import annotations

import signal
import threading
from collections.abc import Iterator

import pytest

import app.jobs.__main__ as entry
from app.jobs.memory_watch import MEMORY_CEILING_EXIT_CODE


@pytest.fixture
def handlers() -> Iterator[threading.Event]:
    saved = {sig: signal.getsignal(sig) for sig in (signal.SIGTERM, signal.SIGINT)}
    stop = threading.Event()
    entry._STOP_SIGNALLED.clear()
    entry._install_signal_handlers(stop)
    yield stop
    entry._STOP_SIGNALLED.clear()
    for sig, handler in saved.items():
        signal.signal(sig, handler)


def test_a_ceiling_trip_alone_exits_for_a_restart(handlers: threading.Event) -> None:
    assert entry._serve_exit_code(memory_tripped=True) == MEMORY_CEILING_EXIT_CODE


def test_sigterm_with_a_ceiling_trip_exits_0(handlers: threading.Event) -> None:
    signal.raise_signal(signal.SIGTERM)
    assert handlers.is_set()
    assert entry._serve_exit_code(memory_tripped=True) == 0


def test_no_trip_exits_0(handlers: threading.Event) -> None:
    assert entry._serve_exit_code(memory_tripped=False) == 0


def test_installing_handlers_again_keeps_a_signal_already_received(handlers: threading.Event) -> None:
    signal.raise_signal(signal.SIGTERM)
    entry._install_signal_handlers(threading.Event())
    assert entry._serve_exit_code(memory_tripped=True) == 0
