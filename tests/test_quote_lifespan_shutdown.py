"""Lifespan cancellation cleanup for multi-worker quote distribution."""

from __future__ import annotations

import asyncio
from typing import cast

import pytest

from app.main import _stop_ws_distribution_resources
from app.services.etoro_websocket import EtoroWebSocketSubscriber
from app.services.quote_stream import QuoteDistribution, WsSubscriberLock


class _BlockingSubscriber:
    def __init__(self, events: list[str], started: asyncio.Event) -> None:
        self._events = events
        self._started = started

    async def stop(self) -> None:
        self._events.append("subscriber")
        self._started.set()
        await asyncio.Event().wait()


class _Distribution:
    def __init__(self, events: list[str]) -> None:
        self._events = events

    def stop_listener(self) -> None:
        self._events.append("listener")


class _Lock:
    def __init__(self, events: list[str]) -> None:
        self._events = events

    def close(self) -> None:
        self._events.append("lock")


async def test_cancellation_at_lifespan_yield_stops_ws_listener_then_lock() -> None:
    events: list[str] = []
    started = asyncio.Event()
    task = asyncio.create_task(
        _stop_ws_distribution_resources(
            cast(EtoroWebSocketSubscriber, _BlockingSubscriber(events, started)),
            cast(QuoteDistribution, _Distribution(events)),
            cast(WsSubscriberLock, _Lock(events)),
        )
    )

    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert events == ["subscriber", "listener", "lock"]
