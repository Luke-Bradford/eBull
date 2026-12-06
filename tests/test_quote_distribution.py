"""Unit tests for cross-worker quote distribution."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime
from decimal import Decimal
from unittest.mock import AsyncMock, MagicMock, call, patch

import pytest

from app.services.etoro_websocket import QuoteUpdate
from app.services.quote_stream import (
    _REMOTE_TOPIC_REF_TTL_S,
    ETORO_WS_SUBSCRIBER_LOCK_KEY,
    QuoteBus,
    QuoteDistribution,
    WsSubscriberLock,
)


def _update() -> QuoteUpdate:
    return QuoteUpdate(
        instrument_id=123,
        bid=Decimal("101.20"),
        ask=Decimal("101.40"),
        last=Decimal("101.30"),
        quoted_at=datetime(2026, 12, 3, 10, 0, tzinfo=UTC),
    )


def _expired_at(last_seen: float) -> float:
    """A time safely past the TTL; `last_seen + TTL` can round to just under TTL when subtracted back."""
    return last_seen + _REMOTE_TOPIC_REF_TTL_S + 1.0


class TestQuoteDistribution:
    async def test_expiry_does_not_depend_on_float_rounding_of_last_seen(self) -> None:
        distribution = QuoteDistribution(QuoteBus(), connection_factory=MagicMock())
        remove_instruments = AsyncMock()
        distribution.set_subscription_handler(AsyncMock(), remove_instruments)
        payload = json.dumps(
            {"kind": "subscription", "origin": "dead-worker", "operation": "subscribe", "instrument_ids": [123]}
        )
        # With this monotonic value, (t + TTL) - t < TTL in floating point.
        hostile = next(
            t for t in (float(n) + 0.1 for n in range(10_000, 100_000)) if (t + _REMOTE_TOPIC_REF_TTL_S) - t < 60.0
        )

        with patch("app.services.quote_stream.time.monotonic", return_value=hostile):
            await distribution.deliver_subscription(payload)
        await distribution.expire_remote_subscriptions(now=_expired_at(hostile))

        remove_instruments.assert_awaited_once_with([123])

    def test_round_trips_a_tick_without_losing_decimal_precision(self) -> None:
        distribution = QuoteDistribution(QuoteBus(), connection_factory=MagicMock())

        assert distribution.decode(distribution.encode(_update())) == _update()

    def test_malformed_notification_is_ignored(self) -> None:
        distribution = QuoteDistribution(QuoteBus(), connection_factory=MagicMock())

        assert distribution.decode("not-json") is None
        assert distribution.decode('{"instrument_id":"bad"}') is None

    async def test_remote_notification_is_fanned_out_to_the_local_bus(self) -> None:
        bus = QuoteBus()
        distribution = QuoteDistribution(bus, connection_factory=MagicMock())

        async with bus.subscribe(frozenset({123})) as queue:
            assert distribution.deliver(distribution.encode(_update())) is True
            assert queue.get_nowait() == _update()

    async def test_remote_subscription_is_forwarded_to_the_ws_holder(self) -> None:
        distribution = QuoteDistribution(QuoteBus(), connection_factory=MagicMock())
        add_instruments = AsyncMock()
        distribution.set_subscription_handler(add_instruments, AsyncMock())

        await distribution.deliver_subscription(distribution.encode_subscription("subscribe", [123, 456]))

        assert add_instruments.await_args_list == [call([123]), call([456])]

    async def test_duplicate_remote_unsubscribe_does_not_release_another_workers_topic(self) -> None:
        """One remote worker cannot remove a topic still owned by another."""
        distribution = QuoteDistribution(QuoteBus(), connection_factory=MagicMock())
        add_instruments = AsyncMock()
        remove_instruments = AsyncMock()
        distribution.set_subscription_handler(add_instruments, remove_instruments)

        worker_a = {"kind": "subscription", "origin": "worker-a", "operation": "subscribe", "instrument_ids": [123]}
        worker_b = {"kind": "subscription", "origin": "worker-b", "operation": "subscribe", "instrument_ids": [123]}
        worker_a_unsubscribe = {
            "kind": "subscription",
            "origin": "worker-a",
            "operation": "unsubscribe",
            "instrument_ids": [123],
        }

        await distribution.deliver_subscription(json.dumps(worker_a))
        await distribution.deliver_subscription(json.dumps(worker_b))
        await distribution.deliver_subscription(json.dumps(worker_a_unsubscribe))
        await distribution.deliver_subscription(json.dumps(worker_a_unsubscribe))

        assert add_instruments.await_count == 2
        remove_instruments.assert_awaited_once_with([123])
        assert distribution._remote_topic_refs == {"worker-b": {123: 1}}

    async def test_ignored_subscription_does_not_allocate_remote_origin_refs(self) -> None:
        distribution = QuoteDistribution(QuoteBus(), connection_factory=MagicMock())
        payload = json.dumps(
            {"kind": "subscription", "origin": "worker-a", "operation": "subscribe", "instrument_ids": [123]}
        )

        await distribution.deliver_subscription(payload)

        assert distribution._remote_topic_refs == {}

    async def test_expired_remote_worker_topics_are_unsubscribed(self) -> None:
        distribution = QuoteDistribution(QuoteBus(), connection_factory=MagicMock())
        add_instruments = AsyncMock()
        remove_instruments = AsyncMock()
        distribution.set_subscription_handler(add_instruments, remove_instruments)
        payload = json.dumps(
            {"kind": "subscription", "origin": "dead-worker", "operation": "subscribe", "instrument_ids": [123]}
        )

        await distribution.deliver_subscription(payload)
        last_seen = distribution._remote_topic_last_seen["dead-worker"]
        await distribution.expire_remote_subscriptions(now=_expired_at(last_seen))

        remove_instruments.assert_awaited_once_with([123])
        assert distribution._remote_topic_refs == {}
        assert distribution._remote_topic_last_seen == {}

    async def test_keepalive_preserves_a_live_remote_workers_topics(self) -> None:
        distribution = QuoteDistribution(QuoteBus(), connection_factory=MagicMock())
        remove_instruments = AsyncMock()
        distribution.set_subscription_handler(AsyncMock(), remove_instruments)
        subscribe = json.dumps(
            {"kind": "subscription", "origin": "live-worker", "operation": "subscribe", "instrument_ids": [123]}
        )
        keepalive = json.dumps(
            {"kind": "subscription", "origin": "live-worker", "operation": "keepalive", "instrument_ids": [123]}
        )

        with patch("app.services.quote_stream.time.monotonic", return_value=0.0):
            await distribution.deliver_subscription(subscribe)
        with patch("app.services.quote_stream.time.monotonic", return_value=_REMOTE_TOPIC_REF_TTL_S - 1):
            await distribution.deliver_subscription(keepalive)
        await distribution.expire_remote_subscriptions(now=_REMOTE_TOPIC_REF_TTL_S)

        remove_instruments.assert_not_awaited()
        assert distribution._remote_topic_refs == {"live-worker": {123: 1}}

    async def test_unknown_worker_keepalive_replays_its_full_active_topics_after_failover(self) -> None:
        distribution = QuoteDistribution(QuoteBus(), connection_factory=MagicMock())
        add_instruments = AsyncMock()
        distribution.set_subscription_handler(add_instruments, AsyncMock())
        keepalive = json.dumps(
            {"kind": "subscription", "origin": "surviving-worker", "operation": "keepalive", "instrument_ids": [123]}
        )

        await distribution.deliver_subscription(keepalive)

        add_instruments.assert_awaited_once_with([123])
        assert distribution._remote_topic_refs == {"surviving-worker": {123: 1}}

    async def test_keepalive_reconciles_to_the_origin_current_topics(self) -> None:
        distribution = QuoteDistribution(QuoteBus(), connection_factory=MagicMock())
        add_instruments = AsyncMock()
        remove_instruments = AsyncMock()
        distribution.set_subscription_handler(add_instruments, remove_instruments)
        await distribution.deliver_subscription(
            json.dumps(
                {"kind": "subscription", "origin": "worker-a", "operation": "subscribe", "instrument_ids": [123]}
            )
        )
        add_instruments.reset_mock()

        await distribution.deliver_subscription(
            json.dumps(
                {"kind": "subscription", "origin": "worker-a", "operation": "keepalive", "instrument_ids": [456]}
            )
        )

        add_instruments.assert_awaited_once_with([456])
        remove_instruments.assert_awaited_once_with([123])
        assert distribution._remote_topic_refs == {"worker-a": {456: 1}}

    async def test_empty_keepalive_releases_an_origin_stale_topic(self) -> None:
        distribution = QuoteDistribution(QuoteBus(), connection_factory=MagicMock())
        add_instruments = AsyncMock()
        remove_instruments = AsyncMock()
        distribution.set_subscription_handler(add_instruments, remove_instruments)
        await distribution.deliver_subscription(
            json.dumps(
                {"kind": "subscription", "origin": "worker-a", "operation": "subscribe", "instrument_ids": [123]}
            )
        )
        remove_instruments.reset_mock()

        await distribution.deliver_subscription(
            json.dumps({"kind": "subscription", "origin": "worker-a", "operation": "keepalive", "instrument_ids": []})
        )

        remove_instruments.assert_awaited_once_with([123])
        assert distribution._remote_topic_refs == {}

    async def test_keepalive_preserves_upstream_refs_after_a_partial_reconciliation_failure(self) -> None:
        distribution = QuoteDistribution(QuoteBus(), connection_factory=MagicMock())
        add_instruments = AsyncMock()
        remove_instruments = AsyncMock(side_effect=RuntimeError("WS unavailable"))
        distribution.set_subscription_handler(add_instruments, remove_instruments)
        await distribution.deliver_subscription(
            json.dumps(
                {"kind": "subscription", "origin": "worker-a", "operation": "subscribe", "instrument_ids": [123]}
            )
        )
        add_instruments.reset_mock()

        with pytest.raises(RuntimeError, match="WS unavailable"):
            await distribution.deliver_subscription(
                json.dumps(
                    {"kind": "subscription", "origin": "worker-a", "operation": "keepalive", "instrument_ids": [456]}
                )
            )

        add_instruments.assert_awaited_once_with([456])
        remove_instruments.assert_awaited_once_with([123])
        assert distribution._remote_topic_refs == {"worker-a": {123: 1, 456: 1}}

    async def test_keepalive_without_a_handler_does_not_refresh_liveness(self) -> None:
        distribution = QuoteDistribution(QuoteBus(), connection_factory=MagicMock())
        distribution._remote_topic_refs = {"worker-a": {123: 1}}
        distribution._remote_topic_last_seen = {"worker-a": 200.0}
        distribution._remove_instruments = AsyncMock()
        keepalive = json.dumps(
            {"kind": "subscription", "origin": "worker-a", "operation": "keepalive", "instrument_ids": [123, 456]}
        )

        with patch("app.services.quote_stream.time.monotonic", return_value=201.0):
            await distribution.deliver_subscription(keepalive)

        assert distribution._remote_topic_last_seen == {"worker-a": 200.0}

    async def test_subscribe_retains_only_topics_added_before_a_partial_failure(self) -> None:
        distribution = QuoteDistribution(QuoteBus(), connection_factory=MagicMock())
        add_instruments = AsyncMock(side_effect=[None, RuntimeError("WS unavailable")])
        distribution.set_subscription_handler(add_instruments, AsyncMock())

        with pytest.raises(RuntimeError, match="WS unavailable"):
            await distribution.deliver_subscription(
                json.dumps(
                    {
                        "kind": "subscription",
                        "origin": "worker-a",
                        "operation": "subscribe",
                        "instrument_ids": [123, 456],
                    }
                )
            )

        assert add_instruments.await_args_list == [call([123]), call([456])]
        assert distribution._remote_topic_refs == {"worker-a": {123: 1}}

    async def test_expiry_failure_for_another_origin_does_not_abort_a_subscription(self) -> None:
        distribution = QuoteDistribution(QuoteBus(), connection_factory=MagicMock())
        add_instruments = AsyncMock()
        remove_instruments = AsyncMock(side_effect=RuntimeError("WS unavailable"))
        distribution.set_subscription_handler(add_instruments, remove_instruments)
        distribution._remote_topic_refs = {"dead-worker": {123: 1}}
        distribution._remote_topic_last_seen = {"dead-worker": 0.0}

        await distribution.deliver_subscription(
            json.dumps(
                {"kind": "subscription", "origin": "worker-a", "operation": "subscribe", "instrument_ids": [456]}
            )
        )

        add_instruments.assert_awaited_once_with([456])
        assert distribution._remote_topic_refs["worker-a"] == {456: 1}

    async def test_concurrent_origin_deliveries_leave_refs_matching_upstream(self) -> None:
        distribution = QuoteDistribution(QuoteBus(), connection_factory=MagicMock())
        upstream_refs: dict[int, int] = {}
        keepalive_add_started = asyncio.Event()
        release_keepalive_add = asyncio.Event()

        async def add_instruments(instrument_ids: list[int]) -> None:
            if instrument_ids == [456]:
                keepalive_add_started.set()
                await release_keepalive_add.wait()
            for instrument_id in instrument_ids:
                upstream_refs[instrument_id] = upstream_refs.get(instrument_id, 0) + 1

        async def remove_instruments(instrument_ids: list[int]) -> None:
            for instrument_id in instrument_ids:
                upstream_refs[instrument_id] -= 1
                if upstream_refs[instrument_id] == 0:
                    del upstream_refs[instrument_id]

        distribution.set_subscription_handler(add_instruments, remove_instruments)
        await distribution.deliver_subscription(
            json.dumps(
                {"kind": "subscription", "origin": "worker-a", "operation": "subscribe", "instrument_ids": [123]}
            )
        )
        keepalive = asyncio.create_task(
            distribution.deliver_subscription(
                json.dumps(
                    {"kind": "subscription", "origin": "worker-a", "operation": "keepalive", "instrument_ids": [456]}
                )
            )
        )
        await keepalive_add_started.wait()
        subscribe = asyncio.create_task(
            distribution.deliver_subscription(
                json.dumps(
                    {"kind": "subscription", "origin": "worker-a", "operation": "subscribe", "instrument_ids": [789]}
                )
            )
        )
        await asyncio.sleep(0)
        release_keepalive_add.set()
        await asyncio.gather(keepalive, subscribe)

        assert distribution._remote_topic_refs == {"worker-a": {456: 1, 789: 1}}
        assert upstream_refs == {456: 1, 789: 1}

    async def test_keepalive_announces_the_workers_full_current_topic_set(self) -> None:
        distribution = QuoteDistribution(QuoteBus(), connection_factory=MagicMock())
        distribution._local_topic_refs = {123: 2, 456: 1}

        with patch("app.services.quote_stream.asyncio.to_thread", new_callable=AsyncMock) as publish:
            await distribution._announce_active_topics()

        assert publish.await_args is not None
        payload = publish.await_args.args[1]
        assert json.loads(payload)["instrument_ids"] == [123, 123, 456]

    async def test_keepalive_does_not_revive_an_expired_origin(self) -> None:
        distribution = QuoteDistribution(QuoteBus(), connection_factory=MagicMock())
        add_instruments = AsyncMock()
        remove_instruments = AsyncMock()
        distribution.set_subscription_handler(add_instruments, remove_instruments)
        await distribution.deliver_subscription(
            json.dumps(
                {"kind": "subscription", "origin": "dead-worker", "operation": "subscribe", "instrument_ids": [123]}
            )
        )
        last_seen = distribution._remote_topic_last_seen["dead-worker"]
        await distribution.expire_remote_subscriptions(now=_expired_at(last_seen))
        add_instruments.reset_mock()
        remove_instruments.reset_mock()

        await distribution.deliver_subscription(
            json.dumps(
                {"kind": "subscription", "origin": "dead-worker", "operation": "keepalive", "instrument_ids": [123]}
            )
        )

        add_instruments.assert_not_awaited()
        remove_instruments.assert_not_awaited()
        assert distribution._remote_topic_refs == {}

    async def test_subscribe_from_an_expired_origin_restores_its_topic(self) -> None:
        distribution = QuoteDistribution(QuoteBus(), connection_factory=MagicMock())
        add_instruments = AsyncMock()
        distribution.set_subscription_handler(add_instruments, AsyncMock())
        subscribe = json.dumps(
            {"kind": "subscription", "origin": "recovered-worker", "operation": "subscribe", "instrument_ids": [123]}
        )

        await distribution.deliver_subscription(subscribe)
        last_seen = distribution._remote_topic_last_seen["recovered-worker"]
        await distribution.expire_remote_subscriptions(now=_expired_at(last_seen))
        add_instruments.reset_mock()

        await distribution.deliver_subscription(subscribe)

        add_instruments.assert_awaited_once_with([123])
        assert distribution._remote_topic_refs == {"recovered-worker": {123: 1}}

    async def test_expiry_retains_refs_when_upstream_unsubscribe_fails(self) -> None:
        distribution = QuoteDistribution(QuoteBus(), connection_factory=MagicMock())
        remove_instruments = AsyncMock(side_effect=RuntimeError("WS unavailable"))
        distribution.set_subscription_handler(AsyncMock(), remove_instruments)
        subscribe = json.dumps(
            {"kind": "subscription", "origin": "worker-a", "operation": "subscribe", "instrument_ids": [123]}
        )

        await distribution.deliver_subscription(subscribe)
        last_seen = distribution._remote_topic_last_seen["worker-a"]
        with pytest.raises(RuntimeError, match="WS unavailable"):
            await distribution.expire_remote_subscriptions(now=_expired_at(last_seen))

        assert distribution._remote_topic_refs == {"worker-a": {123: 1}}

    async def test_expiry_retains_only_the_topic_that_failed_to_unsubscribe(self) -> None:
        distribution = QuoteDistribution(QuoteBus(), connection_factory=MagicMock())
        remove_instruments = AsyncMock(side_effect=[None, RuntimeError("WS unavailable")])
        distribution.set_subscription_handler(AsyncMock(), remove_instruments)
        await distribution.deliver_subscription(
            json.dumps(
                {"kind": "subscription", "origin": "worker-a", "operation": "subscribe", "instrument_ids": [123, 456]}
            )
        )
        last_seen = distribution._remote_topic_last_seen["worker-a"]

        with pytest.raises(RuntimeError, match="WS unavailable"):
            await distribution.expire_remote_subscriptions(now=_expired_at(last_seen))

        assert remove_instruments.await_args_list == [call([123]), call([456])]
        assert distribution._remote_topic_refs == {"worker-a": {456: 1}}

    async def test_expiry_loop_recovers_from_a_failed_cleanup(self, monkeypatch: pytest.MonkeyPatch) -> None:
        distribution = QuoteDistribution(QuoteBus(), connection_factory=MagicMock())
        announce_active_topics = AsyncMock(side_effect=RuntimeError("temporary notifier failure"))
        monkeypatch.setattr(distribution, "_announce_active_topics", announce_active_topics)

        sleeps = 0

        async def stop_after_retry(_delay: float) -> None:
            nonlocal sleeps
            sleeps += 1
            if sleeps == 2:
                distribution._stop_event.set()

        monkeypatch.setattr(asyncio, "sleep", stop_after_retry)

        await distribution._expire_remote_topics()

        assert announce_active_topics.await_count == 2

    async def test_resync_replays_a_remote_workers_active_topics_to_the_new_holder(self) -> None:
        notifier = MagicMock()
        remote_bus = QuoteBus()
        remote = QuoteDistribution(
            remote_bus,
            connection_factory=MagicMock(),
            notifier_connection_factory=MagicMock(return_value=notifier),
        )
        holder = QuoteDistribution(QuoteBus(), connection_factory=MagicMock())
        add_instruments = AsyncMock()
        holder.set_subscription_handler(add_instruments, AsyncMock())

        await remote.add_instruments([123])
        notifier.execute.reset_mock()

        await remote.deliver_resync(json.dumps({"kind": "resync", "origin": "new-holder"}))

        replay_payload = notifier.execute.call_args.args[1][1]
        await holder.deliver_subscription(replay_payload)
        add_instruments.assert_awaited_once_with([123])

        async with remote_bus.subscribe(frozenset({123})) as queue:
            assert remote.deliver(holder.encode(_update())) is True
            assert queue.get_nowait() == _update()

    def test_non_object_notification_is_ignored(self) -> None:
        distribution = QuoteDistribution(QuoteBus(), connection_factory=MagicMock())

        assert distribution.deliver("[]") is False

    async def test_subscription_delivery_task_is_retained_until_complete(self) -> None:
        distribution = QuoteDistribution(QuoteBus(), connection_factory=MagicMock())
        started = asyncio.Event()
        release = asyncio.Event()

        async def add_instruments(_: list[int]) -> None:
            started.set()
            await release.wait()

        distribution.set_subscription_handler(add_instruments, AsyncMock())
        distribution._schedule_subscription_delivery(distribution.encode_subscription("subscribe", [123]))

        await started.wait()
        assert len(distribution._subscription_tasks) == 1
        release.set()
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert not distribution._subscription_tasks

    def test_publish_notifies_postgres_with_the_serialized_tick(self) -> None:
        conn = MagicMock()
        distribution = QuoteDistribution(
            QuoteBus(),
            connection_factory=MagicMock(),
            notifier_connection_factory=MagicMock(return_value=conn),
        )

        distribution.publish(_update())

        conn.execute.assert_called_once_with(
            "SELECT pg_notify(%s, %s)",
            (distribution.channel, distribution.encode(_update())),
        )
        distribution.stop_listener()
        conn.close.assert_called_once()


class TestWsSubscriberLock:
    def test_only_the_holder_starts_and_releasing_allows_failover(self) -> None:
        holder_conn = MagicMock()
        contender_conn = MagicMock()
        failover_conn = MagicMock()
        holder_conn.execute.return_value.fetchone.return_value = (True,)
        contender_conn.execute.return_value.fetchone.return_value = (False,)
        failover_conn.execute.return_value.fetchone.return_value = (True,)
        factory = MagicMock(side_effect=[holder_conn, contender_conn, failover_conn])

        holder = WsSubscriberLock(connection_factory=factory)
        contender = WsSubscriberLock(connection_factory=factory)
        assert holder.try_acquire() is True
        assert contender.try_acquire() is False
        contender_conn.close.assert_called_once()

        # Closing the holder connection models process death: Postgres releases
        # session-scoped locks, and a worker retry can become the holder.
        holder.close()
        failover = WsSubscriberLock(connection_factory=factory)
        assert failover.try_acquire() is True

        assert holder_conn.execute.call_args.args == (
            "SELECT pg_try_advisory_lock(%s)",
            (ETORO_WS_SUBSCRIBER_LOCK_KEY,),
        )

    async def test_wait_for_acquire_retries_until_the_holder_dies(self) -> None:
        first_conn = MagicMock()
        second_conn = MagicMock()
        first_conn.execute.return_value.fetchone.return_value = (False,)
        second_conn.execute.return_value.fetchone.return_value = (True,)
        lock = WsSubscriberLock(connection_factory=MagicMock(side_effect=[first_conn, second_conn]))
        stop_event = asyncio.Event()

        assert await lock.wait_for_acquire(stop_event, retry_delay_s=0) is True
        first_conn.close.assert_called_once()
