"""Unit tests for cross-worker quote distribution."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from unittest.mock import AsyncMock, MagicMock

from app.services.etoro_websocket import QuoteUpdate
from app.services.quote_stream import (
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


class TestQuoteDistribution:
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

        add_instruments.assert_awaited_once_with([123, 456])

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
            distribution.channel,
            distribution.encode(_update()),
        )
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
