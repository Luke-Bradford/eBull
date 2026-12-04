"""In-process quote-tick fan-out bus (#274 Slice 3).

The eToro WebSocket subscriber writes every rate push to the
``quotes`` table (Slices 1+2). This module adds a parallel
*real-time* delivery channel: the same ``QuoteUpdate`` is also
``publish()``ed onto a ``QuoteBus``, and any number of asyncio
subscribers can ``subscribe()`` for the instrument IDs they care
about. The SSE endpoint in ``app.api.sse_quotes`` is the one
in-tree consumer; tests inject their own.

**Why in-process, not Redis:** the operator's eBull deploys as a
single uvicorn instance — there is no fan-out across workers in v1.
Redis pub/sub would solve the multi-worker case but adds an
infra dep and a 5-10ms hop per tick. Slice 4 adds a
Postgres-advisory-lock arbitrator if/when multi-worker becomes
real; that's the point at which a cross-process bus is justified.

Backpressure: each subscriber gets a bounded ``asyncio.Queue``. A
slow consumer (e.g. a tab the operator left open in a sleeping
laptop) cannot block the publish hot-path — when the queue is full
we *drop* the tick and bump a per-subscriber counter. The next
delivered tick still has the latest bid/ask, so a temporarily-slow
consumer recovers gracefully.
"""

from __future__ import annotations

import asyncio
import json
import logging
import threading
import time
import uuid
from collections import Counter
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from typing import TYPE_CHECKING, Any, Final, cast

import psycopg
from psycopg import sql

from app.config import settings
from app.db.pg_settings import (
    API_ETORO_WS_LOCK_APPLICATION_NAME,
    API_QUOTE_LISTENER_APPLICATION_NAME,
    API_QUOTE_NOTIFIER_APPLICATION_NAME,
)

if TYPE_CHECKING:
    from app.services.etoro_websocket import QuoteUpdate

logger = logging.getLogger(__name__)


# Per-subscriber queue size. Each tick is small (<200 bytes when
# serialized), so 100 covers any realistic burst without holding
# meaningful memory. A subscriber consistently lagging by >100 ticks
# is broken — drop policy is the right answer, not unbounded growth.
_QUEUE_MAXSIZE = 100

# A PostgreSQL identifier, not user input. Keeping the channel and lock key in
# one module gives every API worker the same cross-process contract.
QUOTE_NOTIFY_CHANNEL: Final[str] = "ebull_quote_tick"
ETORO_WS_SUBSCRIBER_LOCK_KEY: Final[int] = 0x6562_756C_6C5F_5753  # 'ebull_WS'
_LISTEN_TIMEOUT_S: Final[float] = 1.0
_WS_LOCK_RETRY_S: Final[float] = 5.0
# Remote subscriptions are held in memory by the WS-holder. A worker killed
# without its SSE generators unwinding cannot send unsubscribe messages, so
# remove its visibility refs after a bounded silence rather than pinning eToro
# topics forever. Every living non-holder replays its refs when a holder starts.
_REMOTE_TOPIC_REF_TTL_S: Final[float] = 60.0
_REMOTE_TOPIC_REF_EXPIRY_POLL_S: Final[float] = 5.0


def _open_quote_listener_connection() -> psycopg.Connection[Any]:
    """Open the dedicated autocommit connection used by the LISTEN loop."""
    return psycopg.connect(
        settings.database_url,
        autocommit=True,
        application_name=API_QUOTE_LISTENER_APPLICATION_NAME,
    )


def _open_ws_lock_connection() -> psycopg.Connection[Any]:
    """Open the dedicated autocommit session that retains the WS lock."""
    return psycopg.connect(
        settings.database_url,
        autocommit=True,
        application_name=API_ETORO_WS_LOCK_APPLICATION_NAME,
    )


def _open_quote_notifier_connection() -> psycopg.Connection[Any]:
    """Open the dedicated autocommit session used for quote notifications."""
    return psycopg.connect(
        settings.database_url,
        autocommit=True,
        application_name=API_QUOTE_NOTIFIER_APPLICATION_NAME,
    )


class WsSubscriberLock:
    """Session-scoped singleton fence for the eToro WS subscriber.

    The winning worker retains its connection for its whole lifespan. PostgreSQL
    releases the lock when that session dies, so another worker can take over
    after its next startup/retry without an explicit failover coordinator.
    """

    def __init__(self, *, connection_factory: Any = _open_ws_lock_connection) -> None:
        self._connection_factory = connection_factory
        self._conn: Any | None = None

    def try_acquire(self) -> bool:
        conn = self._connection_factory()
        try:
            row = conn.execute("SELECT pg_try_advisory_lock(%s)", (ETORO_WS_SUBSCRIBER_LOCK_KEY,)).fetchone()
            acquired = bool(row[0]) if row else False
        except Exception:
            conn.close()
            raise
        if acquired:
            self._conn = conn
            return True
        conn.close()
        return False

    def close(self) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None

    async def wait_for_acquire(self, stop_event: asyncio.Event, *, retry_delay_s: float = _WS_LOCK_RETRY_S) -> bool:
        """Retry until this worker owns the lock or shutdown begins."""
        while not stop_event.is_set():
            if await asyncio.to_thread(self.try_acquire):
                return True
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=retry_delay_s)
            except TimeoutError:
                continue
        return False


class QuoteDistribution:
    """Bridge quote ticks between API workers through PostgreSQL NOTIFY.

    The WS-holder calls :meth:`publish` after its local bus publish. Every API
    worker runs :meth:`start_listener`, which re-publishes remote ticks onto its
    own loop-affine :class:`QuoteBus`. NOTIFY is best-effort real-time delivery;
    reconnecting SSE clients still bootstrap from the durable ``quotes`` table.
    """

    def __init__(
        self,
        bus: QuoteBus,
        *,
        connection_factory: Any = _open_quote_listener_connection,
        notifier_connection_factory: Any = _open_quote_notifier_connection,
    ) -> None:
        self._bus = bus
        self._connection_factory = connection_factory
        self._notifier_connection_factory = notifier_connection_factory
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._origin_id = str(uuid.uuid4())
        self._add_instruments: Callable[[list[int]], Awaitable[None]] | None = None
        self._remove_instruments: Callable[[list[int]], Awaitable[None]] | None = None
        self._local_topic_refs: dict[int, int] = {}
        self._remote_topic_refs: dict[str, dict[int, int]] = {}
        self._remote_topic_last_seen: dict[str, float] = {}
        self._expired_remote_origins: dict[str, float] = {}
        self._remote_subscription_lock = asyncio.Lock()
        self._subscription_tasks: set[asyncio.Task[None]] = set()
        self._expiry_task: asyncio.Task[None] | None = None
        self._notifier_conn: Any | None = None
        self._notifier_lock = threading.Lock()

    @property
    def channel(self) -> str:
        return QUOTE_NOTIFY_CHANNEL

    def encode(self, update: QuoteUpdate) -> str:
        return json.dumps(
            {
                "kind": "quote",
                "origin": self._origin_id,
                "instrument_id": update.instrument_id,
                "bid": str(update.bid),
                "ask": str(update.ask),
                "last": str(update.last) if update.last is not None else None,
                "quoted_at": update.quoted_at.isoformat(),
            },
            separators=(",", ":"),
        )

    def encode_subscription(self, operation: str, instrument_ids: list[int]) -> str:
        """Serialize a visibility subscription change for the WS holder."""
        return json.dumps(
            {
                "kind": "subscription",
                "origin": self._origin_id,
                "operation": operation,
                "instrument_ids": instrument_ids,
            },
            separators=(",", ":"),
        )

    @staticmethod
    def decode(payload: str) -> QuoteUpdate | None:
        from app.services.etoro_websocket import QuoteUpdate

        try:
            body = json.loads(payload)
            if not isinstance(body, dict):
                return None
            quoted_at = datetime.fromisoformat(str(body["quoted_at"]))
            if quoted_at.tzinfo is None:
                return None
            last_raw = body.get("last")
            return QuoteUpdate(
                instrument_id=int(body["instrument_id"]),
                bid=Decimal(str(body["bid"])),
                ask=Decimal(str(body["ask"])),
                last=Decimal(str(last_raw)) if last_raw is not None else None,
                quoted_at=quoted_at.astimezone(UTC),
            )
        except AttributeError, TypeError, ValueError, KeyError, InvalidOperation, json.JSONDecodeError:
            logger.warning("quote distribution ignored malformed notification")
            return None

    def publish(self, update: QuoteUpdate) -> None:
        """Send one tick to other workers. This method may block on I/O."""
        self._publish_payload(self.encode(update))

    def _publish_payload(self, payload: str) -> None:
        with self._notifier_lock:
            conn = self._notifier_conn
            if conn is None:
                conn = self._notifier_connection_factory()
                self._notifier_conn = conn
            try:
                conn.execute("SELECT pg_notify(%s, %s)", (self.channel, payload))
            except Exception:
                conn.close()
                self._notifier_conn = None
                raise

    async def add_instruments(self, instrument_ids: list[int]) -> None:
        """Forward an SSE stream's subscription to the remote WS holder."""
        for instrument_id in instrument_ids:
            self._local_topic_refs[instrument_id] = self._local_topic_refs.get(instrument_id, 0) + 1
        await asyncio.to_thread(self._publish_payload, self.encode_subscription("subscribe", instrument_ids))

    async def remove_instruments(self, instrument_ids: list[int]) -> None:
        """Forward an SSE stream's unsubscription to the remote WS holder."""
        removable_ids: list[int] = []
        for instrument_id in instrument_ids:
            ref_count = self._local_topic_refs.get(instrument_id, 0)
            if ref_count <= 0:
                continue
            removable_ids.append(instrument_id)
            if ref_count == 1:
                del self._local_topic_refs[instrument_id]
            else:
                self._local_topic_refs[instrument_id] = ref_count - 1
        if removable_ids:
            await asyncio.to_thread(self._publish_payload, self.encode_subscription("unsubscribe", removable_ids))

    def publish_resync(self) -> None:
        """Ask every non-holder worker to replay its active SSE topics."""
        self._publish_payload(json.dumps({"kind": "resync", "origin": self._origin_id}, separators=(",", ":")))

    async def deliver_resync(self, payload: str) -> None:
        """Replay this worker's active topics after a new holder announces itself."""
        try:
            body = json.loads(payload)
            if not isinstance(body, dict) or body.get("kind") != "resync":
                return
            origin = body.get("origin")
            if not isinstance(origin, str) or origin == self._origin_id:
                return
        except TypeError, json.JSONDecodeError:
            return
        instrument_ids = [
            instrument_id for instrument_id, ref_count in self._local_topic_refs.items() for _ in range(ref_count)
        ]
        if instrument_ids:
            await asyncio.to_thread(self._publish_payload, self.encode_subscription("subscribe", instrument_ids))

    def set_subscription_handler(
        self,
        add_instruments: Callable[[list[int]], Awaitable[None]],
        remove_instruments: Callable[[list[int]], Awaitable[None]],
    ) -> None:
        """Install the local WS holder's visibility subscription callbacks."""
        self._add_instruments = add_instruments
        self._remove_instruments = remove_instruments

    def deliver(self, payload: str) -> bool:
        """Decode one remote notification and publish it on this worker's bus."""
        update = self.decode(payload)
        if update is None:
            return False
        self._bus.publish(update)
        return True

    async def deliver_subscription(self, payload: str) -> None:
        """Apply a remote SSE visibility change on the worker holding the WS."""
        try:
            body = json.loads(payload)
            if not isinstance(body, dict):
                raise TypeError("subscription notification must be an object")
            origin = body["origin"]
            if not isinstance(origin, str) or not origin:
                raise ValueError("subscription notification needs an origin")
            operation = body["operation"]
            instrument_ids = [int(value) for value in body["instrument_ids"]]
        except TypeError, ValueError, KeyError, json.JSONDecodeError:
            logger.warning("quote distribution ignored malformed subscription notification")
            return
        async with self._remote_subscription_lock:
            await self._deliver_remote_subscription(origin, operation, instrument_ids)

    async def _deliver_remote_subscription(self, origin: str, operation: str, instrument_ids: list[int]) -> None:
        """Apply one already-validated remote subscription while holding the lock."""
        try:
            await self._expire_remote_subscriptions()
        except Exception:
            logger.warning("quote distribution expiry failed before subscription delivery", exc_info=True)
        if origin in self._expired_remote_origins:
            if operation != "subscribe":
                return
        if operation == "keepalive":
            current_refs = dict(Counter(instrument_ids))
            previous_refs = self._remote_topic_refs.get(origin, {})
            additions = [
                instrument_id
                for instrument_id, ref_count in current_refs.items()
                for _ in range(ref_count - previous_refs.get(instrument_id, 0))
            ]
            removals = [
                instrument_id
                for instrument_id, ref_count in previous_refs.items()
                for _ in range(ref_count - current_refs.get(instrument_id, 0))
            ]
            origin_refs = previous_refs.copy()
            add_instruments = self._add_instruments
            remove_instruments = self._remove_instruments
            if additions:
                if add_instruments is None:
                    return
            if removals:
                if remove_instruments is None:
                    return
            self._remote_topic_last_seen[origin] = time.monotonic()
            if additions:
                confirmed_add_instruments = cast(Callable[[list[int]], Awaitable[None]], add_instruments)
                for instrument_id in additions:
                    await confirmed_add_instruments([instrument_id])
                    origin_refs[instrument_id] = origin_refs.get(instrument_id, 0) + 1
                    self._remote_topic_refs[origin] = origin_refs
            if removals:
                confirmed_remove_instruments = cast(Callable[[list[int]], Awaitable[None]], remove_instruments)
                for instrument_id in removals:
                    await confirmed_remove_instruments([instrument_id])
                    if origin_refs[instrument_id] == 1:
                        del origin_refs[instrument_id]
                    else:
                        origin_refs[instrument_id] -= 1
                    if origin_refs:
                        self._remote_topic_refs[origin] = origin_refs
                    else:
                        self._remote_topic_refs.pop(origin, None)
            if origin_refs:
                return
            self._remote_topic_last_seen.pop(origin, None)
        elif operation == "subscribe" and self._add_instruments is not None:
            for instrument_id in instrument_ids:
                await self._add_instruments([instrument_id])
                self._expired_remote_origins.pop(origin, None)
                origin_refs = self._remote_topic_refs.setdefault(origin, {})
                origin_refs[instrument_id] = origin_refs.get(instrument_id, 0) + 1
                self._remote_topic_last_seen[origin] = time.monotonic()
        elif operation == "unsubscribe" and self._remove_instruments is not None:
            origin_refs = self._remote_topic_refs.get(origin)
            if origin_refs is None:
                return
            removable_ids: list[int] = []
            for instrument_id in instrument_ids:
                ref_count = origin_refs.get(instrument_id, 0)
                if ref_count <= 0:
                    continue
                removable_ids.append(instrument_id)
                if ref_count == 1:
                    del origin_refs[instrument_id]
                else:
                    origin_refs[instrument_id] = ref_count - 1
            if not origin_refs:
                self._remote_topic_refs.pop(origin, None)
                self._remote_topic_last_seen.pop(origin, None)
            else:
                self._remote_topic_last_seen[origin] = time.monotonic()
            if removable_ids:
                await self._remove_instruments(removable_ids)

    async def expire_remote_subscriptions(self, *, now: float | None = None) -> None:
        """Release topic refs belonging to workers silent past the death grace period."""
        async with self._remote_subscription_lock:
            await self._expire_remote_subscriptions(now=now)

    async def _expire_remote_subscriptions(self, *, now: float | None = None) -> None:
        """Release stale refs while the remote-subscription lock is held."""
        if self._remove_instruments is None:
            return
        current_time = time.monotonic() if now is None else now
        self._expired_remote_origins = {
            origin: expired_at
            for origin, expired_at in self._expired_remote_origins.items()
            if current_time - expired_at <= 2 * _REMOTE_TOPIC_REF_TTL_S
        }
        expired_origins = [
            origin
            for origin, last_seen in self._remote_topic_last_seen.items()
            if current_time - last_seen >= _REMOTE_TOPIC_REF_TTL_S
        ]
        for origin in expired_origins:
            origin_refs = self._remote_topic_refs.get(origin, {})
            for instrument_id, ref_count in tuple(origin_refs.items()):
                for _ in range(ref_count):
                    await self._remove_instruments([instrument_id])
                    if origin_refs[instrument_id] == 1:
                        del origin_refs[instrument_id]
                    else:
                        origin_refs[instrument_id] -= 1
            if not origin_refs:
                self._remote_topic_refs.pop(origin, None)
                self._remote_topic_last_seen.pop(origin, None)
                self._expired_remote_origins[origin] = current_time

    async def _announce_active_topics(self) -> None:
        """Keep the holder's ref for this live worker distinct from a dead worker's."""
        instrument_ids = [
            instrument_id for instrument_id, ref_count in self._local_topic_refs.items() for _ in range(ref_count)
        ]
        await asyncio.to_thread(self._publish_payload, self.encode_subscription("keepalive", instrument_ids))

    def _schedule_subscription_delivery(self, payload: str) -> None:
        self._track_delivery_task(asyncio.create_task(self.deliver_subscription(payload)))

    def _schedule_resync_delivery(self, payload: str) -> None:
        self._track_delivery_task(asyncio.create_task(self.deliver_resync(payload)))

    def _track_delivery_task(self, task: asyncio.Task[None]) -> None:
        self._subscription_tasks.add(task)
        task.add_done_callback(self._log_subscription_task_result)

    def _log_subscription_task_result(self, task: asyncio.Task[None]) -> None:
        self._subscription_tasks.discard(task)
        if task.cancelled():
            return
        try:
            task.result()
        except Exception as exc:
            logger.error("quote distribution subscription delivery failed", exc_info=exc)

    def start_listener(self) -> None:
        """Start this worker's dedicated LISTEN thread from its event loop."""
        if self._thread is not None:
            return
        self._loop = asyncio.get_running_loop()
        self._expiry_task = asyncio.create_task(self._expire_remote_topics())
        self._thread = threading.Thread(target=self._listen, name="api-quote-distribution", daemon=True)
        self._thread.start()

    def stop_listener(self) -> None:
        self._stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=_LISTEN_TIMEOUT_S + 1.0)
        if self._expiry_task is not None:
            self._expiry_task.cancel()
            self._expiry_task = None
        for task in tuple(self._subscription_tasks):
            task.cancel()
        with self._notifier_lock:
            if self._notifier_conn is not None:
                self._notifier_conn.close()
                self._notifier_conn = None

    def _listen(self) -> None:
        while not self._stop_event.is_set():
            try:
                conn = self._connection_factory()
                try:
                    conn.execute(sql.SQL("LISTEN {}").format(sql.Identifier(self.channel)))
                    while not self._stop_event.is_set():
                        for notify in conn.notifies(timeout=_LISTEN_TIMEOUT_S, stop_after=64):
                            try:
                                body = json.loads(notify.payload)
                                if not isinstance(body, dict):
                                    continue
                                origin = body.get("origin")
                                kind = body.get("kind")
                            except TypeError, json.JSONDecodeError:
                                continue
                            if origin == self._origin_id or self._loop is None:
                                continue
                            if kind == "quote":
                                self._loop.call_soon_threadsafe(self.deliver, notify.payload)
                            elif kind == "subscription":
                                self._loop.call_soon_threadsafe(self._schedule_subscription_delivery, notify.payload)
                            elif kind == "resync":
                                self._loop.call_soon_threadsafe(self._schedule_resync_delivery, notify.payload)
                finally:
                    conn.close()
            except Exception:
                logger.exception("quote distribution listener failed; reconnecting")
                self._stop_event.wait(_LISTEN_TIMEOUT_S)

    async def _expire_remote_topics(self) -> None:
        while not self._stop_event.is_set():
            try:
                await asyncio.sleep(_REMOTE_TOPIC_REF_EXPIRY_POLL_S)
                await self._announce_active_topics()
                await self.expire_remote_subscriptions()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("quote distribution topic expiry failed; retrying")


@dataclass(eq=False)
class _Subscriber:
    """Internal handle the bus tracks per active subscription.

    ``eq=False`` keeps identity-based hashing (the dataclass default
    sets ``__hash__`` to ``None`` when ``eq=True``, which is the
    dataclass default — that breaks ``set.add``). Each subscriber is
    a unique session, so identity is exactly the equality we want.
    """

    instrument_ids: frozenset[int]
    queue: asyncio.Queue[QuoteUpdate]
    drops: int = field(default=0)


class QuoteBus:
    """Fan-out bus: ``publish(update)`` → every matching subscriber.

    Loop-affinity: bus must be created and driven from a single
    asyncio event loop. ``publish`` is sync but **must** be called
    from the loop thread — ``asyncio.Queue.put_nowait`` is only
    safe in-loop because the queue's internal scheduler primitives
    (Future creation for waiters, callback chaining) are
    loop-bound. The WS subscriber publishes from its async
    ``_listen`` coroutine for exactly this reason; the DB upsert
    that goes to ``asyncio.to_thread`` does *not* touch the bus.
    """

    def __init__(self) -> None:
        self._subscribers: set[_Subscriber] = set()

    @asynccontextmanager
    async def subscribe(self, instrument_ids: frozenset[int]) -> AsyncIterator[asyncio.Queue[QuoteUpdate]]:
        """Async context manager: yields a queue that receives ticks
        for the requested instrument IDs.

        On exit, the subscriber is removed from the fan-out set. The
        SSE endpoint wraps this in its event-stream generator so a
        client disconnect tears down the subscription cleanly.

        Empty ``instrument_ids`` is allowed but useless — the queue
        will simply never receive anything; callers should filter
        empties out themselves.
        """
        sub = _Subscriber(
            instrument_ids=instrument_ids,
            queue=asyncio.Queue(maxsize=_QUEUE_MAXSIZE),
        )
        # Add/remove are sync because publish() is sync and must not
        # await — both share single-threaded loop invariants. ``set``
        # mutation in CPython is atomic per the GIL but we still
        # snapshot to a tuple in publish() so subscribe/unsubscribe
        # mid-fan-out cannot raise ``RuntimeError: set changed size
        # during iteration``.
        self._subscribers.add(sub)
        try:
            yield sub.queue
        finally:
            self._subscribers.discard(sub)
            if sub.drops > 0:
                logger.info(
                    "QuoteBus subscriber removed: dropped %d ticks during session",
                    sub.drops,
                )

    def publish(self, update: QuoteUpdate) -> None:
        """Fan out one tick. **Must be called from the event loop
        thread** — see the class docstring on loop-affinity.

        Slow-consumer policy: if a subscriber's queue is full,
        increment its drop counter and continue — never block the
        publisher. The dropped tick is gone (we don't replay the
        latest), but every subscriber that was reading at normal
        cadence still saw the most recent bid/ask.
        """
        # Snapshot to a tuple so subscribe/unsubscribe cannot mutate
        # the iteration target. Both sides run on the same loop so
        # this races nothing in practice; the snapshot is belt-and-
        # braces for any future change that adds re-entrancy.
        for sub in tuple(self._subscribers):
            if update.instrument_id not in sub.instrument_ids:
                continue
            try:
                sub.queue.put_nowait(update)
            except asyncio.QueueFull:
                sub.drops += 1
                # Don't log every drop — under sustained backpressure
                # we'd flood logs. The session-end log records the
                # total.
