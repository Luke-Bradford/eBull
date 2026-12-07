"""Bounded Companies House filing-history Streaming API consumer.

The streaming endpoint emits one JSON event per line.  Its opaque timepoint is
the only cursor: every successfully handled event advances the single global
watermark in the same transaction as its filing-event write.
"""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from typing import Any, Protocol

import httpx
import psycopg

from app.providers.implementations.companies_house import _normalise_filings
from app.services.companies_house_seed import reset_stream_cursor_after_gap
from app.services.filings import _upsert_filing
from app.services.watermarks import get_watermark, set_watermark

logger = logging.getLogger(__name__)

STREAM_URL = "https://stream.company-information.service.gov.uk/filing-history"
WATERMARK_SOURCE = "companies_house.filing-history-stream"
WATERMARK_KEY = "global"
PROVIDER = "companies_house"
IDENTIFIER_TYPE = "company_number"
MAX_CONSUME_SECONDS = 300.0
_RECONNECT_DELAY_SECONDS = 1.0
_MAX_RECONNECT_DELAY_SECONDS = 30.0
# A connection that delivered an event and stayed up this long was healthy, so
# its eventual drop starts the backoff over rather than extending an old streak.
_HEALTHY_CONNECTION_SECONDS = 60.0
_READ_TIMEOUT_SECONDS = 20.0
_RETRYABLE_STATUSES = frozenset({408, 425, 429})
_STALE_TIMEPOINT_STATUS = 416


class StreamEventError(Exception):
    """An event cannot be safely acknowledged with a newer timepoint."""


class StreamFatalError(Exception):
    """The stream rejected the request in a way a retry cannot fix (e.g. a 401)."""


@dataclass(frozen=True)
class StreamFilingEvent:
    company_number: str
    filing: dict[str, object]
    timepoint: str


@dataclass(frozen=True)
class StreamSummary:
    events_seen: int
    filings_upserted: int
    capped: bool


class StreamClient(Protocol):
    def iter_events(self, timepoint: str | None, deadline: float | None = None) -> Iterator[Mapping[str, object]]:
        """Yield events until the stream ends or ``deadline`` (a ``time.monotonic`` value) passes."""
        ...


class CompaniesHouseStreamClient:
    """HTTP line-stream adapter authenticated with the dedicated stream key."""

    def __init__(self, api_key: str) -> None:
        self._api_key = api_key

    def iter_events(self, timepoint: str | None, deadline: float | None = None) -> Iterator[Mapping[str, object]]:
        params = {"timepoint": timepoint} if timepoint else None
        # A single httpx read timeout is fixed at connect, so keep it short: an
        # idle stream then overshoots the deadline by at most _READ_TIMEOUT_SECONDS,
        # and a read timeout past the deadline closes cleanly instead of retrying.
        budget = _READ_TIMEOUT_SECONDS
        if deadline is not None:
            budget = max(1.0, min(budget, deadline - time.monotonic()))
        timeout = httpx.Timeout(connect=budget, read=budget, write=budget, pool=budget)
        with httpx.Client(auth=(self._api_key, ""), timeout=timeout) as client:
            try:
                with client.stream("GET", STREAM_URL, params=params) as response:
                    response.raise_for_status()
                    for line in response.iter_lines():
                        # Keepalive blank lines must not keep the connection past the deadline.
                        if deadline is not None and time.monotonic() >= deadline:
                            return
                        if not line.strip():
                            continue
                        try:
                            payload = json.loads(line)
                        except json.JSONDecodeError:
                            logger.warning("Companies House stream: skipping a non-JSON line")
                            continue
                        if not isinstance(payload, dict):
                            logger.warning("Companies House stream: skipping a non-object event")
                            continue
                        yield payload
            except httpx.TimeoutException:
                if deadline is not None and time.monotonic() >= deadline - 1.0:
                    return
                raise


def parse_stream_event(payload: Mapping[str, object]) -> StreamFilingEvent:
    """Validate the published filing-history stream envelope.

    Companies House places the filing payload in ``data`` and the resume
    cursor in ``event.timepoint``.  The company number is encoded in the
    resource URI, which keeps this parser independent of optional fields in
    individual filing payloads.
    """
    resource_uri = payload.get("resource_uri")
    event = payload.get("event")
    filing = payload.get("data")
    if not isinstance(resource_uri, str) or not isinstance(event, Mapping) or not isinstance(filing, dict):
        raise StreamEventError("Companies House filing-history event has an invalid envelope")
    uri_parts = resource_uri.strip("/").split("/")
    if len(uri_parts) < 4 or uri_parts[0] != "company" or uri_parts[2] != "filing-history":
        raise StreamEventError(f"unexpected Companies House filing-history resource URI: {resource_uri!r}")
    timepoint = event.get("timepoint")
    if timepoint is None or not str(timepoint):
        raise StreamEventError("Companies House filing-history event has no timepoint")
    if not all(isinstance(filing.get(field), str) and filing[field] for field in ("transaction_id", "date", "type")):
        raise StreamEventError("Companies House filing-history event has an incomplete filing")
    return StreamFilingEvent(company_number=uri_parts[1], filing=filing, timepoint=str(timepoint))


def _wait_to_reconnect(started: float, max_seconds: float, failures: int, timepoint: str | None) -> bool:
    """Back off before a reconnect; True when the time cap leaves no room for one."""
    delay = min(_RECONNECT_DELAY_SECONDS * 2 ** (failures - 1), _MAX_RECONNECT_DELAY_SECONDS)
    remaining = max_seconds - (time.monotonic() - started)
    if remaining <= delay:
        return True
    logger.warning("Companies House stream disconnected; reconnecting from timepoint %s in %.0fs", timepoint, delay)
    time.sleep(delay)
    return False


def consume_filing_stream(
    conn: psycopg.Connection[Any],
    client: StreamClient,
    *,
    max_seconds: float = MAX_CONSUME_SECONDS,
) -> StreamSummary:
    """Consume a bounded stream window and atomically acknowledge each event."""
    watermark = get_watermark(conn, WATERMARK_SOURCE, WATERMARK_KEY)
    timepoint = watermark.watermark if watermark else None
    started = time.monotonic()
    deadline = started + max_seconds
    events_seen = filings_upserted = events_rejected = 0
    capped = False
    failures = 0

    while True:
        connected_at = time.monotonic()
        delivered = False
        try:
            for payload in client.iter_events(timepoint, deadline):
                if time.monotonic() >= deadline:
                    capped = True
                    break
                try:
                    event = parse_stream_event(payload)
                except StreamEventError:
                    # Passed over without acknowledgement: only a later valid
                    # event moves the cursor, so a bad one never advances it
                    # and never blocks the stream.
                    events_rejected += 1
                    logger.warning("Companies House stream: skipping an invalid event", exc_info=True)
                    continue
                events_seen += 1
                with conn.transaction():
                    instrument_rows = conn.execute(
                        """
                        SELECT instrument_id::text
                        FROM external_identifiers
                        WHERE provider = %s
                          AND identifier_type = %s
                          AND identifier_value = %s
                          AND is_primary = TRUE
                        """,
                        (PROVIDER, IDENTIFIER_TYPE, event.company_number),
                    ).fetchall()
                    # _upsert_filing stores the raw filing payload in
                    # filing_events.raw_payload_json in this same transaction.
                    results = _normalise_filings(event.company_number, [event.filing], None, None, None)
                    for (instrument_id,) in instrument_rows:
                        for result in results:
                            if _upsert_filing(conn, instrument_id, PROVIDER, result):
                                filings_upserted += 1
                    # An event for a company outside our universe still advances this
                    # global cursor; otherwise that one event would replay forever.
                    # Such companies get their history from the REST backfill once seeded.
                    set_watermark(
                        conn,
                        source=WATERMARK_SOURCE,
                        key=WATERMARK_KEY,
                        watermark=event.timepoint,
                    )
                timepoint = event.timepoint
                delivered = True
            break
        except httpx.HTTPStatusError as exc:
            status = exc.response.status_code
            if status == _STALE_TIMEPOINT_STATUS and timepoint is not None:
                # The stored cursor is outside the stream's retention window.
                # Resume from the live edge. The dropped gap is closed by sending
                # every company back through the (capped, daily) REST backfill.
                logger.error("Companies House stream rejected timepoint %s (416); resuming from live", timepoint)
                # No guard: if the reset fails, fail the run. Resuming from live
                # anyway would let the next event overwrite the stale cursor
                # with the backfill markers still set, losing the gap silently.
                # The next run replays the 416 and retries the reset.
                reset_stream_cursor_after_gap(conn, WATERMARK_SOURCE, WATERMARK_KEY)
                timepoint = None
                continue
            # A 416 with no timepoint is a live-edge hiccup, not a stale cursor: retry it.
            if status < 500 and status not in _RETRYABLE_STATUSES and status != _STALE_TIMEPOINT_STATUS:
                raise StreamFatalError(f"Companies House stream refused the request: HTTP {status}") from exc
            if delivered and time.monotonic() - connected_at >= _HEALTHY_CONNECTION_SECONDS:
                failures = 0
            failures += 1
            if _wait_to_reconnect(started, max_seconds, failures, timepoint):
                capped = True
                break
        except httpx.HTTPError, httpx.StreamError:
            if delivered and time.monotonic() - connected_at >= _HEALTHY_CONNECTION_SECONDS:
                failures = 0
            failures += 1
            if _wait_to_reconnect(started, max_seconds, failures, timepoint):
                capped = True
                break

    logger.info(
        "Companies House stream: events=%d rejected=%d filings_upserted=%d capped=%s",
        events_seen,
        events_rejected,
        filings_upserted,
        capped,
    )
    return StreamSummary(events_seen=events_seen, filings_upserted=filings_upserted, capped=capped)
