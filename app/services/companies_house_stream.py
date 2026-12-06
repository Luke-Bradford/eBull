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


class StreamEventError(ValueError):
    """An event cannot be safely acknowledged with a newer timepoint."""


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
    def iter_events(self, timepoint: str | None) -> Iterator[Mapping[str, object]]: ...


class CompaniesHouseStreamClient:
    """HTTP line-stream adapter authenticated with the dedicated stream key."""

    def __init__(self, api_key: str) -> None:
        self._api_key = api_key

    def iter_events(self, timepoint: str | None) -> Iterator[Mapping[str, object]]:
        params = {"timepoint": timepoint} if timepoint else None
        timeout = httpx.Timeout(connect=30.0, read=60.0, write=30.0, pool=30.0)
        with httpx.Client(auth=(self._api_key, ""), timeout=timeout) as client:
            with client.stream("GET", STREAM_URL, params=params) as response:
                response.raise_for_status()
                for line in response.iter_lines():
                    if not line:
                        continue
                    payload = json.loads(line)
                    if not isinstance(payload, dict):
                        raise StreamEventError("Companies House stream event must be an object")
                    yield payload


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
    events_seen = filings_upserted = 0
    capped = False

    while True:
        try:
            for payload in client.iter_events(timepoint):
                if time.monotonic() - started >= max_seconds:
                    capped = True
                    break
                event = parse_stream_event(payload)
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
                    results = _normalise_filings(event.company_number, [event.filing], None, None, None)
                    for (instrument_id,) in instrument_rows:
                        for result in results:
                            if _upsert_filing(conn, instrument_id, PROVIDER, result):
                                filings_upserted += 1
                    # An event for a company outside our universe still advances this
                    # global cursor; otherwise that one event would replay forever.
                    set_watermark(
                        conn,
                        source=WATERMARK_SOURCE,
                        key=WATERMARK_KEY,
                        watermark=event.timepoint,
                    )
                timepoint = event.timepoint
            break
        except httpx.HTTPError:
            if time.monotonic() - started >= max_seconds:
                capped = True
                break
            logger.warning("Companies House stream disconnected; reconnecting from timepoint %s", timepoint)
            time.sleep(_RECONNECT_DELAY_SECONDS)

    logger.info(
        "Companies House stream: events=%d filings_upserted=%d capped=%s",
        events_seen,
        filings_upserted,
        capped,
    )
    return StreamSummary(events_seen=events_seen, filings_upserted=filings_upserted, capped=capped)
