"""
eToro market data provider.

Implements MarketDataProvider against the real eToro public API.
Raw API response disk dumps were retired in #471. Durable structured
fields land in SQL (``instruments``, ``price_daily``, ``quotes``,
``exchanges``), and those tables are the audit trail outside the two bounded
ephemeral cases below (see
``docs/review-prevention-log.md`` §"Raw payload persistence" for
the scope-narrowed rule).

**Bounded ephemeral carve-outs.** ``get_intraday_candles`` returns ephemeral
chart-UI data — it does not
drive scoring, thesis, recommendations, orders, dividends, or tax,
so the SQL-as-audit-trail invariant does not apply. The pass-through
is gated by a TTL cache (``app/services/intraday_candles.py``) and
the API endpoint is auth-gated to keep external quota traceable.
Persisting intraday rows would expand the audit / sync surface
without analytical value; the no-persistence design is locked at
epic #585 and reviewed by Codex pre-implementation.
⚠ One order-path read is NOT a carve-out (#3833): the momentum book
prices a delayed-quote name from its latest OneMinute bar, and the bar's
open time and close are written to that entry's
``strategy_entry_preflights`` row (``quote_at``, ``quote_ask``,
``price_reference = 'candle_close'``), so the SQL audit trail holds
every value that drove the order.

``get_broad_market_snapshot`` is the second narrow exception (#2523). It is a
two-page, collection-time screening cross-section with no per-row source
timestamp or bid/ask. For STRATEGY use, routine rows are never evidence and are
not persisted: only aggregate coverage and the existing compact fired/refused
decision context may survive, and a shortlisted instrument still requires a
timestamped quote. #3381 reopened this for one purpose only: the crowd recorder
(``app/services/crowd_recorder.py``) persists every row of a complete snapshot,
raw item included, because eToro serves no history for crowd positioning. That
record is research data keyed by its own fetch time, never a quote.

Auth: three-header scheme (x-api-key, x-user-key, x-request-id).
Base URL: https://public-api.etoro.com (configurable via settings.etoro_base_url).
"""

import logging
import math
import threading
from collections.abc import Mapping
from datetime import UTC, date, datetime
from decimal import Decimal
from types import TracebackType
from typing import Final
from uuid import uuid4

import httpx

from app.config import settings
from app.providers.implementations.etoro_request_log import attempt_observer
from app.providers.market_data import (
    BroadMarketSnapshot,
    ExchangeRecord,
    InstrumentRecord,
    InstrumentTypeRecord,
    IntradayBar,
    IntradayInterval,
    MarketDataProvider,
    MarketSnapshotInstrument,
    OHLCVBar,
    Quote,
    StocksIndustryRecord,
)
from app.providers.resilient_client import ResilientClient

logger = logging.getLogger(__name__)

# eToro rates endpoint accepts at most 100 instrument IDs per request
# (OpenAPI spec maxItems: 100).  We use 50 to reduce blast radius when
# eToro returns 500 on a chunk containing a problematic ID.
_RATES_BATCH_SIZE = 50

#: ``get_quotes`` stops asking once this many chunks IN A ROW have failed after the
#: client's own retries (#3189 finding 2). Two consecutive exhausted chunks are an
#: outage, not a bad id, and every further chunk only holds the caller's lane.
#: ``quotes_refresh`` shares one permit with the two producers the core preflight's
#: halt and quote bounds depend on: on 2026-11-22 an eToro 503 outage made it retry all
#: 28 chunks for 286 s, and the halt feed waited 175 s against 150 s of slack. A
#: success resets the count, so isolated failures are asked through as before.
#:
#: ⚠ Residual: a transport TIMEOUT outage costs up to ``timeout`` (30 s) per attempt,
#: so two chunks can still hold ~2 x 127 s. The measured outage was 5xx, which fails
#: fast; the composed check is
#: ``test_an_etoro_outage_cannot_hold_the_quote_lane_past_the_halt_feed_slack``.
_RATES_CONSECUTIVE_FAILURE_LIMIT = 2

# eToro's market-data endpoints share 120 requests per rolling minute.  Keep
# the older conservative pacing here because other processes use the same user
# key and ResilientClient's gate is process-local, not account-global.
_ETORO_READ_INTERVAL_S = 1.1
# #2934 — market-data endpoints share one upstream request budget.  Quote
# observations now run concurrently with the long candle sweep, so every
# provider instance in this process must coordinate the same atomic clock.
# This is deliberately process-local: the conservative 1.1s floor retains
# headroom for the API process and other clients using the same account key.
_ETORO_RATE_LIMIT_CLOCK: Final[list[float]] = [0.0]
_ETORO_RATE_LIMIT_LOCK: Final[threading.Lock] = threading.Lock()

_SEARCH_PAGE_SIZE = 10_000
_SEARCH_MAX_PAGES = 2
_SEARCH_FIELDS = (
    "instrumentId,currentRate,dailyPriceChange,weeklyPriceChange,"
    "monthlyPriceChange,isCurrentlyTradable,isExchangeOpen,"
    "isActiveInPlatform,isBuyEnabled,internalIndustryId,sectorNameId,"
    "popularityUniques7Day,traders7DayChange,buyHoldingPct,sellHoldingPct,"
    # #3381: the crowd recorder's remaining fields.
    "holdingPct,popularityUniques14Day,popularityUniques30Day,traders14DayChange,traders30DayChange"
)
#: What the crowd recorder stores as each snapshot's request parameters (#3381).
BROAD_MARKET_SEARCH_REQUEST: Final[Mapping[str, object]] = {
    "method": "GET",
    "path": "/api/v1/market-data/search",
    "fields": _SEARCH_FIELDS,
    "pageSize": _SEARCH_PAGE_SIZE,
    "pagination_param": "page",
    "max_pages": _SEARCH_MAX_PAGES,
}


class EtoroMarketDataProvider(MarketDataProvider):
    """
    Reads tradable instruments, candles, quotes, and the exchange
    catalogue from the eToro API.

    Callers must supply both ``api_key`` and ``user_key`` (loaded from
    the encrypted broker_credentials store). Raw response disk dumps
    were retired in #471 — every structured field now lands in SQL
    (``instruments``, ``price_daily``, ``quotes``, ``exchanges``), so
    the structured tables ARE the audit trail (see
    ``docs/review-prevention-log.md`` §"Raw payload persistence",
    scope-narrowed entry).

    Use as a context manager to ensure the HTTP client is closed:

        with EtoroMarketDataProvider(api_key=..., user_key=...) as provider:
            bars = provider.get_daily_candles(12345, lookback_days=400)
    """

    #: One upstream rates request per this many ids — see the base class.
    #: Callers that need get_quotes to be all-or-nothing split by this.
    quote_batch_size = _RATES_BATCH_SIZE

    def __init__(self, api_key: str, user_key: str, env: str = "demo") -> None:
        self._api_key = api_key
        self._user_key = user_key
        self._env = env
        self._client = httpx.Client(
            base_url=settings.etoro_base_url,
            headers={
                "x-api-key": self._api_key,
                "x-user-key": self._user_key,
                "Content-Type": "application/json",
            },
            timeout=30.0,
        )
        self._http = ResilientClient(
            self._client,
            min_request_interval_s=_ETORO_READ_INTERVAL_S,
            shared_last_request=_ETORO_RATE_LIMIT_CLOCK,
            shared_throttle_lock=_ETORO_RATE_LIMIT_LOCK,
            # #2946 step 3 item 3 — per-ATTEMPT accounting, wired at construction so
            # retries are counted.  Lane F carries no environment segment at all, so
            # `env` here is a provenance label on the caller, not a quota partition.
            on_attempt=attempt_observer("market", env),
        )

    def __enter__(self) -> EtoroMarketDataProvider:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self._client.close()

    def _request_headers(self) -> dict[str, str]:
        """Per-request headers — fresh UUID for x-request-id."""
        return {"x-request-id": str(uuid4())}

    # ------------------------------------------------------------------
    # Universe
    # ------------------------------------------------------------------

    def get_tradable_instruments(self) -> list[InstrumentRecord]:
        """Fetch the full list of tradable instruments from eToro."""
        response = self._http.get(
            "/api/v1/market-data/instruments",
            headers=self._request_headers(),
        )
        response.raise_for_status()
        raw = response.json()
        return _normalise_instruments(raw)

    def get_delisted_instrument_ids(self) -> list[int]:
        """Ids eToro's search endpoint reports as delisted (#287).

        Asks for ``isDelisted=true`` and projects only the id and the flag.
        The filter is not covered by our recorded API notes, so a row counts
        only if it carries ``isDelisted`` literally true: a filter eToro
        ignores must never read as "every instrument is delisted".
        """
        # No raw-payload write: eToro raw writes were retired, see
        # app/services/raw_persistence.py:133 (etoro / etoro_broker: NO new raw writes)
        # and :155 (retention policy 0). Like get_tradable_instruments, the
        # instruments table is the audit trail.
        ids: list[int] = []
        seen: set[int] = set()
        raw_item_count = 0
        expected_total: int | None = None
        page = 1
        while True:
            response = self._http.get(
                "/api/v1/market-data/search",
                params={
                    "isDelisted": "true",
                    "fields": "instrumentId,isDelisted",
                    "pageSize": _SEARCH_PAGE_SIZE,
                    "page": page,
                },
                headers=self._request_headers(),
            )
            response.raise_for_status()
            raw = response.json()
            if not isinstance(raw, dict):
                raise ValueError(f"Expected dict from eToro search endpoint, got {type(raw)}")
            total_items = raw.get("totalItems")
            items = raw.get("items")
            if raw.get("page") != page:
                raise ValueError(f"eToro search returned page {raw.get('page')!r}, expected {page}")
            if not isinstance(total_items, int) or total_items < 0:
                raise ValueError(f"eToro search returned invalid totalItems {total_items!r}")
            if not isinstance(items, list):
                raise ValueError("eToro search response items must be a list")
            if expected_total is None:
                expected_total = total_items
            elif total_items != expected_total:
                raise ValueError(
                    f"eToro search totalItems changed during pagination: {expected_total} -> {total_items}"
                )
            raw_item_count += len(items)
            for item in items:
                if not isinstance(item, Mapping) or item.get("isDelisted") is not True:
                    continue
                instrument_id = _int_or_none(item.get("instrumentId"))
                if instrument_id is None or instrument_id <= 0 or instrument_id in seen:
                    continue
                seen.add(instrument_id)
                ids.append(instrument_id)
            pages = max(1, math.ceil(total_items / _SEARCH_PAGE_SIZE))
            if pages > _SEARCH_MAX_PAGES:
                raise ValueError(
                    f"eToro search reported {total_items} rows across {pages} pages; "
                    f"bounded adapter permits {_SEARCH_MAX_PAGES}"
                )
            if page >= pages:
                break
            page += 1
        if raw_item_count != expected_total:
            raise ValueError(f"eToro search pagination incomplete: received {raw_item_count} of {expected_total} rows")
        return ids

    def get_broad_market_snapshot(self) -> BroadMarketSnapshot:
        """Fetch eToro's projected search catalogue in complete pages.

        Live verification on 2026-08-12 found that the documented
        ``pageNumber`` parameter is ignored while ``page`` paginates.  The
        response's reported page and total are therefore checked on every
        request.  Search rows have no source timestamp or bid/ask and remain
        screening-only; callers join exact local IDs and confirm shortlisted
        candidates through ``get_quotes``.

        The result is intentionally not persisted wholesale.  Strategy code
        may retain aggregate coverage plus the compact context of a genuinely
        fired/refused candidate, avoiding a second quote/indicator warehouse.
        """
        observed_from = datetime.now(UTC)
        expected_total: int | None = None
        raw_item_count = 0
        discarded_items = 0
        records: list[MarketSnapshotInstrument] = []
        seen_ids: set[int] = set()
        page = 1

        while True:
            response = self._http.get(
                "/api/v1/market-data/search",
                params={
                    "fields": _SEARCH_FIELDS,
                    "pageSize": _SEARCH_PAGE_SIZE,
                    "page": page,
                },
                headers=self._request_headers(),
            )
            response.raise_for_status()
            raw = response.json()
            page_observed_at = datetime.now(UTC)
            if not isinstance(raw, dict):
                raise ValueError(f"Expected dict from eToro search endpoint, got {type(raw)}")

            reported_page = raw.get("page")
            total_items = raw.get("totalItems")
            items = raw.get("items")
            if reported_page != page:
                raise ValueError(f"eToro search returned page {reported_page!r}, expected {page}")
            if not isinstance(total_items, int) or total_items < 0:
                raise ValueError(f"eToro search returned invalid totalItems {total_items!r}")
            if not isinstance(items, list):
                raise ValueError("eToro search response items must be a list")
            if expected_total is None:
                expected_total = total_items
            elif total_items != expected_total:
                raise ValueError(
                    f"eToro search totalItems changed during pagination: {expected_total} -> {total_items}"
                )

            raw_item_count += len(items)
            for item in items:
                record = _normalise_market_snapshot_instrument(item, observed_at=page_observed_at)
                if record is None:
                    discarded_items += 1
                    continue
                if record.instrument_id in seen_ids:
                    raise ValueError(f"eToro search repeated instrumentId {record.instrument_id}")
                seen_ids.add(record.instrument_id)
                records.append(record)

            pages = max(1, math.ceil(total_items / _SEARCH_PAGE_SIZE))
            if pages > _SEARCH_MAX_PAGES:
                raise ValueError(
                    f"eToro search reported {total_items} rows across {pages} pages; "
                    f"bounded adapter permits {_SEARCH_MAX_PAGES}"
                )
            if page >= pages:
                break
            page += 1

        if expected_total is None:  # pragma: no cover - first response always assigns
            raise RuntimeError("eToro search pagination did not initialise")
        if raw_item_count != expected_total:
            raise ValueError(f"eToro search pagination incomplete: received {raw_item_count} of {expected_total} rows")
        return BroadMarketSnapshot(
            observed_from=observed_from,
            observed_to=datetime.now(UTC),
            reported_total_items=expected_total,
            discarded_items=discarded_items,
            instruments=tuple(records),
            pages=page,
        )

    def get_instrument_types(self) -> list[InstrumentTypeRecord]:
        """Fetch eToro's instrument-types lookup catalogue.

        Maps numeric ``instrumentTypeID`` (Forex / Commodity / CFD
        / Stocks / ETF / Bonds / …) to a human-readable
        description. Used by ``app.services.etoro_lookups.refresh_etoro_lookups``
        to populate the ``etoro_instrument_types`` table; the
        frontend joins on it to render meaningful labels instead
        of numeric ids.
        """
        response = self._http.get(
            "/api/v1/market-data/instrument-types",
            headers=self._request_headers(),
        )
        response.raise_for_status()
        return _normalise_instrument_types(response.json())

    def get_stocks_industries(self) -> list[StocksIndustryRecord]:
        """Fetch eToro's stocks-industries lookup catalogue.

        Maps numeric ``industryID`` to industry name (Basic
        Materials / Healthcare / Technology / …). Same role as
        ``get_instrument_types`` for the sector label.
        """
        response = self._http.get(
            "/api/v1/market-data/stocks-industries",
            headers=self._request_headers(),
        )
        response.raise_for_status()
        return _normalise_stocks_industries(response.json())

    def get_exchanges(self) -> list[ExchangeRecord]:
        """Fetch the eToro exchange catalogue.

        Returns every ``exchangeId`` eToro tags instruments with, plus
        the human-readable description (e.g. ``London Stock Exchange``).
        Used by ``app.services.exchanges.refresh_exchanges_metadata`` to
        populate ``exchanges.description``; ``country`` and
        ``asset_class`` stay operator-curated and untouched.
        """
        response = self._http.get(
            "/api/v1/market-data/exchanges",
            headers=self._request_headers(),
        )
        response.raise_for_status()
        raw = response.json()
        return _normalise_exchanges(raw)

    # ------------------------------------------------------------------
    # Candles
    # ------------------------------------------------------------------

    def get_daily_candles(self, instrument_id: int, lookback_days: int) -> list[OHLCVBar]:
        """Fetch daily OHLCV candles for an instrument.

        Uses ``asc`` direction so the API returns oldest-first, matching
        the interface contract. No client-side re-sort needed.
        """
        response = self._http.get(
            f"/api/v1/market-data/instruments/{instrument_id}/history/candles/asc/OneDay/{lookback_days}",
            headers=self._request_headers(),
        )
        response.raise_for_status()
        raw = response.json()
        return _normalise_candles(raw)

    def get_intraday_candles(
        self,
        instrument_id: int,
        interval: IntradayInterval,
        count: int,
    ) -> list[IntradayBar]:
        """Fetch intraday OHLCV bars at the requested interval.

        Same URL family as ``get_daily_candles`` but the interval slot
        is variable. eToro caps ``count`` at 1000 bars per request;
        callers in eBull stay well under that for chart use (≤600).

        Raw response shape mirrors the daily endpoint exactly — only
        the bar timestamp granularity differs. We use a sibling
        normaliser (``_normalise_intraday_candles``) that preserves the
        time component instead of truncating to a date.
        """
        response = self._http.get(
            f"/api/v1/market-data/instruments/{instrument_id}/history/candles/asc/{interval}/{count}",
            headers=self._request_headers(),
        )
        response.raise_for_status()
        raw = response.json()
        return _normalise_intraday_candles(raw)

    # ------------------------------------------------------------------
    # Quotes
    # ------------------------------------------------------------------

    def get_quote(self, instrument_id: int) -> Quote | None:
        """Return the current quote for a single instrument."""
        quotes = self.get_quotes([instrument_id])
        quote_map = {q.instrument_id: q for q in quotes}
        return quote_map.get(instrument_id)

    def get_quotes(self, instrument_ids: list[int]) -> list[Quote]:
        """Batch quote fetch with automatic chunking.

        The eToro rates endpoint accepts up to 100 instrument IDs per
        request (OpenAPI ``maxItems: 100``).  We chunk at 50 to reduce
        blast radius.  If a chunk fails after retries, the error is
        logged and the remaining chunks continue — partial results are
        returned rather than failing the entire batch — until
        ``_RATES_CONSECUTIVE_FAILURE_LIMIT`` chunks fail in a row, which is
        an outage and stops the batch (#3189 finding 2).
        """
        if not instrument_ids:
            return []

        all_quotes: list[Quote] = []
        failed_chunks = 0
        entries_returned = 0
        entries_accepted = 0
        # Retained so an all-chunks-failed batch can re-raise the real cause
        # (and keep its FailureCategory) instead of returning a silent [].
        last_exc: Exception | None = None
        consecutive_failures = 0
        chunks_asked = 0
        total_chunks = (len(instrument_ids) + _RATES_BATCH_SIZE - 1) // _RATES_BATCH_SIZE

        for batch_num, i in enumerate(range(0, len(instrument_ids), _RATES_BATCH_SIZE)):
            chunk = instrument_ids[i : i + _RATES_BATCH_SIZE]
            ids_param = ",".join(str(id_) for id_ in chunk)
            chunks_asked += 1
            try:
                # Build the query string inline instead of via params={}
                # so the comma in "1181,1699" is not percent-encoded.
                # httpx encodes commas as %2C which eToro rejects with 500.
                response = self._http.get(
                    f"/api/v1/market-data/instruments/rates?instrumentIds={ids_param}",
                    headers=self._request_headers(),
                )
                response.raise_for_status()
            except httpx.HTTPStatusError as exc:
                # #471: error body no longer persisted to disk per the
                # SQL-coverage-replaces-raw rule (#470). Status + body
                # snippet captured in the log line via exc_info so the
                # diagnostic survives without a separate disk file.
                logger.warning(
                    "Rates chunk %d failed (%d IDs, status %d, body=%r), skipping",
                    batch_num,
                    len(chunk),
                    exc.response.status_code,
                    exc.response.text[:500],
                    exc_info=True,
                )
                failed_chunks += 1
                last_exc = exc
                consecutive_failures += 1
                if consecutive_failures >= _RATES_CONSECUTIVE_FAILURE_LIMIT:
                    break
                continue
            except httpx.RequestError as exc:
                # Network-level failure (timeout, connection reset) — no response to persist.
                logger.warning(
                    "Rates chunk %d network error (%d IDs), skipping",
                    batch_num,
                    len(chunk),
                    exc_info=True,
                )
                failed_chunks += 1
                last_exc = exc
                consecutive_failures += 1
                if consecutive_failures >= _RATES_CONSECUTIVE_FAILURE_LIMIT:
                    break
                continue
            consecutive_failures = 0
            raw = response.json()
            chunk_quotes = _normalise_rates(raw)
            # #2312 review round 1 (WARNING) --- an AGGREGATE tell beside the
            # per-row ones.  ``_normalise_rate`` logs one WARNING per dropped row,
            # which at scale is N lines and no number, and eToro's contract permits
            # ``date`` to be null, so contract drift would arrive as a BULK event.
            # This counts it.  The durable half already exists downstream:
            # ``refresh_market_data`` increments ``quotes_skipped`` for every
            # requested instrument that came back without a usable quote and
            # ``quotes_refresh`` logs it every tick, with ``job_runs.row_count``
            # carrying ``quotes_updated`` --- so a bulk drop is queryable as a
            # collapse in that count, not only greppable.  What was missing, and is
            # added here, is the CAUSE being separable from a failed chunk.
            #
            # ⚠ Round 2: counted through ``rates_entries`` so the numerator and
            # the denominator come from the same population the normaliser walked.
            entries_returned += len(rates_entries(raw))
            entries_accepted += len(chunk_quotes)
            all_quotes.extend(chunk_quotes)

        unasked = total_chunks - chunks_asked
        if unasked:
            # #3189 finding 2 — the breaker stopped the batch as an outage. The chunks
            # not asked count as failed, so a batch where nothing succeeded still
            # takes the all-failed raise below.
            failed_chunks += unasked
            logger.warning(
                "Rates fetch: %d consecutive chunks failed — treating it as an outage "
                "and not asking the remaining %d chunk(s)",
                consecutive_failures,
                unasked,
            )

        if last_exc is not None and failed_chunks == total_chunks:
            # EVERY chunk failed — that is an outage, not "these instruments
            # have no quotes", and downstream the two are indistinguishable
            # because both produce an empty list (#2271, Codex). Partial
            # failure still returns partial results, per the docstring above;
            # only TOTAL failure raises, so a caller cannot report a clean
            # no-op run while every headless reader sits on stale marks
            # (the #2218 "job reports success having done nothing" shape).
            #
            # Re-raise the original exception rather than a bespoke provider
            # error: ``classify_exception`` keys off the httpx type, so this
            # preserves AUTH_EXPIRED (401/403) / RATE_LIMITED (429) /
            # SOURCE_DOWN (5xx, transport) instead of flattening an
            # operator-actionable outage to INTERNAL_ERROR.
            logger.warning(
                "Rates fetch: ALL %d chunk(s) failed (%d instrument IDs) — re-raising the last error",
                total_chunks,
                len(instrument_ids),
            )
            raise last_exc

        if failed_chunks:
            logger.warning(
                "Rates fetch: %d/%d chunks failed, returning %d partial quotes",
                failed_chunks,
                total_chunks,
                len(all_quotes),
            )

        if entries_accepted < entries_returned:
            # ⚠ Round 2 wording. The previous line read "unusable and dropped
            # (missing identity, bid/ask or date — per-row reasons logged above)"
            # and both halves were false: the enumeration omitted non-positive and
            # unparseable values and non-object entries, and the promise of a
            # per-row reason did not hold for the non-object case (now it does,
            # see ``_normalise_rates``). This says only what the counter measures
            # --- entries in, quotes out --- and does not claim a cause.
            logger.warning(
                "Rates fetch: %d of %d returned entries were rejected during normalisation "
                "(each rejection is logged above with its own reason)",
                entries_returned - entries_accepted,
                entries_returned,
            )

        return all_quotes


# ------------------------------------------------------------------
# Normalisers — pure functions, no I/O, unit tested with fixture data
# ------------------------------------------------------------------


def _normalise_instruments(raw: object) -> list[InstrumentRecord]:
    """Normalise a raw eToro instruments API response into InstrumentRecord list.

    Real API returns ``{ instrumentDisplayDatas: [...] }``.
    """
    if not isinstance(raw, dict):
        raise ValueError(f"Expected dict from eToro instruments endpoint, got {type(raw)}")

    items: list[object] = raw.get("instrumentDisplayDatas") or []

    records = []
    for item in items:
        if not isinstance(item, dict):
            continue
        record = _normalise_instrument(item)
        if record is not None:
            records.append(record)
    return records


def _normalise_instrument(item: Mapping[str, object]) -> InstrumentRecord | None:
    """Map a single eToro instrument dict to an InstrumentRecord.

    Returns None and logs a warning if required fields are missing or
    if ``isInternalInstrument`` is True.
    """
    # Skip internal instruments (restricted from public access)
    if item.get("isInternalInstrument") is True:
        return None

    instrument_id = item.get("instrumentID")
    symbol = item.get("symbolFull")

    if not instrument_id or not symbol:
        logger.warning("Skipping instrument missing ID or symbol: %s", item)
        return None

    return InstrumentRecord(
        provider_id=str(instrument_id),
        symbol=str(symbol),
        company_name=str(item.get("instrumentDisplayName") or symbol),
        exchange=_str_or_none(item.get("exchangeID")),
        # eToro instruments endpoint does not expose currency. Left None:
        # universe.py derives it from the operator-curated exchanges.currency
        # via the exchange join (same as country) — sql/159, #1431.
        currency=None,
        # Key is capital-ID like every sibling (instrumentID, exchangeID);
        # 0 is eToro's FX/commodity "no industry" sentinel → None (#1598).
        sector=_str_or_none(_int_or_none(item.get("stocksIndustryID"))),
        industry=None,  # secondary lookup deferred
        country=None,  # not available in instruments endpoint
        is_tradable=True,  # only tradable instruments are returned by the API
        instrument_type_id=_int_or_none(item.get("instrumentTypeID")),
    )


def _normalise_market_snapshot_instrument(
    item: object, *, observed_at: datetime | None = None
) -> MarketSnapshotInstrument | None:
    """Normalise one projected search row without inventing absent values. The raw item is kept as served."""
    if not isinstance(item, Mapping):
        return None
    instrument_id = _positive_int_or_none(item.get("instrumentId"))
    if instrument_id is None:
        return None
    current_rate = _decimal_or_none(item.get("currentRate"))
    if current_rate is not None and current_rate <= 0:
        current_rate = None
    return MarketSnapshotInstrument(
        instrument_id=instrument_id,
        current_rate=current_rate,
        daily_price_change_pct=_decimal_or_none(item.get("dailyPriceChange")),
        weekly_price_change_pct=_decimal_or_none(item.get("weeklyPriceChange")),
        monthly_price_change_pct=_decimal_or_none(item.get("monthlyPriceChange")),
        is_currently_tradable=_bool_or_none(item.get("isCurrentlyTradable")),
        is_exchange_open=_bool_or_none(item.get("isExchangeOpen")),
        is_active_in_platform=_bool_or_none(item.get("isActiveInPlatform")),
        is_buy_enabled=_bool_or_none(item.get("isBuyEnabled")),
        industry_id=_positive_int_or_none(item.get("internalIndustryId")),
        sector_id=_positive_int_or_none(item.get("sectorNameId")),
        popularity_uniques_7d=_decimal_or_none(item.get("popularityUniques7Day")),
        traders_7d_change=_decimal_or_none(item.get("traders7DayChange")),
        buy_holding_pct=_decimal_or_none(item.get("buyHoldingPct")),
        sell_holding_pct=_decimal_or_none(item.get("sellHoldingPct")),
        holding_pct=_decimal_or_none(item.get("holdingPct")),
        popularity_uniques_14d=_decimal_or_none(item.get("popularityUniques14Day")),
        popularity_uniques_30d=_decimal_or_none(item.get("popularityUniques30Day")),
        traders_14d_change=_decimal_or_none(item.get("traders14DayChange")),
        traders_30d_change=_decimal_or_none(item.get("traders30DayChange")),
        observed_at=observed_at,
        raw=dict(item),
    )


def _normalise_candles(raw: object) -> list[OHLCVBar]:
    """Normalise a raw eToro candles API response into OHLCVBar list.

    Real API returns ``{ candles: [{ instrumentId, candles: [...] }] }``.
    The outer list has one element per requested instrument; we flatten
    the inner candle arrays.

    The endpoint is called with ``asc`` direction, so bars arrive
    oldest-first and no re-sort is needed.
    """
    if not isinstance(raw, dict):
        raise ValueError(f"Expected dict from eToro candles endpoint, got {type(raw)}")

    outer: list[object] = raw.get("candles") or []

    bars: list[OHLCVBar] = []
    for group in outer:
        if not isinstance(group, dict):
            continue
        inner: list[object] = group.get("candles") or []
        for item in inner:
            if not isinstance(item, dict):
                continue
            bar = _normalise_candle(item)
            if bar is not None:
                bars.append(bar)

    return bars


def _normalise_candle(item: Mapping[str, object]) -> OHLCVBar | None:
    """Map a single eToro candle dict to an OHLCVBar.

    Returns None if any required OHLC field is missing.
    """
    raw_date = item.get("fromDate")
    raw_open = item.get("open")
    raw_high = item.get("high")
    raw_low = item.get("low")
    raw_close = item.get("close")

    if any(v is None or v == "" for v in (raw_date, raw_open, raw_high, raw_low, raw_close)):
        logger.warning("Skipping candle missing required fields: %s", item)
        return None

    try:
        price_date = date.fromisoformat(str(raw_date)[:10])
        return OHLCVBar(
            price_date=price_date,
            open=Decimal(str(raw_open)),
            high=Decimal(str(raw_high)),
            low=Decimal(str(raw_low)),
            close=Decimal(str(raw_close)),
            volume=_int_or_none(item.get("volume")),
        )
    except (ValueError, ArithmeticError) as exc:
        logger.warning("Skipping malformed candle: %s — %s", item, exc)
        return None


def _normalise_intraday_candles(raw: object) -> list[IntradayBar]:
    """Normalise an eToro intraday-candles response into IntradayBar list.

    Same outer envelope as the daily endpoint
    (``{ candles: [{ instrumentId, candles: [...] }] }``); each inner
    candle carries a ``fromDate`` ISO timestamp with time component
    instead of date-only.
    """
    if not isinstance(raw, dict):
        raise ValueError(f"Expected dict from eToro candles endpoint, got {type(raw)}")

    outer: list[object] = raw.get("candles") or []

    bars: list[IntradayBar] = []
    for group in outer:
        if not isinstance(group, dict):
            continue
        inner: list[object] = group.get("candles") or []
        for item in inner:
            if not isinstance(item, dict):
                continue
            bar = _normalise_intraday_candle(item)
            if bar is not None:
                bars.append(bar)
    return bars


def _parse_etoro_timestamp(raw: object) -> datetime:
    """Parse one eToro ISO-8601 stamp and normalise it to UTC.

    Raises ``ValueError`` when the value cannot be parsed. Both callers treat
    that as "skip this row"; the helper does not decide that for them.

    ⚠ eToro stamps SEVEN fractional digits --- ``2026-09-18T19:59:52.1245303Z``,
    observed live 2026-09-19. ``fromisoformat`` accepts that on the pinned
    interpreter and did NOT on older ones, which is why the failure branch is
    live rather than defensive: a parse regression is a bulk event, not a
    per-row one. ``test_seven_digit_fractional_seconds_parsed`` pins the format.

    ⚠ The UTC coercion is load-bearing. ``fromisoformat`` returns a NAIVE
    datetime for an offset-less string, and a naive value on ``quotes.quoted_at``
    is corrupt in two directions: written to a ``timestamptz`` it is
    re-interpreted in the session's ``TimeZone``, and compared in-process against
    an aware ``now`` it raises ``TypeError``. Every observed rates payload
    carries ``Z`` (1,745 of 1,745), so it is unreachable today.

    Extracted in #2312's review round 1: the parse-plus-coerce was written out
    twice in this module and the two copies had already drifted --- the candle
    one coerced, the rates one did not.
    """
    parsed = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
    return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)


def _normalise_intraday_candle(item: Mapping[str, object]) -> IntradayBar | None:
    """Map a single eToro intraday candle dict to an IntradayBar.

    Returns None and logs a warning on missing required fields rather
    than raising — a single malformed bar should not poison a 390-bar
    series. Decimal precision preserved via ``Decimal(str(...))``.
    """
    raw_date = item.get("fromDate")
    raw_open = item.get("open")
    raw_high = item.get("high")
    raw_low = item.get("low")
    raw_close = item.get("close")

    if any(v is None or v == "" for v in (raw_date, raw_open, raw_high, raw_low, raw_close)):
        logger.warning("Skipping intraday candle missing required fields: %s", item)
        return None

    try:
        ts = _parse_etoro_timestamp(raw_date)
        return IntradayBar(
            timestamp=ts,
            open=Decimal(str(raw_open)),
            high=Decimal(str(raw_high)),
            low=Decimal(str(raw_low)),
            close=Decimal(str(raw_close)),
            volume=_int_or_none(item.get("volume")),
        )
    except (ValueError, ArithmeticError) as exc:
        logger.warning("Skipping malformed intraday candle: %s — %s", item, exc)
        return None


def rates_entries(raw: object) -> list[object]:
    """The rate entries a rates response offers, or ``[]``.

    Split out so the normaliser and ``get_quotes``'s rejection counter read the
    SAME population --- counting one thing and normalising another is how a
    counter starts lying.

    ⚠ ``rates`` is validated as a LIST rather than taken with ``or []``.  #2312
    review round 2, reproduced by Codex ckpt-3: ``{"rates": "oops"}`` made the
    old expression iterate CHARACTERS, so the batch counter reported "4 of 4
    entries rejected" for one malformed response and the normaliser logged a
    skip per character.  A ``rates`` that is not a list is one malformed
    response, and is reported as exactly that.
    """
    if not isinstance(raw, dict):
        raise ValueError(f"Expected dict from eToro rates endpoint, got {type(raw)}")
    entries = raw.get("rates")
    if entries is None:
        return []
    if not isinstance(entries, list):
        logger.warning(
            "Rates response carries 'rates' as %s, not a list — treating the response as empty",
            type(entries).__name__,
        )
        return []
    return entries


def _normalise_rates(raw: object) -> list[Quote]:
    """Normalise a raw eToro rates API response into Quote list.

    Real API returns ``{ rates: [...] }``.
    """

    items = rates_entries(raw)

    quotes: list[Quote] = []
    for item in items:
        if not isinstance(item, dict):
            # #2312 review round 2 (Codex ckpt-3, reproduced): this skip was
            # SILENT.  It was the one drop cause with no per-entry line at all,
            # which made the batch aggregate in ``get_quotes`` its only signal and
            # made that aggregate's "per-row reasons logged above" a false promise.
            logger.warning("Skipping non-object rates entry: %r", item)
            continue
        quote = _normalise_rate(item)
        if quote is not None:
            quotes.append(quote)
    return quotes


def _normalise_rate(item: Mapping[str, object]) -> Quote | None:
    """Map a single eToro rate dict to a Quote.

    Returns None if instrument ID or bid/ask is missing or non-positive.
    """
    instrument_id = item.get("instrumentID")
    if instrument_id is None:
        logger.warning("Skipping rate missing instrumentID: %s", item)
        return None

    raw_bid = item.get("bid")
    raw_ask = item.get("ask")

    if raw_bid is None or raw_ask is None:
        logger.warning("Skipping rate missing bid/ask for instrument %s: %s", instrument_id, item)
        return None

    bid = Decimal(str(raw_bid))
    ask = Decimal(str(raw_ask))

    if bid <= 0 or ask <= 0:
        logger.warning("Rate for instrument %s has non-positive bid/ask: %s", instrument_id, item)
        return None

    # ⚠⚠ The timestamp is REQUIRED, exactly like identity and bid/ask above.  It
    # is not substitutable, and substituting it is worse than dropping the quote:
    # ``quotes.quoted_at`` is the freshness key every staleness gate reads, so a
    # ``datetime.now(UTC)`` stamp is maximally fresh BY CONSTRUCTION and wins both
    # of them --- ``strategy_core_preflight``'s ``CORE_MAX_QUOTE_AGE_SECONDS``
    # admits it, and ``market_data``'s ``EXCLUDED.quoted_at >= quotes.quoted_at``
    # upsert guard lets it clobber a genuinely fresher websocket tick.  A
    # fabricated value that outranks real data is the shape to remove, not to flag.
    #
    # #2312: the OTHER producer of this same column already treats it this way.
    # ``etoro_websocket._parse_rate_delta`` says "Identity + timestamp are the only
    # REQUIRED fields" (#2243) and returns None when ``Date`` is absent or
    # unparseable.  The two producers disagreed; this brings the REST one into
    # line rather than inventing a rule.  Same precedent as #1429's
    # ``lastExecution=0`` -> NULL: never persist a value the payload did not give.
    #
    # SOURCE RULE, from the committed spec rather than from observation:
    # ``tests/fixtures/etoro/openapi_v1.375.0.json`` declares ``rate.date`` as
    # ``{"type": "string", "format": "date-time", "nullable": true}``, and NEITHER
    # rate schema (``rate``, ``LiveRatesResponse.rates.items``) lists ``date`` in a
    # ``required`` array.  eToro's own contract therefore permits the field to be
    # absent or null -- so absence is a documented case to handle, not a defect to
    # paper over, and the measurement below bounds today's rate without promising
    # tomorrow's.
    #
    # Measured before changing it (2026-09-19 ~13:55Z, demo, every equity venue
    # shut): 1,745 of 1,745 quoted instruments returned a parseable ``date``, so
    # the observed substitution rate is ZERO and nothing is dropped today.
    raw_ts = item.get("date")
    if not raw_ts:
        logger.warning("Skipping rate missing date for instrument %s: %s", instrument_id, item)
        return None
    try:
        quoted_at = _parse_etoro_timestamp(raw_ts)
    except ValueError:
        logger.warning(
            "Skipping rate with unparseable date %r for instrument %s",
            raw_ts,
            instrument_id,
        )
        return None

    raw_last = item.get("lastExecution")

    # Extract instrument-currency → account-currency conversion rate.
    # eToro returns conversionRateAsk / conversionRateBid on every rate dict;
    # the mid gives a usable FX rate for display-currency conversion.
    conversion_rate: Decimal | None = None
    raw_conv_ask = item.get("conversionRateAsk")
    raw_conv_bid = item.get("conversionRateBid")
    if raw_conv_ask is not None and raw_conv_bid is not None:
        try:
            conv_ask = Decimal(str(raw_conv_ask))
            conv_bid = Decimal(str(raw_conv_bid))
            if conv_ask > 0 and conv_bid > 0:
                conversion_rate = (conv_ask + conv_bid) / 2
        except Exception:
            logger.debug("Failed to parse conversion rate for instrument %s", instrument_id)

    # #1429: eToro returns lastExecution=0 for un-freshly-traded instruments
    # (bid/ask present, no recent trade). A non-positive last is not a real
    # trade price — persist NULL so the read-side derives a mark from bid/ask
    # rather than a fake 0 (which reads as a −100% loss, #1428).
    last_val = Decimal(str(raw_last)) if raw_last is not None else None
    if last_val is not None and last_val <= 0:
        last_val = None

    return Quote(
        instrument_id=int(str(instrument_id)),
        timestamp=quoted_at,
        bid=bid,
        ask=ask,
        last=last_val,
        conversion_rate=conversion_rate,
    )


_EXCHANGES_WRAPPER_KEY = "exchangeInfo"
_INSTRUMENT_TYPES_WRAPPER_KEY = "instrumentTypes"
_STOCKS_INDUSTRIES_WRAPPER_KEY = "stocksIndustries"


def _unwrap_lookup(raw: object, wrapper_key: str) -> list[object]:
    """Shared shape-validator for the lookup endpoints.

    eToro's lookup endpoints (``exchanges`` / ``instrument-types``
    / ``stocks-industries``) all wrap a list under a single known
    key. Bare-list fallback accepted in case eToro aligns the
    live API with their portal docs in the future. Anything else
    raises so a silent schema drift fails the cron run loudly
    rather than reporting an empty feed.
    """
    if isinstance(raw, dict):
        wrapped = raw.get(wrapper_key)
        if not isinstance(wrapped, list):
            raise ValueError(
                f"eToro lookup endpoint returned a dict, but key {wrapper_key!r} "
                f"is missing or not a list. Top-level keys: {list(raw.keys())}. "
                f"If eToro renamed the wrapper key, update the lookup normaliser."
            )
        return wrapped
    if isinstance(raw, list):
        return list(raw)
    raise ValueError(
        f"Expected dict (with {wrapper_key!r} key) or list from eToro lookup endpoint, got {type(raw).__name__}."
    )


def _normalise_instrument_types(raw: object) -> list[InstrumentTypeRecord]:
    """Normalise an eToro instrument-types response into typed records."""
    items = _unwrap_lookup(raw, _INSTRUMENT_TYPES_WRAPPER_KEY)
    records: list[InstrumentTypeRecord] = []
    for item in items:
        if not isinstance(item, dict):
            continue
        type_id = item.get("instrumentTypeID")
        if type_id is None:
            continue
        try:
            type_id_int = int(type_id)
        except TypeError, ValueError:
            continue
        records.append(
            InstrumentTypeRecord(
                type_id=type_id_int,
                description=_str_or_none(item.get("instrumentTypeDescription")),
            )
        )
    return records


def _normalise_stocks_industries(raw: object) -> list[StocksIndustryRecord]:
    """Normalise an eToro stocks-industries response into typed records."""
    items = _unwrap_lookup(raw, _STOCKS_INDUSTRIES_WRAPPER_KEY)
    records: list[StocksIndustryRecord] = []
    for item in items:
        if not isinstance(item, dict):
            continue
        industry_id = item.get("industryID")
        if industry_id is None:
            continue
        try:
            industry_id_int = int(industry_id)
        except TypeError, ValueError:
            continue
        records.append(
            StocksIndustryRecord(
                industry_id=industry_id_int,
                name=_str_or_none(item.get("industryName")),
            )
        )
    return records


def _normalise_exchanges(raw: object) -> list[ExchangeRecord]:
    """Normalise an eToro exchanges API response into ExchangeRecord list.

    The live API wraps the list in ``{"exchangeInfo": [...]}`` even
    though the portal docs show a bare list. ``_unwrap_lookup``
    pins the shape — anything else raises ``ValueError`` so a
    silent schema drift fails loudly rather than parsing the
    wrong list and reporting a harmless-looking empty feed.
    """
    items = _unwrap_lookup(raw, _EXCHANGES_WRAPPER_KEY)
    records: list[ExchangeRecord] = []
    for item in items:
        if not isinstance(item, dict):
            continue
        provider_id = item.get("exchangeID") or item.get("exchangeId")
        if provider_id is None:
            continue
        records.append(
            ExchangeRecord(
                provider_id=str(provider_id),
                description=_str_or_none(item.get("exchangeDescription")),
            )
        )
    return records


def _str_or_none(value: object) -> str | None:
    if value is None or value == "":
        return None
    return str(value)


def _int_or_none(value: object) -> int | None:
    """Convert a raw API value to int, returning None for zero or missing."""
    if value is None:
        return None
    try:
        result = int(float(str(value)))
        return result if result != 0 else None
    except ValueError, ArithmeticError:
        return None


def _positive_int_or_none(value: object) -> int | None:
    result = _int_or_none(value)
    return result if result is not None and result > 0 else None


def _decimal_or_none(value: object) -> Decimal | None:
    if value is None or value == "" or isinstance(value, bool):
        return None
    try:
        result = Decimal(str(value))
    except ValueError, ArithmeticError:
        return None
    return result if result.is_finite() else None


def _bool_or_none(value: object) -> bool | None:
    return value if isinstance(value, bool) else None
