"""
Market data provider interface.

eToro is the v1 implementation. All domain code imports this interface only —
never the concrete provider.
"""

from abc import ABC, abstractmethod
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal
from typing import Literal


@dataclass(frozen=True)
class InstrumentRecord:
    """A tradable instrument as reported by the market data provider."""

    provider_id: str  # provider-native identifier (e.g. eToro instrument ID)
    symbol: str
    company_name: str
    exchange: str | None
    currency: str | None
    sector: str | None
    industry: str | None
    country: str | None
    is_tradable: bool
    # eToro instrumentTypeID — the numeric foreign key into
    # ``etoro_instrument_types`` so the frontend can render the
    # description label by joining on a stable id rather than a
    # text match. Captured alongside the name in #515 PR 1.
    instrument_type_id: int | None = None


@dataclass(frozen=True)
class ExchangeRecord:
    """An exchange entry from the provider's exchange catalogue."""

    provider_id: str  # provider-native exchange id (e.g. eToro exchangeId)
    description: str | None  # eToro's human-readable name; None if not provided


@dataclass(frozen=True)
class InstrumentTypeRecord:
    """An entry from eToro's instrument-types lookup catalogue."""

    type_id: int  # eToro instrumentTypeID
    description: str | None  # e.g. "Stocks", "ETF", "Crypto"


@dataclass(frozen=True)
class StocksIndustryRecord:
    """An entry from eToro's stocks-industries lookup catalogue."""

    industry_id: int  # eToro industryID
    name: str | None  # e.g. "Healthcare", "Technology"


@dataclass(frozen=True)
class OHLCVBar:
    """A single daily OHLCV candle."""

    price_date: date
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: int | None


# Intraday candle interval tokens accepted by eToro's history endpoint.
# Mirrors the URL slot in /history/candles/{direction}/{interval}/{count}.
#
# **Sub-day only.** Daily / weekly / monthly views read from `price_daily`
# via the existing `/candles?range=...` endpoint so chart freshness is
# served by the persisted, scored series — not a parallel live-fetch
# path that would shadow it. If a long-horizon range needs a finer
# series than `price_daily` provides, the right move is to deepen the
# daily backfill (see #603), not to widen this Literal.
#
# Token set matches the documented eToro intraday options
# (docs/etoro-api-reference.md §candles).
IntradayInterval = Literal[
    "OneMinute",
    "FiveMinutes",
    "TenMinutes",
    "FifteenMinutes",
    "ThirtyMinutes",
    "OneHour",
    "FourHours",
]


@dataclass(frozen=True)
class IntradayBar:
    """A single intraday OHLCV candle.

    Distinct from `OHLCVBar` because intraday bars carry a full UTC
    timestamp (bar-open instant) rather than a calendar date. Caller is
    expected to know the interval so it can compute bar-close from
    `timestamp + interval`. No DB persistence — these flow live from
    provider through cache to the chart and never hit `price_daily`.
    """

    timestamp: datetime
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: int | None


@dataclass(frozen=True)
class Quote:
    """A current best-bid/ask quote."""

    instrument_id: int
    timestamp: datetime
    bid: Decimal
    ask: Decimal
    last: Decimal | None
    # Instrument-currency → account-currency conversion rate (mid of bid/ask).
    # Populated by providers that embed FX data in quote responses (e.g. eToro).
    # None when the provider does not supply conversion data.
    conversion_rate: Decimal | None = None


@dataclass(frozen=True)
class MarketSnapshotInstrument:
    """One projected row from a provider's broad market catalogue.

    This is screening context, not an executable quote: provider search rows
    do not carry a per-instrument timestamp or a bid/ask pair.  Any candidate
    selected from this snapshot must still pass the normal fresh-quote gate.
    Price-change values are percentages in the provider's published units.
    """

    instrument_id: int
    current_rate: Decimal | None
    daily_price_change_pct: Decimal | None
    weekly_price_change_pct: Decimal | None
    monthly_price_change_pct: Decimal | None
    is_currently_tradable: bool | None
    is_exchange_open: bool | None
    is_active_in_platform: bool | None
    is_buy_enabled: bool | None
    industry_id: int | None
    sector_id: int | None
    popularity_uniques_7d: Decimal | None
    traders_7d_change: Decimal | None
    buy_holding_pct: Decimal | None
    sell_holding_pct: Decimal | None
    # #3381 crowd-recorder fields. Defaulted so screening callers are unchanged.
    holding_pct: Decimal | None = None
    popularity_uniques_14d: Decimal | None = None
    popularity_uniques_30d: Decimal | None = None
    traders_14d_change: Decimal | None = None
    traders_30d_change: Decimal | None = None
    #: Fetch time of the page this row arrived on; search rows carry no source timestamp.
    observed_at: datetime | None = None
    #: The item exactly as served.
    raw: Mapping[str, object] = field(default_factory=dict, compare=False, repr=False)


@dataclass(frozen=True)
class BroadMarketSnapshot:
    """A completed, paginated broad-market observation.

    ``observed_from``/``observed_to`` expose the collection interval rather
    than pretending thousands of projected values share one source timestamp.
    ``reported_total_items`` includes provider rows with invalid/non-positive
    IDs; those rows are counted in ``discarded_items`` and never enter
    ``instruments``.
    """

    observed_from: datetime
    observed_to: datetime
    reported_total_items: int
    discarded_items: int
    instruments: tuple[MarketSnapshotInstrument, ...]
    pages: int = 1


class MarketDataProvider(ABC):
    """
    Interface for market data: tradable universe, candles, and quotes.

    v1 implementation: EtoroMarketDataProvider
    """

    #: Largest id list ``get_quotes`` sends in ONE upstream request.
    #:
    #: ⚠ This exists so a caller can make ``get_quotes`` all-or-nothing.
    #: Implementations chunk internally and may return the chunks that
    #: SUCCEEDED while dropping one that failed, so a missing id is
    #: ambiguous — genuinely unquoted, or lost to a transport fault. A
    #: caller that needs the difference (evidence lanes, where recording a
    #: transport failure as "no quote" is a false observation) must split
    #: its own ids by this value: one call is then exactly one upstream
    #: request, which either returns or raises.
    #:
    #: Default 1 is the safe floor for any implementation that does not
    #: document its batching — one id per request is trivially determinate.
    quote_batch_size: int = 1

    @abstractmethod
    def get_tradable_instruments(self) -> list[InstrumentRecord]:
        """Return the full list of currently tradable instruments."""

    def get_delisted_instrument_ids(self) -> list[int]:
        """Return provider ids of instruments the provider marks delisted (#287).

        Thin counterpart to ``get_tradable_instruments`` for the daily pass
        between weekly universe syncs. Not abstract: only providers that
        expose a delisted filter implement it.
        """
        raise NotImplementedError

    @abstractmethod
    def get_daily_candles(
        self,
        instrument_id: int,
        lookback_days: int,
    ) -> list[OHLCVBar]:
        """Return daily OHLCV bars for an instrument.

        Returns completed daily bars only — any still-forming current-day
        bar from the API is excluded.

        Ordering: oldest-first.

        lookback_days is a hint, not a guarantee. The provider returns
        up to that many bars; the eToro endpoint caps at 1000 per
        request and offers no from_date pagination, so values above
        1000 silently truncate. Post-#603 the default is 1000 — about
        4 calendar years of trading-day price points, which is the
        maximum a single fetch can deliver.
        """

    @abstractmethod
    def get_intraday_candles(
        self,
        instrument_id: int,
        interval: IntradayInterval,
        count: int,
    ) -> list[IntradayBar]:
        """Return intraday OHLCV bars for an instrument.

        The provider chooses how many bars to return up to ``count``.
        Caller must supply both ``interval`` and ``count`` because the
        underlying eToro endpoint is count-based, not date-range-based.

        Bars carry full UTC timestamps (bar-open instant) and are
        ordered oldest-first. The still-forming current bar may or may
        not be included — implementations should pass through whatever
        the provider returns; consumers that need only completed bars
        should filter on ``timestamp + interval <= now``.

        Returns an empty list if the instrument has no intraday data.
        Raises on transport/auth failures so the API layer can surface
        429s as 503s with a Retry-After hint.
        """

    @abstractmethod
    def get_quote(self, instrument_id: int) -> Quote | None:
        """Return the current quote for a single instrument.

        Returns None if the instrument is not recognised or not
        currently quoted.
        """

    @abstractmethod
    def get_instrument_types(self) -> list[InstrumentTypeRecord]:
        """Return the provider's instrument-type lookup catalogue.

        eBull joins these rows on ``instruments.instrument_type_id``
        to render the human-readable label ("Stocks", "ETF",
        "Crypto", …). Implementations that don't expose a separate
        catalogue endpoint may return an empty list.
        """

    @abstractmethod
    def get_stocks_industries(self) -> list[StocksIndustryRecord]:
        """Return the provider's stocks-industries lookup catalogue.

        eBull joins on ``instruments.sector`` (which stores the
        provider's numeric industry id) to render industry names.
        Empty list permitted for providers that don't ship a
        catalogue.
        """

    @abstractmethod
    def get_quotes(self, instrument_ids: list[int]) -> list[Quote]:
        """Batch quote fetch.

        Implementations handle any provider-specific batching limits
        internally. Callers pass the full list of IDs.

        Returns a list of Quote objects with no ordering guarantee.
        Each Quote carries instrument_id so callers match results
        by ID, not by position.

        Instruments that are not recognised or not currently quoted
        are silently omitted from the result list.
        """

    @abstractmethod
    def get_broad_market_snapshot(self) -> BroadMarketSnapshot:
        """Return a bounded provider-wide screening snapshot.

        The snapshot is not a quote source and must not be used directly for
        order pricing. Implementations must complete and validate every page;
        partial pagination is an error rather than a smaller apparent market.
        """
