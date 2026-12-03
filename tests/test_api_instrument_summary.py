"""Tests for GET /instruments/{symbol}/summary.

After #498/#499 retired yfinance, the endpoint sources:

- Identity from the local ``instruments`` row.
- Price from the local ``quotes`` table.
- Market cap from SEC XBRL × ``quotes`` (via ``compute_market_cap``).
- Key stats from ``instrument_valuation`` (#3942) + dividend summary.

Tests stub the DB with the row shape the endpoint expects and verify
the response carries the right values from the right source.
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime
from decimal import Decimal
from unittest.mock import MagicMock, patch

import pytest
from fastapi.testclient import TestClient

from app.main import app
from app.services.runtime_config import RuntimeConfig

_NOW = datetime(2026, 4, 6, 12, 0, 0, tzinfo=UTC)

# Default RuntimeConfig for tests: display_currency="USD" makes the #1906 FX
# conversion in get_instrument_summary a no-op for every existing USD-row
# fixture in this file, so autouse-patching it here means those tests don't
# need to know FX conversion exists (matches test_api_portfolio.py's
# _DEFAULT_CONFIG pattern). Tests that exercise conversion mock a non-USD
# display_currency + load_live_fx_rates explicitly instead.
_DEFAULT_CONFIG = RuntimeConfig(
    enable_auto_trading=False,
    enable_live_trading=False,
    display_currency="USD",
    llm_provider="openai_compatible",
    llm_base_url="http://localhost:11434/v1",
    llm_model_writer="qwen3:14b",
    llm_model_critic="qwen3:14b",
    updated_at=_NOW,
    updated_by="test",
    reason="test",
)


@pytest.fixture(autouse=True)
def _default_runtime_config():
    with patch("app.api.instruments.get_runtime_config", return_value=_DEFAULT_CONFIG):
        yield


@pytest.fixture
def client() -> TestClient:
    return TestClient(app)


def _make_conn(*, row: dict[str, object] | None) -> MagicMock:
    """Build a conn whose first cursor.fetchone returns ``row``.

    Subsequent cursors (used by ``_has_sec_cik`` etc.) return None
    so the SEC paths short-circuit cleanly.
    """
    conn_mock = MagicMock()
    fetched = [row, None, None, None, None]
    cursors_iter = iter(fetched)

    def _next_cursor(*_args: object, **_kwargs: object) -> MagicMock:
        cur = MagicMock()
        cur.__enter__.return_value = cur
        cur.__exit__.return_value = None
        try:
            cur.fetchone.return_value = next(cursors_iter)
        except StopIteration:
            cur.fetchone.return_value = None
        return cur

    conn_mock.cursor.side_effect = _next_cursor
    return conn_mock


def _install_conn(conn: MagicMock) -> None:
    from app.db import get_conn

    def _override() -> Iterator[MagicMock]:
        yield conn

    app.dependency_overrides[get_conn] = _override


def _clear_conn() -> None:
    from app.db import get_conn

    app.dependency_overrides.pop(get_conn, None)


@pytest.fixture
def db_conn() -> Iterator[MagicMock]:
    """Yields a default conn (404 row). Override ``conn.cursor.side_effect``
    in individual tests when the row should be present."""
    conn_mock = _make_conn(row=None)
    _install_conn(conn_mock)
    try:
        yield conn_mock
    finally:
        _clear_conn()


def test_unknown_symbol_returns_404(client: TestClient, db_conn: MagicMock) -> None:
    resp = client.get("/instruments/NOTREAL/summary")
    assert resp.status_code == 404


def test_happy_path_with_quote_and_no_sec(client: TestClient) -> None:
    """Happy path: DB row + quotes row, no SEC coverage. Price comes
    from ``quotes.last``; identity from the local row; market cap +
    key stats null because no SEC."""
    row = {
        "instrument_id": 100000,
        "symbol": "BTC",
        "company_name": "Bitcoin",
        "exchange": "8",
        "exchange_name": "Digital Currency",
        "currency": "USD",
        "sector": None,
        "sector_name": None,
        "industry": None,
        "country": None,
        "is_tradable": True,
        "session_profile": "continuous",
        "coverage_tier": 3,
        "bid": Decimal("60000.50"),
        "ask": Decimal("60001.00"),
        "last": Decimal("60000.75"),
    }
    conn = _make_conn(row=row)

    _install_conn(conn)
    try:
        resp = client.get("/instruments/BTC/summary")
    finally:
        _clear_conn()

    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["instrument_id"] == 100000
    assert body["identity"]["symbol"] == "BTC"
    assert body["identity"]["display_name"] == "Bitcoin"
    assert body["identity"]["currency"] == "USD"
    # #1955: the human exchange label (exchanges.description) rides on the
    # identity so the header renders it instead of the raw numeric id.
    assert body["identity"]["exchange"] == "8"
    assert body["identity"]["exchange_name"] == "Digital Currency"
    # No yfinance fill-in for sector/industry/country.
    assert body["identity"]["sector"] is None
    assert body["identity"]["sector_name"] is None
    assert body["identity"]["industry"] is None
    # Price reflects ``quotes.last``, not yfinance.
    assert body["price"]["current"] == "60000.75"
    assert body["price"]["currency"] == "USD"
    # Day change + 52w stay null until SEC-derived computations land.
    assert body["price"]["day_change"] is None
    assert body["price"]["week_52_high"] is None
    # No SEC → key_stats unavailable; market cap stays null.
    assert body["key_stats"] is None
    assert body["identity"]["market_cap"] is None
    # Source map reflects the post-retire shape.
    assert body["source"]["identity"] == "local_db"
    assert body["source"]["price"] == "quotes"
    assert body["source"]["key_stats"] == "unavailable"


def test_no_quote_returns_null_price_block(client: TestClient) -> None:
    """When the quotes row is missing (eToro WS hasn't pushed yet),
    the price block is null. Frontend renders '—' rather than reaching
    for a non-canonical source."""
    row = {
        "instrument_id": 100050,
        "symbol": "LRC",
        "company_name": "Loopring",
        "exchange": "8",
        "exchange_name": "Digital Currency",
        "currency": "USD",
        "sector": None,
        "sector_name": None,
        "industry": None,
        "country": None,
        "is_tradable": True,
        "session_profile": "continuous",
        "coverage_tier": 3,
        "bid": None,
        "ask": None,
        "last": None,
    }
    conn = _make_conn(row=row)

    _install_conn(conn)
    try:
        resp = client.get("/instruments/LRC/summary")
    finally:
        _clear_conn()

    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["price"] is None
    assert body["source"]["price"] == "unavailable"


def test_bid_ask_mid_when_last_missing(client: TestClient) -> None:
    """Some instruments only publish bid/ask; ``last`` is null. The
    endpoint uses the bid/ask mid (shared #1428 mark contract) so the
    operator sees a number consistent with the position mark."""
    row = {
        "instrument_id": 100,
        "symbol": "FOO",
        "company_name": "Foo Inc",
        "exchange": "NYSE",
        "exchange_name": "NYSE",
        "currency": "USD",
        "sector": None,
        "sector_name": None,
        "industry": None,
        "country": None,
        "is_tradable": True,
        "session_profile": "continuous",
        "coverage_tier": 2,
        "bid": Decimal("12.34"),
        "ask": Decimal("12.36"),
        "last": None,
    }
    conn = _make_conn(row=row)

    _install_conn(conn)
    try:
        resp = client.get("/instruments/FOO/summary")
    finally:
        _clear_conn()

    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["price"]["current"] == "12.35"  # (12.34 + 12.36) / 2 mid


def test_zero_last_uses_bid_ask_mid(client: TestClient) -> None:
    """#1428: ``last = 0.00`` (eToro persists 0 for un-freshly-traded
    instruments) is NOT a valid price; use the bid/ask mid so the operator
    does not see a $0.00 current price and it matches the position mark."""
    row = {
        "instrument_id": 101,
        "symbol": "VOO",
        "company_name": "Vanguard S&P 500 ETF",
        "exchange": "NYSE",
        "exchange_name": "NYSE",
        "currency": "USD",
        "sector": None,
        "sector_name": None,
        "industry": None,
        "country": None,
        "is_tradable": True,
        "session_profile": "continuous",
        "coverage_tier": 2,
        "bid": Decimal("697.16"),
        "ask": Decimal("697.22"),
        "last": Decimal("0.00"),
    }
    conn = _make_conn(row=row)

    _install_conn(conn)
    try:
        resp = client.get("/instruments/VOO/summary")
    finally:
        _clear_conn()

    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["price"]["current"] == "697.19"  # (697.16 + 697.22) / 2 mid, NOT 0.00


def test_local_company_name_authoritative(client: TestClient) -> None:
    """Local DB company_name is the only source — no yfinance display
    fallback can override it."""
    row = {
        "instrument_id": 1,
        "symbol": "AAPL",
        "company_name": "Apple Inc.",
        "exchange": "NMS",
        "exchange_name": "Nasdaq",
        "currency": "USD",
        "sector": "8",
        "sector_name": "Technology",
        "industry": "Consumer Electronics",
        "country": "United States",
        "is_tradable": True,
        "session_profile": "continuous",
        "coverage_tier": 1,
        "bid": Decimal("180.00"),
        "ask": Decimal("180.05"),
        "last": Decimal("180.02"),
    }
    conn = _make_conn(row=row)

    _install_conn(conn)
    try:
        resp = client.get("/instruments/aapl/summary")  # case-insensitive
    finally:
        _clear_conn()

    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["identity"]["display_name"] == "Apple Inc."
    assert body["identity"]["symbol"] == "AAPL"
    # #1599: raw `sector` keeps the eToro numeric id (provider contract);
    # `sector_name` carries the resolved label the FE renders.
    assert body["identity"]["sector"] == "8"
    assert body["identity"]["sector_name"] == "Technology"
    assert body["identity"]["industry"] == "Consumer Electronics"


def test_sec_path_populates_key_stats() -> None:
    """#3942/#3943: the ratios and the dividend yield are the
    ``instrument_valuation`` columns passed through unchanged, never
    re-derived from price / snapshot / a single period / per-share DPS."""
    from app.api.instruments import _build_local_stats

    valuation = {
        "pe_ratio": Decimal("30"),
        "pb_ratio": Decimal("26.25"),
        "roe": Decimal("0.3469"),
        "roa": Decimal("0.0712"),
        "debt_to_equity": Decimal("1.5"),
        "dividend_yield": Decimal("0.5"),
    }
    stats = _build_local_stats(valuation)
    assert stats is not None
    assert stats.pe_ratio == Decimal("30")
    assert stats.pb_ratio == Decimal("26.25")
    assert stats.roe == Decimal("0.3469")
    assert stats.roa == Decimal("0.0712")
    assert stats.debt_to_equity == Decimal("1.5")
    assert stats.dividend_yield == Decimal("0.5")
    assert stats.field_source is not None
    assert stats.field_source["pe_ratio"] == "sec_xbrl"
    assert stats.field_source["dividend_yield"] == "sec_xbrl"
    # Fields the SEC pipeline doesn't yet derive — surfaced as
    # unavailable, never silently filled from elsewhere.
    assert stats.payout_ratio is None
    assert stats.field_source["payout_ratio"] == "unavailable"
    assert stats.revenue_growth_yoy is None
    assert stats.earnings_growth_yoy is None


def test_summary_market_cap_uses_pit_snapshot_and_surfaces_its_basis(client: TestClient) -> None:
    """The identity cap is the valuation view's effective-count result, not a quote product."""
    from datetime import date

    from app.api.instruments import ValuationMarketCap

    row = {
        "instrument_id": 1234,
        "symbol": "SPLT",
        "company_name": "Split Co",
        "exchange": "NYSE",
        "exchange_name": "NYSE",
        "currency": "USD",
        "sector": None,
        "sector_name": None,
        "industry": None,
        "country": "United States",
        "is_tradable": True,
        "session_profile": "us_equity",
        "coverage_tier": 2,
        "bid": Decimal("100"),
        "ask": Decimal("100.10"),
        "last": Decimal("100.05"),
    }
    conn = _make_conn(row=row)
    _install_conn(conn)
    cap = ValuationMarketCap(
        value=Decimal("5000000000"),
        session=date(2026, 10, 20),
        reason=None,
    )
    try:
        with (
            patch("app.api.instruments._has_sec_cik", return_value=True),
            patch("app.api.instruments._fetch_valuation_market_cap", return_value=cap),
            patch("app.api.instruments._fetch_valuation_ratios", return_value={}),
        ):
            resp = client.get("/instruments/SPLT/summary")
    finally:
        _clear_conn()

    assert resp.status_code == 200, resp.text
    identity = resp.json()["identity"]
    assert identity["market_cap"] == "5000000000"
    assert identity["market_cap_as_of"] == "2026-10-20"
    assert identity["market_cap_reason"] is None


def test_summary_market_cap_surfaces_pit_refusal(client: TestClient) -> None:
    """A valuation-view refusal remains visible instead of falling back to a raw product."""
    from app.api.instruments import ValuationMarketCap

    row = {
        "instrument_id": 1234,
        "symbol": "REFUSED",
        "company_name": "Refused Co",
        "exchange": "NYSE",
        "exchange_name": "NYSE",
        "currency": "USD",
        "sector": None,
        "sector_name": None,
        "industry": None,
        "country": "United States",
        "is_tradable": True,
        "session_profile": "us_equity",
        "coverage_tier": 2,
        "bid": Decimal("100"),
        "ask": Decimal("100.10"),
        "last": Decimal("100.05"),
    }
    conn = _make_conn(row=row)
    _install_conn(conn)
    try:
        with (
            patch("app.api.instruments._has_sec_cik", return_value=True),
            patch(
                "app.api.instruments._fetch_valuation_market_cap",
                return_value=ValuationMarketCap(value=None, session=None, reason="basis_stale"),
            ),
            patch("app.api.instruments._fetch_valuation_ratios", return_value={}),
        ):
            resp = client.get("/instruments/REFUSED/summary")
    finally:
        _clear_conn()

    assert resp.status_code == 200, resp.text
    identity = resp.json()["identity"]
    assert identity["market_cap"] is None
    assert identity["market_cap_as_of"] is None
    assert identity["market_cap_reason"] == "basis_stale"


@pytest.mark.parametrize(
    ("has_sec_cik", "valuation_market_cap", "expected_reason"),
    [
        (False, None, "no_sec_cik"),
        (True, None, "no_valuation_row"),
    ],
)
def test_summary_market_cap_marks_uncovered_basis(
    client: TestClient,
    has_sec_cik: bool,
    valuation_market_cap: object,
    expected_reason: str,
) -> None:
    """A missing view basis is explicit; the summary never rebuilds a raw cap."""
    row = {
        "instrument_id": 1234,
        "symbol": "UNAVAILABLE",
        "company_name": "Unavailable Co",
        "exchange": "NYSE",
        "exchange_name": "NYSE",
        "currency": "USD",
        "sector": None,
        "sector_name": None,
        "industry": None,
        "country": "United States",
        "is_tradable": True,
        "session_profile": "us_equity",
        "coverage_tier": 2,
        "bid": Decimal("100"),
        "ask": Decimal("100.10"),
        "last": Decimal("100.05"),
    }
    conn = _make_conn(row=row)
    _install_conn(conn)
    try:
        with (
            patch("app.api.instruments._has_sec_cik", return_value=has_sec_cik),
            patch("app.api.instruments._fetch_valuation_market_cap", return_value=valuation_market_cap),
            patch("app.api.instruments._fetch_valuation_ratios", return_value={}),
        ):
            resp = client.get("/instruments/UNAVAILABLE/summary")
    finally:
        _clear_conn()

    assert resp.status_code == 200, resp.text
    identity = resp.json()["identity"]
    assert identity["market_cap"] is None
    assert identity["market_cap_as_of"] is None
    assert identity["market_cap_reason"] == expected_reason


def test_summary_keeps_class_market_value_alongside_pit_cap(client: TestClient) -> None:
    """The per-class value remains available without replacing the PIT cap."""
    from datetime import date

    from app.api.instruments import ValuationMarketCap
    from app.services.xbrl_derived_stats import MarketCapResolution

    row = {
        "instrument_id": 1234,
        "symbol": "CLASS",
        "company_name": "Class Co",
        "exchange": "NYSE",
        "exchange_name": "NYSE",
        "currency": "USD",
        "sector": None,
        "sector_name": None,
        "industry": None,
        "country": "United States",
        "is_tradable": True,
        "session_profile": "us_equity",
        "coverage_tier": 2,
        "bid": Decimal("100"),
        "ask": Decimal("100.10"),
        "last": Decimal("100.05"),
    }
    conn = _make_conn(row=row)
    _install_conn(conn)
    try:
        with (
            patch("app.api.instruments._has_sec_cik", return_value=True),
            patch(
                "app.api.instruments._fetch_valuation_market_cap",
                return_value=ValuationMarketCap(Decimal("5000000000"), date(2026, 10, 20), None),
            ),
            patch("app.api.instruments._fetch_valuation_ratios", return_value={}),
            patch(
                "app.services.xbrl_derived_stats.resolve_market_cap_basis",
                return_value=MarketCapResolution(
                    basis="total_company",
                    class_market_value=Decimal("2000000000"),
                ),
            ),
        ):
            resp = client.get("/instruments/CLASS/summary")
    finally:
        _clear_conn()

    assert resp.status_code == 200, resp.text
    identity = resp.json()["identity"]
    assert identity["market_cap"] == "5000000000"
    assert identity["class_market_value"] == "2000000000"


def test_refused_view_ratio_stays_null() -> None:
    """#3942/#3943: a ratio the view refuses (NULL: a refused PIT cap, stale
    equity, no complete TTM) is ``unavailable`` here too — the summary
    does not fill it from another formula."""
    from app.api.instruments import _build_local_stats

    valuation: dict[str, Decimal | None] = {
        "pe_ratio": None,
        "pb_ratio": None,
        "roe": None,
        "roa": None,
        "debt_to_equity": Decimal("0.4"),
        "dividend_yield": None,
    }
    stats = _build_local_stats(valuation)
    assert stats is not None
    assert stats.field_source is not None
    for field in ("pe_ratio", "pb_ratio", "roe", "roa", "dividend_yield"):
        assert getattr(stats, field) is None
        assert stats.field_source[field] == "unavailable"
    assert stats.debt_to_equity == Decimal("0.4")


def test_empty_input_returns_none() -> None:
    """No view ratios → no stats block rather than an all-null shell."""
    from app.api.instruments import _build_local_stats

    assert _build_local_stats({}) is None
    assert _build_local_stats({"pe_ratio": None, "roe": None, "dividend_yield": None}) is None


def test_id_override_pinned_lookup(client: TestClient) -> None:
    """?id=<n> pins the lookup to a specific instrument_id when a
    symbol collides across exchanges. The server still verifies the
    pinned id's symbol matches the path symbol."""
    row = {
        "instrument_id": 12220,
        "symbol": "BTC.US",
        "company_name": "Grayscale Bitcoin Mini Trust",
        "exchange": "5",
        "exchange_name": "NYSE",
        "currency": "USD",
        # #1599: prove the ?id= lookup branch also carries the resolved
        # sector_name (raw eToro id preserved, name resolved via the join).
        "sector": "4",
        "sector_name": "Financial",
        "industry": None,
        "country": "United States",
        "is_tradable": True,
        "session_profile": "us_equity",
        "coverage_tier": 3,
        "bid": Decimal("34.30"),
        "ask": Decimal("34.40"),
        "last": Decimal("34.37"),
    }
    conn = _make_conn(row=row)
    _install_conn(conn)
    try:
        resp = client.get("/instruments/BTC.US/summary?id=12220")
    finally:
        _clear_conn()
    assert resp.status_code == 200, resp.text
    assert resp.json()["instrument_id"] == 12220
    # id-branch SELECT carries the resolved sector_name (#1599).
    assert resp.json()["identity"]["sector"] == "4"
    assert resp.json()["identity"]["sector_name"] == "Financial"


def test_id_override_symbol_mismatch_returns_404(client: TestClient) -> None:
    """?id=<n> pinned to an instrument whose symbol does not match
    the path returns 404 — never silently surfaces a wrong-instrument
    response (regression guard for the #316 spec §2 contract)."""
    # The DB query has WHERE i.instrument_id = %(id)s AND UPPER(symbol) = %(symbol)s,
    # so a mismatch yields no row → handler raises 404.
    conn = _make_conn(row=None)
    _install_conn(conn)
    try:
        resp = client.get("/instruments/BTC/summary?id=12220")
    finally:
        _clear_conn()
    assert resp.status_code == 404


def test_per_share_summary_yield_is_never_published(client: TestClient) -> None:
    """#3943: the summary's dividend yield is ``instrument_valuation``'s. A
    per-share ``ttm_yield_pct`` on the dividend summary (FMBH 196.6% against
    the view's 1.85% on 2026-10-21) is not a fallback when the view has no row
    or refuses it (an FPI ADR/ADS cap, #1939, among the refusals)."""
    row = {
        "instrument_id": 1234,
        "symbol": "DIV",
        "company_name": "Dividend Co",
        "exchange": "NYSE",
        "exchange_name": "NYSE",
        "currency": "USD",
        "sector": None,
        "sector_name": None,
        "industry": None,
        "country": "United States",
        "is_tradable": True,
        "session_profile": "continuous",
        "coverage_tier": 2,
        "bid": Decimal("50"),
        "ask": Decimal("50.10"),
        "last": Decimal("50.05"),
    }
    conn = _make_conn(row=row)
    _install_conn(conn)

    from app.services.dividends import DividendSummary

    div_summary = DividendSummary(
        has_dividend=True,
        ttm_dps=None,
        ttm_dividends_paid=None,
        ttm_yield_pct=Decimal("3.50"),
        latest_dps=None,
        latest_dividend_at=None,
        dividend_streak_q=4,
        dividend_currency="USD",
    )
    with (
        patch("app.services.dividends.get_dividend_summary", return_value=div_summary),
        patch("app.api.instruments._has_sec_cik", return_value=True),
        patch("app.api.instruments._fetch_valuation_ratios", return_value={"dividend_yield": None}),
    ):
        try:
            resp = client.get("/instruments/DIV/summary")
        finally:
            _clear_conn()

    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["key_stats"] is None
    assert body["source"]["key_stats"] == "unavailable"


def test_no_sec_cik_publishes_no_key_stats(client: TestClient) -> None:
    """#3943 removed the block-level ``use_local_sec`` condition; the SEC-CIK
    gate is now the one on the view read. An instrument without a primary CIK
    never reads the view, so no key stats publish even if the view would
    return ratios for it."""
    row = {
        "instrument_id": 1236,
        "symbol": "NOCIK",
        "company_name": "No CIK Co",
        "exchange": "NYSE",
        "exchange_name": "NYSE",
        "currency": "USD",
        "sector": None,
        "sector_name": None,
        "industry": None,
        "country": None,
        "is_tradable": True,
        "session_profile": "continuous",
        "coverage_tier": 2,
        "bid": Decimal("50"),
        "ask": Decimal("50.10"),
        "last": Decimal("50.05"),
    }
    conn = _make_conn(row=row)
    _install_conn(conn)
    with (
        patch("app.api.instruments._has_sec_cik", return_value=False),
        patch(
            "app.api.instruments._fetch_valuation_ratios",
            return_value={"pe_ratio": Decimal("30"), "dividend_yield": Decimal("2")},
        ) as fetch,
    ):
        try:
            resp = client.get("/instruments/NOCIK/summary")
        finally:
            _clear_conn()

    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["key_stats"] is None
    assert body["source"]["key_stats"] == "unavailable"
    fetch.assert_not_called()


# ---------------------------------------------------------------------------
# #819 — canonical_symbol redirect surface
# ---------------------------------------------------------------------------


def test_canonical_symbol_surfaced_for_rth_variant(client: TestClient) -> None:
    """#819: when the instrument row has a populated
    ``canonical_instrument_id`` (e.g. ``AAPL.RTH`` -> ``AAPL``), the
    summary response carries the canonical symbol so the frontend can
    redirect. The variant itself has no SEC coverage, so key stats /
    market cap stay null — but the canonical_symbol is the only
    operator-visible signal needed to drive the redirect."""
    row = {
        "instrument_id": 8754,
        "symbol": "AAPL.RTH",
        "company_name": "Apple (RTH)",
        "exchange": "33",
        "exchange_name": "Regular Trading Hours - RTH",
        "currency": None,
        "sector": None,
        "sector_name": None,
        "industry": None,
        "country": None,
        "is_tradable": True,
        "session_profile": "us_equity_rth",
        "coverage_tier": None,
        "bid": None,
        "ask": None,
        "last": None,
        # The canonical row's symbol surfaces via the LEFT JOIN.
        "canonical_symbol": "AAPL",
    }
    conn = _make_conn(row=row)
    _install_conn(conn)
    try:
        resp = client.get("/instruments/AAPL.RTH/summary")
    finally:
        _clear_conn()

    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["identity"]["symbol"] == "AAPL.RTH"
    assert body["identity"]["canonical_symbol"] == "AAPL"


def test_canonical_symbol_null_for_canonical_instrument(client: TestClient) -> None:
    """#819: a canonical row carries ``canonical_symbol=None`` so the
    frontend renders the page in place rather than redirect-looping."""
    row = {
        "instrument_id": 1001,
        "symbol": "AAPL",
        "company_name": "Apple Inc",
        "exchange": "4",
        "exchange_name": "Nasdaq",
        "currency": "USD",
        "sector": "8",  # eToro numeric industry id (provider contract)
        "sector_name": "Technology",
        "industry": "Consumer Electronics",
        "country": "US",
        "is_tradable": True,
        "session_profile": "us_equity",
        "coverage_tier": 1,
        "bid": None,
        "ask": None,
        "last": Decimal("180.00"),
        "canonical_symbol": None,
    }
    conn = _make_conn(row=row)
    _install_conn(conn)
    try:
        resp = client.get("/instruments/AAPL/summary")
    finally:
        _clear_conn()

    assert resp.status_code == 200, resp.text
    assert resp.json()["identity"]["canonical_symbol"] is None


def test_price_native_primary_with_display_companion(client: TestClient) -> None:
    """#1906 (operator decision 2026-07-04): price.current / price.currency
    stay NATIVE (the tradable number, primary in the header), and the
    FX-converted display-currency worth rides along as a secondary companion
    in display_current / display_currency. identity.currency also stays
    NATIVE (the #1845 chart-axis contract)."""
    row = {
        "instrument_id": 1699,
        "symbol": "GME",
        "company_name": "GameStop Corp",
        "exchange": "4",
        "exchange_name": "Nasdaq",
        "currency": "USD",
        "sector": None,
        "sector_name": None,
        "industry": None,
        "country": "US",
        "is_tradable": True,
        "session_profile": "us_equity",
        "coverage_tier": 1,
        "bid": None,
        "ask": None,
        "last": Decimal("100.00"),
    }
    conn = _make_conn(row=row)
    gbp_config = RuntimeConfig(
        enable_auto_trading=False,
        enable_live_trading=False,
        display_currency="GBP",
        llm_provider="openai_compatible",
        llm_base_url="http://localhost:11434/v1",
        llm_model_writer="qwen3:14b",
        llm_model_critic="qwen3:14b",
        updated_at=_NOW,
        updated_by="test",
        reason="test",
    )
    _install_conn(conn)
    try:
        with (
            patch("app.api.instruments.get_runtime_config", return_value=gbp_config),
            patch(
                "app.api.instruments.load_live_fx_rates",
                return_value={("USD", "GBP"): Decimal("0.78")},
            ),
        ):
            resp = client.get("/instruments/GME/summary")
    finally:
        _clear_conn()

    assert resp.status_code == 200, resp.text
    body = resp.json()
    # Native primary — the tradable number.
    assert body["price"]["current"] == "100.0"
    assert body["price"]["currency"] == "USD"
    # Display companion: 100.0 USD * 0.78 = 78.000 GBP (Decimal mult, no rounding).
    assert body["price"]["display_current"] == "78.000"
    assert body["price"]["display_currency"] == "GBP"
    # identity.currency stays NATIVE — the price chart's axis (#1845).
    assert body["identity"]["currency"] == "USD"


def test_price_companion_null_when_fx_rate_missing(client: TestClient) -> None:
    """No FX rate available: native price + native currency label stand alone
    and the display companion is null (never a converted number under a
    display-currency label; the header simply shows native only)."""
    row = {
        "instrument_id": 1699,
        "symbol": "GME",
        "company_name": "GameStop Corp",
        "exchange": "4",
        "exchange_name": "Nasdaq",
        "currency": "USD",
        "sector": None,
        "sector_name": None,
        "industry": None,
        "country": "US",
        "is_tradable": True,
        "session_profile": "us_equity",
        "coverage_tier": 1,
        "bid": None,
        "ask": None,
        "last": Decimal("100.00"),
    }
    conn = _make_conn(row=row)
    gbp_config = RuntimeConfig(
        enable_auto_trading=False,
        enable_live_trading=False,
        display_currency="GBP",
        llm_provider="openai_compatible",
        llm_base_url="http://localhost:11434/v1",
        llm_model_writer="qwen3:14b",
        llm_model_critic="qwen3:14b",
        updated_at=_NOW,
        updated_by="test",
        reason="test",
    )
    _install_conn(conn)
    try:
        with (
            patch("app.api.instruments.get_runtime_config", return_value=gbp_config),
            patch("app.api.instruments.load_live_fx_rates", return_value={}),
        ):
            resp = client.get("/instruments/GME/summary")
    finally:
        _clear_conn()

    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["price"]["current"] == "100.0"
    assert body["price"]["currency"] == "USD"
    assert body["price"]["display_current"] is None
    assert body["price"]["display_currency"] is None
