"""Tests for app.services.fx_live (#281): live display FX from eToro FX quotes.

Pure resolution is unit-tested; the SQL read of ``quotes`` for FX instruments
and the display-loader overlay are integration-tested against ``ebull_test``.
"""

from __future__ import annotations

import importlib
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import psycopg
import pytest

from app.services import fx
from app.services.etoro_websocket import fetch_watched_instrument_ids
from app.services.fx import FxRateNotFound
from app.services.fx_live import (
    REQUIRED_FX_SYMBOLS,
    _load_direct_pairs,
    complete_via_usd,
    get_live_rate,
    load_etoro_fx_pairs,
    missing_required_symbols,
    missing_symbols,
    overlay_live_rates,
    required_fx_instruments,
)

NOW = datetime(2026, 12, 4, 12, 0, tzinfo=UTC)


class TestCompleteViaUsd:
    def test_usd_cross_added_between_two_usd_quoted_currencies(self) -> None:
        # GBPUSD = 1.25 (USD per GBP), EURUSD = 1.10.
        rates = complete_via_usd({("GBP", "USD"): Decimal("1.25"), ("EUR", "USD"): Decimal("1.10")})
        # GBP -> EUR = 1.25 / 1.10
        assert rates[("GBP", "EUR")] == Decimal("1.25") / Decimal("1.10")
        assert rates[("EUR", "GBP")] == Decimal("1.10") / Decimal("1.25")

    def test_direct_quote_is_not_overwritten_by_cross(self) -> None:
        rates = complete_via_usd(
            {
                ("GBP", "USD"): Decimal("1.25"),
                ("EUR", "USD"): Decimal("1.10"),
                ("EUR", "GBP"): Decimal("0.9"),
            }
        )
        assert rates[("EUR", "GBP")] == Decimal("0.9")

    def test_usd_base_pair_is_normalised(self) -> None:
        # USDCAD = 1.35 (CAD per USD) means CAD -> USD is 1/1.35.
        rates = complete_via_usd({("USD", "CAD"): Decimal("1.35"), ("EUR", "USD"): Decimal("1.10")})
        assert rates[("CAD", "USD")] == Decimal(1) / Decimal("1.35")
        assert rates[("EUR", "CAD")] == Decimal("1.10") / (Decimal(1) / Decimal("1.35"))


@pytest.mark.integration
class TestDb:
    def _seed(
        self,
        conn: psycopg.Connection[tuple],
        quotes: dict[str, tuple[str, str, datetime]],
    ) -> None:
        with conn.cursor() as cur:
            cur.execute("INSERT INTO exchanges (exchange_id, asset_class) VALUES ('fxtest', 'fx')")
            for i, (symbol, (bid, ask, at)) in enumerate(quotes.items(), start=9100):
                cur.execute(
                    "INSERT INTO instruments (instrument_id, symbol, company_name, exchange, is_tradable) "
                    "VALUES (%s, %s, %s, 'fxtest', TRUE)",
                    (i, symbol, symbol),
                )
                cur.execute(
                    "INSERT INTO quotes (instrument_id, quoted_at, bid, ask) VALUES (%s, %s, %s, %s)",
                    (i, at, bid, ask),
                )
        conn.commit()

    def test_get_live_rate_direct_inverse_and_usd_cross(self, ebull_test_conn: psycopg.Connection[tuple]) -> None:
        self._seed(
            ebull_test_conn,
            {
                "GBPUSD": ("1.2400", "1.2600", NOW),
                "EURUSD": ("1.0900", "1.1100", NOW),
            },
        )
        # mid GBPUSD = 1.25, EURUSD = 1.10
        assert get_live_rate(ebull_test_conn, "GBP", "USD", now=NOW) == Decimal("1.25")
        assert get_live_rate(ebull_test_conn, "USD", "GBP", now=NOW) == Decimal(1) / Decimal("1.25")
        # EURGBP is not seeded: cross through USD.
        assert get_live_rate(ebull_test_conn, "EUR", "GBP", now=NOW) == Decimal("1.10") / Decimal("1.25")
        # minor units resolve through the major currency.
        assert get_live_rate(ebull_test_conn, "GBX", "USD", now=NOW) == Decimal("0.0125")
        assert get_live_rate(ebull_test_conn, "USD", "USD", now=NOW) == Decimal(1)

    def test_missing_pair_raises(self, ebull_test_conn: psycopg.Connection[tuple]) -> None:
        self._seed(ebull_test_conn, {"GBPUSD": ("1.24", "1.26", NOW)})
        with pytest.raises(FxRateNotFound):
            get_live_rate(ebull_test_conn, "EUR", "GBP", now=NOW)

    def test_stale_quote_is_ignored(self, ebull_test_conn: psycopg.Connection[tuple]) -> None:
        self._seed(ebull_test_conn, {"GBPUSD": ("1.24", "1.26", NOW - timedelta(days=10))})
        with pytest.raises(FxRateNotFound):
            get_live_rate(ebull_test_conn, "GBP", "USD", now=NOW)

    def test_display_loader_overlays_etoro_over_frankfurter_with_fallback(
        self, ebull_test_conn: psycopg.Connection[tuple]
    ) -> None:
        # Frankfurter rows: USD->GBP 0.80, USD->EUR 0.92, USD->JPY 150.
        with ebull_test_conn.cursor() as cur:
            cur.execute(
                "INSERT INTO live_fx_rates (from_currency, to_currency, rate, quoted_at) VALUES "
                "('USD','GBP',0.80,%s), ('USD','EUR',0.92,%s), ('USD','JPY',150,%s)",
                (NOW, NOW, NOW),
            )
        # eToro: fresh GBPUSD only; EURUSD quote is stale -> Frankfurter stays.
        self._seed(
            ebull_test_conn,
            {
                "GBPUSD": ("1.2400", "1.2600", datetime.now(UTC)),
                "EURUSD": ("1.0", "1.0", datetime.now(UTC) - timedelta(days=10)),
            },
        )
        rates = fx.load_live_fx_rates(ebull_test_conn)
        assert rates[("USD", "GBP")] == Decimal(1) / Decimal("1.25")  # eToro
        assert rates[("USD", "EUR")] == Decimal("0.92")  # Frankfurter fallback
        assert rates[("USD", "JPY")] == Decimal("150")
        meta = fx.load_live_fx_rates_with_metadata(ebull_test_conn)
        assert meta[("USD", "GBP")]["rate"] == Decimal(1) / Decimal("1.25")
        assert meta[("USD", "EUR")]["rate"] == Decimal("0.92")
        # GBP -> USD display conversion now resolves via the eToro direct pair.
        assert fx.convert(Decimal(100), "GBP", "USD", rates) == Decimal(100) * Decimal("1.25")

    def test_cross_does_not_replace_frankfurter_row(self, ebull_test_conn: psycopg.Connection[tuple]) -> None:
        with ebull_test_conn.cursor() as cur:
            cur.execute(
                "INSERT INTO live_fx_rates (from_currency, to_currency, rate, quoted_at) VALUES ('GBP','EUR',1.15,%s)",
                (NOW,),
            )
        now = datetime.now(UTC)
        self._seed(ebull_test_conn, {"GBPUSD": ("1.25", "1.25", now), "EURUSD": ("1.10", "1.10", now)})
        rates = fx.load_live_fx_rates(ebull_test_conn)
        assert rates[("GBP", "EUR")] == Decimal("1.15")  # cross not laid over Frankfurter
        assert rates[("GBP", "USD")] == Decimal("1.25")  # direct quote is

    def test_missing_required_symbols_and_watched_ids(self, ebull_test_conn: psycopg.Connection[tuple]) -> None:
        self._seed(ebull_test_conn, {"GBPUSD": ("1.24", "1.26", NOW), "AUDUSD": ("0.6", "0.7", NOW)})
        assert missing_required_symbols(ebull_test_conn) == sorted(set(REQUIRED_FX_SYMBOLS) - {"GBPUSD"})
        # Only the required FX pairs are subscribed, not every FX instrument.
        assert fetch_watched_instrument_ids(ebull_test_conn) == [9100]


class TestScope:
    """Tax and trade paths must not be routed through the eToro live rate."""

    @pytest.mark.parametrize(
        "module",
        ["app.services.tax_fx", "app.services.budget", "app.services.execution_guard", "app.services.order_client"],
    )
    def test_module_does_not_use_fx_live(self, module: str) -> None:
        mod = importlib.import_module(module)
        source = Path(mod.__file__ or "").read_text()
        assert source  # guards against a vacuous pass on an unreadable module
        assert "fx_live" not in source


class TestPreloadedPairs:
    def test_get_live_rate_uses_preloaded_pairs_without_reading_the_db(self) -> None:
        pairs = {("GBP", "USD"): (Decimal("1.25"), NOW), ("USD", "GBP"): (Decimal(1) / Decimal("1.25"), NOW)}

        class _NoDb:
            def execute(self, *a: object, **k: object) -> None:
                raise AssertionError("must not query when pairs are preloaded")

        assert get_live_rate(_NoDb(), "GBP", "USD", pairs=pairs) == Decimal("1.25")  # type: ignore[arg-type]
        with pytest.raises(FxRateNotFound):
            get_live_rate(_NoDb(), "GBP", "JPY", pairs=pairs)  # type: ignore[arg-type]


class _CountingConn:
    """Delegates to a real connection and counts ``execute`` calls."""

    def __init__(self, conn: psycopg.Connection[tuple]) -> None:
        self._conn = conn
        self.queries = 0

    def execute(self, *args: object, **kwargs: object) -> psycopg.Cursor[tuple]:
        self.queries += 1
        return self._conn.execute(*args, **kwargs)  # type: ignore[arg-type]


class TestQueryCountPerRequest:
    @pytest.mark.parametrize("n_positions", [1, 50])
    def test_rates_loaded_once_regardless_of_position_count(
        self, ebull_test_conn: psycopg.Connection[tuple], n_positions: int
    ) -> None:
        TestDb()._seed(ebull_test_conn, {"GBPUSD": ("1.24", "1.26", datetime.now(UTC))})
        counting = _CountingConn(ebull_test_conn)
        rates = fx.load_live_fx_rates(counting)  # type: ignore[arg-type]
        pairs = load_etoro_fx_pairs(counting)  # type: ignore[arg-type]
        loaded = counting.queries
        for _ in range(n_positions):
            fx.convert(Decimal(10), "GBP", "USD", rates)
            get_live_rate(counting, "GBP", "USD", pairs=pairs)  # type: ignore[arg-type]
        assert counting.queries == loaded  # per-position work adds no queries
        assert loaded == 3  # live_fx_rates + eToro quotes (overlay) + eToro quotes (pairs)

    def test_overlay_reuses_preloaded_direct_pairs(self, ebull_test_conn: psycopg.Connection[tuple]) -> None:
        TestDb()._seed(ebull_test_conn, {"GBPUSD": ("1.24", "1.26", datetime.now(UTC))})
        counting = _CountingConn(ebull_test_conn)
        direct = _load_direct_pairs(counting)  # type: ignore[arg-type]
        before = counting.queries
        out = overlay_live_rates(counting, {}, direct=direct)  # type: ignore[arg-type]
        assert counting.queries == before  # no second quotes read
        assert out[("GBP", "USD")]["rate"] == Decimal("1.25")

    def test_one_selector_feeds_subscription_and_warning(self, ebull_test_conn: psycopg.Connection[tuple]) -> None:
        TestDb()._seed(ebull_test_conn, {"GBPUSD": ("1.24", "1.26", datetime.now(UTC))})
        found = required_fx_instruments(ebull_test_conn)
        # One selector read feeds both the subscription list and the missing-pair warning.
        assert found == [(9100, "GBPUSD")]
        assert fetch_watched_instrument_ids(ebull_test_conn, fx_instruments=found) == [9100]
        assert fetch_watched_instrument_ids(ebull_test_conn) == [9100]
        assert missing_symbols(found) == sorted(set(REQUIRED_FX_SYMBOLS) - {"GBPUSD"})
