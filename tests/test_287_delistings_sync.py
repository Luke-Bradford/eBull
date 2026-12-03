"""Daily delistings thin pass (#287).

The weekly universe sync leaves a delisted instrument ``is_tradable = TRUE``
for up to six days. ``daily_delistings_sync`` asks eToro's search endpoint for
only the delisted rows and flips them locally.
"""

from __future__ import annotations

from typing import Any
from unittest.mock import MagicMock

import psycopg
import pytest

from app.providers.implementations.etoro import EtoroMarketDataProvider
from app.services.delistings import DelistingsSanityError, sync_delistings
from tests.fixtures.ebull_test_db import ebull_test_conn  # noqa: F401 — fixture re-export


def _resp(payload: dict[str, Any]) -> MagicMock:
    response = MagicMock()
    response.raise_for_status = MagicMock()
    response.json.return_value = payload
    return response


class TestProviderDelistedIds:
    def test_requests_delisted_filter_and_keeps_only_rows_flagged_delisted(self) -> None:
        # Rows that do not carry isDelisted=true (filter ignored upstream,
        # field absent) must never be returned, or an ignored filter would
        # deactivate the whole universe.
        response = _resp(
            {
                "page": 1,
                "pageSize": 10_000,
                "totalItems": 4,
                "items": [
                    {"instrumentId": 11, "isDelisted": True},
                    {"instrumentId": 12, "isDelisted": False},
                    {"instrumentId": 13},
                    {"instrumentId": 14, "isDelisted": True},
                ],
            }
        )
        with EtoroMarketDataProvider(api_key="k", user_key="u") as provider:
            provider._http = MagicMock()
            provider._http.get.return_value = response
            ids = provider.get_delisted_instrument_ids()
            call = provider._http.get.call_args

        assert ids == [11, 14]
        assert call.args[0] == "/api/v1/market-data/search"
        assert call.kwargs["params"]["isDelisted"] == "true"
        assert "isDelisted" in call.kwargs["params"]["fields"]

    def test_fetches_every_reported_page(self) -> None:
        first = _resp(
            {
                "page": 1,
                "pageSize": 10_000,
                "totalItems": 10_001,
                "items": [{"instrumentId": i, "isDelisted": True} for i in range(1, 10_001)],
            }
        )
        second = _resp(
            {
                "page": 2,
                "pageSize": 10_000,
                "totalItems": 10_001,
                "items": [{"instrumentId": 10_001, "isDelisted": True}],
            }
        )
        with EtoroMarketDataProvider(api_key="k", user_key="u") as provider:
            provider._http = MagicMock()
            provider._http.get.side_effect = [first, second]
            ids = provider.get_delisted_instrument_ids()

        assert len(ids) == 10_001

    def test_refuses_total_drift_between_pages(self) -> None:
        first = _resp(
            {
                "page": 1,
                "pageSize": 10_000,
                "totalItems": 10_001,
                "items": [{"instrumentId": i, "isDelisted": True} for i in range(1, 10_001)],
            }
        )
        second = _resp({"page": 2, "pageSize": 10_000, "totalItems": 10_002, "items": []})
        with EtoroMarketDataProvider(api_key="k", user_key="u") as provider:
            provider._http = MagicMock()
            provider._http.get.side_effect = [first, second]
            with pytest.raises(ValueError, match="totalItems changed"):
                provider.get_delisted_instrument_ids()

    def test_refuses_incomplete_pagination(self) -> None:
        response = _resp({"page": 1, "pageSize": 10_000, "totalItems": 3, "items": []})
        with EtoroMarketDataProvider(api_key="k", user_key="u") as provider:
            provider._http = MagicMock()
            provider._http.get.return_value = response
            with pytest.raises(ValueError, match="pagination incomplete"):
                provider.get_delisted_instrument_ids()


class _FakeProvider:
    def __init__(self, ids: list[int]) -> None:
        self._ids = ids

    def get_delisted_instrument_ids(self) -> list[int]:
        return self._ids


def _seed(conn: psycopg.Connection[tuple[Any, ...]], iid: int, *, tradable: bool = True) -> None:
    conn.execute(
        """
        INSERT INTO instruments (instrument_id, symbol, company_name, exchange, currency, is_tradable)
        VALUES (%s, %s, %s, '4', 'USD', %s)
        """,
        (iid, f"T{iid}", f"T{iid} Inc", tradable),
    )


def _tradable(conn: psycopg.Connection[tuple[Any, ...]], iid: int) -> bool:
    row = conn.execute("SELECT is_tradable FROM instruments WHERE instrument_id = %s", (iid,)).fetchone()
    assert row is not None
    return bool(row[0])


@pytest.mark.integration
class TestSyncDelistings:
    def test_deactivates_only_returned_tradable_instruments(
        self,
        ebull_test_conn: psycopg.Connection[tuple[Any, ...]],  # noqa: F811
    ) -> None:
        conn = ebull_test_conn
        for iid in range(9_287_001, 9_287_021):
            _seed(conn, iid)
        _seed(conn, 9_287_100, tradable=False)

        # 9_287_999 is not local; 9_287_100 is already inactive.
        result = sync_delistings(_FakeProvider([9_287_001, 9_287_100, 9_287_999]), conn, max_fraction=1.0)

        assert result.deactivated == 1
        assert not _tradable(conn, 9_287_001)
        assert _tradable(conn, 9_287_002)

    def test_empty_result_is_a_noop(
        self,
        ebull_test_conn: psycopg.Connection[tuple[Any, ...]],  # noqa: F811
    ) -> None:
        conn = ebull_test_conn
        _seed(conn, 9_287_201)
        assert sync_delistings(_FakeProvider([]), conn).deactivated == 0
        assert _tradable(conn, 9_287_201)

    def test_empty_local_universe_is_a_logged_noop(
        self,
        ebull_test_conn: psycopg.Connection[tuple[Any, ...]],  # noqa: F811
    ) -> None:
        summary = sync_delistings(_FakeProvider([9_287_999]), ebull_test_conn)
        assert (summary.reported, summary.deactivated) == (1, 0)

    def test_single_real_delisting_on_a_small_universe_is_applied(
        self,
        ebull_test_conn: psycopg.Connection[tuple[Any, ...]],  # noqa: F811
    ) -> None:
        conn = ebull_test_conn
        for iid in (9_287_401, 9_287_402, 9_287_403):
            _seed(conn, iid)
        assert sync_delistings(_FakeProvider([9_287_401]), conn).deactivated == 1
        assert not _tradable(conn, 9_287_401)

    def test_refuses_implausibly_large_result_and_writes_nothing(
        self,
        ebull_test_conn: psycopg.Connection[tuple[Any, ...]],  # noqa: F811
    ) -> None:
        conn = ebull_test_conn
        ids = list(range(9_287_301, 9_287_321))
        for iid in ids:
            _seed(conn, iid)
        with pytest.raises(DelistingsSanityError):
            sync_delistings(_FakeProvider(ids), conn, max_fraction=0.05)
        assert all(_tradable(conn, iid) for iid in ids)


class TestJobRegistered:
    def test_scheduled_daily_with_invoker(self) -> None:
        from app.jobs.runtime import _INVOKERS
        from app.workers.scheduler import JOB_DAILY_DELISTINGS_SYNC, SCHEDULED_JOBS

        job = next(j for j in SCHEDULED_JOBS if j.name == JOB_DAILY_DELISTINGS_SYNC)
        assert JOB_DAILY_DELISTINGS_SYNC == "daily_delistings_sync"
        assert job.cadence.kind == "daily"
        assert JOB_DAILY_DELISTINGS_SYNC in _INVOKERS
