"""#189 Track 2: discovery parsing, search walk and the provider's two new reads (no DB)."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import httpx
import pytest

from app.providers.implementations import etoro_social
from app.providers.implementations.etoro_social import (
    GAIN_PATH,
    SEARCH_PEOPLE_PATH,
    EtoroSocialProvider,
    SocialResponse,
)
from app.services.copy_trader_discovery import (
    DISCOVERY_PERIOD,
    MAX_SEARCH_PAGES,
    SEARCH_PAGE_SIZE,
    parse_search_item,
    walk_search,
)

T0 = datetime(2026, 12, 6, 22, 37, tzinfo=UTC)


def _item(cid: int, **extra: Any) -> dict[str, Any]:
    return {"customerId": cid, "userName": f"u{cid}", "riskScore": 3, "copiers": 100, "gain": 12.5, **extra}


class _Search:
    def __init__(self, pages: list[list[dict[str, Any]]], total: int) -> None:
        self.pages, self.total = pages, total
        self.params: list[dict[str, Any]] = []

    def search_people(self, params: dict[str, str | int | bool], page: int) -> SocialResponse:
        self.params.append(dict(params))
        items = self.pages[page - 1] if page <= len(self.pages) else []
        return SocialResponse(200, {"totalItems": self.total, "items": items}, T0)

    def get_gain(self, username: str) -> SocialResponse:  # pragma: no cover
        raise AssertionError


def test_parse_item_reads_identity_and_stats() -> None:
    trader = parse_search_item(_item(7, countryId=219, popularInvestor=True, copiersGain=4.5, peakToValley=-9.0))
    assert (trader.cid, trader.username, trader.country_id, trader.popular_investor) == (7, "u7", 219, True)
    assert trader.stats["copiers"] == 100
    assert trader.metrics.peak_to_valley == -9.0


def test_parse_item_rejects_missing_identity() -> None:
    with pytest.raises(ValueError):
        parse_search_item({"userName": "x"})
    with pytest.raises(ValueError):
        parse_search_item("nope")


def test_walk_search_pages_until_total_and_dedupes() -> None:
    first = [_item(i) for i in range(SEARCH_PAGE_SIZE)]
    second = [_item(0), _item(1000)]
    source = _Search([first, second], total=SEARCH_PAGE_SIZE + 2)
    traders = walk_search(source)
    assert len(traders) == SEARCH_PAGE_SIZE + 1
    assert len(source.params) == 2
    assert source.params[0]["period"] == DISCOVERY_PERIOD
    assert source.params[0]["popularInvestor"] is True


def test_walk_search_stops_on_empty_page() -> None:
    source = _Search([[_item(1)]], total=10_000)
    assert [t.cid for t in walk_search(source)] == [1]


def test_walk_search_refuses_runaway_pagination() -> None:
    full = [[_item(p * SEARCH_PAGE_SIZE + i) for i in range(SEARCH_PAGE_SIZE)] for p in range(MAX_SEARCH_PAGES + 1)]
    with pytest.raises(ValueError):
        walk_search(_Search(full, total=10**9))


def test_walk_search_malformed_body() -> None:
    class Bad(_Search):
        def search_people(self, params: dict[str, str | int | bool], page: int) -> SocialResponse:
            return SocialResponse(200, {"nope": []}, T0)

    with pytest.raises(ValueError):
        walk_search(Bad([], 0))


def test_provider_search_and_gain_requests(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json={"items": [], "totalItems": 0, "monthly": [], "yearly": []})

    monkeypatch.setattr(etoro_social, "_ETORO_SOCIAL_INTERVAL_S", 0.0)
    with EtoroSocialProvider(api_key="k", user_key="u") as provider:
        provider._client = httpx.Client(base_url="https://x.test", transport=httpx.MockTransport(handler))
        provider._http_rankings._client = provider._client  # type: ignore[attr-defined]
        provider.search_people({"period": "OneYearAgo", "popularInvestor": True}, 2)
        provider.get_gain("a b")
    assert seen[0].url.path == SEARCH_PEOPLE_PATH
    assert seen[0].url.params["page"] == "2"
    assert seen[0].url.params["period"] == "OneYearAgo"
    assert seen[1].url.path == GAIN_PATH.format(username="a b")
