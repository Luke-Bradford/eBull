"""#201 social sentiment aggregation: pure parsing, maths and job wiring. No DB."""

from __future__ import annotations

from datetime import date
from typing import Any

import httpx
import pytest

from app.config import settings
from app.jobs.runtime import _INVOKERS, VALID_JOB_NAMES
from app.jobs.sources import source_for
from app.providers.implementations.finnhub_social import FinnhubSocialProvider
from app.providers.social_sentiment import SocialSentimentAccessDenied, SocialSentimentDay, SocialSentimentError
from app.services.social_sentiment import pct_split, volume_delta_7d
from app.workers import scheduler
from app.workers.scheduler import SCHEDULED_JOBS

PAYLOAD: dict[str, Any] = {
    "symbol": "GME",
    "reddit": [
        {"atTime": "2026-12-01 00:00:00", "mention": 10, "positiveMention": 6, "negativeMention": 2, "score": 0.4},
        {"atTime": "2026-12-01 12:00:00", "mention": 10, "positiveMention": 2, "negativeMention": 4, "score": -0.1},
        {"atTime": "2026-12-02 00:00:00", "mention": 5, "positiveMention": 0, "negativeMention": 0, "score": 0},
    ],
    "twitter": [
        {"atTime": "2026-12-01 00:00:00", "mention": 20, "positiveMention": 10, "negativeMention": 5},
    ],
}


def _provider(handler: Any) -> FinnhubSocialProvider:
    client = httpx.Client(transport=httpx.MockTransport(handler))
    return FinnhubSocialProvider(api_key="k", client=client)


def test_payload_is_aggregated_per_day_and_platform() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json=PAYLOAD)

    days = _provider(handler).get_daily("GME", date(2026, 12, 1), date(2026, 12, 2))
    assert seen[0].headers["X-Finnhub-Token"] == "k"
    assert "token" not in str(seen[0].url)
    assert days == [
        SocialSentimentDay(
            as_of_date=date(2026, 12, 1),
            reddit_mentions=20,
            twitter_mentions=20,
            positive_mentions=18,
            negative_mentions=11,
            raw={
                "totals": {
                    "reddit_mentions": 20,
                    "twitter_mentions": 20,
                    "positive_mentions": 18,
                    "negative_mentions": 11,
                },
                "buckets": {"reddit": PAYLOAD["reddit"][:2], "twitter": PAYLOAD["twitter"]},
            },
        ),
        SocialSentimentDay(
            as_of_date=date(2026, 12, 2),
            reddit_mentions=5,
            twitter_mentions=0,
            positive_mentions=0,
            negative_mentions=0,
            raw={
                "totals": {
                    "reddit_mentions": 5,
                    "twitter_mentions": 0,
                    "positive_mentions": 0,
                    "negative_mentions": 0,
                },
                "buckets": {"reddit": PAYLOAD["reddit"][2:], "twitter": []},
            },
        ),
    ]
    assert days[0].mention_count == 40


def test_raw_payload_keeps_source_rows_with_aggregates_only() -> None:
    provider = _provider(lambda r: httpx.Response(200, json=PAYLOAD))
    day = provider.get_daily("GME", date(2026, 12, 1), date(2026, 12, 2))[0]
    rows = [r for platform in day.raw["buckets"].values() for r in platform]
    assert rows == [*PAYLOAD["reddit"][:2], *PAYLOAD["twitter"]]
    # Finnhub rows carry a timestamp and numbers; no text field reaches storage.
    assert all(
        isinstance(v, (int, float, str)) and (k == "atTime" or not isinstance(v, str))
        for r in rows
        for k, v in r.items()
    )


@pytest.mark.parametrize("response", [httpx.Response(200, text="<html>oops</html>"), httpx.Response(200, json=[1])])
def test_unexpected_200_body_raises_provider_error(response: httpx.Response) -> None:
    with pytest.raises(SocialSentimentError):
        _provider(lambda r: response).get_daily("GME", date(2026, 12, 1), date(2026, 12, 2))


def test_days_outside_window_and_malformed_rows_are_dropped() -> None:
    payload = {
        "reddit": [
            {"atTime": "2026-11-01 00:00:00", "mention": 9},
            {"atTime": "garbage", "mention": 9},
            {"atTime": "2026-12-01 00:00:00", "mention": "x"},
            {"atTime": "2026-12-01 00:00:00", "mention": 3, "positiveMention": 1, "negativeMention": 1},
        ],
        "twitter": [],
    }
    days = _provider(lambda r: httpx.Response(200, json=payload)).get_daily("GME", date(2026, 12, 1), date(2026, 12, 2))
    assert [(d.as_of_date, d.mention_count) for d in days] == [(date(2026, 12, 1), 3)]


@pytest.mark.parametrize("status", [401, 403])
def test_plan_without_endpoint_raises_access_denied(status: int) -> None:
    provider = _provider(lambda r: httpx.Response(status, json={"error": "You don't have access to this resource."}))
    with pytest.raises(SocialSentimentAccessDenied):
        provider.get_daily("GME", date(2026, 12, 1), date(2026, 12, 2))


def test_other_http_errors_are_not_access_denied() -> None:
    provider = _provider(lambda r: httpx.Response(500))
    with pytest.raises(httpx.HTTPStatusError):
        provider.get_daily("GME", date(2026, 12, 1), date(2026, 12, 2))


def test_pct_split() -> None:
    assert pct_split(40, 18, 11) == (45.0, 27.5, 27.5)
    assert pct_split(0, 0, 0) == (None, None, None)
    # Provider rounding can make pos + neg exceed the total: clamp, never negative neutral.
    bull, bear, neutral = pct_split(10, 8, 5)
    assert neutral == 0.0 and bull is not None and bear is not None


def test_volume_delta_7d() -> None:
    assert volume_delta_7d(30, [10, 10, 10]) == 3.0
    assert volume_delta_7d(30, []) is None
    assert volume_delta_7d(30, [0, 0]) is None


def test_job_wired_on_db_lane_and_manual_invokable() -> None:
    name = scheduler.JOB_DAILY_SOCIAL_SENTIMENT_REFRESH
    assert name in _INVOKERS and name in VALID_JOB_NAMES
    job = next(j for j in SCHEDULED_JOBS if j.name == name)
    assert job.source == "db" and source_for(name) == "db"
    assert job.cadence.kind == "daily"


def test_job_skips_without_key(monkeypatch: pytest.MonkeyPatch) -> None:
    skips: list[tuple[str, str]] = []
    monkeypatch.setattr(settings, "finnhub_api_key", None)
    monkeypatch.setattr(scheduler, "_record_prereq_skip", lambda name, detail: skips.append((name, detail)))
    scheduler.daily_social_sentiment_refresh()
    assert skips == [(scheduler.JOB_DAILY_SOCIAL_SENTIMENT_REFRESH, "FINNHUB_API_KEY not set")]
