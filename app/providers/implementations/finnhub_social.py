"""
Finnhub social-sentiment provider (#201).

``GET /stock/social-sentiment?symbol=&from=&to=`` returns hourly Reddit and Twitter buckets
``{atTime, mention, positiveMention, negativeMention, ...}``. We sum them to one row per
day. Only the integer counts are kept; Finnhub's own score fields are ignored because the
percentages are derived from the counts in one place (app/services/social_sentiment.py).

Plan caveat: third-party comparisons list this endpoint as premium, so a free key may get
401/403. That raises ``SocialSentimentAccessDenied`` rather than a generic HTTP error.
The key is sent in the ``X-Finnhub-Token`` header, never the URL, so it cannot leak into logs.
"""

from __future__ import annotations

import logging
from collections import defaultdict
from datetime import date, datetime
from typing import Any

import httpx

from app.providers.social_sentiment import (
    SocialSentimentAccessDenied,
    SocialSentimentDay,
    SocialSentimentError,
    SocialSentimentProvider,
)

logger = logging.getLogger(__name__)

_BASE_URL = "https://finnhub.io/api/v1"
_HTTP_TIMEOUT_S = 15.0
_PLATFORMS = ("reddit", "twitter")


def _int(value: Any) -> int | None:
    # bool is an int subclass; a JSON true is not a count.
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return int(value) if value >= 0 else None


class FinnhubSocialProvider(SocialSentimentProvider):
    source = "finnhub"

    def __init__(self, api_key: str, client: httpx.Client | None = None) -> None:
        self._api_key = api_key
        self._client = client or httpx.Client(timeout=_HTTP_TIMEOUT_S)

    def get_daily(self, symbol: str, from_date: date, to_date: date) -> list[SocialSentimentDay]:
        resp = self._client.get(
            f"{_BASE_URL}/stock/social-sentiment",
            params={"symbol": symbol, "from": from_date.isoformat(), "to": to_date.isoformat()},
            headers={"X-Finnhub-Token": self._api_key},
        )
        if resp.status_code in (401, 403):
            raise SocialSentimentAccessDenied(f"Finnhub social-sentiment returned HTTP {resp.status_code}")
        resp.raise_for_status()
        try:
            body = resp.json()
        except ValueError as exc:
            raise SocialSentimentError(f"Finnhub social-sentiment returned a non-JSON body for {symbol}") from exc
        if not isinstance(body, dict):
            raise SocialSentimentError(f"Finnhub social-sentiment returned an unexpected payload for {symbol}")

        # day -> counter name -> total
        totals: dict[date, dict[str, int]] = defaultdict(
            lambda: {"reddit_mentions": 0, "twitter_mentions": 0, "positive_mentions": 0, "negative_mentions": 0}
        )
        # day -> platform -> the source's bucket rows as received (numeric aggregates only)
        buckets: dict[date, dict[str, list[Any]]] = defaultdict(lambda: {p: [] for p in _PLATFORMS})
        for platform in _PLATFORMS:
            rows = body.get(platform)
            for row in rows if isinstance(rows, list) else []:
                if not isinstance(row, dict):
                    continue
                try:
                    day = datetime.fromisoformat(str(row["atTime"])).date()
                except KeyError, ValueError:
                    continue
                mention = _int(row.get("mention"))
                if mention is None or not from_date <= day <= to_date:
                    continue
                buckets[day][platform].append(row)
                bucket = totals[day]
                bucket[f"{platform}_mentions"] += mention
                bucket["positive_mentions"] += _int(row.get("positiveMention")) or 0
                bucket["negative_mentions"] += _int(row.get("negativeMention")) or 0

        return [
            SocialSentimentDay(
                as_of_date=day,
                reddit_mentions=t["reddit_mentions"],
                twitter_mentions=t["twitter_mentions"],
                positive_mentions=t["positive_mentions"],
                negative_mentions=t["negative_mentions"],
                raw={"totals": dict(t), "buckets": buckets[day]},
            )
            for day, t in sorted(totals.items())
        ]
