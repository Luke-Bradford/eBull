"""
Social sentiment provider interface (#201).

Aggregate crowd signal per ticker per day: mention counts split by platform and
the number of positive / negative mentions. No post text crosses this boundary.
A source (Finnhub, later Quiver or ApeWisdom) implements ``get_daily``.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import date
from typing import Any


class SocialSentimentAccessDenied(Exception):
    """The key is missing, invalid or its plan does not include the endpoint.

    Distinct from a transient error: every instrument would fail the same way, so the
    refresh aborts instead of burning the rate budget on each one.
    """


class SocialSentimentError(Exception):
    """The source answered with something that is not the documented payload (e.g. an HTML 200)."""


@dataclass(frozen=True)
class SocialSentimentDay:
    """One instrument-day, summed across the source's hourly buckets."""

    as_of_date: date
    reddit_mentions: int
    twitter_mentions: int
    positive_mentions: int
    negative_mentions: int
    raw: dict[str, Any]  # the source's unmodified bucket rows for this day plus our totals; aggregates only

    @property
    def mention_count(self) -> int:
        return self.reddit_mentions + self.twitter_mentions


class SocialSentimentProvider(ABC):
    source: str  # stored in social_sentiment.source

    @abstractmethod
    def get_daily(self, symbol: str, from_date: date, to_date: date) -> list[SocialSentimentDay]:
        """Per-day aggregates for from_date..to_date inclusive, oldest first."""
