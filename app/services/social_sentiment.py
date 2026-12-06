"""
Social sentiment service (#201).

Stores one aggregate row per (instrument, day, source) in ``social_sentiment`` and derives:
  - bullish / bearish / neutral percentages from the provider's mention counts
  - volume_delta_7d: the day's mentions over the mean of that source's stored rows in the
    prior 7 calendar days (a buzz-spike measure; NULL with no history or a zero mean)

This is a signal input for scoring and thesis review. Nothing here, or reading this table,
may open or close a position on its own.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, timedelta

import psycopg
from psycopg.types.json import Jsonb

from app.providers.social_sentiment import SocialSentimentAccessDenied, SocialSentimentDay, SocialSentimentProvider

logger = logging.getLogger(__name__)

VOLUME_DELTA_WINDOW_DAYS = 7


@dataclass(frozen=True)
class SocialSentimentRefreshSummary:
    instruments_attempted: int
    instruments_skipped: int  # provider or DB error for that instrument
    rows_upserted: int


class SocialSentimentAllFailed(RuntimeError):
    """Every instrument in the run failed, so the run is a failure, not an empty success."""


def pct_split(mentions: int, positive: int, negative: int) -> tuple[float | None, float | None, float | None]:
    """(bullish, bearish, neutral) as 0-100 percentages, or all None with no mentions.

    If the provider's positive + negative exceed the total (bucket rounding), the denominator
    becomes positive + negative so no share is negative or above 100 and neutral is 0.
    """
    if mentions <= 0:
        return (None, None, None)
    denominator = max(mentions, positive + negative)
    neutral = denominator - positive - negative
    return (
        round(positive * 100 / denominator, 2),
        round(negative * 100 / denominator, 2),
        round(neutral * 100 / denominator, 2),
    )


def volume_delta_7d(mentions: int, prior_mentions: list[int]) -> float | None:
    """Today's mentions / mean of the prior days' mentions; None when there is no usable baseline."""
    if not prior_mentions:
        return None
    mean = sum(prior_mentions) / len(prior_mentions)
    if mean <= 0:
        return None
    return round(mentions / mean, 4)


def upsert_day(conn: psycopg.Connection, instrument_id: int, source: str, day: SocialSentimentDay) -> None:  # type: ignore[type-arg]
    """Insert or update one instrument-day. The caller owns the transaction."""
    prior = [
        int(r[0])
        for r in conn.execute(
            """
            SELECT mention_count FROM social_sentiment
            WHERE instrument_id = %s AND source = %s AND as_of_date >= %s AND as_of_date < %s
            """,
            (instrument_id, source, day.as_of_date - timedelta(days=VOLUME_DELTA_WINDOW_DAYS), day.as_of_date),
        ).fetchall()
    ]
    bullish, bearish, neutral = pct_split(day.mention_count, day.positive_mentions, day.negative_mentions)
    conn.execute(
        """
        INSERT INTO social_sentiment (
            instrument_id, as_of_date, source, mention_count, reddit_mentions, twitter_mentions,
            bullish_pct, bearish_pct, neutral_pct, volume_delta_7d, raw_payload_json
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (instrument_id, as_of_date, source) DO UPDATE SET
            mention_count = EXCLUDED.mention_count,
            reddit_mentions = EXCLUDED.reddit_mentions,
            twitter_mentions = EXCLUDED.twitter_mentions,
            bullish_pct = EXCLUDED.bullish_pct,
            bearish_pct = EXCLUDED.bearish_pct,
            neutral_pct = EXCLUDED.neutral_pct,
            volume_delta_7d = EXCLUDED.volume_delta_7d,
            raw_payload_json = EXCLUDED.raw_payload_json,
            fetched_at = NOW()
        """,
        (
            instrument_id,
            day.as_of_date,
            source,
            day.mention_count,
            day.reddit_mentions,
            day.twitter_mentions,
            bullish,
            bearish,
            neutral,
            volume_delta_7d(day.mention_count, prior),
            Jsonb(day.raw),
        ),
    )


def refresh_social_sentiment(
    provider: SocialSentimentProvider,
    conn: psycopg.Connection,  # type: ignore[type-arg]
    instrument_symbols: list[tuple[str, str]],  # [(symbol, instrument_id), ...] as select_tier12_instruments
    from_date: date,
    to_date: date,
    *,
    pause_s: float = 0.0,
    sleep: Callable[[float], None] = time.sleep,
) -> SocialSentimentRefreshSummary:
    """Fetch and store from_date..to_date for each instrument, one transaction per instrument.

    One instrument's error is logged and skipped. ``SocialSentimentAccessDenied`` is not caught:
    every instrument would fail the same way, so it ends the run. ``pause_s`` spaces requests
    to stay inside the provider's rate limit. Raises ``SocialSentimentAllFailed`` when every instrument
    failed. ``conn`` must be autocommit so each instrument's ``conn.transaction()`` commits on its own.
    """
    skipped = 0
    upserted = 0
    for index, (symbol, instrument_id) in enumerate(instrument_symbols):
        if index and pause_s > 0:
            sleep(pause_s)
        try:
            days = provider.get_daily(symbol, from_date, to_date)
            with conn.transaction():
                for day in days:
                    upsert_day(conn, int(instrument_id), provider.source, day)
            upserted += len(days)
        except SocialSentimentAccessDenied:
            raise
        except Exception:
            logger.warning("Social sentiment refresh: failed for symbol=%s, skipping", symbol, exc_info=True)
            skipped += 1
    if instrument_symbols and skipped == len(instrument_symbols):
        # Persistent 429s or a changed payload: an outage must not be recorded as a success.
        raise SocialSentimentAllFailed(f"all {skipped} instruments failed")
    return SocialSentimentRefreshSummary(len(instrument_symbols), skipped, upserted)
