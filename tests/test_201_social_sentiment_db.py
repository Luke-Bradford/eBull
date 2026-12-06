"""#201 social sentiment aggregation against a real database."""

from __future__ import annotations

from datetime import date, timedelta
from decimal import Decimal
from typing import Any

import psycopg
import pytest

from app.providers.social_sentiment import SocialSentimentAccessDenied, SocialSentimentDay, SocialSentimentProvider
from app.services.social_sentiment import SocialSentimentAllFailed, refresh_social_sentiment, upsert_day

D0 = date(2026, 12, 6)


def _day(d: date, mentions: int, pos: int = 0, neg: int = 0) -> SocialSentimentDay:
    return SocialSentimentDay(
        as_of_date=d,
        reddit_mentions=mentions,
        twitter_mentions=0,
        positive_mentions=pos,
        negative_mentions=neg,
        raw={"reddit_mentions": mentions, "twitter_mentions": 0, "positive_mentions": pos, "negative_mentions": neg},
    )


def _instrument(conn: psycopg.Connection[Any], iid: int, symbol: str) -> None:
    conn.execute(
        "INSERT INTO instruments (instrument_id, symbol, company_name, is_tradable) VALUES (%s, %s, %s, TRUE)",
        (iid, symbol, symbol),
    )


class _Provider(SocialSentimentProvider):
    source = "finnhub"

    def __init__(self, days: dict[str, list[SocialSentimentDay] | Exception]) -> None:
        self.days = days

    def get_daily(self, symbol: str, from_date: date, to_date: date) -> list[SocialSentimentDay]:
        out = self.days[symbol]
        if isinstance(out, Exception):
            raise out
        return out


def _rows(conn: psycopg.Connection[Any]) -> list[tuple[Any, ...]]:
    return conn.execute(
        "SELECT instrument_id, as_of_date, mention_count, bullish_pct, bearish_pct, neutral_pct, volume_delta_7d "
        "FROM social_sentiment ORDER BY instrument_id, as_of_date"
    ).fetchall()


def test_columns_match_ticket(ebull_test_conn: psycopg.Connection[Any]) -> None:
    cols = {
        r[0]
        for r in ebull_test_conn.execute(
            "SELECT column_name FROM information_schema.columns WHERE table_name = 'social_sentiment'"
        ).fetchall()
    }
    assert {
        "instrument_id",
        "as_of_date",
        "source",
        "mention_count",
        "reddit_mentions",
        "twitter_mentions",
        "bullish_pct",
        "bearish_pct",
        "neutral_pct",
        "volume_delta_7d",
        "raw_payload_json",
    } <= cols


def test_upsert_is_idempotent_and_updates(ebull_test_conn: psycopg.Connection[Any]) -> None:
    conn = ebull_test_conn
    _instrument(conn, 1, "GME")
    upsert_day(conn, 1, "finnhub", _day(D0, 10, 5, 3))
    upsert_day(conn, 1, "finnhub", _day(D0, 20, 10, 5))
    rows = _rows(conn)
    assert len(rows) == 1
    assert rows[0][2] == 20
    assert rows[0][3:6] == (Decimal("50.00"), Decimal("25.00"), Decimal("25.00"))


def test_volume_delta_uses_prior_seven_stored_days(ebull_test_conn: psycopg.Connection[Any]) -> None:
    conn = ebull_test_conn
    _instrument(conn, 1, "GME")
    # Day D0-8 is outside the window and must not move the mean.
    for offset, n in [(8, 1000), (7, 10), (3, 10), (1, 10)]:
        upsert_day(conn, 1, "finnhub", _day(D0 - timedelta(days=offset), n))
    upsert_day(conn, 1, "finnhub", _day(D0, 30))
    assert _rows(conn)[-1][6] == Decimal("3.0000")
    # The first stored day has no history.
    assert _rows(conn)[0][6] is None


def test_refresh_isolates_instrument_errors(ebull_test_conn: psycopg.Connection[Any]) -> None:
    conn = ebull_test_conn
    _instrument(conn, 1, "AAA")
    _instrument(conn, 2, "BBB")
    provider = _Provider({"AAA": RuntimeError("boom"), "BBB": [_day(D0, 4)]})
    summary = refresh_social_sentiment(
        provider, conn, [("AAA", "1"), ("BBB", "2")], D0 - timedelta(days=7), D0, pause_s=0, sleep=lambda s: None
    )
    assert (summary.instruments_attempted, summary.instruments_skipped, summary.rows_upserted) == (2, 1, 1)
    assert [r[0] for r in _rows(conn)] == [2]


def test_all_instruments_failing_fails_the_run(ebull_test_conn: psycopg.Connection[Any]) -> None:
    conn = ebull_test_conn
    _instrument(conn, 1, "AAA")
    provider = _Provider({"AAA": RuntimeError("boom")})
    with pytest.raises(SocialSentimentAllFailed):
        refresh_social_sentiment(
            provider, conn, [("AAA", "1")], D0 - timedelta(days=7), D0, pause_s=0, sleep=lambda s: None
        )


def test_access_denied_aborts_the_run(ebull_test_conn: psycopg.Connection[Any]) -> None:
    conn = ebull_test_conn
    _instrument(conn, 1, "AAA")
    _instrument(conn, 2, "BBB")
    provider = _Provider({"AAA": SocialSentimentAccessDenied("premium"), "BBB": [_day(D0, 4)]})
    with pytest.raises(SocialSentimentAccessDenied):
        refresh_social_sentiment(
            provider, conn, [("AAA", "1"), ("BBB", "2")], D0 - timedelta(days=7), D0, pause_s=0, sleep=lambda s: None
        )
    assert _rows(conn) == []
