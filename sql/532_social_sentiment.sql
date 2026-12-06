-- 532_social_sentiment.sql
--
-- #201 -- daily aggregate social-sentiment per instrument and source (Finnhub first).
-- Aggregate counts and percentages only: no post text, author or URL is ever stored.
-- Percentages are 0-100. volume_delta_7d = the day's mention_count / the mean mention_count of
-- the same source's stored rows in the prior 7 calendar days (NULL with no history or a zero mean).
-- A signal input for scoring/thesis review; nothing reads it to trade. Re-runs upsert the day.

BEGIN;

CREATE TABLE IF NOT EXISTS social_sentiment (
    instrument_id   BIGINT        NOT NULL REFERENCES instruments(instrument_id),
    as_of_date      DATE          NOT NULL,
    source          TEXT          NOT NULL,
    PRIMARY KEY (instrument_id, as_of_date, source),
    mention_count   INTEGER       NOT NULL CHECK (mention_count >= 0),
    reddit_mentions INTEGER       NOT NULL CHECK (reddit_mentions >= 0),
    twitter_mentions INTEGER      NOT NULL CHECK (twitter_mentions >= 0),
    bullish_pct     NUMERIC(6, 2) CHECK (bullish_pct BETWEEN 0 AND 100),
    bearish_pct     NUMERIC(6, 2) CHECK (bearish_pct BETWEEN 0 AND 100),
    neutral_pct     NUMERIC(6, 2) CHECK (neutral_pct BETWEEN 0 AND 100),
    volume_delta_7d NUMERIC(12, 4),
    raw_payload_json JSONB        NOT NULL,
    fetched_at      TIMESTAMPTZ   NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS social_sentiment_date_idx
    ON social_sentiment (as_of_date DESC, volume_delta_7d DESC NULLS LAST);

COMMIT;
