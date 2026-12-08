# Finnhub social sentiment (#201)

Daily aggregate crowd signal per instrument, stored in `social_sentiment` (sql/534). A signal input for scoring and thesis review: social buzz alone never opens or closes a position.

## What is stored

One row per `(instrument_id, as_of_date, source)`. Counts and percentages only, no post text, author or URL.

| column | meaning |
|---|---|
| `mention_count` | Reddit + Twitter mentions that day |
| `reddit_mentions`, `twitter_mentions` | per-platform split |
| `bullish_pct`, `bearish_pct`, `neutral_pct` | 0-100, from positive / negative / remaining mentions; NULL with no mentions |
| `volume_delta_7d` | `mention_count` / mean `mention_count` of the same source's stored rows in the prior 7 calendar days; NULL with no history or a zero mean |
| `raw_payload_json` | Finnhub's own bucket rows for that day (numeric aggregates, as received) plus our per-day totals |

## Source

`GET https://finnhub.io/api/v1/stock/social-sentiment` (hourly Reddit and Twitter buckets, summed per day). Key in `FINNHUB_API_KEY`, sent as a header. Third-party comparisons list this endpoint as a premium plan feature, which is unconfirmed against Finnhub's own docs. A 401/403 ends the run with `SocialSentimentAccessDenied`, recorded as a failed job run, rather than a silent empty success. A non-JSON 200 raises `SocialSentimentError` for that instrument, and a run where every instrument failed raises `SocialSentimentAllFailed`, so an outage is a failed run.

## Job

`daily_social_sentiment_refresh`: daily 07:47 UTC on the `db` lane, Tier 1/2 covered instruments, 7-day lookback, 1.1 s between requests (Finnhub's 60 requests/minute limit). Skips with a prerequisite row when the key is unset. Safe to re-run: rows upsert.

## Not built yet

Scoring-family weighting and thesis spike flags (needs the full-population A/B), Quiver and ApeWisdom sources.

## Rollback

`sql/rollback/534_social_sentiment.sql` drops the table.
