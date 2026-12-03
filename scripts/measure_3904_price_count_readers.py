"""#3904 full-population inventory of readers that multiply a price by shares.

The page market cap used to pair ``instrument_share_count_latest`` with a live
quote; #3850 owns the replacement cap in ``instrument_valuation``. Page P/B
already reads that view. Fair-value cohorts instead use a batch close and a
TTM count, while FCF yield is explicitly historical (period-end count and a
close at or before period end). This read-only report counts each population,
PIT coverage at the reader's own price date, and count divergences above 0.5%.

    PYTHONPATH=. uv run python scripts/measure_3904_price_count_readers.py
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any, Final

import psycopg
from psycopg.rows import dict_row

from app.config import settings

_READERS: Final = """
WITH page_cap AS (
    SELECT 'page_market_cap'::text AS reader, s.instrument_id,
           s.latest_shares::numeric AS shares, p.price_date
    FROM instrument_share_count_latest s
    JOIN LATERAL (
        SELECT price_date
        FROM price_daily
        WHERE instrument_id = s.instrument_id AND close > 0
        ORDER BY price_date DESC LIMIT 1
    ) p ON TRUE
),
fair_value AS (
    SELECT 'fair_value_' || c.multiple AS reader, c.instrument_id,
           t.shares_outstanding::numeric AS shares, c.close_date AS price_date
    FROM fair_value_cohort_members c
    JOIN (SELECT max(as_of_date) AS as_of_date FROM fair_value_cohort_members) latest
      ON latest.as_of_date = c.as_of_date
    JOIN financial_periods_ttm t USING (instrument_id)
    WHERE c.multiple IN ('ps', 'pb', 'ev_ebitda') AND t.shares_outstanding > 0
),
fcf_periods AS (
    SELECT 'fcf_yield_' || CASE
               WHEN period_type = 'FY' THEN 'annual'
               ELSE 'quarterly'
           END AS reader,
           instrument_id,
           shares_outstanding::numeric AS shares, period_end_date,
           row_number() OVER (
               PARTITION BY instrument_id, CASE WHEN period_type = 'FY' THEN 'annual' ELSE 'quarterly' END
               ORDER BY period_end_date DESC
           ) AS rn
    FROM financial_periods
    WHERE superseded_at IS NULL
      AND normalization_status = 'normalized'
      AND period_type IN ('Q1', 'Q2', 'Q3', 'Q4', 'FY')
      AND shares_outstanding > 0
),
fcf_yield AS (
    SELECT f.reader, f.instrument_id, f.shares, p.price_date
    FROM fcf_periods f
    JOIN LATERAL (
        SELECT price_date
        FROM price_daily
        WHERE instrument_id = f.instrument_id AND price_date <= f.period_end_date AND close > 0
        ORDER BY price_date DESC LIMIT 1
    ) p ON TRUE
    WHERE f.rn <= 20
),
readers AS (
    SELECT * FROM page_cap
    UNION ALL SELECT * FROM fair_value
    UNION ALL SELECT * FROM fcf_yield
),
paired AS (
    SELECT r.reader, r.instrument_id, r.shares, r.price_date,
           p.shares_reported, p.split_factor, p.market_cap, p.reason
    FROM readers r
    LEFT JOIN instrument_market_cap_pit p
      ON p.instrument_id = r.instrument_id AND p.price_date = r.price_date
)
SELECT reader,
       count(*) AS rows,
       count(*) FILTER (WHERE shares > 0) AS positive_count,
       count(*) FILTER (WHERE shares_reported IS NOT NULL) AS pit_rows,
       count(*) FILTER (WHERE market_cap IS NOT NULL) AS pit_published,
       count(*) FILTER (WHERE shares_reported IS NULL) AS no_pit_row,
       count(*) FILTER (WHERE shares_reported IS NOT NULL AND market_cap IS NULL) AS pit_refused,
       count(*) FILTER (WHERE market_cap IS NOT NULL
                         AND abs(shares / (shares_reported * split_factor) - 1) > 0.005) AS diverge_over_half_pct
FROM paired
GROUP BY reader
ORDER BY reader
"""


def main() -> None:
    with psycopg.connect(settings.database_url) as conn:
        conn.read_only = True
        conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        with conn.transaction():
            conn.execute("SET LOCAL statement_timeout = '60s'")
            print("as of", datetime.now(UTC).isoformat(timespec="seconds"))
            with conn.cursor(row_factory=dict_row) as cur:
                rows: list[dict[str, Any]] = cur.execute(_READERS).fetchall()
            print("reader | rows | positive_count | pit_rows | published | no_pit | refused | count_delta_gt_0.5pct")
            for row in rows:
                print(
                    "{reader} | {rows} | {positive_count} | {pit_rows} | {pit_published} | "
                    "{no_pit_row} | {pit_refused} | {diverge_over_half_pct}".format(**row)
                )
            print("page_pb | view-backed | see instrument_valuation.pb_ratio; no independent price-times-count reader")


if __name__ == "__main__":
    main()
