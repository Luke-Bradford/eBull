-- #2523 — compact horizon-aware market/sector context attached 1:1 to a
-- fired/refused strategy decision context.
--
-- One row per strategy_decision_contexts row; never one row per bar, indicator
-- or instrument-day.  Rolling inputs stay in their bounded source stores and are
-- recomputed; only the aggregates a decision consumed are frozen here.  A usable
-- row has every measure present; a refused row names its reason and may hold
-- NULL measures.  Nothing is stored as zero or false in place of a gap.
--
-- Retention: rows follow their parent decision context (ON DELETE CASCADE) and
-- are small enough (see docs) that no partitioning or separate drop is needed.

CREATE TABLE IF NOT EXISTS strategy_decision_horizon_contexts (
    context_id BIGINT PRIMARY KEY
        REFERENCES strategy_decision_contexts(context_id) ON DELETE CASCADE,
    horizon_context_version TEXT NOT NULL CHECK (horizon_context_version <> ''),
    regime_version TEXT NOT NULL CHECK (regime_version <> ''),
    cohort_version TEXT NOT NULL CHECK (cohort_version <> ''),
    source_version TEXT NOT NULL CHECK (source_version <> ''),
    mechanism_classifier_version TEXT NOT NULL CHECK (mechanism_classifier_version <> ''),
    knowledge_session DATE NOT NULL,
    minimum_coverage NUMERIC NOT NULL CHECK (minimum_coverage > 0 AND minimum_coverage <= 1),
    minimum_sector_members INTEGER NOT NULL CHECK (minimum_sector_members >= 2),
    provider_industry_id INTEGER,
    verdict TEXT NOT NULL CHECK (verdict IN ('usable', 'refused')),
    refusal_reason TEXT,
    mechanism TEXT CHECK (mechanism IN (
        'known_fundamental_catalyst', 'known_market_or_sector_move',
        'no_known_catalyst_liquidity_candidate', 'unknown'
    )),
    mechanism_reason TEXT,
    intraday_state TEXT NOT NULL
        CHECK (intraday_state IN ('not_consumed', 'complete', 'refused')),
    intraday_source_version TEXT,
    intraday_coverage NUMERIC CHECK (intraday_coverage BETWEEN 0 AND 1),
    market_return_1 NUMERIC,
    market_dispersion_1 NUMERIC CHECK (market_dispersion_1 >= 0),
    market_advance_share_1 NUMERIC CHECK (market_advance_share_1 BETWEEN 0 AND 1),
    market_return_3 NUMERIC,
    market_dispersion_3 NUMERIC CHECK (market_dispersion_3 >= 0),
    market_advance_share_3 NUMERIC CHECK (market_advance_share_3 BETWEEN 0 AND 1),
    market_return_5 NUMERIC,
    market_dispersion_5 NUMERIC CHECK (market_dispersion_5 >= 0),
    market_advance_share_5 NUMERIC CHECK (market_advance_share_5 BETWEEN 0 AND 1),
    market_return_10 NUMERIC,
    market_dispersion_10 NUMERIC CHECK (market_dispersion_10 >= 0),
    market_advance_share_10 NUMERIC CHECK (market_advance_share_10 BETWEEN 0 AND 1),
    market_return_20 NUMERIC,
    market_dispersion_20 NUMERIC CHECK (market_dispersion_20 >= 0),
    market_advance_share_20 NUMERIC CHECK (market_advance_share_20 BETWEEN 0 AND 1),
    market_pct_above_trend NUMERIC CHECK (market_pct_above_trend BETWEEN 0 AND 1),
    market_common_movement NUMERIC CHECK (market_common_movement BETWEEN 0 AND 1),
    market_min_coverage NUMERIC CHECK (market_min_coverage BETWEEN 0 AND 1),
    sector_return_1 NUMERIC,
    sector_dispersion_1 NUMERIC CHECK (sector_dispersion_1 >= 0),
    sector_advance_share_1 NUMERIC CHECK (sector_advance_share_1 BETWEEN 0 AND 1),
    sector_return_3 NUMERIC,
    sector_dispersion_3 NUMERIC CHECK (sector_dispersion_3 >= 0),
    sector_advance_share_3 NUMERIC CHECK (sector_advance_share_3 BETWEEN 0 AND 1),
    sector_return_5 NUMERIC,
    sector_dispersion_5 NUMERIC CHECK (sector_dispersion_5 >= 0),
    sector_advance_share_5 NUMERIC CHECK (sector_advance_share_5 BETWEEN 0 AND 1),
    sector_return_10 NUMERIC,
    sector_dispersion_10 NUMERIC CHECK (sector_dispersion_10 >= 0),
    sector_advance_share_10 NUMERIC CHECK (sector_advance_share_10 BETWEEN 0 AND 1),
    sector_return_20 NUMERIC,
    sector_dispersion_20 NUMERIC CHECK (sector_dispersion_20 >= 0),
    sector_advance_share_20 NUMERIC CHECK (sector_advance_share_20 BETWEEN 0 AND 1),
    sector_pct_above_trend NUMERIC CHECK (sector_pct_above_trend BETWEEN 0 AND 1),
    sector_common_movement NUMERIC CHECK (sector_common_movement BETWEEN 0 AND 1),
    sector_min_coverage NUMERIC CHECK (sector_min_coverage BETWEEN 0 AND 1),
    CONSTRAINT strategy_decision_horizon_verdict_reason
        CHECK ((verdict = 'refused') = (refusal_reason IS NOT NULL)),
    CONSTRAINT strategy_decision_horizon_intraday_provenance
        CHECK (
            (intraday_state = 'not_consumed'
                AND intraday_source_version IS NULL AND intraday_coverage IS NULL)
            OR (intraday_state = 'refused'
                AND ((intraday_source_version IS NULL AND intraday_coverage IS NULL)
                  OR (intraday_source_version IS NOT NULL AND intraday_source_version <> ''
                      AND intraday_coverage IS NOT NULL)))
            OR (intraday_state = 'complete'
                AND intraday_source_version IS NOT NULL AND intraday_source_version <> ''
                AND intraday_coverage IS NOT NULL)
        ),
    CONSTRAINT strategy_decision_horizon_usable_complete
        CHECK (
            verdict = 'refused' OR (
                provider_industry_id IS NOT NULL
                AND mechanism IS NOT NULL AND mechanism_reason IS NOT NULL
                AND intraday_state <> 'refused'
                AND market_return_1 IS NOT NULL AND market_dispersion_1 IS NOT NULL AND market_advance_share_1 IS NOT NULL AND market_return_3 IS NOT NULL AND market_dispersion_3 IS NOT NULL AND market_advance_share_3 IS NOT NULL AND market_return_5 IS NOT NULL AND market_dispersion_5 IS NOT NULL AND market_advance_share_5 IS NOT NULL AND market_return_10 IS NOT NULL AND market_dispersion_10 IS NOT NULL AND market_advance_share_10 IS NOT NULL AND market_return_20 IS NOT NULL AND market_dispersion_20 IS NOT NULL AND market_advance_share_20 IS NOT NULL AND market_pct_above_trend IS NOT NULL AND market_common_movement IS NOT NULL AND market_min_coverage IS NOT NULL AND sector_return_1 IS NOT NULL AND sector_dispersion_1 IS NOT NULL AND sector_advance_share_1 IS NOT NULL AND sector_return_3 IS NOT NULL AND sector_dispersion_3 IS NOT NULL AND sector_advance_share_3 IS NOT NULL AND sector_return_5 IS NOT NULL AND sector_dispersion_5 IS NOT NULL AND sector_advance_share_5 IS NOT NULL AND sector_return_10 IS NOT NULL AND sector_dispersion_10 IS NOT NULL AND sector_advance_share_10 IS NOT NULL AND sector_return_20 IS NOT NULL AND sector_dispersion_20 IS NOT NULL AND sector_advance_share_20 IS NOT NULL AND sector_pct_above_trend IS NOT NULL AND sector_common_movement IS NOT NULL AND sector_min_coverage IS NOT NULL
            )
        )
);

COMMENT ON TABLE strategy_decision_horizon_contexts IS
    'Compact 1:1 horizon/market/sector aggregate frozen at one fired/refused '
    'candidate decision. Rolling series are recomputed from bounded sources; '
    'gaps are refusals, never zero or false. Aggregate use only: not an '
    'instrument activity store.';
