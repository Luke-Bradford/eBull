-- 533_macro_regime_daily.sql
-- #208 — durable audit record for the daily FRED macro classification.

BEGIN;

CREATE TABLE IF NOT EXISTS macro_regime_daily (
    macro_regime_daily_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    as_of_date DATE NOT NULL,
    regime TEXT NOT NULL CHECK (regime IN ('expansion', 'late_cycle', 'contraction', 'recovery')),
    rule_set_version TEXT NOT NULL,
    source_snapshot_ids JSONB NOT NULL UNIQUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS macro_regime_daily_latest_idx
    ON macro_regime_daily (as_of_date DESC, created_at DESC);

COMMIT;
