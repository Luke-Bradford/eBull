-- 533_macro_regime_daily.sql
-- #208 — durable audit record for the daily FRED macro classification.

BEGIN;

CREATE TABLE IF NOT EXISTS macro_regime_daily (
    as_of_date DATE PRIMARY KEY,
    regime TEXT NOT NULL CHECK (regime IN ('expansion', 'late_cycle', 'contraction', 'recovery')),
    rule_set_version TEXT NOT NULL,
    source_snapshot_ids JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

COMMIT;
