-- 535_macro_regime_snapshot_identity.sql
-- #208 — preserve each macro classification's immutable FRED snapshot identity.

BEGIN;

ALTER TABLE macro_regime_daily DROP CONSTRAINT macro_regime_daily_pkey;

ALTER TABLE macro_regime_daily
    ADD CONSTRAINT macro_regime_daily_pkey PRIMARY KEY (as_of_date, source_snapshot_ids, rule_set_version);

CREATE INDEX IF NOT EXISTS macro_regime_daily_latest_idx
    ON macro_regime_daily (as_of_date DESC, created_at DESC);

COMMIT;
