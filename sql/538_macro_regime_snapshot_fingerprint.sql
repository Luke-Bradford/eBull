-- 538_macro_regime_snapshot_fingerprint.sql
--
-- #208 — JSONB carries source provenance; its stable database-side fingerprint
-- carries the compact conflict identity for one classifier version and date.

BEGIN;

ALTER TABLE macro_regime_daily
    ADD COLUMN IF NOT EXISTS source_snapshot_fingerprint TEXT;

UPDATE macro_regime_daily
    SET source_snapshot_fingerprint = md5(source_snapshot_ids::text)
    WHERE source_snapshot_fingerprint IS NULL;

ALTER TABLE macro_regime_daily
    ALTER COLUMN source_snapshot_fingerprint SET NOT NULL;

ALTER TABLE macro_regime_daily DROP CONSTRAINT IF EXISTS macro_regime_daily_pkey;
ALTER TABLE macro_regime_daily
    ADD CONSTRAINT macro_regime_daily_pkey
    PRIMARY KEY (as_of_date, source_snapshot_fingerprint, rule_set_version);

COMMIT;
