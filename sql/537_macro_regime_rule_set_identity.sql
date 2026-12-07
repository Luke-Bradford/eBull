-- 537_macro_regime_rule_set_identity.sql
--
-- #208 — a classifier revision is a distinct audited result even when it
-- evaluates the same immutable source snapshots on the same date.

BEGIN;

ALTER TABLE macro_regime_daily DROP CONSTRAINT IF EXISTS macro_regime_daily_pkey;
ALTER TABLE macro_regime_daily
    ADD CONSTRAINT macro_regime_daily_pkey PRIMARY KEY (as_of_date, source_snapshot_ids, rule_set_version);

COMMIT;
