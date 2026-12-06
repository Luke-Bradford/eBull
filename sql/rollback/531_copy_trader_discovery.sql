-- rollback/531_copy_trader_discovery.sql
-- Not applied by the migration runner. Drops what sql/531 added.
BEGIN;
DROP TABLE IF EXISTS copy_trader_gain_fetches;
DROP TABLE IF EXISTS copy_trader_gain_history;
DROP TABLE IF EXISTS copy_trader_snapshots;
ALTER TABLE copy_traders
    DROP COLUMN IF EXISTS last_discovery_scan_at,
    DROP COLUMN IF EXISTS popular_investor,
    DROP COLUMN IF EXISTS country_id;
COMMIT;
