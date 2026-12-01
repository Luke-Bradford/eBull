-- rollback/521_financial_periods_dividends_paid_concept.sql
--
-- #3916 rollback. NOT applied by the migration runner, which reads sql/*.sql only. To roll back, one revert PR adds
-- this body as the next sql/NNN migration, after the code that writes `dividends_paid_concept` is reverted.

BEGIN;

ALTER TABLE IF EXISTS financial_periods DROP COLUMN IF EXISTS dividends_paid_concept;
ALTER TABLE IF EXISTS financial_periods_raw DROP COLUMN IF EXISTS dividends_paid_concept;

COMMIT;
