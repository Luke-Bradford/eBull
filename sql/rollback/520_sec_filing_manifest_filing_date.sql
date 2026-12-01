-- rollback/520_sec_filing_manifest_filing_date.sql
--
-- #3869 rollback. NOT applied by the migration runner, which reads sql/*.sql only. To roll back, one revert PR adds
-- this body as the next sql/NNN migration, after the code that writes and reads `filing_date` is reverted.

BEGIN;

ALTER TABLE IF EXISTS sec_filing_manifest DROP COLUMN IF EXISTS filing_date;

COMMIT;
