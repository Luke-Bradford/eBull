-- 520_sec_filing_manifest_filing_date.sql
--
-- #3869: `sec_filing_manifest.filed_at` is last-writer-wins across writers that mean different things (an acceptance
-- instant, a shifted submissions-JSON acceptance, a filing-date midnight). `filing_date` carries EDGAR's Date Filed
-- alone: submissions JSON `filingDate`, the daily / quarterly index "Date Filed" column, the getcurrent Atom summary's
-- `Filed:`. It is never derived from an acceptance instant. `record_manifest_entry` writes it with COALESCE, so a
-- rediscovery without a date keeps the stored one. `filed_at` is unchanged.
--
-- Nullable with no default, so the ALTER is a catalogue change only. Existing rows are filled by
-- `PYTHONPATH=. uv run python -m scripts.backfill_3869_filing_date` from the quarterly master index.

SET lock_timeout = '5s';

ALTER TABLE sec_filing_manifest ADD COLUMN IF NOT EXISTS filing_date DATE;

COMMENT ON COLUMN sec_filing_manifest.filing_date IS
    'EDGAR Date Filed (submissions filingDate, index Date Filed, Atom Filed:); never derived from an acceptance '
    'instant. NULL until a dated surface or scripts.backfill_3869_filing_date supplies it (#3869).';

RESET lock_timeout;
