-- 536_reference_fred_macro_units_idempotent.sql
--
-- #208 — retain the applied 532 migration verbatim, while allowing a partial
-- constraint swap to be replayed safely on another environment.

BEGIN;

ALTER TABLE reference_data_observations DROP CONSTRAINT IF EXISTS reference_data_observations_unit_check;
ALTER TABLE reference_data_observations ADD CONSTRAINT reference_data_observations_unit_check
    CHECK (unit IN ('decimal_return', 'percent_per_annum', 'binary_indicator', 'probability', 'usd_millions', 'count', 'index'));

COMMIT;
