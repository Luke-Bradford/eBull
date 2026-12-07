-- 532_reference_fred_macro_units.sql
--
-- #208 — FRED's PMI, CPI and VIX observations are index levels. The immutable
-- reference-data store records units explicitly, so admit that existing typed
-- vocabulary before the daily FRED refresh can persist these observations.

BEGIN;

ALTER TABLE reference_data_observations DROP CONSTRAINT IF EXISTS reference_data_observations_unit_check;
ALTER TABLE reference_data_observations ADD CONSTRAINT reference_data_observations_unit_check
    CHECK (unit IN ('decimal_return', 'percent_per_annum', 'binary_indicator', 'probability', 'usd_millions', 'count', 'index'));

COMMIT;
