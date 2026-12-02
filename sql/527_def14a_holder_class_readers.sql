-- 527_def14a_holder_class_readers.sql
--
-- #2351 M3 — switch the readers. Every reader of DEF 14A holdings and observations goes
-- through the *_attributed views, so redefining them applies the class-grain bindings
-- (sql/526) with no reader change:
--
--   withhold  the instrument does not show the row (the legacy figure is another class's);
--   rebind    the instrument shows the figure of its own class line; the percent is NULL
--             because no rule proves a percent is percent-of-class (M2 spec, r2 #25).
--
-- A rebind is the more precise decision, so it overrides the slice 3 / 3b suppressions
-- (a whole-accession 'other_common_class_column' and a single-row ledger entry) for the
-- row it covers: those hid the row because its figure was another class's, and the
-- binding has replaced the figure. A slice 2 (warrant / preferred) suppression always applies.
--
-- The ESOP view keeps its definition from sql/423: bindings are per holder, not per plan.
-- The column list is read from the table, so a column added since the table was created
-- (ownership_def14a_observations.ingested_at) is kept; CREATE OR REPLACE VIEW needs the
-- same columns in the same order.

DO $$
DECLARE
    holdings_cols text;
    obs_cols      text;
BEGIN
    SELECT string_agg(
               CASE column_name
                   WHEN 'shares' THEN 'COALESCE(b.rebound_shares, h.shares)::NUMERIC(24, 4) AS shares'
                   WHEN 'percent_of_class'
                       THEN 'CASE WHEN b.outcome = ''rebind'' THEN NULL ELSE h.percent_of_class END::NUMERIC(8, 4) AS percent_of_class'
                   ELSE format('h.%I', column_name)
               END, ', ' ORDER BY ordinal_position)
      INTO holdings_cols
      FROM information_schema.columns
     WHERE table_schema = current_schema() AND table_name = 'def14a_beneficial_holdings';

    EXECUTE $v$
        CREATE OR REPLACE VIEW def14a_beneficial_holdings_attributed AS
        SELECT $v$ || holdings_cols || $v$
          FROM def14a_beneficial_holdings h
          LEFT JOIN def14a_class_bindings b
                 ON b.instrument_id = h.instrument_id
                AND b.accession_number = h.accession_number
                AND b.holder_name = h.holder_name
         WHERE NOT EXISTS (
               SELECT 1 FROM def14a_recipient_suppressions s
                WHERE s.instrument_id = h.instrument_id
                  AND s.accession_number = h.accession_number
                  AND NOT (s.reason = 'other_common_class_column' AND b.outcome IS NOT DISTINCT FROM 'rebind'))
           AND NOT EXISTS (
               SELECT 1 FROM def14a_recipient_row_suppressions r
                WHERE r.instrument_id = h.instrument_id
                  AND r.accession_number = h.accession_number
                  AND r.holder_name = h.holder_name
                  AND b.outcome IS DISTINCT FROM 'rebind')
           AND (b.outcome IS NULL OR b.outcome <> 'withhold')
    $v$;

    SELECT string_agg(
               CASE column_name
                   WHEN 'shares' THEN 'COALESCE(b.rebound_shares, h.shares)::NUMERIC(24, 4) AS shares'
                   WHEN 'percent_of_class'
                       THEN 'CASE WHEN b.outcome = ''rebind'' THEN NULL ELSE h.percent_of_class END::NUMERIC(8, 4) AS percent_of_class'
                   ELSE format('h.%I', column_name)
               END, ', ' ORDER BY ordinal_position)
      INTO obs_cols
      FROM information_schema.columns
     WHERE table_schema = current_schema() AND table_name = 'ownership_def14a_observations';

    EXECUTE $v$
        CREATE OR REPLACE VIEW ownership_def14a_observations_attributed AS
        SELECT $v$ || obs_cols || $v$
          FROM ownership_def14a_observations h
          LEFT JOIN def14a_class_bindings b
                 ON b.instrument_id = h.instrument_id
                AND b.accession_number = h.source_accession
                AND b.holder_name = h.holder_name
         WHERE NOT EXISTS (
               SELECT 1 FROM def14a_recipient_suppressions s
                WHERE s.instrument_id = h.instrument_id
                  AND s.accession_number = h.source_accession
                  AND NOT (s.reason = 'other_common_class_column' AND b.outcome IS NOT DISTINCT FROM 'rebind'))
           AND NOT EXISTS (
               SELECT 1 FROM def14a_recipient_row_suppressions r
                WHERE r.instrument_id = h.instrument_id
                  AND r.accession_number = h.source_accession
                  AND r.holder_name = h.holder_name
                  AND b.outcome IS DISTINCT FROM 'rebind')
           AND (b.outcome IS NULL OR b.outcome <> 'withhold')
    $v$;
END $$;
