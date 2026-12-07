-- 533_strategy_pretrigger_state.sql
--
-- #2465 — bounded LATEST pre-trigger state per (strategy_version, instrument, cadence).
--
-- ⚠ OBSERVATION ONLY. Nothing reads this table to place, size or veto an order, and
-- the writer (app/services/strategy_pretrigger.py) refuses any strategy that is not a
-- capital_candidate — no such strategy is registered yet (S-1..S-4 are harness
-- controls, #2443), so this table is empty by construction until one is.
--
-- ⚠ ONE ROW PER KEY, UPSERTED IN PLACE. A routine near / not_near / not_evaluable
-- evaluation is never appended: that would grow with evaluations x instruments and
-- is exactly the census/short-retention data the signal ledger already keeps in
-- aggregate. Fired signals stay durable in strategy_signals. Rows older than the
-- retention horizon are pruned by prune_pretrigger_state.
--
-- ⚠ ``distances`` is capped at 1024 bytes of JSON text so the table's worst case is
-- strategies x instruments x cadences x a bounded row (measured in
-- scripts/measure_2465_pretrigger_budget.py; budget in the proposal doc).

CREATE TABLE IF NOT EXISTS strategy_pretrigger_state (
    strategy_version   TEXT        NOT NULL,
    instrument_id      BIGINT      NOT NULL REFERENCES instruments(instrument_id) ON DELETE CASCADE,
    cadence            TEXT        NOT NULL,
    strategy_id        TEXT        NOT NULL,
    state              TEXT        NOT NULL,
    -- The COMPLETED bar this state was computed for (never a forming bar).
    evaluated_for      DATE        NOT NULL,
    evaluated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    definition_version  TEXT        NOT NULL,
    -- Per-conjunct distances, each in the conjunct's own unit. No composite score.
    distances          JSONB       NOT NULL DEFAULT '[]'::jsonb,
    PRIMARY KEY (strategy_version, instrument_id, cadence),
    CONSTRAINT strategy_pretrigger_state_state_check
        CHECK (state IN ('near', 'not_near', 'fired', 'not_evaluable')),
    CONSTRAINT strategy_pretrigger_state_distances_array
        CHECK (jsonb_typeof(distances) = 'array'),
    CONSTRAINT strategy_pretrigger_state_distances_bytes
        CHECK (octet_length(distances::text) <= 1024)
);

CREATE INDEX IF NOT EXISTS strategy_pretrigger_state_evaluated_idx
    ON strategy_pretrigger_state (evaluated_for);

COMMENT ON TABLE strategy_pretrigger_state IS
    'Latest observation-only pre-trigger state per (strategy_version, instrument, cadence); upserted, never appended. '
    '#2465.';
