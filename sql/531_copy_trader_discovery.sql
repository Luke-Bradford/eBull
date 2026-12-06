-- 531_copy_trader_discovery.sql
--
-- #189 Track 2 — trader discovery, historical snapshots, cohort signals.
-- Additive on top of Track 1a (sql/022); copy_mirrors / copy_mirror_positions untouched.
-- Every statement is IF NOT EXISTS and the writers upsert, so re-runs are safe.

BEGIN;

ALTER TABLE copy_traders
    ADD COLUMN IF NOT EXISTS country_id             INTEGER,
    ADD COLUMN IF NOT EXISTS popular_investor       BOOLEAN,
    ADD COLUMN IF NOT EXISTS last_discovery_scan_at TIMESTAMPTZ;

CREATE TABLE IF NOT EXISTS copy_trader_snapshots (
    parent_cid  BIGINT NOT NULL REFERENCES copy_traders(parent_cid),
    captured_on DATE   NOT NULL,
    period      TEXT   NOT NULL,
    PRIMARY KEY (parent_cid, captured_on, period),
    captured_at TIMESTAMPTZ NOT NULL,
    gain                     NUMERIC(14, 4),
    risk_score               INTEGER,
    max_daily_risk_score     INTEGER,
    max_monthly_risk_score   INTEGER,
    copiers                  INTEGER,
    copiers_gain             NUMERIC(14, 4),
    win_ratio                NUMERIC(10, 4),
    profitable_weeks_pct     NUMERIC(10, 4),
    profitable_months_pct    NUMERIC(10, 4),
    peak_to_valley           NUMERIC(14, 4),
    weeks_since_registration INTEGER,
    quality_score         NUMERIC(8, 6),
    quality_score_version TEXT,
    raw_payload JSONB NOT NULL
);

CREATE INDEX IF NOT EXISTS copy_trader_snapshots_captured_on_idx
    ON copy_trader_snapshots (captured_on DESC, quality_score DESC);

CREATE TABLE IF NOT EXISTS copy_trader_gain_history (
    parent_cid   BIGINT NOT NULL REFERENCES copy_traders(parent_cid),
    granularity  TEXT   NOT NULL CHECK (granularity IN ('monthly', 'yearly')),
    period_start TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (parent_cid, granularity, period_start),
    gain        NUMERIC(14, 4) NOT NULL,
    captured_at TIMESTAMPTZ    NOT NULL
);

-- An earlier draft of 531 put raw_payload on each gain row; the full response now lives once per
-- fetch in copy_trader_gain_fetches, so drop the per-row column where it was already applied.
ALTER TABLE copy_trader_gain_history DROP COLUMN IF EXISTS raw_payload;

-- The full /gain response body, one row per trader per day, kept even when it parses to zero rows.
CREATE TABLE IF NOT EXISTS copy_trader_gain_fetches (
    parent_cid  BIGINT      NOT NULL REFERENCES copy_traders(parent_cid),
    captured_on DATE        NOT NULL,
    PRIMARY KEY (parent_cid, captured_on),
    captured_at TIMESTAMPTZ NOT NULL,
    raw_payload JSONB       NOT NULL
);

COMMIT;
