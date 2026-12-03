-- 529_engine_book_risk_replay.sql
-- #3612 risk lens: the engine book risk snapshot replays the held book on each instrument's own closes over the
-- 2008 and 2020 SPY peak -> trough windows, under policy engine-book-risk-v4. replay_*_pct is the signed book
-- return in percent of capital; replay_*_covered_pct is the share of absolute net weight that used its own closes
-- (the rest took the linear beta fallback). Rows measured under v1-v3 predate the figures and keep NULL; every row
-- of any later policy must carry them. Spec: docs/proposals/risk/2026-10-02-3543-engine-book-risk-snapshot.md
-- ("v4: replay").
--
-- ADD COLUMN without a default rewrites no row, so the append-only trigger (sql/460) is not fired.

ALTER TABLE engine_book_risk_snapshots
    ADD COLUMN IF NOT EXISTS replay_2008_pct NUMERIC(18,8) CHECK (replay_2008_pct <> 'NaN'),
    ADD COLUMN IF NOT EXISTS replay_2020_pct NUMERIC(18,8) CHECK (replay_2020_pct <> 'NaN'),
    ADD COLUMN IF NOT EXISTS replay_2008_covered_pct NUMERIC(14,8)
        CHECK (replay_2008_covered_pct <> 'NaN' AND replay_2008_covered_pct BETWEEN 0 AND 100),
    ADD COLUMN IF NOT EXISTS replay_2020_covered_pct NUMERIC(14,8)
        CHECK (replay_2020_covered_pct <> 'NaN' AND replay_2020_covered_pct BETWEEN 0 AND 100);

ALTER TABLE engine_book_risk_snapshots
    DROP CONSTRAINT IF EXISTS engine_book_risk_snapshots_replay_shape;
ALTER TABLE engine_book_risk_snapshots
    ADD CONSTRAINT engine_book_risk_snapshots_replay_shape
    CHECK (
        policy_version IN ('engine-book-risk-v1', 'engine-book-risk-v2', 'engine-book-risk-v3')
        OR (replay_2008_pct IS NOT NULL AND replay_2020_pct IS NOT NULL
            AND replay_2008_covered_pct IS NOT NULL AND replay_2020_covered_pct IS NOT NULL)
    );
