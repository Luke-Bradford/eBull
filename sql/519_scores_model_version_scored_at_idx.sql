-- runner: autocommit
-- #3427 — index for the latest-run MAX subquery
-- (`SELECT MAX(scored_at) FROM scores WHERE model_version = ?`), run on every
-- GET /rankings, /rankings/coverage and /rankings/verdict/{id}. No index led
-- with model_version, so it was a parallel seq scan (136 ms on dev, 457k rows).
-- Built CONCURRENTLY so the scoring job's writes are not blocked, hence the
-- autocommit directive (CONCURRENTLY cannot run in a transaction block). The
-- leading DROP CONCURRENTLY IF EXISTS clears an INVALID index an interrupted
-- build may have left under this name (CREATE ... IF NOT EXISTS would skip it).
-- Every statement is idempotent. No string literal holds a semicolon, as the
-- autocommit statement splitter requires.
SET lock_timeout = '5s';
SET statement_timeout = '5min';

DROP INDEX CONCURRENTLY IF EXISTS idx_scores_model_version_scored_at;
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_scores_model_version_scored_at
  ON scores (model_version, scored_at DESC);

RESET statement_timeout;
RESET lock_timeout;
