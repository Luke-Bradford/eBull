-- rollback/540_strategy_decision_horizon_context.sql
-- Not applied by the migration runner. Drops what sql/540 added.
BEGIN;
DROP TABLE IF EXISTS strategy_decision_horizon_contexts;
COMMIT;
