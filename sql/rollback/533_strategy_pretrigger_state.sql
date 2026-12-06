-- rollback/533_strategy_pretrigger_state.sql
--
-- #2465 rollback. NOT applied by the migration runner, which reads sql/*.sql only. To roll back, one revert PR adds
-- this body as the next sql/NNN migration. The table holds only observation state, so dropping it loses no evidence.

BEGIN;

DROP TABLE IF EXISTS strategy_pretrigger_state;

COMMIT;
