-- rollback/534_social_sentiment.sql
-- Not applied by the migration runner. Drops what sql/534 added.
BEGIN;
DROP TABLE IF EXISTS social_sentiment;
COMMIT;
