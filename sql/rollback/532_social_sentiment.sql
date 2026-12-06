-- rollback/532_social_sentiment.sql
-- Not applied by the migration runner. Drops what sql/532 added.
BEGIN;
DROP TABLE IF EXISTS social_sentiment;
COMMIT;
