-- Restore the old index shape. Original content and the legacy folded prefix
-- were retained. Run with the old runtime ready to resume.
BEGIN;
SET LOCAL lock_timeout = '5s';
SELECT pg_advisory_xact_lock(961996,1);
DO $rollback_guard$
BEGIN
  IF to_regclass('sessions.__96bulls_migrations') IS NULL THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='transcript relevance: migration ledger required';
  END IF;
  LOCK TABLE sessions.__96bulls_migrations IN SHARE ROW EXCLUSIVE MODE;
  IF EXISTS (SELECT 1 FROM sessions.__96bulls_migrations
             WHERE name LIKE 'upstream:%' AND name COLLATE "C" > 'upstream:20261204201052_transcript_search_relevance.sql') THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='transcript relevance: a later migration is applied';
  END IF;
  IF NOT EXISTS (SELECT 1 FROM sessions.__96bulls_migrations WHERE
                 name = 'upstream:20261204201052_transcript_search_relevance.sql' AND sha256 = '84186412c590269b866a6f6426ad138df948027b7c7c3ff24942feadbac0bb61') THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='transcript relevance: own applied checksum required';
  END IF;
END $rollback_guard$;

DROP INDEX IF EXISTS search_index.transcript_events_search_vector_gin;
DROP INDEX IF EXISTS search_index.transcript_events_search_folded_trgm;
DROP INDEX IF EXISTS search_index.transcript_events_search_fold_pending;
DO $drop_trigger$
BEGIN
  IF to_regclass('search_index.transcript_events') IS NOT NULL THEN
    DROP TRIGGER IF EXISTS invalidate_transcript_search_folded ON search_index.transcript_events;
  END IF;
END $drop_trigger$;
ALTER TABLE IF EXISTS search_index.transcript_events
  DROP COLUMN IF EXISTS content_search_folded, DROP COLUMN IF EXISTS content_search_vector;
DROP FUNCTION IF EXISTS search_index.invalidate_transcript_search_folded_v1();
DROP FUNCTION IF EXISTS search_index.transcript_search_vector_v1(text,text,text,text[],text[]);
DELETE FROM sessions.__96bulls_migrations WHERE name = 'upstream:20261204201052_transcript_search_relevance.sql' AND sha256 = '84186412c590269b866a6f6426ad138df948027b7c7c3ff24942feadbac0bb61';
COMMIT;
