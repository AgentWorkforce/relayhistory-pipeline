-- Transcript search is derived storage. A fresh install creates its table
-- during consumer bootstrap; an existing default table is upgraded here.
-- This function is an invoker and operates only on its supplied text.
SET LOCAL lock_timeout = '5s';

CREATE SCHEMA IF NOT EXISTS search_index;
CREATE OR REPLACE FUNCTION search_index.transcript_search_vector_v1(body text, title text, tool text, files text[], labels text[])
RETURNS tsvector LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE SET search_path = pg_catalog AS $vector$
  SELECT setweight(to_tsvector('pg_catalog.simple', left(title, 65536)), 'A')
      || setweight(to_tsvector('pg_catalog.simple', left(body, 65536)), 'B')
      || setweight(to_tsvector('pg_catalog.simple', left(regexp_replace(
           tool || ' ' || array_to_string(files, ' ') || ' ' || array_to_string(labels, ' '),
           '[^[:alnum:]]+', ' ', 'g'), 65536)), 'C')
$vector$;
REVOKE EXECUTE ON FUNCTION search_index.transcript_search_vector_v1(text,text,text,text[],text[]) FROM PUBLIC;

COMMENT ON FUNCTION search_index.transcript_search_vector_v1(text,text,text,text[],text[]) IS
  'Transcript relevance migration 20261204201052';

-- An old writer can still update content and its legacy prefix. Clear a
-- potentially stale extended fold so the reader verifies the original text.
CREATE OR REPLACE FUNCTION search_index.invalidate_transcript_search_folded_v1()
RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog AS $invalidate$
BEGIN
  NEW.content_search_folded := NULL;
  RETURN NEW;
END;
$invalidate$;
REVOKE EXECUTE ON FUNCTION search_index.invalidate_transcript_search_folded_v1() FROM PUBLIC;

DO $upgrade$
DECLARE trgm_schema text;
BEGIN
  IF to_regclass('search_index.transcript_events') IS NULL THEN RETURN; END IF;
  SELECT n.nspname INTO STRICT trgm_schema
    FROM pg_extension e JOIN pg_namespace n ON n.oid = e.extnamespace WHERE e.extname = 'pg_trgm';
  ALTER TABLE search_index.transcript_events ADD COLUMN IF NOT EXISTS content_search_folded text COLLATE "C";
  EXECUTE format('CREATE INDEX IF NOT EXISTS transcript_events_search_folded_trgm
    ON search_index.transcript_events USING gin ((coalesce(content_search_folded, content_prefix_folded)) %I.gin_trgm_ops)', trgm_schema);
  ALTER TABLE search_index.transcript_events ADD COLUMN IF NOT EXISTS content_search_vector tsvector
    GENERATED ALWAYS AS (search_index.transcript_search_vector_v1(content, task_title, tool_name, files_touched, tags)) STORED;
  CREATE INDEX IF NOT EXISTS transcript_events_search_fold_pending ON search_index.transcript_events
    (org_id, workspace_id, ts_ms, session_id, source, machine_id, kind, event_id)
    WHERE content_search_folded IS NULL AND char_length(content) > 4096;
  CREATE INDEX IF NOT EXISTS transcript_events_search_vector_gin ON search_index.transcript_events
    USING gin (content_search_vector);
  CREATE OR REPLACE TRIGGER invalidate_transcript_search_folded
    BEFORE UPDATE OF content ON search_index.transcript_events FOR EACH ROW
    WHEN (OLD.content_search_folded IS NOT NULL AND
          OLD.content_search_folded IS NOT DISTINCT FROM NEW.content_search_folded AND
          left(OLD.content, 65536) IS DISTINCT FROM left(NEW.content, 65536) AND
          current_setting('bulls96_write.search_folded', true) IS DISTINCT FROM 'on')
    EXECUTE FUNCTION search_index.invalidate_transcript_search_folded_v1();
  IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'search_consumer_runtime') THEN
    GRANT EXECUTE ON FUNCTION search_index.transcript_search_vector_v1(text,text,text,text[],text[]) TO search_consumer_runtime;
  END IF;
END $upgrade$;
