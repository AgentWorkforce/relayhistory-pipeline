-- Slot 20261221010000. Work-group references: the task IDs and pull requests a session's canonical events name,
-- each with the earliest event that names it (src/hoopdb/work-group-refs.ts). The directory writer fills
-- session_directory.work_group_refs only on a pass with WORK_GROUP_REFS_ENABLED=true; the work-groups producer reads
-- references at least two live sessions share through work_groups_ref_rows_v1, only with
-- WORK_GROUPS_REF_TIERS_ENABLED=true. No transcript text is stored or returned: a reference is an identifier plus
-- the locator of the event that names it.
--
-- This enables nothing. Both flags are default off, the producer keeps its own flag and M3-1 control rows, and the
-- column stays NULL until a flagged pass writes it. Applying this migration to a real database requires Khaliq's
-- separate explicit approval.

SET LOCAL lock_timeout = '5s';

ALTER TABLE sessions.session_directory
  ADD COLUMN work_group_refs jsonb;

ALTER TABLE sessions.session_directory
  ADD CONSTRAINT session_directory_work_group_refs_bounds CHECK (
    work_group_refs IS NULL OR (
      jsonb_typeof(work_group_refs) = 'array'
      AND jsonb_array_length(work_group_refs) <= 256
      AND octet_length(work_group_refs::text) <= 262144
      AND deleted_at IS NULL AND event_projection_ready
    )
  );

-- Readiness invalidation and tombstones clear the references, as they clear the task-title locator: the next
-- complete flagged pass restores them under the writer's epoch and source fence. The guard runs on every write,
-- not only on writes naming these columns: other BEFORE triggers (aa_session_directory_hide_turn_only,
-- ingest_history_directory_state, session_directory_events_tombstone) set deleted_at or clear readiness in NEW, and
-- this trigger's name orders it after all of them, so the bounds CHECK never sees references they invalidated. A value whose elements are not
-- exactly {kind, value, event-locator} is cleared, never stored and never an error: references are optional
-- evidence, and a bad one must not fail the directory pass that carries the session's other metadata.
CREATE FUNCTION sessions.session_directory_work_group_refs_guard()
RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp AS $guard$
DECLARE
  r jsonb;
  e jsonb;
BEGIN
  IF NEW.work_group_refs IS NULL THEN RETURN NEW; END IF;
  IF NEW.deleted_at IS NOT NULL OR NOT NEW.event_projection_ready
     OR jsonb_typeof(NEW.work_group_refs) IS DISTINCT FROM 'array'
     OR jsonb_array_length(NEW.work_group_refs) > 256
     OR octet_length(NEW.work_group_refs::text) > 262144 THEN
    NEW.work_group_refs := NULL;
    RETURN NEW;
  END IF;
  -- Unchanged references were checked when they were written.
  IF TG_OP = 'UPDATE' AND NEW.work_group_refs IS NOT DISTINCT FROM OLD.work_group_refs THEN RETURN NEW; END IF;
  FOR r IN SELECT x.value FROM jsonb_array_elements(NEW.work_group_refs) AS x(value) LOOP
    e := r->'event';
    IF jsonb_typeof(r) IS DISTINCT FROM 'object'
       OR NOT (r ?& ARRAY['kind','value','event']) OR r - ARRAY['kind','value','event'] <> '{}'::jsonb
       OR jsonb_typeof(r->'value') IS DISTINCT FROM 'string'
       OR NOT (
         (r->>'kind' = 'task' AND (r->>'value') ~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$')
         OR (r->>'kind' = 'pr' AND char_length(r->>'value') <= 160
             AND (r->>'value') ~ '^[a-z0-9]([a-z0-9-]{0,37}[a-z0-9])?/[a-z0-9._-]{1,100}#[1-9][0-9]{0,8}$')
       )
       OR jsonb_typeof(e) IS DISTINCT FROM 'object'
       OR NOT (e ?& ARRAY['session_id','event_id','machine_id','kind','source','ts','fingerprint'])
       OR e - ARRAY['session_id','event_id','machine_id','kind','source','ts','fingerprint'] <> '{}'::jsonb
       OR jsonb_typeof(e->'session_id') IS DISTINCT FROM 'string' OR char_length(e->>'session_id') NOT BETWEEN 1 AND 255
       OR jsonb_typeof(e->'event_id') IS DISTINCT FROM 'string' OR char_length(e->>'event_id') NOT BETWEEN 1 AND 2048
       OR (e->>'event_id') ~ '[[:cntrl:]]'
       OR jsonb_typeof(e->'machine_id') IS DISTINCT FROM 'string' OR char_length(e->>'machine_id') NOT BETWEEN 1 AND 1024
       OR jsonb_typeof(e->'kind') IS DISTINCT FROM 'string' OR char_length(e->>'kind') NOT BETWEEN 1 AND 128
       OR jsonb_typeof(e->'source') IS DISTINCT FROM 'string' OR e->>'source' IS DISTINCT FROM NEW.harness
       OR jsonb_typeof(e->'ts') IS DISTINCT FROM 'string'
       OR (e->>'ts') !~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,9})?Z$'
       OR jsonb_typeof(e->'fingerprint') IS DISTINCT FROM 'string' OR (e->>'fingerprint') !~ '^s3[0-9a-f]{14}$' THEN
      NEW.work_group_refs := NULL;
      RETURN NEW;
    END IF;
  END LOOP;
  RETURN NEW;
END
$guard$;

CREATE TRIGGER session_directory_work_group_refs_guard
BEFORE INSERT OR UPDATE
ON sessions.session_directory
FOR EACH ROW EXECUTE FUNCTION sessions.session_directory_work_group_refs_guard();

-- Trigger-only helper: no runtime role needs to invoke it directly.
REVOKE ALL ON FUNCTION sessions.session_directory_work_group_refs_guard()
  FROM PUBLIC;

-- The producer's input: one row per live session and reference, for references at least two live sessions of the
-- workspace name. Each row is the session's earliest event naming it, whose locator still names a live physical
-- pointer of the session (the task-title reader's check). Ordered by reference, then session.
CREATE FUNCTION sessions.work_groups_ref_rows_v1(p_org_id text, p_workspace_id text, p_limit integer)
RETURNS TABLE (
  org_id text, workspace_id text, source text, session_id text,
  ref_kind text, ref_value text,
  evidence_event_id text, evidence_observed_at timestamptz,
  display_name text, state text
)
LANGUAGE plpgsql STABLE SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp AS $ref_rows$
BEGIN
  IF p_org_id IS NULL OR char_length(p_org_id) NOT BETWEEN 1 AND 512
     OR p_workspace_id IS NULL OR char_length(p_workspace_id) NOT BETWEEN 1 AND 512
     OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 10001 THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'work groups ref rows: invalid argument';
  END IF;

  RETURN QUERY
    WITH refs AS MATERIALIZED (
      SELECT d.org_id AS r_org, d.workspace_id AS r_ws, d.harness AS r_source, d.session_id AS r_session,
             d.agent_name AS r_name, d.state AS r_state,
             x.value->>'kind' AS r_kind, x.value->>'value' AS r_value, x.value->'event' AS r_event
        FROM sessions.session_directory AS d
        CROSS JOIN LATERAL jsonb_array_elements(d.work_group_refs) AS x(value)
       WHERE d.org_id=p_org_id AND d.workspace_id=p_workspace_id
         AND d.deleted_at IS NULL AND d.event_projection_ready AND d.work_group_refs IS NOT NULL
         AND x.value->'event'->>'source'=d.harness
         AND EXISTS (
           SELECT 1 FROM sessions.session_index AS p
            WHERE p.org_id=d.org_id AND p.workspace_id=d.workspace_id
              AND p.harness=d.harness AND p.deleted_at IS NULL
              AND (p.session_id=x.value->'event'->>'session_id'
                   OR coalesce(p.canonical_session_id,p.session_id)=x.value->'event'->>'session_id')
              AND coalesce(p.canonical_session_id,p.session_id)=d.session_id
         )
    ), shared AS (
      SELECT y.r_kind AS s_kind, y.r_value AS s_value
        FROM refs AS y
       GROUP BY y.r_kind, y.r_value
      HAVING count(DISTINCT (y.r_source, y.r_session)) >= 2
    )
    SELECT x.r_org, x.r_ws, x.r_source, x.r_session, x.r_kind, x.r_value,
           x.r_event->>'event_id', (x.r_event->>'ts')::timestamptz, x.r_name, x.r_state
      FROM refs AS x
      JOIN shared AS s ON s.s_kind=x.r_kind AND s.s_value=x.r_value
     ORDER BY x.r_kind COLLATE "C", x.r_value COLLATE "C", x.r_source COLLATE "C", x.r_session COLLATE "C"
     LIMIT p_limit;
END
$ref_rows$;

REVOKE ALL ON FUNCTION sessions.work_groups_ref_rows_v1(text,text,integer)
  FROM PUBLIC, anon, authenticated, service_role, search_consumer_runtime, bulls96_read_api;
GRANT EXECUTE ON FUNCTION sessions.work_groups_ref_rows_v1(text,text,integer) TO service_role;
