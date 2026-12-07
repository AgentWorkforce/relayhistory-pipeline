-- Hosted work-group evidence. The task-title tier cites the exact canonical
-- declaration event selected by DirectoryEventsBuilder. Spawn storage remains
-- fail-closed: a completed catalog pass is necessary, but the reader still
-- requires a resolved event id/time and the current catalog-only projection
-- cannot supply them. No transcript text is stored here.
--
-- This enables nothing. The route and producer remain default-off and retain
-- their existing process flags, control rows and secret gate. Reprojection is
-- a separate, explicit operator job after the new writer is deployed.

SET LOCAL lock_timeout = '5s';

ALTER TABLE sessions.session_directory
  ADD COLUMN task_title_event jsonb,
  ADD COLUMN work_group_spawn_evidence_version smallint NOT NULL DEFAULT 0,
  ADD COLUMN work_group_spawn_evidence_projected_at timestamptz;

ALTER TABLE sessions.session_directory
  ADD CONSTRAINT session_directory_task_title_event_shape CHECK (
    task_title_event IS NULL OR (
      jsonb_typeof(task_title_event) = 'object'
      AND octet_length(task_title_event::text) <= 8192
      AND task_title_event ?& ARRAY['session_id','event_id','machine_id','kind','source','ts','fingerprint']
      AND task_title_event - ARRAY['session_id','event_id','machine_id','kind','source','ts','fingerprint'] = '{}'::jsonb
      AND task_title IS NOT NULL AND deleted_at IS NULL AND event_projection_ready
      AND jsonb_typeof(task_title_event->'session_id') IS NOT DISTINCT FROM 'string'
      AND char_length(task_title_event->>'session_id') BETWEEN 1 AND 255
      AND jsonb_typeof(task_title_event->'event_id') IS NOT DISTINCT FROM 'string'
      AND char_length(task_title_event->>'event_id') BETWEEN 1 AND 2048
      AND task_title_event->>'event_id' !~ '[[:cntrl:]]'
      AND jsonb_typeof(task_title_event->'machine_id') IS NOT DISTINCT FROM 'string'
      AND char_length(task_title_event->>'machine_id') BETWEEN 1 AND 1024
      AND jsonb_typeof(task_title_event->'kind') IS NOT DISTINCT FROM 'string'
      AND char_length(task_title_event->>'kind') BETWEEN 1 AND 128
      AND jsonb_typeof(task_title_event->'source') IS NOT DISTINCT FROM 'string'
      AND char_length(task_title_event->>'source') BETWEEN 1 AND 255
      AND jsonb_typeof(task_title_event->'ts') IS NOT DISTINCT FROM 'string'
      AND char_length(task_title_event->>'ts') BETWEEN 20 AND 64
      AND (task_title_event->>'ts')::timestamptz IS NOT NULL
      AND jsonb_typeof(task_title_event->'fingerprint') IS NOT DISTINCT FROM 'string'
      AND (task_title_event->>'fingerprint') ~ '^s3[0-9a-f]{14}$'
    )
  ),
  ADD CONSTRAINT session_directory_work_group_spawn_evidence_state CHECK (
    work_group_spawn_evidence_version BETWEEN 0 AND 1
    AND (work_group_spawn_evidence_version = 0) =
        (work_group_spawn_evidence_projected_at IS NULL)
  );

-- An operator bootstrap page records exactly the rows it invalidated. The
-- opaque resume cursor carries its prior keyset position and run id; a
-- restarted process polls this owner-only membership instead of every row in
-- the key range, so unrelated catch-up work cannot wedge the page. Erasure
-- keeps only the run and ordinal needed to preserve the page count.
CREATE TABLE sessions.work_group_evidence_bootstrap_members (
  run_id uuid NOT NULL,
  member_no smallint NOT NULL CHECK (member_no BETWEEN 1 AND 500),
  org_id text,
  workspace_id text,
  harness text,
  session_id text,
  erased boolean NOT NULL DEFAULT false,
  created_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (run_id,member_no),
  CHECK (
    (NOT erased AND org_id IS NOT NULL AND workspace_id IS NOT NULL
      AND harness IS NOT NULL AND session_id IS NOT NULL)
    OR
    (erased AND org_id IS NULL AND workspace_id IS NULL
      AND harness IS NULL AND session_id IS NULL)
  )
);
CREATE UNIQUE INDEX work_group_evidence_bootstrap_live_member
  ON sessions.work_group_evidence_bootstrap_members
  (run_id,org_id,workspace_id,harness,session_id)
  WHERE NOT erased;
ALTER TABLE sessions.work_group_evidence_bootstrap_members ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON TABLE sessions.work_group_evidence_bootstrap_members
  FROM PUBLIC, anon, authenticated, service_role;

-- Every readiness invalidation makes both evidence tiers unreadable. This
-- covers pointer triggers, incomplete passes, repair tools and tombstones; the
-- normal writer later restores the locator/version under its existing epoch
-- and complete-source fence. Tombstone and hard-delete paths also scrub exact
-- bootstrap membership so privacy erasure retains no session identifiers.
CREATE FUNCTION sessions.session_directory_work_group_evidence_guard()
RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp AS $guard$
BEGIN
  IF TG_OP = 'DELETE' THEN
    -- Preserve the opaque batch cardinality used by a saved cursor while
    -- removing every tenant/session identifier as part of the erase.
    UPDATE sessions.work_group_evidence_bootstrap_members AS m
       SET erased=true,org_id=NULL,workspace_id=NULL,harness=NULL,session_id=NULL
     WHERE NOT m.erased
       AND (m.org_id,m.workspace_id,m.harness,m.session_id)=
           (OLD.org_id,OLD.workspace_id,OLD.harness,OLD.session_id);
    RETURN OLD;
  END IF;

  IF NEW.deleted_at IS NOT NULL THEN
    UPDATE sessions.work_group_evidence_bootstrap_members AS m
       SET erased=true,org_id=NULL,workspace_id=NULL,harness=NULL,session_id=NULL
     WHERE NOT m.erased
       AND (m.org_id,m.workspace_id,m.harness,m.session_id)=
           (NEW.org_id,NEW.workspace_id,NEW.harness,NEW.session_id);
  END IF;

  IF NEW.deleted_at IS NOT NULL OR NOT NEW.event_projection_ready THEN
    NEW.task_title_event := NULL;
    NEW.work_group_spawn_evidence_version := 0;
    NEW.work_group_spawn_evidence_projected_at := NULL;
  ELSIF NEW.task_title IS NULL THEN
    NEW.task_title_event := NULL;
  ELSIF TG_OP = 'UPDATE'
    AND NEW.task_title IS DISTINCT FROM OLD.task_title
    AND NEW.task_title_event IS NOT DISTINCT FROM OLD.task_title_event THEN
    -- A title-only write has no declaration evidence. It may keep the last
    -- good directory metadata, but can no longer enter a task group.
    NEW.task_title_event := NULL;
  END IF;
  RETURN NEW;
END
$guard$;

CREATE TRIGGER session_directory_work_group_evidence_guard
BEFORE INSERT OR UPDATE OF deleted_at,event_projection_ready,task_title,task_title_event OR DELETE
ON sessions.session_directory
FOR EACH ROW EXECUTE FUNCTION sessions.session_directory_work_group_evidence_guard();

-- Trigger-only helper: no runtime role needs to invoke it directly.
REVOKE ALL ON FUNCTION sessions.session_directory_work_group_evidence_guard()
  FROM PUBLIC;

CREATE OR REPLACE FUNCTION sessions.work_groups_task_rows_v1(
  p_org_id text, p_workspace_id text, p_limit integer
)
RETURNS TABLE (
  org_id text, workspace_id text, source text, session_id text,
  evidence_event_id text, evidence_observed_at timestamptz, task_title text,
  display_name text, state text
)
LANGUAGE plpgsql STABLE SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp AS $task_rows$
BEGIN
  IF p_org_id IS NULL OR char_length(p_org_id) NOT BETWEEN 1 AND 512
     OR p_workspace_id IS NULL OR char_length(p_workspace_id) NOT BETWEEN 1 AND 512
     OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 10001 THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'work groups task rows: invalid argument';
  END IF;

  RETURN QUERY
    SELECT d.org_id, d.workspace_id, d.harness, d.session_id,
           d.task_title_event->>'event_id',
           (d.task_title_event->>'ts')::timestamptz,
           d.task_title, d.agent_name, d.state
      FROM sessions.session_directory AS d
     WHERE d.org_id=p_org_id AND d.workspace_id=p_workspace_id
       AND d.deleted_at IS NULL AND d.event_projection_ready
       AND d.task_title IS NOT NULL AND d.task_title_event IS NOT NULL
       -- A row is exportable only when the complete locator still names a live
       -- physical pointer in this tenant/source whose canonical identity is d.
       AND d.task_title_event ?& ARRAY['session_id','event_id','machine_id','kind','source','ts','fingerprint']
       AND d.task_title_event->>'source'=d.harness
       AND EXISTS (
         SELECT 1 FROM sessions.session_index AS p
          WHERE p.org_id=d.org_id AND p.workspace_id=d.workspace_id
            AND p.harness=d.harness AND p.deleted_at IS NULL
            AND (p.session_id=d.task_title_event->>'session_id'
                 OR coalesce(p.canonical_session_id,p.session_id)=d.task_title_event->>'session_id')
            AND coalesce(p.canonical_session_id,p.session_id)=d.session_id
       )
     ORDER BY d.harness COLLATE "C", d.session_id COLLATE "C"
     LIMIT p_limit;
END
$task_rows$;

CREATE OR REPLACE FUNCTION sessions.work_groups_spawn_rows_v1(
  p_org_id text, p_workspace_id text, p_limit integer
)
RETURNS TABLE (
  org_id text, workspace_id text, source text, relationship_uid text,
  parent_session_id text, child_session_id text, relationship_kind text,
  evidence_kind text, evidence_event_id text, evidence_observed_at timestamptz,
  parent_display_name text, parent_registration_name text, parent_registration_ref text, parent_state text,
  child_display_name text, child_registration_name text, child_registration_ref text, child_state text
)
LANGUAGE plpgsql STABLE SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp AS $spawn_rows$
BEGIN
  IF p_org_id IS NULL OR char_length(p_org_id) NOT BETWEEN 1 AND 512
     OR p_workspace_id IS NULL OR char_length(p_workspace_id) NOT BETWEEN 1 AND 512
     OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 10001 THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'work groups spawn rows: invalid argument';
  END IF;
  RETURN QUERY
    SELECT r.org_id, r.workspace_id, r.harness, r.relationship_uid,
           r.parent_session_id, r.child_session_id, r.relationship_kind, r.evidence_kind,
           r.evidence_event_id, r.evidence_observed_at,
           p.agent_name, pa.agent_name, pa.registration_ref, p.state,
           c.agent_name, ca.agent_name, ca.registration_ref, c.state
      FROM sessions.session_directory_relationships AS r
      JOIN sessions.session_directory AS p
        ON p.org_id=r.org_id AND p.workspace_id=r.workspace_id AND p.harness=r.harness
       AND p.session_id=r.parent_session_id AND p.deleted_at IS NULL
      JOIN sessions.session_directory AS c
        ON c.org_id=r.org_id AND c.workspace_id=r.workspace_id AND c.harness=r.harness
       AND c.session_id=r.child_session_id AND c.deleted_at IS NULL
      LEFT JOIN sessions.session_directory_agents AS pa
        ON pa.org_id=p.org_id AND pa.workspace_id=p.workspace_id AND pa.harness=p.harness
       AND pa.session_id=p.session_id AND pa.registration_ref IS NOT NULL
      LEFT JOIN sessions.session_directory_agents AS ca
        ON ca.org_id=c.org_id AND ca.workspace_id=c.workspace_id AND ca.harness=c.harness
       AND ca.session_id=c.session_id AND ca.registration_ref IS NOT NULL
     WHERE r.org_id=p_org_id AND r.workspace_id=p_workspace_id
       AND p.event_projection_ready AND p.work_group_spawn_evidence_version=1
       AND c.event_projection_ready
       AND r.relationship_kind IN ('spawn','subagent') AND r.evidence_kind='tool_use'
       AND r.evidence_event_id IS NOT NULL AND r.evidence_observed_at IS NOT NULL
     ORDER BY r.harness COLLATE "C", r.parent_session_id COLLATE "C",
              r.child_session_id COLLATE "C", r.relationship_uid COLLATE "C"
     LIMIT p_limit;
END
$spawn_rows$;
