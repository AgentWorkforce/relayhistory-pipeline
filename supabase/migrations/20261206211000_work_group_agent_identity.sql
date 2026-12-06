-- Attach one opaque Relay registration id to its recorded registration name.
-- The id alphabet deliberately excludes `@`, so an Agent Relay address (and
-- its machine hostname) cannot enter the directory or work-group response.
-- Code only: applying this migration to any real database requires separate
-- owner approval.

SET LOCAL lock_timeout = '5s';

ALTER TABLE sessions.session_directory_agents
  ADD COLUMN registration_ref text;

ALTER TABLE sessions.session_directory_agents
  ADD CONSTRAINT session_directory_agents_registration_ref_check
    CHECK (registration_ref IS NULL OR registration_ref ~ '^[A-Za-z0-9_-]{1,128}$') NOT VALID;
ALTER TABLE sessions.session_directory_agents
  VALIDATE CONSTRAINT session_directory_agents_registration_ref_check;

CREATE UNIQUE INDEX session_directory_agents_one_registration_idx
  ON sessions.session_directory_agents (org_id, workspace_id, harness, session_id)
  WHERE registration_ref IS NOT NULL;

-- The return shape is additive, so PostgreSQL requires a drop/recreate rather
-- than CREATE OR REPLACE. The service_role grant is restored below.
DROP FUNCTION sessions.work_groups_spawn_rows_v1(text,text,integer);
CREATE FUNCTION sessions.work_groups_spawn_rows_v1(p_org_id text, p_workspace_id text, p_limit integer)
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
       AND r.relationship_kind IN ('spawn','subagent') AND r.evidence_kind='tool_use'
       AND r.evidence_event_id IS NOT NULL AND r.evidence_observed_at IS NOT NULL
     ORDER BY r.harness COLLATE "C", r.parent_session_id COLLATE "C",
              r.child_session_id COLLATE "C", r.relationship_uid COLLATE "C"
     LIMIT p_limit;
END
$spawn_rows$;

REVOKE ALL ON FUNCTION sessions.work_groups_spawn_rows_v1(text,text,integer)
  FROM PUBLIC, anon, authenticated, service_role, bulls96_read_api,
    search_consumer_runtime, bulls96_session_ingest, bulls96_session_ingest_seeder;
GRANT EXECUTE ON FUNCTION sessions.work_groups_spawn_rows_v1(text,text,integer) TO service_role;
