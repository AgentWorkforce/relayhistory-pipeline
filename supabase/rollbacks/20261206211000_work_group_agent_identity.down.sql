-- Remove opaque registration references and restore the first work-groups
-- spawn-row shape. Refused unless this exact migration is newest. Code only:
-- applying this rollback to a real database requires separate owner approval.
BEGIN ISOLATION LEVEL READ COMMITTED;
SET LOCAL lock_timeout = '5s';
SELECT pg_advisory_xact_lock(961996,1);
DO $rollback_guard$
DECLARE
  v_sha text;
BEGIN
  IF to_regclass('sessions.__96bulls_migrations') IS NULL THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='work group agent identity: migration ledger required';
  END IF;
  LOCK TABLE sessions.__96bulls_migrations IN SHARE ROW EXCLUSIVE MODE;
  IF EXISTS (
    SELECT 1 FROM sessions.__96bulls_migrations
     WHERE name LIKE 'upstream:%'
       AND name COLLATE "C" > 'upstream:20261206211000_work_group_agent_identity.sql'
  ) THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='work group agent identity: a later migration is applied; roll it back first';
  END IF;
  SELECT sha256 INTO v_sha
    FROM sessions.__96bulls_migrations
   WHERE name = 'upstream:20261206211000_work_group_agent_identity.sql'
   FOR UPDATE;
  IF NOT FOUND OR v_sha <> '85141d7f8319673778e57784cf53a6d46c2eaa7f2f90ab6577a49846565e6d30' THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='work group agent identity: own applied checksum required';
  END IF;
  -- Serialize the emptiness decision with every catalog write until DROP COLUMN commits. Without this lock,
  -- a writer could add a reference after the check and have the rollback silently discard it.
  LOCK TABLE sessions.session_directory_agents IN ACCESS EXCLUSIVE MODE;
  IF EXISTS (
    SELECT 1 FROM sessions.session_directory_agents WHERE registration_ref IS NOT NULL
  ) THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='work group agent identity: registration references remain';
  END IF;
END
$rollback_guard$;

DROP FUNCTION sessions.work_groups_spawn_rows_v1(text,text,integer);
CREATE FUNCTION sessions.work_groups_spawn_rows_v1(p_org_id text, p_workspace_id text, p_limit integer)
RETURNS TABLE (
  org_id text, workspace_id text, source text, relationship_uid text,
  parent_session_id text, child_session_id text, relationship_kind text,
  evidence_kind text, evidence_event_id text, evidence_observed_at timestamptz,
  parent_display_name text, parent_state text, child_display_name text, child_state text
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
           p.agent_name, p.state, c.agent_name, c.state
      FROM sessions.session_directory_relationships AS r
      JOIN sessions.session_directory AS p
        ON p.org_id=r.org_id AND p.workspace_id=r.workspace_id AND p.harness=r.harness
       AND p.session_id=r.parent_session_id AND p.deleted_at IS NULL
      JOIN sessions.session_directory AS c
        ON c.org_id=r.org_id AND c.workspace_id=r.workspace_id AND c.harness=r.harness
       AND c.session_id=r.child_session_id AND c.deleted_at IS NULL
     WHERE r.org_id=p_org_id AND r.workspace_id=p_workspace_id
       AND r.relationship_kind IN ('spawn','subagent') AND r.evidence_kind='tool_use'
       AND r.evidence_event_id IS NOT NULL AND r.evidence_observed_at IS NOT NULL
     ORDER BY r.harness COLLATE "C", r.parent_session_id COLLATE "C",
              r.child_session_id COLLATE "C", r.relationship_uid COLLATE "C"
     LIMIT p_limit;
END
$spawn_rows$;

REVOKE ALL ON FUNCTION sessions.work_groups_spawn_rows_v1(text,text,integer) FROM PUBLIC;
DO $restore_acl$
DECLARE
  v_role text;
BEGIN
  FOREACH v_role IN ARRAY ARRAY[
    'anon', 'authenticated', 'service_role', 'bulls96_read_api',
    'search_consumer_runtime', 'bulls96_session_ingest', 'bulls96_session_ingest_seeder'
  ] LOOP
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = v_role) THEN
      EXECUTE format(
        'REVOKE ALL ON FUNCTION sessions.work_groups_spawn_rows_v1(text,text,integer) FROM %I',
        v_role
      );
    END IF;
  END LOOP;
  IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'service_role') THEN
    GRANT EXECUTE ON FUNCTION sessions.work_groups_spawn_rows_v1(text,text,integer) TO service_role;
  END IF;
END
$restore_acl$;

DROP INDEX sessions.session_directory_agents_one_registration_idx;
ALTER TABLE sessions.session_directory_agents
  DROP CONSTRAINT session_directory_agents_registration_ref_check,
  DROP COLUMN registration_ref;

DELETE FROM sessions.__96bulls_migrations
 WHERE name = 'upstream:20261206211000_work_group_agent_identity.sql'
   AND sha256 = '85141d7f8319673778e57784cf53a6d46c2eaa7f2f90ab6577a49846565e6d30';
COMMIT;
