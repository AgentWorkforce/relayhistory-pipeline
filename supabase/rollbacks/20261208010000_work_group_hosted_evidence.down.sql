-- Remove hosted evidence only when no locator or completed spawn projection
-- remains. Applying this rollback to a real database requires separate owner
-- approval.
BEGIN ISOLATION LEVEL READ COMMITTED;
SET LOCAL lock_timeout = '5s';
SELECT pg_advisory_xact_lock(961996,1);
DO $rollback_guard$
DECLARE
  v_sha text;
BEGIN
  IF to_regclass('sessions.__96bulls_migrations') IS NULL THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='work group hosted evidence: migration ledger required';
  END IF;
  LOCK TABLE sessions.__96bulls_migrations IN SHARE ROW EXCLUSIVE MODE;
  IF EXISTS (
    SELECT 1 FROM sessions.__96bulls_migrations
     WHERE name LIKE 'upstream:%'
       AND name COLLATE "C" > 'upstream:20261208010000_work_group_hosted_evidence.sql'
  ) THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='work group hosted evidence: a later migration is applied; roll it back first';
  END IF;
  SELECT sha256 INTO v_sha
    FROM sessions.__96bulls_migrations
   WHERE name = 'upstream:20261208010000_work_group_hosted_evidence.sql'
   FOR UPDATE;
  IF NOT FOUND OR v_sha <> '69684c9ad2346255626928f369d9aedf774ffc60723d49f8a06d4c02435532b0' THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='work group hosted evidence: own applied checksum required';
  END IF;

  -- Serialize the emptiness decision with the event/catalog writers and the
  -- explicit bootstrap until both DROP operations commit. A concurrent writer
  -- cannot add projected evidence or marked-page membership after this check.
  LOCK TABLE sessions.session_directory,
             sessions.work_group_evidence_bootstrap_members
    IN ACCESS EXCLUSIVE MODE;
  IF EXISTS (
    SELECT 1 FROM sessions.session_directory
     WHERE task_title_event IS NOT NULL
        OR work_group_spawn_evidence_version <> 0
        OR work_group_spawn_evidence_projected_at IS NOT NULL
  ) OR EXISTS (
    SELECT 1 FROM sessions.work_group_evidence_bootstrap_members
  ) THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='work group hosted evidence: projected evidence remains';
  END IF;
END
$rollback_guard$;

CREATE OR REPLACE FUNCTION sessions.work_groups_task_rows_v1(p_org_id text, p_workspace_id text, p_limit integer)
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
           evidence.event_id, evidence.ts, d.task_title, d.agent_name, d.state
      FROM sessions.session_directory AS d
      JOIN LATERAL (
        SELECT e.event_id, e.ts
          FROM sessions.session_event_facts AS e
         WHERE e.org_id=d.org_id AND e.workspace_id=d.workspace_id
           AND e.source=d.harness AND e.session_id=d.session_id
           AND e.task_title=d.task_title
         ORDER BY e.ts DESC, e.event_id COLLATE "C" DESC
         LIMIT 1
      ) AS evidence ON true
     WHERE d.org_id=p_org_id AND d.workspace_id=p_workspace_id
       AND d.deleted_at IS NULL AND d.task_title IS NOT NULL
     ORDER BY d.harness COLLATE "C", d.session_id COLLATE "C"
     LIMIT p_limit;
END
$task_rows$;

CREATE OR REPLACE FUNCTION sessions.work_groups_spawn_rows_v1(p_org_id text, p_workspace_id text, p_limit integer)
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

DROP TRIGGER session_directory_work_group_evidence_guard ON sessions.session_directory;
DROP FUNCTION sessions.session_directory_work_group_evidence_guard();
DROP TABLE sessions.work_group_evidence_bootstrap_members;

ALTER TABLE sessions.session_directory
  DROP CONSTRAINT session_directory_task_title_event_shape,
  DROP CONSTRAINT session_directory_work_group_spawn_evidence_state,
  DROP COLUMN task_title_event,
  DROP COLUMN work_group_spawn_evidence_version,
  DROP COLUMN work_group_spawn_evidence_projected_at;

DELETE FROM sessions.__96bulls_migrations
 WHERE name = 'upstream:20261208010000_work_group_hosted_evidence.sql'
   AND sha256 = '69684c9ad2346255626928f369d9aedf774ffc60723d49f8a06d4c02435532b0';
COMMIT;
