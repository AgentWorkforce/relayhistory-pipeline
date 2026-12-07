-- Slot 20261206212000. The first functioning work-group tier: sessions whose current declared task_title is
-- identical within one workspace. Each row carries the projected convergence-event fact that declared that exact
-- title, plus the directory's current agent label and lifecycle state. No transcript content is returned.
--
-- This enables nothing. The producer still requires WORK_GROUPS_PRODUCER_ENABLED="true" and both M3-1 control
-- rows. Applying this migration to a real database requires Khaliq's separate explicit approval.

CREATE FUNCTION sessions.work_groups_task_rows_v1(p_org_id text, p_workspace_id text, p_limit integer)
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

REVOKE ALL ON FUNCTION sessions.work_groups_task_rows_v1(text,text,integer)
  FROM PUBLIC, anon, authenticated, service_role, search_consumer_runtime, bulls96_read_api;
GRANT EXECUTE ON FUNCTION sessions.work_groups_task_rows_v1(text,text,integer) TO service_role;
