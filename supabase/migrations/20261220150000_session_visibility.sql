-- Batched session visibility for relay_tasks. Read only. Applying this migration to a real
-- database needs Khaliq's separate, explicit approval.
--
-- The caller supplies only candidate session keys. The tenant is rebound through the read-role
-- transaction; the route supplies its verified viewer, and the function matches that viewer's
-- current membership. Hidden, deleted, unknown and cross-tenant keys are indistinguishable.
CREATE FUNCTION sessions.session_visibility_v1(
  p_org_id text,
  p_workspace_id text,
  p_viewer text,
  p_sessions jsonb
)
RETURNS TABLE(source text, session_id text)
LANGUAGE plpgsql STABLE SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp AS $visibility$
BEGIN
  IF sessions.session_directory_read_api_scope(p_workspace_id) IS DISTINCT FROM p_org_id THEN
    RAISE EXCEPTION USING ERRCODE = '42501', MESSAGE = 'session visibility: tenant mismatch';
  END IF;
  IF p_viewer IS NULL OR char_length(p_viewer) NOT BETWEEN 1 AND 255
     OR p_sessions IS NULL OR jsonb_typeof(p_sessions) IS DISTINCT FROM 'array' THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'session visibility: invalid argument';
  END IF;
  IF jsonb_array_length(p_sessions) > 3000 THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'session visibility: invalid argument';
  END IF;
  IF EXISTS (
    SELECT 1
      FROM jsonb_array_elements(p_sessions) AS requested(value)
     WHERE CASE WHEN jsonb_typeof(requested.value) = 'object'
                THEN (SELECT count(*) FROM jsonb_object_keys(requested.value)) <> 2
                ELSE true END
        OR jsonb_typeof(requested.value->'source') IS DISTINCT FROM 'string'
        OR jsonb_typeof(requested.value->'sessionId') IS DISTINCT FROM 'string'
        OR char_length(requested.value->>'source') NOT BETWEEN 1 AND 64
        OR char_length(requested.value->>'sessionId') NOT BETWEEN 1 AND 255
        OR requested.value->>'source' ~ '[[:cntrl:]]'
        OR requested.value->>'sessionId' ~ '[[:cntrl:]]'
  ) THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'session visibility: invalid session reference';
  END IF;

  RETURN QUERY
  WITH requested AS (
    SELECT value->>'source' AS source, value->>'sessionId' AS session_id, ordinality
      FROM jsonb_array_elements(p_sessions) WITH ORDINALITY AS item(value, ordinality)
  ), deduplicated AS (
    SELECT r.source, r.session_id, min(r.ordinality) AS ordinality
      FROM requested AS r
     GROUP BY r.source, r.session_id
  )
  SELECT r.source, r.session_id
    FROM deduplicated AS r
    JOIN sessions.session_directory AS d
      ON d.org_id = p_org_id AND d.workspace_id = p_workspace_id
     AND d.harness = r.source AND d.session_id = r.session_id
     AND d.deleted_at IS NULL
    JOIN sessions.session_directory_users AS u
      ON u.org_id = d.org_id AND u.workspace_id = d.workspace_id
     AND u.harness = d.harness AND u.session_id = d.session_id
     AND u.user_id = p_viewer
   WHERE NOT EXISTS (
     SELECT 1 FROM sessions.session_erasure_fences AS f
      WHERE f.org_id = p_org_id AND f.workspace_id = p_workspace_id
        AND f.source = r.source AND f.session_id = r.session_id
   )
   ORDER BY r.ordinality;
END
$visibility$;

REVOKE ALL ON FUNCTION sessions.session_visibility_v1(text,text,text,jsonb)
  FROM PUBLIC, anon, authenticated, service_role, search_consumer_runtime,
    bulls96_session_ingest, bulls96_session_ingest_seeder;
GRANT EXECUTE ON FUNCTION sessions.session_visibility_v1(text,text,text,jsonb) TO bulls96_read_api;
