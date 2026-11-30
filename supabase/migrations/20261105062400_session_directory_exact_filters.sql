-- Additive native list filters. Exact full project_id equality and inclusive last-activity
-- since/until bounds are ANDed with every existing q/list/readiness predicate before
-- keyset and LIMIT. No old function, table, index, role or table grant changes.
-- Scope is the existing bulls96_read_api read-only tenant boundary. No live apply here.
-- The reader opts in with READ_API_SESSION_LIST_FILTERS=true; absence preserves the old route.
CREATE FUNCTION sessions.query_session_directory_exact_for(
  p_workspace_id text,
  p_free text[],
  p_not_free text[],
  p_title text[],
  p_not_title text[],
  p_project text[],
  p_not_project text[],
  p_harness text[],
  p_not_harness text[],
  p_agent_terms text[],
  p_not_agent_terms text[],
  p_id text[],
  p_not_id text[],
  p_active boolean,
  p_sources text[],
  p_not_sources text[],
  p_project_contains text,
  p_user_ids text[],
  p_agent text,
  p_last_ts_after timestamptz,
  p_last_ts_before timestamptz,
  p_first_ts_after timestamptz,
  p_first_ts_before timestamptz,
  p_cursor_last_activity_at timestamptz,
  p_cursor_session_id text,
  p_cursor_harness text,
  p_limit integer,
  p_ready_only boolean,
  p_exact_project text,
  p_since timestamptz,
  p_until timestamptz
)
RETURNS TABLE (
  org_id text, workspace_id text, harness text, session_id text,
  created_at timestamptz, last_activity_at timestamptz,
  title text, task_title text, agent_names text[], project_id text,
  project_key text, project_key_method text, git_repo text, git_branch text,
  initial_commit text, originator text, agent_version text, models text[],
  state text, event_count bigint, input_tokens bigint, output_tokens bigint,
  cost_usd_micros bigint, machine_ids text[], user_ids text[],
  parent_session_ids text[], child_session_count integer,
  short_summary text, short_summary_generated_at timestamptz,
  catalog_projected_at timestamptz, projected_at timestamptz,
  events_ready boolean, event_projected_at timestamptz
)
LANGUAGE plpgsql STABLE SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp AS $query_readiness$
DECLARE
  v_org text;
  v_has_cursor boolean;
  v_project text;
  v_agent text;
BEGIN
  IF p_workspace_id IS NULL THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'session query: workspace is required';
  END IF;
  -- Role guard and tenant pin; refuses (42501) before any value is read.
  v_org := sessions.session_directory_read_api_scope(p_workspace_id);

  IF p_limit IS NULL OR p_limit < 1 OR p_limit > 200 THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'session query: limit must be 1 to 200';
  END IF;
  v_has_cursor := p_cursor_last_activity_at IS NOT NULL OR p_cursor_session_id IS NOT NULL
    OR p_cursor_harness IS NOT NULL;
  IF v_has_cursor AND (p_cursor_last_activity_at IS NULL OR p_cursor_session_id IS NULL
       OR p_cursor_harness IS NULL) THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'session query: cursor is incomplete';
  END IF;
  PERFORM sessions.session_directory_query_check(
    p_free, p_not_free, p_title, p_not_title, p_project, p_not_project, p_harness, p_not_harness,
    p_agent_terms, p_not_agent_terms, p_id, p_not_id, p_sources, p_not_sources, p_project_contains,
    p_user_ids, p_agent, p_last_ts_after, p_last_ts_before, p_first_ts_after, p_first_ts_before);
  IF p_exact_project IS NOT NULL AND (char_length(p_exact_project) NOT BETWEEN 1 AND 255 OR btrim(p_exact_project) = '') THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'session list: exact project must be 1 to 255 characters';
  END IF;
  IF p_since IS NOT NULL AND p_until IS NOT NULL AND p_since > p_until THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'session list: since must not be later than until';
  END IF;
  v_project := btrim(p_project_contains);
  v_agent := lower(btrim(p_agent));

  RETURN QUERY EXECUTE
    'SELECT d.org_id, d.workspace_id, d.harness, d.session_id, d.created_at, d.last_activity_at,'
    || ' d.title, d.task_title, d.agent_names, d.project_id, d.project_key, d.project_key_method,'
    || ' d.git_repo, d.git_branch, d.initial_commit, d.originator, d.agent_version,'
    || ' ARRAY(SELECT DISTINCT x FROM unnest(d.catalog_models || ARRAY[d.model]) AS x'
    ||       ' WHERE x IS NOT NULL AND x <> '''' ORDER BY x) AS models,'
    || ' d.state, d.event_count, d.input_tokens, d.output_tokens, d.cost_usd_micros,'
    || ' d.machine_ids, d.user_ids,'
    || ' ARRAY(SELECT DISTINCT r.parent_session_id FROM sessions.session_directory_relationships AS r'
    ||       ' WHERE r.org_id = d.org_id AND r.workspace_id = d.workspace_id AND r.harness = d.harness'
    ||       ' AND r.child_session_id = d.session_id ORDER BY 1 LIMIT 64) AS parent_session_ids,'
    || ' (SELECT count(*) FROM sessions.session_directory_relationships AS r'
    ||       ' WHERE r.org_id = d.org_id AND r.workspace_id = d.workspace_id AND r.harness = d.harness'
    ||       ' AND r.parent_session_id = d.session_id)::integer AS child_session_count,'
    || ' d.short_summary, d.short_summary_generated_at, d.catalog_projected_at, d.projected_at,'
    || ' (d.event_projection_ready AND d.event_projection_version = 1) AS events_ready,'
    || ' d.event_projected_at'
    || ' FROM sessions.session_directory AS d'
    || ' WHERE d.org_id = $1 AND d.workspace_id = $2 AND d.deleted_at IS NULL'
    || sessions.session_directory_query_where(
         cardinality(p_free), cardinality(p_not_free), cardinality(p_title), cardinality(p_not_title),
         cardinality(p_project), cardinality(p_not_project), cardinality(p_harness), cardinality(p_not_harness),
         cardinality(p_agent_terms), cardinality(p_not_agent_terms), cardinality(p_id), cardinality(p_not_id),
         p_active IS NOT NULL, coalesce(cardinality(p_sources), 0) > 0, coalesce(cardinality(p_not_sources), 0) > 0,
         v_project IS NOT NULL, coalesce(cardinality(p_user_ids), 0) > 0, v_agent IS NOT NULL,
         p_last_ts_after IS NOT NULL, p_last_ts_before IS NOT NULL,
         p_first_ts_after IS NOT NULL, p_first_ts_before IS NOT NULL)
    -- Structured filters narrow the full candidate set, never an already limited page.
    -- The C collation makes full project identity equality case-sensitive and exact.
    || CASE WHEN p_exact_project IS NOT NULL THEN ' AND d.project_id COLLATE "C" = $29 COLLATE "C"' ELSE '' END
    || CASE WHEN p_since IS NOT NULL THEN ' AND d.last_activity_at >= $30' ELSE '' END
    || CASE WHEN p_until IS NOT NULL THEN ' AND d.last_activity_at <= $31' ELSE '' END
    || CASE WHEN p_ready_only THEN ' AND d.event_projection_ready AND d.event_projection_version = 1' ELSE '' END
    || CASE WHEN v_has_cursor THEN ' AND (d.last_activity_at, d.session_id, d.harness) < ($25, $26, $27)' ELSE '' END
    || ' ORDER BY d.last_activity_at DESC, d.session_id DESC, d.harness DESC LIMIT $28'
  USING v_org, p_workspace_id,
        sessions.session_directory_query_like(p_free), sessions.session_directory_query_like(p_not_free),
        sessions.session_directory_query_like(p_title), sessions.session_directory_query_like(p_not_title),
        sessions.session_directory_query_like(p_project), sessions.session_directory_query_like(p_not_project),
        p_harness, p_not_harness,
        sessions.session_directory_query_like(p_agent_terms), sessions.session_directory_query_like(p_not_agent_terms),
        sessions.session_directory_query_like(p_id), sessions.session_directory_query_like(p_not_id),
        p_active, p_sources, p_not_sources,
        CASE WHEN v_project IS NULL THEN NULL
             ELSE '%' || replace(replace(replace(v_project, '\', '\\'), '%', '\%'), '_', '\_') || '%' END,
        p_user_ids, v_agent, p_last_ts_after, p_last_ts_before, p_first_ts_after, p_first_ts_before,
        p_cursor_last_activity_at, p_cursor_session_id, p_cursor_harness, p_limit + 1, p_exact_project, p_since, p_until;
END
$query_readiness$;

REVOKE ALL ON FUNCTION sessions.query_session_directory_exact_for(text,text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],boolean,text[],text[],text,text[],text,timestamptz,timestamptz,timestamptz,timestamptz,timestamptz,text,text,integer,boolean,text,timestamptz,timestamptz) FROM PUBLIC, anon, authenticated, service_role;
GRANT EXECUTE ON FUNCTION sessions.query_session_directory_exact_for(text,text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],boolean,text[],text[],text,text[],text,timestamptz,timestamptz,timestamptz,timestamptz,timestamptz,text,text,integer,boolean,text,timestamptz,timestamptz) TO bulls96_read_api;
-- Remove grants inherited from owner default privileges, exactly as the neighbouring readers.
DO $revoke$
DECLARE v_fn regprocedure := 'sessions.query_session_directory_exact_for(text,text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],boolean,text[],text[],text,text[],text,timestamptz,timestamptz,timestamptz,timestamptz,timestamptz,text,text,integer,boolean,text,timestamptz,timestamptz)'::regprocedure; v_grantee text;
BEGIN
  FOR v_grantee IN
    SELECT r.rolname FROM pg_proc AS p
    CROSS JOIN LATERAL aclexplode(coalesce(p.proacl, acldefault('f', p.proowner))) AS a
    JOIN pg_roles AS r ON r.oid = a.grantee
    WHERE p.oid = v_fn AND a.privilege_type = 'EXECUTE' AND a.grantee <> p.proowner AND r.rolname <> 'bulls96_read_api'
  LOOP EXECUTE format('REVOKE ALL ON FUNCTION %s FROM %I', v_fn, v_grantee); END LOOP;
END $revoke$;
