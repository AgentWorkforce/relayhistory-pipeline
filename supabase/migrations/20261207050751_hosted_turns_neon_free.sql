-- Read-side admission to the existing frozen Neon proof. The authenticated
-- tenant transaction supplies the org and workspace; the caller names only
-- a session in that workspace. The database proof is paired with verified
-- S3 manifest provenance by the hosted turns reader.
CREATE FUNCTION sessions.session_neon_free_for(p_workspace_id text, p_session_id text)
RETURNS boolean
LANGUAGE plpgsql STABLE SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $turns_neon_free$
DECLARE
  v_org text := sessions.session_directory_read_api_scope(p_workspace_id);
BEGIN
  IF p_session_id IS NULL OR length(p_session_id) NOT BETWEEN 1 AND 512 OR btrim(p_session_id) = '' THEN
    RETURN false;
  END IF;
  RETURN sessions.session_analysis_neon_free(v_org, p_workspace_id, p_session_id);
END
$turns_neon_free$;

REVOKE ALL ON FUNCTION sessions.session_neon_free_for(text,text)
  FROM PUBLIC, anon, authenticated, service_role;
GRANT EXECUTE ON FUNCTION sessions.session_neon_free_for(text,text) TO bulls96_read_api;

-- Bind the object's provenance to the exact indexed manifest bytes. The
-- existing session_index SELECT policy still pins tenant and workspace.
GRANT SELECT (manifest_etag) ON sessions.session_index TO bulls96_read_api;
