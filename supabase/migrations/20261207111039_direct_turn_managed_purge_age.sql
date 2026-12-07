-- Track managed S3 cleanup after the direct-turn fence handoff has finished.
CREATE INDEX ingest_managed_turn_purge_generations
  ON sessions.ingest_publication_generations (generation)
  WHERE origin_id='relayhistory:conversation_turns:v1';

CREATE FUNCTION sessions.ingest_managed_turn_purge_age(p jsonb) RETURNS integer
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp
AS $managed_turn_purge_age$
DECLARE v_origin_sha256 text:=p->>'originSha256'; v_oldest timestamptz;
BEGIN
  PERFORM sessions.ingest_require_role('bulls96_session_ingest');
  PERFORM sessions.ingest_exact_keys(p,ARRAY['generation','originSha256']);
  PERFORM sessions.ingest_require_generation(p->>'generation');
  PERFORM sessions.ingest_publication_origin_validate('s3',v_origin_sha256);
  SELECT min(least(g.retired_at,d.deleted_at)) INTO v_oldest
  FROM sessions.ingest_publication_generations g
  JOIN sessions.ingest_publication_generation_origins z USING (generation)
  LEFT JOIN sessions.upload_deletions d ON
    (d.org_id,d.workspace_id,d.user_id,d.origin_id,d.source,d.session_id)=
    (g.org_id,g.workspace_id,g.user_id,g.origin_id,g.source,g.session_id)
  WHERE g.origin_id='relayhistory:conversation_turns:v1'
    AND z.storage_provider='s3' AND z.storage_origin_sha256=v_origin_sha256
    AND (g.state='retired' OR d.deleted_at IS NOT NULL)
    AND EXISTS (SELECT 1 FROM sessions.ingest_publication_objects o
      WHERE o.generation=g.generation AND o.cleanup_state IN ('live','retired'));
  RETURN least(2147483647,greatest(0,floor(extract(epoch FROM clock_timestamp()-v_oldest))))::integer;
END
$managed_turn_purge_age$;
REVOKE ALL ON FUNCTION sessions.ingest_managed_turn_purge_age(jsonb)
  FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,bulls96_session_ingest_seeder,search_consumer_runtime,bulls96_read_api;
GRANT EXECUTE ON FUNCTION sessions.ingest_managed_turn_purge_age(jsonb) TO bulls96_session_ingest;
