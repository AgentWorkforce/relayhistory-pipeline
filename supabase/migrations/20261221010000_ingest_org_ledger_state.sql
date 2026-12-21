-- SLOT 20261221010000. Does THIS org have any SQL upload-ledger state? Read only.
-- Code only: applying this to any real database needs Khaliq's separate, explicit OK.
-- Caller: the ingest Worker's HTTP admission, only with INGEST_HTTP_ADMISSION_UNKNOWN_ORGS=refuse (default off;
-- src/session-ingest/http-admission-unknown-org.ts). Neon exit: an org with no SQL state is refused at HTTP admission
-- (a retryable 503) so it never enters the buffered SQL ledger; its desktops upload through the direct path, and its
-- fence-authority marker can then be written by the empty-ledger marker path, whose proof is exactly this predicate
-- (src/session-ingest/fence-authority-marker.ts MARKER_EMPTY_ORGS_SQL). Same tables, same org-scoped indexes, so an org
-- this function calls unknown is one the marker proof calls empty, and an org it calls known keeps today's buffered path.
--
-- One function, no table, no change to any existing object. Identity is the argument because the caller is the
-- trusted ingest role and the org comes from its verified signed identity, never from an upload body.
CREATE FUNCTION sessions.ingest_org_has_ledger_state(p jsonb) RETURNS boolean
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $org_state$
DECLARE v_org text;
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 IF p IS NULL OR jsonb_typeof(p)<>'object' OR (SELECT count(*) FROM jsonb_object_keys(p))<>1 OR NOT p ? 'orgId'
 THEN RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='org ledger state: {orgId} required';END IF;
 v_org:=sessions.ingest_identifier(p->'orgId',false);
 RETURN EXISTS(SELECT 1 FROM sessions.ingest_batches WHERE org_id=v_org)
  OR EXISTS(SELECT 1 FROM sessions.ingest_stage_intents WHERE org_id=v_org)
  OR EXISTS(SELECT 1 FROM sessions.ingest_lazy_native_slots WHERE org_id=v_org)
  OR EXISTS(SELECT 1 FROM sessions.ingest_record_revisions WHERE org_id=v_org)
  OR EXISTS(SELECT 1 FROM sessions.ingest_session_ownership WHERE org_id=v_org)
  OR EXISTS(SELECT 1 FROM sessions.upload_deletions WHERE org_id=v_org)
  OR EXISTS(SELECT 1 FROM sessions.upload_resets WHERE org_id=v_org);
END $org_state$;
REVOKE ALL ON FUNCTION sessions.ingest_org_has_ledger_state(jsonb) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION sessions.ingest_org_has_ledger_state(jsonb) TO bulls96_session_ingest;
