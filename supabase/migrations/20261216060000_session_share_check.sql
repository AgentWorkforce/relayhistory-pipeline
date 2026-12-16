-- SLOT 20261216060000. Share check: may THIS caller share THIS session by link? Read only.
-- Code only: applying this to any real database needs Khaliq's separate, explicit OK.
-- Route: GET /v1/sessions/:sessionId/share-check (src/session-read-api/session-share-check.ts, default off).
-- Contract: docs/session-read-api-design.md, "share-check".
--
-- One function, no table, no change to any existing object. The read role cannot see the ownership tables and has
-- no EXECUTE on the owner-erase proof, and sessions.session_index.user_id alone is a weaker rule than the proof, so
-- the decision is made here and only its verdict leaves.
--
-- Identity is never an argument: org, workspace and user are the transaction-local settings the read API binds from
-- the verified token (bulls96_read.org_id / workspace_id / user_id). Any of them unset raises.
--
-- Verdicts (the caller sees nothing else):
--   not_found        no live pointer row for this id and source; or ANY id form of it is receipted, fenced, scoped or
--                    owner-bound by an erase, tombstoned (pointer or directory row), or holds text known to be
--                    unscrubbed (scrub_quarantined: a share goes to strangers); or the caller deselected it
--                    (upload_deletions), reset all uploads after it was last indexed (upload_resets), or is being
--                    erased (operator_user_erasures). One answer for all of them.
--   eligible         a live pointer, none of the above, and the owner-erase proof (20261211001000
--                    ingest_owner_erase_proof, unchanged) says every row naming the session is the caller's
--   multiple_owners  the proof's `mixed`
--   not_owner        the proof's `foreign`
--   unprovable       anything else: an open or failed write obligation, an unattributable row, an ambiguous or
--                    oversized alias closure, or a proof verdict this function does not know. The route answers 503.
--
-- Stricter than the owner erase, deliberately: the erase may delete a partly tombstoned or deselected session, a
-- share must not publish one. It takes no lock: a plain read of one snapshot (STABLE), repeated on every page read.
CREATE FUNCTION sessions.session_share_check_for(p_source text,p_session text) RETURNS text
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $share_check$
DECLARE v_org text;v_ws text;v_user text;v_ids text[];v_proof text;
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_read_api');
 v_org:=nullif(current_setting('bulls96_read.org_id',true),'');
 v_ws:=nullif(current_setting('bulls96_read.workspace_id',true),'');
 v_user:=nullif(current_setting('bulls96_read.user_id',true),'');
 IF v_org IS NULL OR v_ws IS NULL OR v_user IS NULL THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='share check: tenant and user binding required';END IF;
 PERFORM sessions.ingest_identifier(to_jsonb(p_source),false),sessions.ingest_identifier(to_jsonb(p_session),false);

 IF NOT EXISTS(SELECT 1 FROM sessions.session_index AS s
   WHERE s.org_id=v_org AND s.workspace_id=v_ws AND s.harness=p_source AND s.deleted_at IS NULL
     AND(s.session_id=p_session OR s.canonical_session_id=p_session)) THEN RETURN 'not_found';END IF;

 BEGIN
  v_ids:=sessions.ingest_operator_erase_ids(v_org,v_ws,p_source,p_session);
 EXCEPTION WHEN SQLSTATE 'RH010' OR SQLSTATE 'RH013' THEN RETURN 'unprovable';
 END;

 IF EXISTS(SELECT 1 FROM sessions.session_erasure_fences AS f
    WHERE f.org_id=v_org AND f.workspace_id=v_ws AND f.source=p_source AND f.session_id=ANY(v_ids))
  OR EXISTS(SELECT 1 FROM sessions.session_erasure_receipts AS r
    WHERE r.org_id=v_org AND r.workspace_id=v_ws AND r.source=p_source AND r.session_id=ANY(v_ids))
  OR EXISTS(SELECT 1 FROM sessions.session_erasure_scopes AS sc
    WHERE sc.org_id=v_org AND sc.workspace_id=v_ws AND sc.source=p_source AND sc.target_session_id=ANY(v_ids))
  OR EXISTS(SELECT 1 FROM sessions.session_erasure_owner_bindings AS b
    WHERE b.org_id=v_org AND b.workspace_id=v_ws AND b.source=p_source AND b.session_id=ANY(v_ids))
  OR EXISTS(SELECT 1 FROM sessions.session_index AS s
    WHERE s.org_id=v_org AND s.workspace_id=v_ws AND s.harness=p_source AND(s.deleted_at IS NOT NULL OR s.scrub_quarantined)
      AND(s.session_id=ANY(v_ids) OR s.canonical_session_id=ANY(v_ids)))
  OR EXISTS(SELECT 1 FROM sessions.session_directory AS d
    WHERE d.org_id=v_org AND d.workspace_id=v_ws AND d.harness=p_source AND d.deleted_at IS NOT NULL
      AND d.session_id=ANY(v_ids))
  OR EXISTS(SELECT 1 FROM sessions.upload_deletions AS u
    WHERE u.org_id=v_org AND u.workspace_id=v_ws AND u.user_id=v_user AND u.source=p_source AND u.session_id=ANY(v_ids))
  -- A reset fences only the sessions the ledger names; a pointer it did not name stays live. Not indexed since = gone.
  OR EXISTS(SELECT 1 FROM sessions.upload_resets AS z JOIN sessions.session_index AS s
      ON s.org_id=v_org AND s.workspace_id=v_ws AND s.harness=p_source AND s.user_id=v_user AND s.indexed_at<=z.reset_at
     AND(s.session_id=ANY(v_ids) OR s.canonical_session_id=ANY(v_ids))
    WHERE z.org_id=v_org AND z.workspace_id=v_ws AND z.user_id=v_user)
  OR EXISTS(SELECT 1 FROM sessions.operator_user_erasures AS e
    WHERE e.org_id=v_org AND e.workspace_id=v_ws AND e.user_id=v_user AND e.state<>'bytes_verified') THEN
  RETURN 'not_found';
 END IF;

 v_proof:=sessions.ingest_owner_erase_proof(v_org,v_ws,p_source,v_ids,v_user);
 RETURN CASE v_proof WHEN 'owner' THEN 'eligible' WHEN 'mixed' THEN 'multiple_owners' WHEN 'foreign' THEN 'not_owner'
  ELSE 'unprovable' END;
END $share_check$;

REVOKE ALL ON FUNCTION sessions.session_share_check_for(text,text)
 FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest;
GRANT EXECUTE ON FUNCTION sessions.session_share_check_for(text,text) TO bulls96_read_api;
