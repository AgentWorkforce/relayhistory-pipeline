-- SLOT 20261216060000. Share check: may THIS caller share THIS session by link? Read only.
-- Code only: applying this to any real database needs Khaliq's separate, explicit OK.
-- Routes, both default off: GET /v1/sessions/:sessionId/share-check (src/session-read-api/session-share-check.ts) and
-- .../share-transcript (session-share-transcript.ts). Contract: docs/session-read-api-design.md.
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
--                    unscrubbed (scrub_quarantined: a share goes to strangers); or the caller EVER deselected it
--                    (upload_deletions, ingest_fence_versions), reset all uploads after any of it was stored (upload_resets, p_oldest), or is being
--                    erased (operator_user_erasures); or its stored name cannot be traced to the one its deletions are kept
--                    under (next paragraph). One answer for all of them.
--   eligible         a live pointer, none of the above, and the owner-erase proof (20261211001000
--                    ingest_owner_erase_proof, unchanged) says every row naming the session is the caller's
--   multiple_owners  the proof's `mixed`
--   not_owner        the proof's `foreign`
--   unprovable       anything else: an open or failed write obligation, an unattributable row, an ambiguous or
--                    oversized alias closure, or a proof verdict this function does not know. The route answers 503.
--
-- Names. Deletions are kept under the source and id the client sent. A pointer keeps the form that fits an object key
-- (src/shared/layout-component.ts): any character outside A-Za-z0-9._- becomes '_', and over 128 characters the name is cut
-- and ends in '-' and 8 hex digits. The original id is kept beside it (canonical_session_id) up to 255 characters, the
-- original source never. So a source with '_', and a cut id with no original, are refused: a deletion could not be seen.
-- A cut source is 128 characters, longer than the routes accept. An id with '_' and no separate original is an id that was
-- sent that way: the original is kept whenever it differs and fits.
--
-- p_basis names who proves ownership. The refusals above are the same for both.
--   'ledger'   this function, with the owner-erase proof. Right only where ingest's ledger is SQL.
--   'objects'  the CALLING ROUTE, from the stored lines it is about to show. Here only the live pointers are compared
--              with the caller, so `eligible` means "nothing refuses it and every pointer names the caller", never
--              "proven": share-transcript must not release a byte on it alone. `unprovable` is then the alias closure only.
--
-- p_oldest is when the session's OLDEST stored line was received. "Delete all my uploads" leaves the lines of a session
-- uploaded to again afterwards in its objects, so any line from before the reset refuses the whole session, however new
-- the pointer is, and so does one from the 5 minutes after it: the line's time is the ingest host's clock, the reset's
-- the database's (src/session-ingest/buffered-drain.ts allows the same). 'infinity': the caller has not read the lines yet and will ask again when it has. '-infinity': they
-- have no readable time. NULL (share-check, which never reads them): the session's first activity stands in.
--
-- Stricter than the owner erase, deliberately: the erase may delete a partly tombstoned or deselected session, a
-- share must not publish one. It takes no lock: a plain read of one snapshot (STABLE), repeated on every page read.
CREATE FUNCTION sessions.session_share_check_for(p_source text,p_session text,p_basis text,p_oldest timestamptz) RETURNS text
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $share_check$
DECLARE v_org text;v_ws text;v_user text;v_ids text[];v_proof text;v_mine boolean;v_foreign boolean;
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_read_api');
 v_org:=nullif(current_setting('bulls96_read.org_id',true),'');
 v_ws:=nullif(current_setting('bulls96_read.workspace_id',true),'');
 v_user:=nullif(current_setting('bulls96_read.user_id',true),'');
 IF v_org IS NULL OR v_ws IS NULL OR v_user IS NULL THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='share check: tenant and user binding required';END IF;
 IF p_basis IS NULL OR p_basis NOT IN('ledger','objects') THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='share check: basis must be ledger or objects';END IF;
 PERFORM sessions.ingest_identifier(to_jsonb(p_source),false),sessions.ingest_identifier(to_jsonb(p_session),false);

 IF strpos(p_source,'_')>0 THEN RETURN 'not_found';END IF;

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
  OR EXISTS(SELECT 1 FROM sessions.session_index AS s
    WHERE s.org_id=v_org AND s.workspace_id=v_ws AND s.harness=p_source AND(s.session_id=ANY(v_ids) OR s.canonical_session_id=ANY(v_ids))
      AND coalesce(s.canonical_session_id,s.session_id)=s.session_id AND char_length(s.session_id)=128 AND s.session_id~'-[0-9a-f]{8}$')
  OR EXISTS(SELECT 1 FROM sessions.session_directory AS d
    WHERE d.org_id=v_org AND d.workspace_id=v_ws AND d.harness=p_source AND d.deleted_at IS NOT NULL
      AND d.session_id=ANY(v_ids))
  OR EXISTS(SELECT 1 FROM sessions.upload_deletions AS u
    WHERE u.org_id=v_org AND u.workspace_id=v_ws AND u.user_id=v_user AND u.source=p_source AND u.session_id=ANY(v_ids))
  -- Turning uploads on again deletes the row above and leaves the old lines stored. The version row stays: only a
  -- deletion of this session (a deselection, or a reset that found it) writes one, an ordinary upload never does.
  OR EXISTS(SELECT 1 FROM sessions.ingest_fence_versions AS fv
    WHERE fv.org_id=v_org AND fv.workspace_id=v_ws AND fv.user_id=v_user AND fv.source=p_source AND fv.session_id=ANY(v_ids))
  -- A reset fences only the sessions the ledger names; a pointer it did not name stays live. Not indexed since, or
  -- holding a line from before it = gone.
  OR EXISTS(SELECT 1 FROM sessions.upload_resets AS z JOIN sessions.session_index AS s
      ON s.org_id=v_org AND s.workspace_id=v_ws AND s.harness=p_source AND s.user_id=v_user
     AND(s.indexed_at<=z.reset_at OR coalesce(p_oldest,s.created_at)<z.reset_at+interval '5 minutes')
     AND(s.session_id=ANY(v_ids) OR s.canonical_session_id=ANY(v_ids))
    WHERE z.org_id=v_org AND z.workspace_id=v_ws AND z.user_id=v_user)
  OR EXISTS(SELECT 1 FROM sessions.operator_user_erasures AS e
    WHERE e.org_id=v_org AND e.workspace_id=v_ws AND e.user_id=v_user AND e.state<>'bytes_verified') THEN
  RETURN 'not_found';
 END IF;

 IF p_basis='objects' THEN
  SELECT coalesce(bool_or(s.user_id=v_user),false),coalesce(bool_or(s.user_id<>v_user),false) INTO v_mine,v_foreign
   FROM sessions.session_index AS s
   WHERE s.org_id=v_org AND s.workspace_id=v_ws AND s.harness=p_source AND s.deleted_at IS NULL
     AND(s.session_id=ANY(v_ids) OR s.canonical_session_id=ANY(v_ids));
  RETURN CASE WHEN v_mine AND v_foreign THEN 'multiple_owners' WHEN v_mine THEN 'eligible' ELSE 'not_owner' END;
 END IF;

 v_proof:=sessions.ingest_owner_erase_proof(v_org,v_ws,p_source,v_ids,v_user);
 RETURN CASE v_proof WHEN 'owner' THEN 'eligible' WHEN 'mixed' THEN 'multiple_owners' WHEN 'foreign' THEN 'not_owner'
  ELSE 'unprovable' END;
END $share_check$;

REVOKE ALL ON FUNCTION sessions.session_share_check_for(text,text,text,timestamptz)
 FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest;
GRANT EXECUTE ON FUNCTION sessions.session_share_check_for(text,text,text,timestamptz) TO bulls96_read_api;
