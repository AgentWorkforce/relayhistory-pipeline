-- SLOT 20261217010000. Session briefs beside the operator erase: has any of these session ids been erased?
-- Code only: applying this to any real database needs Khaliq's separate, explicit OK.
-- Caller: src/session-brief/erase-fence.ts, only with SESSION_ERASE_FENCE_ENFORCED=1 (default off).
--
-- One read-only function, no table, no change to any existing object. The fences stay owner-only: the runtime role
-- learns one boolean and gets no privilege on sessions.session_erasure_fences.
--
-- The release line answers the same question with sessions.summary_write_fenced_v1, one part of the summary erase
-- cutover (96bulls 0007: statement gates, and the runtime role losing sessions.session_summaries). This is not that
-- step and not a substitute for it. It has its own name and sits in the upstream lane, after every slot either line
-- uses, so a database may apply this and 0007 in either order, or only one of them, with no ledger gap.
--
-- VOLATILE: each call reads a fresh READ COMMITTED snapshot, which is why the caller takes the erase gate and the
-- session keys first. It takes no lock itself. No fence table, no answer: it raises, and the caller writes nothing.
CREATE FUNCTION sessions.session_brief_write_fenced_v1(p_org text,p_ws text,p_source text,p_sessions text[]) RETURNS boolean
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $brief_fence$
BEGIN
 IF p_org IS NULL OR p_ws IS NULL OR p_source IS NULL OR p_sessions IS NULL
  OR cardinality(p_sessions) NOT BETWEEN 1 AND 4 OR array_position(p_sessions,NULL) IS NOT NULL THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='brief fence: org, workspace, source and 1..4 session ids required';END IF;
 IF current_setting('transaction_isolation')<>'read committed' THEN
  RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='brief fence: requires a fresh read-committed snapshot';END IF;
 RETURN EXISTS(SELECT 1 FROM sessions.session_erasure_fences AS f
  WHERE f.org_id=p_org AND f.workspace_id=p_ws AND f.source=p_source AND f.session_id=ANY(p_sessions));
END $brief_fence$;

-- The migrator grants EXECUTE to the configured application runtime role from RUNTIME_APPLICATION_FUNCTIONS. No
-- ambient or operator role gets a direct grant; the owner keeps its implicit privilege.
REVOKE ALL ON FUNCTION sessions.session_brief_write_fenced_v1(text,text,text,text[])
 FROM PUBLIC,anon,authenticated,service_role,search_consumer_runtime,bulls96_read_api,bulls96_session_ingest,
  bulls96_session_ingest_seeder;
