/** Synthetic fixtures for the erase fence suites. */
import { KEY } from "./harness.ts";

export type Key = typeof KEY;
export const keyOf = (sessionId: string): Key => ({ ...KEY, sessionId });

/** The fence reader of the summary erase cutover (hoopdb 0007), which this branch's base does not carry. */
export const SUMMARY_FENCE_READER = `
CREATE FUNCTION sessions.summary_write_fenced_v1(p_org text, p_ws text, p_source text, p_sessions text[])
RETURNS boolean LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $fenced$
DECLARE v_fenced boolean;
BEGIN
 IF p_org IS NULL OR p_ws IS NULL OR p_source IS NULL OR p_sessions IS NULL
  OR cardinality(p_sessions) NOT BETWEEN 1 AND 4 OR array_position(p_sessions, NULL) IS NOT NULL THEN
  RAISE EXCEPTION USING ERRCODE='22023', MESSAGE='summary fence: org, workspace, source and 1..4 session ids required';
 END IF;
 IF current_setting('transaction_isolation')<>'read committed' THEN
  RAISE EXCEPTION USING ERRCODE='40001', MESSAGE='summary fence: requires a fresh read-committed snapshot';
 END IF;
 IF to_regclass('sessions.session_erasure_fences') IS NULL THEN RETURN false;END IF;
 EXECUTE 'SELECT EXISTS(SELECT 1 FROM sessions.session_erasure_fences AS f
   WHERE f.org_id=$1 AND f.workspace_id=$2 AND f.source=$3 AND f.session_id=ANY($4))'
  INTO v_fenced USING p_org, p_ws, p_source, p_sessions;
 RETURN v_fenced;
END $fenced$;
REVOKE ALL ON FUNCTION sessions.summary_write_fenced_v1(text,text,text,text[]) FROM PUBLIC, anon, authenticated;
GRANT EXECUTE ON FUNCTION sessions.summary_write_fenced_v1(text,text,text,text[]) TO service_role;`;
