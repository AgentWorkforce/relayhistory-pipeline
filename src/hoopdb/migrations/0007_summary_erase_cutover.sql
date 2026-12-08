-- 96bulls 0007: operator erase with Bob Costas and Referee running (design:
-- docs/design/operator-erase-summary-workers.md, rev 6). Source only; applying it needs the owner's OK.
--
-- 1. Statement gates. session_summaries and session_verdicts get the same BEFORE STATEMENT gate as
--    session_index and session_directory (the 050010 ingest_erase_fence_index_lock rule, in its own function here: GLOBAL (961996,50000)
--    SHARED before any row lock, 40001 outside READ COMMITTED once an erase has happened). Every writer,
--    of any image, then serializes with erase admission (EXCLUSIVE), and the existing row guard
--    (operator_erase_metadata_guard) refuses its row after the fence. A summary or verdict INSERT can no
--    longer straddle fence and purge.
-- 2. Runtime cutover. The runtime role loses every direct privilege on session_summaries
--    (src/hoopdb/migrate-guards.ts RUNTIME_APPLICATION_TABLE_PRIVILEGES and the installer's revoke list).
--    Every Bob release before this one reads `revision` from the base table before its summary PUT, both at
--    handler entry and again under its summary lock, so after the cutover an old image fails before
--    any object request. Current code reads through sessions.session_summaries_runtime (a view owned
--    by the migration owner) and writes only through the SECURITY DEFINER functions below.
-- Nothing here takes a lock across object I/O: the fence check is a plain read, and Bob calls it under its
-- own summary lock. The eraser takes that same summary lock before it installs the sentinel.

-- Its own gate function (not 050010's ingest_erase_fence_index_lock), so 050010's rollback never depends on this
-- step: the same GLOBAL SHARED acquisition and the same 40001 rule, with the epoch looked up dynamically.
CREATE FUNCTION sessions.summary_erase_statement_gate() RETURNS trigger
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $summary_gate$
DECLARE v_called boolean;
BEGIN
 PERFORM pg_advisory_xact_lock_shared(961996,50000);
 IF current_setting('transaction_isolation')<>'read committed'
  AND to_regclass('sessions.session_erasure_writer_epoch') IS NOT NULL THEN
  EXECUTE 'SELECT is_called FROM sessions.session_erasure_writer_epoch' INTO v_called;
  IF v_called THEN
   RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='operator erase: writer requires a fresh read-committed snapshot';
  END IF;
 END IF;
 RETURN NULL;
END $summary_gate$;
REVOKE ALL ON FUNCTION sessions.summary_erase_statement_gate() FROM PUBLIC, anon, authenticated, service_role;
CREATE TRIGGER ingest_erase_fence_summary_lock BEFORE INSERT OR UPDATE OR DELETE ON sessions.session_summaries
 FOR EACH STATEMENT EXECUTE FUNCTION sessions.summary_erase_statement_gate();
CREATE TRIGGER ingest_erase_fence_verdict_lock BEFORE INSERT OR UPDATE OR DELETE ON sessions.session_verdicts
 FOR EACH STATEMENT EXECUTE FUNCTION sessions.summary_erase_statement_gate();

-- The read path for current code. Owner rights (not security_invoker), so it reads past the cutover.
-- RLS: the owner is not subject to the table's policies, as for every other definer read here.
CREATE VIEW sessions.session_summaries_runtime WITH (security_barrier) AS
 SELECT * FROM sessions.session_summaries;
REVOKE ALL ON sessions.session_summaries_runtime FROM PUBLIC, anon, authenticated, service_role;

-- True when an operator erase has fenced any of these ids (canonical and physical) of this source.
-- VOLATILE: each call reads with a fresh READ COMMITTED snapshot. No advisory lock is taken.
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
 -- A database without the operator erase chain (050000) has no fences to honour.
 IF to_regclass('sessions.session_erasure_fences') IS NULL THEN RETURN false;END IF;
 EXECUTE 'SELECT EXISTS(SELECT 1 FROM sessions.session_erasure_fences AS f
   WHERE f.org_id=$1 AND f.workspace_id=$2 AND f.source=$3 AND f.session_id=ANY($4))'
  INTO v_fenced USING p_org, p_ws, p_source, p_sessions;
 RETURN v_fenced;
END $fenced$;

-- The pointer upsert Bob ran directly before the cutover. `coverage` present: the regeneration column set
-- (flags on); absent: the original columns only, leaving the coverage columns as they were. Returns false
-- when the row guard suppressed the write (the session is fenced). The statement gate applies inside.
CREATE FUNCTION sessions.summary_publish_v1(p jsonb) RETURNS boolean
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $publish$
DECLARE c jsonb := p->'coverage'; n integer;
BEGIN
 IF jsonb_typeof(p) IS DISTINCT FROM 'object' OR (c IS NOT NULL AND jsonb_typeof(c) <> 'object') THEN
  RAISE EXCEPTION USING ERRCODE='22023', MESSAGE='summary publish: object required';
 END IF;
 IF c IS NULL THEN
  INSERT INTO sessions.session_summaries
   (org_id, workspace_id, harness, session_id, machine_id, kind, session_uuid, trace_id, revision,
    content_sha256, status, object_key, object_sha256, key_id, tokens_in, tokens_out, generated_at)
  VALUES (p->>'orgId', p->>'workspaceId', p->>'harness', p->>'sessionId', p->>'machineId', p->>'kind',
    (p->>'sessionUuid')::uuid, (p->>'traceId')::uuid, (p->>'revision')::bigint, p->>'contentSha256', p->>'status',
    p->>'objectKey', p->>'objectSha256', p->>'keyId', (p->>'tokensIn')::integer, (p->>'tokensOut')::integer, now())
  ON CONFLICT (org_id, workspace_id, harness, session_id, machine_id, kind) DO UPDATE SET
   session_uuid = coalesce(excluded.session_uuid, sessions.session_summaries.session_uuid),
   trace_id = excluded.trace_id, revision = excluded.revision, content_sha256 = excluded.content_sha256,
   status = excluded.status, object_key = excluded.object_key, object_sha256 = excluded.object_sha256,
   key_id = excluded.key_id, tokens_in = excluded.tokens_in, tokens_out = excluded.tokens_out, generated_at = now();
 ELSE
  INSERT INTO sessions.session_summaries
   (org_id, workspace_id, harness, session_id, machine_id, kind, session_uuid, trace_id, revision,
    content_sha256, status, object_key, object_sha256, key_id, tokens_in, tokens_out, generated_at,
    covered_turns, failure_code, degraded, attempts, next_retry_at, config_hash, pipeline_version)
  VALUES (p->>'orgId', p->>'workspaceId', p->>'harness', p->>'sessionId', p->>'machineId', p->>'kind',
    (p->>'sessionUuid')::uuid, (p->>'traceId')::uuid, (p->>'revision')::bigint, p->>'contentSha256', p->>'status',
    p->>'objectKey', p->>'objectSha256', p->>'keyId', (p->>'tokensIn')::integer, (p->>'tokensOut')::integer, now(),
    (c->>'coveredTurns')::integer, c->>'failureCode', (c->>'degraded')::boolean, (c->>'attempts')::smallint,
    (c->>'nextRetryAt')::timestamptz, c->>'configHash', c->>'pipelineVersion')
  ON CONFLICT (org_id, workspace_id, harness, session_id, machine_id, kind) DO UPDATE SET
   session_uuid = coalesce(excluded.session_uuid, sessions.session_summaries.session_uuid),
   trace_id = excluded.trace_id, revision = excluded.revision, content_sha256 = excluded.content_sha256,
   status = excluded.status, object_key = excluded.object_key, object_sha256 = excluded.object_sha256,
   key_id = excluded.key_id, tokens_in = excluded.tokens_in, tokens_out = excluded.tokens_out, generated_at = now(),
   covered_turns = excluded.covered_turns, failure_code = excluded.failure_code, degraded = excluded.degraded,
   attempts = excluded.attempts, next_retry_at = excluded.next_retry_at, config_hash = excluded.config_hash,
   pipeline_version = excluded.pipeline_version;
 END IF;
 GET DIAGNOSTICS n = ROW_COUNT;
 RETURN n = 1;
END $publish$;

-- The legacy-row coverage stamp (handler regenDue): only a current, unstamped row.
CREATE FUNCTION sessions.summary_stamp_turns_v1(p_org text, p_ws text, p_harness text, p_session text, p_machine text,
 p_kind text, p_revision bigint, p_turns integer) RETURNS boolean
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $stamp$
DECLARE n integer;
BEGIN
 UPDATE sessions.session_summaries SET covered_turns = p_turns
  WHERE org_id=p_org AND workspace_id=p_ws AND harness=p_harness AND session_id=p_session AND machine_id=p_machine
    AND kind=p_kind AND revision=p_revision AND covered_turns IS NULL;
 GET DIAGNOSTICS n = ROW_COUNT;
 RETURN n = 1;
END $stamp$;

-- The UPDATE that already-current rows use for coverage (handler regen path, `attempts`/`covered_turns`):
-- covered by summary_publish_v1. No other runtime write of this table exists.

REVOKE ALL ON FUNCTION sessions.summary_write_fenced_v1(text,text,text,text[]),
 sessions.summary_publish_v1(jsonb),
 sessions.summary_stamp_turns_v1(text,text,text,text,text,text,bigint,integer)
 FROM PUBLIC, anon, authenticated;
GRANT EXECUTE ON FUNCTION sessions.summary_write_fenced_v1(text,text,text,text[]),
 sessions.summary_publish_v1(jsonb),
 sessions.summary_stamp_turns_v1(text,text,text,text,text,text,bigint,integer)
 TO service_role;
GRANT SELECT ON sessions.session_summaries_runtime TO service_role;
