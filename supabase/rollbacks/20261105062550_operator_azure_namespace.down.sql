-- Generated062550 rollback, source only; a real database apply requires separate authorization.
-- UNUSED-ONLY: refuse while any stamped pointer or run exists, including completed history.
-- Never discard provenance to allow an old binary to claim or resume an Azure run.
-- Disable admission/drain binaries first. Refusal requires a separately reviewed recovery, not clearing stamps.
BEGIN;
SET LOCAL lock_timeout='5s';
SELECT pg_advisory_xact_lock(961996,1);
SELECT pg_advisory_xact_lock(961996,50000);
DO $guard$ DECLARE v_sha text;BEGIN
 IF to_regclass('sessions.__96bulls_migrations')IS NULL OR to_regclass('sessions.__96bulls_role_validation')IS NULL THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='namespace rollback: ledger and marker required';END IF;
 LOCK TABLE sessions.__96bulls_migrations IN SHARE ROW EXCLUSIVE MODE;
 IF EXISTS(SELECT 1 FROM sessions.__96bulls_migrations WHERE name LIKE 'upstream:%' AND name COLLATE "C">'upstream:20261105062550_operator_azure_namespace.sql') THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='namespace rollback: later migration applied';END IF;
 SELECT sha256 INTO v_sha FROM sessions.__96bulls_migrations WHERE name='upstream:20261105062550_operator_azure_namespace.sql' FOR UPDATE;
 IF v_sha IS DISTINCT FROM '18331dc54d458f38c2fd2b26c6a86561016c842a5d11f8b72cbe0a631ac76698' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='namespace rollback: own applied checksum required';END IF;
 IF EXISTS(SELECT 1 FROM sessions.session_index WHERE storage_namespace_sha256 IS NOT NULL) OR EXISTS(SELECT 1 FROM sessions.session_erasure_runs WHERE storage_namespace_sha256 IS NOT NULL) THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='namespace rollback: used provenance or work exists';END IF;
 UPDATE sessions.__96bulls_role_validation SET status='pending',updated_at=clock_timestamp();
END $guard$;
CREATE OR REPLACE FUNCTION sessions.session_index_batch(p_rows jsonb)
RETURNS SETOF sessions.session_index LANGUAGE sql STABLE
SET search_path = pg_catalog, sessions, pg_temp AS $batch$
  SELECT DISTINCT ON (r.org_id, r.workspace_id, r.harness, r.session_id, r.machine_id) r.*
    FROM jsonb_populate_recordset(NULL::sessions.session_index, p_rows) AS r
   ORDER BY r.org_id, r.workspace_id, r.harness, r.session_id, r.machine_id,
            r.revision DESC NULLS LAST
$batch$;
CREATE OR REPLACE FUNCTION sessions.upsert_session_index(p_rows jsonb)
RETURNS TABLE (
  org_id text, workspace_id text, harness text, session_id text, machine_id text,
  revision bigint, input_revision bigint, applied boolean
) LANGUAGE plpgsql
SET search_path = pg_catalog, sessions, pg_temp AS $upsert$
#variable_conflict use_column
DECLARE
  v_written jsonb;
  v_applied jsonb;
  v_repos jsonb := '{}';
  v_ev record;
BEGIN
  WITH input AS (SELECT * FROM sessions.session_index_batch(p_rows)),
  written AS (
    INSERT INTO sessions.session_index AS s (
      org_id, workspace_id, harness, session_id, machine_id, user_id, project_id,
      title, state, state_classified_at, created_at, last_activity_at,
      git_repo, git_branch, git_commit, model,
      git_remote_url, git_root_commit,
      event_count, input_tokens, output_tokens, cost_usd_micros,
      storage_provider, bucket, manifest_key, content_sha256, raw_bytes, chunk_count,
      raw_format, format_version, normalized_version, manifest_etag,
      revision, trace_id, deleted_at, indexed_at, scrubbed)
    SELECT i.org_id, i.workspace_id, i.harness, i.session_id, i.machine_id, i.user_id,
           i.project_id, left(i.title, 200), coalesce(i.state, 'unknown'),
           i.state_classified_at, i.created_at, i.last_activity_at,
           i.git_repo, i.git_branch, i.git_commit, i.model,
           sessions.canonical_remote(i.git_remote_url), sessions.clean_root_commit(i.git_root_commit),
           coalesce(i.event_count, 0), coalesce(i.input_tokens, 0),
           coalesce(i.output_tokens, 0), i.cost_usd_micros,
           i.storage_provider, i.bucket, i.manifest_key, i.content_sha256,
           coalesce(i.raw_bytes, 0), coalesce(i.chunk_count, 0),
           i.raw_format, coalesce(i.format_version, 1), i.normalized_version,
           i.manifest_etag, coalesce(i.revision, 1), i.trace_id, i.deleted_at, now(),
           coalesce(i.scrubbed, false)
      FROM input AS i
    ON CONFLICT ON CONSTRAINT session_index_pkey DO UPDATE SET
      user_id = excluded.user_id,
      project_id = coalesce(excluded.project_id, s.project_id),
      title = coalesce(excluded.title, s.title),
      -- First activity never moves later; it fixed the object's d= segment.
      created_at = least(s.created_at, excluded.created_at),
      last_activity_at = excluded.last_activity_at,
      git_repo = coalesce(excluded.git_repo, s.git_repo),
      git_branch = coalesce(excluded.git_branch, s.git_branch),
      git_commit = coalesce(excluded.git_commit, s.git_commit),
      model = coalesce(excluded.model, s.model),
      -- A manifest without a repo block keeps the stored evidence (and repo_id);
      -- one with a block replaces both fields.
      git_remote_url = CASE WHEN excluded.git_remote_url IS NULL AND excluded.git_root_commit IS NULL
                            THEN s.git_remote_url ELSE excluded.git_remote_url END,
      git_root_commit = CASE WHEN excluded.git_remote_url IS NULL AND excluded.git_root_commit IS NULL
                             THEN s.git_root_commit ELSE excluded.git_root_commit END,
      -- NOT NULL totals were coalesced to 0 for the insert, so excluded cannot tell
      -- an omitted total from a real 0: read the batch row itself (under this
      -- row's lock, so against the current stored values).
      event_count = coalesce((SELECT b.event_count FROM input AS b WHERE b.org_id = excluded.org_id
                                AND b.workspace_id = excluded.workspace_id AND b.harness = excluded.harness
                                AND b.session_id = excluded.session_id AND b.machine_id = excluded.machine_id),
                             s.event_count),
      input_tokens = coalesce((SELECT b.input_tokens FROM input AS b WHERE b.org_id = excluded.org_id
                                 AND b.workspace_id = excluded.workspace_id AND b.harness = excluded.harness
                                 AND b.session_id = excluded.session_id AND b.machine_id = excluded.machine_id),
                              s.input_tokens),
      output_tokens = coalesce((SELECT b.output_tokens FROM input AS b WHERE b.org_id = excluded.org_id
                                  AND b.workspace_id = excluded.workspace_id AND b.harness = excluded.harness
                                  AND b.session_id = excluded.session_id AND b.machine_id = excluded.machine_id),
                               s.output_tokens),
      cost_usd_micros = coalesce(excluded.cost_usd_micros, s.cost_usd_micros),
      storage_provider = excluded.storage_provider,
      bucket = excluded.bucket,
      manifest_key = excluded.manifest_key,
      content_sha256 = excluded.content_sha256,
      raw_bytes = excluded.raw_bytes,
      chunk_count = excluded.chunk_count,
      raw_format = excluded.raw_format,
      format_version = excluded.format_version,
      normalized_version = excluded.normalized_version,
      manifest_etag = coalesce(excluded.manifest_etag, s.manifest_etag),
      revision = excluded.revision,
      trace_id = excluded.trace_id,
      deleted_at = excluded.deleted_at,
      indexed_at = excluded.indexed_at,
      -- Sticky quarantine is enforced by session_index_scrub_sticky (any writer).
      scrubbed = excluded.scrubbed
    WHERE excluded.revision > s.revision
    RETURNING s.org_id, s.workspace_id, s.harness, s.session_id, s.machine_id, s.revision)
  -- Keys as named objects: array containment would ignore element order and match
  -- (…, 'claude', 'codex') against (…, 'codex', 'claude').
  SELECT coalesce(jsonb_agg(jsonb_build_object(
           'o', w.org_id, 'w', w.workspace_id, 'h', w.harness, 's', w.session_id,
           'm', w.machine_id)), '[]')
    INTO v_written
    FROM written AS w;

  -- Phase 2: repo identity for applied rows with evidence. The catalog locks come
  -- after this statement's row locks (see the migration header) in org order.
  SELECT jsonb_agg(to_jsonb(e)) INTO v_applied
    FROM sessions.applied_repo_evidence(p_rows, v_written) AS e;
  IF v_applied IS NOT NULL THEN
    PERFORM sessions.lock_repo_catalog(o.org_id)
       FROM (SELECT DISTINCT e.org_id FROM jsonb_to_recordset(v_applied) AS e(org_id text)) AS o
      ORDER BY o.org_id;
    FOR v_ev IN
      SELECT e.org_id, e.remote, e.root, max(e.last_activity_at) AS seen_at
        FROM jsonb_to_recordset(v_applied) AS e(org_id text, remote text, root text, last_activity_at timestamptz)
       GROUP BY e.org_id, e.remote, e.root
       ORDER BY e.org_id, e.remote, e.root
    LOOP
      v_repos := v_repos || jsonb_build_object(
        concat_ws(E'\n', v_ev.org_id, coalesce(v_ev.remote, ''), coalesce(v_ev.root, '')),
        sessions.resolve_repo(v_ev.org_id, v_ev.remote, v_ev.root, v_ev.seen_at));
    END LOOP;
    UPDATE sessions.session_index AS s
       SET repo_id = (v_repos ->> concat_ws(E'\n', e.org_id, coalesce(e.remote, ''), coalesce(e.root, '')))::uuid
      FROM jsonb_to_recordset(v_applied) AS e(org_id text, workspace_id text, harness text, session_id text,
                                              machine_id text, remote text, root text)
     WHERE s.org_id = e.org_id AND s.workspace_id = e.workspace_id AND s.harness = e.harness
       AND s.session_id = e.session_id AND s.machine_id = e.machine_id
       AND s.repo_id IS DISTINCT FROM
           (v_repos ->> concat_ws(E'\n', e.org_id, coalesce(e.remote, ''), coalesce(e.root, '')))::uuid;
  END IF;

  -- A second statement, so under READ COMMITTED it takes a fresh snapshot: a write
  -- rejected after waiting on a concurrent writer reports the revision that writer
  -- committed, not the one in the first statement's snapshot.
  RETURN QUERY
  SELECT i.org_id, i.workspace_id, i.harness, i.session_id, i.machine_id,
         coalesce(cur.revision, i.revision), coalesce(i.revision, 1::bigint),
         v_written @> jsonb_build_array(jsonb_build_object(
           'o', i.org_id, 'w', i.workspace_id, 'h', i.harness, 's', i.session_id,
           'm', i.machine_id))
    FROM sessions.session_index_batch(p_rows) AS i
    LEFT JOIN sessions.session_index AS cur
      ON cur.org_id = i.org_id AND cur.workspace_id = i.workspace_id
     AND cur.harness = i.harness AND cur.session_id = i.session_id
     AND cur.machine_id = i.machine_id;
END
$upsert$;
CREATE OR REPLACE FUNCTION sessions.ingest_operator_runtime_begin(p_org text,p_ws text,p_source text,p_session text,p_request text,p_actor_kind text,p_actor_id text,p_bucket text,p_key_root text,p_store_ref text) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $runtime_begin$
DECLARE v_ids text[];v_id text;v_receipt jsonb;
BEGIN
 PERFORM sessions.ingest_org_admission_hold_check(p_org,'erasure'); -- 062320 org admission hold
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 PERFORM pg_advisory_xact_lock(961996,50000);
 -- Resume before consulting metadata already deleted by a prior attempt.
 v_receipt:=sessions.ingest_operator_erase_receipt(p_org,p_ws,p_source,p_session);
 IF v_receipt IS NOT NULL AND v_receipt->>'status'<>'failed' THEN RETURN v_receipt;END IF;
 v_ids:=sessions.ingest_operator_runtime_ids(p_org,p_ws,p_source,p_session);
 IF cardinality(v_ids)>256 THEN RAISE EXCEPTION USING ERRCODE='RH010',MESSAGE='operator erase: alias cap exceeded';END IF;
 FOREACH v_id IN ARRAY v_ids LOOP
  PERFORM pg_advisory_xact_lock(hashtextextended(concat_ws(chr(31),'96bulls:operator-write',p_org,p_ws,p_source,v_id),0));
 END LOOP;
 IF v_ids IS DISTINCT FROM sessions.ingest_operator_runtime_ids(p_org,p_ws,p_source,p_session) THEN
  RAISE EXCEPTION USING ERRCODE='RH010',MESSAGE='operator erase: alias set changed while locking';END IF;
 IF p_bucket IS NULL OR p_bucket='' OR p_key_root IS NULL OR p_key_root!~'^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$'
  OR p_store_ref IS NULL OR p_store_ref!~'^[0-9a-f]{64}$'
  OR EXISTS(SELECT 1 FROM unnest(ARRAY[p_org,p_ws,p_source]||v_ids) AS i WHERE i IS NULL OR i!~'^[A-Za-z0-9_-][A-Za-z0-9._-]{0,127}$')
  OR EXISTS(SELECT 1 FROM sessions.session_index AS s WHERE s.org_id=p_org AND s.workspace_id=p_ws AND s.harness=p_source
   AND(s.session_id=ANY(v_ids) OR s.canonical_session_id=ANY(v_ids)) AND(
    s.storage_provider NOT IN('s3','r2') OR s.bucket IS DISTINCT FROM p_bucket
    OR NOT sessions.ingest_operator_runtime_location_valid(p_key_root,p_org,p_ws,p_source,s.session_id,s.machine_id,s.manifest_key))) THEN
  RAISE EXCEPTION USING ERRCODE='RH013',MESSAGE='operator erase: unsupported or ambiguous object location';END IF;
 -- Source-agnostic analysis/queue tables cannot safely distinguish colliding source ids.
 -- Refuse before tombstone triggers rather than deleting another source's analysis.
 IF EXISTS(SELECT 1 FROM sessions.session_index WHERE org_id=p_org AND workspace_id=p_ws AND harness<>p_source
   AND (session_id=ANY(v_ids) OR canonical_session_id=ANY(v_ids))) THEN
  RAISE EXCEPTION USING ERRCODE='RH013',MESSAGE='operator erase: source collision requires scoped analysis support';END IF;
 -- These pipelines have independent writers or mixed-session objects. They need their own drain
 -- and redaction protocols; absence is verified, never assumed from a runtime flag.
 IF EXISTS(SELECT 1 FROM sessions.ingest_history_scope_versions WHERE org_id=p_org AND workspace_id=p_ws AND harness=p_source AND session_id=ANY(v_ids))
 OR EXISTS(SELECT 1 FROM sessions.ingest_publication_heads WHERE org_id=p_org AND workspace_id=p_ws AND source=p_source AND session_id=ANY(v_ids))
 OR EXISTS(SELECT 1 FROM sessions.babysitter_retention_objects WHERE org_id=p_org AND workspace_id=p_ws AND source=p_source AND session_id=ANY(v_ids))
 OR EXISTS(SELECT 1 FROM sessions.session_analysis_jobs_v2 WHERE org_id=p_org AND workspace_id=p_ws AND session_id=ANY(v_ids))
 OR EXISTS(SELECT 1 FROM sessions.session_analysis_requests_v2 WHERE org_id=p_org AND workspace_id=p_ws AND session_id=ANY(v_ids))
 OR EXISTS(SELECT 1 FROM sessions.session_analysis_result_tickets WHERE org_id=p_org AND workspace_id=p_ws AND session_id=ANY(v_ids))
 OR EXISTS(SELECT 1 FROM sessions.session_large_read_jobs WHERE org_id=p_org AND workspace_id=p_ws AND harness=p_source AND session_id=ANY(v_ids) AND state='running')
 OR EXISTS(SELECT 1 FROM sessions.session_analysis_wakeups WHERE org_id=p_org AND workspace_id=p_ws AND harness=p_source AND session_id=ANY(v_ids) AND lease_nonce IS NOT NULL)
 OR EXISTS(SELECT 1 FROM sessions.daily_digest_narratives WHERE org_id=p_org AND workspace_id=p_ws)
 OR EXISTS(SELECT 1 FROM pg_roles WHERE rolname='bulls96_digest_narrative' AND rolcanlogin)
 OR EXISTS(SELECT 1 FROM sessions.session_brief_document_control WHERE live) THEN
  RAISE EXCEPTION USING ERRCODE='RH013',MESSAGE='operator erase: independent artifact writer requires a drain protocol';END IF;
 v_receipt:=sessions.ingest_operator_erase_session(p_org,p_ws,p_source,p_session,p_request,p_actor_kind,p_actor_id);
 INSERT INTO sessions.session_erasure_scopes(org_id,workspace_id,source,session_id,target_session_id)
 SELECT p_org,p_ws,p_source,p_session,i FROM unnest(v_ids) AS i ON CONFLICT DO NOTHING;
 INSERT INTO sessions.session_erasure_runs(org_id,workspace_id,source,session_id,bucket,key_root,store_ref)
 VALUES(p_org,p_ws,p_source,p_session,p_bucket,p_key_root,p_store_ref)
 ON CONFLICT(org_id,workspace_id,source,session_id) DO UPDATE SET available_at=clock_timestamp();
 RETURN v_receipt;
END $runtime_begin$;
CREATE OR REPLACE FUNCTION sessions.ingest_operator_runtime_next(p_lease uuid) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $next$
DECLARE v_run sessions.session_erasure_runs%ROWTYPE;
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 IF p_lease IS NULL THEN RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='operator erase: lease required';END IF;
 SELECT q.* INTO v_run FROM sessions.session_erasure_runs AS q JOIN sessions.session_erasure_receipts AS r
 USING(org_id,workspace_id,source,session_id)
 WHERE r.status='in_progress' AND r.uploads_fenced AND q.available_at<=clock_timestamp()
  AND(q.lease_until IS NULL OR q.lease_until<=clock_timestamp())
 ORDER BY q.available_at,q.org_id,q.workspace_id,q.source,q.session_id FOR UPDATE OF q SKIP LOCKED LIMIT 1;
 IF NOT FOUND THEN RETURN NULL;END IF;
 UPDATE sessions.session_erasure_runs SET lease_id=p_lease,lease_until=clock_timestamp()+interval '60 seconds'
 WHERE org_id=v_run.org_id AND workspace_id=v_run.workspace_id AND source=v_run.source AND session_id=v_run.session_id;
 RETURN jsonb_build_object('orgId',v_run.org_id,'workspaceId',v_run.workspace_id,'source',v_run.source,'sessionId',v_run.session_id,
  'bucket',v_run.bucket,'keyRoot',v_run.key_root,'storeRef',v_run.store_ref,
  'sessionIds',(SELECT jsonb_agg(target_session_id ORDER BY target_session_id COLLATE "C") FROM sessions.session_erasure_scopes
   WHERE org_id=v_run.org_id AND workspace_id=v_run.workspace_id AND source=v_run.source AND session_id=v_run.session_id));
END $next$;
CREATE OR REPLACE FUNCTION sessions.ingest_operator_runtime_authorize(p_org text,p_ws text,p_source text,p_session text,p_lease uuid) RETURNS boolean
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $authorize$
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 UPDATE sessions.session_erasure_runs AS q SET lease_until=clock_timestamp()+interval '60 seconds'
 WHERE q.org_id=p_org AND q.workspace_id=p_ws AND q.source=p_source AND q.session_id=p_session
  AND q.lease_id=p_lease AND q.lease_until>clock_timestamp()
  AND EXISTS(SELECT 1 FROM sessions.session_erasure_receipts AS r WHERE r.org_id=q.org_id AND r.workspace_id=q.workspace_id
   AND r.source=q.source AND r.session_id=q.session_id AND r.status='in_progress' AND r.uploads_fenced);
 IF NOT FOUND THEN RETURN false;END IF;
 IF to_regclass('sessions.pipeline_jobs') IS NOT NULL THEN
  IF EXISTS(SELECT 1 FROM sessions.pipeline_jobs AS j JOIN sessions.session_erasure_scopes AS s
   ON j.org_id=s.org_id AND j.workspace_id=s.workspace_id AND j.session_id=s.target_session_id
   WHERE s.org_id=p_org AND s.workspace_id=p_ws AND s.source=p_source AND s.session_id=p_session AND j.lease_id IS NOT NULL)
  THEN RETURN false;END IF;
 END IF;
 RETURN NOT EXISTS(SELECT 1 FROM sessions.session_erasure_writes AS w JOIN sessions.session_erasure_scopes AS s
  ON w.org_id=s.org_id AND w.workspace_id=s.workspace_id AND w.source=s.source AND w.session_id=s.target_session_id
  WHERE s.org_id=p_org AND s.workspace_id=p_ws AND s.source=p_source AND s.session_id=p_session AND w.finished_at IS NULL);
END $authorize$;
CREATE OR REPLACE FUNCTION sessions.ingest_operator_runtime_release(p_org text,p_ws text,p_source text,p_session text,p_lease uuid) RETURNS void
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $release$
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 UPDATE sessions.session_erasure_runs SET lease_id=NULL,lease_until=NULL,available_at=clock_timestamp()+interval '5 seconds'
 WHERE org_id=p_org AND workspace_id=p_ws AND source=p_source AND session_id=p_session AND lease_id=p_lease;
END $release$;
DROP TRIGGER session_index_namespace_changed ON sessions.session_index;
DROP FUNCTION sessions.relayfacts_evidence_erase_session_azure_v1(text,text,text,text,uuid,text,text),
 sessions.ingest_operator_runtime_purge_azure(text,text,text,text,uuid,text,text),
 sessions.ingest_operator_runtime_step_azure(text,text,text,text,uuid,text,text,bigint,text,text,text),
 sessions.ingest_operator_runtime_release_azure(text,text,text,text,uuid,text,text),
 sessions.ingest_operator_runtime_authorize_azure(text,text,text,text,uuid,text,text),
 sessions.ingest_operator_runtime_next_azure(uuid,text,text,text,text),
 sessions.ingest_operator_runtime_begin_azure(text,text,text,text,text,text,text,text,text,text,text),
 sessions.ingest_operator_runtime_upsert_azure(jsonb,text,text,text),
 sessions.upsert_session_index_azure(jsonb,text),
 sessions.session_index_namespace_changed();
ALTER TABLE sessions.session_index DROP COLUMN storage_namespace_sha256;
ALTER TABLE sessions.session_erasure_runs DROP COLUMN storage_namespace_sha256;
DELETE FROM sessions.__96bulls_migrations WHERE name='upstream:20261105062550_operator_azure_namespace.sql';
COMMIT;
