-- Slot 174327: private process-trusted Azure namespace stamping and isolated erase lifecycle.
-- Source code only. No real database apply or cloud authorization is implied.
-- Nullable provenance: never infer a legacy account from a container or eraser input.
ALTER TABLE sessions.session_index ADD COLUMN storage_namespace_sha256 text
 CHECK(storage_namespace_sha256 IS NULL OR storage_namespace_sha256~'^[0-9a-f]{64}$');
ALTER TABLE sessions.session_erasure_runs ADD COLUMN storage_namespace_sha256 text
 CHECK(storage_namespace_sha256 IS NULL OR storage_namespace_sha256~'^[0-9a-f]{64}$');

-- External/generic row JSON cannot supply provenance, even NULL. Keep the old
-- row field surface explicit before jsonb_populate_recordset sees the new column.
CREATE OR REPLACE FUNCTION sessions.session_index_batch(p_rows jsonb)
RETURNS SETOF sessions.session_index LANGUAGE plpgsql STABLE
SET search_path=pg_catalog,sessions,pg_temp AS $batch$
DECLARE r jsonb;
BEGIN
 IF p_rows IS NULL OR jsonb_typeof(p_rows) IS DISTINCT FROM 'array' THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='pointer: invalid row batch';END IF;
 FOR r IN SELECT value FROM jsonb_array_elements(p_rows) LOOP
  IF jsonb_typeof(r) IS DISTINCT FROM 'object' OR EXISTS(SELECT 1 FROM jsonb_object_keys(r) k WHERE NOT(k=ANY(ARRAY['org_id','workspace_id','harness','session_id','machine_id','user_id','project_id','title','state','state_classified_at','created_at','last_activity_at','git_repo','git_branch','git_commit','model','event_count','input_tokens','output_tokens','cost_usd_micros','storage_provider','bucket','manifest_key','content_sha256','raw_bytes','chunk_count','raw_format','format_version','normalized_version','manifest_etag','revision','trace_id','deleted_at','indexed_at','git_remote_url','git_root_commit','repo_id','scrubbed','scrub_quarantined','canonical_session_id','canonical_machine_id']))) THEN
   RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='pointer: invalid row fields';END IF;
 END LOOP;
 RETURN QUERY SELECT DISTINCT ON (r.org_id,r.workspace_id,r.harness,r.session_id,r.machine_id) r.*
 FROM jsonb_populate_recordset(NULL::sessions.session_index,p_rows) r
 ORDER BY r.org_id,r.workspace_id,r.harness,r.session_id,r.machine_id,r.revision DESC NULLS LAST;
END $batch$;

-- The old generic path never carries qualification over an applied replacement.
-- The guard below refuses losing an existing stamped locator. Other behavior is00300.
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
  v_existing record;
BEGIN
  PERFORM pg_advisory_xact_lock_shared(961996,50000);
  FOR v_existing IN SELECT s.*,i.storage_provider AS input_provider,i.bucket AS input_bucket,i.manifest_key AS input_key,i.revision AS input_revision
    FROM sessions.session_index s JOIN sessions.session_index_batch(p_rows)i USING(org_id,workspace_id,harness,session_id,machine_id)
    WHERE s.storage_namespace_sha256 IS NOT NULL
    ORDER BY s.org_id,s.workspace_id,s.harness,s.session_id,s.machine_id FOR UPDATE OF s LOOP
    RAISE EXCEPTION USING ERRCODE='RH013',MESSAGE='pointer: qualified writer required';
  END LOOP;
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
      storage_namespace_sha256 = NULL,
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

  IF EXISTS(SELECT 1 FROM sessions.session_index s JOIN sessions.session_index_batch(p_rows)i
    USING(org_id,workspace_id,harness,session_id,machine_id) WHERE s.storage_namespace_sha256 IS NOT NULL) THEN
    RAISE EXCEPTION USING ERRCODE='RH013',MESSAGE='pointer: qualified writer required';END IF;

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

-- A generic/raw location or physical identity UPDATE cannot carry a previous
-- stamp. Qualified private writes restamp only after an applied native-derived
-- pointer write in the same transaction. Administrative SQL remains trusted.
CREATE FUNCTION sessions.session_index_namespace_changed() RETURNS trigger
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $changed$
BEGIN
 IF TG_OP='DELETE' THEN
  IF OLD.storage_namespace_sha256 IS NOT NULL AND NOT EXISTS(
   SELECT 1 FROM sessions.session_erasure_runs q JOIN sessions.session_erasure_scopes s USING(org_id,workspace_id,source,session_id)
    JOIN sessions.session_erasure_receipts r USING(org_id,workspace_id,source,session_id)
   WHERE q.org_id=OLD.org_id AND q.workspace_id=OLD.workspace_id AND q.source=OLD.harness
    AND q.storage_namespace_sha256=OLD.storage_namespace_sha256 AND q.bucket=OLD.bucket AND r.uploads_fenced
    AND r.status='in_progress' AND q.lease_id IS NOT NULL AND q.lease_until>clock_timestamp()
    AND s.target_session_id IN(OLD.session_id,OLD.canonical_session_id)) THEN
   RAISE EXCEPTION USING ERRCODE='RH013',MESSAGE='pointer: qualified locator must be retained';END IF;
  RETURN OLD;
 END IF;
 IF OLD.storage_namespace_sha256 IS NOT NULL AND(
  ROW(OLD.org_id,OLD.workspace_id,OLD.harness,OLD.session_id,OLD.machine_id,OLD.manifest_key)
   IS DISTINCT FROM ROW(NEW.org_id,NEW.workspace_id,NEW.harness,NEW.session_id,NEW.machine_id,NEW.manifest_key)
  OR OLD.canonical_session_id IS NOT NULL AND OLD.canonical_session_id IS DISTINCT FROM NEW.canonical_session_id
  OR OLD.canonical_machine_id IS NOT NULL AND OLD.canonical_machine_id IS DISTINCT FROM NEW.canonical_machine_id) THEN
  RAISE EXCEPTION USING ERRCODE='RH013',MESSAGE='pointer: qualified locator must be retained';END IF;
 IF OLD.storage_namespace_sha256 IS NOT NULL AND NEW.storage_namespace_sha256 IS NULL AND OLD.revision IS DISTINCT FROM NEW.revision THEN
  RAISE EXCEPTION USING ERRCODE='RH013',MESSAGE='pointer: qualified replacement required';END IF;
 -- Check conflicts before invalidating the carried stamp. This check also
 -- runs under ON CONFLICT's row lock when concurrent INSERTs race.
 IF (
  OLD.storage_namespace_sha256 IS NOT NULL AND(OLD.storage_provider IS DISTINCT FROM NEW.storage_provider OR OLD.bucket IS DISTINCT FROM NEW.bucket
   OR NEW.storage_namespace_sha256 IS NOT NULL AND OLD.storage_namespace_sha256 IS DISTINCT FROM NEW.storage_namespace_sha256)
  OR OLD.storage_namespace_sha256 IS NULL AND NEW.storage_namespace_sha256 IS NOT NULL AND OLD.revision IS DISTINCT FROM NEW.revision
  OR OLD.deleted_at IS NULL AND NEW.storage_namespace_sha256 IS NOT NULL AND(OLD.storage_provider IS DISTINCT FROM 'azure' OR OLD.bucket IS DISTINCT FROM NEW.bucket)) THEN
  RAISE EXCEPTION USING ERRCODE='RH013',MESSAGE='pointer: conflicting live destination';END IF;
 IF ROW(OLD.org_id,OLD.workspace_id,OLD.harness,OLD.session_id,OLD.machine_id,OLD.storage_provider,OLD.bucket,OLD.manifest_key)
 IS DISTINCT FROM ROW(NEW.org_id,NEW.workspace_id,NEW.harness,NEW.session_id,NEW.machine_id,NEW.storage_provider,NEW.bucket,NEW.manifest_key) THEN
  NEW.storage_namespace_sha256:=NULL;
 END IF;
 RETURN NEW;
END $changed$;
CREATE TRIGGER session_index_namespace_changed BEFORE UPDATE OR DELETE ON sessions.session_index
 FOR EACH ROW EXECUTE FUNCTION sessions.session_index_namespace_changed();

CREATE FUNCTION sessions.upsert_session_index_azure(p_rows jsonb,p_namespace_sha256 text)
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
  v_existing record;
BEGIN
  IF p_namespace_sha256 IS NULL OR p_namespace_sha256!~'^[0-9a-f]{64}$' OR jsonb_typeof(p_rows) IS DISTINCT FROM 'array'
    OR jsonb_array_length(p_rows) NOT BETWEEN 1 AND 500 THEN
    RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='pointer: invalid Azure namespace batch';END IF;
  PERFORM pg_advisory_xact_lock_shared(961996,50000);
  PERFORM 1 FROM sessions.session_index_batch(p_rows);
  IF EXISTS(SELECT 1 FROM jsonb_array_elements(p_rows)i WHERE i->>'storage_provider' IS DISTINCT FROM 'azure')
    OR (SELECT count(DISTINCT i->>'bucket')FROM jsonb_array_elements(p_rows)i)<>1 THEN
    RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='pointer: mixed Azure destination';END IF;
  FOR v_existing IN SELECT s.*,i.bucket AS input_bucket
    FROM sessions.session_index s JOIN sessions.session_index_batch(p_rows)i USING(org_id,workspace_id,harness,session_id,machine_id)
    ORDER BY s.org_id,s.workspace_id,s.harness,s.session_id,s.machine_id FOR UPDATE OF s LOOP
    IF v_existing.storage_provider IS DISTINCT FROM 'azure' OR v_existing.bucket IS DISTINCT FROM v_existing.input_bucket
      OR v_existing.storage_namespace_sha256 IS NOT NULL AND v_existing.storage_namespace_sha256 IS DISTINCT FROM p_namespace_sha256 THEN
      RAISE EXCEPTION USING ERRCODE='RH013',MESSAGE='pointer: conflicting destination';END IF;
  END LOOP;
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
      revision, trace_id, deleted_at, indexed_at, scrubbed, storage_namespace_sha256)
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
           coalesce(i.scrubbed, false), p_namespace_sha256
      FROM input AS i
    ON CONFLICT ON CONSTRAINT session_index_pkey DO UPDATE SET
      storage_namespace_sha256 = p_namespace_sha256,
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
  -- Location-change invalidation runs for every writer. Restamp only rows this
  -- qualified revision-fenced write actually applied; this remains one transaction.
  UPDATE sessions.session_index s SET storage_namespace_sha256=p_namespace_sha256
    WHERE v_written @> jsonb_build_array(jsonb_build_object('o',s.org_id,'w',s.workspace_id,'h',s.harness,'s',s.session_id,'m',s.machine_id));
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


CREATE FUNCTION sessions.ingest_operator_runtime_upsert_azure(p_rows jsonb,p_canonical text,p_canonical_machine text,p_namespace_sha256 text)
RETURNS TABLE(applied boolean,revision bigint,fenced boolean)
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $upsert$
DECLARE v_row jsonb;v_org text;v_ws text;v_source text;v_session text;v_id text;v_result record;
BEGIN
 PERFORM sessions.ingest_require_role('search_consumer_runtime');
 PERFORM pg_advisory_xact_lock_shared(961996,50000);
 IF jsonb_typeof(p_rows) IS DISTINCT FROM 'array' OR jsonb_array_length(p_rows)<>1 THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='operator pointer: one row required';END IF;
 v_row:=p_rows->0;v_org:=sessions.ingest_identifier(v_row->'org_id',false);v_ws:=sessions.ingest_identifier(v_row->'workspace_id',true);
 v_source:=sessions.ingest_identifier(v_row->'harness',false);v_session:=sessions.ingest_identifier(v_row->'session_id',false);
 p_canonical:=sessions.ingest_identifier(to_jsonb(p_canonical),false);
 p_canonical_machine:=sessions.ingest_identifier(to_jsonb(p_canonical_machine),false);
 FOR v_id IN SELECT id FROM(SELECT DISTINCT unnest(ARRAY[v_session,p_canonical]) AS id) AS pairs ORDER BY id COLLATE "C" LOOP
  PERFORM pg_advisory_xact_lock(hashtextextended(concat_ws(chr(31),'96bulls:operator-write',v_org,v_ws,v_source,v_id),0));
 END LOOP;
 IF EXISTS(SELECT 1 FROM sessions.session_erasure_fences WHERE org_id=v_org AND workspace_id=v_ws AND source=v_source AND session_id=ANY(ARRAY[v_session,p_canonical])) THEN
  RETURN QUERY SELECT false,0::bigint,true;RETURN;END IF;
 SELECT x.applied,x.revision INTO v_result FROM sessions.upsert_session_index_azure(p_rows,p_namespace_sha256) AS x;
 UPDATE sessions.session_index SET canonical_session_id=p_canonical,canonical_machine_id=p_canonical_machine
 WHERE org_id=v_org AND workspace_id=v_ws AND harness=v_source AND session_id=v_session AND machine_id=v_row->>'machine_id'
  AND manifest_key=v_row->>'manifest_key' AND deleted_at IS NULL;
 IF v_result.applied IS TRUE THEN
  UPDATE sessions.session_index t SET storage_namespace_sha256=p_namespace_sha256
  WHERE t.org_id=v_org AND t.workspace_id=v_ws AND t.harness=v_source AND t.session_id=v_session AND t.machine_id=v_row->>'machine_id'
   AND t.manifest_key=v_row->>'manifest_key' AND t.revision=v_result.revision AND t.deleted_at IS NULL;
 END IF;
 RETURN QUERY SELECT coalesce(v_result.applied,false),coalesce(v_result.revision,0)::bigint,false;
END $upsert$;

CREATE OR REPLACE FUNCTION sessions.ingest_operator_runtime_begin(p_org text,p_ws text,p_source text,p_session text,p_request text,p_actor_kind text,p_actor_id text,p_bucket text,p_key_root text,p_store_ref text) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $runtime_begin$
DECLARE v_ids text[];v_id text;v_receipt jsonb;
BEGIN
 PERFORM sessions.ingest_org_admission_hold_check(p_org,'erasure'); -- 062320 org admission hold
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 PERFORM pg_advisory_xact_lock(961996,50000);
 IF EXISTS(SELECT 1 FROM sessions.session_erasure_runs q LEFT JOIN sessions.session_erasure_scopes s
  USING(org_id,workspace_id,source,session_id) WHERE q.org_id=p_org AND q.workspace_id=p_ws AND q.source=p_source
  AND(q.session_id=p_session OR s.target_session_id=p_session) AND q.storage_namespace_sha256 IS NOT NULL) THEN
  RAISE EXCEPTION USING ERRCODE='RH013',MESSAGE='operator erase: Azure lifecycle required';END IF;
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

CREATE FUNCTION sessions.ingest_operator_runtime_begin_azure(p_org text,p_ws text,p_source text,p_session text,p_request text,p_actor_kind text,p_actor_id text,p_bucket text,p_key_root text,p_store_ref text,p_namespace_sha256 text) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $runtime_begin$
DECLARE v_ids text[];v_id text;v_receipt jsonb;
BEGIN
 PERFORM sessions.ingest_org_admission_hold_check(p_org,'erasure'); -- 062320 org admission hold
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 PERFORM pg_advisory_xact_lock(961996,50000);
 IF p_namespace_sha256 IS NULL OR p_namespace_sha256!~'^[0-9a-f]{64}$' THEN
  RAISE EXCEPTION USING ERRCODE='RH013',MESSAGE='operator erase: invalid namespace';END IF;
 -- A persisted run is immutable, including on failed/completed/resumed receipts.
 IF EXISTS(SELECT 1 FROM sessions.session_erasure_runs q WHERE q.org_id=p_org AND q.workspace_id=p_ws AND q.source=p_source AND q.session_id=p_session
  AND(q.storage_namespace_sha256 IS DISTINCT FROM p_namespace_sha256 OR q.bucket IS DISTINCT FROM p_bucket
   OR q.key_root IS DISTINCT FROM p_key_root OR q.store_ref IS DISTINCT FROM p_store_ref)) THEN
  RAISE EXCEPTION USING ERRCODE='RH013',MESSAGE='operator erase: retry destination differs';END IF;
 -- Resume before consulting metadata already deleted by a prior attempt.
 v_receipt:=sessions.ingest_operator_erase_receipt(p_org,p_ws,p_source,p_session);
 IF v_receipt IS NOT NULL AND v_receipt->>'status'<>'failed' THEN
  IF NOT EXISTS(SELECT 1 FROM sessions.session_erasure_runs q WHERE q.org_id=p_org AND q.workspace_id=p_ws AND q.source=p_source AND q.session_id=p_session
   AND q.storage_namespace_sha256=p_namespace_sha256 AND q.bucket=p_bucket AND q.key_root=p_key_root AND q.store_ref=p_store_ref)
   OR NOT EXISTS(SELECT 1 FROM sessions.session_erasure_scopes s WHERE s.org_id=p_org AND s.workspace_id=p_ws AND s.source=p_source AND s.session_id=p_session AND s.target_session_id=p_session) THEN
   RAISE EXCEPTION USING ERRCODE='RH013',MESSAGE='operator erase: qualified retry missing';END IF;
  RETURN v_receipt;
 END IF;
 v_ids:=sessions.ingest_operator_runtime_ids(p_org,p_ws,p_source,p_session);
 IF cardinality(v_ids)>256 THEN RAISE EXCEPTION USING ERRCODE='RH010',MESSAGE='operator erase: alias cap exceeded';END IF;
 FOREACH v_id IN ARRAY v_ids LOOP
  PERFORM pg_advisory_xact_lock(hashtextextended(concat_ws(chr(31),'96bulls:operator-write',p_org,p_ws,p_source,v_id),0));
 END LOOP;
 IF v_ids IS DISTINCT FROM sessions.ingest_operator_runtime_ids(p_org,p_ws,p_source,p_session) THEN
  RAISE EXCEPTION USING ERRCODE='RH010',MESSAGE='operator erase: alias set changed while locking';END IF;
 IF p_bucket IS NULL OR p_bucket='' OR p_key_root IS NULL OR p_key_root!~'^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$'
  OR p_store_ref IS NULL OR p_store_ref!~'^[0-9a-f]{64}$'
  OR NOT EXISTS(SELECT 1 FROM sessions.session_index s WHERE s.org_id=p_org AND s.workspace_id=p_ws AND s.harness=p_source AND(s.session_id=ANY(v_ids) OR s.canonical_session_id=ANY(v_ids)))
  OR EXISTS(SELECT 1 FROM unnest(ARRAY[p_org,p_ws,p_source]||v_ids) AS i WHERE i IS NULL OR i!~'^[A-Za-z0-9_-][A-Za-z0-9._-]{0,127}$')
  OR EXISTS(SELECT 1 FROM sessions.session_index AS s WHERE s.org_id=p_org AND s.workspace_id=p_ws AND s.harness=p_source
   AND(s.session_id=ANY(v_ids) OR s.canonical_session_id=ANY(v_ids)) AND(
    s.storage_provider IS DISTINCT FROM 'azure' OR s.storage_namespace_sha256 IS DISTINCT FROM p_namespace_sha256 OR s.bucket IS DISTINCT FROM p_bucket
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
 INSERT INTO sessions.session_erasure_runs(org_id,workspace_id,source,session_id,bucket,key_root,store_ref,storage_namespace_sha256)
 VALUES(p_org,p_ws,p_source,p_session,p_bucket,p_key_root,p_store_ref,p_namespace_sha256)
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
 WHERE q.storage_namespace_sha256 IS NULL AND r.status='in_progress' AND r.uploads_fenced AND q.available_at<=clock_timestamp()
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
 WHERE q.storage_namespace_sha256 IS NULL AND q.org_id=p_org AND q.workspace_id=p_ws AND q.source=p_source AND q.session_id=p_session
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
 WHERE storage_namespace_sha256 IS NULL AND org_id=p_org AND workspace_id=p_ws AND source=p_source AND session_id=p_session AND lease_id=p_lease;
END $release$;

CREATE FUNCTION sessions.ingest_operator_runtime_next_azure(p_lease uuid,p_namespace_sha256 text,p_bucket text,p_key_root text,p_store_ref text) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $next$
DECLARE v_run sessions.session_erasure_runs%ROWTYPE;
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 IF p_lease IS NULL THEN RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='operator erase: lease required';END IF;
 SELECT q.* INTO v_run FROM sessions.session_erasure_runs AS q JOIN sessions.session_erasure_receipts AS r
 USING(org_id,workspace_id,source,session_id)
 WHERE q.storage_namespace_sha256=p_namespace_sha256 AND q.bucket=p_bucket AND q.key_root=p_key_root AND q.store_ref=p_store_ref AND r.status='in_progress' AND r.uploads_fenced AND q.available_at<=clock_timestamp()
  AND(q.lease_until IS NULL OR q.lease_until<=clock_timestamp())
 ORDER BY q.available_at,q.org_id,q.workspace_id,q.source,q.session_id FOR UPDATE OF q SKIP LOCKED LIMIT 1;
 IF NOT FOUND THEN RETURN NULL;END IF;
 UPDATE sessions.session_erasure_runs SET lease_id=p_lease,lease_until=clock_timestamp()+interval '60 seconds'
 WHERE org_id=v_run.org_id AND workspace_id=v_run.workspace_id AND source=v_run.source AND session_id=v_run.session_id;
 RETURN jsonb_build_object('orgId',v_run.org_id,'workspaceId',v_run.workspace_id,'source',v_run.source,'sessionId',v_run.session_id,
  'storageNamespaceSha256',v_run.storage_namespace_sha256,'bucket',v_run.bucket,'keyRoot',v_run.key_root,'storeRef',v_run.store_ref,
  'sessionIds',(SELECT jsonb_agg(target_session_id ORDER BY target_session_id COLLATE "C") FROM sessions.session_erasure_scopes
   WHERE org_id=v_run.org_id AND workspace_id=v_run.workspace_id AND source=v_run.source AND session_id=v_run.session_id));
END $next$;

CREATE FUNCTION sessions.ingest_operator_runtime_authorize_azure(p_org text,p_ws text,p_source text,p_session text,p_lease uuid,p_namespace_sha256 text,p_store_ref text) RETURNS boolean
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $authorize$
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 UPDATE sessions.session_erasure_runs AS q SET lease_until=clock_timestamp()+interval '60 seconds'
 WHERE q.storage_namespace_sha256=p_namespace_sha256 AND q.store_ref=p_store_ref AND q.org_id=p_org AND q.workspace_id=p_ws AND q.source=p_source AND q.session_id=p_session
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

CREATE FUNCTION sessions.ingest_operator_runtime_release_azure(p_org text,p_ws text,p_source text,p_session text,p_lease uuid,p_namespace_sha256 text,p_store_ref text) RETURNS void
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $release$
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 UPDATE sessions.session_erasure_runs SET lease_id=NULL,lease_until=NULL,available_at=clock_timestamp()+interval '5 seconds'
 WHERE storage_namespace_sha256=p_namespace_sha256 AND store_ref=p_store_ref AND lease_until>clock_timestamp()
 AND EXISTS(SELECT 1 FROM sessions.session_erasure_receipts r WHERE r.org_id=p_org AND r.workspace_id=p_ws AND r.source=p_source AND r.session_id=p_session AND r.status='in_progress' AND r.uploads_fenced)
 AND org_id=p_org AND workspace_id=p_ws AND source=p_source AND session_id=p_session AND lease_id=p_lease;
END $release$;

CREATE FUNCTION sessions.ingest_operator_runtime_step_azure(p_org text,p_ws text,p_source text,p_session text,p_lease uuid,p_step text,p_state text,p_count bigint,p_error text,p_namespace_sha256 text,p_store_ref text) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $step$
DECLARE v_count bigint;
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 IF NOT sessions.ingest_operator_runtime_authorize_azure(p_org,p_ws,p_source,p_session,p_lease,p_namespace_sha256,p_store_ref) THEN
  RAISE EXCEPTION USING ERRCODE='RH014',MESSAGE='operator erase: writer or lease still pending';END IF;
 SELECT greatest(p_count,coalesce((artifacts->p_step->>'count')::bigint,0)) INTO v_count FROM sessions.session_erasure_receipts
 WHERE org_id=p_org AND workspace_id=p_ws AND source=p_source AND session_id=p_session;
 RETURN sessions.ingest_operator_erase_record_step(p_org,p_ws,p_source,p_session,p_step,p_state,v_count,p_error);
END $step$;

CREATE FUNCTION sessions.ingest_operator_runtime_purge_azure(p_org text,p_ws text,p_source text,p_session text,p_lease uuid,p_namespace_sha256 text,p_store_ref text) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $purge$
DECLARE v_ids text[];v_entry jsonb;v_table text;v_col text;v_artifact text;v_count bigint;v_left bigint;v_counts jsonb:='{}';v_pass integer;
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 IF NOT sessions.ingest_operator_runtime_authorize_azure(p_org,p_ws,p_source,p_session,p_lease,p_namespace_sha256,p_store_ref) THEN
  RAISE EXCEPTION USING ERRCODE='RH014',MESSAGE='operator erase: writer or lease still pending';END IF;
 SELECT array_agg(target_session_id) INTO v_ids FROM sessions.session_erasure_scopes
 WHERE org_id=p_org AND workspace_id=p_ws AND source=p_source AND session_id=p_session;
 DELETE FROM sessions.session_directory_relationships WHERE org_id=p_org AND workspace_id=p_ws AND harness=p_source
  AND(parent_session_id=ANY(v_ids) OR child_session_id=ANY(v_ids));
 GET DIAGNOSTICS v_count=ROW_COUNT;
 v_counts:=jsonb_build_object('directoryRows',v_count);
 IF to_regclass('search_index.projection_state') IS NOT NULL THEN
  PERFORM set_config('bulls96_read.org_id',p_org,true),set_config('bulls96_read.workspace_id',p_ws,true);
  DELETE FROM search_index.projection_state WHERE org_id=p_org AND workspace_id=p_ws AND source=p_source
   AND(session_id=ANY(v_ids) OR canonical_session_id=ANY(v_ids));
  IF EXISTS(SELECT 1 FROM search_index.projection_state WHERE org_id=p_org AND workspace_id=p_ws AND source=p_source
   AND(session_id=ANY(v_ids) OR canonical_session_id=ANY(v_ids))) THEN
   RAISE EXCEPTION USING ERRCODE='RH015',MESSAGE='operator erase: search state remains';END IF;
 END IF;
 -- Derived publications can be re-queued by pointer/directory deletion triggers. Two passes
 -- remove those generated rows too; the final independent counts must be zero.
 FOR v_pass IN 1..2 LOOP
  FOR v_entry IN SELECT value FROM jsonb_array_elements(sessions.ingest_operator_runtime_catalog()) LOOP
   v_artifact:=v_entry->>0;v_table:=v_entry->>1;v_col:=v_entry->>2;
   IF to_regclass('sessions.'||v_table) IS NULL THEN CONTINUE;END IF;
   EXECUTE format('DELETE FROM sessions.%I WHERE org_id=$1 AND workspace_id=$2 AND session_id=ANY($3)%s',v_table,
    CASE WHEN v_col IS NULL THEN '' ELSE format(' AND %I=$4',v_col) END) USING p_org,p_ws,v_ids,p_source;
   GET DIAGNOSTICS v_count=ROW_COUNT;
   v_counts:=v_counts||jsonb_build_object(v_artifact,coalesce((v_counts->>v_artifact)::bigint,0)+v_count);
  END LOOP;
 END LOOP;
 FOR v_entry IN SELECT value FROM jsonb_array_elements(sessions.ingest_operator_runtime_catalog()) LOOP
  v_table:=v_entry->>1;v_col:=v_entry->>2;
  IF to_regclass('sessions.'||v_table) IS NULL THEN CONTINUE;END IF;
  EXECUTE format('SELECT count(*) FROM sessions.%I WHERE org_id=$1 AND workspace_id=$2 AND session_id=ANY($3)%s',v_table,
   CASE WHEN v_col IS NULL THEN '' ELSE format(' AND %I=$4',v_col) END) INTO v_left USING p_org,p_ws,v_ids,p_source;
  IF v_left<>0 THEN RAISE EXCEPTION USING ERRCODE='RH015',MESSAGE='operator erase: metadata remains';END IF;
 END LOOP;
 -- Keep counts and verification in the purge transaction, so a crash before the caller receives
 -- its answer cannot lose the audit evidence or report zero on the next attempt.
 FOR v_artifact IN SELECT DISTINCT value->>0 FROM jsonb_array_elements(sessions.ingest_operator_runtime_catalog()) LOOP
  SELECT greatest(coalesce((v_counts->>v_artifact)::bigint,0),coalesce((artifacts->v_artifact->>'count')::bigint,0))
  INTO v_count FROM sessions.session_erasure_receipts
  WHERE org_id=p_org AND workspace_id=p_ws AND source=p_source AND session_id=p_session;
  PERFORM sessions.ingest_operator_erase_record_step(p_org,p_ws,p_source,p_session,v_artifact,'done',v_count,NULL);
 END LOOP;
 RETURN v_counts;
END $purge$;

CREATE FUNCTION sessions.relayfacts_evidence_erase_session_azure_v1(p_org text, p_ws text, p_source text, p_session text, p_lease uuid, p_namespace_sha256 text, p_store_ref text)
RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp AS $relayfacts_evidence_erase$
DECLARE v_ids text[]; v_touched uuid[]; v_evidence integer; v_deleted integer; v_rewritten integer;
        v_claims uuid[]; v_n integer;
BEGIN
  PERFORM sessions.ingest_require_role('bulls96_session_ingest');
  IF NOT sessions.ingest_operator_runtime_authorize_azure(p_org, p_ws, p_source, p_session, p_lease, p_namespace_sha256, p_store_ref) THEN
    RAISE EXCEPTION USING ERRCODE = 'RH014', MESSAGE = 'decision records erase: writer or lease still pending';
  END IF;
  SELECT array_agg(s.target_session_id) INTO v_ids FROM sessions.session_erasure_scopes AS s
   WHERE s.org_id = p_org AND s.workspace_id = p_ws AND s.source = p_source AND s.session_id = p_session;
  -- Lock the affected records in id order, so a concurrent merge cannot add evidence between the delete
  -- and the record decision below.
  SELECT coalesce(array_agg(l.id ORDER BY l.id), '{}') INTO v_touched FROM (
    SELECT t.id FROM sessions.relayfacts_v1 AS t
     WHERE t.org_id = p_org AND t.workspace_id = p_ws
       AND EXISTS (SELECT 1 FROM sessions.relayfacts_evidence_v1 AS e
                    WHERE e.decision_id = t.id AND e.source = p_source AND e.session_id = ANY (v_ids))
     ORDER BY t.id FOR UPDATE) AS l;
  DELETE FROM sessions.relayfacts_evidence_v1 AS e
   WHERE e.decision_id = ANY (v_touched) AND e.source = p_source AND e.session_id = ANY (v_ids);
  GET DIAGNOSTICS v_evidence = ROW_COUNT;
  DELETE FROM sessions.relayfacts_v1 AS t
   WHERE t.id = ANY (v_touched)
     AND NOT EXISTS (SELECT 1 FROM sessions.relayfacts_evidence_v1 AS e WHERE e.decision_id = t.id);
  GET DIAGNOSTICS v_deleted = ROW_COUNT;
  UPDATE sessions.relayfacts_v1 AS t
     SET statement = (SELECT e.claim FROM sessions.relayfacts_evidence_v1 AS e
                       WHERE e.decision_id = t.id ORDER BY e.created_at, e.id LIMIT 1),
         updated_at = now()
   WHERE t.id = ANY (v_touched);
  GET DIAGNOSTICS v_rewritten = ROW_COUNT;
  -- 20261105062150: the same rules for intent and constraint claims, counted in the same totals. A kept claim
  -- also loses its observed_at and falls back to scope 'session' (either may have come from the erased session).
  SELECT coalesce(array_agg(l.id ORDER BY l.id), '{}') INTO v_claims FROM (
    SELECT c.id FROM sessions.relayfacts_claims_v1 AS c
     WHERE c.org_id = p_org AND c.workspace_id = p_ws
       AND EXISTS (SELECT 1 FROM sessions.relayfacts_claim_evidence_v1 AS e
                    WHERE e.claim_id = c.id AND e.source = p_source AND e.session_id = ANY (v_ids))
     ORDER BY c.id FOR UPDATE) AS l;
  DELETE FROM sessions.relayfacts_claim_evidence_v1 AS e
   WHERE e.claim_id = ANY (v_claims) AND e.source = p_source AND e.session_id = ANY (v_ids);
  GET DIAGNOSTICS v_n = ROW_COUNT;
  v_evidence := v_evidence + v_n;
  DELETE FROM sessions.relayfacts_claims_v1 AS c
   WHERE c.id = ANY (v_claims)
     AND NOT EXISTS (SELECT 1 FROM sessions.relayfacts_claim_evidence_v1 AS e WHERE e.claim_id = c.id);
  GET DIAGNOSTICS v_n = ROW_COUNT;
  v_deleted := v_deleted + v_n;
  UPDATE sessions.relayfacts_claims_v1 AS c
     SET statement = (SELECT e.claim FROM sessions.relayfacts_claim_evidence_v1 AS e
                       WHERE e.claim_id = c.id ORDER BY e.created_at, e.id LIMIT 1),
         observed_at = NULL, scope = 'session', updated_at = now()
   WHERE c.id = ANY (v_claims);
  GET DIAGNOSTICS v_n = ROW_COUNT;
  v_rewritten := v_rewritten + v_n;
  IF EXISTS (SELECT 1 FROM sessions.relayfacts_claim_evidence_v1 AS e JOIN sessions.relayfacts_claims_v1 AS c ON c.id = e.claim_id
              WHERE c.org_id = p_org AND c.workspace_id = p_ws AND e.source = p_source AND e.session_id = ANY (v_ids)) THEN
    RAISE EXCEPTION USING ERRCODE = 'RH015', MESSAGE = 'decision records erase: claim evidence remains';
  END IF;
  IF EXISTS (SELECT 1 FROM sessions.relayfacts_evidence_v1 AS e JOIN sessions.relayfacts_v1 AS t ON t.id = e.decision_id
              WHERE t.org_id = p_org AND t.workspace_id = p_ws AND e.source = p_source AND e.session_id = ANY (v_ids)) THEN
    RAISE EXCEPTION USING ERRCODE = 'RH015', MESSAGE = 'decision records erase: evidence remains';
  END IF;
  RETURN jsonb_build_object('evidenceRows', v_evidence, 'recordsDeleted', v_deleted, 'recordsRewritten', v_rewritten);
END
$relayfacts_evidence_erase$;


-- New entry points are private; preserve all original entry names/arities/ACLs.
REVOKE ALL ON FUNCTION sessions.session_index_namespace_changed() FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,search_consumer_runtime;
REVOKE ALL ON FUNCTION sessions.upsert_session_index_azure(jsonb,text) FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,search_consumer_runtime;
GRANT EXECUTE ON FUNCTION sessions.upsert_session_index_azure(jsonb,text) TO service_role;
GRANT EXECUTE ON FUNCTION sessions.upsert_session_index_azure(jsonb,text) TO search_consumer_runtime;
REVOKE ALL ON FUNCTION sessions.ingest_operator_runtime_upsert_azure(jsonb,text,text,text) FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,search_consumer_runtime;
GRANT EXECUTE ON FUNCTION sessions.ingest_operator_runtime_upsert_azure(jsonb,text,text,text) TO search_consumer_runtime;
REVOKE ALL ON FUNCTION sessions.ingest_operator_runtime_begin_azure(text,text,text,text,text,text,text,text,text,text,text) FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,search_consumer_runtime;
GRANT EXECUTE ON FUNCTION sessions.ingest_operator_runtime_begin_azure(text,text,text,text,text,text,text,text,text,text,text) TO bulls96_session_ingest;
REVOKE ALL ON FUNCTION sessions.ingest_operator_runtime_next_azure(uuid,text,text,text,text) FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,search_consumer_runtime;
GRANT EXECUTE ON FUNCTION sessions.ingest_operator_runtime_next_azure(uuid,text,text,text,text) TO bulls96_session_ingest;
REVOKE ALL ON FUNCTION sessions.ingest_operator_runtime_authorize_azure(text,text,text,text,uuid,text,text) FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,search_consumer_runtime;
GRANT EXECUTE ON FUNCTION sessions.ingest_operator_runtime_authorize_azure(text,text,text,text,uuid,text,text) TO bulls96_session_ingest;
REVOKE ALL ON FUNCTION sessions.ingest_operator_runtime_release_azure(text,text,text,text,uuid,text,text) FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,search_consumer_runtime;
GRANT EXECUTE ON FUNCTION sessions.ingest_operator_runtime_release_azure(text,text,text,text,uuid,text,text) TO bulls96_session_ingest;
REVOKE ALL ON FUNCTION sessions.ingest_operator_runtime_step_azure(text,text,text,text,uuid,text,text,bigint,text,text,text) FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,search_consumer_runtime;
GRANT EXECUTE ON FUNCTION sessions.ingest_operator_runtime_step_azure(text,text,text,text,uuid,text,text,bigint,text,text,text) TO bulls96_session_ingest;
REVOKE ALL ON FUNCTION sessions.ingest_operator_runtime_purge_azure(text,text,text,text,uuid,text,text) FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,search_consumer_runtime;
GRANT EXECUTE ON FUNCTION sessions.ingest_operator_runtime_purge_azure(text,text,text,text,uuid,text,text) TO bulls96_session_ingest;
REVOKE ALL ON FUNCTION sessions.relayfacts_evidence_erase_session_azure_v1(text,text,text,text,uuid,text,text) FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,search_consumer_runtime;
GRANT EXECUTE ON FUNCTION sessions.relayfacts_evidence_erase_session_azure_v1(text,text,text,text,uuid,text,text) TO bulls96_session_ingest;
