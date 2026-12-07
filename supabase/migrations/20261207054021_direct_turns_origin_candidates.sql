-- Direct receipts use the S3 ledger. This records the managed publication
-- generation and exact object obligations before the receiver dispatches PUTs.
-- A provisional generation owns its own bytes, so retirement cannot redact
-- chunks belonging to the current live publication.
CREATE TABLE sessions.ingest_direct_turn_candidates (
  generation uuid PRIMARY KEY REFERENCES sessions.ingest_publication_generation_origins(generation),
  batch_digest text NOT NULL CHECK (batch_digest ~ '^[0-9a-f]{64}$'),
  claim_token uuid NOT NULL,
  base_generation uuid NOT NULL REFERENCES sessions.ingest_publication_generations(generation),
  base_head_version bigint NOT NULL,
  base_manifest_etag text,
  lease_until timestamptz,
  staged boolean NOT NULL DEFAULT false,
  pointer_row jsonb CHECK (jsonb_typeof(pointer_row) = 'object')
);
CREATE INDEX ingest_direct_turn_candidate_expiry_idx
  ON sessions.ingest_direct_turn_candidates(lease_until,generation) WHERE lease_until IS NOT NULL;
CREATE INDEX ingest_direct_turn_candidate_claim_idx
  ON sessions.ingest_direct_turn_candidates(claim_token, batch_digest);
ALTER TABLE sessions.ingest_direct_turn_candidates ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON sessions.ingest_direct_turn_candidates FROM PUBLIC, anon, authenticated, service_role,
  bulls96_session_ingest, bulls96_session_ingest_seeder, search_consumer_runtime, bulls96_read_api;

-- The hosted writer may inspect only the base of its own managed turn image.
-- Registration rechecks the returned head version and exact indexed ETag.
CREATE FUNCTION sessions.ingest_direct_turn_base_origin(p jsonb,p_provider text,p_origin_sha256 text) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp
AS $direct_base$
DECLARE
  v_origin constant text := 'relayhistory:conversation_turns:v1';
  v_org text; v_ws text; v_user text; v_source text; v_session text;
  v_harness text; v_segment text; v_machine text;
  v_head sessions.ingest_publication_heads%ROWTYPE;
  v_pointer jsonb; v_base uuid; v_revision text;
BEGIN
  PERFORM sessions.ingest_require_role('bulls96_session_ingest');
  PERFORM sessions.ingest_publication_origin_validate(p_provider,p_origin_sha256);
  PERFORM sessions.ingest_exact_keys(p,ARRAY['generation','tenant','source','sessionId']);
  PERFORM sessions.ingest_exact_keys(p->'tenant',ARRAY['orgId','workspaceId','userId']);
  PERFORM sessions.ingest_require_generation(p->>'generation');
  IF p_provider<>'s3' THEN RAISE EXCEPTION USING ERRCODE='22023', MESSAGE='direct turns: expected S3 origin'; END IF;
  v_org:=sessions.ingest_identifier(p#>'{tenant,orgId}',false);
  v_ws:=sessions.ingest_identifier(p#>'{tenant,workspaceId}',false);
  v_user:=sessions.ingest_identifier(p#>'{tenant,userId}',false);
  v_source:=sessions.ingest_identifier(p->'source',false);
  v_session:=sessions.ingest_identifier(p->'sessionId',false);
  PERFORM sessions.ingest_org_admission_hold_check(v_org,'admission');
  IF NOT EXISTS (SELECT 1 FROM sessions.turn_writers
    WHERE (org_id,workspace_id,user_id,source,session_id)=(v_org,v_ws,v_user,v_source,v_session))
    OR EXISTS (SELECT 1 FROM sessions.turn_session_fences
    WHERE (org_id,workspace_id,source,session_id)=(v_org,v_ws,v_source,v_session))
  THEN RAISE EXCEPTION USING ERRCODE='40001', MESSAGE='direct turns: publication scope fenced or unregistered'; END IF;
  v_harness:=sessions.ingest_publication_component(v_source);
  v_segment:=sessions.ingest_publication_component(v_session);
  v_machine:='srv_'||left(encode(sha256(convert_to(v_ws||chr(31)||v_origin||chr(31)||v_user,'UTF8')),'hex'),32);
  SELECT * INTO v_head FROM sessions.ingest_publication_heads
    WHERE (org_id,workspace_id,user_id,origin_id,source,session_id)=(v_org,v_ws,v_user,v_origin,v_source,v_session);
  IF v_head.generation IS NULL OR (v_head.state='retired' AND v_head.pointer_revision=0 AND v_head.current_key IS NULL) THEN
    v_revision:='1';
  ELSIF v_head.state='live' AND v_head.acquisition_epoch=0
    AND (v_head.build_lease_until IS NULL OR v_head.build_lease_until<=clock_timestamp())
    AND sessions.ingest_publication_origin_check(v_head.generation,p_provider,p_origin_sha256) THEN
    SELECT jsonb_build_object('org_id',i.org_id,'workspace_id',i.workspace_id,'user_id',i.user_id,'harness',i.harness,
      'session_id',i.session_id,'machine_id',i.machine_id,'storage_provider',i.storage_provider,'bucket',i.bucket,
      'manifest_key',i.manifest_key,'manifest_etag',i.manifest_etag,'content_sha256',encode(i.content_sha256,'hex'),
      'raw_format',i.raw_format,'revision',i.revision::text,'deleted_at',i.deleted_at)
    INTO v_pointer FROM sessions.session_index i
    WHERE (i.org_id,i.workspace_id,i.user_id,i.harness,i.session_id,i.machine_id)=(v_org,v_ws,v_user,v_harness,v_segment,v_machine)
      AND (i.manifest_key,i.revision,encode(i.content_sha256,'hex'))=(v_head.current_key,v_head.pointer_revision,v_head.current_raw_sha256)
      AND i.deleted_at IS NULL AND i.storage_provider='s3' AND i.manifest_etag IS NOT NULL;
    IF NOT FOUND THEN RAISE EXCEPTION USING ERRCODE='40001', MESSAGE='direct turns: indexed base pointer unavailable'; END IF;
    v_base:=v_head.generation;
    v_revision:=(v_head.pointer_revision::numeric+1)::text;
  ELSE
    RAISE EXCEPTION USING ERRCODE='40001', MESSAGE='direct turns: base head unavailable';
  END IF;
  RETURN jsonb_build_object('headVersion',v_head.row_version::text,'generation',v_base,'revision',v_revision,'pointer',v_pointer);
END
$direct_base$;
REVOKE ALL ON FUNCTION sessions.ingest_direct_turn_base_origin(jsonb,text,text)
  FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,bulls96_session_ingest_seeder,search_consumer_runtime,bulls96_read_api;
GRANT EXECUTE ON FUNCTION sessions.ingest_direct_turn_base_origin(jsonb,text,text) TO bulls96_session_ingest;

-- Exact live pointers and the frozen-Neon census result in one snapshot. The
-- receiver compares two reads around the same canonical fold used by GET.
-- The ingest role may evaluate this private predicate through the scoped snapshot.
-- Its direct EXECUTE grant remains restricted to service_role.
CREATE OR REPLACE FUNCTION sessions.session_analysis_neon_free(p_org_id text, p_workspace_id text, p_session_id text)
RETURNS boolean LANGUAGE plpgsql STABLE SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp AS $neon_free$
BEGIN
  PERFORM sessions.session_analysis_require_caller(ARRAY['service_role', '<runtime>', 'bulls96_analysis_admit', 'bulls96_read_api', 'bulls96_session_ingest']);
  RETURN (
  WITH seal AS (SELECT sealed_at FROM sessions.ingest_frozen_source_completeness WHERE singleton),
  ptr AS (
    SELECT p.session_id, p.created_at, p.deleted_at FROM sessions.session_index AS p
     WHERE p.org_id = p_org_id AND p.workspace_id = p_workspace_id
       AND (coalesce(p.canonical_session_id, p.session_id) = p_session_id OR p.session_id = p_session_id)
  )
  SELECT EXISTS (SELECT 1 FROM seal)
     AND EXISTS (SELECT 1 FROM ptr WHERE ptr.deleted_at IS NULL)
     AND NOT EXISTS (SELECT 1 FROM ptr, seal WHERE ptr.created_at <= seal.sealed_at)
     AND NOT EXISTS (
       SELECT 1 FROM sessions.ingest_frozen_source_records AS r
        WHERE r.org_id = p_org_id
          AND (r.session_id = p_session_id OR r.session_id IN (SELECT ptr.session_id FROM ptr)))
     AND EXISTS (SELECT 1 FROM sessions.session_neon_census_seal WHERE singleton)
     AND NOT EXISTS (
       SELECT 1 FROM sessions.session_neon_census AS c
        WHERE c.org_id = p_org_id
          AND (c.session_id = p_session_id OR c.session_id IN (SELECT ptr.session_id FROM ptr))));
END
$neon_free$;

CREATE FUNCTION sessions.ingest_direct_turn_check_scope(p jsonb) RETURNS boolean
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp
AS $direct_check_scope$
DECLARE
  v_org text; v_ws text; v_user text; v_pair record;
BEGIN
  PERFORM sessions.ingest_require_role('bulls96_session_ingest');
  PERFORM sessions.ingest_exact_keys(p,ARRAY['generation','tenant','sessions']);
  PERFORM sessions.ingest_exact_keys(p->'tenant',ARRAY['orgId','workspaceId','userId']);
  PERFORM sessions.ingest_require_generation(p->>'generation');
  v_org:=sessions.ingest_identifier(p#>'{tenant,orgId}',false);
  v_ws:=sessions.ingest_identifier(p#>'{tenant,workspaceId}',false);
  v_user:=sessions.ingest_identifier(p#>'{tenant,userId}',false);
  IF jsonb_typeof(p->'sessions') IS DISTINCT FROM 'array' OR jsonb_array_length(p->'sessions') NOT BETWEEN 1 AND 500
  THEN RAISE EXCEPTION USING ERRCODE='22023', MESSAGE='direct turns: invalid snapshot scope'; END IF;
  PERFORM sessions.ingest_org_admission_hold_check(v_org,'publication');
  PERFORM sessions.operator_user_erase_control_gate(v_org,v_ws,v_user);
  PERFORM sessions.ingest_lock_fences(v_org,v_ws,v_user);
  FOR v_pair IN SELECT source,session_id FROM sessions.ingest_session_pairs(p->'sessions')
    ORDER BY source COLLATE "C",session_id COLLATE "C" LOOP
    IF NOT pg_try_advisory_xact_lock(hashtextextended(v_org||chr(31)||v_ws||chr(31)||v_pair.source||chr(31)||v_pair.session_id,0))
    THEN RAISE EXCEPTION USING ERRCODE='40001', MESSAGE='direct turns: snapshot scope unavailable'; END IF;
    IF NOT EXISTS (SELECT 1 FROM sessions.turn_writers WHERE
      (org_id,workspace_id,user_id,source,session_id)=(v_org,v_ws,v_user,v_pair.source,v_pair.session_id))
      OR EXISTS (SELECT 1 FROM sessions.turn_session_fences WHERE
      (org_id,workspace_id,source,session_id)=(v_org,v_ws,v_pair.source,v_pair.session_id))
      OR EXISTS (SELECT 1 FROM sessions.upload_deletions WHERE
      (org_id,workspace_id,user_id,origin_id,source,session_id)=
        (v_org,v_ws,v_user,'relayhistory:conversation_turns:v1',v_pair.source,v_pair.session_id))
      OR EXISTS (SELECT 1 FROM sessions.session_erasure_fences WHERE org_id=v_org AND workspace_id=v_ws
        AND (source,session_id) IN ((v_pair.source,v_pair.session_id),
          (sessions.ingest_publication_component(v_pair.source),sessions.ingest_publication_component(v_pair.session_id))))
    THEN RAISE EXCEPTION USING ERRCODE='40001', MESSAGE='direct turns: snapshot scope fenced or unregistered'; END IF;
  END LOOP;

  RETURN true;
END
$direct_check_scope$;
REVOKE ALL ON FUNCTION sessions.ingest_direct_turn_check_scope(jsonb)
  FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,bulls96_session_ingest_seeder,search_consumer_runtime,bulls96_read_api;
GRANT EXECUTE ON FUNCTION sessions.ingest_direct_turn_check_scope(jsonb) TO bulls96_session_ingest;

CREATE FUNCTION sessions.ingest_direct_turn_stage_state(p jsonb) RETURNS boolean
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp
AS $direct_stage_state$
DECLARE
  v_token uuid; v_digest text; v_origin text; v_mark boolean;
  v_active integer; v_total integer; v_ready integer; v_committed integer;
BEGIN
  PERFORM sessions.ingest_exact_keys(p,ARRAY['generation','tenant','sessions','claimToken','batchDigest','originSha256','mark']);
  PERFORM sessions.ingest_direct_turn_check_scope(p-ARRAY['claimToken','batchDigest','originSha256','mark']);
  v_token:=(p->>'claimToken')::uuid; v_digest:=sessions.ingest_digest(p->'batchDigest'); v_origin:=p->>'originSha256';
  PERFORM sessions.ingest_publication_origin_validate('s3',v_origin);
  IF v_token IS NULL OR jsonb_typeof(p->'mark') IS DISTINCT FROM 'boolean'
  THEN RAISE EXCEPTION USING ERRCODE='22023', MESSAGE='direct turns: invalid staging witness request'; END IF;
  v_mark:=(p->>'mark')::boolean;

  SELECT count(*), count(*) FILTER (WHERE q.active),
    count(*) FILTER (WHERE q.active AND q.landed), count(*) FILTER (WHERE q.active AND q.landed AND q.staged)
    INTO v_total,v_active,v_ready,v_committed
  FROM (
    SELECT c.staged,c.pointer_row IS NOT NULL AS landed,
      g.state='building' AND c.lease_until IS NOT NULL
      AND (c.staged OR c.lease_until>clock_timestamp()) AND h.build_attempt_token=g.generation
      AND (g.source,g.session_id) IN (SELECT source,session_id FROM sessions.ingest_session_pairs(p->'sessions'))
      AND sessions.ingest_publication_origin_check(g.generation,'s3',v_origin) AS active
    FROM sessions.ingest_direct_turn_candidates c
    JOIN sessions.ingest_publication_generations g USING(generation)
    LEFT JOIN sessions.ingest_publication_heads h USING(org_id,workspace_id,user_id,origin_id,source,session_id)
    WHERE c.claim_token=v_token AND c.batch_digest=v_digest AND
      (g.org_id,g.workspace_id,g.user_id,g.origin_id)=
        (p#>>'{tenant,orgId}',p#>>'{tenant,workspaceId}',p#>>'{tenant,userId}','relayhistory:conversation_turns:v1')
  ) q;
  IF NOT v_mark AND v_active=0 THEN RETURN false; END IF;
  IF v_active=0 OR v_ready<>v_total OR (NOT v_mark AND v_committed<>v_total)
  THEN RAISE EXCEPTION USING ERRCODE='40001', MESSAGE='direct turns: staging attempt incomplete'; END IF;
  IF v_mark THEN
    UPDATE sessions.ingest_direct_turn_candidates c SET staged=true
    FROM sessions.ingest_publication_generations g
    WHERE c.generation=g.generation AND c.claim_token=v_token AND c.batch_digest=v_digest AND
      (g.org_id,g.workspace_id,g.user_id,g.origin_id)=
        (p#>>'{tenant,orgId}',p#>>'{tenant,workspaceId}',p#>>'{tenant,userId}','relayhistory:conversation_turns:v1');
  END IF;
  RETURN true;
END
$direct_stage_state$;
REVOKE ALL ON FUNCTION sessions.ingest_direct_turn_stage_state(jsonb)
  FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,bulls96_session_ingest_seeder,search_consumer_runtime,bulls96_read_api;
GRANT EXECUTE ON FUNCTION sessions.ingest_direct_turn_stage_state(jsonb) TO bulls96_session_ingest;

ALTER TABLE sessions.turn_writers ADD COLUMN direct_s3_origin_sha256 text
  CHECK (direct_s3_origin_sha256 ~ '^[0-9a-f]{64}$');

CREATE TABLE sessions.ingest_direct_turn_fanout (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  org_id text NOT NULL, workspace_id text NOT NULL, user_id text NOT NULL,
  source text NOT NULL, session_id text NOT NULL,
  origin_sha256 text NOT NULL CHECK (origin_sha256 ~ '^[0-9a-f]{64}$'),
  queued_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  lease_token uuid, lease_until timestamptz,
  UNIQUE (org_id,workspace_id,user_id,source,session_id)
);
CREATE INDEX ingest_direct_turn_fanout_due ON sessions.ingest_direct_turn_fanout
  (origin_sha256,(coalesce(lease_until,queued_at)),id);
CREATE INDEX ingest_direct_turn_fanout_age ON sessions.ingest_direct_turn_fanout(origin_sha256,queued_at);
ALTER TABLE sessions.ingest_direct_turn_fanout ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON sessions.ingest_direct_turn_fanout
  FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,bulls96_session_ingest_seeder,search_consumer_runtime,bulls96_read_api;

-- Arm the cross-store obligation before the first S3 ledger PUT. Both locks
-- are held until this registration commits, as they are for SQL publication.
CREATE FUNCTION sessions.ingest_direct_turn_arm_scope(p jsonb) RETURNS boolean
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp
AS $direct_arm_scope$
BEGIN
  PERFORM sessions.ingest_publication_origin_validate('s3',p->>'originSha256');
  PERFORM sessions.ingest_direct_turn_check_scope(p-'originSha256');
  IF EXISTS (SELECT 1 FROM sessions.turn_writers w JOIN sessions.ingest_session_pairs(p->'sessions') x
    ON (w.org_id,w.workspace_id,w.user_id,w.source,w.session_id)=
      (p#>>'{tenant,orgId}',p#>>'{tenant,workspaceId}',p#>>'{tenant,userId}',x.source,x.session_id)
    WHERE w.direct_s3_origin_sha256 IS NOT NULL AND w.direct_s3_origin_sha256<>p->>'originSha256')
  THEN RAISE EXCEPTION USING ERRCODE='40001', MESSAGE='direct turns: writer origin changed'; END IF;
  UPDATE sessions.turn_writers w SET direct_s3_origin_sha256=p->>'originSha256'
  FROM sessions.ingest_session_pairs(p->'sessions') x
  WHERE (w.org_id,w.workspace_id,w.user_id,w.source,w.session_id)=
    (p#>>'{tenant,orgId}',p#>>'{tenant,workspaceId}',p#>>'{tenant,userId}',x.source,x.session_id)
    AND w.direct_s3_origin_sha256 IS NULL;
  RETURN true;
END
$direct_arm_scope$;
REVOKE ALL ON FUNCTION sessions.ingest_direct_turn_arm_scope(jsonb)
  FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,bulls96_session_ingest_seeder,search_consumer_runtime,bulls96_read_api;
GRANT EXECUTE ON FUNCTION sessions.ingest_direct_turn_arm_scope(jsonb) TO bulls96_session_ingest;

-- 062020 inserts the per-writer deletion before it removes the writer row.
-- Capture it in that transaction, for operator, selection, and frozen import.
CREATE FUNCTION sessions.ingest_direct_turn_fanout_capture() RETURNS trigger
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp
AS $direct_fanout_capture$
DECLARE v_origin text;
BEGIN
  IF NEW.origin_id='relayhistory:conversation_turns:v1' THEN
    SELECT w.direct_s3_origin_sha256 INTO v_origin FROM sessions.turn_writers w WHERE
      (w.org_id,w.workspace_id,w.user_id,w.source,w.session_id)=
      (NEW.org_id,NEW.workspace_id,NEW.user_id,NEW.source,NEW.session_id);
    IF v_origin IS NOT NULL THEN
      INSERT INTO sessions.ingest_direct_turn_fanout(org_id,workspace_id,user_id,source,session_id,origin_sha256)
      VALUES (NEW.org_id,NEW.workspace_id,NEW.user_id,NEW.source,NEW.session_id,v_origin)
      ON CONFLICT (org_id,workspace_id,user_id,source,session_id) DO NOTHING;
    END IF;
  END IF;
  RETURN NEW;
END
$direct_fanout_capture$;
REVOKE ALL ON FUNCTION sessions.ingest_direct_turn_fanout_capture()
  FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,bulls96_session_ingest_seeder,search_consumer_runtime,bulls96_read_api;
CREATE TRIGGER ingest_direct_turn_fanout_capture AFTER INSERT ON sessions.upload_deletions
  FOR EACH ROW EXECUTE FUNCTION sessions.ingest_direct_turn_fanout_capture();

CREATE FUNCTION sessions.ingest_direct_turn_fanout_claim(p jsonb) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp
AS $direct_fanout_claim$
DECLARE v_limit integer; v_result jsonb; v_now timestamptz:=clock_timestamp();
BEGIN
  PERFORM sessions.ingest_require_role('bulls96_session_ingest');
  PERFORM sessions.ingest_exact_keys(p,ARRAY['generation','originSha256','limit']);
  PERFORM sessions.ingest_require_generation(p->>'generation');
  PERFORM sessions.ingest_publication_origin_validate('s3',p->>'originSha256');
  v_limit:=sessions.ingest_bounded(p->'limit',1,50);
  -- An expired lease counts as newly eligible. A denied writer must not
  -- repeatedly take a slot before work that has been eligible for longer.
  WITH due AS (
    SELECT q.id,coalesce(q.lease_until,q.queued_at) AS eligible_at FROM sessions.ingest_direct_turn_fanout q
    WHERE q.origin_sha256=p->>'originSha256' AND coalesce(q.lease_until,q.queued_at)<=v_now
    ORDER BY eligible_at,q.id LIMIT v_limit FOR UPDATE SKIP LOCKED
  ), leased AS (
    UPDATE sessions.ingest_direct_turn_fanout q SET
      lease_token=gen_random_uuid(),lease_until=v_now+interval '60 seconds'
    FROM due WHERE q.id=due.id RETURNING q.*,due.eligible_at
  )
  SELECT coalesce(jsonb_agg(jsonb_build_object(
    'id',q.id,'token',q.lease_token,'orgId',q.org_id,'workspaceId',q.workspace_id,
    'userId',q.user_id,'source',q.source,'sessionId',q.session_id
  ) ORDER BY q.eligible_at,q.id),'[]'::jsonb) INTO v_result FROM leased q;
  RETURN v_result;
END
$direct_fanout_claim$;
REVOKE ALL ON FUNCTION sessions.ingest_direct_turn_fanout_claim(jsonb)
  FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,bulls96_session_ingest_seeder,search_consumer_runtime,bulls96_read_api;
GRANT EXECUTE ON FUNCTION sessions.ingest_direct_turn_fanout_claim(jsonb) TO bulls96_session_ingest;

CREATE FUNCTION sessions.ingest_direct_turn_fanout_finish(p jsonb) RETURNS boolean
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp
AS $direct_fanout_finish$
BEGIN
  PERFORM sessions.ingest_require_role('bulls96_session_ingest');
  PERFORM sessions.ingest_exact_keys(p,ARRAY['generation','originSha256','id','token']);
  PERFORM sessions.ingest_require_generation(p->>'generation');
  PERFORM sessions.ingest_publication_origin_validate('s3',p->>'originSha256');
  DELETE FROM sessions.ingest_direct_turn_fanout WHERE id=(p->>'id')::uuid AND origin_sha256=p->>'originSha256'
    AND lease_token=(p->>'token')::uuid AND lease_until>clock_timestamp();
  RETURN FOUND;
END
$direct_fanout_finish$;
REVOKE ALL ON FUNCTION sessions.ingest_direct_turn_fanout_finish(jsonb)
  FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,bulls96_session_ingest_seeder,search_consumer_runtime,bulls96_read_api;
GRANT EXECUTE ON FUNCTION sessions.ingest_direct_turn_fanout_finish(jsonb) TO bulls96_session_ingest;

CREATE TABLE sessions.ingest_direct_turn_fanout_checkpoint (
  origin_sha256 text PRIMARY KEY CHECK (origin_sha256 ~ '^[0-9a-f]{64}$'),
  generation text NOT NULL CHECK (generation ~ '^[0-9a-f]{64}$'),
  probe_sha256 text NOT NULL CHECK (probe_sha256 ~ '^[0-9a-f]{64}$'),
  completed_at timestamptz NOT NULL
);
ALTER TABLE sessions.ingest_direct_turn_fanout_checkpoint ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON sessions.ingest_direct_turn_fanout_checkpoint
  FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,bulls96_session_ingest_seeder,search_consumer_runtime,bulls96_read_api;

CREATE FUNCTION sessions.ingest_direct_turn_fanout_checkpoint(p jsonb) RETURNS boolean
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp
AS $direct_fanout_checkpoint$
DECLARE v_probe text;
BEGIN
  PERFORM sessions.ingest_require_role('bulls96_session_ingest');
  PERFORM sessions.ingest_exact_keys(p,ARRAY['generation','originSha256','probeSha256']);
  PERFORM sessions.ingest_require_generation(p->>'generation');
  PERFORM sessions.ingest_publication_origin_validate('s3',p->>'originSha256');
  v_probe:=sessions.ingest_digest(p->'probeSha256');
  IF EXISTS (SELECT 1 FROM sessions.ingest_direct_turn_fanout q
    WHERE q.origin_sha256=p->>'originSha256' AND q.queued_at<clock_timestamp()-interval '5 minutes')
  THEN RETURN false; END IF;
  INSERT INTO sessions.ingest_direct_turn_fanout_checkpoint (origin_sha256,generation,probe_sha256,completed_at)
  VALUES (p->>'originSha256',p->>'generation',v_probe,clock_timestamp())
  ON CONFLICT (origin_sha256) DO UPDATE SET generation=excluded.generation,
    probe_sha256=excluded.probe_sha256,completed_at=excluded.completed_at;
  RETURN true;
END
$direct_fanout_checkpoint$;
REVOKE ALL ON FUNCTION sessions.ingest_direct_turn_fanout_checkpoint(jsonb)
  FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,bulls96_session_ingest_seeder,search_consumer_runtime,bulls96_read_api;
GRANT EXECUTE ON FUNCTION sessions.ingest_direct_turn_fanout_checkpoint(jsonb) TO bulls96_session_ingest;

-- Keep measuring a managed object after the handoff row disappears, until
-- the origin-bound collector has verified deletion of its prior versions.
CREATE FUNCTION sessions.ingest_direct_turn_cleanup_age(p jsonb) RETURNS integer
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp
AS $direct_cleanup_age$
DECLARE v_origin_sha256 text:=p->>'originSha256'; v_oldest timestamptz;
BEGIN
  PERFORM sessions.ingest_require_role('bulls96_session_ingest');
  PERFORM sessions.ingest_exact_keys(p,ARRAY['generation','originSha256']);
  PERFORM sessions.ingest_require_generation(p->>'generation');
  PERFORM sessions.ingest_publication_origin_validate('s3',v_origin_sha256);
  SELECT min(pending.since) INTO v_oldest FROM (
    SELECT min(q.queued_at) AS since FROM sessions.ingest_direct_turn_fanout q WHERE q.origin_sha256=v_origin_sha256
    UNION ALL
    SELECT min(least(d.deleted_at,g.retired_at))
    FROM sessions.ingest_publication_generations g
    JOIN sessions.ingest_publication_generation_origins z USING(generation)
    LEFT JOIN sessions.upload_deletions d ON
      (d.org_id,d.workspace_id,d.user_id,d.origin_id,d.source,d.session_id)=
      (g.org_id,g.workspace_id,g.user_id,g.origin_id,g.source,g.session_id)
    WHERE g.origin_id='relayhistory:conversation_turns:v1'
      AND z.storage_provider='s3' AND z.storage_origin_sha256=v_origin_sha256
      AND (d.deleted_at IS NOT NULL OR g.state='retired')
      AND EXISTS (
        SELECT 1 FROM sessions.ingest_publication_objects o WHERE o.generation=g.generation AND o.cleanup_state<>'redacted'
      )
  ) pending;
  RETURN least(2147483647,greatest(0,floor(extract(epoch FROM clock_timestamp()-v_oldest))))::integer;
END
$direct_cleanup_age$;
REVOKE ALL ON FUNCTION sessions.ingest_direct_turn_cleanup_age(jsonb)
  FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,bulls96_session_ingest_seeder,search_consumer_runtime,bulls96_read_api;
GRANT EXECUTE ON FUNCTION sessions.ingest_direct_turn_cleanup_age(jsonb) TO bulls96_session_ingest;

CREATE FUNCTION sessions.ingest_direct_turn_capability(p jsonb) RETURNS boolean
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp
AS $direct_capability$
DECLARE v_org text; v_ws text; v_user text;
BEGIN
  PERFORM sessions.ingest_require_role('bulls96_session_ingest');
  PERFORM sessions.ingest_exact_keys(p,ARRAY['generation','originSha256','tenant']);
  PERFORM sessions.ingest_exact_keys(p->'tenant',ARRAY['orgId','workspaceId','userId']);
  PERFORM sessions.ingest_require_generation(p->>'generation');
  PERFORM sessions.ingest_publication_origin_validate('s3',p->>'originSha256');
  v_org:=sessions.ingest_identifier(p#>'{tenant,orgId}',false);
  v_ws:=sessions.ingest_identifier(p#>'{tenant,workspaceId}',false);
  v_user:=sessions.ingest_identifier(p#>'{tenant,userId}',false);
  PERFORM sessions.ingest_org_admission_hold_check(v_org,'admission');
  PERFORM sessions.operator_user_erase_control_gate(v_org,v_ws,v_user);
  RETURN to_regprocedure('sessions.session_neon_free_for(text,text)') IS NOT NULL
     AND EXISTS (SELECT 1 FROM sessions.ingest_frozen_source_completeness WHERE singleton)
     AND EXISTS (SELECT 1 FROM sessions.session_neon_census_seal WHERE singleton)
     AND EXISTS (SELECT 1 FROM sessions.ingest_direct_turn_fanout_checkpoint c
       WHERE c.origin_sha256=p->>'originSha256' AND c.generation=p->>'generation'
         AND c.completed_at>clock_timestamp()-interval '3 minutes');
END
$direct_capability$;
REVOKE ALL ON FUNCTION sessions.ingest_direct_turn_capability(jsonb)
  FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,bulls96_session_ingest_seeder,search_consumer_runtime,bulls96_read_api;
GRANT EXECUTE ON FUNCTION sessions.ingest_direct_turn_capability(jsonb) TO bulls96_session_ingest;

CREATE FUNCTION sessions.ingest_direct_turn_snapshot(p jsonb) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp
AS $direct_snapshot$
DECLARE v_org text; v_ws text; v_session text; v_result jsonb;
BEGIN
  PERFORM sessions.ingest_exact_keys(p,ARRAY['generation','tenant','sessionId','sessions']);
  PERFORM sessions.ingest_direct_turn_check_scope(p-'sessionId');
  v_org:=sessions.ingest_identifier(p#>'{tenant,orgId}',false);
  v_ws:=sessions.ingest_identifier(p#>'{tenant,workspaceId}',false);
  v_session:=sessions.ingest_identifier(p->'sessionId',false);
  IF EXISTS (SELECT 1 FROM sessions.ingest_session_pairs(p->'sessions') WHERE session_id IS DISTINCT FROM v_session)
  THEN RAISE EXCEPTION USING ERRCODE='40001', MESSAGE='direct turns: snapshot scope differs'; END IF;

  SELECT jsonb_build_object(
    'neonFree',sessions.session_analysis_neon_free(v_org,v_ws,v_session),
    'harnessCount',(SELECT count(*) FROM (SELECT DISTINCT h.harness FROM sessions.session_index h
      WHERE h.org_id=v_org AND h.workspace_id=v_ws
        AND (coalesce(h.canonical_session_id,h.session_id)=v_session OR h.session_id=v_session) LIMIT 5) h),
    'pointers',coalesce(jsonb_agg(to_jsonb(q) ORDER BY q.harness COLLATE "C",q.manifest_key COLLATE "C"),'[]'::jsonb)
  ) INTO v_result FROM (
    SELECT i.org_id,i.workspace_id,i.harness,coalesce(i.canonical_session_id,i.session_id) AS session_id,
      coalesce(i.canonical_machine_id,i.machine_id) AS machine_id,i.user_id,i.storage_provider,i.bucket,i.manifest_key,
      i.manifest_etag,encode(i.content_sha256,'hex') AS content_sha256,i.raw_format,i.revision::text,i.deleted_at
    FROM sessions.session_index i
    WHERE i.org_id=v_org AND i.workspace_id=v_ws AND i.deleted_at IS NULL
      AND (coalesce(i.canonical_session_id,i.session_id)=v_session OR i.session_id=v_session)
    LIMIT 257
  ) q;
  RETURN v_result;
END
$direct_snapshot$;
REVOKE ALL ON FUNCTION sessions.ingest_direct_turn_snapshot(jsonb)
  FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,bulls96_session_ingest_seeder,search_consumer_runtime,bulls96_read_api;
GRANT EXECUTE ON FUNCTION sessions.ingest_direct_turn_snapshot(jsonb) TO bulls96_session_ingest;

CREATE FUNCTION sessions.ingest_direct_turn_register_objects_origin(p jsonb, p_provider text, p_origin_sha256 text)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp
AS $direct_register$
DECLARE
  v_origin constant text := 'relayhistory:conversation_turns:v1';
  v_tenant jsonb;
  v_org text; v_ws text; v_user text; v_source text; v_session text;
  v_root text; v_bucket text; v_region text; v_digest text;
  v_ws_segment text; v_source_segment text; v_session_segment text; v_machine text;
  v_generation uuid; v_claim_token uuid; v_prefix text; v_session_suffix text; v_lease_until timestamptz;
  v_fence bigint; v_reset bigint;
  v_head sessions.ingest_publication_heads%ROWTYPE;
  v_generation_row sessions.ingest_publication_generations%ROWTYPE;
  v_candidate sessions.ingest_direct_turn_candidates%ROWTYPE;
  v_existing sessions.ingest_publication_objects%ROWTYPE;
  v_object jsonb; v_key text; v_sha text; v_kind text; v_bytes int; v_tail text;
  v_landed jsonb; v_pointer sessions.session_index%ROWTYPE; v_base_version bigint; v_base_etag text;
BEGIN
  PERFORM sessions.ingest_require_role('bulls96_session_ingest');
  PERFORM sessions.ingest_publication_origin_validate(p_provider,p_origin_sha256);
  PERFORM sessions.ingest_exact_keys(p,ARRAY[
    'generation','candidateGeneration','batchDigest','claimToken','tenant','source','sessionId','bucket','region','keyRoot',
    'baseHeadVersion','baseManifestEtag','objects','landed'
  ]);
  PERFORM sessions.ingest_require_generation(p->>'generation');
  v_tenant:=p->'tenant';
  PERFORM sessions.ingest_exact_keys(v_tenant,ARRAY['orgId','workspaceId','userId']);
  v_org:=sessions.ingest_identifier(v_tenant->'orgId',false);
  v_ws:=sessions.ingest_identifier(v_tenant->'workspaceId',false);
  v_user:=sessions.ingest_identifier(v_tenant->'userId',false);
  v_source:=sessions.ingest_identifier(p->'source',false);
  v_session:=sessions.ingest_identifier(p->'sessionId',false);
  v_root:=p->>'keyRoot'; v_bucket:=p->>'bucket'; v_region:=p->>'region';
  v_digest:=sessions.ingest_digest(p->'batchDigest');
  v_generation:=(p->>'candidateGeneration')::uuid;
  v_claim_token:=(p->>'claimToken')::uuid;
  v_landed:=nullif(p->'landed','null'::jsonb);
  v_base_version:=(p->>'baseHeadVersion')::bigint;
  v_base_etag:=p->>'baseManifestEtag';
  IF p_provider<>'s3' OR v_generation IS NULL OR v_claim_token IS NULL
     OR v_root IS NULL OR v_root!~'^[a-z0-9][a-z0-9-]{0,62}$'
     OR v_org!~'^[A-Za-z0-9_-][A-Za-z0-9._-]{0,127}$'
     OR v_bucket IS NULL OR v_bucket!~'^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$' OR position('..' IN v_bucket)>0
     OR v_region IS NULL OR v_region!~'^[a-z0-9-]{1,63}$'
     OR jsonb_typeof(p->'objects') IS DISTINCT FROM 'array'
     OR jsonb_array_length(p->'objects') NOT BETWEEN 1 AND 128 OR octet_length(p::text)>1048576
  THEN RAISE EXCEPTION USING ERRCODE='22023', MESSAGE='direct turns: invalid origin-bound intent'; END IF;

  v_ws_segment:=sessions.ingest_publication_component(v_ws);
  v_source_segment:=sessions.ingest_publication_component(v_source);
  v_session_segment:=sessions.ingest_publication_component(v_session);
  v_machine:='srv_'||left(encode(sha256(convert_to(v_ws||chr(31)||v_origin||chr(31)||v_user,'UTF8')),'hex'),32);
  v_prefix:=v_root||'/'||v_org||'/upload-generations/g='||v_generation;
  v_session_suffix:='/s='||v_session_segment||'/';

  PERFORM sessions.operator_user_erase_control_gate(v_org,v_ws,v_user);
  PERFORM sessions.ingest_lock_fences(v_org,v_ws,v_user);
  IF NOT pg_try_advisory_xact_lock(hashtextextended(v_org||chr(31)||v_ws||chr(31)||v_source||chr(31)||v_session,0))
    OR NOT pg_try_advisory_xact_lock(hashtextextended(
      concat_ws(chr(31),'96bulls:publication-pointer',v_org,v_ws,v_source_segment,v_session_segment,v_machine),0))
  THEN RAISE EXCEPTION USING ERRCODE='40001', MESSAGE='direct turns: publication scope busy'; END IF;

  IF NOT EXISTS (SELECT 1 FROM sessions.turn_writers
    WHERE (org_id,workspace_id,user_id,source,session_id)=(v_org,v_ws,v_user,v_source,v_session))
   OR EXISTS (SELECT 1 FROM sessions.turn_session_fences
    WHERE (org_id,workspace_id,source,session_id)=(v_org,v_ws,v_source,v_session))
   OR EXISTS (SELECT 1 FROM sessions.upload_deletions
    WHERE (org_id,workspace_id,user_id,origin_id,source,session_id)=(v_org,v_ws,v_user,v_origin,v_source,v_session))
   OR EXISTS (SELECT 1 FROM sessions.session_erasure_fences
    WHERE org_id=v_org AND workspace_id=v_ws
      AND (source,session_id) IN ((v_source,v_session),(v_source_segment,v_session_segment)))
  THEN RAISE EXCEPTION USING ERRCODE='40001', MESSAGE='direct turns: publication scope fenced or unregistered'; END IF;
  SELECT coalesce(max(epoch),0) INTO v_fence FROM sessions.ingest_fence_versions
    WHERE (org_id,workspace_id,user_id,origin_id,source,session_id)=(v_org,v_ws,v_user,v_origin,v_source,v_session);
  SELECT count(*) INTO v_reset FROM sessions.upload_resets
    WHERE (org_id,workspace_id,user_id)=(v_org,v_ws,v_user);

  SELECT * INTO v_head FROM sessions.ingest_publication_heads
    WHERE (org_id,workspace_id,user_id,origin_id,source,session_id)=(v_org,v_ws,v_user,v_origin,v_source,v_session)
    FOR UPDATE;
  SELECT * INTO v_candidate FROM sessions.ingest_direct_turn_candidates WHERE generation=v_generation FOR UPDATE;
  IF NOT FOUND THEN
    IF v_landed IS NOT NULL THEN
      RAISE EXCEPTION USING ERRCODE='40001', MESSAGE='direct turns: landed pointer requires prior object registration';
    END IF;
    IF v_head.row_version IS DISTINCT FROM v_base_version
      OR (v_head.state IS DISTINCT FROM 'live' AND v_base_etag IS NOT NULL)
      OR (v_head.state='live' AND (v_base_etag IS NULL OR NOT EXISTS (
        SELECT 1 FROM sessions.session_index i WHERE
          (i.org_id,i.workspace_id,i.user_id,i.harness,i.session_id,i.machine_id)=(v_org,v_ws,v_user,v_source_segment,v_session_segment,v_machine)
          AND (i.manifest_key,i.revision,i.manifest_etag)=(v_head.current_key,v_head.pointer_revision,v_base_etag)
          AND i.deleted_at IS NULL)))
    THEN RAISE EXCEPTION USING ERRCODE='40001', MESSAGE='direct turns: base pointer changed'; END IF;
    v_lease_until:=clock_timestamp()+interval '5 minutes';
    IF NOT sessions.ingest_operator_runtime_write_begin(jsonb_build_object(
      'orgId',v_org,'workspaceId',v_ws,'writerId',v_generation,
      'sessions',jsonb_build_array(jsonb_build_array(v_source,v_session)),
      'physicalSessions',jsonb_build_array(jsonb_build_array(v_source_segment,v_session_segment))
    )) THEN RAISE EXCEPTION USING ERRCODE='40001', MESSAGE='direct turns: operator write fence moved'; END IF;

    IF v_head.generation IS NULL THEN
      IF EXISTS (SELECT 1 FROM sessions.session_index
        WHERE (org_id,workspace_id,harness,session_id,machine_id)=(v_org,v_ws,v_source_segment,v_session_segment,v_machine))
      THEN RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='direct turns: existing unmanaged pointer needs reconciliation'; END IF;
      INSERT INTO sessions.ingest_publication_heads
        (org_id,workspace_id,user_id,origin_id,source,session_id,physical_workspace,physical_source,physical_session,
         machine_id,generation,fence_epoch,reset_epoch,pointer_revision,build_attempt_token,build_lease_until,state)
      VALUES (v_org,v_ws,v_user,v_origin,v_source,v_session,v_ws_segment,v_source_segment,v_session_segment,
         v_machine,v_generation,v_fence,v_reset,0,v_generation,v_lease_until,'building')
      RETURNING * INTO v_head;
    ELSIF v_head.state='live' THEN
      IF v_head.fence_epoch<>v_fence OR v_head.reset_epoch<>v_reset OR v_head.acquisition_epoch<>0
        OR v_head.build_lease_until>clock_timestamp()
        OR NOT sessions.ingest_publication_origin_check(v_head.generation,p_provider,p_origin_sha256)
      THEN RAISE EXCEPTION USING ERRCODE='40001', MESSAGE='direct turns: current publication is unavailable'; END IF;
      -- The live image stays readable. Reserve its successor so competing
      -- attempts cannot commit separately from the same publication base.
      UPDATE sessions.ingest_publication_heads SET build_attempt_token=v_generation,build_lease_until=v_lease_until
      WHERE (org_id,workspace_id,user_id,origin_id,source,session_id)=(v_org,v_ws,v_user,v_origin,v_source,v_session)
      RETURNING * INTO v_head;
    ELSIF v_head.state='retired' AND v_head.current_key IS NULL AND v_head.pointer_revision=0
      AND v_head.fence_epoch=v_fence AND v_head.reset_epoch=v_reset
      AND EXISTS (SELECT 1 FROM sessions.ingest_direct_turn_candidates WHERE generation=v_head.generation)
      AND sessions.ingest_publication_origin_check(v_head.generation,p_provider,p_origin_sha256) THEN
      -- The first candidate can expire before anything becomes readable.
      UPDATE sessions.ingest_publication_heads SET generation=v_generation,state='building',row_version=row_version+1,
        build_attempt_token=v_generation,build_lease_until=v_lease_until
      WHERE (org_id,workspace_id,user_id,origin_id,source,session_id)=(v_org,v_ws,v_user,v_origin,v_source,v_session)
      RETURNING * INTO v_head;
    ELSE
      RAISE EXCEPTION USING ERRCODE='40001', MESSAGE='direct turns: competing or retired publication head';
    END IF;

    INSERT INTO sessions.ingest_publication_generations
      (generation,prefix,org_id,workspace_id,user_id,origin_id,source,session_id,fence_epoch,reset_epoch,
       state,target_bucket,target_region,key_root)
    VALUES (v_generation,v_prefix,v_org,v_ws,v_user,v_origin,v_source,v_session,v_fence,v_reset,
      'building',v_bucket,v_region,v_root);
    INSERT INTO sessions.ingest_publication_generation_origins VALUES (v_generation,p_provider,p_origin_sha256);
    INSERT INTO sessions.ingest_direct_turn_candidates
      (generation,batch_digest,claim_token,base_generation,base_head_version,base_manifest_etag,lease_until)
    VALUES (v_generation,v_digest,v_claim_token,v_head.generation,v_head.row_version,v_base_etag,v_lease_until)
    RETURNING * INTO v_candidate;
  END IF;

  SELECT * INTO STRICT v_generation_row FROM sessions.ingest_publication_generations WHERE generation=v_generation FOR UPDATE;
  IF (v_generation_row.org_id,v_generation_row.workspace_id,v_generation_row.user_id,v_generation_row.origin_id,
      v_generation_row.source,v_generation_row.session_id,v_generation_row.target_bucket,v_generation_row.target_region,
      v_generation_row.key_root,v_generation_row.prefix,v_generation_row.fence_epoch,v_generation_row.reset_epoch)
    IS DISTINCT FROM (v_org,v_ws,v_user,v_origin,v_source,v_session,v_bucket,v_region,v_root,v_prefix,v_fence,v_reset)
    OR v_candidate.batch_digest<>v_digest OR v_candidate.claim_token<>v_claim_token OR v_generation_row.state<>'building'
    OR v_candidate.lease_until IS NULL OR v_candidate.lease_until<=clock_timestamp()
    OR v_head.generation IS DISTINCT FROM v_candidate.base_generation
    OR v_head.row_version IS DISTINCT FROM v_candidate.base_head_version
    OR v_head.build_attempt_token IS DISTINCT FROM v_generation
    OR v_candidate.base_manifest_etag IS DISTINCT FROM v_base_etag
    OR (v_head.state='live' AND NOT EXISTS (
      SELECT 1 FROM sessions.session_index i WHERE
        (i.org_id,i.workspace_id,i.user_id,i.harness,i.session_id,i.machine_id)=(v_org,v_ws,v_user,v_source_segment,v_session_segment,v_machine)
        AND (i.manifest_key,i.revision,i.manifest_etag)=(v_head.current_key,v_head.pointer_revision,v_base_etag)
        AND i.deleted_at IS NULL))
    OR NOT sessions.ingest_publication_origin_check(v_generation,p_provider,p_origin_sha256)
  THEN RAISE EXCEPTION USING ERRCODE='40001', MESSAGE='direct turns: candidate fenced or changed'; END IF;

  v_prefix:=v_prefix||'/v1/ws='||v_ws_segment||'/m='||v_machine||'/h='||v_source_segment||'/d=';
  FOR v_object IN SELECT value FROM jsonb_array_elements(p->'objects') LOOP
    PERFORM sessions.ingest_exact_keys(v_object,ARRAY['key','sha256','bytes','kind']);
    v_key:=v_object->>'key'; v_sha:=sessions.ingest_digest(v_object->'sha256');
    v_kind:=v_object->>'kind'; v_bytes:=sessions.ingest_bounded(v_object->'bytes',1,16777216);
    IF jsonb_typeof(v_object->'key') IS DISTINCT FROM 'string' OR octet_length(v_key)>2048
      OR NOT starts_with(v_key,v_prefix) OR substr(v_key,length(v_prefix)+1,10)!~'^[0-9]{4}/[0-9]{2}/[0-9]{2}$'
      OR NOT starts_with(substr(v_key,length(v_prefix)+11),v_session_suffix)
    THEN RAISE EXCEPTION USING ERRCODE='22023', MESSAGE='direct turns: object outside the candidate namespace'; END IF;
    v_tail:=substr(v_key,length(v_prefix)+10+length(v_session_suffix)+1);
    IF v_kind IS NULL OR NOT (
      (v_kind='raw' AND v_tail~'^raw/[0-9]{10}-[0-9]+-[a-f0-9]{8}[.]ndjson[.]zst$')
      OR (v_kind='manifest' AND v_tail='publications/'||v_generation||'/manifest.json')
    ) THEN RAISE EXCEPTION USING ERRCODE='22023', MESSAGE='direct turns: candidate object kind or key refused'; END IF;

    IF v_landed IS NULL AND v_candidate.pointer_row IS NULL THEN
      INSERT INTO sessions.ingest_publication_objects(object_key,generation,sha256,bytes,kind)
        VALUES (v_key,v_generation,v_sha,v_bytes,v_kind) ON CONFLICT DO NOTHING;
    END IF;
    SELECT * INTO v_existing FROM sessions.ingest_publication_objects WHERE object_key=v_key;
    IF NOT FOUND OR (v_existing.generation,v_existing.sha256,v_existing.bytes,v_existing.kind,v_existing.cleanup_state)
      IS DISTINCT FROM (v_generation,v_sha,v_bytes::bigint,v_kind,'live'::text)
    THEN RAISE EXCEPTION USING ERRCODE='40001', MESSAGE='direct turns: immutable object intent changed'; END IF;
  END LOOP;

  -- The trusted writer sends this after every exact PUT acknowledgment, before the S3 ledger commit.
  -- An ambiguous response can retry identical evidence, but cannot add objects or switch winners.
  IF v_landed IS NOT NULL THEN
    PERFORM sessions.ingest_exact_keys(v_landed,ARRAY[
      'org_id','workspace_id','harness','session_id','machine_id','user_id','created_at','last_activity_at','event_count',
      'storage_provider','bucket','manifest_key','content_sha256','raw_bytes','chunk_count','raw_format','format_version',
      'normalized_version','scrubbed','manifest_etag','revision','trace_id','deleted_at'
    ]);
    IF jsonb_array_length(p->'objects')<>1 OR v_kind<>'manifest'
      OR (v_landed->>'org_id',v_landed->>'workspace_id',v_landed->>'user_id',v_landed->>'harness',
          v_landed->>'session_id',v_landed->>'machine_id',v_landed->>'manifest_key',v_landed->>'storage_provider',
          v_landed->>'bucket',v_landed->>'raw_format',v_landed->>'format_version')
         IS DISTINCT FROM (v_org,v_ws,v_user,v_source_segment,v_session_segment,v_machine,v_key,'s3',v_bucket,'ndjson','1')
      OR v_landed->>'revision' IS DISTINCT FROM (v_head.pointer_revision::numeric+1)::text
      OR v_landed->>'scrubbed' IS DISTINCT FROM 'true'
      OR v_landed->>'deleted_at' IS NOT NULL OR v_landed->>'normalized_version' IS NOT NULL
      OR jsonb_typeof(v_landed->'manifest_etag') IS DISTINCT FROM 'string'
      OR octet_length(v_landed->>'manifest_etag') NOT BETWEEN 1 AND 4096
      OR left(v_landed->>'content_sha256',2) IS DISTINCT FROM chr(92)||'x'
      OR coalesce(substr(v_landed->>'content_sha256',3),'') !~ '^[0-9a-f]{64}$'
      OR octet_length(v_landed::text)>32768
    THEN RAISE EXCEPTION USING ERRCODE='22023', MESSAGE='direct turns: landed pointer differs from candidate'; END IF;
    v_pointer:=jsonb_populate_record(NULL::sessions.session_index,v_landed);
    IF v_pointer.created_at IS NULL OR v_pointer.last_activity_at IS NULL OR v_pointer.trace_id IS NULL
      OR v_pointer.raw_bytes IS NULL OR v_pointer.raw_bytes<=0 OR v_pointer.event_count IS NULL OR v_pointer.event_count<=0
      OR v_pointer.chunk_count IS NULL OR v_pointer.chunk_count<=0
      OR substr(v_key,length(v_prefix)+1,10)<>to_char(v_pointer.created_at AT TIME ZONE 'UTC','YYYY/MM/DD')
      OR v_pointer.chunk_count<>(
        SELECT count(*) FROM sessions.ingest_publication_objects
        WHERE generation=v_generation AND kind='raw' AND cleanup_state='live'
      )
    THEN RAISE EXCEPTION USING ERRCODE='22023', MESSAGE='direct turns: landed pointer is incomplete'; END IF;
    IF v_candidate.pointer_row IS NOT NULL AND v_candidate.pointer_row IS DISTINCT FROM v_landed
    THEN RAISE EXCEPTION USING ERRCODE='40001', MESSAGE='direct turns: landed pointer changed'; END IF;
    IF v_candidate.pointer_row IS NULL THEN
      UPDATE sessions.ingest_direct_turn_candidates SET pointer_row=v_landed WHERE generation=v_generation;
    END IF;
  END IF;
  IF v_candidate.lease_until<=clock_timestamp()
  THEN RAISE EXCEPTION USING ERRCODE='40001', MESSAGE='direct turns: candidate lease expired'; END IF;
  RETURN jsonb_build_object('registered',true,'leaseUntil',v_candidate.lease_until);
END
$direct_register$;

REVOKE ALL ON FUNCTION sessions.ingest_direct_turn_register_objects_origin(jsonb,text,text)
  FROM PUBLIC, anon, authenticated, service_role, bulls96_session_ingest, bulls96_session_ingest_seeder,
  search_consumer_runtime, bulls96_read_api;
GRANT EXECUTE ON FUNCTION sessions.ingest_direct_turn_register_objects_origin(jsonb,text,text) TO bulls96_session_ingest;

-- The ingest runtime supplies the token read from the exact committed S3 batch.
-- A landed pointer is immutable and remains invisible until this transaction
-- orders it against current fences, sharing choices, and the previous head.
CREATE FUNCTION sessions.ingest_direct_turn_publish_origin(p jsonb,p_provider text,p_origin_sha256 text) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp
AS $direct_publish$
DECLARE
  v_origin constant text := 'relayhistory:conversation_turns:v1';
  v_org text; v_ws text; v_user text; v_digest text; v_token uuid;
  v_session_list jsonb; v_sharing jsonb; v_policy jsonb;
  v_mode text; v_boundary bigint; v_fence bigint; v_resets bigint;
  v_head sessions.ingest_publication_heads%ROWTYPE;
  v_object sessions.ingest_publication_objects%ROWTYPE;
  v_row jsonb; v_pair jsonb; v_seen jsonb:='[]'; v_applied boolean; v_images integer:=0;
  v_scope record; v_candidate record;
BEGIN
  PERFORM sessions.ingest_require_role('bulls96_session_ingest');
  PERFORM sessions.ingest_publication_origin_validate(p_provider,p_origin_sha256);
  PERFORM sessions.ingest_exact_keys(p,ARRAY['generation','tenant','claimToken','batchDigest','sessions']);
  PERFORM sessions.ingest_require_generation(p->>'generation');
  PERFORM sessions.ingest_exact_keys(p->'tenant',ARRAY['orgId','workspaceId','userId']);
  v_org:=sessions.ingest_identifier(p#>'{tenant,orgId}',false);
  v_ws:=sessions.ingest_identifier(p#>'{tenant,workspaceId}',false);
  v_user:=sessions.ingest_identifier(p#>'{tenant,userId}',false);
  v_token:=(p->>'claimToken')::uuid;
  v_digest:=sessions.ingest_digest(p->'batchDigest');
  IF p_provider<>'s3' OR v_token IS NULL OR jsonb_typeof(p->'sessions') IS DISTINCT FROM 'array'
    OR jsonb_array_length(p->'sessions') NOT BETWEEN 1 AND 500
  THEN RAISE EXCEPTION USING ERRCODE='22023', MESSAGE='direct turns: invalid publication request'; END IF;

  PERFORM sessions.ingest_org_admission_hold_check(v_org,'publication');
  PERFORM sessions.operator_user_erase_control_gate(v_org,v_ws,v_user);
  PERFORM sessions.ingest_lock_fences(v_org,v_ws,v_user);
  FOR v_scope IN SELECT source,session_id FROM sessions.ingest_session_pairs(p->'sessions')
    ORDER BY source COLLATE "C",session_id COLLATE "C" LOOP
    IF NOT pg_try_advisory_xact_lock(hashtextextended(v_org||chr(31)||v_ws||chr(31)||v_scope.source||chr(31)||v_scope.session_id,0))
    THEN RAISE EXCEPTION USING ERRCODE='40001', MESSAGE='direct turns: logical fence busy'; END IF;
    IF NOT EXISTS (SELECT 1 FROM sessions.turn_writers
      WHERE (org_id,workspace_id,user_id,source,session_id)=(v_org,v_ws,v_user,v_scope.source,v_scope.session_id))
      OR EXISTS (SELECT 1 FROM sessions.turn_session_fences
      WHERE (org_id,workspace_id,source,session_id)=(v_org,v_ws,v_scope.source,v_scope.session_id))
      OR EXISTS (SELECT 1 FROM sessions.upload_deletions
      WHERE (org_id,workspace_id,user_id,origin_id,source,session_id)=(v_org,v_ws,v_user,v_origin,v_scope.source,v_scope.session_id))
      OR EXISTS (SELECT 1 FROM sessions.session_erasure_fences WHERE org_id=v_org AND workspace_id=v_ws
        AND (source,session_id) IN ((v_scope.source,v_scope.session_id),
          (sessions.ingest_publication_component(v_scope.source),sessions.ingest_publication_component(v_scope.session_id))))
    THEN RAISE EXCEPTION USING ERRCODE='40001', MESSAGE='direct turns: publication scope fenced or unregistered'; END IF;
  END LOOP;

  -- Serialize with upload_consent_apply_v1 and owner-written containment holds.
  -- The shared snapshot also locks each named session's first-activity row.
  IF NOT pg_try_advisory_xact_lock(hashtextextended(jsonb_build_array('upload_consent',v_org,v_ws,v_user)::text,0))
  THEN RAISE EXCEPTION USING ERRCODE='40001', MESSAGE='direct turns: sharing decision busy'; END IF;
  LOCK TABLE sessions.upload_consent_holds IN SHARE MODE NOWAIT;
  SELECT jsonb_agg(jsonb_build_object('source',source,'session_id',session_id))
    INTO v_session_list FROM sessions.ingest_session_pairs(p->'sessions');
  v_sharing:=sessions.upload_consent_snapshot_v1(v_org,v_ws,v_user,v_origin,v_session_list,
    floor(extract(epoch FROM clock_timestamp())*1000)::bigint);
  v_policy:=v_sharing->'policy';
  v_mode:=v_policy->>'mode';
  v_boundary:=(v_policy->>'new_session_boundary_ms')::bigint;
  -- Conversation turns never claim first activity. Use only the stored
  -- activity, matching the named-session decision in upload-consent.ts.
  IF v_sharing->>'held' IS DISTINCT FROM 'false' OR v_sharing->>'origin_confirmed' IS DISTINCT FROM 'true'
    OR v_mode IS NULL OR EXISTS (
      SELECT 1 FROM jsonb_array_elements(v_sharing->'sessions') s
      WHERE CASE s->>'decision' WHEN 'deny' THEN true WHEN 'allow' THEN false
        ELSE NOT coalesce(v_mode='all' OR (v_mode='new'
          AND (s->>'first_seen_ms')::bigint>=v_boundary AND (s->>'first_activity_ms')::bigint>=v_boundary),false)
        END
    )
  THEN RAISE EXCEPTION USING ERRCODE='42501', MESSAGE='direct turns: upload consent required'; END IF;

  SELECT count(*) INTO v_resets FROM sessions.upload_resets WHERE (org_id,workspace_id,user_id)=(v_org,v_ws,v_user);
  FOR v_candidate IN
    SELECT g.*,c.base_generation,c.base_head_version,c.base_manifest_etag,c.pointer_row,c.lease_until,c.staged
    FROM sessions.ingest_direct_turn_candidates c JOIN sessions.ingest_publication_generations g USING(generation)
    WHERE c.claim_token=v_token AND c.batch_digest=v_digest
      AND (g.org_id,g.workspace_id,g.user_id,g.origin_id)=(v_org,v_ws,v_user,v_origin)
    ORDER BY g.source COLLATE "C",g.session_id COLLATE "C",g.generation
  LOOP
    v_row:=v_candidate.pointer_row;
    v_pair:=jsonb_build_array(jsonb_build_array(v_candidate.source,v_candidate.session_id));
    SELECT coalesce(max(epoch),0) INTO v_fence FROM sessions.ingest_fence_versions
      WHERE (org_id,workspace_id,user_id,origin_id,source,session_id)=(v_org,v_ws,v_user,v_origin,v_candidate.source,v_candidate.session_id);
    IF NOT ((p->'sessions') @> v_pair) OR v_seen @> v_pair OR NOT v_candidate.staged
      OR v_row IS NULL OR v_candidate.reset_epoch<>v_resets OR v_candidate.fence_epoch<>v_fence
      OR NOT sessions.ingest_publication_origin_check(v_candidate.generation,p_provider,p_origin_sha256)
    THEN RAISE EXCEPTION USING ERRCODE='40001', MESSAGE='direct turns: landed candidate fenced or unavailable'; END IF;
    v_seen:=v_seen||v_pair;
    IF NOT pg_try_advisory_xact_lock(hashtextextended(concat_ws(chr(31),'96bulls:directory-events',
        v_org,v_ws,v_row->>'harness',v_candidate.session_id),0))
      OR NOT pg_try_advisory_xact_lock(hashtextextended(concat_ws(chr(31),'96bulls:publication-pointer',
        v_org,v_ws,v_row->>'harness',v_row->>'session_id',v_row->>'machine_id'),0))
    THEN RAISE EXCEPTION USING ERRCODE='40001', MESSAGE='direct turns: publication scope busy'; END IF;
    SELECT * INTO STRICT v_head FROM sessions.ingest_publication_heads WHERE
      (org_id,workspace_id,user_id,origin_id,source,session_id)=(v_org,v_ws,v_user,v_origin,v_candidate.source,v_candidate.session_id)
      FOR UPDATE NOWAIT;
    PERFORM sessions.ingest_acquisition_publish_check(v_org,v_ws,jsonb_build_array(jsonb_build_object(
      'source',v_candidate.source,'sessionId',v_candidate.session_id,'acquisitionEpoch',0
    )));
    IF v_candidate.state='live' AND v_head.state='live' AND v_head.generation=v_candidate.generation THEN
      -- A lost SQL response may repeat only the same published pointer.
      IF NOT EXISTS (SELECT 1 FROM sessions.session_index i
        WHERE (i.org_id,i.workspace_id,i.user_id,i.harness,i.session_id,i.machine_id)=
          (v_org,v_ws,v_user,v_row->>'harness',v_row->>'session_id',v_row->>'machine_id')
          AND (i.manifest_key,i.manifest_etag,i.revision::text)=
            (v_row->>'manifest_key',v_row->>'manifest_etag',v_row->>'revision')
          AND encode(i.content_sha256,'hex')=substr(v_row->>'content_sha256',3) AND i.deleted_at IS NULL)
      THEN RAISE EXCEPTION USING ERRCODE='40001', MESSAGE='direct turns: published pointer differs'; END IF;
    ELSE
      -- A sealed candidate needs no more PUTs. It can finish after its write
      -- lease expires if this transaction wins the USER lock before GC retires it.
      IF v_candidate.state<>'building' OR v_candidate.lease_until IS NULL
        OR v_row->>'revision' IS DISTINCT FROM (v_head.pointer_revision::numeric+1)::text
        OR v_head.build_attempt_token IS DISTINCT FROM v_candidate.generation
        OR v_head.state IS DISTINCT FROM (CASE WHEN v_candidate.base_generation=v_candidate.generation THEN 'building' ELSE 'live' END)
        OR (v_head.generation,v_head.row_version,v_head.fence_epoch,v_head.reset_epoch,v_head.acquisition_epoch)
          IS DISTINCT FROM (v_candidate.base_generation,v_candidate.base_head_version,v_fence,v_resets,0::bigint)
      THEN RAISE EXCEPTION USING ERRCODE='40001', MESSAGE='direct turns: publication compare-and-swap lost'; END IF;
      SELECT * INTO STRICT v_object FROM sessions.ingest_publication_objects WHERE object_key=v_row->>'manifest_key';
      IF (v_object.generation,v_object.kind,v_object.cleanup_state) IS DISTINCT FROM (v_candidate.generation,'manifest','live')
      THEN RAISE EXCEPTION USING ERRCODE='40001', MESSAGE='direct turns: registered manifest unavailable'; END IF;
      IF v_candidate.base_generation<>v_candidate.generation THEN
        IF NOT EXISTS (SELECT 1 FROM sessions.session_index i WHERE
          (i.org_id,i.workspace_id,i.user_id,i.harness,i.session_id,i.machine_id)=
            (v_org,v_ws,v_user,v_head.physical_source,v_head.physical_session,v_head.machine_id)
          AND (i.manifest_key,i.revision,i.manifest_etag)=(v_head.current_key,v_head.pointer_revision,v_candidate.base_manifest_etag)
          AND i.deleted_at IS NULL)
        THEN RAISE EXCEPTION USING ERRCODE='40001', MESSAGE='direct turns: indexed base pointer changed'; END IF;
        UPDATE sessions.ingest_publication_generations SET state='retired',retired_at=clock_timestamp()
          WHERE generation=v_candidate.base_generation AND state='live';
        IF NOT FOUND THEN RAISE EXCEPTION USING ERRCODE='40001', MESSAGE='direct turns: base generation changed'; END IF;
      END IF;
      UPDATE sessions.ingest_publication_generations SET state='live' WHERE generation=v_candidate.generation AND state='building';
      IF NOT FOUND THEN RAISE EXCEPTION USING ERRCODE='40001', MESSAGE='direct turns: candidate generation changed'; END IF;
      UPDATE sessions.ingest_publication_heads SET generation=v_candidate.generation,state='live',
        current_key=v_row->>'manifest_key',current_raw_sha256=substr(v_row->>'content_sha256',3),
        pointer_revision=(v_row->>'revision')::bigint,row_version=row_version+1,
        base_pointer=NULL,build_attempt_token=NULL,build_lease_until=NULL
        WHERE (org_id,workspace_id,user_id,origin_id,source,session_id)=(v_org,v_ws,v_user,v_origin,v_candidate.source,v_candidate.session_id);
      SELECT applied INTO v_applied FROM sessions.upsert_session_index(jsonb_build_array(v_row));
      IF v_applied IS NOT TRUE THEN RAISE EXCEPTION USING ERRCODE='40001', MESSAGE='direct turns: pointer write refused'; END IF;
      UPDATE sessions.session_index SET canonical_session_id=v_candidate.session_id,canonical_machine_id=v_head.machine_id
        WHERE (org_id,workspace_id,harness,session_id,machine_id,manifest_key,revision)=
          (v_org,v_ws,v_head.physical_source,v_head.physical_session,v_head.machine_id,v_row->>'manifest_key',(v_row->>'revision')::bigint);
      IF NOT FOUND THEN RAISE EXCEPTION USING ERRCODE='40001', MESSAGE='direct turns: canonical pointer missing'; END IF;
      PERFORM sessions.ingest_operator_runtime_write_finish(v_org,v_ws,v_candidate.generation);
    END IF;
    v_images:=v_images+1;
  END LOOP;
  RETURN jsonb_build_object('published',v_images>0,'images',v_images);
END
$direct_publish$;
REVOKE ALL ON FUNCTION sessions.ingest_direct_turn_publish_origin(jsonb,text,text)
  FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,bulls96_session_ingest_seeder,search_consumer_runtime,bulls96_read_api;
GRANT EXECUTE ON FUNCTION sessions.ingest_direct_turn_publish_origin(jsonb,text,text) TO bulls96_session_ingest;

-- Compose with the 174330 origin-aware collector and keep its lease and origin checks.
CREATE OR REPLACE FUNCTION sessions.ingest_publication_gc_claim_origin(p jsonb,p_provider text,p_origin_sha256 text) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $gc_claim$
DECLARE r record;h sessions.ingest_publication_heads%ROWTYPE;o sessions.ingest_publication_objects%ROWTYPE;
 v_limit int;v_token uuid;v_tickets jsonb:='[]';v_count int:=0;
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 PERFORM sessions.ingest_publication_origin_validate(p_provider,p_origin_sha256);
 PERFORM sessions.ingest_exact_keys(p,ARRAY['generation','bucket','region','keyRoot','limit']);
 PERFORM sessions.ingest_require_generation(p->>'generation');
 v_limit:=sessions.ingest_bounded(p->'limit',1,100);
 -- Retire independently owned direct candidates whose write lease expired.
 -- The writer claims its user lock before touching candidate metadata.
 FOR r IN SELECT g.generation,g.org_id,g.workspace_id,g.user_id,g.origin_id,g.source,g.session_id
  FROM sessions.ingest_direct_turn_candidates c
  JOIN sessions.ingest_publication_generations g USING(generation)
  JOIN sessions.ingest_publication_generation_origins z USING(generation)
  WHERE g.state='building' AND c.lease_until<=clock_timestamp()
    AND g.target_bucket=p->>'bucket' AND g.target_region=p->>'region' AND g.key_root=p->>'keyRoot'
    AND z.storage_provider=p_provider AND z.storage_origin_sha256=p_origin_sha256
  ORDER BY c.lease_until,g.generation LIMIT v_limit LOOP
  PERFORM sessions.ingest_lock_fences(r.org_id,r.workspace_id,r.user_id);
  UPDATE sessions.ingest_publication_generations SET state='retired',retired_at=clock_timestamp()
   WHERE generation=r.generation AND state='building'
     AND EXISTS (SELECT 1 FROM sessions.ingest_direct_turn_candidates c
       WHERE c.generation=r.generation AND c.lease_until<=clock_timestamp())
     AND NOT EXISTS (SELECT 1 FROM sessions.ingest_publication_heads WHERE generation=r.generation AND state='live');
  IF FOUND THEN
   UPDATE sessions.ingest_publication_heads SET state='retired',row_version=row_version+1,
     build_attempt_token=NULL,build_lease_until=NULL
    WHERE generation=r.generation AND state='building' AND current_key IS NULL;
   UPDATE sessions.ingest_publication_heads SET build_attempt_token=NULL,build_lease_until=NULL
    WHERE (org_id,workspace_id,user_id,origin_id,source,session_id)=
      (r.org_id,r.workspace_id,r.user_id,r.origin_id,r.source,r.session_id)
      AND build_attempt_token=r.generation AND state='live';
  END IF;
  UPDATE sessions.ingest_direct_turn_candidates SET lease_until=NULL
   WHERE generation=r.generation AND lease_until<=clock_timestamp()
     AND EXISTS (SELECT 1 FROM sessions.ingest_publication_generations WHERE generation=r.generation AND state='retired');
 END LOOP;
 -- Bounded abandoned-builder maintenance. USER -> HEAD, same as admission.
 FOR r IN SELECT q.* FROM sessions.ingest_publication_heads q
  JOIN sessions.ingest_publication_generations g ON g.generation=q.generation
  WHERE q.state='building' AND q.current_key IS NULL AND g.state='building'
   AND (q.build_lease_until IS NULL OR q.build_lease_until<=clock_timestamp())
   AND g.target_bucket=p->>'bucket' AND g.target_region=p->>'region' AND g.key_root=p->>'keyRoot'
   AND EXISTS(SELECT 1 FROM sessions.ingest_publication_generation_origins z WHERE z.generation=g.generation AND z.storage_provider=p_provider AND z.storage_origin_sha256=p_origin_sha256)
  ORDER BY g.created_at,g.generation LIMIT v_limit LOOP
  PERFORM sessions.ingest_lock_fences(r.org_id,r.workspace_id,r.user_id);
  SELECT*INTO h FROM sessions.ingest_publication_heads q WHERE q.org_id=r.org_id AND q.workspace_id=r.workspace_id
   AND q.user_id=r.user_id AND q.origin_id=r.origin_id AND q.source=r.source AND q.session_id=r.session_id FOR UPDATE SKIP LOCKED;
  IF NOT FOUND OR h.generation<>r.generation OR h.state<>'building' OR h.current_key IS NOT NULL
   OR h.build_lease_until>clock_timestamp() OR NOT EXISTS(SELECT 1 FROM sessions.ingest_publication_generations g JOIN sessions.ingest_publication_generation_origins z USING(generation) WHERE g.generation=h.generation AND g.state='building' AND g.target_bucket=p->>'bucket' AND g.target_region=p->>'region' AND g.key_root=p->>'keyRoot' AND z.storage_provider=p_provider AND z.storage_origin_sha256=p_origin_sha256) THEN CONTINUE;END IF;
  UPDATE sessions.ingest_publication_generations SET state='retired',retired_at=coalesce(retired_at,clock_timestamp())
   WHERE generation=h.generation AND state='building';
  UPDATE sessions.ingest_publication_heads SET row_version=row_version+1,build_attempt_token=NULL,build_lease_until=NULL
   WHERE org_id=h.org_id AND workspace_id=h.workspace_id AND user_id=h.user_id AND origin_id=h.origin_id
    AND source=h.source AND session_id=h.session_id;
 END LOOP;
 FOR r IN SELECT q.object_key,g.org_id,g.workspace_id,g.user_id FROM sessions.ingest_publication_objects q
  JOIN sessions.ingest_publication_generations g ON g.generation=q.generation
  WHERE g.state='retired' AND q.cleanup_state<>'redacted' AND (q.lease_until IS NULL OR q.lease_until<=clock_timestamp())
   AND g.target_bucket=p->>'bucket' AND g.target_region=p->>'region' AND g.key_root=p->>'keyRoot'
   AND EXISTS(SELECT 1 FROM sessions.ingest_publication_generation_origins z WHERE z.generation=g.generation AND z.storage_provider=p_provider AND z.storage_origin_sha256=p_origin_sha256)
  ORDER BY g.retired_at,q.object_key COLLATE"C" LIMIT v_limit LOOP
  PERFORM sessions.ingest_lock_fences(r.org_id,r.workspace_id,r.user_id);
  SELECT*INTO o FROM sessions.ingest_publication_objects WHERE object_key=r.object_key FOR UPDATE SKIP LOCKED;
  IF NOT FOUND OR o.cleanup_state='redacted' OR o.lease_until>clock_timestamp()
   OR NOT EXISTS(SELECT 1 FROM sessions.ingest_publication_generations g WHERE g.generation=o.generation AND g.state='retired'
    AND g.target_bucket=p->>'bucket' AND g.target_region=p->>'region' AND g.key_root=p->>'keyRoot'
   AND EXISTS(SELECT 1 FROM sessions.ingest_publication_generation_origins z WHERE z.generation=g.generation AND z.storage_provider=p_provider AND z.storage_origin_sha256=p_origin_sha256))
   OR EXISTS(SELECT 1 FROM sessions.ingest_publication_heads WHERE generation=o.generation AND state='live') THEN CONTINUE;END IF;
  v_token:=gen_random_uuid();
  UPDATE sessions.ingest_publication_objects SET cleanup_state='retired',row_version=row_version+1,lease_token=v_token,
   lease_until=clock_timestamp()+interval'5 minutes',gc_schema_generation=p->>'generation' WHERE object_key=o.object_key RETURNING*INTO o;
  v_tickets:=v_tickets||jsonb_build_array(jsonb_build_object('key',o.object_key,'sha256',o.sha256,'bytes',o.bytes,'kind',o.kind,
   'uploadGeneration',o.generation,'leaseToken',o.lease_token,'rowVersion',o.row_version::text,'schemaGeneration',o.gc_schema_generation,
   'bucket',p->>'bucket','region',p->>'region','keyRoot',p->>'keyRoot','provider',p_provider,'originSha256',p_origin_sha256));
  v_count:=v_count+1;
 END LOOP;
 RETURN jsonb_build_object('tickets',v_tickets);
END $gc_claim$;
CREATE OR REPLACE FUNCTION sessions.ingest_publication_gc_finish_origin(p jsonb,p_provider text,p_origin_sha256 text) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $gc_finish$
DECLARE o sessions.ingest_publication_objects%ROWTYPE;g sessions.ingest_publication_generations%ROWTYPE;v_version text;
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 PERFORM sessions.ingest_publication_origin_validate(p_provider,p_origin_sha256);
 PERFORM sessions.ingest_exact_keys(p,ARRAY['generation','key','leaseToken','rowVersion','barrierVersionId','bucket','region','keyRoot']);
 PERFORM sessions.ingest_require_generation(p->>'generation');
 v_version:=p->>'barrierVersionId';
 IF jsonb_typeof(p->'barrierVersionId') IS DISTINCT FROM'string' OR octet_length(v_version) NOT BETWEEN 1 AND 1024 OR v_version='null'
 THEN RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='publication: invalid barrier version';END IF;
 SELECT gg.* INTO g FROM sessions.ingest_publication_generations gg JOIN sessions.ingest_publication_objects q ON q.generation=gg.generation WHERE q.object_key=p->>'key';
 IF NOT FOUND THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: GC object absent';END IF;
 PERFORM sessions.ingest_lock_fences(g.org_id,g.workspace_id,g.user_id);
 SELECT*INTO STRICT o FROM sessions.ingest_publication_objects WHERE object_key=p->>'key' FOR UPDATE;
 IF g.target_bucket IS DISTINCT FROM p->>'bucket' OR g.target_region IS DISTINCT FROM p->>'region' OR g.key_root IS DISTINCT FROM p->>'keyRoot'
  OR NOT EXISTS(SELECT 1 FROM sessions.ingest_publication_generation_origins z WHERE z.generation=g.generation AND z.storage_provider=p_provider AND z.storage_origin_sha256=p_origin_sha256)
 THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: GC physical origin differs';END IF;

 IF o.generation IS DISTINCT FROM g.generation THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: GC generation changed';END IF;
 IF o.lease_token IS DISTINCT FROM(p->>'leaseToken')::uuid OR o.row_version IS DISTINCT FROM(p->>'rowVersion')::bigint
  OR o.gc_schema_generation IS DISTINCT FROM p->>'generation'
 THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: GC lease changed';END IF;
 IF o.cleanup_state='redacted' AND o.barrier_version_id=v_version THEN RETURN jsonb_build_object('finished',true);END IF;
 IF o.cleanup_state<>'retired' OR o.lease_until<=clock_timestamp() OR o.lease_until IS NULL
  OR NOT EXISTS(SELECT 1 FROM sessions.ingest_publication_generations WHERE generation=o.generation AND state='retired')
  OR EXISTS(SELECT 1 FROM sessions.ingest_publication_heads WHERE generation=o.generation AND state='live')
 THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: GC authority changed';END IF;
 UPDATE sessions.ingest_publication_objects SET cleanup_state='redacted',barrier_version_id=v_version WHERE object_key=o.object_key;
 IF EXISTS (SELECT 1 FROM sessions.ingest_direct_turn_candidates WHERE generation=o.generation)
  AND NOT EXISTS (SELECT 1 FROM sessions.ingest_publication_objects WHERE generation=o.generation AND cleanup_state<>'redacted')
 THEN PERFORM sessions.ingest_operator_runtime_write_finish(g.org_id,g.workspace_id,g.generation);END IF;
 IF o.lease_until<=clock_timestamp() THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: GC lease expired';END IF;
 RETURN jsonb_build_object('finished',true);
END $gc_finish$;
