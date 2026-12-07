-- Generated rollback. Retained candidates keep their cleanup authority until they have been drained.
BEGIN;
SET LOCAL lock_timeout='5s';
DO $rollback_isolation$ BEGIN
 IF current_setting('transaction_isolation') IS DISTINCT FROM 'read committed'
 THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='direct turns: rollback requires read committed';END IF;
END $rollback_isolation$;
SELECT pg_advisory_xact_lock(961996,1);
DO $rollback_guard$ DECLARE v_sha text; BEGIN
 IF to_regclass('sessions.__96bulls_migrations') IS NULL THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='direct turns: migration ledger required';END IF;
 LOCK TABLE sessions.__96bulls_migrations IN SHARE ROW EXCLUSIVE MODE;
 IF EXISTS(SELECT 1 FROM sessions.__96bulls_migrations WHERE name LIKE 'upstream:%' AND name COLLATE "C">'upstream:20261207054021_direct_turns_origin_candidates.sql') THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='direct turns: later migration applied';END IF;
 SELECT sha256 INTO v_sha FROM sessions.__96bulls_migrations WHERE name='upstream:20261207054021_direct_turns_origin_candidates.sql' FOR UPDATE;
 IF v_sha IS DISTINCT FROM '1e23f3e2f94111fd413eeee41d0aa60f0f6521ca6fb60a51c8ace74a2246b5e7' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='direct turns: own checksum required';END IF;
 LOCK TABLE sessions.ingest_direct_turn_candidates IN ACCESS EXCLUSIVE MODE;
 IF EXISTS(SELECT 1 FROM sessions.ingest_direct_turn_candidates) THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='direct turns: candidate cleanup authority must be preserved';END IF;
 LOCK TABLE sessions.ingest_direct_turn_fanout,sessions.turn_writers IN ACCESS EXCLUSIVE MODE;
 IF EXISTS(SELECT 1 FROM sessions.ingest_direct_turn_fanout) OR EXISTS(SELECT 1 FROM sessions.turn_writers WHERE direct_s3_origin_sha256 IS NOT NULL) THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='direct turns: fence handoff authority must be preserved';END IF;
END $rollback_guard$;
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
 IF o.lease_until<=clock_timestamp() THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: GC lease expired';END IF;
 RETURN jsonb_build_object('finished',true);
END $gc_finish$;
DROP FUNCTION sessions.ingest_direct_turn_publish_origin(jsonb,text,text);
DROP FUNCTION sessions.ingest_direct_turn_register_objects_origin(jsonb,text,text);
DROP FUNCTION sessions.ingest_direct_turn_base_origin(jsonb,text,text);
DROP FUNCTION sessions.ingest_direct_turn_snapshot(jsonb);
CREATE OR REPLACE FUNCTION sessions.session_analysis_neon_free(p_org_id text, p_workspace_id text, p_session_id text)
RETURNS boolean LANGUAGE plpgsql STABLE SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp AS $neon_free$
BEGIN
  PERFORM sessions.session_analysis_require_caller(ARRAY['service_role', '<runtime>', 'bulls96_analysis_admit', 'bulls96_read_api']);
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
DROP FUNCTION sessions.ingest_direct_turn_stage_state(jsonb);
DROP FUNCTION sessions.ingest_direct_turn_check_scope(jsonb);
DROP FUNCTION sessions.ingest_direct_turn_capability(jsonb);
DROP TRIGGER ingest_direct_turn_fanout_capture ON sessions.upload_deletions;
DROP FUNCTION sessions.ingest_direct_turn_arm_scope(jsonb);
DROP FUNCTION sessions.ingest_direct_turn_fanout_claim(jsonb);
DROP FUNCTION sessions.ingest_direct_turn_fanout_finish(jsonb);
DROP FUNCTION sessions.ingest_direct_turn_fanout_capture();
DROP FUNCTION sessions.ingest_direct_turn_fanout_checkpoint(jsonb);
DROP FUNCTION sessions.ingest_direct_turn_handoff_age(jsonb);
DROP TABLE sessions.ingest_direct_turn_fanout_checkpoint,sessions.ingest_direct_turn_fanout;
ALTER TABLE sessions.turn_writers DROP COLUMN direct_s3_origin_sha256;
DROP TABLE sessions.ingest_direct_turn_candidates;
DELETE FROM sessions.__96bulls_migrations WHERE name='upstream:20261207054021_direct_turns_origin_candidates.sql';
COMMIT;
