-- Generated rollback: restores the exact 174329 GC bodies, so Azure publication GC is refused again (fail-closed).
-- Safe with retained data: no table, row or object changes. An Azure ticket leased before this rollback cannot
-- finish (55000); its lease expires and its object stays retired and unredacted until 174330 is reapplied.
BEGIN;
DO $rollback_guard$ DECLARE v_sha text; BEGIN
 IF to_regclass('sessions.__96bulls_migrations') IS NULL THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='publication Azure GC: migration ledger required';END IF;
 IF EXISTS(SELECT 1 FROM sessions.__96bulls_migrations WHERE name LIKE 'upstream:%' AND name COLLATE "C">'upstream:20261205174330_publication_azure_gc.sql') THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='publication Azure GC: later migration applied';END IF;
 SELECT sha256 INTO v_sha FROM sessions.__96bulls_migrations WHERE name='upstream:20261205174330_publication_azure_gc.sql';
 IF v_sha IS DISTINCT FROM 'aadc294897b34ce05645516c517f7a81a2abfe132cfd3639d9dc88a190f3403e' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='publication Azure GC: own checksum required';END IF;
END $rollback_guard$;
CREATE OR REPLACE FUNCTION sessions.ingest_publication_gc_claim_origin(p jsonb,p_provider text,p_origin_sha256 text) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $gc_claim$
DECLARE r record;h sessions.ingest_publication_heads%ROWTYPE;o sessions.ingest_publication_objects%ROWTYPE;
 v_limit int;v_token uuid;v_tickets jsonb:='[]';v_count int:=0;
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 PERFORM sessions.ingest_publication_origin_validate(p_provider,p_origin_sha256);
 IF p_provider='azure' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='publication: Azure GC is not qualified';END IF;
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
 IF p_provider='azure' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='publication: Azure GC is not qualified';END IF;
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
DELETE FROM sessions.__96bulls_migrations WHERE name='upstream:20261205174330_publication_azure_gc.sql';
COMMIT;
