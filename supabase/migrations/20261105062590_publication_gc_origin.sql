BEGIN;
-- Physical origin is a birth property, never inferred from an image or a
-- bucket/region/root tuple. Existing upload generations remain unqualified.
-- Only the new trusted-writer claim entry point records an origin, in the same
-- transaction as a newly inserted generation, before any object registration.
CREATE TABLE sessions.ingest_publication_generation_origins (
 generation uuid PRIMARY KEY REFERENCES sessions.ingest_publication_generations ON DELETE RESTRICT,
 storage_provider text NOT NULL CHECK(storage_provider IN('s3','gcs','azure')),
 storage_origin_sha256 text NOT NULL CHECK(storage_origin_sha256~'^[a-f0-9]{64}$')
);
ALTER TABLE sessions.ingest_publication_generation_origins ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON sessions.ingest_publication_generation_origins FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,bulls96_session_ingest_seeder,search_consumer_runtime;
CREATE FUNCTION sessions.ingest_publication_origin_immutable() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $immutable$
BEGIN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='publication: generation origin is immutable';END $immutable$;
CREATE TRIGGER ingest_publication_origin_immutable BEFORE UPDATE OR DELETE ON sessions.ingest_publication_generation_origins
 FOR EACH ROW EXECUTE FUNCTION sessions.ingest_publication_origin_immutable();
CREATE FUNCTION sessions.ingest_publication_origin_validate(p_provider text,p_origin_sha256 text) RETURNS void
LANGUAGE plpgsql IMMUTABLE SET search_path=pg_catalog,pg_temp AS $validate$
BEGIN
 IF p_provider IS NULL OR p_provider NOT IN('s3','gcs','azure') OR p_origin_sha256 IS NULL OR p_origin_sha256!~'^[a-f0-9]{64}$'
 THEN RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='publication: invalid configured physical origin';END IF;
END $validate$;
CREATE FUNCTION sessions.ingest_publication_origin_check(p_generation uuid,p_provider text,p_origin_sha256 text) RETURNS boolean
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $origin$
DECLARE o sessions.ingest_publication_generation_origins%ROWTYPE;
BEGIN
 PERFORM sessions.ingest_publication_origin_validate(p_provider,p_origin_sha256);
 SELECT*INTO o FROM sessions.ingest_publication_generation_origins WHERE generation=p_generation;
 -- Unknown/legacy generation may continue ingestion but can never be qualified here.
 IF NOT FOUND THEN RETURN false;END IF;
 IF o.storage_provider IS DISTINCT FROM p_provider OR o.storage_origin_sha256 IS DISTINCT FROM p_origin_sha256
 THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: configured generation origin differs';END IF;
 RETURN true;
END $origin$;
CREATE FUNCTION sessions.ingest_publication_origin_attempt(p jsonb,p_provider text,p_origin_sha256 text,p_unbound boolean) RETURNS void
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $attempt$
DECLARE a sessions.ingest_publication_attempts%ROWTYPE;h jsonb;
BEGIN
 a:=sessions.ingest_publication_locked((p->>'attemptToken')::uuid,(p->>'leaseToken')::uuid,p->>'generation');
 FOR h IN SELECT value FROM jsonb_array_elements(a.head_snapshots) LOOP
  IF p_unbound THEN
   IF EXISTS(SELECT 1 FROM sessions.ingest_publication_generation_origins WHERE generation=(h->>'generation')::uuid)
   THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='publication: origin-bound work needs configured origin RPC';END IF;
  ELSE PERFORM sessions.ingest_publication_origin_check((h->>'generation')::uuid,p_provider,p_origin_sha256);END IF;
 END LOOP;
END $attempt$;

-- Legacy claim: preserve ingestion without granting a birth origin.
CREATE OR REPLACE FUNCTION sessions.ingest_publication_claim(p jsonb) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $claim$
DECLARE s sessions.ingest_stage_intents%ROWTYPE;a sessions.ingest_claim_attempts%ROWTYPE;o sessions.ingest_buffer_outbox%ROWTYPE;
 f sessions.ingest_publication_frontiers%ROWTYPE;h sessions.ingest_publication_heads%ROWTYPE;g record;r record;
 v_org text;v_ws text;v_user text;v_keyroot text;v_snapshot jsonb;v_accepted jsonb;v_seats jsonb;v_heads jsonb:='[]';v_ordinals jsonb;
 v_attempt uuid:=gen_random_uuid();v_lease uuid:=gen_random_uuid();v_gen uuid;v_source text;v_session text;v_fence bigint;
 v_physws text;v_physsource text;v_physsession text;v_machine text;v_base jsonb;v_revision bigint;v_prefix text;v_pairs jsonb;v_owner_epoch bigint;
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 PERFORM sessions.ingest_exact_keys(p,ARRAY['stageToken','keyRoot','bucket','region','generation']);
 PERFORM sessions.ingest_require_generation(p->>'generation');
 v_keyroot:=p->>'keyRoot';
 IF jsonb_typeof(p->'keyRoot') IS DISTINCT FROM'string' OR v_keyroot!~'^[a-z0-9][a-z0-9-]{0,62}$'
 THEN RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='publication: invalid key root';END IF;
 SELECT org_id,workspace_id,user_id INTO v_org,v_ws,v_user FROM sessions.ingest_stage_intents WHERE stage_token=(p->>'stageToken')::uuid;
 IF v_org IS NOT NULL THEN PERFORM sessions.ingest_org_admission_hold_check(v_org,'publication'); END IF; -- 062320 org admission hold
 IF NOT FOUND THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: stage absent';END IF;
 PERFORM sessions.ingest_require_buffer_admission(v_org);
 PERFORM sessions.ingest_lock_fences(v_org,v_ws,v_user);
 SELECT * INTO s FROM sessions.ingest_stage_intents WHERE stage_token=(p->>'stageToken')::uuid;
 PERFORM 1 FROM sessions.ingest_batches b WHERE b.org_id=s.org_id AND b.workspace_id=s.workspace_id
  AND b.origin_id=s.origin_id AND b.batch_id=s.batch_id AND b.user_id=s.user_id AND b.digest=s.digest
  AND b.state='committed' AND b.buffer_receipt_kind='staged' FOR UPDATE;
 IF NOT FOUND THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: no durable buffered receipt';END IF;
 SELECT * INTO s FROM sessions.ingest_stage_intents WHERE stage_token=s.stage_token FOR UPDATE;
 SELECT * INTO o FROM sessions.ingest_buffer_outbox b WHERE b.org_id=s.org_id AND b.workspace_id=s.workspace_id
  AND b.origin_id=s.origin_id AND b.batch_id=s.batch_id FOR UPDATE;
 IF NOT FOUND OR o.active_stage_token IS DISTINCT FROM s.stage_token OR o.state<>'buffered'
  OR s.receipt_state<>'acknowledged' OR s.cleanup_state<>'live'
  OR s.gc_lease_until>clock_timestamp() OR s.gc_replacement_stage_token IS NOT NULL
 THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: stage busy or changed';END IF;
 PERFORM sessions.ingest_require_buffer_admission(s.org_id);
 SELECT * INTO f FROM sessions.ingest_publication_frontiers WHERE org_id=s.org_id AND workspace_id=s.workspace_id
  AND user_id=s.user_id AND origin_id=s.origin_id AND valid_until>clock_timestamp()
  AND key_root=v_keyroot AND target_bucket=p->>'bucket' AND target_region=p->>'region' AND schema_generation=p->>'generation' FOR SHARE;
 IF NOT FOUND THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='publication: complete source frontier required';END IF;
 IF jsonb_array_length(sessions.ingest_buffer_gc_kept(s.stage_token))<>jsonb_array_length(s.group_ordinals)
 THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: stage needs privacy GC';END IF;
 SELECT * INTO STRICT a FROM sessions.ingest_claim_attempts WHERE claim_token=s.claim_token;
 v_snapshot:=sessions.ingest_publication_revision_snapshot(s.stage_token);
 -- First durable ACK owns both the canonical order and the body decision.
 -- Losing equal-revision aliases remain auditable in the seat snapshot but
 -- can never enter an image, create a head, or poison a publication lease.
 v_seats:=sessions.ingest_receipt_seats_for_stage(s.stage_token);
 IF EXISTS(SELECT 1 FROM jsonb_array_elements(a.records)x JOIN jsonb_array_elements(v_snapshot)q ON q->>'recordId'=x->>'record_id'
  WHERE (x->>'revision')::bigint>coalesce((q#>>'{stored,revision}')::bigint,0) AND q->'stored'<>'null'::jsonb
   AND (x->>'ord')::int IN(SELECT(y::text)::int FROM jsonb_array_elements(s.group_ordinals)gg CROSS JOIN LATERAL jsonb_array_elements(gg)y)
   AND (x->>'ord')::int IN(SELECT(z->>'ord')::int FROM jsonb_array_elements(v_seats->'records')z WHERE (z->>'bodyAccepted')::boolean)
   AND NOT(x->>'session_id' IS NULL AND q#>>'{stored,session_id}' IS NULL)
   AND ROW(x->>'source',x->>'session_id') IS DISTINCT FROM ROW(q#>>'{stored,source}',q#>>'{stored,session_id}'))
 THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='publication: cross-scope record move requires reconciliation';END IF;
 SELECT coalesce(jsonb_agg((x->>'ord')::int ORDER BY (x->>'ord')::int),'[]') INTO v_accepted
 FROM jsonb_array_elements(a.records)x JOIN jsonb_array_elements(v_snapshot)q ON q->>'recordId'=x->>'record_id'
 WHERE (x->>'ord')::int IN(SELECT (y::text)::int FROM jsonb_array_elements(s.group_ordinals)gg CROSS JOIN LATERAL jsonb_array_elements(gg)y)
  AND (x->>'ord')::int IN(SELECT(z->>'ord')::int FROM jsonb_array_elements(v_seats->'records')z WHERE (z->>'bodyAccepted')::boolean)
  AND (x->>'revision')::bigint>coalesce((q#>>'{stored,revision}')::bigint,0);
 -- Repeat the legacy in-batch first-peer conflict predicate on the complete
 -- newly admitted set; no publication can make an invalid subset canonical.
 IF EXISTS(WITH items AS(
  SELECT x AS item,row_number()OVER(PARTITION BY x->>'record_id',x->>'revision'
    ORDER BY (x->>'revision_id') COLLATE"C",(x->>'ord')::int) rn
  FROM jsonb_array_elements(a.records)x WHERE v_accepted@>to_jsonb((x->>'ord')::int)
 ), peers AS(SELECT * FROM items WHERE rn=1)
 SELECT 1 FROM items i JOIN peers q ON i.item->>'record_id'=q.item->>'record_id' AND i.item->>'revision'=q.item->>'revision'
 WHERE i.item->>'revision_id'<>q.item->>'revision_id' AND i.item->>'digest'<>q.item->>'digest')
 THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='publication: new revision conflict';END IF;
 v_physws:=sessions.ingest_publication_component(s.workspace_id);
 v_machine:='srv_'||left(encode(sha256(convert_to(s.workspace_id||chr(31)||s.origin_id||chr(31)||s.user_id,'UTF8')),'hex'),32);
 FOR g IN SELECT value,ordinality-1 idx FROM jsonb_array_elements(s.group_ordinals)WITH ORDINALITY LOOP
  SELECT coalesce(jsonb_agg(y ORDER BY ordinality),'[]') INTO v_ordinals
   FROM jsonb_array_elements(g.value)WITH ORDINALITY q(y,ordinality) WHERE v_accepted@>y;
  IF jsonb_array_length(v_ordinals)=0 THEN CONTINUE;END IF;
  SELECT x->>'source' source,x->>'session_id' session_id INTO r FROM jsonb_array_elements(a.records)x
   WHERE (x->>'ord')::int=(v_ordinals->>0)::int;
  v_source:=CASE WHEN r.session_id IS NULL THEN '_none' ELSE r.source END;
  v_session:=coalesce(r.session_id,'_origin');
  v_physsource:=sessions.ingest_publication_component(v_source);v_physsession:=sessions.ingest_publication_component(v_session);
  v_fence:=0;
  IF r.session_id IS NOT NULL THEN SELECT coalesce(max(epoch),0) INTO v_fence FROM sessions.ingest_fence_versions
   WHERE org_id=s.org_id AND workspace_id=s.workspace_id AND user_id=s.user_id AND origin_id=s.origin_id
    AND source=r.source AND session_id=r.session_id;END IF;
  IF NOT pg_try_advisory_xact_lock(hashtextextended(concat_ws(chr(31),'96bulls:publication-pointer',s.org_id,s.workspace_id,v_physsource,v_physsession,v_machine),0))
  THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: pointer scope busy';END IF;
  SELECT * INTO h FROM sessions.ingest_publication_heads WHERE org_id=s.org_id AND workspace_id=s.workspace_id
   AND user_id=s.user_id AND origin_id=s.origin_id AND source=v_source AND session_id=v_session FOR UPDATE;
  IF FOUND AND EXISTS(SELECT 1 FROM sessions.ingest_publication_generation_origins WHERE generation=h.generation)
  THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='publication: origin-bound head needs configured origin claim';END IF;
  v_owner_epoch:=sessions.ingest_acquisition_publication_epoch(s.org_id,s.workspace_id,r.source,r.session_id,a.acquisition);
  IF NOT FOUND THEN
   SELECT to_jsonb(q),coalesce(q.revision,0) INTO v_base,v_revision FROM sessions.session_index q
    WHERE q.org_id=s.org_id AND q.workspace_id=s.workspace_id AND q.harness=v_physsource
     AND q.session_id=v_physsession AND q.machine_id=v_machine FOR UPDATE;
   v_revision:=coalesce(v_revision,0);
   IF v_base IS NOT NULL AND v_base->>'deleted_at' IS NULL AND v_base->>'user_id' IS DISTINCT FROM s.user_id
   THEN RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='publication: legacy pointer owner mismatch';END IF;
   IF v_base->>'deleted_at' IS NOT NULL THEN v_base:=NULL;END IF;
   v_gen:=gen_random_uuid();v_prefix:=v_keyroot||'/'||s.org_id||'/upload-generations/g='||v_gen;
   INSERT INTO sessions.ingest_publication_heads(org_id,workspace_id,user_id,origin_id,source,session_id,
    physical_workspace,physical_source,physical_session,machine_id,generation,fence_epoch,reset_epoch,pointer_revision,base_pointer,state,acquisition_epoch)
   VALUES(s.org_id,s.workspace_id,s.user_id,s.origin_id,v_source,v_session,
    v_physws,v_physsource,v_physsession,v_machine,v_gen,v_fence,s.reset_epoch,v_revision,v_base,'building',v_owner_epoch) RETURNING*INTO h;
   INSERT INTO sessions.ingest_publication_generations VALUES(v_gen,v_prefix,s.org_id,s.workspace_id,s.user_id,s.origin_id,
    v_source,v_session,v_fence,s.reset_epoch,'building',clock_timestamp(),NULL,f.target_bucket,f.target_region,f.key_root);
  ELSIF h.fence_epoch<>v_fence OR h.reset_epoch<>s.reset_epoch OR h.state='retired' OR h.acquisition_epoch<>v_owner_epoch
   OR NOT EXISTS(SELECT 1 FROM sessions.ingest_publication_generations WHERE generation=h.generation AND state IN('building','live')) THEN
   UPDATE sessions.ingest_publication_generations SET state='retired',retired_at=coalesce(retired_at,clock_timestamp()) WHERE generation=h.generation;
   v_gen:=gen_random_uuid();v_prefix:=v_keyroot||'/'||s.org_id||'/upload-generations/g='||v_gen;
   UPDATE sessions.ingest_publication_heads SET generation=v_gen,fence_epoch=v_fence,reset_epoch=s.reset_epoch,acquisition_epoch=v_owner_epoch,
    state='building',current_key=NULL,current_raw_sha256=NULL,
    base_pointer=CASE WHEN h.state='building' AND h.current_key IS NULL AND h.fence_epoch=v_fence AND h.reset_epoch=s.reset_epoch
     THEN h.base_pointer ELSE NULL END,row_version=row_version+1
    WHERE org_id=h.org_id AND workspace_id=h.workspace_id AND user_id=h.user_id AND origin_id=h.origin_id
     AND source=h.source AND session_id=h.session_id RETURNING*INTO h;
   INSERT INTO sessions.ingest_publication_generations VALUES(v_gen,v_prefix,s.org_id,s.workspace_id,s.user_id,s.origin_id,
    v_source,v_session,v_fence,s.reset_epoch,'building',clock_timestamp(),NULL,f.target_bucket,f.target_region,f.key_root);
  END IF;
  SELECT prefix INTO v_prefix FROM sessions.ingest_publication_generations WHERE generation=h.generation AND state IN('building','live')
   AND target_bucket=f.target_bucket AND target_region=f.target_region AND key_root=f.key_root;
  IF NOT FOUND OR v_prefix IS DISTINCT FROM v_keyroot||'/'||s.org_id||'/upload-generations/g='||h.generation
  THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: generation changed';END IF;
  IF h.build_attempt_token IS NOT NULL AND h.build_lease_until>clock_timestamp() THEN
   RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: another batch is building this head';
  END IF;
  UPDATE sessions.ingest_publication_heads SET build_attempt_token=v_attempt,build_lease_until=clock_timestamp()+interval'5 minutes'
   WHERE org_id=h.org_id AND workspace_id=h.workspace_id AND user_id=h.user_id AND origin_id=h.origin_id
    AND source=h.source AND session_id=h.session_id RETURNING*INTO h;
  v_heads:=v_heads||jsonb_build_array(jsonb_build_object('groupIndex',g.idx,'ordinals',v_ordinals,'generation',h.generation,'prefix',v_prefix,
   'headVersion',h.row_version::text,'revision',(h.pointer_revision+1)::text,'previousKey',h.current_key,
   'previousRawSha256',h.current_raw_sha256,'basePointer',h.base_pointer,'source',h.source,'sessionId',h.session_id,
   'physicalWorkspace',h.physical_workspace,'physicalSource',h.physical_source,'physicalSession',h.physical_session,'machineId',h.machine_id,
   'fenceEpoch',h.fence_epoch::text,'resetEpoch',h.reset_epoch::text)
   ||CASE WHEN h.acquisition_epoch>0 THEN jsonb_build_object('acquisitionEpoch',h.acquisition_epoch::text) ELSE '{}'::jsonb END);
 END LOOP;
 -- This closes the strict seed baseline BEFORE any canonical image is written.
 UPDATE sessions.ingest_batches SET publication_state='canonical' WHERE org_id=s.org_id AND workspace_id=s.workspace_id
  AND origin_id=s.origin_id AND batch_id=s.batch_id;
 UPDATE sessions.ingest_stage_intents SET row_version=row_version+1,gc_lease_version=row_version+1,
  gc_lease_token=v_lease,gc_generation=p->>'generation',gc_lease_until=clock_timestamp()+interval'5 minutes',gc_keep_groups=NULL,gc_outbox_version=o.row_version
  WHERE stage_token=s.stage_token RETURNING*INTO s;
 INSERT INTO sessions.ingest_publication_attempts(attempt_token,schema_generation,stage_token,lease_token,lease_until,stage_version,outbox_version,
  org_id,workspace_id,user_id,origin_id,batch_id,digest,accepted_ordinals,revision_snapshot,head_snapshots,frontier)
 VALUES(v_attempt,p->>'generation',s.stage_token,v_lease,s.gc_lease_until,s.row_version,o.row_version,s.org_id,s.workspace_id,s.user_id,s.origin_id,
  s.batch_id,s.digest,v_accepted,v_snapshot,v_heads,to_jsonb(f)-'valid_until'||jsonb_build_object('valid_until_epoch',extract(epoch FROM f.valid_until)));
 PERFORM sessions.ingest_require_buffer_admission(s.org_id);
 IF s.gc_lease_until<=clock_timestamp() OR f.valid_until<=clock_timestamp()
 THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: admission expired';END IF;
 RETURN jsonb_build_object('schemaGeneration',p->>'generation','attemptToken',v_attempt,'leaseToken',v_lease,'leaseUntil',s.gc_lease_until,
  'stageToken',s.stage_token,'stageVersion',s.row_version::text,'outboxVersion',o.row_version::text,
  'tenant',jsonb_build_object('orgId',s.org_id,'workspaceId',s.workspace_id,'userId',s.user_id),
  'originId',s.origin_id,'batchId',s.batch_id,'batchDigest',s.digest,'claimToken',s.claim_token,
  'stage',jsonb_build_object('key',s.stage_key,'sha256',s.stage_sha256,'bytes',s.stage_bytes,'groupOrdinals',s.group_ordinals),
  'records',a.records,'acceptedOrdinals',v_accepted,'receiptSeats',v_seats,'heads',v_heads);
END $claim$;
-- Trusted configured writer: origin is inserted only in the two birth branches.
CREATE OR REPLACE FUNCTION sessions.ingest_publication_claim_origin(p jsonb,p_provider text,p_origin_sha256 text) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $claim$
DECLARE s sessions.ingest_stage_intents%ROWTYPE;a sessions.ingest_claim_attempts%ROWTYPE;o sessions.ingest_buffer_outbox%ROWTYPE;
 f sessions.ingest_publication_frontiers%ROWTYPE;h sessions.ingest_publication_heads%ROWTYPE;g record;r record;
 v_org text;v_ws text;v_user text;v_keyroot text;v_snapshot jsonb;v_accepted jsonb;v_seats jsonb;v_heads jsonb:='[]';v_ordinals jsonb;
 v_attempt uuid:=gen_random_uuid();v_lease uuid:=gen_random_uuid();v_gen uuid;v_source text;v_session text;v_fence bigint;
 v_physws text;v_physsource text;v_physsession text;v_machine text;v_base jsonb;v_revision bigint;v_prefix text;v_pairs jsonb;v_owner_epoch bigint;
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 PERFORM sessions.ingest_publication_origin_validate(p_provider,p_origin_sha256);
 PERFORM sessions.ingest_exact_keys(p,ARRAY['stageToken','keyRoot','bucket','region','generation']);
 PERFORM sessions.ingest_require_generation(p->>'generation');
 v_keyroot:=p->>'keyRoot';
 IF jsonb_typeof(p->'keyRoot') IS DISTINCT FROM'string' OR v_keyroot!~'^[a-z0-9][a-z0-9-]{0,62}$'
 THEN RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='publication: invalid key root';END IF;
 SELECT org_id,workspace_id,user_id INTO v_org,v_ws,v_user FROM sessions.ingest_stage_intents WHERE stage_token=(p->>'stageToken')::uuid;
 IF v_org IS NOT NULL THEN PERFORM sessions.ingest_org_admission_hold_check(v_org,'publication'); END IF; -- 062320 org admission hold
 IF NOT FOUND THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: stage absent';END IF;
 PERFORM sessions.ingest_require_buffer_admission(v_org);
 PERFORM sessions.ingest_lock_fences(v_org,v_ws,v_user);
 SELECT * INTO s FROM sessions.ingest_stage_intents WHERE stage_token=(p->>'stageToken')::uuid;
 PERFORM 1 FROM sessions.ingest_batches b WHERE b.org_id=s.org_id AND b.workspace_id=s.workspace_id
  AND b.origin_id=s.origin_id AND b.batch_id=s.batch_id AND b.user_id=s.user_id AND b.digest=s.digest
  AND b.state='committed' AND b.buffer_receipt_kind='staged' FOR UPDATE;
 IF NOT FOUND THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: no durable buffered receipt';END IF;
 SELECT * INTO s FROM sessions.ingest_stage_intents WHERE stage_token=s.stage_token FOR UPDATE;
 SELECT * INTO o FROM sessions.ingest_buffer_outbox b WHERE b.org_id=s.org_id AND b.workspace_id=s.workspace_id
  AND b.origin_id=s.origin_id AND b.batch_id=s.batch_id FOR UPDATE;
 IF NOT FOUND OR o.active_stage_token IS DISTINCT FROM s.stage_token OR o.state<>'buffered'
  OR s.receipt_state<>'acknowledged' OR s.cleanup_state<>'live'
  OR s.gc_lease_until>clock_timestamp() OR s.gc_replacement_stage_token IS NOT NULL
 THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: stage busy or changed';END IF;
 PERFORM sessions.ingest_require_buffer_admission(s.org_id);
 SELECT * INTO f FROM sessions.ingest_publication_frontiers WHERE org_id=s.org_id AND workspace_id=s.workspace_id
  AND user_id=s.user_id AND origin_id=s.origin_id AND valid_until>clock_timestamp()
  AND key_root=v_keyroot AND target_bucket=p->>'bucket' AND target_region=p->>'region' AND schema_generation=p->>'generation' FOR SHARE;
 IF NOT FOUND THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='publication: complete source frontier required';END IF;
 IF jsonb_array_length(sessions.ingest_buffer_gc_kept(s.stage_token))<>jsonb_array_length(s.group_ordinals)
 THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: stage needs privacy GC';END IF;
 SELECT * INTO STRICT a FROM sessions.ingest_claim_attempts WHERE claim_token=s.claim_token;
 v_snapshot:=sessions.ingest_publication_revision_snapshot(s.stage_token);
 -- First durable ACK owns both the canonical order and the body decision.
 -- Losing equal-revision aliases remain auditable in the seat snapshot but
 -- can never enter an image, create a head, or poison a publication lease.
 v_seats:=sessions.ingest_receipt_seats_for_stage(s.stage_token);
 IF EXISTS(SELECT 1 FROM jsonb_array_elements(a.records)x JOIN jsonb_array_elements(v_snapshot)q ON q->>'recordId'=x->>'record_id'
  WHERE (x->>'revision')::bigint>coalesce((q#>>'{stored,revision}')::bigint,0) AND q->'stored'<>'null'::jsonb
   AND (x->>'ord')::int IN(SELECT(y::text)::int FROM jsonb_array_elements(s.group_ordinals)gg CROSS JOIN LATERAL jsonb_array_elements(gg)y)
   AND (x->>'ord')::int IN(SELECT(z->>'ord')::int FROM jsonb_array_elements(v_seats->'records')z WHERE (z->>'bodyAccepted')::boolean)
   AND NOT(x->>'session_id' IS NULL AND q#>>'{stored,session_id}' IS NULL)
   AND ROW(x->>'source',x->>'session_id') IS DISTINCT FROM ROW(q#>>'{stored,source}',q#>>'{stored,session_id}'))
 THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='publication: cross-scope record move requires reconciliation';END IF;
 SELECT coalesce(jsonb_agg((x->>'ord')::int ORDER BY (x->>'ord')::int),'[]') INTO v_accepted
 FROM jsonb_array_elements(a.records)x JOIN jsonb_array_elements(v_snapshot)q ON q->>'recordId'=x->>'record_id'
 WHERE (x->>'ord')::int IN(SELECT (y::text)::int FROM jsonb_array_elements(s.group_ordinals)gg CROSS JOIN LATERAL jsonb_array_elements(gg)y)
  AND (x->>'ord')::int IN(SELECT(z->>'ord')::int FROM jsonb_array_elements(v_seats->'records')z WHERE (z->>'bodyAccepted')::boolean)
  AND (x->>'revision')::bigint>coalesce((q#>>'{stored,revision}')::bigint,0);
 -- Repeat the legacy in-batch first-peer conflict predicate on the complete
 -- newly admitted set; no publication can make an invalid subset canonical.
 IF EXISTS(WITH items AS(
  SELECT x AS item,row_number()OVER(PARTITION BY x->>'record_id',x->>'revision'
    ORDER BY (x->>'revision_id') COLLATE"C",(x->>'ord')::int) rn
  FROM jsonb_array_elements(a.records)x WHERE v_accepted@>to_jsonb((x->>'ord')::int)
 ), peers AS(SELECT * FROM items WHERE rn=1)
 SELECT 1 FROM items i JOIN peers q ON i.item->>'record_id'=q.item->>'record_id' AND i.item->>'revision'=q.item->>'revision'
 WHERE i.item->>'revision_id'<>q.item->>'revision_id' AND i.item->>'digest'<>q.item->>'digest')
 THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='publication: new revision conflict';END IF;
 v_physws:=sessions.ingest_publication_component(s.workspace_id);
 v_machine:='srv_'||left(encode(sha256(convert_to(s.workspace_id||chr(31)||s.origin_id||chr(31)||s.user_id,'UTF8')),'hex'),32);
 FOR g IN SELECT value,ordinality-1 idx FROM jsonb_array_elements(s.group_ordinals)WITH ORDINALITY LOOP
  SELECT coalesce(jsonb_agg(y ORDER BY ordinality),'[]') INTO v_ordinals
   FROM jsonb_array_elements(g.value)WITH ORDINALITY q(y,ordinality) WHERE v_accepted@>y;
  IF jsonb_array_length(v_ordinals)=0 THEN CONTINUE;END IF;
  SELECT x->>'source' source,x->>'session_id' session_id INTO r FROM jsonb_array_elements(a.records)x
   WHERE (x->>'ord')::int=(v_ordinals->>0)::int;
  v_source:=CASE WHEN r.session_id IS NULL THEN '_none' ELSE r.source END;
  v_session:=coalesce(r.session_id,'_origin');
  v_physsource:=sessions.ingest_publication_component(v_source);v_physsession:=sessions.ingest_publication_component(v_session);
  v_fence:=0;
  IF r.session_id IS NOT NULL THEN SELECT coalesce(max(epoch),0) INTO v_fence FROM sessions.ingest_fence_versions
   WHERE org_id=s.org_id AND workspace_id=s.workspace_id AND user_id=s.user_id AND origin_id=s.origin_id
    AND source=r.source AND session_id=r.session_id;END IF;
  IF NOT pg_try_advisory_xact_lock(hashtextextended(concat_ws(chr(31),'96bulls:publication-pointer',s.org_id,s.workspace_id,v_physsource,v_physsession,v_machine),0))
  THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: pointer scope busy';END IF;
  SELECT * INTO h FROM sessions.ingest_publication_heads WHERE org_id=s.org_id AND workspace_id=s.workspace_id
   AND user_id=s.user_id AND origin_id=s.origin_id AND source=v_source AND session_id=v_session FOR UPDATE;
  -- Check the LOCKED existing generation before any privacy/acquisition rotation
  -- can retire it or replace h with a newly bound generation. Unknown stays unknown.
  IF FOUND THEN PERFORM sessions.ingest_publication_origin_check(h.generation,p_provider,p_origin_sha256);END IF;
  v_owner_epoch:=sessions.ingest_acquisition_publication_epoch(s.org_id,s.workspace_id,r.source,r.session_id,a.acquisition);
  IF NOT FOUND THEN
   SELECT to_jsonb(q),coalesce(q.revision,0) INTO v_base,v_revision FROM sessions.session_index q
    WHERE q.org_id=s.org_id AND q.workspace_id=s.workspace_id AND q.harness=v_physsource
     AND q.session_id=v_physsession AND q.machine_id=v_machine FOR UPDATE;
   v_revision:=coalesce(v_revision,0);
   IF v_base IS NOT NULL AND v_base->>'deleted_at' IS NULL AND v_base->>'user_id' IS DISTINCT FROM s.user_id
   THEN RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='publication: legacy pointer owner mismatch';END IF;
   IF v_base->>'deleted_at' IS NOT NULL THEN v_base:=NULL;END IF;
   v_gen:=gen_random_uuid();v_prefix:=v_keyroot||'/'||s.org_id||'/upload-generations/g='||v_gen;
   INSERT INTO sessions.ingest_publication_heads(org_id,workspace_id,user_id,origin_id,source,session_id,
    physical_workspace,physical_source,physical_session,machine_id,generation,fence_epoch,reset_epoch,pointer_revision,base_pointer,state,acquisition_epoch)
   VALUES(s.org_id,s.workspace_id,s.user_id,s.origin_id,v_source,v_session,
    v_physws,v_physsource,v_physsession,v_machine,v_gen,v_fence,s.reset_epoch,v_revision,v_base,'building',v_owner_epoch) RETURNING*INTO h;
   INSERT INTO sessions.ingest_publication_generations VALUES(v_gen,v_prefix,s.org_id,s.workspace_id,s.user_id,s.origin_id,
    v_source,v_session,v_fence,s.reset_epoch,'building',clock_timestamp(),NULL,f.target_bucket,f.target_region,f.key_root);
   INSERT INTO sessions.ingest_publication_generation_origins VALUES(v_gen,p_provider,p_origin_sha256);
  ELSIF h.fence_epoch<>v_fence OR h.reset_epoch<>s.reset_epoch OR h.state='retired' OR h.acquisition_epoch<>v_owner_epoch
   OR NOT EXISTS(SELECT 1 FROM sessions.ingest_publication_generations WHERE generation=h.generation AND state IN('building','live')) THEN
   UPDATE sessions.ingest_publication_generations SET state='retired',retired_at=coalesce(retired_at,clock_timestamp()) WHERE generation=h.generation;
   v_gen:=gen_random_uuid();v_prefix:=v_keyroot||'/'||s.org_id||'/upload-generations/g='||v_gen;
   UPDATE sessions.ingest_publication_heads SET generation=v_gen,fence_epoch=v_fence,reset_epoch=s.reset_epoch,acquisition_epoch=v_owner_epoch,
    state='building',current_key=NULL,current_raw_sha256=NULL,
    base_pointer=CASE WHEN h.state='building' AND h.current_key IS NULL AND h.fence_epoch=v_fence AND h.reset_epoch=s.reset_epoch
     THEN h.base_pointer ELSE NULL END,row_version=row_version+1
    WHERE org_id=h.org_id AND workspace_id=h.workspace_id AND user_id=h.user_id AND origin_id=h.origin_id
     AND source=h.source AND session_id=h.session_id RETURNING*INTO h;
   INSERT INTO sessions.ingest_publication_generations VALUES(v_gen,v_prefix,s.org_id,s.workspace_id,s.user_id,s.origin_id,
    v_source,v_session,v_fence,s.reset_epoch,'building',clock_timestamp(),NULL,f.target_bucket,f.target_region,f.key_root);
   INSERT INTO sessions.ingest_publication_generation_origins VALUES(v_gen,p_provider,p_origin_sha256);
  END IF;
  PERFORM sessions.ingest_publication_origin_check(h.generation,p_provider,p_origin_sha256);
  SELECT prefix INTO v_prefix FROM sessions.ingest_publication_generations WHERE generation=h.generation AND state IN('building','live')
   AND target_bucket=f.target_bucket AND target_region=f.target_region AND key_root=f.key_root;
  IF NOT FOUND OR v_prefix IS DISTINCT FROM v_keyroot||'/'||s.org_id||'/upload-generations/g='||h.generation
  THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: generation changed';END IF;
  IF h.build_attempt_token IS NOT NULL AND h.build_lease_until>clock_timestamp() THEN
   RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: another batch is building this head';
  END IF;
  UPDATE sessions.ingest_publication_heads SET build_attempt_token=v_attempt,build_lease_until=clock_timestamp()+interval'5 minutes'
   WHERE org_id=h.org_id AND workspace_id=h.workspace_id AND user_id=h.user_id AND origin_id=h.origin_id
    AND source=h.source AND session_id=h.session_id RETURNING*INTO h;
  v_heads:=v_heads||jsonb_build_array(jsonb_build_object('groupIndex',g.idx,'ordinals',v_ordinals,'generation',h.generation,'prefix',v_prefix,
   'headVersion',h.row_version::text,'revision',(h.pointer_revision+1)::text,'previousKey',h.current_key,
   'previousRawSha256',h.current_raw_sha256,'basePointer',h.base_pointer,'source',h.source,'sessionId',h.session_id,
   'physicalWorkspace',h.physical_workspace,'physicalSource',h.physical_source,'physicalSession',h.physical_session,'machineId',h.machine_id,
   'fenceEpoch',h.fence_epoch::text,'resetEpoch',h.reset_epoch::text)
   ||CASE WHEN h.acquisition_epoch>0 THEN jsonb_build_object('acquisitionEpoch',h.acquisition_epoch::text) ELSE '{}'::jsonb END);
 END LOOP;
 -- This closes the strict seed baseline BEFORE any canonical image is written.
 UPDATE sessions.ingest_batches SET publication_state='canonical' WHERE org_id=s.org_id AND workspace_id=s.workspace_id
  AND origin_id=s.origin_id AND batch_id=s.batch_id;
 UPDATE sessions.ingest_stage_intents SET row_version=row_version+1,gc_lease_version=row_version+1,
  gc_lease_token=v_lease,gc_generation=p->>'generation',gc_lease_until=clock_timestamp()+interval'5 minutes',gc_keep_groups=NULL,gc_outbox_version=o.row_version
  WHERE stage_token=s.stage_token RETURNING*INTO s;
 INSERT INTO sessions.ingest_publication_attempts(attempt_token,schema_generation,stage_token,lease_token,lease_until,stage_version,outbox_version,
  org_id,workspace_id,user_id,origin_id,batch_id,digest,accepted_ordinals,revision_snapshot,head_snapshots,frontier)
 VALUES(v_attempt,p->>'generation',s.stage_token,v_lease,s.gc_lease_until,s.row_version,o.row_version,s.org_id,s.workspace_id,s.user_id,s.origin_id,
  s.batch_id,s.digest,v_accepted,v_snapshot,v_heads,to_jsonb(f)-'valid_until'||jsonb_build_object('valid_until_epoch',extract(epoch FROM f.valid_until)));
 PERFORM sessions.ingest_require_buffer_admission(s.org_id);
 IF s.gc_lease_until<=clock_timestamp() OR f.valid_until<=clock_timestamp()
 THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: admission expired';END IF;
 RETURN jsonb_build_object('schemaGeneration',p->>'generation','attemptToken',v_attempt,'leaseToken',v_lease,'leaseUntil',s.gc_lease_until,
  'stageToken',s.stage_token,'stageVersion',s.row_version::text,'outboxVersion',o.row_version::text,
  'tenant',jsonb_build_object('orgId',s.org_id,'workspaceId',s.workspace_id,'userId',s.user_id),
  'originId',s.origin_id,'batchId',s.batch_id,'batchDigest',s.digest,'claimToken',s.claim_token,
  'stage',jsonb_build_object('key',s.stage_key,'sha256',s.stage_sha256,'bytes',s.stage_bytes,'groupOrdinals',s.group_ordinals),
  'records',a.records,'acceptedOrdinals',v_accepted,'receiptSeats',v_seats,'heads',v_heads);
END $claim$;
CREATE FUNCTION sessions.ingest_publication_register_objects_unbound_062590(p jsonb) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $objects$
DECLARE a sessions.ingest_publication_attempts%ROWTYPE;i jsonb;h jsonb;v_parts text[];v_key text;v_sha text;v_bytes int;v_index int;v_kind text;
 existing sessions.ingest_publication_objects%ROWTYPE;
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 PERFORM sessions.ingest_exact_keys(p,ARRAY['attemptToken','leaseToken','objects','generation']);
 PERFORM sessions.ingest_require_generation(p->>'generation');
 a:=sessions.ingest_publication_locked((p->>'attemptToken')::uuid,(p->>'leaseToken')::uuid,p->>'generation');
 IF jsonb_typeof(p->'objects') IS DISTINCT FROM'array' OR jsonb_array_length(p->'objects') NOT BETWEEN 1 AND 128 OR octet_length(p::text)>1048576
 THEN RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='publication: object intent bounds';END IF;
 FOR i IN SELECT value FROM jsonb_array_elements(p->'objects') LOOP
  PERFORM sessions.ingest_exact_keys(i,ARRAY['groupIndex','key','sha256','bytes','kind']);
  v_index:=sessions.ingest_bounded(i->'groupIndex',0,499);v_key:=i->>'key';v_kind:=i->>'kind';
  v_sha:=sessions.ingest_digest(i->'sha256');v_bytes:=sessions.ingest_bounded(i->'bytes',1,16777216);
  IF jsonb_typeof(i->'key') IS DISTINCT FROM'string' OR octet_length(v_key) NOT BETWEEN 1 AND 2048
  THEN RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='publication: invalid object key';END IF;
  SELECT value INTO h FROM jsonb_array_elements(a.head_snapshots) WHERE(value->>'groupIndex')::int=v_index;
  IF NOT FOUND OR NOT EXISTS(SELECT 1 FROM sessions.ingest_publication_generations WHERE generation=(h->>'generation')::uuid AND state IN('building','live'))
  THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: object generation unavailable';END IF;
  IF v_kind='raw' THEN
   v_parts:=regexp_match(v_key,'^(.*)/v1/ws=([^/]+)/m=([^/]+)/h=([^/]+)/d=(\d{4}/\d{2}/\d{2})/s=([^/]+)/raw/\d{10}-\d+-[a-f0-9]{8}\.ndjson\.zst$');
   IF v_parts IS NULL OR v_parts[1] IS DISTINCT FROM h->>'prefix' OR v_parts[2] IS DISTINCT FROM h->>'physicalWorkspace'
    OR v_parts[3] IS DISTINCT FROM h->>'machineId' OR v_parts[4] IS DISTINCT FROM h->>'physicalSource' OR v_parts[6] IS DISTINCT FROM h->>'physicalSession'
   THEN RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='publication: raw intent namespace mismatch';END IF;
  ELSIF v_kind='manifest' THEN
   IF NOT EXISTS(SELECT 1 FROM sessions.ingest_publication_images x WHERE x.attempt_token=a.attempt_token AND x.group_index=v_index
       AND x.manifest_key=v_key AND x.manifest_sha256=v_sha AND x.manifest_bytes=v_bytes)
   THEN RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='publication: manifest intent differs from image plan';END IF;
  ELSE RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='publication: object kind refused';END IF;
  SELECT*INTO existing FROM sessions.ingest_publication_objects WHERE object_key=v_key FOR UPDATE;
  IF FOUND THEN
   IF ROW(existing.generation,existing.sha256,existing.bytes,existing.kind,existing.cleanup_state)
    IS DISTINCT FROM ROW((h->>'generation')::uuid,v_sha,v_bytes::bigint,v_kind,'live'::text)
   THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: immutable object intent changed';END IF;
  ELSE
   INSERT INTO sessions.ingest_publication_objects(object_key,generation,sha256,bytes,kind)
    VALUES(v_key,(h->>'generation')::uuid,v_sha,v_bytes,v_kind);
  END IF;
 END LOOP;
 IF a.lease_until<=clock_timestamp() THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: object registration expired';END IF;
 RETURN jsonb_build_object('registered',true);
END $objects$;
CREATE FUNCTION sessions.session_publication_register_object_unbound_062590(p jsonb) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $derived$
DECLARE authority jsonb;h sessions.ingest_publication_heads%ROWTYPE;v_key text;v_sha text;v_bytes int;v_prefix text;v_tail text;
 existing sessions.ingest_publication_objects%ROWTYPE;
BEGIN
 PERFORM sessions.ingest_exact_keys(p,ARRAY['pointer','key','sha256','bytes']);
 authority:=sessions.ingest_publication_scope(p->'pointer',true);
 IF authority->>'managed' IS DISTINCT FROM'true' OR authority->>'current' IS DISTINCT FROM'true'
 THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: derived source no longer current';END IF;
 v_key:=p->>'key';v_sha:=sessions.ingest_digest(p->'sha256');v_bytes:=sessions.ingest_bounded(p->'bytes',1,16777216);
 v_prefix:=left(p#>>'{pointer,manifestKey}',length(p#>>'{pointer,manifestKey}')-length('manifest.json'))||'derived/';
 v_tail:=substr(v_key,length(v_prefix)+1);
 IF jsonb_typeof(p->'key') IS DISTINCT FROM'string' OR octet_length(v_key)>2048
  OR left(v_key,length(v_prefix))<>v_prefix OR v_tail!~'^[a-z][a-z0-9-]{0,63}/[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}\.bin$'
 THEN RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='publication: derived object namespace or hash differs';END IF;
 SELECT*INTO STRICT h FROM sessions.ingest_publication_heads WHERE generation=(authority->>'generation')::uuid;
 SELECT*INTO existing FROM sessions.ingest_publication_objects WHERE object_key=v_key FOR UPDATE;
 IF FOUND THEN
  IF ROW(existing.generation,existing.sha256,existing.bytes,existing.kind,existing.cleanup_state)
   IS DISTINCT FROM ROW(h.generation,v_sha,v_bytes::bigint,'derived'::text,'live'::text)
  THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: derived intent differs';END IF;
 ELSE
  INSERT INTO sessions.ingest_publication_objects(object_key,generation,sha256,bytes,kind)VALUES(v_key,h.generation,v_sha,v_bytes,'derived');
 END IF;
 RETURN jsonb_build_object('registered',true,'generation',h.generation);
END $derived$;

REVOKE ALL ON FUNCTION sessions.ingest_publication_register_objects_unbound_062590(jsonb),sessions.session_publication_register_object_unbound_062590(jsonb)
 FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,bulls96_session_ingest_seeder,search_consumer_runtime;
CREATE OR REPLACE FUNCTION sessions.ingest_publication_prepare(p jsonb) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $prepare$
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 PERFORM sessions.ingest_publication_origin_attempt(p,NULL,NULL,true);
 RETURN sessions.ingest_publication_prepare_images(p,NULL);
END $prepare$;
CREATE OR REPLACE FUNCTION sessions.ingest_publication_prepare_azure(p jsonb,p_namespace_sha256 text) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $prepare$
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 PERFORM sessions.ingest_publication_origin_validate('azure',p_namespace_sha256);
 PERFORM sessions.ingest_publication_origin_attempt(p,NULL,NULL,true);
 RETURN sessions.ingest_publication_prepare_images(p,p_namespace_sha256);
END $prepare$;
CREATE FUNCTION sessions.ingest_publication_prepare_origin(p jsonb,p_provider text,p_origin_sha256 text) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $prepare$
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 PERFORM sessions.ingest_publication_origin_validate(p_provider,p_origin_sha256);
 PERFORM sessions.ingest_publication_origin_attempt(p,p_provider,p_origin_sha256,false);
 IF EXISTS(SELECT 1 FROM jsonb_array_elements(p->'images')i WHERE i#>>'{pointerRow,storage_provider}' IS DISTINCT FROM p_provider)
 THEN RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='publication: image provider differs from configured origin';END IF;
 RETURN sessions.ingest_publication_prepare_images(p,CASE WHEN p_provider='azure' THEN p_origin_sha256 ELSE NULL END);
END $prepare$;
CREATE OR REPLACE FUNCTION sessions.ingest_publication_register_objects(p jsonb) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $objects$
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 PERFORM sessions.ingest_publication_origin_attempt(p,NULL,NULL,true);
 RETURN sessions.ingest_publication_register_objects_unbound_062590(p);
END $objects$;
CREATE FUNCTION sessions.ingest_publication_register_objects_origin(p jsonb,p_provider text,p_origin_sha256 text) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $objects$
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 PERFORM sessions.ingest_publication_origin_validate(p_provider,p_origin_sha256);
 PERFORM sessions.ingest_publication_origin_attempt(p,p_provider,p_origin_sha256,false);
 RETURN sessions.ingest_publication_register_objects_unbound_062590(p);
END $objects$;
CREATE FUNCTION sessions.ingest_publication_origin_derived(p jsonb,p_provider text,p_origin_sha256 text,p_unbound boolean) RETURNS void
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $derived$
DECLARE authority jsonb;g uuid;
BEGIN
 authority:=sessions.ingest_publication_scope(p->'pointer',true);
 IF authority->>'managed' IS DISTINCT FROM'true' OR authority->>'current' IS DISTINCT FROM'true'
 THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: derived source no longer current';END IF;
 g:=(authority->>'generation')::uuid;
 IF p_unbound THEN
  IF EXISTS(SELECT 1 FROM sessions.ingest_publication_generation_origins WHERE generation=g)
  THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='publication: bound derived object needs configured origin';END IF;
 ELSE PERFORM sessions.ingest_publication_origin_check(g,p_provider,p_origin_sha256);END IF;
END $derived$;
CREATE OR REPLACE FUNCTION sessions.session_publication_register_object(p jsonb) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $derived$
BEGIN
 PERFORM sessions.ingest_publication_origin_derived(p,NULL,NULL,true);
 RETURN sessions.session_publication_register_object_unbound_062590(p);
END $derived$;
CREATE FUNCTION sessions.session_publication_register_object_origin(p jsonb,p_provider text,p_origin_sha256 text) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $derived$
BEGIN
 PERFORM sessions.ingest_publication_origin_validate(p_provider,p_origin_sha256);
 PERFORM sessions.ingest_publication_origin_derived(p,p_provider,p_origin_sha256,false);
 RETURN sessions.session_publication_register_object_unbound_062590(p);
END $derived$;

CREATE FUNCTION sessions.ingest_publication_gc_claim_origin(p jsonb,p_provider text,p_origin_sha256 text) RETURNS jsonb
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
CREATE FUNCTION sessions.ingest_publication_gc_finish_origin(p jsonb,p_provider text,p_origin_sha256 text) RETURNS jsonb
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
CREATE OR REPLACE FUNCTION sessions.ingest_publication_gc_claim(p jsonb) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $closed$
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='publication: GC needs immutable configured physical origin';
END $closed$;

CREATE OR REPLACE FUNCTION sessions.ingest_publication_gc_finish(p jsonb) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $closed$
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='publication: GC needs immutable configured physical origin';
END $closed$;

-- Runtime roles receive only the explicit origin entry points, never the helpers.
REVOKE ALL ON FUNCTION sessions.ingest_publication_origin_immutable() FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,bulls96_session_ingest_seeder,search_consumer_runtime;
REVOKE ALL ON FUNCTION sessions.ingest_publication_origin_validate(text,text) FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,bulls96_session_ingest_seeder,search_consumer_runtime;
REVOKE ALL ON FUNCTION sessions.ingest_publication_origin_check(uuid,text,text) FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,bulls96_session_ingest_seeder,search_consumer_runtime;
REVOKE ALL ON FUNCTION sessions.ingest_publication_origin_attempt(jsonb,text,text,boolean) FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,bulls96_session_ingest_seeder,search_consumer_runtime;
REVOKE ALL ON FUNCTION sessions.ingest_publication_origin_derived(jsonb,text,text,boolean) FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,bulls96_session_ingest_seeder,search_consumer_runtime;
REVOKE ALL ON FUNCTION sessions.ingest_publication_claim_origin(jsonb,text,text) FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,bulls96_session_ingest_seeder,search_consumer_runtime;
REVOKE ALL ON FUNCTION sessions.ingest_publication_prepare_origin(jsonb,text,text) FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,bulls96_session_ingest_seeder,search_consumer_runtime;
REVOKE ALL ON FUNCTION sessions.ingest_publication_register_objects_origin(jsonb,text,text) FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,bulls96_session_ingest_seeder,search_consumer_runtime;
REVOKE ALL ON FUNCTION sessions.ingest_publication_gc_claim_origin(jsonb,text,text) FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,bulls96_session_ingest_seeder,search_consumer_runtime;
REVOKE ALL ON FUNCTION sessions.ingest_publication_gc_finish_origin(jsonb,text,text) FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,bulls96_session_ingest_seeder,search_consumer_runtime;
REVOKE ALL ON FUNCTION sessions.session_publication_register_object_origin(jsonb,text,text) FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,bulls96_session_ingest_seeder,search_consumer_runtime;
GRANT EXECUTE ON FUNCTION sessions.ingest_publication_claim_origin(jsonb,text,text) TO bulls96_session_ingest;
GRANT EXECUTE ON FUNCTION sessions.ingest_publication_prepare_origin(jsonb,text,text) TO bulls96_session_ingest;
GRANT EXECUTE ON FUNCTION sessions.ingest_publication_register_objects_origin(jsonb,text,text) TO bulls96_session_ingest;
GRANT EXECUTE ON FUNCTION sessions.ingest_publication_gc_claim_origin(jsonb,text,text) TO bulls96_session_ingest;
GRANT EXECUTE ON FUNCTION sessions.ingest_publication_gc_finish_origin(jsonb,text,text) TO bulls96_session_ingest;
GRANT EXECUTE ON FUNCTION sessions.session_publication_register_object_origin(jsonb,text,text) TO service_role;
COMMIT;
