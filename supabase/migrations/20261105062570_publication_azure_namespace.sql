-- SLOT 062570 (reserved by Pipeline in the lead ledger for S2c-b). Forward change to 20261105062530 (managed
-- publication on Azure) and 20261105062550 (physical Azure namespace): a managed Azure publication stamps its
-- pointer with the target's physical namespace, so the Azure canonical read (src/session-read-api/pointer-namespace.ts)
-- can serve it, and a second revision may move to its new attempt's manifest key.
--
--   * sessions.ingest_publication_prepare_azure(p jsonb, p_namespace_sha256 text), new, EXECUTE to
--     bulls96_session_ingest: the trusted publisher passes its configured store's namespace as a SEPARATE argument
--     (src/shared/storage-namespace.ts); it is persisted on every image row (ingest_publication_images.
--     target_namespace_sha256), immutable for the attempt, and never read from p, images, pointerRow or a message.
--   * sessions.ingest_publication_prepare(p jsonb): unchanged contract for s3/gcs; an azure image is now refused
--     (22023) here and must use prepare_azure. Both share the private body ingest_publication_prepare_images.
--   * sessions.ingest_publication_publish(p jsonb): an azure image is written only through
--     sessions.upsert_session_index_azure(rows, the image's bound namespace); an azure image without one (prepared
--     before 062570) is refused 40001 and its attempt is retried as a new one. s3/gcs are byte-for-byte unchanged.
--   * Managed manifest-key move: a new attempt has a new manifest key (.../publications/<attempt>/manifest.json). A
--     stamped row admits that key change only through a transaction-scoped ticket written by the private
--     sessions.ingest_publication_namespace_move, and only for: the same physical PK, namespace, provider and
--     container; a live row; a strictly higher revision; unchanged non-null canonical aliases; and both keys valid
--     under the same trusted key root with identical identity segments. The generic upsert still refuses every
--     move and restamp (session_index_namespace_changed). A legacy NULL Azure pointer stays unqualified: a stamped
--     write over it is still refused (062550), never guessed.
--   * GRANT SELECT(storage_namespace_sha256) on sessions.session_index to bulls96_read_api (one non-secret digest
--     column; tenant-bound RLS unchanged).
--
-- Code only: applying this to any real database needs Khaliq's separate, explicit OK.
ALTER TABLE sessions.ingest_publication_images ADD COLUMN target_namespace_sha256 text
 CHECK(target_namespace_sha256 IS NULL OR target_namespace_sha256~'^[0-9a-f]{64}$');
-- Transaction-scoped move tickets: written and read only by owner SECURITY DEFINER code in one transaction.
CREATE TABLE sessions.session_index_namespace_moves(
 txid xid8 NOT NULL DEFAULT pg_current_xact_id(),
 org_id text NOT NULL,workspace_id text NOT NULL,harness text NOT NULL,session_id text NOT NULL,machine_id text NOT NULL,
 old_manifest_key text NOT NULL,new_manifest_key text NOT NULL,bucket text NOT NULL,
 storage_namespace_sha256 text NOT NULL CHECK(storage_namespace_sha256~'^[0-9a-f]{64}$'),
 PRIMARY KEY(txid,org_id,workspace_id,harness,session_id,machine_id));
ALTER TABLE sessions.session_index_namespace_moves ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON sessions.session_index_namespace_moves FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,search_consumer_runtime;
-- The read API's Azure namespace check (src/session-read-api/pointer-namespace.ts): one non-secret digest column.
GRANT SELECT(storage_namespace_sha256) ON sessions.session_index TO bulls96_read_api;

CREATE OR REPLACE FUNCTION sessions.session_index_namespace_changed() RETURNS trigger
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $changed$
DECLARE v_move boolean:=false;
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
 -- 062570: the one manifest-key change a stamped row admits is the managed publisher's ticketed move
 -- (ingest_publication_namespace_move, this transaction only): same physical key, namespace, provider and container,
 -- strictly higher revision; aliases are still checked below.
 IF OLD.storage_namespace_sha256 IS NOT NULL AND OLD.manifest_key IS DISTINCT FROM NEW.manifest_key THEN
  SELECT EXISTS(SELECT 1 FROM sessions.session_index_namespace_moves t WHERE t.txid=pg_current_xact_id()
    AND ROW(t.org_id,t.workspace_id,t.harness,t.session_id,t.machine_id)=ROW(OLD.org_id,OLD.workspace_id,OLD.harness,OLD.session_id,OLD.machine_id)
    AND ROW(t.org_id,t.workspace_id,t.harness,t.session_id,t.machine_id)=ROW(NEW.org_id,NEW.workspace_id,NEW.harness,NEW.session_id,NEW.machine_id)
    AND t.old_manifest_key=OLD.manifest_key AND t.new_manifest_key=NEW.manifest_key
    AND t.storage_namespace_sha256=OLD.storage_namespace_sha256 AND t.storage_namespace_sha256=NEW.storage_namespace_sha256
    AND OLD.storage_provider='azure' AND NEW.storage_provider='azure' AND t.bucket=OLD.bucket AND t.bucket=NEW.bucket
    AND NEW.revision>OLD.revision AND OLD.deleted_at IS NULL AND NEW.deleted_at IS NULL) INTO v_move;
 END IF;
 IF OLD.storage_namespace_sha256 IS NOT NULL AND(
  ROW(OLD.org_id,OLD.workspace_id,OLD.harness,OLD.session_id,OLD.machine_id)
   IS DISTINCT FROM ROW(NEW.org_id,NEW.workspace_id,NEW.harness,NEW.session_id,NEW.machine_id)
  OR NOT v_move AND OLD.manifest_key IS DISTINCT FROM NEW.manifest_key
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
 IF NOT v_move AND ROW(OLD.org_id,OLD.workspace_id,OLD.harness,OLD.session_id,OLD.machine_id,OLD.storage_provider,OLD.bucket,OLD.manifest_key)
 IS DISTINCT FROM ROW(NEW.org_id,NEW.workspace_id,NEW.harness,NEW.session_id,NEW.machine_id,NEW.storage_provider,NEW.bucket,NEW.manifest_key) THEN
  NEW.storage_namespace_sha256:=NULL;
 END IF;
 RETURN NEW;
END $changed$;
CREATE FUNCTION sessions.ingest_publication_namespace_move(p_row jsonb,p_namespace_sha256 text,p_canonical text,p_canonical_machine text,p_prefix text)
RETURNS void LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $move$
DECLARE s sessions.session_index%ROWTYPE;v_old text[];v_new text[];v_root text;
 c_key constant text:='^(.*)/v1/ws=([^/]+)/m=([^/]+)/h=([^/]+)/d=(\d{4}/\d{2}/\d{2})/s=([^/]+)/(?:publications/[a-f0-9-]{36}/)?manifest\.json$';
BEGIN
 -- Called only by ingest_publication_publish (no grant). No existing row, the same key, or an unstamped row (which the
 -- qualified upsert and the trigger handle as before): nothing to admit here. The pointer writers' shared lock first,
 -- then the row lock, in the same order as sessions.upsert_session_index_azure (no lock-order inversion).
 PERFORM pg_advisory_xact_lock_shared(961996,50000);
 SELECT*INTO s FROM sessions.session_index x WHERE x.org_id=p_row->>'org_id' AND x.workspace_id=p_row->>'workspace_id'
  AND x.harness=p_row->>'harness' AND x.session_id=p_row->>'session_id' AND x.machine_id=p_row->>'machine_id' FOR UPDATE;
 IF NOT FOUND OR s.manifest_key=p_row->>'manifest_key' OR s.storage_namespace_sha256 IS NULL THEN RETURN;END IF;
 v_old:=regexp_match(s.manifest_key,c_key);v_new:=regexp_match(p_row->>'manifest_key',c_key);
 -- The trusted key root is <keyRoot>/<org> (the admitted head's prefix is <root>/upload-generations/g=<generation>).
 v_root:=(regexp_match(p_prefix,'^(.+)/upload-generations/g=[0-9a-f-]{36}$'))[1];
 -- Admitted only for: same physical PK (the lookup), namespace, provider and container; a live row; a strictly higher
 -- revision; unchanged non-null canonical aliases; both keys valid under that same root (the old one directly or under
 -- any of its generations) with identical identity segments (ws, m, h, d, s), so no locator component is lost.
 IF s.storage_namespace_sha256 IS DISTINCT FROM p_namespace_sha256 OR s.storage_provider IS DISTINCT FROM 'azure'
  OR p_row->>'storage_provider' IS DISTINCT FROM 'azure' OR s.bucket IS DISTINCT FROM p_row->>'bucket' OR s.deleted_at IS NOT NULL
  OR (p_row->>'revision')::bigint<=s.revision
  OR s.canonical_session_id IS NOT NULL AND s.canonical_session_id IS DISTINCT FROM p_canonical
  OR s.canonical_machine_id IS NOT NULL AND s.canonical_machine_id IS DISTINCT FROM p_canonical_machine
  OR v_root IS NULL OR right(v_root,length(s.org_id)+1) IS DISTINCT FROM '/'||s.org_id
  OR v_old IS NULL OR v_new IS NULL OR v_new[1] IS DISTINCT FROM p_prefix
  OR NOT(v_old[1]=v_root OR left(v_old[1],length(v_root)+22)=v_root||'/upload-generations/g='
   AND substr(v_old[1],length(v_root)+23)~'^[0-9a-f-]{36}$')
  OR v_old[2:6] IS DISTINCT FROM v_new[2:6]
  OR v_new[3] IS DISTINCT FROM s.machine_id OR v_new[4] IS DISTINCT FROM s.harness
  OR v_new[6] IS DISTINCT FROM s.session_id
 THEN RAISE EXCEPTION USING ERRCODE='RH013',MESSAGE='pointer: managed manifest move refused';END IF;
 INSERT INTO sessions.session_index_namespace_moves(org_id,workspace_id,harness,session_id,machine_id,old_manifest_key,new_manifest_key,bucket,storage_namespace_sha256)
 VALUES(s.org_id,s.workspace_id,s.harness,s.session_id,s.machine_id,s.manifest_key,p_row->>'manifest_key',s.bucket,p_namespace_sha256);
END $move$;
CREATE FUNCTION sessions.ingest_publication_prepare_images(p jsonb,p_namespace_sha256 text) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $prepare$
DECLARE a sessions.ingest_publication_attempts%ROWTYPE;i jsonb;h jsonb;v_parts text[];v_key text;v_sha text;v_raw text;v_row jsonb;v_index int;
 existing sessions.ingest_publication_images%ROWTYPE;v_bytes int;v_started timestamptz;
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 -- 062570: the target namespace is a separate argument from the trusted publisher's configured store, never
 -- read from p, images or pointerRow. NULL for s3/gcs; required (and only) for azure.
 IF p_namespace_sha256 IS NOT NULL AND p_namespace_sha256!~'^[0-9a-f]{64}$'
 THEN RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='publication: invalid target namespace';END IF;
 PERFORM sessions.ingest_exact_keys(p,ARRAY['attemptToken','leaseToken','images','generation']);
 PERFORM sessions.ingest_require_generation(p->>'generation');
 a:=sessions.ingest_publication_locked((p->>'attemptToken')::uuid,(p->>'leaseToken')::uuid,p->>'generation');
 IF jsonb_typeof(p->'images') IS DISTINCT FROM'array' OR jsonb_array_length(p->'images') NOT BETWEEN 1 AND 500 OR octet_length(p::text)>16777216
 THEN RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='publication: image plan bounds';END IF;
 FOR i IN SELECT value FROM jsonb_array_elements(p->'images') LOOP
  PERFORM sessions.ingest_exact_keys(i,ARRAY['groupIndex','manifestKey','manifestSha256','manifestBytes','rawSha256','startedAt','pointerRow']);
  v_index:=sessions.ingest_bounded(i->'groupIndex',0,499);
  SELECT value INTO h FROM jsonb_array_elements(a.head_snapshots) WHERE(value->>'groupIndex')::int=v_index;
  IF NOT FOUND THEN RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='publication: image outside admitted groups';END IF;
  v_key:=i->>'manifestKey';v_sha:=sessions.ingest_digest(i->'manifestSha256');v_raw:=sessions.ingest_digest(i->'rawSha256');
  v_bytes:=sessions.ingest_bounded(i->'manifestBytes',1,16777216);v_started:=(i->>'startedAt')::timestamptz;
  v_parts:=regexp_match(v_key,'^(.*)/v1/ws=([^/]+)/m=([^/]+)/h=([^/]+)/d=(\d{4}/\d{2}/\d{2})/s=([^/]+)/publications/([a-f0-9-]{36})/manifest\.json$');
  IF v_parts IS NULL OR v_parts[1] IS DISTINCT FROM h->>'prefix' OR v_parts[2] IS DISTINCT FROM h->>'physicalWorkspace'
   OR v_parts[3] IS DISTINCT FROM h->>'machineId' OR v_parts[4] IS DISTINCT FROM h->>'physicalSource'
   OR v_parts[5] IS DISTINCT FROM to_char(v_started AT TIME ZONE'UTC','YYYY/MM/DD')
   OR v_parts[6] IS DISTINCT FROM h->>'physicalSession' OR v_parts[7] IS DISTINCT FROM a.attempt_token::text
  THEN RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='publication: image namespace or attempt mismatch';END IF;
  v_row:=i->'pointerRow';
  PERFORM sessions.ingest_exact_keys(v_row,ARRAY['org_id','workspace_id','harness','session_id','machine_id','user_id','created_at','last_activity_at','event_count',
    'storage_provider','bucket','manifest_key','content_sha256','raw_bytes','chunk_count','raw_format','format_version','normalized_version','scrubbed',
    'manifest_etag','revision','trace_id','deleted_at']);
  IF v_row->>'org_id' IS DISTINCT FROM a.org_id OR v_row->>'workspace_id' IS DISTINCT FROM a.workspace_id
   OR v_row->>'user_id' IS DISTINCT FROM a.user_id OR v_row->>'harness' IS DISTINCT FROM h->>'physicalSource'
   OR v_row->>'session_id' IS DISTINCT FROM h->>'physicalSession' OR v_row->>'machine_id' IS DISTINCT FROM h->>'machineId'
   OR v_row->>'manifest_key' IS DISTINCT FROM v_key OR v_row->>'revision' IS DISTINCT FROM h->>'revision'
   OR v_row->>'content_sha256' IS DISTINCT FROM chr(92)||'x'||v_raw
   OR coalesce(v_row->>'storage_provider','') NOT IN('s3','gcs','azure')
   OR (v_row->>'storage_provider'='azure') IS DISTINCT FROM (p_namespace_sha256 IS NOT NULL) OR v_row->>'bucket' IS DISTINCT FROM a.frontier->>'target_bucket'
   OR v_row->>'raw_format' IS DISTINCT FROM'ndjson' OR v_row->>'scrubbed' IS DISTINCT FROM'true'
   OR v_row->>'deleted_at' IS NOT NULL OR v_row->>'manifest_etag' IS NOT NULL OR octet_length(v_row::text)>32768
  THEN RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='publication: pointer metadata differs from admitted image';END IF;
  -- Type/constraint casts are performed before any canonical pointer changes.
  PERFORM 1 FROM jsonb_populate_record(NULL::sessions.session_index,v_row)q;
  -- One attempt, one target: every image of it is bound to the same namespace (or none).
  IF EXISTS(SELECT 1 FROM sessions.ingest_publication_images x WHERE x.attempt_token=a.attempt_token
    AND x.target_namespace_sha256 IS DISTINCT FROM p_namespace_sha256)
  THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: immutable image plan changed';END IF;
  SELECT*INTO existing FROM sessions.ingest_publication_images WHERE attempt_token=a.attempt_token AND group_index=v_index FOR UPDATE;
  IF FOUND THEN
   IF ROW(existing.generation,existing.manifest_key,existing.manifest_sha256,existing.manifest_bytes,existing.raw_sha256,existing.pointer_revision,existing.pointer_row)
      IS DISTINCT FROM ROW((h->>'generation')::uuid,v_key,v_sha,v_bytes::bigint,v_raw,(h->>'revision')::bigint,v_row)
   THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: immutable image plan changed';END IF;
  ELSE
   INSERT INTO sessions.ingest_publication_images(attempt_token,group_index,generation,manifest_key,manifest_sha256,manifest_bytes,raw_sha256,
    pointer_revision,pointer_row,target_namespace_sha256)
   VALUES(a.attempt_token,v_index,(h->>'generation')::uuid,v_key,v_sha,v_bytes,v_raw,(h->>'revision')::bigint,v_row,p_namespace_sha256);
  END IF;
 END LOOP;
 UPDATE sessions.ingest_publication_attempts SET state='prepared' WHERE attempt_token=a.attempt_token;
 IF a.lease_until<=clock_timestamp() THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: prepare expired';END IF;
 RETURN jsonb_build_object('prepared',true);
END $prepare$;
CREATE OR REPLACE FUNCTION sessions.ingest_publication_prepare(p jsonb) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $prepare$
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 -- s3/gcs only: an azure image needs ingest_publication_prepare_azure's bound namespace (refused 22023 here).
 RETURN sessions.ingest_publication_prepare_images(p,NULL);
END $prepare$;
CREATE FUNCTION sessions.ingest_publication_prepare_azure(p jsonb,p_namespace_sha256 text) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $prepare$
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 IF p_namespace_sha256 IS NULL OR p_namespace_sha256!~'^[0-9a-f]{64}$'
 THEN RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='publication: invalid target namespace';END IF;
 RETURN sessions.ingest_publication_prepare_images(p,p_namespace_sha256);
END $prepare$;
CREATE OR REPLACE FUNCTION sessions.ingest_publication_publish(p jsonb) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $publish$
DECLARE a sessions.ingest_publication_attempts%ROWTYPE;v jsonb;i sessions.ingest_publication_images%ROWTYPE;message jsonb;
 v_messages jsonb;v_message_sha text;v_expected int;v_written int;v_actual int;v_notice_count int;v_row jsonb;v_applied boolean;v_result record;
BEGIN
 PERFORM sessions.ingest_require_role('bulls96_session_ingest');
 PERFORM sessions.ingest_exact_keys(p,ARRAY['attemptToken','leaseToken','messages','generation']);
 PERFORM sessions.ingest_require_generation(p->>'generation');
 v_messages:=p->'messages';
 IF jsonb_typeof(v_messages) IS DISTINCT FROM'array' OR jsonb_array_length(v_messages)>500 OR octet_length(p::text)>16777216
 THEN RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='publication: notification bounds';END IF;
 v_message_sha:=encode(sha256(convert_to(v_messages::text,'UTF8')),'hex');
 SELECT*INTO a FROM sessions.ingest_publication_attempts WHERE attempt_token=(p->>'attemptToken')::uuid;
 IF NOT FOUND OR a.lease_token IS DISTINCT FROM(p->>'leaseToken')::uuid OR a.schema_generation IS DISTINCT FROM p->>'generation'
 THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: unknown attempt';END IF;
 IF a.org_id IS NOT NULL THEN PERFORM sessions.ingest_org_admission_hold_check(a.org_id,'publication'); END IF; -- 062320 org admission hold
 IF a.state='published' THEN
  IF a.completion_sha256 IS DISTINCT FROM v_message_sha THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: completed request differs';END IF;
  RETURN jsonb_build_object('published',true,'replay',true,'images',jsonb_array_length(a.head_snapshots),
    'records',(SELECT count(DISTINCT x->>'record_id') FROM sessions.ingest_stage_intents s JOIN sessions.ingest_claim_attempts c ON c.claim_token=s.claim_token
      CROSS JOIN LATERAL jsonb_array_elements(c.records)x WHERE s.stage_token=a.stage_token AND a.accepted_ordinals@>to_jsonb((x->>'ord')::int)),
    'eligibleSessions',(SELECT count(*) FROM jsonb_array_elements(a.head_snapshots)h WHERE NOT(h->>'source'='_none' AND h->>'sessionId'='_origin')));
 END IF;
 -- Same lock as the existing complete canonical CH projector. Never wait
 -- for a remote read while holding a user fence or publication head lock.
 FOR v IN SELECT value FROM jsonb_array_elements(a.head_snapshots)
  WHERE NOT(value->>'source'='_none' AND value->>'sessionId'='_origin') ORDER BY value->>'physicalSource' COLLATE"C",value->>'sessionId' COLLATE"C"
 LOOP
  IF NOT pg_try_advisory_xact_lock(hashtextextended(concat_ws(chr(31),'96bulls:directory-events',a.org_id,a.workspace_id,v->>'physicalSource',v->>'sessionId'),0))
  THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: canonical projector busy';END IF;
 END LOOP;
 a:=sessions.ingest_publication_locked(a.attempt_token,a.lease_token,p->>'generation');
 PERFORM sessions.ingest_acquisition_publish_check(a.org_id,a.workspace_id,a.head_snapshots);
 IF sessions.ingest_publication_revision_snapshot(a.stage_token) IS DISTINCT FROM a.revision_snapshot
 THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: complete record maxima changed';END IF;
 SELECT count(*) INTO v_actual FROM sessions.ingest_publication_images WHERE attempt_token=a.attempt_token;
 IF v_actual<>jsonb_array_length(a.head_snapshots)
 THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: complete image set not prepared';END IF;
 SELECT count(*) INTO v_notice_count FROM jsonb_array_elements(a.head_snapshots)h WHERE NOT(h->>'source'='_none' AND h->>'sessionId'='_origin');
 IF jsonb_array_length(v_messages)<>v_notice_count OR
  (SELECT count(DISTINCT m#>>'{payload,key}')FROM jsonb_array_elements(v_messages)m)<>v_notice_count
 THEN RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='publication: notification set differs';END IF;
 -- All registered manifests must match the immutable prepared byte proof. A
 -- trusted bounded caller invokes this only after exact immutable PUT ACKs.
 IF EXISTS(SELECT 1 FROM sessions.ingest_publication_images x
  LEFT JOIN sessions.ingest_publication_objects o ON o.object_key=x.manifest_key
  WHERE x.attempt_token=a.attempt_token AND(o.object_key IS NULL OR o.generation<>x.generation OR o.sha256<>x.manifest_sha256
    OR o.bytes<>x.manifest_bytes OR o.kind<>'manifest' OR o.cleanup_state<>'live'))
 THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: manifest intent proof missing';END IF;
 -- A competing record owner/newer revision can win a unique-key wait after the
 -- preceding snapshot. Require every admitted highest record to actually apply;
 -- failure rolls back pointers/jobs/authority together.
 WITH admitted AS(
  SELECT x FROM sessions.ingest_stage_intents s JOIN sessions.ingest_claim_attempts c ON c.claim_token=s.claim_token
   CROSS JOIN LATERAL jsonb_array_elements(c.records)x
  WHERE s.stage_token=a.stage_token AND a.accepted_ordinals@>to_jsonb((x->>'ord')::int)
 ), highest AS(
  SELECT DISTINCT ON((x->>'record_id') COLLATE"C")x FROM admitted ORDER BY (x->>'record_id') COLLATE"C",(x->>'revision')::bigint DESC,(x->>'ord')::int
 )
 INSERT INTO sessions.ingest_record_revisions AS t(org_id,workspace_id,origin_id,record_id,revision,revision_id,digest,user_id,source,session_id)
 SELECT a.org_id,a.workspace_id,a.origin_id,x->>'record_id',(x->>'revision')::bigint,x->>'revision_id',x->>'digest',a.user_id,x->>'source',x->>'session_id' FROM highest
 ON CONFLICT(org_id,workspace_id,origin_id,record_id) DO UPDATE SET revision=excluded.revision,revision_id=excluded.revision_id,digest=excluded.digest,
  user_id=excluded.user_id,source=excluded.source,session_id=excluded.session_id,updated_at=clock_timestamp()
 WHERE t.user_id=excluded.user_id AND excluded.revision>t.revision;
 GET DIAGNOSTICS v_written=ROW_COUNT;
 SELECT count(DISTINCT x->>'record_id') INTO v_expected
 FROM sessions.ingest_stage_intents s JOIN sessions.ingest_claim_attempts c ON c.claim_token=s.claim_token
 CROSS JOIN LATERAL jsonb_array_elements(c.records)x WHERE s.stage_token=a.stage_token AND a.accepted_ordinals@>to_jsonb((x->>'ord')::int);
 IF v_written<>v_expected THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: admitted record lost its revision race';END IF;
 FOR v IN SELECT value FROM jsonb_array_elements(a.head_snapshots)ORDER BY value->>'physicalSource' COLLATE"C",value->>'physicalSession' COLLATE"C" LOOP
  SELECT*INTO STRICT i FROM sessions.ingest_publication_images WHERE attempt_token=a.attempt_token AND group_index=(v->>'groupIndex')::int;
  IF NOT(v->>'source'='_none' AND v->>'sessionId'='_origin') THEN
   SELECT value INTO message FROM jsonb_array_elements(v_messages) WHERE value#>>'{payload,key}'=i.manifest_key;
   IF NOT FOUND OR message->>'v' IS DISTINCT FROM'1' OR message->>'stage' IS DISTINCT FROM'object-landed'
    OR message#>>'{ctx,orgId}' IS DISTINCT FROM a.org_id OR message#>>'{ctx,workspaceId}' IS DISTINCT FROM v->>'physicalWorkspace'
    OR message#>>'{ctx,harness}' IS DISTINCT FROM v->>'physicalSource' OR message#>>'{ctx,sessionId}' IS DISTINCT FROM v->>'physicalSession'
    OR message#>>'{ctx,machineId}' IS DISTINCT FROM v->>'machineId' OR message#>>'{ctx,traceId}' IS DISTINCT FROM lower(i.pointer_row->>'trace_id')
    OR message->>'revision' IS DISTINCT FROM i.pointer_revision::text OR message#>>'{payload,revision}' IS DISTINCT FROM i.pointer_revision::text
    OR message#>>'{payload,kind}' IS DISTINCT FROM'manifest' OR message#>>'{payload,deleted}' IS NOT NULL
    OR (coalesce(message#>>'{payload,provider}','') NOT IN('s3','gcs','azure') OR message#>>'{payload,provider}' IS DISTINCT FROM i.pointer_row->>'storage_provider') OR message#>>'{payload,bucket}' IS DISTINCT FROM a.frontier->>'target_bucket'
    OR message#>>'{payload,scrubbed}' IS DISTINCT FROM'true'
    OR coalesce(message#>>'{payload,version}',message#>>'{payload,etag}','')=''
    OR octet_length(coalesce(message#>>'{payload,version}',message#>>'{payload,etag}'))>4096
    OR message->>'workKey' IS DISTINCT FROM i.manifest_key||'@'||coalesce(message#>>'{payload,version}',message#>>'{payload,etag}')
   THEN RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='publication: notification differs from current image';END IF;
  ELSE message:=NULL;END IF;
  UPDATE sessions.ingest_publication_generations SET state='live'WHERE generation=i.generation AND state IN('building','live');
  IF NOT FOUND THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: generation retired';END IF;
  UPDATE sessions.ingest_publication_heads SET current_key=i.manifest_key,current_raw_sha256=i.raw_sha256,pointer_revision=i.pointer_revision,
   state='live',base_pointer=NULL,row_version=row_version+1,build_attempt_token=NULL,build_lease_until=NULL
   WHERE org_id=a.org_id AND workspace_id=a.workspace_id AND user_id=a.user_id AND origin_id=a.origin_id
    AND source=v->>'source' AND session_id=v->>'sessionId' AND generation=i.generation AND row_version=(v->>'headVersion')::bigint
    AND acquisition_epoch=coalesce((v->>'acquisitionEpoch')::bigint,0);
  IF NOT FOUND THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: head CAS lost';END IF;
  IF message IS NOT NULL THEN
   v_row:=jsonb_set(i.pointer_row,'{manifest_etag}',to_jsonb(coalesce(message#>>'{payload,etag}',message#>>'{payload,version}')));
   IF i.pointer_row->>'storage_provider'='azure' THEN
    -- 062570: an azure image was bound to its target namespace at prepare (never from the message or pointerRow)
    -- and is written only through the qualified upsert. An image prepared before 062570 carries none: refused.
    IF i.target_namespace_sha256 IS NULL
    THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: azure image has no bound namespace';END IF;
    PERFORM sessions.ingest_publication_namespace_move(i.pointer_row,i.target_namespace_sha256,v->>'sessionId',v->>'machineId',v->>'prefix');
    SELECT*INTO v_result FROM sessions.upsert_session_index_azure(jsonb_build_array(v_row),i.target_namespace_sha256);
    DELETE FROM sessions.session_index_namespace_moves WHERE txid=pg_current_xact_id();
   ELSE
    SELECT*INTO v_result FROM sessions.upsert_session_index(jsonb_build_array(v_row));
   END IF;
   IF v_result.applied IS NOT TRUE THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: pointer CAS did not apply';END IF;
   UPDATE sessions.session_index SET canonical_session_id=v->>'sessionId',canonical_machine_id=v->>'machineId'
    WHERE org_id=a.org_id AND workspace_id=a.workspace_id AND harness=v->>'physicalSource' AND session_id=v->>'physicalSession'
     AND machine_id=v->>'machineId' AND manifest_key=i.manifest_key AND revision=i.pointer_revision;
   INSERT INTO sessions.pipeline_jobs(stage,work_key,trace_id,org_id,workspace_id,session_id,machine_id,message)
   VALUES('object-landed',message->>'workKey',(message#>>'{ctx,traceId}')::uuid,a.org_id,message#>>'{ctx,workspaceId}',
    message#>>'{ctx,sessionId}',message#>>'{ctx,machineId}',message);
  END IF;
 END LOOP;
 -- "erased" here is the existing buffer-outbox state: no active buffered copy.
 -- Canonical images already hold all admitted bytes;040510 cleans this retired
 -- source object via its persistent barrier, including ambiguous old writes.
 UPDATE sessions.ingest_buffer_outbox SET active_stage_token=NULL,state='erased',row_version=row_version+1
  WHERE org_id=a.org_id AND workspace_id=a.workspace_id AND origin_id=a.origin_id AND batch_id=a.batch_id
   AND active_stage_token=a.stage_token AND row_version=a.outbox_version;
 IF NOT FOUND THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: source outbox CAS lost';END IF;
 UPDATE sessions.ingest_stage_intents SET cleanup_state='retired',row_version=row_version+1,
  gc_lease_token=NULL,gc_lease_until=NULL,gc_lease_version=NULL,gc_keep_groups=NULL WHERE stage_token=a.stage_token;
 UPDATE sessions.ingest_publication_attempts SET state='published',published_at=clock_timestamp(),completion_sha256=v_message_sha WHERE attempt_token=a.attempt_token;
 PERFORM sessions.ingest_require_buffer_admission(a.org_id);
 IF a.lease_until<=clock_timestamp() OR (a.frontier->>'valid_until_epoch')::numeric<=extract(epoch FROM clock_timestamp())
 THEN RAISE EXCEPTION USING ERRCODE='40001',MESSAGE='publication: final acknowledgement expired';END IF;
 RETURN jsonb_build_object('published',true,'replay',false,'images',jsonb_array_length(a.head_snapshots),'records',v_written,'eligibleSessions',v_notice_count);
END $publish$;
REVOKE ALL ON FUNCTION sessions.ingest_publication_namespace_move(jsonb,text,text,text,text) FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,search_consumer_runtime;
REVOKE ALL ON FUNCTION sessions.ingest_publication_prepare_images(jsonb,text) FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,search_consumer_runtime;
REVOKE ALL ON FUNCTION sessions.ingest_publication_prepare_azure(jsonb,text) FROM PUBLIC,anon,authenticated,service_role,bulls96_session_ingest,search_consumer_runtime;
GRANT EXECUTE ON FUNCTION sessions.ingest_publication_prepare_azure(jsonb,text) TO bulls96_session_ingest;
