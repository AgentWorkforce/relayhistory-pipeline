-- Read-only phase2: bare NOLOGIN or approved LOGIN timeout profile.
-- Exact ingest RPC OIDs derive from the combined ACL manifest; no effective
-- table/column/sequence rights, including PUBLIC and PG17 MAINTAIN.
DO $verify$
DECLARE r pg_roles%ROWTYPE; m record;v record;v_mode text:=coalesce(current_setting('hoopdb.db_mode',true),'');
 v_allowed text[] := ARRAY[
 'sessions.canonical_project_events_claim_v1(jsonb)',
 'sessions.canonical_project_events_release_v1(jsonb)',
 'sessions.canonical_project_events_sent_v1(jsonb)',
 'sessions.ingest_acquire_slot(jsonb)',
 'sessions.ingest_babysitter_retention_register(jsonb)',
 'sessions.ingest_babysitter_retention_written(jsonb)',
 'sessions.ingest_buffer_gc_claim(jsonb)',
 'sessions.ingest_buffer_gc_finish(jsonb)',
 'sessions.ingest_buffer_gc_prepare(jsonb)',
 'sessions.ingest_buffer_gc_swap(jsonb)',
 'sessions.ingest_claim_batch(jsonb)',
 'sessions.ingest_claim_buffered_batch(jsonb)',
 'sessions.ingest_commit_batch(jsonb)',
 'sessions.ingest_commit_batch_session_created_v1(jsonb)',
 'sessions.ingest_commit_buffered_batch(jsonb)',
 'sessions.ingest_commit_revisions(jsonb)',
 'sessions.ingest_fanout_fence(jsonb)',
 'sessions.ingest_frozen_source_receipt(jsonb)',
 'sessions.ingest_frozen_source_witness(jsonb)',
 'sessions.ingest_history_inventory_claim(jsonb)',
 'sessions.ingest_history_inventory_finish(jsonb)',
 'sessions.ingest_history_inventory_heartbeat(jsonb)',
 'sessions.ingest_history_inventory_page(jsonb)',
 'sessions.ingest_history_inventory_refs(jsonb)',
 'sessions.ingest_history_mask_get(jsonb)',
 'sessions.ingest_history_mask_register(jsonb)',
 'sessions.ingest_history_plan_carriers_page(jsonb)',
 'sessions.ingest_history_plan_claim(jsonb)',
 'sessions.ingest_history_plan_heartbeat(jsonb)',
 'sessions.ingest_history_plan_refs_page(jsonb)',
 'sessions.ingest_history_scope_begin(jsonb)',
 'sessions.ingest_history_scope_build_keys(jsonb)',
 'sessions.ingest_history_scope_capture(jsonb)',
 'sessions.ingest_history_scope_install(jsonb)',
 'sessions.ingest_operator_erase_receipt(text,text,text,text)',
 'sessions.ingest_operator_runtime_authorize(text,text,text,text,uuid)',
 'sessions.ingest_operator_runtime_authorize_azure(text,text,text,text,uuid,text,text)',
 'sessions.ingest_operator_runtime_begin(text,text,text,text,text,text,text,text,text,text)',
 'sessions.ingest_operator_runtime_begin_azure(text,text,text,text,text,text,text,text,text,text,text)',
 'sessions.ingest_operator_runtime_next(uuid)',
 'sessions.ingest_operator_runtime_next_azure(uuid,text,text,text,text)',
 'sessions.ingest_operator_runtime_purge(text,text,text,text,uuid)',
 'sessions.ingest_operator_runtime_purge_azure(text,text,text,text,uuid,text,text)',
 'sessions.ingest_operator_runtime_record_unverified(text,text,text,text,uuid,boolean)',
 'sessions.ingest_operator_runtime_record_unverified_azure(text,text,text,text,uuid,text,text,boolean)',
 'sessions.ingest_operator_runtime_release(text,text,text,text,uuid)',
 'sessions.ingest_operator_runtime_release_azure(text,text,text,text,uuid,text,text)',
 'sessions.ingest_operator_runtime_step(text,text,text,text,uuid,text,text,bigint,text)',
 'sessions.ingest_operator_runtime_step_azure(text,text,text,text,uuid,text,text,bigint,text,text,text)',
 'sessions.ingest_operator_runtime_write_begin(jsonb)',
 'sessions.ingest_operator_runtime_write_failed(text,text,uuid)',
 'sessions.ingest_operator_runtime_write_finish(text,text,uuid)',
 'sessions.ingest_operator_sweep_authorize(text,text,text,text,integer,uuid)',
 'sessions.ingest_operator_sweep_claim(uuid,text,text)',
 'sessions.ingest_operator_sweep_settle(text,text,text,text,integer,uuid,text,bigint,text)',
 'sessions.ingest_origin_claim_buffered_batch(jsonb)',
 'sessions.ingest_origin_commit_buffered_batch(jsonb)',
 'sessions.ingest_origin_prepare_buffer_stage(jsonb)',
 'sessions.ingest_owner_erase_begin(text,text,text,text,text,text,text,text,text)',
 'sessions.ingest_owner_erase_begin_azure(text,text,text,text,text,text,text,text,text,text)',
 'sessions.ingest_owner_erase_capability(boolean)',
 'sessions.ingest_owner_erase_receipt(text,text,text,text,text)',
 'sessions.ingest_prepare_buffer_stage(jsonb)',
 'sessions.ingest_privacy_authority_begin(jsonb)',
 'sessions.ingest_privacy_authority_complete(jsonb)',
 'sessions.ingest_publication_abandon(jsonb)',
 'sessions.ingest_publication_candidates(jsonb)',
 'sessions.ingest_publication_claim(jsonb)',
 'sessions.ingest_publication_claim_origin(jsonb,text,text)',
 'sessions.ingest_publication_defer(jsonb)',
 'sessions.ingest_publication_gc_claim(jsonb)',
 'sessions.ingest_publication_gc_claim_origin(jsonb,text,text)',
 'sessions.ingest_publication_gc_finish(jsonb)',
 'sessions.ingest_publication_gc_finish_origin(jsonb,text,text)',
 'sessions.ingest_publication_heartbeat(jsonb)',
 'sessions.ingest_publication_prepare(jsonb)',
 'sessions.ingest_publication_prepare_azure(jsonb,text)',
 'sessions.ingest_publication_prepare_origin(jsonb,text,text)',
 'sessions.ingest_publication_publish(jsonb)',
 'sessions.ingest_publication_register_objects(jsonb)',
 'sessions.ingest_publication_register_objects_origin(jsonb,text,text)',
 'sessions.ingest_release_slot(jsonb)',
 'sessions.ingest_reset_uploaded_sessions(jsonb)',
 'sessions.ingest_selfhost_set_session_uploads(jsonb)',
 'sessions.ingest_set_session_uploads(jsonb)',
 'sessions.ingest_source_control_begin(jsonb)',
 'sessions.ingest_source_control_complete(jsonb)',
 'sessions.ingest_turn_capability(jsonb)',
 'sessions.ingest_turn_register(jsonb)',
 'sessions.operator_erase_admission_v1(boolean)',
 'sessions.operator_erase_install_mode_v1()',
 'sessions.operator_erase_worker_history_v1()',
 'sessions.relayfacts_evidence_erase_session_azure_v1(text,text,text,text,uuid,text,text)',
 'sessions.relayfacts_evidence_erase_session_v1(text,text,text,text,uuid)',
 'sessions.session_created_v1_claim(jsonb)',
 'sessions.session_created_v1_live_start(jsonb)',
 'sessions.session_created_v1_prepare(jsonb)',
 'sessions.session_created_v1_s3_pending(jsonb)',
 'sessions.session_created_v1_s3_resolve(jsonb)',
 'sessions.session_created_v1_settle(jsonb)',
 'sessions.session_history_capture(jsonb)',
 'sessions.session_history_large_job(jsonb)',
 'sessions.session_history_mask_page(jsonb)',
 'sessions.session_history_register_artifact(jsonb)',
 'sessions.session_history_register_object(jsonb)',
 'sessions.session_history_replay_descriptor(jsonb)',
 'sessions.session_history_replay_publish(jsonb)',
 'sessions.session_history_source_lock(jsonb)',
 'sessions.session_history_state_publish(jsonb)',
 'sessions.session_history_summary_get(jsonb)',
 'sessions.session_history_summary_publish(jsonb)',
 'sessions.upload_consent_apply_v1(text,text,text,jsonb,boolean,bigint)',
 'sessions.upload_consent_snapshot_v1(text,text,text,text,jsonb,bigint)'
 ]::text[];
 v_oids oid[];
 v_table text:='SELECT,INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER'||
  CASE WHEN current_setting('server_version_num')::int>=170000 THEN ',MAINTAIN' ELSE '' END;
BEGIN
 -- Allowed only after 062020. The same verifier must pass before that migration
 -- and again after its guarded rollback.
 v_allowed:=array(SELECT fn FROM unnest(v_allowed) fn
  WHERE to_regprocedure(fn) IS NOT NULL OR fn NOT IN(
   'sessions.ingest_turn_capability(jsonb)','sessions.ingest_turn_register(jsonb)'));
 -- Allowed, not required: the verifier also passes before 20261105043910 is applied.
 v_allowed:=array_remove(v_allowed,CASE WHEN to_regprocedure('sessions.ingest_selfhost_set_session_uploads(jsonb)') IS NULL THEN 'sessions.ingest_selfhost_set_session_uploads(jsonb)' END);
 -- Allowed, not required: the operator erase entry points (before 20261105050000 is applied).
 v_allowed:=array(SELECT fn FROM unnest(v_allowed) fn WHERE to_regprocedure(fn) IS NOT NULL OR fn NOT LIKE 'sessions.ingest\_operator\_erase\_%');
 -- Allowed, not required: the operator erase install mode, unverified outcome and sweep entry points (before
 -- 20261208030000 is applied, and after its guarded rollback).
 v_allowed:=array(SELECT fn FROM unnest(v_allowed) fn WHERE to_regprocedure(fn) IS NOT NULL OR (fn NOT LIKE 'sessions.operator\_erase\_%'
  AND fn NOT LIKE 'sessions.ingest\_operator\_sweep\_%' AND fn NOT LIKE 'sessions.ingest\_operator\_runtime\_record\_unverified%'));
 -- Allowed, not required: the upload consent entry points (before 20261105057010 is applied).
 v_allowed:=array(SELECT fn FROM unnest(v_allowed) fn WHERE to_regprocedure(fn) IS NOT NULL OR fn NOT LIKE 'sessions.upload\_consent\_%');
 -- Allowed, not required: the origin-scoped buffered entry points (before 20261105062010 is applied, and after
 -- its guarded rollback).
 v_allowed:=array(SELECT fn FROM unnest(v_allowed) fn WHERE to_regprocedure(fn) IS NOT NULL OR fn NOT LIKE 'sessions.ingest\_origin\_%');
 -- Allowed, not required: the decision-records erase entry point (before 20261105062090 is applied, and after
 -- its guarded rollback).
 v_allowed:=array(SELECT fn FROM unnest(v_allowed) fn WHERE to_regprocedure(fn) IS NOT NULL OR fn NOT LIKE 'sessions.relayfacts\_evidence\_%');
 -- Allowed, not required: the namespace-bound Azure prepare (before 20261205174328 is applied, and after its guarded
 -- rollback).
 v_allowed:=array(SELECT fn FROM unnest(v_allowed) fn WHERE to_regprocedure(fn) IS NOT NULL OR fn<>'sessions.ingest_publication_prepare_azure(jsonb,text)');
 -- Origin-qualified publication RPCs become mandatory exactly with the 174329 origin table.
 IF to_regclass('sessions.ingest_publication_generation_origins') IS NULL THEN
  v_allowed:=array(SELECT fn FROM unnest(v_allowed) fn WHERE fn !~ '^sessions[.]ingest_publication_(claim|prepare|register_objects|gc_claim|gc_finish)_origin[(]');
 END IF;
 -- The Azure runtime RPCs arrive at 174327, much later than the generic
 -- runtime's 050020 tables. The run's namespace column follows the Azure
 -- RPCs through both installation and guarded rollback; their absence is
 -- not optional once that boundary is installed.
 IF NOT EXISTS(SELECT 1 FROM pg_attribute
   WHERE attrelid=to_regclass('sessions.session_erasure_runs')
    AND attname='storage_namespace_sha256' AND attnum>0 AND NOT attisdropped) THEN
  v_allowed:=array(SELECT fn FROM unnest(v_allowed) fn
   WHERE fn NOT LIKE 'sessions.ingest\_operator\_runtime\_%\_azure(%');
 END IF;
 -- Generic runtime RPCs are required once their 050020 table is installed.
 IF to_regclass('sessions.session_erasure_writes') IS NULL THEN
  v_allowed:=array(SELECT fn FROM unnest(v_allowed) fn WHERE fn NOT LIKE 'sessions.ingest\_operator\_runtime\_%');
 END IF;
 -- The owner erase entries arrive with their binding table (20261211001000) and leave with its guarded rollback:
 -- required exactly while that table is installed, never before it or after it.
 IF to_regclass('sessions.session_erasure_owner_bindings') IS NULL THEN
  v_allowed:=array(SELECT fn FROM unnest(v_allowed) fn WHERE fn NOT LIKE 'sessions.ingest\_owner\_erase\_%');
 END IF;
 -- The session.created.v1 entries arrive with their outbox (20261223120000) and leave with its guarded rollback:
 -- required exactly while that table is installed.
 IF to_regclass('sessions.session_created_v1_intents') IS NULL THEN
  v_allowed:=array(SELECT fn FROM unnest(v_allowed) fn WHERE fn NOT LIKE 'sessions.session\_created\_v1\_%'
   AND fn <> 'sessions.ingest_commit_batch_session_created_v1(jsonb)');
 END IF;
 SELECT array_agg(to_regprocedure(fn)::oid) INTO v_oids FROM unnest(v_allowed) fn;
 IF cardinality(v_oids)<>cardinality(v_allowed) OR array_position(v_oids,NULL) IS NOT NULL
 THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='session ingest RPC missing';END IF;
 SELECT * INTO r FROM pg_roles WHERE rolname='bulls96_session_ingest';
 IF NOT FOUND OR r.rolinherit OR r.rolsuper OR r.rolcreaterole OR r.rolcreatedb OR r.rolreplication OR r.rolbypassrls
 THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='session ingest role attributes differ';END IF;
 IF EXISTS(SELECT 1 FROM pg_auth_members WHERE member=r.oid) OR
    EXISTS(SELECT 1 FROM pg_db_role_setting WHERE setrole=r.oid AND setdatabase<>0)
 THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='session ingest role membership or settings differ';END IF;
 IF r.rolcanlogin THEN
  IF coalesce((SELECT array_agg(x ORDER BY x) FROM unnest(r.rolconfig)x),'{}') IS DISTINCT FROM
    ARRAY['idle_in_transaction_session_timeout=10s','lock_timeout=2s','statement_timeout=5s']::text[]
  THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='session ingest LOGIN timeout profile differs';END IF;
 ELSIF coalesce(cardinality(r.rolconfig),0)<>0 THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='session ingest bare-role settings differ';
 END IF;
 IF current_setting('server_version_num')::int>=160000 THEN
  FOR m IN EXECUTE 'SELECT u.rolname,u.rolinherit,u.rolcanlogin,u.rolsuper,u.rolcreaterole,u.rolcreatedb,u.rolreplication,u.rolbypassrls,g.rolname AS grantor,g.rolsuper AS grantor_super,a.admin_option,a.inherit_option,a.set_option FROM pg_auth_members a JOIN pg_roles u ON u.oid=a.member JOIN pg_roles g ON g.oid=a.grantor WHERE a.roleid=$1' USING r.oid LOOP
   IF v_mode='supabase' AND m.rolname='postgres' AND m.grantor='supabase_admin' AND m.grantor_super AND m.admin_option AND NOT m.inherit_option AND NOT m.set_option THEN NULL;
   ELSE RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='session ingest has an unexpected member';END IF;
  END LOOP;
 ELSE
  IF EXISTS(SELECT 1 FROM pg_auth_members WHERE roleid=r.oid)
  THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='session ingest has an unexpected member';END IF;
 END IF;
 IF NOT has_schema_privilege(r.oid,'sessions','USAGE') OR has_schema_privilege(r.oid,'sessions','CREATE')
 THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='session ingest schema privileges differ';END IF;
 FOR v IN SELECT c.oid,c.relkind FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='sessions' LOOP
  IF v.relkind IN('r','p','v','m','f') AND
   (has_table_privilege(r.oid,v.oid,v_table) OR has_any_column_privilege(r.oid,v.oid,'SELECT,INSERT,UPDATE,REFERENCES'))
  THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('session ingest: privilege on %s',v.oid::regclass);END IF;
  IF v.relkind='S' AND has_sequence_privilege(r.oid,v.oid,'USAGE,SELECT,UPDATE')
  THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='session ingest has effective sequence privilege';END IF;
 END LOOP;
 FOR v IN SELECT p.oid,p.oid::regprocedure::text AS fn,p.prosecdef FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname='sessions' LOOP
  IF has_function_privilege(r.oid,v.oid,'EXECUTE') IS DISTINCT FROM (v.oid=ANY(v_oids))
  THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('session ingest: unexpected EXECUTE on %s',v.oid::regprocedure);END IF;
  IF v.oid=ANY(v_oids) AND NOT v.prosecdef
  THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='session ingest RPC is not SECURITY DEFINER';END IF;
 END LOOP;
 IF (SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname='sessions' AND p.oid=ANY(v_oids))<>cardinality(v_allowed)
 THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='session ingest RPC missing';END IF;
END $verify$;
