-- Supabase-only, transactional, mode-bound bootstrap: the reviewed `sessions` function
-- boundary event trigger (HOOPDB_FUNCTION_BOUNDARY_MODE=event-trigger).
--
-- Why: on Supabase the migration owner is `postgres`, and its GLOBAL function default
-- (ALTER DEFAULT PRIVILEGES FOR ROLE postgres ...) would reach every schema of the
-- project (#98). This trigger is scoped to schema `sessions` by NAME at fire time
-- (`sessions` may not exist yet when it is installed) and changes no default privilege.
--
-- What the trigger does, on ddl_command_end for the tags below:
--   - every routine CREATEd in `sessions` by the command: REVOKE ALL ... FROM PUBLIC. The
--     range/multirange constructors of a CREATE TYPE ... AS RANGE in `sessions` are
--     checked too; PostgreSQL makes the bootstrap superuser their owner, so the owner
--     check aborts that command (otherwise their PUBLIC EXECUTE would make every later
--     function GRANT in the database fail);
--   - then, for every `sessions` routine the command touched (and for every `sessions`
--     routine after a function GRANT/REVOKE, an extension or schema change), it ABORTS
--     the command (42501) when:
--       * the owner is not the trigger function's owner (the migration owner);
--       * an ACL entry is outside the frozen manifest for that signature (embedded
--         below, equal to src/hoopdb/sessions-function-acl.json), or outside owner-only
--         EXECUTE for a signature the manifest does not list; PUBLIC is never allowed.
--         The runtime role written into the function body may also hold EXECUTE
--         on the frozen runtime application functions (RUNTIME_APPLICATION_FUNCTIONS,
--         granted by the migrator, #116);
--       * it is SECURITY DEFINER but not in the frozen SECURITY DEFINER list;
--   - after ALTER DEFAULT PRIVILEGES: aborts when a function default scoped to
--     `sessions` grants anyone but its own role.
--   Entries are checked as a subset of the manifest while migrations run; the migrator
--   checks exact equality with the manifest after every non-local migrate, inside its
--   validation transaction (function_acl_drift), and the live gate keeps refusing any
--   PUBLIC-executable `sessions` function.
-- The function is SECURITY INVOKER with a pinned search_path: it runs as the user who
-- issued the DDL, so it can only revoke what that user owns, and it raises otherwise.
--
-- Supabase (supautils, https://github.com/supabase/supautils, "Non-Superuser Event
-- Triggers" and "Privileged Role"; https://supabase.com/docs/guides/database/postgres/event-triggers):
--   - `postgres` (the privileged role) can CREATE EVENT TRIGGER; supautils creates it as
--     the superuser and then changes its ownership to the privileged role, so the gate
--     expects evtowner = the migration owner (postgres) and fails closed otherwise;
--   - triggers created by the privileged role are SKIPPED for superusers and for
--     reserved roles: DDL run as supabase_admin is not covered. That matches the platform
--     trust root (SUPABASE_PLATFORM_SUPERUSERS); any other role able to CREATE in
--     `sessions` still needs its own exact function default (the migrator gate);
--   - privileged-role triggers do not fire for CREATE EXTENSION (supautils issue 123):
--     the migrator's post-migrate ACL manifest check and the live gate remain.
--   In those skipped cases (superusers, reserved roles, CREATE EXTENSION) only the live
--   gate (PUBLIC or the runtime role) and the next migrate's checks catch a bad ACL.
--   Whether supautils permits CREATE EVENT TRIGGER on the project is NOT OBSERVED.
-- The trigger is ENABLE ALWAYS ('A'): an 'O' trigger is skipped in replica mode
-- (session_replication_role = replica). An owner (or superuser) could still ALTER
-- EVENT TRIGGER ... DISABLE; the next migrate's gate refuses, and the live gate keeps
-- refusing PUBLIC-executable functions.
-- On plain PostgreSQL a non-superuser cannot CREATE EVENT TRIGGER: this script then
-- fails closed (55000, nothing created, the transaction rolls back).
--
-- Idempotent: an existing trigger of this name must already match exactly (event, tags,
-- function, enabled ALWAYS); otherwise it refuses and an operator decides. Never run it outside
-- Supabase: selfhosted, cloudsql and local use global-default-revoke or nothing.
--
-- Run as postgres, after hoopdb_runtime_role_supabase.sql, before migrate:
--   psql -v ON_ERROR_STOP=1 -X -v runtime_role=bulls96_runtime -d <the HoopDb database> \
--     -f supabase/bootstrap/hoopdb_sessions_function_boundary_supabase.sql
\set ON_ERROR_STOP 1
BEGIN;
SELECT set_config('hoopdb.db_mode', 'supabase', true),
       set_config('hoopdb.boundary_runtime_role', :'runtime_role', true);
DO $preflight$
BEGIN
  IF current_setting('hoopdb.db_mode', true) IS DISTINCT FROM 'supabase' THEN
    RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'sessions function boundary bootstrap: supabase mode only';
  END IF;
  IF to_regnamespace('hoopdb_boundary') IS NOT NULL
     AND (SELECT nspowner FROM pg_namespace WHERE nspname = 'hoopdb_boundary') <> (SELECT oid FROM pg_roles WHERE rolname = current_user) THEN
    RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'sessions function boundary bootstrap: schema hoopdb_boundary exists and is not owned by the current user';
  END IF;
END
$preflight$;
CREATE SCHEMA IF NOT EXISTS hoopdb_boundary;
REVOKE ALL ON SCHEMA hoopdb_boundary FROM PUBLIC;
DO $settings$
DECLARE
  v_role text := current_setting('hoopdb.boundary_runtime_role');
  v_have text;
BEGIN
  IF v_role !~ '^[a-z_][a-z0-9_]{0,62}$' THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'sessions function boundary bootstrap: runtime_role must be a role name';
  END IF;
  SELECT substring(p.prosrc FROM 'v_runtime text := ''([a-z0-9_]+)'';') INTO v_have
    FROM pg_proc p
   WHERE p.oid = to_regprocedure('hoopdb_boundary.sessions_function_boundary()');
  IF v_have IS NOT NULL AND v_have <> v_role THEN
    RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = format('sessions function boundary bootstrap: the trigger already names runtime role %s; an operator must decide', v_have);
  END IF;
END
$settings$;
-- The function is created from the reviewed body below with the runtime role written
-- into it as a literal (the only variable part; the gate normalizes it back and checks
-- the frozen sha256). A function-level SET of a custom parameter would need superuser.
DO $install_fn$
DECLARE
  v_role text := current_setting('hoopdb.boundary_runtime_role');
  v_body text := $boundary$
DECLARE
  v_ns oid := to_regnamespace('sessions');
  v_owner oid;
  v_manifest jsonb := $manifest${"sessions.aa_session_directory_hide_turn_only()":["<owner>:EXECUTE"],"sessions.ack_session_brief_documents(uuid,jsonb)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.analysis_read_v1(text,text)":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.analysis_request_json_v1(sessions.session_analysis_requests_v2)":["<owner>:EXECUTE"],"sessions.analysis_request_v1(text,text,text,text)":["<owner>:EXECUTE","bulls96_analysis_admit:EXECUTE"],"sessions.applied_repo_evidence(jsonb,jsonb)":["<owner>:EXECUTE","service_role:EXECUTE","search_consumer_runtime:EXECUTE"],"sessions.archive_search_stage_v1()":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.auth_session_resolve(text,timestamp with time zone,timestamp with time zone)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.auth_session_verify(text,timestamp with time zone)":["<owner>:EXECUTE","session_token_verifier:EXECUTE"],"sessions.auth_sessions_mirror(jsonb)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.babysitter_evidence_fenced(text,text,text,text,text,text,bigint,bigint)":["<owner>:EXECUTE"],"sessions.babysitter_evidence_page_for(text,jsonb)":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.babysitter_retention_audit_guard()":["<owner>:EXECUTE"],"sessions.babysitter_retention_bucket_hour(text)":["<owner>:EXECUTE"],"sessions.babysitter_retention_configure(jsonb)":["<owner>:EXECUTE"],"sessions.babysitter_retention_due_reason(sessions.babysitter_retention_objects)":["<owner>:EXECUTE"],"sessions.babysitter_retention_fenced(sessions.babysitter_retention_objects)":["<owner>:EXECUTE"],"sessions.backfill_session_brief_documents(integer)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.buffered_search_feed_advance(jsonb)":["<owner>:EXECUTE","buffered_search_feed_runtime:EXECUTE"],"sessions.buffered_search_feed_page(jsonb)":["<owner>:EXECUTE","buffered_search_feed_runtime:EXECUTE"],"sessions.buffered_search_feed_stage(jsonb)":["<owner>:EXECUTE","buffered_search_feed_runtime:EXECUTE"],"sessions.buffered_search_gate_for(text,text,text,text,text,text,text,text,boolean,text,jsonb)":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.buffered_session_stages_for(text,text,text,text,text,text,text,text,boolean,text)":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.buffered_session_stages_for_target(text,text,text,text,text,text,text,text,boolean,text)":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.buffered_session_stages_for_target_paged(text,text,text,text,text,text,text,text,boolean,text,jsonb,integer)":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.buffered_sessions_for(text,timestamp with time zone,text,text,integer,text,text,text,text,text,boolean,text)":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.buffered_turn_sources_for(text,text,text,text,text,text,boolean,text,text)":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.canonical_feature_changed(jsonb,jsonb,jsonb,jsonb,jsonb)":["<owner>:EXECUTE"],"sessions.canonical_feature_document_finish(bigint,jsonb,text,text,text,text,text)":["<owner>:EXECUTE","bulls96_canonical_feature_producer:EXECUTE"],"sessions.canonical_feature_image_key(jsonb,text)":["<owner>:EXECUTE"],"sessions.canonical_feature_journal_seed(bigint,text)":["<owner>:EXECUTE"],"sessions.canonical_feature_page_ack_fence()":["<owner>:EXECUTE"],"sessions.canonical_feature_pointer_set_valid(jsonb)":["<owner>:EXECUTE"],"sessions.canonical_feature_source_valid(jsonb)":["<owner>:EXECUTE"],"sessions.canonical_project_event_ack_v1(jsonb)":["<owner>:EXECUTE","bulls96_project_events:EXECUTE"],"sessions.canonical_project_event_is_current(sessions.canonical_project_events,text,boolean)":["<owner>:EXECUTE"],"sessions.canonical_project_event_json(sessions.canonical_project_events)":["<owner>:EXECUTE"],"sessions.canonical_project_event_read_v1(jsonb)":["<owner>:EXECUTE","bulls96_project_events:EXECUTE"],"sessions.canonical_project_events_claim_v1(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.canonical_project_events_guard(jsonb,boolean)":["<owner>:EXECUTE"],"sessions.canonical_project_events_journal_changed()":["<owner>:EXECUTE"],"sessions.canonical_project_events_pending_v1(jsonb)":["<owner>:EXECUTE","bulls96_project_events:EXECUTE"],"sessions.canonical_project_events_release_v1(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.canonical_project_events_sent_v1(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.canonical_remote(text)":["<owner>:EXECUTE","service_role:EXECUTE","search_consumer_runtime:EXECUTE"],"sessions.capture_session_replay_pages(text,text,text,text)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.claim_search_feature_copy(text,text,text,uuid)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.claim_search_jobs_v1(integer)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.claim_search_probe_v1()":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.claim_session_analysis_cache()":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.claim_session_brief_documents(uuid,integer)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.claim_session_large_read(uuid,integer)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.claimless_window_activations_append_only()":["<owner>:EXECUTE"],"sessions.clean_root_commit(text)":["<owner>:EXECUTE","service_role:EXECUTE","search_consumer_runtime:EXECUTE"],"sessions.commit_search_feature_copy(text,text,uuid,bigint,text,jsonb,timestamp with time zone)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.coordination_advisor_analysis_revisions_v1(text,text,jsonb)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.coordination_advisor_dirty_backstop_v1(text[],text,text,integer)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.coordination_advisor_dirty_claim_v1(text[],integer)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.coordination_advisor_dirty_finish_v1(text,text,uuid,uuid,boolean)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.coordination_advisor_dirty_mark_v1(text,text)":["<owner>:EXECUTE","service_role:EXECUTE","search_consumer_runtime:EXECUTE"],"sessions.coordination_advisor_output_facts_v1(text,text,timestamp with time zone,timestamp with time zone,text,integer)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.coordination_advisor_usage_facts_v1(text,text,timestamp with time zone,timestamp with time zone,text,integer)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.coordination_advisor_write_facts_v1(text,text,timestamp with time zone,timestamp with time zone,text,integer)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.coordination_advisories_ack_v1(text,text,text,text,text)":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.coordination_advisories_ack_v2(text,text,text,text,text,uuid)":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.coordination_advisories_mark_delivered_v1(text,text,text,text,text)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.coordination_advisories_pending_for_v1(text,text,text,text)":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.coordination_advisories_pending_for_v2(text,text,text,text,integer)":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.coordination_advisories_pending_for_v3(text,text,text,text,integer)":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.coordination_advisories_recent_v1(text,text,timestamp with time zone)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.coordination_advisories_sweep_v1()":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.coordination_advisories_upsert_v1(text,text,jsonb)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.coordination_advisories_upsert_v2(text,text,jsonb)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.coordination_output_facts_for(text,timestamp with time zone,timestamp with time zone,text,integer)":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.coordination_write_facts_for(text,timestamp with time zone,timestamp with time zone,text,integer)":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.digest_narrative_read(text,date,text,text)":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.digest_narrative_scope_workspace(text)":["<owner>:EXECUTE"],"sessions.digest_narrative_upsert(text,text,date,text,text,text,text,text,timestamp with time zone)":["<owner>:EXECUTE","bulls96_digest_narrative:EXECUTE"],"sessions.discover_session_large_reads()":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.enqueue_managed_search_wake_v1(jsonb,uuid)":["<owner>:EXECUTE"],"sessions.enqueue_session_analysis_cache(text,text,text,text)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.enqueue_session_large_read(text,text,text,text)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.finish_canonical_copy(bigint,jsonb,text,text,text,text)":["<owner>:EXECUTE","bulls96_canonical_feature_producer:EXECUTE"],"sessions.finish_search_feature_copy(text,text,uuid,bigint,text,text)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.finish_session_analysis_cache(text,text,text,text,bigint,text,uuid,text)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.guard_managed_search_truncate_v1()":["<owner>:EXECUTE"],"sessions.guard_managed_search_wake_v1()":["<owner>:EXECUTE"],"sessions.heartbeat_search_feature_copy(text,text,uuid,bigint)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.heartbeat_session_analysis_cache(text,text,text,text,bigint,text,uuid)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.heartbeat_session_large_read(text,text,text,text,uuid)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.ingest_acquire_slot(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_acquisition_admit(text,text,text,text,jsonb,jsonb,jsonb)":["<owner>:EXECUTE"],"sessions.ingest_acquisition_control_lock(text,text,text,text)":["<owner>:EXECUTE"],"sessions.ingest_acquisition_enroll_begin(jsonb)":["<owner>:EXECUTE"],"sessions.ingest_acquisition_enroll_complete(jsonb)":["<owner>:EXECUTE"],"sessions.ingest_acquisition_fenced(text,text,jsonb,jsonb,text)":["<owner>:EXECUTE"],"sessions.ingest_acquisition_fields(text)":["<owner>:EXECUTE"],"sessions.ingest_acquisition_gate()":["<owner>:EXECUTE"],"sessions.ingest_acquisition_grant_hash(text,text,text,text,text,text)":["<owner>:EXECUTE"],"sessions.ingest_acquisition_hooks_live()":["<owner>:EXECUTE"],"sessions.ingest_acquisition_install(jsonb)":["<owner>:EXECUTE","bulls96_acquisition_installer:EXECUTE"],"sessions.ingest_acquisition_lock(text,text,jsonb,boolean)":["<owner>:EXECUTE"],"sessions.ingest_acquisition_lock_key(text,text,text,text,text)":["<owner>:EXECUTE"],"sessions.ingest_acquisition_operation_lock(uuid,uuid)":["<owner>:EXECUTE"],"sessions.ingest_acquisition_pointer_owner(text,text,text,text)":["<owner>:EXECUTE"],"sessions.ingest_acquisition_publication_epoch(text,text,text,text,jsonb)":["<owner>:EXECUTE"],"sessions.ingest_acquisition_publish_check(text,text,jsonb)":["<owner>:EXECUTE"],"sessions.ingest_acquisition_rebind_origin(jsonb)":["<owner>:EXECUTE","bulls96_acquisition_installer:EXECUTE"],"sessions.ingest_acquisition_refuse(jsonb)":["<owner>:EXECUTE"],"sessions.ingest_acquisition_replay(uuid,text,text)":["<owner>:EXECUTE"],"sessions.ingest_acquisition_request(jsonb,text)":["<owner>:EXECUTE"],"sessions.ingest_acquisition_require_installer()":["<owner>:EXECUTE"],"sessions.ingest_acquisition_revoke(jsonb)":["<owner>:EXECUTE","bulls96_acquisition_installer:EXECUTE"],"sessions.ingest_acquisition_set_hooks(boolean)":["<owner>:EXECUTE"],"sessions.ingest_acquisition_sorted(jsonb)":["<owner>:EXECUTE"],"sessions.ingest_acquisition_status(jsonb)":["<owner>:EXECUTE","bulls96_acquisition_installer:EXECUTE"],"sessions.ingest_apply_ordered_control(jsonb,text)":["<owner>:EXECUTE"],"sessions.ingest_apply_reset(text,text,text,text)":["<owner>:EXECUTE"],"sessions.ingest_apply_selection(text,text,text,text,jsonb,boolean)":["<owner>:EXECUTE"],"sessions.ingest_attempt_epochs(text,text,text,text,text,text,text)":["<owner>:EXECUTE"],"sessions.ingest_attempt_fenced(text,text,text,text,jsonb,jsonb)":["<owner>:EXECUTE"],"sessions.ingest_babysitter_retention_claim(jsonb)":["<owner>:EXECUTE","bulls96_babysitter_retention:EXECUTE"],"sessions.ingest_babysitter_retention_complete(jsonb)":["<owner>:EXECUTE","bulls96_babysitter_retention:EXECUTE"],"sessions.ingest_babysitter_retention_fence(jsonb)":["<owner>:EXECUTE","bulls96_babysitter_retention:EXECUTE"],"sessions.ingest_babysitter_retention_obligation(jsonb)":["<owner>:EXECUTE","bulls96_babysitter_retention:EXECUTE"],"sessions.ingest_babysitter_retention_register(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_babysitter_retention_written(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_batch_claim_sessions_refresh()":["<owner>:EXECUTE"],"sessions.ingest_batch_key(jsonb)":["<owner>:EXECUTE"],"sessions.ingest_bookkeeping_claim_lock_key(uuid)":["<owner>:EXECUTE"],"sessions.ingest_bookkeeping_cleanup_audit_guard()":["<owner>:EXECUTE"],"sessions.ingest_bookkeeping_cleanup_barrier()":["<owner>:EXECUTE"],"sessions.ingest_bookkeeping_cleanup_configure(jsonb)":["<owner>:EXECUTE"],"sessions.ingest_bookkeeping_cleanup_custody(jsonb)":["<owner>:EXECUTE"],"sessions.ingest_bookkeeping_cleanup_decisions(jsonb)":["<owner>:EXECUTE"],"sessions.ingest_bookkeeping_cleanup_gate(text,boolean)":["<owner>:EXECUTE"],"sessions.ingest_bookkeeping_cleanup_index_ok(text,text)":["<owner>:EXECUTE"],"sessions.ingest_bookkeeping_cleanup_seats(jsonb)":["<owner>:EXECUTE"],"sessions.ingest_bookkeeping_cleanup_try_lock(text)":["<owner>:EXECUTE"],"sessions.ingest_bookkeeping_retired_claims_guard()":["<owner>:EXECUTE"],"sessions.ingest_bounded(jsonb,integer,integer)":["<owner>:EXECUTE"],"sessions.ingest_buffer_gc_claim(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_buffer_gc_finish(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_buffer_gc_groups(jsonb,jsonb)":["<owner>:EXECUTE"],"sessions.ingest_buffer_gc_kept(uuid)":["<owner>:EXECUTE"],"sessions.ingest_buffer_gc_locked(uuid,uuid)":["<owner>:EXECUTE"],"sessions.ingest_buffer_gc_ordinals(uuid)":["<owner>:EXECUTE"],"sessions.ingest_buffer_gc_prepare(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_buffer_gc_swap(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_claim_attempt_records_candidates(jsonb)":["<owner>:EXECUTE"],"sessions.ingest_claim_attempt_records_guard()":["<owner>:EXECUTE"],"sessions.ingest_claim_attempt_records_key(text,text,text,timestamp with time zone,uuid,text)":["<owner>:EXECUTE"],"sessions.ingest_claim_attempt_records_retire(jsonb)":["<owner>:EXECUTE"],"sessions.ingest_claim_attempt_records_terminal(uuid)":["<owner>:EXECUTE"],"sessions.ingest_claim_batch(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_claim_batch_mode(jsonb,text)":["<owner>:EXECUTE"],"sessions.ingest_claim_buffered_batch(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_claim_sessions_policy_guard()":["<owner>:EXECUTE"],"sessions.ingest_claim_sessions_sync()":["<owner>:EXECUTE"],"sessions.ingest_commit_batch(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_commit_batch_session_created_v1(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_commit_buffered_batch(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_commit_revisions(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_custody_begin(jsonb)":["<owner>:EXECUTE"],"sessions.ingest_custody_complete(jsonb)":["<owner>:EXECUTE"],"sessions.ingest_custody_page(jsonb)":["<owner>:EXECUTE"],"sessions.ingest_custody_release(jsonb)":["<owner>:EXECUTE"],"sessions.ingest_digest(jsonb)":["<owner>:EXECUTE"],"sessions.ingest_erase_fence_extend(text,text,text,text,jsonb)":["<owner>:EXECUTE"],"sessions.ingest_erase_fence_index_guard()":["<owner>:EXECUTE"],"sessions.ingest_erase_fence_index_lock()":["<owner>:EXECUTE"],"sessions.ingest_exact_keys(jsonb,text[])":["<owner>:EXECUTE"],"sessions.ingest_fanout_fence(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_fence_pairs(jsonb)":["<owner>:EXECUTE"],"sessions.ingest_frozen_source_policy()":["<owner>:EXECUTE"],"sessions.ingest_frozen_source_privacy(text,text,text)":["<owner>:EXECUTE"],"sessions.ingest_frozen_source_receipt(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_frozen_source_witness(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_generation_overlap_admits(text,text,text)":["<owner>:EXECUTE"],"sessions.ingest_generation_overlap_close(jsonb)":["<owner>:EXECUTE"],"sessions.ingest_generation_overlap_immutable()":["<owner>:EXECUTE"],"sessions.ingest_generation_overlap_open(jsonb)":["<owner>:EXECUTE"],"sessions.ingest_generation_overlap_policy_retire()":["<owner>:EXECUTE"],"sessions.ingest_generation_overlap_retired_immutable()":["<owner>:EXECUTE"],"sessions.ingest_history_active()":["<owner>:EXECUTE"],"sessions.ingest_history_control_changed()":["<owner>:EXECUTE"],"sessions.ingest_history_directory_state()":["<owner>:EXECUTE"],"sessions.ingest_history_enqueue_graph(text,text,text,text,text)":["<owner>:EXECUTE"],"sessions.ingest_history_fence_builds(uuid[])":["<owner>:EXECUTE"],"sessions.ingest_history_invalidate_installed()":["<owner>:EXECUTE"],"sessions.ingest_history_invalidate_scope(text,text,text,text)":["<owner>:EXECUTE"],"sessions.ingest_history_inventory_claim(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_history_inventory_finish(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_history_inventory_heartbeat(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_history_inventory_locked(jsonb)":["<owner>:EXECUTE"],"sessions.ingest_history_inventory_page(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_history_inventory_refs(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_history_live()":["<owner>:EXECUTE"],"sessions.ingest_history_mask_get(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_history_mask_register(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_history_mask_rows(text,bigint,integer)":["<owner>:EXECUTE"],"sessions.ingest_history_native_changed()":["<owner>:EXECUTE"],"sessions.ingest_history_native_snapshot(uuid)":["<owner>:EXECUTE"],"sessions.ingest_history_plan_carriers_page(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_history_plan_claim(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_history_plan_heartbeat(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_history_plan_locked(uuid,uuid,text)":["<owner>:EXECUTE"],"sessions.ingest_history_plan_refs_page(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_history_pointer(sessions.session_index)":["<owner>:EXECUTE"],"sessions.ingest_history_pointer_ref_backfill(jsonb,integer)":["<owner>:EXECUTE"],"sessions.ingest_history_reconcile_backfill(text,integer)":["<owner>:EXECUTE"],"sessions.ingest_history_require_model_permit(jsonb)":["<owner>:EXECUTE"],"sessions.ingest_history_root(text)":["<owner>:EXECUTE"],"sessions.ingest_history_scope_begin(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_history_scope_build_keys(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_history_scope_build_locked(jsonb,text)":["<owner>:EXECUTE"],"sessions.ingest_history_scope_capture(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_history_scope_install(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_history_scope_managed(text,text,text,text)":["<owner>:EXECUTE"],"sessions.ingest_history_scope_pointer_page(uuid,integer,integer)":["<owner>:EXECUTE","bulls96_canonical_feature_producer:EXECUTE"],"sessions.ingest_history_scope_required(text,text,text,text)":["<owner>:EXECUTE"],"sessions.ingest_history_scope_version_frozen()":["<owner>:EXECUTE"],"sessions.ingest_history_set_live(boolean)":["<owner>:EXECUTE"],"sessions.ingest_history_set_pointer_tracking(boolean)":["<owner>:EXECUTE"],"sessions.ingest_history_source_current(jsonb,boolean)":["<owner>:EXECUTE"],"sessions.ingest_history_sync_pointer()":["<owner>:EXECUTE"],"sessions.ingest_history_tracking()":["<owner>:EXECUTE"],"sessions.ingest_identifier(jsonb,boolean)":["<owner>:EXECUTE"],"sessions.ingest_lazy_ack(jsonb,text)":["<owner>:EXECUTE"],"sessions.ingest_lazy_ack_batch(jsonb)":["<owner>:EXECUTE"],"sessions.ingest_lazy_attempt(uuid)":["<owner>:EXECUTE"],"sessions.ingest_lazy_attempt_ack(uuid)":["<owner>:EXECUTE"],"sessions.ingest_lazy_begin(jsonb,text)":["<owner>:EXECUTE"],"sessions.ingest_lazy_clear(jsonb,text)":["<owner>:EXECUTE"],"sessions.ingest_lazy_guard(text)":["<owner>:EXECUTE"],"sessions.ingest_lazy_policy_set(jsonb)":["<owner>:EXECUTE"],"sessions.ingest_lazy_records(jsonb)":["<owner>:EXECUTE"],"sessions.ingest_lazy_stage_seats(uuid)":["<owner>:EXECUTE"],"sessions.ingest_lazy_user(jsonb,text,jsonb)":["<owner>:EXECUTE"],"sessions.ingest_legacy_export_scope_authority_register(jsonb)":["<owner>:EXECUTE","bulls96_legacy_export_privacy:EXECUTE"],"sessions.ingest_lock_fences(text,text,text)":["<owner>:EXECUTE"],"sessions.ingest_operator_erase_append_only()":["<owner>:EXECUTE"],"sessions.ingest_operator_erase_artifact_keys()":["<owner>:EXECUTE"],"sessions.ingest_operator_erase_artifacts_valid(jsonb)":["<owner>:EXECUTE"],"sessions.ingest_operator_erase_failure_valid(jsonb)":["<owner>:EXECUTE"],"sessions.ingest_operator_erase_fence(text,text,text,text,text[])":["<owner>:EXECUTE"],"sessions.ingest_operator_erase_ids(text,text,text,text)":["<owner>:EXECUTE"],"sessions.ingest_operator_erase_ordered(text)":["<owner>:EXECUTE"],"sessions.ingest_operator_erase_owners(text,text,text,text[])":["<owner>:EXECUTE"],"sessions.ingest_operator_erase_pending(jsonb,text[])":["<owner>:EXECUTE"],"sessions.ingest_operator_erase_receipt(text,text,text,text)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_operator_erase_record_step(text,text,text,text,text,text,bigint,text)":["<owner>:EXECUTE"],"sessions.ingest_operator_erase_render(text,text,text,text)":["<owner>:EXECUTE"],"sessions.ingest_operator_erase_session(text,text,text,text,text,text,text)":["<owner>:EXECUTE"],"sessions.ingest_operator_erase_settle(text,text,text,text)":["<owner>:EXECUTE"],"sessions.ingest_operator_runtime_authorize(text,text,text,text,uuid)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_operator_runtime_authorize_azure(text,text,text,text,uuid,text,text)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_operator_runtime_begin(text,text,text,text,text,text,text,text,text,text)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_operator_runtime_begin_azure(text,text,text,text,text,text,text,text,text,text,text)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_operator_runtime_catalog()":["<owner>:EXECUTE"],"sessions.ingest_operator_runtime_erased(text,text,text,text)":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.ingest_operator_runtime_ids(text,text,text,text)":["<owner>:EXECUTE"],"sessions.ingest_operator_runtime_location_valid(text,text,text,text,text,text,text)":["<owner>:EXECUTE"],"sessions.ingest_operator_runtime_metadata_guard()":["<owner>:EXECUTE"],"sessions.ingest_operator_runtime_next(uuid)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_operator_runtime_next_azure(uuid,text,text,text,text)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_operator_runtime_purge(text,text,text,text,uuid)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_operator_runtime_purge_azure(text,text,text,text,uuid,text,text)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_operator_runtime_record_unverified(text,text,text,text,uuid,boolean)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_operator_runtime_record_unverified_azure(text,text,text,text,uuid,text,text,boolean)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_operator_runtime_release(text,text,text,text,uuid)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_operator_runtime_release_azure(text,text,text,text,uuid,text,text)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_operator_runtime_step(text,text,text,text,uuid,text,text,bigint,text)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_operator_runtime_step_azure(text,text,text,text,uuid,text,text,bigint,text,text,text)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_operator_runtime_upsert(jsonb,text,text)":["<owner>:EXECUTE","search_consumer_runtime:EXECUTE"],"sessions.ingest_operator_runtime_upsert_azure(jsonb,text,text,text)":["<owner>:EXECUTE","search_consumer_runtime:EXECUTE"],"sessions.ingest_operator_runtime_write_begin(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_operator_runtime_write_failed(text,text,uuid)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_operator_runtime_write_finish(text,text,uuid)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_operator_sweep_authorize(text,text,text,text,integer,uuid)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_operator_sweep_claim(uuid,text,text)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_operator_sweep_end(text,text,text,text,text)":["<owner>:EXECUTE"],"sessions.ingest_operator_sweep_row_guard()":["<owner>:EXECUTE"],"sessions.ingest_operator_sweep_settle(text,text,text,text,integer,uuid,text,bigint,text)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_org_admission_hold_batch_backstop()":["<owner>:EXECUTE"],"sessions.ingest_org_admission_hold_check(text,text)":["<owner>:EXECUTE"],"sessions.ingest_org_admission_hold_guard()":["<owner>:EXECUTE"],"sessions.ingest_org_admission_hold_install(text,uuid)":["<owner>:EXECUTE"],"sessions.ingest_org_admission_hold_key(text)":["<owner>:EXECUTE"],"sessions.ingest_org_admission_hold_lifecycle(text)":["<owner>:EXECUTE"],"sessions.ingest_org_admission_hold_marker_attempt(text,uuid,text)":["<owner>:EXECUTE"],"sessions.ingest_org_admission_hold_release(text,uuid,text,text,text,bigint)":["<owner>:EXECUTE"],"sessions.ingest_org_admission_hold_seal(text,uuid,text)":["<owner>:EXECUTE"],"sessions.ingest_org_admission_hold_status(text)":["<owner>:EXECUTE"],"sessions.ingest_org_erasure_history_applied()":["<owner>:EXECUTE"],"sessions.ingest_org_erasure_history_bind(text,uuid,text,bigint,text)":["<owner>:EXECUTE"],"sessions.ingest_org_erasure_history_coverage_start()":["<owner>:EXECUTE"],"sessions.ingest_org_erasure_history_covers(timestamp with time zone)":["<owner>:EXECUTE"],"sessions.ingest_org_erasure_history_guard()":["<owner>:EXECUTE"],"sessions.ingest_org_erasure_history_record()":["<owner>:EXECUTE"],"sessions.ingest_org_erasure_history_recording()":["<owner>:EXECUTE"],"sessions.ingest_org_erasure_history_refuse_truncate()":["<owner>:EXECUTE"],"sessions.ingest_origin_claim_buffered_batch(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_origin_claim_enter(jsonb)":["<owner>:EXECUTE"],"sessions.ingest_origin_claim_leave(xid8)":["<owner>:EXECUTE"],"sessions.ingest_origin_commit_buffered_batch(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_origin_prepare_buffer_stage(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_owner_erase_begin(text,text,text,text,text,text,text,text,text)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_owner_erase_begin_any(text,text,text,text,text,text,text,text,text,text)":["<owner>:EXECUTE"],"sessions.ingest_owner_erase_begin_azure(text,text,text,text,text,text,text,text,text,text)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_owner_erase_capability(boolean)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_owner_erase_decide(text,text,text,text,text)":["<owner>:EXECUTE"],"sessions.ingest_owner_erase_proof(text,text,text,text[],text)":["<owner>:EXECUTE"],"sessions.ingest_owner_erase_receipt(text,text,text,text,text)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_prepare_buffer_stage(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_privacy_authority_activate(jsonb)":["<owner>:EXECUTE"],"sessions.ingest_privacy_authority_apply(text,text,text,text,jsonb)":["<owner>:EXECUTE"],"sessions.ingest_privacy_authority_begin(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_privacy_authority_complete(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_privacy_authority_fence(jsonb)":["<owner>:EXECUTE"],"sessions.ingest_privacy_authority_guard()":["<owner>:EXECUTE"],"sessions.ingest_privacy_authority_lock(boolean)":["<owner>:EXECUTE"],"sessions.ingest_privacy_authority_owned_digest()":["<owner>:EXECUTE"],"sessions.ingest_privacy_authority_packet(jsonb,jsonb,jsonb)":["<owner>:EXECUTE"],"sessions.ingest_privacy_authority_purge_derived(text,text)":["<owner>:EXECUTE"],"sessions.ingest_privacy_authority_release(jsonb)":["<owner>:EXECUTE"],"sessions.ingest_privacy_authority_state()":["<owner>:EXECUTE"],"sessions.ingest_privacy_eraser_groups()":["<owner>:EXECUTE","bulls96_privacy_eraser:EXECUTE"],"sessions.ingest_privacy_eraser_page(jsonb)":["<owner>:EXECUTE","bulls96_privacy_eraser:EXECUTE"],"sessions.ingest_privacy_eraser_require_active()":["<owner>:EXECUTE"],"sessions.ingest_privacy_eraser_state()":["<owner>:EXECUTE","bulls96_privacy_eraser:EXECUTE"],"sessions.ingest_privacy_eraser_still_fenced(jsonb)":["<owner>:EXECUTE","bulls96_privacy_eraser:EXECUTE"],"sessions.ingest_publication_abandon(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_publication_candidates(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_publication_claim(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_publication_claim_origin(jsonb,text,text)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_publication_component(text)":["<owner>:EXECUTE"],"sessions.ingest_publication_defer(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_publication_gc_claim(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_publication_gc_claim_origin(jsonb,text,text)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_publication_gc_finish(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_publication_gc_finish_origin(jsonb,text,text)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_publication_guard_pointer()":["<owner>:EXECUTE"],"sessions.ingest_publication_heartbeat(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_publication_locked(uuid,uuid,text)":["<owner>:EXECUTE"],"sessions.ingest_publication_namespace_move(jsonb,text,text,text,text)":["<owner>:EXECUTE"],"sessions.ingest_publication_origin_attempt(jsonb,text,text,boolean)":["<owner>:EXECUTE"],"sessions.ingest_publication_origin_check(uuid,text,text)":["<owner>:EXECUTE"],"sessions.ingest_publication_origin_derived(jsonb,text,text,boolean)":["<owner>:EXECUTE"],"sessions.ingest_publication_origin_immutable()":["<owner>:EXECUTE"],"sessions.ingest_publication_origin_validate(text,text)":["<owner>:EXECUTE"],"sessions.ingest_publication_prepare(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_publication_prepare_azure(jsonb,text)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_publication_prepare_images(jsonb,text)":["<owner>:EXECUTE"],"sessions.ingest_publication_prepare_origin(jsonb,text,text)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_publication_publish(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_publication_register_objects(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_publication_register_objects_origin(jsonb,text,text)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_publication_register_objects_unbound_062590(jsonb)":["<owner>:EXECUTE"],"sessions.ingest_publication_retire_fence()":["<owner>:EXECUTE"],"sessions.ingest_publication_revision_snapshot(uuid)":["<owner>:EXECUTE"],"sessions.ingest_publication_scope(jsonb,boolean)":["<owner>:EXECUTE"],"sessions.ingest_receipt_seat_ack()":["<owner>:EXECUTE"],"sessions.ingest_receipt_seat_initialize(jsonb)":["<owner>:EXECUTE"],"sessions.ingest_receipt_seat_records(uuid,jsonb)":["<owner>:EXECUTE"],"sessions.ingest_receipt_seats_for_stage(uuid)":["<owner>:EXECUTE"],"sessions.ingest_records(jsonb)":["<owner>:EXECUTE"],"sessions.ingest_release_slot(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_require_buffer_admission(text)":["<owner>:EXECUTE"],"sessions.ingest_require_custody(text)":["<owner>:EXECUTE"],"sessions.ingest_require_generation(text)":["<owner>:EXECUTE"],"sessions.ingest_require_role(text)":["<owner>:EXECUTE"],"sessions.ingest_reset_uploaded_sessions(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_revision(jsonb)":["<owner>:EXECUTE"],"sessions.ingest_seed_close_baseline()":["<owner>:EXECUTE"],"sessions.ingest_seed_fence_baseline(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest_seeder:EXECUTE"],"sessions.ingest_seed_fences(jsonb)":["<owner>:EXECUTE"],"sessions.ingest_seed_proven_records(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest_seeder:EXECUTE"],"sessions.ingest_seed_records(jsonb)":["<owner>:EXECUTE"],"sessions.ingest_seed_scope_capture(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest_seeder:EXECUTE"],"sessions.ingest_seed_scope_page(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest_seeder:EXECUTE"],"sessions.ingest_seed_scope_state(text,text,text,text)":["<owner>:EXECUTE"],"sessions.ingest_seed_source_changed()":["<owner>:EXECUTE"],"sessions.ingest_selfhost_set_session_uploads(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_session_pairs(jsonb)":["<owner>:EXECUTE"],"sessions.ingest_set_session_uploads(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_set_session_uploads_internal(jsonb)":["<owner>:EXECUTE"],"sessions.ingest_source_control_begin(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_source_control_complete(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_stage_intent_retired_attempt_guard()":["<owner>:EXECUTE"],"sessions.ingest_turn_capability(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.ingest_turn_capture_erasure()":["<owner>:EXECUTE"],"sessions.ingest_turn_capture_user_erasure()":["<owner>:EXECUTE"],"sessions.ingest_turn_fences_import(jsonb)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.ingest_turn_materialize_fence(text,text,text,text)":["<owner>:EXECUTE"],"sessions.ingest_turn_register(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.initialize_search_feature_baseline(text,text,uuid,bigint,text,bigint)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.jwt_org_id()":["<owner>:EXECUTE","service_role:EXECUTE","authenticated:EXECUTE"],"sessions.jwt_workspace_ids()":["<owner>:EXECUTE","service_role:EXECUTE","authenticated:EXECUTE"],"sessions.lazy_ack_t2_mode_keep()":["<owner>:EXECUTE"],"sessions.lazy_ack_t2_set_gate(text)":["<owner>:EXECUTE"],"sessions.lazy_ack_t2_set_mode(text)":["<owner>:EXECUTE"],"sessions.legacy_export_privacy_authority_ready()":["<owner>:EXECUTE","bulls96_legacy_export_privacy:EXECUTE"],"sessions.legacy_export_privacy_eraser_activation()":["<owner>:EXECUTE","bulls96_privacy_eraser:EXECUTE"],"sessions.legacy_export_privacy_eraser_heartbeat()":["<owner>:EXECUTE","bulls96_privacy_eraser:EXECUTE"],"sessions.legacy_export_privacy_eraser_page(jsonb)":["<owner>:EXECUTE","bulls96_privacy_eraser:EXECUTE"],"sessions.legacy_export_privacy_eraser_still_fenced(jsonb)":["<owner>:EXECUTE","bulls96_privacy_eraser:EXECUTE"],"sessions.legacy_export_privacy_readiness_clear()":["<owner>:EXECUTE"],"sessions.legacy_remote(text)":["<owner>:EXECUTE","service_role:EXECUTE","search_consumer_runtime:EXECUTE"],"sessions.list_session_directory(text,text[],text[],text,text[],text,timestamp with time zone,timestamp with time zone,timestamp with time zone,timestamp with time zone,text[],text[],timestamp with time zone,text,text,integer)":["<owner>:EXECUTE","session_directory_search_worker:EXECUTE"],"sessions.list_session_directory_events(text,text[],text[],text,text[],text,timestamp with time zone,timestamp with time zone,timestamp with time zone,timestamp with time zone,text[],text[],timestamp with time zone,text,text,integer,text)":["<owner>:EXECUTE","session_directory_search_worker:EXECUTE"],"sessions.list_session_directory_for(text,text[],text[],text,text[],text,timestamp with time zone,timestamp with time zone,timestamp with time zone,timestamp with time zone,text[],text[],timestamp with time zone,text,text,integer)":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.list_session_directory_readiness_for(text,text[],text[],text,text[],text,timestamp with time zone,timestamp with time zone,timestamp with time zone,timestamp with time zone,text[],text[],timestamp with time zone,text,text,integer,boolean)":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.lock_repo_catalog(text)":["<owner>:EXECUTE","service_role:EXECUTE","search_consumer_runtime:EXECUTE"],"sessions.managed_search_wake_v1(jsonb,uuid)":["<owner>:EXECUTE"],"sessions.member_of(text,text[])":["<owner>:EXECUTE","service_role:EXECUTE","authenticated:EXECUTE"],"sessions.migration_ingest_audit_append_only()":["<owner>:EXECUTE"],"sessions.operator_erase_admission_v1(boolean)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.operator_erase_eligible_v1(text,text,text,text)":["<owner>:EXECUTE"],"sessions.operator_erase_install_mode_guard()":["<owner>:EXECUTE"],"sessions.operator_erase_install_mode_v1()":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.operator_erase_mode_text()":["<owner>:EXECUTE"],"sessions.operator_erase_receipt_class()":["<owner>:EXECUTE"],"sessions.operator_erase_record_unverified_core(text,text,text,text,boolean,boolean)":["<owner>:EXECUTE"],"sessions.operator_erase_select_worker_transition_v1(boolean,text,text)":["<owner>:EXECUTE"],"sessions.operator_erase_worker_history_v1()":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.operator_user_erase_begin(text,text,text,text)":["<owner>:EXECUTE"],"sessions.operator_user_erase_complete(text)":["<owner>:EXECUTE"],"sessions.operator_user_erase_control_gate(text,text,text)":["<owner>:EXECUTE"],"sessions.operator_user_erase_count(text,jsonb)":["<owner>:EXECUTE"],"sessions.operator_user_erase_heads_guard()":["<owner>:EXECUTE"],"sessions.operator_user_erase_purge(text,text,text,text[],boolean)":["<owner>:EXECUTE"],"sessions.operator_user_erase_remaining(text,text,text,text[])":["<owner>:EXECUTE"],"sessions.operator_user_erase_render(text)":["<owner>:EXECUTE"],"sessions.operator_user_erase_seat_ambiguity(text,text,text,text[])":["<owner>:EXECUTE"],"sessions.operator_user_erase_step(text,integer)":["<owner>:EXECUTE"],"sessions.org_s3_cutover_correct_v1(text,timestamp with time zone,timestamp with time zone,text,text,boolean)":["<owner>:EXECUTE"],"sessions.org_s3_cutover_immutable_v1()":["<owner>:EXECUTE"],"sessions.org_s3_cutover_stamp_v1()":["<owner>:EXECUTE"],"sessions.output_facts_coverage_for(text,timestamp with time zone,timestamp with time zone)":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.output_facts_erase(text,text,text,text[])":["<owner>:EXECUTE","search_consumer_runtime:EXECUTE"],"sessions.output_facts_events_for(text,timestamp with time zone,timestamp with time zone,text,integer)":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.output_facts_outputs_for(text,timestamp with time zone,timestamp with time zone,text,integer)":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.output_facts_reconcile(text,text,text,text[],text,jsonb,jsonb,boolean,bigint)":["<owner>:EXECUTE","search_consumer_runtime:EXECUTE"],"sessions.output_facts_record_state(text,text,text,text[],text,boolean,timestamp with time zone,timestamp with time zone,bigint,timestamp with time zone)":["<owner>:EXECUTE","search_consumer_runtime:EXECUTE"],"sessions.output_facts_state(text,text,text,text[],text)":["<owner>:EXECUTE","search_consumer_runtime:EXECUTE"],"sessions.output_facts_stored_version(text,text,text,text)":["<owner>:EXECUTE"],"sessions.output_facts_writer_scope(text,text,text,text[],text)":["<owner>:EXECUTE"],"sessions.owner_buffered_parity_expected(text,text,text,text,bigint,text,text)":["<owner>:EXECUTE"],"sessions.owner_buffered_read_scope(text,text,text,text,text,text,boolean,text)":["<owner>:EXECUTE"],"sessions.pipeline_dead_letters_observability()":["<owner>:EXECUTE"],"sessions.pipeline_events_maintain(interval,integer)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.pipeline_jobs_observability()":["<owner>:EXECUTE"],"sessions.publish_session_analysis_cache(text,text,text,text,bigint,text,timestamp with time zone,text,text,text,text,text,text,integer,uuid)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.publish_session_large_read(text,text,text,text,bigint,text,jsonb,text,text,text,text,text,integer,uuid)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.publish_session_replay_pages(text,text,text,text,bigint,text,jsonb,text,text,text,text,text,integer)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.purge_daily_digest_narratives(text,text)":["<owner>:EXECUTE"],"sessions.purge_session_analysis_for_owned(text,text,text)":["<owner>:EXECUTE"],"sessions.purge_session_analysis_for_owned(text,text,text,jsonb)":["<owner>:EXECUTE"],"sessions.query_session_directory_activity_for(text,timestamp with time zone,timestamp with time zone,text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],boolean,text[],text[],text,text[],text,timestamp with time zone,timestamp with time zone,timestamp with time zone,timestamp with time zone)":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.query_session_directory_for(text,text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],boolean,text[],text[],text,text[],text,timestamp with time zone,timestamp with time zone,timestamp with time zone,timestamp with time zone,timestamp with time zone,text,text,integer)":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.query_session_directory_readiness_for(text,text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],boolean,text[],text[],text,text[],text,timestamp with time zone,timestamp with time zone,timestamp with time zone,timestamp with time zone,timestamp with time zone,text,text,integer,boolean)":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.queue_session_brief_document(jsonb)":["<owner>:EXECUTE"],"sessions.read_api_token_delete_by_hash(text,text)":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.read_api_token_delete_for(text,text,text,text)":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.read_api_token_issue(text,text,text,text,text,text,text,text,timestamp with time zone,text,timestamp with time zone,text,timestamp with time zone)":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.read_api_token_issue_v2(text,text,text,text,text,text,text,text,timestamp with time zone,text,timestamp with time zone,text,timestamp with time zone,text)":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.read_api_token_refresh(text,text,text,text,text,text,timestamp with time zone,text,timestamp with time zone,timestamp with time zone)":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.read_api_token_sweep_expired(timestamp with time zone)":["<owner>:EXECUTE"],"sessions.read_api_token_verify(text,timestamp with time zone)":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.register_search_feature_source(text,text,text,text,text)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.relayfacts_claims_fence_guard_v1()":["<owner>:EXECUTE"],"sessions.relayfacts_claims_insert_v1(text,text,jsonb)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.relayfacts_claims_supersede_v1(text,text,uuid,uuid)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.relayfacts_claims_v1(text,text,text,text,timestamp with time zone,integer)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.relayfacts_evidence_erase_session_azure_v1(text,text,text,text,uuid,text,text)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.relayfacts_evidence_erase_session_v1(text,text,text,text,uuid)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.relayfacts_evidence_fence_guard_v1()":["<owner>:EXECUTE"],"sessions.relayfacts_insert_v1(text,text,jsonb)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.relayfacts_list_v1(text,text,text,timestamp with time zone,uuid,integer)":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.relayfacts_supersede_v1(text,text,uuid,uuid)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.relayfacts_topics_v1(text,text)":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.relayfacts_user_erase_guard_v1()":["<owner>:EXECUTE"],"sessions.relayfacts_user_erase_lock_v1()":["<owner>:EXECUTE"],"sessions.relayfacts_user_erase_v1(text,text,text,text)":["<owner>:EXECUTE"],"sessions.relayfacts_validate_coverage_v1(jsonb)":["<owner>:EXECUTE"],"sessions.repo_backfill_report()":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.repo_backfill_step(integer,text)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.repo_group(text,uuid)":["<owner>:EXECUTE","service_role:EXECUTE","authenticated:EXECUTE"],"sessions.repo_live(text,uuid)":["<owner>:EXECUTE","service_role:EXECUTE","authenticated:EXECUTE","search_consumer_runtime:EXECUTE"],"sessions.repo_visibility_ids(text,uuid)":["<owner>:EXECUTE","service_role:EXECUTE","authenticated:EXECUTE"],"sessions.repos_maintain(integer)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.request_session_analysis_cache(text,text,text)":["<owner>:EXECUTE","session_directory_search_worker:EXECUTE"],"sessions.resolve_repo(text,text,text,timestamp with time zone)":["<owner>:EXECUTE","service_role:EXECUTE","search_consumer_runtime:EXECUTE"],"sessions.resume_search_contention_v1(bigint,text)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.retry_session_brief_documents(uuid,text)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.retry_session_large_read(text,text,text,text,uuid,text)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.route_session_large_read(text,text,text,text)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.search_feature_copy_body(text,text)":["<owner>:EXECUTE"],"sessions.search_feature_copy_state_valid(jsonb)":["<owner>:EXECUTE"],"sessions.search_job_claim_attempts_v1()":["<owner>:EXECUTE"],"sessions.search_job_lease_v1(bigint,boolean)":["<owner>:EXECUTE"],"sessions.search_letter_id_v1(text,text,text)":["<owner>:EXECUTE"],"sessions.search_reconcile_abandon_v1(bigint,uuid,text)":["<owner>:EXECUTE","search_consumer_runtime:EXECUTE"],"sessions.search_reconcile_advance_v1(bigint,uuid,text,text,text[],bigint,bigint,boolean)":["<owner>:EXECUTE","search_consumer_runtime:EXECUTE"],"sessions.search_reconcile_caller_v1()":["<owner>:EXECUTE"],"sessions.search_reconcile_claim_v1(text,text,text,text,text,bigint,text,integer)":["<owner>:EXECUTE","search_consumer_runtime:EXECUTE"],"sessions.search_reconcile_diff_page_v1(bigint,uuid,text,text,integer,text)":["<owner>:EXECUTE","search_consumer_runtime:EXECUTE"],"sessions.search_reconcile_erase_scope_v1(text,text,text,text[])":["<owner>:EXECUTE","search_consumer_runtime:EXECUTE"],"sessions.search_reconcile_finish_v1(bigint,uuid)":["<owner>:EXECUTE","search_consumer_runtime:EXECUTE"],"sessions.search_reconcile_lease_v1(bigint,uuid)":["<owner>:EXECUTE"],"sessions.search_reconcile_stage_batch_v1(bigint,uuid,text,smallint,jsonb,text)":["<owner>:EXECUTE","search_consumer_runtime:EXECUTE"],"sessions.search_session_directory(text,text,text,text,text,boolean,text,text,text,text,text,timestamp with time zone,timestamp with time zone,text,timestamp with time zone,text,text,text,integer)":["<owner>:EXECUTE","session_directory_search_worker:EXECUTE"],"sessions.search_stage_archive_seal_v1()":["<owner>:EXECUTE"],"sessions.session_analysis_admit_job_v1(text,text,text)":["<owner>:EXECUTE"],"sessions.session_analysis_admit_live_v1(text,text,text)":["<owner>:EXECUTE"],"sessions.session_analysis_admit_scope(text,text)":["<owner>:EXECUTE"],"sessions.session_analysis_cache_demand(text,text,text,text,boolean)":["<owner>:EXECUTE"],"sessions.session_analysis_cutover_free(text,text,text,text,timestamp with time zone)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.session_analysis_first_seen_v1(text,text,text)":["<owner>:EXECUTE"],"sessions.session_analysis_neon_free(text,text,text)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.session_analysis_purge_grant(text,text,text)":["<owner>:EXECUTE"],"sessions.session_analysis_require_caller(text[])":["<owner>:EXECUTE"],"sessions.session_analysis_schedule_candidates_v1(integer,integer,integer)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.session_analysis_schedule_job_v1(uuid)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.session_analysis_schedule_v1(text,text,text,integer,integer,integer,bigint,bigint)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.session_analysis_source_revision(text,text,text)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.session_analysis_v2_forget()":["<owner>:EXECUTE"],"sessions.session_brief(text,text,text)":["<owner>:EXECUTE","session_directory_search_worker:EXECUTE"],"sessions.session_brief_document_authority(text,text[],text[])":["<owner>:EXECUTE","session_directory_search_worker:EXECUTE"],"sessions.session_brief_document_changed()":["<owner>:EXECUTE"],"sessions.session_brief_document_json(sessions.session_directory,boolean)":["<owner>:EXECUTE"],"sessions.session_brief_summary_for(text,text,text)":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.session_brief_titles_for(text,text[],text[])":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.session_briefs_forget()":["<owner>:EXECUTE"],"sessions.session_briefs_provenance()":["<owner>:EXECUTE"],"sessions.session_created_v1_aliased(text,text,text,text)":["<owner>:EXECUTE"],"sessions.session_created_v1_batch_keys(text,text,text,jsonb,jsonb)":["<owner>:EXECUTE"],"sessions.session_created_v1_claim(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.session_created_v1_clear_erased(uuid,text)":["<owner>:EXECUTE"],"sessions.session_created_v1_contested(text,text,text,text,text,text)":["<owner>:EXECUTE"],"sessions.session_created_v1_cutover(integer)":["<owner>:EXECUTE"],"sessions.session_created_v1_digests(jsonb)":["<owner>:EXECUTE"],"sessions.session_created_v1_erase_deselected()":["<owner>:EXECUTE"],"sessions.session_created_v1_erase_fenced()":["<owner>:EXECUTE"],"sessions.session_created_v1_erase_matching(text,text,text,text,text,timestamp with time zone)":["<owner>:EXECUTE"],"sessions.session_created_v1_erase_reset()":["<owner>:EXECUTE"],"sessions.session_created_v1_erase_user()":["<owner>:EXECUTE"],"sessions.session_created_v1_erased(text,text,text,text,text,timestamp with time zone)":["<owner>:EXECUTE"],"sessions.session_created_v1_hmac(text)":["<owner>:EXECUTE"],"sessions.session_created_v1_id_digest(text)":["<owner>:EXECUTE"],"sessions.session_created_v1_indexed(text)":["<owner>:EXECUTE"],"sessions.session_created_v1_intent_guard()":["<owner>:EXECUTE"],"sessions.session_created_v1_key_digest(text,text,text,text)":["<owner>:EXECUTE"],"sessions.session_created_v1_live(text,text)":["<owner>:EXECUTE"],"sessions.session_created_v1_live_start(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.session_created_v1_mark(jsonb)":["<owner>:EXECUTE"],"sessions.session_created_v1_observe(jsonb,text)":["<owner>:EXECUTE"],"sessions.session_created_v1_origin_digest(text,text,text)":["<owner>:EXECUTE"],"sessions.session_created_v1_prepare(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.session_created_v1_public_reason(text,integer)":["<owner>:EXECUTE"],"sessions.session_created_v1_record_claim()":["<owner>:EXECUTE"],"sessions.session_created_v1_record_deleted()":["<owner>:EXECUTE"],"sessions.session_created_v1_record_seen()":["<owner>:EXECUTE"],"sessions.session_created_v1_s3_pending(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.session_created_v1_s3_resolve(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.session_created_v1_settle(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.session_created_v1_suppress(uuid,text)":["<owner>:EXECUTE"],"sessions.session_created_v1_user_digest(text,text,text)":["<owner>:EXECUTE"],"sessions.session_created_v1_witness(xid8)":["<owner>:EXECUTE"],"sessions.session_desktop_catalog_mark_parents()":["<owner>:EXECUTE"],"sessions.session_desktop_catalog_projected()":["<owner>:EXECUTE"],"sessions.session_desktop_catalog_reproject_page(text,text,text,text,integer)":["<owner>:EXECUTE"],"sessions.session_desktop_catalog_requeue_watchers()":["<owner>:EXECUTE"],"sessions.session_directory_activity(text,timestamp with time zone,timestamp with time zone)":["<owner>:EXECUTE","session_directory_search_worker:EXECUTE"],"sessions.session_directory_activity_for(text,timestamp with time zone,timestamp with time zone)":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.session_directory_analysis_cache(text,text,text)":["<owner>:EXECUTE","session_directory_search_worker:EXECUTE"],"sessions.session_directory_companions_follow()":["<owner>:EXECUTE"],"sessions.session_directory_desktop_catalog(text,text,text)":["<owner>:EXECUTE","session_directory_search_worker:EXECUTE"],"sessions.session_directory_event_activity(text,timestamp with time zone,timestamp with time zone)":["<owner>:EXECUTE","session_directory_search_worker:EXECUTE"],"sessions.session_directory_event_times_forget()":["<owner>:EXECUTE"],"sessions.session_directory_events_changed()":["<owner>:EXECUTE"],"sessions.session_directory_events_list_sql(integer,boolean,integer,boolean,boolean,boolean,boolean,boolean,boolean,boolean,boolean,boolean)":["<owner>:EXECUTE"],"sessions.session_directory_events_require_ready(text)":["<owner>:EXECUTE"],"sessions.session_directory_events_tombstone()":["<owner>:EXECUTE"],"sessions.session_directory_forget_catalog()":["<owner>:EXECUTE"],"sessions.session_directory_history_summary(text,text,text,text)":["<owner>:EXECUTE","session_directory_search_worker:EXECUTE"],"sessions.session_directory_list_sql(integer,boolean,integer,boolean,boolean,boolean,boolean,boolean,boolean,boolean,boolean)":["<owner>:EXECUTE"],"sessions.session_directory_pointers(text,text,text)":["<owner>:EXECUTE","session_directory_search_worker:EXECUTE"],"sessions.session_directory_project_name()":["<owner>:EXECUTE"],"sessions.session_directory_project_text(text,text,text)":["<owner>:EXECUTE","service_role:EXECUTE","search_consumer_runtime:EXECUTE"],"sessions.session_directory_query_check(text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],text,text[],text,timestamp with time zone,timestamp with time zone,timestamp with time zone,timestamp with time zone)":["<owner>:EXECUTE"],"sessions.session_directory_query_like(text[])":["<owner>:EXECUTE"],"sessions.session_directory_query_where(integer,integer,integer,integer,integer,integer,integer,integer,integer,integer,integer,integer,boolean,boolean,boolean,boolean,boolean,boolean,boolean,boolean,boolean,boolean)":["<owner>:EXECUTE"],"sessions.session_directory_read_api_scope(text)":["<owner>:EXECUTE"],"sessions.session_directory_readiness()":["<owner>:EXECUTE","session_directory_search_worker:EXECUTE"],"sessions.session_directory_record_fences()":["<owner>:EXECUTE"],"sessions.session_directory_recorded_title_invalidate()":["<owner>:EXECUTE"],"sessions.session_directory_replay_pages(text,text,text)":["<owner>:EXECUTE","session_directory_search_worker:EXECUTE"],"sessions.session_directory_search_query(text)":["<owner>:EXECUTE"],"sessions.session_directory_search_text(text,text,text,text,text,text,text,text)":["<owner>:EXECUTE","service_role:EXECUTE","search_consumer_runtime:EXECUTE"],"sessions.session_directory_tombstone_clears_catalog()":["<owner>:EXECUTE"],"sessions.session_directory_tombstone_clears_summary()":["<owner>:EXECUTE"],"sessions.session_directory_users_for(text,timestamp with time zone,timestamp with time zone,integer)":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.session_directory_work_group_evidence_guard()":["<owner>:EXECUTE"],"sessions.session_directory_worker_scope(text)":["<owner>:EXECUTE"],"sessions.session_history_capture(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.session_history_large_job(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.session_history_mask_page(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.session_history_register_artifact(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.session_history_register_object(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.session_history_replay_descriptor(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.session_history_replay_publish(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.session_history_source_lock(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.session_history_state_publish(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.session_history_summary_get(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.session_history_summary_publish(jsonb)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.session_index_batch(jsonb)":["<owner>:EXECUTE","service_role:EXECUTE","search_consumer_runtime:EXECUTE"],"sessions.session_index_namespace_changed()":["<owner>:EXECUTE"],"sessions.session_index_scrub_sticky()":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.session_intel_controls_v1(text,text)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.session_intel_workspace_alerts_v1(text,text,integer)":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.session_intel_workspace_claims_v1(text,text,text[],integer)":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.session_publication_is_managed(text,text,text,text,text)":["<owner>:EXECUTE","service_role:EXECUTE","search_consumer_runtime:EXECUTE"],"sessions.session_publication_lock(jsonb)":["<owner>:EXECUTE","service_role:EXECUTE","search_consumer_runtime:EXECUTE"],"sessions.session_publication_probe(jsonb)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.session_publication_register_object(jsonb)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.session_publication_register_object_origin(jsonb,text,text)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.session_publication_register_object_unbound_062590(jsonb)":["<owner>:EXECUTE"],"sessions.session_replay_directory_changed()":["<owner>:EXECUTE"],"sessions.session_replay_source_snapshot(text,text,text,text)":["<owner>:EXECUTE"],"sessions.session_replay_sources_changed()":["<owner>:EXECUTE"],"sessions.session_share_check_for(text,text,text,timestamp with time zone)":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.session_summary_activity_for(text,timestamp with time zone,timestamp with time zone)":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.set_session_brief_documents_live(boolean)":["<owner>:EXECUTE"],"sessions.set_session_desktop_catalog_forget_tracking(boolean)":["<owner>:EXECUTE"],"sessions.set_session_state(text,text,text,text,text,text,timestamp with time zone)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.set_session_state_for_publication(text,text,text,text,text,text,bigint,text,timestamp with time zone,text)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.settle_search_job_v1(bigint,uuid,text)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.staged_facts_read_v1(bigint,uuid,text,text,text[],bigint,integer)":["<owner>:EXECUTE","search_consumer_runtime:EXECUTE"],"sessions.staged_facts_reconcile_v1(bigint,uuid,text,text,text,text[],text,boolean,bigint)":["<owner>:EXECUTE","search_consumer_runtime:EXECUTE"],"sessions.staged_facts_reset_v1()":["<owner>:EXECUTE"],"sessions.staged_facts_run_v1(bigint,uuid,text[])":["<owner>:EXECUTE"],"sessions.staged_facts_seal_v1(bigint,uuid)":["<owner>:EXECUTE","search_consumer_runtime:EXECUTE"],"sessions.staged_facts_stage_v1(bigint,uuid,jsonb,integer,boolean)":["<owner>:EXECUTE","search_consumer_runtime:EXECUTE"],"sessions.staged_facts_status_v1(bigint,uuid)":["<owner>:EXECUTE","search_consumer_runtime:EXECUTE"],"sessions.staged_facts_whole_v1(bigint)":["<owner>:EXECUTE"],"sessions.summary_erase_statement_gate()":["<owner>:EXECUTE"],"sessions.summary_publish_v1(jsonb)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.summary_regeneration_audit_append_only()":["<owner>:EXECUTE"],"sessions.summary_regeneration_audit_append_v1(jsonb)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.summary_regeneration_audit_forget()":["<owner>:EXECUTE"],"sessions.summary_regeneration_audit_purge_v1(integer)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.summary_stamp_turns_v1(text,text,text,text,text,text,bigint,integer)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.summary_write_fenced_v1(text,text,text,text[])":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.upload_consent_apply_v1(text,text,text,jsonb,boolean,bigint)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.upload_consent_snapshot_v1(text,text,text,text,jsonb,bigint)":["<owner>:EXECUTE","bulls96_session_ingest:EXECUTE"],"sessions.upsert_machine(text,text,text,text,text,text,timestamp with time zone)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.upsert_session_index(jsonb)":["<owner>:EXECUTE","service_role:EXECUTE","search_consumer_runtime:EXECUTE"],"sessions.upsert_session_index_azure(jsonb,text)":["<owner>:EXECUTE","service_role:EXECUTE","search_consumer_runtime:EXECUTE"],"sessions.work_group_evidence_catch_up_run_v1(integer)":["<owner>:EXECUTE"],"sessions.work_group_evidence_catch_up_v1(integer)":["<owner>:EXECUTE"],"sessions.work_groups_erase_directory_v1()":["<owner>:EXECUTE"],"sessions.work_groups_page_v1(text,text,text,text,text,integer)":["<owner>:EXECUTE","bulls96_read_api:EXECUTE"],"sessions.work_groups_publish_v1(text,text,jsonb)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.work_groups_spawn_rows_v1(text,text,integer)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.work_groups_task_rows_v1(text,text,integer)":["<owner>:EXECUTE","service_role:EXECUTE"],"sessions.work_groups_workspaces_v1(text[],text,text,integer)":["<owner>:EXECUTE","service_role:EXECUTE"]}$manifest$::jsonb;
  v_secdef text[] := ARRAY[
    'sessions.aa_session_directory_hide_turn_only()',
    'sessions.ack_session_brief_documents(uuid,jsonb)',
    'sessions.analysis_read_v1(text,text)',
    'sessions.analysis_request_v1(text,text,text,text)',
    'sessions.archive_search_stage_v1()',
    'sessions.auth_session_verify(text,timestamp with time zone)',
    'sessions.babysitter_evidence_page_for(text,jsonb)',
    'sessions.backfill_session_brief_documents(integer)',
    'sessions.buffered_search_feed_advance(jsonb)',
    'sessions.buffered_search_feed_page(jsonb)',
    'sessions.buffered_search_feed_stage(jsonb)',
    'sessions.buffered_search_gate_for(text,text,text,text,text,text,text,text,boolean,text,jsonb)',
    'sessions.buffered_session_stages_for(text,text,text,text,text,text,text,text,boolean,text)',
    'sessions.buffered_session_stages_for_target(text,text,text,text,text,text,text,text,boolean,text)',
    'sessions.buffered_session_stages_for_target_paged(text,text,text,text,text,text,text,text,boolean,text,jsonb,integer)',
    'sessions.buffered_sessions_for(text,timestamp with time zone,text,text,integer,text,text,text,text,text,boolean,text)',
    'sessions.buffered_turn_sources_for(text,text,text,text,text,text,boolean,text,text)',
    'sessions.canonical_feature_changed(jsonb,jsonb,jsonb,jsonb,jsonb)',
    'sessions.canonical_feature_document_finish(bigint,jsonb,text,text,text,text,text)',
    'sessions.canonical_feature_journal_seed(bigint,text)',
    'sessions.canonical_feature_page_ack_fence()',
    'sessions.canonical_project_event_ack_v1(jsonb)',
    'sessions.canonical_project_event_read_v1(jsonb)',
    'sessions.canonical_project_events_claim_v1(jsonb)',
    'sessions.canonical_project_events_journal_changed()',
    'sessions.canonical_project_events_pending_v1(jsonb)',
    'sessions.canonical_project_events_release_v1(jsonb)',
    'sessions.canonical_project_events_sent_v1(jsonb)',
    'sessions.capture_session_replay_pages(text,text,text,text)',
    'sessions.claim_search_feature_copy(text,text,text,uuid)',
    'sessions.claim_search_jobs_v1(integer)',
    'sessions.claim_search_probe_v1()',
    'sessions.claim_session_analysis_cache()',
    'sessions.claim_session_brief_documents(uuid,integer)',
    'sessions.claim_session_large_read(uuid,integer)',
    'sessions.commit_search_feature_copy(text,text,uuid,bigint,text,jsonb,timestamp with time zone)',
    'sessions.coordination_advisor_analysis_revisions_v1(text,text,jsonb)',
    'sessions.coordination_advisor_dirty_backstop_v1(text[],text,text,integer)',
    'sessions.coordination_advisor_dirty_claim_v1(text[],integer)',
    'sessions.coordination_advisor_dirty_finish_v1(text,text,uuid,uuid,boolean)',
    'sessions.coordination_advisor_dirty_mark_v1(text,text)',
    'sessions.coordination_advisor_output_facts_v1(text,text,timestamp with time zone,timestamp with time zone,text,integer)',
    'sessions.coordination_advisor_usage_facts_v1(text,text,timestamp with time zone,timestamp with time zone,text,integer)',
    'sessions.coordination_advisor_write_facts_v1(text,text,timestamp with time zone,timestamp with time zone,text,integer)',
    'sessions.coordination_advisories_ack_v1(text,text,text,text,text)',
    'sessions.coordination_advisories_ack_v2(text,text,text,text,text,uuid)',
    'sessions.coordination_advisories_mark_delivered_v1(text,text,text,text,text)',
    'sessions.coordination_advisories_pending_for_v1(text,text,text,text)',
    'sessions.coordination_advisories_pending_for_v2(text,text,text,text,integer)',
    'sessions.coordination_advisories_pending_for_v3(text,text,text,text,integer)',
    'sessions.coordination_advisories_recent_v1(text,text,timestamp with time zone)',
    'sessions.coordination_advisories_sweep_v1()',
    'sessions.coordination_advisories_upsert_v1(text,text,jsonb)',
    'sessions.coordination_advisories_upsert_v2(text,text,jsonb)',
    'sessions.coordination_output_facts_for(text,timestamp with time zone,timestamp with time zone,text,integer)',
    'sessions.coordination_write_facts_for(text,timestamp with time zone,timestamp with time zone,text,integer)',
    'sessions.digest_narrative_read(text,date,text,text)',
    'sessions.digest_narrative_upsert(text,text,date,text,text,text,text,text,timestamp with time zone)',
    'sessions.discover_session_large_reads()',
    'sessions.enqueue_managed_search_wake_v1(jsonb,uuid)',
    'sessions.enqueue_session_analysis_cache(text,text,text,text)',
    'sessions.enqueue_session_large_read(text,text,text,text)',
    'sessions.finish_canonical_copy(bigint,jsonb,text,text,text,text)',
    'sessions.finish_search_feature_copy(text,text,uuid,bigint,text,text)',
    'sessions.finish_session_analysis_cache(text,text,text,text,bigint,text,uuid,text)',
    'sessions.heartbeat_search_feature_copy(text,text,uuid,bigint)',
    'sessions.heartbeat_session_analysis_cache(text,text,text,text,bigint,text,uuid)',
    'sessions.heartbeat_session_large_read(text,text,text,text,uuid)',
    'sessions.ingest_acquire_slot(jsonb)',
    'sessions.ingest_acquisition_enroll_begin(jsonb)',
    'sessions.ingest_acquisition_enroll_complete(jsonb)',
    'sessions.ingest_acquisition_install(jsonb)',
    'sessions.ingest_acquisition_rebind_origin(jsonb)',
    'sessions.ingest_acquisition_revoke(jsonb)',
    'sessions.ingest_acquisition_set_hooks(boolean)',
    'sessions.ingest_acquisition_status(jsonb)',
    'sessions.ingest_babysitter_retention_claim(jsonb)',
    'sessions.ingest_babysitter_retention_complete(jsonb)',
    'sessions.ingest_babysitter_retention_fence(jsonb)',
    'sessions.ingest_babysitter_retention_obligation(jsonb)',
    'sessions.ingest_babysitter_retention_register(jsonb)',
    'sessions.ingest_babysitter_retention_written(jsonb)',
    'sessions.ingest_bookkeeping_cleanup_custody(jsonb)',
    'sessions.ingest_bookkeeping_cleanup_decisions(jsonb)',
    'sessions.ingest_bookkeeping_cleanup_seats(jsonb)',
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
    'sessions.ingest_erase_fence_index_guard()',
    'sessions.ingest_erase_fence_index_lock()',
    'sessions.ingest_fanout_fence(jsonb)',
    'sessions.ingest_frozen_source_receipt(jsonb)',
    'sessions.ingest_frozen_source_witness(jsonb)',
    'sessions.ingest_history_control_changed()',
    'sessions.ingest_history_directory_state()',
    'sessions.ingest_history_inventory_claim(jsonb)',
    'sessions.ingest_history_inventory_finish(jsonb)',
    'sessions.ingest_history_inventory_heartbeat(jsonb)',
    'sessions.ingest_history_inventory_page(jsonb)',
    'sessions.ingest_history_inventory_refs(jsonb)',
    'sessions.ingest_history_mask_get(jsonb)',
    'sessions.ingest_history_mask_register(jsonb)',
    'sessions.ingest_history_native_changed()',
    'sessions.ingest_history_plan_carriers_page(jsonb)',
    'sessions.ingest_history_plan_claim(jsonb)',
    'sessions.ingest_history_plan_heartbeat(jsonb)',
    'sessions.ingest_history_plan_refs_page(jsonb)',
    'sessions.ingest_history_scope_begin(jsonb)',
    'sessions.ingest_history_scope_build_keys(jsonb)',
    'sessions.ingest_history_scope_capture(jsonb)',
    'sessions.ingest_history_scope_install(jsonb)',
    'sessions.ingest_history_scope_pointer_page(uuid,integer,integer)',
    'sessions.ingest_history_sync_pointer()',
    'sessions.ingest_legacy_export_scope_authority_register(jsonb)',
    'sessions.ingest_operator_erase_receipt(text,text,text,text)',
    'sessions.ingest_operator_erase_record_step(text,text,text,text,text,text,bigint,text)',
    'sessions.ingest_operator_erase_session(text,text,text,text,text,text,text)',
    'sessions.ingest_operator_runtime_authorize(text,text,text,text,uuid)',
    'sessions.ingest_operator_runtime_authorize_azure(text,text,text,text,uuid,text,text)',
    'sessions.ingest_operator_runtime_begin(text,text,text,text,text,text,text,text,text,text)',
    'sessions.ingest_operator_runtime_begin_azure(text,text,text,text,text,text,text,text,text,text,text)',
    'sessions.ingest_operator_runtime_erased(text,text,text,text)',
    'sessions.ingest_operator_runtime_metadata_guard()',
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
    'sessions.ingest_operator_runtime_upsert(jsonb,text,text)',
    'sessions.ingest_operator_runtime_upsert_azure(jsonb,text,text,text)',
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
    'sessions.ingest_privacy_authority_guard()',
    'sessions.ingest_privacy_eraser_groups()',
    'sessions.ingest_privacy_eraser_page(jsonb)',
    'sessions.ingest_privacy_eraser_state()',
    'sessions.ingest_privacy_eraser_still_fenced(jsonb)',
    'sessions.ingest_publication_abandon(jsonb)',
    'sessions.ingest_publication_candidates(jsonb)',
    'sessions.ingest_publication_claim(jsonb)',
    'sessions.ingest_publication_claim_origin(jsonb,text,text)',
    'sessions.ingest_publication_defer(jsonb)',
    'sessions.ingest_publication_gc_claim(jsonb)',
    'sessions.ingest_publication_gc_claim_origin(jsonb,text,text)',
    'sessions.ingest_publication_gc_finish(jsonb)',
    'sessions.ingest_publication_gc_finish_origin(jsonb,text,text)',
    'sessions.ingest_publication_guard_pointer()',
    'sessions.ingest_publication_heartbeat(jsonb)',
    'sessions.ingest_publication_namespace_move(jsonb,text,text,text,text)',
    'sessions.ingest_publication_origin_attempt(jsonb,text,text,boolean)',
    'sessions.ingest_publication_origin_check(uuid,text,text)',
    'sessions.ingest_publication_origin_derived(jsonb,text,text,boolean)',
    'sessions.ingest_publication_origin_immutable()',
    'sessions.ingest_publication_prepare(jsonb)',
    'sessions.ingest_publication_prepare_azure(jsonb,text)',
    'sessions.ingest_publication_prepare_images(jsonb,text)',
    'sessions.ingest_publication_prepare_origin(jsonb,text,text)',
    'sessions.ingest_publication_publish(jsonb)',
    'sessions.ingest_publication_register_objects(jsonb)',
    'sessions.ingest_publication_register_objects_origin(jsonb,text,text)',
    'sessions.ingest_publication_register_objects_unbound_062590(jsonb)',
    'sessions.ingest_publication_retire_fence()',
    'sessions.ingest_release_slot(jsonb)',
    'sessions.ingest_reset_uploaded_sessions(jsonb)',
    'sessions.ingest_seed_close_baseline()',
    'sessions.ingest_seed_fence_baseline(jsonb)',
    'sessions.ingest_seed_fences(jsonb)',
    'sessions.ingest_seed_proven_records(jsonb)',
    'sessions.ingest_seed_records(jsonb)',
    'sessions.ingest_seed_scope_capture(jsonb)',
    'sessions.ingest_seed_scope_page(jsonb)',
    'sessions.ingest_seed_source_changed()',
    'sessions.ingest_selfhost_set_session_uploads(jsonb)',
    'sessions.ingest_set_session_uploads(jsonb)',
    'sessions.ingest_set_session_uploads_internal(jsonb)',
    'sessions.ingest_source_control_begin(jsonb)',
    'sessions.ingest_source_control_complete(jsonb)',
    'sessions.ingest_turn_capability(jsonb)',
    'sessions.ingest_turn_fences_import(jsonb)',
    'sessions.ingest_turn_register(jsonb)',
    'sessions.initialize_search_feature_baseline(text,text,uuid,bigint,text,bigint)',
    'sessions.legacy_export_privacy_authority_ready()',
    'sessions.legacy_export_privacy_eraser_activation()',
    'sessions.legacy_export_privacy_eraser_heartbeat()',
    'sessions.legacy_export_privacy_eraser_page(jsonb)',
    'sessions.legacy_export_privacy_eraser_still_fenced(jsonb)',
    'sessions.legacy_export_privacy_readiness_clear()',
    'sessions.list_session_directory(text,text[],text[],text,text[],text,timestamp with time zone,timestamp with time zone,timestamp with time zone,timestamp with time zone,text[],text[],timestamp with time zone,text,text,integer)',
    'sessions.list_session_directory_events(text,text[],text[],text,text[],text,timestamp with time zone,timestamp with time zone,timestamp with time zone,timestamp with time zone,text[],text[],timestamp with time zone,text,text,integer,text)',
    'sessions.list_session_directory_for(text,text[],text[],text,text[],text,timestamp with time zone,timestamp with time zone,timestamp with time zone,timestamp with time zone,text[],text[],timestamp with time zone,text,text,integer)',
    'sessions.list_session_directory_readiness_for(text,text[],text[],text,text[],text,timestamp with time zone,timestamp with time zone,timestamp with time zone,timestamp with time zone,text[],text[],timestamp with time zone,text,text,integer,boolean)',
    'sessions.managed_search_wake_v1(jsonb,uuid)',
    'sessions.operator_erase_admission_v1(boolean)',
    'sessions.operator_erase_install_mode_v1()',
    'sessions.operator_erase_mode_text()',
    'sessions.operator_erase_receipt_class()',
    'sessions.operator_erase_worker_history_v1()',
    'sessions.operator_user_erase_heads_guard()',
    'sessions.output_facts_coverage_for(text,timestamp with time zone,timestamp with time zone)',
    'sessions.output_facts_erase(text,text,text,text[])',
    'sessions.output_facts_events_for(text,timestamp with time zone,timestamp with time zone,text,integer)',
    'sessions.output_facts_outputs_for(text,timestamp with time zone,timestamp with time zone,text,integer)',
    'sessions.output_facts_reconcile(text,text,text,text[],text,jsonb,jsonb,boolean,bigint)',
    'sessions.output_facts_record_state(text,text,text,text[],text,boolean,timestamp with time zone,timestamp with time zone,bigint,timestamp with time zone)',
    'sessions.output_facts_state(text,text,text,text[],text)',
    'sessions.pipeline_events_maintain(interval,integer)',
    'sessions.publish_session_analysis_cache(text,text,text,text,bigint,text,timestamp with time zone,text,text,text,text,text,text,integer,uuid)',
    'sessions.publish_session_large_read(text,text,text,text,bigint,text,jsonb,text,text,text,text,text,integer,uuid)',
    'sessions.publish_session_replay_pages(text,text,text,text,bigint,text,jsonb,text,text,text,text,text,integer)',
    'sessions.purge_session_analysis_for_owned(text,text,text)',
    'sessions.purge_session_analysis_for_owned(text,text,text,jsonb)',
    'sessions.query_session_directory_activity_for(text,timestamp with time zone,timestamp with time zone,text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],boolean,text[],text[],text,text[],text,timestamp with time zone,timestamp with time zone,timestamp with time zone,timestamp with time zone)',
    'sessions.query_session_directory_for(text,text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],boolean,text[],text[],text,text[],text,timestamp with time zone,timestamp with time zone,timestamp with time zone,timestamp with time zone,timestamp with time zone,text,text,integer)',
    'sessions.query_session_directory_readiness_for(text,text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],boolean,text[],text[],text,text[],text,timestamp with time zone,timestamp with time zone,timestamp with time zone,timestamp with time zone,timestamp with time zone,text,text,integer,boolean)',
    'sessions.queue_session_brief_document(jsonb)',
    'sessions.read_api_token_delete_by_hash(text,text)',
    'sessions.read_api_token_delete_for(text,text,text,text)',
    'sessions.read_api_token_issue(text,text,text,text,text,text,text,text,timestamp with time zone,text,timestamp with time zone,text,timestamp with time zone)',
    'sessions.read_api_token_issue_v2(text,text,text,text,text,text,text,text,timestamp with time zone,text,timestamp with time zone,text,timestamp with time zone,text)',
    'sessions.read_api_token_refresh(text,text,text,text,text,text,timestamp with time zone,text,timestamp with time zone,timestamp with time zone)',
    'sessions.read_api_token_sweep_expired(timestamp with time zone)',
    'sessions.read_api_token_verify(text,timestamp with time zone)',
    'sessions.register_search_feature_source(text,text,text,text,text)',
    'sessions.relayfacts_claims_fence_guard_v1()',
    'sessions.relayfacts_claims_insert_v1(text,text,jsonb)',
    'sessions.relayfacts_claims_supersede_v1(text,text,uuid,uuid)',
    'sessions.relayfacts_claims_v1(text,text,text,text,timestamp with time zone,integer)',
    'sessions.relayfacts_evidence_erase_session_azure_v1(text,text,text,text,uuid,text,text)',
    'sessions.relayfacts_evidence_erase_session_v1(text,text,text,text,uuid)',
    'sessions.relayfacts_evidence_fence_guard_v1()',
    'sessions.relayfacts_insert_v1(text,text,jsonb)',
    'sessions.relayfacts_list_v1(text,text,text,timestamp with time zone,uuid,integer)',
    'sessions.relayfacts_supersede_v1(text,text,uuid,uuid)',
    'sessions.relayfacts_topics_v1(text,text)',
    'sessions.relayfacts_user_erase_guard_v1()',
    'sessions.relayfacts_user_erase_lock_v1()',
    'sessions.relayfacts_validate_coverage_v1(jsonb)',
    'sessions.repo_visibility_ids(text,uuid)',
    'sessions.request_session_analysis_cache(text,text,text)',
    'sessions.resume_search_contention_v1(bigint,text)',
    'sessions.retry_session_brief_documents(uuid,text)',
    'sessions.retry_session_large_read(text,text,text,text,uuid,text)',
    'sessions.route_session_large_read(text,text,text,text)',
    'sessions.search_job_claim_attempts_v1()',
    'sessions.search_reconcile_abandon_v1(bigint,uuid,text)',
    'sessions.search_reconcile_advance_v1(bigint,uuid,text,text,text[],bigint,bigint,boolean)',
    'sessions.search_reconcile_claim_v1(text,text,text,text,text,bigint,text,integer)',
    'sessions.search_reconcile_diff_page_v1(bigint,uuid,text,text,integer,text)',
    'sessions.search_reconcile_erase_scope_v1(text,text,text,text[])',
    'sessions.search_reconcile_finish_v1(bigint,uuid)',
    'sessions.search_reconcile_stage_batch_v1(bigint,uuid,text,smallint,jsonb,text)',
    'sessions.search_session_directory(text,text,text,text,text,boolean,text,text,text,text,text,timestamp with time zone,timestamp with time zone,text,timestamp with time zone,text,text,text,integer)',
    'sessions.session_analysis_cache_demand(text,text,text,text,boolean)',
    'sessions.session_analysis_cutover_free(text,text,text,text,timestamp with time zone)',
    'sessions.session_analysis_neon_free(text,text,text)',
    'sessions.session_analysis_schedule_candidates_v1(integer,integer,integer)',
    'sessions.session_analysis_schedule_job_v1(uuid)',
    'sessions.session_analysis_schedule_v1(text,text,text,integer,integer,integer,bigint,bigint)',
    'sessions.session_analysis_source_revision(text,text,text)',
    'sessions.session_analysis_v2_forget()',
    'sessions.session_brief(text,text,text)',
    'sessions.session_brief_document_authority(text,text[],text[])',
    'sessions.session_brief_document_changed()',
    'sessions.session_brief_summary_for(text,text,text)',
    'sessions.session_brief_titles_for(text,text[],text[])',
    'sessions.session_briefs_forget()',
    'sessions.session_created_v1_claim(jsonb)',
    'sessions.session_created_v1_erase_deselected()',
    'sessions.session_created_v1_erase_fenced()',
    'sessions.session_created_v1_erase_reset()',
    'sessions.session_created_v1_erase_user()',
    'sessions.session_created_v1_live_start(jsonb)',
    'sessions.session_created_v1_prepare(jsonb)',
    'sessions.session_created_v1_record_claim()',
    'sessions.session_created_v1_record_deleted()',
    'sessions.session_created_v1_record_seen()',
    'sessions.session_created_v1_s3_pending(jsonb)',
    'sessions.session_created_v1_s3_resolve(jsonb)',
    'sessions.session_created_v1_settle(jsonb)',
    'sessions.session_desktop_catalog_mark_parents()',
    'sessions.session_desktop_catalog_projected()',
    'sessions.session_desktop_catalog_reproject_page(text,text,text,text,integer)',
    'sessions.session_desktop_catalog_requeue_watchers()',
    'sessions.session_directory_activity(text,timestamp with time zone,timestamp with time zone)',
    'sessions.session_directory_activity_for(text,timestamp with time zone,timestamp with time zone)',
    'sessions.session_directory_analysis_cache(text,text,text)',
    'sessions.session_directory_companions_follow()',
    'sessions.session_directory_desktop_catalog(text,text,text)',
    'sessions.session_directory_event_activity(text,timestamp with time zone,timestamp with time zone)',
    'sessions.session_directory_forget_catalog()',
    'sessions.session_directory_history_summary(text,text,text,text)',
    'sessions.session_directory_pointers(text,text,text)',
    'sessions.session_directory_readiness()',
    'sessions.session_directory_record_fences()',
    'sessions.session_directory_replay_pages(text,text,text)',
    'sessions.session_directory_users_for(text,timestamp with time zone,timestamp with time zone,integer)',
    'sessions.session_directory_work_group_evidence_guard()',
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
    'sessions.session_index_namespace_changed()',
    'sessions.session_intel_controls_v1(text,text)',
    'sessions.session_intel_workspace_alerts_v1(text,text,integer)',
    'sessions.session_intel_workspace_claims_v1(text,text,text[],integer)',
    'sessions.session_publication_is_managed(text,text,text,text,text)',
    'sessions.session_publication_lock(jsonb)',
    'sessions.session_publication_probe(jsonb)',
    'sessions.session_publication_register_object(jsonb)',
    'sessions.session_publication_register_object_origin(jsonb,text,text)',
    'sessions.session_publication_register_object_unbound_062590(jsonb)',
    'sessions.session_replay_directory_changed()',
    'sessions.session_replay_source_snapshot(text,text,text,text)',
    'sessions.session_replay_sources_changed()',
    'sessions.session_share_check_for(text,text,text,timestamp with time zone)',
    'sessions.session_summary_activity_for(text,timestamp with time zone,timestamp with time zone)',
    'sessions.set_session_brief_documents_live(boolean)',
    'sessions.set_session_desktop_catalog_forget_tracking(boolean)',
    'sessions.set_session_state_for_publication(text,text,text,text,text,text,bigint,text,timestamp with time zone,text)',
    'sessions.settle_search_job_v1(bigint,uuid,text)',
    'sessions.staged_facts_read_v1(bigint,uuid,text,text,text[],bigint,integer)',
    'sessions.staged_facts_reconcile_v1(bigint,uuid,text,text,text,text[],text,boolean,bigint)',
    'sessions.staged_facts_seal_v1(bigint,uuid)',
    'sessions.staged_facts_stage_v1(bigint,uuid,jsonb,integer,boolean)',
    'sessions.staged_facts_status_v1(bigint,uuid)',
    'sessions.summary_erase_statement_gate()',
    'sessions.summary_publish_v1(jsonb)',
    'sessions.summary_regeneration_audit_append_v1(jsonb)',
    'sessions.summary_regeneration_audit_forget()',
    'sessions.summary_regeneration_audit_purge_v1(integer)',
    'sessions.summary_stamp_turns_v1(text,text,text,text,text,text,bigint,integer)',
    'sessions.summary_write_fenced_v1(text,text,text,text[])',
    'sessions.upload_consent_apply_v1(text,text,text,jsonb,boolean,bigint)',
    'sessions.upload_consent_snapshot_v1(text,text,text,text,jsonb,bigint)',
    'sessions.work_group_evidence_catch_up_run_v1(integer)',
    'sessions.work_group_evidence_catch_up_v1(integer)',
    'sessions.work_groups_erase_directory_v1()',
    'sessions.work_groups_page_v1(text,text,text,text,text,integer)',
    'sessions.work_groups_publish_v1(text,text,jsonb)',
    'sessions.work_groups_spawn_rows_v1(text,text,integer)',
    'sessions.work_groups_task_rows_v1(text,text,integer)',
    'sessions.work_groups_workspaces_v1(text[],text,text,integer)'
  ]::text[];
  v_runtime_fns text[] := ARRAY[
    'sessions.ack_session_brief_documents(uuid,jsonb)',
    'sessions.applied_repo_evidence(jsonb,jsonb)',
    'sessions.backfill_session_brief_documents(integer)',
    'sessions.canonical_remote(text)',
    'sessions.capture_session_replay_pages(text,text,text,text)',
    'sessions.claim_search_feature_copy(text,text,text,uuid)',
    'sessions.claim_search_jobs_v1(integer)',
    'sessions.claim_search_probe_v1()',
    'sessions.claim_session_analysis_cache()',
    'sessions.claim_session_brief_documents(uuid,integer)',
    'sessions.claim_session_large_read(uuid,integer)',
    'sessions.clean_root_commit(text)',
    'sessions.commit_search_feature_copy(text,text,uuid,bigint,text,jsonb,timestamp with time zone)',
    'sessions.coordination_advisor_analysis_revisions_v1(text,text,jsonb)',
    'sessions.coordination_advisor_dirty_backstop_v1(text[],text,text,integer)',
    'sessions.coordination_advisor_dirty_claim_v1(text[],integer)',
    'sessions.coordination_advisor_dirty_finish_v1(text,text,uuid,uuid,boolean)',
    'sessions.coordination_advisor_dirty_mark_v1(text,text)',
    'sessions.coordination_advisor_output_facts_v1(text,text,timestamp with time zone,timestamp with time zone,text,integer)',
    'sessions.coordination_advisor_usage_facts_v1(text,text,timestamp with time zone,timestamp with time zone,text,integer)',
    'sessions.coordination_advisor_write_facts_v1(text,text,timestamp with time zone,timestamp with time zone,text,integer)',
    'sessions.coordination_advisories_mark_delivered_v1(text,text,text,text,text)',
    'sessions.coordination_advisories_recent_v1(text,text,timestamp with time zone)',
    'sessions.coordination_advisories_sweep_v1()',
    'sessions.coordination_advisories_upsert_v1(text,text,jsonb)',
    'sessions.coordination_advisories_upsert_v2(text,text,jsonb)',
    'sessions.discover_session_large_reads()',
    'sessions.enqueue_session_analysis_cache(text,text,text,text)',
    'sessions.enqueue_session_large_read(text,text,text,text)',
    'sessions.finish_search_feature_copy(text,text,uuid,bigint,text,text)',
    'sessions.finish_session_analysis_cache(text,text,text,text,bigint,text,uuid,text)',
    'sessions.heartbeat_search_feature_copy(text,text,uuid,bigint)',
    'sessions.heartbeat_session_analysis_cache(text,text,text,text,bigint,text,uuid)',
    'sessions.heartbeat_session_large_read(text,text,text,text,uuid)',
    'sessions.ingest_turn_fences_import(jsonb)',
    'sessions.initialize_search_feature_baseline(text,text,uuid,bigint,text,bigint)',
    'sessions.jwt_org_id()',
    'sessions.jwt_workspace_ids()',
    'sessions.legacy_remote(text)',
    'sessions.lock_repo_catalog(text)',
    'sessions.member_of(text,text[])',
    'sessions.publish_session_analysis_cache(text,text,text,text,bigint,text,timestamp with time zone,text,text,text,text,text,text,integer,uuid)',
    'sessions.publish_session_large_read(text,text,text,text,bigint,text,jsonb,text,text,text,text,text,integer,uuid)',
    'sessions.publish_session_replay_pages(text,text,text,text,bigint,text,jsonb,text,text,text,text,text,integer)',
    'sessions.register_search_feature_source(text,text,text,text,text)',
    'sessions.relayfacts_claims_insert_v1(text,text,jsonb)',
    'sessions.relayfacts_claims_supersede_v1(text,text,uuid,uuid)',
    'sessions.relayfacts_claims_v1(text,text,text,text,timestamp with time zone,integer)',
    'sessions.relayfacts_insert_v1(text,text,jsonb)',
    'sessions.relayfacts_supersede_v1(text,text,uuid,uuid)',
    'sessions.repo_backfill_report()',
    'sessions.repo_backfill_step(integer,text)',
    'sessions.repo_group(text,uuid)',
    'sessions.repo_live(text,uuid)',
    'sessions.repo_visibility_ids(text,uuid)',
    'sessions.repos_maintain(integer)',
    'sessions.resolve_repo(text,text,text,timestamp with time zone)',
    'sessions.retry_session_brief_documents(uuid,text)',
    'sessions.retry_session_large_read(text,text,text,text,uuid,text)',
    'sessions.route_session_large_read(text,text,text,text)',
    'sessions.session_analysis_cutover_free(text,text,text,text,timestamp with time zone)',
    'sessions.session_analysis_neon_free(text,text,text)',
    'sessions.session_analysis_schedule_candidates_v1(integer,integer,integer)',
    'sessions.session_analysis_schedule_job_v1(uuid)',
    'sessions.session_analysis_schedule_v1(text,text,text,integer,integer,integer,bigint,bigint)',
    'sessions.session_analysis_source_revision(text,text,text)',
    'sessions.session_directory_project_text(text,text,text)',
    'sessions.session_directory_search_text(text,text,text,text,text,text,text,text)',
    'sessions.session_index_batch(jsonb)',
    'sessions.session_index_scrub_sticky()',
    'sessions.session_intel_controls_v1(text,text)',
    'sessions.session_publication_is_managed(text,text,text,text,text)',
    'sessions.session_publication_lock(jsonb)',
    'sessions.session_publication_probe(jsonb)',
    'sessions.session_publication_register_object(jsonb)',
    'sessions.session_publication_register_object_origin(jsonb,text,text)',
    'sessions.set_session_state(text,text,text,text,text,text,timestamp with time zone)',
    'sessions.set_session_state_for_publication(text,text,text,text,text,text,bigint,text,timestamp with time zone,text)',
    'sessions.settle_search_job_v1(bigint,uuid,text)',
    'sessions.summary_publish_v1(jsonb)',
    'sessions.summary_regeneration_audit_append_v1(jsonb)',
    'sessions.summary_regeneration_audit_purge_v1(integer)',
    'sessions.summary_stamp_turns_v1(text,text,text,text,text,text,bigint,integer)',
    'sessions.summary_write_fenced_v1(text,text,text,text[])',
    'sessions.upsert_machine(text,text,text,text,text,text,timestamp with time zone)',
    'sessions.upsert_session_index(jsonb)',
    'sessions.work_group_evidence_catch_up_run_v1(integer)',
    'sessions.work_group_evidence_catch_up_v1(integer)',
    'sessions.work_groups_publish_v1(text,text,jsonb)',
    'sessions.work_groups_spawn_rows_v1(text,text,integer)',
    'sessions.work_groups_task_rows_v1(text,text,integer)',
    'sessions.work_groups_workspaces_v1(text[],text,text,integer)'
  ]::text[];
  v_runtime text := '__RUNTIME_ROLE__';
  v_cmd record;
  v_fn record;
  v_targets oid[] := '{}';
  v_ctors oid[];
  v_all boolean := false;
  v_defaults boolean := false;
  v_bad text[] := '{}';
  v_sig text;
  v_allowed text[];
  v_entries text[];
BEGIN
  IF v_ns IS NULL THEN
    RETURN;
  END IF;
  -- By catalog oid, not by name: the issuer needs no privilege on schema hoopdb_boundary.
  SELECT p.proowner INTO v_owner FROM pg_catalog.pg_event_trigger e
    JOIN pg_catalog.pg_proc p ON p.oid = e.evtfoid
   WHERE e.evtname = 'hoopdb_sessions_function_boundary';
  IF v_owner IS NULL THEN
    RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'sessions function boundary: trigger definition not found';
  END IF;
  FOR v_cmd IN SELECT * FROM pg_catalog.pg_event_trigger_ddl_commands() LOOP
    IF v_cmd.classid = 'pg_catalog.pg_proc'::pg_catalog.regclass THEN
      IF (SELECT p.pronamespace FROM pg_catalog.pg_proc p WHERE p.oid = v_cmd.objid) = v_ns THEN
        v_targets := v_targets || v_cmd.objid;
        IF v_cmd.command_tag IN ('CREATE FUNCTION', 'CREATE PROCEDURE', 'CREATE AGGREGATE') THEN
          EXECUTE pg_catalog.format('REVOKE ALL ON ROUTINE %s FROM PUBLIC', v_cmd.objid::pg_catalog.regprocedure);
        END IF;
      END IF;
    ELSIF v_cmd.classid = 'pg_catalog.pg_type'::pg_catalog.regclass THEN
      -- CREATE TYPE ... AS RANGE creates constructor functions (range and multirange)
      -- with the built-in PUBLIC EXECUTE, owned by the bootstrap superuser: check them
      -- (the owner check then aborts the command unless the issuer could revoke).
      IF (SELECT t.typnamespace FROM pg_catalog.pg_type t WHERE t.oid = v_cmd.objid) = v_ns THEN
        -- One REVOKE for all of them: it fires this trigger again, which must not see a
        -- constructor still PUBLIC-executable.
        SELECT pg_catalog.array_agg(p.oid) INTO v_ctors FROM pg_catalog.pg_proc p
         WHERE p.pronamespace = v_ns AND p.proacl IS NULL
           AND (p.prorettype = v_cmd.objid
                OR p.prorettype IN (SELECT r.rngmultitypid FROM pg_catalog.pg_range r WHERE r.rngtypid = v_cmd.objid));
        IF v_ctors IS NOT NULL THEN
          v_targets := v_targets || v_ctors;
          EXECUTE pg_catalog.format('REVOKE ALL ON ROUTINE %s FROM PUBLIC',
            (SELECT pg_catalog.string_agg(o::pg_catalog.regprocedure::text, ', ') FROM pg_catalog.unnest(v_ctors) o));
        END IF;
      END IF;
    ELSIF v_cmd.command_tag IN ('GRANT', 'REVOKE') THEN
      IF v_cmd.object_type IN ('FUNCTION', 'PROCEDURE', 'ROUTINE') THEN
        v_all := true;
      END IF;
    ELSIF v_cmd.command_tag = 'ALTER DEFAULT PRIVILEGES' THEN
      v_defaults := true;
    ELSIF v_cmd.command_tag IN ('CREATE EXTENSION', 'ALTER EXTENSION', 'ALTER SCHEMA') THEN
      v_all := true;
    END IF;
  END LOOP;
  FOR v_fn IN
    SELECT p.oid, p.proowner, p.prosecdef, p.proacl FROM pg_catalog.pg_proc p
     WHERE p.pronamespace = v_ns AND (v_all OR p.oid = ANY (v_targets))
     ORDER BY p.oid
  LOOP
    v_sig := v_fn.oid::pg_catalog.regprocedure::text;
    IF v_fn.proowner <> v_owner THEN
      v_bad := v_bad || pg_catalog.format('%s is owned by %s, not the migration owner', v_sig, v_fn.proowner::pg_catalog.regrole);
    END IF;
    v_allowed := coalesce(
      (SELECT pg_catalog.array_agg(pg_catalog.replace(e, '<owner>', v_fn.proowner::pg_catalog.regrole::text))
         FROM pg_catalog.jsonb_array_elements_text(v_manifest -> v_sig) e),
      ARRAY[v_fn.proowner::pg_catalog.regrole::text || ':EXECUTE']);
    IF v_fn.proacl IS NULL THEN
      v_entries := ARRAY['PUBLIC:EXECUTE'];
    ELSE
      SELECT pg_catalog.array_agg(
               CASE WHEN a.grantee = 0 THEN 'PUBLIC' ELSE a.grantee::pg_catalog.regrole::text END
               || ':' || a.privilege_type || CASE WHEN a.is_grantable THEN '*' ELSE '' END)
        INTO v_entries FROM pg_catalog.aclexplode(v_fn.proacl) a;
    END IF;
    IF NOT (coalesce(v_entries, '{}') <@ v_allowed) AND v_sig = ANY (v_runtime_fns) THEN
      v_allowed := v_allowed || (pg_catalog.quote_ident(v_runtime) || ':EXECUTE');
    END IF;
    IF NOT (coalesce(v_entries, '{}') <@ v_allowed) THEN
      v_bad := v_bad || pg_catalog.format('%s has EXECUTE outside the manifest: %s', v_sig, pg_catalog.array_to_string(v_entries, ','));
    END IF;
    IF v_fn.prosecdef AND NOT (v_sig = ANY (v_secdef)) THEN
      v_bad := v_bad || pg_catalog.format('%s is SECURITY DEFINER outside the reviewed list', v_sig);
    END IF;
  END LOOP;
  IF v_defaults OR v_all THEN
    FOR v_fn IN
      SELECT d.defaclrole, a.grantee FROM pg_catalog.pg_default_acl d, pg_catalog.aclexplode(d.defaclacl) a
       WHERE d.defaclnamespace = v_ns AND d.defaclobjtype = 'f' AND a.grantee <> d.defaclrole
    LOOP
      v_bad := v_bad || pg_catalog.format('a sessions-scoped function default of %s grants %s',
        v_fn.defaclrole::pg_catalog.regrole, CASE WHEN v_fn.grantee = 0 THEN 'PUBLIC' ELSE v_fn.grantee::pg_catalog.regrole::text END);
    END LOOP;
  END IF;
  IF pg_catalog.cardinality(v_bad) > 0 THEN
    RAISE EXCEPTION USING ERRCODE = '42501',
      MESSAGE = 'sessions function boundary: ' || pg_catalog.array_to_string(v_bad, '; ');
  END IF;
END
$boundary$;
BEGIN
  EXECUTE pg_catalog.format(
    'CREATE OR REPLACE FUNCTION hoopdb_boundary.sessions_function_boundary() RETURNS event_trigger LANGUAGE plpgsql VOLATILE SECURITY INVOKER SET search_path = pg_catalog, pg_temp AS %L',
    pg_catalog.replace(v_body, '__RUNTIME_ROLE__', v_role));
END
$install_fn$;
REVOKE ALL ON FUNCTION hoopdb_boundary.sessions_function_boundary() FROM PUBLIC;
DO $install$
DECLARE
  v_tags text[] := ARRAY[
    'ALTER AGGREGATE',
    'ALTER DEFAULT PRIVILEGES',
    'ALTER EXTENSION',
    'ALTER FUNCTION',
    'ALTER PROCEDURE',
    'ALTER ROUTINE',
    'ALTER SCHEMA',
    'CREATE AGGREGATE',
    'CREATE EXTENSION',
    'CREATE FUNCTION',
    'CREATE PROCEDURE',
    'CREATE TYPE',
    'GRANT',
    'REVOKE'
  ]::text[];
  v_row record;
BEGIN
  SELECT e.evtevent, e.evttags, e.evtenabled, e.evtfoid INTO v_row
    FROM pg_event_trigger e WHERE e.evtname = 'hoopdb_sessions_function_boundary';
  IF FOUND THEN
    IF v_row.evtevent <> 'ddl_command_end'
       OR (SELECT array_agg(t ORDER BY t) FROM unnest(v_row.evttags) t) IS DISTINCT FROM (SELECT array_agg(t ORDER BY t) FROM unnest(v_tags) t)
       OR v_row.evtenabled <> 'A'
       OR v_row.evtfoid <> 'hoopdb_boundary.sessions_function_boundary()'::regprocedure THEN
      RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'sessions function boundary bootstrap: an event trigger named hoopdb_sessions_function_boundary exists with another definition; an operator must decide';
    END IF;
    RETURN;
  END IF;
  BEGIN
    EXECUTE pg_catalog.format(
      'CREATE EVENT TRIGGER hoopdb_sessions_function_boundary ON ddl_command_end WHEN TAG IN (%s) EXECUTE FUNCTION hoopdb_boundary.sessions_function_boundary()',
      (SELECT string_agg(pg_catalog.quote_literal(t), ', ') FROM unnest(v_tags) t));
  EXCEPTION WHEN insufficient_privilege THEN
    RAISE EXCEPTION USING ERRCODE = '55000',
      MESSAGE = 'sessions function boundary bootstrap: CREATE EVENT TRIGGER was refused for ' || current_user
        || ' (needs Supabase supautils privileged role, or a superuser); nothing was created';
  END;
  -- ENABLE ALWAYS: an 'O' (origin) trigger is skipped in sessions with
  -- session_replication_role = replica (as dump/restore tooling sets); 'A' fires there too.
  EXECUTE 'ALTER EVENT TRIGGER hoopdb_sessions_function_boundary ENABLE ALWAYS';
END
$install$;
COMMIT;
