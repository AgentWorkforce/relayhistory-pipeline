-- Operator rollback artifact for 96bulls:0007_summary_erase_cutover.sql (full-H2 rollback; design accepted by
-- layered-sessions-pipeline, receipt 256127339607453696). Owner-run only, never a service RPC, never a migrator step:
-- it lives outside src/hoopdb/migrations and supabase/rollbacks, so forward migration bytes and the release generation
-- are unchanged. Applying it to a real database needs Khaliq's explicit approval.
--
-- Sequence (runbooks/hoopdb-0007-summary-cutover-rollback.md):
--   1. Quiesce writers and freeze transition writers: scale Bob Costas (summary-short/long) and Referee
--      (status-classify) to zero (H3 Bob needs the 0007 functions this file drops), and freeze operator erase (no erase
--      request, no worker-transition selection) from here until verified H2 PASS (step 5) or H3 recovery. This file
--      proves the whole path eligible under its locks, but those locks end at its COMMIT.
--   2. THIS FILE: removes every 0007 object and its ledger row, and sets the readiness marker to pending, so the database
--      can no longer claim the H3 PASS.
--   3. The upstream downs, newest first: 20261208030000, 20261208012000, 20261208011000.
--   4. The H2 tree's boundary wrapper (refreshReleaseBoundary) under the migrator lock: the H2 function boundary.
--   5. The H2 image's own migrator: restores the runtime role's session_summaries ACL (SELECT/INSERT/UPDATE/DELETE) and
--      readiness at the H2 generation. This file touches neither the runtime role's ACL nor the boundary.
--   6. Verify H2 (marker PASS at the H2 generation and the H2 boundary body), then 7. H2 images back in.
-- Each step is its own transaction: the whole sequence is NOT atomic. See the runbook for recovery at every boundary.
-- Between steps 2 and 5, H2-era summary writers get a retryable 42501: run 2-5 back to back with writers at zero.
--
-- Before any destructive statement, under its locks, it proves the WHOLE full-H2 path eligible: its own guards, and every
-- guard of the three upstream downs that run after it (their applied checksums, no later upstream step, and the 030000
-- data guard: no worker transition, no classified/unverified receipt, sweep row, outcome or sweep event). So no down can
-- first refuse after 0007 is gone.
-- One transaction: it either completes entirely or changes nothing (a refusal or a lock timeout rolls back).
-- Re-running after success is a no-op with a NOTICE. Any partial or foreign state refuses (55000) for manual review.
BEGIN ISOLATION LEVEL READ COMMITTED;
SET LOCAL lock_timeout = '5s';
-- The migrator's lock: no migrate run can interleave.
SELECT pg_advisory_xact_lock(961996,1);
-- GLOBAL EXCLUSIVE: waits for every in-flight summary/verdict statement (the 0007 statement gates hold it SHARED) and
-- blocks new ones, as erase admission does.
SELECT pg_advisory_xact_lock(961996,50000);
DO $rollback_0007$
DECLARE
  -- sha256 of src/hoopdb/migrations/0007_summary_erase_cutover.sql, as the migrator ledgers it (sha256Text).
  c_up_sha constant text := 'e51b7d32bd1a376c2ca8871cfa89f4ca39f87ea06faffda3ddcf06847ff01a68';
  c_step constant text := '96bulls:0007_summary_erase_cutover.sql';
  v_sha text;
  v_objects int;
  v_rows int;
  v_missing text;
  v_rels oid[];
  v_procs oid[];
  v_trigs oid[];
  v_cons oid[];
  v_types oid[];
  v_cols int2[];
  v_dependents text;
BEGIN
  IF to_regclass('sessions.__96bulls_migrations') IS NULL OR to_regclass('sessions.__96bulls_role_validation') IS NULL THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='0007 rollback: migration ledger and readiness marker required';
  END IF;
  LOCK TABLE sessions.__96bulls_migrations IN SHARE ROW EXCLUSIVE MODE;
  -- Writers: an open transaction on either table makes this wait, then time out (5 s): quiesce Bob/Referee first.
  LOCK TABLE sessions.session_summaries, sessions.session_verdicts IN ACCESS EXCLUSIVE MODE;
  SELECT count(*) INTO v_objects FROM (VALUES
      (to_regclass('sessions.session_summaries_runtime')::oid),
      (to_regprocedure('sessions.summary_erase_statement_gate()')::oid),
      (to_regprocedure('sessions.summary_write_fenced_v1(text,text,text,text[])')::oid),
      (to_regprocedure('sessions.summary_publish_v1(jsonb)')::oid),
      (to_regprocedure('sessions.summary_stamp_turns_v1(text,text,text,text,text,text,bigint,integer)')::oid),
      ((SELECT oid FROM pg_trigger WHERE tgname='ingest_erase_fence_summary_lock' AND tgrelid='sessions.session_summaries'::regclass)),
      ((SELECT oid FROM pg_trigger WHERE tgname='ingest_erase_fence_verdict_lock' AND tgrelid='sessions.session_verdicts'::regclass))
    ) AS o(oid) WHERE o.oid IS NOT NULL;
  SELECT sha256 INTO v_sha FROM sessions.__96bulls_migrations WHERE name=c_step FOR UPDATE;
  IF NOT FOUND THEN
    IF v_objects = 0 THEN
      RAISE NOTICE '0007 rollback: already rolled back (no ledger row, no 0007 object); nothing to do';
      RETURN;
    END IF;
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE=format('0007 rollback: %s 0007 object(s) exist without the ledger row; manual review', v_objects);
  END IF;
  IF v_sha <> c_up_sha THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='0007 rollback: own applied checksum required';
  END IF;
  IF EXISTS (SELECT 1 FROM sessions.__96bulls_migrations WHERE name LIKE '96bulls:%' AND name COLLATE "C" > c_step) THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='0007 rollback: a later 96bulls step is applied; roll it back first';
  END IF;
  IF v_objects <> 7 THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE=format('0007 rollback: expected 7 objects, found %s; manual review', v_objects);
  END IF;
  IF (SELECT count(*) FROM sessions.__96bulls_role_validation WHERE name='session_directory_search_worker') <> 1 THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='0007 rollback: exactly one readiness marker row required';
  END IF;

  -- Full-H2 eligibility of the three upstream downs that follow (their exact guards, checked now, before any drop).
  -- The exact H2->H3 upstream suffix: above the H2 tip (ledgered) exactly 011000, 012000 and 030000 (an intermediate
  -- 20261208020000 or any later row would make a down refuse after 0007 is gone).
  IF NOT EXISTS (SELECT 1 FROM sessions.__96bulls_migrations WHERE name='upstream:20261208010000_work_group_hosted_evidence.sql') THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='full-H2 rollback: the H2 tip 20261208010000 is not ledgered';
  END IF;
  IF (SELECT array_agg(name::text ORDER BY name COLLATE "C") FROM sessions.__96bulls_migrations
       WHERE name LIKE 'upstream:%' AND name COLLATE "C" > 'upstream:20261208010000_work_group_hosted_evidence.sql')
     IS DISTINCT FROM ARRAY['upstream:20261208011000_work_group_evidence_catch_up.sql',
       'upstream:20261208012000_work_group_evidence_bootstrap_activation.sql',
       'upstream:20261208030000_operator_erase_unverified_receipts.sql'] THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='full-H2 rollback: the upstream suffix above the H2 tip is not exactly 011000, 012000, 030000';
  END IF;
  IF (SELECT sha256 FROM sessions.__96bulls_migrations WHERE name='upstream:20261208030000_operator_erase_unverified_receipts.sql')
       IS DISTINCT FROM '32052f122f8115c6c7a09cf09bd2c85bc6e0b4825c0a9cbf53c86a4c2f8c0964'
     OR (SELECT sha256 FROM sessions.__96bulls_migrations WHERE name='upstream:20261208012000_work_group_evidence_bootstrap_activation.sql')
       IS DISTINCT FROM 'fb39253bfa757a260c7c6873b560725156a43b40b7f5c7f7246c704f14746695'
     OR (SELECT sha256 FROM sessions.__96bulls_migrations WHERE name='upstream:20261208011000_work_group_evidence_catch_up.sql')
       IS DISTINCT FROM 'd38836560b2e917c2574aedbcdc2d94a329cd9ee519d640898d75dd3a8bdeefd' THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='full-H2 rollback: an upstream down''s own applied checksum is missing or different';
  END IF;
  -- Every object, constraint and column the three downs drop or alter must exist (a missing one makes that down fail).
  SELECT string_agg(o.what, ', ') INTO v_missing FROM (VALUES
      ('fn work_group_evidence_catch_up_run_v1', to_regprocedure('sessions.work_group_evidence_catch_up_run_v1(integer)') IS NOT NULL),
      ('table work_group_evidence_catch_up_health', to_regclass('sessions.work_group_evidence_catch_up_health') IS NOT NULL),
      ('fn work_group_evidence_catch_up_v1', to_regprocedure('sessions.work_group_evidence_catch_up_v1(integer)') IS NOT NULL),
      ('table work_group_evidence_catch_up_cursor', to_regclass('sessions.work_group_evidence_catch_up_cursor') IS NOT NULL),
      ('table session_erasure_sweep_outcomes', to_regclass('sessions.session_erasure_sweep_outcomes') IS NOT NULL),
      ('table session_erasure_sweeps', to_regclass('sessions.session_erasure_sweeps') IS NOT NULL),
      ('table operator_erase_install_mode', to_regclass('sessions.operator_erase_install_mode') IS NOT NULL),
      ('fn operator_erase_select_worker_transition_v1', to_regprocedure('sessions.operator_erase_select_worker_transition_v1(boolean,text,text)') IS NOT NULL),
      ('fn ingest_operator_sweep_settle', to_regprocedure('sessions.ingest_operator_sweep_settle(text,text,text,text,integer,uuid,text,bigint,text)') IS NOT NULL),
      ('fn ingest_operator_sweep_authorize', to_regprocedure('sessions.ingest_operator_sweep_authorize(text,text,text,text,integer,uuid)') IS NOT NULL),
      ('fn ingest_operator_sweep_claim', to_regprocedure('sessions.ingest_operator_sweep_claim(uuid,text,text)') IS NOT NULL),
      ('fn ingest_operator_sweep_end', to_regprocedure('sessions.ingest_operator_sweep_end(text,text,text,text,text)') IS NOT NULL),
      ('fn ingest_operator_runtime_record_unverified_azure', to_regprocedure('sessions.ingest_operator_runtime_record_unverified_azure(text,text,text,text,uuid,text,text,boolean)') IS NOT NULL),
      ('fn ingest_operator_runtime_record_unverified', to_regprocedure('sessions.ingest_operator_runtime_record_unverified(text,text,text,text,uuid,boolean)') IS NOT NULL),
      ('fn operator_erase_record_unverified_core', to_regprocedure('sessions.operator_erase_record_unverified_core(text,text,text,text,boolean,boolean)') IS NOT NULL),
      ('fn operator_erase_admission_v1', to_regprocedure('sessions.operator_erase_admission_v1(boolean)') IS NOT NULL),
      ('fn operator_erase_receipt_class', to_regprocedure('sessions.operator_erase_receipt_class()') IS NOT NULL),
      ('fn operator_erase_install_mode_v1', to_regprocedure('sessions.operator_erase_install_mode_v1()') IS NOT NULL),
      ('fn operator_erase_mode_text', to_regprocedure('sessions.operator_erase_mode_text()') IS NOT NULL),
      ('fn operator_erase_worker_history_v1', to_regprocedure('sessions.operator_erase_worker_history_v1()') IS NOT NULL),
      ('fn operator_erase_eligible_v1', to_regprocedure('sessions.operator_erase_eligible_v1(text,text,text,text)') IS NOT NULL),
      ('fn ingest_operator_sweep_row_guard', to_regprocedure('sessions.ingest_operator_sweep_row_guard()') IS NOT NULL),
      ('fn operator_erase_install_mode_guard', to_regprocedure('sessions.operator_erase_install_mode_guard()') IS NOT NULL),
      ('trigger session_erasure_receipts_class', EXISTS (SELECT 1 FROM pg_trigger WHERE tgname='session_erasure_receipts_class' AND tgrelid=to_regclass('sessions.session_erasure_receipts'))),
      ('trigger session_erasure_sweeps_fixed', EXISTS (SELECT 1 FROM pg_trigger WHERE tgname='session_erasure_sweeps_fixed' AND tgrelid=to_regclass('sessions.session_erasure_sweeps'))),
      ('trigger operator_erase_install_mode_one_way', EXISTS (SELECT 1 FROM pg_trigger WHERE tgname='operator_erase_install_mode_one_way' AND tgrelid=to_regclass('sessions.operator_erase_install_mode'))),
      ('trigger operator_erase_install_mode_no_truncate', EXISTS (SELECT 1 FROM pg_trigger WHERE tgname='operator_erase_install_mode_no_truncate' AND tgrelid=to_regclass('sessions.operator_erase_install_mode'))),
      ('constraint session_erasure_events_kind_check', EXISTS (SELECT 1 FROM pg_constraint WHERE conname='session_erasure_events_kind_check' AND conrelid=to_regclass('sessions.session_erasure_events'))),
      ('constraint session_erasure_receipts_unverified', EXISTS (SELECT 1 FROM pg_constraint WHERE conname='session_erasure_receipts_unverified' AND conrelid=to_regclass('sessions.session_erasure_receipts'))),
      ('constraint session_erasure_receipts_legacy_bytes', EXISTS (SELECT 1 FROM pg_constraint WHERE conname='session_erasure_receipts_legacy_bytes' AND conrelid=to_regclass('sessions.session_erasure_receipts'))),
      ('constraint session_erasure_receipts_completed_class', EXISTS (SELECT 1 FROM pg_constraint WHERE conname='session_erasure_receipts_completed_class' AND conrelid=to_regclass('sessions.session_erasure_receipts'))),
      ('constraint session_erasure_receipts_status_check', EXISTS (SELECT 1 FROM pg_constraint WHERE conname='session_erasure_receipts_status_check' AND conrelid=to_regclass('sessions.session_erasure_receipts'))),
      ('column session_erasure_receipts.sweep_hard_stop_at', EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid=to_regclass('sessions.session_erasure_receipts') AND attname='sweep_hard_stop_at' AND NOT attisdropped)),
      ('column session_erasure_receipts.legacy_residual', EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid=to_regclass('sessions.session_erasure_receipts') AND attname='legacy_residual' AND NOT attisdropped)),
      ('column session_erasure_receipts.verification_class', EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid=to_regclass('sessions.session_erasure_receipts') AND attname='verification_class' AND NOT attisdropped))
    ) AS o(what, present) WHERE NOT o.present;
  IF v_missing IS NOT NULL THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='full-H2 rollback: an object a down needs is missing: ' || v_missing;
  END IF;
  -- Catalog dependency safety: every DROP in the four steps is RESTRICT. Any object OUTSIDE the drop set that depends
  -- (normal dependency) on a relation, row type, function, trigger or constraint the steps drop, or on a column the 030000
  -- down drops, would make that later step fail (2BP01) after earlier steps committed. Refuse now instead.
  v_rels := ARRAY[to_regclass('sessions.session_summaries_runtime'), to_regclass('sessions.work_group_evidence_catch_up_health'),
    to_regclass('sessions.work_group_evidence_catch_up_cursor'), to_regclass('sessions.session_erasure_sweep_outcomes'),
    to_regclass('sessions.session_erasure_sweeps'), to_regclass('sessions.operator_erase_install_mode')]::oid[];
  IF EXISTS (SELECT 1 FROM pg_class WHERE oid = ANY(v_rels) AND NOT (relkind = 'r' OR (relkind = 'v' AND oid = to_regclass('sessions.session_summaries_runtime')))) THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='full-H2 rollback: an object to drop has an unsupported relation kind';
  END IF;
  SELECT array_agg(reltype) INTO v_types FROM pg_class WHERE oid = ANY(v_rels);
  v_procs := ARRAY[to_regprocedure('sessions.summary_erase_statement_gate()'),
    to_regprocedure('sessions.summary_write_fenced_v1(text,text,text,text[])'), to_regprocedure('sessions.summary_publish_v1(jsonb)'),
    to_regprocedure('sessions.summary_stamp_turns_v1(text,text,text,text,text,text,bigint,integer)'),
    to_regprocedure('sessions.work_group_evidence_catch_up_run_v1(integer)'), to_regprocedure('sessions.work_group_evidence_catch_up_v1(integer)'),
    to_regprocedure('sessions.operator_erase_select_worker_transition_v1(boolean,text,text)'),
    to_regprocedure('sessions.ingest_operator_sweep_settle(text,text,text,text,integer,uuid,text,bigint,text)'),
    to_regprocedure('sessions.ingest_operator_sweep_authorize(text,text,text,text,integer,uuid)'),
    to_regprocedure('sessions.ingest_operator_sweep_claim(uuid,text,text)'), to_regprocedure('sessions.ingest_operator_sweep_end(text,text,text,text,text)'),
    to_regprocedure('sessions.ingest_operator_runtime_record_unverified_azure(text,text,text,text,uuid,text,text,boolean)'),
    to_regprocedure('sessions.ingest_operator_runtime_record_unverified(text,text,text,text,uuid,boolean)'),
    to_regprocedure('sessions.operator_erase_record_unverified_core(text,text,text,text,boolean,boolean)'),
    to_regprocedure('sessions.operator_erase_admission_v1(boolean)'), to_regprocedure('sessions.operator_erase_receipt_class()'),
    to_regprocedure('sessions.operator_erase_install_mode_v1()'), to_regprocedure('sessions.operator_erase_mode_text()'),
    to_regprocedure('sessions.operator_erase_worker_history_v1()'), to_regprocedure('sessions.operator_erase_eligible_v1(text,text,text,text)'),
    to_regprocedure('sessions.ingest_operator_sweep_row_guard()'), to_regprocedure('sessions.operator_erase_install_mode_guard()')]::oid[];
  SELECT array_agg(oid) INTO v_trigs FROM pg_trigger WHERE NOT tgisinternal AND (tgrelid = ANY(v_rels) OR tgname IN (
    'ingest_erase_fence_summary_lock', 'ingest_erase_fence_verdict_lock', 'session_erasure_receipts_class', 'session_erasure_sweeps_fixed',
    'operator_erase_install_mode_one_way', 'operator_erase_install_mode_no_truncate'));
  SELECT array_agg(oid) INTO v_cons FROM pg_constraint WHERE conrelid = ANY(v_rels) OR (conrelid = to_regclass('sessions.session_erasure_receipts')
    AND conname IN ('session_erasure_receipts_unverified', 'session_erasure_receipts_legacy_bytes', 'session_erasure_receipts_completed_class', 'session_erasure_receipts_status_check'))
    OR (conrelid = to_regclass('sessions.session_erasure_events') AND conname = 'session_erasure_events_kind_check');
  SELECT array_agg(attnum) INTO v_cols FROM pg_attribute WHERE attrelid = to_regclass('sessions.session_erasure_receipts')
    AND attname IN ('sweep_hard_stop_at', 'legacy_residual', 'verification_class') AND NOT attisdropped;
  SELECT string_agg(DISTINCT pg_describe_object(d.classid, d.objid, d.objsubid), '; ') INTO v_dependents
    FROM pg_depend d
   WHERE d.deptype = 'n'
     AND ((d.refclassid = 'pg_class'::regclass AND d.refobjid = ANY(v_rels))
       OR (d.refclassid = 'pg_class'::regclass AND d.refobjid = to_regclass('sessions.session_erasure_receipts') AND d.refobjsubid = ANY(v_cols))
       OR (d.refclassid = 'pg_type'::regclass AND d.refobjid = ANY(v_types))
       OR (d.refclassid = 'pg_proc'::regclass AND d.refobjid = ANY(v_procs))
       OR (d.refclassid = 'pg_trigger'::regclass AND d.refobjid = ANY(v_trigs))
       OR (d.refclassid = 'pg_constraint'::regclass AND d.refobjid = ANY(v_cons)))
     -- Members of the drop set itself (and the drop set's own rewrite rule, constraints and triggers) are not blockers.
     AND NOT (d.classid = 'pg_class'::regclass AND d.objid = ANY(v_rels))
     AND NOT (d.classid = 'pg_proc'::regclass AND d.objid = ANY(v_procs))
     AND NOT (d.classid = 'pg_trigger'::regclass AND d.objid = ANY(v_trigs))
     AND NOT (d.classid = 'pg_constraint'::regclass AND d.objid = ANY(v_cons))
     AND NOT (d.classid = 'pg_rewrite'::regclass AND EXISTS (SELECT 1 FROM pg_rewrite r WHERE r.oid = d.objid AND r.ev_class = ANY(v_rels)));
  IF v_dependents IS NOT NULL THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='full-H2 rollback: objects outside the rollback depend on objects it drops: ' || v_dependents;
  END IF;
  -- The 20261208030000 down's data guard, on its own tables locked as it locks them.
  LOCK TABLE sessions.operator_erase_install_mode, sessions.session_erasure_receipts, sessions.session_erasure_events,
    sessions.session_erasure_sweeps, sessions.session_erasure_sweep_outcomes IN ACCESS EXCLUSIVE MODE;
  IF EXISTS (SELECT 1 FROM sessions.operator_erase_install_mode WHERE mode <> 'preexisting')
     OR EXISTS (SELECT 1 FROM sessions.session_erasure_receipts
                 WHERE verification_class <> 'zero_worker' OR status = 'erased_unverified' OR legacy_residual IS NOT NULL)
     OR EXISTS (SELECT 1 FROM sessions.session_erasure_sweeps)
     OR EXISTS (SELECT 1 FROM sessions.session_erasure_sweep_outcomes)
     OR EXISTS (SELECT 1 FROM sessions.session_erasure_events WHERE kind IN ('completion_withheld',
       'erased_unverified', 'sweep_pass', 'sweep_late_object', 'sweep_attempt_failed', 'sweep_pass_failed', 'sweep_ended'))
     -- The constraints that 030000 down re-adds must hold for every existing row.
     OR EXISTS (SELECT 1 FROM sessions.session_erasure_events WHERE kind NOT IN ('requested', 'repeated', 'retried', 'fenced', 'fence_failed', 'step', 'failed', 'completed'))
     OR EXISTS (SELECT 1 FROM sessions.session_erasure_receipts WHERE status NOT IN ('in_progress', 'completed', 'failed')) THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='full-H2 rollback: the worker transition or its state exists; roll forward only';
  END IF;

  DROP TRIGGER ingest_erase_fence_summary_lock ON sessions.session_summaries;
  DROP TRIGGER ingest_erase_fence_verdict_lock ON sessions.session_verdicts;
  DROP FUNCTION sessions.summary_erase_statement_gate();
  DROP VIEW sessions.session_summaries_runtime;
  DROP FUNCTION sessions.summary_write_fenced_v1(text,text,text,text[]);
  DROP FUNCTION sessions.summary_publish_v1(jsonb);
  DROP FUNCTION sessions.summary_stamp_turns_v1(text,text,text,text,text,text,bigint,integer);
  DELETE FROM sessions.__96bulls_migrations WHERE name=c_step;
  -- Fail closed: no image may read the H3 PASS after this. The H2 migrator (step 5) writes pending, then PASS, for H2.
  UPDATE sessions.__96bulls_role_validation SET status='pending', updated_at=now() WHERE name='session_directory_search_worker';
  GET DIAGNOSTICS v_rows = ROW_COUNT;
  IF v_rows <> 1 THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE=format('0007 rollback: the readiness marker update touched %s rows; nothing changed', v_rows);
  END IF;
  RAISE NOTICE '0007 rollback: removed 7 objects and the ledger row; readiness marker pending; next: upstream downs, then the H2 migrator';
END
$rollback_0007$;
COMMIT;
