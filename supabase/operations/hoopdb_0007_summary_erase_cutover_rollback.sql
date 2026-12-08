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
--   4. The H2 image's own migrator: restores the runtime role's session_summaries ACL (SELECT/INSERT/UPDATE/DELETE), the
--      H2 function boundary and readiness at the H2 generation. This file does not touch the runtime role's ACL or the
--      boundary itself, since it cannot know the deployment's runtime role.
--   5. H2 images back in.
-- Between steps 2 and 4, H2-era summary writers get a retryable 42501: run 2-4 back to back with writers at zero.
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
  IF EXISTS (SELECT 1 FROM sessions.__96bulls_migrations WHERE name LIKE 'upstream:%'
              AND name COLLATE "C" > 'upstream:20261208030000_operator_erase_unverified_receipts.sql') THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='full-H2 rollback: a later upstream migration is applied; roll it back first';
  END IF;
  IF (SELECT sha256 FROM sessions.__96bulls_migrations WHERE name='upstream:20261208030000_operator_erase_unverified_receipts.sql')
       IS DISTINCT FROM '32052f122f8115c6c7a09cf09bd2c85bc6e0b4825c0a9cbf53c86a4c2f8c0964'
     OR (SELECT sha256 FROM sessions.__96bulls_migrations WHERE name='upstream:20261208012000_work_group_evidence_bootstrap_activation.sql')
       IS DISTINCT FROM 'fb39253bfa757a260c7c6873b560725156a43b40b7f5c7f7246c704f14746695'
     OR (SELECT sha256 FROM sessions.__96bulls_migrations WHERE name='upstream:20261208011000_work_group_evidence_catch_up.sql')
       IS DISTINCT FROM 'd38836560b2e917c2574aedbcdc2d94a329cd9ee519d640898d75dd3a8bdeefd' THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='full-H2 rollback: an upstream down''s own applied checksum is missing or different';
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
       'erased_unverified', 'sweep_pass', 'sweep_late_object', 'sweep_attempt_failed', 'sweep_pass_failed', 'sweep_ended')) THEN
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
  -- Fail closed: no image may read the H3 PASS after this. The H2 migrator (step 4) writes pending, then PASS, for H2.
  UPDATE sessions.__96bulls_role_validation SET status='pending', updated_at=now() WHERE name='session_directory_search_worker';
  GET DIAGNOSTICS v_rows = ROW_COUNT;
  IF v_rows <> 1 THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE=format('0007 rollback: the readiness marker update touched %s rows; nothing changed', v_rows);
  END IF;
  RAISE NOTICE '0007 rollback: removed 7 objects and the ledger row; readiness marker pending; next: upstream downs, then the H2 migrator';
END
$rollback_0007$;
COMMIT;
