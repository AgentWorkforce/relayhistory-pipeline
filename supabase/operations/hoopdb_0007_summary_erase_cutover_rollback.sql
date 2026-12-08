-- Operator rollback artifact for 96bulls:0007_summary_erase_cutover.sql (full-H2 rollback; design accepted by
-- layered-sessions-pipeline, receipt 256127339607453696). Owner-run only, never a service RPC, never a migrator step:
-- it lives outside src/hoopdb/migrations and supabase/rollbacks, so forward migration bytes and the release generation
-- are unchanged. Applying it to a real database needs Khaliq's explicit approval.
--
-- Sequence (runbooks/hoopdb-0007-summary-cutover-rollback.md):
--   1. Quiesce writers: scale Bob Costas (summary-short/long) and Referee (status-classify) to zero. H3 Bob needs the
--      0007 functions this file drops.
--   2. THIS FILE: removes every 0007 object and its ledger row, and sets the readiness marker to pending, so the database
--      can no longer claim the H3 PASS.
--   3. The upstream downs, newest first: 20261208030000, 20261208012000, 20261208011000.
--   4. The H2 image's own migrator: restores the runtime role's session_summaries ACL (SELECT/INSERT/UPDATE/DELETE), the
--      H2 function boundary and readiness at the H2 generation. This file does not touch the runtime role's ACL or the
--      boundary itself, since it cannot know the deployment's runtime role.
--   5. H2 images back in.
-- Between steps 2 and 4, H2-era summary writers get a retryable 42501: run 2-4 back to back with writers at zero.
--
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
  RAISE NOTICE '0007 rollback: removed 7 objects and the ledger row; readiness marker pending; next: upstream downs, then the H2 migrator';
END
$rollback_0007$;
COMMIT;
