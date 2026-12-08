-- Remove the operator erase install mode, receipt classes and sweep only while nothing used them: the
-- worker transition was never selected, no legacy_unverified receipt and no sweep row or outcome exists.
-- Completed, in_progress and failed zero_worker receipts keep their meaning. Applying this rollback to a
-- real database requires separate owner approval.
BEGIN ISOLATION LEVEL READ COMMITTED;
SET LOCAL lock_timeout = '5s';
SELECT pg_advisory_xact_lock(961996,1);
-- Erase begin and the record RPC write receipts under GLOBAL: hold it EXCLUSIVE until the drop commits.
SELECT pg_advisory_xact_lock(961996,50000);
DO $rollback_guard$
DECLARE
  v_sha text;
BEGIN
  IF to_regclass('sessions.__96bulls_migrations') IS NULL THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='operator erase unverified receipts: migration ledger required';
  END IF;
  LOCK TABLE sessions.__96bulls_migrations IN SHARE ROW EXCLUSIVE MODE;
  IF EXISTS (
    SELECT 1 FROM sessions.__96bulls_migrations
     WHERE name LIKE 'upstream:%'
       AND name COLLATE "C" > 'upstream:20261208030000_operator_erase_unverified_receipts.sql'
  ) THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='operator erase unverified receipts: a later migration is applied; roll it back first';
  END IF;
  SELECT sha256 INTO v_sha
    FROM sessions.__96bulls_migrations
   WHERE name = 'upstream:20261208030000_operator_erase_unverified_receipts.sql'
   FOR UPDATE;
  IF NOT FOUND OR v_sha <> '32052f122f8115c6c7a09cf09bd2c85bc6e0b4825c0a9cbf53c86a4c2f8c0964' THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='operator erase unverified receipts: own applied checksum required';
  END IF;
  LOCK TABLE sessions.operator_erase_install_mode, sessions.session_erasure_receipts, sessions.session_erasure_events,
    sessions.session_erasure_sweeps, sessions.session_erasure_sweep_outcomes IN ACCESS EXCLUSIVE MODE;
  IF EXISTS (SELECT 1 FROM sessions.operator_erase_install_mode WHERE mode <> 'preexisting')
     OR EXISTS (SELECT 1 FROM sessions.session_erasure_receipts
                 WHERE verification_class <> 'zero_worker' OR status = 'erased_unverified' OR legacy_residual IS NOT NULL)
     OR EXISTS (SELECT 1 FROM sessions.session_erasure_sweeps)
     OR EXISTS (SELECT 1 FROM sessions.session_erasure_sweep_outcomes)
     OR EXISTS (SELECT 1 FROM sessions.session_erasure_events WHERE kind IN ('completion_withheld',
       'erased_unverified', 'sweep_pass', 'sweep_late_object', 'sweep_attempt_failed', 'sweep_pass_failed', 'sweep_ended')) THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='operator erase unverified receipts: the worker transition or its state exists';
  END IF;
END
$rollback_guard$;

-- The receipt render: its exact preceding body (20261105050000_operator_session_erase.sql).
CREATE OR REPLACE FUNCTION sessions.ingest_operator_erase_render(p_org text,p_ws text,p_source text,p_session text) RETURNS jsonb
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $render$
 SELECT jsonb_build_object('orgId',r.org_id,'workspaceId',r.workspace_id,'source',r.source,'sessionId',r.session_id,
   'requestId',r.request_id,'status',r.status,'requestedAt',r.requested_at,'completedAt',r.completed_at,
   'unreadable',r.unreadable,'unreadableAt',r.unreadable_at,'bytesErased',r.bytes_erased,'bytesErasedAt',r.bytes_erased_at,
   'artifacts',r.artifacts,'uploadsFenced',r.uploads_fenced,'failure',r.failure,'legacyScope',r.legacy_scope,
   'actor',jsonb_build_object('kind',r.actor_kind,'id',r.actor_id),'attempts',r.attempts)
 FROM sessions.session_erasure_receipts AS r
 WHERE r.org_id=p_org AND r.workspace_id=p_ws AND r.source=p_source AND r.session_id=p_session
$render$;

DROP TRIGGER session_erasure_receipts_class ON sessions.session_erasure_receipts;
DROP TRIGGER session_erasure_sweeps_fixed ON sessions.session_erasure_sweeps;
DROP TRIGGER operator_erase_install_mode_one_way ON sessions.operator_erase_install_mode;
DROP TRIGGER operator_erase_install_mode_no_truncate ON sessions.operator_erase_install_mode;
DROP FUNCTION sessions.operator_erase_select_worker_transition_v1(boolean,text,text),
  sessions.ingest_operator_sweep_settle(text,text,text,text,integer,uuid,text,bigint,text),
  sessions.ingest_operator_sweep_authorize(text,text,text,text,integer,uuid),
  sessions.ingest_operator_sweep_claim(uuid,text,text),
  sessions.ingest_operator_sweep_end(text,text,text,text,text),
  sessions.ingest_operator_runtime_record_unverified_azure(text,text,text,text,uuid,text,text,boolean),
  sessions.ingest_operator_runtime_record_unverified(text,text,text,text,uuid,boolean),
  sessions.operator_erase_record_unverified_core(text,text,text,text,boolean,boolean),
  sessions.operator_erase_admission_v1(boolean),
  sessions.operator_erase_receipt_class(),
  sessions.operator_erase_install_mode_v1(),
  sessions.operator_erase_mode_text(),
  sessions.operator_erase_worker_history_v1(),
  sessions.operator_erase_eligible_v1(text,text,text,text),
  sessions.ingest_operator_sweep_row_guard(),
  sessions.operator_erase_install_mode_guard();
-- The append-only triggers on these empty tables are dropped with them.
DROP TABLE sessions.session_erasure_sweep_outcomes, sessions.session_erasure_sweeps, sessions.operator_erase_install_mode;

ALTER TABLE sessions.session_erasure_events
  DROP CONSTRAINT session_erasure_events_kind_check,
  ADD CONSTRAINT session_erasure_events_kind_check CHECK (kind IN ('requested', 'repeated', 'retried', 'fenced', 'fence_failed', 'step', 'failed', 'completed'));
ALTER TABLE sessions.session_erasure_receipts
  DROP CONSTRAINT session_erasure_receipts_unverified,
  DROP CONSTRAINT session_erasure_receipts_legacy_bytes,
  DROP CONSTRAINT session_erasure_receipts_completed_class,
  DROP CONSTRAINT session_erasure_receipts_status_check,
  ADD CONSTRAINT session_erasure_receipts_status_check CHECK (status IN ('in_progress', 'completed', 'failed')),
  DROP COLUMN sweep_hard_stop_at,
  DROP COLUMN legacy_residual,
  DROP COLUMN verification_class;

DELETE FROM sessions.__96bulls_migrations
 WHERE name = 'upstream:20261208030000_operator_erase_unverified_receipts.sql'
   AND sha256 = '32052f122f8115c6c7a09cf09bd2c85bc6e0b4825c0a9cbf53c86a4c2f8c0964';
COMMIT;
