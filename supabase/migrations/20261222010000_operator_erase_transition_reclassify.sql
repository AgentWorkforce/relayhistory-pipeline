-- Operator erase: the worker transition for an install that already has receipts (design
-- docs/design/operator-erase-summary-workers.md, rev 7 cut 1, follow-up to 20261208030000). Source only; applying
-- it to any real database, and selecting the worker transition, need the owner's explicit OK.
--
-- 20261208030000 is part of the released cut-1 schema (release/schema-cut1-36d1e3d4) and pinned by its sha in
-- migrate-guards MIGRATION_LATE_INSERTIONS, so it stays byte-identical; this step changes its behaviour forward.
--
-- The problem. On a 'preexisting' install with summary/status worker history (any install that ran Bob or the
-- Referee), 20261208030000 refuses every erase begin and retry (RH013, "select the worker transition first"), but
-- its transition refused once any receipt existed, in any status. An install that had ever erased could therefore
-- never erase again, and runs in progress at the upgrade stayed fenced and were never finished.
--
-- The change. Safety property, unchanged: no erase reports verified completion (status completed, class
-- zero_worker) while an unfenced summary writer could still write.
--   1. The transition is selectable while receipts exist. In the same transaction, under GLOBAL EXCLUSIVE
--      (961996,50000, which every erase begin and retry takes), every zero_worker receipt that is in_progress or
--      failed is reclassified legacy_unverified: it can then end at most erased_unverified (legacy residual
--      unverified, with the bounded sweep), never completed. Its bytes_erased claim is cleared. A completed
--      zero_worker receipt is left as it is: its result was already reported and no later step makes it more or
--      less true. The counts are recorded on the install mode (reclassified_at_transition, completed_at_transition);
--      receipts_at_transition stays 0 and now means "zero_worker receipts that could still complete after the
--      transition": none.
--   2. A zero_worker receipt completes only on a preexisting install with no worker history at the moment of
--      completion. Otherwise its completion is withheld (status stays in_progress, bytes_erased cleared,
--      completion_withheld audited), as for legacy_unverified. This closes the case where history appears while a
--      zero_worker run is in flight, and keeps a run begun before the upgrade from completing on an install with
--      history. The run then waits, fenced, for the transition, which reclassifies it; the worker (now in worker-
--      transition mode) drains it to erased_unverified.
-- The worker runtime is unchanged: on a preexisting install with history admission still refuses before next(),
-- so nothing churns before the owner selects the transition.

-- 1. Transition counts. NULL until a transition selected by this step; an install that selected the transition
-- under 20261208030000 (no receipt at the time) keeps NULLs.
ALTER TABLE sessions.operator_erase_install_mode
  ADD COLUMN reclassified_at_transition integer
    CONSTRAINT operator_erase_install_mode_reclassified_count CHECK (reclassified_at_transition IS NULL OR reclassified_at_transition >= 0),
  ADD COLUMN completed_at_transition integer
    CONSTRAINT operator_erase_install_mode_completed_count CHECK (completed_at_transition IS NULL OR completed_at_transition >= 0),
  ADD CONSTRAINT operator_erase_install_mode_transition_counts CHECK ((reclassified_at_transition IS NULL) = (completed_at_transition IS NULL)
    AND (mode <> 'preexisting' OR reclassified_at_transition IS NULL));

-- 2. Receipt class. As 20261208030000, plus: the transition's one reclassification (zero_worker -> legacy_unverified
-- for an in_progress or failed receipt, only under the transition's transaction-local setting), and zero_worker
-- completion withheld unless the install is preexisting with no worker history.
CREATE OR REPLACE FUNCTION sessions.operator_erase_receipt_class() RETURNS trigger
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $receipt_class$
DECLARE v_mode text := sessions.operator_erase_mode_text();
BEGIN
  IF TG_OP = 'INSERT' THEN
    IF NEW.status <> 'in_progress' OR NEW.legacy_residual IS NOT NULL OR NEW.sweep_hard_stop_at IS NOT NULL THEN
      RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'operator erase: a receipt starts in progress';
    END IF;
    IF v_mode = 'worker_transition' THEN
      NEW.verification_class := 'legacy_unverified';
    ELSE
      IF sessions.operator_erase_worker_history_v1() THEN
        RAISE EXCEPTION USING ERRCODE = 'RH013',
          MESSAGE = 'operator erase: summary or status workers ran on this install; select the worker transition first';
      END IF;
      NEW.verification_class := 'zero_worker';
    END IF;
    NEW.bytes_erased := NEW.bytes_erased AND NEW.verification_class <> 'legacy_unverified';
    IF NOT NEW.bytes_erased THEN NEW.bytes_erased_at := NULL; END IF;
    RETURN NEW;
  END IF;

  IF NEW.verification_class IS DISTINCT FROM OLD.verification_class THEN
    -- The only class change: the worker transition reclassifying a receipt that has not completed. The setting is
    -- transaction-local and set only by operator_erase_select_worker_transition_v1 (owner only, never granted).
    IF NOT (OLD.verification_class = 'zero_worker' AND NEW.verification_class = 'legacy_unverified'
            AND OLD.status IN ('in_progress', 'failed') AND NEW.status = OLD.status
            AND current_setting('bulls96.operator_erase_reclassify', true) IS NOT DISTINCT FROM 'on') THEN
      RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'operator erase: a receipt verification class is fixed';
    END IF;
  END IF;
  IF (OLD.legacy_residual IS NOT NULL AND NEW.legacy_residual IS DISTINCT FROM OLD.legacy_residual)
     OR (OLD.sweep_hard_stop_at IS NOT NULL AND NEW.sweep_hard_stop_at IS DISTINCT FROM OLD.sweep_hard_stop_at) THEN
    RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'operator erase: the unverified outcome is fixed';
  END IF;
  IF OLD.status = 'erased_unverified' THEN
    IF (NEW.status, NEW.request_id, NEW.artifacts, NEW.unreadable, NEW.unreadable_at, NEW.bytes_erased, NEW.completed_at,
        NEW.failure, NEW.uploads_fenced, NEW.attempts)
       IS DISTINCT FROM (OLD.status, OLD.request_id, OLD.artifacts, OLD.unreadable, OLD.unreadable_at, OLD.bytes_erased,
        OLD.completed_at, OLD.failure, OLD.uploads_fenced, OLD.attempts) THEN
      RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'operator erase: an erased_unverified receipt is final';
    END IF;
    RETURN NEW;
  END IF;
  -- A retry is an erase begin: the same evidence refusal as a first insert.
  IF OLD.status = 'failed' AND NEW.status = 'in_progress' AND NEW.verification_class = 'zero_worker'
     AND (v_mode = 'worker_transition' OR sessions.operator_erase_worker_history_v1()) THEN
    RAISE EXCEPTION USING ERRCODE = 'RH013',
      MESSAGE = 'operator erase: summary or status workers ran on this install; select the worker transition first';
  END IF;
  -- A zero_worker receipt completes only while the install is preexisting with no worker history. Otherwise the
  -- completion is withheld exactly as for legacy_unverified (the same statement's artifact update still commits).
  IF NEW.verification_class = 'zero_worker' AND NEW.status = 'completed' AND OLD.status <> 'completed'
     AND (v_mode <> 'preexisting' OR sessions.operator_erase_worker_history_v1()) THEN
    NEW.status := OLD.status;
    NEW.completed_at := OLD.completed_at;
    NEW.bytes_erased := false;
    NEW.bytes_erased_at := NULL;
    INSERT INTO sessions.session_erasure_events(org_id, workspace_id, source, session_id, request_id, kind)
    VALUES (OLD.org_id, OLD.workspace_id, OLD.source, OLD.session_id, OLD.request_id, 'completion_withheld');
  END IF;
  IF NEW.verification_class = 'legacy_unverified' THEN
    IF NEW.status = 'erased_unverified' THEN
      IF current_setting('bulls96.operator_erase_record_unverified', true) IS DISTINCT FROM 'on' THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'operator erase: only the record RPC sets erased_unverified';
      END IF;
    ELSIF NEW.status = 'completed' THEN
      -- The 050000 settle derivation (and any other writer) cannot complete this receipt. Neutralized, not
      -- refused, so the same statement's artifact update still commits; the attempt is audited.
      NEW.status := OLD.status;
      NEW.completed_at := OLD.completed_at;
      INSERT INTO sessions.session_erasure_events(org_id, workspace_id, source, session_id, request_id, kind)
      VALUES (OLD.org_id, OLD.workspace_id, OLD.source, OLD.session_id, OLD.request_id, 'completion_withheld');
    END IF;
    NEW.bytes_erased := false;
    NEW.bytes_erased_at := NULL;
  END IF;
  RETURN NEW;
END $receipt_class$;

-- 3. The owner's one-way selection of the worker transition (supabase/operations/
-- operator_erase_select_worker_transition.sql). Selectable whatever receipts exist: under GLOBAL EXCLUSIVE (every
-- erase begin and retry takes it, org SHARED then GLOBAL) every in_progress or failed zero_worker receipt becomes
-- legacy_unverified, then the mode changes, in one transaction. A receipt a concurrent worker completes first stays
-- completed (counted); one it completes after waits on the row lock and is then withheld. Refuses if any
-- zero_worker receipt that has not completed would remain. Never granted: owner only.
CREATE OR REPLACE FUNCTION sessions.operator_erase_select_worker_transition_v1(p_attested boolean, p_attestation_sha256 text,
  p_eraser_role_arn_sha256 text) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $select_transition$
DECLARE v_reclassified bigint;v_completed bigint;
BEGIN
  IF p_attested IS NOT TRUE OR p_attestation_sha256 IS NULL OR p_attestation_sha256 !~ '^[0-9a-f]{64}$'
     OR p_eraser_role_arn_sha256 IS NULL OR p_eraser_role_arn_sha256 !~ '^[0-9a-f]{64}$' THEN
    RAISE EXCEPTION USING ERRCODE='22023', MESSAGE='operator erase: the worker transition needs a bound attestation and eraser role';
  END IF;
  IF current_setting('transaction_isolation') <> 'read committed' THEN
    RAISE EXCEPTION USING ERRCODE='40001', MESSAGE='operator erase: read-committed transaction required';
  END IF;
  PERFORM pg_advisory_xact_lock(961996,50000);
  IF sessions.operator_erase_mode_text() = 'worker_transition' THEN
    IF (SELECT eraser_role_arn_sha256 FROM sessions.operator_erase_install_mode WHERE singleton) IS DISTINCT FROM p_eraser_role_arn_sha256 THEN
      RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='operator erase: the worker transition is bound to another eraser role';
    END IF;
    RETURN jsonb_build_object('mode','worker_transition','changed',false);
  END IF;
  PERFORM set_config('bulls96.operator_erase_reclassify', 'on', true);
  UPDATE sessions.session_erasure_receipts SET verification_class='legacy_unverified', updated_at=clock_timestamp()
   WHERE verification_class='zero_worker' AND status IN ('in_progress', 'failed');
  GET DIAGNOSTICS v_reclassified = ROW_COUNT;
  PERFORM set_config('bulls96.operator_erase_reclassify', 'off', true);
  IF EXISTS(SELECT 1 FROM sessions.session_erasure_receipts WHERE verification_class='zero_worker' AND status <> 'completed') THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='operator erase: a zero_worker receipt that has not completed would remain';
  END IF;
  SELECT count(*) INTO v_completed FROM sessions.session_erasure_receipts WHERE status='completed';
  UPDATE sessions.operator_erase_install_mode SET mode='worker_transition', selected_at=clock_timestamp(),
    attestation_sha256=p_attestation_sha256, eraser_role_arn_sha256=p_eraser_role_arn_sha256, receipts_at_transition=0,
    reclassified_at_transition=v_reclassified, completed_at_transition=v_completed
   WHERE singleton;
  RETURN jsonb_build_object('mode','worker_transition','changed',true,'receiptsAtTransition',0,
    'reclassifiedAtTransition',v_reclassified,'completedAtTransition',v_completed);
END $select_transition$;
