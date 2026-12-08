-- Operator erase with summary/status workers (design docs/design/operator-erase-summary-workers.md, rev 7,
-- cut 1). Source only; applying it to any real database, and selecting the worker transition, need the
-- owner's explicit OK.
--
-- Install mode (singleton sessions.operator_erase_install_mode):
--   'preexisting' (installed here)  Today's admission and completion behaviour. New receipts are class
--     zero_worker and may complete. Erase begin refuses (RH013, before any fence or receipt write) when the
--     database shows summary/status worker history: any session_summaries or session_verdicts row, or any
--     summary-short / summary-long / status-classify pipeline_jobs row (DLQ rows included). A qualified
--     zero-worker install has none and is unaffected. A restored install whose history rows are gone is
--     indistinguishable from preexisting: that is missing evidence, not a new qualification, and its
--     behaviour is unchanged.
--   'worker_transition' (owner op, one way, only while no receipt exists at all)  New receipts are class
--     legacy_unverified. The op binds the eraser role (its ARN's SHA-256) and records receipts_at_transition = 0.
--     A legacy_unverified receipt never completes and never
--     reports bytes_erased: the old settle derivation is neutralized by trigger. Only the record RPC, after
--     every cleanup stage reported done, sets the final status erased_unverified, with legacyResidual
--     'unverified' and a bounded re-verify sweep (hard stop: first successful cleanup + 90 days).
-- 'verified' is unreachable in this cut: sessions.operator_erase_eligible_v1 is a constant false.

-- 1. Install mode.
CREATE TABLE sessions.operator_erase_install_mode (
  singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
  mode text NOT NULL CHECK (mode IN ('preexisting', 'worker_transition')),
  selected_at timestamptz,
  attestation_sha256 text CHECK (attestation_sha256 IS NULL OR attestation_sha256 ~ '^[0-9a-f]{64}$'),
  eraser_role_arn_sha256 text CHECK (eraser_role_arn_sha256 IS NULL OR eraser_role_arn_sha256 ~ '^[0-9a-f]{64}$'),
  receipts_at_transition integer CHECK (receipts_at_transition IS NULL OR receipts_at_transition = 0),
  CHECK ((mode = 'preexisting') = (selected_at IS NULL AND attestation_sha256 IS NULL AND eraser_role_arn_sha256 IS NULL
    AND receipts_at_transition IS NULL)),
  CHECK (mode = 'preexisting' OR (selected_at IS NOT NULL AND attestation_sha256 IS NOT NULL AND eraser_role_arn_sha256 IS NOT NULL
    AND receipts_at_transition = 0))
);
INSERT INTO sessions.operator_erase_install_mode(mode) VALUES ('preexisting');
ALTER TABLE sessions.operator_erase_install_mode ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON sessions.operator_erase_install_mode FROM PUBLIC, anon, authenticated, service_role, bulls96_session_ingest;

-- One way: preexisting -> worker_transition only, never back, never deleted.
CREATE FUNCTION sessions.operator_erase_install_mode_guard() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $mode_guard$
BEGIN
  IF TG_OP <> 'UPDATE' OR OLD.mode <> 'preexisting' OR NEW.mode <> 'worker_transition' THEN
    RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'operator erase: the install mode only moves preexisting -> worker_transition';
  END IF;
  RETURN NEW;
END $mode_guard$;
CREATE TRIGGER operator_erase_install_mode_one_way BEFORE UPDATE OR DELETE ON sessions.operator_erase_install_mode
  FOR EACH ROW EXECUTE FUNCTION sessions.operator_erase_install_mode_guard();
CREATE TRIGGER operator_erase_install_mode_no_truncate BEFORE TRUNCATE ON sessions.operator_erase_install_mode
  FOR EACH STATEMENT EXECUTE FUNCTION sessions.ingest_operator_erase_append_only();

-- 2. Receipt columns. The constant default keeps every existing row's meaning (zero_worker) without a rewrite.
ALTER TABLE sessions.session_erasure_receipts
  ADD COLUMN verification_class text NOT NULL DEFAULT 'zero_worker'
    CONSTRAINT session_erasure_receipts_verification_class CHECK (verification_class IN ('zero_worker', 'legacy_unverified', 'verified')),
  ADD COLUMN legacy_residual text CONSTRAINT session_erasure_receipts_legacy_residual CHECK (legacy_residual IS NULL OR legacy_residual = 'unverified'),
  ADD COLUMN sweep_hard_stop_at timestamptz;
ALTER TABLE sessions.session_erasure_receipts
  DROP CONSTRAINT session_erasure_receipts_status_check,
  ADD CONSTRAINT session_erasure_receipts_status_check CHECK (status IN ('in_progress', 'completed', 'failed', 'erased_unverified')),
  ADD CONSTRAINT session_erasure_receipts_completed_class CHECK (status <> 'completed' OR verification_class IN ('zero_worker', 'verified')),
  ADD CONSTRAINT session_erasure_receipts_legacy_bytes CHECK (verification_class <> 'legacy_unverified' OR NOT bytes_erased),
  ADD CONSTRAINT session_erasure_receipts_unverified CHECK ((status = 'erased_unverified') = (legacy_residual IS NOT NULL)
    AND (status <> 'erased_unverified' OR (verification_class = 'legacy_unverified' AND NOT bytes_erased AND completed_at IS NULL
      AND unreadable AND failure IS NULL AND sweep_hard_stop_at IS NOT NULL)));

ALTER TABLE sessions.session_erasure_events
  DROP CONSTRAINT session_erasure_events_kind_check,
  ADD CONSTRAINT session_erasure_events_kind_check CHECK (kind IN ('requested', 'repeated', 'retried', 'fenced', 'fence_failed', 'step',
    'failed', 'completed', 'completion_withheld', 'erased_unverified', 'sweep_pass', 'sweep_late_object',
    'sweep_attempt_failed', 'sweep_pass_failed', 'sweep_ended'));

-- 3. Sweep schedule and outcome. Bound immutably to the receipt (key and request id) and to the store
-- identity recorded on its run. Never deleted.
CREATE TABLE sessions.session_erasure_sweeps (
  org_id text NOT NULL,
  workspace_id text NOT NULL,
  source text NOT NULL,
  session_id text NOT NULL,
  request_id text NOT NULL,
  pass_no smallint NOT NULL CHECK (pass_no BETWEEN 1 AND 9),
  due_at timestamptz NOT NULL,
  hard_stop_at timestamptz NOT NULL,
  accelerated boolean NOT NULL DEFAULT false,
  bucket text NOT NULL,
  key_root text NOT NULL,
  store_ref text NOT NULL CHECK (store_ref ~ '^[0-9a-f]{64}$'),
  storage_namespace_sha256 text CHECK (storage_namespace_sha256 IS NULL OR storage_namespace_sha256 ~ '^[0-9a-f]{64}$'),
  lease_id uuid,
  lease_until timestamptz,
  attempts smallint NOT NULL DEFAULT 0 CHECK (attempts BETWEEN 0 AND 5),
  next_attempt_at timestamptz,
  done_at timestamptz,
  failed_at timestamptz,
  late_objects bigint CHECK (late_objects IS NULL OR late_objects >= 0),
  PRIMARY KEY (org_id, workspace_id, source, session_id, pass_no),
  FOREIGN KEY (org_id, workspace_id, source, session_id) REFERENCES sessions.session_erasure_receipts,
  FOREIGN KEY (request_id) REFERENCES sessions.session_erasure_receipts (request_id),
  CHECK (due_at <= hard_stop_at),
  CHECK (next_attempt_at IS NULL OR next_attempt_at <= hard_stop_at),
  CHECK (done_at IS NULL OR failed_at IS NULL),
  CHECK ((lease_id IS NULL) = (lease_until IS NULL))
);
CREATE INDEX session_erasure_sweeps_due_idx ON sessions.session_erasure_sweeps (store_ref, due_at)
  WHERE done_at IS NULL AND failed_at IS NULL;
CREATE INDEX session_erasure_sweeps_org_lease_idx ON sessions.session_erasure_sweeps (org_id, lease_until)
  WHERE lease_until IS NOT NULL;

CREATE TABLE sessions.session_erasure_sweep_outcomes (
  org_id text NOT NULL,
  workspace_id text NOT NULL,
  source text NOT NULL,
  session_id text NOT NULL,
  request_id text NOT NULL,
  ended_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  -- hard_stop: the window closed with passes unprocessed or failed; passes_resolved: every pass ended.
  -- Neither is a verification: the receipt stays erased_unverified either way.
  reason text NOT NULL CHECK (reason IN ('hard_stop', 'passes_resolved')),
  passes_done integer NOT NULL CHECK (passes_done >= 0),
  passes_failed integer NOT NULL CHECK (passes_failed >= 0),
  passes_unprocessed integer NOT NULL CHECK (passes_unprocessed >= 0),
  late_objects bigint NOT NULL CHECK (late_objects >= 0),
  PRIMARY KEY (org_id, workspace_id, source, session_id),
  FOREIGN KEY (org_id, workspace_id, source, session_id) REFERENCES sessions.session_erasure_receipts,
  FOREIGN KEY (request_id) REFERENCES sessions.session_erasure_receipts (request_id)
);
ALTER TABLE sessions.session_erasure_sweeps ENABLE ROW LEVEL SECURITY;
ALTER TABLE sessions.session_erasure_sweep_outcomes ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON sessions.session_erasure_sweeps, sessions.session_erasure_sweep_outcomes
  FROM PUBLIC, anon, authenticated, service_role, bulls96_session_ingest;
CREATE TRIGGER session_erasure_sweeps_never_deleted BEFORE DELETE ON sessions.session_erasure_sweeps
  FOR EACH ROW EXECUTE FUNCTION sessions.ingest_operator_erase_append_only();
CREATE TRIGGER session_erasure_sweeps_no_truncate BEFORE TRUNCATE ON sessions.session_erasure_sweeps
  FOR EACH STATEMENT EXECUTE FUNCTION sessions.ingest_operator_erase_append_only();
CREATE TRIGGER session_erasure_sweep_outcomes_append_only BEFORE UPDATE OR DELETE ON sessions.session_erasure_sweep_outcomes
  FOR EACH ROW EXECUTE FUNCTION sessions.ingest_operator_erase_append_only();
CREATE TRIGGER session_erasure_sweep_outcomes_no_truncate BEFORE TRUNCATE ON sessions.session_erasure_sweep_outcomes
  FOR EACH STATEMENT EXECUTE FUNCTION sessions.ingest_operator_erase_append_only();

-- The binding, the window and a pass's end are immutable once set.
CREATE FUNCTION sessions.ingest_operator_sweep_row_guard() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $sweep_guard$
BEGIN
  IF (NEW.org_id, NEW.workspace_id, NEW.source, NEW.session_id, NEW.request_id, NEW.pass_no, NEW.hard_stop_at,
      NEW.bucket, NEW.key_root, NEW.store_ref, NEW.storage_namespace_sha256)
     IS DISTINCT FROM (OLD.org_id, OLD.workspace_id, OLD.source, OLD.session_id, OLD.request_id, OLD.pass_no, OLD.hard_stop_at,
      OLD.bucket, OLD.key_root, OLD.store_ref, OLD.storage_namespace_sha256)
     OR (OLD.done_at IS NOT NULL OR OLD.failed_at IS NOT NULL)
     OR NEW.attempts < OLD.attempts THEN
    RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'operator erase: a sweep pass binding or result is fixed';
  END IF;
  RETURN NEW;
END $sweep_guard$;
CREATE TRIGGER session_erasure_sweeps_fixed BEFORE UPDATE ON sessions.session_erasure_sweeps
  FOR EACH ROW EXECUTE FUNCTION sessions.ingest_operator_sweep_row_guard();

-- 4. Helpers.
-- Constant false in this cut: no erase is classified verified.
CREATE FUNCTION sessions.operator_erase_eligible_v1(p_org text, p_ws text, p_source text, p_session text) RETURNS boolean
LANGUAGE sql IMMUTABLE SET search_path = pg_catalog, pg_temp AS $eligible$
  SELECT false
$eligible$;

-- Database evidence that summary or status workers ran on this install: a summary or verdict row, or a
-- summary/status job a worker started (attempts > 0) or dead-lettered (dlq). Unclaimed fanout jobs do not
-- count: ingest enqueues them even with the workers scaled to 0. pipeline_dead_letters cannot hold these
-- stages (its stage CHECK lists only ingest-side stages), so it is not consulted.
CREATE FUNCTION sessions.operator_erase_worker_history_v1() RETURNS boolean
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $history$
DECLARE v boolean;
BEGIN
  IF to_regclass('sessions.session_summaries') IS NOT NULL THEN
    EXECUTE 'SELECT EXISTS(SELECT 1 FROM sessions.session_summaries)' INTO v;
    IF v THEN RETURN true; END IF;
  END IF;
  IF to_regclass('sessions.session_verdicts') IS NOT NULL THEN
    EXECUTE 'SELECT EXISTS(SELECT 1 FROM sessions.session_verdicts)' INTO v;
    IF v THEN RETURN true; END IF;
  END IF;
  IF to_regclass('sessions.pipeline_jobs') IS NOT NULL THEN
    EXECUTE 'SELECT EXISTS(SELECT 1 FROM sessions.pipeline_jobs WHERE stage IN (''summary-short'', ''summary-long'', ''status-classify'') AND (attempts > 0 OR dlq))' INTO v;
    IF v THEN RETURN true; END IF;
  END IF;
  RETURN false;
END $history$;

-- The install mode for the triggers and functions below (not granted).
CREATE FUNCTION sessions.operator_erase_mode_text() RETURNS text
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $mode_text$
  SELECT mode FROM sessions.operator_erase_install_mode WHERE singleton
$mode_text$;

-- The install mode and the bound eraser role, for the runtime's environment-expectation check.
CREATE FUNCTION sessions.operator_erase_install_mode_v1() RETURNS jsonb
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $mode$
  SELECT jsonb_build_object('mode', mode, 'eraserRoleArnSha256', eraser_role_arn_sha256)
    FROM sessions.operator_erase_install_mode WHERE singleton
$mode$;

-- 5. Receipt class: set once, sticky, and a legacy_unverified receipt never completes.
CREATE FUNCTION sessions.operator_erase_receipt_class() RETURNS trigger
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
    RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'operator erase: a receipt verification class is fixed';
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
CREATE TRIGGER session_erasure_receipts_class BEFORE INSERT OR UPDATE ON sessions.session_erasure_receipts
  FOR EACH ROW EXECUTE FUNCTION sessions.operator_erase_receipt_class();

-- 6. The receipt as returned to callers. Unchanged for zero_worker receipts; the classified fields are
-- added only for other classes.
CREATE OR REPLACE FUNCTION sessions.ingest_operator_erase_render(p_org text,p_ws text,p_source text,p_session text) RETURNS jsonb
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $render$
 SELECT jsonb_build_object('orgId',r.org_id,'workspaceId',r.workspace_id,'source',r.source,'sessionId',r.session_id,
   'requestId',r.request_id,'status',r.status,'requestedAt',r.requested_at,'completedAt',r.completed_at,
   'unreadable',r.unreadable,'unreadableAt',r.unreadable_at,'bytesErased',r.bytes_erased,'bytesErasedAt',r.bytes_erased_at,
   'artifacts',r.artifacts,'uploadsFenced',r.uploads_fenced,'failure',r.failure,'legacyScope',r.legacy_scope,
   'actor',jsonb_build_object('kind',r.actor_kind,'id',r.actor_id),'attempts',r.attempts)
  || CASE WHEN r.verification_class = 'zero_worker' THEN '{}'::jsonb ELSE jsonb_build_object(
   'verificationClass',r.verification_class,'legacyResidual',r.legacy_residual,'sweepEndsAt',r.sweep_hard_stop_at,
   'sweepExpired',EXISTS(SELECT 1 FROM sessions.session_erasure_sweep_outcomes AS o
     WHERE o.org_id=r.org_id AND o.workspace_id=r.workspace_id AND o.source=r.source AND o.session_id=r.session_id),
   'failedPasses',(SELECT count(*) FROM sessions.session_erasure_sweeps AS w
     WHERE w.org_id=r.org_id AND w.workspace_id=r.workspace_id AND w.source=r.source AND w.session_id=r.session_id
       AND w.failed_at IS NOT NULL)) END
 FROM sessions.session_erasure_receipts AS r
 WHERE r.org_id=p_org AND r.workspace_id=p_ws AND r.source=p_source AND r.session_id=p_session
$render$;

-- 7. Admission check for the runtime (TS gate SESSION_ERASE_UNVERIFIED_OUTCOME): refuses before any write
-- when the install needs the worker transition, or is in it while the unverified outcome is disabled.
CREATE FUNCTION sessions.operator_erase_admission_v1(p_unverified_outcome_enabled boolean) RETURNS jsonb
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $admission$
DECLARE v_mode text;v_history boolean;
BEGIN
  PERFORM sessions.ingest_require_role('bulls96_session_ingest');
  v_mode := sessions.operator_erase_mode_text();
  IF v_mode = 'worker_transition' THEN
    IF p_unverified_outcome_enabled IS NOT TRUE THEN
      RAISE EXCEPTION USING ERRCODE = 'RH013', MESSAGE = 'operator erase: the unverified outcome is disabled on a worker-transition install';
    END IF;
    RETURN jsonb_build_object('mode', v_mode);
  END IF;
  v_history := sessions.operator_erase_worker_history_v1();
  IF v_history THEN
    RAISE EXCEPTION USING ERRCODE = 'RH013',
      MESSAGE = 'operator erase: summary or status workers ran on this install; select the worker transition first';
  END IF;
  RETURN jsonb_build_object('mode', v_mode);
END $admission$;

-- 8. The final outcome of a legacy_unverified erase. Lease-gated (the run's existing authorize), only when
-- every cleanup stage reported done or not_applicable, idempotent on repeat. Creates the sweep schedule in
-- the same transaction.
CREATE FUNCTION sessions.operator_erase_record_unverified_core(p_org text, p_ws text, p_source text, p_session text,
  p_authorized boolean, p_unverified_outcome_enabled boolean) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $record_core$
DECLARE r sessions.session_erasure_receipts%ROWTYPE;q sessions.session_erasure_runs%ROWTYPE;
  v_now timestamptz := clock_timestamp();v_stop timestamptz;
  -- Pass 9 is the explicit final pass, due 6 hours BEFORE the hard stop (room for its 5 attempts: 1m+5m+30m+2h of
  -- backoff and 15-minute leases), never at it. review R3.
  c_offsets CONSTANT interval[] := ARRAY['1 hour','6 hours','24 hours','3 days','7 days','14 days','30 days','60 days','89 days 18 hours']::interval[];
BEGIN
  SELECT * INTO r FROM sessions.session_erasure_receipts
   WHERE org_id=p_org AND workspace_id=p_ws AND source=p_source AND session_id=p_session FOR UPDATE;
  IF NOT FOUND THEN RAISE EXCEPTION USING ERRCODE='P0002', MESSAGE='operator erase: no receipt'; END IF;
  IF r.status = 'erased_unverified' THEN RETURN sessions.ingest_operator_erase_render(p_org,p_ws,p_source,p_session); END IF;
  IF p_unverified_outcome_enabled IS NOT TRUE THEN
    RAISE EXCEPTION USING ERRCODE='RH013', MESSAGE='operator erase: the unverified outcome is disabled';
  END IF;
  IF NOT p_authorized THEN
    RAISE EXCEPTION USING ERRCODE='RH014', MESSAGE='operator erase: writer or lease still pending';
  END IF;
  IF r.status <> 'in_progress' OR r.verification_class <> 'legacy_unverified' OR NOT r.uploads_fenced OR NOT r.unreadable
     OR r.failure IS NOT NULL OR EXISTS(SELECT 1 FROM jsonb_each(r.artifacts) AS a WHERE a.value->>'state' NOT IN ('done', 'not_applicable'))
     OR (SELECT count(*) FROM jsonb_object_keys(r.artifacts)) <> cardinality(sessions.ingest_operator_erase_artifact_keys()) THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='operator erase: every cleanup stage must report done first';
  END IF;
  SELECT * INTO STRICT q FROM sessions.session_erasure_runs
   WHERE org_id=p_org AND workspace_id=p_ws AND source=p_source AND session_id=p_session;
  v_stop := v_now + interval '90 days';
  PERFORM set_config('bulls96.operator_erase_record_unverified', 'on', true);
  UPDATE sessions.session_erasure_receipts SET status='erased_unverified', legacy_residual='unverified',
    sweep_hard_stop_at=v_stop, updated_at=v_now
   WHERE org_id=p_org AND workspace_id=p_ws AND source=p_source AND session_id=p_session;
  PERFORM set_config('bulls96.operator_erase_record_unverified', 'off', true);
  INSERT INTO sessions.session_erasure_events(org_id,workspace_id,source,session_id,request_id,kind)
  VALUES (p_org,p_ws,p_source,p_session,r.request_id,'erased_unverified');
  INSERT INTO sessions.session_erasure_sweeps(org_id,workspace_id,source,session_id,request_id,pass_no,due_at,hard_stop_at,
    bucket,key_root,store_ref,storage_namespace_sha256)
  SELECT p_org,p_ws,p_source,p_session,r.request_id,i,least(v_now + c_offsets[i], v_stop),v_stop,
    q.bucket,q.key_root,q.store_ref,q.storage_namespace_sha256
   FROM generate_series(1, cardinality(c_offsets)) AS i;
  RETURN sessions.ingest_operator_erase_render(p_org,p_ws,p_source,p_session);
END $record_core$;

CREATE FUNCTION sessions.ingest_operator_runtime_record_unverified(p_org text,p_ws text,p_source text,p_session text,
  p_lease uuid, p_unverified_outcome_enabled boolean) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $record_unverified$
BEGIN
  PERFORM sessions.ingest_require_role('bulls96_session_ingest');
  RETURN sessions.operator_erase_record_unverified_core(p_org,p_ws,p_source,p_session,
    sessions.ingest_operator_runtime_authorize(p_org,p_ws,p_source,p_session,p_lease), p_unverified_outcome_enabled);
END $record_unverified$;

CREATE FUNCTION sessions.ingest_operator_runtime_record_unverified_azure(p_org text,p_ws text,p_source text,p_session text,
  p_lease uuid, p_namespace_sha256 text, p_store_ref text, p_unverified_outcome_enabled boolean) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $record_unverified_azure$
BEGIN
  PERFORM sessions.ingest_require_role('bulls96_session_ingest');
  RETURN sessions.operator_erase_record_unverified_core(p_org,p_ws,p_source,p_session,
    sessions.ingest_operator_runtime_authorize_azure(p_org,p_ws,p_source,p_session,p_lease,p_namespace_sha256,p_store_ref),
    p_unverified_outcome_enabled);
END $record_unverified_azure$;

-- 9. The sweep. One leased pass per org at a time. Exactly 5 attempts per pass (delays 1m, 5m, 30m, 2h
-- before attempts 2-5), then pass_failed and the next planned pass proceeds. A late find moves only the
-- NEXT pass to now + 1h (at most 3 accelerations, never past the hard stop). After the hard stop nothing
-- runs: the outcome is recorded with its unprocessed and failed counts.
CREATE FUNCTION sessions.ingest_operator_sweep_end(p_org text,p_ws text,p_source text,p_session text,p_reason text) RETURNS void
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $sweep_end$
DECLARE v_request text;
BEGIN
  IF EXISTS(SELECT 1 FROM sessions.session_erasure_sweep_outcomes
    WHERE org_id=p_org AND workspace_id=p_ws AND source=p_source AND session_id=p_session) THEN RETURN; END IF;
  SELECT request_id INTO STRICT v_request FROM sessions.session_erasure_receipts
   WHERE org_id=p_org AND workspace_id=p_ws AND source=p_source AND session_id=p_session;
  INSERT INTO sessions.session_erasure_sweep_outcomes(org_id,workspace_id,source,session_id,request_id,reason,
    passes_done,passes_failed,passes_unprocessed,late_objects)
  SELECT p_org,p_ws,p_source,p_session,v_request,p_reason,
    count(*) FILTER (WHERE done_at IS NOT NULL), count(*) FILTER (WHERE failed_at IS NOT NULL),
    count(*) FILTER (WHERE done_at IS NULL AND failed_at IS NULL), coalesce(sum(late_objects),0)
   FROM sessions.session_erasure_sweeps WHERE org_id=p_org AND workspace_id=p_ws AND source=p_source AND session_id=p_session;
  INSERT INTO sessions.session_erasure_events(org_id,workspace_id,source,session_id,request_id,kind,state)
  VALUES (p_org,p_ws,p_source,p_session,v_request,'sweep_ended',p_reason);
END $sweep_end$;

CREATE FUNCTION sessions.ingest_operator_sweep_claim(p_lease uuid, p_store_ref text, p_namespace_sha256 text) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $sweep_claim$
DECLARE s sessions.session_erasure_sweeps%ROWTYPE;v_now timestamptz := clock_timestamp();e record;
BEGIN
  PERFORM sessions.ingest_require_role('bulls96_session_ingest');
  IF p_lease IS NULL OR p_store_ref IS NULL OR p_store_ref !~ '^[0-9a-f]{64}$'
     OR (p_namespace_sha256 IS NOT NULL AND p_namespace_sha256 !~ '^[0-9a-f]{64}$') THEN
    RAISE EXCEPTION USING ERRCODE='22023', MESSAGE='operator erase: sweep claim is malformed';
  END IF;
  -- Close windows whose hard stop passed (no live lease), with their counts. Bounded per call.
  FOR e IN SELECT DISTINCT w.org_id, w.workspace_id, w.source, w.session_id FROM sessions.session_erasure_sweeps AS w
    WHERE w.store_ref=p_store_ref AND w.storage_namespace_sha256 IS NOT DISTINCT FROM p_namespace_sha256
      AND w.hard_stop_at<=v_now
      AND NOT EXISTS(SELECT 1 FROM sessions.session_erasure_sweeps AS l WHERE l.org_id=w.org_id AND l.workspace_id=w.workspace_id
        AND l.source=w.source AND l.session_id=w.session_id AND l.lease_until>v_now)
      AND NOT EXISTS(SELECT 1 FROM sessions.session_erasure_sweep_outcomes AS o WHERE o.org_id=w.org_id
        AND o.workspace_id=w.workspace_id AND o.source=w.source AND o.session_id=w.session_id)
    LIMIT 16 LOOP
    PERFORM sessions.ingest_operator_sweep_end(e.org_id, e.workspace_id, e.source, e.session_id, 'hard_stop');
  END LOOP;
  FOR s IN SELECT w.* FROM sessions.session_erasure_sweeps AS w
    WHERE w.store_ref=p_store_ref AND w.storage_namespace_sha256 IS NOT DISTINCT FROM p_namespace_sha256
      AND w.done_at IS NULL AND w.failed_at IS NULL AND w.hard_stop_at>v_now
      AND coalesce(w.next_attempt_at, w.due_at)<=v_now AND (w.lease_until IS NULL OR w.lease_until<=v_now)
      AND NOT EXISTS(SELECT 1 FROM sessions.session_erasure_sweep_outcomes AS o WHERE o.org_id=w.org_id
        AND o.workspace_id=w.workspace_id AND o.source=w.source AND o.session_id=w.session_id)
    ORDER BY coalesce(w.next_attempt_at, w.due_at), w.org_id, w.workspace_id, w.source, w.session_id, w.pass_no
    FOR UPDATE OF w SKIP LOCKED LIMIT 32 LOOP
    IF s.attempts >= 5 THEN
      -- A lapsed lease on the fifth attempt: the pass failed (crash recovery counts the attempt).
      UPDATE sessions.session_erasure_sweeps SET lease_id=NULL, lease_until=NULL, failed_at=v_now
       WHERE org_id=s.org_id AND workspace_id=s.workspace_id AND source=s.source AND session_id=s.session_id AND pass_no=s.pass_no;
      INSERT INTO sessions.session_erasure_events(org_id,workspace_id,source,session_id,request_id,kind,count)
      VALUES (s.org_id,s.workspace_id,s.source,s.session_id,s.request_id,'sweep_pass_failed',s.pass_no);
      IF NOT EXISTS(SELECT 1 FROM sessions.session_erasure_sweeps WHERE org_id=s.org_id AND workspace_id=s.workspace_id
        AND source=s.source AND session_id=s.session_id AND done_at IS NULL AND failed_at IS NULL) THEN
        PERFORM sessions.ingest_operator_sweep_end(s.org_id,s.workspace_id,s.source,s.session_id,'passes_resolved');
      END IF;
      CONTINUE;
    END IF;
    -- At most one leased pass per org.
    IF NOT pg_try_advisory_xact_lock(hashtextextended('96bulls:operator-erase-sweep-org:' || s.org_id, 0)) THEN CONTINUE; END IF;
    IF EXISTS(SELECT 1 FROM sessions.session_erasure_sweeps AS o WHERE o.org_id=s.org_id AND o.lease_until>v_now) THEN CONTINUE; END IF;
    -- The lease never outlives the hard stop (review R3).
    UPDATE sessions.session_erasure_sweeps SET lease_id=p_lease, lease_until=least(v_now + interval '15 minutes', s.hard_stop_at),
      attempts=attempts+1, next_attempt_at=NULL
     WHERE org_id=s.org_id AND workspace_id=s.workspace_id AND source=s.source AND session_id=s.session_id AND pass_no=s.pass_no;
    RETURN jsonb_build_object('orgId',s.org_id,'workspaceId',s.workspace_id,'source',s.source,'sessionId',s.session_id,
      'requestId',s.request_id,'passNo',s.pass_no,'attempt',s.attempts+1,'leaseToken',p_lease,'hardStopAt',s.hard_stop_at,
      'leaseUntil',least(v_now + interval '15 minutes', s.hard_stop_at),
      'bucket',s.bucket,'keyRoot',s.key_root,'storeRef',s.store_ref,'storageNamespaceSha256',s.storage_namespace_sha256,
      -- Only the receipt's recorded scope; never a new id.
      'sessionIds',(SELECT jsonb_agg(target_session_id ORDER BY target_session_id COLLATE "C") FROM sessions.session_erasure_scopes
        WHERE org_id=s.org_id AND workspace_id=s.workspace_id AND source=s.source AND session_id=s.session_id));
  END LOOP;
  RETURN NULL;
END $sweep_claim$;

-- The sweep pass authority, on the database clock (review R3): the milliseconds this lease may still be used,
-- measured NOW on the database clock, less a one-minute margin, capped by the immutable hard stop; 0 when the lease is
-- not held (foreign, settled, failed) or under that margin. The runtime calls it before every unit of work and bounds
-- every later provider request by (its own send time + this value), so a delayed reply can only shorten the window.
CREATE FUNCTION sessions.ingest_operator_sweep_authorize(p_org text,p_ws text,p_source text,p_session text,p_pass integer,
  p_lease uuid) RETURNS bigint
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $sweep_authorize$
DECLARE v_now timestamptz := clock_timestamp();v_until timestamptz;
BEGIN
  PERFORM sessions.ingest_require_role('bulls96_session_ingest');
  IF p_lease IS NULL THEN RETURN 0; END IF;
  SELECT least(lease_until, hard_stop_at) INTO v_until FROM sessions.session_erasure_sweeps
    WHERE org_id=p_org AND workspace_id=p_ws AND source=p_source AND session_id=p_session AND pass_no=p_pass
      AND lease_id=p_lease AND done_at IS NULL AND failed_at IS NULL;
  IF v_until IS NULL THEN RETURN 0; END IF;
  RETURN greatest(0, floor(extract(epoch FROM (v_until - v_now - interval '1 minute')) * 1000))::bigint;
END $sweep_authorize$;

CREATE FUNCTION sessions.ingest_operator_sweep_settle(p_org text,p_ws text,p_source text,p_session text,p_pass integer,
  p_lease uuid, p_outcome text, p_late_objects bigint, p_error_code text) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $sweep_settle$
DECLARE s sessions.session_erasure_sweeps%ROWTYPE;v_now timestamptz := clock_timestamp();v_next smallint;v_due timestamptz;
  c_delays CONSTANT interval[] := ARRAY['1 minute','5 minutes','30 minutes','2 hours']::interval[];
BEGIN
  PERFORM sessions.ingest_require_role('bulls96_session_ingest');
  IF p_outcome IS NULL OR p_outcome NOT IN ('done', 'failed')
     OR (p_outcome = 'done') <> (p_late_objects IS NOT NULL AND p_error_code IS NULL)
     OR (p_late_objects IS NOT NULL AND p_late_objects < 0)
     OR (p_error_code IS NOT NULL AND p_error_code !~ '^[A-Za-z][A-Za-z0-9_.-]{0,63}$') THEN
    RAISE EXCEPTION USING ERRCODE='22023', MESSAGE='operator erase: sweep result is malformed';
  END IF;
  SELECT * INTO s FROM sessions.session_erasure_sweeps
   WHERE org_id=p_org AND workspace_id=p_ws AND source=p_source AND session_id=p_session AND pass_no=p_pass FOR UPDATE;
  -- The row lock may have waited: decide on the time AFTER acquiring it, never the time the call began (review R3).
  v_now := clock_timestamp();
  -- Nothing settles at or after the immutable hard stop; the window closes with the pass unprocessed (review R3).
  IF FOUND AND v_now >= s.hard_stop_at THEN
    RAISE EXCEPTION USING ERRCODE='RH014', MESSAGE='operator erase: the sweep window has closed';
  END IF;
  IF NOT FOUND OR p_lease IS NULL OR s.lease_id IS DISTINCT FROM p_lease OR s.lease_until<=v_now THEN
    RAISE EXCEPTION USING ERRCODE='RH014', MESSAGE='operator erase: stale or foreign sweep lease';
  END IF;
  IF p_outcome = 'done' THEN
    UPDATE sessions.session_erasure_sweeps SET done_at=v_now, late_objects=p_late_objects, lease_id=NULL, lease_until=NULL
     WHERE org_id=p_org AND workspace_id=p_ws AND source=p_source AND session_id=p_session AND pass_no=p_pass;
    INSERT INTO sessions.session_erasure_events(org_id,workspace_id,source,session_id,request_id,kind,count)
    VALUES (p_org,p_ws,p_source,p_session,s.request_id,'sweep_pass',p_late_objects);
    IF p_late_objects > 0 THEN
      INSERT INTO sessions.session_erasure_events(org_id,workspace_id,source,session_id,request_id,kind,count)
      VALUES (p_org,p_ws,p_source,p_session,s.request_id,'sweep_late_object',p_late_objects);
      IF (SELECT count(*) FROM sessions.session_erasure_sweeps WHERE org_id=p_org AND workspace_id=p_ws AND source=p_source
          AND session_id=p_session AND accelerated) < 3 THEN
        SELECT pass_no, due_at INTO v_next, v_due FROM sessions.session_erasure_sweeps
         WHERE org_id=p_org AND workspace_id=p_ws AND source=p_source AND session_id=p_session AND pass_no>p_pass
           AND done_at IS NULL AND failed_at IS NULL ORDER BY pass_no LIMIT 1;
        IF FOUND AND least(v_now + interval '1 hour', s.hard_stop_at) < v_due THEN
          UPDATE sessions.session_erasure_sweeps SET due_at=least(v_now + interval '1 hour', s.hard_stop_at), accelerated=true
           WHERE org_id=p_org AND workspace_id=p_ws AND source=p_source AND session_id=p_session AND pass_no=v_next;
        END IF;
      END IF;
    END IF;
  ELSIF s.attempts >= 5 THEN
    UPDATE sessions.session_erasure_sweeps SET failed_at=v_now, lease_id=NULL, lease_until=NULL
     WHERE org_id=p_org AND workspace_id=p_ws AND source=p_source AND session_id=p_session AND pass_no=p_pass;
    INSERT INTO sessions.session_erasure_events(org_id,workspace_id,source,session_id,request_id,kind,count,error_code)
    VALUES (p_org,p_ws,p_source,p_session,s.request_id,'sweep_pass_failed',p_pass,p_error_code);
  ELSE
    UPDATE sessions.session_erasure_sweeps SET lease_id=NULL, lease_until=NULL,
      next_attempt_at=least(v_now + c_delays[s.attempts], s.hard_stop_at)
     WHERE org_id=p_org AND workspace_id=p_ws AND source=p_source AND session_id=p_session AND pass_no=p_pass;
    INSERT INTO sessions.session_erasure_events(org_id,workspace_id,source,session_id,request_id,kind,count,error_code)
    VALUES (p_org,p_ws,p_source,p_session,s.request_id,'sweep_attempt_failed',s.attempts,p_error_code);
  END IF;
  IF NOT EXISTS(SELECT 1 FROM sessions.session_erasure_sweeps WHERE org_id=p_org AND workspace_id=p_ws AND source=p_source
    AND session_id=p_session AND done_at IS NULL AND failed_at IS NULL) THEN
    PERFORM sessions.ingest_operator_sweep_end(p_org,p_ws,p_source,p_session,'passes_resolved');
  END IF;
  RETURN sessions.ingest_operator_erase_render(p_org,p_ws,p_source,p_session);
END $sweep_settle$;

-- 10. The owner's one-way selection of the worker transition (supabase/operations/
-- operator_erase_select_worker_transition.sql). Allowed only while no erasure receipt exists in any status:
-- every receipt is then born legacy_unverified, so no receipt needs reclassifying. GLOBAL EXCLUSIVE
-- serializes it with every erase begin (org SHARED, then GLOBAL), so a first insert either precedes it
-- (and the selection refuses) or follows it (and is born legacy_unverified). Never granted: owner only.
CREATE FUNCTION sessions.operator_erase_select_worker_transition_v1(p_attested boolean, p_attestation_sha256 text,
  p_eraser_role_arn_sha256 text) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $select_transition$
DECLARE v_n bigint;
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
  SELECT count(*) INTO v_n FROM sessions.session_erasure_receipts;
  IF v_n <> 0 THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='operator erase: the worker transition needs an install with no erasure receipt';
  END IF;
  UPDATE sessions.operator_erase_install_mode SET mode='worker_transition', selected_at=clock_timestamp(),
    attestation_sha256=p_attestation_sha256, eraser_role_arn_sha256=p_eraser_role_arn_sha256, receipts_at_transition=0
   WHERE singleton;
  RETURN jsonb_build_object('mode','worker_transition','changed',true,'receiptsAtTransition',0);
END $select_transition$;

REVOKE ALL ON FUNCTION sessions.operator_erase_install_mode_guard(), sessions.ingest_operator_sweep_row_guard(),
  sessions.operator_erase_eligible_v1(text,text,text,text), sessions.operator_erase_worker_history_v1(),
  sessions.operator_erase_install_mode_v1(), sessions.operator_erase_mode_text(), sessions.operator_erase_receipt_class(),
  sessions.operator_erase_admission_v1(boolean),
  sessions.operator_erase_record_unverified_core(text,text,text,text,boolean,boolean),
  sessions.ingest_operator_runtime_record_unverified(text,text,text,text,uuid,boolean),
  sessions.ingest_operator_runtime_record_unverified_azure(text,text,text,text,uuid,text,text,boolean),
  sessions.ingest_operator_sweep_end(text,text,text,text,text),
  sessions.ingest_operator_sweep_claim(uuid,text,text),
  sessions.ingest_operator_sweep_settle(text,text,text,text,integer,uuid,text,bigint,text),
  sessions.ingest_operator_sweep_authorize(text,text,text,text,integer,uuid),
  sessions.operator_erase_select_worker_transition_v1(boolean,text,text)
  FROM PUBLIC, anon, authenticated, service_role;
GRANT EXECUTE ON FUNCTION sessions.operator_erase_admission_v1(boolean),
  sessions.operator_erase_install_mode_v1(), sessions.operator_erase_worker_history_v1(),
  sessions.ingest_operator_runtime_record_unverified(text,text,text,text,uuid,boolean),
  sessions.ingest_operator_runtime_record_unverified_azure(text,text,text,text,uuid,text,text,boolean),
  sessions.ingest_operator_sweep_claim(uuid,text,text),
  sessions.ingest_operator_sweep_settle(text,text,text,text,integer,uuid,text,bigint,text),
  sessions.ingest_operator_sweep_authorize(text,text,text,text,integer,uuid)
  TO bulls96_session_ingest;
