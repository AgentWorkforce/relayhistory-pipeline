-- T139 TWO-PHASE OFFLINE PROTOTYPE (design docs/handoffs/t139-incarnation-binding.md, revision 5: 5.1-5.5, 5.12, 5.14).
-- NOT a migration: no slot, no apply. Loaded inline by t139-twophase.{pglite,postgres}.test.ts only.
-- Scope is the LOGICAL pointer only: runtime namespace enforcement, physical erasure and crypto erasure are excluded.
--
-- Locks: k = the logical session, kk = one logical key. The order is always k then kk.
--   per-key operations (allocate, complete, mark_unresolved, abort, activate) take k SHARED, then kk, then re-read the fence;
--   install_fence and drain take k EXCLUSIVE.
-- States: in_flight and unresolved are non-terminal; done, aborted, superseded and fenced are ABSORBING.
-- issued_op: committed BEFORE a request is sent. Its outcome is set only by a terminal receipt (5.14). A lost response
-- stays NULL permanently; a later GET adds only observed_present_at.

CREATE SCHEMA IF NOT EXISTS sessions;

CREATE TABLE sessions.t139tp_intents (
  intent_id uuid PRIMARY KEY,
  session text NOT NULL,
  logical_key text NOT NULL,
  key_seq bigint NOT NULL,
  incarnation bigint NOT NULL,
  kind text NOT NULL CHECK (kind IN ('write', 'delete')),
  object_key text,
  expected_length bigint,
  expected_sha256 text,
  lease_until timestamptz NOT NULL,
  state text NOT NULL DEFAULT 'in_flight' CHECK (state IN ('in_flight', 'unresolved', 'done', 'aborted', 'superseded', 'fenced')),
  reason text,
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  resolved_at timestamptz,
  UNIQUE (logical_key, key_seq),
  CHECK ((kind = 'write') = (object_key IS NOT NULL)),
  CHECK (kind = 'write' OR (expected_length IS NULL AND expected_sha256 IS NULL))
);

CREATE TABLE sessions.t139tp_issued_ops (
  op_id uuid PRIMARY KEY,
  intent_id uuid NOT NULL REFERENCES sessions.t139tp_intents,
  kind text NOT NULL CHECK (kind IN ('put', 'copy', 'delete')),
  object_key text NOT NULL,
  issued_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  deadline timestamptz NOT NULL,
  outcome text CHECK (outcome IN ('committed', 'rejected')),
  receipt jsonb,
  resolved_at timestamptz,
  observed_present_at timestamptz
);

CREATE TABLE sessions.t139tp_fences (session text PRIMARY KEY, fenced_at timestamptz NOT NULL DEFAULT clock_timestamp());

-- The logical pointer (the session_index stand-in): one row per logical key, moved only by activate and tombstones.
CREATE TABLE sessions.t139tp_pointer (
  logical_key text PRIMARY KEY,
  session text NOT NULL,
  intent_id uuid NOT NULL,
  key_seq bigint NOT NULL,
  object_key text,
  deleted boolean NOT NULL DEFAULT false,
  moved_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

-- Alerts (key reuse or corruption on a collision), kept for assertion.
CREATE TABLE sessions.t139tp_alerts (intent_id uuid, kind text, detail jsonb, at timestamptz DEFAULT clock_timestamp());

CREATE FUNCTION sessions.t139tp_k(p_session text) RETURNS bigint LANGUAGE sql IMMUTABLE AS
$$ SELECT pg_catalog.hashtextextended('t139tp:k' || chr(31) || p_session, 0) $$;
CREATE FUNCTION sessions.t139tp_kk(p_key text) RETURNS bigint LANGUAGE sql IMMUTABLE AS
$$ SELECT pg_catalog.hashtextextended('t139tp:kk' || chr(31) || p_key, 0) $$;

-- Take k SHARED then kk, and report whether the session is fenced (re-read after both grants).
CREATE FUNCTION sessions.t139tp_lock_key(p_session text, p_key text) RETURNS boolean LANGUAGE plpgsql VOLATILE AS $$
BEGIN
  PERFORM pg_advisory_xact_lock_shared(sessions.t139tp_k(p_session));
  PERFORM pg_advisory_xact_lock(sessions.t139tp_kk(p_key));
  RETURN EXISTS (SELECT 1 FROM sessions.t139tp_fences f WHERE f.session = p_session);
END $$;

-- 5.1 ALLOCATE: refused (RH139 'fenced') on a fenced session. The object_key embeds intent_id and is never reused;
-- key_seq = the key's max + 1 under kk. The frame header carries key_seq (5.12 item 3), so the digest can only be computed
-- once key_seq is known: the writer calls allocate and then pin IN ONE TRANSACTION, and issue_op refuses a PUT or COPY of
-- an unpinned intent. So length, digest and identity are still pinned before any request is sent.
CREATE FUNCTION sessions.t139tp_allocate(p_intent uuid, p_session text, p_key text, p_kind text, p_incarnation bigint,
  p_lease interval) RETURNS jsonb LANGUAGE plpgsql VOLATILE AS $$
DECLARE v_seq bigint; v_obj text;
BEGIN
  IF sessions.t139tp_lock_key(p_session, p_key) THEN
    RAISE EXCEPTION USING ERRCODE = 'RH139', MESSAGE = 'fenced';
  END IF;
  SELECT coalesce(max(key_seq), 0) + 1 INTO v_seq FROM sessions.t139tp_intents WHERE logical_key = p_key;
  v_obj := CASE WHEN p_kind = 'write' THEN p_session || '/' || p_key || '/' || p_intent::text END;
  INSERT INTO sessions.t139tp_intents (intent_id, session, logical_key, key_seq, incarnation, kind, object_key, lease_until)
  VALUES (p_intent, p_session, p_key, v_seq, p_incarnation, p_kind, v_obj, clock_timestamp() + p_lease);
  RETURN jsonb_build_object('intent_id', p_intent, 'key_seq', v_seq, 'object_key', v_obj);
END $$;

-- Pin the framed length and digest of a write intent, once (a second pin, or a pin of a non-write, is refused).
CREATE FUNCTION sessions.t139tp_pin(p_intent uuid, p_length bigint, p_sha256 text) RETURNS void LANGUAGE plpgsql VOLATILE AS $$
DECLARE i sessions.t139tp_intents;
BEGIN
  SELECT * INTO i FROM sessions.t139tp_intents WHERE intent_id = p_intent;
  IF NOT FOUND OR i.kind <> 'write' THEN RAISE EXCEPTION USING ERRCODE = 'RH139', MESSAGE = 'not_a_write'; END IF;
  IF sessions.t139tp_lock_key(i.session, i.logical_key) THEN RAISE EXCEPTION USING ERRCODE = 'RH139', MESSAGE = 'fenced'; END IF;
  UPDATE sessions.t139tp_intents SET expected_length = p_length, expected_sha256 = p_sha256
   WHERE intent_id = p_intent AND state = 'in_flight' AND expected_sha256 IS NULL;
  IF NOT FOUND THEN RAISE EXCEPTION USING ERRCODE = 'RH139', MESSAGE = 'already_pinned_or_terminal'; END IF;
END $$;

-- 5.12 item 5: the issued-op row is committed before the request leaves the process. A PUT or COPY is refused on a
-- fenced session or a terminal intent; a DELETE (sweep) is always allowed.
CREATE FUNCTION sessions.t139tp_issue_op(p_op uuid, p_intent uuid, p_kind text, p_deadline interval) RETURNS uuid
LANGUAGE plpgsql VOLATILE AS $$
DECLARE i sessions.t139tp_intents;
BEGIN
  SELECT * INTO i FROM sessions.t139tp_intents WHERE intent_id = p_intent;
  IF NOT FOUND THEN RAISE EXCEPTION USING ERRCODE = 'RH139', MESSAGE = 'unknown_intent'; END IF;
  IF p_kind <> 'delete' THEN
    IF sessions.t139tp_lock_key(i.session, i.logical_key) THEN RAISE EXCEPTION USING ERRCODE = 'RH139', MESSAGE = 'fenced'; END IF;
    SELECT * INTO i FROM sessions.t139tp_intents WHERE intent_id = p_intent;
    IF i.state NOT IN ('in_flight', 'unresolved') THEN RAISE EXCEPTION USING ERRCODE = 'RH139', MESSAGE = 'terminal_intent'; END IF;
    IF i.expected_sha256 IS NULL THEN RAISE EXCEPTION USING ERRCODE = 'RH139', MESSAGE = 'unpinned'; END IF;
  END IF;
  INSERT INTO sessions.t139tp_issued_ops (op_id, intent_id, kind, object_key, deadline)
  VALUES (p_op, p_intent, p_kind, i.object_key, clock_timestamp() + p_deadline);
  RETURN p_op;
END $$;

-- 5.14: only a terminal receipt resolves an op; the outcome is absorbing (a second receipt never changes it).
CREATE FUNCTION sessions.t139tp_record_receipt(p_op uuid, p_outcome text, p_receipt jsonb) RETURNS text LANGUAGE sql VOLATILE AS $$
  WITH u AS (UPDATE sessions.t139tp_issued_ops SET outcome = p_outcome, receipt = p_receipt, resolved_at = clock_timestamp()
              WHERE op_id = p_op AND outcome IS NULL RETURNING outcome)
  SELECT coalesce((SELECT outcome FROM u), 'already_' || (SELECT outcome FROM sessions.t139tp_issued_ops WHERE op_id = p_op))
$$;

-- A GET that found bytes for an op whose response was lost: an observation only, never a resolution.
CREATE FUNCTION sessions.t139tp_observe_present(p_op uuid) RETURNS void LANGUAGE sql VOLATILE AS $$
  UPDATE sessions.t139tp_issued_ops SET observed_present_at = coalesce(observed_present_at, clock_timestamp()) WHERE op_id = p_op
$$;

CREATE FUNCTION sessions.t139tp_alert(p_intent uuid, p_kind text, p_detail jsonb) RETURNS void LANGUAGE sql VOLATILE AS $$
  INSERT INTO sessions.t139tp_alerts (intent_id, kind, detail) VALUES (p_intent, p_kind, p_detail)
$$;

-- 5.2 COMPLETION CAS, and 5.3 frame verification (the observed frame is checked against the pinned row HERE, in the
-- authority, not only by the caller). p_observed = {length, sha256, intent_id, key_seq} from a parsed GET, or NULL for a
-- delete. Returns: done | superseded | denied_terminal:<state> | denied_fenced | denied_unpinned | denied_unissued |
-- aborted_mismatch | denied_identity.
-- A tombstone's completion moves the pointer to deleted in the SAME transaction (5.12 item 2), never backwards.
CREATE FUNCTION sessions.t139tp_complete(p_intent uuid, p_seq bigint, p_incarnation bigint, p_key text, p_observed jsonb)
RETURNS text LANGUAGE plpgsql VOLATILE AS $$
DECLARE i sessions.t139tp_intents; v_fenced boolean;
BEGIN
  SELECT * INTO i FROM sessions.t139tp_intents WHERE intent_id = p_intent;
  IF NOT FOUND THEN RETURN 'denied_identity'; END IF;
  v_fenced := sessions.t139tp_lock_key(i.session, p_key);
  SELECT * INTO i FROM sessions.t139tp_intents WHERE intent_id = p_intent;   -- the fresh read after both grants
  IF i.logical_key <> p_key OR i.key_seq <> p_seq OR i.incarnation <> p_incarnation THEN RETURN 'denied_identity'; END IF;
  IF i.state NOT IN ('in_flight', 'unresolved') THEN RETURN 'denied_terminal:' || i.state; END IF;
  IF v_fenced THEN RETURN 'denied_fenced'; END IF;
  -- A write completes only with a persisted pin AND an issued PUT or COPY (Pipeline HOLD at b02006b1: IS DISTINCT FROM
  -- accepted NULL against NULL, so an unpinned, never-issued write could complete and activate). The row stays non-terminal.
  IF i.kind = 'write' AND (i.expected_length IS NULL OR i.expected_sha256 IS NULL) THEN RETURN 'denied_unpinned'; END IF;
  IF i.kind = 'write' AND NOT EXISTS (SELECT 1 FROM sessions.t139tp_issued_ops o WHERE o.intent_id = i.intent_id AND o.kind IN ('put', 'copy')) THEN
    RETURN 'denied_unissued';
  END IF;
  IF i.kind = 'write' AND (p_observed IS NULL
      OR p_observed->>'length' IS NULL OR p_observed->>'sha256' IS NULL OR p_observed->>'intent_id' IS NULL OR p_observed->>'key_seq' IS NULL
      OR (p_observed->>'length')::bigint IS DISTINCT FROM i.expected_length
      OR p_observed->>'sha256' IS DISTINCT FROM i.expected_sha256
      OR (p_observed->>'intent_id')::uuid IS DISTINCT FROM i.intent_id
      OR (p_observed->>'key_seq')::bigint IS DISTINCT FROM i.key_seq) THEN
    UPDATE sessions.t139tp_intents SET state = 'aborted', reason = 'frame_mismatch', resolved_at = clock_timestamp() WHERE intent_id = p_intent;
    RETURN 'aborted_mismatch';
  END IF;
  IF EXISTS (SELECT 1 FROM sessions.t139tp_intents n WHERE n.logical_key = p_key AND n.key_seq > i.key_seq AND n.state = 'done') THEN
    UPDATE sessions.t139tp_intents SET state = 'superseded', reason = 'newer_done', resolved_at = clock_timestamp() WHERE intent_id = p_intent;
    RETURN 'superseded';
  END IF;
  UPDATE sessions.t139tp_intents SET state = 'done', resolved_at = clock_timestamp() WHERE intent_id = p_intent;
  IF i.kind = 'delete' THEN
    INSERT INTO sessions.t139tp_pointer AS p (logical_key, session, intent_id, key_seq, object_key, deleted)
    VALUES (p_key, i.session, i.intent_id, i.key_seq, NULL, true)
    ON CONFLICT (logical_key) DO UPDATE SET intent_id = EXCLUDED.intent_id, key_seq = EXCLUDED.key_seq, object_key = NULL,
      deleted = true, moved_at = clock_timestamp()
    WHERE p.key_seq < EXCLUDED.key_seq;
  END IF;
  RETURN 'done';
END $$;

-- 5.4: a GET found nothing after an ambiguous PUT: in_flight -> unresolved (NOT aborted; the PUT may still land).
CREATE FUNCTION sessions.t139tp_mark_unresolved(p_intent uuid) RETURNS text LANGUAGE plpgsql VOLATILE AS $$
DECLARE i sessions.t139tp_intents;
BEGIN
  SELECT * INTO i FROM sessions.t139tp_intents WHERE intent_id = p_intent;
  PERFORM sessions.t139tp_lock_key(i.session, i.logical_key);
  UPDATE sessions.t139tp_intents SET state = 'unresolved' WHERE intent_id = p_intent AND state = 'in_flight';
  RETURN (SELECT state FROM sessions.t139tp_intents WHERE intent_id = p_intent);
END $$;

-- 5.4 abort: by the writer (definite failure) at any time, or by a resolver only after lease_until + horizon with a fresh
-- GET showing the object absent. Terminal and irreversible.
CREATE FUNCTION sessions.t139tp_abort(p_intent uuid, p_by text, p_absent boolean, p_horizon interval, p_reason text) RETURNS text
LANGUAGE plpgsql VOLATILE AS $$
DECLARE i sessions.t139tp_intents;
BEGIN
  SELECT * INTO i FROM sessions.t139tp_intents WHERE intent_id = p_intent;
  PERFORM sessions.t139tp_lock_key(i.session, i.logical_key);
  SELECT * INTO i FROM sessions.t139tp_intents WHERE intent_id = p_intent;
  IF i.state NOT IN ('in_flight', 'unresolved') THEN RETURN 'denied_terminal:' || i.state; END IF;
  IF p_by = 'resolver' AND (NOT p_absent OR clock_timestamp() < i.lease_until + p_horizon) THEN RETURN 'denied_not_eligible'; END IF;
  UPDATE sessions.t139tp_intents SET state = 'aborted', reason = p_reason, resolved_at = clock_timestamp() WHERE intent_id = p_intent;
  RETURN 'aborted';
END $$;

-- 5.5 ACTIVATE for one delivery (the delivery names its intent). Under k SHARED + kk with a fresh read. Returns:
--   activated (pointer moved to this intent) | current (already there: idempotent)
--   displaced (a higher done write or a done tombstone exists: ack, no move)
--   retry_newer_pending (an in_flight or unresolved intent with a higher key_seq: retryable)
--   retry_not_done (this intent is still non-terminal: retryable)
--   dropped:<state> (aborted, superseded or fenced: never adopted; ack)   | fenced (the session is fenced: ack, no move)
-- The pointer never moves backwards (the upsert only advances key_seq).
CREATE FUNCTION sessions.t139tp_activate(p_intent uuid) RETURNS text LANGUAGE plpgsql VOLATILE AS $$
DECLARE i sessions.t139tp_intents; v_fenced boolean; v_top bigint; v_ptr sessions.t139tp_pointer;
BEGIN
  SELECT * INTO i FROM sessions.t139tp_intents WHERE intent_id = p_intent;
  IF NOT FOUND THEN RETURN 'dropped:unknown'; END IF;
  v_fenced := sessions.t139tp_lock_key(i.session, i.logical_key);
  SELECT * INTO i FROM sessions.t139tp_intents WHERE intent_id = p_intent;
  IF v_fenced THEN RETURN 'fenced'; END IF;
  IF i.state IN ('aborted', 'superseded', 'fenced') THEN RETURN 'dropped:' || i.state; END IF;
  IF i.state IN ('in_flight', 'unresolved') THEN RETURN 'retry_not_done'; END IF;
  IF i.kind = 'delete' THEN RETURN 'current'; END IF;   -- a tombstone moved the pointer at completion
  SELECT max(key_seq) INTO v_top FROM sessions.t139tp_intents WHERE logical_key = i.logical_key AND state = 'done';
  IF v_top > i.key_seq THEN RETURN 'displaced'; END IF;
  IF EXISTS (SELECT 1 FROM sessions.t139tp_intents n WHERE n.logical_key = i.logical_key AND n.key_seq > i.key_seq
              AND n.state IN ('in_flight', 'unresolved')) THEN RETURN 'retry_newer_pending'; END IF;
  SELECT * INTO v_ptr FROM sessions.t139tp_pointer WHERE logical_key = i.logical_key;
  IF FOUND AND v_ptr.intent_id = i.intent_id THEN RETURN 'current'; END IF;
  IF FOUND AND v_ptr.key_seq > i.key_seq THEN RETURN 'displaced'; END IF;
  INSERT INTO sessions.t139tp_pointer AS p (logical_key, session, intent_id, key_seq, object_key, deleted)
  VALUES (i.logical_key, i.session, i.intent_id, i.key_seq, i.object_key, false)
  ON CONFLICT (logical_key) DO UPDATE SET intent_id = EXCLUDED.intent_id, key_seq = EXCLUDED.key_seq,
    object_key = EXCLUDED.object_key, deleted = false, moved_at = clock_timestamp()
  WHERE p.key_seq < EXCLUDED.key_seq;
  RETURN 'activated';
END $$;

-- 5.12 item 1: install the session-wide fence under k EXCLUSIVE (waits for every in-progress per-key transaction).
-- Logical erase: the session's pointers become deleted in the same transaction.
CREATE FUNCTION sessions.t139tp_install_fence(p_session text) RETURNS void LANGUAGE plpgsql VOLATILE AS $$
BEGIN
  PERFORM pg_advisory_xact_lock(sessions.t139tp_k(p_session));
  INSERT INTO sessions.t139tp_fences (session) VALUES (p_session) ON CONFLICT DO NOTHING;
  UPDATE sessions.t139tp_pointer SET deleted = true, moved_at = clock_timestamp() WHERE session = p_session AND NOT deleted;
END $$;

-- 5.12 item 4: under k EXCLUSIVE, every non-terminal intent of a fenced session becomes 'fenced' (absorbing), with or
-- without bytes present. Returns the number moved.
CREATE FUNCTION sessions.t139tp_drain_intents(p_session text) RETURNS int LANGUAGE plpgsql VOLATILE AS $$
DECLARE n int;
BEGIN
  PERFORM pg_advisory_xact_lock(sessions.t139tp_k(p_session));
  IF NOT EXISTS (SELECT 1 FROM sessions.t139tp_fences WHERE session = p_session) THEN
    RAISE EXCEPTION USING ERRCODE = 'RH139', MESSAGE = 'not_fenced';
  END IF;
  UPDATE sessions.t139tp_intents SET state = 'fenced', reason = 'erasure_drain', resolved_at = clock_timestamp()
   WHERE session = p_session AND state IN ('in_flight', 'unresolved');
  GET DIAGNOSTICS n = ROW_COUNT;
  RETURN n;
END $$;

-- Drain status (5.14): the logical drain is complete when no intent is non-terminal; physical erasure additionally needs
-- every issued op resolved by a terminal receipt. Unresolved op ids are listed, never timed out.
CREATE FUNCTION sessions.t139tp_drain_status(p_session text) RETURNS jsonb LANGUAGE sql STABLE AS $$
  SELECT jsonb_build_object(
    'fenced', EXISTS (SELECT 1 FROM sessions.t139tp_fences WHERE session = p_session),
    'nonterminal', (SELECT count(*)::int FROM sessions.t139tp_intents WHERE session = p_session AND state IN ('in_flight', 'unresolved')),
    'unresolved_ops', coalesce((SELECT jsonb_agg(o.op_id::text ORDER BY o.issued_at, o.op_id) FROM sessions.t139tp_issued_ops o
                                  JOIN sessions.t139tp_intents i USING (intent_id)
                                 WHERE i.session = p_session AND o.outcome IS NULL), '[]'::jsonb),
    'physical_claim', CASE WHEN EXISTS (SELECT 1 FROM sessions.t139tp_issued_ops o JOIN sessions.t139tp_intents i USING (intent_id)
                                         WHERE i.session = p_session AND o.outcome IS NULL) THEN 'excluded' ELSE 'pending_conformance' END)
$$;
