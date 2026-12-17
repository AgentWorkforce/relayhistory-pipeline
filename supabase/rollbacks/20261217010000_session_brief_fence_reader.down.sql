-- Generated brief fence reader rollback. Drops one read-only function; no data.
-- FIRST stop every session-brief worker on this database (replicas 0) and wait until none is left running or draining.
-- Keep the operator erase on. NEVER turn SESSION_ERASE_FENCE_ENFORCED off on a worker instead: it would write briefs
-- for erased sessions. Keep the workers stopped until this function is back and a fenced worker passes /readyz.
-- This refuses while a brief claim is still held. It cannot see an idle worker: check that none runs.
BEGIN ISOLATION LEVEL READ COMMITTED;
SET LOCAL lock_timeout = '5s';
SELECT pg_advisory_xact_lock(961996,1);
DO $guard$ DECLARE v_sha text;BEGIN
 IF to_regclass('sessions.__96bulls_migrations') IS NULL THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='brief fence: migration ledger required';END IF;
 LOCK TABLE sessions.__96bulls_migrations IN SHARE ROW EXCLUSIVE MODE;
 IF EXISTS(SELECT 1 FROM sessions.__96bulls_migrations WHERE name LIKE 'upstream:%' AND name COLLATE "C">'upstream:20261217010000_session_brief_fence_reader.sql') THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='brief fence: later migration applied';END IF;
 SELECT sha256 INTO v_sha FROM sessions.__96bulls_migrations WHERE name='upstream:20261217010000_session_brief_fence_reader.sql' FOR UPDATE;
 IF v_sha IS DISTINCT FROM '47adde9b54eb070cf7b1d86946fac4b96321010eac5e1a729f518605db4d1fc9' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='brief fence: own applied checksum required';END IF;
 IF to_regclass('sessions.session_brief_wakeups') IS NOT NULL THEN
  LOCK TABLE sessions.session_brief_wakeups IN SHARE ROW EXCLUSIVE MODE;
  IF EXISTS(SELECT 1 FROM sessions.session_brief_wakeups WHERE lease_expires_at>=clock_timestamp()) THEN RAISE EXCEPTION USING ERRCODE='55006',MESSAGE='brief fence: a brief claim is still held; stop every session-brief worker and wait for its claims to finish or expire';END IF;
 END IF;
END $guard$;
DROP FUNCTION sessions.session_brief_write_fenced_v1(text,text,text,text[]);
DELETE FROM sessions.__96bulls_migrations WHERE name='upstream:20261217010000_session_brief_fence_reader.sql';
COMMIT;
