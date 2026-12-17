-- Generated brief fence reader rollback. Drops one read-only function; no data. Stop the session-brief worker or turn
-- its SESSION_ERASE_FENCE_ENFORCED off first: with it on and the function gone, /readyz is 503 and nothing is claimed.
BEGIN ISOLATION LEVEL READ COMMITTED;
SET LOCAL lock_timeout = '5s';
SELECT pg_advisory_xact_lock(961996,1);
DO $guard$ DECLARE v_sha text;BEGIN
 IF to_regclass('sessions.__96bulls_migrations') IS NULL THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='brief fence: migration ledger required';END IF;
 LOCK TABLE sessions.__96bulls_migrations IN SHARE ROW EXCLUSIVE MODE;
 IF EXISTS(SELECT 1 FROM sessions.__96bulls_migrations WHERE name LIKE 'upstream:%' AND name COLLATE "C">'upstream:20261217010000_session_brief_fence_reader.sql') THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='brief fence: later migration applied';END IF;
 SELECT sha256 INTO v_sha FROM sessions.__96bulls_migrations WHERE name='upstream:20261217010000_session_brief_fence_reader.sql' FOR UPDATE;
 IF v_sha IS DISTINCT FROM '47adde9b54eb070cf7b1d86946fac4b96321010eac5e1a729f518605db4d1fc9' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='brief fence: own applied checksum required';END IF;
END $guard$;
DROP FUNCTION sessions.session_brief_write_fenced_v1(text,text,text,text[]);
DELETE FROM sessions.__96bulls_migrations WHERE name='upstream:20261217010000_session_brief_fence_reader.sql';
COMMIT;
