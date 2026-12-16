-- Generated share check rollback. Drops one read-only function; no data. Turn
-- READ_API_SESSION_SHARE_CHECK_ENABLED and READ_API_SESSION_SHARE_TRANSCRIPT_ENABLED off first: with either on and the
-- function gone its route answers 503.
BEGIN ISOLATION LEVEL READ COMMITTED;
SET LOCAL lock_timeout = '5s';
SELECT pg_advisory_xact_lock(961996,1);
DO $guard$ DECLARE v_sha text;BEGIN
 IF to_regclass('sessions.__96bulls_migrations') IS NULL THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='share check: migration ledger required';END IF;
 LOCK TABLE sessions.__96bulls_migrations IN SHARE ROW EXCLUSIVE MODE;
 IF EXISTS(SELECT 1 FROM sessions.__96bulls_migrations WHERE name LIKE 'upstream:%' AND name COLLATE "C">'upstream:20261216060000_session_share_check.sql') THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='share check: later migration applied';END IF;
 SELECT sha256 INTO v_sha FROM sessions.__96bulls_migrations WHERE name='upstream:20261216060000_session_share_check.sql' FOR UPDATE;
 IF v_sha IS DISTINCT FROM 'e715dda026415603c1954245ca3bd22b22a50c63cfd52954c2db40b530fcb0ba' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='share check: own applied checksum required';END IF;
END $guard$;
DROP FUNCTION sessions.session_share_check_for(text,text,text,timestamp with time zone);
DELETE FROM sessions.__96bulls_migrations WHERE name='upstream:20261216060000_session_share_check.sql';
COMMIT;
