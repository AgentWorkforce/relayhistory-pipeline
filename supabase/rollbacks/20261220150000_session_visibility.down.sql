-- Generated session visibility rollback. Drops one read-only function and no data.
-- Turn READ_API_SESSION_VISIBILITY_ENABLED off first.
BEGIN ISOLATION LEVEL READ COMMITTED;
SET LOCAL lock_timeout = '5s';
SELECT pg_advisory_xact_lock(961996,1);
DO $guard$ DECLARE v_sha text;BEGIN
 IF to_regclass('sessions.__96bulls_migrations') IS NULL THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='session visibility: migration ledger required';END IF;
 LOCK TABLE sessions.__96bulls_migrations IN SHARE ROW EXCLUSIVE MODE;
 IF EXISTS(SELECT 1 FROM sessions.__96bulls_migrations WHERE name LIKE 'upstream:%' AND name COLLATE "C">'upstream:20261220150000_session_visibility.sql') THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='session visibility: later migration applied';END IF;
 SELECT sha256 INTO v_sha FROM sessions.__96bulls_migrations WHERE name='upstream:20261220150000_session_visibility.sql' FOR UPDATE;
 IF v_sha IS DISTINCT FROM '50957bc7e2d2533ca09ba12b988058e9d7f1a98433d11cec4b7c6f47f906a2c4' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='session visibility: own applied checksum required';END IF;
END $guard$;
DROP FUNCTION sessions.session_visibility_v1(text,text,text,jsonb);
DELETE FROM sessions.__96bulls_migrations WHERE name='upstream:20261220150000_session_visibility.sql';
COMMIT;
