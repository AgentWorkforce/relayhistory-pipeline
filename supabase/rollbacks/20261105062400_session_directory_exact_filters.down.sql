-- Disable READ_API_SESSION_LIST_FILTERS before rollback. Existing readers/functions are untouched.
-- Migration ledger guard, removal and ledger update are one migrator-locked transaction.
BEGIN;
SET LOCAL lock_timeout='5s';
SELECT pg_advisory_xact_lock(961996,1);
DO $guard$ DECLARE v_sha text; BEGIN
 IF to_regclass('sessions.__96bulls_migrations') IS NULL THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='exact list filters: migration ledger required'; END IF;
 LOCK TABLE sessions.__96bulls_migrations IN SHARE ROW EXCLUSIVE MODE;
 IF EXISTS(SELECT 1 FROM sessions.__96bulls_migrations WHERE name LIKE 'upstream:%' AND name COLLATE "C">'upstream:20261105062400_session_directory_exact_filters.sql') THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='exact list filters: later migration applied'; END IF;
 SELECT sha256 INTO v_sha FROM sessions.__96bulls_migrations WHERE name='upstream:20261105062400_session_directory_exact_filters.sql' FOR UPDATE;
 IF NOT FOUND OR v_sha<>'509be6268800b2f9a0e0cdf2270950a0244241bdcf8fad18f27eba1a658719f6' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='exact list filters: own applied checksum required'; END IF;
END $guard$;
DROP FUNCTION sessions.query_session_directory_exact_for(text,text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],boolean,text[],text[],text,text[],text,timestamptz,timestamptz,timestamptz,timestamptz,timestamptz,text,text,integer,boolean,text,timestamptz,timestamptz);
DELETE FROM sessions.__96bulls_migrations WHERE name='upstream:20261105062400_session_directory_exact_filters.sql';
COMMIT;
