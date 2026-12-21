-- Generated org ledger state rollback. Drops one read-only function; no data. Turn
-- INGEST_HTTP_ADMISSION_UNKNOWN_ORGS off first: with it on and the function gone, HTTP admission answers 503.
BEGIN ISOLATION LEVEL READ COMMITTED;
SET LOCAL lock_timeout = '5s';
SELECT pg_advisory_xact_lock(961996,1);
DO $guard$ DECLARE v_sha text;BEGIN
 IF to_regclass('sessions.__96bulls_migrations') IS NULL THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='org ledger state: migration ledger required';END IF;
 LOCK TABLE sessions.__96bulls_migrations IN SHARE ROW EXCLUSIVE MODE;
 IF EXISTS(SELECT 1 FROM sessions.__96bulls_migrations WHERE name LIKE 'upstream:%' AND name COLLATE "C">'upstream:20261221010000_ingest_org_ledger_state.sql') THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='org ledger state: later migration applied';END IF;
 SELECT sha256 INTO v_sha FROM sessions.__96bulls_migrations WHERE name='upstream:20261221010000_ingest_org_ledger_state.sql' FOR UPDATE;
 IF v_sha IS DISTINCT FROM 'dd6736f41ff3a7f81618291dc3dd73e9be7f745cdd591d5b7eaed41b67cd39ce' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='org ledger state: own applied checksum required';END IF;
END $guard$;
DROP FUNCTION sessions.ingest_org_has_ledger_state(jsonb);
DELETE FROM sessions.__96bulls_migrations WHERE name='upstream:20261221010000_ingest_org_ledger_state.sql';
COMMIT;
