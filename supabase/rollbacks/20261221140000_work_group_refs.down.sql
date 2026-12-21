-- Generated work-group references rollback. Drops the reference reader, the guard and the column; the column holds
-- only identifiers and event locators, rebuilt by the next flagged directory pass. Turn
-- WORK_GROUPS_REF_TIERS_ENABLED off first: with it on and the reader gone, each producer tick fails its workspaces.
-- Turn WORK_GROUP_REFS_ENABLED off too: a flagged writer probes for the column before it writes, so a pass that
-- probed just before this commits fails once and is retried, and later passes skip the column.
BEGIN ISOLATION LEVEL READ COMMITTED;
SET LOCAL lock_timeout = '5s';
SELECT pg_advisory_xact_lock(961996,1);
DO $guard$ DECLARE v_sha text;BEGIN
 IF to_regclass('sessions.__96bulls_migrations') IS NULL THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='work group refs: migration ledger required';END IF;
 LOCK TABLE sessions.__96bulls_migrations IN SHARE ROW EXCLUSIVE MODE;
 IF EXISTS(SELECT 1 FROM sessions.__96bulls_migrations WHERE name LIKE 'upstream:%' AND name COLLATE "C">'upstream:20261221140000_work_group_refs.sql') THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='work group refs: later migration applied';END IF;
 SELECT sha256 INTO v_sha FROM sessions.__96bulls_migrations WHERE name='upstream:20261221140000_work_group_refs.sql' FOR UPDATE;
 IF v_sha IS DISTINCT FROM 'fccfe7c31674b9a62912f63e9395fe5a6caa04d030d32a141ed7916bb164f77d' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='work group refs: own applied checksum required';END IF;
END $guard$;
DROP FUNCTION sessions.work_groups_ref_rows_v1(text,text,integer);
DROP TRIGGER session_directory_work_group_refs_guard ON sessions.session_directory;
DROP FUNCTION sessions.session_directory_work_group_refs_guard();
ALTER TABLE sessions.session_directory DROP CONSTRAINT session_directory_work_group_refs_bounds;
ALTER TABLE sessions.session_directory DROP COLUMN work_group_refs;
DELETE FROM sessions.__96bulls_migrations WHERE name='upstream:20261221140000_work_group_refs.sql';
COMMIT;
