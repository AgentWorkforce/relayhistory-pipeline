-- Remove only the bounded hosted-evidence enqueue boundary. Applying this
-- rollback to a real database requires separate owner approval.
BEGIN ISOLATION LEVEL READ COMMITTED;
SET LOCAL lock_timeout = '5s';
SELECT pg_advisory_xact_lock(961996,1);
DO $rollback_guard$
DECLARE
  v_sha text;
BEGIN
  IF to_regclass('sessions.__96bulls_migrations') IS NULL THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='work group evidence catch-up: migration ledger required';
  END IF;
  LOCK TABLE sessions.__96bulls_migrations IN SHARE ROW EXCLUSIVE MODE;
  IF EXISTS (
    SELECT 1 FROM sessions.__96bulls_migrations
     WHERE name LIKE 'upstream:%'
       AND name COLLATE "C" > 'upstream:20261208011000_work_group_evidence_catch_up.sql'
  ) THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='work group evidence catch-up: a later migration is applied; roll it back first';
  END IF;
  SELECT sha256 INTO v_sha
    FROM sessions.__96bulls_migrations
   WHERE name = 'upstream:20261208011000_work_group_evidence_catch_up.sql'
   FOR UPDATE;
  IF NOT FOUND OR v_sha <> '6383d40e76c25068d8dd14af26574da15373f37bb10a4d94ba76a737f4ec9000' THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='work group evidence catch-up: own applied checksum required';
  END IF;
END
$rollback_guard$;

DROP FUNCTION sessions.work_group_evidence_catch_up_v1(integer);
DROP TABLE sessions.work_group_evidence_catch_up_cursor;

DELETE FROM sessions.__96bulls_migrations
 WHERE name = 'upstream:20261208011000_work_group_evidence_catch_up.sql'
   AND sha256 = '6383d40e76c25068d8dd14af26574da15373f37bb10a4d94ba76a737f4ec9000';
COMMIT;
