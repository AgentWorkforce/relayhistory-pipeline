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
  IF NOT FOUND OR v_sha <> 'd38836560b2e917c2574aedbcdc2d94a329cd9ee519d640898d75dd3a8bdeefd' THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='work group evidence catch-up: own applied checksum required';
  END IF;
END
$rollback_guard$;

DROP FUNCTION sessions.work_group_evidence_catch_up_v1(integer);
DROP TABLE sessions.work_group_evidence_catch_up_cursor;

DELETE FROM sessions.__96bulls_migrations
 WHERE name = 'upstream:20261208011000_work_group_evidence_catch_up.sql'
   AND sha256 = 'd38836560b2e917c2574aedbcdc2d94a329cd9ee519d640898d75dd3a8bdeefd';
COMMIT;
