-- Remove the shared-task-title producer reader. Refused unless this exact migration is the newest applied
-- upstream migration. Code only: hosted execution needs Khaliq's separate explicit approval.
BEGIN ISOLATION LEVEL READ COMMITTED;
SET LOCAL lock_timeout = '5s';
SELECT pg_advisory_xact_lock(961996,1);
DO $rollback_guard$
DECLARE
  v_sha text;
BEGIN
  IF to_regclass('sessions.__96bulls_migrations') IS NULL THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='work group task titles: migration ledger required';
  END IF;
  LOCK TABLE sessions.__96bulls_migrations IN SHARE ROW EXCLUSIVE MODE;
  IF EXISTS (
    SELECT 1 FROM sessions.__96bulls_migrations
     WHERE name LIKE 'upstream:%'
       AND name COLLATE "C" > 'upstream:20261206212000_work_group_task_titles.sql'
  ) THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='work group task titles: a later migration is applied; roll it back first';
  END IF;
  SELECT sha256 INTO v_sha
    FROM sessions.__96bulls_migrations
   WHERE name = 'upstream:20261206212000_work_group_task_titles.sql'
   FOR UPDATE;
  IF NOT FOUND OR v_sha <> 'b8a25f2ea1fa1bafa99e33d35cc8d917408fb3c0cc23567065d20d7fe9b52817' THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='work group task titles: own applied checksum required';
  END IF;
END
$rollback_guard$;

DROP FUNCTION sessions.work_groups_task_rows_v1(text,text,integer);

DELETE FROM sessions.__96bulls_migrations
 WHERE name = 'upstream:20261206212000_work_group_task_titles.sql'
   AND sha256 = 'b8a25f2ea1fa1bafa99e33d35cc8d917408fb3c0cc23567065d20d7fe9b52817';
COMMIT;
