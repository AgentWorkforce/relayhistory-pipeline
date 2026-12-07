-- Stop the triggered binaries before rolling back. Pending workspace wakes are disposable.
-- Read the ledger in a fresh snapshot after acquiring the migrator lock.
BEGIN ISOLATION LEVEL READ COMMITTED;
SET LOCAL lock_timeout = '5s';
SELECT pg_advisory_xact_lock(961996,1);
DO $rollback_guard$
BEGIN
  IF to_regclass('sessions.__96bulls_migrations') IS NULL THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='advisor dirty workspaces: migration ledger required';
  END IF;
  LOCK TABLE sessions.__96bulls_migrations IN SHARE ROW EXCLUSIVE MODE;
  IF EXISTS (SELECT 1 FROM sessions.__96bulls_migrations
             WHERE name LIKE 'upstream:%' AND name COLLATE "C" > 'upstream:20261206194818_coordination_advisor_dirty_workspaces.sql') THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='advisor dirty workspaces: a later migration is applied';
  END IF;
  IF NOT EXISTS (SELECT 1 FROM sessions.__96bulls_migrations
                 WHERE name = 'upstream:20261206194818_coordination_advisor_dirty_workspaces.sql'
                   AND sha256 = 'dfb7dd835be099f435e377f1c1f67736d5606c6c6a52f03c15bdbed50f65a4ff') THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='advisor dirty workspaces: own applied checksum required';
  END IF;
END
$rollback_guard$;

DROP FUNCTION sessions.coordination_advisor_dirty_backstop_v1(text[],text,text,integer);
DROP FUNCTION sessions.coordination_advisor_dirty_finish_v1(text,text,uuid,uuid,boolean);
DROP FUNCTION sessions.coordination_advisor_dirty_claim_v1(text[],integer);
DROP FUNCTION sessions.coordination_advisor_dirty_mark_v1(text,text);
DROP TABLE sessions.coordination_advisor_dirty_workspaces;
DELETE FROM sessions.__96bulls_migrations WHERE name = 'upstream:20261206194818_coordination_advisor_dirty_workspaces.sql';
COMMIT;
