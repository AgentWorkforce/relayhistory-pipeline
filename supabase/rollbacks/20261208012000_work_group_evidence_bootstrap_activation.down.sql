BEGIN ISOLATION LEVEL READ COMMITTED;
SET LOCAL lock_timeout = '5s';
SELECT pg_advisory_xact_lock(961996,1);
LOCK TABLE sessions.__96bulls_migrations IN SHARE ROW EXCLUSIVE MODE;

DO $guard$
DECLARE v_sha text;
BEGIN
  IF EXISTS (
    SELECT 1 FROM sessions.__96bulls_migrations
     WHERE name COLLATE "C" > 'upstream:20261208012000_work_group_evidence_bootstrap_activation.sql'
  ) THEN
    RAISE EXCEPTION USING ERRCODE='55000',
      MESSAGE='work group evidence bootstrap activation: a later migration is applied';
  END IF;
  SELECT sha256 INTO v_sha
    FROM sessions.__96bulls_migrations
   WHERE name='upstream:20261208012000_work_group_evidence_bootstrap_activation.sql'
   FOR UPDATE;
  IF NOT FOUND OR v_sha <> 'fb39253bfa757a260c7c6873b560725156a43b40b7f5c7f7246c704f14746695' THEN
    RAISE EXCEPTION USING ERRCODE='55000',
      MESSAGE='work group evidence bootstrap activation: own applied checksum required';
  END IF;
END
$guard$;

DROP FUNCTION sessions.work_group_evidence_catch_up_run_v1(integer);
DROP TABLE sessions.work_group_evidence_catch_up_health;

DELETE FROM sessions.__96bulls_migrations
 WHERE name='upstream:20261208012000_work_group_evidence_bootstrap_activation.sql'
   AND sha256='fb39253bfa757a260c7c6873b560725156a43b40b7f5c7f7246c704f14746695';
COMMIT;
