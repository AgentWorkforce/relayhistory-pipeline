BEGIN ISOLATION LEVEL READ COMMITTED;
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
  IF NOT FOUND OR v_sha <> 'c7f1d60697e20d0dc3d28203c66ce5323a561c1ae4a2e0c9cb8fc665545840b2' THEN
    RAISE EXCEPTION USING ERRCODE='55000',
      MESSAGE='work group evidence bootstrap activation: own applied checksum required';
  END IF;
END
$guard$;

DROP FUNCTION sessions.work_group_evidence_catch_up_run_v1(integer);
DROP TABLE sessions.work_group_evidence_catch_up_health;

DELETE FROM sessions.__96bulls_migrations
 WHERE name='upstream:20261208012000_work_group_evidence_bootstrap_activation.sql'
   AND sha256='c7f1d60697e20d0dc3d28203c66ce5323a561c1ae4a2e0c9cb8fc665545840b2';
COMMIT;
