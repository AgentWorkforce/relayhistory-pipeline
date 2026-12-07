-- Remove the frozen work-group storage and restore the exact pre-work_groups
-- controls surface. Refused unless this exact migration is the newest applied
-- upstream migration. Code only: hosted execution needs Khaliq's separate
-- explicit approval.
BEGIN ISOLATION LEVEL READ COMMITTED;
SET LOCAL lock_timeout = '5s';
SELECT pg_advisory_xact_lock(961996,1);
DO $rollback_guard$
DECLARE
  v_sha text;
BEGIN
  IF to_regclass('sessions.__96bulls_migrations') IS NULL THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='work groups: migration ledger required';
  END IF;
  LOCK TABLE sessions.__96bulls_migrations IN SHARE ROW EXCLUSIVE MODE;
  IF EXISTS (
    SELECT 1 FROM sessions.__96bulls_migrations
     WHERE name LIKE 'upstream:%'
       AND name COLLATE "C" > 'upstream:20261206210000_work_groups.sql'
  ) THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='work groups: a later migration is applied; roll it back first';
  END IF;
  SELECT sha256 INTO v_sha
    FROM sessions.__96bulls_migrations
   WHERE name = 'upstream:20261206210000_work_groups.sql'
   FOR UPDATE;
  IF NOT FOUND OR v_sha <> '4329f03a201ffec251c916e4c4d56d0c91ea00f122d570800752a138995a0977' THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='work groups: own applied checksum required';
  END IF;
END
$rollback_guard$;

DROP TRIGGER IF EXISTS work_groups_erase_session ON sessions.session_directory;
DROP TRIGGER IF EXISTS work_groups_erase_user ON sessions.session_directory_users;
DROP FUNCTION IF EXISTS sessions.work_groups_erase_directory_v1();
DROP FUNCTION IF EXISTS sessions.work_groups_page_v1(text,text,text,text,text,integer);
DROP FUNCTION IF EXISTS sessions.work_groups_publish_v1(text,text,jsonb);
DROP FUNCTION IF EXISTS sessions.work_groups_spawn_rows_v1(text,text,integer);
DROP FUNCTION IF EXISTS sessions.work_groups_workspaces_v1(text[],text,text,integer);

DROP TABLE IF EXISTS sessions.work_group_evidence;
DROP TABLE IF EXISTS sessions.work_group_prs;
DROP TABLE IF EXISTS sessions.work_group_edges;
DROP TABLE IF EXISTS sessions.work_group_members;
DROP TABLE IF EXISTS sessions.work_groups;
DROP TABLE IF EXISTS sessions.work_group_snapshots;

ALTER TABLE sessions.session_directory_relationships
  DROP CONSTRAINT IF EXISTS session_directory_relationships_evidence_pair_check,
  DROP CONSTRAINT IF EXISTS session_directory_relationships_evidence_event_id_check,
  DROP CONSTRAINT IF EXISTS session_directory_relationships_evidence_kind_check,
  DROP CONSTRAINT IF EXISTS session_directory_relationships_relationship_kind_check,
  DROP COLUMN IF EXISTS evidence_observed_at,
  DROP COLUMN IF EXISTS evidence_event_id,
  DROP COLUMN IF EXISTS evidence_kind,
  DROP COLUMN IF EXISTS relationship_kind;

DELETE FROM sessions.session_intel_controls WHERE feature = 'work_groups';
ALTER TABLE sessions.session_intel_controls
  DROP CONSTRAINT session_intel_controls_feature_check,
  ADD CONSTRAINT session_intel_controls_feature_check
    CHECK (feature IN ('advisor', 'conflicts', 'dm', 'claims', 'regen'));

CREATE OR REPLACE FUNCTION sessions.session_intel_controls_v1(p_org_id text, p_workspace_id text)
RETURNS TABLE (feature text, enabled boolean)
LANGUAGE plpgsql STABLE SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp AS $controls$
BEGIN
  IF p_org_id IS NULL OR char_length(p_org_id) NOT BETWEEN 1 AND 512
     OR p_workspace_id IS NULL OR char_length(p_workspace_id) NOT BETWEEN 1 AND 512 THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'session intelligence controls: invalid tenant';
  END IF;
  RETURN QUERY
    SELECT f.name, coalesce(g.enabled, false) AND coalesce(w.enabled, false)
    FROM (VALUES ('advisor'), ('conflicts'), ('dm'), ('claims'), ('regen')) AS f(name)
    LEFT JOIN sessions.session_intel_controls AS g
      ON g.scope = 'global' AND g.feature = f.name AND g.org_id IS NULL AND g.workspace_id IS NULL
    LEFT JOIN sessions.session_intel_controls AS w
      ON w.scope = 'workspace' AND w.feature = f.name AND w.org_id = p_org_id AND w.workspace_id = p_workspace_id
    ORDER BY f.name;
END
$controls$;

DELETE FROM sessions.__96bulls_migrations
 WHERE name = 'upstream:20261206210000_work_groups.sql'
   AND sha256 = '4329f03a201ffec251c916e4c4d56d0c91ea00f122d570800752a138995a0977';
COMMIT;
