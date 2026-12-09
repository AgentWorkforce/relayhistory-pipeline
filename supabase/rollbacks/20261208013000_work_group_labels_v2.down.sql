-- Remove work-group labels and the v2 publish/read boundary, restoring the exact 20261206210000 controls surface.
-- Refused unless this exact migration is the newest applied upstream step and no label spend is in flight or
-- unknown (drain the labeller first: turn WORK_GROUPS_LABELLER_ENABLED off and settle every reservation).
-- v1 work-group storage, publisher and reader are untouched. Applying this rollback to a real database requires
-- Khaliq's separate explicit approval.
BEGIN ISOLATION LEVEL READ COMMITTED;
SET LOCAL lock_timeout = '5s';
SELECT pg_advisory_xact_lock(961996,1);
DO $rollback_guard$
DECLARE
  v_sha text;
BEGIN
  IF to_regclass('sessions.__96bulls_migrations') IS NULL THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='work group labels v2: migration ledger required';
  END IF;
  LOCK TABLE sessions.__96bulls_migrations IN SHARE ROW EXCLUSIVE MODE;
  IF EXISTS (
    SELECT 1 FROM sessions.__96bulls_migrations
     WHERE name LIKE 'upstream:%'
       AND name COLLATE "C" > 'upstream:20261208013000_work_group_labels_v2.sql'
  ) THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='work group labels v2: a later migration is applied; roll it back first';
  END IF;
  SELECT sha256 INTO v_sha
    FROM sessions.__96bulls_migrations
   WHERE name = 'upstream:20261208013000_work_group_labels_v2.sql'
   FOR UPDATE;
  IF NOT FOUND OR v_sha <> '55e7ba388f53448229e96fa540eea005ef3e1ef890fe39c65738ad5daeaa8759' THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='work group labels v2: own applied checksum required';
  END IF;
  -- Serialize with the reservation writer: no request may reserve between this check and the DROP.
  LOCK TABLE sessions.work_group_label_reservations IN ACCESS EXCLUSIVE MODE;
  IF EXISTS (SELECT 1 FROM sessions.work_group_label_reservations WHERE status IN ('reserved', 'unknown')) THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='work group labels v2: label spend is in flight or unknown; drain it first';
  END IF;
END
$rollback_guard$;

DROP TRIGGER work_group_labels_erase_session ON sessions.session_directory;
DROP TRIGGER work_group_labels_erase_user ON sessions.session_directory_users;
DROP FUNCTION sessions.work_group_labels_erase_directory_v1();
DROP FUNCTION sessions.work_group_labels_erase_session_v1(text,text,text,text);
DROP FUNCTION sessions.work_groups_page_v2(text,text,text,text,text,integer);
DROP FUNCTION sessions.work_groups_publish_v2(text,text,jsonb,jsonb);
DROP FUNCTION sessions.work_groups_publish_semantic_v1(text,text,jsonb,jsonb);
DROP FUNCTION sessions.work_group_labels_write_v1(text,text,jsonb);
DROP FUNCTION sessions.work_group_label_settle_v1(text,text,text,text,jsonb,text);
DROP FUNCTION sessions.work_group_label_reconcile_v1(text,text,integer);
DROP FUNCTION sessions.work_group_label_unknowns_v1(text,text,integer);
DROP FUNCTION sessions.work_group_label_reserve_v1(text,text,jsonb);
DROP FUNCTION sessions.work_group_label_fence_v1(text,text,text,jsonb);
DROP FUNCTION sessions.work_group_label_inputs_v1(text,text,integer);
DROP FUNCTION sessions.work_group_label_control_generation_v1(text,text);

DROP TABLE sessions.work_group_snapshot_semantic_members;
DROP TABLE sessions.work_group_snapshot_semantic_groups;
DROP TABLE sessions.work_group_snapshot_labels;
DROP TABLE sessions.work_group_label_reservations;
DROP TABLE sessions.work_group_labels;
DROP TABLE sessions.work_group_label_generations;

DELETE FROM sessions.session_intel_controls WHERE feature = 'work_group_labels';
ALTER TABLE sessions.session_intel_controls
  DROP CONSTRAINT session_intel_controls_feature_check,
  ADD CONSTRAINT session_intel_controls_feature_check
    CHECK (feature IN ('advisor', 'conflicts', 'dm', 'claims', 'regen', 'work_groups'));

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
    FROM (VALUES ('advisor'), ('conflicts'), ('dm'), ('claims'), ('regen'), ('work_groups')) AS f(name)
    LEFT JOIN sessions.session_intel_controls AS g
      ON g.scope = 'global' AND g.feature = f.name AND g.org_id IS NULL AND g.workspace_id IS NULL
    LEFT JOIN sessions.session_intel_controls AS w
      ON w.scope = 'workspace' AND w.feature = f.name
     AND w.org_id = p_org_id AND w.workspace_id = p_workspace_id
    ORDER BY f.name;
END
$controls$;

DELETE FROM sessions.__96bulls_migrations
 WHERE name = 'upstream:20261208013000_work_group_labels_v2.sql'
   AND sha256 = '55e7ba388f53448229e96fa540eea005ef3e1ef890fe39c65738ad5daeaa8759';
COMMIT;
