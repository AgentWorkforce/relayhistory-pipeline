-- Preserve the local Relay registration identity separately from a harness's
-- native agent name. A registration is accepted only as a complete pair: the
-- human-readable registered name plus Relay's opaque immutable registration
-- id. Both alphabets structurally exclude `@`, so an Agent Relay address (and
-- its machine hostname) cannot be stored in these fields.
--
-- The existing catalog projector is renamed in place and wrapped instead of
-- copied. This keeps every current session/relationship/marker/commit path and
-- every live or replay caller on the exact function body installed by 0058.

ALTER TABLE sessions.session_catalog_agents
  ADD COLUMN registration_name text,
  ADD COLUMN registration_id text;

ALTER TABLE sessions.session_catalog_agents
  ADD CONSTRAINT session_catalog_agents_registration_pair_check CHECK (
    (registration_name IS NULL AND registration_id IS NULL)
    OR (
      char_length(registration_name) BETWEEN 2 AND 48
      AND registration_name ~ '^[a-z0-9][a-z0-9-]*[a-z0-9]$'
      AND registration_name NOT LIKE '%--%'
      AND registration_id ~ '^[A-Za-z0-9_-]{1,128}$'
    )
  ) NOT VALID;
ALTER TABLE sessions.session_catalog_agents
  VALIDATE CONSTRAINT session_catalog_agents_registration_pair_check;

COMMENT ON COLUMN sessions.session_catalog_agents.registration_name IS
  'Relay registration name; never an Agent Relay address.';
COMMENT ON COLUMN sessions.session_catalog_agents.registration_id IS
  'Opaque immutable Relay registration id; never an Agent Relay address.';

ALTER FUNCTION sessions.project_delivery_catalog_row(sessions.delivery_records)
  RENAME TO project_delivery_catalog_row_without_registration;

CREATE FUNCTION sessions.project_delivery_catalog_row(winner sessions.delivery_records)
RETURNS void LANGUAGE plpgsql
SET search_path = pg_catalog, sessions, pg_temp AS $catalog_row$
DECLARE
  k jsonb;
  target_session text;
  agent text;
  registration_name_value text;
  registration_id_value text;
BEGIN
  PERFORM sessions.project_delivery_catalog_row_without_registration(winner);

  IF winner.kind IS DISTINCT FROM 'session' THEN
    RETURN;
  END IF;
  k := sessions.delivery_catalog_key(
    winner.kind, winner.source, winner.session_id, winner.operation, winner.payload);
  IF k IS NULL THEN
    RETURN;
  END IF;
  target_session := k->>2;
  agent := sessions.delivery_catalog_text(winner.payload->'agent_name');
  registration_name_value := sessions.delivery_catalog_text(winner.payload->'registration_name');
  registration_id_value := sessions.delivery_catalog_text(winner.payload->'registration_id');

  IF char_length(registration_name_value) BETWEEN 2 AND 48
     AND registration_name_value ~ '^[a-z0-9][a-z0-9-]*[a-z0-9]$'
     AND registration_name_value NOT LIKE '%--%'
     AND registration_id_value ~ '^[A-Za-z0-9_-]{1,128}$' THEN
    INSERT INTO sessions.session_catalog_agents AS a
      (org_id, workspace_id, source, session_id, agent_name, record_id,
       registration_name, registration_id)
    VALUES (
      winner.org_id, winner.workspace_id, winner.source, target_session,
      COALESCE(agent, registration_name_value), winner.record_id,
      registration_name_value, registration_id_value)
    ON CONFLICT (org_id, workspace_id, source, session_id) DO UPDATE SET
      agent_name = excluded.agent_name,
      record_id = excluded.record_id,
      registration_name = excluded.registration_name,
      registration_id = excluded.registration_id,
      updated_at = now()
    WHERE (a.agent_name, a.record_id, a.registration_name, a.registration_id)
      IS DISTINCT FROM
      (excluded.agent_name, excluded.record_id, excluded.registration_name, excluded.registration_id);
  ELSE
    UPDATE sessions.session_catalog_agents AS a
       SET registration_name = NULL, registration_id = NULL, updated_at = now()
     WHERE a.org_id = winner.org_id AND a.workspace_id = winner.workspace_id
       AND a.source = winner.source AND a.session_id = target_session
       AND (a.registration_name IS NOT NULL OR a.registration_id IS NOT NULL);
  END IF;
END;
$catalog_row$;
