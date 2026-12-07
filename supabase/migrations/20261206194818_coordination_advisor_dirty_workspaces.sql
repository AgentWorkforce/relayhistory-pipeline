-- Durable, coalesced workspace wakes for the coordination advisor. No session data,
-- control changes, or backfill. The writer and advisor opt in independently at runtime.
CREATE TABLE sessions.coordination_advisor_dirty_workspaces (
  org_id text NOT NULL CHECK (char_length(org_id) BETWEEN 1 AND 512),
  workspace_id text NOT NULL CHECK (char_length(workspace_id) BETWEEN 1 AND 512),
  queued_at timestamptz NOT NULL DEFAULT statement_timestamp(),
  dirtied_at timestamptz NOT NULL DEFAULT statement_timestamp(),
  version uuid NOT NULL DEFAULT gen_random_uuid(),
  available_at timestamptz NOT NULL DEFAULT '-infinity',
  lease_id uuid,
  PRIMARY KEY (org_id, workspace_id)
);
CREATE INDEX coordination_advisor_dirty_order_idx
  ON sessions.coordination_advisor_dirty_workspaces (queued_at, org_id, workspace_id);
CREATE INDEX coordination_advisor_dirty_workspace_order_idx
  ON sessions.coordination_advisor_dirty_workspaces (workspace_id, queued_at, org_id);
CREATE INDEX coordination_advisor_dirty_expiry_idx
  ON sessions.coordination_advisor_dirty_workspaces (dirtied_at, org_id, workspace_id);
ALTER TABLE sessions.coordination_advisor_dirty_workspaces ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON TABLE sessions.coordination_advisor_dirty_workspaces
  FROM PUBLIC, anon, authenticated, service_role, search_consumer_runtime, bulls96_read_api;

CREATE FUNCTION sessions.coordination_advisor_dirty_mark_v1(p_org_id text, p_workspace_id text)
RETURNS void
LANGUAGE sql VOLATILE SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp
SET lock_timeout = '250ms'
AS $mark$
  INSERT INTO sessions.coordination_advisor_dirty_workspaces (org_id, workspace_id)
  SELECT p_org_id, p_workspace_id
  FROM sessions.session_intel_controls_v1(p_org_id, p_workspace_id) AS c
  WHERE c.feature = 'advisor' AND c.enabled
  ON CONFLICT (org_id, workspace_id) DO UPDATE
    SET dirtied_at = clock_timestamp(), version = gen_random_uuid();
$mark$;

-- Lease the oldest available work without keeping a transaction open during facts reads or delivery.
-- Every worker uses the same wake expiry, one day after the last publication. An allowlist
-- controls claims only. Expiry and claims take disjoint sets of rows and skip live leases.
-- Literal selection caps keep generic plan estimates small before applying the caller's limit.
CREATE FUNCTION sessions.coordination_advisor_dirty_claim_v1(p_workspaces text[], p_limit integer)
RETURNS TABLE (org_id text, workspace_id text, version uuid, lease_id uuid)
LANGUAGE sql VOLATILE SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp
AS $claim$
  WITH bounds AS NOT MATERIALIZED (
    SELECT statement_timestamp() - interval '1 day' AS cutoff, least(greatest(p_limit, 0), 10) AS batch_size
  ), expired AS (
    SELECT q.org_id, q.workspace_id
    FROM sessions.coordination_advisor_dirty_workspaces AS q
    WHERE p_limit > 0
      AND q.dirtied_at < (SELECT cutoff FROM bounds)
      AND q.available_at <= statement_timestamp()
    ORDER BY q.dirtied_at, q.org_id, q.workspace_id
    LIMIT 10
    FOR UPDATE SKIP LOCKED
  ), pruned AS (
    DELETE FROM sessions.coordination_advisor_dirty_workspaces AS q
    USING (SELECT e.org_id, e.workspace_id FROM expired AS e LIMIT (SELECT batch_size FROM bounds)) AS e
    WHERE (q.org_id, q.workspace_id) = (e.org_id, e.workspace_id)
  ), global_picks AS (
    SELECT q.org_id, q.workspace_id, q.queued_at
    FROM sessions.coordination_advisor_dirty_workspaces AS q
    WHERE p_workspaces IS NULL
      AND p_limit > 0
      AND q.available_at <= statement_timestamp()
      AND q.dirtied_at >= (SELECT cutoff FROM bounds)
    ORDER BY q.queued_at, q.org_id, q.workspace_id
    LIMIT 10
    FOR UPDATE SKIP LOCKED
  ), scoped_picks AS (
    -- The earliest global batch can only contain the earliest batch from each allowed
    -- workspace. Seek into each workspace's index range before merging those candidates.
    SELECT candidate.org_id, candidate.workspace_id, candidate.queued_at
    FROM (SELECT DISTINCT unnest(p_workspaces) AS workspace_id) AS allowed
    CROSS JOIN LATERAL (
      SELECT q.org_id, q.workspace_id, q.queued_at
      FROM sessions.coordination_advisor_dirty_workspaces AS q
      WHERE q.workspace_id = allowed.workspace_id
        AND p_limit > 0
        AND q.available_at <= statement_timestamp()
        AND q.dirtied_at >= (SELECT cutoff FROM bounds)
      ORDER BY q.queued_at, q.org_id
      LIMIT 10
      FOR UPDATE SKIP LOCKED
    ) AS candidate
    ORDER BY candidate.queued_at, candidate.org_id, candidate.workspace_id
    LIMIT 10
  ), picked AS (
    SELECT p.org_id, p.workspace_id
    FROM (
      SELECT g.org_id, g.workspace_id, g.queued_at FROM global_picks AS g
      UNION ALL
      SELECT s.org_id, s.workspace_id, s.queued_at FROM scoped_picks AS s
    ) AS p
    ORDER BY p.queued_at, p.org_id, p.workspace_id
    LIMIT (SELECT batch_size FROM bounds)
  ), claimed AS (
    UPDATE sessions.coordination_advisor_dirty_workspaces AS q
    SET lease_id = gen_random_uuid(), available_at = statement_timestamp() + interval '15 minutes'
    FROM picked AS p
    WHERE (q.org_id, q.workspace_id) = (p.org_id, p.workspace_id)
    RETURNING q.org_id, q.workspace_id, q.version, q.lease_id, q.queued_at
  )
  SELECT c.org_id, c.workspace_id, c.version, c.lease_id
  FROM claimed AS c
  ORDER BY c.queued_at, c.org_id, c.workspace_id;
$claim$;

-- A stale lease cannot settle a later claim. A new mark has a fresh version even after a delete/reinsert.
CREATE FUNCTION sessions.coordination_advisor_dirty_finish_v1(
  p_org_id text, p_workspace_id text, p_version uuid, p_lease_id uuid, p_succeeded boolean
)
RETURNS void
LANGUAGE plpgsql VOLATILE SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp
SET lock_timeout = '1s'
AS $finish$
BEGIN
  IF p_succeeded IS TRUE THEN
    DELETE FROM sessions.coordination_advisor_dirty_workspaces AS q
    WHERE (q.org_id, q.workspace_id) = (p_org_id, p_workspace_id)
      AND q.lease_id = p_lease_id AND q.version = p_version;
    IF FOUND THEN RETURN; END IF;
  END IF;

  UPDATE sessions.coordination_advisor_dirty_workspaces AS q
  SET lease_id = NULL,
      available_at = CASE WHEN p_succeeded IS TRUE THEN '-infinity'::timestamptz
                          ELSE statement_timestamp() + interval '2 minutes' END,
      queued_at = CASE WHEN p_succeeded IS TRUE THEN q.dirtied_at ELSE statement_timestamp() END
  WHERE (q.org_id, q.workspace_id) = (p_org_id, p_workspace_id)
    AND q.lease_id = p_lease_id;
END
$finish$;

-- The M3-1 control rows are the workspace inventory. The scan checks controls again before reading facts.
-- Return each visited key, including already-dirty ones, so the caller always advances the cursor.
CREATE FUNCTION sessions.coordination_advisor_dirty_backstop_v1(
  p_workspaces text[], p_after_org text, p_after_workspace text, p_limit integer
)
RETURNS TABLE (org_id text, workspace_id text)
LANGUAGE sql VOLATILE SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp
SET lock_timeout = '1s'
AS $backstop$
  WITH page AS MATERIALIZED (
    SELECT w.org_id, w.workspace_id
    FROM sessions.session_intel_controls AS w
    WHERE w.scope = 'workspace' AND w.feature = 'advisor' AND w.enabled
      AND (p_workspaces IS NULL OR w.workspace_id = ANY (p_workspaces))
      AND (p_after_org IS NULL OR (w.org_id, w.workspace_id) > (p_after_org, p_after_workspace))
      AND EXISTS (
        SELECT 1 FROM sessions.session_intel_controls AS g
        WHERE g.scope = 'global' AND g.feature = 'advisor' AND g.enabled
      )
    ORDER BY w.org_id, w.workspace_id
    LIMIT least(greatest(p_limit, 0), 10)
  ), enqueued AS (
    INSERT INTO sessions.coordination_advisor_dirty_workspaces (org_id, workspace_id)
    SELECT p.org_id, p.workspace_id FROM page AS p
    ON CONFLICT (org_id, workspace_id) DO NOTHING
  )
  SELECT p.org_id, p.workspace_id FROM page AS p ORDER BY p.org_id, p.workspace_id;
$backstop$;

REVOKE ALL ON FUNCTION sessions.coordination_advisor_dirty_mark_v1(text,text),
  sessions.coordination_advisor_dirty_claim_v1(text[],integer),
  sessions.coordination_advisor_dirty_finish_v1(text,text,uuid,uuid,boolean),
  sessions.coordination_advisor_dirty_backstop_v1(text[],text,text,integer)
  FROM PUBLIC, anon, authenticated, service_role, search_consumer_runtime, bulls96_read_api;
GRANT EXECUTE ON FUNCTION sessions.coordination_advisor_dirty_mark_v1(text,text) TO service_role;
GRANT EXECUTE ON FUNCTION sessions.coordination_advisor_dirty_mark_v1(text,text) TO search_consumer_runtime;
GRANT EXECUTE ON FUNCTION sessions.coordination_advisor_dirty_claim_v1(text[],integer),
  sessions.coordination_advisor_dirty_finish_v1(text,text,uuid,uuid,boolean),
  sessions.coordination_advisor_dirty_backstop_v1(text[],text,text,integer)
  TO service_role;
