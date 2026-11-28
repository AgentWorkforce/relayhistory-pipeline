-- T126 OFFLINE PROTOTYPE (design docs/handoffs/t126-projection-recovery-cursor.md), NOT a migration: no slot, no apply.
-- Loaded inline by the leg-3 durable-cursor fixtures (PGlite and real PostgreSQL). The durable leg-3 cursor:
-- one row per namespace (the reconcile key prefix), advanced only by a generation compare-and-set.

CREATE TABLE sessions.t126_projection_cursor (
  namespace text PRIMARY KEY CHECK (namespace ~ '^[A-Za-z0-9._-]{1,64}$'),
  -- The seek tuple: the session_index primary-key prefix of the last FULLY processed scope ('' = start of the lap).
  org_id text NOT NULL DEFAULT '', workspace_id text NOT NULL DEFAULT '', harness text NOT NULL DEFAULT '', session_id text NOT NULL DEFAULT '',
  lap bigint NOT NULL DEFAULT 0,
  generation bigint NOT NULL DEFAULT 0,
  -- The exact failing tuple, how many DISTINCT attempts failed on it, and the last attempt id counted.
  -- stuck_attempts is the SET of distinct attempt ids that failed on stuck_tuple; stuck_count = its cardinality.
  stuck_tuple text[], stuck_count int NOT NULL DEFAULT 0, stuck_attempts text[] NOT NULL DEFAULT '{}',
  -- Scopes deferred (skipped as poison) in the current lap: the lap is reported incomplete when > 0.
  lap_skipped bigint NOT NULL DEFAULT 0,
  updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

-- Which login may use which namespace (cross-namespace denial). Isolation holds only between DISTINCT logins.
CREATE TABLE sessions.t126_projection_cursor_namespaces (namespace text PRIMARY KEY, role_name name NOT NULL);

-- The partial expression index for the canonical-currency check (measured: 4.1k vs 373k buffers per page on PG17).
CREATE INDEX t126_si_canonical_live ON sessions.session_index
  (org_id, workspace_id, harness, (coalesce(canonical_session_id, session_id))) WHERE deleted_at IS NULL;

CREATE FUNCTION sessions.t126_projection_cursor_authorize(p_ns text) RETURNS void
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $auth$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM sessions.t126_projection_cursor_namespaces n
                  WHERE n.namespace = p_ns AND pg_catalog.pg_has_role(session_user, n.role_name, 'MEMBER')) THEN
    RAISE EXCEPTION USING ERRCODE = '42501', MESSAGE = 'projection cursor: namespace not granted to this login';
  END IF;
END
$auth$;

-- Read (atomic first-row creation): the cursor as jsonb.
CREATE FUNCTION sessions.t126_projection_cursor_read(p_ns text) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $read$
BEGIN
  PERFORM sessions.t126_projection_cursor_authorize(p_ns);
  INSERT INTO sessions.t126_projection_cursor (namespace) VALUES (p_ns) ON CONFLICT (namespace) DO NOTHING;
  RETURN (SELECT pg_catalog.to_jsonb(c) FROM sessions.t126_projection_cursor c WHERE c.namespace = p_ns);
END
$read$;

-- Advance by compare-and-set. Returns {generation, lap, lap_skipped} (lap_skipped BEFORE a wrap reset), or NULL when the
-- stored generation moved (a stale or concurrent writer: the caller must stop). Rules:
--   * monotonic within a lap: the new tuple must be >= the stored one (equal is allowed for a failure record);
--     a backward seek is an error (22023);
--   * p_lap_done: wrap (tuple to '', lap + 1, stuck and lap_skipped reset);
--   * p_failure = {tuple: text[4], attempt: text}: the prefix (p_tuple) and the failing tuple in ONE update;
--     stuck_count = the number of DISTINCT attempt ids on the SAME tuple (a set: A, B, A counts 2); another tuple restarts at 1;
--   * p_skipped: the scope after p_tuple's predecessor was deferred (lap_skipped + 1, stuck reset).
CREATE FUNCTION sessions.t126_projection_cursor_advance(p_ns text, p_generation bigint, p_tuple text[], p_lap_done boolean,
                                                        p_failure jsonb, p_skipped boolean) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $adv$
DECLARE c sessions.t126_projection_cursor; v_fail text[]; v_attempt text; v_out jsonb;
BEGIN
  PERFORM sessions.t126_projection_cursor_authorize(p_ns);
  SELECT * INTO c FROM sessions.t126_projection_cursor WHERE namespace = p_ns FOR UPDATE;
  IF NOT FOUND OR c.generation <> p_generation THEN RETURN NULL; END IF;
  IF NOT p_lap_done AND ROW(p_tuple[1], p_tuple[2], p_tuple[3], p_tuple[4]) < ROW(c.org_id, c.workspace_id, c.harness, c.session_id) THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'projection cursor: backward seek within a lap';
  END IF;
  IF p_failure IS NOT NULL THEN
    v_fail := ARRAY(SELECT pg_catalog.jsonb_array_elements_text(p_failure->'tuple'));
    v_attempt := p_failure->>'attempt';
  END IF;
  v_out := pg_catalog.jsonb_build_object('lap_skipped_before', c.lap_skipped + CASE WHEN p_skipped THEN 1 ELSE 0 END);
  UPDATE sessions.t126_projection_cursor AS u SET
    org_id = CASE WHEN p_lap_done THEN '' ELSE p_tuple[1] END,
    workspace_id = CASE WHEN p_lap_done THEN '' ELSE p_tuple[2] END,
    harness = CASE WHEN p_lap_done THEN '' ELSE p_tuple[3] END,
    session_id = CASE WHEN p_lap_done THEN '' ELSE p_tuple[4] END,
    lap = c.lap + CASE WHEN p_lap_done THEN 1 ELSE 0 END,
    generation = c.generation + 1,
    stuck_tuple = CASE WHEN p_lap_done OR p_skipped THEN NULL WHEN v_fail IS NULL THEN c.stuck_tuple ELSE v_fail END,
    -- DISTINCT attempts on the SAME tuple: the set grows only by a new id (A, B, A counts 2); another tuple restarts it.
    stuck_attempts = CASE WHEN p_lap_done OR p_skipped THEN '{}'::text[]
                          WHEN v_fail IS NULL THEN c.stuck_attempts
                          WHEN c.stuck_tuple = v_fail AND v_attempt = ANY (c.stuck_attempts) THEN c.stuck_attempts
                          WHEN c.stuck_tuple = v_fail THEN c.stuck_attempts || v_attempt
                          ELSE ARRAY[v_attempt] END,
    stuck_count = CASE WHEN p_lap_done OR p_skipped THEN 0
                       WHEN v_fail IS NULL THEN c.stuck_count
                       WHEN c.stuck_tuple = v_fail AND v_attempt = ANY (c.stuck_attempts) THEN c.stuck_count
                       WHEN c.stuck_tuple = v_fail THEN pg_catalog.cardinality(c.stuck_attempts) + 1
                       ELSE 1 END,
    lap_skipped = CASE WHEN p_lap_done THEN 0 ELSE c.lap_skipped + CASE WHEN p_skipped THEN 1 ELSE 0 END END,
    updated_at = clock_timestamp()
   WHERE u.namespace = p_ns
   RETURNING pg_catalog.jsonb_build_object('generation', u.generation, 'lap', u.lap, 'stuck_count', u.stuck_count) || v_out INTO v_out;
  RETURN v_out;
END
$adv$;

REVOKE ALL ON sessions.t126_projection_cursor, sessions.t126_projection_cursor_namespaces FROM PUBLIC;
REVOKE ALL ON FUNCTION sessions.t126_projection_cursor_authorize(text), sessions.t126_projection_cursor_read(text),
  sessions.t126_projection_cursor_advance(text, bigint, text[], boolean, jsonb, boolean) FROM PUBLIC;
