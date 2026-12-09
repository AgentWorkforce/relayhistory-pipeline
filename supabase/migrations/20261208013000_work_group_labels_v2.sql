-- Slot 20261208013000: work-group labels and the v2 publish/read boundary
-- (docs/design/work-groups-v2-semantic.md A1-A5, Part B, section C).
--
-- Ordering: this slot sorts after the H3a pair 20261208011000 (work-group evidence catch-up) and 20261208012000
-- (bootstrap activation). At the time of writing both live on review/overlap-driver-h3a-work-groups-backfill-r3, not
-- on main; nothing here depends on them, and the newest-step guard in the down keeps them ordered.
--
-- Ownership (agreed interface, design section C):
--   * sessions.work_groups_publish_v2: HoopDb/migration owners own the definer function, its single transaction,
--     database invariants and lifecycle (this comment records the agreed split; it is not their acceptance, which
--     they give firsthand in review). Until option 3 ships its control and fences, publish_v2 refuses any semantic
--     input; the semantic body is the owner-only work_groups_publish_semantic_v1. Lane-owned validation inputs: pipeline-3 (labels), work-groups-lead / option 3
--     (semantic membership and lineage). There is one commit point; semantic and label rows never commit separately.
--   * sessions.work_groups_page_v2: read API owners own the projection; label serving rules are pipeline-3's.
--   * Label tables, budget reservations and the labeller readers/writers: pipeline-3.
--   * Semantic snapshot rows here are only the published, snapshot-scoped projection. Candidate formation, lineage,
--     embeddings and their erasure stay with option 3.
--
-- What it adds:
--   * control feature work_group_labels (global AND workspace rows, default off);
--   * label rows keyed by (group, audience) and attempt/budget reservations (worst case held until settled);
--   * snapshot-scoped label and semantic-group rows that cascade with the frozen snapshot;
--   * service_role-only readers/writers for the labeller, publish_v2 (wraps the unchanged publish_v1), and the
--     bulls96_read_api-only reader page_v2 (wraps the unchanged page_v1);
--   * erase triggers: a session tombstone/delete, a user-membership delete or a cleared short summary deletes every
--     label and snapshot label derived from that session, in the same transaction as the erase.
--
-- v1 is untouched: work_groups_publish_v1, work_groups_page_v1 and the v1 tables keep their exact bodies and output.
--
-- This enables nothing. The labeller, the producer's v2 publish and the route's ?contract=2 each keep their own
-- default-off process flag, and labels need both control rows. Applying this migration to a real database requires
-- Khaliq's separate explicit approval.

SET LOCAL lock_timeout = '5s';

ALTER TABLE sessions.session_intel_controls
  DROP CONSTRAINT session_intel_controls_feature_check,
  ADD CONSTRAINT session_intel_controls_feature_check
    CHECK (feature IN ('advisor', 'conflicts', 'dm', 'claims', 'regen', 'work_groups', 'work_group_labels'));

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
    FROM (VALUES ('advisor'), ('conflicts'), ('dm'), ('claims'), ('regen'), ('work_groups'), ('work_group_labels')) AS f(name)
    LEFT JOIN sessions.session_intel_controls AS g
      ON g.scope = 'global' AND g.feature = f.name AND g.org_id IS NULL AND g.workspace_id IS NULL
    LEFT JOIN sessions.session_intel_controls AS w
      ON w.scope = 'workspace' AND w.feature = f.name
     AND w.org_id = p_org_id AND w.workspace_id = p_workspace_id
    ORDER BY f.name;
END
$controls$;

-- Current label per (group, audience). An audience is one viewer-visible member set, sorted bytewise; the label's
-- inputs are a subset of it. Text rows carry provenance; fallback rows record why no text exists.
CREATE TABLE sessions.work_group_labels (
  org_id text NOT NULL CHECK (char_length(org_id) BETWEEN 1 AND 512),
  workspace_id text NOT NULL CHECK (char_length(workspace_id) BETWEEN 1 AND 512),
  group_id text NOT NULL CHECK (char_length(group_id) BETWEEN 1 AND 512),
  audience_hash text NOT NULL CHECK (audience_hash ~ '^sha256:[0-9a-f]{64}$'),
  audience jsonb NOT NULL CHECK (jsonb_typeof(audience) = 'array' AND jsonb_array_length(audience) BETWEEN 1 AND 10000),
  input_versions jsonb NOT NULL CHECK (jsonb_typeof(input_versions) = 'array' AND jsonb_array_length(input_versions) BETWEEN 0 AND 12),
  inputs_fingerprint text NOT NULL CHECK (inputs_fingerprint ~ '^sha256:[0-9a-f]{64}$'),
  outcome text NOT NULL CHECK (outcome IN ('labelled', 'model_failed', 'unsafe_output', 'budget', 'inputs_unavailable')),
  title text CHECK (char_length(title) BETWEEN 3 AND 80 AND title !~ '[[:cntrl:]]'),
  summary text CHECK (char_length(summary) BETWEEN 20 AND 600 AND summary !~ '[[:cntrl:]]'),
  model text CHECK (char_length(model) BETWEEN 1 AND 128),
  prompt_version text CHECK (char_length(prompt_version) BETWEEN 1 AND 64),
  schema_version text CHECK (char_length(schema_version) BETWEEN 1 AND 64),
  scrub_ruleset text CHECK (char_length(scrub_ruleset) BETWEEN 1 AND 64),
  scrub_version smallint CHECK (scrub_version >= 1),
  request_id text CHECK (char_length(request_id) BETWEEN 1 AND 128),
  -- The labels-control generation the row was written under; any later control change makes it unservable.
  control_generation text NOT NULL CHECK (control_generation ~ '^sha256:[0-9a-f]{64}$'),
  generated_at timestamptz NOT NULL,
  expires_at timestamptz NOT NULL,
  PRIMARY KEY (org_id, workspace_id, group_id, audience_hash),
  CHECK (expires_at > generated_at),
  CHECK ((outcome = 'labelled') = (title IS NOT NULL AND summary IS NOT NULL AND model IS NOT NULL
    AND prompt_version IS NOT NULL AND schema_version IS NOT NULL AND scrub_ruleset IS NOT NULL
    AND scrub_version IS NOT NULL AND request_id IS NOT NULL AND jsonb_array_length(input_versions) >= 1)),
  CHECK (outcome = 'labelled' OR (title IS NULL AND summary IS NULL))
);

-- One row per attempted provider call: the worst case is reserved before the request leaves the process and stays
-- charged until an authoritative outcome settles it. released = proved unsent; unknown = charged at worst case.
CREATE TABLE sessions.work_group_label_reservations (
  request_id text PRIMARY KEY CHECK (char_length(request_id) BETWEEN 1 AND 128),
  org_id text NOT NULL CHECK (char_length(org_id) BETWEEN 1 AND 512),
  workspace_id text NOT NULL CHECK (char_length(workspace_id) BETWEEN 1 AND 512),
  group_id text NOT NULL CHECK (char_length(group_id) BETWEEN 1 AND 512),
  audience_hash text NOT NULL CHECK (audience_hash ~ '^sha256:[0-9a-f]{64}$'),
  inputs_fingerprint text NOT NULL CHECK (inputs_fingerprint ~ '^sha256:[0-9a-f]{64}$'),
  model_alias text NOT NULL CHECK (char_length(model_alias) BETWEEN 1 AND 64),
  day date NOT NULL,
  reserved_at timestamptz NOT NULL DEFAULT statement_timestamp(),
  status text NOT NULL CHECK (status IN ('reserved', 'settled', 'released', 'unknown')),
  calls integer NOT NULL CHECK (calls BETWEEN 0 AND 2),
  input_tokens integer NOT NULL CHECK (input_tokens BETWEEN 0 AND 1000000),
  output_tokens integer NOT NULL CHECK (output_tokens BETWEEN 0 AND 100000),
  currency_micros bigint NOT NULL CHECK (currency_micros BETWEEN 0 AND 1000000000),
  outcome text CHECK (outcome IN ('labelled', 'model_failed', 'unsafe_output', 'presend_stale', 'unknown')),
  -- Readback evidence for every send: the provider's request/response handle, when the provider returned one.
  provider_ref text CHECK (char_length(provider_ref) BETWEEN 1 AND 256 AND provider_ref ~ '^[A-Za-z0-9._:-]+$'),
  settled_at timestamptz,
  CHECK ((status = 'reserved') = (settled_at IS NULL))
);
CREATE INDEX work_group_label_reservations_day_idx
  ON sessions.work_group_label_reservations (day, org_id, workspace_id);
CREATE INDEX work_group_label_reservations_variant_idx
  ON sessions.work_group_label_reservations (org_id, workspace_id, group_id, audience_hash, reserved_at DESC);

-- Snapshot-scoped copies, frozen at publish and removed with the snapshot.
CREATE TABLE sessions.work_group_snapshot_labels (
  org_id text NOT NULL,
  workspace_id text NOT NULL,
  snapshot_id text NOT NULL,
  group_id text NOT NULL,
  audience_hash text NOT NULL,
  audience jsonb NOT NULL,
  outcome text NOT NULL CHECK (outcome IN ('labelled', 'model_failed', 'unsafe_output', 'budget', 'inputs_unavailable')),
  title text,
  summary text,
  model text,
  prompt_version text,
  schema_version text,
  inputs_fingerprint text NOT NULL,
  input_member_count integer NOT NULL CHECK (input_member_count BETWEEN 0 AND 12),
  control_generation text NOT NULL,
  generated_at timestamptz NOT NULL,
  expires_at timestamptz NOT NULL,
  state text NOT NULL CHECK (state IN ('fresh', 'stale')),
  PRIMARY KEY (org_id, workspace_id, snapshot_id, group_id, audience_hash),
  FOREIGN KEY (org_id, workspace_id, snapshot_id)
    REFERENCES sessions.work_group_snapshots (org_id, workspace_id, snapshot_id) ON DELETE CASCADE
);

CREATE TABLE sessions.work_group_snapshot_semantic_groups (
  org_id text NOT NULL,
  workspace_id text NOT NULL,
  snapshot_id text NOT NULL,
  group_id text NOT NULL CHECK (group_id ~ '^wg_semantic_[A-Za-z0-9_-]{1,200}$'),
  expires_at timestamptz NOT NULL,
  body jsonb NOT NULL CHECK (jsonb_typeof(body) = 'object'),
  PRIMARY KEY (org_id, workspace_id, snapshot_id, group_id),
  FOREIGN KEY (org_id, workspace_id, snapshot_id)
    REFERENCES sessions.work_group_snapshots (org_id, workspace_id, snapshot_id) ON DELETE CASCADE
);
CREATE TABLE sessions.work_group_snapshot_semantic_members (
  org_id text NOT NULL,
  workspace_id text NOT NULL,
  snapshot_id text NOT NULL,
  group_id text NOT NULL,
  source text NOT NULL,
  session_id text NOT NULL,
  PRIMARY KEY (org_id, workspace_id, snapshot_id, group_id, source, session_id),
  FOREIGN KEY (org_id, workspace_id, snapshot_id, group_id)
    REFERENCES sessions.work_group_snapshot_semantic_groups (org_id, workspace_id, snapshot_id, group_id) ON DELETE CASCADE
);
CREATE INDEX work_group_snapshot_semantic_members_session_idx
  ON sessions.work_group_snapshot_semantic_members (org_id, workspace_id, source, session_id);

-- Erasure generation per workspace. Every writer of derived label/semantic rows and every label erasure upserts this
-- row under the workspace advisory key. An erasing transaction whose REPEATABLE READ or SERIALIZABLE snapshot predates a
-- committed derived write therefore cannot update it: PostgreSQL raises serialization_failure (40001), the erase rolls
-- back whole, and its retry in a fresh transaction sees and deletes the row. Under READ COMMITTED each statement after
-- the lock sees every committed write. Either way a committed erase implies no derived row naming the session remains.
CREATE TABLE sessions.work_group_label_generations (
  org_id text NOT NULL,
  workspace_id text NOT NULL,
  label_generation bigint NOT NULL DEFAULT 0 CHECK (label_generation >= 0),
  erase_generation bigint NOT NULL DEFAULT 0 CHECK (erase_generation >= 0),
  PRIMARY KEY (org_id, workspace_id)
);

ALTER TABLE sessions.work_group_labels ENABLE ROW LEVEL SECURITY;
ALTER TABLE sessions.work_group_label_reservations ENABLE ROW LEVEL SECURITY;
ALTER TABLE sessions.work_group_snapshot_labels ENABLE ROW LEVEL SECURITY;
ALTER TABLE sessions.work_group_snapshot_semantic_groups ENABLE ROW LEVEL SECURITY;
ALTER TABLE sessions.work_group_snapshot_semantic_members ENABLE ROW LEVEL SECURITY;
ALTER TABLE sessions.work_group_label_generations ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON sessions.work_group_labels, sessions.work_group_label_reservations, sessions.work_group_snapshot_labels,
  sessions.work_group_snapshot_semantic_groups, sessions.work_group_snapshot_semantic_members,
  sessions.work_group_label_generations
  FROM PUBLIC, anon, authenticated, service_role, bulls96_read_api,
    search_consumer_runtime, bulls96_session_ingest, bulls96_session_ingest_seeder;

-- The labels-control generation: a digest of the global and workspace rows of both governing features, including each
-- row version (xmin). Any disable, re-enable, insert or delete changes it, so a label written or frozen under one
-- generation is never written, attached or served under another. Owner-only.
CREATE FUNCTION sessions.work_group_label_control_generation_v1(p_org_id text, p_workspace_id text)
RETURNS text
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp AS $control_generation$
  SELECT 'sha256:' || encode(sha256(convert_to(coalesce(jsonb_agg(
           jsonb_build_array(c.scope, c.feature, c.enabled, c.xmin::text)
           ORDER BY c.scope COLLATE "C", c.feature COLLATE "C"), '[]'::jsonb)::text, 'UTF8')), 'hex')
    FROM sessions.session_intel_controls AS c
   WHERE c.feature IN ('work_groups', 'work_group_labels')
     AND ((c.scope = 'global' AND c.org_id IS NULL AND c.workspace_id IS NULL)
          OR (c.scope = 'workspace' AND c.org_id = p_org_id AND c.workspace_id = p_workspace_id))
$control_generation$;

-- Labeller input rows from the newest unexpired snapshot: one row per live member of every exact and semantic group,
-- with the users who can see that session and its scrubbed short summary (only when scrub provenance is present).
CREATE FUNCTION sessions.work_group_label_inputs_v1(p_org_id text, p_workspace_id text, p_limit integer)
RETURNS TABLE (
  snapshot_id text, group_id text, kind text, candidate_fingerprint text, member_order integer,
  source text, session_id text, role text, viewers text[],
  short_summary text, summary_version text, summary_sha256 text, scrub_ruleset text, scrub_version smallint
)
LANGUAGE plpgsql STABLE SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp AS $inputs$
#variable_conflict use_column
DECLARE
  v_snapshot text;
BEGIN
  IF p_org_id IS NULL OR char_length(p_org_id) NOT BETWEEN 1 AND 512
     OR p_workspace_id IS NULL OR char_length(p_workspace_id) NOT BETWEEN 1 AND 512
     OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 20001 THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'work group label inputs: invalid argument';
  END IF;
  SELECT s.snapshot_id INTO v_snapshot FROM sessions.work_group_snapshots AS s
   WHERE s.org_id = p_org_id AND s.workspace_id = p_workspace_id AND s.expires_at > statement_timestamp()
   ORDER BY s.as_of DESC, s.created_at DESC, s.snapshot_id DESC LIMIT 1;
  IF v_snapshot IS NULL THEN RETURN; END IF;
  RETURN QUERY
    WITH members AS (
      SELECT m.group_id, g.kind, NULL::text AS candidate_fingerprint, m.member_order, m.source, m.session_id,
             coalesce(m.body->>'role', 'unknown') AS role
        FROM sessions.work_group_members AS m
        JOIN sessions.work_groups AS g
          ON g.org_id = m.org_id AND g.workspace_id = m.workspace_id AND g.snapshot_id = m.snapshot_id
         AND g.group_id = m.group_id
       WHERE m.org_id = p_org_id AND m.workspace_id = p_workspace_id AND m.snapshot_id = v_snapshot
      UNION ALL
      SELECT sm.group_id, 'semantic', sg.body#>>'{evidence,0,candidateFingerprint}',
             (row_number() OVER (PARTITION BY sm.group_id ORDER BY sm.source COLLATE "C", sm.session_id COLLATE "C"))::integer,
             sm.source, sm.session_id, 'unknown'
        FROM sessions.work_group_snapshot_semantic_members AS sm
        JOIN sessions.work_group_snapshot_semantic_groups AS sg
          ON sg.org_id = sm.org_id AND sg.workspace_id = sm.workspace_id AND sg.snapshot_id = sm.snapshot_id
         AND sg.group_id = sm.group_id
       WHERE sm.org_id = p_org_id AND sm.workspace_id = p_workspace_id AND sm.snapshot_id = v_snapshot
         AND sg.expires_at > statement_timestamp()
    )
    SELECT v_snapshot, x.group_id, x.kind, x.candidate_fingerprint, x.member_order, x.source, x.session_id, x.role,
           coalesce((SELECT array_agg(u.user_id ORDER BY u.user_id COLLATE "C")
                       FROM sessions.session_directory_users AS u
                      WHERE u.org_id = d.org_id AND u.workspace_id = d.workspace_id
                        AND u.harness = d.harness AND u.session_id = d.session_id), '{}'::text[]),
           CASE WHEN d.short_summary_scrub_ruleset IS NOT NULL THEN d.short_summary END,
           -- Microsecond text, so the summary version round-trips exactly into publish_v2's staleness check.
           CASE WHEN d.short_summary_scrub_ruleset IS NOT NULL
                THEN to_char(d.short_summary_generated_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') END,
           CASE WHEN d.short_summary_scrub_ruleset IS NOT NULL
                THEN encode(sha256(convert_to(d.short_summary, 'UTF8')), 'hex') END,
           d.short_summary_scrub_ruleset, d.short_summary_scrub_version
      FROM members AS x
      JOIN sessions.session_directory AS d
        ON d.org_id = p_org_id AND d.workspace_id = p_workspace_id AND d.harness = x.source
       AND d.session_id = x.session_id AND d.deleted_at IS NULL
     ORDER BY x.group_id COLLATE "C", x.member_order
     LIMIT p_limit;
END
$inputs$;

-- The final pre-send fence for one (group, audience): controls, current group membership in the newest snapshot, and
-- per audience member its liveness, viewers and summary version. The labeller compares a capture taken before every
-- admission wait with a re-read taken after it, immediately before the send.
CREATE FUNCTION sessions.work_group_label_fence_v1(p_org_id text, p_workspace_id text, p_group_id text, p_audience jsonb)
RETURNS jsonb
LANGUAGE plpgsql STABLE SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp AS $fence$
DECLARE
  v_snapshot text;
  v_controls jsonb;
  v_membership jsonb;
  v_candidate text;
  v_members jsonb;
BEGIN
  IF p_org_id IS NULL OR char_length(p_org_id) NOT BETWEEN 1 AND 512
     OR p_workspace_id IS NULL OR char_length(p_workspace_id) NOT BETWEEN 1 AND 512
     OR p_group_id IS NULL OR char_length(p_group_id) NOT BETWEEN 1 AND 512
     OR jsonb_typeof(p_audience) IS DISTINCT FROM 'array'
     OR jsonb_array_length(p_audience) NOT BETWEEN 1 AND 10000 THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'work group label fence: invalid argument';
  END IF;
  SELECT jsonb_build_object(
           'workGroups', coalesce(bool_or(c.enabled) FILTER (WHERE c.feature = 'work_groups'), false),
           'workGroupLabels', coalesce(bool_or(c.enabled) FILTER (WHERE c.feature = 'work_group_labels'), false))
    INTO v_controls
    FROM sessions.session_intel_controls_v1(p_org_id, p_workspace_id) AS c;
  SELECT s.snapshot_id INTO v_snapshot FROM sessions.work_group_snapshots AS s
   WHERE s.org_id = p_org_id AND s.workspace_id = p_workspace_id AND s.expires_at > statement_timestamp()
   ORDER BY s.as_of DESC, s.created_at DESC, s.snapshot_id DESC LIMIT 1;
  SELECT jsonb_agg(jsonb_build_object('source', m.source, 'sessionId', m.session_id)
                   ORDER BY m.source COLLATE "C", m.session_id COLLATE "C")
    INTO v_membership
    FROM (SELECT wm.source, wm.session_id FROM sessions.work_group_members AS wm
           WHERE wm.org_id = p_org_id AND wm.workspace_id = p_workspace_id
             AND wm.snapshot_id = v_snapshot AND wm.group_id = p_group_id
          UNION ALL
          SELECT sm.source, sm.session_id FROM sessions.work_group_snapshot_semantic_members AS sm
           WHERE sm.org_id = p_org_id AND sm.workspace_id = p_workspace_id
             AND sm.snapshot_id = v_snapshot AND sm.group_id = p_group_id) AS m;
  SELECT sg.body#>>'{evidence,0,candidateFingerprint}' INTO v_candidate
    FROM sessions.work_group_snapshot_semantic_groups AS sg
   WHERE sg.org_id = p_org_id AND sg.workspace_id = p_workspace_id
     AND sg.snapshot_id = v_snapshot AND sg.group_id = p_group_id;
  SELECT coalesce(jsonb_agg(jsonb_build_object(
           'source', a.value->>'source', 'sessionId', a.value->>'sessionId',
           'live', d.session_id IS NOT NULL,
           'viewers', coalesce((SELECT to_jsonb(array_agg(u.user_id ORDER BY u.user_id COLLATE "C"))
                                  FROM sessions.session_directory_users AS u
                                 WHERE d.session_id IS NOT NULL AND u.org_id = d.org_id AND u.workspace_id = d.workspace_id
                                   AND u.harness = d.harness AND u.session_id = d.session_id), '[]'::jsonb),
           'summaryVersion', CASE WHEN d.short_summary_scrub_ruleset IS NOT NULL
                                  THEN to_char(d.short_summary_generated_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') END,
           'summarySha256', CASE WHEN d.short_summary_scrub_ruleset IS NOT NULL
                                 THEN encode(sha256(convert_to(d.short_summary, 'UTF8')), 'hex') END)
           ORDER BY a.ordinality), '[]'::jsonb)
    INTO v_members
    FROM jsonb_array_elements(p_audience) WITH ORDINALITY AS a(value, ordinality)
    LEFT JOIN sessions.session_directory AS d
      ON d.org_id = p_org_id AND d.workspace_id = p_workspace_id AND d.harness = a.value->>'source'
     AND d.session_id = a.value->>'sessionId' AND d.deleted_at IS NULL;
  RETURN jsonb_build_object('controls', v_controls, 'membership', coalesce(v_membership, '[]'::jsonb),
                            'candidateFingerprint', v_candidate, 'members', v_members,
                            'controlGeneration', sessions.work_group_label_control_generation_v1(p_org_id, p_workspace_id));
END
$fence$;

-- Atomic worst-case reservation. One transaction-scoped advisory lock serializes every reservation, so two workers
-- racing for the last unit cannot both pass; a duplicate request id, a per-variant throttle or any exceeded
-- workspace/org/global ceiling refuses without a row.
CREATE FUNCTION sessions.work_group_label_reserve_v1(p_org_id text, p_workspace_id text, p_request jsonb)
RETURNS text
LANGUAGE plpgsql VOLATILE SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp AS $reserve$
DECLARE
  v_day date := (statement_timestamp() AT TIME ZONE 'UTC')::date;
  v_metric text;
  v_scope text;
  v_worst bigint;
  v_used bigint;
  v_ceiling bigint;
  v_last timestamptz;
  v_today integer;
BEGIN
  IF p_org_id IS NULL OR char_length(p_org_id) NOT BETWEEN 1 AND 512
     OR p_workspace_id IS NULL OR char_length(p_workspace_id) NOT BETWEEN 1 AND 512
     OR jsonb_typeof(p_request) IS DISTINCT FROM 'object'
     OR char_length(coalesce(p_request->>'requestId', '')) NOT BETWEEN 1 AND 128
     OR char_length(coalesce(p_request->>'groupId', '')) NOT BETWEEN 1 AND 512
     OR coalesce(p_request->>'audienceHash', '') !~ '^sha256:[0-9a-f]{64}$'
     OR coalesce(p_request->>'inputsFingerprint', '') !~ '^sha256:[0-9a-f]{64}$'
     OR coalesce(p_request->>'modelAlias', '') !~ '^[a-z0-9][a-z0-9._-]{0,63}$'
     OR jsonb_typeof(p_request->'worst') IS DISTINCT FROM 'object'
     OR jsonb_typeof(p_request->'ceilings') IS DISTINCT FROM 'object'
     OR coalesce(p_request#>>'{variant,minIntervalSeconds}', '') !~ '^[0-9]{1,6}$'
     OR coalesce(p_request#>>'{variant,dailyMax}', '') !~ '^[0-9]{1,4}$' THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'work group label reserve: invalid argument';
  END IF;
  FOREACH v_metric IN ARRAY ARRAY['calls', 'inputTokens', 'outputTokens', 'currencyMicros'] LOOP
    IF coalesce(p_request->'worst'->>v_metric, '') !~ '^[0-9]{1,10}$' THEN
      RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'work group label reserve: invalid worst case';
    END IF;
    FOREACH v_scope IN ARRAY ARRAY['workspace', 'org', 'global'] LOOP
      IF coalesce(p_request->'ceilings'->v_scope->>v_metric, '') !~ '^[0-9]{1,12}$' THEN
        RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'work group label reserve: invalid ceiling';
      END IF;
    END LOOP;
  END LOOP;
  IF (p_request#>>'{worst,calls}')::integer NOT BETWEEN 1 AND 2 THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'work group label reserve: invalid worst case';
  END IF;

  PERFORM pg_advisory_xact_lock(hashtextextended('sessions.work_group_label_budget', 0));
  IF EXISTS (SELECT 1 FROM sessions.work_group_label_reservations WHERE request_id = p_request->>'requestId') THEN
    RETURN 'duplicate';
  END IF;
  -- Same inputs, still well inside its lifetime: the stored text is current and no call is needed.
  IF EXISTS (SELECT 1 FROM sessions.work_group_labels AS l
              WHERE l.org_id = p_org_id AND l.workspace_id = p_workspace_id
                AND l.group_id = p_request->>'groupId' AND l.audience_hash = p_request->>'audienceHash'
                AND l.inputs_fingerprint = p_request->>'inputsFingerprint' AND l.outcome = 'labelled'
                AND l.expires_at > statement_timestamp() + interval '2 hours') THEN
    RETURN 'current';
  END IF;
  SELECT max(r.reserved_at), count(*) FILTER (WHERE r.day = v_day)
    INTO v_last, v_today
    FROM sessions.work_group_label_reservations AS r
   WHERE r.org_id = p_org_id AND r.workspace_id = p_workspace_id
     AND r.group_id = p_request->>'groupId' AND r.audience_hash = p_request->>'audienceHash'
     AND r.status <> 'released';
  IF (v_last IS NOT NULL AND v_last > statement_timestamp()
        - make_interval(secs => (p_request#>>'{variant,minIntervalSeconds}')::integer))
     OR v_today >= (p_request#>>'{variant,dailyMax}')::integer THEN
    RETURN 'throttled';
  END IF;
  FOREACH v_scope IN ARRAY ARRAY['workspace', 'org', 'global'] LOOP
    FOREACH v_metric IN ARRAY ARRAY['calls', 'inputTokens', 'outputTokens', 'currencyMicros'] LOOP
      v_worst := (p_request->'worst'->>v_metric)::bigint;
      v_ceiling := (p_request->'ceilings'->v_scope->>v_metric)::bigint;
      SELECT coalesce(sum(CASE v_metric WHEN 'calls' THEN r.calls::bigint WHEN 'inputTokens' THEN r.input_tokens::bigint
                                        WHEN 'outputTokens' THEN r.output_tokens::bigint ELSE r.currency_micros END), 0)
        INTO v_used
        FROM sessions.work_group_label_reservations AS r
       WHERE r.day = v_day AND r.status <> 'released'
         AND (v_scope = 'global' OR r.org_id = p_org_id)
         AND (v_scope <> 'workspace' OR r.workspace_id = p_workspace_id);
      IF v_used + v_worst > v_ceiling THEN RETURN 'budget'; END IF;
    END LOOP;
  END LOOP;
  INSERT INTO sessions.work_group_label_reservations
    (request_id, org_id, workspace_id, group_id, audience_hash, inputs_fingerprint, model_alias, day, status,
     calls, input_tokens, output_tokens, currency_micros)
  VALUES (p_request->>'requestId', p_org_id, p_workspace_id, p_request->>'groupId', p_request->>'audienceHash',
          p_request->>'inputsFingerprint', p_request->>'modelAlias', v_day, 'reserved',
          (p_request#>>'{worst,calls}')::integer, (p_request#>>'{worst,inputTokens}')::integer,
          (p_request#>>'{worst,outputTokens}')::integer, (p_request#>>'{worst,currencyMicros}')::bigint);
  DELETE FROM sessions.work_group_label_reservations AS r
   WHERE r.org_id = p_org_id AND r.workspace_id = p_workspace_id AND r.day < v_day - 30
     AND r.status IN ('settled', 'released');
  RETURN 'reserved';
END
$reserve$;

-- Settle a reservation. released: proved unsent (nothing charged). settled: authoritative usage replaces the worst
-- case. unknown: the outcome is not known, so the worst case stays charged; only a later authoritative readback may
-- settle it. Any other transition is refused.
CREATE FUNCTION sessions.work_group_label_settle_v1(
  p_org_id text, p_workspace_id text, p_request_id text, p_status text, p_usage jsonb, p_outcome text
)
RETURNS boolean
LANGUAGE plpgsql VOLATILE SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp AS $settle$
DECLARE
  v_row sessions.work_group_label_reservations%ROWTYPE;
BEGIN
  IF p_org_id IS NULL OR p_workspace_id IS NULL OR p_request_id IS NULL
     OR p_status IS NULL OR p_status NOT IN ('settled', 'released', 'unknown')
     OR (p_outcome IS NOT NULL AND p_outcome NOT IN ('labelled', 'model_failed', 'unsafe_output', 'presend_stale', 'unknown'))
     OR (p_usage IS NOT NULL AND jsonb_typeof(p_usage) IS DISTINCT FROM 'object')
     OR (p_usage ? 'providerRef' AND (coalesce(p_usage->>'providerRef', '') !~ '^[A-Za-z0-9._:-]+$' OR char_length(p_usage->>'providerRef') > 256))
     OR (p_status <> 'settled' AND p_usage ?| ARRAY['inputTokens', 'outputTokens', 'currencyMicros'])
     OR (p_status = 'settled' AND (coalesce(p_usage->>'inputTokens', '') !~ '^[0-9]{1,7}$'
          OR coalesce(p_usage->>'outputTokens', '') !~ '^[0-9]{1,6}$'
          OR coalesce(p_usage->>'currencyMicros', '') !~ '^[0-9]{1,10}$')) THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'work group label settle: invalid argument';
  END IF;
  SELECT * INTO v_row FROM sessions.work_group_label_reservations AS r
   WHERE r.request_id = p_request_id AND r.org_id = p_org_id AND r.workspace_id = p_workspace_id
   FOR UPDATE;
  IF NOT FOUND THEN RETURN false; END IF;
  IF NOT (v_row.status = 'reserved' OR (v_row.status = 'unknown' AND p_status = 'settled')) THEN RETURN false; END IF;
  UPDATE sessions.work_group_label_reservations AS r
     SET status = p_status,
         settled_at = statement_timestamp(),
         outcome = coalesce(p_outcome, r.outcome),
         provider_ref = coalesce(p_usage->>'providerRef', r.provider_ref),
         calls = CASE p_status WHEN 'released' THEN 0 ELSE r.calls END,
         input_tokens = CASE p_status WHEN 'released' THEN 0 WHEN 'settled' THEN (p_usage->>'inputTokens')::integer
                                      ELSE r.input_tokens END,
         output_tokens = CASE p_status WHEN 'released' THEN 0 WHEN 'settled' THEN (p_usage->>'outputTokens')::integer
                                       ELSE r.output_tokens END,
         currency_micros = CASE p_status WHEN 'released' THEN 0 WHEN 'settled' THEN (p_usage->>'currencyMicros')::bigint
                                         ELSE r.currency_micros END
   WHERE r.request_id = p_request_id;
  RETURN true;
END
$settle$;

-- Interrupted requests: a reservation still 'reserved' after the request-duration bound (process killed between the
-- reservation and the settle) becomes 'unknown', charged at its worst case and still counted against every ceiling.
CREATE FUNCTION sessions.work_group_label_reconcile_v1(p_org_id text, p_workspace_id text, p_older_than_seconds integer)
RETURNS integer
LANGUAGE plpgsql VOLATILE SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp AS $reconcile$
DECLARE
  v_count integer;
BEGIN
  IF p_org_id IS NULL OR char_length(p_org_id) NOT BETWEEN 1 AND 512
     OR p_workspace_id IS NULL OR char_length(p_workspace_id) NOT BETWEEN 1 AND 512
     OR p_older_than_seconds IS NULL OR p_older_than_seconds NOT BETWEEN 1 AND 86400 THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'work group label reconcile: invalid argument';
  END IF;
  UPDATE sessions.work_group_label_reservations AS r
     SET status = 'unknown', settled_at = statement_timestamp(), outcome = 'unknown'
   WHERE r.org_id = p_org_id AND r.workspace_id = p_workspace_id AND r.status = 'reserved'
     AND r.reserved_at < statement_timestamp() - make_interval(secs => p_older_than_seconds);
  GET DIAGNOSTICS v_count = ROW_COUNT;
  RETURN v_count;
END
$reconcile$;

-- Unknown outcomes awaiting an authoritative readback (oldest first). Only a readback that proves completion may
-- settle one (settle_v1 unknown -> settled); nothing moves an unknown back to released.
CREATE FUNCTION sessions.work_group_label_unknowns_v1(p_org_id text, p_workspace_id text, p_limit integer)
RETURNS TABLE (request_id text, provider_ref text, model_alias text, reserved_at timestamptz)
LANGUAGE plpgsql STABLE SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp AS $unknowns$
#variable_conflict use_column
BEGIN
  IF p_org_id IS NULL OR char_length(p_org_id) NOT BETWEEN 1 AND 512
     OR p_workspace_id IS NULL OR char_length(p_workspace_id) NOT BETWEEN 1 AND 512
     OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 1000 THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'work group label unknowns: invalid argument';
  END IF;
  RETURN QUERY
    SELECT r.request_id, r.provider_ref, r.model_alias, r.reserved_at
      FROM sessions.work_group_label_reservations AS r
     WHERE r.org_id = p_org_id AND r.workspace_id = p_workspace_id AND r.status = 'unknown'
     ORDER BY r.reserved_at, r.request_id COLLATE "C"
     LIMIT p_limit;
END
$unknowns$;

-- Write one label row. Text needs a settled reservation for the same variant and fingerprint; failure rows need the
-- attempt's reservation, except budget and inputs_unavailable, which never sent anything. A fallback row never
-- replaces unexpired text for the same audience.
--
-- Erasure race: the write takes the same workspace advisory key as work_group_labels_erase_session_v1, share-locks the
-- audience's directory and membership rows without waiting (an erase or revoke in flight makes this write refuse
-- instead of racing it), then re-verifies that every audience member is live with exactly the viewers and summary
-- version the request was built from (p_label.memberState, the captured fence). Any difference returns false and
-- writes nothing; spend already settled for the call stays charged.
CREATE FUNCTION sessions.work_group_labels_write_v1(p_org_id text, p_workspace_id text, p_label jsonb)
RETURNS boolean
LANGUAGE plpgsql VOLATILE SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp AS $write$
DECLARE
  v_outcome text := p_label->>'outcome';
  v_audience jsonb := p_label->'audience';
  v_inputs jsonb := coalesce(p_label->'inputVersions', '[]'::jsonb);
  v_title text := p_label->>'title';
  v_summary text := p_label->>'summary';
  v_state jsonb := p_label->'memberState';
  v_count integer;
BEGIN
  IF p_org_id IS NULL OR char_length(p_org_id) NOT BETWEEN 1 AND 512
     OR p_workspace_id IS NULL OR char_length(p_workspace_id) NOT BETWEEN 1 AND 512
     OR jsonb_typeof(p_label) IS DISTINCT FROM 'object'
     OR char_length(coalesce(p_label->>'groupId', '')) NOT BETWEEN 1 AND 512
     OR coalesce(p_label->>'audienceHash', '') !~ '^sha256:[0-9a-f]{64}$'
     OR coalesce(p_label->>'inputsFingerprint', '') !~ '^sha256:[0-9a-f]{64}$'
     OR v_outcome IS NULL OR v_outcome NOT IN ('labelled', 'model_failed', 'unsafe_output', 'budget', 'inputs_unavailable')
     OR jsonb_typeof(v_audience) IS DISTINCT FROM 'array' OR jsonb_array_length(v_audience) NOT BETWEEN 1 AND 10000
     OR jsonb_typeof(v_inputs) IS DISTINCT FROM 'array' OR jsonb_array_length(v_inputs) > 12 THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'work group label write: invalid label';
  END IF;
  -- The audience is a bytewise-sorted set of {source, sessionId}; every input is one of its members.
  SELECT count(*) INTO v_count FROM jsonb_array_elements(v_audience) AS a(value)
   WHERE jsonb_typeof(a.value) IS DISTINCT FROM 'object'
      OR (SELECT count(*) FROM jsonb_object_keys(a.value)) <> 2
      OR char_length(coalesce(a.value->>'source', '')) NOT BETWEEN 1 AND 255
      OR char_length(coalesce(a.value->>'sessionId', '')) NOT BETWEEN 1 AND 255;
  IF v_count > 0 OR v_audience IS DISTINCT FROM (
       SELECT jsonb_agg(DISTINCT_SORTED.value ORDER BY DISTINCT_SORTED.source COLLATE "C", DISTINCT_SORTED.session_id COLLATE "C")
         FROM (SELECT DISTINCT a.value, a.value->>'source' AS source, a.value->>'sessionId' AS session_id
                 FROM jsonb_array_elements(v_audience) AS a(value)) AS DISTINCT_SORTED)
     OR EXISTS (SELECT 1 FROM jsonb_array_elements(v_inputs) AS i(value)
                 WHERE NOT v_audience @> jsonb_build_array(jsonb_build_object(
                         'source', i.value->>'source', 'sessionId', i.value->>'sessionId'))
                    OR coalesce(i.value->>'summarySha256', '') !~ '^[0-9a-f]{64}$'
                    OR (i.value->>'summaryVersion') IS NULL) THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'work group label write: invalid audience';
  END IF;
  IF v_outcome = 'labelled' THEN
    IF v_title IS NULL OR v_summary IS NULL OR char_length(v_title) NOT BETWEEN 3 AND 80
       OR char_length(v_summary) NOT BETWEEN 20 AND 600
       OR v_title ~ '[[:cntrl:]]' OR v_summary ~ '[[:cntrl:]]'
       OR starts_with(lower(regexp_replace(v_summary, '\s+', ' ', 'g')), lower(regexp_replace(btrim(v_title), '\s+', ' ', 'g')))
       OR jsonb_array_length(v_inputs) < 1
       OR NOT EXISTS (SELECT 1 FROM sessions.work_group_label_reservations AS r
                       WHERE r.request_id = p_label->>'requestId' AND r.org_id = p_org_id
                         AND r.workspace_id = p_workspace_id AND r.group_id = p_label->>'groupId'
                         AND r.audience_hash = p_label->>'audienceHash'
                         AND r.inputs_fingerprint = p_label->>'inputsFingerprint' AND r.status = 'settled') THEN
      RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'work group label write: invalid labelled row';
    END IF;
  ELSIF v_outcome IN ('model_failed', 'unsafe_output') THEN
    IF v_title IS NOT NULL OR v_summary IS NOT NULL
       OR NOT EXISTS (SELECT 1 FROM sessions.work_group_label_reservations AS r
                       WHERE r.request_id = p_label->>'requestId' AND r.org_id = p_org_id
                         AND r.workspace_id = p_workspace_id AND r.group_id = p_label->>'groupId'
                         AND r.audience_hash = p_label->>'audienceHash' AND r.status <> 'reserved') THEN
      RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'work group label write: invalid failure row';
    END IF;
  ELSIF v_title IS NOT NULL OR v_summary IS NOT NULL THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'work group label write: invalid fallback row';
  END IF;
  IF jsonb_typeof(v_state) IS DISTINCT FROM 'array' OR jsonb_array_length(v_state) <> jsonb_array_length(v_audience)
     OR EXISTS (SELECT 1 FROM jsonb_array_elements(v_audience) AS a(value)
                 WHERE NOT EXISTS (SELECT 1 FROM jsonb_array_elements(v_state) AS m(value)
                                    WHERE m.value->>'source' = a.value->>'source'
                                      AND m.value->>'sessionId' = a.value->>'sessionId'
                                      AND jsonb_typeof(m.value->'viewers') = 'array')) THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'work group label write: invalid member state';
  END IF;

  PERFORM pg_advisory_xact_lock(hashtextextended('sessions.work_group_labels:' || p_org_id || chr(31) || p_workspace_id, 0));
  BEGIN
    PERFORM 1 FROM sessions.session_directory AS d
      JOIN jsonb_array_elements(v_audience) AS a(value)
        ON d.harness = a.value->>'source' AND d.session_id = a.value->>'sessionId'
     WHERE d.org_id = p_org_id AND d.workspace_id = p_workspace_id
       FOR SHARE OF d NOWAIT;
    PERFORM 1 FROM sessions.session_directory_users AS u
      JOIN jsonb_array_elements(v_audience) AS a(value)
        ON u.harness = a.value->>'source' AND u.session_id = a.value->>'sessionId'
     WHERE u.org_id = p_org_id AND u.workspace_id = p_workspace_id
       FOR SHARE OF u NOWAIT;
  EXCEPTION WHEN lock_not_available THEN
    RETURN false;
  END;
  -- Any label that still names an erased or deleted session goes now (the erase triggers normally removed it first).
  DELETE FROM sessions.work_group_labels AS l
   WHERE l.org_id = p_org_id AND l.workspace_id = p_workspace_id
     AND EXISTS (SELECT 1 FROM jsonb_array_elements(l.audience) AS a(value)
                  WHERE NOT EXISTS (SELECT 1 FROM sessions.session_directory AS d
                                     WHERE d.org_id = l.org_id AND d.workspace_id = l.workspace_id
                                       AND d.harness = a.value->>'source' AND d.session_id = a.value->>'sessionId'
                                       AND d.deleted_at IS NULL));
  IF EXISTS (
    SELECT 1 FROM jsonb_array_elements(v_state) AS m(value)
      LEFT JOIN sessions.session_directory AS d
        ON d.org_id = p_org_id AND d.workspace_id = p_workspace_id AND d.harness = m.value->>'source'
       AND d.session_id = m.value->>'sessionId' AND d.deleted_at IS NULL
     WHERE d.session_id IS NULL
        OR coalesce((SELECT jsonb_agg(u.user_id ORDER BY u.user_id COLLATE "C")
                       FROM sessions.session_directory_users AS u
                      WHERE u.org_id = d.org_id AND u.workspace_id = d.workspace_id
                        AND u.harness = d.harness AND u.session_id = d.session_id), '[]'::jsonb)
           IS DISTINCT FROM m.value->'viewers'
        OR (CASE WHEN d.short_summary_scrub_ruleset IS NOT NULL
                 THEN to_char(d.short_summary_generated_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') END)
           IS DISTINCT FROM m.value->>'summaryVersion'
        OR (CASE WHEN d.short_summary_scrub_ruleset IS NOT NULL
                 THEN encode(sha256(convert_to(d.short_summary, 'UTF8')), 'hex') END)
           IS DISTINCT FROM m.value->>'summarySha256') THEN
    RETURN false;
  END IF;
  -- Snapshot fence: the group still exists in the newest unexpired snapshot and still contains the whole audience
  -- (an erase drops the snapshots that named the session, so a late write after erasure refuses here too).
  IF NOT EXISTS (
    SELECT 1 FROM (SELECT s.snapshot_id FROM sessions.work_group_snapshots AS s
                    WHERE s.org_id = p_org_id AND s.workspace_id = p_workspace_id AND s.expires_at > statement_timestamp()
                    ORDER BY s.as_of DESC, s.created_at DESC, s.snapshot_id DESC LIMIT 1) AS latest
     WHERE NOT EXISTS (
       SELECT 1 FROM jsonb_array_elements(v_audience) AS a(value)
        WHERE NOT EXISTS (SELECT 1 FROM sessions.work_group_members AS wm
                           WHERE wm.org_id = p_org_id AND wm.workspace_id = p_workspace_id
                             AND wm.snapshot_id = latest.snapshot_id AND wm.group_id = p_label->>'groupId'
                             AND wm.source = a.value->>'source' AND wm.session_id = a.value->>'sessionId')
          AND NOT EXISTS (SELECT 1 FROM sessions.work_group_snapshot_semantic_members AS sm
                           WHERE sm.org_id = p_org_id AND sm.workspace_id = p_workspace_id
                             AND sm.snapshot_id = latest.snapshot_id AND sm.group_id = p_label->>'groupId'
                             AND sm.source = a.value->>'source' AND sm.session_id = a.value->>'sessionId'))) THEN
    RETURN false;
  END IF;
  -- Control fence: both controls still on, and no control change since the capture (a disable during the call,
  -- even if re-enabled before the response, changes the generation).
  IF coalesce(p_label->>'controlGeneration', '') IS DISTINCT FROM
       sessions.work_group_label_control_generation_v1(p_org_id, p_workspace_id)
     OR (SELECT count(*) FROM sessions.session_intel_controls_v1(p_org_id, p_workspace_id) AS c
          WHERE c.feature IN ('work_groups', 'work_group_labels') AND c.enabled) <> 2 THEN
    RETURN false;
  END IF;
  INSERT INTO sessions.work_group_label_generations AS g (org_id, workspace_id, label_generation)
  VALUES (p_org_id, p_workspace_id, 1)
  ON CONFLICT (org_id, workspace_id) DO UPDATE SET label_generation = g.label_generation + 1;

  INSERT INTO sessions.work_group_labels AS l
    (org_id, workspace_id, group_id, audience_hash, audience, input_versions, inputs_fingerprint, outcome,
     title, summary, model, prompt_version, schema_version, scrub_ruleset, scrub_version, request_id,
     control_generation, generated_at, expires_at)
  VALUES (p_org_id, p_workspace_id, p_label->>'groupId', p_label->>'audienceHash', v_audience, v_inputs,
          p_label->>'inputsFingerprint', v_outcome, v_title, v_summary,
          CASE WHEN v_outcome = 'labelled' THEN p_label->>'model' END,
          CASE WHEN v_outcome = 'labelled' THEN p_label->>'promptVersion' END,
          CASE WHEN v_outcome = 'labelled' THEN p_label->>'schemaVersion' END,
          CASE WHEN v_outcome = 'labelled' THEN p_label->>'scrubRuleset' END,
          CASE WHEN v_outcome = 'labelled' THEN (p_label->>'scrubVersion')::smallint END,
          p_label->>'requestId', p_label->>'controlGeneration',
          statement_timestamp(), statement_timestamp() + interval '24 hours')
  ON CONFLICT (org_id, workspace_id, group_id, audience_hash) DO UPDATE
     SET audience = EXCLUDED.audience, input_versions = EXCLUDED.input_versions,
         inputs_fingerprint = EXCLUDED.inputs_fingerprint, outcome = EXCLUDED.outcome,
         title = EXCLUDED.title, summary = EXCLUDED.summary, model = EXCLUDED.model,
         prompt_version = EXCLUDED.prompt_version, schema_version = EXCLUDED.schema_version,
         scrub_ruleset = EXCLUDED.scrub_ruleset, scrub_version = EXCLUDED.scrub_version,
         request_id = EXCLUDED.request_id, control_generation = EXCLUDED.control_generation,
         generated_at = EXCLUDED.generated_at, expires_at = EXCLUDED.expires_at
   WHERE NOT (l.outcome = 'labelled' AND l.expires_at > statement_timestamp() AND EXCLUDED.outcome <> 'labelled');
  RETURN FOUND;
END
$write$;

-- Owner-only body of the v2 publish: the unchanged v1 publish, then structural validation and storage of semantic
-- groups, then (only while the labels control is on) the frozen label copies for this snapshot. No role may call it:
-- semantic input reaches it only through a future option-3 entry point with its own control and fences.
CREATE FUNCTION sessions.work_groups_publish_semantic_v1(p_org_id text, p_workspace_id text, p_page jsonb, p_semantic jsonb)
RETURNS text
LANGUAGE plpgsql VOLATILE SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp AS $publish_semantic$
DECLARE
  v_snapshot text;
  v_group jsonb;
  v_members jsonb;
  v_expires timestamptz;
  v_labels boolean;
BEGIN
  IF jsonb_typeof(p_semantic) IS DISTINCT FROM 'array' OR jsonb_array_length(p_semantic) > 100 THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'work groups publisher v2: invalid semantic groups';
  END IF;
  -- Derived rows (semantic snapshot rows, frozen label copies) are written under the erase key and bump the
  -- generation, so an older erasing snapshot cannot commit past them (see work_group_label_generations).
  PERFORM pg_advisory_xact_lock(hashtextextended('sessions.work_group_labels:' || p_org_id || chr(31) || p_workspace_id, 0));
  INSERT INTO sessions.work_group_label_generations AS g (org_id, workspace_id, label_generation)
  VALUES (p_org_id, p_workspace_id, 1)
  ON CONFLICT (org_id, workspace_id) DO UPDATE SET label_generation = g.label_generation + 1;
  v_snapshot := sessions.work_groups_publish_v1(p_org_id, p_workspace_id, p_page);

  FOR v_group IN SELECT value FROM jsonb_array_elements(p_semantic) LOOP
    v_members := v_group->'members';
    IF jsonb_typeof(v_group) IS DISTINCT FROM 'object'
       OR v_group->>'kind' IS DISTINCT FROM 'semantic'
       OR coalesce(v_group->>'id', '') !~ '^wg_semantic_[A-Za-z0-9_-]{1,200}$'
       OR v_group ? 'summary' OR v_group ?| ARRAY['title', 'titleSource', 'generatedSummary', 'generation', 'labelFallback']
       OR jsonb_typeof(v_members) IS DISTINCT FROM 'array'
       OR jsonb_array_length(v_members) NOT BETWEEN 2 AND 12
       OR (v_group->>'memberCount') IS DISTINCT FROM jsonb_array_length(v_members)::text
       OR jsonb_typeof(v_group->'evidence') IS DISTINCT FROM 'array' OR jsonb_array_length(v_group->'evidence') < 1
       OR jsonb_typeof(v_group->'freshness') IS DISTINCT FROM 'object'
       OR EXISTS (SELECT 1 FROM jsonb_array_elements(v_members) AS m(value)
                   WHERE m.value->>'membershipOrigin' IS DISTINCT FROM 'semantic'
                      OR char_length(coalesce(m.value#>>'{session,source}', '')) NOT BETWEEN 1 AND 255
                      OR char_length(coalesce(m.value#>>'{session,sessionId}', '')) NOT BETWEEN 1 AND 255)
       OR (SELECT count(DISTINCT m.value->'session') FROM jsonb_array_elements(v_members) AS m(value))
            <> jsonb_array_length(v_members)
       OR EXISTS (SELECT 1 FROM jsonb_array_elements(v_group->'evidence') AS e(value)
                   WHERE e.value->>'kind' IS DISTINCT FROM 'recorded_summary'
                      OR NOT EXISTS (SELECT 1 FROM jsonb_array_elements(v_members) AS m(value)
                                      WHERE m.value->'session' = e.value->'session'))
       OR EXISTS (SELECT 1 FROM sessions.work_groups AS g
                   WHERE g.org_id = p_org_id AND g.workspace_id = p_workspace_id
                     AND g.snapshot_id = v_snapshot AND g.group_id = v_group->>'id') THEN
      RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'work groups publisher v2: invalid semantic group';
    END IF;
    BEGIN
      v_expires := (v_group#>>'{freshness,expiresAt}')::timestamptz;
    EXCEPTION WHEN invalid_datetime_format OR datetime_field_overflow THEN
      RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'work groups publisher v2: invalid semantic freshness';
    END;
    IF v_expires IS NULL THEN
      RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'work groups publisher v2: invalid semantic freshness';
    END IF;
    INSERT INTO sessions.work_group_snapshot_semantic_groups (org_id, workspace_id, snapshot_id, group_id, expires_at, body)
    VALUES (p_org_id, p_workspace_id, v_snapshot, v_group->>'id', v_expires, v_group);
    INSERT INTO sessions.work_group_snapshot_semantic_members (org_id, workspace_id, snapshot_id, group_id, source, session_id)
    SELECT p_org_id, p_workspace_id, v_snapshot, v_group->>'id', m.value#>>'{session,source}', m.value#>>'{session,sessionId}'
      FROM jsonb_array_elements(v_members) AS m(value);
  END LOOP;

  SELECT coalesce(bool_or(c.enabled), false) INTO v_labels
    FROM sessions.session_intel_controls_v1(p_org_id, p_workspace_id) AS c WHERE c.feature = 'work_group_labels';
  IF v_labels THEN
    INSERT INTO sessions.work_group_snapshot_labels
      (org_id, workspace_id, snapshot_id, group_id, audience_hash, audience, outcome, title, summary, model,
       prompt_version, schema_version, inputs_fingerprint, input_member_count, control_generation,
       generated_at, expires_at, state)
    SELECT l.org_id, l.workspace_id, v_snapshot, l.group_id, l.audience_hash, l.audience, l.outcome, l.title, l.summary,
           l.model, l.prompt_version, l.schema_version, l.inputs_fingerprint, jsonb_array_length(l.input_versions),
           l.control_generation, l.generated_at, l.expires_at,
           CASE WHEN EXISTS (
             SELECT 1 FROM jsonb_array_elements(l.input_versions) AS i(value)
              WHERE NOT EXISTS (
                SELECT 1 FROM sessions.session_directory AS d
                 WHERE d.org_id = l.org_id AND d.workspace_id = l.workspace_id
                   AND d.harness = i.value->>'source' AND d.session_id = i.value->>'sessionId'
                   AND d.deleted_at IS NULL AND d.short_summary_scrub_ruleset IS NOT NULL
                   AND d.short_summary_generated_at = (i.value->>'summaryVersion')::timestamptz
                   AND encode(sha256(convert_to(d.short_summary, 'UTF8')), 'hex') = i.value->>'summarySha256'))
             THEN 'stale' ELSE 'fresh' END
      FROM sessions.work_group_labels AS l
      JOIN LATERAL (
        SELECT coalesce(jsonb_agg(m.body->'session'), '[]'::jsonb) AS members, false AS semantic
          FROM sessions.work_group_members AS m
         WHERE m.org_id = l.org_id AND m.workspace_id = l.workspace_id AND m.snapshot_id = v_snapshot
           AND m.group_id = l.group_id
        HAVING count(*) > 0
        UNION ALL
        SELECT jsonb_agg(jsonb_build_object('source', sm.source, 'sessionId', sm.session_id)
                         ORDER BY sm.source COLLATE "C", sm.session_id COLLATE "C"), true
          FROM sessions.work_group_snapshot_semantic_members AS sm
         WHERE sm.org_id = l.org_id AND sm.workspace_id = l.workspace_id AND sm.snapshot_id = v_snapshot
           AND sm.group_id = l.group_id
        HAVING count(*) > 0
      ) AS g ON true
     WHERE l.org_id = p_org_id AND l.workspace_id = p_workspace_id AND l.expires_at > statement_timestamp()
       AND l.control_generation = sessions.work_group_label_control_generation_v1(p_org_id, p_workspace_id)
       AND CASE WHEN g.semantic THEN l.audience = g.members ELSE g.members @> l.audience END;
  END IF;
  RETURN v_snapshot;
END
$publish_semantic$;

-- The production v2 publisher (service_role). Until option 3 ships its control and audience/generation fences, any
-- semantic input is refused here, so no semantic row can be written through a granted path.
CREATE FUNCTION sessions.work_groups_publish_v2(p_org_id text, p_workspace_id text, p_page jsonb, p_semantic jsonb)
RETURNS text
LANGUAGE plpgsql VOLATILE SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp AS $publish_two$
BEGIN
  IF jsonb_typeof(p_semantic) IS DISTINCT FROM 'array' OR jsonb_array_length(p_semantic) <> 0 THEN
    RAISE EXCEPTION USING ERRCODE = '0A000',
      MESSAGE = 'work groups publisher v2: semantic groups are refused until option 3 ships its control and fences';
  END IF;
  RETURN sessions.work_groups_publish_semantic_v1(p_org_id, p_workspace_id, p_page, '[]'::jsonb);
END
$publish_two$;

-- v2 page: the unchanged v1 page for exact groups, merged by id with semantic groups the viewer can see in full,
-- then labels whose audience equals the viewer's visible member set. A semantic group with any hidden or deleted
-- member is omitted with every derived field; it is never filtered or recomputed.
CREATE FUNCTION sessions.work_groups_page_v2(
  p_org_id text, p_workspace_id text, p_viewer text,
  p_snapshot_id text, p_after_group_id text, p_limit integer
)
RETURNS TABLE (
  snapshot_id text, as_of timestamptz, authorization_revision text,
  source_coverage jsonb, groups jsonb, has_more boolean, labels_state text
)
LANGUAGE plpgsql STABLE SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp AS $page_two$
#variable_conflict use_column
DECLARE
  v record;
  v_labels boolean;
  v_semantic jsonb;
  v_semantic_all jsonb;
  v_merged jsonb;
  v_out jsonb := '[]'::jsonb;
  v_group jsonb;
  v_visible jsonb;
  v_found boolean;
  v_label sessions.work_group_snapshot_labels%ROWTYPE;
  v_reason text;
  v_owner_title text;
  v_ts constant text := 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"';
  v_control text;
BEGIN
  SELECT * INTO v FROM sessions.work_groups_page_v1(p_org_id, p_workspace_id, p_viewer, p_snapshot_id, p_after_group_id, p_limit);
  IF NOT FOUND OR v.snapshot_id IS NULL THEN RETURN; END IF;

  SELECT coalesce(bool_or(c.enabled), false) INTO v_labels
    FROM sessions.session_intel_controls_v1(p_org_id, p_workspace_id) AS c WHERE c.feature = 'work_group_labels';
  v_control := sessions.work_group_label_control_generation_v1(p_org_id, p_workspace_id);

  -- Every semantic group this viewer may see in this snapshot, independent of the cursor and page size: the revision
  -- binds the whole authorized traversal, so an unchanged page 2 validates and any revocation or expiry does not.
  SELECT coalesce(jsonb_agg(jsonb_build_object('id', x.group_id, 'body', x.body) ORDER BY x.group_id COLLATE "C"), '[]'::jsonb)
    INTO v_semantic_all
    FROM (
      SELECT sg.group_id, sg.body FROM sessions.work_group_snapshot_semantic_groups AS sg
       WHERE sg.org_id = p_org_id AND sg.workspace_id = p_workspace_id AND sg.snapshot_id = v.snapshot_id
         AND sg.expires_at > statement_timestamp()
         AND NOT EXISTS (
           SELECT 1 FROM sessions.work_group_snapshot_semantic_members AS sm
            WHERE sm.org_id = sg.org_id AND sm.workspace_id = sg.workspace_id
              AND sm.snapshot_id = sg.snapshot_id AND sm.group_id = sg.group_id
              AND NOT EXISTS (
                SELECT 1 FROM sessions.session_directory AS d
                  JOIN sessions.session_directory_users AS u
                    ON u.org_id = d.org_id AND u.workspace_id = d.workspace_id AND u.harness = d.harness
                   AND u.session_id = d.session_id AND u.user_id = p_viewer
                 WHERE d.org_id = sm.org_id AND d.workspace_id = sm.workspace_id AND d.harness = sm.source
                   AND d.session_id = sm.session_id AND d.deleted_at IS NULL))) AS x;
  SELECT coalesce(jsonb_agg(s.value->'body' ORDER BY s.value->>'id' COLLATE "C"), '[]'::jsonb) INTO v_semantic
    FROM (SELECT t.value FROM jsonb_array_elements(v_semantic_all) AS t(value)
           WHERE p_after_group_id IS NULL OR t.value->>'id' COLLATE "C" > p_after_group_id COLLATE "C"
           ORDER BY t.value->>'id' COLLATE "C" LIMIT p_limit + 1) AS s;

  SELECT coalesce(jsonb_agg(e.value ORDER BY e.value->>'id' COLLATE "C"), '[]'::jsonb) INTO v_merged
    FROM (SELECT value FROM jsonb_array_elements(v.groups)
          UNION ALL SELECT value FROM jsonb_array_elements(v_semantic)) AS e;

  FOR v_group IN SELECT t.value FROM jsonb_array_elements(v_merged) WITH ORDINALITY AS t(value, n)
                  WHERE t.n <= p_limit ORDER BY t.n LOOP
    -- v2 names each exact member's membership origin from the evidence that proves it.
    IF v_group->>'kind' = 'explicit' THEN
      v_group := jsonb_set(v_group, '{members}', (
        SELECT coalesce(jsonb_agg(CASE m.value#>>'{membershipEvidence,0,kind}'
                                    WHEN 'spawn' THEN m.value || '{"membershipOrigin":"spawn"}'::jsonb
                                    WHEN 'declaration' THEN m.value || '{"membershipOrigin":"task_title"}'::jsonb
                                    ELSE m.value END ORDER BY m.n), '[]'::jsonb)
          FROM jsonb_array_elements(v_group->'members') WITH ORDINALITY AS m(value, n)));
    END IF;
    -- Labels are derived from the viewer's own visible audience alone: whether any other audience has a label row is
    -- never observable. With labels on, a group without model text for this audience gets the deterministic fallback.
    IF v_labels THEN
      BEGIN
        SELECT coalesce(jsonb_agg(m.value->'session' ORDER BY m.value#>>'{session,source}' COLLATE "C",
                                  m.value#>>'{session,sessionId}' COLLATE "C"), '[]'::jsonb)
          INTO v_visible FROM jsonb_array_elements(v_group->'members') AS m(value);
        SELECT * INTO v_label FROM sessions.work_group_snapshot_labels AS l
         WHERE l.org_id = p_org_id AND l.workspace_id = p_workspace_id AND l.snapshot_id = v.snapshot_id
           AND l.group_id = v_group->>'id' AND l.audience = v_visible AND l.control_generation = v_control;
        v_found := FOUND;
        IF v_found AND v_label.outcome = 'labelled' AND v_label.expires_at > statement_timestamp() THEN
          v_group := v_group || jsonb_build_object(
            'title', v_label.title, 'titleSource', 'model',
            'generatedSummary', jsonb_build_object('text', v_label.summary),
            'generation', jsonb_build_object(
              'model', v_label.model, 'promptVersion', v_label.prompt_version, 'schemaVersion', v_label.schema_version,
              'inputsFingerprint', v_label.inputs_fingerprint, 'inputMemberCount', v_label.input_member_count,
              'generatedAt', to_char(v_label.generated_at AT TIME ZONE 'UTC', v_ts),
              'expiresAt', to_char(v_label.expires_at AT TIME ZONE 'UTC', v_ts),
              'state', v_label.state));
        ELSE
          v_reason := CASE WHEN NOT v_found THEN 'pending'
                           WHEN v_label.outcome <> 'labelled' THEN v_label.outcome
                           ELSE 'expired' END;
          IF v_group->>'kind' = 'explicit' THEN
            IF jsonb_typeof(v_group->'summary') = 'string' AND char_length(v_group->>'summary') BETWEEN 1 AND 80 THEN
              v_group := v_group || jsonb_build_object('title', v_group->>'summary', 'titleSource', 'task_title');
            ELSIF jsonb_typeof(v_group->'ownerSessions') = 'array' AND jsonb_array_length(v_group->'ownerSessions') > 0 THEN
              SELECT d.task_title INTO v_owner_title FROM sessions.session_directory AS d
               WHERE d.org_id = p_org_id AND d.workspace_id = p_workspace_id
                 AND d.harness = v_group#>>'{ownerSessions,0,source}'
                 AND d.session_id = v_group#>>'{ownerSessions,0,sessionId}' AND d.deleted_at IS NULL;
              IF v_owner_title IS NOT NULL AND char_length(v_owner_title) BETWEEN 1 AND 80
                 AND v_owner_title !~ '[[:cntrl:]]' THEN
                v_group := v_group || jsonb_build_object('title', v_owner_title, 'titleSource', 'spawn_root');
              END IF;
            END IF;
          END IF;
          v_group := v_group || jsonb_build_object('labelFallback', v_reason);
        END IF;
      END;
    END IF;
    v_out := v_out || jsonb_build_array(v_group);
  END LOOP;

  RETURN QUERY SELECT v.snapshot_id, v.as_of,
    'wg2:' || encode(sha256(convert_to(v.authorization_revision || '|' ||
      (SELECT coalesce(jsonb_agg(s.value->>'id' ORDER BY s.value->>'id' COLLATE "C"), '[]'::jsonb)::text
         FROM jsonb_array_elements(v_semantic_all) AS s(value)) || '|' ||
      CASE WHEN v_labels THEN 'on' ELSE 'off' END, 'UTF8')), 'hex'),
    v.source_coverage, v_out,
    v.has_more OR jsonb_array_length(v_merged) > p_limit,
    CASE WHEN v_labels THEN 'on' ELSE 'off' END;
END
$page_two$;

-- Label-side erasure, owner-only. Deletes every label, frozen label copy and published semantic snapshot that names
-- the session. Called by the triggers below inside the erasing transaction; also callable by an owned erase path
-- that bypasses row triggers.
CREATE FUNCTION sessions.work_group_labels_erase_session_v1(
  p_org_id text, p_workspace_id text, p_source text, p_session_id text
)
RETURNS void
LANGUAGE plpgsql VOLATILE SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp AS $erase_session$
DECLARE
  v_member jsonb := jsonb_build_array(jsonb_build_object('source', p_source, 'sessionId', p_session_id));
BEGIN
  -- The same key the label writer and the publisher hold: a write either commits first (and its row is deleted here)
  -- or runs after this erase and refuses. The generation upsert detects a write committed after this transaction's
  -- snapshot: under REPEATABLE READ or SERIALIZABLE it raises 40001 and the whole erase retries in a fresh transaction,
  -- so the DELETEs below never run against a snapshot that misses committed derived rows.
  PERFORM pg_advisory_xact_lock(hashtextextended('sessions.work_group_labels:' || p_org_id || chr(31) || p_workspace_id, 0));
  INSERT INTO sessions.work_group_label_generations AS g (org_id, workspace_id, erase_generation)
  VALUES (p_org_id, p_workspace_id, 1)
  ON CONFLICT (org_id, workspace_id) DO UPDATE SET erase_generation = g.erase_generation + 1;
  DELETE FROM sessions.work_group_labels AS l
   WHERE l.org_id = p_org_id AND l.workspace_id = p_workspace_id AND l.audience @> v_member;
  DELETE FROM sessions.work_group_snapshot_labels AS l
   WHERE l.org_id = p_org_id AND l.workspace_id = p_workspace_id AND l.audience @> v_member;
  DELETE FROM sessions.work_group_snapshots AS s
   WHERE s.org_id = p_org_id AND s.workspace_id = p_workspace_id
     AND EXISTS (SELECT 1 FROM sessions.work_group_snapshot_semantic_members AS sm
                  WHERE sm.org_id = s.org_id AND sm.workspace_id = s.workspace_id AND sm.snapshot_id = s.snapshot_id
                    AND sm.source = p_source AND sm.session_id = p_session_id);
END
$erase_session$;

CREATE FUNCTION sessions.work_group_labels_erase_directory_v1()
RETURNS trigger LANGUAGE plpgsql VOLATILE SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp AS $erase$
BEGIN
  IF TG_TABLE_NAME = 'session_directory' AND TG_OP = 'UPDATE' THEN
    IF NOT ((NEW.deleted_at IS NOT NULL AND OLD.deleted_at IS NULL)
            OR (NEW.short_summary IS NULL AND OLD.short_summary IS NOT NULL)) THEN
      RETURN NULL;
    END IF;
  END IF;
  PERFORM sessions.work_group_labels_erase_session_v1(OLD.org_id, OLD.workspace_id, OLD.harness, OLD.session_id);
  RETURN NULL;
END
$erase$;

CREATE TRIGGER work_group_labels_erase_session
  AFTER DELETE OR UPDATE OF deleted_at, short_summary ON sessions.session_directory
  FOR EACH ROW EXECUTE FUNCTION sessions.work_group_labels_erase_directory_v1();
CREATE TRIGGER work_group_labels_erase_user
  AFTER DELETE ON sessions.session_directory_users
  FOR EACH ROW EXECUTE FUNCTION sessions.work_group_labels_erase_directory_v1();

REVOKE ALL ON FUNCTION sessions.work_group_label_inputs_v1(text,text,integer),
  sessions.work_group_label_fence_v1(text,text,text,jsonb),
  sessions.work_group_label_reserve_v1(text,text,jsonb),
  sessions.work_group_label_settle_v1(text,text,text,text,jsonb,text),
  sessions.work_group_label_reconcile_v1(text,text,integer),
  sessions.work_group_label_unknowns_v1(text,text,integer),
  sessions.work_group_label_control_generation_v1(text,text),
  sessions.work_group_labels_write_v1(text,text,jsonb),
  sessions.work_groups_publish_semantic_v1(text,text,jsonb,jsonb),
  sessions.work_groups_publish_v2(text,text,jsonb,jsonb),
  sessions.work_groups_page_v2(text,text,text,text,text,integer),
  sessions.work_group_labels_erase_session_v1(text,text,text,text),
  sessions.work_group_labels_erase_directory_v1()
  FROM PUBLIC, anon, authenticated, service_role, bulls96_read_api,
    search_consumer_runtime, bulls96_session_ingest, bulls96_session_ingest_seeder;
GRANT EXECUTE ON FUNCTION sessions.work_group_label_inputs_v1(text,text,integer) TO service_role;
GRANT EXECUTE ON FUNCTION sessions.work_group_label_fence_v1(text,text,text,jsonb) TO service_role;
GRANT EXECUTE ON FUNCTION sessions.work_group_label_reserve_v1(text,text,jsonb) TO service_role;
GRANT EXECUTE ON FUNCTION sessions.work_group_label_settle_v1(text,text,text,text,jsonb,text) TO service_role;
GRANT EXECUTE ON FUNCTION sessions.work_group_label_reconcile_v1(text,text,integer) TO service_role;
GRANT EXECUTE ON FUNCTION sessions.work_group_label_unknowns_v1(text,text,integer) TO service_role;
GRANT EXECUTE ON FUNCTION sessions.work_group_labels_write_v1(text,text,jsonb) TO service_role;
GRANT EXECUTE ON FUNCTION sessions.work_groups_publish_v2(text,text,jsonb,jsonb) TO service_role;
GRANT EXECUTE ON FUNCTION sessions.work_groups_page_v2(text,text,text,text,text,integer) TO bulls96_read_api;
