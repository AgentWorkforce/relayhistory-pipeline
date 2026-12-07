-- Frozen work-group snapshots, the v1 publisher/reader boundary, spawn-event
-- provenance on directory edges, and the default-deny M3-1 work_groups control.
-- Code only: applying this migration to any real database requires a separate
-- owner approval.

ALTER TABLE sessions.session_directory_relationships
  ADD COLUMN relationship_kind text,
  ADD COLUMN evidence_kind text,
  ADD COLUMN evidence_event_id text,
  ADD COLUMN evidence_observed_at timestamptz,
  ADD CONSTRAINT session_directory_relationships_relationship_kind_check
    CHECK (relationship_kind IS NULL OR char_length(relationship_kind) BETWEEN 1 AND 64),
  ADD CONSTRAINT session_directory_relationships_evidence_kind_check
    CHECK (evidence_kind IS NULL OR char_length(evidence_kind) BETWEEN 1 AND 64),
  ADD CONSTRAINT session_directory_relationships_evidence_event_id_check
    CHECK (evidence_event_id IS NULL OR char_length(evidence_event_id) BETWEEN 1 AND 2048),
  ADD CONSTRAINT session_directory_relationships_evidence_pair_check
    CHECK ((evidence_event_id IS NULL) = (evidence_observed_at IS NULL));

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

CREATE TABLE sessions.work_group_snapshots (
  org_id text NOT NULL CHECK (char_length(org_id) BETWEEN 1 AND 512),
  workspace_id text NOT NULL CHECK (char_length(workspace_id) BETWEEN 1 AND 512),
  snapshot_id text NOT NULL CHECK (char_length(snapshot_id) BETWEEN 1 AND 255),
  as_of timestamptz NOT NULL,
  source_coverage jsonb NOT NULL CHECK (jsonb_typeof(source_coverage) = 'array'),
  created_at timestamptz NOT NULL DEFAULT now(),
  expires_at timestamptz NOT NULL,
  PRIMARY KEY (org_id, workspace_id, snapshot_id)
);
CREATE INDEX work_group_snapshots_latest_idx
  ON sessions.work_group_snapshots (org_id, workspace_id, as_of DESC, created_at DESC, snapshot_id DESC);

CREATE TABLE sessions.work_groups (
  org_id text NOT NULL,
  workspace_id text NOT NULL,
  snapshot_id text NOT NULL,
  group_id text NOT NULL CHECK (char_length(group_id) BETWEEN 1 AND 512),
  group_order integer NOT NULL CHECK (group_order >= 1),
  kind text NOT NULL CHECK (kind IN ('explicit', 'suggested')),
  summary text,
  state text NOT NULL CHECK (state IN ('open', 'completed', 'unknown')),
  outcome jsonb NOT NULL CHECK (jsonb_typeof(outcome) = 'object'),
  body jsonb NOT NULL CHECK (jsonb_typeof(body) = 'object'),
  PRIMARY KEY (org_id, workspace_id, snapshot_id, group_id),
  UNIQUE (org_id, workspace_id, snapshot_id, group_order),
  FOREIGN KEY (org_id, workspace_id, snapshot_id)
    REFERENCES sessions.work_group_snapshots (org_id, workspace_id, snapshot_id) ON DELETE CASCADE
);

CREATE TABLE sessions.work_group_members (
  org_id text NOT NULL,
  workspace_id text NOT NULL,
  snapshot_id text NOT NULL,
  group_id text NOT NULL,
  member_order integer NOT NULL CHECK (member_order >= 1),
  source text NOT NULL CHECK (char_length(source) BETWEEN 1 AND 255),
  session_id text NOT NULL CHECK (char_length(session_id) BETWEEN 1 AND 255),
  body jsonb NOT NULL CHECK (jsonb_typeof(body) = 'object'),
  PRIMARY KEY (org_id, workspace_id, snapshot_id, group_id, source, session_id),
  UNIQUE (org_id, workspace_id, snapshot_id, group_id, member_order),
  FOREIGN KEY (org_id, workspace_id, snapshot_id, group_id)
    REFERENCES sessions.work_groups (org_id, workspace_id, snapshot_id, group_id) ON DELETE CASCADE
);
CREATE INDEX work_group_members_session_idx
  ON sessions.work_group_members (org_id, workspace_id, source, session_id, snapshot_id);

CREATE TABLE sessions.work_group_edges (
  org_id text NOT NULL,
  workspace_id text NOT NULL,
  snapshot_id text NOT NULL,
  group_id text NOT NULL,
  edge_order integer NOT NULL CHECK (edge_order >= 1),
  from_source text NOT NULL CHECK (char_length(from_source) BETWEEN 1 AND 255),
  from_session_id text NOT NULL CHECK (char_length(from_session_id) BETWEEN 1 AND 255),
  to_source text CHECK (to_source IS NULL OR char_length(to_source) BETWEEN 1 AND 255),
  to_session_id text CHECK (to_session_id IS NULL OR char_length(to_session_id) BETWEEN 1 AND 255),
  body jsonb NOT NULL CHECK (jsonb_typeof(body) = 'object'),
  PRIMARY KEY (org_id, workspace_id, snapshot_id, group_id, edge_order),
  CHECK ((to_source IS NULL) = (to_session_id IS NULL)),
  FOREIGN KEY (org_id, workspace_id, snapshot_id, group_id)
    REFERENCES sessions.work_groups (org_id, workspace_id, snapshot_id, group_id) ON DELETE CASCADE
);

CREATE TABLE sessions.work_group_prs (
  org_id text NOT NULL,
  workspace_id text NOT NULL,
  snapshot_id text NOT NULL,
  group_id text NOT NULL,
  pr_order integer NOT NULL CHECK (pr_order >= 1),
  repository text NOT NULL CHECK (char_length(repository) BETWEEN 1 AND 2048),
  number integer NOT NULL CHECK (number >= 1),
  body jsonb NOT NULL CHECK (jsonb_typeof(body) = 'object'),
  PRIMARY KEY (org_id, workspace_id, snapshot_id, group_id, repository, number),
  UNIQUE (org_id, workspace_id, snapshot_id, group_id, pr_order),
  FOREIGN KEY (org_id, workspace_id, snapshot_id, group_id)
    REFERENCES sessions.work_groups (org_id, workspace_id, snapshot_id, group_id) ON DELETE CASCADE
);

CREATE TABLE sessions.work_group_evidence (
  org_id text NOT NULL,
  workspace_id text NOT NULL,
  snapshot_id text NOT NULL,
  group_id text NOT NULL,
  evidence_order integer NOT NULL CHECK (evidence_order >= 1),
  source text NOT NULL CHECK (char_length(source) BETWEEN 1 AND 255),
  session_id text NOT NULL CHECK (char_length(session_id) BETWEEN 1 AND 255),
  event_id text NOT NULL CHECK (char_length(event_id) BETWEEN 1 AND 2048),
  observed_at timestamptz NOT NULL,
  body jsonb NOT NULL CHECK (jsonb_typeof(body) = 'object'),
  PRIMARY KEY (org_id, workspace_id, snapshot_id, group_id, evidence_order),
  FOREIGN KEY (org_id, workspace_id, snapshot_id, group_id)
    REFERENCES sessions.work_groups (org_id, workspace_id, snapshot_id, group_id) ON DELETE CASCADE
);

ALTER TABLE sessions.work_group_snapshots ENABLE ROW LEVEL SECURITY;
ALTER TABLE sessions.work_groups ENABLE ROW LEVEL SECURITY;
ALTER TABLE sessions.work_group_members ENABLE ROW LEVEL SECURITY;
ALTER TABLE sessions.work_group_edges ENABLE ROW LEVEL SECURITY;
ALTER TABLE sessions.work_group_prs ENABLE ROW LEVEL SECURITY;
ALTER TABLE sessions.work_group_evidence ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON sessions.work_group_snapshots, sessions.work_groups, sessions.work_group_members,
  sessions.work_group_edges, sessions.work_group_prs, sessions.work_group_evidence
  FROM PUBLIC, anon, authenticated, service_role, bulls96_read_api,
    search_consumer_runtime, bulls96_session_ingest, bulls96_session_ingest_seeder;

-- The worker runtime receives service_role's function surface, not broad table
-- reads. Keep both producer scans behind narrow, bounded definer readers.
CREATE FUNCTION sessions.work_groups_workspaces_v1(
  p_allowed text[], p_after_org_id text, p_after_workspace_id text, p_limit integer
)
RETURNS TABLE (org_id text, workspace_id text)
LANGUAGE plpgsql STABLE SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp AS $workspaces$
BEGIN
  IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 1001
     OR ((p_after_org_id IS NULL) <> (p_after_workspace_id IS NULL))
     OR (p_after_org_id IS NOT NULL AND (
       char_length(p_after_org_id) NOT BETWEEN 1 AND 512
       OR char_length(p_after_workspace_id) NOT BETWEEN 1 AND 512))
     OR (p_allowed IS NOT NULL AND (cardinality(p_allowed) > 1000 OR EXISTS (
       SELECT 1 FROM unnest(p_allowed) AS a(value)
        WHERE a.value IS NULL OR char_length(a.value) NOT BETWEEN 1 AND 512))) THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'work groups workspaces: invalid argument';
  END IF;
  RETURN QUERY
    SELECT d.org_id, d.workspace_id
      FROM sessions.session_directory AS d
     WHERE d.deleted_at IS NULL AND (p_allowed IS NULL OR d.workspace_id=ANY(p_allowed))
       AND (p_after_org_id IS NULL
         OR d.org_id COLLATE "C" > p_after_org_id COLLATE "C"
         OR (d.org_id COLLATE "C" = p_after_org_id COLLATE "C"
           AND d.workspace_id COLLATE "C" > p_after_workspace_id COLLATE "C"))
     GROUP BY d.org_id, d.workspace_id
     ORDER BY d.org_id COLLATE "C", d.workspace_id COLLATE "C"
     LIMIT p_limit;
END
$workspaces$;

CREATE FUNCTION sessions.work_groups_spawn_rows_v1(p_org_id text, p_workspace_id text, p_limit integer)
RETURNS TABLE (
  org_id text, workspace_id text, source text, relationship_uid text,
  parent_session_id text, child_session_id text, relationship_kind text,
  evidence_kind text, evidence_event_id text, evidence_observed_at timestamptz,
  parent_display_name text, parent_state text, child_display_name text, child_state text
)
LANGUAGE plpgsql STABLE SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp AS $spawn_rows$
BEGIN
  IF p_org_id IS NULL OR char_length(p_org_id) NOT BETWEEN 1 AND 512
     OR p_workspace_id IS NULL OR char_length(p_workspace_id) NOT BETWEEN 1 AND 512
     OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 10001 THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'work groups spawn rows: invalid argument';
  END IF;
  RETURN QUERY
    SELECT r.org_id, r.workspace_id, r.harness, r.relationship_uid,
           r.parent_session_id, r.child_session_id, r.relationship_kind, r.evidence_kind,
           r.evidence_event_id, r.evidence_observed_at,
           p.agent_name, p.state, c.agent_name, c.state
      FROM sessions.session_directory_relationships AS r
      JOIN sessions.session_directory AS p
        ON p.org_id=r.org_id AND p.workspace_id=r.workspace_id AND p.harness=r.harness
       AND p.session_id=r.parent_session_id AND p.deleted_at IS NULL
      JOIN sessions.session_directory AS c
        ON c.org_id=r.org_id AND c.workspace_id=r.workspace_id AND c.harness=r.harness
       AND c.session_id=r.child_session_id AND c.deleted_at IS NULL
     WHERE r.org_id=p_org_id AND r.workspace_id=p_workspace_id
       AND r.relationship_kind IN ('spawn','subagent') AND r.evidence_kind='tool_use'
       AND r.evidence_event_id IS NOT NULL AND r.evidence_observed_at IS NOT NULL
     ORDER BY r.harness COLLATE "C", r.parent_session_id COLLATE "C",
              r.child_session_id COLLATE "C", r.relationship_uid COLLATE "C"
     LIMIT p_limit;
END
$spawn_rows$;

CREATE FUNCTION sessions.work_groups_publish_v1(p_org_id text, p_workspace_id text, p_page jsonb)
RETURNS text
LANGUAGE plpgsql VOLATILE SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp AS $publish$
DECLARE
  v_snapshot_id text;
  v_as_of timestamptz;
  v_group jsonb;
BEGIN
  IF p_org_id IS NULL OR char_length(p_org_id) NOT BETWEEN 1 AND 512
     OR p_workspace_id IS NULL OR char_length(p_workspace_id) NOT BETWEEN 1 AND 512
     OR jsonb_typeof(p_page) IS DISTINCT FROM 'object'
     OR pg_column_size(p_page) > 16777216
     OR p_page->>'contract' IS DISTINCT FROM 'session-intel-work-groups/1'
     OR p_page->>'workspace' IS DISTINCT FROM p_workspace_id
     OR jsonb_typeof(p_page->'sourceCoverage') IS DISTINCT FROM 'array'
     OR jsonb_typeof(p_page->'groups') IS DISTINCT FROM 'array'
     OR p_page->'nextCursor' IS DISTINCT FROM 'null'::jsonb THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'work groups publisher: invalid page';
  END IF;
  v_snapshot_id := p_page->>'snapshotId';
  IF v_snapshot_id IS NULL OR char_length(v_snapshot_id) NOT BETWEEN 1 AND 255
     OR jsonb_array_length(p_page->'sourceCoverage') > 128
     OR jsonb_array_length(p_page->'groups') > 10000 THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'work groups publisher: invalid page bounds';
  END IF;
  BEGIN
    v_as_of := (p_page->>'asOf')::timestamptz;
  EXCEPTION WHEN invalid_datetime_format OR datetime_field_overflow THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'work groups publisher: invalid asOf';
  END;
  IF v_as_of IS NULL THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'work groups publisher: invalid asOf';
  END IF;

  FOR v_group IN SELECT value FROM jsonb_array_elements(p_page->'groups') LOOP
    IF jsonb_typeof(v_group) IS DISTINCT FROM 'object'
       OR char_length(coalesce(v_group->>'id', '')) NOT BETWEEN 1 AND 512
       OR jsonb_typeof(v_group->'evidence') IS DISTINCT FROM 'array'
       OR jsonb_array_length(v_group->'evidence') < 1
       OR jsonb_typeof(v_group->'members') IS DISTINCT FROM 'array'
       OR jsonb_array_length(v_group->'members') < 1
       OR jsonb_typeof(v_group->'edges') IS DISTINCT FROM 'array'
       OR jsonb_typeof(v_group->'pullRequests') IS DISTINCT FROM 'array' THEN
      RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'work groups publisher: invalid group';
    END IF;
  END LOOP;
  IF (SELECT coalesce(sum(jsonb_array_length(value->'members')), 0)
        FROM jsonb_array_elements(p_page->'groups')) > 50000
     OR (SELECT coalesce(sum(jsonb_array_length(value->'edges')), 0)
           FROM jsonb_array_elements(p_page->'groups')) > 50000 THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'work groups publisher: page is too large';
  END IF;

  DELETE FROM sessions.work_group_snapshots
   WHERE org_id = p_org_id AND workspace_id = p_workspace_id
     AND expires_at <= now();
  INSERT INTO sessions.work_group_snapshots
    (org_id, workspace_id, snapshot_id, as_of, source_coverage, expires_at)
  VALUES
    (p_org_id, p_workspace_id, v_snapshot_id, v_as_of, p_page->'sourceCoverage', now() + interval '1 hour');

  INSERT INTO sessions.work_groups
    (org_id, workspace_id, snapshot_id, group_id, group_order, kind, summary, state, outcome, body)
  SELECT p_org_id, p_workspace_id, v_snapshot_id, g.value->>'id', g.ordinality::integer,
         g.value->>'kind', g.value->>'summary', g.value->>'state', g.value->'outcome',
         g.value - 'evidence' - 'members' - 'edges' - 'pullRequests'
    FROM jsonb_array_elements(p_page->'groups') WITH ORDINALITY AS g(value, ordinality);

  INSERT INTO sessions.work_group_evidence
    (org_id, workspace_id, snapshot_id, group_id, evidence_order,
     source, session_id, event_id, observed_at, body)
  SELECT p_org_id, p_workspace_id, v_snapshot_id, g.value->>'id', e.ordinality::integer,
         e.value#>>'{session,source}', e.value#>>'{session,sessionId}', e.value->>'eventId',
         (e.value->>'observedAt')::timestamptz, e.value
    FROM jsonb_array_elements(p_page->'groups') AS g(value)
    CROSS JOIN LATERAL jsonb_array_elements(g.value->'evidence') WITH ORDINALITY AS e(value, ordinality);

  INSERT INTO sessions.work_group_members
    (org_id, workspace_id, snapshot_id, group_id, member_order, source, session_id, body)
  SELECT p_org_id, p_workspace_id, v_snapshot_id, g.value->>'id', m.ordinality::integer,
         m.value#>>'{session,source}', m.value#>>'{session,sessionId}', m.value
    FROM jsonb_array_elements(p_page->'groups') AS g(value)
    CROSS JOIN LATERAL jsonb_array_elements(g.value->'members') WITH ORDINALITY AS m(value, ordinality);

  INSERT INTO sessions.work_group_edges
    (org_id, workspace_id, snapshot_id, group_id, edge_order,
     from_source, from_session_id, to_source, to_session_id, body)
  SELECT p_org_id, p_workspace_id, v_snapshot_id, g.value->>'id', e.ordinality::integer,
         e.value#>>'{from,source}', e.value#>>'{from,sessionId}',
         e.value#>>'{to,source}', e.value#>>'{to,sessionId}', e.value
    FROM jsonb_array_elements(p_page->'groups') AS g(value)
    CROSS JOIN LATERAL jsonb_array_elements(g.value->'edges') WITH ORDINALITY AS e(value, ordinality);

  INSERT INTO sessions.work_group_prs
    (org_id, workspace_id, snapshot_id, group_id, pr_order, repository, number, body)
  SELECT p_org_id, p_workspace_id, v_snapshot_id, g.value->>'id', p.ordinality::integer,
         p.value->>'repository', (p.value->>'number')::integer, p.value
    FROM jsonb_array_elements(p_page->'groups') AS g(value)
    CROSS JOIN LATERAL jsonb_array_elements(g.value->'pullRequests') WITH ORDINALITY AS p(value, ordinality);

  RETURN v_snapshot_id;
END
$publish$;

CREATE FUNCTION sessions.work_groups_page_v1(
  p_org_id text, p_workspace_id text, p_viewer text,
  p_snapshot_id text, p_after_group_id text, p_limit integer
)
RETURNS TABLE (
  snapshot_id text, as_of timestamptz, authorization_revision text,
  source_coverage jsonb, groups jsonb, has_more boolean
)
LANGUAGE plpgsql STABLE SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp AS $page$
DECLARE
  v_snapshot sessions.work_group_snapshots%ROWTYPE;
  v_authorization_revision text;
BEGIN
  IF sessions.session_directory_read_api_scope(p_workspace_id) IS DISTINCT FROM p_org_id THEN
    RAISE EXCEPTION USING ERRCODE = '42501', MESSAGE = 'work groups reader: tenant mismatch';
  END IF;
  IF p_viewer IS NULL OR char_length(p_viewer) NOT BETWEEN 1 AND 255
     OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 100
     OR (p_snapshot_id IS NOT NULL AND char_length(p_snapshot_id) NOT BETWEEN 1 AND 255)
     OR (p_after_group_id IS NOT NULL AND char_length(p_after_group_id) NOT BETWEEN 1 AND 512)
     OR (p_after_group_id IS NOT NULL AND p_snapshot_id IS NULL) THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'work groups reader: invalid argument';
  END IF;

  IF p_snapshot_id IS NULL THEN
    SELECT s.* INTO v_snapshot FROM sessions.work_group_snapshots AS s
     WHERE s.org_id = p_org_id AND s.workspace_id = p_workspace_id
       AND s.expires_at > statement_timestamp()
     ORDER BY s.as_of DESC, s.created_at DESC, s.snapshot_id DESC LIMIT 1;
  ELSE
    SELECT s.* INTO v_snapshot FROM sessions.work_group_snapshots AS s
     WHERE s.org_id = p_org_id AND s.workspace_id = p_workspace_id
       AND s.snapshot_id = p_snapshot_id AND s.expires_at > statement_timestamp();
  END IF;
  IF NOT FOUND THEN RETURN; END IF;

  SELECT 'wg1:' || encode(sha256(convert_to(coalesce(jsonb_agg(jsonb_build_array(v.source, v.session_id)
                                    ORDER BY v.source COLLATE "C", v.session_id COLLATE "C"), '[]'::jsonb)::text, 'UTF8')), 'hex')
    INTO v_authorization_revision
    FROM (
      SELECT DISTINCT m.source, m.session_id
        FROM sessions.work_group_members AS m
        JOIN sessions.session_directory AS d
          ON d.org_id=m.org_id AND d.workspace_id=m.workspace_id AND d.harness=m.source
         AND d.session_id=m.session_id AND d.deleted_at IS NULL
        JOIN sessions.session_directory_users AS u
          ON u.org_id=d.org_id AND u.workspace_id=d.workspace_id AND u.harness=d.harness
         AND u.session_id=d.session_id AND u.user_id=p_viewer
       WHERE m.org_id=p_org_id AND m.workspace_id=p_workspace_id
         AND m.snapshot_id=v_snapshot.snapshot_id
    ) AS v;

  RETURN QUERY
  WITH visible_sessions AS MATERIALIZED (
    SELECT DISTINCT m.source, m.session_id
      FROM sessions.work_group_members AS m
      JOIN sessions.session_directory AS d
        ON d.org_id=m.org_id AND d.workspace_id=m.workspace_id AND d.harness=m.source
       AND d.session_id=m.session_id AND d.deleted_at IS NULL
      JOIN sessions.session_directory_users AS u
        ON u.org_id=d.org_id AND u.workspace_id=d.workspace_id AND u.harness=d.harness
       AND u.session_id=d.session_id AND u.user_id=p_viewer
     WHERE m.org_id=p_org_id AND m.workspace_id=p_workspace_id
       AND m.snapshot_id=v_snapshot.snapshot_id
  ), member_rows AS (
    SELECT m.group_id, m.member_order, m.source, m.session_id,
           jsonb_set(
             jsonb_set(m.body, '{membershipEvidence}', me.items, true),
             '{presence}',
             CASE WHEN m.body->'presence' IS NULL OR m.body->'presence' = 'null'::jsonb THEN 'null'::jsonb
                  WHEN jsonb_array_length(pe.items) = 0 THEN 'null'::jsonb
                  ELSE jsonb_set(m.body->'presence', '{evidence}', pe.items, true) END,
             true) AS body
      FROM sessions.work_group_members AS m
      CROSS JOIN LATERAL (
        SELECT coalesce(jsonb_agg(e.value ORDER BY e.ordinality), '[]'::jsonb) AS items
          FROM jsonb_array_elements(CASE WHEN jsonb_typeof(m.body->'membershipEvidence')='array'
                                        THEN m.body->'membershipEvidence' ELSE '[]'::jsonb END)
               WITH ORDINALITY AS e(value, ordinality)
         WHERE EXISTS (SELECT 1 FROM visible_sessions AS v
                        WHERE v.source=e.value#>>'{session,source}' AND v.session_id=e.value#>>'{session,sessionId}')
      ) AS me
      CROSS JOIN LATERAL (
        SELECT coalesce(jsonb_agg(e.value ORDER BY e.ordinality), '[]'::jsonb) AS items
          FROM jsonb_array_elements(CASE WHEN jsonb_typeof(m.body#>'{presence,evidence}')='array'
                                        THEN m.body#>'{presence,evidence}' ELSE '[]'::jsonb END)
               WITH ORDINALITY AS e(value, ordinality)
         WHERE EXISTS (SELECT 1 FROM visible_sessions AS v
                        WHERE v.source=e.value#>>'{session,source}' AND v.session_id=e.value#>>'{session,sessionId}')
      ) AS pe
     WHERE m.org_id=p_org_id AND m.workspace_id=p_workspace_id
       AND m.snapshot_id=v_snapshot.snapshot_id
       AND EXISTS (SELECT 1 FROM visible_sessions AS v WHERE v.source=m.source AND v.session_id=m.session_id)
       AND jsonb_array_length(me.items) > 0
  ), members AS (
    SELECT m.group_id, jsonb_agg(m.body ORDER BY m.member_order) AS body
      FROM member_rows AS m GROUP BY m.group_id
  ), evidence AS (
    SELECT e.group_id, jsonb_agg(e.body ORDER BY e.evidence_order) AS body
      FROM sessions.work_group_evidence AS e
     WHERE e.org_id=p_org_id AND e.workspace_id=p_workspace_id
       AND e.snapshot_id=v_snapshot.snapshot_id
       AND EXISTS (SELECT 1 FROM visible_sessions AS v WHERE v.source=e.source AND v.session_id=e.session_id)
     GROUP BY e.group_id
  ), edges AS (
    SELECT e.group_id, jsonb_agg(jsonb_set(e.body, '{evidence}', ev.items, true) ORDER BY e.edge_order) AS body
      FROM sessions.work_group_edges AS e
      CROSS JOIN LATERAL (
        SELECT coalesce(jsonb_agg(x.value ORDER BY x.ordinality), '[]'::jsonb) AS items
          FROM jsonb_array_elements(CASE WHEN jsonb_typeof(e.body->'evidence')='array'
                                        THEN e.body->'evidence' ELSE '[]'::jsonb END)
               WITH ORDINALITY AS x(value, ordinality)
         WHERE EXISTS (SELECT 1 FROM visible_sessions AS v
                        WHERE v.source=x.value#>>'{session,source}' AND v.session_id=x.value#>>'{session,sessionId}')
      ) AS ev
     WHERE e.org_id=p_org_id AND e.workspace_id=p_workspace_id
       AND e.snapshot_id=v_snapshot.snapshot_id
       AND EXISTS (SELECT 1 FROM visible_sessions AS v WHERE v.source=e.from_source AND v.session_id=e.from_session_id)
       AND (e.to_source IS NULL OR EXISTS (SELECT 1 FROM visible_sessions AS v
                                           WHERE v.source=e.to_source AND v.session_id=e.to_session_id))
       AND jsonb_array_length(ev.items) > 0
     GROUP BY e.group_id
  ), prs AS (
    SELECT p.group_id, jsonb_agg(jsonb_set(p.body, '{relations}', rel.items, true) ORDER BY p.pr_order) AS body
      FROM sessions.work_group_prs AS p
      CROSS JOIN LATERAL (
        SELECT coalesce(jsonb_agg(jsonb_set(r.value, '{evidence}', re.items, true) ORDER BY r.ordinality), '[]'::jsonb) AS items
          FROM jsonb_array_elements(CASE WHEN jsonb_typeof(p.body->'relations')='array'
                                        THEN p.body->'relations' ELSE '[]'::jsonb END)
               WITH ORDINALITY AS r(value, ordinality)
          CROSS JOIN LATERAL (
            SELECT coalesce(jsonb_agg(x.value ORDER BY x.ordinality), '[]'::jsonb) AS items
              FROM jsonb_array_elements(CASE WHEN jsonb_typeof(r.value->'evidence')='array'
                                            THEN r.value->'evidence' ELSE '[]'::jsonb END)
                   WITH ORDINALITY AS x(value, ordinality)
             WHERE EXISTS (SELECT 1 FROM visible_sessions AS v
                            WHERE v.source=x.value#>>'{session,source}' AND v.session_id=x.value#>>'{session,sessionId}')
          ) AS re
         WHERE EXISTS (SELECT 1 FROM visible_sessions AS v
                        WHERE v.source=r.value#>>'{session,source}' AND v.session_id=r.value#>>'{session,sessionId}')
           AND jsonb_array_length(re.items) > 0
      ) AS rel
     WHERE p.org_id=p_org_id AND p.workspace_id=p_workspace_id
       AND p.snapshot_id=v_snapshot.snapshot_id AND jsonb_array_length(rel.items) > 0
     GROUP BY p.group_id
  ), all_groups AS (
    SELECT g.group_id,
           g.body || jsonb_build_object(
             'evidence', ev.body,
             'ownerSessions', own.items,
             'outcome', jsonb_set(g.body->'outcome', '{evidence}', outcome_ev.items, true),
             'decisions', decisions.items,
             'memberCount', jsonb_array_length(m.body),
             'members', m.body,
             'edges', coalesce(ed.body, '[]'::jsonb),
             'pullRequests', coalesce(pr.body, '[]'::jsonb)
           ) AS body
      FROM sessions.work_groups AS g
      JOIN members AS m ON m.group_id=g.group_id
      JOIN evidence AS ev ON ev.group_id=g.group_id
      LEFT JOIN edges AS ed ON ed.group_id=g.group_id
      LEFT JOIN prs AS pr ON pr.group_id=g.group_id
      CROSS JOIN LATERAL (
        SELECT coalesce(jsonb_agg(x.value ORDER BY x.ordinality), '[]'::jsonb) AS items
          FROM jsonb_array_elements(CASE WHEN jsonb_typeof(g.body->'ownerSessions')='array'
                                        THEN g.body->'ownerSessions' ELSE '[]'::jsonb END)
               WITH ORDINALITY AS x(value, ordinality)
         WHERE EXISTS (SELECT 1 FROM visible_sessions AS v
                        WHERE v.source=x.value->>'source' AND v.session_id=x.value->>'sessionId')
      ) AS own
      CROSS JOIN LATERAL (
        SELECT coalesce(jsonb_agg(x.value ORDER BY x.ordinality), '[]'::jsonb) AS items
          FROM jsonb_array_elements(CASE WHEN jsonb_typeof(g.body#>'{outcome,evidence}')='array'
                                        THEN g.body#>'{outcome,evidence}' ELSE '[]'::jsonb END)
               WITH ORDINALITY AS x(value, ordinality)
         WHERE EXISTS (SELECT 1 FROM visible_sessions AS v
                        WHERE v.source=x.value#>>'{session,source}' AND v.session_id=x.value#>>'{session,sessionId}')
      ) AS outcome_ev
      CROSS JOIN LATERAL (
        SELECT coalesce(jsonb_agg(jsonb_set(d.value, '{evidence}', de.items, true) ORDER BY d.ordinality), '[]'::jsonb) AS items
          FROM jsonb_array_elements(CASE WHEN jsonb_typeof(g.body->'decisions')='array'
                                        THEN g.body->'decisions' ELSE '[]'::jsonb END)
               WITH ORDINALITY AS d(value, ordinality)
          CROSS JOIN LATERAL (
            SELECT coalesce(jsonb_agg(x.value ORDER BY x.ordinality), '[]'::jsonb) AS items
              FROM jsonb_array_elements(CASE WHEN jsonb_typeof(d.value->'evidence')='array'
                                            THEN d.value->'evidence' ELSE '[]'::jsonb END)
                   WITH ORDINALITY AS x(value, ordinality)
             WHERE EXISTS (SELECT 1 FROM visible_sessions AS v
                            WHERE v.source=x.value#>>'{session,source}' AND v.session_id=x.value#>>'{session,sessionId}')
          ) AS de
         WHERE jsonb_array_length(de.items) > 0
      ) AS decisions
     WHERE g.org_id=p_org_id AND g.workspace_id=p_workspace_id
       AND g.snapshot_id=v_snapshot.snapshot_id
  ), candidates AS MATERIALIZED (
    SELECT g.group_id, g.body FROM all_groups AS g
     WHERE p_after_group_id IS NULL OR g.group_id COLLATE "C" > p_after_group_id COLLATE "C"
     ORDER BY g.group_id COLLATE "C" LIMIT p_limit + 1
  ), coverage AS (
    SELECT coalesce(jsonb_agg(c.value ORDER BY c.ordinality), '[]'::jsonb) AS body
      FROM jsonb_array_elements(v_snapshot.source_coverage) WITH ORDINALITY AS c(value, ordinality)
     WHERE EXISTS (
       SELECT 1 FROM member_rows AS m JOIN all_groups AS g ON g.group_id=m.group_id
        WHERE m.source=c.value->>'source')
  )
  SELECT v_snapshot.snapshot_id, v_snapshot.as_of, v_authorization_revision, coverage.body,
         coalesce((SELECT jsonb_agg(c.body ORDER BY c.group_id COLLATE "C")
                     FROM candidates AS c
                    WHERE c.group_id IN (SELECT x.group_id FROM candidates AS x
                                          ORDER BY x.group_id COLLATE "C" LIMIT p_limit)), '[]'::jsonb),
         (SELECT count(*) > p_limit FROM candidates)
    FROM coverage;
END
$page$;

-- Conservative rebuildable erasure: if any session or user membership named by
-- a snapshot is erased, drop that whole frozen snapshot. The next producer run
-- may publish a new one from the remaining live directory rows.
CREATE FUNCTION sessions.work_groups_erase_directory_v1()
RETURNS trigger LANGUAGE plpgsql VOLATILE SECURITY DEFINER
SET search_path = pg_catalog, sessions, pg_temp AS $erase$
DECLARE
  v_org text;
  v_workspace text;
  v_source text;
  v_session text;
BEGIN
  IF TG_TABLE_NAME = 'session_directory_users' THEN
    v_org:=OLD.org_id; v_workspace:=OLD.workspace_id; v_source:=OLD.harness; v_session:=OLD.session_id;
  ELSIF TG_OP = 'DELETE' THEN
    v_org:=OLD.org_id; v_workspace:=OLD.workspace_id; v_source:=OLD.harness; v_session:=OLD.session_id;
  ELSE
    IF NEW.deleted_at IS NULL THEN RETURN NULL; END IF;
    v_org:=NEW.org_id; v_workspace:=NEW.workspace_id; v_source:=NEW.harness; v_session:=NEW.session_id;
  END IF;
  DELETE FROM sessions.work_group_snapshots AS s
   WHERE s.org_id=v_org AND s.workspace_id=v_workspace
     AND EXISTS (SELECT 1 FROM sessions.work_group_members AS m
                  WHERE m.org_id=s.org_id AND m.workspace_id=s.workspace_id
                    AND m.snapshot_id=s.snapshot_id AND m.source=v_source AND m.session_id=v_session);
  RETURN NULL;
END
$erase$;

CREATE TRIGGER work_groups_erase_session
  AFTER DELETE OR UPDATE OF deleted_at ON sessions.session_directory
  FOR EACH ROW EXECUTE FUNCTION sessions.work_groups_erase_directory_v1();
CREATE TRIGGER work_groups_erase_user
  AFTER DELETE ON sessions.session_directory_users
  FOR EACH ROW EXECUTE FUNCTION sessions.work_groups_erase_directory_v1();

REVOKE ALL ON FUNCTION sessions.work_groups_workspaces_v1(text[],text,text,integer),
  sessions.work_groups_spawn_rows_v1(text,text,integer),
  sessions.work_groups_publish_v1(text,text,jsonb),
  sessions.work_groups_page_v1(text,text,text,text,text,integer),
  sessions.work_groups_erase_directory_v1()
  FROM PUBLIC, anon, authenticated, service_role, bulls96_read_api,
    search_consumer_runtime, bulls96_session_ingest, bulls96_session_ingest_seeder;
GRANT EXECUTE ON FUNCTION sessions.work_groups_workspaces_v1(text[],text,text,integer) TO service_role;
GRANT EXECUTE ON FUNCTION sessions.work_groups_spawn_rows_v1(text,text,integer) TO service_role;
GRANT EXECUTE ON FUNCTION sessions.work_groups_publish_v1(text,text,jsonb) TO service_role;
GRANT EXECUTE ON FUNCTION sessions.work_groups_page_v1(text,text,text,text,text,integer) TO bulls96_read_api;
