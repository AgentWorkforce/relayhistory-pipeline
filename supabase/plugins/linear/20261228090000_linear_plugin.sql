-- Off-by-default Linear completion outbox, tenant ticket index and external erasure ledger.
-- Only the dedicated principal can run the plugin. The analysis writer can call the narrow enqueue function.
-- This opt-in migration is applied after the main HoopDb chain.
BEGIN ISOLATION LEVEL READ COMMITTED;
SET LOCAL lock_timeout = '5s';
SELECT pg_advisory_xact_lock(961996, 1);

DO $role$
BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'bulls96_plugin_runner') THEN
    CREATE ROLE bulls96_plugin_runner NOLOGIN NOINHERIT;
  END IF;
END
$role$;

GRANT USAGE ON SCHEMA sessions TO bulls96_plugin_runner;

CREATE TABLE sessions.linear_plugin_outbox (
  org_id text NOT NULL,
  workspace_id text NOT NULL,
  source text NOT NULL,
  session_id text NOT NULL,
  job_id uuid NOT NULL,
  completed_at timestamptz NOT NULL,
  explicit_keys text[] NOT NULL CHECK (cardinality(explicit_keys) <= 12),
  pull_requests text[] NOT NULL CHECK (cardinality(pull_requests) <= 3),
  next_attempt_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (org_id, workspace_id, source, session_id)
);
CREATE INDEX linear_plugin_outbox_due ON sessions.linear_plugin_outbox (org_id, workspace_id, next_attempt_at);

CREATE TABLE sessions.linear_plugin_tickets (
  org_id text NOT NULL,
  workspace_id text NOT NULL,
  issue_id uuid NOT NULL,
  issue_key text NOT NULL CHECK (issue_key ~ '^[A-Z][A-Z0-9]{0,15}-[1-9][0-9]{0,11}$'),
  title text NOT NULL CHECK (char_length(title) BETWEEN 1 AND 512),
  PRIMARY KEY (org_id, workspace_id, issue_id),
  UNIQUE (org_id, workspace_id, issue_key)
);

CREATE TABLE sessions.linear_plugin_comments (
  org_id text NOT NULL,
  workspace_id text NOT NULL,
  group_id text NOT NULL,
  issue_id uuid NOT NULL,
  comment_id uuid NOT NULL DEFAULT gen_random_uuid(),
  revision integer NOT NULL DEFAULT 1,
  verified_revision integer NOT NULL DEFAULT 0,
  next_attempt_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (org_id, workspace_id, group_id, issue_id)
);
CREATE INDEX linear_plugin_comments_due ON sessions.linear_plugin_comments (org_id, workspace_id, next_attempt_at)
  WHERE verified_revision < revision;

CREATE TABLE sessions.linear_plugin_contributions (
  org_id text NOT NULL,
  workspace_id text NOT NULL,
  source text NOT NULL,
  session_id text NOT NULL,
  group_id text NOT NULL,
  issue_id uuid NOT NULL,
  owner_id text NOT NULL,
  first_revision integer NOT NULL,
  published boolean NOT NULL DEFAULT false,
  completed_at timestamptz NOT NULL,
  PRIMARY KEY (org_id, workspace_id, source, session_id, issue_id),
  FOREIGN KEY (org_id, workspace_id, group_id, issue_id)
    REFERENCES sessions.linear_plugin_comments (org_id, workspace_id, group_id, issue_id)
);
CREATE INDEX linear_plugin_contributions_comment ON sessions.linear_plugin_contributions
  (org_id, workspace_id, group_id, issue_id);

CREATE TABLE sessions.linear_plugin_erase_receipts (
  org_id text NOT NULL,
  workspace_id text NOT NULL,
  source text NOT NULL,
  session_id text NOT NULL,
  group_id text NOT NULL,
  issue_id uuid NOT NULL,
  revision integer NOT NULL,
  verified_at timestamptz,
  result text CHECK (result IN ('absent', 'rewritten')),
  CHECK ((verified_at IS NULL) = (result IS NULL)),
  PRIMARY KEY (org_id, workspace_id, source, session_id, issue_id)
);
CREATE INDEX linear_plugin_erase_receipts_pending ON sessions.linear_plugin_erase_receipts
  (org_id, workspace_id, group_id, issue_id) WHERE verified_at IS NULL;

CREATE TABLE sessions.linear_plugin_budget (
  org_id text NOT NULL,
  workspace_id text NOT NULL,
  next_attempt_at timestamptz NOT NULL,
  PRIMARY KEY (org_id, workspace_id)
);

DO $grants$
DECLARE tab text;
BEGIN
  FOREACH tab IN ARRAY ARRAY[
    'linear_plugin_outbox', 'linear_plugin_tickets', 'linear_plugin_comments',
    'linear_plugin_contributions', 'linear_plugin_erase_receipts', 'linear_plugin_budget'
  ] LOOP
    EXECUTE format('ALTER TABLE sessions.%I ENABLE ROW LEVEL SECURITY', tab);
    EXECUTE format('REVOKE ALL ON sessions.%I FROM PUBLIC, anon, authenticated, service_role', tab);
    EXECUTE format('GRANT SELECT, INSERT, UPDATE, DELETE ON sessions.%I TO bulls96_plugin_runner', tab);
    EXECUTE format(
      'CREATE POLICY linear_plugin_tenant ON sessions.%I TO bulls96_plugin_runner USING
        (org_id = current_setting(''bulls96_plugin.org_id'', true) AND workspace_id = current_setting(''bulls96_plugin.workspace_id'', true))',
      tab);
  END LOOP;
END
$grants$;

-- The same transaction lock serializes enqueue, contribution and fence changes for one tenant.
CREATE FUNCTION sessions.linear_plugin_lock_v1(p_org text, p_workspace text) RETURNS void
LANGUAGE sql VOLATILE SET search_path = pg_catalog, pg_temp AS $$
 SELECT pg_advisory_xact_lock(hashtextextended(jsonb_build_array('linear-plugin-state-v1', p_org, p_workspace)::text, 0))
$$;

CREATE FUNCTION sessions.linear_plugin_enqueue_v1(p_job uuid, p_keys text[], p_pulls text[]) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, sessions, pg_temp AS $$
DECLARE j sessions.session_analysis_jobs_v2%ROWTYPE;
BEGIN
  IF p_keys IS NULL OR cardinality(p_keys) > 12 OR p_pulls IS NULL OR cardinality(p_pulls) > 3
     OR EXISTS (SELECT FROM unnest(p_keys) AS k WHERE k IS NULL OR k !~ '^[A-Z][A-Z0-9]{0,15}-[1-9][0-9]{0,11}$')
     OR EXISTS (SELECT FROM unnest(p_pulls) AS p WHERE p IS NULL
                OR p !~ '^https://github[.]com/[A-Za-z0-9_.-]{1,100}/[A-Za-z0-9_.-]{1,100}/pull/[1-9][0-9]{0,9}$') THEN
    RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'linear plugin: invalid evidence';
  END IF;
  SELECT * INTO j FROM sessions.session_analysis_jobs_v2
   WHERE id = p_job AND status = 'completed' AND origin = 'native' AND harness IS NOT NULL
     AND completed_at > statement_timestamp() - interval '1 day';
  IF NOT FOUND THEN RETURN false; END IF;
  PERFORM sessions.linear_plugin_lock_v1(j.org_id, j.workspace_id);
  IF EXISTS (SELECT FROM sessions.session_erasure_fences AS f
              WHERE (f.org_id, f.workspace_id, f.source, f.session_id) = (j.org_id, j.workspace_id, j.harness, j.session_id))
     OR EXISTS (SELECT FROM sessions.relayfacts_erasure_fences AS f
              WHERE (f.org_id, f.workspace_id, f.source, f.session_id) = (j.org_id, j.workspace_id, j.harness, j.session_id)) THEN
    RETURN false;
  END IF;
  INSERT INTO sessions.linear_plugin_outbox AS q
    (org_id, workspace_id, source, session_id, job_id, completed_at, explicit_keys, pull_requests)
    VALUES (j.org_id, j.workspace_id, j.harness, j.session_id, j.id, j.completed_at, p_keys, p_pulls)
    ON CONFLICT (org_id, workspace_id, source, session_id) DO UPDATE
      SET job_id = excluded.job_id, completed_at = excluded.completed_at, explicit_keys = excluded.explicit_keys,
          pull_requests = excluded.pull_requests, next_attempt_at = now()
      WHERE (q.completed_at, q.job_id) < (excluded.completed_at, excluded.job_id);
  RETURN FOUND;
END
$$;

CREATE FUNCTION sessions.linear_plugin_context_v1(p_org text, p_workspace text, p_source text, p_session text)
RETURNS TABLE (owner_id text, group_id text, branch text, title text)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, sessions, pg_temp AS $$
 SELECT o.user_id, g.group_id, left(d.git_branch, 512), coalesce(d.task_title, d.title, '')
   FROM sessions.session_directory AS d
   JOIN LATERAL (
     SELECT min(u.user_id) AS user_id FROM sessions.session_directory_users AS u
      WHERE (u.org_id, u.workspace_id, u.harness, u.session_id) = (d.org_id, d.workspace_id, d.harness, d.session_id)
     HAVING count(*) = 1
   ) AS o ON true
   LEFT JOIN LATERAL (
     SELECT min(w.group_id) AS group_id
       FROM (SELECT s.snapshot_id FROM sessions.work_group_snapshots AS s
              WHERE (s.org_id, s.workspace_id) = (d.org_id, d.workspace_id) AND s.expires_at > statement_timestamp()
              ORDER BY s.as_of DESC, s.created_at DESC, s.snapshot_id DESC LIMIT 1) AS newest
       JOIN sessions.work_group_members AS m ON m.snapshot_id = newest.snapshot_id
         AND (m.org_id, m.workspace_id, m.source, m.session_id) = (d.org_id, d.workspace_id, d.harness, d.session_id)
       JOIN sessions.work_groups AS w ON (w.org_id, w.workspace_id, w.snapshot_id, w.group_id)
         = (m.org_id, m.workspace_id, m.snapshot_id, m.group_id) AND w.kind = 'explicit'
      HAVING count(*) = 1
   ) AS g ON true
   WHERE (d.org_id, d.workspace_id, d.harness, d.session_id) = (p_org, p_workspace, p_source, p_session)
     AND p_org = current_setting('bulls96_plugin.org_id', true)
     AND p_workspace = current_setting('bulls96_plugin.workspace_id', true)
     AND d.deleted_at IS NULL
$$;

-- Fencing drives erasure even when the completion hook or live mode is turned off.
CREATE FUNCTION sessions.linear_plugin_fence_v1() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, sessions, pg_temp AS $$
BEGIN
  PERFORM sessions.linear_plugin_lock_v1(NEW.org_id, NEW.workspace_id);
  DELETE FROM sessions.linear_plugin_outbox AS q
   WHERE (q.org_id, q.workspace_id, q.source, q.session_id) = (NEW.org_id, NEW.workspace_id, NEW.source, NEW.session_id);
  WITH removed AS (
    DELETE FROM sessions.linear_plugin_contributions AS c
     WHERE (c.org_id, c.workspace_id, c.source, c.session_id) = (NEW.org_id, NEW.workspace_id, NEW.source, NEW.session_id)
    RETURNING c.org_id, c.workspace_id, c.group_id, c.issue_id
  ), changed AS (
    UPDATE sessions.linear_plugin_comments AS m
       SET revision = m.revision + 1, next_attempt_at = now()
      FROM removed AS r
     WHERE (m.org_id, m.workspace_id, m.group_id, m.issue_id) = (r.org_id, r.workspace_id, r.group_id, r.issue_id)
    RETURNING m.group_id, m.issue_id, m.revision
  )
  INSERT INTO sessions.linear_plugin_erase_receipts (org_id, workspace_id, source, session_id, group_id, issue_id, revision)
    SELECT NEW.org_id, NEW.workspace_id, NEW.source, NEW.session_id, c.group_id, c.issue_id, c.revision FROM changed AS c;
  RETURN NEW;
END
$$;

CREATE TRIGGER linear_plugin_operator_fence AFTER INSERT ON sessions.session_erasure_fences
  FOR EACH ROW EXECUTE FUNCTION sessions.linear_plugin_fence_v1();
CREATE TRIGGER linear_plugin_user_fence AFTER INSERT ON sessions.relayfacts_erasure_fences
  FOR EACH ROW EXECUTE FUNCTION sessions.linear_plugin_fence_v1();

REVOKE ALL ON FUNCTION sessions.linear_plugin_lock_v1(text,text), sessions.linear_plugin_enqueue_v1(uuid,text[],text[]),
  sessions.linear_plugin_context_v1(text,text,text,text), sessions.linear_plugin_fence_v1()
  FROM PUBLIC, anon, authenticated, service_role;
GRANT EXECUTE ON FUNCTION sessions.linear_plugin_lock_v1(text,text), sessions.linear_plugin_context_v1(text,text,text,text)
  TO bulls96_plugin_runner;
GRANT EXECUTE ON FUNCTION sessions.linear_plugin_enqueue_v1(uuid,text[],text[]) TO service_role;

COMMIT;
