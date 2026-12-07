-- Dedicated runtime role for the self-host search-index writer
-- (SERVICE=session-pipeline-consumer).
--
-- The reconciler connects as this role and never as owner, migrator or
-- reader. Least privilege, derived from the statements the tick actually
-- issues (pointer upsert + directory projection + tombstone propagation,
-- search write + erasure, pending/high-water, ledger/marker reads):
--   * USAGE on the sessions and search_index schemas (without it every
--     sessions.* call fails 42501);
--   * exactly the table DML below (session_index_ext and the directory
--     membership tables are written directly, not only through functions);
--   * EXECUTE on the pointer functions, including the SECURITY DEFINER
--     session_publication_is_managed (the writer must call it; verify
--     allowlists exactly this one and no other SECURITY DEFINER function)
--     and session_publication_lock (every pointer upsert runs through
--     withPublicationAuthority, which locks as the writer even for
--     unmanaged manifests);
--   * a transparent RLS policy on every sessions table the writer touches
--     (the member-read policies name only `authenticated`, so without
--     these the writer sees 0 rows and reports complete wrongly; same
--     shape as the migrator's trusted policy, scoped to this role). No
--     writer policy on the search_index tables: both carry forced
--     tenant_only from the composed ensureSchema, and every search write
--     binds the tenant GUCs per scope.
--   * EXECUTE on sessions.session_publication_lock (any-scope): the lock
--     function takes only a manifest body and delegates to
--     ingest_publication_scope, which re-checks publication authority
--     itself; the writer calls it exactly where the composed tick needs
--     the lock. Accepted residual risk (recorded, reviewable): the grant
--     itself is not tenant-scoped, so a bug that calls it outside the
--     tick would run unscoped — bounded by review plus the as-role live
--     42501 proofs, and any tenant-scoped tightening later needs no
--     writer change.
--
-- Run as the schema owner INSIDE the bootstrap's single transaction (the
-- bootstrap holds the advisory lock and rolls everything back on failure).
-- This file holds no BEGIN/COMMIT of its own: its own COMMIT would end the
-- outer transaction early, drop the lock and lock_timeout, and leave a
-- partial commit behind when verify later fails. Grants and writer policies
-- converge on rerun, per object and only where the catalog differs: an object
-- whose writer ACL (or policy) is already exact is left untouched; a drifted
-- one is revoked first, then granted exactly (or its policy recreated). A
-- converged rerun therefore issues no GRANT, REVOKE or policy DDL at all and
-- reports one "unchanged" NOTICE per object, then section counts (object
-- names and counts only).
--
-- Authority: creating the role, or promoting the migrate-provisioned bare
-- NOLOGIN role, needs CREATEROLE (PostgreSQL 16+: plus the creator ADMIN
-- edge). A rerun against an already-claimed role (LOGIN NOINHERIT with
-- exactly the global statement_timeout=60s claim) alters no role attribute
-- or setting, so it needs only ownership of the sessions and search_index
-- schemas: an owner that dropped its temporary CREATEROLE after the first
-- bootstrap can still rerun this file.
--
--   psql -v ON_ERROR_STOP=1 -X -d <the HoopDb database> -f supabase/bootstrap/session_consumer_role.sql
--   psql -X -d <the HoopDb database> -c '\password search_consumer_runtime'
--   psql -v ON_ERROR_STOP=1 -X -d <the HoopDb database> -f supabase/bootstrap/session_consumer_role_verify.sql
DO $role$
DECLARE
  v_name text := 'search_consumer_runtime';
  r pg_roles%ROWTYPE;
  v_created boolean := false;
  v_probe record;
  v_password_present boolean;
  v_probe_source constant text := $expected_probe$
DECLARE caller_oid oid; target_oid oid; target_login boolean; present boolean;
BEGIN
  SELECT oid INTO caller_oid FROM pg_catalog.pg_roles
    WHERE rolname=session_user AND rolcreaterole AND NOT rolsuper AND NOT rolbypassrls;
  IF caller_oid IS NULL OR current_setting('role') <> 'none'
     OR NOT EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity WHERE pid=pg_backend_pid() AND usename=session_user)
     OR (SELECT count(*) FROM pg_catalog.pg_namespace WHERE nspname IN ('sessions','search_index') AND nspowner=caller_oid) <> 2 THEN
    RAISE EXCEPTION USING ERRCODE='42501', MESSAGE='consumer credential probe: caller refused';
  END IF;
  SELECT oid,rolcanlogin,rolpassword IS NOT NULL INTO target_oid,target_login,present
    FROM pg_catalog.pg_authid WHERE rolname='search_consumer_runtime';
  IF target_oid IS NULL OR target_login THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='consumer credential probe: bare fixed role required';
  END IF;
  IF current_setting('server_version_num')::integer >= 160000 THEN
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_auth_members WHERE roleid=target_oid AND member=caller_oid
                   AND admin_option AND NOT inherit_option AND NOT set_option) THEN
      RAISE EXCEPTION USING ERRCODE='42501', MESSAGE='consumer credential probe: creator authority required';
    END IF;
  ELSE
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_auth_members WHERE roleid=target_oid AND member=caller_oid AND admin_option) THEN
      RAISE EXCEPTION USING ERRCODE='42501', MESSAGE='consumer credential probe: creator authority required';
    END IF;
  END IF;
  RETURN present;
END
$expected_probe$;
  v_version integer := current_setting('server_version_num')::integer;
BEGIN
  -- Never create or elevate a privileged/built-in name under this file: a
  -- future edit renaming v_name to one of these must fail closed here,
  -- before any role lookup or grant.
  IF v_name IN ('public', 'anon', 'authenticated', 'postgres', 'supabase_admin', 'bulls96_read_api')
     OR left(v_name, 3) = 'pg_' THEN
    RAISE EXCEPTION USING ERRCODE = '55000',
      MESSAGE = format('bootstrap %s: refusing a reserved role name', v_name),
      HINT = 'This file manages only the dedicated search_consumer_runtime role.';
  END IF;
  SELECT * INTO r FROM pg_roles WHERE rolname = v_name;
  IF NOT FOUND THEN
    CREATE ROLE search_consumer_runtime LOGIN NOINHERIT NOBYPASSRLS NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION;
    v_created := true;
    SELECT * INTO r FROM pg_roles WHERE rolname = v_name;
  END IF;
  -- An existing role is otherwise never altered: it must match the spec,
  -- except for LOGIN, where the migrate-provisioned bare NOLOGIN role
  -- (supabase/bootstrap/session_consumer_roles.sql) is promoted by the
  -- ALTER ROLE LOGIN below as the operator-authorized claim. Anything else
  -- fails closed.
  IF r.rolinherit OR r.rolbypassrls OR r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolreplication THEN
    RAISE EXCEPTION USING ERRCODE = '55000',
      MESSAGE = format('bootstrap %s: the role exists with different attributes', v_name),
      HINT = 'Nothing was changed. Fix or drop the role by hand (an operator decision), then rerun.';
  END IF;
  -- The creator edge: a CREATEROLE non-superuser invoker unavoidably becomes
  -- a member of the role WITH ADMIN OPTION (observed on real PG15/16/17;
  -- INHERIT/SET flags exist only on PG16+ so PG15 checks the admin flag).
  -- Superuser creators get no such edge on 16+. Tolerate exactly that row
  -- when the member is the invoker; the writer itself must never be a member
  -- of another role, and any other membership fails closed.
  IF v_version >= 160000 THEN
    IF EXISTS (SELECT 1 FROM pg_auth_members a JOIN pg_roles m ON m.oid = a.member
               WHERE (a.roleid = r.oid OR a.member = r.oid)
                 AND NOT (a.roleid = r.oid AND m.rolname = current_user AND a.admin_option
                          AND NOT a.inherit_option AND NOT a.set_option)) THEN
      RAISE EXCEPTION USING ERRCODE = '55000',
        MESSAGE = format('bootstrap %s: the role has memberships beyond the creator edge', v_name),
        HINT = 'Nothing was changed. Revoke the membership by hand (an operator decision), then rerun.';
    END IF;
  ELSE
    IF EXISTS (SELECT 1 FROM pg_auth_members a JOIN pg_roles m ON m.oid = a.member
               WHERE (a.roleid = r.oid OR a.member = r.oid)
                 AND NOT (a.roleid = r.oid AND m.rolname = current_user AND a.admin_option)) THEN
      RAISE EXCEPTION USING ERRCODE = '55000',
        MESSAGE = format('bootstrap %s: the role has memberships beyond the creator edge', v_name),
        HINT = 'Nothing was changed. Revoke the membership by hand (an operator decision), then rerun.';
    END IF;
  END IF;
  -- Promotion edge: the first LOGIN must start from a clean bare role. Refuse
  -- any pre-existing setting (even statement_timeout itself: the claim marker
  -- is recorded by this step, not inherited), because extras would survive
  -- into every genuine writer login. An already-LOGIN role skips this edge:
  -- reruns converge through the revoke-first grants below and the verify
  -- file's exact-settings pin.
  IF NOT r.rolcanlogin THEN
    IF EXISTS (SELECT 1 FROM pg_db_role_setting WHERE setrole = r.oid) THEN
      RAISE EXCEPTION USING ERRCODE = '55000',
        MESSAGE = format('bootstrap %s: refusing to promote a role with pre-existing settings', v_name),
        HINT = 'Nothing was changed. Reset the role settings by hand (an operator decision), then rerun.';
    END IF;
    -- pg_roles.rolpassword is ALWAYS masked, including a NULL credential.
    -- Read pg_authid directly where authorized. A non-superuser requires the
    -- explicit fixed-role operator helper, validated below before invocation.
    -- Missing/changed code or ACLs refuse; no catalog-wide SELECT is granted.
    IF r.rolvaliduntil IS NOT NULL THEN
      RAISE EXCEPTION USING ERRCODE = '55000',
        MESSAGE = format('bootstrap %s: refusing to promote a role with a pre-existing validity', v_name),
        HINT = 'Nothing was changed. Investigate the existing credential; do not clear it to bypass promotion admission.';
    END IF;
    BEGIN
      PERFORM 1 FROM pg_authid a WHERE a.oid = r.oid AND a.rolpassword IS NOT NULL;
      IF FOUND THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
          MESSAGE = format('bootstrap %s: refusing to promote a role with a pre-existing password', v_name),
          HINT = 'Nothing was changed. Investigate the existing credential; do not clear it to bypass promotion admission.';
      END IF;
    EXCEPTION WHEN insufficient_privilege THEN
      SELECT p.*, n.nspowner AS schema_owner, n.nspacl AS schema_acl INTO v_probe
        FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n ON n.oid=p.pronamespace
       WHERE n.nspname='session_consumer_bootstrap_private' AND p.proname='consumer_has_password'
         AND p.pronargs=0;
      IF NOT FOUND OR NOT v_probe.prosecdef OR v_probe.prorettype <> 'boolean'::regtype
         OR v_probe.prokind <> 'f' OR v_probe.provolatile <> 's' OR v_probe.proisstrict OR v_probe.proleakproof
         OR v_probe.proparallel <> 'u' OR v_probe.proretset OR v_probe.prosupport <> 0
         OR v_probe.pronargdefaults <> 0 OR v_probe.prosrc <> v_probe_source
         OR v_probe.proconfig IS DISTINCT FROM ARRAY['search_path=pg_catalog']::text[]
         OR v_probe.prolang <> (SELECT oid FROM pg_catalog.pg_language WHERE lanname='plpgsql')
         OR v_probe.proowner <> v_probe.schema_owner
         OR NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE oid=v_probe.proowner AND rolsuper)
         OR (SELECT count(*) FROM pg_catalog.pg_proc WHERE pronamespace=v_probe.pronamespace) <> 1
         OR EXISTS (SELECT 1 FROM pg_catalog.pg_class WHERE relnamespace=v_probe.pronamespace)
         OR EXISTS (SELECT 1 FROM pg_catalog.aclexplode(COALESCE(v_probe.proacl,pg_catalog.acldefault('f',v_probe.proowner))) a
                     WHERE a.grantee <> v_probe.proowner AND NOT (a.grantee=current_user::regrole AND a.privilege_type='EXECUTE' AND NOT a.is_grantable))
         OR EXISTS (SELECT 1 FROM pg_catalog.aclexplode(COALESCE(v_probe.schema_acl,pg_catalog.acldefault('n',v_probe.schema_owner))) a
                     WHERE a.grantee <> v_probe.schema_owner AND NOT (a.grantee=current_user::regrole AND a.privilege_type='USAGE' AND NOT a.is_grantable)) THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='consumer bootstrap: trusted credential probe unavailable',
          HINT='A privileged operator must install the exact session_consumer_credential_probe.sql prerequisite. No role was promoted.';
      END IF;
      EXECUTE 'SELECT session_consumer_bootstrap_private.consumer_has_password()' INTO v_password_present;
      IF v_password_present IS DISTINCT FROM false THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='consumer bootstrap: refusing a pre-existing or unknown password';
      END IF;
    END;
  ELSIF NOT v_created THEN
    -- An existing LOGIN must already carry the exact operator claim. Do not
    -- bless an unrelated LOGIN by writing the timeout marker for the first time.
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_db_role_setting WHERE setrole=r.oid AND setdatabase=0 AND setconfig=ARRAY['statement_timeout=60s']::text[])
       OR EXISTS (SELECT 1 FROM pg_catalog.pg_db_role_setting WHERE setrole=r.oid AND NOT (setdatabase=0 AND setconfig=ARRAY['statement_timeout=60s']::text[])) THEN
      RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='consumer bootstrap: existing LOGIN lacks the exact operator claim';
    END IF;
  END IF;
END
$role$;
-- PostgreSQL 16+ lets only a superuser name SUPERUSER or REPLICATION in ALTER
-- ROLE, even as NOSUPERUSER/NOREPLICATION (and BYPASSRLS needs BYPASSRLS).
-- CREATE ROLE above sets the safe attributes; here LOGIN NOINHERIT and the
-- statement_timeout claim marker are written, which also promotes the
-- migrate-provisioned bare NOLOGIN role to the dedicated LOGIN exactly once,
-- by running this operator step. Both ALTERs need CREATEROLE (PostgreSQL
-- 16+: plus the creator ADMIN edge), so they run only while the role is not
-- yet claimed: just created above, or the bare role being promoted. A
-- converged rerun (LOGIN, NOINHERIT and exactly the one global claim row;
-- the block above already refuses any other existing LOGIN) skips them and
-- changes nothing, so an owner without CREATEROLE can rerun the bootstrap.
-- session_consumer_role_verify.sql fails if an existing role has SUPERUSER,
-- CREATEDB, CREATEROLE, REPLICATION, BYPASSRLS or INHERIT.
DO $claim$
DECLARE
  r pg_catalog.pg_roles%ROWTYPE;
BEGIN
  SELECT * INTO r FROM pg_catalog.pg_roles WHERE rolname = 'search_consumer_runtime';
  IF NOT FOUND OR NOT r.rolcanlogin OR r.rolinherit
     OR NOT EXISTS (SELECT 1 FROM pg_catalog.pg_db_role_setting WHERE setrole=r.oid AND setdatabase=0 AND setconfig=ARRAY['statement_timeout=60s']::text[])
     OR EXISTS (SELECT 1 FROM pg_catalog.pg_db_role_setting WHERE setrole=r.oid AND NOT (setdatabase=0 AND setconfig=ARRAY['statement_timeout=60s']::text[])) THEN
    ALTER ROLE search_consumer_runtime LOGIN NOINHERIT;
    -- Backstop matching the writer transactions' own SET LOCAL (60s); the
    -- pointer publication sets tighter locals per statement.
    ALTER ROLE search_consumer_runtime SET statement_timeout = '60s';
  END IF;
END
$claim$;

-- Grants, catalog-checked per object. Each object's direct ACL entries for
-- the writer are read first (aclexplode; column ACLs too for tables). When
-- they already equal exactly the privileges below, with no grant option and
-- no column grant, the object is left alone: no REVOKE, no GRANT, so a rerun
-- against a converged database rewrites no catalog row and contends with no
-- live session (an upgrade's rerun otherwise raced the previous release's
-- writers). Any difference (a missing grant, an extra privilege, a grant
-- option, a column grant) converges that object exactly as before: REVOKE ALL
-- (which also clears its column grants), then GRANT exactly the list.
-- Spec rows are kind|object|privileges|mode:
--   exact     revoke-first convergence; the object must exist (a missing one
--             fails with the same 3F000/42P01/42883 a plain GRANT raises);
--   optional  the same, skipped when the function does not exist (older schema
--             prefixes remain supported while enforcement is off);
--   ensure    grant only when absent, never revoke (the search vector, which
--             a migration may also grant).
-- What each privilege is for:
--   * schema USAGE on sessions and search_index (without it every sessions.*
--     call fails 42501);
--   * ledger + marker reads the runWorker readiness gate needs (read-only, no
--     membership borrowed);
--   * the pointer surface: exactly what the tick issues, including the
--     SECURITY DEFINER session_publication_is_managed and its lock;
--   * the operator erase and Azure namespace writers (#174327: qualified
--     namespace stamping is private to this configured writer), when the
--     applied schema has them;
--   * the repo catalog the pointer upsert maintains through invoker helpers
--     (resolve_repo reads repo_live, the directory project_name trigger reads
--     legacy_remote); session_directory_search_text rebuilds search_text
--     inline, and the partial expression index
--     session_directory_tenant_project_text_trgm_idx evaluates
--     session_directory_project_text as the writing role (migration
--     20261105045030);
--   * directory projection + tombstone propagation (direct DML). The
--     projector reads resurrection fences to gate stale resurrections; the
--     catalog write diffs existing edges first, so agents/relationships carry
--     SELECT too;
--   * fanout enqueue: INSERT-only on pipeline_jobs (the writer never reads,
--     claims or deletes queue rows);
--   * directory event watermarks: INSERT on event_pending is required because
--     the AFTER trigger on session_index (session_directory_events_changed,
--     SECURITY INVOKER) inserts the dirty marker as the writer;
--   * the search write surface: DELETE on transcript_events (synchronous
--     erasure) and on projection_state (the tombstone backstop retires erasure
--     residue atomically);
--   * the writer's own durable tables (owner-created by the bootstrap Job).
DO $grants$
DECLARE
  v_role constant oid := 'search_consumer_runtime'::regrole;
  v_spec constant text[] := ARRAY[
    'schema|sessions|USAGE|exact',
    'schema|search_index|USAGE|exact',
    'table|sessions.__96bulls_migrations|SELECT|exact',
    'table|sessions.__96bulls_role_validation|SELECT|exact',
    'table|sessions.session_index|SELECT,INSERT,UPDATE,DELETE|exact',
    'table|sessions.session_index_ext|SELECT,INSERT,UPDATE|exact',
    'function|sessions.upsert_session_index(jsonb)|EXECUTE|exact',
    'function|sessions.session_index_batch(jsonb)|EXECUTE|exact',
    'function|sessions.session_publication_is_managed(text, text, text, text, text)|EXECUTE|exact',
    'function|sessions.session_publication_lock(jsonb)|EXECUTE|exact',
    'function|sessions.ingest_operator_runtime_upsert(jsonb,text,text)|EXECUTE|optional',
    'function|sessions.upsert_session_index_azure(jsonb,text)|EXECUTE|optional',
    'function|sessions.ingest_operator_runtime_upsert_azure(jsonb,text,text,text)|EXECUTE|optional',
    'function|sessions.applied_repo_evidence(jsonb, jsonb)|EXECUTE|exact',
    'function|sessions.canonical_remote(text)|EXECUTE|exact',
    'function|sessions.clean_root_commit(text)|EXECUTE|exact',
    'function|sessions.lock_repo_catalog(text)|EXECUTE|exact',
    'function|sessions.resolve_repo(text, text, text, timestamp with time zone)|EXECUTE|exact',
    'function|sessions.repo_live(text, uuid)|EXECUTE|exact',
    'function|sessions.legacy_remote(text)|EXECUTE|exact',
    'function|sessions.session_directory_search_text(text, text, text, text, text, text, text, text)|EXECUTE|exact',
    'function|sessions.session_directory_project_text(text, text, text)|EXECUTE|exact',
    'table|sessions.repos|SELECT,INSERT,UPDATE|exact',
    'table|sessions.repo_names|SELECT,INSERT,UPDATE|exact',
    'table|sessions.session_directory_resurrection_fences|SELECT|exact',
    'table|sessions.session_directory|SELECT,INSERT,UPDATE,DELETE|exact',
    'table|sessions.session_directory_users|SELECT,INSERT,UPDATE,DELETE|exact',
    'table|sessions.session_directory_machines|SELECT,INSERT,UPDATE,DELETE|exact',
    'table|sessions.session_briefs|SELECT|exact',
    'table|sessions.session_directory_agents|SELECT,INSERT,UPDATE,DELETE|exact',
    'table|sessions.session_directory_relationships|SELECT,INSERT,UPDATE,DELETE|exact',
    'table|sessions.pipeline_jobs|INSERT|exact',
    'table|sessions.session_directory_event_pending|SELECT,INSERT,UPDATE|exact',
    'table|sessions.session_directory_event_times|SELECT,INSERT,DELETE|exact',
    'table|search_index.transcript_events|SELECT,INSERT,UPDATE,DELETE|exact',
    'table|search_index.projection_state|SELECT,INSERT,UPDATE,DELETE|exact',
    'function|search_index.transcript_search_vector_v1(text,text,text,text[],text[])|EXECUTE|ensure',
    'table|sessions.search_consumer_pending|SELECT,INSERT,UPDATE,DELETE|exact',
    'table|sessions.search_consumer_progress|SELECT,INSERT,UPDATE|exact'
  ];
  v_item text;
  v_kind text;
  v_obj text;
  v_want text;
  v_mode text;
  v_wanted text;
  v_have text;
  v_oid oid;
  v_acl aclitem[];
  v_target text;
  v_column_grant boolean;
  v_unchanged integer := 0;
  v_converged integer := 0;
BEGIN
  FOREACH v_item IN ARRAY v_spec LOOP
    v_kind := split_part(v_item, '|', 1);
    v_obj := split_part(v_item, '|', 2);
    v_want := split_part(v_item, '|', 3);
    v_mode := split_part(v_item, '|', 4);
    v_column_grant := false;
    IF v_kind = 'schema' THEN
      SELECT n.oid, n.nspacl INTO v_oid, v_acl FROM pg_catalog.pg_namespace n WHERE n.nspname = v_obj;
      IF NOT FOUND THEN
        RAISE EXCEPTION USING ERRCODE = '3F000', MESSAGE = format('schema "%s" does not exist', v_obj);
      END IF;
      v_target := 'SCHEMA ' || quote_ident(v_obj);
    ELSIF v_kind = 'table' THEN
      v_oid := v_obj::regclass;  -- 42P01 when missing, as the plain GRANT raised
      SELECT c.relacl INTO v_acl FROM pg_catalog.pg_class c WHERE c.oid = v_oid;
      v_column_grant := EXISTS (
        SELECT 1 FROM pg_catalog.pg_attribute a CROSS JOIN pg_catalog.aclexplode(a.attacl) x
         WHERE a.attrelid = v_oid AND a.attnum > 0 AND NOT a.attisdropped AND x.grantee = v_role);
      v_target := 'TABLE ' || v_oid::regclass::text;
    ELSE
      v_oid := to_regprocedure(v_obj);
      IF v_oid IS NULL THEN
        IF v_mode IN ('optional', 'ensure') THEN CONTINUE; END IF;
        v_oid := v_obj::regprocedure;  -- 42883 when missing, as the plain GRANT raised
      END IF;
      SELECT p.proacl INTO v_acl FROM pg_catalog.pg_proc p WHERE p.oid = v_oid;
      v_target := 'FUNCTION ' || v_oid::regprocedure::text;
    END IF;
    SELECT coalesce(string_agg(w, ',' ORDER BY w), '') INTO v_wanted
      FROM unnest(string_to_array(v_want, ',')) AS w;
    -- aclexplode(NULL) yields no rows: a default ACL never names the writer.
    SELECT coalesce(string_agg(p, ',' ORDER BY p), '') INTO v_have
      FROM (SELECT DISTINCT x.privilege_type || CASE WHEN x.is_grantable THEN '*' ELSE '' END AS p
              FROM pg_catalog.aclexplode(v_acl) x WHERE x.grantee = v_role) AS held;
    IF v_mode = 'ensure' THEN
      IF v_have LIKE '%' || v_wanted || '%' THEN
        v_unchanged := v_unchanged + 1;
        RAISE NOTICE 'search_consumer_runtime bootstrap: unchanged grant on %', v_obj;
      ELSE
        EXECUTE format('GRANT %s ON %s TO search_consumer_runtime', v_want, v_target);
        v_converged := v_converged + 1;
        RAISE NOTICE 'search_consumer_runtime bootstrap: converged grant on %', v_obj;
      END IF;
    ELSIF v_have = v_wanted AND NOT v_column_grant THEN
      v_unchanged := v_unchanged + 1;
      RAISE NOTICE 'search_consumer_runtime bootstrap: unchanged grant on %', v_obj;
    ELSE
      EXECUTE format('REVOKE ALL ON %s FROM search_consumer_runtime', v_target);
      EXECUTE format('GRANT %s ON %s TO search_consumer_runtime', v_want, v_target);
      v_converged := v_converged + 1;
      RAISE NOTICE 'search_consumer_runtime bootstrap: converged grant on %', v_obj;
    END IF;
  END LOOP;
  RAISE NOTICE 'search_consumer_runtime bootstrap: grants unchanged=% converged=%', v_unchanged, v_converged;
END
$grants$;

-- Transparent RLS for the writer: PERMISSIVE FOR ALL USING (true), one policy
-- per RLS-enabled table the tick touches. Without these the member-read
-- policies (TO authenticated only) leave the writer blind: reconcile, the
-- freshness self-check and the tombstone backstop all return empty and the
-- tick wrongly reports complete. Catalog-checked: a table whose
-- search_consumer_trusted policy is already exactly this definition is left
-- alone (DROP/CREATE POLICY take ACCESS EXCLUSIVE on the table even when
-- nothing changes); a missing or drifted one is dropped and recreated. Verify
-- fails on any other writer-targeted policy.
DO $policies$
DECLARE
  v_role constant oid := 'search_consumer_runtime'::regrole;
  v_tables text[] := ARRAY[
    'sessions.session_index',
    'sessions.session_index_ext',
    'sessions.session_directory',
    'sessions.session_directory_users',
    'sessions.session_directory_machines',
    'sessions.session_directory_agents',
    'sessions.session_directory_relationships',
    'sessions.session_briefs',
    'sessions.session_directory_event_pending',
    'sessions.session_directory_event_times',
    'sessions.session_directory_resurrection_fences',
    'sessions.pipeline_jobs',
    'sessions.repos',
    'sessions.repo_names'
  ];
  v_search_tables text[] := ARRAY[
    'search_index.transcript_events',
    'search_index.projection_state'
  ];
  v_table text;
  v_rel oid;
  v_unchanged integer := 0;
  v_converged integer := 0;
BEGIN
  FOREACH v_table IN ARRAY v_tables LOOP
    v_rel := v_table::regclass;
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_policy p
                WHERE p.polrelid = v_rel AND p.polname = 'search_consumer_trusted'
                  AND p.polcmd = '*' AND p.polpermissive AND p.polroles = ARRAY[v_role]::oid[]
                  AND pg_catalog.pg_get_expr(p.polqual, p.polrelid) = 'true'
                  AND pg_catalog.pg_get_expr(p.polwithcheck, p.polrelid) = 'true') THEN
      v_unchanged := v_unchanged + 1;
      RAISE NOTICE 'search_consumer_runtime bootstrap: unchanged policy on %', v_table;
    ELSE
      EXECUTE format('DROP POLICY IF EXISTS search_consumer_trusted ON %s', v_rel::regclass);
      EXECUTE format('CREATE POLICY search_consumer_trusted ON %s AS PERMISSIVE FOR ALL TO search_consumer_runtime USING (true) WITH CHECK (true)', v_rel::regclass);
      v_converged := v_converged + 1;
      RAISE NOTICE 'search_consumer_runtime bootstrap: converged policy on %', v_table;
    END IF;
  END LOOP;
  -- A previous install may have left a writer policy on the search tables;
  -- drop it so the tenant_only policies are the only gate. None is created.
  FOREACH v_table IN ARRAY v_search_tables LOOP
    v_rel := v_table::regclass;
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_policy WHERE polrelid = v_rel AND polname = 'search_consumer_trusted') THEN
      EXECUTE format('DROP POLICY search_consumer_trusted ON %s', v_rel::regclass);
      v_converged := v_converged + 1;
      RAISE NOTICE 'search_consumer_runtime bootstrap: converged policy on %', v_table;
    ELSE
      v_unchanged := v_unchanged + 1;
      RAISE NOTICE 'search_consumer_runtime bootstrap: unchanged policy on %', v_table;
    END IF;
  END LOOP;
  RAISE NOTICE 'search_consumer_runtime bootstrap: policies unchanged=% converged=%', v_unchanged, v_converged;
END
$policies$;
