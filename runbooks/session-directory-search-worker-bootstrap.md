# Bootstrapping and validating the session directory search Worker role

`supabase/migrations/20261030020000_session_directory_short_summary.sql` needs the role
`session_directory_search_worker` to exist before it runs, and it neither creates nor
alters that role. Creating a role needs CREATEROLE, and on PostgreSQL 16+ setting a role
parameter also needs ADMIN OPTION on the role. A least-privilege migration owner (CNPG
`hoop`) has neither. So a privileged step provisions the role, and the migration only
verifies it. If the role is absent, the migration fails with `42704`. If it differs from
the spec, the migration fails with `55000`, naming every violation. Either way it fails
before any DDL, so nothing is applied.

The migration's guard runs only once, because the ledger then skips the file. So every
deploy runs two separate checks:

| Phase        | File                                                            | When                                                 | Run as                                                     | Checks                                                                                           |
| ------------ | --------------------------------------------------------------- | ---------------------------------------------------- | ---------------------------------------------------------- | ------------------------------------------------------------------------------------------------ |
| 1. bootstrap | `supabase/bootstrap/session_directory_search_worker.sql`        | before every migrate                                 | a superuser; PG15 CREATEROLE; or the Supabase-only wrapper | provisions the bare role if absent; otherwise verifies the role spec and the exact creator edge. |
| 2. verify    | `supabase/bootstrap/session_directory_search_worker_verify.sql` | after every migrate, once all migrations are applied | any role that can read the catalogs (`hoop` is enough)     | the role spec plus the exact direct-grant allowlist. Read-only.                                  |

Nothing here runs automatically against a real database. Every apply needs Khaliq's
explicit OK.

## Interface (stable; deploy-time provisioning is not wired yet: helm-charts #24 owns the Job)

**Deploy order:** phase 1 (superuser), then `hoopdb-migrate` (which runs phase 2 and records PASS; see the readiness marker below). Each step uses
`psql -v ON_ERROR_STOP=1 -X -f <file>` against the HoopDb or Supabase database, and the
deploy stops at the first non-zero exit. Both files are single atomic `DO` blocks.

Role spec (both phases):

| Item     | Value                                                                                                                                                                                                                                                                                                 |
| -------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Role     | `session_directory_search_worker`                                                                                                                                                                                                                                                                     |
| Attrs    | `NOLOGIN NOINHERIT NOBYPASSRLS NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION`                                                                                                                                                                                                                     |
| Settings | exactly one row in `pg_db_role_setting`: `setdatabase = 0`, `setconfig = {statement_timeout=2s}`. Other spellings (`2000ms`, `2000`), other values, extra settings and per-database settings are all refused.                                                                                         |
| Members  | it is a member of no role. Allowed members are the separately approved `authenticator` binding, and only in `supabase` mode on PG16+, the unavoidable `postgres` creator edge: grantor `supabase_admin` with `rolsuper = true`, ADMIN true, INHERIT false and SET false. Every other edge is refused. |

Phase 1, `session_directory_search_worker.sql`:

| Item    | Value                                                                                                                     |
| ------- | ------------------------------------------------------------------------------------------------------------------------- |
| Does    | creates the role to spec if it is absent; otherwise verifies it. It never alters an existing role.                        |
| Run as  | a superuser; a PG15 CREATEROLE role; or Supabase PG16+ `postgres` through `session_directory_search_worker_supabase.sql`. |
| Success | exit 0: the role exists to spec.                                                                                          |
| Failure | `42501`: this caller may not create the role. `55000`: an existing role differs. Nothing is changed.                      |

Phase 2, `session_directory_search_worker_verify.sql`:

| Item                               | Value                                                                                                                                                                                                                                                                                                                                                                                                                       |
| ---------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Required direct grants             | exactly: `USAGE` on schema `sessions`, and `EXECUTE` on each approved RPC, none `WITH GRANT OPTION`.                                                                                                                                                                                                                                                                                                                        |
| Approved RPCs (this migration set) | `sessions.search_session_directory(text, text, text, text, text, boolean, text, text, text, text, text, timestamptz, timestamptz, text, timestamptz, text, text, text, integer)` (from `20261030020000`); `sessions.session_directory_pointers(text, text, text)` and `sessions.session_directory_readiness()` (from `20261031001000`); `sessions.list_session_directory(text, text[], text[], text, text[], text, timestamptz, timestamptz, timestamptz, timestamptz, text[], text[], timestamptz, text, text, integer)` and `sessions.session_directory_activity(text, timestamptz, timestamptz)` (from `20261101050000`); `sessions.session_brief(text, text, text)` (from `20261102000000`). A migration that adds, removes or re-signs one updates the list in the same change. |
| Missing or redefined               | an approved RPC that is missing, or a function of the same name with another signature, fails. The allowlist never shrinks to match the database.                                                                                                                                                                                                                                                                           |
| Everything else                    | no direct reference to the role (`pg_shdepend`) in any database of the cluster; effective privileges are checked in the current database only: no owned objects; no table, column, sequence, function, schema, database, type, language, large object, parameter, foreign server or tablespace privileges; no default privileges; no RLS policies.                                                                          |
| One database per cluster           | roles are cluster-wide, and phase 2 can't see other databases' catalogs. So any reference to the role from another database of the same cluster (for example a second migrated copy) fails closed. Keep the migration set in one database per cluster, as the CNPG HoopDb cluster and a Supabase project do.                                                                                                                |
| PUBLIC                             | only aclitems that name this role count. Privileges it gets through PUBLIC are not its own grants and are ignored.                                                                                                                                                                                                                                                                                                          |
| Success                            | exit 0. It changes nothing.                                                                                                                                                                                                                                                                                                                                                                                                 |
| Failure                            | `55000`, naming every violation. Nothing is changed; the deploy must stop and an operator decides the fix.                                                                                                                                                                                                                                                                                                                  |

Phase 1 creates no membership when a superuser runs it. On PostgreSQL 16+, Supabase's
non-superuser CREATEROLE `postgres` necessarily receives ADMIN on a custom role, recorded
with grantor `supabase_admin`. The Supabase wrapper binds `hoopdb.db_mode=supabase`; phase
1, the migration guard, phase 2 and the live gate then accept only that frozen catalog
shape. `postgres` cannot inherit or SET the dedicated role, but ADMIN plus CREATEROLE
means it can grant or drop it. That residual administrative capability is explicit and
is never accepted in local or selfhosted mode. A grant made after PASS is caught by the
next live Worker phase-2 probe; a runtime-role grant is caught by the next migrator
preflight.

## Readiness (what makes a reader ready)

A reader is ready only when all three hold:

1. the ledger is complete;
2. the marker in `sessions.__96bulls_role_validation` is `'pass'` for the reader's own
   migration-set generation;
3. phase 2 passes **live**, on this check.

The marker is generation, coordination and audit evidence, never the sole authority. A
grant added after a PASS fails the next check with no migrator involved. The same rule
gates `waitForSchema` (startup), worker startup, every worker `/readyz` probe, every
ingest `/readyz` probe, and the worker's claim loop before it takes new work.

The check (`schemaVerdict` in `src/shared/db.ts`) is one transaction, `READ ONLY`
and pinned to `READ COMMITTED`, in this order:

1. the ledger (`schema_pending` if incomplete);
2. the marker (`validation_pending` unless `'pass'` for this generation; phase 2 is
   then skipped, so nothing becomes ready without it);
3. phase 2 (`role_validation_failed` with its SQLSTATE on any error); then the live
   `sessions` function boundary: no function EXECUTE-able through PUBLIC or by the runtime
   role (`55000`; see "Function boundary");
4. the marker again, as the **final read** (`validation_pending` unless still `'pass'`
   for this generation).

`READ COMMITTED` is deliberate. Every statement takes a fresh snapshot, so the final read
sees a migrator that set the marker to `'pending'` while phase 2 was running. Under
`REPEATABLE READ` it would reuse the first snapshot and miss that change.

- **One source:** it executes `supabase/bootstrap/session_directory_search_worker_verify.sql`,
  the same file the migrator runs and `mark_pass.sql` includes with `\ir`.
- **Bounded:** the transaction has its own `statement_timeout`
  (`HOOPDB_ROLE_GATE_TIMEOUT_MS`, default 2000). Values outside 1..10000, or non-integers,
  close the gate (`gate_timeout_invalid`) rather than running unbounded.
- **No lock, no cache:** it never takes the migrator's advisory lock, so a long migrate
  never blocks a probe, and it runs on every probe and before every claim.
- **Its own role:** it runs as the role the service connects as (`HOOPDB_URL`). That
  role needs SELECT on the ledger and the marker table. Phase 2 reads only PUBLIC-readable
  catalogs: `pg_roles`, `pg_auth_members`, `pg_db_role_setting`, `pg_shdepend`,
  `pg_namespace`, `pg_proc`, `pg_database` and `pg_default_acl`.
- **Fails closed:** any error closes the gate, is logged with its SQLSTATE and stage
  (`live role validation gate closed`) and makes the reader not ready. That covers a
  violation (`55000`), an unreadable catalog (`42501`), a timeout (`57014`) and a lost
  connection.

**Current-tick semantics.** A verdict holds as of its final read and only for the one
action it gates: one probe response, or one claim. The worker checks the gate again
before every stage's claim and before its side tick, so a gate that closes mid-tick stops
the next claim.

The most a closing gate can leave running is the batch claimed just before it closed:
at most `WORKER_BATCH_SIZE` messages (default 10) of one stage. That batch runs to
completion inside its poll call (acked, retried or dead-lettered). If the worker
crashes, the batch is redelivered when its lease (`WORKER_LEASE_SECONDS`, default 300)
expires. So the window is one batch's processing time. While the gate is closed the
worker claims nothing, and it resumes on the first check that passes.

Record format, the contract for #75's external verifier:

| Column       | Type and value                                                                                                                                                                                                                                            |
| ------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `name`       | `text PRIMARY KEY`, always `'session_directory_search_worker'`                                                                                                                                                                                            |
| `generation` | `text NOT NULL`: sha256 hex of the migration set (every `supabase/migrations` and `src/hoopdb/migrations` file by name and sha256, plus the phase 2 verifier). Print it with `bun src/hoopdb/migrate.ts --generation` from the same image as the readers. |
| `status`     | `text NOT NULL`, `'pending'` or `'pass'`                                                                                                                                                                                                                  |
| `updated_at` | `timestamptz NOT NULL`                                                                                                                                                                                                                                    |

Transitions:

1. The migrator takes `pg_advisory_lock(961996, 1)`, so concurrent migrators run one at a
   time. Before any migration step, it writes `('pending', <its generation>)` and
   commits. From that moment, every reader is non-ready.
2. Phase 2 and the change to `'pass'` happen in one transaction, still under the lock, and
   only for the generation that is pending. Nothing else writes `'pass'`.
3. Anything else leaves the row `'pending'`: a crash mid-migration, a migration failure, a
   phase 2 failure, or a failure between the last migration commit and phase 2. The
   next migrator for that image starts again at step 1.
4. A `'pass'` for a different generation (a stale earlier PASS, or another image's)
   is not ready for these readers.

**With the in-process verifier off** (`HOOPDB_ROLE_VERIFY=false`), the migrator still
writes `'pending'` but never `'pass'`. Only an external verifier can then make the
readers ready, by running, after migrate:

```sh
GEN=$(bun src/hoopdb/migrate.ts --generation)
psql -v ON_ERROR_STOP=1 -X -v generation="$GEN" \
  -f supabase/bootstrap/session_directory_search_worker_mark_pass.sql
```

In one transaction, that script:

- takes the same advisory lock (`pg_advisory_xact_lock(961996, 1)`);
- runs phase 2;
- sets `'pass'` only if the row is `'pending'` for exactly `$GEN`.

Otherwise it fails with `55000` and changes nothing.

Kubernetes Job and pod ordering is defense in depth only. Correctness rests on the
marker: a reader started early, or a migrator that died, simply stays non-ready.

## Database mode, runtime role and one migration authority

`src/hoopdb/migrate.ts` resolves an explicit profile **before opening any connection**. It
never infers anything from the hostname. An invalid profile writes nothing anywhere.

| Variable                        | Contract                                                                                                                                                                                                                                                                                                          |
| ------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `HOOPDB_DB_MODE`                | required, no default: `local` (Docker stack), `selfhosted` (operator-controlled Postgres), `cloudsql` (Google Cloud SQL), `supabase` or `rds` (Amazon RDS for PostgreSQL, not Aurora). Anything else: `db_mode_invalid`.                                                                                                                                         |
| `HOOPDB_SUPABASE_SHIM`          | `local`, `selfhosted` and `cloudsql`: must be set explicitly to `true` or `false` (`shim_unset` otherwise). `supabase` and `rds`: only unset or `false`. `true` is refused (`shim_forbidden`): `supabase_shim.sql` must never run on a Supabase project, and on RDS it cannot (BYPASSRLS).                                                            |
| `HOOPDB_ROLE_BOOTSTRAP`         | defaults to the shim choice. In `supabase` and `rds` mode it is refused if forced on (`bootstrap_forbidden`); the bootstrap is an operator step there.                                                                                                                                                                      |
| `HOOPDB_RUNTIME_ROLE`           | required (`runtime_role_unset`): the role the services connect as.                                                                                                                                                                                                                                                |
| `HOOPDB_RUNTIME_ROLE_LOGIN`     | required in `selfhosted`, `cloudsql`, `supabase` and `rds` (`runtime_role_login_unset`): `true` if the runtime role logs in itself, `false` if the services log in as a workload role that is a member of it.                                                                                                            |
| `HOOPDB_RUNTIME_WORKLOAD_ROLE`  | optional: the one role allowed to be a member of the runtime role (without ADMIN OPTION). Refused in `rds` (`db_profile_invalid`): its grantor would be the non-superuser master.                                                                                                                                                                                                                         |
| `HOOPDB_FUNCTION_BOUNDARY_MODE` | required in `selfhosted`, `cloudsql`, `supabase` and `rds`: `global-default-revoke`, or `event-trigger` (supabase only; refused elsewhere with `function_boundary_mode_unsupported`). The catalog must prove the selected control, see "Function boundary". The old `HOOPDB_FUNCTION_BOUNDARY_APPROVED` name is refused. |
| `HOOPDB_ALLOW_BLOCKING_INDEX_BUILD` | optional, default off, strict `true`/`false` (`1`/`0` too; anything else is `db_profile_invalid`): lets an index migration (20261105044020, 20261105044040) run a blocking `CREATE INDEX` on a populated table. **Never set it on production**: the build holds a SHARE lock (all writes wait) for the whole build. The production release workflow (`releaseProfile`, `src/hoopdb/schema-release-inspect.ts`) and the owner apply (`ownerProfile`, `src/hoopdb/owner-operator-apply.ts`) build their profile from a literal env, so they cannot opt in; only the CLI (`bun src/hoopdb/migrate.ts`) and self-host read it from the process env. Off: an absent index on a non-empty table is refused read-only before any write (`index_prebuild_required`, and 55000 from the migration itself); prebuild it with `CREATE INDEX CONCURRENTLY` (claim-bootstrap index packet, PR #407) and the migration adopts it. Bound per migration transaction as `hoopdb.allow_blocking_index_build`, which the migration accepts only as exactly `on`; the binding is run-wide (every step of that run sees it). |

**Runtime role: dedicated, exact least privilege.** It is checked under the migrator's
advisory lock before any write (before the ledger and marker tables are created, before
the pending marker upsert, before any step), and again after the last migration, before
phase 2 can mark PASS.

- **Missing role:** `runtime_role_missing`.
- **The migrator itself (owner-as-runtime):** accepted only in `local` (the Docker
  stack, where one superuser runs everything). Refused in `selfhosted`, `cloudsql`, `supabase` and `rds`
  (`runtime_role_unsafe`).
- **Who creates the dedicated role:**
  - `selfhosted` (CNPG): the privileged
    `supabase/bootstrap/hoopdb_runtime_role.sql`, run as a superuser (CNPG `postgres`)
    before migrate on every deploy, like the Worker bootstrap. It is idempotent, creates
    the role with no privileges and never sets a password; the credential is provisioned
    separately.
  - `cloudsql`: the Cloud SQL Admin API creates the dedicated LOGIN user while assigning
    the already-empty `anon` compatibility role, preventing the API's automatic
    `cloudsqlsuperuser` membership. Before migrations grant `anon` anything and before
    the user can reach a workload, the Admin API replaces its database-role list with
    an empty list (`assign-roles --database-roles= --revoke-existing-roles`). This is an
    API operation, not a SQL `REVOKE`: PostgreSQL 17 records the API grant under a
    provider identity that the customer migration owner cannot impersonate. The
    migrator then verifies the resulting LOGIN-only role and its exact
    database/schema/object privileges. Its password and URL are stored in 1Password and
    supplied only through the runtime Secret.
  - `rds`: `supabase/bootstrap/hoopdb_runtime_role_rds.sql`, run as the master with an
    explicit `-v migration_owner=`. The master creates the LOGIN role directly so it can
    still set and rotate its password; on PG16+ the exact unavoidable creator edge
    (member = the connected migration owner, grantor = SUPERUSER `rdsadmin`, ADMIN true,
    INHERIT and SET false) is accepted only in `rds` mode (`isRdsCreatorEdge`). See
    "Amazon RDS for PostgreSQL".
  - `supabase`: pre-provisioned by an operator and verified by the migrator. On PG16+
    the exact unavoidable `postgres` creator edge is accepted only when its grantor is
    the frozen superuser `supabase_admin`, ADMIN is true, INHERIT and SET are false, no
    other unconfigured member exists, and the database mode is exactly `supabase`.

**The allowlist** (`runtimeRoleViolations` in `src/hoopdb/migrate-guards.ts`). Every
violation is named:

- LOGIN or NOLOGIN exactly as `HOOPDB_RUNTIME_ROLE_LOGIN` says. NOSUPERUSER, NOCREATEDB,
  NOCREATEROLE, NOREPLICATION, NOBYPASSRLS.
- A member of no role. Its only ordinary member may be `HOOPDB_RUNTIME_WORKLOAD_ROLE`,
  with ADMIN false, INHERIT/SET true, and a catalog-superuser grantor. In exact
  `supabase` mode on PG16+, the workload grantor may instead be frozen `postgres` only
  when the same target carries the exact `postgres`/`supabase_admin` creator edge. That
  creator edge may coexist with the configured workload edge; every mutation or second
  ordinary member is refused.
- Owns nothing. No CREATE on any schema or on the database, however it is obtained
  (PUBLIC or memberships included).
- **CONNECT is required** (effective) for the runtime role, and for the workload role
  when one is configured. A LOGIN role that can't connect is refused.
- **TEMPORARY is refused**, except for one Supabase-only platform baseline: effective
  TEMPORARY must come solely from PUBLIC, the role must have no direct TEMPORARY ACL or
  PUBLIC GRANT OPTION. A configured workload does not change this database-wide PUBLIC
  baseline. Local, selfhosted, cloudsql and rds still refuse every effective TEMPORARY grant.
  This is compatibility, not a
  service requirement: no service creates temporary objects or relies on runtime
  `search_path` (the runtime temp-usage audit is not kept in the repository).
- **Approved, and nothing else:** `USAGE` on schema `sessions`; read-only migration
  ledger/marker access; `CONNECT`; and the immutable application table, identity-sequence,
  callable-function and RLS-policy allowlists in `src/hoopdb/migrate-guards.ts`. The
  migrator installs those grants only after all schema steps and validates the resulting
  catalog before PASS. There is no ownership, DDL, `TRUNCATE`, `REFERENCES`, `TRIGGER`,
  `MAINTAIN`, GRANT OPTION, or `BYPASSRLS`.
- **Trusted backend, not a tenant database role:** the runtime credential is shared by
  the ingest and worker pods, which must process rows for every tenant. Its role-scoped
  `bulls96_trusted_backend` RLS policies are therefore deliberately all-row. Tenant
  isolation for user-facing traffic is enforced by the authenticated RPCs and required
  application filters; the runtime role must never be inherited by or exposed to an end
  user. The database boundary still removes the former owner capability: no ownership,
  DDL, `BYPASSRLS`, unlisted function execution, or privileges outside the reviewed ACL.
- **No EXECUTE on an unlisted `sessions` function; trigger functions are never listed.**
  A trigger fires without its caller holding EXECUTE (a real PostgreSQL test shows it).
  In the same transaction as phase 2 and the PASS write, the migrator runs
  `REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA sessions FROM PUBLIC` on every run. That is
  idempotent; if validation fails, the revoke rolls back with it (a test proves the state is
  unchanged). It fixes existing functions only, not future ones; see "Function boundary"
  below for the residual and how activation fails closed on it. A per-schema
  default-privileges GRANT in `sessions` naming PUBLIC or the runtime role is detected and
  refused. That is detection only, not a fix: per-schema ALTER DEFAULT PRIVILEGES cannot
  revoke PostgreSQL's global or built-in PUBLIC EXECUTE.
- **Schema and type USAGE:** effective USAGE is accepted only on `sessions` (approved) and
  `public`. `public` gets it from PostgreSQL's own PUBLIC default; it is non-mutating,
  because it only lets the role resolve names, and every object in `public` is checked
  above. USAGE on any other non-system schema is refused, PUBLIC-derived included. Type
  USAGE through PUBLIC (PostgreSQL's default for every type, needed to read typed columns)
  is accepted as non-mutating; a type grant naming the role is a direct reference, refused.
- **Relation reachability:** effective PUBLIC-derived table, view, sequence and
  PostgreSQL 17+ MAINTAIN grants are
  effective only when the role also has USAGE on the containing schema. The guard uses
  that catalog rule instead of hard-coding extension relations. A PUBLIC relation grant
  in an inaccessible extension schema is inert; adding schema USAGE makes the same grant
  fail. A direct relation or column ACL naming the runtime role is always refused through
  `pg_shdepend`, even when the schema is inaccessible. `sessions` is treated as reachable during preflight because the migrator itself
  grants the approved USAGE later in the same run. Direct relation ACLs in other
  databases remain refused because their schema catalogs cannot be evaluated here.
- **Coverage, stated exactly:**
  - In the current database: effective privileges in every non-system schema. That covers
    tables, views and sequences (any privilege), EXECUTE on SECURITY DEFINER functions
    anywhere, EXECUTE on every `sessions` function, CREATE on any schema, and CREATE,
    TEMPORARY and CONNECT on the database. PUBLIC-derived grants are included.
  - In every database, direct references only: those naming the role (`pg_shdepend`): ownership, ACL
    entries, default ACLs, policies.
  - **Not covered:** PUBLIC-derived privileges in other databases (for example CONNECT to
    another database through PUBLIC: keep one HoopDb database per cluster, or revoke
    PUBLIC CONNECT on the others); and SECURITY INVOKER functions outside `sessions`,
    which run with the caller's own (already validated) privileges. Extension functions
    are reviewed with the extension.
- **Out of scope here:** the services' own runtime DML grants (ingest, workers) belong to
  #98. A runtime role holding them is refused until this allowlist is extended in a
  reviewed change.

The migrator grants exactly `USAGE` on `sessions` and `SELECT` on the two tables,
idempotently.

**Database ACL contract.**

- **selfhosted:** `hoopdb_runtime_role.sql`, run connected to the HoopDb database, also
  runs `REVOKE TEMPORARY ON DATABASE <db> FROM PUBLIC` and
  `GRANT CONNECT ON DATABASE <db> TO <runtime role>`.
  - **Database-wide side effect:** every unrelated role in that database that relied on
    PUBLIC for TEMPORARY loses it. The owner and superusers keep it. A real PostgreSQL
    test shows an unrelated role losing it.
  - Grant TEMPORARY explicitly to any other role that needs it.
- **supabase:** the migrator never changes the database ACL. It accepts Supabase's frozen
  PUBLIC TEMPORARY baseline only when catalog evidence proves there is no direct role
  grant and no PUBLIC GRANT OPTION. A direct TEMPORARY grant, a membership-derived grant,
  or any non-Supabase mode fails closed. The runtime role must still hold effective
  CONNECT. The residual is explicit: the role can create temporary objects because the
  hosted platform grants that capability to every role, although no 96Bulls runtime path
  uses it.

**One migration authority and the full ordered sequence (decision point).** Also under the
lock and before any write, the migrator refuses:

- `mixed_migration_authority`: `supabase_migrations.schema_migrations` (the
  `supabase db push` history) records any of these migrations, or exists but can't be
  read. For every selected rename alias, the check covers both the original and the
  current version.
- `ledger_unknown_step`: the ledger names a schema step this image doesn't have.
- `ledger_gap`: the ledger is not one contiguous prefix of the ordered steps (upstream,
  then 96bulls). A first 96bulls row with no upstream rows is refused, never backfilled.
- `migration_changed`: a recorded step's file changed.
- `unledgered_schema`: the catalog sentinel of an unrecorded step is already true, or an object that an unrecorded step creates already exists. The
  inventory is every table, view, sequence, index, function, trigger, policy and role in
  the migration files' CREATE statements (`inventoryOf`; a test proves it covers
  everything a full migration leaves in `sessions`). So a database where only
  `sessions.session_directory` exists is refused before any write, not after seven
  ledger rows.
- `index_prebuild_required`: an unrecorded step that declares adoptable indexes
  (`ADOPTABLE_INDEXES`: 20261105044020, the eight claim-bootstrap
  `<table>_org_id_idx` indexes; 20261105044040, `ingest_claim_attempts_records_gin_idx`) would refuse or could not be applied safely.
  Only steps the run will apply are checked: with a release target, a step held after
  the target (`migrationTargetSplit` `held`) is skipped, exactly as the apply skips it, and
  is checked by the later release whose window includes it; without a target every
  unrecorded such step is checked. Read-only, the
  same decision the step makes: an exact, valid, ready index that backs no constraint is
  adopted; an absent index on a table that does not exist yet or is empty is created by
  the step; an absent index on a **populated** table is refused unless the run opts in
  (`HOOPDB_ALLOW_BLOCKING_INDEX_BUILD`, never on production); a table that can't be proven
  empty (the probe runs with `row_security` off, so row-level security makes it error,
  never look empty) is refused; an INVALID, not-ready or different index of that name
  (including an `EXCLUDE ... WITH =` constraint index, which deparses identically) is
  refused. It runs in the release plan too, so the plan goes red, and in the apply before
  the readiness marker is set to `pending`, so a refused apply leaves running images
  ready. Fix: build each named index with `CREATE INDEX CONCURRENTLY` from the
  claim-bootstrap index packet (`docs/packets/claim-bootstrap-org-index-packet-20261108.md`,
  PR #407) or, for 20261105044040, the buffered-stages session-first operator packet
  (`docs/handoffs/buffered-stages-session-first-044040/operator-packet.md`); the refusal names
  the packet of each step. Then plan and apply again.
- **INVALID or still building** (`index_prebuild_required`, `unledgered_schema` naming
  "INVALID or still building", or 55000 "INVALID or not ready" from the migration): an
  index whose `indisvalid`/`indisready` is false is what a failed `CREATE INDEX
  CONCURRENTLY` leaves, **and also what one still in progress looks like**. Before any
  `DROP INDEX CONCURRENTLY`, check `SELECT pid, command, phase, blocks_done, blocks_total
  FROM pg_stat_progress_create_index WHERE relid = 'sessions.<table>'::regclass`. If a row
  is there, the build is running: let it finish and rerun; do not drop it (the drop waits
  for the build, then throws the finished index away). Only with no progress row and the
  index still INVALID, drop it with `DROP INDEX CONCURRENTLY` and rebuild it with the
  packet. The migration's own message ("a failed CONCURRENTLY build; drop it ...") predates
  this check and is frozen with the migration; follow this runbook, not that message.
- Known limitations of 20261105044020 (and of 20261105044040, which reuses its adopt-or-create block), frozen with the migration: the opt-in is run-wide
  (a later step reading the same setting would inherit it), and the create path's `LOCK
  TABLE ... IN SHARE MODE` sets no `lock_timeout` of its own (it waits behind a long
  transaction, and writers queue behind it). Neither matters on an empty table, the only
  case the step builds without the opt-in.

**Per-step sentinels** (`src/hoopdb/migration-sentinels.ts`). Each step has one
read-only catalog predicate, false before the step and true from it on. This catches
ALTER-only and replacement steps that the CREATE inventory can't see. Tests prove the table
names every step, and that each sentinel is false before its step and true after it.

| Step                                                           | Sentinel                                                                                                                |
| -------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------- |
| `upstream:20261025000000_sessions_index.sql`                   | table sessions.session_index                                                                                            |
| `upstream:20261025000100_repo_identity.sql`                    | table sessions.repos                                                                                                    |
| `upstream:20261025000200_scrub_quarantine.sql`                 | function sessions.session_index_scrub_sticky                                                                            |
| `upstream:20261025000300_upsert_keep_on_null.sql`              | replacement: sessions.upsert_session_index keeps stored values on NULL (its body has coalesce(excluded.title, s.title)) |
| `upstream:20261025000600_pipeline_queue.sql`                   | table sessions.pipeline_jobs                                                                                            |
| `upstream:20261030000000_relayhistory_machines_compat.sql`     | ALTER-only: column sessions.machines.cursors_json                                                                       |
| `upstream:20261030010000_session_directory.sql`                | table sessions.session_directory                                                                                        |
| `upstream:20261030020000_session_directory_short_summary.sql`  | column sessions.session_directory.short_summary                                                                         |
| `upstream:20261031000000_migration_assertion_ledger.sql`       | table sessions.migration_assertion_uses                                                                                 |
| `upstream:20261031000100_manifest_readiness.sql`               | table sessions.manifest_readiness                                                                                       |
| `upstream:20261031001000_session_directory_reads_expand.sql`   | table sessions.session_directory_resurrection_fences                                                                    |
| `upstream:20261101000000_migration_ingest_audit_base_read.sql` | table sessions.migration_base_read_uses                                                                                 |
| `upstream:20261101000200_claimless_window_activations.sql`     | table sessions.claimless_window_activations                                                                             |
| `upstream:20261101050000_session_directory_list.sql`           | table sessions.session_directory_agents                                                                                 |
| `upstream:20261102000000_session_briefs.sql`                   | table sessions.session_briefs                                                                                           |
| `upstream:20261102010000_session_directory_canonical_ids.sql`  | column sessions.session_index.canonical_session_id                                                                      |
| `upstream:20261105024000_session_brief_documents.sql`          | table sessions.session_brief_document_outbox                                                                            |
| `upstream:20261104022000_session_ingest_ledger.sql`            | table sessions.ingest_batches                                                                                           |
| `upstream:20261104021000_session_directory_event_metadata.sql` | table sessions.session_directory_event_times |
| `upstream:20261105020000_session_replay_pages.sql` | table sessions.session_replay_publications |
| `upstream:20261105021000_session_large_read_jobs.sql` | table sessions.session_large_read_jobs |
| `upstream:20261105022000_session_desktop_catalog.sql` | column sessions.session_directory.catalog_read_version |
| `upstream:20261105023000_session_analysis_publications.sql` | table sessions.session_analysis_publications |
| `upstream:20261102020000_session_brief_state.sql`              | ALTER-only: column sessions.session_briefs.state                                                                        |
| `upstream:20261104020000_auth_sessions.sql`                    | table sessions.auth_sessions                                                                                            |
| `upstream:20261104020100_auth_session_verify.sql`              | table sessions.auth_token_verifier_policy                                                                               |
| `upstream:20261104030000_ingest_fence_ownership.sql`           | table sessions.ingest_session_ownership                                                                                  |
| `upstream:20261104040000_ingest_s3_proof_seed.sql` | table sessions.ingest_seed_captures |
| `upstream:20261104050000_buffered_upload_receipts.sql` | table sessions.ingest_stage_intents |
| `upstream:20261104051000_ingest_buffer_gc.sql` | column sessions.ingest_stage_intents.gc_lease_token |
| `upstream:20261104052000_ordered_ingest_controls.sql` | column sessions.ingest_buffer_admission.control_epoch |
| `upstream:20261105010000_frozen_source_custody.sql` | table sessions.ingest_frozen_source_completeness |
| `upstream:20261105034000_session_directory_read_api.sql` | function sessions.list_session_directory_for |
| `upstream:20261104055000_lazy_current_custody.sql` | table sessions.ingest_lazy_policy |
| `upstream:20261104054000_ingest_custody_baseline.sql` | table sessions.ingest_custody_imports |
| `upstream:20261104053000_ingest_first_ack_seats.sql` | table sessions.ingest_receipt_seat_clock |
| `upstream:20261105025000_canonical_feature_journal.sql` | table sessions.canonical_feature_journal |
| `upstream:20261105026000_canonical_history_lineage.sql` | table sessions.ingest_history_carriers |
| `upstream:20261105030000_canonical_feature_consumer_acks.sql` | table sessions.canonical_feature_copy_state |
| `upstream:20261105031000_desktop_catalog_forget_reproject.sql` | table sessions.session_desktop_catalog_reproject |
| `upstream:20261105032000_session_large_read_routing_fixes.sql` | table sessions.session_large_read_scope_errors |
| `upstream:20261105033000_canonical_project_events.sql` | table sessions.canonical_project_events |
| `upstream:20261105045000_digest_narrative_cache.sql` | table sessions.daily_digest_narratives |
| `upstream:20261105045040_selfhost_output_facts.sql` | table sessions.session_output_facts |
| `upstream:20261105046010_session_directory_read_api_query.sql` | function sessions.query_session_directory_for |
| `upstream:20261105047000_coordination_fact_readers.sql` | functions sessions.coordination_write_facts_for and sessions.coordination_output_facts_for |
| `upstream:20261105056000_session_summary_activity.sql` | function sessions.session_summary_activity_for |
| `upstream:20261105057010_upload_consent.sql` | function sessions.upload_consent_apply_v1 and table sessions.upload_consent_holds (server-owned upload consent; EXECUTE to bulls96_session_ingest only) |
| `upstream:20261105057030_selfhost_erase_directory_membership.sql` | replacement: ingest_selfhost_set_session_uploads deletes the erased copy's directory membership rows |
| `upstream:20261105058000_operator_user_erase_indexes.sql` | the sixteen operator-user-erase support indexes, exact definition, valid and ready |
| `upstream:20261105058010_operator_user_erase.sql` | table sessions.operator_user_erasures and the erase check in sessions.ingest_lock_fences |
| `upstream:20261105059000_ingest_publication_gcs_provider.sql` | replacement: ingest_publication_prepare and ingest_publication_publish admit storage provider gcs |
| `upstream:20261105062000_coordination_advisories.sql` | function sessions.coordination_advisories_upsert_v1 and table sessions.coordination_advisories (coordination live advisories; EXECUTE to service_role and bulls96_read_api only) |
| `upstream:20261105062010_ingest_origin_claim_fence.sql` | table sessions.ingest_origin_claim_marks, the origin-scoped buffered entry points and the mark check in sessions.ingest_lock_fences (per-origin claim fence; EXECUTE to bulls96_session_ingest only; default off until the Worker sets INGEST_ORIGIN_CLAIM_FENCE=on) |
| `upstream:20261105062020_turns_forward_gates.sql` | table sessions.turn_session_fences and function sessions.ingest_turn_register (cross-origin relay-turn erasure fence; registration is ingest-only) |
| `upstream:20261105062040_summary_regeneration.sql` | functions sessions.summary_regeneration_audit_purge_v1 and sessions.summary_regeneration_audit_append_v1, table sessions.summary_regeneration_audit (summaries regeneration audit, append-only; rows written only via summary_regeneration_audit_append_v1; append and purge EXECUTE to service_role only), and all five session_briefs coverage/retry columns (covered_turns, retry_attempts, next_retry_at, config_hash, pipeline_version) |
| `upstream:20261105062050_read_api_token_reader_kind.sql` | column sessions.read_api_tokens.reader_kind and function sessions.read_api_token_issue_v2 (READ_API_MINT_READER_KIND; EXECUTE to bulls96_read_api only) |
| `upstream:20261105062060_turns_selection_origin_guard.sql` | public ingest_set_session_uploads rejects the reserved turns origin; owner-only helper preserves operator/fence/self-host erasure |
| `upstream:20261105062070_coordination_advisor_readers.sql` | functions sessions.coordination_advisor_write_facts_v1 and sessions.coordination_advisories_recent_v1 (coordination advisor readers and durable limits; EXECUTE to service_role only) |
| `upstream:20261105062080_memory_documents.sql` | tables sessions.relayfacts_v1 and sessions.relayfacts_evidence_v1 and function sessions.relayfacts_insert_v1 (relayfacts; EXECUTE to service_role and bulls96_read_api only) |
| `upstream:20261105062090_relayfacts_erase.sql` | function sessions.relayfacts_evidence_erase_session_v1 and trigger relayfacts_evidence_fence_guard on sessions.relayfacts_evidence_v1 (relayfacts operator erase; EXECUTE to bulls96_session_ingest only) |
| `upstream:20261105062100_relayfacts_user_erase.sql` | function sessions.relayfacts_user_erase_v1, table sessions.relayfacts_erasure_fences and triggers relayfacts_user_erase_guard, relayfacts_user_erase_lock_evidence and relayfacts_user_erase_lock_records (relayfacts per-user erase; owner-only, no EXECUTE grant) |
| `upstream:20261105062110_search_reconcile_staging.sql` | tables sessions.search_reconcile_runs_v1 and sessions.search_reconcile_stage_v1 and function sessions.search_reconcile_claim_v1 (staged search reconcile; seven SECURITY DEFINER writers, EXECUTE to search_consumer_runtime only) |
| `upstream:20261105062120_analysis_org_s3_cutover.sql` | tables sessions.org_s3_cutover and sessions.org_s3_cutover_history and function sessions.session_analysis_cutover_free (analysis org S3 cutover proof; owner-only tables and correction; EXECUTE to service_role only) |
| `upstream:20261105062130_analysis_cutover_source_revision.sql` | function sessions.session_analysis_source_revision binds the org S3 cutover (org_s3_cutover_v1); replaced body, ACL kept |
| `upstream:20261105062140_staged_output_facts.sql` | table sessions.staged_facts_v1 and function sessions.staged_facts_reconcile_v1 (staged output facts; five SECURITY DEFINER writers, EXECUTE to search_consumer_runtime only; its reset trigger on sessions.search_reconcile_runs_v1 runs as the updating role, so reset a run only through a 062110 writer) |
| `upstream:20261105062150_relayfacts_claims.sql` | tables sessions.relayfacts_claims_v1 and sessions.relayfacts_claim_evidence_v1 and function sessions.relayfacts_claims_insert_v1 (relayfacts claims: intents and constraints with scope and observed_at; insert, supersede and the claims reader EXECUTE to service_role and the runtime role; replaces the 062090 and 062100 erase bodies, ACL kept; relayfacts_v1 untouched) |
| `upstream:20261105062160_session_intel_controls.sql` | table sessions.session_intel_controls and function sessions.session_intel_controls_v1 (global AND workspace default-deny controls; service-role getter, no runtime table writes; see [operator SQL](../docs/session-intel-controls.md)) |
| `upstream:20261105062170_session_intel_workspace.sql` | functions sessions.session_intel_workspace_alerts_v1 and sessions.session_intel_workspace_claims_v1 (the Session Intelligence workspace view's two read-only readers; EXECUTE to bulls96_read_api only, pinned to its read scope; no table or grant change; see [the API](../docs/session-intel-workspace-api.md)) |
| `upstream:20261105062180_claims_scheduler.sql` | table sessions.session_analysis_schedule_ledger_v1 and functions sessions.session_analysis_schedule_v1 and sessions.session_analysis_schedule_job_v1 (claims scheduler: the ledger; the scheduler admission, candidates and the worker's scheduled-job gate session_analysis_schedule_job_v1, each EXECUTE to service_role and the runtime role; two owner-only admission helpers; replaces 046000's analysis_request_v1 body, ACL kept) |
| `upstream:20261105062190_coordination_advisories_pending_priority.sql` | function sessions.coordination_advisories_pending_for_v2 (the priority-first pull reader; EXECUTE to bulls96_read_api only, pinned to its read scope; 062000's v1 untouched; applying it changes no response: the read API calls v2 only with READ_API_ADVISORY_PRIORITY_ENABLED=true, then falls back to v1 while v2 is absent; see [the advisories doc](../docs/coordination-live-advisories.md)) |
| `upstream:20261105062200_session_directory_list_readiness.sql` | functions sessions.list_session_directory_readiness_for and sessions.query_session_directory_readiness_for (the session list readiness reads beside 034000's list_session_directory_for and 046010's query_session_directory_for: the same rows plus events_ready / event_projected_at, and p_ready_only filters to search-projection-ready rows in SQL; EXECUTE to bulls96_read_api only; no table, index or existing function changes; applying it changes no response: the read API calls them only with READ_API_LIST_READINESS_ENABLED=true and includeReadiness=true or readyOnly=true) |
| `upstream:20261105062210_lazy_ack_t2.sql` | table sessions.lazy_ack_t2_mode (owner-only singleton gate row: gate 'off'\|'fenced', mode 'main'\|'t2', installed off/main, CHECK mode='main' OR gate='fenced'; DELETE/TRUNCATE refused; an UPDATE needs (961996,50000) exclusive), functions sessions.lazy_ack_t2_set_mode, sessions.lazy_ack_t2_set_gate and sessions.lazy_ack_t2_mode_keep (owner-only) and the gated staged ACK (no function-level SET and no custom parameter: a non-superuser owner installs and changes it; the ACK reads the row once after its fence call, plain at READ COMMITTED, FOR SHARE otherwise, where a stale snapshot gives 40001 and fenced is refused 55000; suppressed receipts never read it; the gate change, the mode flip, the rollback and the apply are real-database operations and the owner's own decisions; the setters only try-lock (src/session-ingest/lazy-ack-t2-flip.ts): one bounded attempt sequence per operator action in a naturally quiet window, one autocommit statement per attempt; exhausted = no switch, mode unchanged; lost reply = indeterminate, reconcile first; no queued fallback or automatic repeat; it can starve under load in both directions, so rolling the mode back is not immediate; change the gate only with sessions.lazy_ack_t2_set_gate('fenced'\|'off') (owner-only, one autocommit statement; the same try-lock as the flip, mode must be main, busy is fail-fast and changes nothing); lazy_ack_t2_set_mode refuses t2 unless the gate is fenced; the down refuses unless the row says off/main; a busy down (any ingest or erase transaction open, the marker or the gate table in use) is fail-fast (try-locks and NOWAIT, never queued) and changes nothing, so it can starve too; a successful down blocks new ingest from its 50000 X until its COMMIT (through its DDL), so uploads arriving in that interval wait for it, and they are then refused (55000 'generation not ready', a 503) until the operator restores readiness, which client retries alone cannot do: run the rollback target tree's own migrator as the owner (nothing applied; PASS at that tree's generation), rebind the lazy policy and admission rows to that generation (src/hoopdb/ingest-generation-rebind.ts), and serve that tree's Worker; re-sent batches then commit once on the 043800 body; never flip during an operator erase) |
| `upstream:20261105062220_coordination_advisories_incarnation.sql` | column sessions.coordination_advisories.incarnation and functions sessions.coordination_advisories_upsert_v2, _ack_v2 and _pending_for_v3 (the advisory instance: a nullable uuid, no default, no backfill; upsert_v2 EXECUTE to service_role and the runtime role, ack_v2 and pending_for_v3 to bulls96_read_api only, pinned to its read scope; replaces 062000's upsert_v1, mark_delivered_v1 and ack_v1 with bodies fenced to legacy rows, ACLs kept; used only with COORDINATION_ADVISOR_INCARNATION_ENABLED / READ_API_ADVISORY_INSTANCE_ENABLED; see [the advisories doc](../docs/coordination-live-advisories.md)) |
| `upstream:20261105062300_search_index_stage.sql` | table sessions.search_catchup_cursor and function sessions.archive_search_stage_v1() (the search-index stage, docs/handoffs/incremental-search-indexing.md: the stage in the three pipeline stage CHECKs, the one-row-per-scope index sessions.pipeline_jobs_search_index_scope, the queue guard triggers and sessions.enqueue_managed_search_wake_v1 (SECURITY DEFINER, no grant: the owner grants the qualified writer separately), the catch-up cursor (runtime SELECT/UPDATE), pipeline_dead_letters.resolution, and the sealed append-only sessions.search_stage_archive (SELECT only; written only by archive_search_stage_v1, SECURITY DEFINER, EXECUTE to service_role (the operator) only); used only with SEARCH_WAKE_ENQUEUE / PIPELINE_MANAGED_SEARCH_WAKE_ENABLED and SEARCH_JOBS_ENABLED; the down refuses while any search-index job, event or dead letter exists and never drops the archive or its seal) |
| `upstream:20261105062320_ingest_org_admission_fences.sql` | function sessions.ingest_org_admission_hold_check(text,text) and the trigger ingest_org_admission_hold_batch_backstop on sessions.ingest_batches (the per-org admission hold, [design](../docs/design/org-admission-hold.md); owner-only hold tables sessions.ingest_org_admission_holds / _hold_events and lifecycle functions; 17 entry functions replaced with their prior bodies plus a marked check, ACLs kept; inert until a hold is installed per org; the down refuses while any hold is not released, keeps the hold history and resets readiness to pending) |
| `upstream:20261105062350_buffered_search_feed_page_keyset.sql` | replacement: sessions.buffered_search_feed_page(jsonb) selects its page with one row comparison (an Index Cond on ingest_stage_intents_cleanup_idx instead of an OR Filter) and carries plan_cache_mode=force_custom_plan (CREATE OR REPLACE, same signature, SECURITY DEFINER, owner and ACL; down: 043870's exact page function) |
| `upstream:20261204201052_transcript_search_relevance.sql` | Migration marker on `search_index.transcript_search_vector_v1(text,text,text,text[],text[])`. See [transcript search v2](../docs/transcript-search-v2.md) for the PostgreSQL upgrade and rollback. |
| `upstream:20261205000000_buffered_gc_native_key_lookup.sql` | Exact installed bodies for GC and both owner-buffered readers use the ACK native-key point lookup. |
| `upstream:20261205174326_ingest_publication_azure_provider.sql` | replacement: sessions.ingest_publication_prepare(jsonb) and sessions.ingest_publication_publish(jsonb) admit storage provider 'azure' as well as 's3' and 'gcs' (NULL and every other provider still refused; publish still requires the landed provider to equal the prepared pointer row's); owner, SECURITY DEFINER and ACL unchanged |
| `upstream:20261205174327_operator_azure_namespace.sql` | Nullable namespace columns on pointer/run, distinct Azure begin, and enabled locator-retention trigger. PRIVATE process-trusted writers only; no legacy backfill; unused-only rollback. |
| `upstream:20261205174328_publication_azure_namespace.sql` | Managed Azure publication bound to the target's physical namespace: function sessions.ingest_publication_prepare_azure(jsonb,text) (EXECUTE to bulls96_session_ingest), column sessions.ingest_publication_images.target_namespace_sha256, table sessions.session_index_namespace_moves (owner-only move tickets), publish writes Azure pointers via sessions.upsert_session_index_azure; read role SELECT(storage_namespace_sha256). Unused-only rollback. |
| `upstream:20261205174329_publication_gc_origin.sql` | Immutable owner-only sessions.ingest_publication_generation_origins with its enabled update/delete refusal trigger and six origin-qualified claim, prepare, object registration, GC claim/finish and derived-registration RPCs. Only new generation births bind physical origins; legacy unknown generations stay excluded from GC. Azure and legacy GC refuse. Rollback requires READ COMMITTED, excludes concurrent writers through commit, and refuses any retained generation/object/origin. |
| `upstream:20261205174330_publication_azure_gc.sql` | Both origin-qualified publication GC entry points (claim and finish) present without the Azure refusal: Azure publication GC is qualified on the stored origin (the 174328 namespace digest). |
| `upstream:20261206194818_coordination_advisor_dirty_workspaces.sql` | Advisor workspace queue, claim and expiry indexes, and mark, claim, finish, and backstop functions. See [workspace wakes](../docs/coordination-live-advisories.md#workspace-wakes). |
| `upstream:20261206200000_ingest_bookkeeping_cleanup_pages.sql` | All three owner-only cleanup page functions have SECURITY DEFINER and a 100 ms lock timeout. See the [cleanup packets](../docs/packets/ingest-bookkeeping-cleanup-reclaim.md). |
| `upstream:20261206210000_work_groups.sql` | table `sessions.work_group_snapshots` and function `sessions.work_groups_page_v1(text,text,text,text,text,integer)` (frozen evidenced work-group snapshots, function-only producer and viewer-filtered reader; flags and real apply stay separately gated; see [work groups](../docs/session-intel-work-groups.md)) |
| `upstream:20261206211000_work_group_agent_identity.sql` | nullable opaque registration reference on `sessions.session_directory_agents` and identity-bearing `sessions.work_groups_spawn_rows_v1(text,text,integer)` (registration name becomes the work-group display name; the immutable opaque registration id becomes `registrationRef`; registration addresses are structurally excluded; see [work groups](../docs/session-intel-work-groups.md)) |
| `upstream:20261206212000_work_group_task_titles.sql` | function `sessions.work_groups_task_rows_v1(text,text,integer)` with projected convergence-event evidence (task-title groups read only sessions whose `sessions.session_event_facts` row carries the same exact task title; see [work groups](../docs/session-intel-work-groups.md)) |
| `upstream:20261206213000_session_claim_analysis_coverage.sql` | prepared-only source-backed analysis coverage for RelayFacts claim evidence: nullable all-or-none `covered_through` / source stamp / source revision triples, refreshed by the existing writers; the bounded service-role revision reader `sessions.coordination_advisor_analysis_revisions_v1`; applying it to a real database still needs Khaliq's explicit OK |
| `upstream:20261208000000_buffered_gc_defer_over_budget.sql` | Exact installed buffered GC claim body that accepts `{"defer":true}`: it rotates the first acquirable candidate without evaluating it (a privacy-prioritised stage stays in the priority band), so a claim that exceeded its budget cannot pin the queue head. See [claim deferral](../docs/buffered-gc-runtime.md#claim-deferral-correction-2026-12-07). |
| `upstream:20261208010000_work_group_hosted_evidence.sql` | session-directory task-declaration locators, completed spawn-evidence markers, owner-only exact bootstrap-page membership (erased members retain only opaque run/ordinal count state), and the hosted task reader; the bounded bootstrap is an explicit operator-run step and is never automatic |
| `upstream:20261208011000_work_group_evidence_catch_up.sql` | bounded SECURITY DEFINER catch-up for the existing session-pipeline runtime: it enqueues normal publish-clock jobs for managed scopes and pointer-clock jobs for trusted imports, only for live bootstrap members still marked unready; the current admitted generation authorizes a managed wake while the job retains its historical publication generation; known-invalid, unclocked, same/newer pending and unresolved-letter scopes are excluded before the enqueue cap, with fixed bounded scan headroom for authority races; a sealed one-row cursor advances only by bootstrap `created_at` / `run_id` / `member_no` and stores no tenant/session identifiers; direct runtime queue and cursor DML remain forbidden and the Lambda mode and minute rule remain default-off; the scheduled Lambda drains admitted work before entering the separately timed catch-up RPC |
| `upstream:20261208012000_work_group_evidence_bootstrap_activation.sql` | runtime-only catch-up wrapper records a content-free owner-only success heartbeat only after the scheduled Lambda's ordinary drain finishes without a failed job or deadline exit and the bounded catch-up RPC returns; an idle drain and all-skipped catch-up are healthy, while a claim/settle failure, deadline exit or RPC refusal records nothing; bootstrap `--apply` rechecks a heartbeat no older than five minutes inside every new page's marking transaction, defaults to one page of 100, and still never enables the producer, route, Lambda mode or schedule |
| `upstream:20261208030000_operator_erase_unverified_receipts.sql` | operator erase install mode (`preexisting`; the owner-only one-way worker transition), receipt verification classes, the `erased_unverified` outcome and its bounded re-verify sweep; inert for a zero-worker install, and erase begin refuses on summary/status worker history until the transition is selected |
| `upstream:20261211001000_owner_session_erase.sql` | owner-only per-session erase: table `sessions.session_erasure_owner_bindings` (append-only owner authorization, kept after the purge) and the entries `sessions.ingest_owner_erase_begin`, `ingest_owner_erase_begin_azure`, `ingest_owner_erase_receipt` and `ingest_owner_erase_capability` (EXECUTE to `bulls96_session_ingest` only); new objects only, nothing replaced; inert until `SESSION_ERASE_OWNER_API_ENABLED=1` |
| `upstream:20261216060000_session_share_check.sql` | function `sessions.session_share_check_for(text,text,text,timestamp with time zone)` (read-only share-by-link verdict, EXECUTE to `bulls96_read_api` only); no table, nothing replaced; needs 20261211001000; inert until `READ_API_SESSION_SHARE_CHECK_ENABLED=true` or `READ_API_SESSION_SHARE_TRANSCRIPT_ENABLED=true` |
| `upstream:20261222010000_operator_erase_transition_reclassify.sql` | replaces `sessions.operator_erase_receipt_class()` and the owner-only `sessions.operator_erase_select_worker_transition_v1` (ACL unchanged) and adds two count columns to `sessions.operator_erase_install_mode`: the worker transition becomes selectable while receipts exist (in-progress and failed `zero_worker` receipts become `legacy_unverified`, completed ones stay), and a `zero_worker` receipt completes only on a `preexisting` install with no worker history; needs 20261208030000; no new grant |
| `upstream:20261223120000_session_created_v1.sql` | tables `sessions.session_created_v1_state`, `_seen` (digest-only prior-seen fence), `_intents` (outbox); two statement triggers on `ingest_record_revisions` (prior-seen); the minting entry `sessions.ingest_commit_batch_session_created_v1(jsonb)` and the sender's `_claim` / `_settle` (EXECUTE to `bulls96_session_ingest`), owner-only `_cutover()`; `ingest_commit_batch` is not replaced; inert until `SESSION_CREATED_V1_ENABLED=true` with a Control URL and secret (docs/session-created-v1-producer.md) |
| `upstream:20261105062330_buffered_search_feed_custom_plans.sql` | replacement: sessions.buffered_search_feed_stage(jsonb) and sessions.ingest_buffer_gc_ordinals(uuid) carry plan_cache_mode=force_custom_plan in proconfig (ALTER FUNCTION only: no body, owner, SECURITY DEFINER or ACL change; keeps the stage RPC's statements off the cached generic plans that time out, 57014; down: RESET plan_cache_mode) |
| `upstream:20261105062340_ingest_org_erasure_history.sql` | function sessions.ingest_org_erasure_history_bind(text,uuid,text,bigint,text) and the trigger ingest_org_erasure_history_record on sessions.upload_deletions (the per-org erasure history for the 062320 release: owner-only insert-only tables sessions.ingest_org_erasure_history / _coverage / _bindings, a recorder and a truncate refusal on each of the 15 erasure sources; replaces 062320's release and status, ACLs kept; the down refuses while any hold is not released, keeps the history, records the end of coverage and resets readiness to pending) |
| `upstream:20261105035000_semantic_copy_state.sql` | table sessions.search_feature_copy_state |
| `upstream:20261105036000_canonical_consumer_lease.sql`        | table sessions.canonical_feature_consumer_lease |
| `upstream:20261105037000_session_directory_document_pool.sql` | function sessions.canonical_feature_document_finish |
| `upstream:20261105038000_claim_attempt_records_retirement.sql` | column sessions.ingest_claim_attempts.records_retired_at |
| `upstream:20261105039000_buffered_gc_single_candidate.sql` | replacement: GC claim contains its single-candidate advisory admission domain |
| `upstream:20261105040000_ingest_lazy_source_tables.sql` | replacement: lazy-current adoption checks exclude the source-side tables |
| `upstream:20261105041000_ingest_privacy_authority.sql` | table sessions.ingest_privacy_authority + lazy-current adoption uses the EXACT source-table list (no prefix) |
| `upstream:20261105042000_babysitter_evidence_retention.sql` | table sessions.babysitter_retention_objects |
| `upstream:20261105043000_brief_titles.sql` | column sessions.session_briefs.origin |
| `upstream:20261105043500_lazy_claim_clock_narrowing.sql` | replacement: lazy claim reads the seat clock under KEY SHARE with one advisory lock per (org, workspace, origin) |
| `upstream:20261105043700_owner_buffered_read.sql` | function sessions.buffered_sessions_for |
| `upstream:20261105043800_lazy_ack_clock_no_key_update.sql` | replacement: staged ACK locks the seat clock FOR NO KEY UPDATE (claims' KEY SHARE no longer queues behind it), then the bounded origin advisory lock before any slot |
| `upstream:20261105043850_ingest_acquisition_owner.sql` | table sessions.ingest_acquisition_owners |
| `upstream:20261105043860_buffered_search_gate.sql` | function sessions.buffered_search_gate_for |
| `upstream:20261105043870_buffered_search_feed_cursor.sql` | table sessions.buffered_search_feed_cursors (needs the `buffered_search_feed_runtime` role from the role bootstrap: absent fails closed `42704`, elevated/member/unexpected member `55000`) |
| `upstream:20261105043880_ingest_bookkeeping_cleanup.sql` | table sessions.ingest_bookkeeping_retired_claims + Babysitter register carries the retirement interlock |
| `upstream:20261105043890_buffered_search_gate_retired_witness.sql` | replacement: buffered_search_gate_for hides claims with an ingest_bookkeeping_retired_claims tombstone (drop reason retired) |
| `upstream:20261105043900_session_consumer_function_grants.sql` | twelve search_consumer_runtime EXECUTEs (composed writer path; `session_directory_project_text` is not counted, it is 045030's) |
| `upstream:20261105043910_selfhost_session_selection_erase.sql` | function sessions.ingest_selfhost_set_session_uploads |
| `upstream:20261105044000_read_api_tokens.sql` | table sessions.read_api_tokens |
| `upstream:20261105044010_selfhost_erase_lock_fences.sql` | replacement: ingest_selfhost_set_session_uploads takes the user's fence lock before reading ownership |
| `upstream:20261105044020_claim_bootstrap_org_indexes.sql` | the eight claim-bootstrap `<table>_org_id_idx` indexes, exact definition, valid and ready, backing no constraint (an operator-built exact, valid set is adopted, not refused: `ADOPTABLE_INDEXES`; an absent one on a populated table is `index_prebuild_required`) |
| `upstream:20261105044030_ingest_generation_overlap.sql` | table sessions.ingest_generation_overlap_windows (slot 044030, zero-503 schema windows; owner-only, no role prerequisite) |
| `upstream:20261105044040_buffered_stages_session_first.sql` | buffered_session_stages_for and buffered_sessions_for replaced (duplicate ordinals counted with a window; the detail is session-first); `ingest_claim_attempts_records_gin_idx` is adopted or created (`ADOPTABLE_INDEXES`; absent on a populated table is `index_prebuild_required`), it does not by itself mark the step |
| `upstream:20261105044050_selfhost_erase_short_summary_provenance.sql` | replacement: ingest_selfhost_set_session_uploads and ingest_publication_retire_fence clear the short_summary provenance columns with short_summary |
| `upstream:20261105044070_selfhost_erase_search_text_rebuild.sql` | replacement: ingest_selfhost_set_session_uploads and ingest_publication_retire_fence rebuild search_text without the summary when they clear it |
| `upstream:20261105044080_ingest_claim_sessions.sql` | table sessions.ingest_claim_sessions (slot 044080; owner-only side table, policy row and writer trigger, inert until the operator enables write_enabled) |
| `upstream:20261105044090_claim_sessions_reader.sql` | column sessions.ingest_claim_sessions_policy.read_enabled (slot 044090; default false; buffered_sessions_for / buffered_session_stages_for read the side table only while read_enabled, write_enabled and backfill completion all hold; owner-only commit-time accepted_at refresh trigger on ingest_batches) |
| `upstream:20261105047010_buffered_exact_session_stages.sql` | function sessions.buffered_session_stages_for_target (slot 047010; new default-off exact-session detail RPC; frozen 044090 remains callable) |
| `upstream:20261105047020_buffered_session_stages_paged.sql` | function sessions.buffered_session_stages_for_target_paged (slot 047020; new default-off paged exact-session detail RPC; requires the exact-session reader; 044090 and the exact-session reader remain callable) |
| `upstream:20261105047030_frozen_copy_progress.sql` | table sessions.__96bulls_frozen_copy_progress and trigger ingest_privacy_authority_guard on sessions.ingest_frozen_source_receipts (slot 047030; owner-only frozen-copy cursor, RLS on, no grants; receipts join the privacy authority statement guard) |
| `upstream:20261105044100_session_brief_summary_read.sql` | tenant-scoped `sessions.session_brief_summary_for(text,text,text)` read RPC with EXECUTE only for `bulls96_read_api`; bounded recorded-title column and owner-only invoker invalidation trigger; no new table grants or changes to G4 ingest functions |
| `upstream:20261105045010_buffered_search_feed_same_second.sql` | replacement: buffered_search_feed_stage returns the `sameSecond` sibling counts (slot 045010; same signature, SECURITY DEFINER and ACL; must be applied before `INGEST_BUFFERED_SEARCH_FEED_SECOND_VERSION=on`, else the feeder refuses every stage `sql_same_second_unavailable`) |
| `upstream:20261105045030_session_consumer_project_text_grant.sql` | search_consumer_runtime EXECUTE on `sessions.session_directory_project_text(text,text,text)` (slot 045030; grant only; the partial expression index `session_directory_tenant_project_text_trgm_idx` evaluates it as the writing role, so without it consumer directory writes carrying a project id, project key or repository fail `42501`; needs the bare consumer role first, absent fails closed `55000`) |
| `upstream:20261105046000_analysis_jobs.sql` | table `sessions.session_analysis_jobs_v2` |
| `upstream:20261105050000_operator_session_erase.sql` | table sessions.session_erasure_receipts (operator per-session erase) |
| `upstream:20261105050020_operator_session_erase_runtime.sql` | table sessions.session_erasure_writes (durable in-flight writes, default-off runtime RPCs) |
| `upstream:20261105050010_operator_session_erase_fence_check.sql` | trigger ingest_erase_fence_index_guard on sessions.session_index; claim/commit call ingest_erase_fence_extend |
| `upstream:20261105057000_session_directory_users_aggregate.sql` | function sessions.session_directory_users_for |
| `upstream:20261105062030_legacy_export_scope_authority.sql` | table sessions.legacy_export_scope_authority and its register/page/still-fenced RPCs |
| `upstream:20261104060000_ingest_canonical_publication.sql` | table `sessions.ingest_publication_heads` |
| `96bulls:0001_96bulls_observability.sql`                       | column sessions.pipeline_jobs.traceparent                                                                               |
| `96bulls:0002_session_ext_and_summaries.sql`                   | table sessions.session_index_ext                                                                                        |
| `96bulls:0003_fanout_ledger.sql`                               | ALTER-only: column sessions.session_index_ext.fanout_revision                                                           |
| `96bulls:0005_operator_session_erase_guards.sql` | table sessions.session_erasure_optional_guards |
| `96bulls:0006_summary_regeneration.sql` | ALTER-only: column sessions.session_summaries.degraded (coverage/retry columns) |
| `96bulls:0007_summary_erase_cutover.sql` | view sessions.session_summaries_runtime (summary statement gates, runtime cutover, Bob definer writes) |
| `96bulls:0004_summary_pointers.sql`                            | DELETE + ALTER: column sessions.session_summaries.object_key (summary dropped)                                          |

**Buffered search feed role (`20261105043870`).** `buffered_search_feed_runtime` is created
`NOLOGIN NOINHERIT` by `supabase/bootstrap/session_ingest_roles.sql` and its RDS and Cloud SQL
variants (reserved in `hoopdb_runtime_role_rds.sql`), exactly like `bulls96_acquisition_installer`.
The migration gives it `USAGE` on `sessions` and `EXECUTE` on the three feed RPCs only (no table
right); each RPC admits only the genuine login (`session_user` is the role, role setting `none`).
`hoopdb-migrate` runs the generated `supabase/bootstrap/buffered_search_feed_runtime_verify.sql` as
the last phase 2 verifier. `supabase/bootstrap/buffered_search_feed_runtime_role.sql` grants LOGIN
with the 5s/2s/10s timeout profile; run the verifier before and after it.
`supabase/bootstrap/buffered_search_feed_runtime_role_nologin.sql` reverts it (NOLOGIN, password cleared,
timeouts reset; same Khaliq OK, feeder flag off and credential dropped first; the verifier accepts the
resulting bare profile). NOLOGIN and the cleared password stop new authentication only; pooled
connections already open keep working, so treat the revert as runtime disarm only once the feeder
flag is off and in-flight feed invocations have finished. The rollback revokes the
schema `USAGE` and keeps the role. Applying the migration, the LOGIN step and provisioning the
feeder's credential (secret fields `buffered_search_feed_database_url` /
`buffered_search_feed_database_ca_pem`, password from 1Password, never on disk) each need Khaliq's
separate, explicit OK; no deploy workflow sets them, and without them the feeder stays off.

For each ALTER or replacement step (`20261025000300`, `20261030000000`,
`20261102010000`, `20261102020000`, `0003`, `0004`),
real PostgreSQL 15 and 17 tests cover two states. Honestly applied and ledgered is
accepted with no false positive. Applied but unledgered is refused before any write.

It never imports a backlog into the ledger and never marks a step applied. Resolving any of
these is an explicit operator decision, recorded in the activation dossier (#98):

1. choose one authority for this database (`hoopdb-migrate`, or the Supabase CLI, never
   both);
2. reconcile by hand and review the result: for example, recreate a disposable database;
   or verify each object against the file and have the owner write ledger rows in a
   reviewed change;
3. only then rerun the migrator.

**Evidence.** The `pg-proof` workflow (`.github/workflows/pg-proof.yml`) runs
`scripts/pg-proof/role-proof.ts` on the exact head against real PostgreSQL 15 and 17
service containers. It uploads `pg-proof-pg15` and `pg-proof-pg17` artifacts, each a JSON
file (head, server version, each case's pass/fail) plus its log.

## Function boundary (threat, residual, activation gate)

**Threat.** PostgreSQL gives every new function PUBLIC EXECUTE by built-in default, and a
per-schema `ALTER DEFAULT PRIVILEGES` cannot revoke that. Where no owner-scoped control is
installed, a function created in `sessions` after a migrate, outside the migrator (a
hand-run DDL, a future tool), is **directly invocable** until the next migrate's revoke.
Anyone with USAGE on `sessions` can call it, by database credential or through PostgREST
RPC. Real PostgreSQL tests show both sides:

- with the selfhosted control installed, such a function is **not** invocable (42501);
- with the built-in default in place, an unrelated role calls it.

**What does fail closed.**

- **The live gate** (`SESSIONS_FUNCTION_GATE_SQL` in `src/shared/db.ts`, part of every
  readiness check and every worker claim) refuses with `55000` when any `sessions`
  function is EXECUTE-able through PUBLIC, or by the runtime role unless it owns the
  function (owner-run local). Readiness goes 503 at the next probe and the worker stops
  claiming (tested on PG15 and PG17).
- **The ACL manifest** (`src/hoopdb/sessions-function-acl.json`) is the exact expected
  ACL of every `sessions` function after a clean migrate. CI compares it on PGlite and on
  real PostgreSQL 15 and 17.

**Who reaches `sessions`, by which path** (from the repository, not from a live query):

| Path                                                                            | Roles                                                                                                                                                                                                                                                                                                          | Evidence                                                                              |
| ------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------- |
| PostgREST RPC, `Content-Profile: sessions` (so `sessions` is an exposed schema) | the search Worker, via `authenticator` role switching                                                                                                                                                                                                                                                          | `src/proof/aws/checks.ts` (`/rpc/search_session_directory`), #73 real-PostgREST tests |
| `authenticator` memberships                                                     | `session_directory_search_worker` (NOINHERIT, no ADMIN: the Worker contract); on Supabase also the platform's `anon`, `authenticated`, `service_role`                                                                                                                                                          | migration 20261030020000 role guard; Supabase platform defaults                       |
| USAGE on `sessions`                                                             | `authenticated`, `service_role` (20261025000000), `session_directory_search_worker` (20261030020000); `anon` has none                                                                                                                                                                                          | the migrations; PGlite mapping                                                        |
| EXECUTE (effective, after a clean migrate)                                      | Worker: only the exact JWT-scoped read RPCs in the manifest. `authenticated`: `jwt_org_id`, `jwt_workspace_ids`, `member_of`, `repo_group`, `repo_live`, `repo_visibility_ids`. `service_role`: only the exact runtime RPCs in the manifest. `anon`: none. PUBLIC: none. | `src/hoopdb/sessions-function-acl.json` (exact, CI-checked)                           |

So the "(B) `sessions` is unexposed and no untrusted role has USAGE" alternative **cannot
hold**: exposure is by design, and `authenticated` holds USAGE. Exposure is not the
problem. The problem is PUBLIC EXECUTE on future functions. Each intended RPC has explicit
grants to the exact API roles and PUBLIC stays revoked.

**Function-boundary gate (selfhosted and supabase; only explicit local mode is ungated).**
Before any write, the migrator refuses with `function_boundary_unproven` unless the catalog
proves the control that `HOOPDB_FUNCTION_BOUNDARY_MODE` selects. That variable is
configuration chosen by the reviewed deployment, not a human approval: the catalog control
itself is the proof. The old name, `HOOPDB_FUNCTION_BOUNDARY_APPROVED`, is refused, so stale
config fails closed.

- **`global-default-revoke` (the only mode implemented):**
  `ALTER DEFAULT PRIVILEGES FOR ROLE <role> REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC`
  in the HoopDb database, for the migration owner and for every other role that can
  create functions in `sessions`.
  - **selfhosted:** the privileged, idempotent
    `supabase/bootstrap/hoopdb_function_default_revoke.sql`
    (`-v migration_owner=hoop`, run as a superuser, in the HoopDb database) installs it
    before migrate. It sets the global function default of the owner **and of every
    superuser** (a superuser can always CREATE in `sessions`). That is global for those
    roles: every function they create later in that database, in any schema, starts
    executable by its owner only. That is safe only because the selfhosted database is
    dedicated to HoopDb. Before any write it refuses (nothing changed) when a target's
    existing default grants anything beyond the built-in owner/PUBLIC EXECUTE (a poisoned
    default, for example EXECUTE to `authenticated` or a grant option), or when another
    role can CREATE in `sessions` without an exact-safe default of its own, or a
    `sessions`-scoped function default grants another role. Its
    postcondition re-checks every owner, superuser and `sessions` creator. Real PG15/17
    tests show:
    - a new owner function in `sessions` and in a second schema is not
      PUBLIC-executable;
    - after the bootstrap, functions created later in `sessions` by the owner and by a
      superuser are not executable (`has_function_privilege`) by PUBLIC (a fresh role),
      `authenticated` or the runtime role;
    - both poisoned-default variants fail the bootstrap with `pg_default_acl` unchanged,
      and `--activation-check` and migrate refuse;
    - the intended grants survive the revoke and the next migrate: the Worker's three RPCs,
      `authenticated`'s six helpers and `service_role`'s grants, all checked against the
      ACL manifest;
    - the AWS CNPG and GCP fixture env resolves to this profile (the catalog still
      decides).
  - **supabase:** the owner is `postgres`, so the same statement would reach every future
    postgres-created function in every schema of the project. It is never run from here.
    An operator decides it (#98), and until then supabase migrate stays refused. The
    operator path (dossier 4.2, each live step needs Khaliq's OK): `postgres`'s own
    `ALTER DEFAULT PRIVILEGES FOR ROLE postgres REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC`
    (blast radius: every schema), then `--activation-check` with
    `HOOPDB_DB_MODE=supabase`, then migrate.
  - **Supabase platform trust root (supabase mode only):** Supabase's `postgres` is not
    a superuser and cannot alter `supabase_admin`'s defaults. So in
    `HOOPDB_DB_MODE=supabase` a CREATE-capable role is left out of creator coverage only
    when BOTH `pg_roles.rolsuper` is true at gate time AND its name is in the
    code-reviewed `SUPABASE_PLATFORM_SUPERUSERS` constant (`supabase_admin` only,
    cited from the Supabase roles docs). No environment variable changes the list. Any
    other superuser (for example `ops_admin`), a listed name that is not a superuser,
    and the migration owner stay covered. Excluded roles are listed with their attributes
    in `excluded_platform_superusers`. `selfhosted` keeps the full check, superusers
    included (tested on PG15 and PG17).
  - **Google Cloud SQL (`cloudsql` mode):** Google documents `cloudsqladmin` as an
    immutable system user with database-superuser privileges. The fixed
    `CLOUDSQL_PLATFORM_SUPERUSERS` allowlist therefore excludes exactly
    `cloudsqladmin`, only while its catalog row is still SUPERUSER and never when it is
    the migration owner. No environment setting extends the list. The customer
    migration owner runs `cloudsql_owner_function_default_revoke.sql`; every ordinary
    role with effective CREATE in `sessions`, including the owner, remains covered by
    the catalog gate. `cloudsql_migration_roles.sql` uses and drops a disposable
    CREATEROLE trampoline; dropping it removes PostgreSQL 16+ automatic creator
    memberships and leaves `anon`, `authenticated`, `service_role`, and the NOLOGIN
    Worker membership-free. The consumer role is not trampolined: the migration
    owner provisions it with `session_consumer_roles.sql` and keeps the ADMIN
    creator edge (N1). The Cloud SQL `service_role` is NOBYPASSRLS and exists only
    to satisfy shared migration grants; the GCP runtime never connects as it. The
    canonical verifier then proves the Worker role and grants.
  - **Amazon RDS for PostgreSQL (`rds` mode):** the same shape with AWS's internal
    `rdsadmin` as the trust root (`RDS_PLATFORM_SUPERUSERS`, exactly `rdsadmin`, only
    while SUPERUSER, never the owner). The master runs
    `rds_owner_function_default_revoke.sql`, which sets the exact default for itself and
    for `rds_superuser` (NOLOGIN, not SUPERUSER, and CREATE-capable on `sessions`, so not
    excluded). Every other CREATE-capable role, any second superuser and any other
    `rds_superuser` member stay covered. Aurora is not covered.
- **Exact default ACL:** the migration owner's `pg_default_acl` row with
  `defaclnamespace = 0` and `defaclobjtype = 'f'` must normalize to EXACTLY
  `{<self>:EXECUTE}`: owner EXECUTE, no grant option, no other grantee. Merely "PUBLIC
  revoked" is not enough: a default that also grants `authenticated` (or anyone) EXECUTE,
  or carries a grant option, refuses the gate. No row means the built-in default (PUBLIC
  EXECUTE) and refuses too.
- **Creator coverage, before any function exists:** every role with effective CREATE on
  `sessions` (`has_schema_privilege`, so membership, the schema owner and superusers
  count) must be the migration owner or have its own exact-safe global function default.
  A CREATE-capable role that has not created anything yet still refuses the gate (tested
  on PG15 and PG17). Separately, every existing `sessions` function must be owned by the
  owner (`sessions_functions_owned_by_owner`).
- **Run-time exact manifest (every non-local mode: `global-default-revoke` in
  `selfhosted`, `cloudsql` and `rds`, `event-trigger` in `supabase`):** after the last
  migration, inside the validation transaction with phase 2 and the PASS write, every
  `sessions` function's ACL must equal `src/hoopdb/sessions-function-acl.json` plus
  `<runtime role>:EXECUTE` on `RUNTIME_APPLICATION_FUNCTIONS` (#116)
  (`sessionsFunctionAclDrift` in `src/hoopdb/migrate-guards.ts`). Any difference, an
  extra grantee such as `authenticated` or a missing manifest grant, refuses with
  `function_acl_drift`: the transaction rolls back, nothing is marked PASS and the
  readiness marker stays `pending`, so readers stay not ready. Local (Docker dev) mode
  has no such check. No Cloud SQL-specific grantee (for example `cloudsqlsuperuser` or
  an IAM role) is granted on `sessions` functions by the repository: the trampoline
  bootstrap (`cloudsql_migration_roles.sql`) creates roles only, and the Cloud SQL
  pg-proof path matches the manifest. A live Cloud SQL instance is NOT OBSERVED. Tested on
  PG15 and PG17 (selfhosted extra grant refused, marker pending, clean migrate passes)
  and in the unit-test mode matrix.
- **Read-only preview:** outside local mode, with `HOOPDB_RUNTIME_ROLE` set,
  `--activation-check` runs the same comparison read-only and reports
  `function_acl_drift_extra` (grants the migrator would refuse, duplicate grantors
  included; exit 1), `function_acl_missing_refused` (missing manifest grants nothing
  re-adds, such as `service_role` on an existing function; exit 1), `function_acl_missing`
  (only what the migrator adds: the runtime role's #116 grants, and functions a pending
  migration creates; exit 0) and `function_acl_public_revoked` (PUBLIC EXECUTE the migrator
  revokes first; exit 0). Known gap, on the safe side: when a pending migration would itself
  re-grant a missing grant on an **existing** function, the preview still lists it under
  `function_acl_missing_refused` (exit 1), although the migrate would pass. The preview can
  only over-refuse, never under-refuse. In that case, read the pending migration and
  proceed only on its reviewed grants.
- **No schema-scoped grant in `sessions`:** a function default defined `IN SCHEMA sessions`
  (by any role) adds to the global default, so any entry granting a role other than its
  own (for example `authenticated`) refuses the gate and the bootstrap
  (`sessions_schema_function_defaults` must be empty; tested on PG15 and PG17).
- **`event-trigger` (supabase only):** a reviewed `ddl_command_end` event trigger scoped
  to `sessions`, with no project-wide `ALTER DEFAULT PRIVILEGES`. Accepted only with
  `HOOPDB_DB_MODE=supabase`; `selfhosted`, `cloudsql`, `rds` and `local` refuse it
  (`function_boundary_mode_unsupported`) and keep `global-default-revoke`.
  - **Install:** `supabase/bootstrap/hoopdb_sessions_function_boundary_supabase.sql`, run
    as `postgres` after the runtime-role and Worker bootstraps and before migrate
    (`-v runtime_role=bulls96_runtime`). Transactional and mode-bound. It creates schema
    `hoopdb_boundary` (no PUBLIC access), the SECURITY INVOKER plpgsql function
    `hoopdb_boundary.sessions_function_boundary()` (`search_path = pg_catalog, pg_temp`,
    everything fully qualified) and the trigger `hoopdb_sessions_function_boundary` on
    the exact tag set: `CREATE`/`ALTER` `FUNCTION`, `PROCEDURE`, `AGGREGATE`,
    `ALTER ROUTINE`, `GRANT`, `REVOKE`, `ALTER DEFAULT PRIVILEGES`, `CREATE`/`ALTER
EXTENSION`, `ALTER SCHEMA`, `CREATE TYPE`. It sets the trigger `ENABLE ALWAYS`
    (`'A'`): an `'O'` trigger is skipped in sessions with `session_replication_role =
replica` (confirmed on PG 17.11), as dump and restore tooling sets. Idempotent; an
    existing trigger (including one only `'O'`) or runtime role that differs is refused
    (operator decides). If `CREATE EVENT TRIGGER` is refused (no
    supautils), it fails closed with 55000 and creates nothing.
  - **Adding a `sessions` function:** a migration that adds or changes a `sessions`
    function must, in the same change, update `src/hoopdb/sessions-function-acl.json`, the
    trigger's embedded manifest, its SECURITY DEFINER list (and
    `RUNTIME_APPLICATION_FUNCTIONS` if it is a runtime function), and
    `SESSIONS_FUNCTION_EVENT_TRIGGER_PROSRC_SHA256`; the unit tests fail otherwise.
  - **What it enforces, at fire time** (it filters by the schema NAME `sessions`, which
    need not exist at install): routines created in `sessions` get PUBLIC revoked (the
    range and multirange constructors of a `CREATE TYPE ... AS RANGE` are checked too:
    PostgreSQL makes the bootstrap superuser their owner, so that command is aborted
    instead of leaving PUBLIC-executable functions that would block every later function
    GRANT); then
    the command is aborted (42501) when a touched `sessions` routine is owned by anyone
    but the migration owner, holds an ACL entry outside the embedded manifest (equal to
    `src/hoopdb/sessions-function-acl.json`; owner-only for an unmanifested signature;
    the runtime role written into the function only on `RUNTIME_APPLICATION_FUNCTIONS`),
    or is SECURITY DEFINER outside the frozen list; or when a `sessions`-scoped function
    default grants another role. A function GRANT/REVOKE, an extension or schema change
    rechecks every `sessions` routine. While migrations run the check is "subset of the
    manifest"; exact equality is checked after every non-local migrate (see "Run-time exact
    manifest" below), and the live gate still refuses PUBLIC-executable
    `sessions` functions. Blast radius: a function GRANT
    anywhere in the database is refused while `sessions` itself violates the manifest.
  - **Gate (more than its name):** before any write the migrator (and
    `--activation-check`) compares the catalog with frozen constants in
    `src/hoopdb/migrate-guards.ts`: `evtevent = ddl_command_end`, the exact sorted tags,
    `evtenabled` exactly `A` (ALWAYS), `evtowner` and the function owner = the migration owner, the
    function oid = `hoopdb_boundary.sessions_function_boundary()`, the prosrc sha256
    (normalized: the runtime-role literal put back to its placeholder), `proconfig`
    exactly the pinned search_path, SECURITY INVOKER, volatile, plpgsql, returns
    `event_trigger`, not PUBLIC-executable, the runtime role in the body =
    `HOOPDB_RUNTIME_ROLE`, and schema `hoopdb_boundary` private. Any drift:
    `function_boundary_unproven`. The trigger covers the migration owner (its global
    default may stay built-in); every other CREATE-capable role still needs its own exact
    default, and the platform trust root rule above still applies. Other event triggers
    are listed (`other_event_triggers`): a GRANT a hostile trigger runs is itself DDL and
    fires the reviewed trigger, which aborts it (tested).
  - **Supabase behaviour (from docs and supautils, NOT OBSERVED on the project):**
    Supabase documents that `postgres` can create event triggers
    (https://supabase.com/docs/guides/database/postgres/event-triggers). supautils
    (https://github.com/supabase/supautils, "Privileged Role", "Non-Superuser Event
    Triggers") creates the object as the superuser and then changes its owner to the
    privileged role, so the gate expects `evtowner = postgres` and fails closed otherwise.
    Privileged-role triggers are skipped for superusers and reserved roles, so DDL run as
    `supabase_admin` is not covered: consistent with the platform trust root. They also do
    not fire for `CREATE EXTENSION` (supautils issue 123); the post-migrate manifest check
    and the live gate remain. If `postgres` may set `session_replication_role` (supautils
    `privileged_role_allowed_configs`; the README's example; not verified for the
    project), a session in `replica` mode would skip an `O` trigger, which is why the
    trigger is `A` and the gate accepts only `A`. In every skipped case (superusers,
    reserved roles, `CREATE EXTENSION`) only the live gate (PUBLIC or the runtime role)
    and the next migrate's checks catch a bad ACL. An owner or superuser could still run
    `ALTER EVENT TRIGGER ... DISABLE`; the next migrate's gate refuses it and the live
    gate keeps refusing PUBLIC-executable functions. Whether supautils permits
    `CREATE EVENT TRIGGER` and `ALTER EVENT TRIGGER ... ENABLE ALWAYS` for `postgres` on
    the project is NOT OBSERVED; if `CREATE` is refused the bootstrap fails closed.
  - **Tests:** PGlite (profile binding, a name-only trigger refused, fresh full migrate,
    behaviour, 11 drift cases, other creators, frozen constants vs the file) and real
    PG15/17 on the Supabase-shaped cluster (`supabase_admin` OID 10, non-superuser
    `postgres`; supautils emulated for the install only): no supautils fails closed;
    fresh full migrate passes; GRANT to PUBLIC, `anon` or `authenticated` (unmanifested),
    SECURITY DEFINER, `OWNER TO`, a `sessions` default, another role's function, and a
    hostile second trigger are aborted; CREATE OR REPLACE keeps the ACL; other schemas are
    unaffected; disabled, replaced body, function or trigger owner changed, missing tag,
    SECURITY DEFINER, PUBLIC-executable, a function setting added, schema opened, and a
    runtime-role mismatch each fail the gate before any write. Also: CREATE PROCEDURE and
    CREATE AGGREGATE (owner-only, grants outside the manifest aborted), `SET SCHEMA` into
    `sessions` and RENAME away from or into a manifest signature, `CREATE EXTENSION ...
SCHEMA sessions` and `ALTER EXTENSION ... SET SCHEMA sessions` (plain PostgreSQL,
    where the trigger fires), `CREATE TYPE ... AS RANGE`, replica mode (`A` still aborts a
    PUBLIC grant; an `O` trigger is skipped there and the gate refuses it), and a missing
    manifest grant refused by the next migrate (`function_acl_drift`). Residual: the
    harness emulates supautils by making `postgres` a superuser for the install only, so
    it does not reproduce supautils' skips for superusers and reserved roles; on plain
    PostgreSQL the trigger fires for superusers too.

The evidence is names, booleans and hashes only (null where absent):

- `migration_owner`;
- `sessions_unexposed_and_no_untrusted_usage`, always false here;
- `owner_function_default` (the normalized owner row: `<self>`, `PUBLIC` or
  `role:PRIVILEGE`, `*` marking a grant option; `<built-in>` when no row exists) and
  `owner_function_default_exact`;
- `sessions_create_roles`: each role able to CREATE in `sessions`, with `superuser`,
  `is_migration_owner`, its normalized `function_default` and
  `function_default_exact`; then `sessions_create_roles_covered`;
- `db_mode` (`unspecified` when `--activation-check` runs without `HOOPDB_DB_MODE`:
  full coverage) and `excluded_platform_superusers` (supabase mode only: each role's
  name, `rolsuper`, `rolinherit`, `rolcreaterole`, `rolcreatedb`, `rolcanlogin`,
  `rolreplication`, `rolbypassrls` and its function default);
- `sessions_schema_function_defaults` (`role>grantee:PRIVILEGE` entries; must be empty);
- `sessions_functions_owned_by_owner`;
- `event_trigger_present`, `event_trigger` (the full definition above, with `verified`)
  and `other_event_triggers`;
- `mode`;
- `satisfied`.

`bun src/hoopdb/migrate.ts --activation-check` prints it and exits 1 if unproven (set
`HOOPDB_DB_MODE` to the deployment's mode; an invalid value exits 1 with
`db_mode_invalid`). The
real-PG proof JSON carries the same evidence for a bootstrapped selfhosted database
(`function_boundary_evidence`). The live gate (readiness and worker claims) checks
existing functions only; the default-ACL and creator evidence is enforced by the migrator
and `--activation-check`.

**Claim paths.** The worker's only claim paths are each stage's `pollPostgresStage` and
the side tick, all through `workerTick`, which runs the live gate (sessions-function
check included) before each one. A table-driven test proves the order. The ingest and the
courier claim no queue work.

**Durable follow-up (open):** a dedicated `sessions` object owner, so an owner-scoped
global default revoke has no blast radius outside HoopDb. That needs an ownership transfer
of live objects, so it is out of scope for #99. The schema-specific event trigger above is
the reviewed alternative for Supabase. Tracked in #98.

## Amazon RDS for PostgreSQL (`rds` mode)

This is a self-host/customer profile. Production remains Supabase + S3 under
ADR 0001; enabling this profile does not authorize a production database change.
`HOOPDB_DB_MODE=rds` is now accepted (previously it was `db_mode_invalid`), and it
refuses a server without the required RDS catalog shape before any migration write.

RDS for PostgreSQL 16+ only (CI emulates PostgreSQL 16 and 17). **Aurora is a
separate variant and is NOT covered** (`aurora` is `db_mode_invalid`). The master user is a
CREATEROLE/CREATEDB member of `rds_superuser`, not a superuser; the only superuser is AWS's
internal `rdsadmin`, the bootstrap superuser. The generic bootstraps refuse that master
(42501), the shim cannot create its BYPASSRLS `service_role`, the master cannot alter
`rdsadmin`'s default privileges, and the Cloud SQL files refuse the missing Cloud SQL roles.

**Contract.** The migration owner is the master (or another CREATEROLE `rds_superuser`
member, used consistently), owns the HoopDb database, and is the connection of every step
below and of the migrator. In rds mode the migrator refuses before any write unless the
catalog shows that shape (`rds_profile_unproven`).

**Order, as the migration owner, connected to the HoopDb database:**

1. `rds_owner_function_default_revoke.sql`: the exact global function default for the
   owner and for `rds_superuser`, set together or not at all.
2. `rds_migration_roles.sql`: the fixed NOLOGIN roles (the Cloud SQL set
   minus the consumer role below, including `bulls96_privacy_eraser` and
   `bulls96_babysitter_retention` required by
   041000 and 042000) through a disposable CREATEROLE
   trampoline, so they are membership-free (by design, afterwards only `rdsadmin` can alter
   or drop them).
3. `session_consumer_roles.sql`: the session-pipeline consumer's bare NOLOGIN
   role, created directly by the migration owner (same pattern as the runtime
   role in step 4), keeping the owner's unavoidable PG16+ ADMIN creator edge
   so the owner can promote it to LOGIN after migrate. The trampoline
   deliberately never provisions it: a trampoline copy would leave the owner
   unable to promote it (42501), and the membership recheck would refuse the
   edge.
4. `hoopdb_runtime_role_rds.sql -v migration_owner=<owner> -v runtime_role=<role>
   -v runtime_login=true`: the runtime LOGIN role, PUBLIC TEMPORARY revoked, CONNECT
   granted, in one transaction. Then set its password from 1Password (never on
   disk).
5. The phase 1 files `session_directory_search_worker.sql`,
   `session_token_verifier.sql`, `session_ingest_roles.sql`, `session_read_api_roles.sql`
   (here they only verify the existing roles) and the `session_consumer_roles.sql`
   re-run (converges on the step-3 role).
6. The migrator: `HOOPDB_DB_MODE=rds`, `HOOPDB_SUPABASE_SHIM=false` (or unset),
   `HOOPDB_ROLE_BOOTSTRAP` unset, `HOOPDB_RUNTIME_ROLE=<role>`,
   `HOOPDB_RUNTIME_ROLE_LOGIN=true`, `HOOPDB_FUNCTION_BOUNDARY_MODE=global-default-revoke`.
   Generation, ledger, sequence, checksum, exact-ACL and phase 2 checks are unchanged.

**Existing installs must re-apply step 1 once (#389).** Before this change the file set
only the master's default. On a real instance `rds_superuser` has effective CREATE on
`sessions` once the schema exists, so the first migrate passed and every later migrate
fails `function_boundary_unproven`. As the master, connected to the HoopDb database,
either re-run the idempotent file (it refuses, changing nothing, on a poisoned existing
default) or run this one statement:

```sql
ALTER DEFAULT PRIVILEGES FOR ROLE rds_superuser REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC;
```

The default is per database, so a new HoopDb database needs it too. Afterwards
`pg_default_acl` shows `{rds_superuser:EXECUTE:false}` for that role (global, functions)
and the migrator completes with nothing pending. The log line carries only the error
code (the log allowlist forbids free text); to see which role the gate names, run the
migrator once with `DEBUG=1`, which prints the catalog evidence (role names and booleans,
no credentials) to stderr. Do not exclude `rds_superuser` from the gate: the default is
the control.

**Proof:** `scripts/pg-proof/rds-profile-proof.ts` (CI job `rds-emulated-postgres`), against
disposable PostgreSQL 16/17 servers whose bootstrap superuser is named `rdsadmin`.
The proof verifies the actual Git checkout against the requested head and refuses
tracked source changes before connecting; each CI matrix job records the checkout
and uploads its own version-specific receipt. Emulation limits:
no `rds.*` parameters or parameter groups, no RDS extension allow-list, no IAM
authentication, no RDS-specific catalog hooks, and vanilla PostgreSQL refuses
`CREATE EVENT TRIGGER` to `rds_superuser` members where RDS allows it (irrelevant here: rds
mode uses `global-default-revoke`). `rds_superuser`'s effective CREATE on `sessions` is a
direct schema grant in the proof, because vanilla PostgreSQL cannot reproduce how RDS
provides it (a membership would be a cycle with the master); the proof shows the catalog
result and a second migrate, not AWS's mechanism.

**Live RDS gates still needed (the emulation claims none of them):**

- `SELECT oid, rolname, rolsuper FROM pg_roles WHERE oid = 10` is `rdsadmin`, SUPERUSER,
  and `rdsadmin` is the recorded grantor of the master's PG16+ creator edges.
- The master's attributes and memberships (`rds_superuser`, no SUPERUSER, CREATEROLE), that
  the master owns the customer-provisioned database, and that `rdsadmin` is the only SUPERUSER.
- `rds_superuser` is NOLOGIN and not SUPERUSER, and a second migrate on the same database
  passes.
- Steps 1-6 pass on the target engine version and parameter group, and the canonical
  readiness gate passes as the runtime role over TLS.
- Rotating the runtime password as the master through the approved operator path,
  with 1Password as the system of record, keeps the exact creator edge. No rotation
  tool or live rotation proof is supplied here. IAM database authentication is NOT supported: it
  needs `rds_iam` membership, which the allowlist refuses.
- `pg_trgm` and `btree_gin` are creatable by the master on the target version.
- Snapshot restore and major-version upgrade keep the role graph so steps 1-6 rerun clean.
- Post-migrate activation scripts that `ALTER ROLE` a fixed role to LOGIN
  (`session_ingest_role.sql`, `session_read_api_role.sql`,
  `canonical_project_events_role.sql`, `privacy_eraser_role.sql`,
  `babysitter_retention_role.sql`) cannot run as the master on trampoline-created
  roles (no ADMIN; 42501). Those LOGIN roles need a reviewed RDS path before activation
  (same structural question as Cloud SQL); migrate and readiness do not depend on them.
  The consumer's `session_consumer_role.sql` is the exception: the owner created the
  role in step 3, so the promotion runs as the master.

**RDS activation needs its own reviewed path.** With this bootstrap's membership-free
fixed-role graph, the customer migration owner has no ADMIN path to alter or drop
those roles; only the provider's `rdsadmin` can. The migration/PASS emulation does not
activate ingest, read API, project events, privacy erasure or babysitter retention,
and makes no application-activation claim. Do not run their LOGIN activation scripts
as the customer master or treat migration readiness as full application readiness.

## CNPG (self-hosted HoopDb)

- **Selfhosted bootstraps, every deploy, before migrate, as the CNPG superuser, in the HoopDb
  database:** `hoopdb_runtime_role.sql` (the dedicated runtime role; it also revokes PUBLIC
  TEMPORARY) and `hoopdb_function_default_revoke.sql` (the exact global function default for the owner and every superuser).
  Not wired yet: the Job is helm-charts #24's.
- **Phase 1, every deploy (required for existing clusters):** a Job ordered before
  `hoopdb-migrate`, for example a pre-migrate step in the same release. It runs phase 1 as
  the cluster superuser `postgres` (the CNPG superuser secret, `enableSuperuserAccess`),
  never as `hoop`, against the HoopDb database. It must succeed before migrate starts.
- **Phase 1, new clusters (optional extra):** `bootstrap.initdb.postInitApplicationSQLRefs`
  pointing at a ConfigMap built from the same file. CNPG runs it once, as `postgres`, at
  init. It never reruns, so the Job above is still the source of truth.
- **Phase 2, every deploy:** `hoopdb-migrate` itself runs it after the last migration (the
  `verify:session_directory_search_worker` step, `HOOPDB_ROLE_VERIFY`, on by default). With `HOOPDB_ROLE_VERIFY=false`, a
  separate post-migrate Job must run `session_directory_search_worker_mark_pass.sql` (not
  the bare verifier, which records nothing), or no reader becomes ready.

A CNPG managed role (`spec.managed.roles`) can express the attributes but not the
role-level `statement_timeout`, so it is not enough on its own.

`hoopdb-migrate` (`src/hoopdb/migrate.ts`) runs both checks on **every** migrate, and never
records either in the ledger:

- **Phase 1** is the `bootstrap:session_directory_search_worker` step, which runs before
  the migrations when the profile enables it (`HOOPDB_ROLE_BOOTSTRAP`, default the
  explicit `HOOPDB_SUPABASE_SHIM` choice; never in `supabase` mode, see below). As non-superuser `hoop`, it only verifies an
  already-provisioned role and fails closed with `42501` if the role is absent, so the
  deploy Job above must run first. On the local Docker stack, the migrator is the database
  superuser and the step creates the role.
- **Phase 2** is the `verify:` step, which runs after the migrations in every stage.

## Supabase (hosted)

On Supabase, `postgres` is not a superuser. Its behavior depends on the server version:

1. Read the version: `SHOW server_version_num;`.
2. **Below 160000 (PostgreSQL 15):** an operator runs the command above as `postgres`
   (CREATEROLE). Creating the role grants `postgres` nothing.
3. **160000 or above:** run the transactional Supabase entry point as `postgres`:
   `psql -v ON_ERROR_STOP=1 -X -f supabase/bootstrap/session_directory_search_worker_supabase.sql`.
   It binds the exact mode, creates the role and verifies the automatic edge in one
   transaction. A different member/grantor, non-super grantor, SET/INHERIT option,
   missing ADMIN option or any additional membership fails with `55000` and rolls back.
4. Check the role with the queries below, then apply the migrations with `hoopdb-migrate`.
   It writes the pending marker, runs phase 2 and records PASS. Migrations applied any
   other way write no marker, so no reader becomes ready (fail closed).
5. With `HOOPDB_ROLE_VERIFY=false`, an operator runs `mark_pass.sql` (above) as `postgres`
   after the migrations. It must exit 0 before the deploy counts as done.

## Checks

```sql
SELECT rolcanlogin, rolinherit, rolbypassrls, rolsuper, rolcreaterole, rolcreatedb, rolreplication
  FROM pg_roles WHERE rolname = 'session_directory_search_worker';
SELECT setdatabase, setconfig FROM pg_db_role_setting s
  JOIN pg_roles r ON r.oid = s.setrole WHERE r.rolname = 'session_directory_search_worker';
SELECT g.rolname AS role, u.rolname AS member, x.rolname AS grantor,
       x.rolsuper AS grantor_super, m.admin_option, m.inherit_option, m.set_option
  FROM pg_auth_members m
  JOIN pg_roles g ON g.oid = m.roleid JOIN pg_roles u ON u.oid = m.member
  JOIN pg_roles x ON x.oid = m.grantor
 WHERE 'session_directory_search_worker' IN (g.rolname, u.rolname);
SELECT d.deptype, pg_describe_object(d.classid, d.objid, d.objsubid) FROM pg_shdepend d
 WHERE d.refclassid = 'pg_authid'::regclass
   AND d.refobjid = 'session_directory_search_worker'::regrole;
```

Expected results:

- every attribute is `f`;
- exactly one settings row, `0 | {statement_timeout=2s}`;
- selfhosted/PG15: no membership rows until the separate authenticator binding;
- Supabase PG16+: exactly the `postgres`/`supabase_admin` creator edge described above.
- after the migrations, `pg_shdepend` lists only `a` rows: schema `sessions` and the three
  approved functions. Before `20261030020000`, it lists none.

## Rollback and removal

The migration's down path
(`supabase/rollbacks/20261030020000_session_directory_short_summary.down.sql`) revokes
what the migration granted and leaves the role at its spec. Removing the role is a
separate operator step, done as a superuser after every down that references it:
`DROP OWNED BY session_directory_search_worker; DROP ROLE session_directory_search_worker;`
in each database.

### Rolling back 062210 (lazy ACK T2 gate row)

The down (`supabase/rollbacks/20261105062210_lazy_ack_t2.down.sql`) refuses unless the gate row says off/main, and it
fails fast (55P03) while any ingest or erase transaction is open, the validation marker is in use or the gate table is
in use. A successful down restores 043800's staged ACK exactly and drops the gate table and its three functions.
It also refuses while a later migration is applied: first roll back 174329 only when unused (READ COMMITTED and transaction-held writer locks; its down refuses any generation, object or origin, including unknown history), then 174328 only when unused (its down refuses any namespace-bound publication image or move ticket), then 174327 only when unused (its down refuses any stamped pointer or run; never clear provenance to bypass it), then 174326, then transcript relevance, then 062350, then 062340, then 062330, then 062320, then 062300, then 062220, first, each with its own down.

After the down commits, readiness is pending, and every staged commit is refused (55000 `generation not ready`, a 503
to the client, which keeps the batch) until the owner restores readiness. Client retries alone do not clear a pending
marker. Restoring it takes three steps; each is a real-database or deploy operation and the owner's own decision:

1. Run the rollback target tree's own migrator as the owner. 062210 is absent from that tree, so nothing is applied;
   phase 2 validates the schema and marks PASS at that tree's generation.
2. Rebind the lazy policy and the admission rows to that generation (`src/hoopdb/ingest-generation-rebind.ts`). The
   operator path is the rebind mode of the gated overlap workflow (`src/hoopdb/ingest-generation-overlap-operator.ts`).
   The opt-in test `src/session-ingest/__tests__/lazy-ack-t2-rollback-target.postgres.test.ts` calls the rebind
   function directly; it does not exercise the gated workflow.
3. Serve that tree's Worker, so requests carry its generation. A batch the client re-sends then commits once on the
   043800 body.

So from the down's commit until step 3, ingest is unavailable for staged commits.

Slot reuse: a database that applied the earlier, reverted 062210 file holds a ledger row with the reverted file's
checksum. This tree's migrator and this down both refuse on that checksum mismatch. Such a database must first be
rolled back with the reverted file's own down; only then does this file apply.

## Rehearsal databases

The HoopDb ledger records each migration's sha256. The only historical checksum alias is
the guard-only `20261030020000` change: an existing ledger row holding
`c223b77e4c875cbc36499e6ca1c8e521b564ebf25facd87313b3e58335918de4` is accepted and
left unchanged, while a fresh database executes and records
`b0ddc7de8c4cff9454638c52563f37f1e1380ed577e2a7535f67ddc2c0b758ce`.
Both hashes, the migration name and the fact that this is the sole alias are pinned by a
test. Any third checksum or any other migration name fails closed. The alias is emitted
in migration logs and `--activation-check`; generation remains based on the current file.

Renamed migrations are adopted only through `MIGRATION_RENAME_ALIASES` (`migrate-guards.ts`),
never by editing `sessions.__96bulls_migrations`: an original-name row is read as its release
name in memory, only when both pinned shas match, logged and shown in the release plan and
`--activation-check`; any other original name or sha still refuses as `ledger_unknown_step`.
The ingest row is adopted only while `20261104040000_ingest_s3_proof_seed.sql` (which revokes
the original's seed grants) is planned with its pinned sha, else `ledger_alias_repair_missing`.
A ledger that records both the original and the release name refuses as
`ledger_alias_collision`, whatever the shas. A release-name row that holds the original sha is
hand-edited history: the original sha is accepted only through adoption, so it refuses as
`migration_changed`. The migrator and readiness (`schemaVerdict`) call the same
`resolveRenamedLedger`, so they reach the same verdict. The migrator refuses before any write;
readiness reports a refused alias as `schema_pending`. CLI authority checks cover both the
original and the current version of every selected alias.
The original file bytes and the released ledger are pinned as test fixtures
(`src/hoopdb/__tests__/fixtures/released-migration-history/`).

### Auth verifier append-only upgrade and membership

The vendored auth source filenames are preserved in their provenance comments.
This repository applies them as `20261104020000_auth_sessions.sql` and
`20261104020100_auth_session_verify.sql`, after existing upstream migrations.
Do not restore the earlier insertion timestamps: a populated upstream migration
ledger must remain a contiguous prefix. The migrator never renames/imports an
applied ledger row or bypasses its checksum/sequence guard. These auth migrations
are unreleased here; an installation with the earlier draft filenames already
recorded requires explicit operator reconciliation, not an automatic ledger edit.

The verifier bootstrap, migration role guard and phase-2 verifier all require a
switch-only authenticator membership: no ADMIN OPTION, and on PostgreSQL16+
`INHERIT FALSE, SET TRUE`; on PostgreSQL15 the authenticator member role must be
`NOINHERIT`. Existing unsafe membership is refused without changing it. Grants or
role changes remain operator actions. T0's target setup runs both privileged role
bootstraps before its sorted migration files.

`scripts/pg-proof/auth-upgrade-proof.ts` exercises the actual T0 setup, the pinned
21-step pre-auth base ledger plus preserved data, no-op retry, all three guards,
and effective inherited-vs-switch privileges on disposable PG15/16/17. It refuses
existing verifier/authenticator/directory roles and requires explicit disposable
cluster opt-in. The new proof runs before the general role proof in CI.


### Non-superuser consumer credential check

Before the first `SERVICE=session-pipeline-consumer-bootstrap` promotion by a
non-superuser owner, follow
[`selfhost-consumer-credential-probe.md`](../docs/selfhost-consumer-credential-probe.md).
PostgreSQL masks even an absent password in `pg_roles`; a separate privileged
operator installs the narrowly scoped fixed-role presence probe. This does not
replace the owner's explicit CREATEROLE/creator-ADMIN prerequisite or grant
catalog access. Missing helpers and unsupported managed-provider authority fail
closed; never clear a credential or change ownership to bypass the gate.
