# Work-groups clone-only rehearsal: pipeline integration contract

Status: design only. Nothing here authorizes a restore, a deploy, a database write,
a credential change or an approval filing. Every live step still needs its own
explicit owner approval. Resource names, ARNs, hosts and credentials are
deliberately absent; they live in the operator manifest, not in this repository.

## Purpose

The rehearsal replays the 23 pending schema steps that staging is missing onto a
disposable copy of staging, so the guarded release can be exercised without touching
live staging. This document fixes the contract between this repository's migrator
(`src/hoopdb/migrate.ts`) and the external rehearsal guard that drives it.

## Pinned inputs (verified offline at the base commit)

| Input | Value | How it was checked |
| --- | --- | --- |
| Base commit | `3647b4f334a7bcca6159d9b1a2800fcf3f176956` (ancestor of `main`) | `git merge-base --is-ancestor` |
| Step order | upstream lane (`supabase/migrations`, 138 files, sorted), then 96bulls lane (`src/hoopdb/migrations`, 6 files): 144 steps | `schemaSteps()` |
| Release target | `upstream:20261211001000_owner_session_erase.sql` (upstream #138, the last upstream step) | `migrationTargetSplit` |
| Expected pending | upstream #116 `20261105062300_search_index_stage.sql` through #138, inclusive: 23 steps | `migrationTargetSplit` over the ledger below |
| Held | none | same |
| Expected ledger | 121 rows: upstream #1-115 and all 6 96bulls steps | inferred; enforced at runtime |
| `expectedLedgerSha256` | `060b1df0ef38b8da95b1bf3b20978b81facc332c6a164c8d41244f35bdf53e67` | `migrationLedgerSha256` over those 121 rows' current file sha256s |
| `targetGeneration` | `ccf2c4b87546226c0a739515d36b68aaa0e54db131958bd9abfe500c2656a537` | `generation()`: 144 steps then the 7 `PHASE2_VERIFY` files |

The ledger digest matches only if the restored ledger stores the current file
checksums. A row carrying an accepted historical checksum alias
(`migrationChecksumAlias`) changes the digest. In that case `runMigrations` refuses at
the ledger check before any write, and the rehearsal stops. That is the intended
fail-closed outcome, not a defect.

## Migrator seam

`runMigrations(client, { profile, expectedLedgerSha256, expectedPending, target,
targetGeneration, beforeWrite })` with the RDS separate-database profile, verify on,
no shim, no bootstrap.

Under `pg_advisory_lock(961996, 1)` the migrator, in order:

1. runs the read-only preflight, including `rdsSeparateOwnerPreflight`;
2. checks the ledger digest, the exact pending list and the target generation;
3. calls `beforeWrite`;
4. performs its first write.

The guard therefore gets every check before any write, with its own last-moment checks
in `beforeWrite`.

Guard obligations on the pipeline side:

- **One dedicated connection.** Connect once, directly. No reconnect, no transaction
  pooler. `beforeWrite` takes no argument, so it must close over that same client.
- **Timeouts.** The migrator sets none. The guard sets `lock_timeout = '5s'` and
  `statement_timeout = '120s'` on the connection before calling `runMigrations`, so
  the advisory-lock acquire is bounded too. The guard takes no second advisory lock.
- **Deadlock retry is bounded.** The only retry in the migrator is for a role-check
  or verify step's own transaction that loses a deadlock (`40P01`):
  `ROLE_CHECK_DEADLOCK_ATTEMPTS = 3` attempts, sleeping 1s and then 2s between them.
  Each failed attempt rolls the whole transaction back, so nothing is half-applied;
  a retry happens only for `40P01` after that rollback succeeds, and any other error,
  or a failed rollback, stops the run.
  It runs on the same client under the same advisory lock, never re-runs an earlier
  schema step, `beforeWrite` or the claim, and rethrows after the third attempt. These
  bounds do not give the step a wall-clock deadline: an attempt is several statements
  (`BEGIN`, the mode binding, the hardening checks, the verifier SQL, the optional
  marker update, `COMMIT` or `ROLLBACK`), and `statement_timeout` limits each one
  separately, not the attempt or the transaction.
- **Connection cleanup.** The guard calls `release()` on its connection. A dedicated
  `pg.Client` has `end()`, not `release()`, so the adapter wraps it with a `release()`
  that calls `end()` exactly once on every path, including a refusal before the claim
  and a failure after it. If `connect()` throws before the adapter is returned, the
  connection factory itself ends the client it allocated.
- **No other entry points.** No CLI `--plan`, `inspectMigrations` or manual SQL against
  the clone.

## Migration owner on the clone

`rdsSeparateOwnerPreflight` refuses unless `current_user`:

- equals `session_user` (no `SET ROLE`);
- has none of SUPERUSER, CREATEROLE, CREATEDB, REPLICATION or BYPASSRLS;
- has zero role memberships and zero members;
- owns the current database and the `sessions` schema.

It also requires that `hoopdb_activation_executor` does not exist, that the server has
the RDS role shape, and PostgreSQL 16+.

A snapshot restore keeps staging's ownership, so the agreed design is:

- Keep the restored owner role as is. Rotate its password in place, on the isolated
  clone only, under the isolation approval and before any workload access.
- Create no new owner role. Do no ownership transfer, no membership grant and no
  `SET ROLE`.
- Bind the integration to the independently verified, approved restored role name from
  the operator manifest. Never infer it from `current_user`.
- Presume the staging credential usable until isolation is proven. Before admission,
  the operator supplies evidence of:
  - a clone-bound rotation;
  - removal of inherited auth paths;
  - session isolation;
  - separate vault, IAM and network policy;
  - the clone database's actual ACL, with no `TEMP` granted to `PUBLIC` (a database
    created with default privileges grants it, and the runtime-role check then refuses
    with `runtime_role_unsafe`).

  No cross-environment credential tests.

## Search bootstrap objects (read-only gate before dispatch)

Pending step upstream #121, `20261204201052_transcript_search_relevance.sql`, creates
objects that the consumer's search bootstrap (`ensureSchema`) can also create, without
a ledger row. At the base commit the migrator then refuses with `unledgered_schema`
before the claim and before any schema SQL: safe, but the rehearsal stops. A later
commit on `main` (`f5eb6d0ae`) adopts those objects only on an exact catalog match and
adds a read-only comparison, `scripts/sql/transcript-relevance-check.sql`. It cannot
be dropped in under these pins: `main` also adds a later migration, which changes the
generation, the image and the migrator code.

So, on the isolated clone, before dispatch, the operator runs that comparison
read-only (or an equivalent query pinned for review) and records the result:

- **Objects absent:** the pins above stand.
- **Objects present and an exact match:** stop. Re-pin to a reviewed build that
  contains `f5eb6d0ae` with the later migration held. That needs a new generation,
  image and review before any dispatch.
- **Objects present and different:** stop.

## Claim and failure semantics

- The isolation operator creates the protected clone-identity marker before dispatch.
  `beforeWrite` only reads it.
- `authority.claim(...)` is the guard's final external operation. Once claimed, any
  failure, including one before the migrator's pending marker, leaves the slot spent.
  There is no reset or automatic reclaim on an unknown outcome.

## Open before an integration digest can be filed

1. Independent source review of the guard (v3.3). The source is held on one machine
   and cannot be copied off it, so the review must happen there.
2. Operator manifest: the exact clone identifiers, approved owner role name, and the
   disposal inventory and budget cap. It is kept outside this repository.
