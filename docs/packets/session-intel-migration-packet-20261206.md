# Session-intelligence migration and advisor-index packet

Status: **prepared only; no apply or index build is authorized by this packet**.

This packet covers schema slots `062000`, `062070`, `062080`, `062090`,
`062100`, `062150`, `062160`, and `062170`, followed by the standalone
coordination-advisor candidate index. It contains no production identifier.
Resolve the database, project, release SHA, and connection through the private
operator workflow only after Khaliq approves the named action.

No migration, rollback, `CREATE INDEX CONCURRENTLY`, control-row write, flag
change, deploy, or workflow dispatch was run while preparing this packet.

## Authority and current-state evidence

Production schema changes use the guarded release process in
[`runbooks/guarded-session-schema-release.md`](../../runbooks/guarded-session-schema-release.md).
Do not run a migration file directly with `psql`: the guarded migrator also
records the ledger row, verifies the prefix and ACL, and advances the exact
schema generation marker. Applying only the SQL file would omit that state.

On 2026-12-06 this host could not establish live migration state without a
credential change:

- `op whoami` reported that the account was not signed in;
- no database connection suitable for a read-only catalog query was already
  present in the process environment; and
- no sign-in, secret read, connection, or workflow dispatch was attempted.

Therefore the live applied/pending state is **unknown**, not assumed absent.
After a read-only connection is separately available, capture the following
query output in the private release evidence before requesting an apply:

```sql
SELECT name, sha256, applied_at
FROM sessions.__96bulls_migrations
WHERE name = ANY (ARRAY[
  'upstream:20261105062000_coordination_advisories.sql',
  'upstream:20261105062070_coordination_advisor_readers.sql',
  'upstream:20261105062080_memory_documents.sql',
  'upstream:20261105062090_relayfacts_erase.sql',
  'upstream:20261105062100_relayfacts_user_erase.sql',
  'upstream:20261105062150_relayfacts_claims.sql',
  'upstream:20261105062160_session_intel_controls.sql',
  'upstream:20261105062170_session_intel_workspace.sql'
]::text[])
ORDER BY name COLLATE "C";
```

Also use the guarded release's read-only `plan` mode. Its immutable plan
artifact, rather than this packet, is authoritative for the live ledger digest,
pending prefix, held suffix, target generation, role/bootstrap requirements,
and ingest-overlap gate. A plan is not approval to apply.

## Order and exact source bytes

The exact migration statements are the complete, unedited bytes of the listed
up file at the pinned SHA-256. The exact rollback statements are the complete,
unedited bytes of its down file at the pinned SHA-256. Recompute every hash from
the reviewed release checkout and stop on any mismatch.

| order | slot and purpose | up SHA-256 | down SHA-256 |
| --- | --- | --- | --- |
| 1 | `20261105062000_coordination_advisories.sql`: advisory table, indexes, and access functions | `ed0189d50b7139b017187ee53eb6b12f66d066e01ee06168fd0d3f3e23f7e5ce` | `15b8c3958ccbfcaebd28bce8182546fd2405806139329a6d909b2d1c1cdba325` |
| 2 | `20261105062070_coordination_advisor_readers.sql`: worker fact and durable-limit readers | `9cb67556b416b956723e9ebbd8ca91eccb21e855caeddc811cdb848bad1061b0` | `a963cc68077fddc6da9f79d10c0b0a1148daea2171174f3b7bfdd11b0e831747` |
| 3 | `20261105062080_memory_documents.sql`: decision records | `a25c12f2ec2424644262da51892b43c568be014466653d9d8f1d1e99a57e6175` | `92b1945c2826383434e29f2ba37890ad5878516340db3ebc7302f9d072ee3fe6` |
| 4 | `20261105062090_relayfacts_erase.sql`: per-session decision-record erase and late-write fence | `8225a8e85863d42e504d05fafd367528cf1fee9769fdf883169de3e59d598f7a` | `8962fe39e11d8cc1d0602bf8fe19cc34fc8c28449d8390de510a87dbc17ee4d0` |
| 5 | `20261105062100_relayfacts_user_erase.sql`: per-user erase, fences, and writer serialization | `4bbb0561afa2ee9ed0c4e6e489aa99a5f5b2e31ec3d29ca86500763ef51ad039` | `d92774e50710afe0e1ab3d71523ecb107e6873eb6e1485407a593f92c983d056` |
| 6 | `20261105062150_relayfacts_claims.sql`: intent and constraint claims plus erase coverage | `f9c3cbf2fc71f942fd340659cbbba335872bd7859746746a39ccf03f581ed550` | `38cd8d7aa3da51b612f8e059ed30391c2217974ef2bb15ec37b6b12b3d991991` |
| 7 | `20261105062160_session_intel_controls.sql`: default-deny kill switches; no rows seeded | `26b633354375eae7f893ccebda8f3edc096936343c88abb0a8a4069b6d64e54f` | `6ae42de4cdeef1e04937450311518e3222a66b566ab9a07c940139c478193e23` |
| 8 | `20261105062170_session_intel_workspace.sql`: workspace-view readers | `0004f27029b3bb6e776e92433a9ee531ae00277e2587ccd5a356de7cf53065a5` | `56e3a77073545cd6a2bee20a4015c10ff7bc1639b48bf0562a7d2936398d447c` |

Run the hash check from the reviewed checkout:

```sh
shasum -a 256 \
  supabase/migrations/20261105062000_coordination_advisories.sql \
  supabase/migrations/20261105062070_coordination_advisor_readers.sql \
  supabase/migrations/20261105062080_memory_documents.sql \
  supabase/migrations/20261105062090_relayfacts_erase.sql \
  supabase/migrations/20261105062100_relayfacts_user_erase.sql \
  supabase/migrations/20261105062150_relayfacts_claims.sql \
  supabase/migrations/20261105062160_session_intel_controls.sql \
  supabase/migrations/20261105062170_session_intel_workspace.sql
```

The down-file hashes above must be checked the same way under
`supabase/rollbacks/`. A checksum mismatch invalidates this packet.

## Preconditions and apply gates

All of these must be true before a production `plan` request:

1. The exact release and target SHAs have green full CI, pipeline e2e, and
   PostgreSQL 15/16/17 proof.
2. The read-only ledger result and guarded release plan agree. A checksum
   mismatch, ledger gap, unexpected already-applied later step, or changed plan
   stops the release.
3. Required roles, function-boundary controls, release anchor, generation,
   manifest, and buffered-ingest overlap state satisfy the guarded release
   runbook.
4. `062090` and `062100` erase behavior has been proved before any decision
   writer is enabled. `062150` is not useful for live claims until its erase
   coverage is proved too.
5. All session-intelligence code defaults and hosted values remain off. Applying
   these migrations enables nothing, and `062160` inserts no control row.
6. A rollback owner, observation window, and stop decision are named. The
   rollback files are not routine toggles: some remove durable safety fences or
   data.
7. Khaliq has directly approved the exact apply target. Approval of code,
   another migration, the plan, or this packet does not count.

Request any production action as its own line. These identifiers are for the
approval record; they do not confer authority:

- `MIG-062000`: apply through `062000` to the named database and target SHA.
- `MIG-062070`: apply through `062070` to the named database and target SHA.
- `MIG-062080`: apply through `062080` to the named database and target SHA.
- `MIG-062090`: apply through `062090` to the named database and target SHA.
- `MIG-062100`: apply through `062100` to the named database and target SHA.
- `MIG-062150`: apply through `062150` to the named database and target SHA.
- `MIG-062160`: apply through `062160` to the named database and target SHA.
- `MIG-062170`: apply through `062170` to the named database and target SHA.
- `IDX-ADVISOR-RECENT`: build the exact concurrent index below on the named
  database.

The guarded workflow applies a migration prefix. If several pending rows are
intentionally covered by one apply, Khaliq's words must name that exact target
and the included rows; do not infer that one row's approval covers the others.
Do not dispatch `plan`, `bootstrap`, or `apply` from this packet.

## Expected locks and duration

The expected times below are scheduling envelopes, not measurements of the
unknown live database. The guarded release bounds each statement at 300 seconds
and uses a five-second lock timeout. Capture actual plan/census evidence before
approval; abort instead of widening either timeout ad hoc.

| slot | existing-object lock exposure | data work | scheduling expectation |
| --- | --- | --- | --- |
| `062000` | catalog/ledger locks; objects are new | two indexes on the new empty table; no backfill | normally seconds; stop if any statement approaches 300 s |
| `062070` | catalog/ledger locks for four function definitions | none | normally seconds |
| `062080` | catalog/ledger locks; objects are new | indexes on two new empty tables; no backfill | normally seconds |
| `062090` | `SHARE ROW EXCLUSIVE` while adding the trigger to `relayfacts_evidence_v1`, plus catalog/ledger locks | no row scan or backfill | normally seconds; a five-second lock wait cancels safely |
| `062100` | `SHARE ROW EXCLUSIVE` while adding triggers to the existing relayfacts tables, plus catalog/ledger locks | creates an empty fence table; no backfill | normally seconds; a five-second lock wait cancels safely |
| `062150` | catalog/ledger locks and function replacement; triggers are on its new tables | indexes on two new empty tables; no backfill | normally seconds |
| `062160` | catalog/ledger locks; objects are new | creates an empty control table; no seed rows | normally seconds |
| `062170` | catalog/ledger locks for two function definitions | none | normally seconds |

Before applying, record table sizes and activity without exposing row contents:

```sql
SELECT c.oid::regclass AS relation,
       pg_size_pretty(pg_total_relation_size(c.oid)) AS total_size,
       c.reltuples::bigint AS estimated_rows
FROM pg_class AS c
WHERE c.oid = ANY (ARRAY[
  to_regclass('sessions.session_directory'),
  to_regclass('sessions.relayfacts_v1'),
  to_regclass('sessions.relayfacts_evidence_v1')
]::oid[])
ORDER BY c.oid::regclass::text;
```

## Post-apply verification

Use the guarded release artifact first: every expected migration must be
ledgered at its pinned checksum, no held migration may be ledgered, the exact
target generation must be `PASS`, and the post-apply ingest check must be green.
Then run this read-only object check:

```sql
SELECT
  to_regclass('sessions.coordination_advisories') IS NOT NULL AS advisories_table,
  to_regprocedure('sessions.coordination_advisories_upsert_v1(text,text,jsonb)') IS NOT NULL AS advisories_writer,
  to_regprocedure('sessions.coordination_advisor_write_facts_v1(text,text,timestamptz,timestamptz,text,integer)') IS NOT NULL AS advisor_facts,
  to_regprocedure('sessions.coordination_advisories_recent_v1(text,text,timestamptz)') IS NOT NULL AS advisor_limits,
  to_regclass('sessions.relayfacts_v1') IS NOT NULL AS decision_table,
  to_regclass('sessions.relayfacts_evidence_v1') IS NOT NULL AS decision_evidence,
  to_regprocedure('sessions.relayfacts_evidence_erase_session_v1(text,text,text,text,uuid)') IS NOT NULL AS session_erase,
  to_regclass('sessions.relayfacts_erasure_fences') IS NOT NULL AS user_erase_fences,
  to_regprocedure('sessions.relayfacts_user_erase_v1(text,text,text,text)') IS NOT NULL AS user_erase,
  to_regclass('sessions.relayfacts_claims_v1') IS NOT NULL AS claims_table,
  to_regclass('sessions.relayfacts_claim_evidence_v1') IS NOT NULL AS claim_evidence,
  to_regprocedure('sessions.relayfacts_claims_v1(text,text,text,text,timestamptz,integer)') IS NOT NULL AS claims_reader,
  to_regclass('sessions.session_intel_controls') IS NOT NULL AS controls_table,
  to_regprocedure('sessions.session_intel_controls_v1(text,text)') IS NOT NULL AS controls_reader,
  to_regprocedure('sessions.session_intel_workspace_alerts_v1(text,text,integer)') IS NOT NULL AS workspace_alerts,
  to_regprocedure('sessions.session_intel_workspace_claims_v1(text,text,text[],integer)') IS NOT NULL AS workspace_claims;
```

Every result must be true. Separately prove that `session_intel_controls` is
empty unless a later, separately approved control-row action intentionally
changed it:

```sql
SELECT count(*) AS control_rows FROM sessions.session_intel_controls;
```

## Standalone advisor candidate index

This index is not a migration and has no ledger row. It supports the advisor's
global candidate predicate, for which the existing tenant/project indexes do
not lead on `last_activity_at`.

Use a direct owner connection with autocommit, never a transaction-mode pooler,
`BEGIN`, `psql -1`, or `--single-transaction`. The exact build statement is:

```sql
SET application_name = 'session-intel-advisor-index-prebuild';
SET statement_timeout = '30min';
SET lock_timeout = '5s';
CREATE INDEX CONCURRENTLY session_directory_advisor_active_recent_idx
  ON sessions.session_directory (last_activity_at DESC)
  WHERE deleted_at IS NULL AND project_id IS NOT NULL;
```

Before the build, run the verification query below. If one exact valid, ready,
live index already exists, the action is complete and the build must not run. If
the name exists with another definition or state, stop; do not rename, replace,
or drop it under the build approval.

`CREATE INDEX CONCURRENTLY` takes `SHARE UPDATE EXCLUSIVE`; normal reads and
writes continue, but it conflicts with another CIC, `VACUUM`, `ANALYZE`, and
some DDL, and it can wait for old snapshots between phases. The 30-minute
statement timeout is a hard ceiling, not an estimate. Before approval, measure
`session_directory` with the census above and time the exact build on a
representative non-production copy. Record the measured duration and request a
different reviewed ceiling if 30 minutes is not enough.

Monitor from a second read-only connection:

```sql
SELECT pid, relid::regclass AS relation, phase, blocks_done, blocks_total
FROM pg_stat_progress_create_index
WHERE index_relid = to_regclass('sessions.session_directory_advisor_active_recent_idx');
```

Verify one valid, ready, live index with the exact predicate and definition:

```sql
SELECT i.indexrelid::regclass AS index_name,
       i.indisvalid, i.indisready, i.indislive,
       pg_get_indexdef(i.indexrelid) AS definition,
       pg_get_expr(i.indpred, i.indrelid) AS predicate
FROM pg_index AS i
WHERE i.indexrelid = to_regclass('sessions.session_directory_advisor_active_recent_idx');
```

If a cancelled or failed build leaves an invalid index, do not retry with `IF
NOT EXISTS`. First prove that this query returns no row; an invalid index with a
progress row is still being built and must not be dropped:

```sql
SELECT pid, command, phase
FROM pg_stat_progress_create_index
WHERE index_relid = to_regclass('sessions.session_directory_advisor_active_recent_idx');
```

Only after that readback and separate approval for the cleanup, use this exact
autocommit statement, verify absence, diagnose the cause, and then request a
new build:

```sql
DROP INDEX CONCURRENTLY IF EXISTS sessions.session_directory_advisor_active_recent_idx;
```

That same statement is the index rollback. Dropping it does not affect schema
ledger state or correctness; the advisor returns to the bounded-result but
potentially sequential candidate read.

## Migration rollback

Rollback is reverse order only and requires a fresh, target-specific approval.
First turn off every dependent feature through separately approved control and
flag actions. Then use the complete pinned down file through the repository's
reviewed rollback procedure; never copy selected statements out of it.

Important non-reversibility and refusal conditions:

- `062170` removes read functions only; turn `READ_API_SESSION_INTEL_ENABLED`
  off first.
- `062160` drops operator controls and therefore makes clients fail closed, but
  it also removes the saved settings. Copy non-secret settings to the private
  operator evidence first if restoration is required.
- `062150` refuses while claim rows exist. Its override deletes every intent
  and constraint claim and evidence row and is not a routine rollback. Turn
  claims off first; using `relayfacts.rollback_drop_claims=true` needs explicit
  destructive approval.
- `062100` refuses while erasure-fence rows exist. Dropping those fences permits
  late writes for erased users; `relayfacts.rollback_drop_fences=true` needs
  explicit destructive approval.
- `062090` cannot restore erased evidence and removes the late-write fence.
- `062080` drops decision records and evidence; it is destructive.
- `062000` drops advisory rows and evidence; it is destructive.
- Every down file refuses if a later migration is still applied or its own
  ledger checksum does not match. Do not edit the ledger by hand.

A failed rollback transaction must be rolled back or disconnected before any
further attempt. Prefer forward repair. Migration rollback is not part of the
stage-0 operational kill switch.
