# Operator erase with Bob Costas and Referee running (self-host)

Status: **revision 7, cut 1 implemented in source** (migrations `20261208030000_operator_erase_unverified_receipts`,
`20261222010000_operator_erase_transition_reclassify` and 96bulls `0007_summary_erase_cutover`; the summary sentinels in
`src/session-erase/`). R7.4 (the verified path) is not implemented: `operator_erase_eligible_v1` is a constant false.
Sections 1 to 7 keep the revision 5 and 6 reasoning as written. Source only: no migration application, deploy, flag change,
IAM or customer data has been made. The chart allowlist stays empty. Owner:
`sessions-erase-worker-fence`. Lead: `layered-sessions-pipeline`. Independent
protocol review: `hard-delete-owner`.

Revisions 1–4 fenced the **workers** (durable obligations, claim proofs,
activation modes). Review showed that none of them can bound a write an
old or unregistered image already sent, so they cannot cover the existing
customer. Revision 5 moves the guarantee to the two places every writer,
old or new, must pass: **PostgreSQL** (statement gates) and **the object store**
(conditional-write fence objects). Worker obligations become optional later
hardening, not a release dependency.

## 1. What can re-create erased data

| Writer | Effect | Guarantee in rev 5 |
| --- | --- | --- |
| Bob summary object | PUT `…/s={sid}/summary/{short,long}.json.enc`, **always conditional**: `If-None-Match: *` (create) or `If-Match: <eTag>` (replace) (`src/bob-costas/summary-objects.ts` `writeSummaryObject`, via `packages/object-store/src/{s3,azure}.ts`) | §3 store fence |
| Bob pointer `session_summaries` | INSERT … ON CONFLICT / UPDATE (`covered_turns`) | §2 statement gate + existing row guard |
| Bob directory short summary | `session_directory` | already gated + guarded |
| Referee `set_session_state`, projection | `session_index`, `session_directory` | already gated + guarded |
| Referee verdict | `session_verdicts` INSERT | §2 statement gate + existing row guard |
| Referee objects | none | n/a |

`summary-objects.ts` `withDeadline` is a `Promise.race`: a timeout does
**not** cancel the PUT, so a request can complete at the store long after
its caller and process have gone. Rev 5 never relies on a writer having
stopped.

## 2. PostgreSQL: statement gates on the two tables that lack them

New additive migration `2026120802xxxx_operator_erase_worker_tables_gate.sql`:

```sql
CREATE TRIGGER ingest_erase_fence_index_lock BEFORE INSERT OR UPDATE OR DELETE ON sessions.session_summaries
 FOR EACH STATEMENT EXECUTE FUNCTION sessions.ingest_erase_fence_index_lock();
-- same for sessions.session_verdicts
```

`ingest_erase_fence_index_lock` (050010) is the existing gate that
`session_index` and `session_directory` already use. It takes GLOBAL
`(961996,50000)` SHARED before any row lock, and raises 40001 outside READ
COMMITTED once an erase has happened. Effects, for **any** image:

- A summary or verdict statement that started before the fence holds GLOBAL
  SHARED until its transaction ends. `ingest_operator_runtime_begin` takes org
  SHARED, then GLOBAL EXCLUSIVE, so the fence cannot commit until that
  transaction has committed or aborted, and purge then deletes its rows. Bob's
  transaction does its PUT **before** the upsert and has no network I/O after
  it. The gate is therefore never held across object or model I/O, and nothing
  mutates or locks rows before the PUT. (The stale SELECT is a plain read; the
  summary advisory lock is Bob's own and is not an erase lock.)
- A statement after the fence: the existing per-row
  `operator_erase_metadata_guard` (VOLATILE, so a fresh RC snapshot per query)
  sees the committed fence and suppresses the row. With 40001 outside RC, a
  stale snapshot cannot hide it.
- Lock order is unchanged: org, then GLOBAL, then per-session. These tables have
  no org recorder, so no hidden org lock is taken after GLOBAL.
- Down: drops the two triggers. It is refused once any erasure receipt exists.

This closes the "INSERT straddles fence+purge" hole for old Bob and old
Referee without changing them.

## 3. Object store: content-free conditional fence objects

In `eraseDiscoveredSessionBytes` (`src/session-erase/selfhost-eraser.ts`), for
every discovered session directory (every machine and date the strict discovery
finds, which is where any summary for that session can be written: next to its
manifest):

1. Delete every version and delete marker (as today).
2. For `summary/short.json.enc` and `summary/long.json.enc` in that directory,
   PUT the **fence object** with `If-None-Match: *`. The body is a fixed
   12-byte constant with no metadata, the same for every session, so it holds
   no customer content.
   - 2xx: the key is fenced.
   - 412 or 409: some write landed after step 1. Return to step 1 for that
     directory. This is bounded by `maxRunsPerTarget`; past the bound the run
     ends `verified: false` and is re-run.
3. Verification (fresh strict listing): **zero** versions and delete markers in
   the directory, except exactly one current version at each summary key whose
   size and eTag equal the pinned fence object. Anything else is
   `verified: false`.

Why this bounds old, unregistered and in-flight writers. Bob can only write
a summary object with `If-None-Match: *` or `If-Match: <eTag of a summary it
read>`. Once the fence object is current at the key:

- a create gets 412 (the key exists);
- a replace names an eTag that was deleted in step 1, and the fence object's
  eTag is a constant no Bob ever read, so it gets 412.

This holds for a request that was sent before the erase and completes later,
after a process exit, a timeout, a crash, a downgrade or a retry. A write that
completed between steps 1 and 2 makes step 2 fail with 412 and is deleted again.
No pod-stop, age or empty-listing argument is used.

The fence object is permanent and is part of the "permanently reserved
namespace" (`docs/operator-session-erase-sql.md`). Reruns keep it. The
publication-generation layout stays refused as today.

### Aliases

The summary key is `sessionPrefix(loc)` of the **manifest's** physical location
(layout-encoded session id), so canonical and physical identities that share a
directory share the key. Discovery already erases the physical directory of
every alias in scope, and fences are written per discovered directory. Tests
erase in both directions (canonical first and physical first) and show that
every version is gone and fenced in each.

## 4. Prerequisites (until met, an install stays unsupported)

| # | Prerequisite | Owner |
| --- | --- | --- |
| P1 | The deployed Bob image writes summaries only through `writeSummaryObject` (conditional). It is true at 93f2b2df; verify at the customer's running image SHA | this lane, given the SHA |
| P2 | The store is versioned and honours `If-None-Match: *` / `If-Match` on PUT. MinIO and Azurite in CI; a real store proof is owed (as for the eraser). S3 runtime preflight `GetBucketVersioning = Enabled` | this lane |
| P3 | The eraser identity can write exactly `<keyRoot>/*/summary/*.json.enc` (S3: `s3:PutObject` scoped to that pattern, plus `s3:GetBucketVersioning`; Azure Shared Key already can). An IAM change needs owner approval | infra / owner |
| P4 | Owner privacy decision: fence objects keep the object **key** (org, ws, machine, harness, date and session ids) indefinitely, with no content. The DB already keeps permanent fences with these ids | Khaliq |
| P5 | `BOB_COSTAS_MODEL` unset, empty, `off` or `extractive` (initial qualification excludes external model processing) | chart |
| P6 | `hoopdb-indexer` stays off; scope is ordinary synchronous canonical only (lead's acceptance scope) | chart |

## 5. Narrower than "fence the workers"

- No Bob or Referee code change and no worker flag are needed for safety. An
  optional early skip for fenced sessions is efficiency only. Pipeline-4's
  liveness patch is not touched.
- Retries, sweeps and downgrades after a **completed** erase: metadata is
  refused by the row guard (statement gate first), and every object write gets
  412. Test: completed erase, then old Bob retries, then zero successful PUTs and
  zero rows.
- Erase admission stays as today. In the window before the bytes are erased, Bob
  may still write a summary. The fence step erases and fences it, and purge
  (after bytes) deletes the rows.

## 6. Tests (deterministic, synthetic, local per lane)

- `src/session-erase/__tests__/selfhost-eraser.test.ts` (fake store):
  - the fence loop (a 412 at step 2, then re-delete)
  - verification accepts only the pinned fence
  - every other leftover fails verification
  - neighbours `abc`/`abcd`, another source and another machine are untouched
- `src/session-erase/__tests__/selfhost-eraser.minio.test.ts` and
  `selfhost-eraser.azurite.test.ts`:
  - a **parked conditional PUT released after the eraser finishes** (simulating
    a writer that exited), for both `If-None-Match` and `If-Match` → 412
  - multi-version and delete-marker purge
  - erase in both alias directions
  - negative control: an **unconditional** late PUT lands after verify (why P1
    exists)
- `src/session-erase/__tests__/worker-tables-gate.postgres.test.ts` (PG 15/16/17
  owned loopback fixture):
  - writer-first and erase-first for `session_summaries` and `session_verdicts`,
    with `pg_blocking_pids`
  - the straddle closed: an INSERT executed before the fence, with its COMMIT held
    while erase begin waits, is then deleted by purge
  - 40001 under RR with a stale snapshot
  - org hold interleavings
  - COMMIT/ROLLBACK acknowledgement loss (backend terminated) resolves before the
    fence
- `operator-flow.minio.test.ts` extended:
  - extractive `BOB_COSTAS_MODEL=off` summary and Referee status traced from
    enqueue to completion for a fresh upload and a revision
  - list, directory and search
  - erase, then a late Bob retry, then 412 and no rows
  - 404 reads
  - the zero-worker path unchanged (existing assertions unmodified)

## 7. Deferred hardening (rev 1–4 material, not in this release)

Durable worker obligations (`writer_kind`, sticky `failed_at`, total settlement
table), claim proofs and modes. They add deterministic completion without 412
loops, but they are not needed for the guarantee above.

---

# Revision 7 delta: owner option 2 (00:38Z Dec 8, relayed by infra-e3; record locator: Skip DM 255855689018294272)

Revision 6 above (statement gates, privilege cutover, lock-first sentinel) stays. Revision 7 changes **what a
receipt may claim**.

## R7.1 Outcome classes

| Class | Who | Byte work | Terminal SQL status | `bytes_erased` / completed |
| --- | --- | --- | --- | --- |
| `verified` | every alias pair in scope eligible (R7.4) **and** every listed version in every dir has `LastModified >= cutover_at` | rev 6 full | `completed` (unchanged meaning) | yes |
| `legacy_unverified` | **default** for anything else: pre-cutover, unknown, reused, old alias, mixed history, missing eligibility row | rev 6 full (all discoverable current and historical versions and markers, sentinels, search, metadata purge) | new `erased_unverified` | `bytes_erased` stays **false**, `completed_at` NULL, `legacyResidual: "unverified"` |
| partial / failure | either | as far as it got | `in_progress` / `failed` (unchanged) | no |

Transitions: `in_progress → completed` only for `verified`. `in_progress → erased_unverified` only after
the full rev 6 pass succeeded. `failed → in_progress` by repeat DELETE (unchanged). `erased_unverified` is
terminal for status: sweeps never change it, expiry never changes it, and **nothing promotes it**. A late
object found by a sweep is purged and counted; status unchanged. New CHECKs: `erased_unverified ⇒ NOT
bytes_erased AND completed_at IS NULL`, and `completed ⇒ verification_class = 'verified'`.

### R7.1a Installs that already have receipts (20261222010000)

`20261208030000` (released in cut 1, so never edited) refused erase begin and retry on a `preexisting` install with
summary or status worker history, but allowed the worker transition only while no receipt existed at all. An install
that had ever erased (for example main with owner erase live and Bob running) could then never erase again, and runs in
progress at the upgrade stayed fenced and were never finished. `20261222010000` changes this forward:

- The transition is selectable whatever receipts exist. In its transaction, under GLOBAL EXCLUSIVE (which every begin
  and retry takes), every `in_progress` or `failed` `zero_worker` receipt becomes `legacy_unverified` (its
  `bytes_erased` claim cleared), then the mode changes. `completed` receipts are left as they are: their result was
  already reported. The install mode records `reclassified_at_transition` and `completed_at_transition`;
  `receipts_at_transition` stays 0, meaning no receipt that could still complete as `zero_worker` survives.
- A `zero_worker` receipt completes only while the install is `preexisting` with no worker history at that moment.
  Otherwise its completion is withheld like a legacy one (`completion_withheld`, status stays `in_progress`).
- The runtime is unchanged. On a `preexisting` install with history, admission still refuses before `next()`, so an
  in-flight run waits, fenced, until the owner selects the transition, and is then drained by the worker-transition
  path to `erased_unverified`. A reclassified `failed` receipt retries as `legacy_unverified`.

The safety property is unchanged: no erase reports `completed` with class `zero_worker` while an unfenced summary
writer could still write. The transition's attestation (every Bob and Referee replica on the qualified image, 0007
applied) is what makes summary writers fenced; reclassification only lowers what a receipt may claim.

### R7.1b Known gap: `service_role` on `session_summaries`

`0007` does not revoke the `GRANT ALL ON sessions.session_summaries TO service_role` from `0002`. `0007` is part of
the released cut-1 schema and is not edited. In Supabase mode the summary writer connects as `service_role` and, after
`0007`, uses only the definer functions and `session_summaries_runtime`, but whether every other Supabase-mode reader
of the base table has moved off it is not proven here, so a revoke is deferred to a separately reviewed 96bulls step.
Until then a `service_role` writer of an old image can still write the base table; the `0007` statement gate and row
guard still apply to it.

## R7.2 Consumers (all must render `erased_unverified` as "deleted, residual unverified", never "verified")

| Consumer | Path | Change |
| --- | --- | --- |
| SQL | `session_erasure_receipts.status` CHECK, `ingest_operator_erase_render`, `_record_step`, purge completion | new status, new column `verification_class`, `legacy_residual` |
| Pipeline receipt parser | `src/session-erase/receipt.ts` `erasureReceipt` | accept the new status and fields, keep invariants |
| Internal API | `src/session-ingest/session-erase.ts` route (GET observes, DELETE repeats) | passes through; repeat DELETE on `erased_unverified` returns it unchanged |
| Control + UI | relay-control `GET /erasure` and dashboard | **cross-repo**: must map the new status. Until it does, an unknown status must render as not completed (to verify in relay-control) |
| Audit | `session_erasure_events` | `erased_unverified`, `sweep_pass`, `sweep_late_object`, `sweep_expired` (counts only) |
| Logs | `operator_session_erase_pass` | outcome `erased_unverified` |

## R7.3 Re-verify sweep (request-bound, durable, restart-safe)

- Schedule rows `session_erasure_sweeps(org, ws, source, session, pass_no, due_at, done_at, late_objects)`
  are created in the same transaction that records `erased_unverified`. Offsets after the first pass: +1h, +6h,
  +24h, +3d, +7d, +14d, +30d, +60d, +90d (9 passes). A late find re-arms from +1h; at most 3 re-arms per
  receipt, then the remaining offsets are kept.
- A pass uses the existing lease (`ingest_operator_runtime_next`-style claim on due rows). It runs lock-first:
  summary locks, then re-list every recorded dir plus fresh discovery (newly visible aliases included), purge
  non-sentinel versions and markers by id, confirm the sentinel is current, then the search re-check. Neighbours
  stay protected by the existing allow-list.
- Cursor: a pass is idempotent and resumes by re-listing. A failed pass is retried with backoff and stays due.
  Load is bounded by one pass per tick and the per-target run caps.
- Expiry: after the last pass, `sweep_expired` is recorded and visible on the receipt (`sweepEndsAt`, `sweepExpired`).
  A late object after expiry is not seen, and the receipt says unverified throughout.

## R7.4 Post-cutover eligibility (verified path; disabled until reviewed)

- The cutover op creates `session_erase_eligibility(org, ws, source, physical_session, eligible, first_seen_at)`
  and stamps `cutover_at`.
- `ingest_operator_runtime_write_begin` (the first writer of any physical pair) inserts the row exactly once.
  The row is `eligible = true` only if at that moment no `session_index` row, alias, erase fence, reservation or
  pipeline job exists for the pair or its aliases. Otherwise it is `false`. It is never updated to true.
- The eraser additionally requires every listed version's `LastModified >= cutover_at` in every dir, and
  otherwise downgrades to `legacy_unverified`.
- Old queued jobs, replays and rollbacks reference pre-cutover dirs, so they fail the LastModified rule. Alias
  reuse is blocked by the permanent physical-prefix reservation. A restore that brings back pre-cutover rows
  without eligibility rows gives `legacy_unverified`.
- Behind a flag that stays off until the reviewer accepts R7.4. With it off, every erase is `legacy_unverified`.

## R7.5 Ownership, paths, estimate

All in this lane (`sessions-erase-worker-fence`), branch `review/selfhost-erase-worker-fence`, base 93f2b2df.
An in-process fork does the eraser files; I commit everything.

- SQL:
  - `src/hoopdb/migrations/0007_summary_erase_cutover.sql` (gates, view, definer functions)
  - new upstream slot for receipts, sweeps and eligibility, with its down
  - `supabase/operations/operator_erase_summary_cutover.sql`
  - `src/hoopdb/{migrate-guards.ts, migrate.ts, migration-sentinels.ts, sessions-function-acl.json}`
- Eraser: `src/session-erase/{selfhost-eraser.ts, selfhost-runtime.ts, runtime.ts, summary-sentinel.ts, receipt.ts}`
  and `src/migration/{neon-s3-erasure,azure-blob-erasure}/eraser.ts`
- Bob: `src/bob-costas/{handler.ts, summary-objects.ts, sweep.ts, sweep-bounded.ts}`, rebased on Pipeline-4's
  liveness pin.
- Tests: section 6 above, plus mixed-history, alias replay, late arrival, sweep expiry, retry, the state
  matrix and API mapping.
- Estimate: reviewable local diff for rev 6 plus R7.1–R7.3 around Dec 9 06:00Z. R7.4 after that, about
  Dec 9 12:00Z. The 22:00Z Dec 8 CI hold will be released unless a reviewed pin exists.
