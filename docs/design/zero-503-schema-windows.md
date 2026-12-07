# Zero-503 schema windows: bounded generation overlap

Status: code and tests only. Nothing is applied, deployed, opened or rebound by this change.
Applying migration `20261105044030`, opening a window on a real database, and any Worker deploy each still
need Khaliq's explicit OK in his own words.

## 1. The failure mode

Every schema window so far (three, including G4 on 2026-11-08, which measured 23/23 uploads failing with
`503`, SQLSTATE `55000` at claim) refused **every** upload from the first readiness-marker write until the
generation rebind. That was not a deploy-ordering mistake. Four exact-equality checks cause it, and no
Worker ordering avoids them.

Line numbers are on `origin/main` before this change.

### 1.1 Where the generation comes from

- `src/hoopdb/migrate.ts:335-363` `generation()`: sha256 over every migration file and every phase-2
  verifier. Any new migration produces a new generation.
- `src/hoopdb/migrate.ts:381-382` `MARKER_PENDING_SQL`, written at `:521` under the migrator advisory lock
  before the first step: the singleton row `sessions.__96bulls_role_validation('session_directory_search_worker')`
  becomes `(G_next, 'pending')`. That row is the only record of the old PASS, and this write overwrites it.
- `src/hoopdb/migrate.ts:596-597`: the row becomes `'pass'` only in the last phase-2 verifier transaction.

### 1.2 Worker side

- `src/session-ingest/worker.ts:182`: buffered mode requires `INGEST_EXPECT_GENERATION` (one hex64 value).
- `src/session-ingest/worker.ts:251` → `src/session-ingest/ledger-sql.ts:190-192`: every buffered RPC payload
  carries `generation: INGEST_EXPECT_GENERATION`. That covers claim (`:248`), stage, commit, ordered
  control, selection and reset.
- `stacks/cloudflare/session-ingest.ts:210-218,273`: the stack binds exactly that one value.

### 1.3 Database side: the fence

| # | Check | Where | Equality |
|---|---|---|---|
| F1 | `sessions.ingest_require_generation(p_expected)` | `supabase/migrations/20261104050000_buffered_upload_receipts.sql:58-66` | caller generation = marker generation, and marker `status='pass'` |
| F2 | `sessions.ingest_lazy_guard(p_org)` | `supabase/migrations/20261104055000_lazy_current_custody.sql:423-439` | `ingest_lazy_policy.generation` = PASS generation, and the org's `ingest_buffer_admission.schema_generation` = PASS generation |
| F3 | `sessions.ingest_lazy_begin` | `supabase/migrations/20261105041000_ingest_privacy_authority.sql:826-840` (`:837`), admission insert/check `:893-898` | caller generation = policy generation, and new admissions are written at the caller generation |
| F4 | `sessions.ingest_lazy_attempt` | `supabase/migrations/20261104055000_lazy_current_custody.sql:587` | the attempt's `schema_generation` (the caller's at claim) = policy generation |

F1 runs first in every buffered RPC: claim
(`supabase/migrations/20261105043850_ingest_acquisition_owner.sql:1150-1151`), stage (`:1180`), commit
(`:1278`), the lazy begin, Babysitter evidence (`20261105042000:275,…`) and buffered GC (`043850:1443,1592`).
F2 runs from `ingest_require_buffer_admission` (`055000:514-519`) right after F1 in claim (`043850:1152`).
The rebind (`src/hoopdb/ingest-generation-rebind.ts:29,33,40-47`) is the only thing that moves the policy and
the admissions, and it requires PASS for the target.

### 1.4 What that does to a window

| Interval | Worker at G (old) | Worker at H (new) |
|---|---|---|
| marker `(H, pending)`: the whole apply | F1 refuses (not PASS) | F1 refuses (not PASS) |
| marker `(H, pass)`, policy still G | F1 refuses (G ≠ H) | F1 passes; F3 refuses (policy G ≠ H) |
| after the rebind (policy H) | F1 refuses | admitted |

There is no Worker generation that is admitted between the pending write and the rebind. The outage lasts
from `migrate.ts:521` until the rebind commits. Today that span covers the full apply, the phase-2 verifiers,
the Worker PUT and any other runtime replacement. All of it is a 55000 at claim.

### 1.5 Why "Worker PUT first, backward-compatible migrations" is not enough

That ordering is part of the answer, but it cannot reach zero by itself. Evidence:

- Interval 1 refuses every caller generation. F1 accepts only `status='pass'`, and the migrator writes
  `pending` before any step. No Worker value, and no amount of migration compatibility, passes F1 while the
  apply runs.
- Interval 2 refuses both generations. G fails F1, and H fails F3/F4 because the policy stays at G until the
  rebind.

Deploying an `{H, G}` Worker first and running the rebind immediately after PASS shrinks the outage to
"apply plus rebind", but the apply interval stays. The database fence has to admit the previous generation
for a bounded, owner-recorded period. That is the change below. It is designed to be used *with* the
Worker-first ordering.

## 2. The overlap protocol

### 2.1 Database: one owner-opened, time-bounded window (migration `20261105044030`)

**SLOT 044030.** The migration was first drafted as `053020`, then assigned `043885`; it was re-slotted to
`044030` after `043890`, `043900`, `043910`, `044000`, `044010` and `044020` landed on main, because a self-host or kind
database that already applied those would refuse a pending file sorted below its newest applied slot (the
sequence preflight). `044020` is the claim-bootstrap org_id index catch-up. Each renumber changed only the slot header
comment, the file names and the derived rollback's sha256. `migrate.ts` applies pending files in sorted order,
so `044030` applies after every landed slot. The rollback chain follows the sorted order: `044030` rolls back
first, and `044020`, `044010`, `044000`, `043910`, `043900` and `043880` refuse while it is applied; then the landed
chain unwinds as before (`044020`, `044010`, `044000`, `043910`, `043900`, `043890`, `043880`, ...). None of `043890`
through `044020` touches the two functions `044030` replaces or the lazy policy table it puts a trigger on:
`043910`/`044010` define and replace only `ingest_selfhost_set_session_uploads`, which calls the unchanged
`ingest_set_session_uploads` and `ingest_lock_fences` and sends no generation (the self-host server runs in
canonical acceptance), so it reaches neither fence helper's new branch; `044000` adds only the read API token
table and functions; `044020` adds only eight org_id btree indexes on existing ingest tables.

The migration creates `sessions.ingest_generation_overlap_windows`, an append-only record with these rules:
- Columns: `from_generation`, `to_generation`, `admit_during_apply`, `approval_sha256`, `opened_by`,
  `opened_at`, `expires_at`, `closed_at`, `closed_reason`.
- Expiry is capped at 4 hours by a CHECK constraint.
- A unique partial index allows at most one open window.
- A trigger blocks every UPDATE except the single close, and blocks DELETE.
- RLS is on and every grant is revoked.

It also creates `sessions.ingest_generation_overlap_retired`, the DB-side no-downgrade record:
- A trigger on `sessions.ingest_lazy_policy` (`ingest_generation_overlap_policy_retire`) records every
  generation the custody policy leaves. That covers an UPDATE to a new generation (the rebind, or any other
  owner write through `ingest_lazy_policy_set`) and a DELETE.
- The same trigger refuses setting the policy to a recorded generation (55000 `generation already retired`).
- The record is append-only (its own trigger blocks UPDATE and DELETE), with RLS on and every grant revoked.
- Since the caller generation must equal the policy generation (F3/F4), a retired generation can never be
  admitted again. This holds whatever the readiness marker says, and whether a window was ever opened,
  closed or left to expire.

It adds six owner-only functions. None of them is granted to a runtime role, and the generator-checked
ACL manifest shows `<owner>:EXECUTE` only.

- `ingest_generation_overlap_open(p)`:
  - Requires `current_user` to be the function owner (42501 otherwise, even when EXECUTE has been granted).
  - Takes the migrator advisory lock `(961996,1)`.
  - Requires exactly `{from, to, ttlSeconds, admitDuringApply, approvalSha256}`: explicit hex64 values,
    `from ≠ to`, TTL from 60 s to 14400 s, and a boolean.
  - Requires the marker to be PASS for `from`, and exactly one lazy custody policy at `from`. A missing
    policy is a refusal.
  - Refuses either end if it is a retired generation, and refuses a `to` that was ever a window's `from`.
  - Sweeps expired windows (closes them as `expired`) and refuses while another window is open.
- `ingest_generation_overlap_close(p)`:
  - Owner only. Reason is `owner` or `rebind`. A rebind close requires PASS and the policy to be at `to`.
  - Takes the open row `FOR UPDATE`, so it waits for every in-flight transaction the window admitted.
- `ingest_generation_overlap_admits(g, marker_gen, marker_status)`, the one predicate. It returns true only
  if all of these hold:
  - a window is open and unexpired;
  - the window's `from` = g, and the window's `to` = the marker's current generation;
  - the marker is `pass`, or it is `pending` and the owner chose `admitDuringApply`;
  - the caller is a runtime ingest role (`bulls96_session_ingest`, `bulls96_babysitter_retention`);
  - while the marker is `pending`, the call is a buffered upload: the outermost `sessions` function on the
    server's call stack (`PG_CONTEXT`) is one of `ingest_claim_buffered_batch`, `ingest_prepare_buffer_stage`,
    `ingest_commit_buffered_batch`, `ingest_set_session_uploads` or `ingest_reset_uploaded_sessions`, and no
    publication, history, project-event or Babysitter-retention function is on the stack. Canonical
    publication and every other caller of the shared fence stay strict until PASS, so nothing but buffered
    uploads persists during an unverified apply. A runtime role cannot create a function in `sessions`, so it
    cannot fake a frame; an unrecognized stack is refused.

  It takes the window row `FOR SHARE`. Owner and operator paths (seat initialize, policy set) never use the
  window.
- `ingest_generation_overlap_immutable()`: the append-only trigger.

It replaces two owner-only helpers. Signatures, owner and ACL are unchanged, and the generated rollback
restores the exact prior bodies.

- F1 `ingest_require_generation`: exact PASS equality as before, **or** `admits(caller, marker)`.
- F2 `ingest_lazy_guard`: policy = PASS as before, **or** `admits(policy generation, marker)`. The org
  admission must equal the policy generation, which matches the old predicate when no window is open.

Locking:
- The exact-PASS path locks exactly as before: the marker row `FOR SHARE`, so a later pending write waits
  for in-flight PASS callers.
- A window-admitted transaction locks the **window** row `FOR SHARE` instead, and reads the marker without a
  lock. The migrator's own marker writes (the pending upsert and the phase-2 PASS update inside the
  hardening transaction) therefore never wait on, or deadlock with, live uploads. The real-PG test proves
  this with `lock_timeout=1s`, and a mutation that re-adds the marker lock fails it with `55P03`.

F3, F4, the claim's sticky `schema_generation`, privacy seals, the custody clock, epochs and the
contiguity/ledger checks are **unchanged**. While a window is open, uploads therefore keep running entirely
at G: the policy, admissions and attempts all stay G-consistent until the rebind moves them together.

Properties:
- **No wildcard.** The window names two explicit generations. The predicate compares for equality only.
- **Bounded.** Only the window's single `from` is ever added. The unverified pending `to` is never admitted.
  A window cannot bridge to any generation other than the marker's.
- **No downgrade.** A generation the policy left can never come back, through a window or a rebind. This
  is enforced at the policy write itself, not only when a window opens.
- **Owner-only.** Opening, closing and reading are owner-only.
- **Auto-expiry.** The CHECK, the trigger and the read-time `expires_at > clock_timestamp()` together mean
  the window cannot be extended.
- **No window, no change.** With no open window the fence is byte-for-byte as strict as before.

### 2.2 Rebind closes the window atomically

`src/hoopdb/ingest-generation-rebind.ts` changes as follows:
- When the overlap table exists, it locks the open window `FOR UPDATE` *before* the policy, which matches
  the ingest lock order (window → policy) and so cannot deadlock with an admitted upload. The real-PG test
  proves this.
- It refuses a live window that is not exactly `(from → to)`. An expired one admits nothing and is left for
  the next open's sweep.
- It refuses a target generation that is already retired (`target_generation_retired`), under the same
  advisory lock. The policy trigger enforces the same rule again inside the transaction.
- It moves the policy and admissions as before.
- It closes the window (`rebind`) in the same transaction and reports `overlapClosed`.
- Before `044030` exists, it behaves exactly as before.

### 2.3 Worker: an explicit set of at most two generations

- `INGEST_ACCEPT_GENERATIONS` (`src/session-ingest/worker.ts`, `acceptedGenerations`):
  - Unset means `INGEST_EXPECT_GENERATION` only, which is today's behaviour.
  - Otherwise it is 1 or 2 comma-separated, distinct, lowercase hex64 values that must include
    `INGEST_EXPECT_GENERATION`.
  - Buffered mode only.
  - Anything else throws: `*`, a third value, whitespace, uppercase, or a list without the expected value.
- Stack input `sessionIngest.overlapGeneration` (`stacks/cloudflare/session-ingest.ts`): one other explicit
  hex64 value, different from `expectedGeneration`, buffered only. It renders
  `INGEST_ACCEPT_GENERATIONS=expected,overlap`.
- `sqlLedger` (`src/session-ingest/ledger-sql.ts`):
  - A call that starts an operation (claim, ordered control, selection, reset) is sent with one accepted
    generation. Only when the database refuses it with `55000` is the same call retried once with the other
    generation.
  - Each call is one statement, so a refused call wrote nothing.
  - Stage, commit and Babysitter evidence reuse the generation their claim was admitted with (the database
    binds the attempt to it).
  - An isolate-wide hint records which generation was last admitted, so the steady state is one call. The
    hint orders the attempts; it never authorizes one.
  - The Worker can only *offer* its two values. The database decides.

## 3. Rollout order

### 3.1 Shipping this change: the one accepted outage

`044030` is additive and accepts every old caller. It creates new objects, and the two replaced helpers
reduce to the old predicate while no window exists. But applying it is itself a schema window: `generation()`
moves, and the window machinery does not exist until the migration commits.

`migrate.ts` has no target-slot option. The first real migrate run after this lands therefore applies
**every** pending slot in one window: everything not yet applied through `044030`, including `044030`. That single window is the
**one accepted outage** before overlap windows exist. Every window after it is overlap-protected.

To keep that one window as short as possible:
1. Merge (code only).
2. Worker deploy of this code with `expectedGeneration = G_cur` and `overlapGeneration = G5`, where G5 is
   the final composed generation of the source being applied (all pending slots through `044030`). Against
   the unchanged database G_cur is admitted first. G5 is offered only after a 55000.
3. Run the one owner-apply of all pending slots with the normal approval. No overlap window can be opened
   yet, because the table does not exist until `044030` commits inside this same run. Uploads are refused
   from the pending write until step 4, as today. The Worker PUT is no longer inside this interval.
4. Run the rebind `G_cur → G5` immediately after PASS. The step-2 Worker switches to G5 on its next request
   with one internal retry. No Worker PUT is needed to recover. From this rebind on, the policy trigger
   records `G_cur` as retired.
5. At leisure, Worker deploy with `expectedGeneration = G5` and no overlap.

### 3.2 Every later window (G → H): zero 503 from the fence

1. **Worker first.** Deploy with `expectedGeneration = G` and `overlapGeneration = H`. There is no behaviour
   change while the database is at G.
2. **Open.** Immediately before the apply, run
   `bun scripts/ingest-generation-overlap.ts open --from G --to H --ttl-seconds <apply+runtime+margin> --approval-sha <approval.json sha256>`.
   `admitDuringApply` is **off by default**. Add `--admit-during-apply` only after a full-union rehearsal
   under concurrent synthetic uploads (§4). The approved owner-apply can instead open it under its own lock
   through `generationOverlapIntegration` (`src/hoopdb/ingest-generation-overlap.ts`). That fixed entry is a
   separate reviewed change, and the stock CLI is not modified here.
3. **Apply.** Use the normal owner-apply. Marker `(H, pending)` → `(H, pass)`. With the stock CI path
   (`admitDuringApply` off, pinned by `src/hoopdb/ingest-generation-overlap-operator.ts`) uploads at G are
   refused from the pending write until the marker is PASS at H: a 503 with `Retry-After`, as long as the
   apply. The window closes the PASS → rebind → Worker-deploy gap, not the apply interval. Uploads continue
   at G throughout the apply only with `--admit-during-apply`, which is a separately reviewed follow-up
   (§4 full-union rehearsal first).
4. **Other runtime replacements.** GC and publisher, as today. The GC at G is also admitted during the
   window (same role). The publisher and history stay on exact PASS and pause, as today.
5. **Rebind.** `ingest-generation-rebind.ts --from G --to H --execute` moves the policy and admissions and
   closes the window in one transaction. The `{G,H}` Worker's next G call gets 55000, retries at H, and is
   admitted.
6. **Worker cleanup.** Deploy with `expectedGeneration = H` and no overlap.

**Production CI path.** For the production private-ingest Worker, steps 1 and 6 use the reviewed
`PRIVATE_INGEST_OVERLAP` pair in `src/session-ingest/private-ingest-release.ts`, the tracked
`overlapGeneration` and the private-ingest deploy workflow. Step 2, plus a read-only readback and an owner
close, use `.github/workflows/ingest-generation-overlap.yml`, which calls
`src/hoopdb/ingest-generation-overlap-operator.ts`. The same workflow offers step 5 as `rebind-dry-run` then
`rebind` (see "Post-apply recovery" below). The pair is never a dispatch input, and
`admitDuringApply` is always off on that path.

Release contract on that path (`src/session-ingest/private-ingest-release.ts`, `scripts/private-ingest-ci.ts`):
- The deploy confirmation is `DEPLOY 96bulls-session-ingest <sha> PLAN <plan_run>[ SHADOW <sha256>][ OVERLAP <H>]`.
  `SHADOW` binds only to the single-generation `step-0-shadow -> step-1-custody` edge and `OVERLAP` only to a
  tracked `overlapGeneration`, so the two never co-occur.
- Every base phase has exactly one twin named `<phase>-overlap` that keeps the base profile and adds
  `INGEST_ACCEPT_GENERATIONS=G,H`.
- The gate allows only G -> G+H (step 1), G+H -> H (step 6) and the rollback G+H -> G. H -> G+H, G -> H and
  H -> G always refuse. While the live Worker is at G+H the rollout phase is frozen: changing it refuses with
  `private_ingest_live_transition`. `step-0-shadow-overlap` is entered only from `step-0-shadow` and leaves
  only to `step-0-shadow` at H or G, so no overlap path skips `step-0-shadow`.
- A live accept set the tracked profile does not declare refuses with `private_ingest_live_undeclared_overlap`;
  a live state that matches no permitted phase refuses with `private_ingest_live_phase`.
- Roll back G+H -> G only while the marker is still at G. Once the apply has moved it to H, finish the rebind
  and go forward to H.

If the window expires before step 5, the fence fails closed: today's outage, never a widening. Choose a TTL
that covers steps 3–5. The maximum is 4 h.

**Release gate.** The guarded schema release (`scripts/schema-release-database.ts`) enforces this order: with a
lazy policy present, a plan or apply that would move readiness off the policy generation G refuses
`release_ingest_overlap_required` unless the window G -> targetGeneration is open with at least 15 minutes
left and the release sha's `PRIVATE_INGEST_OVERLAP` is exactly `{from: G, to: H}`; the apply rechecks it under
the migrator lock before its first write (`src/hoopdb/schema-release-overlap.ts`,
runbooks/guarded-session-schema-release.md "Buffered ingest: required order").

#### Post-apply recovery (marker already at H, no window)

When an owner-apply has moved readiness to `(H, pass)` before the Worker offered H and before a window was
opened, the policy and admission rows are still at G and every buffered upload fails closed (G and H both
refuse 55000). `open` refuses too (readiness is no longer PASS at G), and G -> H directly is not a permitted
Worker move. The 2026-11-13 incident (G `7db65adb..`, H `52a3f2f0..`, guarded apply run 43471961540)
recovers with this exact sequence, entirely through CI:

1. **Source + Worker G+H.** Set `PRIVATE_INGEST_OVERLAP = {from: G, to: H}`, keep
   `expectedGeneration = G`, add `overlapGeneration: H` to the tracked profile, and deploy G+H at the
   unchanged **live** rollout phase (`baseline-drain` -> `baseline-drain-overlap`, confirmation
   `... OVERLAP <H>`). Do not add `custodySource`: generation recovery cannot also perform the separately
   gated Neon -> frozen-Supabase custody transition.
   Uploads stay refused: the database is not at G or H yet.
2. **CI rebind G -> H.** Dispatch `.github/workflows/ingest-generation-overlap.yml` twice at the same main SHA:
   - `rebind-dry-run`, confirmation `REBIND-DRY-RUN <G> <H> SHA <sha>`: runs `rebindIngestGeneration` with
     `dryRun` and rolls back; the receipt carries counts and flags only.
   - `rebind`, `dry_run_id` = that run's id, confirmation `REBIND <G> <H> SHA <sha> DRY <dry_run_id>`: the gate
     requires the bound run to be a successful, first-attempt `rebind-dry-run` of this workflow at the same SHA
     by the pinned dispatcher, under 24 h old, with exactly one unexpired receipt artifact. It then moves the
     policy and every admission row to H in one owner transaction (`overlapClosed: false`, there is no window).
   Both modes take the pair only from the reviewed contract, refuse a dormant pair, and are offered only while
   the contract is still bound to G. The `{G,H}` Worker's next G call gets 55000, retries at H, and is
   admitted: uploads resume at that instant.
3. **Worker H (later commit).** `expectedGeneration = H`, remove `overlapGeneration`, keep the pair; deploy
   G+H -> H.
4. **Dormant again (later commit).** Set the pair back to `null` once the live Worker reads back exactly `{H}`.

The buffered GC and the publisher read their own expected generation and move to H separately, as in step 4
of the normal sequence.

### 3.3 Admission renewal (dormant, CI-only)

Buffered ingest is admitted only until `sessions.ingest_lazy_policy.valid_until` and the matching
`sessions.ingest_buffer_admission.valid_until` rows expire; after that the guard refuses every upload.
`.github/workflows/ingest-admission-renewal.yml` (operator `src/hoopdb/ingest-admission-renewal-operator.ts`)
moves the policy and every admission row together, with no migration. It is **dormant**: while
`ADMISSION_RENEWAL_ENABLED` is `false` in `src/hoopdb/admission-renewal-contract.ts`, `plan` and `renew` refuse
and only `readback` runs. Enabling it is a separate reviewed PR, and every real run is a dispatch that Khaliq
approves on the existing `session-schema-production` environment. Push and pull-request runs execute only the
synthetic PGlite proof.

- **readback** reports counts, canonical timestamps, digests and verdicts. It writes nothing.
- **plan** writes nothing. Its 1-day artifact fixes `renewTo` = capture time + exactly 30 days (canonical
  `YYYY-MM-DDTHH:MM:SS.mmmZ`) and binds the generation, the ledger proof (`ledgerTail`, `stepCount`,
  `ledgerPrefixDigest`), old expiry, row count, the C-ordered org roster digest and a descriptor digest over every
  immutable policy field, `updated_at` and the ledger proof.
- **Generation.** The generation is the live readiness marker's, discovered by plan with status `pass`. It is never
  an input and never recomputed from the checkout: `generation()` also hashes verifier files, which may change on
  `main` without a schema change. The policy and every admission row must be at that generation.
- **Ledger proof.** Separately, the live `sessions.__96bulls_migrations` ledger must be gap-free and
  checksum-equal to a contiguous prefix of the dispatched SHA's schema steps, using the migrator's preflight rules
  and codes (`ledger_unknown_step`, `ledger_gap`, `migration_changed`). A ledger longer than the dispatched tree
  refuses as `ledger_unknown_step`. `ledgerPrefixDigest` is sha256 over the ordered `[name, sha256]` pairs of
  that prefix, taken from the dispatched tree. The SHA binds only the audited operator and workflow and the
  current source prefix; it is not the historical preimage of the marker generation.
- **renew** needs a same-SHA plan run under 24 h old and this typed confirmation, byte for byte:
  `RENEW-ADMISSION <project> <sha> GENERATION <livePassGeneration> TAIL <ledgerTail> FROM <oldValidUntil> TO <renewTo> ROWS <admissionCount> ORGS <orgsSha256> DESCRIPTOR <descriptorSha256> PLAN <planRun>`.
- **Expired recovery.** Renewal is meant to run before expiry, but production admission lapsed on
  2026-12-05T05:49:28Z with renewal still dormant, which refused every buffered upload. A plan may therefore be
  captured on an already-expired, uniform roster. Such a plan (`oldValidUntil <= capturedAt`) is a recovery
  plan, and its renew needs the same phrase with the prefix `RECOVER-ADMISSION` instead of `RENEW-ADMISSION`.
  Every other gate is unchanged: the pinned dispatcher, exact main, PASS marker, generation, ledger proof,
  roster digest, descriptor, canonical uniform expiry, the 24 h plan age and the one owner transaction. A plan
  captured before expiry stays a `RENEW-ADMISSION` plan, and its renew still refuses `admission_renewal_expired`
  once the roster lapses, so a stale pre-expiry plan can never act on a lapsed roster. Readback keeps reporting
  `admission_renewal_expired` while lapsed.
  In one owner transaction (`lock_timeout` 5 s) it takes `pg_advisory_xact_lock(961996, 1)`, re-proves the
  ledger (a different tail, count or digest refuses as `admission_renewal_ledger_drift`), then locks in the
  ingest admission path's order: the readiness marker `FOR SHARE`, the policy `FOR UPDATE`, then
  `LOCK TABLE sessions.ingest_buffer_admission IN SHARE ROW EXCLUSIVE MODE` (blocks concurrent org inserts,
  allows reads), then the rows `FOR UPDATE`. Ingest locks marker, policy, then the admission table and row, and
  takes no advisory lock, so the two cannot wait on each other in opposite orders. A marker generation other
  than the plan's refuses as `admission_renewal_generation_stale`. It recomputes every planned value and
  refuses on any drift, then calls `ingest_lazy_policy_set` with the unchanged identity, compare-and-sets every
  admission row from the exact old expiry, asserts the row count, re-reads both tables and runs
  `ingest_lazy_guard` for every org before `COMMIT`. An insert that commits first is caught by the roster
  re-check; one that waits commits after renew and copies the renewed expiry. A 30-day sanitized receipt
  carries no org ids.

Any refusal or postcondition failure rolls the transaction back; that rollback is the only inverse. Emergency
fail-closed expiry is a separate typed operation outside this workflow.

#### 3.3.1 Autopilot (keeps admission from lapsing)

Admission lapsed on 2026-12-05 because the cutover set a fixed 30-day `valid_until` and no one ran this
workflow. `scripts/admission-renewal-autopilot.ts` runs it unattended from a timer on an always-on host
(`scripts/systemd/`, every 6 hours) under a gh login of a pinned dispatcher. Each tick dispatches `readback` on
the live main head. With more than 14 days left it does nothing. Inside 14 days it dispatches `plan`, checks the
plan against that read-back (same SHA, run, rows, roster digest and old expiry, capture under 2 hours old, renewTo
= capturedAt + 30 days, not a recovery plan), dispatches `renew` with the exact `RENEW-ADMISSION` phrase and
reads back again. A drifted, mixed or expired roster, a failed run, a rejected plan or a read-back that does not
show the renewal alerts on Agent Relay and stops: an expired roster takes the reviewed `RECOVER-ADMISSION` path.
Under 7 days left every tick alerts. No successful read-back for 2 days alerts. Every gate of the workflow still
applies to each dispatch; the autopilot removes only the human typing the phrase. It cannot detect its own
timer dying; an external watcher (an SNS-backed alarm) is a follow-up.

### 3.4 Org admission repair (dormant, CI-only)

`ingest_lazy_begin` (041000) admits an org on its first claim only when no other `sessions.ingest_%`/`upload_%`
table with an `org_id` column has rows for it. Otherwise it refuses 55000 (`org_prior_authority_unbound`) on every
claim. An org whose only prior rows are in `sessions.ingest_seed_source_epochs` (040000's per-session change
counter, written by a trigger on `sessions.session_index`) can never self-admit.
`.github/workflows/ingest-org-admission-repair.yml` (operator `src/hoopdb/ingest-org-admission-repair-operator.ts`)
admits an explicit org list (a dispatch input only, 1 to 50 ids, deduplicated and C-sorted). It writes one admission
row per org, copying the live policy's privacy baseline, retention contract, generation, expiry and control epoch,
in one owner transaction. It is dormant like renewal (`ORG_ADMISSION_REPAIR_ENABLED` in
`src/hoopdb/org-admission-repair-contract.ts`). The gate, environment and dispatcher are the same, and so are the
ledger proof, the canonical timestamps, the 24 h plan artifact and the byte-equal confirmation.

- **Scan identity.** The operator selects tables with 041000's loop query verbatim. Every mode proves the live
  `ingest_lazy_begin` body still contains that loop; plan and admit refuse otherwise
  (`org_admission_repair_scan_drift`).
- **plan** refuses an org that is already admitted, one with rows in any scanned table other than
  `ingest_seed_source_epochs` (`org_admission_repair_unbound_authority <table> org#<i>`), and one with no scanned
  rows at all (`org_admission_repair_nothing_to_repair`, which catches typos). It also refuses unless the marker is
  PASS, the policy is at its generation and the policy is unexpired. The plan binds the roster digest, the per-org
  scan digests, the scanned-table digest and a descriptor over every policy field, including `updated_at`.
- **admit** needs `ADMIT-ORGS <project> <sha> GENERATION <g> VALID_UNTIL <v> ORGS <d> COUNT <n> PLAN <run>`. It locks
  in renewal's order: the advisory lock, the marker `FOR SHARE`, the policy `FOR SHARE`, then the admission table
  `SHARE ROW EXCLUSIVE`. It re-checks every plan value under those locks, with one code per change. It then runs a
  plain `INSERT` per org (a conflict rolls back), re-reads the postconditions and runs `ingest_lazy_guard` per org
  before `COMMIT`. Receipts carry org indexes, never ids.

- **Receipts** report, per org index, admission and the tables with rows (presence only). They never carry
  per-org row counts, which would publish session volumes in a public run's artifact.

The class fix is a separate forward migration that drops `ingest_seed_source_epochs` from the scan. Once it lands,
this operator refuses as `org_admission_repair_scan_drift`, and the workflow's proof job, which asserts 041000's loop
verbatim, goes red. That migration must therefore retire this operator (workflow, operator and proof) in the same
change.

## 4. Limits and residual risks

- **Compatibility is a precondition, not a guarantee.** While the window is open, a G Worker runs against
  each intermediate prefix of H's migrations (with `admitDuringApply`) and against H's final schema. Every
  such schema must keep G's RPC contract: function signatures, `ingest_exact_keys` shapes and result shapes.
  The owned-fixture rehearsal (`scripts/pg-proof/window*-rehearsal.ts` pattern) must prove old-Worker
  uploads across the full union before the window is approved. If a migration breaks the contract, use an
  expand/contract pair across two windows. The default (`admitDuringApply` off) limits exposure to the
  phase-2-verified final schema, at the cost of a refusal interval as long as the apply.
- **Requests that straddle the rebind instant.** A batch claimed at G before the rebind commits and staged
  or committed after it gets one 55000/40001. The attempt is bound to G, and F4 now sees policy H. The
  client retry is a fresh claim at H. Exposure is bounded by the claim-to-commit time of in-flight requests
  (seconds), not by the window. Previously the exposure was the whole window.
- **Lock waits are not fence refusals.** DDL in the apply, and the phase-2 hardening (which takes
  AccessExclusive locks on live tables), can still delay uploads past Worker or Hyperdrive timeouts. Those
  are lock/timeout errors (`55P03`/`57014`), not 55000. With `admitDuringApply=true` the apply runs
  **against live upload traffic**, which today's outage accidentally avoided:
  - each migration's `lock_timeout='5s'` can trip on a busy table;
  - the hardening transaction can lose a deadlock to an upload's table locks. The migrator retries `40P01`
    3 times (`migrate.ts` `ROLE_CHECK_DEADLOCK_ATTEMPTS`), then fails, which leaves the marker pending and
    the window admitting G until it expires.

  `admitDuringApply` is therefore **off by default** in the CLI and the owner-apply integration. Turning it
  on requires a full rehearsal of the exact migration union under synthetic concurrent uploads. With it off,
  refusals last only from the pending write to PASS.
  The Worker PUT, the GC replacement and the rebind wait are no longer inside the refusal interval.
- **Scope.** Only the two runtime ingest roles are bridged. The canonical publisher and history paths keep
  exact PASS. The non-lazy (pre-policy) admission path keeps exact PASS. Production uses the lazy policy,
  and the rebind already requires it.

## 5. Tests

- `src/session-ingest/__tests__/generation-overlap.pglite.test.ts` (PGlite, every migration, the real
  ledger and `deliverBatch`):
  - Status quo without a window: every upload is refused from the pending write until the rebind. This
    reproduces the outage.
  - A G Worker keeps admitting through `(H, pending)` and `(H, pass)`, and `{H,G}` admits throughout.
  - A single-H Worker is refused before the rebind.
  - A dry-run rebind rolls the close back. The real rebind closes the window (`rebind`).
  - After the rebind, G is refused and H and `{H,G}` admit. Attempts are recorded at the generation each
    claim was admitted with.
  - `admitDuringApply=false`: G is refused during pending and admitted after PASS.
  - `admitDuringApply=true`: during pending, a G upload is admitted but a G publication call is refused 55000,
    directly or from a DO-block wrapper. After PASS it is admitted.
  - The window bridges only `from → marker`. A third generation is never admitted.
  - Owner close and expiry both refuse G again. `open` sweeps an expired window.
  - Owner-only: the ingest role cannot execute, read or insert, and a granted non-owner still gets 42501.
    The owner calling the fence at G during a window is refused.
  - No wildcard or malformed input (22023 for `*`, `%`, from = to, bad TTL or boolean, extra keys).
    Readiness must be PASS for `from`. One open window at a time. Append-only (no extension, no retarget,
    no delete). The 4 h CHECK holds. A mismatched window refuses the rebind. No downgrade (H → G refused).
    A forward window H → I is allowed.
  - Reverse-rebind probe (review P1), with an expired G → H window:
    - rebind G → H, then the marker goes back to G;
    - rebind H → G is refused (`target_generation_retired`);
    - a direct `ingest_lazy_policy_set` and a raw policy UPDATE to G are refused;
    - a G Worker stays refused;
    - a window naming G is refused;
    - the retired record is append-only.
  - Missing-policy negative (review P2): `open` with no lazy policy is refused and records nothing.
  - Post-apply recovery (marker PASS at H, policy at G, no window): G, H and `{G,H}` are refused;
    `rebind-dry-run` through the CI operator changes nothing; `rebind` moves the policy and admission rows
    with `overlapClosed: false`; then `{G,H}` admits at H, G is refused and H admits.
  - Worker configuration parsing and the `sqlLedger` set validation.
- `src/session-ingest/__tests__/generation-overlap.postgres.test.ts` (real PostgreSQL 17, opt-in via
  `SESSION_INGEST_TEST_PG_URL`):
  - the same end-to-end protocol;
  - an in-flight admitted claim held open across a concurrent rebind: the rebind waits (no deadlock, no
    cut-off), commits after it, closes the window, and G is then refused while H admits;
  - an upload admitted during the apply held open while the phase-2 PASS write runs under
    `lock_timeout=1s`: the write does not wait.
  - An expired window for another pair does not block a rebind. This one is in the PGlite suite.
- `src/hoopdb/__tests__/sessions-function-boundary.test.ts`: the lane adds six owner-only functions, every
  role verifier is byte-identical with and without the lane, and the generated rollback contains the exact
  050000/055000 bodies.
- `src/hoopdb/__tests__/migration-profile.test.ts`: the down/reapply chain. 044030 rolls back first: 044020, 044010, 044000,
  043910, 043900 and 043880 refuse under it, 044030's down restores the strict fences and drops its objects, and the next migrate reinstalls it.
