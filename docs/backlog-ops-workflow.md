# Backlog ops workflow (0005 backfill, export and drain)

`.github/workflows/backlog-ops.yml` is the only way the 0005 backlog tools run against production. Production
operations do not run from a laptop or a host. The tools are:

- the fence backfill, `scripts/upload-fence-backfill.ts`;
- the accepted-stage export, `scripts/accepted-stage-export.ts`;
- the S3 drain, `scripts/buffered-drain.ts`;
- the per-org fence-authority marker without the W2 hold, `scripts/fence-authority-marker.ts` (the
  [marker modes](#the-marker-without-the-hold-marker-dry-marker-execute));
- the admission-quiet proof, `scripts/admission-quiet.ts` (the
  [admission-quiet mode](#admission-quiet-admission-quiet-dry)).

See [decision 0005](decisions/0005-s3-native-upload-ledger.md), "The buffered backlog". The contract is in
`src/session-ingest/backlog-ops.ts`, the gate in `scripts/backlog-ops-github.ts`, and the credential step in
`scripts/backlog-ops.ts`.

## Modes and order

| Mode | Writes | Binds (typed `confirmation`) |
| --- | --- | --- |
| `backfill-dry` | nothing | none |
| `backfill-execute` | fences, owner stubs, revision shards | `DRY <backfill-dry run>` |
| `backfill-refresh-dry` | nothing (fences and ownership sections only) | none |
| `backfill-refresh-execute` | fences, owner stubs (no revisions section) | `DRY <backfill-refresh-dry run>` |
| `backfill-catchup-dry` | nothing (all three sections, revisions since t) | `full_backfill_run` (no confirmation) |
| `backfill-catchup-execute` | fences, owner stubs, the revision shards of rows updated since t | `DRY <backfill-catchup-dry run> FULL <backfill-execute run>` |
| `export-dry` | nothing | none |
| `export-execute` | accepted sidecars, per-org completion | `DRY <export-dry run> BACKFILL <backfill-execute run>` |
| `drain-dry` | nothing | none |
| `drain-execute` | canonical layout, index, re-arm and drained markers | `DRY <drain-dry run> BACKFILL <backfill-execute run> EXPORT <export-execute run>`, or with a refresh `DRY <drain-dry run> BACKFILL <backfill-refresh-execute run> FULL <backfill-execute run> EXPORT <export-execute run>` |
| `presence-dry` | nothing (dry only; there is no `presence-execute`) | none |
| `verify-dry` | nothing (dry only; there is no `verify-execute`) | none |
| `admission-quiet-dry` | nothing (dry only; there is no `admission-quiet-execute`) | `stop_deploy_run` (a deploy-private-ingest-worker run; no confirmation) |
| `marker-dry` | nothing | `backfill_run` (the catch-up) and `full_backfill_run` (no confirmation) |
| `marker-execute` | the per-org fence-authority markers, create-only | `DRY <marker-dry run> BACKFILL <backfill-catchup-execute run> FULL <backfill-execute run> STOP <stop_deploy_run> QUIET <quiet_run> ATTEST <scope id> worker_http_admission_off,control_mirror_on` |

The confirmation is exactly `<MODE uppercase> <sha> DRY <id> [BACKFILL <id>] [FULL <id>] [EXPORT <id>]`, for example
`DRAIN-EXECUTE <sha> DRY 111 BACKFILL 222 FULL 444 EXPORT 333`, `BACKFILL-REFRESH-EXECUTE <sha> DRY 555` or
`BACKFILL-CATCHUP-EXECUTE <sha> DRY 666 FULL 444`. `FULL` is the `full_backfill_run` input: optional on
`drain-execute`, required on both catch-up modes, refused on every other mode. A `drain-execute` with
`rematerialize=on` or `verify_after=on` appends `REMATERIALIZE` and then `VERIFY_AFTER`, in that order, for example
`DRAIN-EXECUTE <sha> DRY 111 BACKFILL 222 EXPORT 333 REMATERIALIZE VERIFY_AFTER` (see
[Drain verification and recovery](#drain-verification-and-recovery-verify-dry-verify_after-rematerialize)).

`presence-dry` is outside the sequence: a diagnostic for one session, described in
[Session presence (presence-dry)](#session-presence-presence-dry). So is `verify-dry`, the drain's read-only
record-level proof, described in
[Drain verification and recovery](#drain-verification-and-recovery-verify-dry-verify_after-rematerialize).
`admission-quiet-dry` is the check between the admission stop and the catch-up (step 2 below), described in
[Admission quiet (admission-quiet-dry)](#admission-quiet-admission-quiet-dry).

Run them in this order, all at the same `main` commit, after the scope's Worker HTTP admission stop:

1. `backfill-dry`
2. `backfill-execute` (the FULL run; about 3-5 hours scoped)
3. `export-dry`
4. `drain-dry`
5. `backfill-refresh-dry`
6. `backfill-refresh-execute` (the refresh: fences and ownership only)
7. `export-execute`, binding the FULL `backfill-execute` as `BACKFILL`
8. `drain-execute` with `DRY` the drain-dry, `BACKFILL` the refresh, `FULL` the full run, `EXPORT` step 7

The drain needs a fresh backfill, because a control (a deletion or reset) made after a backfill is not in the fence.
A full `backfill-execute` now takes longer than the drain's 3 hour window (its revisions section reads and
compare-and-swaps millions of shards; even a no-op rerun reads them all), so the drain binds a fresh refresh beside
the full run it refreshes. Without `FULL`, the drain's rule is unchanged: its `BACKFILL` must be a full
`backfill-execute` under 3 hours old with every section complete.

### The two-phase cutover: FULL while live, then a catch-up

The refresh order above needs the scope stopped for the whole FULL run (hours). The catch-up keeps the stop window
short: the FULL run happens while the org still uploads through SQL, and only a short catch-up runs after the stop.
Per org (scope `BACKLOG_OPS_ORGS` to it), at one `main` commit:

1. **Phase A, while the org is live:** `backfill-dry`, then `backfill-execute` (the FULL run, hours).
2. **Stop:** stop the org's Worker HTTP admission (`INGEST_HTTP_ADMISSION_STOPPED_ORGS`), verify it took effect
   (`http_admission_stopped` log lines, no new SQL admission for the org) and wait until the Worker's admission queue
   has drained. All within 24 hours of the FULL run's dispatch. Prove the drain with `admission-quiet-dry`, its
   `stop_deploy_run` the deploy that stopped the org ([below](#admission-quiet-admission-quiet-dry)); dispatch the
   catch-up only after it passes.
3. **Phase B, the catch-up:** `backfill-catchup-dry` and `backfill-catchup-execute`, both with `full_backfill_run` the
   phase A run. They run all three sections: fences and ownership in full (as a refresh), the owned lazy slots in full,
   and the `ingest_record_revisions` rows updated at or after t only.
4. `export-dry`, `drain-dry`, `export-execute` (binding the FULL run as `BACKFILL`; created after the catch-up).
5. The fence-authority marker (decision 0005, rollout step 4): `marker-dry`, then `marker-execute`, both binding the
   catch-up and the phase A run ([below](#the-marker-without-the-hold-marker-dry-marker-execute)). It must come before
   the drain: the drain writes nothing of an org without a valid marker (`buffered-drain.ts` step 0b).
6. `drain-execute` with `BACKFILL` the catch-up, `FULL` the phase A run, `EXPORT` the export, still within 3 hours of
   the catch-up.

Steps 3 to 6 share the catch-up's 3-hour window (the marker's and the drain's freshness rule), and every run in the
sequence is at the same `main` commit, so `main` must not move from phase A to the drain.

**t** is the FULL run's `created_at` minus `BACKLOG_OPS_CATCHUP_MARGIN_MS` (15 minutes), computed by the gate from
the GitHub API, never an input. The gate writes it as the recheck step's output `revisions_since_ms`, which the
workflow hands only to the credential step (`BACKLOG_OPS_REVISIONS_SINCE_MS`), and the tool gets it as
`--revisions-since-ms`. The FULL run's tool starts after its `created_at` (gate, approval), so t is before its first
read; the margin also covers clock skew between GitHub and the database.

**Why it converges.** Every revision upsert stamps `updated_at` (the insert default `now()`; every `ON CONFLICT DO
UPDATE` sets `now()` or `clock_timestamp()`). A revision row updated at or after t is re-applied by the catch-up; a
row last updated before t existed when the FULL run began, so the FULL run read it as it still is. Fences, ownership
and the owned lazy slots (which have no custody timestamp: `initialized_at` is the insert time, and a custody move
rewrites `current_*` in place) are re-read in full after the stop, which also covers slots the FULL run's block
windows missed while the org was live. Every write is monotone (fence changes are idempotent, owner stubs keep their
oldest generation of the current epoch, revision merges never lower and drop what a fence has forgotten), so FULL plus
the catch-up leave the same ledger, as readers see it, as one full run after the stop
(`upload-fence-backfill.pglite.test.ts`, "catch-up").

**Cost.** No index serves `updated_at` (the primary key and the session index both lead with the org), so the catch-up
still walks the scope's `ingest_record_revisions` primary key in keyset windows of `--row-page-size` rows (each page
returns its matching rows and its last key, so a window with no match still advances); only the S3 work (fence reads
and shard compare-and-swaps) shrinks to the changed rows. With the `slots_read` input set to `org` (opt-in, any backfill
mode, default off) a scoped run reads the owned slots once per org through the `org_id` index (one short read-only transaction with a server-side cursor fetched to the end before any S3
work; measured about 6 s for an org with ~270k slots on a 48 GB heap), and their merges of what is already stored read
each shard once and write nothing. Expect seconds to minutes of SQL for a wave-sized scope plus the S3 writes of the
changes.

**Receipts and bindings.** The catch-up's receipt must show all three sections `complete`, `failed` 0 in each, and
`revisions_since_ms` (a number) equal to the gate's t; a catch-up execute's DRY must have recorded the same t, so
both followed the same FULL. FULL must be a successful `backfill-execute` at the same commit, under 24 hours old,
with exactly the catch-up's scope (never an unscoped run), created before the catch-up's DRY. A backfill receipt that
is not a catch-up must not carry `revisions_since_ms`, so a since-filtered run never stands in for a full one.

**The drain.** A drain with `FULL` binds a catch-up execute as its `BACKFILL` by the same rules as a refresh (below):
under 3 hours old, created after `FULL`, exactly the drain's scope, the export created after it. The run-name and
the receipt's `mode` say which of the two it is. A catch-up gets no fingerprint comparison with `FULL`: the two differ
by design (the org uploaded during the FULL run), and the catch-up re-read everything that could have changed.
Instead its `revisions_since_ms` must equal t computed from the drain's `FULL`, so it followed that run.

**Residual risks.** A revision upsert stamped by a transaction that began more than the margin before the FULL run's
dispatch and committed after the FULL run read that row's window would be missed by both runs; ingest transactions
are short (bounded by their leases), far below 15 minutes. An SQL writer that still moves a row after the stop (the
catch-up reads after the stop and is not re-checked by a fingerprint) is the same assumption every full run makes.

### The refresh and its staleness rule

With `FULL`, the gate requires:

| Bound run | Mode | Age | Order | Receipt |
| --- | --- | --- | --- | --- |
| `BACKFILL` | `backfill-refresh-execute` | under 3 h | after `FULL` | `fences` and `ownership` complete, `revisions` `not_run` |
| `FULL` | `backfill-execute` | under 24 h | before `BACKFILL` | every section complete |
| `EXPORT` | `export-execute` | under 24 h | after `BACKFILL` (the export records the fence views it read) | as for every export |

The refresh has its own modes, so its run-name (`backlog ops backfill-refresh-execute <sha>`) and its receipt's
`mode` both differ from a full run's. It can never satisfy a full-run binding (`export-execute`'s `BACKFILL`, the
drain's `FULL`, or the drain's `BACKFILL` without `FULL`), and a full run can never satisfy a refresh binding.
`revisions` `not_run` is accepted only in a refresh mode's receipt; every other backfill receipt needs all three
sections complete.

**Why a refresh is enough.** After the scope's Worker HTTP admission stop, no new upload reaches SQL for those orgs,
so nothing should write a revision, an ownership row or an owned lazy slot for them (admission, and the SQL publish
and seed paths that follow from what it admitted, write them), and the full run's revision shards and owner stubs stay
valid for its 24 hour binding window. If any writer still moves one of those rows, the fingerprint below changes and
the drain refuses. Only the controls can still move (deletions and resets), and they reach the drain only through the
fences, which the refresh re-runs together with ownership. **But a control is not invisible to the fingerprint:**
`ingest_apply_selection` and `ingest_apply_reset` also DELETE the affected rows from `ingest_record_revisions` and
`ingest_session_ownership` (and clear slots). So a deletion or reset in scope between FULL and the refresh changes the
fingerprint and the drain refuses `backlog_ops_backfill_stale`: run a new full backfill-execute (and a new export after
the refresh) before draining. Fail-safe, and the operator should expect it.

**The fingerprint proves the rest is unchanged.** Every backfill run (dry and execute, full and refresh) first reads,
in one `REPEATABLE READ READ ONLY` transaction, an input `fingerprint` of its scope, all non-negative safe integers:

| Field | Value |
| --- | --- |
| `revisions_count` | `ingest_record_revisions` rows |
| `revisions_max_updated_ms` | the latest `updated_at` of those rows, epoch milliseconds (every revision upsert sets it); 0 when none |
| `revisions_hash` | sum of `hashtext` over each revision row's content (ids, revision, revision id, digest, owner, source, session), normalised into [0, 2^40); catches a rewrite that leaves the count and the latest `updated_at` unchanged |
| `ownership_count`, `ownership_hash` | `ingest_session_ownership` rows, and the sum of `hashtext` of each row's key, in [0, 2^40) |
| `slots_owned_count`, `slots_revision_sum` | owned `ingest_lazy_native_slots` rows, and the sum of `current_revision` modulo 2^53 |
| `slots_hash` | the sum of `hashtext` of each owned slot's key and current custody (owner, source, session, revision, digest; a NULL column hashed as a fixed sentinel), in [0, 2^40) |

Before any credential is read, the credential step requires `FULL`'s and the refresh's fingerprints to be equal, field
by field, over the same org scope. A difference, or either receipt without a fingerprint (for example a full run from
before this field), refuses the drain with `backlog_ops_backfill_stale`: run a new full `backfill-execute`. The
counts catch an insert or delete, the max `updated_at` an upsert, and the hashes a row swapped or rewritten at an
equal count. `hashtext` is a server-internal hash, stable within one server but not a cross-version contract: the
fingerprint is compared only between two receipts at the same commit from the same database, under 24 hours apart,
and is never stored outside the receipts. The sums wrap at their modulus, so a change of an exact multiple of it is
not seen.

To drain in slices, give `max_objects` and rerun `drain-execute`. Each rerun skips what earlier runs wrote, using
the create-only `drained` markers. The workflow never passes `--checkpoint-file` or `--start-after`.

### The marker without the hold (marker-dry, marker-execute)

Owner decisions (Khaliq, 2026-11-30, #owner-decisions): 253024802855415808, skip the W2 admission hold;
253029345053110272, build the no-hold marker tool. For the orgs in `BACKLOG_OPS_ORGS`, the per-org fence-authority
marker `<root>/.ledger/fence-authority/<org>.json` is written by these two modes, without the W2 admission hold. The tool is `scripts/fence-authority-marker.ts` (library `src/session-ingest/fence-authority-marker.ts`).

- **Scope.** Use 1–64 orgs. The receipt maps `org_0` through `org_63` to results in sorted scope order. The execute
  confirmation binds that exact sorted org set using the scope digest. The dry run and execute must have the same scope.
- **Empty SQL ledger.** Leave both `backfill_run` and `full_backfill_run` blank. After the same HTTP admission stop,
  drained queue and control-mirror attestation, the marker checks every org in one read-only repeatable-read SQL snapshot.
  Any batch rows (including canonical receipts), stage intents, slots, revisions, ownership or SQL deletion/reset rows refuse this path.
  The execute repeats the proof. It binds its successful empty-ledger dry and uses
  `MARKER-EXECUTE <sha> DRY <dry_run> EMPTY-LEDGER STOP <stop_deploy_run> QUIET <quiet_run> ATTEST <scope> worker_http_admission_off,control_mirror_on`
  (see "The live stop binding (marker-execute)").
  A mixed scope writes no markers. Orgs with an empty SQL ledger need only their markers.
- **Buffered backlog.** Bind a catch-up and FULL. The refresh order above cannot supply the catch-up. Scope both backfills
  to the marker's exact org set. The marker compares the scope-wide SQL fingerprint and revision-merge count and checks
  each org's controls, layout, coverage and sweeper proof separately.
- **Run time.** The layout verify lists the org's whole admission directory, in the dry run and again in the execute,
  inside the catch-up's 3-hour window that the drain also needs: for a large org, run them right after the catch-up.
  An execute writes no marker at or after the catch-up's created_at plus 3 hours (`marker_deadline_passed`): past that
  the drain could no longer bind the same catch-up. The deadline is checked last at one clock reading taken after the
  final pre-write reads (the stop and the sweeper receipt), and the marker's `writtenAtMs` is that reading.
- **Bindings.** `backfill_run` is the org's `backfill-catchup-execute` (never a refresh or a full run), under 3 hours
  old, all three sections complete with `failed` 0 and its `revisions_since_ms` equal to t from `full_backfill_run`,
  the phase A `backfill-execute` under 24 hours old and created before it. Both have exactly the run's scope, and the
  same ledger target. An execute's `dry_run` is a `marker-dry` created after the catch-up whose receipt shows every
  org ready or already present (`orgs_refused` 0) and records, in `bound_runs`, exactly the execute's catch-up and
  FULL (checked by the credential step before any credential: a different fresh, valid pair refuses). Keep the same
  `BACKLOG_OPS_ORGS` for FULL, catch-up, export, marker and drain. All orgs must pass preflight before any marker
  can be written. Each write still uses create-only and readback. If a late failure interrupts a cohort, the receipt
  reports the indexed results so the same scope can be rerun safely.
  The gate hands the catch-up's created_at to the tool (`catchup_created_ms`, from the GitHub API, never an input).
- **What the tool proves.**
  - The fence, revision and ownership backfills: the bound receipts (checked before any credential), and SQL unmoved
    since the catch-up began. The marker modes get the read-only owner login, as the backfill does, and in one
    `REPEATABLE READ READ ONLY` transaction re-read the scope's input fingerprint with the backfill's own SQL
    (`readBackfillFingerprint`). It must equal the catch-up receipt's fingerprint field by field (revisions, ownership,
    owned slots), else every org refuses `marker_sql_moved`. In the same snapshot, no `upload_deletions` or
    `upload_resets` row of the scope may be stamped at or after the catch-up's created_at minus 15 minutes (the
    catch-up margin), else `marker_sql_controls_moved`. Either way: rerun the catch-up (and then the marker).
  - The revision layout, two checks, both through the same routed store as the backfill and the drain:
    - Legacy entries carried over: the reshard verify (`revision-reshard.ts`, read-only): missing, invalid and failed
      all 0, or `revision_layout_unverified`. Its `listed` counts every key under the org, so it proves nothing about
      the 4096-layout revisions by itself.
    - The revision population. In the fingerprint's snapshot the tool reads the org's `ingest_record_revisions` rows
      and owned `ingest_lazy_native_slots` rows: exactly the rows the backfill's revisions section feeds to `add`.
      Every decision is ledger-s3's own, as the serving path makes it: the user's fence (`readFence`; absent means every
      record of that user is missing), only COMMITTED deletions not expected (`isDeleted`: the tombstones in
      `fence.deleted`, the backfill's own rule; a pending or provisional disable never removes a record, since it can
      clear without committing), entry validity
      (`checkIndexEntryInput` with `recordGeneration`, as the backfill builds the entry), the shard
      `…/ledger/revisions/o=<h(origin)>/r=<3 hex>.json` (`keysFor(tenant).revisions`, read with `readIndex`) with its
      identity checked as the ledger's writer and reader do (`originId` the origin, `shard` = `revisionShard(record)`;
      a document of another origin or shard never covers), and coverage by the claim's own rule (`judge`): every row of
      a record must be judged stale, that is a stored entry the CURRENT fence has not forgotten (`entryForgotten`:
      completed resets, older session epochs) at an equal or higher revision. Only those shard objects are read; owner
      stubs and every other key never count.
    - The three states: a genuine zero (no rows, no shard read) passes; full coverage passes; anything missing, short,
      stale, forgotten or of the wrong identity refuses `revision_layout_incomplete` (the receipt's `population` shows
      expected, covered, missing, shards found and mismatched).
    - Unresolved controls, for EVERY user of the org (`checkOrgControls`), not only users with rows. The user set is
      the union of (a) the users the backfill's fences section enumerates (`backfillUserQueries`: the same loose index
      scans over `upload_deletions`, `upload_resets`, `ingest_session_ownership`, `ingest_record_revisions`, owned
      `ingest_lazy_native_slots` and the `ingest_batches` DISTINCT, run in the marker's snapshot), each mapped to its
      fence key by `keysFor`, and (b) every `…/v1/ws=<ws>/m=srv_<32 hex>/upload-fences.json` found by listing the
      org's admission prefix through the routed store. Each fence is read with `readFence`. If any holds a pending
      ordered control (`fence.pending`: a selection, i.e. a provisional disable, or a reset, `hasPendingReset`) or a
      reset begun but not completed (`resetsCompleted < resets`, or a `resetRequests` entry still `null`), the org
      refuses `marker_controls_pending` (`markerFenceUnresolved`). An unreadable fence, a failed listing, or a SQL user
      `keysFor` refuses is `marker_controls_unreadable`. An absent fence carries no control. Wait for the controls to
      resolve, then rerun the catch-up and the marker.
    - Invalid rows: the backfill leaves its revisions section incomplete on any invalid row (and on a user without a
      fence), so a complete FULL and catch-up with SQL unchanged since mean there are none. A row the backfill would call
      invalid at marker time therefore means SQL moved or the rules disagree: `revision_population_invalid`.
    - The receipts cross-check: the distinct population may not exceed the FULL's plus the catch-up's
      `revisions.merged`, else `revision_population_mismatch`. `merged` counts entry inputs, one per SQL row, and
      several rows of one record (one slot per source identity and control epoch, or a revision row and a slot)
      collapse into one entry, so the count is only an upper bound: the per-record check is the proof. Example:
      a slot-only org whose dry run reports `revisions.rows` 0 and `slot_rows` = `would_merge` = N has as its
      population every distinct (user, origin, record) among those N owned slots, each checked in its shard.
    - Memory: the rows are read through server-side cursors in the fingerprint's snapshot (`FETCH` batches of 5,000)
      and kept compact (per row only what the checks use), then judged one shard at a time. Above 4,000,000 rows of
      either kind (the backfill's own per-org slot read bound; the largest org has about 2.9M owned slots) the run
      refuses `revision_population_too_large`. At that cap, both kinds full and all in one user and origin, the
      measured peak is about 5 GB, inside the GitHub-hosted runner's 16 GB.
  - The re-arm sweeper: `freshSweeperPass` (`rearm-sweeper-receipt.ts`) per org against the serving sweeper's
    expectation. It reads only two scopes: the org's own pass receipt (`.ledger/rearm-sweeper/passes/<org>/`), and the
    every-org one (`passes/.all/`) only when the org's own latest pointer is absent or its receipt is merely stale.
    Checks run in order: structure (malformed, wrong org or scope), then future-dated, then age, then writer. An own
    receipt that is malformed, future-dated, or FRESH but mismatched decides (refuses); `.all` never overrides it. An
    own receipt past the max age is `stale` whatever its writer, and falls through safely (the expired receipt itself
    is never accepted): a sweeper now scoped to every org proves the org with a fresh `.all`, and one
    narrowed from every org to a list stops writing `.all`, which goes stale too, so nothing new proves a removed org
    (stale own and stale or absent `.all` refuse `stale`). A receipt is read only through its scope's pointer and must
    name that scope, so another org's receipt never counts. Neither scope holding a receipt refuses `rearm_sweeper_org_not_covered` (the sweeper's scope does
    not include the org); any other failure refuses `rearm_sweeper_unproven` (the receipt's `rearm_refusals` counts
    why: `not_covered`, `malformed`, `mismatch`, `stale`, `future`, `invalid_request`, `unreadable`). The receipt must
    be well formed (enabled, not a dry run, a pass from its scope's start, complete, no failure: the sweeper writes no
    receipt otherwise), name the expected namespace and CronJob with a Job of it, carry an image digest in
    `BACKLOG_OPS_REARM_IMAGE_DIGESTS`, match the run's buckets and key root, and be fresh: the pass both STARTED and
    FINISHED within `BACKLOG_OPS_REARM_MAX_AGE_SECONDS` of the check, and neither more than 30 s in the future. The
    receipt's scope hash and scope count stay recorded evidence; they are not compared with a configured org list.
    An execute proves it twice: before the layout and population checks and again at write time, re-read from the
    store right before the PUT, so a receipt that aged past the max age while a large org was verified refuses instead
    of being written as "live". Each proof's receipt age is judged again at a clock read after its own store reads
    (`freshSweeperPass` reads the clock before them); the write-time one at the same single clock reading that
    re-checks the deadline, after the last read and with nothing awaited before the PUT. A receipt without a valid
    `startedAtMs` and `finishedAtMs` refuses. The expectation comes from both protected environments, never from the
    store: variables `BACKLOG_OPS_REARM_NAMESPACE`, `BACKLOG_OPS_REARM_CRONJOB`, `BACKLOG_OPS_REARM_IMAGE_DIGESTS`
    (comma-separated `sha256:<64 hex>`) and `BACKLOG_OPS_REARM_MAX_AGE_SECONDS` (60 to 1800; production 900; larger
    values refuse `backlog_ops_rearm_expectation`). No org list and no secret: which orgs a pass covered is where its
    receipt is stored. Its buckets are the run's (`BACKLOG_OPS_BUCKET`, and `BACKLOG_OPS_LEDGER_BUCKET` when set).
    Take every value from the deployed CronJob.
  - What "live" guarantees, precisely: **the receipt's pass ran within the max age** (started and finished inside
    it, the boundary inclusive: a pass exactly the max age old still counts). It does not say the CronJob's current
    template still covers the org. A sweeper narrowed away from an org stops writing that org's (or `.all`'s) receipt,
    so the last covering receipt ages out the max age after the last covering pass; that residual is bounded and short
    by design (the cap is 1800 s, production 900 s). But `startedAtMs` is the pass's in-process start, not its Job's
    creation: a Job of the old (wider) template that was pending or retrying can start after the narrowing and write a
    fresh receipt, which is then accepted (the guarantee is pass age only; there is no cluster check). Receipt expiry
    also never revokes a marker already written: a marker is permanent once issued. So **whoever narrows the sweeper's
    org scope** (removes an org from `INGEST_REARM_ORGS`, or narrows it from every org) follows this sequence:
    1. Make the marker writer verifiably QUIESCENT before changing the scope: hold new `marker-dry` and
       `marker-execute` dispatches, then verify from a COMPLETE inventory that no backlog-ops run (`workflow_dispatch`,
       whatever its mode: the run list does not show it) is non-terminal in ANY status: `waiting` (on the protected
       environment's approval), `pending` (held in the guarded concurrency group), `requested`, `queued` or
       `in_progress`. Any of those can still write a permanent marker later. Query each status server-side and page
       through every result, so nothing is cut off by a list limit:
       `for s in waiting pending requested queued in_progress; do gh api --paginate
       "repos/<owner>/<repo>/actions/workflows/backlog-ops.yml/runs?status=$s" --jq '.workflow_runs[].id'; done`
       must print nothing. As a cross-check, `gh run list --workflow backlog-ops.yml --limit 1000 --json
       databaseId,status,conclusion,createdAt --jq '.[] | select(.status != "completed")'` must print nothing too
       (every run `completed`: concluded success, failure, cancelled, skipped or timed_out). A non-terminal run blocks
       the narrowing until it ends. Record the check (time, commands and the empty results) with the narrowing, and
       keep the dispatch hold until step 4 is done.
    2. Stop the creation of further old-template Jobs before draining, one of two ways: apply the narrowed template
       first; or suspend the CronJob, then INSTALL the narrowed template and VERIFY it (the CronJob's live spec shows
       the new `INGEST_REARM_ORGS`) BEFORE unsuspending it. Either way, marker dispatch stays held until both that
       verification and the cutoff wait in step 4 are done.
    3. Delete the old template's outstanding Jobs (`kubectl delete jobs -l <the CronJob's job selector>`, which removes
       their Pods) and verify that ALL old Jobs and Pods, pending and retrying ones included, have terminated.
    4. Start the wait at that verified cutoff, and wait MORE than the max age plus the 30 s future-skew allowance
       (`BACKLOG_OPS_REARM_MAX_AGE_SECONDS` + 30 s; the max-age boundary is inclusive, so exactly that long is not
       enough), and confirm the narrowed template is verified (step 2), before releasing the dispatch hold for a
       removed org.
  - Scope transitions, end to end (the real sweeper writer, `rearm-sweeper-receipt.test.ts`):
    - Widening (a list to every org): the orgs' own receipts age out, and from the first clean every-org pass that
      started at its scope's start (the first pass of a new scope only initialises its cursor, so usually the second)
      `.all` proves every org: an org with a stale own receipt falls through to it, an org with none uses it directly.
      Nothing needs deleting. This holds across an image or writer change made with the widening: a receipt is judged
      for age BEFORE the writer expectation, so an expired own receipt from the former image or CronJob is `stale` and
      falls through, while a FRESH own receipt from a writer no longer trusted refuses `mismatch` (decisive).
    - Narrowing (every org, or a wider list, to a list without org B): `.all` (or B's own receipt) is no longer
      written. Until it is older than the max age it still proves B; after that B refuses `stale` (stale `.all`, no
      fresh own receipt), while the orgs still in the list keep proving with their own receipts. That residual window
      is what the sequence above waits out.
    Integrity failures never fall through: an own receipt that is malformed, future-dated, for another org or scope,
    or FRESH and mismatched (another CronJob, namespace, image or bucket) refuses even beside a fresh `.all`. Only an
    own receipt past the max age falls through, and it does so whatever its writer, because age is judged before the
    writer; the expired receipt itself is never accepted, only a fully valid fresh `.all` can prove the org.
  - Availability: a marker run needs a receipt whose pass started within the max age, so the CronJob's schedule
    interval plus one clean full pass must fit inside it (a pass that runs out of `INGEST_REARM_MAX_MARKERS` erases or
    its deadline is incomplete and writes no receipt; the next pass resumes and writes none either, until a pass from
    the scope's start completes). Keep 900 s while the interval plus a full pass's duration stays well under it
    (for example a 5-minute schedule and passes of a few minutes); if receipts age out between passes
    (`rearm_refusals.stale`), raise it toward the 1800 s cap rather than slowing the schedule.
  - The deployment-wide stop (`.stop.json`, valid or not) refuses every org, read at the start and again just before
    each org's write.
- **What the dispatcher attests.** Two facts the tool cannot read, typed into the confirmation as
  `ATTEST <scope id> worker_http_admission_off,control_mirror_on` and recorded in the receipt's `attested`. The scope
  id is the marker-dry receipt's `scope` (`orgs_<32 hex>`); the credential step refuses another
  (`backlog_ops_marker_attest_scope`). Their present tense is no longer only the dispatcher's word: the protected job
  checks it itself right before the write ([the live stop binding](#the-live-stop-binding-marker-execute), below).
  - `worker_http_admission_off`: the org is in the Worker's `INGEST_HTTP_ADMISSION_STOPPED_ORGS` (deployed), the
    admission queue has drained, and the org's turns write path is `neon`, all before the catch-up was dispatched.
    The SQL proof covers most of it (nothing reached SQL after the catch-up began); the queue drain and turns on `neon`
    are what it does not see.
  - `control_mirror_on`: every serving ingest Worker has run with `INGEST_S3_FENCE_MIRROR=on` since before the
    catch-up was dispatched, so every narrowing control from then on (a disable or a reset) reached the S3 fence
    first. Enables and lifts reach SQL first, which is safe: S3 stays conservative (still disabled) until its own
    lift, so admission is only stricter meanwhile.
  Check each before you type it; the marker turns on admission through the S3 ledger for the org.
- **Operator evidence, per fact, for the scope.** What to check, and where, before each run. Record it with the run.
  - *HTTP admission off* (attested): the org's id in the environment `private-ingest-production` variable
    `PRIVATE_INGEST_HTTP_ADMISSION_STOPPED_ORGS` (the Worker's `INGEST_HTTP_ADMISSION_STOPPED_ORGS`, Cloudflare stack
    input `sessionIngest.httpAdmissionStoppedOrgs`), and a successful `deploy-private-ingest-worker.yml` run at or after
    that change, finished before the catch-up was dispatched, with no older Worker version still serving (gradual
    deployment done). Then the Worker logs show `error_code: http_admission_stopped` for the org's traffic, the
    `INGEST_ADMISSION` queue (`96bulls-session-ingest-admission`) is empty with no dead-letter replay for the org, and
    relayhistory's `TURNS_WRITE_PATH` is `neon` (unset) for the org (docs/selfhost-composition.md, "Stopping the
    Worker's HTTP admission for an org", steps 1 to 2b). The marker's SQL proof then shows nothing reached SQL after
    the catch-up began.
  - *Control mirror on* (attested): `PRIVATE_INGEST_S3_FENCE_MIRROR=on` in the same environment (the Worker's
    `INGEST_S3_FENCE_MIRROR`, stack input `sessionIngest.s3FenceMirror`), and the deploy run that put it live, before
    the catch-up was dispatched. "Since when" is that deploy run's finish time. The marker's controls check shows no
    control in SQL since the catch-up (with a 15-minute margin).
  - *Re-arm sweeper live* (proven): the tool runs `freshSweeperPass` against `BACKLOG_OPS_REARM_NAMESPACE`,
    `BACKLOG_OPS_REARM_CRONJOB`, `BACKLOG_OPS_REARM_IMAGE_DIGESTS` and `BACKLOG_OPS_REARM_MAX_AGE_SECONDS`. Set them
    from the deployed CronJob (namespace, name, the image digest it runs), on both protected environments; no org list
    is configured (the org must be in the CronJob's `INGEST_REARM_ORGS`, or that must be unset, for a receipt to
    exist). The receipt's `rearm_refusals` shows why it refused; `rearm_sweeper_org_not_covered` means no receipt for
    the org at all. If the sweeper's org scope was narrowed recently, confirm the old template's Jobs were deleted and
    the max age has passed (above).
    A whole-pass receipt is timed by the whole pass. An every-org pass longer than `BACKLOG_OPS_REARM_MAX_AGE_SECONDS`
    (at most 1800 s), or one that resumes across invocations (the marker budget, a deadline), therefore never proves an
    org: `rearm_refusals.stale`. With `INGEST_REARM_ORG_RECEIPTS=on` on the sweeper, each org whose whole key range
    one invocation covered cleanly also gets its OWN receipt, timed by that org's range (`rearm-sweeper.ts`
    `RearmOrgCoverage`). It uses the same schema and gates, and `freshSweeperPass` already reads the org's own receipt
    first. It is default off: turning it on is a sweeper deployment change. It writes one receipt object per covered org per pass
    under `.ledger/rearm-sweeper/passes/<org>/`.
  - *Backfills and revision layout* (proven): the bound FULL and catch-up receipts (sections, failed 0, t), the
    marker-dry receipt (`sql: unchanged`, `reshard` counts, `orgs_ready`) and its `bound_runs`, which the execute must
    bind exactly (`backlog_ops_marker_dry_bindings` otherwise).
- **The write.** Per org: a valid marker already there for the org is a no-op; anything else at the key (or more than
  64 KB) refuses the org (`marker_invalid_present`) and is never overwritten. Otherwise a create-only PUT
  (`If-None-Match: *`, SSE-KMS with the execute's key), read back and compared byte for byte
  (`marker_readback_mismatch` when the read returns anything else). Right before the PUT the ledger-home fork guard
  runs again, before the final deadline and receipt-age check, so its reads cannot outrun either bound (a refusal,
  a transient `ledger_home_unavailable` included, fails the run with its `ledger_home_*` code and writes nothing);
  nothing is awaited between that final check and the PUT. A readback GET that fails is
  retried; if none succeeds the org refuses `marker_write_unconfirmed`. A PUT that fails without a conflict may still
  have landed, so it is read back the same way: the exact bytes written are `written`, nothing there
  `marker_write_failed`, an unreadable key `marker_write_unconfirmed`. Neither `marker_write_unconfirmed` nor
  `marker_write_failed` means the marker is absent: rerun `marker-dry` (or `marker-execute`), which reports the org
  `present` if the marker landed, and otherwise writes or refuses as usual. A lost create race is `present` when the
  winner is a valid marker for the org, else (including nothing there on the re-read) `marker_conflict`. Each org is decided alone; the run exits nonzero if any
  org refused. The receipt holds counts and closed codes only.
- **A control between the checks and the PUT** (the publication race) is benign. The marker asserts that no
  control exists only in SQL, and with the fence mirror on since before the catch-up every later NARROWING control
  (a disable or a reset) goes through ledger-s3's own control path, S3 first:
  - `s3Ledger.resetUploadedSessions` and `setSessionUploads` (disable);
  - for ordered ones, `s3ControlMirror.beginOrdered` (pending), then `finishOrdered` or `abortOrdered`;
  - then `withSqlControlMirror` tells SQL the same.

  Enables and lifts are the other way round. `app.ts` excludes enables from `beginOrdered`, so an ordered enable
  applies in SQL before `finishOrdered` lands it in S3, and an unordered lift reaches SQL first too. That is safe:
  until its own lift lands, S3 stays conservative (the session still disabled, its epoch already bumped by the
  disable), so admission can only be stricter than SQL meanwhile, never looser.

  None of it reads the marker, and the marker's bytes do not depend on the fence. So for a narrowing control the
  two orders (check, control, marker) and (check, marker, control) leave the same ledger and the same admission.
  `fence-authority-marker-race.test.ts` proves this for the narrowing paths and a mirrored reset: same fence,
  index, owner stub, re-arm marker and marker, the same claim outcomes through a marker-requiring ledger (nothing
  of a reset or disabled session escapes; a pending reset refuses every claim), and the same SQL calls. It does
  not cover every control: enables and lifts rest on the conservative-S3 argument above. No interlock and no
  deployment-wide stop are needed.
- **Residual risks.**
  - The sweeper receipt is self-reported. `freshSweeperPass` counts it as evidence only where no principal but the
    sweeper can write `.ledger/rearm-sweeper/`. The backlog-ops write role's `s3:PutObject` on `96bulls/*` is such a
    principal, so a run of that role could forge a receipt. Until a bucket-policy deny narrows that prefix to the
    sweeper role, the proof is as strong as the write role's own integrity.
  - A re-enable deletes its `upload_deletions` row rather than stamping one, so the controls check cannot see it.
    That is the safe direction (S3 refuses a session SQL now allows), and the fence mirror carries the re-enable.
  - A control in the 15 minutes before the catch-up refuses too (fail closed): rerun the catch-up.
  - Of the two attested facts, the job checks only what holds at write time (the live stop and mirror, and a fresh
    quiet observation). That the queue drained, turns are on `neon`, and both facts held since before the catch-up
    stay the dispatcher's word.
- **Undo.** Nothing here deletes a marker. To stop admission for every org at once, write the deployment-wide stop
  (decision 0005); removing one org's marker is a separate operator action with its own approval.

#### The live stop binding (marker-execute)

`marker-execute` (both the with-backlog and the empty-ledger form) also binds the admission stop and a fresh quiet
observation of it, and the protected job re-proves the stop live right before the marker tool writes. It fails
closed: any missing, unreadable or mismatched input refuses before the tool starts, and nothing is written.

- **Inputs and confirmation.** `stop_deploy_run` (the `deploy-private-ingest-worker` deploy run that stopped the
  scope's HTTP admission, as for [`admission-quiet-dry`](#admission-quiet-admission-quiet-dry)) and `quiet_run` (a
  successful `admission-quiet-dry` run of this workflow), both required and digits only (`backlog_ops_stop_deploy_run`,
  `backlog_ops_quiet_run`). `quiet_run` is refused on every other mode. The confirmation gains
  `STOP <stop_deploy_run> QUIET <quiet_run>` immediately before `ATTEST`:
  `MARKER-EXECUTE <sha> DRY <dry> [BACKFILL <b> FULL <f>] [EMPTY-LEDGER] STOP <s> QUIET <q> ATTEST <scope id> worker_http_admission_off,control_mirror_on`.
- **Gate.** The stop deploy is checked exactly as for `admission-quiet-dry` (`backlog_ops_gate_stop_run`,
  `backlog_ops_gate_stop_artifact`, `backlog_ops_stop_later_deploy`), and its window is handed on as the same step
  outputs. The quiet run must be this workflow's, on `main` at the dispatched sha, `workflow_dispatch`, first attempt,
  completed with success, by a pinned dispatcher who also dispatched this run, named
  `backlog ops admission-quiet-dry <sha>`, created after the stop run and under 24 hours old, holding exactly one
  unexpired receipt artifact (`backlog_ops_gate_quiet_run`, `backlog_ops_gate_quiet_artifact`).
- **Before any credential.** The job downloads the stop deploy's readback and the quiet run's receipt. The credential
  step derives the stop from the readback (as for `admission-quiet-dry`) and checks the quiet receipt
  (`backlog_ops_bound_quiet_missing` when absent). It must be an `admission-quiet-dry` receipt of that run at this
  sha with exit 0, gate `quiet_observation`, the same `stop_deploy_run`, `stop_in_force: true`
  (`backlog_ops_bound_quiet_receipt`), and exactly this run's scope id (`backlog_ops_bound_quiet_scope`). Its
  `summary.verdict` must be `pass` over exactly the scope's org count (`backlog_ops_bound_quiet_verdict`), and its
  `summary.stop_at` must be the readback's `createdOn` (`backlog_ops_bound_quiet_stop_at`). Its `summary.read3_end`
  must be at most 10 minutes old (`BACKLOG_OPS_MARKER_QUIET_MAX_AGE_MS`) and at most 1 minute in the future
  (`backlog_ops_bound_quiet_stale`). So run `admission-quiet-dry` on the stop deploy right before `marker-execute`,
  after the marker-dry, and dispatch and approve the execute within those 10 minutes.
- **Immediately before the write** (after the role session, after every other read): the live Worker is still the
  readback's deployment and version (`backlog_ops_stop_superseded`). Its `INGEST_HTTP_ADMISSION_STOPPED_ORGS` names
  every scoped org (`backlog_ops_stop_scope`). Its plain-text `INGEST_S3_FENCE_MIRROR` is exactly `on`
  (`backlog_ops_stop_mirror`; absent or anything else refuses). No later `deploy-private-ingest-worker` deploy
  attempt exists at all, whatever its status or conclusion (failed and cancelled included: it may have changed the
  Worker before it ended; `backlog_ops_stop_later_deploy`). The gate applies the same rule. Then the quiet receipt's age is checked again with a fresh clock reading
  (`backlog_ops_bound_quiet_stale`): a receipt fresh at entry but expired by now refuses. Nothing is awaited between
  that check and the spawn. Any of these refuses the run with no write and no receipt.
- **After the write.** The same live checks run again once the tool has exited. This is post-write evidence only: a
  failure cannot undo a marker. It is bound into the receipt: `stop_in_force: false`, `stop_refused: <code>`,
  `reconcile_required: true`, and exit 1. The tool's summary (its `orgs_written` / `orgs_present` counts) is kept
  unchanged, so a retry or a reviewer never assumes zero writes. Reconcile by hand: rerun `marker-dry` to see which orgs
  now hold a marker, find what moved the Worker (a redeploy, the mirror turned off, an org dropped from the stop
  list), and decide with the owner whether the written markers stand. Nothing here removes one. The receipt also
  records `stop_deploy_run` and `quiet_run`.
- **Credential prerequisite.** The live read uses the environment secret `BACKLOG_OPS_CLOUDFLARE_READ_TOKEN` of
  the mode's own environment, here `session-backlog-execute`. It must be set there too, a read-only token (Workers
  Scripts: Read) like the dry environment's, with the same name. Setting it is a credential change that needs
  Khaliq's explicit OK; this change does not make it. Until it is set, every `marker-execute` refuses
  (`backlog_ops_stop_live_token`) before any credential is read. The workflow passes it, and the job's
  `GITHUB_TOKEN`, to the credential step for `admission-quiet-dry` and `marker-execute` only; neither reaches the
  tool.
- **Exclusion with ingest deploys (queue semantics).** The `marker-execute` job holds the deploy workflow's own
  concurrency group, `private-ingest-production`, for its whole run, so no ingest plan or deploy runs while it verifies
  and writes. GitHub keeps one running and at most one PENDING run per group, and a newly queued run CANCELS the
  pending one (`cancel-in-progress: false` protects only the running member). So:
  - a marker-execute queued behind a running plan or deploy can be cancelled by a later-queued plan or deploy (fail
    closed: no marker written; rerun quiet and the execute);
  - a pending plan or deploy (for example an approved recovery deploy waiting behind a running plan) is cancelled if
    a marker-execute is queued after it. Its run shows conclusion `cancelled`; nothing redispatches it.
  **Single dispatcher; owner acceptance recorded below.** Exactly one dispatcher may dispatch into
  `private-ingest-production` (ingest plans and deploys, and `marker-execute`) at a time: today pipeline-3, as
  AgentRelayBot on its host. A second dispatcher (another host, or `khaliqgant` by hand) must not dispatch into the
  group while a cohort is open, or it can silently cancel a pending run (for example a recovery deploy). pipeline-3
  accepted these semantics as executor for its own dispatches (relay receipts 257577918960230400, 257578028246892544).
  The accountable owner of the queue, Khaliq, accepted them, replacement in both directions and manual re-plan
  included, on 2026-12-12 ("Accept", #owner-decisions 257579007445561344).
  Required operator checks for every dispatch into the group, until a tool enforces them:
  1. **Pre-check**, immediately before dispatch: no run of `backlog-ops.yml` or `deploy-private-ingest-worker.yml` is
     `queued`, `in_progress`, `waiting` or `pending`; otherwise do not dispatch (this never creates the pending-
     displacement case).
  2. **One at a time**: no second dispatch into the group until the first is `in_progress` or concluded.
  3. **Post-check**, after each run concludes: list the deploy workflow's runs concluded `cancelled` since the last
     check and report each run id to the coordinating lead. A cancelled deploy is re-planned by hand, only under a
     fresh go, never redispatched automatically. A cancelled deploy changed nothing only if it never started its
     operator job; check its jobs before assuming so.
  The cohort runner (scripts/ops/direct-s3-empty-cohort.sh, under review) is meant to perform check 1 itself; until it
  is landed and verified, these are manual checks.

## Org scope

A run can be limited to some orgs with the environment **secret** `BACKLOG_OPS_ORGS`, set on both
`session-schema-production` (dry runs) and `session-backlog-execute` (executes): comma-separated lowercase org UUIDs,
no spaces, at most 64. Unset or empty runs every org, as before. It is a secret rather than a variable so this public
repository's logs mask the ids; the receipt records only the scope's id (`all`, or `orgs_` and 32 hex of a sha256 of
the sorted list).

- The workflow passes each org to the tool as `--org`. The tools' own rules are unchanged: the drain still writes
  nothing for an org without its fence-authority marker.
- An execute refuses unless its dry run has the same scope. A bound backfill or export must have the same scope or
  be unscoped, **except the drain's BACKFILL and FULL, which must have exactly the drain's scope**: an unscoped
  backfill (for example an all-orgs pre-warm) says nothing about a scoped org's admission stop or freshness, so it
  can never satisfy a scoped drain. A receipt from before scoping counts as unscoped. So change the secret only between complete
  sequences, and set it on both environments to the same value.
- An unscoped backfill reads `ingest_lazy_native_slots` in heap block windows (one sequential pass) instead of walking
  the primary key, which fetched every slot at random. With `slots_read=org` (opt-in, default off) a scoped one reads each
  org once through the `org_id` index (`SLOTS_ORG_CURSOR`); an org above `SLOTS_ORG_READ_MAX_ROWS` (4M slots, a memory guard: buffered rows times ~350 B) falls back to the windows. A slot rewritten during the pass can be
  missed, so run a scoped backfill-execute after the scope's HTTP admission stop (decision 0005's cutover order).
- **Pacing and the slots fingerprint (`slots_read=org`).** A scoped `slots_read=org` run reads each org's owned slots
  once: the run-start fingerprint transaction then reads only the revision and ownership values, and the three slots
  values (`slots_owned_count`, `slots_revision_sum`, `slots_hash`) are summed from the per-org cursor rows (the server
  computes each row's `hashtext`; the tool sums and normalises exactly as `FINGERPRINT_SLOTS`, so the values equal
  what that query gives over the same rows). **Snapshot caveat:** those three values come from each org's own cursor
  snapshot, taken later than (and per org apart from) the one run-start snapshot of the revision and ownership values;
  they describe exactly the slots the run processed. The drain's FULL-versus-refresh equality keeps its meaning (an
  owned slot changed between the two runs' reads still moves a value), and a FULL and a refresh may differ in
  `slots_read`: over unchanged rows both methods give equal values. An org above
  `SLOTS_ORG_READ_MAX_ROWS` still has its cursor read to the end for its fingerprint (rows dropped, not buffered)
  before its rows are processed through the windows. A fences-only CLI run (no slot pass) keeps `FINGERPRINT_SLOTS`.
  The optional `slot_pace_ms` input (backfill modes with `slots_read=org` only; digits, 0 to 5000; empty or 0 is
  unpaced and the argv unchanged) passes `--slot-pace-ms`: the tool sleeps that long between the cursor's fetches,
  which shrink from 5000 to 2000 rows when paced (`--slot-fetch-rows`, 100 to 50000, CLI only), so a multi-million
  slot org is read as a stream of small index bursts instead of one IO-saturating sweep. Rows are still buffered to
  the end and processed after the transaction closes (S3 work inside it would stretch the snapshot further). A paced
  read holds its read-only transaction open longer by design, so it is bounded: an org whose paced read would pass
  30 minutes (`SLOTS_ORG_PACED_READ_MAX_MS`) is rolled back and fails closed (`failed_codes.slot_read_too_long`,
  ownership and revisions incomplete, so the receipt binds nothing; it is never retried through the heap windows).
  Choose the pace so the largest org fits: about 2.9M slots at 2000 rows a fetch is ~1450 fetches, so 500 ms is
  ~12 min of pauses plus the reads. Unpaced reads are not bounded by it. The 30-minute bound is per org; the job
  (`backlog-ops.yml`, `timeout-minutes: 355`) must fit the SUM over the scope's orgs of each paced read plus the
  revisions pass and the S3 work, so size the pace for the whole scope, not just the largest org (six orgs of ~2.9M
  slots at 500 ms is over an hour of pauses alone).
- An unscoped backfill run while orgs still admit (a pre-warm) certifies no org that was not stopped before it
  began. Each org's cutover takes its own scoped backfill-execute after its stop.
- A scoped drain-execute WITHOUT `full_backfill_run` binds its backfill with the 3 h freshness check only: no
  fingerprint and no proof that the backfill began after the stop. An unscoped backfill is accepted there too. Keeping
  that safe is the operator's order: bind only a backfill that began after the scope's stop. A follow-up gate change
  will require the drain's BACKFILL and FULL receipts to carry exactly the drain's scope.

## Path B: no-head parity (per org, default off)

Decision 0005 step 0b, "Path B". While Neon is the privacy authority, the export cannot prove that a user has no
control head. That user's buffered stages then stay unpublished (`head_unproven`). For orgs on an allow-list only,
Path B accepts the SQL reader's own no-head proof without the authority:
- the user has no control receipt on any epoch;
- a `no_head` `owner_buffered_parity` row that still matches the digests recomputed at the verdict;
- that row is at most the maximum age old.

A row older than that is `head_unproven_parity_stale`, and a fenced authority still wins (`privacy_fenced`). Each
stage published this way gets a proof record under `.drain/accepted-proofs/v1/` (execute only); its sidecar and
the drain are unchanged.

**Configuration (never a dispatch input: run inputs and logs of this public repository are public).**
- `BACKLOG_OPS_NO_HEAD_PARITY_ORGS`: an environment **secret** in the same format as `BACKLOG_OPS_ORGS`
  (comma-separated lowercase org UUIDs). Every org in it must also be in the run's `BACKLOG_OPS_ORGS` scope, so a
  scoped run is required (`backlog_ops_no_head_parity_scope`). Set it identically on both environments, or on
  neither.
- `BACKLOG_OPS_NO_HEAD_PARITY_MAX_AGE_SECONDS`: an environment **variable** of digits, 60 to 21600 (6 h). It is
  required exactly when the list is set (`backlog_ops_no_head_parity_max_age`). Set it identically on both
  environments.
- The workflow passes both values to the tool step for export and drain modes only. Every other mode refuses
  either one (`backlog_ops_no_head_parity_unexpected`).
- The export receives the list only on its stdin pipe, never in argv or a log, and each org is masked. It receives
  the age as `--no-head-parity-max-age`.
- Unset, every argv, stdin payload, summary and receipt is byte-identical to before.
- The receipt records `no_head_parity: nhp_<32 hex>`, a hash of the sorted list and the age, and only when the list
  is set.
- Binding is refusal-only:
  - an `export-execute` refuses unless its DRY recorded the same id
    (`backlog_ops_bound_dry_no_head_parity`);
  - a `drain-execute` refuses unless the EXPORT it binds recorded the id of its own environment's values
    (`backlog_ops_bound_export_no_head_parity`);
  - a receipt without the field counts as unset;
  - the drain tool gets neither value, and what it publishes is unchanged.
- The parity age is checked at each run's own verdict. An execute re-checks it on its own and never inherits the
  dry run's result, so a parity row that ages out between the dry run and the execute is refused at the execute.

**Residual risk, stated plainly:** a Neon-only deletion in the census-to-drain window is readable until the eraser
removes it. Concretely, a deletion that reached Neon only (never the Worker) between the parity census and the drain
is published and readable until the Neon-mode eraser removes it (10 min nominal, 48 h SLA). The proof records
add nothing readable. They live under `<keyRoot>/.drain/`, which the eraser never targets: its erase prefixes are
under the org's `v1/` tree, and its dot-segment check only refuses `.` and `..` segments. So, like the sidecars, the
proof records outlive a user erase. Each one holds the org id in its key, plus the stage's sha256 and the max age,
the same class of data as the existing sidecars.

**Per-org procedure.** Every step is required, one org at a time.
1. Once, for the allow-listed orgs, compare Neon's control heads with Supabase's receipts. Any user with a Neon
   head but no Supabase receipt is out: drop the org from the list, or stop.
2. Confirm that `INGEST_S3_FENCE_MIRROR=on` and that the Neon-mode eraser is running.
3. Confirm that the drain's target bucket and key root equal those of the running Neon eraser. If they differ,
   drained objects are outside erasure coverage. Do not proceed.
4. Immediately before each export, run a fresh bulk parity with the written_at refresh ON.
   - **Prerequisites:** a fresh `bulk-plan` run in which every buffered owner is g1-equal, and the typed phrase.
     A real run with the refresh on is an operator step and needs the owner's explicit OK to the lane that runs it.
   - **How:** the owner-buffered-parity workflow's `bulk-write` with the input `refresh_written_at=on` (default
     `off`). Its typed phrase must be the plan's phrase followed by exactly ` REFRESH written_at`, and must have no
     token when the input is off. A mismatch either way refuses with `owner_parity_confirmation`. Outside the
     workflow, use the operator's `--refresh-written-at on`, which is refused (`usage`) with any census source
     but Neon.
   - **Why it is needed:** the bulk write never rewrites an unchanged proof row (the census is read-only). So only
     with the refresh do the rows of a stable backlog get a current `written_at`. Without it they keep their first
     write time and Path B refuses them as `head_unproven_parity_stale`.
   - **What the refresh does:** it touches `written_at` only, under the row's full-tuple CAS. The bulk receipt
     counts the rows it refreshed (`refreshed`, a field present only when the refresh is on, kept in a refused
     receipt too).
   - **A concurrent change during the run:** a row that another writer moved since its census is refused for that
     tenant only (`proof_refresh_cas_conflict`) and counted (`tenantRefused`, shown in the receipt's `mismatch`).
     The run carries on with the other tenants, then ends refused with `owner_parity_bulk_write_partial`, exit 1,
     and skips the readback. Rerun it after a fresh `bulk-plan`.
   - **Timing:** run the export soon enough that every row is inside the maximum age at the dry run, and again at
     the execute. The execute re-checks the age itself.
5. Run `export-dry`, then `export-execute` (the same list and age), then `drain-dry` and `drain-execute`, as in
   [Modes and order](#modes-and-order).
6. After the org's drain, run a Neon re-census. Check the list it produces against both the object store and the
   search index. Any hit blocks the next org.

**Open item:** this repository does not confirm that an erase also removes search-index rows created between the
census and the drain. Search-index removal depends on the S3 ObjectRemoved -> search-index predicate-delete path.
The eraser does not delete search-index rows itself. Until that is confirmed, step 6's search-index check is the
control.

## Gates

Every run passes the same gates as the guarded schema release:

- the repository id, `refs/heads/main`, and the exact live main head;
- first attempt only;
- the pinned dispatcher, as both actor and triggering actor;
- the mode's protected environment, with deployments from `main` only: `session-schema-production` for a dry run,
  `session-backlog-execute` for an execute (derived from the mode, never an input);
- green push `ci` and `pg-proof` at the commit;
- inside the protected job, the recorded approval for that environment.

Every execute additionally needs all of the following:

- **Dormant switch:** `BACKLOG_OPS_EXECUTE_ENABLED` in `src/session-ingest/backlog-ops.ts` was `false` until a
  reviewed commit flipped it to `true` for the backlog run; flip it back the same way to make executes dormant again.
  A dry run never needs it.
- **Bound runs:** each one is a successful first attempt of this workflow at the same commit, by the pinned
  dispatcher, of the expected mode, under 24 hours old, with exactly one unexpired receipt artifact.
- **Receipts, checked before any credential is read:**
  - every bound receipt exited 0;
  - the backfill's `sections` are all `complete` (a refresh's: `fences` and `ownership` complete, `revisions`
    `not_run`; a catch-up's: all three complete, `failed` 0 in each, and `revisions_since_ms` equal to the gate's t). A backfill-execute therefore cannot pass while any user is `needs_review`: the backfill leaves that
    section incomplete until the user is resolved, and every later execute stays blocked until then;
  - with `FULL`, the refresh's input fingerprint equals the full run's (`backlog_ops_backfill_stale` otherwise); a
    catch-up as the drain's `BACKFILL` is checked by its t instead (`backlog_ops_bound_backfill_since` otherwise);
  - the export has `failed = 0`, `fence_late = 0` and `orgs.incomplete = 0`.
    When `failed` is not 0, the export receipt's `failed_codes` names the causes (closed codes only, summing to
    `failed`): `store_<code>` for an object-store error, `fence_<cause>` for a user whose S3 fence could not be read,
    `export_proof_mismatch`, `export_lock_lost`, `no_head_parity_unlisted`, `supersede_<cause>`, or `internal`.
    The export retries every object read, list and write of the run (not the lease's acquire or release, and not a
    response body that fails mid-stream) on `transient` (a throttle, 408/429 or 5xx) up to
    `EXPORT_TRANSIENT_ATTEMPTS` (5) times with backoff, and a failed lease renewal likewise, so `store_transient` in
    a receipt means S3 stayed unavailable across all of them. Any other code is never retried. A lost lease
    (`export_lock_lost`) stays a hard stop.
- **The tools' own refusals:**
  - the export refuses while the v2 claim-sessions reader gate is off (`export_claim_sessions_gate_off`);
  - the drain refuses beside a live lease at `96bulls/.drain/lock.json`, and writes nothing for an org without a
    fence-authority marker.

Dispatches share the concurrency group `guarded-session-schema-production` with every other guarded production
operator (the schema apply, the generation overlap/rebind, the 058000 index prebuild, owner-buffered parity and
admission renewal), so a backfill or export never reads the owner database mid-apply or mid-rebind, and one backlog
operation runs at a time. The cost: a running backlog operation (a drain slice can take up to the 355-minute job limit) holds that
group, so a schema apply or rebind queues behind it. Use `max_objects` to keep drain slices short when one is due.

## Credentials

The **database** login is the environment secret `SUPABASE_MIGRATION_OWNER_URL`, the same one the schema release
uses. It is passed only to the backfill, export, marker, `presence-dry` and `admission-quiet-dry` modes; the drain
needs no database. It is checked
against the pinned release connection and handed to the tool in one normal form (`sslmode=verify-full`). The tools
pin TLS to the Supabase CA themselves. The URL reaches the tool only on its stdin pipe, as `{"dbUrl": …}` (for
`presence-dry`, `{"dbUrl": …, "session": …}`). Every tool runs every page in a READ ONLY transaction.

**AWS** access is a GitHub OIDC token, exchanged inside the credential step for a role session through STS
`AssumeRoleWithWebIdentity`, for at most 6 hours; the step refuses before the tool starts unless the session has at
least 5 hours left. Dry modes use the read-only role and executes use the writer role. The session lives only in the
tool's environment.

The credential step is the only step given the database secret or the role session, and the only one that requests
the OIDC token. It is **not** the only step that could request one: GitHub exposes `ACTIONS_ID_TOKEN_REQUEST_*` to
every step of a job with `id-token: write`. So only the operate job has `id-token: write`, its actions are
`actions/checkout` and `actions/download-artifact` (GitHub's own) plus the third-party `oven-sh/setup-bun`, which is
pinned to a full commit SHA (v2.2.0) rather than a mutable tag. The separation that matters is in IAM: the write role trusts only the `session-backlog-execute` environment's subject, which no other job uses.

Both environments' protected variables pin the target (set the same five on each): `BACKLOG_OPS_BUCKET`, `BACKLOG_OPS_REGION`,
`BACKLOG_OPS_KMS_KEY_ARN` (a key ARN, `key/<uuid>` or `key/mrk-<id>`, not an alias), `BACKLOG_OPS_DRY_ROLE_ARN` and `BACKLOG_OPS_EXECUTE_ROLE_ARN`.
They are shape-checked: the key must be in the region, and both roles must be in the key's account and distinct.

### The relocated upload ledger

After the ledger moves to its own bucket ([ledger-relocation.md](ledger-relocation.md)), set two more protected
variables on both environments: `BACKLOG_OPS_LEDGER_BUCKET` (the edge's `INGEST_LEDGER_BUCKET`) and
`BACKLOG_OPS_LEDGER_REGION` (its region). Set both or neither: one alone refuses (`backlog_ops_target_ledger_bucket`,
`backlog_ops_target_ledger_region`) before any credential, and so does a ledger bucket equal to `BACKLOG_OPS_BUCKET`.
The credential step hands them to the backfill and the drain as `INGEST_LEDGER_BUCKET` / `INGEST_LEDGER_REGION`. Those
tools then write the ledger's own keys (ownership stubs, revision shards, re-arm markers) to that bucket. They send no
encryption header there, so the bucket's SSE-S3 default applies. They keep the fences, the staged batches, their
markers, the layout and the lease in `BACKLOG_OPS_BUCKET`. Before the first write they refuse unless
`BACKLOG_OPS_BUCKET`'s marker names exactly that ledger bucket (`ledger_home_mismatch`: a variable pointing at another
environment's ledger refuses here) and the ledger bucket's own marker names it (`ledger_home_missing`,
`ledger_home_moved`), and they check again before a ledger write once a minute has passed since the last good check
(a refusal then stops the run at its next boundary with that code, a failed receipt: the drain before its next batch
group, after releasing its lease, logging `drain_lease_release_failed` if that release fails; the backfill before its
next SQL page, slot window or org read, or after its current merge pass). The
export touches no ledger key and does not take them.

What a refusal mid-run looks like:
- The page or merge pass in flight finishes first. Its remaining ledger writes are refused by the guard without a
  request, but the backfill's store retry may still try each of them up to 5 times with backoff (the ledger library
  can report the refusal under a retryable store code), so the stop can take that long, writing nothing.
- The drain's failed stdout line is `{"refused": "<code>"}`, plus `"lease_release": "drain_lease_release_failed"` when
  its lease release also failed (one stderr line says the same). The lease then runs out its 15-minute TTL, and a
  following drain or export waits for it.
- A drain that completes but cannot release its lease still exits 0. Its summary carries
  `"lease_release": "drain_lease_release_failed"` (and the stderr line), and the lease is held until its TTL, so the
  next dispatch within those 15 minutes refuses with `drain_locked`.

**Set them as environment variables only.** `vars.*` falls back to a repository or organisation variable of the same
name when the environment has none, and the workflow cannot tell the scopes apart. So never define
`BACKLOG_OPS_LEDGER_*` at repository or organisation scope: define them on both `session-schema-production` and
`session-backlog-execute`. What still holds if one leaks in: one variable without the other refuses
(`backlog_ops_target_ledger_*`); a bucket that is not the one `BACKLOG_OPS_BUCKET`'s marker names refuses
(`ledger_home_mismatch`) before any write; and an execute refuses unless its bound dry run (and, for the drain, its
bound backfills) recorded the same ledger target (`backlog_ops_bound_<kind>_ledger`).

The backfill and the drain (and the export, which never reads the marker, so for it the variable does nothing) run with
`INGEST_LEDGER_HOME_GUARD=on`, always: the credential step adds it to the tool's environment in code (the step's own
environment never reaches the tool). So a backfill or drain dispatched before these variables are set, once the
relocation has written "moved" into `BACKLOG_OPS_BUCKET`'s marker, refuses with `ledger_home_moved` instead of writing a
stale copy. Every backfill mode runs the ownership section (a refresh runs fences and ownership), so every backfill
and drain dispatch checks the marker.

Receipts are counts only. Every leaf is a number, a boolean or a short lowercase code; any other string, such as an
id, a key or a URL, refuses the receipt. They are kept for 30 days as the `backlog-ops-receipt` artifact. Each also
records `ledger`: `none`, or `ledger_<32 hex>` (a hash of the ledger bucket and region a backfill or drain was given;
never the name, since receipts are echoed to this public repository's logs). A backfill or drain execute refuses unless
the backfill and drain receipts it binds recorded the same value. A receipt from before the field reads as `none`, so
a dry run (or backfill) made before this check existed binds only an execute with no ledger bucket: once
`BACKLOG_OPS_LEDGER_*` are set, re-run the dry runs and backfills an execute will bind. The field also changes every
receipt with the variables unset (`"ledger": "none"`), and with the guard on the tools also re-read the marker during
a run, so the unset path is not byte-identical to before; it behaves the same.
The hash is a plain SHA-256 of a fixed tag, the bucket name and the region, truncated, and deliberately unsalted (a
salt would be one more secret to hold and rotate). It hides the name from a casual reader of the logs but does not
protect it from anyone who can guess it: a guessed name and region can be confirmed against a receipt. Treat the
ledger bucket's name as discoverable, as bucket names are generally; nothing relies on it being secret.

## Drain verification and recovery (verify-dry, verify_after, rematerialize)

The drain's record-level proof is `verifyDrainMaterialization` (`src/session-ingest/drain-materialization.ts`). For
one org it judges every record the backlog owes against the canonical layout and the revision index:

- the bytes of each expected record;
- index winners beyond the backlog;
- excluded lines (erased, not kept, not live, pre-reset), which must not be canonical;
- every canonical line of every touched session.

It reports counts per failure kind (`missing`, `mismatch`, `unexpected`, `erased_present`, `undrained`,
`unreadable`, and others) and never a key, an org id or content. The drain tool runs it in two ways, and the workflow
exposes both.

**`verify-dry`** is a dry-only mode. There is no `verify-execute`: it refuses with `backlog_ops_verify_dry_only`
before anything else, even while executes are dormant.

- **Where it runs.** It runs `scripts/buffered-drain.ts --verify` over the run's org scope (every org when unscoped).
  It uses the dry environment and the dry role, with the same S3 reads as `drain-dry`: list, get and `kms:Decrypt`,
  including the revision index in the relocated ledger bucket when `BACKLOG_OPS_LEDGER_*` is set.
- **What it does not get.** It gets no KMS key, no database, no budget and no bound runs. It refuses `max_objects`,
  `rematerialize`, `verify_after` and a confirmation.
- **Writes.** The tool refuses every write in code.
- **No baseline.** It has no pre-drain baseline, so a canonical line the backlog does not account for fails the
  proof (fail closed).
- **Its receipt** is the tool's counts-only summary: `{"mode": "verify", "verify": {"ok", "orgs", "orgs_failed",
  "exact", …, "counts": {…}}}`. The run exits 1 when `ok` is false.
- **When to use it.** Use it before a drain, to see what a past drain left (an old false success shows as `missing`).
  Use it after one, as an independent check.

**`verify_after`** is an input: empty, or exactly `on`. It applies to `drain-execute` only and is refused with
`max_objects` (`backlog_ops_verify_after`), because a bounded drain leaves stages undrained.

- **What it does.** It passes `--verify-after`. The drain snapshots each org's canonical lines before it starts,
  holds them in memory only (they are customer content, never written anywhere), drains, and then runs the proof
  against that snapshot. Lines that were already canonical are preserved rather than judged.
- **Unreadable baseline.** An unreadable baseline refuses before the drain writes anything.
- **Confirmation and receipt.** The confirmation must end with `VERIFY_AFTER`. The receipt adds `"verify_after":
  true` and `"verified"`, which is true only when the summary's `verify.ok` is. A refused run, a missing proof or a
  failed one gives `"verified": false`, and the run exits 1.
- **Not bound to the DRY.** A `drain-dry` cannot verify after; `verify-dry` is the read-only check.
- **Off.** With it off, the argv, the receipt and the confirmation are byte-identical to before.

**`rematerialize`** is an input: empty, or exactly `on`. It applies to the drain modes only.

- **What it is for.** It passes `--rematerialize`, the recovery from a drain that ran before materialization: one
  that marked a stage `drained` while writing no canonical bytes.
- **What it does.** Stages whose `drained` marker predates materialization are drained again, and only lines the
  canonical session does not hold are written. Erasures are honoured as in any drain.
- **Binding.** A `drain-execute`'s confirmation must end with `REMATERIALIZE`, and its bound `drain-dry` must have
  recorded the same setting (`backlog_ops_bound_dry_rematerialize`).
- **Receipt.** The receipt records `"rematerialize": true` only when it is on.
- **When to use it.** It is needed only where a drain ran on a build without materialization. Check first with
  `verify-dry` (`missing` > 0 with the stages already drained).

## Admission quiet (admission-quiet-dry)

**Purpose.** A **point-in-time quiet observation** of a scope of 1 to 64 orgs after its ingest-admission stop, before
the catch-up of the direct-S3 chain (step 2 of the two-phase cutover). It automates the manual queue-drained check;
the cohort runner dispatches it through this workflow. It writes nothing anywhere and binds no run of this workflow.
The tool is `scripts/admission-quiet.ts` (`src/session-ingest/admission-quiet.ts`); the stop checks are
`src/session-ingest/admission-stop.ts`.

**What it is not.** It is not a cutover fence. No finite set of snapshots can prove that a writer on an older Worker
version has finished, and this mode does not fence pre-stop writers. The durable producer fence is the per-org
fence-authority marker that the chain writes next (`marker-dry` and `marker-execute`), together with
`marker-execute`'s own attestations. A PASS means "quiet was observed over the window" and nothing more; the runner
must treat it that way and must not read it as "drained forever". The receipt says so: `gate: "quiet_observation"`,
and a `guarantee` naming what was observed (below).

**Inputs.** The `admission-quiet-dry` mode, the exact `main` sha, no `confirmation`, and:

- `stop_deploy_run` (required): the id of the `deploy-private-ingest-worker` run that stopped admission. It is a run
  id, digits only; a typed time is refused (`backlog_ops_stop_deploy_run`). There is no input for the stop time.
- `quiet_seconds` (optional): the minimum seconds between the end of SQL 1 and the start of SQL 2, 300 to 1800,
  digits only; empty means 600 (`backlog_ops_quiet_seconds` otherwise).

`BACKLOG_OPS_ORGS` is required and must name 1 to 64 orgs (`backlog_ops_admission_scope` when unscoped). It runs in the
dry environment `session-schema-production` with the dry role, with the same database login and read-only setup as
`presence-dry`: `default_transaction_read_only=on` on the connection and every read in a `REPEATABLE READ READ ONLY`
transaction that checks `SHOW transaction_read_only` and always rolls back. All gates above apply unchanged. Both
inputs are refused on every other mode.

**Prerequisite: a read-only Cloudflare token.** The environment **secret** `BACKLOG_OPS_CLOUDFLARE_READ_TOKEN` on
`session-schema-production`, a Cloudflare API token limited to Workers Scripts: Read on the ingest Worker's account.
Without it every run refuses (`backlog_ops_stop_live_token`). `marker-execute` needs the same secret on
`session-backlog-execute` ([the live stop binding](#the-live-stop-binding-marker-execute)). The workflow passes it, and the job's `GITHUB_TOKEN`
(`actions: read`), to the credential step for this mode only; neither reaches the tool. Creating the token and the
secret is a credential change that needs Khaliq's explicit OK; this repository only reads it.

**stop_at.** The gate reads the stop deploy from the GitHub API and refuses (`backlog_ops_gate_stop_run`) unless it is
a run of `.github/workflows/deploy-private-ingest-worker.yml` on `main`, dispatched by a pinned dispatcher, completed
with success, under 24 hours old, and named `private-ingest deploy <its head sha>` (a deploy, never a plan). It must hold
exactly one unexpired `private-ingest-readback` artifact (`backlog_ops_gate_stop_artifact`). A rerun attempt is
accepted. The gate writes the run's `created_at`, `updated_at` and head sha as the recheck step's outputs
`stop_run_created_ms`, `stop_run_updated_ms` and `stop_run_sha`; the workflow downloads the readback to
`$RUNNER_TEMP/backlog-ops-bound/stop`. Before any credential is read, the credential step takes **stop_at** from the
readback's `createdOn`: the creation time of the deployment whose single version took all traffic, written by
`scripts/private-ingest-ci.ts readback` (status `PRIVATE_INGEST_LIVE_READBACK_PASS`). It also keeps the readback's
`deploymentId` and `versionId`. It refuses unless:

- the readback's `sourceCommit` is the run's head sha (`backlog_ops_stop_readback_commit`);
- `createdOn` is at or after the run's `created_at`, at or before the readback's own `at`, and `at` is within the
  run's `updated_at` second (GitHub's run times are whole seconds; `backlog_ops_stop_readback_window`). A deploy that
  created no new deployment (its live deployment is older than the run) is refused: bind the deploy that did;
- the file is there and well formed, with UUID `deploymentId` and `versionId` (`backlog_ops_stop_readback`).

**The stop covers the scope and stays in force.** No deploy artifact can prove which orgs a deploy stopped: the plan
redacts the stop list to a count, and the readback records only a hash of the whole profile, which this workflow
cannot recompute (it holds neither the profile's protected variables nor the full stop list). A per-org digest in a
public artifact would let anyone holding an org id test whether it is stopped. So right before the tool starts, and
again after the tool exits (after LIST 3), the credential step:

- reads the live ingest Worker through the readback's own read-only path (its current deployment, which must have one
  version at 100%, and that version's bindings) and refuses unless the deployment and version are still the
  readback's (`backlog_ops_stop_superseded`) and its plain-text `INGEST_HTTP_ADMISSION_STOPPED_ORGS` names every
  scoped org (`backlog_ops_stop_scope`). `INGEST_HTTP_ADMISSION_STOPPED_BY_MARKER` does not count: the markers come
  after the catch-up this proof gates. A failed or misshapen read refuses (`backlog_ops_stop_live_read`,
  `backlog_ops_stop_live_shape`);
- lists the deploy workflow's runs created at or after the stop run and refuses when any later deploy (by run-name)
  succeeded or has not finished (`backlog_ops_stop_later_deploy`; more than 100 runs refuses
  `backlog_ops_stop_runs_truncated`). The gate checks the same at dispatch. A later failed or cancelled deploy is
  left to the live check: if it changed the Worker, the version moved.

`deploy-private-ingest-worker` runs in its own concurrency group (`private-ingest-production`), so nothing
serialises it with this workflow; these checks do. A failure before the tool refuses the run with no receipt. A failure
after the tool is bound into the receipt (`stop_in_force: false`, `stop_refused: <code>`) and fails the run. When the
cohort runner deploys the next cohort's stop, the earlier cohort's quiet proof must bind that newer deploy (its stop
list must still name the earlier orgs).

**Reads.** The tool observes in this order: **SQL 1** at T0 = max(now, stop_at + 60 s), **LIST 1**, the quiet window,
**SQL 2**, **LIST 2**, **SQL 3**, **LIST 3**. SQL 2 starts no earlier than `quiet_seconds` after SQL 1's snapshot
**completed**. The tool records each SQL read's start (after its connect) and end and the measured gap (`gap_ms`), and
refuses a gap under `quiet_seconds` (`admission_quiet_gap_short`), so a slow connect or read never shortens the
window. All three SQL reads are the same full read. Each opens its own connection (30 s connect bound,
`admission_quiet_connect_timeout`; none is held across the window) and runs one transaction with a 45 s
`statement_timeout` and a 5 s `lock_timeout`: the snapshot's `now()`, then per-org aggregates over
`sessions.ingest_batches`, `ingest_claim_attempts`, `ingest_buffer_outbox` and `ingest_stage_intents`, each org's rows
by an org-leading index. Each LIST covers every scoped org's **admission inbox** (`96bulls/.admission-inbox/<org>/` in
the transcripts bucket, `pendingAdmissions` in `async-admission.ts`) with the dry role. Async admission puts a request
in the S3 inbox before any SQL claim, so SQL alone cannot see it. Every untombstoned attempt object counts, at any age:
there is no clock comparison, so an object stamped ahead of the runner's clock still counts. This needs
`s3:ListBucket` on the transcripts bucket for that prefix, which the read role already has (`marker-dry` lists the same
prefix). A listing error refuses the run, never skips it (`admission_quiet_inbox_unauthorized` when the role cannot
list, `admission_quiet_inbox_<code>` otherwise).

**Direct-path attempts.** A direct upload becomes the same kind of attempt object (`promoteUpload` in
`upload-admission.ts` hands it to `enqueueAdmission`). With the S3 ledger's `fenceAuthority: "required"` and the
await-authority deferral, an org with no fence-authority marker yet defers every claim before anything is written, and
its bytes wait in the inbox. Counted as pending, they deadlock the chain: quiet waits for the marker, and the marker
waits for quiet. A status object's pointer proves only where an attempt came from, not that nothing can claim it, so
**by default every pending attempt counts**, direct-path ones included, exactly as before.

Direct-path attempts are credited only on a **direct-fence attestation** beside `dbUrl` on stdin
(`directFenceAttestation`, checked by `checkDirectFenceAttestation`). It must be built by the caller from a read-back
of the deployment's configuration, never typed. It names the deployment (id and sha256 digest), exactly the run's
orgs, its read time (at most 15 minutes old when the run starts), and every claimer role (`admission`, `replay`,
`shepherd`: exactly three entries, one per role, none combined, repeated or unknown), each on the S3 ledger with `fence_authority: "required"` and `await_authority: true`. Each problem
refuses with its own code: `admission_quiet_attest_shape`, `_claimers`, `_sql` (every claimer on SQL), `_mixed` (some
on SQL), `_unfenced`, `_scope` and `_stale`. With a valid attestation, each LIST also reads the org's fence-authority
marker and the deployment-wide one; either present fails the org (`fence_marker_present`). An attempt is then
direct-path only when a `handed_off` upload status object in its **own workspace** names exactly its key, and that key
carries the status's receipt (`r=`) and received time (`a=`). The status sits in the user's directory and the attempt
in the user-and-origin machine directory, so their `m=` segments differ by design. An inconsistent or invalid status
fails the org (`inbox_direct_unlinked`); a consistent status naming another, finished attempt is neutral. Status
objects are listed after the attempts, per workspace with a pending attempt, only those modified no earlier than one
hour before that workspace's own oldest pending attempt. Each is at most 4 KiB (`admission_quiet_status_too_large`), read
incrementally and cancelled at the first byte past it. At most 20,000 pending keys and 20,000 status keys (across all workspaces, every workspace listed before any read)
are kept per org and LIST (`admission_quiet_pending_cap`, `admission_quiet_status_cap`; an unattested run keeps no key, it only
counts). Eight are read at a time, and the run's budget is checked on every page and read (`admission_quiet_budget`). A store
error refuses (`admission_quiet_status_<code>`, `admission_quiet_marker_<code>`). The reads use the read role's existing
`s3:GetObject` under `96bulls/*`. The summary records the attested deployment (`direct_fence`: `deployment_id`, the
digest in two halves `deployment_digest_a`/`_b`, `read_at_ms`, `claimers`).

**Marker handoff.** marker-execute's credential step (`checkMarkerQuietReceipt`) first holds the quiet's guarantee to
the closed set (`backlog_ops_bound_quiet_guarantee_missing`, `_guarantee_unknown`) and to its direct-path counts: every
`inbox_direct_r*` (per org and total) a non-negative integer (`backlog_ops_bound_quiet_direct_counts`), a positive one
only under `observed_quiet_direct_waiting` (`_direct_downgraded`), which needs one (`_direct_empty`); and when any
direct field is present, rows for exactly `org_1`..`org_N` (N the declared org count: `_direct_rows`), for each round
the per-org values sum exactly to the total (`_direct_total_missing`, `_direct_sum`), each row's own guarantee in the
closed set and agreeing with its counts, direct_waiting iff one is positive (`_row_guarantee`), and the run's guarantee
exactly the rows' weakest (`_row_combination`). A legacy receipt with no direct field passes. The runner mirrors this check exactly before any intent. It then refuses a quiet that passed as
`observed_quiet_direct_waiting` unless its summary carries the attestation (`backlog_ops_bound_quiet_direct_unattested`)
and the live deployment, read back right before the write, is given (`backlog_ops_bound_quiet_direct_no_readback`) and
equal to it (`backlog_ops_bound_quiet_direct_drift`). The runner (`scripts/ops/direct-s3-empty-cohort.sh`) requires the
attestation in such a quiet's summary and refuses marker-execute after one.

**Gap: no trusted attestation source is wired.** Nothing in this workflow builds the attestation or reads back the live
deployment. `backlog-ops.ts` passes only `dbUrl` to the tool, and no caller passes a deployment to
`checkMarkerQuietReceipt`. So in production quiet counts direct-path attempts as it always did, and a direct-waiting
quiet could never reach a marker. Closing the deadlock needs a read-back of the claimers' deployed configuration
(hosted upload Lambda and self-host consumers: ledger, `fenceAuthority`, await-authority, version digest), built by
the protected job and passed both to the tool and to the marker step. Until then, the operator path is the one used on
2026-12-22: the marker written by hand on an explicit owner decision.

**What the order covers.** An async admission is an inbox object first, then a claim in SQL (a claim attempt row, and a
batch row or its claim), and only after its outcome a tombstone. An admission whose inbox object existed before
LIST 2 is either still pending at LIST 2 (counted), or already tombstoned. If tombstoned, its claim committed before
LIST 2, so SQL 3 sees it as a change against SQL 1 and SQL 2. LIST 3 moves the **boundary of the observation to the
end of the run**: anything still pending then fails. An admission whose object appeared after LIST 2 and that was
claimed and tombstoned before LIST 3 is not observed. That is the limit of a point-in-time observation; the stop
checks and the marker are what prevent it. A refused admission that never claimed wrote no SQL and admitted nothing.

**Hold time.** A dispatch holds the `guarded-session-schema-production` concurrency group from the moment it is
queued until the operate job ends. That covers the gate job (about 2 minutes), any wait for the environment's
approval, the operate job's setup (about 1 minute), and the tool step. The tool step takes up to 1 minute of settle,
SQL 1 and LIST 1, `quiet_seconds` (10 minutes by default, 30 at most), SQL 2, LIST 2, SQL 3, LIST 3 and the stop checks: typically `quiet_seconds`
plus 2 to 3 minutes, and at most 50 minutes. Every other guarded operator queues behind it for that long.

**Verdict.** A **finisher** is a batch claimed before stop_at whose commit, outbox row and stage intents all date from
before stop_at + 60 s (the settle window: the stopping version's in-flight requests). A batch is **stale** when it was
claimed before stop_at − 24 h (a fixed cutoff, so the three reads compare), and **recent** otherwise. Commit visibility
is judged by the persisted committed **set** across snapshots (each committed batch's key, state and `committed_at`),
never by comparing `committed_at` (a transaction-start time) with a snapshot time. Per org, PASS only when all of
these hold (the first failing one is the org's `reason`):

| Rule | Field(s) | Fails with |
| --- | --- | --- |
| No batch claimed at or after stop_at (any of the three reads) | `claims_after_stop` = 0 | `claim_after_stop` |
| Every batch committed at or after stop_at was claimed before it | `commits_after_stop` = `inflight_finishers` | `commit_after_stop` |
| No batch claimed before stop_at committed at or after stop_at + 60 s (a resume, not an in-flight finisher) | `late_finishers` = 0 | `finisher_late` |
| No stale batch shows activity after stop_at: a commit, an outbox row or stage intent created after stop_at (any read), or a change in its claim-attempt set across the reads | `stale_active` = 0, `stale_attempts_same` | `stale_batch_active` |
| The committed set is identical in all three reads (a commit visible only after SQL 1 fails, whatever its `committed_at`) | `committed_same` | `commit_after_read1` |
| Attested runs: no fence-authority marker (the org's or the deployment-wide one) at any LIST | `marker_present` = 0 | `fence_marker_present` |
| Attested runs: no inconsistent or invalid status object at any LIST | `inbox_unlinked` = 0 | `inbox_direct_unlinked` |
| No pending admission inbox object at LIST 1, LIST 2 or LIST 3 (in an attested run, credited direct-path attempts are reported as `inbox_direct_r*` instead) | `inbox_r1` = `inbox_r2` = `inbox_r3` = 0 | `inbox_pending` |
| The batch set (key, state, `claimed_at`, `committed_at`) is identical in all three reads | `batches_same` | `batches_moved` |
| The outbox row set (key, `created_at`) is identical in all three reads | `outbox_same` | `outbox_moved` |
| The stage intent set (`stage_token`, `created_at`) is identical in all three reads | `stage_same` | `stage_moved` |
| The claim attempt set (`claim_token`) is identical in all three reads | `attempts_same` | `attempts_moved` |
| No outbox row or stage intent created at or after stop_at, except a finisher's created before stop_at + 60 s (any read) | `activity_after_stop` = 0 | `activity_after_stop` |
| No recent batch is still uncommitted (SQL 3) | `uncommitted_recent` = 0 | `uncommitted_recent` |

The sets are compared as a count plus a sum of 64-bit hashes of each row's identity, which catches a row deleted and
re-inserted between the reads at an equal count. The hashes are compared in the tool and never emitted. A stale
uncommitted batch with no activity is reported (`stale_uncommitted`) and never fails. `commits_after_read1` is the
growth of the committed count after SQL 1, for the reader; the rule is the set. `last_activity_ms` is the latest
claim, commit, outbox or stage time seen. The run's verdict is `pass` only when every org passes.

**What a PASS observed (`guarantee`).** Per org, and for the run (the weakest org's):

- `observed_quiet`: no finisher and no stale uncommitted batch was seen.
- `observed_quiet_settle`: finishers were seen, all inside the settle window. Claim attempts carry no creation time
  (`ingest_claim_attempts` has none), and the resume path adds an attempt without moving the batch's `claimed_at`. So a
  resume after stop_at that started and finished inside those 60 s, and was visible by SQL 1, looks exactly like an
  in-flight finisher.
- `observed_quiet_with_stale`: stale uncommitted batches were present, inactive while observed.
- `observed_quiet_direct_waiting`: attested runs only. Direct-path attempts were pending (`inbox_direct_r*` above 0),
  waiting for the marker. Quiet was observed for every other path; the marker that follows releases them, and
  marker-execute re-checks the attested deployment first. This is the weakest.

`finishers_multi_attempt` counts finisher batches with more than one claim attempt, for the reader. It does not fail
the org, because a retry before the stop looks the same.

**Receipt.** The usual counts-only receipt, with `stop_deploy_run` (the bound deploy's run id) beside `run`, and
`stop_in_force` (and `stop_refused` when false), and `gate: "quiet_observation"` (also on a refused run). Its summary
is `{mode: "dry_run", gate: "quiet_observation", verdict: "pass"|"fail", guarantee: "observed_quiet"|
"observed_quiet_settle"|"observed_quiet_with_stale"|"observed_quiet_direct_waiting", stop_at, settle_ms, quiet_seconds, read1_start, read1_end,
read2_start, read2_end, read3_start, read3_end, gap_ms, orgs, org_results: {org_1..org_n}, totals}`, with times in
epoch ms. Each `org_<i>` is the i-th org of the sorted scope and carries `verdict`, `reason`, `guarantee` and the
fields above. `totals` sums them and adds `orgs_pass`, `orgs_fail` and the latest `last_activity_ms`. No org id, key,
URL, fingerprint or Cloudflare id is ever in the receipt or a log line. The verdict is lowercase because receipts
admit only lowercase codes. The run is green (exit 0) only on `verdict: "pass"` with `stop_in_force: true`; a fail, a
refusal or a missing verdict exits 1. A runner reads a green run as "quiet observed", not "drained forever", and goes
on to the catch-up and then the marker, which is the fence. Nothing binds an admission-quiet receipt yet
(`backlog_ops_bound_admission_receipt`): the catch-up still runs on the operator's or runner's reading of it.

## Session presence (presence-dry)

**Purpose.** Support diagnosis of ONE session whose dashboard shows "No conversation recorded yet": it counts how
far the session's rows got through ingest, the owner buffer, custody and publication. It reads the owner database
only, in one `REPEATABLE READ READ ONLY` transaction that always ends in `ROLLBACK`. It writes nothing, reads no S3
object and binds no other run. The tool is `scripts/session-presence.ts` (`src/session-ingest/session-presence.ts`).

**Inputs.** The `presence-dry` mode, the exact `main` sha, no `confirmation`, and no bound run ids. It runs in the dry
environment `session-schema-production` with the dry (read-only) AWS role, which it does not use (it reads no S3).
The **database** login is `SUPABASE_MIGRATION_OWNER_URL`, the migration owner, not a read-only database role. The
run is read-only only because the tool's connection sets `default_transaction_read_only=on` (beside the owner
config's `idle_in_transaction_session_timeout`) and every count runs in a `REPEATABLE READ READ ONLY` transaction
that checks `SHOW transaction_read_only` and always rolls back. All gates above apply unchanged. `BACKLOG_OPS_ORGS`,
if set, scopes every count to those orgs (receipt `scope` `orgs_<n>`, else `all`).

**Scope it where you can.** Unscoped runs (no `BACKLOG_OPS_ORGS`) are allowed, but most counts are then sequential
scans of large tenant-first tables (ownership, claim sessions, lazy slots, revisions, heads, generations and
`session_index`) on the production primary. Set `BACKLOG_OPS_ORGS` to the session's org whenever you know it, so the
counts use their org-leading indexes.

**Time bounds.** Each statement has a 60 s `statement_timeout` and a 5 s `lock_timeout` (a count that waits on DDL
refuses the run with `sqlstate_55p03`). The whole transaction has a 180 s budget (`--total-budget-ms 180000`). The
final generation marker read keeps a reserve equal to the statement timeout: the counts and the distinct-org check
share the budget minus the statement timeout (120 s), and the final marker keeps up to the full 60 s statement
timeout, so a count cut short by the budget still leaves the marker observable. No statement starts with less than
1 s of its share left, and each statement's timeout is lowered to what is left of its share, so the
`REPEATABLE READ` snapshot is held for about 3 minutes at most. Both values are fixed in the workflow's argv
(`BACKLOG_OPS_PRESENCE_TIMEOUT`).

**The session id is a secret.** The owner sets the environment **secret** `SESSION_PRESENCE_SESSION` on
`session-schema-production` immediately before the dispatch and **removes it immediately after** the run. The value
is one lowercase UUID or a `[A-Za-z0-9_-]{8,128}` token. The workflow passes it only to the credential step and only
for `presence-dry`. That step hands it to the tool on its stdin pipe beside the database URL. It never goes into argv,
a log line or the receipt. The tool's own refusals pass through only as `session_presence_*`, `backlog_ops_*` or
`sqlstate_<code>`; any other error is `internal_error`. The refusals are fixed codes and never contain the value:

- `backlog_ops_presence_session_missing`: the secret is unset or empty.
- `backlog_ops_presence_session_invalid`: any other shape.
- `backlog_ops_presence_session_unexpected`: another mode saw the secret non-empty, so remove it after the run.
  This is defense in depth: the workflow expression already blanks the secret for every other mode, so it fires only
  if that expression is changed or bypassed.
- `backlog_ops_presence_dry_only`: the dispatch named `presence-execute`, or an execute path reached the presence
  tool.
- `backlog_ops_bound_presence_receipt`: a presence receipt was bound as a dry, backfill or export run.

**Receipt.** Every value is a count, `null` when that count hit the 60 s statement timeout or the 180 s budget, or a
fixed code. There are no ids, keys, URLs, digests or content. With `BACKLOG_OPS_ORGS` unset, most counts scan their
table (the tables are keyed tenant-first). Each one is bounded by the timeout and the budget.

| Field | Counts |
| --- | --- |
| `ownership` | `ingest_session_ownership` rows naming the session (1 is normal) |
| `claims` | accepted upload claims (`ingest_claim_attempts`) whose records name the session |
| `claim_sessions` | `ingest_claim_sessions` rows (the v2 reader's session index, written only once its policy enables writes) |
| `buffered_stages` | owner-buffered stage rows of those claims that the buffered reader could serve. This is an upper bound, because the reader's runtime gates are not evaluated |
| `outbox`, `outbox_buffered` | publication outbox rows of those batches, in any state and still `buffered` |
| `lazy_slots` | `ingest_lazy_native_slots` currently owned by the session |
| `revisions` | `ingest_record_revisions` of the session |
| `heads`, `published_heads` | `ingest_publication_heads` rows, and the published ones (`live` or carrying a current pointer) |
| `dispositions` | `heads_building`, `heads_live`, `heads_retired`: heads per state (the fixed `state` enum) |
| `published_objects` | live objects of live publication generations |
| `canonical_pointers`, `canonical_pointers_live` | `session_index` pointers the read API looks for first, and the undeleted ones |
| `generation_stable` | whether the publication marker (heads and canonical pointers of the session) was identical when read first and last. This is a snapshot / pooler-consistency check, not a change detector: two reads in one `REPEATABLE READ` transaction see the same snapshot, so they can differ only if the pooler did not hold the transaction on one backend. A publish during the run does not change it |
| `complete`, `incomplete_reason` | `true` and `none`, or `false` with one of the codes below |

**`incomplete_reason` codes.** When more than one applies, the first in this list is reported. The counts are still
emitted.

1. `generation_unobserved`: a marker read timed out, or the budget ran out before the last one.
2. `generation_unstable`: the first and last marker reads differed, so the counts did not come from one snapshot
   (the pooler did not hold the transaction on one backend). Rerun; do not read the counts.
3. `multi_ownership`: more than one ownership row, or the session id appears under more than one org in the tables
   counted. Read the counts with care, because they span every owner. Scope with `BACKLOG_OPS_ORGS` to split them.
4. `count_timeout`: a count or the distinct-org check hit the 60 s statement timeout, so it is `null` or unobserved.
5. `budget_exhausted`: the counts' share of the 180 s budget (the budget minus the statement timeout) ran out, so a
   count or the distinct-org check was skipped or cut short, and those counts are `null`.
   Scope the run with `BACKLOG_OPS_ORGS`.

**Reading it against "No conversation recorded yet":**

| Shape | Meaning |
| --- | --- |
| everything 0 | Nothing arrived for this session id, or it arrived under another org (check `BACKLOG_OPS_ORGS`) or another id. Look at the uploader. |
| `ownership` 1, `claims` > 0, `buffered_stages` > 0, `published_heads` 0 | An unpublished buffered stage: accepted and buffered, never published. The page can show it only through the owner-buffered reader (flag, allowlist and admission), and after that only through the drain. |
| `buffered_stages` 0, `outbox` > 0, `outbox_buffered` 0, `published_heads` 0 | The buffer left the outbox without a publication. Check the drain and publisher receipts. |
| `published_heads` > 0, `canonical_pointers_live` 0 | Published, but there is no live canonical pointer for the read API. Check the index step, or a tombstone if `canonical_pointers` > 0. |
| `canonical_pointers_live` > 0 | The data is published and indexed. Look at the read path and access (org, workspace, user), not ingest. |
| `heads_retired` > 0 and no live head | The session's publication was retired (deleted or reset). |

## IAM

The provider, both roles, the two key statements and the five variables on `session-schema-production` were applied
by hand with Khaliq's OK on 2026-11-13 at 17:49Z. **The write role's trust and the `session-backlog-execute`
environment are not done yet** (see "Still to apply" below). The two key statements are reverted by the next
`aws-sessions-prod` stack deploy until the backlog-ops key phase (`transcriptStore.backlogOpsRoles`) lands and is
set in the stage inputs; until then, re-add them after any stack deploy.

The provider and both roles can be declared in the `aws-sessions-prod` stack by adoption in place
(`transcriptStore.adoptIdentities`, docs/aws-stage.md "Adopt identities"); the capture and the deploy refuse unless
a read-only live diff shows the declaration equals what is live.

No existing principal covers the drain's writes: the transcripts key policy grants key use only to named principals,
and the srv-writer and writer policies are prefix-scoped. So the workflow needs, in the sessions-prod account:

1. **An OIDC provider** for `https://token.actions.githubusercontent.com`, audience `sts.amazonaws.com`.
2. **`96bulls-aws-sessions-prod-backlog-ops-read`**, trusted only for
   `token.actions.githubusercontent.com:sub` =
   `repo:AgentWorkforce@252050005/relayhistory-pipeline@1437714333:environment:session-schema-production`
   (the repository's immutable-id subject, from `gh api repos/AgentWorkforce/relayhistory-pipeline/actions/oidc/customization/sub`
   on 2026-11-13; the name segment follows the repository's current name, so recheck it after a rename) and `aud` =
   `sts.amazonaws.com`. `MaxSessionDuration` is 6 h. It may only `s3:ListBucket` the transcripts bucket,
   `s3:GetObject` under `96bulls/*`, and `kms:Decrypt` on the transcripts key via `s3.us-east-1.amazonaws.com`.
3. **`96bulls-aws-sessions-prod-backlog-ops-write`**, trusted only for
   `repo:AgentWorkforce@252050005/relayhistory-pipeline@1437714333:environment:session-backlog-execute` (and `aud` =
   `sts.amazonaws.com`), never the schema environment's subject. It may do everything the read role does,
   plus `s3:PutObject` under `96bulls/*` with `s3:x-amz-server-side-encryption = aws:kms` and the transcripts key,
   and `kms:GenerateDataKey` via S3. It gets no `DeleteObject`: the bucket policy's `OnlyTheEraserDeletes` already
   denies it, and nothing in the tools deletes.
4. **Two key-policy statements** on the transcripts key, naming the two roles. The key policy delegates no key use
   to IAM:
   - `BacklogOpsReadDecryptsViaS3`: `kms:Decrypt`;
   - `BacklogOpsWriteEncryptsViaS3`: `kms:GenerateDataKey` and `kms:Decrypt`.

   Both are conditioned on `kms:ViaService` = `s3.us-east-1.amazonaws.com`.

5. **The ledger bucket**, once the ledger is relocated (above). The roles use the same session for both buckets.
   The ledger bucket is in another account, so access is cross-account, and cross-account access needs **both
   sides**: the ledger bucket's bucket policy must grant the two roles, **and** each role's own identity policy must
   allow the same actions on the ledger bucket. Either side alone gets `access_denied`.

   - **Identity side (this repository).** The grants are exactly `backlogOpsLedgerStatements`
     (`stacks/aws/adopt-identities.ts`). Under `<root>/.admission-inbox/*/ledger/*` the read role needs
     `s3:GetObject`, and the write role `s3:GetObject` and `s3:PutObject` with no `s3:x-amz-server-side-encryption`
     condition, since the tools send no encryption header there. Both need `s3:GetObject` on
     `<root>/.ledger/fence-authority/.ledger-home.json`, and `s3:ListBucket` on the bucket with **no condition**. S3
     answers a `GetObject` or `HeadObject` of a missing key with 404 only when the caller holds `s3:ListBucket` for
     that very request, and such a request carries no `s3:prefix`, so a prefix-conditioned List never applies there:
     every missing shard, owner stub or marker would read as a 403 (`access_denied`) and every real run would fail.
     The stack refuses any condition on this List and requires it whenever a ledger `GetObject` or `PutObject` is
     granted. It refuses, whatever its condition, any Deny that could cover `s3:ListBucket` (an Action pattern such
     as `s3:ListBucket`, `s3:List*`, `s3:*` or `*`, or a `NotAction` none of whose entries matches `s3:ListBucket`;
     one naming it or a pattern such as `s3:List*` is exempt) on the ledger bucket (a Resource pattern such as `*`,
     `arn:aws:s3:::*` or one with a policy variable, or any `NotResource`), any malformed Deny, and any Deny Action /
     NotAction entry with a policy variable or a non-ASCII character. Other Denies, such as a protective `s3:DeleteObject` on the ledger keys, pass. The usual
     `Deny s3:*` on `Resource: "*"` with `aws:SecureTransport` = `false` is caught by this: re-scope its Resource to
     exclude the ledger bucket (name the buckets and object ARNs it should cover) rather than removing it. No
     `DeleteObject`: neither tool deletes a ledger key. No KMS grant: the bucket uses SSE-S3. The
     adopted roles' pasted policies (`transcriptStore.adoptIdentities.backlogOpsRoles`) may carry these grants only
     with `backlogOpsRoles.ledgerBucket` = `{ "bucket": "<ledger bucket>", "keyRoot": "96bulls" }` set in the
     private stage inputs; the stack refuses any other statement on that bucket, and without the input it refuses
     every statement on it, exactly as before (docs/aws-stage.md "Adopt identities"). Order: add the grants to the
     live roles (an IAM change: Khaliq's explicit OK), then paste the updated live policies and set the input, so
     the live diff stays clean.
   - **Resource side (not this repository).** The ledger bucket's policy granting the two role ARNs the same actions
     on the same resources lives with that bucket's infrastructure, in its own repository. It must grant
     `s3:ListBucket` on the bucket to these principals **unconditioned** too: cross-account, S3 needs the List
     allowed on both sides before it answers a missing key with 404, so a prefix-conditioned List on the bucket side
     keeps every missing shard, stub and marker a 403 however the roles are set. **Check the live bucket policy
     before the first real run.**
   - **Key names are visible.** With the unconditioned List, both roles can enumerate every key *name* in the ledger
     bucket (`GetObject` and `PutObject` stay key-scoped, so not the contents). That is acceptable only because the
     bucket is dedicated to the ledger ([ledger-relocation.md](ledger-relocation.md)); its owner must keep it that
     way.
   - **Known scope gap: log-commit payloads.** The `GetObject` / `PutObject` pattern
     `<root>/.admission-inbox/*/ledger/*` also matches the log-commit streams' payloads under
     `ledger/log/<stream>/p/`, which hold session records. Once `INGEST_LEDGER_LOG_COMMIT` is used with the relocated
     ledger, both roles could read them and the write role could overwrite them, though neither tool touches them.
     Log-commit is off in production today. Narrowing the grants (to the ledger's `batches/`, `revisions/`,
     `owners/` and `rearm/`) before turning it on there is a code change, not just a policy edit: the validator
     accepts only `<root>/.admission-inbox/*/ledger/*` (`backlogOpsLedgerResources` / `backlogOpsLedgerStatements` in
     `stacks/aws/adopt-identities.ts`), so those must change first.
   - **Precondition: Object Ownership = `BucketOwnerEnforced` (ACLs disabled) on the ledger bucket.** The write role
     puts objects cross-account with no ACL. Under any other ownership setting those objects are owned by the
     roles' account, and the edge, in the bucket's own account, may be unable to read them. Check it before the
     first execute against the ledger bucket (it is also that bucket's infrastructure, not this repository's).

   Both roles also need `s3:GetObject` on the marker key in the transcripts bucket (the forced guard, and the
   Locker-side marker check described above); `96bulls/*` already covers it.

### Applied (2026-11-13)

All three steps below were applied on 2026-11-13 (see the dated note in step 1); they are kept as the reference for
recreating the environment. Re-check them with a readback before an execute, since environment settings live outside
the repo.

1. Create the GitHub environment `session-backlog-execute` with deployments from `main` only (one branch policy,
   `main`, type branch), as on `session-schema-production`. The gate refuses an environment without that branch
   policy. Required reviewers are optional: with the pinned dispatcher (`trustedDispatcher`), the gate accepts an
   environment with only the branch policy and no approval, exactly as on `session-schema-production`. The real
   control is the pinned dispatcher identity plus the write role's IAM trust in this environment's subject.
   (Created 2026-11-13 with the `main` branch policy, the secret and the five variables; the write role's trust was
   narrowed to this subject the same day.)
2. Set on it the environment secret `SUPABASE_MIGRATION_OWNER_URL` (the same value as on `session-schema-production`;
   backfill-execute and export-execute need it) and the same five `BACKLOG_OPS_*` variables.
3. Change the write role's trust to the `session-backlog-execute` subject above (before 2026-11-13 it trusted the
   `session-schema-production` subject, like the read role; narrowed that day, per step 1's note).

Dry runs need none of this and can run now.
