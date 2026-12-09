# Continuous Neon to S3 transcript export (`neon-s3-sync`)

Khaliq's direction (2026-10-31): load all RelayHistory content from Neon into
the sessions-prod transcript bucket continuously, newest sessions first, so the
Supabase pointers (later, once #96/#99 settle) point at real data. Neon stays
the source of truth; the exporter only reads it.

Code: `src/migration/neon-s3-sync/`. Tests: `src/migration/__tests__/neon-s3-sync.test.ts`.

## What it writes

`96bulls/<org>/v1/ws=…/m=…/h=…/d=…/s=…/manifest.json` and `raw/*.ndjson.zst`,
the pipeline's org-prefix layout (`PIPELINE_KEY_PREFIX=96bulls`,
`PIPELINE_ORG_FROM_PREFIX=true`). Chunks are sealed by the pipeline's
`sealRawChunk` (scrub + zstd + create-only put, the metadata AlleyOop's
`chunksAreServerSealed` checks). Manifests are #40/#55's cold-export shape and
pass `parseManifest`, `relayhistoryExportProvenance` and
`readRelayhistoryExport`. One manifest per `(org, workspace, harness, session,
machine)`; the machine of a delivered record is Neon's own
`delivery:md5([workspace, origin])`.

Provenance is self-issued, not a RelayAuth grant: `grant_id=neon-s3-sync`,
`plan_digest=sha256("96bulls-neon-s3-sync/0.1.0\n<org>")`, owner
`migration:neon-s3-sync`. The bucket's IAM is the trust boundary.

A JSON string longer than the scrub bound (262,144 chars; the sealer refuses
it rather than truncating) is cut with an in-band note and counted in the
catalog's `truncated_strings`; the full text stays in Neon. Khaliq accepted
this temporarily (2026-10-31): every cut manifest is in the state file's
`truncations` ledger (and its manifest's catalog in S3), the progress log
reports `truncation_ledger`, and T0 is gated on zero outstanding truncations
(follow-up: raise or chunk the sealer's limit, then re-export those sessions).

## Neon load

- Role `relayhistory_readonly`, direct (unpooled) connection, every session
  `default_transaction_read_only=on`, `statement_timeout=20s`,
  `lock_timeout=2s`, verified at start.
- Keyset pages over existing indexes only; a session under ~2,000 events is one
  statement, larger ones are paged per kind.
- Token bucket on rows and payload bytes (`S3X_ROWS_PER_SEC`,
  `S3X_BYTES_PER_SEC`), multiplied by `S3X_SLOW_FACTOR` inside
  `S3X_SLOW_WINDOWS` (hackathon hours). Pauses 2 min while Neon has more than
  3 non-advisory lock waiters or 25 in total.

## Change detection and erasure (48 h SLA)

Two processes, two keys (Khaliq, 2026-10-31). The exporter is write-only:
it holds the writer key, never the eraser key, and a change becomes a new
object version (the bucket expires noncurrent versions after 1 day).
`neon-s3-erasure` (`src/migration/neon-s3-erasure/`) is the only deleter and
holds only the eraser key ("sessions-prod transcript eraser").

- Exporter: sweeps `session_revisions` every 2 min and the rollups every 30
  min. A changed session is re-read and rewritten after a debounce of 30 min
  plus 0.6 s per event, at most 24 h. Unchanged chunks are reused. Objects the
  new manifest no longer references, and session prefixes the group no longer
  produces, go to the `erasures` queue in the shared state file. Anything it
  references again is cancelled under a per-session lease.
  A session keeps its first exported location (`datePin` in
  `src/migration/neon-s3-sync/export-session.ts`). When Neon's earliest event
  moves earlier after the first export, the manifest stays at its `d=` and
  `started_at` and takes the older lines, instead of forking a second manifest
  at the earlier date. Before this, every such move left two live manifests
  until the erasure job removed the old prefix, and the indexer retried the
  new key as `pointer_move_pending` in the meantime (now for an hour at most:
  past that the indexer keeps the key written last and acknowledges the
  other's events, docs/local-stack.md "two live manifest keys"; the stale
  prefix still needs its erasure). Only a date difference is
  pinned. A machine, workspace, harness or session change still moves the
  session. The pin needs exactly one prior manifest key for the stream (any
  date, from the group's `exported` keys), and that manifest must be readable,
  this exporter's export of this session, record the same raw Neon machine id,
  and carry a `session_uuid`. The manifest keeps that `session_uuid`;
  `catalog.first_activity` is Neon's own earliest time, separate from the pinned
  `started_at`. Under the session lease the exporter reads the manifest again.
  If it was erased or rewritten after the first read, the group fails with
  `date_pin_changed`, and that stream records no key and writes nothing (earlier
  streams of the group may already have flushed chunks; their orphans are
  queued as usual on a later export). It is a contention retry, like
  `prefix_busy`: retried in 2 minutes, no attempt counted, never
  `stuck_with_keys`. The retry resolves the pin again.
  A missing or invalid prior manifest is unpinned. A store read or access
  failure fails the group.
  If two or more prior keys match the stream (a fork made before the pin, or a
  failed run's keys merged into the row), there is no pin: the stream goes to
  the computed date and the other keys take the `stale_prefix` path, exactly as
  before the pin.
- Erasure job, every 10 min:
  - It sweeps the rollups itself, and erases every exported group Neon no
    longer has. A sweep that reads nothing erases nothing.
  - It erases every exported group a deletion fence covers.
  - It drains the queue, deleting **every version by id**
    (ListObjectVersions + DeleteObject?versionId), only under a session prefix
    of the item's own org, with the session leased.
  - It logs `erasure SLA at risk` once the oldest queued item is older than 24 h.
- **Strict inventory: fail closed** (lead ruling C3 on #294; shipped unflagged as
  destructive-operation safety hardening, NOT gated by any Babysitter flag). Since
  #309 the erasure job erases ONLY through the shared strict paged eraser (`eraseStep` / `verifyErased`,
  `src/migration/neon-s3-erasure/eraser.ts`), in both `S3X_OBLIGATIONS` modes:
  - **Bounded traversal, not a refusal.** A run reads at most 10,000 versions /
    100 pages (and its step deadline), then saves a durable checkpoint and stops
    `incomplete`; the next sweep resumes. A large prefix is therefore erased as
    PARTIAL progress across sweeps (no single-listing "> 10k refused" any more).
  - **Initial inventory refusal (no deletes from that page).** A page that is not
    strictly valid is refused before its deletes: `erasure_inventory` (malformed,
    truncated or non-UTF-8 XML; an entry without Key/VersionId/IsLatest; unproven
    pagination: no IsTruncated, missing or mismatched next markers, a repeated
    cursor; a listing body over 16 MiB) or `erasure_foreign_key` (a key outside
    the requested prefix).
  - **Post-delete refusal (deletes MAY already have happened).** A later page's
    refusal, `erasure_inventory_changed`, a failed fresh verification, or a
    DeleteObject error partway: the
    earlier pages' deletes were issued and some or all may have succeeded.
    Pending here is NOT an atomic rollback: deleted versions are gone; the item
    stays pending only because zero is not yet proven.
  - **Semantics (both kinds, both modes):** a refusal is an error for that item
    or group only, and the item is NOT marked done: in EITHER mode a refused
    (e.g. malformed) listing never marks queued work done or removes it, and
    after a later-page or proof refusal the item stays incomplete. The queued
    erasure, tombstone or fence stays pending and is retried. A fenced tombstone
    is found again by the next sweep (every 10 min). A queued item records the
    code in its `error` column and backs off 1, 2, 4 ... minutes, capped at one
    hour (`erasureFailed` in `src/migration/neon-s3-sync/state.ts`), and is
    retried after that. Other items still run. A retry lists afresh; after a
    post-delete refusal it sees only what survived. Completion: OFF marks an item
    done after a healthy fresh strict zero inventory; ON never marks an exporter
    item done under its unattested genesis.
  - **Where the S3 refusal codes appear** (`src/migration/neon-s3-erasure/job.ts`;
    the log strings and counter names are the stable anchors): as `error_code`
    on the job's structured log lines `live listing failed` and `live erasure
    failed`, counted by `liveFenceFailed`, and `erasure failed` with `kind` for
    a queued item, counted by `failed`. The erasure backlog's `failing` count
    is the queued items whose `error` is set. `live erasure failed` can also
    carry an authority error: the per-group `stillFenced` re-check runs inside
    the same step, before that group's deletes. A live pointer whose strict
    proof did not succeed this pass is logged as `live erasure unverified`
    (`error_code` `erasure_verify_pending`, with the primitive's `reason`),
    counted by `unverified`: the session is NOT complete (observability only).
    The full code table is in "E3 erasure: strict eraser (both modes)" below.
  - **Authority failures** are the lines `sweep refused: privacy authority not
    ready` and `fence sweep failed`, counted by `fenceSweepFailed`, and `live
    fence sweep failed`, counted by `liveFenceFailed`. The failing step made
    no S3 call. Earlier steps of the same sweep may still have deleted: live
    erasure runs first, and a later page follows earlier pages' deletes. Fix
    the authority, never the inventory checks.
  - **Required legacy-erasure paging alarms (activation blocker).** Both alarm
    rules route immediately to the sessions on-call pager; a dashboard, email
    or log-only notification is not a substitute. They must be installed and
    canary-delivery proven before the legacy exporter is activated:
    1. `legacy-erasure-requires-supabase-authority`: page on any structured
       `service="neon-s3-erasure"` line with
       `error_code="legacy_erasure_requires_supabase_authority"`.
    2. `legacy-fence-sweep-failed`: page on any structured
       `service="neon-s3-erasure"` metric line with
       `@metric="legacy_fence_sweep_failed_total"` and `value>0`. The same
       line carries the cumulative `legacyFenceFailed` counter and
       `alarm_route="on-call"`; this covers feed failures and per-scope legacy
       erasure failures, including codes other than the authority mismatch.

    The alarms are edge-triggered from each failure event, not only from the
    periodic progress line, so a process exit cannot lose the page. Keep both:
    the exact-code alarm makes a rollback to Neon immediately identifiable,
    while the counter alarm covers every failure in the legacy deletion lane.
  - **Either kind:** a refusal never stops the job. The oldest queued item's
    age drives `erasure SLA at risk` after 24 h.
  - **Operator action** (the lead's ruling, verbatim): "retain the
    obligation/tombstone, investigate the inventory shape, or move to a
    separately reviewed resumable consumer. NO manual done, NO reservation
    clearing, NO disabling the strict checks, NO cap escalation as recovery."
  - **Regression evidence:** `neon-s3-erasure-live.test.ts` ("E3 on the strict
    shared eraser", run in both modes): a small valid inventory erases as before;
    a malformed inventory is refused before any delete and is never marked done; a
    > 10k machine prefix is erased in bounded resumable sweeps (partial progress)
    with its pointer only after a strict proof (`erasure_verify_pending` until
    then); a queued prefix over a malformed inventory stays queued and backed off.
    Eraser-level refusals: `paged-erasure.test.ts`, `strict-inventory-erasure.test.ts`,
    `buffered-version-erasure.test.ts`.
- Accepted gap (#105): record-level changes that do not bump
  `session_revisions` reach S3 only through the exporter's idle 14-day re-read.

### Stale-prefixes-only mode (`--stale-prefixes-only`)

**Approval first.** Running this mode, dry or with `--execute`, needs the
owner's explicit approval in his own words for that run. A relayed approval is
not enough.

A narrow, single pass of the erasure job. It erases only the session prefixes
the exporter queued after a session's date moved. When a session's export
moves from one `d=YYYY/MM/DD` prefix to another, the old prefix is queued as
kind `prefix` with reason `stale_prefix`.

```sh
<credentials JSON> | bun run migration:neon-s3-erasure --stale-prefixes-only --only-identity <sha256> [--only-identity <sha256> ...] [--max <n>]            # dry run
<credentials JSON> | bun run migration:neon-s3-erasure --stale-prefixes-only --only-identity <sha256> [--only-identity <sha256> ...] --execute [--max <n>]
```

**Identity allowlist (`--only-identity`, required).** The pass erases only the
sessions it is told to. Each `--only-identity` names one session identity; give
it once per session, 1 to 100 distinct values, in the dry run and with
`--execute` alike. Every queued stale prefix whose identity is not listed is
skipped (`not_in_identity_allowlist`): it is never leased, read further, erased
or written. A listed entry still meets every guard below unchanged. All the
date-moved prefixes of one session share its identity, so one value makes all of
that session's due stale prefixes eligible.

The identity is the lowercase hex SHA-256 of the UTF-8 string

```text
<org>/<ws>/<m>/<h>/<s>
```

where `<org>` is the entry's org id and `<ws>`, `<m>`, `<h>`, `<s>` are the raw
values of the `ws=`, `m=`, `h=` and `s=` segments of the queued session prefix
`<key root>/<org>/v1/ws=<ws>/m=<m>/h=<h>/d=YYYY/MM/DD/s=<s>/`. The `d=` date is
dropped; the key root and `v1` are not part of it; there is no trailing slash
or newline. Compute it offline:

```sh
printf '%s' '<org>/<ws>/<m>/<h>/<s>' | shasum -a 256          # first field
# or from a queued prefix key, with the code the job uses:
bun -e 'import { staleprefixIdentityHash } from "./src/migration/neon-s3-erasure/job.ts"; console.log(staleprefixIdentityHash(process.argv[1], process.argv[2], process.argv[3]))' <key root> <org> <session prefix>
```

`staleprefixIdentityHash(keyRoot, orgId, key)` returns `undefined` for a key that
is not a session prefix of that org. There is no mode that prints keys.

**Procedure.** Run the dry run first with the exact command. Confirm that its
`start` log line carries `mode: "stale_prefixes_only"`; the full job's `start`
line does not. Confirm that its final `stale prefix pass` line has
`allowlist_eligible_identities` **equal to** `allowlist_size`: every listed
session has at least one prefix eligible now. `eligible` counts prefixes, and
`allowlist_matched_identities` counts listed sessions with any queued entry
(backing-off ones included), so neither of them proves this. If the two
differ, do not execute; find which sessions have no eligible prefix (their
skip reasons) and fix the list or wait. Only then re-run the SAME command with
`--execute` appended.

The dry run's check is weaker than the execute run's: it has no bucket
credentials, so it does not check that the date-moved sibling manifest is live
in the bucket (`sibling_checked: false`). A prefix the dry run counted
eligible can still be skipped at execute (`sibling_manifest_missing`,
`no_live_sibling` if the state changed in between, or `sibling_check_failed`),
so the execute run's `allowlist_eligible_identities` can come out lower. Check
it again on the execute run's final line.

**What it does**

- Reads only the queued entries with kind `prefix` AND reason `stale_prefix`
  that are past their backoff. It takes them in enqueue order and makes one
  pass, then exits. `--once` is implied.
- Skips, before anything else, every entry whose identity is not in the
  `--only-identity` list (`not_in_identity_allowlist`) or cannot be derived
  (`identity_unresolved`).
- Checks each entry inside its session-prefix lease, right before the erase:
  - (a) The old prefix holds none of the org's current exported or pending
    keys.
  - (b) A current exported manifest of the same session exists. It must have
    the same org, `ws`, `m`, `h` and `s`, and differ **only** in the date. Its
    group's last export must have succeeded. It must also be live in the
    bucket right now: its latest version exists and is not a delete marker.
    The last copy of a session is therefore never erased.
- An entry that passes goes through the job's normal per-item path, with
  every protection the full job has:
  - It must still be queued.
  - The lease is renewed before each page.
  - The privacy authority must be ready.
  - The off-mode interlock applies.
  - The strict paged eraser deletes every version by id and needs a fresh
    zero proof before the entry is marked done.
- With `--max <n>` (a positive decimal integer) it stops after `n` successful
  erases. Allowlist skips do not count.
- It stops at the first failed erase: an error, an unresolved, unverified,
  incomplete or refused result, or a refused done claim. It records that
  entry exactly as the full job would (error code, backoff), touches nothing
  after it, and exits non-zero (`stale_prefix_pass_stopped`).
- A state error inside the guard during an `--execute` run (for example the
  state file cannot be read) is recorded as a failure on that entry, with the
  normal error code and backoff, and stops the pass the same way. In a dry run
  the same error ends the run with that error; nothing is written.

**What it does not do**

- It runs no sweep of any kind: no presence, fenced, live-fenced or legacy
  sweep.
- It runs no babysitter retention phase.
- It writes no `erasure_seen` rows and no sweep bookkeeping.
- It never reads or changes any other queued entry (objects, or prefixes with
  other reasons).
- It never releases any lease but its own. A prefix leased by the exporter is
  skipped untouched (`lease_busy`); an unexpired lease of another eraser stops
  an `--execute` run before it starts (see below).
- Without `--execute` it deletes nothing, takes no lease and writes nothing
  to the queue.

**Inputs.** The same stdin credentials and environment as the full job, with
these differences:

- The eraser key is needed only with `--execute`.
- No `retentionDatabaseUrl` is needed.
- The privacy authority database is still required. Its readiness is
  re-checked before every page's deletes.

The mode refuses to start in any of these cases:

- `BABYSITTER_RETENTION_SWEEP` is set to anything other than `off` or unset
  (`stale_prefix_mode_retention_refused`).
- `S3X_OBLIGATIONS` is on (`stale_prefix_mode_requires_obligations_off`).
- Any flag other than `--execute`, `--once`, `--max <n>` and
  `--only-identity <sha256>` is given (`stale_prefix_mode_flag_refused`;
  `--only-identity=<sha256>` is refused this way too).
- `--max` is invalid or repeated (`stale_prefix_max_invalid`).
- No `--only-identity` is given (`stale_prefix_only_identity_required`).
- An `--only-identity` has no value, or its value is not exactly 64 lowercase
  hex characters (`stale_prefix_only_identity_invalid`).
- The same identity is given twice (`stale_prefix_only_identity_duplicate`).
- More than 100 are given (`stale_prefix_only_identity_too_many`).
- With `--execute`: the state holds an unexpired lease (younger than 2 hours)
  of another eraser process (`stale_prefix_mode_other_eraser_lease`). Nothing
  is erased or written. Exporter leases do not refuse. A dry run does not
  refuse; it reports the count as `other_eraser_leases`.

Without the switch:

- `--max` is refused (`stale_prefix_max_without_mode`).
- `--only-identity` (or `--only-identity=...`) is refused
  (`stale_prefix_only_identity_without_mode`).
- Any argument that resembles the switch, `--max` or `--only-identity` is
  refused (`stale_prefix_mode_flag_refused`): its lower-cased text contains
  `stale`, `prefix` or `identit`, or, after its leading dashes, it starts with
  `max` or `only` in any case.
  This catches a misspelled switch such as `--stal-prefixes-only`,
  `--prefixes-only`, `-stale-prefixes-only`, `--STALE-PREFIXES-ONLY`, a
  trailing space, a typographic dash in front, or `--stale-prefixes-only=1`:
  the full job ignores unknown flags, so with `--execute` it would otherwise
  run the full job, sweeps included. Other arguments are still ignored by the
  full job as before.

All of these refusals exit non-zero before stdin is read and before the state
file is opened, except the lease refusal, which needs the state file and is
checked before the first lease is taken.

Do not run it at the same time as another eraser on the same state file.

**Leases after a run that dies.** A run that dies (crash, kill, lost host)
leaves its leases in the state file. This mode never releases leases; they
expire after 2 hours. Until then the affected prefixes skip as `lease_busy`,
and an `--execute` run refuses to start
(`stale_prefix_mode_other_eraser_lease`). Wait for the expiry. Do not edit the
state file to clear them.

**Reading the output.** The logs carry counts and key hashes (`key_sha256`)
only.

- `start` with `mode: "stale_prefixes_only"` and `allowlist_size`.
- One `stale prefix skipped` line per skipped entry, with `reason`.
- One `stale prefix erased` line per erase.
- On a stop, `stale prefix pass stopped` with `outcome` and `error_code`.
- On the lease refusal, `stale prefix pass refused` with `error_code` and
  `other_eraser_leases`, and no final line.
- A final `stale prefix pass` line with:
  - `selected`: queued stale prefixes.
  - `due` and `backing_off`.
  - `other_entries`: the rest of the queue, untouched.
  - `eligible`: in a dry run, the entries that would pass the guard; with
    `--execute`, the entries erased.
  - `erased` and `versions_deleted`.
  - `skipped`: counts by reason.
  - `sibling_checked`.
  - `other_eraser_leases`: unexpired leases of other eraser processes.
  - `stopped_by`: `max`, `signal` or the failing outcome.
  - `allowlist_size`: identities given.
  - `allowlist_matched_identities`: given identities with at least one queued
    stale prefix (backing-off entries included).
  - `allowlist_unmatched`: given identities with no queued stale prefix.
  - `allowlist_eligible_identities`: given identities with at least one
    prefix eligible in this pass (due and passing every guard; with
    `--execute`, erased). Must equal `allowlist_size` before an `--execute`.

A dry run has no bucket credentials, so it does not make the bucket check in
(b): `sibling_checked: false`. The dry run applies the state checks only; the
execute run additionally requires a live sibling manifest in the bucket, and
the state can change between the two runs, so the two `eligible` counts can
differ in either direction.

Skip reasons:

| reason | meaning |
| --- | --- |
| `not_in_identity_allowlist` | the entry's session identity is not in the `--only-identity` list |
| `identity_unresolved` | no session identity can be derived: not a session prefix of the entry's own org |
| `shape_invalid` | not a session prefix of the entry's own org (unreachable after `identity_unresolved`; kept as a backstop) |
| `current_key` | the old prefix still holds a current exported or pending key (guard a) |
| `not_date_move` | the session's current copy differs in workspace, machine or host, not only the date |
| `no_live_sibling` | no current exported copy of the session under another date |
| `sibling_export_failed` | a date-moved copy exists only in a group whose last export failed |
| `sibling_manifest_missing` | the date-moved copy's manifest is not live in the bucket now |
| `sibling_check_failed` | the bucket existence check errored (nothing written; rerun later) |
| `lease_busy` | another holder (exporter or eraser) holds the prefix lease |
| `state_busy` | the state file was busy when taking the lease |
| `cancelled` | the exporter cancelled the entry before the lease was taken |

The queue's `stale_prefix` entries also include the former copies of sessions
a deletion fence emptied (the exporter queues those through the same loop as a
date move). Entries of fenced, emptied or machine-moved sessions are skipped
and stay for the full job, and the `no_live_sibling` count is not a count of
fences.

**Skipped entries stay queued.** A skip writes nothing: no error, no backoff
and no done claim. Skipped entries are left for the full erasure job, which
handles them on its normal schedule.

### Indexer: redrive `pointer_move_pending` dead letters

Before the two-live-keys fix (docs/local-stack.md "Pointer stage: a session
with two live manifest keys"), a session whose old prefix was never erased
sent every put for its other key to the session-pipeline dead-letter queue as
`pointer_move_pending`. Those messages are safe to redrive once the fix is
deployed, and only then: a redrive before it fails them again the same way.

- **Approval first.** A redrive is a production action: it needs the owner's
  explicit approval in his own words for that run.
- **Read back the deployed build; do not assume it.** A landing on `main` is
  not a deploy. At the time of the redrive, read the revision the
  session-pipeline function is actually running (its deployed code or image
  and the commit that was built from) and confirm that commit contains the fix:
  `MOVE_SETTLE_MS` and `managedPublicationKey` in
  `src/session-pipeline/pointer.ts` (main
  `383cb8021481b4fa767911cc4bbaf9d843b0e662` or later). Record the commit you
  read back in the receipt. If it cannot be read back, do not redrive.
- **Inventory the whole DLQ first.** The move task returns EVERY message in the
  DLQ to its source queue, not only the `pointer_move_pending` ones. Before
  starting it, record the queue's message count (visible and in flight) and the
  age of its oldest message, and account for every message by the failure that
  sent it there (the stage's `pointer index failed` lines and their
  `error_code` for those events). Redrive only when every message is one this
  fix decides, or one that is safe to deliver again; a message that failed for
  another reason is handled first, or the redrive waits. Keep the inventory
  (counts per `error_code`, total, oldest age) for the receipt.
- **Redrive the DLQ to its source queue**, with placeholders filled from the
  stack outputs (never write them here):
  `aws sqs start-message-move-task --source-arn <session-events DLQ ARN>`
  (no destination: each message returns to its source queue).
- **Each event re-reads current state.** The message is only a hint: the stage
  re-reads both manifests and the pointer row. A pair live for longer than the
  window is decided. The key written last takes the row (`pointer indexed`,
  outcome `moved`, reason `two_live_keys`), and the other key's events
  complete as a warning (`object event ignored`, reason `move_superseded`,
  with the session's ids). A pair whose old key was erased in the meantime
  takes the ordinary move. Neither is retried.
- **Receipt.** The DLQ's `ApproximateNumberOfMessages` reaches 0 and stays
  there, and no new `pointer_move_pending` log line appears beyond in-flight
  moves younger than an hour, which still retry until their old key's
  erasure. Record the counts of `two_live_keys` and `move_superseded` lines
  beside the inventory taken before the redrive, and account for any
  difference between the two (a message that was retried again, or one that
  ended another way). The sessions named by `move_superseded` still hold a
  stale prefix, which needs its erasure (the stale-prefixes-only mode above,
  with its own approval).

## Run (linuyc, for now)

State: `~/.agent-tmp/s3x/state.sqlite` (ids, revisions, keys; no content).
- `S3X_OBLIGATIONS` OFF (default): that SQLite file, as before.
- ON: that path is a small pointer, and the database is the sibling
  `state.sqlite.obligations.sqlite`. It is NOT disposable: it holds the
  unresolved-write obligations (every exporter PUT recorded before it is sent),
  ownership claims, erasure reservations and the protected terminal / erased
  history. Never delete, replace or restore the pointer, the sibling or its
  `-wal` / `-shm`. Its genesis is always UNATTESTED (no dead process, absent lock,
  cancellation or wait proves an earlier PUT cannot still commit), so the erasure
  job never marks an exporter prefix or object done on it
  (`erasure_obligations_unattested`). It still erases. There is no unlock: clearing
  it needs a separately reviewed recovery contract.

UNQUALIFIED dependency (remote writers): relayhistory-api's live writer
(`m=srv_` session directories and pointers) and the session ingest's staged
batches (`live-batches/`) are NOT in this local ledger. Their PUTs have no local
invocation, claim or reservation, so the erasure job cannot prove their unknown
outcomes are settled. It only re-sweeps their tombstones on every pass and never
retires or reports them complete. Their publication/obligation interlock belongs to
their own lanes and must be qualified there before activation.
Logs: `~/.agent-tmp/s3x/sync.log` (counts and codes only).

```sh
nohup ~/.agent-tmp/s3x/run.sh >/dev/null 2>&1 &   # waits on ~/.agent-tmp/s3x/creds.fifo
# then, one approval prompt on kjg-lap, values never echoed:
ssh kjg-lap "zsh -lc 'jq -n --argjson w \"\$(op item get <exporter item> --vault 96Bulls-prod --format json)\" \
  --argjson e \"\$(op item get <eraser item> --vault 96Bulls-prod --format json)\" ...'" > ~/.agent-tmp/s3x/creds.fifo
touch ~/.agent-tmp/s3x/STOP   # stop after the current run

# The erasure job (its own key, its own process). Credentials ONLY on stdin, held in RAM:
# one JSON object {"databaseUrl": ..., "eraser": {accessKeyId, secretAccessKey[, sessionToken]}}.
# databaseUrl must carry user, non-empty password, host and ?sslmode=verify-full (never ~/.pgpass or PGSSL*).
# NEON_URL_FILE / NEON_URL / S3X_ERASER_CREDS_FILE / AWS_* credential variables refuse to start, and so
# does a terminal or a regular file on stdin (a pipe from `op` is the intended source).
ssh kjg-lap "zsh -lc 'jq -cn --arg u \"\$(op read <authority db url ref>)\" \
  --argjson e \"\$(op item get <eraser item> --vault 96Bulls-prod --format json | jq -c <reshape to the eraser object>)\" \
  \"{databaseUrl:\$u,eraser:\$e}\"'" | \
  S3X_BUCKET=... S3X_EXPECT_BUCKET=... bun run migration:neon-s3-erasure --execute
```

### Short-lived credentials (no personal password manager)

The block above shows the legacy credential path (an `op` read piped over ssh).
The replacement takes AWS keys from the infra broker (`AgentWorkforce/infra`,
`agent/broker/AGENTS.md`). The broker mints STS AssumeRole credentials with a
15 to 60 minute lifetime and writes each mint as a new mode-0600 file in the AWS
`credential_process` v1 shape:
`{"Version":1,"AccessKeyId","SecretAccessKey","SessionToken","Expiration"}`.
Neither command mints, stores or logs a credential
(`src/migration/short-lived-credentials.ts`).

- **Exporter.** Point `S3X_CREDS_FILE` at the current mint. A symlink the
  supervisor repoints on renewal works best. The exporter re-reads the file
  whenever its S3 client refreshes, which happens 5 minutes before
  `Expiration`, so a renewed mint takes effect without a restart. With less
  than `S3X_CREDS_MIN_REMAINING_S` left (default 600, range 120 to 3000), it
  refuses to start. Once less than that remains while it runs, it stops taking
  new groups: in-flight groups finish and the committed watermark is kept. It
  then exits **75**, and the supervisor renews and restarts it. A key with no
  expiry (the old static shape, for example through the FIFO) is read once and
  behaves as before.
- **Erasure.** A dry run (including `--stale-prefixes-only` without `--execute`)
  needs no S3 key: only `databaseUrl`. With `--execute`, the stdin `eraser`
  object may be the broker's v1 object pasted in as is. With an expiry, the job
  refuses to start, or stops at the same minimum (the same stop signal as
  SIGTERM) and exits **75**.
- **Postgres logins.** The broker cannot mint them: the read-only Neon URL
  (`NEON_URL_FILE`) and the privacy-authority `databaseUrl` need their own
  private input, chosen by the operator. Credentials never go over Relay.
- **Separate roles.** Writer and eraser are separate roles, as before: the
  exporter refuses an eraser key, and the eraser is only loaded with
  `--execute`.

`S3X_PRIVACY_AUTHORITY` selects where deletions are read: `neon` (default;
`databaseUrl` is a direct Neon URL, `deleted_upload_sessions` plus the rollup
presence sweep) or `supabase` (zero-Neon checklist C3/E3; `databaseUrl` is a
Supabase direct or session-pooler URL; reads `ingest_frozen_source_deletions`,
has no presence sweep, and erases nothing unless
`sessions.ingest_privacy_authority` is `active`). Switch it only after the C3
activation (migration 20261105041000_ingest_privacy_authority) and the RHC
`supabase-authority` flip; restarting in `supabase` before activation only
logs `sweep refused: privacy authority not ready`.

The legacy-export fence feed is independently default-off. Set
`S3X_LEGACY_EXPORT_ERASURE_ENABLED=true` only in the same reviewed activation
that applies 062030, switches the eraser to the Supabase authority, and starts
the legacy exporter. Any other non-empty value refuses startup. Keep it true
after activation: if the authority ever falls back to Neon, the enabled feed
detects legacy copies and fails loudly instead of silently re-deriving an owner.
On Supabase it reads the immutable registered owner and treats both session
fences and the durable user-wide `upload_resets` / `operator_user_erasures`
ledgers as authority, so a late PUT after the export lock times out is retried.

Dry run (reads the authority, builds everything, erases nothing): run `main.ts`
without `--execute`; it needs only `databaseUrl` on stdin. It does open the state
file at `S3X_STATE` (creating it if absent, and with `S3X_OBLIGATIONS=on`
initializing the obligation schema and an unattested genesis there); point
`S3X_STATE` at a scratch copy for a dry run that must leave the real file untouched.

`S3X_OBLIGATIONS` (default OFF; set in BOTH the exporter's and the eraser's
environment) gates the NEW exporter-obligation protocol: its schema and genesis on
open, the exporter's invocation recording and claims, reservations and the
obligation-gated completion. The strict canonical paged eraser (bounded, resumable,
done only after a strict zero inventory) runs in BOTH modes as safety hardening.
A state file whose obligation state was used refuses to open with the flag off
(`obligations_state_in_use`): turning it off never drops tracked unknowns.

Completion: in BOTH modes a session prefix is erased in bounded, resumable steps
(checkpoint in the state file), done only after a fresh strict zero inventory.
With ON, every doomed version is also reserved first, and an exporter item would
additionally need no unresolved exporter PUT under it; under the always-unattested
ON genesis it is never marked done. With OFF it is marked done after that zero proof
(no obligation protocol). A single object (an orphan, a staged batch, a pointer)
is erased and verified in the shared primitive's exact-key mode, so it completes
however many other versions share its directory, except a live pointer, which stays
until a strict proof also succeeds (> 10k kept versions in the machine prefix keep it
pending: `erasure_verify_pending`; nothing outside the session prefix is deleted).
With ON, a PUT whose outcome is unknown (timeout,
crash, lost response) keeps the prefix queued indefinitely, re-swept on the
bounded backoff: `erasure_write_unresolved` in the queue is expected, not a
failure to clear by hand.

## E3 erasure: strict eraser (both modes)

The strict canonical paged eraser (`src/migration/neon-s3-erasure/eraser.ts`,
shared primitive 9fef0acd) runs with `S3X_OBLIGATIONS` OFF and ON. Every
destructive route uses it, with no permissive fallback:
- queued session prefixes and queued single objects (exact-key mode);
- live-fenced session directories (every date);
- live pointers and staged batches (exact-key);
- machine prefixes with more than 10k versions (bounded per run, resumed from
  `erase_checkpoints`).

Each item is done only after a fresh strict zero inventory. ON additionally
requires the obligation protocol. Everything below about invocations, claims,
reservations, the retirement cursor and genesis applies to ON only.

| code (queue `error` / log) | meaning | queue | operator action |
|---|---|---|---|
| `erasure_refused_shape` | key outside a session prefix of its own org | retried, never deleted | investigate the enqueuer |
| `erasure_lease_lost` / `erasure_item_cancelled` | the lease was taken, or the exporter cancelled the item | stays / removed | none |
| `erasure_inventory` (initial) | a strict listing page failed before THIS page's deletes (earlier pages of a bounded run may already be deleted) | stays, retried | none (provider/listing issue) |
| `erasure_inventory` / pending verify (post-delete) | deletes MAY have happened, then verification failed or the inventory changed; pending is NOT a rollback | stays, retried | none; the next run re-proves |
| `erasure_verify_pending` (log `live erasure unverified`, with the group ids and `reason` = the primitive's own pending reason: `budget` or `remaining`) | the live session is NOT complete: its pointer waits for a fresh strict proof that did not succeed this pass (`budget`: e.g. > 10k kept versions share the machine prefix; `remaining`: selected versions are still listed). Observability only, not a waiver | tombstone re-swept every pass; never claimed | none; it can complete only once a later strict proof succeeds |
| `erasure_reservation_refused` (ON) | a writer changed the prefix, or a version is owned | stays, retried | none |
| `erasure_write_unresolved` (ON) | an exporter PUT has an unknown outcome | stays indefinitely (backoff) | none |
| `erasure_obligations_unattested` (ON) | genesis is unattested: completion is never claimed | stays indefinitely | none until a reviewed recovery contract |
| `erasure_done_refused` (ON) | the done claim's revision / lease / queue identity re-check failed | stays, retried | none |
| `obligations_state_in_use` | an OFF handle met used obligation state, or a pointer | process refuses | keep `S3X_OBLIGATIONS=on` for that state |
| `obligations_requires_fresh_state` | ON was given an existing SQLite state | process refuses | use a FRESH `S3X_STATE`; converting existing state is a reviewed offline contract |
| `obligations_state_conflict` / `obligations_pointer_invalid` | pointer/sibling collision, a leftover sibling / its `-wal` / `-shm` / pointer temp, `S3X_STATE` naming a sibling or temp file, permission, symlink or identity mismatch | process refuses; state quarantined | none without a reviewed, evidence-backed recovery |

**Mismatched modes (symptom).** The flag must match across the exporter and the eraser:
- **Eraser ON, exporter OFF:** they are on different state paths. The exporter's OFF file is refused by the ON eraser (`obligations_requires_fresh_state`), or the ON eraser bootstraps its own fresh pointer state that the exporter never writes. The exporter records no invocations, so an ON eraser never sees the exporter's PUTs. The symptom is queue items that never reach "done" and an exporter that refuses the pointer (`obligations_state_in_use`). Set the flag the same in both environments.
- **Exporter ON, eraser OFF:** the OFF eraser refuses the pointer at start.

**Prohibited recoveries:** do these never:
- no manual "done";
- no reservation clearing;
- no disabling strict checks;
- no cap escalation;
- no deleting, adopting or resetting a quarantined sibling or pointer;
- no downgrade of a used ON state to older code.

**ON state layout (fresh state only).**
- **Layout:** `S3X_STATE` holds a small 0600 JSON pointer, and the database is the fixed sibling `<S3X_STATE>.obligations.sqlite` (0600, same directory).
- **Bootstrap:** it happens only when `S3X_STATE` is absent, before any external write/delete or database connection (the exporter's read-only S3 list + head preflight with `--execute` runs first). The commit is checkpointed and the connection closed before the fsync. The pointer is published with a no-replace link, then the directory is fsynced.
- **Pre-obligation code** (main 341dd5a9) fails at open on the pointer. Its eraser makes no external call first. Its exporter makes only its read-only preflight (S3 list + head, with `--execute`), never a PUT or DELETE.
- **Downgrade:** it is unsupported for used state, and enforced by that open failure.
- **Dry run:** an ON dry run needs its own fresh scratch `S3X_STATE`.
- **Scope:** these guarantees are stated for the tested local storage, not network filesystems.

## Later

Move to a scheduled Worker or a 96Bulls service in us-east-1 (the transcript
store runbook asks for an in-region host): the loop is already
bounded per group and resumable from its watermark; the watermark moves from
SQLite to a Postgres table.
