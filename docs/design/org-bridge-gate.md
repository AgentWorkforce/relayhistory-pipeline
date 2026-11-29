# Org bridge gate: the S3 writer fence through a committed bridge_complete

Status: milestone 1 (code only, nothing wired to a workflow mode). Branch `review/s3-admission-fence-bridge`.
Owner: sessions-s3-admission-fence. Review: layered-sessions-pipeline. Qualification belongs to sessions-hold-test-harness.

## The defect

The synthetic cutover finding `s3_admits_before_bridge_complete` showed the problem. The S3 consumer
(`ledger-s3.ts` `requireFenceAuthority`) admits an org as soon as its per-org fence-authority marker exists. That
happens before the drain, before the erasure replay and before the 062320 hold's `bridge_complete`. The SQL hold does
not bind the S3 consumer, so the direct writer and the fallback writer could both land for one org.

## Writers of one cut-over org O (hold epoch E)

| Class | Writer | Fenced by |
|---|---|---|
| direct | S3 consumer: ledger-s3 `claim`, then `commit` (direct-to-S3 inbox uploads) | this gate: the bridge-complete record |
| fallback | Worker HTTP admission into SQL | the 062320 hold (install to release), then `workerHttpAdmission: "off"` (config, see open item B) |
| fallback | buffered drain (`buffered-drain.ts`, the backlog into the canonical layout) | this gate (refuses once the record exists) plus the drain's run lease |

## Invariant (milestones 1 and 2A)

- An org O is **enrolled** at generation G by a CAS-versioned S3 object, `.ledger/fence-authority/.enrolled/<org>.json`.
  It is bound to sha256 of the hold install's request id and written by `enrollOrg` BEFORE the SQL install. The
  install tool calls `enrollmentFor(org, request)` right before `_install`.
- While O is enrolled, no direct claim admits and no direct commit reaches a re-arm marker, an index merge or
  pending -> committed, unless both of these hold:
  - O's per-org marker is present;
  - the create-only bridge-complete record `.ledger/fence-authority/.bridge/<org>/g<G>.json` binds O, G, the
    enrolled request and the marker's exact bytes.
- The deployment-wide marker and a warm positive cache do not count. Enrollment and the bridge are read uncached on
  every claim and commit. The STOP still refuses new claims first, and an org that is not enrolled is unchanged.
- The record exists only after slot 062320's status shows the hold of G's request released with `bridge_complete`,
  and only once the marker has landed.
- Once the record exists, the drain writes no new canonical byte for O and merges no index entry for O.

Both objects sit under a dot directory of `fence-authority/`, so no tenant segment can collide with them, and the
consumer's read grant already covers them. Records carry hashes only.

**Trusted enrollment source.** Operators write the `fence-authority/` prefix and the consumers only read it, the
same trust as the marker. Enrollment is effective for new claims from its PUT, because every claim reads it
uncached. It does NOT retire a writer that was admitted or in flight before the PUT. A claim that read "not
enrolled" and then paused can still write canonical bytes. Its commit then refuses (see the commit-resume test), but
those bytes are not retracted. That is item C, so **A alone does not qualify install**.

**Recovery** (`withdrawEnrollment`, CAS to `withdrawn`; the markers decide again):
- *Enrollment succeeded, SQL install failed.* Allowed only while the status shows no hold of that request. The next
  attempt enrolls G+1 with a NEW request id. If the old install commits late, it creates a hold no enrollment covers:
  `completeOrgBridge` refuses it (`bridge_request_mismatch`), and its only exit is `verified_rollback`. Marker
  publication must also require `enrollmentFor` (sessions-wave-tooling).
- *Verified rollback.* Allowed only when the latest hold is that request's, released with `verified_rollback`, which
  means no marker was ever attempted. The order is: SQL release first, then withdraw. In between, SQL is open and S3
  is fenced, so there is a single writer.
- *Install before enrollment.* `enrollOrg` refuses (`enrollment_after_install`). Recovery is `verified_rollback` and
  a new request.
- *A later cutover of O.* It takes G+1, allowed from `withdrawn` or once G's record exists. G's bytes sit under G's
  key and bind G's request, so they never satisfy G+1 (tested). An org enrolled at G+1 is fenced again at once.

## Pieces

- `ledger-s3.ts` `orgBridge: "required"`. The hosted Lambda (`upload-admission-hosted.ts`) always sets it, and the
  self-host/ingest-edge server sets it with `INGEST_ORG_BRIDGE=required`. `enrolledGate` runs before the positive
  cache on every claim, and at commit before any effect and again before pending -> committed. While the marker or
  the record is missing the answer is `ledger_fence_authority_bridge_pending`. When something does not bind it is
  `ledger_fence_authority_bridge_invalid` or `ledger_fence_authority_enrollment_invalid`. Under the STOP, a claim
  answers `ledger_fence_authority_stopped`.
- `org-bridge-gate.ts`:
  - `enrollOrg`, `enrollmentFor` and `withdrawEnrollment`.
  - `completeOrgBridge`: checks the enrollment, the committed release of its request, and the marker's bytes. It then
    adopts an identical record or treats any other as a conflict, takes the drain's own run lease, and makes a
    create-only PUT with a read-back.
- `buffered-drain.ts` `assertBridgeOpen`: uncached. It reads the enrollment and HEADs G's record before a batch's
  first canonical byte and again before its index merge. The outcomes are `bridge_complete_drain_refused` and
  `bridge_state_unreadable`.

## Proven (focused suites; regression tests fail with the gate disabled)

- `org-bridge-gate.test.ts` (19 tests; 9 fail with `enrolledGate` disabled):
  - an enrolled org with no marker refuses with a valid global marker and a warm cache, while the unrelated org stays
    open;
  - the STOP keeps precedence;
  - records and enrollments that do not bind;
  - a claim acquired before install, committed while held: stays pending with no index entry, then commits after
    the record;
  - self-host unchanged; withdrawn or unenrolled unchanged;
  - enrollment idempotence, request binding, install-before-enrollment, install-failed withdrawal plus a late old
    install, the verified-rollback withdrawal, a later generation against old bytes;
  - both commit orders, a crash between R and P, an ambiguous PUT, the hold refusals, a conflict, drain and export
    leases, store errors.
- `buffered-drain.test.ts` (appended block):
  - a record before the run;
  - the switch after the cached authority read;
  - a drain paused across the switch after its bytes landed (no merge, not marked);
  - an unreadable enrollment;
  - an old generation's record leaving G+1 open;
  - control.
- `upload-admission-s3-ledger.test.ts`: the hosted Lambda, enrolled, retries at the marker and admits after the record.

**Readable bytes today (input to C).** A direct claim admitted before enrollment, or a drain batch paused across P,
can leave canonical chunk bytes and manifest entries that no index entry covers. The tests pin that the index merge,
the committed state and the drained marker are withheld. The bytes themselves are not retracted, and whether the
reader serves them unindexed is exactly what C must settle.

## B. SQL fallback after bridge_complete: caller inventory (design only, no slot)

Today slot 062320's `_check` returns as soon as O has no live hold, so after `bridge_complete` every class reopens.
The Worker's HTTP path stays closed only through `INGEST_HTTP_ADMISSION_STOPPED_ORGS`, which is configuration, not
enforcement. The table below covers the runtime-granted functions (`src/hoopdb/org-admission-hold-classes.ts`, 85),
for an org whose hold of the enrolled request released with `bridge_complete`:

| 062320 class | Functions | After bridge_complete | Why |
|---|---|---|---|
| admission | claim_batch (via claim_batch_mode), claim_buffered_batch, commit_batch, commit_buffered_batch, commit_revisions, fanout_fence, prepare_buffer_stage, the three origin_* wrappers, seed_proven_records | **close** | SQL is no longer the ledger for O. An admission here is content the S3 index and owner stubs never see, which is the dual-writer case. Retries count too: a Worker request that got RH042 while held, and retries after the release, must keep failing. commit_revisions takes a NULL batch id (no pending batch required), so closing the claims alone is not enough. The seeder imports revisions, and S3 seeding (seed-s3.ts) replaces it for O. |
| publication | publication_claim, publication_publish, history_plan_claim | **close** | They publish O's leftover SQL stages into canonical. The drain has already moved that backlog, so this is a second fallback writer beside the drain. |
| control | set_session_uploads, reset_uploaded_sessions, turn_register, selfhost_set_session_uploads | **keep, mirror-only** | Removal state must stay consistent: erasers still read SQL `upload_deletions`, and the mirror writes S3 first. Keep the sealed-state rule (only members of `bulls96_session_ingest_mirror`) permanently for O, rather than reopening to any caller. |
| erasure | operator_runtime_begin, operator_user_erase_begin | **keep** | Never refused. |
| unaffected | GC (buffer_gc_*), consent, privacy and source control, history, publication bookkeeping, seed_fence_baseline, seed_scope_* | **keep** | They write no admission content. GC redaction and erasure runtime steps must keep working. |

**bridge_complete vs verified_rollback.** After `verified_rollback`, everything reopens as today: the org is back on
SQL, and its enrollment is withdrawn after the release. After `bridge_complete`, admission and publication stay
closed for O for good. There is no rollback after a marker attempt (design 062320 section 6.1). A newer hold of O
does not lift it: the rule keys on "any hold of O ever released with `bridge_complete`". Cutting an org back from S3
is unmodelled and needs its own design.

**The release-to-projection gap, modelled.** Let R be the commit of `_release(bridge_complete)` and P the create-only
PUT of G's record.

| Interval | SQL writers of O | S3 direct writer of O | Drain |
|---|---|---|---|
| install to R | refused (hold) | refused (enrolled, no record) | runs (the bridge) |
| R to P, today | **open** (062320 reopens; only config closes HTTP) | refused | refused only once P exists; still open in this interval |
| R to P, with the proposed rule in R's transaction | refused (permanently) | refused | completeOrgBridge holds the drain lease |
| after P, today | **open**, so dual writer with S3 | open | refused |
| after P, with the rule | refused | open | refused |

With the rule, **the first point where exclusion and safe recovery both hold is R itself**. R closes SQL admission
and publication atomically with the release, and S3 stays fenced until P. A crash anywhere between R and P therefore
leaves zero writers for O (availability only), and the recovery is to rerun `completeOrgBridge`, which is idempotent.
No SQL action is needed. Without the rule there is no such point: from R on, SQL can admit beside the soon-to-open
S3 consumer.

**Placement (open, the lander's call).** Two options:
- a new slot that replaces `_check` with the "ever released `bridge_complete`" refusal, as a new non-retryable code
  so the Worker can answer "use direct upload";
- the same rule folded into 062320's successor body.

Either way the refusal must be read under the org key in `_check`'s second statement, as the hold is today. Then a
release (EXCLUSIVE) serializes with every in-flight admission, and no admission that read "no hold" can commit after R.

## C. Exclusion at the authoritative write (PROPOSAL; held by the lander, nothing built)

The SigV4 time-window proposal is withdrawn. A fresh signature bounds only when a request may start, not when its
body or effect lands, and presigned-URL expiry gives no commit-time guarantee for a header-signed PUT.

**Where readability is decided today.** The read API (`src/session-read-api/canonical-projection.ts`) serves session
manifests (`<org>/v1/.../s=…/manifest.json`, writer.ts) and the chunks they list. It never consults the ledger's
batch state, the revision index or a drained marker. So the authoritative write is each writer's manifest CAS
(create-only for a new session or date, If-Match otherwise). A stale writer's chunk becomes readable the moment its
manifest append lands, whatever happens to its index merge or commit afterwards. Milestones 1 and 2A withhold only
the index merge, the committed state and the drained marker: **those bytes stay readable**.

No per-org object is CASed by every write. A manifest key is per session and date, and the location pointer is per
session, so a stale writer creating a never-seen session or date cannot be stopped by stamping the objects that
exist. Two protocols satisfy the requirement:

**W2 (recommended): readers serve only committed effects; the switch supersedes atomically.**
1. Every manifest entry already names its batch digest (`relayhistory_live.batches`). Readers of an ENROLLED org
   serve an entry only when its batch is committed: for direct writes the ledger batch record is `committed`, and for
   drain writes the staged object's `drained` marker exists. Unenrolled orgs read as today. The authoritative write
   is then one single-object CAS per effect: pending -> committed on the batch record, or the create-only drained
   marker.
2. The switch (enrollment effective, or the bridge record) proceeds only after it has resolved every unresolved
   effect of O, durably:
   - each `pending` batch record of O is CASed to `superseded_by_switch`, so the stale writer's If-Match
     pending -> committed fails atomically (`ledger_attempt_superseded`);
   - each undrained staged object of O gets a create-only `drained` marker with outcome `switch_abandoned`, so the
     stale drain's create-only marker fails.
   A lost ACK is reconciled by re-reading the object: committed means it counts, superseded or abandoned means it
   never counts. A crash leaves the switch unwritten, so it fails closed and a rerun resumes the sweep.
3. Superseded and abandoned bytes are unreadable by rule 1, and the re-arm sweeper erases them (a re-arm marker is
   written for each one).
   - Cost: a reader change in canonical-projection, owned by the read-API lane, plus one batch-record or marker read
     per entry for enrolled orgs (cacheable once committed, since committed is terminal).
   - The sweep lists O's batch records and staged objects. That is bounded per org and fine for wave 1.

**W1 (alternative): a durable writer registry with a switch barrier.** Each writer registers a create-only intent
under `.ledger/writers/<org>/<id>.json` BEFORE its first canonical byte, re-reads the switch after registering, and
deletes the intent only after its final durable effect. The switch writes itself first, then waits until every
intent of O is resolved. A crashed writer's intent never resolves by itself, so an operator or the sweeper must
supersede it. Without reader gating, that means retracting its manifest entries, and a manifest retraction races
the next appender. That is why W1 still needs W2's rule 1 to be correct, and why W2 is recommended.

**The installer (lander finding on a0308776).** An installer can pass `enrollmentFor`, pause, and commit `_install`
after an `install_failed` withdrawal has restored global-marker admission. Fix: the withdrawal consumes the request
id in SQL before touching S3.
- It calls `_install(org, request)` itself, which is idempotent: it returns the epoch if the paused installer already
  committed, and creates the hold otherwise.
- It then calls `_release(verified_rollback)` for that epoch, and only then CASes the enrollment to `withdrawn`.
- 062320 refuses any later `_install` of a released request ("request reused"), and request_id is UNIQUE. So the
  paused installer has irrevocably lost the ability to commit before admission can reopen, and `install_failed`
  collapses into `verified_rollback`.
Notes from sessions-wave-tooling:
- The flow leaves an installed -> released epoch with no seal, which hold-dry reads as installable.
- It takes the org key EXCLUSIVE briefly, so the org's concurrent admissions get RH042 meanwhile.
- Its `_install` skips the tool's post-key checks (pending batches, canonical history, active seed captures). If the
  flow stops between the two calls, the org is left held with no seal; a retried withdrawal or rollback-execute
  recovers it.
To prove: on a warm global marker, an installer paused between `enrollmentFor` and `_install` against a concurrent
withdrawal, asserting the readable bytes (W2 rule 1) and that no direct write of O lands between the withdrawal's
SQL step and its S3 CAS.

**B additions the lander asked for (inventory, no slot).**
- The 062390 lease versus preview: the seed scope capture is unaffected-class, and 062390 adds the admission check
  under the key. Its lease (a write) must close after `bridge_complete`, while its preview (read-only) stays open.
- Seed import (`seed_proven_records`): closes, as the table says.
- `verified_rollback` after an earlier `bridge_complete`: the closing rule keys on "any hold of O ever released with
  `bridge_complete`", so a later epoch's rollback reopens nothing in SQL. On S3, that epoch's enrollment G+1 is
  withdrawn and the consumer falls back to O's create-only per-org marker from G, so S3 stays the writer.
- Plan a new forward migration after the applied chain and slots are reconciled.
- R-to-P exclusion stays conditional on W2's sweep accounting for every outstanding effect.

**W2 read-side constraints (sessions-partial-canonical, reader lane T89 8a043736; no blocker claimed).**
1. Generation fence. The canonical cursor and the post-IO recheck bind `canonicalSourceGeneration`, a hash over
   pointer rows only. Committed-ness must either be folded into that generation or refuse with
   `source_generation_changed` (409) when it moves between pages. It must never silently continue.
2. No subset folds. An uncommitted entry makes the scope incomplete (partial, so the read falls back). It is never
   dropped, because dropping could serve an older revision of a record whose newer revision is uncommitted.
3. Grants and SQL. The reader reads as `bulls96_read_api` through `session_index` and `ingest_operator_runtime_erased`
   only. A commit check needs a new tenant-bound read and grant, a migration, and a role-verify update. An S3-only
   read of the ledger (batch records and drained markers) avoids the grant but costs IO.
4. Budget. 3000 ms per request (`READ_API_PARTIAL_CANONICAL_DEADLINE_MS`, max 3500; Cloud's timeout is 4 s). The
   check must be one batched lookup per scope, never one per chunk.
5. Operator fence ordering. The authoritative fence verdict comes before the read and after the IO, around any new
   ledger read, failed reads included. An uncommitted-entry refusal must never become a fallback-eligible 501 for a
   fenced session.
6. Unenrolled orgs: add a fixture proving the reader is byte-identical (compatible with the dormant flag).
7. Required tests (lander relay of the T89 owner, 252330578929815552): a commit between two pages while the pointer
   rows stay identical, which must 409 or be bound into the cursor and never continue silently; an uncommitted newer
   revision, where the scope is incomplete and the older revision is never served. The operator fence takes
   precedence on success and failure: 404 `session_fenced` and the terminal 503 `operator_fence_unavailable` win over
   any commit-check answer. Any reader diff goes to sessions-partial-canonical for review. This is design input, not
   a W2 verdict or a grant approval.

**SUPERSEDED by the W2 revision below (lander verdict 252339171875885056, design at 79431c4b): SQL decides
visibility per effect, and the drained marker only records terminal per-session outcomes. Kept for history.**
**W2 and erasure (agreed with sessions-buffered-drain-materialization; B3 list-then-CAS guard withdrawn).** For
enrolled orgs the drain's create-only `drained` marker is the visibility point, and the drain writes it strictly
last, after verified materialization. An erase of an enrolled org pre-creates create-only markers with outcome
`erased` for the undrained stages in its scope, before its SQL commit. When a drain's marker put fails with
already_exists, or its ACK was lost, the drain re-reads the stored marker. It counts the stage drained only when that
marker is its own: outcome `drained` with the same `staged_sha256`. An `erased` marker, or any other outcome or
digest, means the stage is not drained, and the drain reports the erase's outcome. Its bytes are re-armed, never
served. B1 and B2 (the binding and the witness) are diagnosable refusals only.

## W2 revision (design and isolated synthetic proof only; no migration, grant or production enable)

Split agreed with sessions-buffered-drain-materialization (cc lander):
- (1) revocation authority and (2) registration and exclusion of late writers: sessions-s3-admission-fence;
- (3) granularity: sessions-buffered-drain-materialization;
- the serving-path inventory: with the T89 reader owner, sessions-partial-canonical.
Direction: for enrolled orgs during the hold, the authoritative visibility and revocation decision is a SQL
visibility row per effect, committed under the same lock as the erasure-history capture. Readers check its verdict
before and after IO, and the S3 drained marker is only a projection of it.

### (3) Granularity: per (stage, session) effect, never per stage (by sessions-buffered-drain-materialization)

- **Unit.** A drained stage's canonical effect is one write per (source, session) group: writeGroups appends exactly
  one chunk per group to that session's manifest. The visibility unit is the effect e = (stage_sha256, session_key),
  with session_key = sessionKeyHash(source, session). A direct committed batch is e = (batch digest, session_key).
  There is one row per effect, keyed (org, effect kind, effect digest, session_key): hashes only.
- **Provenance.** Before the first canonical byte, the drain records its intent for each group: session_key, the
  chunk source sha256 (embedded in the chunk key) and the line count. After the write it records the manifest seq
  and stored_sha256. Every canonical chunk maps to exactly one effect, and the mapping survives a lost ACK. A replay
  is the same effect (the batch-digest dedupe).
- **Mixed stage.** Stage X has groups s1 and s2, and s2 is erased.
  - Erase first: its SQL commit, under the history lock, refuses the row for (X, s2) only. (X, s1) can still publish.
  - Publish first: the erase revokes (X, s2) in the same commit that records the erasure, and (X, s1) stays served.
  - No subset fold: a chunk is served only when its effect row is visible, and is never re-folded partially. No
    chunk spans two sessions, and none of the 15 sources erases below a session, so (stage, session) is sufficient. A
    record-level source would be a new effect kind, never a sub-chunk mask.
- **Cross-page generation.** The row carries the fence generation (epoch, resets) it was written under, as
  recordGeneration stamps. A reset or an epoch bump makes it stale by rule, as entryForgotten treats an index entry,
  so a later page never revives an older effect.
- **Crash and lost ACK.** With an intent and possibly bytes but no row, nothing is served. The rerun re-derives the
  same effect, reads the bytes back (materialization_unverified otherwise) and only then requests the row. If an
  erase won meanwhile, the request refuses and the orphan chunk is re-armed (marker_foreign).
- **S3 outage.** The erase's SQL commit, which revokes rows, needs no S3, so erasure is never blocked by the store.
  Byte deletion follows through the re-arm sweeper once S3 is back, and reads stay excluded meanwhile because the
  row is revoked.
- **Synthetic proof (theirs, isolated: fs store and PGlite, then PG17/MinIO with put-gate):**
  - a mixed stage [s1, s2];
  - park the s2 manifest PUT after the last check, commit a SQL-only s2 erase, resume;
  - read both sessions through the canonical reader plus the verdict, before any repair;
  - the reverse order;
  - a crash after the intent, after the bytes and after the row;
  - a lost ACK on each put, then a retry.
  Driven by an in-memory verdict function until the visibility-row stand-in exists.

### Inventory: the mutation entry points behind the 15 history sources (source read at 6d60dc4f)

There are about 25 SQL writer entry points, all owner-run functions. No runtime role has DML on any of the 15
tables. The only direct TypeScript DML is in scripts/frozen-source-copy.ts and the owner-buffered-parity CI fixtures.

| Family | Entry points (latest body) | 062320 class | S3 effect and order |
|---|---|---|---|
| Selection | `ingest_set_session_uploads` (via `_internal`, `ingest_apply_ordered_control`, `ingest_apply_selection`) | control | Disable: S3 first. Enable: SQL first, then S3. Ordered: S3 begin, then SQL, then S3 finish (app.ts:1075-1087) |
| Selection | `ingest_selfhost_set_session_uploads` | control | **None** |
| Reset | `ingest_reset_uploaded_sessions` (via `ingest_apply_reset`) | control | S3 first; `withSqlControlMirror` reconciles (ledger-s3) |
| Turns | `ingest_turn_register` (via `ingest_turn_materialize_fence`) | control | **None** (SQL-only fence deletions) |
| Admission side effects | `ingest_commit_batch` (rearm, `ingest_erase_fence_extend`), `ingest_commit_buffered_batch`, `ingest_claim_batch_mode`, `ingest_commit_revisions`, `ingest_claim_buffered_batch` (lazy begin, user, records) | admission | S3 objects before the commit, or SQL first at the claim |
| Seeding | `ingest_seed_fence_baseline` | unaffected | **None** |
| Session erase | `ingest_operator_runtime_begin` (scopes, runs, receipts, events, fences, deletions); `_step` and `_purge`; `_write_begin`, `_write_finish` and `_write_failed` (writes); `_next`, `_authorize` and `_release` (runs, lease only) | erasure / unaffected | SQL begin first. Bytes are erased later by the worker, S3 first and then the step (runtime.ts:156-177). Self-host s3 writes a tombstone after the begin |
| User erase | `operator_user_erase_begin`, `_step` (purges deletions, resets, rearm), `_complete`; `relayfacts_user_erase_v1` (relayfacts fences, before the begin) | erasure (begin) / owner | SQL first, then the S3 byte erase, then complete. Relayfacts: **none** |
| Privacy authority | `ingest_privacy_authority_begin` and `ingest_privacy_authority_activate` (frozen-source deletions and resets; `session_analysis_purge_grant` / `purge_session_analysis_for_owned` through dynamic EXECUTE: purge authority and fences) | unaffected / owner | **None** on these paths |

**Capture.** 062340 puts AFTER INSERT/UPDATE/DELETE row triggers (`ingest_org_erasure_history_record`) on all 15
tables. Each one inserts a row into the insert-only `sessions.ingest_org_erasure_history` and **takes the org hold key
SHARED until commit**. BEFORE TRUNCATE triggers refuse a truncate, and `recording()` detects disarmed triggers. This
is the one serialization point every one of the ~25 writers passes through, the SQL-only ones included: no eraser
mirror is needed.

### (1) Revocation authority, its ordering with the SQL commit, and in-flight reads

- **Authority.** SQL, for an enrolled org during and after its hold: a visibility row per effect (unit and keys
  from section 3) and the erasure history. Proposed table (needs a future slot): `cutover_effects`. It has no
  `org_id` column and no `ingest_`/`upload_` prefix, so lazy-begin bootstrap scans ignore it.
- **Publish.** One READ COMMITTED transaction per effect, or per stage's effects:
  1. `pg_advisory_xact_lock` on the org hold key, **EXCLUSIVE**. It waits for every in-flight write to any of the 15
     tables, because their capture triggers hold the key SHARED until commit.
  2. In a later statement (a fresh snapshot after the grant):
     - the hold is the enrolled request's epoch and not released;
     - the writer's fencing token equals the org's current SQL drain token (see 2);
     - no erasure-history row covers the effect's scope (org, workspace, user, session) after the bound export
       snapshot position;
     - the generation (epoch, resets) still matches.
  3. Insert the row as visible, and commit.
- **Revocation.** It is the erasure itself. The history row commits atomically with the erase's own SQL write, in
  the same transaction. The verdict for an effect is visible when its row exists AND no history row covering its
  scope is positioned after the row's publish position. A publish holds the key EXCLUSIVE and every history insert
  holds it SHARED, so each history row is strictly before (seen by the publish check, which then refuses) or after
  (it revokes) a publish. Read exclusion is immediate at the erase commit, with no replay. Byte deletion follows
  later (replay, re-arm sweeper) and does not affect visibility.
  - **Correction after reading 062340 (columns: erased_org, source, op, at, xid).** There is no ordering column
    taken after the lock: `xid` is assigned at the erase transaction's first write, before its trigger takes the
    key, and `at` is a clock. Position is therefore defined by snapshot. The publish captures `pg_current_snapshot()`
    in the statement after its EXCLUSIVE grant, and stores it on the row. Every erase that held the key SHARED
    earlier has committed and is visible in that snapshot. A history row revokes the effect exactly when
    `NOT pg_visible_in_snapshot(xid, published_snapshot)`, that is, when it committed after the publish.
  - **Scope.** The history row has no workspace, user or session, so on its own it can revoke only org-wide. Two
    options:
    - (i) Coarse plus a reconciler. Any post-publish history row for the org marks the org's effects revoked pending
      reconciliation, and readers see an incomplete scope and fall back. A SQL reconciler reads the post-snapshot
      rows of the 15 source tables, which carry scope, and re-publishes the unaffected effects with a new snapshot.
      It is correct and fail-closed, at an availability cost while erasures are active.
    - (ii) Recommended, in B's forward migration: the capture trigger also records the row's scope (workspace,
      user, session key where the source has them), so the verdict revokes exactly the covered effects. Sources
      without a session (user erase, reset, privacy authority) revoke at the user or org scope they name.
- **Reads in progress.** The reader calls one batched, tenant-bound verdict function per scope (`bulls96_read_api`:
  a grant, migration and role-verify dependency) before IO and again after IO, on success and on failure, inside
  the operator-fence bracket. An erase that commits during the IO fails the post-IO verdict, which is answered as the
  operator fence answers. 404 `session_fenced` and the terminal 503 `operator_fence_unavailable` take precedence, and
  a refusal is never fallback-eligible. A response completed before the erase commit is linearized before it.
- **S3 outage.** An erase never needs S3 for its SQL commit, and revocation is that commit. Reads stay excluded, and
  byte deletion resumes with S3.
- **After bridge_complete.** New publishes refuse (the hold is released). Rows and history remain, so a later erase
  still revokes every SQL-tracked effect at its commit, until its bytes are gone.

### (2) Registration and exclusion of late stages and direct claims, without enumeration

A prefix listing cannot close the writer set, so exclusion is not by enumeration. For an enrolled org, a canonical
manifest entry is served only when one of three things holds:
- (a) it is within the enrollment baseline;
- (b) it maps to a visible effect row;
- (c) it is a direct entry whose batch record was committed under bridge stamp G.

The baseline is the per-session manifest version captured BEFORE the enrollment PUT and stored beside the
enrollment. Every entry appended after the capture, legitimate or stale, needs (b) or (c).
- **Late or retried drain stage.** It can be read only through a publish, which checks the SQL drain token. The
  bridge step bumps that token under the key, so a drain that lost its lease, or a delayed retry, is refused
  atomically at the decision. Bytes it already wrote are never served and get re-armed.
- **Direct claims.** Claims after enrollment are refused by `enrolledGate` until the bridge record exists. A claim
  then stamps its batch record with G. A commit of an enrolled org's batch requires the stamp. A claim made before
  enrollment that commits later, even after P, finds no stamp and is refused (`ledger_attempt_superseded`). The
  client's retry re-claims, and the claim CAS-replaces the unstamped pending record with a stamped one and a new
  token, so the old writer can never commit. That decision is made at the batch record, the authoritative object, with
  no listing.
- **Direct batches committed before enrollment but appended after the baseline capture.** They are legitimate
  content and are adopted. The bridge tool, and any rerun, publishes their effect rows through the same EXCLUSIVE and
  history-checked publish. A commit that raced the enrollment and missed one adoption pass is invisible (fail closed)
  until a later idempotent adoption pass publishes it, never without the history check.
- **Already-issued writes.** Bytes landing at any time after losing authority never satisfy (a), (b) or (c), so they
  are never readable.

### Stand-in interface for the synthetic proofs (sessions-buffered-drain-materialization)

```ts
interface CutoverVisibility {
  /** The EXCLUSIVE-key publish. A refusal is a terminal code; the effect stays unserved. */
  publish(e: { org: string; kind: "drain" | "direct"; digest: string; sessionKey: string; generation: [epoch: number, resets: number]; token?: number }):
    Promise<"visible" | "refused_erased" | "refused_released" | "refused_token" | "refused_generation">;
  /** Batched verdict for one read scope (called before and after IO). */
  verdict(org: string, effects: { kind: "drain" | "direct"; digest: string; sessionKey: string }[]): Promise<Map<string, "visible" | "revoked" | "absent">>;
  /** Test hook: one erasure-history row for a scope (stands in for any of the ~25 writers through the capture trigger). */
  erase(org: string, scope: { workspaceId?: string; userId?: string; sessionKey?: string }): Promise<void>;
  /** The bridge step's token bump (drain fencing). */
  bumpToken(org: string): Promise<number>;
}
```

### Serving paths (by sessions-partial-canonical, static grep at 8a043736; deploy wiring and raw getObject readers not verified)

**Choke points.**
- C1: `canonical-projection.ts` readManifestRecords and streamManifestRecords, through which every chunk GET of the
  projection readers passes. Mark entries before boundedPrefetch, re-check after the scope loop, and make the scope
  incomplete on a non-visible entry, never dropping it.
- C2: `objectStoreManifestReader` (pipeline adapter). It reads manifests only, with no SQL or tenant, so the
  verdict goes at its callers.
- C3: `canonical.ts` snapshotWithLimits. It already reads SQL pointers before IO and re-reads them after (the
  generation fence). This is the place for one batched visibility read per scope, folded into
  `canonicalSourceGeneration` so cursors answer 409 when visibility moves.
- C4: `canonical-transcript.ts` has its own chunk loop, bypasses C1, and needs its own verdict.

**Request-time serving paths.**
1. The hosted partial fallback (`/v1/sessions/:id/events`): C3 and C1, with pointers and the operator fence pre and
   post.
2. The self-host service-canonical routes (timing, turns, metadata, catalog, events, includeMessageId): C3 and C1.
   The transcriptSource path goes through C4. The operator fence applies only with `SESSION_ERASE_FENCE_ENFORCED=1`.
3. The Read Worker canonical routes: C3 and C1, with **no operator fence** (index.ts:655).
4. Read Worker pages mode: serves published replay artifacts. They must publish only visible effects, or re-check
   at serve time against the artifact's source generation.
5. The session-analysis reader: as 4.
6. The canonical history adapter: covered if 3 and 4 are.

**Producers (derived stores outlive a serve-time verdict, so they need gating plus invalidation on a verdict change).**
- P1: the search index (search-index, consumer, search-jobs, large-read, staged-reconcile, canonical-stream-projection).
- P2: output and digest facts.
- P3: relayfacts backfill.
- P4: session analysis (evidence and worker; results served by /analysis).
- P5: replay publication (which feeds 4 and 5).
- P6: the session brief (via C3, C1 and C4; served by /summary).
- P7: search features.
- P8: pipeline reconcile and adapter (pointer reconcile).
- P9: the ingest, seed and courier tails (writer side).
- Not canonical: buffered-search-feed and owner-buffered.

**Readers that build chunk keys themselves** (sessions-buffered-drain-materialization, grep at 6d60dc4f). Each needs
a verdict, or an argument that it cannot serve an enrolled org's drain effect:
- the Bob Costas session input (src/bob-costas/session-input.ts:227);
- the session-brief input (src/session-brief/input.ts:231);
- alleyoop manifests (:670);
- the pipeline relayhistory-transform (:514) and parked (:66);
- publication-image (:147), which copies base chunks forward;
- session-pipeline pointer (:258).

**Deltas on the readers above** (sessions-buffered-drain-materialization, static call sites, lander checks at 6d60dc4f):
- **Bob Costas, the brief input and relayhistory-transform** consume chunk content. Their derived outputs, and the
  publish and read gates on those outputs, still need tracing.
- **publication-image `baseCopies`.** A copied hidden chunk must keep its effect identity (chunk key to effect row),
  or be refused before publication.
- **Corrections:**
  - alleyoop/manifests.ts:670 is a HEAD that validates metadata; what that validation authorizes needs tracing.
  - parked.ts:66 is a DELETE in deleteParkedSession, which is cleanup. Its key isolation from live chunks needs
    checking.
  - pointer.ts:258 probes whether manifests exist across dates; the downstream pointer selection needs tracing.
- **Open:** whether an enrolled org can reach these paths at all, and caller-visible closure. Nobody is assigned to
  trace them yet.

**Not traced:** raw `getObject` readers over `raw/` outside these helpers, and src/migration (legacy-export,
neon-s3-sync, neon-s3-erasure). A targeted grep is owed before W2 is ruled.

**Consequence for scope (for the lander).** W2 as a full reader contract touches 4 choke points, 6 serving paths
and 7 derived producers. A narrower option for wave 1 would apply that contract only to the paths that can serve an
enrolled org during the hold, and keep every derived producer from consuming an enrolled org's canonical entries
beyond its baseline until the bridge sweep has settled visibility. Whether that is sound depends on the producers'
triggers (fan-out or queue), which is not yet traced.

### Evidence and ruling state

- **SQL-only erase finding, pinned** (review/buffered-drain-materialization @ f6cfa827, "race with a SQL-only
  erase"). A drain manifest PUT is parked after the last check, a SQL-only erasure source commits, and the PUT
  resumes. Nothing on S3 moves, and the stage is marked drained with no re-arm. The bytes are readable at once, and
  the S3-only verifier passes. No S3-side check can exclude a SQL-only erase, so the SQL visibility decision is
  necessary.
- **Lander ruling 8c1c6f7eb8f4.**
  - W2 is cleared for a revised design and an isolated synthetic proof only.
  - B goes in a new forward migration, slot unassigned (062400 is T51's). It must close admission AND publication,
    and distinguish verified_rollback from a completed cutover.
  - R is only a candidate safe point until pending direct and drain effects are accounted for.
  - A's late-install versus withdrawal race still needs proof at the readable-byte boundary.
  - Wave 1 stays held.

### Isolated synthetic proof (PGlite, every migration, real 062340 triggers; stand-in schema only)

`src/session-ingest/__tests__/cutover-visibility.pglite.test.ts` (8 tests) pins:
- the capture trigger records a real source-table write with an xid and no session scope;
- erase first, after the bound: the publish refuses;
- an erase before the bound: the publish is allowed;
- publish first: the erase's own commit revokes, so pre-IO says visible and post-IO says revoked, with no replay;
- scope is org-wide with 062340 as it is (option i), and another org is unaffected;
- snapshot ordering;
- publish refuses after the release;
- the installer race: the withdrawal's SQL `_install` plus `verified_rollback` leaves a paused installer unable to
  commit its request (55000).

**Owed, needing the reserved PG17 lane (claim-ci):**
- the two-connection orderings: a publish blocked by an in-flight erase that holds the key SHARED, and the reverse;
- the interleaving where the xid is taken before commit.

**Owed, needing reader stand-ins (C1/C3):**
- the readable-byte boundary for the late-install race and the T97 parked direct writer.

### Drain-side synthetic proof and its two findings (sessions-buffered-drain-materialization, 585770d2)

`cutover-visibility.synthetic.test.ts` on review/buffered-drain-materialization (8 pass, test-only) runs the stand-in
at the drain's marker PUT, with a test reader that checks the verdict before and after IO. Each read happens right
after resumption and before any repair. The cases:
- erase first, with a mixed stage (s1 served, s2 never served);
- publish first, revoked at once;
- a read in flight across the erase commit fails post-IO;
- a user-scope erase;
- a crash before the publish;
- a lost publish ACK;
- a late drain after the token bump;
- a pre-export erase.

- **F1, agreed: a terminal per-session outcome.** A stage with one refused effect never ends today, because
  marker_failed is not terminal. Fix: the stage's create-only marker carries per-session results, for example
  `{s1: visible, s2: refused_erased}`. A stage whose every effect is decided (visible or refused) is terminal, the
  checkpoint passes it, and the refused sessions' orphan bytes are re-armed. The marker remains a projection: the SQL
  rows stay authoritative, and the marker is written only after every effect's publish has returned a terminal
  answer.
- **F2, agreed: derive the effect from the chunk, not from the bounded manifest index.** The `relayhistory_live`
  batch index keeps only the last 64 batches (writer.ts REMEMBERED_BATCHES), so an older chunk has no mapping. That
  fails closed but loses availability on long sessions. Fix: the effect row records the chunk key (its embedded
  source sha256) at publish, and the reader's batched verdict is keyed by the chunk keys it is about to GET. That
  needs no manifest index and survives lost ACKs, because the chunk key is deterministic.

### Installer withdrawal and paused direct writer: synthetic proof (lander: synthetic proof only)

`withdrawEnrollment(install_failed)` now consumes the request in SQL before its S3 CAS: `_install` (idempotent),
then `_release(verified_rollback, detail 'enrollment_withdrawal')`, then the CAS. Any failure is
`enrollment_consume_failed` and withdraws nothing, so the org stays fenced. The proof is
`cutover-withdrawal.pglite.test.ts` (3 tests), on real 062320/062340 SQL, a real ledger-s3 with `orgBridge`, and a toy
layout with two labelled toy readers:
- **The paused installer resumes after the withdrawal.** Its `_install` refuses (55000), no hold is opened, readers
  see only the pre-cutover bytes, and the org is back to its single pre-cutover writer.
- **A crash between the withdrawal's `_install` and its rollback.** The org is held in SQL and enrolled in S3, so
  both writers are fenced and nothing new is readable. The rerun finds the live hold of the request, releases it and
  withdraws.
- **A paused direct writer** that claimed before enrollment and whose bytes land after the baseline capture. Its
  commit is refused while held. **Today's reader serves its bytes (the gap); the W2 rule (2) does not.** An entry
  that landed before the baseline capture is pre-cutover state: it is erased through its owner stub like any other.

### Ruling state (latest)

- **W2 verdict 252339171875885056.** The revised design and the isolated synthetic proof may proceed.
  - The seven reader constraints stand, including the identical-pointer cursor regression and terminal fence
    verdicts on failed reads.
  - Erase ordering follows 79431c4b: SQL decides visibility per effect, and the drained marker records terminal
    per-session outcomes.
- Production reader wiring, grants, the migration and release remain held. B needs an unassigned forward slot
  (062400 belongs to T51). The PG17 two-connection orderings wait for the reserved lane. Wave 1 is held.

### Narrow wave 1: Read Worker and read-API routes (static trace at 6d60dc4f; lander 16ff7d4938ce)

**Finding: no Read Worker route runs the operator fence (`ingest_operator_runtime_erased`) before or after IO.**
The Worker builds its app with no `operatorErased` (packages/session-read-worker/src/index.ts:655-691; see also its
comment at :928). The hosted Lambda binds the fence only for `entry === "service"` with
`SESSION_ERASE_FENCE_ENFORCED` (src/session-read-api/lambda.ts:749). The only erase checks on these routes are SQL
tombstones (`session_index.deleted_at`).

| Route | Reads canonical bytes? | Fence today | Reach gate (and fallback) | Enrolled org can reach? |
|---|---|---|---|---|
| GET `/v1/canonical/sessions/:id`, raw (default) | yes: pointers via PostgREST, then manifests and chunks (W/canonical.ts:413,425) | tombstone pre only; **no post-IO recheck** | `CANONICAL_READ_ENABLED=true` (live in wrangler.jsonc:68); service bearer `session_directory_search_worker` with an org claim; **no org allow-list**; it runs before the auth and config step; errors give 501, which the caller treats as "fall back" | **Yes**, for any org Cloud mints a service token for |
| same route, pages mode | published replay pages (derived) | publication `deleted_at` pre and post | `CANONICAL_READ_MODE=pages` | Config-dependent |
| GET `/v1/canonical/analyses/:id` | derived analysis-cache objects | SQL claim pre; publication re-read post | `CANONICAL_READ_ENABLED` and pages mode | Config-dependent |
| GET `/v1/sessions/:id/events`, hosted canonical branch | yes | `hostedFenced` is a no-op (`operatorErased` unbound, app.ts:1042); post: tombstone plus partial recheck | `READ_API_CANONICAL_EVENTS_HOSTED`, the `READ_API_CANONICAL_EVENTS_WORKSPACES` allow-list (empty means none); otherwise ClickHouse | Config-dependent (allow-list) |
| `/timing`, `/turns`, `/metadata` | yes | tombstone pre only | the `READ_API_DIRECTORY_WORKSPACES` canary (empty in wrangler.jsonc:52), the raw store; otherwise 501 | Config-dependent (canary) |
| `/summary` (long fallback) | derived summary objects | tombstone | the brief and summary-fallback flags, canary | Config-dependent |
| `/analysis` | derived result objects | **none** | `READ_API_ANALYSIS_ENABLED` (Lambda too) | Config-dependent |
| `/v1/delivery/records` | babysitter retention buckets | none | `READ_API_BABYSITTER_EVIDENCE=on` | Config-dependent; overlap with v1 prefixes is UNKNOWN |
| `/catalog` | yes | middleware (self-host only) | self-host only | No |
| search, list, facts and coordination routes | no canonical reads found (ClickHouse/SQL) | none | own flags | n/a |

No route passes chunk bytes through raw: chunks are decompressed in the Worker and returned as projected rows,
including the full record payload.

**Where the fence has to go for W2:**
- W/canonical.ts between :307 and :358, and again before each `Response.json` (:388, :532);
- analysis-cache.ts before :125 and :139;
- app.ts:855, by binding `operatorErased` in index.ts:655, which covers timing, turns, metadata, summary, analysis
  and events;
- the existing hosted-events post-check at app.ts:1212.

The `/v1/canonical/*` routes skip `createReadApi`, so they need their own SQL check. The `ingest_operator_runtime_erased`
grant found is to `bulls96_read_api` only (050020:361), not to the PostgREST service role.

**UNKNOWN (deploy-time):**
- the live `CANONICAL_READ_MODE`;
- the live hosted-events, directory-canary and raw-store flags, and whether the raw-store secrets are deployed;
- which orgs Cloud mints `session_directory_search_worker` tokens for;
- whether the babysitter key root overlaps canonical prefixes;
- the partial-canonical branch (6e37080f), which was not reviewed here.

**Consequence.** For the narrow option, `/v1/canonical/sessions/:id` in raw mode is reachable by an enrolled org with
no fence after IO. It must either be made unreachable for enrolled orgs (refused before any read) or get a fence
before and after IO. The other routes depend on configuration, so their reachability has to be proven from the live
values, which are not in this repo.

### Narrow wave 1: derived producers (static trace at 6d60dc4f) and the first visible byte

**Finding: no producer checks an org-level erase.** Every guard keys on the `sessions.session_index` pointer rows
(`deleted_at`, revision, epoch) or on the operator erase fence. A W2 revocation that commits in SQL without
tombstoning or deleting pointers is invisible to all of them.

| Producer | Trigger | Output, and who serves it | Erase today | Read-time fence | Replay guard |
|---|---|---|---|---|---|
| P1 search index | SQS S3 events, committed wake/catch-up, large job | ClickHouse/PG/OpenSearch rows, served by `/v1/events` and session events | erased only by the next pass with no live keys (later); synchronous under the operator erase | `liveness.erased` = every pointer tombstoned; a hard-deleted pointer counts as **not erased** | scope advisory lock plus live snapshot; the large job re-checks epoch and fingerprint |
| P2 output/digest facts | inside the P1 pass | facts tables, served by `/v1/sessions/output` and `/v1/digest/daily` | only by P1's erased branch or the operator purge | **none** | as P1 |
| P3 relayfacts backfill | manual CLI | local files, not served | never | n/a | a rerun sees live pointers only |
| P4 session analysis | schedule/tick, POST `/analysis` | analysis objects plus a job row, served by GET `/analysis` | **synchronous**: a pointer tombstone trigger deletes jobs and tickets the objects | live pointer required | lease plus pointer-set revision |
| P5 replay publication | P1 consumer, large job | read-projection objects plus a publication row, served by Worker pages mode | **synchronous** epoch bump on a pointer change; objects stay until the byte erase | live pointer plus matching epoch and fingerprint | re-capture plus publish CAS; objects from a failed CAS are orphaned |
| P6 session brief | indexer/sweep wakeups | `session_briefs` row, served by `/summary` | **synchronous** forget trigger | live pointer plus exact revision | FOR SHARE live-set equality |
| P7 search features | no non-test wiring found | feature tables, no read consumer found | retire only | n/a | page CAS |
| Bob Costas | summary stages | encrypted summary objects plus a `session_summaries` pointer | **no forget trigger**; only the operator purge | stale-revision check only | none found |
| publication-image `baseCopies` | publication prepare | **copies base chunks into a new canonical prefix**, then enqueues object-landed | checks `deleted_at` at prepare only, with no re-check before the copy | n/a | **none**: queued work can rebuild canonical bytes after an erase |
| Migration tools | operator | neon-s3-sync writes canonical bytes; legacy-export reads manifests; neon-s3-erasure deletes bytes | n/a | n/a | n/a |

**First externally visible byte** (sessions-partial-canonical, traced at 11c1c655):
- Every read-API canonical serving path buffers the whole verified scope before sending its first byte, so a C3
  verdict after the scope loop protects them all.
- Pages mode exposes its bytes at P5 (publication), not at the request.
- Durable writes before the scope ends:
  - staged-reconcile commits index rows per write batch, BEFORE its final stamp re-read, so a verdict must precede
    each write-page commit, or those rows must stay invisible until the final stage;
  - Bob Costas and the brief input stream chunks into model requests;
  - publication-image's first durable write is the copy itself.

**Design consequence: express W2 revocation as pointer tombstones as well.** The synchronous paths (P4, P5, P6, the
tombstone checks on the read routes) already revoke at a pointer tombstone, in the same transaction. So the W2
revocation should, for each session an erase covers, tombstone that session's `session_index` pointers in the
erase's own SQL commit. Concretely, the 062340 capture path, extended with scope (option ii), would set
`deleted_at`, under the same key. That gives immediate revocation wherever a pointer check exists. The paths that
stay open need their own gates:
- P1 search treats a hard-deleted pointer as not erased, and a SQL-only change enqueues no wake;
- P2 has no read fence;
- Bob Costas has no forget trigger;
- publication-image baseCopies does not re-check before its copy.
Each one needs a serve-time gate, or must be shown unreachable for an enrolled org. Until then, the narrow option is
**not closed**.

**UNKNOWN:**
- whether publication-image's prepare and register refuse on an erase fence between prepare and copy;
- where Bob Costas summaries are served;
- whether the byte eraser's listing covers `normalized/read-projection-v1`, `normalized/session-analysis-v2` and
  `summary/*.enc`;
- what enqueues a P1/P2 pass after a SQL-only change;
- the hosted (non-self-host) operator-erase wiring;
- brief-document outbox retirement;
- whether semantic-copy reads v1 bytes.

### Narrow wave 1: raw-key readers and copying producers (sessions-buffered-drain-materialization, static at 6d60dc4f; enrolled-org reachability not traced)

| Reader | SQL access | Last point to withhold bytes | Streams? | Revocation of what it derives |
|---|---|---|---|---|
| Bob Costas (`session-input.ts:227`) | HoopDb (handler.ts:56) | before `summarizer.summarize` (handler.ts:241, an **external model call**) | buffered | rows through the purge catalog, objects through prefix erasure; **a prompt already sent cannot be revoked** |
| session-brief input (`input.ts:231`) | HoopDb | before `summarizeSessionInput` (worker.ts:229, external) and publish | buffered | the purge catalog (briefs, briefDocuments); **the model prompt and the analytics event cannot be revoked** |
| relayhistory-transform `readRelayhistoryExport` (:514) | none | before its return, or per chunk | buffered | normalize output only through prefix erasure; it has no production constructor |
| **publication-image baseCopies** (:147-173) | PublicationRpc (prepare and register before the copy) | before the copy loop (:163) | no | **none found per session**: the self-host eraser refuses generation locations, and publication-gc removes only whole retired generations. It needs the effect identity carried to the new key, or a refusal before :163 |
| alleyoop manifests (:670) | HoopDb | HEAD-only sealing check; the status and base routes return manifest JSON, never chunk bytes | whole bodies | session prefix and queue rows; parked copies have a 30-day TTL |
| parked `deleteParkedSession` (:66) | none | cleanup only, never served | n/a | it deletes only parked-manifest chunks that are not in the live manifest (a set difference) |
| pointer `findMovedSibling` (:258) | HoopDb plus an advisory lock | HEAD probes of manifests only | n/a | it writes the pointer selection every consumer trusts; the purge catalog covers it, and a manifest delete tombstones it |
| migration: legacy-export --verify | Neon read-only plus the privacy role; fenced scopes are skipped before the read | stdout report only | buffered | n/a |
| migration: neon-s3-sync and neon-s3-erasure | sync reads manifests only and rebuilds chunks from Neon; erasure only lists and deletes | n/a | n/a | n/a |

None of these sends chunk bytes progressively to a client. **For external sends (model providers, analytics) the
verdict must precede the send**, because nothing can revoke them afterwards. With no revocation found:
- publication-generation copies;
- normalize output;
- anything already sent to an external model or to analytics.

### Ordering after the last visibility read (lander 8227a0ec7f22 and 93449d69a3f3)

A standalone check before a send or before a copy loop leaves this interleaving open: the last visibility read, a
park, a covering erase, then the resume. Proven per class in `cutover-visibility.pglite.test.ts` (now 10 tests):

- **Copies (publication-image baseCopies) can be closed by inherited effect identity.** The destination records the
  source effect (kind, digest, session), and serving or republishing the destination resolves that source effect's
  verdict. A copy that lands after the covering erase (an object PUT cannot be conditioned on SQL) is therefore
  revoked, and never served or republished. Requirement: the inherited identity is written with the copy and checked
  by every reader and republisher of generation locations.
- **External sends (Bob Costas and the session-brief model calls, the brief's analytics capture) cannot be ordered
  against an erase.** Nothing conditions an external call on SQL, and nothing revokes it afterwards. The test shows
  the interleaving sending revoked input. These paths are therefore **EXCLUDED for enrolled orgs**: the worker refuses
  an enrolled org before any read, so the same interleaving sends nothing. That exclusion must be **verified**
  (deploy-time evidence that the refusal is in the running worker) before enrollment.
  - Residual, outside W2: a worker that read "not enrolled" before the enrollment PUT works on pre-enrollment
    content. That is the same erase-versus-summarizer race every org has today.
- **Any other path that cannot enforce the ordering is excluded from enrollment until its exclusion is verified.**
  Candidates from the traces:
  - P2 output/digest, which has no read fence;
  - P1 search under a SQL-only change, where nothing enqueues a pass;
  - normalize output, which only prefix erasure removes;
  - the unfenced Read Worker routes, unless they get a fence before and after IO.

**Ruling state.** 062340 records the xid and the affected org, and xid magnitude cannot establish commit order. The
publish snapshot must be fresh after the exclusive lock, and verdicts fresh after IO. **Revocation stays org-wide
for the affected org** until an authoritative narrower scope exists; the scope columns remain a proposal. The PG17
fixture at 8b7fc40e waits for claim-ci's window. Wave 1 is held.

### The last verdict → external send interval, and the caller of inherited identity (lander c87b55a16c86)

**External sends.** The interval from a sender's last visibility verdict to its external send is uncloseable: a
delivered payload cannot be revoked. So a claimed exclusion needs **evidence that an enrolled org cannot reach the
send at all**, and that includes queued and replayed work. Required evidence (none of it is built; design only):
1. **The refusal is at execution, not at enqueue.** Each sender (Bob Costas summary stages, session-brief
   briefTick, the brief analytics capture) reads the org's enrollment fresh, immediately before reading any canonical
   byte, and refuses when the org is enrolled. A job queued before enrollment, and a retry or replay after it, hits
   the same execution-time refusal.
2. **What can still be sent.** Only a run whose refusal read happened before the enrollment PUT can reach the send.
   Such a run reads pre-enrollment content, and its erase race is the one every org has today: nothing W2 publishes
   is in it. This interval stays explicit and is **not** claimed closed.
3. **Deployment evidence.** The refusal is in the running worker revision for every sender, and no other code path
   invokes the summarizer or analytics for canonical input. That needs a caller inventory of
   `summarizer.summarize`, `summarizeSessionInput` and the analytics capture.

**Copied bytes: the caller reads that enforce inherited identity.** A publication generation's chunks are served
through its `session_index` pointer by the canonical readers, so the inherited-identity check has to run at:
- the read-API scope read (C3 `snapshotWithLimits`, with the C1 per-entry verdict): it maps a generation chunk key
  to its recorded source effect;
- the Read Worker `/v1/canonical/sessions/:id` (W/canonical.ts), which bypasses C3 and needs its own check;
- the republisher, publication-image itself: before copying a base chunk into a newer generation, it resolves the
  base chunk's (inherited) effect verdict, so a revoked effect is never carried forward. A copy that still lands
  after the erase is covered by the serving checks above.
- Every producer in the trace that reads through these readers (P1 to P7) inherits the check. Any that reads
  generation chunks by raw key needs its own.

### Lander clarifications (105216e28735, relayed by sessions-partial-canonical)

1. **P5: the publication is the first durable copy, and every later page response is a separate disclosure.**
   Required fixture: publish a page, commit a revocation, then request the same page before cleanup; it must not be
   served. The verdict therefore belongs at the page-serving read too, not only at publication.
2. **Staged search: a check before each write-page commit still races an erase** between the check and the commit.
   Either trace what serializes them (an advisory lock, a CAS, or the same transaction), or keep committed pages
   invisible until a guarded publication step. Under W2, that step would be a publish-style transaction: the org key
   EXCLUSIVE, then the verdict, then flip visible, which is ordered against every erase as in (1) above.
3. **Buffered responses: the FINAL (post-IO) verdict is the read's ordering point**, and revocation during the IO
   must be exercised. sessions-partial-canonical's F3 and F7 (partial-canonical-events.test.ts, on their branch)
   commit the operator fence during the object read, on successful and failing reads, first and cursor pages, and
   expect 404 `session_fenced` with no content. A W2 verdict would sit at the same point.
4. **Every producer observation is PROVISIONAL until its actual commit and send paths are traced.** That covers
   staged-reconcile, Bob Costas, the brief input, publication-image and P5. The producer and raw-key reader tables
   above come from static call-site traces and file headers, not from end-to-end commit or send traces.

### The enrollment boundary for in-flight external-send jobs (lander 54b45e7bdf80; design, no proof yet)

The exclusion test starts with the org already enrolled. The open case: a model or analytics job passes its "not
enrolled" check, parks, the org is enrolled and a covering erase commits, then the job resumes and sends.

**Proposal: make the sender's exclusion key on the SQL hold, and hold the org key SHARED from the check to the send.**
- Each external-send job (Bob Costas summary stages, briefTick, the brief analytics capture) runs its check and its
  send inside one READ COMMITTED transaction. That transaction takes the org hold key SHARED, checks in a later
  statement for any live hold or any `bridge_complete` history (and the S3 enrollment), and keeps the key until the
  send has returned.
- **What fences the in-flight jobs:** `_install` takes the org key EXCLUSIVE (the 062320 lifecycle). So install waits
  for every sender already past its check, and enrollment only becomes effective at install. A sender that starts
  after install sees the live hold and refuses before reading anything. Queued, retried and replayed jobs are all
  checked at execution, under the key.
- **What the boundary then is:** a parked job either finishes its send before install commits (it reads
  pre-enrollment content, which is today's erase-versus-summarizer race, not a W2 effect), or it refuses. "Enroll,
  then erase, then resume and send" cannot happen, because install cannot commit while the job holds the key.
- **Costs and bounds:**
  - Erasures take the key SHARED too, so they are never delayed by senders.
  - Install, publish (EXCLUSIVE) and release wait for in-flight sends, so a sender must set a `lock_timeout` and
    a maximum send duration, and install inherits that wait.
  - A sender holds a database connection across an external call, which is a throughput coupling that needs a pool
    bound.
- **Order of operations at cutover:** S3 enrollment is written before install, so S3 consumers are fenced first.
  Then install fences the SQL-side senders. A sender that checks only S3 enrollment is not enough for this boundary,
  because the S3 PUT cannot wait for it.
- **Owed:** the two-connection proof on PG17 (a sender holding SHARED blocks install, and a sender after install
  refuses); a caller inventory of every external send; and deployment evidence. None of this is built.

**baseCopies qualification (not met).** It needs:
- the real destination-to-source binding to be written with the copy and to survive a copy retry;
- every reachable generation reader and republisher to enforce it.
The stand-in shows only the verdict logic.

**Scope of evidence.** The 10 author-run passes in `cutover-visibility.pglite.test.ts` are stand-in evidence only.
The reserved PG17 ordering run (8b7fc40e) is separate.

### The external boundary, pinned (lander 6b1d1deebc42)

**The SHARED-key fence above orders install only against a sender whose DB transaction survives.** If the sender's
session dies (crash, partition, kill), its key goes with it. The install commits, and the sender's process can still
resume and send. Case 4 of `cutover-sender-fence.postgres.test.ts` (written, not run) shows the controlled receiver
observing a request initiated after the install. A timeout or a lost response also leaves remote acceptance unknown
after the lock is released. So that fence is **withdrawn as a guarantee**, and the boundary is pinned as follows.

| Stage of an external send | Guaranteed against enrollment? |
|---|---|
| **Request initiation** | Only with the drain protocol below: no sender process for the org exists after enrollment |
| **Remote acceptance** | **No.** A request initiated before enrollment can be accepted after it: an ambiguous send |
| **Delivery and storage at the receiver** | **No.** It is outside our control; a model provider has no fence we can enforce |

**Drain protocol (proposal: the exclusion of external senders must become effective BEFORE enrollment):**
1. **Deny.** A sender-side deny for the org ships in every sender revision (Bob Costas, briefTick, the analytics
   capture). It is checked at job execution, so queued, retried and replayed jobs are covered.
2. **Drain.** Before `enrollOrg`, the operator proves:
   - every running sender process is on a revision with the deny (deployment evidence, not a flag read);
   - the org has no queued or leased sender job (the job tables or queues empty for the org);
   - every send initiated before the deny has resolved, or has been waited out to its maximum send duration plus
     the client timeout.
   Only then is the org enrolled.
3. **Ambiguous sends.** A send initiated before the drain completed whose response was lost is treated as
   **accepted**. Its input is pre-enrollment content, and its erase race is the one every org has today. W2 claims
   nothing about it.

**If acceptance after install must be excluded, it needs a receiver-side fence**, meaning a receiver that refuses a
request carrying a stale fencing token. That is possible only for receivers we operate, such as our own analytics
ingest, and **not for third-party model providers**. Without one, the strongest claim is "no request initiated after
the drain completes". Remote acceptance and delivery are not covered.

**Not qualified by the stand-in tests:** baseCopies, and the real send paths.

### PG17 synthetic proof receipts (claim-ci windows; stand-in only, not qualification)

| Window | SHA | Result | Notes |
|---|---|---|---|
| linuyc-cvis-8b7fc40e-20261128T123823Z | 8b7fc40e | rc 1, 3 pass / 1 fail / 0 skip | case 3 failed on its auxiliary `pg_snapshot_xmax` claim (xmax = latestCompletedXid + 1); the revocation verdict was not reached |
| linuyc-csend-7100a96b-20261128T163832Z | 7100a96b | rc 0, 4 / 0 / 0 | sender fence; case 4 order `sender_checked → session_lost → install_committed → receiver_accepted:after_install` **demonstrates the DB-session-loss gap** |
| linuyc-cvis-534b62ac-20261128T164554Z | 534b62ac | rc 0, 4 / 0 / 0 | **case 3 revocation verified**: the xid8 order of the two transactions' own ids, the early xid invisible in the publish snapshot, one committed history row under B's xid, then revoked |

Logs: `~/.agent-tmp/cvis-run.log` (sha256 9368111…), `~/.agent-tmp/csend-run-7100a96b.log` (5fa6628…),
`~/.agent-tmp/cvis-run-534b62ac.log` (1bbd1f8…). Each run left no containers with its prefix.

## W2 reader refusals and landing order (review/w2-integrated @ f3e11e09)

- The closed refusals at C1/C3 (canonical-projection.ts, canonical.ts), as the lander ruled in e4f1e656c898:
  - `scope_revoked`: terminal. It is never fallback-eligible and is classified like `session_fenced`.
  - `scope_not_yet_visible`: retryable 503, with no History fallback and no content.
  - `visibility_unavailable`: a failed verdict lookup. Retryable 503, no History fallback, and kept distinct from
    not-yet-visible in telemetry.
- C3 checks the gate per manifest before the IO, then once over every served chunk key after the pointer re-read (the
  scope-level final verdict).
- **Landing-order dependency** (sessions-partial-canonical, 911426c7e970): on the hosted Lambda path,
  `partial-canonical-policy.ts` classifies by reason code. None of the three codes is in its sets today, so each falls
  to `invalid`, the first-page 501 `session_partial`, which is History fallback (fail-open).
  - Wiring the gate into C3 (passing `CanonicalDeps.visibility` from any production caller) must NOT ship before that
    classification successor lands, or the two must land in the same landing.
  - The classification successor maps `scope_revoked` to terminal, and both 503 codes to 503 with zero History calls,
    on first and cursor pages, with the post-IO operator fence ahead of all of them.
- Cursors: until the verdict feeds `canonicalSourceGeneration`, a cursor page re-runs the final verdict, so it is
  refused rather than served stale. The cursor continues rather than returning 409 across a visibility change.
  Acceptable for wave 1 only if the refusal is terminal on cursor pages too (pinned in the route receipts).

## Wave 1 option (c): enrolled orgs excluded from search and derived reads (lander 6172c3a17a75, 29978534a0d3, 543802fb7722)

Candidate design for the offline wave-1 branch. Guarded publication, option (a), is the follow-up.

- **Enrollment lookup**: `enrolledOrgLookup` (org-bridge-gate.ts) does a fresh read of the org's enrollment object at
  every call, never cached. `enrolled` means excluded; withdrawn or absent means served. An unreadable or invalid
  object throws, so every caller fails closed.
- **Producer** (search-index.ts, `SearchIndexDeps.enrollment`):
  - The check runs at execution, under the scope locks, BEFORE the skip-current fast path, the pre-read, the
    streamed reconcile and staged runs. Lander regression 69368e2b1026: skip-current previously answered
    already_current and kept every row.
  - An enrolled org's scope is withdrawn wholesale (index rows, staged runs, output facts, CH and PG), recorded
    incomplete (`needs_full=1`) with reason `org_enrolled_search_excluded`, and nothing is written.
  - A lookup failure throws, so the message retries and nothing is written.
- **Reads** (c2): `assertOrgSearchServable` (session-read-api/search-exclusion.ts) runs after the operator fence,
  which keeps precedence, and before any index or derived-fact read.
  - Enrolled gives `409 search_excluded / org_enrolled`: terminal, no History fallback, no content, with or without
    a search state row or stale rows.
  - A failed lookup gives `503 backend_unavailable / enrollment_unavailable`.
  - Neither is 501.
  - Route wiring and the policy mapping: sessions-partial-canonical, on its branch.
  - A session that the producer recorded `needs_full=1` reaches the partial-canonical path. That path reads canonical
    objects, gated by the operator fence and W2, never the index. The exclusion applies to the ordinary index path.
- **Routes to exclude for an enrolled org.** The inventory is by sessions-partial-canonical, bceed4ea5aa7, static at
  e835d222; starred items are re-verified.
  - `/v1/sessions/:id/events` (the ordinary index path);
  - `/v1/events`;
  - `/v1/sessions/output` (CH has no erasure check);
  - `/v1/digest/daily` (CH has no erasure check);
  - `/v1/sessions/summaries/search`;
  - `/v1/coordination/overlaps`;
  - *`/v1/coordination/advisories` (no erasure check at all);
  - *`/v1/session-intel/workspace` (alerts have no erasure check);
  - *`/v1/relayfacts` and `/v1/relayfacts/:topic` (no erasure check);
  - `/v1/sessions/:id/summary`;
  - `/v1/sessions/:id/analysis`;
  - `/v1/sessions/:id/timing`, `/turns`, `/metadata`, `/catalog` (liveness checked before the object read only);
  - `/v1/delivery/records` (write-side deletion only).

  The three starred hosted-Lambda routes serve session-derived content with NO erasure check, so they need a guard
  or a verified exclusion before enrollment whatever W2 decides. Directory routes carry transcript-derived text
  (title, taskTitle, summary, shortSummary, branch, repo, project) and are not exempt by content class. Their
  disposition is the lander's.
- **Trade-off, for the rollout decision**: while an org is enrolled, search, ordinary session event pages, output,
  digest and the derived routes above are UNAVAILABLE for it (409), not degraded. Only the W2-gated canonical partial
  path serves its sessions. This is customer-visible.
- **Prerequisite before any enrollment**: verify the exclusion in the actual running producer and route revisions
  (the same drain rule as the external senders). An exclusion that exists only in code is not one.
- **The guarantee is the route exclusion; the producer exclusion is hygiene** (sessions-s3-admission-fence,
  80cea8cd0ea7). A producer pass that passed its enrollment check just before an enrollment can still write after
  it: the same check-to-commit boundary as the external senders. So serving safety rests on `assertOrgSearchServable`
  at every listed route. The producer exclusion only keeps the index clean and stops new derived rows.
- Ruling input on the route list (the lander decides):
  - the fence owner puts directory routes IN (their title, taskTitle, summary, shortSummary, branch, repo and project
    are transcript-derived), and the three unguarded hosted-Lambda routes IN whatever W2 decides;
  - `/v1/sessions/users` IN (`topProjects.name` is project text);
  - `/sources`, `/activity` and `/summaries/activity` carry no transcript text and may be OUT for a minimum.
- **Measured on the real route** (claim-ci window linuyc-w2route-91a2a11a-20261129T045558Z, closed RED, one attempt):
  while a revoked scope's rows were durable, `GET /v1/events` answered 200 with them. The write-to-delete interval
  (a paused or stalled withdrawal, or a lost acknowledgment before the retry) cannot be closed on the producer side,
  so the route refusal is the guarantee. The fixture keeps this as a `test.failing` regression until the route
  refuses.
- **Lifting the exclusion is a gated, recorded transition, never a side effect of enrollment state**
  (sessions-s3-admission-fence d46ef5329475, sessions-partial-canonical 8391ec988df0). This is a release-gate item for
  the lander's ruling, with two cases:
  1. *Withdrawal* (`install_failed` or `verified_rollback`): the exclusion lifts. Gate the withdrawal on zero settled
     or revoked effects for the org, or on invalidation verified complete in every listed derived store (search,
     output and digest facts, briefs and summaries, relayfacts, advisories, session-intel, analysis results).
  2. *After `bridge_complete`*: the enrollment stays `enrolled` at G, so as wired the exclusion NEVER lifts, and
     search, events, output, digest and the derived routes stay 409 permanently for a cut-over org. The design needs
     an explicit exit, or an explicit product decision that the exclusion is permanent. The exit would be a later
     "search re-enabled at G" record, written only after every revoked effect's derived rows are verified invalidated
     in every listed store AND post-cutover erasures invalidate those stores synchronously (the operator erase does
     so for search).
- **Engineering ruling on lifting the exclusion** (lander 778c9735fc27):
  - Target an explicit, generation-bound re-enable record. Fail closed until invalidation is verified in ALL listed
    stores and subsequent erasures maintain it.
  - A withdrawal also needs a recorded transition: zero settled or revoked effects for the org, or verified all-store
    invalidation.
  - A permanent 409 for customers is NOT an accepted default; it would need an explicit product decision.
- **Correction on the producer's withdrawal** (sessions-partial-canonical 3d055797cddf, E2): `invalidateDirectoryEvents`
  only sets `session_directory.event_projection_ready = false` (hoopdb/session-directory-events.ts). The projected
  values that `writeDirectoryEvents` / `writeDirectoryCatalog` wrote from canonical reads (titles, task titles,
  summaries, catalog branch/repo/project), revoked effects included, are NOT cleared. Earlier commit messages said the
  producer "invalidates the directory events"; that removes readiness, not content. Index rows and output facts are
  withdrawn; directory projections are not. Serving safety for the directory therefore rests entirely on the route
  exclusion. Clearing those values belongs to the derived-store invalidation that the exclusion-lift gate requires.
- Directory routes, per sessions-partial-canonical's N1 matrix (local e134f983, unpublished): `/v1/sessions` (every
  query variant), `/activity`, `/users`, `/:id/sources`, `/titles` and `/summaries/activity` are EXCLUDED. A W2
  revocation never tombstones the pointer, so every `deleted_at IS NULL` filter still admits the session. With this,
  an enrolled org's only served read path is the W2-gated canonical partial path for one session, and only with its
  authority wired. That is customer-visible.

## The enrollment home marker (lander 6fbfb004dd91)

The readers find the enrollment objects through one marker per key root:
`<keyRoot>/.ledger/fence-authority/.enrolled/.home.json`, whose body is exactly
`{"v":1,"kind":"org-enrollment-home","bucket":B,"keyRoot":K}`.

- **Writer:** `ensureEnrollmentHome(store, keyRoot, bucket)` in `src/session-ingest/org-bridge-gate.ts`.
  - It is create-only and never overwrites.
  - A retry finds a marker with the same bucket and key root, and adopts it.
  - Any other existing marker (another bucket, or any other shape) refuses with `enrollment_home_mismatch` and is left as it is.
  - A PUT whose outcome is unknown is settled by reading the key back. If the marker is still absent, it refuses with `enrollment_home_put_unknown`.
- **Who calls it:** the installer (sessions-wave-tooling). It must pass the store it actually writes enrollments to, and that store's bucket.
- **Readers** (sessions-partial-canonical's `verifyEnrollmentHome`) never write the marker. They refuse unless it names their own bucket and key root.
