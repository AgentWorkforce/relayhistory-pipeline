# T139: authority-issued incarnation binding (amendment proposal to decision 0002)

Status: PROPOSAL, revision 3 (revision 2 answers Pipeline's design HOLD at 8aba8f82; revision 3 answers Skip's HEAD-to-commit and key-mapping questions. Later revisions supersede earlier sections where they differ). For review by layered-sessions-pipeline. Code only, offline. No migration is applied and no slot
is reserved (`20261105062360` belongs to erasure). Decision 0002 stays enforced in the existing code until this
amendment is accepted.

## Problem

A session whose upload is deleted by an ordinary (permitted) delete, then re-created, can reuse its revision
numbers. Revision numbers restart in the writer when the manifest no longer exists
(`src/session-ingest/writer.ts nextManifest`).

Two revision-only fences then keep the re-created session invisible to an authorized caller:

1. **Pointer row.** `sessions.upsert_session_index` applies a row only `WHERE excluded.revision > s.revision`
   (20261025000300). A tombstone keeps its revision, so a re-create at revision <= N is `unchanged`.
2. **Directory resurrection fence**, decision 0002 (20261031001000, `session_directory_resurrection_fences`).
   It records each machine's highest revision at tombstone time. `projectSessionDirectory` resurrects only for
   a live pointer whose revision is strictly above it. The search pass then cannot write directory events
   (`directory_event_sources_changed`), and the authorized read stays empty.

Required acceptance (Skip, Pipeline):
- After an ordinary delete, the re-create event itself makes the new marker searchable to an AUTHORIZED caller,
  at the reused revision 1, on both the standard and FIFO queue paths.
- That still holds after delayed predecessor (pre-delete) work resumes.
- A permanent operator erase still refuses the same sequence.

## Why not the earlier candidates

- **Relaxing the revision fence on an ETag difference** (b8b70e27 WIP) is insufficient. An identical-byte
  re-create can reuse the ETag. A delete of the current S3 version can expose older bytes with their own ETag. And
  an ETag says nothing about which incarnation is authoritative.
- **A monotonic writer** (re-created manifests continue above the tombstoned revision) would change the external
  contract: acceptance requires revision 1. It needs its own contract decision and is not proposed here.

## Proposal

### 1. Incarnation is issued by the authority that permits re-creation

The ordinary-delete and re-enable authority is the ingest's selection path:
- `sessions.upload_deletions`, written on deselection or delete;
- re-enablement through `sessions.ingest_set_session_uploads` / `ingest_apply_selection`.

Add a per-logical-session incarnation counter, owned by the same authority:

    sessions.session_incarnations(org_id, workspace_id, source, session_id,
                                  incarnation bigint NOT NULL,          -- current live incarnation
                                  predecessor_deleted_at timestamptz,   -- receipt of the predecessor's deletion
                                  PRIMARY KEY (org_id, workspace_id, source, session_id))

Rules:
- **Default 0.** A session with no row is incarnation 0, which covers every existing session and every legacy
  writer.
- **Deletion receipt.** An ordinary delete of incarnation N records `predecessor_deleted_at` for N, in the same
  transaction as its `upload_deletions` write.
- **Issue N+1.** The authority issues N+1 only when re-creation is permitted: a recorded predecessor deletion
  exists, and there is no permanent erasure fence (`session_erasure_fences`). It does this in the ingest claim
  that admits the first batch of the re-created session. The writer stamps it on the new manifest
  (`extensions["96bulls"].incarnation`) when it creates the manifest (`ifNoneMatch`).
- **Never lowered or reused.** Only the authority moves it, and only upward.

### 2. Pointer rows and resurrection fences compare `(incarnation, revision)`

- `session_index` and `session_directory_resurrection_fences` gain `incarnation bigint NOT NULL DEFAULT 0`.
- `upsert_session_index` applies when `(excluded.incarnation, excluded.revision) > (s.incarnation, s.revision)`.
  This is lexicographic, so a higher incarnation wins at ANY revision, including a reused revision 1.
- `projectSessionDirectory` resurrects for a live pointer whose `(incarnation, revision)` is above its
  machine's fence.
- **Decision 0002, amended:** "a deleted upload never comes back" holds per incarnation. The deleted
  incarnation N never returns, whether through a re-sent event, a stale read or an exposed predecessor version.
  A new incarnation is a new upload, admitted only by the authority.

### 3. Guarded commit-time currency check

Inside the publication transaction, after the upsert statement and before commit, the pointer stage verifies
two things, and refuses with `pointer_not_current` (retryable, rolled back) if either fails:
- **(a)** the object it read is still the live object: a HEAD of versionId, else ETag, as in b8b70e27's
  `IndexDeps.reincarnation.stamp`;
- **(b)** the manifest's incarnation equals the authority's CURRENT incarnation for the session, read
  `FOR SHARE` in the same transaction.

So delayed predecessor work, which read incarnation N before the delete, cannot publish, even when its row
comparison would pass in a race.

### 4. What stays exactly as today

- **Permanent operator erase.** `session_erasure_fences` with the `ingest_erase_fence_index_guard` trigger, and
  the operator runtime upsert. The authority never issues a new incarnation for a fenced session, and the guard
  suppresses any live row whatever its incarnation.
- **Incarnation-0 sessions** (all existing data and legacy writers) behave byte-for-byte as now, since equal
  incarnations fall back to the revision comparison.
- **Delete of the current S3 version exposing older bytes.** The older manifest carries an older or no
  incarnation, so it stays refused, and the semantics case is explicit.

## Revision 2: one serialization point, active authority at commit, single-use receipts

Pipeline's HOLD at 8aba8f82 asked for three things. This revision answers each one.

### R1. One serialization point shared by deletion, reissue and publication, even with no legacy row

A row lock cannot serialize a session that has no row yet. That covers every incarnation-0 session, and a
publication racing the FIRST deletion. So the serialization point is a transaction-scoped advisory lock on the
LOGICAL session, independent of any row:

    k = hashtextextended('96bulls:incarnation' || E'\x1f' || org_id || E'\x1f' || workspace_id
                         || E'\x1f' || source || E'\x1f' || session_id, 0)

- **Ordinary deletion** (`ingest_apply_selection` with p_enabled = false, `ingest_apply_reset`): takes
  `pg_advisory_xact_lock(k)` (EXCLUSIVE) for each affected session, in a stable (sorted) order to avoid deadlock,
  before writing `upload_deletions`.
- **Reissue** (the ingest claim that admits the first batch after re-enable): takes `pg_advisory_xact_lock(k)`
  (EXCLUSIVE).
- **Publication** (the pointer upsert transaction, `upsert_session_index` and the move path): takes
  `pg_advisory_xact_lock_shared(k)` (SHARED). Publications of one session still serialize on the existing pointer
  lock (`scopeLockKey`, `96bulls:pointer`); the shared lock only excludes deletion and reissue.

Every party takes `k` inside its own transaction and holds it to commit. A deletion therefore commits either
entirely before a publication's check or entirely after its commit, never in between.

Lock order, fixed for every path: `96bulls:pointer` scope lock, then `k`, then any row lock.
Deletion and reissue never take the pointer lock, so they cannot deadlock with publication.

### R2. Active authority checked at commit

`sessions.session_incarnations(org_id, workspace_id, source, session_id, incarnation bigint NOT NULL,
PRIMARY KEY (...))`. A missing row means incarnation 0.

An incarnation N is **active** when no deletion receipt for N exists, and none was consumed by a reissue to N+1.
Under `k` (shared), immediately before commit, publication requires all of the following, or it refuses with
`pointer_not_current`, which is retryable and rolled back:

1. the manifest's incarnation (`extensions["96bulls"].incarnation`, absent means 0) equals the CURRENT
   incarnation (missing row means 0);
2. that incarnation is active: there is no `session_deletion_receipts` row for (session, N);
3. no `session_erasure_fences` row (permanent erase; unchanged, and also enforced by
   `ingest_erase_fence_index_guard`);
4. the object read is still the live object (HEAD by versionId, else ETag): the existing currency check.

A pass that read incarnation N before the delete therefore refuses at commit. Its check runs after the delete
committed (the delete held `k` exclusively), and it sees N's receipt. Delayed predecessor work that resumes after
the reissue sees current = N+1 and refuses on check 1.

### R3. Single-use consumption of the ordinary-deletion receipt

`sessions.session_deletion_receipts(org_id, workspace_id, source, session_id, incarnation bigint, receipt_id uuid,
deleted_at, consumed_by bigint NULL, PRIMARY KEY (org_id, workspace_id, source, session_id, incarnation))`.

- Deletion of incarnation N (under `k`, EXCLUSIVE) inserts the receipt for (session, N) with consumed_by NULL,
  ON CONFLICT DO NOTHING. A second deletion of the same N is idempotent: one receipt.
- Reissue (under `k`, EXCLUSIVE) does `UPDATE ... SET consumed_by = N+1 WHERE incarnation = N AND consumed_by IS
  NULL RETURNING`, and sets `session_incarnations.incarnation = N+1` only if exactly one row returned. A
  concurrent or replayed reissue finds the receipt consumed and issues nothing. One receipt gives at most one new
  incarnation.
- Reissue also refuses when an erasure fence exists. Permanent erase never yields a receipt that can be consumed.
- Re-enable (`ingest_apply_selection` with p_enabled = true) deletes the `upload_deletions` row as today. It does
  NOT touch receipts. The receipt is consumed only by the reissue that admits the first re-created batch.

### R4. Fixtures added by revision 2 (offline, inline schema delta in PGlite, both queue paths)

8. **Stale publication while the replacement's delivery is withheld:** a pass reads incarnation N and pauses at
   commit; delete N; reissue N+1; B is written, but B's notification is held back. The paused pass resumes and
   refuses. An authorized read is empty (the tombstone holds). Then B's notification is released and the authorized
   read returns B's marker at revision 1.
9. **Authorized revision-1 reads before and after old work resumes:** the parsed read-API response after B
   publishes, then again after the paused incarnation-N work resumes and refuses. Both return B, never A. Both
   queue paths.
10. **Permanent-erase denial:** the same sequence with an erasure fence. Reissue refuses, so there is no N+1; the
    pointer guard suppresses any row; the authorized read is empty before and after old work resumes.
11. **No-row race:** an incarnation-0 session (no session_incarnations row) has its first deletion race a
    publication. Either the publication commits first and then the delete tombstones it, or the delete commits
    first and the publication refuses. Never a live row after the delete.
12. **Receipt single use:** two concurrent reissues for one receipt give exactly one N+1, and the other issues
    nothing.

Open for review in revision 2:
- The key for `k`: (org, workspace, source, session) versus upload_deletions' (org, workspace, user, origin, source,
  session). Can one logical session span two users or origins? If it can, deletion locks the logical key, and the
  receipt records the deleting user and origin.
- Reset (`ingest_apply_reset`) deletes many sessions in one statement. Sorted lock acquisition keeps it
  deadlock-free; the cost is one advisory lock per session.

## Revision 3: the HEAD-to-commit window, the full writer list, and the key mapping (Skip, after f959bd92)

### Q1. What prevents a permanent erase between HEAD and SQL commit?

In f959bd92 the operator erase did not take `k`. The `ingest_erase_fence_index_guard` trigger checks fences when
the pointer row is written, so a fence committed after that statement and before the publication commits was not
excluded. Fix: **operator erase takes `pg_advisory_xact_lock(k)` EXCLUSIVE** before inserting
`session_erasure_fences`. Publication holds `k` SHARED from before its currency check until commit, so:
- either the fence commits first, and the publication's check 3 (no erasure fence, read under `k`) refuses;
- or the publication commits first, and the erase then tombstones the row as today.
Fixture 10 gains this interleaving (erase blocked on `k` while a publication is between HEAD and commit).

### Q2. What prevents a same-incarnation object replacement between HEAD and commit?

No database lock can: the replacement is an S3 PUT by the ingest writer (a CAS with ifMatch / ifNoneMatch), not a
SQL statement. The design does not try to exclude it. It makes the window harmless:
- **Same incarnation means the same upload.** Publishing the just-superseded object of the SAME incarnation does not
  violate decision 0002: it is not deleted content. The newer object has its own event (writer or forwarder, plus
  the reconcile backstop). Its pointer work is serialized after this publication by the pointer scope lock, and it
  republishes the newer revision.
- **Identity is the S3 versionId on hosted** (the bucket is versioned). Check 4 compares versionIds, so equal ETags
  on distinct uploads cannot be confused there. The ETag is only the fallback where no versionId exists (fs or
  self-host stores). There, an equal single-part ETag means equal bytes, so publishing either object yields the same
  content. Multipart ETags are not content hashes, so a store without versionIds and with multipart manifests is
  OUT OF SCOPE for check 4 and must be stated as a deployment constraint. Manifests are small single-part PUTs
  today.
- **Across incarnations** the window is closed by `k`: reissue takes `k` EXCLUSIVE, and check 1 runs under `k` SHARED.

### Q3. Which writers take `k`

| writer | lock on k | what it writes |
|---|---|---|
| ordinary deletion: `ingest_apply_selection` (disable), `ingest_apply_reset` | EXCLUSIVE, sorted by key | upload_deletions, session_deletion_receipts |
| reissue: the ingest claim admitting the first re-created batch | EXCLUSIVE | receipts.consumed_by, session_incarnations |
| operator permanent erase (new in revision 3) | EXCLUSIVE | session_erasure_fences |
| publication: upsert_session_index, the move path, the operator runtime upsert | SHARED | session_index |
| re-enable: `ingest_apply_selection` (enable) | none needed | deletes upload_deletions only; issues nothing |
| ingest manifest PUT (S3) | none (not SQL) | the object; see Q2 |

### Q4. How the key maps to user- and origin-scoped deletes

`upload_deletions` is keyed (org, workspace, user, origin, source, session), and `k` and the incarnation are keyed
(org, workspace, source, session). Mapping:
- A user- or origin-scoped deletion locks the LOGICAL session's `k`. That is coarser, never finer, so it can only
  over-serialize.
- The receipt records the deleting (user_id, origin_id). Reissue consumes it only for a claim from the SAME
  (user, origin), so one user's delete can never let another user's upload start a new incarnation.
- When two (user, origin) pairs upload under one logical session id (not expected: session ids are per-harness
  UUIDs), a deletion by one pair does not make the other pair's live pointer rows inactive. Active authority (check 2)
  is evaluated per (session, incarnation, user, origin) receipt. OPEN for Pipeline: confirm the pointer row carries
  enough identity (session_index has machine_id; the user and origin are reachable through the ingest ledger) or
  restrict incarnation to single-owner sessions.

## Measurement (T139 sizing)

- **Refused attempts:** a structured `pointer fence refused live write` line carrying both `(incarnation,
  revision)` pairs, `stored_deleted`, and `incarnation_sha256` = a scoped digest over namespace, key and
  versionId, JSON-encoded. Raw keys never appear in logs; the digest is never a metric dimension. When the
  authoritative version is absent, the record stays unmatched.
- **Distinct candidates:** deduplicated by logical session plus that digest.
- **Confirmed invisible re-uploads:** require a post-delete incarnation that the authority confirmed, plus a
  timestamped missing pointer or an authorized-read miss for the expected marker. Pointer absence and caller
  absence are recorded separately.

## Offline fixture plan (no migration slot)

The test applies the schema and function deltas inline in PGlite over every existing migration. Each scenario is
run on the standard path (processBatch) and on the FIFO ordered path (on the T126 branch), with the authorized
read through the read API over the registered Postgres projection, as in pointer-reincarnation.pglite.test.ts:

1. **Ordinary re-create.** Ordinary delete, then the authority issues incarnation 1, then a re-create at
   revision 1. The re-create event alone makes the new marker searchable; `deleted_at` is null and the old
   marker is absent.
2. **Paused predecessor work.** A pass reads incarnation 0, pauses inside the lock across the delete and the
   re-create, then resumes. Its commit is refused by check (b); the new marker stays visible before and after.
3. **Stale read at the same incarnation.** Paused after its read while the object is replaced: refused by
   check (a); the retry publishes.
4. **Permanent operator erase.** The same sequence after an erasure fence: the authority refuses issuance, the
   guard suppresses the row, and the authorized read is empty.
5. **Predecessor version exposed** by deleting the current version: refused, and the marker is not revived.
6. **Identical-byte re-create:** the new incarnation wins regardless of the ETag.
7. **Incarnation-0 control:** unchanged behaviour (the existing fence goldens).

Open for review:
- the exact claim RPC that issues the incarnation (`ingest_claim_batch_mode` returns it);
- whether relayhistory-api's legacy writer path needs the stamp (it does not: it stays at incarnation 0, as
  today);
- the migration slot (Pipeline coordinates, once accepted).

## Production owner mapping: machine_id to the authoritative tuple (trace, Pipeline checkpoint)

Traced in source, not run in production:

1. The authenticated tenant: the ingest request's verified token gives org_id, workspace_id and user_id
   (`LedgerTenant` in src/session-ingest/deliver.ts). The client cannot choose these.
2. The origin: `origin_id` is read from the batch body (src/session-ingest/vendor/delivery/prepare.ts:628,
   `originId: batch.origin_id`). It is CLIENT-DECLARED, not authenticated; every record must match the batch's origin
   (prepare.ts:319).
3. The writer's machine id: `liveMachineId(workspaceId, originId, userId)` =
   `srv_` + sha256(workspace \x1f origin \x1f user)[0:32] (src/session-ingest/writer.ts:151; called in deliver.ts:855
   and writer.ts:450). The manifest's session.machine_id and the pointer row's machine_id are this value.
4. So within a workspace, a pointer row's machine_id lets the consumer VERIFY a candidate (user, origin): the truncated
   128-bit hash is one-way, and collisions are negligible, but it cannot be inverted. Which (user, origin) is the CURRENT
   owner is established only by the authoritative ownership-ledger lookup, never by the hash alone. The user is in the
   hash, so an authenticated user can only produce machine ids under its OWN user_id. The origin stays
   CLIENT-DECLARED.

The consumer derives the same fence key: given the pointer row's (org, workspace, user_id) and the owner's origin_id
from the ingest ledger (`sessions.ingest_session_ownership` (org, ws, user, origin, source, session) or
`upload_deletions`), the owner check is `machine_id = liveMachineId(ws, origin, user)`. The prototype's owner
(user, machine) is equivalent to (user, origin), because machine determines origin within (ws, user).

Refusals the production check must give (to be shown as fixtures, next):

- **Missing ownership:** a pointer row whose machine_id matches no (user, origin) in the ownership ledger. Reissue is
  refused (no receipt can match) and publication stays at incarnation 0.
- **Ambiguous ownership:** more than one (user, origin) known for the logical session. Reissue is refused without
  mutation (already proven, O1).
- **Rebound ownership:** the same (user, origin) re-registered after a reset or a new ownership epoch
  (`ingest_fence_versions.epoch`). A receipt recorded under an older epoch must not authorize a reissue under the
  new one, so the receipt must carry the fence epoch, and reissue must require that it equals the current epoch.
  NOT yet in the prototype.

Open: origin_id is client-declared, so two clients of one user that declare the same origin are one owner. That is by
the writer's design (one live machine per (user, origin)), not a T139 gap.

## Two-phase publication (draft for Pipeline review; design only, pending disposition)

Goal: REFUSE a stale commit, not just repair it. Today (53c50402) a pointer can commit a displaced object and be repaired
after COMMIT; between the two, the committed row names the displaced object. The S3 PUT cannot share the database lock, so
no HEAD, before or after, closes that window on its own. A pending row alone moves the window rather than closing it:
a PUT between the activation's HEAD and the activation's COMMIT reopens it. The window can only be closed by an
ordering anchored in the DATABASE, which needs the writer's cooperation.

### Visibility invariant

Two properties, kept separate:

- **Activation-time ordering (guaranteed):** at the moment a row is ACTIVATED into sessions.session_index (which every
  reader uses: the read API liveness, the search snapshot, the reconcile legs), it names the newest write the writer had
  recorded for that key, with no newer write in flight. A displaced object is never activated.
- **Continuous freshness (NOT guaranteed; WITHDRAWN bound):** an earlier draft claimed "one write behind, never deleted".
  That is withdrawn: it was neither enforced nor tested. Several writes, or a delete, before activation can leave the
  active row several writes behind or naming a deleted object (Revision 2, F3).

### Mechanism

1. **Writer intents (the ingest writer, which owns every manifest PUT).** Before its CAS PUT of a manifest, the writer
   inserts `manifest_write_intents(key, seq, state='in_flight', expires_at)` in its claim transaction (seq monotonic
   per key). After the PUT succeeds, it records `state='done', etag, version`. A failed PUT gives `state='aborted'`.
   One small row per manifest write, on the writer's own database path.
2. **Pending publication.** The pointer stage writes its row to `session_index_pending` (same shape plus `intent_seq`),
   never directly to session_index. Readers never read the pending table.
3. **Activation.** In ONE transaction, under the same logical-session lock k (shared) plus `SELECT ... FOR SHARE` on the
   key's latest intent row, upsert pending into session_index only if:
   - no `in_flight` intent with `seq > pending.intent_seq` exists (an unexpired one), AND
   - the pending `etag/version` equals the latest `done` intent's.
   Otherwise the pending row stays, the delivery fails as retryable, and the next attempt re-reads.
   Because the writer's intent is written BEFORE its PUT and the activation check holds a lock on that same intent row,
   a PUT cannot land between the check and COMMIT without its intent already being visible to, or blocked by, the check.
   This is the database ordering the S3 HEAD could not give.

### What prevents a replacement between the last check and activation

The writer's in-flight intent: a replacing writer must commit its intent row first. That commit either precedes the
activation's FOR SHARE (the check sees it and refuses) or waits behind it (the activation commits first; the new write's
own event then publishes the newer object through the normal path). No S3 HEAD is involved in the decision.

### Reader and schema compatibility

- Readers are unchanged: they keep reading session_index, which now only ever receives activated rows. No new reader
  predicate.
- New: `manifest_write_intents` (writer-owned), `session_index_pending` (pipeline-owned), and the activation function.
  One migration slot; the writer change ships first (intents written, not yet enforced), then the activation.
- Legacy writers that write no intents (relayhistory-api's live writer, until updated): keys with no intent rows fall
  back to today's behaviour, post-commit verification and bounded repair. The invariant then holds only for
  intent-writing writers, and that is stated as such.

### Crash and retry (both queues)

- **Pointer stage crash after writing pending, before activation:** pending persists. The redelivery (standard requeue or
  FIFO redelivery of the same group head) or the reconcile leg re-runs activation. FIFO group ordering is unchanged; the
  group head is not released until activation commits, or fails as retryable.
- **Writer crash with an in_flight intent:** activation refuses until the intent expires (`expires_at`, for example 2
  minutes). Expiry is resolved by a HEAD-driven reconcile of the intent (done if the object is present with a later
  ETag, else aborted). That bounds the stall and never activates a displaced object.
- **Duplicate deliveries:** activation is idempotent (same pending, same intent gives the same row).

### Residual windows (explicit)

1. Legacy writers without intents: today's post-commit repair window remains for their keys.
2. Writer crash: a bounded STALL (no activation) until intent expiry, not a stale commit.
3. Callers can be served a PREVIOUSLY ACTIVE object while newer writes are in flight or unactivated: stale by any number
   of writes, and after a delete possibly a deleted object until the tombstone (the earlier "one write, never deleted"
   bound is WITHDRAWN).

### Proof plan (offline, on approval)

Real PG17 two-backend (writer intent vs activation, both orders, with observed waits); both queue paths ending at parsed
authorized reads, including an independent read between activation's check and COMMIT; writer crash with intent expiry;
the legacy-writer fallback; and Pipeline's six-probe matrix re-run expecting zero committed displaced rows.

### Revision 2 of the two-phase draft (Pipeline HOLD on e9dfb032, major)

Pipeline's findings, each answered. This supersedes the Mechanism, Crash and Residual subsections above where they differ.

**F1. FOR SHARE on intent row N does not stop an INSERT of row N+1 (READ COMMITTED).** Replace row locking with ONE stable
per-key serialization point that exists before any row: `kk = hashtextextended('96bulls:manifest' || key, 0)`.
- Every writer intent INSERT (including the first write of a key, and an erase or recreate) takes
  `pg_advisory_xact_lock(kk)` (EXCLUSIVE) in the intent transaction, which it commits BEFORE its PUT.
- Activation takes `pg_advisory_xact_lock(kk)` (EXCLUSIVE) too, then FRESHLY reads the key's intents. Under READ COMMITTED
  each statement after lock acquisition sees every intent committed before the lock was granted.
- So intent N+1 is either committed before activation holds kk (seen, so refused) or waits until activation commits.
  There is no third order.
- Lock order, fixed: logical-session k (shared) before kk; writers take only kk.

**F2. Expiry cannot fence a delayed writer that resumes its PUT.** Fencing moves to STORAGE, where the PUT happens:
- The writer already PUTs manifests by CAS (`ifMatch` on the prior ETag, `ifNoneMatch` on create). Every intent records
  the `expected_prior` ETag/version it will CAS against. A delayed writer whose prior has been superseded cannot land: its
  conditional PUT fails at S3. The CAS itself is the storage fence.
- An expired intent is NOT resolved by a time check. Resolution reads the bucket's VERSION HISTORY for the key (the bucket
  is versioned), so the evidence for an ambiguous PUT outcome is whether a version whose predecessor is `expected_prior`
  exists. Found: done, with that version. Not found: aborted. A PUT that lands AFTER an aborted resolution is impossible
  only if its CAS prior was itself superseded. Otherwise it is a NEW unrecorded version, detected by the same
  version-history sweep and recorded as done (`source = late_put`) before any activation can name it. Until then,
  activation of anything newer refuses (a stall, not a stale commit).

**F3. A prior active row can be several writes behind, or name a deleted object.** Stated read guarantees:
- **Activation time:** an activated row names the newest RECORDED write, with nothing newer in flight under kk.
- **Continuous:** NONE beyond that. The active row can lag by any number of writes until they are activated, and after a
  delete it names a deleted object until the tombstone is processed (the read API serves the index, which keeps the old
  rows until then). Freshness is bounded by pickup, activation and the reconcile backstop, not by this mechanism.

**F4. Mixed legacy and new writers.** Enforcement is gated per namespace: `intents_enforced` is OFF until every writer of
that namespace writes intents. While it is off, activation records evidence but does not refuse, which is today's
behaviour plus logging. A PUT with no intent (the version-history sweep finds a version no intent explains) is reported
as `legacy_writer_detected` and blocks turning enforcement on.

**Proofs required (offline, on approval):**
- two real DB sessions: writer intent INSERT vs activation in both orders, with the kk wait observed;
- a replacement between the final check and activation (it must be refused or serialized);
- an expired-writer resume, both outcomes: the CAS fails at S3 (MinIO), and a late PUT is recorded by the version sweep;
- the legacy-writer gate;
- Pipeline's matrix expecting zero committed displaced rows.
Native MinIO is required for the S3 CAS and version-history evidence; it is not available on this host.

### Revision 2 addendum (Skip f0001b1aeb88, layered-relayhistory c16ea44cc2cc)

- **Status:** activation-time ordering is a PROPOSED invariant until the N+1-insert and delayed-PUT proofs pass. No
  freshness bound is claimed.
- **Which intent produced an observed version.** The writer stamps its intent identity into the object it PUTs
  (`x-amz-meta-96bulls-intent: <key-scoped seq>`, plus the expected prior version), and records the returned versionId on
  done. For an ambiguous outcome, resolution reads the version history and attributes a version to an intent only by
  that stamp AND its predecessor link. A version without a stamp, or with an unknown one, is an unattributed mutation
  (`legacy_writer_detected`), never assigned to the intent by timing.
- **Generations (write, delete, re-create).** kk is keyed by the manifest KEY, so a delete and a re-create of the same key
  take the same fence. Intents carry the incarnation (design R1-R3). A delete is itself an intent (`kind = delete`),
  serialized under kk, and a re-create's first intent CASes with `ifNoneMatch` after the delete's intent is done.
- **Mutator inventory (source sweep, this repo; NOT an attestation that the list is complete).** Paths that PUT or DELETE
  under session manifest keys, or touch them as maintenance, found by grep for manifest keys plus put/delete/ifMatch:
  - pipeline writer `src/session-ingest/writer.ts`;
  - publication image `src/session-ingest/publication-image.ts`;
  - rearm sweeper `src/session-ingest/rearm-sweeper.ts`;
  - parked-session expiry and delete `packages/pipeline/src/lib/pipeline/parked.ts`;
  - the Neon-to-S3 sync and export `src/migration/neon-s3-sync/{sync,export-session,obligated-store}.ts`;
  - erasure `src/migration/neon-s3-erasure/eraser.ts` and `src/migration/azure-blob-erasure/eraser.ts`;
  - the alleyoop manifests `src/alleyoop/manifests.ts`;
  - analysis publication and results (`src/session-pipeline/analysis-publication.ts`, `src/session-analysis/results.ts`),
    which are to be checked for whether they touch SESSION manifests or only their own keys;
  - outside this repo: the relayhistory-cloud Worker live writer
    `packages/relayhistory/src/lib/write-path/live-objects.ts` (owner: layered-relayhistory).
  Each needs to be classified as mutator or not, and every mutator either writes intents under kk or is shown unable to
  touch an enforced namespace. Until the inventory is attested by each path's owner, the invariant is SCOPED to keys whose
  every mutator writes intents, and `intents_enforced` stays off. The presence of intent rows on a key does NOT show that
  every writer participates, because an old writer can mutate a key that already has intents. The version-history sweep's
  unattributed-mutation detection is the runtime check for that.

### Revision 3: a storage-enforced generation fence (layered-relayhistory HOLD at d2163dcd)

The finding: `ifNoneMatch` cannot tell generations apart. After a delete the key is ABSENT again, so a delayed
incarnation-A create succeeds. Stamps only identify a write after it lands, and an empty version sweep cannot safely abort
an intent whose PUT may still arrive.

**Fence: the key is never absent within a logical lifetime, and no ETag ever recurs.**
1. **Unique bodies.** Every manifest body the writer PUTs carries a fresh `extensions["96bulls"].write_nonce` (128-bit
   random), so ETags (content hashes) never repeat, not even for identical logical content. An `ifMatch` precondition on
   ETag X can then only ever succeed while X is current, and once X is superseded it is unsatisfiable forever.
2. **Tombstones replace ordinary deletes.** An ordinary delete is a CAS PUT of a TOMBSTONE manifest (`state = deleted`,
   its own nonce, its intent stamp) with `ifMatch` on the current ETag. It is not an S3 DELETE. The key stays present, so:
   - a delayed incarnation-A CREATE (`ifNoneMatch`) FAILS at S3: the key exists;
   - a delayed incarnation-A UPDATE (`ifMatch` A's ETag) FAILS: the tombstone superseded it;
   - a re-create is a CAS PUT with `ifMatch` on the TOMBSTONE's ETag, under kk, after the delete intent is done.
   Readers and the pointer stage treat a tombstone manifest as deleted, exactly as an absent key today.
3. **Abort is safe only when the storage precondition is unsatisfiable.** An intent is resolved aborted only when the
   current object is not its expected prior, which by (1) can never become current again. Any in-flight PUT of that
   intent is then rejected by S3 itself, so the sweep-to-activation interleaving cannot admit it. While the expected prior
   IS still current, the intent stays in_flight and activation stays BLOCKED (no time-based abort).
4. **Ambiguous DELETE attribution.** Deletes are now stamped tombstone PUTs, attributed exactly like writes (stamp plus
   predecessor link). The only real S3 DELETEs left are PERMANENT erasure (operator erase, retention), which run only
   under `session_erasure_fences`. Activation refuses any fenced key whatever is in storage, so a stale write after an
   erasure can never be activated.

**What this changes:** the writer's delete path, every reader of "absent means deleted" (the pointer stage, the reconcile
legs, the parked/retention sweeps), and storage cost (tombstones persist until permanent erase or a retention purge
under the erasure fence). It is a contract change for every mutator in the inventory, the legacy relayhistory-cloud
live-objects.ts included, which stays an unconverted CAS writer: namespace enforcement remains off until each path is
converted and attested.

**Exact interleavings to prove (needs native MinIO for the S3 preconditions):**
- delayed A create after a delete: rejected (key present);
- delayed A update after the tombstone: rejected;
- re-create on the tombstone ETag;
- identical-bytes re-create: distinct ETags through the nonce;
- an in-flight PUT while the sweep runs: it stays blocked while the prior is current, then is rejected once superseded;
- a permanent erase followed by a stale write: never activated;
- a two-session kk race at activation.

### Revision 4: immutable intent-specific objects; the database is authoritative (Pipeline HOLD at d2163dcd, layered-relayhistory adapter findings)

Revision 3 (nonce plus tombstones) still depends on per-adapter precondition semantics, and the findings show those differ
and leak:
- **S3:** `If-Match` ETag and `If-None-Match *`, not versionId preconditions. Deleting an individual VERSION can expose
  prior bytes.
- **Azure:** ETag predicates.
- **GCS:** generation predicates, where `ifGenerationMatch=0` is satisfied again after a delete.
- **Filesystem adapter:** inode, mtime and size tokens.
- **The shared core** answers an equal-size, equal-SHA create collision as `created: false` WITHOUT checking the intent
  stamp, so an identical-content acknowledgment cannot identify its publisher.
- A paused write can also land after the final sweep, before activation, with no new SQL intent.

So revision 4 drops storage fencing as the safety mechanism entirely.

1. **Immutable, intent-specific objects.** Each manifest write goes to a NEW key that is never reused:
   `<session prefix>/manifest/<intent_seq>-<nonce>.json`. It is create-only (`ifNoneMatch`); the nonce in the KEY makes a
   collision impossible, so the core's `created: false` collision path cannot occur between intents. Nothing ever
   overwrites or deletes such an object outside permanent erasure.
2. **The database is authoritative.** The intent row (under kk, from revision 2) records the object key it created. The
   CURRENT manifest of a session machine is the newest done intent's object, as named by the database, never "whatever
   is at manifest.json".
3. **Delete and re-create** are database transitions: a delete intent (tombstone ROW) and a re-create intent naming a
   new object. A stale writer can only ever create its OWN unique object, which no done intent names, so it is never
   current and never activated. Absence recurring, identical bytes, version deletes and adapter predicate differences
   all become irrelevant to correctness.
4. **Activation** (pending into session_index) requires that the pending row's object key equals the newest done intent's,
   under kk with a fresh read. That is a pure database comparison, with no S3 check in the decision.
5. **Ambiguous PUT outcome:** the object key is known BEFORE the PUT (it is in the intent). Resolution is a HEAD or GET of
   that exact immutable key: present means done (its bytes can only be that intent's), absent means the intent stays
   in_flight until the writer's own retry or abort. A late PUT can only create that same unique object, which is either
   what the intent names (done) or ignored after an abort. Correctness never depends on the timing.
6. **Compatibility.** `manifest.json` remains as a best-effort COPY of the current manifest, written after the database
   commit, for readers not yet converted. It is never an authority. Converting each reader (the pointer stage, search
   source read, read API, reconcile legs, parked and retention sweeps) is a gated, per-namespace switch.

**Per adapter (SOURCE INSPECTION only; no runtime evidence yet):** a create-only write to a never-reused key is supported
by every adapter: S3 (`If-None-Match *`), Azure (`If-None-Match *`), GCS (`ifGenerationMatch=0`) and the filesystem
(exclusive create). Correctness no longer rests on update predicates, ETags, generations or tokens, so each adapter only
needs proof of create-only on a fresh key plus GET-by-key. **Exclusions until proven:** any adapter where create-only on a
fresh key is not atomic. Runtime evidence for S3 needs native MinIO, and MinIO evidence is NOT a guarantee about AWS S3,
Azure or GCS production backends; each needs its own conformance run.

**Consequences if fencing cannot be proven (any revision):** activation stays BLOCKED for the affected keys, so recovery
of those keys stalls: no displaced commit, but no publication either. That holds until the writer's own retry or abort
resolves the intent, or an operator resolves it. This is the fail-closed choice, and it is visible as stalled intents.

**Mixed writers stay excluded:** until every mutator writes immutable intent objects (legacy live-objects.ts included),
enforcement is OFF per namespace.

**Fixture host:** linuyc (PG17 plus pinned MinIO, via claim-ci-cb3ed2ce) is the identified native host. No window has been
booked.

### Revision 4: state transitions (pinned; layered-relayhistory accepted the direction at cf875e7e, source-only)

The intent row is `(key_seq, logical key, kind ∈ {write, delete}, object_key, expected_sha256, state, created_at)`, and
every transition runs under kk (the per-key advisory lock) with a fresh read after the grant.

1. **ALLOCATE** (writer, before any PUT). Insert an `in_flight` intent with a never-reused `object_key` and the
   `expected_sha256` of the exact bytes it will PUT, then commit. A delete intent has no object.
2. **PUT** (writer, outside the database). A create-only PUT of `object_key`.
   - On success, or on `created: false` (the core's collision path), or on retry after an ambiguous outcome: GET
     `object_key` and VERIFY that its bytes hash to `expected_sha256` before completing. `created: false` alone is never
     taken as success.
   - On a definite failure: ABORT (3b).
3. **COMPLETE / ABORT** (writer or resolver), under kk:
   a. Complete: `state` goes from in_flight to done ONLY IF the row is still in_flight AND no intent with a HIGHER key_seq
      is done. A stale completion after a newer write or a TOMBSTONE has completed is REFUSED and becomes `superseded`,
      so a stale completion can never reverse a delete.
   b. Abort: `state` goes from in_flight to aborted, by the writer, or by the resolver only after GET `object_key` shows it
      absent AND the writer's lease has expired. A late PUT of an aborted intent creates an ORPHAN object that no done
      intent names: never current, never activated.
4. **TOMBSTONE** (ordinary delete) is a delete intent completed through 3a. It is ordered with writes by key_seq, so a
   later write's completion supersedes it and an earlier stale write cannot.
5. **ACTIVATE** (pointer stage), under kk with a fresh read. Upsert into session_index only if the pending row names the
   object_key of the HIGHEST done write intent, with no done tombstone above it and NO in_flight intent with a higher
   key_seq (the fresh newer-in-flight check). Otherwise it stays pending and the delivery is retryable.

**Permanent erasure.** An unfenced old PUT can recreate erased bytes in its private orphan key even though it can never be
republished. Erasure therefore requires an ERASURE DRAIN:
- set `session_erasure_fences` first;
- wait until every intent of the session's keys is done, aborted or superseded, with its lease expired;
- then delete all objects under the session prefix, orphans included;
- then sweep again for late orphans.
Until a session's drain completes, its permanent-erase guarantee is EXCLUDED: stated, not assumed.

**Gating.** Per namespace, a single switch covers every AUTHORITATIVE reader (the pointer stage, search source read, read
API, reconcile legs), every mutator, and the parked and retention sweeps. Until it is on, nothing reads the intent
authority. The best-effort `manifest.json` copy may lag or regress (it is written after commit, out of order under
concurrency) and must never be read authoritatively once the namespace is switched.

**Outstanding (none is in this design-only change):** native and backend-specific conformance (create-only on a fresh key
plus GET-by-key, per adapter); reader coverage; conversion of the legacy relayhistory-cloud Worker; Pipeline's verdict.

## Revision 5: consolidated contract (answers Pipeline's scoped PASS and implementation HOLD at cf875e7e, and History's rev4 conditions)

This is design only: no implementation and no slot. It supersedes the revision 4 state transitions where they differ.
Pipeline's scoped PASS (immutable keys remove mutable-key ABA) still stands. Everything below answers the implementation HOLD.

### 5.1 Intent row and absorbing states
`intent(intent_id uuid PK, logical_key, key_seq bigint, incarnation, kind ∈ {write, delete}, object_key, expected_length,
expected_sha256, lease_until, state, resolved_at)`.
- `object_key` embeds `intent_id` and is never reused.
- The states are `in_flight`, `unresolved`, `done`, `aborted` and `superseded`.
- `done`, `aborted` and `superseded` are ABSORBING: no statement may move a row out of them, and every CAS below names
  `state IN ('in_flight','unresolved')` as a precondition.
- ALLOCATE (under kk, fresh read) is refused when `session_erasure_fences` holds the session or the namespace gate is off for
  the protocol. It pins length, digest and identity BEFORE any PUT.

### 5.2 Completion CAS (under kk, fresh read after the grant)
```
UPDATE intent SET state='done', resolved_at=now()
 WHERE intent_id=$id AND key_seq=$seq AND incarnation=$inc AND logical_key=$k
   AND state IN ('in_flight','unresolved')
   AND NOT EXISTS (SELECT 1 FROM intent n WHERE n.logical_key=$k AND n.key_seq>$seq AND n.state='done')
   AND NOT EXISTS (fence on the session)
```
- Zero rows affected means the completion is DENIED.
- If the row is still non-terminal and a higher done intent exists, the same transaction marks it `superseded`.
- A completion of a terminal or superseded intent is never retried into success.
- Current never moves backwards: activation (5.5) takes only the highest done `key_seq`, and a done tombstone above it
  blocks it, so a stale completion can never resurrect a deleted key.

### 5.3 Retry and collision validation
- A retry of the same intent re-sends identical bytes. Different bytes always need a NEW intent.
- Success, `created:false` or an ambiguous outcome is resolved only by a GET of `object_key` that verifies all of the
  following:
  - `length = expected_length`;
  - `sha256 = expected_sha256`;
  - identity: the object's `intent_id` metadata (or, on adapters without metadata, a header record inside the payload that
    is covered by the digest) equals `intent_id`.
- The key alone is never evidence. Any mismatch is a definite failure: abort (5.4), never complete.

### 5.4 Missing GET and irreversible abort
- If the GET finds nothing after an ambiguous PUT, the intent becomes `unresolved`, NOT aborted, because the PUT may still
  land.
- A resolver may move `unresolved` or `in_flight` to `aborted` only under kk, after `lease_until` plus the adapter's
  `max_put_horizon` (5.8), with a fresh GET still absent.
- Abort is terminal and irreversible. An object that appears later under an aborted (or superseded) intent's key is an
  ORPHAN: no done intent names it, no activation can adopt it, and the orphan sweep deletes it. The sweep is durable:
  `orphan_sweep(object_key, found_at, deleted_at)`.
- A writer checks its lease before the PUT. A delayed network PUT can still land, which is why orphans exist at all.

### 5.5 Activation
Activation runs under kk with a fresh read. It upserts `session_index` only if all three hold:
- the pending row names the highest done write;
- no done tombstone is above it;
- no `in_flight` or `unresolved` intent has a higher `key_seq`.

Otherwise the row stays pending and the delivery is retryable.

### 5.6 Permanent erasure: durable job and completion criterion
Erasure is an `erasure_job(session, state ∈ {fenced, draining, deleting, verifying, complete}, verify_after, sweeps jsonb)`
that moves through these phases:
1. **fenced**: commit `session_erasure_fences`. From then on, ALLOCATE, completion (5.2) and activation are all refused.
2. **draining**: wait until every intent of the session is terminal. `unresolved` intents reach `aborted` through 5.4.
3. **deleting**: delete every object under the session prefix, including orphans, the compatibility `manifest.json`
   and copies, and record each deleted key.
4. **verifying**: set `verify_after = max(lease_until of the session's intents) + max_put_horizon + max_copy_horizon`.
   After `verify_after`, LIST the prefix again and GET every recorded intent key. Any object found is deleted, recorded,
   and the verify window restarts.
5. **complete**: only after a verify pass finds NOTHING. The job keeps the proof: the empty listing, the absent GETs and the
   pass timestamp.

The permanent-erase guarantee is reported ONLY at `complete`. Before that it is explicitly excluded, never assumed.

### 5.7 Gates: every real path, per namespace
A single namespace switch covers all of the following. Until it is on, nothing reads or writes intent authority.
- **Readers:** the pointer stage, search source read, read API, summary, and reconcile legs 1–3.
- **Copies:**
  - The compatibility `manifest.json` COPY is never authoritative.
  - Each copy carries its `key_seq`, and readers in a switched namespace ignore it.
  - A copy is written only from a fresh kk read and skipped when the session is fenced.
  - An older copy that finishes last is harmless to readers. After an erasure it is a delayed object that step 4 of 5.6
    catches (`max_copy_horizon`).
- **Erase and retention:** ordinary delete (tombstone), permanent erase (5.6), the parked and retention sweeps, and the
  orphan sweep.
- **Restores:**
  - A restore of the database or the bucket keeps the namespace CLOSED until the erasure-job ledger and fences are
    re-applied.
  - Completed erasures are replayed, deleting restored objects. Non-terminal intents are reset to `unresolved` and resolved
    through 5.4.
  - The erasure ledger is retained outside the restorable set, so no restore can lose it.
- **Outstanding uploads:**
  - The switch is allowed only when no old-protocol writer is in flight for the namespace (mixed writers stay excluded).
  - This is proven by a drained old-protocol lease table, or by writers refusing to start until a quiet period of
    `max_put_horizon` has passed.
  - Uploads that started before the switch complete under the old protocol, or are rejected and retried under the new one.

### 5.8 Per-adapter conformance before enforcement
The revision 4 per-adapter claim is LIMITED to source-level evidence that create-only PUT and GET-by-key exist. The gate
cannot open for a backend until a separate conformance suite passes on that backend:
- create-only atomicity under concurrent PUTs to one key;
- read-after-write GET;
- byte length and digest readback;
- metadata round-trip, or the payload-header fallback;
- LIST completeness for the sweeps;
- delete visibility;
- a measured `max_put_horizon` and `max_copy_horizon`, meaning the client timeout plus retries plus a provider bound.

**Not booked:** an implementation, the native test slot, or a conformance run.

### 5.9 What actually guarantees erasure against an already-issued PUT or COPY (answers both reviewers)
**Honest answer: the final empty scan cannot guarantee it, and nothing that works only on the object store can.**

The store checks authorization (signature, presigned expiry, bucket policy) when a request ARRIVES, not when it commits.
So once a PUT or COPY has been accepted, revoking credentials, denying the prefix by policy, or expiring a presigned URL
cannot stop it from committing. And no provider documents a bound on how late an accepted request can commit.
`max_put_horizon` and `max_copy_horizon` are therefore ASSUMPTIONS. They are measured, but they are not proofs. Revision
5.6 alone leaves a residual window, and that window is hereby stated as an EXCLUSION.

**The guarantee therefore moves from deletion to key destruction (crypto-shredding):**
- **Per-session data key:** at ALLOCATE, the writer gets the session's data key (DEK) from the authority. The DEK is
  wrapped by KMS or a key-encryption key and stored in `session_keys`. Every object byte under the session prefix is
  written ENCRYPTED with it, including the compatibility `manifest.json` and copies, using AEAD whose associated data binds
  `intent_id`.
- **Erasure:** in the **fenced** phase, the job commits the fence and DESTROYS the DEK: the wrapped key row is deleted
  and, where supported, the KMS grant is revoked.
  - From that moment, every object under the prefix is ciphertext that can never be decrypted, including any PUT or COPY
    that commits later, however late.
  - So a late write can restore CIPHERTEXT only, never readable private bytes.
- **The 5.6 scan becomes hygiene, not the guarantee:** it removes storage and keeps the proof of deletion, and a late
  object it misses is unreadable.
- **The DEK must not outlive its use anywhere:** writers hold it only in memory, for at most the lease, and never log or
  persist it. Restores never bring back a destroyed DEK: the `session_keys` destruction ledger is replayed under 5.7, and
  key backups are excluded or are themselves erased by that ledger.

**Residual exclusions, stated plainly:**
1. Plaintext already in a writer's memory, or already read by a reader before the fence. Erasure is about storage, not
   about copies that were exfiltrated.
2. Objects written BEFORE encryption was enabled in the namespace. Those need the 5.6 scan, and while one may still exist,
   the namespace's guarantee is excluded. The gate (5.7) requires encryption from the switch onward.
3. The provider's own durability copies and versioned buckets: versioning must be off, or noncurrent versions must be
   deleted too, and ciphertext makes them unreadable anyway.
4. Readers must not cache plaintext beyond their request.

The conformance suite (5.8) gains these checks: AEAD round-trip per backend, a decrypt failure after DEK destruction, and
an object written after the fence that still cannot be decrypted.

### 5.10 A wrapped session key that survives in a backup while the wrapping key still exists
**Answer: then NOTHING is unrecoverable, and 5.9 alone gives no guarantee in that case.**

Restoring the backup, unwrapping the data key (DEK) with the live key-encryption key (KEK), and reading the prefix recovers
every object, including PUTs and COPYs that commit late. Deleting the `session_keys` row only shreds a key that has no
other copy.

**Fix: erasure completes on the KEK, not on the DEK row.**
- DEKs are wrapped under an EPOCH KEK (KMS), `kek_epoch = floor(created / E)`. A per-session KMS key is not practical
  because of its cost and its deletion waiting period.
- Erasure deletes the DEK row at the fence, as in 5.9. The guarantee is reached only when no surviving copy of the wrapped
  DEK can still be unwrapped. That requires both:
  1. every database backup or snapshot holding the wrapped DEK has expired (retention `R`), OR the epoch KEK that wrapped it
     has been destroyed;
  2. live DEKs of other sessions in that epoch have first been RE-WRAPPED under the current epoch KEK (a rotation job),
     because destroying an epoch KEK must not shred live data.
- Destroying an epoch KEK is scheduled once every backup made during that epoch is past `R`: KMS ScheduleKeyDeletion, with
  its waiting period counted in. After that, a surviving backup's wrapped DEK cannot be unwrapped, so it is useless.
- The job's `complete` state (5.6) then means: the DEK row is deleted, the storage scan is clean, and the epoch KEKs of
  every key version that ever wrapped this DEK are destroyed or every backup holding it has expired.
  - Worst case, erasure completes at fence + `R` + E + the KMS waiting period. The doc reports that latency instead of
    claiming immediacy.
  - Before completion, the guarantee is excluded: anyone holding a backup and live KMS access can still recover the data.

**Also excluded:** a KEK or plaintext DEK exported outside KMS. Non-exportable KMS keys are required, and the conformance
suite (5.8) asserts it.

### 5.11 Pipeline review of d1ed9c44: scoped PASS on the core, HOLD on the erasure claim (accepted as stated)
**Status split.** The PASS covers the core (5.1 to 5.5 and 5.7 apart from erasure): terminal intent CAS, unresolved on a
missing GET, pinned digest and identity, and activation ordering. That PASS stands on its own. The permanent-erasure claim
(5.6, 5.9 and 5.10) is WITHDRAWN as a claim and becomes a PROPOSAL pending evidence.

Until that evidence exists, T139 states that permanent erasure is EXCLUDED: tombstone and fence semantics hold, but
unrecoverability is not claimed. No finite worst-case latency is claimed either; the 5.10 formula is a target, not a bound.

**Proof obligation, per DEK version and per wrap: at least one of the following must hold.**
- **(A) Copies gone:** every recoverable wrapped copy is gone across the primary DB, WAL and PITR archive, replicas,
  snapshots, exports, restore clones, and copies made after its creation epoch.
- **(B) KEKs destroyed:** every corresponding KEK version and replica is irreversibly destroyed. That means deletion
  COMPLETED: no scheduled, pending or cancellable state, no escrow, and no alternate wrap of the same DEK under a surviving
  key.

**Rotation obligations:**
- A rewrap must be serialized against the fence. A rewrap job that reads a DEK before the fence and writes after it must
  not resurrect an erased session's DEK, so erased sessions are excluded under the same kk/fence read.
- Live sessions must be shown to keep recoverable keys after an epoch KEK is destroyed. This includes records that exist
  only in a restore.
- A failing or delayed rotation BLOCKS KEK destruction rather than proceeding.

**Scope corrections:**
- Ledger replay (5.7) controls SUPPORTED reads only. It does nothing about offline decryption by someone holding a backup
  and KEK access; only (A) or (B) addresses that.
- Crypto-erasure does not prove physical deletion. It is reported as unrecoverability under (A) or (B), never as deletion.

**Inventory still required before any claim:**
- cached plaintext and DEKs, in readers, writers and summary or search workers;
- in-flight DEK holders, and the drainage of their processes;
- noncurrent and versioned objects;
- legacy plaintext objects;
- compatibility copies and restore paths.

**Bounds that would have to be ENFORCED, not assumed, before any latency is stated:** backup, PITR and snapshot retention
(including legal and operational holds); rewrap completion; cache and process drainage; KMS destruction completion.
Missing evidence keeps the claim pending.

**Evidence route:** disposable conformance only, for both route (A) and route (B), including a delayed or failing
rotation, a held snapshot, and a restore. No live operations. Retention, hold and KMS policy for the real backups are
owner decisions (Khaliq), not design decisions.

### 5.12 History review of d7f6e1a1 (5.1 to 5.8): conditional PASS for logical anti-resurrection; HOLD on enforcement and physical erasure for all four adapters
**1. Installing the session-wide fence while per-key operations are running.**
The fix is a single lock order, k (logical session, as in the existing T139 prototype) then kk (per key):
- Every per-key operation takes k SHARED then kk: ALLOCATE, COMPLETE, ABORT, ACTIVATE, the compatibility COPY decision,
  and TOMBSTONE.
- After both grants, the operation re-reads `session_erasure_fences` in the same transaction.
- Installing the fence takes k EXCLUSIVE, so it waits for every in-progress per-key transaction to commit or roll back.
  Every later per-key transaction then waits for the fence commit and sees it on its re-read.
- So no per-key operation can commit after the fence without having seen it.
- The COPY itself is outside the database, so it is recorded as an issued operation (item 5) before it is sent.
- kk is never taken without k, so there is no lock-order inversion.

**2. Atomic tombstone visibility.**
- The tombstone completion (5.2) and setting the pointer row's `deleted_at` in `session_index` commit in ONE transaction,
  under k SHARED and kk.
- Authoritative readers read either the intent authority or `session_index`, and both change in that commit, so no reader
  can see a done tombstone with a live pointer, or the reverse.
- Activation's check for a done tombstone above the write runs in that same snapshot under kk.

**3. Digest framing and intent identity, the same on every adapter (no reliance on object metadata).**
- The object body is a header followed by the payload. The header is `"T139" || u8 version=1 || intent_id (16 bytes) ||
  key_seq (u64be) || payload_length (u64be)`.
- `expected_sha256 = sha256(header || payload)` and `expected_length = 37 + payload_length`.
- **Fresh PUT:** the writer computes both and pins them at ALLOCATE (5.1).
- **Verify (after success, a retry or an ambiguous outcome):** GET, then parse the header and require all of: the version
  is known, `intent_id` and `key_seq` equal the intent row, the total length equals `expected_length`, and the digest equals
  `expected_sha256`.
- **Retry:** the same intent sends the same framed bytes, and changed bytes need a new intent.
- **Collision (`created:false`):** the same verification. A body naming a DIFFERENT `intent_id` at a key that embeds this
  intent's id means the key was reused or corrupted: ABORT the intent and raise an alert, never complete or adopt.
- Readers strip and check the header before use.

**4. Terminal disposition for a fenced intent whose bytes are present after the drain.**
- This adds a new absorbing state, `fenced`.
- During draining, any non-terminal intent of a fenced session moves to `fenced` under k EXCLUSIVE, whether a GET finds
  its bytes (verified or not) or not. It is never done, never activatable, and never adopted.
- Its object key goes into the deletion set. If bytes appear after this, they are orphans caught by the verify phase.
- `fenced` counts as terminal for the drain criterion.

**5. Physical erasure: inventory of issued operations, and a drain and fence that hold across a restore.**
- **Operation ledger:** `issued_op(op_id, intent_id, kind ∈ {put, copy, delete}, object_key, issued_at, deadline, outcome)`
  is COMMITTED BEFORE the request is sent. No request leaves a process without a row. The compatibility COPY and every
  sweep DELETE are included.
- **Definitive drain:** every `issued_op` of the session has an outcome. Either it was verified committed (by GET and the
  item 3 check, then deleted), or its `deadline` has passed and a fresh GET shows the object absent. An op with no outcome
  blocks completion indefinitely; there is no time-based give-up.
- **Across a restore:**
  - The fence ledger, the erasure-job ledger and the issued-op ledger are stored outside the restorable set.
  - A restored database stays CLOSED (5.7) until all three are replayed: the fences are reinstalled under k EXCLUSIVE,
    restored non-terminal intents of fenced sessions become `fenced`, and restored issued ops without an outcome are
    re-drained.
  - The physical-erasure claim covers only adapters whose 5.8 conformance (create-only, GET, LIST and delete visibility)
    has passed. It stays HOLD on all four adapters until then.

**Exclusions kept:** those in 5.9 and 5.11. Crypto-erasure (5.10 and 5.11) is a separate review that is still pending
evidence; this section concerns only physical and logical erasure.

### 5.13 History's 5.9 verdict at 41caf023: PASS on withdrawing the empty-scan proof, HOLD on immediate crypto-erasure
The empty-scan proof stays withdrawn, and crypto-erasure stays an EXCLUDED proposal (5.11). The following are added as
evidence requirements that the proposal must meet before it can claim anything:
- **Paused key holders:** a process that holds a DEK and is paused (GC, SIGSTOP, suspended VM or Lambda freeze) past its
  lease and resumes after the fence. Evidence is needed that it can neither commit (5.2 and the fence re-read in 5.12)
  nor keep readable plaintext or DEK copies past the claimed point. Otherwise that holder is an explicit exclusion.
- **Nonce uniqueness:** an AEAD nonce must never be reused under one DEK, across intents, retries or writers. A retry
  re-sends the identical stored ciphertext; it never re-encrypts. A fresh intent uses a fresh random 96-bit nonce, or a
  nonce derived from `intent_id`, with an evidence-backed collision budget per DEK, or a key-committing nonce-misuse-
  resistant AEAD.
- **Fail-closed on a partial DB or KMS failure:**
  - If the DEK row is deleted but KMS destruction fails (or the reverse), or a rewrap is partial, the job never reports
    `complete`.
  - The fence stays installed, the failure is recorded, and the job retries.
  - Writers that cannot reach the authority or KMS refuse to write; they never fall back to plaintext or a cached key.
- **Recovery exercise:** with an identity that is OTHERWISE AUTHORIZED (live KMS decrypt rights, backup and restore access),
  attempt to recover an erased session from every surviving copy (restore clone, snapshot, PITR, replica, export). It must
  fail under route (A) or route (B) from 5.11. This is run in disposable conformance only, with no live operations.

### 5.14 Correction to 5.12 item 5 (and 5.4): a deadline plus an absent GET does NOT resolve an issued operation
That rule repeated the 5.9 flaw: a PUT or COPY that was accepted earlier can still commit after the deadline and the
absent GET. It is replaced as follows.

An `issued_op` is RESOLVED only by one of:
- **(a) A terminal receipt:** the provider's definitive response to THAT request. A 2xx is followed, for erasure, by a
  delete whose own terminal receipt is recorded. A definitive non-retryable rejection also counts.
- **(b) An enforceable fence that rules out late completion:** a store-side mechanism evaluated when the request COMMITS,
  not when it arrives. No adapter has one yet, so (b) is empty until per-adapter conformance (5.8) shows one exists.

An op whose response was lost (timeout, reset or crash) stays UNRESOLVED permanently. A later GET can only add a
"present" observation (verify, then delete), never a resolution.

**Consequences:**
- **5.4 abort:** an `unresolved` intent can still move to `aborted` or `fenced`. That is a logical disposition: the intent
  is never adopted. But its `issued_op` stays unresolved, so the logical guarantee holds while the physical one does not.
- **5.6 and 5.12 physical erasure:** `complete` requires every `issued_op` of the session to be resolved under (a) or (b).
  A session with any unresolved op stays at `verifying` indefinitely. Its physical-deletion claim is EXCLUDED, reported per
  session with the op ids, and never timed out into success.
- Cryptographic erasure and its latency remain unverified (5.10, 5.11, 5.13).

### 5.15 History's 5.10 verdict: scoped PASS on the recovery criterion, HOLD on completion and worst-case latency
This is consistent with the 5.11 exclusion. Two further evidence requirements are recorded for the excluded proposal:
- Copies are tracked through their LAST RECOVERABLE DESCENDANT: a clone of a clone, an export taken from a restore, and a
  snapshot of a replica.
- All alternate wraps and KEK replicas are tracked, as are recovery-only live sessions and paused plaintext holders (5.13).
