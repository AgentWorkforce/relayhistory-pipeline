# Canonical fan-out proof for the org admission hold (gap B)

Status: design checkpoint 3, records only (checkpoint 1 at 2f2bc343, checkpoint 2 at dcf6d6f5; sections 8 and 9 corrected per d2089d286034 and 9971b586b436). Owner: sessions-authority-evidence (062320 author), accepted under T97.
Branch `review/fanout-proof-design`. No migration slot is assigned; layered-sessions-pipeline assigns it after
review. Nothing here is applied, granted or executed. The live install stays refused (`hold_fanout_unproven`).

## 1. The question

An org admission hold (062320) may be installed only if no canonical fan-out work for that org is outstanding. Work
is outstanding if a fan-out message is queued, delayed, in flight, retried or dead-lettered. Any such message could
write canonical effects after the bridge's FULL, which FULL never saw. The proof must be:

- **A SQL read on the install's own transaction.** The installer (`hold-lifecycle.ts`) evaluates it after
  `HOLD_LIFECYCLE_SQL` and `_install`, under the org key EXCLUSIVE, and refuses and rolls back if it doesn't hold.
- **Exact.** Every outstanding unit of work has a durable row, and every row is accounted for as complete or
  terminal. A queue depth or a time window is never accepted as proof.

## 2. Today's path

Source: `main` 60980e0e.

**Producer, `deliver.ts`, canonical acceptance only.** Staging happens only when acceptance is NOT buffered and the
batch is too wide to write inline (`grouped.groups.length > deps.inlineMaxSessions`).

| Step | What | Where | Fenced by the org key? |
|---|---|---|---|
| P1 | claim (`ingest_claim_batch_mode`): the `ingest_batches` row is pending and an `ingest_claim_attempts` row holds the claim token | SQL | yes: admission class, key SHARED |
| P2 | `stageGroups`: a create-only S3 object `…/<org>/live-batches/v1/…/b=<batch>-<content>-<token>.staged.ndjson.zst`, whose header carries org, workspace, origin, user, batch digest and claim token | S3 | no |
| P3 | `deps.fanout(fanoutMessages(key, groups))`: FANOUT_QUEUE messages `{key, from, to}` | queue | no |
| P4 | commit (`ingest_commit_batch`) with `records: []`, so the batch becomes committed | SQL | yes: admission |

**Consumer, `staging.ts fanout()`, once per message:**

| Step | What | Where | Fenced by the org key? |
|---|---|---|---|
| C1 | `readStaged(key)` | S3 read | n/a |
| C2 | `ledger.fanoutFence` (`ingest_fanout_fence`): admission check, then `ingest_attempt_epochs(token)` | SQL, its own transaction | yes, but only for that transaction |
| C3 | `writeGroups`: canonical manifests and chunks | S3 | **no** |
| C4 | `ledger.commitRevisions` (`ingest_commit_revisions`): revision rows with a NULL batch id | SQL, its own transaction | yes, but only for that transaction |

**Retries and DLQ replay** re-run C1 to C4. The writes are idempotent (create-only S3; revisions take the higher
revision). While the org is held, C2 and C4 refuse with RH042 and the queue retries the message.

## 3. Gaps against the requirement

- **G1. Dispatch before any durable obligation.** P3 happens before P4, and nothing in SQL records that messages
  exist. A crash after P3 (lost commit), or a partial enqueue, leaves replayable work with no commit-time record.
- **G2. The consumer spans transactions and S3.** C2's key SHARED ends when C2's transaction commits. An install can
  then take the key EXCLUSIVE between C2 and C4, and C3 writes canonical S3 objects while the org is held. C4 is then
  refused, but C3's effect exists. So the SQL admission check doesn't fence the consumer as a whole.
- **G3. No completion record.** Revision rows don't name their batch or group, so nothing in SQL can say a message's
  work is done.
- **G4. Stale claim tokens stay effective.** `ingest_claim_attempts` rows are never deleted by cleanup; they go only
  when a user erase cascades on its batch. A retried batch gets a new token, but the old token's queued messages
  still pass C2 (`ingest_attempt_epochs` finds the old attempt) and write.
- **G5. History.** Batches staged before any new record can't be proven by it.

Facts that help:

- **Pending at install refuses.** A claim that's still pending makes `_install` refuse (RH042, 'needs no pending
  batch').
- **Bookkeeping cleanup (043880) never deletes batches or claim attempts;** it deletes only lazy-ack decisions.
- **A user erase** deletes the batch and (by cascade) its attempts, so later C2 calls for those tokens fail 40001
  'unknown claim attempt'. That's permanent, because tokens are random uuids and attempts are never recreated.

## 4. Design

Six new owner-only, insert-only records, plus guards in existing admission-class functions. Everything below runs
under the org key SHARED (the 062320 admission check), so an install's EXCLUSIVE serializes against it.

### 4.1 Registration before dispatch (closes G1)

A new admission-class RPC, `ingest_fanout_register(attempt, key, object_sha256, ranges)`, is called by the producer
between P2 and P3, and P3 happens only after it commits. It requires:

- the claim attempt exists and is the batch's current attempt (see 4.4);
- the batch is pending or committed;
- the org isn't held (admission check).

It inserts one row in `ingest_fanout_obligations`: (org, ws, origin, batch, claim_token, staged key, object
sha256, created_at). It also inserts one row per message range in `ingest_fanout_units`: (obligation, from, to).

The ranges are exactly the messages P3 will send (`fanoutMessages(key, groups)` is deterministic). It's idempotent
for the same (token, key, ranges); any other argument set for an existing (token, key) refuses.

The producer change is ordering only: `register`, then `fanout(...)`, then commit. A crash anywhere after
`register` leaves a durable obligation whose units are incomplete. A crash before it leaves no message and no
obligation.

### 4.2 The consumer lease (closes G2)

`ingest_fanout_fence` gains `p_unit` (the obligation and the range) and, in its transaction:

- refuses unless the unit exists and isn't terminal (4.4);
- refuses if a different, unexpired lease is open on the unit;
- inserts or renews `ingest_fanout_leases` (unit, lease_token, lease_until) and returns lease_token.

C3 runs under the lease. `ingest_commit_revisions` gains (unit, lease_token) and, in the SAME transaction as the
revision rows:

- refuses unless the lease is still the unit's current one;
- inserts `ingest_fanout_completions` (unit, lease_token, completed_at; one per unit, so a replay is idempotent);
- closes the lease.

The install proof (4.5) refuses while any unit of the org has an open lease, even an expired one without a
completion: that unit is simply incomplete. So an install can never commit while a consumer sits between C2 and C4.

- **If C2 committed before the install's EXCLUSIVE key:** the lease exists and the install refuses.
- **If the install committed first:** C2 is refused (RH042) before any S3 write.

So G2 is closed by state, not timing.

A crashed consumer leaves an open lease. The next delivery of the same message renews it after `lease_until` and
completes. While incomplete, the install refuses.

### 4.3 Empty groups and fenced sessions

A unit whose groups C2 fully fences (skipped) still completes in C4 with zero revisions: the completion records
the unit, not a row count. A message range with no groups can't occur, because `fanoutMessages` emits only
non-empty ranges. Registration refuses an empty range.

### 4.4 Terminal states (closes G4 and the abandonment cases)

A unit or an obligation is terminal when, and only when, a durable row in `ingest_fanout_terminals` says so, written
in an admission-class or erasure-class transaction:

- **Superseded:** `ingest_commit_batch` committing token T2 for a batch writes a terminal row for every
  obligation of that batch under a different token T1. Later T1 messages are refused at C2 (G4).
- **Erased:** the user-erase delete of a batch first writes terminal rows (erasure class, key SHARED) for its
  obligations, and the FK is ON DELETE NO ACTION. The obligation outlives the batch as history. Later messages are
  refused at C2: the attempt is gone (40001), and the terminal row is the proof.
- **Abandoned (lost commit):** the batch stays pending. That already refuses the install, so abandonment isn't
  needed for the proof. Recovery is the client's retry, which supersedes, or an owner-run `ingest_fanout_abandon`,
  which requires no open lease and writes terminal rows. It is the durable fence: every later C2 for those units
  refuses (55000).
- **Registered, never dispatched** (a crash between `register` and P3, or a partial enqueue): the units stay
  incomplete. Recovery is `ingest_fanout_redispatch(obligation)`, an owner tool that re-sends exactly the
  incomplete units' ranges from the obligation, or abandon.

A terminal unit with a completion is complete. Terminal without a completion means its remaining effects can never
land, because C2 refuses.

### 4.5 The proof predicate (read under the key, same transaction, after `_install`)

`fanout_proven(org)` is TRUE iff all of these hold:

1. **No pending batch:** the org has no pending `ingest_batches` row. `_install` already refuses one; this repeats it.
2. **No open lease:** no `ingest_fanout_leases` row of the org's units has no completion.
3. **Every unit accounted for:** every `ingest_fanout_units` row of the org's obligations has a completion, or its
   unit or obligation has a terminal row.
4. **Coverage:** the 4.6 condition holds.

The installer evaluates it on `q` after `HOLD_LIFECYCLE_SQL` and `_install`. Pre-checking before the key is
allowed only as a cheap early refusal. (At `1deed6f6` it's evaluated only before the key: blocker 1 of the T97
reply.)

### 4.6 Historical coverage and GC

**Coverage.** Obligations exist only for staging after this slot applies. The proof therefore also requires one of:

- (a) The org has no committed canonical batch older than the slot's coverage start. The slot writes a
  coverage-start row at apply, and a down/reapply starts a new period, as 062340 does.
- (b) A reviewed external proof covering that history. Two candidates:
  - the live-batches/v1 objects with infra's retention and deletion evidence;
  - evidence that canonical staged acceptance was never enabled for the org.

That evidence isn't in this repo, and its owner isn't assigned. Until one exists, an org with older canonical
commits stays refused (`hold_canonical_history`, as today).

**GC.** The records are insert-only and retained. A completed or terminal obligation may be pruned only after both:

- the org has no hold that could depend on it (all released);
- no FULL that could still be bound for the org predates its completion.

The pruning slot isn't part of this design; the first implementation keeps them forever (small rows). The staged
S3 object's retention is infra's, and the proof never reads it.

## 5. Interleavings

| Case | What happens | Proof outcome |
|---|---|---|
| Early delivery (C runs before P4) | The units exist (registered at 4.1) and C completes them. The batch is still pending | install refuses (pending) until P4. After P4, complete, so proven |
| Lost commit (crash after P3) | The batch stays pending and the units are registered (maybe completed) | refuses (pending) until the client's retry supersedes it, or an owner abandons |
| Partial enqueue | Some units have no message and stay incomplete | refuses until redispatch or abandon |
| Crash between register and P3 | Units registered, never sent | refuses until redispatch or abandon |
| Consumer crash between C2 and C4 | Lease open, no completion | refuses. Redelivery renews and completes |
| Install between C2 and C4 | C2 committed, lease open | install refuses (open lease). No S3 effect during a hold |
| Install before C2 | C2 refused RH042, queue retries | no effect while held; after release the unit completes |
| DLQ replay of a completed unit | C2 sees the unit complete and returns 'done' without leasing; C3 and C4 are skipped (idempotent) | no change |
| Stale token T1 after T2 committed | T1 obligations terminal (superseded); T1's C2 refused 55000 | proven if T2's units are complete |
| User erase of the batch | Terminal 'erased' rows, batch and attempts gone; later C2 refused | proven |
| Bookkeeping cleanup (043880) | Touches neither batches nor attempts | no effect |

## 6. Runtime changes the slot implies (for the implementer; not part of this checkpoint)

- `deliver.ts`: `ledger.fanoutRegister(...)` between `stageGroups` and `deps.fanout`.
- `staging.ts fanout()`: pass the unit to `fanoutFence`, carry the lease token to `commitRevisions`, and on a
  'done' unit skip C3 and C4.
- `ledger-sql.ts` / `ledger.ts`: the new calls; RH042 and 55000 mapping unchanged.
- `hold-lifecycle.ts`: `fanoutProof` becomes the SQL predicate above, evaluated on `q` after `_install`.
- The S3 ledger (`ledger-s3.ts`), if it has a canonical staged path: the same protocol, or refuse staging there.
  To be checked at implementation.

## 7. Open, for review

1. Lease length, and whether C2 should refuse a unit already leased by another live consumer (as specified) or
   allow takeover after expiry only (as specified for crashes).
2. Whether terminal 'superseded' should also be written when a NEW claim (not a commit) replaces an attempt, so a
   pending batch's old-token messages are fenced earlier.
3. The owner of the historical evidence (4.6 b).
4. The slot number, and whether the runtime change lands in the same review round as the slot.

## 8. Checkpoint 3: external writers that outlive their authorization (HOLD 3c524842f901; corrections d2089d286034, 9971b586b436)

The lease of 4.2 isn't a fence on S3.

**The failure.** Worker A passes C2 (lease L1), then pauses before or during its C3 PUT. L1 expires. Worker B renews
(L2) and completes C4. The install sees the completion and commits. A's PUT, authorized before the install, then
lands while the org is held. If an erase or a supersession happened between the two fences, that PUT can write
erased content. A SQL check at C4 comes after the write.

The same holds for concurrent duplicate deliveries and for any consumer authorized before a supersession or an
erase. **No SQL-side protocol can fence a writer whose object-store authorization predates the fence.**

### 8.1 Option F (fence at the object store); the general solution, NOT for wave 1

C2 mints the unit's write authorization (presigned PUTs, or short-lived scoped credentials, for exactly the unit's
keys), expiring at `lease_until`. Expiry is checked when a request is RECEIVED, not when it completes. So a PUT
admitted just before expiry can finish later: a large body, a slow client, or a multipart upload's later parts
and `CompleteMultipartUpload`. F is sound only with all of these:

- **(F1) A store-enforced completion bound `D_max`:** the object store's documented maximum duration of one
  accepted request, so an admitted PUT either completes or is cut off by the store within `D_max`.
  - It must come from the store's documentation and configuration, not from worker behaviour.
  - Without such a bound, an independent in-flight drain or fencing proof is required instead. One example: an
    object-store-side write freeze on the unit prefix, with the store's own confirmation that no request is in
    flight.
- **(F2) No multipart for unit keys, and a pinned per-PUT maximum body size,** so one PUT is one request and
  `D_max` is finite and documented. If multipart can't be excluded, `CompleteMultipartUpload` and every part need
  the same bound, and the authorization must cover the complete call.
- **(F3) The quiescence rule.** A lease, and the unit it authorized, is quiescent only after
  `lease_until + skew + D_max`. Takeover by another holder happens only after the same point. The install proof
  refuses while any lease of the org hasn't reached it, whatever its unit's state. The rule reads as: no lease
  with `lease_until + skew + D_max` later than now.
- **(F4) Nothing shortens the bound.** No row (`lease_released`, terminal or completion) makes a lease quiescent
  earlier while its authorization, or a request it admitted, can still be live. Supersession and erase write their
  terminal rows and then wait out the bound like everything else.

F needs infra and worker changes: workers must give up standing write credentials for canonical keys, use the
presign or scoped-credential path, and get the bounded single-request PUT. Owner: infra plus the consumer owner,
outside this repo. Until it's built and reviewed, F doesn't admit any org.

### 8.2 Option R (refuse unless no canonical fan-out can ever have existed); the wave-1 design

R admits an org only if no canonical external writer for it can exist, past, present, or during the transition.
Completed or terminal units do NOT qualify an org under R: a completed unit proves its own revisions were stored,
not that every writer it authorized has stopped. R requires all of:

- **(R1) Zero ever since coverage began.** No obligation or unit was ever registered for the org, and no writer
  capability (lease) was ever issued for it, since this slot's coverage start.
  - Read under the key, after `_install`, from durable evidence that survives GC. Either units and leases are never
    pruned while any org could still be admitted under R, or the slot keeps an insert-only per-org counter of
    registrations and leases ever issued, which GC never decrements and the proof requires to be zero.
- **(R2) Lifetime buffered acceptance through install.** Reviewed evidence that the org's acceptance was buffered
  for its whole history, from first accept to the install. It consists of:
  - zero canonical-acceptance `ingest_batches` rows for the org, pending or committed. A canonical-acceptance
    row is one with `publication_state = 'canonical' AND buffer_receipt_kind IS NULL`. `publication_state =
    'canonical'` alone is the wrong test, because a published buffered batch also reads `'canonical'`. (Correction
    of the text accepted at bc830bae. Read against the latest bodies, in
    `20261105062320_ingest_org_admission_fences.sql`.)
    - *A buffered receipt survives canonical publication.* Only the buffered commit writes `'staged'`, and its
      UPDATE requires `publication_state = 'buffered'`. Publication (`ingest_publication_claim`,
      `ingest_history_plan_claim`) selects only committed rows with `buffer_receipt_kind = 'staged'`. It then sets
      `publication_state = 'canonical'` and never writes `buffer_receipt_kind`. Nothing else clears the column.
      So a published buffered batch keeps `'staged'`.
    - *Every canonical acceptance has a NULL receipt, so the exclusion still applies.* A canonical claim inserts
      `publication_state = 'canonical'` with a NULL receipt; `'suppressed'` is set only when `p_mode = 'buffered'`.
      A resumed claim must match the row's `publication_state` ("explicit publication transition required"), so
      a buffered claim can never mark a canonical row. A canonical claim is refused while the org has any buffered
      row or buffer admission. A NULL-receipt `'canonical'` row is therefore canonical acceptance, staged
      (`records = []`, with a `FANOUT_QUEUE` message) or inline. SQL can't tell those two apart, so every such row
      counts, pending or committed.
    - `'suppressed'` (a buffered claim with nothing to write) stays `publication_state = 'buffered'`, since
      publication requires `'staged'`. It never matches either test.
  - no user erase of a canonical batch of the org (an erase deletes the rows, so this part needs the erase ledgers);
  - the external evidence of 4.6 (b) for the period before any SQL record.
  That external evidence (deploy and config history, or object-store retention) isn't in this repo; its owner is
  unassigned.
- **(R3) An enforced fence against introducing canonical staging during the transition.** In SQL, not by
  convention:
  - while the slot is applied, `ingest_commit_batch` refuses the staged shape (`records = []` with a non-empty
    `sessions`) outright for an org under R;
  - `ingest_fanout_register` and `ingest_fanout_fence` refuse for it;
  - all three are admission-class, so they hold the key SHARED and serialize against the install.
  An old-version producer then can't commit staged work (its batch stays pending, which refuses the install), and
  an old-version consumer fails C2 before C3. A deploy version floor is recorded in the release.
- **(R4) No pending batch** (already `_install`'s refusal).

If any of R1 to R4 can't be shown, the install refuses `hold_fanout_unproven`.

### 8.3 Recommendation for wave 1

R only. Canonical staging runs only on the non-buffered path, and only for batches wider than `inlineMaxSessions`.
So an org whose acceptance has been buffered for its whole history can meet R1 to R4, given R2's external
evidence. F is a separate infra project. The slot number and the production install stay held.

## 9. d5-gate-owner notes on checkpoint 1 (4bf6e1190b9c), as corrected

- **D1:** the same failure as section 8. It's closed only by F with F1 to F4. A check before each PUT narrows it
  and doesn't close it. Under R it can't arise, because R admits only orgs with no units or leases ever.
- **D2:** a lease on a terminal unit stops blocking only at `lease_until + skew + D_max` (F3). A `lease_released`
  row is diagnostic only and never shortens that (F4). `ingest_fanout_abandon` requires every lease of the unit to
  have reached that point. Under R there are no leases.
- **D3:** `ingest_fanout_redispatch` never calls `ingest_fanout_register`. It re-sends the incomplete units'
  recorded ranges, so a crash during redispatch can't create a second obligation or change the unit set.
- **What defines a lease:** wall-clock `lease_until`, as the expiry of the object-store authorization minted at
  C2, plus `skew + D_max` for quiescence. A delivery receipt never defines one.
- **Installer re-check:** `sessions-wave-tooling`'s review/0005-fanout-under-key @ 62cab8c9 re-evaluates
  `fanoutProof(org, q)` after `_install` on the transaction's own session and rolls back on unproven, matching
  4.5. There's still no production provider; the install stays refused.
