# Canonical fan-out proof for the org admission hold (gap B)

Status: design checkpoint 2, records only (checkpoint 1 at 2f2bc343; HOLD 3c524842f901 answered in section 8; d5 notes 4bf6e1190b9c in section 9). Owner: sessions-authority-evidence (062320 author), accepted under T97.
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

## 8. Checkpoint 2: external writers that outlive their authorization (HOLD 3c524842f901)

The lease of 4.2 isn't a fence on S3.

**The failure.** Worker A passes C2 (lease L1), then pauses before its C3 PUT. L1 expires. Worker B renews (L2) and
completes C4. The install sees the completion and commits. A then resumes, and its PUT, authorized before the
install, lands while the org is held.

Two things make this worse than a duplicate:

- If an erase or a supersession happened between A's C2 and B's C2, B fenced sessions that A didn't. So A's late
  PUT can write content that was erased.
- A SQL check at C4 comes after the write, so it can't help.

The same holds for duplicate deliveries running concurrently, and for any consumer authorized before a
supersession or an erase.

**Conclusion.** No SQL-side protocol can fence a writer whose S3 authorization predates the fence: S3 never
consults SQL. There are only two sound options.

### 8.1 Option F (fence at S3): authorization that expires at S3

C2 mints the unit's S3 write authorization: presigned PUT URLs, or short-lived scoped credentials, for exactly the
unit's object keys, with an expiry enforced by the object store at request time, equal to `lease_until`. The
worker holds no standing write credential for canonical keys.

Then:

- A late PUT after `lease_until` is refused BY S3, whatever A's process does.
- A takeover lease (B) can start only after `lease_until + skew`. Skew covers the object store's clock tolerance
  and is a reviewed constant.
- The install proof (4.5) treats a unit as quiescent only if it's completed or terminal AND no lease of it ends
  later than `now - skew`.

Supersession and erase do the same: they write the terminal row, and every authorization already issued for the
affected units expires by its own `lease_until`. The install refuses until then.

This needs runtime and infra changes: workers must give up bucket-wide write credentials for canonical keys, and
the R2/S3 presign path must be in place. Owner: infra plus the consumer owner. It's out of this repo's scope as
code. It would be the only way to admit an org with live canonical fan-out.

### 8.2 Option R (refuse): no fan-out possible, proven structurally

Without option F, the install is admitted only when the org can't have an outstanding canonical external writer.
That needs both:

- **(R1) No canonical staging can start.** All of these are required:
  - `ingest_commit_batch` refuses a canonical commit with `records = []` and a non-empty `sessions` list (the staged
    shape) unless the batch has a registered obligation. So an old-version producer can't commit unregistered
    staged work; its batch stays pending, which refuses the install.
  - `ingest_fanout_fence` requires a registered unit. Its signature changes, so an old-version consumer's call fails
    before C3.
  - A version floor in the producer and consumer deploys, recorded in the release, so no mixed-version producer
    stages.
- **(R2) No legacy queued work can still write.** Any message that passed C2 before the slot applied is an
  unregistered external writer that SQL can't see. So coverage (a) of 4.6 becomes this: the org has no
  `ingest_batches` row (pending, committed, or deleted by erase) whose claim ever passed C2 before the slot.

  SQL can't show that for deleted rows, so in practice it's: no canonical batch for the org before coverage start,
  plus no user erase of a canonical batch before it, plus the external retention evidence of 4.6 (b). Otherwise
  refuse.

  An abandoned or deleted batch's queued messages are only harmless once they can't pass C2. After the slot, they
  fail C2 for lack of a unit. Before the slot, they're exactly the R2 risk.

### 8.3 Recommendation for wave 1

Option R, and keep the install refused for any org that can't meet R2. Canonical staging runs only on the
non-buffered path, and only for over-wide batches. So for an org whose acceptance has been buffered for its whole
history, R2 can be met. That takes reviewed evidence, from outside this repo, that its acceptance was buffered,
plus zero canonical `ingest_batches` rows.

Option F is the general solution, and a separate infra project.

Until either is reviewed, `hold_fanout_unproven` stays the install's answer.

## 9. d5-gate-owner notes on checkpoint 1 (4bf6e1190b9c)

**D1, a stale lease writing S3 after an install.** This is the same failure as the HOLD in section 8, and it gets
the same answer.

- d5's (a), a check before each PUT, narrows the window but can't close it: the PUT itself is the delayed
  operation.
- d5's (b), waiting out the lease plus C3's maximum duration, is sound only if C3's duration is bounded by
  something the worker can't exceed. That means expiry enforced by the object store (option F), with
  `lease_until` as the authorization's expiry and the wait being `lease_until + skew`.
- d5's (c) isn't acceptable for erased content.

So D1 is closed only by option F; under option R it can't arise, because no unit exists.

**D2, a terminal unit with a live lease never closing.** Predicate 2 of 4.5 changes to: no lease of the org whose
`lease_until + skew` is later than now. That holds whether its unit is completed, terminal or open.

- A lease on a terminal unit therefore stops blocking once its authorization has expired at the object store
  (option F). After that, no write under it can land.
- The refusal paths (C2 refusing a terminal unit; C4 refusing a stale or terminal lease) also write a
  `lease_released` row in their own transaction. It's best-effort, so a released lease stops blocking at once, but
  correctness rests on the expiry, not on the row.
- `ingest_fanout_abandon` requires every lease of the unit to be expired or released, by the same rule. It can then
  always run eventually, instead of requiring 'no open lease'.
- Under option R there are no leases.

**D3, registration across redispatch.** `ingest_fanout_redispatch` never calls `ingest_fanout_register`. It
re-sends the incomplete units' recorded ranges `{key, from, to}` for the obligation as it already is. A crash during
redispatch therefore can't create a second obligation or change the unit set. Duplicate sends are just duplicate
deliveries, which the lease handles.

**Section 7 addition: what defines a lease.** Wall-clock, `lease_until`, as the expiry of the S3 authorization
minted at C2 and enforced by the object store (option F). A delivery receipt can't define it, because a redelivery
isn't evidence that the earlier holder stopped. Until option F exists, no lease is admitted, and the install stays
refused (option R).

**Installer re-check.** `sessions-wave-tooling`'s review/0005-fanout-under-key @ 62cab8c9 re-evaluates
`fanoutProof(org, q)` after `_install` on the transaction's own session, and rolls back on unproven. That matches
4.5. There's still no production provider, so the install stays refused.
