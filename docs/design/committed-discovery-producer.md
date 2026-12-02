# Opt-in committed discovery producer

This source unit adds an **off by default hint producer**, not a consumer
admission mechanism. No environment binding, queue, IAM change or activation
is included. Construct `s3Ledger` with
`committedDiscovery: { canonical: { provider, bucket, keyRoot } }` to opt in.
The canonical identity is trusted deployment configuration and may differ
from the ledger's bucket. The optional readonly `Ledger.committedDiscovery`
capability causes inline `deliverPrepared` to pass only the actual writer's
manifest key, acknowledged/read ObjectVersion and revision. Buffered and
staged fan-out are not qualified by this unit.

## Durable write order

1. An opted-in claim create-only anchors an absent privacy fence with a fresh
   incarnation, then re-reads it. Its pending batch pins the trusted canonical
   provider, bucket and key root before writing, beside its original stale
   ordinals, original record count and intended live, non-stale write positions.
   The first intent must account for that entire plan; later direct retries
   must account for every position bound to the current intent before deletion
   narrows it. Completion still requires the actual server writer references.
   Both first commit and recovery refuse another store identity or
   an older unbound discovery claim. A retry must not confuse revisions this attempt merged with revisions already
   stale before its writer ran. The batch digest binds input record order.
2. Before any canonical, staged or bucket object write, the server validates
   the actual kept raw groups. Distinct live groups sharing a physical layout
   path refuse before object mutation. After all inline canonical writes and
   the commit's existing fence read,
   commit validates the exact manifest locations against canonical key root,
   tenant, derived machine and the written source/session groups. It removes
   fenced groups and CAS-persistently binds the bounded discovery intent to
   the pending batch **before any revision-index merge**.
3. After revision merges, a create-only locator is persisted **before the
   final pending-to-committed CAS** and ACK. An existing locator must have
   exactly the same validated candidate bytes. A hint created before a
   failed final CAS is not committed authority.
4. A pending opt-in attempt with a persisted discovery intent resumes the
   exact original commit and token using its stored server writer references
   and exact original batch record ordinals. The server delivery layer supplies
   those positions beside its actual writer results; the committed batch binds
   them to the exact intent digest. Normalized layout paths
   never reconstruct raw membership. Distinct written raw groups that share
   a layout path are refused. Session epochs come only from the actual written
   raw groups, excluding unrelated stale or deleted aliases.
   It never re-runs canonical writes: the writer's 64-digest deduplication
   window can expire while an attempt is pending. The original stale mask,
   discovery time and surviving manifest versions stay unchanged. If B is
   deleted from an original A+B intent, recovery passes both original groups
   to commit without writing either. Commit first records B's re-arm erasure
   obligation, then may CAS-narrow the intent to A and A's original epoch.
   Narrowing must remove only currently deleted groups; it cannot add groups,
   replace references, add written ordinals or rebind generations. A direct retry
   must account for every position bound to the current intent before deletion
   can narrow it; retaining a manifest cannot drop a surviving sibling record.
   The changed digest invalidates
   the old A+B hint. A lost narrowing acknowledgement retries from A-only
   evidence, without restoring B even if B is later re-enabled.
   When every captured writer group is now deleted, commit rearms every such
   group and retires the obsolete intent in the same final batch CAS that
   marks it committed. Originally stale records remain excluded, even when
   their sessions are still live. No empty hint is created. Until that CAS
   succeeds the pending batch retains its original recovery evidence; after
   it succeeds the old immutable locator cannot match a committed intent.
   A lost final acknowledgement is an ordinary committed replay.
   If the intent is absent, a new delivery attempt refuses with
   `ledger_discovery_recovery_unproven`; stale revision indexes do not prove
   whether the original write occurred. An in-process caller retaining the
   original commit input and genuine writer references can retry that exact
   commit. Automatic recovery after losing those references is not provided.
   Recovery is qualified only for inline canonical delivery without replica
   or babysitter routing. An all-deleted pending retry requires the same durable
   writer intent and exact membership as a live retry. Without that settlement
   evidence it refuses with `ledger_discovery_recovery_unproven`, preserving the
   original pending claim and token. It never fast-acknowledges an outstanding
   canonical PUT: that write could land after a retry's marker had already been
   swept. A retained original server commit input can finish after its writes
   settle, rearming erasure before its final committed CAS. Marker/owner failure
   leaves the claim pending. When durable intent exists, recovery rearms the
   deleted captured groups through commit without rewriting canonical data;
   retirement removes the intent and membership together, so an old locator
   cannot authorize consumption. A changed canonical identity, fence
   incarnation, reset or live session epoch refuses recovery. Exact commit
   retry also refuses a recreated fence, recording re-arm obligations first.
   Commit enforces the claim's original discovery mode even before its first intent exists:
   a second process with the feature disabled cannot acknowledge it, and a
   legacy claim cannot be promoted by a feature-enabled commit. Drain legacy
   pending attempts with their original configuration before opt-in.
5. Committed replay after a lost ACK returns without new writes. An older
   attempt's commit cannot publish references after a new claim wins.

Default legacy claim/commit serialization and IO remain unchanged. The
existing legacy crash-after-index-merge test still expects `replay_fast`;
only opted-in pending claims use the durable discovery recovery path.

## Versioned locator and fixture contract

`src/session-ingest/committed-discovery.ts` defines the strict v1 encoding:

```
<keyRoot>/.ledger/committed-discovery/v1/t=YYYYMMDDHHmm/<sha256(candidate JSON)>.json
```

The minute is UTC **server discovery time**, not source-session creation.
The routed ObjectStore places this namespace in the ledger store; canonical
manifest refs continue to name the separately configured canonical store.

The candidate contains version, tenant (org/workspace/user), origin, batch
ID/digest and batch-ledger key, claim token, claim fence instance/version,
reset count and session epochs, trusted canonical provider/bucket/keyRoot,
all exact writer manifest refs, original excluded record ordinals,
`discoveredAtMs`, and `creation: { kind: "unknown" }`. Uploaded event clocks
are not authenticated creation provenance. Discovery time must never be
used to label an old session as a fresh native-created session.

The public v1 candidate retains its original 16 fields. Exact writer positions
live in private batch metadata: discoveryMembership contains the matching
intentDigest and writtenRecordOrdinals. The same batch CAS persists the intent
and this membership, and the final committed CAS binds both. A mismatch refuses.

Legacy 16-field and intermediate 17-field committed receipts without private
membership metadata still decode and replay with discovery enabled or disabled.
The 17-field form is decode-only; every new candidate uses the original 16-field
shape. Legacy pending intents remain
readable but refuse automatic recovery with ledger_discovery_membership_unproven;
normalized paths cannot supply the missing raw membership. An active upgrade
with such pending state requires a separately qualified drain or retirement
plan; this unit does not infer or migrate those attempts.

Turning discovery off preserves committed replay and refuses pending opt-in
attempts as before. Read-only replay of new 16-field committed state against
the prior 4a305974 implementation is checked separately. That prior reader
cannot read the intermediate 17-field form; mixed-format stores must retain a
compatible reader. Other binary rollbacks, pending opt-in state and resumed
opt-in writes are not qualified. They require a reviewed inventory, drain or
retirement plan and qualification of the selected writer. No runtime migration
or activation is included.

`BatchDoc.discovery` contains `{ digest, key, candidate }`; the final batch
CAS binds this intent to its token and fence snapshot. The typed validator
and real fs-store integration fixtures are in
`src/session-ingest/__tests__/committed-discovery.test.ts`. Maximum candidate
size is 128 KiB and maximum manifest count is 64; oversize/missing/malformed
references refuse before index merges. There is no transcript content in a
candidate, but tenant/session identifiers still require ledger privacy/IAM.

**Partitions remain mutable indefinitely.** A delayed direct commit retry
can populate its previously persisted minute after a scanner has passed it.
The fixture demonstrates this explicitly. A future consumer must durably
revisit old partitions (or use a separately proved durable notification
index); a monotonic time cursor or a fixed lookback cannot establish no
missed arrivals. Unknown-created candidates require guaranteed scan time
separate from any authenticated fresh-session lane.

## Consumer activation remains held

Presence and ObjectVersion are locators, not authority. This unit does not
implement a reader and does not establish the 30/60-second service targets.
Older receipts support idempotent replay. Hint consumption still requires
complete claim-plan and written-membership accounting. Before using a hint,
a consumer must prove the actual committed batch CAS,
exact attempt and intent digest, current incarnation, tenant/owner/origin
and privacy generations, and canonical identity. It must account for all
manifest groups and siblings through apply. A current manifest can contain
bytes inherited from another uncommitted attempt; its current ETag or
revision alone does not authorize those bytes. That snapshot/apply problem
is deliberately unresolved here, so consumer activation remains held.
Neither these hints nor the existing listing repair path may bypass the
existing canonical and privacy gates.
