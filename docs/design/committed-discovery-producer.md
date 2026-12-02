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
   ordinals and original record count. Both first commit and recovery refuse another store identity or
   an older unbound discovery claim. A retry must not confuse revisions this attempt merged with revisions already
   stale before its writer ran. The batch digest binds input record order.
2. After all inline canonical writes and the commit's existing fence read,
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
   those positions beside its actual writer results; normalized layout paths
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
   replace references, add written ordinals or rebind generations. The changed digest invalidates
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
   or babysitter routing. All-deleted retry may fast-commit with no intent;
   old hints cannot bind its final token. A changed canonical identity, fence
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
all exact writer manifest refs, original excluded record ordinals, exact
written record ordinals bound into the candidate digest,
`discoveredAtMs`, and `creation: { kind: "unknown" }`. Uploaded event clocks
are not authenticated creation provenance. Discovery time must never be
used to label an old session as a fresh native-created session.

The unreleased local v1 candidate now has 17 fields. Earlier prototype intents
without written ordinals are refused; path normalization cannot supply the
missing membership proof. This source change adds no runtime migration or
activation.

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
Before using a hint, a consumer must prove the actual committed batch CAS,
exact attempt and intent digest, current incarnation, tenant/owner/origin
and privacy generations, and canonical identity. It must account for all
manifest groups and siblings through apply. A current manifest can contain
bytes inherited from another uncommitted attempt; its current ETag or
revision alone does not authorize those bytes. That snapshot/apply problem
is deliberately unresolved here, so consumer activation remains held.
Neither these hints nor the existing listing repair path may bypass the
existing canonical and privacy gates.
