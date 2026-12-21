# session.created.v1

Draft for Control #546 cross-review. Staging only. Default private.
Keep SESSION_CREATED_V1_ENABLED unset or false. Only explicit true enables
publication after both sides pass review. No consumer or endpoint is assumed live.

## Acceptance and identity

Direct admission and asynchronous fan-out must converge on the same final
per-session transaction. Resolve aliases within the authenticated tenant
before claiming (org_id, workspace_id, harness, canonical_session_id).
Serialize alias changes, erasure and first acceptance against that key.
Atomically persist the final accepted record, a unique prior-seen fence and
one immutable delivery intent. Rollback leaves none. Never emit from a batch
ACK, staged object, retractable log marker, directory entry or ownership row.
If either path lacks this transaction boundary, keep publication disabled.

Before cutover, capture historical keys and aliases under a consistent
snapshot with concurrent writes tracked through a gap-free watermark.
Keep recording prior-seen facts during disabled periods. Do not backfill
events. Incomplete history, ambiguous alias, pre-cutover origin, untrusted
provenance or a missing watermark suppresses creation even on a fresh upload.
Retain a privacy-reviewed non-reversible keyed tombstone for erased identities
and aliases. If retention is disallowed, fail closed for possible reuse.
There is no generation in v1. Reuse stays private.

## Wire contract proposed for review

One JSON object per HTTPS POST to the staging Control service at
/internal/v1/events/session-created. Validate the server certificate and pin the configured service origin.
Reject redirects. For staging only, Control may authenticate a dedicated,
rotatable bearer scoped to this route and environment. Require the
Authorization header, reject missing or invalid credentials before processing,
and never log the header or persist it in the ledger. Use approved runtime
secret injection only. No shared or user credential and no fallback on failure.
Ingress mTLS requires a separate identity binding. This proposal grants no
authority to provision credentials or activate delivery.

| Required field | Type and meaning |
| --- | --- |
| type | literal session.created.v1 |
| event_id | UUID string, allocated once in the transaction |
| org_id, workspace_id, harness, canonical_session_id | nonempty opaque strings, one field each, never inferred by the consumer |
| creator_user_id | opaque string or null |
| attribution | verified or unknown. Require verified sole creator evidence for verified, otherwise null creator and unknown |
| source | live, replay, reconstruction, legacy_replay or unknown. Only original trusted live acceptance is eligible |
| accepted_at | RFC 3339 UTC string from the authoritative final transaction commit |

Use the Control user ID for creator_user_id and the Control workspace ID
from the upload claim for workspace_id. canonical_session_id must equal the
exact Relaygate upload ID. Relaygate keys access by that ID alone. Ambiguous
aliases or conflicting bindings across harnesses or tenants must stay private.
Test each mismatched ID independently on both paths, including a same-ID
cross-harness collision. Assert no audience grant.

No transcript, titles or raw aliases. Reject malformed fields and conflicting
identities. A batch uploader alone cannot prove the creator. Use a durable
commit witness bound to the intent to finalize accepted_at before sending.
Transaction start, application clock and delivery time are invalid substitutes.
Until both paths have a proven commit witness, keep the publisher off.
Replay, reconstruction and legacy_replay never create a live intent.

## Delivery and recovery

Deliver at least once from committed intents only. Persist the exact envelope
before first send. Use event_id as Idempotency-Key and retry the identical
body after timeout, 429 or 5xx with bounded exponential backoff and jitter.
A 2xx means Control durably committed its decision or recognized an identical
duplicate. The ACK covers both claim and decision commits, not the later Relaygate
write or proof, which Control recovers. Quarantine 409 key_claimed (new ID
for an existing key), 409 event_mismatch (changed body for the same ID)
and 422 malformed bodies without retry. Test each response. A downstream
409 tombstoned leaves the audience private even after a successful ACK.
Bound attempts and retain exhausted intents for reconciliation. Never regenerate
identity, source or commit time. Disable sending on rollback, preserve fences
and reconcile outstanding intents before resuming. Do not publish disabled-era
sessions on restart. Recheck erasure before delivery. Control must also fence
in-flight delivery, manual changes and erasure under its durable decision ledger.

## Synthetic acceptance matrix

Run every case on both paths with no external calls. Assert persisted rows,
wire bodies and effective audience. These are requirements, not test results.

1. Concurrent origins or aliases converge on one key and one event.
2. Staged ACK followed by refusal, rollback or log retraction emits nothing.
3. Crash before commit leaves no intent. Crash after commit or lost HTTP ACK
   redelivers identical bytes and produces one durable Control decision.
4. Replay, reconstruction, legacy replay and pre-cutover alias rediscovery
   cannot upgrade provenance or create a new live event.
5. Disable, concurrent cutover and re-enable preserve prior-seen suppression.
   Missing commit evidence or incomplete history keeps the session private.
6. Erase or manual audience change racing delivery wins. Reuse cannot share.
   Missing policy history or ambiguous creator stays private.

Also require the full Control #546 recovery and race suite, including policy
and membership as of accepted_at. Review admission serialization and live-sync
file claims before implementation. No activation, migrations or grants here.
