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
(The producer replaces the pre-cutover-origin rule with the live start; see
"Pre-cutover origins" below.)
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

## Producer decisions (2026-12-23)

These close the RFC's open conditions for the staging producer. Each one names
its test in docs/session-created-v1-producer.md.

### Live provenance: a server-recorded live start

No upload byte can prove live. A history export carries live sync, a new
origin's backlog, a reinstall's re-export and legacy replays in identical
bytes. So `live` comes from a record the server writes itself, not from the
batch.

- **The route.** `POST /v1/delivery/live-start` on the self-host ingest edge.
  It uses the same bearer and introspection as `/v1/delivery/batches`. The body
  is `{originId, sessions: [{source, sessionId}]}` (1 to 64 sessions). Desktop
  calls it once, when its live watcher first sees a session start, before that
  session's first upload. It never calls it for a backlog, a re-export, a
  recovery or a replay. Only the client can keep that promise. The server
  cannot tell a backlog session first seen on this route from a new one.
- **Routing.** The path sits under `/v1/delivery`, which every shipped ingress
  already sends to the ingest edge (native) or to relaygate (gate-only).
  relaygate forwards only the delivery routes it knows, so it forwards this one
  explicitly (relaygate#85): a write on every session it names, as a selection
  is, claiming none. Ids the edge already has indexed are refused by the edge.
- **The record.** In one transaction the route writes one row per session into
  `session_created_v1_live_starts`. The row holds digests of the key, the user
  and the origin, plus `started_at` from the database clock. It writes the row
  only if the id has no prior-seen fence and no `session_index` row in any
  tenant. The first start wins. The origin is kept for audit only: any of the user's
  machines may then commit the session, so one person's two machines that
  capture one session still converge on one event. The answer is always 202
  with no body, and the SQL function answers nothing either. A mint or prepare
  reports only `ineligible` for a key it refused, never "prior seen", so no
  refusal tells a caller whether an id was seen. A mint that succeeds does tell
  the runtime role (it must: its sender sends what was minted), so a caller
  holding that role and a recorded live start can still learn that an id was
  unseen, at the cost of claiming its fence and minting it.
- **The mint.** The minting entry, on both ledgers, derives `source` itself.
  A commit is `live` for a key only when all of these hold:
  - a live start exists for that key, by the same user;
  - the live start began at most 15 minutes before the commit;
  - this commit claims the key's prior-seen fence fresh.

  Anything else is `unknown`, and an unknown commit mints nothing. The
  admission path does not matter: the synchronous route, the HTTP queue and
  upload-inbox promotion all commit through the same entry and join the same
  record. Nothing travels in the batch, the inbox object or the upload witness.
- **Why not a separate admission route.** Desktop uploads through three
  transports, one of them a direct S3 PUT that Control authorizes. A separate
  live route would need Control to bind the route into the upload witness MAC,
  and a new contract on every transport. A live start is one extra call. It
  needs no secret, and it reaches every transport through the database.

### S3 ledger: the batch record's CAS is the transaction boundary

Staging ingest runs `INGEST_LEDGER=s3` (decision 0005). We considered moving
staging ingest back to the SQL ledger:

- That would make staging unlike production, which is on the S3 ledger.
- It would reverse decision 0005's sequencing on staging. The fence-authority
  marker and the re-arm sweeper for the backfilled org are S3 facts.
- The SQL revision index has not seen anything admitted since the switch, so
  stale and replay judgments would be wrong until it was backfilled.

So the S3 path gets a transaction boundary instead. The S3 ledger already has
exactly one linearization point per batch: the batch record's
`pending -> committed` PUT with `If-Match`. A claim that loses that CAS never
commits.

1. After the commit's fence checks and index merge, and right before the CAS,
   the S3 ledger calls `session_created_v1_prepare` in SQL. That one
   transaction claims the prior-seen fences and derives `source` exactly as
   above. It also writes a **prepared** intent for each eligible key. The
   intent is bound to the batch record (its object key) and to this attempt's
   claim token. A resumed attempt adds its new token to the same intent, and
   the intent's identity is never minted twice.
2. The CAS commits the batch, or it fails and the attempt is superseded.
3. The sender resolves prepared intents before sending them. It reads the
   batch record. If the record is committed under one of the intent's tokens,
   that version's `LastModified` becomes `accepted_at`. That timestamp is
   assigned by the object store when the CAS landed. If the record is committed
   under another token, or is missing, the intent is voided. It is also voided
   if the record stays pending past the claim's lifetime (1 hour). Voided means
   suppressed, raw ids cleared, nothing sent.

Tradeoff: with the producer enabled, S3 commits depend on Postgres being up.
The prepare is a retry, never a silent skip. Decision 0005 keeps claims and
commits SQL-free. This dependency is opt-in and applies only to the
self-host producer. A prepared intent whose batch never commits leaves its
fence claimed, so that session stays private. That fails closed.

The S3 path's prior-seen record during disabled periods is `session_index`,
checked by id in every tenant (Relaygate keys access by the id alone). The
indexer indexes every committed S3 session within about a minute. Both the
live start and the prepare refuse an id that has a `session_index` row
anywhere. The S3 path has no trigger watermark, so a session committed while
the producer was off and not yet indexed at re-enable could look new. Re-enable
only after the indexer has caught up past the disable.

A retry of an S3 batch whose records an earlier attempt already merged takes
the ledger's fast path. With the producer on, that path also takes a real claim
token and runs the prepare before its CAS, so no batch commits unprepared,
whatever failed before.

On the S3 ledger, `ingest_batches` and `ingest_session_ownership` are not
written. The prepare records each (origin, user) pair it sees in
`session_created_v1_origin_users`. Another user on a minting origin refuses the
mint, suppresses the other user's pending or prepared intent, and makes the
pre-send recheck fail, as on the SQL path.

### Pre-cutover origins

The SQL path used to refuse every session from an origin whose first batch
predated the cutover. That rule stood in for live provenance: such an origin's
history may hold sessions the backfill never saw. A never-seen session now mints
only with a live start recorded after the cutover, by the same user, at most 15
minutes before its first commit, and only if no tenant has it indexed. No
server check can tell an old machine's never-uploaded backlog from a new session
either way: the old rule never covered a fresh install exporting old history,
and only the client's promise covers both. Keeping the rule would block every
machine that existed at the cutover, so it is dropped on both paths. This
relaxes a requirement of the cross-reviewed RFC; the Control #546 reviewers
sign off on it before enabling.

### Commit witness on both paths

- SQL ledger: `pg_xact_commit_timestamp` of the minting transaction. This
  needs `track_commit_timestamp=on`. Without it nothing is sent.
- S3 ledger: the committed batch record version's `LastModified`, read back
  by the sender. Second precision, assigned by the store, never by the
  application clock.

### Admission serialization

- SQL ledger: every writer takes the user's fence lock and then the
  prior-seen rows in id order, inside the commit transaction. The first commit
  to claim a key's fence is the only one that can mint it. This holds whatever
  the admission mode, so admission serialization is not a correctness
  requirement. `SELFHOST_ADMISSION_SERIALIZE_SESSIONS` only orders work.
- S3 ledger: the prepare takes the same row locks in SQL. Two batches of one
  new session (one origin or two) race on the fence row, and only the first
  prepare mints. If that batch's CAS then loses, its intent is voided and the
  session stays private.

### Keyed tombstone

The prior-seen fence and the intents' digests are HMAC-SHA256 under a 256-bit
key, not plain sha256. The key is generated in the migration from the
database's own randomness (`gen_random_uuid`, hashed). It is stored as its
inner and outer pads in an owner-only table. Every digest is computed by
owner-only functions, so no runtime role can read the key or compute a digest
for a guessed id. Before, anyone holding a session id and read access to
`_seen` could confirm its tombstone. Now that takes the owner role. The key
never rotates: rotating it would turn every fence into a fresh key. If the key
is lost, the fences become unmatchable, so re-applying the migration must also
re-run the cutover. The down migration drops the key together with the fences
(and already refuses after the cutover unless `drop_fences` is set). No new
secret is provisioned.

### Erase flows touch the intents

Erasure no longer waits for the sender's sweep. Statement triggers on
`session_erasure_fences`, `upload_deletions`, `operator_user_erasures` and
`upload_resets` suppress matching pending or prepared intents and scrub
retained ones, in the eraser's own transaction. They do this whether or not
any sender is running. The sweep stays as a second line of defence.

### Cutover backfill, paged

`session_created_v1_cutover(p_limit)` backfills one page per call and keeps
its cursor in the state row. The page walks stored revisions, claims, deletions,
erase fences and `session_index` with its aliases. History is complete only
after the call that returns no cursor. The migration's triggers record every
write from the moment they exist, so later pages never miss a concurrent
write.
