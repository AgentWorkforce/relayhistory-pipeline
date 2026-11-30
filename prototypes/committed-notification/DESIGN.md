# Committed notifications for the S3 admission path

Review proposal and dependency-injected protocol model. This directory is not
imported by production code. It adds no mode, environment setting, queue, IAM
permission, migration or deployment. Passing its tests is not evidence that a
native session is readable within 30 seconds or summarized within 60 seconds.

## Pinned source evidence

The ingest evidence below is from `ef7cc7b8357dfc3a30bae770c1358e42b2345f5c`;
the consumer evidence is from `bda9ce714e9543930f3ca3942cf4a5da3fdf1b47`.
This proposal requires qualification against those contracts, independently of
unrelated migrations on main.

* `src/session-ingest/selfhost-server.ts:224–249,256–288,329–351` constructs
  one S3 ledger for synchronous, async and promoted uploads. The canonical
  target and ledger may use different buckets through `selfhostStores`.
  SQL is not the admission commit authority for this path.
* `selfhost-admission.ts:412–436` calls the existing `admitMessage` consumer.
  `deliver.ts:528–564` writes canonical objects, rechecks consent, then calls
  `ledger.commit`. Its current commit input discards the manifest references.
* `writer.ts:104–110,357–407` returns a server-computed manifest key,
  parsed manifest and exact `ObjectVersion`, including the PUT acknowledgement.
  `WriteTarget` has a store and key root; configured bucket identity must be
  attached at the trusted runtime boundary, never taken from the HTTP payload.
* `ledger-s3.ts:227–243` stores batch digest, receipt, attempt token, fence
  incarnation/version, reset count and per-session epochs. `commit:1254–1334`
  rechecks the fence, writes re-arm markers and merges revisions before the
  final pending-to-committed CAS. This final CAS is the existing durable commit
  boundary. A separate SQL outbox cannot be atomic with it.
* `pointer.ts:98–137,265–312` treats events as hints, checks bucket/prefix and
  managed publication authority, then reads the CURRENT manifest under its
  pointer lock. An event's version does not select the bytes consumed.
* `consumer-service.ts:1135–1273` privately composes the runtime identity,
  tenant-policy, staged-schema, locks and publication guards. `runWorker`
  additionally gates work on live schema/role validation. There is no exported
  self-host runtime factory for a reserved one-key consumer.

## Authority decision

Raw canonical-object bucket notifications cannot authorize processing. A PUT
can precede a failed commit; an old committed hint can encounter a newer,
uncommitted overwrite. They may be transport hints only after an independent
commit proof is resolved and checked across the entire guarded operation.

Adding a reference to a receipt is necessary but not sufficient. The writer
appends to the current manifest's chunks before committing its own receipt.
Batch B can therefore inherit batch A's uncommitted bytes and then commit B.
`relayhistory_live.batches` remembers only the last 64 digests; it is not a
complete per-chunk commit proof. A committed B reference must not bless A's
bytes. The source owner must qualify either a complete authenticated commit
lineage for all inherited bytes or a writer protocol that serializes against
a committed frontier with crash recovery. This proposal does not choose or
implement either larger writer change.

Similarly, a preliminary version HEAD followed by the unchanged processor is
unsafe: the object can change between the check and its reads. Sibling and
move-probe manifests also need coverage. Privacy fences may change while a
pass runs. `withCommittedSnapshot` in the prototype marks this missing
adapter; its simple test stand-in is not a production implementation.

## Narrow additive patch sequence

1. Add an opt-in optional committed-notification member to the existing batch
   commit document, written in the SAME pending-to-committed CAS. Derive its
   refs only from `WriteResult`; bind configured canonical bucket, exact
   key/version/ETag, raw tenant identity plus canonical scope, manifest
   revision, receipt, batch digest, attempt token and the existing fence
   incarnation/version/reset/session epochs. No payload, credentials or raw
   client destination enters it. Reject invalid/oversized members. Preserve
   existing valid legacy documents and default-off commit bytes. Publish no
   refs for deleted/fenced sessions; a commit may succeed while scheduling
   erasure. Preserve an existing intent on idempotent commit/replay, including
   recovery from an ambiguous committed-CAS response.
2. Resolve the inherited-byte and concurrent-read authority requirements
   above before connecting an intent to the processor. Exact refs are a wake
   and proof locator until this is done. A processor adapter must reuse the
   existing pointer/publication/tenant/privacy/scrub/partial guards, not copy
   them into a second runtime. Extract shared runtime construction and outcome
   accounting in a separately coordinated source change; preserve all live
   readiness gates. Keep cadence and brief source changes disjoint.
3. Deliver ledger-locator-only notifications after a successful commit.
   A lost send must not lose the intent. A bounded, restart-safe dispatcher
   discovers outstanding committed intents without enumerating the whole
   canonical bucket. The current per-user batch layout has no bounded global
   pending index: a post-commit index write alone recreates the crash gap.
   Qualify an index written before commit (non-authoritative candidates whose
   batch document is always checked), or another durable bounded discovery
   mechanism, including its retention and repair path. Do not promise the
   existing broad scan meets the target. Queue acknowledgement follows durable
   outcome recording. Duplicate sends and expired leases remain safe.
4. Reserve processing capacity independently of broad reconcile, with per-user
   and per-org quotas and fair rotation across batches. Do not stop the broad
   repair path. Keep a nonzero budget for historical/unknown work. The pure
   `fairRound` helper demonstrates a single round only: a persistent rotating
   cursor, durable lease arbitration across replicas, queue grouping and
   database resource admission still require integration proof. Creating a
   second queue without isolating the execution/pool bottleneck is insufficient.
5. Classify native creation separately from upload arrival. Manifest
   `created_at` is server upload time; `session.started_at` derives from record
   time and is not independently authenticated native creation evidence.
   Qualify an explicit native creation provenance contract with the producer.
   Unknown provenance remains unknown; historical backfill uploaded now must
   not be labeled a new native session. Observe actual native-creation-to-read
   and native-creation-to-summary timing externally after activation.

No activation strategy is approved by this prototype. The source owner must
review the authority protocol before publishing an adapter or enabling any
new notification route. Queue/IAM provisioning follows separate review.

## Outcome and retention contract

* A receipt not committed, a mismatched/newer-uncommitted object, missing
  proof, pending privacy control or transient exception is retriable.
* Busy and partial outcomes remain retriable. Zero `batchItemFailures` is not
  a completion proof: the existing processor logs partial search outcomes
  without adding batch failures. A completion ack needs the existing full
  post-index proof, including the committed source set and privacy epoch.
* Preserve durable attempt/backoff/dead-letter semantics by sharing the
  service's existing outcome accounting. A bounded poison policy records a
  terminal dead letter; it must not claim the session complete. Repeated
  transport duplicates must not spend another logical attempt.
* A current erase/privacy fence suppresses processing. Never revive an
  unchanged dead letter, old incarnation or erased source from a delayed hint.
  Fence evaluation must cover the apply, not only receipt lookup.
* A per-intent ack never advances the broad reconcile high-water mark/cursor.
  Intent/receipt GC cannot remove unacknowledged work; a tombstoned retained
  proof must prevent replay after privacy erasure without retaining content.
* Operator output is counts and closed reason codes only. Current processor
  logs include identifiers, so a qualified sink must enforce this requirement;
  the prototype emits no operational logs and stores only synthetic fixtures.

## What the model tests do and do not prove

The tests exercise disposition logic, authoritative-ref selection, missing
events/crash recovery assumptions, duplicate/reordered hints, overwrite
deferral, erase suppression, busy/partial/poison outcomes, independent work
progress, arrival-independent classification and one fair selection round.
Their injected commit reader, snapshot gate, idempotence and locator scan are
model assumptions, not implementations. They do not prove S3 CAS atomicity,
full lineage, TOCTOU resistance, real lock/privacy behavior, IAM isolation,
durable discovery, crash replay, multi-replica fairness, or production SLOs.
Those require tests against the actual ledger/writer/processor adapters and
fresh native sessions while the real broad backfill remains saturated.
