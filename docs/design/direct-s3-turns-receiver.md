# Hosted direct S3 turns receiver

HOLD for implementation review and hosted timing qualification.

## Wire and binding

History at `5797b277765234412245120bd6f64ae2050c079c` calls
`GET /v1/turns/capabilities` and `POST /v1/turns/batches` through
`TURNS_DIRECT_INGEST`. Use a named private entrypoint on the hosted ingest
Worker, enabled only by the exact string `true`. A separate entrypoint lets
both bindings keep their existing paths and the ordinary ingest binding keep
serving buffered cohorts. The direct routes reuse the bounded signed-request
verification, `rth:sync`, `parseTurnBatch`, and the Worker subrequest
budget. History batches at up to 500 records and a sum of 1,400,000 UTF-8
bytes for the serialized records. The receiver accepts the JSON envelope and
array separators under the existing 2 MiB wire cap. Verify that S3
revision-shard I/O, writes, and publication fit within the sender's 25-second
total deadline. Start the timing after the separate reader preflight and end
it at the final receipt after synchronous publication of every batch. Follow
each first write and update with an authenticated canonical GET to prove
visibility.

The 204 capability and successful POST both carry
`x-relay-turn-fence: registered-v1` and
`x-relay-turn-storage: s3-canonical-v1`. Successful responses omit
`x-relay-admission`. POST returns a durable receipt for the exact batch and
every revision in request order after the S3 commit, fence recheck, and
canonical visibility. The Desktop upload inbox has its own queued-status
contract and segment grammar. The colon-bearing turns origin uses the
existing S3 ledger's hashed origin and the server-derived writer machine.

## Authentication

History authenticates writes with the existing HMAC-SHA256 protocol. The
signature binds the timestamp, method, path, caller identity header, and
exact body digest. The private `TURNS_DIRECT_INGEST` binding selects the
receiver. The current signature carries no host or audience field. Require
the signed caller's org, workspace, user, and `rth:sync` at that entrypoint.

For the canonical GET, History mints an RS256 RelayAuth
`relayhistory_assertion` for the verified caller. Its sole audience is
the exact `READ_API_ORIGIN`, and `org`, `wks`, and `sponsorId` identify
that caller's org, workspace, and user, with `rth:read`. History sends the
auth-bound workspace to the turns route and checks the workspace response
header and each turn's session ID. The sender owner confirmed this contract.
The HS256 directory token used by the earlier sender is valid for the directory's
`/v1/canonical/*` route family. The turns route uses the RelayAuth verifier.
History checks the serving reader with a fresh caller assertion before a
non-empty direct write. The workspace-attested result must be 200 or the
specific `501 turns_no_pointers` result for a first write. This checks reader
admission. Publication still has to prove the new revision is readable before
the receipt. The hosted issuer's authority needs its own policy review.

## Authority, visibility, and erasure

- Require the verified org's own S3 fence-authority marker and check the
  global stop for capability, write, and replay. Reuse the ledger's validation
  and `ledger_fence_authority_missing` response. The existing claim permits
  a deployment-wide fallback and caches positive checks. The direct capability
  requires the org marker and current stop state.
- Read markers through the Worker's existing S3 Locker target, using the
  transcript srv-writer keys from its Secrets Store bindings. The read-only
  `MarkerReader` uses that target for both the org marker and the global stop.
  The deployed srv-writer currently lacks `s3:GetObject` on
  `<keyRoot>/.ledger/fence-authority/*`. The scoped
  `ReadFenceAuthorityMarkers` grant from the separate IaC change is an
  activation prerequisite. After Khaliq authorizes its deployment, verify
  the Worker's binding can GET the marker and stop, decrypt those objects
  through S3, and receive a reliable 404 for an absent marker. Keep
  `INGEST_DIRECT_TURNS_ENABLED` off until that verification. The inbox
  bridge has its own identity and binding.
  The same srv-writer policy covers managed `m=srv_*` images in the
  repository policy. The wildcard before `/v1/` spans the generation path,
  so the receiver needs no policy change for those image GETs and PUTs.
  [AWS Resource wildcard semantics](https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_elements_resource.html)
- Use Supabase to coordinate logical fences, consent, publication, and cleanup.
  Before any evidence PUT, check every turn's logical session against the
  `062020` register/import authority and the operator erase fence. Record a
  durable write obligation for the logical and physical scopes. Reuse the
  operator guard's obligation lifecycle and extend coverage to the logical
  turn fence and resets. Arm the direct writer before its S3 claim can create
  an ownership stub. Capture each materialized SQL deletion while the
  corresponding registry row still exists. The leased handoff mirrors the
  deletion to each writer's S3 fence, ensures the ownership stub, and arms the
  existing re-arm sweeper. An interrupted attempt leaves the SQL job available
  after backoff. A denied writer keeps its lease while healthy writers can
  finish. Claims schedule retries at two, four, then eight minutes, capped
  at eight minutes. A waiting healthy writer can run on the next minute
  tick. Its original enqueue timestamp still determines handoff age.
  A partially failed batch skips its readiness checkpoint.
  Hosted cleanup must run the handoff even when writers
  are idle or direct admission is disabled.
  The existing buffered GC Lambda runs the drain on its minute schedule with
  `INGEST_DIRECT_TURNS_FENCE_DRAIN=true`. This separate default-off mode reuses
  the Lambda's ingest SQL login. When both modes run, the 45-second budget
  gives buffered GC a 36.5-second deadline so G6 has about eight seconds
  even after SQL cancellation. The drain claims at most five handoffs and
  uses at most ten seconds, including after an early buffered error. A
  deferred or failed drain reports `DirectTurnFenceHealthy=0`
  independently of buffered GC health. The direct alarms cover unhealthy
  or missing drain reports and an oldest pending handoff age of five
  minutes. Age includes denied and leased jobs until their handoff is
  completed. The separate `DirectTurnManagedPurgeAgeSeconds` alarm
  covers retired or erased, origin-bound managed S3 publications that
  still have versions pending purge. Age continues after a handoff finishes
  and clears when the origin collector verifies purge. The hosted rollout
  requires proof that this alarm breaches after five minutes of a stalled
  purge or when its metric is missing, and clears after verified purge.
  The receiver requires a fresh checkpoint for its physical origin and schema
  generation. Before each checkpoint the Lambda conditionally creates or
  replaces and reads back one probe in each of the three control key families,
  even when the queue is empty. The probes use a reserved leading-dot
  namespace excluded from tenant keys and re-arm scans. The SQL checkpoint
  records the probe digest. Keep the drain,
  publication collector, and re-arm sweeper running during a write stop.
  The drain and direct write admission both require a separately reviewed IAM grant.
  Give the existing Lambda role `s3:GetObject` and SSE-KMS-conditioned
  `s3:PutObject` on these three suffixes below the transcript bucket's
  `96bulls/.admission-inbox/*/v1/ws=*/m=srv_????????????????????????????????/`
  prefix. The suffixes are `upload-fences.json`,
  `ledger/owners/o=<turn-origin-hash>/s=????????????????????????????????.json`,
  and `ledger/rearm/o=<turn-origin-hash>/????????????????????????????????.json`.
  The turn-origin hash is `2912d4aa081b95555a65b237ecabaadd6`, the first 32
  hex characters of SHA-256 of `relayhistory:conversation_turns:v1`. Add `kms:Decrypt` and `kms:GenerateDataKey` on the same
  existing transcript key, conditioned on S3 in the configured region and
  those object encryption contexts, in the role and key policies. The scope
  requires no bucket listing or version deletion. A 403 read can lead only to
  a create-only PUT. An existing unreadable object keeps its contents and
  prevents the handoff from completing. Keep the default off until a reviewed
  host proves both missing-key creation and reads of existing keys.
  [S3 GetObject permissions](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html)
  and [conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html).
- Use the S3 canonical ledger for claim and commit and the existing S3 writer
  for payloads. Fence the raw manifest's event-driven index path as well as
  the direct publisher. Once the ledger commits, publish
  `sessions.session_index` synchronously through the existing pointer
  ordering path. The publication decision must see current privacy fences
  and consent. Verify the canonical reader can see the committed revision
  before sending a final receipt.
- The hosted turns reader currently requires legacy coverage for a live
  canonical scope. A first-write `turns_no_pointers` response proves reader
  admission only. After publication, the scope needs an existing coverage
  marker or a trusted proof that it never existed in Neon. The separate
  reader HOLD at `95dadfa1104b3106705adbd8956096937a72be81` adds a
  read-role wrapper around the existing census predicate. It verifies the
  live writer provenance and the exact indexed ETag for every manifest in
  the snapshot. The hosted census must be sealed for the proof to succeed.
- A session previously written in buffered mode may already have a managed
  pointer for the same writer machine. The indexer ignores raw-manifest
  events for that machine, and the SQL pointer guard rejects an unrelated
  raw pointer. Stage a complete candidate in a separate managed generation,
  using the exact ETag and origin of the current managed head. Carry forward
  its registered chunks and writer identity. Keep the current pointer until
  the candidate can become the next revision in the same generation chain.
  The ingest role reads its scoped base through a dedicated RPC. Registration
  reserves that head version and ETag, and SQL publication checks them again.
  An unbound base needs a separate reconciliation before it is eligible.
- Bind each staged SQL candidate to the S3 claim token and batch digest at
  registration. After S3 acknowledges every object, persist the exact
  manifest ETag and pointer with the registered manifest digest before
  committing the S3 ledger. If index publication fails, recovery selects the
  token from the exact committed batch under its current S3 fence generation.
  A replay can resume only that attempt, then return the same receipt after
  visibility and current checks. Readback compares the indexed manifest
  version and receipt evidence tied to the signed revision ID and scrubbed
  record. If an S3 index merge or the final batch CAS failed, recovery can
  finish the same staged write. It checks the persisted staging witness,
  the current fence generation, and every S3 revision that already landed.
  The SQL transaction checks the existing
  sharing snapshot and operator, logical, and acquisition fences before it
  advances the managed head and index together. A sealed candidate can
  finish after its write lease expires if publication obtains the writer
  lock while the candidate still holds the head reservation. Reconciliation
  is still needed when cleanup or a later reservation wins first.
  A commit that re-arms cleanup after a fence move cannot attest visibility.
  If a newer published revision already wins for the same scoped turn key,
  preserve it and refuse the old
  signed batch with `409 turn_revision_superseded` and withhold its receipt.
  Check the canonical winner under the publication barrier before any recovery
  write. Exact current replays reuse the receipt after revalidation. The private
  refusal applies to the same signed batch. History maps it to a generic public
  503. An explicit public re-POST creates a new upsert and can supersede an
  intervening write. SessionClient 17 reports a lost POST through
  `onWriteError` without resending it. Verify enrolled producer behavior
  before activation.
- The pipeline owns hosted cleanup through SQL write obligations and the
  existing eraser and re-arm sweeper. Keep obligations through ambiguous
  outcomes so the eraser can verify version purge and no pointer resurgence.
  The re-arm sweeper covers the raw writer namespace and live pointer.
  Register managed candidates and their exact object keys before any PUT.
  Current publication GC uses `ingest_publication_gc_claim_origin` and
  `ingest_publication_gc_finish_origin` with the immutable physical S3
  origin derived from the Worker's configured Locker. The legacy GC
  entrypoints refuse, and an existing unbound generation cannot acquire a
  birth origin retroactively. The origin-aware collector leases objects only
  in retired generations. A denied candidate needs an independently
  retireable generation so the previous published manifest stays readable.
  Test retries against imported and newly written fences. Capability requires
  both operator erasure and the logical turn fence to cover the direct writer.

## Upload consent

Keep History's consent-on and Supabase-authority holds until the protected
route can prove both enforced consent and ordering against active privacy
authority controls. The receiver enforces the ingest consent policy through
`sqlUploadConsentStore` and `checkUploadConsent`. Check the verified
principal, reserved origin, and sessions before writing evidence and recheck
after claim and on replay. Order commit and publication against changes to
authoritative consent. The inline path's last check follows the raw manifest
PUT, so reusing that check leaves a publication race. Any provisional writes
need an existing cleanup obligation and must stay unreadable. SQL is the
consent authority here. Batch acceptance uses the S3 ledger.

## Proof before review

Pin the signed write vectors to the History head above using the
[existing shared batch fixture](../../src/session-ingest/__tests__/fixtures/relayhistory-turn-batch.json).
The write contract is unchanged from `3442a561b`.
Check exact signed bytes, receipt order, and the two attestation headers.
Cover missing and wrong-org fence markers, the stop, replay, malformed input,
cross-tenant identity and keys, and an erased session. Interrupt a write
between S3 commit and index publication. Retry it and prove recovery before
the final receipt, with no duplicate write. Show missing consent
refuses before evidence writes and in-flight revocation returns no final
receipt, exposes no revision, and cleans up provisional writes.

Read a just-acknowledged turn-only session through SessionClient GET without
a source or workspace query, then repeat after an update. Exercise the real
read Worker verifier with a fixture issuer and JWKS. Assert the exact
workspace and session in the response, and reject the directory token,
wrong audience, foreign workspace, and missing read scope. History owns
backend selection for the verified org, as implemented for #356 at
`10253c20c` and extended to direct mode at `3442a561b`. In a mixed-cohort test, the
direct-writing org reads its new turn from canonical while the Neon-writing
org reads its own turns from Neon.

Run the joined local contract against an installed History checkout at
`0b41bceab60f8fa5e3e11ac2aaa18db22f1ee7ed`.

```sh
bun scripts/check-direct-turns-history-contract.ts /path/to/relayhistory-cloud
```

The fixture uses History's full app with a synthetic caller assertion and
an in-process adapter for `TURNS_DIRECT_INGEST`. It exercises private HMAC,
SQL consent, canonical publication and the authenticated reader with an
immediate SessionClient GET. It checks the two History holds and compares
same-batch replay with a new public upsert. It measures each successful
public POST against the SDK's 15-second default and the app's forwarding
interval against the 25-second forwarding budget. Serving runtimes need
their own binding, authority and timing proof.
