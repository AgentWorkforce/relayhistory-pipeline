# Hosted direct S3 turns receiver

HOLD for design acknowledgment and implementation review.

## Wire and binding

History at `700ed9bf5c3c83da2c4a1bdd65c1543c3de3c186` calls
`GET /v1/turns/capabilities` and `POST /v1/turns/batches` through
`TURNS_DIRECT_INGEST`. Use a named private entrypoint on the hosted ingest
Worker, enabled only by the exact string `true`. A separate entrypoint lets
both bindings keep their existing paths and the ordinary ingest binding keep
serving buffered cohorts. The direct routes reuse the bounded signed-request
verification, `rth:sync`, `parseTurnBatch`, and the Worker subrequest
budget. Check that the budget covers S3 revision-shard I/O, writes, and
publication for batches of up to 500 records or roughly 1.4 MB within the
sender's 25-second total deadline for the capability and all batches.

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

## Authority, visibility, and erasure

- Require the verified org's own S3 fence-authority marker and check the
  global stop for capability, write, and replay. Reuse the ledger's validation
  and `ledger_fence_authority_missing` response. The existing claim permits
  a deployment-wide fallback and caches positive checks. The direct capability
  requires the org marker and current stop state. The declared Worker writer
  lacks both reads. A permitted marker source is an activation dependency.
- Use Supabase to coordinate logical fences, consent, publication, and cleanup.
  Before any evidence PUT, check every turn's logical session against the
  `062020` register/import authority and the operator erase fence. Record a
  durable write obligation for the logical and physical scopes. Reuse the
  operator guard's obligation lifecycle and extend coverage to the logical
  turn fence and resets. Mirror a logical deletion to each matching S3
  turn writer. The current mirror covers the initiating user and origin.
- Use the S3 canonical ledger for claim and commit and the existing S3 writer
  for payloads. Fence the raw manifest's event-driven index path as well as
  the direct publisher. Once the ledger commits, publish
  `sessions.session_index` synchronously through the existing pointer
  ordering path. The publication decision must see current privacy fences
  and consent. Verify the canonical reader can see the committed revision
  before sending a final receipt.
- Persist enough state to recover when S3 commits but index publication fails.
  A replay resumes publication while it is safe, then returns the same
  receipt after visibility and current checks. A commit that re-arms cleanup
  after a fence move cannot attest visibility. Confirm the response with
  History when a newer revision has already superseded the one being retried.
  Canonical GET returns the current turn for that key.
- The pipeline owns hosted cleanup through SQL write obligations and the
  existing eraser and re-arm sweeper. Keep obligations through ambiguous
  outcomes so the eraser can verify version purge and no pointer resurgence.
  Test retries against imported and newly written fences. Capability requires
  both operator erasure and the logical turn fence to cover the direct writer.

## Upload consent

Keep History's direct-mode hold under `UPLOAD_CONSENT_REQUIRES_INGEST=on`
until the receiver enforces the ingest policy through
`sqlUploadConsentStore` and `checkUploadConsent`. Check the verified
principal, reserved origin, and sessions before writing evidence and recheck
after claim and on replay. Order commit and publication against changes to
authoritative consent. The inline path's last check follows the raw manifest
PUT, so reusing that check leaves a publication race. Any provisional writes
need an existing cleanup obligation and must stay unreadable. SQL is the
consent authority here. Batch acceptance uses the S3 ledger.

## Proof before review

Pin the signed write vectors to History `3442a561b` using the
[existing shared batch fixture](../../src/session-ingest/__tests__/fixtures/relayhistory-turn-batch.json).
The write contract is unchanged at the newer sender head above.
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
