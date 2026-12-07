# Hosted direct S3 turns receiver

HOLD pending sender and lander agreement on the fence, consent, and publication integration.

## Wire and binding

History at `3be2edc84fd031ef87cbdcd6a57bd06b3bc9949b` calls
`GET /v1/turns/capabilities` and `POST /v1/turns/batches` through
`TURNS_DIRECT_INGEST`. Use a named private entrypoint on the hosted ingest
Worker, enabled only by the exact string `true`. A separate entrypoint lets
both bindings keep their existing paths and the ordinary ingest binding keep
serving buffered cohorts. The direct routes reuse the bounded signed-request
verification, `rth:sync`, `parseTurnBatch`, and the Worker subrequest
budget. Check that the request budget covers S3 revision-shard I/O for
sender-sized batches as well as writing and publishing the session.

The 204 capability and successful POST both carry
`x-relay-turn-fence: registered-v1` and
`x-relay-turn-storage: s3-canonical-v1`. POST returns a final receipt for
the batch and every revision only after the S3 commit, fence recheck, and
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
header and session ID. The sender owner confirmed this contract. The HS256
directory token used at the held head is valid for the directory's
`/v1/canonical/*` route family. The turns route uses the RelayAuth verifier.

## Authority, visibility, and erasure

- Require the verified org's own S3 fence-authority marker and check the
  global stop for capability, write, and replay. Reuse the ledger's validation
  and `ledger_fence_authority_missing` response. The existing claim permits
  a deployment-wide fallback and caches positive checks. The direct capability
  requires the org marker and current stop state.
- Use the S3 canonical ledger for claim and commit. The raw manifest can
  trigger asynchronous publication before commit finishes. The canonical turns
  reader discovers sources through `sessions.session_index`. Reuse the
  publisher and reader, and prove visibility of the committed revision before
  returning the final receipt. A commit that re-arms cleanup after a fence
  move cannot attest a readable revision. Prevent refused writes from becoming
  readable.
- Imported logical turn fences and cross-origin erasure fanout live in SQL.
  The S3 control mirror covers the initiating user and origin. Integrate the
  logical fence with S3 so it covers every registered writer through commit,
  publication, and cleanup. Reuse the eraser and re-arm sweeper for racing
  writes and prove cleanup on a direct-ingested session. Test erased-session
  retries against both imported and newly written fences.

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

Pin the sender's direct transport expectations and generated batch at the
commit above, using the [existing shared batch fixture](../../src/session-ingest/__tests__/fixtures/relayhistory-turn-batch.json).
Check exact signed bytes, receipt order, and the two attestation headers.
Cover missing and wrong-org fence markers, the stop, replay, malformed input,
cross-tenant identity and keys, and an erased session. Show missing consent
refuses before evidence writes and in-flight revocation returns no final
receipt, exposes no revision, and cleans up provisional writes.

Read a just-acknowledged turn-only session through SessionClient GET without
a source or workspace query, then repeat after an update. Exercise the real
read Worker verifier with a fixture issuer and JWKS. Assert the exact
workspace and session in the response, and reject the directory token,
wrong audience, foreign workspace, and missing read scope. History owns
backend selection for the verified org. In a mixed-cohort test, the
direct-writing org reads its new turn from canonical while the Neon-writing
org reads its own turns from Neon.
