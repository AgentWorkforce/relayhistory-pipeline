# 062560 follow-ups (recorded, NOT started)

Each item waits on the lander's assignment and on 062560's placement. Wave 1 stays held.

## F1. Bind direct entry points by the bridge record's epoch hash, never a raw epoch from S3

Agreed with sessions-s3-admission-fence (0846ff833baf, fbf4fb02ae56). The S3 side, both the readiness check and the
direct writer (the consumer), knows only the bridge record's `holdEpochSha256`, which is `orgBridgeEpochHash`:
`sha256("96bulls:org-bridge-epoch-v1:" || epoch)`. It never knows the raw hold epoch. Today:
- `cutover_direct_hold(org, hold_epoch uuid, request_sha256)` takes a raw epoch;
- `cutover_direct_prepare(..., p_hold_epoch uuid, p_request_sha256, ...)` takes a raw epoch;
- `cutover_direct_activate(..., p_hold_epoch uuid, p_request_sha256, ...)` takes a raw epoch.

**Change.** All three S3-facing entry points take `(org, holdEpochSha256, requestSha256)` and never a raw epoch:
1. **The readiness check** (directUploadReady, for enrolled orgs only). It binds to enrolledGate's OWN read (G, its
   requestSha256, the bridge record's holdEpochSha256), never a fresh "latest hold" lookup, so readiness answers for
   the same generation the claim gate admitted. It returns 'ok' or the refusal, within the consumer's 3 s budget.
   Absent 062560, unreachable, or non-ok means ready=false.
2. **Prepare.**
3. **Activate.**

**The shared resolution rule.** Resolve the org's hold whose
`sha256('96bulls:org-bridge-epoch-v1:' || epoch::text)` equals `holdEpochSha256` AND whose enrollment request hash
equals `requestSha256`.
- Absent or ambiguous: refuse (`refused_hold_changed`).
- Otherwise apply exactly `cutover_direct_hold`'s predicate: the latest hold, bridge_complete, sealed and bound,
  coverage. The rows still record the resolved raw epoch internally.

**Tests to add:** a hash match; a hash of another epoch; the right hash with another request; two holds that could
collide (impossible by construction, but the uniqueness is asserted); and a raw epoch, never accepted at these entry
points.

## F2. Readiness reflects the 062560 SQL authority for enrolled, bridged orgs

Raised by sessions-s3-admission-fence in the review of `review/direct-upload-readiness-org-bridge` (7265f7f3). It is
covered by F1 item 1. Orgs that are not enrolled are unaffected.
