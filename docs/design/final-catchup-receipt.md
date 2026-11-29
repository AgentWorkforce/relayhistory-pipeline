# The final catch-up receipt (the evidence `_marker_attempt` binds): design for review

Design only. No placement, no tool run, no marker attempt. It answers lander ref 2df9c74bd27a: how one receipt
binds the org and epoch, accounts for accepted stages and reader-visible effects before the release, and handles an
outstanding drain PUT across a lease expiry, through the marker and the bridge record. Where evidence cannot
establish a guarantee, the stated condition is a REFUSAL.

## Ownership

| part | owner | reviewer |
|---|---|---|
| The contract as a whole (accountable design owner) | sessions-buffered-drain-materialization (W2 owner: buffered-drain.ts, org-bridge-gate.ts, 062560) | layered-sessions-pipeline |
| SQL phase and receipt (062320 `_seal`, `_marker_attempt`, `_release`; 062340 bindings) | 062320/062340 author | sessions-authority-evidence |
| The drain portion (lease, stages, publish and settlement, PUT deadline) | sessions-buffered-drain-materialization | sessions-s3-admission-fence (lease and enrolledGate semantics) |
| The reader portion (reader-visible effects, routes without the W2 gate) | sessions-partial-canonical | sessions-buffered-drain-materialization |
| The marker tool that builds and checks the receipt (installer, marker attempt, release) | sessions-wave-tooling | sessions-buffered-drain-materialization, sessions-authority-evidence |

**Unowned decision:** who owns a hard deadline on canonical PUTs in the object-store client (`packages/object-store`)
(§4). Until someone owns it, the receipt REFUSES.

## 1. Binding

The receipt is canonical JSON (sorted keys, no whitespace). Its sha256 is `p_evidence` of
`_marker_attempt(org, epoch, sha)`. Its fields:

```
{ v: 1, kind: "org-final-catchup-v1",
  org, epoch,                         // the live hold; _marker_attempt re-checks org and epoch itself
  requestSha256, generation,          // the enrollment G (OrgEnrollmentDoc), whose hash names the hold's request_id
  sealedEvidence,                     // the seal event's evidence_sha256 (the bound FULL), read back from SQL
  fenceAt, fullRun,                   // 062340 binding of this epoch (immutable)
  lease: { holder, token, acquiredAtMs, ttlMs, quiescedAtMs },   // §4
  listing: { prefix, listedAtMs, stages: <count>, stagesSha256 },  // §2
  effects: { committed, settledRefused, pending: 0, effectsSha256 }, // §3
  drainSummary: { drained, settled, pre_reset, unmarked: 0, failed: 0 } }
```

**The tool's checks before the attempt.** Each failure REFUSES, and nothing is attempted:
- `requestSha256` equals `sha256("96bulls:org-enrollment-request-v1:" || hold.request_id)`, with the same formula as
  062560's `cutover_latest_hold`.
- The hold is `sealed`.
- `sealedEvidence` equals the stored seal event.
- The binding row exists for the epoch.

**At the bridge record**, completeOrgBridge records the receipt sha and refuses unless the receipt names the same org,
epoch and G. That binds the marker, the release and the bridge record to one receipt.

## 2. Accepted stages: complete and terminal

- **Completeness rests on the seal.** Per 062320, SQL admits buffered publication while the hold is `held` and refuses
  it once `sealed`. The listing must start after `sealed_at`, under the tool's exclusive drain lease (§4). At that
  point no new accepted stage can appear for the org.
  - **Refusal:** `listedAtMs <= sealed_at`, or the org is still accepting (any stage newer than `sealed_at`).
- **Every listed stage is terminal.** Each must carry a valid marker of `drained`, `settled` or `pre_reset`
  (buffered-drain.ts). `stagesSha256` is computed over the sorted list of (stage key, marker state, marker sha).
  - **Refusal:** any unmarked stage, any `marker_invalid`, or any outcome in the failed set (`publish_failed`,
    `rearm_failed`, `marker_failed`, `hold_failed`, `lock_lost` and the others) in the final drain run.
- **Record-level proof, not aggregate.** For an org drained with `--rematerialize` semantics, verifyDrainMaterialization
  is run over the listing.
  - **Refusal:** any failure kind (missing, mismatch, undrained, no_verdict, and the others).

## 3. Reader-visible effects before the release (062560)

- **Committed or settled.** Every (stage, session) effect of the listed stages has an SQL answer, read with
  `cutover_effect_verdict(org, requestSha256, keys)`. Each is either `visible` (committed), or the stage is `settled`
  and that session was re-armed (its re-arm object exists).
- **Nothing pending.** `pending` must be 0: no effect is published but uncommitted.
  - **Refusal:** any `pending` effect, or any `absent` effect of a `drained` stage. Every key comes from the writer's
    own chunk keys in the marker and manifests. `effectsSha256` is computed over the sorted (chunk key, state) pairs.
  - A design-only helper is proposed for 062560: `cutover_effects_pending(org, epoch)`, an owner-only count. SQL
    cannot refuse `_marker_attempt` itself, because 062320's bytes are frozen. So this is the tool's precondition,
    re-checked under the org key at the attempt.
- **Routes without the W2 gate.** Bytes on storage are served only through W2-gated routes for an enrolled org:
  option (c) excludes search and derived reads, and C1/C3 gate canonical reads.
  - **Refusal (reader portion, sessions-partial-canonical):** any route that reads an enrolled org's canonical bytes
    without the W2 verdict, unless it is in the exclusion list.

## 4. An outstanding PUT across a lease expiry, through the marker and the bridge

**The facts, today:**
- The drain's lease is TTL-based. Its holder treats it as dead `TTL/3` before expiry and re-checks before every put
  (buffered-drain.ts:834).
- The store enforces no fencing token.
- Canonical PUTs carry no abort signal or deadline, so a PUT issued just before the dead point has no upper bound on
  when it lands.

**What the tool does:**
1. **Takes the exclusive drain lease.** It uses `acquireExclusiveLock`, with the export lock as peer, and HOLDS this
   ONE lease through the final drain, the listing, the effects check and the marker attempt. It then hands the same
   lease to completeOrgBridge for the release and the bridge record. completeOrgBridge gains an option to accept a
   held lease (org-bridge-gate.ts, mine), so no other drain can start in between.
2. **Quiesces.** After acquiring, it waits `Q` before listing. Then every PUT a previous holder issued has either landed
   or failed: issued at most at `previous expiry - TTL/3`, bounded by the deadline `D`.
   - This needs a hard PUT deadline `D < TTL/3` on the drain's canonical writes (an AbortSignal per PUT), with
     `Q >= D`. `quiescedAtMs` records the wait.
   - **Refusal: no enforced `D` means no receipt.** This is the unowned decision above.
3. **Afterwards, the final drain** processes whatever landed: a replay is a no-op, and the publish is idempotent.
   Bytes that landed but whose stage was never marked are drained or settled, so §2 holds.

**After the bridge**, a stale PUT can only come from a holder whose lease is gone. Once the deadline is enforced, no
such PUT exists past `Q`. Without the deadline, the residual is bytes an enrolled org's W2 readers never serve (no
committed effect, and a publish after the release is `refused_released`). Routes without the gate are excluded by §3.

**What this cannot establish:** that a PUT from an unknown, non-drain writer (not holding the drain lease) is absent.
That is outside this contract: the direct path is fenced by ledger-s3's enrolledGate and 062560's direct predicate.

## 5. Checkpoints

- **First review artifact:** this file, at the commit that carries it, on review/w2-integrated.
- **Reviews requested:** sessions-authority-evidence (§1, and §3's SQL helper), sessions-s3-admission-fence (§4),
  sessions-partial-canonical (§3 routes), sessions-wave-tooling (the tool as a whole).
- **Next UTC checkpoint:** 2026-11-29T18:00Z. Review findings are folded in, the owner of `D` is named or the item
  stays a refusal, and code is not started until the lander assigns the tool and the completeOrgBridge lease handoff.
