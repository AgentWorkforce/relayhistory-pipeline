# Final catch-up evidence: what must be proven before `_marker_attempt` and `bridge_complete`

Status: DRAFT 1, design only. No code, slot, migration, grant or production step. Opened 2026-11-29T14:03Z for
Skip's joint W2/062320 referral (layered refs 0a54403563b0, be0fedecc726, 81ba423934b2).

Inputs (not on `main`; cited by branch and commit):

- the 062320 hold design, `docs/design/org-admission-hold.md` @ 9042e170 (review/org-admission-hold-design),
  sections 5 and 6;
- the W2 contract, `docs/design/org-bridge-gate.md` @ dd761bda (review/w2-integrated);
- slot `20261105062320_ingest_org_admission_fences.sql` on `main` (60980e0e).

## 1. Ownership

| Part | Accountable | Reviewer |
|---|---|---|
| This contract as a whole; the SQL phase and receipt binding (sections 2, 3, 6) | sessions-authority-evidence (the 062320 owner) | layered-sessions-pipeline; d5-gate-owner on the lock and phase claims |
| Accepted stages and drain settlement (section 4) | sessions-authority-evidence (contract text) | sessions-buffered-drain-materialization (W2 integrated owner) |
| Reader-visible effects and the outstanding PUT (section 5) | sessions-authority-evidence (contract text) | sessions-buffered-drain-materialization for W2 visibility, sessions-partial-canonical for the serving paths |
| The receipt PRODUCER (the catch-up runner, its CLI step and its gate) | **UNOWNED** (section 7) | — |

Each reviewer accepts or refuses its row explicitly on the referral. Until it does, its row is "proposed".

## 2. Where the SQL hold stops (fact, from the slot)

- `_seal`, `_marker_attempt` and `_release` check the hold phase and epoch, and record a caller-supplied sha256
  (`ingest_org_admission_hold_events.evidence_sha256`). `_release(bridge_complete)` also checks the erasure count.
- None of them reads S3, the drain lease, drained markers, effect rows or the bridge record.
- `_seal` takes the org key EXCLUSIVE, so it waits only for SQL transactions holding it SHARED (admissions and the
  SQL publication entries). It does not wait for S3 bytes, either of a drain or of a SQL publication claimed while
  `held`. After the seal, SQL publication's publish is refused, so those bytes never commit in SQL.

So 062320 proves ORDER and BINDING of receipts, never their CONTENT. Everything below is what the bound receipt
must prove, and what the producer's gate must refuse on, before it hands the hash to SQL.

## 3. Binding: one receipt per (org, epoch)

The final catch-up receipt R is one canonical JSON document. Its sha256 is the `_marker_attempt` evidence. Fields
(hashes and counts only; no transcript content and no production identifiers in the repo):

- `v`, `kind: "final_catchup"`;
- `org`, `epoch` (the hold epoch E), `request_id` (the installer's), `enrollment_generation` (G);
- `sealed_at`, read from `_status` at the catch-up's start and again at its end, plus both status reads' state;
- `full_receipt_sha256` (the `_seal` evidence) and that receipt's `full_snapshot_xmin`;
- `catchup_started_at`, `catchup_ended_at`, the catch-up predicate's parameters (`margin`), and the revision,
  fence and ownership row counts it re-applied;
- the sections 4 and 5 digests below.

Refusals (the producer's gate; nothing is passed to `_marker_attempt`):

- `catchup_epoch_mismatch`: R's org or epoch is not the live hold's, or the request id is not the installed one.
- `catchup_not_sealed`: either status read is not `sealed` with E (the 062320 design, section 5: the catch-up must
  start after the seal committed and end with it still sealed).
- `catchup_full_unbound`: `full_receipt_sha256` is not the evidence of E's `sealed` event.
- `catchup_started_before_seal`: `catchup_started_at <= sealed_at`.

The verifier recomputes R's sha256 from its bytes and compares it with the `marker_attempted` event. A receipt
naming another org or epoch can therefore never be replayed into this hold.

## 4. Accepted stages: every one terminal before the marker

The set is closed, because buffered admission is refused from `_install` on and publication from `_seal` on.

- `accepted_set`: the accepted-stage export for the org (accepted-stage-export.ts completion object), taken AFTER
  the seal. Recorded as its object sha256 and its stage count.
- For each stage in the set, every (stage, session) effect (W2 section 3) has a TERMINAL per-session outcome on the
  drained marker: `published` (a visible effect row), `revoked` (an erasure after publish), `withheld` or `erased`
  (refused at publish), `not_kept` or `deleted`, or `switch_abandoned`.
- `effects_digest`: sha256 over the sorted (stage_sha256, session_key, outcome) triples, plus the counts by
  outcome.

Refusals:

- `catchup_export_missing`: no completion object, or one taken before the seal.
- `catchup_stage_unsettled`: any accepted stage without a drained marker, or any effect with an intent but no
  terminal outcome (the crash-after-intent state; the drain's rerun settles it first).
- `catchup_effects_unreconciled`: W2's `unreconciledSettledEffects` is not zero (the same refusal
  `completeOrgBridge` already applies, moved earlier to the marker).

## 5. Reader-visible effects and the outstanding PUT

**What evidence cannot establish.** No receipt can prove that a PUT issued before a lease expired will not land
later. No object-store-enforced expiry or bounded request lifetime exists (`docs/design/fanout-proof.md` option F
is unbuilt). The contract therefore does not claim byte exclusion. It claims VISIBILITY settlement:

- For an enrolled org, a canonical entry is served only within the enrollment baseline, through a visible effect
  row, or as a direct entry stamped with G (W2 section 2). Bytes that land late satisfy none of the three.
- The drain token is bumped under the org key before the catch-up reads effects. A drain publish with an older
  token (a lost lease, a delayed retry) is refused at the decision, and its bytes are re-armed for the sweeper.
- The catch-up takes the drain's exclusive run lease for its whole run, so no current-lease drain can publish
  while it reads.

Recorded in R: `drain_token_after_bump`, `visible_effects` (count and digest), `revoked_effects` (count),
`orphan_rearms` (count), and the reader revisions in force (section 6).

Refusals (each is fail-closed; the marker waits):

- `catchup_visibility_unenforced`: the W2 visibility gate is not wired and verified in EVERY running serving path
  for this org (W2 "W2 reader refusals and landing order", including the partial-canonical classification
  successor), or the option (c) route exclusion is not verified in the running route revisions. Without it, a late
  PUT can be served, and nothing here can close that. **This is the state today: every org refuses.**
- `catchup_drain_token_unbumped` or `catchup_drain_lease_unavailable`.
- `catchup_effect_scope_coarse`: erasure history without per-scope rows (W2 section 1, option ii, needs slot B) is
  accepted only under option (i), with the reconciler run and its receipt bound here.

## 6. Through `bridge_complete`

- The marker PUT is create-only. Its attempt is the point of no return (062320, section 6.1). R is fixed before it.
- `_release(bridge_complete)` takes the terminal receipt T. T binds R's sha256, the marker bytes' sha256 and
  `completeOrgBridge`'s outcome, and is refused unless R's section 5 conditions still hold when T is produced (a
  second read of the visibility gate's revisions and of `unreconciledSettledEffects`).
- Between the release R and the bridge record P, the W2 interval table applies. Today SQL reopens in that interval
  unless slot B's "ever released bridge_complete" rule lands, so `catchup_bridge_interval_open` refuses the release
  until B (or an operator-closed HTTP admission, recorded in T) is in force.

## 7. Unowned decisions (for the lander)

1. **The receipt producer.** The catch-up runner, its `marker` step in hold-lifecycle, and the gate's refusals. It
   fits sessions-wave-tooling's tool, but they have not been asked or assigned.
2. **Slot B** (the "ever released bridge_complete" refusal, plus per-scope history): no slot number is assigned.
3. **Who verifies running revisions** for `catchup_visibility_unenforced`: a release-gate step, owner unassigned.
4. **Whether a SQL publication claimed while `held` needs its own settlement** beyond W2 non-visibility: its bytes
   are never published in SQL after the seal. The proposed answer is no, because they are unserved under section 5.
