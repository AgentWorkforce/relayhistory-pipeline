# The final catch-up receipt (the evidence `_marker_attempt` binds): design for review, revision 2

Design only. No placement, no tool run, no marker attempt. It answers lander ref 2df9c74bd27a: how one receipt binds
the org and epoch, accounts for accepted stages and reader-visible effects before the release, and handles an
outstanding PUT across a lease expiry, through the marker and the bridge record. Where evidence cannot establish a
guarantee, the stated condition is a REFUSAL, and the receipt does not claim the guarantee.

Revision 2 folds in these reviews:
- the lander: e2bf67b01af3, 6d994aa1e3d3, b86e8725b2dc;
- the 062340/062320 owner: 2dc47658d4ef, F1 to F6;
- the fence owner: 4136fbb64f6d, majors 1 and 2 and minors 3 to 5;
- the reader owner: 529eadf05cff, R1;
- the tool owner: fb18fa9e03bd.

## Ownership (confirmed)

| part | owner | reviewer |
|---|---|---|
| The contract as a whole (accountable design owner) | sessions-buffered-drain-materialization | layered-sessions-pipeline |
| SQL phase and receipt (062320, 062340) | its author | sessions-authority-evidence (accepted the reviewer row) |
| The drain portion (lease and token fencing, stages, publish and settlement, late writes) | sessions-buffered-drain-materialization | sessions-s3-admission-fence |
| The reader portion | sessions-partial-canonical | sessions-buffered-drain-materialization |
| The marker tool's implementation (receipt, installer, attempt, release) | sessions-wave-tooling (confirmed) | sessions-buffered-drain-materialization, sessions-authority-evidence |

**Unowned decisions** (each is a refusal until someone owns and settles it):
- **U1.** Evidence that the object store evaluates conditional writes (`If-Match` / `If-None-Match`) atomically at
  commit (§4.3).
- **U2.** Whether entries that SQL publication wrote while the org was held are ever served to W2 readers (§3.4).
- **U3 (= checklist D).** Stale PUTs, physical quiescence (§4.1). The tool REFUSES before `_marker_attempt`, pending
  the LANDER's decision on one question: is physical quiescence required, or is a reader-visibility-only guarantee
  acceptable? (lander efc40b4f98de, tooling correction 252812386611810304.)
- **U4.** Slot B, so that release-before-publish (R then P) does not reopen SQL admission (§1.4). Tool owner's call
  (fb18fa9e03bd / d88801e9f562): REFUSE until slot B lands. An operator-closed HTTP admission is NOT accepted as
  evidence: nothing durable binds it to the epoch, and it cannot be re-verified under the org key. An operator-evidence
  path would be a separate reviewed decision, never a tool default. The 062320 owner rules the same (b52e58cca73a):
  between R and P, 062320's `_check` reopens EVERY class for the org: SQL publication (publication_claim, publish),
  seed_proven_records, commit_revisions, and any direct owner caller. HTTP configuration closes none of them. An
  interim alternative before slot B would need a recorded, verified stop of every reopened class. That is the
  lander's ruling to make.

## 1. Binding

### 1.1 The receipt

The receipt is canonical JSON (sorted keys, no whitespace). Its sha256 is `p_evidence` of `_marker_attempt`. Its
fields:

```
{ v: 1, kind: "org-final-catchup-v1",
  org, epoch, requestSha256, generation,       // the live hold; the enrollment G
  sealedEvidence,                              // the epoch's 'sealed' event evidence_sha256, READ from SQL
  binding: { fenceAt, fullRun, fullStartedMs, fullEvidenceSha256 },   // READ from the 062340 bindings row (F3)
  lease: { holder, token, registeredAtMs },    // the drain lease, registered in SQL (§4.2)
  inventory: { completionSha256, verifySnapshot, stages, stagesSha256, superseded, supersededSha256, unacknowledged, unacknowledgedSha256 },   // §2, §2.1, §2.2
  effects: { committed, settledRefused, pending: 0, effectsSha256 },          // §3
  drainSummary: { drained, settled, pre_reset, unmarked: 0, failed: 0 },
  coverage: { consumers: [...], readers: [...] } }                            // §5
```

### 1.2 The tool's checks before the attempt

Each failure REFUSES:
- The hold is `sealed`.
- `requestSha256` names the hold's `request_id`, using the 062560 formula.
- `sealedEvidence` is the stored sealed event.
- The binding row exists (epoch PK, `bound_org` = org), and its `full_evidence_sha256` equals `sealedEvidence` (F3).
  `fenceAt`, `fullRun` and `fullStartedMs` are taken from that row, never from the tool's own inputs.

### 1.3 Idempotency (F2)

`_seal` and `_marker_attempt` return early when the hold is already in the target state, WITHOUT comparing
`p_evidence`, and the event keeps the FIRST sha.
- After every attempt, retries included, the tool reads back the epoch's `marker_attempted` event `evidence_sha256`,
  and refuses unless it equals this receipt's sha.
- A retry reuses the ORIGINAL receipt bytes.
- completeOrgBridge and the terminal receipt bind the EVENT's sha, never an in-memory one.

### 1.4 Release and bridge (F6)

- `_release(bridge_complete)` takes its own evidence. The terminal receipt embeds the `marker_attempted` event's sha
  and the erasure count read under the org key. The tool refuses on any mismatch.
- The order is R (release) before P (marker publication).
- R then P reopens SQL until slot B lands (U4). Until then the combined execute REFUSES before the attempt, with a
  fixed code naming the missing slot. That was the tool owner's call. Operator-closed admission is not accepted as
  evidence.

### 1.5 What changes for the tool (sessions-wave-tooling fb18fa9e03bd)

- **The evidence changes.** Today the evidence is the sha of the final catch-up backfill receipt. It becomes the sha
  of this receipt. That changes:
  - the evidence itself;
  - the marker-publication identity (derived from the event);
  - the adoption check;
  - marker-dry's wave-id inputs.

  This is a deliberate, reviewed change in marker-publication.ts and backlog-ops, not a drop-in.
- **One invocation.** Separately dispatched drain-execute and marker-execute runs cannot hold one lease across their
  gap. The intended shape is ONE new combined execute:
  1. final drain;
  2. inventory;
  3. effects check;
  4. the marker transaction (§3.3);
  5. release;
  6. completeOrgBridge with the held lease (§4.4).

  It has its own mode, bindings, confirmation, receipt schema and review. It is not a lease handed across runs.

## 2. Accepted stages: the inventory comes from SQL, cross-checked with S3 (F1; lander e2bf67b01af3)

- **Acceptance closes at `_install`, not at the seal.** Buffered admission (claim, prepare_buffer_stage,
  commit_buffered, the origin wrappers) is refused RH042 from install. The seal closes only SQL publication.
- **The seal does not wait for object writes already issued.** So the inventory is NOT an S3 listing. It is SQL's own
  record of acknowledgement: the accepted-stage export (one create-only `.accepted.json` sidecar per stage SQL
  acknowledged, naming its exact bytes, plus the org's completion object), produced after `sealed_at`.
  - A stage's ACK follows its PUT. A consent refusal "after the PUT, before the ACK" leaves it unacknowledged. So every
    acknowledged stage's object was durable before its ACK.
- **Cross-checked with S3, every staged object for the org is one of two things:**
  - (a) **Acknowledged.** It is in the inventory. Its object is present, with the sidecar's sha. It is terminal:
    `drained`, `settled` or `pre_reset`, with `verifyDrainMaterialization` passing record by record.
  - (b) **Unacknowledged.** No sidecar. For example, a claim prepared before install and refused at commit. The drain
    never writes it (`stage_unacknowledged`). It is listed as a terminal EXCLUDED disposition in `unacknowledged` and
    `unacknowledgedSha256`, never as a reason to wait forever.
  - A staged object that lands after the inventory is unacknowledged by construction, because SQL refuses its ACK from
    install. So it is never drained and never served.
- **Refusals:**
  - any stage acknowledged in SQL after `installed_at` (impossible via SQL, so it means a bypass);
  - an inventory produced at or before `sealed_at`;
  - an acknowledged stage whose object is missing or has a different sha;
  - any acknowledged stage that is unmarked or failed in the final run;
  - any verifyDrainMaterialization failure.

### 2.1 The inventory digests (tool owner aff2b0f0c1de, adopted with two additions)

**Byte contract (cross-language reproducible; lander 038ef3fb5f93).** Every digest is the lowercase hex sha256 of the
UTF-8 bytes of the value's canonical JSON per **RFC 8785 (JCS)**:
- object keys are sorted by UTF-16 code units (all keys here are ASCII, so this is plain byte order);
- there is no insignificant whitespace and NO trailing newline;
- strings escape only `"`, `\` and the control characters below U+0020 (`\b \f \n \r \t`, otherwise `\u00xx` in
  lowercase hex). `/` and non-ASCII characters are NOT escaped;
- every value here is a string; numbers appear only as the counts, which are array lengths.

An empty set hashes the two bytes `[]`. Arrays are sorted ascending by `stageKey`, compared as raw UTF-8 bytes
(memcmp: a shorter key that is a prefix of a longer one sorts first). `stageKey` values are unique within an array. The
counts `stages` and `unacknowledged` equal the arrays' lengths. The receipt itself uses the same JCS encoding (§1.1).

- `completionSha256`: the sha256 of the org's accepted-stage completion object, exactly the bytes read. It is
  PRESENCE evidence only, and does NOT identify the sidecar set: the completion and revocation bytes can be REPLACED
  (accepted-stage-export.ts putCompletion, :893-895; corrected per lander 2d6c50d27c09), and sidecars are replaced by
  CAS on a re-run (:57-58). Currency is established by §2.2's lease-bound verifier instead (M3).
- `stagesSha256`: over the ARRAY of acknowledged stages, sorted ascending by `stageKey`. `stages` is that array's
  length. Each entry is
  `{ stageKey, sidecarSha256, objectSha256, disposition, markerSha256 }`, where:
  - `stageKey` is the stage's object key relative to the org's prefix;
  - `sidecarSha256` is the sha256 of the exact `.accepted.json` sidecar bytes (what SQL acknowledged);
  - `objectSha256` is the object sha the sidecar names, confirmed against S3 (what S3 holds);
  - `disposition` is one of `drained`, `settled`, `pre_reset` or `refused`, as defined in §2.2. There is NO
    `erased` disposition (§2.2);
  - `markerSha256` is the sha256 of the stage's terminal marker bytes. It binds the disposition to the marker that
    records it. It is the JSON string `""` for `refused`, which has no marker;
  - `evidenceSha256` is the sha256 of the evidence §2.2 requires for `refused` (the sidecar), else `""`.
- `unacknowledgedSha256`: the same encoding over the unacknowledged staged objects, sorted by `stageKey`. Each entry is
  `{ stageKey, objectSha256 }`. `unacknowledged` is its length.
- `supersededSha256`: the same encoding over the superseded stages, sorted by `stageKey`. Each entry is
  `{ stageKey, supersededSha256 }`, the sha256 of the exact `.superseded.json` bytes. `superseded` is its length. These
  stages are excluded from `stages`; the drain never writes them.
- The tool recomputes every digest from what it read under the lease, and refuses on any mismatch with the receipt.
  A swapped sidecar, object or marker changes the digest.

### 2.2 Dispositions and currency (tool owner 3971da87c3c4: M1, M2, M3)

**M1, the disposition comes from the MARKER, never from the final run's outcome.** For example, `already_drained` in a
later run is not a disposition. For `drained`, `settled` and `pre_reset`, REFUSE unless all of these hold:
- the stage's single create-only marker `<staged key>.drained.json` is kind `buffered-drained`;
- its `outcome` is one of `drained`, `settled` or `pre_reset`, and that is the disposition;
- its `staged_sha256` equals the entry's `objectSha256`.

**M2, acknowledged stages that end outside those three:**
- **`refused`.** The stage's sidecar says `live: false`: SQL refused the verdict, so it is never drained. The evidence
  is the sidecar itself: `evidenceSha256 = sidecarSha256`, and no marker is required. Its effects never exist, so §3
  counts none.
- **NO positive `erased` disposition for current history** (correction: 062340 reviewer 252824341150277632, lander
  aaf6f41ecd2b, verified at 60980e0e). 062340's history retains only org, source table, op, time and xid. It cannot
  attribute an erase to a user, a session or a whole stage, so no `{rowId, scopeKind, workspaceId, userId}` evidence
  is derivable, and no whole-user or whole-org attribution is claimed.

  An acknowledged stage whose object is gone, or whose marker is not a valid `buffered-drained` one (the run reported
  `redacted`, `vanished` or `marker_foreign`), REFUSES. The refusal code depends on the stage's acknowledgement
  snapshot position in the org's history:
  - `erase_history_gap`: 062340 coverage is NOT continuous from the acknowledgement to the verify snapshot;
  - `erase_unexplained`: coverage is continuous, and there are ZERO history rows of the org after the acknowledgement.
    That is an unexplained loss or a foreign writer;
  - `erase_scope_unattributable`: coverage is continuous and there ARE later rows, but none can be attributed to this
    stage.

  All three are PERMANENT FOR THE EPOCH: history is immutable and the acknowledgement persists.

  **O1 (requalification).** There is NO positive path from current history. Design owner:
  sessions-buffered-drain-materialization. Evidence reviewer: sessions-authority-evidence. Any future positive path
  needs NEW evidence with its own binding and owner, proposed and reviewed separately. The candidate is 062560's
  forward scope capture (`cutover_erasure_scopes`, the scoped-revocation design). It could attribute only erasures
  recorded AFTER 062560 is applied, never reconstruct earlier history, and it would also need SQL's per-stage session
  list (the missing evidence named before). Until such a proposal is reviewed, O1 REFUSES.

  **O1 proposal inputs, recorded and NOT adopted** (062340 owner 79bfcdbec259). The disposition on current evidence
  is: RETAIN THE REFUSAL (lander 6e1405c4ea94; 062340 owner ruling 5a4fc629ab64). The ordinal mapping, the archive's
  availability, and a durable scoped erase binding each need reviewed evidence before any positive rule. Routing: O1's
  design owner, the 062340 owner and the ingest owner propose, and the lander decides. The tool only implements the
  recorded disposition.
  - **The session list.** `ingest_stage_intents` (stage_token, claim_token, stage_sha256, group_ordinals,
    `receipt_state = 'acknowledged'`) joined to `ingest_claim_attempts.records` on the claim. Each record carries
    `ord`, `source` and `session_id`, and is written once at claim insert. `group_ordinals` is never updated.
    - TO CONFIRM (ingest owner): that `group_ordinals` index the records' `ord`.
    - `ingest_claim_sessions` is a weaker superset fallback. It is complete only when its policy has `write_enabled`
      set and `backfill_complete_at` not null, read in the verify snapshot.
  - **Survival.** Session-scope erases delete neither table. A user- or org-scope erase covering the stage's single
    (org, workspace, user, origin, batch) covers the whole stage on its own, so no list is needed.
  - **The one loss path is retirement.** `records` becomes NULL once every stage intent of the claim is redacted.
    The list is then recoverable from the S3 archive object, verified against `records_sha256`.
    - TO CONFIRM (ingest owner): whether erasure or redaction can delete that archive.
  - **The scope must come from the SOURCE rows** (for example the `upload_deletions` row for the session), not from
    062340 history, which has no scope. A covering source row that was later updated or deleted cannot be proven, and
    refuses.
  - **Refusals if adopted:**
    - `stage_list_missing`: no intent row, and no user- or org-scope erase covering the user;
    - `stage_list_unrecoverable`: records NULL and the archive absent, or a sha mismatch;
    - an unproven ordinal mapping, or an ordinal with no record;
    - an incomplete fallback policy;
    - any list input read outside the verify snapshot.
- **`superseded`.** Excluded from `stages` and listed in `superseded` (§2.1).
- Every other terminal or non-terminal state REFUSES.

**M3, currency, by a NEW lease-bound read-only verifier (PROPOSED; lander 2d6c50d27c09).**

The existing `--dry-run` cannot serve:
- it refuses a live drain lease, including the marker tool's own (accepted-stage-export.ts:602-605);
- it reports differences only as `would_write` counts (:795-798).

So a clean dry run proves nothing under the held lease. The proposed verifier, `verifyAcceptedStages`, is a library
mode of accepted-stage-export.ts. The changes are owned by sessions-buffered-drain-materialization as W2 owner and
built on assignment. The tool calls it in-process inside the combined execute. The verifier must:
- run under the tool's HELD exclusive drain lease. It is given that lease and its token, and checks that the lease is
  alive and that the token is the registered current one (`cutover_drain_leases`). It never takes, releases or
  re-acquires a lease;
- take `inventory.verifySnapshot` and ALL its SQL inputs from ONE post-seal snapshot (lander 346aea8c077b), in one of
  exactly two ways:
  - (i) ONE READ COMMITTED statement that returns the snapshot together with every row it needs;
  - (ii) every page AND the snapshot read inside ONE read-only fixed-snapshot transaction (`BEGIN ISOLATION LEVEL
    REPEATABLE READ READ ONLY`).

  REFUSE partial or mixed snapshots. Logging `pg_snapshot` next to several READ COMMITTED SELECTs binds nothing. It
  writes nothing;
- compare, for every stage SQL lists for the org, the derived verdict with the exact sidecar bytes. It also checks
  every sidecar on storage against SQL's list;
- emit PER-STAGE results, not only counts. BOTH sides are PROJECTED TO THE SAME SHAPE before hashing, because JCS
  includes the object keys (lander 63b0761def29). The shape is the sorted array of `{ stageKey, sidecarSha256 }`:
  - the derived side's `sidecarSha256` is the sha256 of the derived sidecar's exact bytes;
  - the inventory side's is the stored sidecar's.

  `derivedSha256` is the JCS digest (§2.1) of the derived projection. The tool refuses unless it is byte-equal to the
  digest of the inventory projection. A swap that preserves the counts is then excluded (tool owner c01c4b3fe056).
  Required tests for the implementation:
  - a NONEMPTY matching control (two or more stages, equal digests);
  - a COUNT-PRESERVING SWAP: two stages' sidecars exchanged, so the counts are equal but the digests differ, which must
    refuse;
  - a single-stage byte change, which must refuse;
  - the empty set, which hashes `[]` on both sides;
- read `<keyRoot>/.drain/accepted-stages/v1/<org>.complete.json` at INVENTORY CAPTURE and again at VERIFIER
  COMPLETION, under the same held lease. Both reads must find a VALID completion object for THIS org (not absent, not
  kind `buffered-accepted-revoked`, not malformed), with exact-byte sha256 identical across the two reads and equal to
  `inventory.completionSha256`. REFUSE on absent, revoked, malformed or changed bytes. The drain lease excludes an
  export execute, but the verifier proves it rather than assuming it (lander 722f49d39fe1; tool owner 83deda53e0c1,
  e16e846cf08a);

It fails CLOSED. REFUSE on:
- incomplete coverage: a stage SQL lists that has no sidecar, or a sidecar SQL does not list. In the existing
  counters, the org must be complete with `would_write = 0`, `would_supersede = 0`, `fence_late = 0`, `invalid = 0`,
  `failed = 0`, and its candidate count equal to the inventory's acknowledged count;
- any byte or verdict mismatch;
- any `would_write`-class difference;
- the lease not being alive or not current at the start or at the end.

Publication verdicts are frozen at the seal, so this pins the sidecars as current. `completionSha256` stays a hash of
that object only, as presence evidence.

**Generation attribution.** The observed sidecar set is bound to ONE SQL generation: the verify run's fixed snapshot.
- The receipt records `inventory.verifySnapshot`: the pg_snapshot text taken INSIDE that statement or transaction, and
  its instant, which must be after `sealed_at`.
- `stagesSha256` covers exactly the sidecars that run matched.
- No export generation is claimed beyond that snapshot.
- If the verify run cannot take one snapshot covering every stage, the tool REFUSES.

## 3. Reader-visible effects before the release

### 3.1 Effects

- Every effect of the acknowledged stages is either:
  - `visible` (committed), from `cutover_effect_verdict(org, requestSha256, keys)` with the writer's own chunk keys;
  - or its stage is `settled` and that session was re-armed (the re-arm object exists).
- `pending` is 0. No `absent` effect of a `drained` stage. `effectsSha256` is computed over the sorted
  (chunk key, state) pairs.

### 3.2 Routes

- **R1, blocking, sessions-partial-canonical:** the read Worker dispatches `/v1/canonical/*` (analyses included)
  BEFORE createReadApi (packages/session-read-worker/src/index.ts handle(), lines 567-568). So an enrolled org's
  canonical bytes are served there without the W2 gate. History uses that endpoint.
  - The receipt REFUSES until R1 is fixed and proven on the real `handle()` entry. The fix: attest the workspace, use
    the verified token's org, and refuse an enrolled org with 409, or 503 on lookup failure, before any object read.
- **The other reader gates**, each a refusal until it is met:
  - every verdict passes THIS request's requestSha256;
  - issued cursors bind (generation, requestSha256);
  - the exclusion is verified in the RUNNING revisions of all three read entries before any enrollment;
  - the Worker's access to the `.enrolled` marker is verified (infra).
  - Static branch evidence is insufficient for a production receipt.

### 3.3 The marker transaction (F5)

These run in ONE READ COMMITTED transaction, with `lock_timeout` set:
1. `ingest_org_admission_hold_lifecycle(org)`, which takes the org key EXCLUSIVE (re-entrant with `_marker_attempt`);
2. `cutover_effects_pending(org, epoch) = 0`, a new owner-only 062560 helper, revoked from runtime roles as 062320's
   lifecycle functions are;
3. `_marker_attempt`;
4. COMMIT.

The marker PUT follows the commit. The window briefly blocks erasure writers, because 062340's recorders take the key
SHARED. That is acceptable, and stated.

### 3.4 Entries SQL publication wrote while held (F4; U2)

SQL publication is a writer for the org until the seal (a 5-minute build lease, no deadline, no drain lease). It
writes NO 062560 effect rows. Under W2, C1/C3 require a `visible` verdict for every chunk key of a scope, so those
entries are **UNSERVED** to an enrolled org's readers. That is safe, but the backlog published that way is invisible
until something publishes effects for it.
- Their late PUTs are therefore not a W2 safety issue: §4.3's conditional-write rule protects the winner's manifests
  from any writer.
- Serving them needs a decision (U2): a "baseline" effect kind written by the export or adoption path, or excluding
  SQL publication for enrolled orgs from install onward. The decision is sessions-partial-canonical's and the
  lander's.

## 4. Outstanding PUTs: reader-visible completion vs physical quiescence (lander e2bf67b01af3, 6d994aa1e3d3)

### 4.1 Physical quiescence is NOT claimed (U3)

- The drain writes with standing credentials. A client deadline or abort stops the client waiting, not the store: an
  admitted request can still commit after the client gives up (fanout-proof bc830bae F1 to F4).
- No store-enforced completion bound `D_max` that covers admitted requests, their retries and any multipart completion
  is established for this path, and no store-side write fence exists. So the receipt does not claim that no old PUT
  can land.
- The TTL/3 dead point is a liveness heuristic on the holder's own clock, never a safety argument (fence owner,
  minor 4).
- A per-PUT AbortSignal (and the marker's own PUT and read-back, wave-tooling d5 L2) is hygiene only.
- **Under the CURRENT criteria, checklist D passes only with both of:**
  - EITHER a store-enforced completion bound that covers admitted requests, their retries and any multipart
    completion, OR an independently demonstrated store-side fence or drain;
  - AND the parked-PUT proofs P1 to P4 (§4.3) through C3.
- **Neither exists, so D REFUSES before `_marker_attempt`.** Token fencing (§4.2) and late-PUT harmlessness (§4.3)
  establish READER-VISIBLE completion only. Accepting that as sufficient for D would need an explicit lander
  disposition and revised criteria. Until then it is not a pass.

### 4.2 Reader-visible completion is fenced in SQL (fence owner major 1; implemented in the 062560 design)

- **Token registration.** `cutover_drain_leases` holds the org's current drain lease token: the acquireDrainLock
  token, which is monotonic, previous + 1. It is registered by CAS: `cutover_drain_lease_register(org, token)`
  answers `current` or `refused_stale`.
  - **Trust boundary** (fence owner 91e40fa0a2dd): registration trusts any ingest-role caller presenting a higher
    token. A buggy caller could register a token it does not hold and fence out the real holder. That fails CLOSED:
    the real holder's publishes are refused, so it costs availability, never visibility. Detection is the real
    holder's `refused_lease_stale` while it still holds the S3 lease, which the drain reports as a distinct outcome.
- **Publish and commit require it.** `cutover_effect_publish` and `cutover_effect_commit` (kind drain) REQUIRE the
  current token, and refuse `refused_lease_stale` under the org key.
- **What a superseded holder can and cannot do.** It can land bytes. It can never publish or commit an effect, so
  nothing it writes becomes reader-visible.
- **After the bridge** there are two independent refusals: `refused_released`, and `refused_lease_stale` (minor 5).
- **The stale holder's obligation**, a code change in buffered-drain.ts, mine:
  - On `refused_lease_stale`, or a lost lease, it STOPS.
  - It writes no marker, re-arms nothing and deletes nothing.
  - Even a spurious re-arm could not delete a winner's bytes: the re-arm sweeper erases only when the user's fence
    deletes that session, and records a non-erased session as `superseded` (rearm-sweeper.ts step 3).
- **Proven in PGlite.** cutover-effects-design "DRAIN LEASE FENCING":
  - an old holder's pending effect is refused at commit and at new publishes;
  - the winner's identical rebinding commits under the new token;
  - registration never goes back;
  - NULL is refused.

### 4.3 A late old PUT cannot harm the winning effect (lander 6d994aa1e3d3)

This is the case of an old holder's PUT outstanding at takeover and landing AFTER the winner commits a visible effect.

- **Chunks.** Keys are content-addressed (location, seq, start offset, sha) and written create-only (`ifNoneMatch`,
  packages/pipeline raw-chunks.ts:1023, engine-raw-chunks.ts:121).
  - A late PUT cannot replace an existing object.
  - A late PUT to a new key leaves an orphan that no manifest references.
  - Readers verify every chunk's sha against its manifest entry, which binds the content.
- **Manifests.** CAS: `ifMatch` on the version the writer read, or `ifNoneMatch` (writer.ts:402-405).
  - **Late PUT lands AFTER the winner's manifest:** its condition names an older version, so it fails.
  - **Late PUT lands BEFORE the winner's manifest:** the winner's CAS fails and it re-reads. Its batch-digest dedupe
    then returns the chunk key the old holder wrote. The winner publishes exactly that key, and its materialization
    read-back verifies the bytes. The effect binds what is served.
  - **Precondition (U1):** the store evaluates the condition atomically at commit (linearizable conditional writes).
    The conformance suite (packages/object-store/src/conformance.ts) covers only SEQUENTIAL conditional semantics,
    not atomicity against a concurrent or late commit. That atomicity is evidenced for NO backend yet: for S3 it must
    come from the store's documented conditional-write semantics plus a concurrency test. **No evidence means
    REFUSE.**
- **Stage markers.** Create-only (buffered-drain.ts:1806).
  - **The winner's marker lands first:** a late old marker fails.
  - **The old marker lands first:** this happens only if the old holder had already published and committed under its
    then-valid token, before its lease went. The winner then finds the stage terminal.
  - **REQUIRED code change:** a predecessor's marker for the same stage sha must be treated as terminal-adopted, not
    `marker_foreign`, so the winner does not take the re-arm path. That re-arm path is non-destructive anyway, as
    stated in §4.2.
- **Orphan cleanup.** No GC of chunk objects exists today. Any future orphan GC may delete only objects that no
  manifest version references AND that no effect row names, under the drain lease. Stated as a requirement.

**Proof required (not yet built; it needs the code changes above).** Use a parked-PUT proxy store on the fs store,
through C3:
- **P1.** The old holder's chunk, manifest and marker PUTs are all outstanding at takeover and land AFTER the winner
  commits a visible effect. Each is refused, or is an unreferenced orphan, and C3 serves the winner's exact content.
- **P2.** The old manifest lands BEFORE the winner's write. The winner dedupes, publishes the old chunk key, and C3
  serves verified content.
- **P3.** The old marker lands first. The winner adopts it, with no re-arm and no delete.
- **P4.** A stale holder that receives `refused_lease_stale` stops, with no marker, re-arm or delete.

Parking only between the PUT and the publish exercises just the SQL check, which is why these four are all required.

### 4.4 The lease handoff, with no re-acquire (fence owner minor 3)

- completeOrgBridge gains an option to ACCEPT the held lease. It never releases and re-takes it.
- At the bridge-record PUT it verifies that the lease is alive AND that its token is the registered current one in
  `cutover_drain_leases`. Otherwise it refuses, and never silently re-acquires.
- The bridge record binds the token and the marker event's sha.

## 5. Deployment coverage (fence owner major 2; reader gates)

- **S3 consumers.** The direct path is fenced by ledger-s3's enrolledGate only where `orgBridge: "required"` is set.
  - The hosted upload Lambda always sets it.
  - Self-host and ingest-edge set it only with `INGEST_ORG_BRIDGE=required`. The default is off.
  - The receipt carries deployment evidence that EVERY running S3 consumer revision serving the org runs with
    orgBridge required, verified BEFORE enrollment. **Otherwise REFUSE.**
- **Read entries.** The same applies to the three read entries' exclusion and gating (§3.2).

## 5b. The complete checklist (tooling's labels, 252812105388371968 as corrected; rows checked by the tool owner, 0f167dfdb45d)

The combined execute refuses before `_marker_attempt` unless EVERY row passes. Today none of B, C, D, E or F passes.

| label | what must hold | where | status at this revision |
|---|---|---|---|
| **A** accepted-stage completeness | The inventory is SQL's accepted-stage acknowledgements, read after `sealed_at` and cross-checked with S3, both taken UNDER THE TOOL'S EXCLUSIVE DRAIN LEASE. Unacknowledged stages are a terminal excluded disposition. Acceptance closes at install. `drainSummary` has failed 0 and unmarked 0. The receipt pins `inventory.stagesSha256` and `drainSummary`. REFUSE if any acknowledged stage is absent from S3, non-terminal, or fails verifyDrainMaterialization. | §2 | design CLOSED (062340 owner b52e58cca73a); tool not built |
| **B** manifest CAS | Atomic conditional-write evidence (`If-Match` / `If-None-Match` evaluated at commit, against a concurrent or late commit) for the production store. Create-only chunks and markers. | §4.3, U1 | REFUSE: no evidence for any backend (conformance is sequential only); unowned |
| **C** SQL publication | The criterion is EITHER a baseline effect kind that 062560 `cutover_effects_pending` counts, OR install refusing any org with SQL publication during the hold. NEGATIVE TEST: an SQL publication during the hold must make the effects check (or install) refuse. Today such entries are unserved, which is safe but invisible. | §3.4, U2 | REFUSE until decided AND tested; lander and sessions-partial-canonical |
| **D** stale PUTs | A store-enforced bound covering admitted requests, retries and multipart, OR a demonstrated store-side fence or drain; plus parked-PUT proofs P1 to P4 through C3. A client abort or the TTL does not suffice. A visibility-only alternative needs an explicit lander disposition and revised criteria. | §4.1 to §4.3, U3 | REFUSE; lander decision pending (the question below) |
| **E** reader visibility | Every reader effect is committed, or settled and re-armed: pending 0, i.e. 062560 `cutover_effects_pending(org, epoch) = 0`, re-checked UNDER THE ORG KEY in the marker transaction (§3.3: lifecycle EXCLUSIVE, then effects = 0, then `_marker_attempt`, then COMMIT). R1 fixed and proven through the Worker's real `handle()`. Every verdict passes the request's requestSha256. Cursors bind (generation, requestSha256). The exclusion is verified on the RUNNING revisions of all three read entries. The Worker's access to the `.enrolled` marker is verified. Every serving S3 consumer revision runs orgBridge required (§5). Static evidence is not accepted. | §3.1 to §3.3, §5 | REFUSE: R1 open (sessions-partial-canonical); running-revision evidence absent |
| **F** slot B | The R-to-P window is closed in SQL by slot B. An operator-closed HTTP admission is not accepted. The tool refuses with a fixed code naming the missing slot. | §1.4, U4 | REFUSE until slot B lands (062320 owner and tool owner ruling) |

**The exact open question for the lander (D):** is physical quiescence of stale drain PUTs REQUIRED for the receipt
(the current criteria), or is the reader-visibility-only guarantee acceptable? That guarantee is token fencing (§4.2)
plus create-only chunks and markers, CAS manifests (still subject to B), and P1 to P4. If it is acceptable, the
lander's disposition must state the revised criterion for D.

## 5c. Pre-flight before hold install (wave planning; tool owner 8ec90bacb679)

Under current history the three `erase_*` refusals are permanent for the epoch (§2.2). So an org where a user or
session erase removed an acknowledged stage after its acknowledgement CANNOT complete wave 1. Without a pre-check, it
would fail at the marker step, after the hold, seal and FULL have already happened.

- **The check.** Before `_install`, the tool runs a READ-ONLY PRE-FLIGHT for each org: the verifier (§2.2) in a
  pre-flight mode, over the org's acknowledged stages, writing nothing.
- **What refuses install** (`preflight_erase_refusal`): any acknowledged stage whose object is missing, or whose marker
  exists but is not a valid `buffered-drained` one. That is the condition behind `erase_*`. Undrained stages (no marker
  yet) are fine: the final drain handles them.
- **Coverage must already be in force** (062340 owner 6c2d2d5e099d). If 062340's coverage has not started, or has
  ended or been truncated since it last started, then `ingest_org_erasure_history_bind` after the seal fails
  permanently for that epoch, and the org can only take a verified_rollback after the outage. So the pre-flight also
  refuses (`preflight_erase_history_uncovered`) unless `ingest_org_erasure_history_coverage_start()` IS NOT NULL, read
  in the same snapshot.
- **It is ADVISORY** (lander 6e1405c4ea94: it belongs in wave 1 planning before `_install`). A failed pre-flight
  excludes the org before the hold is taken. A pass satisfies neither enrollment nor the marker checks. It runs before
  the hold, so new erasures, or a later down or TRUNCATE, can still arrive. It saves an outage only. The binding
  checks at the bind and the marker repeat everything under the lease and the fixed snapshot.
- **Where it sits.** Owner: sessions-wave-tooling, ACCEPTED (288f8aae9d23). hold-install-execute calls the pre-flight
  read-only BEFORE `_install` and before taking the org key, and hold-dry reports the same verdict. The pre-flight
  mode is mine, built with the verifier on assignment.

## 6. Checkpoints

- **This revision:** review/w2-integrated, at the commit that carries it.
  - It carries the 062560 token fencing (design SQL plus a PGlite test).
  - The drain code changes in §4.2 and §4.3 are listed but NOT built. They wait on assignment.
- **Next UTC checkpoint:** 2026-11-29T18:00Z.
- **Open at the checkpoint:**
  - U1 to U4 (owners);
  - R1 (sessions-partial-canonical);
  - the combined-execute assignment (sessions-wave-tooling);
  - the drain changes and proofs P1 to P4 (mine, on assignment).
