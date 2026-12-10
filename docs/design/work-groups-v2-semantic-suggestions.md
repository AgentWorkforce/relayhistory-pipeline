# Work groups v2: semantic suggestions

Status: design-source accepted at parent `a3801654`; implementation and qualification plan
added for review. Source only. No model calls, database migration, feature activation,
deployment, or production data access is authorized by this document.

This is the option-3 companion to the `session-intel-work-groups/2` contract pinned in
phase 1 at `839cd327` and implemented, but not landed, in phase 2 at `16e0465d`. That work
owns model-generated titles and summaries. This document owns suggested membership:
finding sessions that appear to describe the same work even when the exact spawn-tree and
identical-task-title rules do not group them.

The phase-1 contract reconciled the field names and fixtures below. Phase 2 deliberately
refuses every non-empty semantic publish and contains no production semantic publisher.
Option 3 must add that authority in its own migration and review after the pure source slice
described here; it must not weaken the phase-2 refusal in place.

## Decision

Semantic suggestions are a third, non-authoritative group kind. They do not modify,
merge, rename, or replace the exact groups produced by v1.

- `explicit` groups continue to come only from evidenced spawn trees and identical
  declared task titles.
- `semantic` groups are suggestions inferred from scrubbed recorded short summaries.
- Semantic membership is never evidence of spawn, delegation, ownership, lifecycle,
  outcome, or a human decision.
- A client renders semantic groups in a distinct Suggested section and labels confidence
  and freshness. It must not present them as exact groups.
- Accepting a suggestion creates a new explicit identity through a separately authorized
  correction/declaration path. It does not mutate the semantic group into an explicit one.
- Dismissing a suggestion is viewer/workspace feedback, not negative evidence about the
  underlying sessions.

The first rollout considers only sessions not already covered by an exact v1 group in the
same snapshot. This makes the feature answer the stated gap and avoids duplicating a known
group. A later design may permit a semantic relation between exact groups, but that is not
part of this version.

## Shared v2 contract

Option 3 consumes the same authenticated workspace snapshot and emits the same v2 page as
option 2. It adds semantic groups; it does not add another endpoint or cursor.

The expected mapping is:

- group `kind`: `semantic`;
- stable group `id`: `wg_semantic_<opaque id>` in a namespace disjoint from explicit IDs;
- group and per-member confidence: finite numbers in `[0, 1]` with an identified scoring
  version, not a claim of probability or correctness;
- freshness: the input watermark, `generatedAt`, and `expiresAt` (or the equivalent v2
  freshness object);
- optional presentation: flat `title`, `titleSource: "model"`, `generatedSummary`, and
  `generation` fields owned by option 2; a semantic group has no legacy v1 `summary` and no
  deterministic title when those fields are absent;
- inference evidence: a v2 semantic evidence record naming the readable recorded-summary
  version for each member and the candidate fingerprint. It must not invent a v1 event ID;
- `inputsFingerprint`: a digest of the ordered, versioned, scrubbed inputs and algorithm
  configuration, never of raw transcript text;
- producer evidence: the authorized candidate generation, authorization revision, erase
  generation, summary-evidence versions, and snapshot watermark that were current for the
  whole evaluation;
- exact-group fields that cannot be inferred (`ownerSessions`, edges, decisions, outcome)
  stay empty or unknown as the v2 schema specifies.

The v2 reader must continue to read v1 snapshots. A v1 client must never be sent a v2
snapshot under a v1 contract literal. Version negotiation is explicit: no content sniffing,
silent downgrade, or reuse of a cursor across contracts. Contract version, candidate
generation, authorization revision, and viewer visibility scope are cursor bindings. A
cursor from a different version or generation is refused rather than restarted silently.

The canonical fixture is
`src/shared/work-groups/fixtures/v2-d-semantic-labelled.json` at `839cd327`. The reduced
example below shows its semantic-group shape; the checked-in fixture remains authoritative:

```json
{
  "id": "wg_semantic_01JEXAMPLE",
  "kind": "semantic",
  "title": "AWS account migration",
  "titleSource": "model",
  "generatedSummary": {
    "text": "Related sessions moving the service and data plane to the new AWS account."
  },
  "generation": {
    "model": "approved-model-version",
    "promptVersion": "wg-label/1",
    "schemaVersion": "wg-label-out/1",
    "generatedAt": "2026-12-09T07:00:00.000Z",
    "expiresAt": "2026-12-10T07:00:00.000Z",
    "inputsFingerprint": "sha256:...",
    "inputMemberCount": 2,
    "state": "fresh"
  },
  "confidence": { "score": 0.86, "version": "semantic-suggestions/1" },
  "freshness": {
    "through": "2026-12-09T06:55:00.000Z",
    "generatedAt": "2026-12-09T07:00:00.000Z",
    "expiresAt": "2026-12-10T07:00:00.000Z"
  },
  "members": [
    {
      "session": { "source": "synthetic", "sessionId": "session-a" },
      "confidence": { "score": 0.91, "version": "semantic-suggestions/1" }
    },
    {
      "session": { "source": "synthetic", "sessionId": "session-b" },
      "confidence": { "score": 0.83, "version": "semantic-suggestions/1" }
    }
  ]
}
```

The checked-in Desktop/Web fixture must use synthetic identifiers and summaries. It must
include an exact group, a semantic suggestion, an ungrouped session, reduced visibility,
and an expired suggestion so consumers can prove the distinctions without a model call.

## Input boundary

The only semantic text input is the scrubbed recorded short summary already available to
the authorized work-groups snapshot. No raw transcript, tool result, prompt, attachment,
secret, hostname, Agent Relay address, registration reference, or production identifier is
sent to an embedding or generation model.

Structured fields may be used only as local candidate filters, not model text:

- tenant and workspace (partition only);
- source and session ID (opaque identity and stable ordering only);
- recorded-summary version and timestamp;
- authorized repository/project label when already present in the scoped reader;
- coarse creation/update time bucket.

Every candidate requires a readable, versioned summary and complete authorization at the
snapshot watermark. Missing, partial, stale, malformed, or visibility-revoked summaries are
excluded. A hidden session has the same effect as an absent session on membership, counts,
confidence, ordering, and pagination.

Candidate discovery uses one owner-side authorized-evidence operation, not an unscoped table
scan followed by filtering. It returns a complete bounded page for exactly one organization,
workspace, opaque authorized-audience key, `candidateGeneration`, `authorizationRevision`,
`eraseGeneration`, and `through` watermark. Each row carries an opaque session key and the
readable summary-evidence version. The operation proves completeness within the cap and reads
no row outside the authorized scope. If the scope contains more eligible rows than the cap,
if its page is incomplete, or if its generation changes before completion, evaluation refuses;
it must not cluster a sample or continue from a cursor under a new generation.

The producer records that scope envelope before any external call. It re-reads the envelope
and every referenced summary-evidence version in the publish transaction. A mismatch makes
all derived vectors, membership, confidence, labels, lineage decisions, and cursors stale.
Readback returns only published evidence whose envelope still matches the reader's current
authorization and erase generations.

Input limits for the first implementation:

- at most 200 eligible sessions per workspace evaluation;
- at most 512 Unicode code points per scrubbed summary after control-character refusal;
- at most 14 days between the oldest and newest member in one candidate cluster unless an
  approved matching repository/project supplies additional corroboration;
- candidate group size 2 through 12;
- at most 20 candidate clusters and at most 5 publishable semantic groups per workspace
  evaluation.

Exceeding a limit publishes no new semantic snapshot for that workspace. It must not sample
silently or publish a partial cluster.

## Candidate method

The cheapest path runs before any title/summary generation call.

1. Read one complete authorized-evidence scope at one candidate generation and snapshot
   watermark. Remove sessions already in an exact group and rows without a valid
   recorded-summary version. Visibility filtering happens here, before blocking, embedding,
   graph construction, lineage, or labeling; a hidden session never becomes a graph bridge.
2. Normalize only for the embedding input: Unicode NFC, trim, preserve wording, and cap at
   512 code points. Do not remove safety scrub markers or attempt to reconstruct scrubbed
   text.
3. Compute one embedding for each changed summary using an explicitly approved, pinned
   embedding model. Cache by workspace, model version, scrub-policy version, and summary
   version/fingerprint. Batches never cross an authorized scope. After the batch closes and
   its budget reservation succeeds, recheck the control and scope/fence generations as the
   final local step before submission.
4. Form local blocks by approved repository/project and coarse time. A session may appear in
   more than one local block, but the final candidate membership is deduplicated.
5. Quantize normalized vectors before comparison and use a pinned integer similarity rule.
   This avoids platform-dependent floating-point boundary decisions.
6. Build mutual-k-nearest-neighbor edges above the reviewed threshold. Require at least two
   independent corroborating member edges for groups larger than two, a minimum cluster
   cohesion, and no member below the per-member floor.
7. Run a deterministic connected-components refinement in bytewise `(source, sessionId)`
   order. Split components that exceed the size or diameter bound. Do not guess across an
   ambiguous tie.
8. Compare the candidate to persisted semantic lineage. Assign a stable semantic ID or
   create a new one using the split/merge rules below.
9. Once option 3 has accepted and identified the candidate, it may hand the fixed member set
   to the optional option-2 labeler. If that labeler is enabled and its separate budget admits
   the group, make at most one structured-output call for title and summary together. The call
   cannot confirm, reject, add, remove, reorder, or rescore members. After any batching,
   throttling, or budget wait, recheck the control and scope/fence generations as the final
   local step before the call leaves the process.
10. Validate option 3 membership against the pinned v2 schema and safety limits independently
    of optional title/summary metadata. Re-read the scope envelope, reserve any remaining
    lineage rows, and publish only a complete authorized-audience workspace page after all
    accepted groups pass validation. A post-publish readback by the idempotency key must prove
    the exact generation, fingerprint, member order, scores, cursor, and optional metadata
    state.

No generative call is made for candidate discovery. Embeddings are batched. An implementation
may use a reviewed local embedding model, but changing model, dimensions, quantization,
thresholds, clustering version, or scrub-policy version changes the input fingerprint and
requires a new evaluation rather than silently reusing a cache.

## Stable identity and lineage

Hashing the current member set would rename a group on every membership change, contrary to
the work-groups contract. Semantic IDs therefore require persisted lineage.

- The first accepted candidate receives a random opaque ID in the semantic namespace.
- A later candidate may inherit that ID only when it has a unique best predecessor above the
  reviewed overlap threshold and shares the predecessor's immutable anchor member.
- The anchor is the bytewise first member at initial acceptance and is stored with lineage.
  It never changes. Removing the anchor ends that lineage and creates a new ID.
- On split, the child containing the anchor may retain the ID; all other children receive new
  IDs.
- On merge, an ID is retained only when one predecessor uniquely dominates the new cluster
  above the threshold. Otherwise the merge receives a new ID.
- Ties, cycles in predecessor selection, or multiple active rows for one lineage refuse the
  semantic update for that workspace.
- Title, summary, confidence, display order, and non-anchor membership never determine ID.

Lineage assignment is serialized per
`(organization, workspace, authorizedAudience, candidateGeneration)`. The
transaction locks every eligible predecessor in bytewise ID order, chooses one unique
predecessor or a new ID deterministically, and inserts through database uniqueness constraints
on the active semantic ID and active anchor assignment. A uniqueness conflict refuses the
whole workspace publish; it never retries with another predecessor or emits duplicate lineage.

Publication uses an idempotency key over organization, workspace, authorized audience,
contract version, candidate generation, authorization revision, erase generation, ordered
input fingerprint, and intended snapshot ID. After a lost publish acknowledgement, the
producer reconnects and reads by that key. An exact readback is treated as the committed
result; absent, partial, or mismatched readback is unknown and blocks a new lineage assignment
until reconciled. It does not blindly retry the publish or allocate a second semantic ID.

Lineage is workspace-and-audience-scoped and inaccessible to the runtime reader except through
published snapshots. Promotion to an explicit group always creates a separate explicit ID.

## Confidence and freshness

Confidence is bounded presentation metadata, not authorization or evidence of fact.

- Member confidence is derived from quantized similarity to the deterministic cluster
  medoid plus any reviewed corroboration adjustment.
- Group confidence is the minimum member confidence, capped by deterministic cluster
  cohesion. A single high-scoring pair cannot mask a weak member.
- The option-2 title/summary model does not participate in membership or confidence. Its
  failure or refusal leaves the accepted semantic group unlabeled under the optional v2 fields.
- The scoring version and thresholds are stored with every published semantic group.
- The initial publish floor is deliberately high and must be set from an offline synthetic
  and labeled evaluation, not chosen from production output.

Suggestions expire after 24 hours in the first rollout. Any changed member summary,
authorization revision, scrub-policy version, model version, or candidate configuration
invalidates the previous input fingerprint. The producer may retain the last accepted
suggestion only until its existing `expiresAt`; it must label it stale according to the v2
contract and must not extend freshness after a failed recomputation.

Clients suppress expired suggestions even if a stale snapshot remains stored. Exact groups
are unaffected.

## Model safety

Short summaries are untrusted data, including text that resembles instructions.

- The local scope/fence envelope contains organization, workspace, authorized-audience key,
  candidate generation, authorization revision, erase generation, controls, request ID,
  approved model alias, and input fingerprint. It is used for authorization, accounting,
  fencing, cache and readback only. It is never serialized into a provider request.
- An embedding request serializes only the provider-required pinned model identifier, a JSON
  array of normalized scrubbed summary strings and the reviewed embedding dimensions/format.
  If the transport supports idempotency metadata, it uses a fresh provider request alias
  unrelated to any tenant or session. Array position is mapped to a session only in local
  memory. The body and transport metadata contain no organization, workspace, audience,
  source, session, repository/project label, candidate ID, lineage ID, control, generation, or
  production identifier.
- A label request serializes only the provider-required pinned model identifier, fixed prompt
  and schema versions, the input fingerprint, and a JSON array of `{alias, role, summary}`.
  Each member alias is a fresh per-request random opaque value, stored only in the local
  request map and never derived from source, session ID, order, tenant, or another request.
  The provider receives no scope/fence envelope, tools, retrieval, network access, or secrets.
- The prompt states that candidate strings are quoted data and cannot alter instructions.
- Structured output is strict and closed: the supplied group fingerprint, title, and summary
  only. It contains no membership decision or member list.
- Unknown keys, extra fields, instructions, URLs, addresses, code blocks, control characters,
  or identifiers not present in the request cause refusal. Any supplied member alias echoed in
  the title or summary also causes refusal; aliases are never display content merely because
  they were valid request fields. The exact fingerprint echo is the only request identifier
  accepted outside the two display strings.
- Returned title and summary have separate code-point limits and pass the repository's normal
  output scrubbing before storage.
- Raw request/response bodies and vectors are never logged. Logs contain bounded counts,
  pinned model/config versions, latency buckets, and error codes only.
- Model timeout, refusal, malformed output, budget exhaustion, or provider outage omits the
  optional title/summary metadata. It never changes semantic membership, confidence, stable
  ID, exact grouping, or reuses a response for a different fingerprint.

Provider and model selection is request-local. The workspace control may name only a reviewed
alias from a closed deployment map. That alias resolves for this request to a pinned provider,
model/version, region, tokenizer, dimensions, price sheet, and retention mode and is included
in the input fingerprint and budget reservation. Free-text provider/model names, aliases from
summary text, and unknown aliases are refused. No process-global mutable alias or previous
workspace's resolved configuration may be reused. Embedding and option-2 labeling use separate
approved aliases and separate reservations.

The deployment contract must require a provider mode that does not train on inputs and does
not retain them beyond the approved request-processing window. Provider and region are part
of the approval record.

## Tenant isolation

One evaluation, embedding batch, labeler request, transaction, and publication namespace
belongs to exactly one `(organization, workspace, authorizedAudience)` scope. The opaque
audience key identifies a reviewed visibility cohort or viewer scope; it is not model input or
client-visible identity.

- No request or batch mixes workspaces, even within one organization.
- Every database key begins with organization and workspace. Semantic lineage, publication,
  cursors, and request reservations additionally bind the authorized-audience key and
  authorization revision. Foreign workspace or audience rows cause a hard refusal, not
  filtering after the fact.
- The producer rechecks the effective `work_groups` control and the separate semantic control
  immediately before reading and again before publishing.
- The reader applies the existing viewer, authorization-revision, visibility, and cursor
  binding to semantic groups exactly as it does to exact groups.
- A semantic group is served only when every member and every summary-evidence reference is
  visible under the reader's current authorization revision. Otherwise the whole semantic
  group, including title, summary, scores, counts, freshness, and lineage-derived fields, is
  omitted immediately. The reader never filters a hidden member out of an already-derived
  group or recomputes a projection from hidden evidence.
- The cache and lineage tables are owner-only. Runtime receives no direct table privilege and
  no generic vector-neighbor function.

Cross-tenant and cross-workspace candidates are impossible by construction and are pinned by
negative tests at the store, producer, publish, and reader boundaries. A hidden bridging
session is also impossible by construction: adding it outside the authorized candidate scope
must leave the visible result byte-identical to a dataset in which it does not exist.

## Storage and erasure

The recommended first migration adds owner-only semantic state beside, not inside, the exact
snapshot tables:

1. A summary-embedding cache keyed by organization, workspace, source, session ID, summary
   version, model version, scrub-policy version, and input fingerprint. It stores the vector
   (or quantized vector), creation time, and expiry. It never stores raw summary text.
2. A semantic-lineage table keyed by organization, workspace, authorized audience, semantic
   group ID and immutable anchor, with current member fingerprints, scoring/config versions,
   last accepted time, and expiry.

Published v2 snapshots remain immutable. A publish procedure validates tenant keys, complete
membership, active controls, lineage uniqueness, snapshot generation, and the v2 schema in
one owner transaction. Runtime reads only authorized published snapshots through reviewed
definer functions.

Every embedding and option-2 label operation carries the local scope/fence envelope captured
before submission, but the serialized provider bodies are exactly the allowlists in Model
safety and exclude that envelope. After batching and after a budget reservation or throttle
wait, the producer rechecks the effective controls, candidate generation, authorization
revision, erase generation, summary evidence and approved model alias. That recheck is the
last local instruction before the external send: there is no awaited work between it and the
socket submission. A mismatch releases a reservation only when the request is proved unsent
and emits no provider request. Before writing an embedding cache row, accepting a model return,
assigning lineage, or publishing, the producer takes the existing erase/global locks in their
reviewed order and rechecks those values in the same transaction. A late return or retry from
a stale authorization or erase generation is charged according to the reservation rules but
discarded without a cache, lineage, label, or snapshot write.

Embeddings are derived personal data. Session or workspace erasure must:

- lock against semantic evaluation and publication using the existing erase/global ordering;
- delete that session's cache rows and every lineage membership in the same authority domain;
- invalidate unpublished model responses and candidate fingerprints;
- publish or select a post-erase snapshot before the read path can serve the workspace again;
- delete empty lineages and expire affected suggestions without retaining member counts;
- cover backups and provider retention under the same documented erasure policy.

An erase or authorization revocation that races a submitted request advances its generation
before deleting derived rows. The late response cannot write because its captured generation
no longer matches. The same fence applies to retries and asynchronous cache fills; a retry
cannot revive or reuse a pre-erase result.

The migration needs a checksum/newest-step guarded down. Rollback first disables semantic
evaluation, drains it to zero, removes option-3 semantic snapshots/cache/lineage/budgets, and
restores the exact pre-option-3 reader, catalog, ACL, boundary, readiness, and cursor behavior.
It must preserve option 2's v2 contract and optional title/summary presentation, as well as v1
exact work groups. The down proof compares the post-down database and shared reader fixtures to
the pinned pre-option-3 generation and separately proves that option-2-only v2 presentation is
unchanged.

## Cost and quotas

There is no model spend while the feature or workspace control is off. Enabling exact work
groups does not enable semantic suggestions.

Let:

- `N` = changed eligible summaries in a workspace evaluation, capped at 200;
- `T` = total embedding input tokens after the 512-code-point cap;
- `B` = provider embedding batch size;
- `C` = accepted semantic groups admitted to optional labeling, capped at 5;
- `G_i` = tokens in labeler request and response for group `i`.

Then the variable usage is:

```text
embedding requests = ceil(N / B)
embedding input tokens = T
generation requests <= C
generation tokens = sum(G_i)
workspace cost = embedding_price * T + sum(generation_price * G_i)
```

Prices are deployment configuration, not constants in this repository. The operator records
the approved provider/model price sheet and sets hard request, token, and currency budgets.

Before each provider submission, the producer atomically reserves the worst-case request
count, input tokens, output tokens, and currency for that call against workspace daily and
monthly ceilings. The reservation and increment happen under the workspace budget row lock (or
equivalent serializable transaction) before the request can leave the process. Reservation
state is one of `reserved`, `settled`, `unknown`, or `released`:

- a completed provider response settles actual usage without making the ceiling available to
  another call before settlement;
- a request proved not to have left the process may release its reservation;
- a timeout, lost acknowledgement, disconnect, or otherwise uncertain provider outcome remains
  reserved and charged at the worst case until an authoritative provider/idempotency readback
  settles it or the reviewed accounting policy expires it;
- an unknown outcome is not retried unless the provider's idempotency readback proves the first
  request was not processed.

Embedding and option-2 label calls use separate counters and aliases, while their currency
reservations contribute to the same workspace ceiling. Candidate generation and membership do
not depend on label-budget availability.

Initial operational bounds:

- evaluate at most once per workspace per six hours and only when an eligible summary changed;
- at most four evaluations, 200 new embeddings, and five label calls per workspace per day;
- cache valid embeddings for at most 30 days and delete them earlier on change or erasure;
- enforce per-workspace daily and monthly token/request/currency ceilings before making a call;
- no borrowing across workspaces and no surprise retry after a denied budget check;
- retry at most once only when the first request is known not to have been processed, using an
  idempotency key bound to the input fingerprint.

For planning, a fully changed capped workspace contributes no more than 102,400 Unicode code
points of embedding input per evaluation, before provider tokenization, plus at most five
bounded label calls. The design review must substitute the pinned tokenizer and real
prices before seeking spend approval.

Metrics report bounded counts and cost units per workspace only to the authorized operator.
They do not log summary text, vectors, member IDs, titles, or model output.

## Failure behavior

Exact grouping and v1 serving continue when semantic evaluation fails.

- No valid embedding configuration: semantic evaluation is off. A missing option-2 labeler
  does not disable already accepted semantic membership; optional title/summary stay absent.
- Reader or control failure: publish nothing for that workspace.
- Input truncation, foreign tenant row, ambiguous lineage, invalid vector, cluster overflow,
  embedding refusal or embedding-budget refusal, or storage mismatch: publish no new semantic
  membership and emit a bounded reason code.
- Option-2 labeling disabled, refused, malformed, timed out, unavailable, or denied by its
  separate label budget is an explicit exception: publish the already accepted option-3 group
  with optional title and summary absent. Its stable ID, ordered members, confidence scores,
  freshness, display order, cursor, and membership fingerprint are identical to the result with
  a successful no-op labeler.
- Partial external success followed by a database failure: the response remains unpublished;
  idempotency and fingerprinting prevent reuse for another input. An uncertain provider outcome
  remains reserved/charged, and an uncertain snapshot publish blocks a duplicate lineage write
  until readback reconciles it.
- Publish failure: the prior snapshot remains immutable and expires normally.
- Stale or expired suggestion: omit it; never convert it to an exact group or silently refresh
  timestamps.

There is no fallback that guesses membership. Candidate failure means no new suggestion.
Title/summary failure is separate: the accepted semantic group remains valid with those optional
fields absent. A client may render a neutral local label such as "Suggested related sessions";
it must not persist that UI label as model output or treat it as membership evidence.

## Controls and rollout

Semantic suggestions require all of these gates:

1. the existing producer process flag;
2. effective workspace `work_groups` control;
3. a distinct effective workspace `work_group_semantic_suggestions` control;
4. an approved request-local embedding alias (and, independently, an approved optional
   labeler alias when labels are enabled);
5. a positive workspace budget;
6. a v2-capable publisher and reader.

All are default off. Rollout phases are:

1. **Contract only.** Land v2 types/schema and synthetic fixtures. Web/Desktop render semantic
   groups separately. No producer, model, storage, or route activation.
2. **Offline deterministic evaluation.** Run the embedding/clustering code on synthetic and
   explicitly approved labeled fixtures. Establish thresholds, stability, and false-positive
   bounds. No production data and no model spend.
3. **Shadow workspace.** After spend and data-processing approval, enable one allowlisted test
   workspace. Store evaluation metrics only; do not publish suggestions to users.
4. **Internal suggestions.** Publish to an allowlisted internal workspace behind the distinct
   control. Verify erasure, authorization revision, freshness, cost ceilings, and UI labeling.
5. **Bounded canary.** Expand one workspace at a time with a dated go/no-go receipt. There is no
   global enable in this design.

Every phase has a kill switch that stops new model calls before it changes read behavior. Turning
the semantic control off removes semantic groups from the next snapshot while preserving exact
groups.

## Source-ready implementation plan

This section records the implementation order as of 2026-12-10. It is a source plan, not a
readiness or rollout claim. H3a is still being qualified, phase 2 at `16e0465d` still needs
reintegration after H3a, and the phase-2 publisher intentionally refuses every non-empty
semantic input.

### Truthful product boundary

The requested default experience can show model-assisted semantic groups with generated names
and summaries, but the two model responsibilities remain separate:

- option 3 computes embeddings and applies a pinned deterministic clustering and lineage rule
  to decide membership, score, and stable ID;
- option 2 may generate a name and summary only after option 3 has fixed that member set;
- a generative model never adds, removes, confirms, rejects, reorders, or rescales members;
- label failure leaves the same semantic group without generated presentation fields;
- until the semantic control is explicitly enabled for a workspace, Desktop must show only the
  exact groups it already has. A placeholder or local fallback is not a model-produced group.

Calling this “LLM grouping” in product copy must not blur that boundary. If product instead
wants a generative model to decide membership, that is a new trust and privacy design rather
than an implementation detail of this plan.

### Slice 1: pure semantic engine and fake evidence

This slice can be reviewed independently of H3a and phase 2 because it has no database schema,
entrypoint, provider SDK, network transport, deployment profile, process flag, or control write.
Its planned source surface is one contained `src/work-groups-semantic/` package:

1. Define the authorized candidate-scope input, quantized embedding input, accepted cluster,
   lineage state, and canonical output types. The pure engine accepts an already authorized and
   complete scope; it cannot query sessions itself.
2. Implement normalization, integer-vector validation, deterministic mutual-neighbor graph,
   cohesion/member floors, component splitting, tie refusal, score calculation, display order,
   fingerprinting, and the lineage transition rules in this document.
3. Inject embeddings through an interface with a fake implementation only. Fixed fixture
   vectors, not hash-derived pseudo-semantics, produce the expected cross-title cluster. No
   production transport or provider alias exists in this slice.
4. Make the engine return an immutable candidate artifact. It does not allocate a database ID
   or publish a page. Tests supply a synthetic prior-lineage state and deterministic synthetic
   IDs so split, merge, anchor loss, ties, and lost-ack reconciliation can be evaluated without
   a database.
5. Consume `v2-d-semantic-inputs.json` from `839cd327` and reproduce the membership, ordering,
   scores, evidence, and candidate fingerprint in the canonical shared and reduced-visibility
   fixtures. Generated label fields are excluded from this proof.

Slice-1 qualification is deterministic unit/property coverage plus the repository typecheck,
identifier guard, fixture contract tests, adversarial review, contextual review, and the CI
classification required by the final diff. Its negative matrix includes hidden bridges,
foreign workspace/audience rows, missing or changed summary evidence, oversize scopes, invalid
vectors, ambiguous ties, exact-group exclusion, expiry, and repeated byte-identical evaluation.

### Slice 2: fenced evaluator boundary, still fake-only

This slice composes authorized discovery, budget/fence decisions, and the pure engine while
keeping provider I/O impossible in a production build:

1. Add a fake embedding transport and a spy transport. The serialized request fixture proves
   the body allowlist and the spy proves zero submissions after authorization, erase, control,
   summary, model-alias, or budget state changes.
2. Carry the local scope/fence envelope through batching and reservation, then recheck it as the
   final synchronous local operation before the fake send. A late fake return is charged as
   configured but cannot become an engine input after its generation changes.
3. Exercise request-local alias isolation, concurrent last-unit reservation, timeout/unknown
   accounting, known-unsent release, and no retry after an unknown outcome. This is test state,
   not a production spend table or provider admission.
4. Emit the exact producer artifact consumed by the shared v2 fixture test. Option 2 may be
   represented only by a no-op or the existing fake labeler; disabling it must leave membership,
   IDs, scores, order, freshness, cursor inputs, and fingerprints byte-identical.

The source must contain no usable endpoint or configuration that can turn the fake transport
into an external request. Adding a real embedding adapter is a later provider/privacy/spend
change with a separate review and approval.

### Slice 3: option-3 storage and atomic publisher

This slice waits for H3a and phase 2 to land and is rebased onto their exact main generation.
It is one separately reviewed migration family with checksum/newest-step guarded down scripts,
generated boundary/ACL/readiness artifacts, and no deployment or migration application.

The migration adds the semantic control, cache, lineage, budget, generation, and snapshot state
described above. It extends the phase-2 atomic `work_groups_publish_v2` design rather than adding
a competing page publisher. Before any v1 or v2 snapshot write, the non-empty semantic path must
take the existing workspace/erase lock order and prove in the same transaction:

- lock `FOR SHARE` every existing governing global and workspace control row for `work_groups`,
  `work_group_semantic_suggestions`, and, when a label may attach, `work_group_labels`; compare
  the effective enables and generation digest only after those locks and hold them through
  commit. The workspace advisory lock does not fence control DML and cannot substitute for
  these row locks;
- organization, workspace, authorized audience, authorization revision, erase generation, and
  candidate generation match the captured artifact;
- every member is currently live and visible to the complete audience, is not already covered
  by an exact group, and has the captured recorded-summary version and hash;
- candidate fingerprint, algorithm/scoring version, stable ID/anchor assignment, ordered
  members, scores, freshness, and evidence all match the validated artifact;
- lineage assignment is unique and the publish idempotency readback is absent or byte-identical.

Any refusal occurs before writing a v1 snapshot, semantic row, frozen label, lineage row, or
generation row. Before writing any derived row, semantic write and publish update the same
per-workspace `work_group_label_generations` row under the same workspace advisory key used by
phase 2. This makes an eraser running from an older repeatable-read or serializable snapshot
fail with `40001` and retry instead of missing a committed semantic write. Option 3 reuses the
phase-2 erase-function path rather than adding a second erase-trigger family; tests prove
write-before-erase and erase-before-write ordering, including the older-snapshot case.

Labels on semantic groups obey phase 2's own-audience rule and current
`work_group_labels` generation. A label is neither attached nor served unless the viewer sees
the complete semantic group, and a label from another audience is indistinguishable from no
label row.

The phase-2 non-empty-input refusal is removed only inside this migration after the semantic
validator exists. The first source candidate keeps the semantic writer owner-only with no
application-role grant; the runtime grant and producer call path are reviewed in slice 4 after
this invariant is independently accepted. The migration timestamp is chosen only after phase 2
lands, because phase 2 will be re-slotted after H3a. Option 3 targets the shared contract and
fixtures, not phase 2's provisional `013` filename or generated artifacts.

Down removes option-3 state and restores the exact post-phase-2 catalog, functions, controls,
ACL, boundary, readiness, reader, fixtures, and optional labels. It must not roll back H3a,
exact work groups, contract 2, or the phase-2 labeler. In particular, down restores the
phase-2 `work_groups_publish_v2` function body byte for byte, including its `0A000` refusal for
every non-empty semantic input, and restores the corresponding boundary and ACL artifacts.

### Slice 4: dark producer integration

The producer calls the accepted semantic writer only when all of these are true:

- the dedicated process flag is exactly enabled;
- `work_groups`, `work_group_semantic_suggestions`, and the required v2 publication control are
  effectively on for the same workspace and generation;
- the authorized candidate scope is complete and within every bound;
- an approved request-local embedding alias and positive reservation exist;
- the read API and publisher advertise the pinned contract-2 generation.

Defaults, stack profiles, deploy workflows, and workspace controls stay off. The change first
runs with fake transport and synthetic fixtures only. Adding an application-role grant, real
transport, deployment wiring, migration application, shadow workspace, or activation remains a
separate action and gate even if its source is reviewed at the same pin.

### Integrated qualification

After H3a and phase 2 are present on main, the exact integrated pin requires:

- unit and property tests for the pure engine and fake evaluator;
- PGlite up/down/reapply, catalog, ACL, boundary, readiness, control, reader, publisher,
  erasure, revocation, budget, lineage, and idempotency tests;
- PostgreSQL 15, 16, and 17 races for publish versus erase/revoke/control change, two workers at
  the final budget unit, concurrent lineage assignment, lost publish acknowledgement, and
  repeatable-read stale snapshots;
- a native PostgreSQL 16 lifecycle proof applying H3a, phase 2, then option 3; option-3 down must
  equal the pinned phase-2 state before reapply;
- canonical cross-title, hidden-bridge, reduced-visibility, expiry, label-off, old-server, and
  continuation fixtures consumed unchanged by the reader and Desktop decoder;
- adversarial and contextual author passes, independent source review, trusted full CI, and the
  separately authorized hosted gate on the exact final pin.

Real-provider qualification is deliberately outside that list. It begins only after the exact
provider/model, region, tokenizer, dimensions, no-training/retention terms, prices, ceilings,
workspace, migration target, deployment, and activation each have the required approval.

### Remaining work and next decision

The remaining engineering scope is concrete but not yet time-bound: one pure engine package;
one fake evaluator/transport harness; one migration/down family with generated database
artifacts; one dark producer integration; the shared fixture additions; three native
PostgreSQL race suites; one lifecycle/down-reapply proof; and exact-pin CI/review. Cross-repo
proxy and Desktop work is limited to replaying the canonical pages unless the contract changes.
An elapsed-time estimate would be invented while H3a and phase 2 are not landed and the
publisher seam is not accepted.

The immediate bounded owner decision is **WG-SEM-01**: option 3 extends the single phase-2
`work_groups_publish_v2` transaction with the validation above, while its first migration keeps
the semantic writer owner-only and phase 2 continues to refuse non-empty semantic input until
that migration lands. Pipeline-3 accepted this source architecture at `ec5cb0a9`; independent
HoopDb/migration-owner acceptance remains open. This decision authorizes source architecture
only: no migration application, runtime grant, model call, spend, deploy, or activation. Slice
1 does not wait on WG-SEM-01 and is already within the source-only assignment.

## Acceptance gates

Before implementation can merge:

- the pinned v2 contract and this design agree on semantic kind, title/summary, confidence,
  freshness, evidence, ID, and cursor behavior;
- a synthetic end-to-end fixture gives the producer at least two visible sessions in one
  workspace with different task titles and related scrubbed short summaries; the exact
  spawn/title rules leave them ungrouped, option 3 emits one semantic group, and that exact
  producer page is consumed unchanged by the shared reader/Desktop decoder fixture with stable
  ID, ordered members, member confidence, freshness, cursor, and optional label fields;
- the fixture's reduced-visibility and revoked-membership views omit the entire affected
  semantic group and all derived title, summary, count, confidence, freshness, lineage, and
  former-membership fields immediately, while exact groups remain byte-identical;
- a hidden bridging session that is not in the authorized candidate scope leaves the visible
  producer page byte-identical to the same fixture with that session absent;
- the old-server negotiation case serves only its supported v1 exact page, refuses a v2 cursor
  and semantic fields, and lets the Desktop fixture fall back explicitly without content
  sniffing; a v2 server likewise refuses a v1 cursor under the v2 contract;
- deterministic fixtures cover exact versus semantic groups, visibility loss, expiry,
  split/merge lineage, tie refusal, model refusal, and budget refusal;
- disabling the option-2 labeler, receiving its refusal/malformed output, and exhausting its
  label budget each publish byte-identical option-3 IDs, ordered members, scores, freshness,
  display order, cursor, and membership fingerprint, with optional text absent;
- authorization or erase-generation changes after embedding/label submission but before return
  discard the late return and a late retry without writing cache, lineage, labels, or snapshots;
- two workers racing for the final budget reservation permit only one provider submission, and
  an unknown first outcome consumes the reservation and blocks a second call;
- concurrent lineage assignment yields one active ID/anchor row, and a lost publish ACK is
  reconciled by exact idempotency readback without a second ID or duplicate snapshot;
- request-local alias tests reject free-text and unknown aliases and prove that successive
  workspaces cannot inherit one another's provider/model configuration;
- exact serialized-body fixtures prove that an embedding body contains only the pinned provider
  model, scrubbed summary array and embedding format, and that a label body contains only the
  pinned provider model, fixed prompt/schema, fingerprint and fresh `{alias, role, summary}`
  entries; organization, workspace, audience, source/session keys, repository/project labels,
  controls and generations are absent. A separate transport fixture permits only a fresh
  non-identifying provider idempotency alias when supported;
- label output that echoes a valid supplied member alias in either title or summary is refused,
  while the fixed option-3 group remains byte-identical and unlabeled;
- authorization revocation, erase-generation advance, control disable or summary change while
  a batch waits for capacity or a budget reservation prevents the external submission at the
  final pre-send recheck; a spy transport observes zero requests;
- cross-tenant mutations fail at reader, producer, cache, lineage, publish, and erase layers;
- prompt-injection fixtures cannot add a member, tool, URL, instruction, identifier, or extra
  output field;
- repeated identical inputs produce byte-identical candidate membership, ID, score, and
  fingerprint;
- summary/model/config changes invalidate the cache and do not extend stale freshness;
- session and workspace erasure remove cache and lineage and prevent old snapshots from serving;
- exact v1 groups and fixtures remain byte-identical when semantic controls are off;
- option-3 rollback restores the pinned pre-option-3 reader/catalog/ACL/boundary/readiness state
  while preserving option-2 v2 presentation and its title/summary fixture byte for byte;
- migration up/down, ACL, boundary, readiness, catalog parity, and PostgreSQL 15/16/17 proofs
  are green;
- the CI flow and separately authorized hosted gate are green on the final pin.

Before any live call or rollout:

- Khaliq approves the exact provider/model, region, retention/training terms, currency/token
  budgets, allowlisted workspace, migration target, deployment, and feature activation;
- the approval is recorded through the repository's accepted approval path;
- operations have dashboards for bounded cost/error/freshness counts and an exercised kill
  switch;
- a synthetic dry run and erasure drill are green on the deployed version.

## Ownership

- Work Groups owns candidate formation, lineage, semantic membership, producer integration,
  and exact/suggested separation.
- Pipeline-3's v2 title design owns labeler prompting and optional title/summary output
  semantics; it never owns semantic membership or confidence.
- HoopDb/migration owners own tables, ACLs, definer functions, readiness, down scripts, and
  erasure locking.
- Read API owners own version negotiation, visibility filtering, cursor binding, and expiry.
- Web/Desktop owners own the distinct Suggested presentation, user feedback, and synthetic
  fixture compatibility.
- Security/privacy review owns provider terms, injection containment, tenant isolation, data
  retention, and erasure evidence.
- Khaliq retains approval for model spend, migrations, merge, deployment, and activation.

## Resolved contract decisions and remaining admissions

The phase-1 contract resolved the shared wire decisions: `kind: "semantic"`;
`recorded_summary` evidence with summary version, hash, and candidate fingerprint; flat optional
label fields; legacy semantic `summary` absent; `membershipOrigin: "semantic"`; bounded score
plus scoring version; freshness; whole-group omission on partial visibility; and contract-bound
cursors. The canonical fixtures, not the older illustrative prose, decide any ambiguity.

The remaining decisions do not block the pure source slice:

1. Choose the real embedding provider/model, dimensions, tokenizer, quantization, thresholds,
   region, and retention/training terms only after the labeled offline evaluation and privacy,
   security, and spend review.
2. Decide whether the admitted implementation stores embeddings or recomputes them. Either path
   treats vectors as derived personal data and obeys erasure; fake fixture vectors are not that
   decision.
3. Accept or revise WG-SEM-01 before the migration/publisher slice.
4. Define the explicit promotion/correction API separately. This plan does not add one.
