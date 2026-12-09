# Work groups v2: semantic suggestions

Status: design draft. Source only. No model calls, database migration, feature activation,
deployment, or production data access is authorized by this document.

This is the option-3 companion to the `session-intel-work-groups/2` contract being
designed on `review/pipeline-3-work-groups-v2-design`. That design owns model-generated
titles and summaries. This document owns suggested membership: finding sessions that
appear to describe the same work even when the exact spawn-tree and identical-task-title
rules do not group them.

The final field names must be reconciled to the pinned v2 contract before implementation.
The semantic boundary below is normative even if those names change.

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
- title and summary: the v2 `title` and `summary` objects owned by option 2, including
  origin, model, generation time, and input fingerprint;
- inference evidence: a v2 semantic evidence record naming the readable recorded-summary
  version for each member and the candidate fingerprint. It must not invent a v1 event ID;
- `inputsFingerprint`: a digest of the ordered, versioned, scrubbed inputs and algorithm
  configuration, never of raw transcript text;
- exact-group fields that cannot be inferred (`ownerSessions`, edges, decisions, outcome)
  stay empty or unknown as the v2 schema specifies.

The v2 reader must continue to read v1 snapshots. A v1 client must never be sent a v2
snapshot under a v1 contract literal. Version negotiation is explicit: no content sniffing,
silent downgrade, or reuse of a cursor across contracts.

Until Pipeline-3 publishes the shared contract, the following is illustrative rather than
a schema commitment:

```json
{
  "id": "wg_semantic_01JEXAMPLE",
  "kind": "semantic",
  "title": {
    "text": "AWS account migration",
    "origin": "model",
    "model": "approved-model-version",
    "generatedAt": "2026-12-09T07:00:00.000Z",
    "inputsFingerprint": "sha256:..."
  },
  "summary": {
    "text": "Related sessions moving the service and data plane to the new AWS account.",
    "origin": "model",
    "model": "approved-model-version",
    "generatedAt": "2026-12-09T07:00:00.000Z",
    "inputsFingerprint": "sha256:..."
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

1. Read one authorized workspace at one snapshot watermark. Remove sessions already in an
   exact group and rows without a valid recorded-summary version.
2. Normalize only for the embedding input: Unicode NFC, trim, preserve wording, and cap at
   512 code points. Do not remove safety scrub markers or attempt to reconstruct scrubbed
   text.
3. Compute one embedding for each changed summary using an explicitly approved, pinned
   embedding model. Cache by workspace, model version, scrub-policy version, and summary
   version/fingerprint.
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
   cannot confirm, reject, add, remove, reorder, or rescore members.
10. Validate option 3 membership against the pinned v2 schema and safety limits independently
    of optional title/summary metadata. Publish only a complete workspace page after all
    accepted groups pass validation.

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

Lineage is workspace-scoped and inaccessible to the runtime reader except through published
snapshots. Promotion to an explicit group always creates a separate explicit ID.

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

- The labeler receives a fixed system instruction, a JSON array of opaque candidate keys
  and scrubbed summary strings, and no tools, retrieval, network access, or secrets.
- The prompt states that candidate strings are quoted data and cannot alter instructions.
- Structured output is strict and closed: the supplied group fingerprint, title, and summary
  only. It contains no membership decision or member list.
- Unknown keys, extra fields, instructions, URLs, addresses, code blocks, control characters,
  or identifiers not present in the request cause refusal.
- Returned title and summary have separate code-point limits and pass the repository's normal
  output scrubbing before storage.
- Raw request/response bodies and vectors are never logged. Logs contain bounded counts,
  pinned model/config versions, latency buckets, and error codes only.
- Model timeout, refusal, malformed output, budget exhaustion, or provider outage omits the
  optional title/summary metadata. It never changes semantic membership, confidence, stable
  ID, exact grouping, or reuses a response for a different fingerprint.

The deployment contract must require a provider mode that does not train on inputs and does
not retain them beyond the approved request-processing window. Provider and region are part
of the approval record.

## Tenant isolation

One evaluation, embedding batch, labeler request, transaction, and cache namespace belongs
to exactly one `(organization, workspace)` pair.

- No request or batch mixes workspaces, even within one organization.
- Every database key begins with organization and workspace; foreign workspace rows cause a
  hard refusal, not filtering after the fact.
- The producer rechecks the effective `work_groups` control and the separate semantic control
  immediately before reading and again before publishing.
- The reader applies the existing viewer, authorization-revision, visibility, and cursor
  binding to semantic groups exactly as it does to exact groups.
- Confidence and cluster size are recomputed after visibility filtering or the group is
  omitted. Hidden membership cannot be inferred from a count or confidence change served to
  an unauthorized viewer.
- The cache and lineage tables are owner-only. Runtime receives no direct table privilege and
  no generic vector-neighbor function.

Cross-tenant and cross-workspace candidates are impossible by construction and are pinned by
negative tests at the store, producer, publish, and reader boundaries.

## Storage and erasure

The recommended first migration adds owner-only semantic state beside, not inside, the exact
snapshot tables:

1. A summary-embedding cache keyed by organization, workspace, source, session ID, summary
   version, model version, scrub-policy version, and input fingerprint. It stores the vector
   (or quantized vector), creation time, and expiry. It never stores raw summary text.
2. A semantic-lineage table keyed by organization, workspace, semantic group ID and immutable
   anchor, with current member fingerprints, scoring/config versions, last accepted time, and
   expiry.

Published v2 snapshots remain immutable. A publish procedure validates tenant keys, complete
membership, active controls, lineage uniqueness, snapshot generation, and the v2 schema in
one owner transaction. Runtime reads only authorized published snapshots through reviewed
definer functions.

Embeddings are derived personal data. Session or workspace erasure must:

- lock against semantic evaluation and publication using the existing erase/global ordering;
- delete that session's cache rows and every lineage membership in the same authority domain;
- invalidate unpublished model responses and candidate fingerprints;
- publish or select a post-erase snapshot before the read path can serve the workspace again;
- delete empty lineages and expire affected suggestions without retaining member counts;
- cover backups and provider retention under the same documented erasure policy.

The migration needs a checksum/newest-step guarded down. Rollback first disables semantic
evaluation, drains it to zero, removes semantic snapshots/cache/lineage, restores the prior v1
reader boundary, and proves exact v1 catalog and ACL parity. It must not remove or rewrite v1
exact work groups.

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
  malformed model output, budget refusal, or storage mismatch: publish nothing new and emit a
  bounded reason code.
- Partial external success followed by a database failure: the response remains unpublished;
  idempotency and fingerprinting prevent reuse for another input.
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
4. an approved model/provider configuration;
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

## Acceptance gates

Before implementation can merge:

- the pinned v2 contract and this design agree on semantic kind, title/summary, confidence,
  freshness, evidence, ID, and cursor behavior;
- a synthetic end-to-end fixture gives the producer at least two visible sessions in one
  workspace with different task titles and related scrubbed short summaries; the exact
  spawn/title rules leave them ungrouped, option 3 emits one semantic group, and that exact
  snapshot passes the shared reader/Desktop decoder fixture with stable ID, member confidence,
  freshness, and optional label fields;
- the fixture's reduced-visibility view removes a hidden semantic member without leaking its
  identity, count, confidence, or former membership, while exact groups remain byte-identical;
- deterministic fixtures cover exact versus semantic groups, visibility loss, expiry,
  split/merge lineage, tie refusal, model refusal, and budget refusal;
- cross-tenant mutations fail at reader, producer, cache, lineage, publish, and erase layers;
- prompt-injection fixtures cannot add a member, tool, URL, instruction, identifier, or extra
  output field;
- repeated identical inputs produce byte-identical candidate membership, ID, score, and
  fingerprint;
- summary/model/config changes invalidate the cache and do not extend stale freshness;
- session and workspace erasure remove cache and lineage and prevent old snapshots from serving;
- exact v1 groups and fixtures remain byte-identical when semantic controls are off;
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

## Open items for the shared v2 review

1. Confirm whether the v2 literal uses `kind: "semantic"` or retains `kind: "suggested"`
   with a semantic method field. Only one canonical representation should ship.
2. Pin the v2 evidence shape for a recorded summary without fabricating a v1 event ID.
3. Pin title/summary nullability and the deterministic display fallback, if any.
4. Pin confidence and freshness field names and client behavior for stale-but-not-expired data.
5. Choose the embedding model, vector dimensions, quantization and thresholds only after the
   labeled offline evaluation.
6. Decide whether initial implementation stores embeddings or recomputes them; either path
   treats vectors as derived personal data and obeys erasure.
7. Define the explicit promotion/correction API. This draft does not add one.
