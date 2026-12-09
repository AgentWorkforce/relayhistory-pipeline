# Work groups v2: generated titles and summaries, and the semantic grouping interface (design, DRAFT)

Status: design only. Nothing here is wired, migrated, deployed or enabled. Owner: pipeline-3 (pipeline side).

Inputs to this design:

- **Desktop:** handoff `256322341810991104` (via layered-sessions-pipeline).
- **Scope decision:** Khaliq, relayed by sessionspipelinegrok, 2026-12-09 07:33Z. This lane builds **option 2
  only**: a model-generated group title and summary, built from members' scrubbed short summaries, as additive
  optional fields in contract `session-intel-work-groups/2`. Model use is capped and off by default per workspace.
- **Semantic membership (option 3):** owned exclusively by work-groups-lead in
  `docs/design/work-groups-v2-semantic-suggestions.md` on `review/work-groups-lead-semantic-suggestions` @
  `a3801654b24f666eb4e1c0865a4396e25d7ebe0c` (tree `c9f8090e`). That covers candidate formation, membership, confidence, stable ids
  and lineage. Part B below defines only the shared interface; section C records how the two drafts were
  reconciled.

The boundary is strict. The labeller receives a fixed, already-accepted member set. It produces an optional title
and summary and nothing else. It never confirms, rejects, adds, removes, reorders or rescores members.

## 0. What exists today (v1)

- Contract `session-intel-work-groups/1` (`src/shared/work-groups/index.ts:3`). A group has a stable `id`,
  `kind: explicit|suggested` (`:40`), `evidence`, `summary: string|null` (`:42`), members with role and
  `membershipEvidence` (`:19-29`), edges, outcome, decisions and PRs. It has **no title field**. Every evidence item
  carries a real `eventId` (`:8-16`).
- Producer (`src/work-groups-producer/producer.ts`) is deterministic and makes no model calls. It builds two kinds
  of group. The first is a clean spawn arborescence backed by `tool_use` evidence (`:256-340`), with id
  `wg_explicit_spawn_<sha256(source, rootEventId)>` (`:209-210`) and `summary: null` (`:325`). The second is an
  identical latest task title shared by two or more sessions (`:350-397`), with id
  `wg_explicit_task_<sha256(title)>` (`:211-212`) and `summary` set to the title (`:385`). It runs every 120 s
  (`config.ts:6`). It is gated by `WORK_GROUPS_PRODUCER_ENABLED` and the `work_groups` control (`producer.ts:442`),
  which needs both a global row and a workspace row (`supabase/migrations/20261206210000_work_groups.sql:25-43`).
  `suggested` is never emitted.
- Storage. `work_groups.body` keeps every non-array group key (`20261206210000:284-288`). A snapshot expires after
  1 h (`:281`). Writers run as `service_role` and the reader as `bulls96_read_api` (`:586-589`).
- Reader `sessions.work_groups_page_v1` (`work-groups.ts:18`) filters by the **current viewer** through
  `session_directory_users` before anything is counted (`20261206210000:380-390`). It drops members with no
  visible evidence (`:420`) and counts only visible members (`:479`). `session_directory_users` lists the users who
  took part in each session (`20261030010000_session_directory.sql:61-72`), so visibility is per user and per
  session.
- Route `GET /v1/session-intel/work-groups` is behind `READ_API_WORK_GROUPS_ENABLED` (`app.ts:2489`). It rejects
  any unknown query parameter with `501 unsupported_by_backend`, reason `param_<name>` (`app.ts:2495`, `:582-583`).
  The cursor binding includes the contract (`index.ts:94-104`).
- Inputs available:
  - `session_directory.short_summary` is at most 1,000 characters and scrubbed, with required provenance: ruleset,
    version and `short_summary_generated_at` (`20261030020000_session_directory_short_summary.sql:185-196`).
  - The model transport is the OpenAI-compatible Responses API (`src/session-brief/engine/transport.ts:37`).
  - Daily caps follow the `BOB_COSTAS_*_DAILY_CAP` pattern (`src/bob-costas/model-summarizer.ts:17-19,113-115`).
- H3a (`20261208011000` and `20261208012000`) is not on `main`. It is on
  `review/overlap-driver-h3a-work-groups-backfill-r3`. The migrations in this design take the slots after it, and
  the registry assigns the numbers.

## Part A: optional generated title and summary (this lane)

### A1. Contract v2 (additive)

For exact groups, v2 is the v1 payload plus optional keys and every v1 key keeps its v1 meaning and value. In
particular `summary` stays the deterministic v1 value: the task title for task-title groups and null for spawn
groups. A semantic group is a v2-only discriminated variant and omits the legacy v1 `summary` key; it never writes
null or puts generated text into that field. Exact-group ids, evidence, members, edges and the v1 route are
**unchanged**.

The new group keys are **optional and non-null**: a key that does not apply is absent, never null.

| Key | Present when | Shape |
|---|---|---|
| `title` + `titleSource` | Any title is available (both or neither) | `title: string(1..80)`; `titleSource: model \| task_title \| spawn_root` |
| `generatedSummary` | Model text is served | `{text: string(1..600)}`, distinct from `title` |
| `generation` | Model text is served | `{model, promptVersion, schemaVersion, inputsFingerprint, inputMemberCount, generatedAt, expiresAt, state: fresh\|stale}` |
| `labelFallback` | Labels are on but no model text is served | `labels_off \| pending \| model_failed \| unsafe_output \| budget \| expired \| inputs_unavailable` |

Notes on the table:

- `task_title` means the shared task title. `spawn_root` means the owner session's task title.
- The `none` origin from the original ask is expressed as "no `title`". The client then shows a fixed neutral
  label, for example "Untitled work" or option 3's "Suggested related sessions". The client never derives a title
  from content and never persists its label.
- At page level, v2 adds `labels: {state: on|off}`. Snapshot freshness stays in the existing `asOf` and
  `sourceCoverage`.

Rules:

- **Display only.** Titles and summaries are never read back for membership, ids, ordering, confidence,
  permissions or evidence.
- **No evidence for generated text.** Generated text cites no evidence item and never fabricates an event id.
  Its provenance is `generation` alone.
- **Version negotiation.** The client calls the same route with `?contract=2`. An old server, or a server with v2
  switched off, answers exactly as today: `501`, reason `param_contract`. The client then retries without the
  parameter and parses v1 (fixture B). A v2 cursor binds contract `session-intel-work-groups/2` and uses a `wg2.`
  prefix, so a cursor never crosses contracts (`work-groups.ts:221` gives `stale`). Without the parameter the
  server serves v1 permanently, and v1 never carries a semantic group or a v2 key.
- **Deterministic fallback.** The model is off, failed, over budget, produced unsafe output, or its label has
  expired. In each case:
  - A task-title group gets `title` = the shared title (`task_title`).
  - A spawn group gets the owner's task title (`spawn_root`), but only if the viewer can see the owner session.
  - Otherwise the group has no `title`. A semantic group never gets a deterministic title.
  - The fallback never changes membership, ids, kind, confidence or evidence.
- **Desktop before rollout.** Until Khaliq approves rollout, desktop builds against v1 as follows: the title is
  `summary`, else the owner session's task title from its own directory data, else the fixed label.

### A2. Generation

- **Unit of work:** one *(group, audience)* variant, for any group kind. The labeller reads the group `id`, `kind`
  (as a hint) and its **fixed** member list. It never modifies them.
- **Audience and visibility before generation.** Visibility is per user and per session, so one title for the whole
  group can encode a session that some viewer cannot see. For each exact group, the labeller lists the distinct
  sets *A(u) = members visible to user u*, taken over the users who can see at least one member. It generates at
  most 4 variants per group, largest audience first. A variant's inputs are drawn only from A(u): up to 12 members,
  the owner first and then the most recent. For a semantic group, option 3 supplies exactly one authorized-audience
  member set and the labeller may label only that complete set. It never generates a partial semantic variant.
- **Serving rule (read time, current grants).** `page_v2` serves a variant only if its stored `audience` set
  **equals** the viewer's currently visible member set for that group, computed in the same `visible_sessions` CTE
  that v1 uses. Because inputs are a subset of the audience, generated text never encodes a hidden session. Equality
  also means revocation and deletion take effect immediately: the sets stop matching and the viewer gets the
  fallback, with `labelFallback: pending` (fixture C). There is deliberately no `visibility` reason: it would tell the viewer that a label exists for a wider audience, and so that hidden members exist. `pending` is indistinguishable from "not generated yet for this audience".
  - A semantic group is served only when the viewer can see its complete fixed member set and all summary-evidence
    references under the current authorization revision. Partial visibility or revocation omits the whole group and
    every derived field; it is never filtered or recomputed. This prevents a hidden bridge member from changing a
    visible result. Labels are necessarily absent with the omitted group.
- **Erasure.** Generated text is derived data. Session erase and user erase must delete, in the same transaction,
  every label and snapshot label whose `audience` contains the erased session. This needs a hook in the erase
  functions, owned by the erase owners. Labels stay off until that hook lands.
- **Local fence, allowlisted provider body.** The scope/fence envelope stays local and is used only for authorization,
  accounting, fencing, cache and readback. It holds org, workspace, audience key, candidate generation, authorization
  revision, erase generation, controls, summary-evidence digest, approved model alias, request id and inputs
  fingerprint, and it is never serialized into a provider request. The provider body (`buildLabelRequest`,
  `src/shared/work-groups/label-request.ts`) carries only the following: the pinned provider model, the fixed
  instructions, the strict output schema, `max_output_tokens`, `store: false`, and one user message
  `{promptVersion, schemaVersion, inputsFingerprint, members: [{alias, role, summary}]}`.
- **Fresh request-only aliases.** Each member alias is a fresh random value (`a_<16 hex>`), generated per request
  and held only in the local request map. It is never derived from source, session id, order, tenant or another
  request. `summary` is `short_summary` with scrub provenance present, after control-character refusal and NFC
  normalisation, capped at 512 code points (the same cap as option 3). Nothing else is sent: no task titles,
  session, user, org or workspace ids, emails, file paths or transcripts. A member without a readable summary is
  omitted from the inputs. If none remain, the result is `inputs_unavailable`. Fixture (f) is the exact serialized
  body.
- **`inputsFingerprint`** (both lanes use this definition) is `"sha256:" + hex(sha256(JCS(F)))`, where F is:

  ```text
  F = {fp: "wg-label-fp/1", groupId, kind, candidateFingerprint (option 3's; null for explicit),
       model, promptVersion, schemaVersion, scrub: {ruleset, version},
       audience: [[source, sessionId], ...] sorted bytewise,
       inputs: [{source, sessionId, role, summaryVersion, summarySha256}, ...] in prompt order}
  ```

  JCS is RFC 8785 canonical JSON. The fingerprint changes when membership, any member's summary, the audience,
  the model, prompt or schema, or option 3's candidate inputs change. A matching fingerprint reuses the stored
  label (cache and idempotency key). The SQL reader returns hashes and versions to the producer, so the producer
  never sees summary text.
- **One call per variant per regeneration.** One Responses call: `max_output_tokens: 256`, no tools, no
  retrieval. A single retry is allowed only when the first request is known not to have been processed, and it
  counts against the caps. A variant is regenerated only when its fingerprint changes, after inputs have been quiet
  for 10 minutes, at least 30 minutes after its last call, and at most 12 times per day.
- **Final pre-send recheck.** `submitLabelRequest` awaits every batch, budget-reservation and throttle wait first.
  It then re-reads the fence: controls, candidate generation, authorization revision, erase generation, summary
  evidence and model alias. This recheck is the last local step, with nothing awaited between it and the send. Any
  change sends nothing (`presend_stale`), and a reservation is released only when the request is proved unsent
  (fixture (h)).
- **Freshness.** `generation.expiresAt = generatedAt + 24 h`. If the fingerprint changes and no newer label exists
  yet, the old text is served with `state: stale`, but only while the audience still matches and before
  `expiresAt`. After that the fallback applies (`expired`). A failed regeneration never extends `expiresAt`.
  Target: a changed group is labelled within 15 minutes at p95 after it goes quiet. The deterministic snapshot
  cadence stays at 120 s.

### A3. Injection-safe structured output

- **Containment.** Summaries are untrusted. The system prompt is fixed and versioned. Member inputs go in one user
  message as a JSON array marked as quoted data. The output can affect only two display strings for one group of
  one tenant.
- **Strict closed schema.** `text.format` is a strict JSON schema:
  `{inputsFingerprint: string, title: string ≤80, summary: string ≤600}`. The echoed fingerprint must equal the
  request's. There is no membership field.
- **Validation** (zod, before storing). It rejects any of the following: unknown keys, control characters, URLs,
  addresses, code blocks, markdown or HTML links, any alias-shaped token or digest material, **any supplied member
  alias echoed in the title or summary** (a valid request field is still not display content), a title shorter
  than 3 characters, a summary shorter than 20 characters, or a normalised summary that starts with the normalised
  title. The title and summary must be distinct.
- **Output scrub.** The existing relayscrubber engine runs at the reader-max ruleset (`readerMaxRuleset`, as in
  `src/session-brief/config.ts`). This design adds no new scrub logic. If the scrubber changes anything, the output
  is discarded (`unsafe_output`).
- **Logging and provider.** Request and response bodies are never logged; only bounded counts, versions, latency
  buckets and reason codes are. The provider mode must neither train on nor retain inputs, matching option 3, and
  that requirement is part of the spend approval.
- **Request-local model alias.** The worker accepts only a reviewed alias from a closed deployment map. For each
  request the alias resolves to the pinned provider, model/version, region, tokenizer, price sheet and retention
  mode included in the fingerprint and budget reservation. Unknown or free-text provider/model values are refused,
  and no process-global mutable alias or previous workspace's resolved configuration may be reused.
- **UI.** Text is labelled AI-generated whenever `titleSource = model`.

### A4. Where it runs and storage

- **The producer stays model-free.** A new worker, `SERVICE=work-groups-labeller`, runs on its own default-off flag
  `WORK_GROUPS_LABELLER_ENABLED` and the control `work_group_labels`. It needs both global and workspace rows, in
  addition to `work_groups`, and it is independent of option 3's `work_group_semantic_suggestions` control.
  - It reads the latest published snapshot (exact groups and semantic groups), computes the variants, calls the
    model and writes labels.
  - At the next publish, the producer attaches matching labels to the frozen snapshot, so every page of a snapshot
    shows the same text and reads never call the model.
- **Migration** (after H3a, with a guarded `.down.sql`):
  - Tables, each keyed first by `org_id, workspace_id`, with RLS on and `REVOKE ALL`:
    - `work_group_labels`: PK `(org, ws, group_id, audience_hash)`, holding the audience, input sessions,
      fingerprint, title, summary, model, prompt and schema versions, generation time, `expires_at`, and the scrub
      ruleset and version.
    - `work_group_label_attempts`: day, variant, fingerprint, outcome, input and output tokens, model and response
      id. It drives the caps and the audit, and is retained for 30 days.
    - `work_group_snapshot_labels`: FK to `work_group_snapshots ON DELETE CASCADE`.
  - Writers and readers:
    - Definer functions callable by `service_role` only: `work_group_label_inputs_v1` (tenant-asserted, refuses
      unscrubbed summaries), `work_group_labels_write_v1` and `work_group_labels_for_v1`.
    - Labels are attached inside one owner transaction, `work_groups_publish_v2`, which writes the exact groups
      through the v1 tables, option 3's semantic snapshot rows (option 3's tables) and the snapshot labels. Either
      the whole authorized-audience workspace page is published or none of it is. HoopDb/migration owners own the
      definer function, transaction boundary, database invariants and migration lifecycle. Work Groups owns the
      semantic/lineage validation contract; this lane owns the label validation contract; reader owners own the
      projection. Semantic rows and label rows are not independently committed.
    - `work_groups_page_v2` is callable by `bulls96_read_api` only.
  - Controls: the controls CHECK and the `session_intel_controls_v1` feature list gain `work_group_labels`.
  - Untouched: `work_groups_page_v1`, `work_groups_publish_v1` and the v1 tables. Because v2 data lives beside the
    v1 tables, never in `body`, v1 output stays byte-identical.
- **Rollback.** Turn the flag off and remove the control rows; v2 requests then get `param_contract` and fall back
  to v1. The `.down.sql` drops the label tables and functions and restores the controls CHECK and function. v1
  snapshots are unaffected, and pg-proof covers the rollback chain.

### A5. Cost estimate

The figures for what exists today are about 2.9k–5.1k distinct sessions per day per kind across about 218 orgs.
These assumptions are unmeasured; the shadow phase measures them.

| Symbol | Assumption |
|---|---|
| S | 2,900–5,100 sessions/day |
| f | 0.2–0.4: fraction of sessions in an exact group of two or more |
| m | 3: mean members per group |
| G = S·f/m | 190–680 active exact groups/day, plus at most 5 semantic groups per workspace per day (option 3's bound) once that is enabled |
| v | 1.2: audience variants per group |
| r | 3: regenerations per variant per day; the hard limit is 12 |

**Calls/day = G·v·r ≈ 690–2,450 today (exact groups only).** Linear projection:

| Volume | 9x | 15x | 25x |
|---|---|---|---|
| Calls/day | 6.2k–22k | 10.4k–37k | 17k–61k |

**Tokens per call.**

- Input: T_in = about 700 overhead (system prompt and schema; a cacheable prefix, T_c) + N × (≤ 256 summary,
  since 512 code points is well under 256 tokens, + about 20 key/role), with N ≤ 12. That is about 1.5k at N = 3,
  and at most about 4.0k.
- Output: T_out ≤ 16 (title) + 150 (summary) + about 40 (JSON and fingerprint echo), so about 200, hard-capped at
  256.

Today's high end is about 3.7M input and 0.5M output tokens per day. At 25x it is about 92M input and 12M output.

**Cost/day = calls × [(T_in − T_c)·p_in + T_c·p_cached + T_out·p_out]**, where the p values are the chosen model's
per-token prices, a parameter of this design.

**Caps (default off; an over-cap call gives `labelFallback: budget`):**

| Scope | Cap |
|---|---|
| Per variant | 30-minute minimum interval and 12 per day |
| `WORK_GROUP_LABELS_WORKSPACE_DAILY_CAP` | 300 |
| `WORK_GROUP_LABELS_ORG_DAILY_CAP` | 1,500 |
| `WORK_GROUP_LABELS_GLOBAL_DAILY_CAP` | 3,000 |
| Semantic-group label calls | Also count against option 3's 5 per workspace per day |

The global cap covers today's high estimate with headroom. At 9x it binds on purpose: raising it is a spend
decision. The hard ceiling is 3,000 × (4,000 + 256), about 12.8M tokens per day.

Before a label request leaves the process, the worker atomically reserves its worst-case call count, input tokens,
output tokens and currency against the workspace, organization and global daily ceilings using the request-local
approved model alias and price sheet. Two workers racing for the last unit cannot both submit. A timeout, lost
acknowledgement or otherwise unknown provider outcome remains reserved and charged at the worst case until an
authoritative provider/idempotency readback settles it; it is not retried merely because the response was lost.
This label reservation is separate from option 3's embedding reservation, although both count toward the same
approved workspace currency ceiling. A refused label reservation leaves fixed membership publishable with label
keys absent.

## Part B: semantic grouping interface (membership owned by option 3)

This part defines only the interface. The candidate algorithm, confidence scoring and calibration, display
thresholds, lineage, semantic storage and semantic visibility reduction are all option 3's.

- **Kind:** `"semantic"`. It is a new enum value, so v1 strict parsers fail closed. The reserved v1 value
  `"suggested"` is not used by v2 and stays unemitted. Clients render semantic groups in a distinct Suggested
  section.
- **Id:** `wg_semantic_<opaque>`, assigned from option 3's persisted lineage. It never derives from title, summary,
  model output or non-anchor membership, so regenerating a label never changes it.
- **Membership fields:**
  - Each semantic member carries `membershipOrigin: "semantic"` and `confidence: {score: 0..1, version}`. The
    score is bounded presentation metadata, not a probability or authority, and option 3's scoring version defines
    its thresholds.
  - Each exact v2 member carries `membershipOrigin: "spawn" | "task_title"` and no confidence.
  - A semantic group carries `confidence: {score, version}` (option 3: the minimum member score, capped by
    cohesion) and `freshness: {through, generatedAt, expiresAt}`. Membership freshness is separate from label
    freshness (`generation`).
- **Evidence without fabricated event ids.** Semantic `evidence` and `membershipEvidence` use a v2-only item:
  `{kind: "recorded_summary", session, summaryVersion, summarySha256, candidateFingerprint}`. Here
  `summaryVersion` is `short_summary_generated_at` and `candidateFingerprint` is option 3's digest of its ordered,
  versioned, scrubbed inputs and configuration. The visibility filter applies to `session` exactly as it does for
  v1 evidence. Exact groups keep v1 event evidence. Generated text carries no evidence.
- **Exact-only fields** on a semantic group are present and empty or unknown where the v2 semantic variant requires
  them: `ownerSessions: []`, `edges: []`, `decisions: []`, `pullRequests: []`, outcome `unknown`, state `unknown`,
  and member role `unknown`. The legacy v1 `summary` key is absent, never null; model text appears only in the
  optional v2 `generatedSummary` key.
- **Visibility is all-or-nothing for semantic groups.** If any member or summary-evidence reference is not visible
  under the current authorization revision, `page_v2` omits the complete semantic group and all title, summary,
  score, count, freshness and lineage-derived fields. It never filters a member or recomputes a smaller semantic
  projection. Exact groups retain their existing v1 visibility behavior.
- **Handoff into one snapshot.** Option 3 publishes accepted semantic groups into its own snapshot-scoped rows
  inside the same `work_groups_publish_v2` transaction. `page_v2` merges them with the exact groups in one id-ordered
  page and cursor. HoopDb/migration owners own this one atomic definer transaction; Work Groups and the labeller own
  their respective validation inputs, not separate commit points. `page_v1` never reads semantic or label rows.
- **Option 3 to labeller.** The labeller consumes any published group through this contract:

  ```ts
  interface LabelRequest {                 // built by the labeller from a published snapshot
    orgId: string; workspaceId: string;    // partition only; never sent to the model
    groupId: string;                       // from v1 producer or option-3 lineage; never from text
    kind: "explicit" | "semantic";
    candidateFingerprint: string | null;   // option 3's, semantic only
    audience: { source: string; sessionId: string }[];  // one visible set A(u), fixed
    inputs: { source: string; sessionId: string;   // local only; the provider sees a fresh alias instead
              role: "owner" | "contributor" | "unknown";
              summary: { text: string; version: string; sha256: string; scrubRuleset: string; scrubVersion: number } }[]; // 1..12
    inputsFingerprint: string;             // A2 definition
  }
  type LabelResult =
    | { status: "labelled"; groupId: string; audienceHash: string; title: string; summary: string;
        generation: { model: string; promptVersion: string; schemaVersion: string; inputsFingerprint: string;
                      inputMemberCount: number; generatedAt: string; expiresAt: string } }
    | { status: "unlabelled"; groupId: string; audienceHash: string; inputsFingerprint: string;
        reason: "labels_off" | "budget" | "model_failed" | "unsafe_output" | "inputs_unavailable" | "presend_stale" };
  ```

  This is the boundary as written for the design. The provider-facing half is code: `buildLabelRequest`,
  `validateLabelOutput` and `submitLabelRequest` in `src/shared/work-groups/label-request.ts`. The local fence
  (`labelFenceSchema`) is never part of the body.

  **Failure modes.** Any `unlabelled` result, or a labeller that is disabled, absent or down, leaves the group
  exactly as option 3 or the v1 producer published it, with the optional label keys absent. A semantic group stays
  valid without a title. The labeller cannot cause a group to be dropped, delayed or changed.

## C. Reconciliation with option 3 (`a3801654`, tree `c9f8090e`)

| Topic | Resolution |
|---|---|
| Kind | Shared value `"semantic"`. `"suggested"` stays reserved and unemitted. |
| Evidence | `recorded_summary` items with no event id for semantic groups. Generated text has no evidence. |
| Title and summary shape | Flat optional non-null keys (`title`, `titleSource`, `generatedSummary`, `generation`), replacing option 3's illustrative nested `title`/`summary` objects. The reason: v1 `summary` is a string, and changing its type would break additivity. A semantic group omits the legacy `summary` key rather than setting it null. Origins are `model \| task_title \| spawn_root`, and no `title` means none. |
| Confidence | `{score, version}` on semantic groups and members, with option 3's semantics. |
| Freshness | Option 3's `{through, generatedAt, expiresAt}` on semantic groups; `generation.{generatedAt, expiresAt, state}` for labels. Same field names, separate lifecycles. |
| Fingerprints | `candidateFingerprint` (option 3) is nested inside label `inputsFingerprint` (A2). The model echoes it. |
| Boundary | Option 3 owns candidates, membership, confidence, ids and lineage. The labeller takes a fixed set and returns title and summary only. Its failure means the keys are absent. |
| Membership origin | Closed member enum `semantic \| spawn \| task_title`. Semantic members must be `semantic`; exact members use the origin their evidence proves. |
| Summary cap | 512 code points on both sides. |
| Shared fixture | (d) and (e) follow option 3's pinned end-to-end fixture: different task titles produce one semantic group consumed unchanged by the shared reader, then a reduced-visibility/revoked view omits the whole group. Label keys are optional on the full view and absent with the omitted group. |
| Hidden-member leak through labels | Removed the `visibility` fallback reason, because it would reveal that a wider audience exists. An exact-group mismatched audience reads as `pending`; a partial semantic group is omitted entirely. |
| Atomic publisher ownership | HoopDb/migration owners own `work_groups_publish_v2`, its definer boundary, invariants and migration. Work Groups owns semantic/lineage validation inputs; this lane owns label validation inputs; reader owners own projection. There is one transaction and no separately committed semantic/label part. |
| Partial semantic visibility | Omit the whole semantic group and every derived field. Never filter or recompute it. Exact-group visibility remains unchanged. |

## Schema (phase 1: source only, not wired)

The schema is code. `src/shared/work-groups/v2.ts` is authoritative; this section only summarises it. Nothing reads
it yet: no route, reader, producer or migration.

- `WORK_GROUPS_CONTRACT_V2 = "session-intel-work-groups/2"`. The page is the v1 page plus `labels: {state}`, with a
  `contract` literal.
- `exactWorkGroupV2Schema` is the v1 group with `kind: "explicit"`, plus the optional non-null label keys and an
  optional member `membershipOrigin: spawn | task_title`, which must match that member's evidence kind. A v1 exact
  group therefore parses unchanged.
- `semanticWorkGroupV2Schema`:
  - `kind: "semantic"`, id `wg_semantic_*`, and no legacy `summary` key.
  - 2 to 12 members, each with `membershipOrigin: "semantic"`, `confidence: {score, version}` and its own
    `recorded_summary` evidence.
  - Group `confidence` and `freshness`. Empty owner, edges, decisions and PRs, and an unknown outcome.
  - `titleSource` may only be `model`. `memberCount` must equal the number of members (served whole).
- Page refinement: `title` and `titleSource` travel together; `generation` is present exactly when model text is;
  `labelFallback` appears only without model text; and the summary must not start with the title.
- `workGroupsClientPageSchema` discriminates on `contract` and accepts either v1 or v2.
- `src/shared/work-groups/index.ts` (v1) is untouched.

## Fixtures (phase 1, `src/shared/work-groups/fixtures/`, synthetic ids only)

All of them are tested in `src/shared/work-groups/__tests__/contract-v2.test.ts`. Page fixtures are the exact
canonical JSON a v2 reader would return: two-space indent and a trailing newline. Label keys are absent unless a
fixture is specifically a labelled one, and fallback text never equals generated text.

| File | Case |
|---|---|
| `v2-a-exact-labelled.json` | (a) A spawn group with a distinct model title and summary, full audience. |
| `v2-b-old-server-fallback.json` | (b) `?contract=2` gets `501` `param_contract` from today's route; the retry decodes v1 `page-one.json`. The test runs the real route. |
| `v2-c-revoked-member.json` | (c) Same group id as (a). The viewer lost `session-helper`: the full-audience label is not served. The title is the deterministic `spawn_root` with `labelFallback: pending`, and no trace of the hidden session remains. |
| `v2-d-semantic-inputs.json` | Option 3 producer inputs. `session-a` and `session-b` have different task titles; `session-c` and `session-d` share one; `session-e` stays ungrouped. |
| `v2-d-semantic-shared.json` | (d) The canonical generated snapshot for that case: one exact task-title group and one semantic group, labeller off, **no label keys**. |
| `v2-d-semantic-labelled.json` | The same snapshot with the labeller on. Only the semantic group gains model text, and its id and membership are byte-identical. |
| `v2-e-semantic-reduced-visibility.json` | (e) The same snapshot for a viewer without `session-b`. The whole semantic group is omitted, and the exact group is byte-identical. |
| `v2-f-label-provider-request.json` | (f) The local fence and inputs, plus the exact serialized provider body: allowlisted keys only, no tenant, session or fence values, fresh aliases. |
| `v2-g-label-alias-echo.json` | (g) Outputs echoing a valid supplied alias in the title or summary are refused (`unsafe_output`). The semantic group stays unlabelled. |
| `v2-h-presend-stale.json` | (h) Each fence change during the admission wait (revocation, erase, controls, summary, model alias, candidate generation) sends nothing. |

## Phase 2 implementation (source only, review branch `review/pipeline-3-work-groups-v2-impl`)

Nothing here is applied, enabled, deployed or spent. Every new path is default off.

- **Migration** `supabase/migrations/20261208013000_work_group_labels_v2.sql`, rollback
  `supabase/rollbacks/20261208013000_work_group_labels_v2.down.sql`. The slot sorts after the H3a pair
  (20261208011000/012000, still on `review/overlap-driver-h3a-work-groups-backfill-r3`); it does not depend on them.
  It adds control feature `work_group_labels`; tables `work_group_labels`, `work_group_label_reservations`,
  `work_group_snapshot_labels`, `work_group_snapshot_semantic_groups` and `_members` (RLS on, no grantee); service_role
  functions `work_group_label_inputs_v1`, `_fence_v1`, `_reserve_v1`, `_settle_v1`, `work_group_labels_write_v1` and
  `work_groups_publish_v2`; the bulls96_read_api reader `work_groups_page_v2`; and owner-only erase functions with
  triggers. `publish_v1`, `page_v1` and the v1 tables are untouched; publish_v2 and page_v2 wrap them. The down refuses
  while any reservation is `reserved` or `unknown`, then restores the exact 20261206210000 controls reader.
- **Ownership in code.** The migration header records the agreed split: HoopDb/migration owners own `publish_v2` and
  its single transaction; option 3 owns semantic validation inputs; this lane owns label validation and serving. The
  semantic tables here hold only the published, snapshot-scoped projection; option 3's lineage, cache and their
  erasure are not in this migration.
- **Serving rule as built.** A group with no label row in its snapshot carries no label keys (fixture d). A group with
  label rows but none matching the viewer's exact visible audience gets the deterministic fallback and
  `labelFallback: pending` (fixture c). A matched failure row serves its reason (`unsafe_output`, `model_failed`,
  `budget`, `inputs_unavailable`). A semantic group is served only when every member is visible, never filtered.
  `page_v2` also names each exact member's `membershipOrigin` from its evidence, matching the fixtures byte for byte.
- **Route.** `READ_API_WORK_GROUPS_V2_ENABLED` (default off) on the existing route. Off, `contract` stays the old 501
  `param_contract`. On, only a single exact `contract=2` is served, with `wg2.` cursors that never cross contracts.
- **Labeller.** `SERVICE=work-groups-labeller`, `WORK_GROUPS_LABELLER_ENABLED` (default off), a reviewed closed alias
  map (`WORK_GROUP_LABELS_MODEL_ALIASES`) with no model id in code, an injectable transport (tests use a fake only), an
  atomic worst-case reservation held and charged until settled, the final fence re-read immediately before the send,
  strict output validation with alias-echo refusal, and the existing scrubber (discard on any change). The producer
  attaches labels only with `WORK_GROUPS_PRODUCER_PUBLISH_V2` (default off).
- **Erase hook.** No other lane's function is edited. Triggers `work_group_labels_erase_session` (session_directory:
  delete, tombstone, cleared short summary) and `work_group_labels_erase_user` (session_directory_users: delete) call
  `sessions.work_group_labels_erase_session_v1` inside the erasing transaction, the same events the existing
  `work_groups_erase_directory_v1` triggers use. The owned erase paths that fire them are the self-host session erase
  (20261105043910 through 20261105057030), the operator session erase (20261105050000) and the operator user erase
  (20261105058010). Their owners must confirm that none of those paths disables row triggers; any path that does
  must call `work_group_labels_erase_session_v1(org, workspace, source, session)` itself.

### Phase 2 review fixes (layered-sessions-pipeline and work-groups-lead holds on `c325bc6f`)

- **Write-time fence.** `work_group_labels_write_v1` takes the workspace key that
  `work_group_labels_erase_session_v1` takes, share-locks the audience's directory and membership rows without
  waiting (an erase or revoke in flight refuses the write), and re-verifies the captured fence (`memberState`: each
  member live, same viewers, same summary version) plus the snapshot fence (the group, with the whole audience, in
  the newest snapshot). Any difference writes nothing; a settled call stays charged. A late valid response after an
  erase or revoke therefore recreates no label, frozen label or semantic row.
- **Serving rule, revised.** A label is derived from the viewer's own visible audience alone. With labels on, a group
  without model text for that audience gets the deterministic fallback and a reason (`pending` when no row exists for
  the audience); whether another audience has a row is not observable. Fixture `v2-d-semantic-labelled.json`'s exact
  group now carries that fallback (`task_title`, `pending`); (a) to (e) are unchanged.
- **Cursor revision.** `page_v2` binds the revision to every semantic group the viewer may see in the snapshot,
  independent of the cursor and page size, so page 2 of an unchanged traversal validates and a revocation or expiry
  invalidates it.
- **Semantic input refused.** `work_groups_publish_v2` refuses NULL, non-array and non-empty semantic input (`0A000`)
  for every caller, the owner included, before the v1 publication or any derived write; the empty path publishes v1
  plus eligible frozen labels. There is no non-empty semantic publisher in this migration (the earlier owner-only
  helper was removed after the HoopDb ownership review, 256369910376235008, which accepted the empty-semantic path
  and the one-transaction composition). A later option-3 migration adds the non-empty publisher with its own control,
  same-key live-membership, evidence and erase-generation validation, and erase/revoke-before-publish refusal tests.
  Until then, tests seed semantic snapshot rows as explicit synthetic test data (`seedSyntheticSemanticRowsForTest`).
- **Spend.** Only a provider-documented pre-acceptance refusal (400/401/403/404/422 with the provider's error object)
  releases; 409, 429, any other status, a timeout (`WORK_GROUP_LABELS_REQUEST_TIMEOUT_SECONDS`, default 30), a lost
  acknowledgement or an unreadable body is `unknown` and stays charged. Each send persists the provider's handle
  (`provider_ref`). `work_group_label_reconcile_v1` turns interrupted `reserved` rows into `unknown`;
  `work_group_label_unknowns_v1` plus a transport readback may settle an unknown only as completed. Nothing releases
  an unknown, and the down refuses while one exists.
- **Second round (holds on `fa4fdf7e`).**
  - *Erase invariant.* Every writer of derived rows (the label writer and the publisher) and every label erasure
    upsert a per-workspace generation row (`work_group_label_generations`) under the shared key. An erasing
    transaction whose REPEATABLE READ or SERIALIZABLE snapshot predates a committed derived write cannot update that
    row: PostgreSQL raises 40001, the whole erase rolls back, and its retry in a fresh transaction deletes the rows.
    Under READ COMMITTED every statement after the key sees all committed writes. So a committed erase implies that no
    label, frozen label or semantic snapshot row naming the session remains; PG 15/16/17 tests prove it from a fresh
    connection with no later write. Erase paths that run REPEATABLE READ must retry on 40001.
  - *Control fence.* Label rows and frozen copies carry the labels-control generation (a digest of both governing
    control rows including their row versions). The writer refuses a changed or off generation; publish attaches and
    `page_v2` serves only rows of the current generation, so a disable during the call, a late response, a re-enable
    and a republish never derive a row.
  - *Control lock (hold on `55699c49`).* The writer share-locks the four governing control rows (global and workspace,
    both features) before comparing the control generation and holds them to commit. A control change in flight makes
    the write wait and then refuse; a change committed after a REPEATABLE READ writer's snapshot fails the locking read
    (caught as a refusal); a change attempted after the check waits for the label to commit, and that row belongs to
    the old generation, which is never attached or served.
  - *Transport.* Redirects are never followed (`redirect: "manual"`); any 3xx is unknown and charged, and no request
    reaches a second origin. Only an entry in the closed, reviewed `PROVIDER_PRE_ACCEPTANCE` table may release a 4xx;
    the table is empty, so every post-send non-success is unknown and charged.
  - *Gates.* Activation, and the rollback of a database holding unknown reservations, stay gated until a real
    authoritative reconciliation path (provider readback or a tested operator procedure) exists and is tested.
- **Not yet.** Reintegration onto landed H3a (registries regenerated, 011/012 then 013, down/up, pre-013 catalog,
  reader, ACL and readiness parity) is the next step after this round. `publish_v2` ownership still needs the
  HoopDb/migration owners' firsthand acceptance; the SQL comment only records the agreed split.

## Rollout, gates and owners

1. **Contract and fixtures** (source only, in this branch). The v2 zod and the label request boundary land in
   `src/shared/work-groups/`, with fixtures (a) to (h) and contract tests.
   The route is not wired. Desktop builds "By thread" against v1 plus the v2 fixtures.
2. **Schema and reader dark.** The migration, `page_v2` and `?contract=2` sit behind
   `READ_API_WORK_GROUPS_V2_ENABLED` (default off), with deterministic titles only.
3. **Labeller dark/shadow.** On internal workspaces only, labels are written but not served (`labels.state: off`).
   The shadow phase measures f, m, v, r, the token counts, the share of `unsafe_output`, and human ratings of
   titles.
4. **Beta.** `work_group_labels` control rows go on for the chosen workspaces, and desktop shows "By thread" as beta.
5. **Default-on.** A global row, with per-workspace opt-out. Option 3 follows its own canary-only rollout.

Gates at each step:

- The review round (adversarial and context fleets) and the trusted CI flow (`full`: contracts, migrations and
  shared code).
- pg-proof on PostgreSQL 15, 16 and 17, including the rollback chain, and the hosted gates.
- Guarded schema release.
- Khaliq's separate explicit OK for each of: applying the migration, deploying, model provider and spend with the
  caps, and choosing the beta workspaces.

Owners:

| Area | Owner |
|---|---|
| Contract v2, labeller, label tables, `page_v2` label serving, fixtures (a)–(c) | pipeline-3 |
| Semantic membership, ids, lineage, confidence, freshness and the membership in fixtures (d) and (e) | work-groups-lead (option 3) |
| `publish_v2`, erasure hooks | HoopDb/migration owners |
| UI, negotiation and fixture consumption | desktop team |
| Review and landing | layered-sessions-pipeline |

## Open questions for Khaliq

1. Model, provider terms and budget: is the session-brief model (`gpt-5.6-luna`, `src/session-brief/config.ts:12`)
   acceptable, under a no-training, no-retention provider mode, with caps of 300 per workspace, 1,500 per org and
   3,000 global calls per day?
2. Which workspaces go into beta?
3. Is it acceptable that a group spanning several users shows a model title only to viewers whose visible set has a
   variant (at most 4)? The alternative is per-viewer generation at about v× the cost.
4. Option 3's question, recorded here for completeness: may relayhistory-cloud brief embeddings
   (`vendor/relayhistory-cloud/migrations/0048_session_brief_search.sql:24`) be used?

## Author adversarial pass

- **Tenant and visibility.** Inputs come from tenant-asserted definer readers (the pattern at `producer.ts:149`).
  An exact-group variant's inputs are a subset of one user-visible audience, and a variant is served only when its
  audience equals the viewer's current visible set. A semantic group and its one complete-audience label are omitted
  on any member/evidence visibility mismatch. Revocation, deletion and partial visibility therefore never surface
  text or membership derived from a hidden session.
  - Fixed in this pass: no fallback reason reveals that hidden members exist (the `visibility` reason was removed).
  - Residual risk: the erase hook is a hard prerequisite.
  - Residual risk: newer summaries of still-visible sessions may be served stale for up to 24 h. This is acceptable
    because the viewer can read those sessions.
- **Boundary.** The labeller has no write path to membership, ids, confidence or evidence. The output schema has no
  membership field. Failure only removes optional keys.
- **Injection.** The output space is two validated, scrubbed and bounded strings plus an echoed fingerprint, with
  no tools, and they are never read back. Worst case is a misleading title, mitigated by the AI-generated label.
- **Cost runaway.** Churn is bounded per variant, per workspace, per org and globally. Retries count. Over-cap
  falls back deterministically.
- **Races.** A label written after a snapshot freezes appears in the next snapshot (120 s). Snapshot labels cascade
  with their snapshot. Publish is one transaction. Cursors bind the contract and the snapshot.
- **Compatibility.** The v1 route, reader, publisher and tables are untouched. v2 data lives beside them. An old
  server rejects `contract=2` through the existing 501 path.
- **Negative tests to require.** Revoked member; deleted member; a label past `expiresAt`; scrub-altered output; a
  mismatched fingerprint echo; a title equal to the summary; an echoed supplied alias; a cap exhausted mid-tick; a
  tenant-mismatched input; a v2 cursor sent to v1; a labeller failure leaving the semantic membership
  byte-identical.

## Author contextual pass

- **Fit to the asks.** This covers Khaliq's option-2 scope. It applies the work-groups-lead boundary correction:
  no confirmer, fixed member set, title and summary only. It covers the work-groups-owner requirements and desktop
  handoff `256322341810991104` (negotiation, text-independent ids, visibility before generation plus revocation,
  provenance in the payload, fixtures).
- **Alignment with option 3.** Kind, membership origin, confidence, freshness, evidence, fingerprint naming,
  legacy-summary absence, atomic publish ownership and all-or-nothing semantic visibility match `a3801654` as
  recorded in section C. The four interface decisions are resolved.
- **Architecture.** The producer stays deterministic. The model lives in a separate default-off worker that copies
  the session-brief and bob-costas patterns. Semantic publication and cursors additionally bind option 3's
  authorized-audience and authorization generation.
- **Repository rules.** No new scrub logic and no production identifiers. Migration, deploy and spend each need
  Khaliq's separate OK.
- **Not covered.** No code ran beyond the docs checks. All numbers in A5 are assumptions until the shadow phase.

## Author passes refreshed after the interface review (5631ac5e)

Adversarial: the cherry-picked review changes one file, this doc, and makes it stricter, not looser. A semantic
group now exposes nothing to a viewer who cannot see its complete member set (whole group omitted, never
recomputed), which removes the last way a hidden bridge member could shape visible output. The legacy `summary` key
is absent on semantic groups, so no client can mistake model text or null for a v1 deterministic summary. Label
spend is reserved atomically at the worst case before a request leaves the process, and an unknown provider outcome
stays charged rather than retried, so a lost response cannot double spend or let two workers pass the last unit.
The request-local closed model alias removes cross-workspace configuration reuse. Single atomic `publish_v2` owned by
HoopDb/migration owners removes split-commit states between semantic rows and labels. Nothing here authorises spend,
a migration or activation.

Contextual: the boundary matches Khaliq's split exactly: option 3 (work-groups-lead) owns candidate formation,
membership, confidence, lineage ids, visibility isolation and erasure; this design owns only optional title and
summary on a fixed accepted set, with no membership authority. Exact groups and the v1 route are unchanged. The
three desktop fixtures (distinct title and summary, old-server fallback, revoked member) and option 3's shared
fixture are the phase-1 contract tests; they move into `src/shared/work-groups/fixtures/` only after this pin is
accepted.
