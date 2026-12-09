# Work groups v2: generated titles and summaries, and the semantic grouping interface (design, DRAFT)

Status: design only. Nothing here is wired, migrated, deployed or enabled. Owner: pipeline-3 (pipeline side).
Desktop input: handoff `256322341810991104` (via layered-sessions-pipeline). Scope decision (Khaliq, relayed by
sessionspipelinegrok, 2026-12-09 07:33Z): this lane builds **option 2 only**: a model-generated group title and
summary, built from members' scrubbed short summaries, as additive optional fields in contract
`session-intel-work-groups/2`. Model use is capped and off by default per workspace. **Option 3, semantic
("suggested") grouping that creates new membership, belongs to a separate agent.** Part B below defines only the
interface that agent fills in.

## 0. What exists today (v1)

- Contract `session-intel-work-groups/1` (`src/shared/work-groups/index.ts:3`). A group has a stable `id`,
  `kind: explicit|suggested` (`:40`), `evidence`, `summary: string|null` (`:42`), members with role and
  `membershipEvidence` (`:19-29`), edges, outcome, decisions and PRs. It has **no title field**.
- Producer (`src/work-groups-producer/producer.ts`) is deterministic and makes no model calls. It builds two kinds
  of group. The first is a clean spawn arborescence backed by `tool_use` evidence (`:256-340`), with id
  `wg_explicit_spawn_<sha256(source, rootEventId)>` (`:209-210`) and `summary: null` (`:325`). The second is an
  identical latest task title shared by two or more sessions (`:350-397`), with id
  `wg_explicit_task_<sha256(title)>` (`:211-212`) and `summary` set to the title (`:385`). It runs every 120 s
  (`config.ts:6`). It is gated by `WORK_GROUPS_PRODUCER_ENABLED` and the `work_groups` control (`producer.ts:442`),
  which needs both a global row and a workspace row (`supabase/migrations/20261206210000_work_groups.sql:25-43`).
- Storage. `work_groups.body` keeps every non-array group key (`20261206210000:284-288`). A snapshot expires after
  1 h (`:281`). Writers run as `service_role` and the reader as `bulls96_read_api` (`:586-589`).
- Reader `sessions.work_groups_page_v1` (`work-groups.ts:18`) filters by the **current viewer** through
  `session_directory_users` before anything is counted (`20261206210000:380-390`). It drops members with no
  visible evidence (`:420`) and counts only visible members (`:479`). `session_directory_users` lists the users who
  took part in each session (`20261030010000_session_directory.sql:61-72`), so visibility is per user and per
  session, not per workspace.
- Route `GET /v1/session-intel/work-groups` is behind `READ_API_WORK_GROUPS_ENABLED` (`app.ts:2489`). It rejects
  any unknown query parameter with `501 unsupported_by_backend`, reason `param_<name>` (`app.ts:2495`, `:582-583`).
  The cursor binding includes the contract (`index.ts:94-104`).
- Inputs available. `session_directory.short_summary` is at most 1,000 characters, scrubbed, and must carry scrub
  provenance (`20261030020000_session_directory_short_summary.sql` header and `:185-187`). The directory also
  holds `title` and `task_title` (`20261030010000:19-20`). The model transport is the OpenAI-compatible Responses
  API (`src/session-brief/engine/transport.ts:37`). Daily caps follow the `BOB_COSTAS_*_DAILY_CAP` pattern
  (`src/bob-costas/model-summarizer.ts:17-19,113-115`).
- H3a (`20261208011000` catch-up, `20261208012000` activation) is not on `main`. It is on
  `review/overlap-driver-h3a-work-groups-backfill-r3`. The migration in this design takes the slot after it, and
  the registry assigns the number.

## Part A: generated title and summary (this lane)

### A1. Contract v2 (additive)

v2 = the v1 payload plus optional fields. Every v1 key keeps its v1 meaning. In particular `summary` stays the
deterministic v1 value: the task title for task-title groups, null for spawn groups. Group ids, evidence, members,
edges and the v1 route are **unchanged**.

| Field (group) | Meaning |
|---|---|
| `title: string(1..80) \| null` | Display name, e.g. "AWS migration". |
| `titleSource: model \| task_title \| spawn_root \| none` | Where the title came from. `task_title` is the shared task title. `spawn_root` is the owner session's task title. |
| `generatedSummary: {text(1..600), source:"model"} \| null` | Model summary. It must differ from `title`. |
| `generation: {model, promptVersion, schemaVersion, inputsFingerprint, generatedAt, staleAfter, state: fresh\|stale, inputMemberCount} \| null` | Provenance. Present if and only if model text is served. |
| `fallbackReason: labels_off \| pending \| model_failed \| unsafe_output \| budget \| stale \| visibility \| inputs_unavailable \| null` | Why no model text is served. |

Page level: snapshot freshness is already exposed (`asOf`, `sourceCoverage`). v2 adds
`labels: {state: on|off}` so a client can tell "feature off" apart from "not generated yet".

**Titles and summaries are display metadata only.** Nothing reads them back for membership, ids, permissions,
ordering or evidence. Group ids never derive from generated text.

**Version negotiation.** The client calls the same route with `?contract=2`. An old server, or a server with v2
switched off, answers exactly as it does today: `501`, reason `param_contract`. The client then retries without the
parameter and parses v1 (fixture B). A v2 cursor uses binding contract `session-intel-work-groups/2` and a `wg2.`
prefix, so a cursor never crosses versions (`work-groups.ts:221` gives `stale`). Without the parameter the server
serves v1 permanently. There is no silent upgrade.

**Deterministic fallback.** The model is off, failed, over budget, produced unsafe output, or has stale inputs.
Each case gives `titleSource` = `task_title` for a task-title group (the shared title) or `spawn_root` for a spawn
group (the owner's task title), provided the viewer can see the session it came from. Otherwise it gives `none`
with a null title, `generatedSummary: null` and `generation: null`. **The fallback never changes membership, ids,
kind or evidence.** Until Khaliq approves rollout, desktop builds against v1 as follows: the title is `summary`,
else the owner session's task title from its own directory data, else a fixed neutral placeholder. The client never
guesses a title from content.

### A2. Generation

- **Unit of work:** one *(group, audience)* variant. The labeller does not care about the group kind. It reads only
  `id`, `kind` (as a hint string) and the members.
- **Audience and visibility before generation.** Visibility is per user and per session, so one title for the whole
  group can leak a session that some viewer cannot see. For each group, the labeller lists the distinct sets
  *V(u) = members visible to user u*, taken over the users who can see at least one member. It generates at most
  4 variants per group, largest audience first. **Each variant's inputs are exactly V(u).** Others get
  `fallbackReason: visibility`.
- **Serving rule (read time, current grants).** `page_v2` serves a variant only if its `input_sessions` set
  **equals** the viewer's currently visible member set for that group, computed in the same `visible_sessions` CTE
  that v1 uses. Being a subset of the visible set is the safety property. Equality is the freshness property.
  Revocation and deletion therefore take effect at once: the sets stop matching, so the viewer gets the fallback
  (fixture C). Nothing needs to be regenerated first.
- **Erasure.** Generated text is derived data. Session erase and user erase must delete every label and snapshot
  label whose `input_sessions` contains the erased session, in the same transaction. This needs a hook in the erase
  functions, owned by the erase owners. Labels stay off until that hook lands.
- **Inputs (scrubbed only).** For each visible member, up to 12 (the owner first, then the most recent): role,
  `task_title`, and `short_summary` only if its scrub provenance is present. No transcripts, long summaries, session
  ids, user ids, org or workspace ids, emails or file contents. Members are labelled `m1..mN`.
- **Fingerprint.** `inputsFingerprint = sha256(canonical JSON {model, promptVersion, schemaVersion, members: sorted
  [{source, sessionId, role, sha256(task_title), sha256(short_summary)}]})`. The producer recomputes it from
  hashes that the SQL reader returns, so the producer never sees summary text. The same fingerprint reuses the
  stored label, which makes it a cache and keeps outputs reproducible.
- **One call per variant per regeneration.** One Responses call with `max_output_tokens: 256` and no tools. One
  retry on transport failure only, and the retry counts against the caps. A variant is regenerated only when its
  fingerprint changes, after inputs have been quiet for 10 minutes, at least 30 minutes after its last call, and at
  most 12 times per day.
- **Freshness.** `staleAfter = generatedAt + 24 h`. Suppose the fingerprint changes (same visible members, newer
  summaries) and the new call has not yet succeeded. The old text is served with `state: stale` until `staleAfter`,
  then the fallback (`stale`) is served. Target: a changed group is titled within 15 minutes at p95 after it goes
  quiet. The deterministic snapshot cadence stays at 120 s.

### A3. Injection-safe structured output

- Session text is untrusted. The system prompt is fixed and versioned. Member inputs go in one user message as a
  JSON array marked as data. The output can affect only two display strings for one group of one tenant.
- Responses `text.format` is a strict JSON schema `{title: string ≤80, summary: string ≤600}` with no other keys.
- Validation (zod) runs before storing. It rejects any of the following: control characters, URLs, markdown or HTML
  links, an `m<N>` reference, a title shorter than 3 characters, a summary shorter than 20 characters, or a
  normalised title equal to or a prefix of the normalised summary. The title and summary must be distinct.
- Output scrub uses the existing relayscrubber engine at the reader-max ruleset (`readerMaxRuleset`, as in
  `src/session-brief/config.ts`). This design adds no new scrub logic. If the scrubber changes anything, the output
  is discarded (`unsafe_output`) rather than served redacted.
- UI labels the text as AI-generated whenever `titleSource = model`.

### A4. Where it runs and storage

- **The producer stays model-free.** A new worker, `SERVICE=work-groups-labeller`, runs on its own default-off flag
  `WORK_GROUPS_LABELLER_ENABLED` and the new control `work_group_labels`. It needs both global and workspace rows,
  in addition to `work_groups`. It reads the latest snapshot, computes the variants, calls the model and writes
  labels. At publish time the producer attaches each matching label to the frozen snapshot, so every page of a
  snapshot shows the same text and reads never call the model.
- **Migration** (after H3a, with a `.down.sql`):
  - Tables, each `org_id, workspace_id`-scoped, with RLS on and `REVOKE ALL`:
    - `work_group_labels`: PK `(org, ws, group_id, audience_hash)`, holding the input sessions, fingerprint, title,
      summary, model, prompt and schema versions, generation time, `stale_after`, and the scrub ruleset and version.
    - `work_group_label_attempts`: day, variant, fingerprint, outcome, input and output tokens, model and response
      id. It drives the caps and the audit, and is retained for 30 days.
    - `work_group_snapshot_labels`: FK to `work_group_snapshots ON DELETE CASCADE`, so it expires with the snapshot.
  - Writers and readers:
    - Definer functions callable by `service_role` only: `work_group_label_inputs_v1` (tenant-asserted, refuses
      unscrubbed summaries), `work_group_labels_write_v1`, `work_group_labels_for_v1` and
      `work_groups_publish_labels_v1`.
    - `work_groups_page_v2` is callable by `bulls96_read_api` only and applies the serving rule above.
  - Controls: the `session_intel_controls` CHECK and the `session_intel_controls_v1` feature list gain
  `work_group_labels`.
  - Untouched: `work_groups_page_v1`, `work_groups_publish_v1` and the v1 tables. Labels live in their own tables,
    so a v1 body never contains a v2 key.
- **Rollback.** Turn the flags off and remove the control rows; v2 requests then get `param_contract` and fall back
  to v1. The `.down.sql` drops the new tables and functions and restores the controls CHECK and function. v1
  snapshots are unaffected, and pg-proof covers the rollback chain like the existing `rollbacks/` files.

### A5. Cost estimate

The figures for what exists today are about 2.9k–5.1k distinct sessions per day per kind across about 218 orgs.
These assumptions are unmeasured. The shadow phase measures them.

| Symbol | Assumption |
|---|---|
| S | 2,900–5,100 sessions/day |
| f | 0.2–0.4: fraction of sessions in a group of two or more (spawn trees or identical task titles) |
| m | 3: mean members per group |
| G = S·f/m | 190–680 active groups/day (membership or a member summary changed that day) |
| v | 1.2: audience variants per group (most spawn trees belong to one user) |
| r | 3: regenerations per variant per day; the hard limit is 12, set by the 30-minute minimum interval and the daily cap |

**Calls/day = G·v·r ≈ 690–2,450 today.** Linear projection:

| Volume | 9x | 15x | 25x |
|---|---|---|---|
| Calls/day | 6.2k–22k | 10.4k–37k | 17k–61k |

**Tokens per call.**

- Input: T_in = 700 overhead (system prompt and schema; a cacheable prefix, T_c) + N × (≤256 summary + ~40
  metadata), with N ≤ 12. That is about 1.6k at N = 3, and at most 4.25k.
- Output: T_out ≤ 16 (title) + 150 (summary) + ~30 (JSON), so about 200, hard-capped at 256.

Today's high end is about 3.9M input and 0.5M output tokens per day. At 25x it is about 98M input and 12M output.

**Cost/day = calls × [(T_in − T_c)·p_in + T_c·p_cached + T_out·p_out]**, where the p values are the chosen model's
per-token prices, a parameter of this design.

**Caps (default off; an over-cap call falls back with reason `budget`):**

| Scope | Cap |
|---|---|
| Per variant | 30-minute minimum interval and 12 per day |
| `WORK_GROUP_LABELS_WORKSPACE_DAILY_CAP` | 300 |
| `WORK_GROUP_LABELS_ORG_DAILY_CAP` | 1,500 |
| `WORK_GROUP_LABELS_GLOBAL_DAILY_CAP` | 3,000 |

The global cap covers today's high estimate with about 20% headroom. At 9x it binds on purpose: raising it is a
spend decision. The hard ceiling is 3,000 × (4,250 + 256), about 13.5M tokens per day.

## Part B: semantic grouping interface (algorithm owned by the separate semantic agent)

This part defines only the interface. The candidate algorithm, confidence calibration and display thresholds
belong to the semantic agent.

- **Kind.** `"suggested"` is already in the v1 enum (`index.ts:40`) and the storage CHECK (`20261206210000:65`),
  and nothing emits it today. Suggested groups are served on **contract 2 only**. The semantic migration must make
  `page_v1` exclude them, for example with a `min_contract` column on `work_groups` (default 1) and a v1 filter on
  it, so v1 output stays byte-identical.
- **Membership fields (v2, optional on explicit groups, required on suggested ones):** `membershipOrigin:
  spawn|task_title|semantic` and `membershipConfidence: 0..1` on each member, and `confidence: 0..1` on the group.
  Confidence must be a calibrated probability that the member belongs to the group. The semantic agent publishes
  the calibration version and the display threshold. Explicit members embedded in a suggested group keep their
  origin, confidence 1 and their copied evidence. An explicit group is never split, so evidence trees stay intact.
  Semantic members cite at least one event of **their own** session (evidence kind `inference`), because the reader
  drops a member with no visible evidence (`:420`).
- **Ids.** `wg_suggested_<32 hex>`, built from a persisted deterministic anchor. The id never comes from generated
  text or model output, and stays stable when the title or summary is regenerated (labels key on the id). Merge and
  split lineage (an optional `supersedes: id[]`) belongs to the semantic agent. Groups never span an org or a
  workspace.
- **Handoff.** The semantic producer writes rows that the producer composes into the **same** snapshot, through an
  options-object `workGroupsSnapshot(..., { suggested })`. One snapshot per workspace and one reader. Per-viewer
  filtering and evidence rules apply unchanged.
- **Labels.** The labeller treats a suggested group exactly like any other group: same variants, same serving rule,
  same fallback. A suggested group's title never feeds back into its membership. If semantic grouping is off,
  suggested groups are absent.

## Draft schema (not wired)

```ts
import { z } from "zod";
import { workGroupMemberSchema, workGroupSchema, workGroupsPageSchema } from "./index.ts";

export const WORK_GROUPS_CONTRACT_V2 = "session-intel-work-groups/2";
const id = z.string().min(1);
const time = z.iso.datetime();
const unit = z.number().min(0).max(1);
const norm = (s: string) => s.normalize("NFKC").toLowerCase().replace(/\s+/gu, " ").trim();

export const workGroupGenerationSchema = z.strictObject({
  model: id, promptVersion: id, schemaVersion: id,
  inputsFingerprint: z.string().regex(/^sha256:[0-9a-f]{64}$/u),
  generatedAt: time, staleAfter: time, state: z.enum(["fresh", "stale"]),
  inputMemberCount: z.int().positive(),
});
export const workGroupMemberV2Schema = workGroupMemberSchema.extend({
  membershipOrigin: z.enum(["spawn", "task_title", "semantic"]).optional(),
  membershipConfidence: unit.optional(),
});
export const workGroupV2Schema = workGroupSchema.extend({
  title: z.string().min(1).max(80).nullable().optional(),
  titleSource: z.enum(["model", "task_title", "spawn_root", "none"]).optional(),
  generatedSummary: z.strictObject({ text: z.string().min(1).max(600), source: z.literal("model") }).nullable().optional(),
  generation: workGroupGenerationSchema.nullable().optional(),
  fallbackReason: z.enum(["labels_off", "pending", "model_failed", "unsafe_output", "budget", "stale",
    "visibility", "inputs_unavailable"]).nullable().optional(),
  confidence: unit.optional(),
  members: z.array(workGroupMemberV2Schema).min(1),
}).superRefine((g, ctx) => {
  const fail = (message: string) => ctx.addIssue({ code: "custom", message });
  const model = g.titleSource === "model" || !!g.generatedSummary;
  if (model !== !!g.generation) fail("generation is present exactly when model text is served");
  if (g.titleSource === "model" && !g.title) fail("model title missing");
  if (g.titleSource === "none" && g.title != null) fail("none carries no title");
  if (g.title && g.generatedSummary && norm(g.generatedSummary.text).startsWith(norm(g.title)))
    fail("summary must be distinct from title");
  if (g.kind === "suggested" && (g.confidence === undefined ||
      g.members.some(m => !m.membershipOrigin || m.membershipConfidence === undefined)))
    fail("suggested groups carry confidence and member origins");
  if (g.kind === "explicit" && (g.confidence !== undefined || g.members.some(m => m.membershipOrigin === "semantic")))
    fail("explicit groups carry no semantic membership");
});
export const workGroupsPageV2Schema = workGroupsPageSchema.extend({
  contract: z.literal(WORK_GROUPS_CONTRACT_V2),
  labels: z.strictObject({ state: z.enum(["on", "off"]) }),
  groups: z.array(workGroupV2Schema),
});
/** Client parse: a v2 client accepts either contract (old-server fallback). */
export const workGroupsClientPageSchema = z.discriminatedUnion("contract", [workGroupsPageV2Schema, workGroupsPageSchema]);
```

`.extend` must keep `strictObject` strictness. Phase 1 proves that in `contract.test.ts`.

## Fixtures (drafts; phase 1 moves them to `src/shared/work-groups/fixtures/v2-*.json`)

Only the differing keys are shown. Evidence and members follow the v1 fixtures.

**(a) Model title, distinct summary.** In phase 1 a suggested group carries the same fields, plus `confidence` and
member origins.

```json
{ "contract": "session-intel-work-groups/2", "labels": { "state": "on" },
  "groups": [{ "id": "wg_explicit_spawn_0f…", "kind": "explicit", "summary": null,
    "title": "AWS migration", "titleSource": "model",
    "generatedSummary": { "text": "Moving the session pipeline buckets and workers to the new AWS account; bucket policy done, worker cutover in progress.", "source": "model" },
    "generation": { "model": "example-model", "promptVersion": "wg-label/1", "schemaVersion": "wg-label-out/1",
      "inputsFingerprint": "sha256:<64 hex>", "generatedAt": "2000-01-01T00:00:00Z",
      "staleAfter": "2000-01-02T00:00:00Z", "state": "fresh", "inputMemberCount": 3 },
    "fallbackReason": null, "memberCount": 3 }] }
```

**(b) Old-server fallback.** `GET …/work-groups?contract=2` returns `501 {"reason":"param_contract"}`. The client
retries without the parameter and receives an unchanged v1 page, for example
`src/shared/work-groups/fixtures/page-one.json`. It parses with `workGroupsClientPageSchema` and renders the title
as `summary`, else the owner's task title, else the placeholder.

**(c) Revoked membership.** The viewer lost access to contributor B. The stored variant has inputs {A, B}, and the
visible set is {A}, so the sets differ and the model text is withheld:

```json
{ "id": "wg_explicit_spawn_0f…", "kind": "explicit", "summary": null, "memberCount": 1,
  "title": "Migrate storage buckets", "titleSource": "spawn_root",
  "generatedSummary": null, "generation": null, "fallbackReason": "visibility" }
```

The title here is owner A's own task title. If A were also hidden, the group would not be returned, because v1
drops groups with no visible members.

## Rollout, gates and owners

1. **Contract and fixtures.** v2 zod lands in `src/shared/work-groups/` with fixtures and contract tests. The
   route is not wired. Desktop builds "By thread" against v1 plus the v2 fixtures.
2. **Schema and reader dark.** The migration, `page_v2` and the `?contract=2` route sit behind
   `READ_API_WORK_GROUPS_V2_ENABLED` (default off), with deterministic `titleSource` only.
3. **Labeller dark/shadow.** On internal workspaces only, labels are written but not served
   (`labels.state: off`). The shadow phase measures f, m, r, the token counts, the share of `unsafe_output`, and
   human ratings of titles.
4. **Beta.** `work_group_labels` control rows go on for the chosen workspaces, and desktop shows "By thread" as
   beta.
5. **Default-on.** A global row, with per-workspace opt-out.

Gates at each step:

- The review round (adversarial and context fleets) and the trusted CI flow (`full`: contracts, migrations and
  shared code).
- pg-proof on PostgreSQL 15, 16 and 17, including the rollback chain, and the hosted gates.
- Guarded schema release.
- Khaliq's separate explicit OK for each of: applying the migration, deploying the labeller, approving model spend
  and the caps, and choosing the beta workspaces.

Owners:

| Area | Owner |
|---|---|
| Contract, labeller, migration, `page_v2`, fixtures | pipeline-3 |
| Producer composition and the H3a chain | work-groups-lead |
| Suggested grouping (Part B) | the semantic agent |
| UI, negotiation and fixture consumption | desktop team |
| Review and landing | layered-sessions-pipeline |

## Open questions for Khaliq

1. Model and budget: is the session-brief model (`gpt-5.6-luna`, `src/session-brief/config.ts:12`) acceptable,
   and are the caps (300 per workspace, 1,500 per org, 3,000 global calls per day) acceptable?
2. Which workspaces go into beta?
3. May the semantic agent use relayhistory-cloud brief embeddings (`text-embedding-3-small`,
   `vendor/relayhistory-cloud/migrations/0048_session_brief_search.sql:24`) as inputs? They are derived from
   scrubbed brief text, but reading them here needs a new tenant-bound cross-system reader, and they carry the same
   sensitivity as the text.
4. Is it acceptable that a group spanning several users shows a model title only to viewers whose visible set has a
   variant (at most 4)? The alternative is per-viewer generation at about v× the cost.

## Author adversarial pass

- **Tenant and visibility.** Inputs come from tenant-asserted definer readers (the pattern at `producer.ts:149`).
  A variant's inputs are exactly one user-visible set. At read time the inputs must equal the current visible set,
  so revocation, deletion and partial visibility can never surface text derived from a hidden session.
  - Residual risk: the erase hook (A2) is a hard prerequisite.
  - Residual risk: a member summary rewritten into a still-visible session is served stale for up to 24 h. This is
    acceptable because the viewer can read that session anyway.
- **Injection.** The output space is two validated, scrubbed and length-bounded strings with no tools, and they are
  never read back. Worst case is a misleading title, mitigated by the AI-generated label.
- **Cost runaway.** Churn is bounded per variant, per workspace, per org and globally. Retries count. Over-cap falls
  back deterministically.
- **Races.** A label written after a snapshot freezes appears in the next snapshot (120 s). Snapshot labels cascade
  with their snapshot. Cursors bind the contract and the snapshot.
- **Compatibility.** The v1 route, reader, publisher and tables are untouched. An old server rejects
  `contract=2` with the existing 501 path.
- **Missing negative tests to require.** Revoked member; deleted member; a fingerprint mismatch past `staleAfter`;
  scrub-altered output; a title equal to the summary; an `m<N>` reference echoed back; a cap exhausted mid-tick; a
  tenant-mismatched input row; a v2 cursor sent to v1.

## Author contextual pass

- **Fit to the asks.** This covers Khaliq's option-2 scope and defers option 3 to Part B. It covers every
  requirement from the work-groups owner: v1 unchanged, provenance plus fingerprint, a deterministic fallback with no
  relabelling, display-only text, freshness, caps and call accounting, structured output, ACL and rollback. It also
  covers desktop handoff `256322341810991104`: explicit negotiation, ids independent of generated text, visibility
  before generation plus revocation protection, provenance in the payload, and the three fixtures.
- **Architecture.** The producer stays deterministic. The model lives in a separate default-off worker that copies
  the session-brief and bob-costas patterns (transport, caps, scrub). There is one snapshot and one reader per
  workspace.
- **Repository rules.** No new scrub logic and no production identifiers. Migration apply, deploy and spend each
  need Khaliq's separate OK.
- **Not covered.** No code ran beyond the docs checks. All numbers in A5 are assumptions until the shadow phase.
