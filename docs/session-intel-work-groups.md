# Work-group read contract, version 1

Reserved endpoint: `GET /v1/session-intel/work-groups?workspace=<id>[&cursor=<opaque>]`.
The [typed contract](../src/shared/work-groups/index.ts), [JSON Schema](../src/shared/work-groups/work-groups-v1.schema.json)
and [synthetic fixtures](../src/shared/work-groups/fixtures/) specify the reader.
The existing [workspace view](session-intel-workspace-api.md) retains its own contract and null cursor.

The self-host service, hosted Lambda and read Worker register the route behind
`READ_API_WORK_GROUPS_ENABLED=true` (exact string). Off returns the standard 501 envelope with reason
`work_groups_disabled`. A second, route-specific allowlist, `READ_API_WORK_GROUPS_WORKSPACES`, is also required:
unset or blank admits no workspace, `*` admits every workspace, and otherwise it is a comma-separated workspace
list. Both the route-specific list and the shared `READ_API_DIRECTORY_WORKSPACES` canary must admit the workspace.
The route checks both on every page before decoding the cursor or querying SQL. The work-groups list denies
with 501 `work_groups_workspace_not_enabled`. An admitted request returns 404 `work_groups_not_configured`
until both the storage reader and a cursor signing key are present.
The key is secret material: `work_groups_cursor_key` in the read API secret or the
Worker secret binding `READ_API_WORK_GROUPS_CURSOR_KEY`, at least 32 UTF-8 bytes; it is never a stack input or a
committed value. Invalid or authorization-stale cursors return 409; expired cursors return 410.

Set the list with `transcriptStore.sessionReadApi.workGroupsWorkspaces` on AWS or
`work_groups_workspaces` in the hosted Worker deploy workflow. An omitted Worker input preserves
the live list on normal redeploys, and `off` clears it. To carry the list through the workflow's
no-live-read analysis recovery, supply it explicitly.

The producer is `SERVICE=work-groups-producer`, independently off unless
`WORK_GROUPS_PRODUCER_ENABLED=true`. Even then, it requires the effective M3-1 `work_groups` control for each
workspace. The functioning first tier groups two or more sessions whose current, non-null `task_title` declarations
match exactly within a workspace. `sessions.work_groups_task_rows_v1` returns only a complete declaration locator
written atomically with that exact current title by the fenced event writer, together with the directory's agent label and lifecycle
state. Each member cites the original event ID and timestamp; case-different titles and singletons remain ungrouped. The producer also publishes only
complete, singly rooted spawn trees whose relationship reference resolves to one readable projected tool-call event.
Cycles, shared children, ambiguous evidence and truncated reads publish no guessed group. Storage writes go only
through `sessions.work_groups_publish_v1`; the producer never blocks ingest or the read path. The source relationship
reference is retained only as ephemeral input to the private catalog/event join and is absent from shared canonical
rows. Both canonical readers (`readCanonicalScope` and the streamed reconcile) hand the resolver, besides the catalog
rows, each projected tool call that a relationship's `evidence_ref` cites, reduced to kind, event ID, timestamp and
`tool_use_id`; these reduced rows feed only `directoryCatalogFromProjection` and never a raw read or the facts pass. A
tool_use_id that names two different events, or a tool call without a payload (a tombstone), gives the edge no
evidence. The evidence reaches `sessions.session_directory_relationships` only through the desktop catalog writer, so
spawn trees are published only on a stage deployed with `transcriptStore.sessionPipeline.desktopCatalog: true`
(docs/session-desktop-catalog.md); elsewhere the spawn tier stays fail-closed and the producer publishes task-title
groups only.

Provider relationship normalization is keyed by relayhistory's `evidence_kind` at the audited upstream pin
`80b762b2d250eb18621ad6a8dd88bbdc4b9ea85b`. Its relationship value is `delegated`; known provider kinds become the
canonical `subagent` relation. Only `claude_subagent_meta` and `claude_sidechain_records` treat `evidence_ref` as a
tool-use ID and normalize their evidence kind to `tool_use`. Codex refs are parent-thread/item/provider values,
OpenCode names the child session, Muse may name a task, Grok has no ref, and the transcript-entry ref is an item ID;
none is joined to a tool call. Unknown evidence kinds and their relationship names remain opaque and unchanged.

The spawn-row reader requires the parent's projection to have recorded complete relationships. It does not inspect
the owner-only `session_desktop_catalog_reproject` queue: after a forgotten child is restored, an already-published
parent can therefore omit that child until the pending parent is reprojected. This is a bounded stale omission, not a
guessed membership or cross-tenant read. The repair path must drain the queue before producer qualification. Gating
the reader itself on the queue would require a separately reviewed definer-function/migration change; this slice does
not alter a landed migration or grant the producer direct queue access.

For a bounded first snapshot, set `WORK_GROUPS_PRODUCER_RUN_ONCE=true` together with
`WORK_GROUPS_PRODUCER_ENABLED=true` and exactly one `READ_API_DIRECTORY_WORKSPACES` entry. This mode uses the same
schema/readiness/live gate and workspace control as the continuous producer, refuses `*`, empty or multi-workspace
allowlists, and exits successfully only after one non-empty, non-truncated snapshot is published. A missing workspace,
closed control, empty evidence set, read/publish failure, gate closure or shutdown before the tick makes the process
fail. Unset, empty or `false` keeps the existing continuous mode; any other value is a startup error so a typo cannot
turn a bounded Job into a long-running producer.

The workspace census is a bytewise `(org_id, workspace_id)` keyset page, bounded to 1,000 published workspaces per
tick. The worker retains the last processed pair for the next tick and starts a new cycle after the final page, so
`READ_API_DIRECTORY_WORKSPACES=*` reaches directories larger than 1,000 without making one tick unbounded.

## Isolation and pagination

Require exactly one attested workspace and authenticate the viewer on every page. Restrict all inputs
(including events, evidence, endpoint identities, and artifacts) to the currently permitted organization,
workspace and viewer before forming groups, selecting anchors, joining edges or computing counts.
Omit facts without visible supporting evidence and groups without visible members. A hidden record must
have the same observable effect as an absent record, including on counts, ordering and pagination.

Freeze the visible result and evaluation time at the first page. Sort complete groups by ascending
bytewise UTF-8 ID. Return each group once per traversal, with all its visible members.
Bind continuation to contract, organization, workspace, viewer, authorization revision, snapshot,
asOf, effective query, position and expiration using an authenticated opaque handle. Reject invalid,
expired, mismatched or stale handles without serving partial results or silently starting over.
Recheck current authorization before accessing a saved page, including object-level revocations.
Invalidate the traversal on visibility changes. Return null at exhaustion, including an empty first page.

## Group and evidence semantics

IDs are scoped to the tenant/workspace. Explicit IDs use a durable declared task/group key; the spawn-tree tier
uses the root's earliest evidenced spawn event as its immutable anchor.
Suggestions use a separate ID namespace and a persisted or deterministic immutable evidence anchor.
Changes in membership, display name, project label or sort position cannot rename a group.
Promotion creates a separate explicit identity. Declarations support explicit groups, inference evidence
supports suggestions. A source plus sessionId identifies a member. Count distinct visible members per group.
A member may participate in multiple groups. Evidence references a readable event in its source session.

Spawn points from creator to created session. Delegation points from assigner to assignee and
does not imply creation. Peer links are undirected and appear once per pair in canonical source/sessionId
order. Each edge requires evidence of the matching kind. A visible event with an unresolved target may
use null without disclosing an inaccessible ID or reason. Resolved endpoints belong to the group's
visible members. Keep evidenced cycles as finite edge lists; consumers traversing them track visited sessions.

PR identity is repository plus number. An owner requires affirmative ownership evidence; a mention
requires mention evidence and confers no ownership. Evaluate presence at asOf using the half-open
interval [observedAt, expiresAt). Emit null for stale or absent observations. Clients expire a displayed
presence at expiresAt. Lifecycle, outcome and humanDecision each require their own supporting fact.
An ended session can have unknown outcome and a pending human decision. Silence implies none of these transitions.

## Item ownership and participants

A group is the work item. Its participants are the source-qualified sessions in `members`.
`ownerSessions` contains exactly the visible participants with affirmative item ownership
(`role: "owner"`). A contribution supports `contributor`; use `unknown` if role evidence is absent.
PR ownership alone cannot establish item ownership. Determine the item's open/completed state independently
of any one participant's lifecycle.

[Page one](../src/shared/work-groups/fixtures/page-one.json) is the common Web/Desktop golden for
equivalent authorized views. Group summaries label the work. Source-qualified participants and related
PRs appear under that stable group ID. [Reduced visibility](../src/shared/work-groups/fixtures/after-revocation.json)
shows the same group after access to the contributor and child is revoked. Their identities, relations
and evidence disappear. An observed association of unknown type remains flat.

## Source and access boundaries

At the base revision, the directory and workspace reader provide scoped session/project metadata,
recorded summaries, observations and parent/child links. Workspace v1 serves alerts, acknowledgements,
status and handoffs. Its contract literal and terminal null cursor are pinned by Web #151.
Web #187's project-based grouping supplies a presentation precedent. A project label or session fork
cannot establish a shared task, spawn, or manager. Live deployment, task/delegation identity,
managerial links, presence, corrections and decision feeds require verification. All fixture events,
registration identities and coverage claims here are synthetic.

Use the existing authenticated Reader path, workspace attestation, coordination gate and workspace
allowlist. Control's same-origin or scoped-token path supplies the existing Web boundary. A request
for a personal or delegate view needs authorized person-level filtering on every source. Fail closed
when the serving adapter cannot establish that visibility. Viewer, scope and authorization revision
in the cursor binding are internal server values. Web's workspace default and Desktop's individual
default can yield different results. With the same authorization, filter and snapshot they use the
same fields, ordering and opaque continuation semantics.

## Evidence and rendering

Prefer a declared task ID, explicit delegation or recorded handoff. A suggestion requires summary
similarity corroborated by a matching project, PR or branch within a documented time interval.
Leave uncertain sessions ungrouped. Corrections require authorized evidence. A corrected title retains
the ID. Record the dated membership evidence for each source-qualified participant. Duplicate display
names are permitted. A verified registrationRef is optional. Desktop resolves chat against the selected
account and current permission, suppressing ambiguous or unauthorized actions independently of the read.
The pipeline accepts an authorized session-to-registration mapping only as the complete payload pair
`registration_name` plus `registration_id`. The registered name becomes `displayName`; the opaque immutable ID
becomes `registrationRef`. Provider-native `agent_name` remains separate. A partial, malformed or contradictory
pair is ignored or refused rather than guessed. An Agent Relay address is not an identity field here: neither field
accepts `@`, and addresses or machine hostnames must never be inferred, copied or persisted in this path. The source
registration projector is owned by relayhistory-cloud and is not vendored by this slice; until it exposes the pair,
the directory retains the provider-native display name and a null registration reference.

Nest only on attributable spawn edges. Render a peer link laterally and a reports_to link only from
explicit reporting evidence. Fork preserves session ancestry. Suppress repeated nodes and cycle-closing
edges in a nested traversal while retaining the distinct observed graph edges for drill-down.
Deduplicate PRs by normalized repository identity and number. Within each PR retain every distinct
(source, session ID, relation), combining all unique authorized event references for that relation.

Item outcome requires an attributable terminal task event and records its reason when available.
Session closure alone leaves outcome unknown. Each human action carries its own stable request ID,
authorized owner when known, requested action and resolution. A dated reopening following resolution
restores the outstanding request and clears the current resolution. Show needs-human only for an
evidenced pending or reopened request. Per-source coverage watermarks describe observations available
to this viewer as of the snapshot. Missing coverage cannot establish absence of activity or requests.
