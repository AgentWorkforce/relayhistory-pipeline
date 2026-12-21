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
rows. The current canonical readers give the resolver catalog rows without projected tool calls, so the spawn tier
remains fail-closed in this slice: it publishes task-title groups but no spawn tree.

### Reference tier (task IDs and pull requests)

A third tier, default off, groups sessions that name the same task ID or pull request. It is meant for long
coordinator sessions (Grok Bot and other leader agents), which touch many workstreams and spawn no local children,
but it applies to every source alike. It has two switches and a migration:

- `WORK_GROUP_REFS_ENABLED=true` (exact) on the consumer, hosted or self-host: each complete directory pass also
  collects the session's references (`src/hoopdb/work-group-refs.ts`) from the already-scrubbed `content` of its
  canonical events. A reference is a lower-case task UUID that the text labels as a task (`task <uuid>`,
  `task_id: <uuid>`), a GitHub pull request URL, or an `owner/repo#123` reference. It keeps the identifier and the
  locator of the earliest event naming it, never the text. Each event's first 65,536 characters are scanned, and a
  session keeps at most 256 references, the smallest by key, so the result does not depend on read order. The
  writer stores them in `session_directory.work_group_refs` only while that column exists (migration
  `20261221140000_work_group_refs.sql`); with the flag off it sends exactly the statements it sent before. Index rows,
  the canonical projection and every other directory column are unchanged.
- The migration's guard clears the references whenever readiness is invalidated or the session is tombstoned, as
  it clears the task-title locator, and clears a value that is not exactly `{kind, value, event}` instead of failing
  the pass. `sessions.work_groups_ref_rows_v1` (service role only) returns one row per live session and reference,
  only for references at least two live sessions of the workspace share, with the task-title reader's live-pointer
  check.
- `WORK_GROUPS_REF_TIERS_ENABLED=true` (exact) on the producer: each workspace tick also reads those rows (at most
  10,000; more publishes nothing for the workspace, as for the other tiers) and adds one **suggested** group per
  shared reference: `wg_suggested_task_<hash>` or `wg_suggested_pr_<hash>`. Members cite their earliest naming
  event as `mention` evidence with role `unknown`; a pull request group also lists the pull request with one
  `mention` relation per member and no owner. These stay suggestions: a mention is not a declaration. An explicit
  Task Ledger tier needs the ledger's own declarations, which the pipeline does not receive.

Relay references (migration `20261221150000_work_group_relay_refs.sql`, same two flags) add Agent Relay links
without any new access to Relay: they come only from the scrubbed content the sessions already uploaded.

- `relay_msg` is a numeric Relay message id. It is taken from the header Agent Relay puts on a message it injects
  into a session (`[Agent Relay … message <id> …]`), from a reply that names its parent (`--reply-to <id>`) and, in
  content that mentions Relay, from a send result (`"message_id":"<id>"`).
- `relay_from` is the lower-case name of the agent that sent a message to the session, taken from the same header
  (`from @<agent>`).
- Each kind keeps its own share of the 256 references (task 64, pull request 96, relay_from 16, relay_msg 80), so a
  session with heavy Relay traffic keeps its task and pull-request references.
- The reader also lists each Grok Bot session under its bot's Relay name: its title without a weekly
  ` · YYYY-Www` suffix, citing its own opening event. A `relay_from` reference is returned only when a Grok Bot
  session and another session share it.

The producer adds, under `WORK_GROUPS_REF_TIERS_ENABLED`:

- **Relay conversations.** Sessions that hold the same message id exchanged it. Sessions connected through shared
  ids form one `wg_suggested_relay_<hash>` group, anchored on the component's smallest message id, with one peer edge
  per pair of sessions that share an id, citing both sides.
- **Coordinators join the work they reached.** When a member of any group received a message from agent X, X's
  Grok Bot session joins that group, with a delegation edge from the bot to the receiver citing the receiving
  event. The session chosen is the bot's week session for the week of that event (`<bot>@YYYY-Www`), else its
  per-bot session. A group the relay tier does not touch keeps its exact shape.

References are written only by a pass that runs: after the flag is turned on, a session gets them on its next
change, or on a re-index (a pass that `SEARCH_INDEX_SKIP_CURRENT_ENABLED` proves current writes nothing). Turning
`WORK_GROUP_REFS_ENABLED` off later leaves the last written references in place until the next readiness
invalidation clears them. The rollback drops the reader, the guard and the column; turn both flags off first.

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
