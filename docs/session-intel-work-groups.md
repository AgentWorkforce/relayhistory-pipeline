# Work-group read contract, version 1

Reserved endpoint: `GET /v1/session-intel/work-groups?workspace=<id>[&cursor=<opaque>]`.
The [typed contract](../src/shared/work-groups/index.ts), [JSON Schema](../src/shared/work-groups/work-groups-v1.schema.json)
and [synthetic fixtures](../src/shared/work-groups/fixtures/) specify a future reader.
The existing [workspace view](session-intel-workspace-api.md) retains its own contract and null cursor.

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

IDs are scoped to the tenant/workspace. Explicit IDs use a durable declared task/group key.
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

### Staging route (T629), default off

The read Worker registers the endpoint only when `READ_API_WORK_GROUPS_ENABLED` is exactly `true`,
`READ_API_WORK_GROUPS_STAGE` is exactly `staging` and `READ_API_WORK_GROUPS_WORKSPACES` is exactly one
workspace id (`workGroupsStagingWorkspaces`, src/session-read-api/config.ts). Anything else, and any
other token workspace, answers like an unserved route: `501`, reason `route`. The hosted Lambda and the
self-host service never register it. When the route is on, it checks in this order:

1. The token: `401`.
2. Workspace attestation: `400` for a duplicate, `403` for another workspace, `501 org_scope` when the
   workspace is missing.
3. A viewer: `403`.
4. The coordination canary and `READ_API_SESSION_INTEL_ENABLED`.
5. The parameter allowlist (`workspace`, `cursor`).
6. The cursor: `409 stale_cursor` when it does not open, has expired, or is bound to another
   organization, workspace or viewer.
7. The inventory. No authoritative, complete inventory is composed yet, so the route answers `501`,
   reason `work_group_viewer_scope_unavailable`, with a correlation id.

There is no partial page. An authorized key set over `MAX_WORK_GROUP_EVENT_KEYS`, or an event read
that misses, adds or moves a granted key, is refused the same way. Live membership is checked before
and after each Reader call by Cloud/Control, outside this repository.

## Evidence and rendering

Prefer a declared task ID, explicit delegation or recorded handoff. A suggestion requires summary
similarity corroborated by a matching project, PR or branch within a documented time interval.
Leave uncertain sessions ungrouped. Corrections require authorized evidence. A corrected title retains
the ID. Record the dated membership evidence for each source-qualified participant. Duplicate display
names are permitted. A verified registrationRef is optional. Desktop resolves chat against the selected
account and current permission, suppressing ambiguous or unauthorized actions independently of the read.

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
