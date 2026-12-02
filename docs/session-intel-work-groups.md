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

## Item ownership, participant activity and warnings

A group is the work item. Its participants are the source-qualified sessions in `members`.
`ownerSessions` contains exactly the visible participants with affirmative item ownership
(`role: "owner"`). A contribution supports `contributor`; use `unknown` if role evidence is absent.
PR ownership alone cannot establish item ownership. Determine the item's open/completed state independently
of any one participant's lifecycle.

Authorize events, contributors and item links **before** selecting activity, computing coverage, or
evaluating warnings. Within a member row consider only that participant's events attributable to that
item. Within an item consider the union of those authorized events. A commit, message or PR update
requires an attributable actor and a documented link to the item. A mention, a peer relationship or
membership alone cannot propagate a PR update. Select the latest event at or before `asOf`;
break equal timestamps by ascending UTF-8 (source, sessionId, eventId, kind). Return its time, kind,
source-qualified actor and event ID together, or null if unknown. A known visible event can still be
returned when coverage is incomplete.

Pin the configured positive integer `inactivityDays` to the snapshot and cursor. Both clients use the
server's row and threshold. Measure elapsed UTC duration in seconds, with one day equal to 86,400 seconds.
For an open item or running participant, flag `stalledOpen` or `idle` respectively when
`asOf - latestActivity.at >= inactivityDays × 86,400 seconds`. Require fresh complete authorized
coverage of the row's relevant interval (at least the entire threshold window through asOf), and a
known timestamp. An incomplete source, lagging watermark or unavailable feed gives partial, stale or
missing coverage respectively. For these rows, an unknown state, coverage gap or missing time produces
null and clients suppress the warning. Completed items and ended participants are exempt (false).
Presence has its own expiry and never supplies activity or determines either warning.

[Page one](../src/shared/work-groups/fixtures/page-one.json) is the common Web/Desktop golden for the same
authorized viewer, snapshot and query. The contributor's PR update is one second inside the threshold;
the owner's commit is weeks older. [Reduced visibility](../src/shared/work-groups/fixtures/after-revocation.json)
shows the first item on a new traversal after revoking contributor access. The surviving owner's commit
becomes the item's latest event. [Coverage examples](../src/shared/work-groups/fixtures/coverage.json)
exercise equality and suppressed warnings. [Page two](../src/shared/work-groups/fixtures/page-two.json)
shows completed and ended exemptions.
