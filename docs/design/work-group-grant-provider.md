# Hosted work-group grants

The hosted work-group view follows the existing shared-session read policy:
**every current member of a workspace may read work groups formed from sessions
uploaded to that workspace**. Two members of the same workspace have the same
workspace event scope. Hosted Cloud has no per-session sharing control; a
directory `user_ids` field is attribution, not a read permission.
Policy decision: owner-approved hosted workspace-upload visibility, recorded in
the private owner-decisions channel.

`WorkGroupAuthority.grants(identity, asOf)` supplies the Reader wrapper with a
complete set of readable `(source, sessionId, eventId)` keys and an exact
`{orgId, workspaceId, userId, scope, revision}` echo. The verified Reader
identity is the only source of these identifiers. `asOf` selects the event
snapshot; authorization is checked against current state. `events` reads only
the selected keys, from the same tenant-bound canonical source that serves
shared-session search. Buffered events must additionally pass the existing
owner control-head and G2 parity gate. An unreadable source, missing capability,
missing or mismatched grant, incomplete enumeration, or unproven row makes the
whole request unavailable. An established grant with zero keys is an empty
page.

The wrapper checks the full grant again after reading events and before
emitting. Each selected key carries an expected evidence fingerprint. The
adapter recomputes that fingerprint from the returned event's tenant, key,
timestamp, `taskRef.id` and normalized title; a wrong-version payload fails
even if the two grant observations are identical. `authorizationRevision` is
a digest of the readable event keys and their evidence fingerprints plus a
live source-state revision. The latter must
change on a reset, erasure or relevant control-head change even if the same
keys and evidence reappear. The cursor separately
binds the verified organization, workspace and user. The complete key set must
also compare equal. A change during the read returns
`501 work_group_viewer_scope_unavailable` without a partial result. Cursor
signing remains separate from the authority adapter.

## Membership boundary

Cloud and relay-control must check current membership before minting a
person-bound Reader assertion and recheck it after the Reader response, before
returning a page. A removal during the read returns no control-plane page. The
assertion's 60-second lifetime bounds replay but does not replace the post-read
check. A previously minted assertion remains valid at the Reader until expiry
unless the Reader also gains a live membership check. If
the Reader later has its own live membership authority, it can perform the
same check at both boundaries without changing the event-inventory contract.
A former member is refused before the Reader sees a cursor. A person who
rejoins is again entitled to the
workspace's uploaded set, so membership needs no cursor generation. The Reader
verifies the assertion's identity; it does not infer membership from a
directory row. The existing control-head is per-owner buffered privacy state,
not Cloud workspace membership.

## Missing event-set observation

The hosted Reader's `transcript_events` index can serve tenant-scoped event
rows, but its existing search routes do not enumerate the complete work-group
evidence key set or provide an atomic readable-set revision. The index is a
`ReplacingMergeTree`: an old row version may disappear after a merge, so a
later read cannot reconstruct a historical `asOf` snapshot from it alone.
The Reader must save the first page's evaluated result for continuation, or
refuse when that snapshot cannot be recovered. Its history floor and partial
session state must also fence an inventory that claims completeness.

The provider must establish complete evidence enumeration and a source-state
revision covering resets, erasures and control-head changes, and fail closed when the source is
partial, oversized or unavailable. The directory list is not a substitute for
this authority. The Postgres `session_event_facts` table is self-host-only and
default off; it cannot silently stand in for the hosted event source.
The inventory must preserve duplicate triples until the adapter rejects them;
deduplicating before validation would hide an ambiguous source identity.

The adapter in `src/session-read-api/work-group-authority.ts` is an unwired
scaffold. `WorkGroupInventoryUnavailable` extends the shared
`WorkGroupScopeUnavailable` class. The Reader route must import and re-export
that same class so event-read failures map to
`501 work_group_viewer_scope_unavailable`; a missing inventory yields a null
grant and the same response. No runtime path should enable it until the
inventory source and this error mapping are in place.

## Synthetic integration cases

- Two current members of one workspace receive equal key sets and group pages.
  A nonmember and a member of another workspace receive no grant or page.
- Removing membership during a Reader call yields no control-plane page after
  the post-read membership check. A removed member is refused on the next
  control-plane request; an expired assertion is refused by the Reader. Test
  the possible pre-expiry Reader replay separately if live Reader membership
  checking is added.
- Changing the event-set revision during an event read yields
  `501 work_group_viewer_scope_unavailable` and no partial page. A cursor from
  the previous revision yields `409` and never combines snapshots.
- A valid grant with zero keys yields an empty page. An incomplete or
  mismatched inventory is unavailable, not an empty page.

The adapter tests cover grant equality, source refusal, zero keys, revision
changes, malformed inventory, foreign events and a wrong-version payload
between identical grants. The assertion, membership
recheck, Reader response and cursor cases require the Reader/control-plane
integration and remain pending with the live source.
