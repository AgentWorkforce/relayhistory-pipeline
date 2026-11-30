# Relay spawn join: export, retention and consumer contract (proposal, no code)

Status: proposal for owner agreement. Nothing is built, deployed or migrated by this document.

## Why

The session observation route (`GET /v1/sessions/:sessionId/observation`, review branch
`review/codex-observation-capture`) reports `relaySpawnJoin: unavailable` and `verifiedSuccess: null`. The facts that
would join a Relay invocation to the harness session it produced exist only inside the Relay core (in its completion and replay authority), at spawn time. If
they are not recorded then, they cannot be recovered: afterwards only the child's own transcript and the parent's
mentions remain, and those are claims, not a join.

## Owners

| Part | Owner | Role |
|---|---|---|
| Producer coordination (Desktop) | layered-relay-app | owns the contract seam on the Desktop side and coordinates the core work; it does not implement the core |
| Producer implementation: typed lifecycle facts in the Relay core's EXISTING workspace-scoped immutable completion and replay authority, plus their export | Relay core owner (placement pending: Skip's request) | extends that authority (no second ledger) with invocation and binding facts; exports secret-free events |
| Consumer: ingest and join in the pipeline | layered-sessions-pipeline (lander); sessions-intel-lead (contract and acceptance) | stores rows; joins them to `session_directory_relationships` and the observation route |
| Producer enrollment, issuer and origin-qualified mapping | layered-control (Control) | enrolls a distinct Core producer identity and its canonical `(serviceOrigin, relaycastWorkspaceId)` with exactly one server-owned destination tenant; issues the producer credential; owns mapping changes and revocation |
| Usage: exact native usage per session | burn-cost-scope | prices retained native usage rows, never vendored analysis summaries |
| Observation report | codex-infra-session-2 | reads the join; keeps `verifiedSuccess` separate |

## Minimum exported facts (secret-free)

The core does not gain a second spawn ledger. It extends its existing immutable completion and replay authority with
typed lifecycle facts, one event stream per invocation, and exports them:

| Field | Meaning | Recoverable later? |
|---|---|---|
| `invocationId` | the Relay core's own id for the spawn or registration | no |
| `org`, `workspace` | the tenant the invocation ran under | no (as a binding) |
| `requestId` | the originating request, when the spawn came from one | no |
| `requesterUserId`, `launcherUserId`, `ownerUserId` | the Control users who asked, who launched and who owns the agent. Distinct roles, each NULLABLE, with an evidence source per field: `requester` from the originating request record, `launcher` from the authenticated session that issued the spawn, and `owner` from the agent registration's owner. A field the core cannot evidence is null, never copied from another role | no |
| `requesterAgentId`, `launcherAgentId` | NULLABLE. The Relay-vouched immutable agent ids of the requesting and launching agents, from the core's spawn origin and intent (`requester.agent_id`, `launcher.agent_id`). They are AGENT ids, distinct from the three user roles and never copied into them. Kept so a parent on another machine can be attributed later, when its native session is unknown locally | no |
| `registeredAgentId` | NULLABLE. The core's IMMUTABLE id of the registered agent, sourced from the core's agent registration record (the record `agents.register` writes); null if the core has none. `agentAddress` is display only and may change | no |
| `agentAddress` | the registered Relay agent (`name@machine`) | no (as a binding) |
| `harness`, `harnessSessionId` | the actual harness session the agent ran in; null until bound, then set once | **no**: the core join |
| `parentInvocationId` | the spawning parent invocation, when evidenced by the core; the consumer resolves it to that parent's bound `(harness, harnessSessionId)` within the same tenant | no |
| `parentHarness`, `parentHarnessSessionId` | the parent's native harness and session id, when the core knows them directly; both or neither (a session id alone cannot identify a mixed-harness parent) | no |
| `rootInvocationId` | the root of the chain, when evidenced | no |
| `kind` | `spawn`, `register` (Messages switch), `takeover` | no |
| `times` | `requestedAt`, `boundAt`, `endedAt`: native core times, never upload times | no |
| `status` history | `requested`, `bound`, `running`, `completed`, `failed`, `cancelled`, `abandoned`, `unknown`, each with its native time | no |
| `statusSource` | `core-observed` or `agent-asserted` | no |

**Never exported:** the intent or task text, the registration secrets or tokens, the output, prompt bodies and any
credentials. A task's text, if wanted later, comes only through the scrubbed transcript path, never these lifecycle facts.

**Status rules:**
- `completed` means the core observed the session end. It is not task success, and it is NEVER inferred from a
  successful launch or from a release. Without an observed end it stays `running` or `unknown`.
- `verifiedSuccess` stays null in every report until an independent verifier exists (for example, a forge merge or a
  CI result joined by commit). Agent-asserted outcomes are labelled as such.
- An unknown or missing native time is `unknown`, never filled with the upload time.

## Identity, versioning and ambiguity

- **Tenant (PROPOSED boundary, pending consumer confirmation).** The core has no pipeline org/workspace mapping, and
  its credential-derived receipt scope is private. So the core does NOT export a tenant id. It exports only secret-free
  source facts: `serviceOrigin` and, when verified, `relaycastWorkspaceId`. The pipeline's AUTHENTICATED ingest
  resolves the authoritative `(org, workspace)` from the upload credential, as it already does for sessions, and
  stamps it on every stored fact. An event whose source facts disagree with the credential's scope is refused. Org ids
  are never invented, and a client-supplied tenant claim is never accepted. In the event identity below, `org` and
  `workspace` are therefore the ingest-resolved tenant, not exported fields.
- **Trust boundary (consumer requirement).** A valid session-upload credential establishes only its destination
  tenant. It does NOT prove the Relay `serviceOrigin`, a Relaycast workspace mapping, or core-observed provenance.
  Before storing or acknowledging a fact, ingest requires trusted SERVER-SIDE evidence tying the authorized core
  producer and the canonical `(serviceOrigin, relaycastWorkspaceId)` to that exact destination tenant.
  - The authoritative mapping and the producer credential issuer are owned by layered-control. Its design is on
    relay-control review/t257-core-producer-enrollment bfb5ba43, docs/proposals/core-observation-producer-enrollment.md
    (based on Control 69a21fde; fixtures specified, not executed). Existing Control facts (relay-node credentials, the workspace-to-Relaycast binding in store.ts,
    `rth:sync` upload credentials) do NOT establish this provenance; a new enrollment is required.
  - Enrollment: a distinct Core producer identity, with a distinct audience and a capability that allows only Core
    observation ingestion. It binds the producer, its enrollment generation, the source tuple and an expiry. Each
    accepted event is bound to its canonical digest, or the request bytes are authenticated equivalently.
  - At ingest acceptance, the current enrollment and destination are required. Old generations retire on revocation
    or remapping; key rotation is specified separately. The tenant is derived only from the current trusted mapping,
    never from the caller's tenant, a credential hash or a node name.
  - The enrolled destination and the upload credential's destination must agree exactly. Revocation and remapping are
    checked consistently at admission time. Deduplication stays stable across ordinary key rollover. Erase fences are
    checked BEFORE any ack.
  - An absent, ambiguous or mismatched mapping fails closed. There is no default workspace, no mapping taken from the
    body, and no guessing from hostnames or ids.
  - Until that evidence source exists, fixtures use a synthetic trusted mapping, and live ingest stays unavailable.
  - A refused event is never acknowledged as accepted.
- **Two identities.** The producer wire identity is `(invocationId, revision)`, unique within a verified source. The
  stored replay key is `(org, workspace, invocationId, revision)`, after tenant resolution.
- **Exact native session key.** The binding is `(harness, harnessSessionId)` exactly as the harness reports it.
  Display names and agent names are never join keys.
- **Shared or reused sessions.** One harness session may be bound by several invocations (resume, re-register,
  takeover). Every row is kept, nothing is merged, and usage is NEVER allocated between invocations by name or time.
  Usage belongs to the session; an invocation reports only the session it bound. When several invocations bind one
  session, each invocation's own usage is `unknown`, unless finer native evidence (per-turn invocation ids) exists.
- **Binding source.** `core-observed` (spawned and seen), `person-selected` (the Desktop Messages switch on an existing
  chat) or `takeover`. Only `core-observed` means spawned-by. An unprovable binding is `unknown`.
- **Independent statuses.** `launchStatus` (whether the spawn started), `invocationStatus` (lifecycle as observed by the
  core) and usage availability are separate fields. None implies another, and none is task success.
- **Lifecycle versioning.** A contract value (`relay-spawn-projection/1`) with closed keys. Each event carries
  the wire identity `(invocationId, revision)` within its verified source, stored as `(org, workspace, invocationId,
  revision)`, with revision strictly increasing per invocation. A replayed event with the same revision and the same
  bytes is a no-op. The same revision with different bytes is refused. A REBIND of an already-bound invocation to a
  different session is refused and recorded as a conflict, never applied.

## Retention

- Lifecycle facts are kept by the core at least until exported and acknowledged. Export is at-least-once, with idempotency
  on the single tenant-scoped event identity `(org, workspace, invocationId, revision)`, the same key used everywhere in
  this document.
- The pipeline keeps rows under the same tenant retention and erase rules as the sessions they reference: a
  per-session erase removes the binding; a per-user erase removes that user's rows.
- They survive restart, release and intent cleanup: cleaning up an intent in the core must not delete an unexported
  lifecycle fact.
- **Bounds are configured, not assumed.** The core retention horizon, the late-arrival window (how late a bind or status
  event may arrive and still join) and the restart replay bound are configuration values, taken from the intended
  install policy. This document sets no number. A late event past its window is kept, flagged `late`, and not joined.
- **No resurrection.** Once a session, user or workspace is erased, or its retention expires, a replayed or late lifecycle
  event for it must NOT recreate the binding, the edge or any join. The pipeline checks the erase and expiry state
  before applying an event.

## Join in the pipeline

- Key: `(org, workspace, harness, harnessSessionId)`, the directory key. Several invocations can bind one session
  (resume); one invocation binds at most one session.
- A local parent binding is emitted by the core only when the immutable requester agent id AND the credential/origin
  scope both match. Otherwise only `requesterAgentId` and `launcherAgentId` are carried, and the root stays unknown
  unless evidenced.
  A matching agent id and scope is NECESSARY, not sufficient. If several sessions or invocations match, the exact
  `parentInvocationId` or the complete native parent harness and session binding is still required. Otherwise only the
  agent ids are kept, and the edge and root stay unknown.
- A parent edge is made only from an exact parent: either `parentInvocationId` resolved to its bound tuple in the same
  tenant, or `parentHarness` plus `parentHarnessSessionId`. An unresolved or ambiguous parent leaves the edge `unknown`;
  it is never guessed from the session id alone.
- Edges go into `session_directory_relationships` with `source: relay-core`, kept
  distinct from edges inferred from transcripts.
- The observation route reports `relaySpawnJoin: available` only for sessions with a bound row; otherwise `unavailable`.

## Usage (burn)

Price only retained native usage rows per session. Never use the vendored analysis summary metrics. Join to the
invocation through the session key; never add a child's usage to its parent's.

## Acceptance plan (end to end, synthetic, no deploy)

1. **Mixed harnesses:** a Claude parent spawns a Codex child and a Claude child. Each child has exactly one bound row;
   edges are `relay-core`.
2. **Fan-out:** one parent with 5 concurrent children. 5 rows, 5 bindings, no cross-binding.
3. **Failure and cancel:** a spawn that fails before binding gives `failed` with a null session; a cancelled run gives
   `cancelled` with native times.
4. **Replay and restart:** restart the core mid-run and re-export. There are no duplicates (idempotency), and the status
   history is preserved.
5. **Unknowns:** a row with a missing native time gives `unknown`, and never the upload time.
6. **Tenant boundary:** rows of another org or workspace are refused at ingest, and never joined.
7. **Erase:** a per-session erase removes the binding and the edge; the route then reports `unavailable`.
8. **Secrets:** a test asserts that no exported field carries intent text, tokens or output (a schema with closed keys).
9. **Shared session:** two invocations bind one session. Both rows are kept, and usage is attributed to the session only,
   never split between the invocations.
10. **Rebind conflict:** an event rebinding a bound invocation to another session is refused and recorded as a conflict.
    The same revision with different bytes is refused.
11. **No resurrection:** erase a session, then replay its lifecycle events. No binding, edge or join reappears. The same
    holds after retention expiry.
12. **Late arrival:** a bind event inside the configured window joins; one past it is kept as `late` and does not join.
13. **Late usage after release:** usage rows arriving after the invocation's release and its intent cleanup, but WITHIN
    the configured retention and late-arrival limits, still join to the session by the exact key. They are never
    dropped or attributed elsewhere. Past those limits they are kept as `late` and not joined (as in step 12).
14. **Rotation:** a core restart with credential or key rotation keeps the replay idempotent, and does not re-key
    existing rows.
15. **Out of order and duplicates:** events delivered out of revision order, or duplicated, converge to the same state
    as in-order delivery.
16. **No completion from launch:** a launch success followed by a release with no observed end leaves
    `invocationStatus` non-terminal or `unknown`, never `completed`.
17. **Terminal before bind:** a terminal event (failed, cancelled or completed) delivered before its bind event, with
    a higher revision. After both arrive, the state equals in-order delivery: terminal is kept, the bind is applied only
    if it is consistent, and no rebind happens.
18. **Release and intent cleanup before export:** the invocation is released and its intent cleaned up before export.
    The exported facts are still complete, and a late bind or late usage still joins within the configured window.
19. **User and workspace erasure replay:** after a per-user erase and after a workspace erase, replay that tenant's
    events. No binding, edge, role field or join reappears.
20. **Mixed-harness parent:** a Codex child of a Claude parent gets its edge via `parentInvocationId` or
    `parentHarness`+`parentHarnessSessionId`. With only a bare parent session id, the edge stays `unknown`.

21. **Trust boundary:** a valid upload credential with a MISMATCHED source is refused, with no ack. The same
    `relaycastWorkspaceId` under two different `serviceOrigin`s maps to two distinct sources, never merged. A missing
    mapping fails closed. An ordinary session uploader claiming `bindingSource: core-observed` or `statusSource:
    core-observed` is refused, because only the authorized core producer may assert core-observed facts. A replay after
    producer credential rotation is idempotent and keeps the same tenant.
22. **Shared origin:** workspaces A and B share one `serviceOrigin`.
    - A valid A upload credential with the source workspace id ABSENT is refused, with no accepted ack and no state in
      either tenant.
    - The same holds for a B source under the A credential.
    - A valid A replay then persists exactly once.
23. **Producer enrollment (Control vectors):** an ordinary session uploader and a relay-node token are denied. The same
    workspace across origins is isolated. A cross-producer or payload substitution is denied. A rotated, revoked or
    stale enrollment is denied. An ambiguous or missing mapping is denied. A valid positive persists once, and a
    duplicate is idempotent. A replay after erase is denied.
24. **Agent-id parents:** the same requester agent id under a different scope makes no edge. The same scope with
    several matching parents makes no edge without an exact binding, and keeps the agent ids. A positive exact binding
    makes the edge. Every case asserts that no user id and no task success is inferred from an agent id.
25. **Remap replay (envelope proof, event body unchanged):** capture a fact before enrollment, or under destination A,
    then remap to B, then replay that old queued fact with a valid NEW B credential.
    - The fact must NOT inherit B.
    - Admission requires verifiable capture-time enrollment generation, or an authoritative historical interval bound
      to the fact, carried in the AUTHENTICATED ENVELOPE, plus current admission authorization.
    - A caller-supplied capture timestamp alone is insufficient.
    - Without that proof there is no tenant state, no parent edge, no usage join and no accepted ack.
    - Positive control: ordinary credential rotation within the same enrollment and destination replays
      idempotently.

Executable proof of these, on producer and consumer fixtures, is required before any claim that the source or the
retention is complete. Pipeline review 253221282990518272 is the acceptance criteria list.

## Wire example (closed keys, `relay-spawn-projection/1`)

One exported event. All values are synthetic. The core sends no `org` or `workspace`; ingest adds them.

```json
{
  "contract": "relay-spawn-projection/1",
  "source": { "serviceOrigin": "https://relay.example.test", "relaycastWorkspaceId": "rc-ws-fx-1" },
  "invocationId": "inv-fx-0001",
  "revision": 3,
  "kind": "spawn",
  "requestId": "req-fx-77",
  "requesterUserId": null,
  "launcherUserId": null,
  "ownerUserId": null,
  "requesterAgentId": "agent-fx-40",
  "launcherAgentId": "agent-fx-40",
  "registeredAgentId": "agent-fx-42",
  "agentAddress": "worker-1@machine-fx",
  "binding": { "harness": "codex", "harnessSessionId": "sess-fx-c1", "bindingSource": "core-observed", "boundAt": "2026-11-30T18:00:01.000Z" },
  "parent": { "parentInvocationId": "inv-fx-0000", "parentHarness": "claude", "parentHarnessSessionId": "sess-fx-p1" },
  "rootInvocationId": "inv-fx-0000",
  "launchStatus": "started",
  "invocationStatus": { "value": "running", "at": "2026-11-30T18:00:05.000Z", "statusSource": "core-observed" },
  "times": { "requestedAt": "2026-11-30T18:00:00.000Z", "boundAt": "2026-11-30T18:00:01.000Z", "endedAt": null }
}
```

Any key outside this set is refused. `binding`, `parent` and their fields may be null. A null `binding` means not bound
yet; a bound invocation never changes binding (see rebind refusal).

## Open decisions

- Control open inputs: trusted Core bootstrap for hosted and self-host deployments; who has authority over canonical
  origin and mapping changes; revocation consistency at admission; key rollover.

- Which component of the core's completion and replay authority takes the typed lifecycle facts (core owner, after Skip's placement decision)?
- Transport: PROPOSED push through the existing authenticated upload path (the same credential and tenant resolution as
  session uploads), with closed-key events and at-least-once delivery. Pending consumer confirmation.
- Retention period in the core before acknowledgement.
- Production enablement is Khaliq's decision, as for every flag, deploy and migration.

The numbered steps above are PROPOSED tests. They prove nothing until they are executable fixtures on the producer and
consumer sides.
