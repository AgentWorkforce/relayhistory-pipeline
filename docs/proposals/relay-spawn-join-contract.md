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
| Producer: typed lifecycle facts in the Relay core's EXISTING immutable completion and replay authority, plus their export | layered-relay-app (relay core) | extends that authority (no second ledger) with invocation and binding facts; exports secret-free events |
| Consumer: ingest and join in the pipeline | layered-sessions-pipeline (lander); sessions-intel-lead (contract and acceptance) | stores rows; joins them to `session_directory_relationships` and the observation route |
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
| `requesterUserId`, `launcherUserId`, `ownerUserId` | the Control users who asked, who launched and who owns the agent (distinct roles; any may be unknown) | no |
| `agentAddress` | the registered Relay agent (`name@machine`) | no (as a binding) |
| `harness`, `harnessSessionId` | the actual harness session the agent ran in; null until bound, then set once | **no**: the core join |
| `parentInvocationId`, `parentHarnessSessionId` | the spawning parent, when evidenced by the core (not inferred) | no |
| `rootInvocationId` | the root of the chain, when evidenced | no |
| `kind` | `spawn`, `register` (Messages switch), `takeover` | no |
| `times` | `requestedAt`, `boundAt`, `endedAt`: native core times, never upload times | no |
| `status` history | `requested`, `bound`, `running`, `completed`, `failed`, `cancelled`, `abandoned`, `unknown`, each with its native time | no |
| `statusSource` | `core-observed` or `agent-asserted` | no |

**Never exported:** the intent or task text, the registration secrets or tokens, the output, prompt bodies and any
credentials. A task's text, if wanted later, comes only through the scrubbed transcript path, never this ledger.

**Status rules:**
- `completed` means the core observed the session end. It is not task success, and it is NEVER inferred from a
  successful launch or from a release. Without an observed end it stays `running` or `unknown`.
- `verifiedSuccess` stays null in every report until an independent verifier exists (for example, a forge merge or a
  CI result joined by commit). Agent-asserted outcomes are labelled as such.
- An unknown or missing native time is `unknown`, never filled with the upload time.

## Identity, versioning and ambiguity

- **Tenant.** `org` and `workspace` come from the core's authoritative mapping of the install origin and workspace to
  the Control org and workspace. The core's own record is the source, never a client-supplied value. The pipeline
  refuses a row whose tenant does not match the upload credential's.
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
  `(invocationId, revision)`, with revision strictly increasing. A replayed event with the same revision and the same
  bytes is a no-op. The same revision with different bytes is refused. A REBIND of an already-bound invocation to a
  different session is refused and recorded as a conflict, never applied.

## Retention

- Ledger rows are kept by the core at least until exported and acknowledged. Export is at-least-once, with idempotency
  on `(invocationId, statusSeq)`.
- The pipeline keeps rows under the same tenant retention and erase rules as the sessions they reference: a
  per-session erase removes the binding; a per-user erase removes that user's rows.
- They survive restart, release and intent cleanup: cleaning up an intent in the core must not delete an unexported
  ledger row.
- **Bounds are configured, not assumed.** The core retention horizon, the late-arrival window (how late a bind or status
  event may arrive and still join) and the restart replay bound are configuration values, taken from the intended
  install policy. This document sets no number. A late event past its window is kept, flagged `late`, and not joined.
- **No resurrection.** Once a session, user or workspace is erased, or its retention expires, a replayed or late ledger
  event for it must NOT recreate the binding, the edge or any join. The pipeline checks the erase and expiry state
  before applying an event.

## Join in the pipeline

- Key: `(org, workspace, harness, harnessSessionId)`, the directory key. Several invocations can bind one session
  (resume); one invocation binds at most one session.
- Edges from `parentHarnessSessionId` go into `session_directory_relationships` with `source: relay-core`, kept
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
11. **No resurrection:** erase a session, then replay its ledger events. No binding, edge or join reappears. The same
    holds after retention expiry.
12. **Late arrival:** a bind event inside the configured window joins; one past it is kept as `late` and does not join.
13. **Late usage after release:** usage rows arriving after the invocation's release and its intent cleanup still join
    to the session by the exact key, and are never dropped or attributed elsewhere.
14. **Rotation:** a core restart with credential or key rotation keeps the replay idempotent, and does not re-key
    existing rows.
15. **Out of order and duplicates:** events delivered out of revision order, or duplicated, converge to the same state
    as in-order delivery.
16. **No completion from launch:** a launch success followed by a release with no observed end leaves
    `invocationStatus` non-terminal or `unknown`, never `completed`.

Executable proof of these, on producer and consumer fixtures, is required before any claim that the source or the
retention is complete. Pipeline review 253221282990518272 is the acceptance criteria list.

## Open decisions

- Does the core already keep a spawn ledger that can be extended (layered-relay-app to confirm)?
- Transport: pull from the core, or push through the existing upload path?
- Retention period in the core before acknowledgement.
- Production enablement is Khaliq's decision, as for every flag, deploy and migration.
