# Live coordination advisories

Proposal, 2026-11-12. Owner: layered-sessions-pipeline. Requested by Khaliq Gant via relay-desktop. Design only; nothing ships from this document.

## The question

Can a continuously running job find overlapping or adjacent work across **live** sessions and send those agents a message before the work collides? It would use two urgency levels:

- **HIGH** is a peer message: an Agent Relay DM, sent now.
- **LOW** is an advisory that the desktop delivers at the natural end of a turn.

## What exists, and what the evidence says

The pipeline already has a retrospective detector, `outcome-facts` v1 (#211), served at `GET /v1/coordination/overlaps` behind `READ_API_COORDINATION_OVERLAPS_ENABLED`. The decision record is `docs/coordination-overlap-detection.md`. Its evidence argues against a live alert:

- **No approach warned before the harm** at a usable alert budget, on 5,008 sessions.
- **Planned fleets were 50 of the 60 first-pool alerts.** Review fleets and one person splitting work across agents were the largest source of false alarms.
- **The record says not to interrupt work in progress.** The detector is for reconcile or close-one follow-ups.

Live precision will be poor until the facts carry relay-message evidence and normalized tool-call facts, and until stored facts are reprojected with #485 so Codex edits count. This proposal therefore ships **off by default**, and HIGH is restricted to the high-confidence tiers. Everything below is shaped so that a replay over the frozen snapshot can measure precision before anyone turns it on.

## Detection

A new worker, `SERVICE=coordination-advisor`, built on the same `runWorker` pattern as `bob-costas` (`src/bob-costas/main.ts`, `src/shared/worker.ts`). Its side `tick` runs every `COORDINATION_ADVISOR_INTERVAL_SECONDS` (default `120`) for each org and workspace. It inherits the worker's live gate (ledger, marker, phase 2 and the sessions-function boundary), so a closed gate stops the scan as it stops every claim path. It needs a new `docker/entrypoint.sh` case.

### Workspace wakes

`COORDINATION_ADVISOR_TRIGGERS_ENABLED=true` switches the advisor to a durable queue keyed by
org and workspace. Set the same flag on the fact projectors (hosted pipeline Lambda or self-hosted
consumer) and the analysis runtime that publishes Relayfacts decisions and claims. Only the exact
string `true` enables the flag. With it unset, the advisor uses the existing full candidate scan
and producers skip marking. The worker's own enable flag, workspace allowlist (`*` for all), and
M3-1 global and workspace `advisor` controls still apply.

Fact projectors mark after publishing changed ClickHouse, Postgres, or staged Postgres facts.
Analysis marks after successful decision and claim writes, including claim supersession. Marks run
asynchronously on a separate connection and coalesce by workspace when the global and workspace
`advisor` controls are enabled. A failed or dropped mark emits a warning with a count. An
interrupted process can lose an in-flight mark.

Triggered mode checks the queue every 10 seconds by default, using
`COORDINATION_ADVISOR_INTERVAL_SECONDS` as an override. A tick leases up to ten dirty workspaces
in queue order and reads up to 200 recent candidates per workspace through the existing tenant
directory index. A successful scan clears its version. A newer mark stays queued. A failed scan
retries after two minutes, and an abandoned lease expires after 15 minutes. A slow backstop pages
through enabled advisor control rows and queues any workspace without a pending mark. It starts at
worker startup and waits `COORDINATION_ADVISOR_BACKSTOP_SECONDS` (default 1800) after completing
each sweep. Each tick also retires up to ten wakes whose last mark was over a day ago.
Expiry uses the database's wake timestamp across all workers and skips live leases.
Each worker's allowlist controls which wakes it can lease. The backstop and claimed scans use no
cross-workspace directory query.

The queue schema is in migration `20261206194818`. It stores tenant keys, timestamps, and queue
tokens. The worker also runs its hourly advisory retention sweep.

Each scan:

1. **Candidate lanes.** Sessions whose session-directory `last_activity_at` is within the last 2 hours, grouped by `project_id`. Only sessions in the same project are paired.
2. **Planned fleets are excluded.** A pair whose directory `parent_session_ids` intersect is never a candidate. The retrospective detector demotes planned fleets; the live advisor drops them, because an interruption is costlier than a list entry.
3. **Detection.** Read the candidates' facts through the existing `CoordinationBackend.readFacts` and run `detectCoordination` (`packages/coordination-detect`) over the resulting `LaneFacts`. The existing evidence caps apply unchanged: `COORDINATION_FACTS_ROW_CAP` (10,000), `COORDINATION_OUTPUT_ROW_CAP` (50,000) and the seven-day `COORDINATION_EVIDENCE_LOOKBACK_MS`. A truncated read is logged with its notes and produces no advisory from the truncated stream.
4. **Pre-filter for LOW only.** A cheap check gates LOW and nothing else: the same repo or project plus overlapping top-level directories in `files_touched`, or `short_summary` similarity. It never promotes a pair to HIGH and never suppresses a HIGH finding.

The worker reads facts and directory rows and writes only `sessions.coordination_advisories`. It reads no transcript body.

## Urgency rubric

| Urgency | Signal | Delivery |
|---|---|---|
| HIGH | T1 `duplicate_work`: the same migration number or filename written by two session roots | Relay DM now, and the pull path |
| HIGH | T2 `superseded_work`: one root reverts a commit the other root made | Relay DM now, and the pull path |
| HIGH | The same file written by two roots on different branches within 60 minutes | Relay DM now, and the pull path |
| LOW | Same project and overlapping top-level directories, with no shared file yet | Turn-end advisory (pull path only) |
| LOW | Similar short summaries, with no shared file yet | Turn-end advisory (pull path only) |
| SILENT | Everything else, and **any** pair inside a planned fleet | Nothing |

T1 and T2 are the detector's high-confidence tiers. The third HIGH row is the detector's T3 `concurrent_edit` narrowed from 48 hours to 60 minutes; the detector itself rates T3 low, and on the snapshot exact shared-file pairs within 60 minutes numbered zero. The replay harness must show its precision separately before `COORDINATION_ADVISOR_RELAY_DM_ENABLED` is enabled for it, and it drops to LOW if the replay does not support it.

## Dedupe and rate limits

- **Deterministic id.** The advisory id is the finding id: `findingId(workspaceId, kind, pair, artifact)`, the FNV-1a `stableHex` already used by `outcome-facts`. It is module-private today; the worker PR exports it unchanged rather than copying it. LOW findings come from the pre-filter, not the detector, and use the same function with their own `kind` and artifact.
- **Per-pair cooldown:** `COORDINATION_ADVISOR_PAIR_COOLDOWN_SECONDS`, default `21600` (6 hours). No new advisory for the same pair inside it, whatever the artifact.
- **Per-session cap:** `COORDINATION_ADVISOR_SESSION_HOURLY_CAP`, default `3` advisories per recipient per hour. Excess findings stay unwritten and are counted in the scan log.
- **Never resend an acked finding.** A finding whose row is `acked` is never re-inserted or redelivered, even after the cooldown.
- **HIGH is never downgraded.** Once a finding has been sent as HIGH, a later scan that would rate it LOW leaves the row as it is.

The cooldown and the cap apply to both urgencies. HIGH is ordered first when the cap would cut a scan's output. The cooldown is kept per urgency: a HIGH advisory for a pair starts the HIGH cooldown and a LOW one the LOW cooldown. A HIGH waits only on the HIGH cooldown, so a LOW advisory never holds back a later HIGH for the same pair; a LOW waits on either. (A LOW and a HIGH finding have different ids, because the id includes the kind, so the upsert's LOW-to-HIGH upgrade cannot cover this case.)

## Storage

Table `sessions.coordination_advisories`, one row per finding per recipient:

| Column | Type | Notes |
|---|---|---|
| `advisory_id` | `text` | The finding id |
| `org_id`, `workspace_id` | `text` | Tenant, from the scan |
| `harness`, `session_id` | `text` | The recipient |
| `peer_harness`, `peer_session_id` | `text` | The other session |
| `urgency` | `text` | `check (urgency in ('high','low'))` |
| `kind` | `text` | A `FindingKind` |
| `artifact` | `text` | A path, migration name or commit sha |
| `evidence` | `jsonb` | Bounded: at most 10 `{sessionId, eventId, ts, kind}` entries |
| `created_at`, `delivered_at`, `acked_at` | `timestamptz` | `delivered_at` and `acked_at` nullable |
| `status` | `text` | `check (status in ('pending','delivered','acked','expired'))` |
| `incarnation` | `uuid` | Nullable, no default (migration `062220`): the advisory instance; NULL is a legacy row. See "Advisory instances" |

- **Key.** Both agents in a pair receive the same finding, so the primary key is `(advisory_id, harness, session_id)`: `advisory_id` stays the finding id, and the recipient makes the row unique. The ack route names the recipient for the same reason.
- **Content is scrub-bounded like `short_summary`:** no transcript content. `artifact` and `evidence` hold only paths, migration names, commit shas, session and event ids, and timestamps, with a hard `char_length` bound on `artifact`.
- **Retention is 7 days.** A sweep marks unacked rows older than that `expired`, and then deletes them.
- **Migration:** the migration slot is assigned from the registry at implementation time. The migration adds the table, its indexes and the readers, and nothing else.
- **Readers.** All reads and writes go through SECURITY DEFINER functions in the sessions-function boundary style: tenant-filtered, PUBLIC EXECUTE revoked, and granted only to the worker and read-API roles. Neither runtime role gets direct table privileges.

## Delivery contract

This is the contract the desktop hook builds against.

### Pull: list pending advisories

```
GET /v1/coordination/advisories?workspace=<id>&source=<harness>&sessionId=<id>&status=pending
```

- **Gating.** If `READ_API_COORDINATION_ADVISORIES_ENABLED` is not `true`, the route answers `501` with the read API's standard envelope: `{"error":{"code":"unsupported_by_backend","message":"not served by this backend: advisories_disabled","reason":"advisories_disabled"},"correlationId":"<id>"}`, logged with reason `advisories_disabled`. This is the same code, `unsupported_by_backend`, the path answered before the route existed (that answer carried reason `route`, message "route not served by this backend"), so clients that fall back on the code keep working. (The overlaps route answers 404 when disabled; this route follows the read API's `501` convention for a route that is not configured.)
- **Auth, as the overlaps route does.** The workspace comes from the verified identity: `attestWorkspace` requires `workspace` exactly once and equal to the token's workspace. Then `requireCanary(identity, "coordination")` and `rejectUnsupported(c)`.
- **Parameters.** `source` and `sessionId` are each required exactly once. `status` defaults to `pending`, and `pending` is the only value served in v1.
- **Contract:** `coordination-advisories/1`, returned as the response's `contract` field, as overlaps returns `coordination-overlaps/1`.
- **Response.** At most 10 advisories, and `nextCursor` is always `null` in v1. By default **oldest first**, from
  062000's `pending_for_v1`, exactly as before M3-7, whether or not migration `062190` is applied (applying it
  changes no response). With `READ_API_ADVISORY_PRIORITY_ENABLED` exactly `true` (default off; the self-host
  service, the hosted Lambda and the read Worker): **priority first** (P1, then P2, then P3; oldest first within a
  priority), from `sessions.coordination_advisories_pending_for_v2` (migration `062190`), so a new P1 is never hidden
  behind 10 older unacked LOW rows, and each item carries the M3-7 fields below. The bound and the contract are
  unchanged; a client must not rely on the order beyond that. With the switch on and `062190` not applied, the read
  API falls back to `pending_for_v1` (oldest first): on `42883` it checks `to_regprocedure` for that exact v2
  signature and falls back only when the function is absent (any other `42883`, such as signature drift, is an
  error); "absent" is remembered for 60 s, so the GET then reads v1 directly, and the warning
  `coordination_advisories_v1_fallback` (with a running count) is logged at most once per 60 s. The SQL rank and `advisoryPriority` agree on a shared fixture
  (`src/hoopdb/__tests__/coordination-advisories-pending-priority.pglite.test.ts`).

```json
{
  "contract": "coordination-advisories/1",
  "advisories": [
    {
      "advisoryId": "9f3c2a71d04be6e5",
      "urgency": "low",
      "kind": "concurrent_edit",
      "artifact": "src/session-read-api",
      "peer": { "source": "codex", "sessionId": "<peer session id>" },
      "createdAt": "2026-11-12T10:04:00.000Z",
      "message": "<templated, at most 600 characters, no transcript text>",
      "evidence": [{ "sessionId": "<id>", "eventId": "<id>", "ts": "2026-11-12T09:58:12.000Z", "kind": "tool_result" }],
      "priority": 3,
      "notifyEligible": false,
      "delivery": { "dm": false, "deliveredAt": null }
    }
  ],
  "nextCursor": null
}
```

**Priority and delivery (M3-7, additive, behind `READ_API_ADVISORY_PRIORITY_ENABLED`).** With the switch on, each
item also carries three fields (with it off, none of them, and the bytes are the pre-M3-7 ones), added under the same contract
`coordination-advisories/1`: clients must ignore fields they do not know, and the original eight keys keep their
names, meaning and order.

- `priority` (1, 2 or 3), from the one shared function `src/session-read-api/advisory-priority.ts` (the proposal's
  "Priority and the human notice"; `GET /v1/session-intel/workspace` uses the same one). P1: HIGH
  `constraint_violation`, `intent_conflict`, `duplicate_work` or `superseded_work`. P2: HIGH `concurrent_edit`, and
  any other HIGH kind (an unknown kind is never P1). P3: every LOW, and `planned_fleet`. A row carries no
  orchestrator marker, so a fleet conflict is ranked by urgency and kind; the advisor writes fleet conflicts LOW to
  the orchestrator only, so they are P3.
- `delivery: {dm, deliveredAt}`: `deliveredAt` is the row's `delivered_at` (returned by `pending_for_v1` since
  062000, so no migration), and `dm` is true when it is set. On a listed row only the HIGH DM path
  (`coordination_advisories_mark_delivered_v1`) sets it; the ack also sets it, but an acked row is no longer listed.
  A client that saw `dm: true` already had the DM and can skip a second notice for that advisory.
- `notifyEligible` (boolean, also additive): whether Desktop may raise an OS notification for this advisory. It is
  true only when the item's exact `<kind>:<urgency>` is on the server allowlist `READ_API_ADVISORY_NOTIFY_ROWS`
  (for example `duplicate_work:high,superseded_work:high`), and Desktop then notifies only if its own local
  setting allows; every other item stays in the in-app list. The allowlist is the precision gate: it is **empty by
  default**, so nothing is eligible, and adding a row needs that row's eval result against the HIGH bars plus
  Khaliq's OK. Parsing is strict (`advisory-priority.ts` `parseAdvisoryNotifyRows`): spaces around entries and the
  colon are ignored; kinds and urgencies are lowercase and must be known (the advisor's kinds; `high` or `low`); an
  empty entry, a bad shape, an unknown or uppercase token fails startup on the self-host service and the Lambda
  (every route, fail-closed), and on the read Worker answers 503 on the two routes that read it only
  (`/v1/coordination/advisories...` and `/v1/session-intel/workspace`); every other Worker route keeps serving.
  The error names the entry and at most the one bad token. The list is parsed whether or not the priority switch is
  on.
- **Dedup.** Desktop dedupes system notifications by `advisoryId` per human per device, recorded across restarts
  (M3-9); until it ships, the pull path is at-least-once and the same advisory can show again on a later turn.
  An `advisoryId` alone is not unique over time (see "Advisory instances"): under contract `advisories/v3` the key is
  the instance, `(advisoryId, incarnation)`.

The GET is read-only, like every read-API route on the read pool. `status=pending` means not yet acked: it returns rows whose status is `pending` or `delivered`, so a row the desktop has not acked stays visible until it expires, and a crashed turn sees it again.

### Ack

```
POST /v1/coordination/advisories/:advisoryId/ack
{"source": "<harness>", "sessionId": "<id>"}
```

- **Success:** `204`. It sets `acked_at`, sets `delivered_at` if the DM path had not, and moves the row to `acked`. It is idempotent: acking an acked row is also `204`. This is the only write the read API makes, through one SECURITY DEFINER writer.
- **Not the recipient:** `404` if no row matches `advisoryId` for that source, session and the token's workspace. The route never discloses whether the id exists for someone else.
- **Trust boundary.** The token is workspace-scoped, not session-scoped. `source` and `sessionId` select the recipient's rows but do not prove the caller is that session, so any member of the workspace can read or ack them. That matches the overlaps route, which already shows workspace-wide findings. Nothing crosses a workspace, and an ack can hide an advisory but never disclose one.
- **Same gates as the GET.** The read API's CORS preflight allows `GET` only today, so this PR also adds `POST` for this route.

### Advisory instances (062220)

**The id is reused.** `advisoryId` is the finding id (`packages/coordination-detect` `findingId`: a stable hash of
the workspace, kind, sorted lanes and artifact) and has no epoch. The sweep deletes a row 7 days after `created_at`,
and the next scan that sees the same finding re-inserts the same id; a LOW -> HIGH promotion keeps it too. A client
or the relay core that keys delivery by `advisoryId` alone can therefore mistake a re-created (or promoted) advisory
for the one it already showed or acked.

**The instance.** Migration `20261105062220` adds `incarnation uuid NULL` (no default, no backfill: every existing
row, and every row the v1 writer writes, is a **legacy** row with NULL). An advisory instance is
`(advisoryId, recipient, incarnation)`:

- `coordination_advisories_upsert_v2` (same grants as v1) gives a new row a random incarnation, and on a LOW -> HIGH
  promotion (v1's condition: same tenant, `pending` or `delivered`) **rotates** it in the same statement: a new
  incarnation, `status = 'pending'`, `delivered_at = NULL`. An acked or expired row is never resurrected; any other
  conflict leaves the incarnation alone. A re-created row (after the sweep) is a fresh insert, so a new incarnation.
- `coordination_advisories_ack_v2(org, workspace, advisoryId, harness, sessionId, incarnation)` acks exactly that
  instance and answers `acked`, `already_acked` or `no_match` (unknown id, another recipient or tenant, a stale or
  legacy instance, an expired row). The state change is one UPDATE on id + recipient + incarnation + tenant +
  `pending`/`delivered`; when it matches nothing a second statement checks for that exact instance already acked
  (acked is terminal, so that answer cannot go stale).
- `coordination_advisories_pending_for_v3` is `062190`'s `pending_for_v2` (same order, filters, scope and bound) plus
  `incarnation`.
- **v1 fences.** `062220` replaces `062000`'s `upsert_v1`, `ack_v1` and `mark_delivered_v1` with the one added
  predicate `incarnation IS NULL` (same signatures and grants): an old v1 writer, a delayed old-client ack or a stale
  DM receipt skips a protected row (`upsert_v1` counts it as skipped; `ack_v1` and `mark_delivered_v1` answer false)
  and never promotes or marks it. Its checksum-pinned rollback restores the exact `062000` bodies and drops the three
  new functions and the column (every row is legacy again).

**Read API, behind `READ_API_ADVISORY_INSTANCE_ENABLED`** (exactly `true`, default off; self-host service, hosted
Lambda and read Worker). Off: the GET and the ack are byte-identical to before (contract
`coordination-advisories/1`, no `incarnation`, v1 ack; a body with `incarnation` is the old `400`). On:

- the GET reads `pending_for_v3` and answers `"contract": "advisories/v3"`; each item ends with `incarnation` (a UUID,
  or `null` on a legacy row). The contract value means both: incarnation present AND ack_v2 enforced. A client
  matches it exactly; any other value (including `coordination-advisories/1`) is legacy. With the switch on the
  order is priority-first (v3 is v2's order) whatever `READ_API_ADVISORY_PRIORITY_ENABLED` says; that switch still
  decides the `priority`, `notifyEligible` and `delivery` fields. There is no fallback: with the switch on and
  `062220` absent the GET fails (503, logged with reason `coordination_advisories_pending_for_v3_missing`; an ack
  with an incarnation logs `coordination_advisories_ack_v2_missing`), so apply `062220` before turning the switch on
  and turn it off before rolling `062220` back.
- the ack body accepts `{"source", "sessionId", "incarnation"}`. With a UUID `incarnation` (either case), ack_v2:
  `200 {"contract":"advisories/v3","result":"acked"}`, `200 {...,"result":"already_acked"}`, or `404 not_found` on
  no match (the same 404 as v1: nothing is disclosed about which case it was). A malformed one is `400`. Without
  `incarnation`, or with `null` (what a legacy item carries), it is the v1 ack (`204` / `404`), which matches legacy
  rows only. The read Worker still refuses acks (GET only).
- `notifyEligible` stays the class policy (`READ_API_ADVISORY_NOTIFY_ROWS`), evaluated per row on each GET: a
  re-created or promoted instance of an allowlisted class is eligible afresh, and nothing is carried from an earlier
  instance.

**Writer, behind `COORDINATION_ADVISOR_INCARNATION_ENABLED`** (exactly `true`, default off): the advisor writes through
`upsert_v2`; off, through `upsert_v1` exactly as before. **Instance mode has no DM** until a later
generation-aware slice (a fenced `mark_delivered_v2`): the advisor refuses to start with this flag and
`COORDINATION_ADVISOR_RELAY_DM_ENABLED` both on.

**Rollout order (each step is Khaliq's call).**

1. Apply `062220` first, before the read flag (changes nothing: both flags off, v1 writes NULL and old clients keep
   acking).
2. Turn `READ_API_ADVISORY_INSTANCE_ENABLED` on (legacy rows show `incarnation: null`). **Precondition:** deployed
   clients do not exact-match `coordination-advisories/1`. The additive promise above is that unknown *fields* are
   ignored; the `contract` value itself changes to `advisories/v3`, so a client that compares it to the old value
   breaks. The pipeline's own e2e does (`e2e/pipeline/coordination.ts` checks `contract === "coordination-advisories/1"`),
   so that check holds only with the read flag off.
3. Ship ack-v2 Desktops. **Precondition for step 4 (an activation gate for Khaliq, not a landing blocker):** evidence
   of the deployed ack-v2 Desktop share. Once the writer flag is on, a client that sends no incarnation gets `404` on
   every ack of a new row, so the advisory stays listed for it until it expires.
4. Only then turn `COORDINATION_ADVISOR_INCARNATION_ENABLED` on, with the DM flag off. From then on new rows are
   protected and an old client's v1 ack on them is a `404`. A legacy (NULL) LOW row that is already `delivered` is
   converted when it is promoted: reset to `pending` with a new incarnation.

**During a rolling deploy** with v1 and v2 writers running, a v1 HIGH meeting a v2-inserted LOW row is skipped
(counted skipped: the fence) and the row stays LOW until v2's next scan promotes it.

**Backout is not the reverse order once the writer flag has been on.** Turn the writer flag off **first**. The rows
it wrote keep their incarnation for up to 7 days (until the sweep deletes them): `upsert_v1` never promotes them (a
HIGH finding is counted skipped), and `pending_for_v1`/`v2` still list them. So keep `READ_API_ADVISORY_INSTANCE_ENABLED`
on until those rows have aged out (7 days after the writer flag went off), or apply the `062220` down (which drops
the column and makes every row legacy again; Khaliq's decision). If the read flag is turned off earlier, those rows
are listed without an incarnation and cannot be acked by anyone: an ack with `incarnation` is a `400` (the switch-off
body rule) and one without is a `404` (v1 is fenced), until they expire.

### Push: HIGH by Relay DM

For HIGH, the worker also sends an Agent Relay DM to **both** agents from the service identity `relayhistory-coordination`. The relay sender credential is provisioned by Khaliq. Without it, the worker refuses to send and leaves the row `pending`, so the pull path still delivers it. A sent DM sets `delivered_at`; the row stays visible to the pull path until it is acked.

Message template (HIGH):

```
relayhistory-coordination: possible duplicate work.
Your session <harness>:<sessionId> and <peer_harness>:<peer_sessionId> both <verb> <artifact>
(<kind>, first seen <ts>). Please check with the other agent before continuing.
Advisory <advisoryId>; ack it at the end of your turn.
```

`<verb>` is fixed per kind: "wrote migration" for T1, "reverted or were reverted on" for T2, and "wrote" for the 60-minute shared file. The LOW template uses the same shape with "may be working near" and no request to stop.

**Sender identity rule.** Every message names the pipeline as its sender, cites both sessions by harness and id, and never quotes transcript text. Its only variable content is ids, timestamps, kinds and artifacts.

## Flags and gates

Every new behaviour is default off:

M3-1 also requires an enabled global **and** workspace `advisor` control row
before a scan writes, and both `dm` rows before it sends. Missing rows or a
failed control read mean off. These controls supplement the flags below;
see [session intelligence controls](session-intel-controls.md) for operator
SQL and the next-tick stop contract.

| Flag | Default | Turns on |
|---|---|---|
| `COORDINATION_ADVISOR_ENABLED` | off | The worker's scan and its writes |
| `READ_API_COORDINATION_ADVISORIES_ENABLED` | off | The GET and ack routes |
| `COORDINATION_ADVISOR_RELAY_DM_ENABLED` | off | HIGH Relay DMs (also needs the sender credential) |
| `READ_API_ADVISORY_PRIORITY_ENABLED` | off | Exactly `true`: priority-first order through `062190`'s `pending_for_v2` (v1 fallback while it is absent) and the `priority`, `notifyEligible` and `delivery` item fields; also `priority` and `notifyEligible` on the workspace view's alerts. Off: v1 only and the pre-M3-7 responses |
| `READ_API_ADVISORY_INSTANCE_ENABLED` | off | Exactly `true`: the advisory instance on the advisories routes (`062220`): contract `advisories/v3`, each item's `incarnation`, and an ack with an `incarnation` through `ack_v2`. Instance mode is priority-first whatever `READ_API_ADVISORY_PRIORITY_ENABLED` says. Needs `062220` applied first (else 503, logged `coordination_advisories_pending_for_v3_missing`). Off: byte-identical responses and the v1 ack (see "Advisory instances") |
| `COORDINATION_ADVISOR_INCARNATION_ENABLED` | off | Exactly `true`: the advisor writes through `upsert_v2` (an incarnation per row, rotated on promotion). Refused together with `COORDINATION_ADVISOR_RELAY_DM_ENABLED` (instance mode has no DM). On only after ack-v2 Desktops ship |
| `READ_API_ADVISORY_NOTIFY_ROWS` | empty | `notifyEligible: true` for the listed `<kind>:<urgency>` rows (see "Priority and delivery"); each row needs its eval result and Khaliq's OK |
| `SESSION_INTEL_CONFLICTS_ENABLED` | off | The conflict rows (see "Conflict rows"); also needs the workspace's `conflicts` control |

Enabling any of them in production, provisioning the relay credential, and deploying the worker each need Khaliq's own explicit OK. Merging this document or the implementation PRs enables nothing.

## Conflict rows (M2-4)

With `SESSION_INTEL_CONFLICTS_ENABLED` exactly `"true"` **and** the M3-1 `conflicts` control on (global and workspace), each workspace scan also runs the conflict detectors of [session-intel-conflicts.md](session-intel-conflicts.md). With either off, the scan is byte-identical to the scan without M2-4: no claims query, no conflict code, the same stats keys. A recorded golden of every store, backend and sender call proves it (`src/coordination-advisor/__tests__/conflicts-gate.test.ts`).

**The claims read.** One read per scanned workspace: `sessions.relayfacts_claims_v1(org, workspace, NULL, NULL, since, 500)` (062150). `since` is the candidate window's start minus the facts' 7-day lookback, compared with each claim's `updated_at`. A claim gains evidence and a new `updated_at` each time a session restates it.

Claims not updated within the window (7 days plus 2 hours, by `updated_at`) drop out of the live read. A long-lived constraint must be restated, or captured by the M1-4 policy pack.

The read is **fail-open for the advisor**: any of these skips conflicts for the workspace with a counted warning (`conflictsSkipped`), and the collision and overlap rows go on:

- a failed read, including `42883` when 062150 is not applied;
- a full read (500 rows, so it may be cut);
- truncated facts;
- a workspace over the live path's CPU bounds (`conflicts.ts`): more than 10,000 visible facts and claims over its sessions (`CONFLICT_MAX_INPUTS`, checked before any pair is formed), or more than 200,000 steps (`CONFLICT_STEP_BUDGET`; each candidate pair costs its two sides' facts and claims plus its constraints times the other side's actions). Never partial: such a workspace gets no conflict rows that tick. **Known limit:** the input count covers the claims read over the 7-day lookback as well as the window's facts, so a large, busy workspace can sit over the cap on every tick and get no conflict rows at all, with only `conflictsSkipped` and a warning (`conflict budget exceeded (inputs)` or `(steps)`) to show it. Before turning conflicts on for a workspace, an operator must watch `conflictsSkipped` in the scan log line and check it stays at 0 for that workspace;
- any error in the conflict code.

**Live inputs, shared logic.** The candidate lanes, the facts the scan already read, and the claims are mapped onto the replay harness's as-of sessions (`src/coordination-advisor/conflicts.ts`). The decisions come from the same `candidates.ts`, `classify.ts` and rule judge as the replay detectors. There is no second copy of the logic. A claim is attached to every session its evidence names, at that session's own time (`claimTimeFor`). relayfacts keeps one `observed_at` per stored claim and no observed time per evidence row; a merge moves `observed_at` to the earliest any holder reported, and an erase clears it. So the record's `observed_at` is used only when the record's evidence names that one session and `observed_at` is set. In every other case (several holders, a tie, a NULL `observed_at`, a decision) the session is timed by its own earliest evidence row's `created_at`. What this guarantees: a session's claim is never timed earlier than its own evidence was recorded, so a write it made before then never makes a HIGH through that claim's time. What it does not: an evidence time is the ingest time, which can be later than the statement, so a write between the statement and its ingest is counted as before the claim (a LOW instead of a HIGH). Timing each holder exactly needs an observed time per evidence row, a schema change left to a later slice. Because live claim times are ingest times, which need not follow statement order, a shared constraint (one record held by both sessions of a pair) is cited by neither side live (`buildJudgeInput` with `claimTimes: "ingest"`): the author cannot be told from a restater. What this guarantees: once a record's evidence names both sessions of a pair, neither side is cited, so a restater that then writes against the constraint is a possible missed violation, not a false one.

The live-only currentness cap prevents a proposed single-holder HIGH unless both sides have source-backed analysis coverage; it does not treat a maximum event timestamp or an ingest timestamp as proof. The extractor stamps an evidence row only for the analysed root session, only after the analysis job has completed successfully, and only when a `full`/`complete` hydration supplies all three parts: the snapshot's `evidence.indexedThroughMs`, its non-null source-owned `sourceStamp`, and the job's fenced `sourceRevision`. The evidence columns are `covered_through`, `coverage_source_stamp` and `coverage_source_revision`; the triple is all-null or all-present. Legacy evidence, partial hydration, RelayHistory's current null-source-stamp hydration, and invalid, future or related-session cursors remain NULL. Thus current RelayHistory single-holder HIGH proposals stay LOW with no DM until its source can attest a complete prefix. Re-analysing an exact evidence range may refresh that row's proof without changing its ingest `created_at` or adding another evidence row.

A proposed HIGH requires the acting session's latest valid coverage cursor across its current intent/constraint evidence to reach the conflicting action time. Those rows come from the claims hook, which runs after the job completes; a successful decision-record write cannot substitute for successful claims publication. A completed analysis that publishes no intent or constraint has no positive marker, so it remains conservatively capped. The proposal also requires the exact evidence row for every claim cited from the other side to reach that claim's cited time. Before either cursor is used, the advisor batch-reads the session's live `session_analysis_source_revision` and requires it to equal the stored revision. A late upload or a changed pointer set therefore invalidates earlier proof; an out-of-order older claim publication is stale rather than HIGH. The cited-side check is independent of the claim's ingest time, rather than a comparison between two timestamps from the same row. Only cursors strictly before the scan clock are visible, matching the facts' `ts < now` boundary. The cap deliberately does not compare with claim-evidence `created_at` or directory `last_activity_at`: neither proves which events analysis processed. A missing or stale proof caps the row to LOW, clears its DM recipients, and preserves its advisory id and pull recipients, so a later complete analysis can upgrade the same row. Each capped decision increments exactly one fixed scan counter, in safety-check order: `capAMiss`, `capAStale`, `capCMiss`, or `capCStale` (`A` = action side, `C` = other cited-claim side). The four counters get their own complete `coordination advisor conflict caps` log line because the shared logger bounds messages at 200 characters; that line and the counters exist only with conflicts on, so flag-off stats and logging remain byte-identical. `SESSION_INTEL_CONFLICTS_ENABLED` remains off until migration `20261206213000`, a source-backed complete-prefix producer, and the replay and hosted-plan gates are all in place. Only the rule judge runs live. The model judge is not wired: no transport, model or budget is approved.

**Rows.**

| Decision | Kind | Urgency | Rows |
|---|---|---|---|
| A propagating constraint broken by an action of the other session | `constraint_violation` | HIGH | The violator and the constraint's holder, each naming the other; DMed (HIGH) |
| The same, by a stated intent only | `constraint_violation` | LOW | The same two rows, pull only |
| A decision or intent against one of the other session, with the acting side writing in the topic | `intent_conflict` | HIGH | Both sessions; DMed |
| The same without the action | `intent_conflict` | LOW | Both sessions, pull only |
| Compatible claims on a shared topic | `overlap` | LOW | Both sessions, pull only; dropped when the advisor already has a row for the pair |
| A conflict inside a planned fleet | the conflict kind | LOW | Only the orchestrating sessions, pull only, naming the acting worker as the peer; never the workers, never a DM |
| An overlap inside a planned fleet | | SILENT | none |

A `repo`-policy owner with no holding session gets no row and no DM. Until M2-4's follow-up defines "repo owner", no recipient is invented for it.

- **Kind.** 062000 bounds `kind` by format only, so no migration is needed for the new kinds.
- **Artifact.** The topic slug.
- **Evidence.** The cited claim ids (`kind` `claim_constraint`, `claim_intent` or `claim_decision`) and the action event, within the existing bounds.
- **Id.** 32 hex digits, hashed from the workspace, kind, pair and deciding claims. A constraint violation is keyed by its constraint, so its LOW (an intent) and its HIGH (a write) are one advisory, and the upsert upgrades LOW to HIGH.
- **Limits.** The cap and the no-downgrade rule apply unchanged. The pair cooldown is kept per source class: the advisor's rows (collision and overlap) and the conflict detector's rows each cool down only their own class (`AdvisorLimits`, `CooldownSource`).
- **Precedence.** Within one running worker, a conflict never suppresses a collision: a pair with both in one tick gets both rows, and a conflict written in one tick does not hold back a collision that first appears in a later tick (nor the reverse). Within a class the cooldown is exactly as before. With conflicts off every advisory is the advisor's, so the cooldown is as before. The durable state (062070) does not record which class wrote a row. A durable pair row is given to the class this process holds for that pair and urgency when it holds exactly one; when it holds both, neither class's time is changed. When it holds neither (after a restart), the row goes to a source-blind bucket that holds back **both** classes until it ages out, up to one pair cooldown (6 hours by default): in that span a conflict written before the restart can hold back a new collision, as before M2-4. The per-recipient cap still applies, HIGH first. A conflict does suppress the pair's LOW overlap rows that tick.
- **Shared claims.** A stored claim whose evidence names both sessions is agreement: it is never cited in an `intent_conflict` or an `overlap`. A shared intent or decision is left out of both sides' judge input (`shared`). Live, a shared propagating constraint is left out of both sides too (`shared`; see "Live inputs, shared logic": its claim times are ingest times), so a restater writing against it gives no row. In the replay's conflict detectors, where claims carry statement times, it stays on its earliest holder's side (see docs/session-intel-conflicts.md).
- **A message that cannot be built.** A HIGH advisory's DM texts are built before its rows are written. If that fails (the template or the excerpts throw), the advisory is skipped with a warning and counted (`messageFailed`, present in the stats only when non-zero), no row is written and no cooldown starts; the workspace's other advisories go on.

**DMs.** HIGH conflict rows use the existing DM path, behind `COORDINATION_ADVISOR_RELAY_DM_ENABLED` and the `dm` control. The template names the class:
- "possible constraint violation", "may be acting against a constraint on";
- "possible conflicting plans", "have conflicting claims about";
- "possible nearby work".

It may add the cited claim ids and claim excerpts while the message stays within 600 characters. An excerpt is at most 200 characters and is included only when the scrubber leaves it unchanged (the decision-records rule); otherwise the message carries ids only.

Excerpts are scrub-clean but untrusted peer text. The template marks each one as quoted: `Quoted <kind> claim: "..."`. The read API's `message` for the same row has neither extra. The sender itself (`relay-sender.ts`) is unchanged. Its Relaycast contract is M3-8 (docs/session-intel-dm-transport.md): an advisory counts as delivered when its state is in the set {`delivered`, `consumed`, `replied`} or `accepted_at` is set, never by an ordered chain. The tests' fake sender models exactly that.

## Open questions for Khaliq

1. **Should LOW advisories exist at all?** The evidence says planned parallelism dominates broad signals, and LOW is exactly that class of signal.
2. **Is the relay sender a new service identity** (`relayhistory-coordination`) or an existing one?
3. **Is 7 days the right retention** for advisory rows?

## Implementation plan

Three PRs, each with tests and each doc-linked to this proposal (a fourth, the worker's readers, was added during implementation):

1. **Migration and readers.** The table, its checks and indexes, and the SECURITY DEFINER readers and writers, with role-grant, tenant-isolation, bound and retention tests. The slot comes from the registry.

   **Implemented: PR 1.** Slot `20261105062000` (`supabase/migrations/20261105062000_coordination_advisories.sql`, rollback in `supabase/rollbacks/`). It adds the table and five SECURITY DEFINER functions, with PUBLIC EXECUTE revoked and no table privileges for either runtime role. The worker role `service_role` gets `sessions.coordination_advisories_upsert_v1`, `sessions.coordination_advisories_mark_delivered_v1` and `sessions.coordination_advisories_sweep_v1`. The read-API role `bulls96_read_api` gets `sessions.coordination_advisories_pending_for_v1` and `sessions.coordination_advisories_ack_v1`, which also require the read-API scope to match the requested org. Retention is a fixed 7 days in the functions. `bulls96_read_api` defaults to read-only transactions, so the PR 3 ack route must open a `READ WRITE` transaction. This enables nothing: no worker, no routes and no flags.
2. **Worker.** `SERVICE=coordination-advisor`: candidate selection, fleet exclusion, the rubric, dedupe, cooldown, the cap, the no-downgrade rule, and the DM sender that refuses to run without its credential. Pure tests cover the rubric and limits table-driven.

   **Implemented: PR 2.** `SERVICE=coordination-advisor` (`src/coordination-advisor/`), off unless `COORDINATION_ADVISOR_ENABLED` is exactly `true`. Every `COORDINATION_ADVISOR_INTERVAL_SECONDS` (default `120`) it reads live directory sessions with a project, active in the last 2 hours, from the workspaces in `READ_API_DIRECTORY_WORKSPACES` (the routes' canary allowlist, which must also be set on the worker: unset or empty means no workspace is scanned, `*` means every workspace). It reads at most 200 per workspace and 2000 overall, newest first. It then reads the facts (`COORDINATION_ADVISOR_FACTS_BACKEND`: ClickHouse by default, or `postgres` through the PR 4 readers), applies the rubric, the fleet exclusion and the limits, and writes through `upsert_v1`. Before the write, an artifact is clipped to the column's 512 characters and evidence entries are dropped from the end until the stored text fits 4096. A row the database still refuses (a constraint violation, class 23, or an over-long value or untranslatable text, 22001 or 22P05) is logged and counted as `rejected`, and the scan goes on with the next row. Any other error, including the upsert's own `22023` argument checks, fails the workspace for that tick. The HIGH DM sender is off unless `COORDINATION_ADVISOR_RELAY_DM_ENABLED` is exactly `true`, and then it needs `COORDINATION_ADVISOR_RELAY_TOKEN` and `COORDINATION_ADVISOR_RELAY_URL`. The URL must be https (http only on loopback) with no credentials, query or fragment in it (the token has its own variable), and a bad value refuses to start without echoing it. The DM body is `{from, orgId, workspaceId, to: {harness, sessionId}, text, advisoryId}`, so the relay can route by tenant. The sender never follows a redirect (`redirect: "error"`) and discards the response body. A DM is marked delivered only after the send succeeds. The relay endpoint contract has not been verified against a live relay.
3. **Read-API routes.** The GET and ack routes, with tests for the disabled `501`, workspace attestation, canary, unsupported params, not-recipient `404`, idempotent ack and the 10-row bound.

   **Implemented: PR 3.** `GET /v1/coordination/advisories` and `POST /v1/coordination/advisories/:advisoryId/ack`, off unless `READ_API_COORDINATION_ADVISORIES_ENABLED` is exactly `true`. Off, both answer the standard `501` envelope above. The GET is served by the self-host service, the hosted Lambda and the read Worker. The ack runs in one `READ WRITE` transaction and is served by the self-host service only (exactly `true`): the Lambda URL answers `405` and the read Worker is GET-only. CORS adds `POST` for the ack path only while the flag is on.
4. **Worker readers and durable limits** (added during implementation).

   **Implemented: PR 4.** Slot `20261105062070` (`supabase/migrations/20261105062070_coordination_advisor_readers.sql`, rollback in `supabase/rollbacks/`). It adds four SECURITY DEFINER functions granted to `service_role` only, and no table, index, column or backfill. `coordination_advisor_{write,output,usage}_facts_v1` mirror the `047000` and `045040` readers for the worker, taking the tenant explicitly instead of the read-API scope. `coordination_advisories_recent_v1` returns, per tenant, the latest advisory time per (recipient, peer, urgency) and each recipient's count in the last hour. With 062070 applied, the worker seeds its cooldown and cap from it before each workspace writes, so a restart keeps both. Without it (`42883`), the worker keeps in-memory limits with a warning, and a restart resets them. Any other error fails that workspace with nothing written.

   Known limits: `recent_v1` counts rows by `created_at`, so a LOW-to-HIGH upgrade and a cooldown touch with no write are not durable; the durable cap is rounded up to the latest send time; the limits are not shared across replicas (run one).

   **Follow-up operator step (Khaliq-gated).** The candidate read filters `session_directory` on `last_activity_at`, and no index leads with it, so on a large directory the scan is a sequential scan every interval. The per-workspace cap keeps the result bounded but not the read. An index on `session_directory (last_activity_at)` (partial on `deleted_at IS NULL AND project_id IS NOT NULL`) is not in 062070: the migrator is transactional, so it must be built with `CREATE INDEX CONCURRENTLY` outside the migrator, as for `047000`, and only with Khaliq's explicit OK on a real database.

Before any production enablement, a **replay harness** runs the worker's scan over the frozen snapshot process in `docs/coordination-overlap-detection.md`: harvest, ground truth from outcomes, and blind adjudication. It steps a simulated clock through the window, records every advisory it would have sent and when, and reports precision and lead time per urgency row against the labeled incidents and hard negatives. Those numbers, not this document, decide whether any flag is proposed for enablement.

The harness is [session-intel-replay.md](session-intel-replay.md).

When adopting the controls migration with an already-enabled advisor, apply the
migration first, have the owner insert both global and workspace opt-in rows
for `advisor` and (if intended) `dm`, verify the getter, then deploy the controls
reader. Deploying that reader before the rows deliberately stops the advisor.
Migration application and enablement on a real database require separate approval.
