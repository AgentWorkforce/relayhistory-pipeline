# Operator per-session erase: Control-to-ingest contract

Status: **implemented for synchronous canonical self-host, default off.** Khaliq ordered
per-session hard-delete implementation on 2026-11-11 (via infra-chief). The automatic
runtime, activation prerequisites, supported scope and explicit refusals are documented
in [operator-session-erase-runtime.md](operator-session-erase-runtime.md). Production
migration application, deployment, credentials, IAM and every flag activation still
need his separate explicit OK (AGENTS.md). Hosted/unbound runtimes retain the 501 stub.

This is the internal contract between **relay-control** ("Control") and **session-ingest** ("ingest") for
the hard delete of one session. It is a sibling of `docs/operator-session-erase-design.md` (the per-user
reset, HELD), not a dependency of it. Code: `src/session-ingest/session-erase.ts`.

## 1. Route and erase key

```
POST /internal/v1/session-erase/organizations/{orgId}/workspaces/{workspaceId}/sources/{source}/sessions/{sessionId}
GET  (same path)
```

- **The erase key is `(orgId, workspaceId, source, sessionId)`.** A session id is unique only per
  source, and one logical session can have several users, origins and machine pointers. The erase covers
  all of them.
- Each segment is percent-encoded by Control and decoded by ingest. A decoded id must be 1-512 UTF-8
  bytes, well-formed, and contain no control characters. Otherwise the answer is 400 `invalid_request`.
- **Control validates that the workspace belongs to the org, and that the caller may erase it,** before
  calling. Ingest never calls Control and never reads or changes membership.
- Host: session-ingest. It owns the only write role, `bulls96_session_ingest`. The hosted Worker and the
  self-host `SERVICE=session-ingest` register the same route, but only self-host is reachable in v1 (next
  paragraph).
- Internal only. The self-host edge must never route `/internal/*` (`docs/selfhost-composition.md`
  section 2, rule 6). The self-host wrapper forwards the route to the app **without** relaycontrol
  introspection, because the app checks its own bearer. It forwards only GET and POST; any other method is
  answered 405 (`Allow: GET, POST`) by the wrapper and never reaches the app.

**Ingress in v1: self-host only.** The hosted Worker is **not reachable** for this route in v1. It has no
URL, route or custom domain; its only ingress is relayhistory's `DELIVERY_INGEST` service binding, and
relayhistory must **not** forward `/internal/*` over that binding (a tenant-facing service must never proxy
to a route whose only guard is the bearer). Hosted stays 501 until a reviewed ingress decision names the
mechanism (for example a dedicated Control service binding, or an exact-path allowlist that strips tenant
identity headers) without breaking the stack's "only way in is the service binding" invariant. Before the
flag may be set on the hosted Worker, the Cloudflare stack (`stacks/cloudflare/session-ingest.ts`) must add
`secretsStoreSecret` bindings for `SESSION_ERASE_API_SECRET` and `SESSION_ERASE_API_SECRET_PREVIOUS`, named
to match `SECRET_NAME` so `assertNoSecretLiterals` covers them. Self-host is the only v1 ingress.

## 2. Authentication

- `Authorization: Bearer <SESSION_ERASE_API_SECRET>`. This secret is separate from every read or
  introspection secret, and it is never reused for anything else.
- `SESSION_ERASE_API_SECRET_PREVIOUS` is accepted during a rotation. This is pipeline-side only: Control
  always sends the current secret. Rotation order: set `_PREVIOUS` = old and the secret = new on ingest,
  switch Control, then remove `_PREVIOUS`.
- Each secret must be at least 32 characters and contain no whitespace at all (the bearer is a single
  token compared exactly), and `_PREVIOUS` must differ from the current secret. An invalid secret or flag
  value is a configuration error, handled per runtime:
  - **Self-host:** the process refuses to start (a deploy-time failure). The error names the variable,
    never the value.
  - **Hosted Worker:** the erase config is isolated. Its secrets are runtime-mutable Secrets Store values,
    so an invalid value must never take down delivery or the queue consumer. The Worker logs only
    `error_code: "session_erase_config_invalid"` (never the value), disables erase with reason
    `config_invalid`, and the erase route fails closed: **503** `{"error":"unavailable","feature":"session_erase"}`
    with `Retry-After`, before any auth or body read. Every other route keeps working.
- The compare is constant time (SHA-256 digests, `secretMatches` from `self-issued.ts`). A missing,
  malformed or wrong bearer is **401 `invalid_token`** with `WWW-Authenticate: Bearer`.
- Auth runs before the path shape is checked, so once the feature is enabled an unauthenticated caller
  learns nothing about the path shape. The 501 discloses only that the feature is off.
- The secret comes from the secret store (Worker Secrets Store binding, or a self-host Secret injected as
  env). It is never written to disk, logged or echoed.

## 3. Flag and gating

`SESSION_ERASE_API_ENABLED` must be exactly `1`. Unset, empty or `0` is off; anything else (`true`
included) is a configuration error (section 2). The secret is read and validated only while the flag is on,
so a dormant feature cannot take ingest down.

| Flag | Secret | Answer |
| --- | --- | --- |
| off (default) | any | **501**, nothing read, no auth |
| on | unset | **501**, nothing read, no auth |
| on | set | auth and validation, then the self-host service; unbound/hosted stays **501** |
| invalid value, or on with an invalid secret (hosted Worker only) | any | **503** `unavailable` with `Retry-After`, nothing read, no auth |

The exact 501 body, in every 501 case above:

```json
{"error":"not_implemented","feature":"session_erase"}
```

Nothing else changes with the flag off: no other route, middleware or log line is affected.

## 4. Request

POST body, JSON, at most **8 KiB** (413 `body_too_large` when declared or
streamed above it):

```json
{ "requestId": "<stable id from Control>", "actor": { "kind": "user" | "bootstrap", "id": "<actor id>" } }
```

- Exactly these keys, at both levels. Unknown keys, a wrong type, an empty value, or invalid UTF-8 or
  JSON give 400 `invalid_request`.
- `requestId` and `actor.id` are 1-128 UTF-8 bytes with no control characters. Control should send a
  UUID for `requestId`, and it must reuse it on every retry of the same erase.
- A request authorised by Control's bootstrap bearer (no user) carries the actor
  `{"kind": "bootstrap", "id": "bootstrap"}`; `"bootstrap"` is a valid actor id.
- GET has no body.

## 5. Responses

| Status | When | Body |
| --- | --- | --- |
| 200 | POST or GET, receipt `status: "completed"` | receipt |
| 202 | POST, receipt `status: "in_progress"` | receipt |
| 200 | POST or GET, receipt `status: "failed"` (a later POST retries it) | receipt |
| 400 | malformed path id or POST body | `invalid_request` |
| 401 | missing or wrong bearer | `invalid_token` |
| 404 | GET, no erase recorded for the key | `erasure_not_found` |
| 404 | the path is not the route's shape | `not_found` |
| 405 | any other method (`Allow: GET, POST`) | `method_not_allowed` |
| 413 | POST body above 8 KiB | `body_too_large` |
| 501 | flag off, secret unset, or hosted/unbound runtime | `not_implemented` |
| 503 | erase config invalid on the hosted Worker (section 2), a store is unavailable, or the owner cap is exceeded (section 7); `Retry-After` set | `unavailable` / `too_many_owners` / `unsupported_storage` |

- Every response from the erase route itself is flat: `{"error": "<code>", "feature": "session_erase"}`,
  including 404 `erasure_not_found` (agreed with the relay-control owner). The correlation id is in the
  `X-Correlation-Id` response header.
- **Exceptions** (answers that do not come from the erase route, in ingest's envelope shape
  `{"error": {"code", "message"}, "correlationId"}`):
  - the self-host wrapper's generic 5xx (500 `internal_error`, 503 `not_configured`) and the hosted
    Worker's 503 `not_configured`. Control maps any generic 5xx to its retryable 503
    `session_erasure_unavailable` (501 stays 501; only non-5xx surprises become 502);
  - the self-host wrapper's 405 for a method other than GET or POST (`Allow: GET, POST`);
  - a path whose decoded form holds a control character (`%0A`) matches no route and gets the app's
    generic 404 envelope. Control rejects such ids with 400 before calling, so this is defence in depth
    only and never reaches the pipeline from Control.
- **There is no 404 `session_not_found`.** A key with no pointer, ownership, directory or buffered row
  still gets the session fence and a receipt with zero counts. A 404 would leave an unfenced race with an
  in-flight first upload.
- Every 5xx is retryable; Control retries with the same `requestId`.

## 6. Receipt

Ids and counts only. No transcript content, title, summary, path or secret. At most **16 KiB**.

```json
{
  "orgId": "...", "workspaceId": "...", "source": "...", "sessionId": "...",
  "requestId": "...",
  "status": "in_progress",
  "requestedAt": "2026-01-01T00:00:00.000Z",
  "completedAt": null,
  "unreadable": true,  "unreadableAt": "2026-01-01T00:00:00.100Z",
  "bytesErased": false, "bytesErasedAt": null,
  "uploadsFenced": true,
  "legacyScope": "excluded",
  "artifacts": { "transcriptObjects": { "count": 3, "state": "pending" }, "...": {} },
  "failure": null
}
```

- `orgId`, `workspaceId`, `source` and `sessionId` echo the requested erase key exactly (the decoded path
  values), including the requested `workspaceId` and `source`.
- `status`: `in_progress | completed | failed`.
- `unreadable` / `unreadableAt`: the session is permanently fenced and its exact authenticated
  read routes return 404. Set when the fence transaction commits; physical object and search
  cleanup continues asynchronously. Direct object access requires its existing credentials until verified deletion.
- `bytesErased` / `bytesErasedAt`: every store's delete has been **verified** (not merely issued).
- **`status: "completed"` if and only if `unreadable` and `bytesErased` are both true**, and then
  `completedAt` is set. Otherwise the status is `in_progress` (or `failed`).
- `uploadsFenced`: true only after the fence transaction commits. From then on no claim, commit or index
  write can recreate the session (once lane B's M2 is enforced).
- `legacyScope`: always `"excluded"` in v1 (section 9).
- `failure`: `null`, or `{ "step": "<artifact key or fence>", "code": "<static code>", "retryable": true }`.
  `failure.step` and `failure.code` each match `^[A-Za-z][A-Za-z0-9_.-]{0,63}$`.

`artifacts` has exactly these keys. Each value is `{ "count": <integer >= 0>, "state": "done" | "pending" | "not_applicable" }`.
Counts preserve recorded evidence across retries; external-store counts are conservative observed
counts, not an exact billing inventory after an ambiguous provider response. Completion is determined
by fresh absence verification, never by a count alone.

| Key | Store |
| --- | --- |
| `transcriptObjects` | transcript objects under the session prefix, live pointer JSON, replay and projection pages |
| `stagedObjects` | staged and buffered batch objects (outside the session prefix) |
| `bufferedBatches` | buffered batches naming the session |
| `bufferedRows` | buffered ClickHouse rows (`origin='buffered'`) |
| `pointerRows` | `session_index` pointers (every user, origin and machine) |
| `ledgerRows` | ownership, revision and publication rows |
| `directoryRows` | `session_directory` and its companion tables |
| `catalogRows` | desktop catalog projections |
| `largeReadJobs` | large-read jobs and scope errors |
| `searchDocuments` | search index documents (Postgres or OpenSearch) |
| `briefDocuments` | brief search documents |
| `summaries` | short summary and history summaries |
| `briefs` | session briefs, wakeups and attempts |
| `replayPublications` | replay publication rows |
| `analysisPublications` | analysis publication rows and payload objects |
| `historyDerivedObjects` | history-derived objects |

Fence records (session fence, `upload_deletions`, acquisition owners, the receipt itself) are kept by
design and are not artifacts.

A `completed` receipt carries **exactly these 16 artifact keys, none of them `pending`**.

**Control's checks:** a receipt with `status: "completed"` and any `pending` key is invalid; Control
treats it as a **502** from ingest and keeps polling. The same applies to `completed` with
`unreadable` or `bytesErased` false, or with an unknown or missing artifact key.

## 7. Idempotency and concurrency

- Control sends a stable `requestId`. A repeat POST for the key returns the existing receipt (200 or 202).
- **A different `requestId` never starts a second erase** while one exists for the key; it gets the
  existing receipt.
- A `failed` receipt is retryable: the next POST starts a new attempt under the same receipt.
- The fence transaction locks every owning user's fence in user-id order, before the ownership read.
- **Owner cap.** The number of owning users per session is unbounded. Above a fixed cap, the POST answers
  503 `too_many_owners` with `Retry-After`. A failed receipt and durable session fence remain,
  so future uploads stay refused; unreadability/completion is not claimed. The cap is 64 and
  is raised only by a reviewed change. An ambiguous or oversized alias closure instead refuses
  before any receipt/fence write.
- Completion is asynchronous. Control polls GET; ingest never pushes. Ambiguous or crashed writer
  obligations have no age-based expiry, so there is no fixed completion deadline. The initial synchronous
  runtime returns a distinct retryable `staged_objects_require_drain` failure on its first mixed-stage scan;
  it does not leave that receipt in an endless pending loop or delete another session's staged payload.
  Repeat DELETE after the separately approved upstream drain or stopped-writer recovery (runtime runbook).
- Membership is never touched, and ingest never calls Control.

## 8. Plan

Lanes (supersede the six-PR split in the research plan):

| Lane | Content | Flag |
| --- | --- | --- |
| **A** | this contract and the 501 stub route (this PR) | `SESSION_ERASE_API_ENABLED` |
| **B** | SQL. **M1, slot 050000:** `session_erasure_receipts`, `session_erasure_events`, `session_erasure_fences`, and `ingest_operator_erase_session` (owner-only internal helper), plus the receipt read function for ingest. **M2, slot 050010:** the session-fence check in claim, commit and index | `SESSION_ERASE_FENCE_ENFORCED` (M2) |
| **C** | **self-host S3 byte eraser:** deletes every per-session version and marker, verifies absence and reports counts; mixed staged namespaces require their own drain protocol | `SESSION_ERASE_BYTES_ENABLED` |
| **D** | orchestrator and per-store steps (search, buffered rows, staged objects, transcript bytes, analysis, large-read, verification of trigger-driven stores) | `SESSION_ERASE_BYTES_ENABLED` |

**Prefix safety (lanes C and D).** A decoded id may contain `/` or be `..`-shaped. Byte deletion derives
object keys and prefixes only through the same encoder as writes (`objectKey`), terminates every prefix
with `/`, and never deletes by a prefix built from a raw decoded id. This keeps erasing `abc` from touching
`abc2`, and a `../`-shaped id from escaping the session prefix.

Flags, each default off:

- `SESSION_ERASE_API_ENABLED`: the route (exactly `1`).
- `SESSION_ERASE_FENCE_ENFORCED`: self-host write obligations, atomic canonical index admission and
  permanent read gates. SQL claim/commit/index checks are installed by M2, inert with no fences,
  and remain enforced for existing erasures regardless of the API/byte flags.
- `SESSION_ERASE_BYTES_ENABLED`: byte deletion steps, hosted and self-host.

Self-host API or bytes activation also requires fence enforcement; enforcement refuses async/drain
admission. Deploy fence-aware ingest, consumers and readers consistently before API activation.
SQL fence enforcement remains permanent for recorded erasures even if API/byte flags are disabled.

Every new behaviour needs its own default-off flag: some stack defaults (for example the search index)
are already live, so the stack default is not dormancy.

## 9. Risks

- **M2 is on the hot upload path.** A regression can block uploads. Installed SQL fences and the
  constant shared writer gate persist independently of app flags. `SESSION_ERASE_FENCE_ENFORCED`
  binds the additional app/consumer/read guards; function-boundary and native concurrency tests cover both.
- **Self-host byte erasure.** The versioned S3 worker is implemented behind its default-off flag.
  Only configured, authorized activation can produce a completed self-host receipt after absence proofs.
  The worker's S3 and OpenSearch identity is always a dedicated eraser identity: a static key and a
  basic-auth user, or on EKS Pod Identity an assumed eraser role (`SESSION_ERASE_S3_AUTH=role`,
  `SESSION_ERASE_OPENSEARCH_AUTH=sigv4`, `SESSION_ERASE_AWS_ROLE_ARN`). The writer's identity only
  calls STS and never signs an erase request. A failed assume is a retryable `failure`, with the same
  receipt shape (docs/operator-session-erase-runtime.md).
- **Completion is async.** A stopped-writer proof or upstream drain can require operator intervention.
  Control must present `unreadable`, `failed` and `completed` as different states.
- **Owner count is unbounded.** Capped with a retryable 503 (section 7).
- **Configuration error blast radius.** The hosted secrets are Secrets Store values another team can
  rotate without a deploy, so an invalid flag value or secret is isolated: the Worker logs
  `session_erase_config_invalid` (code only), the erase route answers 503 `unavailable` with `Retry-After`,
  and delivery and the queue consumer are unaffected. Self-host refuses to start, a deploy-time failure.
  Keep the flag unset until the secret is provisioned.
- **Out of v1 (`legacyScope: "excluded"`):** Neon-era data and legacy ClickHouse rows.

## 10. Questions

Decided:

- Path carries workspace and source (section 1).
- `completed` means unreadable **and** bytes verified erased (section 6).
- Neon-era and legacy ClickHouse data are out of v1 (`legacyScope: "excluded"`).
- A pointer-less session gets a fence-only receipt with zero counts, never a 404.
- Self-host byte erasure is in v1 (lane C).
- Error body shape: the erase route stays flat `{error, feature}`, 404 `erasure_not_found` included; the
  exceptions are listed in section 5 (agreed with the relay-control owner).
- The bootstrap bearer's actor is `{kind: "bootstrap", id: "bootstrap"}` (section 4).
- Hosted ingress: none in v1; self-host only (section 1).

Open, with lead-desktop:

1. How `actor.kind = "bootstrap"` maps to actor persistence (design doc Q8).
2. Ordering with the held per-user reset (#349) and the buffered-erasure sweeper (#383).
3. The owner cap value.
4. Whether keeping the acquisition-owner fence row counts as residue.

## 11. Owner route ("delete your own session")

Status: **implemented in source, default off, not applied anywhere.** Migration
`20261211001000_owner_session_erase.sql` and every flag below still need Khaliq's separate explicit OK
(AGENTS.md). Code: `src/session-ingest/session-erase.ts` (route), `src/session-erase/runtime.ts` (service),
`src/session-ingest/s3-erase-fence.ts` (the S3 ledger refuses the owner route, section 11.7).

The operator route (sections 1 to 10) erases a session on Control's decision that the caller may. The owner
route lets a member erase a session **only when ingest itself proves the whole session is theirs**. It is the
same erase, through the same unchanged operator functions, with the same receipt; it adds a proof before it
and a durable record of who was authorized.

### 11.1 Routes

```
POST <operator path>/owners/{callerUserId}
GET  <operator path>/owners/{callerUserId}
GET  /internal/v1/session-erase/capabilities
```

- `<operator path>` is exactly the path of section 1. `callerUserId` is percent-encoded like the other
  segments; decoded it must be 1-128 UTF-8 bytes, well-formed, with no control characters (400
  `invalid_request` otherwise).
- Authentication is section 2's, unchanged: the same bearer secret.
- The POST body is section 4's, unchanged, with one more rule: `actor.kind` must be `"user"` and `actor.id`
  must equal `callerUserId`. Anything else is 400 `invalid_request`, before anything is read.
- An older ingest answers its unknown-path 404 on all three paths.
- **There is no fallback to the operator route.** An owner request reaches the owner functions or nothing.

### 11.2 Flag

`SESSION_ERASE_OWNER_API_ENABLED` must be exactly `"1"`; unset, `""` or `"0"` is off; anything else refuses
startup. It is read only while `SESSION_ERASE_API_ENABLED` is on. Off (the default), the owner paths answer
the authenticated 501 stub of section 5 and the capability answers `false`. The hosted Worker has no bound
erase service: its owner paths keep the 501 stub and its capability is `false`.

### 11.3 The ownership proof

One proof, in the erase's own transaction, **before any receipt is read or resumed and before any fence or
other write**. Before it authorizes, the transaction takes the global erase gate (advisory lock
`961996,50000`) exclusively and holds it to its end, across the authoritative proof and the operator begin it
then calls. Every claim, commit, index write, write obligation and turn registration takes that gate shared,
so none can land between the proof and the fence.

**Which requests take the gate.** The gate is global: every org's ingest shares it, and an exclusive waiter
queues ahead of new shared holders, so taking it briefly stalls all ingest behind the longest writer in flight.
A member can reach this route through Control, so a request that will be refused never takes it:

| Request | Gate | Writes |
|---|---|---|
| any request the first, unlocked read refuses (absent, foreign, mixed, unknown) | **never** | none |
| GET (the receipt) and `capabilities` | never | none |
| a bound owner's retried POST while the erase is `in_progress` or `completed` | never | none (the receipt is returned) |
| a POST whose unlocked read says the caller is the sole owner | **exclusive**, once | the erase, if the proof still holds under the gate; none if it does not |
| a bound owner's retried POST after a `failed` erase | exclusive, once | the retry |

The unlocked read only decides whether to try. Refusing on it is safe (it fails closed); authorizing always
needs the proof made again under the gate. On that gated path the locks are taken in the order of every
ingest entry: the org admission hold key first (shared), then the gate; a refused request and a gateless retry
take neither. So the gate is reachable only by a member who really is the sole
owner of the target, once per session, plus retries of a failed erase. **Control must still rate-limit owner
POSTs per caller:** a member with many sessions of their own can take the gate once for each.

The proof covers the session's whole alias closure (`sessions.ingest_operator_erase_ids`, the closure the
operator erase fences). The S3/R2 runtime and the Azure namespace use the same closure and the same sources:

| What | Table |
|---|---|
| pointers (live and tombstoned) | `sessions.session_index` (`session_id` or `canonical_session_id`) |
| directory membership | `sessions.session_directory_users` |
| authenticated ownership | `sessions.ingest_session_ownership` |
| stored revisions | `sessions.ingest_record_revisions` |
| claims | `sessions.ingest_claim_sessions` and `sessions.ingest_claim_attempts.records` (the side table alone is incomplete) |
| stages and buffers of those claims | `sessions.ingest_stage_intents`, `sessions.ingest_buffer_outbox`, `sessions.ingest_batches` |
| turns | `sessions.turn_writers` |
| pending writers | `sessions.session_erasure_writes` (an open or failed write obligation; it records no user) |

Verdicts:

| Verdict | Meaning |
|---|---|
| `owner` | at least one row, every row the caller's, nothing unknown |
| `absent` | no row at all |
| `foreign` | rows, none the caller's; or a binding (11.4) for another caller |
| `mixed` | the caller's rows and another user's, anywhere in the closure |
| `unknown` | an unattributable row (a pending write obligation); a session already receipted or fenced with no binding for this caller (an operator erase, or an erase through another alias); an alias closure the operator erase would refuse as oversized or ambiguous |

Only `owner` erases. Every other verdict writes **nothing**: no receipt, event, fence, scope, run or binding
row, and no S3 tombstone. The owner route never erases "just the caller's copy".

Not ownership evidence, deliberately: `sessions.upload_deletions` and `sessions.ingest_fence_versions` (they
record that a user once deselected or fenced a session, and survive the removal of that user's data).

### 11.4 Durable authorization

The fence removes the ownership rows and the purge the pointer and directory rows, so the proof cannot be
repeated once the erase has run. `sessions.session_erasure_owner_bindings` records, in the proof's
transaction and after the operator begin created the receipt, the exact target and its one owner. It is
append-only, and the rollback refuses while a row exists.

- A retried POST by the bound owner is authorized by the binding and returns the existing receipt (section
  7's idempotency, unchanged).
- The owner GET returns the receipt **only** to the bound owner. It never runs a live proof.
- A request id never authorizes. Control may send an operator's request id on the owner route; it is
  correlation only. The receipt's original actor is never changed.
- **Operator first:** a session the operator route already erased (or began to) has no binding, and its
  ownership rows are gone. The owner route answers 403. It does not need to succeed.
- **Owner first:** the operator route is unchanged and returns the existing receipt, with a fresh or the same
  request id.
- A retry through another alias id of the same session is not the bound target: 403.
- A request id already used on **another** target is refused by the operator begin as before (503
  `unavailable`); nothing is kept.

### 11.5 Responses

| Status | Body | When |
|---|---|---|
| 200 / 202 | the receipt (section 6, unchanged) | POST by the proven or bound owner (202 while `in_progress`); GET by the bound owner (always 200) |
| 400 | `{"error":"invalid_request","feature":"session_erase"}` | malformed path or body; actor not this caller as a user |
| 401 | `invalid_token` | section 2 |
| 403 | `{"error":"not_session_owner","feature":"session_erase"}` | **every** ownership refusal, on POST and on GET: absent, foreign, mixed, unknown, or no binding. Never `erasure_not_found`. One byte-identical body |
| 405 / 413 | as section 5 | |
| 501 | `{"error":"not_implemented","feature":"session_erase"}` | the owner flag is off, or the runtime has no owner functions |
| 503 | `{"error":"unsupported_storage",...}` | to the **proven** owner only: the operator erase refuses this session or org (lazy, buffered or ordered ingest; an unsupported object location; an independent artifact writer). Not retryable |
| 503 | `{"error":"too_many_owners",...}` / `{"error":"unavailable",...}` | as section 5 |

Ownership is decided before any of the operator erase's own refusals, so a non-owner learns nothing from
them: it gets the 403.

A refusal is logged once: `route: "owner.session_erase"`, the method, `status: 403`,
`outcome: "not_session_owner"`, the `reason` (one of the verdicts, or `unbound` on GET), and
`target_sha256` (SHA-256 of the JSON array `[orgId, workspaceId, source, sessionId]`). No id, request id or
user is logged, and no refusal row is stored. The digest is unsalted. It identifies a target only to someone who already
knows all four ids; it is meant for correlating refusals, not as a secret. Session ids here are high-entropy
(UUID-like) values, so the digest cannot be reversed by guessing; a deployment whose session ids were short or
guessable should treat these log lines as it treats the ids themselves.

### 11.6 Capabilities

`GET /internal/v1/session-erase/capabilities` is authenticated, read-only and answers
`200 {"features":{"session_delete_own":<boolean>}}`. It is `true` only when all hold:

- `SESSION_ERASE_OWNER_API_ENABLED` is on and the runtime's erase service has the owner functions;
- the owner entries for the runtime's storage variant, and the operator begin they call, exist in the
  database, and `bulls96_session_ingest` may execute the entries;
- the 050010 admission checks are installed;
- **no org** is in a storage mode the operator erase refuses (lazy policy present, any buffered admission, any
  buffered batch), so a `true` is never contradicted by an org that would answer 503.
- the erase admission of migration 20261208030000 admits (`sessions.operator_erase_admission_v1`, checked first):
  on a `preexisting` install no summary or status worker has run, or on a `worker_transition` install
  `SESSION_ERASE_UNVERIFIED_OUTCOME=1`; and the install mode matches the deployment's
  `SESSION_ERASE_WORKER_TRANSITION`. The owner route begins an operator run that only the shared erase worker
  completes, and that worker refuses every run admission refuses, so an owner request is refused the same way
  (503 `unsupported_storage`) before any fence. On a `worker_transition` install an owner erase ends
  `erased_unverified`, like an operator one.

Otherwise `false`. A database that cannot be asked is 503 `unavailable`, never a guessed `true`. A 403 on an
owner path proves nothing about readiness, and the capability never authorizes a session.

The request carries no org (it is authenticated by the shared secret only), so the answer is deployment-wide.

Each ingest process reuses its answer for 60 s (`OWNER_CAPABILITY_CACHE_MS`): the storage-mode check reads
`sessions.ingest_batches` without a supporting index, and Control polls from every instance. Only a boolean
answer is reused, never an error. A stale `true` only leads to an owner request the database still decides.

### 11.7 S3 ledger: refused

With `INGEST_LEDGER=s3` the owner route is **refused**, whatever `SESSION_ERASE_OWNER_API_ENABLED` says: the
owner paths answer the authenticated 501 and the capability `false`, before anything is read, and a warning is
logged once at startup. The ownership proof reads SQL; on the S3 ledger claims and ownership never touch SQL, so
the proof cannot see another user's accepted, pending S3 claim. It would authorize the SQL pointer's owner, and
the erase tombstone (`INGEST_S3_ERASE_FENCE=on`) would then refuse that other user's upload. The S3-ledger
erase service is therefore built from the operator methods only (`withS3EraseTombstones`); a direct caller cannot
reach an owner method through it. The operator route on the S3 ledger is unchanged. The refusal stays until the S3
ledger has an authoritative, coordinated ownership proof of its own.

The guard is the route and service layer, not SQL. Once the migration is applied the SQL owner functions exist
and stay executable by `bulls96_session_ingest` on every deployment; they cannot know the ledger mode. On an
S3-ledger deployment they are reachable only by something holding that role's own credentials and bypassing the
route, which this guard does not cover.
