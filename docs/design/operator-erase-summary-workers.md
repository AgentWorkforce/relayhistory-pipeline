# Operator erase: fencing the Bob Costas and Referee workers (self-host)

Status: **proposal**, base `main` 93f2b2df. Nothing below is implemented yet
unless it names a commit. Source only: no migration application, no deploy,
no flag activation, no customer data. Owner: `sessions-erase-worker-fence`.

## Problem

The self-host operator erase (`docs/operator-session-erase-runtime.md`)
fences ingest writers with a durable obligation
(`sessions.session_erasure_writes`) and verifies byte absence. The summary
and verdict workers are outside that protocol:

| Writer | Effect | Today at 93f2b2df | Gap |
| --- | --- | --- | --- |
| Bob Costas `writeSummaryObject` / `clearSummaryObject` | versioned PUT of `…/s={sid}/summary/{short,long}.json.enc` | no obligation; `authorize` only sees leased `pipeline_jobs` | a handler past its lease (or a lost PUT) lands **after** the eraser's verification listing: bytes re-created behind a completed receipt |
| Bob Costas pointer upsert (`session_summaries`) | INSERT … ON CONFLICT | row guard `operator_erase_metadata_guard` only (no lock) | an INSERT whose statement predates the fence and commits after purge survives purge |
| Bob Costas `covered_turns` stamp | UPDATE | row guard only | UPDATE cannot create a row; purge's DELETE re-checks it. Low risk, fenced anyway |
| Bob Costas directory short summary | `session_directory` write/clear | statement gate + row guard | already safe (SQL doc) |
| Referee `set_session_state`, directory projection | `session_index` / `session_directory` | statement gate + row guard | already safe |
| Referee `session_verdicts` INSERT | INSERT | row guard only | same straddle as the summary pointer |
| Bob sweep / stage retries | enqueue `pipeline_jobs` | sweep filters `deleted_at IS NULL` | between fence and purge, and on every retry, work runs into the fence |

`ingest_operator_runtime_write_begin/finish/failed` require
`bulls96_session_ingest`; workers connect as `HOOPDB_RUNTIME_ROLE`, so they
cannot use them.

## Design

### 1. Scoped worker capability (new migration, additive)

`supabase/migrations/2026120802xxxx_operator_erase_worker_fence.sql`
(+ `.down.sql`, `sessions-function-acl.json`, verify bootstrap):

- `session_erasure_writes.writer_kind text NULL CHECK (writer_kind IN ('bob-costas'))`.
  Ingest rows keep NULL. The rollback refuses while any worker row exists.
- `sessions.worker_operator_write_begin(p jsonb) RETURNS boolean`,
  SECURITY DEFINER, `EXECUTE` to `service_role` only (the same grantee as
  `set_session_state`, which these workers already call). Exact keys
  `orgId, workspaceId, writerId, writerKind, sessions, physicalSessions`; at
  most 4 pairs; `writerKind` must be `bob-costas`. Same body as the ingest
  begin: shared GLOBAL gate `(961996,50000)`, then per-pair
  `96bulls:operator-write` locks in C order, then fence check, then a
  durable insert. Returns false when fenced. The obligation **commits before
  any object I/O**.
- `sessions.worker_operator_write_settle(p_org, p_ws, p_writer uuid, p_outcome text)`:
  `confirmed` deletes the writer's rows, `failed` stamps `failed_at`.
  Both are restricted to `writer_kind IS NOT NULL` rows, so the worker
  capability can never release an ingest obligation. No age expiry.
- `sessions.worker_operator_metadata_gate(p jsonb) RETURNS boolean`: inside
  the caller's transaction it takes the shared GLOBAL gate, then the per-pair
  locks in C order, and returns NOT fenced. These are transaction locks, held
  only for the caller's final metadata transaction, which does **no network
  I/O**.
- Erase-side admission (see 4): a content-free
  `sessions.session_erase_worker_attestations` row, inserted only by an
  owner operation statement, and a BEFORE INSERT OR UPDATE trigger on
  `session_erasure_runs` that refuses (`RH013 operator erase: summary
  workers not attested`) when it is missing. This is a trigger, not a
  replacement of `ingest_operator_runtime_begin/authorize`, so the guarded
  rollback stays a drop.

Lock order everywhere: GLOBAL gate → per-session `operator-write` locks in C
order. Bob additionally holds its existing `96bulls:summary:<key>` lock
before taking the gate; nothing takes the summary lock while holding the gate,
so there is no cycle.

### 2. Bob Costas (`src/bob-costas/handler.ts`, new `src/bob-costas/erase-fence.ts`)

With `SESSION_ERASE_FENCE_ENFORCED=1`:

1. **Early fence check** at handler start: one lookup through the gate
   function (in its own short transaction). Fenced → `skipped`, reason
   `operator_session_erased`, non-retryable, no GET, no model call. This
   also covers sweeps and retries ("continuous fence").
2. **Object write obligation**, only around object I/O (not the read or
   model phase, so a liveness abort or kill there leaves nothing behind).
   `write_begin` runs on the handler's connection in autocommit **before**
   `BEGIN` (no second pool connection). Refused → `skipped`, no PUT.
3. Inside the existing transaction: summary lock → stale check → PUT
   (`writeSummaryObject`, or `clearSummaryObject` for a text-free record) →
   **`metadata_gate`** (fresh fence under ordered locks, held to COMMIT) →
   pointer upsert → COMMIT. Gate says fenced → ROLLBACK, object is already
   confirmed, settle `confirmed`, skip. The eraser removes the object.
4. **Settlement**: `confirmed` only after the PUT returned a definitive
   answer (written, or a 412 conditional refusal) **and** COMMIT was
   acknowledged (or the transaction rolled back before any PUT was sent).
   Every other exit (PUT throws, timeout, abort, COMMIT throws) settles
   `failed`, which keeps the obligation. A crash leaves it with
   `failed_at` NULL. Both block `authorize` until the existing operator
   recovery (`supabase/operations/operator_session_erase_recover_writer.sql`,
   which keys on `writer_id` and works unchanged). A settlement that itself
   fails is swallowed and leaves the obligation (fail closed).
5. The `covered_turns` UPDATE and the directory short-summary repair or clear
   run inside a `metadata_gate` transaction. They are SQL only, no
   obligation.

Pipeline-4's liveness patch (`review/pipeline-4-summary-worker-liveness-main`,
1952eb49) touches only the read side (deadline, abort on GET). This change
rebases on top of it and touches the write section and the handler entry.
An abort never cancels a PUT that has already been sent, and a PUT that
was sent is never settled `confirmed` without its response.

### 3. Referee (`src/referee/handler.ts`)

The manifest read stays outside any transaction. With enforcement on, the
three statements (`set_session_state`, `projectSessionDirectory`, the
`session_verdicts` INSERT) run in **one** transaction on one client that
begins with `metadata_gate`. Fenced → ROLLBACK, `skipped
operator_session_erased`. A Referee transaction that is open blocks erase
admission (exclusive gate) until it commits, and purge then deletes its rows.
Anything after the fence is refused. No obligation is needed because there is
no object I/O.

### 4. Chart-facing contract (for infra-e3)

| Item | Contract |
| --- | --- |
| Env | `SESSION_ERASE_FENCE_ENFORCED` on the **bob-costas** and **referee** Deployments. Parsed by `eraseRuntimeFlag` (`src/session-erase/flags.ts`): unset, `""` or `"0"` = off (today's behaviour), `"1"` = enforced, anything else refuses startup. No new variable. |
| Startup (enforced) | `runWorker({ startup })` verifies that the three capability functions exist and `has_function_privilege(current_user, …, 'EXECUTE')`. If not, startup throws and the worker is never ready. |
| `/readyz` and claim gate | The same capability check is added to `health.schemaReady`, so it runs live on every probe and before every claim (`gateOpen`). Losing the capability gives 503 and no claims. Generic schema readiness alone is **not** the evidence. |
| Final write on gate loss | If any capability call errors, the handler fails retryable **before** the PUT or upsert. An error after the PUT keeps the obligation. |
| Erase admission | Erase refuses (`RH013`, receipt failure `unsupported_storage`) until an owner inserts the worker attestation through `supabase/operations/operator_session_erase_attest_workers.sql`, binding the services image pin and a boolean attesting that every bob-costas and referee replica runs it with `=1` (or that the service is not deployed). Deleting the row re-closes admission (and leases). |
| Unchanged | `hoopdb-indexer` stays off. No new Secret. No change to the ingest service's settings. |

### 5. Unsupported (refused or out of scope; no completed erase is claimed)

- Bob or Referee without `=1`, or an older image: excluded by the attestation.
  It is never inferred from config.
- `hoopdb-indexer` and its publication/backfill jobs: they stay off and
  are not qualified. A deployment that needs them has no qualified
  replacement in this change.
- Publication generations, history-managed, buffered, ordered, lazy, direct
  desktop upload, digest narratives, brief documents: still refused by
  `ingest_operator_runtime_begin` as today.
- Azure: the same SQL. Bob's PUT goes through the same object-store
  interface. Proof runs on fakes and Azurite only; a real account is still
  owed.
- External model calls: Bob's summariser output is written only through the
  fenced path. Data already sent to a model provider before the erase is
  outside the store's reach and is out of scope.

## Tests (deterministic, synthetic, no shared host CI)

| Test | Proves |
| --- | --- |
| `src/session-erase/__tests__/worker-fence.postgres.test.ts` (PG 15/16/17 lane) | writer-first: an obligation plus a parked PUT keeps erase `writes_pending`, and after release+settle the purge succeeds. erase-first: begin is refused with no PUT. A forced Referee lock race, observed with `pg_blocking_pids`. The upsert straddle closed by the gate. Ambiguous PUT keeps `failed_at`. Crash (no settle) keeps the obligation. Restart and retry stay refused. Recovery statement releases only that writer. Worker settle cannot release an ingest obligation. Adjacent session `abc`/`abcd` and another source are untouched |
| `src/bob-costas/__tests__/erase-fence.test.ts` (fake store, parked PUT) | every mutation path (write, clear, coverage stamp, directory repair) goes through the fence. Settlement classification. Liveness abort during read leaves no obligation |
| `src/referee/__tests__/erase-fence.test.ts` | single transaction, refusal, no verdict after fence |
| extend `operator-flow.minio.test.ts` | several summary revisions (versions + delete marker) under the session prefix and alias are erased and verify zero. Neighbour summary objects survive |
| worker startup/readyz unit | flag parsing, missing capability, gate loss |

The `full` CI verdict applies (migration + shared code). Run it locally per
lane, never on the reserved host, until placement.
