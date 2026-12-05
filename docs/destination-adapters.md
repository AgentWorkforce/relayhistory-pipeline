# Destination adapters

The OSS engine defines destination contracts in
`packages/pipeline/src/destinations/index.ts`. Operators explicitly register
instances and choose their routing dependencies. Hosted S3, Supabase and
ClickHouse composition belongs to `sessions-pipeline-cloud`; equivalent
operator-defined adapters use the same engine contract.

This additive module is not imported by an ingest service, Worker, migration,
stack or environment loader. Existing delivery and pipeline behavior is
unchanged. It is a contract for a later reviewed integration, not a new public
HTTP endpoint or a replacement for the existing durable delivery coordinator.

## Contract and ownership

A `DestinationDelivery` contains a versioned delivery identity, verified org
and workspace, session ID, media type and already-scrubbed bytes. The host must
authenticate/authorize the caller and scrub before constructing it. The API is
for trusted application code; tenant fields alone do not confer authorization.
It does not replace the existing v1 manifest, object layout or `ai-hist`
record/revision export protocol. A receiver maps those formats into deliveries.

An adapter binds each delivery ID to its tenant, metadata and bytes. Identical
replays return a receipt; conflicting reuse must fail. Receipts distinguish
`stored` from `indexed`: acceptance by S3 says nothing about Supabase/ClickHouse
visibility. Each destination has its own progress; a later destination must
not erase the original storage receipt or force a successful write to repeat.

The registry validates a route completely before returning dependency layers.
For example, `directory` and `search` can both depend on `storage`. Unknown
instances, duplicate IDs, missing dependencies and cycles fail closed.
Registration/planning performs no network or disk I/O and never discovers
plugins or reads credentials. Adapters are trusted code, not sandboxed plugins.

The registry does not execute a route or own retries. The integrating host must
persist independent receipts/checkpoints, retry with the same delivery identity,
gate downstream work on real acceptance, and report partial progress. Use the
existing durable coordinator/queue interfaces rather than inventing a second
scheduler here. Protocol mapping, erasure, query/federation and self-hosted MCP
remain explicit follow-ups; an unsupported capability must not be implied.

## Simple OSS default

`createLocalDestination({ id: "local", root: "/private/session-store" })` from
`packages/pipeline/src/destinations/local.ts` is the suggested basic destination.
Construction is inert; only an explicit write creates the directory. It reuses
the existing Node filesystem object-store adapter with immutable conditional
creates. The record stores exact payload bytes as base64 with tenant/session
metadata and a SHA-256 digest. Its key is a hash of the tenant and delivery ID,
so identifiers are never interpreted as local paths.

The operator controls an absolute private directory and its filesystem
permissions. This simple adapter requires POSIX filesystem permissions. It
creates a new root with mode `0700` and refuses an existing root with any group
or other permission bits, or a symlink root; it never chmods existing data.
Keep it outside web roots and shared/untrusted writer directories.
It is a single-process, single-host store with local filesystem acceptance,
not a distributed durability or power-loss guarantee. It offers no query index,
replication, HA, automatic retention, encryption at rest or managed capacity.
The caller must manage disk space, permissions, backups and volume encryption.
The default payload limit is 1 MiB; the configured maximum is 16 MiB.
No cloud account, Supabase or ClickHouse is required.

Writes may reject cancellation before starting. Once a storage PUT begins, an
abort cannot undo it; callers use the actual receipt or replay an uncertain
outcome. Backend failures produce bounded error codes without paths, payloads
or backend error text. A `stored` receipt never claims search readiness.

Production-scale destinations, managed queues, tenancy policy and Agent Relay's
operational composition remain separate implementations. Self-hosted operators
can supply their own destinations without a product-specific routing protocol.

## Coordinator contract requirements

The sections below are normative requirements for any coordinator that
executes destination routes, whether operator-built or part of a later reviewed
integration. They state what such a coordinator must guarantee and how
conformance must be verified. They do not describe current behavior: the
registry and local adapter above do not implement a coordinator, and nothing
here claims that an existing implementation satisfies these requirements. An
implementation may claim conformance with one section only when the
verification expectations for that section pass against it.

"Must" and "must not" are requirements. Each section is meant to be linked
on its own; a section's requirements do not depend on another section unless
it says so.

### Atomic canonical acceptance and projection intents

Requirements:

- Canonical acceptance of a delivery (the durable record that the delivery
  exists, with its identity, tenant and artifact digests) and the projection
  intents for every destination in its plan must commit in one atomic step.
  After any crash, either both exist or neither does.
- Projection intents must be discoverable by a recovery scan of durable state
  alone, without the original request, an in-memory queue or a caller retry.
- Two crash windows must be safe:
  1. after canonical acceptance commits but before any projection is
     dispatched, recovery must find every intent and dispatch it;
  2. after a projection starts or completes at a destination but before its
     receipt is recorded, recovery must re-dispatch with the same identity and
     the destination's idempotent replay must yield the original receipt
     rather than a second effect.
- An intent must not exist without its canonical acceptance, and a recorded
  projection receipt must not exist without its intent.

Verification expectations: fault-injection tests stop the coordinator at each
crash window (before the atomic commit, between commit and dispatch, between
destination acceptance and receipt recording) and restart it from durable state
only. Each case asserts the all-or-nothing outcome, that every intent is found
by the recovery scan, that each destination holds exactly one effect per
delivery identity, and that no orphan intent or receipt remains.

### Apply-time erase epoch conditional writes

Requirements:

- Each erasable scope (for example a tenant's session) must carry a durable
  erase epoch that only increases.
- Every destination write and every receipt recording must be conditional on
  the erase epoch observed at apply time, not on the epoch captured at plan or
  claim time. If the epoch has advanced, the write and the recording must not
  take effect.
- When the epoch cannot be read, or a destination cannot enforce or confirm
  the condition, the coordinator must fail closed: no write, no success
  receipt, and a bounded error.
- Erasure must record a per-destination control receipt for each epoch
  advance. Control receipts are historical: later deliveries, replays or
  completions must not overwrite or delete them, so the coordinator can prove
  which epoch each destination last honored.
- A completion that arrives after the epoch advanced (a late completion) must
  be rejected as stale, must not mark the delivery succeeded, and must trigger
  the destination's erase for any bytes it may have written.

Verification expectations: a late-completion test starts a write under epoch
N, advances the scope to N+1 and records the erase control receipt, then lets
the original write's completion arrive. It asserts that the completion is
rejected, no success receipt exists for epoch N after the erase, the data is not
readable through the destination, and the epoch N+1 control receipt is
unchanged. Further tests cover an unreadable epoch and a destination that cannot
confirm the condition, each asserting that no write or success receipt occurs.

### Immutable revision and chunk identity with per-destination restart

Requirements:

- A revision identity and the identities of its chunks must be fixed once
  assigned and bound to exact bytes (length and digest). The same identity must
  never be reused for different bytes; a conflicting reuse must fail rather
  than overwrite.
- Chunk order within a revision must be stable across retries and restarts.
- Progress must be tracked per destination. A restart must resume each
  destination from its own last recorded checkpoint, must not repeat a
  destination that already holds its receipt, and must not reset or rewrite
  another destination's progress.

Verification expectations: tests interrupt one destination mid-revision after
some chunks are acknowledged, restart, and assert that only the missing chunks
are sent to that destination, under the original identities and order, while
other destinations' receipts are untouched. A conflict test presents different
bytes under an existing revision or chunk identity and asserts rejection with no
change to stored bytes or receipts.

### Persisted plan, config and artifact identity across retries

Requirements:

- When a delivery is accepted, the coordinator must persist its plan: the
  ordered destination instances and dependency layers, an identity (version or
  digest) of the configuration the plan was built from, and the digests of the
  artifacts to be written.
- Retries and recovery must execute the persisted plan with the same artifact
  identities, even if the live configuration has since changed.
- Applying a changed configuration to an existing delivery must be an explicit
  re-plan that produces a new, distinct plan identity and is recorded as such;
  it must never happen implicitly on retry.
- If a persisted plan references a destination instance or configuration that
  is no longer available, the retry must fail closed with a bounded error rather
  than reroute, skip the destination or substitute another instance.

Verification expectations: tests accept a delivery, change the configuration
(add, remove and reconfigure a destination), then retry. They assert that the
retry uses the persisted plan identity, configuration identity and artifact
digests; that an explicit re-plan yields a new identity while the original
plan's receipts are preserved; and that a removed instance causes a closed
failure with no write to any other destination.

### Versioned receipts and exact archive integrity

Requirements:

- Every persisted receipt, checkpoint and control receipt must carry an
  explicit schema version with a major component.
- A coordinator must reject a record with an unknown major version before any
  destination I/O, state transition or rewrite of that record. Rejection must
  be a bounded error that leaves the record intact.
- A known major version with an unrecognized minor revision may be read only
  if the format defines minor revisions as additive, and unrecognized fields
  must be preserved, not dropped, if the record is rewritten.
- Archived artifacts must be verified byte-exact against their recorded
  length and digest before they are reported as stored or used as a source for
  another destination. A mismatch must fail without a partial success receipt.

Verification expectations: compatibility tests read committed fixtures for
every supported prior receipt version and assert identical interpretation. A
test presents a record with an unknown major version and asserts rejection with
zero destination calls and an unchanged record. Integrity tests truncate,
extend and alter an archived artifact and assert that each is detected and no
receipt claims success.

### Tenant-bound claims and completions

Requirements:

- A work claim (lease) must be bound to the verified tenant (org and
  workspace), the delivery identity, the destination instance and a claim
  token. A completion must be accepted only when all of these match the
  outstanding claim.
- A receipt is valid only for the tenant and delivery identity it was issued
  for. A receipt, completion or replay from one tenant must never satisfy,
  advance or overwrite state for another tenant, even when delivery IDs or
  payload bytes are identical.
- Tenant binding must come from the authenticated context the host
  established, not from tenant fields supplied in a completion or receipt.

Verification expectations: negative tests present a receipt issued for tenant
A as completion for tenant B's delivery, replay tenant A's completion against
tenant B's claim, use tenant A's claim token for tenant B, and submit
identical delivery IDs and bytes under both tenants. Each case asserts
rejection or separation, with no change to the other tenant's receipts,
checkpoints or claims.

## Verification

Run from `packages/pipeline` after the root frozen install. Like the existing
pipeline object-layout facade, the local adapter reuses object-store source;
generated `object-store/dist` output is not required:

```sh
bun run typecheck
bun run test test/destination-registry.test.ts test/destination-local.test.ts
```

Tests exercise dependency ordering without dispatch, invalid routes, replay after
recreating an adapter, conflicting reuse, tenant separation, payload mutation,
concurrent writes, cancellation, size limits and disk failures. They use only
synthetic bytes and temporary local directories.
