# Azure operator namespace boundary

Slot `20261105062550` adds source-only qualification support for the default-off
self-host per-session operator erase. Applying it to a real database and running
native Azure qualification remain separate deployment actions. Local PostgreSQL
and fake Blob tests do not qualify a storage account.

The existing Azure pointer has a container name but no account or endpoint. A
container is insufficient destructive authority: two accounts may use the same
container. An eraser-supplied hash cannot repair that missing provenance.

## Trusted writer contract

`azureStorageNamespace` takes the exact validated settings used to construct the
native writer store, plus the configured key root. It returns an immutable typed
capability intended to travel with that store/reader. Its digest is SHA-256 of
UTF-8 `JSON.stringify` of this fixed array:

```text
["relay.storage.namespace",1,"azure",account,resolvedNormalizedEndpoint,container,keyRoot]
```

An absent endpoint resolves to `https://<account>.blob.core.windows.net`; an
explicit equivalent endpoint has the same physical digest. Validated URL origin
and optional `/<account>` path are normalized without trailing slashes. Custom
hosts, ports, scheme and path-style destinations remain distinct. Credentials,
SAS/query/fragment, controls, malformed settings and unknown destination fields
are refused before hashing. No secret or ambient environment is read by this
helper. The old erase `storeRef`, including endpoint-presence and search bindings,
is unchanged and checked separately on retries.

This is a **private process-trusted writer** contract. A compromised database
writer with table-wide DML can forge an initial row. The digest is not a
database-enforced or cryptographic attestation against that writer. Public or
untrusted access to these credentials or RPCs invalidates the contract and needs
a separate ACL design; do not widen grants to make an untrusted caller work.

External pointer row JSON cannot carry `storage_namespace_sha256`, even as NULL.
The generic batch parser checks an explicit field allowlist before expanding
JSON into the table type. Only the distinct qualified private RPC receives the
separately derived namespace argument. New generic Azure rows remain NULL. A generic
applied replacement cannot carry qualification from an earlier row: an existing
stamp requires the qualified RPC, even for a same-key revision update.

Existing indexer and managed publisher callsites must explicitly attach the
actual configured-store capability and use the qualified path. This slice does
not turn old notification/manifest metadata into provenance. Managed publisher
preparation also needs a separately bound immutable target, rather than a stamp
copied from its externally supplied `pointerRow` JSON.

## Compatibility and locator retention

The nullable text column has no default or migration backfill. A legacy NULL
pointer stays unqualified; a higher-revision qualified write cannot guess its
historical account. Same-key revisions on a previously qualified destination are
supported. Namespace/provider/container changes on a stamped row refuse,
including tombstones. Physical identity, manifest-key and existing canonical
alias moves refuse rather than discard the old locator. Fresh canonical NULL
initialization is finalized within the qualified transaction.

Generic rekey DELETE also refuses unless a matching qualified erase run, scope,
receipt and live lease retain that locator. Supporting general moves requires a
separately reviewed durable locator/discovery protocol. Do not clear stamps and
restamp another destination as a workaround.

Under the original global and sorted alias locks, Azure begin checks every
in-scope physical/canonical alias. Missing/mixed/wrong namespace or invalid
location raises `RH013` before fences, receipts, runs or deletion. History,
managed publication heads, independent artifact writers, source collisions and
write-drain refusals remain intact. In particular, a stamped publication pointer
does not remove the independent managed-head refusal.

## Private RPCs and worker binding

Old names, arities and S3/R2 behavior remain. Old begin refuses an Azure-stamped
receipt before its metadata-free resume path. Old claim/authorize/release are
isolated from namespace-bearing runs; old step/purge/Relayfacts consequently
cannot act on them.

| Role | Qualified functions |
| --- | --- |
| `service_role`, `search_consumer_runtime` | `upsert_session_index_azure(jsonb,text)` |
| `search_consumer_runtime` | `ingest_operator_runtime_upsert_azure(jsonb,text,text,text)` |
| `bulls96_session_ingest` | Azure begin, next, authorize, release, step, purge and `relayfacts_evidence_erase_session_azure_v1` |
| Owner only | Pointer locator-retention trigger function |

The qualified generic upsert is `operatorOnly` in the function-boundary
generator: its service-role grant is not mirrored to the shared application
runtime. Consumer bootstrap/verifiers and the consumer live-function allowlist
name the exact signatures. Public, authenticated, reader and shared runtime
roles have no qualified RPC grant; membership drift is refused by role verifiers.

Azure begin appends `p_namespace_sha256` to the original ten named arguments.
Azure claim takes `(lease, namespace, bucket, keyRoot, storeRef)` and filters
before leasing. Authorize/release/step/purge append `(namespace, storeRef)` to
their original arguments. The Azure Relayfacts variant uses the effective
062150 evidence **and claims** protocol with those same trailing bindings.

Accepted namespace, container, root, storeRef and alias scope are persisted with
the run. Resume uses the same Azure begin API and checks this immutable binding
even after pointer metadata is gone. The TypeScript ledger captures its startup
target; returned work cannot choose another target. Both hashes are compared
before byte work. Every mutating lifecycle call checks the live lease/phase and
configured namespace/storeRef. Expired leases need a new matching claim; a wrong
target release has zero effect. Pending/dry/disabled work does not become verified.

## Rollback

Stop admission and drain/hold affected binaries before rollback. The generated
down takes migration and writer locks, requires its exact applied checksum and
no later migration, and sets readiness markers pending. It is **unused-only**:
any stamped pointer or namespace-bearing run, including completed history,
refuses rollback. This prevents an older binary claiming or resuming Azure work
without the new binding, and prevents provenance loss. Refusal requires separate
recovery review; never delete run history or clear stamps to bypass it.

Only the unused case drops the new RPCs/trigger/empty columns and restores the
exact previous batch function, effective 062320 begin (including org-admission
hold), original claim/authorize/release bodies and their ACLs. No historical
Azure qualification is inferred on reapply.

## Writers and readers that carry the namespace (slot `20261105062570`)

The configured Locker builds its namespace once (`src/shared/locker.ts`
`lockerStorageNamespace`, from `LOCKER_AZURE_ACCOUNT`, `LOCKER_BUCKET`,
`LOCKER_ENDPOINT` and the writer key root `PIPELINE_KEY_PREFIX`, which is
required on Azure). It never reads the account key and is never derived from a
pointer, manifest, notification or request.

- **Indexer** (`src/hoopdb/index.ts`): `lockerManifestReader()` carries the
  capability. An Azure pointer is written only through
  `upsert_session_index_azure(rows, namespace)` (or the operator-erase
  `ingest_operator_runtime_upsert_azure`); an Azure pointer with no capability,
  or for another container, is refused before any write.
- **Managed publication**: the publisher passes its configured target's
  namespace as the separate argument of
  `ingest_publication_prepare_azure(p, namespace)` (EXECUTE to
  `bulls96_session_ingest`). It is persisted on every image row
  (`ingest_publication_images.target_namespace_sha256`), immutable for the
  attempt, and publish writes the pointer through the qualified upsert. The
  generic prepare refuses an Azure image; an Azure image prepared before 062570
  carries no namespace and its publish is refused (the attempt is retried).
- **Managed manifest-key move.** Each attempt has its own manifest key, so a
  second revision changes the key of a stamped pointer. Publish admits that one
  change through a transaction-scoped, owner-only ticket
  (`sessions.session_index_namespace_moves`), only for the same physical PK,
  namespace, provider and container, a live row, a strictly higher revision,
  unchanged non-null canonical aliases, and both keys under the same trusted
  root `<keyRoot>/<org>` (directly or under any generation) with identical
  `ws`, `m`, `h`, `d` and `s` segments. The generic upserts still refuse every
  move and restamp. This does not change the operator-erase refusal of managed
  heads above.
- **Canonical reads** (`src/session-read-api/pointer-namespace.ts`): on an
  Azure Locker the read API and the advisor-analysis runner select
  `storage_namespace_sha256` and refuse any Azure pointer whose stamp differs
  from the configured namespace (`pointer_namespace_mismatch`) or is NULL
  (`pointer_namespace_unqualified`) before any Blob request. The read role has
  `SELECT(storage_namespace_sha256)` (062570). S3, GCS and fs installs keep the
  unchanged projection.

Azure publication garbage collection remains unavailable under both Shared Key
and SAS authentication. Its durable generation claims and completion records
currently identify the container, region and root without the physical Azure
account/namespace. The portable runtime refuses before loading secrets, opening
a database pool, claiming tickets or creating Blob redaction markers; the GC
ledger constructor also refuses an Azure target. A matching container/root in
another account cannot complete collection while leaving the original bytes
behind. Azure publishing and S3 publication GC are unchanged. Native Blob eraser
unit tests alone do not qualify the durable publication GC protocol.

Migration `20261105062590_publication_gc_origin.sql` also protects against changing
an install from Azure to S3 while keeping the same database, bucket/container,
region and root. New publisher entry points bind each newly created generation
to the configured provider and physical destination before object registration.
The binding is immutable. S3-compatible destinations include the normalized
endpoint, bucket, region and root; Azure reuses its account namespace above.
Credentials are excluded. The application passes the binding separately from
image/event JSON and cannot reconstruct its process capability from a stored
digest.

Origin-qualified prepare and registration check the binding without qualifying
older generations. Unknown legacy generations remain excluded from GC even if
they later receive a prepared image or additional registered objects. Publishing
can continue on those unqualified generations. There is no inferred backfill;
qualifying historical data needs a separately reviewed operator procedure.

GC uses the origin-qualified claim and finish entry points, comparing provider,
physical destination and the complete bucket/region/root tuple at retirement,
claim, locked recheck and completion. The older GC RPCs refuse rather than
silently reverting to tuple-only collection. Current publishers and collectors
must be deployed with the migration and its matching schema generation. Azure
GC remains refused by both application and SQL regardless of authentication.

Compatibility: a legacy NULL Azure pointer (written before 062550 or by a
pre-S2c binary) is no longer served on an Azure Locker, and a stamped write over
it is refused (062550), so that session stops updating too. There is no inferred
backfill: an install with such rows needs a separately reviewed, operator-run
qualification of those rows before upgrading the readers. Azure Blob support is
new, so a fresh install has none.
