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
