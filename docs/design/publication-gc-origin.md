# Publication generation origins (174329)

An upload generation's physical origin is established at birth by the trusted
configured publisher. It is not recovered from an image, object key, or matching
bucket/region/key-root tuple. The ingest role cannot read or write the origin
table directly. Origin rows cannot be updated or deleted.

`ingest_publication_claim_origin(p, provider, originSha256)` retains the existing
claim JSON and records the two separate configured arguments only when the claim
inserts a new generation. It retains the publication hold, receipt-seat decisions,
privacy fences, generation rotation and stage/head lease ordering of 062320.
Existing generations without an origin remain unknown forever. Ingestion into
such a generation may continue, including through the qualified entry points,
but neither prepare nor registration makes it eligible for GC.

The configured origin digest must identify the effective physical destination,
including its provider, effective endpoint/account, bucket/container, region and
key root. The application derives it from validated store configuration, not a
notification, prepared image or RPC JSON body. Azure uses its existing physical
namespace digest. Treat endpoint aliases conservatively; equal logical tuples
alone do not establish equal physical origins.

The new prepare and register entry points use the same JSON contracts with the
two separate configured arguments. Every bound attempt's generation must match
both. Prepare also requires every image's provider to agree. Its Azure path calls
the unchanged private 174328 prepare body with the configured digest in the
separate namespace argument. A late prepare never stamps an old generation.
Derived-object registration has the corresponding
`session_publication_register_object_origin` entry point.

Legacy claim, prepare, register and derived-register paths cannot mutate bound
work. They remain available for unknown generations. Both legacy GC RPCs refuse
all calls: an old client must not claim unknown objects or finish a bound lease.
The private copied registration bodies are owner-only implementation details,
not alternate runtime entry points. Publish, heartbeat and abandon retain their
existing attempt-fenced contracts; their image and object inputs have already
passed the guarded preparation and registration paths.

The new GC claim uses the existing JSON plus the two separate configured
arguments. It checks the immutable origin and complete destination tuple when
selecting and rechecking abandoned builders and objects. Tickets additionally
carry `provider` and `originSha256`. The new finish JSON adds `bucket`, `region`
and `keyRoot` to the existing lease, version and barrier evidence; finish checks
the origin and tuple before even an idempotent acknowledgement. The existing
user-fence, head, row-version, lease-expiry, generation-state and live-head checks
remain in force. In 174329 alone, Azure publication GC is refused before any mutation,
including for a newly bound Azure generation. 20261205174330_publication_azure_gc
removes only that refusal: Azure claim and finish then bind the generation's stored
origin (for Azure, the 174328 namespace digest recorded at birth) exactly as S3/GCS
origins are bound. Its down restores the 174329 bodies.

Unknown historical generations are quarantined from publication GC; this can
retain storage and is an intentional safe compatibility outcome. There is no
backfill, inferred qualification, automatic erase or owner-reconciliation shortcut.

### Unbound generations: unqualifiable, bytes preserved (M1, relayhistory-pipeline#617)

Decision (Skip, 2026-12-06, option a, for the current candidate): a retired
generation with no origin row is **unqualifiable**. Nothing erases it, and its bytes are
**preserved**. #617 stays open for remediation.

**Privacy consequence.** A privacy reset tombstones the session's reads, so these
generations are hidden from every read path. But every stored version under
`{keyRoot}/{org}/upload-generations/g=<gen>/…` may persist indefinitely: raw chunks
(`raw/…`), publication manifests (`publications/<uuid>/manifest.json`) and derived
objects (`publications/<uuid>/derived/…`). No redaction barrier is written at those
keys. Operators must record these bytes as retained, not erased.

**Source check of the existing erase paths** (2026-12-06, this candidate):

- Publication GC skips generations without a matching origin row:
  `ingest_publication_gc_claim_origin`'s selection and lock-time recheck in
  `supabase/migrations/20261205174329_publication_gc_origin.sql` (lines 517, 534, 541).
  It does this silently, with no ticket and no error.
- The per-session erase CLI (`src/session-erase/selfhost-eraser.ts`, line 250) refuses
  a manifest under a generation with `location_publication_generation`.
- The self-host erase worker's planner lists `upload-generations/g=…` keys
  (`selfhost-eraser.ts`, line 179). But its runtime begin
  (`ingest_operator_runtime_begin` / `_begin_azure`, `20261205174327_operator_azure_namespace.sql`
  lines 455 and 522) refuses while any `ingest_publication_heads` row exists for the
  session, and heads are never deleted. So that planner never runs for such a session.
- Per-user erase refuses (RH040) while a publication head or generation exists for the
  user (`20261105062320_ingest_org_admission_fences.sql`, line 1760).
- The neon-s3 and Azure erasure modules and `src/session-erase/runtime.ts` contain no
  `upload-generations` reference.
- The privacy reset SQL writes fences and purges rows only. It erases no object.

**Qualification evidence, read-only** (`src/session-ingest/publication-legacy-qualification.ts`).
The one independent historical binding is an Azure generation prepared between 174328 and
174329. Its images carry `target_namespace_sha256`, which 174328's prepare wrote from the
process configuration. For a configured Azure target, the verdicts are:

| Verdict | When |
|---|---|
| `qualified` | every image's digest equals the configured namespace |
| `unqualifiable_missing` | any image has no digest |
| `unqualifiable_no_images` | the generation has no image row, so there is no evidence |
| `refused_mismatch` | any image names another namespace (outranks everything) |
| `unqualifiable_unbound_provider` | an S3/GCS generation without an origin row (no endpoint or account was recorded) |

The check is a single SELECT run in a READ ONLY transaction. A `qualified` verdict is
evidence for a future, separately reviewed erase path. By itself it authorizes no deletion.

The generated rollback is unused-only. It requires READ COMMITTED and takes
transaction-held ACCESS EXCLUSIVE locks on the heads, generations, origins,
objects and attempts before checking emptiness. This waits for already in-flight
writers, observes their commits, and excludes new writes through rollback COMMIT.
Lock errors and deadlocks are terminal, with no automatic retry.
Besides exact applied-checksum and
later-migration guards, it refuses while *any* upload generation or object
survives, including unknown, Azure or imageless generations. It cannot restore
origin-blind GC over retained data. Empty-schema rollback restores the exact
previous bodies and removes the new grants, helpers and table.
