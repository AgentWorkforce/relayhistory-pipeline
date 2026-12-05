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
remain in force. Azure publication GC is refused before any mutation, including
for a newly bound Azure generation. This migration does not qualify Azure GC.

Unknown historical generations are quarantined from publication GC; this can
retain storage and is an intentional safe compatibility outcome. There is no
backfill, inferred qualification, automatic erase or owner-reconciliation shortcut.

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
