# Node Locker stage workers

Bob Costas, Referee and the HoopDb indexer use `nodeLocker: "custom-stages"` in their Node service entrypoints. This admits their existing Locker readers when Azure authenticates through a pod-local SAS lease socket. SAS values remain in RAM; the Worker-safe raw-store environment receives no Azure key or SAS mapping.

The worker validates a nonempty, unique stage set and exactly one explicit handler function for each claimed stage. Mixing this mode with `ownLocker` or a default `impl` is refused. Only those handlers are exposed to stage dispatch; an unclaimed stage is quarantined by the existing queue consumer instead of reaching a vendored fallback. The indexer explicitly wires object-landed fan-out, its Node-backed pointer index and backfill activation. Its reconcile tick receives the validated non-storage bindings and reads/listings through the same Node Locker.

The generic worker raw-store guard and the separate zero-stage `ownLocker` contract are unchanged. This does not enable vendored raw routes, session briefs, analysis, presigning, direct upload or operator erasure. Those paths retain their own provider and authorization checks.

The startup regression runs the three actual entrypoints in isolated processes with fake SQL readiness/queue adapters, real Unix lease sockets and synthetic native Blob responses. It checks readiness, actual claimed handler invocation, the indexer reconcile listing, SAS renewal and absence of Shared Key authorization. It does not establish live Azure qualification or real database schema/role readiness.
