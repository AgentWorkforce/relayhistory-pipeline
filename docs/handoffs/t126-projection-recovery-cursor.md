# T124/T126 default projection recovery: durable leg-3 cursor (design for slot review)

Status: DESIGN for Pipeline review. No slot, migration, apply or hosted run. The offline state is dec72e1d (best-effort
rotation). The design direction (dedicated cursor, generation CAS, 24-link cap kept) was accepted in 70f506139577.

## Deployed role and namespace boundary (from source)

- The reconcile runs in the session-pipeline Lambda (`runReconcile`) on `rt.deps.pointer.db`, which is
  `supabasePool(secret.hoopdb_url)` (lambda.ts:719). The secret header names it "the hoopdb runtime role" (lambda.ts:22).
- The bootstrap creates that role as `bulls96_runtime` (supabase/bootstrap/hoopdb_runtime_role_supabase.sql,
  `runtime_role=bulls96_runtime`, with an optional `workload_role` login). The DEPLOYED login name lives in the secret,
  not in source: infra must confirm it before the grants are written.
- Namespace = `env.keyPrefix` (`PIPELINE_KEY_PREFIX`, for example `96bulls`), the same prefix that bounds legs 1 and 2
  (`manifest_key LIKE prefix/%`). One cursor row per namespace.

## Objects (one migration; the slot is Pipeline's)

```
sessions.search_projection_recovery_cursor(
  namespace text PRIMARY KEY CHECK (namespace ~ '^[A-Za-z0-9._-]{1,64}$'),
  org_id, workspace_id, harness, session_id text NOT NULL DEFAULT '',   -- seek tuple: session_index PK prefix
  lap bigint NOT NULL DEFAULT 0, generation bigint NOT NULL DEFAULT 0,
  stuck_org, stuck_ws, stuck_harness, stuck_session text,               -- the exact failing tuple, or NULL
  stuck_count int NOT NULL DEFAULT 0, stuck_attempt text,                -- distinct-attempt counting (below)
  lap_skipped bigint NOT NULL DEFAULT 0, updated_at timestamptz)
sessions.search_projection_recovery_namespaces(namespace text PRIMARY KEY, role_name name NOT NULL)  -- cross-namespace denial
CREATE INDEX CONCURRENTLY-free: si_canonical_live ON sessions.session_index
  (org_id, workspace_id, harness, (coalesce(canonical_session_id, session_id))) WHERE deleted_at IS NULL
```

- Functions: `projection_cursor_read(ns)` and `projection_cursor_advance(ns, expected_generation, …)`. Both are SECURITY
  DEFINER with `SET search_path = pg_catalog, pg_temp`, and every object is schema-qualified. `REVOKE ALL ... FROM PUBLIC`;
  EXECUTE is granted only to the runtime role. No table grant.
- Cross-namespace denial: both functions require
  `EXISTS (namespaces WHERE namespace = ns AND role_name = session_user)` (or `pg_has_role(session_user, role_name,
  'MEMBER')`); otherwise ERRCODE 42501. Tested with a second role on its own namespace.
- Atomic first-row creation: `projection_cursor_read` does `INSERT ... ON CONFLICT (namespace) DO NOTHING`, then
  `SELECT`, in one statement batch under the function's own snapshot. Two concurrent first reads give one row,
  generation 0.

## Seek tuple, aliases and measured cost

- **Unique seek tuple:** `(org_id, workspace_id, harness, session_id)`, the session_index primary-key prefix. A page is
  `SELECT DISTINCT` on it over live rows, after the stored tuple, ordered, with `LIMIT`. It is stable (a row's PK never
  changes) and unique per scope key, however many machines.
- **Canonical currency across aliases:** for each selected key the currency predicate is evaluated for its CANONICAL scope
  (`coalesce(canonical_session_id, session_id)`: the directory row and sources), exactly as alreadyCurrent does. An alias
  key and its canonical key may both be selected, which gives duplicate hints for one canonical scope. That is harmless,
  because the pickup resolves the canonical scope under the locks. Neither key is skipped.
- **Measured (native PG17.11, 142,800 pointer rows, 40% tombstones, 60,000 scopes, 1% at 40 machines, EXPLAIN ANALYZE
  BUFFERS):** the page scan is an index scan on session_index_pkey (541 buffers per 500 scopes). The canonical-currency
  subquery is 373k buffers per page without the partial index, and 4.1k buffers (about 12 ms) with it, flat at the
  start, middle and end of the keyspace. The current dec72e1d md5 query is 117 ms per page and linear in N.

## Advance semantics (projection_cursor_advance)

`advance(ns, expected_generation, new_tuple, lap_done boolean, failure jsonb NULL)` is one UPDATE ... WHERE namespace = ns
AND generation = expected_generation RETURNING; zero rows means a stale or concurrent writer, so the caller STOPS.

- **Monotonic within a lap:** the UPDATE also requires `new_tuple > stored_tuple OR lap_done`. A backward seek within a
  lap is rejected (an error, so the caller stops).
- **Wrap:** `lap_done` sets the tuple to `('','','','')`, `lap = lap + 1`, and clears stuck state. It is used when a page
  returns fewer rows than the limit, including the EXACT-page boundary: a page of exactly `limit` rows is followed by one
  more (empty) query before the lap is declared done.
- **Prefix-then-failure:** the caller commits after every K rows and at the deadline. On a send failure the caller
  commits the successful PREFIX (the tuple of the last row whose hint was sent) AND the failing tuple in the same CAS:
  `failure = {tuple, attempt_id}`.
- **Distinct-attempt counting:** stuck_count increments only when the failing tuple equals the stored stuck tuple AND
  `attempt_id` (the chain link id: since#link) differs from `stuck_attempt`. A different failing tuple resets it to 1.
- **Skip:** when stuck_count reaches 3, the next link skips exactly that tuple. It advances past it, `lap_skipped += 1`,
  and logs "projection recovery skipped" (metadata only). The lap is then reported INCOMPLETE
  (`projectionComplete: false, skipped: n`). The skipped scope is retried on the next lap, because wrap resets the tuple
  and the stuck state.
- **Crash after send, before CAS:** the next link resumes from the last committed tuple and replays at most K rows.
  Duplicate hints are harmless: the pickup re-reads under the locks. On FIFO, a replay AFTER the 5-minute dedup window
  is a fresh message with a fresh nonce (since#link), so it is processed again, idempotently.

## Proofs to deliver after slot assignment

Real PG17 two-backend plus both queue paths:
- concurrent first-row creation;
- CAS loser stops;
- a backward seek is rejected;
- cross-namespace denial (42501);
- an exact-page wrap;
- prefix-then-failure persisted under one generation;
- distinct-attempt counting, then the skip, then the lap reported incomplete, the tail progresses, and the skipped scope
  is retried next lap;
- a crash after send and before CAS, replayed on standard and on FIFO, before and after the dedup window;
- monotonic progress across two or more independently capped schedules with repeated interruptions at one boundary;
- a DEFERRED poison scope is distinguished from a RECOVERED one: the skipped scope is logged and counted as deferred
  (lap_skipped), never as recovered. After wrap it is retried, and it is recovered only once its own pickup succeeds;
- repeated crashes BEFORE the first successful CAS: each interruption replays at most K rows (the duplicate-work bound),
  but no progress is durable until a checkpoint commits. The proof shows N crashes, then one successful link, and progress
  from that commit only. The guarantee is stated per committed checkpoint, not per link;
- duplicate and concurrent links: two links from one persisted generation; one CAS wins, the other stops after at most K duplicate hints; and a restart after each;
- the PG17 plan check (si_canonical_live used; the per-page buffers bound), with skew and tombstones as measured above.

## Slot request contents

The table, the namespaces table, two functions, the grants, and the partial expression index.
- **Cross-namespace denial depends on deployment topology:** it separates namespaces only when each prefix's
  reconcile runs as a DISTINCT session_user. Deployments where several prefixes share one deployed login get no
  isolation between those prefixes: they share a trust boundary by construction. The slot request must list which
  prefixes share the deployed session_user (infra to confirm alongside the role).
- **Index build locking:** a plain `CREATE INDEX` takes a SHARE lock on session_index, which blocks writes for the build;
  measured here at 150 ms for 142,800 rows (86,400 live) on local PG17. That is a SYNTHETIC figure and does not establish the production lock duration, which scales with the real table size and concurrent load. `CREATE INDEX CONCURRENTLY` cannot run inside the migration
  transaction, so its use depends on how the runner handles non-transactional statements. That is Pipeline's call.
- **Rollback:** drop the functions, then the tables, then the index. Nothing else depends on them; the leg-3 code falls
  back to the best-effort dec72e1d mode when the functions are absent (a feature probe, like Reader v2).
