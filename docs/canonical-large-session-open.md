# Opening large sessions on the self-host read API

A session of a few thousand small chunk objects could not be opened on the self-host read API. One example
had 2,765 chunks and about 61 MB. The dashboard's events, message-id and turns requests each answered 503
`backend_unavailable` at the canonical deadline. This note covers what changed (service-canonical.ts,
canonical-snapshot-cache.ts), the decisions behind it, and what is still open.

## Why it was slow

Every canonical read (timing, turns, message ids, metadata/catalog, events, every events page) called
`canonicalSnapshot` on its own. That reads and validates every manifest and every chunk: the pointer and manifest
identity, prefix, hash chain, each chunk's stored and raw digest, the scrub markers, record counts, scope bounds,
the fold and the directory metadata. A dashboard open asks for the same snapshot three or more times at once, and
every later page asks again. With today's EO values (READ_API_CANONICAL_FETCH_CONCURRENCY=4 and ~25 ms per S3 GET),
one snapshot of 2,765 chunks takes about 20 s, above the 15 s deadline. An open takes about 40 s
(`benchmarks/canonical-open/bench.ts`).

## What changed (self-host service only; every knob defaults off)

| Knob | Effect |
| --- | --- |
| `READ_API_CANONICAL_SNAPSHOT_CACHE_BYTES` | One read per (identity, source generation), shared by every route, kept in a byte-bounded LRU, newest generation per session only |
| `READ_API_CANONICAL_BUILD_DEADLINE_MS` | How long a shared read may run, whoever waits for it (default 120 s) |
| `READ_API_CANONICAL_CHUNK_CACHE_BYTES` | Stored chunk bodies kept by content address; a new generation fetches only its new chunks |
| `READ_API_CANONICAL_FETCH_CONCURRENCY` | Cap raised from 16 to 64 |

Also, the events route converts a snapshot's rows to event rows once per snapshot (a WeakMap), not once per page.

The hosted Worker and Lambda are unchanged: they never call `serviceCanonicalDeps`. share-transcript is unchanged
too: its proof must rest on its own reads of every pointer and object, so it never uses either cache.

## Decisions

**Page 1 is not cut from a prefix of the chunks.** The brief asked for page 1 from the first chunks it needs. A
canonical record is an upsert with revisions, and a later chunk can revise or delete a record that an earlier
chunk holds. Events also sort by timestamp, not by chunk. So a prefix cannot prove that page 1 is exact: it could
show a superseded revision or a deleted record. Instead, the whole read runs once per generation and every request
of that generation shares it.

**Whole-manifest validation stays, and runs once per generation.** It is not moved or dropped. The cached value is
exactly what `canonicalSnapshot` returned after all of its checks, including its own before-and-after pointer
recheck. Each request still reads its own pointers through the tenant-bound read role, which is the authorization
boundary, before anything is served. A refused pointer set refuses exactly as before. The cache serves only the
generation that the request's own pointers hash to, and the generation hashes the identity and every live pointer
tuple. A new upload, an erasure, a delete or a pointer move changes the generation (or removes it), so a stale
snapshot is never served. If the shared read itself finds a newer generation than its waiters' pointers named, the
result is kept under the generation it found, and the waiters get a 503 `source_generation_changed`. Their retry
reads its own pointers again and is served the newer snapshot. Per-request checks after the read (erasure tombstones, operator fences) still run on
every request. A failed read is not cached. A request that finds no live pointer drops what the cache kept of that
session. One behaviour differs from before: in the moment after a manifest or chunk object is deleted but before
its pointer is tombstoned, a cached snapshot of that generation is still served, where a fresh read would have
answered 503. That content was fully validated for exactly that pointer set, and the erasure fences still apply on
every response.

**The shared read outlives the request that started it.** A request still answers 503 with Retry-After: 1 at its
own deadline. The read goes on under `READ_API_CANONICAL_BUILD_DEADLINE_MS`, and the retry joins it or gets its
result. At most four shared reads run at once; past that, a request reads on its own under its own deadline, as
before.

**Chunk bodies are cached by content address, and every check still runs.** A chunk key names the chunk's raw
SHA-256, and the manifest entry names its stored SHA-256. A body is kept only after its stored digest matched. A
kept body still goes through every check a fetched one does (size, stored digest, bounded zstd, raw digest, UTF-8,
record counts). The scrub marker and reader maximum are part of the cache key, so a kept body is returned only
where the same object-metadata scrub check already passed. With `READER_MAX_RULESET` set, each chunk object's own
scrub metadata is checked on every GET, which a kept body would skip, so the chunk cache is not used at all (no
hits, nothing kept); the snapshot cache still is. The only check given up for a kept body is noticing that its
object was deleted while a manifest still lists it, which corrupts nothing.

**Generation key order.** `canonicalSourceGeneration` hashes the identity object as given, key order included, and
each route builds it in its own order. Shared reads normalise to the events route's order, so its cursors keep
their generation across the change.

## Measured (local, synthetic, `benchmarks/canonical-open/bench.ts`)

2,765 chunks, 24,885 records, 65 MB raw, 25 ms added to every GET:

| Configuration | Open (events + message ids + turns) | Page 1 after open |
| --- | --- | --- |
| Today's EO (concurrency 4, no caches) | 40.8 s, 20 s per snapshot | n/a (past the 15 s deadline) |
| Concurrency 16, no caches | 12.5 s | about 1.3 s more |
| Concurrency 64, both caches, cold | 2.4 s | 0.17 s |
| Same, warm (next request) | 0 GETs | 5 ms |
| Same, after a 10-chunk append | 1.2 s, 10 chunk GETs | 0.17 s |

With no network delay at all, one snapshot of this session is about 2 s of CPU. About half of that is the
projection and about a third is the directory-metadata validation. So a cold open of a session this size cannot
get under 2 s from per-request reads alone; that needs write-time work (compaction, below).

## Sizing

The snapshot budget is charged with each kept snapshot's raw scope bytes, at least 64 KiB per snapshot, and
holds at most 1,024 snapshots; a chunk body is charged at least 1 KiB. So many small sessions cannot grow either
cache past its budget. In memory, a kept snapshot's rows take
about 4 to 6 times that. The chart's default read API limit is 512Mi. One 65 MB-raw read peaks at about 600 to
900 MB RSS with or without the cache, so a deployment that serves sessions this large must raise the pod limit
whatever the cache settings. Fetch concurrency also bounds the chunk bodies held at once (each capped at 16 MiB
stored), so 64 suits sessions of many small chunks, not sessions of few large ones. A starting point for a 2Gi pod: snapshot cache 128MiB, chunk cache 64MiB (stored,
compressed bytes), concurrency 64.

## Still open

- **Compaction.** Merging chunks in the manifest is not safe. The hash chain covers each chunk's unscrubbed source,
  which is never stored. It also keys ingest batch dedup by seq, live-tail and pointer-pin prefixes, and the
  indexer's lag-certify append proof. Two steps instead:
  1. `SEARCH_INDEX_CHUNK_CACHE_BYTES` (session-pipeline Lambda and self-host consumer; default off) gives the
     indexer the same content-addressed `ChunkBodies` cache. When a session's stored chunks fit the budget, a warm
     pass fetches only its new chunks and a streamed scope's later passes fetch nothing. A scope larger than the
     budget evicts as it reads and re-fetches as before. Every per-chunk check still runs. Hosted, it is the stack
     setting `searchChunkCacheMiB`. A Lambda keeps the cache only while its execution environment stays warm, with no
     session affinity, so it pays most on the self-host consumer.
  2. Next, "packs": byte-for-byte concatenations of a quiet session's stored chunks under its prefix, with a sidecar
     index. Readers range-read a pack and verify each slice against the manifest's own digests. The manifest, chain
     and writers stay untouched, and erase already covers the prefix.
- **Progressive rendering** in the dashboard (streamed or ndjson responses) is not started.
