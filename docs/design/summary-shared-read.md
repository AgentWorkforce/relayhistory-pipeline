# Summary worker: one session read for both summary kinds

Status: design for review, then source (pipeline-4, 2026-12-08). Approved as reviewed source work only (Khaliq
"yes", 07:29Z via sessionspipelinegrok, to "the shared-read change"). Merge and deploy need his separate OK.

## Problem

`summary-short` and `summary-long` are separate stages of `sessions.pipeline_jobs`. Each job reads the whole session
(manifest, then every chunk, within the input caps) to build the same kind-independent digest
(`handler.ts loadDigest`, which takes no `kind`), and then calls the summarizer for its kind. So every session is read
twice. Each replica runs one job at a time (`runWorker`), with a 150 s read deadline. On 2026-12-08 the backlog was
about 226k long and 221k short jobs at about 3.8 completions/min on 4 replicas (pipeline-3's diagnosis: read time
dominates).

## Design: build the sibling from the same digest

When a job of kind K for session S has a digest (`buildOutcome` reached `status: "digest"`), it also produces kind
K' (the other kind) from that same digest, and publishes it through the existing publish path for K'. The K' job,
when it comes, finds its row current (`isCurrent`: same revision, content sha, key id and object key) and returns
`skipped / summary_current` after one manifest GET and one row read. That uses no chunk reads and no model call.

- **Gated:** `BOB_COSTAS_SHARED_READ=on` (default off; off is byte-for-byte today's behaviour).
- **Only when the sibling is due:** read K' row first. Build K' only when it is absent or not current at this
  manifest (the same `isCurrent` rule). If the K' row is newer (`stale_revision`) or current, do nothing.
- **Regeneration flags on (`bobCostasRegenFromEnv` non-null):** no sharing. Coverage/retry/config-due decisions stay
  on K's own job (keeps the regen paths unchanged).
- **Time budget:** build K' only if at least `BOB_COSTAS_SHARED_READ_MIN_REMAINING_MS` (default 60 s) of the
  delivery's lease budget remains after K is published. Otherwise the K' job does its own read as today.
- **Same publish path:** K' is published exactly as a K' delivery would publish it (record, encryption under the
  current key, the `session_summaries` upsert, the directory write and the short-summary directory projection for
  `short`, the content-quarantine guard, the advisory lock). Refactor that section of `bobCostasHandler` into a
  function `publishOutcome(kind, outcome, m, ...)` used by both, so there is one implementation.
- **Failure isolation:** any error while building or publishing K' is logged (code only) and swallowed. K's own
  result is already committed and is returned unchanged. The K' job then runs as today.
- **Quarantine and empty:** a non-digest outcome (`quarantined`, `empty`, `unsupported`) is NOT shared. The K' job
  makes its own decision; that keeps every privacy path (`failAfterPublish`) on its own delivery.
- **Budgets:** the K' model call goes through the same summarizer, with the same per-org/per-session budgets
  (`BOB_COSTAS_BACKGROUND_DAILY_BUDGET`, `BOB_COSTAS_GLOBAL_DAILY_CAP`). Model spend per session is unchanged.

## Why not a cache

An in-process digest cache only helps when the same replica takes both jobs close in time; nothing arranges that.
A shared digest object (S3 or SQL) would store derived transcript content outside the summary encryption and
retention contracts. The sibling build needs neither.

## Races

- **K' delivery runs concurrently on another replica.** Both publish through the same advisory lock and upsert;
  the second writer sees the first's current row (same revision and content) and the outcome is the same summary
  either way. The existing "a concurrent ready same-revision row" guard covers the quarantine edge.
- **A newer revision lands meanwhile.** The upsert keeps the newer revision (existing `stale_revision` and the
  revision column); the K' job for the new revision then reads as today.
- **Erase fence (sessions-erase-worker-fence, in flight):** its hunks go into the write section. The shared build
  publishes through the same `publishOutcome`, so the fence covers K' too. Coordinate the rebase with that lane.

## Expected effect (not a prediction)

Chunk reads per session halve (one read for two outputs), and the K' job shrinks to a manifest GET plus a row read.
The model calls are unchanged. How much completions/min rise depends on the read share of job time, which is not
measured yet (no worker metrics without EKS read).

## Tests

- **Flag off:** byte-for-byte today's behaviour (both kinds read; no sibling publish).
- **Flag on:**
  - A short delivery publishes both kinds from one chunk read (store GET counter).
  - The later long delivery skips `summary_current` with zero chunk GETs.
- **Sibling skipped:** current, newer revision, regen flags on, not enough time left, and a non-digest outcome.
- **Sibling failure:** a failure in the K' build or publish leaves K's result unchanged, and the K' job later
  succeeds alone.
- **Concurrent sibling delivery:** a race through the lock gives one consistent row.
- **Short directory projection:** written for a short sibling exactly as for a short delivery.
