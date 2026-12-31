# Live sessions

A session's new activity reaches every open viewer as soon as ingest has stored it. This page
covers the read API's stream and the hint that makes a new session readable early.

## How it works

Ingest already seals each batch into scrubbed chunks and advances the session's `manifest.json`
before it acknowledges the upload. That manifest is the live log: nothing is copied, and the stream
can only show what is durably stored.

1. The read API checks the manifest's ETag (every 150 ms while the session moves, 500 ms after a
   minute of quiet, 1 s after ten minutes; quiet counts from the session's last stored upload, not from when
   the stream opened). Viewers of one session share the check.
2. When it changes, only the new chunks are read and projected with the same code as `/events`.
3. A bounded window of recent records (up to 1 MiB or 128 uploads when the stream opens, 256 to
   512 KiB while it follows) is projected before and after. The difference is what the viewer gets: new, revised and
   removed events.

Anything that cannot be answered exactly this way ends in a `resync`, never in a guess. A record that ages out
of the window leaves its newest revision (or delete) behind, so a stale copy that arrives later stays hidden; a
later revision of a record from before anything the stream held (after a reconnect, say), or a delete of one,
is a `resync`. Within one machine, ingest never stores a revision at or below one it already stored.

Across machines the session keeps one copy of each record: the one accepted last, by a seat that is
allocation order, not storage order (and the fold refuses a contended record without seats). Nothing the stream
holds tells which copy that is when a machine has history the stream never read. So while any machine has such
history (before its window, or trimmed), a delivery record from another machine is not guessed at: while
following, or after a reconnect, it is a `resync` (`acceptance_without_history`); in an opening it is left to
`/events`, which folds the whole session, when `/events` reaches its chunk, and is `index_behind` until then.
A session spans machines only when two origins capture the same provider files ("Continue here" starts a new
session); such a session with a long history falls back to `/events` on each change, and one whose machines
are all held whole stays live.

## `GET /v1/sessions/:sessionId/live`

Query: `workspace` and `source` (required), `cursor`, `maxContent` (as on `/events`). The same bearer,
workspace and visibility rules as `/events` apply. The answer is `text/event-stream`:

| Frame | Data | What the client does |
| --- | --- | --- |
| `ready` | `sessionId`, `source`, `complete` | `complete: true`: the first `events` frames hold the whole session |
| `events` | `events`, `removed`, `cursor?`, `storedAt` | merge by (`machineId`, `source`, `kind`, `eventId`); keep the last `cursor` |
| `resync` | `reason` | drop the cursor and load `/events` again |
| `end` | `reason`, `cursor?` | `renew`: reconnect now with the cursor; otherwise back off first |

Lines that start with `:` are keep-alives. `cursor` comes only on the last frame of an advance, so a
client that resumes can see an event twice but never miss one. `storedAt` is when the manifest was
written, for measuring latency; it is null on the opening frame.

| Status | Meaning |
| --- | --- |
| 404 | not found, not visible, or not indexed yet (`Retry-After: 1`) |
| 409 `live_resync` | the cursor no longer fits; open again without it. With `Retry-After: 2` (reason `index_behind`): the index is more than 512 uploads or 8 MiB behind the newest upload, so open again after the wait |
| 501 | this deployment or workspace has no live stream; use `/events` |
| 503 `live_busy` | too many open streams, or too much held by them (256 per process, 32 per user and 128 MiB; hosted, 32 per isolate, 8 per user and 48 MiB); `Retry-After: 5`, use `/events` meanwhile |

The stream is on wherever the self-host service has a canonical store, for the workspaces in
`READ_API_DIRECTORY_WORKSPACES`. The hosted read Worker serves it the same way wherever its raw store
is configured and `READ_API_RAW_STORE_OTHER_READS` is not `off`. There each stream checks the manifest
for itself, because one Worker request cannot wait on another's read.

Without a cursor, the stream opens at the newest uploads but never later than the session's pointer, the
generation `/events` reads: if the index is behind, the opening reaches back to it (within the 512-upload,
8 MiB catch-up bound), so nothing falls between the two. `complete: false` then means only what `/events`
already shows is left out.

Clients read the stream with a streaming `fetch` and the bearer header, not `EventSource`, which can send
neither the header nor the cursor: frames carry no `id:` or `retry:` lines. The client keeps the last
`cursor`, reconnects on `end` (`renew`) and reloads on `resync`. The stream follows one session whose id the
client already has; the session list is still read from `/v1/sessions`.

A proxy in front must not buffer the response (`X-Accel-Buffering: no` is set) and must allow an
idle time above 10 seconds.

## When access ends

A stream sends content for at most 30 seconds, counted from the moment its bearer verified (before the erase-fence lookups and before the stream reads anything), however slowly it opens and however late the client first reads it; a body first read after that gets only the `end` frame. A reconnect runs every check again. A client that stops reading
without leaving is ended after 60 seconds: its body errors (so node:http and the Worker runtime drop the
response; the Worker's wrapper sees the failure even if nothing pulls again, and closes the tenant client once),
any read the stream is waiting on is aborted, and its slot (with its charge) is given back only once the
generator has settled; a slot is never reclaimed by age. A hosted request the runtime kills outright runs no
release, so its slot stays taken until the isolate is recycled: new streams then get `live_busy` and use `/events`. A failed chunk read is reported only once the reads beside
it have ended. Parsed manifests no stream holds stay cached for up to 10 seconds, at most 16 MiB per process (a
hosted stream's cache is its own, and ends with it). Every manifest a stream takes, read, cached or shared with
another stream's read, is charged to it whole as it is taken (a replacement and the copy it replaces are both
held until the stream swaps), and an advance reserves every source's growth at once
before it reads. Separately, node:http closes any
response that makes no progress for 65 seconds. While it is open, the live
pointer of every machine the content came from, the erasure fences and the operator fence are read again
right before each frame with content, and every 5 seconds in between. If any of them changed, the frame
is not sent and the stream ends with a `resync`. A revoked token can stay accepted for as long as its
introspection is cached (up to 60 seconds) plus one stream's 30 seconds from authorization, so about 90 seconds at worst. The per-frame checks cover erasure and the operator fence, not the bearer: within a stream, the bearer is the one checked when it was authorized.

## Long sessions

Every upload adds one chunk, and about 400 bytes to the manifest, which is written whole each time.
Session reads accept a manifest of up to 4 MiB, about 10,000 uploads to one session from one machine;
past that the session's canonical reads, this stream included, are refused. Nothing merges old chunks
yet. A resume or an advance that is more than 512 uploads or 8 MiB behind is a `resync`.

Each open stream holds its window and the parsed manifest of every machine it reads, about 640 bytes per
upload (some 6 MiB for a session at the manifest limit), plus about 200 bytes per record that aged out of its
window, plus the batch it last returned until that has been sent. A stream reserves that before it reads
anything: each manifest body before it is fetched and parsed (about twice its stored size; at most four are
fetched and parsed at once per process or isolate, and nothing waits for one of those four: a fifth is refused
outright, so a load that never settles cannot hold later streams. An opening refused that way gets `live_busy`, a
following stream simply looks again on its next tick, and a check before content ends the stream with
`end` (`renew`) at the last cursor the client was given. The body read is held to the size its HEAD gave, so a
manifest replaced by a larger one in between is a `resync`), its whole opening at its peak (window and batch, a stretched
opening included), and each advance with the manifest's growth. One that would take the total past the budget (128 MiB per self-host process, 48 MiB per hosted isolate, where
each stream reads its manifests for itself) is refused with `live_busy` (503) when it opens, and ends with a `resync` (reason `live_busy`) while it follows.

## New sessions

The stream needs the session's row in `sessions.session_index`, and the self-host indexer's scan runs
once a minute. So after each commit ingest sends the advanced manifest keys on the Postgres channel
`sessions_manifest_advanced`, and the indexer handles them at once:

- **pointer lane:** writes the pointer, which makes the session readable and live;
- **search lane:** indexes the content for search. It reads the session again, so each session rests
  for ten times as long as its last pass took (1 to 60 seconds).

The scan finds what these hints miss (`src/session-pipeline/discovery.ts`). Each scan first lists the folders of
sessions started in the last 7 days, and checks the 1,000 most recently indexed manifests plus the next 4,000 of a
round over all others for a change or a deletion. Then it continues a sweep over every object of every organization,
which can take many scans. The sweep is the safety net, and only a finished sweep moves the high-water mark. A session
first uploaded more than 7 days after it started is found by the sweep, not by the quick passes.

A scan writes every pointer it found first, then runs search passes only until the next scan is due
(`CONSUMER_RECONCILE_EVERY_MINUTES`; at least half that time, and at least one pass). The sessions left wait in
`sessions.search_consumer_pending` with 0 attempts. They run oldest first, in every scan. When the passes over what the
scan found run past its end, the waiting sessions still get as long as those took, at most half the scan interval.
Waiting is not a failure and never leads to a dead letter. Removals of deleted sessions do not wait. A pass that has
started is never cut off, so a new session can still wait for the longest single pass.

With `CONSUMER_SEARCH_LANES=true` (default off; streaming on) a third lane takes every session too large for one
whole read:

- **large-scope lane:** one such session at a time, oldest hint first. After a run a session rests as long as the
  run took (5 seconds to 5 minutes), so the other large sessions hinted meanwhile go first.

The search lane and the scheduled scan then never stream. A session that would stream is handed to the
large-scope lane before anything is written for it. It stays owing a pass (partial in the search state) until that
lane indexes it, and the scan's re-send of partial sessions finds it again if the hint is lost. A session that is
busy (another pass holds it, most often the large-scope lane's own long pass) also goes to that lane, which runs it
after the pass holding it. So there is no busy retry row or dead letter in the scan, and no retry loop in the
search lane. A large session whose pass keeps failing backs off, from 10 seconds doubling up to 6 hours, until a pass
succeeds. A small session therefore never waits behind a large one. Off, a pass that streams (25 minutes on a large session) holds the search
lane, and every session hinted after it waits.

The flag changes two other things:

- **The scan completes with stale sessions left.** Its high-water mark used to wait until no session was partial.
  A session too large to index, or a large one still being written, kept it frozen for good. The partial sessions
  are re-sent every scan whatever the mark is, so their passes do not depend on it.
- **Staged size refusals are cached per source stamp.** With staged reconcile, a session refused by a size
  budget the same source always meets again (the keyed-records cap or a per-pass read budget) is not claimed or
  read again on each re-send. The deadline is never cached. Any new upload changes the stamp, so a session that
  grows or is rewritten is judged again, as is every session after a restart.

With `SEARCH_INDEX_LAG_CERTIFY=true` too, a session handed to the large-scope lane is first certified in a
lane of its own. This takes seconds even for a large session, because it reads only the chunks added since the
session's last complete search pass. It proves that the newer revisions only appended plain inserts:

- the same canonical id, and the same live pointers, compared by manifest key (one machine can hold several live
  pointers of one canonical session, so pointers are never compared by machine);
- every manifest's `content_sha256` chain passes through the digest that pass recorded;
- every new record is a first-revision upsert, with a payload, of a kind that never contends across origins.

The certificate is written for that directory epoch and those exact pointers. Any later revision, move, tombstone
or canonical change outruns it, and a complete pass clears it. The read API may then serve the last complete pass's
rows as lagging (`READ_API_LAGGING_AS_COMPLETE`, off by default) instead of leaving the session out.

Anything not proved leaves the session partial, as before. Unproved changes are the ones that can remove content
without an erase:

- a pointer move;
- an export rewritten at the same key;
- a canonical change;
- a newer revision, a delete, or a delivery record in the appended chunks.

The same flag lets a large session that keeps being written to finish.

- **Before:** each upload moved the directory epoch under the pass. The pass's directory write then failed
  (`directory_event_sources_changed`), and such a session never completed.
- **Now:** when that happens, the pass proves in its own transaction that the pointers since only appended plain
  inserts. If they did, it records itself complete at the epoch and digests it read, certified for the current
  epoch, and the session reads as lagging.
- **Paths covered:** the whole read and the in-transaction streamed reconcile.
- **Not yet covered:** the staged reconcile, which abandons such a run earlier and restarts it as before.

The search state keeps the newest complete pass (`last_complete_*`) and the certificate (`lag_safe_*`) in nullable
columns the consumer bootstrap adds. The consumer refuses to start the flag before the bootstrap has run.

The message is a hint and holds only a sealed manifest key. The indexer reads the manifest itself, under the
session's lock, so a lost, repeated or forged message cannot change what is indexed. The scheduled
scan stays the authority, with its retries and dead letters, and covers a dropped listener and
batches large enough to be staged. There is no new table, grant or migration.

Postgres cannot restrict who listens on a channel, and a manifest key names an org, a machine and a
session. So ingest seals each key (AES-256-GCM) with a random key kept in the install's own bucket at
`<root>/.live/v1/hint-key.json`. A database role that listens learns only that something was stored; opening
a message takes the bucket access that reads the sessions themselves. Ingest creates the object as it
starts, never while it admits an upload, and tries again each minute until it has it. Ingest needs to read
and create it and the indexer to read it; without that the hints stop, with a warning, and the scan covers
them. Deleting the object rotates the key once ingest restarts.

With `INGEST_LEDGER=s3` this is the only statement an admission sends to Postgres. It goes out after the
commit and nothing waits for it, so uploads are accepted the same when Postgres is slow or down. A
statement that never answers is given up on after 8 seconds, and at most two can be stuck at once.

The indexer's pool is 12 connections (it was 4), plus one held open for `LISTEN`. `LISTEN` needs a
direct or session-mode connection; behind a transaction-mode pooler the hints do not arrive and
sessions appear at the next scan. Every indexer replica listens and handles every hint; with several,
the extra passes are harmless. Size the database for 13 connections per indexer replica.

Only the self-host services send the hint. On the hosted path a new session becomes live when its hosted
pointer is written, as fast as it becomes readable through `/events` today.

## Measuring

Each closed stream logs one line with `frames`, `events`, `live_lag_p50_ms` and `live_lag_max_ms`:
the time from the manifest being stored to its events being sent. That leaves out the client's own
capture and upload, which must be measured from the writing machine. The stored time is S3 Last-Modified,
whole seconds on S3, so the logged lag cannot resolve below a second there. The pipeline e2e step
`read.live` reports, over 20 uploads, p50/p95 from an upload request leaving to its SSE frame arriving and from
the upload's 200 to that frame, plus a new session's first content. It gates only on a median under 5 s, as a
loaded CI machine is no latency benchmark. Desktop capture before the upload and rendering after the frame are
not in it: activity-to-visible latency is measured on staging with a real Desktop and viewer.
