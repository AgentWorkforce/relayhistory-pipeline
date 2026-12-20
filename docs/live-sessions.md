# Live sessions

A session's new activity reaches every open viewer as soon as ingest has stored it. This page
covers the read API's stream and the hint that makes a new session readable early.

## How it works

Ingest already seals each batch into scrubbed chunks and advances the session's `manifest.json`
before it acknowledges the upload. That manifest is the live log: nothing is copied, and the stream
can only show what is durably stored.

1. The read API checks the manifest's ETag (every 150 ms while the session moves, 500 ms after a
   minute of quiet, 1 s after ten). Viewers of one session share the check.
2. When it changes, only the new chunks are read and projected with the same code as `/events`.
3. A bounded window of recent records (up to 1 MiB or 128 uploads when the stream opens, 256 to
   512 KiB while it follows) is projected before and after. The difference is what the viewer gets: new, revised and
   removed events.

Anything that cannot be answered exactly this way ends in a `resync`, never in a guess.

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
| 409 `live_resync` | the cursor no longer fits; open again without it |
| 501 | this deployment or workspace has no live stream; use `/events` |
| 503 `live_busy` | too many open streams (256 per process and 32 per user; hosted, 32 per isolate and 8 per user); use `/events` |

The stream is on wherever the self-host service has a canonical store, for the workspaces in
`READ_API_DIRECTORY_WORKSPACES`. The hosted read Worker serves it the same way wherever its raw store
is configured and `READ_API_RAW_STORE_OTHER_READS` is not `off`. There each stream checks the manifest
for itself, because one Worker request cannot wait on another's read.

A proxy in front must not buffer the response (`X-Accel-Buffering: no` is set) and must allow an
idle time above 10 seconds.

## `GET /v1/sessions/:sessionId/records`

The session's stored records, so its owner can continue it on another computer. `/events` is for viewers: there
a tool call is its name and target. Here it has its id and full arguments, as ingest stored them after
scrubbing. Query: `workspace` and `source` (required), `cursor`. The answer is
`{ sessionId, source, records, nextCursor }`, where a record is `machineId`, `kind`, `originId`, `recordId`,
`revision`, `operation`, `receivedAt` and `payload`.

- **Only the uploader:** a workspace member who can watch the session gets 403 `not_session_owner`. So does
  everyone when another user uploaded one of its copies.
- **Kinds:** `session`, `session_event` and `tool_call`.
- **The client folds:** records come in upload order with every revision and delete. Keep the newest revision
  of each (`originId`, `recordId`), and drop it when that one is a delete.
- **Pages:** up to 4 MiB or 256 uploads each. The first page fixes what is read, so uploads made during the
  download are not in it. 409 `records_changed` means start again without the cursor.
- **Availability:** wherever the live stream is served (501 elsewhere). A session with migrated legacy
  records answers 501 `records_legacy_evidence`.

## When access ends

A stream lasts at most 30 seconds, and a reconnect runs every check again. While it is open, the live
pointer of every machine the content came from, the erasure fences and the operator fence are read again
right before each frame with content, and every 5 seconds in between. If any of them changed, the frame
is not sent and the stream ends with a `resync`. A revoked token can stay accepted for as long as its
introspection is cached (up to 60 seconds) plus one stream, so about 90 seconds at worst.

## Long sessions

Every upload adds one chunk, and about 400 bytes to the manifest, which is written whole each time.
Session reads accept a manifest of up to 4 MiB, about 10,000 uploads to one session from one machine;
past that the session's canonical reads, this stream included, are refused. Nothing merges old chunks
yet. A resume that is more than 512 uploads behind is a `resync`.

## New sessions

The stream needs the session's row in `sessions.session_index`, and the self-host indexer's scan runs
once a minute. So after each commit ingest sends the advanced manifest keys on the Postgres channel
`sessions_manifest_advanced`, and the indexer handles them at once:

- **pointer lane:** writes the pointer, which makes the session readable and live;
- **search lane:** indexes the content for search. It reads the session again, so each session rests
  for ten times as long as its last pass took (1 to 60 seconds).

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
sessions appear at the next scan.

## Measuring

Each closed stream logs one line with `frames`, `events`, `live_lag_p50_ms` and `live_lag_max_ms`:
the time from the manifest being stored to its events being sent. That leaves out the client's own
capture and upload, which must be measured from the writing machine.
