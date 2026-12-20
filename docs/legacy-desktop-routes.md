# Old-desktop routes after the SQL ledger (phase 2)

Status: design note, nothing built. Phase 1 (the upload bridge) is done.

## Why

Desktops older than 2026.11.4 have a fixed history URL and cannot be made to update. They call six
routes on relayhistory-cloud (RHC). The owner chose one Desktop release that keeps those addresses
working through edge routing (2026-12-14), instead of two releases and a shim. The SQL-ledger
retirement gate needs code proof that nothing still reads or writes the SQL ledger, "including the
Worker's non-upload routes". The Desktop release that removes the fallback ships only after those
routes have moved.

So phase 2 keeps every address at RHC and changes what serves it, one route at a time, each behind
its own setting whose default is today's behaviour.

## The six routes today

"Prod mode" is read from the variables of the last production deploy (2026-12-15), not from a live
probe. Unset means the code default. It still needs a live readback before any route moves (see
"Runtime audit").

| Route | RHC today (prod mode) | Ingest Worker today | SQL it touches | Phase 2 target |
|---|---|---|---|---|
| `POST /v1/delivery/batches` | Forward, or the inbox bridge for selected orgs | SQL ledger admission (HTTP path, stopped per org by marker) | SQL ledger | Done in phase 1: bridge to the upload inbox, stop answers 503 + Retry-After |
| `GET /v1/delivery/limits` | Static answer, plus a Neon role diagnostic when `DELIVERY_SOURCE_ROLE_DIAGNOSTIC=1` (set in prod) | Static | Neon (diagnostic only) | Turn the diagnostic off; nothing else moves |
| `POST /v1/delivery/sessions/selection` | `DELIVERY_CUTOVER` ingest mode, custody mode `relayhistory`: writes the intent to Neon (`setSessionUploads`, `completeDeliveryControl`), checks the custody witness, then forwards the fence write | SQL decides, the S3 fence follows (`s3FenceMirror`) | Neon intent + SQL ledger decision | S3 fence decides; RHC validates, signs and forwards with no SQL row |
| `POST /v1/delivery/sessions/reset` | Same as selection | Same; a reset is begun in S3 and finished by the next S3-ledger claim | Neon intent + SQL ledger decision | Same as selection |
| `POST /v1/onboarding/heartbeat` | `ONBOARDING_BACKEND` unset: Neon `probe_connections` upsert | With `ONBOARDING_BACKEND=ingest`: HoopDb `history.probe_connections` | Neon, or HoopDb (not a ledger table) | See question 2 |
| `POST /v1/auth/token/refresh` | `AUTH_BACKEND` unset: Neon auth store | Not involved | Neon auth tables (not the ledger) | Owned by the auth migration (`docs/auth-backend.md` in RHC); only needs to stay off the ledger |

Two things sit behind all six:

- **Token checks.** Every route but refresh runs `requireScope`, which reads the auth store, so it
  moves with refresh.
- **Custody calls.** In the `frozen-supabase` and `supabase-authority` custody modes, RHC calls
  the ingest Worker's `/v1/custody/pending` and `/v1/custody/legacy-receipt` on every upload. Both
  read the SQL ledger, and the S3 ledger answers `frozen_receipt` as unsupported. They retire with
  the HTTP upload path, not before.

## Design

**One front door.** RHC stays the only public address. Each route gets a backend setting
(`<ROUTE>_BACKEND`, values `current` and `s3`, unset = `current`). Any other value refuses with 503,
never a silent fallback. That is the same rule `DELIVERY_RECORDS_BACKEND` and
`ONBOARDING_STATUS_BACKEND` follow.

**Selection and reset (the hard part).** Decision 0005 already makes the fence the authority:

- On self-host (`INGEST_LEDGER=s3`), `withSqlControlMirror` writes S3 first, then reconciles SQL to
  the fence.
- On the Worker today the order is reversed: SQL decides and S3 follows.

Phase 2 adds a Worker mode where the S3 fence decides and SQL is not written at all. It reuses the
S3 ledger's `applyOrderedControl` and keeps the privacy-journal bracket. RHC gains a matching
custody mode that skips the Neon intent row and the mirror.

It ships only once these readers have moved to the fence:

- the session-read-api deletion filters;
- the eraser;
- anything else that still reads `upload_deletions`.

Until then, an S3-only selection would not hide a session from reads. Order:

1. The readers move to the fence (0005 follow-up).
2. The Worker's S3-decides mode, tested against the existing control e2e (`controls.s3`).
3. RHC's matching custody mode.
4. Per org, after its fence-authority marker: flip the mode, compare, then widen.

**Limits.** No move. Set `DELIVERY_SOURCE_ROLE_DIAGNOSTIC` off once it is no longer needed. That is
a production setting and needs its own go.

**Heartbeat.** If the gate covers only ledger tables, setting `ONBOARDING_BACKEND=ingest` (the code
exists) takes it off Neon. If the gate means all of the Worker's SQL, heartbeat needs a non-SQL home,
for example a small per-user object beside the fence. Question 2 decides which.

**Refresh and token checks.** Tracked under the auth migration. Phase 2 only adds them to the census
so the zero-hits gate can see them.

## Counting hits

RHC #370 logs `client` (the caller's User-Agent product token) and `upload_path` on every request.
Phase 2 adds a `route_backend` field (`current` or `s3`) to the six routes. The census and the
zero-hits gate then read one field per route. `client` is caller-controlled, so the census counts it
as a hint, never as proof of a version.

## Runtime audit (before any flip)

Read-only, with no writes. Each check needs its own go, because it reads production.

1. The six routes' backend settings as deployed, from the Worker's own configuration, not the
   workflow.
2. Per org: the fence-authority marker, and whether `upload_path` hits are still non-zero.
3. Whether any reader other than the three above still touches `upload_deletions`.

## Open questions

1. **Worker controls after the marker.** Once an org has its fence-authority marker, does the
   Worker's selection or reset ever let S3 decide, or is it always SQL first? The code reads "SQL
   decides" (`app.ts` selection and reset). The ingest owner should confirm before step 2.
2. **Heartbeat and the gate.** Does gate item (1) cover HoopDb `history.probe_connections`, or only
   the ledger tables and RPCs? This is an owner call.
3. **Auth timing.** Which comes first: the auth store leaving Neon, or the SQL-ledger drop? If auth
   is later, the drop does not wait for it, because the auth tables are not the ledger.
4. **Two releases.** The one-release plan holds unless a route cannot stay at its old address. None
   has been found: all six are already served at RHC.

## What this note does not approve

Any deploy, production setting, migration or flag flip. Each step above lands as code with its own
review and CI, and each production change needs the owner's own go.
