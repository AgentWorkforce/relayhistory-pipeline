/** Default-off repair scheduling. Candidate metadata is discoverability, never commit authority. */
import { log } from "../shared/log.ts";
import { createHash } from "node:crypto";
import { objectKey, parseSessionKey, type ObjectStore } from "../shared/vendor.ts";
import type { SqlExecutor } from "@rhc/lib/pipeline/queue.ts";
import type { HoopDb } from "../shared/db.ts";
import type { KnownPending, PendingOutcome } from "./consumer-service.ts";

export const BOUNDED_REPAIR_FLAG = "CONSUMER_BOUNDED_REPAIR_ENABLED";
const RESERVED = "__ar_bounded_";
const KEYS_PER_TURN = 16;
const KNOWN_PAGE = 32;
const MAX_OBJECT_PAGE = 1000;
type Meta = { key: string; etag: string | null; version: string | null };
interface Candidate extends Meta { updated: Date; }
interface Pending extends Meta { attempts: number; dead: boolean; next: Date; }
interface Cursor {
  v: 1; prefix: string; window: number; since: string; started: string;
  objects: string | null; objectsDone: boolean; known: string | null; knownDone: boolean;
  retryTurn: boolean;
}
const like = (prefix: string) => `${prefix.replace(/[\\%_]/g, "\\$&")}/%`;
const revision = (meta: Meta) => meta.etag !== null || meta.version !== null;
const same = (a: Meta, b: Meta) => a.etag === b.etag && a.version === b.version;
const body = (meta: Meta) => JSON.stringify({ reconcile: { key: meta.key,
  ...(meta.etag === null ? {} : { etag: meta.etag }), ...(meta.version === null ? {} : { version: meta.version }) } });

export function boundedRepairEnabled(env: NodeJS.ProcessEnv): boolean {
  const value = env[BOUNDED_REPAIR_FLAG];
  if (value === undefined || value === "" || value === "false") return false;
  if (value !== "true") throw new Error(`${BOUNDED_REPAIR_FLAG} must be true or false`);
  return true;
}

export function boundedRepairIds(backend: string, prefix: string, window: number) {
  if (!backend || backend.length > 1024 || backend.startsWith(RESERVED) || !prefix || prefix.length > 1024)
    throw new Error("bounded repair backend/prefix is invalid or reserved");
  const digest = (value: unknown) => createHash("sha256").update(JSON.stringify(value)).digest("hex");
  return { candidates: `${RESERVED}candidates_v1:${digest([backend, prefix])}`,
    progress: `${RESERVED}progress_v1:${digest([backend, prefix, window])}`,
    lock: `${RESERVED}writer_v1:${digest([backend, prefix])}` };
}

/** Real HTTP cancellation, including response-body reads; never an orphaned Promise.race. */
export function boundedRepairFetch(current: () => AbortSignal | undefined, base: typeof fetch = fetch, requestMs = 5000): typeof fetch {
  return ((input: string | URL | Request, init?: RequestInit) => {
    const turn = current();
    const signals = [AbortSignal.timeout(requestMs), ...(turn ? [turn] : []),
      ...(init?.signal ? [init.signal] : []), ...(input instanceof Request ? [input.signal] : [])];
    return base(input, { ...init, signal: AbortSignal.any(signals) });
  }) as typeof fetch;
}

/** One owner per bounded repair backend. No detached work; always release before returning. */
export async function boundedRepairLease<T>(db: HoopDb, lock: string, work: () => Promise<T>): Promise<T | null> {
  const client = await db.pool.connect();
  let held = false;
  try {
    held = (await client.query("SELECT pg_try_advisory_lock(hashtextextended($1,0)) AS held", [lock])).rows[0]?.held === true;
    if (!held) return null;
    return await work();
  } finally {
    let releaseError: Error | undefined;
    try { if (held) await client.query("SELECT pg_advisory_unlock(hashtextextended($1,0))", [lock]); }
    catch (error) { releaseError = new Error("bounded repair lease cleanup failed"); throw error; }
    finally { client.release(releaseError); }
  }
}

function scope(key: string): string {
  const loc = parseSessionKey(key);
  return loc ? JSON.stringify([loc.prefix, loc.workspaceId, loc.harness, loc.sessionId]) : key;
}

function parseCursor(raw: string | null, prefix: string, window: number, now: number, mark?: Date | null): Cursor {
  if (raw === null) return { v: 1, prefix, window,
    since: new Date(Math.min(now - window * 60_000, mark ? new Date(mark).getTime() - 5 * 60_000 : Infinity)).toISOString(),
    started: new Date(now).toISOString(), objects: null, objectsDone: false, known: null, knownDone: false, retryTurn: false };
  let c: Cursor;
  try { if (raw.length > 32_768) throw new Error(); c = JSON.parse(raw); } catch { throw new Error("bounded repair cursor invalid"); }
  if (c.v !== 1 || c.prefix !== prefix || c.window !== window || !Number.isFinite(Date.parse(c.since)) ||
      !Number.isFinite(Date.parse(c.started)) || ![c.objectsDone, c.knownDone, c.retryTurn].every(v => typeof v === "boolean") ||
      ![c.objects, c.known].every(v => v === null || (typeof v === "string" && v.length <= 8192)))
    throw new Error("bounded repair cursor identity invalid");
  return c;
}

/** Page writes and cursor handoff share one caller-owned transaction. Unchanged hints never reset a deferral. */
export async function persistRepairPage(tx: SqlExecutor, candidates: string, rows: readonly Meta[], at: Date): Promise<void> {
  if (!rows.length) return;
  await tx.query(`INSERT INTO sessions.search_consumer_pending AS p
    (backend_id,manifest_key,manifest_etag,manifest_version,attempts,next_at,last_error_code,dead,updated_at)
    SELECT $1,k,e,v,0,$5::timestamptz,'bounded_candidate_v1',false,$5::timestamptz
      FROM unnest($2::text[],$3::text[],$4::text[]) AS input(k,e,v)
    ON CONFLICT(backend_id,manifest_key) DO UPDATE SET
      manifest_etag=excluded.manifest_etag,manifest_version=excluded.manifest_version,
      next_at=excluded.next_at,updated_at=excluded.updated_at
    WHERE (excluded.manifest_etag IS NOT NULL OR excluded.manifest_version IS NOT NULL)
      AND (p.manifest_etag IS DISTINCT FROM excluded.manifest_etag OR p.manifest_version IS DISTINCT FROM excluded.manifest_version)`,
  [candidates, rows.map(r => r.key), rows.map(r => r.etag), rows.map(r => r.version), at.toISOString()]);
}

/** A later page/revision must survive an old in-flight completion. */
export async function acknowledgeRepairCandidate(db: SqlExecutor, candidates: string, row: Candidate): Promise<void> {
  await db.query(`DELETE FROM sessions.search_consumer_pending WHERE backend_id=$1 AND manifest_key=$2
    AND manifest_etag IS NOT DISTINCT FROM $3::text AND manifest_version IS NOT DISTINCT FROM $4::text
    AND updated_at=$5::timestamptz AND last_error_code='bounded_candidate_v1'`,
  [candidates, row.key, row.etag, row.version, new Date(row.updated).toISOString()]);
}

export interface BoundedRepairIo {
  db: SqlExecutor;
  transact<T>(work: (tx: SqlExecutor) => Promise<T>): Promise<T>;
  store: Pick<ObjectStore, "list" | "head">;
  backend: string;
  prefix: string;
  windowMinutes: number;
  /** Persist existing retry/dead-letter outcomes before returning, even when consume throws. */
  execute(bodies: string[]): Promise<void>;
  now: number;
}

export interface RetryFence {
  known: Map<string, KnownPending>;
  remove(keys: string[]): Promise<void>;
  store(rows: PendingOutcome[], at: Date): Promise<void>;
}

/** An old completion must not overwrite/delete a concurrently changed real retry. */
export async function captureRetryFence(db: SqlExecutor, backend: string, keys: string[]): Promise<RetryFence> {
  const snapshots = new Map((await db.query<{ snapshot: Record<string, unknown> }>(
    "SELECT to_jsonb(p) AS snapshot FROM sessions.search_consumer_pending p WHERE backend_id=$1 AND manifest_key=ANY($2::text[])",
    [backend, keys])).rows.map(({ snapshot }) => [String(snapshot.manifest_key), snapshot]));
  return {
    known: new Map([...snapshots].map(([key, p]) => [key, { attempts: Number(p.attempts), dead: p.dead === true,
      etag: p.manifest_etag as string | null, version: p.manifest_version as string | null }])),
    async remove(succeeded) {
      for (const key of succeeded) if (snapshots.has(key)) await db.query(
        "DELETE FROM sessions.search_consumer_pending p WHERE backend_id=$1 AND manifest_key=$2 AND to_jsonb(p)=$3::jsonb",
        [backend, key, JSON.stringify(snapshots.get(key))]);
    },
    async store(rows, at) {
      for (const row of rows) {
        const values = [backend, row.manifestKey, row.manifestEtag ?? null, row.manifestVersion ?? null, row.attempts,
          row.nextAt.toISOString(), row.lastErrorCode, row.dead, at.toISOString()];
        // An observed row may be updated only while that snapshot still exists.
        // An upsert here would recreate it after a concurrent successful deletion.
        const applied = snapshots.has(row.manifestKey)
          ? await db.query(`UPDATE sessions.search_consumer_pending AS p SET
              manifest_etag=COALESCE($3::text,p.manifest_etag),
              manifest_version=COALESCE($4::text,p.manifest_version),
              attempts=$5,next_at=$6,last_error_code=$7,dead=$8,updated_at=$9
            WHERE backend_id=$1 AND manifest_key=$2 AND to_jsonb(p)=$10::jsonb RETURNING 1`,
            [...values, JSON.stringify(snapshots.get(row.manifestKey))])
          : await db.query(`INSERT INTO sessions.search_consumer_pending
              (backend_id,manifest_key,manifest_etag,manifest_version,attempts,next_at,last_error_code,dead,updated_at)
            VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)
            ON CONFLICT(backend_id,manifest_key) DO NOTHING RETURNING 1`, values);
        if (row.dead && applied.rows.length) log.error("pipeline consumer pending dead-lettered", {
          manifest: row.manifestKey, attempts: row.attempts, error_code: row.lastErrorCode,
        });
      }
    },
  };
}

/** One object page + one known-pointer page + at most one scope (16 keys) per turn. */
export async function runBoundedRepair(io: BoundedRepairIo): Promise<{ discovered: number; executed: number; traversalComplete: boolean }> {
  const ids = boundedRepairIds(io.backend, io.prefix, io.windowMinutes), at = new Date(io.now);
  const progress = await io.db.query<{ reconcile_cursor: string | null; last_complete_at: Date | null }>(
    "SELECT reconcile_cursor,last_complete_at FROM sessions.search_consumer_progress WHERE backend_id=$1", [ids.progress]);
  let c = parseCursor(progress.rows[0]?.reconcile_cursor ?? null, io.prefix, io.windowMinutes, io.now, progress.rows[0]?.last_complete_at);
  if (c.objectsDone && c.knownDone) {
    const retryTurn = c.retryTurn;
    c = { ...parseCursor(null, io.prefix, io.windowMinutes, io.now, progress.rows[0]?.last_complete_at), retryTurn };
  }
  const found = new Map<string, Meta>();
  {
    // Object discovery also cycles independently of a large known-pointer walk.
    const page = await io.store.list(objectKey(io.prefix), c.objects ?? undefined);
    if (page.items.length > MAX_OBJECT_PAGE) throw new Error("bounded repair object page exceeds supported bound");
    for (const item of page.items) {
      const key = String(item.key), loc = parseSessionKey(key);
      if (!key.startsWith(`${io.prefix}/`) || !loc || loc.rest !== "manifest.json" || item.lastModified.getTime() < Date.parse(c.since)) continue;
      found.set(key, { key, etag: item.version.eTag?.replace(/^"|"$/g, "") ?? null, version: item.version.version ?? null });
    }
    if (page.nextCursor !== undefined && (!page.nextCursor || page.nextCursor.length > 8192 || page.nextCursor === c.objects))
      throw new Error("bounded repair object cursor did not advance");
    c.objects = page.nextCursor ?? null;
    c.objectsDone = c.objectsDone || page.nextCursor === undefined;
  }
  {
    // Keep cycling known repair independently of a long object traversal.
    // Live and tombstoned pointers are visited even when object LastModified is old.
    // Re-running the real guarded scope repairs stale projections and applies erasure.
    const { rows } = await io.db.query<{ key: string }>(`SELECT DISTINCT manifest_key AS key FROM sessions.session_index
      WHERE manifest_key LIKE $1 ESCAPE '\\' AND ($2::text IS NULL OR manifest_key>$2)
      ORDER BY manifest_key LIMIT $3`, [like(io.prefix), c.known, KNOWN_PAGE]);
    for (const row of rows) if (!found.has(row.key)) found.set(row.key, { key: row.key, etag: null, version: null });
    const end = rows.length < KNOWN_PAGE;
    c.known = end ? null : rows.at(-1)!.key;
    c.knownDone = c.knownDone || end;
  }
  const complete = c.objectsDone && c.knownDone;
  const retryTurn = c.retryTurn;
  c.retryTurn = !c.retryTurn;
  await io.transact(async tx => {
    await persistRepairPage(tx, ids.candidates, [...found.values()], at);
    await tx.query(`INSERT INTO sessions.search_consumer_progress
      (backend_id,last_complete_at,updated_at,reconcile_cursor,reconcile_since,reconcile_window_minutes,reconcile_key_prefix)
      VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT(backend_id) DO UPDATE SET
      last_complete_at=COALESCE(excluded.last_complete_at,sessions.search_consumer_progress.last_complete_at),
      updated_at=excluded.updated_at,reconcile_cursor=excluded.reconcile_cursor,
      reconcile_since=excluded.reconcile_since,reconcile_window_minutes=excluded.reconcile_window_minutes,reconcile_key_prefix=excluded.reconcile_key_prefix`,
    [ids.progress, complete ? c.started : null, at.toISOString(), JSON.stringify(c), c.since, io.windowMinutes, io.prefix]);
  });
  const select = `SELECT manifest_key AS key,manifest_etag AS etag,manifest_version AS version,updated_at AS updated,
    next_at AS next,attempts,dead FROM sessions.search_consumer_pending WHERE backend_id=$1 AND dead IS NOT TRUE
      AND next_at<=$2::timestamptz AND manifest_key LIKE $3 ESCAPE '\\'`;
  const candidateRows = (await io.db.query<Candidate>(`${select} AND last_error_code='bounded_candidate_v1' ORDER BY next_at,manifest_key LIMIT $4`,
    [ids.candidates, at.toISOString(), like(io.prefix), KEYS_PER_TURN])).rows;
  const retryRows = (await io.db.query<Pending>(`${select} ORDER BY next_at,manifest_key LIMIT $4`,
    [io.backend, at.toISOString(), like(io.prefix), KEYS_PER_TURN])).rows;
  const ordered = retryTurn ? [...retryRows, ...candidateRows] : [...candidateRows, ...retryRows];
  if (!ordered.length) return { discovered: found.size, executed: 0, traversalComplete: complete };
  const selectedScope = scope(ordered[0]!.key);
  const keys = [...new Set(ordered.filter(row => scope(row.key) === selectedScope).map(row => row.key))].slice(0, KEYS_PER_TURN);
  const known = new Map((await io.db.query<Pending>(`SELECT manifest_key AS key,manifest_etag AS etag,manifest_version AS version,
    attempts,dead,next_at AS next FROM sessions.search_consumer_pending WHERE backend_id=$1 AND manifest_key=ANY($2::text[])`, [io.backend, keys])).rows.map(r => [r.key, r]));
  const bodies: string[] = [], acknowledged = new Set<string>();
  for (const key of keys) {
    const pending = known.get(key), candidate = candidateRows.find(row => row.key === key);
    let current: Meta;
    try {
      const meta = await io.store.head(objectKey(key));
      current = { key, etag: meta?.version.eTag?.replace(/^"|"$/g, "") ?? null, version: meta?.version.version ?? null };
    } catch {
      // Never revive a dead letter from an unverified listing hint. An alive key
      // still goes through the real consumer, whose failure receives normal scoring.
      if (pending?.dead) {
        if (candidate) await defer(io.db, ids.candidates, candidate, new Date(io.now + 60_000));
        continue;
      }
      current = pending ?? candidate ?? { key, etag: null, version: null };
    }
    if (pending?.dead && (!revision(current) || same(pending, current))) { acknowledged.add(key); continue; }
    if (pending && !pending.dead && new Date(pending.next).getTime() > io.now && (!revision(current) || same(pending, current))) {
      if (candidate) await defer(io.db, ids.candidates, candidate, new Date(pending.next));
      continue;
    }
    bodies.push(body(current));
    acknowledged.add(key);
  }
  // execute persists every failed/busy/partial result in the REAL backend before
  // candidates are acknowledged. A crash on either side only repeats guarded work.
  if (bodies.length) await io.execute(bodies);
  for (const row of candidateRows) if (acknowledged.has(row.key)) await acknowledgeRepairCandidate(io.db, ids.candidates, row);
  return { discovered: found.size, executed: bodies.length, traversalComplete: complete };
}

async function defer(db: SqlExecutor, backend: string, row: Candidate, until: Date) {
  await db.query(`UPDATE sessions.search_consumer_pending SET next_at=$6::timestamptz
    WHERE backend_id=$1 AND manifest_key=$2 AND manifest_etag IS NOT DISTINCT FROM $3::text
      AND manifest_version IS NOT DISTINCT FROM $4::text AND updated_at=$5::timestamptz`,
  [backend, row.key, row.etag, row.version, new Date(row.updated).toISOString(), until.toISOString()]);
}
