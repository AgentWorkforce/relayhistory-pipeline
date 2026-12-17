/**
 * The session-brief worker's side of the operator session erase (docs/operator-session-erase-sql.md).
 * Opt-in with SESSION_ERASE_FENCE_ENFORCED=1 (config.ts eraseFenceEnforced); off, nothing here runs.
 *
 * Every brief write runs in one short READ COMMITTED transaction that takes the eraser's own locks, in
 * the eraser's order (sessions.ingest_operator_runtime_begin, 20261105050020):
 *   1. the global erase gate (961996, 50000), SHARED here, EXCLUSIVE in the eraser;
 *   2. the per-session `96bulls:operator-write` key of the physical and canonical ids, in COLLATE "C" order;
 *   3. only then the brief's own advisory lock and any row lock.
 * The permanent fences are read in a fresh statement after those locks. So either the brief commits first
 * and the erase (which waits) removes it, or the erase commits first and the brief sees the fence and
 * writes nothing. No lock is held across object or model I/O: a result computed meanwhile is checked again
 * when it is published.
 *
 * Fail closed: a missing fence table, reader or metadata guard, an unreadable fence, a snapshot isolation
 * level or an ambiguous identity is BriefFenceUnavailable, and nothing is written.
 *
 * A second, separate rule: only the current claim may write. Admission and publication lock the claimed wakeup
 * row (lockBriefClaim) to their commit; finish, reschedule and drop name the lease id in the write itself.
 *
 * The claim's lease id is the durable generation of the work. It is a random UUID stored on the wakeup row,
 * and every erase path deletes that row (sessions.session_briefs_forget, the operator purge), so work claimed
 * before a deletion never matches the wakeup of a session recreated at the same revision. The wakeup's
 * `generation` counter cannot serve: it restarts at 1 with a new row.
 *
 * Errors and logs carry codes only, never ids or text.
 */
import type pg from "pg";
import type { SqlExecutor } from "@rhc/lib/pipeline/queue.ts";
import type { SessionDirectoryKey } from "../hoopdb/session-directory-summary.ts";

/** Anything that runs one statement: a pooled client or a SqlExecutor. */
type Query = Pick<SqlExecutor, "query">;

export const BRIEF_FENCED_BEGIN = "BEGIN ISOLATION LEVEL READ COMMITTED";
/** The tables whose operator_erase_metadata_guard (20261105050020) must be live. */
const GUARDED = ["sessions.session_briefs", "sessions.session_brief_wakeups", "sessions.session_brief_attempts"];
/** sessions.session_brief_write_fenced_v1 takes at most four ids. */
const MAX_IDS = 4;

/** The session was permanently erased: the work is dropped. */
export class BriefSessionErased extends Error {
  readonly code = "operator_session_erased";
  readonly retryable = false;
  constructor() {
    super("session brief: operator_session_erased");
    this.name = "BriefSessionErased";
  }
}

export type BriefFenceFault =
  | "isolation"
  | "fences_missing"
  | "fences_unreadable"
  | "guard_missing"
  | "identity_ambiguous"
  | "identity_changed"
  | "answer_unknown";

/** The fence cannot be decided: nothing may be written. */
export class BriefFenceUnavailable extends Error {
  readonly code: `brief_erase_fence_${BriefFenceFault}`;
  readonly retryable = true;
  constructor(fault: BriefFenceFault) {
    super(`session brief: erase fence unavailable (${fault})`);
    this.name = "BriefFenceUnavailable";
    this.code = `brief_erase_fence_${fault}`;
  }
}

type FenceReader = "definer" | "direct";

/**
 * Proof that the fence can be decided in this transaction, and how.
 *
 * The fences are owner-only. A runtime role reads them through sessions.session_brief_write_fenced_v1, a boolean
 * answer it may only EXECUTE (20261217010000; the migrator grants it). The release line's reader, part of the
 * summary erase cutover (hoopdb 0007), has another name and is not looked for. Without this function, a role that
 * can already SELECT the table with no row policy hiding rows (its owner, a superuser: the local stack) reads it
 * directly. So a missing function stops the dedicated runtime role, which has neither; it does not stop an owner.
 * Do not grant a runtime role SELECT to get past this.
 */
async function fenceReader(tx: Query): Promise<FenceReader> {
  const { rows } = await tx.query<{ rc: boolean; fences: boolean; definer: boolean; direct: boolean; guards: number }>(
    `SELECT current_setting('transaction_isolation') = 'read committed' AS rc,
            f.oid IS NOT NULL AS fences,
            coalesce(has_function_privilege(
              to_regprocedure('sessions.session_brief_write_fenced_v1(text,text,text,text[])'), 'EXECUTE'), false) AS definer,
            coalesce(has_table_privilege(f.oid, 'SELECT') AND NOT row_security_active(f.oid), false) AS direct,
            (SELECT count(*)::int FROM pg_catalog.pg_trigger AS t
              WHERE t.tgname = 'operator_erase_metadata_guard' AND t.tgenabled IN ('O', 'A')
                AND t.tgrelid IN (SELECT to_regclass(g) FROM unnest($1::text[]) AS g)) AS guards
       FROM (SELECT to_regclass('sessions.session_erasure_fences')::oid AS oid) AS f`,
    [GUARDED],
  );
  const s = rows[0];
  if (s?.rc !== true) throw new BriefFenceUnavailable("isolation");
  if (s.fences !== true) throw new BriefFenceUnavailable("fences_missing");
  if (Number(s.guards) !== GUARDED.length) throw new BriefFenceUnavailable("guard_missing");
  if (s.definer === true) return "definer";
  if (s.direct === true) return "direct";
  throw new BriefFenceUnavailable("fences_unreadable");
}

/**
 * Step 1: the global gate, then the proof. First statement of the transaction, so no row lock is ever held
 * while waiting for an eraser.
 */
export async function takeBriefEraseGate(tx: Query): Promise<FenceReader> {
  await tx.query("SELECT pg_advisory_xact_lock_shared(961996, 50000)");
  return fenceReader(tx);
}

/**
 * The same proof for startup, /readyz and the claim gate (main.ts): throws BriefFenceUnavailable when a brief
 * write could not be fenced now. It also reads a fence once, so a reader that exists and fails is found. No
 * lock: a probe never waits for an eraser. Every write still proves it again in its own transaction.
 */
export async function verifyBriefFence(pool: pg.Pool): Promise<void> {
  await briefFencedTransaction(pool, async (tx) => {
    const probe = "fence-readiness-probe";
    await anyFenced(tx, await fenceReader(tx), { orgId: probe, workspaceId: probe, harness: probe }, [probe]);
  });
}

/** A fresh statement: is any of `ids` fenced? Only a definite false is "no". */
async function anyFenced(tx: Query, reader: FenceReader, key: Omit<SessionDirectoryKey, "sessionId">, ids: string[]): Promise<boolean> {
  const { rows } = await tx.query<{ fenced: boolean | null }>(
    reader === "definer"
      ? "SELECT sessions.session_brief_write_fenced_v1($1, $2, $3, $4::text[]) AS fenced"
      : `SELECT EXISTS (SELECT 1 FROM sessions.session_erasure_fences
                         WHERE org_id = $1 AND workspace_id = $2 AND source = $3 AND session_id = ANY($4::text[])) AS fenced`,
    [key.orgId, key.workspaceId, key.harness, ids],
  );
  const fenced = rows[0]?.fenced;
  if (typeof fenced !== "boolean") throw new BriefFenceUnavailable("answer_unknown");
  return fenced;
}

/**
 * The physical id, the caller's canonical id and every canonical id its pointers name, in "C" (byte) order.
 * Reads one row past the cap and refuses before merging: the physical id may itself be one of the canonical
 * ids, and a set cut at the cap would then look complete with an id left unchecked.
 */
async function identities(tx: Query, key: SessionDirectoryKey, canonicalSessionId: string | undefined): Promise<string[]> {
  const { rows } = await tx.query<{ id: string }>(
    `SELECT DISTINCT canonical_session_id AS id FROM sessions.session_index
      WHERE org_id = $1 AND workspace_id = $2 AND harness = $3 AND session_id = $4
        AND canonical_session_id IS NOT NULL LIMIT ${MAX_IDS + 1}`,
    [key.orgId, key.workspaceId, key.harness, key.sessionId],
  );
  if (rows.length > MAX_IDS) throw new BriefFenceUnavailable("identity_ambiguous");
  const ids = new Set([key.sessionId, ...(canonicalSessionId === undefined ? [] : [canonicalSessionId]), ...rows.map((r) => r.id)]);
  if (ids.size > MAX_IDS) throw new BriefFenceUnavailable("identity_ambiguous");
  return [...ids].sort((a, b) => Buffer.compare(Buffer.from(a), Buffer.from(b)));
}

/**
 * Steps 1 and 2 for one session, then the check. Call it first in a READ COMMITTED transaction and do the
 * write in the same transaction: the locks last until it ends. Throws BriefSessionErased when fenced.
 */
export async function assertBriefNotErased(tx: Query, key: SessionDirectoryKey, canonicalSessionId?: string): Promise<void> {
  const reader = await takeBriefEraseGate(tx);
  const ids = await identities(tx, key, canonicalSessionId);
  for (const id of ids)
    await tx.query(
      `SELECT pg_advisory_xact_lock(hashtextextended(
         concat_ws(chr(31), '96bulls:operator-write', $1::text, $2::text, $3::text, $4::text), 0))`,
      [key.orgId, key.workspaceId, key.harness, id],
    );
  // As the eraser does: an identity installed while this waited must not go unchecked.
  if ((await identities(tx, key, canonicalSessionId)).join("\0") !== ids.join("\0")) throw new BriefFenceUnavailable("identity_changed");
  if (await anyFenced(tx, reader, key, ids)) throw new BriefSessionErased();
}

/**
 * Lock this claim's wakeup to the end of the transaction; false when the claim is gone (the session was
 * deleted) or another worker took it over (the lease expired). While it is held, a claim skips the row (SKIP
 * LOCKED) and an arm or a deletion waits, so ownership cannot change between this answer and the commit.
 *
 * In a publication this is the LAST lock: the indexer and every deletion lock pointer, directory and brief rows
 * before the wakeup, and no transaction that locks an existing wakeup then waits for one of those. A deletion that won the
 * pointer rows removed the wakeup in the same transaction, so asking last misses nothing.
 */
export async function lockBriefClaim(tx: Query, key: SessionDirectoryKey, leaseId: string): Promise<boolean> {
  const { rows } = await tx.query(
    `SELECT 1 FROM sessions.session_brief_wakeups
      WHERE org_id = $1 AND workspace_id = $2 AND harness = $3 AND session_id = $4 AND lease_id = $5::uuid
        FOR UPDATE`,
    [key.orgId, key.workspaceId, key.harness, key.sessionId, leaseId],
  );
  return rows.length === 1;
}

/** One fenced transaction; `work` takes the gate first (takeBriefEraseGate or assertBriefNotErased). */
export async function briefFencedTransaction<T>(pool: pg.Pool, work: (tx: SqlExecutor) => Promise<T>): Promise<T> {
  const client = await pool.connect();
  try {
    await client.query(BRIEF_FENCED_BEGIN);
    const result = await work({
      async query<R = Record<string, unknown>>(text: string, params?: unknown[]) {
        return { rows: (await client.query(text, params)).rows as R[] };
      },
    });
    await client.query("COMMIT");
    return result;
  } catch (error) {
    await client.query("ROLLBACK").catch(() => undefined);
    throw error;
  } finally {
    client.release();
  }
}

/**
 * A queue write (claim, finish, reschedule, sweep, re-arm) under the gate. The metadata guard, proved live
 * by the gate, refuses every fenced row in it; the gate keeps a row from straddling the fence and the purge.
 */
export function gatedBriefQueueWrite<T>(pool: pg.Pool, work: (tx: SqlExecutor) => Promise<T>): Promise<T> {
  return briefFencedTransaction(pool, async (tx) => {
    await takeBriefEraseGate(tx);
    return work(tx);
  });
}

/** Remove an erased session's claimed wakeup (a delete is never refused by the guard). */
export async function dropErasedWakeup(pool: pg.Pool, key: SessionDirectoryKey, leaseId: string): Promise<void> {
  await gatedBriefQueueWrite(pool, (tx) =>
    tx.query(
      `DELETE FROM sessions.session_brief_wakeups
        WHERE org_id = $1 AND workspace_id = $2 AND harness = $3 AND session_id = $4 AND lease_id = $5::uuid`,
      [key.orgId, key.workspaceId, key.harness, key.sessionId, leaseId],
    ),
  );
}

/**
 * Remove due, unleased wakeups of fenced sessions. An erase that fenced but failed (the owner cap) leaves
 * its wakeup; the guard then refuses its claim every time, and enough of them would fill each batch. Run in
 * the claim's transaction, after it, when the claim came back short.
 */
export async function dropFencedDueWakeups(tx: SqlExecutor, limit: number, workspaceIds?: readonly string[]): Promise<number> {
  const { rows } = await tx.query<{ org_id: string; workspace_id: string; harness: string; session_id: string }>(
    `SELECT org_id, workspace_id, harness, session_id FROM sessions.session_brief_wakeups
      WHERE due_at <= now() AND (lease_expires_at IS NULL OR lease_expires_at < now())
        AND ($2::text[] IS NULL OR workspace_id = ANY($2::text[]))
      ORDER BY due_at, org_id, workspace_id, harness, session_id
      LIMIT $1 FOR UPDATE SKIP LOCKED`,
    [limit, workspaceIds ?? null],
  );
  if (!rows.length) return 0;
  const reader = await takeBriefEraseGate(tx);
  let dropped = 0;
  for (const r of rows) {
    if (!(await anyFenced(tx, reader, { orgId: r.org_id, workspaceId: r.workspace_id, harness: r.harness }, [r.session_id]))) continue;
    await tx.query(
      "DELETE FROM sessions.session_brief_wakeups WHERE org_id = $1 AND workspace_id = $2 AND harness = $3 AND session_id = $4",
      [r.org_id, r.workspace_id, r.harness, r.session_id],
    );
    dropped += 1;
  }
  return dropped;
}
