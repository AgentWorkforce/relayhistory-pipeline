/**
 * The freshness check over a large index: thousands of live sessions, deleted machines and stale sessions, in every
 * combination of the two forms an id can have (stored `s_1`, original `s/1`). Synthetic rows only.
 */
import { expect } from "bun:test";
import type { SqlExecutor } from "@rhc/lib/pipeline/queue.ts";
import type { TenantRunner } from "../../session-read-api/liveness.ts";
import { collectFreshnessSend } from "../consumer-service.ts";

const LIVE = 20_000;
const DELETED = 6_000;
/** Deleted machines of another stored session with a live one's original id, and of a session with no live machine. */
const OTHERS = 30;
/** Every query is linear in the rows; one that compares deletions with live rows pairwise takes minutes. */
const LIMIT_MS = 30_000;

/** `owner` may write every table with triggers off. Rows are under `prefix`, for the org `org` alone. */
export async function manyDeletions(owner: { exec(sql: string): Promise<unknown> }, db: SqlExecutor, runner: TenantRunner, backendId: string, prefix: string, org: string): Promise<void> {
  const key = (i: number, machine: string, stored = "s") => `${prefix}/${org}/v1/ws=w/m=${machine}/h=h/d=2026/06/01/s=${stored}_${i}/manifest.json`;
  // By i % 3: both the stored form; the live one the original; the deleted one the original.
  const original = (machine: string) => `CASE WHEN i%3=${machine === "m1" ? 1 : 2} AND i<${DELETED + OTHERS} THEN 's/'||i END`;
  const rows = (machine: string, count: number, deleted: string, stored = "s", id = original(machine), from = 0) => `INSERT INTO sessions.session_index(org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,storage_provider,bucket,manifest_key,trace_id,canonical_session_id,deleted_at)
    SELECT '${org}','w','h','${stored}_'||i,'${machine}','u',now(),now(),'s3','b','${prefix}/${org}/v1/ws=w/m=${machine}/h=h/d=2026/06/01/s=${stored}_'||i||'/manifest.json','00000000-0000-0000-0000-000000000000',${id},${deleted}
      FROM generate_series(${from},${from + count - 1}) i;`;
  const tenant = `SELECT set_config('bulls96_read.org_id','${org}',true),set_config('bulls96_read.workspace_id','w',true);`;
  const clean = `BEGIN; SET LOCAL session_replication_role=replica; ${tenant}
    DELETE FROM sessions.session_index WHERE org_id='${org}'; DELETE FROM search_index.projection_state WHERE org_id='${org}'; COMMIT;`;
  await owner.exec(clean);
  try {
    // Every deleted machine's session still counts rows, so all of them are listed.
    await owner.exec(`BEGIN; SET LOCAL session_replication_role=replica; ${tenant} ${rows("m1", LIVE, "NULL")} ${rows("m2", DELETED, "now()")}
      ${rows("m3", OTHERS, "now()", "alias", "'s/'||i", DELETED)} ${rows("m3", OTHERS, "now()", "solo", "NULL")}
      INSERT INTO search_index.projection_state(backend_id,org_id,workspace_id,source,session_id,canonical_session_id,source_epoch,coverage_from_ms,revision,row_count,complete,updated_at)
        SELECT '${backendId}',org_id,workspace_id,harness,coalesce(canonical_session_id,session_id),coalesce(canonical_session_id,session_id),1,0,1,4,true,now()
          FROM sessions.session_index WHERE org_id='${org}' AND deleted_at IS NOT NULL ON CONFLICT DO NOTHING; COMMIT;`);
    const liveId = (i: number) => (i % 3 === 1 && i < DELETED + OTHERS ? `s/${i}` : `s_${i}`);
    const staleIds = Array.from({ length: LIVE }, (_, i) => i).filter((i) => i % 4 === 0);
    const pages = Array.from({ length: Math.ceil(staleIds.length / 1_000) }, (_, p) => staleIds.slice(p * 1_000, (p + 1) * 1_000).map(liveId));
    const removed = new Set(Array.from({ length: DELETED }, (_, i) => i).filter((i) => i % 5 === 0).map((i) => key(i, "m2")));
    for (let i = 0; i < OTHERS; i++) removed.add(key(i, "m3", "solo"));
    // First as the tables are right after a load or a restore, then with statistics.
    for (const statistics of [false, true]) {
      if (statistics) await owner.exec("ANALYZE sessions.session_index; ANALYZE search_index.projection_state;");
      const sent: string[] = [], queued: string[] = [];
      const check = (on: SqlExecutor) => {
        let page = 0;
        sent.length = queued.length = 0;
        return collectFreshnessSend(
          on, backendId, prefix, async () => ({ sessions: pages[page++] ?? [], overflow: page < pages.length }), runner, 1_000, new Set(),
          async (body) => { sent.push(body); }, true, new Set(), { queue: async (scopes) => { queued.push(...scopes.flat().map((s) => s.key)); }, removed },
        );
      };
      const began = performance.now();
      const out = await check(db);
      expect(performance.now() - began).toBeLessThan(LIMIT_MS);
      expect(queued.sort()).toEqual(staleIds.map((i) => key(i, "m1")).sort());
      const want = new Map<string, boolean>();
      let settled = 0;
      for (let i = 0; i < DELETED; i++) {
        const stale = i % 4 === 0, done = i % 5 === 0;
        // Its own live session: owed while that one is stale and no pass has removed it. The stored form beside a live
        // original: the same once removed, else owed. The original beside a live stored form: always owed.
        if (i % 3 === 0 ? !stale : i % 3 === 1 && done && !stale) settled++;
        want.set(key(i, "m2"), i % 3 === 0 ? stale && !done : i % 3 === 1 ? !done : true);
      }
      // With the original id of a session that has no deletion of its own: like a machine of that session.
      for (let i = DELETED; i < DELETED + OTHERS; i++) {
        const live = i % 3 === 1, stale = i % 4 === 0;
        if (live && !stale) settled++;
        want.set(key(i, "m3", "alias"), live ? stale : true);
      }
      // No live machine: owed whatever a pass did before, or it would not be listed.
      for (let i = 0; i < OTHERS; i++) want.set(key(i, "m3", "solo"), true);
      expect(out.tombstones.size).toBe(want.size);
      expect([...out.tombstones].filter(([k, owed]) => want.get(k) !== owed)).toEqual([]);
      expect(sent.length).toBe(want.size - settled);
      // Not known what is owed: everything is.
      const blind = await check({ query: async (text: string, params?: unknown[]) => {
        if (text.includes("IS TRUE")) throw new Error("canceling statement due to statement timeout");
        return db.query(text, params as never);
      } } as SqlExecutor);
      expect([...blind.tombstones.values()].filter((owed) => owed).length).toBe(want.size);
      expect(sent.length).toBe(want.size);
    }
  } finally {
    await owner.exec(clean);
  }
}
