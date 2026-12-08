// Diagnosis regression (T1120): expired-lease reacquisition and stale-token settlement on the real stage consumer. Synthetic ids only.
import { PGlite } from "@electric-sql/pglite";
import { btree_gin } from "@electric-sql/pglite/contrib/btree_gin";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import { readdirSync, readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import {
  postgresDeadLetterStore, postgresPipelineQueue, postgresStageConsumer, uuidv7,
  InMemoryPipelineEventSink, type QueuedStage, type StageMessage, type StageQueueDeps,
} from "../src/lib/pipeline/index.js";
import { createWorkerRuntime } from "../src/runtime/workers.js";
import { SESSION_BOOTSTRAP_FILES } from "../../../src/hoopdb/session-bootstrap-chain.js";

const SUPABASE = new URL("../../../supabase/", import.meta.url).href;
const sf = (p: string) => fileURLToPath(new URL(p, SUPABASE).href);
const HOOP = fileURLToPath(new URL("../../../src/hoopdb/migrations/", import.meta.url).href);
let db: PGlite;
beforeAll(async () => {
  db = new PGlite({ extensions: { btree_gin, pg_trgm } });
  await db.exec(readFileSync(sf("tests/supabase_shim.sql"), "utf8"));
  for (const f of SESSION_BOOTSTRAP_FILES) await db.exec(readFileSync(sf(f.replace(/^supabase\//, "")), "utf8"));
  for (const file of readdirSync(sf("migrations/")).sort()) await db.exec(readFileSync(sf(`migrations/${file}`), "utf8"));
  await db.exec(readFileSync(HOOP + "0001_96bulls_observability.sql", "utf8"));
  await db.exec("SET ROLE service_role");
});
afterAll(async () => db?.close());
beforeEach(async () => {
  vi.spyOn(console, "info").mockImplementation(() => {});
  vi.spyOn(console, "warn").mockImplementation(() => {});
  await db.exec("DELETE FROM sessions.pipeline_jobs");
});
const msg = (stage: QueuedStage, workKey: string): StageMessage =>
  ({ v: 1, stage, ctx: { traceId: uuidv7(), orgId: "org_syn", workspaceId: "ws_syn" }, workKey, payload: {} });
const deps = (stage: QueuedStage, seen: string[], during?: (k: string) => Promise<void>): StageQueueDeps =>
  ({ sink: new InMemoryPipelineEventSink(), deadLetters: postgresDeadLetterStore(db),
     handlers: { [stage]: async (b: StageMessage) => { seen.push(b.workKey); await during?.(b.workKey); } } } as StageQueueDeps);
const runtime = (stage: QueuedStage, d: StageQueueDeps, batchSize = 10) => {
  const consumer = postgresStageConsumer({ sql: db, stage, deps: d, batchSize, leaseSeconds: 300 });
  return { consumer, binding: createWorkerRuntime({ source: consumer.source, batchSize }).bind(consumer.work) };
};
const rows = async () => (await db.query<{ work_key: string; leased: boolean; past: boolean; attempts: number }>(
  "SELECT work_key, lease_id IS NOT NULL AS leased, visible_at <= now() AS past, attempts FROM sessions.pipeline_jobs ORDER BY id")).rows;

describe.each(["summary-short", "summary-long"] as const)("production claim path, %s", (stage) => {
  it("(a) expired lease reacquired, (b) unleased claimed, (c) live lease skipped; stale token refused", async () => {
    await postgresPipelineQueue(db).sendBatch([msg(stage, "a-expired"), msg(stage, "b-unleased"), msg(stage, "c-live")]);
    const oldLease = crypto.randomUUID();
    await db.query(`UPDATE sessions.pipeline_jobs SET lease_id=$1::uuid, attempts=1, visible_at=now()-interval '10 days' WHERE work_key='a-expired'`, [oldLease]);
    await db.query(`UPDATE sessions.pipeline_jobs SET lease_id=gen_random_uuid(), visible_at=now()+interval '1 hour' WHERE work_key='c-live'`);
    const seen: string[] = [];
    let staleDelete = -1, staleRetry = -1;
    const r = runtime(stage, deps(stage, seen, async (k) => {
      if (k !== "a-expired") return;
      // Old owner settles with its OLD token while the new owner holds the row.
      staleDelete = (await db.query("DELETE FROM sessions.pipeline_jobs WHERE work_key='a-expired' AND lease_id=$1::uuid RETURNING id", [oldLease])).rows.length;
      staleRetry = (await db.query("UPDATE sessions.pipeline_jobs SET lease_id=NULL, visible_at=now() WHERE work_key='a-expired' AND lease_id=$1::uuid RETURNING id", [oldLease])).rows.length;
    }));
    expect(await r.binding.tick()).toBe(2);
    expect(seen).toEqual(["a-expired", "b-unleased"]);
    expect([staleDelete, staleRetry]).toEqual([0, 0]);
    expect(r.consumer.result()).toMatchObject({ claimed: 2, acked: 2 });
    expect((await rows()).map(x => x.work_key)).toEqual(["c-live"]);
  });

  it("a real old consumer whose lease expired cannot start or settle after another consumer reacquires", async () => {
    await postgresPipelineQueue(db).send(msg(stage, "x"));
    const oldSeen: string[] = [], newSeen: string[] = [];
    const old = postgresStageConsumer({ sql: db, stage, deps: deps(stage, oldSeen), leaseSeconds: 300 });
    const claimed = await old.source.claim(1);
    await db.exec("UPDATE sessions.pipeline_jobs SET visible_at = now() - interval '1 second'");
    const fresh = runtime(stage, deps(stage, newSeen, async () => {
      // old consumer now tries to start its stale claim mid-flight of the new owner
      expect(await old.source.start!(claimed[0]!)).toBeUndefined();
    }));
    expect(await fresh.binding.tick()).toBe(1);
    expect(newSeen).toEqual(["x"]);
    expect(oldSeen).toEqual([]);
    expect(await rows()).toEqual([]);
  });

  it("old owner that started, lost the lease mid-handle, cannot ack or retry", async () => {
    await postgresPipelineQueue(db).send(msg(stage, "y"));
    const seen: string[] = [];
    let thief: ReturnType<typeof postgresStageConsumer> | undefined;
    const old = runtime(stage, deps(stage, seen, async () => {
      await db.exec("UPDATE sessions.pipeline_jobs SET visible_at = now() - interval '1 second'");
      thief = postgresStageConsumer({ sql: db, stage, deps: deps(stage, []), leaseSeconds: 300 });
      expect(await thief.source.claim(5)).toHaveLength(1);
    }));
    await old.binding.tick();
    expect(old.consumer.result()).toMatchObject({ claimed: 1, acked: 0, retried: 0 });
    expect((await rows())).toEqual([{ work_key: "y", leased: true, past: false, attempts: 1 }]);
  });

  it("ordering: an abandoned lease re-enters BEHIND older unleased backlog (LIMIT starvation)", async () => {
    const keys = Array.from({ length: 12 }, (_, i) => `old-${String(i).padStart(2, "0")}`);
    await postgresPipelineQueue(db).sendBatch([...keys.map(k => msg(stage, k)), msg(stage, "abandoned")]);
    // backlog enqueued 11 days ago; abandoned row was claimed 10 days ago and its holder died
    await db.exec("UPDATE sessions.pipeline_jobs SET visible_at = now() - interval '11 days' + (id * interval '1 second'), enqueued_at = now() - interval '11 days'");
    await db.exec("UPDATE sessions.pipeline_jobs SET lease_id = gen_random_uuid(), visible_at = now() - interval '10 days' WHERE work_key='abandoned'");
    const seen: string[] = [];
    const r = runtime(stage, deps(stage, seen), 10);
    await r.binding.tick();
    expect(seen).toEqual(keys.slice(0, 10));
    await r.binding.tick();
    expect(seen.slice(10)).toEqual(["old-10", "old-11", "abandoned"]);
  });
});
