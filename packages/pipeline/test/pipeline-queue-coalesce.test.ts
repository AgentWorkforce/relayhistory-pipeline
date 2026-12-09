/**
 * SUMMARY_ENQUEUE_COALESCE: `postgresPipelineQueue(tx, { coalesceSummaries: true })` keeps at most one
 * pending, never-delivered summary job per session, machine and stage. Runs against the real
 * `supabase/migrations` plus the HoopDb observability trigger (src/hoopdb/migrations/0001) on local
 * PGlite as `service_role`. PGlite has one connection, so concurrency is proven separately on a real
 * server (pipeline-queue-coalesce-postgres-real.test.ts). Synthetic ids only.
 */
import { PGlite } from "@electric-sql/pglite";
import { btree_gin } from "@electric-sql/pglite/contrib/btree_gin";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import { readdirSync, readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import {
  COALESCED_STAGES,
  coalesceIdentity,
  InMemoryDeadLetterStore,
  InMemoryPipelineEventSink,
  postgresPipelineQueue,
  postgresStageConsumer,
  uuidv7,
  type QueuedStage,
  type SqlExecutor,
  type StageMessage,
} from "../src/lib/pipeline/index.js";
import { SESSION_BOOTSTRAP_FILES } from "../../../src/hoopdb/session-bootstrap-chain.js";

const SUPABASE = new URL("../../../supabase/", import.meta.url).href;
const supabaseFile = (path: string) => fileURLToPath(new URL(path, SUPABASE).href);
const OBSERVABILITY = fileURLToPath(new URL("../../../src/hoopdb/migrations/0001_96bulls_observability.sql", import.meta.url).href);

const ORG = "org_synthetic";
const WS = "ws_synthetic";

let db: PGlite;
beforeAll(async () => {
  db = new PGlite({ extensions: { btree_gin, pg_trgm } });
  await db.exec(readFileSync(supabaseFile("tests/supabase_shim.sql"), "utf8"));
  for (const f of SESSION_BOOTSTRAP_FILES)
    await db.exec(readFileSync(supabaseFile(f.replace(/^supabase\//, "")), "utf8"));
  for (const file of readdirSync(supabaseFile("migrations/")).sort())
    await db.exec(readFileSync(supabaseFile(`migrations/${file}`), "utf8"));
  await db.exec(readFileSync(OBSERVABILITY, "utf8"));
  await db.exec("SET ROLE service_role");
});
afterAll(async () => {
  await db?.close();
});
beforeEach(async () => {
  await db.exec("DELETE FROM sessions.pipeline_jobs");
});

interface Ident { session?: string; machine?: string; harness?: string; key?: string }
function summary(stage: QueuedStage, revision: number | undefined, id: Ident = {}): StageMessage {
  const session = id.session ?? "sess-1";
  const machine = id.machine ?? "machine-1";
  const harness = id.harness ?? "claude";
  const traceId = uuidv7();
  return {
    v: 1,
    stage,
    ctx: {
      traceId, orgId: ORG, workspaceId: WS, sessionId: session, machineId: machine, harness,
      // The enriched context fields the observability trigger copies onto the row.
      session_uuid: "019a1f3c-8e2b-7c41-9d3a-5b6f0e2a7c19",
      traceparent: `00-${traceId.replace(/-/g, "")}-${"1".repeat(16)}-01`,
    } as StageMessage["ctx"],
    workKey: `${id.key ?? "k/manifest.json"}@etag-${revision}`,
    ...(revision === undefined ? {} : { revision }),
    payload: { traceId, workspaceId: WS, machineId: machine, harness, sessionId: session, manifestKey: id.key ?? "k/manifest.json" },
  };
}

/** One producer transaction, as the publication path runs its fan-out. */
const inTx = (work: (tx: SqlExecutor) => Promise<void>) =>
  db.transaction(async (tx) => work({ query: (text, params) => tx.query(text, params as never) as never }));
const enqueue = (...messages: StageMessage[]) =>
  inTx((tx) => postgresPipelineQueue(tx, { coalesceSummaries: true }).sendBatch(messages));

type Row = { id: string; stage: string; session_id: string; machine_id: string; revision: number; trace_id: string;
  traceparent: string; lease_id: string | null; attempts: number; work_key: string; visible_at: Date; enqueued_at: Date };
async function rows(): Promise<Row[]> {
  return (await db.query<Row>(
    `SELECT id::text, stage, session_id, machine_id, CASE WHEN message->>'revision' ~ '^-?[0-9]+$' THEN (message->>'revision')::int END AS revision, trace_id::text, traceparent,
            lease_id::text, attempts, work_key, visible_at, enqueued_at
       FROM sessions.pipeline_jobs ORDER BY pipeline_jobs.id`,
  )).rows;
}

describe("summary enqueue coalescing", () => {
  it("N revisions of one session leave one pending job carrying the latest revision and its trace", async () => {
    const sent = [3, 1, 2, 5, 4, 5].map((r) => summary("summary-short", r));
    for (const m of sent) await enqueue(m);
    const [only, ...rest] = await rows();
    expect(rest).toEqual([]);
    expect(only).toMatchObject({ stage: "summary-short", revision: 5, attempts: 0, lease_id: null });
    // The first message carrying revision 5 wins; the repeat of revision 5 changes nothing.
    const latest = sent[3]!;
    expect(only!.trace_id).toBe(latest.ctx.traceId);
    expect(only!.work_key).toBe(latest.workKey);
    // The BEFORE INSERT observability trigger ran for the replacement: its traceparent is the new trace's.
    expect(only!.traceparent.slice(3, 35)).toBe(latest.ctx.traceId.replace(/-/g, ""));
  });

  it("keeps the replaced job's queue position and stamps the enqueue time of the latest revision", async () => {
    await enqueue(summary("summary-long", 1));
    await db.exec("UPDATE sessions.pipeline_jobs SET visible_at = now() - interval '2 hours', enqueued_at = now() - interval '3 days'");
    const before = (await rows())[0]!;
    await enqueue(summary("summary-long", 2));
    const after = (await rows())[0]!;
    expect(after.revision).toBe(2);
    expect(after.visible_at.getTime()).toBe(before.visible_at.getTime());
    expect(after.enqueued_at.getTime()).toBeGreaterThan(before.enqueued_at.getTime());
  });

  it("an older or equal revision of the same manifest only refreshes the covering job; an equal revision of a moved manifest replaces", async () => {
    await enqueue(summary("summary-short", 4));
    await db.exec("UPDATE sessions.pipeline_jobs SET visible_at = now() - interval '3 days', enqueued_at = now() - interval '3 days'");
    const first = (await rows())[0]!;
    const same = ({ id, enqueued_at, ...rest }: Row) => rest;
    for (const late of [summary("summary-short", 3), summary("summary-short", 4)]) {
      await enqueue(late);
      const [only, ...rest] = await rows();
      expect(rest).toEqual([]);
      // The covering job's own message, trace and queue position, with a new enqueue time (deliverable under any
      // maximum job age): the late message itself is not written.
      expect(same(only!)).toEqual(same(first));
      expect(only!.enqueued_at.getTime()).toBeGreaterThan(first.enqueued_at.getTime());
      expect(only!.trace_id).not.toBe(late.ctx.traceId);
    }
    await enqueue(summary("summary-short", 4, { key: "moved/manifest.json" }));
    const [moved, ...rest] = await rows();
    expect(rest).toEqual([]);
    expect(moved!.work_key).toBe("moved/manifest.json@etag-4");
  });

  it("never merges different sessions, machines, harnesses or stages, and never coalesces status-classify", async () => {
    await enqueue(
      summary("summary-short", 1),
      summary("summary-short", 1, { session: "sess-2" }),
      summary("summary-short", 1, { machine: "machine-2" }),
      summary("summary-short", 1, { harness: "codex" }),
      summary("summary-long", 1),
      summary("status-classify", 1),
    );
    await enqueue(
      summary("summary-short", 2),
      summary("summary-short", 2, { session: "sess-2" }),
      summary("summary-short", 2, { machine: "machine-2" }),
      summary("summary-short", 2, { harness: "codex" }),
      summary("summary-long", 2),
      summary("status-classify", 2),
    );
    const got = await rows();
    expect(got.filter((r) => r.stage !== "status-classify").map((r) => r.revision)).toEqual([2, 2, 2, 2, 2]);
    expect(got.filter((r) => r.stage === "status-classify").map((r) => r.revision)).toEqual([1, 2]);
  });

  it("never touches a job under a live lease: a new pending job is created and later revisions coalesce into it", async () => {
    await enqueue(summary("summary-short", 1));
    const consumer = postgresStageConsumer({
      sql: db as unknown as SqlExecutor, stage: "summary-short",
      deps: { sink: new InMemoryPipelineEventSink(), deadLetters: new InMemoryDeadLetterStore(), handlers: {} },
    });
    const [claimed] = await consumer.source.claim(1);
    const leased = (await rows())[0]!;
    expect(leased.lease_id).not.toBeNull();
    await enqueue(summary("summary-short", 2));
    await enqueue(summary("summary-short", 3));
    const [stillLeased, pending, ...rest] = await rows();
    expect(rest).toEqual([]);
    expect(stillLeased).toEqual(leased);
    expect(pending).toMatchObject({ revision: 3, lease_id: null });
    // The in-flight delivery still starts and carries its own revision.
    const started = await consumer.source.start!(claimed!);
    expect((started!.message as StageMessage).revision).toBe(1);
  });

  it("replaces a claim whose lease expired before it started, and that claim can no longer start", async () => {
    await enqueue(summary("summary-short", 1));
    const consumer = postgresStageConsumer({
      sql: db as unknown as SqlExecutor, stage: "summary-short", leaseSeconds: 60,
      deps: { sink: new InMemoryPipelineEventSink(), deadLetters: new InMemoryDeadLetterStore(), handlers: {} },
    });
    const [claimed] = await consumer.source.claim(1);
    await db.exec("UPDATE sessions.pipeline_jobs SET visible_at = now() - interval '1 second'");
    await enqueue(summary("summary-short", 2));
    const [only, ...rest] = await rows();
    expect(rest).toEqual([]);
    expect(only).toMatchObject({ revision: 2, lease_id: null, attempts: 0 });
    expect(await consumer.source.start!(claimed!)).toBeUndefined();
  });

  it("never touches a job that was delivered (retrying) or dead-lettered", async () => {
    await enqueue(summary("summary-short", 1));
    await db.exec("UPDATE sessions.pipeline_jobs SET attempts = 1, visible_at = now() + interval '1 minute'");
    await enqueue(summary("summary-long", 1));
    await db.exec("UPDATE sessions.pipeline_jobs SET dlq = true WHERE stage = 'summary-long'");
    await enqueue(summary("summary-short", 2), summary("summary-long", 2));
    const got = (await rows()).map((r) => [r.stage, r.revision, r.attempts]).sort();
    expect(got).toEqual([
      ["summary-long", 1, 0], ["summary-long", 2, 0], ["summary-short", 1, 1], ["summary-short", 2, 0],
    ]);
  });

  it("inserts a message it cannot key as is: no revision, no session, a deleted pointer, a contradicting identity", async () => {
    const noRevision = summary("summary-short", undefined);
    const noSession = { ...summary("summary-short", 1), ctx: { ...summary("summary-short", 1).ctx, sessionId: undefined } };
    const deleted = { ...summary("summary-short", 1), payload: { ...(summary("summary-short", 1).payload as object), deleted: true } };
    const contradicting = { ...summary("summary-short", 1), payload: { ...(summary("summary-short", 1).payload as object), sessionId: "other" } };
    for (const m of [noRevision, noSession, deleted, contradicting]) expect(coalesceIdentity(m as StageMessage)).toBeUndefined();
    await enqueue(noRevision, noRevision, deleted as StageMessage, deleted as StageMessage);
    expect((await rows()).length).toBe(4);
  });

  it("a stored row the incoming guard would refuse is neither coverage nor a target: it stays, and the eligible job is inserted", async () => {
    const base = (revision: unknown) => {
      const m = summary("summary-short", 1) as unknown as { revision?: unknown; ctx: Record<string, unknown>; payload: Record<string, unknown> };
      if (revision === undefined) delete m.revision;
      else m.revision = revision;
      return m;
    };
    const kinds: [string, (revision: unknown) => unknown][] = [
      ["a deleted pointer", (r) => { const m = base(r); m.payload.deleted = true; return m; }],
      ["no manifest key", (r) => { const m = base(r); delete m.payload.manifestKey; return m; }],
      ["an empty manifest key", (r) => { const m = base(r); m.payload.manifestKey = ""; return m; }],
      ["a payload harness the context contradicts", (r) => { const m = base(r); m.ctx.harness = "codex"; return m; }],
      ["a payload session the context contradicts", (r) => { const m = base(r); m.payload.sessionId = "sess-other"; return m; }],
      ["a payload machine the context contradicts", (r) => { const m = base(r); m.payload.machineId = "machine-other"; return m; }],
      ["a null payload harness", (r) => { const m = base(r); m.payload.harness = null; return m; }],
      ["a string revision", () => base(String(5))],
      ["a fractional revision", () => base(5.5)],
      ["a negative revision", () => base(-1)],
      ["no revision", () => base(undefined)],
      // The envelope a consumer would refuse (isStageMessage), whatever its identity says.
      ["envelope version 2", (r) => { const m = base(r) as Record<string, unknown>; m.v = 2; return m; }],
      ["no envelope version", (r) => { const m = base(r) as Record<string, unknown>; delete m.v; return m; }],
      ["a trace id that is not a uuid", (r) => { const m = base(r); m.ctx.traceId = "not-a-uuid"; return m; }],
      ["the nil trace id", (r) => { const m = base(r); m.ctx.traceId = "00000000-0000-0000-0000-000000000000"; return m; }],
      ["an empty work key", (r) => { const m = base(r) as Record<string, unknown>; m.workKey = ""; return m; }],
      ["no work key", (r) => { const m = base(r) as Record<string, unknown>; delete m.workKey; return m; }],
      ["a numeric work key", (r) => { const m = base(r) as Record<string, unknown>; m.workKey = 7; return m; }],
    ];
    for (const [name, make] of kinds) {
      // Both a "newer" (5) and an "older" (3) stored row: neither may cover nor be replaced.
      for (const stored of [5, 3]) {
        await db.exec("DELETE FROM sessions.pipeline_jobs");
        const legacy = make(stored) as StageMessage;
        // The identity guard refuses the identity kinds; the envelope kinds fail checked() before it ever runs.
        if (!name.includes("envelope") && !name.includes("trace id") && !name.includes("work key"))
          expect(coalesceIdentity(legacy), name).toBeUndefined();
        // Stored as a legacy or foreign writer could have, straight into the table (checked() refuses some of
        // these envelopes, so the queue itself could not have written them).
        await db.query(
          `INSERT INTO sessions.pipeline_jobs (stage, work_key, trace_id, org_id, workspace_id, session_id, machine_id, message)
           VALUES ('summary-short', 'legacy', $1, $2, $3, 'sess-1', 'machine-1', $4::jsonb)`,
          [uuidv7(), ORG, WS, JSON.stringify(legacy)],
        );
        const [original] = await rows();
        const originalMessage = (await db.query("SELECT message FROM sessions.pipeline_jobs")).rows[0];
        const eligible = summary("summary-short", 4);
        await enqueue(eligible);
        const after = await rows();
        expect(after.length, `${name} (stored ${stored})`).toBe(2);
        expect(after[0], name).toEqual(original);
        expect((await db.query("SELECT message FROM sessions.pipeline_jobs ORDER BY id LIMIT 1")).rows[0], name).toEqual(originalMessage);
        expect(after[1]!.trace_id, name).toBe(eligible.ctx.traceId);
        expect(after[1]!.revision, name).toBe(4);
      }
    }
  }, 30_000);

  it("is off unless asked: the same SQL as today, one INSERT per batch, for every stage", async () => {
    const record = () => {
      const calls: { text: string; params: unknown[] }[] = [];
      const sql: SqlExecutor = { query: async (text, params) => { calls.push({ text, params: params ?? [] }); return { rows: [] }; } };
      return { calls, sql };
    };
    const batch = [summary("summary-short", 1), summary("summary-short", 2), summary("summary-long", 1)];
    const plain = record();
    await postgresPipelineQueue(plain.sql).sendBatch(batch);
    for (const options of [{}, { coalesceSummaries: false }, { coalesceSummaries: undefined }]) {
      const off = record();
      await postgresPipelineQueue(off.sql, options).sendBatch(batch);
      expect(off.calls).toEqual(plain.calls);
    }
    expect(plain.calls.length).toBe(1);
    expect(plain.calls[0]!.text).toMatch(/^INSERT INTO sessions\.pipeline_jobs .* FROM jsonb_array_elements\(\$1::jsonb\) AS m$/s);
    // And with it on, each summary message takes the per-key lock first, in the caller's transaction.
    const on = record();
    await postgresPipelineQueue(on.sql, { coalesceSummaries: true }).sendBatch([...batch, summary("status-classify", 1)]);
    expect(on.calls.map((c) => c.text.split("\n")[0]!.trim().slice(0, 40))).toEqual([
      plain.calls[0]!.text.split("\n")[0]!.trim().slice(0, 40),
      ...batch.flatMap(() => ["SELECT pg_advisory_xact_lock(hashtextext", "WITH stored AS ("]),
    ]);
    // One lock per session and machine, shared by both stages; messages keep their order within it.
    const lock = `96bulls:summary-enqueue:${JSON.stringify([ORG, WS, "claude", "sess-1", "machine-1"])}`;
    expect([1, 3, 5].map((i) => on.calls[i]!.params[0])).toEqual([lock, lock, lock]);
    expect([2, 4, 6].map((i) => { const m = JSON.parse(String(on.calls[i]!.params[0])) as StageMessage; return [m.stage, m.revision]; }))
      .toEqual([["summary-short", 1], ["summary-short", 2], ["summary-long", 1]]);
    expect(COALESCED_STAGES).toEqual(["summary-short", "summary-long"]);
    // A delayed send never coalesces: with it on, the batch is today's one INSERT, delay included.
    const delayedPlain = record();
    await postgresPipelineQueue(delayedPlain.sql).sendBatch(batch, { delaySeconds: 90 });
    const delayedOn = record();
    await postgresPipelineQueue(delayedOn.sql, { coalesceSummaries: true }).sendBatch(batch, { delaySeconds: 90 });
    expect(delayedOn.calls).toEqual(delayedPlain.calls);
    expect(delayedOn.calls[0]!.params[1]).toBe(90);
  });
});
