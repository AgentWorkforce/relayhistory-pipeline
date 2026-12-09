/**
 * SUMMARY_ENQUEUE_COALESCE wiring in the session index's fan-out (hoopdb/index.ts): only the publication path
 * coalesces, only for summary-short / summary-long, only when the role can, and off is today's statement.
 * A recording SQL double stands in for HoopDb and the publication transaction. Synthetic ids only.
 */
import { describe, expect, test } from "bun:test";
import { hoopDbSessionIndex } from "../index.ts";
import { COALESCE_PRIVILEGE_SQL, summaryEnqueueCoalesceFromEnv } from "../summary-coalesce.ts";
import type { HoopDb } from "../../shared/db.ts";
import type { ManifestV1, PipelineQueue, RawPointer, TraceContext } from "../../shared/vendor.ts";

const traceId = "019a1f3c-8e2b-7c41-9d3a-5b6f0e2a7c18";
const manifestKey = "v1/ws=ws-test/m=machine-test/h=codex/d=2026/10/29/s=session-test/manifest.json";

const manifest = (): ManifestV1 => ({
  schema_v: 1, layout: "v1", trace_id: traceId, revision: 4,
  created_at: "2026-10-29T07:00:00.000Z", updated_at: "2026-10-29T07:00:01.000Z",
  session: { workspace_id: "ws-test", machine_id: "machine-test", harness: "codex", session_id: "session-test", started_at: "2026-10-29T07:00:00.000Z" },
  writer: { delivery_instance_id: "machine-test", plugin_version: "test" },
  raw: {
    owner: "machine-test", state: "open", updated_at: "2026-10-29T07:00:01.000Z", format: "jsonl", compression: "zstd",
    chunk_count: 1, raw_bytes: 12, stored_bytes: 10, content_sha256: "1".repeat(64), epoch: 0,
    epochs: [{ epoch: 0, opened_at: "2026-10-29T07:00:00.000Z", reason: "initial", first_seq: 0, opened_by: "machine-test" }],
    next_offset: 12,
    chunks: [{ seq: 0, epoch: 0, start_offset: 0, bytes: 12, stored_bytes: 10, sha256: "2".repeat(64), sha256_8: "22222222",
      stored_sha256: "3".repeat(64), compression: "zstd" }],
    scrub: { ruleset: "relayhistory-scrub", version: 1 },
  },
  extensions: { "96bulls": { session_uuid: "019a1f3c-8e2b-7c41-9d3a-5b6f0e2a7c19", session_uuid_source: "minted" } },
} as ManifestV1);

const pointer: RawPointer = { traceId, workspaceId: "ws-test", machineId: "machine-test", harness: "codex", sessionId: "session-test", manifestKey, provider: "s3", bucket: "locker" };
const ctx: TraceContext = { traceId, orgId: "org-test", workspaceId: "ws-test", machineId: "machine-test", harness: "codex", sessionId: "session-test" };

/** HoopDb (outer) and the publication transaction (inner), both recorded; `privileged` answers the role probe. */
function fixture(privileged: boolean) {
  const outer: string[] = [];
  const inner: string[] = [];
  const answer = (text: string) => {
    if (text.includes("session_publication_lock")) return [{ result: { managed: false, current: true, generation: null, revision: "4" } }];
    if (text.includes("upsert_session_index")) return [{ applied: true, revision: "4" }];
    if (text === COALESCE_PRIVILEGE_SQL) return [{ ok: privileged }];
    return [];
  };
  const db = { async query(text: string) { outer.push(text); return { rows: answer(text) }; } } as unknown as HoopDb;
  const tx = { async query(text: string) { inner.push(text); return { rows: answer(text) }; } };
  const dropped: PipelineQueue = { backend: "memory", send: async () => { throw new Error("the publication path never uses deps.queue"); }, sendBatch: async () => {} };
  const index = (summaryEnqueueCoalesce?: boolean) => hoopDbSessionIndex({
    db, queue: dropped, current: () => undefined, brief: null,
    reader: { provider: "s3", bucket: "locker", read: async () => ({ manifest: manifest(), etag: "etag" }) },
    publication: { schemaGeneration: "g1", transact: (work) => work(tx as never) as never },
    ...(summaryEnqueueCoalesce === undefined ? {} : { summaryEnqueueCoalesce }),
  });
  /** The fan-out's queue statements, in order, by their first words. */
  const queueCalls = () => inner.filter((t) => /pipeline_jobs|pg_advisory_xact_lock/.test(t)).map((t) => t.trim().split("\n")[0]!.trim().slice(0, 40));
  return { outer, inner, index, queueCalls };
}

const PLAIN = "INSERT INTO sessions.pipeline_jobs (stag";
const LOCK = "SELECT pg_advisory_xact_lock(hashtextext";
const COALESCE = "WITH pending AS (";

describe("summary enqueue coalescing in the session index fan-out", () => {
  test("on with the queue privileges: summary-short and summary-long coalesce in the publication transaction", async () => {
    const f = fixture(true);
    await f.index(true).upsertRawPointer(pointer, ctx);
    expect(f.queueCalls()).toEqual([LOCK, COALESCE, LOCK, COALESCE, PLAIN]);
    // The probe runs on HoopDb, before (outside) the publication transaction, and once per handle.
    expect(f.outer.filter((t) => t === COALESCE_PRIVILEGE_SQL).length).toBe(1);
    await f.index(true).upsertRawPointer(pointer, ctx);
    expect(f.outer.filter((t) => t === COALESCE_PRIVILEGE_SQL).length).toBe(1);
  });

  test("on without them (an INSERT-only role): today's plain INSERT for every stage", async () => {
    const f = fixture(false);
    await f.index(true).upsertRawPointer(pointer, ctx);
    expect(f.queueCalls()).toEqual([PLAIN, PLAIN, PLAIN]);
  });

  test("off (unset or false): no probe and today's three plain INSERTs", async () => {
    const previous = process.env.SUMMARY_ENQUEUE_COALESCE;
    delete process.env.SUMMARY_ENQUEUE_COALESCE;
    try {
      for (const flag of [undefined, false]) {
        const f = fixture(true);
        await f.index(flag).upsertRawPointer(pointer, ctx);
        expect(f.queueCalls()).toEqual([PLAIN, PLAIN, PLAIN]);
        expect(f.outer.includes(COALESCE_PRIVILEGE_SQL)).toBe(false);
      }
    } finally {
      if (previous !== undefined) process.env.SUMMARY_ENQUEUE_COALESCE = previous;
    }
  });

  test("the flag is on only for exactly on (any case); anything else is off and never throws on the ingest path", () => {
    expect(summaryEnqueueCoalesceFromEnv({})).toBe(false);
    expect(summaryEnqueueCoalesceFromEnv({ SUMMARY_ENQUEUE_COALESCE: "off" })).toBe(false);
    expect(summaryEnqueueCoalesceFromEnv({ SUMMARY_ENQUEUE_COALESCE: "yes" })).toBe(false);
    expect(summaryEnqueueCoalesceFromEnv({ SUMMARY_ENQUEUE_COALESCE: "on" })).toBe(true);
    expect(summaryEnqueueCoalesceFromEnv({ SUMMARY_ENQUEUE_COALESCE: " ON " })).toBe(true);
  });
});
