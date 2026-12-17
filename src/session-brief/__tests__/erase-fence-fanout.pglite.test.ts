/**
 * The other writer of brief wakeups: the index fan-out (src/hoopdb/index.ts armWakeup), built as both
 * production callers build it (indexer.ts, pointer.ts): no `brief` option, so its settings come from the
 * process environment. PGlite with every migration.
 */
import { afterAll, beforeAll, describe, expect, setDefaultTimeout, test } from "bun:test";
import type { PGlite } from "@electric-sql/pglite";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { hoopDbSessionIndex } from "../../hoopdb/index.ts";
import { ensureServiceTables, stripPsqlMeta } from "../../session-pipeline/consumer-bootstrap.ts";
import { writerComposition } from "../../session-pipeline/consumer-service.ts";
import { postgresSearchState } from "../../session-pipeline/postgres-search-state.ts";
import { writerTransactionSql } from "../../session-pipeline/transaction-sql.ts";
import { composeSearchService } from "../../shared/search-composition.ts";
import type { HoopDb } from "../../shared/db.ts";
import type { ManifestV1 } from "../../shared/vendor.ts";
import { TRACE, database, root, tempStore, transcript } from "./harness.ts";
import { keyOf, type Key } from "./erase-fence-support.ts";

setDefaultTimeout(120_000);
let pg: PGlite;
const ENV = { SESSION_BRIEF_ENABLED: "true", SESSION_ERASE_FENCE_ENFORCED: "1" };
const CONSUMER = "search_consumer_runtime";
const files = tempStore();

beforeAll(async () => {
  pg = await database();
});
afterAll(() => pg.close());

/** Index one revision in a process with `env`. Each statement runs as `role(text)`; `before` runs first. */
async function index(key: Key, env: Record<string, string>, role: (text: string) => string | null, before?: (text: string) => Promise<unknown> | void) {
  const statements: string[] = [];
  const query = async (text: string, params?: unknown[]) => {
    await before?.(text);
    statements.push(text);
    const as = role(text);
    if (as) await pg.exec(`SET ROLE ${as}`);
    try {
      return { rows: (await pg.query(text, params as never)).rows };
    } finally {
      if (as) await pg.exec("RESET ROLE");
    }
  };
  const manifest: ManifestV1 = await transcript(files, [{ type: "user", message: { role: "user", content: "synthetic" } }], { key });
  const manifestKey = `manifest/${key.sessionId}`;
  const saved = Object.fromEntries(Object.keys(ENV).map((k) => [k, process.env[k]]));
  for (const k of Object.keys(ENV)) delete process.env[k];
  Object.assign(process.env, env);
  try {
    const sessionIndex = hoopDbSessionIndex({
      db: { query } as unknown as HoopDb,
      reader: { provider: "s3", bucket: "bucket", read: async () => ({ manifest, etag: "e" }) } as never,
      queue: { backend: "memory", send: async () => {}, sendBatch: async () => {} } as never,
      current: () => undefined,
    });
    const ids = { traceId: TRACE, workspaceId: key.workspaceId, machineId: manifest.session.machine_id, harness: key.harness, sessionId: key.sessionId };
    const result = await sessionIndex.upsertRawPointer({ ...ids, manifestKey, provider: "s3", bucket: "bucket" } as never, { ...ids, orgId: key.orgId } as never);
    return { result, arms: statements.filter((t) => t.includes("INSERT INTO sessions.session_brief_wakeups")) };
  } finally {
    for (const [k, v] of Object.entries(saved)) if (v === undefined) delete process.env[k]; else process.env[k] = v;
  }
}
const wakeups = async (k: Key) => (await pg.query<{ n: number }>("SELECT count(*)::int AS n FROM sessions.session_brief_wakeups WHERE session_id=$1", [k.sessionId])).rows[0]!.n;
const fence = (k: Key) => pg.query("INSERT INTO sessions.session_erasure_fences(org_id,workspace_id,source,session_id) VALUES($1,$2,$3,$4)", [k.orgId, k.workspaceId, k.harness, k.sessionId]);
/** The fenced upsert admits only the consumer's role; the rest runs as the owner. */
const upsertAsConsumer = (text: string) => (text.includes("ingest_operator_runtime_upsert") ? CONSUMER : null);
const asOwner = () => null;

describe("the flag reaches armWakeup from the environment", () => {
  beforeAll(async () => {
    await pg.exec(`GRANT USAGE ON SCHEMA sessions TO ${CONSUMER}`); // as session_consumer_role.sql does
  });

  test("on: the arm takes the erase gate in its own statement", async () => {
    const k = keyOf("fanout-on");
    const { arms } = await index(k, ENV, upsertAsConsumer);
    expect(arms).toHaveLength(1);
    expect(arms[0]).toContain("pg_advisory_xact_lock_shared(961996, 50000)");
    expect(await wakeups(k)).toBe(1);
  });
  test("off or briefs off: the original statement, or none", async () => {
    const k = keyOf("fanout-off");
    const off = await index(k, { SESSION_BRIEF_ENABLED: "true" }, asOwner);
    expect(off.arms).toHaveLength(1);
    expect(off.arms[0]).not.toContain("961996");
    expect(off.arms[0]).toContain("VALUES (");
    const none = await index(keyOf("fanout-none"), { SESSION_ERASE_FENCE_ENFORCED: "1" }, upsertAsConsumer);
    expect(none.arms).toEqual([]);
  });
  test("a fenced session is not armed, also when the fence lands between the pointer and the arm", async () => {
    const before = keyOf("fanout-fenced");
    await fence(before);
    const refused = await index(before, ENV, upsertAsConsumer);
    expect(refused).toMatchObject({ result: { status: "skipped", reason: "operator_erased" }, arms: [] });
    const between = keyOf("fanout-between");
    await index(between, ENV, upsertAsConsumer, (text) => (text.includes("INTO sessions.session_brief_wakeups") ? fence(between) : undefined));
    expect(await wakeups(between)).toBe(0);
  });
});

describe("which database role can run it", () => {
  test("with the flag on, only the pipeline consumer's role may index; the general runtime role is refused", async () => {
    const k = keyOf("fanout-runtime");
    await pg.exec("GRANT EXECUTE ON FUNCTION sessions.ingest_operator_runtime_upsert(jsonb,text,text) TO service_role");
    await expect(index(k, ENV, () => "service_role")).rejects.toMatchObject({ code: "42501" });
    expect(await wakeups(k)).toBe(0);
    await pg.exec("REVOKE EXECUTE ON FUNCTION sessions.ingest_operator_runtime_upsert(jsonb,text,text) FROM service_role");
  });
  test("the consumer's own role may not write wakeups, so briefs stay off in that process", async () => {
    // The consumer's role exactly as its bootstrap installs it.
    await pg.exec(`CREATE TABLE IF NOT EXISTS sessions.__96bulls_migrations(name text PRIMARY KEY, sha256 text NOT NULL);
      CREATE TABLE IF NOT EXISTS sessions.__96bulls_role_validation(name text PRIMARY KEY, generation text, status text, updated_at timestamptz DEFAULT now());`);
    const db = { query: async (t: string, p?: unknown[]) => ({ rows: (await pg.query(t, p as never)).rows }) } as never;
    await postgresSearchState({ backendId: "test-backend", fromMs: 0 }).ensureSchema(db);
    await ensureServiceTables(db);
    await composeSearchService(writerComposition("test-backend", 0),
      { env: { SEARCH_INDEX_BACKEND: "postgres" }, sql: writerTransactionSql(db).sql, secrets: {} }, "writer").index.ensureSchema();
    await pg.exec(stripPsqlMeta(readFileSync(join(root, "supabase/bootstrap/session_consumer_role.sql"), "utf8")));
    const k = keyOf("fanout-consumer");
    let armed = "";
    const failed = await index(k, ENV, () => CONSUMER, (t) => void (armed = t)).then(() => null, (e: { code?: string }) => e.code);
    expect(failed).toBe("42501");
    expect(armed).toContain("INSERT INTO sessions.session_brief_wakeups");
    const plain = await index(keyOf("fanout-consumer-off"), { SESSION_ERASE_FENCE_ENFORCED: "1" }, () => CONSUMER);
    expect(plain.arms).toEqual([]);
  });
});
