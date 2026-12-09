/**
 * BOB_COSTAS_EARLY_STALE_SKIP: a summary delivery that a newer revision already superseded is skipped in one
 * indexed read, before any manifest, chunk, keyring or model call. PGlite with the real summary migrations and
 * a session_index table of the real key and revision/tombstone columns. Synthetic ids only.
 */
import { afterEach, describe, expect, it } from "bun:test";
import { mkdtempSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { zstdCompressSync } from "node:zlib";
import { PGlite } from "../../../packages/pipeline/node_modules/@electric-sql/pglite/dist/index.js";
import { createFsStore } from "../../../packages/object-store/src/fs.ts";
import { rawChunkKey, type ObjectStore } from "../../shared/vendor.ts";
import { masterKeyring, parseMasterKeys } from "../../shared/keyring.ts";
import {
  bobCostasHandler,
  earlyStaleSkipFromEnv,
  POINTER_DELETED_BEFORE_READ,
  SUPERSEDED_BEFORE_READ,
  type BobCostasDeps,
} from "../handler.ts";
import { extractiveSummarizer } from "../summarizer.ts";

const MIG = (f: string) => readFileSync(join(import.meta.dir, "../../hoopdb/migrations", f), "utf8");

const open: PGlite[] = [];
afterEach(async () => {
  while (open.length) await open.pop()!.close();
});

const PK = { org: "o", ws: "w", harness: "claude", session: "s1", machine: "m" };
const TRACE = "01a188e1-ef86-7b16-938a-e91b6b78643b";

async function setup() {
  const pg = new PGlite();
  open.push(pg);
  await pg.exec(`CREATE SCHEMA sessions; CREATE ROLE anon; CREATE ROLE authenticated; CREATE ROLE service_role;`);
  await pg.exec(MIG("0002_session_ext_and_summaries.sql"));
  await pg.exec(MIG("0004_summary_pointers.sql"));
  // The columns of supabase/migrations/20261025000000_sessions_index.sql the early read uses.
  await pg.exec(`CREATE TABLE sessions.session_index (
    org_id text NOT NULL, workspace_id text NOT NULL, harness text NOT NULL, session_id text NOT NULL, machine_id text NOT NULL,
    revision bigint NOT NULL DEFAULT 1 CHECK (revision >= 1), deleted_at timestamptz,
    CONSTRAINT session_index_pkey PRIMARY KEY (org_id, workspace_id, harness, session_id, machine_id))`);
  const queries: string[] = [];
  const q = async (text: string, params?: unknown[]) => {
    queries.push(text);
    return { rows: (await pg.query(text, params as never)).rows as never[] };
  };
  const db = { query: q, pool: { connect: async () => ({ query: q, release() {} }) }, end: async () => {} } as never;
  return { pg, db, queries };
}

const indexRow = (pg: PGlite, revision: number, opts: { deleted?: boolean; machine?: string } = {}) =>
  pg.query(
    `INSERT INTO sessions.session_index (org_id, workspace_id, harness, session_id, machine_id, revision, deleted_at)
     VALUES ($1,$2,$3,$4,$5,$6,$7)`,
    [PK.org, PK.ws, PK.harness, PK.session, opts.machine ?? PK.machine, revision, opts.deleted ? new Date().toISOString() : null],
  );

const manifest = (revision: number) => ({
  revision,
  trace_id: TRACE,
  session: { workspace_id: PK.ws, machine_id: PK.machine, harness: PK.harness, session_id: PK.session, started_at: "2026-10-29T10:00:00Z" },
  raw: { format: "jsonl", content_sha256: "c".repeat(64), chunks: [{ seq: 0, start_offset: 0, sha256_8: "abcdef12" }], scrub: { ruleset: "r", version: 1 } },
});

/** A fan-out message for `revision` (hoopdb/index.ts: ctx and pointer both carry the session identity). */
const job = (
  revision: number | undefined,
  over: { ctx?: Record<string, unknown>; payload?: Record<string, unknown> } = {},
) => ({
  v: 1,
  stage: "summary-long",
  ctx: { traceId: TRACE, orgId: PK.org, workspaceId: PK.ws, sessionId: PK.session, machineId: PK.machine, harness: PK.harness, ...over.ctx },
  workKey: `k@${revision}`,
  ...(revision === undefined ? {} : { revision }),
  payload: { traceId: TRACE, workspaceId: PK.ws, machineId: PK.machine, harness: PK.harness, sessionId: PK.session, manifestKey: "k", ...over.payload },
}) as never;
const recorder = { log: { info() {} } } as never;

/** Every port the delivery could read through, counted: the manifest, the Locker, the keyring and the model. */
async function deps(db: never, current: number, early: boolean | undefined) {
  const calls = { manifest: 0, store: 0, keyring: 0, model: 0 };
  const root = mkdtempSync(join(tmpdir(), "bces-"));
  const fs = createFsStore({ root });
  const line = JSON.stringify({ type: "user", message: { role: "user", content: "fix the build" } });
  await fs.put(rawChunkKey({ workspaceId: PK.ws, machineId: PK.machine, harness: PK.harness, sessionId: PK.session, startDate: "2026-10-29" }, 0, 0, "abcdef12", "jsonl"),
    zstdCompressSync(Buffer.from(line + "\n")));
  const store = new Proxy(fs, {
    get(target, prop, receiver) {
      const value = Reflect.get(target, prop, receiver);
      if (typeof value !== "function") return value;
      return (...args: unknown[]) => { calls.store += 1; return (value as (...a: unknown[]) => unknown).apply(target, args); };
    },
  }) as ObjectStore;
  const keys = await masterKeyring(parseMasterKeys(`k1:${"a".repeat(64)}`));
  const keyring = {
    currentKey: (ids: never) => { calls.keyring += 1; return keys.currentKey(ids); },
    keyById: (ids: never, id: string) => { calls.keyring += 1; return keys.keyById(ids, id); },
  };
  const d: BobCostasDeps = {
    db,
    reader: { provider: "fs", read: async () => { calls.manifest += 1; return { manifest: manifest(current) }; } } as never,
    store,
    summarizer: { id: extractiveSummarizer.id, summarize: (...a: Parameters<typeof extractiveSummarizer.summarize>) => { calls.model += 1; return extractiveSummarizer.summarize(...a); } },
    directory: { write: async () => ({ written: false }), clear: async () => false },
    keyring,
    ...(early === undefined ? {} : { earlyStaleSkip: early }),
  };
  return { d, calls };
}
const none = { manifest: 0, store: 0, keyring: 0, model: 0 };

describe("BOB_COSTAS_EARLY_STALE_SKIP", () => {
  it("a newer indexed revision skips the delivery with no manifest, Locker, keyring or model call", async () => {
    const { pg, db } = await setup();
    await indexRow(pg, 3);
    const { d, calls } = await deps(db, 3, true);
    expect(await bobCostasHandler("long", d)(job(2), recorder)).toEqual({ status: "skipped", reason: SUPERSEDED_BEFORE_READ });
    expect(calls).toEqual(none);
    expect((await pg.query("SELECT count(*)::int AS n FROM sessions.session_summaries")).rows).toEqual([{ n: 0 }]);
  });

  it("the job for the indexed revision proceeds and publishes (never skips the newest revision)", async () => {
    const { pg, db } = await setup();
    await indexRow(pg, 3);
    const { d, calls } = await deps(db, 3, true);
    expect(await bobCostasHandler("long", d)(job(3), recorder)).toBeUndefined();
    expect(calls.manifest).toBe(1);
    expect((await pg.query("SELECT revision::int AS revision, status FROM sessions.session_summaries")).rows).toEqual([{ revision: 3, status: "ready" }]);
  });

  it("a newer published summary of this kind skips before any read when the index row exists; an equal one still proceeds", async () => {
    const { pg, db } = await setup();
    // The index row exists but is not newer than the job (2); the summary row is (3).
    await indexRow(pg, 2);
    const first = await deps(db, 3, false);
    await bobCostasHandler("long", first.d)(job(3), recorder);
    const stale = await deps(db, 3, true);
    expect(await bobCostasHandler("long", stale.d)(job(2), recorder)).toEqual({ status: "skipped", reason: SUPERSEDED_BEFORE_READ });
    expect(stale.calls).toEqual(none);
    // Equal revision: the delivery runs its own currentness check (summary_current), reading the manifest.
    const equal = await deps(db, 3, true);
    expect(await bobCostasHandler("long", equal.d)(job(3), recorder)).toEqual({ status: "skipped", reason: "summary_current" });
    expect(equal.calls.manifest).toBe(1);
  });

  it("an orphan summary (a newer summary row but no index row) never skips early: the handler reads as today", async () => {
    const { pg, db } = await setup();
    const first = await deps(db, 3, false);
    await bobCostasHandler("long", first.d)(job(3), recorder);
    expect((await pg.query("SELECT count(*)::int AS n FROM sessions.session_index")).rows).toEqual([{ n: 0 }]);
    const orphan = await deps(db, 3, true);
    const result = await bobCostasHandler("long", orphan.d)(job(2), recorder);
    expect(result).not.toEqual({ status: "skipped", reason: SUPERSEDED_BEFORE_READ });
    expect(orphan.calls.manifest).toBe(1);
  });

  it("never skips when the pointer and the context disagree on, or lack, any part of the identity", async () => {
    const controls: [string, Parameters<typeof job>[1]][] = [
      ["payload machine contradicts context", { payload: { machineId: "m-other" } }],
      ["context machine contradicts payload", { ctx: { machineId: "m-other" } }],
      ["payload session contradicts context", { payload: { sessionId: "s-other" } }],
      ["context harness contradicts payload", { ctx: { harness: "codex" } }],
      ["payload workspace contradicts context", { payload: { workspaceId: "w-other" } }],
      ["context has no harness", { ctx: { harness: undefined } }],
      ["payload has no session", { payload: { sessionId: undefined } }],
      ["placeholder identity", { ctx: { machineId: "unknown" }, payload: { machineId: "unknown" } }],
    ];
    for (const [name, over] of controls) {
      const { pg, db } = await setup();
      // A newer index row for the canonical identity AND for the contradicting one: either would skip if keyed.
      await indexRow(pg, 9);
      await indexRow(pg, 9, { machine: "m-other" });
      const { d, calls } = await deps(db, 2, true);
      const result = await bobCostasHandler("long", d)(job(2, over), recorder);
      expect(result, name).not.toEqual({ status: "skipped", reason: SUPERSEDED_BEFORE_READ });
      expect(calls.manifest, name).toBe(1);
    }
  }, 60_000);

  it("a tombstoned pointer at the job's revision skips before any read", async () => {
    const { pg, db } = await setup();
    await indexRow(pg, 2, { deleted: true });
    const { d, calls } = await deps(db, 2, true);
    expect(await bobCostasHandler("long", d)(job(2), recorder)).toEqual({ status: "skipped", reason: POINTER_DELETED_BEFORE_READ });
    expect(calls).toEqual(none);
  });

  it("never skips across machines, without an index row, or without a revision", async () => {
    for (const [revision, seed] of [
      [2, (pg: PGlite) => indexRow(pg, 9, { machine: "m-other" })],
      [2, async () => {}],
      [undefined, (pg: PGlite) => indexRow(pg, 9)],
    ] as const) {
      const { pg, db } = await setup();
      await seed(pg);
      const { d, calls } = await deps(db, 2, true);
      expect(await bobCostasHandler("long", d)(job(revision), recorder)).toBeUndefined();
      expect(calls.manifest).toBe(1);
    }
  }, 30_000);

  it("off (unset, or false): no early query, and a superseded job reads the manifest as today", async () => {
    for (const early of [undefined, false]) {
      const { pg, db, queries } = await setup();
      await indexRow(pg, 3);
      const before = queries.length;
      const { d, calls } = await deps(db, 3, early);
      // The fixture manifest is the current one (revision 3), as the mutable manifest.json is today.
      expect(await bobCostasHandler("long", d)(job(2), recorder)).toBeUndefined();
      expect(calls.manifest).toBe(1);
      expect(queries.slice(before).some((text) => text.includes("sessions.session_index AS i"))).toBe(false);
    }
  }, 30_000);

  it("parses the flag strictly: on or off, anything else refuses startup", () => {
    expect(earlyStaleSkipFromEnv({})).toBe(false);
    expect(earlyStaleSkipFromEnv({ BOB_COSTAS_EARLY_STALE_SKIP: "" })).toBe(false);
    expect(earlyStaleSkipFromEnv({ BOB_COSTAS_EARLY_STALE_SKIP: "off" })).toBe(false);
    expect(earlyStaleSkipFromEnv({ BOB_COSTAS_EARLY_STALE_SKIP: "on" })).toBe(true);
    for (const bad of ["1", "true", "ON", " on"])
      expect(() => earlyStaleSkipFromEnv({ BOB_COSTAS_EARLY_STALE_SKIP: bad })).toThrow(/must be on or off/);
  });
});
