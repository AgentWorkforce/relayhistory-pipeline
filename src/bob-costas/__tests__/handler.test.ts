import { afterEach, describe, expect, it } from "bun:test";
import { mkdtempSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { zstdCompressSync } from "node:zlib";
import { PGlite } from "../../../packages/pipeline/node_modules/@electric-sql/pglite/dist/index.js";
import { createFsStore } from "../../../packages/object-store/src/fs.ts";
import { rawChunkKey, objectKey } from "../../shared/vendor.ts";
import { masterKeyring, parseMasterKeys } from "../../shared/keyring.ts";
import { bobCostasHandler, directorySource } from "../handler.ts";
import { extractiveSummarizer, type SummaryContext } from "../summarizer.ts";
import { createModelSummarizer, modelSummarizerConfig } from "../model-summarizer.ts";
import { SessionAnalysisProviderError } from "../../session-brief/engine/transport.ts";
import { readSummaryObject } from "../summary-objects.ts";

const MIG = (f: string) =>
  readFileSync(join(import.meta.dir, "../../hoopdb/migrations", f), "utf8");

const open: PGlite[] = [];
// PGlite's WASM runtime must be closed, or the test process exits non-zero.
afterEach(async () => {
  while (open.length) await open.pop()!.close();
});

async function setup() {
  const pg = new PGlite();
  open.push(pg);
  await pg.exec(
    `CREATE SCHEMA sessions; CREATE ROLE anon; CREATE ROLE authenticated; CREATE ROLE service_role;`,
  );
  await pg.exec(MIG("0002_session_ext_and_summaries.sql"));
  // A pre-0004 row holding plaintext: the migration must remove it.
  await pg.exec(`INSERT INTO sessions.session_summaries (org_id, workspace_id, harness, session_id, machine_id, kind, trace_id, revision, content_sha256, summary)
                 VALUES ('o','w','claude','old','m','short','01a188e1-ef86-7b16-938a-e91b6b78643b',1,'${"d".repeat(64)}','OLD PLAINTEXT')`);
  await pg.exec(MIG("0004_summary_pointers.sql"));
  const q = async (text: string, params?: unknown[]) => ({
    rows: (await pg.query(text, params as never)).rows as never[],
  });
  const db = {
    query: q,
    pool: { connect: async () => ({ query: q, release() {} }) },
    end: async () => {},
  } as never;
  return { pg, db };
}

function manifest(scrubbed: boolean, chunks: unknown[]) {
  return {
    revision: 2,
    trace_id: "01a188e1-ef86-7b16-938a-e91b6b78643b",
    session: {
      workspace_id: "w",
      machine_id: "m",
      harness: "claude",
      session_id: "s1",
      started_at: "2026-10-29T10:00:00Z",
    },
    raw: {
      format: "jsonl",
      content_sha256: "c".repeat(64),
      chunks,
      ...(scrubbed ? { scrub: { ruleset: "r", version: 1 } } : {}),
    },
  };
}

const loc = {
  workspaceId: "w",
  machineId: "m",
  harness: "claude",
  sessionId: "s1",
  startDate: "2026-10-29",
};
const message = { payload: { manifestKey: "k" }, ctx: { orgId: "o" } } as never;
const recorder = { log: { info() {} } } as never;
// These tests cover the encrypted-object path only; the directory projection (G6) is
// tested end to end in src/hoopdb/__tests__/session-directory-short-summary.test.ts.
const noDirectory = {
  write: async () => ({ written: false }),
  clear: async () => false,
};

describe("Bob Costas stores summaries as encrypted Locker objects, pointers in HoopDb", () => {
  it("directory provenance folds any valid model id into the directory source alphabet", () => {
    const SOURCE = /^[a-z0-9][a-z0-9._/-]{0,63}$/;
    expect(directorySource("extractive/v1")).toBe("bob-costas/extractive/v1");
    expect(directorySource("Org/Model-X:2026")).toBe("bob-costas/org/model-x-2026");
    for (const id of ["gpt-5.6-luna", "Qwen/Qwen3:latest", "a".repeat(128)]) expect(directorySource(id)).toMatch(SOURCE);
  });

  it("passes ids-only context to the summariser; a failing model still publishes the extractive summary", async () => {
    const { pg, db } = await setup();
    const store = createFsStore({ root: mkdtempSync(join(tmpdir(), "bch-")) });
    const line = JSON.stringify({ type: "user", message: { role: "user", content: "PLANTED-PROMPT fix the build" } });
    await store.put(rawChunkKey(loc, 0, 0, "abcdef12", "jsonl"), zstdCompressSync(Buffer.from(line + "\n")));
    const m = manifest(true, [{ seq: 0, start_offset: 0, sha256_8: "abcdef12" }]);
    const keyring = await masterKeyring(parseMasterKeys(`k1:${"a".repeat(64)}`));
    const seen: (SummaryContext | undefined)[] = [];
    let calls = 0;
    const model = createModelSummarizer({
      transport: {
        complete: async () => {
          calls += 1;
          throw new SessionAnalysisProviderError("model_auth_failed", false);
        },
      },
      config: modelSummarizerConfig("gpt-test-mini", {}),
      log: { info() {}, warn() {} },
    });
    const summarizer = {
      id: model.id,
      summarize: (kind: "short" | "long", d: never, ctx?: SummaryContext) => {
        seen.push(ctx);
        return model.summarize(kind, d, ctx);
      },
    };
    await bobCostasHandler("long", {
      db,
      reader: { provider: "fs", read: async () => ({ manifest: m }) } as never,
      store,
      summarizer,
      directory: noDirectory,
      keyring,
    })(message, recorder);
    expect(seen).toEqual([{ orgId: "o", sessionKey: JSON.stringify(["w", "claude", "s1"]), traceId: m.trace_id }]);
    expect(calls).toBe(1);
    const row = (await pg.query<Record<string, unknown>>(`SELECT status, object_key, object_sha256 FROM sessions.session_summaries`)).rows[0]!;
    expect(row.status).toBe("ready");
    const rec = await readSummaryObject({
      store,
      keyring,
      ids: { orgId: "o", workspaceId: "w" },
      key: String(row.object_key),
      sha256: String(row.object_sha256),
      kind: "long",
      revision: 2,
    });
    expect(rec?.model).toBe("extractive/v1");
    expect(rec?.summary).toContain("PLANTED-PROMPT");
    expect(rec && "input_truncated" in rec).toBe(false);
  });

  it("a session past the input caps summarises from a sample and the record says input_truncated", async () => {
    const { pg, db } = await setup();
    const store = createFsStore({ root: mkdtempSync(join(tmpdir(), "bch-")) });
    const chunks = [];
    for (let i = 0; i < 12; i++) {
      const sha = i.toString(16).padStart(8, "0");
      const line = JSON.stringify({ type: "user", message: { role: "user", content: `prompt ${i}` } });
      await store.put(rawChunkKey(loc, i, i * 100, sha, "jsonl"), zstdCompressSync(Buffer.from(line + "\n")));
      chunks.push({ seq: i, start_offset: i * 100, sha256_8: sha, bytes: 100 });
    }
    const m = manifest(true, chunks);
    const keyring = await masterKeyring(parseMasterKeys(`k1:${"a".repeat(64)}`));
    await bobCostasHandler("long", {
      db,
      reader: { provider: "fs", read: async () => ({ manifest: m }) } as never,
      store,
      summarizer: extractiveSummarizer,
      directory: noDirectory,
      keyring,
      inputCaps: { sampling: true, maxChunks: 4, maxInputBytes: 1 << 20, maxChunkBytes: 1 << 20 },
    })(message, recorder);
    const row = (await pg.query<Record<string, unknown>>(`SELECT status, object_key, object_sha256 FROM sessions.session_summaries`)).rows[0]!;
    expect(row.status).toBe("ready");
    const rec = await readSummaryObject({
      store,
      keyring,
      ids: { orgId: "o", workspaceId: "w" },
      key: String(row.object_key),
      sha256: String(row.object_sha256),
      kind: "long",
      revision: 2,
    });
    expect(rec?.input_truncated).toBe(true);
    expect(rec?.summary).toContain("- Input: sampled 4 of 12 chunks");
    expect(rec?.summary).toContain("1. prompt 0");
    expect(rec?.summary).toContain("prompt 11");
  });

  it("a capped read that yields no record clears the summary, fails non-retryably, and a replay reads again", async () => {
    const { pg, db } = await setup();
    const store = createFsStore({ root: mkdtempSync(join(tmpdir(), "bch-")) });
    const line = JSON.stringify({ type: "user", message: { role: "user", content: "PLANTED-PROMPT first" } });
    await store.put(rawChunkKey(loc, 0, 0, "abcdef12", "jsonl"), zstdCompressSync(Buffer.from(line + "\n")));
    const keyring = await masterKeyring(parseMasterKeys(`k1:${"a".repeat(64)}`));
    const deps = {
      db,
      store,
      summarizer: extractiveSummarizer,
      directory: noDirectory,
      keyring,
    };
    const first = manifest(true, [{ seq: 0, start_offset: 0, sha256_8: "abcdef12" }]);
    await bobCostasHandler("long", { ...deps, reader: { provider: "fs", read: async () => ({ manifest: first }) } as never })(message, recorder);
    const before = (await pg.query<Record<string, unknown>>(`SELECT status, object_key, object_sha256 FROM sessions.session_summaries`)).rows[0]!;
    expect(before.status).toBe("ready");
    // Revision 3: one chunk that inflates past the per-chunk cap, so the read finds nothing.
    await store.put(rawChunkKey(loc, 1, 0, "abcdef13", "jsonl"), zstdCompressSync(Buffer.from("x".repeat(200 * 1024) + "\n")));
    const next = { ...manifest(true, [{ seq: 1, start_offset: 0, sha256_8: "abcdef13" }]), revision: 3 };
    const capped = bobCostasHandler("long", {
      ...deps,
      reader: { provider: "fs", read: async () => ({ manifest: next }) } as never,
      inputCaps: { sampling: true, maxChunks: 512, maxInputBytes: 1 << 20, maxChunkBytes: 64 * 1024 },
    });
    await expect(capped(message, recorder)).rejects.toMatchObject({ code: "summary_input_unreadable", retryable: false });
    const after = (await pg.query<Record<string, unknown>>(`SELECT status, object_key, revision, content_sha256 FROM sessions.session_summaries`)).rows[0]!;
    expect(after).toMatchObject({ status: "quarantined", object_key: null });
    expect(Number(after.revision)).toBe(3);
    // The earlier ready summary is gone: the object at its key no longer opens.
    expect(await readSummaryObject({
      store, keyring, ids: { orgId: "o", workspaceId: "w" },
      key: String(before.object_key), sha256: String(before.object_sha256), kind: "long", revision: 2,
    })).toBeNull();
    // N2: a replay of the same revision is not taken as current; it reads again (and fails again)...
    expect(after.content_sha256).not.toBe(next.raw.content_sha256);
    await expect(capped(message, recorder)).rejects.toMatchObject({ code: "summary_input_unreadable" });
    // ...and once the input reads (here the cap is raised) the same revision publishes.
    await bobCostasHandler("long", {
      ...deps,
      reader: { provider: "fs", read: async () => ({ manifest: next }) } as never,
      inputCaps: { sampling: true, maxChunks: 512, maxInputBytes: 1 << 20, maxChunkBytes: 1 << 20 },
    })(message, recorder);
    const healed = (await pg.query<Record<string, unknown>>(`SELECT status, revision, content_sha256 FROM sessions.session_summaries`)).rows[0]!;
    expect(healed).toMatchObject({ status: "ready", content_sha256: next.raw.content_sha256 });
    expect(Number(healed.revision)).toBe(3);
  });

  it("a content quarantine never undoes a concurrent same-revision success published after its pre-read snapshot (review HOLD b61a4812e)", async () => {
    const { pg, db } = await setup();
    const base = createFsStore({ root: mkdtempSync(join(tmpdir(), "bcq-")) });
    const env = (uid: string, text: string) => JSON.stringify({
      kind: "session_event", origin_id: "o1", record_id: uid, revision: "1", operation: "upsert",
      received_at: "2026-11-16T00:00:00Z", payload: { kind: "text", role: "user", text, ts_ms: 1_763_251_200_000 },
    });
    await base.put(rawChunkKey(loc, 0, 0, "abcdef12", "jsonl"), zstdCompressSync(Buffer.from(env("r1", "hello") + "\n")));
    await base.put(rawChunkKey(loc, 1, 100, "abcdef13", "jsonl"), zstdCompressSync(Buffer.from(env("r2", "z".repeat(200 * 1024)) + "\n")));
    const keyring = await masterKeyring(parseMasterKeys(`k1:${"a".repeat(64)}`));
    const m3 = { ...manifest(true, [{ seq: 0, start_offset: 0, sha256_8: "abcdef12" }, { seq: 1, start_offset: 100, sha256_8: "abcdef13" }]), revision: 3 };
    // While this delivery reads (its pre-read snapshot saw no row), a concurrent delivery publishes revision 3 ready.
    let raced = false;
    const store = new Proxy(base, { get: (t, k) => k !== "get" ? Reflect.get(t, k) : async (key: unknown) => {
      if (!raced) {
        raced = true;
        await pg.query(`INSERT INTO sessions.session_summaries (org_id, workspace_id, harness, session_id, machine_id, kind, trace_id, revision,
          content_sha256, status, object_key, object_sha256, key_id, tokens_in, tokens_out, generated_at)
          VALUES ($1,$2,$3,$4,$5,'long',$6::uuid,3,$7,'ready','k/concurrent','cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc','k1',0,0,now())`,
          [message.ctx.orgId, m3.session.workspace_id, m3.session.harness, m3.session.session_id, m3.session.machine_id, m3.trace_id, m3.raw.content_sha256]);
      }
      return (t.get as (k: unknown) => unknown)(key);
    } }) as typeof base;
    const result = await bobCostasHandler("long", {
      db, store, summarizer: extractiveSummarizer, directory: noDirectory, keyring,
      reader: { provider: "fs", read: async () => ({ manifest: m3 }) } as never,
      inputCaps: { sampling: true, maxChunks: 512, maxInputBytes: 1 << 20, maxChunkBytes: 64 * 1024 },
    })(message, recorder);
    expect(result).toEqual({ status: "skipped", reason: "summary_current" });
    const row = (await pg.query<Record<string, unknown>>(`SELECT status, object_key, object_sha256 FROM sessions.session_summaries`)).rows[0]!;
    expect(row).toMatchObject({ status: "ready", object_key: "k/concurrent", object_sha256: "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc" });
  });

  it("a content quarantine's directory clear runs under the publication lock and skips when a ready summary landed after its commit (review HOLD b61a4812e)", async () => {
    for (const race of [false, true]) {
      const { pg, db } = await setup();
      const store = createFsStore({ root: mkdtempSync(join(tmpdir(), "bcd2-")) });
      const env = (uid: string, text: string) => JSON.stringify({
        kind: "session_event", origin_id: "o1", record_id: uid, revision: "1", operation: "upsert",
        received_at: "2026-11-16T00:00:00Z", payload: { kind: "text", role: "user", text, ts_ms: 1_763_251_200_000 },
      });
      await store.put(rawChunkKey(loc, 0, 0, "abcdef12", "jsonl"), zstdCompressSync(Buffer.from(env("r1", "hello") + "\n")));
      await store.put(rawChunkKey(loc, 1, 100, "abcdef13", "jsonl"), zstdCompressSync(Buffer.from(env("r2", "z".repeat(200 * 1024)) + "\n")));
      const keyring = await masterKeyring(parseMasterKeys(`k1:${"a".repeat(64)}`));
      const m3 = { ...manifest(true, [{ seq: 0, start_offset: 0, sha256_8: "abcdef12" }, { seq: 1, start_offset: 100, sha256_8: "abcdef13" }]), revision: 3 };
      const clears: unknown[] = [];
      const directory = { write: async () => ({ written: true }), clear: async (k: unknown) => { clears.push(k); return true; } };
      // The second pool connection is the post-commit directory guard: in the race case a concurrent delivery has
      // published revision 3 ready between this delivery's COMMIT and its directory clear.
      let connects = 0;
      const pool = new Proxy(db.pool, { get: (t, k) => k !== "connect" ? Reflect.get(t, k) : async () => {
        const c = await (t.connect as () => Promise<{ query: (q: string, p?: unknown[]) => Promise<unknown> }>).call(t);
        if (++connects === 2 && race)
          await pg.query(`UPDATE sessions.session_summaries SET status='ready', object_key='k/concurrent', object_sha256=$1, key_id='k1', content_sha256=$2`,
            ["d".repeat(64), m3.raw.content_sha256]);
        return c;
      } });
      const racedDb = new Proxy(db, { get: (t, k) => (k === "pool" ? pool : Reflect.get(t, k)) }) as typeof db;
      await expect(bobCostasHandler("short", {
        db: racedDb, store, summarizer: extractiveSummarizer, directory, keyring,
        reader: { provider: "fs", read: async () => ({ manifest: m3 }) } as never,
        inputCaps: { sampling: true, maxChunks: 512, maxInputBytes: 1 << 20, maxChunkBytes: 64 * 1024 },
      })(message, recorder)).rejects.toMatchObject({ code: "summary_input_incomplete" });
      expect(clears).toHaveLength(race ? 0 : 1);
    }
  }, 30_000);

  it("without an injected directory, the guarded clear runs on the locked transaction's own connection (a one-slot pool cannot deadlock)", async () => {
    const { db } = await setup();
    const store = createFsStore({ root: mkdtempSync(join(tmpdir(), "bcd3-")) });
    const env = (uid: string, text: string) => JSON.stringify({
      kind: "session_event", origin_id: "o1", record_id: uid, revision: "1", operation: "upsert",
      received_at: "2026-11-16T00:00:00Z", payload: { kind: "text", role: "user", text, ts_ms: 1_763_251_200_000 },
    });
    await store.put(rawChunkKey(loc, 0, 0, "abcdef12", "jsonl"), zstdCompressSync(Buffer.from(env("r1", "hello") + "\n")));
    await store.put(rawChunkKey(loc, 1, 100, "abcdef13", "jsonl"), zstdCompressSync(Buffer.from(env("r2", "z".repeat(200 * 1024)) + "\n")));
    const keyring = await masterKeyring(parseMasterKeys(`k1:${"a".repeat(64)}`));
    const m3 = { ...manifest(true, [{ seq: 0, start_offset: 0, sha256_8: "abcdef12" }, { seq: 1, start_offset: 100, sha256_8: "abcdef13" }]), revision: 3 };
    const byClient: string[][] = [];
    let connects = 0;
    const pool = new Proxy(db.pool, { get: (t, k) => k !== "connect" ? Reflect.get(t, k) : async () => {
      const c = await (t.connect as () => Promise<{ query: (q: string, p?: unknown[]) => Promise<unknown> }>).call(t);
      const texts: string[] = []; byClient[connects++] = texts;
      return new Proxy(c, { get: (ct, ck) => ck !== "query" ? Reflect.get(ct, ck) : (q: string, p?: unknown[]) => { texts.push(q); return ct.query(q, p); } });
    } });
    const tracked = new Proxy(db, { get: (t, k) => (k === "pool" ? pool : Reflect.get(t, k)) }) as typeof db;
    await expect(bobCostasHandler("short", {
      db: tracked, store, summarizer: extractiveSummarizer, keyring,
      reader: { provider: "fs", read: async () => ({ manifest: m3 }) } as never,
      inputCaps: { sampling: true, maxChunks: 512, maxInputBytes: 1 << 20, maxChunkBytes: 64 * 1024 },
    })(message, recorder)).rejects.toBeDefined(); // this fixture has no session_directory table; the clear's own error surfaces
    // The guard connection (the second) took the publication lock AND ran the directory clear.
    const guard = byClient[1]!.join("\n");
    expect(guard).toContain("pg_advisory_xact_lock");
    expect(guard).toMatch(/session_directory/);
  }, 30_000);

  it("an envelope session that cannot be read whole has its summary cleared, then fails non-retryably", async () => {
    const { pg, db } = await setup();
    const store = createFsStore({ root: mkdtempSync(join(tmpdir(), "bch-")) });
    const env = (uid: string, text: string, revision = 1) => JSON.stringify({
      kind: "session_event", origin_id: "o1", record_id: uid, revision: String(revision), operation: "upsert",
      received_at: "2026-11-16T00:00:00Z", payload: { kind: "text", role: "user", text, ts_ms: 1_763_251_200_000 },
    });
    await store.put(rawChunkKey(loc, 0, 0, "abcdef12", "jsonl"), zstdCompressSync(Buffer.from(env("r1", "PLANTED-SECRET-PROMPT") + "\n")));
    const keyring = await masterKeyring(parseMasterKeys(`k1:${"a".repeat(64)}`));
    const deps = { db, store, summarizer: extractiveSummarizer, directory: noDirectory, keyring };
    const first = manifest(true, [{ seq: 0, start_offset: 0, sha256_8: "abcdef12" }]);
    await bobCostasHandler("long", { ...deps, reader: { provider: "fs", read: async () => ({ manifest: first }) } as never })(message, recorder);
    const before = (await pg.query<Record<string, unknown>>(`SELECT status, object_key, object_sha256 FROM sessions.session_summaries`)).rows[0]!;
    expect(before.status).toBe("ready");
    // Revision 3 adds a chunk past the per-chunk cap (it might hold the tombstone): it cannot be read whole.
    await store.put(rawChunkKey(loc, 1, 100, "abcdef13", "jsonl"), zstdCompressSync(Buffer.from(env("r2", "z".repeat(200 * 1024)) + "\n")));
    const next = { ...manifest(true, [{ seq: 0, start_offset: 0, sha256_8: "abcdef12" }, { seq: 1, start_offset: 100, sha256_8: "abcdef13" }]), revision: 3 };
    await expect(bobCostasHandler("long", {
      ...deps,
      reader: { provider: "fs", read: async () => ({ manifest: next }) } as never,
      inputCaps: { sampling: true, maxChunks: 512, maxInputBytes: 1 << 20, maxChunkBytes: 64 * 1024 },
    })(message, recorder)).rejects.toMatchObject({ code: "summary_input_incomplete", retryable: false });
    const after = (await pg.query<Record<string, unknown>>(`SELECT status, object_key, revision FROM sessions.session_summaries`)).rows[0]!;
    expect(after).toMatchObject({ status: "quarantined", object_key: null });
    expect(Number(after.revision)).toBe(3);
    // A replay of the same revision is not skipped as current: it reads again.
    await expect(bobCostasHandler("long", {
      ...deps,
      reader: { provider: "fs", read: async () => ({ manifest: next }) } as never,
      inputCaps: { sampling: true, maxChunks: 512, maxInputBytes: 1 << 20, maxChunkBytes: 64 * 1024 },
    })(message, recorder)).rejects.toMatchObject({ code: "summary_input_incomplete" });
    // The object at the old key no longer holds the text.
    const head = await store.head(objectKey(String(before.object_key)));
    if (head) {
      const raw = new TextDecoder().decode(await new Response(await store.get(objectKey(String(before.object_key)))).arrayBuffer());
      expect(raw).not.toContain("PLANTED-SECRET-PROMPT");
      expect(await readSummaryObject({
        store, keyring, ids: { orgId: "o", workspaceId: "w" },
        key: String(before.object_key), sha256: String(before.object_sha256), kind: "long", revision: 2,
      })).toBeNull();
    }
  });

  it("ready: object summary/short.json.enc decrypts; the row has only the pointer; old plaintext rows are gone", async () => {
    const { pg, db } = await setup();
    expect(
      (
        await pg.query(
          `SELECT count(*)::int AS n FROM sessions.session_summaries`,
        )
      ).rows[0],
    ).toEqual({ n: 0 });
    const store = createFsStore({ root: mkdtempSync(join(tmpdir(), "bch-")) });
    const line = JSON.stringify({
      type: "user",
      message: { role: "user", content: "PLANTED-PROMPT fix the build" },
    });
    await store.put(
      rawChunkKey(loc, 0, 0, "abcdef12", "jsonl"),
      zstdCompressSync(Buffer.from(line + "\n")),
    );
    const m = manifest(true, [
      { seq: 0, start_offset: 0, sha256_8: "abcdef12" },
    ]);
    const keyring = await masterKeyring(
      parseMasterKeys(`k1:${"a".repeat(64)}`),
    );
    const handler = bobCostasHandler("short", {
      db,
      reader: { provider: "fs", read: async () => ({ manifest: m }) } as never,
      store,
      summarizer: extractiveSummarizer,
      directory: noDirectory,
      keyring,
    });
    await handler(message, recorder);
    const row = (
      await pg.query<Record<string, unknown>>(
        `SELECT * FROM sessions.session_summaries`,
      )
    ).rows[0]!;
    expect(row.status).toBe("ready");
    expect(row.object_key).toBe(
      "v1/ws=w/m=m/h=claude/d=2026/10/29/s=s1/summary/short.json.enc",
    );
    expect(row.key_id).toBe("hkdf1:k1");
    expect("summary" in row).toBe(false);
    expect("model_id" in row).toBe(false);
    expect(JSON.stringify(row)).not.toContain("PLANTED-PROMPT");
    const rec = await readSummaryObject({
      store,
      keyring,
      ids: { orgId: "o", workspaceId: "w" },
      key: String(row.object_key),
      sha256: String(row.object_sha256),
      kind: "short",
      revision: 2,
    });
    expect(rec?.status).toBe("ready");
    expect(rec?.summary).toContain("PLANTED-PROMPT");
    // A rerun of the same revision and content is a no-op.
    expect(await handler(message, recorder)).toEqual({
      status: "skipped",
      reason: "summary_current",
    });
    // After a master rotation the same summary is re-encrypted under the new key, not skipped.
    const rotated = await masterKeyring(
      parseMasterKeys(`k2:${"b".repeat(64)},k1:${"a".repeat(64)}`),
    );
    await bobCostasHandler("short", {
      db,
      reader: { provider: "fs", read: async () => ({ manifest: m }) } as never,
      store,
      summarizer: extractiveSummarizer,
      directory: noDirectory,
      keyring: rotated,
    })(message, recorder);
    const after = (
      await pg.query<Record<string, unknown>>(
        `SELECT key_id, object_sha256 FROM sessions.session_summaries`,
      )
    ).rows[0]!;
    expect(after.key_id).toBe("hkdf1:k2");
    const onlyK2 = await masterKeyring(parseMasterKeys(`k2:${"b".repeat(64)}`));
    expect(
      (
        await readSummaryObject({
          store,
          keyring: onlyK2,
          ids: { orgId: "o", workspaceId: "w" },
          key: String(row.object_key),
          sha256: String(after.object_sha256),
          kind: "short",
          revision: 2,
        })
      )?.summary,
    ).toContain("PLANTED-PROMPT");
  }, 30_000);

  it("unscrubbed: recorded quarantined with no pointer, no object created, raw never read", async () => {
    const { pg, db } = await setup();
    const store = createFsStore({ root: mkdtempSync(join(tmpdir(), "bch-")) });
    const keyring = await masterKeyring(
      parseMasterKeys(`k1:${"a".repeat(64)}`),
    );
    const m = manifest(false, [
      { seq: 0, start_offset: 0, sha256_8: "deadbeef" },
    ]); // chunk absent: reading it would throw
    await bobCostasHandler("long", {
      db,
      reader: { provider: "fs", read: async () => ({ manifest: m }) } as never,
      store,
      summarizer: extractiveSummarizer,
      directory: noDirectory,
      keyring,
    })(message, recorder);
    const row = (
      await pg.query<Record<string, unknown>>(
        `SELECT status, object_key, object_sha256, key_id FROM sessions.session_summaries`,
      )
    ).rows[0]!;
    expect(row).toEqual({
      status: "quarantined",
      object_key: null,
      object_sha256: null,
      key_id: null,
    });
    expect(
      await store.head(
        objectKey(
          "v1/ws=w/m=m/h=claude/d=2026/10/29/s=s1/summary/long.json.enc",
        ),
      ),
    ).toBeUndefined();
  }, 30_000);

  it("the pointer constraint refuses a ready row without a pointer", async () => {
    const { pg } = await setup();
    await expect(
      pg.query(`INSERT INTO sessions.session_summaries (org_id, workspace_id, harness, session_id, machine_id, kind, trace_id, revision, content_sha256, status)
                           VALUES ('o','w','claude','x','m','short','01a188e1-ef86-7b16-938a-e91b6b78643b',1,'${"e".repeat(64)}','ready')`),
    ).rejects.toThrow(/session_summaries_pointer/);
  }, 30_000);
});

describe("Bob Costas under org-derived key prefixes (PIPELINE_ORG_FROM_PREFIX)", () => {
  it("reads the chunks and writes the summary under the manifest's own <base>/<org> prefix", async () => {
    const { pg, db } = await setup();
    const store = createFsStore({ root: mkdtempSync(join(tmpdir(), "bch-")) });
    const prefixed = { ...loc, prefix: "96bulls/org_aws_proof_1" };
    const line = JSON.stringify({
      type: "user",
      message: { role: "user", content: "PLANTED-PROMPT tenant one" },
    });
    // Only the prefixed chunk exists, exactly where the ingest stores it.
    await store.put(
      rawChunkKey(prefixed, 0, 0, "abcdef12", "jsonl"),
      zstdCompressSync(Buffer.from(line + "\n")),
    );
    const m = manifest(true, [
      { seq: 0, start_offset: 0, sha256_8: "abcdef12" },
    ]);
    const keyring = await masterKeyring(
      parseMasterKeys(`k1:${"a".repeat(64)}`),
    );
    const msg = {
      payload: {
        manifestKey:
          "96bulls/org_aws_proof_1/v1/ws=w/m=m/h=claude/d=2026/10/29/s=s1/manifest.json",
      },
      ctx: { orgId: "org_aws_proof_1" },
    } as never;
    const handler = bobCostasHandler("short", {
      db,
      reader: { provider: "fs", read: async () => ({ manifest: m }) } as never,
      store,
      summarizer: extractiveSummarizer,
      directory: noDirectory,
      keyring,
    });
    // Before the fix this threw chunk_missing: the chunk was looked up at the unprefixed key.
    const outcome = await handler(msg, recorder).then(
      () => "ok",
      (e: { code?: string }) => e.code ?? String(e),
    );
    expect(outcome).toBe("ok");
    const row = (
      await pg.query<Record<string, unknown>>(
        `SELECT * FROM sessions.session_summaries WHERE org_id = 'org_aws_proof_1'`,
      )
    ).rows[0]!;
    expect(row.status).toBe("ready");
    expect(row.object_key).toBe(
      "96bulls/org_aws_proof_1/v1/ws=w/m=m/h=claude/d=2026/10/29/s=s1/summary/short.json.enc",
    );
    const rec = await readSummaryObject({
      store,
      keyring,
      ids: { orgId: "org_aws_proof_1", workspaceId: "w" },
      key: String(row.object_key),
      sha256: String(row.object_sha256),
      kind: "short",
      revision: 2,
    });
    expect(rec?.summary).toContain("PLANTED-PROMPT");
  }, 30_000);

  it("rebuilds a ready summary whose pointer is outside the manifest's current prefix (moved session)", async () => {
    const { pg, db } = await setup();
    const store = createFsStore({ root: mkdtempSync(join(tmpdir(), "bch-")) });
    const line = JSON.stringify({
      type: "user",
      message: { role: "user", content: "PLANTED-PROMPT moved" },
    });
    const prefixed = { ...loc, prefix: "96bulls/org_aws_proof_1" };
    for (const l of [loc, prefixed])
      await store.put(
        rawChunkKey(l, 0, 0, "abcdef12", "jsonl"),
        zstdCompressSync(Buffer.from(line + "\n")),
      );
    const m = manifest(true, [
      { seq: 0, start_offset: 0, sha256_8: "abcdef12" },
    ]);
    const keyring = await masterKeyring(
      parseMasterKeys(`k1:${"a".repeat(64)}`),
    );
    const deps = {
      db,
      reader: { provider: "fs", read: async () => ({ manifest: m }) } as never,
      store,
      summarizer: extractiveSummarizer,
      directory: noDirectory,
      keyring,
    };
    const at = (manifestKey: string) =>
      ({
        payload: { manifestKey },
        ctx: { orgId: "org_aws_proof_1" },
      }) as never;
    const unprefixed = "v1/ws=w/m=m/h=claude/d=2026/10/29/s=s1/manifest.json";
    await bobCostasHandler("short", deps)(at(unprefixed), recorder);
    // Same revision and content, now under the tenant prefix: not "current", rebuilt beside the new manifest.
    const moved = await bobCostasHandler("short", deps)(
      at(`96bulls/org_aws_proof_1/${unprefixed}`),
      recorder,
    );
    expect(moved).not.toEqual({ status: "skipped", reason: "summary_current" });
    const row = (
      await pg.query<Record<string, unknown>>(
        `SELECT object_key FROM sessions.session_summaries WHERE org_id = 'org_aws_proof_1'`,
      )
    ).rows[0]!;
    expect(row.object_key).toBe(
      "96bulls/org_aws_proof_1/v1/ws=w/m=m/h=claude/d=2026/10/29/s=s1/summary/short.json.enc",
    );
    // And a replay at the same place is current again.
    expect(
      await bobCostasHandler("short", deps)(
        at(`96bulls/org_aws_proof_1/${unprefixed}`),
        recorder,
      ),
    ).toEqual({ status: "skipped", reason: "summary_current" });
  }, 30_000);
});

describe("Bob Costas honours READER_MAX_RULESET only when it is set", () => {
  const sealed = (version: number) => ({
    ...manifest(true, [{ seq: 0, start_offset: 0, sha256_8: "abcdef12" }]),
    raw: { ...manifest(true, [{ seq: 0, start_offset: 0, sha256_8: "abcdef12" }]).raw, scrub: { ruleset: "relayhistory-scrub", version } },
  });
  async function run(m: unknown, readerMaxRuleset: number | undefined, chunkMetadata?: Record<string, string>) {
    const { pg, db } = await setup();
    const fs = createFsStore({ root: mkdtempSync(join(tmpdir(), "bch-")) });
    const line = JSON.stringify({ type: "user", message: { role: "user", content: "PLANTED-PROMPT fix the build" } });
    await fs.put(rawChunkKey(loc, 0, 0, "abcdef12", "jsonl"), zstdCompressSync(Buffer.from(line + "\n")), chunkMetadata ? { metadata: chunkMetadata } : {});
    const reads = { get: 0, getObject: 0 };
    const store = new Proxy(fs, {
      get(target, key) {
        if (key === "get" || key === "getObject") reads[key]++;
        const value = Reflect.get(target, key);
        return typeof value === "function" ? value.bind(target) : value;
      },
    });
    const keyring = await masterKeyring(parseMasterKeys(`k1:${"a".repeat(64)}`));
    const handler = bobCostasHandler("short", {
      db,
      reader: { provider: "fs", read: async () => ({ manifest: m }) } as never,
      store,
      summarizer: extractiveSummarizer,
      directory: noDirectory,
      keyring,
      ...(readerMaxRuleset === undefined ? {} : { readerMaxRuleset }),
    });
    const outcome = handler(message, recorder);
    const rows = async () => (await pg.query<Record<string, unknown>>(`SELECT status FROM sessions.session_summaries`)).rows;
    return { outcome, rows, reads };
  }

  it("unset: a marker newer than the default maximum is still read (legacy presence-only check)", async () => {
    const r = await run(sealed(9), undefined);
    await r.outcome;
    expect(await r.rows()).toEqual([{ status: "ready" }]);
    expect(r.reads).toEqual({ get: 1, getObject: 0 });
  }, 30_000);

  it("set: a manifest marker above the maximum is refused before any chunk GET", async () => {
    const r = await run(sealed(9), 8);
    await expect(r.outcome).rejects.toMatchObject({ code: "scrub_ruleset_unsupported", retryable: false });
    expect(r.reads).toEqual({ get: 0, getObject: 0 });
    expect(await r.rows()).toEqual([]);
  }, 30_000);

  it("set: a foreign ruleset name is refused", async () => {
    const r = await run(manifest(true, [{ seq: 0, start_offset: 0, sha256_8: "abcdef12" }]), 10);
    await expect(r.outcome).rejects.toMatchObject({ code: "scrub_ruleset_unsupported" });
    expect(r.reads).toEqual({ get: 0, getObject: 0 });
  }, 30_000);

  it("set: a chunk whose own metadata exceeds the maximum is refused on the same GET", async () => {
    const r = await run(sealed(9), 9, { "scrub-ruleset": "relayhistory-scrub", "scrub-version": "10" });
    await expect(r.outcome).rejects.toMatchObject({ code: "scrub_ruleset_unsupported" });
    expect(r.reads).toEqual({ get: 0, getObject: 1 });
    expect(await r.rows()).toEqual([]);
  }, 30_000);

  it("set: supported marker and chunk metadata are read through one getObject", async () => {
    const r = await run(sealed(9), 10, { "scrub-ruleset": "relayhistory-scrub", "scrub-version": "9" });
    await r.outcome;
    expect(await r.rows()).toEqual([{ status: "ready" }]);
    expect(r.reads).toEqual({ get: 0, getObject: 1 });
  }, 30_000);

  it("set: a historical v8 chunk without per-chunk metadata keeps its read contract", async () => {
    const r = await run(sealed(8), 8);
    await r.outcome;
    expect(await r.rows()).toEqual([{ status: "ready" }]);
    expect(r.reads).toEqual({ get: 0, getObject: 1 });
  }, 30_000);
});

describe("Bob Costas read deadline (summary-worker liveness incident 2026-11-28)", () => {
  it("an envelope session whose whole read passes the deadline: every delivery (first or a later queue attempt) retries with the summary, object and pointer untouched", async () => {
    const { pg, db } = await setup();
    const store = createFsStore({ root: mkdtempSync(join(tmpdir(), "bcd-")) });
    const env = (uid: string, text: string) => JSON.stringify({
      kind: "session_event", origin_id: "o1", record_id: uid, revision: "1", operation: "upsert",
      received_at: "2026-11-16T00:00:00Z", payload: { kind: "text", role: "user", text, ts_ms: 1_763_251_200_000 },
    });
    const chunks = Array.from({ length: 6 }, (_, i) => ({ seq: i, start_offset: i * 100, sha256_8: `abcd00${i}0` }));
    for (const c of chunks) await store.put(rawChunkKey(loc, c.seq, c.start_offset, c.sha256_8, "jsonl"), zstdCompressSync(Buffer.from(env(`r${c.seq}`, `prompt ${c.seq}`) + "\n")));
    const keyring = await masterKeyring(parseMasterKeys(`k1:${"a".repeat(64)}`));
    const deps = { db, store, summarizer: extractiveSummarizer, directory: noDirectory, keyring };
    const first = manifest(true, chunks.slice(0, 1));
    await bobCostasHandler("long", { ...deps, reader: { provider: "fs", read: async () => ({ manifest: first }) } as never })(message, recorder);
    expect((await pg.query<{ status: string }>(`SELECT status FROM sessions.session_summaries`)).rows[0]!.status).toBe("ready");
    // Revision 3: six chunks of delivery envelopes (read WHOLE even with sampling on), and a clock that runs
    // 20 s per reading, so the 10 s deadline passes after the first chunk.
    const next = { ...manifest(true, chunks), revision: 3 };
    const slowClock = () => { let t = Date.parse("2026-11-28T12:00:00Z"); return () => new Date((t += 20_000)); };
    const run = (attempt: number) => (bobCostasHandler("long", {
      ...deps, reader: { provider: "fs", read: async () => ({ manifest: next }) } as never,
      inputCaps: { sampling: true, maxChunks: 2, maxInputBytes: 1 << 20, maxChunkBytes: 1 << 20 },
      readDeadlineMs: 10_000, now: slowClock(),
    }) as (m: unknown, r: unknown, a?: number) => Promise<unknown>)(message, recorder, attempt);
    await expect(run(1)).rejects.toMatchObject({ code: "summary_read_deadline", retryable: true });
    expect((await pg.query<{ status: string }>(`SELECT status FROM sessions.session_summaries`)).rows[0]!.status).toBe("ready");
    const before = (await pg.query<Record<string, unknown>>(`SELECT status, object_key, object_sha256, revision FROM sessions.session_summaries`)).rows[0]!;
    // A non-first queue attempt (an unrelated earlier retry counts too) is still a retryable timeout: nothing is cleared.
    await expect(run(3)).rejects.toMatchObject({ code: "summary_read_deadline", retryable: true });
    const after = (await pg.query<Record<string, unknown>>(`SELECT status, object_key, object_sha256, revision FROM sessions.session_summaries`)).rows[0]!;
    expect(after).toEqual(before);
    expect(after).toMatchObject({ status: "ready" });
    expect(Number(after.revision)).toBe(2);
  }, 30_000);
});

describe("the manifest read is cancelled at the deadline and re-checked after it resolves (review HOLD f9244b25)", () => {
  it("a stalled manifest body is cancelled (its signal aborts), and a null that lands after the deadline is a retryable timeout, not manifest_missing", async () => {
    const { pg, db } = await setup();
    const store = createFsStore({ root: mkdtempSync(join(tmpdir(), "bcm2-")) });
    const keyring = await masterKeyring(parseMasterKeys(`k1:${"a".repeat(64)}`));
    const signals: AbortSignal[] = [];
    const stalled = { provider: "fs", read: (_k: string, o?: { signal?: AbortSignal }) => { signals.push(o!.signal!); return new Promise(() => undefined); } } as never;
    const clock = () => { let n = 0; const t0 = Date.parse("2026-12-07T00:00:00Z"); return () => new Date(t0 + (n++ === 0 ? 0 : 10_001)); };
    await expect((bobCostasHandler("long", { db, store, summarizer: extractiveSummarizer, directory: noDirectory, keyring, reader: stalled,
      readDeadlineMs: 10_000, now: clock() }) as (m: unknown, r: unknown, a?: number) => Promise<unknown>)(message, recorder, 3))
      .rejects.toMatchObject({ code: "summary_read_deadline", retryable: true });
    expect(signals).toHaveLength(1);
    expect(signals[0]!.aborted).toBe(true);
    // A read that resolves null after deadlineAt (the clock moved past it while the GET ran).
    let t = Date.parse("2026-12-07T00:00:00Z");
    const lateNull = { provider: "fs", read: async () => { t += 10_001; return null; } } as never;
    await expect((bobCostasHandler("long", { db, store, summarizer: extractiveSummarizer, directory: noDirectory, keyring, reader: lateNull,
      readDeadlineMs: 10_000, now: () => new Date(t) }) as (m: unknown, r: unknown, a?: number) => Promise<unknown>)(message, recorder, 1))
      .rejects.toMatchObject({ code: "summary_read_deadline", retryable: true });
    expect((await pg.query(`SELECT 1 FROM sessions.session_summaries`)).rows).toHaveLength(0);
  });
});

describe("the manifest GET is bounded by the read deadline (review HOLD b61a4812e)", () => {
  it("a stalled manifest read spends the one read budget: it fails as a retryable summary_read_deadline (controlled clock)", async () => {
    const { pg, db } = await setup();
    const store = createFsStore({ root: mkdtempSync(join(tmpdir(), "bcm-")) });
    const keyring = await masterKeyring(parseMasterKeys(`k1:${"a".repeat(64)}`));
    const stalled = { provider: "fs", read: () => new Promise(() => undefined) } as never;
    // The budget starts when the delivery starts (t0 + 10 s); the clock then reads past it, so the bounded
    // manifest GET rejects at once instead of waiting on a real timer.
    const clock = () => { let n = 0; const t0 = Date.parse("2026-12-07T00:00:00Z"); return () => new Date(t0 + (n++ === 0 ? 0 : 10_001)); };
    const run = (attempt: number) => (bobCostasHandler("long", {
      db, store, summarizer: extractiveSummarizer, directory: noDirectory, keyring, reader: stalled, readDeadlineMs: 10_000, now: clock(),
    }) as (m: unknown, r: unknown, a?: number) => Promise<unknown>)(message, recorder, attempt);
    for (const attempt of [1, 4])
      await expect(run(attempt)).rejects.toMatchObject({ code: "summary_read_deadline", retryable: true });
    expect((await pg.query(`SELECT 1 FROM sessions.session_summaries`)).rows).toHaveLength(0);
  });
});

describe("BOB_COSTAS_SHARED_READ: one session read builds both summary kinds (docs/design/summary-shared-read.md)", () => {
  const LONG_KEY = "v1/ws=w/m=m/h=claude/d=2026/10/29/s=s1/summary/long.json.enc";
  const SHORT_KEY = "v1/ws=w/m=m/h=claude/d=2026/10/29/s=s1/summary/short.json.enc";
  type Kind = "short" | "long";

  /**
   * A session of one scrubbed chunk, a store that counts chunk GETs (summary object reads are not counted), a
   * summarizer that records every call, and a recording directory. `handler(kind, extra)` builds a delivery.
   */
  async function fixture(opts: { scrubbed?: boolean; chunk?: string } = {}) {
    const { pg, db } = await setup();
    const fs = createFsStore({ root: mkdtempSync(join(tmpdir(), "bcs-")) });
    const chunkKey = rawChunkKey(loc, 0, 0, "abcdef12", "jsonl");
    const text = opts.chunk ?? JSON.stringify({ type: "user", message: { role: "user", content: "PLANTED-PROMPT fix the build" } }) + "\n";
    await fs.put(chunkKey, zstdCompressSync(Buffer.from(text)));
    const reads = { chunks: 0 };
    let onPut: ((key: string) => void) | null = null;
    const store = new Proxy(fs, {
      get(target, key) {
        const value = Reflect.get(target, key);
        if (key === "get" || key === "getObject")
          return (k: unknown, ...rest: unknown[]) => {
            if (String(k) === String(chunkKey)) reads.chunks++;
            return (value as (...a: unknown[]) => unknown).call(target, k, ...rest);
          };
        if (key === "put")
          return (k: unknown, ...rest: unknown[]) => {
            onPut?.(String(k));
            return (value as (...a: unknown[]) => unknown).call(target, k, ...rest);
          };
        return typeof value === "function" ? value.bind(target) : value;
      },
    }) as typeof fs;
    const keyring = await masterKeyring(parseMasterKeys(`k1:${"a".repeat(64)}`));
    const calls: { kind: Kind; ctx: SummaryContext | undefined }[] = [];
    let beforeSummarize: ((kind: Kind) => Promise<void> | void) | null = null;
    const summarizer = {
      id: extractiveSummarizer.id,
      summarize: async (kind: Kind, d: never, ctx?: SummaryContext) => {
        calls.push({ kind, ctx });
        await beforeSummarize?.(kind);
        return extractiveSummarizer.summarize(kind, d, ctx);
      },
    };
    const writes: unknown[] = [];
    const clears: unknown[] = [];
    const directory = {
      writes,
      clears,
      write: async (input: unknown) => { writes.push(input); return { written: true }; },
      clear: async (k: unknown) => { clears.push(k); return true; },
    };
    const m = manifest(opts.scrubbed ?? true, [{ seq: 0, start_offset: 0, sha256_8: "abcdef12" }]);
    const handler = (kind: Kind, extra: Record<string, unknown> = {}, at: unknown = m) =>
      bobCostasHandler(kind, {
        db, store, summarizer, directory, keyring, regen: null,
        reader: { provider: "fs", read: async () => ({ manifest: at }) } as never,
        ...extra,
      } as never);
    const rows = async () =>
      (await pg.query<Record<string, unknown>>(
        `SELECT kind, status, revision, content_sha256, key_id, object_key, object_sha256 FROM sessions.session_summaries WHERE session_id = 's1' ORDER BY kind`,
      )).rows;
    const row = async (kind: Kind) => (await rows()).find((r) => r.kind === kind);
    const open = async (kind: Kind) => {
      const r = (await row(kind))!;
      return readSummaryObject({
        store: fs, keyring, ids: { orgId: "o", workspaceId: "w" },
        key: String(r.object_key), sha256: String(r.object_sha256), kind, revision: Number(r.revision),
      });
    };
    return {
      pg, db, store, fs, keyring, m, reads, calls, directory, handler, rows, row, open,
      setBeforeSummarize: (f: typeof beforeSummarize) => { beforeSummarize = f; },
      setOnPut: (f: typeof onPut) => { onPut = f; },
    };
  }

  const on = { sharedRead: true };

  it("reads the flag like BOB_COSTAS_INPUT_SAMPLING (malformed is off) and bounds its tuning", async () => {
    const { sharedReadFromEnv, sharedReadMinRemainingMs, leaseBudgetMs } = await import("../handler.ts");
    for (const v of [undefined, "", "off", "no", "nope", "0", "yes"]) expect(sharedReadFromEnv({ BOB_COSTAS_SHARED_READ: v })).toBe(false);
    for (const v of ["on", "ON", " on ", "true", "1"]) expect(sharedReadFromEnv({ BOB_COSTAS_SHARED_READ: v })).toBe(true);
    expect(sharedReadMinRemainingMs({}, {})).toBe(60_000);
    expect(sharedReadMinRemainingMs({}, { BOB_COSTAS_SHARED_READ_MIN_REMAINING_MS: "90000" })).toBe(90_000);
    for (const v of ["", "abc", "-5", "999", "600001", "1e5"])
      expect(sharedReadMinRemainingMs({}, { BOB_COSTAS_SHARED_READ_MIN_REMAINING_MS: v })).toBe(60_000);
    expect(sharedReadMinRemainingMs({ sharedReadMinRemainingMs: 5 }, {})).toBe(5);
    // The lease budget is WORKER_LEASE_SECONDS read as the worker reads it.
    expect(leaseBudgetMs({}, {})).toBe(300_000);
    expect(leaseBudgetMs({}, { WORKER_LEASE_SECONDS: "120" })).toBe(120_000);
    expect(leaseBudgetMs({}, { WORKER_LEASE_SECONDS: "x" })).toBe(300_000);
  });

  it("flag off (explicit or from the environment): each kind reads the session itself; no sibling is built", async () => {
    for (const extra of [{ sharedRead: false }, {}]) {
      const prior = process.env.BOB_COSTAS_SHARED_READ;
      process.env.BOB_COSTAS_SHARED_READ = "nope";
      try {
        const f = await fixture();
        expect(await f.handler("short", extra)(message, recorder)).toBeUndefined();
        expect(f.reads.chunks).toBe(1);
        expect(f.calls.map((c) => c.kind)).toEqual(["short"]);
        expect((await f.rows()).map((r) => r.kind)).toEqual(["short"]);
        expect(await f.handler("long", extra)(message, recorder)).toBeUndefined();
        expect(f.reads.chunks).toBe(2);
        expect(f.calls.map((c) => c.kind)).toEqual(["short", "long"]);
        expect((await f.rows()).map((r) => [r.kind, r.status])).toEqual([["long", "ready"], ["short", "ready"]]);
      } finally {
        if (prior === undefined) delete process.env.BOB_COSTAS_SHARED_READ;
        else process.env.BOB_COSTAS_SHARED_READ = prior;
      }
    }
  }, 30_000);

  it("flag on: one chunk read publishes both kinds; the later sibling delivery skips summary_current with no chunk GET", async () => {
    for (const first of ["short", "long"] as const) {
      const second = first === "short" ? "long" : "short";
      const f = await fixture();
      expect(await f.handler(first, on)(message, recorder)).toBeUndefined();
      expect(f.reads.chunks).toBe(1);
      // The sibling goes through the same summarizer with the same ids-only context (budgets apply unchanged).
      expect(f.calls.map((c) => c.kind)).toEqual([first, second]);
      expect(f.calls[1]!.ctx).toEqual(f.calls[0]!.ctx);
      expect(f.calls[0]!.ctx).toEqual({ orgId: "o", sessionKey: JSON.stringify(["w", "claude", "s1"]), traceId: f.m.trace_id });
      const rows = await f.rows();
      expect(rows.map((r) => [r.kind, r.status, Number(r.revision), r.content_sha256, r.key_id, r.object_key])).toEqual([
        ["long", "ready", 2, f.m.raw.content_sha256, "hkdf1:k1", LONG_KEY],
        ["short", "ready", 2, f.m.raw.content_sha256, "hkdf1:k1", SHORT_KEY],
      ]);
      for (const kind of ["short", "long"] as const) {
        const rec = await f.open(kind);
        expect(rec).toMatchObject({ kind, status: "ready", revision: 2, source_content_sha256: f.m.raw.content_sha256 });
        expect(rec?.summary).toContain("PLANTED-PROMPT");
      }
      // The short projection is written once, by whichever delivery published short.
      expect(f.directory.writes).toHaveLength(1);
      const before = await f.rows();
      expect(await f.handler(second, on)(message, recorder)).toEqual({ status: "skipped", reason: "summary_current" });
      expect(f.reads.chunks).toBe(1);
      expect(f.calls).toHaveLength(2);
      expect(await f.rows()).toEqual(before);
    }
  }, 30_000);

  it("the short directory projection of a short sibling is exactly a short delivery's", async () => {
    const now = () => new Date("2026-12-08T08:00:00.000Z");
    const direct = await fixture();
    await direct.handler("short", { now })(message, recorder);
    const shared = await fixture();
    await shared.handler("long", { ...on, now })(message, recorder);
    expect(shared.directory.writes).toHaveLength(1);
    expect(shared.directory.writes).toEqual(direct.directory.writes);
    expect(shared.directory.writes[0]).toMatchObject({
      orgId: "o", workspaceId: "w", harness: "claude", sessionId: "s1", source: directorySource("extractive/v1"),
    });
    expect(String((shared.directory.writes[0] as { summary: string }).summary)).toContain("PLANTED-PROMPT");
    expect(shared.directory.clears).toEqual(direct.directory.clears);
    // ...and the sibling's later short delivery reconciles the projection from the published object, as for any current row.
    expect(await shared.handler("short", { ...on, now })(message, recorder)).toEqual({ status: "skipped", reason: "summary_current" });
    expect(shared.directory.writes).toHaveLength(2);
    expect(shared.directory.writes[1]).toEqual(shared.directory.writes[0]);
    expect(shared.reads.chunks).toBe(1);
  }, 30_000);

  it("sibling skipped when it is already current: no rebuild, no model call", async () => {
    const f = await fixture();
    await f.handler("long")(message, recorder);
    const long = await f.row("long");
    await f.handler("short", on)(message, recorder);
    expect(f.calls.map((c) => c.kind)).toEqual(["long", "short"]);
    expect(await f.row("long")).toEqual(long);
  }, 30_000);

  it("sibling skipped when its row holds a newer revision", async () => {
    const f = await fixture();
    const m3 = { ...f.m, revision: 3, raw: { ...f.m.raw, content_sha256: "3".repeat(64) } };
    await f.handler("long", {}, m3)(message, recorder);
    const long = await f.row("long");
    expect(Number(long!.revision)).toBe(3);
    await f.handler("short", on)(message, recorder);
    expect(f.calls.map((c) => c.kind)).toEqual(["long", "short"]);
    expect(await f.row("long")).toEqual(long);
  }, 30_000);

  it("sibling skipped with any regeneration flag set (bobCostasRegenFromEnv non-null), even audit alone", async () => {
    const { regenSettings } = await import("../../summary-regen/settings.ts");
    const f = await fixture();
    await f.handler("short", { ...on, regen: { settings: regenSettings({ SUMMARY_REGEN_AUDIT_ENABLED: "true" }), configHash: "" } })(message, recorder);
    expect(f.calls.map((c) => c.kind)).toEqual(["short"]);
    expect((await f.rows()).map((r) => r.kind)).toEqual(["short"]);
  }, 30_000);

  it("sibling skipped when less than BOB_COSTAS_SHARED_READ_MIN_REMAINING_MS of the lease budget is left", async () => {
    for (const [elapsed, built] of [[50_000, false], [30_000, true]] as const) {
      const f = await fixture();
      // The delivery starts at t0 (its first clock reading); every later reading is `elapsed` on.
      let first = true;
      const t0 = Date.parse("2026-12-08T08:00:00.000Z");
      const now = () => { const t = first ? t0 : t0 + elapsed; first = false; return new Date(t); };
      await f.handler("short", { ...on, now, leaseMs: 100_000, sharedReadMinRemainingMs: 60_000 })(message, recorder);
      expect(f.calls.map((c) => c.kind)).toEqual(built ? ["short", "long"] : ["short"]);
      expect((await f.rows()).map((r) => r.kind)).toEqual(built ? ["long", "short"] : ["short"]);
    }
  }, 30_000);

  it("sibling skipped for a non-digest outcome (quarantined, empty): each delivery decides its own", async () => {
    const quarantined = await fixture({ scrubbed: false });
    await quarantined.handler("short", on)(message, recorder);
    expect((await quarantined.rows()).map((r) => [r.kind, r.status])).toEqual([["short", "quarantined"]]);
    expect(quarantined.calls).toEqual([]);
    const empty = await fixture({ chunk: "\n" });
    await empty.handler("long", on)(message, recorder);
    expect((await empty.rows()).map((r) => [r.kind, r.status])).toEqual([["long", "empty"]]);
    expect(empty.calls).toEqual([]);
  }, 30_000);

  it("a sibling failure (model call or publish) leaves the delivery's result unchanged; the sibling delivery then succeeds alone", async () => {
    for (const fail of ["summarize", "publish"] as const) {
      const f = await fixture();
      let armed = true;
      if (fail === "summarize")
        f.setBeforeSummarize((kind) => { if (armed && kind === "long") throw new Error("PLANTED-ERROR-TEXT sibling model"); });
      else
        f.setOnPut((key) => { if (armed && key === LONG_KEY) throw new Error("PLANTED-ERROR-TEXT sibling put"); });
      expect(await f.handler("short", on)(message, recorder)).toBeUndefined();
      expect((await f.rows()).map((r) => [r.kind, r.status])).toEqual([["short", "ready"]]);
      expect((await f.open("short"))?.summary).toContain("PLANTED-PROMPT");
      expect(f.directory.writes).toHaveLength(1);
      armed = false;
      expect(await f.handler("long", on)(message, recorder)).toBeUndefined();
      expect(f.reads.chunks).toBe(2);
      expect((await f.rows()).map((r) => [r.kind, r.status])).toEqual([["long", "ready"], ["short", "ready"]]);
      expect((await f.open("long"))?.summary).toContain("PLANTED-PROMPT");
    }
  }, 30_000);

  it("a concurrent sibling delivery that publishes first leaves one consistent, current row", async () => {
    const f = await fixture();
    let raced = false;
    // While the shared build is summarising long, a long delivery on another replica runs to completion.
    f.setBeforeSummarize(async (kind) => {
      if (kind !== "long" || raced) return;
      raced = true;
      expect(await f.handler("long")(message, recorder)).toBeUndefined();
    });
    expect(await f.handler("short", on)(message, recorder)).toBeUndefined();
    expect(raced).toBe(true);
    const rows = await f.rows();
    expect(rows.map((r) => [r.kind, r.status, Number(r.revision), r.key_id, r.object_key])).toEqual([
      ["long", "ready", 2, "hkdf1:k1", LONG_KEY],
      ["short", "ready", 2, "hkdf1:k1", SHORT_KEY],
    ]);
    // The pointer names the object actually stored (readSummaryObject authenticates its SHA-256).
    expect((await f.open("long"))?.summary).toContain("PLANTED-PROMPT");
    expect(await f.handler("long", on)(message, recorder)).toEqual({ status: "skipped", reason: "summary_current" });
    expect(f.reads.chunks).toBe(2);
  }, 30_000);
});
