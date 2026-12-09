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
import { captureLogs } from "../../shared/__tests__/golden.ts";
import { latencyDigestWorkspacesFromEnv } from "../../shared/latency-digest.ts";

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

describe("one completion per summary: an object of another completion is never reused (flag-off reuse fix)", () => {
  const SHORT_KEY = "v1/ws=w/m=m/h=claude/d=2026/10/29/s=s1/summary/short.json.enc";
  const ALPHA = { text: "ALPHA summary of the session", tokens: 11 };
  const BETA = { text: "BETA summary of the session", tokens: 29 };
  type Completion = typeof ALPHA;

  async function fixture() {
    const { pg, db: base } = await setup();
    let failUpsert = false;
    const q = async (text: string, params?: unknown[]) => {
      if (failUpsert && text.trimStart().startsWith("INSERT INTO sessions.session_summaries")) {
        failUpsert = false;
        throw new Error("PLANTED upsert failure: the pointer never commits");
      }
      return (base as { query: (t: string, p?: unknown[]) => Promise<unknown> }).query(text, params);
    };
    const db = { query: q, pool: { connect: async () => ({ query: q, release() {} }) }, end: async () => {} } as never;
    const fs = createFsStore({ root: mkdtempSync(join(tmpdir(), "bcr-")) });
    const line = JSON.stringify({ type: "user", message: { role: "user", content: "PLANTED-PROMPT fix the build" } });
    await fs.put(rawChunkKey(loc, 0, 0, "abcdef12", "jsonl"), zstdCompressSync(Buffer.from(line + "\n")));
    const puts: string[] = [];
    const store = new Proxy(fs, {
      get(target, key) {
        const value = Reflect.get(target, key);
        if (key === "put")
          return (k: unknown, ...rest: unknown[]) => {
            puts.push(String(k));
            return (value as (...a: unknown[]) => unknown).call(target, k, ...rest);
          };
        return typeof value === "function" ? value.bind(target) : value;
      },
    }) as typeof fs;
    const keyring = await masterKeyring(parseMasterKeys(`k1:${"a".repeat(64)}`));
    const writes: { summary: string }[] = [];
    const directory = {
      write: async (input: { summary: string }) => { writes.push(input); return { written: true }; },
      clear: async () => true,
    };
    const m = manifest(true, [{ seq: 0, start_offset: 0, sha256_8: "abcdef12" }]);
    /** A short delivery whose summarizer returns `c` (null: the extractive summary), after `before` if given. */
    const deliver = (c: Completion | null, before?: () => Promise<void>, revision = 2) =>
      bobCostasHandler("short", {
        db, store, keyring, directory: directory as never, regen: null,
        reader: { provider: "fs", read: async () => ({
          manifest: revision === 2 ? m : { ...m, revision, raw: { ...m.raw, content_sha256: String(revision).repeat(64) } },
        }) } as never,
        summarizer: {
          id: "test",
          summarize: async (kind: "short" | "long", d: never, ctx?: SummaryContext) => {
            await before?.();
            return c ? { text: c.text, modelId: "gpt-test-mini", tokensIn: c.tokens, tokensOut: c.tokens } : extractiveSummarizer.summarize(kind, d, ctx);
          },
        },
      })(message, recorder);
    /** The published state: the object's text, the row's tokens and object hash, and the last directory text. */
    const state = async () => {
      const row = (await pg.query<Record<string, unknown>>(`SELECT status, revision, tokens_in, tokens_out, object_key, object_sha256 FROM sessions.session_summaries WHERE session_id = 's1'`)).rows[0]!;
      const rec = await readSummaryObject({
        store: fs, keyring, ids: { orgId: "o", workspaceId: "w" }, key: String(row.object_key), sha256: String(row.object_sha256), kind: "short", revision: Number(row.revision),
      });
      return { status: row.status, revision: Number(row.revision), object: rec?.summary, tokensIn: Number(row.tokens_in), tokensOut: Number(row.tokens_out), directory: writes.at(-1)?.summary, sha: row.object_sha256 };
    };
    return { deliver, state, puts, writes, failNextUpsert: () => { failUpsert = true; } };
  }
  const one = (c: Completion) => ({ object: c.text, tokensIn: c.tokens, tokensOut: c.tokens, directory: c.text });

  it("a retry after the object landed but the pointer never committed publishes the retry's completion everywhere", async () => {
    const f = await fixture();
    f.failNextUpsert();
    await expect(f.deliver(ALPHA)).rejects.toThrow(/PLANTED upsert failure/);
    expect(f.puts.filter((k) => k === SHORT_KEY)).toHaveLength(1); // the orphan: Alpha's object, no pointer
    expect(f.writes).toHaveLength(0);
    expect(await f.deliver(BETA)).toBeUndefined();
    expect(await f.state()).toMatchObject({ status: "ready", ...one(BETA) });
    expect(f.puts.filter((k) => k === SHORT_KEY)).toHaveLength(2);
  }, 30_000);

  it("two deliveries of the same kind with different completions end consistent: the committed winner is kept, the later one writes nothing", async () => {
    const f = await fixture();
    let raced = false;
    // Delivery 1 (Alpha) read its pointer row; while it summarises, a duplicate delivery (Beta) publishes in full.
    const first = f.deliver(ALPHA, async () => {
      if (raced) return;
      raced = true;
      expect(await f.deliver(BETA)).toBeUndefined();
      expect(await f.state()).toMatchObject(one(BETA));
    });
    expect(await first).toEqual({ status: "skipped", reason: "summary_current" });
    expect(raced).toBe(true);
    expect(await f.state()).toMatchObject({ status: "ready", ...one(BETA) });
    expect(f.puts.filter((k) => k === SHORT_KEY)).toHaveLength(1);
    expect(f.writes.map((w) => w.summary)).toEqual([BETA.text]);
  }, 30_000);

  it("a committed same-revision winner is never replaced, even when the later delivery's upsert would fail: Beta stays readable and the next delivery skips (lander HOLD 8838284a)", async () => {
    const f = await fixture();
    let raced = false;
    // Alpha starts before any pointer exists; Beta then commits the same revision; Alpha's upsert is set to fail.
    const first = f.deliver(ALPHA, async () => {
      if (raced) return;
      raced = true;
      expect(await f.deliver(BETA)).toBeUndefined();
      f.failNextUpsert();
    });
    expect(await first).toEqual({ status: "skipped", reason: "summary_current" });
    expect(f.puts.filter((k) => k === SHORT_KEY)).toHaveLength(1);
    expect(await f.state()).toMatchObject({ status: "ready", ...one(BETA) });
    // The next short delivery reads Beta's object (no summary_object_integrity) and skips.
    expect(await f.deliver(ALPHA)).toEqual({ status: "skipped", reason: "summary_current" });
    expect(await f.state()).toMatchObject(one(BETA));
  }, 30_000);

  it("an orphan under a pointer for another revision is still replaced: the retry's completion everywhere", async () => {
    const f = await fixture();
    expect(await f.deliver(ALPHA, undefined, 1)).toBeUndefined();
    expect(await f.state()).toMatchObject({ revision: 1, ...one(ALPHA) });
    // Revision 2: the object lands, the pointer never commits (it still names revision 1's bytes).
    f.failNextUpsert();
    await expect(f.deliver(ALPHA)).rejects.toThrow(/PLANTED upsert failure/);
    expect(await f.deliver(BETA)).toBeUndefined();
    expect(await f.state()).toMatchObject({ status: "ready", revision: 2, ...one(BETA) });
    expect(f.puts.filter((k) => k === SHORT_KEY)).toHaveLength(3);
  }, 30_000);

  it("a newer revision still replaces the published object, as before", async () => {
    const f = await fixture();
    expect(await f.deliver(ALPHA)).toBeUndefined();
    expect(await f.deliver(BETA, undefined, 3)).toBeUndefined();
    expect(await f.state()).toMatchObject({ status: "ready", revision: 3, ...one(BETA) });
    expect(f.puts.filter((k) => k === SHORT_KEY)).toHaveLength(2);
  }, 30_000);

  it("an identical-completion replay (the deterministic extractive summary) still reuses the stored object: no second PUT", async () => {
    const f = await fixture();
    f.failNextUpsert();
    await expect(f.deliver(null)).rejects.toThrow(/PLANTED upsert failure/);
    expect(f.puts.filter((k) => k === SHORT_KEY)).toHaveLength(1);
    expect(await f.deliver(null)).toBeUndefined();
    expect(f.puts.filter((k) => k === SHORT_KEY)).toHaveLength(1);
    const s = await f.state();
    expect(s.status).toBe("ready");
    expect(s.object).toContain("PLANTED-PROMPT");
    expect(s.directory).toBe(s.object);
  }, 30_000);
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
    const { pg, db: base } = await setup();
    // Every query (pool client or not) is recorded and can be held or can move a test clock first.
    const queries: { text: string; params: unknown[] }[] = [];
    let onQuery: ((text: string, params: unknown[]) => Promise<void> | void) | null = null;
    // Gates on a statement being issued: a sibling's abandoned transaction sends its ROLLBACK without being
    // awaited, and may do so after the delivery itself has returned (it settles at the floor whatever the sibling).
    const waiters: { test: (q: { text: string }, i: number) => boolean; done: (i: number) => void }[] = [];
    const q = async (text: string, params?: unknown[]) => {
      const index = queries.push({ text, params: params ?? [] }) - 1;
      for (const w of [...waiters]) if (w.test(queries[index]!, index)) { waiters.splice(waiters.indexOf(w), 1); w.done(index); }
      await onQuery?.(text, params ?? []);
      return (base as { query: (t: string, p?: unknown[]) => Promise<unknown> }).query(text, params);
    };
    const db = { query: q, pool: { connect: async () => ({ query: q, release() {} }) }, end: async () => {} } as never;
    const fs = createFsStore({ root: mkdtempSync(join(tmpdir(), "bcs-")) });
    const chunkKey = rawChunkKey(loc, 0, 0, "abcdef12", "jsonl");
    const text = opts.chunk ?? JSON.stringify({ type: "user", message: { role: "user", content: "PLANTED-PROMPT fix the build" } }) + "\n";
    await fs.put(chunkKey, zstdCompressSync(Buffer.from(text)));
    const reads = { chunks: 0 };
    let onPut: ((key: string, opts?: Record<string, unknown>) => Promise<void> | void) | null = null;
    // A backend that commits a PUT whatever its abort signal says (S3 may have committed the bytes already).
    let ignoreSignal = false;
    const heads: string[] = [];
    let onHead: ((key: string, opts?: { signal?: AbortSignal }) => Promise<void> | void) | null = null;
    const store = new Proxy(fs, {
      get(target, key) {
        const value = Reflect.get(target, key);
        if (key === "get" || key === "getObject")
          return (k: unknown, ...rest: unknown[]) => {
            if (String(k) === String(chunkKey)) reads.chunks++;
            return (value as (...a: unknown[]) => unknown).call(target, k, ...rest);
          };
        if (key === "put")
          return async (k: unknown, body: unknown, opts?: Record<string, unknown>) => {
            await onPut?.(String(k), opts);
            const sent = ignoreSignal && opts ? { ...opts, signal: undefined } : opts;
            return (value as (...a: unknown[]) => unknown).call(target, k, body, sent);
          };
        if (key === "head")
          return async (k: unknown, ...rest: unknown[]) => {
            heads.push(String(k));
            await onHead?.(String(k), rest[0] as { signal?: AbortSignal } | undefined);
            return (value as (...a: unknown[]) => unknown).call(target, k, ...rest);
          };
        return typeof value === "function" ? value.bind(target) : value;
      },
    }) as typeof fs;
    const keyring = await masterKeyring(parseMasterKeys(`k1:${"a".repeat(64)}`));
    const calls: { kind: Kind; ctx: SummaryContext | undefined }[] = [];
    let beforeSummarize: ((kind: Kind, n: number) => Promise<void> | void) | null = null;
    // Scripted completions by call number (0-based), so racing builds can differ; extractive otherwise.
    let output: ((kind: Kind, n: number) => { text: string; tokens: number } | null) | null = null;
    const summarizer = {
      id: extractiveSummarizer.id,
      summarize: async (kind: Kind, d: never, ctx?: SummaryContext) => {
        const n = calls.push({ kind, ctx }) - 1;
        await beforeSummarize?.(kind, n);
        const scripted = output?.(kind, n);
        if (scripted)
          return { text: scripted.text, modelId: "extractive/v1", tokensIn: scripted.tokens, tokensOut: scripted.tokens };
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
        `SELECT kind, status, revision, content_sha256, key_id, object_key, object_sha256, tokens_in, tokens_out
           FROM sessions.session_summaries WHERE session_id = 's1' ORDER BY kind`,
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
      pg, db, store, fs, keyring, m, reads, calls, directory, handler, rows, row, open, queries,
      setBeforeSummarize: (f: typeof beforeSummarize) => { beforeSummarize = f; },
      setOnPut: (f: typeof onPut) => { onPut = f; },
      setOutput: (f: typeof output) => { output = f; },
      setOnQuery: (f: typeof onQuery) => { onQuery = f; },
      /** The index of the first statement from `from` on that matches; fails (never sleeps) after `ms`. */
      waitForQuery: (match: (q: { text: string }) => boolean, from: number, ms = 10_000) =>
        new Promise<number>((resolve, reject) => {
          const test = (x: { text: string }, i: number) => i >= from && match(x);
          const found = queries.findIndex(test);
          if (found >= 0) return resolve(found);
          const timer = setTimeout(() => reject(new Error("statement never issued")), ms);
          waiters.push({ test, done: (i) => { clearTimeout(timer); resolve(i); } });
        }),
      setIgnoreSignal: (v: boolean) => { ignoreSignal = v; },
      setOnHead: (f: typeof onHead) => { onHead = f; },
      heads,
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

  describe("summary first ready: end-to-end summary latency from logs (code-only telemetry)", () => {
    const READY = "2026-12-08T08:00:00.000Z";
    const UPLOADED = "2026-12-08T07:59:18.000Z";
    const now = () => new Date(READY);
    const SESSION_UUID = "01a188e1-ef86-7892-9389-39149894eeec";
    const withUuid = { payload: { manifestKey: "k" }, ctx: { orgId: "o", session_uuid: SESSION_UUID } } as never;
    const firstReady = (lines: Record<string, unknown>[]) => lines.filter((l) => l.message === "summary first ready");
    const FIELDS = ["level", "service", "deployment", "deployment_id", "message", "stage", "kind", "summary_path", "revision",
      "upload_ts_source", "upload_ts_ms", "age_ms", "ready_ts_ms"];
    /** Numbers, codes and enums only: none of the fixture's ids, keys or content, whatever field might carry them. */
    function expectNoIds(line: Record<string, unknown>, m: { trace_id: string }) {
      expect(FIELDS).toEqual(expect.arrayContaining(Object.keys(line)));
      const ids = ["o", "w", "m", "claude", "s1", "k", m.trace_id, SESSION_UUID, LONG_KEY, SHORT_KEY, "hkdf1:k1"];
      for (const value of Object.values(line)) if (typeof value === "string") expect(ids).not.toContain(value);
      const text = JSON.stringify(line);
      for (const id of [m.trace_id, SESSION_UUID, "claude", "s1", "ws=w", "PLANTED-PROMPT"]) expect(text).not.toContain(id);
    }

    it("a first dedicated publish logs exactly one line, age_ms from the manifest's updated_at; a summary_current skip and a same-revision re-publish log none", async () => {
      const f = await fixture();
      const mt = { ...f.m, updated_at: UPLOADED };
      const first = await captureLogs(() => f.handler("long", { now }, mt)(withUuid, recorder));
      expect(first.result).toBeUndefined();
      const lines = firstReady(first.lines);
      expect(lines).toHaveLength(1);
      expect(lines[0]).toEqual({
        level: "info", service: "96bulls", deployment: "selfhost", deployment_id: "local", message: "summary first ready",
        stage: "summary-long", kind: "long", summary_path: "dedicated", revision: 2,
        upload_ts_source: "manifest_updated_at", upload_ts_ms: Date.parse(UPLOADED), age_ms: 42_000, ready_ts_ms: Date.parse(READY),
      });
      expectNoIds(lines[0]!, f.m);
      // The same revision again: summary_current, no line.
      const skip = await captureLogs(() => f.handler("long", { now }, mt)(withUuid, recorder));
      expect(skip.result).toEqual({ status: "skipped", reason: "summary_current" });
      expect(firstReady(skip.lines)).toEqual([]);
      // A re-publish of the already-ready revision (re-encrypted after a master rotation): written, but not first.
      const rotated = await masterKeyring(parseMasterKeys(`k2:${"b".repeat(64)},k1:${"a".repeat(64)}`));
      const again = await captureLogs(() => f.handler("long", { now, keyring: rotated }, mt)(withUuid, recorder));
      expect(again.result).toBeUndefined();
      expect((await f.row("long"))!.key_id).toBe("hkdf1:k2");
      expect(again.lines.some((l) => l.message === "bob costas summary")).toBe(true);
      expect(firstReady(again.lines)).toEqual([]);
      // A newer revision is first again for that revision.
      const m3 = { ...mt, revision: 3, raw: { ...mt.raw, content_sha256: "3".repeat(64) } };
      const newer = await captureLogs(() => f.handler("long", { now, keyring: rotated }, m3)(withUuid, recorder));
      expect(firstReady(newer.lines)).toMatchObject([{ kind: "long", summary_path: "dedicated", revision: 3, age_ms: 42_000 }]);
    }, 30_000);

    it("no usable upload time: the source is none and upload_ts_ms and age_ms are omitted", async () => {
      const f = await fixture();
      const { lines } = await captureLogs(() => f.handler("short", { now })(withUuid, recorder));
      const [line] = firstReady(lines);
      expect(firstReady(lines)).toHaveLength(1);
      expect(line).toMatchObject({ kind: "short", summary_path: "dedicated", upload_ts_source: "none", ready_ts_ms: Date.parse(READY) });
      expect("upload_ts_ms" in line! || "age_ms" in line!).toBe(false);
    }, 30_000);

    it("HOLD 1: a re-upload committing new content at the SAME revision logs exactly one line; the same content again logs none", async () => {
      const f = await fixture();
      const mt = { ...f.m, updated_at: UPLOADED };
      await captureLogs(() => f.handler("long", { now }, mt)(withUuid, recorder));
      // The revision restarted: same revision and row key, a new content digest uploaded 5 s before ready.
      const reupload = { ...mt, updated_at: "2026-12-08T07:59:55.000Z", raw: { ...mt.raw, content_sha256: "e".repeat(64) } };
      const fresh = await captureLogs(() => f.handler("long", { now }, reupload)(withUuid, recorder));
      expect(fresh.result).toBeUndefined();
      expect(await f.row("long")).toMatchObject({ status: "ready", revision: 2, content_sha256: "e".repeat(64) });
      expect(firstReady(fresh.lines)).toEqual([{
        level: "info", service: "96bulls", deployment: "selfhost", deployment_id: "local", message: "summary first ready",
        stage: "summary-long", kind: "long", summary_path: "dedicated", revision: 2,
        upload_ts_source: "manifest_updated_at", upload_ts_ms: Date.parse("2026-12-08T07:59:55.000Z"), age_ms: 5_000,
        ready_ts_ms: Date.parse(READY),
      }]);
      expectNoIds(firstReady(fresh.lines)[0]!, f.m);
      // The same revision and content again: summary_current, no line.
      const skip = await captureLogs(() => f.handler("long", { now }, reupload)(withUuid, recorder));
      expect(skip.result).toEqual({ status: "skipped", reason: "summary_current" });
      expect(firstReady(skip.lines)).toEqual([]);
      // ...and a key rotation of that same revision and content re-publishes without a line.
      const rotated = await masterKeyring(parseMasterKeys(`k2:${"b".repeat(64)},k1:${"a".repeat(64)}`));
      const again = await captureLogs(() => f.handler("long", { now, keyring: rotated }, reupload)(withUuid, recorder));
      expect(again.result).toBeUndefined();
      expect((await f.row("long"))!.key_id).toBe("hkdf1:k2");
      expect(firstReady(again.lines)).toEqual([]);
    }, 30_000);

    it("HOLD 2: an unusable updated_at (pre-epoch, epoch, before 2020, garbage, not a string) is source=none with no upload time or age", async () => {
      const { uploadTimestamp, UPLOAD_TS_FLOOR_MS } = await import("../handler.ts");
      expect(UPLOAD_TS_FLOOR_MS).toBe(Date.parse("2020-01-01T00:00:00.000Z"));
      const bad: unknown[] = ["1969-12-31T23:59:59.000Z", "1970-01-01T00:00:00.000Z", "2019-12-31T23:59:59.999Z",
        "2020-01-01T00:00:00.000Z", "-000001-01-01T00:00:00.000Z", "not a time", "", 1_796_716_800_000, null];
      for (const updated_at of bad) expect(uploadTimestamp({ updated_at } as never)).toEqual({ source: "none" });
      expect(uploadTimestamp({ updated_at: "2020-01-01T00:00:00.001Z" } as never)).toEqual({
        source: "manifest_updated_at", ms: Date.parse("2020-01-01T00:00:00.001Z"),
      });
      // Through the handler: each a newer revision, so each publish is a first ready.
      const f = await fixture();
      let revision = 2;
      for (const updated_at of bad) {
        const at = { ...f.m, revision, updated_at, raw: { ...f.m.raw, content_sha256: String(revision % 10).repeat(64) } };
        const { lines } = await captureLogs(() => f.handler("long", { now }, at)(withUuid, recorder));
        const ready = firstReady(lines);
        expect(ready).toHaveLength(1);
        expect(ready[0]).toMatchObject({ revision, upload_ts_source: "none", ready_ts_ms: Date.parse(READY) });
        expect("upload_ts_ms" in ready[0]! || "age_ms" in ready[0]!).toBe(false);
        revision += 1;
      }
    }, 60_000);

    it("a future upload clock keeps the source and both times; the negative age is dropped", async () => {
      const f = await fixture();
      const ahead = "2026-12-08T08:00:05.000Z";
      const { lines } = await captureLogs(() => f.handler("long", { now }, { ...f.m, updated_at: ahead })(withUuid, recorder));
      const ready = firstReady(lines);
      expect(ready).toHaveLength(1);
      expect(ready[0]).toEqual({
        level: "info", service: "96bulls", deployment: "selfhost", deployment_id: "local", message: "summary first ready",
        stage: "summary-long", kind: "long", summary_path: "dedicated", revision: 2,
        upload_ts_source: "manifest_updated_at", upload_ts_ms: Date.parse(ahead), ready_ts_ms: Date.parse(READY),
      });
    }, 30_000);

    it("a non-ready publish (scrub quarantine) logs none", async () => {
      const f = await fixture({ scrubbed: false });
      const { lines } = await captureLogs(() => f.handler("long", { now }, { ...f.m, updated_at: UPLOADED })(withUuid, recorder));
      expect((await f.row("long"))!.status).toBe("quarantined");
      expect(firstReady(lines)).toEqual([]);
    }, 30_000);

    it("BOB_COSTAS_SHARED_READ: the delivery logs path=dedicated, its sibling path=shared_sibling, once each; the sibling's later delivery logs none", async () => {
      const f = await fixture();
      const mt = { ...f.m, updated_at: UPLOADED };
      const { lines } = await captureLogs(() => f.handler("short", { ...on, now }, mt)(withUuid, recorder));
      const ready = firstReady(lines);
      expect(ready.map((l) => [l.kind, l.summary_path, l.upload_ts_source, l.age_ms])).toEqual([
        ["short", "dedicated", "manifest_updated_at", 42_000],
        ["long", "shared_sibling", "manifest_updated_at", 42_000],
      ]);
      expect(ready[1]).toMatchObject({ stage: "summary-long", revision: 2, upload_ts_ms: Date.parse(UPLOADED), ready_ts_ms: Date.parse(READY) });
      for (const line of ready) expectNoIds(line, f.m);
      const later = await captureLogs(() => f.handler("long", { ...on, now }, mt)(withUuid, recorder));
      expect(later.result).toEqual({ status: "skipped", reason: "summary_current" });
      expect(firstReady(later.lines)).toEqual([]);
    }, 30_000);

    it("a sibling that finds its kind already ready for the revision is not built and logs none", async () => {
      const f = await fixture();
      const mt = { ...f.m, updated_at: UPLOADED };
      await captureLogs(() => f.handler("long", { now }, mt)(withUuid, recorder));
      const { lines } = await captureLogs(() => f.handler("short", { ...on, now }, mt)(withUuid, recorder));
      expect(firstReady(lines).map((l) => [l.kind, l.summary_path])).toEqual([["short", "dedicated"]]);
    }, 30_000);

    describe("content_sha256: the deliberate exception, only for LATENCY_DIGEST_WORKSPACE_IDS (latency correlation digest v3)", () => {
      // Obviously fake ids; the fixture's workspace is "w".
      const OTHER = "00000000-0000-4000-8000-00000000000b";
      const DIGEST = "c".repeat(64);
      const VAR = "LATENCY_DIGEST_WORKSPACE_IDS";
      const LINE = {
        level: "info", service: "96bulls", deployment: "selfhost", deployment_id: "local", message: "summary first ready",
        stage: "summary-long", kind: "long", summary_path: "dedicated", revision: 2,
        upload_ts_source: "manifest_updated_at", upload_ts_ms: Date.parse(UPLOADED), age_ms: 42_000, ready_ts_ms: Date.parse(READY),
      };
      /** Runs `work` with the variable set to `value` (undefined: unset), restoring it after. */
      async function withVar<T>(value: string | undefined, work: () => Promise<T>): Promise<T> {
        const before = process.env[VAR];
        if (value === undefined) delete process.env[VAR];
        else process.env[VAR] = value;
        try {
          return await work();
        } finally {
          if (before === undefined) delete process.env[VAR];
          else process.env[VAR] = before;
        }
      }

      it("allow-listed workspace (read from the environment when the handler is built): the manifest's digest, every other field as before", async () => {
        const f = await fixture();
        const mt = { ...f.m, updated_at: UPLOADED };
        // Trimmed, lowercased, empties ignored.
        const { lines } = await withVar(` ${OTHER} , W ,, `, () => captureLogs(() => f.handler("long", { now }, mt)(withUuid, recorder)));
        expect(firstReady(lines)).toEqual([{ ...LINE, content_sha256: DIGEST }]);
        // No other id, key or content rides along.
        const text = JSON.stringify(firstReady(lines));
        for (const id of [f.m.trace_id, SESSION_UUID, "claude", "s1", "ws=w", "PLANTED-PROMPT", OTHER]) expect(text).not.toContain(id);
      }, 30_000);

      it("BOB_COSTAS_SHARED_READ: the dedicated line and its shared sibling's line both carry it (deps override)", async () => {
        const f = await fixture();
        const mt = { ...f.m, updated_at: UPLOADED };
        const { lines } = await captureLogs(() => f.handler("short", { ...on, now, latencyDigestWorkspaces: latencyDigestWorkspacesFromEnv({ [VAR]: "w" }) }, mt)(withUuid, recorder));
        expect(firstReady(lines).map((l) => [l.kind, l.summary_path, l.content_sha256])).toEqual([
          ["short", "dedicated", DIGEST],
          ["long", "shared_sibling", DIGEST],
        ]);
      }, 30_000);

      it("another workspace, the variable unset or blank, an empty override, or a forged plain Set: absent, the line exactly as before", async () => {
        const cases: [string | undefined, Record<string, unknown>][] = [[OTHER, {}], [undefined, {}], ["", {}], [" , ,", {}],
          [OTHER, { latencyDigestWorkspaces: latencyDigestWorkspacesFromEnv({}) }], [undefined, { latencyDigestWorkspaces: new Set(["w"]) }]];
        for (const [value, extra] of cases) {
          const f = await fixture();
          const mt = { ...f.m, updated_at: UPLOADED };
          const { lines } = await withVar(value, () => captureLogs(() => f.handler("long", { now, ...extra }, mt)(withUuid, recorder)));
          expect([value, firstReady(lines)]).toEqual([value, [LINE]]);
        }
      }, 60_000);

      it("a malformed digest is omitted, never thrown, the line otherwise unchanged; a \\x-prefixed or uppercase one is normalized", async () => {
        const { logSummaryFirstReady } = await import("../handler.ts");
        const allow = latencyDigestWorkspacesFromEnv({ [VAR]: "w" });
        const at = (content_sha256: unknown) => ({ revision: 2, updated_at: UPLOADED, raw: { content_sha256 } }) as never;
        const bad: unknown[] = ["z".repeat(64), "c".repeat(63), "c".repeat(65), "", "\\x", `0x${"c".repeat(64)}`, ` ${"c".repeat(64)}`, 42, null, undefined];
        for (const digest of bad) {
          const { lines } = await captureLogs(async () => logSummaryFirstReady("long", at(digest), "dedicated", new Date(READY), "w", allow));
          expect([digest, firstReady(lines)]).toEqual([digest, [LINE]]);
        }
        // No raw section at all: omitted too.
        const bare = await captureLogs(async () => logSummaryFirstReady("long", { revision: 2, updated_at: UPLOADED } as never, "dedicated", new Date(READY), "w", allow));
        expect(firstReady(bare.lines)).toEqual([LINE]);
        const { lines } = await captureLogs(async () => logSummaryFirstReady("long", at(`\\x${"AB".repeat(32)}`), "dedicated", new Date(READY), "W", allow));
        expect(firstReady(lines)).toEqual([{ ...LINE, content_sha256: "ab".repeat(32) }]);
      });
    });
  });

  /** A clock the test moves: the delivery's first reading is t0; `at(ms)` sets every later reading to t0 + ms. */
  function clock(firstLater = 0) {
    const t0 = Date.parse("2026-12-08T08:00:00.000Z");
    let first = true;
    let later = firstLater;
    return {
      now: () => { const t = first ? t0 : t0 + later; first = false; return new Date(t); },
      at: (ms: number) => { later = ms; },
    };
  }
  // A 100 s lease with the 60 s settlement reserve: the floor is at 40 s and the sibling's model call and
  // publish must start before 40 s - SIBLING_PUBLISH_RESERVE_MS = 20 s.
  const budget = { leaseMs: 100_000, sharedReadMinRemainingMs: 60_000 };
  const isLookup = (text: string, params: unknown[], kind: Kind) =>
    text.startsWith("SELECT content_sha256, revision, status, key_id, object_key, object_sha256 FROM") && params[5] === kind;

  it("sibling skipped unless it can start before the floor less the publish reserve", async () => {
    const { SIBLING_PUBLISH_RESERVE_MS } = await import("../handler.ts");
    expect(SIBLING_PUBLISH_RESERVE_MS).toBe(20_000);
    for (const [elapsed, built] of [[25_000, false], [20_000, false], [15_000, true]] as const) {
      const f = await fixture();
      const c = clock(elapsed);
      await f.handler("short", { ...on, ...budget, now: c.now })(message, recorder);
      expect(f.calls.map((x) => x.kind)).toEqual(built ? ["short", "long"] : ["short"]);
      expect((await f.rows()).map((r) => r.kind)).toEqual(built ? ["long", "short"] : ["short"]);
    }
  }, 30_000);

  it("a sibling lookup that crosses the deadline (even past the lease) leaves no sibling and the delivery settles at once (lander HOLD 5f017634, finding 2)", async () => {
    const f = await fixture();
    const c = clock(1_000);
    let lookupAt = -1;
    f.setOnQuery((text, params) => {
      if (lookupAt < 0 && isLookup(text, params, "long")) {
        lookupAt = f.queries.length;
        c.at(101_000); // the lander's control: 101 s on a 100 s lease
      }
    });
    expect(await f.handler("short", { ...on, ...budget, now: c.now })(message, recorder)).toBeUndefined();
    expect(lookupAt).toBeGreaterThan(0);
    // Nothing after the lookup but its transaction's rollback: no model call, no other transaction, no write.
    // The rollback is sent unawaited by the abandoned sibling, possibly after the delivery returned: wait for it.
    await f.waitForQuery((x) => x.text === "ROLLBACK", lookupAt);
    expect(f.queries.slice(lookupAt).map((x) => x.text)).toEqual(["ROLLBACK"]);
    expect(f.calls.map((x) => x.kind)).toEqual(["short"]);
    expect((await f.rows()).map((r) => [r.kind, r.status])).toEqual([["short", "ready"]]);
  }, 30_000);

  it("a sibling model call that overruns the deadline is abandoned: no sibling write, the delivery is unaffected (finding 2)", async () => {
    for (const mode of ["hangs", "returns_late"] as const) {
      const f = await fixture();
      // Every reading after the start is 50 ms before the model deadline (20 s), so a hung call is abandoned
      // after 50 ms of real time.
      const c = clock(19_950);
      const puts: string[] = [];
      f.setOnPut((key) => { puts.push(key); });
      let queriesAtModel = -1;
      f.setBeforeSummarize(async (kind) => {
        if (kind !== "long") return;
        queriesAtModel = f.queries.length;
        // Time passes while the model call runs: it hangs, or it returns once the deadline has passed.
        if (mode === "hangs") {
          setTimeout(() => c.at(25_000), 50);
          await new Promise(() => undefined);
        }
        c.at(25_000);
      });
      const started = Date.now();
      expect(await f.handler("short", { ...on, ...budget, now: c.now })(message, recorder)).toBeUndefined();
      expect(Date.now() - started).toBeLessThan(10_000);
      expect(queriesAtModel).toBeGreaterThan(0);
      expect(f.queries.length).toBe(queriesAtModel);
      expect(puts).not.toContain(LONG_KEY);
      expect((await f.rows()).map((r) => [r.kind, r.status])).toEqual([["short", "ready"]]);
      expect((await f.open("short"))?.summary).toContain("PLANTED-PROMPT");
      // The long delivery then runs as today.
      f.setBeforeSummarize(null);
      expect(await f.handler("long", on)(message, recorder)).toBeUndefined();
      expect((await f.rows()).map((r) => [r.kind, r.status])).toEqual([["long", "ready"], ["short", "ready"]]);
    }
  }, 30_000);

  const SET_TIMEOUTS = "SELECT set_config('lock_timeout', $1, true), set_config('statement_timeout', $1, true)";
  const siblingLock = (q: { text: string; params: unknown[] }) =>
    q.text.includes("pg_advisory_xact_lock") && String(q.params[0]).endsWith("summary/long.json.enc");

  it("every sibling statement (lookup and publish) runs with the timeouts set to what is left of the floor; the delivery's own never does (finding 2)", async () => {
    const f = await fixture();
    const c = clock(10_000);
    expect(await f.handler("short", { ...on, ...budget, now: c.now })(message, recorder)).toBeUndefined();
    expect((await f.rows()).map((r) => r.kind)).toEqual(["long", "short"]);
    const sibling = f.queries.slice(f.queries.findIndex((q) => isLookup(q.text, q.params, "long")) - 2);
    const own = f.queries.slice(0, f.queries.length - sibling.length);
    expect(own.some((q) => q.text === SET_TIMEOUTS)).toBe(false);
    // Lookup: BEGIN, then each statement after a set_config of the 30 s left (the floor at 40 s, the clock at 10 s).
    expect(sibling[0]!.text).toBe("BEGIN");
    for (let i = 1; i < sibling.length; i++) {
      const q = sibling[i]!;
      if (q.text === SET_TIMEOUTS || q.text === "BEGIN" || q.text === "ROLLBACK") continue;
      expect(sibling[i - 1]).toEqual({ text: SET_TIMEOUTS, params: ["30000"] });
    }
    expect(sibling.filter((q) => q.text === "COMMIT")).toHaveLength(2);
    expect(sibling.some(siblingLock)).toBe(true);
    expect(sibling.some((q) => q.text.startsWith("INSERT INTO sessions.session_summaries"))).toBe(true);
  }, 30_000);

  it("a sibling whose deadline passes at the lock writes nothing (finding 2)", async () => {
    const f = await fixture();
    const c = clock(10_000);
    const puts: string[] = [];
    f.setOnPut((key) => { puts.push(key); });
    f.setOnQuery((text, params) => { if (siblingLock({ text, params })) c.at(41_000); });
    expect(await f.handler("short", { ...on, ...budget, now: c.now })(message, recorder)).toBeUndefined();
    const lock = f.queries.findIndex(siblingLock);
    expect(lock).toBeGreaterThan(0);
    await f.waitForQuery((q) => q.text === "ROLLBACK", lock + 1);
    expect(f.queries.slice(lock + 1).map((q) => q.text)).toEqual(["ROLLBACK"]);
    expect(puts).not.toContain(LONG_KEY);
    expect((await f.rows()).map((r) => r.kind)).toEqual(["short"]);
  }, 30_000);

  it("a sibling lookup held past the lease does not keep the delivery pending: it settles by the floor, and the late lookup writes nothing (finding 2, HOLD 439549e7)", async () => {
    const f = await fixture();
    const c = clock(1_000);
    let release!: () => void;
    const held = new Promise<void>((r) => { release = r; });
    let lookupAt = -1;
    f.setOnQuery(async (text, params) => {
      if (lookupAt >= 0 || !isLookup(text, params, "long")) return;
      lookupAt = f.queries.length;
      setTimeout(() => c.at(101_000), 50); // the clock runs on to 101 s on a 100 s lease while the lookup is held
      await held;
    });
    const settled = await Promise.race([
      f.handler("short", { ...on, ...budget, now: c.now })(message, recorder).then(() => "settled"),
      new Promise((r) => setTimeout(() => r("pending"), 5_000)),
    ]);
    expect(settled).toBe("settled");
    expect(f.calls.map((x) => x.kind)).toEqual(["short"]);
    release();
    await new Promise((r) => setTimeout(r, 200));
    expect(f.calls.map((x) => x.kind)).toEqual(["short"]);
    expect(f.queries.slice(lookupAt).some((q) => q.text.startsWith("INSERT") || q.text === "COMMIT")).toBe(false);
    expect((await f.rows()).map((r) => r.kind)).toEqual(["short"]);
  }, 30_000);

  it("a sibling object PUT that returns after the floor leads to no upsert and no commit (finding 2, HOLD 439549e7)", async () => {
    const f = await fixture();
    const c = clock(10_000);
    let putAt = -1;
    f.setOnPut((key) => {
      if (key !== LONG_KEY) return;
      putAt = f.queries.length;
      c.at(101_000);
    });
    expect(await f.handler("short", { ...on, ...budget, now: c.now })(message, recorder)).toBeUndefined();
    expect(putAt).toBeGreaterThan(0);
    // The abandoned sibling's ROLLBACK (unawaited; it can come after the delivery returned), and nothing else:
    // no upsert, no COMMIT.
    await f.waitForQuery((q) => q.text === "ROLLBACK", putAt);
    expect(f.queries.slice(putAt).map((q) => q.text)).toEqual(["ROLLBACK"]);
    expect((await f.rows()).map((r) => r.kind)).toEqual(["short"]);
  }, 30_000);

  it("a create-only sibling still publishes into an empty key, with If-None-Match and never If-Match (HOLD 0ec1135c)", async () => {
    const f = await fixture();
    const sent: Record<string, unknown>[] = [];
    f.setOnPut((key, opts) => { if (key === LONG_KEY) sent.push(opts ?? {}); });
    expect(await f.handler("short", on)(message, recorder)).toBeUndefined();
    expect(sent).toHaveLength(1);
    expect(sent[0]).toMatchObject({ ifNoneMatch: true });
    expect(sent[0]!.ifMatch).toBeUndefined();
    expect((await f.rows()).map((r) => [r.kind, r.status])).toEqual([["long", "ready"], ["short", "ready"]]);
    expect((await f.open("long"))?.summary).toContain("PLANTED-PROMPT");
  }, 30_000);

  it("a sibling never replaces a published summary: with a live revision-2 pointer the revision-3 sibling issues no PUT, and the dedicated delivery replaces it (HOLD 0ec1135c)", async () => {
    const f = await fixture();
    const m3 = { ...f.m, revision: 3, raw: { ...f.m.raw, content_sha256: "3".repeat(64) } };
    // Short revision 2 is published, and its object authenticates.
    expect(await f.handler("short", on)(message, recorder)).toBeUndefined();
    const r2 = (await f.row("short"))!;
    const opens2 = () => readSummaryObject({
      store: f.fs, keyring: f.keyring, ids: { orgId: "o", workspaceId: "w" },
      key: String(r2.object_key), sha256: String(r2.object_sha256), kind: "short", revision: 2,
    });
    expect((await opens2())?.summary).toContain("PLANTED-PROMPT");
    expect(f.calls.map((x) => x.kind)).toEqual(["short", "long"]);
    // Long revision 3 with sharing on: its sibling short build finds the object at the key and issues no PUT (a held
    // one could never be released, since none is sent).
    const shortPuts: Record<string, unknown>[] = [];
    f.setOnPut((key, opts) => { if (key === SHORT_KEY) shortPuts.push(opts ?? {}); });
    expect(await f.handler("long", on, m3)(message, recorder)).toBeUndefined();
    expect(f.calls.map((x) => x.kind)).toEqual(["short", "long", "long", "short"]);
    expect(shortPuts).toEqual([]);
    expect(Number((await f.row("long"))!.revision)).toBe(3);
    expect(await f.row("short")).toEqual(r2);
    expect((await opens2())?.summary).toContain("PLANTED-PROMPT");
    // A revision-2 short delivery still reads its current object (no summary_object_integrity).
    expect(await f.handler("short", on)(message, recorder)).toEqual({ status: "skipped", reason: "summary_current" });
    // The dedicated short delivery for revision 3 replaces the object, synchronously under its own lock.
    expect(await f.handler("short", on, m3)(message, recorder)).toBeUndefined();
    expect(shortPuts).toHaveLength(1);
    expect(shortPuts[0]!.ifMatch).toBeDefined();
    const r3 = (await f.row("short"))!;
    expect([r3.status, Number(r3.revision), r3.content_sha256]).toEqual(["ready", 3, m3.raw.content_sha256]);
    expect((await f.open("short"))?.summary).toContain("PLANTED-PROMPT");
    expect(await opens2()).toBeNull();
    expect(await f.handler("short", on, m3)(message, recorder)).toEqual({ status: "skipped", reason: "summary_current" });
  }, 30_000);

  it("a sibling object HEAD held until its signal aborts: the delivery settles by the floor with no HEAD left in flight and no sibling write (HOLD 41397ecd)", async () => {
    const f = await fixture();
    const c = clock(10_000);
    let active = 0;
    let held = 0;
    let signalled = 0;
    const puts: string[] = [];
    f.setOnPut((key) => { puts.push(key); });
    f.setOnHead((key, opts) => {
      if (key !== LONG_KEY) return;
      held++;
      active++;
      if (opts?.signal) signalled++;
      setTimeout(() => c.at(41_000), 50); // the clock passes the 40 s floor while the HEAD is held
      // An HTTP HEAD that only ends when its signal aborts (none: it stays in flight).
      return new Promise<void>((_, reject) => {
        const signal = opts?.signal;
        const end = () => { active--; reject(signal?.reason ?? new Error("aborted")); };
        if (signal?.aborted) end();
        else signal?.addEventListener("abort", end, { once: true });
      });
    });
    const settled = await Promise.race([
      f.handler("short", { ...on, ...budget, now: c.now })(message, recorder).then(() => "settled"),
      new Promise((r) => setTimeout(() => r("pending"), 5_000)),
    ]);
    expect(settled).toBe("settled");
    expect(held).toBe(1);
    expect(signalled).toBe(1);
    expect(active).toBe(0);
    expect(puts).not.toContain(LONG_KEY);
    expect((await f.rows()).map((r) => r.kind)).toEqual(["short"]);
  }, 30_000);

  it("a held sibling PUT released after the dedicated job committed never replaces its object: the write loop stops at the deadline (HOLD ac951f88)", async () => {
    const ALPHA = { text: "ALPHA summary of the session", tokens: 11 };
    const BETA = { text: "BETA summary of the session", tokens: 29 };
    const f = await fixture();
    f.setOutput((kind) => (kind === "short" ? ALPHA : null));
    const c = clock(10_000);
    let release!: () => void;
    const held = new Promise<void>((r) => { release = r; });
    let alphaPut!: Promise<void>;
    const puts: string[] = [];
    f.setOnPut((key) => {
      if (key !== SHORT_KEY) return;
      puts.push(key);
      if (puts.length > 1) return;
      // The sibling's If-None-Match PUT of Alpha is held, and the clock passes the sibling's deadline meanwhile.
      alphaPut = (async () => { setTimeout(() => c.at(101_000), 50); await held; })();
      return alphaPut;
    });
    expect(await f.handler("long", { ...on, ...budget, now: c.now })(message, recorder)).toBeUndefined();
    expect((await f.rows()).map((r) => r.kind)).toEqual(["long"]);
    // The dedicated short job (Beta) commits its object, pointer and 29-token row first.
    f.setOutput((kind) => (kind === "short" ? BETA : null));
    expect(await f.handler("short", on)(message, recorder)).toBeUndefined();
    const beta = (await f.row("short"))!;
    expect([Number(beta.tokens_in), Number(beta.tokens_out)]).toEqual([29, 29]);
    expect((await f.open("short"))?.summary).toBe(BETA.text);
    const putsBefore = puts.length;
    const headsBefore = f.heads.filter((k) => k === SHORT_KEY).length;
    // Alpha is released: its If-None-Match fails (already_exists), and the abandoned loop must not HEAD again and
    // replace Beta with If-Match. The store ignores the abort signal here, so only the loop's own checks stop it.
    f.setIgnoreSignal(true);
    release();
    await alphaPut;
    await new Promise((r) => setTimeout(r, 300));
    expect(puts.length).toBe(putsBefore);
    expect(f.heads.filter((k) => k === SHORT_KEY).length).toBe(headsBefore);
    expect(await f.row("short")).toEqual(beta);
    expect((await f.open("short"))?.summary).toBe(BETA.text);
    // The next short delivery reads the current object fine: no summary_object_integrity.
    expect(await f.handler("short", on)(message, recorder)).toEqual({ status: "skipped", reason: "summary_current" });
    expect(f.directory.writes.map((w) => (w as { summary: string }).summary)).toEqual([BETA.text, BETA.text]);
  }, 30_000);

  it("a held sibling PUT that lands after the delivery returned is never reused: the dedicated job's object, row tokens and directory text are one completion (finding 1, HOLD 439549e7)", async () => {
    const ALPHA = { text: "ALPHA summary of the session", tokens: 11 };
    const BETA = { text: "BETA summary of the session", tokens: 29 };
    const f = await fixture();
    f.setOutput((kind) => (kind === "short" ? ALPHA : null));
    const c = clock(10_000);
    // The abandoned PUT's bytes still land (a backend that had committed them before the abort).
    f.setIgnoreSignal(true);
    let release!: () => void;
    const held = new Promise<void>((r) => { release = r; });
    let landed!: Promise<void>;
    f.setOnPut((key) => {
      if (key !== SHORT_KEY) return;
      const put = (async () => { setTimeout(() => c.at(101_000), 50); await held; })();
      landed = put;
      return put;
    });
    // The long delivery's shared build of short (Alpha) is abandoned at the floor with its PUT in flight.
    expect(await f.handler("long", { ...on, ...budget, now: c.now })(message, recorder)).toBeUndefined();
    expect((await f.rows()).map((r) => r.kind)).toEqual(["long"]);
    // The PUT then lands: an encrypted Alpha object with no pointer.
    release();
    await landed;
    await new Promise((r) => setTimeout(r, 100));
    expect(await f.fs.head(objectKey(SHORT_KEY))).toBeDefined();
    expect(f.directory.writes).toHaveLength(0);
    // The dedicated short job (Beta) replaces the orphan instead of reusing it under its own tokens and text.
    f.setOnPut(null);
    f.setOutput((kind) => (kind === "short" ? BETA : null));
    expect(await f.handler("short", on)(message, recorder)).toBeUndefined();
    const r = (await f.row("short"))!;
    expect([r.status, Number(r.tokens_in), Number(r.tokens_out)]).toEqual(["ready", 29, 29]);
    expect((await f.open("short"))?.summary).toBe(BETA.text);
    expect(f.directory.writes.map((w) => (w as { summary: string }).summary)).toEqual([BETA.text]);
    expect(await f.handler("short", on)(message, recorder)).toEqual({ status: "skipped", reason: "summary_current" });
    expect(f.directory.writes.map((w) => (w as { summary: string }).summary)).toEqual([BETA.text, BETA.text]);
  }, 30_000);

  it("a same-revision race with differing completions publishes one winner: pointer, object, tokens and directory text (lander HOLD 5f017634, finding 1)", async () => {
    const ALPHA = { text: "ALPHA summary of the session", tokens: 11 };
    const BETA = { text: "BETA summary of the session", tokens: 29 };
    const dirTexts = (f: { directory: { writes: unknown[] } }) => f.directory.writes.map((w) => (w as { summary: string }).summary);
    const expectShort = async (f: Awaited<ReturnType<typeof fixture>>, won: typeof ALPHA) => {
      const r = (await f.row("short"))!;
      expect([r.status, Number(r.tokens_in), Number(r.tokens_out), r.object_key, r.key_id]).toEqual(["ready", won.tokens, won.tokens, SHORT_KEY, "hkdf1:k1"]);
      expect((await f.open("short"))?.summary).toBe(won.text);
      expect(new Set(dirTexts(f))).toEqual(new Set([won.text]));
      // A later short delivery agrees: current, and its reconcile projects the winner's text again.
      expect(await f.handler("short", on)(message, recorder)).toEqual({ status: "skipped", reason: "summary_current" });
      expect(new Set(dirTexts(f))).toEqual(new Set([won.text]));
      expect((await f.row("short"))!.object_sha256).toBe(r.object_sha256);
    };

    // Order 1 (the lander's control): the dedicated short delivery publishes Alpha while the shared build from
    // the long delivery is summarising; the shared completion (Beta) comes second and writes nothing.
    {
      const f = await fixture();
      const puts: string[] = [];
      f.setOnPut((key) => { puts.push(key); });
      f.setOutput((kind, n) => (kind === "short" ? (n === 1 ? BETA : ALPHA) : null));
      let dedicated: unknown = "not run";
      f.setBeforeSummarize(async (kind, n) => {
        if (kind === "short" && n === 1) dedicated = await f.handler("short", on)(message, recorder);
      });
      expect(await f.handler("long", on)(message, recorder)).toBeUndefined();
      expect(dedicated).toBeUndefined();
      expect(f.calls.map((x) => x.kind)).toEqual(["long", "short", "short"]);
      expect(puts.filter((k) => k === SHORT_KEY)).toHaveLength(1);
      expect(f.directory.writes).toHaveLength(1);
      f.setBeforeSummarize(null);
      await expectShort(f, ALPHA);
    }
    // Order 2a: the shared build wins first; the dedicated short delivery after it sees its row current and skips.
    {
      const f = await fixture();
      f.setOutput((kind) => (kind === "short" ? BETA : null));
      expect(await f.handler("long", on)(message, recorder)).toBeUndefined();
      f.setOutput((kind) => (kind === "short" ? ALPHA : null));
      expect(await f.handler("short", on)(message, recorder)).toEqual({ status: "skipped", reason: "summary_current" });
      expect(f.calls.map((x) => x.kind)).toEqual(["long", "short"]);
      await expectShort(f, BETA);
    }
    // Order 2b: the dedicated short delivery read the row before the shared build published Beta; its own
    // completion (Alpha) then stands down under the lock instead of reusing Beta's object.
    {
      const f = await fixture();
      const puts: string[] = [];
      f.setOnPut((key) => { puts.push(key); });
      f.setOutput((kind, n) => (kind === "short" ? (n === 0 ? ALPHA : BETA) : null));
      let shared: unknown = "not run";
      f.setBeforeSummarize(async (kind, n) => {
        if (kind === "short" && n === 0) shared = await f.handler("long", on)(message, recorder);
      });
      expect(await f.handler("short", on)(message, recorder)).toEqual({ status: "skipped", reason: "summary_current" });
      expect(shared).toBeUndefined();
      expect(f.calls.map((x) => x.kind)).toEqual(["short", "long", "short"]);
      expect(puts.filter((k) => k === SHORT_KEY)).toHaveLength(1);
      expect(f.directory.writes).toHaveLength(1);
      f.setBeforeSummarize(null);
      await expectShort(f, BETA);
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
