/**
 * Non-erased liveness after the 96bulls 0007 cutover (design A, cut 1), on the real migrator's self-hosted profile:
 * the runtime role `history_rt` holds exactly the grants installRuntimeApplicationAcl derives from the shipped
 * runtime catalog (nothing on sessions.session_summaries; the runtime view and the 0007 definer functions).
 *
 * Production write paths, run as that role:
 * - Bob Costas (bobCostasHandler, extractive summariser, fs object store): a fresh summary at revision N, then a revised
 *   one at N+1; each is readable (decrypts to its own content) and its pointer row names the revision and object hash.
 * - Referee (refereeHandler): set_session_state, the directory re-projection and the session_verdicts insert.
 * Then an UNRELATED session is erased (fence committed, writer epoch advanced) and both paths run again (N+2) for the
 * live session: no 42501, no 40001, nothing suppressed.
 *
 * Labelled SQL privilege/gate evidence (not a worker path): the coverage stamp calls sessions.summary_stamp_turns_v1
 * directly as the runtime role (the handler only stamps under SUMMARY_REGEN_TURNS_ENABLED, covered in regen.pglite).
 * Not covered here (worker end-to-end gap): queue delivery, the Bob directory writer (noDirectory below), S3 object
 * versions (the fs store keeps one current object; the pointer's object_sha256 stands in for the version).
 * Synthetic data only.
 */
import { afterEach, expect, setDefaultTimeout, test } from "bun:test";
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { zstdCompressSync } from "node:zlib";
import { PGlite } from "../../../packages/pipeline/node_modules/@electric-sql/pglite/dist/index.js";
import { btree_gin } from "../../../packages/pipeline/node_modules/@electric-sql/pglite/dist/contrib/btree_gin.js";
import { pg_trgm } from "../../../packages/pipeline/node_modules/@electric-sql/pglite/dist/contrib/pg_trgm.js";
import { createFsStore } from "../../../packages/object-store/src/fs.ts";
import { runMigrations, type MigrationClient, type MigrationProfile } from "../../hoopdb/migrate.ts";
import { rawChunkKey } from "../../shared/vendor.ts";
import { masterKeyring, parseMasterKeys } from "../../shared/keyring.ts";
import { bobCostasHandler } from "../../bob-costas/handler.ts";
import { extractiveSummarizer } from "../../bob-costas/summarizer.ts";
import { readSummaryObject } from "../../bob-costas/summary-objects.ts";
import { refereeHandler } from "../../referee/handler.ts";

setDefaultTimeout(180_000);
const open: PGlite[] = [];
afterEach(async () => { await Promise.all(open.splice(0).map((db) => db.close())); });

const SELFHOSTED: MigrationProfile = { mode: "selfhosted", shim: true, bootstrap: true, verify: true, runtimeRole: "history_rt", runtimeLogin: false, functionBoundary: "global-default-revoke" };
const TRACE = "01a188e1-ef86-7b16-938a-e91b6b78643b";
const ORG = "o", WS = "w", SRC = "claude", SID = "s1", MACHINE = "m";
const loc = { workspaceId: WS, machineId: MACHINE, harness: SRC, sessionId: SID, startDate: "2026-10-29" };
const message = { payload: { manifestKey: "k" }, ctx: { orgId: ORG } } as never;
const recorder = { log: { info() {} } } as never;
const noDirectory = { write: async () => ({ written: false }), clear: async () => false };

function client(db: PGlite): MigrationClient {
  return {
    async query<R>(text: string, params?: unknown[]) {
      if (params?.length) return (await db.query<R>(text, params)) as { rows: R[] };
      const results = await db.exec(text);
      return { rows: (results.at(-1)?.rows ?? []) as R[] };
    },
  };
}

/** A HoopDb that runs every statement as `role` (PGlite has one session: SET ROLE around each call). */
function asRole(pg: PGlite, role: string) {
  const q = async (text: string, params?: unknown[]) => {
    await pg.exec(`SET ROLE ${role}`);
    try { return { rows: (await pg.query(text, params as never)).rows as never[] }; }
    finally { await pg.exec("RESET ROLE"); }
  };
  return { query: q, pool: { connect: async () => ({ query: q, release() {} }) }, end: async () => {} } as never;
}

function manifest(revision: number, chunks: unknown[]) {
  return {
    revision, trace_id: TRACE,
    session: { workspace_id: WS, machine_id: MACHINE, harness: SRC, session_id: SID, started_at: "2026-10-29T10:00:00Z" },
    raw: { format: "jsonl", content_sha256: String(revision).repeat(64).slice(0, 64), chunks, scrub: { ruleset: "r", version: 1 },
      state: "closed", updated_at: "2026-10-29T11:00:00Z" },
  };
}

test("fresh N, revised N+1 and N+2 after an unrelated erase: Bob and Referee publish under post-0007 runtime privileges", async () => {
  const pg = new PGlite({ extensions: { btree_gin, pg_trgm } }); open.push(pg);
  await pg.exec(`CREATE ROLE history_rt NOLOGIN NOINHERIT; ALTER DEFAULT PRIVILEGES FOR ROLE postgres REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC;
    DO $$ BEGIN EXECUTE format('REVOKE TEMPORARY ON DATABASE %I FROM PUBLIC',current_database()); END $$;`);
  // The real migrator, self-hosted profile: every step, the runtime ACL install and the verifiers.
  await runMigrations(client(pg), { profile: SELFHOSTED });

  const rt = asRole(pg, "history_rt");
  // The cutover itself: the runtime role reaches the summaries only through the view and the definer functions.
  await pg.exec("SET ROLE history_rt");
  try {
    await expect(pg.query("SELECT revision FROM sessions.session_summaries")).rejects.toMatchObject({ code: "42501" });
    await expect(pg.query("INSERT INTO sessions.session_summaries(org_id) VALUES('x')")).rejects.toMatchObject({ code: "42501" });
  } finally { await pg.exec("RESET ROLE"); }

  // The live session's pointer (as the ingest path writes it; owner here, not under test).
  await pg.query(`INSERT INTO sessions.session_index(org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,
    storage_provider,bucket,manifest_key,content_sha256,raw_format,trace_id) VALUES($1,$2,$3,$4,$5,'user',now(),now(),'s3','bucket',
    'k',decode(repeat('ab',32),'hex'),'jsonl',$6)`, [ORG, WS, SRC, SID, MACHINE, TRACE]);

  const store = createFsStore({ root: mkdtempSync(join(tmpdir(), "liveness-")) });
  const keyring = await masterKeyring(parseMasterKeys(`k1:${"a".repeat(64)}`));
  const chunks: unknown[] = [];
  const turn = async (seq: number, text: string) => {
    const line = JSON.stringify({ type: "user", message: { role: "user", content: text } }) + "\n";
    const sha8 = (seq + 1).toString(16).padStart(8, "0");
    await store.put(rawChunkKey(loc, seq, seq * 1000, sha8, "jsonl"), zstdCompressSync(Buffer.from(line)));
    chunks.push({ seq, start_offset: seq * 1000, sha256_8: sha8 });
  };
  const summaryRow = async () => (await pg.query<Record<string, any>>(
    "SELECT revision, status, object_key, object_sha256, key_id, covered_turns FROM sessions.session_summaries_runtime WHERE session_id=$1 AND kind='short'", [SID])).rows[0]!;
  const verdicts = async () => (await pg.query<Record<string, any>>(
    "SELECT revision, state, rule FROM sessions.session_verdicts WHERE session_id=$1 ORDER BY revision", [SID])).rows;
  const indexState = async () => (await pg.query<{ state: string | null }>(
    "SELECT state FROM sessions.session_index WHERE session_id=$1", [SID])).rows[0]!.state;

  const publish = async (revision: number, marker: string) => {
    const m = manifest(revision, [...chunks]);
    const reader = { provider: "fs", read: async () => ({ manifest: m }) } as never;
    const bob = await bobCostasHandler("short", { db: rt, reader, store, summarizer: extractiveSummarizer, directory: noDirectory, keyring })(message, recorder);
    expect((bob as { status?: string } | undefined)?.status).not.toBe("skipped"); // success returns undefined
    const row = await summaryRow();
    expect({ ...row, revision: Number(row.revision) }).toMatchObject({ revision, status: "ready", key_id: "hkdf1:k1" });
    expect(row.object_key).toBe(`v1/ws=${WS}/m=${MACHINE}/h=${SRC}/d=2026/10/29/s=${SID}/summary/short.json.enc`);
    const rec = await readSummaryObject({ store, keyring, ids: { orgId: ORG, workspaceId: WS }, key: String(row.object_key),
      sha256: String(row.object_sha256), kind: "short", revision });
    expect(rec?.status).toBe("ready");
    // The extractive summariser quotes the FIRST user prompt and counts the turns read: each revision's content
    // reflects that revision's manifest (its turn count), and still quotes the first prompt.
    expect(rec?.summary).toContain("MARKER-ALPHA");
    expect(Number(/(\d+) user turns?/.exec(String(rec?.summary))?.[1])).toBe(chunks.length);
    expect(marker.startsWith("MARKER-")).toBe(true);
    // The Referee's production path, as the same runtime role.
    await refereeHandler({ db: rt, reader, now: () => new Date("2026-10-29T12:00:00Z") })(message, recorder);
    expect((await verdicts()).map((v) => ({ ...v, revision: Number(v.revision) })).at(-1)).toEqual({ revision, state: "done", rule: "raw_closed" });
    expect(await indexState()).toBe("done");
    return row;
  };

  // Fresh N, then revised N+1: a new object hash for the same key, the pointer row moves with the revision.
  await turn(0, "MARKER-ALPHA fix the build");
  const n = await publish(2, "MARKER-ALPHA");
  await turn(1, "MARKER-BRAVO now add tests");
  const n1 = await publish(3, "MARKER-BRAVO");
  expect(n1.object_sha256).not.toBe(n.object_sha256);

  // SQL privilege/gate evidence (labelled): the coverage stamp as the runtime role, current unstamped row only.
  const stamp = async (revision: number, turns: number) => (await (rt as any).query(
    "SELECT sessions.summary_stamp_turns_v1($1,$2,$3,$4,$5,'short',$6,$7) r", [ORG, WS, SRC, SID, MACHINE, revision, turns])).rows[0].r;
  expect(await stamp(2, 1)).toBe(false); // stale revision
  expect(await stamp(3, 2)).toBe(true);
  expect((await summaryRow()).covered_turns).toBe(2);
  expect(await stamp(3, 5)).toBe(false); // already stamped

  // An UNRELATED session is erased: its fence commits and the writer epoch advances.
  await pg.query(`INSERT INTO sessions.session_index(org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,
    storage_provider,bucket,manifest_key,content_sha256,raw_format,trace_id) VALUES($1,$2,$3,'other',$4,'user',now(),now(),'s3','bucket',
    $6,decode(repeat('cd',32),'hex'),'jsonl',$5)`, [ORG, WS, SRC, MACHINE, TRACE,
    `96bulls/${ORG}/v1/ws=${WS}/m=${MACHINE}/h=${SRC}/d=2026/10/29/s=other/manifest.json`]);
  const beginOther = async () => {
    await pg.exec("SET ROLE bulls96_session_ingest");
    try {
      return await pg.query("SELECT sessions.ingest_operator_runtime_begin($1,$2,$3,'other',$4,'user','operator','bucket','96bulls',$5)",
        [ORG, WS, SRC, crypto.randomUUID(), "a".repeat(64)]);
    } finally { await pg.exec("RESET ROLE"); }
  };
  // Design rev 7 cut 1: summary/status workers have run on this install (the rows above), so an erase is refused
  // until the owner selects the one-way worker transition (before any receipt), exactly as the pilot runbook does.
  await expect(beginOther()).rejects.toMatchObject({ message: expect.stringContaining("select the worker transition first") });
  expect((await pg.query("SELECT count(*)::int n FROM sessions.session_erasure_receipts")).rows[0]).toEqual({ n: 0 });
  await pg.query("SELECT sessions.operator_erase_select_worker_transition_v1(true, repeat('a',64), repeat('b',64))");
  await beginOther();
  const fenced = (await pg.query<{ session_id: string }>("SELECT DISTINCT session_id FROM sessions.session_erasure_fences")).rows.map((r) => r.session_id);
  expect(fenced).toContain("other");
  expect(fenced).not.toContain(SID);
  expect((await pg.query<{ c: boolean }>("SELECT is_called c FROM sessions.session_erasure_writer_epoch")).rows[0]!.c).toBe(true);
  expect(await (rt as any).query("SELECT sessions.summary_write_fenced_v1($1,$2,$3,ARRAY[$4]) r", [ORG, WS, SRC, SID])
    .then((r: any) => r.rows[0].r)).toBe(false);

  // The live session keeps publishing: N+2 through both production paths, no 42501, no 40001, nothing suppressed.
  await turn(2, "MARKER-CHARLIE ship it");
  const n2 = await publish(4, "MARKER-CHARLIE");
  expect(n2.object_sha256).not.toBe(n1.object_sha256);
  expect((await verdicts()).map((v) => ({ ...v, revision: Number(v.revision) }))).toEqual([2, 3, 4].map((r) => ({ revision: r, state: "done", rule: "raw_closed" })));
});
