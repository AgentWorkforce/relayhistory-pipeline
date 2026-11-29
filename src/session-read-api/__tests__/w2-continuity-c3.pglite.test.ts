/**
 * W2 continuity THROUGH THE SINGLE-SESSION CANONICAL ROUTE (C3 canonicalSnapshot), lander b21ecb700666 / (A)
 * 7dd1a9d1. Offline: PGlite with every real migration plus the 062560 DESIGN applied in the test database only
 * (docs/design/062560-cutover-effect-visibility.sql), and canonical manifests and chunks in an fs store. The verdict
 * adapter calls sessions.cutover_effect_verdict(org, the reader's ACTIVE enrollment request, chunk keys). Nothing here
 * is product wiring, a migration or a grant.
 *
 * Covered:
 *   - two previously visible sessions of G: served under G; CLOSED (503 scope_not_yet_visible, no content) once G+1
 *     is installed; served again only after adoption into G+1 (the continuity proof), and across G+1's bridge;
 *   - an erase committed DURING an awaited read (while the chunk is being fetched) refuses the response terminally
 *     (404 scope_revoked, no content); the next page (the route re-runs the scope read per page) refuses too;
 *   - the unrelated authorized control (another org) stays readable throughout, under uninterrupted coverage;
 *   - fail closed: a coverage gap after adoption closes the sessions again; a direct effect under a changed fence
 *     instance cannot be adopted and stays closed.
 * Finding pinned: with 062340 history org-scoped (option i), an erase of ONE session revokes the org's other session
 *   too, so "the unrelated control stays readable" holds only for another org until scope columns exist.
 * Not here: the partial-canonical cursor route (sessions-partial-canonical's lane) and PG17 orderings.
 */
import { afterEach, describe, expect, setDefaultTimeout, test } from "bun:test";
import { createHash, randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { zstdCompressSync, zstdDecompressSync } from "node:zlib";
import { createFsStore } from "../../../packages/object-store/src/fs.ts";
import { sha256Hex } from "../../../packages/object-store/src/crypto.ts";
import { chunkKeys, computeContentSha256, manifestKey, objectKey, rawChunkKey, type ChunkEntry, type ManifestV1 } from "../../../packages/object-store/src/index.ts";
import { canonicalSnapshot, type CanonicalDeps, type CanonicalPointer } from "../canonical.ts";
import type { VisibilityVerdicts } from "../canonical-projection.ts";
import { authorityFixture } from "../../session-ingest/__tests__/privacy-authority-support.ts";

setDefaultTimeout(240_000);
const open: Array<() => unknown> = [];
afterEach(async () => { for (const c of open.splice(0).reverse()) await c(); });

const ROOT = join(import.meta.dir, "../../..");
const DESIGN = readFileSync(join(ROOT, "docs/design/062560-cutover-effect-visibility.sql"), "utf8");
const ORG = "org-c3a", OTHER = "org-c3b";
const AT = "2026-11-01T10:00:00.000Z";
const SEAL = "b".repeat(64);
const T1 = "11111111-1111-4111-8111-111111111111";
const FENCE = "fence-instance-1";
type Db = { query: (sql: string, p?: unknown[]) => Promise<{ rows: Record<string, unknown>[] }>; exec: (sql: string) => Promise<unknown> };
const one = async (db: Db, sql: string, p: unknown[] = []) => (await db.query(sql, p)).rows[0]!;
const r = async (db: Db, sql: string, p: unknown[]) => String((await one(db, sql, p)).r);
const snapshot = async (db: Db) => String((await one(db, "SELECT pg_current_snapshot()::text AS s")).s);

// ---- holds (as the 062560 design proof does) ----
const REQ = new Map<string, string>();
const reqSha = (id: string) => createHash("sha256").update(`96bulls:org-enrollment-request-v1:${id}`).digest("hex");
async function install(db: Db, org: string) {
  const request = randomUUID();
  const e = String((await one(db, "SELECT sessions.ingest_org_admission_hold_install($1, $2::uuid)::text AS e", [org, request])).e);
  REQ.set(e, reqSha(request));
  return e;
}
async function sealBind(db: Db, org: string, e: string) {
  await db.query("SELECT pg_sleep(0.003)");
  await db.query(`SELECT sessions.ingest_org_admission_hold_seal($1,$2::uuid,'${SEAL}')`, [org, e]);
  await db.query(`SELECT sessions.ingest_org_erasure_history_bind($1,$2::uuid,'full-run-1',
    (SELECT floor(extract(epoch FROM installed_at) * 1000)::bigint + 1 FROM sessions.ingest_org_admission_holds WHERE epoch=$2::uuid),'${SEAL}')`, [org, e]);
}
async function bridge(db: Db, org: string, e: string) {
  await db.query(`SELECT sessions.ingest_org_admission_hold_marker_attempt($1,$2::uuid,'${"c".repeat(64)}')`, [org, e]);
  const n = Number((await one(db, `SELECT count(*)::int AS n FROM sessions.ingest_org_erasure_history h, sessions.ingest_org_erasure_history_bindings b
    WHERE b.epoch = $2::uuid AND h.erased_org = $1 AND h.at >= b.fence_at`, [org, e])).n);
  await db.query("SELECT sessions.ingest_org_admission_hold_release($1,$2::uuid,'bridge_complete',$3,NULL,$4)", [org, e, "e".repeat(64), n]);
}
const erase = (db: Db, org: string, session: string) => db.query(
  "INSERT INTO sessions.upload_deletions (org_id, workspace_id, user_id, origin_id, source, session_id) VALUES ($1,'ws_1','user_1','origin','claude',$2)", [org, session]);

// ---- canonical sessions in the store, and their W2 effects ----
interface Sess { org: string; sessionId: string; layoutId: string; pointer: CanonicalPointer; chunk: string; text: string }
async function writeSession(store: ReturnType<typeof createFsStore>, org: string, n: string): Promise<Sess> {
  const sessionId = `sess:${n}`, layoutId = `sess_${n}`, text = `transcript ${org} ${n}`;
  const location = { prefix: `96bulls/${org}`, workspaceId: "ws_1", machineId: "srv_bb", harness: "claude", sessionId: layoutId, startDate: "2026-11-01" };
  const line = { kind: "session_event", origin_id: "origin", record_id: `r-${n}`, revision: "1", operation: "upsert", received_at: AT,
    payload: { ts_ms: Date.parse(AT), text, role: "assistant", message_id: `m-${n}` } };
  const raw = new TextEncoder().encode(JSON.stringify(line) + "\n"), stored = new Uint8Array(zstdCompressSync(raw)), sha = await sha256Hex(raw);
  const chunk: ChunkEntry = { seq: 0, epoch: 0, start_offset: 0, bytes: raw.byteLength, stored_bytes: stored.byteLength, sha256: sha, sha256_8: sha.slice(0, 8),
    stored_sha256: await sha256Hex(stored), stored_raw_bytes: raw.byteLength, raw_sha256: sha, compression: "zstd", records: 1 };
  const manifest = {
    schema_v: 1, layout: "v1", trace_id: "019a1f3c-8e2b-7c41-9d3a-5b6f0e2a7c18", revision: 1, created_at: AT, updated_at: AT,
    session: { workspace_id: "ws_1", machine_id: "srv_bb", harness: "claude", session_id: layoutId, started_at: AT },
    writer: { delivery_instance_id: "srv_bb", plugin_version: "test" },
    raw: { owner: "srv_bb", state: "open", updated_at: AT, format: "ndjson", compression: "zstd", chunk_count: 1, raw_bytes: raw.byteLength,
      stored_bytes: stored.byteLength, content_sha256: await computeContentSha256([chunk]), epoch: 0,
      epochs: [{ epoch: 0, opened_at: AT, reason: "initial", first_seq: 0, opened_by: "srv_bb" }], next_offset: raw.byteLength, chunks: [chunk],
      scrub: { ruleset: "relayhistory-scrub", version: 1 } },
    extensions: { "96bulls": { user_id: "user_1", canonical_session_id: sessionId } },
  } as ManifestV1;
  await store.put(rawChunkKey(location, 0, 0, sha, "ndjson"), stored, {});
  await store.put(objectKey(manifestKey(location)), new TextEncoder().encode(JSON.stringify(manifest)), {});
  const pointer: CanonicalPointer = { org_id: org, workspace_id: "ws_1", harness: "claude", session_id: sessionId, machine_id: "srv_bb", user_id: "user_1",
    storage_provider: "s3", bucket: "bucket", manifest_key: manifestKey(location), content_sha256: "\\x" + manifest.raw.content_sha256, raw_format: "ndjson",
    revision: 1, deleted_at: null };
  const key = String(chunkKeys(manifest, { prefix: `96bulls/${org}` })[0]!.key);
  return { org, sessionId, layoutId, pointer, chunk: key, text };
}
/** A drain effect for the session's chunk, published and committed under the org's live hold. */
async function drainEffect(db: Db, s: Sess) {
  const sk = createHash("sha256").update(s.sessionId).digest("hex").slice(0, 32);
  expect(await r(db, "SELECT sessions.cutover_effect_publish($1,$2,'drain',$3,'ws_1','user_1','origin','claude',$4,$5,$6::pg_snapshot,1,NULL) AS r",
    [s.org, s.chunk, "d".repeat(64), s.layoutId, sk, await snapshot(db)])).toBe("visible"); // the publish answer (pending until commit)
  expect(await r(db, "SELECT sessions.cutover_effect_commit($1,$2,$3,true,1,NULL) AS r", [s.org, s.chunk, "d".repeat(64)])).toBe("committed");
}
const adopt = (db: Db, s: Sess, hold: string, fence: string | null = null) =>
  r(db, "SELECT sessions.cutover_effect_adopt($1,$2,$3::uuid,$4,$5) AS r", [s.org, s.chunk, hold, REQ.get(hold)!, fence]);

async function fixture() {
  const f = await authorityFixture();
  open.push(f.close);
  const db = f.db as unknown as Db;
  await db.exec("CREATE TABLE IF NOT EXISTS sessions.__96bulls_migrations(name text PRIMARY KEY, sha256 text)");
  for (const slot of ["upstream:20261105062320_ingest_org_admission_fences.sql", "upstream:20261105062340_ingest_org_erasure_history.sql"])
    await db.query("INSERT INTO sessions.__96bulls_migrations(name) VALUES($1) ON CONFLICT DO NOTHING", [slot]);
  const g = await install(db, ORG), gOther = await install(db, OTHER);
  await db.exec(DESIGN);
  for (const org of [ORG, OTHER]) await db.query("SELECT sessions.cutover_drain_lease_register($1, 1)", [org]);
  await sealBind(db, ORG, g);
  await sealBind(db, OTHER, gOther);
  const dir = await mkdtemp(join(process.env.TMPDIR ?? join(ROOT, ".agent-scratch"), "w2-c3-"));
  open.push(() => rm(dir, { recursive: true, force: true }));
  const store = createFsStore({ root: dir });
  const a = await writeSession(store, ORG, "a"), b = await writeSession(store, ORG, "b"), c = await writeSession(store, OTHER, "c");
  for (const s of [a, b]) await drainEffect(db, s);
  await drainEffect(db, c);
  await bridge(db, ORG, g);
  await bridge(db, OTHER, gOther);
  /** The reader's enrollment read: the org's latest hold's request (a reader whose enrollment read is current). */
  const pinned = new Map<string, string>(); // a reader whose enrollment read is STALE (pinned to an older request)
  const activeReq = async (org: string) => pinned.get(org) ?? String((await one(db, "SELECT request_sha256 AS r FROM sessions.cutover_latest_hold($1)", [org])).r);
  const calls: { org: string; keys: string[]; states: string[] }[] = [];
  const verdicts: VisibilityVerdicts = async (keys, scope) => {
    const rows = (await db.query("SELECT chunk_key, state FROM sessions.cutover_effect_verdict($1, $2, $3::text[])", [scope.orgId, await activeReq(scope.orgId), keys])).rows;
    calls.push({ org: scope.orgId, keys, states: rows.map((x) => String(x.state)) });
    return new Map(rows.map((x) => [String(x.chunk_key), x.state === "visible" ? "visible" as const : x.state === "revoked" ? "revoked" as const : "absent" as const]));
  };
  const deps = (s: Sess, over: Partial<CanonicalDeps> = {}): CanonicalDeps => ({
    store, provider: "s3", bucket: "bucket", prefix: { PIPELINE_KEY_PREFIX: "96bulls", PIPELINE_ORG_FROM_PREFIX: "true" },
    pointers: async () => [s.pointer], decompress: (x) => new Uint8Array(zstdDecompressSync(x)), visibility: verdicts, ...over,
  });
  const identity = (s: Sess) => ({ orgId: s.org, workspaceId: "ws_1", source: "claude", sessionId: s.sessionId });
  /** One route read: "served:<text>" or the closed refusal "<status>:<reason>" (no content in a refusal). */
  const read = async (s: Sess, over: Partial<CanonicalDeps> = {}) =>
    canonicalSnapshot(deps(s, over), identity(s)).then(
      (snap) => `served:${snap.rows.map((x) => String((x.row as { content?: unknown }).content)).join("|")}`,
      (e: { status?: number; reason?: string }) => `${e.status}:${e.reason}`);
  return { db, store, g, a, b, c, read, calls, pinned };
}

describe("W2 continuity through the single-session canonical route (C3), design (A)", () => {
  test("two previously visible sessions: served under G, CLOSED under G+1 until adopted, served across G+1's bridge; the other-org control throughout", async () => {
    const x = await fixture();
    expect([await x.read(x.a), await x.read(x.b), await x.read(x.c)]).toEqual([`served:${x.a.text}`, `served:${x.b.text}`, `served:${x.c.text}`]);
    // G+1 installed: both of G's sessions are closed for the reader on G+1's enrollment. No content, retry-later.
    const g2 = await install(x.db, ORG);
    expect([await x.read(x.a), await x.read(x.b)]).toEqual(["503:scope_not_yet_visible", "503:scope_not_yet_visible"]);
    expect(await x.read(x.c)).toBe(`served:${x.c.text}`); // the control: another org, its own hold
    // Adoption before G+1's bound FULL is refused; after it, the continuity proof re-opens them.
    expect(await adopt(x.db, x.a, g2)).toBe("refused_unbound");
    await sealBind(x.db, ORG, g2);
    expect(await adopt(x.db, x.a, g2)).toBe("adopted");
    expect([await x.read(x.a), await x.read(x.b)]).toEqual([`served:${x.a.text}`, "503:scope_not_yet_visible"]); // b not yet adopted
    expect(await adopt(x.db, x.b, g2)).toBe("adopted");
    await bridge(x.db, ORG, g2);
    expect([await x.read(x.a), await x.read(x.b), await x.read(x.c)]).toEqual([`served:${x.a.text}`, `served:${x.b.text}`, `served:${x.c.text}`]);
  });

  test("an erase committed DURING an awaited read refuses the response terminally (404 scope_revoked, no content); the next page refuses too; the org's other adopted session stays served (scoped revocation) until its own erase", async () => {
    const x = await fixture();
    const g2 = await install(x.db, ORG);
    await sealBind(x.db, ORG, g2);
    for (const s of [x.a, x.b]) expect(await adopt(x.db, s, g2)).toBe("adopted");
    // The read of a is in flight (its pre-IO verdict passed, its chunk is being fetched) when the erase commits.
    let erased = false;
    const racing = new Proxy(x.store, {
      get(target, prop) {
        const fn = (target as unknown as Record<PropertyKey, unknown>)[prop];
        if (prop !== "getObject" && prop !== "get") return typeof fn === "function" ? (fn as (...q: unknown[]) => unknown).bind(target) : fn;
        return async (k: unknown, ...rest: unknown[]) => {
          if (String(k) === x.a.chunk && !erased) { erased = true; await erase(x.db, ORG, x.a.layoutId); }
          return (fn as (...q: unknown[]) => unknown).apply(target, [k, ...rest]);
        };
      },
    }) as typeof x.store;
    const callsBefore = x.calls.length;
    expect(await x.read(x.a, { store: racing })).toBe("404:scope_revoked");
    expect(erased).toBe(true);
    // The pre-IO verdict said visible; the scope-level final verdict after the IO said revoked: the refusal point.
    const during = x.calls.slice(callsBefore);
    expect(during[0]!.states).toEqual(["visible"]);
    expect(during.at(-1)!.states).toEqual(["revoked"]);
    // The next page (each page re-runs the scope read): refused before any chunk fetch.
    expect(await x.read(x.a)).toBe("404:scope_revoked");
    // Scoped revocation (062560 cutover_erasure_scopes): b, adopted and never erased, is still served (was the
    // org-scoped FINDING at 76fe99b2: 404).
    expect(await x.read(x.b)).toBe(`served:${x.b.text}`);
    // b's own session erase revokes b; so does an erase of b's user (user scope).
    await erase(x.db, ORG, x.b.layoutId);
    expect(await x.read(x.b)).toBe("404:scope_revoked");
    // The other org's control is untouched.
    expect(await x.read(x.c)).toBe(`served:${x.c.text}`);
  });

  test("scoped revocation fails closed through C3: a user-scope erase, a disabled companion trigger (also after re-enable), or an unbound owner history row revoke b", async () => {
    const x = await fixture();
    const g2 = await install(x.db, ORG);
    await sealBind(x.db, ORG, g2);
    for (const s of [x.a, x.b]) expect(await adopt(x.db, s, g2)).toBe("adopted");
    // An erase of a revokes only a.
    await erase(x.db, ORG, x.a.layoutId);
    expect([await x.read(x.a), await x.read(x.b)]).toEqual(["404:scope_revoked", `served:${x.b.text}`]);
    // A user-scope erase (upload_resets of b's user) revokes b.
    const u = await fixture();
    const u2 = await install(u.db, ORG);
    await sealBind(u.db, ORG, u2);
    expect(await adopt(u.db, u.b, u2)).toBe("adopted");
    await u.db.query("INSERT INTO sessions.upload_resets (org_id, workspace_id, user_id, request_id) VALUES ($1,'ws_1','user_1','req-c3')", [ORG]);
    expect(await u.read(u.b)).toBe("404:scope_revoked");
    // A disabled companion trigger: an erase of a is unscoped, so b is revoked; re-enabling never restores scoping.
    const d = await fixture();
    const d2 = await install(d.db, ORG);
    await sealBind(d.db, ORG, d2);
    expect(await adopt(d.db, d.b, d2)).toBe("adopted");
    await d.db.exec("ALTER TABLE sessions.upload_deletions DISABLE TRIGGER cutover_erasure_scope_record");
    await d.db.exec("ALTER TABLE sessions.upload_deletions ENABLE TRIGGER cutover_erasure_scope_record");
    await erase(d.db, ORG, d.a.layoutId);
    expect(await d.read(d.b)).toBe("404:scope_revoked");
    // An owner INSERT straight into the history (no bound scope) revokes b.
    const h = await fixture();
    const h2 = await install(h.db, ORG);
    await sealBind(h.db, ORG, h2);
    expect(await adopt(h.db, h.b, h2)).toBe("adopted");
    await h.db.query("INSERT INTO sessions.ingest_org_erasure_history (erased_org, source, op) VALUES ($1, 'upload_deletions', 'INSERT')", [ORG]);
    expect(await h.read(h.b)).toBe("404:scope_revoked");
    expect(await h.read(h.c)).toBe(`served:${h.c.text}`); // the other org is untouched
  });

  test("fail closed: a coverage gap after adoption closes the sessions again; a direct effect under a changed fence instance stays closed", async () => {
    const x = await fixture();
    const g2 = await install(x.db, ORG);
    await sealBind(x.db, ORG, g2);
    expect(await adopt(x.db, x.a, g2)).toBe("adopted");
    expect(await x.read(x.a)).toBe(`served:${x.a.text}`);
    // A coverage gap (a new coverage period: a permitted truncate, or a 062340 down and reapply).
    await x.db.query("INSERT INTO sessions.ingest_org_erasure_history_coverage (kind) VALUES ('truncated')");
    expect(await x.read(x.a)).toBe("503:scope_not_yet_visible");
    expect(await adopt(x.db, x.b, g2)).toBe("refused_uncovered");
    expect(await x.read(x.b)).toBe("503:scope_not_yet_visible");
    // The other org's control is its OWN hold's effect (no adoption), so the gap does not close it; adopted prior-G
    // effects are what the coverage check gates.
    expect(await x.read(x.c)).toBe(`served:${x.c.text}`);
  });

  test("a changed fence instance: a direct effect of G cannot be adopted into G+1 under another fence, and its session stays closed", async () => {
    const x = await fixture();
    // A direct effect of G for a third session of ORG (direct writes happen after G's bridge, as the fixture did).
    const d = await writeSession(x.store as never, ORG, "d");
    const sk = createHash("sha256").update(d.sessionId).digest("hex").slice(0, 32);
    expect(await r(x.db, "SELECT sessions.cutover_attempt_register($1,$2,1,$3::uuid,NULL) AS r", [ORG, "f".repeat(64), T1])).toBe("current");
    const applied = (await x.db.query("SELECT row_id::text AS i FROM sessions.ingest_org_erasure_history WHERE erased_org = $1 AND row_id IS NOT NULL", [ORG])).rows.map((q) => String(q.i));
    expect(await r(x.db, "SELECT sessions.cutover_direct_prepare($1,$2,$3,$4,'ws_1','user_1','origin','claude',$5,$6,1,$7::uuid,0,0,$8,$9::uuid,$10,$11::uuid[],$12::pg_snapshot) AS r",
      [ORG, d.chunk, "f".repeat(64), "c".repeat(64), d.layoutId, sk, T1, FENCE, x.g, REQ.get(x.g)!, applied, await snapshot(x.db)])).toBe("prepared");
    expect(await r(x.db, "SELECT sessions.cutover_direct_activate($1,$2,$3,$4,$5,1,$6::uuid,0,0,$7,$8::uuid,$9,true) AS r",
      [ORG, d.chunk, "f".repeat(64), "c".repeat(64), sk, T1, FENCE, x.g, REQ.get(x.g)!])).toBe("committed");
    const dIdentity = { ...d };
    expect(await x.read(dIdentity)).toBe(`served:${d.text}`);
    const g2 = await install(x.db, ORG);
    await sealBind(x.db, ORG, g2);
    expect(await x.read(d)).toBe("503:scope_not_yet_visible");
    expect(await adopt(x.db, d, g2, "fence-instance-2")).toBe("refused_fence_recreated");
    expect(await x.read(d)).toBe("503:scope_not_yet_visible");
    expect(await adopt(x.db, d, g2, FENCE)).toBe("adopted"); // the same fence instance: continuity holds
    expect(await x.read(d)).toBe(`served:${d.text}`);
  });

  test("every page binds to the reader's ACTIVE enrollment request: a reader still on G's request is closed on the first and the next page, even for adopted sessions", async () => {
    const x = await fixture();
    const g2 = await install(x.db, ORG);
    await sealBind(x.db, ORG, g2);
    for (const s of [x.a, x.b]) expect(await adopt(x.db, s, g2)).toBe("adopted");
    expect(await x.read(x.a)).toBe(`served:${x.a.text}`); // current reader (G+1's request)
    x.pinned.set(ORG, REQ.get(x.g)!); // a reader whose enrollment read still names G
    const before = x.calls.length;
    expect(await x.read(x.a)).toBe("503:scope_not_yet_visible"); // first page
    expect(await x.read(x.a)).toBe("503:scope_not_yet_visible"); // next page
    expect(x.calls.slice(before).every((c) => c.states.every((st) => st === "stale"))).toBe(true);
    x.pinned.delete(ORG);
    expect(await x.read(x.a)).toBe(`served:${x.a.text}`);
  });
});
