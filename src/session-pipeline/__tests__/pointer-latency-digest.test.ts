/**
 * "pointer indexed" content_sha256 provenance (LATENCY_DIGEST_WORKSPACE_IDS; review HOLD on d6b3cf72, finding 1):
 * the digest is the one of the manifest the pointer upsert itself wrote (pointer.ts provenDigest), never the
 * stage's earlier read when a newer revision landed in between, and never on a skipped upsert (`unchanged`).
 * The index's own behaviour is the same with the digest gate on or off. Real SQL (every migration in PGlite,
 * pointer-lock-harness.ts). Synthetic, secret-free data only; the workspace is the rig's "ws_1".
 */
import { afterEach, describe, expect, test } from "bun:test";
import type { ManifestReader } from "../../shared/vendor.ts";
import { processBatch } from "../consumer.ts";
import type { PointerDeps } from "../pointer.ts";
import { latencyDigestWorkspacesFromEnv } from "../../shared/latency-digest.ts";
import { loc, pointerRig } from "./pointer-lock-harness.ts";

const cleanup: Array<() => Promise<unknown>> = [];
afterEach(async () => {
  for (const c of cleanup.splice(0).reverse()) await c();
});

const ALLOW = latencyDigestWorkspacesFromEnv({ LATENCY_DIGEST_WORKSPACE_IDS: loc.workspaceId });
const STORED_POINTER_SQL = "deleted_at IS NOT NULL AS deleted";
/** The same session (same machine) exported again under an earlier start date (pointer-two-live-keys.test.ts). */
const locB = { ...loc, startDate: "2026-10-31" };
const FORKED = "2026-11-01T12:00:00.000Z";

async function rig() {
  const r = await pointerRig();
  cleanup.push(r.close);
  return r;
}
type Rig = Awaited<ReturnType<typeof rig>>;

/** Every JSON log line written while `act` runs. */
async function logged<T>(act: () => Promise<T>): Promise<{ result: T; lines: Array<Record<string, unknown>> }> {
  const lines: Array<Record<string, unknown>> = [];
  const out = process.stdout.write, err = process.stderr.write;
  const tap = (w: typeof process.stdout.write, stream: NodeJS.WriteStream) =>
    ((chunk: unknown, ...rest: unknown[]) => {
      for (const l of String(chunk).split("\n")) if (l.startsWith("{")) try { lines.push(JSON.parse(l)); } catch {}
      return (w as (...a: unknown[]) => boolean).call(stream, chunk, ...rest);
    }) as typeof process.stdout.write;
  process.stdout.write = tap(out, process.stdout);
  process.stderr.write = tap(err, process.stderr);
  try {
    return { result: await act(), lines };
  } finally {
    process.stdout.write = out;
    process.stderr.write = err;
  }
}

/** One put through the consumer with the digest gate on (allow-listed) or off; the "pointer indexed" lines. */
async function put(r: Rig, id: string, key: string, seq: string, extra: Partial<PointerDeps>, gate = true) {
  const { result, lines } = await logged(() =>
    processBatch([{ messageId: id, body: r.body(key, "ObjectCreated:Put", seq) }], { ...r.deps(extra), ...(gate ? { latencyDigestWorkspaces: ALLOW } : {}) }));
  expect(result.batchItemFailures).toEqual([]);
  return lines.filter((l) => l.message === "pointer indexed");
}
const digestOf = async (r: Rig, key: string) => (await r.pointer().reader.read(key))!.manifest.raw.content_sha256;
const rows = async (r: Rig) => (await r.row()).map((x) => ({ manifest_key: x.manifest_key, revision: x.revision, live: x.deleted_at === null }));
/**
 * The SQL and reads the stage ran (the rig's recorded calls), to show the gate changes nothing the index does. The fs
 * store's ETag is mtime-based, so it differs between two rigs: it is masked.
 */
const sqlOf = (r: Rig) =>
  r.calls.filter((c) => c.kind === "sql" || c.kind === "s3.read").map((c) => JSON.stringify(c.detail).replace(/\b[0-9a-f]+-[0-9a-f]{10,}-[0-9a-f]+\b/g, "<etag>"));

/**
 * A reader that answers this key with `then()` once the stage's stored-row check (the last SQL before the upsert,
 * after every read the outcome is built from) has run: the upsert's own hydration sees what `then` returns.
 */
function racing(r: Rig, key: string, then: () => ReturnType<ManifestReader["read"]>): ManifestReader {
  const base = r.pointer().reader;
  return {
    provider: base.provider,
    bucket: base.bucket,
    read: (k, o) => {
      const checked = r.calls.some((c) => c.kind === "sql" && JSON.stringify(c.detail).includes(STORED_POINTER_SQL));
      return k === key && checked ? then() : base.read(k, o);
    },
  };
}

for (const [mode, flags] of [["pre-read off", {}], ["pre-read on", { preRead: true }]] as const) {
  describe(`content_sha256 on pointer indexed comes from the upserted manifest (${mode}, real SQL)`, () => {
    test("indexed: the written manifest's digest; the same event again (a skipped stale upsert, unchanged): none", async () => {
      const r = await rig();
      const key = await r.writeManifest(1);
      const digest = await digestOf(r, key);
      const first = await put(r, "a", key, "01", flags);
      expect(first).toEqual([expect.objectContaining({ outcome: "indexed", revision: 1, content_sha256: digest })]);
      expect(await rows(r)).toEqual([{ manifest_key: key, revision: "1", live: true }]);
      const again = await put(r, "a-replay", key, "01", flags);
      expect(again).toEqual([expect.objectContaining({ outcome: "unchanged", revision: 1 })]);
      expect("content_sha256" in again[0]!).toBe(false);
    }, 120_000);

    test("a fenced write (stored row at the equal revision) that only completes a pending fan-out: indexed as today, fan-out done, NO digest", async () => {
      const r = await rig();
      const key = await r.writeManifest(1);
      const digest = await digestOf(r, key);
      // The applied write: the positive case.
      expect(await put(r, "a", key, "01", flags)).toEqual([expect.objectContaining({ outcome: "indexed", revision: 1, content_sha256: digest })]);
      // Fan-out recorded behind the stored revision (a crash between the row write and the fan-out record).
      await r.pg.query("UPDATE sessions.session_index_ext SET fanout_revision = 0 WHERE session_id = 'sess_1'");
      const fanoutRevision = async () => (await r.pg.query<{ f: string }>("SELECT fanout_revision::text AS f FROM sessions.session_index_ext WHERE session_id = 'sess_1'")).rows.map((x) => x.f);
      expect(await fanoutRevision()).toEqual(["0"]);
      const sent: string[] = [];
      const fanout = { ...r.pointer().fanout, send: async (m: { stage: string }) => { sent.push(m.stage); }, sendBatch: async (ms: { stage: string }[]) => { for (const m of ms) sent.push(m.stage); } };
      r.calls.length = 0;
      const { result, lines: all } = await logged(() =>
        processBatch([{ messageId: "a-recover", body: r.body(key, "ObjectCreated:Put", "01") }], { ...r.deps({ ...flags, fanout: fanout as never }), latencyDigestWorkspaces: ALLOW }));
      expect(result.batchItemFailures).toEqual([]);
      // The same equal-revision upsert, fenced (applied false), then the pending fan-out runs and is recorded.
      const upserts = r.calls.filter((c) => c.kind === "sql" && JSON.stringify(c.detail).includes("upsert_session_index"));
      expect(upserts).toHaveLength(1);
      expect(sent.length).toBeGreaterThan(0);
      expect(await fanoutRevision()).toEqual(["1"]);
      expect(await rows(r)).toEqual([{ manifest_key: key, revision: "1", live: true }]);
      expect(all.some((l) => l.message === "session indexed")).toBe(true);
      // The outcome is today's (ordinary success, indexed), but the row was not written by this call: no digest.
      const pointerLines = all.filter((l) => l.message === "pointer indexed");
      expect(pointerLines).toEqual([expect.objectContaining({ outcome: "indexed", revision: 1 })]);
      expect("content_sha256" in pointerLines[0]!).toBe(false);
    }, 120_000);

    test("moved (two live keys, settled): the new key's written manifest's digest", async () => {
      const r = await rig();
      const a = await r.writeManifest(5);
      await put(r, "a", a, "01", flags);
      const b = await r.writeManifest(1, locB, { created: FORKED });
      const move = await put(r, "b", b, "02", flags);
      expect(move).toEqual([expect.objectContaining({ outcome: "moved", reason: "two_live_keys", revision: 1, content_sha256: await digestOf(r, b) })]);
      expect(move[0]!.content_sha256).not.toBe(await digestOf(r, a));
    }, 120_000);

    test("the gate changes nothing the index does: the same SQL and reads, the same row, with it on or off", async () => {
      const seen: string[][] = [];
      for (const gate of [false, true]) {
        const r = await rig();
        const key = await r.writeManifest(1);
        r.calls.length = 0;
        const lines = await put(r, "a", key, "01", flags, gate);
        expect("content_sha256" in lines[0]!).toBe(gate);
        expect(await rows(r)).toEqual([{ manifest_key: key, revision: "1", live: true }]);
        seen.push(sqlOf(r));
      }
      expect(seen[1]).toEqual(seen[0]!);
    }, 120_000);
  });
}

describe("content_sha256 is omitted when the upserted manifest is not the one the outcome names (pre-read off, real SQL)", () => {
  test("a newer revision lands between the stage's read and the upsert's hydration: the index applies it, the line has no digest", async () => {
    const r = await rig();
    const key = await r.writeManifest(1);
    const a = (await r.pointer().reader.read(key))!;
    const b = await r.writeManifest(2);
    expect(b).toBe(key);
    const newer = (await r.pointer().reader.read(key))!;
    expect(newer.manifest.raw.content_sha256).not.toBe(a.manifest.raw.content_sha256);
    // Every read before the upsert sees revision 1 (A); the upsert's own hydration and anything after see 2 (B).
    const raced = racing(r, key, async () => newer);
    let early = 0;
    const reader: ManifestReader = { ...raced, read: async (k, o) => {
      const checked = r.calls.some((c) => c.kind === "sql" && JSON.stringify(c.detail).includes(STORED_POINTER_SQL));
      if (k === key && !checked) { early += 1; return a; }
      return raced.read(k, o);
    } };
    const lines = await put(r, "a", key, "01", { reader });
    expect(early).toBeGreaterThan(0);
    // The index wrote B; the line names the revision the stage read (A's), and carries no digest for either.
    expect(await rows(r)).toEqual([{ manifest_key: key, revision: "2", live: true }]);
    expect(lines).toEqual([expect.objectContaining({ outcome: "indexed", revision: 1 })]);
    expect("content_sha256" in lines[0]!).toBe(false);
  }, 120_000);

  test("the manifest is gone at the upsert's hydration (a skipped manifest_missing upsert, unchanged): no digest", async () => {
    const r = await rig();
    const key = await r.writeManifest(1);
    const lines = await put(r, "a", key, "01", { reader: racing(r, key, async () => null) });
    expect(await r.row()).toEqual([]);
    expect(lines).toEqual([expect.objectContaining({ outcome: "unchanged", revision: 1 })]);
    expect("content_sha256" in lines[0]!).toBe(false);
  }, 120_000);
});
