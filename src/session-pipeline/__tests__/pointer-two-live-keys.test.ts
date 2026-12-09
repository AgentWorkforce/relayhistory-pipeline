/**
 * A session whose canonical source keeps TWO live manifest keys (one machine, two `d=` dates: a date move whose
 * old prefix is never erased). The put for the key the pointer row does not name used to throw the retryable
 * pointer_move_pending on every attempt until the dead-letter queue. Now (pointer.ts movePrecedence) a pair older
 * than MOVE_SETTLE_MS is decided: the key written last takes the row, and the other key's events complete as a
 * logged no-op, in any order and on any replay. A genuine move in flight still waits for the old key's erasure.
 * Real SQL (every migration in PGlite, pointer-lock-harness.ts), with SESSION_POINTER_PREREAD_ENABLED off and on.
 * Synthetic, secret-free data only.
 */
import { afterEach, describe, expect, spyOn, test } from "bun:test";
import { objectKey, type ManifestV1 } from "../../shared/vendor.ts";
import { processBatch, type ConsumerDeps } from "../consumer.ts";
import { MOVE_SETTLE_MS, moveInFlight, movePrecedence } from "../pointer.ts";
import * as searchIndexModule from "../search-index.ts";
import type { SearchIndexDeps } from "../search-index.ts";
import { AT, NOW, loc, pointerRig } from "./pointer-lock-harness.ts";

const cleanup: Array<() => Promise<unknown>> = [];
afterEach(async () => {
  for (const c of cleanup.splice(0).reverse()) await c();
});

/** The same session (same machine) exported again under an earlier start date. */
const locB = { ...loc, startDate: "2026-10-31" };
/** When the second key first appeared: 12 h before the rig's NOW, so the pair is settled at NOW. */
const FORKED = "2026-11-01T12:00:00.000Z";
const after = (iso: string, ms: number) => new Date(Date.parse(iso) + ms);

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

async function rig() {
  const r = await pointerRig();
  cleanup.push(r.close);
  return r;
}
type Rig = Awaited<ReturnType<typeof rig>>;
const rows = async (r: Rig) => (await r.row()).map((x) => ({ manifest_key: x.manifest_key, revision: x.revision, live: x.deleted_at === null }));
const directory = async (r: Rig) =>
  (await r.pg.query<{ deleted_at: string | null }>("SELECT deleted_at FROM sessions.session_directory WHERE session_id = 'sess_1'")).rows;
const wrote = (r: Rig) => r.calls.some((c) => c.kind === "sql" && /upsert_session_index|DELETE FROM sessions\.session_index/.test(JSON.stringify(c.detail)));
const put = (r: Rig, id: string, key: string, seq: string, extra: Record<string, unknown>) =>
  logged(() => r.run(id, r.body(key, "ObjectCreated:Put", seq), extra));

for (const [mode, flags] of [["pre-read off", {}], ["pre-read on", { preRead: true }]] as const) {
  describe(`two live manifest keys (${mode}, real SQL)`, () => {
    // Lander's control (low-priority lane + search debounce): a settled two_live_keys move can come from a stale-ETag
    // S3 notification of the winner. Its scope is urgent (moved): never handed to the low lane, whose key-only body
    // would lose the move and could debounce the pass; it runs live, undebounced. Positive control: the same stale
    // notification once the row names the key (an unchanged pointer) is handed off as before.
    test("low-priority lane + debounce: a stale-ETag notification that moves the row is not handed off; its search pass runs live without debounce", async () => {
      const r = await rig();
      const a = await r.writeManifest(5);
      expect((await r.run("a", r.body(a, "ObjectCreated:Put", "01"), flags)).batchItemFailures).toEqual([]);
      const b = await r.writeManifest(1, locB, { created: FORKED });
      const handedOff: string[] = [];
      const deps: ConsumerDeps = {
        ...r.deps(flags),
        search: {} as SearchIndexDeps,
        searchDebounceSeconds: 300,
        lowPriority: async (k) => void handedOff.push(k),
      };
      const spy = spyOn(searchIndexModule, "indexSearchScope").mockResolvedValue({ manifests: 1, rows: 0, inserted: 0, deleted: 0, complete: true, reasons: [] });
      try {
        const move = await logged(() => processBatch([{ messageId: "b", body: r.body(b, "ObjectCreated:Put", "02", "stale") }], deps));
        expect(move.result.batchItemFailures).toEqual([]);
        expect(move.lines.filter((l) => l.message === "pointer indexed")).toEqual([
          expect.objectContaining({ outcome: "moved", reason: "two_live_keys" }),
        ]);
        expect(await rows(r)).toEqual([{ manifest_key: b, revision: "1", live: true }]);
        expect(handedOff).toEqual([]);
        expect(move.lines.some((l) => l.message === "search index superseded, moved to low priority")).toBe(false);
        expect(spy).toHaveBeenCalledTimes(1);
        expect(spy.mock.calls[0]![1].debounce).toBeUndefined();
        expect(move.lines.filter((l) => l.message === "search index reconciled")).toHaveLength(1);

        // Positive control: the winner's stale notification again, now an unchanged pointer: handed off, no live pass.
        spy.mockClear();
        const again = await logged(() => processBatch([{ messageId: "b2", body: r.body(b, "ObjectCreated:Put", "03", "stale") }], deps));
        expect(again.result.batchItemFailures).toEqual([]);
        expect(again.lines.filter((l) => l.message === "pointer indexed")).toEqual([expect.objectContaining({ outcome: "unchanged" })]);
        expect(handedOff).toEqual([b]);
        expect(spy).not.toHaveBeenCalled();
      } finally {
        spy.mockRestore();
      }
    }, 300_000);

    // A managed upload publication key (`/upload-generations/`) is not one of two date keys: the upload publication owns
    // that row. Either side of such a pair skips the two-live-keys decision (pointer.ts managedPublicationKey), and the
    // in-place upsert, which goes through the publication authority, answers it as before. The authority's own answer
    // (publication_retired: the ignored managed_publication_hint) needs a published generation and is proven on real
    // PostgreSQL (publication.postgres.test.ts); this pins, fast, that the decision above it is not taken.
    for (const [clock, extra] of [["settled", {}], ["in flight", { now: () => after(FORKED, 10 * 60_000) }]] as const)
      test(`the row names a managed publication key (${clock}): the in-place upsert runs, never the two-live-keys decision`, async () => {
        const r = await rig();
        const a = await r.writeManifest(5);
        expect((await r.run("a", r.body(a, "ObjectCreated:Put", "01"), flags)).batchItemFailures).toEqual([]);
        // The row now names a live managed publication manifest of the same identity. The publication guard trigger
        // (rightly) refuses such a key from anything but the publication, so the fixture sets it with triggers off.
        const managed = a.replace("96bulls/org_1/", "96bulls/org_1/upload-generations/g=gen_1/");
        expect(managed).toContain("/upload-generations/");
        const bytes = new Uint8Array(await new Response(await r.store.get(objectKey(a))).arrayBuffer());
        await r.store.put(objectKey(managed), bytes, { contentType: "application/json" });
        await r.pg.exec("SET session_replication_role = replica");
        try {
          expect((await r.pg.query("UPDATE sessions.session_index SET manifest_key = $1 WHERE session_id = 'sess_1' RETURNING 1", [managed])).rows).toHaveLength(1);
        } finally {
          await r.pg.exec("SET session_replication_role = origin");
        }
        // A plain key of the same session and machine, written last: between two date keys this would take the row
        // once settled (two_live_keys), or wait with NOTHING written while in flight.
        const b = await r.writeManifest(1, locB, { created: FORKED });
        r.calls.length = 0;
        const out = await put(r, "b", b, "02", { ...flags, ...extra });
        // The in-place upsert ran (the publication path), and it is the first thing that touched the row.
        expect(wrote(r)).toBe(true);
        expect(out.lines.filter((l) => l.message === "session index unchanged")).toEqual([expect.objectContaining({ reason: "stale_or_equal_revision" })]);
        // No two-live-keys outcome of either kind, and no re-key attempt.
        expect(out.lines.some((l) => l.reason === "two_live_keys" || l.reason === "move_superseded")).toBe(false);
        expect(out.lines.some((l) => l.error_code === "pointer_move_not_applied")).toBe(false);
        expect(r.calls.some((c) => c.kind === "sql" && /DELETE FROM sessions\.session_index/.test(JSON.stringify(c.detail)))).toBe(false);
        // The row still names the managed key. With no published generation in this rig the authority does not retire
        // it, so the event ends as the historical moved-session wait, in both clocks alike.
        expect(await rows(r)).toEqual([{ manifest_key: managed, revision: "5", live: true }]);
        expect(out.result.batchItemFailures.map((x) => x.itemIdentifier)).toEqual(["b"]);
        expect(out.lines.filter((l) => l.message === "pointer index failed")).toEqual([expect.objectContaining({ error_code: "pointer_move_pending", retryable: true })]);
      }, 300_000);

    test("an event for a managed publication key is ignored before any read or write (managed_publication_hint)", async () => {
      const r = await rig();
      const a = await r.writeManifest(5);
      expect((await r.run("a", r.body(a, "ObjectCreated:Put", "01"), flags)).batchItemFailures).toEqual([]);
      const managed = a.replace("96bulls/org_1/", "96bulls/org_1/upload-generations/g=gen_1/");
      const bytes = new Uint8Array(await new Response(await r.store.get(objectKey(a))).arrayBuffer());
      await r.store.put(objectKey(managed), bytes, { contentType: "application/json" });
      r.calls.length = 0;
      const out = await put(r, "m", managed, "02", flags);
      expect(out.result.batchItemFailures).toEqual([]);
      expect(out.lines.filter((l) => l.message === "object event ignored")).toEqual([expect.objectContaining({ reason: "managed_publication_hint" })]);
      expect(r.calls).toEqual([]);
      expect(await rows(r)).toEqual([{ manifest_key: a, revision: "5", live: true }]);
    }, 300_000);

    test("settled: the key written last takes the row; the other key's events are terminal no-ops; replays change nothing", async () => {
      const r = await rig();
      // The old key, written five times (its own revision count), is the row.
      const a = await r.writeManifest(5);
      expect((await r.run("a", r.body(a, "ObjectCreated:Put", "01"), flags)).batchItemFailures).toEqual([]);
      // The new key restarts at revision 1, written after the old key's last write; the old key stays live.
      const b = await r.writeManifest(1, locB, { created: FORKED });

      const move = await put(r, "b", b, "02", flags);
      expect(move.result.batchItemFailures).toEqual([]);
      expect(await rows(r)).toEqual([{ manifest_key: b, revision: "1", live: true }]);
      expect(move.lines.filter((l) => l.message === "pointer indexed")).toEqual([
        expect.objectContaining({ outcome: "moved", reason: "two_live_keys", session_id: "sess_1", revision: 1 }),
      ]);
      expect(move.lines.some((l) => l.error_code === "pointer_move_pending")).toBe(false);

      // The old key's put again (a duplicate, a reconcile or a redrive): it holds the HIGHER revision, so the
      // in-place upsert would hand the row back to it. It is decided first instead: nothing is written.
      r.calls.length = 0;
      const stale = await put(r, "a-replay", a, "01", flags);
      expect(stale.result.batchItemFailures).toEqual([]);
      expect(wrote(r)).toBe(false);
      expect(await rows(r)).toEqual([{ manifest_key: b, revision: "1", live: true }]);
      expect(stale.lines.filter((l) => l.stage === "object-landed")).toEqual([
        expect.objectContaining({ level: "warn", message: "object event ignored", reason: "move_superseded", org_id: "org_1", workspace_id: "ws_1", harness: "claude", session_id: "sess_1" }),
      ]);
      expect(stale.lines.some((l) => l.stage === "session-indexed")).toBe(false);

      // Replays of either event, any number of times: the same row, never a retry.
      for (const [id, key, seq] of [["b2", b, "02"], ["a2", a, "01"], ["b3", b, "02"], ["a3", a, "01"]] as const)
        expect((await r.run(id, r.body(key, "ObjectCreated:Put", seq), flags)).batchItemFailures).toEqual([]);
      expect(await rows(r)).toEqual([{ manifest_key: b, revision: "1", live: true }]);
      expect((await directory(r)).map((d) => d.deleted_at)).toEqual([null]);
    }, 300_000);

    test("the opposite arrival order ends on the same key", async () => {
      const r = await rig();
      const a = await r.writeManifest(5);
      const b = await r.writeManifest(1, locB, { created: FORKED });
      // The new key's event first (no row yet: an ordinary insert), then the old key's.
      expect((await r.run("b", r.body(b, "ObjectCreated:Put", "02"), flags)).batchItemFailures).toEqual([]);
      r.calls.length = 0;
      const stale = await put(r, "a", a, "01", flags);
      expect(stale.result.batchItemFailures).toEqual([]);
      expect(wrote(r)).toBe(false);
      expect(stale.lines.filter((l) => l.stage === "object-landed")).toEqual([
        expect.objectContaining({ message: "object event ignored", reason: "move_superseded" }),
      ]);
      expect(await rows(r)).toEqual([{ manifest_key: b, revision: "1", live: true }]);
    }, 300_000);

    test("the row's key wins when it was written last: the other key's put is a no-op, not a move", async () => {
      const r = await rig();
      const a = await r.writeManifest(1);
      await r.run("a1", r.body(a, "ObjectCreated:Put", "01"), flags);
      const b = await r.writeManifest(1, locB, { created: FORKED });
      // The old key is written again after the fork (its writer still maintains it).
      await r.writeManifest(2, loc, { created: AT, updated: "2026-11-01T13:00:00.000Z" });
      await r.run("a2", r.body(a, "ObjectCreated:Put", "02"), flags);
      r.calls.length = 0;
      const out = await put(r, "b", b, "03", flags);
      expect(out.result.batchItemFailures).toEqual([]);
      expect(wrote(r)).toBe(false);
      expect(out.lines.filter((l) => l.stage === "object-landed")).toEqual([
        expect.objectContaining({ message: "object event ignored", reason: "move_superseded" }),
      ]);
      expect(await rows(r)).toEqual([{ manifest_key: a, revision: "2", live: true }]);
    }, 300_000);

    test("a move in flight still waits (pointer_move_pending, row untouched), and is decided once the window passes", async () => {
      const r = await rig();
      const a = await r.writeManifest(2);
      await r.run("a", r.body(a, "ObjectCreated:Put", "01"), flags);
      const b = await r.writeManifest(1, locB, { created: FORKED });
      // Ten minutes after the new key appeared: the old key's erasure may still be on its way.
      const pending = await put(r, "b", b, "02", { ...flags, now: () => after(FORKED, 10 * 60_000) });
      expect(pending.result.batchItemFailures.map((f) => f.itemIdentifier)).toEqual(["b"]);
      expect(pending.lines.filter((l) => l.message === "pointer index failed")).toEqual([
        expect.objectContaining({ error_code: "pointer_move_pending", retryable: true }),
      ]);
      expect(await rows(r)).toEqual([{ manifest_key: a, revision: "2", live: true }]);
      // A writer clock slightly ahead is still in flight.
      expect((await r.run("b", r.body(b, "ObjectCreated:Put", "02"), { ...flags, now: () => after(FORKED, -5 * 60_000) })).batchItemFailures).toHaveLength(1);
      // The same message, redelivered after the window: the key written last takes the row.
      const settled = await put(r, "b", b, "02", { ...flags, now: () => after(FORKED, MOVE_SETTLE_MS) });
      expect(settled.result.batchItemFailures).toEqual([]);
      expect(await rows(r)).toEqual([{ manifest_key: b, revision: "1", live: true }]);
      expect(settled.lines.filter((l) => l.message === "pointer indexed")).toEqual([
        expect.objectContaining({ outcome: "moved", reason: "two_live_keys" }),
      ]);
    }, 300_000);

    // Inside the window no cross-key row change happens, whichever key holds the higher revision: the in-place
    // upsert (which compares revisions across keys) never runs. Lander's control: stored rev 1, incoming rev 5.
    for (const [label, storedRev, incomingRev] of [["a HIGHER", 1, 5], ["a lower", 5, 1], ["an equal", 3, 3]] as const)
      test(`in flight with ${label} incoming revision: pointer_move_pending, nothing written, row untouched`, async () => {
        const r = await rig();
        const a = await r.writeManifest(storedRev);
        await r.run("a", r.body(a, "ObjectCreated:Put", "01"), flags);
        const b = await r.writeManifest(incomingRev, locB, { created: FORKED });
        const before = await r.pg.query("SELECT * FROM sessions.session_index_ext WHERE session_id = 'sess_1'");
        r.calls.length = 0;
        const out = await put(r, "b", b, "02", { ...flags, now: () => after(FORKED, 10 * 60_000) });
        expect(out.result.batchItemFailures.map((f) => f.itemIdentifier)).toEqual(["b"]);
        expect(out.lines.filter((l) => l.message === "pointer index failed")).toEqual([
          expect.objectContaining({ error_code: "pointer_move_pending", retryable: true }),
        ]);
        expect(r.calls.some((c) => c.kind === "sql" && /upsert_session_index|INSERT INTO|UPDATE |DELETE /.test(JSON.stringify(c.detail)))).toBe(false);
        expect(await rows(r)).toEqual([{ manifest_key: a, revision: String(storedRev), live: true }]);
        expect((await r.pg.query("SELECT * FROM sessions.session_index_ext WHERE session_id = 'sess_1'")).rows).toEqual(before.rows);
      }, 300_000);

    test("settled deliveries racing through the scope lock: one move, the rest no-ops, no retry", async () => {
      const r = await rig();
      const a = await r.writeManifest(5);
      await r.run("a0", r.body(a, "ObjectCreated:Put", "01"), flags);
      const b = await r.writeManifest(1, locB, { created: FORKED });
      // The first delivery of the new key's put holds the scope lock; a duplicate of it and the old key's put
      // (a redrive, a reconcile) arrive meanwhile and queue on the lock.
      let release!: () => void;
      const held = new Promise<void>((res) => (release = res));
      let entered!: () => void;
      const inLock = new Promise<void>((res) => (entered = res));
      r.hooks.atLock = async () => { entered(); await held; };
      const first = r.run("b1", r.body(b, "ObjectCreated:Put", "02"), flags);
      await inLock;
      const rest = [r.run("b2", r.body(b, "ObjectCreated:Put", "02"), flags), r.run("a1", r.body(a, "ObjectCreated:Put", "01"), flags)];
      await Promise.race([Promise.all(rest), new Promise((res) => setTimeout(res, 500))]);
      // Nothing slipped past the held lock.
      expect(await rows(r)).toEqual([{ manifest_key: a, revision: "5", live: true }]);
      release();
      for (const out of await Promise.all([first, ...rest])) expect(out.batchItemFailures).toEqual([]);
      expect(await rows(r)).toEqual([{ manifest_key: b, revision: "1", live: true }]);
      expect((await directory(r)).map((d) => d.deleted_at)).toEqual([null]);
    }, 300_000);

    test("the rig's clock is past the window for these manifests", () => {
      expect(NOW.getTime() - Date.parse(FORKED)).toBeGreaterThan(MOVE_SETTLE_MS);
    });
  });
}

describe("movePrecedence and moveInFlight (pure)", () => {
  const m = (revision: number, updated: string, created = updated) => ({ revision, created_at: created, updated_at: updated }) as unknown as ManifestV1;
  const kA = "96bulls/org_1/v1/ws=ws_1/m=srv_bb/h=claude/d=2026/11/01/s=sess_1/manifest.json";
  const kB = "96bulls/org_1/v1/ws=ws_1/m=srv_bb/h=claude/d=2026/10/31/s=sess_1/manifest.json";
  const both = (a: { key: string; manifest: ManifestV1 }, b: { key: string; manifest: ManifestV1 }) => {
    const one = movePrecedence(a, b);
    expect(movePrecedence(b, a)).toBe(one); // symmetric: the event's key never decides
    return one;
  };

  test("the later updated_at wins over a higher revision", () => {
    expect(both({ key: kA, manifest: m(9, "2026-11-01T10:00:00.000Z") }, { key: kB, manifest: m(1, "2026-11-01T10:00:00.001Z") })).toBe(kB);
  });
  test("an updated_at tie goes to the higher revision", () => {
    expect(both({ key: kA, manifest: m(3, AT) }, { key: kB, manifest: m(2, AT) })).toBe(kA);
  });
  test("a full tie goes to the smaller key (the earlier start date)", () => {
    expect(both({ key: kA, manifest: m(1, AT) }, { key: kB, manifest: m(1, AT) })).toBe(kB);
  });
  test("neither updated_at readable: the revision tie-break decides, and can favour the older key", () => {
    // The older key kA, written nine times, beats the newer kB at revision 1: deterministic, not "current"
    // (pointer.ts movePrecedence step 2). Validated manifests always carry a readable updated_at.
    expect(both({ key: kA, manifest: m(9, "not-a-time") }, { key: kB, manifest: m(1, "also-not") })).toBe(kA);
  });
  test("an unreadable updated_at loses to a readable one", () => {
    expect(both({ key: kA, manifest: m(9, "not-a-time") }, { key: kB, manifest: m(1, AT) })).toBe(kB);
  });

  test("in flight only within MOVE_SETTLE_MS of the later created_at, either side", () => {
    const old = m(5, AT, AT);
    const fresh = m(1, FORKED, FORKED);
    const t = Date.parse(FORKED);
    expect(moveInFlight(old, fresh, t + 1)).toBe(true);
    expect(moveInFlight(fresh, old, t + MOVE_SETTLE_MS - 1)).toBe(true);
    expect(moveInFlight(old, fresh, t + MOVE_SETTLE_MS)).toBe(false);
    expect(moveInFlight(old, fresh, t - MOVE_SETTLE_MS + 1)).toBe(true); // a writer clock ahead of ours
    // An implausible (far future) or unreadable creation time never holds an event retrying.
    expect(moveInFlight(old, m(1, "2099-01-01T00:00:00.000Z"), t)).toBe(false);
    expect(moveInFlight(m(1, "x", "x"), m(1, "y", "y"), t)).toBe(false);
  });
});
