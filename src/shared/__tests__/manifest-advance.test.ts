import { describe, expect, test } from "bun:test";
import pg from "pg";
import { createFsStore } from "../../../packages/object-store/src/fs.ts";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { HintSeal, hintKeyObject } from "../hint-seal.ts";
import { objectKey, type ObjectStore } from "../vendor.ts";
import { AdvanceLane, MANIFEST_ADVANCED_CHANNEL, listenManifestAdvanced, manifestAdvancedNotifier } from "../manifest-advance.ts";

const until = async (done: () => boolean, ms = 3000) => { for (const end = Date.now() + ms; !done() && Date.now() < end;) await Bun.sleep(5); expect(done()).toBe(true); };
const plain = { seal: async (key: string) => key, open: async (payload: string) => payload };
const scratch = () => { const root = mkdtempSync(join(tmpdir(), "hint-")); return { store: createFsStore({ root }) as unknown as ObjectStore, done: () => rmSync(root, { recursive: true, force: true }) }; };
/** Ingest's side: ready to seal once the key is stored. */
const ready = (store: ObjectStore) => { const seal = new HintSeal(store, "96bulls"); seal.prepare(); return seal; };
const pace = { gapMs: 0, duty: 0, restMs: 0 };

describe("manifestAdvancedNotifier", () => {
  test("never waits or throws, sends a repeated key once, and goes on after a failed statement", async () => {
    const sent: string[][] = [];
    let release = () => {}, fail = true;
    const notify = manifestAdvancedNotifier(async (_sql, [channel, keys]) => {
      expect(channel).toBe(MANIFEST_ADVANCED_CHANNEL);
      sent.push(keys as string[]);
      await new Promise<void>((resolve) => { release = resolve; });
      if (fail) { fail = false; throw new Error("down"); }
    }, plain);
    notify(["a"]); notify(["b", "b"]); notify(["b", "x".repeat(8000)]);
    await until(() => sent.length === 1);
    expect(sent).toEqual([["a"]]);
    release(); await until(() => sent.length === 2);
    expect(sent[1]).toEqual(["b"]);
    release(); await Bun.sleep(5);
    notify([]); expect(sent).toHaveLength(2);
  });
  test("a statement that never answers is given up on; after two, nothing is sent until one settles", async () => {
    const sent: string[] = [], release: Array<() => void> = [];
    let hang = true;
    const notify = manifestAdvancedNotifier(async (_sql, [, keys]) => {
      sent.push(...keys as string[]);
      if (hang) await new Promise<void>((resolve) => release.push(resolve));
    }, plain, 20);
    notify(["a"]); notify(["b"]);
    await until(() => sent.length === 2); // b went out although a never answered
    await Bun.sleep(40);
    notify(["c"]); await Bun.sleep(40);
    expect(sent).toEqual(["a", "b"]); // both connections are stuck: no third
    hang = false; release[0]!(); await Bun.sleep(5);
    notify(["d"]); await until(() => sent.length === 3);
    expect(sent).toEqual(["a", "b", "d"]);
  });
});

describe("HintSeal", () => {
  const KEY = "96bulls/org-a/v1/ws=ws-a/m=m-a/h=claude/d=2026/12/20/s=sess-a/manifest.json";
  test("two services on one bucket read each other's hints, and the payload names nobody", async () => {
    const s = scratch();
    try {
      const ingest = ready(s.store), other = ready(s.store), indexer = new HintSeal(s.store, "96bulls");
      const [a, b] = await Promise.all([ingest.seal(KEY), other.seal(KEY)]); // both find no key and race to create it
      expect(await indexer.open(a)).toBe(KEY);
      expect(await indexer.open(b)).toBe(KEY);
      expect(a).not.toBe(b);
      expect(Buffer.from(a, "base64url").toString("latin1")).not.toMatch(/org-a|ws-a|m-a|sess-a/);
      for (const forged of ["", "x", KEY, a.slice(0, -2), `${a[0] === "A" ? "B" : "A"}${a.slice(1)}`]) expect(await indexer.open(forged)).toBeNull();
    } finally { s.done(); }
  });
  test("a rotated key is picked up, reading the bucket at most once a minute", async () => {
    const s = scratch();
    try {
      let now = 0, reads = 0;
      const counted = new Proxy(s.store, { get: (t, name) => { const v = Reflect.get(t, name) as unknown; return typeof v !== "function" ? v : (...args: unknown[]) => { if (name === "getObject") reads++; return (v as (...a: unknown[]) => unknown).apply(t, args); }; } }) as ObjectStore;
      const indexer = new HintSeal(counted, "96bulls", () => now);
      expect(await indexer.open(await ready(s.store).seal(KEY))).toBe(KEY);
      await s.store.delete(objectKey(hintKeyObject("96bulls")));
      const rotated = await ready(s.store).seal(KEY);
      for (let i = 0; i < 5; i++) expect(await indexer.open(rotated)).toBeNull();
      expect(reads).toBe(1);
      now += 60_000;
      expect(await indexer.open(rotated)).toBe(KEY);
      expect(reads).toBe(2);
    } finally { s.done(); }
  });
  test("a bucket that cannot be read or stops answering costs the hint, never a caller", async () => {
    const sent: unknown[] = [], s = scratch();
    let reads = 0, denied = true;
    const flaky = new Proxy(s.store, { get: (t, name) => { const v = Reflect.get(t, name) as unknown; return typeof v !== "function" ? v : (...args: unknown[]) => { if (name === "getObject") { reads++; if (denied) return Promise.reject(new Error("AccessDenied")); } return (v as (...a: unknown[]) => unknown).apply(t, args); }; } }) as ObjectStore;
    const seal = new HintSeal(flaky, "96bulls");
    const notify = manifestAdvancedNotifier(async (_sql, params) => { sent.push(params); }, seal);
    notify([KEY]); await Bun.sleep(10);
    expect(reads).toBe(0); // an upload never asks the bucket for the key
    const stop = seal.prepare(20);
    await until(() => reads === 2); // tried again on its own
    notify([KEY]); await Bun.sleep(5);
    expect(sent).toEqual([]);
    denied = false;
    await until(() => { notify([KEY]); return sent.length > 0; });
    stop(); s.done();
    const late: unknown[] = [];
    const hung = { getObject: () => new Promise(() => {}) } as unknown as ObjectStore;
    const held = manifestAdvancedNotifier(async (_sql, params) => { late.push(params); }, ready(hung), 10);
    held([KEY]); await Bun.sleep(30); held([KEY]); await Bun.sleep(30);
    expect(late).toEqual([]);
  });
  test("a key write that stalls is given up on and tried again", async () => {
    const s = scratch();
    let puts = 0;
    const stalls = new Proxy(s.store, { get: (t, name) => { const v = Reflect.get(t, name) as unknown; return typeof v !== "function" ? v : (...args: unknown[]) => name === "put" && ++puts === 1 ? new Promise(() => {}) : (v as (...a: unknown[]) => unknown).apply(t, args); } }) as ObjectStore;
    const seal = new HintSeal(stalls, "96bulls", Date.now, 100), stop = seal.prepare(5);
    try {
      let sealed = "";
      for (let i = 0; i < 200 && !sealed; i++) { sealed = await seal.seal(KEY).catch(() => ""); await Bun.sleep(5); }
      expect(puts).toBe(2);
      expect(await new HintSeal(s.store, "96bulls").open(sealed)).toBe(KEY);
    } finally { stop(); s.done(); }
  });
});

describe("AdvanceLane", () => {
  test("one at a time; a key hinted while it runs runs again, one hinted while it waits does not", async () => {
    const ran: string[] = [];
    let active = 0, most = 0;
    const lane = new AdvanceLane(async (key) => { most = Math.max(most, ++active); ran.push(key); await Bun.sleep(20); active--; }, pace);
    lane.hint("a"); lane.hint("a"); lane.hint("b");
    await until(() => ran.length === 1);
    lane.hint("a");
    await until(() => ran.length === 3);
    await Bun.sleep(40);
    expect([...ran].sort()).toEqual(["a", "a", "b"]);
    expect(most).toBe(1);
  });
  test("a costly key rests in proportion while another key goes ahead; a failure does not stop the lane", async () => {
    const ran: Array<[string, number]> = [];
    const lane = new AdvanceLane(async (key) => { ran.push([key, Date.now()]); await Bun.sleep(30); if (key === "big") throw new Error("busy"); }, { gapMs: 0, duty: 5, restMs: 1000 });
    lane.hint("big"); await until(() => ran.length === 1);
    lane.hint("big"); lane.hint("small");
    await until(() => ran.length === 3);
    expect(ran.map(([k]) => k)).toEqual(["big", "small", "big"]);
    expect(ran[2]![1] - ran[0]![1]).toBeGreaterThanOrEqual(150);
  });
  test("failureRestMs: a key that keeps failing rests gapMs x 2^n (capped); a success resets it; without it, unchanged", async () => {
    let clock = 0;
    const fail = new Set(["bad"]);
    const ran: Array<[string, number]> = [];
    const lane = new AdvanceLane(async (key) => { ran.push([key, clock]); if (fail.has(key)) throw new Error("boom"); }, { gapMs: 100, duty: 0, restMs: 100, failureRestMs: 500 }, () => clock);
    const runAt = async (t: number, n: number) => { clock = t; lane.hint("bad"); await until(() => ran.length === n); };
    // Each failure doubles the rest from the gap: 200, 400, then the 500 cap. A hint before the rest is over waits for it.
    await runAt(0, 1);
    clock = 150; lane.hint("bad"); await Bun.sleep(30); expect(ran.length).toBe(1);
    await runAt(200, 2);
    await runAt(600, 3);
    await runAt(1_100, 4);
    await runAt(1_600, 5);
    // A success resets the streak: the next failure rests 200 again.
    fail.delete("bad");
    await runAt(2_100, 6);
    fail.add("bad");
    await runAt(2_200, 7);
    await runAt(2_400, 8);
    expect(ran.map(([, t]) => t)).toEqual([0, 200, 600, 1_100, 1_600, 2_100, 2_200, 2_400]);
    await lane.close();
    // Without failureRestMs a failure rests like a success (the gap).
    const plainRan: number[] = [];
    let c2 = 0;
    const plainLane = new AdvanceLane(async () => { plainRan.push(c2); throw new Error("boom"); }, { gapMs: 100, duty: 0, restMs: 100 }, () => c2);
    for (const [t, n] of [[0, 1], [100, 2], [200, 3]] as const) { c2 = t; plainLane.hint("bad"); await until(() => plainRan.length === n); }
    await plainLane.close();
  });
  test("close waits for the running pass and takes no more", async () => {
    let finished = false, runs = 0;
    const lane = new AdvanceLane(async () => { runs++; await Bun.sleep(30); finished = true; }, pace);
    lane.hint("a"); await until(() => runs === 1);
    await lane.close();
    expect(finished).toBe(true);
    lane.hint("b"); await Bun.sleep(10);
    expect(runs).toBe(1);
  });
});

/** MANIFEST_ADVANCE_TEST_PG_URL: any real server; PGlite has no second connection to notify. */
const url = process.env.MANIFEST_ADVANCE_TEST_PG_URL;
describe.skipIf(!url)("over a real server", () => {
  test("a key sent on one connection arrives on another, and again after the listener's connection is killed", async () => {
    const pool = new pg.Pool({ connectionString: url, max: 1 });
    const got: string[] = [], s = scratch();
    const listener = listenManifestAdvanced({ connectionString: url, application_name: "advance-test" }, new HintSeal(s.store, "96bulls"), (key) => got.push(key), 50);
    const listening = async () => (await pool.query("SELECT pid FROM pg_stat_activity WHERE application_name='advance-test' AND query LIKE 'LISTEN%' AND state='idle'")).rows as Array<{ pid: number }>;
    const listens = async (not = 0) => { for (let i = 0; i < 200; i++) { const pid = (await listening())[0]?.pid; if (pid && pid !== not) return pid; await Bun.sleep(10); } throw new Error("not listening"); };
    try {
      const notify = manifestAdvancedNotifier((sql, params) => pool.query(sql, params), ready(s.store));
      const first = await listens();
      const at = performance.now();
      notify(["96bulls/org/one"]); await until(() => got.length === 1);
      expect(performance.now() - at).toBeLessThan(500);
      await pool.query("SELECT pg_terminate_backend($1)", [first]);
      await listens(first);
      notify(["96bulls/org/two"]); await until(() => got.length === 2);
      expect(got).toEqual(["96bulls/org/one", "96bulls/org/two"]);
    } finally { await listener.close(); await pool.end(); s.done(); }
  });
});
