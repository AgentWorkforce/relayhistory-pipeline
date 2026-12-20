import { describe, expect, test } from "bun:test";
import pg from "pg";
import { AdvanceLane, MANIFEST_ADVANCED_CHANNEL, listenManifestAdvanced, manifestAdvancedNotifier } from "../manifest-advance.ts";

const until = async (done: () => boolean, ms = 3000) => { for (const end = Date.now() + ms; !done() && Date.now() < end;) await Bun.sleep(5); expect(done()).toBe(true); };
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
    });
    notify(["a"]); notify(["b", "b"]); notify(["b", "x".repeat(8000)]);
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
    }, 20);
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
    const got: string[] = [];
    const listener = listenManifestAdvanced({ connectionString: url, application_name: "advance-test" }, (key) => got.push(key), 50);
    const listening = async () => (await pool.query("SELECT pid FROM pg_stat_activity WHERE application_name='advance-test' AND query LIKE 'LISTEN%' AND state='idle'")).rows as Array<{ pid: number }>;
    const ready = async (not = 0) => { for (let i = 0; i < 200; i++) { const pid = (await listening())[0]?.pid; if (pid && pid !== not) return pid; await Bun.sleep(10); } throw new Error("not listening"); };
    try {
      const notify = manifestAdvancedNotifier((sql, params) => pool.query(sql, params));
      const first = await ready();
      const at = performance.now();
      notify(["96bulls/org/one"]); await until(() => got.length === 1);
      expect(performance.now() - at).toBeLessThan(500);
      await pool.query("SELECT pg_terminate_backend($1)", [first]);
      await ready(first);
      notify(["96bulls/org/two"]); await until(() => got.length === 2);
      expect(got).toEqual(["96bulls/org/one", "96bulls/org/two"]);
    } finally { await listener.close(); await pool.end(); }
  });
});
