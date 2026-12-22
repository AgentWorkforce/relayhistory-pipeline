/**
 * CONSUMER_SEARCH_LANES (default off): the self-host consumer splits search work by size so one large session
 * cannot delay search for everyone else. The lane composition (composeSearchLanes) with a recording run in place
 * of processBatch; the real handoff (a deferred scope, nothing written, then completed by the large lane) and the
 * size-refusal cache are proven on PGlite in staged-search-wiring.pglite.test.ts. Also: the strict flag parse, and
 * the tick completing (the high-water mark moving) with stale sessions left. Synthetic keys only.
 */
import { afterEach, describe, expect, test } from "bun:test";
import { CONSUMER_LAG_CERTIFY_VAR, CONSUMER_SEARCH_LANES_VAR, consumerLagCertifyFromEnv, consumerSearchLanesFromEnv } from "../consumer-config.ts";
import { composeSearchLanes, lagCertifyStartup, runConsumerTick, type ConsumerTickIo, type SearchLanes } from "../consumer-service.ts";
import type { ConsumerDeps, QueueRecord } from "../consumer.ts";
import type { SearchIndexDeps } from "../search-index.ts";

const keyOf = (records: readonly QueueRecord[]) => (JSON.parse(records[0]!.body) as { reconcile: { key: string } }).reconcile.key;
const until = async (check: () => boolean, ms = 10_000) => {
  const end = Date.now() + ms;
  while (!check()) {
    if (Date.now() > end) throw new Error("timed out");
    await new Promise((r) => setTimeout(r, 10));
  }
};

const open: SearchLanes[] = [];
afterEach(async () => {
  for (const l of open.splice(0)) await Promise.all([l.pointerLane.close(), l.searchLane.close(), l.largeLane?.close(), l.certifyLane?.close()]);
});

/**
 * A recording run: `large` keys would stream. A pass with the stream slot taken answers deferred (handed off when
 * the deps carry largeHandoff); a pass that streams waits for `release`.
 */
function rig(lanes: boolean, large: Set<string>) {
  const log: string[] = [];
  let release!: () => void;
  const released = new Promise<void>((r) => (release = r));
  const run = async (records: readonly QueueRecord[], deps: ConsumerDeps) => {
    const key = keyOf(records);
    if (!deps.search) { log.push(`pointer:${key}`); return { batchItemFailures: [] }; }
    if (large.has(key)) {
      if (deps.search.streamSlot?.used) {
        if (deps.largeHandoff) { deps.largeHandoff(key); log.push(`handoff:${key}`); }
        else { await deps.requeue?.(key); log.push(`requeue:${key}`); }
        return { batchItemFailures: [] };
      }
      log.push(`streaming:${key}`);
      await released;
    }
    log.push(`searched:${key}`);
    return { batchItemFailures: [] };
  };
  const composed = composeSearchLanes({ pointer: {} as never, search: { stream: { maxReadBytes: 1, maxReadEvents: 1 } } as SearchIndexDeps, lanes }, run as never);
  open.push(composed);
  return { ...composed, log, release };
}

describe("composeSearchLanes", () => {
  test("lanes on: a late small session (days-old events, uploaded now) is searchable while a large one streams", async () => {
    const r = rig(true, new Set(["big"]));
    r.pointerLane.hint("big");
    await until(() => r.log.includes("streaming:big"));
    // The offline laptop's upload arrives while the large scope is mid-run: ordered by its arrival, not its event times.
    r.pointerLane.hint("late");
    await until(() => r.log.includes("searched:late"));
    expect(r.log).not.toContain("searched:big");
    expect(r.log.indexOf("handoff:big")).toBeLessThan(r.log.indexOf("streaming:big"));
    r.release();
    await until(() => r.log.includes("searched:big"));
    // The tick's deps take the same path: the stream slot is taken and the handoff hints the large lane.
    expect(r.fitted.streamSlot).toEqual({ used: true });
    expect(typeof r.handoff.largeHandoff).toBe("function");
  }, 20_000);

  test("lanes off: unchanged (the large scope streams in the search lane, and a later session waits behind it)", async () => {
    const r = rig(false, new Set(["big"]));
    expect(r.largeLane).toBeUndefined();
    expect(r.fitted.streamSlot).toBeUndefined();
    expect(r.handoff).toEqual({});
    r.pointerLane.hint("big");
    await until(() => r.log.includes("streaming:big"));
    r.pointerLane.hint("late");
    await until(() => r.log.includes("pointer:late"));
    await new Promise((res) => setTimeout(res, 1_500));
    expect(r.log).not.toContain("searched:late");
    r.release();
    await until(() => r.log.includes("searched:late"));
  }, 20_000);

  test("lanes on: a busy scope goes to the large lane (runs after the pass holding it), never dropped", async () => {
    const passes: Array<"fitted" | "large"> = [];
    const composed = composeSearchLanes({ pointer: {} as never, search: { stream: { maxReadBytes: 1, maxReadEvents: 1 } } as SearchIndexDeps, lanes: true },
      (async (records: readonly QueueRecord[], deps: ConsumerDeps) => {
        if (!deps.search) return { batchItemFailures: [] };
        passes.push(deps.search.streamSlot?.used ? "fitted" : "large");
        if (passes.length === 1) await deps.requeue?.(keyOf(records)); // the first pass finds the scope busy
        return { batchItemFailures: [] };
      }) as never);
    open.push(composed);
    composed.searchLane.hint("hot");
    await until(() => passes.length >= 2);
    expect(passes).toEqual(["fitted", "large"]);
    // The tick's requeue takes the same path.
    expect(typeof composed.busy).toBe("function");
  }, 20_000);

  test("lanes off: no busy route; the lanes leave a busy scope to the tick as before", async () => {
    const composed = composeSearchLanes({ pointer: {} as never, search: {} as SearchIndexDeps, lanes: false }, (async () => ({ batchItemFailures: [] })) as never);
    open.push(composed);
    expect(composed.busy).toBeUndefined();
  });
});

describe("composeSearchLanes with lag certification", () => {
  test("a scope handed to the large lane is certified in its own lane, without waiting for the large pass", async () => {
    const certified: string[] = [];
    let release!: () => void;
    const held = new Promise<void>((r) => (release = r));
    const composed = composeSearchLanes({
      pointer: {} as never, search: { stream: { maxReadBytes: 1, maxReadEvents: 1 } } as SearchIndexDeps, lanes: true,
      certify: async (key) => { certified.push(key); },
    }, (async (records: readonly QueueRecord[], deps: ConsumerDeps) => {
      if (!deps.search) return { batchItemFailures: [] };
      if (deps.search.streamSlot?.used) { deps.largeHandoff!(keyOf(records)); return { batchItemFailures: [] }; }
      await held; // the large pass runs long
      return { batchItemFailures: [] };
    }) as never);
    open.push(composed);
    expect(composed.certifyLane).toBeDefined();
    composed.searchLane.hint("big");
    await until(() => certified.includes("big"));
    release();
  }, 20_000);

  test("lanes off: no certify lane even with a certifier", () => {
    const composed = composeSearchLanes({ pointer: {} as never, search: {} as SearchIndexDeps, lanes: false, certify: async () => {} }, (async () => ({ batchItemFailures: [] })) as never);
    open.push(composed);
    expect(composed.certifyLane).toBeUndefined();
  });
});

describe("runConsumerTick staleDoesNotBlock", () => {
  const io = (stale: number, extra: Partial<ConsumerTickIo> = {}): ConsumerTickIo => ({
    pending: [],
    requeued: [],
    reconcile: async () => ({ enqueued: 0, complete: true }),
    checkFreshness: async (send) => {
      for (let i = 0; i < stale; i++) await send(JSON.stringify({ reconcile: { key: `stale-${i}` } }));
      return { stale, tombstoned: 0, overflow: false };
    },
    consume: async () => ({ batchItemFailures: [] }),
    ...extra,
  });

  test("a stale session no longer blocks completion; it is still counted and re-sent", async () => {
    const summary = await runConsumerTick(io(2, { staleDoesNotBlock: true }), new Date());
    expect(summary).toMatchObject({ stale: 2, collected: 2, complete: true });
  });

  test("absent: a stale session blocks completion as before", async () => {
    expect(await runConsumerTick(io(1), new Date())).toMatchObject({ stale: 1, complete: false });
  });

  test("everything else still blocks completion: an unfinished listing, overflow, a tombstone, a failure", async () => {
    const on = { staleDoesNotBlock: true };
    expect((await runConsumerTick(io(0, { ...on, reconcile: async () => ({ enqueued: 0, complete: false }) }), new Date())).complete).toBe(false);
    expect((await runConsumerTick(io(0, { ...on, checkFreshness: async () => ({ stale: 0, tombstoned: 0, overflow: true }) }), new Date())).complete).toBe(false);
    expect((await runConsumerTick(io(0, { ...on, checkFreshness: async () => ({ stale: 0, tombstoned: 1, overflow: false }) }), new Date())).complete).toBe(false);
    const failing = io(1, { ...on, consume: async (records) => ({ batchItemFailures: records.map((r) => ({ itemIdentifier: r.messageId })) }) });
    expect((await runConsumerTick(failing, new Date())).complete).toBe(false);
  });
});

describe("consumerSearchLanesFromEnv", () => {
  const env = (v?: string) => (v === undefined ? {} : { [CONSUMER_SEARCH_LANES_VAR]: v }) as NodeJS.ProcessEnv;
  test("unset, empty and false are off; exactly true is on", () => {
    for (const v of [undefined, "", "false"]) expect(consumerSearchLanesFromEnv(env(v))).toBe(false);
    expect(consumerSearchLanesFromEnv(env("true"))).toBe(true);
  });
  test("anything else refuses startup, naming the variable, never the value", () => {
    for (const v of ["1", "TRUE", "yes", " true", "s3cret"]) {
      let message = "";
      try { consumerSearchLanesFromEnv(env(v)); } catch (e) { message = (e as Error).message; }
      expect(message).toBe(`pipeline consumer: ${CONSUMER_SEARCH_LANES_VAR} must be true or false`);
    }
  });
});

describe("consumerLagCertifyFromEnv", () => {
  test("off by default; exactly true needs CONSUMER_SEARCH_LANES=true; anything else refuses without echoing", () => {
    expect(consumerLagCertifyFromEnv({} as NodeJS.ProcessEnv)).toBe(false);
    expect(consumerLagCertifyFromEnv({ [CONSUMER_LAG_CERTIFY_VAR]: "false" } as NodeJS.ProcessEnv)).toBe(false);
    expect(consumerLagCertifyFromEnv({ [CONSUMER_LAG_CERTIFY_VAR]: "true", [CONSUMER_SEARCH_LANES_VAR]: "true" } as NodeJS.ProcessEnv)).toBe(true);
    expect(() => consumerLagCertifyFromEnv({ [CONSUMER_LAG_CERTIFY_VAR]: "true" } as NodeJS.ProcessEnv)).toThrow(`${CONSUMER_LAG_CERTIFY_VAR}=true needs ${CONSUMER_SEARCH_LANES_VAR}=true`);
    let message = "";
    try { consumerLagCertifyFromEnv({ [CONSUMER_LAG_CERTIFY_VAR]: "s3cret" } as NodeJS.ProcessEnv); } catch (e) { message = (e as Error).message; }
    expect(message).toBe(`pipeline consumer: ${CONSUMER_LAG_CERTIFY_VAR} must be true or false`);
  });
});

describe("lagCertifyStartup (review m2)", () => {
  // A database whose search state lacks every lag-safe column (the bootstrap has not run), counting its checks.
  const bare = () => { let asked = 0; return { db: { query: async () => { asked++; return { rows: [] }; } } as never, asked: () => asked }; };
  test("the flag set but certification inactive (streaming off, or output facts on) still refuses startup without the columns", async () => {
    for (const [config, lanes] of [[{ lagCertify: true, outputFacts: false }, false], [{ lagCertify: true, outputFacts: true }, true]] as const) {
      const b = bare();
      await expect(lagCertifyStartup(b.db, config, lanes, "search_index")).rejects.toThrow("SEARCH_INDEX_LAG_CERTIFY needs search state column");
      expect(b.asked()).toBe(1);
    }
  });
  test("active only with the lanes on and no output facts; the flag off asks nothing", async () => {
    const full = { query: async () => ({ rows: ["last_complete_epoch", "last_complete_at", "last_complete_sources", "lag_safe_epoch", "lag_safe_at"].map((column_name) => ({ column_name })) }) } as never;
    expect(await lagCertifyStartup(full, { lagCertify: true, outputFacts: false }, true, "search_index")).toBe(true);
    expect(await lagCertifyStartup(full, { lagCertify: true, outputFacts: false }, false, "search_index")).toBe(false);
    expect(await lagCertifyStartup(full, { lagCertify: true, outputFacts: true }, true, "search_index")).toBe(false);
    const b = bare();
    expect(await lagCertifyStartup(b.db, { lagCertify: false, outputFacts: false }, true, "search_index")).toBe(false);
    expect(b.asked()).toBe(0);
  });
});
