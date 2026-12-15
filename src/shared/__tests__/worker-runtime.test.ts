import { describe, expect, test } from "bun:test";
import { assertWorkerRunMode, handlerBeat, healthVerdict, runWorkerLoop, workerTick } from "../worker.ts";
import { createWorkerRuntime, type WorkSource } from "@rhc/runtime/workers.ts";

describe("stage worker orchestration", () => {
  for (const stages of [["stage"], []]) {
    test(`shutdown during readiness validation blocks ${stages.length ? "stage claims" : "side ticks"}`, async () => {
      const controller = new AbortController();
      let release!: () => void;
      let entered!: () => void;
      const held = new Promise<void>(resolve => { release = resolve; });
      const checking = new Promise<void>(resolve => { entered = resolve; });
      const seen: string[] = [];
      const running = workerTick({ signal: controller.signal, stages,
        gate: async () => { entered(); await held; return true; },
        poll: async stage => { seen.push(stage); return 1; },
        tick: async () => { seen.push("side"); },
      });
      await checking;
      controller.abort();
      release();
      expect(await running).toEqual({ claimed: 0, gated: true });
      expect(seen).toEqual([]);
    });
  }

  test("shutdown drains a started delivery before cleanup and skips later stages and side ticks", async () => {
    const controller = new AbortController();
    const order: string[] = [];
    let release!: () => void;
    let entered!: () => void;
    const held = new Promise<void>(resolve => { release = resolve; });
    const handling = new Promise<void>(resolve => { entered = resolve; });
    let finished = false;
    type Item = { id: string; attempt: number };
    const source: WorkSource<Item> = {
      async claim() { order.push("claim"); return [{ id: "job", attempt: 0 }]; },
      async start(item) { order.push("start"); return { ...item, attempt: 1 }; },
      async settle() { order.push("settle"); },
    };
    const binding = createWorkerRuntime({ source }).bind({ schedules: [], async handle(items) {
      order.push("handle"); entered(); await held;
      return new Map(items.map(item => [item.id, { status: "done" as const }]));
    } });
    const running = runWorkerLoop({ signal: controller.signal, idleMs: 60_000, tick: async () => {
      const result = await workerTick({ stages: ["first", "second"],
        gate: async () => !controller.signal.aborted,
        poll: async stage => { order.push(stage); return binding.tick(controller.signal); },
        tick: async () => { order.push("side"); },
      });
      return result.claimed;
    } }).then(() => { finished = true; order.push("cleanup"); });
    await handling;
    controller.abort();
    await Promise.resolve();
    expect(finished).toBe(false);
    release();
    await running;
    expect(order).toEqual(["first", "claim", "start", "handle", "settle", "cleanup"]);
  });

  test("shutdown interrupts an idle wait and prevents another cycle", async () => {
    const controller = new AbortController();
    let ticks = 0;
    const timer = setTimeout(() => controller.abort(), 10);
    try {
      await runWorkerLoop({ signal: controller.signal, idleMs: 60_000, tick: async () => { ticks++; return 0; } });
      expect(ticks).toBe(1);
    } finally { clearTimeout(timer); }
  }, 1_000);

  test("side scheduling stays behind the live gate after stage bindings", async () => {
    const controller = new AbortController();
    const seen: string[] = [];
    let cycles = 0;
    await runWorkerLoop({ signal: controller.signal, idleMs: 0, tick: async () => {
      const result = await workerTick({ stages: ["a", "b"], gate: async () => true,
        poll: async stage => { seen.push(stage); return 0; },
        tick: async () => { seen.push("side"); if (++cycles === 2) controller.abort(); },
      });
      return result.claimed;
    } });
    expect(seen).toEqual(["a", "b", "side", "a", "b", "side"]);
  });

  test("one-shot mode runs exactly one cycle and never enters the idle wait", async () => {
    const controller = new AbortController();
    let ticks = 0;
    await runWorkerLoop({
      signal: controller.signal,
      idleMs: 60_000,
      runOnce: true,
      tick: async () => { ticks++; return 0; },
    });
    expect(ticks).toBe(1);
  }, 1_000);

  test("one-shot mode cannot succeed when shutdown wins before its only cycle", async () => {
    const controller = new AbortController();
    controller.abort();
    let ticks = 0;
    await expect(runWorkerLoop({
      signal: controller.signal,
      idleMs: 60_000,
      runOnce: true,
      tick: async () => { ticks++; return 0; },
    })).rejects.toThrow("worker_run_once_aborted");
    expect(ticks).toBe(0);
  });

  test("one-shot mode admits only a stage-free worker with a side tick", () => {
    const tick = async () => {};
    expect(() => assertWorkerRunMode({ runOnce: true, stages: [], tick })).not.toThrow();
    expect(() => assertWorkerRunMode({ stages: ["summary"], tick })).not.toThrow();
    expect(() => assertWorkerRunMode({ runOnce: true, stages: ["summary"], tick }))
      .toThrow("worker_run_once_requires_stage_free_tick");
    expect(() => assertWorkerRunMode({ runOnce: true, stages: [] }))
      .toThrow("worker_run_once_requires_stage_free_tick");
  });
});

describe("workerAdapterEntry", () => {
  test("defaults to postgres, and the writer admits opensearch", async () => {
    const { workerAdapterEntry } = await import("../worker.ts");
    const { validateAdapterEnv } = await import("@rhc/adapters/registry.ts");
    const env = { SEARCH_INDEX_BACKEND: "opensearch" };
    expect(() => validateAdapterEnv(env, workerAdapterEntry({}))).toThrow();
    expect(validateAdapterEnv(env, workerAdapterEntry({ searchBackends: ["postgres", "opensearch"] })).search).toBe("opensearch");
  });
});

describe("handlerBeat", () => {
  const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
  const opts = { maxFailures: 5, maxTickAgeMs: 50 };

  test("a long message stays live while it runs, within its cap", async () => {
    const h = { lastTickAt: 0, consecutiveDbFailures: 0, ready: true };
    const stop = handlerBeat(h, 1_000, 10);
    await sleep(120);
    expect(healthVerdict(h, Date.now(), opts).ok).toBe(true);
    stop();
  });

  test("a handler hung past its cap is still reported loop_stalled", async () => {
    const h = { lastTickAt: 0, consecutiveDbFailures: 0, ready: true };
    const stop = handlerBeat(h, 30, 10);
    await sleep(150);
    expect(healthVerdict(h, Date.now(), opts)).toEqual({ ok: false, reason: "loop_stalled" });
    stop();
  });

  test("stop ends the beat", async () => {
    const h = { lastTickAt: 0 };
    const stop = handlerBeat(h, 10_000, 10);
    stop();
    const at = h.lastTickAt;
    await sleep(60);
    expect(h.lastTickAt).toBe(at);
  });
});
