/** canonical-snapshot-cache.ts: shared per-generation snapshots and the content-addressed chunk body cache. */
import { describe, expect, test } from "bun:test";
import { ChunkBodies, SharedSnapshots } from "../canonical-snapshot-cache.ts";

const never = () => new AbortController().signal;
const options = { maxBytes: 100, buildDeadlineMs: 60_000, maxBuilds: 4, superseded: () => new Error("superseded") };
function deferred<T>() {
  let resolve!: (v: T) => void, reject!: (e: unknown) => void;
  const promise = new Promise<T>((res, rej) => { resolve = res; reject = rej; });
  return { promise, resolve, reject };
}

describe("SharedSnapshots", () => {
  test("a failed shared read rejects its waiters and leaves no unhandled rejection", async () => {
    const unhandled: unknown[] = [];
    const listen = (reason: unknown) => unhandled.push(reason);
    process.on("unhandledRejection", listen);
    try {
      const cache = new SharedSnapshots<string>(options);
      const build = async () => { await new Promise((r) => setTimeout(r, 1)); throw new Error("read failed"); };
      const settled = await Promise.allSettled([cache.get("s", "s@g1", build, never()), cache.get("s", "s@g1", build, never())]);
      expect(settled.map((r) => r.status === "rejected" && (r.reason as Error).message)).toEqual(["read failed", "read failed"]);
      await new Promise((r) => setTimeout(r, 10));
      expect(unhandled).toEqual([]);
    } finally { process.off("unhandledRejection", listen); }
  });

  test("concurrent callers of one key share one build; a later caller is served the kept value", async () => {
    const cache = new SharedSnapshots<string>(options);
    let builds = 0;
    const gate = deferred<void>();
    const build = async () => { builds++; await gate.promise; return { value: "v1", cost: 10 }; };
    const a = cache.get("s", "s@g1", build, never()), b = cache.get("s", "s@g1", build, never());
    gate.resolve();
    expect(await a).toBe("v1");
    expect(await b).toBe("v1");
    expect(await cache.get("s", "s@g1", build, never())).toBe("v1");
    expect(builds).toBe(1);
    expect(cache.stats).toEqual({ entries: 1, bytes: 10, running: 0 });
  });

  test("a caller's abort ends only its own wait: the build goes on and the next caller gets it", async () => {
    const cache = new SharedSnapshots<string>(options);
    const gate = deferred<void>();
    let buildSignal: AbortSignal | undefined;
    const caller = new AbortController();
    const first = cache.get("s", "s@g1", async (signal) => { buildSignal = signal; await gate.promise; return { value: "v1", cost: 1 }; }, caller.signal);
    caller.abort(new Error("request deadline"));
    await expect(first).rejects.toThrow("request deadline");
    expect(buildSignal!.aborted).toBe(false);
    gate.resolve();
    expect(await cache.get("s", "s@g1", async () => { throw new Error("must not rebuild"); }, never())).toBe("v1");
  });

  test("the build deadline aborts the shared read; a failure is not kept and the next caller rebuilds", async () => {
    const cache = new SharedSnapshots<string>({ ...options, buildDeadlineMs: 20 });
    const failed = cache.get("s", "s@g1", (signal) => new Promise((_, reject) => signal.addEventListener("abort", () => reject(signal.reason))), never());
    await expect(failed).rejects.toThrow("canonical snapshot build deadline");
    expect(cache.stats.running).toBe(0);
    expect(await cache.get("s", "s@g1", async () => ({ value: "v2", cost: 1 }), never())).toBe("v2");
  });

  test("a newer generation of a group replaces the older one; other groups stay", async () => {
    const cache = new SharedSnapshots<string>(options);
    await cache.get("s", "s@g1", async () => ({ value: "g1", cost: 10 }), never());
    await cache.get("t", "t@g1", async () => ({ value: "t1", cost: 10 }), never());
    await cache.get("s", "s@g2", async () => ({ value: "g2", cost: 20 }), never());
    expect(cache.stats).toEqual({ entries: 2, bytes: 30, running: 0 });
    let rebuilt = false;
    expect(await cache.get("s", "s@g1", async () => { rebuilt = true; return { value: "g1'", cost: 10 }; }, never())).toBe("g1'");
    expect(rebuilt).toBe(true);
  });

  test("drop forgets every kept value of a group", async () => {
    const cache = new SharedSnapshots<string>(options);
    await cache.get("s", "s@g1", async () => ({ value: "g1", cost: 10 }), never());
    await cache.get("t", "t@g1", async () => ({ value: "t1", cost: 10 }), never());
    cache.drop("s");
    expect(cache.stats).toEqual({ entries: 1, bytes: 10, running: 0 });
  });

  test("a read that observed a newer generation is kept under it, and its waiters are refused, not handed it", async () => {
    const cache = new SharedSnapshots<string>(options);
    const gate = deferred<void>();
    const build = async () => { await gate.promise; return { value: "g2", cost: 1, key: "s@g2" }; };
    const both = Promise.allSettled([cache.get("s", "s@g1", build, never()), cache.get("s", "s@g1", build, never())]);
    gate.resolve();
    expect((await both).map((r) => r.status === "rejected" && (r.reason as Error).message)).toEqual(["superseded", "superseded"]);
    expect(await cache.get("s", "s@g2", async () => { throw new Error("must not rebuild"); }, never())).toBe("g2");
    // Unshared (past maxBuilds) as well.
    const one = new SharedSnapshots<string>({ ...options, maxBuilds: 0 });
    await expect(one.get("s", "s@g1", async () => ({ value: "g2", cost: 1, key: "s@g2" }), never())).rejects.toThrow("superseded");
  });

  test("least recently used is evicted past the byte budget; a value over the whole budget is served, not kept", async () => {
    const cache = new SharedSnapshots<string>(options);
    await cache.get("a", "a", async () => ({ value: "a", cost: 40 }), never());
    await cache.get("b", "b", async () => ({ value: "b", cost: 40 }), never());
    await cache.get("a", "a", async () => ({ value: "x", cost: 40 }), never()); // touch a
    await cache.get("c", "c", async () => ({ value: "c", cost: 40 }), never()); // evicts b
    expect(cache.stats).toEqual({ entries: 2, bytes: 80, running: 0 });
    expect(await cache.get("a", "a", async () => ({ value: "a'", cost: 1 }), never())).toBe("a");
    expect(await cache.get("big", "big", async () => ({ value: "big", cost: 101 }), never())).toBe("big");
    expect(cache.stats.entries).toBe(2);
  });

  test("past maxBuilds a caller reads on its own under its own signal, unshared", async () => {
    const cache = new SharedSnapshots<string>({ ...options, maxBuilds: 1 });
    const gate = deferred<void>();
    const first = cache.get("a", "a", async () => { await gate.promise; return { value: "a", cost: 1 }; }, never());
    const caller = new AbortController();
    let seen: AbortSignal | undefined;
    expect(await cache.get("b", "b", async (signal) => { seen = signal; return { value: "b", cost: 1 }; }, caller.signal)).toBe("b");
    expect(seen).toBe(caller.signal);
    gate.resolve();
    await first;
    expect(cache.stats.entries).toBe(1); // b was not kept
  });
});

describe("ChunkBodies", () => {
  test("the key binds object key, stored digest, scrub marker and reader maximum", () => {
    const k = ChunkBodies.key("p/k.zst", "a".repeat(64), { ruleset: "r", version: 1 }, 2);
    expect(ChunkBodies.key("p/k.zst", "b".repeat(64), { ruleset: "r", version: 1 }, 2)).not.toBe(k);
    expect(ChunkBodies.key("p/k.zst", "a".repeat(64), { ruleset: "r", version: 2 }, 2)).not.toBe(k);
    expect(ChunkBodies.key("p/k.zst", "a".repeat(64), { ruleset: "r", version: 1 }, undefined)).not.toBe(k);
    expect(ChunkBodies.key("p/other.zst", "a".repeat(64), { ruleset: "r", version: 1 }, 2)).not.toBe(k);
  });

  test("bounded by bytes, least recently used first; a body over the budget is not kept", () => {
    const cache = new ChunkBodies(10);
    cache.set("a", new Uint8Array(4));
    cache.set("b", new Uint8Array(4));
    cache.get("a");
    cache.set("c", new Uint8Array(4));
    expect(cache.get("b")).toBeUndefined();
    expect(cache.get("a")).toBeDefined();
    expect(cache.stats).toEqual({ entries: 2, bytes: 8 });
    cache.set("huge", new Uint8Array(11));
    expect(cache.get("huge")).toBeUndefined();
  });
});
