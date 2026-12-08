/**
 * Summary-worker liveness (incident 2026-11-28: bob-costas 0/2 READY, liveness-killed with
 * /healthz loop_stalled while a large read ran): the input read must keep the event loop live
 * and must finish or fail in-process within BOB_COSTAS_READ_DEADLINE_MS, including for delivery-
 * envelope sessions, which are always read whole whatever the sampling caps.
 */
import { describe, expect, test } from "bun:test";
import { zstdCompressSync } from "node:zlib";
import { rawChunkKey } from "../../shared/vendor.ts";
import { handlerBeat, serveHealth } from "../../shared/worker.ts";
import { DEFAULT_SUMMARY_INPUT_CAPS, readSessionDigest, type SummaryInputCaps } from "../session-input.ts";
import { DigestBuilder } from "../summarizer.ts";
import { deliveredSession } from "./fixtures/delivery-envelopes.ts";

const loc = { workspaceId: "w", machineId: "m", harness: "claude", sessionId: "s1", startDate: "2026-11-16" };
const ON: SummaryInputCaps = { ...DEFAULT_SUMMARY_INPUT_CAPS, sampling: true };
const user = (text: string) => JSON.stringify({ type: "user", message: { role: "user", content: text } });

function session(count: number, body: (i: number) => string) {
  const chunks = Array.from({ length: count }, (_, i) => ({ seq: i, start_offset: i, sha256_8: i.toString(16).padStart(8, "0"), bytes: Buffer.byteLength(body(i)) }));
  const seqOf = new Map(chunks.map((c) => [String(rawChunkKey(loc, c.seq, c.start_offset, c.sha256_8, "jsonl")), c.seq]));
  const fetched: number[] = [];
  const store = {
    get: async (key: unknown) => {
      const i = seqOf.get(String(key))!;
      fetched.push(i);
      return new Blob([zstdCompressSync(Buffer.from(body(i)))]).stream();
    },
  };
  const manifest = {
    session: { harness: "claude", workspace_id: "w", machine_id: "m", session_id: "s1", started_at: "2026-11-16T00:00:00Z" },
    raw: { format: "jsonl", scrub: { ruleset: "r", version: 1 }, chunks },
  };
  return { manifest: manifest as never, store: store as never, fetched };
}

describe("event loop stays live during a large read", () => {
  test("one 150,000-line chunk: at most a bounded number of lines are parsed per event-loop turn (it yields every 2,000 lines)", async () => {
    const lines = Array.from({ length: 150_000 }, (_, i) => user(`turn ${i} ` + "x".repeat(40))).join("\n") + "\n";
    const s = session(1, () => lines);
    // Count the parser's actual WORK per event-loop turn (DigestBuilder.addLine calls between setImmediate turns),
    // not wall-clock gaps: a preemption, GC pause or slow storage await on a loaded CI runner changes timings but not
    // how many lines one synchronous stretch parses. A reader that never yields parses all 150,000 in one turn.
    const proto = DigestBuilder.prototype as unknown as { addLine: (this: DigestBuilder, line: string) => unknown };
    const addLine = proto.addLine;
    let sinceTurn = 0, maxPerTurn = 0, done = false;
    proto.addLine = function (this: DigestBuilder, line: string) { sinceTurn++; return addLine.call(this, line); };
    const turn = () => { maxPerTurn = Math.max(maxPerTurn, sinceTurn); sinceTurn = 0; if (!done) setImmediate(turn); };
    setImmediate(turn);
    try {
      const result = await readSessionDigest({ manifest: s.manifest, location: loc, store: s.store });
      expect(result.userTurnCount).toBe(150_000);
    } finally {
      done = true;
      maxPerTurn = Math.max(maxPerTurn, sinceTurn); // the final batch, after the last observed turn
      proto.addLine = addLine;
    }
    expect(maxPerTurn).toBeGreaterThan(0);
    expect(maxPerTurn).toBeLessThanOrEqual(4_000); // LINES_PER_YIELD is 2,000; 2x slack for batch edges
  });
});

describe("the worker's real /healthz stays 200 while a 32 MiB chunk is read", () => {
  test("probes every 5 ms during a ~31 MiB chunk all answer 200 within 1 s", async () => {
    // Just under the 32 MiB per-chunk cap (DEFAULT_SUMMARY_INPUT_CAPS.maxChunkBytes), so the chunk is read, not refused.
    const line = user("y".repeat(200));
    const count = Math.floor((DEFAULT_SUMMARY_INPUT_CAPS.maxChunkBytes - 1024 * 1024) / (Buffer.byteLength(line) + 1));
    const body = Array.from({ length: count }, () => line).join("\n") + "\n";
    expect(Buffer.byteLength(body)).toBeLessThan(DEFAULT_SUMMARY_INPUT_CAPS.maxChunkBytes);
    expect(Buffer.byteLength(body)).toBeGreaterThan(30 * 1024 * 1024);
    const s = session(1, () => body);
    const health = { ready: true, lastTickAt: Date.now(), consecutiveDbFailures: 0 };
    const server = serveHealth(health, 0);
    await new Promise<void>((r) => (server.listening ? r() : server.once("listening", () => r())));
    const port = (server.address() as { port: number }).port;
    const stopBeat = handlerBeat(health, 10 * 60_000, 1_000); // as the worker beats while a handler runs
    const probes: Array<{ status: number; ms: number }> = [];
    let reading = true;
    let duringRead = 0;
    const prober = (async () => {
      while (reading) {
        const t0 = performance.now();
        const status = await fetch(`http://127.0.0.1:${port}/healthz`, { signal: AbortSignal.timeout(1_000) })
          .then((r) => r.status).catch(() => 0);
        probes.push({ status, ms: performance.now() - t0 });
        await new Promise((r) => setTimeout(r, 5));
      }
    })();
    try {
      while (probes.length === 0) await new Promise((r) => setTimeout(r, 1)); // the probe loop is live before the read
      const before = probes.length;
      const result = await readSessionDigest({ manifest: s.manifest, location: loc, store: s.store });
      duringRead = probes.length - before;
      expect(result.userTurnCount).toBe(count);
    } finally {
      reading = false;
      await prober;
      stopBeat();
      server.close();
    }
    expect(duringRead).toBeGreaterThanOrEqual(1); // at least one probe was answered while the read ran
    // 0 = the 1 s probe timeout fired: the read starved /healthz, as in the 2026-11-28 incident.
    expect(probes.filter((p) => p.status !== 200)).toEqual([]);
    expect(Math.max(...probes.map((p) => p.ms))).toBeLessThan(1_000);
  }, 120_000);
});

describe("read deadline", () => {
  const many = () => session(400, (i) => user(`turn ${i}`) + "\n");
  test("already past on a FIRST delivery: retryable summary_read_deadline before any chunk is fetched", async () => {
    const s = many();
    await expect(readSessionDigest({ manifest: s.manifest, location: loc, store: s.store, deadlineAt: 1_000, now: () => 2_000, attempt: 1 }))
      .rejects.toMatchObject({ code: "summary_read_deadline", retryable: true });
    expect(s.fetched).toEqual([]);
  });
  test("passed mid-read on a REDELIVERY: still retryable (the queue backs off and dead-letters at maxAttempts), and the read stops early", async () => {
    const s = many();
    let t = 0;
    await expect(readSessionDigest({ manifest: s.manifest, location: loc, store: s.store, deadlineAt: 50, now: () => t++, attempt: 2 }))
      .rejects.toMatchObject({ code: "summary_read_deadline", retryable: true });
    expect(s.fetched.length).toBeGreaterThan(0);
    expect(s.fetched.length).toBeLessThan(400);
  });
  test("within the deadline: the digest is unchanged", async () => {
    const s = many();
    const d = await readSessionDigest({ manifest: s.manifest, location: loc, store: s.store, deadlineAt: Date.now() + 60_000, attempt: 3 });
    expect(d.userTurnCount).toBe(400);
  });
  test("DELIVERY-ENVELOPE session, sampling ON (always read whole): the deadline still bounds it", async () => {
    // Envelope sessions bypass the sampling caps (read whole so no tombstone or later revision is missed),
    // so BOB_COSTAS_INPUT_SAMPLING cannot bound them; only the deadline does.
    const s = session(300, () => deliveredSession.join("\n") + "\n");
    let t = 0;
    await expect(readSessionDigest({ manifest: s.manifest, location: loc, store: s.store, caps: { ...ON, maxChunks: 2 }, deadlineAt: 40, now: () => t++, attempt: 2 }))
      .rejects.toMatchObject({ code: "summary_read_deadline", retryable: true });
    expect(s.fetched.length).toBeGreaterThan(2); // past the 2-chunk sample: read whole
    expect(s.fetched.length).toBeLessThan(300);  // but stopped by the deadline
  });
});

describe("read deadline bounds the GET and the body drain (review HOLD f01380f8)", () => {
  const manifestOf = (n: number) => session(n, (i) => user(`turn ${i}`) + "\n").manifest;
  test("a never-settling GET on a redelivery: rejects at the deadline (not left pending); a late GET's stream is cancelled", async () => {
    let cancelled = 0; let release!: (v: unknown) => void;
    const store = {
      get: () => new Promise((resolve) => { release = resolve; }), // never settles on its own
    };
    const t0 = performance.now();
    await expect(readSessionDigest({ manifest: manifestOf(3), location: loc, store: store as never, deadlineAt: Date.now() + 20, attempt: 2 }))
      .rejects.toMatchObject({ code: "summary_read_deadline", retryable: true });
    expect(performance.now() - t0).toBeLessThan(1_000);
    // The GET settles after the read gave up: nothing drains it, so its stream is cancelled.
    release(new ReadableStream({ start() {}, cancel() { cancelled++; } }));
    await new Promise((r) => setTimeout(r, 10));
    expect(cancelled).toBe(1);
  });
  test("a never-settling body DRAIN: rejects at the deadline and cancels the stream", async () => {
    let cancelled = 0;
    const store = { get: async () => new ReadableStream({ start() {}, cancel() { cancelled++; } }) }; // body never ends
    await expect(readSessionDigest({ manifest: manifestOf(2), location: loc, store: store as never, deadlineAt: Date.now() + 20, attempt: 2 }))
      .rejects.toMatchObject({ code: "summary_read_deadline", retryable: true });
    await new Promise((r) => setTimeout(r, 10));
    expect(cancelled).toBe(1);
  });
  test("a one-line FINAL GET that moves the clock 0 -> 200 across deadline 100: no digest is returned", async () => {
    const s = session(1, () => user("only turn") + "\n");
    let clock = 0;
    const store = { get: async (k: unknown) => { const body = await (s.store as unknown as { get: (k: unknown) => Promise<unknown> }).get(k); clock = 200; return body; } };
    await expect(readSessionDigest({ manifest: s.manifest, location: loc, store: store as never, deadlineAt: 100, now: () => clock, attempt: 2 }))
      .rejects.toMatchObject({ code: "summary_read_deadline", retryable: true });
  });
});

describe("a refused chunk body whose cancel() never settles (review HOLD 1dd9391b)", () => {
  const neverCancel = () => {
    let invoked = 0;
    const body = { cancel: () => { invoked++; return new Promise(() => {}); } } as unknown as ReadableStream<Uint8Array>;
    return { body, invoked: () => invoked };
  };
  test("readerChunkBody: the policy refusal is thrown at once and the cancel is started, not awaited", async () => {
    const { readerChunkBody } = await import("../../../packages/pipeline/src/lib/scrub-engine/reader-policy.ts");
    const b = neverCancel();
    const object = { meta: { metadata: { "scrub-ruleset": "relayhistory-scrub", "scrub-version": "11" } }, body: b.body };
    const t0 = performance.now();
    await expect(readerChunkBody(object as never, { ruleset: "relayhistory-scrub", version: 8 }, 8))
      .rejects.toMatchObject({ code: "scrub_ruleset_unsupported", retryable: false });
    expect(performance.now() - t0).toBeLessThan(500);
    expect(b.invoked()).toBe(1);
  });
  test("production read path (readerMaxRuleset 8, manifest marker v8, object metadata v11), 40 ms deadline: rejects with the POLICY refusal promptly, never pending", async () => {
    const b = neverCancel();
    const s = session(2, (i) => user(`turn ${i}`) + "\n");
    const manifest = { ...(s.manifest as object), raw: { ...(s.manifest as { raw: object }).raw, scrub: { ruleset: "relayhistory-scrub", version: 8 } } };
    const store = { getObject: async () => ({ meta: { metadata: { "scrub-ruleset": "relayhistory-scrub", "scrub-version": "11" } }, body: b.body }) };
    const t0 = performance.now();
    await expect(readSessionDigest({ manifest: manifest as never, location: loc, store: store as never, readerMaxRuleset: 8, deadlineAt: Date.now() + 40, attempt: 2 }))
      .rejects.toMatchObject({ code: "scrub_ruleset_unsupported", retryable: false });
    expect(performance.now() - t0).toBeLessThan(250);
    expect(b.invoked()).toBe(1);
  });
});

describe("BOB_COSTAS_READ_DEADLINE_MS parsing (d5 review)", () => {
  test("blank or whitespace is unset (150 s), not 0; out-of-range values are clamped to 10-240 s; garbage is the default", async () => {
    const { readDeadlineMs } = await import("../handler.ts");
    expect(readDeadlineMs({}, {})).toBe(150_000);
    expect(readDeadlineMs({}, { BOB_COSTAS_READ_DEADLINE_MS: "" })).toBe(150_000);
    expect(readDeadlineMs({}, { BOB_COSTAS_READ_DEADLINE_MS: "   " })).toBe(150_000);
    expect(readDeadlineMs({}, { BOB_COSTAS_READ_DEADLINE_MS: "60000" })).toBe(60_000);
    expect(readDeadlineMs({}, { BOB_COSTAS_READ_DEADLINE_MS: "1" })).toBe(10_000);
    expect(readDeadlineMs({}, { BOB_COSTAS_READ_DEADLINE_MS: "999999" })).toBe(240_000);
    expect(readDeadlineMs({}, { BOB_COSTAS_READ_DEADLINE_MS: "soon" })).toBe(150_000);
  });
});

describe("deadline covers finalization (review HOLD b61a4812e)", () => {
  test("a read whose clock crosses the deadline inside DigestBuilder.finish() returns no digest", async () => {
    const { DigestBuilder } = await import("../summarizer.ts");
    const s = session(2, (i) => user(`turn ${i}`) + "\n");
    let t = 1_000_000;
    const finish = DigestBuilder.prototype.finishCooperative;
    DigestBuilder.prototype.finishCooperative = function (this: InstanceType<typeof DigestBuilder>, ...a: unknown[]) {
      t += 60_000; // finalization runs past the deadline
      return (finish as (...x: unknown[]) => unknown).apply(this, a) as never;
    } as never;
    try {
      await expect(readSessionDigest({ manifest: s.manifest, location: loc, store: s.store, deadlineAt: t + 10_000, attempt: 2, now: () => t }))
        .rejects.toMatchObject({ code: "summary_read_deadline", retryable: true });
    } finally {
      DigestBuilder.prototype.finishCooperative = finish;
    }
  });
});

describe("cooperative finalization (review HOLD b61a4812e)", () => {
  test("finishCooperative yields during a large envelope fold and returns exactly finish()'s digest", async () => {
    const { DigestBuilder } = await import("../summarizer.ts");
    const { envelope, sessionEvent } = await import("./fixtures/delivery-envelopes.ts");
    const lines = Array.from({ length: 9_000 }, (_, i) => envelope("session_event", `u${i}`, sessionEvent(i, i % 2 ? "assistant" : "user", `turn ${i}`)));
    const sync = new DigestBuilder("claude");
    const coop = new DigestBuilder("claude");
    for (const l of lines) { sync.addLine(l); coop.addLine(l); }
    let pauses = 0;
    const digest = await coop.finishCooperative(async () => { pauses += 1; }, 2_000);
    expect(digest).toEqual(sync.finish());
    // Stepped throughout: the settle's runs and merges and the digest loop each pause.
    expect(pauses).toBeGreaterThan(Math.floor(9_000 / 2_000));
  });

  test("the stepped settle keeps every synchronous block bounded at 200,000 envelopes, with output identical to finish()", async () => {
    const { DigestBuilder } = await import("../summarizer.ts");
    const { envelope, sessionEvent } = await import("./fixtures/delivery-envelopes.ts");
    // Out-of-order event times and duplicate times exercise the merge's ordering and tie stability.
    const lines = Array.from({ length: 200_000 }, (_, i) =>
      envelope("session_event", `u${i}`, sessionEvent((i * 7919) % 50_000, i % 2 ? "assistant" : "user", `turn ${i}`)));
    const sync = new DigestBuilder("claude");
    const coop = new DigestBuilder("claude");
    for (const l of lines) { sync.addLine(l); coop.addLine(l); }
    // Count the settle's actual WORK per synchronous block (between consecutive pause() calls), not wall-clock gaps:
    // a preemption, GC pause or scheduler delay on a loaded CI runner changes timings (one run measured a 340 ms
    // gap against a 250 ms bound) but not how much one block does. Each held envelope is wrapped in a Proxy that
    // records which envelopes, and how many of their fields, the current block reads. A settle that never yields
    // (or sorts the whole fold in one step) touches all 200,000 envelopes in one block.
    const every = 2_000;
    const held = coop as unknown as { strict: Map<string, object> | null; fallback: Map<string, object> };
    const all = new Set<object>();
    let touched = new Set<object>(), reads = 0, maxTouched = 0, maxReads = 0;
    const counting: ProxyHandler<object> = {
      get(target, prop, receiver) { touched.add(target); all.add(target); reads += 1; return Reflect.get(target, prop, receiver); },
    };
    for (const fold of [held.strict, held.fallback]) for (const [key, record] of fold ?? []) fold!.set(key, new Proxy(record, counting));
    const endBlock = () => {
      maxTouched = Math.max(maxTouched, touched.size); maxReads = Math.max(maxReads, reads);
      touched = new Set(); reads = 0;
    };
    const digest = await coop.finishCooperative(async () => { endBlock(); await new Promise((r) => setImmediate(r)); }, every);
    endBlock(); // the final block, after the last pause
    expect(digest).toEqual(sync.finish());
    // Every envelope was read through the counter, so the per-block bounds below cover all of the settle's work.
    expect(all.size).toBe(200_000);
    // Distinct envelopes per block: at most `every` per phase step; 2x slack for a block spanning a phase boundary.
    expect(maxTouched).toBeLessThanOrEqual(2 * every);
    // Field reads per block: a run sort of `every` envelopes is O(every * log2(every)) comparisons, the largest step;
    // the bound is independent of the session's size (the unstepped settle reads millions in one block).
    expect(maxReads).toBeLessThanOrEqual(4 * every * Math.ceil(Math.log2(every)));
  }, 60_000);
});

describe("stepped settle: deterministic per-step bounds (review HOLD a0fb9f09 MAJOR 2)", () => {
  /** Steps a generator to completion, returning how many input items were read between consecutive yields. */
  function readsPerStep<R>(gen: Generator<void, R, void>, reads: () => number): { perStep: number[]; result: R } {
    const perStep: number[] = [];
    let before = reads();
    for (;;) {
      const next = gen.next();
      perStep.push(reads() - before);
      before = reads();
      if (next.done) return { perStep, result: next.value };
    }
  }
  function counted<T>(items: readonly T[]) {
    let n = 0;
    return { iter: { *[Symbol.iterator]() { for (const x of items) { n += 1; yield x; } } }, reads: () => n };
  }

  test("filterSteps reads at most `every` items per step and keeps exactly filter()'s items", async () => {
    const { filterSteps } = await import("../summarizer.ts");
    const items = Array.from({ length: 32_000 }, (_, i) => i);
    const { iter, reads } = counted(items);
    const { perStep, result } = readsPerStep(filterSteps(iter, (x) => x % 3 !== 0, 2_000), reads);
    expect(Math.max(...perStep)).toBeLessThanOrEqual(2_000);
    expect(result).toEqual(items.filter((x) => x % 3 !== 0));
  });

  test("relayhistoryNewestAcrossOriginsSteps reads at most `every` records per step, same result as the sync fold", async () => {
    const { relayhistoryNewestAcrossOrigins, relayhistoryNewestAcrossOriginsSteps } = await import("@rhc/lib/pipeline/relayhistory-transform.ts");
    const records = Array.from({ length: 32_000 }, (_, i) => ({
      kind: "session_event", record_id: `r${i % 16_000}`, accepted_seq: String(i), origin: i < 16_000 ? "a" : "b",
    })) as unknown as Parameters<typeof relayhistoryNewestAcrossOrigins>[0] extends Iterable<infer T> ? T[] : never;
    const { iter, reads } = counted(records);
    const { perStep, result } = readsPerStep(relayhistoryNewestAcrossOriginsSteps(iter, 2_000), reads);
    expect(Math.max(...perStep)).toBeLessThanOrEqual(2_000);
    expect(result).toEqual(relayhistoryNewestAcrossOrigins(records));
  });

  test("relayhistoryNewestAcrossOriginsSteps folds ONE record_id with 32,000 contenders in steps (<= every comparisons per step), same winner as sync", async () => {
    const transform = await import("@rhc/lib/pipeline/relayhistory-transform.ts");
    // Equal acceptance on a pair keeps first-wins; the highest acceptance is in the middle, so the winner is not trivial.
    const records = Array.from({ length: 32_000 }, (_, i) => ({
      kind: "session_event", record_id: "one", accepted_seq: String(i === 16_000 ? 999_999 : i - (i % 2)), origin: `o${i}`,
    })) as unknown as Parameters<typeof transform.relayhistoryNewestAcrossOrigins>[0] extends Iterable<infer T> ? T[] : never;
    // Count acceptance reads (two per lastAccepted comparison) through a getter, per step.
    let reads = 0;
    const counted = records.map((r) => {
      const seq = (r as { accepted_seq: string }).accepted_seq;
      return Object.defineProperty({ ...r }, "accepted_seq", { get() { reads += 1; return seq; }, enumerable: true });
    }) as typeof records;
    const gen = transform.relayhistoryNewestAcrossOriginsSteps(counted, 2_000);
    let before = 0, maxReads = 0;
    let next = gen.next();
    for (;;) { maxReads = Math.max(maxReads, reads - before); before = reads; if (next.done) break; next = gen.next(); }
    reads = 0;
    const sync = transform.relayhistoryNewestAcrossOrigins(records);
    expect(next.value).toEqual(sync);
    expect((next.value[0] as { origin: string }).origin).toBe("o16000");
    // lastAccepted reads accepted_seq at most 4 times per comparison; at most `every` comparisons per step.
    expect(maxReads).toBeLessThanOrEqual(4 * 2_000);
  });

  test("relayhistoryNewestAcrossOriginsSteps keeps refusing a contended id with a missing acceptance", async () => {
    const transform = await import("@rhc/lib/pipeline/relayhistory-transform.ts");
    const records = [
      { kind: "session_event", record_id: "x", accepted_seq: "1", origin: "a" },
      { kind: "session_event", record_id: "x", origin: "b" },
    ] as unknown as Parameters<typeof transform.relayhistoryNewestAcrossOrigins>[0] extends Iterable<infer T> ? T[] : never;
    expect(() => transform.relayhistoryNewestAcrossOrigins(records)).toThrow();
    const gen = transform.relayhistoryNewestAcrossOriginsSteps(records, 1);
    expect(() => { while (!gen.next().done); }).toThrow();
  });

  test("stableSortSteps places at most `every` items per merge step on ORDERED input (tails included), equal to a stable sort", async () => {
    const { stableSortSteps } = await import("../summarizer.ts");
    const every = 2_000;
    for (const [label, items] of [
      ["ordered", Array.from({ length: 32_000 }, (_, i) => ({ k: i, i }))],
      ["reversed", Array.from({ length: 32_000 }, (_, i) => ({ k: 32_000 - i, i }))],
      ["ties", Array.from({ length: 32_000 }, (_, i) => ({ k: i % 7, i }))],
    ] as const) {
      const cmp = (a: { k: number }, b: { k: number }) => a.k - b.k;
      let yields = 0;
      const gen = stableSortSteps(items, cmp, every);
      let next = gen.next();
      while (!next.done) { yields += 1; next = gen.next(); }
      expect(next.value, label).toEqual(items.slice().sort(cmp));
      // 16 run sorts, then 4 merge levels each placing all 32,000 items: at least 16 yields per level when every
      // tail copy is stepped too. Before the fix an ordered merge copied the whole right run in one block.
      expect(yields, label).toBeGreaterThanOrEqual(16 + 4 * 16);
    }
  });

  test("finishCooperative pauses through every settle phase on ordered input (fold, filter, sort, digest)", async () => {
    const { DigestBuilder } = await import("../summarizer.ts");
    const { envelope, sessionEvent } = await import("./fixtures/delivery-envelopes.ts");
    const lines = Array.from({ length: 32_000 }, (_, i) => envelope("session_event", `u${i}`, sessionEvent(i, i % 2 ? "assistant" : "user", `turn ${i}`)));
    const sync = new DigestBuilder("claude");
    const coop = new DigestBuilder("claude");
    for (const l of lines) { sync.addLine(l); coop.addLine(l); }
    let pauses = 0;
    const digest = await coop.finishCooperative(async () => { pauses += 1; }, 2_000);
    expect(digest).toEqual(sync.finish());
    // fold (32k records + 32k groups) 32, filter 16, run sorts 16, merges 4 x 16, digest loop 16 = 144.
    expect(pauses).toBeGreaterThanOrEqual(144);
  }, 60_000);
});
