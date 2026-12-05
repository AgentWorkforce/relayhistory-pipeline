/**
 * SEARCH_INDEX_SKIP_CURRENT_ENABLED must not acknowledge an already-current queue event while either hosted
 * completion-state key still owes work. Synthetic PGlite/in-memory hosted services only.
 */
import { createHash } from "node:crypto";
import { afterAll, afterEach, beforeAll, describe, expect, test } from "bun:test";
import { objectKey } from "../../shared/vendor.ts";
import { SCOPE } from "../../session-read-api/__tests__/stream-fixture.ts";
import { SESSION_STATE_TABLE } from "../vendor/search-index/schema.ts";
import { captureLogs } from "./search-index-skip-flags-harness.ts";
import { closeReplayTemplate, warmReplayTemplate } from "./replay-fixture.ts";
import { ctx, MARGIN, streamRig } from "./stream-rig.ts";

const cleanup: Array<() => Promise<unknown>> = [];
afterEach(async () => {
  for (const dispose of cleanup.splice(0).reverse()) await dispose();
});
beforeAll(() => warmReplayTemplate(), 120_000);
afterAll(() => closeReplayTemplate());

const NOW = Date.parse("2026-11-15T00:00:00.000Z");
const REMAINING = 300_000;
const DEADLINE = NOW + REMAINING - MARGIN;
const FINAL_PROOF_BUDGET = 180_000;
const digest = (value: unknown) => createHash("sha256").update(JSON.stringify(value)).digest("hex");
const stateMs = (value: unknown) => Date.parse(`${String(value).replace(" ", "T")}Z`);

async function recoveryRig(skipCurrent: boolean) {
  const c = await streamRig(cleanup, { search: { skipCurrent } });
  const clock = { ms: NOW };
  c.rt.deps.now = () => clock.ms;
  c.rt.deps.search = { ...c.rt.deps.search!, now: () => new Date(clock.ms) };
  const records = await Promise.all(c.x.keys.map(async (key, index) => {
    const meta = await c.x.store.head(objectKey(key as never));
    const etag = meta?.version.eTag?.replace(/^"|"$/g, "");
    if (!etag) throw new Error(`missing manifest ETag: ${key}`);
    return {
      eventSource: "aws:s3",
      eventName: "ObjectCreated:Put",
      eventTime: "2026-11-01T11:00:00.000Z",
      s3: { bucket: { name: "stream-parity" }, object: { key, size: 10, eTag: etag, sequencer: `0${index}` } },
    };
  }));
  const body = JSON.stringify({ Records: records });
  const message = { messageId: "t211-owed-recovery-r1", receiptHandle: "rh-a1", body };
  const frozen = async <T>(work: () => Promise<T>) => {
    const real = Date.now;
    Date.now = () => clock.ms;
    try { return await work(); } finally { Date.now = real; }
  };
  const send = (record = message, remaining = REMAINING) => frozen(() => captureLogs(() =>
    c.handler({ Records: [record] } as never, ctx(remaining) as never),
  ));
  const latestRow = (key: string) => [...c.r.fake.state]
    .filter((row) => row.session_id === key)
    .sort((a, b) => stateMs(a.synced_at) - stateMs(b.synced_at))
    .at(-1);
  const latestNeeds = () => [SCOPE.sessionId, c.x.canonicalId].map((key) => Number(latestRow(key)?.needs_full));
  const latestNeedsByKey = () => Object.fromEntries(
    [SCOPE.sessionId, c.x.canonicalId].map((key) => [key, Number(latestRow(key)?.needs_full)]),
  );
  const markOwed = (keys: readonly string[]) => {
    for (const key of keys) {
      const prior = latestRow(key);
      if (!prior) throw new Error(`missing clean state for ${key}`);
      c.r.fake.state.push({ ...prior, needs_full: 1, scanned_rows: 987_654_321, synced_at: "2026-11-15 00:00:01.000" });
    }
  };
  return { ...c, clock, body, message, send, latestRow, latestNeeds, latestNeedsByKey, markOwed };
}

async function seedCurrent(c: Awaited<ReturnType<typeof recoveryRig>>) {
  const out = await c.send();
  expect(out.result).toEqual({ batchItemFailures: [] });
  expect(c.latestNeeds()).toEqual([0, 0]);
  expect(out.lines.some((line) => line.message === "search index reconciled")).toBe(true);
  return digest(c.r.fake.dump());
}

describe("skip-current completion-owed guard", () => {
  test.each([
    ["physical key only", (c: Awaited<ReturnType<typeof recoveryRig>>) => [SCOPE.sessionId]],
    ["canonical key only", (c: Awaited<ReturnType<typeof recoveryRig>>) => [c.x.canonicalId]],
    ["both keys", (c: Awaited<ReturnType<typeof recoveryRig>>) => [SCOPE.sessionId, c.x.canonicalId]],
  ] as const)("%s reconciles and clears both persisted keys before ACK", async (_name, owedKeys) => {
    const c = await recoveryRig(true);
    const indexed = await seedCurrent(c);
    c.markOwed(owedKeys(c));
    const reads = c.r.reads.count;

    const recovered = await c.send({ ...c.message, receiptHandle: "rh-a2" });

    expect(recovered.result).toEqual({ batchItemFailures: [] });
    expect(c.r.reads.count).toBeGreaterThan(reads);
    expect(c.latestNeeds()).toEqual([0, 0]);
    expect(digest(c.r.fake.dump())).toBe(indexed);
    expect(recovered.lines.find((line) => line.message === "search index reconciled")).toMatchObject({
      skip_current_eligible: true,
      would_skip: false,
      skip_miss: "completion_owed",
      inserted: 0,
      deleted: 0,
      ok: true,
    });
    expect(recovered.lines.some((line) => line.message === "search index skipped")).toBe(false);
  }, 120_000);

  test("a clean already-current scope keeps the zero-source-read fast path", async () => {
    const c = await recoveryRig(true);
    const indexed = await seedCurrent(c);
    const reads = c.r.reads.count;
    const stateRows = c.r.fake.state.length;

    const skipped = await c.send({ ...c.message, receiptHandle: "rh-a2" });

    expect(skipped.result).toEqual({ batchItemFailures: [] });
    expect(c.r.reads.count).toBe(reads);
    expect(c.r.fake.state).toHaveLength(stateRows);
    expect(c.latestNeeds()).toEqual([0, 0]);
    expect(digest(c.r.fake.dump())).toBe(indexed);
    expect(skipped.lines.find((line) => line.message === "search index skipped")).toMatchObject({
      reason: "already_current",
      skip_current_eligible: true,
      would_skip: true,
    });
  }, 120_000);

  test("the locked completion-state reads use the invocation's remaining stream budget", async () => {
    const c = await recoveryRig(true);
    await seedCurrent(c);
    const timeouts: number[] = [];
    const select = c.r.fake.ch.select.bind(c.r.fake.ch);
    c.r.fake.ch.select = (async (query: string, options?: { timeoutMs?: number }) => {
      if (query.includes(`FROM ${SESSION_STATE_TABLE}`)) timeouts.push(options?.timeoutMs ?? -1);
      return select(query, options as never);
    }) as never;

    const skipped = await c.send({ ...c.message, receiptHandle: "rh-a2" }, MARGIN + 1_233);

    expect(skipped.result).toEqual({ batchItemFailures: [] });
    expect(timeouts).toEqual([1_233, 1_233]);
    expect(skipped.lines.some((line) => line.message === "search index skipped")).toBe(true);
  }, 120_000);

  test("an in-budget final owed-marker read reconciles and clears both keys", async () => {
    const c = await recoveryRig(true);
    await seedCurrent(c);
    c.markOwed([SCOPE.sessionId, c.x.canonicalId]);
    const timeouts: number[] = [];
    const select = c.r.fake.ch.select.bind(c.r.fake.ch);
    c.r.fake.ch.select = (async (query: string, options?: { timeoutMs?: number }) => {
      const result = await select(query, options as never);
      if (query.includes(`FROM ${SESSION_STATE_TABLE}`) && timeouts.length < 2)
        timeouts.push(options?.timeoutMs ?? -1);
      return result;
    }) as never;

    const recovered = await c.send({ ...c.message, receiptHandle: "rh-a2" }, MARGIN + FINAL_PROOF_BUDGET);

    expect(recovered.result).toEqual({ batchItemFailures: [] });
    expect(timeouts).toEqual([5_000, 5_000]);
    expect(c.latestNeeds()).toEqual([0, 0]);
    expect(recovered.lines.some((line) => line.message === "search index skipped")).toBe(false);
    expect(recovered.lines.find((line) => line.message === "search index reconciled")).toMatchObject({
      skip_miss: "completion_owed",
      ok: true,
    });
  }, 120_000);

  test("a final owed-marker response after expiry fails the original ID and preserves owed state", async () => {
    const c = await recoveryRig(true);
    await seedCurrent(c);
    c.markOwed([SCOPE.sessionId, c.x.canonicalId]);
    const reads = c.r.reads.count;
    const requeues: Array<{ key: string; oldest?: string }> = [];
    c.rt.deps.requeue = async (key, oldest) => { requeues.push({ key, ...(oldest ? { oldest } : {}) }); };
    const timeouts: number[] = [];
    const select = c.r.fake.ch.select.bind(c.r.fake.ch);
    c.r.fake.ch.select = (async (query: string, options?: { timeoutMs?: number }) => {
      const result = await select(query, options as never);
      if (query.includes(`FROM ${SESSION_STATE_TABLE}`) && timeouts.length < 2) {
        timeouts.push(options?.timeoutMs ?? -1);
        if (timeouts.length === 2) c.clock.ms += FINAL_PROOF_BUDGET + 1;
      }
      return result;
    }) as never;

    const expired = await c.send({ ...c.message, receiptHandle: "rh-a2" }, MARGIN + FINAL_PROOF_BUDGET);

    expect(timeouts).toEqual([5_000, 5_000]);
    expect(expired.result).toEqual({ batchItemFailures: [{ itemIdentifier: "t211-owed-recovery-r1" }] });
    expect(expired.lines.some((line) => line.message === "search index skipped")).toBe(false);
    expect(expired.lines.find((line) => line.message === "search index failed")).toMatchObject({
      error_code: "search_completion_proof_deadline",
      retryable: true,
    });
    expect(c.r.reads.count).toBe(reads);
    expect(c.latestNeedsByKey()).toEqual({ stream_parity: 1, "stream:parity": 1 });
    expect(requeues).toEqual([]);
  }, 120_000);

  test("an in-budget final marker rejection remains the unreadable full-reconcile fallback", async () => {
    const c = await recoveryRig(true);
    await seedCurrent(c);
    c.markOwed([SCOPE.sessionId, c.x.canonicalId]);
    const requeues: Array<{ key: string; oldest?: string }> = [];
    c.rt.deps.requeue = async (key, oldest) => { requeues.push({ key, ...(oldest ? { oldest } : {}) }); };
    const select = c.r.fake.ch.select.bind(c.r.fake.ch);
    let proofReads = 0;
    c.r.fake.ch.select = (async (query: string, options?: { timeoutMs?: number }) => {
      if (query.includes(`FROM ${SESSION_STATE_TABLE}`) && ++proofReads === 2)
        throw new Error("synthetic in-budget final-marker refusal");
      return select(query, options as never);
    }) as never;

    const recovered = await c.send({ ...c.message, receiptHandle: "rh-a2" }, MARGIN + FINAL_PROOF_BUDGET);

    expect(recovered.result).toEqual({ batchItemFailures: [] });
    expect(recovered.lines.some((line) => line.message === "search index skipped")).toBe(false);
    expect(recovered.lines.find((line) => line.message === "search index reconciled")).toMatchObject({
      skip_miss: "completion_state_unreadable",
      ok: true,
    });
    expect(c.latestNeedsByKey()).toEqual({ stream_parity: 0, "stream:parity": 0 });
    expect(requeues).toEqual([]);
  }, 120_000);

  test("a final marker rejection after expiry fails the original ID without an explicit requeue", async () => {
    const c = await recoveryRig(true);
    await seedCurrent(c);
    c.markOwed([SCOPE.sessionId, c.x.canonicalId]);
    const reads = c.r.reads.count;
    const requeues: Array<{ key: string; oldest?: string }> = [];
    c.rt.deps.requeue = async (key, oldest) => { requeues.push({ key, ...(oldest ? { oldest } : {}) }); };
    const select = c.r.fake.ch.select.bind(c.r.fake.ch);
    let proofReads = 0;
    c.r.fake.ch.select = (async (query: string, options?: { timeoutMs?: number }) => {
      if (query.includes(`FROM ${SESSION_STATE_TABLE}`) && ++proofReads === 2) {
        c.clock.ms += 1_236;
        throw new Error("synthetic expired final-marker refusal");
      }
      return select(query, options as never);
    }) as never;

    const expired = await c.send({ ...c.message, receiptHandle: "rh-a2" }, MARGIN + 1_234);

    expect(expired.result).toEqual({ batchItemFailures: [{ itemIdentifier: "t211-owed-recovery-r1" }] });
    expect(expired.lines.some((line) => line.message === "search index skipped")).toBe(false);
    expect(expired.lines.find((line) => line.message === "search index failed")).toMatchObject({
      error_code: "search_completion_proof_deadline",
      retryable: true,
    });
    expect(c.r.reads.count).toBe(reads);
    expect(c.latestNeedsByKey()).toEqual({ stream_parity: 1, "stream:parity": 1 });
    expect(requeues).toEqual([]);
  }, 120_000);

  test("an ordinary low-budget stream deferral explicitly requeues and ACKs the original batch", async () => {
    const c = await recoveryRig(true);
    await seedCurrent(c);
    c.markOwed([SCOPE.sessionId, c.x.canonicalId]);
    const requeues: Array<{ key: string; oldest?: string }> = [];
    c.rt.deps.requeue = async (key, oldest) => { requeues.push({ key, ...(oldest ? { oldest } : {}) }); };

    const deferred = await c.send({ ...c.message, receiptHandle: "rh-a2" }, MARGIN + 60_000);

    expect(deferred.result).toEqual({ batchItemFailures: [] });
    expect(requeues).toHaveLength(1);
    expect(c.x.keys).toContain(requeues[0]!.key);
    expect(deferred.lines.find((line) => line.message === "search index stream deferred, requeued")).toMatchObject({
      reason: "stream_deferred",
    });
    expect(c.latestNeedsByKey()).toEqual({ stream_parity: 1, "stream:parity": 1 });
  }, 120_000);

  test("flag off preserves the full no-op reconcile and omits skip telemetry", async () => {
    const c = await recoveryRig(false);
    const indexed = await seedCurrent(c);
    const reads = c.r.reads.count;

    const reconciled = await c.send({ ...c.message, receiptHandle: "rh-a2" });

    expect(reconciled.result).toEqual({ batchItemFailures: [] });
    expect(c.r.reads.count).toBeGreaterThan(reads);
    expect(c.latestNeeds()).toEqual([0, 0]);
    expect(digest(c.r.fake.dump())).toBe(indexed);
    const line = reconciled.lines.find((item) => item.message === "search index reconciled")!;
    expect(line).toMatchObject({ inserted: 0, deleted: 0, ok: true });
    expect(Object.hasOwn(line, "skip_current_eligible")).toBe(false);
    expect(Object.hasOwn(line, "would_skip")).toBe(false);
    expect(Object.hasOwn(line, "skip_miss")).toBe(false);
  }, 120_000);

  test("a transient unreadable completion marker fails closed into a full reconcile before ACK", async () => {
    const c = await recoveryRig(true);
    await seedCurrent(c);
    const reads = c.r.reads.count;
    const select = c.r.fake.ch.select.bind(c.r.fake.ch);
    let refusedOnce = false;
    c.r.fake.ch.select = (async (query: string, options?: never) => {
      if (query.includes(`FROM ${SESSION_STATE_TABLE}`) && !refusedOnce) {
        refusedOnce = true;
        throw new Error("synthetic completion-state refusal");
      }
      return select(query, options);
    }) as never;

    const recovered = await c.send({ ...c.message, receiptHandle: "rh-a2" });

    expect(recovered.result).toEqual({ batchItemFailures: [] });
    expect(c.r.reads.count).toBeGreaterThan(reads);
    expect(c.latestNeeds()).toEqual([0, 0]);
    expect(recovered.lines.some((line) => line.message === "search index skipped")).toBe(false);
    expect(recovered.lines.find((line) => line.message === "search index reconciled")).toMatchObject({
      skip_current_eligible: true,
      would_skip: false,
      skip_miss: "completion_state_unreadable",
      ok: true,
    });
  }, 120_000);

  test("a post-COMMIT cutoff retries the actual ID, clears both keys, then duplicate delivery has one logical effect", async () => {
    const c = await recoveryRig(true);
    const before = digest(c.r.fake.dump());
    const transact = c.rt.deps.search!.transact;
    let transactions = 0;
    let cutoffArmed = true;
    c.rt.deps.search = {
      ...c.rt.deps.search!,
      transact: async (work) => {
        transactions += 1;
        const result = await transact(work);
        if (cutoffArmed) {
          cutoffArmed = false;
          c.clock.ms = DEADLINE;
        }
        return result;
      },
    };

    const cut = await c.send();
    expect(cut.result).toEqual({ batchItemFailures: [{ itemIdentifier: c.message.messageId }] });
    expect(cut.lines).toContainEqual(expect.objectContaining({
      message: "search index completion not recorded",
      reason: "completion_deadline",
    }));
    expect(c.latestNeeds()).toEqual([1, 1]);
    const afterCut = digest(c.r.fake.dump());
    expect(afterCut).not.toBe(before);

    const retryId = cut.result.batchItemFailures[0]!.itemIdentifier;
    c.clock.ms = NOW + 600_000;
    const readsBeforeRetry = c.r.reads.count;
    const recovered = await c.send({ messageId: retryId, receiptHandle: "rh-a2", body: c.body });
    expect(recovered.result).toEqual({ batchItemFailures: [] });
    expect(retryId).toBe(c.message.messageId);
    expect(c.r.reads.count).toBeGreaterThan(readsBeforeRetry);
    expect(c.latestNeeds()).toEqual([0, 0]);
    expect(digest(c.r.fake.dump())).toBe(afterCut);
    expect(recovered.lines.find((line) => line.message === "search index reconciled")).toMatchObject({
      skip_current_eligible: true,
      would_skip: false,
      skip_miss: "completion_owed",
      ok: true,
    });

    const stateRows = c.r.fake.state.length;
    const readsBeforeDuplicate = c.r.reads.count;
    c.clock.ms = NOW + 1_200_000;
    const duplicate = await c.send({ messageId: retryId, receiptHandle: "rh-a3", body: c.body });
    expect(duplicate.result).toEqual({ batchItemFailures: [] });
    expect(c.r.reads.count).toBe(readsBeforeDuplicate);
    expect(c.r.fake.state).toHaveLength(stateRows);
    expect(c.latestNeeds()).toEqual([0, 0]);
    expect(digest(c.r.fake.dump())).toBe(afterCut);
    expect(duplicate.lines.find((line) => line.message === "search index skipped")).toMatchObject({
      reason: "already_current",
      skip_current_eligible: true,
      would_skip: true,
    });
    expect([before, afterCut, digest(c.r.fake.dump())].filter((value, index, all) => index > 0 && value !== all[index - 1])).toHaveLength(1);
    expect(transactions).toBe(4); // cut main; recovery main+finalize; duplicate locked proof
  }, 120_000);
});
