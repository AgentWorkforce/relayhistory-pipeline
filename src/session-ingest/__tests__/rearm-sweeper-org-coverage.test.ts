/**
 * Per-org coverage of the re-arm sweeper (rearm-sweeper.ts RearmOrgCoverage) and its per-org receipts
 * (rearm-sweeper-main.ts, INGEST_REARM_ORG_RECEIPTS). An every-org pass that outlasts the marker's freshness limit, or
 * that resumes across invocations, still proves each org whose whole key range one invocation covered cleanly.
 */
import { afterEach, describe, expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { objectKey, type ObjectStore } from "../../shared/vendor.ts";
import { storeEraser, type PagedEraser } from "../../migration/neon-s3-erasure/eraser.ts";
import type { ClaimInput, LedgerRecord, LedgerTenant } from "../ledger.ts";
import { s3Ledger, s3LedgerKeys } from "../ledger-s3.ts";
import { rearmOrgSegment, RearmSweepRefused, sweepRearmMarkers } from "../rearm-sweeper.ts";
import { rearmSweeperConfig, runRearmSweeperPass } from "../rearm-sweeper-main.ts";
import { freshSweeperPass, rearmPassesPrefix, REARM_ALL_ORGS, type RearmPassExpectation } from "../rearm-sweeper-receipt.ts";
import { liveMachineId } from "../writer.ts";
import { TENANT, scratchStore } from "./support.ts";

const ROOT = "96bulls";
const ORIGIN = "origin-1";
const hex = (v: string) => createHash("sha256").update(v).digest("hex");
const machineOf = (t: LedgerTenant) => liveMachineId(t.workspaceId, ORIGIN, t.userId);
const T0 = Date.now() + 10 * 60_000; // past the skew window of everything a test wrote
const HOUR = 60 * 60_000;
const SLOW = 30_000;
const ORG_A = "org-a", ORG_B = "org-b", ORG_C = "org-c";

const cleanups: (() => void)[] = [];
afterEach(() => cleanups.splice(0).forEach((f) => f()));
function fresh() {
  const s = scratchStore();
  cleanups.push(s.done);
  return s.store;
}

const tenant = (orgId: string): LedgerTenant => ({ ...TENANT, orgId });
function rec(recordId: string, sessionId: string): LedgerRecord {
  return { source: "claude", sessionId, recordId, revisionId: `${recordId}:r1`, revision: 1, digest: hex(`${recordId}:1`) };
}
/** A commit the disable reached after its claim: the ledger writes the session's re-arm marker. */
async function rearmed(store: ObjectStore, t: LedgerTenant, batchId: string, sessionId = "sess-1") {
  const ledger = s3Ledger(store, ROOT, { sleep: async () => {} });
  const records = [rec(`r-${batchId}`, sessionId)];
  const input: ClaimInput = { tenant: t, originId: ORIGIN, batchId, batchDigest: hex(`batch:${batchId}`), receiptId: `rhr_${hex(`receipt:${batchId}`)}`,
    sessions: [["claude", sessionId]], records };
  const c = await ledger.claim(input);
  if (c.kind !== "claimed" && c.kind !== "resume") throw new Error(`unexpected ${c.kind}`);
  await ledger.setSessionUploads({ tenant: t, originId: ORIGIN, sessions: [["claude", sessionId]], enabled: false });
  expect(await ledger.commit({ tenant: t, originId: ORIGIN, batchId, batchDigest: input.batchDigest, claimToken: c.claimToken, sessions: input.sessions,
    records, machineId: machineOf(t) })).toEqual({ rearmed: 1 });
  return s3LedgerKeys(ROOT, t).rearm(ORIGIN, "claude", sessionId);
}
async function allKeys(store: ObjectStore, prefix: string): Promise<string[]> {
  const out: string[] = [];
  let cursor: string | undefined;
  do { const p = await store.list(objectKey(prefix), cursor); out.push(...p.items.map((i) => String(i.key))); cursor = p.nextCursor; } while (cursor);
  return out.sort();
}
/** The receipt scopes written so far (`<org>` or `.all`), each once. */
const receiptScopes = async (store: ObjectStore) =>
  [...new Set((await allKeys(store, rearmPassesPrefix(ROOT))).map((k) => k.slice(rearmPassesPrefix(ROOT).length + 1).split("/")[0]!))].sort();

const DIGEST = `sha256:${"b".repeat(64)}`, SHA = "a".repeat(40), JOB_UID = "0f0e0d0c-0b0a-4908-8706-050403020100";
const ENV = { INGEST_REARM_SWEEPER_ENABLED: "true", INGEST_REARM_BUCKET: "transcripts", INGEST_REARM_REGION: "us-east-1", INGEST_REARM_CREDENTIALS: "keys",
  INGEST_REARM_S3_ACCESS_KEY_ID: "test-access-key-id", INGEST_REARM_S3_SECRET_ACCESS_KEY: "test-only-secret", GITHUB_SHA: SHA, INGEST_REARM_IMAGE_DIGEST: DIGEST,
  INGEST_REARM_CRONJOB_NAME: "rearm-sweeper", INGEST_REARM_JOB_NAME: "rearm-sweeper-29000000", INGEST_REARM_JOB_UID: JOB_UID,
  INGEST_REARM_POD_NAMESPACE: "ingest" } as NodeJS.ProcessEnv;
const ON = { ...ENV, INGEST_REARM_ORG_RECEIPTS: "on" } as NodeJS.ProcessEnv;
const EXP: RearmPassExpectation = { bucket: "transcripts", ledgerBucket: null, writer: { namespace: "ingest", cronJobName: "rearm-sweeper" },
  revisions: { imageDigests: [DIGEST] } };
const clock = (start = T0) => { let t = start; return () => (t += 1000); };
const overridesFor = (store: ObjectStore, eraser: PagedEraser = storeEraser(store), now = clock()) => ({ store: () => store, eraser: () => eraser, now });

/** The eraser, refusing (as a 500) any call that touches `org`'s keys: that org's markers fail, the others' do not. */
function failingFor(store: ObjectStore, org: string): PagedEraser {
  const inner = storeEraser(store) as unknown as Record<string, unknown>;
  return Object.fromEntries(Object.entries(inner).map(([k, v]) => [k, typeof v !== "function" ? v
    : (...args: unknown[]) => JSON.stringify(args).includes(`/${org}/`)
      ? Promise.reject(Object.assign(new Error("boom"), { code: "s3_500" }))
      : (v as (...a: unknown[]) => unknown).apply(inner, args)])) as unknown as PagedEraser;
}

/** The store with listings cut into pages of `size` keys (the scratch store returns everything at once). */
/**
 * Pages of `size` keys in key order, each continuing strictly after the previous page's last key, as an S3
 * continuation token does: keys the sweep writes or deletes behind the cursor never reappear on a later page.
 */
function keyPaged(store: ObjectStore, size: number): ObjectStore {
  return new Proxy(store, {
    get(target, prop) {
      if (prop === "list") {
        return async (prefix: Parameters<ObjectStore["list"]>[0], cursor?: string) => {
          const all: Awaited<ReturnType<ObjectStore["list"]>>["items"] = [];
          let c: string | undefined;
          do { const page = await target.list(prefix, c); all.push(...page.items); c = page.nextCursor; } while (c);
          all.sort((a, b) => (String(a.key) < String(b.key) ? -1 : String(a.key) > String(b.key) ? 1 : 0));
          const rest = cursor === undefined ? all : all.filter((i) => String(i.key) > cursor);
          const items = rest.slice(0, size);
          return { items, ...(rest.length > size ? { nextCursor: String(items[items.length - 1]!.key) } : {}) };
        };
      }
      const v = Reflect.get(target, prop);
      return typeof v === "function" ? v.bind(target) : v;
    },
  });
}
function paged(store: ObjectStore, size: number): ObjectStore {
  return new Proxy(store, {
    get(target, prop) {
      if (prop === "list") {
        return async (prefix: Parameters<ObjectStore["list"]>[0], cursor?: string) => {
          const all: Awaited<ReturnType<ObjectStore["list"]>>["items"] = [];
          let c: string | undefined;
          do { const page = await target.list(prefix, c); all.push(...page.items); c = page.nextCursor; } while (c);
          const start = cursor ? Number(cursor) : 0;
          return { items: all.slice(start, start + size), ...(start + size < all.length ? { nextCursor: String(start + size) } : {}) };
        };
      }
      const v = Reflect.get(target, prop);
      return typeof v === "function" ? v.bind(target) : v;
    },
  });
}

describe("re-arm sweeper per-org coverage", () => {
  test("rearmOrgSegment: the segment after the admission namespace, else null", () => {
    expect(rearmOrgSegment(ROOT, `${ROOT}/.admission-inbox/org-a/v1/x.json`)).toBe("org-a");
    expect(rearmOrgSegment(ROOT, `${ROOT}/org-a/v1/x.json`)).toBeNull();
    expect(rearmOrgSegment(ROOT, `${ROOT}/.admission-inbox/`)).toBeNull();
  });

  test("a clean every-org pass covers each org it listed, each with its own window inside the pass", async () => {
    const store = fresh();
    for (const org of [ORG_A, ORG_B, ORG_C]) await rearmed(store, tenant(org), "b1");
    const now = clock();
    const r = await sweepRearmMarkers({ store: paged(store, 3), eraser: storeEraser(store) }, { keyRoot: ROOT, bucket: "transcripts", now });
    expect(r.complete).toBe(true);
    expect(r.orgCoverage.map((c) => c.org)).toEqual([ORG_A, ORG_B, ORG_C]);
    for (const c of r.orgCoverage) {
      expect(c.finishedAtMs).toBeGreaterThanOrEqual(c.startedAtMs);
      expect(c.counts).toMatchObject({ listed: 1, erased: 1, failed: 0, deferred: 0 });
    }
    // Ordered ranges: an org is entered no earlier than the one before it.
    expect(r.orgCoverage[1]!.startedAtMs).toBeGreaterThanOrEqual(r.orgCoverage[0]!.startedAtMs);
    expect(r.orgCoverage[2]!.startedAtMs).toBeGreaterThanOrEqual(r.orgCoverage[1]!.startedAtMs);
  }, SLOW);

  test("every page size covers every org, including an org whose last key ends a page", async () => {
    // Before the fix an org whose range ended exactly at a page boundary stayed open and was dropped when the next
    // page began with another org: no receipt, so marker-dry could never prove it.
    const store = fresh();
    for (const org of [ORG_A, ORG_B, ORG_C]) await rearmed(store, tenant(org), "b1");
    const total = (await allKeys(store, `${ROOT}/.admission-inbox`)).length;
    expect(total).toBeGreaterThan(3);
    for (let size = 1; size <= total + 1; size++) {
      // Each size sweeps a fresh copy: the first sweep erases, so reuse would change the key layout.
      const copy = fresh();
      for (const org of [ORG_A, ORG_B, ORG_C]) await rearmed(copy, tenant(org), "b1");
      const r = await sweepRearmMarkers({ store: keyPaged(copy, size), eraser: storeEraser(copy) }, { keyRoot: ROOT, bucket: "transcripts", now: clock() });
      expect(r.complete, `page size ${size}`).toBe(true);
      expect(r.orgCoverage.map((c) => c.org), `page size ${size}`).toEqual([ORG_A, ORG_B, ORG_C]);
      for (const c of r.orgCoverage) expect(c.finishedAtMs, `page size ${size}`).toBeGreaterThanOrEqual(c.startedAtMs);
    }
  }, SLOW * 4);

  test("with the flag on: each covered org gets its own receipt, which the reader accepts; the pass line has counts only", async () => {
    const store = fresh();
    for (const org of [ORG_A, ORG_B]) await rearmed(store, tenant(org), "b1");
    const now = clock();
    const { output } = await runRearmSweeperPass(ON, [], overridesFor(store, storeEraser(store), now));
    expect(output).toMatchObject({ enabled: true, complete: true, receipt: "written", orgReceipts: { written: 2, contended: 0, failed: 0 } });
    expect(JSON.stringify(output)).not.toMatch(/org-a|org-b/);
    expect(output).not.toHaveProperty("orgCoverage");
    expect(await receiptScopes(store)).toEqual([REARM_ALL_ORGS, ORG_A, ORG_B].sort());
    expect(await freshSweeperPass(store, ROOT, ORG_A, now(), HOUR, EXP)).toMatchObject({ ok: true, scope: ORG_A });
    expect(await freshSweeperPass(store, ROOT, ORG_B, now(), HOUR, EXP)).toMatchObject({ ok: true, scope: ORG_B });
  }, SLOW);

  test("the flag is off by default and strict: off writes only `.all`; a typo refuses at startup", async () => {
    const store = fresh();
    await rearmed(store, tenant(ORG_A), "b1");
    const { output } = await runRearmSweeperPass(ENV, [], overridesFor(store));
    expect(output).not.toHaveProperty("orgReceipts");
    expect(await receiptScopes(store)).toEqual([REARM_ALL_ORGS]);
    expect(rearmSweeperConfig({ ...ENV, INGEST_REARM_ORG_RECEIPTS: "off" }).orgReceipts).toBe(false);
    expect(rearmSweeperConfig(ON).orgReceipts).toBe(true);
    for (const bad of ["true", "yes", "ON", "1"]) {
      expect(() => rearmSweeperConfig({ ...ENV, INGEST_REARM_ORG_RECEIPTS: bad })).toThrow(RearmSweepRefused);
    }
  }, SLOW);

  test("a dry run writes no per-org receipt", async () => {
    const store = fresh();
    await rearmed(store, tenant(ORG_A), "b1");
    const { output } = await runRearmSweeperPass({ ...ON, INGEST_REARM_DRY_RUN: "1" }, [], overridesFor(store));
    expect(output).not.toHaveProperty("orgReceipts");
    expect(await allKeys(store, rearmPassesPrefix(ROOT))).toEqual([]);
  }, SLOW);

  test("a pass interrupted mid-org: orgs before it are covered, that org is not; the resumed pass covers only later orgs", async () => {
    const store = fresh();
    await rearmed(store, tenant(ORG_A), "a1");
    await rearmed(store, tenant(ORG_B), "b1", "sess-1");
    await rearmed(store, tenant(ORG_B), "b2", "sess-2");
    await rearmed(store, tenant(ORG_C), "c1");
    // Two erases per invocation, one marker at a time: the first stops after B's first marker.
    const env = { ...ON, INGEST_REARM_MAX_MARKERS: "2", INGEST_REARM_CONCURRENCY: "1" } as NodeJS.ProcessEnv;
    const now = clock();
    const first = await runRearmSweeperPass(env, [], overridesFor(store, storeEraser(store), now));
    expect(first.output).toMatchObject({ complete: false, receipt: "skipped", receiptSkip: "incomplete", orgReceipts: { written: 1 } });
    expect(await receiptScopes(store)).toEqual([ORG_A]);
    expect(await freshSweeperPass(store, ROOT, ORG_A, now(), HOUR, EXP)).toMatchObject({ ok: true, scope: ORG_A });
    expect(await freshSweeperPass(store, ROOT, ORG_B, now(), HOUR, EXP)).toEqual({ ok: false, reason: "not_covered" });

    // The next invocation resumes inside B: B's first marker was handled by another invocation, so B is never
    // covered by this one; C, entirely after the resume position, is.
    const second = await runRearmSweeperPass(env, [], overridesFor(store, storeEraser(store), now));
    expect(second.output).toMatchObject({ complete: true, receipt: "skipped", receiptSkip: "resumed", orgReceipts: { written: 1 } });
    expect(await receiptScopes(store)).toEqual([ORG_A, ORG_C]);
    expect(await freshSweeperPass(store, ROOT, ORG_B, now(), HOUR, EXP)).toEqual({ ok: false, reason: "not_covered" });
    expect(await freshSweeperPass(store, ROOT, ORG_C, now(), HOUR, EXP)).toMatchObject({ ok: true, scope: ORG_C });

    // A full pass from the start (everything already done) covers all three, and writes `.all`.
    const third = await runRearmSweeperPass(env, [], overridesFor(store, storeEraser(store), now));
    expect(third.output).toMatchObject({ complete: true, receipt: "written", orgReceipts: { written: 3 } });
    expect(await freshSweeperPass(store, ROOT, ORG_B, now(), HOUR, EXP)).toMatchObject({ ok: true, scope: ORG_B });
  }, SLOW);

  test("a failed marker keeps its org uncovered: its old receipt goes stale while the other orgs are refreshed", async () => {
    const store = fresh();
    for (const org of [ORG_A, ORG_B, ORG_C]) await rearmed(store, tenant(org), "b1");
    const early = clock();
    expect((await runRearmSweeperPass(ON, [], overridesFor(store, storeEraser(store), early))).output).toMatchObject({ orgReceipts: { written: 3 } });

    for (const org of [ORG_A, ORG_B, ORG_C]) await rearmed(store, tenant(org), "b2", "sess-2");
    const late = clock(T0 + 2 * HOUR);
    const { output } = await runRearmSweeperPass(ON, [], overridesFor(store, failingFor(store, ORG_B), late));
    // B is never offered for a receipt (not merely refused by the writer's count check).
    expect(output).toMatchObject({ enabled: true, receipt: "skipped", receiptSkip: "failed", orgReceipts: { written: 2, contended: 0, failed: 0 } });
    if (!output.enabled) throw new Error("disabled");
    expect(output.counts.failed).toBeGreaterThan(0);
    const at = late();
    expect(await freshSweeperPass(store, ROOT, ORG_A, at, HOUR, EXP)).toMatchObject({ ok: true, scope: ORG_A });
    expect(await freshSweeperPass(store, ROOT, ORG_C, at, HOUR, EXP)).toMatchObject({ ok: true, scope: ORG_C });
    // B's own receipt is the early one: stale, and the early `.all` is stale too.
    expect(await freshSweeperPass(store, ROOT, ORG_B, at, HOUR, EXP)).toEqual({ ok: false, reason: "stale" });
  }, SLOW);

  test("an org list: a scope listed from its start is covered even when it holds nothing; a resumed scope is not", async () => {
    const store = fresh();
    await rearmed(store, tenant(ORG_A), "a1");
    await rearmed(store, tenant(ORG_A), "a2", "sess-2");
    const now = clock();
    const empty = await sweepRearmMarkers({ store, eraser: storeEraser(store) }, { keyRoot: ROOT, bucket: "transcripts", orgs: [ORG_C], now });
    expect(empty.orgCoverage.map((c) => c.org)).toEqual([ORG_C]);
    // Budget of one erase: A stops mid-scope, so A is not covered; the resumed invocation is not covered either.
    const opts = { keyRoot: ROOT, bucket: "transcripts", orgs: [ORG_A], now, maxMarkers: 1, concurrency: 1 };
    const stopped = await sweepRearmMarkers({ store, eraser: storeEraser(store) }, opts);
    expect(stopped.complete).toBe(false);
    expect(stopped.orgCoverage).toEqual([]);
    const resumed = await sweepRearmMarkers({ store, eraser: storeEraser(store) }, opts, stopped.resume);
    expect(resumed.complete).toBe(true);
    expect(resumed.orgCoverage).toEqual([]);
  }, SLOW);
});
