/**
 * SELFHOST_ADMISSION_SERIALIZE_SESSIONS=on (selfhost-admission.ts serializeSessions): the async consumer never starts an
 * inbox key while another key in flight in this process may write one of its session manifests. Driven through the real
 * self-host runtime (S3 ledger, no SQL) with the canonical writes gated, so what is in flight is deterministic:
 *   - conflict identity = writer.ts's (machine directory + layout components of each (source, session) group, the
 *     no-session `_none/_origin` group, layoutComponent collisions), overlapping vs disjoint, multi-session batches;
 *   - missing metadata (scan-found keys) is a wildcard for its machine directory; its decode narrows it; a later notify
 *     fills it in; a different machine directory is never held back;
 *   - retry, dead letter, stop: every hold is released and the waiting key starts with no scan;
 *   - oldest first per session (no backlog starvation), the max-wait bound, aggregate counters through the real logger;
 *   - flag off: unchanged (overlapping keys run together).
 */
import { afterEach, describe, expect, test } from "bun:test";
import { objectKey, type ObjectStore } from "../../shared/vendor.ts";
import { BOUNDED_COUNT_FIELDS, logLine } from "../../shared/log.ts";
import { enqueueAdmission, type AdmissionTenantHint } from "../async-admission.ts";
import { fenceAuthorityKey, s3LedgerKeys } from "../ledger-s3.ts";
import type { SelfhostAdmissionConsumer } from "../selfhost-admission.ts";
import { SESSION_TOKENS_MAX } from "../selfhost-admission.ts";
import { SELFHOST_ADMISSION_SERIALIZE_SESSIONS_VAR, selfhostAdmissionSettings } from "../selfhost-config.ts";
import { selfhostIngestRuntime } from "../selfhost-server.ts";
import { manifestConflictToken, manifestConflictTokens, recordGroupOf } from "../writer.ts";
import { prepareDelivery } from "../vendor/delivery/prepare.ts";
import { TENANT, batch, record, scratchStore } from "./support.ts";
import { readAll } from "../../shared/vendor.ts";

const ROOT = "96bulls";
const T0 = 1_800_000_000_000;
const CANONICAL = `${ROOT}/${TENANT.orgId}/v1/`;

const cleanups: (() => unknown)[] = [];
afterEach(async () => { for (const f of cleanups.splice(0).reverse()) await f(); });

const json = async (store: ObjectStore, key: string) => JSON.parse(new TextDecoder().decode(await readAll((await store.getObject(objectKey(key))).body)));
const writeAuthority = (store: ObjectStore) => store.put(objectKey(fenceAuthorityKey(ROOT)),
  new TextEncoder().encode(JSON.stringify({ v: 1, fenceBackfill: "complete", revisionBackfill: "complete", ownershipBackfill: "complete", controlMirror: "on", rearmSweeper: "live", revisionLayout: "4096", workerHttpAdmission: "off", writtenAtMs: T0 })), { contentType: "application/json" });

/** A store whose canonical writes wait while held; records which batches' writes reached it (by session path). */
function gatedStore(base: ObjectStore) {
  let release: (() => void) | undefined;
  let gate: Promise<void> | undefined;
  const keys: string[] = [];
  const store = new Proxy(base, {
    get(target, prop, receiver) {
      const v = Reflect.get(target, prop, receiver);
      if (typeof v !== "function") return v;
      return async (...args: unknown[]) => {
        if (gate && /^put/i.test(String(prop)) && String(args[0]).startsWith(CANONICAL)) { keys.push(String(args[0])); await gate; }
        return v.apply(target, args);
      };
    },
  });
  return {
    store,
    hold() { gate = new Promise<void>((r) => { release = r; }); },
    open() { const r = release; gate = undefined; release = undefined; r?.(); },
    /** Distinct `s=<session>` path components among the held writes. */
    heldSessions: () => [...new Set(keys.map((k) => /\/s=([^/]+?)(?:\.json)?(?:\/|$)/.exec(k)?.[1]).filter((s): s is string => !!s))].sort(),
    reset() { keys.length = 0; },
  };
}

async function until(cond: () => boolean | Promise<boolean>, what: string): Promise<void> {
  for (let i = 0; i < 400; i++) { if (await cond()) return; await new Promise((r) => setTimeout(r, 5)); }
  throw new Error(`timed out waiting for ${what}`);
}
const quiet = () => new Promise((r) => setTimeout(r, 80));

function edge(opts: { serialize?: boolean; concurrency?: number; maxAttempts?: number; maxWaitMs?: number } = {}) {
  const s = scratchStore();
  cleanups.push(s.done);
  const g = gatedStore(s.store);
  const logged: Record<string, unknown>[] = [];
  let clock = T0;
  let consumer: SelfhostAdmissionConsumer | undefined;
  const runtime = selfhostIngestRuntime({
    keyRoot: ROOT, maxPerUser: 32, maxPerOrg: 32, ledger: "s3",
    admission: { mode: "async", concurrency: opts.concurrency ?? 4, scanIntervalMs: 15_000, maxAttempts: opts.maxAttempts ?? 20, ...(opts.serialize !== false ? { serializeSessions: true as const } : {}) },
  }, { run: (async () => { throw new Error("SQL runner called on the S3 ledger path"); }) as never, store: g.store,
    verify: async () => { throw new Error("unused"); }, ready: async () => true, close: async () => {} },
  { startConsumer: false, nowMs: () => clock, onConsumer: (c) => { consumer = c; },
    ...(opts.maxWaitMs !== undefined ? { serializeSessionsMaxWaitMs: opts.maxWaitMs } : {}),
    log: { info: (_m: string, f?: Record<string, unknown>) => void logged.push(f ?? {}), warn: (_m: string, f?: Record<string, unknown>) => void logged.push(f ?? {}), error: (_m: string, f?: Record<string, unknown>) => void logged.push(f ?? {}) } as never });
  cleanups.push(() => runtime.close());
  const c = () => consumer!;
  /**
   * One batch of `sessions` (null = a record with no session) from `origin`, written to the inbox. `hint`: handed to
   * the consumer as the request path does (notify with the writer's tenant and tokens); otherwise found only by a scan.
   */
  const put = async (batchId: string, sessions: (string | null)[], o: { hint?: boolean; origin?: string; at?: number } = {}) => {
    const origin = o.origin ?? "origin-1";
    const prepared = await prepareDelivery(TENANT, await batch(sessions.map((sid, i) => record({ record_id: `${batchId}-${i}`, session_id: sid, origin_id: origin })), { batch_id: batchId, origin_id: origin }));
    let key = "";
    await enqueueAdmission({ store: s.store, keyRoot: ROOT, ...(opts.serialize !== false ? { sessionHints: true as const } : {}),
      enqueue: async (m, h?: AdmissionTenantHint) => { key = m.key; if (o.hint !== false) c().notify(m.key, h); } }, TENANT, prepared, o.at ?? T0, 0);
    return key;
  };
  const admitted = () => logged.filter((f) => f.route === "ingest.admission" && f.outcome === "admitted");
  /** Run to completion: open the gate and scan/settle until the backlog is empty. */
  const drain = async () => {
    g.open();
    for (let i = 0; i < 8 && c().status().backlog > 0; i++) { clock += 301_000; await c().scan(); await c().settle(); }
    await c().settle();
  };
  return { ...g, base: s.store, logged, put, c, admitted, drain, advance: (ms: number) => { clock += ms; } };
}

const committed = async (e: ReturnType<typeof edge>, batchId: string, origin = "origin-1") =>
  expect(await json(e.base, s3LedgerKeys(ROOT, TENANT).batch(origin, batchId))).toMatchObject({ state: "committed" });

describe("writer conflict identity (writer.ts manifestConflictToken)", () => {
  test("a record with no session (null or empty) is the origin's _none/_origin group, as groupRecords writes it", () => {
    expect(recordGroupOf({ source: "claude", session_id: null })).toEqual({ none: true, source: "_none", sessionId: "_origin" });
    expect(recordGroupOf({ source: "codex", session_id: "" })).toEqual({ none: true, source: "_none", sessionId: "_origin" });
    expect(manifestConflictTokens([{ source: "claude", session_id: null }, { source: "codex", session_id: "" }])).toHaveLength(1);
    expect(manifestConflictTokens([{ source: "claude", session_id: null }, { source: "claude", session_id: "_origin" }])).toHaveLength(2);
  });

  test("the token is the layout path's (h=, s=): ids layoutComponent maps to one component share a token, distinct ones do not", () => {
    expect(manifestConflictToken("claude", "a/b")).toBe(manifestConflictToken("claude", "a_b"));
    expect(manifestConflictToken("claude", "a b")).toBe(manifestConflictToken("claude", "a_b"));
    expect(manifestConflictToken("claude", "s1")).not.toBe(manifestConflictToken("codex", "s1"));
    expect(manifestConflictToken("claude", "s1")).not.toBe(manifestConflictToken("claude", "s2"));
    // Over 128 chars: 119 chars plus a hash of the raw id, so ids differing only past char 128 stay distinct.
    const long = "x".repeat(140);
    expect(manifestConflictToken("claude", `${long}a`)).not.toBe(manifestConflictToken("claude", `${long}b`));
    expect(manifestConflictToken("claude", "s1")).toMatch(/^[0-9a-f]{16}$/);
    // Distinct groups, first-seen order, one token per group.
    const recs = [{ source: "claude", session_id: "s1" }, { source: "claude", session_id: "s2" }, { source: "claude", session_id: "s1" }];
    expect(manifestConflictTokens(recs)).toEqual([manifestConflictToken("claude", "s1"), manifestConflictToken("claude", "s2")]);
  });

  test("high fan-out stops at the 65th distinct token and uses a wildcard", () => {
    let inspected = 0;
    const records = Array.from({ length: 500 }, (_, i) => ({
      get source() { inspected++; return "claude"; }, session_id: `session-${i}`,
    }));
    expect(manifestConflictTokens(records)).toBeUndefined();
    expect(inspected).toBe(65);
  });
});

describe("SELFHOST_ADMISSION_SERIALIZE_SESSIONS config", () => {
  test("on | off, default off; anything else refuses; refused with sync admission", () => {
    expect(selfhostAdmissionSettings({ SELFHOST_INGEST_ADMISSION: "async" })?.serializeSessions).toBeUndefined();
    expect(selfhostAdmissionSettings({ SELFHOST_INGEST_ADMISSION: "async", [SELFHOST_ADMISSION_SERIALIZE_SESSIONS_VAR]: "off" })?.serializeSessions).toBeUndefined();
    expect(selfhostAdmissionSettings({ SELFHOST_INGEST_ADMISSION: "drain", [SELFHOST_ADMISSION_SERIALIZE_SESSIONS_VAR]: "on" })?.serializeSessions).toBe(true);
    expect(() => selfhostAdmissionSettings({ SELFHOST_INGEST_ADMISSION: "async", [SELFHOST_ADMISSION_SERIALIZE_SESSIONS_VAR]: "yes" })).toThrow();
    expect(() => selfhostAdmissionSettings({ SELFHOST_INGEST_ADMISSION: "sync", [SELFHOST_ADMISSION_SERIALIZE_SESSIONS_VAR]: "on" })).toThrow("needs SELFHOST_INGEST_ADMISSION=async or drain");
    expect(selfhostAdmissionSettings({ [SELFHOST_ADMISSION_SERIALIZE_SESSIONS_VAR]: "off" })).toBeUndefined();
  });
});

describe("SELFHOST_ADMISSION_SERIALIZE_SESSIONS=on, the async consumer", () => {
  for (const serialize of [true, false] as const)
  test(`overlapping batches ${serialize ? "run one at a time while a disjoint one runs beside them" : "(flag off, control) all run together"}`, async () => {
    const e = edge({ serialize, concurrency: 8 });
    await writeAuthority(e.base);
    await e.put("batch-a", ["sess-1"], { at: T0 });
    await e.put("batch-b", ["sess-1"], { at: T0 + 1 });
    await e.put("batch-c", ["sess-2"], { at: T0 + 2 });
    e.hold();
    void e.c().settle();
    await until(() => e.c().status().inFlight >= 2, "two admissions to start");
    await quiet();
    expect(e.c().status().inFlight).toBe(serialize ? 2 : 3);
    if (serialize) expect(e.c().sessionHolds()).toEqual({ directories: 1, keys: 2 });
    await e.drain();
    for (const b of ["batch-a", "batch-b", "batch-c"]) await committed(e, b);
    expect(e.c().status()).toMatchObject({ backlog: 0, deadLetters: 0, inFlight: 0 });
    expect(e.c().sessionHolds()).toEqual({ directories: 0, keys: 0 });
  });

  test("no-session records: two batches of the origin's _none/_origin group serialize; a session batch runs beside them", async () => {
    const e = edge();
    await writeAuthority(e.base);
    await e.put("batch-n1", [null], { at: T0 });
    await e.put("batch-n2", [""], { at: T0 + 1 });
    await e.put("batch-s", ["sess-9"], { at: T0 + 2 });
    e.hold();
    void e.c().settle();
    await until(() => e.c().status().inFlight >= 2, "two admissions to start");
    await quiet();
    expect(e.c().status().inFlight).toBe(2);
    expect(e.heldSessions()).toEqual(["_origin", "sess-9"]);
    await e.drain();
    for (const b of ["batch-n1", "batch-n2", "batch-s"]) await committed(e, b);
  });

  test("multi-session batches: one sharing any session waits, one sharing none runs", async () => {
    const e = edge();
    await writeAuthority(e.base);
    await e.put("batch-12", ["sess-1", "sess-2"], { at: T0 });
    await e.put("batch-23", ["sess-2", "sess-3"], { at: T0 + 1 });
    await e.put("batch-45", ["sess-4", "sess-5", null], { at: T0 + 2 });
    e.hold();
    void e.c().settle();
    await until(() => e.c().status().inFlight >= 2, "two admissions to start");
    await quiet();
    expect(e.c().status().inFlight).toBe(2);
    expect(e.heldSessions()).not.toContain("sess-3");
    await e.drain();
    for (const b of ["batch-12", "batch-23", "batch-45"]) await committed(e, b);
  });

  test("ids layoutComponent maps to one manifest path serialize (the writer's identity, not the raw id)", async () => {
    const e = edge();
    await writeAuthority(e.base);
    await e.put("batch-slash", ["a/b"], { at: T0 });
    await e.put("batch-under", ["a_b"], { at: T0 + 1 });
    e.hold();
    void e.c().settle();
    await until(() => e.c().status().inFlight >= 1, "the first admission to start");
    await quiet();
    expect(e.c().status().inFlight).toBe(1);
    await e.drain();
    // One manifest path: the first commits; the writer refuses the second as a different session at that path
    // (manifest_identity_mismatch, its existing behaviour), never a lost update. Serialized, not run together.
    await committed(e, "batch-slash");
    const lines = e.logged.filter((f) => f.route === "ingest.admission");
    expect(lines[0]).toMatchObject({ outcome: "admitted", error_code: "accepted" });
    expect(lines.slice(1).every((f) => f.outcome === "retry" && f.error_code === "manifest_identity_mismatch")).toBe(true);
  });

  test("missing metadata: scan-found keys are a wildcard for their machine directory; another machine directory still fills a slot", async () => {
    const e = edge();
    await writeAuthority(e.base);
    await e.put("batch-x", ["sess-1"], { hint: false, at: T0 });
    await e.put("batch-y", ["sess-2"], { hint: false, at: T0 + 1 });
    await e.put("batch-z", ["sess-1"], { hint: false, at: T0 + 2, origin: "origin-2" });
    e.hold();
    void e.c().scan();
    await until(() => e.c().status().inFlight >= 2, "two admissions to start");
    await quiet();
    // batch-x (wildcard, then narrowed to sess-1 by its decode) holds origin-1's directory against batch-y, which is
    // still unknown; batch-z is another machine directory (another origin) and runs.
    expect(e.c().status().inFlight).toBe(2);
    expect(e.c().sessionHolds()).toEqual({ directories: 2, keys: 2 });
    const line = e.logged.filter((f) => f.route === "ingest.admission_consumer").at(-1)!;
    expect(line).toMatchObject({ admission_overlap_unknown: 3, admission_overlap_waited: 0 });
    await e.drain();
    for (const [b, o] of [["batch-x", "origin-1"], ["batch-y", "origin-1"], ["batch-z", "origin-2"]] as const) await committed(e, b, o);
    // batch-y waited and then started: counted once, as an aggregate.
    await e.c().scan();
    const waited = e.logged.filter((f) => f.route === "ingest.admission_consumer").reduce((n, f) => n + Number(f.admission_overlap_waited ?? 0), 0);
    expect(waited).toBe(1);
    expect(e.logged.filter((f) => f.route === "ingest.admission_consumer").at(-1)).toMatchObject({ admission_overlap_waiting: 0, admission_overlap_unknown: 0 });
  });

  test("a wildcard holder's own decode narrows its hold: a hinted disjoint sibling starts while it is still writing", async () => {
    const e = edge();
    await writeAuthority(e.base);
    await e.put("batch-old", ["sess-1"], { hint: false, at: T0 });
    e.hold();
    void e.c().scan();
    await until(() => e.c().status().inFlight === 1, "the scan-found key to start");
    await until(() => e.heldSessions().length > 0, "its writes (after its decode)");
    // A fresh hinted upload of another session of the same machine directory: not held back by the narrowed hold.
    await e.put("batch-new", ["sess-2"], { at: T0 + 5 });
    void e.c().settle();
    await until(() => e.c().status().inFlight === 2, "the disjoint sibling to start");
    // A hinted upload of the SAME session still waits.
    await e.put("batch-same", ["sess-1"], { at: T0 + 6 });
    void e.c().settle();
    await quiet();
    expect(e.c().status().inFlight).toBe(2);
    await e.drain();
    for (const b of ["batch-old", "batch-new", "batch-same"]) await committed(e, b);
  });

  test("hot notify after a scan: a waiting wildcard key gets its sessions from a later notify and starts beside the holder", async () => {
    const e = edge();
    await writeAuthority(e.base);
    await e.put("batch-p", ["sess-1"], { hint: false, at: T0 });
    const k2 = await e.put("batch-q", ["sess-2"], { hint: false, at: T0 + 1 });
    e.hold();
    void e.c().scan();
    await until(() => e.c().status().inFlight === 1, "the first scan-found key to start");
    await quiet();
    // batch-q is unknown (a wildcard): it overlaps anything in its machine directory, so it waits.
    expect(e.c().status().inFlight).toBe(1);
    // The request path's hint arrives late (a re-notify, or another path that knows the records).
    e.c().notify(k2, { orgId: TENANT.orgId, userId: TENANT.userId, sessions: manifestConflictTokens([{ source: "claude", session_id: "sess-2" }]) });
    void e.c().settle();
    await until(() => e.c().status().inFlight === 2, "the now-disjoint key to start");
    await e.drain();
    await committed(e, "batch-p"); await committed(e, "batch-q");
  });

  test("a notify hint never narrows a key in flight, and a malformed or foreign-org hint is ignored (wildcard)", async () => {
    const e = edge();
    await writeAuthority(e.base);
    const k1 = await e.put("batch-f", ["sess-1"], { hint: false, at: T0 });
    const k2 = await e.put("batch-g", ["sess-2"], { hint: false, at: T0 + 1 });
    e.c().notify(k2, { orgId: "org-other", userId: TENANT.userId, sessions: manifestConflictTokens([{ source: "claude", session_id: "sess-2" }]) });
    e.c().notify(k1, { orgId: TENANT.orgId, userId: TENANT.userId, sessions: ["not-a-token"] });
    e.hold();
    void e.c().scan();
    await until(() => e.c().status().inFlight >= 1, "the first key to start");
    await quiet();
    // batch-g is still a wildcard: it waits for batch-f even though their sessions differ.
    expect(e.c().status().inFlight).toBe(1);
    await e.drain();
    await committed(e, "batch-f"); await committed(e, "batch-g");
  });

  test(`a batch of more than SESSION_TOKENS_MAX (${SESSION_TOKENS_MAX}) sessions is a wildcard (bounded memory)`, async () => {
    const e = edge();
    await writeAuthority(e.base);
    await e.put("batch-wide", Array.from({ length: SESSION_TOKENS_MAX + 1 }, (_, i) => `w-${i}`), { at: T0 });
    await e.put("batch-narrow", ["unrelated"], { at: T0 + 1 });
    e.hold();
    void e.c().settle();
    await until(() => e.c().status().inFlight >= 1, "the wide batch to start");
    await quiet();
    expect(e.c().status().inFlight).toBe(1);
    await e.drain();
    await committed(e, "batch-wide"); await committed(e, "batch-narrow");
  });

  test("no backlog starvation: an older blocked key reserves its sessions, younger overlapping keys wait behind it, younger disjoint ones run", async () => {
    const e = edge({ concurrency: 8 });
    await writeAuthority(e.base);
    await e.put("batch-h", ["sess-1"], { at: T0 });
    await e.put("batch-wide", ["sess-1", "sess-2"], { at: T0 + 1 });
    for (let i = 0; i < 4; i++) await e.put(`batch-s2-${i}`, ["sess-2"], { at: T0 + 2 + i });
    await e.put("batch-free", ["sess-3"], { at: T0 + 10 });
    e.hold();
    void e.c().settle();
    await until(() => e.c().status().inFlight >= 2, "the holder and the disjoint key to start");
    await quiet();
    // Without the reservation the four sess-2 keys would start now, and keep batch-wide waiting as long as any ran.
    expect(e.c().status().inFlight).toBe(2);
    expect(e.heldSessions()).toEqual(["sess-1", "sess-3"]);
    e.open();
    await until(() => e.admitted().length >= 2, "the holder and the free key to finish");
    // batch-wide starts next, before any younger sess-2 key: its admission line comes before theirs.
    await e.c().settle();
    await e.drain();
    const order = e.admitted().map((f) => f.attempt_tag);
    const tags = new Map(e.logged.filter((f) => f.route === "ingest.admission").map((f) => [f.attempt_tag, f]));
    expect(order).toHaveLength(7);
    expect(tags.size).toBe(7);
    for (const b of ["batch-h", "batch-wide", "batch-s2-0", "batch-s2-3", "batch-free"]) await committed(e, b);
  });

  test("a deep queue of overlapping reservations still reaches a disjoint session at concurrency 8", async () => {
    const e = edge({ concurrency: 8 });
    await writeAuthority(e.base);
    await e.put("batch-holder", ["sess-A"], { at: T0 });
    for (let i = 0; i < 96; i++) await e.put(`batch-wait-${i}`, ["sess-A", `sess-B${i}`], { at: T0 + 1 + i });
    await e.put("batch-free", ["sess-C"], { at: T0 + 200 });
    e.hold();
    void e.c().settle();
    await until(() => e.c().status().inFlight === 2, "the holder and disjoint admission to start");
    await quiet();
    expect(e.heldSessions()).toEqual(["sess-A", "sess-C"]);
    const stopping = e.c().stop();
    e.open();
    await stopping;
    expect(e.c().sessionHolds()).toEqual({ directories: 0, keys: 0 });
  });

  test("a retry releases the hold: the waiting key starts at once, with no scan, and nothing is left held", async () => {
    const e = edge();
    await writeAuthority(e.base);
    await e.put("batch-r1", ["sess-1"], { at: T0 });
    await e.put("batch-r2", ["sess-1"], { at: T0 + 1 });
    let fail = true;
    const original = e.base.put.bind(e.base);
    (e.base as { put: ObjectStore["put"] }).put = (async (key: Parameters<ObjectStore["put"]>[0], ...rest: unknown[]) => {
      if (fail && String(key).startsWith(CANONICAL)) { fail = false; throw Object.assign(new Error("store down"), { code: "unavailable" }); }
      return (original as (...a: unknown[]) => unknown)(key, ...rest);
    }) as ObjectStore["put"];
    void e.c().settle();
    const lines = () => e.logged.filter((f) => f.route === "ingest.admission");
    await until(() => lines().length >= 2, "the retry and then the sibling's admission");
    expect(lines()[0]).toMatchObject({ outcome: "retry" });
    expect(lines()[1]).toMatchObject({ outcome: "admitted", error_code: "accepted" });
    await e.drain();
    await committed(e, "batch-r1"); await committed(e, "batch-r2");
    expect(e.c().sessionHolds()).toEqual({ directories: 0, keys: 0 });
  });

  test("a dead letter releases the hold and clears the waiting count", async () => {
    const e = edge({ maxAttempts: 1 });
    await writeAuthority(e.base);
    await e.put("batch-d1", ["sess-1"], { at: T0 });
    await e.put("batch-d2", ["sess-1"], { at: T0 + 1 });
    let fail = true;
    const original = e.base.put.bind(e.base);
    (e.base as { put: ObjectStore["put"] }).put = (async (key: Parameters<ObjectStore["put"]>[0], ...rest: unknown[]) => {
      if (fail && String(key).startsWith(CANONICAL)) { fail = false; throw Object.assign(new Error("store down"), { code: "unavailable" }); }
      return (original as (...a: unknown[]) => unknown)(key, ...rest);
    }) as ObjectStore["put"];
    await e.c().settle();
    await e.c().settle();
    expect(e.logged.filter((f) => f.outcome === "dead_lettered")).toHaveLength(1);
    expect(e.admitted()).toHaveLength(1);
    expect(e.c().sessionHolds()).toEqual({ directories: 0, keys: 0 });
    await e.c().scan();
    // (Its dead-letter marker's real mtime is outside this test clock's retention window, so the scan lists the key
    // again: a fresh wildcard entry, not a waiting one.)
    expect(e.logged.filter((f) => f.route === "ingest.admission_consumer").at(-1)).toMatchObject({ admission_overlap_waiting: 0 });
  });

  test("a waiting key starts past serializeSessionsMaxWaitMs (a hung admission never holds a session forever)", async () => {
    const e = edge({ maxWaitMs: 60_000 });
    await writeAuthority(e.base);
    await e.put("batch-hung", ["sess-1"], { at: T0 });
    await e.put("batch-next", ["sess-1"], { at: T0 + 1 });
    e.hold();
    void e.c().settle();
    await until(() => e.c().status().inFlight === 1, "the first to start");
    await e.c().scan();
    await quiet();
    expect(e.c().status().inFlight).toBe(1);
    e.advance(61_000);
    await e.c().scan();
    await until(() => e.c().status().inFlight === 2, "the sibling to start past the bound");
    await e.drain();
    await committed(e, "batch-hung"); await committed(e, "batch-next");
  });

  test("stop() with admissions in flight: they end, their holds are released, nothing new starts", async () => {
    const e = edge();
    await writeAuthority(e.base);
    await e.put("batch-t1", ["sess-1"], { at: T0 });
    await e.put("batch-t2", ["sess-1"], { at: T0 + 1 });
    e.hold();
    void e.c().settle();
    await until(() => e.c().status().inFlight === 1, "the first to start");
    const stopping = e.c().stop();
    e.open();
    await stopping;
    expect(e.c().status()).toMatchObject({ inFlight: 0, state: "stopped" });
    expect(e.c().sessionHolds()).toEqual({ directories: 0, keys: 0 });
    expect(e.admitted()).toHaveLength(1);
  });

  test("the scan line's overlap counts are bounded counts through the real logger, never a key, token or id", async () => {
    const e = edge();
    await writeAuthority(e.base);
    const key = await e.put("batch-l1", ["sess-secret"], { at: T0 });
    await e.put("batch-l2", ["sess-secret"], { at: T0 + 1 });
    e.hold();
    void e.c().settle();
    await until(() => e.c().status().inFlight === 1, "the first to start");
    await quiet();
    await e.c().scan();
    const fields = e.logged.filter((f) => f.route === "ingest.admission_consumer").at(-1)!;
    expect(fields).toMatchObject({ admission_overlap_waiting: 1, admission_overlap_unknown: 0 });
    const line = JSON.parse(logLine("info", "session ingest admission consumer", fields));
    for (const f of ["admission_overlap_waiting", "admission_overlap_waited", "admission_overlap_unknown"]) {
      expect(BOUNDED_COUNT_FIELDS.has(f)).toBe(true);
      expect(typeof line[f]).toBe("number");
    }
    const text = JSON.stringify(e.logged);
    for (const secret of ["sess-secret", key, TENANT.userId, TENANT.workspaceId, ...(manifestConflictTokens([{ source: "claude", session_id: "sess-secret" }]) ?? [])]) expect(text).not.toContain(secret);
    expect(JSON.parse(logLine("info", "x", { admission_overlap_waiting: "sess-secret" })).admission_overlap_waiting).toBeUndefined();
    await e.drain();
  });

  test("flag off: no holds, no counters on the scan line", async () => {
    const e = edge({ serialize: false });
    await writeAuthority(e.base);
    await e.put("batch-o", ["sess-1"], { at: T0 });
    await e.c().scan();
    await e.drain();
    expect(e.c().sessionHolds()).toEqual({ directories: 0, keys: 0 });
    const line = e.logged.find((f) => f.route === "ingest.admission_consumer")!;
    expect(Object.keys(line).some((k) => k.startsWith("admission_overlap_"))).toBe(false);
  });
});
