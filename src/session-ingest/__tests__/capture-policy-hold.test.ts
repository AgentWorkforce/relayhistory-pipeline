/**
 * "New sessions only" per session (capture-policy-hold.ts) through the real delivery core (deliverBatch over a
 * filesystem store and the in-memory ledger): a session is judged by the start Desktop recorded, never by when its
 * upload arrives; a predating session is acknowledged and never stored, in every later batch too; a session whose
 * start is not known yet is held and released or deleted once it is; nothing ever refuses (and so stalls) a batch.
 */
import { afterEach, describe, expect, test } from "bun:test";
import { zstdDecompressSync } from "node:zlib";
import { createHash } from "node:crypto";
import { objectKey, readAll, type ObjectStore } from "../../shared/vendor.ts";
import { sanitizeLogField } from "../../shared/log.ts";
import { ADMISSION_ACCEPT_VALUE, beginPrivacyControl, decodeInbox, encodeInbox, enqueueAdmission, enqueueShepherdAdmission, inboxKey, settlePrivacyControl, type AdmissionMessage } from "../async-admission.ts";
import { admitMessage, consumerGate } from "../admission-consumer.ts";
import { s3EraseFenceGuard, writeSessionEraseTombstones } from "../s3-erase-fence.ts";
import { SHEPHERD_ORIGIN } from "../shepherd-request.ts";
import type { SessionWriteGuard } from "../../session-erase/runtime.ts";
import { createIngestApp, SYNC_SCOPE } from "../app.ts";
import { CapturePolicyUnresolved, relaycontrolCapturePolicyResolver } from "../capture-policy-resolve.ts";
import { prepareDelivery } from "../vendor/delivery/prepare.ts";
import { capturePolicyRuntime, holdHoursFromEnv, judgeBatch, sweepHolds, type CapturePolicyGate, type CapturePolicyMode, type CapturePolicyRuntime } from "../capture-policy-hold.ts";
import { capturePolicySessionPatterns, capturePolicyUserPrefixes, sessionHash } from "../capture-policy-layout.ts";
import { deliverBatch, deliverPrepared, type DeliverDeps } from "../deliver.ts";
import { TURN_ORIGIN_ID } from "../turns.ts";
import { MemoryLedger, TENANT, batch, record, scratchStore } from "./support.ts";
import type { HistoryExportRecord } from "../vendor/delivery/delivery-contracts.ts";

const cleanups: (() => void)[] = [];
afterEach(() => cleanups.splice(0).forEach((f) => f()));
const noSleep = async () => {};

const DAY = 86_400_000;
const SINCE = Date.UTC(2026, 11, 1);

async function listAll(store: ObjectStore, prefix: string): Promise<string[]> {
  const out: string[] = [];
  let cursor: string | undefined;
  do {
    const page = await store.list(objectKey(prefix.replace(/\/+$/, "")), cursor);
    out.push(...page.items.map((i) => String(i.key)).filter((k) => k.startsWith(prefix)));
    cursor = page.nextCursor;
  } while (cursor);
  return out.sort();
}

/** Every stored transcript chunk's text, joined. */
async function stored(store: ObjectStore): Promise<string> {
  const keys = (await listAll(store, "96bulls/org-a/v1")).filter((k) => k.endsWith(".ndjson.zst"));
  const texts = await Promise.all(keys.map(async (k) => new TextDecoder().decode(zstdDecompressSync(await readAll((await store.getObject(objectKey(k))).body)))));
  return texts.join("");
}

const holds = (store: ObjectStore) => listAll(store, "96bulls/org-a/capture-policy-hold/");
const verdicts = (store: ObjectStore) => listAll(store, "96bulls/org-a/capture-policy-verdict/");

/** A `session` record carrying the start Desktop recorded (first_activity_ms). */
const sessionRow = (session_id: string, first_activity_ms: number | null, revision = 1) =>
  record({ record_id: `row-${session_id}`, revision, revision_id: `row-${session_id}:r${revision}`, kind: "session", session_id,
    payload: { session_id, source: "claude", first_activity_ms, last_activity_ms: first_activity_ms } });
const event = (session_id: string, id: string, text = `said-${id}`) =>
  record({ record_id: `ev-${id}`, session_id, payload: { text, ts_ms: SINCE } });

function setup(opts: { mode?: CapturePolicyMode; sinceMs?: number | null; nowMs?: number } = {}) {
  const s = scratchStore();
  cleanups.push(s.done);
  const store = s.store;
  const ledger = new MemoryLedger();
  const logs: Record<string, unknown>[] = [];
  const clock = { now: opts.nowMs ?? SINCE + DAY };
  const runtime: CapturePolicyRuntime = capturePolicyRuntime({ store, keyRoot: "96bulls", nowMs: () => clock.now, log: (f) => logs.push(f) });
  // The automatic sweep stays off unless a test runs it explicitly.
  runtime.sweptAt.set(TENANT.orgId, Number.MAX_SAFE_INTEGER);
  const deps: DeliverDeps = { ledger, target: { store, keyRoot: "96bulls", sleep: noSleep } };
  const gate = (sinceMs: number | null = opts.sinceMs === undefined ? SINCE : opts.sinceMs, mode: CapturePolicyMode = opts.mode ?? "enforce"): CapturePolicyGate => {
    const g: CapturePolicyGate = { runtime, mode, ...(sinceMs !== null ? { sinceMs } : {}),
      release: async (t, p, privacyGate) => { await deliverPrepared({ ...deps, capturePolicy: g, admissionGate: privacyGate }, t, p); } };
    return g;
  };
  let n = 0;
  const send = async (records: HistoryExportRecord[], g: CapturePolicyGate = gate(), over: { origin_id?: string } = {}) =>
    deliverBatch({ ...deps, capturePolicy: g }, TENANT, await batch(records, { batch_id: `batch-${++n}`, ...over }));
  return { store, ledger, logs, clock, runtime, gate, send, deps };
}

describe("judged by the start Desktop recorded, never by arrival", () => {
  test("a session started after the policy is stored, even when its upload arrives days later (an offline laptop)", async () => {
    const { store, send } = setup({ nowMs: SINCE + 30 * DAY });
    const result = await send([sessionRow("fresh", SINCE + 1), event("fresh", "a")]);
    expect(result.outcome).toBe("accepted");
    expect(result.capturePolicyWithheld).toBeUndefined();
    expect(await stored(store)).toContain("said-a");
    expect(await verdicts(store)).toHaveLength(1);
  });

  test("a session started at the policy time is new; one started before it predates", async () => {
    const { store, send } = setup();
    await send([sessionRow("edge", SINCE), event("edge", "e")]);
    const result = await send([sessionRow("old", SINCE - 1), event("old", "o")]);
    expect(await stored(store)).toContain("said-e");
    expect(await stored(store)).not.toContain("said-o");
    expect(result.capturePolicyWithheld).toEqual([["claude", "old"]]);
  });
});

describe("a predating session is acknowledged and never stored, and never stalls the batch", () => {
  test("its records are in the receipt, nothing of it is written, and the rest of the batch is", async () => {
    const { store, ledger, send } = setup();
    const result = await send([sessionRow("old", SINCE - DAY), event("old", "o1"), sessionRow("new", SINCE + 5), event("new", "n1")]);
    expect(result.receipt.acceptedRevisionIds).toEqual(["row-old:r1", "ev-o1:r1", "row-new:r1", "ev-n1:r1"]);
    expect(result.stats.capture_policy_withheld).toBe(1);
    const all = await stored(store);
    expect(all).toContain("said-n1");
    expect(all).not.toContain("said-o1");
    // The withheld session is not committed as written, so the ledger never counts its revisions as stored.
    expect(ledger.commits.at(-1)!.sessions).toEqual([["claude", "new"]]);
  });

  test("later batches of it without a session record are dropped too (no bisection leak)", async () => {
    const { store, send } = setup();
    await send([sessionRow("old", SINCE - DAY), event("old", "o1")]);
    const later = await send([event("old", "o2"), event("old", "o3")]);
    expect(later.outcome).toBe("accepted_all_deleted");
    expect(later.capturePolicyWithheld).toEqual([["claude", "old"]]);
    expect(await stored(store)).not.toContain("said-o");
  });

  test("a batch retried after the policy was saved (prepared under all) is withheld, not refused", async () => {
    const { store, send } = setup();
    // The same batch id a client prepared before the save; the server only sees it now.
    const result = await send([sessionRow("before", SINCE - 3 * DAY), event("before", "b1")]);
    expect(result.outcome).toBe("accepted_all_deleted");
    expect(await stored(store)).not.toContain("said-b1");
  });

  test("the first verdict stands: a later record claiming an earlier start is logged, not acted on", async () => {
    const { store, logs, send } = setup();
    await send([sessionRow("s", SINCE + 10), event("s", "a")]);
    await send([sessionRow("s", SINCE - 10, 2), event("s", "b")]);
    expect(await stored(store)).toContain("said-b");
    expect(logs).toContainEqual(expect.objectContaining({ route: "ingest.capture_policy", outcome: "start_moved" }));
  });
});

describe("a session whose start is not known yet is held, then released or deleted", () => {
  test("events before the session record: held, then stored once the start shows the session is new", async () => {
    const { store, send } = setup();
    const first = await send([event("s", "early1"), event("s", "early2")]);
    expect(first.receipt.acceptedRevisionIds).toEqual(["ev-early1:r1", "ev-early2:r1"]);
    expect(first.stats.capture_policy_held).toBe(1);
    expect(await stored(store)).not.toContain("said-early");
    expect(await holds(store)).toHaveLength(1);

    await send([sessionRow("s", SINCE + 60_000), event("s", "late")]);
    const all = await stored(store);
    expect(all).toContain("said-early1");
    expect(all).toContain("said-early2");
    expect(all).toContain("said-late");
    expect(await holds(store)).toHaveLength(0);
  });

  test("a session record with no start yet is held with the rest", async () => {
    const { store, send } = setup();
    await send([sessionRow("s", null), event("s", "x")]);
    expect(await stored(store)).not.toContain("said-x");
    expect(await holds(store)).toHaveLength(1);
  });

  test("events before the session record of a predating session: deleted, never stored", async () => {
    const { store, send } = setup();
    await send([event("s", "early")]);
    await send([sessionRow("s", SINCE - DAY)]);
    expect(await stored(store)).not.toContain("said-early");
    expect(await holds(store)).toHaveLength(0);
  });

  test("a hold whose start never arrives is deleted after the hold TTL (fail closed)", async () => {
    const { store, runtime, clock, send, gate } = setup();
    await send([event("s", "orphan")]);
    clock.now += 71 * 3_600_000;
    await sweepHolds(gate(), TENANT.orgId, { force: true });
    expect(await holds(store)).toHaveLength(1);
    clock.now += 2 * 3_600_000;
    await sweepHolds(gate(), TENANT.orgId, { force: true });
    expect(await holds(store)).toHaveLength(0);
    expect(await stored(store)).not.toContain("said-orphan");
    expect(runtime.holdTtlMs).toBe(72 * 3_600_000);
  });

  test("the sweep releases a hold whose verdict another replica wrote", async () => {
    const { store, send, gate, runtime } = setup();
    await send([event("s", "early")]);
    // Another process decided the session; this one only finds the verdict on its sweep.
    const other = capturePolicyRuntime({ store, keyRoot: "96bulls", log: () => {} });
    await judgeBatch({ ...gate(), runtime: other }, TENANT, { originId: "origin-1", records: [{ ...sessionRow("s", SINCE + 1), digest: "0".repeat(64) }] }, new Set());
    runtime.verdicts.clear();
    await sweepHolds(gate(), TENANT.orgId, { force: true });
    expect(await stored(store)).toContain("said-early");
    expect(await holds(store)).toHaveLength(0);
  });

  test("a caller with no new-session restriction (an override role) never releases another member's hold", async () => {
    const { store, send, gate } = setup();
    await send([event("s", "early")]);
    await sweepHolds(gate(null), TENANT.orgId, { force: true });
    expect(await holds(store)).toHaveLength(1);
    expect(await stored(store)).not.toContain("said-early");
  });

  test("a reset completed after the hold refuses its release: the hold is deleted, nothing stored", async () => {
    const { store, send } = setup();
    await send([event("s", "early")]);
    const control = { epoch: "e1", version: "1" };
    const begun = await beginPrivacyControl(store, "96bulls", TENANT, control, SINCE + DAY);
    await settlePrivacyControl(store, "96bulls", TENANT, control, begun, "applied");
    await send([sessionRow("s", SINCE + 1)]);
    expect(await stored(store)).not.toContain("said-early");
    expect(await holds(store)).toHaveLength(0);
  });

  test("a session the user deleted is not judged (its records are dropped by the deletion fence)", async () => {
    const { store, ledger, send } = setup();
    ledger.deleted.add(JSON.stringify(["claude", "gone"]));
    const result = await send([event("gone", "g"), sessionRow("kept", SINCE + 1), event("kept", "k")]);
    expect(result.stats.capture_policy_held).toBe(0);
    expect(result.stats.deleted_sessions).toBe(1);
    expect(await holds(store)).toHaveLength(0);
    expect(await stored(store)).toContain("said-k");
    expect(await stored(store)).not.toContain("said-g");
  });
});

describe("scope", () => {
  test("report mode stores everything, reads and writes no verdict or hold, and logs what enforce would do", async () => {
    const { store, logs, send } = setup({ mode: "report" });
    await send([sessionRow("old", SINCE - DAY), event("old", "o"), event("u", "unknown")]);
    expect(await stored(store)).toContain("said-o");
    expect(await stored(store)).toContain("said-unknown");
    expect(await verdicts(store)).toHaveLength(0);
    expect(await holds(store)).toHaveLength(0);
    expect(logs).toContainEqual({ route: "ingest.capture_policy", outcome: "session_predates", count: 1, capture_policy_mode: "report" });
    expect(logs).toContainEqual({ route: "ingest.capture_policy", outcome: "start_unknown", count: 1, capture_policy_mode: "report" });
    // Every field survives the production log filter.
    for (const line of logs) for (const [k, v] of Object.entries(line)) expect([k, sanitizeLogField(k, v)]).toEqual([k, v]);
  });

  test("no new-session restriction: nothing is judged", async () => {
    const { store, send } = setup({ sinceMs: null });
    await send([sessionRow("old", 0), event("old", "o")]);
    expect(await stored(store)).toContain("said-o");
    expect(await verdicts(store)).toHaveLength(0);
  });

  test("records with no session ride along", async () => {
    const { store, send } = setup();
    const result = await send([record({ record_id: "presence", session_id: null, kind: "presence", payload: { text: "said-presence" } })]);
    expect(result.outcome).toBe("accepted");
    expect(await holds(store)).toHaveLength(0);
  });

  test("relay turns are never judged", async () => {
    const { gate } = setup();
    const judged = await judgeBatch(gate(), TENANT, { originId: TURN_ORIGIN_ID, records: [{ ...event("t", "1"), digest: "0".repeat(64) }] }, new Set());
    expect(judged.held.size + judged.withheld.size).toBe(0);
  });

  test("RELAYHISTORY_SELFHOST_CAPTURE_POLICY_HOLD_HOURS: default 72, 1..336, anything else refuses startup", () => {
    expect(holdHoursFromEnv(undefined)).toBe(72);
    expect(holdHoursFromEnv("")).toBe(72);
    expect(holdHoursFromEnv("1")).toBe(1);
    expect(holdHoursFromEnv("336")).toBe(336);
    for (const raw of ["0", "337", "01", "1.5", "-1", "abc"]) expect(() => holdHoursFromEnv(raw)).toThrow("RELAYHISTORY_SELFHOST_CAPTURE_POLICY_HOLD_HOURS");
  });
});

describe("erasure reaches verdicts and holds", () => {
  test("the session patterns match this session under any user and no other session", async () => {
    const { store, send } = setup();
    await send([event("s", "early")]);
    const [hold] = await holds(store);
    const patterns = capturePolicySessionPatterns("96bulls", TENANT.orgId, TENANT.workspaceId, "claude", "s");
    expect(patterns.some((p) => hold!.startsWith(p.prefix) && p.match.test(hold!))).toBe(true);
    const other = capturePolicySessionPatterns("96bulls", TENANT.orgId, TENANT.workspaceId, "claude", "s2");
    expect(other.some((p) => p.match.test(hold!))).toBe(false);
    expect(hold).toContain(`/s=${sessionHash("claude", "s")}/`);
  });

  test("the user prefixes hold every verdict and hold of the user", async () => {
    const { store, send } = setup();
    await send([event("s", "early")]);
    await send([sessionRow("t", SINCE - 1)]);
    const prefixes = capturePolicyUserPrefixes("96bulls", TENANT.orgId, TENANT.workspaceId, TENANT.userId);
    for (const key of [...await holds(store), ...await verdicts(store)]) expect(prefixes.some((p) => key.startsWith(p))).toBe(true);
    expect(capturePolicyUserPrefixes("96bulls", TENANT.orgId, TENANT.workspaceId, "user-2")).not.toEqual(prefixes);
  });
});

describe("queued uploads: the HTTP-queued inbox carries the edge's judgment; a direct upload asks relay-control", () => {
  const zstd = (b: Uint8Array) => new Uint8Array(zstdDecompressSync(b));
  const identity = (sinceMs?: number) => ({ ...TENANT, scopes: [SYNC_SCOPE], admission: ADMISSION_ACCEPT_VALUE, role: "member",
    capturePolicy: { revision: 7, settings: { sharing_mode: "new" }, ...(sinceMs !== undefined ? { sharingModeSinceMs: sinceMs } : {}) } });

  test("an HTTP-queued batch: the inbox names the since, and the consumer withholds the predating session", async () => {
    const { store, runtime } = setup();
    const sent: AdmissionMessage[] = [];
    const app = createIngestApp({
      identify: () => identity(SINCE) as never, log: () => {}, capturePolicyUploads: "enforce", capturePolicyRuntime: runtime,
      deliver: { ledger: new MemoryLedger(), acceptanceMode: "canonical", target: { store, keyRoot: "96bulls" } } as never,
      asyncAdmission: { mode: "on", enqueue: async (m) => void sent.push(m), nowMs: () => SINCE + DAY, selfhost: { identityOf: () => identity(SINCE) as never } },
    });
    const res = await app.request("/v1/delivery/batches", { method: "POST", headers: { "content-type": "application/json", "x-agent-relay-capture-policy-revision": "7" },
      body: JSON.stringify({ protocolVersion: 1, batch: await batch([sessionRow("old", SINCE - DAY), event("old", "o")]) }) });
    expect(res.status).toBe(200);
    expect(sent).toHaveLength(1);
    const decoded = await decodeInbox("96bulls", sent[0]!.key, zstd(await readAll((await store.getObject(objectKey(sent[0]!.key))).body)));
    expect(decoded?.capturePolicy).toEqual({ sinceMs: SINCE });
    const r = await admitMessage({ mode: "on", deliver: { ledger: new MemoryLedger(), target: { store, keyRoot: "96bulls" } } as never, custodySource: "relayhistory",
      decompress: zstd, nowMs: () => SINCE + DAY, capturePolicy: { runtime, mode: "enforce" } }, sent[0]!, 1);
    expect(r).toMatchObject({ action: "ack", outcome: "admitted" });
    expect(await stored(store)).not.toContain("said-o");
  });

  test("a caller whose policy restricts nothing: the inbox says so (null) and relay-control is never asked", async () => {
    const { store, runtime } = setup();
    const prepared = await prepareDelivery(TENANT, await batch([sessionRow("old", 0), event("old", "o")]));
    const key = await enqueueAdmission({ store, keyRoot: "96bulls", enqueue: async () => {} }, TENANT, prepared, SINCE, 0, undefined, { sinceMs: null });
    let asked = 0;
    const r = await admitMessage({ mode: "on", deliver: { ledger: new MemoryLedger(), target: { store, keyRoot: "96bulls" } } as never, custodySource: "relayhistory",
      decompress: zstd, nowMs: () => SINCE, capturePolicy: { runtime, mode: "enforce", resolve: async () => { asked++; return SINCE; } } }, { v: 1, kind: "ingest-admission", key }, 1);
    expect(r).toMatchObject({ action: "ack", outcome: "admitted" });
    expect(asked).toBe(0);
    expect(await stored(store)).toContain("said-o");
  });

  test("a direct upload (no judgment in its inbox) is judged with relay-control's answer for its user", async () => {
    const { store, runtime } = setup();
    const prepared = await prepareDelivery(TENANT, await batch([sessionRow("old", SINCE - DAY), event("old", "o")]));
    const key = await enqueueAdmission({ store, keyRoot: "96bulls", enqueue: async () => {} }, TENANT, prepared, SINCE, 0);
    const asked: unknown[] = [];
    const r = await admitMessage({ mode: "on", deliver: { ledger: new MemoryLedger(), target: { store, keyRoot: "96bulls" } } as never, custodySource: "relayhistory",
      decompress: zstd, nowMs: () => SINCE, capturePolicy: { runtime, mode: "enforce", resolve: async (t) => { asked.push(t); return SINCE; } } }, { v: 1, kind: "ingest-admission", key }, 1);
    expect(r).toMatchObject({ action: "ack", outcome: "admitted" });
    expect(asked).toEqual([TENANT]);
    expect(await stored(store)).not.toContain("said-o");
  });

  test("relay-control cannot say: enforce retries (the inbox keeps the bytes); report stores", async () => {
    for (const mode of ["enforce", "report"] as const) {
      const { store, runtime } = setup({ mode });
      const prepared = await prepareDelivery(TENANT, await batch([sessionRow("s", SINCE - DAY), event("s", "x")]));
      const key = await enqueueAdmission({ store, keyRoot: "96bulls", enqueue: async () => {} }, TENANT, prepared, SINCE, 0);
      const r = await admitMessage({ mode: "on", deliver: { ledger: new MemoryLedger(), target: { store, keyRoot: "96bulls" } } as never, custodySource: "relayhistory",
        decompress: zstd, nowMs: () => SINCE, capturePolicy: { runtime, mode, resolve: async () => { throw new CapturePolicyUnresolved("status_404"); } } }, { v: 1, kind: "ingest-admission", key }, 1);
      if (mode === "enforce") {
        expect(r).toMatchObject({ action: "retry" });
        expect(await stored(store)).toBe("");
      } else {
        expect(r).toMatchObject({ action: "ack", outcome: "admitted" });
        expect(await stored(store)).toContain("said-x");
      }
    }
  });

  test("a malformed stored policy is a malformed inbox object, never ignored", async () => {
    const prepared = await prepareDelivery(TENANT, await batch([event("s", "x")]));
    const key = inboxKey("96bulls", TENANT, prepared.originId, prepared.receipt.receiptId, SINCE, "0123456789abcdef");
    for (const policy of [{ sinceMs: -1 }, { sinceMs: "1" }, { sinceMs: 1, extra: true }, {}]) {
      await expect(decodeInbox("96bulls", key, zstd(encodeInbox(TENANT, prepared, SINCE, 0, undefined, policy as never)))).rejects.toThrow();
    }
    expect((await decodeInbox("96bulls", key, zstd(encodeInbox(TENANT, prepared, SINCE, 0, undefined, { sinceMs: 5 }))))?.capturePolicy).toEqual({ sinceMs: 5 });
    expect((await decodeInbox("96bulls", key, zstd(encodeInbox(TENANT, prepared, SINCE, 0))))?.capturePolicy).toBeUndefined();
  });
});

describe("relaycontrolCapturePolicyResolver", () => {
  const ORG = "6f0e2a6c-1d1e-4c55-9d3c-0b9f3f7f2a10", USER = "0b7c1e9a-5f2d-4a7e-8c3b-9d6e1f2a3b4c";
  const tenant = { orgId: ORG, workspaceId: "ws-a", userId: USER };
  const answer = (entry: Record<string, unknown>, status = 200) => new Response(JSON.stringify({ members: [{ user: USER, org: ORG, ...entry }] }), { status });

  test("asks Control's internal route with the service secret and answers the caller's new-sessions time, cached", async () => {
    const calls: { url: string; init: RequestInit }[] = [];
    const resolve = relaycontrolCapturePolicyResolver({ url: "http://control.internal:8080/", secret: "s3cret", now: () => 0,
      fetch: (async (url: string, init: RequestInit) => { calls.push({ url, init }); return answer({ role: "member", capture_policy: { version: 1, revision: 4, settings: { sharing_mode: "new" }, sharing_mode_since: "2026-12-01T00:00:00.000Z" } }); }) as never });
    expect(await resolve(tenant)).toBe(SINCE);
    expect(await resolve(tenant)).toBe(SINCE);
    expect(calls).toHaveLength(1);
    expect(calls[0]!.url).toBe("http://control.internal:8080/internal/v1/auth/capture-policy");
    expect((calls[0]!.init.headers as Record<string, string>).authorization).toBe("Bearer s3cret");
    expect(JSON.parse(String(calls[0]!.init.body))).toEqual({ members: [{ user: USER, org: ORG }] });
  });

  test("no policy, another mode, or an override role (served no sharing mode): no restriction", async () => {
    for (const capture_policy of [null, { version: 1, revision: 2, settings: { sharing_mode: "all" } }, { version: 1, revision: 2, settings: {} }]) {
      const resolve = relaycontrolCapturePolicyResolver({ url: "http://c", secret: "s", fetch: (async () => answer({ role: "owner", capture_policy })) as never });
      expect(await resolve(tenant)).toBeUndefined();
    }
  });

  test("an older Control (404), a non-member, a foreign answer or a network failure cannot say", async () => {
    const cases: (() => Promise<Response>)[] = [
      async () => new Response("{}", { status: 404 }),
      async () => answer({ role: null, capture_policy: null }),
      async () => new Response(JSON.stringify({ members: [{ user: "someone-else", org: ORG, role: "member", capture_policy: null }] })),
      async () => new Response("not json"),
      async () => { throw new TypeError("fetch failed"); },
    ];
    for (const f of cases) {
      const resolve = relaycontrolCapturePolicyResolver({ url: "http://c", secret: "s", fetch: f as never });
      await expect(resolve(tenant)).rejects.toBeInstanceOf(CapturePolicyUnresolved);
    }
  });
});

describe("the S3 ledger (INGEST_LEDGER=s3): a released hold is a fresh internal batch, never a reused revision", () => {
  test("events held before the start are stored once it arrives; a replayed original batch changes nothing", async () => {
    const { store, runtime, gate } = setup();
    const { fenceAuthorityKey } = await import("../ledger-s3.ts");
    const { selfhostS3Ledger } = await import("../selfhost-server.ts");
    await store.put(objectKey(fenceAuthorityKey("96bulls")), new TextEncoder().encode(JSON.stringify({ v: 1, fenceBackfill: "complete", revisionBackfill: "complete",
      ownershipBackfill: "complete", controlMirror: "on", rearmSweeper: "live", revisionLayout: "4096", workerHttpAdmission: "off", writtenAtMs: SINCE })), { contentType: "application/json" });
    const deps: DeliverDeps = { ledger: selfhostS3Ledger("96bulls", { store, run: (async () => { throw new Error("no sql on the upload path"); }) as never }),
      acceptanceMode: "canonical", target: { store, keyRoot: "96bulls", sleep: noSleep } };
    const g: CapturePolicyGate = { ...gate(), release: async (t, p, privacyGate) => { await deliverPrepared({ ...deps, capturePolicy: g, admissionGate: privacyGate }, t, p); } };
    void runtime;
    const early = await batch([event("s", "early")], { batch_id: "s3-1" });
    expect((await deliverBatch({ ...deps, capturePolicy: g }, TENANT, early)).stats.capture_policy_held).toBe(1);
    await deliverBatch({ ...deps, capturePolicy: g }, TENANT, await batch([sessionRow("s", SINCE + 1), event("s", "late")], { batch_id: "s3-2" }));
    expect(await stored(store)).toContain("said-early");
    expect(await stored(store)).toContain("said-late");
    expect(await holds(store)).toHaveLength(0);
    // Desktop retries the first batch (a lost response): a replay, nothing held or written again.
    const replay = await deliverBatch({ ...deps, capturePolicy: g }, TENANT, early);
    expect(replay.outcome).toMatch(/^replay/);
    expect(await holds(store)).toHaveLength(0);
  });
});

describe("a shepherd queued upload carries the edge's verdict, pinned to the first request", () => {
  const zstd = (b: Uint8Array) => new Uint8Array(zstdDecompressSync(b));
  const shepherdSession = "chatgpt-" + "1".repeat(64);
  const shepherdEvent = "relay-note:" + "2".repeat(64);
  const shepherdRecordId = "chatgpt:" + shepherdSession + ":" + shepherdEvent;
  /** A verified shepherd grant for exactly these wire bytes (app.ts checks them before parsing). */
  const shepherdIdentity = (sinceMs: number, body: string) => ({ ...TENANT, scopes: ["shepherd:batch"], admission: ADMISSION_ACCEPT_VALUE, role: "member",
    shepherdBatch: { sha256: createHash("sha256").update(body).digest("hex"), bytes: Buffer.byteLength(body), exp: Math.floor(Date.now() / 1000) + 60 },
    capturePolicy: { revision: 7, settings: { sharing_mode: "new" }, sharingModeSinceMs: sinceMs } });
  /** One valid shepherd event (shepherd-request.ts): it never carries a session start, so "new sessions only" holds it. */
  const shepherdBatch = async () => {
    const item = record({ record_id: shepherdRecordId, revision_id: shepherdRecordId + ":1", source: "chatgpt", origin_id: SHEPHERD_ORIGIN, session_id: shepherdSession,
      payload: { ts_ms: SINCE, source_event_id: shepherdEvent, message_id: shepherdEvent, role: "assistant", envelope_type: "shepherd_handoff",
        envelope_record_json: JSON.stringify({ connector: "chatgpt", direction: "note" }), text: "shepherd-said" } });
    return batch([item], { origin_id: SHEPHERD_ORIGIN, instance_id: SHEPHERD_ORIGIN, job_id: "cloud-history-sync", destination_id: "relayhistory",
      batch_id: "relay-shepherd:" + createHash("sha256").update(shepherdRecordId).digest("hex") });
  };
  const consumerDeps = (store: ObjectStore, runtime: CapturePolicyRuntime, capturePolicy: { resolve?: (t: unknown) => Promise<number | undefined> } = {}) =>
    ({ mode: "on", deliver: { ledger: new MemoryLedger(), acceptanceMode: "canonical", target: { store, keyRoot: "96bulls" } } as never, custodySource: "relayhistory",
      decompress: zstd, nowMs: () => SINCE + DAY, capturePolicy: { runtime, mode: "enforce" as const, ...capturePolicy } }) as Parameters<typeof admitMessage>[0];

  test("the shepherd inbox carries the verdict and the consumer applies it with no lookup configured (no retry under enforce)", async () => {
    const { store, runtime } = setup();
    const sent: AdmissionMessage[] = [];
    const body = JSON.stringify({ protocolVersion: 1, batch: await shepherdBatch() });
    const app = createIngestApp({
      identify: () => shepherdIdentity(SINCE, body) as never, log: () => {}, capturePolicyUploads: "enforce", capturePolicyRuntime: runtime,
      deliver: { ledger: new MemoryLedger(), acceptanceMode: "canonical", target: { store, keyRoot: "96bulls" } } as never,
      asyncAdmission: { mode: "on", enqueue: async (m) => void sent.push(m), nowMs: () => SINCE + DAY, selfhost: { identityOf: () => shepherdIdentity(SINCE, body) as never } },
    });
    const res = await app.request("/v1/delivery/batches", { method: "POST", headers: { "content-type": "application/json", "x-agent-relay-capture-policy-revision": "7" },
      body });
    expect(res.status).toBe(202);
    expect(sent).toHaveLength(1);
    expect(sent[0]!.key).toContain("/shepherd/");
    const decoded = await decodeInbox("96bulls", sent[0]!.key, zstd(await readAll((await store.getObject(objectKey(sent[0]!.key))).body)));
    expect(decoded?.shepherd).toBe(true);
    expect(decoded?.capturePolicy).toEqual({ sinceMs: SINCE });
    const r = await admitMessage(consumerDeps(store, runtime), sent[0]!, 1);
    expect(r).toMatchObject({ action: "ack", outcome: "admitted" });
    expect(await stored(store)).not.toContain("shepherd-said");
    expect(await holds(store)).toHaveLength(1);
  });

  test("a retry, or a changed relay-control answer, cannot relax the first request's carried verdict", async () => {
    const { store, runtime } = setup();
    const prepared = await prepareDelivery(TENANT, await shepherdBatch());
    let failInbox = true;
    // The first request reserves its witness and then loses its inbox PUT: the retry resumes that reservation.
    const flaky = new Proxy(store, { get: (t, p, r) => p === "put"
      ? async (key: unknown, ...rest: unknown[]) => {
          if (failInbox && String(key).endsWith(".ndjson.zst")) { failInbox = false; throw new Error("inbox put lost"); }
          return (t.put as (...a: unknown[]) => Promise<unknown>).call(t, key, ...rest);
        }
      : (() => { const v = Reflect.get(t, p, r); return typeof v === "function" ? v.bind(t) : v; })() }) as ObjectStore;
    const sent: AdmissionMessage[] = [];
    const target = { store: flaky, keyRoot: "96bulls", enqueue: async (m: AdmissionMessage) => void sent.push(m) };
    await expect(enqueueShepherdAdmission(target, TENANT, prepared, SINCE, 0, undefined, { sinceMs: SINCE })).rejects.toThrow("inbox put lost");
    // The retry is judged as unrestricted (the policy changed, or an override role): it does not replace the first verdict, and is no refusal.
    await enqueueShepherdAdmission(target, TENANT, prepared, SINCE + 5, 0, undefined, { sinceMs: null });
    expect(sent).toHaveLength(1);
    const decoded = await decodeInbox("96bulls", sent[0]!.key, zstd(await readAll((await store.getObject(objectKey(sent[0]!.key))).body)));
    expect(decoded?.capturePolicy).toEqual({ sinceMs: SINCE });
    // A later retry with no verdict at all changes nothing either (the inbox exists).
    await enqueueShepherdAdmission(target, TENANT, prepared, SINCE + 9, 0);
    expect(sent).toHaveLength(1);
    // relay-control now answers "no restriction": the carried verdict wins and Control is never asked.
    let asked = 0;
    const r = await admitMessage(consumerDeps(store, runtime, { resolve: async () => { asked++; return undefined; } }), sent[0]!, 1);
    expect(r).toMatchObject({ action: "ack", outcome: "admitted" });
    expect(asked).toBe(0);
    expect(await stored(store)).not.toContain("shepherd-said");
    expect(await holds(store)).toHaveLength(1);
  });
});

describe("verdicts and holds are written under the session-write guard (the operator erase fence)", () => {
  /** The S3 erase fence (s3-erase-fence.ts) as deliver's withSessionWrites, and an operator erase of one session. */
  function fenced() {
    const t = setup();
    const guarded: [string, string][][] = [];
    const fence = s3EraseFenceGuard(t.store, "96bulls");
    const withSessionWrites: SessionWriteGuard = (tenant, sessions, work) => { guarded.push([...sessions]); return fence(tenant, sessions, work); };
    const erase = async (sessionId: string) => {
      await writeSessionEraseTombstones(t.store, "96bulls", { orgId: TENANT.orgId, workspaceId: TENANT.workspaceId, source: "claude", sessionId }, SINCE);
      // The eraser removes the session's verdicts and holds (selfhost-eraser.ts, by these patterns).
      const patterns = capturePolicySessionPatterns("96bulls", TENANT.orgId, TENANT.workspaceId, "claude", sessionId);
      for (const key of [...await holds(t.store), ...await verdicts(t.store)])
        if (patterns.some((p) => key.startsWith(p.prefix) && p.match.test(key))) await t.store.delete(objectKey(key));
    };
    let n = 0;
    /** One batch whose session is erased after its claim and before its writes (the race), from admissionGate. */
    const racing = async (records: HistoryExportRecord[], erased: string[]) =>
      deliverBatch({ ...t.deps, withSessionWrites, capturePolicy: t.gate(), admissionGate: async () => { for (const s of erased) await erase(s); } },
        TENANT, await batch(records, { batch_id: `race-${++n}` }));
    return { ...t, guarded, withSessionWrites, erase, racing };
  }
  const forSession = (keys: string[], sessionId: string) => keys.filter((k) => k.includes(`/s=${sessionHash("claude", sessionId)}/`));

  test("a held-only batch racing an erase: refused, and no held payload exists after the erase", async () => {
    const { store, racing } = fenced();
    await expect(racing([event("h", "x1"), event("h", "x2")], ["h"])).rejects.toMatchObject({ code: "operator_session_erased", status: 409 });
    expect(await holds(store)).toEqual([]);
    expect(await verdicts(store)).toEqual([]);
    expect(await stored(store)).toBe("");
  });

  test("a withheld-only batch racing an erase: refused, and no verdict exists after the erase", async () => {
    const { store, racing } = fenced();
    await expect(racing([sessionRow("w", SINCE - DAY), event("w", "x")], ["w"])).rejects.toMatchObject({ code: "operator_session_erased", status: 409 });
    expect(await verdicts(store)).toEqual([]);
    expect(await holds(store)).toEqual([]);
  });

  test("a mixed batch racing an erase of its held session: refused whole, as the guard refuses a batch carrying an erased session", async () => {
    const { store, racing } = fenced();
    await expect(racing([event("h", "held"), sessionRow("k", SINCE + 1), event("k", "kept")], ["h"])).rejects.toMatchObject({ code: "operator_session_erased", status: 409 });
    expect(forSession(await holds(store), "h")).toEqual([]);
    expect(forSession(await verdicts(store), "h")).toEqual([]);
    // Nothing of the batch is stored; the kept session's verdict stands (it was not erased), so a resend stores it.
    expect(await stored(store)).toBe("");
  });

  test("a mixed batch racing an erase of its kept session: refused, no verdict of the erased session and no hold", async () => {
    const { store, racing } = fenced();
    await expect(racing([event("h", "held"), sessionRow("k", SINCE + 1), event("k", "kept")], ["k"])).rejects.toMatchObject({ code: "operator_session_erased", status: 409 });
    expect(forSession(await verdicts(store), "k")).toEqual([]);
    expect(await holds(store)).toEqual([]);
    expect(await stored(store)).toBe("");
  });

  test("with no erase, the guard sees the verdict, hold and kept writes, and the batch stores as before", async () => {
    const { store, deps, gate, guarded, withSessionWrites } = fenced();
    const r = await deliverBatch({ ...deps, withSessionWrites, capturePolicy: gate() }, TENANT, await batch([event("h", "held"), sessionRow("k", SINCE + 1), event("k", "kept")]));
    expect(r.outcome).toBe("accepted");
    expect(guarded).toEqual([[["claude", "k"]], [["claude", "h"]], [["claude", "k"]]]);
    expect(await holds(store)).toHaveLength(1);
    expect(await stored(store)).toContain("said-kept");
  });

  test("a released hold is written under the guard, with the shepherd log-mode guard its origin's writes carry", async () => {
    const { store, runtime, withSessionWrites, guarded } = fenced();
    const claims: { batchId: string; guardLog?: true }[] = [];
    const commits: { batchId: string; guardLog?: true }[] = [];
    class SpyLedger extends MemoryLedger {
      override async claim(input: Parameters<MemoryLedger["claim"]>[0], guardLog?: true) { claims.push({ batchId: input.batchId, ...(guardLog ? { guardLog } : {}) }); return super.claim(input); }
      override async commit(input: Parameters<MemoryLedger["commit"]>[0], guardLog?: true) { commits.push({ batchId: input.batchId, ...(guardLog ? { guardLog } : {}) }); return super.commit(input); }
    }
    const deliver: DeliverDeps = { ledger: new SpyLedger(), target: { store, keyRoot: "96bulls", sleep: noSleep }, withSessionWrites };
    const gate = consumerGate({ runtime, mode: "enforce" }, { sinceMs: SINCE }, deliver);
    const shepherdish = (id: string, extra: Partial<HistoryExportRecord> = {}) => record({ record_id: id, origin_id: SHEPHERD_ORIGIN, session_id: "s", payload: { text: `said-${id}` }, ...extra });
    // The shepherd delivery itself carries guardLog (app.ts, admission-consumer.ts); its records are held.
    await deliverBatch({ ...deliver, guardLog: true, capturePolicy: gate }, TENANT, await batch([shepherdish("early")], { origin_id: SHEPHERD_ORIGIN, batch_id: "shep-1" }));
    expect(await holds(store)).toHaveLength(1);
    expect(claims.at(-1)).toEqual({ batchId: "shep-1", guardLog: true });
    // The start arrives (in a later batch of the same origin, without guardLog): the hold is released through the consumer's gate.
    guarded.length = 0;
    await deliverBatch({ ...deliver, capturePolicy: gate }, TENANT, await batch([shepherdish("row", { kind: "session", payload: { session_id: "s", source: "claude", first_activity_ms: SINCE + 1 } })], { origin_id: SHEPHERD_ORIGIN, batch_id: "shep-2" }));
    expect(await holds(store)).toHaveLength(0);
    expect(await stored(store)).toContain("said-early");
    const release = claims.find((c) => c.batchId.startsWith("cph_"));
    expect(release).toEqual({ batchId: release!.batchId, guardLog: true });
    expect(commits.find((c) => c.batchId === release!.batchId)).toEqual({ batchId: release!.batchId, guardLog: true });
    // Every write went through the session-write guard: shep-2's verdict and its own record, then the release's records.
    expect(guarded).toEqual([[["claude", "s"]], [["claude", "s"]], [["claude", "s"]]]);
  });
});
