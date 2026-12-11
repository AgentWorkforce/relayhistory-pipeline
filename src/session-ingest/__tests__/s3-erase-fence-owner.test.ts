/**
 * INGEST_LEDGER=s3 refuses the owner route ("delete your own session"). The owner proof reads SQL, and on the S3
 * ledger claims and ownership are not in SQL: another user's accepted, pending S3 claim is invisible to it, so the
 * proof would authorize the SQL pointer's owner and the erase tombstone would then refuse that other user's upload.
 * Shown here through the real self-host runtime on the S3 ledger (in-memory SQL erase service, scratch fs store,
 * synthetic ids): the owner paths answer 501 before anything is read or written, the capability is false, the SQL
 * owner methods are never called, no receipt or tombstone exists, and the other user's upload proceeds.
 */
import { afterEach, describe, expect, test } from "bun:test";
import { objectKey, type ObjectStore } from "../../shared/vendor.ts";
import { ARTIFACT_KEYS } from "../../session-erase/receipt.ts";
import { SYNC_SCOPE, type IngestIdentity } from "../app.ts";
import { fenceAuthorityKey } from "../ledger-s3.ts";
import { sessionEraseTombstoneKey, withS3EraseTombstones } from "../s3-erase-fence.ts";
import type { SelfhostAdmissionConsumer } from "../selfhost-admission.ts";
import { selfhostIngestRuntime } from "../selfhost-server.ts";
import { NOT_IMPLEMENTED_BODY, SESSION_ERASE_CAPABILITIES_PATH, SESSION_ERASE_PREFIX, type OwnerEraseResult, type SessionEraseService } from "../session-erase.ts";
import { TENANT, batch, record, scratchStore } from "./support.ts";

const ROOT = "96bulls";
const T0 = 1_800_000_000_000;
const SECRET = "test-only-erase-route-secret-0123456789";
const SESSION = "s-shared";
const KEY = { orgId: TENANT.orgId, workspaceId: TENANT.workspaceId, source: "claude", sessionId: SESSION };
const PATH = `${SESSION_ERASE_PREFIX}/organizations/${TENANT.orgId}/workspaces/${TENANT.workspaceId}/sources/claude/sessions/${SESSION}`;
const OWNER_A = "user-a";
const AUTH = { authorization: `Bearer ${SECRET}`, "content-type": "application/json" };
const cleanups: (() => unknown)[] = [];
afterEach(async () => { for (const f of cleanups.splice(0).reverse()) await f(); });

const receipt = {
  ...KEY, requestId: "req-1", status: "in_progress", requestedAt: new Date(T0).toISOString(), completedAt: null, unreadable: true,
  unreadableAt: new Date(T0).toISOString(), bytesErased: false, bytesErasedAt: null, uploadsFenced: true, legacyScope: "excluded",
  artifacts: Object.fromEntries(ARTIFACT_KEYS.map((k) => [k, { count: 0, state: "pending" }])), failure: null,
};

/** A SQL erase service that WOULD authorize user A (its proof sees only SQL), counting every call. */
function sqlService() {
  const calls = { erase: 0, receipt: 0, eraseOwn: 0, ownReceipt: 0, ownerCapability: 0 };
  const authorized: OwnerEraseResult = { authorized: true, receipt };
  const service: SessionEraseService = {
    async erase() { calls.erase++; return receipt; },
    async receipt() { calls.receipt++; return null; },
    async eraseOwn() { calls.eraseOwn++; return authorized; },
    async ownReceipt() { calls.ownReceipt++; return authorized; },
    async ownerCapability() { calls.ownerCapability++; return { sessionDeleteOwn: true }; },
  };
  return { service, calls };
}

function s3Runtime(o: { asyncAdmission?: boolean } = {}) {
  let consumer: SelfhostAdmissionConsumer | undefined;
  const s = scratchStore();
  cleanups.push(s.done);
  const sql = sqlService();
  const logged: Record<string, unknown>[] = [];
  const runtime = selfhostIngestRuntime({
    keyRoot: ROOT, maxPerUser: 4, maxPerOrg: 32, ledger: "s3", s3EraseFence: true as const,
    // Both flags on: the erase route, and the owner route on top of it.
    sessionErase: { enabled: true as const, secrets: [SECRET], owner: true },
    ...(o.asyncAdmission ? { admission: { mode: "async" as const, concurrency: 1, scanIntervalMs: 15_000, maxAttempts: 3 } } : {}),
  }, { run: (async () => { throw new Error("SQL runner called on the S3 ledger path"); }) as never, store: s.store,
    verify: async () => { throw new Error("unused"); }, ready: async () => true, close: async () => {},
    withSessionWrites: async (_t, _s, work) => work(), sessionEraseService: sql.service },
  { startConsumer: false, nowMs: () => T0, onConsumer: (c) => { consumer = c; },
    log: { info: (_m: string, f?: Record<string, unknown>) => void logged.push(f ?? {}), warn: (_m: string, f?: Record<string, unknown>) => void logged.push(f ?? {}), error: (_m: string, f?: Record<string, unknown>) => void logged.push(f ?? {}) } as never });
  cleanups.push(() => runtime.close());
  const upload = async (userId: string, batchId: string, recordId: string) => {
    const identity = { ...TENANT, userId, scopes: [SYNC_SCOPE] } as unknown as IngestIdentity;
    const body = JSON.stringify({ protocolVersion: 1, batch: await batch([record({ record_id: recordId, session_id: SESSION })], { batch_id: batchId }) });
    const request = new Request("https://history.selfhost.test/v1/delivery/batches", { method: "POST", body, headers: { "content-type": "application/json" } });
    runtime.bind(request, identity);
    return runtime.app.fetch(request);
  };
  const ownerPost = (user: string) => runtime.app.fetch(new Request(`https://history.selfhost.test${PATH}/owners/${user}`,
    { method: "POST", headers: AUTH, body: JSON.stringify({ requestId: "req-1", actor: { kind: "user", id: user } }) }));
  const ownerGet = (user: string) => runtime.app.fetch(new Request(`https://history.selfhost.test${PATH}/owners/${user}`, { headers: AUTH }));
  const operatorPost = () => runtime.app.fetch(new Request(`https://history.selfhost.test${PATH}`,
    { method: "POST", headers: AUTH, body: JSON.stringify({ requestId: "req-1", actor: { kind: "user", id: "operator-1" } }) }));
  const capability = () => runtime.app.fetch(new Request(`https://history.selfhost.test${SESSION_ERASE_CAPABILITIES_PATH}`, { headers: AUTH }));
  const tombstone = async () => (await s.store.head(objectKey(sessionEraseTombstoneKey(ROOT, KEY, KEY.source, KEY.sessionId)))) !== undefined;
  return { ...sql, store: s.store as ObjectStore, logged, upload, ownerPost, ownerGet, operatorPost, capability, tombstone, consumer: () => consumer! };
}
const writeAuthority = (store: ObjectStore) => store.put(objectKey(fenceAuthorityKey(ROOT)),
  new TextEncoder().encode(JSON.stringify({ v: 1, fenceBackfill: "complete", revisionBackfill: "complete", ownershipBackfill: "complete", controlMirror: "on", rearmSweeper: "live", revisionLayout: "4096", workerHttpAdmission: "off", writtenAtMs: T0 })));

describe("S3 ledger: the owner route is refused", () => {
  test("owner POST and GET answer 501 with the owner flag on; the SQL owner methods are never called; no receipt, no tombstone", async () => {
    const r = s3Runtime();
    await writeAuthority(r.store);
    for (const res of [await r.ownerPost(OWNER_A), await r.ownerGet(OWNER_A)]) expect([res.status, await res.json()]).toEqual([501, NOT_IMPLEMENTED_BODY]);
    expect(r.calls).toEqual({ erase: 0, receipt: 0, eraseOwn: 0, ownReceipt: 0, ownerCapability: 0 });
    expect(await r.tombstone()).toBe(false);
  });

  test("the capability is false and the database is not asked", async () => {
    const r = s3Runtime();
    const res = await r.capability();
    expect([res.status, await res.json()]).toEqual([200, { features: { session_delete_own: false } }]);
    expect(r.calls.ownerCapability).toBe(0);
  });

  test("another user's upload for the session, before and after A's refused owner request, proceeds: nothing fenced it", async () => {
    const r = s3Runtime();
    await writeAuthority(r.store);
    // B holds an accepted claim on the S3 ledger that SQL knows nothing about.
    expect((await r.upload("user-b", "batch-b-1", "rec-b-1")).status).toBe(200);
    // A, the SQL pointer's owner, asks to erase "their" session. The SQL service would say yes; it is never asked.
    expect((await r.ownerPost(OWNER_A)).status).toBe(501);
    expect(r.calls.eraseOwn).toBe(0);
    expect(await r.tombstone()).toBe(false);
    // B is not refused (operator_session_erased would be 409).
    const after = await r.upload("user-b", "batch-b-2", "rec-b-2");
    expect(after.status).toBe(200);
    // A's own upload is unaffected too.
    expect((await r.upload(OWNER_A, "batch-a-1", "rec-a-1")).status).toBe(200);
  });

  test("the interleaving itself: B's claim is ACCEPTED and still pending when A is refused, and that SAME claim is then admitted", async () => {
    const r = s3Runtime({ asyncAdmission: true });
    await writeAuthority(r.store);
    // B's batch is accepted and queued: a pending claim on the S3 ledger, not yet admitted, unknown to SQL.
    const accepted = await r.upload("user-b", "batch-b-pending", "rec-b-pending");
    expect(accepted.status).toBe(200);
    expect(accepted.headers.get("x-relay-admission")).toContain("queued");
    expect(r.consumer().status()).toMatchObject({ backlog: 1 });
    expect(r.logged.some((f) => f.route === "ingest.admission" && f.outcome === "admitted")).toBe(false);
    // While it is pending, A asks to erase the session. Refused before anything is read or written.
    for (const res of [await r.ownerPost(OWNER_A), await r.ownerGet(OWNER_A)]) expect(res.status).toBe(501);
    expect(r.calls).toEqual({ erase: 0, receipt: 0, eraseOwn: 0, ownReceipt: 0, ownerCapability: 0 });
    expect(await r.tombstone()).toBe(false);
    // The consumer now admits THAT claim: not refused (operator_session_erased), nothing left in the backlog.
    await r.consumer().scan();
    await r.consumer().settle();
    const admissions = r.logged.filter((f) => f.route === "ingest.admission").map((f) => f.outcome);
    expect(admissions).toEqual(["admitted"]); // the one queued claim, admitted; never refused
    expect(r.consumer().status()).toMatchObject({ backlog: 0 });
  });

  test("the operator route on the S3 ledger is unchanged: it erases and tombstones", async () => {
    const r = s3Runtime();
    await writeAuthority(r.store);
    const res = await r.operatorPost();
    expect(res.status).toBe(202);
    expect(r.calls.erase).toBe(1);
    expect(await r.tombstone()).toBe(true);
    expect([r.calls.eraseOwn, r.calls.ownReceipt]).toEqual([0, 0]);
  });

  test("the refusal is said once at startup, so the flag is not a silent no-op", () => {
    const r = s3Runtime();
    expect(r.logged.filter((f) => f.owner_session_erase === "refused")).toEqual([{ ledger: "s3", owner_session_erase: "refused" }]);
  });

  test("the wrapper itself never passes an owner method through, whatever the inner service has (a direct caller cannot bypass it)", async () => {
    const s = scratchStore();
    cleanups.push(s.done);
    const { service, calls } = sqlService();
    const wrapped = withS3EraseTombstones(service, s.store, ROOT, () => T0);
    expect(Object.keys(wrapped).sort()).toEqual(["erase", "receipt"]);
    expect(wrapped.eraseOwn).toBeUndefined();
    expect(wrapped.ownReceipt).toBeUndefined();
    expect(wrapped.ownerCapability).toBeUndefined();
    await wrapped.receipt(KEY);
    await wrapped.erase(KEY, { requestId: "req-1", actor: { kind: "user", id: "operator-1" } });
    expect(calls).toEqual({ erase: 1, receipt: 1, eraseOwn: 0, ownReceipt: 0, ownerCapability: 0 });
  });
});
