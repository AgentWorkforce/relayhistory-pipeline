/**
 * The owner route ("delete your own session") and the capability endpoint: HTTP layer only, a counting fake service.
 * Every refusal is one exact 403 body, the operator methods are never reached from an owner path, and nothing is
 * read before authentication and validation. Synthetic ids only.
 */
import { describe, expect, test } from "bun:test";
import { Hono } from "hono";
import {
  NOT_IMPLEMENTED_BODY, OWNER_REFUSAL_REASONS, OWNER_REFUSED_BODY, SESSION_ERASE_CAPABILITIES_PATH, parseSessionEraseOwnerPath, parseSessionErasePath,
  registerSessionEraseRoutes, sessionEraseConfig, type OwnerEraseResult, type SessionEraseConfig, type SessionEraseService,
} from "../../session-ingest/session-erase.ts";
import { ARTIFACT_KEYS } from "../receipt.ts";

const SECRET = "synthetic-route-secret-0123456789abcdef";
const KEY = { orgId: "org-a", workspaceId: "ws-a", source: "claude", sessionId: "s-1" };
const OPERATOR_PATH = "/internal/v1/session-erase/organizations/org-a/workspaces/ws-a/sources/claude/sessions/s-1";
const OWNER = "user-owner";
const ownerPath = (user = OWNER) => `${OPERATOR_PATH}/owners/${encodeURIComponent(user)}`;
const ENV = { SESSION_ERASE_API_ENABLED: "1", SESSION_ERASE_API_SECRET: SECRET, SESSION_ERASE_OWNER_API_ENABLED: "1" };
const AUTH = { authorization: `Bearer ${SECRET}` };
const body = (id = OWNER, kind = "user") => JSON.stringify({ requestId: "req-1", actor: { kind, id } });

const receipt = (status: "in_progress" | "completed" = "in_progress") => ({
  ...KEY, requestId: "req-1", status, requestedAt: "2026-12-11T00:00:00.000Z", completedAt: status === "completed" ? "2026-12-11T00:01:00.000Z" : null,
  unreadable: true, unreadableAt: "2026-12-11T00:00:01.000Z", bytesErased: status === "completed", bytesErasedAt: status === "completed" ? "2026-12-11T00:00:30.000Z" : null,
  uploadsFenced: true, legacyScope: "excluded",
  artifacts: Object.fromEntries(ARTIFACT_KEYS.map((k) => [k, { count: 0, state: status === "completed" ? "done" : "pending" }])), failure: null,
});

interface Calls { erase: number; receipt: number; eraseOwn: unknown[][]; ownReceipt: unknown[][]; ownerCapability: number }
function rig(o: { env?: Record<string, string | undefined>; config?: SessionEraseConfig; owner?: (kind: "post" | "get") => Promise<OwnerEraseResult> | OwnerEraseResult; capability?: () => Promise<{ sessionDeleteOwn: boolean }>; service?: "operator-only" | "none" } = {}) {
  const app = new Hono();
  const lines: Record<string, unknown>[] = [];
  const calls: Calls = { erase: 0, receipt: 0, eraseOwn: [], ownReceipt: [], ownerCapability: 0 };
  const answer = o.owner ?? (() => ({ authorized: true, receipt: receipt() }) as OwnerEraseResult);
  const operator: SessionEraseService = {
    async erase() { calls.erase++; return receipt(); },
    async receipt() { calls.receipt++; return receipt(); },
  };
  const full: SessionEraseService = {
    ...operator,
    async eraseOwn(...args) { calls.eraseOwn.push(args); return answer("post"); },
    async ownReceipt(...args) { calls.ownReceipt.push(args); return answer("get"); },
    async ownerCapability() { calls.ownerCapability++; return (o.capability ?? (async () => ({ sessionDeleteOwn: true })))(); },
  };
  registerSessionEraseRoutes(app, o.config ?? sessionEraseConfig(o.env ?? ENV), (l) => lines.push(l), o.service === "none" ? undefined : o.service === "operator-only" ? operator : full);
  const post = (path: string, text: string, headers: Record<string, string> = AUTH) => app.request(path, { method: "POST", headers: { "content-type": "application/json", ...headers }, body: text });
  const get = (path: string, headers: Record<string, string> = AUTH) => app.request(path, { headers });
  const ownerCalls = () => calls.eraseOwn.length + calls.ownReceipt.length;
  return { app, lines, calls, post, get, ownerCalls };
}
const answerOf = async (r: Response) => [r.status, await r.json()];

describe("owner route: authorized", () => {
  test("POST erases through the owner method only: 202 in progress, 200 completed; GET returns the receipt; the operator methods are never called", async () => {
    let status: "in_progress" | "completed" = "in_progress";
    const r = rig({ owner: () => ({ authorized: true, receipt: receipt(status) }) });
    expect(await answerOf(await r.post(ownerPath(), body()))).toEqual([202, receipt("in_progress")]);
    expect(await answerOf(await r.get(ownerPath()))).toEqual([200, receipt("in_progress")]);
    status = "completed";
    expect(await answerOf(await r.post(ownerPath(), body()))).toEqual([200, receipt("completed")]);
    expect(r.calls.eraseOwn).toEqual([[KEY, OWNER, { requestId: "req-1", actor: { kind: "user", id: OWNER } }], [KEY, OWNER, { requestId: "req-1", actor: { kind: "user", id: OWNER } }]]);
    expect(r.calls.ownReceipt).toEqual([[KEY, OWNER]]);
    expect([r.calls.erase, r.calls.receipt]).toEqual([0, 0]);
    expect(r.lines.map((l) => [l.route, l.kind, l.status, l.outcome])).toEqual([
      ["owner.session_erase", "POST", 202, "in_progress"], ["owner.session_erase", "GET", 200, "in_progress"], ["owner.session_erase", "POST", 200, "completed"]]);
  });

  test("the caller id is percent-decoded from the path and must equal the body's actor", async () => {
    const r = rig();
    const user = "user:with/slash and space";
    expect((await r.post(ownerPath(user), body(user))).status).toBe(202);
    expect(r.calls.eraseOwn[0]![1]).toBe(user);
  });
});

describe("owner route: refusals", () => {
  test("absent, foreign, mixed, unknown and unbound are one exact 403 on POST and on GET, never erasure_not_found; the log line has the reason and a digest, no id", async () => {
    for (const reason of OWNER_REFUSAL_REASONS) {
      const r = rig({ owner: () => ({ authorized: false, reason }) });
      const posted = await r.post(ownerPath(), body());
      const got = await r.get(ownerPath());
      expect({ reason, post: await answerOf(posted), get: await answerOf(got) }).toEqual({ reason, post: [403, OWNER_REFUSED_BODY], get: [403, OWNER_REFUSED_BODY] });
      expect(posted.headers.get("retry-after")).toBeNull();
      expect([r.calls.erase, r.calls.receipt]).toEqual([0, 0]);
      expect(r.lines).toHaveLength(2);
      for (const line of r.lines) {
        expect(Object.keys(line).sort()).toEqual(["correlation_id", "kind", "outcome", "reason", "route", "status", "target_sha256"]);
        expect(line).toMatchObject({ route: "owner.session_erase", status: 403, outcome: "not_session_owner", reason });
        expect(line.target_sha256).toMatch(/^[0-9a-f]{64}$/);
      }
      const text = JSON.stringify(r.lines);
      for (const id of [KEY.orgId, KEY.workspaceId, KEY.sessionId, OWNER, SECRET, "req-1"]) expect(text).not.toContain(id);
    }
  });

  test("the 403 bodies are byte-identical across reasons and methods", async () => {
    const texts = new Set<string>();
    for (const reason of OWNER_REFUSAL_REASONS) {
      const r = rig({ owner: () => ({ authorized: false, reason }) });
      texts.add(await (await r.post(ownerPath(), body())).text());
      texts.add(await (await r.get(ownerPath())).text());
    }
    expect([...texts]).toEqual([JSON.stringify(OWNER_REFUSED_BODY)]);
    expect(OWNER_REFUSED_BODY).toEqual({ error: "not_session_owner", feature: "session_erase" });
  });

  test("a service answer that is not a receipt or a known refusal is a 503 fault, never an authorization", async () => {
    for (const bad of [null, {}, { authorized: "true", receipt: receipt() }, { authorized: false, reason: "because" }, { authorized: false }, { authorized: true, receipt: { ...receipt(), sessionId: "s-other" } }, { authorized: true }]) {
      const r = rig({ owner: () => bad as never });
      expect(await answerOf(await r.post(ownerPath(), body()))).toEqual([503, { error: "unavailable", feature: "session_erase" }]);
      expect(await answerOf(await r.get(ownerPath()))).toEqual([503, { error: "unavailable", feature: "session_erase" }]);
    }
  });

  test("a service error is the operator route's static 503, and the storage refusal keeps its code", async () => {
    const { SessionEraseServiceError } = await import("../receipt.ts");
    const failing = rig({ owner: () => { throw new Error("private provider detail"); } });
    const r = await failing.post(ownerPath(), body());
    expect([r.status, r.headers.get("retry-after"), await r.json()]).toEqual([503, "60", { error: "unavailable", feature: "session_erase" }]);
    expect(JSON.stringify(failing.lines)).not.toContain("private provider");
    const unsupported = rig({ owner: () => { throw new SessionEraseServiceError("unsupported_storage"); } });
    expect(await answerOf(await unsupported.post(ownerPath(), body()))).toEqual([503, { error: "unsupported_storage", feature: "session_erase" }]);
  });
});

describe("owner route: nothing is read before authentication and validation", () => {
  test("no or a wrong bearer is 401 before the service; a malformed body or a body naming another actor is 400 before the service", async () => {
    const r = rig();
    expect((await r.post(ownerPath(), body(), {})).status).toBe(401);
    expect((await r.get(ownerPath(), { authorization: "Bearer wrong-secret-0123456789abcdef0123456789" })).status).toBe(401);
    const bad = ["{}", "not json", JSON.stringify({ requestId: "r", actor: { kind: "user", id: "someone-else" } }), JSON.stringify({ requestId: "r", actor: { kind: "bootstrap", id: OWNER } }),
      JSON.stringify({ requestId: "r", actor: { kind: "user", id: OWNER }, extra: 1 }), JSON.stringify({ requestId: "", actor: { kind: "user", id: OWNER } })];
    for (const text of bad) expect({ text, answer: await answerOf(await r.post(ownerPath(), text)) }).toEqual({ text, answer: [400, { error: "invalid_request", feature: "session_erase" }] });
    expect(r.ownerCalls()).toBe(0);
    expect([r.calls.erase, r.calls.receipt]).toEqual([0, 0]);
  });

  test("an oversized body is 413 and other methods 405, before the service", async () => {
    const r = rig();
    expect((await r.post(ownerPath(), "x".repeat(9000))).status).toBe(413);
    for (const method of ["PUT", "DELETE", "PATCH"]) {
      const res = await r.app.request(ownerPath(), { method, headers: AUTH });
      expect([method, res.status, res.headers.get("allow")]).toEqual([method, 405, "GET, POST"]);
    }
    expect(r.ownerCalls()).toBe(0);
  });

  test("paths that are not exactly <operator path>/owners/{id} are 404 and reach nothing", async () => {
    const r = rig();
    // An empty caller id is malformed, like an empty id on the operator path: 400, still before the service.
    expect([(await r.post(`${OPERATOR_PATH}/owners/`, body())).status, (await r.get(`${OPERATOR_PATH}/owners/`)).status]).toEqual([400, 400]);
    for (const path of [`${OPERATOR_PATH}/owners`, `${OPERATOR_PATH}/owners/a/b`, `${OPERATOR_PATH}/owner/${OWNER}`, `${OPERATOR_PATH}/OWNERS/${OWNER}`,
      `/internal/v1/session-erase/owners/${OWNER}`, `${OPERATOR_PATH}/capabilities`]) {
      expect({ path, post: (await r.post(path, body())).status, get: (await r.get(path)).status }).toEqual({ path, post: 404, get: 404 });
    }
    expect(r.ownerCalls() + r.calls.erase + r.calls.receipt).toBe(0);
    expect(parseSessionEraseOwnerPath(ownerPath())).toEqual({ key: KEY, ownerUserId: OWNER });
    expect(parseSessionEraseOwnerPath(OPERATOR_PATH)).toBeNull();
    // The operator parser never accepts the owner path: old code answers its unknown-path 404.
    expect(parseSessionErasePath(ownerPath())).toBeNull();
  });

  test("an owner id that is too long is 400", async () => {
    const r = rig();
    expect((await r.get(ownerPath("u".repeat(129)))).status).toBe(400);
    expect(r.ownerCalls()).toBe(0);
  });
});

describe("owner route: default off, and no operator fallback", () => {
  test("the owner flag off: the owner paths answer the authenticated 501 stub, after validation, and call nothing; the operator route is unchanged", async () => {
    for (const env of [{ ...ENV, SESSION_ERASE_OWNER_API_ENABLED: undefined }, { ...ENV, SESSION_ERASE_OWNER_API_ENABLED: "0" }, { ...ENV, SESSION_ERASE_OWNER_API_ENABLED: "" }]) {
      const r = rig({ env });
      expect(await answerOf(await r.post(ownerPath(), body()))).toEqual([501, NOT_IMPLEMENTED_BODY]);
      expect(await answerOf(await r.get(ownerPath()))).toEqual([501, NOT_IMPLEMENTED_BODY]);
      expect((await r.post(ownerPath(), body("someone-else"))).status).toBe(400);
      expect((await r.get(ownerPath(), {})).status).toBe(401);
      expect(r.ownerCalls() + r.calls.erase + r.calls.receipt).toBe(0);
      expect((await r.post(OPERATOR_PATH, JSON.stringify({ requestId: "r", actor: { kind: "user", id: "operator" } }))).status).toBe(202);
      expect(r.calls.erase).toBe(1);
    }
  });

  test("the erase flag off: the owner flag alone enables nothing (501 before authentication, as the operator route)", async () => {
    const r = rig({ env: { SESSION_ERASE_OWNER_API_ENABLED: "1" } });
    expect(await answerOf(await r.post(ownerPath(), body(), {}))).toEqual([501, NOT_IMPLEMENTED_BODY]);
    expect(await answerOf(await r.get(SESSION_ERASE_CAPABILITIES_PATH, {}))).toEqual([501, NOT_IMPLEMENTED_BODY]);
    expect(r.ownerCalls() + r.calls.ownerCapability).toBe(0);
  });

  test("a runtime without the owner functions (operator-only or unbound service): 501 on the owner paths, never the operator methods", async () => {
    for (const service of ["operator-only", "none"] as const) {
      const r = rig({ service });
      expect(await answerOf(await r.post(ownerPath(), body()))).toEqual([501, NOT_IMPLEMENTED_BODY]);
      expect(await answerOf(await r.get(ownerPath()))).toEqual([501, NOT_IMPLEMENTED_BODY]);
      expect([r.calls.erase, r.calls.receipt]).toEqual([0, 0]);
    }
  });

  test("the flag values: exactly \"1\" enables; anything else but unset, \"\" or \"0\" refuses startup without echoing the value", () => {
    expect(sessionEraseConfig(ENV)).toMatchObject({ enabled: true, owner: true });
    expect(sessionEraseConfig({ ...ENV, SESSION_ERASE_OWNER_API_ENABLED: "0" })).not.toHaveProperty("owner");
    expect(sessionEraseConfig({ ...ENV, SESSION_ERASE_OWNER_API_ENABLED: undefined })).not.toHaveProperty("owner");
    expect(() => sessionEraseConfig({ ...ENV, SESSION_ERASE_OWNER_API_ENABLED: "true-ish-value" })).toThrow(/SESSION_ERASE_OWNER_API_ENABLED must be unset, "0" or "1"/);
    try { sessionEraseConfig({ ...ENV, SESSION_ERASE_OWNER_API_ENABLED: "true-ish-value" }); } catch (e) { expect(String(e)).not.toContain("true-ish-value"); }
    // Not read while the erase route is off.
    expect(sessionEraseConfig({ SESSION_ERASE_OWNER_API_ENABLED: "nonsense" })).toEqual({ enabled: false, reason: "flag_off" });
  });
});

describe("capabilities", () => {
  test("200 with a literal true only when the owner flag is on and the service proves readiness; GET only; authenticated; nothing else is called", async () => {
    const ready = rig();
    expect(await answerOf(await ready.get(SESSION_ERASE_CAPABILITIES_PATH))).toEqual([200, { features: { session_delete_own: true } }]);
    expect(ready.calls).toEqual({ erase: 0, receipt: 0, eraseOwn: [], ownReceipt: [], ownerCapability: 1 });
    expect((await ready.get(SESSION_ERASE_CAPABILITIES_PATH, {})).status).toBe(401);
    const posted = await ready.post(SESSION_ERASE_CAPABILITIES_PATH, "{}");
    expect([posted.status, posted.headers.get("allow")]).toEqual([405, "GET"]);
    expect(ready.calls.ownerCapability).toBe(1);
  });

  test("false: the service says not ready, the owner flag is off, or the runtime has no owner functions (the service is not even asked)", async () => {
    const notReady = rig({ capability: async () => ({ sessionDeleteOwn: false }) });
    expect(await answerOf(await notReady.get(SESSION_ERASE_CAPABILITIES_PATH))).toEqual([200, { features: { session_delete_own: false } }]);
    for (const r of [rig({ env: { ...ENV, SESSION_ERASE_OWNER_API_ENABLED: undefined } }), rig({ service: "operator-only" }), rig({ service: "none" })]) {
      expect(await answerOf(await r.get(SESSION_ERASE_CAPABILITIES_PATH))).toEqual([200, { features: { session_delete_own: false } }]);
      expect(r.calls.ownerCapability).toBe(0);
    }
    // A truthy non-boolean is not a literal true.
    const truthy = rig({ capability: async () => ({ sessionDeleteOwn: "yes" as never }) });
    expect(await answerOf(await truthy.get(SESSION_ERASE_CAPABILITIES_PATH))).toEqual([200, { features: { session_delete_own: false } }]);
  });

  test("the database cannot be asked: 503 unavailable, never a guessed true", async () => {
    const r = rig({ capability: async () => { throw new Error("connection refused to a private host"); } });
    const res = await r.get(SESSION_ERASE_CAPABILITIES_PATH);
    expect([res.status, res.headers.get("retry-after"), await res.json()]).toEqual([503, "60", { error: "unavailable", feature: "session_erase" }]);
    expect(JSON.stringify(r.lines)).not.toContain("private host");
  });

  test("a config-invalid Worker keeps its 503 on the new paths too", async () => {
    const r = rig({ config: { enabled: false, reason: "config_invalid" } });
    expect((await r.get(SESSION_ERASE_CAPABILITIES_PATH)).status).toBe(503);
    expect((await r.post(ownerPath(), body())).status).toBe(503);
  });
});

describe("capability cache (sqlEraseLedger)", () => {
  test("one database read per 60 s per process, true or false; an error is never cached; a clock that goes back asks again", async () => {
    const { OWNER_CAPABILITY_CACHE_MS, sqlEraseLedger } = await import("../runtime.ts");
    let now = 1_000_000, reads = 0;
    let answer: unknown = { sessionDeleteOwn: true };
    const run = async (text: string) => {
      // Admission (20261208030000) is asked first; on a preexisting install with no worker history it admits.
      if (text.includes("sessions.operator_erase_admission_v1(")) return { rows: [{ result: { mode: "preexisting" } }] };
      expect(text).toContain("sessions.ingest_owner_erase_capability(");
      reads++;
      if (answer instanceof Error) throw answer;
      return { rows: [{ result: answer }] };
    };
    const ledger = sqlEraseLedger(run, { bucket: "bucket", keyRoot: "96bulls", storeRef: "a".repeat(64) }, undefined, { nowMs: () => now });
    expect(await ledger.ownerCapability!()).toEqual({ sessionDeleteOwn: true });
    answer = { sessionDeleteOwn: false };
    now += OWNER_CAPABILITY_CACHE_MS - 1;
    expect(await ledger.ownerCapability!()).toEqual({ sessionDeleteOwn: true }); // still the cached answer
    expect(reads).toBe(1);
    now += 1;
    expect(await ledger.ownerCapability!()).toEqual({ sessionDeleteOwn: false }); // expired: asked again, false cached too
    now += 10;
    answer = { sessionDeleteOwn: true };
    expect(await ledger.ownerCapability!()).toEqual({ sessionDeleteOwn: false });
    expect(reads).toBe(2);
    // An error after expiry is thrown and not cached: the next call asks again.
    now += OWNER_CAPABILITY_CACHE_MS;
    answer = new Error("connection refused");
    await expect(ledger.ownerCapability!()).rejects.toMatchObject({ code: "unavailable" });
    answer = { sessionDeleteOwn: true };
    expect(await ledger.ownerCapability!()).toEqual({ sessionDeleteOwn: true });
    expect(reads).toBe(4);
    // The clock went backwards: the cached answer is not trusted.
    now -= 5_000;
    answer = { sessionDeleteOwn: false };
    expect(await ledger.ownerCapability!()).toEqual({ sessionDeleteOwn: false });
    expect(reads).toBe(5);
    // A non-boolean answer is a fault and is not cached.
    now += OWNER_CAPABILITY_CACHE_MS;
    answer = { sessionDeleteOwn: "yes" };
    await expect(ledger.ownerCapability!()).rejects.toMatchObject({ code: "unavailable" });
  });

  test("a refused erase admission (20261208030000) answers false and is cached; the owner begin refuses before any fence", async () => {
    const { OWNER_CAPABILITY_CACHE_MS, sqlEraseLedger } = await import("../runtime.ts");
    let now = 1_000_000;
    const calls: string[] = [];
    let mode: "preexisting" | "worker_transition" | "refused" = "refused";
    const run = async (text: string) => {
      calls.push(text.slice(text.indexOf("sessions.") + 9, text.indexOf("(")));
      if (text.includes("sessions.operator_erase_admission_v1(")) {
        // RH013: summary or status workers ran on a preexisting install, or the unverified outcome is off.
        if (mode === "refused") throw Object.assign(new Error("operator erase: select the worker transition first"), { code: "RH013" });
        return { rows: [{ result: { mode } }] };
      }
      return { rows: [{ result: { sessionDeleteOwn: true } }] };
    };
    const ledger = sqlEraseLedger(run, { bucket: "bucket", keyRoot: "96bulls", storeRef: "a".repeat(64) }, undefined, { nowMs: () => now });
    expect(await ledger.ownerCapability!()).toEqual({ sessionDeleteOwn: false });
    expect(calls).toEqual(["operator_erase_admission_v1"]);
    now += OWNER_CAPABILITY_CACHE_MS - 1;
    expect(await ledger.ownerCapability!()).toEqual({ sessionDeleteOwn: false });
    expect(calls).toHaveLength(1);
    const key = { orgId: "org", workspaceId: "ws", source: "claude", sessionId: "s1" };
    await expect(ledger.eraseOwn!(key, "user-1", { requestId: "r1", actor: { kind: "user", id: "user-1" } } as never))
      .rejects.toMatchObject({ code: "unsupported_storage" });
    expect(calls).toEqual(["operator_erase_admission_v1", "operator_erase_admission_v1"]); // never ingest_owner_erase_begin
    // The chart expects no transition, but the DB selected it: refused too (the deployment expectation disagrees).
    mode = "worker_transition";
    now += OWNER_CAPABILITY_CACHE_MS;
    expect(await ledger.ownerCapability!()).toEqual({ sessionDeleteOwn: false });
    await expect(ledger.eraseOwn!(key, "user-1", { requestId: "r1", actor: { kind: "user", id: "user-1" } } as never))
      .rejects.toMatchObject({ code: "unsupported_storage" });
    expect(calls.filter((c) => c.startsWith("ingest_owner_erase"))).toEqual([]);
  });
});
