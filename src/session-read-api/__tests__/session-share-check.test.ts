/** The share-check route over a recording fake: refusal order, forged parameters, verdict shapes, flag and ledger wiring. */
import { describe, expect, test } from "bun:test";
import { AuthError, createReadApi, type ReadApiDeps, type VerifiedIdentity } from "../app.ts";
import { READ_API_SESSION_SHARE_CHECK_ENABLED as FLAG } from "../config.ts";
import { shareCheckWiring, sqlSessionShareCheck, type ShareCheckVerdict } from "../session-share-check.ts";
import { CanonicalReadError } from "../canonical.ts";
import { ShareCursorInvalid, ShareGenerationChanged, type ShareTranscriptResult } from "../session-share-transcript.ts";
import { memoryLiveness } from "./support.ts";

const ID: VerifiedIdentity = { userId: "user-1", orgId: "org-a", workspaceId: "ws-a", scopes: ["rth:read"] };
function api(verdict: ShareCheckVerdict | Error | null, over: Partial<ReadApiDeps> & { identity?: VerifiedIdentity } = {}) {
  const calls: unknown[] = [], logs: Array<Record<string, unknown>> = [];
  const { identity, ...deps } = over;
  const app = createReadApi({
    verify: async (t) => { if (t !== "good") throw new AuthError(401, "invalid_token", "token is not valid"); return identity ?? ID; },
    ch: { database: "d", async command() { throw new Error("never"); }, async insert() { throw new Error("never"); }, async select() { throw new Error("never"); } },
    liveness: memoryLiveness().liveness, completeSinceMs: 0, directoryWorkspaces: new Set(["ws-a"]), log: (f) => logs.push(f),
    ...(verdict === null ? {} : { sessionShareCheck: async (key) => { calls.push(key); if (verdict instanceof Error) throw verdict; return verdict; } }),
    ...deps,
  });
  const get = async (path: string, bearer = "good") => {
    const r = await app.request(path, { headers: { authorization: `Bearer ${bearer}` } });
    return { status: r.status, cache: r.headers.get("cache-control"), body: await r.json() as Record<string, any> };
  };
  return { get, calls, logs };
}
const PATH = "/v1/sessions/s-1/share-check";
const OK = `${PATH}?workspace=ws-a&source=claude`;

describe("GET /v1/sessions/:sessionId/share-check", () => {
  test("the exact bodies; the key is the token's identity; no id in the log", async () => {
    for (const v of ["eligible", "not_owner", "multiple_owners", "not_found"] as const) {
      const a = api(v);
      const r = await a.get(OK);
      expect(r).toEqual({ status: 200, cache: "private, no-store", body: v === "eligible" ? { sessionId: "s-1", source: "claude", eligible: true } : { sessionId: "s-1", source: "claude", eligible: false, reason: v } });
      expect(a.calls).toEqual([{ orgId: "org-a", workspaceId: "ws-a", userId: "user-1", source: "claude", sessionId: "s-1" }]);
      expect(a.logs[0]).toMatchObject({ reason: "share_check_served", verdict: v });
      expect(JSON.stringify(a.logs)).not.toMatch(/s-1|claude|user-1/u);
    }
  });

  test("off is 501 whatever is asked, even with an erase fence bound, and reads nothing", async () => {
    let fenceReads = 0;
    const a = api(null, { operatorErased: async () => { fenceReads++; return true; } });
    for (const p of [OK, PATH, `${PATH}?workspace=other&source=claude`]) expect(await a.get(p)).toMatchObject({ status: 501, body: { error: { code: "unsupported_by_backend", reason: "share_check_not_configured" } } });
    expect(fenceReads).toBe(0);
  });

  test("refusals never reach the read: bearer, workspace, canary, forged and malformed parameters", async () => {
    const a = api("eligible");
    expect((await a.get(OK, "bad")).status).toBe(401);
    expect((await a.get(`${PATH}?workspace=ws-b&source=claude`)).status).toBe(403);
    for (const q of [
      "source=claude", "workspace=&source=claude", "workspace=ws-a&workspace=ws-b&source=claude", "workspace=ws-a", "workspace=ws-a&source=",
      "workspace=ws-a&source=claude&source=codex", "workspace=ws-a&source=Not%20A%20Harness",
      ...["user=user-2", "userId=user-2", "org=org-b", "orgId=org-b", "owner=user-2", "sessionId=s-2", "eligible=true"].map((f) => `workspace=ws-a&source=claude&${f}`),
    ]) expect([q, (await a.get(`${PATH}?${q}`)).status]).toEqual([q, 400]);
    for (const id of ["x".repeat(513), "%C3%A9".repeat(257), "a%00b", "a%0Ab"]) expect((await a.get(`/v1/sessions/${id}/share-check?workspace=ws-a&source=claude`)).status).toBe(400);
    expect(a.calls).toEqual([]);
    const canary = api("eligible", { directoryWorkspaces: new Set(["ws-z"]) });
    expect((await canary.get(OK)).status).toBe(501);
    const anonymous = api("eligible", { identity: { ...ID, userId: "" } });
    expect((await anonymous.get(OK)).status).toBe(403);
    expect([...canary.calls, ...anonymous.calls]).toEqual([]);
  });

  test("a failed read is 503 and leaks nothing", async () => {
    const r = await api(new Error("secret s-1 detail")).get(OK);
    expect([r.status, r.body.error]).toEqual([503, { code: "backend_unavailable", message: "read backend unavailable" }]);
  });
});

test("only the four known verdicts, exactly one row, are answers", async () => {
  const key = { orgId: "o", workspaceId: "w", userId: "u", source: "claude", sessionId: "s" };
  const reader = (rows: unknown[]) => sqlSessionShareCheck(async (_o, _w, work) => work({ query: async () => ({ rows: rows as never[] }) }));
  expect(await reader([{ verdict: "eligible" }])(key)).toBe("eligible");
  for (const rows of [[], [{ verdict: "unprovable" }], [{ verdict: null }], [{ verdict: true }], [{}], [{ verdict: "owner" }], [{ verdict: "eligible" }, { verdict: "eligible" }]])
    await expect(reader(rows)(key)).rejects.toThrow("could not be proven");
});

test("wiring: the exact flag and an explicit SQL ledger, nothing less", () => {
  for (const flag of [undefined, "", "1", "TRUE", "false"]) expect(shareCheckWiring({ [FLAG]: flag, INGEST_LEDGER: "sql" }, FLAG)).toBe("off");
  expect(shareCheckWiring({ [FLAG]: "true", INGEST_LEDGER: "sql" }, FLAG)).toBe("on");
  for (const ledger of [undefined, "", "s3", "SQL", " sql", "sql,s3"]) expect(shareCheckWiring({ [FLAG]: "true", INGEST_LEDGER: ledger }, FLAG)).toBe("ledger_unproven");
});

describe("GET /v1/sessions/:sessionId/share-transcript", () => {
  const T_PATH = "/v1/sessions/s-1/share-transcript", T_OK = `${T_PATH}?workspace=ws-a&source=claude`;
  const EVENT = { eventId: "e", kind: "session_event", type: "message", ts: "2026-01-01T00:00:00.000Z", actorName: "", actorRole: "user", toolName: "", toolStatus: "", content: "private words", contentTruncated: false };
  const PAGE: ShareTranscriptResult = { eligible: true, generation: "a".repeat(64), events: [EVENT], nextCursor: "b96s1:x" };
  function share(result: ShareTranscriptResult | Error, over: Partial<ReadApiDeps> & { identity?: VerifiedIdentity } = {}) {
    const keys: unknown[] = [];
    return { keys, ...api(null, { sessionShareTranscript: async (key) => { const { signal, ...rest } = key; expect(signal).toBeInstanceOf(AbortSignal); keys.push(rest); if (result instanceof Error) throw result; return result; }, ...over }) };
  }

  test("the exact bodies; derived text is stated as not available; no id or text in the log", async () => {
    const a = share(PAGE), none = { status: "not_available" };
    expect(await a.get(`${T_OK}&limit=5&cursor=b96s1:y`)).toEqual({ status: 200, cache: "private, no-store", body: {
      sessionId: "s-1", source: "claude", eligible: true, generation: "a".repeat(64), uploadState: "unknown", title: null, summary: { short: none, long: none }, analysis: none, events: [EVENT], nextCursor: "b96s1:x" } });
    expect(a.keys).toEqual([{ orgId: "org-a", workspaceId: "ws-a", userId: "user-1", source: "claude", sessionId: "s-1", limit: 5, cursor: "b96s1:y" }]);
    expect(a.logs[0]).toMatchObject({ reason: "share_transcript_served", verdict: "eligible", events: 1 });
    expect(JSON.stringify(a.logs)).not.toMatch(/s-1\b|claude|user-1|private words/u);
    for (const reason of ["not_found", "not_owner", "multiple_owners", "unverifiable_origin", "too_large", "workspace_not_verified"] as const)
      expect((await share({ eligible: false, reason }).get(T_OK)).body).toEqual({ sessionId: "s-1", source: "claude", eligible: false, reason });
    const plain = share(PAGE);
    await plain.get(T_OK);
    expect(plain.keys).toEqual([{ orgId: "org-a", workspaceId: "ws-a", userId: "user-1", source: "claude", sessionId: "s-1", limit: 200 }]);
  });

  test("off is 501 whatever is asked; share-check being on does not turn it on", async () => {
    for (const p of [T_OK, T_PATH]) expect(await api("eligible").get(p)).toMatchObject({ status: 501, body: { error: { reason: "share_transcript_not_configured" } } });
  });

  test("refusals never reach the read", async () => {
    const a = share(PAGE, { operatorErased: async () => { throw new Error("the shared gate must not run"); } });
    expect((await a.get(T_OK, "bad")).status).toBe(401);
    expect((await a.get(`${T_PATH}?workspace=ws-b&source=claude`)).status).toBe(403);
    for (const q of ["source=claude", "workspace=ws-a", "workspace=ws-a&source=claude&source=codex", "workspace=ws-a&source=claude&cursor=", "workspace=ws-a&source=claude&cursor=a&cursor=b",
      ...["user=user-2", "org=org-b", "owner=user-2", "order=desc", "generation=a", "eligible=true"].map((f) => `workspace=ws-a&source=claude&${f}`)])
      expect([q, (await a.get(`${T_PATH}?${q}`)).status]).toEqual([q, 400]);
    expect(a.keys).toEqual([]);
    expect((await a.get(T_OK)).status).toBe(200);
    expect((await share(PAGE, { identity: { ...ID, userId: "" } }).get(T_OK)).status).toBe(403);
  });

  test("a bad cursor is 400, a changed session 409, anything else 503 with nothing leaked", async () => {
    expect((await share(new ShareCursorInvalid()).get(T_OK)).status).toBe(400);
    expect(await share(new ShareGenerationChanged()).get(T_OK)).toMatchObject({ status: 409, body: { error: { code: "share_generation_changed" } } });
    for (const reason of ["manifest_mismatch", "deadline", "source_generation_changed"])
      expect([reason, (await share(new CanonicalReadError(reason)).get(T_OK)).status]).toEqual([reason, 503]);
    const r = await share(new Error("secret s-1 detail")).get(T_OK);
    expect([r.status, JSON.stringify(r.body)]).toEqual([503, expect.not.stringContaining("secret")]);
  });
});
