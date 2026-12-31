import { describe, expect, test } from "bun:test";
import { AuthError, createReadApi, type VerifiedIdentity } from "../app.ts";
import {
  SESSION_VISIBILITY_BODY_MAX_BYTES,
  SESSION_VISIBILITY_READER_SIGNATURE,
  sqlSessionVisibility,
  type SessionVisibilitySource,
} from "../session-visibility.ts";
import { memoryLiveness } from "./support.ts";
import { handleUrlEvent } from "../lambda.ts";

const PATH = "/v1/sessions/visibility";
const ID: VerifiedIdentity = { userId: "person-a", orgId: "org-a", workspaceId: "workspace-a", scopes: ["rth:read"] };
const verify = async (token: string) => {
  if (token === "noscope") return { ...ID, scopes: ["rth:sync"] };
  if (token !== "good") throw new AuthError(401, "invalid_token", "invalid");
  return ID;
};
const ref = (source: string, sessionId: string) => ({ source, sessionId });

function memorySource(answer: ReturnType<typeof ref>[] | null = [ref("codex", "visible")]) {
  const calls: Parameters<SessionVisibilitySource["visible"]>[0][] = [];
  const source: SessionVisibilitySource = { visible: async (args) => { calls.push(args); return answer; } };
  return { source, calls };
}

function api(opts: {
  enabled?: boolean;
  source?: SessionVisibilitySource;
  canary?: ReadonlySet<string> | "*";
  workspaces?: ReadonlySet<string> | "*";
  log?: (fields: Record<string, unknown>) => void;
  operatorErased?: (key: { orgId: string; workspaceId: string; source: string; sessionId: string }) => Promise<boolean>;
} = {}) {
  const source = opts.source ?? memorySource().source;
  return createReadApi({
    verify,
    adapter: {} as never,
    liveness: memoryLiveness().liveness,
    completeSinceMs: 0,
    directoryWorkspaces: opts.canary ?? new Set([ID.workspaceId]),
    ...(opts.enabled === undefined ? {} : { sessionVisibility: {
      enabled: opts.enabled,
      source,
      workspaces: opts.workspaces ?? new Set([ID.workspaceId]),
    } }),
    ...(opts.log ? { log: opts.log } : {}),
    ...(opts.operatorErased ? { operatorErased: opts.operatorErased } : {}),
  });
}

async function post(app: ReturnType<typeof api>, body: unknown, path = PATH, token = "good") {
  const response = await app.request(path, {
    method: "POST",
    headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
    body: typeof body === "string" ? body : JSON.stringify(body),
  });
  return { response, body: await response.json() as any };
}

describe("POST /v1/sessions/visibility", () => {
  test("the exact flag, bearer, body workspace, coordination canary and work-groups allowlist gate every read", async () => {
    const memory = memorySource();
    const body = { workspace: ID.workspaceId, sessions: [ref("codex", "visible")] };
    expect((await post(api({ source: memory.source }), body)).body.error.reason).toBe("session_visibility_disabled");
    expect((await post(api({ enabled: false, source: memory.source }), body)).body.error.reason).toBe("session_visibility_disabled");
    expect((await api({ enabled: true, source: memory.source }).request(PATH, { method: "POST", body: JSON.stringify(body) })).status).toBe(401);
    expect((await post(api({ enabled: true, source: memory.source }), body, PATH, "noscope")).response.status).toBe(403);
    expect((await post(api({ enabled: true, source: memory.source }), { ...body, workspace: "workspace-b" })).response.status).toBe(403);
    expect((await post(api({ enabled: true, source: memory.source }), body, `${PATH}?`)).response.status).toBe(400);
    expect((await post(api({ enabled: true, source: memory.source }), body, `${PATH}?workspace=${ID.workspaceId}`)).response.status).toBe(400);
    expect((await post(api({ enabled: true, source: memory.source, canary: new Set() }), body)).body.error.reason).toBe("coordination_workspace_not_enabled");
    expect((await post(api({ enabled: true, source: memory.source, workspaces: new Set() }), body)).body.error.reason).toBe("work_groups_workspace_not_enabled");
    expect(memory.calls).toEqual([]);
  });

  test("returns only asked visible refs in request order, de-duplicated, and logs counts only", async () => {
    const memory = memorySource([ref("codex", "visible-2"), ref("codex", "unasked"), ref("claude", "visible-1")]);
    const logs: Record<string, unknown>[] = [];
    const requested = [ref("claude", "visible-1"), ref("codex", "hidden"), ref("codex", "visible-2"), ref("claude", "visible-1")];
    const result = await post(api({ enabled: true, source: memory.source, log: (fields) => logs.push(fields) }), {
      workspace: ID.workspaceId,
      sessions: requested,
    });
    expect(result.response.status).toBe(200);
    expect(result.body).toEqual({ visible: [ref("claude", "visible-1"), ref("codex", "visible-2")] });
    expect(memory.calls).toEqual([{
      orgId: ID.orgId,
      workspaceId: ID.workspaceId,
      viewer: ID.userId,
      sessions: [ref("claude", "visible-1"), ref("codex", "hidden"), ref("codex", "visible-2")],
    }]);
    expect(logs.some((line) => line.reason === "session_visibility_served" && line.asked === 3 && line.visible === 2)).toBe(true);
    expect(JSON.stringify(logs)).not.toContain("visible-1");
    expect(JSON.stringify(logs)).not.toContain("hidden");
  });

  test("empty is an authorized 200 without a database call", async () => {
    const memory = memorySource();
    const result = await post(api({ enabled: true, source: memory.source }), { workspace: ID.workspaceId, sessions: [] });
    expect([result.response.status, result.body]).toEqual([200, { visible: [] }]);
    expect(memory.calls).toEqual([]);
  });

  test("the operator-erasure middleware never treats the literal visibility path as a session id", async () => {
    const erased: Array<{ source: string; sessionId: string }> = [];
    const result = await post(api({
      enabled: true,
      operatorErased: async ({ source, sessionId }) => { erased.push({ source, sessionId }); return false; },
    }), { workspace: ID.workspaceId, sessions: [ref("codex", "visible")] });
    expect([result.response.status, result.body]).toEqual([200, { visible: [ref("codex", "visible")] }]);
    expect(erased).toEqual([]);
  });

  test("strictly rejects malformed, oversized and extended bodies", async () => {
    const app = api({ enabled: true });
    expect((await post(app, null)).response.status).toBe(400);
    for (const body of [{}, { workspace: 1, sessions: [] }, { workspace: "", sessions: [] }])
      expect((await post(app, body)).response.status).toBe(403);
    for (const body of [
      "{",
      { workspace: ID.workspaceId, sessions: "no" },
      { workspace: ID.workspaceId, sessions: [ref("codex", "s")], extra: true },
      { workspace: ID.workspaceId, sessions: [{ source: "codex", sessionId: "s", extra: true }] },
      { workspace: ID.workspaceId, sessions: [ref("", "s")] },
      { workspace: ID.workspaceId, sessions: [ref("codex", "bad\nvalue")] },
      { workspace: ID.workspaceId, sessions: Array.from({ length: 3_001 }, (_, i) => ref("codex", String(i))) },
    ]) expect((await post(app, body)).response.status).toBe(400);
    const tooLarge = await app.request(PATH, {
      method: "POST",
      headers: { authorization: "Bearer good", "content-type": "application/json" },
      body: "x".repeat(SESSION_VISIBILITY_BODY_MAX_BYTES + 1),
    });
    expect(tooLarge.status).toBe(413);
  });

  test("not installed is 404 and database failures never become a 200", async () => {
    const absent = memorySource(null);
    const body = { workspace: ID.workspaceId, sessions: [ref("codex", "visible")] };
    const missing = await post(api({ enabled: true, source: absent.source }), body);
    expect([missing.response.status, missing.body.error.reason]).toEqual([404, "session_visibility_not_configured"]);
    const failing: SessionVisibilitySource = { visible: async () => { throw new Error("synthetic database failure"); } };
    expect((await post(api({ enabled: true, source: failing }), body)).response.status).not.toBe(200);
  });

  test("the Function URL adapter forwards exact and base64 JSON bodies only on the exact path", async () => {
    const body = JSON.stringify({ workspace: ID.workspaceId, sessions: [ref("codex", "visible")] });
    const app = api({ enabled: true });
    for (const eventBody of [body, Buffer.from(body).toString("base64")]) {
      const encoded = eventBody !== body;
      const result = await handleUrlEvent(app, {
        rawPath: PATH,
        headers: { authorization: "Bearer good", "content-type": "application/json" },
        requestContext: { http: { method: "POST" } },
        body: eventBody,
        isBase64Encoded: encoded,
      });
      expect(result.statusCode).toBe(200);
    }
    expect((await handleUrlEvent(app, { rawPath: `${PATH}/`, requestContext: { http: { method: "POST" } }, body })).statusCode).toBe(405);
  });
});

describe("session-visibility SQL reader", () => {
  test("uses the tenant runner, probes the installed definer and validates returned keys", async () => {
    const seen: Array<{ org: string; workspace: string; text: string; params?: unknown[] }> = [];
    const source = sqlSessionVisibility(async (org, workspace, work) => work({
      async query<R>(text: string, params?: unknown[]) {
        seen.push({ org, workspace, text, params });
        return text.includes("to_regprocedure")
          ? { rows: [{ installed: true } as R] }
          : { rows: [{ source: "codex", session_id: "visible" } as R] };
      },
    }));
    const sessions = [ref("codex", "visible"), ref("claude", "hidden")];
    expect(await source.visible({ orgId: ID.orgId, workspaceId: ID.workspaceId, viewer: ID.userId, sessions }))
      .toEqual([ref("codex", "visible")]);
    expect(seen).toHaveLength(2);
    expect(seen[0]?.params).toEqual([SESSION_VISIBILITY_READER_SIGNATURE]);
    expect(seen[1]?.params).toEqual([ID.orgId, ID.workspaceId, ID.userId, JSON.stringify(sessions)]);
    expect(seen.every((call) => call.org === ID.orgId && call.workspace === ID.workspaceId)).toBe(true);
  });

  test("an absent reader returns null and malformed rows fail closed", async () => {
    const missing = sqlSessionVisibility(async (_org, _workspace, work) => work({
      query: async () => ({ rows: [{ installed: false }] }),
    } as never));
    expect(await missing.visible({ orgId: "o", workspaceId: "w", viewer: "u", sessions: [ref("codex", "s")] })).toBeNull();

    let call = 0;
    const invalid = sqlSessionVisibility(async (_org, _workspace, work) => work({
      query: async () => ({ rows: call++ === 0 ? [{ installed: true }] : [{ source: "codex", session_id: null }] }),
    } as never));
    await expect(invalid.visible({ orgId: "o", workspaceId: "w", viewer: "u", sessions: [ref("codex", "s")] }))
      .rejects.toThrow("session_visibility_reader_invalid");
  });
});
