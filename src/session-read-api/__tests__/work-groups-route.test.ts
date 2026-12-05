/**
 * GET /v1/session-intel/work-groups (T629 staging integration): default off and indistinguishable from an unserved
 * route; on, only for the designated workspace; tenant and viewer auth before any cursor or grant is disclosed; a
 * cursor that does not open or is bound elsewhere is 409 even while the inventory is unavailable; no authority is
 * 501 work_group_viewer_scope_unavailable with a correlation id; and an authority's key set is read whole or refused,
 * never truncated.
 */
import { randomBytes } from "node:crypto";
import { describe, expect, test } from "bun:test";
import { AuthError, createReadApi, type ReadApiDeps, type VerifiedIdentity } from "../app.ts";
import { authenticatedWorkGroupCursors } from "../work-group-cursor.ts";
import { MAX_WORK_GROUP_EVENT_KEYS, type WorkGroupAuthority, type WorkGroupEvent } from "../work-group-source.ts";
import { WorkGroupScopeUnavailable } from "../work-group-scope-error.ts";
import { WorkGroupScopeUnavailable as ReExported } from "../work-group-source.ts";
import { WORK_GROUPS_CONTRACT, type WorkGroupCursorBinding } from "../../shared/work-groups/index.ts";
import {
  READ_API_WORK_GROUPS_ENABLED, READ_API_WORK_GROUPS_STAGE, READ_API_WORK_GROUPS_WORKSPACES, workGroupsStagingWorkspaces,
} from "../config.ts";
import { memoryLiveness } from "./support.ts";
import type { SessionIntelSource } from "../session-intel-workspace.ts";

const ID: VerifiedIdentity = { userId: "u", orgId: "org", workspaceId: "ws", scopes: ["rth:read"] };
const TOKENS: Record<string, VerifiedIdentity> = {
  good: ID,
  other_user: { ...ID, userId: "u2" },
  no_user: { ...ID, userId: "" },
  noscope: { ...ID, scopes: ["rth:sync"] },
  other_ws: { ...ID, workspaceId: "ws-other" },
  other_org: { ...ID, orgId: "org-other" },
};
const verify = async (token: string) => {
  const identity = TOKENS[token];
  if (!identity) throw new AuthError(401, "invalid_token", "invalid");
  return identity;
};
const PATH = "/v1/session-intel/work-groups?workspace=ws";
const KEY = randomBytes(32);

/** A session-intel source that records any read; the work-groups route must never touch it. */
function untouchedIntel() {
  const calls: string[] = [];
  const source: SessionIntelSource = {
    async alerts() { calls.push("alerts"); return []; },
    async claims() { calls.push("claims"); return []; },
  } as unknown as SessionIntelSource;
  return { source, calls };
}

function api(over: Partial<ReadApiDeps> = {}) {
  const intel = untouchedIntel();
  const app = createReadApi({
    verify, adapter: {} as never, completeSinceMs: 0, liveness: memoryLiveness().liveness,
    sessionIntel: { enabled: true, source: intel.source }, directoryWorkspaces: "*",
    workGroups: { workspaces: new Set(["ws"]) },
    ...over,
  });
  return { app, intel };
}

async function get(app: ReturnType<typeof createReadApi>, path: string, token: string | null = "good") {
  const response = await app.request(path, token === null ? {} : { headers: { authorization: `Bearer ${token}` } });
  const text = await response.text();
  return { status: response.status, headers: response.headers, body: text ? JSON.parse(text) : null };
}

/** The body any unserved route answers, minus its per-request correlation id. */
const UNSERVED = { error: { code: "unsupported_by_backend", message: "route not served by this backend", reason: "route" } };
const shape = (body: { correlationId?: unknown }) => {
  const { correlationId, ...rest } = body;
  expect(typeof correlationId).toBe("string");
  return rest;
};

function binding(over: Partial<WorkGroupCursorBinding> = {}): WorkGroupCursorBinding {
  return {
    contract: WORK_GROUPS_CONTRACT, organization: "org", viewer: "u", workspace: "ws", scope: "s", query: "workspace",
    authorizationRevision: "r", snapshotId: "x", asOf: new Date().toISOString(), ...over,
  };
}
const sealed = (over: Partial<WorkGroupCursorBinding> = {}, expires = Date.now() + 60_000, key = KEY) =>
  authenticatedWorkGroupCursors(key).seal({ binding: binding(over), position: 25, expires });

describe("default off and the designated workspace", () => {
  test("without workGroups the route is unregistered: identical to any unserved route", async () => {
    const { app } = api({ workGroups: undefined });
    const unknown = await get(app, "/v1/session-intel/no-such-route?workspace=ws");
    for (const path of [PATH, PATH + "&cursor=abc", "/v1/session-intel/work-groups", PATH.replace("=ws", "=ws-other")]) {
      const r = await get(app, path);
      expect(r.status, path).toBe(501);
      expect(shape(r.body), path).toEqual(UNSERVED);
      expect(r.status).toBe(unknown.status);
    }
    expect((await get(app, PATH, null)).status).toBe(401);
  });

  test("on, a token for another workspace gets the same unserved answer, before attestation or any cursor", async () => {
    const { app, intel } = api();
    for (const path of [PATH.replace("=ws", "=ws-other"), PATH, PATH.replace("=ws", "=ws-other") + "&cursor=" + sealed()]) {
      const r = await get(app, path, "other_ws");
      expect(r.status, path).toBe(501);
      expect(shape(r.body), path).toEqual(UNSERVED);
    }
    expect(intel.calls).toEqual([]);
  });
});

describe("auth before any grant or cursor disclosure", () => {
  test("401, 403 cross-workspace, 400 duplicate, 501 org_scope, 403 without a viewer or rth:read", async () => {
    const { app, intel } = api();
    const cursor = "&cursor=" + sealed();
    expect((await get(app, PATH + cursor, null)).status).toBe(401);
    expect((await get(app, PATH + cursor, "bogus")).status).toBe(401);
    const cross = await get(app, PATH.replace("=ws", "=ws-other") + cursor);
    expect(cross.status).toBe(403);
    expect(cross.body.error.code).toBe("forbidden");
    expect((await get(app, PATH + "&workspace=ws" + cursor)).status).toBe(400);
    const missing = await get(app, "/v1/session-intel/work-groups?" + cursor.slice(1));
    expect(missing.status).toBe(501);
    expect(missing.body.error.reason).toBe("org_scope");
    const noUser = await get(app, PATH + cursor, "no_user");
    expect(noUser.status).toBe(403);
    expect(noUser.body.error.message).toBe("viewer identity required");
    expect((await get(app, PATH + cursor, "noscope")).status).toBe(403);
    expect(intel.calls).toEqual([]);
  });

  test("the coordination canary, the session-intel flag and the parameter allowlist precede the cursor", async () => {
    const canary = await get(api({ directoryWorkspaces: new Set(["elsewhere"]) }).app, PATH + "&cursor=junk");
    expect(canary.status).toBe(501);
    expect(canary.body.error.reason).toBe("coordination_workspace_not_enabled");
    const intelOff = await get(api({ sessionIntel: undefined }).app, PATH + "&cursor=junk");
    expect(intelOff.body.error.reason).toBe("session_intel_disabled");
    const param = await get(api().app, PATH + "&limit=5");
    expect(param.status).toBe(501);
    expect(param.body.error.reason).toBe("param_limit");
    expect((await get(api().app, PATH + "&cursor=a&cursor=b")).status).toBe(400);
  });
});

describe("inventory unavailable (the staging composition: no authority)", () => {
  test("a member without a cursor: 501 work_group_viewer_scope_unavailable, correlation id, no-store", async () => {
    for (const cursors of [undefined, authenticatedWorkGroupCursors(KEY)]) {
      const { app, intel } = api({ workGroups: { workspaces: new Set(["ws"]), cursors } });
      const r = await get(app, PATH);
      expect(r.status).toBe(501);
      expect(shape(r.body)).toEqual({ error: {
        code: "unsupported_by_backend", message: "not served by this backend: work_group_viewer_scope_unavailable",
        reason: "work_group_viewer_scope_unavailable",
      } });
      expect(r.headers.get("cache-control")).toBe("private, no-store");
      expect(r.headers.get("x-sessions-read-incomplete")).toBeNull();
      expect(intel.calls).toEqual([]);
    }
  });

  test("a member's invalid cursor is 409 stale_cursor, with or without a cursor key", async () => {
    const otherKey = randomBytes(32);
    const bad = [
      "junk", "a".repeat(9000), "!!!", sealed({}, Date.now() + 60_000, otherKey),
      sealed({ viewer: "u2" }), sealed({ workspace: "ws-other" }), sealed({ organization: "org-other" }),
      sealed({}, Date.now() - 1), sealed({ asOf: "not a date" }),
    ];
    for (const cursors of [undefined, authenticatedWorkGroupCursors(KEY)]) {
      const { app } = api({ workGroups: { workspaces: new Set(["ws"]), cursors } });
      for (const cursor of bad) {
        const r = await get(app, PATH + "&cursor=" + encodeURIComponent(cursor));
        expect(r.status, cursor.slice(0, 20)).toBe(409);
        expect(shape(r.body)).toEqual({ error: { code: "stale_cursor", message: "restart work-group pagination" } });
        expect(r.headers.get("cache-control")).toBe("private, no-store");
      }
    }
    // The valid cursor itself is still not usable without the key that sealed it.
    expect((await get(api().app, PATH + "&cursor=" + sealed())).status).toBe(409);
  });

  test("a member's valid cursor reaches the inventory and gets 501, never a page", async () => {
    const { app } = api({ workGroups: { workspaces: new Set(["ws"]), cursors: authenticatedWorkGroupCursors(KEY) } });
    const r = await get(app, PATH + "&cursor=" + sealed());
    expect(r.status).toBe(501);
    expect(r.body.error.reason).toBe("work_group_viewer_scope_unavailable");
    expect(typeof r.body.correlationId).toBe("string");
    // Another viewer replaying it is refused as stale, not told about the inventory.
    expect((await get(app, PATH + "&cursor=" + sealed(), "other_user")).status).toBe(409);
  });
});

describe("with an authority (test only; never composed by the Worker)", () => {
  const event = (i: number, sessionId = "visible"): WorkGroupEvent & { orgId: string; workspaceId: string } => ({
    source: "synthetic", sessionId, eventId: String(i), orgId: "org", workspaceId: "ws",
    ts: "2000-01-01T00:00:00Z", taskRef: { id: `${sessionId}-${i}` }, taskTitle: `${sessionId} title`,
  });
  function authority(records: ReturnType<typeof event>[], over: Partial<WorkGroupAuthority> = {}) {
    const state = { revision: "one", reads: 0 };
    const a: WorkGroupAuthority = {
      async grants(identity) {
        return { orgId: identity.orgId, workspaceId: identity.workspaceId, userId: identity.userId, revision: state.revision,
          scope: "workspace", eventKeys: records.filter(r => r.sessionId === "visible") };
      },
      async events(_identity, keys) {
        state.reads++;
        return records.filter(r => keys.some(k => k.sessionId === r.sessionId && k.eventId === r.eventId));
      },
      ...over,
    };
    return { a, state };
  }
  const deps = (a: WorkGroupAuthority) => ({ workGroups: { workspaces: new Set(["ws"]), authority: a, cursors: authenticatedWorkGroupCursors(KEY) } });

  test("pages the complete granted set and binds the cursor to viewer and revision", async () => {
    const records = [...Array.from({ length: 450 }, (_, i) => event(i, "hidden")), ...Array.from({ length: 30 }, (_, i) => event(i))];
    const { a, state } = authority(records);
    const { app } = api(deps(a));
    const first = await get(app, PATH);
    expect(first.status).toBe(200);
    expect(first.body.groups).toHaveLength(25);
    expect(JSON.stringify(first.body)).not.toContain("hidden");
    const next = PATH + "&cursor=" + first.body.nextCursor;
    const second = await get(app, next);
    expect(second.body.groups).toHaveLength(5);
    expect(second.body.nextCursor).toBeNull();
    expect((await get(app, next, "other_user")).status).toBe(409);
    state.revision = "revoked";
    expect((await get(app, next)).status).toBe(409);
  });

  test("over the key bound is refused, not truncated", async () => {
    const records = Array.from({ length: MAX_WORK_GROUP_EVENT_KEYS + 1 }, (_, i) => event(i));
    const { a, state } = authority(records);
    const r = await get(api(deps(a)).app, PATH);
    expect(r.status).toBe(501);
    expect(r.body.error.reason).toBe("work_group_viewer_scope_unavailable");
    expect(state.reads).toBe(0);
    const exact = authority(records.slice(0, MAX_WORK_GROUP_EVENT_KEYS));
    expect((await get(api(deps(exact.a)).app, PATH)).status).toBe(200);
  });

  test("a missing, foreign or extra event row refuses the whole read", async () => {
    const records = Array.from({ length: 3 }, (_, i) => event(i));
    const cases: Partial<WorkGroupAuthority>[] = [
      { async events() { return records.slice(1); } },
      { async events() { return [...records.slice(0, 2), { ...records[2]!, workspaceId: "ws-other" }]; } },
      { async events() { return [...records, event(99)]; } },
      { async grants() { return null; } },
      { async grants(identity) { return { orgId: identity.orgId, workspaceId: identity.workspaceId, userId: "u2", revision: "r", scope: "s", eventKeys: [] }; } },
    ];
    for (const over of cases) {
      const r = await get(api(deps(authority(records, over).a)).app, PATH);
      expect(r.status).toBe(501);
      expect(r.body.error.reason).toBe("work_group_viewer_scope_unavailable");
    }
  });
});

describe("the shared boundary and the staging configuration", () => {
  test("work-group-source uses the shared WorkGroupScopeUnavailable class", () => {
    expect(ReExported).toBe(WorkGroupScopeUnavailable);
  });

  test("on only with all three exact values and one workspace id", () => {
    const on = { [READ_API_WORK_GROUPS_ENABLED]: "true", [READ_API_WORK_GROUPS_STAGE]: "staging", [READ_API_WORK_GROUPS_WORKSPACES]: "ws-staging-1" };
    expect([...workGroupsStagingWorkspaces(on)!]).toEqual(["ws-staging-1"]);
    expect(workGroupsStagingWorkspaces({})).toBeUndefined();
    for (const enabled of [undefined, "", "1", "TRUE", " true", "on"])
      expect(workGroupsStagingWorkspaces({ ...on, [READ_API_WORK_GROUPS_ENABLED]: enabled }), String(enabled)).toBeUndefined();
    for (const stage of [undefined, "", "production", "prod", "Staging", " staging", "dev"])
      expect(workGroupsStagingWorkspaces({ ...on, [READ_API_WORK_GROUPS_STAGE]: stage }), String(stage)).toBeUndefined();
    for (const ws of [undefined, "", "*", "a,b", " ws", "ws ", "ws\n", "a b", "-ws", "x".repeat(129)])
      expect(workGroupsStagingWorkspaces({ ...on, [READ_API_WORK_GROUPS_WORKSPACES]: ws }), String(ws)).toBeUndefined();
  });
});
