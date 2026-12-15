import { describe, expect, test } from "bun:test";
import pageOne from "../../shared/work-groups/fixtures/page-one.json";
import pageTwo from "../../shared/work-groups/fixtures/page-two.json";
import { AuthError, createReadApi, type VerifiedIdentity } from "../app.ts";
import type { Directory } from "../directory.ts";
import { sqlWorkGroups, type WorkGroupsSource } from "../work-groups.ts";
import { memoryLiveness } from "./support.ts";

const ID: VerifiedIdentity = { userId: "user-1", orgId: "org-1", workspaceId: "workspace-alpha", scopes: ["rth:read"] };
const KEY = "work-groups-test-cursor-key-32-bytes";
const PATH = "/v1/session-intel/work-groups?workspace=workspace-alpha";
const auth = { authorization: "Bearer good" };
const verify = async (token: string) => {
  if (token === "noscope") return { ...ID, scopes: ["rth:sync"] };
  if (token !== "good") throw new AuthError(401, "invalid_token", "invalid");
  return ID;
};

function memorySource() {
  const calls: Parameters<WorkGroupsSource["page"]>[0][] = [];
  let revision = "grant-revision-1";
  const source: WorkGroupsSource = {
    async page(args) {
      calls.push(args);
      const continued = args.snapshotId !== undefined;
      return {
        snapshotId: pageOne.snapshotId,
        asOf: pageOne.asOf,
        authorizationRevision: revision,
        sourceCoverage: pageOne.sourceCoverage,
        groups: continued ? pageTwo.groups : pageOne.groups.slice(0, 1),
        hasMore: !continued,
      };
    },
  };
  return { source, calls, revise: (next: string) => { revision = next; } };
}

function api(opts: {
  enabled?: boolean;
  source?: WorkGroupsSource;
  cursorKey?: string;
  now?: () => number;
  cursorTtlMs?: number;
  canary?: ReadonlySet<string> | "*";
  workspaces?: ReadonlySet<string> | "*";
} = {}) {
  const source = opts.source ?? memorySource().source;
  return createReadApi({
    verify,
    adapter: {} as never,
    liveness: memoryLiveness().liveness,
    completeSinceMs: 0,
    directoryWorkspaces: opts.canary ?? new Set([ID.workspaceId]),
    ...(opts.enabled === undefined ? {} : {
      workGroups: {
        enabled: opts.enabled,
        source,
        workspaces: opts.workspaces ?? new Set([ID.workspaceId]),
        cursorKey: opts.cursorKey ?? KEY,
        ...(opts.now ? { now: opts.now } : {}),
        ...(opts.cursorTtlMs === undefined ? {} : { cursorTtlMs: opts.cursorTtlMs }),
      },
    }),
  });
}

async function get(app: ReturnType<typeof api>, path = PATH, headers: Record<string, string> = auth) {
  const response = await app.request(path, { headers });
  return { response, body: await response.json() as any };
}

describe("GET /v1/session-intel/work-groups", () => {
  test("the exact flag, bearer, attested workspace, coordination canary and parameter surface gate every read", async () => {
    const memory = memorySource();
    expect((await get(api({ source: memory.source }))).body.error.reason).toBe("work_groups_disabled");
    expect((await get(api({ enabled: false, source: memory.source }))).body.error.reason).toBe("work_groups_disabled");
    expect((await api({ enabled: true, source: memory.source }).request(PATH)).status).toBe(401);
    expect((await get(api({ enabled: true, source: memory.source }), PATH, { authorization: "Bearer noscope" })).response.status).toBe(403);
    expect((await get(api({ enabled: true, source: memory.source }), "/v1/session-intel/work-groups")).body.error.reason).toBe("org_scope");
    expect((await get(api({ enabled: true, source: memory.source }), `${PATH}&workspace=workspace-alpha`)).response.status).toBe(400);
    expect((await get(api({ enabled: true, source: memory.source }), `${PATH}&q=x`)).body.error.reason).toBe("param_q");
    expect((await get(api({ enabled: true, source: memory.source, canary: new Set() }))).body.error.reason).toBe("coordination_workspace_not_enabled");
    expect((await get(api({ enabled: true, source: memory.source, workspaces: new Set(["workspace-other"]) }))).body.error.reason).toBe("work_groups_workspace_not_enabled");
    expect(memory.calls).toEqual([]);
  });

  test("the work-groups-only workspace gate is rechecked before SQL on a continuation", async () => {
    const memory = memorySource();
    const workspaces = new Set([ID.workspaceId]);
    const app = api({ enabled: true, source: memory.source, workspaces });
    const first = await get(app);
    expect(first.response.status).toBe(200);
    expect(memory.calls).toHaveLength(1);
    workspaces.clear();
    const denied = await get(app, `${PATH}&cursor=${encodeURIComponent(first.body.nextCursor)}`);
    expect([denied.response.status, denied.body.error.reason]).toEqual([501, "work_groups_workspace_not_enabled"]);
    const malformed = await get(app, `${PATH}&cursor=invalid`);
    expect([malformed.response.status, malformed.body.error.reason]).toEqual([501, "work_groups_workspace_not_enabled"]);
    expect(memory.calls).toHaveLength(1);
  });

  test("the work-groups-only gate does not narrow sibling routes admitted by the shared canary", async () => {
    const memory = memorySource();
    let directoryReads = 0;
    const directory: Directory = {
      list: async () => { directoryReads += 1; return []; },
      activity: async () => [],
      query: async () => [],
      queryActivity: async () => [],
    };
    const app = createReadApi({
      verify,
      adapter: {} as never,
      liveness: memoryLiveness().liveness,
      completeSinceMs: 0,
      directory,
      directoryWorkspaces: "*",
      workGroups: {
        enabled: true,
        source: memory.source,
        workspaces: new Set(["workspace-other"]),
        cursorKey: KEY,
      },
    });
    const sibling = await app.request("/v1/sessions?workspace=workspace-alpha", { headers: auth });
    expect(sibling.status).toBe(200);
    expect(directoryReads).toBe(1);
    expect(memory.calls).toEqual([]);
  });

  test("serves the v1 page, workspace header and a snapshot-pinned continuation", async () => {
    const memory = memorySource();
    const app = api({ enabled: true, source: memory.source });
    const first = await get(app);
    expect(first.response.status).toBe(200);
    expect(first.response.headers.get("X-Relayhistory-Workspace-Id")).toBe(ID.workspaceId);
    expect(first.body).toMatchObject({
      contract: "session-intel-work-groups/1",
      workspace: ID.workspaceId,
      snapshotId: pageOne.snapshotId,
    });
    expect(Array.isArray(first.body.sourceCoverage)).toBe(true);
    expect(Array.isArray(first.body.groups)).toBe(true);
    expect(first.body).not.toHaveProperty("incomplete");
    expect(first.body.groups).toHaveLength(1);
    expect(typeof first.body.nextCursor).toBe("string");
    expect(first.body.nextCursor.length).toBeLessThanOrEqual(2_048);
    expect(first.body.nextCursor).toMatch(/^[\x21-\x7e]+$/u);
    expect(first.body.nextCursor).not.toContain(ID.userId);
    expect(first.body.nextCursor.split(".").every((part: string) => {
      try { return !Buffer.from(part, "base64url").toString("utf8").includes("grant-revision-1"); }
      catch { return true; }
    })).toBe(true);

    const second = await get(app, `${PATH}&cursor=${encodeURIComponent(first.body.nextCursor)}`);
    expect(second.response.status).toBe(200);
    expect(second.body.groups).toEqual(pageTwo.groups);
    expect(second.body.nextCursor).toBeNull();
    expect(memory.calls[1]).toMatchObject({
      orgId: ID.orgId,
      workspaceId: ID.workspaceId,
      viewer: ID.userId,
      snapshotId: pageOne.snapshotId,
      afterGroupId: pageOne.groups[0]!.id,
      limit: 50,
    });
  });

  test("refuses invalid, expired and authorization-stale cursors without returning a partial page", async () => {
    let now = Date.parse("2026-12-06T12:00:00.000Z");
    const memory = memorySource();
    const app = api({ enabled: true, source: memory.source, now: () => now, cursorTtlMs: 10 });
    const first = await get(app);
    const cursor = first.body.nextCursor as string;

    const tampered = await get(app, `${PATH}&cursor=${encodeURIComponent(`${cursor}x`)}`);
    expect([tampered.response.status, tampered.body.error.reason]).toEqual([409, "work_groups_cursor_invalid"]);

    memory.revise("grant-revision-2");
    const stale = await get(app, `${PATH}&cursor=${encodeURIComponent(cursor)}`);
    expect([stale.response.status, stale.body.error.reason]).toEqual([409, "work_groups_cursor_stale"]);

    now += 11;
    const expired = await get(app, `${PATH}&cursor=${encodeURIComponent(cursor)}`);
    expect([expired.response.status, expired.body.error.reason]).toEqual([410, "work_groups_cursor_expired"]);
  });

  test("a snapshot removed during traversal is stale (409), not an unconfigured first page (404)", async () => {
    const memory = memorySource();
    let removed = false;
    const source: WorkGroupsSource = { page: (args) => removed ? Promise.resolve(null) : memory.source.page(args) };
    const app = api({ enabled: true, source });
    const first = await get(app);
    removed = true;
    const next = await get(app, `${PATH}&cursor=${encodeURIComponent(first.body.nextCursor)}`);
    expect([next.response.status, next.body.error.reason]).toEqual([409, "work_groups_cursor_stale"]);
  });

  test("an enabled route without a cursor key or installed reader is 404 not configured", async () => {
    const missing: WorkGroupsSource = { page: async () => null };
    const noReader = await get(api({ enabled: true, source: missing }));
    expect([noReader.response.status, noReader.body.error.reason]).toEqual([404, "work_groups_not_configured"]);
    const noKey = await get(api({ enabled: true, source: missing, cursorKey: "short" }));
    expect([noKey.response.status, noKey.body.error.reason]).toEqual([404, "work_groups_not_configured"]);
  });
});

describe("work-groups SQL reader", () => {
  test("uses the tenant runner, probes the SECURITY DEFINER reader and preserves the frozen page", async () => {
    const seen: Array<{ org: string; workspace: string; text: string; params?: unknown[] }> = [];
    const source = sqlWorkGroups(async (org, workspace, work) => work({
      async query<R>(text: string, params?: unknown[]) {
        seen.push({ org, workspace, text, params });
        if (text.includes("to_regprocedure")) return { rows: [{ installed: true } as R] };
        return { rows: [{
          snapshot_id: pageOne.snapshotId,
          as_of: pageOne.asOf,
          authorization_revision: "revision-1",
          source_coverage: JSON.stringify(pageOne.sourceCoverage),
          groups: JSON.stringify(pageOne.groups),
          has_more: false,
        } as R] };
      },
    }));
    const page = await source.page({
      orgId: ID.orgId,
      workspaceId: ID.workspaceId,
      viewer: ID.userId,
      snapshotId: pageOne.snapshotId,
      afterGroupId: pageOne.groups[0]!.id,
      limit: 50,
    });
    expect(page).toMatchObject({ snapshotId: pageOne.snapshotId, authorizationRevision: "revision-1", hasMore: false });
    expect(seen).toHaveLength(2);
    expect(seen[0]?.params).toEqual(["sessions.work_groups_page_v1(text,text,text,text,text,integer)"]);
    expect(seen[1]?.params).toEqual([ID.orgId, ID.workspaceId, ID.userId, pageOne.snapshotId, pageOne.groups[0]!.id, 50]);
    expect(seen.every((call) => call.org === ID.orgId && call.workspace === ID.workspaceId)).toBe(true);
  });

  test("an absent reader or absent snapshot returns null", async () => {
    const missing = sqlWorkGroups(async (_org, _workspace, work) => work({ query: async () => ({ rows: [{ installed: false }] }) } as never));
    expect(await missing.page({ orgId: "o", workspaceId: "w", viewer: "u", limit: 50 })).toBeNull();
  });

  test("refuses a reader row without a current authorization revision", async () => {
    let call = 0;
    const invalid = sqlWorkGroups(async (_org, _workspace, work) => work({
      query: async () => ({ rows: call++ === 0 ? [{ installed: true }] : [{
        snapshot_id: "snapshot", as_of: pageOne.asOf, authorization_revision: "",
        source_coverage: [], groups: [], has_more: false,
      }] }),
    } as never));
    await expect(invalid.page({ orgId: "o", workspaceId: "w", viewer: "u", limit: 50 }))
      .rejects.toThrow("work_groups_reader_invalid");
  });
});
