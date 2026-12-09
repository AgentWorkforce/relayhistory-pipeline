/**
 * GET /v1/session-intel/work-groups?contract=2 (docs/design/work-groups-v2-semantic.md A1): explicit negotiation,
 * the v1 path byte-identical whether or not v2 is on, and cursors that never cross contracts.
 */
import { describe, expect, test } from "bun:test";
import pageOne from "../../shared/work-groups/fixtures/page-one.json";
import pageTwo from "../../shared/work-groups/fixtures/page-two.json";
import fallback from "../../shared/work-groups/fixtures/v2-b-old-server-fallback.json";
import d from "../../shared/work-groups/fixtures/v2-d-semantic-shared.json";
import e from "../../shared/work-groups/fixtures/v2-e-semantic-reduced-visibility.json";
import { workGroupsClientPageSchema, workGroupsPageV2Schema } from "../../shared/work-groups/v2.ts";
import { AuthError, createReadApi, type VerifiedIdentity } from "../app.ts";
import type { WorkGroupsSource, WorkGroupsV2Source } from "../work-groups.ts";
import { memoryLiveness } from "./support.ts";

const ID: VerifiedIdentity = { userId: "user-1", orgId: "org-1", workspaceId: "example-workspace", scopes: ["rth:read"] };
const KEY = "work-groups-test-cursor-key-32-bytes";
const PATH = "/v1/session-intel/work-groups?workspace=example-workspace";
const V2 = `${PATH}&contract=2`;
const auth = { authorization: "Bearer good" };
const verify = async (token: string) => {
  if (token !== "good") throw new AuthError(401, "invalid_token", "invalid");
  return ID;
};

function v1Source(): WorkGroupsSource & { calls: number } {
  const source = {
    calls: 0,
    async page(args: Parameters<WorkGroupsSource["page"]>[0]) {
      source.calls++;
      const continued = args.snapshotId !== undefined;
      return {
        snapshotId: pageOne.snapshotId, asOf: pageOne.asOf, authorizationRevision: "wg1:revision",
        sourceCoverage: pageOne.sourceCoverage as never,
        groups: (continued ? pageTwo.groups : pageOne.groups.slice(0, 1)) as never, hasMore: !continued,
      };
    },
  };
  return source;
}

function v2Source(pages: { groups: unknown[] }[] = [d, e]) {
  const calls: Parameters<WorkGroupsV2Source["page"]>[0][] = [];
  let revision = "wg2:revision-1";
  const source: WorkGroupsV2Source = {
    async page(args) {
      calls.push(args);
      const continued = args.snapshotId !== undefined;
      const page = continued ? pages[1]! : pages[0]!;
      return {
        snapshotId: d.snapshotId, asOf: d.asOf, authorizationRevision: revision,
        sourceCoverage: d.sourceCoverage as never, groups: page.groups as never, hasMore: !continued,
        labelsState: "off",
      };
    },
  };
  return { source, calls, revise: (next: string) => { revision = next; } };
}

function api(opts: { v2?: WorkGroupsV2Source | false; v1?: WorkGroupsSource; now?: () => number } = {}) {
  return createReadApi({
    verify,
    adapter: {} as never,
    liveness: memoryLiveness().liveness,
    completeSinceMs: 0,
    directoryWorkspaces: new Set([ID.workspaceId]),
    workGroups: {
      enabled: true,
      source: opts.v1 ?? v1Source(),
      cursorKey: KEY,
      ...(opts.now ? { now: opts.now } : {}),
      ...(opts.v2 ? { v2: { enabled: true, source: opts.v2 } } : {}),
    },
  });
}

async function get(app: ReturnType<typeof api>, path: string) {
  const response = await app.request(path, { headers: auth });
  return { status: response.status, body: await response.json() as any };
}

describe("work groups contract negotiation", () => {
  test("v2 off: ?contract=2 is the old server's 501 param_contract, the fixture (b) exchange", async () => {
    const v1 = v1Source();
    const off = await get(api({ v1 }), V2);
    expect(off.status).toBe(fallback.response.status);
    expect(off.body.error).toEqual(fallback.response.body.error);
    expect(v1.calls).toBe(0);
    const retry = await get(api({ v1 }), PATH);
    expect(workGroupsClientPageSchema.parse(retry.body).contract).toBe("session-intel-work-groups/1");
  });

  test("v2 on: only an exact single contract=2 is served; anything else is still param_contract", async () => {
    const memory = v2Source();
    const app = api({ v2: memory.source });
    for (const path of [`${PATH}&contract=1`, `${PATH}&contract=v2`, `${PATH}&contract=2&contract=2`, `${PATH}&contract=`]) {
      const refused = await get(app, path);
      expect([refused.status, refused.body.error.reason]).toEqual([501, "param_contract"]);
    }
    expect(memory.calls).toEqual([]);
    const other = await get(app, `${V2}&q=x`);
    expect([other.status, other.body.error.reason]).toEqual([501, "param_q"]);
  });

  test("v2 on: the v1 path stays byte-identical to a server without v2", async () => {
    const withV2 = await get(api({ v2: v2Source().source, now: () => 0 }), PATH);
    const without = await get(api({ now: () => 0 }), PATH);
    expect(withV2.status).toBe(200);
    const strip = (body: any) => ({ ...body, nextCursor: typeof body.nextCursor });
    expect(strip(withV2.body)).toEqual(strip(without.body));
    expect(withV2.body.contract).toBe("session-intel-work-groups/1");
  });

  test("v2 page: fixture (d) then (e) through a v2-bound cursor; cursors never cross contracts", async () => {
    const memory = v2Source();
    const app = api({ v2: memory.source });
    const first = await get(app, V2);
    expect(first.status).toBe(200);
    const page = workGroupsPageV2Schema.parse(first.body);
    expect(page.contract).toBe("session-intel-work-groups/2");
    expect(page.labels).toEqual({ state: "off" });
    expect(first.body.groups).toEqual(d.groups);
    expect(first.body.nextCursor).toMatch(/^wg2\./u);

    const second = await get(app, `${V2}&cursor=${encodeURIComponent(first.body.nextCursor)}`);
    expect(second.status).toBe(200);
    expect(second.body.groups).toEqual(e.groups);
    expect(memory.calls[1]).toMatchObject({ snapshotId: d.snapshotId, afterGroupId: d.groups.at(-1)!.id, limit: 50 });

    const v1First = await get(app, PATH);
    const v1Cursor = v1First.body.nextCursor as string;
    expect(v1Cursor).toMatch(/^wg1\./u);
    const crossed = await get(app, `${V2}&cursor=${encodeURIComponent(v1Cursor)}`);
    expect([crossed.status, crossed.body.error.reason]).toEqual([409, "work_groups_cursor_invalid"]);
    const back = await get(app, `${PATH}&cursor=${encodeURIComponent(first.body.nextCursor)}`);
    expect([back.status, back.body.error.reason]).toEqual([409, "work_groups_cursor_invalid"]);

    memory.revise("wg2:revision-2");
    const stale = await get(app, `${V2}&cursor=${encodeURIComponent(first.body.nextCursor)}`);
    expect([stale.status, stale.body.error.reason]).toEqual([409, "work_groups_cursor_stale"]);
  });

  test("a reader returning an invalid v2 group fails closed (503), never a partial page", async () => {
    const bad = v2Source([{ groups: [{ ...d.groups[1], summary: null }] }, e]);
    const res = await get(api({ v2: bad.source }), V2);
    expect(res.status).toBe(503);
    expect(JSON.stringify(res.body)).not.toContain("wg_semantic_01example");
  });
});
