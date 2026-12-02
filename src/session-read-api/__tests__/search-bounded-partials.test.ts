import { afterEach, expect, test } from "bun:test";
import { PGlite } from "@electric-sql/pglite";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import { createPostgresSearchIndex, TENANT_SETTINGS_SQL } from "@rhc/search-index/postgres.ts";
import type { SearchEventDocument, SearchQuery } from "@rhc/search-index/contracts.ts";
import { postgresSearchState } from "../../session-pipeline/postgres-search-state.ts";
import type { SearchServiceBinding } from "../../session-pipeline/search-adapter.ts";
import { createReadApi } from "../app.ts";
import type { TenantRunner } from "../liveness.ts";

const tenant = { orgId: "bounded-org", workspaceId: "bounded-workspace" };
const cleanup: Array<() => Promise<unknown>> = [];
afterEach(async () => { for (const close of cleanup.splice(0)) await close(); });

/** Real portable index and metadata predicate: a complete older state is not current readiness. */
async function fixture() {
  const db = new PGlite({ extensions: { pg_trgm } });
  cleanup.push(() => db.close());
  await db.exec(`CREATE EXTENSION pg_trgm; CREATE SCHEMA sessions;
    CREATE TABLE sessions.session_index(org_id text,workspace_id text,harness text,session_id text,canonical_session_id text,deleted_at timestamptz);
    CREATE TABLE sessions.session_directory(org_id text,workspace_id text,harness text,session_id text,event_projection_epoch bigint,event_projection_ready boolean);`);
  const reader: TenantRunner = (org, workspace, work) => db.transaction(async tx => {
    await tx.query(TENANT_SETTINGS_SQL, [org, workspace]);
    return work(tx);
  });
  const index = createPostgresSearchIndex({ client: db, tenantRunner: reader });
  await index.ensureSchema();
  const state = postgresSearchState({ reader, backendId: "bounded-test", fromMs: 0 });
  await state.ensureSchema(db);
  for (const [workspace, sid] of [[tenant.workspaceId, "s-ok"], [tenant.workspaceId, "s-stale"], ["other-workspace", "s-foreign"]]) {
    await db.query("INSERT INTO sessions.session_index VALUES($1,$2,'codex',$3,NULL,NULL)", [tenant.orgId, workspace, sid]);
    await db.query("INSERT INTO sessions.session_directory VALUES($1,$2,'codex',$3,0,true)", [tenant.orgId, workspace, sid]);
    await state.record(db, { ...tenant, workspaceId: workspace!, harness: "codex", sessionId: sid! },
      { complete: true, revision: 1, rows: 3, at: new Date(1), canonicalSessionId: sid! });
  }
  const invalidate = (sid: string, workspace = tenant.workspaceId) => db.query(
    "UPDATE sessions.session_directory SET event_projection_ready=false,event_projection_epoch=event_projection_epoch+1 WHERE org_id=$1 AND workspace_id=$2 AND session_id=$3",
    [tenant.orgId, workspace, sid]);
  await invalidate("s-stale");
  await invalidate("s-foreign", "other-workspace");
  const doc = (sid: string, n: number, workspaceId = tenant.workspaceId): SearchEventDocument => ({
    ...tenant, workspaceId, sessionId: sid, source: "codex", machineId: "m", tsMs: n, eventId: `${sid}-${n}`,
    kind: "history", type: "history", userId: "u", actorName: "", actorRole: "", subagentId: "", projectId: "",
    taskTitle: "", taskRef: "{}", taskRefId: "", deliveryRecordId: "", tags: [], filesTouched: [], toolName: "", toolStatus: "",
    content: `needle ${sid}`, fingerprint: `fp-${n}`, version: 1,
  });
  await index.upsert([doc("s-ok", 1), doc("s-stale", 2), doc("s-ok", 3), doc("s-stale", 4), doc("s-ok", 5), doc("s-stale", 6), doc("s-foreign", 7, "other-workspace")]);
  const queries: SearchQuery[] = [], partialScopes: typeof tenant[] = [];
  let afterQuery = async () => {};
  let ignoreExclusion = false;
  const adapter: SearchServiceBinding = {
    index: { ...index, query: async (q, context) => {
      queries.push(q);
      const page = await index.query(ignoreExclusion ? { ...q, excludeSessionIds: undefined } : q, context);
      await afterQuery();
      return page;
    } },
    state: { ...state, partials: (scope, input) => { partialScopes.push(scope); return state.partials(scope, input); } },
  };
  const app = createReadApi({ adapter, completeSinceMs: 0, timeoutMs: 100,
    searchSkipsPartialSessions: true, searchPartialSessionsBounded: true,
    verify: async () => ({ ...tenant, userId: "u", scopes: ["rth:read"] }),
    liveness: { erased: async () => new Set(), sessionStart: async () => ({ pointers: 1, live: 1, createdAtMs: 1 }), livePointerSessions: async (_o, _w, ids) => new Set(ids) },
    log: () => {},
  });
  const get = (cursor?: string) => app.request(`/v1/events?workspace=${tenant.workspaceId}&q=needle&limit=2${cursor ? `&cursor=${encodeURIComponent(cursor)}` : ""}`,
    { headers: { authorization: "Bearer synthetic" } });
  const addPartials = (n: number, prefix = "p") => db.query(
    "INSERT INTO sessions.session_index SELECT $1,$2,'codex',$3||n::text,NULL,NULL FROM generate_series(1,$4::int) n",
    [tenant.orgId, tenant.workspaceId, prefix, n]);
  return { db, state, adapter, app, queries, partialScopes, get, invalidate, addPartials,
    afterQuery: (fn: () => Promise<void>) => { afterQuery = fn; }, ignoreExclusion: () => { ignoreExclusion = true; } };
}

test("skip-bounded excludes real stale epochs, returns no metadata IDs, and rechecks later cursor pages in the same workspace", async () => {
  const r = await fixture();
  const first = await r.get();
  expect(first.status).toBe(200);
  const page = await first.json() as any;
  expect(page.events.map((e: any) => e.eventId)).toEqual(["s-ok-5", "s-ok-3"]);
  expect(page.incomplete).toEqual({ reason: "session_partial" });
  expect(first.headers.get("X-Sessions-Read-Incomplete")).toBe("session_partial");
  expect(JSON.stringify(page)).not.toContain("s-stale");
  expect(JSON.stringify(page)).not.toContain("s-foreign");
  expect(r.partialScopes).toEqual([tenant, tenant]);
  await r.invalidate("s-ok");
  const next = await r.get(page.nextCursor);
  expect(next.status).toBe(200);
  expect((await next.json() as any).events).toEqual([]);
  expect(r.queries.at(-1)?.excludeSessionIds).toEqual(["s-ok", "s-stale"]);
  expect(r.partialScopes).toEqual([tenant, tenant, tenant, tenant]);
});

test("skip-bounded has no incomplete marker once the owned scopes are current; foreign partials do not count", async () => {
  const r = await fixture();
  await r.db.query("UPDATE sessions.session_directory SET event_projection_ready=true WHERE org_id=$1 AND workspace_id=$2", [tenant.orgId, tenant.workspaceId]);
  await r.state.record(r.db, { ...tenant, harness: "codex", sessionId: "s-stale" },
    { complete: true, revision: 2, rows: 3, at: new Date(2), canonicalSessionId: "s-stale" });
  const response = await r.get();
  expect(response.status).toBe(200);
  expect(response.headers.get("X-Sessions-Read-Incomplete")).toBeNull();
  expect((await response.json() as any).incomplete).toBeUndefined();
  expect(r.queries[0]?.excludeSessionIds).toBeUndefined();
  expect(r.partialScopes).toEqual([tenant, tenant]);
});

test("skip-bounded does not change the partial session-scoped refusal", async () => {
  const r = await fixture();
  const response = await r.app.request(`/v1/sessions/s-stale/events?workspace=${tenant.workspaceId}&source=codex`,
    { headers: { authorization: "Bearer synthetic" } });
  expect(response.status).toBe(501);
  expect((await response.json() as any).error.reason).toBe("session_partial");
  expect(response.headers.get("X-Sessions-Read-Incomplete")).toBeNull();
  expect(r.queries).toHaveLength(0);
});

test("skip-bounded accepts the full 1000-ID exclusion set but refuses 1001 before any query", async () => {
  const r = await fixture();
  await r.addPartials(999);
  const bounded = await r.get();
  expect(bounded.status).toBe(200);
  expect((await bounded.json() as any).incomplete).toEqual({ reason: "session_partial" });
  expect(r.queries[0]?.excludeSessionIds).toHaveLength(1000);
  const queried = r.queries.length;
  await r.addPartials(1, "overflow-");
  const overflow = await r.get();
  expect(overflow.status).toBe(503);
  expect(r.queries).toHaveLength(queried);
  expect(overflow.headers.get("X-Sessions-Read-Incomplete")).toBeNull();
  expect(await overflow.text()).not.toContain("overflow-");
});

test.each(["new-partial", "overflow", "throw", "timeout"] as const)("skip-bounded refuses a whole page when post-query metadata becomes %s", async failure => {
  const r = await fixture();
  r.afterQuery(async () => {
    if (failure === "new-partial") await r.invalidate("s-ok");
    else if (failure === "overflow") await r.addPartials(1000);
    else r.adapter.state.partials = async () => {
      if (failure === "throw") throw new Error("private-metadata-detail s-ok");
      return new Promise(() => {});
    };
  });
  const response = await r.get();
  expect(response.status).toBe(503);
  expect(r.queries).toHaveLength(1);
  expect(response.headers.get("X-Sessions-Read-Incomplete")).toBeNull();
  const body = await response.text();
  for (const text of ["needle", "s-ok", "s-stale", "private-metadata-detail"]) expect(body).not.toContain(text);
});

test("skip-bounded refuses a failed initial metadata check without querying, and rejects an adapter ignoring exclusions", async () => {
  const r = await fixture(), partials = r.adapter.state.partials;
  r.adapter.state.partials = async () => { throw new Error("private-check-detail"); };
  expect((await r.get()).status).toBe(503);
  expect(r.queries).toHaveLength(0);
  r.adapter.state.partials = partials;
  r.ignoreExclusion();
  const response = await r.get();
  expect(response.status).toBe(503);
  expect(response.headers.get("X-Sessions-Read-Incomplete")).toBeNull();
  expect(await response.text()).not.toContain("needle s-stale");
});
