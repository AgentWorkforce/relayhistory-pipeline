/** Real API -> tenant runner -> additive native SQL, with filters before keyset/LIMIT. Synthetic only. */
import { afterAll, beforeAll, describe, expect, setDefaultTimeout, test } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { PGlite } from "../../../packages/pipeline/node_modules/@electric-sql/pglite/dist/index.js";
import { btree_gin } from "../../../packages/pipeline/node_modules/@electric-sql/pglite/dist/contrib/btree_gin.js";
import { pg_trgm } from "../../../packages/pipeline/node_modules/@electric-sql/pglite/dist/contrib/pg_trgm.js";
import { runMigrations, type MigrationClient } from "../../hoopdb/migrate.ts";
import { createReadApi, type ReadApiDeps, type VerifiedIdentity } from "../app.ts";
import { DIRECTORY_EXACT_QUERY_SQL, EXACT_QUERY_FOR_SIGNATURE, sqlDirectory } from "../directory.ts";
import { poolTenantRunner } from "../liveness.ts";
import { memoryLiveness } from "./support.ts";

setDefaultTimeout(120_000);
const root = join(import.meta.dir, "../../..");
const read = (p: string) => readFileSync(join(root, p), "utf8");
const sqlFile = (p: string) => read(p).split("\n").filter((l) => !l.startsWith("\\")).join("\n");
const PROJECT = "Example/Repo";
const ID: VerifiedIdentity = { userId: "u-1", orgId: "org-a", workspaceId: "ws-a", scopes: ["rth:read"] };
let db: PGlite;
const sql = { async query<R = Record<string, unknown>>(text: string, params?: unknown[]) {
  if (params?.length) return await db.query<R>(text, params) as { rows: R[] };
  const result = await db.exec(text); return { rows: (result.at(-1)?.rows ?? []) as R[] };
} } as MigrationClient;
const pool = { async connect() {
  await db.exec("SET ROLE bulls96_read_api");
  return { query: (text: string, params?: unknown[]) => db.query(text, params) as Promise<{ rows: unknown[] }>, release: () => void db.exec("RESET ROLE") };
} };
function api(extra: Partial<ReadApiDeps> = {}, identity = ID) {
  return createReadApi({ verify: async () => identity, ch: {} as never, liveness: memoryLiveness().liveness, completeSinceMs: 0,
    directory: sqlDirectory(poolTenantRunner(pool)), directoryWorkspaces: "*", sessionQuery: true, sessionListFilters: true, listReadiness: true,
    log: () => {}, ...extra });
}
const request = async (params: Record<string, string> = {}, extra: Partial<ReadApiDeps> = {}, identity = ID) => {
  const response = await api(extra, identity).request(`/v1/sessions?${new URLSearchParams({ workspace: identity.workspaceId, ...params })}`, { headers: { authorization: "Bearer synthetic" } });
  return { status: response.status, body: await response.json() as Record<string, any>, response };
};
const ids = (r: { body: Record<string, any> }) => r.body.sessions?.map((s: { sessionId: string }) => s.sessionId);

beforeAll(async () => {
  db = new PGlite({ extensions: { btree_gin, pg_trgm } });
  await runMigrations(sql, { profile: { mode: "local", shim: true, bootstrap: true, verify: false, runtimeRole: "postgres" } });
  await db.exec(sqlFile("supabase/bootstrap/session_read_api_role.sql"));
  await db.exec("UPDATE sessions.session_directory_catalog_rollout SET completed_at = now()");
  const sessions = [
    ["above", PROJECT, "2026-10-03T00:00:00.123457Z", "claude"],
    ["upper", PROJECT, "2026-10-03T00:00:00.123456Z", "codex"],
    ["middle", PROJECT, "2026-10-02T12:00:00Z", "codex"],
    ["lower", PROJECT, "2026-10-02T00:00:00Z", "claude"],
    ["before", PROJECT, "2026-10-01T23:59:59.999999Z", "codex"],
    ["near", "Example/Repo-child", "2026-11-01T00:00:00Z", "codex"],
    ["subpath", "Example/Repo/sub", "2026-11-01T00:00:00Z", "codex"],
    ["case", "example/repo", "2026-11-01T00:00:00Z", "codex"],
    ["basename", "Repo", "2026-11-01T00:00:00Z", "codex"],
    ["literal", "Example/Repo%", "2026-11-01T00:00:00Z", "codex"],
    ["other", "Other/Repo", "2026-11-01T00:00:00Z", "codex"],
    ["foreign", PROJECT, "2026-11-01T00:00:00Z", "codex", "org-b", "ws-b"],
  ];
  for (const [id, project, at, harness, org = "org-a", workspace = "ws-a"] of sessions) {
    await db.query(`INSERT INTO sessions.session_directory
      (org_id,workspace_id,harness,session_id,created_at,last_activity_at,title,project_id,search_text,user_ids)
      VALUES($1,$2,$3,$4,$5,$5,$6,$7,sessions.session_directory_search_text($6,NULL,NULL,$7,NULL,NULL,NULL,NULL),ARRAY['u-1'])`,
      [org, workspace, harness, id, at, id === "upper" ? "needle target" : "baseline", project]);
  }
  await db.exec(`UPDATE sessions.session_directory SET event_projection_version=1,event_projection_ready=true,
    event_projected_at=now(),event_projection_sources='{"m1":1}'::jsonb WHERE session_id='upper'`);
});
afterAll(async () => { await db.close(); });

describe("exact structured list contract", () => {
  test("case-sensitive full identity filters BEFORE limit; keyset walk cannot admit nearby IDs", async () => {
    let cursor: string | undefined; const found: string[] = [];
    do {
      const r = await request({ project: PROJECT, limit: "2", ...(cursor ? { cursor } : {}) });
      expect(r.status).toBe(200); found.push(...ids(r)); cursor = r.body.nextCursor ?? undefined;
      expect(r.body.sessions.every((s: { projectId: string }) => s.projectId === PROJECT)).toBe(true);
    } while (cursor);
    expect(found).toEqual(["above", "upper", "middle", "lower", "before"]);
    expect(ids(await request({ project: "example/repo" }))).toEqual(["case"]);
    expect(ids(await request({ project: "Repo" }))).toEqual(["basename"]);
    expect(ids(await request({ project: "Example/Repo%" }))).toEqual(["literal"]);
    expect(ids(await request({ project: "Example/Repo' OR true --" }))).toEqual([]);
  });

  test("inclusive dates retain microseconds, with exactly one microsecond above until excluded", async () => {
    const r = await request({ project: PROJECT, since: "2026-10-02T00:00:00Z", until: "2026-10-03T00:00:00.123456Z" });
    expect(r.status).toBe(200); expect(ids(r)).toEqual(["upper", "middle", "lower"]);
    const all: string[] = []; let cursor: string | undefined;
    do {
      const page = await request({ project: PROJECT, since: "2026-10-02T00:00:00Z", until: "2026-10-03T00:00:00.123456Z", limit: "1", ...(cursor ? { cursor } : {}) });
      expect(page.status).toBe(200); all.push(...ids(page)); cursor = page.body.nextCursor ?? undefined;
    } while (cursor);
    expect(all).toEqual(["upper", "middle", "lower"]);
    expect(ids(await request({ project: PROJECT, since: "2026-10-03T00:00:00.123456Z", until: "2026-10-03T00:00:00.123456Z" }))).toEqual(["upper"]);
    expect(ids(await request({ project: PROJECT, until: "2026-10-03T01:00:00.123456+01:00", source: "codex" }))).toEqual(["upper", "middle", "before"]);
  });

  test("q project OR semantics cannot broaden the structured project; all other filters AND", async () => {
    const q = "project:Other/Repo project:Example/Repo";
    const all = await request({ project: PROJECT, q });
    expect(all.status).toBe(200); expect(ids(all)).toEqual(["above", "upper", "middle", "lower", "before"]);
    expect(ids(await request({ project: PROJECT, q: "needle source:codex", source: "codex", since: "2026-10-02", until: "2026-10-03T00:00:00.123456Z" }))).toEqual(["upper"]);
    expect(ids(await request({ project: PROJECT, q: "-project:Example/Repo" }))).toEqual([]);
    expect(ids(await request({ project: PROJECT, q: "updated:2026-10-02..2026-10-03", since: "2026-10-02", until: "2026-10-03T00:00:00.123456Z" }))).toEqual(["upper", "middle", "lower"]);
  });

  test("filtered cursors bind project, dates, q, source, readiness and authenticated tenant", async () => {
    const first = await request({ project: PROJECT, limit: "1" });
    expect(first.status).toBe(200); expect(first.body.nextCursor).toStartWith("b96q1:");
    const cursor = first.body.nextCursor;
    for (const patch of [{ project: "Other/Repo" }, { since: "2026-10-02" }, { until: "2026-10-03" }, { q: "needle" }, { source: "codex" }, { readyOnly: "true" }]) {
      expect((await request({ project: PROJECT, cursor, ...patch })).status).toBe(400);
    }
    expect((await request({ cursor })).status).toBe(400);
    const dates = { project: PROJECT, since: "2026-10-02T00:00:00Z", until: "2026-10-03T00:00:00.123456Z", limit: "1" };
    const dated = await request(dates);
    expect(dated.status).toBe(200);
    const datedCursor = dated.body.nextCursor;
    expect((await request({ ...dates, until: "2026-10-03T01:00:00.123456+01:00", cursor: datedCursor })).status).toBe(200);
    expect((await request({ project: PROJECT, until: dates.until, cursor: datedCursor })).status).toBe(400);
    expect((await request({ project: PROJECT, since: dates.since, cursor: datedCursor })).status).toBe(400);
    expect((await request({ project: PROJECT, cursor }, {}, { ...ID, orgId: "org-b", workspaceId: "ws-b" })).status).toBe(400);
    expect(ids(await request({ project: PROJECT }, {}, { ...ID, orgId: "org-b", workspaceId: "ws-b" }))).toEqual(["foreign"]);
  });

  test("readiness is still a SQL predicate before LIMIT", async () => {
    const r = await request({ project: PROJECT, readyOnly: "true", limit: "1" });
    expect(r.status).toBe(200); expect(ids(r)).toEqual(["upper"]); expect(r.body.nextCursor).toBeNull();
    expect(r.response.headers.get("x-relayhistory-ready-only")).toBe("applied");
  });

  test("disabled flags retain named501; malformed bounds/project and unsupported buffered path refuse", async () => {
    for (const parameter of ["project", "since", "until"]) {
      const r = await request({ [parameter]: parameter === "project" ? PROJECT : "2026-10-02" }, { sessionListFilters: false });
      expect(r.status).toBe(501); expect(r.body.error.reason).toBe(`param_${parameter}`);
    }
    expect((await request({ project: PROJECT, q: "needle" }, { sessionQuery: false })).status).toBe(501);
    expect((await request({ project: "😀".repeat(200) })).status).toBe(200); // JSON Schema / SQL count code points, not UTF-16 units.
    for (const params of [{ project: "" }, { project: "x".repeat(256) }, { since: "" }, { until: "not-a-date" },
      { since: "2026-10-03", until: "2026-10-02" },
      { since: "2026-10-03T00:00:00.123456Z", until: "2026-10-03T00:00:00.123455Z" }, { until: "2026-10-03T00:00:00.1234567Z" }]) expect((await request(params)).status).toBe(400);
    const duplicate = await api().request(`/v1/sessions?workspace=ws-a&project=${PROJECT}&project=${PROJECT}`, { headers: { authorization: "Bearer synthetic" } });
    expect(duplicate.status).toBe(400);
    const buffered = await request({ project: PROJECT }, { ownerBuffered: { enabled: true, workspaces: "*" } as never });
    expect(buffered.status).toBe(501); expect(buffered.body.error.reason).toBe("list_filters_with_buffered");
  });

  test("missing additive function is501 not an unfiltered successful page", async () => {
    try {
      await db.exec(`ALTER FUNCTION ${EXACT_QUERY_FOR_SIGNATURE} RENAME TO test_hidden_exact_reader`);
      const r = await request({ project: PROJECT });
      expect(r.status).toBe(501); expect(r.body.error.reason).toBe("directory_not_migrated");
    } finally { await db.exec(`ALTER FUNCTION ${EXACT_QUERY_FOR_SIGNATURE.replace("query_session_directory_exact_for", "test_hidden_exact_reader")} RENAME TO query_session_directory_exact_for`); }
  });

  test("normal ACL remains limited to the read role and its verifier", async () => {
    const result = await db.query<{ allowed: boolean }>("SELECT has_function_privilege('bulls96_read_api',$1,'EXECUTE') AS allowed", [EXACT_QUERY_FOR_SIGNATURE]);
    expect(result.rows[0]?.allowed).toBe(true);
    for (const role of ["anon", "authenticated", "service_role", "search_consumer_runtime"]) {
      const denied = await db.query<{ allowed: boolean }>("SELECT has_function_privilege($1,$2,'EXECUTE') AS allowed", [role, EXACT_QUERY_FOR_SIGNATURE]);
      expect([role, denied.rows[0]?.allowed]).toEqual([role, false]);
    }
    await db.exec(sqlFile("supabase/bootstrap/session_read_api_role_verify.sql"));
    const params: unknown[] = Array(31).fill(null);
    params[0] = "ws-b"; params[26] = 1; params[27] = false; params[28] = PROJECT;
    const error = await db.transaction(async (tx) => {
      await tx.exec("SET LOCAL ROLE bulls96_read_api");
      await tx.query("SELECT set_config('bulls96_read.org_id','org-a',true), set_config('bulls96_read.workspace_id','ws-a',true)");
      return tx.query(DIRECTORY_EXACT_QUERY_SQL, params);
    }).then(() => null, (e: { code: string }) => e.code);
    expect(error).toBe("42501");
  });
  test("guarded rollback removes only its RPC and can be reapplied", async () => {
    await db.exec(read("supabase/rollbacks/20261105062400_session_directory_exact_filters.down.sql"));
    expect((await request({ project: PROJECT })).status).toBe(501);
    await runMigrations(sql, { profile: { mode: "local", shim: true, bootstrap: true, verify: false, runtimeRole: "postgres" } });
    expect((await request({ project: PROJECT })).status).toBe(200);
  });

});
