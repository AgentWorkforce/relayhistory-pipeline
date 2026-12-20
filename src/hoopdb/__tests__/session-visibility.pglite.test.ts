/** The session-visibility SECURITY DEFINER boundary: tenant pin, current viewer membership and bounds. */
import { afterAll, beforeAll, describe, expect, setDefaultTimeout, test } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { PGlite, type Transaction } from "../../../packages/pipeline/node_modules/@electric-sql/pglite/dist/index.js";
import { btree_gin } from "../../../packages/pipeline/node_modules/@electric-sql/pglite/dist/contrib/btree_gin.js";
import { pg_trgm } from "../../../packages/pipeline/node_modules/@electric-sql/pglite/dist/contrib/pg_trgm.js";
import { inventoryOf, RUNTIME_APPLICATION_FUNCTIONS } from "../migrate-guards.ts";
import { MIGRATION_SENTINELS } from "../migration-sentinels.ts";
import { runMigrations, type MigrationClient, type MigrationProfile } from "../migrate.ts";

setDefaultTimeout(300_000);
const root = join(import.meta.dir, "../../..");
const read = (path: string) => readFileSync(join(root, path), "utf8");
const FILE = "20261220150000_session_visibility.sql";
const STEP = `upstream:${FILE}`;
const SQL = read(`supabase/migrations/${FILE}`);
const SIG = "sessions.session_visibility_v1(text,text,text,jsonb)";
const LOCAL: MigrationProfile = { mode: "local", shim: true, bootstrap: true, verify: false, runtimeRole: "postgres" };

function client(db: PGlite): MigrationClient {
  return { async query<R>(text: string, params?: unknown[]) {
    if (params?.length) return (await db.query<R>(text, params)) as { rows: R[] };
    const results = await db.exec(text);
    return { rows: (results.at(-1)?.rows ?? []) as R[] };
  } };
}
const code = async (p: Promise<unknown>) =>
  ((await p.then(() => null, (e: unknown) => e)) as { code?: string } | null)?.code ?? null;

describe("20261220150000 session visibility", () => {
  let db: PGlite;
  const asReadApi = async <R,>(org: string, workspace: string, run: (tx: Transaction) => Promise<R>) =>
    db.transaction(async (tx) => {
      await tx.exec("SET LOCAL ROLE bulls96_read_api");
      await tx.query("SELECT set_config('bulls96_read.org_id',$1,true), set_config('bulls96_read.workspace_id',$2,true), set_config('bulls96_read.user_id','person-a',true)", [org, workspace]);
      return run(tx);
    });
  const visible = (org: string, workspace: string, viewer: string, sessions: unknown) =>
    asReadApi(org, workspace, async (tx) => (await tx.query<{ source: string; session_id: string }>(
      "SELECT * FROM sessions.session_visibility_v1($1,$2,$3,$4::jsonb)",
      [org, workspace, viewer, JSON.stringify(sessions)],
    )).rows);

  beforeAll(async () => {
    db = new PGlite({ extensions: { btree_gin, pg_trgm } });
    await runMigrations(client(db), { profile: LOCAL });
    await db.exec(read("supabase/bootstrap/session_read_api_role.sql").split("\n").filter((line) => !line.startsWith("\\")).join("\n"));
    const directory = async (org: string, workspace: string, source: string, sessionId: string, deleted = false) => {
      await db.query(
        `INSERT INTO sessions.session_directory
          (org_id,workspace_id,harness,session_id,created_at,last_activity_at,deleted_at)
         VALUES($1,$2,$3,$4,now(),now(),CASE WHEN $5 THEN now() ELSE NULL END)`,
        [org, workspace, source, sessionId, deleted],
      );
    };
    const member = (org: string, workspace: string, source: string, sessionId: string, user: string) =>
      db.query("INSERT INTO sessions.session_directory_users VALUES($1,$2,$3,$4,$5,now())", [org, workspace, source, sessionId, user]);
    await directory("org-a", "ws-a", "codex", "visible"); await member("org-a", "ws-a", "codex", "visible", "person-a");
    await directory("org-a", "ws-a", "codex", "other-person"); await member("org-a", "ws-a", "codex", "other-person", "person-b");
    await directory("org-a", "ws-a", "codex", "deleted", true); await member("org-a", "ws-a", "codex", "deleted", "person-a");
    await directory("org-a", "ws-a", "codex", "fenced"); await member("org-a", "ws-a", "codex", "fenced", "person-a");
    await directory("org-a", "ws-a", "codex", "fenced-alias"); await member("org-a", "ws-a", "codex", "fenced-alias", "person-a");
    await db.query(
      "INSERT INTO sessions.session_erasure_fences(org_id,workspace_id,source,session_id) VALUES('org-a','ws-a','codex',$1),('org-a','ws-a','codex',$2)",
      ["fenced", "fenced-alias"],
    );
    await directory("org-a", "ws-b", "codex", "same-key"); await member("org-a", "ws-b", "codex", "same-key", "person-a");
    await directory("org-b", "ws-a", "codex", "same-key"); await member("org-b", "ws-a", "codex", "same-key", "person-a");
  });
  afterAll(async () => { await db?.close(); });

  test("inventory, sentinel and ACL expose one stable definer only to the read role", async () => {
    expect(inventoryOf(SQL).map((item) => `${item.kind}:${item.name}`)).toEqual(["function:sessions.session_visibility_v1"]);
    expect((await db.query<{ applied: boolean }>(MIGRATION_SENTINELS[STEP]!.sql)).rows[0]!.applied).toBe(true);
    expect(RUNTIME_APPLICATION_FUNCTIONS.filter((fn) => fn.startsWith("sessions.session_visibility_v1"))).toEqual([]);
    const row = (await db.query<{ secdef: boolean; volatile: string; cfg: string[]; public_exec: boolean }>(
      `SELECT p.prosecdef secdef,p.provolatile volatile,p.proconfig cfg,
              has_function_privilege('public',p.oid,'EXECUTE') public_exec
         FROM pg_proc p WHERE p.oid=$1::regprocedure`, [SIG])).rows[0]!;
    expect([row.secdef, row.volatile, row.cfg, row.public_exec]).toEqual([true, "s", ["search_path=pg_catalog, sessions, pg_temp"], false]);
    expect((await db.query<{ ok: boolean }>("SELECT has_function_privilege('bulls96_read_api',$1,'EXECUTE') ok", [SIG])).rows[0]!.ok).toBe(true);
    for (const role of ["service_role", "anon", "authenticated", "search_consumer_runtime", "bulls96_session_ingest", "bulls96_session_ingest_seeder"])
      expect((await db.query<{ ok: boolean }>("SELECT has_function_privilege($1,$2,'EXECUTE') ok", [role, SIG])).rows[0]!.ok).toBe(false);
  });

  test("returns only requested live sessions currently belonging to the viewer", async () => {
    const requested = [
      { source: "codex", sessionId: "other-person" },
      { source: "codex", sessionId: "visible" },
      { source: "codex", sessionId: "visible" },
      { source: "codex", sessionId: "deleted" },
      { source: "codex", sessionId: "same-key" },
      { source: "codex", sessionId: "unknown" },
    ];
    expect(await visible("org-a", "ws-a", "person-a", requested)).toEqual([{ source: "codex", session_id: "visible" }]);
    expect(await visible("org-a", "ws-a", "person-b", requested)).toEqual([{ source: "codex", session_id: "other-person" }]);
    expect(await visible("org-a", "ws-a", "person-c", requested)).toEqual([]);
  });

  test("an erasure fence hides both the requested key and every separately fenced alias while directory rows remain live", async () => {
    expect(await visible("org-a", "ws-a", "person-a", [
      { source: "codex", sessionId: "fenced" },
      { source: "codex", sessionId: "fenced-alias" },
      { source: "codex", sessionId: "visible" },
    ])).toEqual([{ source: "codex", session_id: "visible" }]);
  });

  test("tenant mismatch is 42501 and invalid viewer/body/cap are 22023", async () => {
    expect(await code(asReadApi("org-a", "ws-a", (tx) => tx.query("SELECT * FROM sessions.session_visibility_v1('org-b','ws-a','person-a','[]'::jsonb)")))).toBe("42501");
    expect(await code(asReadApi("org-a", "ws-a", (tx) => tx.query("SELECT * FROM sessions.session_visibility_v1('org-a','ws-b','person-a','[]'::jsonb)")))).toBe("42501");
    for (const [viewer, sessions] of [
      ["", []],
      ["x".repeat(256), []],
      ["person-a", {}],
      ["person-a", ["not-an-object"]],
      ["person-a", [{ nope: "missing-required-keys", extra: true }]],
      ["person-a", [{ source: "codex", sessionId: "bad\nvalue" }]],
      ["person-a", Array.from({ length: 3_001 }, (_, i) => ({ source: "codex", sessionId: String(i) }))],
    ] as const) expect(await code(visible("org-a", "ws-a", viewer, sessions))).toBe("22023");
  });
});
