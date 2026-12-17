/**
 * The session-brief service itself (src/session-brief/main.ts, as a process) on actual PostgreSQL, as the real
 * runtime role: the repository's own role bootstrap, migrator and grants, with a non-superuser owner. Nothing
 * is granted by hand. Opt in as erase-fence.postgres.test.ts; one database and two roles are created and dropped.
 */
import { afterAll, afterEach, beforeAll, describe, expect, setDefaultTimeout, test } from "bun:test";
import pg from "pg";
import { spawnSync } from "node:child_process";
import { createServer, type AddressInfo } from "node:net";
import { join } from "node:path";
import { SESSION_BOOTSTRAP_FILES } from "../../hoopdb/session-bootstrap-chain.ts";
import { pointer } from "./harness.ts";
import { keyOf } from "./erase-fence-support.ts";

setDefaultTimeout(240_000);
const url = process.env.SESSION_INGEST_TEST_PG_URL;
if (url) {
  const u = new URL(url);
  if (!["127.0.0.1", "localhost", "[::1]"].includes(u.hostname) || u.username !== "postgres" || u.password || u.pathname !== "/postgres" || u.search || u.hash)
    throw Error("owned_loopback_fixture_required");
}
const root = join(import.meta.dir, "../../..");
const id = crypto.randomUUID().replaceAll("-", "").slice(0, 12);
const OWNER = `brief_owner_${id}`, RUNTIME = `brief_rt_${id}`, DB = `brief_rt_${id}`;
const as = (user: string, db: string) => {
  const u = new URL(url!);
  u.username = user;
  u.pathname = `/${db}`;
  return u.href;
};
const psql = (user: string, db: string, args: string[]) => {
  const r = spawnSync("psql", ["-X", "-q", "-v", "ON_ERROR_STOP=1", "-d", as(user, db), ...args], { encoding: "utf8" });
  if (r.status !== 0) throw new Error(`psql ${args.at(-1)}: ${r.stderr}`);
};
const freePort = () => new Promise<number>((resolve) => {
  const s = createServer();
  s.listen(0, "127.0.0.1", () => {
    const { port } = s.address() as AddressInfo;
    s.close(() => resolve(port));
  });
});

describe.skipIf(!url)("the session-brief service as the runtime role", () => {
  let admin: pg.Client, owner: pg.Pool;
  const running: { kill: () => void; exited: Promise<number> }[] = [];

  beforeAll(async () => {
    admin = new pg.Client({ connectionString: url });
    await admin.connect();
    await admin.query(`CREATE ROLE ${OWNER} LOGIN NOSUPERUSER NOCREATEROLE NOCREATEDB NOBYPASSRLS`);
    psql("postgres", "postgres", ["-f", join(root, "supabase/tests/supabase_shim.sql")]);
    for (const f of SESSION_BOOTSTRAP_FILES) psql("postgres", "postgres", ["-f", join(root, f)]);
    await admin.query(`CREATE DATABASE ${DB} OWNER ${OWNER}`);
    psql("postgres", DB, ["-v", `migration_owner=${OWNER}`, "-f", join(root, "supabase/bootstrap/hoopdb_function_default_revoke.sql")]);
    psql("postgres", DB, ["-v", `runtime_role=${RUNTIME}`, "-v", "runtime_login=true", "-f", join(root, "supabase/bootstrap/hoopdb_runtime_role.sql")]);
    const env = Object.fromEntries(Object.entries(process.env).filter(([k]) => !k.startsWith("HOOPDB_")));
    const migrated = spawnSync(process.execPath, ["src/hoopdb/migrate.ts"], {
      cwd: root, encoding: "utf8",
      env: { ...env, HOOPDB_URL: as(OWNER, DB), HOOPDB_DB_MODE: "selfhosted", HOOPDB_SUPABASE_SHIM: "true", HOOPDB_RUNTIME_ROLE: RUNTIME,
        HOOPDB_RUNTIME_ROLE_LOGIN: "true", HOOPDB_FUNCTION_BOUNDARY_MODE: "global-default-revoke", OTEL_SDK_DISABLED: "true" } as never,
    });
    if (migrated.status !== 0) throw new Error(`migrate: ${(migrated.stdout + migrated.stderr).slice(-2000)}`);
    owner = new pg.Pool({ connectionString: as("postgres", DB), max: 4 });
  });
  afterEach(async () => {
    for (const p of running.splice(0)) {
      p.kill();
      await p.exited;
    }
  });
  afterAll(async () => {
    await owner?.end();
    await admin?.query(`DROP DATABASE IF EXISTS ${DB} WITH (FORCE)`);
    for (const r of [RUNTIME, OWNER]) await admin?.query(`DROP ROLE IF EXISTS ${r}`);
    await admin?.end();
  });

  /** The service with no model key: it claims nothing, and its sweep arms unbriefed sessions every second. */
  async function service(env: Record<string, string> = {}) {
    const port = await freePort();
    const p = Bun.spawn([process.execPath, "src/session-brief/main.ts"], {
      cwd: root, stdout: "pipe", stderr: "pipe",
      env: { PATH: process.env.PATH!, HOME: process.env.HOME!, HOOPDB_URL: as(RUNTIME, DB), WORKER_HEALTH_PORT: String(port), WORKER_IDLE_MS: "200",
        // Never reached: nothing is claimed.
        LOCKER_ENDPOINT: "http://127.0.0.1:9", LOCKER_BUCKET: "bucket", LOCKER_ACCESS_KEY_ID: "synthetic", LOCKER_SECRET_ACCESS_KEY: "synthetic", TENANT_ORG_ID: "org-a",
        OTEL_SDK_DISABLED: "true",
        SESSION_BRIEF_ENABLED: "true", SESSION_BRIEF_SWEEP_SECONDS: "1", ...env },
    });
    const output = Promise.all([new Response(p.stdout).text(), new Response(p.stderr).text()]).then((o) => o.join("\n"));
    running.push({ kill: () => p.kill("SIGKILL"), exited: p.exited });
    const status = () => fetch(`http://127.0.0.1:${port}/readyz`, { signal: AbortSignal.timeout(5_000) }).then((r) => r.status, () => 0);
    return {
      output, exited: p.exited, status,
      /** Waits for a status. */
      becomes: async (want: number) => {
        for (let i = 0; i < 240; i++) {
          if ((await status()) === want) return;
          if (p.exitCode !== null) throw new Error(`service exited ${p.exitCode}: ${(await output).slice(-1500)}`);
          await Bun.sleep(250);
        }
        throw new Error(`readyz never ${want}`);
      },
      /** The process ends by itself; every status seen until then. */
      refused: async () => {
        const seen = new Set<number>();
        while (p.exitCode === null) {
          seen.add(await status());
          await Bun.sleep(50);
        }
        return { code: await p.exited, seen: [...seen], output: await output };
      },
    };
  }
  const armed = async (session: string) =>
    (await owner.query("SELECT 1 FROM sessions.session_brief_wakeups WHERE session_id=$1", [session])).rows.length === 1;
  const armsWithin = async (session: string, ms: number) => {
    for (const end = Date.now() + ms; Date.now() < end; await Bun.sleep(100)) if (await armed(session)) return true;
    return false;
  };
  const upload = (session: string) => pointer(owner as never, { key: keyOf(session) });

  test("flag off: ready, and nothing about the fence is asked", async () => {
    const s = await service();
    await s.becomes(200);
    await upload("rt-off");
    expect(await armsWithin("rt-off", 15_000)).toBe(true);
  });

  test("flag on, without the fence reader (this tree's migrations have none): it never becomes ready", async () => {
    expect((await owner.query("SELECT to_regprocedure('sessions.summary_write_fenced_v1(text,text,text,text[])') AS f")).rows[0].f).toBeNull();
    const s = await service({ SESSION_ERASE_FENCE_ENFORCED: "1" });
    const { code, seen, output } = await s.refused();
    expect(code).not.toBe(0);
    expect(seen).not.toContain(200);
    expect(output).toContain("brief_erase_fence_fences_unreadable");
  });
});
