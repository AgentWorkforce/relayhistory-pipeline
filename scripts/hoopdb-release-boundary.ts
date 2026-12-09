/**
 * Operator command for the hosted function boundary during the 96bulls 0007 full-H2 rollback and its abandon/return to
 * H3 (runbooks/hoopdb-0007-summary-cutover-rollback.md). It runs the reviewed code of EXACT pinned tree checkouts (the H2
 * release's or the H3 release's), never this tree's own, so what it writes and checks is that release's.
 *
 *   HOOPDB_OWNER_URL=<migration owner URL>, HOOPDB_RUNTIME_URL=<bulls96_runtime login URL>   (environment only)
 *   bun scripts/hoopdb-release-boundary.ts inspect --tree <root> --expect-commit <sha>
 *   bun scripts/hoopdb-release-boundary.ts refresh --tree <target root> --expect-commit <target sha>
 *                                                   --from-tree <source root> --from-commit <source sha>
 *   bun scripts/hoopdb-release-boundary.ts verify  --tree <root> --expect-commit <sha> --expect h2|h3
 *
 * Every --tree/--from-tree must be a canonical worktree root at exactly its pin, with no tracked modification.
 * refresh: under the migrator lock (961996,1), the CURRENT boundary must be exactly the SOURCE tree's reviewed body
 *   (the source tree's own inspect reports prosrc_exact), and only then does the TARGET tree's reviewed wrapper replace it
 *   (refreshReleaseBoundary, which re-checks the planned boundary under the same lock).
 * verify (no writes; needs the release's HOOPDB_* profile environment, as its migrate job): the tree's exact reviewed
 *   boundary (verifyReleaseBoundary, owner connection); marker PASS at the tree's generation; readiness for the tree's
 *   expected schema through a GENUINE runtime login (session_user = current_user = bulls96_runtime, proven on the SAME
 *   server and database as the owner connection by an owner-held random advisory lock); the complete named rollback
 *   surface (src/hoopdb/rollback-0007.ts, relation-qualified) ABSENT (h2) or COMPLETE (h3); the runtime role's summary
 *   ACL including excess grants (h2: exactly SELECT/INSERT/UPDATE/DELETE on sessions.session_summaries; h3: nothing on
 *   the table, exactly SELECT on the view, EXECUTE on the three 0007 functions); and the release tree's own runtime role
 *   guard (runtimeRoleViolations, exact approved grants against the full schema).
 * The surface and ACL checks are this tool's own (src/hoopdb/rollback-0007.ts next to it): run it from the H3 checkout.
 * Never prints a credential. Exit 0 only on success.
 */
import { execFileSync } from "node:child_process";
import { randomInt } from "node:crypto";
import { realpathSync } from "node:fs";
import { join } from "node:path";
import pg from "pg";
import { releaseSurfaceViolations } from "../src/hoopdb/rollback-0007.ts";

const RUNTIME = "bulls96_runtime";
const args = process.argv.slice(2);
const mode = args[0];
const opt = (name: string) => { const i = args.indexOf(`--${name}`); return i > 0 ? args[i + 1] : undefined; };
const fail = (msg: string): never => { console.error(`hoopdb-release-boundary: ${msg}`); process.exit(2); };

/** A canonical worktree root at exactly `sha`, with no tracked modification. */
function pinnedTree(arg: string | undefined, sha: string | undefined, label: string): { root: string; head: string } {
  if (!arg) fail(`--${label} required`);
  if (!sha || !/^[0-9a-f]{40}$/.test(sha)) fail(`the ${label} pin must be a full 40-hex sha`);
  const root = realpathSync(arg!);
  const top = realpathSync(execFileSync("git", ["-C", root, "rev-parse", "--show-toplevel"], { encoding: "utf8" }).trim());
  if (top !== root) fail(`--${label} must be the worktree root (got ${root}, root ${top})`);
  const head = execFileSync("git", ["-C", root, "rev-parse", "HEAD"], { encoding: "utf8" }).trim();
  if (head !== sha) fail(`${label} HEAD ${head} is not the expected pin ${sha}`);
  if (execFileSync("git", ["-C", root, "status", "--porcelain", "--untracked-files=no"], { encoding: "utf8" }).trim() !== "")
    fail(`${label} checkout has tracked modifications`);
  return { root, head };
}
const connect = async (url: string) => { const c = new pg.Client({ connectionString: url }); await c.connect(); return c; };
const asMigrationClient = (c: pg.Client) => ({ query: async (text: string, params?: unknown[]) => ({ rows: (await c.query(text, params as never)).rows }) });

if (!["inspect", "refresh", "verify"].includes(mode ?? "")) fail("usage: inspect|refresh|verify --tree <root> --expect-commit <sha> [...]");
const target = pinnedTree(opt("tree"), opt("expect-commit"), "tree");
const ownerUrl = process.env.HOOPDB_OWNER_URL ?? fail("HOOPDB_OWNER_URL is required (environment only)");
const boundary = await import(join(target.root, "src/hoopdb/schema-release-boundary.ts"));
const owner = await connect(ownerUrl);
const mc = asMigrationClient(owner);
try {
  if (mode === "inspect") {
    const b = await boundary.inspectReleaseBoundary(mc);
    console.log(JSON.stringify({ tree_commit: target.head, prosrc_sha256: b.prosrc_sha256, prosrc_exact_for_tree: b.prosrc_exact, verified: b.verified }));
  } else if (mode === "refresh") {
    const source = pinnedTree(opt("from-tree"), opt("from-commit"), "from-tree");
    const sourceBoundary = await import(join(source.root, "src/hoopdb/schema-release-boundary.ts"));
    await owner.query("SELECT pg_advisory_lock(961996,1)");
    try {
      // Under the lock: the current boundary must be exactly the SOURCE release's reviewed body (its own check).
      const current = await sourceBoundary.inspectReleaseBoundary(mc);
      if (current.prosrc_exact !== true)
        fail(`current boundary ${current.prosrc_sha256} is not the source tree's (${source.head}) reviewed body; nothing changed`);
      const planned = await boundary.inspectReleaseBoundary(mc);
      if (planned.prosrc_sha256 !== current.prosrc_sha256) fail("boundary changed between source and target inspection; nothing changed");
      const after = await boundary.refreshReleaseBoundary(mc, planned);
      console.log(JSON.stringify({ from_commit: source.head, from_prosrc_sha256: current.prosrc_sha256, tree_commit: target.head,
        prosrc_sha256: after.prosrc_sha256, prosrc_exact_for_tree: after.prosrc_exact }));
    } finally {
      await owner.query("SELECT pg_advisory_unlock(961996,1)");
    }
  } else {
    const expect = opt("expect");
    if (expect !== "h2" && expect !== "h3") fail("--expect h2|h3 required");
    const runtimeUrl = process.env.HOOPDB_RUNTIME_URL ?? fail(`HOOPDB_RUNTIME_URL (a ${RUNTIME} login) is required for verify`);
    const migrate = await import(join(target.root, "src/hoopdb/migrate.ts"));
    const sharedDb = await import(join(target.root, "src/shared/db.ts"));
    const b = await boundary.verifyReleaseBoundary(mc);
    const generation: string = await migrate.generation();
    const marker = (await owner.query("SELECT generation, status FROM sessions.__96bulls_role_validation WHERE name='session_directory_search_worker'")).rows;
    if (marker.length !== 1 || marker[0].status !== "pass" || marker[0].generation !== generation)
      fail(`readiness marker is not PASS at this tree's generation ${generation}: ${JSON.stringify(marker)}`);
    // The release's own profile (the same HOOPDB_* environment as its migrate job) and role guard.
    const profile = migrate.migrationProfile(process.env);
    if (profile.runtimeRole !== RUNTIME) fail(`HOOPDB_RUNTIME_ROLE is ${profile.runtimeRole}, not ${RUNTIME}`);
    const guards = await import(join(target.root, "src/hoopdb/migrate-guards.ts"));
    const cfg = { mode: profile.mode, role: profile.runtimeRole,
      ...(profile.runtimeLogin === undefined ? {} : { login: profile.runtimeLogin }),
      ...(profile.workloadRole ? { workload: profile.workloadRole } : {}),
      ...(profile.rdsLayout ? { rdsLayout: profile.rdsLayout } : {}) };
    // Readiness through a GENUINE runtime-role login on the SAME server and database as the owner connection.
    const rt = await connect(runtimeUrl);
    let verdict: unknown;
    const key = 100000 + randomInt(2_000_000_000);
    try {
      const who = (await rt.query("SELECT session_user::text s, current_user::text c")).rows[0];
      if (who.s !== RUNTIME || who.c !== RUNTIME) fail(`HOOPDB_RUNTIME_URL is session_user=${who.s} current_user=${who.c}, not ${RUNTIME}`);
      // Same server and database: the owner holds a session advisory lock on a random key; the runtime connection must
      // see exactly that lock, held by the owner's backend, in its own database.
      const own = (await owner.query("SELECT pg_backend_pid() pid, (SELECT oid FROM pg_database WHERE datname=current_database())::text db, pg_advisory_lock(961996, $1::int) l", [key])).rows[0];
      try {
        const seen = (await rt.query(`SELECT count(*)::int n FROM pg_locks WHERE locktype='advisory' AND granted AND classid=961996 AND objid=$1::oid AND objsubid=2
            AND pid=$2::int AND database=(SELECT oid FROM pg_database WHERE datname=current_database()) AND database::text=$3::text`, [key, own.pid, own.db])).rows[0].n;
        if (seen !== 1) fail("HOOPDB_RUNTIME_URL and HOOPDB_OWNER_URL do not reach the same server and database");
      } finally {
        await owner.query("SELECT pg_advisory_unlock(961996, $1::int)", [key]);
      }
      const expected = { ...(await migrate.expectedSchema()), dbMode: profile.mode };
      const rtc = asMigrationClient(rt);
      verdict = await sharedDb.schemaVerdict(expected, async (work: (tx: unknown) => Promise<unknown>) => {
        await rt.query("BEGIN");
        try { const r = await work(rtc); await rt.query("COMMIT"); return r; }
        catch (e) { await rt.query("ROLLBACK"); throw e; }
      });
    } finally {
      await rt.end();
    }
    if ((verdict as { ok?: boolean }).ok !== true) fail(`readiness verdict for this tree is not ok: ${JSON.stringify(verdict)}`);
    // The complete named surface (relation-qualified) in this direction, the runtime summary ACL with excess grants, and
    // the release tree's own runtime role guard (exact approved grants against the full schema).
    const violations = await releaseSurfaceViolations((text: string, params?: unknown[]) => owner.query(text, params as never), expect, RUNTIME,
      () => guards.runtimeRoleViolations(mc, cfg, { ledger: "sessions.__96bulls_migrations", marker: "sessions.__96bulls_role_validation" }, "post", [], {}));
    if (violations.length) fail(`not the ${expect} release state: ${violations.join("; ")}`);
    console.log(JSON.stringify({ tree_commit: target.head, expect, generation, prosrc_sha256: b.prosrc_sha256, readiness: "ok", surface: expect === "h2" ? "absent" : "complete", acl: expect, runtime_identity: "same_server_database" }));
  }
} finally {
  await owner.end();
}
