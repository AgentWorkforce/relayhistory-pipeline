/**
 * Operator command for the hosted function boundary during the 96bulls 0007 full-H2 rollback (and its abandon/return to
 * H3): runbooks/hoopdb-0007-summary-cutover-rollback.md. It runs the reviewed boundary code of an EXACT pinned tree
 * checkout (the H2 release's or the H3 release's), never this tree's, so the boundary written is that release's.
 *
 *   HOOPDB_OWNER_URL=<migration owner URL, from the environment only>
 *   bun scripts/hoopdb-release-boundary.ts inspect --tree <checkout> --expect-commit <full sha>
 *   bun scripts/hoopdb-release-boundary.ts refresh --tree <checkout> --expect-commit <full sha> --from-prosrc-sha256 <64 hex>
 *   bun scripts/hoopdb-release-boundary.ts verify  --tree <checkout> --expect-commit <full sha> --expect-acl h2|h3
 *
 * refresh: under the migrator lock (961996,1), the CURRENT boundary must be the expected source (--from-prosrc-sha256:
 * the body being replaced, e.g. H3's when restoring H2), then the tree's reviewed wrapper replaces it (refreshReleaseBoundary).
 * verify: the tree's exact reviewed boundary (verifyReleaseBoundary), readiness for the tree's expected schema as the
 * runtime role (schemaVerdict), marker PASS at the tree's generation, and the runtime role's session_summaries ACL
 * (h2: SELECT/INSERT/UPDATE/DELETE on the table, no runtime view; h3: nothing on the table, SELECT on the view).
 * Never prints a credential. Exit 0 only on success.
 */
import { execFileSync } from "node:child_process";
import { join, resolve } from "node:path";
import pg from "pg";

const RUNTIME = "bulls96_runtime";
const args = process.argv.slice(2);
const mode = args[0];
const opt = (name: string) => { const i = args.indexOf(`--${name}`); return i > 0 ? args[i + 1] : undefined; };
const fail = (msg: string): never => { console.error(`hoopdb-release-boundary: ${msg}`); process.exit(2); };

if (!["inspect", "refresh", "verify"].includes(mode ?? "")) fail("usage: inspect|refresh|verify --tree <checkout> --expect-commit <sha> [...]");
const tree = resolve(opt("tree") ?? fail("--tree required"));
const expectCommit = opt("expect-commit") ?? fail("--expect-commit required");
if (!/^[0-9a-f]{40}$/.test(expectCommit)) fail("--expect-commit must be a full 40-hex sha");
const head = execFileSync("git", ["-C", tree, "rev-parse", "HEAD"], { encoding: "utf8" }).trim();
if (head !== expectCommit) fail(`tree HEAD ${head} is not the expected pin ${expectCommit}`);
if (execFileSync("git", ["-C", tree, "status", "--porcelain", "--untracked-files=no"], { encoding: "utf8" }).trim() !== "")
  fail("tree checkout has tracked modifications");
const url = process.env.HOOPDB_OWNER_URL ?? fail("HOOPDB_OWNER_URL is required (environment only)");

const boundary = await import(join(tree, "src/hoopdb/schema-release-boundary.ts"));
const migrate = await import(join(tree, "src/hoopdb/migrate.ts"));
const sharedDb = await import(join(tree, "src/shared/db.ts"));

const client = new pg.Client({ connectionString: url });
await client.connect();
const mc = { query: async (text: string, params?: unknown[]) => ({ rows: (await client.query(text, params as never)).rows }) };
try {
  if (mode === "inspect") {
    const b = await boundary.inspectReleaseBoundary(mc);
    console.log(JSON.stringify({ tree_commit: head, prosrc_sha256: b.prosrc_sha256, verified: b.verified, prosrc_exact: b.prosrc_exact }));
  } else if (mode === "refresh") {
    const from = opt("from-prosrc-sha256") ?? fail("--from-prosrc-sha256 required (the boundary body being replaced)");
    if (!/^[0-9a-f]{64}$/.test(from)) fail("--from-prosrc-sha256 must be 64 hex");
    await client.query("SELECT pg_advisory_lock(961996,1)");
    try {
      const planned = await boundary.inspectReleaseBoundary(mc);
      if (planned.prosrc_sha256 !== from) fail(`current boundary ${planned.prosrc_sha256} is not the expected source ${from}; nothing changed`);
      const after = await boundary.refreshReleaseBoundary(mc, planned);
      console.log(JSON.stringify({ tree_commit: head, from_prosrc_sha256: from, prosrc_sha256: after.prosrc_sha256, prosrc_exact: after.prosrc_exact }));
    } finally {
      await client.query("SELECT pg_advisory_unlock(961996,1)");
    }
  } else {
    const acl = opt("expect-acl");
    if (acl !== "h2" && acl !== "h3") fail("--expect-acl h2|h3 required");
    const b = await boundary.verifyReleaseBoundary(mc);
    const generation: string = await migrate.generation();
    const marker = (await client.query("SELECT generation, status FROM sessions.__96bulls_role_validation WHERE name='session_directory_search_worker'")).rows;
    if (marker.length !== 1 || marker[0].status !== "pass" || marker[0].generation !== generation)
      fail(`readiness marker is not PASS at this tree's generation ${generation}: ${JSON.stringify(marker)}`);
    const expected = { ...(await migrate.expectedSchema()), dbMode: "supabase" };
    await client.query(`SET ROLE ${RUNTIME}`);
    let verdict: unknown;
    try {
      verdict = await sharedDb.schemaVerdict(expected, async (work: (tx: unknown) => Promise<unknown>) => {
        await client.query("BEGIN");
        try { const r = await work(mc); await client.query("COMMIT"); return r; }
        catch (e) { await client.query("ROLLBACK"); throw e; }
      });
    } finally {
      await client.query("RESET ROLE");
    }
    if ((verdict as { ok?: boolean }).ok !== true) fail(`readiness verdict for this tree is not ok: ${JSON.stringify(verdict)}`);
    const priv = async (rel: string, p: string) =>
      (await client.query("SELECT to_regclass($1) IS NOT NULL AND has_table_privilege($2, $1, $3) ok", [rel, RUNTIME, p])).rows[0].ok as boolean;
    const view = (await client.query("SELECT to_regclass('sessions.session_summaries_runtime') IS NOT NULL v")).rows[0].v as boolean;
    const table = await Promise.all(["SELECT", "INSERT", "UPDATE", "DELETE"].map((p) => priv("sessions.session_summaries", p)));
    const ok = acl === "h2" ? table.every(Boolean) && !view : table.every((x) => !x) && view && await priv("sessions.session_summaries_runtime", "SELECT");
    if (!ok) fail(`runtime session_summaries ACL is not the ${acl} shape: table=${JSON.stringify(table)} view=${view}`);
    console.log(JSON.stringify({ tree_commit: head, generation, prosrc_sha256: b.prosrc_sha256, readiness: "ok", acl }));
  }
} finally {
  await client.end();
}
