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
 * verify (no writes): the tree's exact reviewed boundary (verifyReleaseBoundary, owner connection); marker PASS at the
 *   tree's generation; readiness for the tree's expected schema through a GENUINE runtime-role connection (schemaVerdict);
 *   the named H3 ledger rows and objects ABSENT (h2) or PRESENT (h3); and the runtime role's full summary ACL
 *   (h2: SELECT/INSERT/UPDATE/DELETE on sessions.session_summaries, no runtime view, no 0007 function;
 *    h3: nothing on the table, SELECT on the view, EXECUTE on the three 0007 functions).
 * Never prints a credential. Exit 0 only on success.
 */
import { execFileSync } from "node:child_process";
import { realpathSync } from "node:fs";
import { join } from "node:path";
import pg from "pg";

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
    // Readiness through a genuine runtime-role connection (no SET ROLE from the owner).
    const rt = await connect(runtimeUrl);
    let verdict: unknown;
    try {
      const who = (await rt.query("SELECT current_user u")).rows[0].u;
      if (who !== RUNTIME) fail(`HOOPDB_RUNTIME_URL logs in as ${who}, not ${RUNTIME}`);
      const expected = { ...(await migrate.expectedSchema()), dbMode: "supabase" };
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
    // The named H3 surface: ledger rows and objects.
    const h3Rows = ["96bulls:0007_summary_erase_cutover.sql", "upstream:20261208030000_operator_erase_unverified_receipts.sql",
      "upstream:20261208012000_work_group_evidence_bootstrap_activation.sql", "upstream:20261208011000_work_group_evidence_catch_up.sql"];
    const ledgered = (await owner.query("SELECT name FROM sessions.__96bulls_migrations WHERE name = ANY($1)", [h3Rows])).rows.length;
    const objects = (await owner.query(`SELECT
        (to_regclass('sessions.session_summaries_runtime') IS NOT NULL)::int
      + (to_regprocedure('sessions.summary_write_fenced_v1(text,text,text,text[])') IS NOT NULL)::int
      + (to_regprocedure('sessions.summary_publish_v1(jsonb)') IS NOT NULL)::int
      + (to_regprocedure('sessions.summary_stamp_turns_v1(text,text,text,text,text,text,bigint,integer)') IS NOT NULL)::int
      + (to_regprocedure('sessions.summary_erase_statement_gate()') IS NOT NULL)::int
      + (to_regclass('sessions.work_group_evidence_catch_up_health') IS NOT NULL)::int
      + (to_regclass('sessions.work_group_evidence_catch_up_cursor') IS NOT NULL)::int
      + (to_regclass('sessions.operator_erase_install_mode') IS NOT NULL)::int
      + (to_regclass('sessions.session_erasure_sweeps') IS NOT NULL)::int
      + (to_regclass('sessions.session_erasure_sweep_outcomes') IS NOT NULL)::int AS n`)).rows[0].n as number;
    if (expect === "h2" ? ledgered !== 0 || objects !== 0 : ledgered !== 4 || objects !== 10)
      fail(`H3 surface does not match ${expect}: ledger rows ${ledgered}/4, objects ${objects}/10`);
    // The runtime role's full summary ACL.
    const q = async (sql: string, params: unknown[]) => (await owner.query(sql, params)).rows[0].ok as boolean;
    const table = await Promise.all(["SELECT", "INSERT", "UPDATE", "DELETE"].map((p) =>
      q("SELECT has_table_privilege($1, 'sessions.session_summaries', $2) ok", [RUNTIME, p])));
    let aclOk: boolean;
    if (expect === "h2") {
      aclOk = table.every(Boolean);
    } else {
      const view = await q("SELECT has_table_privilege($1, 'sessions.session_summaries_runtime', 'SELECT') ok", [RUNTIME]);
      const fns = await Promise.all(["sessions.summary_write_fenced_v1(text,text,text,text[])", "sessions.summary_publish_v1(jsonb)",
        "sessions.summary_stamp_turns_v1(text,text,text,text,text,text,bigint,integer)"].map((f) =>
        q("SELECT has_function_privilege($1, $2, 'EXECUTE') ok", [RUNTIME, f])));
      aclOk = table.every((x) => !x) && view && fns.every(Boolean);
    }
    if (!aclOk) fail(`runtime summary ACL is not the ${expect} shape: table=${JSON.stringify(table)}`);
    console.log(JSON.stringify({ tree_commit: target.head, expect, generation, prosrc_sha256: b.prosrc_sha256, readiness: "ok", ledger_rows: ledgered, objects, acl: expect }));
  }
} finally {
  await owner.end();
}
