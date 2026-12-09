/**
 * Operator command: the 96bulls 0007 full-H2 rollback as ONE owner transaction (src/hoopdb/rollback-0007.ts): the 0007
 * artifact and the three pinned upstream downs, from an EXACT H3 checkout. Runbook: runbooks/hoopdb-0007-summary-cutover-rollback.md.
 *
 *   HOOPDB_OWNER_URL=<migration owner URL, from the environment only>
 *   bun scripts/hoopdb-0007-rollback.ts --tree <canonical H3 worktree root> --expect-commit <full H3 sha>
 *
 * Exit 0: rolled back, or already rolled back (no 0007 row, none of the three upstream rows, no 0007 object). Exit 3: a
 * guard refused or a step failed; the single transaction rolled back, so nothing changed. Never prints a credential.
 */
import { execFileSync } from "node:child_process";
import { realpathSync } from "node:fs";
import { join } from "node:path";
import pg from "pg";

const args = process.argv.slice(2);
const opt = (name: string) => { const i = args.indexOf(`--${name}`); return i >= 0 ? args[i + 1] : undefined; };
const fail = (msg: string, code = 2): never => { console.error(`hoopdb-0007-rollback: ${msg}`); process.exit(code); };

const treeArg = opt("tree") ?? fail("--tree required");
const expectCommit = opt("expect-commit") ?? fail("--expect-commit required");
if (!/^[0-9a-f]{40}$/.test(expectCommit)) fail("--expect-commit must be a full 40-hex sha");
const tree = realpathSync(treeArg);
const top = realpathSync(execFileSync("git", ["-C", tree, "rev-parse", "--show-toplevel"], { encoding: "utf8" }).trim());
if (top !== tree) fail(`--tree must be the worktree root (got ${tree}, root ${top})`);
const head = execFileSync("git", ["-C", tree, "rev-parse", "HEAD"], { encoding: "utf8" }).trim();
if (head !== expectCommit) fail(`tree HEAD ${head} is not the expected pin ${expectCommit}`);
if (execFileSync("git", ["-C", tree, "status", "--porcelain", "--untracked-files=no"], { encoding: "utf8" }).trim() !== "")
  fail("tree checkout has tracked modifications");
const url = process.env.HOOPDB_OWNER_URL ?? fail("HOOPDB_OWNER_URL is required (environment only)");

const { combinedRollbackSql } = await import(join(tree, "src/hoopdb/rollback-0007.ts"));
const sql: string = combinedRollbackSql(tree);

const client = new pg.Client({ connectionString: url });
await client.connect();
try {
  const rows = (await client.query(`SELECT name FROM sessions.__96bulls_migrations WHERE name = ANY($1)`, [[
    "96bulls:0007_summary_erase_cutover.sql", "upstream:20261208030000_operator_erase_unverified_receipts.sql",
    "upstream:20261208012000_work_group_evidence_bootstrap_activation.sql", "upstream:20261208011000_work_group_evidence_catch_up.sql"]])).rows;
  const view = (await client.query("SELECT to_regclass('sessions.session_summaries_runtime') IS NOT NULL v")).rows[0].v as boolean;
  if (rows.length === 0 && !view) {
    console.log(JSON.stringify({ tree_commit: head, outcome: "already_rolled_back" }));
  } else {
    try {
      await client.query(sql);
      console.log(JSON.stringify({ tree_commit: head, outcome: "rolled_back", steps: 4, marker: "pending" }));
    } catch (error) {
      await client.query("ROLLBACK").catch(() => {});
      const e = error as { code?: string; message?: string };
      fail(`refused or failed, nothing changed (single transaction): ${e.code ?? "error"} ${e.message ?? ""}`, 3);
    }
  }
} finally {
  await client.end();
}
