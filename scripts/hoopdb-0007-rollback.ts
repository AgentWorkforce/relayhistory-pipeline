/**
 * Operator command: the 96bulls 0007 full-H2 rollback as ONE owner transaction (src/hoopdb/rollback-0007.ts): a census
 * guard under the migrator lock, then the 0007 artifact and the three pinned upstream downs, from an EXACT H3 checkout.
 * Runbook: runbooks/hoopdb-0007-summary-cutover-rollback.md.
 *
 *   HOOPDB_OWNER_URL=<migration owner URL, from the environment only>
 *   bun scripts/hoopdb-0007-rollback.ts --tree <canonical H3 worktree root> --expect-commit <full H3 sha>
 *
 * The outcome is never inferred from the transaction's result alone: after it (success, error or a lost connection) a
 * FRESH read-only connection reads the complete named surface, the 4 ledger rows and the marker, and the verdict comes
 * from that readback (reconcileRollback):
 *   exit 0  rolled_back (surface absent, marker pending) or already_rolled_back (surface absent, nothing changed)
 *   exit 3  refused_unchanged: refused or failed, and the readback equals the one taken before (nothing changed)
 *   exit 4  unknown: the readback failed or shows any other state; stop and reconcile by hand before any recovery step
 *   exit 2  usage / checkout / connection-before-start problems (nothing attempted)
 * Never prints a credential.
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

const r0007 = await import(join(tree, "src/hoopdb/rollback-0007.ts"));
const sql: string = r0007.combinedRollbackSql(tree);

/** A fresh connection, one READ ONLY transaction, the readback, closed. */
async function readback() {
  const c = new pg.Client({ connectionString: url });
  await c.connect();
  try {
    await c.query("BEGIN READ ONLY");
    const state = await r0007.readRollbackState((text: string, params?: unknown[]) => c.query(text, params as never));
    await c.query("COMMIT");
    return state;
  } finally {
    await c.end().catch(() => {});
  }
}

let before;
try { before = await readback(); } catch (e) { fail(`cannot read the starting state, nothing attempted: ${(e as Error).message}`); }

let error: { code?: string; message?: string } | undefined;
const client = new pg.Client({ connectionString: url });
try {
  await client.connect();
  await client.query(sql);
} catch (e) {
  error = { code: (e as { code?: string }).code, message: (e as Error).message };
  await client.query("ROLLBACK").catch(() => {});
} finally {
  await client.end().catch(() => {});
}

let after;
try { after = await readback(); } catch (e) {
  console.log(JSON.stringify({ tree_commit: head, outcome: "unknown", error: error ?? null,
    reason: `reconciliation readback failed: ${(e as Error).message}; reconcile by hand before any recovery step` }));
  process.exit(4);
}
const verdict = r0007.reconcileRollback(before, after, error);
console.log(JSON.stringify({ tree_commit: head, ...verdict, error: error ?? null,
  surface_before: before!.census.state, surface_after: after.census.state, marker_after: after.marker,
  ...(after.census.state === "partial" ? { present: after.census.present, missing: after.census.missing } : {}) }));
process.exit(verdict.exit);
