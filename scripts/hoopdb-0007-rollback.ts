/**
 * Operator command: the 96bulls 0007 full-H2 rollback as ONE owner transaction (src/hoopdb/rollback-0007.ts): a census
 * guard under the migrator lock, then the 0007 artifact and the three pinned upstream downs, from an EXACT H3 checkout.
 * Runbook: runbooks/hoopdb-0007-summary-cutover-rollback.md.
 *
 *   HOOPDB_OWNER_URL=<migration owner URL, from the environment only>
 *   bun scripts/hoopdb-0007-rollback.ts --tree <canonical H3 worktree root> --expect-commit <full H3 sha>
 *
 * The rollback transaction is opened FIRST; inside it, before any rollback statement, the tool sets a unique
 * application_name (SET LOCAL) and VERIFIES its own backend identity (pg_stat_activity row: pid, exact start in epoch
 * microseconds, the tag). The identity is therefore that of the very backend running the downs, even behind a
 * transaction pooler; without it the transaction is rolled back and nothing else is sent (exit 2). The outcome is never
 * inferred from the transaction's result alone: after it (success, error or a lost connection) a FRESH connection waits
 * until that exact TRANSACTION (its xid, captured inside it) is no longer in progress (txid_status: committed/aborted,
 * whether or not its backend persists behind a pooler; unobservable = unknown) (settled). Every status read and the
 * readback must prove, in the same statement, that they ran on the rollback transaction's cluster and database (postmaster
 * start instant + database oid, captured in the starting readback and verified inside the rollback transaction before any
 * rollback statement); a mismatch is unknown. Then in ONE
 * transaction takes the migrator lock and reads the complete named surface, the 4 ledger rows and the marker in ONE
 * statement (settledReadback). Every unknown outcome prints the verified identity. The verdict (reconcileRollback):
 *   exit 0  rolled_back (surface absent, marker pending) or already_rolled_back (absent before and after, nothing changed)
 *   exit 3  refused_unchanged: refused or failed; the surface was COMPLETE before and nothing changed (H3 intact)
 *   exit 5  refused_not_h3: nothing changed, but the surface was already partial (or absent) before: NOT an intact H3
 *   exit 4  unknown: not settled, the readback failed, or any other state; stop and reconcile by hand before recovery
 *   exit 2  usage / checkout / connection-before-start problems (nothing attempted)
 * Never prints a credential.
 */
import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { realpathSync } from "node:fs";
import { join } from "node:path";
import pg from "pg";

const args = process.argv.slice(2);
const opt = (name: string) => { const i = args.indexOf(`--${name}`); return i >= 0 ? args[i + 1] : undefined; };
function fail(msg: string, code = 2): never { console.error(`hoopdb-0007-rollback: ${msg}`); process.exit(code); }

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
const rest: string = r0007.rollbackTransactionRest(tree); // after ROLLBACK_BEGIN, through COMMIT

/** A unique tag, SET LOCAL inside the rollback transaction (a connection-string application_name cannot override it). */
const TAG = `hoopdb-0007-rollback:${randomUUID()}`;

/** A fresh connection: settled on `identity` (if any), under the migrator lock, one repeatable-read snapshot; closed. */
async function readback(identity?: unknown) {
  const c = new pg.Client({ connectionString: url });
  await c.connect();
  try {
    return await r0007.settledReadback((text: string, params?: unknown[]) => c.query(text, params as never), identity);
  } finally {
    await c.end().catch(() => {});
  }
}

let before;
try { before = await readback(); } catch (e) { fail(`cannot read the starting state, nothing attempted: ${(e as Error).message}`); }

// The rollback transaction (runRollbackTransaction): opened first; its backend identity set and verified INSIDE it,
// before the census guard and the downs are sent on the same connection, in the same transaction.
const client = new pg.Client({ connectionString: url });
let identity!: { pid: number; backend_start_us: string; application_name: string; xid: string; cluster: unknown };
let error: { code?: string; message?: string } | undefined;
try {
  await client.connect();
  ({ identity, error } = await r0007.runRollbackTransaction((text: string, params?: unknown[]) => client.query(text, params as never), rest, TAG, before.cluster));
} catch (e) {
  await client.end().catch(() => {});
  fail(`cannot establish the rollback transaction's backend identity, nothing attempted: ${(e as Error).message}`);
}
await client.end().catch(() => {});

let after;
try { after = await readback(identity); } catch (e) {
  // Includes a readback connect failure and an unsettled backend: unknown, with the verified rollback backend identity.
  console.log(JSON.stringify({ tree_commit: head, outcome: "unknown", exit: 4, rollback_backend: identity, error: error ?? null,
    reason: `settled reconciliation readback failed: ${(e as Error).message}; settle that backend and reconcile by hand before any recovery step` }));
  process.exit(4);
}
const verdict = r0007.reconcileRollback(before, after, error);
console.log(JSON.stringify({ tree_commit: head, ...verdict, rollback_backend: identity, error: error ?? null,
  rollback_txn_status: after.txn ?? null, cluster_before: before!.cluster, cluster_after: after.cluster, surface_before: before!.census.state, surface_after: after.census.state, marker_after: after.marker,
  ...(after.census.state === "partial" ? { present: after.census.present, missing: after.census.missing, traces: after.census.traces } : {}) }));
process.exit(verdict.exit);
