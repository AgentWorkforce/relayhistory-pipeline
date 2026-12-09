/**
 * Operator command: the 96bulls 0007 full-H2 rollback as ONE owner transaction (src/hoopdb/rollback-0007.ts): a census
 * guard under the migrator lock, then the 0007 artifact and the three pinned upstream downs, from an EXACT H3 checkout.
 * Runbook: runbooks/hoopdb-0007-summary-cutover-rollback.md.
 *
 *   HOOPDB_OWNER_URL=<migration owner URL, from the environment only>
 *   bun scripts/hoopdb-0007-rollback.ts --tree <canonical H3 worktree root> --expect-commit <full H3 sha>
 *
 * AUTHORITY: before anything else the tool opens a dedicated witness connection W, which must be DIRECT and
 * session-affine (never a pooler: a pooled connection can return its backend to the pool still holding the lock). In ONE
 * statement W takes a session advisory lock on a fresh random key and reports its backend (pid, exact start, unique tag)
 * and cluster identity. W holds the lock until the end. Every later statement (the starting readback, the identity check
 * inside the rollback transaction, every txid_status poll, the final readback) proves IN THE SAME STATEMENT that this
 * exact lock is granted to exactly W's backend on the server answering it. A copied or promoted server, a standby or
 * another cluster never holds it; if W is lost or recycled the lock is gone. Either way the outcome is unknown.
 *
 * The rollback transaction is opened FIRST; inside it, before any rollback statement, the tool sets a unique
 * application_name (SET LOCAL) and verifies its own identity (xid, backend, cluster) and the witness. Without them the
 * transaction is rolled back and nothing else is sent (exit 2). The outcome is never inferred from the transaction's
 * result alone: a FRESH connection waits until that exact TRANSACTION (its xid) is no longer in progress (txid_status,
 * read on the witnessed authority), then in ONE transaction takes the migrator lock and reads the complete named
 * surface, the 4 ledger rows and the marker in ONE witnessed statement (settledReadback). The verdict (reconcileRollback):
 *   exit 0  rolled_back (surface absent, marker pending) or already_rolled_back (absent before and after, nothing changed)
 *   exit 3  refused_unchanged: refused or failed; the surface was COMPLETE before and nothing changed (H3 intact)
 *   exit 5  refused_not_h3: nothing changed, but the surface was already partial (or absent) before: NOT an intact H3
 *   exit 4  unknown: not settled, the readback failed, or any other state; stop and reconcile by hand before recovery
 *   exit 2  usage / checkout / connection-before-start problems (nothing attempted)
 * Never prints a credential.
 */
import { execFileSync } from "node:child_process";
import { randomInt, randomUUID } from "node:crypto";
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

/** Unique tags: the rollback transaction's (SET LOCAL inside it) and the witness connection's (SET on W). */
const TAG = `hoopdb-0007-rollback:${randomUUID()}`;
const WTAG = `hoopdb-0007-witness:${randomUUID()}`;

// The authority witness W: direct connection, random key, lock + own identity in ONE statement; held to the end.
const W = new pg.Client({ connectionString: url });
let witness: { k1: number; k2: number; pid: number; backend_start_us: string; application_name: string; cluster: unknown };
try {
  await W.connect();
  await W.query(`SET application_name = '${WTAG}'`);
  let k1 = randomInt(1, 2 ** 31 - 1);
  while (k1 === 961996) k1 = randomInt(1, 2 ** 31 - 1);
  const k2 = randomInt(1, 2 ** 31 - 1);
  witness = r0007.verifiedWitness((await W.query(r0007.WITNESS_ACQUIRE_SQL, [k1, k2])).rows, k1, k2, WTAG);
} catch (e) {
  await W.end().catch(() => {});
  fail(`cannot establish the authority witness, nothing attempted: ${(e as Error).message}`);
}
const releaseWitness = async () => {
  await W.query("SELECT pg_catalog.pg_advisory_unlock($1::int, $2::int)", [witness.k1, witness.k2]).catch(() => {});
  await W.end().catch(() => {});
};
const stop = async (code: number, out: unknown): Promise<never> => {
  console.log(JSON.stringify(out));
  await releaseWitness();
  process.exit(code);
};

/** A fresh connection: settled on `identity` (if any), witnessed, under the migrator lock, one statement; closed. */
async function readback(identity?: unknown) {
  const c = new pg.Client({ connectionString: url });
  await c.connect();
  try {
    return await r0007.settledReadback((text: string, params?: unknown[]) => c.query(text, params as never), identity, witness);
  } finally {
    await c.end().catch(() => {});
  }
}

const authority = () => ({ pid: witness.pid, backend_start_us: witness.backend_start_us, cluster: witness.cluster });

let before;
try { before = await readback(); } catch (e) {
  await releaseWitness();
  fail(`cannot read the starting state on the witnessed authority, nothing attempted: ${(e as Error).message}`);
}

// The rollback transaction (runRollbackTransaction): opened first; its identity and the witness verified INSIDE it,
// before the census guard and the downs are sent on the same connection, in the same transaction.
const client = new pg.Client({ connectionString: url });
let identity!: { pid: number; backend_start_us: string; application_name: string; xid: string; cluster: unknown };
let error: { code?: string; message?: string } | undefined;
try {
  await client.connect();
  ({ identity, error } = await r0007.runRollbackTransaction((text: string, params?: unknown[]) => client.query(text, params as never), rest, TAG, witness));
} catch (e) {
  await client.end().catch(() => {});
  await releaseWitness();
  fail(`cannot establish the rollback transaction's identity on the witnessed authority, nothing attempted: ${(e as Error).message}`);
}
await client.end().catch(() => {});

let after;
try { after = await readback(identity); } catch (e) {
  // Includes a readback connect failure, an unsettled transaction and a lost/absent witness: unknown, with identities.
  await stop(4, { tree_commit: head, outcome: "unknown", exit: 4, rollback_backend: identity, authority_witness: authority(), error: error ?? null,
    reason: `settled reconciliation readback failed: ${(e as Error).message}; settle that transaction on the authority and reconcile by hand before any recovery step` });
}
const verdict = r0007.reconcileRollback(before, after, error);
await stop(verdict.exit, { tree_commit: head, ...verdict, rollback_backend: identity, authority_witness: authority(), error: error ?? null,
  rollback_txn_status: after.txn ?? null, cluster_before: before!.cluster, cluster_after: after.cluster,
  surface_before: before!.census.state, surface_after: after.census.state, marker_after: after.marker,
  ...(after.census.state === "partial" ? { present: after.census.present, missing: after.census.missing, traces: after.census.traces } : {}) });
