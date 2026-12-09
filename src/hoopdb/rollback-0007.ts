/**
 * The 96bulls 0007 full-H2 rollback as ONE owner transaction (lander HOLD 256137968251351040: no partial state between
 * the destructive steps). The four reviewed files, in order, each with its own guards and RESTRICT drops:
 *   the 0007 operator artifact, then the upstream downs 20261208030000, 20261208012000 and 20261208011000.
 * Each file is a complete transaction on its own (outer `BEGIN ISOLATION LEVEL READ COMMITTED;` ... `COMMIT;`). This module
 * verifies every file's exact bytes (pinned sha256), strips exactly those two outer lines, and wraps the four bodies in a
 * single transaction, so any refusal, lock timeout or late failure (e.g. 2BP01 from an unexpected dependent) rolls back
 * all four, 0007 included. Nothing else in the files changes. Used by scripts/hoopdb-0007-rollback.ts and the tests.
 */
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { join } from "node:path";

export const ROLLBACK_0007_FILES: readonly { path: string; sha256: string }[] = [
  { path: "supabase/operations/hoopdb_0007_summary_erase_cutover_rollback.sql", sha256: "3a2264bd531a52652bd7e37a5fd4c0b1cd8898321f509b54c3e9bd6c6e7714ea" },
  { path: "supabase/rollbacks/20261208030000_operator_erase_unverified_receipts.down.sql", sha256: "6f397da35c225cef7d7bc1183e82f994d669778b10e3755076e5268dd2361135" },
  { path: "supabase/rollbacks/20261208012000_work_group_evidence_bootstrap_activation.down.sql", sha256: "8dcb7d09bd8fe06a6ce3a6cbccceadddfbb09eb1ecc5cf5bfda9a5da5c4a9df4" },
  { path: "supabase/rollbacks/20261208011000_work_group_evidence_catch_up.down.sql", sha256: "2d7784a51748651bcf14a12a14441233a4fac9df48b46511ab9d510d64562189" },
];

const OUTER_BEGIN = "BEGIN ISOLATION LEVEL READ COMMITTED;";
const OUTER_COMMIT = "COMMIT;";

/** One file's body: its exact bytes verified, exactly one outer BEGIN line and one final COMMIT line removed. */
export function rollbackBody(text: string, path: string, sha256: string): string {
  const got = createHash("sha256").update(text).digest("hex");
  if (got !== sha256) throw new Error(`0007 rollback: ${path} is not the reviewed file (sha256 ${got}, expected ${sha256})`);
  const lines = text.split("\n");
  const begins = lines.flatMap((l, i) => (l === OUTER_BEGIN ? [i] : []));
  const commits = lines.flatMap((l, i) => (l === OUTER_COMMIT ? [i] : []));
  const lastContent = lines.map((l) => l.trim()).reduce((last, l, i) => (l !== "" ? i : last), -1);
  if (begins.length !== 1 || commits.length !== 1 || commits[0] !== lastContent || begins[0]! > commits[0]!)
    throw new Error(`0007 rollback: ${path} does not have exactly one outer transaction to unwrap`);
  return lines.filter((_, i) => i !== begins[0] && i !== commits[0]).join("\n");
}

/** The single owner transaction: the four verified bodies in order. */
export function combinedRollbackSql(root: string): string {
  const bodies = ROLLBACK_0007_FILES.map((f) => `-- ${f.path}\n${rollbackBody(readFileSync(join(root, f.path), "utf8"), f.path, f.sha256)}`);
  return `${OUTER_BEGIN}\n${bodies.join("\n")}\n${OUTER_COMMIT}\n`;
}
