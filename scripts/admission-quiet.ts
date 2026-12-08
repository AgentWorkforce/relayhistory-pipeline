/**
 * Operator CLI for the admission-quiet proof (src/session-ingest/admission-quiet.ts), run only by the guarded
 * backlog-ops workflow as mode admission-quiet-dry (scripts/backlog-ops.ts, docs/backlog-ops-workflow.md).
 *
 *   stdin (one JSON line from the parent step, never argv, a file or a log):
 *     {"dbUrl": "postgresql://user:password@host:port/db?sslmode=verify-full"}
 *
 *   bun scripts/admission-quiet.ts --dry-run --stop-at-ms <epoch ms> --quiet-seconds 600 --statement-timeout-ms 120000 --org <org uuid> ...
 *
 * Dry only: there is no --execute. Two reads, each on its own connection in one REPEATABLE READ READ ONLY transaction
 * (SHOW transaction_read_only checked, always rolled back) with default_transaction_read_only=on. It reads no S3 and
 * ignores any AWS_* variable. Output: one JSON line of counts and epoch-ms times only (orgs keyed org_1..org_n, never
 * an org id, a key or a URL), exit 0 on pass and 1 on fail, or {"refused": <code>} with exit code 1.
 */
import { readFileSync } from "node:fs";
import pg from "pg";
import { ownerClientConfig } from "../src/shared/owner-pg-config.ts";
import { admissionQuietClientOptions, admissionQuietMain } from "../src/session-ingest/admission-quiet.ts";

if (import.meta.main) {
  let stdin = "";
  try { stdin = readFileSync(0, "utf8"); } catch { stdin = ""; }
  const { line, code } = await admissionQuietMain(process.argv.slice(2), stdin, {
    connect: async (dbUrl) => {
      // Discrete pinned fields only (verified TLS, no PG* env or .pgpass fallback), and read-only by default.
      const base = ownerClientConfig(dbUrl, "96bulls-admission-quiet");
      const client = new pg.Client({ ...base, options: admissionQuietClientOptions(base.options) });
      client.on("error", () => {});
      await client.connect();
      return {
        query: async (text: string, params?: unknown[]) => ({ rows: (await client.query(text, params)).rows }),
        end: () => client.end(),
      };
    },
  });
  process.stdout.write(line + "\n");
  process.exitCode = code;
}
