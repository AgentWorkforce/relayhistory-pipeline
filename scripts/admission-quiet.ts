/**
 * Operator CLI for the admission-quiet proof (src/session-ingest/admission-quiet.ts), run only by the guarded
 * backlog-ops workflow as mode admission-quiet-dry (scripts/backlog-ops.ts, docs/backlog-ops-workflow.md).
 *
 *   stdin (one JSON line from the parent step, never argv, a file or a log):
 *     {"dbUrl": "postgresql://user:password@host:port/db?sslmode=verify-full"}
 *
 *   bun scripts/admission-quiet.ts --dry-run --bucket <Locker bucket> --region <r> --stop-at-ms <epoch ms> \
 *     --quiet-seconds 600 --statement-timeout-ms 45000 --org <org uuid> ...
 *
 * Dry only: there is no --execute. A point-in-time quiet observation, not a fence. SQL 1, LIST 1, the quiet window,
 * SQL 2, LIST 2, SQL 3, LIST 3 (admission-quiet.ts header):
 * each SQL read on its own connection (30 s connect bound) in one REPEATABLE READ READ ONLY transaction (SHOW
 * transaction_read_only checked, always rolled back) with default_transaction_read_only=on; each LIST of every scoped
 * org's admission inbox in the Locker bucket with the dry role's AWS_* session (s3:ListBucket; with a direct-fence attestation on stdin also s3:GetObject of the fence-authority markers and of the upload status objects that can name a pending attempt). Output: one JSON line of counts, booleans and epoch-ms times only (orgs
 * keyed org_1..org_n, never an org id, a key or a URL), exit 0 on pass and 1 on fail, or {"refused": <code>} with exit
 * code 1.
 */
import { readFileSync } from "node:fs";
import pg from "pg";
import { ownerClientConfig } from "../src/shared/owner-pg-config.ts";
import { createS3Store, type ObjectStore } from "../src/shared/vendor.ts";
import { ADMISSION_QUIET_CONNECT_TIMEOUT_MS, admissionQuietClientOptions, admissionQuietInbox, admissionQuietMain } from "../src/session-ingest/admission-quiet.ts";

if (import.meta.main) {
  let stdin = "";
  try { stdin = readFileSync(0, "utf8"); } catch { stdin = ""; }
  let store: ObjectStore | undefined;
  const { line, code } = await admissionQuietMain(process.argv.slice(2), stdin, {
    connect: async (dbUrl) => {
      // Discrete pinned fields only (verified TLS, no PG* env or .pgpass fallback), and read-only by default.
      const base = ownerClientConfig(dbUrl, "96bulls-admission-quiet");
      const client = new pg.Client({ ...base, options: admissionQuietClientOptions(base.options), connectionTimeoutMillis: ADMISSION_QUIET_CONNECT_TIMEOUT_MS });
      client.on("error", () => {});
      await client.connect();
      return {
        query: async (text: string, params?: unknown[]) => ({ rows: (await client.query(text, params)).rows }),
        end: () => client.end(),
      };
    },
    inbox: async (args, org, opts) => {
      if (!store) {
        const accessKeyId = process.env.AWS_ACCESS_KEY_ID, secretAccessKey = process.env.AWS_SECRET_ACCESS_KEY;
        if (!accessKeyId || !secretAccessKey) throw new Error("admission_quiet_aws_credentials");
        store = createS3Store({ bucket: args.bucket, region: args.region,
          credentials: { accessKeyId, secretAccessKey, ...(process.env.AWS_SESSION_TOKEN ? { sessionToken: process.env.AWS_SESSION_TOKEN } : {}) } }) as ObjectStore;
      }
      return admissionQuietInbox(store, org, opts);
    },
  });
  process.stdout.write(line + "\n");
  process.exitCode = code;
}
