/**
 * The per-org fence-authority marker without the W2 hold (src/session-ingest/fence-authority-marker.ts): the
 * backlog-ops workflow's `marker-dry` and `marker-execute` (src/session-ingest/backlog-ops.ts). Not for a laptop:
 * production runs only through that workflow, which checks the bound FULL and catch-up receipts before any credential.
 *
 *   bun scripts/fence-authority-marker.ts --dry-run --bucket <name> --region <r> --catchup-created-ms <ms> --org <orgId>
 *   bun scripts/fence-authority-marker.ts --execute --kms-key-arn <arn> --attest worker_http_admission_off,control_mirror_on
 *       --bucket <name> --region <r> --catchup-created-ms <ms> --org <orgId>
 *   stdin (one JSON line): {"dbUrl": "...", "marker": {"fingerprint": {...}, "revisionsWritten": n, "rearm": {...}}}
 *
 * One to 64 distinct --org flags. Use --empty-ledger in place of --catchup-created-ms to prove an empty ledger. The stores are the backfill's and the drain's (ledger-tool-store.ts): the
 * Locker bucket (SSE-KMS on --execute; the marker lives there) and, with INGEST_LEDGER_BUCKET, the relocated ledger
 * routed under it (the revision shards the verify reads). The ledger-home fork guard runs first, before any read, and
 * on --execute again right before the marker PUT, as the library's preWrite (awaited before its final deadline and
 * receipt-age check, so the guard's reads cannot outrun either bound; the PUT then goes straight to the store): a
 * refusal there, a transient `ledger_home_unavailable` included, fails the run with its code and writes nothing. The
 * database is the pinned owner login, read-only by default (default_transaction_read_only=on) and read only inside a
 * READ ONLY transaction. AWS_* credentials from the environment only. One JSON summary line on stdout, counts and
 * closed codes only; the exit code is 0 only when markerRunPassed.
 */
import { readFileSync } from "node:fs";
import pg from "pg";
import type { createS3Store } from "../src/shared/vendor.ts";
import { assertLedgerHomeGuardValid } from "../src/session-ingest/ledger-store.ts";
import { assertToolLedgerHome, toolLedgerBucket, toolStores } from "../src/session-ingest/ledger-tool-store.ts";
import { ownerClientConfig } from "../src/shared/owner-pg-config.ts";
import type { BackfillSql } from "../src/session-ingest/upload-fence-backfill.ts";
import { BACKLOG_OPS_MAX_ORGS, backlogOpsScope } from "../src/session-ingest/backlog-ops.ts";
import { MARKER_ATTEST_CLAUSE, MarkerRunRefusal, markerRunPassed, runFenceAuthorityMarker, type EmptyMarkerEvidence, type MarkerEvidence, type MarkerRunOptions, type MarkerSummary } from "../src/session-ingest/fence-authority-marker.ts";
import type { RearmPassExpectation } from "../src/session-ingest/rearm-sweeper-receipt.ts";

export const MARKER_KEY_ROOT = "96bulls";
const BUCKET = /^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$/u;
const REGION = /^[a-z]{2}(-gov)?-[a-z]+-[0-9]$/u;
const ORG = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/u;
const KMS = /^arn:aws:kms:[a-z0-9-]+:[0-9]{12}:key\/[A-Za-z0-9-]+$/u;

export interface MarkerArgs {
  mode: "dry_run" | "execute"; bucket: string; region: string; orgs: string[]; kmsKeyArn?: string; attested: string[]; catchupCreatedMs: number | null;
}

/** Strict argv: unknown flags, repeats (other than --org) and any missing or malformed value refuse. */
export function parseMarkerArgs(argv: string[]): MarkerArgs {
  const orgs: string[] = [];
  const one = new Map<string, string>();
  const bools = new Set<string>();
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i]!;
    if (a === "--dry-run" || a === "--execute" || a === "--empty-ledger") {
      if (bools.has(a)) throw new Error(`${a} given twice`);
      bools.add(a);
      continue;
    }
    if (!["--bucket", "--region", "--org", "--kms-key-arn", "--attest", "--attest-scope", "--catchup-created-ms"].includes(a))
      throw new Error("unknown marker argument");
    const v = argv[++i];
    if (v === undefined || v.startsWith("--")) throw new Error(`${a} needs a value`);
    if (a === "--org") orgs.push(v);
    else if (one.has(a)) throw new Error(`${a} given twice`);
    else one.set(a, v);
  }
  if (bools.has("--dry-run") === bools.has("--execute")) throw new Error("exactly one of --dry-run / --execute is required");
  const mode = bools.has("--execute") ? "execute" : "dry_run";
  const bucket = one.get("--bucket") ?? "", region = one.get("--region") ?? "", created = one.get("--catchup-created-ms") ?? "";
  if (!BUCKET.test(bucket) || bucket.includes("..")) throw new Error("--bucket must be a plain S3 bucket name");
  if (!REGION.test(region)) throw new Error("--region must be an AWS region name like us-east-1");
  if (orgs.length === 0 || orgs.length > BACKLOG_OPS_MAX_ORGS || !orgs.every((o) => ORG.test(o)) || new Set(orgs).size !== orgs.length)
    throw new Error("--org: one to 64 distinct lowercase org UUIDs");
  const empty = bools.has("--empty-ledger");
  if (empty ? created !== "" : !/^[1-9][0-9]{0,15}$/u.test(created) || !Number.isSafeInteger(Number(created)))
    throw new Error("choose --empty-ledger or --catchup-created-ms with an epoch ms");
  const kmsKeyArn = one.get("--kms-key-arn"), attest = one.get("--attest"), attestScope = one.get("--attest-scope");
  if (mode === "execute") {
    if (!kmsKeyArn || !KMS.test(kmsKeyArn)) throw new Error("--execute needs --kms-key-arn");
    if (attest !== MARKER_ATTEST_CLAUSE) throw new Error(`--execute needs --attest ${MARKER_ATTEST_CLAUSE}`);
    const scope = backlogOpsScope({ BACKLOG_OPS_ORGS: orgs.join(",") });
    if ((empty || orgs.length !== 1 || attestScope !== undefined) && attestScope !== scope.id)
      throw new Error("--attest-scope must match the org set");
  } else if (kmsKeyArn !== undefined || attest !== undefined || attestScope !== undefined) throw new Error("marker attestation and KMS flags are execute only");
  return { mode, bucket, region, orgs, ...(kmsKeyArn ? { kmsKeyArn } : {}), attested: attest ? attest.split(",") : [], catchupCreatedMs: empty ? null : Number(created) };
}

/** The stdin `marker` object (scripts/backlog-ops.ts MarkerStdin), shape-checked; the library re-checks the values. */
export function parseMarkerStdin(v: unknown, catchupCreatedMs: number): MarkerEvidence;
export function parseMarkerStdin(v: unknown, catchupCreatedMs: number | null): MarkerEvidence | EmptyMarkerEvidence;
export function parseMarkerStdin(v: unknown, catchupCreatedMs: number | null): MarkerEvidence | EmptyMarkerEvidence {
  const o = v as Record<string, any> | null;
  const r = o?.rearm as Record<string, any> | undefined;
  if (!o || typeof o !== "object" || !r || typeof r !== "object" || !Number.isSafeInteger(r.maxAgeMs) ||
      (catchupCreatedMs === null ? Object.keys(o).length !== 1 :
        Object.keys(o).length !== 3 || typeof o.fingerprint !== "object" || typeof o.revisionsWritten !== "number"))
    throw new Error("marker_stdin_invalid");
  const rearm: RearmPassExpectation = { orgs: r.orgs, bucket: r.bucket, ledgerBucket: r.ledgerBucket, writer: { namespace: r.namespace, cronJobName: r.cronJobName },
    revisions: { imageDigests: r.imageDigests } };
  if (catchupCreatedMs === null) return { emptyLedger: true, rearm, rearmMaxAgeMs: r.maxAgeMs };
  return { fingerprint: o.fingerprint, revisionsWritten: o.revisionsWritten, catchupCreatedMs, rearm, rearmMaxAgeMs: r.maxAgeMs };
}

/** Everything after the arguments: the stores, the fork guard before any read, then the run. */
export async function runMarkerTool(args: MarkerArgs, deps: {
  env: Record<string, string | undefined>;
  credentials: Parameters<typeof createS3Store>[0]["credentials"];
  sql: BackfillSql;
  evidence: MarkerEvidence | EmptyMarkerEvidence;
  create?: (config: Parameters<typeof createS3Store>[0]) => unknown;
  now?: () => number;
  /** Tests only: the sweeper check (default rearm-sweeper-receipt.ts freshSweeperPass). */
  sweeperPass?: MarkerRunOptions["sweeperPass"];
}): Promise<MarkerSummary> {
  if (args.catchupCreatedMs === null ? deps.evidence.emptyLedger !== true :
      deps.evidence.emptyLedger === true || deps.evidence.catchupCreatedMs !== args.catchupCreatedMs)
    throw new MarkerRunRefusal("marker_evidence");
  const stores = toolStores({
    env: deps.env, bucket: args.bucket, region: args.region, keyRoot: MARKER_KEY_ROOT, credentials: deps.credentials,
    ...(args.mode === "execute" ? { kmsKeyArn: args.kmsKeyArn! } : {}),
    ...(deps.create ? { create: deps.create } : {}),
    ledgerBucket: toolLedgerBucket(deps.env, args),
  });
  await assertToolLedgerHome(stores, MARKER_KEY_ROOT, args.bucket, deps.env);
  // Execute: the ledger-home fork guard runs again right before the marker PUT, however long the proof took, as the
  // library's preWrite: it is awaited BEFORE the final deadline / receipt-age check, so its reads cannot carry the clock
  // past either bound unnoticed, and the PUT itself goes straight to the store with nothing awaited in between. Any
  // refusal (a transient ledger_home_unavailable included) aborts the run with the guard's own code; nothing is written.
  const preWrite = args.mode === "execute" ? () => assertToolLedgerHome(stores, MARKER_KEY_ROOT, args.bucket, deps.env) : undefined;
  const summary = await runFenceAuthorityMarker({ store: stores.store, keyRoot: MARKER_KEY_ROOT, orgs: args.orgs, execute: args.mode === "execute",
    attested: args.attested, sql: deps.sql, evidence: deps.evidence, ...(deps.now ? { now: deps.now } : {}),
    ...(deps.sweeperPass ? { sweeperPass: deps.sweeperPass } : {}), ...(preWrite ? { preWrite } : {}) });
  return summary;
}

if (import.meta.main) {
  let args: MarkerArgs;
  try {
    args = parseMarkerArgs(process.argv.slice(2));
  } catch (error) {
    console.error(`${(error as Error).message}\nusage: (--dry-run | --execute --kms-key-arn <arn> --attest ${MARKER_ATTEST_CLAUSE} --attest-scope <scope>) --bucket <name> --region <r> (--catchup-created-ms <ms> | --empty-ledger) --org <orgId> [--org <orgId> ...]; {"dbUrl": …, "marker": …} on stdin; AWS_* credentials in the environment`);
    process.exit(2);
  }
  let client: pg.Client | undefined;
  try {
    const accessKeyId = process.env.AWS_ACCESS_KEY_ID, secretAccessKey = process.env.AWS_SECRET_ACCESS_KEY;
    if (!accessKeyId || !secretAccessKey) throw new Error("aws_credentials_required");
    assertLedgerHomeGuardValid();
    const line = readFileSync(0, "utf8").split("\n")[0] ?? "";
    if (line.length > 64 * 1024) throw new Error("stdin_too_large");
    let parsed: unknown;
    try { parsed = JSON.parse(line); } catch { throw new Error("stdin_invalid"); }
    const p = parsed as { dbUrl?: unknown; marker?: unknown } | null;
    let dbUrl = p?.dbUrl;
    if (typeof dbUrl !== "string" || !dbUrl || Object.keys(p as object).length !== 2) throw new Error("db_url_required");
    const evidence = parseMarkerStdin(p!.marker, args.catchupCreatedMs);
    // Discrete pinned fields only (verified TLS, no PG* env or .pgpass fallback), and read-only by default.
    const base = ownerClientConfig(dbUrl, "96bulls-fence-authority-marker");
    client = new pg.Client({ ...base, options: `${base.options ?? ""} -c default_transaction_read_only=on`.trim() });
    dbUrl = "";
    client.on("error", () => {});
    await client.connect();
    const db = client;
    const summary = await runMarkerTool(args, {
      env: process.env, evidence,
      sql: { query: async (text, params) => ({ rows: (await db.query(text, params)).rows }) },
      credentials: { accessKeyId, secretAccessKey, ...(process.env.AWS_SESSION_TOKEN ? { sessionToken: process.env.AWS_SESSION_TOKEN } : {}) },
    });
    process.stdout.write(JSON.stringify(summary) + "\n");
    process.exitCode = markerRunPassed(summary) ? 0 : 1;
  } catch (error) {
    // A closed reason only: an S3 or database error message can carry a key or a host.
    const m = error instanceof MarkerRunRefusal ? error.code : (error as { code?: unknown })?.code ?? (error as Error)?.message;
    process.stdout.write(JSON.stringify({ refused: typeof m === "string" && /^[a-z][a-z0-9_]{0,63}$/u.test(m) ? m : "internal_error" }) + "\n");
    process.exitCode = 1;
  } finally {
    await client?.end().catch(() => {});
  }
}
