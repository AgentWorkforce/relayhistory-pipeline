/**
 * The per-org fence-authority marker without the W2 hold (src/session-ingest/fence-authority-marker.ts): the
 * backlog-ops workflow's `marker-dry` and `marker-execute` (src/session-ingest/backlog-ops.ts). Not for a laptop:
 * production runs only through that workflow, which checks the bound FULL and catch-up receipts before any credential.
 *
 *   bun scripts/fence-authority-marker.ts --dry-run --bucket <name> --region <r> --org <orgId> [--org ...]
 *   bun scripts/fence-authority-marker.ts --execute --kms-key-arn <arn> --bucket <name> --region <r> --org <orgId> ...
 *       --attest worker_http_admission_off,control_mirror_on,rearm_sweeper_live
 *
 * At least one --org (never every org). The stores are the backfill's and the drain's (ledger-tool-store.ts): the
 * Locker bucket (SSE-KMS on --execute; the marker lives there) and, with INGEST_LEDGER_BUCKET, the relocated ledger
 * routed under it (the revision shards the verify reads). The ledger-home fork guard runs first, before any read.
 * AWS_* credentials from the environment only. One JSON summary line on stdout, counts and closed codes only; the
 * exit code is 0 only when markerRunPassed.
 */
import type { createS3Store } from "../src/shared/vendor.ts";
import { assertLedgerHomeGuardValid } from "../src/session-ingest/ledger-store.ts";
import { assertToolLedgerHome, toolLedgerBucket, toolStores } from "../src/session-ingest/ledger-tool-store.ts";
import { MARKER_ATTEST_CLAUSE, MarkerRunRefusal, markerRunPassed, runFenceAuthorityMarker, type MarkerSummary } from "../src/session-ingest/fence-authority-marker.ts";

export const MARKER_KEY_ROOT = "96bulls";
const BUCKET = /^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$/u;
const REGION = /^[a-z]{2}(-gov)?-[a-z]+-[0-9]$/u;
const ORG = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/u;
const KMS = /^arn:aws:kms:[a-z0-9-]+:[0-9]{12}:key\/[A-Za-z0-9-]+$/u;

export interface MarkerArgs { mode: "dry_run" | "execute"; bucket: string; region: string; orgs: string[]; kmsKeyArn?: string; attested: string[] }

/** Strict argv: unknown flags, repeats (other than --org) and any missing or malformed value refuse. */
export function parseMarkerArgs(argv: string[]): MarkerArgs {
  const orgs: string[] = [];
  const one = new Map<string, string>();
  const bools = new Set<string>();
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i]!;
    if (a === "--dry-run" || a === "--execute") {
      if (bools.has(a)) throw new Error(`${a} given twice`);
      bools.add(a);
      continue;
    }
    if (!["--bucket", "--region", "--org", "--kms-key-arn", "--attest"].includes(a)) throw new Error(`unknown flag ${a.startsWith("--") ? a : "(positional)"}`);
    const v = argv[++i];
    if (v === undefined || v.startsWith("--")) throw new Error(`${a} needs a value`);
    if (a === "--org") orgs.push(v);
    else if (one.has(a)) throw new Error(`${a} given twice`);
    else one.set(a, v);
  }
  if (bools.has("--dry-run") === bools.has("--execute")) throw new Error("exactly one of --dry-run / --execute is required");
  const mode = bools.has("--execute") ? "execute" : "dry_run";
  const bucket = one.get("--bucket") ?? "", region = one.get("--region") ?? "";
  if (!BUCKET.test(bucket) || bucket.includes("..")) throw new Error("--bucket must be a plain S3 bucket name");
  if (!REGION.test(region)) throw new Error("--region must be an AWS region name like us-east-1");
  if (orgs.length === 0 || !orgs.every((o) => ORG.test(o)) || new Set(orgs).size !== orgs.length) throw new Error("--org: one or more distinct lowercase org UUIDs");
  const kmsKeyArn = one.get("--kms-key-arn"), attest = one.get("--attest");
  if (mode === "execute") {
    if (!kmsKeyArn || !KMS.test(kmsKeyArn)) throw new Error("--execute needs --kms-key-arn");
    if (attest !== MARKER_ATTEST_CLAUSE) throw new Error(`--execute needs --attest ${MARKER_ATTEST_CLAUSE}`);
  } else if (kmsKeyArn !== undefined || attest !== undefined) throw new Error("--kms-key-arn and --attest are execute only");
  return { mode, bucket, region, orgs, ...(kmsKeyArn ? { kmsKeyArn } : {}), attested: attest ? attest.split(",") : [] };
}

/** Everything after the arguments: the stores, the fork guard before any read, then the run. */
export async function runMarkerTool(args: MarkerArgs, deps: {
  env: Record<string, string | undefined>;
  credentials: Parameters<typeof createS3Store>[0]["credentials"];
  create?: (config: Parameters<typeof createS3Store>[0]) => unknown;
  now?: () => number;
}): Promise<MarkerSummary> {
  const stores = toolStores({
    env: deps.env, bucket: args.bucket, region: args.region, keyRoot: MARKER_KEY_ROOT, credentials: deps.credentials,
    ...(args.mode === "execute" ? { kmsKeyArn: args.kmsKeyArn! } : {}),
    ...(deps.create ? { create: deps.create } : {}),
    ledgerBucket: toolLedgerBucket(deps.env, args),
  });
  await assertToolLedgerHome(stores, MARKER_KEY_ROOT, args.bucket, deps.env);
  return runFenceAuthorityMarker({ store: stores.store, keyRoot: MARKER_KEY_ROOT, orgs: args.orgs, execute: args.mode === "execute",
    attested: args.attested, ...(deps.now ? { now: deps.now } : {}) });
}

if (import.meta.main) {
  let args: MarkerArgs;
  try {
    args = parseMarkerArgs(process.argv.slice(2));
  } catch (error) {
    console.error(`${(error as Error).message}\nusage: (--dry-run | --execute --kms-key-arn <arn> --attest ${MARKER_ATTEST_CLAUSE}) --bucket <name> --region <r> --org <orgId> [--org ...]; AWS_* credentials in the environment`);
    process.exit(2);
  }
  const accessKeyId = process.env.AWS_ACCESS_KEY_ID, secretAccessKey = process.env.AWS_SECRET_ACCESS_KEY;
  if (!accessKeyId || !secretAccessKey) {
    console.error("AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY must be set in the environment");
    process.exit(2);
  }
  const credentials = { accessKeyId, secretAccessKey, ...(process.env.AWS_SESSION_TOKEN ? { sessionToken: process.env.AWS_SESSION_TOKEN } : {}) };
  try {
    assertLedgerHomeGuardValid();
    const summary = await runMarkerTool(args, { env: process.env, credentials });
    process.stdout.write(JSON.stringify(summary) + "\n");
    process.exitCode = markerRunPassed(summary) ? 0 : 1;
  } catch (error) {
    // A closed reason only: an S3 error message can carry a key.
    const m = error instanceof MarkerRunRefusal ? error.code : (error as { code?: unknown })?.code ?? (error as Error)?.message;
    process.stdout.write(JSON.stringify({ refused: typeof m === "string" && /^[a-z0-9_]{1,64}$/u.test(m) ? m : "internal_error" }) + "\n");
    process.exitCode = 1;
  }
}
