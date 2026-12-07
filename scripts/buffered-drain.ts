/**
 * Operator CLI for the one-off buffered backlog drain (src/session-ingest/buffered-drain.ts,
 * docs/decisions/0005-s3-native-upload-ledger.md "The buffered backlog"). S3 only: no SQL.
 *
 *   AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY [/ AWS_SESSION_TOKEN]   from the environment only
 *     (CloudShell / a role session; never a file).
 *   bun run scripts/buffered-drain.ts --dry-run  --bucket <name> [--region us-east-1] [--org <org> ...]
 *       [--concurrency 4] [--max-objects N] [--start-after <key> | --checkpoint-file <path> (execute only)]
 *       [--assume-empty-fence] [--reset-margin-seconds 300] [--rematerialize]
 *   bun run scripts/buffered-drain.ts --execute  --bucket <name> --kms-key-arn <arn> [same flags, never
 *       --assume-empty-fence]
 *
 * ONE DRAIN PROCESS AT A TIME. --execute takes a create-only lease at `96bulls/.drain/lock.json`
 * (holder + expiry, renewed while it runs, expired in place on exit) and refuses to start while an
 * unexpired one exists; --dry-run writes no lock but also refuses beside a live one. A crashed run's
 * lease expires after its TTL (15 minutes).
 *
 * --execute is gated on 0005's controls dual-write being live, and on a rerun of the fence backfill
 * (scripts/upload-fence-backfill.ts) immediately before: a control made after the backfill is
 * otherwise not in the fence.
 *
 * --reset-margin-seconds (default 300, floor 60): a batch received within this margin of the user's
 * last reset, on either side, is skipped as `reset_margin` (never written, never marked), since the
 * Worker's and the database's clocks can disagree.
 *
 * A user without a backfilled `upload-fences.json` (0005 step 0) is always refused (`fence_absent`):
 * the backlog's deletions and resets were recorded in SQL, and the drain reads S3 alone.
 * --rematerialize: recovery of a drain that ran before materialization (buffered-drain.ts `rematerialize`): stages whose
 * `drained` marker predates it are drained again; only lines the canonical session does not hold are written.
 * --assume-empty-fence (dry run only; refused with --execute) classifies such a user as if the fence
 * were empty, counted in `fence_assumed_empty`, so a dry run before the backfill still measures the
 * backlog.
 *
 * --verify (read-only, its own mode): the record-level proof (src/session-ingest/drain-materialization.ts) of each org,
 * with no drain and no baseline, so a canonical line the backlog does not account for fails (fail closed). Not with
 * --rematerialize, --assume-empty-fence, --max-objects, --start-after or --checkpoint-file. Every write is refused.
 * --verify-after (--execute only, whole drains only: not with --max-objects, --start-after or --checkpoint-file):
 * snapshots each org's canonical lines before the drain (in memory, never written), then runs the same proof against
 * that baseline after it. Both add `verify` to the summary: counts only, summed over the orgs (ok, orgs_failed, exact,
 * counts per failure kind); never a key, an org or a record ref. A failed verification exits 1.
 *
 * Exactly one of --dry-run / --execute / --verify is required. --dry-run needs only s3:ListBucket and s3:GetObject
 * (and kms:Decrypt); every put/delete is refused in code as well. With INGEST_LEDGER_HOME_GUARD=on (default off) both
 * modes first GET `96bulls/.ledger/fence-authority/.ledger-home.json` and refuse a relocated ledger (ledger-store.ts
 * assertLedgerHomeHere: ledger_home_moved | ledger_home_invalid | access_denied | ledger_home_unavailable |
 * ledger_home_store_error | ledger_home_guard_invalid). With INGEST_LEDGER_BUCKET [/ INGEST_LEDGER_REGION /
 * INGEST_LEDGER_ENDPOINT] (the edge's variables, docs/ledger-relocation.md; invalid: ledger_bucket_invalid) the
 * ledger's own keys (the revision index, re-arm markers, ownership stubs) route to that bucket with no encryption
 * header, under the same credentials, and both modes first require --bucket's marker to name it (ledger_home_mismatch)
 * and ITS marker to name it (ledger_home_missing | ledger_home_moved), whatever the guard says; the fences, staged
 * batches, drained markers and layout stay in --bucket. The check runs again before a ledger write once a minute has
 * passed since the last good one (homeGuardedToolStore); a refusal blocks every later ledger write, stops the run at
 * its next batch group, releases the lease and exits 1 with {"refused": "<code>"}.
 * --execute writes the canonical layout, the 0005 revision index, re-arm markers and the drained markers, and needs the
 * owner's explicit OK.
 *
 * Without --org, orgs are discovered with one delimiter listing of `96bulls/` (S3 ListObjectsV2,
 * read-only). Output: one JSON summary line on stdout, and counts-only progress on stderr. Never a key,
 * tenant id or content. --checkpoint-file (execute only) holds the resume checkpoint as JSON: the watermark key
 * (which names an org) and the accepted-stage export generation of every org up to it. It is operator state, not
 * output, and is read on start if it exists; after a re-export of any of those orgs the run starts from the
 * beginning (`resume: "reset_export_changed"`), since a re-export can turn a refused stage live. A file it refuses
 * (`checkpoint_invalid`, for example one written by an older drain) is safe to delete: rerun without it, and the
 * create-only `drained` markers skip every object already written, so a restart only re-lists.
 */
import { existsSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { zstdDecompressSync } from "node:zlib";
import type { createS3Store, ObjectStore } from "../src/shared/vendor.ts";
import { assertLedgerHomeGuardValid } from "../src/session-ingest/ledger-store.ts";
import { assertToolLedgerHome, homeGuardedToolStore, toolLedgerBucket, toolStores, type ToolLedgerBucket, type ToolStores } from "../src/session-ingest/ledger-tool-store.ts";
import { signRequest, type AwsCredentials } from "../packages/object-store/src/sigv4.ts";
import { xmlElements, xmlText } from "../packages/object-store/src/xml.ts";
import { BUFFER_STAGE_MAX_BYTES } from "../src/session-ingest/staging.ts";
import { ACCEPTED_SUFFIX, DRAIN_LEASE_RELEASE_FAILED, DRAINED_SUFFIX, MAX_DRAIN_CONCURRENCY, SUPERSEDED_SUFFIX, drainBufferedBatches, parseDrainCheckpoint, parseStagedKey, readLiveStaged, type DrainCheckpoint, type DrainSummary } from "../src/session-ingest/buffered-drain.ts";
import { snapshotCanonical, verifyDrainMaterialization, type CanonicalSnapshot, type VerifyDeps, type VerifyFailure, type VerifyResult } from "../src/session-ingest/drain-materialization.ts";
import { listKeysUnder } from "../src/session-ingest/ledger-log.ts";

export const KEY_ROOT = "96bulls";
const REGION = /^[a-z]{2}(-[a-z]+)+-\d$/;
const BUCKET = /^(?!.*\.\.)(?!\d+\.\d+\.\d+\.\d+$)[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$/;
const ORG = /^(?!\.)[A-Za-z0-9._-]{1,128}$/;
const KMS = /^arn:aws:kms:[a-z0-9-]+:\d{12}:key\/[0-9a-f-]{36}$/;

export interface DrainArgs {
  /** `verify`: read-only record-level proof (drain-materialization.ts) with no drain and no baseline. */
  mode: "dry_run" | "execute" | "verify";
  /** Execute only: snapshot each org's canonical lines (in memory) before the drain, then verify against them. */
  verifyAfter?: true;
  bucket: string;
  region: string;
  orgs: string[];
  concurrency: number;
  /** Dry run only (refused with --execute here and in drainBufferedBatches). */
  assumeEmptyFence?: true;
  rematerialize?: true;
  maxObjects?: number;
  /** Default 5 minutes in the drain; floor 1 minute. */
  resetMarginMs?: number;
  startAfter?: string;
  checkpointFile?: string;
  kmsKeyArn?: string;
}

const VALUE_FLAGS = new Set(["--bucket", "--region", "--org", "--concurrency", "--max-objects", "--start-after", "--checkpoint-file", "--kms-key-arn", "--reset-margin-seconds"]);
const BOOL_FLAGS = new Set(["--dry-run", "--execute", "--verify", "--assume-empty-fence", "--rematerialize", "--verify-after"]);

/** Strict parsing: nothing unvalidated reaches the S3 host, and the mode is never implied. */
export function parseDrainArgs(argv: string[]): DrainArgs {
  const orgs: string[] = [];
  const one = new Map<string, string>();
  const bools = new Set<string>();
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i]!;
    if (BOOL_FLAGS.has(a)) { bools.add(a); continue; }
    if (!VALUE_FLAGS.has(a)) throw new Error(`unknown flag ${a.startsWith("--") ? a : "(positional)"}`);
    const v = argv[++i];
    if (v === undefined || v.startsWith("--")) throw new Error(`${a} needs a value`);
    if (a === "--org") orgs.push(v);
    else if (one.has(a)) throw new Error(`${a} given twice`);
    else one.set(a, v);
  }
  if (["--dry-run", "--execute", "--verify"].filter((m) => bools.has(m)).length !== 1) throw new Error("exactly one of --dry-run / --execute / --verify is required");
  const mode = bools.has("--execute") ? "execute" : bools.has("--verify") ? "verify" : "dry_run";
  const bucket = one.get("--bucket") ?? "", region = one.get("--region") ?? "us-east-1";
  if (!BUCKET.test(bucket)) throw new Error("--bucket must be a plain S3 bucket name");
  if (!REGION.test(region)) throw new Error("--region must be an AWS region name like us-east-1");
  for (const org of orgs) if (!ORG.test(org)) throw new Error("--org must be an org id");
  const int = (name: string, min: number, max: number) => {
    const v = one.get(name);
    if (v === undefined) return undefined;
    if (!/^[0-9]{1,9}$/.test(v) || Number(v) < min || Number(v) > max) throw new Error(`${name} must be an integer in [${min}, ${max}]`);
    return Number(v);
  };
  const concurrency = int("--concurrency", 1, MAX_DRAIN_CONCURRENCY) ?? 4;
  const maxObjects = int("--max-objects", 1, 100_000_000);
  const resetMarginSeconds = int("--reset-margin-seconds", 60, 86_400);
  const startAfter = one.get("--start-after"), checkpointFile = one.get("--checkpoint-file"), kmsKeyArn = one.get("--kms-key-arn");
  if (startAfter !== undefined && checkpointFile !== undefined) throw new Error("use --start-after or --checkpoint-file, not both");
  // A dry run writes nothing: a watermark it saved would let a later --execute skip everything it only classified.
  if (checkpointFile !== undefined && mode === "dry_run") throw new Error("--checkpoint-file is only for --execute (use --start-after to page a dry run)");
  if (startAfter !== undefined && !validResumeKey(startAfter)) throw new Error("--start-after must be a buffered staged key or its drained marker");
  if (mode === "execute" && (kmsKeyArn === undefined || !KMS.test(kmsKeyArn))) throw new Error("--execute requires --kms-key-arn (the bucket's KMS key ARN)");
  if (mode !== "execute" && kmsKeyArn !== undefined) throw new Error("--kms-key-arn is only for --execute");
  // A verification judges a whole org: a paged or bounded run would leave stages undrained, and a resumed run has no
  // baseline from before its first part. Refused rather than reported as a failure.
  if (mode === "verify") {
    for (const f of ["--rematerialize", "--assume-empty-fence", "--verify-after", "--max-objects", "--start-after", "--checkpoint-file"]) {
      if (bools.has(f) || one.has(f)) throw new Error(`${f} is not for --verify`);
    }
  }
  if (bools.has("--verify-after")) {
    if (mode !== "execute") throw new Error("--verify-after is only for --execute (use --verify for a read-only check)");
    for (const f of ["--max-objects", "--start-after", "--checkpoint-file"]) if (one.has(f)) throw new Error(`--verify-after needs a whole drain: not with ${f}`);
  }
  const assumeEmptyFence = bools.has("--assume-empty-fence");
  if (assumeEmptyFence && mode !== "dry_run") throw new Error("--assume-empty-fence is only for --dry-run");
  return {
    mode, bucket, region, orgs, concurrency,
    ...(assumeEmptyFence ? { assumeEmptyFence: true as const } : {}),
    ...(bools.has("--rematerialize") ? { rematerialize: true as const } : {}),
    ...(bools.has("--verify-after") ? { verifyAfter: true as const } : {}),
    ...(maxObjects !== undefined ? { maxObjects } : {}),
    ...(resetMarginSeconds !== undefined ? { resetMarginMs: resetMarginSeconds * 1000 } : {}),
    ...(startAfter !== undefined ? { startAfter } : {}),
    ...(checkpointFile !== undefined ? { checkpointFile } : {}),
    ...(kmsKeyArn !== undefined ? { kmsKeyArn } : {}),
  };
}

/** A checkpoint is a group's last listed key: a stage, or its `.drained.json` / `.accepted.json` sidecar. */
export function validResumeKey(key: string): boolean {
  const suffix = [DRAINED_SUFFIX, ACCEPTED_SUFFIX, SUPERSEDED_SUFFIX].find((x) => key.endsWith(x));
  const staged = suffix ? key.slice(0, -suffix.length) : key;
  const parts = parseStagedKey(staged);
  return parts !== null && parts.keyRoot === KEY_ROOT;
}

/** Org ids: the `96bulls/<org>/` common prefixes of one read-only delimiter listing. */
export async function discoverOrgs(args: { bucket: string; region: string; credentials: AwsCredentials; fetcher?: typeof fetch }): Promise<string[]> {
  const orgs: string[] = [];
  let token: string | undefined;
  do {
    const url = new URL(`https://${args.bucket}.s3.${args.region}.amazonaws.com/`);
    url.searchParams.set("list-type", "2");
    url.searchParams.set("prefix", `${KEY_ROOT}/`);
    url.searchParams.set("delimiter", "/");
    if (token) url.searchParams.set("continuation-token", token);
    const headers = new Headers();
    await signRequest({ method: "GET", url, headers, payloadSha256: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", region: args.region, credentials: args.credentials });
    const res = await (args.fetcher ?? fetch)(url, { method: "GET", headers });
    const text = await res.text();
    if (!res.ok) throw new Error(`org_discovery_http_${res.status}`);
    for (const cp of xmlElements(text, "CommonPrefixes")) {
      const prefix = xmlText(cp, "Prefix") ?? "";
      const org = prefix.slice(KEY_ROOT.length + 1, -1);
      if (prefix.startsWith(`${KEY_ROOT}/`) && prefix.endsWith("/") && ORG.test(org)) orgs.push(org);
    }
    token = xmlText(text, "IsTruncated") === "true" ? xmlText(text, "NextContinuationToken") : undefined;
  } while (token);
  return orgs;
}

const progressLine = (s: DrainSummary) =>
  JSON.stringify({ progress: true, listed: s.listed, ...Object.fromEntries(Object.entries(s.objects).filter(([, n]) => n > 0)), lines_written: s.lines.written });

const decompressStage = (bytes: Uint8Array) => new Uint8Array(zstdDecompressSync(bytes, { maxOutputLength: BUFFER_STAGE_MAX_BYTES }));

/**
 * The verification's output: counts only, summed over the orgs. Never a key, an org, a ref or content (the per-record
 * refs are hashes of tenant identity tuples). `ok` only when every org verified with no failure.
 */
export interface VerifySummary {
  ok: boolean;
  orgs: number;
  orgs_failed: number;
  /** `true` when every org was judged against a canonical snapshot taken right before the drain (--verify-after). */
  baseline: boolean;
  exact: number;
  superseded_later: number;
  index_winners_canonical: number;
  winners_digest_unproven: number;
  excluded_absent: number;
  baseline_preserved: number;
  counts: Record<VerifyFailure, number>;
}

/** The verifier's reads through `store` (the routed tool store: the revision index may live in the ledger bucket). */
export function drainVerifyDeps(store: ObjectStore): VerifyDeps {
  return {
    list: (prefix) => listKeysUnder(store, prefix.endsWith("/") ? prefix : `${prefix}/`),
    readStaged: (key) => readLiveStaged(store, key, decompressStage),
    parseStagedKey,
  };
}

/** A store that refuses every write: verification needs only reads, and is held to it in code as well as in IAM. */
export function verifyReadOnlyStore(store: ObjectStore): ObjectStore {
  return new Proxy(store, {
    get(target, prop) {
      if (prop === "put" || prop === "delete") return () => Promise.reject(new Error("verify_write_refused"));
      const v = Reflect.get(target, prop, target);
      return typeof v === "function" ? v.bind(target) : v;
    },
  });
}

/** Verifies each org in turn (against its baseline when given) and sums the results. */
export async function verifyOrgs(store: ObjectStore, orgs: string[], baselines?: Map<string, CanonicalSnapshot>): Promise<VerifySummary> {
  const deps = drainVerifyDeps(store);
  const sum: VerifySummary = {
    ok: true, orgs: orgs.length, orgs_failed: 0, baseline: baselines !== undefined, exact: 0, superseded_later: 0, index_winners_canonical: 0,
    winners_digest_unproven: 0, excluded_absent: 0, baseline_preserved: 0, counts: {} as Record<VerifyFailure, number>,
  };
  for (const orgId of orgs) {
    const baseline = baselines?.get(orgId);
    if (baselines !== undefined && baseline === undefined) throw new Error("verify_baseline_missing");
    const r: VerifyResult = await verifyDrainMaterialization({ store, keyRoot: KEY_ROOT, orgId, decompress: decompressStage, ...(baseline ? { baseline } : {}) }, deps);
    if (!r.ok) { sum.ok = false; sum.orgs_failed++; }
    for (const k of ["exact", "superseded_later", "index_winners_canonical", "winners_digest_unproven", "excluded_absent", "baseline_preserved"] as const) sum[k] += r[k];
    for (const [k, n] of Object.entries(r.counts) as [VerifyFailure, number][]) sum.counts[k] = (sum.counts[k] ?? 0) + n;
  }
  // No org judged proves nothing.
  if (orgs.length === 0) sum.ok = false;
  return sum;
}

/** --verify: the read-only proof with no baseline (fail closed: a canonical line the backlog does not explain fails). */
export async function runVerify(args: DrainArgs, deps: { store: ObjectStore; orgs: () => Promise<string[]> }): Promise<{ mode: "verify"; verify: VerifySummary }> {
  if (args.mode !== "verify") throw new Error("verify_mode_required");
  const orgs = args.orgs.length ? args.orgs : await deps.orgs();
  return { mode: "verify", verify: await verifyOrgs(verifyReadOnlyStore(deps.store), orgs) };
}

/**
 * Everything the CLI does after building its store: the checkpoint (read, validated, resumed from, rewritten
 * atomically after every group), the drain and its progress. The process entry below only builds the S3 store.
 */
export async function runDrain(args: DrainArgs, deps: { store: ObjectStore; orgs: () => Promise<string[]>; stderr?: (line: string) => void; halt?: () => unknown }): Promise<DrainSummary & { verify?: VerifySummary }> {
  if (args.mode === "verify") throw new Error("verify_mode_not_a_drain");
  const startAfter = args.startAfter;
  // The checkpoint file holds a DrainCheckpoint: the watermark and the export generation of every org up to it. The
  // drain uses it only under the same generations (else it restarts from the beginning: summary.resume).
  let resume: DrainCheckpoint | undefined;
  if (args.checkpointFile && existsSync(args.checkpointFile)) {
    const saved = parseDrainCheckpoint(readFileSync(args.checkpointFile, "utf8"));
    if (!saved || !validResumeKey(saved.key)) throw new Error("checkpoint_invalid");
    resume = saved;
  }
  const orgs = args.orgs.length ? args.orgs : await deps.orgs();
  // --verify-after: every org's canonical lines BEFORE the drain, held in memory only (customer content: never written
  // anywhere). An unreadable session throws here, before the drain starts.
  let baselines: Map<string, CanonicalSnapshot> | undefined;
  if (args.verifyAfter) {
    if (args.mode !== "execute") throw new Error("verify_after_requires_execute");
    baselines = new Map();
    const ro = verifyReadOnlyStore(deps.store), vdeps = drainVerifyDeps(ro);
    for (const orgId of orgs) baselines.set(orgId, await snapshotCanonical({ store: ro, keyRoot: KEY_ROOT, orgId, decompress: decompressStage }, vdeps));
  }
  let lastProgress = 0;
  const summary = await drainBufferedBatches({
    store: deps.store, keyRoot: KEY_ROOT, orgs, dryRun: args.mode === "dry_run", concurrency: args.concurrency,
    ...(deps.halt ? { halt: deps.halt } : {}),
    ...(args.assumeEmptyFence ? { assumeEmptyFence: true } : {}),
    ...(args.rematerialize ? { rematerialize: true } : {}),
    ...(args.resetMarginMs !== undefined ? { resetMarginMs: args.resetMarginMs } : {}),
    decompress: decompressStage,
    ...(args.maxObjects !== undefined ? { maxObjects: args.maxObjects } : {}),
    ...(startAfter !== undefined ? { startAfter } : {}),
    ...(resume ? { resume } : {}),
    ...(args.checkpointFile ? {
      onCheckpoint: (_key: string, checkpoint: DrainCheckpoint) => {
        const tmp = `${args.checkpointFile}.tmp`;
        writeFileSync(tmp, JSON.stringify(checkpoint) + "\n", { mode: 0o600 });
        renameSync(tmp, args.checkpointFile!);
      },
    } : {}),
    onProgress: (s) => {
      if (Date.now() - lastProgress < 30_000) return;
      lastProgress = Date.now();
      (deps.stderr ?? ((l) => process.stderr.write(l)))(progressLine(s) + "\n");
    },
  });
  if (!baselines) return summary;
  return { ...summary, verify: await verifyOrgs(verifyReadOnlyStore(deps.store), orgs, baselines) };
}

/**
 * The drain's stores (ledger-tool-store.ts): the Locker bucket (--bucket, SSE-KMS on --execute) and, with
 * INGEST_LEDGER_BUCKET (docs/ledger-relocation.md), the ledger bucket routed under it: the revision index, the re-arm
 * markers and the ownership stubs (ledger/**) go to the ledger bucket; the fences, the staged batches and their
 * drained markers, the canonical layout and the lease stay in --bucket. Makes no request. A dry run's writes are
 * refused by the library itself (drain_dry_run_write_refused), through either store.
 */
export function drainStores(args: Pick<DrainArgs, "mode" | "bucket" | "region" | "kmsKeyArn">, env: Record<string, string | undefined>,
  credentials: Parameters<typeof createS3Store>[0]["credentials"], create?: (config: Parameters<typeof createS3Store>[0]) => unknown,
  ledgerBucket?: ToolLedgerBucket | null): ToolStores {
  return toolStores({
    env, bucket: args.bucket, region: args.region, keyRoot: KEY_ROOT, credentials,
    ...(args.mode === "execute" ? { kmsKeyArn: args.kmsKeyArn! } : {}),
    ...(create ? { create } : {}),
    ...(ledgerBucket !== undefined ? { ledgerBucket } : {}),
  });
}

/**
 * The drain's process entry after its preflight, in order: the stores (INGEST_LEDGER_* parsed once), the fork guard
 * (assertToolLedgerHome) BEFORE the first listing or write, then runDrain through a store that re-runs the guard
 * before a ledger write once a minute has passed since the last good check (homeGuardedToolStore), halting on a refusal.
 */
export async function runDrainTool(args: DrainArgs, deps: {
  env: Record<string, string | undefined>;
  credentials: Parameters<typeof createS3Store>[0]["credentials"];
  orgs: () => Promise<string[]>;
  create?: (config: Parameters<typeof createS3Store>[0]) => unknown;
  stderr?: (line: string) => void;
  recheck?: { intervalMs?: number; now?: () => number };
}): Promise<DrainSummary & { verify?: VerifySummary }> {
  const stores = drainStores(args, deps.env, deps.credentials, deps.create, toolLedgerBucket(deps.env, args));
  await assertToolLedgerHome(stores, KEY_ROOT, args.bucket, deps.env);
  const store = homeGuardedToolStore(stores, KEY_ROOT, args.bucket, deps.env, deps.recheck);
  if (args.mode === "verify") throw new Error("verify_mode_not_a_drain");
  // A sticky refusal mid-run stops the drain at its next batch group, releases the lease (a Locker write the guard lets
  // through) and fails the run with the closed code, never a green summary with write_failed counts.
  return runDrain(args, { store, orgs: deps.orgs, halt: () => store.homeRefusal(), ...(deps.stderr ? { stderr: deps.stderr } : {}) });
}

/**
 * --verify's process entry: the same stores and fork guard as the drain (the revision index may live in the ledger
 * bucket), then runVerify through a store that refuses every write.
 */
export async function runVerifyTool(args: DrainArgs, deps: {
  env: Record<string, string | undefined>;
  credentials: Parameters<typeof createS3Store>[0]["credentials"];
  orgs: () => Promise<string[]>;
  create?: (config: Parameters<typeof createS3Store>[0]) => unknown;
}): Promise<{ mode: "verify"; verify: VerifySummary }> {
  if (args.mode !== "verify") throw new Error("verify_mode_required");
  const stores = drainStores(args, deps.env, deps.credentials, deps.create, toolLedgerBucket(deps.env, args));
  await assertToolLedgerHome(stores, KEY_ROOT, args.bucket, deps.env);
  return runVerify(args, { store: homeGuardedToolStore(stores, KEY_ROOT, args.bucket, deps.env), orgs: deps.orgs });
}

/**
 * The CLI's one stdout line for a failed run: the closed reason, and `lease_release` when the lease could not be
 * released either (also logged on stderr, one line, so the step log shows why the next run waits out the TTL).
 */
export function drainRefusal(error: unknown, stderr: (line: string) => void = (l) => process.stderr.write(l)): { refused: string; lease_release?: string } {
  const m = (error as Error)?.message;
  const refused = typeof m === "string" && /^[a-z0-9_]{1,64}$/.test(m) ? m : "internal_error";
  const lease = (error as { leaseRelease?: unknown } | null)?.leaseRelease;
  if (lease !== DRAIN_LEASE_RELEASE_FAILED) return { refused };
  stderr(DRAIN_LEASE_RELEASE_FAILED + "\n");
  return { refused, lease_release: DRAIN_LEASE_RELEASE_FAILED };
}

if (import.meta.main) {
  let args: DrainArgs;
  try {
    args = parseDrainArgs(process.argv.slice(2));
  } catch (error) {
    console.error(`${(error as Error).message}\nusage: (--dry-run | --execute --kms-key-arn <arn> [--verify-after] | --verify) --bucket <name> [--region r] [--org o ...] [--concurrency n] [--max-objects n] [--start-after key | --checkpoint-file path (execute only)] [--assume-empty-fence (dry run only)] [--reset-margin-seconds n (default 300, min 60)] [--rematerialize]; --execute only after controls dual-write is live and a fresh backfill rerun; one drain process at a time (lease at 96bulls/.drain/lock.json); AWS_* credentials in the environment`);
    process.exit(2);
  }
  const accessKeyId = process.env.AWS_ACCESS_KEY_ID, secretAccessKey = process.env.AWS_SECRET_ACCESS_KEY;
  if (!accessKeyId || !secretAccessKey) {
    console.error("AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY must be set in the environment");
    process.exit(2);
  }
  const credentials: AwsCredentials = { accessKeyId, secretAccessKey, ...(process.env.AWS_SESSION_TOKEN ? { sessionToken: process.env.AWS_SESSION_TOKEN } : {}) };
  try {
    assertLedgerHomeGuardValid();
    const toolDeps = { env: process.env, credentials, orgs: () => discoverOrgs({ bucket: args.bucket, region: args.region, credentials }) };
    const summary = args.mode === "verify" ? await runVerifyTool(args, toolDeps) : await runDrainTool(args, toolDeps);
    if ("lease_release" in summary && summary.lease_release !== undefined) process.stderr.write(summary.lease_release + "\n");
    process.stdout.write(JSON.stringify(summary) + "\n");
    // A failed verification is a failed run: the summary still prints (counts only).
    if (summary.verify && !summary.verify.ok) process.exitCode = 1;
  } catch (error) {
    // A closed reason only: an S3 error message can carry a key.
    process.stdout.write(JSON.stringify(drainRefusal(error)) + "\n");
    process.exitCode = 1;
  }
}
