/**
 * Bob Costas: summaries. Consumes `summary-short` and `summary-long`. Reads the
 * scrubbed chunks from the Locker (never the unscrubbed source), builds a
 * digest and summarises it.
 *
 * The summary is stored as an encrypted object next to the session's raw,
 * `summary/{short,long}.json.enc` (`summary-objects.ts`, ported from upstream),
 * under the workspace key. `sessions.session_summaries` holds only the pointer:
 * object key, ciphertext SHA-256, key id, status and revision, never the text
 * or the model name. Object first, then pointer, inside one transaction holding
 * a per-session advisory lock, so two runs never publish in different orders.
 * Idempotent by revision and raw content hash.
 */
import { createHash } from "node:crypto";
import {
  PipelineError,
  parseSessionKey,
  type ManifestReader,
  type ManifestV1,
  type ObjectStore,
  type RawPointer,
  type StageHandler,
  type StageMessage,
} from "../shared/vendor.ts";
import type pg from "pg";
import type { HoopDb } from "../shared/db.ts";
import { ctxOf } from "../shared/enrich.ts";
import { log } from "../shared/log.ts";
import { assertReaderScrubMarker } from "../../packages/pipeline/src/lib/scrub-engine/reader-policy.ts";
import { canonicalManifestIdentity } from "../shared/manifest-identity.ts";
import type { DigestInputTruncation, SessionDigest, Summarizer } from "./summarizer.ts";
import { boundedByReadDeadline, readSessionDigest, type SummaryInputCaps } from "./session-input.ts";
import { hasColumns, SUMMARY_COVERAGE_COLUMNS } from "../summary-regen/detect.ts";
import { regenActive, type RegenReason } from "../summary-regen/settings.ts";
import { clampAttempts, maxDueAttempts, nextRetryAt } from "../summary-regen/backoff.ts";
import { BOB_COSTAS_PIPELINE_VERSION } from "./versions.ts";
import { RETRYABLE_FALLBACKS, bobCostasRegenFromEnv, reasonFromWorkKey, type BobCostasRegen } from "./regen.ts";
import {
  ShortSummaryRejected,
  clearShortSummary,
  writeShortSummary,
  type SessionDirectoryKey,
  type ShortSummaryInput,
} from "../hoopdb/session-directory-summary.ts";
import {
  clearSummaryObject,
  readSummaryObject,
  summaryObjectKey,
  writeSummaryObject,
  type SummaryKind,
  type SummaryRecord,
  type SummaryStatus,
  type WorkspaceKeyring,
} from "./summary-objects.ts";

export interface BobCostasDeps {
  db: HoopDb;
  reader: ManifestReader;
  store: ObjectStore;
  summarizer: Summarizer;
  keyring: WorkspaceKeyring;
  now?: () => Date;
  /** The session_directory short_summary projection; defaults to the SQL writer on `db`. */
  directory?: ShortSummaryDirectory;
  /** READER_MAX_RULESET; undefined (default) keeps the legacy presence-only scrub check. */
  readerMaxRuleset?: number;
  /** The summary input caps (BOB_COSTAS_INPUT_SAMPLING, BOB_COSTAS_MAX_*); defaults to DEFAULT_SUMMARY_INPUT_CAPS. */
  inputCaps?: SummaryInputCaps;
  /**
   * BOB_COSTAS_READ_DEADLINE_MS: how long one delivery's input read may take (default 150 s,
   * clamped to 10-240 s), kept below the worker lease (WORKER_LEASE_SECONDS, 300 s) plus the
   * model timeout so a slow read fails in-process instead of tripping liveness (loop_stalled).
   */
  readDeadlineMs?: number;
  /**
   * Summaries regeneration flags (push A). undefined reads them from the environment when the
   * handler is built; null forces them off. With every flag off the handler runs today's queries only.
   */
  regen?: BobCostasRegen | null;
  /**
   * BOB_COSTAS_SHARED_READ (default off): a delivery that read a digest also builds and publishes the other
   * kind from it (docs/design/summary-shared-read.md). undefined reads the environment when the handler is built.
   */
  sharedRead?: boolean;
  /**
   * BOB_COSTAS_SHARED_READ_MIN_REMAINING_MS (default 60 s): the lease budget kept for settling the delivery. All
   * sibling work ends before less than this is left (publishSibling).
   */
  sharedReadMinRemainingMs?: number;
  /** The delivery's lease budget (WORKER_LEASE_SECONDS, default 300 s), counted from the delivery's start. */
  leaseMs?: number;
  /**
   * BOB_COSTAS_EARLY_STALE_SKIP (default off): before any manifest, chunk, keyring or model call, one indexed
   * read skips a delivery a newer revision has already superseded (`earlyStaleSkip`). undefined reads the
   * environment when the handler is built.
   */
  earlyStaleSkip?: boolean;
}

/** Where Bob Costas publishes the bounded, scrubbed short summary for search (G6). */
export interface ShortSummaryDirectory {
  write(input: ShortSummaryInput): Promise<{ written: boolean }>;
  clear(key: SessionDirectoryKey): Promise<boolean>;
}

export function sqlShortSummaryDirectory(db: HoopDb): ShortSummaryDirectory {
  return {
    write: (input) => writeShortSummary(db, input),
    clear: (key) => clearShortSummary(db, key),
  };
}

/**
 * The directory provenance for a summary model: `bob-costas/<model>`, folded into the
 * directory's source alphabet (lower-case `[a-z0-9._/-]`, at most 64 characters), since a
 * model id may hold upper case or `:` (MODEL_PATTERN) that the directory would refuse.
 * `extractive/v1` is unchanged.
 */
export function directorySource(model: string): string {
  return `bob-costas/${model.toLowerCase().replace(/[^a-z0-9._/-]/g, "-")}`.slice(0, 64);
}

/**
 * Publish (or clear) the directory short summary. Idempotent: writeShortSummary only
 * replaces an older-or-equal generated_at, clearShortSummary is a no-op when empty.
 */
async function publishShortSummary(
  directory: ShortSummaryDirectory,
  key: SessionDirectoryKey,
  ready: { summary: string; model: string; generatedAt: Date } | null,
  traceId: string,
): Promise<void> {
  if (!ready) {
    await directory.clear(key);
    return;
  }
  try {
    await directory.write({
      ...key,
      summary: ready.summary,
      source: directorySource(ready.model),
      generatedAt: ready.generatedAt,
    });
  } catch (err) {
    if (!(err instanceof ShortSummaryRejected)) throw err;
    log.info("short summary not projected", {
      stage: "summary-short",
      reason: err.reason,
      trace_id: traceId,
    });
  }
}

/**
 * The content hash a cleared-then-failed outcome (`failAfterPublish`) is recorded under: a
 * valid SHA-256 that never equals the raw's, so a replay of the same revision does not take
 * the summary_current shortcut and reads the session again (it may succeed once the caps or
 * the chunks change) instead of leaving the summary cleared until the next revision.
 */
export const notCurrentContent = (contentSha256: string) =>
  createHash("sha256").update(`bob-costas:not-current:${contentSha256}`).digest("hex");

/** SHA-256 of the manifest as indexed: the `summary-manifest` fence for the object. */
export function manifestSha256(m: ManifestV1): string {
  return createHash("sha256").update(JSON.stringify(m)).digest("hex");
}

interface Outcome {
  status: SummaryStatus;
  summary?: string;
  model?: string;
  tokensIn: number;
  tokensOut: number;
  records: number;
  /** Set when an input cap fired that makes the digest's counts lower bounds. */
  input?: DigestInputTruncation;
  /** User turns read but not kept (sampling on): the counts are exact, the turns a sample. */
  turnsDropped?: number;
  /**
   * Publish this (text-free) outcome, clearing any earlier summary, then fail the delivery
   * with this code: a session of delivery envelopes that could not be read whole (a summary
   * kept from before might show content since deleted or revised), or a capped read that
   * found no record. Recorded under `notCurrentContent`, so a replay reads again.
   */
  failAfterPublish?: string;
  /** User turns in the digest the summary was built from (undefined: no digest). */
  turns?: number;
  /** The model summariser's fallback reason, when it published extractive text instead. */
  fallbackReason?: string;
}

/**
 * A session read for the summary: no digest (quarantined, unsupported, empty) or the digest. `failAfterPublish`
 * on a quarantined read is the code the delivery fails with after the text-free outcome is published (Outcome).
 */
type Digested =
  | { status: "quarantined"; failAfterPublish?: string }
  | { status: "unsupported" | "empty" }
  | { status: "digest"; digest: SessionDigest };

/**
 * The session's location, including the deployment prefix the manifest lives
 * under (`<PIPELINE_KEY_PREFIX>[/<org>]`, E3): chunks and the summary object
 * sit beside the manifest, never at the unprefixed `v1/...` key.
 */
function sessionLocation(m: ManifestV1, manifestKey: string) {
  const s = m.session;
  const prefix = parseSessionKey(manifestKey)?.prefix;
  return {
    ...(prefix ? { prefix } : {}),
    workspaceId: s.workspace_id,
    machineId: s.machine_id,
    harness: s.harness,
    sessionId: s.session_id,
    startDate: s.started_at.slice(0, 10),
  };
}

/** Reads the scrubbed chunks and digests them; no model call. */
async function loadDigest(
  m: ManifestV1, deps: BobCostasDeps, manifestKey: string, attempt: number,
  deadlineAt: number = (deps.now ? deps.now().getTime() : Date.now()) + readDeadlineMs(deps),
): Promise<Digested> {
  // Scrub quarantine: an unscrubbed session is never read.
  if (!m.raw.scrub) return { status: "quarantined" };
  // A set maximum refuses a ruleset newer than this reader supports before any chunk GET.
  assertReaderScrubMarker(m.raw.scrub, deps.readerMaxRuleset);
  if (m.raw.format === "sqlite-rows") return { status: "unsupported" };
  // Streamed chunk by chunk within the input caps (session-input.ts): never the whole
  // session in memory, whatever its chunk count or size.
  let digest;
  try {
    digest = await readSessionDigest({
      manifest: m,
      location: sessionLocation(m, manifestKey),
      store: deps.store,
      ...(deps.readerMaxRuleset === undefined ? {} : { readerMaxRuleset: deps.readerMaxRuleset }),
      ...(deps.inputCaps ? { caps: deps.inputCaps } : {}),
      deadlineAt,
      attempt,
      ...(deps.now ? { now: () => deps.now!().getTime() } : {}),
    });
  } catch (err) {
    // Privacy first: clear the envelope session's summary, then dead-letter.
    if (err instanceof PipelineError && err.code === "summary_input_incomplete")
      return { status: "quarantined", failAfterPublish: err.code };
    // summary_read_deadline is always retryable: it propagates, and the stage queue retries with
    // backoff and dead-letters at maxAttempts. A timeout never clears the summary (it proves nothing
    // about the content), so a timed-out duplicate cannot undo a concurrent success.
    throw err;
  }
  if (digest.records === 0) {
    // A capped read that found nothing says nothing about the session: never publish it as
    // `empty`. Any earlier summary may be stale too, so it is cleared, then the delivery fails.
    if (digest.input) return { status: "quarantined", failAfterPublish: "summary_input_unreadable" };
    return { status: "empty" };
  }
  return { status: "digest", digest };
}

async function buildOutcome(
  kind: SummaryKind,
  m: ManifestV1,
  deps: BobCostasDeps,
  manifestKey: string,
  orgId: string,
  attempt: number,
  deadlineAt?: number,
): Promise<{ outcome: Outcome; digest?: SessionDigest }> {
  const none = { tokensIn: 0, tokensOut: 0, records: 0 };
  const read = await loadDigest(m, deps, manifestKey, attempt, deadlineAt);
  if (read.status === "quarantined" && read.failAfterPublish) return { outcome: { status: "quarantined", ...none, failAfterPublish: read.failAfterPublish } };
  if (read.status !== "digest") return { outcome: { status: read.status, ...none, ...(read.status === "empty" ? { turns: 0 } : {}) } };
  // The digest is returned with the outcome: with BOB_COSTAS_SHARED_READ on, the sibling kind is built from it.
  return { outcome: await outcomeFromDigest(kind, read.digest, m, deps, orgId), digest: read.digest };
}

/** The ready outcome of one kind from a digest: the summarizer call (its budgets apply as for any delivery). */
async function outcomeFromDigest(
  kind: SummaryKind,
  digest: SessionDigest,
  m: ManifestV1,
  deps: BobCostasDeps,
  orgId: string,
): Promise<Outcome> {
  const s = m.session;
  // Ids only: the model summariser's per-org budget and per-session cap key on these.
  // The summariser never throws for a model failure; it falls back to extractive.
  const summary = await deps.summarizer.summarize(kind, digest, {
    orgId,
    sessionKey: JSON.stringify([s.workspace_id, s.harness, canonicalManifestIdentity(m).sessionId]),
    traceId: m.trace_id,
  });
  return {
    status: "ready",
    summary: summary.text,
    model: summary.modelId,
    tokensIn: summary.tokensIn,
    tokensOut: summary.tokensOut,
    records: digest.records,
    ...(digest.input ? { input: digest.input } : {}),
    ...(digest.userTurnsSampled ? { turnsDropped: digest.userTurnCount - digest.userTurns.length } : {}),
    // Every user turn read (userTurnCount), not only those a sample kept: with sampling off the two are equal.
    turns: digest.userTurnCount,
    ...(summary.fallbackReason ? { fallbackReason: summary.fallbackReason } : {}),
  };
}

/** The pointer row as the regeneration-aware handler reads it (hoopdb 0006 columns). */
interface CoverageRow {
  covered_turns: number | null;
  failure_code: string | null;
  degraded: boolean;
  attempts: number;
  next_retry_at: Date | string | null;
  config_hash: string | null;
  pipeline_version: string | null;
}

const SESSION_ACTIVITY_SQL = `SELECT state, last_activity_at < $6 AS idle FROM sessions.session_index
        WHERE org_id=$1 AND workspace_id=$2 AND harness=$3 AND session_id=$4 AND machine_id=$5`;

/** ended (done/abandoned) or idle past SUMMARY_REGEN_IDLE_SECONDS, from session_index; null when neither. */
async function sessionQuiet(deps: BobCostasDeps, pk: unknown[], idleSeconds: number, now: Date): Promise<"ended_uncovered" | "idle_uncovered" | null> {
  const r = await deps.db.query<{ state: string; idle: boolean }>(SESSION_ACTIVITY_SQL, [
    ...pk,
    new Date(now.getTime() - idleSeconds * 1000).toISOString(),
  ]);
  const row = r.rows[0];
  if (!row) return null;
  if (row.state === "done" || row.state === "abandoned") return "ended_uncovered";
  return row.idle === true ? "idle_uncovered" : null;
}

/**
 * Whether a current, ready summary is due for regeneration anyway (flags (1), (2), (2b)). Returns the
 * reason; a turn check never makes the row due (it only stamps), so the rebuild always reads afresh.
 * A legacy row (covered_turns NULL) that is current is never due for turns: it is stamped with the
 * turns it covers (guarded UPDATE, no model call), so the sweep's "uncovered" branch does not queue it again.
 */
async function regenDue(
  regen: BobCostasRegen,
  row: CoverageRow & { status: string },
  m: ManifestV1,
  deps: BobCostasDeps,
  manifestKey: string,
  pk: unknown[],
  kind: SummaryKind,
  now: Date,
  attempt: number,
  deadlineAt?: number,
): Promise<{ reason: RegenReason } | { quarantine: string } | null> {
  if (row.status !== "ready") return null;
  const { turns, retry } = regen.settings;
  if (retry.configReset && row.degraded && row.config_hash !== regen.configHash) return { reason: "config_changed" };
  const attempts = Number(row.attempts);
  if (
    retry.enabled &&
    row.degraded &&
    attempts >= 1 &&
    attempts <= maxDueAttempts(retry.backoffSeconds) &&
    row.next_retry_at !== null &&
    new Date(row.next_retry_at).getTime() <= now.getTime()
  )
    return { reason: "retry_backoff" };
  // Same revision and content: a stamped row covers exactly the turns it was built from. Only a row
  // written before the migration (covered_turns NULL, "uncovered") needs the digest.
  if (!turns.enabled || row.covered_turns !== null) return null;
  // A read timeout throws (retryable) and leaves the row as it is; it never reaches a zero stamp.
  const digest = await loadDigest(m, deps, manifestKey, attempt, deadlineAt);
  // No digest (empty, or a manifest no longer readable): nothing to regenerate from; the stamp of 0
  // below keeps the sweep's "uncovered" branch from queueing the row again every tick.
  const turnsNow = digest.status === "digest" ? digest.digest.userTurnCount : 0;
  // A quarantined read of a current, ready row (an envelope session not readable whole, or a capped read
  // that found no record; only possible with BOB_COSTAS_INPUT_SAMPLING on) is a privacy signal the stamp
  // would otherwise swallow: the row is left as is (the next revision rebuilds it), but say so.
  if (digest.status === "quarantined")
    log.warn("summary coverage stamp read found no digest; stamping 0, summary left in place", {
      stage: `summary-${kind}`,
      kind,
      reason: digest.failAfterPublish ?? "quarantined",
      error_code: digest.failAfterPublish,
      revision: m.revision,
      trace_id: m.trace_id,
    });
  // A legacy row that is current by revision and content already summarizes every turn the manifest
  // holds: it is stamped with that count, never regenerated (no model call). Only a later revision, or
  // the retry/config reasons above, regenerates it. This keeps the first turns-flag-on rollout from
  // re-summarizing the whole pre-migration backlog.
  await deps.db.query(
    `UPDATE sessions.session_summaries SET covered_turns = $8
      WHERE org_id=$1 AND workspace_id=$2 AND harness=$3 AND session_id=$4 AND machine_id=$5 AND kind=$6
        AND revision=$7 AND covered_turns IS NULL`,
    [...pk, kind, m.revision, turnsNow],
  );
  return null;
}

/** BOB_COSTAS_READ_DEADLINE_MS, default 150 s, clamped 10-240 s (below the 300 s worker lease). */
export function readDeadlineMs(deps: Pick<BobCostasDeps, "readDeadlineMs">, env: NodeJS.ProcessEnv = process.env): number {
  // Blank or whitespace is UNSET (the 150 s default), not 0: Number("") would silently clamp to 10 s.
  const text = env.BOB_COSTAS_READ_DEADLINE_MS?.trim();
  const raw = deps.readDeadlineMs ?? (text ? Number(text) : 150_000);
  return Math.min(240_000, Math.max(10_000, Number.isFinite(raw) ? raw : 150_000));
}

/**
 * BOB_COSTAS_SHARED_READ: on, true or 1 (any case) turns the shared read on; anything else (unset, blank,
 * malformed) is off, as for BOB_COSTAS_INPUT_SAMPLING. Off keeps today's handler byte for byte.
 */
export function sharedReadFromEnv(env: NodeJS.ProcessEnv = process.env): boolean {
  return ["on", "true", "1"].includes((env.BOB_COSTAS_SHARED_READ ?? "").trim().toLowerCase());
}

export const EARLY_STALE_SKIP_VAR = "BOB_COSTAS_EARLY_STALE_SKIP";

/** BOB_COSTAS_EARLY_STALE_SKIP: `on` or off (unset, empty, `off`); any other value refuses startup. */
export function earlyStaleSkipFromEnv(env: NodeJS.ProcessEnv = process.env): boolean {
  const raw = env[EARLY_STALE_SKIP_VAR];
  if (raw === undefined || raw === "" || raw === "off") return false;
  if (raw !== "on") throw new Error(`96bulls: ${EARLY_STALE_SKIP_VAR} must be on or off`);
  return true;
}

/** The skip reasons of `earlyStaleSkip`, distinct from the post-read `stale_revision`. */
export const SUPERSEDED_BEFORE_READ = "superseded_before_read";
export const POINTER_DELETED_BEFORE_READ = "pointer_deleted_before_read";

/** One primary-key read of the session's index row and this kind's summary row. */
const EARLY_STALE_SQL = `SELECT i.revision::text AS index_revision, (i.deleted_at IS NOT NULL) AS index_deleted,
          s.revision::text AS summary_revision
     FROM (SELECT 1) AS one
     LEFT JOIN sessions.session_index AS i
       ON i.org_id = $1 AND i.workspace_id = $2 AND i.harness = $3 AND i.session_id = $4 AND i.machine_id = $5
     LEFT JOIN sessions.session_summaries AS s
       ON s.org_id = $1 AND s.workspace_id = $2 AND s.harness = $3 AND s.session_id = $4 AND s.machine_id = $5 AND s.kind = $6`;

const idPart = (value: unknown): value is string => typeof value === "string" && value.length > 0 && value !== "unknown";

/**
 * The session identity the early check may key by, or null: every part present in BOTH the pointer and the
 * context (as every fan-out and sweep message carries them), non-empty, not the index's "unknown" placeholder,
 * and equal on both sides. Any missing or contradictory part means the delivery falls through to the normal
 * handler, which takes its identity from the manifest it reads.
 */
function agreedIdentity(message: StageMessage, pointer: RawPointer): string[] | null {
  const ctx = message.ctx;
  if (!idPart(ctx.orgId)) return null;
  const pairs: [unknown, unknown][] = [
    [pointer.workspaceId, ctx.workspaceId],
    [pointer.harness, ctx.harness],
    [pointer.sessionId, ctx.sessionId],
    [pointer.machineId, ctx.machineId],
  ];
  if (!pairs.every(([p, c]) => idPart(p) && idPart(c) && p === c)) return null;
  return [ctx.orgId, ...pairs.map(([p]) => p as string)];
}

/**
 * BOB_COSTAS_EARLY_STALE_SKIP: whether this delivery is already superseded, decided before anything is read.
 * Skips only on positive evidence, and only when the session's index row exists for the agreed identity
 * (org, workspace, harness, session, machine):
 *  - the index row holds a revision strictly newer than the job's (that revision's own fan-out carries it), or
 *  - the index row is a tombstone at or past the job's revision (the manifest it named was deleted), or
 *  - this kind's summary row holds a revision strictly newer than the job's (the pre-read `stale_revision`).
 * An equal summary revision is never skipped here: the delivery may still have to re-encrypt after a key
 * rotation, move the object beside a moved manifest, re-read after a cleared failure (notCurrentContent),
 * reconcile the directory projection or run a regeneration. A job without a safe-integer revision, without an
 * agreed identity (agreedIdentity), or whose session has no index row (an orphan summary row included)
 * proceeds exactly as before.
 */
async function earlyStaleSkip(
  db: HoopDb,
  kind: SummaryKind,
  message: StageMessage,
  pointer: RawPointer,
): Promise<{ status: "skipped"; reason: string } | null> {
  const revision = message.revision;
  if (typeof revision !== "number" || !Number.isSafeInteger(revision) || revision < 1) return null;
  const pk = agreedIdentity(message, pointer);
  if (!pk) return null;
  const row = (
    await db.query<{ index_revision: string | null; index_deleted: boolean | null; summary_revision: string | null }>(
      EARLY_STALE_SQL,
      [...pk, kind],
    )
  ).rows[0];
  // No index row: no evidence about the session at all (a summary row alone is an orphan); fall through.
  if (!row || row.index_revision === null) return null;
  const indexRevision = Number(row.index_revision);
  if (!Number.isSafeInteger(indexRevision)) return null;
  if (indexRevision > revision) return { status: "skipped", reason: SUPERSEDED_BEFORE_READ };
  if (row.index_deleted === true && indexRevision >= revision)
    return { status: "skipped", reason: POINTER_DELETED_BEFORE_READ };
  if (row.summary_revision !== null && Number(row.summary_revision) > revision)
    return { status: "skipped", reason: SUPERSEDED_BEFORE_READ };
  return null;
}

/** BOB_COSTAS_SHARED_READ_MIN_REMAINING_MS, default 60 s; a missing, malformed or out-of-range (1 s-600 s) value keeps it. */
export function sharedReadMinRemainingMs(
  deps: Pick<BobCostasDeps, "sharedReadMinRemainingMs">,
  env: NodeJS.ProcessEnv = process.env,
): number {
  if (deps.sharedReadMinRemainingMs !== undefined) return deps.sharedReadMinRemainingMs;
  const raw = env.BOB_COSTAS_SHARED_READ_MIN_REMAINING_MS?.trim();
  if (!raw || !/^\d{1,10}$/.test(raw)) return 60_000;
  const value = Number(raw);
  return value >= 1_000 && value <= 600_000 ? value : 60_000;
}

/** The delivery's lease budget: WORKER_LEASE_SECONDS read as the worker reads it (shared/env.ts integer, default 300 s). */
export function leaseBudgetMs(deps: Pick<BobCostasDeps, "leaseMs">, env: NodeJS.ProcessEnv = process.env): number {
  if (deps.leaseMs !== undefined) return deps.leaseMs;
  const seconds = Number(env.WORKER_LEASE_SECONDS);
  return (Number.isFinite(seconds) && seconds >= 0 ? seconds : 300) * 1000;
}

const SIBLING: Record<SummaryKind, SummaryKind> = { short: "long", long: "short" };

/** The pointer row the handler reads before it builds (today's query). */
type PointerRow = {
  content_sha256: string;
  revision: string;
  status: string;
  key_id: string | null;
  object_key: string | null;
  object_sha256: string | null;
};

const POINTER_ROW_SQL = `SELECT content_sha256, revision, status, key_id, object_key, object_sha256 FROM sessions.session_summaries
        WHERE org_id=$1 AND workspace_id=$2 AND harness=$3 AND session_id=$4 AND machine_id=$5 AND kind=$6`;

/**
 * Current only if it is the same revision and content and, when ready, under the current key
 * (after a rotation the summary is re-encrypted rather than stranded on the old key) and at
 * the object key beside this manifest (a session moved under a prefix is rebuilt there).
 */
function isCurrentRow<R extends PointerRow>(
  row: R | undefined,
  m: ManifestV1,
  currentKeyId: string,
  expectedKey: string,
): row is R {
  return (
    !!row &&
    Number(row.revision) === m.revision &&
    row.content_sha256 === m.raw.content_sha256 &&
    (row.status !== "ready" ||
      (row.key_id === currentKeyId && row.object_key === expectedKey))
  );
}

/** Which publish made a revision's summary ready (log.ts SUMMARY_PATH_VALUES). */
export type SummaryPath = "dedicated" | "shared_sibling";
/** Where the "summary first ready" line's upload time comes from (log.ts UPLOAD_TS_SOURCE_VALUES). */
export type UploadTsSource = "manifest_updated_at" | "none";

/**
 * The earliest upload time the latency line accepts (2020-01-01T00:00:00Z): anything at or before it (the epoch,
 * a pre-epoch or zeroed clock) is not a real upload time and is treated as no time at all.
 */
export const UPLOAD_TS_FLOOR_MS = Date.UTC(2020, 0, 1);

/**
 * The upload (ingest) time of this manifest revision, from what the handler already holds (no new read): the
 * manifest's top-level `updated_at`, which the writer of each revision stamps when it commits it (the ingest
 * writer's clock for a live upload, the client's for a courier upload, the backfill's opened_at for a backfill).
 * It is not `raw.updated_at`, which a backfill revision leaves at the earlier live write. The stage message
 * carries no enqueue time, so there is no other source: a value that is not a string, does not parse, is not
 * finite or is at or before UPLOAD_TS_FLOOR_MS is `none`, and no upload time or age is computed from it.
 * A time after the ready time (a writer clock ahead) is kept: it is a real reading, only its age is negative.
 */
export function uploadTimestamp(m: ManifestV1): { source: "manifest_updated_at"; ms: number } | { source: "none" } {
  const ms = typeof m.updated_at === "string" ? Date.parse(m.updated_at) : Number.NaN;
  return Number.isFinite(ms) && ms > UPLOAD_TS_FLOOR_MS ? { source: "manifest_updated_at", ms } : { source: "none" };
}

/**
 * Whether a ready publish is the FIRST ready summary of this kind for this revision and content: the pointer
 * row read before the build (the delivery's pre-read, or the sibling's lookup) was absent, not ready, or ready
 * for another revision or another content digest (a revision number can restart, so a re-upload may commit new
 * content at the same revision). A regeneration or a re-encryption of the same revision and content is not
 * first. No query of its own.
 */
function firstReadyForRevision(row: PointerRow | undefined, m: ManifestV1): boolean {
  return (
    !row ||
    row.status !== "ready" ||
    Number(row.revision) !== m.revision ||
    row.content_sha256 !== m.raw.content_sha256
  );
}

/**
 * The summary latency line: one per (session revision, kind) when its summary first becomes ready, emitted once
 * the publish has committed. Numbers, codes and enums only: never an org, workspace, session, machine or user
 * id, a key or any content. `age_ms` is ready minus upload (log.ts clamps it to one hour; ready_ts_ms -
 * upload_ts_ms is the unclamped figure). With an upload time ahead of the ready time (a writer clock ahead of
 * the worker's) the age is negative and log.ts drops it: the line keeps upload_ts_source=manifest_updated_at,
 * upload_ts_ms and ready_ts_ms, with no age_ms. With no usable upload time (uploadTimestamp `none`) the line
 * has upload_ts_source=none and ready_ts_ms only.
 */
function logSummaryFirstReady(kind: SummaryKind, m: ManifestV1, path: SummaryPath, readyAt: Date): void {
  const upload = uploadTimestamp(m);
  const readyMs = readyAt.getTime();
  log.info("summary first ready", {
    stage: `summary-${kind}`,
    kind,
    summary_path: path,
    revision: m.revision,
    upload_ts_source: upload.source,
    ...(upload.source === "none" ? {} : { upload_ts_ms: upload.ms, age_ms: readyMs - upload.ms }),
    ready_ts_ms: readyMs,
  });
}

/** What one publish needs beyond the kind and its outcome: the delivery, the session and its pointer row. */
interface PublishTarget {
  deps: BobCostasDeps;
  message: StageMessage;
  manifestKey: string;
  pk: unknown[];
  ids: { orgId: string; workspaceId: string };
  /** The coverage flags in force for this delivery (null: today's queries only). */
  regen: BobCostasRegen | null;
  /** This kind's pointer row as read before the outcome was built: the content-quarantine guard's snapshot. */
  row: PointerRow | undefined;
  /**
   * BOB_COSTAS_SHARED_READ only (a sibling, or a delivery with the flag on): the current key id. Under the lock a
   * ready publish then stands down (summary_current) when this kind's row is already current at this manifest:
   * a concurrent same-revision winner keeps its object, pointer and directory entry exactly.
   */
  currentKeyId?: string;
  /** A shared-read sibling only: the time its publish must end by (publishSibling). */
  until?: SiblingDeadline;
}

const siblingDeadlinePassed = () =>
  new PipelineError("summary_sibling_deadline", "the shared-read sibling passed its deadline", true);

/** How often a raced await looks at the delivery's clock. */
const SIBLING_DEADLINE_POLL_MS = 100;

/**
 * A shared-read sibling's one absolute deadline: `at`, on the delivery's clock `now` (ms). It is checked before
 * every step and every write, and raced against every await: the clock is polled, so a hung await (a held
 * lookup, a stalled store call) rejects as soon as the deadline passes and the delivery settles regardless.
 */
class SiblingDeadline {
  readonly #abort = new AbortController();
  constructor(readonly at: number, readonly now: () => number) {}
  /** Aborted once the deadline is seen to pass or the caller abandons: stops writeSummaryObject's store calls. */
  get signal(): AbortSignal {
    return this.#abort.signal;
  }
  abandon(): void {
    if (!this.#abort.signal.aborted) this.#abort.abort(siblingDeadlinePassed());
  }
  passed(): boolean {
    if (this.#abort.signal.aborted) return true;
    if (this.now() < this.at) return false;
    this.abandon();
    return true;
  }
  /** What is left, in ms (at least 1, for a timeout setting). */
  left(): number {
    return Math.max(1, Math.ceil(this.at - this.now()));
  }
  check(): void {
    if (this.passed()) throw siblingDeadlinePassed();
  }
  race<T>(work: Promise<T>): Promise<T> {
    // An abandoned await's late failure is not an unhandled rejection.
    work.catch(() => undefined);
    return new Promise<T>((resolve, reject) => {
      let timer: ReturnType<typeof setTimeout> | undefined;
      let settled = false;
      const tick = () => {
        if (settled) return;
        if (this.passed()) {
          settled = true;
          reject(siblingDeadlinePassed());
          return;
        }
        timer = setTimeout(tick, Math.min(SIBLING_DEADLINE_POLL_MS, this.left()));
      };
      tick();
      work.then(
        (value) => { settled = true; clearTimeout(timer); resolve(value); },
        (err) => { settled = true; clearTimeout(timer); reject(err); },
      );
    });
  }
}

type PooledClient = pg.PoolClient;

/** A pool checkout bounded by the deadline; a client that arrives after it is released at once. */
async function checkoutBy(db: HoopDb, until: SiblingDeadline): Promise<PooledClient> {
  const pending = db.pool.connect();
  try {
    return await until.race(pending);
  } catch (err) {
    pending.then((late) => late.release(), () => undefined);
    throw err;
  }
}

/** The statements of a transaction, as publishOutcome runs them. */
type TxQuery = { query<R = Record<string, unknown>>(text: string, params?: unknown[]): Promise<{ rows: R[] }> };

/**
 * A sibling's transaction: before every statement the deadline is checked and the transaction's lock_timeout and
 * statement_timeout are set to what is left (local to the transaction: the pooled connection is left as it was),
 * and every statement is raced against the deadline.
 */
function boundedClient(client: PooledClient, until: SiblingDeadline): TxQuery {
  const raw = client as unknown as TxQuery;
  return {
    async query<R>(text: string, params?: unknown[]) {
      until.check();
      if (text !== "BEGIN" && text !== "ROLLBACK") {
        await until.race(raw.query("SELECT set_config('lock_timeout', $1, true), set_config('statement_timeout', $1, true)", [
          String(until.left()),
        ]));
        until.check();
      }
      return until.race(raw.query<R>(text, params));
    },
  };
}

/**
 * End a sibling's transaction without waiting on its connection (a hung statement may hold it): the rollback is
 * sent, and the connection is closed instead of returned to the pool, so the server rolls back whatever is open.
 */
function abandon(client: PooledClient): void {
  (client as unknown as TxQuery).query("ROLLBACK").catch(() => undefined);
  client.release(true);
}

/**
 * The store timeout per call for a sibling's object write: writeSummaryObject makes at most 4 attempts of up to
 * 3 calls (head, the stored digest, put), so 12 calls of this length fit in what is left (5 s at most, as default).
 */
const siblingStoreTimeoutMs = (until: SiblingDeadline) => Math.max(100, Math.min(5_000, Math.floor(until.left() / 12)));

/**
 * Publish one kind's outcome: the encrypted record, the `session_summaries` upsert under the per-session
 * advisory lock, then (for `short`) the directory projection, with the content-quarantine guard on both.
 * The one publish path, for a delivery's own kind and for a shared-read sibling alike. Returns the
 * skipped result when the publish stood down (a newer revision, or a concurrent same-revision success),
 * null when it published.
 */
async function publishOutcome(
  kind: SummaryKind,
  outcome: Outcome,
  m: ManifestV1,
  t: PublishTarget,
): Promise<{ status: "skipped"; reason: string } | null> {
  const { deps, message, pk, ids, regen, row, until } = t;
  const s = m.session;
  const loc = sessionLocation(m, t.manifestKey);
  const key = summaryObjectKey(loc, kind);
  const current = { revision: m.revision, manifestSha256: manifestSha256(m) };
  const record: SummaryRecord = {
    v: 1,
    kind,
    revision: m.revision,
    status: outcome.status,
    ...(outcome.status === "ready"
      ? {
          summary: outcome.summary!,
          model: outcome.model!,
          source_content_sha256: m.raw.content_sha256,
          ...(outcome.input ? { input_truncated: true as const } : {}),
          ...(outcome.turnsDropped ? { turns_sampled: true as const } : {}),
        }
      : {}),
    built_at: (deps.now?.() ?? new Date()).toISOString(),
    trace_id: m.trace_id,
  };
  const ctx = ctxOf(message);

  const client = until ? await checkoutBy(deps.db, until) : await deps.db.pool.connect();
  // A sibling's statements are bounded by its deadline; every other publish runs them on the client as is.
  const tx: TxQuery = until ? boundedClient(client, until) : (client as unknown as TxQuery);
  let published: { sha256: string; keyId: string } | undefined;
  let abandoned = false;
  let committedReadyAt: Date | undefined;
  try {
    await tx.query("BEGIN");
    await tx.query(
      "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
      [`96bulls:summary:${key}`],
    );
    // Under the lock, a newer revision may have published meanwhile: it owns the object.
    const locked = regen
      ? await tx.query<{ revision: string; degraded: boolean; attempts: number; config_hash: string | null }>(
          `SELECT revision, degraded, attempts, config_hash FROM sessions.session_summaries
              WHERE org_id=$1 AND workspace_id=$2 AND harness=$3 AND session_id=$4 AND machine_id=$5 AND kind=$6`,
          [...pk, kind],
        )
      : await tx.query<{ revision: string }>(
          `SELECT revision FROM sessions.session_summaries
          WHERE org_id=$1 AND workspace_id=$2 AND harness=$3 AND session_id=$4 AND machine_id=$5 AND kind=$6`,
          [...pk, kind],
        );
    if (locked.rows[0] && Number(locked.rows[0].revision) > m.revision) {
      await tx.query("ROLLBACK");
      return { status: "skipped", reason: "stale_revision" };
    }
    // BOB_COSTAS_SHARED_READ: a same-revision winner that published after this build's pre-read snapshot (the
    // kind's own delivery, or a shared build from the other kind) stands. Writing here would reuse its object
    // (writeSummaryObject) under this build's tokens and directory text: nothing is written at all.
    if (t.currentKeyId !== undefined && outcome.status === "ready") {
      const winner = (await tx.query<PointerRow>(POINTER_ROW_SQL, [...pk, kind])).rows[0];
      if (isCurrentRow(winner, m, t.currentKeyId, String(key))) {
        await tx.query("ROLLBACK");
        return { status: "skipped", reason: "summary_current" };
      }
    }
    // A sibling whose deadline passed while it waited for the lock writes nothing (checked before the object;
    // every later statement, the upsert and COMMIT included, is checked again by boundedClient).
    if (until) until.check();
    // A content quarantine from a read (summary_input_incomplete / summary_input_unreadable) never undoes a
    // concurrent success: if a ready summary of this same revision was published after this delivery's pre-read
    // snapshot (it was not there, or it is a different object), that publication stands and nothing changes.
    // Only these outcomes run the extra read, so every other path's queries are byte-identical to main.
    if (outcome.failAfterPublish && locked.rows[0] && Number(locked.rows[0].revision) === m.revision) {
      const cur = (await tx.query<{ status: string; object_sha256: string | null }>(
        `SELECT status, object_sha256 FROM sessions.session_summaries
            WHERE org_id=$1 AND workspace_id=$2 AND harness=$3 AND session_id=$4 AND machine_id=$5 AND kind=$6`,
        [...pk, kind],
      )).rows[0];
      if (cur?.status === "ready" &&
          (!row || row.status !== "ready" || Number(row.revision) !== m.revision || row.object_sha256 !== cur.object_sha256)) {
        await tx.query("ROLLBACK");
        return { status: "skipped", reason: "summary_current" };
      }
    }
    if (outcome.status === "ready") {
      const write = writeSummaryObject({
        store: deps.store,
        keyring: deps.keyring,
        ids,
        key,
        record,
        current,
        ...(until ? { storeTimeoutMs: siblingStoreTimeoutMs(until) } : {}),
        // An object of this revision holding another completion, under the publication lock (never reached by a
        // sibling: createOnly returns before any reuse decision):
        // - This delivery's own pre-read named those bytes: it read that summary and chose to supersede it (a
        //   regeneration: retry_backoff, config_changed; a current row is otherwise skipped before any build).
        //   The bytes are reused as they are, as on main, never overwritten: the committed row names them, and
        //   an in-place overwrite followed by a failed upsert would leave that row unreadable. (A new immutable
        //   object per completion would let the regeneration publish its text, but the read API's summary
        //   fallback derives the stable key and the GCP write condition allows only the stable names.)
        // - Otherwise a committed pointer naming them is a same-revision winner that published after this
        //   delivery's pre-read: kept, and this delivery writes nothing (summary_current).
        // - Otherwise (no pointer, or one naming other bytes) they are an orphan: replaced.
        // The read runs only in this case, on this transaction, so every other path's queries are unchanged.
        onMismatch: async (storedSha256) => {
          if (row && Number(row.revision) === m.revision && row.object_sha256 === storedSha256) return "reuse";
          const live = (await tx.query<{ status: string; object_key: string | null; object_sha256: string | null }>(
            `SELECT status, object_key, object_sha256 FROM sessions.session_summaries
                WHERE org_id=$1 AND workspace_id=$2 AND harness=$3 AND session_id=$4 AND machine_id=$5 AND kind=$6`,
            [...pk, kind],
          )).rows[0];
          return live?.status === "ready" && live.object_key === String(key) && live.object_sha256 === storedSha256 ? "live" : "replace";
        },
        // The same deadline inside the write: once it passes (or the sibling is abandoned) the conditional-write
        // loop makes no further store call, so it never replaces another job's object outside the lock.
        ...(until ? { cancel: until } : {}),
        // A sibling only creates: it never dispatches an If-Match replacement of an object at the stable key (a
        // PUT that could land after its deadline, under a live pointer). The kind's own delivery replaces it.
        ...(until ? { createOnly: true } : {}),
      });
      const written = until ? await until.race(write) : await write;
      // A sibling's object write that returned after its deadline: no upsert and no commit follow.
      if (until) until.check();
      if (written.outcome !== "written") {
        await tx.query("ROLLBACK");
        return {
          status: "skipped",
          reason: written.outcome === "exists" ? "summary_object_exists" : written.outcome === "live" ? "summary_current" : "stale_revision",
        };
      }
      published = { sha256: written.sha256, keyId: written.keyId };
    } else {
      // Overwrite any earlier summary with a text-free record; create nothing otherwise.
      await clearSummaryObject({
        store: deps.store,
        keyring: deps.keyring,
        ids,
        key,
        record,
        current,
      });
    }
    const upsertParams = [
      ...pk,
      kind,
      ctx.session_uuid ?? null,
      m.trace_id,
      m.revision,
      outcome.failAfterPublish ? notCurrentContent(m.raw.content_sha256) : m.raw.content_sha256,
      outcome.status,
      published ? String(key) : null,
      published?.sha256 ?? null,
      published?.keyId ?? null,
      outcome.tokensIn,
      outcome.tokensOut,
    ];
    if (regen) {
      // Coverage: the turns this summary covers, and the retry state of a model fallback. Attempts
      // count consecutive retryable fallbacks under one config (a config change starts again at 0);
      // failure n of L waits backoff[n-1], failure L+1 is terminal (next_retry_at NULL).
      const prior = (locked.rows[0] ?? null) as unknown as { degraded: boolean; attempts: number; config_hash: string | null } | null;
      const { retry } = regen.settings;
      // degraded marks published extractive text a later run may improve (retry or config change);
      // the attempt counter and next_retry_at move only with the retry flag on.
      const degraded =
        outcome.status === "ready" && outcome.fallbackReason !== undefined && RETRYABLE_FALLBACKS.has(outcome.fallbackReason);
      const retryable = retry.enabled && degraded;
      const priorAttempts =
        prior && prior.degraded && (!retry.configReset || prior.config_hash === regen.configHash) ? Number(prior.attempts) : 0;
      const attempts = retryable ? clampAttempts(priorAttempts + 1) : 0;
      const nextRetry = retryable ? nextRetryAt(attempts, retry.backoffSeconds, deps.now?.() ?? new Date()) : null;
      await tx.query(
        `INSERT INTO sessions.session_summaries
             (org_id, workspace_id, harness, session_id, machine_id, kind, session_uuid, trace_id, revision,
              content_sha256, status, object_key, object_sha256, key_id, tokens_in, tokens_out, generated_at,
              covered_turns, failure_code, degraded, attempts, next_retry_at, config_hash, pipeline_version)
           VALUES ($1,$2,$3,$4,$5,$6,$7::uuid,$8::uuid,$9,$10,$11,$12,$13,$14,$15,$16, now(),
                   $17::integer, $18, $19::boolean, $20::smallint, $21::timestamptz, $22, $23)
           ON CONFLICT (org_id, workspace_id, harness, session_id, machine_id, kind) DO UPDATE SET
             session_uuid = coalesce(excluded.session_uuid, sessions.session_summaries.session_uuid),
             trace_id = excluded.trace_id, revision = excluded.revision, content_sha256 = excluded.content_sha256,
             status = excluded.status, object_key = excluded.object_key, object_sha256 = excluded.object_sha256,
             key_id = excluded.key_id, tokens_in = excluded.tokens_in, tokens_out = excluded.tokens_out, generated_at = now(),
             covered_turns = excluded.covered_turns, failure_code = excluded.failure_code, degraded = excluded.degraded,
             attempts = excluded.attempts, next_retry_at = excluded.next_retry_at, config_hash = excluded.config_hash,
             pipeline_version = excluded.pipeline_version`,
        [
          ...upsertParams,
          outcome.turns ?? null,
          outcome.fallbackReason ?? null,
          degraded,
          attempts,
          nextRetry ? nextRetry.toISOString() : null,
          regen.configHash,
          BOB_COSTAS_PIPELINE_VERSION,
        ],
      );
    } else await tx.query(
      `INSERT INTO sessions.session_summaries
           (org_id, workspace_id, harness, session_id, machine_id, kind, session_uuid, trace_id, revision,
            content_sha256, status, object_key, object_sha256, key_id, tokens_in, tokens_out, generated_at)
         VALUES ($1,$2,$3,$4,$5,$6,$7::uuid,$8::uuid,$9,$10,$11,$12,$13,$14,$15,$16, now())
         ON CONFLICT (org_id, workspace_id, harness, session_id, machine_id, kind) DO UPDATE SET
           session_uuid = coalesce(excluded.session_uuid, sessions.session_summaries.session_uuid),
           trace_id = excluded.trace_id, revision = excluded.revision, content_sha256 = excluded.content_sha256,
           status = excluded.status, object_key = excluded.object_key, object_sha256 = excluded.object_sha256,
           key_id = excluded.key_id, tokens_in = excluded.tokens_in, tokens_out = excluded.tokens_out, generated_at = now()`,
      upsertParams,
    );
    await tx.query("COMMIT");
    // The ready time of the summary latency line: the handler's clock at commit.
    if (outcome.status === "ready" && firstReadyForRevision(row, m)) committedReadyAt = deps.now?.() ?? new Date();
  } catch (err) {
    if (until) {
      // The sibling is over: anything of it still running (an object write's retry loop) stops.
      until.abandon();
      abandoned = true;
      abandon(client);
    } else await client.query("ROLLBACK").catch(() => undefined);
    throw err;
  } finally {
    if (!abandoned) client.release();
  }
  // The revision's summary is ready from the COMMIT above, whatever the directory projection below does.
  if (committedReadyAt) logSummaryFirstReady(kind, m, until ? "shared_sibling" : "dedicated", committedReadyAt);
  // G6: the short summary also feeds the tenant-scoped directory search. The writer
  // re-scrubs and bounds it and records provenance; a refused summary is logged by
  // reason only (the encrypted object above is unaffected), and any other summary
  // status clears a stale one.
  if (kind === "short") {
    const directory = deps.directory ?? sqlShortSummaryDirectory(deps.db);
    const dirKey = {
      orgId: message.ctx.orgId,
      workspaceId: s.workspace_id,
      harness: s.harness,
      sessionId: canonicalManifestIdentity(m).sessionId,
    };
    // A content quarantine's clear runs under the same publication lock and only if the row is still not ready:
    // a ready summary published after this delivery committed keeps its directory projection. Every other
    // outcome publishes or clears as on main.
    if (outcome.failAfterPublish) {
      const guard = await deps.db.pool.connect();
      try {
        await guard.query("BEGIN");
        await guard.query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", [`96bulls:summary:${key}`]);
        const now = await guard.query<{ status: string; revision: string }>(
          `SELECT status, revision FROM sessions.session_summaries
              WHERE org_id=$1 AND workspace_id=$2 AND harness=$3 AND session_id=$4 AND machine_id=$5 AND kind=$6`,
          [...pk, kind],
        );
        const r0 = now.rows[0];
        // The clear runs on this locked transaction's own connection (a one-slot pool must not deadlock), unless a
        // directory was injected.
        const lockedDirectory = deps.directory ?? sqlShortSummaryDirectory(guard as unknown as HoopDb);
        if (!r0 || r0.status !== "ready") await publishShortSummary(lockedDirectory, dirKey, null, m.trace_id);
        await guard.query("COMMIT");
      } catch (err) {
        await guard.query("ROLLBACK").catch(() => undefined);
        throw err;
      } finally {
        guard.release();
      }
    } else if (until) {
      // A sibling's projection: skipped once its deadline has passed (the short delivery's summary_current path
      // reconciles the directory from the published object), and otherwise bounded by it.
      if (until.passed()) {
        log.info("summary sibling directory deferred", { stage: "summary-short", kind, reason: "lease_budget" });
        return null;
      }
      const ready = { summary: outcome.summary!, model: outcome.model!, generatedAt: new Date(record.built_at) };
      if (deps.directory) await until.race(publishShortSummary(deps.directory, dirKey, ready, m.trace_id));
      else {
        const projection = await checkoutBy(deps.db, until);
        try {
          const ptx = boundedClient(projection, until);
          await ptx.query("BEGIN");
          await publishShortSummary(sqlShortSummaryDirectory(ptx as unknown as HoopDb), dirKey, ready, m.trace_id);
          await ptx.query("COMMIT");
        } catch (err) {
          abandon(projection);
          throw err;
        }
        projection.release();
      }
    } else await publishShortSummary(
      directory,
      dirKey,
      outcome.status === "ready"
        ? {
            summary: outcome.summary!,
            model: outcome.model!,
            generatedAt: new Date(record.built_at),
          }
        : null,
      m.trace_id,
    );
  }
  return null;
}

/** The part of a sibling's deadline kept for its publish (lock wait, object write, upsert, directory). */
export const SIBLING_PUBLISH_RESERVE_MS = 20_000;

/**
 * BOB_COSTAS_SHARED_READ: after this delivery published its own kind from a digest, build the other kind from
 * that same digest and publish it through publishOutcome, so the sibling delivery finds its row current and
 * skips without reading the session. Only when the sibling is due (absent or not current by the same rule as
 * the delivery's own row; never over a newer revision). Never throws: any failure is logged by code and the
 * sibling delivery then runs as today.
 *
 * Deadline. The delivery's own kind is already published; this optional work must never hold its settlement
 * past the lease. One absolute deadline, the floor (`until`: lease end - BOB_COSTAS_SHARED_READ_MIN_REMAINING_MS,
 * which keeps that reserve for settling the delivery), bounds every step: the pool checkouts, the lookup (its own
 * transaction), the model call, the object write, every statement and the directory projection. Each await is
 * raced against it (SiblingDeadline polls the delivery's clock), each statement runs with lock_timeout and
 * statement_timeout set to what is left, and the deadline is checked again before every write step: before the
 * object write, after it, before the upsert, before COMMIT and before the projection. Past it, the transaction is
 * abandoned (its connection closed, never committed) and the delivery settles without waiting. The model call and
 * the publish also start only before `writeBy` = floor - SIBLING_PUBLISH_RESERVE_MS (checked before and after the
 * lookup, and after the model call), and a model call still running at writeBy is abandoned.
 *
 * What an abandoned await may still do after the delivery returns: a model call finishes into nothing; a statement
 * on a closed connection never commits; an object PUT already sent may still land, as an orphan with no pointer.
 * The sibling only creates (writeSummaryObject createOnly): where any object is already at the key (a published
 * summary a live pointer references, or an orphan), it writes nothing and skips (summary_object_exists), so it never
 * dispatches an If-Match replacement that could land after its deadline. The kind's own delivery replaces that object
 * synchronously under its lock: an object of another completion is reused only when it is its own committed
 * summary (a regeneration), kept when a committed winner names it, and otherwise (an orphan) replaced
 * (writeSummaryObject onMismatch).
 */
async function publishSibling(
  kind: SummaryKind,
  digest: SessionDigest,
  m: ManifestV1,
  t: Omit<PublishTarget, "row" | "regen" | "until"> & { currentKeyId: string; nowMs: () => number; until: SiblingDeadline },
): Promise<void> {
  const sibling = SIBLING[kind];
  const stage = `summary-${sibling}`;
  const { until } = t;
  const writeBy = until.at - SIBLING_PUBLISH_RESERVE_MS;
  const late = (step: string) => {
    if (t.nowMs() < writeBy) return false;
    log.info("summary sibling not built", { stage, kind: sibling, reason: "lease_budget", state: step });
    return true;
  };
  try {
    if (late("before_lookup")) return;
    // The lookup runs in its own transaction, bounded like the publish (checkout, timeouts, race).
    const lookup = await checkoutBy(t.deps.db, until);
    let row: PointerRow | undefined;
    try {
      const ltx = boundedClient(lookup, until);
      await ltx.query("BEGIN");
      row = (await ltx.query<PointerRow>(POINTER_ROW_SQL, [...t.pk, sibling])).rows[0];
      await ltx.query("COMMIT");
    } catch (err) {
      abandon(lookup);
      throw err;
    }
    lookup.release();
    if (row && Number(row.revision) > m.revision) {
      log.info("summary sibling not built", { stage, kind: sibling, reason: "stale_revision" });
      return;
    }
    const expectedKey = summaryObjectKey(sessionLocation(m, t.manifestKey), sibling);
    if (isCurrentRow(row, m, t.currentKeyId, expectedKey)) {
      log.info("summary sibling not built", { stage, kind: sibling, reason: "summary_current" });
      return;
    }
    // The lookup itself may have used the budget up.
    if (late("before_model")) return;
    const outcome = await new SiblingDeadline(writeBy, t.nowMs)
      .race(outcomeFromDigest(sibling, digest, m, t.deps, t.message.ctx.orgId))
      .catch((err) => {
        if (err instanceof PipelineError && err.code === "summary_sibling_deadline") return null;
        throw err;
      });
    if (!outcome) {
      log.info("summary sibling not built", { stage, kind: sibling, reason: "lease_budget", state: "model_abandoned" });
      return;
    }
    if (late("before_publish")) return;
    // Regeneration flags are off whenever a sibling is built: today's queries only.
    const skipped = await publishOutcome(sibling, outcome, m, {
      ...t,
      regen: null,
      row,
      until,
    });
    // Ids, counts and statuses only: never the summary or the model's output.
    log.info("bob costas summary", {
      stage,
      kind: sibling,
      status: skipped ? skipped.status : outcome.status,
      reason: skipped ? skipped.reason : "shared_read",
      model_id: outcome.model,
      tokens_in: outcome.tokensIn,
      tokens_out: outcome.tokensOut,
      trace_id: m.trace_id,
      revision: m.revision,
      session_uuid: ctxOf(t.message).session_uuid,
      count: outcome.records,
    });
  } catch (err) {
    // A code only: the delivery's own summary is committed and its result stands.
    log.warn("summary sibling build failed", {
      stage,
      kind: sibling,
      error_code: err instanceof PipelineError ? err.code : "summary_sibling_failed",
    });
  }
}

export function bobCostasHandler(
  kind: SummaryKind,
  deps: BobCostasDeps,
): StageHandler {
  const regenConfig = deps.regen === undefined ? bobCostasRegenFromEnv() : deps.regen;
  const coverage = regenConfig && regenActive(regenConfig.settings) ? regenConfig : null;
  // The shared read is off whenever any regeneration flag is set: coverage, retry and config decisions stay on
  // each kind's own delivery.
  const sharedRead = (deps.sharedRead ?? sharedReadFromEnv()) && regenConfig === null;
  const minRemainingMs = sharedRead ? sharedReadMinRemainingMs(deps) : 0;
  const leaseMs = sharedRead ? leaseBudgetMs(deps) : 0;
  // BOB_COSTAS_EARLY_STALE_SKIP (default off: no extra query); a malformed value refuses startup.
  const early = deps.earlyStaleSkip ?? earlyStaleSkipFromEnv();
  return async (message, recorder, attempt) => {
    const pointer = message.payload as RawPointer;
    if (!pointer || typeof pointer.manifestKey !== "string")
      throw new PipelineError(
        "invalid_pointer",
        `summary-${kind} payload is not a raw pointer`,
        false,
      );
    // Before any manifest, chunk, keyring or model call: a delivery a newer revision already superseded is
    // acknowledged as skipped, in one indexed read instead of a whole session read.
    if (early) {
      const superseded = await earlyStaleSkip(deps.db, kind, message, pointer);
      if (superseded) return superseded;
    }
    // The manifest GET runs before any chunk read: bound it by BOB_COSTAS_READ_DEADLINE_MS of elapsed
    // wall time, so a stalled manifest read fails as summary_read_deadline (retryable) instead of holding
    // the delivery until liveness kills the pod. A timer, not deps.now: the GET's
    // stall is real time whatever clock the digest uses.
    const nowMs = deps.now ? () => deps.now!().getTime() : Date.now;
    const startedAt = nowMs();
    const deadlineAt = startedAt + readDeadlineMs(deps);
    // The deadline cancels the manifest read itself (a stalled body is released, not left locked), and the
    // budget is checked again once the read resolves: a result (even null) that lands after deadlineAt is a
    // retryable timeout, never consumed as manifest_missing or a manifest.
    const abort = new AbortController();
    let read;
    try {
      read = await boundedByReadDeadline(deps.reader.read(pointer.manifestKey, { signal: abort.signal }), { deadlineAt, attempt, now: nowMs });
    } catch (err) {
      abort.abort(err);
      throw err;
    }
    if (nowMs() > deadlineAt) {
      abort.abort();
      throw new PipelineError("summary_read_deadline", "the summary input read passed its deadline", true);
    }
    if (!read) return { status: "skipped", reason: "manifest_missing" };
    const m = read.manifest;
    const s = m.session;
    const pk = [
      message.ctx.orgId,
      s.workspace_id,
      s.harness,
      s.session_id,
      s.machine_id,
    ];
    // With a coverage flag on and hoopdb 0006 applied, the row also carries the coverage columns;
    // otherwise (flags off, or the migration not yet applied) the query is today's, unchanged.
    const regen =
      coverage && (await hasColumns(deps.db, "sessions.session_summaries", SUMMARY_COVERAGE_COLUMNS)) ? coverage : null;
    const existing = regen
      ? await deps.db.query<PointerRow & CoverageRow>(
          `SELECT content_sha256, revision, status, key_id, object_key, object_sha256,
                  covered_turns, failure_code, degraded, attempts, next_retry_at, config_hash, pipeline_version
             FROM sessions.session_summaries
            WHERE org_id=$1 AND workspace_id=$2 AND harness=$3 AND session_id=$4 AND machine_id=$5 AND kind=$6`,
          [...pk, kind],
        )
      : await deps.db.query<PointerRow>(POINTER_ROW_SQL, [...pk, kind]);
    const row = existing.rows[0];
    if (row && Number(row.revision) > m.revision)
      return { status: "skipped", reason: "stale_revision" };
    const ids = { orgId: message.ctx.orgId, workspaceId: s.workspace_id };
    const currentKeyId = (await deps.keyring.currentKey(ids)).keyId;
    const expectedKey = summaryObjectKey(
      sessionLocation(m, pointer.manifestKey),
      kind,
    );
    const isCurrent = isCurrentRow(row, m, currentKeyId, expectedKey);
    // Flags (1), (2), (2b): a current row may still be due (uncovered turns, a retry, a config change).
    const due =
      isCurrent && regen
        ? await regenDue(regen, row as PointerRow & CoverageRow, m, deps, pointer.manifestKey, pk, kind, deps.now?.() ?? new Date(), attempt ?? 1, deadlineAt)
        : null;
    // A quarantined read found by the coverage check (an envelope session not readable whole, or a capped
    // read with no record): the same guarded quarantine as a delivery read, without a second read.
    const forcedQuarantine = due && "quarantine" in due ? due.quarantine : null;
    if (isCurrent && !due) {
      // The encrypted object and pointer are current, but a previous run may have
      // failed after COMMIT and before the directory write. Reconcile the directory
      // from the published object on every retry.
      if (kind === "short") {
        const directory = deps.directory ?? sqlShortSummaryDirectory(deps.db);
        const dirKey = {
          orgId: message.ctx.orgId,
          workspaceId: s.workspace_id,
          harness: s.harness,
          sessionId: canonicalManifestIdentity(m).sessionId,
        };
        if (row.status !== "ready") {
          await publishShortSummary(directory, dirKey, null, m.trace_id);
        } else {
          // Always authenticate and republish the current object, even when the row
          // already holds a summary: it may be an older revision's text left behind by
          // a failed write. writeShortSummary's generated_at fence makes this idempotent
          // and never lets an older object replace a newer one.
          // Integrity failures are permanent: clear first (no possibly stale text stays
          // searchable), then fail non-retryably so the message goes to the DLQ instead
          // of retrying forever.
          const integrity = async (message: string): Promise<never> => {
            // Ids and hashes only: the object key is a path, so it is logged as its SHA-256.
            log.warn("short summary object integrity failure; dead-lettering", {
              stage: "summary-short",
              error_code: "summary_object_integrity",
              retryable: false,
              org_id: dirKey.orgId,
              workspace_id: dirKey.workspaceId,
              harness: dirKey.harness,
              session_id: dirKey.sessionId,
              machine_id: s.machine_id,
              revision: m.revision,
              trace_id: m.trace_id,
              key_sha256: row.object_key
                ? createHash("sha256").update(row.object_key).digest("hex")
                : undefined,
            });
            await publishShortSummary(directory, dirKey, null, m.trace_id);
            throw new PipelineError("summary_object_integrity", message, false);
          };
          if (!row.object_key || !row.object_sha256)
            await integrity("a ready short summary pointer has no object");
          let published: SummaryRecord | null;
          try {
            published = await readSummaryObject({
              store: deps.store,
              keyring: deps.keyring,
              ids,
              key: row.object_key!,
              sha256: row.object_sha256!,
              kind,
              revision: m.revision,
            });
          } catch (err) {
            // Record the original failure first, so a failing clear cannot mask it. Then
            // clear (best effort) and rethrow the original error with its own retry
            // class: a transient store error retries; a non-retryable keyring error (an
            // unknown or retired key id) dead-letters instead of looping.
            const original = err instanceof PipelineError ? err : null;
            log.warn("short summary object read failed", {
              stage: "summary-short",
              error_code: original?.code ?? "summary_object_read_failed",
              retryable: original?.retryable ?? true,
              session_id: dirKey.sessionId,
              revision: m.revision,
              trace_id: m.trace_id,
            });
            try {
              await publishShortSummary(directory, dirKey, null, m.trace_id);
            } catch (clearErr) {
              log.warn("short summary clear after read failure also failed", {
                stage: "summary-short",
                error_code:
                  clearErr instanceof PipelineError
                    ? clearErr.code
                    : "summary_directory_clear_failed",
                session_id: dirKey.sessionId,
                trace_id: m.trace_id,
              });
            }
            throw err;
          }
          if (
            published?.status !== "ready" ||
            !published.summary ||
            !published.model
          ) {
            return await integrity(
              "the current short summary object is missing or cannot be authenticated",
            );
          }
          await publishShortSummary(
            directory,
            dirKey,
            {
              summary: published.summary,
              model: published.model,
              generatedAt: new Date(published.built_at),
            },
            m.trace_id,
          );
        }
      }
      return { status: "skipped", reason: "summary_current" };
    }

    const built: { outcome: Outcome; digest?: SessionDigest } = forcedQuarantine
      ? { outcome: { status: "quarantined", tokensIn: 0, tokensOut: 0, records: 0, failAfterPublish: forcedQuarantine } }
      : await buildOutcome(kind, m, deps, pointer.manifestKey, message.ctx.orgId, attempt ?? 1, deadlineAt);
    const outcome = built.outcome;
    const ctx = ctxOf(message);
    const target = { deps, message, manifestKey: pointer.manifestKey, pk, ids };
    // With BOB_COSTAS_SHARED_READ on, a ready publish also stands down under the lock for a same-revision
    // winner that published after this delivery's pre-read (a shared build from the other kind's delivery).
    const skipped = await publishOutcome(kind, outcome, m, { ...target, regen, row, ...(sharedRead ? { currentKeyId } : {}) });
    if (skipped) return skipped;
    // Ids, counts and statuses only: never the summary or the model's output.
    recorder.log.info("summary written", {
      kind,
      status: outcome.status,
      tokens_in: outcome.tokensIn,
      tokens_out: outcome.tokensOut,
    });
    // Why this run regenerated, when a regeneration flag caused it (closed set; absent otherwise).
    let regenerationReason: RegenReason | undefined = due && "reason" in due ? due.reason : undefined;
    if (!regenerationReason && regen) {
      const queued = reasonFromWorkKey((message as { workKey?: unknown }).workKey);
      const prior = row as (PointerRow & CoverageRow) | undefined;
      if (queued === "retry_backoff" || queued === "config_changed") regenerationReason = queued;
      else if (
        regen.settings.turns.enabled &&
        prior?.covered_turns != null &&
        outcome.turns !== undefined &&
        outcome.turns - Number(prior.covered_turns) >= regen.settings.turns.threshold
      )
        regenerationReason = "turns_gained";
      else if (queued === "turns")
        regenerationReason =
          (await sessionQuiet(deps, pk, regen.settings.turns.idleSeconds, deps.now?.() ?? new Date())) ?? undefined;
    }
    log.info("bob costas summary", {
      stage: `summary-${kind}`,
      kind,
      status: outcome.status,
      model_id: outcome.model,
      tokens_in: outcome.tokensIn,
      tokens_out: outcome.tokensOut,
      trace_id: m.trace_id,
      revision: m.revision,
      session_uuid: ctx.session_uuid,
      count: outcome.records,
      // Counts only: how much of a capped session the digest read, and how many turns it kept.
      ...(outcome.input
        ? {
            reason: "input_truncated",
            chunks_read: outcome.input.chunksRead,
            chunks_total: outcome.input.chunksTotal,
            bytes_read: outcome.input.bytesRead,
            names_dropped: outcome.input.namesDropped,
          }
        : {}),
      ...(outcome.turnsDropped ? { turns_dropped: outcome.turnsDropped } : {}),
      ...(outcome.failAfterPublish ? { reason: outcome.failAfterPublish, error_code: outcome.failAfterPublish, retryable: false } : {}),
      ...(regenerationReason ? { regeneration_reason: regenerationReason } : {}),
    });
    if (outcome.failAfterPublish)
      throw new PipelineError(outcome.failAfterPublish, "the summary input could not be read; the summary was cleared", false);
    // BOB_COSTAS_SHARED_READ: only a digest that published ready is shared; quarantined, empty and unsupported
    // outcomes leave the sibling to its own delivery (every privacy path stays on that delivery).
    if (sharedRead && built.digest && outcome.status === "ready") {
      // The floor: all sibling work ends by it, and the delivery settles by it whatever a sibling await does
      // (publishSibling races each of its awaits against it; this race is the outer bound).
      const until = new SiblingDeadline(startedAt + leaseMs - minRemainingMs, nowMs);
      await until.race(publishSibling(kind, built.digest, m, { ...target, currentKeyId, nowMs, until })).catch(() => {
        log.info("summary sibling not built", { stage: `summary-${SIBLING[kind]}`, kind: SIBLING[kind], reason: "lease_budget", state: "settled" });
      });
      // The delivery no longer waits on it: whatever of the sibling is still running makes no further store call.
      until.abandon();
    }
  };
}
