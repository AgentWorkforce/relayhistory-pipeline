/**
 * session.created.v1 producer, self-host ingest only (docs/design/session-created-v1.md,
 * docs/session-created-v1-producer.md). Staging only, default OFF.
 *
 *   SESSION_CREATED_V1_ENABLED        only the exact value `true` enables it. Unset, empty, `false` or anything
 *                                     else is off (anything else also logs one warning). Off: nothing below is
 *                                     constructed and every commit is ingest_commit_batch, byte for byte.
 *   SESSION_CREATED_V1_CONTROL_URL    the staging Control service origin (a bare https origin; http only to
 *                                     loopback, or a Kubernetes Service name with ALLOW_IN_CLUSTER_HTTP=true).
 *                                     The path is fixed: POST /internal/v1/events/session-created.
 *   SESSION_CREATED_V1_CONTROL_SECRET the dedicated bearer for that route. Never logged, never persisted.
 * Enabled with either of the last two unset (or malformed): a no-op, said once in a warning.
 *
 * Three parts:
 *   live start  POST /v1/delivery/live-start (SESSION_CREATED_LIVE_START_PATH, served only while the producer is on):
 *               Desktop's live watcher announces a session when it first sees it start, before its first upload. The
 *               server records the start (sessions.session_created_v1_live_start: digests, the database clock, only for
 *               a key never seen or indexed) and answers 202 whatever it recorded. This is the only source of `live`.
 *   minting     INGEST_LEDGER=sql: sqlLedger's `sessionCreated` option (ledger-sql.ts) routes every canonical commit
 *               through sessions.ingest_commit_batch_session_created_v1 (migration 20261223120000), which claims the
 *               prior-seen fences, runs the unchanged commit and mints the immutable delivery intents in ONE
 *               transaction. INGEST_LEDGER=s3: the S3 ledger's commit calls s3Prepare right before its batch record's
 *               pending -> committed CAS (its commit point); that one SQL transaction claims the fences and writes a
 *               PREPARED intent bound to the attempt's claim token, which the sender witnesses from the batch record
 *               before anything is sent (resolveS3Witnesses). Either way the source is derived in SQL: a key is live
 *               only with a live start by the same user at most 15 minutes old, claimed fresh by this commit.
 *               Every admission path (the synchronous route, the HTTP queue, upload-inbox promotion) commits through
 *               the one ledger, so all of them mint the same way.
 *   sending     this file's outbox sender: witnesses prepared S3 intents, leases due intents
 *               (sessions.session_created_v1_claim, which finalizes accepted_at from the commit witness and persists
 *               the exact envelope before the first send), POSTs the persisted bytes with `Authorization: Bearer
 *               <secret>` and `Idempotency-Key: <event_id>`, and settles each (sessions.session_created_v1_settle). At
 *               least once; identity never regenerated.
 *
 * Control's answers: 2xx delivered; 409 key_claimed / event_mismatch (any other 409 too), 400 and 422
 * quarantined, never retried; 409 tombstoned settled as tombstoned; a timeout, a network error, 429 and 5xx
 * retried with bounded exponential backoff and full jitter (at least any Retry-After); other statuses are retried
 * the same way. 401, 403 and 404 mean Control refused the credential or the route, not the event: the attempt is
 * refunded and the rest of the pass is put back, so a bad secret rotation or an undeployed route never exhausts
 * an intent. After MAX_ATTEMPTS or MAX_INTENT_AGE_S: exhausted, retained for reconciliation. Redirects are
 * refused (fetch redirect: "error"). A gap of RECONCILE_GAP_S between two claims (every sender off: a disabled
 * era) retires every pending intent for reconciliation instead of sending it on restart.
 *
 * The client's promise: Desktop calls the live start only from its live path, never for a backlog, a re-export, a
 * recovery or a replay. The server cannot tell a backlog session first seen on that route from a new one; it adds
 * only that the session was never seen or indexed (in any tenant) at its start, that its first commit came within 15
 * minutes, and that the same user did both. Every hosted path is fenced off (the Worker's tenant ids are not Control ids; it
 * never imports this file).
 */
import { log } from "../shared/log.ts";
import { assertDestinationUrl, destinationPolicy } from "../shared/destination-url.ts";
import type { ObjectStore } from "../shared/vendor.ts";
import type { SqlRun, SqlSessionCreated } from "./ledger-sql.ts";
import { LedgerUnavailableError, type LedgerTenant } from "./ledger.ts";
import { readBatchWitness, type S3CommitInfo } from "./ledger-s3.ts";

export const SESSION_CREATED_V1_ENABLED_VAR = "SESSION_CREATED_V1_ENABLED";
export const SESSION_CREATED_V1_CONTROL_URL_VAR = "SESSION_CREATED_V1_CONTROL_URL";
export const SESSION_CREATED_V1_CONTROL_SECRET_VAR = "SESSION_CREATED_V1_CONTROL_SECRET";
export const SESSION_CREATED_V1_PATH = "/internal/v1/events/session-created";

/**
 * Attempts per intent before it is exhausted (retained for reconciliation). With the 900 s backoff cap this
 * outlasts MAX_INTENT_AGE_S, so in practice an outage is bounded by age, not by count.
 */
export const MAX_ATTEMPTS = 1000;
/** Backoff: base * 2^(attempt-1), capped, full jitter in [half, whole]; at least Retry-After, at most RETRY_AFTER_MAX_S. */
export const BACKOFF_BASE_S = 2;
export const BACKOFF_CAP_S = 900;
/** A refused credential or route (401, 403, 404): the pass pauses this long, the attempt refunded. */
export const PAUSE_S = 300;
export const RETRY_AFTER_MAX_S = 3600;
/** One POST's bound. */
export const SEND_TIMEOUT_MS = 10_000;
/** An intent older than this is never sent automatically (exhausted, reason expired): reconcile it by hand. */
export const MAX_INTENT_AGE_S = 7 * 24 * 3600;
/** Two claims further apart than this mean no sender ran: pending intents are reconciled, not sent. */
export const RECONCILE_GAP_S = 900;
const CLAIM_LIMIT = 10;
/** Far longer than a whole claimed batch's sends and settles (CLAIM_LIMIT * SEND_TIMEOUT_MS), so a lease never lapses mid-send. */
const LEASE_S = 600;
const POLL_MS = 5_000;
const RESPONSE_READ_BYTES = 4096;

type Log = Pick<typeof log, "info" | "warn" | "error">;
type Fetch = (input: string, init: RequestInit) => Promise<Response>;

export interface SessionCreatedV1Settings {
  /** origin + SESSION_CREATED_V1_PATH. */
  endpoint: string;
  secret: string;
}

/**
 * The producer's settings, or undefined (off or a no-op). Never throws: a typo here never takes ingest down, it
 * only keeps the producer off. Never logs a value (a mistyped secret can land in the URL variable).
 */
export function sessionCreatedV1Settings(env: NodeJS.ProcessEnv, logger: Log = log): SessionCreatedV1Settings | undefined {
  const raw = env[SESSION_CREATED_V1_ENABLED_VAR];
  if (raw !== "true") {
    if (raw !== undefined && raw !== "" && raw !== "false")
      logger.warn("session.created.v1 stays off: SESSION_CREATED_V1_ENABLED is not exactly true or false", { route: "ingest.session_created_v1", state: "off", reason: "flag_malformed" });
    return undefined;
  }
  const url = env[SESSION_CREATED_V1_CONTROL_URL_VAR]?.trim();
  const secret = env[SESSION_CREATED_V1_CONTROL_SECRET_VAR];
  if (!url || !secret) {
    logger.warn("session.created.v1 enabled but a no-op: SESSION_CREATED_V1_CONTROL_URL or SESSION_CREATED_V1_CONTROL_SECRET is unset", { route: "ingest.session_created_v1", state: "off", reason: !url ? "control_url_unset" : "control_secret_unset" });
    return undefined;
  }
  let origin: URL;
  try {
    origin = assertDestinationUrl(SESSION_CREATED_V1_CONTROL_URL_VAR, url, destinationPolicy(env), { allowPath: false });
  } catch {
    logger.warn("session.created.v1 enabled but a no-op: SESSION_CREATED_V1_CONTROL_URL is not an allowed bare origin", { route: "ingest.session_created_v1", state: "off", reason: "control_url_refused" });
    return undefined;
  }
  // A header value: visible ASCII only, and long enough to be a real credential.
  if (!/^[\x21-\x7e]{16,4096}$/.test(secret)) {
    logger.warn("session.created.v1 enabled but a no-op: SESSION_CREATED_V1_CONTROL_SECRET is malformed", { route: "ingest.session_created_v1", state: "off", reason: "control_secret_malformed" });
    return undefined;
  }
  return { endpoint: new URL(SESSION_CREATED_V1_PATH, origin).href, secret };
}

/** One send's settle decision (sessions.session_created_v1_settle). */
export type SendOutcome =
  | { outcome: "delivered"; status: number; code: null }
  | { outcome: "quarantined" | "tombstoned"; status: number; code: string }
  | { outcome: "retry"; status: number | null; code: string; retryAfterSeconds: number; refund?: true }
  | { outcome: "exhausted"; status: number | null; code: string };

/** Control's 409 codes, from `{"error":"..."}`, `{"code":"..."}` or `{"error":{"code":"..."}}`. */
function conflictCode(text: string): string {
  try {
    const v = JSON.parse(text) as Record<string, unknown>;
    const e = v?.error;
    const code = typeof e === "string" ? e : typeof (e as Record<string, unknown> | undefined)?.code === "string"
      ? (e as Record<string, string>).code : typeof v?.code === "string" ? v.code : undefined;
    if (code === "key_claimed" || code === "event_mismatch" || code === "tombstoned") return code;
  } catch { /* not JSON */ }
  return "conflict";
}

function retryAfterSeconds(header: string | null, nowMs: number): number | undefined {
  if (!header) return undefined;
  const t = header.trim();
  if (/^\d{1,9}$/.test(t)) return Number(t);
  const at = Date.parse(t);
  return Number.isFinite(at) ? Math.max(0, Math.ceil((at - nowMs) / 1000)) : undefined;
}

/** Bounded exponential backoff with full jitter in [half, whole], never below Retry-After, at most RETRY_AFTER_MAX_S. */
export function backoffSeconds(attempt: number, random: () => number, retryAfter?: number): number {
  const ceiling = Math.min(BACKOFF_CAP_S, BACKOFF_BASE_S * 2 ** Math.max(0, attempt - 1));
  const jittered = Math.ceil(ceiling / 2 + random() * (ceiling / 2));
  return Math.min(RETRY_AFTER_MAX_S, Math.max(1, jittered, retryAfter ?? 0));
}

/** Classifies one response (or a transport failure: `response` undefined) for attempt `attempt` (1-based). */
export async function classify(response: Response | undefined, attempt: number, random: () => number, nowMs: number, failure?: "timeout" | "network"): Promise<SendOutcome> {
  const retry = (status: number | null, code: string, after?: number): SendOutcome =>
    attempt >= MAX_ATTEMPTS ? { outcome: "exhausted", status, code } : { outcome: "retry", status, code, retryAfterSeconds: backoffSeconds(attempt, random, after) };
  if (!response) return retry(null, failure ?? "network");
  const status = response.status;
  if (status >= 200 && status < 300) {
    await response.body?.cancel().catch(() => {});
    return { outcome: "delivered", status, code: null };
  }
  if (status === 409) {
    const code = conflictCode(await boundedText(response));
    return code === "tombstoned" ? { outcome: "tombstoned", status, code } : { outcome: "quarantined", status, code };
  }
  await response.body?.cancel().catch(() => {});
  if (status === 422) return { outcome: "quarantined", status, code: "malformed" };
  if (status === 400) return { outcome: "quarantined", status, code: "bad_request" };
  if (status === 401 || status === 403 || status === 404)
    return { outcome: "retry", status, code: `http_${status}`, retryAfterSeconds: PAUSE_S, refund: true };
  if (status === 429) return retry(status, "throttled", retryAfterSeconds(response.headers.get("retry-after"), nowMs));
  if (status >= 500) return retry(status, "unavailable", retryAfterSeconds(response.headers.get("retry-after"), nowMs));
  return retry(status, `http_${status}`);
}

async function boundedText(response: Response): Promise<string> {
  const reader = response.body?.getReader();
  if (!reader) return "";
  const chunks: Uint8Array[] = [];
  let size = 0;
  try {
    while (size < RESPONSE_READ_BYTES) {
      const { value, done } = await reader.read();
      if (done) break;
      chunks.push(value);
      size += value.byteLength;
    }
  } finally {
    await reader.cancel().catch(() => {});
  }
  const all = new Uint8Array(size);
  let o = 0;
  for (const c of chunks) { all.set(c, o); o += c.byteLength; }
  return new TextDecoder().decode(all.subarray(0, RESPONSE_READ_BYTES));
}

interface Leased { eventId: string; body: string; attempt: number; leaseToken: string }

async function sqlCall(run: SqlRun, fn: "session_created_v1_claim" | "session_created_v1_settle", input: unknown): Promise<Record<string, unknown>> {
  const { rows } = await run(`SELECT sessions.${fn}($1::jsonb) AS result`, [JSON.stringify(input)]);
  let result = rows[0]?.result;
  if (typeof result === "string") result = JSON.parse(result);
  if (!result || typeof result !== "object" || Array.isArray(result)) throw new Error("session.created.v1: bad result");
  return result as Record<string, unknown>;
}

function leasedOf(v: unknown): Leased[] {
  if (!Array.isArray(v)) throw new Error("session.created.v1: bad result");
  return v.map((x) => {
    const r = x as Record<string, unknown>;
    if (typeof r.eventId !== "string" || typeof r.body !== "string" || typeof r.leaseToken !== "string" || typeof r.attempt !== "number")
      throw new Error("session.created.v1: bad result");
    return { eventId: r.eventId, body: r.body, attempt: r.attempt, leaseToken: r.leaseToken };
  });
}

/**
 * One pass's counts. `refused`: the intent was sent, or put back unsent during a refused-credential pause, but its
 * settle was refused (the lease was no longer held: suppressed, settled or re-leased meanwhile). It counts as
 * nothing else, and the row is as SQL left it.
 */
export interface SenderSummary { claimed: number; delivered: number; retried: number; quarantined: number; tombstoned: number; exhausted: number; refused: number; witness: "on" | "unavailable" }

const SETTLE_REFUSALS: ReadonlySet<unknown> = new Set(["suppressed", "settled", "lease_lost", "missing"]);
/** settle's answer: true, or the refusal reason. Anything else is a bad result (a failed settle). */
function settledOf(r: Record<string, unknown>): true | string {
  if (r.settled === true && Object.keys(r).length === 1) return true;
  if (r.settled === false && SETTLE_REFUSALS.has(r.reason) && Object.keys(r).length === 2) return r.reason as string;
  throw new Error("session.created.v1: bad result");
}

export interface SessionCreatedV1Sender {
  /** One pass: lease due intents and send each once. Never throws (a failed pass is logged and retried later). */
  pass(): Promise<SenderSummary | undefined>;
  start(): void;
  /** Run a pass soon (a commit minted intents). Coalesced; a no-op before start or after stop. */
  wake(): void;
  stop(): Promise<void>;
}

export interface SenderOptions extends SessionCreatedV1Settings {
  run: SqlRun;
  /** INGEST_LEDGER=s3: the store the batch records live in; each pass first witnesses prepared intents from it. */
  store?: ObjectStore;
  fetch?: Fetch;
  log?: Log;
  random?: () => number;
  nowMs?: () => number;
  pollMs?: number;
  timeoutMs?: number;
}

export function sessionCreatedV1Sender(opts: SenderOptions): SessionCreatedV1Sender {
  const logger = opts.log ?? log;
  const doFetch: Fetch = opts.fetch ?? ((input, init) => fetch(input, init));
  const random = opts.random ?? Math.random;
  const now = opts.nowMs ?? Date.now;
  const pollMs = opts.pollMs ?? POLL_MS;
  const timeoutMs = opts.timeoutMs ?? SEND_TIMEOUT_MS;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let running: Promise<unknown> | undefined;
  let started = false;
  let stopped = false;
  let witnessWarned = false;
  // Sender-wide: after a refused credential or route, no pass sends anything until then.
  let pausedUntilMs = 0;

  async function send(intent: Leased): Promise<SendOutcome> {
    let response: Response | undefined;
    let failure: "timeout" | "network" | undefined;
    try {
      response = await doFetch(opts.endpoint, {
        method: "POST",
        headers: { authorization: `Bearer ${opts.secret}`, "idempotency-key": intent.eventId, "content-type": "application/json" },
        body: intent.body,
        redirect: "error",
        signal: AbortSignal.timeout(timeoutMs),
      });
    } catch (error) {
      failure = (error as { name?: string })?.name === "TimeoutError" || (error as { name?: string })?.name === "AbortError" ? "timeout" : "network";
    }
    return classify(response, intent.attempt, random, now(), failure);
  }

  async function pass(): Promise<SenderSummary | undefined> {
    const summary: SenderSummary = { claimed: 0, delivered: 0, retried: 0, quarantined: 0, tombstoned: 0, exhausted: 0, refused: 0, witness: "on" };
    if (now() < pausedUntilMs) return summary;
    try {
      // The S3 ledger's witness first, so an intent whose CAS landed is pending (and sendable) in this same pass.
      if (opts.store) await resolveS3Witnesses(opts.run, opts.store, logger);
      const claimed = await sqlCall(opts.run, "session_created_v1_claim", { limit: CLAIM_LIMIT, leaseSeconds: LEASE_S, maxAgeSeconds: MAX_INTENT_AGE_S, reconcileGapSeconds: RECONCILE_GAP_S });
      if (typeof claimed.reconciled === "number" && claimed.reconciled > 0)
        logger.warn("session.created.v1 found a sender gap: pending intents retired for reconciliation, not sent", { route: "ingest.session_created_v1", state: "reconcile", count: claimed.reconciled });
      if (claimed.witness === "unavailable") {
        summary.witness = "unavailable";
        if (!witnessWarned) {
          witnessWarned = true;
          logger.warn("session.created.v1: the database has no commit witness (track_commit_timestamp is off); only S3-ledger intents, witnessed by their batch record, are sent", { route: "ingest.session_created_v1", state: "witness_unavailable" });
        }
      }
      const intents = leasedOf(claimed.intents);
      summary.claimed = intents.length;
      let paused: SendOutcome | undefined;
      for (const intent of intents) {
        const t0 = now();
        // Paused (Control refused the credential or route): put the rest back unsent, their attempts refunded.
        const sent = paused === undefined;
        const result = paused ?? await send(intent);
        if (result.outcome === "retry" && result.refund) { paused = result; pausedUntilMs = now() + PAUSE_S * 1000; }
        let settled: true | string;
        try {
          settled = settledOf(await sqlCall(opts.run, "session_created_v1_settle", {
            eventId: intent.eventId, leaseToken: intent.leaseToken, outcome: result.outcome, status: result.status, code: result.code,
            retryAfterSeconds: result.outcome === "retry" ? result.retryAfterSeconds : null,
            refund: result.outcome === "retry" && result.refund === true,
          }));
        } catch (error) {
          // One lost settle never strands the rest of the pass: this intent's lease lapses and it is sent again (same bytes).
          logger.error("session.created.v1 settle failed", { route: "ingest.session_created_v1", outcome: "settle_failed", attempt: intent.attempt, error_name: (error as { name?: string })?.name === "LedgerUnavailableError" ? "LedgerUnavailableError" : "Error" });
          continue;
        }
        if (settled !== true) {
          // Not delivered, whatever Control answered: the intent is as SQL left it (suppressed, settled elsewhere, or
          // re-leased), and nothing here counts or logs it as a send.
          summary.refused++;
          logger.warn("session.created.v1 settle refused: the lease is no longer held, nothing recorded", { route: "ingest.session_created_v1",
            outcome: "settle_refused", reason: settled, attempted: sent ? result.outcome : "paused", sent, attempt: intent.attempt, duration_ms: now() - t0 });
          continue;
        }
        if (result.outcome === "delivered") summary.delivered++;
        else if (result.outcome === "retry") summary.retried++;
        else if (result.outcome === "quarantined") summary.quarantined++;
        else if (result.outcome === "tombstoned") summary.tombstoned++;
        else summary.exhausted++;
        const fields = { route: "ingest.session_created_v1", outcome: result.outcome, status: result.status ?? undefined, error_code: result.code ?? undefined, attempt: intent.attempt, duration_ms: now() - t0 };
        if (result.outcome === "delivered" || result.outcome === "retry") logger.info("session.created.v1 send", fields);
        else logger.warn("session.created.v1 send settled without delivery", fields);
      }
      return summary;
    } catch (error) {
      logger.error("session.created.v1 pass failed", { route: "ingest.session_created_v1", outcome: "pass_failed", error_name: (error as { name?: string })?.name === "LedgerUnavailableError" ? "LedgerUnavailableError" : "Error" });
      return undefined;
    }
  }

  const schedule = (ms: number) => {
    if (stopped || !started) return;
    if (timer) clearTimeout(timer);
    timer = setTimeout(tick, ms);
    timer.unref?.();
  };
  function tick() {
    timer = undefined;
    if (stopped) return;
    if (running) { schedule(pollMs); return; }
    running = pass().finally(() => { running = undefined; schedule(pollMs); });
  }
  return {
    pass,
    start() { if (started || stopped) return; started = true; schedule(0); },
    wake() { if (started && !stopped && !running) schedule(0); },
    async stop() {
      stopped = true;
      if (timer) clearTimeout(timer);
      timer = undefined;
      await running;
    },
  };
}

export interface SelfhostSessionCreatedV1 {
  /** sqlLedger's minting option (INGEST_LEDGER=sql). */
  commit: SqlSessionCreated;
  /** The S3 ledger's prepare (INGEST_LEDGER=s3: S3LedgerOptions.beforeCommit). */
  s3Prepare: (info: S3CommitInfo) => Promise<void>;
  /** POST /v1/delivery/live-start: records the starts of a verified identity's sessions. */
  liveStart: (tenant: LedgerTenant, request: LiveStartRequest) => Promise<void>;
  sender: SessionCreatedV1Sender;
  close(): Promise<void>;
}

/** The live start route (docs/design/session-created-v1.md, "Live provenance"). */
export const SESSION_CREATED_LIVE_START_PATH = "/v1/delivery/live-start";
export const LIVE_START_MAX_SESSIONS = 64;
export const LIVE_START_MAX_BYTES = 16 * 1024;
const HARNESS = /^[a-z0-9][a-z0-9._-]{0,63}$/;
const ORIGIN = /^[A-Za-z0-9._:-]{1,256}$/;

export interface LiveStartRequest { originId: string; sessions: [string, string][] }

/**
 * A live start body: exactly {originId, sessions: [{source, sessionId}, ...]} (1..64 sessions), nothing else. The
 * tenant is never in the body: the route takes it from the verified identity. undefined: malformed (a 400).
 */
export function parseLiveStart(body: unknown): LiveStartRequest | undefined {
  if (!body || typeof body !== "object" || Array.isArray(body)) return undefined;
  const o = body as Record<string, unknown>;
  if (Object.keys(o).sort().join(",") !== "originId,sessions") return undefined;
  if (typeof o.originId !== "string" || !ORIGIN.test(o.originId)) return undefined;
  if (!Array.isArray(o.sessions) || o.sessions.length < 1 || o.sessions.length > LIVE_START_MAX_SESSIONS) return undefined;
  const sessions: [string, string][] = [];
  for (const x of o.sessions) {
    if (!x || typeof x !== "object" || Array.isArray(x)) return undefined;
    const e = x as Record<string, unknown>;
    if (Object.keys(e).sort().join(",") !== "sessionId,source") return undefined;
    if (typeof e.source !== "string" || !HARNESS.test(e.source)) return undefined;
    if (typeof e.sessionId !== "string" || e.sessionId.length < 1 || e.sessionId.length > 255) return undefined;
    sessions.push([e.source, e.sessionId]);
  }
  return { originId: o.originId, sessions };
}

async function sqlJson(run: SqlRun, fn: string, input: unknown): Promise<Record<string, unknown>> {
  const { rows } = await run(`SELECT sessions.${fn}($1::jsonb) AS result`, [JSON.stringify(input)]);
  let result = rows[0]?.result;
  if (typeof result === "string") result = JSON.parse(result);
  if (!result || typeof result !== "object" || Array.isArray(result)) throw new Error("session.created.v1: bad result");
  return result as Record<string, unknown>;
}

const tenantOf = (t: LedgerTenant) => ({ orgId: t.orgId, workspaceId: t.workspaceId, userId: t.userId });

/** Records a verified identity's live starts. Answers nothing about which ids were recorded (the route is a 202). */
export async function recordLiveStart(run: SqlRun, tenant: LedgerTenant, request: LiveStartRequest, logger: Log = log): Promise<void> {
  await sqlJson(run, "session_created_v1_live_start", { tenant: tenantOf(tenant), originId: request.originId,
    sessions: request.sessions });
  logger.info("session.created.v1 live start", { route: "ingest.session_created_v1", outcome: "live_start", count: request.sessions.length });
}

/**
 * The S3 ledger's prepare (S3LedgerOptions.beforeCommit): fences, and a prepared intent per eligible key, in one SQL
 * transaction right before the batch record's CAS. Any failure is a LedgerUnavailableError (the commit retries), so
 * no S3 batch commits without its prepare while the producer is on.
 */
export function s3Prepare(run: SqlRun, prepared?: (count: number) => void): (info: S3CommitInfo) => Promise<void> {
  return async (info) => {
    let r: Record<string, unknown>;
    try {
      r = await sqlJson(run, "session_created_v1_prepare", { tenant: tenantOf(info.tenant), originId: info.originId,
        batchRef: info.batchKey, claimToken: info.claimToken, sessions: info.sessions, stored: info.stored });
    } catch {
      throw new LedgerUnavailableError("ledger_session_created_unavailable");
    }
    const n = r.prepared;
    if (typeof n !== "number" || !Number.isSafeInteger(n) || n < 0) throw new LedgerUnavailableError("ledger_session_created_unavailable");
    if (n > 0) { try { prepared?.(n); } catch { /* a wake-up hint only */ } }
  };
}

/**
 * A prepared intent whose batch record is still pending (or unreadable) this long after the intent was first prepared
 * is voided. Counted from the intent, not from a resumed attempt: a resume that lands later fails closed (private).
 */
export const S3_UNCOMMITTED_S = 3600;
/** A prepared intent is read at once: a record still pending (its CAS in flight) only waits for the next pass. */
const S3_MIN_AGE_S = 0;
const S3_RESOLVE_LIMIT = 50;

export interface S3WitnessSummary { committed: number; voided: number; waiting: number }

/**
 * Resolves prepared (S3) intents: reads each one's batch record (readBatchWitness: one GET, the LastModified of the
 * version read). Committed under one of the intent's tokens: witnessed, accepted_at = that LastModified. Committed
 * under another token: superseded. No record: missing. Still pending past S3_UNCOMMITTED_S: uncommitted. Otherwise
 * it waits. A failed read leaves the intent for the next pass.
 */
export async function resolveS3Witnesses(run: SqlRun, store: ObjectStore, logger: Log = log): Promise<S3WitnessSummary> {
  const summary: S3WitnessSummary = { committed: 0, voided: 0, waiting: 0 };
  const page = await sqlJson(run, "session_created_v1_s3_pending", { limit: S3_RESOLVE_LIMIT, minAgeSeconds: S3_MIN_AGE_S });
  if (!Array.isArray(page.intents)) throw new Error("session.created.v1: bad result");
  for (const x of page.intents as Record<string, unknown>[]) {
    if (typeof x.eventId !== "string" || typeof x.batchRef !== "string" || !Array.isArray(x.tokens) || typeof x.ageSeconds !== "number")
      throw new Error("session.created.v1: bad result");
    let witness: Awaited<ReturnType<typeof readBatchWitness>> | undefined;
    try {
      witness = await readBatchWitness(store, x.batchRef);
    } catch {
      // Unreadable now: retried next pass, and voided once it is as old as an uncommitted attempt, so a corrupt
      // record can never hold a page slot for ever.
      if (x.ageSeconds < S3_UNCOMMITTED_S) { summary.waiting++; continue; }
      witness = undefined;
    }
    let input: Record<string, unknown> | undefined;
    if (witness === undefined) input = { outcome: "void", reason: "uncommitted", claimToken: null, acceptedAt: null };
    else if (!witness) input = { outcome: "void", reason: "missing", claimToken: null, acceptedAt: null };
    else if (witness.state === "committed")
      input = witness.claimToken !== null && (x.tokens as unknown[]).includes(witness.claimToken)
        ? { outcome: "committed", reason: null, claimToken: witness.claimToken, acceptedAt: witness.lastModified.toISOString() }
        : { outcome: "void", reason: "superseded", claimToken: null, acceptedAt: null };
    else if (x.ageSeconds >= S3_UNCOMMITTED_S) input = { outcome: "void", reason: "uncommitted", claimToken: null, acceptedAt: null };
    if (!input) { summary.waiting++; continue; }
    const r = await sqlJson(run, "session_created_v1_s3_resolve", { eventId: x.eventId, ...input });
    if (r.resolved !== true) continue;
    if (r.state === "pending") summary.committed++;
    else summary.voided++;
  }
  if (summary.voided > 0)
    logger.warn("session.created.v1 voided prepared intents whose batch never committed", { route: "ingest.session_created_v1", outcome: "s3_void", count: summary.voided });
  return summary;
}

/** Test seams for selfhostIngestRuntime (SelfhostRuntimeOptions.sessionCreatedV1); production passes none. */
export interface SessionCreatedV1Seams {
  env?: NodeJS.ProcessEnv;
  fetch?: Fetch;
  /** false: build the sender but do not start its loop (a test drives pass()). */
  start?: boolean;
  onSender?: (sender: SessionCreatedV1Sender) => void;
  random?: () => number;
}

/**
 * The self-host producer, or undefined when it is off or a no-op. Both ledgers: the SQL ledger mints in its commit
 * transaction (`commit`); the S3 ledger prepares right before its batch record's CAS (`s3Prepare`) and the sender
 * witnesses the CAS from the store (`store`) before anything is sent.
 */
export function selfhostSessionCreatedV1(env: NodeJS.ProcessEnv, deps: { run: SqlRun; store?: ObjectStore; log?: Log; seams?: SessionCreatedV1Seams }): SelfhostSessionCreatedV1 | undefined {
  const logger = deps.log ?? log;
  const settings = sessionCreatedV1Settings(deps.seams?.env ?? env, logger);
  if (!settings) return undefined;
  const sender = sessionCreatedV1Sender({ ...settings, run: deps.run, log: logger, ...(deps.store ? { store: deps.store } : {}),
    ...(deps.seams?.fetch ? { fetch: deps.seams.fetch } : {}), ...(deps.seams?.random ? { random: deps.seams.random } : {}) });
  deps.seams?.onSender?.(sender);
  if (deps.seams?.start !== false) sender.start();
  logger.info("session.created.v1 producer on", { route: "ingest.session_created_v1", state: "on", ledger: deps.store ? "s3" : "sql" });
  return {
    commit: { minted: () => sender.wake() },
    s3Prepare: s3Prepare(deps.run, () => sender.wake()),
    liveStart: (tenant, request) => recordLiveStart(deps.run, tenant, request, logger),
    sender,
    close: () => sender.stop(),
  };
}
