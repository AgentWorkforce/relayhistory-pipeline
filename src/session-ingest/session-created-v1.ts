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
 * Two halves:
 *   minting   sqlLedger's `sessionCreated` option (ledger-sql.ts): every commit of the canonical SQL ledger goes
 *             through sessions.ingest_commit_batch_session_created_v1 (migration 20261221120000), which claims the
 *             prior-seen fences, runs the unchanged commit and mints the immutable delivery intents in ONE
 *             transaction. Both self-host admission paths (the synchronous request path and the async consumer,
 *             with upload-inbox promotion) commit through that one ledger, so both mint the same way.
 *   sending   this file's outbox sender: leases due intents (sessions.session_created_v1_claim, which finalizes
 *             accepted_at from the commit witness and persists the exact envelope before the first send), POSTs
 *             the persisted bytes with `Authorization: Bearer <secret>` and `Idempotency-Key: <event_id>`, and
 *             settles each (sessions.session_created_v1_settle). At least once; identity never regenerated.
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
 * Provenance (sessionCreatedSource below): `source` is derived per commit from what the server itself recorded about
 * the admission, never from the batch. Only an authenticated admission on a live-sync route, with no replay,
 * reconstruction or legacy marker, is `live`; the database adds the prior-seen fence (a session seen before, on
 * any path or while disabled, never mints). Anything else is `unknown`: the fence is recorded and nothing is
 * minted, so the session stays private. TODAY NO PATH CAN PROVE LIVE: both self-host admission paths accept
 * /v1/delivery/batches and /v1/turns/batches, a history export that carries live sync, a new origin's backlog, a
 * reinstall's re-export and legacy replays in identical bytes, and the commit carries no server-recorded route. So
 * every admission is `unknown` and, enabled, the producer records fences and mints nothing. What would let a path
 * prove live: docs/session-created-v1-producer.md, "Provenance".
 *
 * Fenced off, never minting: the S3 ledger (INGEST_LEDGER=s3: no SQL transaction to bind the intent to; a warning
 * says so) and every hosted path (the Worker's tenant ids are not Control ids; it never imports this file).
 */
import { log } from "../shared/log.ts";
import { assertDestinationUrl, destinationPolicy } from "../shared/destination-url.ts";
import type { SessionCreatedSource, SqlRun, SqlSessionCreated } from "./ledger-sql.ts";
import type { CommitInput } from "./ledger.ts";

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
      const claimed = await sqlCall(opts.run, "session_created_v1_claim", { limit: CLAIM_LIMIT, leaseSeconds: LEASE_S, maxAgeSeconds: MAX_INTENT_AGE_S, reconcileGapSeconds: RECONCILE_GAP_S });
      if (typeof claimed.reconciled === "number" && claimed.reconciled > 0)
        logger.warn("session.created.v1 found a sender gap: pending intents retired for reconciliation, not sent", { route: "ingest.session_created_v1", state: "reconcile", count: claimed.reconciled });
      if (claimed.witness === "unavailable") {
        summary.witness = "unavailable";
        if (!witnessWarned) {
          witnessWarned = true;
          logger.warn("session.created.v1 sends nothing: the database has no commit witness (track_commit_timestamp is off)", { route: "ingest.session_created_v1", state: "witness_unavailable" });
        }
        return summary;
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
  /** sqlLedger's minting option. */
  commit: SqlSessionCreated;
  sender: SessionCreatedV1Sender;
  close(): Promise<void>;
}

/**
 * What the server itself recorded about how one admission arrived. Never a field, header or claim taken from the
 * batch: a replaying, re-exporting or backfilling client can send exactly the bytes a live one does.
 */
export interface AdmissionProvenance {
  /**
   * The server's own admission route, recorded at acceptance and carried with the admission to its commit (on the
   * async path that means inside the server-written inbox object, not the client's body).
   * - `live_sync`: a route that accepts only sessions as they start. No such admission route exists yet.
   * - `history_export`: /v1/delivery/batches and /v1/turns/batches, which carry live sync, a new origin's backlog,
   *   re-exports and legacy replays alike.
   * - `unrecorded`: the commit carries no route.
   */
  route: "live_sync" | "history_export" | "unrecorded";
  authenticated: boolean;
  /** A non-live marker the server knows for this admission (a recovery or re-export route, a reconstruction job). */
  marker?: "replay" | "reconstruction" | "legacy_replay";
}

const NON_LIVE_MARKERS: ReadonlySet<unknown> = new Set(["replay", "reconstruction", "legacy_replay"]);

/**
 * The wire `source` for one admission. `live` only for an authenticated live-sync admission with no marker; a
 * known marker is reported as itself; anything missing, malformed or ambiguous is `unknown`. Never-seen-before is
 * the database's half (the prior-seen fence in sessions.ingest_commit_batch_session_created_v1), not this one's.
 */
export function sessionCreatedSource(p: AdmissionProvenance | undefined): SessionCreatedSource {
  if (!p || typeof p !== "object") return "unknown";
  if (p.marker !== undefined) return NON_LIVE_MARKERS.has(p.marker) ? p.marker : "unknown";
  return p.route === "live_sync" && p.authenticated === true ? "live" : "unknown";
}

/**
 * The provenance both self-host SQL admission paths can prove for a commit today. The synchronous request path
 * and the async consumer both reach the ledger with a CommitInput, which records neither the admission route nor
 * how the request was authenticated, so this is `unrecorded`, unauthenticated as far as this evidence goes, and
 * every commit is `unknown`. When a live-sync route exists, the route and authentication it recorded travel beside
 * the CommitInput (never inside it: the SQL entry refuses unknown keys) and are read here.
 */
export function admissionProvenance(_input: CommitInput): AdmissionProvenance {
  return { route: "unrecorded", authenticated: false };
}

/** Test seams for selfhostIngestRuntime (SelfhostRuntimeOptions.sessionCreatedV1); production passes none. */
export interface SessionCreatedV1Seams {
  env?: NodeJS.ProcessEnv;
  /**
   * Tests only: stands in for the live-sync admission route that does not exist yet, so the minting, outbox and
   * race machinery can be exercised. Production passes none and gets admissionProvenance (always `unknown`).
   */
  provenance?: (input: CommitInput) => AdmissionProvenance;
  fetch?: Fetch;
  /** false: build the sender but do not start its loop (a test drives pass()). */
  start?: boolean;
  onSender?: (sender: SessionCreatedV1Sender) => void;
  random?: () => number;
}

/**
 * The self-host producer, or undefined when it is off or a no-op. `s3`: INGEST_LEDGER=s3, which has no transaction
 * boundary to bind an intent to, so the producer is refused there (one warning) and nothing is minted or sent.
 */
export function selfhostSessionCreatedV1(env: NodeJS.ProcessEnv, deps: { run: SqlRun; s3: boolean; log?: Log; seams?: SessionCreatedV1Seams }): SelfhostSessionCreatedV1 | undefined {
  const logger = deps.log ?? log;
  const settings = sessionCreatedV1Settings(deps.seams?.env ?? env, logger);
  if (!settings) return undefined;
  if (deps.s3) {
    // TODO(session.created.v1): the S3 ledger commits no SQL transaction, so there is nowhere to persist an intent
    // atomically with the final accepted record. Until it has one (and a commit witness), it never mints.
    logger.warn("session.created.v1 refused on the S3 ledger: no transaction boundary, nothing is minted or sent", { route: "ingest.session_created_v1", state: "off", reason: "s3_ledger" });
    return undefined;
  }
  const sender = sessionCreatedV1Sender({ ...settings, run: deps.run, log: logger,
    ...(deps.seams?.fetch ? { fetch: deps.seams.fetch } : {}), ...(deps.seams?.random ? { random: deps.seams.random } : {}) });
  deps.seams?.onSender?.(sender);
  if (deps.seams?.start !== false) sender.start();
  const provenance = deps.seams?.provenance ?? admissionProvenance;
  logger.info("session.created.v1 producer on", { route: "ingest.session_created_v1", state: "on" });
  if (!deps.seams?.provenance)
    logger.warn("session.created.v1: no admission path can prove live provenance yet; every admission is source unknown, records its prior-seen fence and mints nothing",
      { route: "ingest.session_created_v1", state: "on", reason: "provenance_unproven" });
  return { commit: { source: (input) => sessionCreatedSource(provenance(input)), minted: () => sender.wake() }, sender, close: () => sender.stop() };
}
