/** session-created-v1.ts without a database: the flag and its no-op cases, provenance, the live start body, the S3 prepare and witness, the response classes and the backoff. */
import { describe, expect, test } from "bun:test";
import type { CommitInput } from "../ledger.ts";
import { sqlLedger } from "../ledger-sql.ts";
import { LedgerUnavailableError } from "../ledger.ts";
import { ObjectStoreError } from "../../shared/vendor.ts";
import {
  BACKOFF_CAP_S, LIVE_START_MAX_SESSIONS, MAX_ATTEMPTS, PAUSE_S, RETRY_AFTER_MAX_S, SESSION_CREATED_V1_PATH, backoffSeconds, classify, parseLiveStart,
  resolveS3Witnesses, s3Prepare, selfhostSessionCreatedV1, sessionCreatedV1Sender, sessionCreatedV1Settings, type SendOutcome,
} from "../session-created-v1.ts";
import { SESSION_CREATED_ATTEMPTED_VALUES, logLine, sanitizeLogField, type Level } from "../../shared/log.ts";
import { TENANT } from "./support.ts";

const SECRET = "staging-session-created-secret-0001";
const ON = { SESSION_CREATED_V1_ENABLED: "true", SESSION_CREATED_V1_CONTROL_URL: "https://control.staging.test", SESSION_CREATED_V1_CONTROL_SECRET: SECRET };

function logger() {
  const lines: { level: Level; message: string; fields: Record<string, unknown> }[] = [];
  const at = (level: Level) => (message: string, fields: Record<string, unknown> = {}) => void lines.push({ level, message, fields });
  return { lines, log: { info: at("info"), warn: at("warn"), error: at("error") } };
}

describe("SESSION_CREATED_V1_ENABLED", () => {
  test("only the exact value true enables it", () => {
    expect(sessionCreatedV1Settings(ON, logger().log)).toEqual({ endpoint: "https://control.staging.test" + SESSION_CREATED_V1_PATH, secret: SECRET });
    for (const v of [undefined, "", "false", "TRUE", "True", "1", "on", "yes", " true", "true "]) {
      const l = logger();
      expect(sessionCreatedV1Settings({ ...ON, SESSION_CREATED_V1_ENABLED: v }, l.log)).toBeUndefined();
      // A malformed value says so once; unset, empty and false are silent.
      expect(l.lines.length).toBe(v === undefined || v === "" || v === "false" ? 0 : 1);
    }
  });

  test("enabled without a Control URL or secret is a no-op, said once, never naming a value", () => {
    for (const env of [
      { ...ON, SESSION_CREATED_V1_CONTROL_URL: undefined },
      { ...ON, SESSION_CREATED_V1_CONTROL_URL: "" },
      { ...ON, SESSION_CREATED_V1_CONTROL_SECRET: undefined },
      { ...ON, SESSION_CREATED_V1_CONTROL_SECRET: "" },
      { ...ON, SESSION_CREATED_V1_CONTROL_SECRET: "short" },
      { ...ON, SESSION_CREATED_V1_CONTROL_SECRET: "has a space in it, so not a header value" },
      // Not a bare https origin: plain http to a public host, a path, credentials, a query.
      { ...ON, SESSION_CREATED_V1_CONTROL_URL: "http://control.staging.test" },
      { ...ON, SESSION_CREATED_V1_CONTROL_URL: "https://control.staging.test/internal" },
      { ...ON, SESSION_CREATED_V1_CONTROL_URL: `https://u:${SECRET}@control.staging.test` },
      { ...ON, SESSION_CREATED_V1_CONTROL_URL: "https://control.staging.test/?x=1" },
      { ...ON, SESSION_CREATED_V1_CONTROL_URL: SECRET },
    ]) {
      const l = logger();
      expect(sessionCreatedV1Settings(env, l.log)).toBeUndefined();
      expect(l.lines).toHaveLength(1);
      expect(JSON.stringify(l.lines)).not.toContain(SECRET);
    }
    // Loopback http is allowed (local proof), as for every other destination.
    expect(sessionCreatedV1Settings({ ...ON, SESSION_CREATED_V1_CONTROL_URL: "http://127.0.0.1:8787" }, logger().log)?.endpoint).toBe("http://127.0.0.1:8787" + SESSION_CREATED_V1_PATH);
  });

  test("both ledgers get the producer: the S3 ledger's prepare and witness, the SQL ledger's minting option; off builds nothing", () => {
    const l = logger();
    const p = selfhostSessionCreatedV1(ON, { run: async () => ({ rows: [] }), store: {} as never, log: l.log, seams: { start: false } })!;
    expect(typeof p.s3Prepare).toBe("function");
    expect(typeof p.liveStart).toBe("function");
    expect(Object.keys(p.commit)).toEqual(["minted"]);
    expect(l.lines.map((x) => x.fields.ledger)).toEqual(["s3"]);
    expect(selfhostSessionCreatedV1({}, { run: async () => ({ rows: [] }), log: l.log })).toBeUndefined();
  });
});

/** A commit as both self-host admission paths hand it to the ledger, every client-controlled field saying live. */
const COMMIT: CommitInput = { tenant: TENANT, originId: "live", batchId: "live-sync", batchDigest: "a".repeat(64), claimToken: "t",
  sessions: [["claude", "sess-1"]], records: [], machineId: "m=srv_live" };

describe("provenance", () => {
  test("the SQL ledger hands the minting entry exactly the commit: no caller-supplied source exists", async () => {
    const sent: unknown[] = [];
    const ledger = sqlLedger(async (text, params) => { sent.push([text, JSON.parse(String(params[0]))]); return { rows: [{ result: { rearmed: 0, invalidated: false, sessionCreated: { minted: 0, reason: "not_live" } } }] }; },
      { acceptanceMode: "canonical", sessionCreated: {} });
    await ledger.commit(COMMIT);
    expect(sent).toHaveLength(1);
    expect(String((sent[0] as [string])[0])).toContain("ingest_commit_batch_session_created_v1");
    expect((sent[0] as [string, unknown])[1]).toEqual(COMMIT);
  });

  test("a live start body is exactly {originId, sessions: [{source, sessionId}]} (1..64); the tenant never comes from it", () => {
    expect(parseLiveStart({ originId: "origin-1", sessions: [{ source: "claude", sessionId: "s-1" }] })).toEqual({ originId: "origin-1", sessions: [["claude", "s-1"]] });
    const one = { source: "claude", sessionId: "s" };
    for (const bad of [null, [], "x", {}, { originId: "o" }, { sessions: [one] }, { originId: "o", sessions: [] },
      { originId: "o", sessions: Array.from({ length: LIVE_START_MAX_SESSIONS + 1 }, () => one) },
      { originId: "o", sessions: [one], tenant: TENANT }, { originId: "o", sessions: [{ ...one, userId: "u" }] },
      { originId: "o", sessions: [{ source: "Claude", sessionId: "s" }] }, { originId: "o", sessions: [{ source: "claude", sessionId: "" }] },
      { originId: "o", sessions: [{ source: "claude", sessionId: "x".repeat(256) }] }, { originId: "has space", sessions: [one] },
      { originId: 7, sessions: [one] }, { originId: "o", sessions: [["claude", "s"]] }])
      expect(parseLiveStart(bad)).toBeUndefined();
  });

  test("the S3 prepare fails the commit on any failure or bad answer, and wakes the sender only when it prepared", async () => {
    const info = { tenant: TENANT, originId: "o", batchKey: "k", claimToken: "t", sessions: [["claude", "s"]] as [string, string][], stored: [["claude", "s"]] as [string, string][] };
    let woke = 0;
    const sent: unknown[] = [];
    await s3Prepare(async (_t, p) => { sent.push(JSON.parse(String(p[0]))); return { rows: [{ result: { prepared: 1, reason: null } }] }; }, () => { woke++; })(info);
    expect(sent).toEqual([{ tenant: TENANT, originId: "o", batchRef: "k", claimToken: "t", sessions: [["claude", "s"]], stored: [["claude", "s"]] }]);
    expect(woke).toBe(1);
    await s3Prepare(async () => ({ rows: [{ result: { prepared: 0, reason: "not_live" } }] }), () => { woke++; })(info);
    expect(woke).toBe(1);
    for (const run of [async () => { throw new Error("down"); }, async () => ({ rows: [{ result: { prepared: -1 } }] }), async () => ({ rows: [] })] as never[])
      await expect(s3Prepare(run)(info)).rejects.toBeInstanceOf(LedgerUnavailableError);
  });

  test("the S3 witness: committed under a token is the record's LastModified; other token superseded; none missing; pending waits", async () => {
    const lm = new Date("2026-12-23T10:00:01.234Z");
    const records: Record<string, { state: string; claimToken: string | null } | "throw"> = {
      "k-ok": { state: "committed", claimToken: "t1" }, "k-other": { state: "committed", claimToken: "t9" },
      "k-pending": { state: "pending", claimToken: "t1" }, "k-old": { state: "pending", claimToken: "t1" }, "k-err": "throw" };
    const store = { async getObject(key: string) {
      const r = records[String(key)];
      if (!r) throw new ObjectStoreError("not_found", "test", "no such key");
      if (r === "throw") throw new Error("boom");
      const doc = { v: 1, originId: "o", batchId: "b", digest: "a".repeat(64), receiptId: "rhr_" + "b".repeat(64), state: r.state,
        claimToken: r.claimToken === "t1" ? "00000000-0000-4000-8000-000000000001" : r.claimToken === "t9" ? "00000000-0000-4000-8000-000000000009" : null,
        fenceVersion: 0, fenceInstance: null, resets: 0, epochs: {} };
      return { body: new Response(JSON.stringify(doc)).body, meta: { lastModified: lm, version: "v1" } };
    } };
    const T1 = "00000000-0000-4000-8000-000000000001";
    const intents = [
      { eventId: "e-ok", batchRef: "k-ok", tokens: [T1], ageSeconds: 1 }, { eventId: "e-other", batchRef: "k-other", tokens: [T1], ageSeconds: 1 },
      { eventId: "e-missing", batchRef: "k-missing", tokens: [T1], ageSeconds: 1 }, { eventId: "e-pending", batchRef: "k-pending", tokens: [T1], ageSeconds: 5 },
      { eventId: "e-old", batchRef: "k-old", tokens: [T1], ageSeconds: 3600 }, { eventId: "e-err", batchRef: "k-err", tokens: [T1], ageSeconds: 1 },
      { eventId: "e-err-old", batchRef: "k-err", tokens: [T1], ageSeconds: 3600 }];
    const resolved: Record<string, unknown>[] = [];
    const run = async (text: string, params: unknown[]) => {
      if (text.includes("s3_pending")) return { rows: [{ result: { intents } }] };
      const p = JSON.parse(String(params[0])) as Record<string, unknown>;
      resolved.push(p);
      return { rows: [{ result: { resolved: true, state: p.outcome === "committed" ? "pending" : "suppressed" } }] };
    };
    const l = logger();
    expect(await resolveS3Witnesses(run, store as never, l.log)).toEqual({ committed: 1, voided: 4, waiting: 2 });
    expect(resolved).toEqual([
      { eventId: "e-ok", outcome: "committed", reason: null, claimToken: T1, acceptedAt: "2026-12-23T10:00:01.234Z" },
      { eventId: "e-other", outcome: "void", reason: "superseded", claimToken: null, acceptedAt: null },
      { eventId: "e-missing", outcome: "void", reason: "missing", claimToken: null, acceptedAt: null },
      { eventId: "e-old", outcome: "void", reason: "uncommitted", claimToken: null, acceptedAt: null },
      // Unreadable for as long as an uncommitted attempt: voided, so it can never hold a page slot for ever.
      { eventId: "e-err-old", outcome: "void", reason: "uncommitted", claimToken: null, acceptedAt: null }]);
  });
});

describe("the sender's settle", () => {
  const EVENT = "00000000-0000-4000-8000-000000000001";
  /**
   * A sender over a fake ledger: `count` leased intents, Control answers `status`, settle answers `settle` (or
   * `settle(n)` for the n-th settle).
   */
  function sender(settle: unknown, status = 200, count = 1) {
    const l = logger();
    const settles: Record<string, unknown>[] = [];
    let posts = 0;
    const run = async (text: string, params: unknown[]) => {
      if (text.includes("session_created_v1_claim"))
        return { rows: [{ result: { witness: "on", reconciled: 0, intents: Array.from({ length: count }, (_, i) =>
          ({ eventId: EVENT.slice(0, -1) + String(i + 1), body: "{}", attempt: 1, leaseToken: `lease-${i + 1}` })) } }] };
      settles.push(JSON.parse(String(params[0])));
      return { rows: [{ result: typeof settle === "function" ? (settle as (n: number) => unknown)(settles.length) : settle }] };
    };
    const s = sessionCreatedV1Sender({ endpoint: "https://control.staging.test" + SESSION_CREATED_V1_PATH, secret: SECRET, run, log: l.log,
      fetch: async () => { posts++; return new Response("{}", { status }); }, random: () => 0.5 });
    return { s, l, settles, posts: () => posts };
  }
  const sends = (l: ReturnType<typeof logger>) => l.lines.filter((x) => x.message === "session.created.v1 send" || x.message === "session.created.v1 send settled without delivery");
  const refusals = (l: ReturnType<typeof logger>) => l.lines.filter((x) => x.fields.outcome === "settle_refused");

  test("delivered only when the settle is accepted: counted and logged once as a send", async () => {
    const { s, l, settles } = sender({ settled: true });
    expect(await s.pass()).toEqual({ claimed: 1, delivered: 1, retried: 0, quarantined: 0, tombstoned: 0, exhausted: 0, refused: 0, witness: "on" });
    expect(settles).toEqual([expect.objectContaining({ eventId: EVENT, leaseToken: "lease-1", outcome: "delivered", status: 200 })]);
    expect(sends(l)).toEqual([expect.objectContaining({ fields: expect.objectContaining({ outcome: "delivered" }) })]);
    expect(refusals(l)).toHaveLength(0);
  });

  test("a refused (stale) settle is not delivered: no delivered count or send log, one refusal with its reason", async () => {
    for (const reason of ["suppressed", "settled", "lease_lost", "missing"]) {
      for (const status of [200, 503, 422]) {
        const { s, l } = sender({ settled: false, reason }, status);
        expect(await s.pass()).toEqual({ claimed: 1, delivered: 0, retried: 0, quarantined: 0, tombstoned: 0, exhausted: 0, refused: 1, witness: "on" });
        expect(sends(l)).toHaveLength(0);
        expect(refusals(l)).toEqual([expect.objectContaining({ fields: expect.objectContaining({ reason, attempted: status === 200 ? "delivered" : status === 503 ? "retry" : "quarantined" }) })]);
      }
    }
  });

  test("a refusal during a refused-credential pause is labelled as never sent", async () => {
    // Control refuses the credential on the first POST: the second intent is put back unsent, and its settle is refused.
    const { s, l, settles, posts } = sender((n: number) => (n === 1 ? { settled: true } : { settled: false, reason: "lease_lost" }), 401, 2);
    expect(await s.pass()).toEqual({ claimed: 2, delivered: 0, retried: 1, quarantined: 0, tombstoned: 0, exhausted: 0, refused: 1, witness: "on" });
    expect(posts()).toBe(1);
    expect(settles.map((x) => [x.outcome, x.refund])).toEqual([["retry", true], ["retry", true]]);
    expect(refusals(l)).toEqual([expect.objectContaining({ fields: expect.objectContaining({ reason: "lease_lost", attempted: "paused", sent: false }) })]);
    // A refusal of an intent that was sent says so.
    const sentOne = sender({ settled: false, reason: "suppressed" }, 200);
    await sentOne.s.pass();
    expect(refusals(sentOne.l)).toEqual([expect.objectContaining({ fields: expect.objectContaining({ attempted: "delivered", sent: true }) })]);
  });

  test("a malformed settle answer is a failed settle: nothing counted, logged as settle_failed", async () => {
    for (const bad of [{}, { settled: "true" }, { settled: false }, { settled: false, reason: "erased" }, { settled: true, reason: "x" }, null]) {
      const { s, l } = sender(bad);
      expect(await s.pass()).toMatchObject({ claimed: 1, delivered: 0, refused: 0 });
      expect(sends(l)).toHaveLength(0);
      expect(l.lines.filter((x) => x.fields.outcome === "settle_failed")).toHaveLength(1);
    }
  });
});

describe("Control's answers", () => {
  const r = (status: number, body = "", headers: Record<string, string> = {}) => new Response(status === 204 ? null : body, { status, headers });
  test("2xx delivered; 409 and 422/400 settled without retry; timeouts, 429, 5xx and the rest retried", async () => {
    expect(await classify(r(200, "{}"), 1, () => 0, 0)).toEqual({ outcome: "delivered", status: 200, code: null });
    expect(await classify(r(204), 1, () => 0, 0)).toMatchObject({ outcome: "delivered" });
    expect(await classify(r(409, JSON.stringify({ error: "key_claimed" })), 1, () => 0, 0)).toEqual({ outcome: "quarantined", status: 409, code: "key_claimed" });
    expect(await classify(r(409, JSON.stringify({ error: { code: "event_mismatch" } })), 1, () => 0, 0)).toEqual({ outcome: "quarantined", status: 409, code: "event_mismatch" });
    expect(await classify(r(409, JSON.stringify({ code: "tombstoned" })), 1, () => 0, 0)).toEqual({ outcome: "tombstoned", status: 409, code: "tombstoned" });
    expect(await classify(r(409, "<html>"), 1, () => 0, 0)).toEqual({ outcome: "quarantined", status: 409, code: "conflict" });
    expect(await classify(r(409, JSON.stringify({ error: "something_else" })), 1, () => 0, 0)).toEqual({ outcome: "quarantined", status: 409, code: "conflict" });
    expect(await classify(r(422), 1, () => 0, 0)).toEqual({ outcome: "quarantined", status: 422, code: "malformed" });
    expect(await classify(r(400), 1, () => 0, 0)).toEqual({ outcome: "quarantined", status: 400, code: "bad_request" });
    expect(await classify(undefined, 1, () => 0, 0, "timeout")).toMatchObject({ outcome: "retry", status: null, code: "timeout" });
    expect(await classify(undefined, 1, () => 0, 0, "network")).toMatchObject({ outcome: "retry", code: "network" });
    expect(await classify(r(429, "", { "retry-after": "30" }), 1, () => 0, 0)).toEqual({ outcome: "retry", status: 429, code: "throttled", retryAfterSeconds: 30 });
    expect(await classify(r(503, "", { "retry-after": new Date(60_000).toUTCString() }), 1, () => 0, 0)).toMatchObject({ outcome: "retry", status: 503, retryAfterSeconds: 60 });
    expect(await classify(r(500), 1, () => 0, 0)).toMatchObject({ outcome: "retry", status: 500, code: "unavailable" });
    // A refused credential or route is not the event's fault: refunded, paused, never exhausted.
    for (const status of [401, 403, 404]) {
      expect(await classify(r(status), 1, () => 0, 0)).toEqual({ outcome: "retry", status, code: `http_${status}`, retryAfterSeconds: PAUSE_S, refund: true });
      expect(await classify(r(status), MAX_ATTEMPTS, () => 0, 0)).toMatchObject({ outcome: "retry", refund: true });
    }
    expect(await classify(r(418), 1, () => 0, 0)).toMatchObject({ outcome: "retry", code: "http_418" });
    expect(await classify(r(302, "", { location: "https://elsewhere.test" }), 1, () => 0, 0)).toMatchObject({ outcome: "retry", code: "http_302" });
    // The attempt bound turns any retry into exhausted.
    expect(await classify(r(503), MAX_ATTEMPTS, () => 0, 0)).toEqual({ outcome: "exhausted", status: 503, code: "unavailable" });
    expect(await classify(undefined, MAX_ATTEMPTS, () => 0, 0, "timeout")).toEqual({ outcome: "exhausted", status: null, code: "timeout" });
  });

  test("backoff is exponential, jittered within [half, whole], capped, and never under Retry-After", () => {
    expect(backoffSeconds(1, () => 0)).toBe(1);
    expect(backoffSeconds(1, () => 1)).toBe(2);
    expect(backoffSeconds(4, () => 0)).toBe(8);
    expect(backoffSeconds(4, () => 0.999)).toBe(16);
    for (let a = 1; a <= MAX_ATTEMPTS + 5; a++)
      for (const x of [0, 0.3, 0.999]) expect(backoffSeconds(a, () => x)).toBeLessThanOrEqual(BACKOFF_CAP_S);
    expect(backoffSeconds(1, () => 0, 600)).toBe(600);
    expect(backoffSeconds(1, () => 0, 10 ** 9)).toBe(RETRY_AFTER_MAX_S);
  });
});

describe("the sender's serialized log lines (src/shared/log.ts logLine, the one writer)", () => {
  const EVENT = "00000000-0000-4000-8000-0000000000aa";
  const LEASE = "11111111-2222-4333-8444-555555555555";
  // Every value a line must never carry: the bearer, the event id, the lease token, the envelope's ids and Control's text.
  const PRIVATE = ["sess-private-7f3a", "org-private-7f3a", "ws-private-7f3a", "user-private-7f3a", "control-said-7f3a"];
  const BODY = JSON.stringify({ type: "session.created.v1", event_id: EVENT, org_id: PRIVATE[1], workspace_id: PRIVATE[2], harness: "claude",
    canonical_session_id: PRIVATE[0], creator_user_id: PRIVATE[3], attribution: "verified", source: "live", accepted_at: "2026-12-22T00:00:00.000000Z" });
  const ENVELOPE = ["ts", "level", "service", "deployment", "deployment_id", "message"];

  /** One pass over `count` leased intents; Control answers `respond(n)`, settle answers `settle(n)`. The lines as emitted. */
  async function serialized(respond: (n: number) => Response, settle: (n: number) => unknown, count = 1) {
    const l = logger();
    let posts = 0, settles = 0;
    const run = async (text: string) => text.includes("session_created_v1_claim")
      ? { rows: [{ result: { witness: "on", reconciled: 0, intents: Array.from({ length: count }, () => ({ eventId: EVENT, body: BODY, attempt: 3, leaseToken: LEASE })) } }] }
      : { rows: [{ result: settle(++settles) }] };
    const s = sessionCreatedV1Sender({ endpoint: "https://control.staging.test" + SESSION_CREATED_V1_PATH, secret: SECRET, run, log: l.log,
      fetch: async () => respond(++posts), random: () => 0.5 });
    await s.pass();
    return l.lines.map((x) => ({ level: x.level, line: logLine(x.level, x.message, x.fields) }));
  }
  const parse = (line: string) => JSON.parse(line) as Record<string, unknown>;
  function safe(lines: { line: string }[]) {
    expect(lines.length).toBeGreaterThan(0);
    for (const { line } of lines) for (const v of [SECRET, EVENT, LEASE, BODY, ...PRIVATE]) expect(line).not.toContain(v);
  }

  test("a refused settle of a sent intent: its reason, what Control answered, sent true, and nothing else", async () => {
    const lines = await serialized(() => new Response(JSON.stringify({ echo: PRIVATE }), { status: 200 }), () => ({ settled: false, reason: "suppressed" }));
    expect(lines).toHaveLength(1);
    expect(lines[0]!.level).toBe("warn");
    const out = parse(lines[0]!.line);
    expect(Object.keys(out).sort()).toEqual([...ENVELOPE, "route", "outcome", "reason", "attempted", "sent", "attempt", "duration_ms"].sort());
    expect(out).toMatchObject({ route: "ingest.session_created_v1", outcome: "settle_refused", reason: "suppressed", attempted: "delivered", sent: true, attempt: 3 });
    expect(typeof out.duration_ms).toBe("number");
    safe(lines);
  });

  test("a refused settle during a refused-credential pause: attempted paused, sent false", async () => {
    const lines = await serialized(() => new Response("", { status: 401 }), (n) => (n === 1 ? { settled: true } : { settled: false, reason: "lease_lost" }), 2);
    const refused = lines.map((x) => parse(x.line)).filter((x) => x.outcome === "settle_refused");
    expect(refused).toHaveLength(1);
    expect(Object.keys(refused[0]!).sort()).toEqual([...ENVELOPE, "route", "outcome", "reason", "attempted", "sent", "attempt", "duration_ms"].sort());
    expect(refused[0]).toMatchObject({ reason: "lease_lost", attempted: "paused", sent: false });
    safe(lines);
  });

  test("every refusal reason and every attempted outcome survives serialization", async () => {
    const answers: [number, string][] = [[200, "delivered"], [503, "retry"], [422, "quarantined"]];
    for (const reason of ["suppressed", "settled", "lease_lost", "missing"])
      for (const [status, attempted] of answers) {
        const lines = await serialized(() => new Response("", { status }), () => ({ settled: false, reason }));
        expect(parse(lines[0]!.line)).toMatchObject({ outcome: "settle_refused", reason, attempted, sent: true });
        safe(lines);
      }
  });

  test("a delivered send: outcome, status, attempt and duration only (no error_code, no refusal fields)", async () => {
    const lines = await serialized(() => new Response("{}", { status: 202 }), () => ({ settled: true }));
    expect(lines).toHaveLength(1);
    expect(lines[0]!.level).toBe("info");
    const out = parse(lines[0]!.line);
    expect(Object.keys(out).sort()).toEqual([...ENVELOPE, "route", "outcome", "status", "attempt", "duration_ms"].sort());
    expect(out).toMatchObject({ message: "session.created.v1 send", route: "ingest.session_created_v1", outcome: "delivered", status: 202, attempt: 3 });
    safe(lines);
  });

  test("a retried send and a quarantined one carry their fixed error code, never Control's text", async () => {
    const retry = await serialized(() => new Response(PRIVATE[4], { status: 503 }), () => ({ settled: true }));
    expect(Object.keys(parse(retry[0]!.line)).sort()).toEqual([...ENVELOPE, "route", "outcome", "status", "error_code", "attempt", "duration_ms"].sort());
    expect(parse(retry[0]!.line)).toMatchObject({ level: "info", outcome: "retry", status: 503, error_code: "unavailable" });
    safe(retry);
    const quarantined = await serialized(() => new Response(JSON.stringify({ error: "key_claimed", detail: PRIVATE[4] }), { status: 409 }), () => ({ settled: true }));
    expect(parse(quarantined[0]!.line)).toMatchObject({ level: "warn", message: "session.created.v1 send settled without delivery", outcome: "quarantined", status: 409, error_code: "key_claimed" });
    safe(quarantined);
  });

  test("attempted is a closed set (the send outcomes and paused) and sent a boolean: anything else is dropped", () => {
    const outcomes: SendOutcome["outcome"][] = ["delivered", "retry", "quarantined", "tombstoned", "exhausted"];
    expect([...SESSION_CREATED_ATTEMPTED_VALUES].sort()).toEqual([...outcomes, "paused"].sort());
    for (const v of SESSION_CREATED_ATTEMPTED_VALUES) expect(sanitizeLogField("attempted", v)).toBe(v);
    for (const v of [SECRET, EVENT, "settle_refused", "", 1, true, null]) expect(sanitizeLogField("attempted", v)).toBeUndefined();
    expect(sanitizeLogField("sent", true)).toBe(true);
    expect(sanitizeLogField("sent", false)).toBe(false);
    for (const v of ["true", 1, 0, EVENT, null]) expect(sanitizeLogField("sent", v)).toBeUndefined();
  });
});
