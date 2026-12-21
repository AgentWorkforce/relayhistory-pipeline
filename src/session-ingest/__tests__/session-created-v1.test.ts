/** session-created-v1.ts without a database: the flag and its no-op cases, provenance, the response classes and the backoff. */
import { describe, expect, test } from "bun:test";
import type { CommitInput } from "../ledger.ts";
import { sqlLedger } from "../ledger-sql.ts";
import {
  BACKOFF_CAP_S, MAX_ATTEMPTS, PAUSE_S, RETRY_AFTER_MAX_S, SESSION_CREATED_V1_PATH, admissionProvenance, backoffSeconds, classify, selfhostSessionCreatedV1,
  sessionCreatedSource, sessionCreatedV1Sender, sessionCreatedV1Settings, type AdmissionProvenance,
} from "../session-created-v1.ts";
import { TENANT } from "./support.ts";

const SECRET = "staging-session-created-secret-0001";
const ON = { SESSION_CREATED_V1_ENABLED: "true", SESSION_CREATED_V1_CONTROL_URL: "https://control.staging.test", SESSION_CREATED_V1_CONTROL_SECRET: SECRET };

function logger() {
  const lines: { message: string; fields: Record<string, unknown> }[] = [];
  const at = (message: string, fields: Record<string, unknown> = {}) => void lines.push({ message, fields });
  return { lines, log: { info: at, warn: at, error: at } };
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

  test("the S3 ledger is fenced off: enabled, it builds nothing and says why", () => {
    const l = logger();
    let built = false;
    expect(selfhostSessionCreatedV1(ON, { run: async () => { throw new Error("no SQL"); }, s3: true, log: l.log, seams: { start: false, onSender: () => { built = true; } } })).toBeUndefined();
    expect(built).toBe(false);
    expect(l.lines.map((x) => x.fields.reason)).toEqual(["s3_ledger"]);
    // Off: nothing at all, on either ledger.
    expect(selfhostSessionCreatedV1({}, { run: async () => ({ rows: [] }), s3: false, log: l.log })).toBeUndefined();
  });
});

/** A commit as both self-host admission paths hand it to the ledger, every client-controlled field saying live. */
const COMMIT: CommitInput = { tenant: TENANT, originId: "live", batchId: "live-sync", batchDigest: "a".repeat(64), claimToken: "t",
  sessions: [["claude", "sess-1"]], records: [], machineId: "m=srv_live" };

describe("provenance", () => {
  test("live only for an authenticated live-sync admission with no marker; anything else is unknown or its marker", () => {
    const live: AdmissionProvenance = { route: "live_sync", authenticated: true };
    expect(sessionCreatedSource(live)).toBe("live");
    expect(sessionCreatedSource({ ...live, authenticated: false })).toBe("unknown");
    expect(sessionCreatedSource({ route: "history_export", authenticated: true })).toBe("unknown");
    expect(sessionCreatedSource({ route: "unrecorded", authenticated: true })).toBe("unknown");
    for (const marker of ["replay", "reconstruction", "legacy_replay"] as const) {
      expect(sessionCreatedSource({ ...live, marker })).toBe(marker);
      expect(sessionCreatedSource({ route: "history_export", authenticated: true, marker })).toBe(marker);
    }
    // Missing or malformed evidence is ambiguous: unknown, never live.
    expect(sessionCreatedSource(undefined)).toBe("unknown");
    for (const bad of [null, "live", { route: "LIVE_SYNC", authenticated: true }, { route: "live_sync", authenticated: "true" }, { route: "live_sync" },
      { ...live, marker: "backfill" }, { ...live, marker: "live" }, { ...live, marker: null }])
      expect(sessionCreatedSource(bad as never)).toBe("unknown");
  });

  test("no admission path can prove live today: whatever the commit carries, its provenance is unrecorded", () => {
    expect(admissionProvenance(COMMIT)).toEqual({ route: "unrecorded", authenticated: false });
    expect(sessionCreatedSource(admissionProvenance(COMMIT))).toBe("unknown");
  });

  test("the producer as deployed sends unknown on every commit and says so once", async () => {
    const l = logger();
    const p = selfhostSessionCreatedV1(ON, { run: async () => ({ rows: [] }), s3: false, log: l.log, seams: { start: false } })!;
    expect(p.commit.source(COMMIT)).toBe("unknown");
    expect(l.lines.filter((x) => x.fields.reason === "provenance_unproven")).toHaveLength(1);
    await p.close();
  });

  test("the ledger fails closed: a throwing or malformed source is sent as unknown", async () => {
    for (const source of [() => { throw new Error("no evidence"); }, () => "Live", () => undefined, () => "live " ] as never[]) {
      const sent: unknown[] = [];
      const ledger = sqlLedger(async (_text, params) => { sent.push(JSON.parse(String(params[0]))); return { rows: [{ result: { rearmed: 0, invalidated: false, sessionCreated: { minted: 0 } } }] }; },
        { acceptanceMode: "canonical", sessionCreated: { source } });
      await ledger.commit(COMMIT).catch(() => {});
      expect(sent).toHaveLength(1);
      expect((sent[0] as { sessionCreated: unknown }).sessionCreated).toEqual({ source: "unknown" });
    }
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
