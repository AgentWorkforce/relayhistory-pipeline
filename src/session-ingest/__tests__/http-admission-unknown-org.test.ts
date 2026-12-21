/** INGEST_HTTP_ADMISSION_UNKNOWN_ORGS=refuse (http-admission-unknown-org.ts, Neon exit): an org with no SQL ledger state
 * gets the same retryable HTTP admission stop as a listed org (503, Retry-After, no ledger call); an org with state is
 * admitted as before; an unreadable state is a 503, never an admission; the flag is off unless exactly "refuse". */
import { afterEach, describe, expect, test } from "bun:test";
import { bindingIdentity, createIngestApp, encodeIdentity, IDENTITY_HEADER, SIGNATURE_HEADER, signRequest, SYNC_SCOPE } from "../app.ts";
import { sqlLedger } from "../ledger-sql.ts";
import { HTTP_ADMISSION_STOPPED_RETRY_AFTER_SECONDS } from "../http-admission-stop.ts";
import { HTTP_ADMISSION_UNKNOWN_ORGS_VAR, httpAdmissionRefusesUnknownOrgs, KNOWN_TTL_MS, sqlOrgHasLedgerState, unknownOrgRefusal } from "../http-admission-unknown-org.ts";
import { ingestApp, ingestSettings, type IngestWorkerEnv } from "../worker.ts";
import { batch, record, scratchStore, TENANT } from "./support.ts";

const cleanups: (() => void)[] = [];
afterEach(() => cleanups.splice(0).forEach((f) => f()));

const deliveryBody = async () => JSON.stringify({ protocolVersion: 1, batch: await batch([record({ record_id: "s1" })]) });

/** An app over the real SQL ledger whose every statement is recorded and then fails, with the unknown-org predicate. */
function harness(unknown: ((orgId: string) => Promise<boolean>) | undefined) {
  const s = scratchStore();
  cleanups.push(s.done);
  const sql: string[] = [];
  const ledger = sqlLedger(async (text: string) => { sql.push(text); throw Object.assign(new Error("db down"), { code: "08006" }); });
  const app = createIngestApp({
    deliver: { ledger, target: { store: s.store, keyRoot: "96bulls", sleep: async () => {} } } as never,
    log: () => {},
    identify: (r) => bindingIdentity(r),
    ...(unknown ? { httpAdmissionUnknownOrg: unknown } : {}),
  });
  const send = async (path = "/v1/delivery/batches", method = "POST") => {
    const res = await app.fetch(new Request(`https://x${path}`, {
      method, ...(method === "POST" ? { body: await deliveryBody() } : {}),
      headers: { [IDENTITY_HEADER]: encodeIdentity({ ...TENANT, scopes: [SYNC_SCOPE] }), "x-correlation-id": "corr-unknown" },
    }));
    const text = await res.text();
    return { status: res.status, retryAfter: res.headers.get("retry-after"), json: JSON.parse(text) as { error?: { code: string } } };
  };
  return { sql, send };
}

describe("httpAdmissionRefusesUnknownOrgs (the var's parser)", () => {
  test("unset or blank: off", () => {
    for (const raw of [undefined, "", "  "]) expect(httpAdmissionRefusesUnknownOrgs(raw)).toBe(false);
  });
  test("exactly refuse: on", () => expect(httpAdmissionRefusesUnknownOrgs("refuse")).toBe(true));
  test("anything else throws, naming the var (a typo is never silently off)", () => {
    for (const raw of ["true", "on", "Refuse", " refuse", "refuse ", "1"]) expect(() => httpAdmissionRefusesUnknownOrgs(raw)).toThrow(HTTP_ADMISSION_UNKNOWN_ORGS_VAR);
  });
});

describe("unknownOrgRefusal", () => {
  test("an org without state is refused and re-checked every time; an org with state is remembered for the TTL", async () => {
    const calls: string[] = [];
    let state = new Set<string>(["org-known"]);
    let t = 1_000;
    const refuse = unknownOrgRefusal(async (org) => { calls.push(org); return state.has(org); }, () => t, new Map());
    expect(await refuse("org-new")).toBe(true);
    expect(await refuse("org-new")).toBe(true);
    expect(await refuse("org-known")).toBe(false);
    expect(await refuse("org-known")).toBe(false);
    expect(calls).toEqual(["org-new", "org-new", "org-known"]);
    // A first control lands for org-new: admitted on its very next request (a refusal is never cached).
    state = new Set(["org-known", "org-new"]);
    expect(await refuse("org-new")).toBe(false);
    // Past the TTL a known org is checked again.
    t += KNOWN_TTL_MS;
    expect(await refuse("org-known")).toBe(false);
    expect(calls.filter((c) => c === "org-known")).toHaveLength(2);
  });
  test("a read error propagates (the app turns it into a 503)", async () => {
    const refuse = unknownOrgRefusal(async () => { throw new Error("db down"); }, Date.now, new Map());
    await expect(refuse("org-x")).rejects.toThrow("db down");
  });
});

describe("sqlOrgHasLedgerState", () => {
  test("calls the function with {orgId} and requires a boolean", async () => {
    const seen: unknown[][] = [];
    const yes = sqlOrgHasLedgerState(async (text, params) => { seen.push([text, params]); return { rows: [{ v: true }] }; });
    expect(await yes("org-a")).toBe(true);
    expect(seen).toEqual([["SELECT sessions.ingest_org_has_ledger_state($1::jsonb) AS v", [JSON.stringify({ orgId: "org-a" })]]]);
    for (const rows of [[], [{ v: null }], [{ v: "true" }]]) {
      await expect(sqlOrgHasLedgerState(async () => ({ rows }))("org-a")).rejects.toThrow("unreadable");
    }
  });
});

describe("HTTP admission with the unknown-org refusal", () => {
  test("an org without state: the retryable stop on every admission entry, before any ledger call", async () => {
    const { sql, send } = harness(async () => true);
    for (const path of ["/v1/delivery/batches", "/v1/turns/batches"]) {
      const r = await send(path);
      expect([path, r.status, r.retryAfter, r.json.error?.code]).toEqual([path, 503, String(HTTP_ADMISSION_STOPPED_RETRY_AFTER_SECONDS), "delivery_unavailable"]);
    }
    expect(sql).toEqual([]);
  });
  test("an org with state is admitted as before (reaches the ledger)", async () => {
    const { sql, send } = harness(async () => false);
    const r = await send();
    expect(r.retryAfter).toBeNull();
    expect(sql.length).toBeGreaterThan(0);
  });
  test("an unreadable state is a 503 without Retry-After's stop semantics and never reaches the ledger", async () => {
    const { sql, send } = harness(async () => { throw new Error("db down"); });
    const r = await send();
    expect(r.status).toBe(503);
    expect(r.retryAfter).toBeNull();
    expect(sql).toEqual([]);
  });
  test("reads are untouched", async () => {
    let asked = 0;
    const { send } = harness(async () => { asked++; return true; });
    expect((await send("/v1/delivery/limits", "GET")).status).toBe(200);
    expect(asked).toBe(0);
  });
});

describe("worker settings", () => {
  const full: IngestWorkerEnv = {
    HYPERDRIVE: { connectionString: "postgres://synthetic-invalid-unused" },
    INGEST_FANOUT: { async send() { throw Error("queue_unused"); }, async sendBatch() { throw Error("queue_unused"); } },
    S3_ACCESS_KEY_ID: "synthetic", S3_SECRET_ACCESS_KEY: "synthetic", INGEST_SIGNING_KEY: "synthetic", INGEST_S3_BUCKET: "synthetic", INGEST_KMS_KEY_ARN: "synthetic",
  };
  test("unset or empty: no key (byte-for-byte as before); refuse: on; a typo refuses startup", async () => {
    expect(Object.hasOwn((await ingestSettings(full))!, "httpAdmissionUnknownOrgs")).toBe(false);
    expect(Object.hasOwn((await ingestSettings({ ...full, INGEST_HTTP_ADMISSION_UNKNOWN_ORGS: "" }))!, "httpAdmissionUnknownOrgs")).toBe(false);
    expect((await ingestSettings({ ...full, INGEST_HTTP_ADMISSION_UNKNOWN_ORGS: "refuse" }))!.httpAdmissionUnknownOrgs).toBe(true);
    await expect(ingestSettings({ ...full, INGEST_HTTP_ADMISSION_UNKNOWN_ORGS: "on" })).rejects.toThrow(HTTP_ADMISSION_UNKNOWN_ORGS_VAR);
  });
  test("on: the Worker asks the ingest function through its own SQL connection before the ledger", async () => {
    const env = { ...full, INGEST_HTTP_ADMISSION_UNKNOWN_ORGS: "refuse" };
    const settings = (await ingestSettings(env))!;
    const s = scratchStore();
    cleanups.push(s.done);
    const statements: string[] = [];
    const run = async (text: string) => {
      statements.push(text);
      if (text.includes("ingest_org_has_ledger_state")) return { rows: [{ v: false }] };
      throw Object.assign(new Error("db down"), { code: "08006" });
    };
    const app = ingestApp(env, settings, run, { store: s.store, keyRoot: settings.keyRoot } as never);
    const identity = encodeIdentity({ ...TENANT, orgId: "org-never-seen", scopes: [SYNC_SCOPE] });
    const body = new TextEncoder().encode(await deliveryBody());
    const res = await app.request("/v1/delivery/batches", {
      method: "POST", body,
      headers: { "content-type": "application/json", [IDENTITY_HEADER]: identity,
        [SIGNATURE_HEADER]: signRequest(settings.signingKey, Math.floor(Date.now() / 1000), "POST", "/v1/delivery/batches", identity, body) },
    });
    expect(res.status).toBe(503);
    expect(res.headers.get("retry-after")).toBe(String(HTTP_ADMISSION_STOPPED_RETRY_AFTER_SECONDS));
    expect(statements).toEqual(["SELECT sessions.ingest_org_has_ledger_state($1::jsonb) AS v"]);
  });
});
