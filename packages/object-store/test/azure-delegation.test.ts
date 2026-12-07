/**
 * User delegation SAS and the shared request authorizer (offline). The signature is recomputed independently with
 * node:crypto over the 2020-12-06+ 24-field string-to-sign; a fake Get User Delegation Key endpoint stands in for Azure.
 */
import { describe, expect, test } from "vitest";
import { createHmac } from "node:crypto";
import { azureAuthorizeRequest, createAzureBlobStore } from "../src/azure.js";
import { getUserDelegationKey, signUserDelegationSas, type UserDelegationKey } from "../src/azure-delegation.js";

const KEY: UserDelegationKey = {
  signedOid: "11111111-2222-3333-4444-555555555555", signedTid: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
  signedStart: "2026-12-05T10:00:00Z", signedExpiry: "2026-12-05T12:00:00Z", signedService: "b", signedVersion: "2021-12-02",
  value: Buffer.from("synthetic-user-delegation-key-32b").toString("base64"),
};
const independent = (fields: string[], key: string) => createHmac("sha256", Buffer.from(key, "base64")).update(fields.join("\n")).digest("base64");

describe("signUserDelegationSas", () => {
  test("blob SAS: exact 24-field string-to-sign, independent HMAC, parameters", async () => {
    const q = new URLSearchParams(await signUserDelegationSas({
      account: "acct", container: "sessions", blob: "96bulls/org/a b.json", permissions: "r",
      start: new Date("2026-12-05T10:30:00Z"), expiry: new Date("2026-12-05T11:00:00.123Z"), key: KEY, version: "2021-12-02",
    }));
    const fields = ["r", "2026-12-05T10:30:00Z", "2026-12-05T11:00:00Z", "/blob/acct/sessions/96bulls/org/a b.json",
      KEY.signedOid, KEY.signedTid, KEY.signedStart, KEY.signedExpiry, "b", "2021-12-02",
      "", "", "", "", "", "2021-12-02", "b", "", "", "", "", "", "", ""];
    expect(fields.length).toBe(24);
    expect(q.get("sig")).toBe(independent(fields, KEY.value));
    expect(Object.fromEntries([...q].filter(([k]) => k !== "sig"))).toEqual({
      sv: "2021-12-02", sr: "b", sp: "r", st: "2026-12-05T10:30:00Z", se: "2026-12-05T11:00:00Z",
      skoid: KEY.signedOid, sktid: KEY.signedTid, skt: KEY.signedStart, ske: KEY.signedExpiry, sks: "b", skv: "2021-12-02",
    });
  });

  test("container SAS (sr=c) with protocol: resource without a blob, spr signed", async () => {
    const q = new URLSearchParams(await signUserDelegationSas({
      account: "acct", container: "sessions", permissions: "racwl", expiry: new Date("2026-12-05T11:00:00Z"), key: KEY, protocol: "https",
    }));
    const fields = ["racwl", "", "2026-12-05T11:00:00Z", "/blob/acct/sessions", KEY.signedOid, KEY.signedTid, KEY.signedStart,
      KEY.signedExpiry, "b", "2021-12-02", "", "", "", "", "https", "2021-12-02", "c", "", "", "", "", "", "", ""];
    expect([q.get("sr"), q.get("spr"), q.has("st"), q.get("sig")]).toEqual(["c", "https", false, independent(fields, KEY.value)]);
  });
});

/** A fake Azure endpoint: Get User Delegation Key (bearer only) and blob GETs. */
function fakeAzure(opts: { refuse?: number; refusal?: { header?: string; body?: string } } = {}) {
  const calls: Array<{ method: string; path: string; auth: string | null; query: string }> = [];
  const fetcher = (async (input: Parameters<typeof fetch>[0], init: RequestInit = {}) => {
    const u = new URL(String(input instanceof Request ? input.url : input));
    const h = new Headers(init.headers);
    calls.push({ method: init.method ?? "GET", path: u.pathname, auth: h.get("authorization"), query: u.search });
    if (u.searchParams.get("comp") === "userdelegationkey") {
      if (opts.refuse) {
        const r = opts.refusal ?? { header: "AuthorizationPermissionMismatch", body: "<Error><Code>AuthorizationPermissionMismatch</Code></Error>" };
        return new Response(r.body ?? "", { status: opts.refuse, headers: r.header === undefined ? {} : { "x-ms-error-code": r.header } });
      }
      expect(h.get("authorization")).toBe("Bearer synthetic-access-token");
      const body = String(init.body);
      const start = /<Start>([^<]+)<\/Start>/.exec(body)![1]!, expiry = /<Expiry>([^<]+)<\/Expiry>/.exec(body)![1]!;
      return new Response(`<?xml version="1.0" encoding="utf-8"?><UserDelegationKey><SignedOid>${KEY.signedOid}</SignedOid><SignedTid>${KEY.signedTid}</SignedTid><SignedStart>${start}</SignedStart><SignedExpiry>${expiry}</SignedExpiry><SignedService>b</SignedService><SignedVersion>2021-12-02</SignedVersion><Value>${KEY.value}</Value></UserDelegationKey>`, { status: 200 });
    }
    return new Response("ok", { status: 200 });
  }) as typeof fetch;
  return { fetcher, calls };
}

describe("presignGet", () => {
  test("Entra bearer: user delegation SAS, one delegation key reused across presigns, no Authorization on the URL", async () => {
    const az = fakeAzure();
    const store = createAzureBlobStore({ account: "acct", container: "sessions", auth: { kind: "bearer", token: async () => ({ accessToken: "synthetic-access-token", expiresAt: new Date(Date.now() + 3600_000) }) }, fetch: az.fetcher });
    const a = await store.presignGet("96bulls/org/x.json" as never, 600);
    const b = await store.presignGet("96bulls/org/y.json" as never, 600);
    for (const u of [a, b]) {
      expect(u.origin + u.pathname).toMatch(/^https:\/\/acct\.blob\.core\.windows\.net\/sessions\/96bulls\/org\/[xy]\.json$/);
      expect([u.searchParams.get("sr"), u.searchParams.get("sp"), u.searchParams.get("skoid")]).toEqual(["b", "r", KEY.signedOid]);
      expect(u.searchParams.get("sig")).toBeTruthy();
    }
    expect(az.calls.filter((c) => c.query.includes("userdelegationkey")).length).toBe(1);
  });

  test("a refused delegation key is a plain unauthorized error naming the Azure code, never the token", async () => {
    const az = fakeAzure({ refuse: 403 });
    const store = createAzureBlobStore({ account: "acct", container: "sessions", auth: { kind: "bearer", token: async () => ({ accessToken: "synthetic-access-token" }) }, fetch: az.fetcher });
    const err = await store.presignGet("k" as never, 60).then(() => null, (e: Error & { code?: string }) => e);
    expect(err?.code).toBe("unauthorized");
    expect(String(err?.message)).toContain("AuthorizationPermissionMismatch");
    expect(String(err?.message)).not.toContain("synthetic-access-token");
  });

  test("refusal redaction and kinds: only the status and a letters-only Azure code reach the message; 408 is retryable", async () => {
    const SENSITIVE = "SENSITIVE trace=7f3a user@example.com eyJhbGciOi.sig";
    const refuse = async (status: number, refusal: { header?: string; body?: string }) => {
      const az = fakeAzure({ refuse: status, refusal });
      const store = createAzureBlobStore({ account: "acct", container: "sessions", auth: { kind: "bearer", token: async () => ({ accessToken: "synthetic-access-token" }) }, fetch: az.fetcher });
      return (await store.presignGet("k" as never, 60).then(() => null, (e: Error & { code?: string; status?: number; retryable?: boolean }) => e))!;
    };
    const cases: Array<[number, { header?: string; body?: string }, string, string]> = [
      [403, { header: SENSITIVE }, "unauthorized", "(HTTP 403)"],                                         // free-text header dropped
      [403, { header: "SensitiveLettersOnlyValue" }, "unauthorized", "(HTTP 403)"],                       // unknown letters-only header dropped
      [403, { body: "<Error><Code>SensitiveLettersOnlyValue</Code></Error>" }, "unauthorized", "(HTTP 403)"],  // unknown letters-only XML dropped
      [403, { body: `<Error><Code>${SENSITIVE}</Code><Message>${SENSITIVE}</Message></Error>` }, "unauthorized", "(HTTP 403)"],
      [400, { body: SENSITIVE }, "backend", "(HTTP 400)"],                                                // not XML
      [400, { header: "InvalidHeaderValue", body: `<Error><Message>${SENSITIVE}</Message></Error>` }, "backend", "(HTTP 400, InvalidHeaderValue)"],
      [408, { header: "OperationTimedOut" }, "transient", "(HTTP 408, OperationTimedOut)"],
      [429, {}, "transient", "(HTTP 429)"],
      [503, { body: `<Error><Code>ServerBusy</Code><Message>${SENSITIVE}</Message></Error>` }, "transient", "(HTTP 503, ServerBusy)"],
    ];
    for (const [status, refusal, kind, want] of cases) {
      const err = await refuse(status, refusal);
      expect([err.code, err.status, err.retryable]).toEqual([kind, status, kind === "transient"]);
      expect(err.message).toContain(want);
      for (const leak of ["SENSITIVE", "Sensitive", "example.com", "eyJhbGciOi", "synthetic-access-token"]) expect(err.message).not.toContain(leak);
    }
  });

  test("shared key keeps the service SAS; a vended SAS cannot presign", async () => {
    const key = Buffer.from("k".repeat(32)).toString("base64");
    const sk = await createAzureBlobStore({ account: "acct", container: "c", auth: { kind: "sharedKey", accountKey: key } }).presignGet("x" as never, 60);
    expect([sk.searchParams.get("sr"), sk.searchParams.has("skoid")]).toEqual(["b", false]);
    const sas = createAzureBlobStore({ account: "acct", container: "c", auth: { kind: "sas", token: { sas: "sv=1&sig=x" } } });
    await expect(sas.presignGet("x" as never, 60)).rejects.toMatchObject({ code: "unsupported" });
  });
});

describe("azureAuthorizeRequest", () => {
  const req = () => { const h = new Headers({ "x-ms-version": "2021-12-02", "x-ms-date": new Date(0).toUTCString() }); return { h, u: new URL("https://acct.blob.core.windows.net/c/k?comp=list") }; };
  test("shared key signs the header, SAS adds query parameters, bearer sets Authorization", async () => {
    const a = req(); await azureAuthorizeRequest("acct", { kind: "sharedKey", accountKey: Buffer.from("k").toString("base64") }, "GET", a.u, a.h, 0);
    expect(a.h.get("authorization")).toMatch(/^SharedKey acct:/);
    const b = req(); await azureAuthorizeRequest("acct", { kind: "sas", token: async () => ({ sas: "?sv=1&sig=abc" }) }, "GET", b.u, b.h, 0);
    expect([b.h.has("authorization"), b.u.searchParams.get("sig"), b.u.searchParams.get("comp")]).toEqual([false, "abc", "list"]);
    const c = req(); await azureAuthorizeRequest("acct", { kind: "bearer", token: { accessToken: "t0k" } }, "DELETE", c.u, c.h, 0);
    expect(c.h.get("authorization")).toBe("Bearer t0k");
  });
});

test("getUserDelegationKey sends the KeyInfo window and parses every field", async () => {
  const az = fakeAzure();
  const k = await getUserDelegationKey({ endpoint: "https://acct.blob.core.windows.net", accessToken: "synthetic-access-token",
    start: new Date("2026-12-05T10:00:00.500Z"), expiry: new Date("2026-12-05T11:00:00Z"), version: "2021-12-02", fetch: az.fetcher });
  expect([k.signedStart, k.signedExpiry, k.signedService, k.value]).toEqual(["2026-12-05T10:00:00Z", "2026-12-05T11:00:00Z", "b", KEY.value]);
});

test("presignGet refuses a TTL beyond the 7-day user delegation key maximum, or a non-positive one, before any request", async () => {
  const az = fakeAzure();
  const store = createAzureBlobStore({ account: "acct", container: "sessions", auth: { kind: "bearer", token: async () => ({ accessToken: "synthetic-access-token" }) }, fetch: az.fetcher });
  // The base store refuses out-of-range values; the Azure transport adds the delegation-key margin (7 days exactly is
  // refused: the key must outlive the SAS).
  for (const ttl of [0, -1, Number.NaN, 7 * 24 * 3600]) await expect(store.presignGet("k" as never, ttl)).rejects.toThrow();
  await expect(store.presignGet("k" as never, 7 * 24 * 3600)).rejects.toMatchObject({ code: "unsupported" });
  expect(az.calls).toHaveLength(0);
});

test("cachedProvider: a failed refresh inside the pre-expiry window returns the still-valid token; an expired one rethrows", async () => {
  const { cachedProvider } = await import("../src/core.js");
  let n = 0, fail = false, expiry = Date.now() + 60_000; // inside the 5-minute refresh window
  const get = cachedProvider(async () => { n++; if (fail) throw new Error("identity endpoint down"); return { accessToken: `t${n}`, expiresAt: new Date(expiry) }; });
  expect((await get()).accessToken).toBe("t1");
  fail = true;
  expect((await get()).accessToken).toBe("t1");
  expiry = Date.now() - 1;
  const expired = cachedProvider(async () => { throw new Error("down"); });
  await expect(expired()).rejects.toThrow("down");
});

test("the delegation-key margin applies to Entra only: a Shared Key service SAS keeps the full 7-day range", async () => {
  const key = Buffer.from("k".repeat(32)).toString("base64");
  const sk = createAzureBlobStore({ account: "acct", container: "c", auth: { kind: "sharedKey", accountKey: key } });
  const url = await sk.presignGet("x" as never, 7 * 24 * 3600);
  expect(url.searchParams.get("sr")).toBe("b");
  expect(Date.parse(url.searchParams.get("se")!) - Date.now()).toBeGreaterThan(7 * 24 * 3600 * 1000 - 60_000);
  const az = fakeAzure();
  const entra = createAzureBlobStore({ account: "acct", container: "c", auth: { kind: "bearer", token: async () => ({ accessToken: "synthetic-access-token" }) }, fetch: az.fetcher });
  await expect(entra.presignGet("x" as never, 7 * 24 * 3600)).rejects.toMatchObject({ code: "unsupported" });
  expect(az.calls).toHaveLength(0);
});
