/**
 * DefaultAzureCredential chain (azure-credential.ts), offline: fake Entra token endpoint, fake IMDS and App Service
 * identity endpoints, an in-memory projected token file. No network, cloud or real credential.
 */
import { describe, expect, test } from "bun:test";
import {
  AzureCredentialError, azureAuthMode, managedIdentityToken, pickAzureCredentialSource, resolveAzureCredential, workloadIdentityToken,
} from "../azure-credential.ts";

const CLIENT = "00000000-1111-2222-3333-444444444444";
const TENANT = "tenant-guid-like";
const WI = { AZURE_FEDERATED_TOKEN_FILE: "/var/run/secrets/azure/tokens/azure-identity-token", AZURE_CLIENT_ID: CLIENT, AZURE_TENANT_ID: TENANT };

function recorder(answer: (u: URL, init: RequestInit) => Response) {
  const calls: Array<{ url: URL; init: RequestInit }> = [];
  const f = (async (input: Parameters<typeof fetch>[0], init: RequestInit = {}) => {
    const url = new URL(String(input instanceof Request ? input.url : input));
    calls.push({ url, init });
    return answer(url, init);
  }) as typeof fetch;
  return { f, calls };
}

describe("pickAzureCredentialSource (no I/O)", () => {
  test("default chain order: an explicit key, then a SAS socket, win over ambient identity; then workload identity; then managed identity", () => {
    const pick = (env: NodeJS.ProcessEnv, hasAccountKey = false, hasSas = false) => pickAzureCredentialSource({ mode: "default", env, hasAccountKey, hasSas });
    // Regression guard: an existing Shared Key deployment never switches identity because a webhook or host injected
    // unrelated identity variables (workload identity for Key Vault CSI, an App Service / Container Apps identity).
    expect(pick(WI, true, true)).toBe("shared-key");
    expect(pick({ IDENTITY_ENDPOINT: "http://127.0.0.1:41000/msi/token", IDENTITY_HEADER: "h" }, true)).toBe("shared-key");
    expect(pick(WI, false, true)).toBe("sas-socket");
    // No explicit credential: ambient identity.
    expect(pick(WI)).toBe("workload-identity");
    expect(pick({ IDENTITY_ENDPOINT: "http://127.0.0.1:41000/msi/token", IDENTITY_HEADER: "h" })).toBe("managed-identity");
    expect(pick({})).toBe("managed-identity");
    // Partial workload identity settings never count as workload identity.
    expect(pick({ AZURE_CLIENT_ID: CLIENT })).toBe("managed-identity");
  });
  test("a pinned mode wins; an unknown mode is refused in plain English", () => {
    expect(pickAzureCredentialSource({ mode: "shared-key", env: WI, hasAccountKey: true, hasSas: false })).toBe("shared-key");
    expect(azureAuthMode(undefined)).toBe("default");
    expect(() => azureAuthMode("entra")).toThrow("must be one of: default, workload-identity, managed-identity, shared-key, sas-socket");
  });
});

describe("workload identity", () => {
  test("exchanges the projected token (re-read every refresh) for a storage token at the configured authority", async () => {
    let assertion = "projected-sa-token-1";
    const r = recorder(() => Response.json({ access_token: "storage-access-token", expires_in: 3600, token_type: "Bearer" }));
    const get = workloadIdentityToken({ env: { ...WI, AZURE_AUTHORITY_HOST: "https://login.microsoftonline.us/" }, fetch: r.f, readFile: async () => assertion, now: () => 1_000_000 });
    const t1 = await get();
    assertion = "projected-sa-token-2";
    await get();
    expect(t1).toEqual({ accessToken: "storage-access-token", expiresAt: new Date(1_000_000 + 3600_000) });
    expect(r.calls.map((c) => c.url.href)).toEqual([`https://login.microsoftonline.us/${TENANT}/oauth2/v2.0/token`, `https://login.microsoftonline.us/${TENANT}/oauth2/v2.0/token`]);
    const form = (i: number) => new URLSearchParams(String(r.calls[i]!.init.body));
    expect(Object.fromEntries(form(0))).toEqual({
      client_id: CLIENT, scope: "https://storage.azure.com/.default", grant_type: "client_credentials",
      client_assertion_type: "urn:ietf:params:oauth:client-assertion-type:jwt-bearer", client_assertion: "projected-sa-token-1",
    });
    expect(form(1).get("client_assertion")).toBe("projected-sa-token-2");
  });

  test("custom scope (sovereign clouds) and refusals are plain English with the AADSTS code, never the assertion", async () => {
    const r = recorder(() => new Response(JSON.stringify({ error: "invalid_client", error_codes: [70021] }), { status: 400 }));
    const get = workloadIdentityToken({ env: { ...WI, AZURE_STORAGE_TOKEN_SCOPE: "https://storage.azure.com/.default" }, fetch: r.f, readFile: async () => "secret-assertion" });
    const err = await get().then(() => null, (e: AzureCredentialError) => e);
    expect(err?.code).toBe("azure_workload_identity_refused");
    expect(err?.message).toContain("AADSTS70021");
    expect(err?.message).toContain("federated credential");
    expect(err?.message).not.toContain("secret-assertion");
    expect(() => workloadIdentityToken({ env: { ...WI, AZURE_STORAGE_TOKEN_SCOPE: "storage" } })).toThrow("must be an https resource ending in /.default");
    expect(() => workloadIdentityToken({ env: { ...WI, AZURE_AUTHORITY_HOST: "http://login.example" } })).toThrow("AZURE_AUTHORITY_HOST must be an https URL");
    expect(() => workloadIdentityToken({ env: { ...WI, AZURE_CLIENT_ID: "nope" } })).toThrow("azure.workload.identity/use label");
    const unreadable = workloadIdentityToken({ env: WI, fetch: r.f, readFile: async () => { throw new Error("ENOENT /var/run/secrets/x"); } });
    const e2 = await unreadable().then(() => null, (e: AzureCredentialError) => e);
    expect([e2?.code, e2?.message.includes("ENOENT")]).toEqual(["azure_workload_identity_token_unreadable", false]);
  });

  test("redaction: a refusal's message carries only the HTTP status and a validated numeric AADSTS code, never response text", async () => {
    const SENSITIVE = "SENSITIVE-trace-7f3a eyJhbGciOi.secret.sig tenant=contoso.example user@example.com";
    const refuse = async (body: string, status = 401) => {
      const r = recorder(() => new Response(body, { status }));
      const get = workloadIdentityToken({ env: WI, fetch: r.f, readFile: async () => "secret-assertion" });
      return (await get().then(() => null, (e: AzureCredentialError) => e))!;
    };
    const cases: Array<[string, string]> = [
      // free-text fields only: status alone
      [JSON.stringify({ error: SENSITIVE, error_description: SENSITIVE, trace_id: SENSITIVE }), "(http 401)"],
      // non-numeric or out-of-range error codes are ignored
      [JSON.stringify({ error: SENSITIVE, error_codes: [SENSITIVE] }), "(http 401)"],
      [JSON.stringify({ error_codes: ["70021"] }), "(http 401)"],
      [JSON.stringify({ error_codes: [1.5] }), "(http 401)"],
      [JSON.stringify({ error_codes: [-1] }), "(http 401)"],
      [JSON.stringify({ error_codes: [1e12] }), "(http 401)"],
      [JSON.stringify({ error_codes: { 0: 70021 } }), "(http 401)"],
      [JSON.stringify(null), "(http 401)"],
      [SENSITIVE, "(http 401)"],                                                   // not JSON
      // a valid numeric code is kept, the free text beside it is not
      [JSON.stringify({ error: SENSITIVE, error_description: SENSITIVE, error_codes: [700016, 1] }), "(http 401, AADSTS700016)"],
    ];
    for (const [body, want] of cases) {
      const err = await refuse(body);
      expect(err.code).toBe("azure_workload_identity_refused");
      expect(err.message).toContain(want);
      for (const leak of ["SENSITIVE", "eyJhbGciOi", "contoso", "@example.com", "secret-assertion", "invalid_client"]) expect(err.message).not.toContain(leak);
    }
  });
});

describe("managed identity", () => {
  test("IMDS: Metadata header, storage resource, user-assigned client_id, expires_on honoured", async () => {
    const r = recorder(() => Response.json({ access_token: "imds-token", expires_on: "1900000000" }));
    const t = await managedIdentityToken({ env: { AZURE_CLIENT_ID: CLIENT }, fetch: r.f })();
    const c = r.calls[0]!;
    expect([c.url.origin + c.url.pathname, c.url.searchParams.get("resource"), c.url.searchParams.get("client_id"), new Headers(c.init.headers).get("metadata")])
      .toEqual(["http://169.254.169.254/metadata/identity/oauth2/token", "https://storage.azure.com/", CLIENT, "true"]);
    expect(t).toEqual({ accessToken: "imds-token", expiresAt: new Date(1900000000 * 1000) });
  });
  test("App Service / Arc identity endpoint with its header; an absent endpoint is a plain error", async () => {
    const r = recorder(() => Response.json({ access_token: "app-token", expires_in: 600 }));
    await managedIdentityToken({ env: { IDENTITY_ENDPOINT: "http://127.0.0.1:41000/msi/token", IDENTITY_HEADER: "hdr" }, fetch: r.f, now: () => 0 })();
    expect([r.calls[0]!.url.searchParams.get("api-version"), new Headers(r.calls[0]!.init.headers).get("x-identity-header")]).toEqual(["2019-08-01", "hdr"]);
    const down = managedIdentityToken({ env: {}, fetch: (async () => { throw new TypeError("connect ECONNREFUSED"); }) as never });
    const e = await down().then(() => null, (x: AzureCredentialError) => x);
    expect(e?.code).toBe("azure_managed_identity_unavailable");
    expect(e?.message).toContain("No Azure credential worked");
  });
});

describe("resolveAzureCredential", () => {
  test("bearer for Entra sources (token cached), shared key and SAS passed through, missing inputs refused", async () => {
    let n = 0;
    const r = recorder(() => { n++; return Response.json({ access_token: `t${n}`, expires_in: 3600 }); });
    const wi = resolveAzureCredential({ env: WI, fetch: r.f, readFile: async () => "a" });
    // The same environment with a configured key resolves to the key (explicit beats ambient), unless pinned.
    expect(resolveAzureCredential({ env: WI, accountKey: () => "a2V5" }).source).toBe("shared-key");
    expect(resolveAzureCredential({ mode: "workload-identity", env: WI, fetch: r.f, readFile: async () => "a", accountKey: () => "a2V5" }).source).toBe("workload-identity");
    expect(wi.source).toBe("workload-identity");
    const tok = wi.auth.kind === "bearer" && typeof wi.auth.token === "function" ? wi.auth.token : null;
    expect([await tok!(), await tok!()].map((t) => t.accessToken)).toEqual(["t1", "t1"]);
    expect(resolveAzureCredential({ env: {}, accountKey: () => "a2V5" })).toEqual({ source: "shared-key", auth: { kind: "sharedKey", accountKey: "a2V5" } });
    expect(resolveAzureCredential({ env: {}, sas: async () => ({ sas: "x", expiresAt: new Date() }) }).source).toBe("sas-socket");
    expect(() => resolveAzureCredential({ mode: "shared-key", env: {} })).toThrow("no account key is configured");
    expect(() => resolveAzureCredential({ mode: "sas-socket", env: {} })).toThrow("no SAS socket is configured");
  });
});

describe("bounded token requests and unsupported identity shapes", () => {
  test("a blackholed Entra token endpoint or identity endpoint fails within the timeout as a retryable, plain error", async () => {
    const hang = (async () => { throw Object.assign(new Error("The operation timed out."), { name: "TimeoutError" }); }) as unknown as typeof fetch;
    const e1 = await workloadIdentityToken({ env: WI, fetch: hang, readFile: async () => "a" })().then(() => null, (e: AzureCredentialError & { retryable?: boolean }) => e);
    expect([e1?.code, e1?.retryable, e1?.message.includes("Microsoft Entra token endpoint")]).toEqual(["azure_token_endpoint_unreachable", true, true]);
    const e2 = await managedIdentityToken({ env: { IDENTITY_ENDPOINT: "http://127.0.0.1:41000/msi/token", IDENTITY_HEADER: "h" }, fetch: hang })().then(() => null, (e: AzureCredentialError & { retryable?: boolean }) => e);
    expect([e2?.code, e2?.retryable]).toEqual(["azure_token_endpoint_unreachable", true]);
  });
  test("IDENTITY_ENDPOINT without IDENTITY_HEADER (Azure Arc's challenge flow) is refused, never sent to IMDS", () => {
    let calls = 0;
    expect(() => managedIdentityToken({ env: { IDENTITY_ENDPOINT: "http://127.0.0.1:40342/metadata/identity/oauth2/token" }, fetch: (async () => { calls++; return new Response(); }) as never }))
      .toThrow("IDENTITY_ENDPOINT is set without IDENTITY_HEADER");
    expect(calls).toBe(0);
  });
});

test("token endpoints: 429 and 408 are retryable like 5xx; a 400 is not", async () => {
  const answer = (status: number) => (async () => new Response(JSON.stringify({ error: "x" }), { status })) as unknown as typeof fetch;
  for (const [status, retryable] of [[429, true], [408, true], [503, true], [400, false]] as const) {
    const wi = await workloadIdentityToken({ env: WI, fetch: answer(status), readFile: async () => "a" })().then(() => null, (e: { retryable?: boolean }) => e);
    const mi = await managedIdentityToken({ env: {}, fetch: answer(status) })().then(() => null, (e: { retryable?: boolean }) => e);
    expect([status, wi?.retryable, mi?.retryable]).toEqual([status, retryable, retryable]);
  }
});
