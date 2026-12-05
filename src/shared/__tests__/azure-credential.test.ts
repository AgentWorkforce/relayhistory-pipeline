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
  test("default chain order: workload identity -> explicit managed identity -> account key -> SAS socket -> IMDS", () => {
    const pick = (env: NodeJS.ProcessEnv, hasAccountKey = false, hasSas = false) => pickAzureCredentialSource({ mode: "default", env, hasAccountKey, hasSas });
    expect(pick(WI, true, true)).toBe("workload-identity");
    expect(pick({ IDENTITY_ENDPOINT: "http://127.0.0.1:41000/msi/token" }, true)).toBe("managed-identity");
    expect(pick({}, true, true)).toBe("shared-key");
    expect(pick({}, false, true)).toBe("sas-socket");
    expect(pick({})).toBe("managed-identity");
    // Partial workload identity settings never count as workload identity.
    expect(pick({ AZURE_CLIENT_ID: CLIENT }, true)).toBe("shared-key");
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
    const wi = resolveAzureCredential({ env: WI, fetch: r.f, readFile: async () => "a", accountKey: () => "k" });
    expect(wi.source).toBe("workload-identity");
    const tok = wi.auth.kind === "bearer" && typeof wi.auth.token === "function" ? wi.auth.token : null;
    expect([await tok!(), await tok!()].map((t) => t.accessToken)).toEqual(["t1", "t1"]);
    expect(resolveAzureCredential({ env: {}, accountKey: () => "a2V5" })).toEqual({ source: "shared-key", auth: { kind: "sharedKey", accountKey: "a2V5" } });
    expect(resolveAzureCredential({ env: {}, sas: async () => ({ sas: "x", expiresAt: new Date() }) }).source).toBe("sas-socket");
    expect(() => resolveAzureCredential({ mode: "shared-key", env: {} })).toThrow("no account key is configured");
    expect(() => resolveAzureCredential({ mode: "sas-socket", env: {} })).toThrow("no SAS socket is configured");
  });
});
