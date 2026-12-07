/**
 * DefaultAzureCredential for Azure Blob, without the Azure SDK: one credential chain every Azure caller resolves
 * the same way, so a deployment works whether or not the storage account allows Shared Key.
 *
 * Default order (explicit before ambient, so an existing Shared Key deployment never switches identity because a
 * webhook or host injected unrelated identity variables):
 *   1. Account key (Shared Key), when one is configured.
 *   2. Pod-local SAS socket (sas-socket), when configured.
 *   3. Workload identity (AKS): AZURE_FEDERATED_TOKEN_FILE + AZURE_CLIENT_ID + AZURE_TENANT_ID (set by the workload
 *      identity webhook). The projected service-account token is re-read on every refresh (it rotates) and exchanged
 *      at {AZURE_AUTHORITY_HOST}/{tenant}/oauth2/v2.0/token (client_credentials + jwt-bearer client assertion).
 *   4. Managed identity: IDENTITY_ENDPOINT + IDENTITY_HEADER (App Service / Container Apps), else the Azure Instance
 *      Metadata Service (IMDS). The last resort: an absent identity fails the startup self-check with a plain-English
 *      error, never silently. Azure Arc's challenge flow (IDENTITY_ENDPOINT without IDENTITY_HEADER) is refused.
 * Token requests time out (10 s; IMDS 5 s) as retryable errors that name the endpoint.
 *
 * LOCKER_AZURE_AUTH (or the caller's equivalent) pins one mode: default | workload-identity | managed-identity |
 * shared-key | sas-socket. Unset = default (the chain above).
 * Sovereign clouds / private endpoints: AZURE_AUTHORITY_HOST (e.g. https://login.microsoftonline.us) and the blob
 * endpoint are configurable; AZURE_STORAGE_TOKEN_SCOPE overrides the token scope (default
 * https://storage.azure.com/.default).
 * Tokens, keys and SAS values never appear in errors or logs; errors are plain English.
 */
import { readFile } from "node:fs/promises";
import { isAbsolute } from "node:path";
import { cachedProvider } from "../../packages/object-store/src/core.ts";
import type { AzureAuth } from "../../packages/object-store/src/azure.ts";

export type AzureCredentialSource = "workload-identity" | "managed-identity" | "shared-key" | "sas-socket";
export type AzureAuthMode = "default" | AzureCredentialSource;

export const DEFAULT_STORAGE_SCOPE = "https://storage.azure.com/.default";
export const DEFAULT_AUTHORITY_HOST = "https://login.microsoftonline.com";
const IMDS = "http://169.254.169.254/metadata/identity/oauth2/token";

/** A plain-English credential/configuration error (never contains a secret). */
export class AzureCredentialError extends Error {
  constructor(readonly code: string, message: string) {
    super(message);
    this.name = "AzureCredentialError";
  }
}

export interface AzureCredentialInputs {
  /** The auth mode; unset or "" = default chain. */
  mode?: string;
  /** Account key, when one is configured (already read from its Secret/file by the caller). */
  accountKey?: () => string;
  /** SAS lease source, when a SAS socket is configured. */
  sas?: () => Promise<{ sas: string; expiresAt: Date }>;
  env: NodeJS.ProcessEnv;
  fetch?: typeof fetch;
  readFile?: (path: string) => Promise<string>;
  now?: () => number;
}

export interface ResolvedAzureCredential {
  source: AzureCredentialSource;
  auth: AzureAuth;
}

export function azureAuthMode(raw: string | undefined): AzureAuthMode {
  const v = (raw ?? "").trim();
  if (v === "" || v === "default") return "default";
  if (v === "workload-identity" || v === "managed-identity" || v === "shared-key" || v === "sas-socket") return v;
  throw new AzureCredentialError("azure_auth_invalid",
    "Azure auth mode must be one of: default, workload-identity, managed-identity, shared-key, sas-socket.");
}

function scopeOf(env: NodeJS.ProcessEnv): string {
  const s = env.AZURE_STORAGE_TOKEN_SCOPE?.trim() || DEFAULT_STORAGE_SCOPE;
  if (!/^https:\/\/[^\s?#]+\/\.default$/.test(s))
    throw new AzureCredentialError("azure_scope_invalid", "AZURE_STORAGE_TOKEN_SCOPE must be an https resource ending in /.default.");
  return s;
}

function authorityOf(env: NodeJS.ProcessEnv): string {
  const raw = (env.AZURE_AUTHORITY_HOST?.trim() || DEFAULT_AUTHORITY_HOST).replace(/\/+$/, "");
  let u: URL;
  try { u = new URL(raw); } catch { throw new AzureCredentialError("azure_authority_invalid", "AZURE_AUTHORITY_HOST is not a valid URL."); }
  if (u.protocol !== "https:" || u.username || u.password || u.search || u.hash)
    throw new AzureCredentialError("azure_authority_invalid", "AZURE_AUTHORITY_HOST must be an https URL without credentials, query or fragment.");
  return raw;
}

function hasWorkloadIdentity(env: NodeJS.ProcessEnv): boolean {
  return !!(env.AZURE_FEDERATED_TOKEN_FILE && env.AZURE_CLIENT_ID && env.AZURE_TENANT_ID);
}

/** Token response fields from Entra / IMDS: expires_in (seconds) or expires_on (epoch seconds, string or number). */
function tokenOf(body: Record<string, unknown>, now: number): { accessToken: string; expiresAt: Date } {
  const accessToken = typeof body.access_token === "string" ? body.access_token : "";
  if (!accessToken) throw new AzureCredentialError("azure_token_invalid", "The identity endpoint returned no access token.");
  const inSec = Number(body.expires_in), onSec = Number(body.expires_on);
  const expiresAt = Number.isFinite(onSec) && onSec > 1e9 ? new Date(onSec * 1000)
    : Number.isFinite(inSec) && inSec > 0 ? new Date(now + inSec * 1000)
    : new Date(now + 5 * 60_000);
  return { accessToken, expiresAt };
}

/** Workload identity: exchange the projected service-account token for a storage access token. */
export function workloadIdentityToken(inputs: AzureCredentialInputs): () => Promise<{ accessToken: string; expiresAt: Date }> {
  const env = inputs.env, doFetch = inputs.fetch ?? fetch, read = inputs.readFile ?? ((p: string) => readFile(p, "utf8"));
  const now = inputs.now ?? Date.now;
  const file = env.AZURE_FEDERATED_TOKEN_FILE ?? "", clientId = env.AZURE_CLIENT_ID ?? "", tenant = env.AZURE_TENANT_ID ?? "";
  if (!isAbsolute(file) || !/^[0-9a-fA-F-]{36}$/.test(clientId) || !/^[0-9A-Za-z.-]{1,64}$/.test(tenant))
    throw new AzureCredentialError("azure_workload_identity_invalid",
      "Workload identity needs AZURE_FEDERATED_TOKEN_FILE (absolute path), AZURE_CLIENT_ID (a GUID) and AZURE_TENANT_ID. Check the pod has the azure.workload.identity/use label and its service account the client-id annotation.");
  const url = `${authorityOf(env)}/${encodeURIComponent(tenant)}/oauth2/v2.0/token`;
  const scope = scopeOf(env);
  return async () => {
    let assertion: string;
    try { assertion = (await read(file)).trim(); } catch {
      throw new AzureCredentialError("azure_workload_identity_token_unreadable",
        "Could not read the workload identity token file. Is the pod's service account federated and the token volume mounted?");
    }
    let res: Response;
    try {
      res = await doFetch(url, {
        method: "POST",
        headers: { "content-type": "application/x-www-form-urlencoded" },
        body: new URLSearchParams({
          client_id: clientId, scope, grant_type: "client_credentials",
          client_assertion_type: "urn:ietf:params:oauth:client-assertion-type:jwt-bearer", client_assertion: assertion,
        }).toString(),
        redirect: "manual", signal: AbortSignal.timeout(TOKEN_TIMEOUT_MS),
      });
    } catch { throw timedOut("Microsoft Entra token endpoint"); }
    if (!res.ok) {
      // Only the HTTP status and a validated numeric AADSTS code reach the message: the response's free-text fields
      // (error, error_description, trace ids) are never copied, so nothing the endpoint returns can leak through logs.
      let code = `http ${res.status}`;
      try {
        const first = ((await res.json()) as { error_codes?: unknown })?.error_codes;
        const n = Array.isArray(first) ? first[0] : undefined;
        if (typeof n === "number" && Number.isSafeInteger(n) && n > 0 && n < 1e8) code += `, AADSTS${n}`;
      } catch { /* body not JSON */ }
      throw Object.assign(new AzureCredentialError("azure_workload_identity_refused",
        `Microsoft Entra refused the workload identity token exchange (${code}). Check the federated credential on the managed identity / app registration matches this cluster's OIDC issuer and service account subject.`), { retryable: res.status >= 500 || res.status === 408 || res.status === 429 });
    }
    return tokenOf((await res.json()) as Record<string, unknown>, now());
  };
}

/** Managed identity: the App Service / Container Apps identity endpoint (IDENTITY_ENDPOINT + IDENTITY_HEADER), else IMDS.
 * Azure Arc's challenge flow is not supported: IDENTITY_ENDPOINT without IDENTITY_HEADER is refused, never sent to IMDS. */
export function managedIdentityToken(inputs: AzureCredentialInputs): () => Promise<{ accessToken: string; expiresAt: Date }> {
  const env = inputs.env, doFetch = inputs.fetch ?? fetch, now = inputs.now ?? Date.now;
  const resource = scopeOf(env).replace(/\/?\.default$/, "/");
  const clientId = env.AZURE_CLIENT_ID?.trim();
  if (env.IDENTITY_ENDPOINT && !env.IDENTITY_HEADER)
    throw new AzureCredentialError("azure_managed_identity_unsupported",
      "IDENTITY_ENDPOINT is set without IDENTITY_HEADER (the Azure Arc challenge flow), which is not supported. Use workload identity, an App Service / Container Apps managed identity, IMDS, or an account key.");
  return async () => {
    let res: Response;
    try {
      if (env.IDENTITY_ENDPOINT && env.IDENTITY_HEADER) {
        const u = new URL(env.IDENTITY_ENDPOINT);
        u.searchParams.set("api-version", "2019-08-01");
        u.searchParams.set("resource", resource);
        if (clientId) u.searchParams.set("client_id", clientId);
        try { res = await doFetch(u, { headers: { "x-identity-header": env.IDENTITY_HEADER }, redirect: "manual", signal: AbortSignal.timeout(TOKEN_TIMEOUT_MS) }); }
        catch { throw timedOut("managed identity endpoint (IDENTITY_ENDPOINT)"); }
      } else {
        const u = new URL(IMDS);
        u.searchParams.set("api-version", "2018-02-01");
        u.searchParams.set("resource", resource);
        if (clientId) u.searchParams.set("client_id", clientId);
        res = await doFetch(u, { headers: { metadata: "true" }, redirect: "manual", signal: AbortSignal.timeout(5_000) });
      }
    } catch (error) {
      if (error instanceof AzureCredentialError) throw error;
      throw Object.assign(new AzureCredentialError("azure_managed_identity_unavailable",
        "No Azure credential worked: no workload identity is configured, no account key or SAS socket is set, and no managed identity endpoint answered. On AKS enable workload identity (pod label azure.workload.identity/use=true, service account annotation azure.workload.identity/client-id), or assign a managed identity, or configure an account key."), { retryable: true });
    }
    if (!res.ok)
      throw Object.assign(new AzureCredentialError("azure_managed_identity_refused",
        `The managed identity endpoint refused the token request (http ${res.status}). Check the identity is assigned and, for a user-assigned identity, that AZURE_CLIENT_ID is its client id.`), { retryable: res.status >= 500 || res.status === 408 || res.status === 429 });
    return tokenOf((await res.json()) as Record<string, unknown>, now());
  };
}

/**
 * Which credential the chain selects, without building it (no I/O): the pinned mode; else an EXPLICITLY configured
 * credential (an account key, then a SAS socket) wins over ambient identity signals, so an existing Shared Key
 * deployment never switches identity because a webhook or host injected unrelated identity variables; else workload
 * identity, else an explicit managed identity endpoint, else (last resort) managed identity via IMDS. If none exists,
 * the first token request (and the startup self-check) fails with a plain-English error.
 */
export function pickAzureCredentialSource(a: { mode: AzureAuthMode; env: NodeJS.ProcessEnv; hasAccountKey: boolean; hasSas: boolean }): AzureCredentialSource {
  if (a.mode !== "default") return a.mode;
  if (a.hasAccountKey) return "shared-key";
  if (a.hasSas) return "sas-socket";
  if (hasWorkloadIdentity(a.env)) return "workload-identity";
  return "managed-identity";
}

/** Token endpoints get a bounded wait: a blackholed egress must not hang startup with no sentence. */
const TOKEN_TIMEOUT_MS = 10_000;
const timedOut = (what: string) => Object.assign(new AzureCredentialError("azure_token_endpoint_unreachable",
  `Could not reach the ${what} within ${TOKEN_TIMEOUT_MS / 1000} seconds. Check egress to it (private clusters: allow the Entra authority host or the identity endpoint).`), { retryable: true });

/**
 * Resolve the credential once at startup. Bearer tokens are cached until five minutes before expiry
 * (cachedProvider); a failed refresh is retried on the next request.
 */
export function resolveAzureCredential(inputs: AzureCredentialInputs): ResolvedAzureCredential {
  const mode = azureAuthMode(inputs.mode);
  const bearer = (token: () => Promise<{ accessToken: string; expiresAt: Date }>): AzureAuth =>
    ({ kind: "bearer", token: cachedProvider(token) });
  const source = pickAzureCredentialSource({ mode, env: inputs.env, hasAccountKey: !!inputs.accountKey, hasSas: !!inputs.sas });
  switch (source) {
    case "workload-identity": return { source, auth: bearer(workloadIdentityToken(inputs)) };
    case "managed-identity": return { source, auth: bearer(managedIdentityToken(inputs)) };
    case "shared-key": {
      if (!inputs.accountKey) throw new AzureCredentialError("azure_account_key_missing", "Shared Key mode was selected but no account key is configured.");
      return { source, auth: { kind: "sharedKey", accountKey: inputs.accountKey() } };
    }
    case "sas-socket": {
      if (!inputs.sas) throw new AzureCredentialError("azure_sas_socket_missing", "SAS socket mode was selected but no SAS socket is configured.");
      return { source, auth: { kind: "sas", token: inputs.sas } };
    }
  }
}
