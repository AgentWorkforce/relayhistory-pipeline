/**
 * Microsoft Entra paths for Azure Blob that need no account key:
 *   - user delegation keys (Get User Delegation Key) and user delegation SAS signing, so a presigned URL works on an
 *     account with Shared Key access disabled (allowSharedKeyAccess=false);
 *   - one request authorizer shared by the store and the direct REST callers (strict eraser, versioning probe), so
 *     each supports Shared Key, a SAS or an Entra bearer token with the same bytes.
 * Worker-safe: WebCrypto HMAC only, no Node APIs. Errors never carry a token, key or signature.
 */
import { fromBase64, hmacSha256, toBase64 } from "./crypto.js";
import { ObjectStoreError } from "./errors.js";
import { xmlText } from "./xml.js";

/** SAS service version for user delegation SAS: the 2020-12-06 string-to-sign layout (adds signedEncryptionScope). */
/** Azure error codes Get User Delegation Key can return that are safe and useful to name in a diagnostic. */
const KNOWN_DELEGATION_KEY_ERRORS: ReadonlySet<string> = new Set([
  "AuthenticationFailed", "AuthorizationFailure", "AuthorizationPermissionMismatch", "AuthorizationProtocolMismatch",
  "AuthorizationSourceIPMismatch", "AccountIsDisabled", "InvalidAuthenticationInfo", "InvalidHeaderValue",
  "InvalidInput", "InvalidQueryParameterValue", "InvalidXmlDocument", "MissingRequiredHeader", "OperationTimedOut",
  "ServerBusy", "InternalError",
]);

export const USER_DELEGATION_SAS_VERSION = "2021-12-02";

export interface UserDelegationKey {
  signedOid: string;
  signedTid: string;
  signedStart: string;
  signedExpiry: string;
  signedService: string;
  signedVersion: string;
  /** base64 key bytes. */
  value: string;
}

/** ISO-8601 UTC to whole seconds, the form Azure expects for SAS and KeyInfo times. */
export function azureSeconds(date: Date): string {
  return date.toISOString().replace(/\.\d{3}Z$/, "Z");
}

/**
 * Get User Delegation Key (POST {endpoint}/?restype=service&comp=userdelegationkey) with an Entra bearer token. The
 * caller's identity needs Microsoft.Storage/storageAccounts/blobServices/generateUserDelegationKey/action (included
 * in Storage Blob Data Contributor). Validity is at most 7 days by the service; callers ask for much less.
 */
export async function getUserDelegationKey(args: {
  endpoint: string;
  accessToken: string;
  start: Date;
  expiry: Date;
  version: string;
  fetch: typeof fetch;
  signal?: AbortSignal;
}): Promise<UserDelegationKey> {
  const url = new URL(`${args.endpoint.replace(/\/+$/, "")}/`);
  url.searchParams.set("restype", "service");
  url.searchParams.set("comp", "userdelegationkey");
  const body =
    `<?xml version="1.0" encoding="utf-8"?><KeyInfo><Start>${azureSeconds(args.start)}</Start>` +
    `<Expiry>${azureSeconds(args.expiry)}</Expiry></KeyInfo>`;
  const res = await args.fetch(url, {
    method: "POST",
    headers: {
      authorization: `Bearer ${args.accessToken}`,
      "x-ms-version": args.version,
      "x-ms-date": new Date().toUTCString(),
      "content-type": "application/xml",
    },
    body,
    redirect: "manual",
    ...(args.signal ? { signal: args.signal } : {}),
  });
  const text = await res.text();
  if (res.status !== 200) {
    // Only the status and a KNOWN Azure error code (a fixed allowlist) reach the message: the header or XML body is never
    // copied, so even an unknown letters-only value cannot carry data into logs. Kinds follow errorForStatus.
    const raw = res.headers.get("x-ms-error-code") ?? xmlText(text, "Code") ?? "";
    const code = KNOWN_DELEGATION_KEY_ERRORS.has(raw) ? `, ${raw}` : "";
    const status = res.status;
    const kind = status === 401 || status === 403 ? "unauthorized" : status === 408 || status === 429 || status >= 500 ? "transient" : "backend";
    throw new ObjectStoreError(kind, "azure", `user delegation key refused (HTTP ${status}${code})`, { status });
  }
  const field = (name: string) => {
    const v = xmlText(text, name);
    if (!v) throw new ObjectStoreError("backend", "azure", `user delegation key response missing ${name}`);
    return v;
  };
  return {
    signedOid: field("SignedOid"),
    signedTid: field("SignedTid"),
    signedStart: field("SignedStart"),
    signedExpiry: field("SignedExpiry"),
    signedService: field("SignedService"),
    signedVersion: field("SignedVersion"),
    value: field("Value"),
  };
}

/**
 * A user delegation SAS query string (no leading "?") for one blob (sr=b) or a container (sr=c), signed with the
 * delegation key: the 2020-12-06+ string-to-sign (24 fields, "\n"-joined):
 *   sp, st, se, canonicalizedResource, skoid, sktid, skt, ske, sks, skv, saoid, suoid, scid, sip, spr, sv, sr,
 *   snapshotTime, ses, rscc, rscd, rsce, rscl, rsct.
 */
export async function signUserDelegationSas(args: {
  account: string;
  container: string;
  /** The blob name for sr=b; omitted for a container SAS (sr=c). */
  blob?: string;
  permissions: string;
  start?: Date;
  expiry: Date;
  key: UserDelegationKey;
  version?: string;
  protocol?: "https" | "https,http";
}): Promise<string> {
  const sv = args.version ?? USER_DELEGATION_SAS_VERSION;
  const sr = args.blob === undefined ? "c" : "b";
  const st = args.start ? azureSeconds(args.start) : "";
  const se = azureSeconds(args.expiry);
  const resource = `/blob/${args.account}/${args.container}${args.blob === undefined ? "" : `/${args.blob}`}`;
  const spr = args.protocol ?? "";
  const k = args.key;
  const stringToSign = [
    args.permissions, st, se, resource,
    k.signedOid, k.signedTid, k.signedStart, k.signedExpiry, k.signedService, k.signedVersion,
    "", "", "", "", spr, sv, sr, "", "", "", "", "", "", "",
  ].join("\n");
  const sig = toBase64(await hmacSha256(fromBase64(k.value), stringToSign));
  const q = new URLSearchParams();
  q.set("sv", sv);
  q.set("sr", sr);
  q.set("sp", args.permissions);
  if (st) q.set("st", st);
  q.set("se", se);
  if (spr) q.set("spr", spr);
  q.set("skoid", k.signedOid);
  q.set("sktid", k.signedTid);
  q.set("skt", k.signedStart);
  q.set("ske", k.signedExpiry);
  q.set("sks", k.signedService);
  q.set("skv", k.signedVersion);
  q.set("sig", sig);
  return q.toString();
}
