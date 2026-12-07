import { createHmac } from "node:crypto";
import { execFile } from "node:child_process";
import { isAbsolute } from "node:path";
import { performance } from "node:perf_hooks";
import { isPublicKey, seal, type Envelope } from "./envelope.ts";

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const ACCOUNT = /^[a-z0-9]{3,24}$/;
const CONTAINER = /^(?=.{3,63}$)[a-z0-9]+(?:-[a-z0-9]+)*$/;
const VERSION = "2023-11-03";
const refused = () => new Error("Azure SAS issuance unavailable");
function check(value: unknown): asserts value { if (!value) throw refused(); }
function record(value: unknown, keys: string[]): Record<string, unknown> {
  check(value && typeof value === "object" && !Array.isArray(value));
  check(Object.keys(value).sort().join(",") === [...keys].sort().join(","));
  return value as Record<string, unknown>;
}
function timestamp(value: unknown): number {
  check(typeof value === "string" && /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$/.test(value));
  const n = Date.parse(value);
  check(Number.isFinite(n) && new Date(n).toISOString() === value.replace("Z", ".000Z"));
  return n;
}
export interface IssuerProfile {
  account: string; container: string; permissions: "r" | "rl" | "racw" | "racwl"; maxMinutes: number;
}
export interface NativeIssuerPolicy {
  schema: "azure-native-sas-issuer-policy/v1";
  tenantId: string; principalId: string; subscriptionId: string; profiles: IssuerProfile[];
}
export interface IssuerRequest {
  schema: "azure-sas-issuer-request/v1"; requestId: string; publicKey: string; deadline: number;
  profile: IssuerProfile & { uid: string; subscriptionId: string };
}
export interface IssuerResponse {
  schema: "azure-sas-issuer-response/v1"; requestId: string; expiration: string; envelope: Envelope;
}
function profile(value: unknown, extra: string[] = []): asserts value is IssuerProfile {
  const p = record(value, ["account", "container", "permissions", "maxMinutes", ...extra]);
  check(typeof p.account === "string" && ACCOUNT.test(p.account));
  check(typeof p.container === "string" && CONTAINER.test(p.container));
  check(["r", "rl", "racw", "racwl"].includes(p.permissions as string));
  check(Number.isInteger(p.maxMinutes) && (p.maxMinutes as number) >= 15 && (p.maxMinutes as number) <= 60);
}
export function nativeIssuerPolicy(value: unknown): NativeIssuerPolicy {
  const p = record(value, ["schema", "tenantId", "principalId", "subscriptionId", "profiles"]);
  check(p.schema === "azure-native-sas-issuer-policy/v1");
  check([p.tenantId, p.principalId, p.subscriptionId].every(x => typeof x === "string" && UUID.test(x)));
  check(Array.isArray(p.profiles) && p.profiles.length > 0 && p.profiles.length <= 100);
  p.profiles.forEach(x => profile(x));
  check(new Set(p.profiles.map(x => `${x.account}/${x.container}/${x.permissions}`)).size === p.profiles.length);
  return p as unknown as NativeIssuerPolicy;
}
function request(value: unknown, policy: NativeIssuerPolicy, now: number): IssuerRequest {
  const r = record(value, ["schema", "requestId", "publicKey", "deadline", "profile"]);
  check(r.schema === "azure-sas-issuer-request/v1" && typeof r.requestId === "string" && UUID.test(r.requestId));
  check(isPublicKey(r.publicKey) && Number.isSafeInteger(r.deadline));
  check((r.deadline as number) > now && (r.deadline as number) <= now + 60_000);
  profile(r.profile, ["uid", "subscriptionId"]);
  const p = r.profile as IssuerRequest["profile"];
  check(typeof p.uid === "string" && UUID.test(p.uid) && p.subscriptionId === policy.subscriptionId);
  check(policy.profiles.some(a => a.account === p.account && a.container === p.container
    && a.permissions === p.permissions && p.maxMinutes <= a.maxMinutes));
  return r as unknown as IssuerRequest;
}

/** Existing customer login only. Never logs in, switches accounts, reads keys,
 * installs credentials, or exposes CLI diagnostics. The executable is explicit.
 */
export function azureCliStorageToken(executable: string, subscriptionId: string, timeoutMs: number): Promise<string> {
  check(isAbsolute(executable) && !executable.includes("\0") && UUID.test(subscriptionId));
  check(Number.isSafeInteger(timeoutMs) && timeoutMs > 0 && timeoutMs <= 10_000);
  const env: NodeJS.ProcessEnv = { ...process.env, AZURE_CORE_ONLY_SHOW_ERRORS: "true",
    AZURE_CORE_COLLECT_TELEMETRY: "false", AZURE_LOGGING_ENABLE_LOG_FILE: "false" };
  delete env.AZURE_CORE_LOG_LEVEL;
  delete env.AZURE_LOG_LEVEL;
  return new Promise((resolve, reject) => {
    execFile(executable, ["account", "get-access-token", "--subscription", subscriptionId,
      "--resource", "https://storage.azure.com/", "--output", "json", "--only-show-errors"],
    { encoding: "utf8", maxBuffer: 65536, timeout: timeoutMs, killSignal: "SIGKILL", env }, (error, stdout) => {
      try {
        check(!error);
        const result: unknown = JSON.parse(stdout);
        check(result && typeof result === "object" && !Array.isArray(result));
        const v = result as Record<string, unknown>;
        check(v.subscription === subscriptionId && typeof v.accessToken === "string");
        resolve(v.accessToken);
      } catch { reject(refused()); }
    });
  });
}

interface DelegationKey {
  SignedOid: string; SignedTid: string; SignedStart: string; SignedExpiry: string;
  SignedService: string; SignedVersion: string; Value: string;
}
async function boundedXml(response: Response): Promise<string> {
  if (!response.ok || !response.body) {
    await response.body?.cancel().catch(() => {});
    throw refused();
  }
  const reader = response.body.getReader();
  const parts: Uint8Array[] = [];
  let size = 0;
  try {
    for (;;) {
      const part = await reader.read();
      if (part.done) break;
      size += part.value.byteLength;
      check(size <= 16384);
      parts.push(part.value);
    }
    return new TextDecoder("utf-8", { fatal: true }).decode(Buffer.concat(parts));
  } finally { await reader.cancel().catch(() => {}); }
}
/** Azure may echo a requested whole-second time with up to seven fractional
 * digits (for example `...:00.0000000Z`). Compare the exact instant, never the
 * raw string: any non-zero fraction, or a different second, is refused. */
export function sameInstant(provider: string, requested: string): boolean {
  timestamp(requested);
  const m = /^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,7}))?Z$/.exec(provider);
  return !!m && /^0*$/.test(m[2] ?? "") && `${m[1]}Z` === requested && Date.parse(`${m[1]}Z`) === timestamp(requested);
}
function delegationKey(xml: string, policy: NativeIssuerPolicy, start: string, expiry: string): DelegationKey {
  const names = ["SignedOid", "SignedTid", "SignedStart", "SignedExpiry", "SignedService", "SignedVersion", "Value"];
  const body = xml.replace(/^<\?xml version="1\.0" encoding="utf-8"\?>\s*/, "").trim();
  check(body.startsWith("<UserDelegationKey>") && body.endsWith("</UserDelegationKey>"));
  const inner = body.slice("<UserDelegationKey>".length, -"</UserDelegationKey>".length).trim().replace(/>\s+</g, "><");
  const matches = [...inner.matchAll(/<([A-Za-z]+)>([^<>]+)<\/\1>/g)];
  check(matches.length === names.length && matches.map(m => m[0]).join("") === inner);
  check(matches.map(m => m[1]).sort().join(",") === [...names].sort().join(","));
  const k = Object.fromEntries(matches.map(m => [m[1], m[2]])) as unknown as DelegationKey;
  check(k.SignedOid === policy.principalId && k.SignedTid === policy.tenantId);
  check(sameInstant(k.SignedStart, start) && sameInstant(k.SignedExpiry, expiry) && k.SignedService === "b" && k.SignedVersion === VERSION);
  const raw = Buffer.from(k.Value, "base64");
  try { check(raw.length >= 32 && raw.length <= 256 && raw.toString("base64") === k.Value); }
  finally { raw.fill(0); }
  return k;
}
function sign(p: IssuerProfile, k: DelegationKey, start: string, expiry: string): string {
  // The 2020-12-06 signing layout, pinned before the 2025 extensions:
  // https://learn.microsoft.com/rest/api/storageservices/create-user-delegation-sas
  const fields = [p.permissions, start, expiry, `/blob/${p.account}/${p.container}`,
    k.SignedOid, k.SignedTid, k.SignedStart, k.SignedExpiry, k.SignedService, k.SignedVersion,
    "", "", "", "", "https", VERSION, "c", "", "", "", "", "", "", ""];
  const key = Buffer.from(k.Value, "base64");
  let signature: string;
  try { signature = createHmac("sha256", key).update(fields.join("\n")).digest("base64"); }
  finally { key.fill(0); }
  return new URLSearchParams({ sp: p.permissions, st: start, se: expiry, spr: "https", sv: VERSION,
    sr: "c", skoid: k.SignedOid, sktid: k.SignedTid, skt: k.SignedStart, ske: k.SignedExpiry,
    sks: k.SignedService, skv: k.SignedVersion, sig: signature }).toString();
}
export interface NativeIssuerDependencies {
  getToken: (subscriptionId: string, timeoutMs: number) => Promise<string>;
  fetch?: typeof fetch;
  now?: () => number;
  monotonic?: () => number;
}

/** One bounded issuance. Parent identity and delegation key stay in the native
 * operator process. Only a Pod-key-sealed, container-scoped SAS leaves it.
 */
export async function issueNativeAzureSas(input: unknown, configured: unknown, deps: NativeIssuerDependencies): Promise<IssuerResponse> {
  try {
    // Do not carry caller-owned authority across asynchronous credential work.
    const policy = nativeIssuerPolicy(structuredClone(configured));
    const now = deps.now ?? Date.now;
    const monotonic = deps.monotonic ?? (() => performance.now());
    const initial = now();
    check(Number.isSafeInteger(initial));
    const r = request(structuredClone(input), policy, initial);
    const monoDeadline = monotonic() + r.deadline - initial;
    const remaining = () => {
      const duration = Math.floor(Math.min(r.deadline - now(), monoDeadline - monotonic()));
      check(Number.isSafeInteger(duration) && duration > 0);
      return duration;
    };
    const token = await deps.getToken(policy.subscriptionId, Math.min(10000, remaining()));
    // These claims are consistency checks on the trusted CLI result. Azure's
    // authenticated delegation-key response below supplies the identity binding.
    check(typeof token === "string" && token.length <= 32768 && /^[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+$/.test(token));
    const claims = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(Buffer.from(token.split(".")[1]!, "base64url")));
    check(claims && claims.oid === policy.principalId && claims.tid === policy.tenantId);
    check(["https://storage.azure.com", "https://storage.azure.com/"].includes(claims.aud));
    check(Number.isSafeInteger(claims.exp) && claims.exp * 1000 > now() + 30_000);
    remaining();
    const issuedAt = now();
    const iso = (n: number) => new Date(n).toISOString().replace(/\.\d{3}Z$/, "Z");
    const start = iso(issuedAt - 5 * 60_000);
    const expiration = iso(issuedAt + r.profile.maxMinutes * 60_000);
    timestamp(start); timestamp(expiration);
    const response = await (deps.fetch ?? fetch)(`https://${r.profile.account}.blob.core.windows.net/?restype=service&comp=userdelegationkey`, {
      method: "POST", redirect: "error", signal: AbortSignal.timeout(Math.min(10000, remaining())),
      headers: { Authorization: `Bearer ${token}`, "x-ms-version": VERSION,
        "x-ms-date": new Date(issuedAt).toUTCString(), "Content-Type": "application/xml" },
      body: `<?xml version="1.0" encoding="utf-8"?><KeyInfo><Start>${start}</Start><Expiry>${expiration}</Expiry></KeyInfo>`,
    });
    const k = delegationKey(await boundedXml(response), policy, start, expiration);
    remaining();
    check(timestamp(expiration) > now() + 30_000 && timestamp(expiration) <= now() + r.profile.maxMinutes * 60_000);
    const sasToken = sign(r.profile, k, start, expiration);
    const envelope = seal(JSON.stringify({ provider: "azure", subscriptionId: policy.subscriptionId,
      account: r.profile.account, container: r.profile.container, permissions: r.profile.permissions,
      expiration, sasToken }), r.publicKey, r.requestId);
    remaining();
    return { schema: "azure-sas-issuer-response/v1", requestId: r.requestId, expiration, envelope };
  } catch { throw refused(); }
}
