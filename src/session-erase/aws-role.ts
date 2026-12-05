/**
 * The operator eraser's dedicated AWS role (self-host on EKS with Pod Identity).
 *
 * On EKS Pod Identity the ingest pod's own identity is the WRITER role. The eraser never signs a store or search
 * request with it: the pod's credentials (the EKS Pod Identity / container credentials endpoint, shared/locker.ts
 * podIdentityCredentials) are used for exactly two STS calls, GetCallerIdentity and AssumeRole of the configured
 * SESSION_ERASE_AWS_ROLE_ARN, and every S3 and OpenSearch request of the eraser is signed with the ASSUMED role's
 * session. "Writer credentials are never a fallback" keeps holding: a failed assume is a failure, never a retry with
 * the pod's own keys.
 *
 * Refusals (SessionEraseRefused code, never a value):
 *   s3_auth_invalid / opensearch_auth_invalid   an auth mode other than the listed ones
 *   s3_auth_ambiguous / opensearch_auth_ambiguous   role / sigv4 auth with a static key or basic-auth user also set
 *   aws_role_invalid           SESSION_ERASE_AWS_ROLE_ARN is not an IAM role ARN
 *   aws_role_unused            a role ARN is set while neither S3 nor OpenSearch selects role auth
 *   aws_role_required          role auth is selected without a role ARN
 *   aws_ambient_missing        no Pod Identity credentials endpoint in the environment
 *   aws_ambient_untrusted      the endpoint is not the Pod Identity agent / ECS endpoint / loopback (no token sent)
 *   aws_role_is_ambient        the pod already runs AS the eraser role (writer and eraser would be one identity)
 *   aws_role_mismatch          STS answered with a session of another role or account
 *   aws_role_azure_unsupported OpenSearch sigv4 on LOCKER_PROVIDER=azure (the role is S3-store only)
 * Failures (retryable, code only): aws_sts_http_<status>, aws_sts_response, aws_sts_network, aws_ambient_unavailable,
 * aws_role_refresh_timeout.
 *
 * Every refresh is bounded: each ambient and STS request (headers AND body) aborts after
 * SESSION_ERASE_STS_REQUEST_TIMEOUT_MS, and the whole refresh (ambient read, GetCallerIdentity, AssumeRole) fails with
 * aws_role_refresh_timeout after SESSION_ERASE_ROLE_REFRESH_DEADLINE_MS whatever the ports do. A credential is awaited
 * before a store request is dispatched (and before its deadline is armed), so a stalled refresh fails that request
 * unsent instead of waiting forever.
 */
import { sha256Hex } from "../../packages/object-store/src/crypto.ts";
import { signRequest, type AwsCredentials } from "../../packages/object-store/src/sigv4.ts";
import { cachedProvider } from "../../packages/object-store/src/core.ts";
import { podIdentityCredentials, trustedCredentialsUri } from "../shared/locker.ts";
import { SessionEraseRefused } from "./selfhost-eraser.ts";

export type SessionEraseS3Auth = "static" | "role";
export type SessionEraseOpenSearchAuth = "basic" | "sigv4";

/** The fixed STS session name: the eraser's own requests are recognizable in CloudTrail. */
export const SESSION_ERASE_ROLE_SESSION_NAME = "96bulls-session-erase";
/** The shortest STS session (role chaining allows at most one hour): little exposure, refreshed before expiry. */
export const SESSION_ERASE_ROLE_DURATION_SECONDS = 900;
const MAX_STS_BODY = 16384;
/** Each ambient / STS request, body included. */
export const SESSION_ERASE_STS_REQUEST_TIMEOUT_MS = 10_000;
/** One whole refresh: the ambient read and both STS calls. */
export const SESSION_ERASE_ROLE_REFRESH_DEADLINE_MS = 25_000;
const ROLE_ARN = /^arn:(aws|aws-us-gov|aws-cn):iam::(\d{12}):role\/((?:[\x21-\x7e]{1,510}\/)?)([\w+=,.@-]{1,64})$/;
const REGION = /^[a-z]{2}(-[a-z]+)+-\d{1,2}$/;

const refuse = (code: string): never => {
  throw new SessionEraseRefused(code);
};
const failure = (code: string, retryable = true) => Object.assign(new Error(`session_erase_${code}`), { code: `session_erase_${code}`, retryable });

function choice<T extends string>(raw: string | undefined, allowed: readonly T[], fallback: T, code: string): T {
  if (raw === undefined || raw === "") return fallback;
  if (!(allowed as readonly string[]).includes(raw)) refuse(code);
  return raw as T;
}

const STATIC_KEY_VARS = ["SESSION_ERASE_S3_ACCESS_KEY_ID", "SESSION_ERASE_S3_SECRET_ACCESS_KEY",
  "SESSION_ERASE_S3_ACCESS_KEY_ID_FILE", "SESSION_ERASE_S3_SECRET_ACCESS_KEY_FILE"] as const;

/**
 * SESSION_ERASE_S3_AUTH: unset or "static" (the dedicated static key, unchanged), or "role". Role auth with any static
 * key setting present refuses (s3_auth_ambiguous): one install never carries two eraser identities.
 */
export function sessionEraseS3Auth(env: NodeJS.ProcessEnv): SessionEraseS3Auth {
  const auth = choice(env.SESSION_ERASE_S3_AUTH, ["static", "role"] as const, "static", "s3_auth_invalid");
  if (auth === "role" && STATIC_KEY_VARS.some((name) => env[name] !== undefined)) refuse("s3_auth_ambiguous");
  return auth;
}

/**
 * SESSION_ERASE_OPENSEARCH_AUTH: unset or "basic" (the dedicated basic-auth user, unchanged), or "sigv4" (signed with
 * the eraser role's session). sigv4 with a basic-auth username or password also set refuses (opensearch_auth_ambiguous).
 */
export function sessionEraseOpenSearchAuth(env: NodeJS.ProcessEnv): SessionEraseOpenSearchAuth {
  const auth = choice(env.SESSION_ERASE_OPENSEARCH_AUTH, ["basic", "sigv4"] as const, "basic", "opensearch_auth_invalid");
  if (auth === "sigv4" && (env.SESSION_ERASE_OPENSEARCH_USERNAME !== undefined || env.SESSION_ERASE_OPENSEARCH_PASSWORD !== undefined))
    refuse("opensearch_auth_ambiguous");
  return auth;
}

export interface EraserRole {
  arn: string;
  partition: string;
  accountId: string;
  /** The role name without its path (what STS reports in an assumed-role ARN). */
  name: string;
}

export function parseEraserRoleArn(raw: string): EraserRole {
  const m = ROLE_ARN.exec(raw);
  if (!m || raw !== raw.trim()) return refuse("aws_role_invalid");
  return { arn: raw, partition: m[1]!, accountId: m[2]!, name: m[4]! };
}

/**
 * The role, when any eraser store uses it. `usesRole` is true when S3 or OpenSearch selects role auth. A role ARN with
 * no user, or role auth with no ARN, refuses: neither can be a silent no-op.
 */
export function sessionEraseRole(env: NodeJS.ProcessEnv, usesRole: boolean): EraserRole | undefined {
  // Every caller passes "S3 role OR OpenSearch sigv4" (sessionEraseRoleInUse): one role ARN serves both stores.
  const raw = env.SESSION_ERASE_AWS_ROLE_ARN;
  if (raw === undefined || raw === "") {
    if (usesRole) refuse("aws_role_required");
    return undefined;
  }
  if (!usesRole) refuse("aws_role_unused");
  return parseEraserRoleArn(raw);
}

/** Whether any eraser store selects the role: S3 role auth or OpenSearch sigv4 (validated, refusing bad modes). */
export function sessionEraseRoleInUse(env: NodeJS.ProcessEnv): boolean {
  const s3 = sessionEraseS3Auth(env), openSearch = sessionEraseOpenSearchAuth(env);
  return s3 === "role" || openSearch === "sigv4";
}

/**
 * LOCKER_PROVIDER=azure never uses the AWS eraser role: the Azure eraser signs with its Shared Key, and the role's
 * session is minted only for an S3 store. SESSION_ERASE_S3_AUTH and SESSION_ERASE_AWS_ROLE_ARN are already refused on
 * Azure as S3 settings (azure-target.ts, azure_s3_settings_conflict); OpenSearch sigv4, which needs that role, is
 * refused here (aws_role_azure_unsupported) instead of failing later with a misleading aws_role_required.
 */
export function refuseAwsRoleOnAzure(env: NodeJS.ProcessEnv): void {
  if (env.SESSION_ERASE_OPENSEARCH_AUTH === "sigv4") refuse("aws_role_azure_unsupported");
}

/** The regional STS endpoint (a VPC interface endpoint with private DNS answers on the same name). */
export function stsEndpoint(region: string): string {
  if (!REGION.test(region)) refuse("aws_sts_region_invalid");
  return `https://sts.${region}.amazonaws.com${region.startsWith("cn-") ? ".cn" : ""}/`;
}

/** The pod's own (ambient) credentials: EKS Pod Identity only, refused unless its endpoint is trusted. */
export function ambientCredentials(env: NodeJS.ProcessEnv, fetcher: typeof fetch): () => Promise<AwsCredentials> {
  const uri = env.AWS_CONTAINER_CREDENTIALS_FULL_URI;
  if (!uri) refuse("aws_ambient_missing");
  if (!trustedCredentialsUri(uri!)) refuse("aws_ambient_untrusted");
  return async () => {
    try {
      return await podIdentityCredentials(env, fetcher);
    } catch {
      // The endpoint's message is not ours to echo.
      throw failure("aws_ambient_unavailable");
    }
  };
}

async function boundedText(res: Response): Promise<string> {
  const reader = res.body?.getReader();
  if (!reader) throw failure("aws_sts_response");
  const parts: Uint8Array[] = [];
  let size = 0;
  try {
    for (;;) {
      // An aborted (timed-out) or reset body read is a network failure, never a hang.
      const { done, value } = await reader.read().catch(() => { throw failure("aws_sts_network"); });
      if (done) break;
      size += value.byteLength;
      if (size > MAX_STS_BODY) throw failure("aws_sts_response");
      parts.push(value);
    }
  } finally {
    void reader.cancel().catch(() => {});
  }
  return new TextDecoder().decode(Buffer.concat(parts));
}

function tag(xml: string, name: string): string {
  const m = new RegExp(`<${name}>([^<]{1,4096})</${name}>`, "u").exec(xml);
  return m ? m[1]! : "";
}

/** One signed STS Query API call (POST, form body). Status and closed codes only: STS errors can name principals. */
async function sts(endpoint: string, region: string, credentials: AwsCredentials, params: Record<string, string>, fetcher: typeof fetch): Promise<string> {
  const body = new URLSearchParams({ ...params, Version: "2011-06-15" }).toString();
  const url = new URL(endpoint);
  const headers = new Headers({ "content-type": "application/x-www-form-urlencoded; charset=utf-8" });
  await signRequest({ method: "POST", url, headers, payloadSha256: await sha256Hex(body), region, service: "sts", credentials });
  let res: Response;
  try {
    res = await fetcher(url, { method: "POST", headers, body, redirect: "error" });
  } catch {
    throw failure("aws_sts_network");
  }
  if (!res.ok) {
    void res.body?.cancel().catch(() => {});
    throw failure(`aws_sts_http_${res.status}`, res.status >= 500 || res.status === 429);
  }
  return boundedText(res);
}

/** arn:<p>:sts::<acct>:assumed-role/<name>/<session>, or an IAM user/role ARN: [account, kind, name]. */
function principalOf(arn: string): { account: string; role?: string } | undefined {
  const m = /^arn:[a-z-]+:(?:sts|iam)::(\d{12}):(assumed-role|role|user|federated-user|root)(?:\/(?:.*\/)?([\w+=,.@-]{1,64})(?:\/[\w+=,.@-]{1,64})?)?$/u.exec(arn);
  if (!m) return undefined;
  if (m[2] === "assumed-role") {
    const parts = arn.split(":").slice(5).join(":").split("/");
    return { account: m[1]!, role: parts[1] };
  }
  return { account: m[1]!, ...(m[2] === "role" ? { role: m[3] } : {}) };
}

/** `fetcher` with every request (and its body read) aborted after `ms`, combined with the caller's own signal. */
export function fetchWithTimeout(fetcher: typeof fetch, ms: number): typeof fetch {
  return ((url: Parameters<typeof fetch>[0], init?: RequestInit) => {
    const timeout = AbortSignal.timeout(ms);
    return fetcher(url, { ...init, signal: init?.signal ? AbortSignal.any([init.signal, timeout]) : timeout });
  }) as typeof fetch;
}

/** `work` or aws_role_refresh_timeout after `ms`, whichever settles first; on timeout `work`'s signal aborts what is still running. */
async function withDeadline<T>(work: (signal: AbortSignal) => Promise<T>, ms: number): Promise<T> {
  const controller = new AbortController();
  let timer: ReturnType<typeof setTimeout> | undefined;
  const expired = new Promise<never>((_, reject) => {
    timer = setTimeout(() => {
      controller.abort();
      reject(failure("aws_role_refresh_timeout"));
    }, ms);
  });
  try {
    return await Promise.race([work(controller.signal), expired]);
  } finally {
    clearTimeout(timer);
  }
}

export interface EraserRoleProviderOptions {
  /** STS signing region and regional endpoint. */
  region: string;
  /** The pod's ambient credentials (default: Pod Identity). Used ONLY to call STS. */
  ambient?: () => Promise<AwsCredentials>;
  fetch?: typeof fetch;
  now?: () => number;
  /** Test ports of the bounds (defaults SESSION_ERASE_STS_REQUEST_TIMEOUT_MS / SESSION_ERASE_ROLE_REFRESH_DEADLINE_MS). */
  requestTimeoutMs?: number;
  refreshDeadlineMs?: number;
}

/**
 * A cached provider of the eraser role's session credentials. Each refresh confirms the pod is not already the eraser
 * role (GetCallerIdentity), assumes the role, and checks STS returned a session OF that role in that account. The
 * provider refreshes five minutes before expiry; nothing is logged or stored.
 */
export function eraserRoleCredentials(env: NodeJS.ProcessEnv, role: EraserRole, options: EraserRoleProviderOptions): () => Promise<AwsCredentials> {
  const fetcher = fetchWithTimeout(options.fetch ?? fetch, options.requestTimeoutMs ?? SESSION_ERASE_STS_REQUEST_TIMEOUT_MS);
  const endpoint = stsEndpoint(options.region);
  const ambient = options.ambient ?? ambientCredentials(env, fetcher);
  const now = options.now ?? Date.now;
  const deadlineMs = options.refreshDeadlineMs ?? SESSION_ERASE_ROLE_REFRESH_DEADLINE_MS;
  const mint = (): Promise<AwsCredentials> => withDeadline(async (signal) => {
    // The refresh's own abort joins every STS request: a timed-out refresh leaves no request running.
    const bounded = ((url: Parameters<typeof fetch>[0], init?: RequestInit) =>
      fetcher(url, { ...init, signal: init?.signal ? AbortSignal.any([init.signal, signal]) : signal })) as typeof fetch;
    const pod = await ambient();
    if (!pod?.accessKeyId || !pod.secretAccessKey) throw failure("aws_ambient_unavailable");
    const who = principalOf(tag(await sts(endpoint, options.region, pod, { Action: "GetCallerIdentity" }, bounded), "Arn"));
    if (!who) throw failure("aws_sts_response");
    if (who.account === role.accountId && who.role === role.name) refuse("aws_role_is_ambient");
    const xml = await sts(endpoint, options.region, pod, {
      Action: "AssumeRole", RoleArn: role.arn, RoleSessionName: SESSION_ERASE_ROLE_SESSION_NAME,
      DurationSeconds: String(SESSION_ERASE_ROLE_DURATION_SECONDS),
    }, bounded);
    const accessKeyId = tag(xml, "AccessKeyId"), secretAccessKey = tag(xml, "SecretAccessKey"), sessionToken = tag(xml, "SessionToken");
    const expiresAt = new Date(tag(xml, "Expiration"));
    if (!/^ASIA[A-Z0-9]{12,124}$/u.test(accessKeyId) || secretAccessKey.length < 16 || !sessionToken || Number.isNaN(expiresAt.getTime())
      || expiresAt.getTime() <= now()) throw failure("aws_sts_response");
    const assumed = principalOf(tag(xml, "Arn"));
    if (!assumed || assumed.account !== role.accountId || assumed.role !== role.name) refuse("aws_role_mismatch");
    return { accessKeyId, secretAccessKey, sessionToken, expiresAt };
  }, deadlineMs);
  return cachedProvider(mint);
}
