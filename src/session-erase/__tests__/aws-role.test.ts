import { expect, test } from "bun:test";
import { createS3Eraser } from "../../migration/neon-s3-erasure/eraser.ts";
import { FakeS3Versions } from "../../migration/__tests__/fake-s3-versions.ts";
import type { AwsCredentials } from "../../../packages/object-store/src/sigv4.ts";
import {
  eraserRoleCredentials, fetchWithTimeout, parseEraserRoleArn, SESSION_ERASE_ROLE_REFRESH_DEADLINE_MS, SESSION_ERASE_STS_REQUEST_TIMEOUT_MS, sessionEraseOpenSearchAuth, sessionEraseRole, sessionEraseS3Auth, stsEndpoint,
  SESSION_ERASE_ROLE_DURATION_SECONDS, SESSION_ERASE_ROLE_SESSION_NAME,
} from "../aws-role.ts";
import { runSessionEraseBytes } from "../selfhost-eraser-main.ts";
import { SessionEraseRefused } from "../selfhost-eraser.ts";
import type { S3EraserConfig } from "../../migration/neon-s3-erasure/eraser.ts";

const ROLE = "arn:aws:iam::123456789012:role/erasers/session-eraser";
const POD: AwsCredentials = { accessKeyId: "ASIAPODWRITER0000001", secretAccessKey: "pod-writer-secret-0000", sessionToken: "pod-token" };
const ASSUMED_ID = "ASIAERASERROLE000001";
const codeOf = (fn: () => unknown) => {
  try { fn(); } catch (e) { return e instanceof SessionEraseRefused ? e.code : `other:${String(e)}`; }
  return "none";
};

interface StsCall { url: string; action: string; params: URLSearchParams; authorization: string; token: string | null }
function fakeSts(opts: { caller?: string; assumedArn?: string; status?: number; expiresInMs?: number } = {}) {
  const calls: StsCall[] = [];
  const fetcher = (async (input: RequestInfo | URL, init?: RequestInit) => {
    const params = new URLSearchParams(String(init?.body ?? ""));
    const headers = new Headers(init?.headers);
    calls.push({ url: String(input), action: params.get("Action") ?? "", params, authorization: headers.get("authorization") ?? "", token: headers.get("x-amz-security-token") });
    if (init?.redirect !== "error") throw Error("redirects must be refused");
    if (opts.status) return new Response("<ErrorResponse><Error><Code>AccessDenied</Code><Message>arn:aws:iam::123456789012:role/secret-name</Message></Error></ErrorResponse>", { status: opts.status });
    if (params.get("Action") === "GetCallerIdentity")
      return new Response(`<GetCallerIdentityResponse><GetCallerIdentityResult><Arn>${opts.caller ?? "arn:aws:sts::123456789012:assumed-role/ingest-writer/eks-ns-pod"}</Arn><Account>123456789012</Account></GetCallerIdentityResult></GetCallerIdentityResponse>`);
    const exp = new Date(Date.now() + (opts.expiresInMs ?? 900_000)).toISOString();
    return new Response(`<AssumeRoleResponse><AssumeRoleResult><Credentials><AccessKeyId>${ASSUMED_ID}</AccessKeyId><SecretAccessKey>eraser-role-secret-0000</SecretAccessKey><SessionToken>eraser-token</SessionToken><Expiration>${exp}</Expiration></Credentials><AssumedRoleUser><Arn>${opts.assumedArn ?? `arn:aws:sts::123456789012:assumed-role/session-eraser/${SESSION_ERASE_ROLE_SESSION_NAME}`}</Arn></AssumedRoleUser></AssumeRoleResult></AssumeRoleResponse>`);
  }) as typeof fetch;
  return { calls, fetcher };
}

test("auth selectors default to today's static key and basic user, and refuse unknown or ambiguous modes", () => {
  expect(sessionEraseS3Auth({})).toBe("static");
  expect(sessionEraseS3Auth({ SESSION_ERASE_S3_AUTH: "" })).toBe("static");
  expect(sessionEraseS3Auth({ SESSION_ERASE_S3_AUTH: "role" })).toBe("role");
  expect(sessionEraseOpenSearchAuth({})).toBe("basic");
  expect(sessionEraseOpenSearchAuth({ SESSION_ERASE_OPENSEARCH_AUTH: "sigv4" })).toBe("sigv4");
  for (const v of ["ambient", "ROLE", " role", "podIdentity"]) expect(codeOf(() => sessionEraseS3Auth({ SESSION_ERASE_S3_AUTH: v }))).toBe("s3_auth_invalid");
  for (const v of ["iam", "SIGV4", "none"]) expect(codeOf(() => sessionEraseOpenSearchAuth({ SESSION_ERASE_OPENSEARCH_AUTH: v }))).toBe("opensearch_auth_invalid");
  for (const name of ["SESSION_ERASE_S3_ACCESS_KEY_ID", "SESSION_ERASE_S3_SECRET_ACCESS_KEY", "SESSION_ERASE_S3_ACCESS_KEY_ID_FILE", "SESSION_ERASE_S3_SECRET_ACCESS_KEY_FILE"])
    expect(codeOf(() => sessionEraseS3Auth({ SESSION_ERASE_S3_AUTH: "role", [name]: "" }))).toBe("s3_auth_ambiguous");
  for (const name of ["SESSION_ERASE_OPENSEARCH_USERNAME", "SESSION_ERASE_OPENSEARCH_PASSWORD"])
    expect(codeOf(() => sessionEraseOpenSearchAuth({ SESSION_ERASE_OPENSEARCH_AUTH: "sigv4", [name]: "x" }))).toBe("opensearch_auth_ambiguous");
});

test("the role ARN is required with role auth, refused when nothing uses it, and must be an IAM role", () => {
  expect(codeOf(() => sessionEraseRole({}, true))).toBe("aws_role_required");
  expect(sessionEraseRole({}, false)).toBeUndefined();
  expect(codeOf(() => sessionEraseRole({ SESSION_ERASE_AWS_ROLE_ARN: ROLE }, false))).toBe("aws_role_unused");
  expect(sessionEraseRole({ SESSION_ERASE_AWS_ROLE_ARN: ROLE }, true)).toEqual({ arn: ROLE, partition: "aws", accountId: "123456789012", name: "session-eraser" });
  expect(parseEraserRoleArn("arn:aws-us-gov:iam::123456789012:role/e").partition).toBe("aws-us-gov");
  for (const bad of ["arn:aws:iam::123456789012:user/e", "arn:aws:sts::123456789012:assumed-role/e/s", "arn:aws:iam::12345:role/e",
    ` ${ROLE}`, "arn:aws:iam::123456789012:role/", "session-eraser"])
    expect(codeOf(() => parseEraserRoleArn(bad))).toBe("aws_role_invalid");
});

test("STS is the regional endpoint of the store's region, partition-aware", () => {
  expect(stsEndpoint("eu-west-1")).toBe("https://sts.eu-west-1.amazonaws.com/");
  expect(stsEndpoint("cn-north-1")).toBe("https://sts.cn-north-1.amazonaws.com.cn/");
  expect(stsEndpoint("us-gov-west-1")).toBe("https://sts.us-gov-west-1.amazonaws.com/");
  for (const bad of ["", "eu-west-1.evil.com", "EU-WEST-1", "local"]) expect(codeOf(() => stsEndpoint(bad))).toBe("aws_sts_region_invalid");
});

test("the pod's identity only calls STS; the assumed session is checked, cached and returned", async () => {
  const sts = fakeSts();
  let ambient = 0;
  const role = parseEraserRoleArn(ROLE);
  const provider = eraserRoleCredentials({}, role, { region: "eu-west-1", fetch: sts.fetcher, ambient: async () => { ambient++; return POD; } });
  const creds = await provider();
  expect(creds.accessKeyId).toBe(ASSUMED_ID);
  expect(creds.sessionToken).toBe("eraser-token");
  expect(creds.expiresAt!.getTime()).toBeGreaterThan(Date.now());
  expect(sts.calls.map((c) => c.action)).toEqual(["GetCallerIdentity", "AssumeRole"]);
  for (const c of sts.calls) {
    expect(c.url).toBe("https://sts.eu-west-1.amazonaws.com/");
    expect(c.authorization).toContain(`Credential=${POD.accessKeyId}/`);
    expect(c.authorization).toContain("/eu-west-1/sts/aws4_request");
    expect(c.token).toBe("pod-token");
  }
  const assume = sts.calls[1]!.params;
  expect(assume.get("RoleArn")).toBe(ROLE);
  expect(assume.get("RoleSessionName")).toBe(SESSION_ERASE_ROLE_SESSION_NAME);
  expect(assume.get("DurationSeconds")).toBe(String(SESSION_ERASE_ROLE_DURATION_SECONDS));
  // Cached until five minutes before expiry: no new STS call, no new ambient read.
  await provider();
  expect(sts.calls.length).toBe(2);
  expect(ambient).toBe(1);
});

test("a session near expiry is refreshed", async () => {
  const sts = fakeSts({ expiresInMs: 200_000 });
  const provider = eraserRoleCredentials({}, parseEraserRoleArn(ROLE), { region: "eu-west-1", fetch: sts.fetcher, ambient: async () => POD });
  await provider(); await provider();
  expect(sts.calls.filter((c) => c.action === "AssumeRole").length).toBe(2);
});

test("a pod already running as the eraser role is refused before AssumeRole", async () => {
  for (const caller of ["arn:aws:sts::123456789012:assumed-role/session-eraser/eks-pod", "arn:aws:iam::123456789012:role/erasers/session-eraser"]) {
    const sts = fakeSts({ caller });
    const provider = eraserRoleCredentials({}, parseEraserRoleArn(ROLE), { region: "eu-west-1", fetch: sts.fetcher, ambient: async () => POD });
    const err = await provider().catch((e) => e);
    expect(err).toBeInstanceOf(SessionEraseRefused);
    expect(err.code).toBe("aws_role_is_ambient");
    expect(sts.calls.map((c) => c.action)).toEqual(["GetCallerIdentity"]);
  }
});

test("a session of another role or account is refused; STS errors carry a status code only", async () => {
  for (const assumedArn of ["arn:aws:sts::123456789012:assumed-role/ingest-writer/x", "arn:aws:sts::210987654321:assumed-role/session-eraser/x"]) {
    const err = await eraserRoleCredentials({}, parseEraserRoleArn(ROLE), { region: "eu-west-1", fetch: fakeSts({ assumedArn }).fetcher, ambient: async () => POD })().catch((e) => e);
    expect(err.code).toBe("aws_role_mismatch");
  }
  const denied = await eraserRoleCredentials({}, parseEraserRoleArn(ROLE), { region: "eu-west-1", fetch: fakeSts({ status: 403 }).fetcher, ambient: async () => POD })().catch((e) => e);
  expect(denied.code).toBe("session_erase_aws_sts_http_403");
  expect(denied.retryable).toBe(false);
  expect(String(denied.message)).not.toContain("secret-name");
  const down = await eraserRoleCredentials({}, parseEraserRoleArn(ROLE), { region: "eu-west-1", fetch: fakeSts({ status: 503 }).fetcher, ambient: async () => POD })().catch((e) => e);
  expect(down.retryable).toBe(true);
});

test("ambient credentials come only from a trusted Pod Identity endpoint", () => {
  const role = parseEraserRoleArn(ROLE);
  expect(codeOf(() => eraserRoleCredentials({}, role, { region: "eu-west-1" }))).toBe("aws_ambient_missing");
  expect(codeOf(() => eraserRoleCredentials({ AWS_CONTAINER_CREDENTIALS_FULL_URI: "http://10.0.0.9/creds" }, role, { region: "eu-west-1" }))).toBe("aws_ambient_untrusted");
  expect(codeOf(() => eraserRoleCredentials({ AWS_CONTAINER_CREDENTIALS_FULL_URI: "http://169.254.170.23/v1/credentials" }, role, { region: "eu-west-1" }))).toBe("none");
});

test("the S3 eraser signs every request with the provider's (role) key, never a static one", async () => {
  const s3 = new FakeS3Versions();
  s3.put("96bulls/org/v1/ws=w/m=m/h=h/d=2026/11/01/s=s/manifest.json", Date.now() - 1000);
  const seen: string[] = [];
  let calls = 0;
  const eraser = createS3Eraser({ bucket: "b", region: "us-east-1", endpoint: "http://fake-s3.local",
    credentials: async () => { calls++; return { accessKeyId: ASSUMED_ID, secretAccessKey: "eraser-role-secret-0000", sessionToken: "eraser-token", expiresAt: new Date(Date.now() + 600_000) }; },
    fetch: (async (input: RequestInfo | URL, init?: RequestInit) => { seen.push(new Headers(init?.headers).get("authorization") ?? ""); return s3.fetch(input, init); }) as typeof fetch });
  const res = await eraser.eraseStep("96bulls/org/", { scope: "t", checkpoint: null, select: () => true, authorize: async () => {}, now: Date.now });
  expect(res.deleted).toBe(1);
  expect(seen.length).toBeGreaterThan(1);
  for (const a of seen) expect(a).toContain(`Credential=${ASSUMED_ID}/`);
  expect(calls).toBe(seen.length);
  // An expiring session is refused unsent, like a short-lived static key.
  const expired = createS3Eraser({ bucket: "b", region: "us-east-1", endpoint: "http://fake-s3.local",
    credentials: async () => ({ accessKeyId: ASSUMED_ID, secretAccessKey: "x".repeat(20), sessionToken: "t", expiresAt: new Date(Date.now() + 1000) }), fetch: s3.fetch });
  const err = await expired.verifyErased("96bulls/org/", { authorize: async () => {} }).catch((e) => e);
  expect(err.code).toBe("short_lived_expired.eraser");
  expect(err.notSent).toBe(true);
});

test("the eraser CLI with role auth signs with the assumed role and needs no static key", async () => {
  const sts = fakeSts();
  let config: S3EraserConfig | undefined;
  const env = { SESSION_ERASE_BYTES_ENABLED: "1", SESSION_ERASE_S3_BUCKET: "bucket", SESSION_ERASE_S3_REGION: "eu-west-1",
    SESSION_ERASE_S3_AUTH: "role", SESSION_ERASE_AWS_ROLE_ARN: ROLE, SESSION_ERASE_DRY_RUN: "1" };
  const request = JSON.stringify({ key: { orgId: "org", workspaceId: "ws", source: "claude-code", sessionId: "s1" },
    locations: [{ workspaceId: "ws", machineId: "m", harness: "claude-code", sessionId: "s1", dates: ["2026-11-01"] }] });
  const result = await runSessionEraseBytes(env, () => request, { ambient: async () => POD, stsFetch: sts.fetcher,
    eraser: (c) => { config = c; return new FakeS3Versions().eraser(); } });
  expect(result.enabled).toBe(true);
  expect(typeof config!.credentials).toBe("function");
  expect(sts.calls.length).toBe(0); // lazily: no STS call until a request is signed
  expect((await (config!.credentials as () => Promise<AwsCredentials>)()).accessKeyId).toBe(ASSUMED_ID);
  // Role auth without a role ARN, or with a static key next to it, refuses before any request.
  await expect(runSessionEraseBytes({ ...env, SESSION_ERASE_AWS_ROLE_ARN: "" }, () => request, { ambient: async () => POD })).rejects.toMatchObject({ code: "aws_role_required" });
  await expect(runSessionEraseBytes({ ...env, SESSION_ERASE_S3_ACCESS_KEY_ID: "AKIAEXAMPLE000000000" }, () => request, { ambient: async () => POD })).rejects.toMatchObject({ code: "s3_auth_ambiguous" });
  // Static auth with a stray role ARN is refused, not ignored.
  await expect(runSessionEraseBytes({ ...env, SESSION_ERASE_S3_AUTH: "static", SESSION_ERASE_S3_ACCESS_KEY_ID: "AKIAEXAMPLE000000000",
    SESSION_ERASE_S3_SECRET_ACCESS_KEY: "static-secret-000000000" }, () => request)).rejects.toMatchObject({ code: "aws_role_unused" });
});

const CLI_ENV = { SESSION_ERASE_BYTES_ENABLED: "1", SESSION_ERASE_S3_BUCKET: "bucket", SESSION_ERASE_S3_REGION: "eu-west-1",
  SESSION_ERASE_S3_AUTH: "role", SESSION_ERASE_AWS_ROLE_ARN: ROLE, SESSION_ERASE_DRY_RUN: "1" };
const CLI_REQUEST = JSON.stringify({ key: { orgId: "org", workspaceId: "ws", source: "claude-code", sessionId: "s1" },
  locations: [{ workspaceId: "ws", machineId: "m", harness: "claude-code", sessionId: "s1", dates: ["2026-11-01"] }] });
/** The real S3 eraser with the CLI's own credentials (aimed at the fake store), every store request counted. */
function countingStore() {
  const s3 = new FakeS3Versions();
  const store = { calls: 0 };
  const eraser = (c: S3EraserConfig) => createS3Eraser({ ...c, bucket: "b", region: "us-east-1", endpoint: "http://fake-s3.local", fetch: (async (input: RequestInfo | URL, init?: RequestInit) => { store.calls++; return s3.fetch(input, init); }) as typeof fetch });
  return { store, eraser };
}
const never = <T>() => new Promise<T>(() => {});

test("refresh I/O is bounded by default: per-request timeout and a whole-refresh deadline", () => {
  expect(SESSION_ERASE_STS_REQUEST_TIMEOUT_MS).toBe(10_000);
  expect(SESSION_ERASE_ROLE_REFRESH_DEADLINE_MS).toBeGreaterThan(2 * SESSION_ERASE_STS_REQUEST_TIMEOUT_MS);
});

test("the eraser CLI: a stalled role acquisition fails (aws_role_refresh_timeout) before any store call", async () => {
  // A stalled ambient read, a stalled STS request that ignores its abort signal, and an STS body that never ends.
  const stalledBody = (async () => new Response(new ReadableStream({ start() {} }), { status: 200 })) as unknown as typeof fetch;
  const stalls: { name: string; ambient: () => Promise<AwsCredentials>; stsFetch?: typeof fetch }[] = [
    { name: "ambient", ambient: never },
    { name: "sts request", ambient: async () => POD, stsFetch: (async () => never<Response>()) as unknown as typeof fetch },
    { name: "sts body", ambient: async () => POD, stsFetch: stalledBody },
  ];
  for (const stall of stalls) {
    const { store, eraser } = countingStore();
    const started = Date.now();
    const err = await runSessionEraseBytes(CLI_ENV, () => CLI_REQUEST, { ambient: stall.ambient, ...(stall.stsFetch ? { stsFetch: stall.stsFetch } : {}),
      roleRefreshDeadlineMs: 150, eraser }).then(() => undefined, (e) => e);
    expect([stall.name, (err as { code?: string })?.code, store.calls]).toEqual([stall.name, "session_erase_aws_role_refresh_timeout", 0]);
    expect(Date.now() - started).toBeLessThan(5_000);
  }
});

test("a timed-out refresh is not cached: the next request retries and then succeeds", async () => {
  let stall = true;
  const sts = fakeSts();
  const provider = eraserRoleCredentials({}, parseEraserRoleArn(ROLE), { region: "eu-west-1", fetch: sts.fetcher, refreshDeadlineMs: 100,
    ambient: () => (stall ? never<AwsCredentials>() : Promise.resolve(POD)) });
  expect(await provider().then(() => "ok", (e) => e.code)).toBe("session_erase_aws_role_refresh_timeout");
  stall = false;
  expect((await provider()).accessKeyId).toBe(ASSUMED_ID);
});

test("the per-request timeout aborts a stalled STS body read (a signal-honouring transport)", async () => {
  // The transport ends the body with the abort reason when the request's signal fires, as fetch does.
  const honouring = (async (_input: RequestInfo | URL, init?: RequestInit) => new Response(new ReadableStream({
    start(controller) { init?.signal?.addEventListener("abort", () => controller.error(init.signal!.reason)); },
  }), { status: 200 })) as typeof fetch;
  const provider = eraserRoleCredentials({}, parseEraserRoleArn(ROLE), { region: "eu-west-1", fetch: honouring, ambient: async () => POD,
    requestTimeoutMs: 50, refreshDeadlineMs: 5_000 });
  const started = Date.now();
  expect(await provider().then(() => "ok", (e) => e.code)).toBe("session_erase_aws_sts_network");
  expect(Date.now() - started).toBeLessThan(2_000);
  // fetchWithTimeout keeps the caller's own signal too.
  const own = new AbortController();
  let seen: AbortSignal | undefined;
  await fetchWithTimeout((async (_u: RequestInfo | URL, init?: RequestInit) => { seen = init?.signal ?? undefined; return new Response("x"); }) as typeof fetch, 60_000)("http://x", { signal: own.signal });
  own.abort();
  expect(seen?.aborted).toBe(true);
});

test("the eraser CLI with S3 static and OpenSearch sigv4 accepts the shared role ARN and erases with the static key, never assuming the role", async () => {
  const sts = fakeSts();
  let config: S3EraserConfig | undefined;
  let ambient = 0;
  const mixed = { ...CLI_ENV, SESSION_ERASE_S3_AUTH: "static", SESSION_ERASE_OPENSEARCH_AUTH: "sigv4",
    SESSION_ERASE_S3_ACCESS_KEY_ID: "AKIAEXAMPLE000000000", SESSION_ERASE_S3_SECRET_ACCESS_KEY: "static-secret-000000000" };
  const result = await runSessionEraseBytes(mixed, () => CLI_REQUEST, { ambient: async () => { ambient++; return POD; }, stsFetch: sts.fetcher,
    eraser: (c) => { config = c; return new FakeS3Versions().eraser(); } });
  expect(result.enabled).toBe(true);
  expect(config!.credentials).toEqual({ accessKeyId: "AKIAEXAMPLE000000000", secretAccessKey: "static-secret-000000000" });
  expect([sts.calls.length, ambient]).toEqual([0, 0]);
  // The shared ARN is still validated, and sigv4 still needs one.
  await expect(runSessionEraseBytes({ ...mixed, SESSION_ERASE_AWS_ROLE_ARN: "not-an-arn" }, () => CLI_REQUEST)).rejects.toMatchObject({ code: "aws_role_invalid" });
  await expect(runSessionEraseBytes({ ...mixed, SESSION_ERASE_AWS_ROLE_ARN: "" }, () => CLI_REQUEST)).rejects.toMatchObject({ code: "aws_role_required" });
  await expect(runSessionEraseBytes({ ...mixed, SESSION_ERASE_OPENSEARCH_USERNAME: "u" }, () => CLI_REQUEST)).rejects.toMatchObject({ code: "opensearch_auth_ambiguous" });
  // S3 role + OpenSearch sigv4 (the full role install): S3 signs with the assumed role.
  const both = await runSessionEraseBytes({ ...CLI_ENV, SESSION_ERASE_OPENSEARCH_AUTH: "sigv4" }, () => CLI_REQUEST, { ambient: async () => POD, stsFetch: sts.fetcher,
    eraser: (c) => { config = c; return new FakeS3Versions().eraser(); } });
  expect(both.enabled).toBe(true);
  expect((await (config!.credentials as () => Promise<AwsCredentials>)()).accessKeyId).toBe(ASSUMED_ID);
});
