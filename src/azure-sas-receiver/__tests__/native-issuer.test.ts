import { expect, test } from "bun:test";
import { issueNativeAzureSas, nativeIssuerPolicy, azureCliStorageToken, type NativeIssuerDependencies } from "../native-issuer.ts";
import { newKeyPair, open } from "../envelope.ts";
import { mkdtempSync, writeFileSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";

// Synthetic identity/key material only. No provider or credential-tool calls.
const tenantId = "00000000-0000-4000-8000-000000000001";
const principalId = "00000000-0000-4000-8000-000000000002";
const subscriptionId = "00000000-0000-4000-8000-000000000003";
const uid = "00000000-0000-4000-8000-000000000004";
const requestId = "00000000-0000-4000-8000-000000000005";
const instant = Date.parse("2026-12-01T06:00:00Z");
const key = Buffer.from(Array.from({ length: 32 }, (_, i) => i)).toString("base64");
const policy = () => ({ schema: "azure-native-sas-issuer-policy/v1", tenantId, principalId, subscriptionId,
  profiles: [{ account: "exampleaccount", container: "sessions", permissions: "racw", maxMinutes: 15 }] });
const jwt = (overrides = {}) => ["e30", Buffer.from(JSON.stringify({ oid: principalId, tid: tenantId,
  aud: "https://storage.azure.com/", exp: instant / 1000 + 3600, ...overrides })).toString("base64url"), "synthetic"].join(".");
function fixture(options: { token?: string; mutateXml?: (xml: string) => string; status?: number; afterFetch?: () => void } = {}) {
  const kp = newKeyPair();
  const input = { schema: "azure-sas-issuer-request/v1", requestId, publicKey: kp.publicKey,
    deadline: instant + 60000, profile: { ...policy().profiles[0], uid, subscriptionId } };
  let tokenCalls = 0, fetchCalls = 0;
  const deps: NativeIssuerDependencies = {
    now: () => instant, monotonic: () => 0,
    getToken: async (sub, timeout) => {
      expect(sub).toBe(subscriptionId); expect(timeout).toBe(10000); tokenCalls++;
      return options.token ?? jwt();
    },
    fetch: async (url, init) => {
      fetchCalls++;
      expect(url).toBe("https://exampleaccount.blob.core.windows.net/?restype=service&comp=userdelegationkey");
      expect(init?.method).toBe("POST"); expect(init?.redirect).toBe("error");
      expect((init?.headers as Record<string, string>).Authorization).toBe(`Bearer ${options.token ?? jwt()}`);
      const body = String(init?.body);
      const start = body.match(/<Start>([^<]+)<\/Start>/)![1];
      const expiry = body.match(/<Expiry>([^<]+)<\/Expiry>/)![1];
      let xml = `<?xml version="1.0" encoding="utf-8"?><UserDelegationKey><SignedOid>${principalId}</SignedOid><SignedTid>${tenantId}</SignedTid><SignedStart>${start}</SignedStart><SignedExpiry>${expiry}</SignedExpiry><SignedService>b</SignedService><SignedVersion>2023-11-03</SignedVersion><Value>${key}</Value></UserDelegationKey>`;
      xml = options.mutateXml?.(xml) ?? xml;
      options.afterFetch?.();
      return new Response(xml, { status: options.status ?? 200 });
    },
  };
  return { kp, input, deps, counts: () => [tokenCalls, fetchCalls] };
}
test("native issuer seals a version-pinned container SAS to the bound Pod key", async () => {
  const f = fixture();
  const result = await issueNativeAzureSas(f.input, policy(), f.deps);
  expect(Object.keys(result).sort()).toEqual(["envelope", "expiration", "requestId", "schema"]);
  expect(result.schema).toBe("azure-sas-issuer-response/v1");
  expect(result.requestId).toBe(requestId);
  expect(result.expiration).toBe("2026-12-01T06:15:00Z");
  const lease = JSON.parse(open(result.envelope, f.kp.privateKey, requestId));
  expect(Object.keys(lease).sort()).toEqual(["account", "container", "expiration", "permissions", "provider", "sasToken", "subscriptionId"]);
  expect({ ...lease, sasToken: undefined }).toEqual({ provider: "azure", subscriptionId,
    account: "exampleaccount", container: "sessions", permissions: "racw", expiration: result.expiration, sasToken: undefined });
  const sas = new URLSearchParams(lease.sasToken);
  expect([...sas.keys()].sort()).toEqual("sp st se spr sv sr skoid sktid skt ske sks skv sig".split(" ").sort());
  expect(sas.get("sig")).toBe("NYrlEZF6K8z0fU77ujgzUrMMKqzZrXz8mw6tyatxtrE=");
  expect(sas.get("se")).toBe(result.expiration);
  expect(sas.get("spr")).toBe("https"); expect(sas.get("sr")).toBe("c");
  expect(sas.get("sp")).toBe("racw"); expect(sas.get("sv")).toBe("2023-11-03");
  expect(JSON.stringify(result)).not.toContain(lease.sasToken);
  expect(JSON.stringify(result)).not.toContain(jwt()); expect(JSON.stringify(result)).not.toContain(key);
  expect(() => open(result.envelope, newKeyPair().privateKey, requestId)).toThrow();
  expect(() => open(result.envelope, f.kp.privateKey, uid)).toThrow();
  expect(f.counts()).toEqual([1, 1]);
});
test.each(["r", "rl", "racw", "racwl"])("only configured %s permissions are issued", async permission => {
  const f = fixture({ mutateXml: s => s.replace(/></g, ">\n  <") });
  const p = policy(); p.profiles[0]!.permissions = permission; f.input.profile.permissions = permission;
  const result = await issueNativeAzureSas(f.input, p, f.deps);
  const lease = JSON.parse(open(result.envelope, f.kp.privateKey, requestId));
  expect(new URLSearchParams(lease.sasToken).get("sp")).toBe(permission);
});
test.each([".0Z", ".000Z", ".0000000Z"])("provider echo of the exact requested instant with %s fraction is accepted", async fraction => {
  const f = fixture({ mutateXml: s => s.replace(/(<Signed(?:Start|Expiry)>[^<]+:\d{2})Z/g, `$1${fraction}`) });
  const result = await issueNativeAzureSas(f.input, policy(), f.deps);
  const sas = new URLSearchParams(JSON.parse(open(result.envelope, f.kp.privateKey, requestId)).sasToken);
  expect(sas.get("se")).toBe(result.expiration);
  expect(sas.get("ske")).toBe(result.expiration.replace("Z", fraction));
  expect(sas.get("skt")!.endsWith(fraction)).toBe(true);
});
test.each([
  ["unknown account", (r: any) => r.profile.account = "anotheraccount"],
  ["unknown container", (r: any) => r.profile.container = "other"],
  ["stronger permission", (r: any) => r.profile.permissions = "racwl"],
  ["delete permission", (r: any) => r.profile.permissions = "racwd"],
  ["longer TTL", (r: any) => r.profile.maxMinutes = 60],
  ["short unsupported TTL", (r: any) => r.profile.maxMinutes = 1],
  ["different subscription", (r: any) => r.profile.subscriptionId = uid],
  ["bad Pod identity", (r: any) => r.profile.uid = "pod-name"],
  ["extra profile field", (r: any) => r.profile.endpoint = "https://example.invalid"],
  ["extra request field", (r: any) => r.credential = "must-not-be-accepted"],
  ["expired handoff", (r: any) => r.deadline = instant],
  ["overlong handoff", (r: any) => r.deadline = instant + 60001],
  ["bad public key", (r: any) => r.publicKey = "invalid"],
] as const)("policy rejects %s before acquiring any token", async (_, mutate) => {
  const f = fixture(); mutate(f.input);
  await expect(issueNativeAzureSas(f.input, policy(), f.deps)).rejects.toThrow("Azure SAS issuance unavailable");
  expect(f.counts()).toEqual([0, 0]);
});
test.each([
  { oid: uid }, { tid: uid }, { aud: "https://management.azure.com/" },
  { exp: instant / 1000 + 30 }, { exp: "future" },
])("CLI token consistency rejects %j before a delegation request", async overrides => {
  const f = fixture({ token: jwt(overrides) });
  await expect(issueNativeAzureSas(f.input, policy(), f.deps)).rejects.toThrow("Azure SAS issuance unavailable");
  expect(f.counts()).toEqual([1, 0]);
});
test.each([
  ["wrong principal", (s: string) => s.replace(principalId, uid)],
  ["wrong tenant", (s: string) => s.replace(tenantId, uid)],
  ["wrong key version", (s: string) => s.replace("2023-11-03", "2025-07-05")],
  ["wrong service", (s: string) => s.replace("<SignedService>b", "<SignedService>q")],
  ["changed expiry", (s: string) => s.replace("06:15:00Z", "06:16:00Z")],
  ["sub-second expiry offset", (s: string) => s.replace("06:15:00Z", "06:15:00.0000001Z")],
  ["sub-second start offset", (s: string) => s.replace(/(<SignedStart>[^<]+:\d{2})Z/, "$1.5Z")],
  ["overlong fraction", (s: string) => s.replace("06:15:00Z", "06:15:00.00000000Z")],
  ["duplicate field", (s: string) => s.replace("</UserDelegationKey>", "<Value>AAAA</Value></UserDelegationKey>")],
  ["entity declaration", (s: string) => "<!DOCTYPE x>" + s],
  ["noncanonical key", (s: string) => s.replace(key, key + "=")],
  ["unbounded body", (s: string) => s + "x".repeat(16385)],
] as const)("invalid delegation XML: %s", async (_, mutateXml) => {
  const f = fixture({ mutateXml });
  await expect(issueNativeAzureSas(f.input, policy(), f.deps)).rejects.toThrow("Azure SAS issuance unavailable");
  expect(f.counts()).toEqual([1, 1]);
});
test("authorization failure hides raw provider diagnostics", async () => {
  const f = fixture({ status: 403 });
  try { await issueNativeAzureSas(f.input, policy(), f.deps); throw new Error("expected refusal"); }
  catch (error) { expect(String(error)).toBe("Error: Azure SAS issuance unavailable"); expect((error as Error).cause).toBeUndefined(); }
});
test("expired monotonic handoff refuses even after wall clock rollback", async () => {
  const f = fixture(); let mono = 0;
  f.deps.monotonic = () => mono;
  f.deps.getToken = async () => { mono = 60001; return jwt(); };
  f.deps.now = () => mono ? instant - 300000 : instant;
  await expect(issueNativeAzureSas(f.input, policy(), f.deps)).rejects.toThrow("Azure SAS issuance unavailable");
  expect(f.counts()[1]).toBe(0);
});
test("late provider response never returns an envelope", async () => {
  let mono = 0;
  const f = fixture({ afterFetch: () => { mono = 60001; } });
  f.deps.monotonic = () => mono;
  await expect(issueNativeAzureSas(f.input, policy(), f.deps)).rejects.toThrow("Azure SAS issuance unavailable");
});
test("native policy rejects wildcard, duplicate, unknown fields and malformed identities", () => {
  for (const mutate of [
    (p: any) => p.profiles[0].account = "*", (p: any) => p.profiles.push(p.profiles[0]),
    (p: any) => p.tenantId = "tenant-name", (p: any) => p.secret = "unaccepted", (p: any) => p.profiles = [],
  ]) { const p = policy(); mutate(p); expect(() => nativeIssuerPolicy(p)).toThrow(); }
});
test("caller mutation during token acquisition cannot change admitted authority or recipient", async () => {
  const f = fixture(); const p = policy(); const initialKey = f.input.publicKey;
  const originalToken = f.deps.getToken;
  f.deps.getToken = async (...args) => {
    f.input.profile.account = "anotheraccount";
    f.input.profile.maxMinutes = 60;
    f.input.publicKey = newKeyPair().publicKey;
    p.principalId = uid; p.subscriptionId = uid; p.profiles[0]!.container = "another";
    return originalToken(...args);
  };
  const response = await issueNativeAzureSas(f.input, p, f.deps);
  const lease = JSON.parse(open(response.envelope, f.kp.privateKey, requestId));
  expect(f.input.publicKey).not.toBe(initialKey);
  expect(lease.account).toBe("exampleaccount"); expect(lease.container).toBe("sessions");
  expect(lease.subscriptionId).toBe(subscriptionId); expect(response.expiration).toBe("2026-12-01T06:15:00Z");
});
test("native CLI adapter fixes argv and disables inherited Azure command file logging", async () => {
  const dir = mkdtempSync(join(tmpdir(), "azure-native-issuer-cli-fixture-"));
  const executable = join(dir, "fake-az"); const capture = join(dir, "public-command-observation.json");
  const previous = process.env.AZURE_LOGGING_ENABLE_LOG_FILE;
  try {
    // The helper synthesizes its fake response at runtime. No Azure CLI is run.
    writeFileSync(executable, `#!${process.execPath}\nconst fs=require('node:fs');fs.writeFileSync(${JSON.stringify(capture)},JSON.stringify({args:process.argv.slice(2),fileLogging:process.env.AZURE_LOGGING_ENABLE_LOG_FILE}));process.stdout.write(JSON.stringify({subscription:process.argv[process.argv.indexOf('--subscription')+1],accessToken:'synthetic-cli-fixture'}));\n`, { mode: 0o700 });
    process.env.AZURE_LOGGING_ENABLE_LOG_FILE = "true";
    expect(await azureCliStorageToken(executable, subscriptionId, 10000)).toBe("synthetic-cli-fixture");
    const observed = JSON.parse(readFileSync(capture, "utf8"));
    expect(observed.fileLogging).toBe("false");
    expect(observed.args).toEqual(["account", "get-access-token", "--subscription", subscriptionId,
      "--resource", "https://storage.azure.com/", "--output", "json", "--only-show-errors"]);
  } finally {
    if (previous === undefined) delete process.env.AZURE_LOGGING_ENABLE_LOG_FILE;
    else process.env.AZURE_LOGGING_ENABLE_LOG_FILE = previous;
    rmSync(dir, { recursive: true });
  }
});
test("native CLI refuses malformed input with only a fixed public error", () => {
  const dir = mkdtempSync(join(tmpdir(), "azure-native-issuer-fixture-"));
  const path = join(dir, "public-policy.json");
  try {
    writeFileSync(path, JSON.stringify(policy()), { mode: 0o600 });
    const cli = fileURLToPath(new URL("../../../scripts/azure-sas-native-issuer.ts", import.meta.url));
    for (const input of ["{}", "x".repeat(16385), "\ud800"]) {
      const child = spawnSync(process.execPath, [cli, "--policy", path, "--az", "/not-an-azure-executable"],
        { input, encoding: "utf8", timeout: 10000 });
      expect(child.status).toBe(1);
      expect(child.stdout).toBe(""); expect(child.stderr).toBe("Azure SAS issuance unavailable\n");
    }
  } finally { rmSync(dir, { recursive: true }); }
});
