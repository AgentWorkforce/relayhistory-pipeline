/**
 * LOCKER_AZURE_AUTH=sas-socket: the Azure Locker authenticates with an expiring SAS leased over a pod-local Unix socket
 * (azure-sas-socket.ts), never with an account key. Synthetic only: a local UDS server under the agent scratch dir and
 * a capturing fetch; no network, cloud or key material.
 */
import { afterAll, afterEach, beforeAll, describe, expect, test } from "bun:test";
import { createServer, type Server } from "node:http";
import { mkdtempSync, rmSync } from "node:fs";
import { join } from "node:path";
import { assertLockerSelection, azureLockerAuth } from "../locker-selection.ts";
import { buildLockerStore, lockerStorageNamespace, resetSasLeasesForTests, sasSocketLease } from "../locker.ts";
import { vendorBindings } from "../env.ts";

const base = join(process.env.HOME ?? ".", ".agent-tmp", "tmp");
let dir: string, socket: string, server: Server;
let leases = 0;
const future = (ms: number) => new Date(Math.floor((Date.now() + ms) / 1000) * 1000).toISOString().replace(".000Z", "Z");
let nextExpiry = () => future(3_600_000);
beforeAll(async () => {
  require("node:fs").mkdirSync(base, { recursive: true, mode: 0o700 });
  dir = mkdtempSync(join(base, "sas-socket-"));
  socket = join(dir, "lease.sock");
  server = createServer((req, res) => {
    if (req.method !== "GET" || req.url !== "/lease") { res.writeHead(404).end(); return; }
    leases++;
    const se = nextExpiry();
    res.writeHead(200, { "cache-control": "no-store" }).end(JSON.stringify({ sas: `sv=2024-11-04&sr=c&sp=rl&se=${encodeURIComponent(se)}&sig=c3ludGhldGlj`, expiresAt: se }));
  });
  await new Promise<void>((ok) => server.listen(socket, ok));
});
afterAll(async () => { await new Promise((ok) => server.close(ok)); rmSync(dir, { recursive: true, force: true }); });
afterEach(() => resetSasLeasesForTests());

const env = (over: Record<string, string | undefined> = {}) => ({
  LOCKER_PROVIDER: "azure", LOCKER_BUCKET: "sessions", LOCKER_AZURE_ACCOUNT: "accounthere",
  LOCKER_AZURE_AUTH: "sas-socket", LOCKER_AZURE_SAS_SOCKET: socket, PIPELINE_KEY_PREFIX: "96bulls", ...over,
}) as NodeJS.ProcessEnv;

describe("selection", () => {
  test("sas-socket is exclusive with the account key and needs an absolute normalized socket path", () => {
    expect(() => assertLockerSelection(env())).not.toThrow();
    expect(azureLockerAuth(env())).toBe("sas-socket");
    expect(azureLockerAuth({})).toBe("default");
    expect(() => assertLockerSelection(env({ LOCKER_AZURE_ACCOUNT_KEY: Buffer.from("k").toString("base64") }))).toThrow("takes no LOCKER_AZURE_ACCOUNT_KEY");
    for (const bad of [undefined, "", "lease.sock", "/run/../lease.sock", "/run//lease.sock", "/run/lease sock"])
      expect(() => assertLockerSelection(env({ LOCKER_AZURE_SAS_SOCKET: bad }))).toThrow("requires LOCKER_AZURE_SAS_SOCKET");
    expect(() => assertLockerSelection(env({ LOCKER_AZURE_AUTH: "entra" }))).toThrow("must be default, workload-identity, managed-identity, shared-key or sas-socket");
    // A socket path without the explicit mode is refused, not silently ignored.
    expect(() => assertLockerSelection(env({ LOCKER_AZURE_AUTH: undefined, LOCKER_AZURE_ACCOUNT_KEY: Buffer.from("k").toString("base64") }))).toThrow("needs LOCKER_AZURE_AUTH=sas-socket");
  });

  test("the physical namespace does not depend on the auth mode", () => {
    const key = Buffer.from("k").toString("base64");
    expect(lockerStorageNamespace(env())!.storageNamespaceSha256)
      .toBe(lockerStorageNamespace(env({ LOCKER_AZURE_AUTH: undefined, LOCKER_AZURE_SAS_SOCKET: undefined, LOCKER_AZURE_ACCOUNT_KEY: key }))!.storageNamespaceSha256);
  });

  test("vendored pipeline routes refuse sas-socket; the consumer (ownLocker) is unaffected", () => {
    const saved = { ...process.env };
    try {
      Object.assign(process.env, env(), { PIPELINE_ORG_FROM_PREFIX: "true" });
      delete process.env.LOCKER_AZURE_ACCOUNT_KEY;
      expect(() => vendorBindings()).toThrow("sas-socket credential is not available to the vendored pipeline routes");
      expect(() => vendorBindings({}, { ownLocker: true } as never)).not.toThrow();
    } finally {
      for (const k of Object.keys(process.env)) if (!(k in saved)) delete process.env[k];
      Object.assign(process.env, saved);
    }
  });
});

describe("the Locker store over a real lease socket", () => {
  test("requests carry the leased SAS (sig) and never a Shared Key Authorization; one lease is shared across stores", async () => {
    leases = 0;
    const seen: Array<{ url: URL; auth: string | null }> = [];
    const fetcher = (async (input: Parameters<typeof fetch>[0], init: RequestInit = {}) => {
      seen.push({ url: new URL(String(input)), auth: new Headers(init.headers).get("authorization") });
      return new Response(null, { status: 404 });
    }) as typeof fetch;
    for (let i = 0; i < 3; i++) {
      const raw = buildLockerStore(env(), { fetch: fetcher });
      expect([raw.provider, raw.bucket]).toEqual(["azure", "sessions"]);
      await raw.store.head("96bulls/org/key.json" as never).catch(() => undefined);
    }
    expect(seen.length).toBeGreaterThan(0);
    for (const r of seen) {
      expect(r.url.searchParams.get("sig")).toBe("c3ludGhldGlj");
      expect(r.auth).toBeNull();
      expect(r.url.pathname.startsWith("/sessions/")).toBe(true);
    }
    expect(leases).toBe(1);
  });

  test("no socket answering: fails closed with the retryable credentials_unavailable, no fallback", async () => {
    const raw = buildLockerStore(env({ LOCKER_AZURE_SAS_SOCKET: join(dir, "absent.sock") }), { fetch: (async () => { throw new Error("no request may be sent"); }) as never });
    await expect(raw.store.head("96bulls/org/key.json" as never)).rejects.toMatchObject({ code: "credentials_unavailable" });
  });
});

describe("sasSocketLease renewal", () => {
  const at = (ms: number) => ({ sas: `se=${ms}&sig=x`, expiresAt: new Date(ms) });
  test("held until the 5-minute renewal window; a failed renewal keeps the held lease (>30 s left) with a 5 s retry gap, then fails closed", async () => {
    let t = 0, calls = 0, fail = false;
    const H = 3_600_000;
    const next = [at(H), at(2 * H)];
    const lease = sasSocketLease("/test/one", async () => { calls++; if (fail) throw Object.assign(new Error("credentials_unavailable"), { code: "credentials_unavailable" }); return next.shift()!; }, () => t);
    expect((await lease()).expiresAt.getTime()).toBe(H);
    t = H - 300_001; expect((await lease()).expiresAt.getTime()).toBe(H); expect(calls).toBe(1);
    // Inside the window: renewal fails, the held lease is served.
    fail = true; t = H - 200_000;
    expect((await lease()).expiresAt.getTime()).toBe(H); expect(calls).toBe(2);
    t += 4_000; await lease(); expect(calls).toBe(2);          // within the 5 s retry gap: the socket is not asked
    t += 2_000; await lease(); expect(calls).toBe(3);          // after it: asked again
    t = H - 20_000;                                             // under 30 s left: fail closed
    await expect(lease()).rejects.toMatchObject({ code: "credentials_unavailable" });
    // Renewal recovers with a later expiry, which replaces the held lease.
    fail = false;
    expect((await lease()).expiresAt.getTime()).toBe(2 * H);
  });

  test("only a later expiry replaces the held lease; one source per socket path", async () => {
    let t = 0;
    const H = 3_600_000;
    const next = [at(H), at(H - 60_000)];
    const lease = sasSocketLease("/test/two", async () => next.shift()!, () => t);
    await lease();
    t = H - 100_000;
    expect((await lease()).expiresAt.getTime()).toBe(H);
    expect(sasSocketLease("/test/two")).toBe(lease);
  });

  test("a successful renewal that does not extend the lease still fails closed under 30 s left (no stale serve)", async () => {
    let t = 0;
    const H = 3_600_000;
    const lease = sasSocketLease("/test/three", async () => at(H), () => t);
    await lease();
    t = H - 20_000;
    await expect(lease()).rejects.toMatchObject({ code: "credentials_unavailable" });
    // A fresh lease starting already under the floor is refused too.
    const late = sasSocketLease("/test/four", async () => at(10_000), () => 0);
    await expect(late()).rejects.toMatchObject({ code: "credentials_unavailable" });
  });
});
