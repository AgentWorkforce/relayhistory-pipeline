import { describe, expect, test } from "bun:test";
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { mkdtemp, rm } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { azureSasSocketToken, AZURE_SAS_SOCKET_ERROR } from "../azure-sas-socket.ts";
import { createAzureBlobStore } from "../../../packages/object-store/src/azure.ts";
import { objectKey } from "../../../packages/object-store/src/key.ts";

const clock = Date.parse("2026-11-01T00:00:00Z");
const expiry = "2026-11-01T01:00:00.000Z";
const token = (signature = "synthetic-signature", se = expiry) => `sv=2025-01-05&sr=c&sp=rl&se=${encodeURIComponent(se)}&sig=${signature}`;
const body = (sas = token(), expiresAt = expiry) => JSON.stringify({ sas, expiresAt });
type Handler = (req: IncomingMessage, res: ServerResponse) => void;

async function fixture(handler: Handler) {
  const dir = await mkdtemp(join(tmpdir(), "sas-"));
  const socketPath = join(dir, "lease.sock");
  const server = createServer(handler);
  const start = () => new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(socketPath, () => { server.removeListener("error", reject); resolve(); });
  });
  const stop = () => new Promise<void>((resolve, reject) => {
    server.close(error => error ? reject(error) : resolve());
    server.closeAllConnections();
  });
  try { await start(); } catch (error) { await rm(dir, { recursive: true, force: true }); throw error; }
  return { socketPath, start, stop, async close() {
    if (server.listening) await stop();
    await rm(dir, { recursive: true, force: true });
  } };
}

async function unavailable(promise: Promise<unknown>, secrets: string[] = []) {
  let error: unknown;
  try { await promise; } catch (caught) { error = caught; }
  expect(error).toBeInstanceOf(Error);
  expect(error).toMatchObject({ message: AZURE_SAS_SOCKET_ERROR, code: AZURE_SAS_SOCKET_ERROR, retryable: true });
  expect(Object.keys(error as object).sort()).toEqual(["code", "retryable"]);
  const printed = String(error) + JSON.stringify(error) + (error as Error).stack;
  for (const secret of secrets) expect(printed).not.toContain(secret);
}

describe("Azure SAS Unix socket source", () => {
  test("fixed GET /lease, empty body and JSON independent of content-type", async () => {
    let received: unknown;
    const f = await fixture((req, res) => {
      const chunks: Buffer[] = [];
      req.on("data", chunk => chunks.push(chunk));
      req.on("end", () => {
        received = { method: req.method, url: req.url, body: Buffer.concat(chunks).toString() };
        res.setHeader("content-type", "text/plain"); res.end(body());
      });
    });
    try {
      const value = await azureSasSocketToken({ socketPath: f.socketPath, now: () => clock })();
      expect(value).toEqual({ sas: token(), expiresAt: new Date(expiry) });
      expect(received).toEqual({ method: "GET", url: "/lease", body: "" });
    } finally { await f.close(); }
  });

  test("does not cache, including simultaneous calls and socket restart", async () => {
    let calls = 0;
    const f = await fixture((_req, res) => res.end(body(token(`rotation-${++calls}`))));
    const provider = azureSasSocketToken({ socketPath: f.socketPath, now: () => clock });
    try {
      expect((await provider()).sas).toContain("rotation-1");
      expect((await provider()).sas).toContain("rotation-2");
      const concurrent = await Promise.all([provider(), provider()]);
      expect(new Set(concurrent.map(x => x.sas)).size).toBe(2);
      expect(calls).toBe(4);
      await f.stop();
      await unavailable(provider(), [f.socketPath]);
      await f.start();
      expect((await provider()).sas).toContain("rotation-5");
      expect(calls).toBe(5);
    } finally { await f.close(); }
  });

  test("native adapter owns caching and refreshes the socket lease near expiry", async () => {
    let calls = 0;
    const now = Date.now();
    const f = await fixture((_req, res) => {
      const expires = new Date(now + (++calls === 1 ? 60000 : 1200000)).toISOString();
      res.end(body(token(`adapter-${calls}`, expires), expires));
    });
    const seen: string[] = [];
    const fetcher = (async (input: RequestInfo | URL) => {
      seen.push(new URL(String(input)).searchParams.get("sig")!);
      return new Response(null, { headers: { etag: '"synthetic"', "content-length": "0" } });
    }) as typeof fetch;
    const store = createAzureBlobStore({ account: "fxacct", container: "fx-container", fetch: fetcher,
      auth: { kind: "sas", token: azureSasSocketToken({ socketPath: f.socketPath, now: () => now }) } });
    try {
      for (let i = 0; i < 3; i++) await store.head(objectKey("synthetic/manifest.json"));
      expect(calls).toBe(2);
      expect(seen).toEqual(["adapter-1", "adapter-2", "adapter-2"]);
    } finally { await f.close(); }
  });

  test("non200 responses and redirects fail once without disclosing body or location", async () => {
    for (const status of [201, 302, 403, 500]) {
      let calls = 0;
      const f = await fixture((_req, res) => {
        calls++; res.writeHead(status, { location: "http://127.0.0.1:1/forbidden" }); res.end("synthetic-private-error");
      });
      try {
        await unavailable(azureSasSocketToken({ socketPath: f.socketPath })(), [f.socketPath, "synthetic-private-error", "forbidden"]);
        expect(calls).toBe(1);
      } finally { await f.close(); }
    }
  });

  test("body byte bound includes chunked responses and invalid UTF8 is refused", async () => {
    for (const payload of [Buffer.from(body()), Buffer.from([0xff, 0xfe])]) {
      const f = await fixture((_req, res) => { res.write(payload.subarray(0, 1)); res.end(payload.subarray(1)); });
      try {
        await unavailable(azureSasSocketToken({ socketPath: f.socketPath, now: () => clock,
          maxBodyBytes: payload.length > 2 ? payload.length - 1 : 100 })(), [token(), f.socketPath]);
      } finally { await f.close(); }
    }
    const exact = Buffer.byteLength(body());
    const f = await fixture((_req, res) => res.end(body()));
    try { expect((await azureSasSocketToken({ socketPath: f.socketPath, now: () => clock, maxBodyBytes: exact })()).sas).toBe(token()); }
    finally { await f.close(); }
  });

  test("absolute deadline stops a stalled response and slow trickle without retry", async () => {
    for (const trickle of [false, true]) {
      let calls = 0;
      const f = await fixture((_req, res) => {
        calls++;
        if (trickle) {
          const timer = setInterval(() => res.write(" "), 10);
          res.once("close", () => clearInterval(timer));
        }
      });
      try {
        const start = Date.now();
        await unavailable(azureSasSocketToken({ socketPath: f.socketPath, timeoutMs: 80 })(), [f.socketPath]);
        expect(Date.now() - start).toBeLessThan(2000);
        expect(calls).toBe(1);
      } finally { await f.close(); }
    }
  });

  test("connection loss is sanitized, with no transport fallback", async () => {
    const f = await fixture((req, _res) => req.socket.destroy());
    try { await unavailable(azureSasSocketToken({ socketPath: f.socketPath })(), [f.socketPath]); }
    finally { await f.close(); }
  });

  test("bad options and failing clock remain sanitized", async () => {
    for (const options of [
      { socketPath: "relative.sock" }, { socketPath: "http://localhost/lease" }, { socketPath: "/tmp/invalid\0sock" },
      { socketPath: "/tmp/unused", timeoutMs: 0 }, { socketPath: "/tmp/unused", timeoutMs: Infinity },
      { socketPath: "/tmp/unused", maxBodyBytes: 0 }, { socketPath: "/tmp/unused", maxBodyBytes: 1.5 },
    ]) await unavailable(azureSasSocketToken(options)(), [options.socketPath]);
    const f = await fixture((_req, res) => res.end(body()));
    try {
      await unavailable(azureSasSocketToken({ socketPath: f.socketPath, now: () => NaN })(), [f.socketPath]);
      await unavailable(azureSasSocketToken({ socketPath: f.socketPath, now: () => { throw Error("private-clock-error"); } })(), ["private-clock-error"]);
    } finally { await f.close(); }
  });

  test("expired leases, expiry mismatch and noncanonical calendars fail closed", async () => {
    const cases = [
      body(token(), "2026-11-01T01:00:01Z"), body(token(), "2026-11-01"),
      body(token("x", "2026-02-30T01:00:00Z"), "2026-02-30T01:00:00Z"),
      body(token("x", "2026-11-01T01:00:00+00:00"), "2026-11-01T01:00:00+00:00"),
      body(token("x", "2026-11-01T00:00:00Z"), "2026-11-01T00:00:00Z"),
      body(token("x", "2026-10-31T23:59:59Z"), "2026-10-31T23:59:59Z"),
    ];
    for (const payload of cases) {
      const f = await fixture((_req, res) => res.end(payload));
      try { await unavailable(azureSasSocketToken({ socketPath: f.socketPath, now: () => clock })(), [payload, f.socketPath]); }
      finally { await f.close(); }
    }
    const f = await fixture((_req, res) => res.end(body(token("x", "2026-11-01T01:00:00Z"))));
    try { expect((await azureSasSocketToken({ socketPath: f.socketPath, now: () => clock })()).expiresAt.toISOString()).toBe(expiry); }
    finally { await f.close(); }
  });

  test("exact JSON fields and bounded query syntax with unique signature/expiry", async () => {
    const queries = ["?" + token(), token() + "\n", token() + "&sig=again", token() + "&se=" + encodeURIComponent(expiry),
      token() + "&%73ig=again", token() + "&sr=b", token().replace("sig=synthetic-signature", "signature=x"),
      token().replace(/&se=[^&]+/, ""), token().replace("sig=synthetic-signature", "sig="),
      token() + "&foo=%ZZ", token() + "&foo=%0a", token() + "&foo=a+b", token() + '&foo="raw"',
      token() + "&foo=raw\\value", token() + "&", "sig=" + "x".repeat(8193)];
    const payloads = ["", "not-json", "[]", "null", JSON.stringify({ sas: token(), expiresAt: expiry, secret: "synthetic-hidden" }),
      JSON.stringify({ sas: token() }), JSON.stringify({ sas: token(), expiresAt: 1 }), ...queries.map(s => body(s))];
    for (const payload of payloads) {
      const f = await fixture((_req, res) => res.end(payload));
      try { await unavailable(azureSasSocketToken({ socketPath: f.socketPath, now: () => clock })(), ["synthetic-hidden", f.socketPath]); }
      finally { await f.close(); }
    }
  });
});
