import { expect, test } from "bun:test";
import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { ingestControlFetch } from "../selfhost-control-transport.ts";
import { relaycontrolIngestIdentity, selfhostIntrospector } from "../selfhost-auth.ts";
import { shepherdVerifier } from "../shepherd-batch.ts";

const ordinary = "/internal/v1/auth/introspect";
const history = "/internal/v1/auth/shepherd-history-introspect";
const origin = "https://history.example.test";
const desktop = "Bearer sh_at_local-fixture";
const grant = "sh_hb_" + "x".repeat(43);

function fixture(directory: string) {
  const file = (name: string) => join(directory, name);
  const read = (name: string) => readFileSync(file(name), "utf8");
  const run = (...args: string[]) => execFileSync("openssl", args, { cwd: directory, stdio: "pipe" });
  for (const root of ["control", "other"]) {
    run("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", root + ".key", "-out", root + ".crt",
      "-days", "1", "-subj", "/CN=" + root, "-addext", "basicConstraints=critical,CA:TRUE");
  }
  for (const [name, subject, usage] of [["server", "localhost", "serverAuth\nsubjectAltName=DNS:localhost"],
    ["client", "ingest-edge", "clientAuth"]] as const) {
    run("req", "-newkey", "rsa:2048", "-nodes", "-keyout", name + ".key", "-out", name + ".csr", "-subj", "/CN=" + subject);
    writeFileSync(file(name + ".ext"), "basicConstraints=CA:FALSE\nextendedKeyUsage=" + usage + "\n");
    run("x509", "-req", "-in", name + ".csr", "-CA", "control.crt", "-CAkey", "control.key", "-CAcreateserial",
      "-out", name + ".crt", "-days", "1", "-extfile", name + ".ext");
  }
  return {
    file, read,
    server: { cert: read("server.crt"), key: read("server.key"), ca: read("control.crt"), requestCert: true, rejectUnauthorized: true },
    env: { NODE_EXTRA_CA_CERTS: file("control.crt"), RELAYCONTROL_CLIENT_CERT_FILE: file("client.crt"),
      RELAYCONTROL_CLIENT_KEY_FILE: file("client.key"), RELAYHISTORY_SELFHOST_SHEPHERD_SECRET: "s".repeat(48) },
  };
}

test("ingest presents its client certificate only to the two pinned Control endpoints and verifies the server", async () => {
  const directory = mkdtempSync(join(tmpdir(), "ingest-control-client-"));
  try {
    const { file, read, env, server: tls } = fixture(directory);
    const calls: string[] = [];
    let redirect = false;
    const server = Bun.serve({
      port: 0, hostname: "127.0.0.1", tls,
      fetch(request) {
        const path = new URL(request.url).pathname;
        calls.push(path);
        if (redirect) return new Response(null, { status: 307, headers: { location: "/other" } });
        const now = Math.floor(Date.now() / 1000);
        const common = { active: true, sub: "user-1", org: "org-a", workspace: "ws-a", aud: origin };
        if (path === ordinary && request.headers.get("authorization") === "Bearer ordinary-service")
          return Response.json({ ...common, email: null, principal_type: "desktop-user", machine_id: null,
            scopes: ["rth:sync"], iat: now - 10, exp: now + 600, token_id: "token-1" });
        if (path === history && request.headers.get("authorization") === "Bearer " + env.RELAYHISTORY_SELFHOST_SHEPHERD_SECRET)
          return Response.json({ ...common, role: "member", capture_policy: { version: 1, revision: 1, settings: {} },
            scope: "shepherd:batch", exp: now + 30, sha256: "a".repeat(64), bytes: 50 });
        return new Response(null, { status: 403 });
      },
    });
    try {
      const base = "https://localhost:" + server.port;
      const cfg = { origin, introspectUrl: base, introspectSecret: "ordinary-service" };
      const desktopCheck = (settings = cfg, vars = env) => relaycontrolIngestIdentity(settings, selfhostIntrospector(settings, vars))(desktop);
      const batchCheck = (settings = cfg, vars = env) => shepherdVerifier(settings, vars)(grant);
      const bare = { method: "POST", keepalive: false, tls: { ca: read("control.crt"), rejectUnauthorized: true } };
      await expect(fetch(base + ordinary, bare)).rejects.toThrow();
      expect(calls).toEqual([]);
      expect(await desktopCheck()).toMatchObject({ userId: "user-1" });
      expect(await batchCheck()).toMatchObject({ userId: "user-1", shepherdBatch: { bytes: 50 } });
      expect(calls).toEqual([ordinary, history]);
      await expect(fetch(base + history, bare)).rejects.toThrow();
      const outage = { status: 503, code: "relaycontrol_unavailable" };
      for (const check of [desktopCheck, batchCheck]) {
        await expect(check(cfg, { ...env, NODE_EXTRA_CA_CERTS: file("other.crt") })).rejects.toMatchObject(outage);
        await expect(check({ ...cfg, introspectUrl: base.replace("localhost", "127.0.0.1") })).rejects.toMatchObject(outage);
      }
      const send = ingestControlFetch(base, env);
      for (const path of [base + "/other", base + ordinary + "?q=1", "https://other.test" + ordinary])
        await expect(send(path, { method: "POST" })).rejects.toThrow("Unexpected Control mTLS destination");
      await expect(send(base + ordinary, { method: "POST", headers: { host: "other.test" } })).rejects.toThrow();
      await expect(send(base + ordinary, { method: "GET" })).rejects.toThrow();
      expect(calls).toEqual([ordinary, history]);
      redirect = true;
      await expect(desktopCheck()).rejects.toMatchObject(outage);
      await expect(batchCheck()).rejects.toMatchObject(outage);
      expect(calls).toEqual([ordinary, history, ordinary, history]);

      expect(ingestControlFetch("http://localhost", { NODE_EXTRA_CA_CERTS: file("control.crt") })).toBe(fetch);
      for (const url of [base.replace("https:", "http:"), base + "/other", base + "?x", base.replace("//", "//user@")])
        expect(() => ingestControlFetch(url, env)).toThrow("HTTPS origin");
      for (const overrides of [
        { RELAYCONTROL_CLIENT_CERT_FILE: undefined }, { RELAYCONTROL_CLIENT_KEY_FILE: undefined },
        { NODE_EXTRA_CA_CERTS: undefined }, { NODE_TLS_REJECT_UNAUTHORIZED: "0" },
        { RELAYCONTROL_CLIENT_KEY_FILE: file("server.key") }, { NODE_EXTRA_CA_CERTS: file("server.crt") },
        { RELAYCONTROL_CLIENT_CERT_FILE: file("missing") }, { NODE_EXTRA_CA_CERTS: file("client.key") },
      ]) expect(() => ingestControlFetch(base, { ...env, ...overrides })).toThrow("Control mTLS");
    } finally {
      await server.stop(true);
    }
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}, 60_000);
