import { expect, test } from "bun:test";
import { randomUUID } from "node:crypto";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { startReceiver, controlRequest } from "../server.ts";
import { azureSasSocketToken } from "../../shared/azure-sas-socket.ts";
import { config } from "./fixtures.ts";

/** Linux Unix and stdio integration. The exported server is used
 * under owned ordinary temp dirs: this is NOT Linux/tmpfs/container custody
 * qualification. Production main still requires all retention guards. */
// Native macOS has no production directory-lock backend; no test bypass.
const transportTest = process.platform === "linux" ? test : test.skip;
async function setup(scenario: "valid" | "wrong-identity" | "fetch-failure") {
  const dir = mkdtempSync(join(tmpdir(), "sas-native-integration-")), control = join(dir, "control"), lease = join(dir, "lease");
  mkdirSync(control, { mode: 0o700 }); mkdirSync(lease, { mode: 0o750 });
  const target = { schema: "azure-sas-delivery-target/v1", context: "synthetic", namespace: "synthetic", namespaceUid: randomUUID(),
    deployment: "reader", deploymentUid: randomUUID(), replicaSet: "reader-one", replicaSetUid: randomUUID(), pod: "reader-one-pod",
    image: "registry.example/services@sha256:" + "a".repeat(64), runtimeImageDigest: "sha256:" + "b".repeat(64), profile: config };
  const trace = join(dir, "public-events.ndjson"), publicFile = join(dir, "public-fixture.json"), targetFile = join(dir, "public-target.json");
  writeFileSync(trace, "", { mode: 0o600 }); writeFileSync(targetFile, JSON.stringify(target), { mode: 0o600 });
  writeFileSync(publicFile, JSON.stringify({ scenario, control, trace, target, policy: { schema: "azure-native-sas-issuer-policy/v1",
    tenantId: "55555555-5555-4555-8555-555555555555", principalId: "66666666-6666-4666-8666-666666666666", subscriptionId: config.subscriptionId,
    profiles: [{ account: config.account, container: config.container, permissions: config.permissions, maxMinutes: config.maxMinutes }] } }), { mode: 0o600 });
  const quote = (s: string) => "'" + s.replaceAll("'", "'\\''") + "'";
  const fixture = new URL("./fixtures/native-delivery.ts", import.meta.url).pathname;
  const bins = { kubectl: join(dir, "fake-kubectl"), issuer: join(dir, "fake-issuer") };
  for (const mode of ["kubectl", "issuer"] as const) writeFileSync(bins[mode],
    `#!/bin/sh\nexec ${quote(process.execPath)} ${quote(fixture)} ${mode} ${quote(publicFile)} "$@"\n`, { mode: 0o700 });
  const server = await startReceiver(config, { control, lease });
  return { dir, control, lease, trace,
    events: () => readFileSync(trace, "utf8").split("\n").filter(Boolean).map(s => JSON.parse(s) as { kind: string; op?: string }),
    run: async () => {
      const proc = Bun.spawn([process.execPath, new URL("../delivery-client.ts", import.meta.url).pathname,
        "--target", targetFile, "--issuer", bins.issuer, "--kubectl", bins.kubectl],
        { cwd: dir, env: { PATH: "/usr/bin:/bin", HOME: dir, TMPDIR: dir }, stdout: "pipe", stderr: "pipe" });
      const timer = setTimeout(() => proc.kill("SIGKILL"), 10000);
      try {
        const [exit, out, err] = await Promise.all([proc.exited, new Response(proc.stdout).text(), new Response(proc.stderr).text()]);
        return { exit, out, err };
      } finally { clearTimeout(timer); if (proc.exitCode === null) { proc.kill("SIGKILL"); await proc.exited; } }
    },
    close: async () => { await server.close(); rmSync(dir, { recursive: true, force: true }); },
  };
}

transportTest("customer native CLI composes actual issuer with fake acquisition, accepts then renews through unchanged app socket", async () => {
  const f = await setup("valid");
  try {
    const read = azureSasSocketToken({ socketPath: join(f.lease, "lease.sock") });
    await expect(read()).rejects.toMatchObject({ code: "credentials_unavailable" });
    const firstRun = await f.run(); expect({ exit: firstRun.exit, err: firstRun.err }).toEqual({ exit: 0, err: "" });
    const firstReceipt = JSON.parse(firstRun.out), first = await read();
    expect(firstReceipt.accepted).toBe(true); expect(new URLSearchParams(first.sas).get("sp")).toBe(config.permissions);
    // Issuer SAS timestamps use whole seconds. A real second passes so the
    // second acceptance is a genuine later lease, not a re-labelled first one.
    await delay(1100);
    const secondRun = await f.run(); expect({ exit: secondRun.exit, err: secondRun.err }).toEqual({ exit: 0, err: "" });
    const secondReceipt = JSON.parse(secondRun.out), second = await read();
    expect(secondReceipt.requestId === firstReceipt.requestId).toBe(false);
    expect(second.expiresAt.getTime()).toBeGreaterThan(first.expiresAt.getTime());
    expect(second.sas !== first.sas).toBe(true);
    const events = f.events();
    expect(events.filter(e => e.kind === "fake-token-acquisition")).toHaveLength(2);
    expect(events.filter(e => e.kind === "fake-delegation-fetch")).toHaveLength(2);
    expect(events.filter(e => e.kind === "control" && e.op === "deliver")).toHaveLength(2);
    for (const s of [firstRun.out, secondRun.out, readFileSync(f.trace, "utf8")]) {
      expect(s).not.toContain("sasToken"); expect(s).not.toContain("sig="); expect(s).not.toContain("Bearer ");
    }
  } finally { await f.close(); }
}, 15000);

transportTest.each(["wrong-identity", "fetch-failure"] as const)("%s refuses before delivery and never installs a lease", async scenario => {
  const f = await setup(scenario);
  try {
    const result = await f.run(); expect(result.exit).toBe(1); expect(result.out).toBe("");
    expect(result.err).toBe("azure_sas_delivery_failed_reconcile_before_retry\n");
    const events = f.events();
    expect(events.filter(e => e.kind === "fake-token-acquisition")).toHaveLength(1);
    expect(events.filter(e => e.kind === "fake-delegation-fetch")).toHaveLength(scenario === "wrong-identity" ? 0 : 1);
    expect(events.filter(e => e.kind === "control" && e.op === "deliver")).toHaveLength(0);
    expect(events.filter(e => e.kind === "control" && e.op === "prepare")).toHaveLength(1);
    const status = await controlRequest({ op: "status", uid: config.uid }, f.control) as { ready: boolean; requestId: string | null };
    expect(status.ready).toBe(false); expect(status.requestId).toBeNull();
    await expect(azureSasSocketToken({ socketPath: join(f.lease, "lease.sock") })()).rejects.toMatchObject({ code: "credentials_unavailable" });
  } finally { await f.close(); }
}, 10000);
