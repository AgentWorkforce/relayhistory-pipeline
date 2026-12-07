import { expect, test } from "bun:test";
import { chmodSync, lstatSync, mkdirSync, mkdtempSync, readdirSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import http from "node:http";
import { seal } from "../envelope.ts";
import { controlRequest, startReceiver, retentionView } from "../server.ts";
import { azureSasSocketToken } from "../../shared/azure-sas-socket.ts";
import { config, credential } from "./fixtures.ts";

test("Linux retention metadata refuses sibling-visible swap, receiver swap, core dumps, diagnostics and root", () => {
  const v = { platform: "linux", uid: 10001, limits: "Max core file size        0                    0                    bytes     ", meminfo: "SwapTotal: 0 kB", swaps: "Filename Type Size Used Priority\n", swapMax: "0", swapCurrent: "0", diagnostic: [] };
  expect(() => retentionView(v)).not.toThrow();
  for (const patch of [{ platform: "darwin" }, { uid: 0 }, { limits: "Max core file size unlimited unlimited bytes" }, { limits: "Max core file size 1 1 bytes     " }, { meminfo: "SwapTotal: 100 kB" }, { swaps: v.swaps + "/dev/swap file 100 0 -2\n" }, { swapMax: "max" }, { swapCurrent: "1" }, { diagnostic: ["--inspect"] }, { diagnostic: ["--heapsnapshot-signal=SIGUSR2"] }]) expect(() => retentionView({ ...v, ...patch })).toThrow();
});

// Kernel directory ownership is Linux-only; never bypass it on native macOS.
const transportTest = process.platform === "linux" ? test : test.skip;

transportTest("actual Unix control/lease transport rotates encrypted leases into unchanged app provider", async () => {
  const dir = mkdtempSync(join(tmpdir(), "customer-sas-uds-")), control = join(dir, "control"), lease = join(dir, "lease");
  mkdirSync(control, { mode: 0o700 }); mkdirSync(lease, { mode: 0o750 }); chmodSync(lease, 0o750);
  const server = await startReceiver(config, { control, lease });
  try {
    const read = azureSasSocketToken({ socketPath: join(lease, "lease.sock") });
    await expect(read()).rejects.toMatchObject({ code: "credentials_unavailable" });
    const f = { op: "prepare", uid: config.uid, deadline: Date.now() + 60000 };
    const concurrent = await Promise.allSettled([controlRequest(f, control), controlRequest(f, control)]);
    expect(concurrent.filter(r => r.status === "fulfilled")).toHaveLength(1);
    const p = (concurrent.find(r => r.status === "fulfilled") as PromiseFulfilledResult<{ publicKey: string }>).value;
    await controlRequest({ op: "bind", uid: config.uid, publicKey: p.publicKey, requestId: "real-transport" }, control);
    await controlRequest({ op: "deliver", uid: config.uid, publicKey: p.publicKey, requestId: "real-transport", envelope: seal(JSON.stringify(credential(Date.now())), p.publicKey, "real-transport") }, control);
    const got = await read(); expect(got.sas).toContain("sp=rl"); expect(got.expiresAt.getTime()).toBeGreaterThan(Date.now());
    expect(readdirSync(control)).toEqual(["control.sock"]); expect(readdirSync(lease)).toEqual(["lease.sock"]);
    expect(lstatSync(join(control, "control.sock")).mode & 0o777).toBe(0o600);
    expect(lstatSync(join(lease, "lease.sock")).mode & 0o777).toBe(0o660);
    const denied = await new Promise<number>(resolve => http.get({ socketPath: join(lease, "lease.sock"), path: "/control" }, r => { r.resume(); resolve(r.statusCode!); }));
    expect(denied).toBe(403);
  } finally { await server.close(); rmSync(dir, { recursive: true, force: true }); }
});
