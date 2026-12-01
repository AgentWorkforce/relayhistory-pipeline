import { expect, test } from "bun:test";
import { mkdirSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { seal } from "../envelope.ts";
import { startReceiver, controlRequest } from "../server.ts";
import { azureSasSocketToken } from "../../shared/azure-sas-socket.ts";
import { config, credential } from "./fixtures.ts";

// Kernel directory ownership is Linux-only; never bypass it on native macOS.
const transportTest = process.platform === "linux" ? test : test.skip;

for (const [digits, seDigits] of [[0, 0], [1, 1], [2, 2], [3, 3], [4, 4], [7, 7], [3, 4], [3, 7]]) transportTest(`application lease precision ${digits}/se${seDigits}: actual UDS and unchanged app parser`, async () => {
  const dir = mkdtempSync(join(tmpdir(), "sas-expiry-precision-")), control = join(dir, "control"), lease = join(dir, "lease");
  mkdirSync(control, { mode: 0o700 }); mkdirSync(lease, { mode: 0o750 });
  const server = await startReceiver(config, { control, lease });
  try {
    const now = Date.now(), expiration = new Date(Math.floor(now / 1000) * 1000 + 600000).toISOString().slice(0, 19)
      + (digits ? "." + "1".repeat(digits) : "") + "Z";
    const sasExpiry = expiration.slice(0, 19) + (seDigits ? "." + "1".repeat(seDigits) : "") + "Z";
    const value = credential(now), params = new URLSearchParams(value.sasToken); params.set("se", sasExpiry);
    // Legitimate provider delegation-key metadata can retain seven fractional
    // digits; only the lease expiry and SAS se must fit the app protocol.
    for (const key of ["skt", "ske"]) params.set(key, params.get(key)!.replace(/(\.\d{3})Z$/, (_s, f: string) => `${f}0000Z`));
    const p = await controlRequest({ op: "prepare", uid: config.uid, deadline: now + 60000 }, control) as { publicKey: string };
    const requestId = "precision-" + digits;
    await controlRequest({ op: "bind", uid: config.uid, publicKey: p.publicKey, requestId }, control);
    const frame = { op: "deliver", uid: config.uid, publicKey: p.publicKey, requestId,
      envelope: seal(JSON.stringify({ ...value, expiration, sasToken: params.toString() }), p.publicKey, requestId) };
    const read = azureSasSocketToken({ socketPath: join(lease, "lease.sock") });
    if (digits <= 3 && seDigits <= 3) {
      await expect(controlRequest(frame, control)).resolves.toEqual({ accepted: true });
      const app = await read(); expect(app.expiresAt.getTime()).toBe(Date.parse(expiration));
      expect(new URLSearchParams(app.sas).get("se")).toBe(sasExpiry);
    } else {
      await expect(controlRequest(frame, control)).rejects.toThrow();
      await expect(read()).rejects.toMatchObject({ code: "credentials_unavailable" });
      const status = await controlRequest({ op: "status", uid: config.uid }, control) as { ready: boolean; requestId: unknown };
      expect(status.ready).toBe(false); expect(status.requestId).toBeNull();
    }
  } finally { await server.close(); rmSync(dir, { recursive: true, force: true }); }
});
