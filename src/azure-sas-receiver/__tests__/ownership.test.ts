import { expect, test } from "bun:test";
import http from "node:http";
import { lstatSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { controlRequest, startReceiver } from "../server.ts";
import { config } from "./fixtures.ts";

// These exercise actual Linux flock/open-file descriptions, not a mock lock.
const linuxTest = process.platform === "linux" ? test : test.skip;
function fixture() {
  const dir = mkdtempSync(join(tmpdir(), "sas-owner-")), control = join(dir, "control"), lease = join(dir, "lease"), other = join(dir, "other");
  mkdirSync(control, { mode: 0o700 }); mkdirSync(lease, { mode: 0o750 }); mkdirSync(other, { mode: 0o700 });
  return { dir, control, lease, other, remove: () => rmSync(dir, { recursive: true, force: true }) };
}
async function status(control: string) {
  return await controlRequest({ op: "status", uid: config.uid }, control) as { ready: boolean; uid: string };
}

linuxTest("active receiver and shared lease inode remain exclusive; old repeated cleanup cannot remove successor", async () => {
  const f = fixture(), first = await startReceiver(config, f);
  try {
    const inode = lstatSync(join(f.control, "control.sock")).ino;
    await expect(startReceiver(config, f)).rejects.toThrow();
    await expect(startReceiver(config, { control: f.other, lease: f.lease })).rejects.toThrow();
    expect(lstatSync(join(f.control, "control.sock")).ino).toBe(inode);
    expect((await status(f.control)).uid).toBe(config.uid);
    expect(readdirSync(f.other)).toEqual([]);
    await Promise.all([first.close(), first.close()]);
    const next = await startReceiver(config, f);
    try {
      await first.close();
      expect((await status(f.control)).ready).toBe(false);
      expect(readdirSync(f.control)).toEqual(["control.sock"]);
      expect(readdirSync(f.lease)).toEqual(["lease.sock"]);
    } finally { await next.close(); }
  } finally { await first.close(); f.remove(); }
});

linuxTest("concurrent starts yield one owner without displacing its sockets", async () => {
  const f = fixture();
  try {
    const attempts = await Promise.allSettled([startReceiver(config, f), startReceiver(config, f)]);
    expect(attempts.filter(x => x.status === "fulfilled")).toHaveLength(1);
    expect(attempts.filter(x => x.status === "rejected")).toHaveLength(1);
    const owner = (attempts.find(x => x.status === "fulfilled") as PromiseFulfilledResult<Awaited<ReturnType<typeof startReceiver>>>).value;
    try { expect((await status(f.control)).uid).toBe(config.uid); } finally { await owner.close(); }
  } finally { f.remove(); }
});

linuxTest("owned stale sockets recover after an actual receiver crash releases both directory locks", async () => {
  const f = fixture();
  const child = Bun.spawn([process.execPath, new URL("./fixtures/receiver-owner.ts", import.meta.url).pathname, f.control, f.lease],
    { stdin: "ignore", stdout: "pipe", stderr: "ignore", env: { PATH: "/usr/bin:/bin", LANG: "C" } });
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    const first = await Promise.race([child.stdout.getReader().read(), new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error("ownership_child_timeout")), 3000);
    })]);
    clearTimeout(timer); expect(new TextDecoder().decode(first.value).trim()).toBe("OWNED");
    await expect(startReceiver(config, f)).rejects.toThrow();
    child.kill("SIGKILL"); await child.exited;
    expect(lstatSync(join(f.control, "control.sock")).isSocket()).toBe(true);
    expect(lstatSync(join(f.lease, "lease.sock")).isSocket()).toBe(true);
    const next = await startReceiver(config, f);
    try { expect((await status(f.control)).ready).toBe(false); } finally { await next.close(); }
  } finally {
    clearTimeout(timer); if (child.exitCode === null) { child.kill("SIGKILL"); await child.exited; } f.remove();
  }
});

linuxTest("live legacy listener is preserved and non-socket recovery refuses without deleting foreign files", async () => {
  const f = fixture(), path = join(f.control, "control.sock"), legacy = http.createServer((_req, res) => res.end("public"));
  await new Promise<void>(resolve => legacy.listen(path, resolve));
  try {
    const inode = lstatSync(path).ino;
    await expect(startReceiver(config, f)).rejects.toThrow();
    expect(lstatSync(path).ino).toBe(inode);
    expect(await new Promise<string>(resolve => http.get({ socketPath: path, path: "/" }, res => {
      let text = ""; res.on("data", c => { text += c; }); res.on("end", () => resolve(text));
    }))).toBe("public");
    await new Promise<void>(resolve => { legacy.close(() => resolve()); legacy.closeAllConnections(); });
    writeFileSync(join(f.lease, "lease.sock"), "owned-public-sentinel", { mode: 0o600 });
    await expect(startReceiver(config, f)).rejects.toThrow();
    expect(readFileSync(join(f.lease, "lease.sock"), "utf8")).toBe("owned-public-sentinel");
    expect(readdirSync(f.control)).toEqual([]);
  } finally {
    if (legacy.listening) await new Promise<void>(resolve => { legacy.close(() => resolve()); legacy.closeAllConnections(); });
    f.remove();
  }
});

(process.platform === "linux" ? test.skip : test)("unsupported platform refuses transport rather than bypassing directory ownership", async () => {
  const f = fixture();
  try { await expect(startReceiver(config, f)).rejects.toThrow(); expect(readdirSync(f.control)).toEqual([]); expect(readdirSync(f.lease)).toEqual([]); }
  finally { f.remove(); }
});
