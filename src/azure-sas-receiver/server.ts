import http, { type Server } from "node:http";
import { spawnSync } from "node:child_process";
import { chmodSync, closeSync, constants, fstatSync, lstatSync, mkdirSync, openSync, readFileSync, statfsSync, unlinkSync, type BigIntStats } from "node:fs";
import { createConnection } from "node:net";
import { isAbsolute, join } from "node:path";
import { CONTROL_DIR, LEASE_DIR, MAX_BODY, ReceiverState, need, strictJson, type Profile } from "./protocol.ts";

export async function bounded(stream: AsyncIterable<Buffer | string>): Promise<Buffer> {
  const chunks: Buffer[] = []; let size = 0;
  for await (const c of stream) { const b = Buffer.from(c); size += b.length; need(size <= MAX_BODY); chunks.push(b); }
  return Buffer.concat(chunks);
}
/** Process-local guard. Not an assertion of physical zero or host-wide swap state. */
export function retentionGuard(): void {
  retentionView({ platform: process.platform, uid: process.getuid?.(),
    limits: readFileSync("/proc/self/limits", "utf8"), meminfo: readFileSync("/proc/meminfo", "utf8"),
    swaps: readFileSync("/proc/swaps", "utf8"), swapMax: readFileSync("/sys/fs/cgroup/memory.swap.max", "utf8"),
    swapCurrent: readFileSync("/sys/fs/cgroup/memory.swap.current", "utf8"),
    diagnostic: [...process.execArgv, process.env.NODE_OPTIONS ?? "", process.env.BUN_OPTIONS ?? ""] });
}
export function retentionView(view: { platform: string; uid?: number; limits: string; meminfo: string; swaps: string; swapMax: string; swapCurrent: string; diagnostic: string[] }): void {
  need(view.platform === "linux" && Number.isInteger(view.uid) && view.uid !== 0);
  need(/^Max core file size\s+0\s+0\s+bytes[ \t]*$/m.test(view.limits));
  // SAS also enters the sibling application's heap. A receiver-only cgroup
  // limit cannot establish sibling retention, so v1 requires node-wide no swap.
  need(/^SwapTotal:\s+0\s+kB$/m.test(view.meminfo) && view.swaps.trim().split("\n").length === 1);
  need(view.swapMax.trim() === "0" && view.swapCurrent.trim() === "0");
  need(!view.diagnostic.some(x => /inspect|prof|heap|diagnostic/i.test(x)));
}
export function directories(control = CONTROL_DIR, lease = LEASE_DIR, init = false): void {
  need(control !== lease);
  for (const [dir, mode] of [[control, 0o700], [lease, 0o750]] as const) {
    if (init) { try { mkdirSync(dir, { mode }); } catch (e) { need((e as NodeJS.ErrnoException).code === "EEXIST"); } }
    const info = lstatSync(dir);
    need(info.isDirectory() && info.uid === process.getuid?.() && (info.mode & 0o777) === mode);
    need(statfsSync(dir).type === 0x01021994);
  }
}
export async function startReceiver(config: Profile, paths = { control: CONTROL_DIR, lease: LEASE_DIR }) {
  // The production entrypoint additionally checks retention/tmpfs. Ownership is
  // enforced here too: no caller can opt out of the kernel directory locks.
  need(process.platform === "linux");
  const locations = { control: paths.control, lease: paths.lease };
  const state = new ReceiverState(config), servers: Server[] = [];
  const locks: { fd: number; path: string; identity: BigIntStats }[] = [];
  const pathsOwned: { path: string; identity: BigIntStats }[] = [];
  const same = (a: BigIntStats, b: BigIntStats) => a.dev === b.dev && a.ino === b.ino;
  function directoryUnchanged(dir: string) {
    const lock = locks.find(x => x.path === dir)!;
    need(same(lock.identity, lstatSync(dir, { bigint: true })));
  }
  function lockDirectory(path: string, mode: number) {
    need(isAbsolute(path));
    const fd = openSync(path, constants.O_RDONLY | constants.O_DIRECTORY | constants.O_NOFOLLOW);
    try {
      const identity = fstatSync(fd, { bigint: true });
      need(identity.isDirectory() && identity.uid === BigInt(process.getuid!()) && (identity.mode & 0o777n) === BigInt(mode));
      need(same(identity, lstatSync(path, { bigint: true })) && !locks.some(x => same(x.identity, identity)));
      // flock(2) belongs to the open-file description. FD0 in this short-lived
      // fixed utility shares ours; its exit does NOT release our retained FD.
      // Lock the directories themselves: no lockfile, PID, reaper or network-
      // namespace dependency. Never unlink a locked directory to recover it.
      const result = spawnSync("/usr/bin/flock", ["--exclusive", "--nonblock", "0"], {
        stdio: [fd, "ignore", "pipe"], env: { LANG: "C", PATH: "/usr/bin:/bin" }, timeout: 1000, maxBuffer: 1024,
      });
      need(result.status === 0 && !result.signal && !result.error);
      locks.push({ fd, path, identity });
    } catch (e) { closeSync(fd); throw e; }
  }
  async function removeStale(path: string) {
    let old: BigIntStats;
    try { old = lstatSync(path, { bigint: true }); }
    catch (e) { if ((e as NodeJS.ErrnoException).code === "ENOENT") return; throw e; }
    need(old.isSocket() && old.uid === BigInt(process.getuid!()));
    // A pre-locking/legacy listener must also be preserved. Only an actual
    // refused connection proves an owned socket eligible for stale recovery.
    await new Promise<void>((resolve, reject) => {
      const socket = createConnection(path);
      socket.setTimeout(1000);
      socket.once("connect", () => { socket.destroy(); reject(new Error("azure_sas_refused")); });
      socket.once("timeout", () => { socket.destroy(); reject(new Error("azure_sas_refused")); });
      socket.once("error", e => { socket.destroy(); (e as NodeJS.ErrnoException).code === "ECONNREFUSED" ? resolve() : reject(new Error("azure_sas_refused")); });
    });
    need(same(old, lstatSync(path, { bigint: true })));
    unlinkSync(path);
  }
  async function listen(dir: string, name: string, mode: number, handler: (req: http.IncomingMessage) => Promise<unknown>) {
    directoryUnchanged(dir);
    const path = join(dir, name);
    await removeStale(path);
    directoryUnchanged(dir);
    const server = http.createServer({ maxHeaderSize: 8192, connectionsCheckingInterval: 1000 }, async (req, res) => {
      try { const value = await handler(req); res.writeHead(200, { "Cache-Control": "no-store", "Content-Type": "application/json" }).end(JSON.stringify(value)); }
      catch { req.resume(); res.writeHead(403, { "Cache-Control": "no-store" }).end(); }
    });
    server.maxConnections = 8; server.requestTimeout = 5000; server.headersTimeout = 5000; server.timeout = 5000;
    await new Promise<void>((ok, fail) => server.once("error", fail).listen(path, ok));
    servers.push(server);
    const identity = lstatSync(path, { bigint: true });
    need(identity.isSocket() && identity.uid === BigInt(process.getuid!()));
    pathsOwned.push({ path, identity }); chmodSync(path, mode);
  }
  let closing: Promise<void> | undefined;
  function close(): Promise<void> {
    // Old repeated/concurrent cleanup can never act on a later owner's paths.
    return closing ??= (async () => {
      let stopped = false;
      try {
        for (const s of servers) await new Promise<void>((resolve, reject) => {
          s.close(e => e ? reject(e) : resolve()); s.closeAllConnections();
        });
        stopped = true;
        for (const { path, identity } of pathsOwned) {
          try { need(same(identity, lstatSync(path, { bigint: true }))); unlinkSync(path); }
          catch (e) { if ((e as NodeJS.ErrnoException).code !== "ENOENT") throw e; }
        }
      } finally {
        // If an unexpected close failure prevents proving the listeners closed,
        // retain the locks until process exit instead of admitting a successor.
        if (stopped) for (const { fd } of locks) closeSync(fd);
      }
    })();
  }
  try {
    lockDirectory(locations.control, 0o700);
    lockDirectory(locations.lease, 0o750);
    await listen(locations.control, "control.sock", 0o600, async req => {
      need(req.method === "POST" && req.url === "/control"); return state.command(strictJson(await bounded(req)));
    });
    await listen(locations.lease, "lease.sock", 0o660, async req => {
      need(req.method === "GET" && req.url === "/lease"); return state.read();
    });
  } catch (e) { await close(); throw e; }
  return { close };
}
export async function controlRequest(frame: unknown, control = CONTROL_DIR): Promise<unknown> {
  return new Promise((resolve, reject) => {
    const req = http.request({ socketPath: join(control, "control.sock"), path: "/control", method: "POST", agent: false }, res => {
      void (async () => { need(res.statusCode === 200); resolve(strictJson(await bounded(res))); })().catch(reject);
    });
    req.setTimeout(5000, () => req.destroy(new Error("azure_sas_refused")));
    req.once("error", reject); req.end(JSON.stringify(frame));
  });
}
