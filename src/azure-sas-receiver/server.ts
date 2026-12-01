import http, { type Server } from "node:http";
import { chmodSync, lstatSync, mkdirSync, readFileSync, statfsSync, unlinkSync } from "node:fs";
import { join } from "node:path";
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
  // main.ts always executes the retention and directory guards first. Tests use
  // ordinary owned local UDS directories, not a Linux retention qualification.
  const state = new ReceiverState(config), servers: Server[] = [], pathsOwned: string[] = [];
  async function listen(dir: string, name: string, mode: number, handler: (req: http.IncomingMessage) => Promise<unknown>) {
    const path = join(dir, name);
    try { const s = lstatSync(path); need(s.isSocket() && s.uid === process.getuid?.()); unlinkSync(path); }
    catch (e) { if ((e as NodeJS.ErrnoException).code !== "ENOENT") throw e; }
    const server = http.createServer({ maxHeaderSize: 8192, connectionsCheckingInterval: 1000 }, async (req, res) => {
      try { const value = await handler(req); res.writeHead(200, { "Cache-Control": "no-store", "Content-Type": "application/json" }).end(JSON.stringify(value)); }
      catch { req.resume(); res.writeHead(403, { "Cache-Control": "no-store" }).end(); }
    });
    server.maxConnections = 8; server.requestTimeout = 5000; server.headersTimeout = 5000; server.timeout = 5000;
    await new Promise<void>((ok, fail) => server.once("error", fail).listen(path, ok));
    servers.push(server); pathsOwned.push(path); chmodSync(path, mode);
  }
  async function close() {
    for (const s of servers) { s.closeAllConnections(); await new Promise<void>(r => s.close(() => r())); }
    for (const path of pathsOwned) { try { unlinkSync(path); } catch (e) { if ((e as NodeJS.ErrnoException).code !== "ENOENT") throw e; } }
  }
  try {
    await listen(paths.control, "control.sock", 0o600, async req => {
      need(req.method === "POST" && req.url === "/control"); return state.command(strictJson(await bounded(req)));
    });
    await listen(paths.lease, "lease.sock", 0o660, async req => {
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
