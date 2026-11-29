import { request } from "node:http";
import { isAbsolute } from "node:path";

export interface AzureSasSocketOptions {
  socketPath: string;
  now?: () => number;
  timeoutMs?: number;
  maxBodyBytes?: number;
}

export const AZURE_SAS_SOCKET_ERROR = "credentials_unavailable";
const unavailable = () => Object.assign(new Error(AZURE_SAS_SOCKET_ERROR), {
  code: AZURE_SAS_SOCKET_ERROR, retryable: true,
});

// Support the UTC timestamp form issued by Azure, without Date.parse's calendar
// normalization or implementation-dependent date formats.
function timestamp(value: unknown): number {
  if (typeof value !== "string" || !/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,3})?Z$/.test(value)) throw unavailable();
  const time = Date.parse(value);
  const canonical = value.replace(/(?:\.(\d{1,3}))?Z$/, (_, fraction: string | undefined) => `.${(fraction ?? "").padEnd(3, "0")}Z`);
  if (!Number.isFinite(time) || new Date(time).toISOString() !== canonical) throw unavailable();
  return time;
}

function lease(body: Buffer, now: number): { sas: string; expiresAt: Date } {
  const value: unknown = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(body));
  if (!value || typeof value !== "object" || Array.isArray(value)) throw unavailable();
  const record = value as Record<string, unknown>;
  if (Object.keys(record).sort().join(",") !== "expiresAt,sas" || typeof record.sas !== "string"
    || !record.sas || record.sas.length > 8192 || record.sas.startsWith("?")
    || !/^[A-Za-z0-9._~!$'()*+,;=:@%/&-]+$/.test(record.sas)) throw unavailable();
  const fields = new Map<string, string>();
  for (const part of record.sas.split("&")) {
    const separator = part.indexOf("=");
    if (separator < 1) throw unavailable();
    // Validate escapes before URLSearchParams, whose decoder tolerates bad '%'.
    decodeURIComponent(part);
    const pairs = [...new URLSearchParams(part)];
    if (pairs.length !== 1) throw unavailable();
    const [key, field] = pairs[0]!;
    if (!/^[a-z][a-z0-9]*$/.test(key) || !field || /[\x00-\x20\x7f]/.test(field) || fields.has(key)) throw unavailable();
    fields.set(key, field);
  }
  if (!fields.get("sig") || !fields.get("se")) throw unavailable();
  const expiry = timestamp(record.expiresAt);
  if (!Number.isFinite(now) || expiry <= now || timestamp(fields.get("se")) !== expiry) throw unavailable();
  return { sas: record.sas, expiresAt: new Date(expiry) };
}

/** Fetch one lease per invocation. The object-store adapter owns token caching.
 * Only the fixed local UDS HTTP route is used; errors never retain socket paths,
 * response bodies, tokens or underlying exception causes.
 */
export function azureSasSocketToken(options: AzureSasSocketOptions): () => Promise<{ sas: string; expiresAt: Date }> {
  const { socketPath, now = Date.now, timeoutMs = 2000, maxBodyBytes = 16384 } = options;
  return async () => {
    try {
      if (typeof socketPath !== "string" || !isAbsolute(socketPath) || socketPath.includes("\0")
        || !Number.isSafeInteger(timeoutMs) || timeoutMs < 1 || timeoutMs > 30000
        || !Number.isSafeInteger(maxBodyBytes) || maxBodyBytes < 1 || maxBodyBytes > 1048576) throw unavailable();
      const body = await new Promise<Buffer>((resolve, reject) => {
        let settled = false;
        const chunks: Buffer[] = [];
        let size = 0;
        const finish = (value?: Buffer) => {
          if (settled) return;
          settled = true;
          clearTimeout(timer);
          req.destroy();
          if (value === undefined) reject(unavailable()); else resolve(value);
        };
        const req = request({ socketPath, path: "/lease", method: "GET", agent: false,
          headers: { accept: "application/json", connection: "close" } }, res => {
          if (res.statusCode !== 200) { res.destroy(); finish(); return; }
          res.on("data", (chunk: Buffer) => {
            size += chunk.length;
            if (size > maxBodyBytes) { res.destroy(); finish(); } else chunks.push(chunk);
          });
          res.on("end", () => finish(Buffer.concat(chunks, size)));
          res.on("error", () => finish());
          res.on("aborted", () => finish());
        });
        const timer = setTimeout(() => finish(), timeoutMs);
        req.on("error", () => finish());
        req.end();
      });
      return lease(body, now());
    } catch {
      throw unavailable();
    }
  };
}
