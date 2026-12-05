import { openSync, fstatSync, lstatSync, realpathSync, readSync, closeSync, constants } from "node:fs";
import { dirname, isAbsolute, resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { azureCliStorageToken, issueNativeAzureSas, nativeIssuerPolicy } from "../src/azure-sas-receiver/native-issuer.ts";

const refused = () => new Error("Azure SAS issuance unavailable");
/** OS metadata is supplied by fstat on the opened descriptor, never by policy JSON. */
export function assertPolicyFileMetadata(value: { regular: boolean; uid: number; mode: number; size: number }, issuerUid: number): void {
  if (!Number.isSafeInteger(issuerUid) || issuerUid < 0 || !value.regular
    || !Number.isSafeInteger(value.uid) || (value.uid !== 0 && value.uid !== issuerUid)
    || !Number.isSafeInteger(value.mode) || (value.mode & 0o022) !== 0
    || !Number.isSafeInteger(value.size) || value.size < 1 || value.size > 65536) throw refused();
}
export function assertPolicyPathIdentity(opened: { dev: bigint; ino: bigint }, current: { dev: bigint; ino: bigint }): void {
  if (opened.dev !== current.dev || opened.ino !== current.ino) throw refused();
}
function protectedAncestry(path: string, issuerUid: number): void {
  // A fixed wrapper pathname must not be redirectable through an untrusted
  // symlink or writable directory. Require the actual canonical absolute path.
  if (!isAbsolute(path) || resolve(path) !== path || realpathSync(path) !== path) throw refused();
  let child = lstatSync(path);
  for (let dir = dirname(path);; dir = dirname(dir)) {
    const parent = lstatSync(dir);
    if (!parent.isDirectory() || (parent.uid !== 0 && parent.uid !== issuerUid)) throw refused();
    if ((parent.mode & 0o022) !== 0) {
      // A trusted sticky ancestor prevents another UID from replacing the
      // next trusted-owner entry (e.g. a private test directory under /tmp).
      if (!(parent.mode & 0o1000) || (child.uid !== 0 && child.uid !== issuerUid)) throw refused();
    }
    if (dir === dirname(dir)) break;
    child = parent;
  }
}
export function readProtectedPolicy(path: string): ReturnType<typeof nativeIssuerPolicy> {
  // Nonblocking is important even before fstat: a mistakenly configured FIFO
  // must fail immediately rather than block waiting for a writer.
  let fd: number | undefined;
  try {
    fd = openSync(path, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
    const stat = fstatSync(fd);
    const uid = process.geteuid?.();
    assertPolicyFileMetadata({ regular: stat.isFile(), uid: stat.uid, mode: stat.mode, size: stat.size }, uid!);
    protectedAncestry(path, uid!);
    // The checked pathname must still name the descriptor whose data we read.
    assertPolicyPathIdentity(fstatSync(fd, { bigint: true }), lstatSync(path, { bigint: true }));
    const bytes = Buffer.alloc(65537);
    let total = 0, count: number;
    while ((count = readSync(fd, bytes, total, bytes.length - total, null)) > 0) {
      total += count;
      if (total > 65536) throw new Error("refused");
    }
    return nativeIssuerPolicy(JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes.subarray(0, total))));
  } catch { throw refused();
  } finally { if (fd !== undefined) closeSync(fd); }
}
export async function main(args: string[]): Promise<void> {
  if (args.length !== 4 || args[0] !== "--policy" || args[2] !== "--az") throw new Error("refused");
  const policy = readProtectedPolicy(args[1]!);
  const chunks: Buffer[] = [];
  let size = 0;
  const timer = setTimeout(() => process.stdin.destroy(new Error("refused")), 5000);
  try {
    for await (const chunk of process.stdin) {
      size += chunk.length;
      if (size > 16384) throw new Error("refused");
      chunks.push(Buffer.from(chunk));
    }
  } finally { clearTimeout(timer); }
  const input = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(Buffer.concat(chunks)));
  const result = await issueNativeAzureSas(input, policy, {
    getToken: (subscriptionId, timeoutMs) => azureCliStorageToken(args[3]!, subscriptionId, timeoutMs),
  });
  process.stdout.write(JSON.stringify(result) + "\n");
}
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main(process.argv.slice(2)).catch(() => {
    process.stderr.write("Azure SAS issuance unavailable\n");
    process.exitCode = 1;
  });
}
