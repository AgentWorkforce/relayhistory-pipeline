import { openSync, fstatSync, readSync, closeSync, constants } from "node:fs";
import { pathToFileURL } from "node:url";
import { azureCliStorageToken, issueNativeAzureSas, nativeIssuerPolicy } from "../src/azure-sas-receiver/native-issuer.ts";

export async function main(args: string[]): Promise<void> {
  if (args.length !== 4 || args[0] !== "--policy" || args[2] !== "--az") throw new Error("refused");
  const fd = openSync(args[1]!, constants.O_RDONLY | constants.O_NOFOLLOW);
  let policy: unknown;
  try {
    const stat = fstatSync(fd);
    if (!stat.isFile() || stat.size > 65536 || stat.size === 0) throw new Error("refused");
    const bytes = Buffer.alloc(65537);
    let total = 0, count: number;
    while ((count = readSync(fd, bytes, total, bytes.length - total, null)) > 0) {
      total += count;
      if (total > 65536) throw new Error("refused");
    }
    policy = nativeIssuerPolicy(JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes.subarray(0, total))));
  } finally { closeSync(fd); }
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
