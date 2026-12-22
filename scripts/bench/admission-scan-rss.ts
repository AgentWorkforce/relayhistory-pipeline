// Offline, synthetic. Run in a fresh process with bun scripts/bench/admission-scan-rss.ts.
// Use the real S3 list parser but hold all four reads to measure the scan in isolation.
import { createS3Store } from "../../src/shared/vendor.ts";
import { selfhostAdmissionConsumer } from "../../src/session-ingest/selfhost-admission.ts";
import { MemoryLedger } from "../../src/session-ingest/__tests__/support.ts";

declare const Bun: { sleep(ms: number): Promise<void>; gc(force: boolean): void };

const pages = 300, pageSize = 1_000, pending = 50;
const prefix = "96bulls/.admission-inbox/" + "a".repeat(36) + "/v1/ws=" + "b".repeat(36) + "/m=srv_" + "c".repeat(64) + "/r=";
let release!: () => void;
const blocked = new Promise<void>(resolve => { release = resolve; });
const fetcher = async (input: Parameters<typeof fetch>[0]) => {
  const url = new URL(input instanceof Request ? input.url : input);
  if (!url.searchParams.has("list-type")) {
    await blocked;
    return new Response(null, { status: 404 });
  }
  if (!url.searchParams.get("prefix")?.includes(".admission-inbox/")) return new Response("<ListBucketResult/>");
  const page = Number(url.searchParams.get("continuation-token") ?? 0);
  const items = Array.from({ length: pageSize }, (_, i) => {
    const id = (page * pageSize + i).toString(16).padStart(64, "0");
    return `<Contents><Key>${prefix}${id}/a=001798728460000-1234567890abcdef.ndjson.zst</Key>` +
      `<LastModified>2026-01-01T00:00:00.000Z</LastModified><ETag>&quot;${"d".repeat(32)}&quot;</ETag>` +
      `<Size>${i < pending ? 1000 : 85}</Size><StorageClass>STANDARD</StorageClass></Contents>`;
  }).join("");
  const next = page + 1 < pages ? `<IsTruncated>true</IsTruncated><NextContinuationToken>${page + 1}</NextContinuationToken>` : "";
  return new Response(`<ListBucketResult>${items}${next}</ListBucketResult>`);
};
const store = createS3Store({
  bucket: "synthetic", region: "us-west-2", endpoint: "https://store.invalid",
  credentials: { accessKeyId: "test", secretAccessKey: "test" }, fetch: fetcher as typeof fetch,
});
const quiet = () => {};
const consumer = selfhostAdmissionConsumer({
  mode: "on", concurrency: 4, scanIntervalMs: 15_000, maxAttempts: 20, log: { info: quiet, warn: quiet, error: quiet },
  deliver: { ledger: new MemoryLedger(), acceptanceMode: "canonical", target: { store, keyRoot: "96bulls" } },
});
try {
  for (let pass = 1; pass <= 3; pass++) {
    await consumer.scan();
    const { backlog, inFlight, healthy } = consumer.status();
    if (!healthy || backlog !== pages * pending || inFlight !== 4) throw new Error("incomplete scan");
    await Bun.sleep(10);
    Bun.gc(true);
    const { rss, external } = process.memoryUsage();
    console.log({ pass, backlog, inFlight, rssMiB: Math.round(rss / 2 ** 20), externalMiB: Math.round(external / 2 ** 20) });
  }
} finally {
  release();
  await consumer.stop();
}
