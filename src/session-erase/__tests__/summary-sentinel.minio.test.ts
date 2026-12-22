/**
 * Summary sentinels on the disposable, loopback-only versioned MinIO fixture (FRONTIER_TEST_S3_*, as pg-proof).
 * Never a production store. Proves on a real S3 implementation: conditional single-part PutObject is honoured
 * (If-None-Match: * and If-Match), the sentinel's ETag is the MD5 of its nonce body, a request already sent with the
 * exact prior MD5 ETag gets 412 after the fence, all other versions and markers are gone, neighbours survive.
 */
import { describe, expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { signRequest } from "../../../packages/object-store/src/sigv4.ts";
import { encodeKeyPath } from "../../../packages/object-store/src/crypto.ts";
import { createS3Eraser } from "../../migration/neon-s3-erasure/eraser.ts";
import { eraseDiscoveredSessionBytes } from "../selfhost-eraser.ts";
import { s3SentinelPreflight } from "../selfhost-runtime.ts";
import { summarySentinelKeys } from "../summary-sentinel.ts";

const endpoint = process.env.FRONTIER_TEST_S3_ENDPOINT;
const bucket = process.env.FRONTIER_TEST_S3_BUCKET;
const accessKeyId = process.env.FRONTIER_TEST_S3_ACCESS_KEY;
const secretAccessKey = process.env.FRONTIER_TEST_S3_SECRET_KEY;
const enabled = !!(endpoint && bucket && accessKeyId && secretAccessKey);
if (endpoint) {
  const u = new URL(endpoint);
  if (u.protocol !== "http:" || !["127.0.0.1", "localhost", "[::1]"].includes(u.hostname)
    || u.username || u.password || u.pathname !== "/" || u.search || u.hash) throw Error("owned_loopback_fixture_required");
}

describe.skipIf(!enabled)("summary sentinels on versioned MinIO", () => {
  test("fenced dirs keep only nonce sentinels; a fixed If-Match on the prior MD5 ETag and a create-only both get 412", async () => {
    const root = `sentinelproof${crypto.randomUUID().replaceAll("-", "")}`;
    const credentials = { accessKeyId: accessKeyId!, secretAccessKey: secretAccessKey! };
    const config = { endpoint: endpoint!, bucket: bucket!, region: "us-east-1", credentials };
    const key = { orgId: "org", workspaceId: "ws", source: "claude", sessionId: "abc" };
    const dir = `${root}/org/v1/ws=ws/m=m1/h=claude/d=2026/12/01/s=abc/`;
    const dir2 = `${root}/org/v1/ws=ws/m=m2/h=claude/d=2026/12/02/s=abc/`;
    const short = `${dir}summary/short.json.enc`, long = `${dir}summary/long.json.enc`;
    const neighbour = `${root}/org/v1/ws=ws/m=m1/h=claude/d=2026/12/01/s=abcd/summary/short.json.enc`;
    const s3 = async (method: string, suffix: string, body = "", extra: Record<string, string> = {}) => {
      const url = new URL(`${endpoint}/${bucket}/${suffix.startsWith("?") ? suffix : encodeKeyPath(suffix)}`);
      const headers = new Headers(extra);
      await signRequest({ method, url, headers, payloadSha256: createHash("sha256").update(body).digest("hex"), region: config.region, credentials });
      return fetch(url, { method, headers, ...(body ? { body } : {}), signal: AbortSignal.timeout(10_000) });
    };
    const eraser = createS3Eraser({ ...config });
    const locks = { summaryLocks: async <T>(_keys: readonly string[], work: () => Promise<T>) => work(), store: eraser,
      preflight: s3SentinelPreflight(eraser, root, false, "global") };
    // Legacy-shaped writes: single-part PutObject, plain MD5 ETags; a manifest and raw in two dirs, and a marker.
    for (const k of [`${dir}manifest.json`, `${dir2}manifest.json`, `${dir}raw/0000000001-0-abcd1234.ndjson.zst`, neighbour])
      expect((await s3("PUT", k, "synthetic")).ok).toBe(true);
    expect((await s3("PUT", short, "old-ciphertext-1")).ok).toBe(true);
    const prior = await s3("PUT", short, "old-ciphertext-2");
    expect(prior.ok).toBe(true);
    const priorTag = prior.headers.get("etag")!;
    expect(priorTag.replace(/"/g, "")).toBe(createHash("md5").update("old-ciphertext-2").digest("hex"));
    // MinIO honours conditional single-part PUT both ways.
    expect((await s3("PUT", short, "x", { "if-none-match": "*" })).status).toBe(412);
    expect((await s3("PUT", short, "x", { "if-match": '"00000000000000000000000000000000"' })).status).toBe(412);
    expect((await s3("DELETE", long)).ok).toBe(true); // a delete marker only

    const result = await eraseDiscoveredSessionBytes(eraser, key, { keyRoot: root, bucket: bucket!, log: () => {}, summarySentinels: locks });
    expect(result).toMatchObject({ verified: true, summarySentinels: 4, unsettledSentinelDirs: 0 });

    // Only the two sentinels remain in each dir, each a single current version whose ETag is the MD5 of its body.
    for (const d of [dir, dir2]) {
      const xml = await (await s3("GET", `?versions&prefix=${encodeURIComponent(d)}`)).text();
      const keys = [...xml.matchAll(/<Key>([^<]+)<\/Key>/g)].map((m) => m[1]!).sort();
      expect(keys).toEqual(summarySentinelKeys(d));
      expect(xml).not.toContain("<DeleteMarker>");
      for (const k of summarySentinelKeys(d)) {
        const got = await s3("GET", k);
        expect(got.status).toBe(200);
        const body = await got.text();
        expect(body).toMatch(/^\{"erased":1,"n":"[0-9a-f]{32}"\}$/);
        expect(got.headers.get("etag")!.replace(/"/g, "")).toBe(createHash("md5").update(body).digest("hex"));
        expect(got.headers.get("x-amz-meta-summary-erased")).toBe("v1");
      }
    }
    // Requests already sent with a fixed condition: the exact prior MD5 ETag, and create-only.
    expect((await s3("PUT", short, "late", { "if-match": priorTag })).status).toBe(412);
    expect((await s3("PUT", long, "late", { "if-none-match": "*" })).status).toBe(412);
    expect((await s3("GET", neighbour)).status).toBe(200);

    // Cleanup of the fixture prefix (sentinels included), by version id.
    const all = await (await s3("GET", `?versions&prefix=${encodeURIComponent(`${root}/`)}`)).text();
    for (const m of all.matchAll(/<(?:Version|DeleteMarker)>[\s\S]*?<Key>([^<]+)<\/Key>[\s\S]*?<VersionId>([^<]+)<\/VersionId>[\s\S]*?<\/(?:Version|DeleteMarker)>/g))
      expect((await eraser.deleteVersion(m[1]!, m[2]!).then(() => true, () => false))).toBe(true);
  });
});
