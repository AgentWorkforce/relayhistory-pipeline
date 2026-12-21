/** Uses the disposable, loopback-only versioned MinIO fixture in pg-proof. Never a production store. */
import { describe, expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { signRequest } from "../../../packages/object-store/src/sigv4.ts";
import { encodeKeyPath } from "../../../packages/object-store/src/crypto.ts";
import { createS3Eraser } from "../../migration/neon-s3-erasure/eraser.ts";
import { INBOX_MIN_BYTES } from "../../session-ingest/async-admission.ts";
import { eraseScopedStages } from "../scoped-stages.ts";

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

describe.skipIf(!enabled)("scoped staged payloads on versioned MinIO", () => {
  test("drains, then deletes only noncurrent payload versions in the erased workspace; ledger, journal and neighbours stay", async () => {
    const root = `stagesproof${crypto.randomUUID().replaceAll("-", "")}`;
    const credentials = { accessKeyId: accessKeyId!, secretAccessKey: secretAccessKey! };
    const s3 = async (method: string, suffix: string, body = "", query = "") => {
      const url = new URL(`${endpoint}/${bucket}/${suffix.startsWith("?") ? suffix : encodeKeyPath(suffix)}${query}`);
      const headers = new Headers();
      await signRequest({ method, url, headers, payloadSha256: createHash("sha256").update(body).digest("hex"), region: "us-east-1", credentials });
      return fetch(url, { method, headers, ...(body ? { body } : {}), signal: AbortSignal.timeout(10_000) });
    };
    const eraser = createS3Eraser({ endpoint: endpoint!, bucket: bucket!, region: "us-east-1", credentials, fetch: (async (url, init) => {
      const parsed = new URL(String(url));
      // The eraser's transport cannot read or write payload content, or issue marker-only deletes.
      expect((init?.method === "GET" && parsed.searchParams.has("versions"))
        || (init?.method === "DELETE" && parsed.searchParams.has("versionId"))).toBe(true);
      return fetch(url, init);
    }) as typeof fetch });
    const key = { orgId: "org", workspaceId: "ws" };
    const dir = (ws: string) => `${root}/.admission-inbox/org/v1/ws=${ws}/m=srv_${"1".repeat(32)}`;
    const attempt = (ws: string, n: number) => `${dir(ws)}/r=${"2".repeat(64)}/a=${String(n).padStart(15, "0")}-${"ab".repeat(8)}.ndjson.zst`;
    const upload = (n: number) => `${root}/.upload-inbox/org/v1/ws=ws/u=${"3".repeat(32)}/o=origin-1/b=${"4".repeat(32)}/d=${String(n).padStart(32, "5")}-w${n}.json.zst`;
    const payload = "x".repeat(INBOX_MIN_BYTES + 64), tombstone = "t".repeat(16);
    const consumed = attempt("ws", 1), queued = attempt("ws", 2), promoted = upload(1);
    const ledger = `${dir("ws")}/ledger/batches/o=${"6".repeat(32)}/b=${"7".repeat(32)}.json`;
    const journal = `${dir("ws")}/privacy-journal.json`;
    const neighbour = attempt("ws2", 1);
    const versions = async (k: string) => {
      const xml = await (await s3("GET", `?versions&prefix=${encodeURIComponent(k)}`)).text();
      return [...xml.matchAll(/<(Version|DeleteMarker)>[\s\S]*?<Key>([^<]*)<\/Key>/g)].filter(m => m[2] === k).length;
    };
    try {
      for (const [k, body] of [[consumed, payload], [consumed, tombstone], [promoted, payload], [ledger, "{}"], [ledger, "{\"v\":2}"],
        [journal, "{}"], [journal, "{\"v\":2}"], [neighbour, payload], [neighbour, tombstone], [queued, payload]] as const)
        expect((await s3("PUT", k, body)).ok).toBe(true);
      expect((await s3("DELETE", promoted)).ok).toBe(true);
      const authorize = async () => {};
      // A queued payload from before the fence keeps the step pending, and nothing is deleted.
      const fenceAtMs = Date.now() + 60_000;
      expect(await eraseScopedStages(eraser, key, { keyRoot: root, fenceAtMs, skewMs: 0, authorize })).toEqual({ state: "pending", pendingPayloads: 1 });
      expect(await versions(consumed)).toBe(2);
      // The consumer reaches it: tombstone frame over the payload.
      expect((await s3("PUT", queued, tombstone)).ok).toBe(true);
      const r = await eraseScopedStages(eraser, key, { keyRoot: root, fenceAtMs, skewMs: 0, now: () => Date.now() + 1_000, authorize });
      expect(r).toEqual({ state: "erased", verified: true, versionsDeleted: 3 });
      expect(await versions(consumed)).toBe(1);
      expect(await versions(queued)).toBe(1);
      expect(await versions(promoted)).toBe(1);          // the current delete marker only
      expect((await s3("GET", consumed)).status).toBe(200); // the current tombstone frame
      expect((await s3("GET", promoted)).status).toBe(404);
      expect(await versions(ledger)).toBe(2);
      expect(await versions(journal)).toBe(2);
      expect(await versions(neighbour)).toBe(2);
    } finally {
      // Fixture cleanup with the test's own owner credentials: every version under the run's root.
      const xml = await (await s3("GET", `?versions&prefix=${encodeURIComponent(`${root}/`)}`)).text();
      for (const m of xml.matchAll(/<(?:Version|DeleteMarker)>[\s\S]*?<Key>([^<]*)<\/Key>[\s\S]*?<VersionId>([^<]*)<\/VersionId>/g))
        await s3("DELETE", m[1]!.replace(/&amp;/g, "&"), "", `?versionId=${encodeURIComponent(m[2]!)}`).catch(() => undefined);
    }
  });
});
