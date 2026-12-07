/** getObject carries an abort signal into the GET itself, so a request stalled before its headers can be aborted. */
import { describe, expect, it } from "vitest";
import { createAzureBlobStore } from "../src/azure.js";
import { createGcsStore, createS3Store } from "../src/index.js";
import { objectKey } from "../src/key.js";

/** A fetch that never answers until its signal aborts (headers never arrive), recording the signal it got. */
function stalledFetch() {
  const seen: (AbortSignal | undefined)[] = [];
  const f = ((_url: URL | string, init?: RequestInit) => {
    seen.push(init?.signal ?? undefined);
    return new Promise<Response>((_, reject) => {
      init?.signal?.addEventListener("abort", () => reject(init.signal!.reason ?? new Error("aborted")), { once: true });
    });
  }) as typeof fetch;
  return { f, seen };
}

const stores = {
  s3: (f: typeof fetch) => createS3Store({ bucket: "b", region: "us-east-1", endpoint: "http://localhost:1", credentials: { accessKeyId: "k", secretAccessKey: "s" }, fetch: f }),
  gcs: (f: typeof fetch) => createGcsStore({ bucket: "b", baseUrl: "http://localhost:1", token: { accessToken: "t" }, fetch: f } as never),
  azure: (f: typeof fetch) => createAzureBlobStore({ account: "fxacct", container: "c", endpoint: "http://127.0.0.1:1/fxacct",
    auth: { kind: "sharedKey", accountKey: Buffer.from("k".repeat(32)).toString("base64") }, fetch: f }),
};

describe("getObject abort signal", () => {
  for (const [name, make] of Object.entries(stores)) {
    it(`${name}: the signal reaches fetch, and aborting rejects a GET stalled before its headers`, async () => {
      const { f, seen } = stalledFetch();
      const ac = new AbortController();
      const get = make(f).getObject(objectKey("org/ws/m/manifest.json"), undefined, { signal: ac.signal });
      await new Promise((r) => setTimeout(r, 5));
      ac.abort(new Error("summary_read_deadline"));
      await expect(get).rejects.toBeDefined();
      expect(seen.at(-1)).toBe(ac.signal);
    });
  }
});
