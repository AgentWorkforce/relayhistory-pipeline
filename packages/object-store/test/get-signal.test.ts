/** getObject, head and list carry an abort signal into the request itself, so a request stalled before its headers can be aborted. */
import { describe, expect, it } from "vitest";
import { createAzureBlobStore } from "../src/azure.js";
import { createGcsStore, createS3Store } from "../src/index.js";
import { objectKey } from "../src/key.js";

/**
 * A fetch that never answers until its signal aborts (headers never arrive), recording the signal it got.
 * `entered` resolves when the store actually calls fetch (signing and URL building are async first), so the
 * test aborts only once the GET is in flight; a signal already aborted at entry rejects at once.
 */
function stalledFetch() {
  const seen: (AbortSignal | undefined)[] = [];
  let enter!: () => void;
  const entered = new Promise<void>((r) => { enter = r; });
  const f = ((_url: URL | string, init?: RequestInit) => {
    seen.push(init?.signal ?? undefined);
    enter();
    return new Promise<Response>((_, reject) => {
      const signal = init?.signal;
      if (signal?.aborted) { reject(signal.reason ?? new Error("aborted")); return; }
      signal?.addEventListener("abort", () => reject(signal.reason ?? new Error("aborted")), { once: true });
    });
  }) as typeof fetch;
  return { f, seen, entered };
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
      const { f, seen, entered } = stalledFetch();
      const ac = new AbortController();
      const get = make(f).getObject(objectKey("org/ws/m/manifest.json"), undefined, { signal: ac.signal });
      await entered;
      ac.abort(new Error("summary_read_deadline"));
      await expect(get).rejects.toBeDefined();
      expect(seen.at(-1)).toBe(ac.signal);
    });

    it(`${name}: a signal already aborted before the GET rejects it`, async () => {
      const { f } = stalledFetch();
      const ac = new AbortController();
      ac.abort(new Error("summary_read_deadline"));
      await expect(make(f).getObject(objectKey("org/ws/m/manifest.json"), undefined, { signal: ac.signal })).rejects.toBeDefined();
    });
  }
});

describe("head and list abort signal", () => {
  const calls = {
    head: (s: ReturnType<(typeof stores)["s3"]>, signal: AbortSignal) => s.head(objectKey("org/ws/m/manifest.json"), { signal }),
    list: (s: ReturnType<(typeof stores)["s3"]>, signal: AbortSignal) => s.list(objectKey("org/ws"), undefined, { signal }),
  };
  for (const [name, make] of Object.entries(stores)) {
    for (const [op, call] of Object.entries(calls)) {
      it(`${name} ${op}: the signal reaches fetch, and aborting rejects a request stalled before its headers`, async () => {
        const { f, seen, entered } = stalledFetch();
        const ac = new AbortController();
        const pending = call(make(f), ac.signal);
        await entered;
        ac.abort(new Error("export_read_deadline"));
        await expect(pending).rejects.toMatchObject({ code: "transient" });
        expect(seen.at(-1)).toBe(ac.signal);
      });

      it(`${name} ${op}: a signal already aborted before the request rejects it`, async () => {
        const { f } = stalledFetch();
        const ac = new AbortController();
        ac.abort(new Error("export_read_deadline"));
        await expect(call(make(f), ac.signal)).rejects.toBeDefined();
      });
    }
  }
});
