/**
 * Azure Blob startup self-check (azure-self-check.ts) over the real Azure store adapter and an in-memory fake Blob
 * endpoint (offline). Each failure must read as one plain-English sentence naming cause and fix, never a secret.
 */
import { describe, expect, test } from "bun:test";
import { createAzureBlobStore } from "../../../packages/object-store/src/azure.ts";
import type { ObjectStore } from "../../../packages/object-store/src/index.ts";
import { azureStorageSelfCheck, AzureSelfCheckError, selfCheckRefusalKind, versionEraseRefusedSentence, ROLE_VERSION_ERASE } from "../azure-self-check.ts";
import { assertLockerAzureReady } from "../locker.ts";

type Fault = { op: "PUT" | "GET" | "LIST" | "DELETE"; status: number; code?: string } | { op: "PUT"; network: true };

function fakeBlob(fault?: Fault) {
  const objects = new Map<string, Uint8Array>();
  const ops: string[] = [];
  const fetcher = (async (input: Parameters<typeof fetch>[0], init: RequestInit = {}) => {
    const u = new URL(String(input instanceof Request ? input.url : input));
    const method = (init.method ?? "GET").toUpperCase();
    const op = method === "GET" && u.searchParams.get("comp") === "list" ? "LIST" : method;
    ops.push(op);
    if (fault && fault.op === op) {
      if ("network" in fault) throw new TypeError("getaddrinfo ENOTFOUND acct.blob.core.windows.net");
      const xml = fault.code ? `<?xml version="1.0" encoding="utf-8"?><Error><Code>${fault.code}</Code><Message>m</Message></Error>` : "";
      return new Response(xml, { status: fault.status, headers: fault.code ? { "x-ms-error-code": fault.code } : {} });
    }
    const key = decodeURIComponent(u.pathname.replace(/^\/sessions\//, ""));
    if (op === "PUT") { objects.set(key, new Uint8Array(await new Response(init.body as BodyInit).arrayBuffer())); return new Response(null, { status: 201, headers: { etag: '"e1"' } }); }
    if (op === "GET") { const b = objects.get(key); return b ? new Response(b, { status: 200, headers: { etag: '"e1"', "content-length": String(b.length) } }) : new Response(null, { status: 404 }); }
    if (op === "DELETE") { objects.delete(key); return new Response(null, { status: 202 }); }
    const prefix = u.searchParams.get("prefix") ?? "";
    const blobs = [...objects.keys()].filter((k) => k.startsWith(prefix)).map((k) => `<Blob><Name>${k}</Name><Properties><Content-Length>${objects.get(k)!.length}</Content-Length><Etag>"e1"</Etag><Last-Modified>${new Date(0).toUTCString()}</Last-Modified></Properties></Blob>`).join("");
    return new Response(`<?xml version="1.0" encoding="utf-8"?><EnumerationResults><Blobs>${blobs}</Blobs><NextMarker/></EnumerationResults>`, { status: 200 });
  }) as typeof fetch;
  const store = createAzureBlobStore({ account: "acct", container: "sessions", auth: { kind: "bearer", token: async () => ({ accessToken: "secret-token-value" }) }, fetch: fetcher }) as unknown as ObjectStore;
  return { store, objects, ops };
}

const args = (store: ObjectStore, over: Record<string, unknown> = {}) => ({
  store, account: "acct", container: "sessions", source: "workload-identity" as const, keyRoot: "96bulls", service: "consumer",
  access: "read-write" as const, env: {}, id: () => "probe-id", report: () => {}, ...over,
});
const failure = async (p: Promise<unknown>) => (await p.then(() => null, (e: AzureSelfCheckError) => e))!;

describe("azureStorageSelfCheck", () => {
  test("read-write: write, read back, list and delete succeed; the probe is removed", async () => {
    const f = fakeBlob();
    await azureStorageSelfCheck(args(f.store));
    expect(f.ops).toEqual(["PUT", "GET", "LIST", "DELETE"]);
    expect(f.objects.size).toBe(0);
  });

  test("Shared Key disabled: names the account, says to use workload identity and which role to grant", async () => {
    const e = await failure(azureStorageSelfCheck(args(fakeBlob({ op: "PUT", status: 403, code: "KeyBasedAuthenticationNotPermitted" }).store, { source: "shared-key" })));
    expect([e.code, e.step]).toEqual(["azure_shared_key_disabled", "write"]);
    expect(e.message).toContain('Shared Key access is disabled on storage account "acct"');
    expect(e.message).toContain("workload identity");
    expect(e.message).toContain("Storage Blob Data Contributor");
  });

  test("missing role on delete: plain English with the step and the exact role; the earlier steps still ran", async () => {
    const f = fakeBlob({ op: "DELETE", status: 403, code: "AuthorizationPermissionMismatch" });
    const e = await failure(azureStorageSelfCheck(args(f.store)));
    expect([e.code, e.step]).toEqual(["azure_permission_missing", "delete"]);
    expect(e.message).toBe('Azure Blob self-check failed (delete): the pod\'s workload identity is authenticated but not allowed to delete blobs in container "sessions" on storage account "acct". Assign the role "Storage Blob Data Contributor" to that identity on the container or the storage account.');
    expect(e.message).not.toContain("secret-token-value");
  });

  test("a failed read still deletes the probe and reports the read, not the cleanup", async () => {
    const f = fakeBlob({ op: "GET", status: 403, code: "AuthorizationPermissionMismatch" });
    const e = await failure(azureStorageSelfCheck(args(f.store)));
    expect([e.step, f.ops.at(-1), f.objects.size]).toEqual(["read", "DELETE", 0]);
  });

  test("wrong key, missing container, unreachable endpoint", async () => {
    expect((await failure(azureStorageSelfCheck(args(fakeBlob({ op: "PUT", status: 403, code: "AuthenticationFailed" }).store, { source: "shared-key" })))).message).toContain("The account key is wrong or was rotated");
    expect((await failure(azureStorageSelfCheck(args(fakeBlob({ op: "PUT", status: 404, code: "ContainerNotFound" }).store)))).code).toBe("azure_container_missing");
    const net = await failure(azureStorageSelfCheck(args(fakeBlob({ op: "PUT", network: true }).store, { endpoint: "https://acct.privatelink.blob.core.windows.net" })));
    expect([net.code, net.message.includes("privatelink.blob.core.windows.net")]).toEqual(["azure_unreachable", true]);
  });

  test("read-only (read API): list and a 404 read pass without writing; a missing reader role names Storage Blob Data Reader", async () => {
    const ok = fakeBlob();
    await azureStorageSelfCheck(args(ok.store, { access: "read-only", service: "read-api" }));
    expect(ok.ops).toEqual(["LIST", "GET"]);
    const e = await failure(azureStorageSelfCheck(args(fakeBlob({ op: "LIST", status: 403, code: "AuthorizationPermissionMismatch" }).store, { access: "read-only" })));
    expect(e.message).toContain('"Storage Blob Data Reader"');
  });

  test("AZURE_STORAGE_SELF_CHECK=off skips every request", async () => {
    const f = fakeBlob();
    await azureStorageSelfCheck(args(f.store, { env: { AZURE_STORAGE_SELF_CHECK: "off" } }));
    expect(f.ops).toEqual([]);
  });

  test("operations list-read (runner, erase): nothing written, the probe directory is the job's own, messages name the writer role", async () => {
    const ok = fakeBlob();
    await azureStorageSelfCheck(args(ok.store, { operations: "list-read", probePrefix: "96bulls/.runner-probe/session-erase/" }));
    expect(ok.ops).toEqual(["LIST", "GET"]);
    const e = await failure(azureStorageSelfCheck(args(fakeBlob({ op: "LIST", status: 403, code: "AuthorizationPermissionMismatch" }).store, { operations: "list-read" })));
    expect(e.message).toContain('"Storage Blob Data Contributor"');
    expect([selfCheckRefusalKind(e), selfCheckRefusalKind(await failure(azureStorageSelfCheck(args(fakeBlob({ op: "LIST", status: 404 }).store, { operations: "list-read" }))))])
      .toEqual(["auth_refused", "container_missing"]);
    expect(selfCheckRefusalKind(await failure(azureStorageSelfCheck(args(fakeBlob({ op: "PUT", network: true }).store))))).toBeUndefined();
  });

  test("purge runs after a successful delete only, and its failure never fails the check (version delete is beyond Contributor)", async () => {
    const purged: string[] = [];
    await azureStorageSelfCheck(args(fakeBlob().store, { purge: async (key: string, prefix: string) => { purged.push(`${prefix}|${key}`); throw new Error("403 deleteBlobVersion"); } }));
    expect(purged).toEqual(["96bulls/.self-check/consumer/|96bulls/.self-check/consumer/probe-id.txt"]);
    const none: string[] = [];
    await failure(azureStorageSelfCheck(args(fakeBlob({ op: "DELETE", status: 403, code: "AuthorizationPermissionMismatch" }).store, { purge: async (k: string) => { none.push(k); } })));
    expect(none).toEqual([]);
  });

  test("the failure sentence is reported (stderr by default) before the throw, and carries no secret", async () => {
    const lines: string[] = [];
    await failure(azureStorageSelfCheck(args(fakeBlob({ op: "PUT", status: 403, code: "KeyBasedAuthenticationNotPermitted" }).store, { report: (l: string) => lines.push(l) })));
    expect(lines).toHaveLength(1);
    expect(lines[0]).toStartWith("Azure Blob self-check failed (write): Shared Key access is disabled");
    expect(lines[0]).not.toContain("secret-token-value");
  });
});

describe("services that delete exact versions (runner, erase, publication GC)", () => {
  test("deletesVersions names Contributor + deleteBlobVersion/action or Data Owner; plain writers keep Contributor", async () => {
    const e = await failure(azureStorageSelfCheck(args(fakeBlob({ op: "LIST", status: 403, code: "AuthorizationPermissionMismatch" }).store, { operations: "list-read", deletesVersions: true })));
    expect(e.message).toContain(ROLE_VERSION_ERASE);
    expect(ROLE_VERSION_ERASE).toContain("Microsoft.Storage/storageAccounts/blobServices/containers/blobs/deleteBlobVersion/action");
    expect(ROLE_VERSION_ERASE).toContain("Storage Blob Data Owner");
    const plain = await failure(azureStorageSelfCheck(args(fakeBlob({ op: "PUT", status: 403, code: "AuthorizationPermissionMismatch" }).store)));
    expect(plain.message).toContain('"Storage Blob Data Contributor"');
    expect(plain.message).not.toContain("deleteBlobVersion");
  });
  test("the versioning-refused sentence names the account, container and the role", () => {
    const line = versionEraseRefusedSentence("acct", "sessions");
    expect(line).toContain('container "sessions" on storage account "acct"');
    expect(line).toContain("cannot delete exact blob versions");
    expect(line).toContain(ROLE_VERSION_ERASE);
  });
});

describe("review fixes: empty key root, retryable vs refusal", () => {
  test("list paging: the new probe on a continuation page passes; absent from every page still fails (bounded)", async () => {
    const f = fakeBlob();
    const st = f.store as any;
    const filler = Array.from({ length: 3 }, (_, i) => ({ key: `96bulls/.self-check/consumer/older-${i}.txt` }));
    const calls: Array<string | undefined> = [];
    // Two pages: page 1 holds only older probes and a cursor; the new key is on page 2.
    const twoPage = { put: (k: string, b: Uint8Array) => st.put(k, b), get: (k: string) => st.get(k), delete: (k: string) => st.delete(k),
      list: async (p: string, cursor?: string) => {
        calls.push(cursor);
        const real = await st.list(p);
        return cursor === undefined ? { items: filler, nextCursor: "page-2" } : { items: real.items };
      } } as never;
    await azureStorageSelfCheck(args(twoPage));
    expect(calls).toEqual([undefined, "page-2"]);
    expect(f.objects.size).toBe(0);
    // A listing that never contains the key, with an endless cursor: a list failure after a bounded number of pages.
    let pages = 0;
    const never = { put: (k: string, b: Uint8Array) => st.put(k, b), get: (k: string) => st.get(k), delete: (k: string) => st.delete(k),
      list: async () => { pages++; return { items: filler, nextCursor: `c${pages}` }; } } as never;
    const e = await failure(azureStorageSelfCheck(args(never)));
    expect([e.code, e.step]).toEqual(["azure_list_mismatch", "list"]);
    expect(pages).toBe(50);
  });
  test("an empty key root falls back to the default root (a key may not start with \".\"): the check passes", async () => {
    const f = fakeBlob(), keys: string[] = [];
    const st = f.store as any;
    const spy = { put: async (k: string, b: Uint8Array) => { keys.push(k); return st.put(k, b); }, get: (k: string) => st.get(k), list: (p: string) => st.list(p), delete: (k: string) => st.delete(k) } as never;
    await azureStorageSelfCheck(args(spy, { keyRoot: "" }));
    expect(keys).toEqual(["96bulls/.self-check/consumer/probe-id.txt"]);
    expect(f.objects.size).toBe(0);
  });
  test("a 5xx is azure_unavailable (retryable, never a refusal); an unclassified 4xx is a refusal; a retryable credential error is not", async () => {
    const e5 = await failure(azureStorageSelfCheck(args(fakeBlob({ op: "PUT", status: 503 }).store)));
    expect([e5.code, (e5 as { retryable?: boolean }).retryable, selfCheckRefusalKind(e5)]).toEqual(["azure_unavailable", true, undefined]);
    const e4 = await failure(azureStorageSelfCheck(args(fakeBlob({ op: "PUT", status: 400, code: "InvalidHeaderValue" }).store)));
    expect([e4.code, selfCheckRefusalKind(e4)]).toEqual(["azure_self_check_failed", "auth_refused"]);
    const cred = Object.assign(new Error("No Azure credential worked"), { name: "AzureCredentialError", code: "azure_managed_identity_unavailable", retryable: true });
    const ec = await failure(azureStorageSelfCheck(args(Object.assign(Object.create(fakeBlob().store), { put: async () => { throw cred; } }) as never)));
    expect([ec.step, selfCheckRefusalKind(ec)]).toEqual(["credential", undefined]);
    const fixed = Object.assign(new Error("Shared Key mode was selected but no account key is configured."), { name: "AzureCredentialError", code: "azure_account_key_missing" });
    const ef = await failure(azureStorageSelfCheck(args(Object.assign(Object.create(fakeBlob().store), { put: async () => { throw fixed; } }) as never)));
    expect(selfCheckRefusalKind(ef)).toBe("auth_refused");
  });
});

describe("Pipeline review: throttling and timeouts are retryable", () => {
  test("429 and 408 from storage are azure_unavailable (retryable), never a refusal for the runner or erase", async () => {
    for (const status of [429, 408]) {
      const e = await failure(azureStorageSelfCheck(args(fakeBlob({ op: "PUT", status, code: status === 429 ? "ServerBusy" : "OperationTimedOut" }).store)));
      expect([status, e.code, (e as { retryable?: boolean }).retryable, selfCheckRefusalKind(e)]).toEqual([status, "azure_unavailable", true, undefined]);
      expect(e.message).toContain(status === 429 ? "throttled" : "request timeout");
    }
  });
});

describe("assertLockerAzureReady (the Locker services: workers, ingest, read API)", () => {
  test("a non-azure Locker is a no-op; on azure it checks the Locker container at PIPELINE_KEY_PREFIX", async () => {
    const f = fakeBlob();
    await assertLockerAzureReady("bob-costas", "read-write", { LOCKER_PROVIDER: "s3" }, f.store);
    expect(f.ops).toEqual([]);
    const env = { LOCKER_PROVIDER: "azure", LOCKER_AZURE_ACCOUNT: "acct", LOCKER_BUCKET: "sessions", PIPELINE_KEY_PREFIX: "96bulls",
      LOCKER_AZURE_AUTH: "shared-key", LOCKER_AZURE_ACCOUNT_KEY: Buffer.from("k".repeat(32)).toString("base64") };
    await assertLockerAzureReady("session-read-api", "read-only", env, f.store);
    expect(f.ops).toEqual(["LIST", "GET"]);
  });
});
