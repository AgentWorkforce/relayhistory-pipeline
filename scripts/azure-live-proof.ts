/**
 * Live Azure Blob proof (operator tool; disposable test accounts only). Exercises the REAL production paths against a
 * real storage account with the credential this process actually has, and prints one JSON summary with no secret:
 *
 *   credential    resolveAzureCredential (DefaultAzureCredential chain): which source was picked
 *   self-check    azureStorageSelfCheck read-write (write, read back, list, delete) + version purge outcome
 *   presign       presignGet: a user delegation SAS (Entra) or service SAS (Shared Key), fetched with no other auth
 *   versioning    probeBlobVersioning: put, inventory, strict version erase (needs deleteBlobVersion) -> "Enabled"
 *   erase         two versions of one key, purged by the strict eraser, verified gone
 *
 * Inputs (env): LIVE_ACCOUNT, LIVE_CONTAINER, optional LIVE_ENDPOINT, LIVE_AUTH (default | workload-identity |
 * managed-identity | shared-key), LIVE_KEY (shared-key only; never printed), LIVE_ROOT (key root, default live).
 * Workload identity: the AZURE_* variables the AKS webhook projects.
 */
import { AZURE_API_VERSION, azureAuthorizeRequest, createAzureBlobStore } from "../packages/object-store/src/azure.ts";
import type { ObjectStore } from "../packages/object-store/src/index.ts";
import { resolveAzureCredential } from "../src/shared/azure-credential.ts";
import { azureStorageSelfCheck } from "../src/shared/azure-self-check.ts";
import { probeBlobVersioning, purgeAzureBlobVersions } from "../src/session-analysis/blob-versioning.ts";

const env = process.env;
const account = env.LIVE_ACCOUNT ?? "", container = env.LIVE_CONTAINER ?? "sessions", root = env.LIVE_ROOT ?? "live";
const endpoint = env.LIVE_ENDPOINT?.trim() || undefined;
const key = env.LIVE_KEY;
const summary: Record<string, unknown> = { account, container, endpoint: endpoint ?? `https://${account}.blob.core.windows.net` };
const secretFree = (s: string) => (key ? s.split(key).join("<key>") : s).replace(/(sig|se|skoid|sktid)=[^&\s"]+/g, "$1=<redacted>").slice(0, 600);
const failure = (e: unknown) => ({ ok: false, code: (e as { code?: string })?.code ?? (e as Error)?.name, message: secretFree(String((e as Error)?.message ?? e)) });

async function step(name: string, run: () => Promise<Record<string, unknown> | void>) {
  const t = Date.now();
  try { const out = await run(); summary[name] = { ok: true, ms: Date.now() - t, ...(out ?? {}) }; }
  catch (e) { summary[name] = { ...failure(e), ms: Date.now() - t }; }
}

const credential = (() => {
  try { return resolveAzureCredential({ mode: env.LIVE_AUTH, env, ...(key ? { accountKey: () => key } : {}) }); }
  catch (e) { summary.credential = failure(e); return undefined; }
})();
if (credential) {
  summary.credential = { ok: true, source: credential.source, auth: credential.auth.kind };
  const auth = credential.auth;
  const base = { account, container, ...(endpoint ? { endpoint } : {}) };
  const store = createAzureBlobStore({ ...base, auth, versionIds: true }) as unknown as ObjectStore;
  const run = `${Date.now().toString(36)}`;

  await step("selfCheck", async () => {
    let purge: Record<string, unknown> = { attempted: false };
    await azureStorageSelfCheck({
      store, ...base, source: credential.source, keyRoot: root, service: `live-${run}`, access: "read-write", env, report: (l) => { purge.report = secretFree(l); },
      purge: async (k, prefix) => {
        purge = { attempted: true };
        try { await purgeAzureBlobVersions({ ...base, auth }, prefix, k); purge.ok = true; }
        catch (e) { purge = { attempted: true, ...failure(e) }; throw e; }
      },
    });
    return { purge };
  });

  await step("presign", async () => {
    const k = `${root}/presign/${run}.txt`, body = `presign ${run}`;
    await store.put(k as never, new TextEncoder().encode(body));
    const url = await store.presignGet(k as never, 300);
    const res = await fetch(url);
    const text = await res.text();
    const kind = url.searchParams.has("skoid") ? "user-delegation" : "service";
    // A tampered signature must be refused by Azure.
    const bad = new URL(url); bad.searchParams.set("sig", "AAAA" + (url.searchParams.get("sig") ?? "").slice(4));
    const badStatus = (await fetch(bad)).status;
    await purgeAzureBlobVersions({ ...base, auth }, `${root}/presign/`, k).catch(() => {});
    if (res.status !== 200 || text !== body) throw Object.assign(new Error(`presigned GET returned ${res.status}`), { code: "presign_failed" });
    return { sasKind: kind, status: res.status, tamperedStatus: badStatus };
  });

  await step("versioning", async () => {
    const verdict = await probeBlobVersioning({ ...base, auth, prefix: `${root}/.runner-probe/live-${run}/` });
    if (verdict !== "Enabled") throw Object.assign(new Error(`versioning probe verdict ${verdict}`), { code: `verdict_${verdict}` });
    return { verdict };
  });

  await step("erase", async () => {
    const prefix = `${root}/erase/${run}/`, k = `${prefix}object.txt`;
    await store.put(k as never, new TextEncoder().encode("v1"));
    await store.put(k as never, new TextEncoder().encode("v2"));
    await purgeAzureBlobVersions({ ...base, auth }, prefix, k);
    const left = await store.list(prefix.replace(/\/$/, "") as never);
    if (left.items.length) throw Object.assign(new Error("objects remain after erase"), { code: "erase_incomplete" });
    return { versionsWritten: 2, remaining: 0 };
  });

  // Raw REST diagnostics (no wrapper): Azure's own status and error code for listing versions and for deleting one
  // exact version, so a refusal is attributed to the right RBAC data action.
  await step("diag", async () => {
    const baseUrl = (endpoint ?? `https://${account}.blob.core.windows.net`).replace(/\/+$/, "");
    const call = async (method: string, path: string, query: Record<string, string>, body?: string) => {
      const u = new URL(`${baseUrl}/${container}${path}`);
      for (const [k, v] of Object.entries(query)) u.searchParams.set(k, v);
      const h = new Headers({ "x-ms-version": AZURE_API_VERSION, "x-ms-date": new Date().toUTCString() });
      if (body !== undefined) h.set("x-ms-blob-type", "BlockBlob");
      await azureAuthorizeRequest(account, auth, method, u, h, body ? new TextEncoder().encode(body).length : 0);
      const r = await fetch(u, { method, headers: h, ...(body !== undefined ? { body } : {}) });
      const text = await r.text();
      return { status: r.status, code: r.headers.get("x-ms-error-code") ?? /<Code>([^<]+)<\/Code>/.exec(text)?.[1] ?? null, version: r.headers.get("x-ms-version-id"), text };
    };
    const k = `/${root}/diag/${run}.txt`;
    const put1 = await call("PUT", k, {}, "one"), put2 = await call("PUT", k, {}, "two");
    const list = await call("GET", "", { restype: "container", comp: "list", include: "versions", prefix: `${root}/diag/` });
    const delVersion = put1.version ? await call("DELETE", k, { versionid: put1.version }) : { status: 0, code: "no_version_id" };
    const delBase = await call("DELETE", k, {});
    return {
      put: [put1.status, put2.status], listVersions: { status: list.status, code: list.code },
      deleteExactVersion: { status: delVersion.status, code: delVersion.code },
      deleteCurrent: { status: delBase.status, code: delBase.code },
    };
  });
}
console.log(JSON.stringify(summary, null, 1));
