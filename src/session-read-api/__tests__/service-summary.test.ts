import { expect, test } from "bun:test";
import { serviceSummaryFallback } from "../service-summary.ts";
import type { TenantRunner } from "../liveness.ts";

const neverRun: TenantRunner = async () => { throw new Error("unexpected SQL"); };

test("summary fallback default/nonexact flags do not read broken key custody or construct storage", async () => {
  for (const value of [undefined, "", "false", "1", "TRUE", " true", "true "])
    expect(await serviceSummaryFallback({ READ_API_SUMMARY_FALLBACK_ENABLED: value,
      LOCKER_PROVIDER: "unknown", SUMMARY_MASTER_KEYS_FILE: "/nonexistent/synthetic-file" }, neverRun)).toBeUndefined();
});

test("enabled fallback requires the same org-derived Locker layout as canonical reads", async () => {
  await expect(serviceSummaryFallback({ READ_API_SUMMARY_FALLBACK_ENABLED: "true" }, neverRun)).rejects.toThrow("LOCKER_BUCKET");
  for (const value of [undefined, "false", "TRUE", " true"])
    await expect(serviceSummaryFallback({ READ_API_SUMMARY_FALLBACK_ENABLED: "true", LOCKER_BUCKET: "fixture",
      PIPELINE_ORG_FROM_PREFIX: value }, neverRun)).rejects.toThrow("PIPELINE_ORG_FROM_PREFIX=true");
});

// Azure: the fallback reads Bob's encrypted object only through a pointer stamped with the configured physical
// namespace. Real service wiring (serviceSummaryFallback -> buildLockerStore -> native Azure store over the fake Blob
// server) and real AES-GCM objects; the tenant runner returns a synthetic pointer row.
import { FakeAzureBlob, FAKE_ENDPOINT } from "../../migration/__tests__/fake-azure-blob.ts";
import { createAzureBlobStore, manifestKey, type ObjectStore } from "../../../packages/object-store/src/index.ts";
import { masterKeyring, parseMasterKeys } from "../../shared/keyring.ts";
import { summaryObjectKey, writeSummaryObject } from "../../bob-costas/summary-objects.ts";
import { azureStorageNamespace } from "../../shared/storage-namespace.ts";
import { SUMMARY_POINTERS_NAMESPACED_SQL, SUMMARY_POINTERS_SQL, SummaryFallbackError } from "../summary-fallback.ts";

test("Azure: a stamped pointer of the configured namespace is served; NULL or another account's stamp is refused with zero Blob requests; S3 SQL unchanged", async () => {
  const fake = new FakeAzureBlob({ account: "fxacct", container: "sessions" });
  const KEY_HEX = "a".repeat(64);
  const loc = { prefix: "96bulls/org_1", workspaceId: "ws_1", machineId: "m1", harness: "codex", sessionId: "sess_1", startDate: "2026-11-01" };
  const env = {
    READ_API_SUMMARY_FALLBACK_ENABLED: "true", LOCKER_PROVIDER: "azure", LOCKER_BUCKET: fake.container, LOCKER_AZURE_ACCOUNT: fake.account,
    LOCKER_AZURE_ACCOUNT_KEY: fake.accountKey, LOCKER_ENDPOINT: FAKE_ENDPOINT, PIPELINE_KEY_PREFIX: "96bulls", PIPELINE_ORG_FROM_PREFIX: "true",
    SUMMARY_MASTER_KEYS: `k1:${KEY_HEX}`,
  };
  const writer = createAzureBlobStore({ account: fake.account, container: fake.container, endpoint: FAKE_ENDPOINT, auth: { kind: "sharedKey", accountKey: fake.accountKey }, fetch: fake.fetch }) as unknown as ObjectStore;
  const keyring = await masterKeyring(parseMasterKeys(`k1:${KEY_HEX}`));
  await writeSummaryObject({ store: writer, keyring, ids: { orgId: "org_1", workspaceId: "ws_1" }, key: String(summaryObjectKey(loc, "long")),
    record: { v: 1, kind: "long", revision: 4, status: "ready", summary: "azure summary", model: "fx-model", built_at: "2026-11-02T03:04:05.000Z",
      source_content_sha256: "c".repeat(64), trace_id: "01a188e1-ef86-7b16-938a-e91b6b78643b" }, current: { revision: 4, manifestSha256: "f".repeat(64) } });
  const here = azureStorageNamespace({ account: fake.account, container: fake.container, endpoint: FAKE_ENDPOINT }, "96bulls").storageNamespaceSha256;
  const other = azureStorageNamespace({ account: "fxother", container: fake.container, endpoint: "http://127.0.0.1:1/fxother" }, "96bulls").storageNamespaceSha256;
  const sql: string[] = [];
  const runWith = (stamp: string | null): TenantRunner => async (_o, _w, work) => work({
    async query<R>(text: string) {
      sql.push(text);
      return { rows: [{ org_id: "org_1", workspace_id: "ws_1", harness: "codex", session_id: "sess_1", logical_session_id: "sess_1", machine_id: "m1",
        storage_provider: "azure", bucket: fake.container, manifest_key: String(manifestKey(loc)), revision: "4", content_sha256: "c".repeat(64), storage_namespace_sha256: stamp }] as R[] };
    },
  } as never);
  const scope = { orgId: "org_1", workspaceId: "ws_1", source: "codex", sessionId: "sess_1" };
  const served = await (await serviceSummaryFallback(env, runWith(here), fake.fetch))!.read(scope, "long");
  expect(served).toMatchObject({ status: "ready", summary: "azure summary" });
  expect(sql.at(-1)).toBe(SUMMARY_POINTERS_NAMESPACED_SQL);
  for (const [stamp, why] of [[null, "pointer_namespace_unqualified"], [other, "pointer_namespace_mismatch"]] as const) {
    const before = fake.requests.length;
    const fallback = (await serviceSummaryFallback(env, runWith(stamp), fake.fetch))!;
    const error = await fallback.read(scope, "long").then(() => null, (e) => e);
    expect(error).toBeInstanceOf(SummaryFallbackError);
    expect((error as SummaryFallbackError).reason).toBe(why);
    expect(fake.requests.length).toBe(before);
  }
  expect(SUMMARY_POINTERS_SQL).not.toContain("storage_namespace_sha256");
  expect(SUMMARY_POINTERS_NAMESPACED_SQL).toBe(SUMMARY_POINTERS_SQL.replace("content_sha256\n", "content_sha256, p.storage_namespace_sha256\n"));
});
