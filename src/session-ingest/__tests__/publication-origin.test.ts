import { expect, test } from "bun:test";
import { rawChunkKey, uploadGenerationPrefix } from "../../../packages/object-store/src/index.ts";
import { azureStorageNamespace } from "../../shared/storage-namespace.ts";
import { azurePublicationOrigin, publicationStoreOrigin, s3PublicationOrigin } from "../publication-origin.ts";
import { publicationOriginRpcCaller, publicationRpc } from "../publication-rpc.ts";
import { collectPublicationObject, publicationGcLedger, type PublicationGcTicket } from "../publication-gc.ts";
import type { PublicationTarget, PublicationTicket } from "../publication-protocol.ts";

const GEN = "a".repeat(64);
const settings = { provider: "s3" as const, bucket: "same-container", region: "us-east-1", keyRoot: "96bulls" };
const target = (): PublicationTarget => ({ ...settings, generation: GEN, origin: s3PublicationOrigin(settings) });
const signal = new AbortController().signal;
const code = (f: () => unknown) => { try { f(); } catch (e) { return (e as { code?: string }).code; } return "none"; };

test("physical publication origins normalize AWS defaults and separate endpoints, providers and coordinates", () => {
  const implicit = s3PublicationOrigin(settings);
  expect(s3PublicationOrigin({ ...settings, endpoint: "https://s3.us-east-1.amazonaws.com/" }).sha256).toBe(implicit.sha256);
  expect(s3PublicationOrigin({ ...settings, endpoint: "HTTPS://S3.US-EAST-1.AMAZONAWS.COM:443" }).sha256).toBe(implicit.sha256);
  for (const patch of [{ endpoint: "https://other.example.test" }, { bucket: "other-container" }, { region: "us-west-2" }, { keyRoot: "other-root" }])
    expect(s3PublicationOrigin({ ...settings, ...patch }).sha256).not.toBe(implicit.sha256);
  expect(s3PublicationOrigin({ ...settings, provider: "gcs", endpoint: "https://s3.us-east-1.amazonaws.com" }).sha256).not.toBe(implicit.sha256);
  expect(Object.isFrozen(implicit)).toBe(true);
  expect(JSON.stringify(implicit)).not.toMatch(/credentials|secret|accountKey/);
  expect(code(() => s3PublicationOrigin({ ...settings, provider: "gcs" }))).toBe("publication_origin_invalid");
  for (const endpoint of ["https://user:password@example.test", "https://example.test?", "https://example.test#", "https://example.test/path", " https://example.test", "http://outside.example.test"])
    expect(code(() => s3PublicationOrigin({ ...settings, endpoint }))).toBe("publication_origin_invalid");
  expect(code(() => s3PublicationOrigin({ ...settings, endpoint: "http://minio.test.svc:9000" }))).toBe("publication_origin_invalid");
  expect(s3PublicationOrigin({ ...settings, endpoint: "http://minio.test.svc:9000" }, { allowInClusterHttp: true }).sha256).toMatch(/^[a-f0-9]{64}$/);
});

test("Azure publication origin reuses the independently configured account namespace", () => {
  const a = { account: "firstacct", container: "same-container" };
  const first = azurePublicationOrigin(a, "eastus2", "96bulls");
  expect(first.sha256).toBe(azureStorageNamespace(a, "96bulls").storageNamespaceSha256);
  expect(azurePublicationOrigin({ ...a, endpoint: "https://firstacct.blob.core.windows.net" }, "eastus2", "96bulls").sha256).toBe(first.sha256);
  expect(azurePublicationOrigin({ ...a, account: "secondacct" }, "eastus2", "96bulls").sha256).not.toBe(first.sha256);
});

test("serialized hashes and a capability from another configured target cannot qualify a caller", () => {
  const t = target();
  expect(publicationStoreOrigin(t)).toBe(t.origin);
  expect(code(() => publicationStoreOrigin({ ...t, origin: JSON.parse(JSON.stringify(t.origin)) }))).toBe("publication_origin_invalid");
  expect(code(() => publicationStoreOrigin({ ...t, origin: Object.freeze({ ...t.origin!, sha256: "d".repeat(64) }) }))).toBe("publication_origin_invalid");
  expect(code(() => publicationStoreOrigin({ ...t, origin: Object.freeze(Object.create(t.origin!)) }))).toBe("publication_origin_invalid");
  for (const patch of [{ provider: "gcs" as const }, { bucket: "another-container" }, { region: "us-west-2" }, { keyRoot: "other-root" }, { storageNamespaceSha256: "b".repeat(64) }])
    expect(code(() => publicationStoreOrigin({ ...t, ...patch }))).toBe("publication_origin_invalid");
  expect(publicationStoreOrigin({ ...settings, generation: GEN })).toBeUndefined();
});

test("origin RPC binds fixed configured arguments separately from JSON and never falls back", async () => {
  const t = target(), calls: { sql: string; args: unknown[] }[] = [];
  const db = { async queryBounded(sql: string, args: unknown[]) { calls.push({ sql, args }); return { rows: [{ result: { ok: true } }] }; } } as any;
  const call = publicationOriginRpcCaller(db, t);
  t.generation = "b".repeat(64);
  await call("claim", { stageToken: "fixture", generation: "forged", bucket: t.bucket, region: t.region, keyRoot: t.keyRoot }, signal);
  expect(calls[0]!.sql).toBe("SELECT sessions.ingest_publication_claim_origin($1::jsonb,$2,$3) AS result");
  expect(JSON.parse(calls[0]!.args[0] as string)).toEqual({ stageToken: "fixture", generation: GEN, bucket: t.bucket, region: t.region, keyRoot: t.keyRoot });
  expect(calls[0]!.args.slice(1)).toEqual(["s3", t.origin!.sha256]);
  await expect(call("untrusted" as never, {}, signal)).rejects.toMatchObject({ code: "publication_rpc_invalid" });
  expect(calls).toHaveLength(1);
  await expect(call("claim", { bucket: "other-container", region: t.region, keyRoot: t.keyRoot }, signal)).rejects.toMatchObject({ code: "publication_rpc_invalid" });
  let failures = 0;
  await expect(publicationOriginRpcCaller({ async queryBounded() { failures++; throw new Error("origin refusal"); } } as any, target())("claim", { bucket: t.bucket, region: t.region, keyRoot: t.keyRoot }, signal)).rejects.toThrow("origin refusal");
  expect(failures).toBe(1);
});

test("prepared images and object registration use origin RPCs without payload authority fields", async () => {
  const t = target(), calls: { sql: string; args: unknown[] }[] = [];
  const db = { async queryBounded(sql: string, args: unknown[]) { calls.push({ sql, args }); return { rows: [{ result: { prepared: true, registered: true } }] }; } } as any;
  const ticket = { schemaGeneration: GEN, attemptToken: "10000000-0000-4000-8000-000000000001", leaseToken: "20000000-0000-4000-8000-000000000002" } as PublicationTicket;
  const rpc = publicationRpc(db, t);
  await rpc.prepare(ticket, [], signal);
  await rpc.register(ticket, [], signal);
  expect(calls.map(c => c.sql)).toEqual([
    "SELECT sessions.ingest_publication_prepare_origin($1::jsonb,$2,$3) AS result",
    "SELECT sessions.ingest_publication_register_objects_origin($1::jsonb,$2,$3) AS result",
  ]);
  for (const c of calls) {
    expect(c.args.slice(1)).toEqual(["s3", t.origin!.sha256]);
    const p = JSON.parse(c.args[0] as string);
    expect(p).not.toHaveProperty("provider"); expect(p).not.toHaveProperty("originSha256");
  }
  calls.length = 0;
  await publicationRpc(db, { ...settings, generation: GEN }).prepare(ticket, [], signal);
  expect(calls[0]!.sql).toBe("SELECT sessions.ingest_publication_prepare($1::jsonb) AS result");
});

function gcTicket(t: PublicationTarget): PublicationGcTicket {
  const uploadGeneration = "10000000-0000-4000-8000-000000000001";
  return { key: String(rawChunkKey({ prefix: uploadGenerationPrefix("96bulls/fx-org", uploadGeneration), workspaceId: "fx-ws", machineId: "fx-machine", harness: "claude", sessionId: "fx-session", startDate: "2026-11-01" }, 0, 0, "abcdef12", "ndjson")),
    sha256: "c".repeat(64), bytes: 1, kind: "raw", uploadGeneration, leaseToken: "20000000-0000-4000-8000-000000000002", rowVersion: "1", schemaGeneration: GEN,
    bucket: t.bucket, region: t.region, keyRoot: t.keyRoot, provider: "s3", originSha256: t.origin!.sha256 };
}

test("GC verifies claimed origin and binds completion to the complete configured destination", async () => {
  const t = target(), ticket = gcTicket(t), calls: { sql: string; args: unknown[] }[] = [];
  const db = { async queryBounded(sql: string, args: unknown[]) { calls.push({ sql, args }); return { rows: [{ result: sql.includes("gc_claim_origin") ? { tickets: [ticket] } : { finished: true } }] }; } } as any;
  const ledger = publicationGcLedger(db, t);
  expect(await ledger.claim(1, signal)).toEqual([ticket]);
  expect(await ledger.finish(ticket, "barrier-version", signal)).toBe(true);
  expect(calls.map(c => c.sql)).toEqual([
    "SELECT sessions.ingest_publication_gc_claim_origin($1::jsonb,$2,$3) AS result",
    "SELECT sessions.ingest_publication_gc_finish_origin($1::jsonb,$2,$3) AS result",
  ]);
  expect(JSON.parse(calls[1]!.args[0] as string)).toMatchObject({ bucket: t.bucket, region: t.region, keyRoot: t.keyRoot, generation: GEN });
  expect(calls[1]!.args.slice(1)).toEqual(["s3", t.origin!.sha256]);
  for (const patch of [{ provider: "gcs" as const }, { originSha256: "d".repeat(64) }, { originSha256: undefined }]) {
    const wrong = { ...ticket, ...patch };
    await expect(publicationGcLedger({ async queryBounded() { return { rows: [{ result: { tickets: [wrong] } }] }; } } as any, t).claim(1, signal)).rejects.toMatchObject({ code: "publication_gc_invalid" });
  }
  expect(code(() => publicationGcLedger(db, { ...settings, generation: GEN }))).toBe("publication_gc_origin_required");
});

test("late caller target changes cannot bypass GC origin checks or mutate Blob storage", async () => {
  const t = target(), good = gcTicket(t), wrong = { ...good, provider: "gcs" as const, originSha256: "d".repeat(64) };
  const ledger = publicationGcLedger({ async queryBounded() { return { rows: [{ result: { tickets: [wrong] } }] }; } } as any, t);
  delete t.origin;
  await expect(ledger.claim(1, signal)).rejects.toMatchObject({ code: "publication_gc_invalid" });
  let mutations = 0;
  const store = new Proxy({}, { get: () => async () => { mutations++; throw new Error("unexpected Blob operation"); } }) as any;
  await expect(collectPublicationObject(good, { ledger, target: t, store, eraser: { async eraseObjectExcept() { mutations++; return { deleted: 0 }; } } }, signal)).rejects.toMatchObject({ code: "publication_gc_invalid" });
  expect(mutations).toBe(0);
});
