/**
 * Operator erase on the direct-to-S3 path, end to end: INGEST_LEDGER=s3, async admission, INGEST_S3_ERASE_FENCE=on and
 * SESSION_ERASE_STAGES=scoped on a worker-transition install (outcome erased_unverified). The real self-host ingest
 * runtime (selfhostIngestRuntime) with its async consumer, the real SQL erase ledger and write guard on PGlite (every
 * real migration), the real inbox lifecycle read (inbox-lifecycle.ts) against the disposable loopback versioned MinIO
 * fixture, whose lifecycle configuration this test sets and removes. Synthetic tenant and session ids only.
 */
import { initScrubEngine } from "@rhc/lib/scrub-engine/index.ts";
import { describe, expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { PGlite } from "@electric-sql/pglite";
import { btree_gin } from "@electric-sql/pglite/contrib/btree_gin";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import { readFileSync, readdirSync } from "node:fs";
import { join } from "node:path";
import { signRequest } from "../../../packages/object-store/src/sigv4.ts";
import { createS3Store, objectKey } from "../../shared/vendor.ts";
import { createS3Eraser } from "../../migration/neon-s3-erasure/eraser.ts";
import { applySupabaseSchema, REPO_ROOT } from "../../session-ingest/__tests__/pglite-schema.ts";
import { TENANT, batch, record } from "../../session-ingest/__tests__/support.ts";
import { SYNC_SCOPE, type IngestIdentity } from "../../session-ingest/app.ts";
import type { SqlRun } from "../../session-ingest/ledger-sql.ts";
import { fenceAuthorityKey } from "../../session-ingest/ledger-s3.ts";
import type { SelfhostAdmissionConsumer } from "../../session-ingest/selfhost-admission.ts";
import { selfhostIngestRuntime } from "../../session-ingest/selfhost-server.ts";
import { SESSION_ERASE_PREFIX } from "../../session-ingest/session-erase.ts";
import { sessionEraseWorker, sqlEraseLedger, sqlSessionWriteGuard } from "../runtime.ts";
import { inboxLifecycleState } from "../inbox-lifecycle.ts";
import { s3SentinelPreflight, stagedObjectsAbsent } from "../selfhost-runtime.ts";
import { assertNoExpiryUnderRoot, eraseDiscoveredSessionBytes, SessionEraseRefused, type SummarySentinelPort } from "../selfhost-eraser.ts";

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
const SECRET = "synthetic-erase-fixture-secret-0123456789";

interface Version { key: string; latest: boolean; marker: boolean; size: number }
/** Scans until the worker finds due work (at most ~15 s). */
async function scanUntilWork(w: { scan(): Promise<boolean> }): Promise<boolean> {
  for (let i = 0; i < 15; i++) { if (await w.scan()) return true; await Bun.sleep(1_000); }
  return false;
}

describe.skipIf(!enabled)("operator erase on the S3 ledger with async admission (scoped stages)", () => {
  test("no inbox lifecycle rule refuses the pass; with it, erased_unverified: target bytes gone, neighbour and ledger kept; re-upload refused", async () => {
    await initScrubEngine({ env: { SCRUB_ENGINE: "ts" } });
    const root = `stagesflow${crypto.randomUUID().replaceAll("-", "")}`;
    const credentials = { accessKeyId: accessKeyId!, secretAccessKey: secretAccessKey! };
    const storeConfig = { endpoint: endpoint!, bucket: bucket!, region: "us-east-1", credentials };
    const store = createS3Store(storeConfig);
    const eraser = createS3Eraser(storeConfig);
    const db = new PGlite({ extensions: { btree_gin, pg_trgm } });
    const lines: Record<string, unknown>[] = [];
    let consumer: SelfhostAdmissionConsumer | undefined;
    let runtime: ReturnType<typeof selfhostIngestRuntime> | undefined;
    let worker: ReturnType<typeof sessionEraseWorker> | undefined;

    const s3 = async (method: string, suffix: string, body = "") => {
      const url = new URL(`${endpoint}/${bucket}/${suffix}`);
      // PutBucketLifecycleConfiguration requires Content-MD5.
      const headers = new Headers(body ? { "content-md5": createHash("md5").update(body).digest("base64"), "content-type": "application/xml" } : {});
      await signRequest({ method, url, headers, payloadSha256: createHash("sha256").update(body).digest("hex"), region: "us-east-1", credentials });
      return fetch(url, { method, headers, ...(body ? { body } : {}), signal: AbortSignal.timeout(10_000) });
    };
    /** The operator's inbox lifecycle rule (docs/operator-session-erase-runtime.md), scoped to this run's key root. */
    const lifecycleRule = (prefix: string, id: string) => `<Rule><ID>${id}</ID><Filter><Prefix>${prefix}</Prefix></Filter><Status>Enabled</Status>`
      + "<NoncurrentVersionExpiration><NoncurrentDays>1</NoncurrentDays></NoncurrentVersionExpiration></Rule>";
    const lifecycleXml = `<LifecycleConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">${lifecycleRule(`${root}/.admission-inbox/`, "inbox")}`
      + `${lifecycleRule(`${root}/.upload-inbox/`, "upload-inbox")}</LifecycleConfiguration>`;
    /** The bucket's lifecycle configuration before this run (null: none), restored exactly in cleanup. */
    let lifecycleBefore: string | null | undefined;
    /** Every version and delete marker under a prefix (one page is plenty for this fixture). */
    const versions = async (prefix: string): Promise<Version[]> => {
      const xml = await (await s3("GET", `?versions&prefix=${encodeURIComponent(prefix)}&max-keys=1000`)).text();
      expect(xml).toContain("<IsTruncated>false</IsTruncated>");
      return [...xml.matchAll(/<(Version|DeleteMarker)>([\s\S]*?)<\/\1>/g)].map(m => ({
        key: /<Key>([^<]*)<\/Key>/.exec(m[2]!)![1]!.replace(/&amp;/g, "&"), latest: /<IsLatest>true<\/IsLatest>/.test(m[2]!),
        marker: m[1] === "DeleteMarker", size: Number(/<Size>(\d+)<\/Size>/.exec(m[2]!)?.[1] ?? 0),
      }));
    };
    const canonical = `${root}/${TENANT.orgId}/v1/ws=${TENANT.workspaceId}/`;
    const inbox = `${root}/.admission-inbox/${TENANT.orgId}/v1/ws=${TENANT.workspaceId}/`;
    const payloadShape = /\/r=[0-9a-f]{64}\/a=\d{15}-[0-9a-f]{16}\.ndjson\.zst$/;
    const sessionBytes = async (session: string) => (await versions(canonical)).filter(v => v.key.includes(`/s=${session}/`));
    /** After a worker-transition erase only the content-free summary sentinels stay, as current objects (selfhost-eraser.ts). */
    const onlySentinels = async (session: string) => {
      const left = await sessionBytes(session);
      expect(left.length).toBeGreaterThan(0);
      for (const v of left) expect([/\/summary\/(short|long)\.json\.enc$/.test(v.key), v.latest, v.marker]).toEqual([true, true, false]);
    };

    try {
      // Every real migration, the worker-transition install mode selected before the first erase.
      await applySupabaseSchema(db, { until: null });
      await db.exec("GRANT USAGE ON SCHEMA sessions TO search_consumer_runtime,bulls96_read_api");
      for (const f of readdirSync(join(REPO_ROOT, "src/hoopdb/migrations")).sort()) await db.exec(readFileSync(join(REPO_ROOT, "src/hoopdb/migrations", f), "utf8"));
      expect((await db.query<{ r: unknown }>("SELECT sessions.operator_erase_select_worker_transition_v1(true,$1,$2) r", ["b".repeat(64), "d".repeat(64)])).rows).toHaveLength(1);
      let chain: Promise<unknown> = Promise.resolve();
      const exclusive = <T>(work: () => Promise<T>): Promise<T> => { const next = chain.then(work); chain = next.catch(() => {}); return next; };
      const run: SqlRun = (text, params) => exclusive(async () => {
        await db.exec("SET ROLE bulls96_session_ingest");
        try { return await db.query(text, params as never) as any; } finally { await db.exec("RESET ROLE"); }
      });
      const identity = { bucket: bucket!, keyRoot: root, storeRef: "a".repeat(64) };
      const ledger = sqlEraseLedger(run, identity, { unverifiedOutcome: true, expectTransition: true });

      // The ingest edge: S3 ledger, async admission, S3 erase fence, the SQL erase service and write guard.
      await store.put(objectKey(fenceAuthorityKey(root)), new TextEncoder().encode(JSON.stringify({ v: 1, fenceBackfill: "complete", revisionBackfill: "complete",
        ownershipBackfill: "complete", controlMirror: "on", rearmSweeper: "live", revisionLayout: "4096", workerHttpAdmission: "off", writtenAtMs: Date.now() })),
        { contentType: "application/json" });
      runtime = selfhostIngestRuntime({
        keyRoot: root, maxPerUser: 4, maxPerOrg: 32, ledger: "s3", s3EraseFence: true,
        sessionErase: { enabled: true, secrets: [SECRET] },
        admission: { mode: "async", concurrency: 1, scanIntervalMs: 15_000, maxAttempts: 3 },
      } as never, { run, store, verify: async () => { throw new Error("unused"); }, ready: async () => true, close: async () => {},
        withSessionWrites: sqlSessionWriteGuard(run), sessionEraseService: ledger },
      { startConsumer: false, onConsumer: (c) => { consumer = c; },
        log: { info: (_m: string, f?: Record<string, unknown>) => void lines.push(f ?? {}), warn: (_m: string, f?: Record<string, unknown>) => void lines.push(f ?? {}),
          error: (_m: string, f?: Record<string, unknown>) => void lines.push(f ?? {}) } as never });
      const ingestIdentity = { ...TENANT, scopes: [SYNC_SCOPE] } as unknown as IngestIdentity;
      const send = async (batchId: string, recordId: string, sessionId: string) => {
        const body = JSON.stringify({ protocolVersion: 1, batch: await batch([record({ record_id: recordId, session_id: sessionId })], { batch_id: batchId }) });
        const request = new Request("https://history.selfhost.test/v1/delivery/batches", { method: "POST", body, headers: { "content-type": "application/json" } });
        runtime!.bind(request, ingestIdentity);
        return runtime!.app.fetch(request);
      };
      const post = async (batchId: string, recordId: string, sessionId: string) => {
        const response = await send(batchId, recordId, sessionId);
        expect(response.status).toBe(200);
        expect(response.headers.get("x-relay-admission")).toContain("queued");
      };
      const consume = async () => { await consumer!.scan(); await consumer!.settle(); };
      const admissions = () => lines.filter(l => l.route === "ingest.admission").map(l => [l.outcome, l.error_code ?? null]);
      const key = { orgId: TENANT.orgId, workspaceId: TENANT.workspaceId, source: "claude", sessionId: "target" };
      const erasePath = `${SESSION_ERASE_PREFIX}/organizations/${key.orgId}/workspaces/${key.workspaceId}/sources/${key.source}/sessions/${key.sessionId}`;

      // (1) Two sessions in one workspace through async admission; the consumer admits both.
      await post("b-target-1", "r1", "target");
      await post("b-neighbour-1", "r2", "neighbour");
      await consume();
      expect(admissions().filter(([o]) => o === "admitted")).toHaveLength(2);
      expect((await sessionBytes("target")).length).toBeGreaterThan(0);
      expect((await sessionBytes("neighbour")).length).toBeGreaterThan(0);
      const consumed = (await versions(inbox)).filter(v => payloadShape.test(v.key));
      expect(consumed.filter(v => !v.latest).length).toBe(2);                       // the original payloads, noncurrent
      expect(consumed.filter(v => v.latest).every(v => v.size < 256)).toBe(true);  // tombstone frames
      const ledgerBefore = (await versions(inbox)).filter(v => /\/ledger\/|\/privacy-journal\.json$/.test(v.key));
      expect(ledgerBefore.some(v => v.key.includes("/ledger/"))).toBe(true);
      // The global proof can never pass here: the admission inbox holds the S3 ledger.
      expect(await stagedObjectsAbsent(eraser, root, key, async () => {})).toBe(false);

      // (2) One more attempt for the target, queued and not consumed; then the operator erase. The bucket has no inbox
      // lifecycle rule yet: the pass refuses before any byte work, retryably.
      await post("b-target-2", "r3", "target");
      const eraseRequest = (requestId: string) => runtime!.app.fetch(new Request(`https://history.selfhost.test${erasePath}`, { method: "POST",
        headers: { authorization: `Bearer ${SECRET}`, "content-type": "application/json" }, body: JSON.stringify({ requestId, actor: { kind: "user", id: "operator-1" } }) }));
      expect((await eraseRequest("req-1")).status).toBe(202);
      // The production wiring (selfhost-runtime.ts): the eraser's own lifecycle read and the summary-sentinel preflight,
      // which on a scoped install exempts exactly the inbox rules. Worker transition passes summarySentinels.
      const sentinels: SummarySentinelPort = { summaryLocks: async (_keys, work) => work(), store: eraser,
        preflight: s3SentinelPreflight(eraser, root, false, { exemptInboxRules: true }) };
      worker = sessionEraseWorker({ ledger, identity, log: l => lines.push(l), search: { erase: async () => {} }, searchLock: async (_w, action) => action(),
        bytes: {
          stagesAbsent: (k, authorize, o) => stagedObjectsAbsent(eraser, root, k, authorize, o),
          inboxLifecycle: async (g) => inboxLifecycleState(await eraser.bucketLifecycle(g), root),
          erase: (k, authorize, o) => eraseDiscoveredSessionBytes(eraser, k, { keyRoot: root, bucket: bucket!, authorize, log: () => {},
            ...(o?.summarySentinels ? { summarySentinels: sentinels } : {}) }),
        } });
      expect(await worker.scan()).toBe(true);
      expect(await ledger.receipt(key)).toMatchObject({ status: "failed", failure: { step: "stagedObjects", code: "staged_lifecycle_missing", retryable: true } });
      expect((await sessionBytes("target")).length).toBeGreaterThan(0);              // nothing deleted

      // (3) The consumer reaches the queued attempt: refused terminally, never admitted (the fence holds without bytes).
      await consume();
      expect(admissions().at(-1)).toEqual(["refused", "operator_session_erased"]);
      expect(consumer!.status()).toMatchObject({ backlog: 0 });

      // (4) The operator applies the inbox lifecycle rule (MinIO accepts NoncurrentVersionExpiration on a prefix filter),
      // the eraser reads it back as covering, and a repeat erase completes: erased_unverified, stagedObjects done with
      // nothing deleted by the pass (the rule expires processed copies), target bytes gone. A released run is due again
      // after 5 s (ingest_operator_runtime_release available_at).
      const existing = await s3("GET", "?lifecycle");
      lifecycleBefore = existing.status === 404 ? null : await existing.text();
      // A shared fixture bucket with its own expiring rules would make this run's exact-scope check fail: say so.
      expect(lifecycleBefore === null || !/Expiration/.test(lifecycleBefore)).toBe(true);
      const put = await s3("PUT", "?lifecycle", lifecycleXml);
      expect(put.status).toBe(200);
      expect(inboxLifecycleState(await eraser.bucketLifecycle(), root)).toBe("covered");
      // A rule for another key root does not cover this one.
      expect(inboxLifecycleState(await eraser.bucketLifecycle(), `${root}x`)).toBe("missing");
      // Without the scoped exemption, the sentinel preflight refuses the same rules (a global install is unchanged).
      const globalPreflight = (async () => assertNoExpiryUnderRoot(await eraser.bucketLifecycle(), root))();
      await expect(globalPreflight).rejects.toBeInstanceOf(SessionEraseRefused);
      await expect((async () => assertNoExpiryUnderRoot(await eraser.bucketLifecycle(), root))()).rejects.toMatchObject({ code: "lifecycle_expires_key_root" });
      expect((await eraseRequest("req-2")).status).toBe(202);
      expect(await scanUntilWork(worker)).toBe(true);
      const receipt = await ledger.receipt(key);
      expect(receipt).toMatchObject({ status: "erased_unverified", failure: null });
      expect(receipt!.artifacts.stagedObjects).toEqual({ state: "done", count: 0 });
      // The processed copies are left to the lifecycle rule (no listing or deletion by the pass): still noncurrent here.
      expect((await versions(inbox)).filter(v => payloadShape.test(v.key) && !v.latest).length).toBeGreaterThanOrEqual(3);
      await onlySentinels("target");
      expect((await sessionBytes("neighbour")).length).toBeGreaterThan(0);
      const ledgerAfter = (await versions(inbox)).filter(v => /\/ledger\/|\/privacy-journal\.json$/.test(v.key));
      for (const v of ledgerBefore) expect(ledgerAfter.some(a => a.key === v.key)).toBe(true);
      expect(ledgerAfter.length).toBeGreaterThanOrEqual(ledgerBefore.length);

      // (5) A new upload of the target is refused 409 at async accept, before anything is staged: no new inbox payload,
      // no canonical bytes.
      const payloadsBefore = (await versions(inbox)).filter(v => payloadShape.test(v.key)).length;
      const refused = await send("b-target-3", "r4", "target");
      expect(refused.status).toBe(409);
      expect(((await refused.json()) as { error: { code: string } }).error.code).toBe("operator_session_erased");
      expect((await versions(inbox)).filter(v => payloadShape.test(v.key)).length).toBe(payloadsBefore);
      await consume();
      await onlySentinels("target");
      // The neighbour still uploads through the same edge.
      await post("b-neighbour-2", "r5", "neighbour");
      await consume();
      expect(admissions().at(-1)?.[0]).toBe("admitted");
      expect(JSON.stringify(lines)).not.toContain(SECRET);
    } finally {
      await worker?.stop();
      await runtime?.close();
      // Remove only this run's rules: restore the configuration the bucket had before (or none).
      if (lifecycleBefore === null) await s3("DELETE", "?lifecycle").catch(() => undefined);
      else if (lifecycleBefore !== undefined) await s3("PUT", "?lifecycle", lifecycleBefore).catch(() => undefined);
      await eraser.eraseStep(`${root}/`, { scope: root, authorize: async () => {} });
      await db.close();
    }
  }, 180_000);
});
