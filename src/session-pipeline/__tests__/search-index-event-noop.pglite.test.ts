/**
 * Queue-event skip-current eligibility. The pointer stage's fresh ETags are checked under the search locks.
 * With skipCurrent off (production's current decision), S3 and requeue events record the verdict but still run
 * the full reconcile. With it on, only a physically and logically current scope skips. Synthetic data only.
 */
import { afterAll, afterEach, beforeAll, describe, expect, test } from "bun:test";
import { computeContentSha256, objectKey, readAll, type ManifestV1 } from "../../shared/vendor.ts";
import { processBatch } from "../consumer.ts";
import { requeueBody } from "../s3-events.ts";
import { SCOPE, T0, direct, exportStreamScope, generate, type ExportedScope } from "../../session-read-api/__tests__/stream-fixture.ts";
import { closeReplayTemplate, warmReplayTemplate } from "./replay-fixture.ts";
import { hostedRig } from "./search-index-hosted-harness.ts";
import { captureLogs } from "./search-index-skip-flags-harness.ts";

const cleanup: Array<() => Promise<unknown>> = [];
afterEach(async () => {
  for (const dispose of cleanup.splice(0).reverse()) await dispose();
});
beforeAll(() => warmReplayTemplate(), 120_000);
afterAll(() => closeReplayTemplate());

let x: ExportedScope;
let single: ExportedScope;
beforeAll(async () => {
  x = await exportStreamScope(generate(31), 1200);
  single = await exportStreamScope([direct("machine:0", "single-current", T0)], 1200);
}, 120_000);
afterAll(async () => {
  await x?.dispose();
  await single?.dispose();
});

const enc = new TextEncoder();
const dec = new TextDecoder();
const readBytes = async (key: string) => readAll(await x.store.get(objectKey(key as never)));
const etagOf = async (key: string) => (await x.store.head(objectKey(key as never)))!.version.eTag!.replace(/^"|"$/g, "");

/** Replace A with B at the same key and revision, but with one raw chunk removed. */
async function replaceSameRevision(key: string): Promise<void> {
  const original = await readBytes(key);
  cleanup.push(() => x.store.put(objectKey(key as never), original, { contentType: "application/json" }));
  const a = JSON.parse(dec.decode(original)) as ManifestV1;
  expect(a.raw.chunks.length).toBeGreaterThan(1);
  const chunks = a.raw.chunks.slice(0, -1);
  const last = chunks.at(-1)!;
  const b = {
    ...a,
    raw: {
      ...a.raw,
      chunks,
      chunk_count: chunks.length,
      raw_bytes: chunks.reduce((sum, chunk) => sum + chunk.bytes, 0),
      stored_bytes: chunks.reduce((sum, chunk) => sum + chunk.stored_bytes, 0),
      content_sha256: await computeContentSha256(chunks),
      next_offset: last.start_offset + last.bytes,
    },
  } as ManifestV1;
  await x.store.put(objectKey(key as never), enc.encode(JSON.stringify(b)), { contentType: "application/json" });
}

describe("queue-event physical eligibility", () => {
  test("flag OFF: an unchanged current scope records eligible and still performs the full reconcile", async () => {
    const r = await hostedRig(x, cleanup);
    expect((await r.tick({})).batchItemFailures).toEqual([]);
    const before = r.fake.dump();
    r.fake.calls.length = 0;
    const rawReads = r.reads.count;

    const requeues = r.messages.map((message, index) => ({ ...message, body: requeueBody(x.keys[index]!) }));
    const pass = await captureLogs(() => processBatch(requeues, r.consumer({ skipCurrent: false })));
    expect(pass.result.batchItemFailures).toEqual([]);
    expect(r.fake.calls.length).toBeGreaterThan(0);
    expect(r.reads.count).toBeGreaterThan(rawReads);
    expect(r.fake.dump()).toEqual(before);
    expect(pass.lines.filter((line) => line.message === "search index reconciled")).toEqual([
      expect.objectContaining({
        queue_origin: "requeue", skip_current_eligible: true, would_skip: true,
        inserted: 0, deleted: 0, ok: true,
      }),
    ]);
  }, 120_000);

  test("flag OFF, one sibling: key-only requeue and S3 event both record eligible and still reconcile", async () => {
    const r = await hostedRig(single, cleanup);
    expect((await r.tick({})).batchItemFailures).toEqual([]);
    expect(single.keys).toHaveLength(1);
    const key = single.keys[0]!;
    const requeue = { ...r.messages[0]!, body: requeueBody(key) };
    const s3 = {
      messageId: "s3-single",
      body: JSON.stringify({ Records: [{ eventSource: "aws:s3", eventName: "ObjectCreated:Put", eventTime: "2026-11-30T00:00:00.000Z",
        s3: { object: { key: encodeURIComponent(key), size: 1, eTag: '"notification-etag-is-not-proof"', sequencer: "0A" } } }] }),
    };
    for (const record of [requeue, s3]) {
      r.fake.calls.length = 0;
      const reads = r.reads.count;
      const pass = await captureLogs(() => processBatch([record], r.consumer({ skipCurrent: false })));
      expect(pass.result.batchItemFailures).toEqual([]);
      expect(r.fake.calls.length).toBeGreaterThan(0);
      expect(r.reads.count).toBeGreaterThan(reads);
      const line = pass.lines.find((item) => item.message === "search index reconciled");
      expect(line).toMatchObject({
        queue_origin: record === requeue ? "requeue" : "s3",
        skip_current_eligible: true,
        would_skip: true,
        inserted: 0,
        deleted: 0,
        ok: true,
      });
    }
  }, 120_000);

  test("a same-key/same-revision replacement is not skipped and is fully indexed before ACK", async () => {
    const key = x.keys[1]!;
    const r = await hostedRig(x, cleanup);
    expect((await r.tick({})).batchItemFailures).toEqual([]);
    const indexedA = r.fake.dump();
    const aEtag = await etagOf(key);

    await replaceSameRevision(key);
    expect(await etagOf(key)).not.toBe(aEtag);
    const fresh = await hostedRig(x, cleanup);
    expect((await fresh.tick({})).batchItemFailures).toEqual([]);
    const indexedB = fresh.fake.dump();
    expect(indexedB).not.toEqual(indexedA);

    // The revision fence leaves the pointer row at A. Physical proof sees the fresh B ETag and forces a pass.
    const stored = (await r.db.pg.query<{ manifest_etag: string | null }>(
      "SELECT manifest_etag FROM sessions.session_index WHERE manifest_key=$1", [key],
    )).rows[0];
    expect(stored?.manifest_etag?.replace(/^"|"$/g, "")).toBe(aEtag);
    r.fake.calls.length = 0;
    expect((await r.tick({})).batchItemFailures).toEqual([]);
    expect(r.fake.calls.length).toBeGreaterThan(0);
    expect(r.fake.dump()).toEqual(indexedB);
  }, 120_000);

  test("the explicit skip flag is also disarmed when the physical proof fails", async () => {
    const key = x.keys[1]!;
    const r = await hostedRig(x, cleanup);
    expect((await r.tick({})).batchItemFailures).toEqual([]);
    await replaceSameRevision(key);
    r.fake.calls.length = 0;

    expect((await r.tick({ skipCurrent: true })).batchItemFailures).toEqual([]);
    expect(r.fake.calls.length).toBeGreaterThan(0);
  }, 120_000);
  test("one key cannot prove a multi-sibling scope and the armed flag still reconciles", async () => {
    const r = await hostedRig(x, cleanup);
    await r.tick({});
    expect(x.keys.length).toBeGreaterThan(1);
    r.fake.calls.length = 0;
    const pass = await captureLogs(() => processBatch(
      [{ ...r.messages[0]!, body: requeueBody(x.keys[0]!) }],
      r.consumer({ skipCurrent: true }),
    ));
    expect(pass.result.batchItemFailures).toEqual([]);
    expect(r.fake.calls.length).toBeGreaterThan(0);
    const line = pass.lines.find((item) => item.message === "search index reconciled");
    expect(line).toMatchObject({ skip_current_eligible: false, skip_miss: "physical_incomplete" });
    expect(line).not.toHaveProperty("would_skip");
  }, 120_000);

  test("flag OFF: an actual locked would-skip verdict is tied to the index rows the pass repairs", async () => {
    const r = await hostedRig(x, cleanup);
    expect((await r.tick({})).batchItemFailures).toEqual([]);
    expect(r.fake.rows.length).toBeGreaterThan(1);
    r.fake.rows.splice(0, 1); // Directory/pointers remain current, but one physical index row is missing.
    const requeues = r.messages.map((message, index) => ({ ...message, body: requeueBody(x.keys[index]!) }));
    const pass = await captureLogs(() => processBatch(requeues, r.consumer({ skipCurrent: false })));
    expect(pass.result.batchItemFailures).toEqual([]);
    const reconciled = pass.lines.find((line) => line.message === "search index reconciled");
    expect(reconciled).toMatchObject({
      skip_current_eligible: true, would_skip: true, inserted: 1, deleted: 0, ok: true,
    });
    expect(pass.lines.find((line) => line.message === "search index skip would have missed changes")).toMatchObject({
      reason: "skip_probe_divergence", would_skip: true, inserted: 1, deleted: 0,
    });
  }, 120_000);

  test("flag OFF: a locked logical miss stays false while a changed index outcome is repaired", async () => {
    const r = await hostedRig(x, cleanup);
    expect((await r.tick({})).batchItemFailures).toEqual([]);
    r.fake.rows.splice(0, 1);
    await r.db.pg.query(
      "UPDATE sessions.session_directory SET event_projection_ready=false WHERE org_id=$1 AND workspace_id=$2 AND harness=$3 AND session_id=$4",
      [SCOPE.orgId, SCOPE.workspaceId, SCOPE.harness, x.canonicalId],
    );
    const requeues = r.messages.map((message, index) => ({ ...message, body: requeueBody(x.keys[index]!) }));
    const pass = await captureLogs(() => processBatch(requeues, r.consumer({ skipCurrent: false })));
    expect(pass.result.batchItemFailures).toEqual([]);
    expect(pass.lines.find((line) => line.message === "search index reconciled")).toMatchObject({
      skip_current_eligible: true, would_skip: false, skip_miss: "not_ready", inserted: 1, deleted: 0, ok: true,
    });
    expect(pass.lines.some((line) => line.message === "search index skip would have missed changes")).toBe(false);
  }, 120_000);

  test("an operator erasure fence stays tombstoned: it is ineligible, never skipped, and the erase reconcile runs", async () => {
    const r = await hostedRig(single, cleanup);
    expect((await r.tick({})).batchItemFailures).toEqual([]);
    await r.db.pg.query(
      "INSERT INTO sessions.session_erasure_fences(org_id,workspace_id,source,session_id) VALUES($1,$2,$3,$4)",
      [SCOPE.orgId, SCOPE.workspaceId, SCOPE.harness, SCOPE.sessionId],
    );
    await r.db.pg.query(
      "UPDATE sessions.session_index SET deleted_at=now() WHERE org_id=$1 AND workspace_id=$2 AND harness=$3 AND session_id=$4",
      [SCOPE.orgId, SCOPE.workspaceId, SCOPE.harness, SCOPE.sessionId],
    );
    const key = single.keys[0]!;
    const pass = await captureLogs(() => processBatch(
      [{ messageId: "fenced", body: requeueBody(key) }],
      r.consumer({ skipCurrent: true }),
    ));
    expect(pass.result.batchItemFailures).toEqual([]);
    expect((await r.db.pg.query<{ deleted: boolean }>(
      "SELECT deleted_at IS NOT NULL AS deleted FROM sessions.session_index WHERE manifest_key=$1", [key],
    )).rows).toEqual([{ deleted: true }]);
    expect(pass.lines.find((line) => line.message === "search index reconciled")).toMatchObject({
      reason: "erased", skip_current_eligible: false, skip_miss: "physical_incomplete", ok: true,
    });
    expect(pass.lines.find((line) => line.message === "search index reconciled")).not.toHaveProperty("would_skip");
    expect(pass.lines.some((line) => line.message === "search index skipped")).toBe(false);
    expect(r.fake.dump()).toEqual([]);
  }, 120_000);
});
