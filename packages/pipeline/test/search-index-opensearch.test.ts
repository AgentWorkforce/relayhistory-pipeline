import { describe, expect, it } from "vitest";
import { createOpenSearchCapableSearchIndexRegistry, openSearchConfigFromInput } from "../src/adapters/defaults.js";
import { syntheticDoc } from "../src/search-index/conformance.js";
import { SEARCH_HOP_PHASES, SearchIndexError, matchesQuery, type SearchHopPhase } from "../src/search-index/contracts.js";
import {
  DEFAULT_OPENSEARCH_BULK_MAX_BYTES,
  OPENSEARCH_MAPPINGS,
  OPENSEARCH_V2_MAPPINGS,
  Q_CONTAINS_SCRIPT,
  WILDCARD_MAX_LITERAL_BYTES,
  createOpenSearchSearchIndex,
  documentId,
  foldedWindows,
  qFilter,
  wildcardLiteral,
  type FetchLike,
} from "../src/search-index/opensearch.js";

// Request-shape tests over a fake fetch. The real-server run of the shared
// conformance suite is search-index-opensearch-real.test.ts.

interface Call {
  method: string;
  url: string;
  headers: Record<string, string>;
  body?: string;
  redirect?: string;
}

type Responder = (call: Call) => Response | Promise<Response>;

function fake(responder: Responder) {
  const calls: Call[] = [];
  const fetch: FetchLike = async (url, init) => {
    const call: Call = {
      method: init.method ?? "GET",
      url,
      headers: init.headers as Record<string, string>,
      body: init.body as string | undefined,
      redirect: init.redirect,
    };
    calls.push(call);
    return responder(call);
  };
  return { calls, fetch };
}

const json = (status: number, body: unknown, headers: Record<string, string> = {}) =>
  new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json", ...headers } });

const BASE = "http://search.test:9200";
const INDEX = "relayhistory-transcript-events";
const tenant = { orgId: "org-a", workspaceId: "ws-a" };

async function rejects(p: Promise<unknown>, code: string, detail?: string) {
  const error = await p.then(() => null, (e: unknown) => e);
  expect(error).toBeInstanceOf(SearchIndexError);
  expect((error as SearchIndexError).code).toBe(code);
  if (detail !== undefined) expect((error as SearchIndexError).detail).toBe(detail);
  return error as SearchIndexError;
}

describe("opensearch adapter request shapes", () => {
  it("upserts through _bulk with external_gte versions and refresh=wait_for, newest version per key", async () => {
    const { calls, fetch } = fake((c) =>
      c.url.includes("/_mget")
        ? json(200, { docs: [{ _id: "x", found: true }] })
        : json(200, { errors: true, items: [{ index: { status: 201 } }, { index: { status: 409, error: { type: "version_conflict_engine_exception" } } }] }),
    );
    const a = createOpenSearchSearchIndex({ url: BASE, fetch });
    const d1 = syntheticDoc({ orgId: "org-a", eventId: "e1", version: 5, content: "Hello WORLD" });
    const d2 = syntheticDoc({ orgId: "org-a", eventId: "e2", version: 2 });
    const result = await a.upsert([{ ...d1, version: 3 }, d1, d2]);
    expect(result).toEqual({ written: 1 }); // the 409 (a newer stored row) is not written
    expect(calls).toHaveLength(2);
    expect(calls[1]!.url).toBe(`${BASE}/${INDEX}/_mget?realtime=true&_source=false`);
    expect(JSON.parse(calls[1]!.body!)).toEqual({ ids: [await documentId(d2, d2)] });
    const call = calls[0]!;
    expect(call.method).toBe("POST");
    expect(call.url).toBe(`${BASE}/_bulk?refresh=wait_for`);
    expect(call.headers["content-type"]).toBe("application/x-ndjson");
    expect(call.redirect).toBe("error");
    const lines = call.body!.trimEnd().split("\n").map((l) => JSON.parse(l));
    expect(lines).toHaveLength(4);
    expect(lines[0]).toEqual({ index: { _index: INDEX, _id: await documentId(d1, d1), version: 5, version_type: "external_gte" } });
    expect(lines[1]).toMatchObject({ org_id: "org-a", workspace_id: "ws-a", event_id: "e1", version: 5, content: "Hello WORLD", content_prefix_folded: ["hello world"] });
    expect(lines[2].index.version).toBe(2);
    // Every stored field is mapped explicitly (dynamic: strict).
    expect(Object.keys(lines[1]).sort()).toEqual(Object.keys(OPENSEARCH_MAPPINGS.properties).sort());
  });

  it("re-writes a key whose conflict is a delete tombstone after a refresh, as postgres re-inserts a deleted row", async () => {
    let bulks = 0;
    const { calls, fetch } = fake((c) => {
      if (c.url.includes("/_mget")) return json(200, { docs: [{ found: false }] });
      if (c.url.endsWith("/_refresh")) return json(200, { _shards: { failed: 0 } });
      bulks += 1;
      return json(200, { items: [bulks < 3 ? { index: { status: 409, error: { type: "version_conflict_engine_exception" } } } : { index: { status: 201 } }] });
    });
    const waits: number[] = [];
    const sleep = async (ms: number) => void waits.push(ms);
    const doc = syntheticDoc({ orgId: "o", version: 1 });
    expect(await createOpenSearchSearchIndex({ url: BASE, fetch, sleep }).upsert([doc])).toEqual({ written: 1 });
    expect(calls.map((c) => c.url.slice(BASE.length))).toEqual([
      "/_bulk?refresh=wait_for",
      `/${INDEX}/_mget?realtime=true&_source=false`,
      `/${INDEX}/_refresh`,
      "/_bulk?refresh=wait_for",
      `/${INDEX}/_mget?realtime=true&_source=false`,
      `/${INDEX}/_refresh`,
      "/_bulk?refresh=wait_for",
    ]);
    expect(waits).toEqual([250, 250]);
  });

  it("fails retryably when a tombstone outlives the retries, and stops on abort", async () => {
    const responder = (c: Call) =>
      c.url.includes("/_mget")
        ? json(200, { docs: [{ found: false }] })
        : c.url.endsWith("/_refresh")
          ? json(200, {})
          : json(200, { items: [{ index: { status: 409, error: { type: "version_conflict_engine_exception" } } }] });
    const sleep = async () => {};
    const e = await rejects(
      createOpenSearchSearchIndex({ url: BASE, fetch: fake(responder).fetch, sleep }).upsert([syntheticDoc({ orgId: "o" })]),
      "unavailable",
      "deleted_key_conflict",
    );
    expect(e.retryable).toBe(true);
    const controller = new AbortController();
    const { calls, fetch } = fake(responder);
    const aborting = async () => controller.abort();
    await rejects(createOpenSearchSearchIndex({ url: BASE, fetch, sleep: aborting }).upsert([syntheticDoc({ orgId: "o" })], { signal: controller.signal }), "aborted");
    expect(calls).toHaveLength(2); // bulk + mget; nothing after the abort
  });

  it("raises bounded errors for failed bulk items, retryable for 429/5xx", async () => {
    const items = (status: number) => () => json(200, { errors: true, items: [{ index: { status, error: { type: "x", reason: "secret content" } } }] });
    const e400 = await rejects(createOpenSearchSearchIndex({ url: BASE, fetch: fake(items(400)).fetch }).upsert([syntheticDoc({ orgId: "o" })]), "unavailable");
    expect(e400.detail).toMatch(/^bulk_item_400:x:bulk_failed_1:bulk_items_1:bulk_bytes_\d+$/);
    expect(e400.retryable).toBe(false);
    const e = await rejects(createOpenSearchSearchIndex({ url: BASE, fetch: fake(items(429)).fetch }).upsert([syntheticDoc({ orgId: "o" })]), "unavailable");
    expect(e.detail).toMatch(/^bulk_item_429:x:bulk_failed_1:/);
    expect(e.retryable).toBe(true);
    expect(e.message).not.toContain("secret");
  });

  it("refuses an _mget item without a boolean found (an error item) instead of dropping the write", async () => {
    for (const item of [{ _id: "x", error: { type: "shard_not_available_exception" } }, { _id: "x", found: "false" }, null]) {
      const { calls, fetch } = fake((c) =>
        c.url.includes("/_mget")
          ? json(200, { docs: [item] })
          : json(200, { items: [{ index: { status: 409, error: { type: "version_conflict_engine_exception" } } }] }),
      );
      await rejects(createOpenSearchSearchIndex({ url: BASE, fetch }).upsert([syntheticDoc({ orgId: "o" })]), "unavailable", "bad_response");
      expect(calls).toHaveLength(2); // bulk + mget; no retry and no silent { written: 0 }
    }
  });

  it("deletes exact rows with _delete_by_query, refresh=true, conflicts=proceed and tenant filters", async () => {
    const { calls, fetch } = fake(() => json(200, { deleted: 1, version_conflicts: 0, failures: [] }));
    const a = createOpenSearchSearchIndex({ url: BASE, fetch });
    const doc = syntheticDoc({ orgId: "org-a" });
    expect(await a.deleteEvents(tenant, [doc, doc])).toEqual({ deleted: 1 });
    const call = calls[0]!;
    expect(call.url).toBe(`${BASE}/${INDEX}/_delete_by_query?refresh=true&conflicts=proceed`);
    const body = JSON.parse(call.body!);
    expect(Object.keys(body.query.bool)).toEqual(["filter"]);
    expect(body.query.bool.filter).toEqual([
      { term: { org_id: "org-a" } },
      { term: { workspace_id: "ws-a" } },
      { ids: { values: [await documentId(tenant, doc)] } },
    ]);
  });

  it("erases a scope by tenant + source + session ids, repeating on version conflicts and failing when incomplete", async () => {
    let n = 0;
    const { calls, fetch } = fake(() => json(200, { deleted: 2, version_conflicts: n++ < 1 ? 1 : 0, failures: [] }));
    const a = createOpenSearchSearchIndex({ url: BASE, fetch });
    await a.eraseScope({ ...tenant, source: "claude", sessionIds: ["s1", "s2"] });
    expect(calls).toHaveLength(2);
    const body = JSON.parse(calls[0]!.body!);
    expect(calls[0]!.url).toBe(`${BASE}/${INDEX}/_delete_by_query?refresh=true&conflicts=proceed`);
    expect(body).toEqual({
      query: {
        bool: {
          filter: [
            { term: { org_id: "org-a" } },
            { term: { workspace_id: "ws-a" } },
            { term: { source: "claude" } },
            { terms: { session_id: ["s1", "s2"] } },
          ],
        },
      },
    });
    const stuck = createOpenSearchSearchIndex({ url: BASE, fetch: fake(() => json(200, { deleted: 0, version_conflicts: 1, failures: [] })).fetch });
    await rejects(stuck.eraseScope({ ...tenant, source: "claude", sessionIds: ["s1"] }), "unavailable", "erase_conflict");
    const failed = createOpenSearchSearchIndex({ url: BASE, fetch: fake(() => json(200, { deleted: 0, version_conflicts: 0, failures: [{ cause: "x" }] })).fetch });
    await rejects(failed.eraseScope({ ...tenant, source: "claude", sessionIds: ["s1"] }), "unavailable", "delete_incomplete");
  });

  it("queries with tenant filters in filter clauses only, q nested in filter, exact sort and search_after", async () => {
    const source = (eventId: string) => ({
      org_id: "org-a", workspace_id: "ws-a", ts_ms: 10, session_id: "s", source: "claude", machine_id: "", kind: "message", event_id: eventId,
      type: "t", user_id: "u", actor_name: "n", actor_role: "r", subagent_id: "", project_id: "p", task_title: "", task_ref: "{}",
      tags: [], files_touched: [], tool_name: "", tool_status: "", content: "héllo wörld",
    });
    const { calls, fetch } = fake(() => json(200, { timed_out: false, _shards: { failed: 0 }, hits: { hits: [{ _source: source("a") }, { _source: source("b") }] } }));
    const a = createOpenSearchSearchIndex({ url: BASE, fetch });
    const cursor = { tsMs: 5, sessionId: "s", source: "claude", machineId: "", kind: "message", eventId: "z" };
    const page = await a.query({ tenant, q: "Wö*?\\", sessionId: "s", sinceMs: 1, untilMs: 99, order: "desc", limit: 1, cursor, maxContentChars: 4 });
    expect(page.hits).toHaveLength(1);
    expect(page.hits[0]!.content).toBe("héll");
    expect(page.next).toEqual({ tsMs: 10, sessionId: "s", source: "claude", machineId: "", kind: "message", eventId: "a" });
    const body = JSON.parse(calls[0]!.body!);
    expect(calls[0]!.url).toBe(`${BASE}/${INDEX}/_search`);
    expect(body.size).toBe(2);
    expect(Object.keys(body.query.bool)).toEqual(["filter"]);
    expect(body.query.bool.filter.slice(0, 2)).toEqual([{ term: { org_id: "org-a" } }, { term: { workspace_id: "ws-a" } }]);
    expect(body.query.bool.filter).toContainEqual({ range: { ts_ms: { gte: 1, lte: 99 } } });
    expect(body.query.bool.filter.at(-1)).toEqual({
      bool: {
        should: [
          { wildcard: { content_prefix_folded: { value: "*wö\\*\\?\\\\*" } } },
          { wildcard: { task_title_folded: { value: "*wö\\*\\?\\\\*" } } },
        ],
        minimum_should_match: 1,
      },
    });
    expect(body.sort).toEqual(["ts_ms", "session_id", "source", "machine_id", "kind", "event_id"].map((f) => ({ [f]: { order: "desc" } })));
    expect(body.search_after).toEqual([5, "s", "claude", "", "message", "z"]);
    expect(body._source).not.toContain("fingerprint");
  });

  it("excludes sessions with one must_not terms clause beside the filters, and only when the list is non-empty", async () => {
    const { calls, fetch } = fake(() => json(200, { timed_out: false, _shards: { failed: 0 }, hits: { hits: [] } }));
    const a = createOpenSearchSearchIndex({ url: BASE, fetch });
    await a.query({ tenant, sessionId: "s-1", order: "asc", limit: 5, excludeSessionIds: ["s-1", "s-2"] });
    const body = JSON.parse(calls[0]!.body!);
    expect(Object.keys(body.query.bool)).toEqual(["filter", "must_not"]);
    expect(body.query.bool.must_not).toEqual([{ terms: { session_id: ["s-1", "s-2"] } }]);
    expect(body.query.bool.filter).toContainEqual({ term: { session_id: "s-1" } });
    for (const excludeSessionIds of [undefined, []]) {
      await a.query({ tenant, order: "asc", limit: 5, ...(excludeSessionIds ? { excludeSessionIds } : {}) });
      expect(Object.keys(JSON.parse(calls.at(-1)!.body!).query.bool)).toEqual(["filter"]);
    }
    expect(a.capabilities().filters).toContain("exclude_session");
  });

  it("sends a folded q of up to WILDCARD_MAX_LITERAL_BYTES as wildcards and a longer one as a params-bound script", async () => {
    const { calls, fetch } = fake(() => json(200, { timed_out: false, _shards: { failed: 0 }, hits: { hits: [] } }));
    const a = createOpenSearchSearchIndex({ url: BASE, fetch });
    const qClause = async (q: string) => {
      await a.query({ tenant, q, sessionId: "s", order: "asc", limit: 5 });
      const body = JSON.parse(calls.at(-1)!.body!);
      expect(Object.keys(body.query.bool)).toEqual(["filter"]);
      expect(body.query.bool.filter.slice(0, 2)).toEqual([{ term: { org_id: "org-a" } }, { term: { workspace_id: "ws-a" } }]);
      return body.query.bool.filter.at(-1);
    };
    const wildcard = (value: string) => ({
      bool: {
        should: [{ wildcard: { content_prefix_folded: { value } } }, { wildcard: { task_title_folded: { value } } }],
        minimum_should_match: 1,
      },
    });
    expect(WILDCARD_MAX_LITERAL_BYTES).toBe(64);
    // Short, and exactly at the bound (64 one-byte and 16 four-byte code points).
    expect(await qClause("Hello")).toEqual(wildcard("*hello*"));
    expect(await qClause("A".repeat(64))).toEqual(wildcard(`*${"a".repeat(64)}*`));
    expect(await qClause("😀".repeat(16))).toEqual(wildcard(`*${"😀".repeat(16)}*`));
    // One byte over, and the three repetitive / maximally folded 500-character inputs.
    const long: [string, string][] = [
      ["a".repeat(65), "a".repeat(65)],
      ["a".repeat(500), "a".repeat(500)],
      ["İ".repeat(500), "i\u0307".repeat(500)],
      ["ab".repeat(250), "ab".repeat(250)],
      // Wildcard metacharacters stay literal (no escaping on the script path).
      [`${"x".repeat(70)}*?\\%_`, `${"x".repeat(70)}*?\\%_`],
    ];
    for (const [q, folded] of long) {
      expect(q.toLowerCase()).toBe(folded);
      const clause = await qClause(q);
      expect(clause).toEqual({ script: { script: { lang: "painless", source: Q_CONTAINS_SCRIPT, params: { q: folded } } } });
      expect(clause.script.script.source).not.toContain(folded.slice(0, 20));
    }
    expect([...Q_CONTAINS_SCRIPT.matchAll(/params\.q/g)]).toHaveLength(2);
    expect(Q_CONTAINS_SCRIPT).toContain("doc['content_prefix_folded']");
    expect(Q_CONTAINS_SCRIPT).toContain("doc['task_title_folded']");
    // The script reads doc values, so both folded fields must keep them.
    expect(OPENSEARCH_MAPPINGS.properties.content_prefix_folded).toEqual({ type: "keyword" });
    expect(OPENSEARCH_MAPPINGS.properties.task_title_folded).toEqual({ type: "keyword" });
  });

  it("refuses partial search results instead of paging with gaps", async () => {
    const a = createOpenSearchSearchIndex({ url: BASE, fetch: fake(() => json(200, { timed_out: false, _shards: { failed: 1 }, hits: { hits: [] } })).fetch });
    await rejects(a.query({ tenant, order: "asc", limit: 5 }), "unavailable", "partial_results");
  });

  it("scans fingerprints with search_after pages and flags truncation", async () => {
    const row = (i: number) => ({ _source: { workspace_id: "ws-a", ts_ms: i, session_id: "s", source: "claude", machine_id: "m", kind: "k", event_id: `e${i}`, fingerprint: `f${i}` } });
    const { calls, fetch } = fake((call) => {
      const body = JSON.parse(call.body!);
      const start = body.search_after ? body.search_after[0] + 1 : 0;
      return json(200, { hits: { hits: Array.from({ length: Math.min(body.size, 12_000 - start) }, (_, i) => row(start + i)) } });
    });
    const a = createOpenSearchSearchIndex({ url: BASE, fetch });
    const scan = await a.scanFingerprints({ ...tenant, source: "claude", sessionIds: ["s"] }, { fromMs: 0, limit: 11_000 });
    expect(scan.truncated).toBe(true);
    expect(scan.rows).toHaveLength(11_000);
    expect(scan.rows[10_999]!.eventId).toBe("e10999");
    expect(calls.map((c) => JSON.parse(c.body!).size)).toEqual([5000, 5000, 1001]);
    expect(JSON.parse(calls[0]!.body!).query.bool.filter).toContainEqual({ range: { ts_ms: { gte: 0 } } });
  });

  it("pages a fingerprint scan one search_after request per call, with the scan's query and sort", async () => {
    const row = (i: number) => ({ _source: { workspace_id: "ws-a", ts_ms: i, session_id: "s", source: "claude", machine_id: "m", kind: "k", event_id: `e${i}`, fingerprint: `f${i}` } });
    const { calls, fetch } = fake((call) => {
      const body = JSON.parse(call.body!);
      const start = body.search_after ? body.search_after[0] + 1 : 0;
      return json(200, { hits: { hits: Array.from({ length: Math.max(0, Math.min(body.size, 7 - start)) }, (_, i) => row(start + i)) } });
    });
    const a = createOpenSearchSearchIndex({ url: BASE, fetch });
    const scope = { ...tenant, source: "claude", sessionIds: ["s", "s-alias"] };
    const first = await a.scanFingerprintsPage!(scope, { fromMs: 3, limit: 3 });
    expect(first.rows.map((r) => r.eventId)).toEqual(["e0", "e1", "e2"]);
    expect(first.next).toEqual({ tsMs: 2, sessionId: "s", source: "claude", machineId: "m", kind: "k", eventId: "e2" });
    const second = await a.scanFingerprintsPage!(scope, { fromMs: 3, limit: 3, after: first.next! });
    expect(second.rows.map((r) => r.eventId)).toEqual(["e3", "e4", "e5"]);
    const last = await a.scanFingerprintsPage!(scope, { fromMs: 3, limit: 3, after: second.next! });
    expect(last).toEqual({ rows: [{ tsMs: 6, sessionId: "s", source: "claude", machineId: "m", kind: "k", eventId: "e6", workspaceId: "ws-a", fingerprint: "f6" }] });
    const bodies = calls.map((c) => JSON.parse(c.body!));
    expect(calls.map((c) => c.url)).toEqual(Array(3).fill(`${BASE}/${INDEX}/_search`));
    expect(bodies.map((b) => b.size)).toEqual([4, 4, 4]);
    expect(bodies[0].search_after).toBeUndefined();
    expect(bodies[1].search_after).toEqual([2, "s", "claude", "m", "k", "e2"]);
    // The same query, sort and source fields as scanFingerprints.
    const scan = fake(() => json(200, { hits: { hits: [] } }));
    await createOpenSearchSearchIndex({ url: BASE, fetch: scan.fetch }).scanFingerprints(scope, { fromMs: 3, limit: 3 });
    const { size: _s, ...scanBody } = JSON.parse(scan.calls[0]!.body!);
    const { size: _p, ...pageBody } = bodies[0];
    expect(pageBody).toEqual(scanBody);
    await rejects(a.scanFingerprintsPage!(scope, { fromMs: 0, limit: 0 }), "invalid_argument");
    expect(calls).toHaveLength(3);
  });

  it("rejects invalid tenants, scopes and queries before any request", async () => {
    const { calls, fetch } = fake(() => json(200, {}));
    const a = createOpenSearchSearchIndex({ url: BASE, fetch });
    await rejects(a.query({ tenant: { orgId: "", workspaceId: "w" }, order: "asc", limit: 1 }), "invalid_argument");
    await rejects(a.deleteEvents({ orgId: "o", workspaceId: "" }, [syntheticDoc({ orgId: "o" })]), "invalid_argument");
    await rejects(a.upsert([syntheticDoc({ orgId: "" })]), "invalid_argument");
    await rejects(a.eraseScope({ ...tenant, source: "claude", sessionIds: [] }), "invalid_argument");
    await rejects(a.scanFingerprints({ orgId: "o", workspaceId: "", source: "c", sessionIds: ["s"] }, { fromMs: 0, limit: 1 }), "invalid_argument");
    expect(calls).toHaveLength(0);
  });
});

describe("opensearch bulk batching and bulk errors", () => {
  /** A _bulk responder that answers 201 for every action in the body, recording each body. */
  function bulkOk() {
    const bodies: string[] = [];
    const f = fake((c) => {
      bodies.push(c.body!);
      const actions = c.body!.trimEnd().split("\n").length / 2;
      return json(200, { errors: false, items: Array.from({ length: actions }, () => ({ index: { status: 201 } })) });
    });
    return { ...f, bodies };
  }
  const bytes = (s: string) => new TextEncoder().encode(s).length;
  // Equal-length event ids and contents give equal-size NDJSON entries.
  const docs = (n: number, content = "x".repeat(100)) =>
    Array.from({ length: n }, (_, i) => syntheticDoc({ orgId: "org-a", eventId: `ev-${String(i).padStart(4, "0")}`, content }));

  it("defaults the bulk body bound to 4 MiB", () => {
    expect(DEFAULT_OPENSEARCH_BULK_MAX_BYTES).toBe(4 * 1024 * 1024);
  });

  it("splits by the byte bound exactly at the boundary: a body may equal the bound, never exceed it", async () => {
    const one = bulkOk();
    await createOpenSearchSearchIndex({ url: BASE, fetch: one.fetch }).upsert(docs(1));
    const entry = bytes(one.bodies[0]!);
    for (const body of (await (async () => {
      const probe = bulkOk();
      await createOpenSearchSearchIndex({ url: BASE, fetch: probe.fetch }).upsert(docs(7));
      return probe.bodies;
    })())) expect(bytes(body)).toBe(7 * entry); // one request under the default bound; entries are all `entry` bytes

    // Bound == 3 entries: 3 + 3 + 1, each full body exactly at the bound.
    const at = bulkOk();
    expect(await createOpenSearchSearchIndex({ url: BASE, fetch: at.fetch, bulkMaxBytes: 3 * entry }).upsert(docs(7))).toEqual({ written: 7 });
    expect(at.bodies.map(bytes)).toEqual([3 * entry, 3 * entry, entry]);
    // One byte less: the third entry no longer fits, 2 + 2 + 2 + 1.
    const under = bulkOk();
    expect(await createOpenSearchSearchIndex({ url: BASE, fetch: under.fetch, bulkMaxBytes: 3 * entry - 1 }).upsert(docs(7))).toEqual({ written: 7 });
    expect(under.bodies.map(bytes)).toEqual([2 * entry, 2 * entry, 2 * entry, entry]);
    // Every document is sent exactly once, in order.
    const ids = under.bodies.flatMap((b) => b.trimEnd().split("\n").filter((_, i) => i % 2 === 1).map((l) => JSON.parse(l).event_id));
    expect(ids).toEqual(docs(7).map((d) => d.eventId));
  });

  it("sends a document larger than the bound alone, once, between normal batches", async () => {
    const small = docs(4);
    const big = syntheticDoc({ orgId: "org-a", eventId: "ev-big0", content: "y".repeat(5000) });
    const one = bulkOk();
    await createOpenSearchSearchIndex({ url: BASE, fetch: one.fetch }).upsert([small[0]!]);
    const entry = bytes(one.bodies[0]!);
    const f = bulkOk();
    const result = await createOpenSearchSearchIndex({ url: BASE, fetch: f.fetch, bulkMaxBytes: 2 * entry }).upsert([small[0]!, small[1]!, big, small[2]!, small[3]!]);
    expect(result).toEqual({ written: 5 });
    expect(f.bodies).toHaveLength(3);
    expect(f.bodies.map((b) => b.trimEnd().split("\n").length / 2)).toEqual([2, 1, 2]);
    expect(bytes(f.bodies[1]!)).toBeGreaterThan(2 * entry);
    expect(f.bodies[1]).toContain("ev-big0");
    // A bound below every entry: one request per document, no loop, nothing dropped.
    const tiny = bulkOk();
    expect(await createOpenSearchSearchIndex({ url: BASE, fetch: tiny.fetch, bulkMaxBytes: 1 }).upsert(docs(3))).toEqual({ written: 3 });
    expect(tiny.calls).toHaveLength(3);
  });

  it("refuses a non-positive or non-integer bulkMaxBytes at construction", () => {
    for (const bad of [0, -1, 1.5, Number.NaN, Number.POSITIVE_INFINITY]) {
      expect(() => createOpenSearchSearchIndex({ url: BASE, bulkMaxBytes: bad }), String(bad)).toThrow(/bulk_max_bytes/);
    }
  });

  it("parses SEARCH_INDEX_OPENSEARCH_BULK_MAX_BYTES; invalid or zero means the default", async () => {
    const parse = (raw: string | undefined) =>
      openSearchConfigFromInput({ env: { SEARCH_INDEX_OPENSEARCH_URL: BASE, ...(raw !== undefined ? { SEARCH_INDEX_OPENSEARCH_BULK_MAX_BYTES: raw } : {}) } });
    expect(parse("1048576").bulkMaxBytes).toBe(1048576);
    expect(parse(" 2000000 ").bulkMaxBytes).toBe(2000000);
    expect(parse("1").bulkMaxBytes).toBe(1);
    for (const bad of [undefined, "", " ", "0", "00", "-5", "abc", "1.5", "1e6", "4MiB", "0x100", "9999999999999999999"]) {
      const config = parse(bad);
      expect("bulkMaxBytes" in config, String(bad)).toBe(false);
      expect(() => createOpenSearchSearchIndex(config)).not.toThrow();
    }
    // The parsed value reaches the writer.
    const f = bulkOk();
    await createOpenSearchSearchIndex({ ...parse("1"), fetch: f.fetch }).upsert(docs(2));
    expect(f.calls).toHaveLength(2);
  });

  it("a 429 on _bulk is retryable and names its status, item count and body bytes, never content", async () => {
    const d = docs(3, "secret transcript text");
    const { calls, fetch } = fake(() => json(429, { error: { type: "es_rejected_execution_exception", reason: "rejected: secret transcript text" }, status: 429 }));
    const e = await rejects(createOpenSearchSearchIndex({ url: BASE, fetch }).upsert(d), "unavailable");
    expect(e.retryable).toBe(true);
    expect(e.detail).toBe(`http_429:es_rejected_execution_exception:bulk_items_3:bulk_bytes_${bytes(calls[0]!.body!)}`);
    expect(e.message).toContain("http_429");
    expect(e.message).not.toMatch(/secret|transcript|rejected:/);
    // A gateway 502 with a non-JSON body: still retryable, still sized.
    const gw = fake(() => new Response("<html>Bad Gateway</html>", { status: 502 }));
    const e502 = await rejects(createOpenSearchSearchIndex({ url: BASE, fetch: gw.fetch }).upsert(d), "unavailable");
    expect(e502.retryable).toBe(true);
    expect(e502.detail).toBe(`http_502:bulk_items_3:bulk_bytes_${bytes(gw.calls[0]!.body!)}`);
    // A 413 is not retryable (the same body would fail again).
    const big = fake(() => json(413, {}));
    expect((await rejects(createOpenSearchSearchIndex({ url: BASE, fetch: big.fetch }).upsert(d), "unavailable")).retryable).toBe(false);
  });

  it("a 200 with errors:true surfaces the first failing item's status and type names, the failed count, never the reason", async () => {
    const d = docs(4, "secret transcript text");
    const { calls, fetch } = fake(() =>
      json(200, {
        errors: true,
        items: [
          { index: { status: 201 } },
          { index: { status: 400, error: { type: "mapper_parsing_exception", reason: "failed to parse field [content]: secret transcript text", caused_by: { type: "illegal_argument_exception", reason: "secret" } } } },
          { index: { status: 400, error: { type: "document_parsing_exception", reason: "secret" } } },
          { index: { status: 201 } },
        ],
      }),
    );
    const e = await rejects(createOpenSearchSearchIndex({ url: BASE, fetch }).upsert(d), "unavailable");
    expect(e.retryable).toBe(false);
    expect(e.detail).toBe(`bulk_item_400:mapper_parsing_exception:illegal_argument_exception:bulk_failed_2:bulk_items_4:bulk_bytes_${bytes(calls[0]!.body!)}`);
    expect(e.message).not.toMatch(/secret|transcript|failed to parse/);
    // A retryable item makes the whole call retryable and is the one named; odd type names are dropped.
    const mixed = fake(() =>
      json(200, { errors: true, items: [{ index: { status: 400, error: { type: "x" } } }, { index: { status: 429, error: { type: "Has spaces: secret" } } }] }),
    );
    const e2 = await rejects(createOpenSearchSearchIndex({ url: BASE, fetch: mixed.fetch }).upsert(docs(2)), "unavailable");
    expect(e2.retryable).toBe(true);
    expect(e2.detail).toMatch(/^bulk_item_429:bulk_failed_2:bulk_items_2:bulk_bytes_\d+$/);
  });
});

describe("opensearch adapter transport errors", () => {
  const doc = syntheticDoc({ orgId: "org-a" });

  it("maps statuses to bounded codes without backend text", async () => {
    const cases: [number, unknown, string, boolean, string | undefined][] = [
      [404, { error: { type: "index_not_found_exception", reason: "no such index [secret]" } }, "schema_missing", false, undefined],
      [401, { error: "secret body" }, "unavailable", false, "http_401"],
      [403, {}, "unavailable", false, "http_403"],
      [429, {}, "unavailable", true, "http_429"],
      [503, { error: { reason: "content quoted here" } }, "unavailable", true, "http_503"],
    ];
    for (const [status, body, code, retryable, detail] of cases) {
      const a = createOpenSearchSearchIndex({ url: BASE, fetch: fake(() => json(status, body)).fetch });
      const e = await rejects(a.query({ tenant, order: "asc", limit: 1 }), code, detail);
      expect(e.retryable).toBe(retryable);
      expect(e.message).not.toMatch(/secret|quoted/);
    }
  });

  it("carries the server's error type names, never its reason, on an HTTP error", async () => {
    const q = "a".repeat(500);
    const body = {
      error: {
        root_cause: [{ type: "too_complex_to_determinize_exception", reason: `Determinizing automaton would exceed limit: *${q}*` }],
        type: "illegal_argument_exception",
        reason: `failed to create query: *${q}*`,
        caused_by: { type: "too_complex_to_determinize_exception", reason: `Determinizing *${q}* would require more than 10000 effort` },
      },
      status: 400,
    };
    const a = createOpenSearchSearchIndex({ url: BASE, fetch: fake(() => json(400, body)).fetch });
    const e = await rejects(a.query({ tenant, q: "secret query", order: "asc", limit: 1 }), "unavailable", "http_400:illegal_argument_exception:too_complex_to_determinize_exception");
    expect(e.retryable).toBe(false);
    expect(e.message).toBe("search index: unavailable (http_400:illegal_argument_exception:too_complex_to_determinize_exception)");
    expect(e.message).not.toMatch(/Determiniz|failed to create|effort|aaaa|secret/);
    // A type name that is not a plain identifier is dropped, not echoed.
    const odd = createOpenSearchSearchIndex({ url: BASE, fetch: fake(() => json(500, { error: { type: "Has spaces: content", caused_by: { type: "x".repeat(200) } } })).fetch });
    await rejects(odd.query({ tenant, order: "asc", limit: 1 }), "unavailable", "http_500");
  });

  it("maps network failure, timeout and caller abort", async () => {
    const down = createOpenSearchSearchIndex({ url: BASE, fetch: async () => { throw new TypeError("connect ECONNREFUSED 10.0.0.1"); } });
    const e = await rejects(down.upsert([doc]), "unavailable");
    expect(e.detail).toMatch(/^network:bulk_items_1:bulk_bytes_\d+$/); // a bulk failure is sized
    expect(e.retryable).toBe(true);
    expect(e.message).not.toContain("10.0.0.1");
    const hang: FetchLike = (_url, init) =>
      new Promise((_resolve, reject) => init.signal!.addEventListener("abort", () => reject(init.signal!.reason)));
    await rejects(createOpenSearchSearchIndex({ url: BASE, fetch: hang, requestTimeoutMs: 20 }).query({ tenant, order: "asc", limit: 1 }), "unavailable", "timeout");
    const controller = new AbortController();
    const pending = createOpenSearchSearchIndex({ url: BASE, fetch: hang }).query({ tenant, order: "asc", limit: 1 }, { signal: controller.signal });
    controller.abort();
    await rejects(pending, "aborted");
    expect(await createOpenSearchSearchIndex({ url: BASE, fetch: hang }).health({ signal: controller.signal })).toEqual({ ok: false, code: "unreachable" });
  });

  it("reports health in the postgres shape", async () => {
    const health = (responder: Responder) => createOpenSearchSearchIndex({ url: BASE, fetch: fake(responder).fetch }).health();
    expect(await health(() => new Response(null, { status: 200 }))).toEqual({ ok: true, code: "ok" });
    expect(await health(() => new Response(null, { status: 404 }))).toEqual({ ok: false, code: "schema_missing" });
    expect(await health(() => new Response(null, { status: 503 }))).toEqual({ ok: false, code: "unreachable" });
    expect(await health(() => { throw new TypeError("down"); })).toEqual({ ok: false, code: "unreachable" });
    const { calls, fetch } = fake(() => new Response(null, { status: 200 }));
    await createOpenSearchSearchIndex({ url: `${BASE}/prefix/`, fetch }).health();
    expect(calls[0]).toMatchObject({ method: "HEAD", url: `${BASE}/prefix/${INDEX}` });
  });
});

describe("opensearch adapter schema and dialects", () => {
  const root = (product: "opensearch" | "elasticsearch") =>
    product === "opensearch"
      ? json(200, { version: { distribution: "opensearch", number: "2.19.0" } })
      : json(200, { version: { number: "8.15.3" }, tagline: "You Know, for Search" }, { "x-elastic-product": "Elasticsearch" });
  const SETTINGS_URL = `${BASE}/${INDEX}/_settings/index.gc_deletes?flat_settings=true`;
  const gcDeletes = (value: string | undefined) => json(200, { [INDEX]: { settings: value === undefined ? {} : { "index.gc_deletes": value } } });

  for (const dialect of ["opensearch", "elasticsearch"] as const) {
    it(`creates the index with explicit mappings after the ${dialect} product check`, async () => {
      const { calls, fetch } = fake((call) =>
        call.url === SETTINGS_URL ? gcDeletes("0s") : call.method === "GET" ? root(dialect) : json(200, { acknowledged: true }),
      );
      await createOpenSearchSearchIndex({ url: BASE, dialect, fetch }).ensureSchema();
      expect(calls.map((c) => `${c.method} ${c.url}`)).toEqual([`GET ${BASE}/`, `PUT ${BASE}/${INDEX}`, `GET ${SETTINGS_URL}`]);
      const body = JSON.parse(calls[1]!.body!);
      expect(body.mappings).toEqual(OPENSEARCH_MAPPINGS);
      expect(body.mappings.dynamic).toBe("strict");
      expect(body.settings).toEqual({ index: { gc_deletes: "0s" } });
      const other = dialect === "opensearch" ? "elasticsearch" : "opensearch";
      const wrong = fake((call) => (call.method === "GET" ? root(other) : json(200, {})));
      await rejects(createOpenSearchSearchIndex({ url: BASE, dialect, fetch: wrong.fetch }).ensureSchema(), "unsupported", "dialect_mismatch");
      expect(wrong.calls).toHaveLength(1);
    });
  }

  it("verifies the mapping of an existing index and reports conflicts", async () => {
    const exists = json(400, { error: { type: "resource_already_exists_exception" } });
    let mappingStatus = 200;
    const { calls, fetch } = fake((call) =>
      call.url === SETTINGS_URL
        ? gcDeletes("0s")
        : call.method === "GET"
          ? root("opensearch")
          : call.url.endsWith("/_mapping")
            ? json(mappingStatus, {})
            : exists.clone(),
    );
    const a = createOpenSearchSearchIndex({ url: BASE, fetch });
    await a.ensureSchema();
    expect(calls.map((c) => `${c.method} ${c.url}`).slice(-2)).toEqual([`PUT ${BASE}/${INDEX}/_mapping`, `GET ${SETTINGS_URL}`]);
    mappingStatus = 400;
    await rejects(a.ensureSchema(), "schema_missing", "mapping_conflict");
  });

  it("verifies index.gc_deletes is zero on an existing index and never applies settings", async () => {
    const exists = json(400, { error: { type: "resource_already_exists_exception" } });
    const run = async (value: string | undefined, body?: unknown) => {
      const { calls, fetch } = fake((call) =>
        call.url === SETTINGS_URL
          ? body !== undefined ? json(200, body) : gcDeletes(value)
          : call.method === "GET"
            ? root("opensearch")
            : call.url.endsWith("/_mapping")
              ? json(200, { acknowledged: true })
              : exists.clone(),
      );
      const result = await createOpenSearchSearchIndex({ url: BASE, fetch }).ensureSchema().then(() => "ok", (e: unknown) => e);
      // Only the create attempt and the mapping merge write; nothing touches _settings with PUT.
      expect(calls.filter((c) => c.method === "PUT").map((c) => c.url)).toEqual([`${BASE}/${INDEX}`, `${BASE}/${INDEX}/_mapping`]);
      return result;
    };
    for (const zero of ["0s", "0", "0ms"]) expect(await run(zero), zero).toBe("ok");
    for (const wrong of ["60s", "1s", "", undefined]) {
      const e = await run(wrong);
      expect(e, String(wrong)).toBeInstanceOf(SearchIndexError);
      expect((e as SearchIndexError).code).toBe("schema_mismatch");
      expect((e as SearchIndexError).detail).toBe("gc_deletes");
    }
    // An unexpected reply shape (no index entry, or several) is a bad response, not a pass.
    for (const body of [{}, { a: { settings: { "index.gc_deletes": "0s" } }, b: { settings: { "index.gc_deletes": "0s" } } }]) {
      const e = await run(undefined, body);
      expect((e as SearchIndexError).detail).toBe("bad_response");
    }
  });

  it("sends basic auth only to the configured URL and refuses URLs with credentials or queries", async () => {
    const { calls, fetch } = fake(() => new Response(null, { status: 200 }));
    await createOpenSearchSearchIndex({ url: "https://search.test:9200", fetch, auth: { kind: "basic", username: "reader", password: "pässword" } }).health();
    expect(calls[0]!.url).toBe(`https://search.test:9200/${INDEX}`);
    expect(calls[0]!.headers.authorization).toBe(`Basic ${Buffer.from("reader:pässword").toString("base64")}`);
    for (const url of ["http://u:p@search.test", "ftp://search.test", "http://search.test/?a=1", "http://search.test/#x", "not a url"]) {
      expect(() => createOpenSearchSearchIndex({ url, fetch })).toThrow(SearchIndexError);
    }
    expect(() => createOpenSearchSearchIndex({ url: "https://search.test", fetch, auth: { kind: "basic", username: "a:b", password: "p" } })).toThrow(SearchIndexError);
    expect(() => createOpenSearchSearchIndex({ url: BASE, fetch, indexPrefix: "Bad/Prefix" })).toThrow(SearchIndexError);
  });

  it("refuses basic auth over plain http to a non-loopback host, without echoing the password", async () => {
    const password = "hunter2-do-not-leak";
    for (const url of ["http://search.test:9200", "http://10.0.0.5:9200", "http://128.0.0.1", "http://localhost.example.com", "http://[::2]:9200", "http://127.0.0.1.nip.io"]) {
      const { calls, fetch } = fake(() => new Response(null, { status: 200 }));
      let error: unknown;
      try {
        createOpenSearchSearchIndex({ url, fetch, auth: { kind: "basic", username: "reader", password } });
      } catch (e) {
        error = e;
      }
      expect(error, url).toBeInstanceOf(SearchIndexError);
      expect((error as SearchIndexError).code).toBe("invalid_argument");
      expect((error as SearchIndexError).detail).toBe("basic_auth_needs_https");
      expect((error as SearchIndexError).message).not.toContain(password);
      expect(calls).toHaveLength(0);
    }
    // https anywhere, or plain http to loopback (never leaves the machine), is allowed.
    for (const url of ["https://search.test", "http://localhost:9200", "http://127.0.0.1:9200", "http://127.1.2.3", "http://[::1]:9200"]) {
      const { calls, fetch } = fake(() => new Response(null, { status: 200 }));
      await createOpenSearchSearchIndex({ url, fetch, auth: { kind: "basic", username: "reader", password } }).health();
      expect(calls[0]!.headers.authorization, url).toMatch(/^Basic /);
    }
    // No auth over plain http to a remote host stays allowed (nothing to leak).
    expect(() => createOpenSearchSearchIndex({ url: BASE, fetch: fake(() => new Response(null)).fetch })).not.toThrow();
  });

  it("signs every request with SigV4 for the es service", async () => {
    const credentials = async () => ({ accessKeyId: "AKIDEXAMPLE", secretAccessKey: "sekret", sessionToken: "tok" });
    const { calls, fetch } = fake(() => new Response(null, { status: 200 }));
    await createOpenSearchSearchIndex({ url: "https://search.example.com", fetch, auth: { kind: "sigv4", region: "us-west-2", credentials } }).health();
    const headers = calls[0]!.headers as unknown as Headers;
    expect(headers.get("authorization")).toMatch(/^AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE\/\d{8}\/us-west-2\/es\/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-security-token, Signature=[0-9a-f]{64}$/);
    expect(headers.get("x-amz-security-token")).toBe("tok");
  });

  it("refuses SigV4 over cleartext off the machine and maps credential failures without their text", async () => {
    const credentials = async () => ({ accessKeyId: "a", secretAccessKey: "b" });
    for (const [config, detail] of [
      [{ url: BASE, auth: { kind: "sigv4", region: "us-west-2", credentials } }, "sigv4_needs_https"],
      [{ url: "https://search.example.com", auth: { kind: "sigv4", region: "", credentials } }, "sigv4_config"],
    ] as const) {
      let error: unknown;
      try {
        createOpenSearchSearchIndex(config as never);
      } catch (e) {
        error = e;
      }
      expect(error).toBeInstanceOf(SearchIndexError);
      expect((error as SearchIndexError).detail).toBe(detail);
    }
    const failing = async () => {
      throw new Error("credential-endpoint-detail");
    };
    const adapter = createOpenSearchSearchIndex({ url: "https://search.example.com", fetch: fake(() => new Response(null)).fetch, auth: { kind: "sigv4", region: "us-west-2", credentials: failing } });
    const error = await adapter.ensureSchema().then(() => null, (e: unknown) => e);
    expect(error).toBeInstanceOf(SearchIndexError);
    expect((error as SearchIndexError).detail).toBe("credentials");
    expect(String((error as Error).message)).not.toContain("credential-endpoint-detail");
  });

  it("refuses a CA bundle on plain http or where fetch cannot take one", () => {
    const pem = "-----BEGIN CERTIFICATE-----\nAA==\n-----END CERTIFICATE-----\n";
    expect(() => createOpenSearchSearchIndex({ url: BASE, ca: pem })).toThrow(/ca_needs_https/);
    if (typeof (globalThis as { Bun?: unknown }).Bun === "undefined") {
      expect(() => createOpenSearchSearchIndex({ url: "https://search.test", ca: pem })).toThrow(/ca_needs_bun/);
    }
  });
});

describe("opensearch env parsing", () => {
  it("fails fast without a URL and parses every SEARCH_INDEX_OPENSEARCH_ setting", () => {
    expect(() => openSearchConfigFromInput({ env: {} })).toThrow(/needs SEARCH_INDEX_OPENSEARCH_URL/);
    expect(() => createOpenSearchCapableSearchIndexRegistry().create({ SEARCH_INDEX_BACKEND: "opensearch" }, { env: { SEARCH_INDEX_OPENSEARCH_URL: " " } })).toThrow(
      /needs SEARCH_INDEX_OPENSEARCH_URL/,
    );
    const config = openSearchConfigFromInput({
      env: {
        SEARCH_INDEX_OPENSEARCH_URL: BASE,
        SEARCH_INDEX_OPENSEARCH_DIALECT: "elasticsearch",
        SEARCH_INDEX_OPENSEARCH_INDEX_PREFIX: "custom",
        SEARCH_INDEX_OPENSEARCH_AUTH: "basic",
        SEARCH_INDEX_OPENSEARCH_USERNAME: "reader",
        SEARCH_INDEX_OPENSEARCH_REQUEST_TIMEOUT_MS: "2500",
        SEARCH_INDEX_OPENSEARCH_PASSWORD: "ignored-from-env",
      },
      secrets: { SEARCH_INDEX_OPENSEARCH_PASSWORD: "from-secret" },
    });
    expect(config).toEqual({ url: BASE, dialect: "elasticsearch", indexPrefix: "custom", requestTimeoutMs: 2500, auth: { kind: "basic", username: "reader", password: "from-secret" } });
    expect(openSearchConfigFromInput({ env: { SEARCH_INDEX_OPENSEARCH_URL: BASE } })).toEqual({ url: BASE, dialect: "opensearch", auth: { kind: "none" } });
    // The password is a secret: env alone never supplies it.
    expect(() =>
      openSearchConfigFromInput({ env: { SEARCH_INDEX_OPENSEARCH_URL: BASE, SEARCH_INDEX_OPENSEARCH_AUTH: "basic", SEARCH_INDEX_OPENSEARCH_USERNAME: "u", SEARCH_INDEX_OPENSEARCH_PASSWORD: "p" } }),
    ).toThrow(/SEARCH_INDEX_OPENSEARCH_PASSWORD secret/);
    expect(() => openSearchConfigFromInput({ env: { SEARCH_INDEX_OPENSEARCH_URL: BASE, SEARCH_INDEX_OPENSEARCH_DIALECT: "solr" } })).toThrow(/DIALECT/);
    expect(() => openSearchConfigFromInput({ env: { SEARCH_INDEX_OPENSEARCH_URL: BASE, SEARCH_INDEX_OPENSEARCH_AUTH: "token" } })).toThrow(/AUTH/);
    expect(() => openSearchConfigFromInput({ env: { SEARCH_INDEX_OPENSEARCH_URL: BASE, SEARCH_INDEX_OPENSEARCH_REQUEST_TIMEOUT_MS: "-1" } })).toThrow(/TIMEOUT/);
    // The env bound is the adapter's bound (600000 ms): anything env accepts, construction accepts.
    for (const bad of ["0", "600001", "700000", "999999", "1e5", "1000000"]) {
      expect(() => openSearchConfigFromInput({ env: { SEARCH_INDEX_OPENSEARCH_URL: BASE, SEARCH_INDEX_OPENSEARCH_REQUEST_TIMEOUT_MS: bad } }), bad).toThrow(/1 to 600000/);
    }
    for (const good of ["1", "600000"]) {
      const parsed = openSearchConfigFromInput({ env: { SEARCH_INDEX_OPENSEARCH_URL: BASE, SEARCH_INDEX_OPENSEARCH_REQUEST_TIMEOUT_MS: good } });
      expect(parsed.requestTimeoutMs).toBe(Number(good));
      expect(() => createOpenSearchSearchIndex(parsed)).not.toThrow();
    }
    const sigv4Env = { SEARCH_INDEX_OPENSEARCH_URL: "https://search.example.com", SEARCH_INDEX_OPENSEARCH_AUTH: "sigv4" };
    expect(() => openSearchConfigFromInput({ env: sigv4Env })).toThrow(/SEARCH_INDEX_OPENSEARCH_AWS_REGION/);
    expect(() => openSearchConfigFromInput({ env: { ...sigv4Env, SEARCH_INDEX_OPENSEARCH_AWS_REGION: "us-west-2" } })).toThrow(/credential provider/);
    const credentials = async () => ({ accessKeyId: "a", secretAccessKey: "b" });
    expect(openSearchConfigFromInput({ env: { ...sigv4Env, SEARCH_INDEX_OPENSEARCH_AWS_REGION: "us-west-2" }, extras: { awsCredentials: credentials } }).auth).toMatchObject({ kind: "sigv4", region: "us-west-2" });
  });
});

describe("opensearch q folding", () => {
  it("windows the folded text so every folded q fits wholly in one window", () => {
    expect(foldedWindows("")).toEqual([]);
    expect(foldedWindows("abc")).toEqual(["abc"]);
    const long = "a".repeat(5000) + "NEEDLE".toLowerCase() + "b".repeat(5000);
    const windows = foldedWindows(long);
    expect(windows.every((w) => [...w].length <= 4096)).toBe(true);
    expect(windows.some((w) => w.includes("needle"))).toBe(true);
    // A needle of the maximum folded length straddling every window boundary is still found.
    const text = [...Array(10_000)].map((_, i) => String.fromCharCode(97 + (i % 26))).join("");
    for (const start of [0, 2047, 2048, 4095, 6000, 9000]) {
      const needle = text.slice(start, start + 1000);
      expect(foldedWindows(text).some((w) => w.includes(needle)), `start ${start}`).toBe(
        matchesQuery({ content: "", taskTitle: text }, needle),
      );
    }
    expect(wildcardLiteral("a*b?c\\d%_")).toBe("*a\\*b\\?c\\\\d%_*");
  });

  it("the script path's contains over window values equals matchesQuery for the repetitive inputs", () => {
    const runs = `${"a".repeat(600)} ${"İ".repeat(600)} ${"ab".repeat(300)}`;
    const docs = [
      syntheticDoc({ orgId: "org-a", eventId: "rep-short", content: "", taskTitle: runs }),
      syntheticDoc({ orgId: "org-a", eventId: "rep-long", content: "", taskTitle: `${"x".repeat(3800)}${runs}` }),
      syntheticDoc({ orgId: "org-a", eventId: "rep-near", content: `${"a".repeat(499)}b${"İ".repeat(499)}b${"ab".repeat(249)}`, taskTitle: "" }),
    ];
    // rep-long's runs start past the first window boundary: its title has two windows.
    expect(foldedWindows(docs[1]!.taskTitle.toLowerCase()).length).toBeGreaterThan(1);
    for (const q of ["a".repeat(500), "İ".repeat(500), "ab".repeat(250)]) {
      const folded = q.toLowerCase();
      expect(qFilter(folded)).toHaveProperty("script");
      for (const d of docs) {
        // What Q_CONTAINS_SCRIPT evaluates: any value of either field contains params.q.
        const values = [...foldedWindows([...d.content].slice(0, 4096).join("").toLowerCase()), ...foldedWindows(d.taskTitle.toLowerCase())];
        expect(values.some((v) => v.includes(folded)), `${d.eventId} / ${q.slice(0, 2)}`).toBe(matchesQuery(d, q));
      }
      expect(docs.filter((d) => matchesQuery(d, q)).map((d) => d.eventId).sort()).toEqual(["rep-long", "rep-short"]);
    }
  });
});

describe("v2 transcript index", () => {
  const v2Settings = {
    "index.gc_deletes": "0s",
    "index.number_of_shards": "4",
    "index.analysis.analyzer.literal_trigrams.type": "custom",
    "index.analysis.analyzer.literal_trigrams.tokenizer": "literal_trigrams",
    "index.analysis.tokenizer.literal_trigrams.type": "ngram",
    "index.analysis.tokenizer.literal_trigrams.min_gram": "3",
    "index.analysis.tokenizer.literal_trigrams.max_gram": "3",
  };
  const probeTokens = [
    { token: "a ?", position: 0 },
    { token: " ?😀", position: 1 },
    { token: "?😀b", position: 2 },
  ];
  it("creates a versioned wildcard and analyzed index with explicit settings", async () => {
    const { fetch, calls } = fake(({ method, url }) => {
      if (url === `${BASE}/`) return json(200, { version: { number: "2.19.1", distribution: "opensearch" } });
      if (method === "GET") return json(200, { [`${INDEX}-v2`]: { settings: v2Settings } });
      if (url.endsWith("/_analyze")) return json(200, { tokens: probeTokens });
      return json(200, { acknowledged: true });
    });
    await createOpenSearchSearchIndex({ url: BASE, indexVersion: 2, numberOfShards: 4, fetch }).ensureSchema();
    expect(calls[1]!.url).toBe(`${BASE}/${INDEX}-v2`);
    const schema = JSON.parse(calls[1]!.body!);
    expect(schema.settings.index).toEqual({ gc_deletes: "0s", number_of_shards: 4, number_of_replicas: 1, refresh_interval: "1s" });
    expect(schema.mappings.properties.content_text).toEqual({ type: "text", analyzer: "standard" });
    expect(calls[3]).toMatchObject({ method: "POST", url: `${BASE}/${INDEX}-v2/_analyze` });
    expect(JSON.parse(calls[3]!.body!)).toEqual({ analyzer: "literal_trigrams", text: "a ?😀b" });
  });

  it.each([
    { "index.analysis.analyzer.literal_trigrams.tokenizer": "standard" },
    { "index.analysis.analyzer.literal_trigrams.filter": ["lowercase"] },
    { "index.analysis.analyzer.literal_trigrams.char_filter": ["html_strip"] },
    { "index.analysis.tokenizer.literal_trigrams.type": "edge_ngram" },
    { "index.analysis.tokenizer.literal_trigrams.min_gram": "2" },
    { "index.analysis.tokenizer.literal_trigrams.max_gram": "4" },
    { "index.analysis.tokenizer.literal_trigrams.token_chars": ["letter"] },
    { "index.analysis.tokenizer.literal_trigrams.max_gram": undefined },
  ])("refuses drifted trigram analysis on an existing index (%j)", async (drift) => {
    const { fetch, calls } = fake(({ url, method }) => {
      if (url === `${BASE}/`) return json(200, { version: { number: "2.19.1", distribution: "opensearch" } });
      if (method === "GET") return json(200, { [`${INDEX}-v2`]: { settings: { ...v2Settings, ...drift } } });
      return json(400, { error: { type: "resource_already_exists_exception" } });
    });
    await rejects(createOpenSearchSearchIndex({ url: BASE, indexVersion: 2, numberOfShards: 4, fetch }).ensureSchema(),
      "schema_mismatch", "literal_trigram_analysis");
    expect(calls.filter(call => call.method === "PUT").map(call => call.url)).toEqual([`${BASE}/${INDEX}-v2`]);
  });

  it.each([
    { name: "missing tokens", body: {} },
    { name: "a whole input token", body: { tokens: [{ token: "a ?😀b", position: 0 }] } },
    { name: "a position gap", body: { tokens: [probeTokens[0], probeTokens[1], { token: "?😀b", position: 3 }] } },
    { name: "a changed token", body: { tokens: [probeTokens[0], { token: " ?x", position: 1 }, probeTokens[2]] } },
  ])("refuses $name from the analyzer probe despite matching settings", async ({ body }) => {
    const { fetch, calls } = fake(({ url, method }) => {
      if (url === `${BASE}/`) return json(200, { version: { number: "2.19.1", distribution: "opensearch" } });
      if (method === "GET") return json(200, { [`${INDEX}-v2`]: { settings: v2Settings } });
      if (url.endsWith("/_analyze")) return json(200, body);
      return json(400, { error: { type: "resource_already_exists_exception" } });
    });
    await rejects(createOpenSearchSearchIndex({ url: BASE, indexVersion: 2, numberOfShards: 4, fetch }).ensureSchema(),
      "schema_mismatch", "literal_trigram_analysis");
    expect(calls.filter(call => call.method === "PUT").map(call => call.url)).toEqual([`${BASE}/${INDEX}-v2`]);
  });

  it.each([["opensearch", "2.14.0"], ["elasticsearch", "7.8.0"]] as const)(
    "fails before writes on an older %s version", async (dialect, number) => {
      const { fetch, calls } = fake(() => json(200, { version: { number, distribution: dialect } }));
      await rejects(createOpenSearchSearchIndex({ url: BASE, dialect, indexVersion: 2, fetch }).ensureSchema(),
        "unsupported", "wildcard_field_version");
      expect(calls.map(call => call.method)).toEqual(["GET"]);
    },
  );

  it("uses indexed wildcard fields and positional trigrams in a single v2 query", async () => {
    const { fetch, calls } = fake(() => json(200, { hits: { hits: [] } }));
    const a = createOpenSearchSearchIndex({ url: BASE, indexVersion: 2, fetch });
    for (const q of ["literal*?\\", "İ".repeat(500)]) {
      await a.query({ tenant, q, order: "asc", limit: 1, excludeSessionIds: ["partial"] });
    }
    const fields = OPENSEARCH_V2_MAPPINGS.properties;
    const short = JSON.parse(calls[0]!.body!).query.bool;
    expect(short.filter.slice(0, 2)).toEqual([{ term: { org_id: "org-a" } }, { term: { workspace_id: "ws-a" } }]);
    expect(short.must_not).toEqual([{ terms: { session_id: ["partial"] } }]);
    expect(short.filter[2].bool.should[0].wildcard.content_prefix_folded.value).toBe(wildcardLiteral("literal*?\\"));
    expect(calls).toHaveLength(2);
    for (const call of calls) {
      expect(call.url).toContain(`/${INDEX}-v2/_search`);
      expect(call.body).not.toContain('"script"');
    }
    const wildcardFields = [...calls[0]!.body!.matchAll(/"wildcard":\{"([^"]+)"/g)].map(match => match[1]!);
    expect(wildcardFields).toHaveLength(2);
    for (const field of wildcardFields) expect(fields[field as keyof typeof fields].type).toBe("wildcard");
    const long = JSON.parse(calls[1]!.body!).query.bool.filter[2].bool.should;
    const phrase = { query: "i̇".repeat(500), analyzer: "literal_trigrams" };
    expect(long).toEqual([{ match_phrase: { content_trigrams: phrase } }, { match_phrase: { title_trigrams: phrase } }]);
  });

  it("exactTrigrams (v2): an exact q of 3+ code points is the trigram phrase; shorter q keeps the wildcard; off is unchanged", async () => {
    const { fetch, calls } = fake(() => json(200, { hits: { hits: [] } }));
    const on = createOpenSearchSearchIndex({ url: BASE, indexVersion: 2, exactTrigrams: true, fetch });
    for (const q of ["Needle", "abc", "a😀", "ab", "a😀b"]) await on.query({ tenant, q, order: "desc", limit: 1 });
    const should = (i: number) => JSON.parse(calls[i]!.body!).query.bool.filter[2].bool.should;
    const phrase = (query: string) => [{ match_phrase: { content_trigrams: { query, analyzer: "literal_trigrams" } } }, { match_phrase: { title_trigrams: { query, analyzer: "literal_trigrams" } } }];
    expect(should(0)).toEqual(phrase("needle"));
    expect(should(1)).toEqual(phrase("abc"));
    // Two code points (one astral): no trigram, so the wildcard stays.
    expect(should(2)[0].wildcard.content_prefix_folded.value).toBe(wildcardLiteral("a😀"));
    expect(should(3)[0].wildcard.content_prefix_folded.value).toBe(wildcardLiteral("ab"));
    expect(should(4)).toEqual(phrase("a😀b"));
    // Relevance mode is untouched by the knob.
    await on.query({ tenant, q: "needle", mode: "relevance", order: "desc", limit: 1 });
    expect(calls[5]!.body).not.toContain("content_trigrams");
    const off = fake(() => json(200, { hits: { hits: [] } }));
    await createOpenSearchSearchIndex({ url: BASE, indexVersion: 2, fetch: off.fetch }).query({ tenant, q: "Needle", order: "desc", limit: 1 });
    expect(JSON.parse(off.calls[0]!.body!).query.bool.filter[2].bool.should[0].wildcard.content_prefix_folded.value).toBe(wildcardLiteral("needle"));
  });

  it("exactTrigrams is refused on v1 and when not a boolean; the env knob is strict and needs index version 2", () => {
    const err = (f: () => unknown) => { try { f(); } catch (e) { return e; } return undefined; };
    expect((err(() => createOpenSearchSearchIndex({ url: BASE, exactTrigrams: true })) as SearchIndexError).detail).toBe("exact_trigrams_needs_v2");
    expect((err(() => createOpenSearchSearchIndex({ url: BASE, indexVersion: 2, exactTrigrams: "yes" as never })) as SearchIndexError).detail).toBe("exact_trigrams");
    const env = { SEARCH_INDEX_OPENSEARCH_URL: BASE, SEARCH_INDEX_OPENSEARCH_INDEX_VERSION: "2" };
    expect(openSearchConfigFromInput({ env: { ...env, SEARCH_INDEX_OPENSEARCH_EXACT_TRIGRAMS: "true" } }).exactTrigrams).toBe(true);
    expect(openSearchConfigFromInput({ env: { ...env, SEARCH_INDEX_OPENSEARCH_EXACT_TRIGRAMS: "false" } }).exactTrigrams).toBeUndefined();
    expect(openSearchConfigFromInput({ env }).exactTrigrams).toBeUndefined();
    expect(() => openSearchConfigFromInput({ env: { ...env, SEARCH_INDEX_OPENSEARCH_EXACT_TRIGRAMS: "1" } })).toThrow(/must be true or false/);
    expect(() => openSearchConfigFromInput({ env: { SEARCH_INDEX_OPENSEARCH_URL: BASE, SEARCH_INDEX_OPENSEARCH_EXACT_TRIGRAMS: "true" } })).toThrow(/needs SEARCH_INDEX_OPENSEARCH_INDEX_VERSION=2/);
  });

  it("erases both physical copies, accepts a missing secondary, and targets v2 for exact deletes", async () => {
    const { fetch, calls } = fake(call => call.url.includes(`/${INDEX}/`)
      ? json(404, { error: { type: "index_not_found_exception" } })
      : json(200, { deleted: 1, version_conflicts: 0, failures: [] }));
    const a = createOpenSearchSearchIndex({ url: BASE, indexVersion: 2, fetch });
    const scope = { ...tenant, source: "codex", sessionIds: ["s"] };
    await a.eraseScope(scope);
    await a.deleteEvents(tenant, [syntheticDoc({ ...tenant, sessionId: "s" })]);
    expect(calls.map(call => new URL(call.url).pathname)).toEqual([
      `/${INDEX}-v2/_delete_by_query`, `/${INDEX}/_delete_by_query`, `/${INDEX}-v2/_delete_by_query`,
    ]);
    expect(calls[0]!.body).toBe(calls[1]!.body);
    const denied = createOpenSearchSearchIndex({ url: BASE, indexVersion: 2, fetch: fake(call =>
      call.url.includes(`/${INDEX}/`) ? json(403, { error: { reason: "private" } }) : json(200, { deleted: 0 })).fetch });
    await rejects(denied.eraseScope(scope), "unavailable", "http_403");
  });
});

describe("opensearch per-hop trace (SearchCallContext.trace)", () => {
  const credentials = async () => ({ accessKeyId: "AKIDEXAMPLE", secretAccessKey: "sekret", sessionToken: "tok" });
  const hits = () => json(200, { timed_out: false, _shards: { failed: 0 }, hits: { hits: [] } });

  it("names every hop of a signed query in order, and done after the reply is parsed", async () => {
    const phases: SearchHopPhase[] = [];
    const adapter = createOpenSearchSearchIndex({ url: "https://search.example.com", fetch: fake(hits).fetch, auth: { kind: "sigv4", region: "us-west-2", credentials } });
    await adapter.query({ tenant, order: "asc", limit: 5 }, { trace: { hop: (p) => phases.push(p) } });
    expect(phases).toEqual(["credentials", "sign", "gate", "send", "body", "parse", "done"]);
    for (const p of phases) expect(SEARCH_HOP_PHASES).toContain(p);
  });

  it("unsigned: no credentials or sign hop", async () => {
    const phases: SearchHopPhase[] = [];
    await createOpenSearchSearchIndex({ url: BASE, fetch: fake(hits).fetch }).query({ tenant, order: "asc", limit: 5 }, { trace: { hop: (p) => phases.push(p) } });
    expect(phases).toEqual(["gate", "send", "body", "parse", "done"]);
  });

  it("a failure leaves the hop it failed in open: send on a hung fetch aborted by the caller, credentials on a credential failure", async () => {
    const phases: SearchHopPhase[] = [];
    const hung: FetchLike = (_url, init) => new Promise((_, reject) => init.signal!.addEventListener("abort", () => reject(new DOMException("aborted", "AbortError"))));
    const controller = new AbortController();
    const pending = createOpenSearchSearchIndex({ url: BASE, fetch: hung }).query({ tenant, order: "asc", limit: 5 }, { signal: controller.signal, trace: { hop: (p) => phases.push(p) } });
    await new Promise((r) => setTimeout(r, 5));
    controller.abort();
    await rejects(pending, "aborted");
    expect(phases).toEqual(["gate", "send"]);

    const failed: SearchHopPhase[] = [];
    const failing = createOpenSearchSearchIndex({ url: "https://search.example.com", fetch: fake(hits).fetch, auth: { kind: "sigv4", region: "us-west-2", credentials: async () => { throw new Error("credential-endpoint-detail"); } } });
    await rejects(failing.query({ tenant, order: "asc", limit: 5 }, { trace: { hop: (p) => failed.push(p) } }), "unavailable", "credentials");
    expect(failed).toEqual(["credentials"]);
  });

  it("reports the engine's own took to the trace (integers only), even for a partial reply it then refuses", async () => {
    const seen: number[] = [];
    const trace = { hop: () => {}, took: (ms: number) => seen.push(ms) };
    const reply = (body: unknown) => fake(() => json(200, body)).fetch;
    await createOpenSearchSearchIndex({ url: BASE, fetch: reply({ took: 42, hits: { hits: [] } }) }).query({ tenant, order: "asc", limit: 5 }, { trace });
    await rejects(createOpenSearchSearchIndex({ url: BASE, fetch: reply({ took: 8001, timed_out: true, hits: { hits: [] } }) }).query({ tenant, order: "asc", limit: 5 }, { trace }), "unavailable", "partial_results");
    for (const took of [1.5, -1, "42", null]) await createOpenSearchSearchIndex({ url: BASE, fetch: reply({ took, hits: { hits: [] } }) }).query({ tenant, order: "asc", limit: 5 }, { trace });
    expect(seen).toEqual([42, 8001]);
  });

  it("no trace: unchanged (the request shape is the same either way)", async () => {
    const plain = fake(hits), traced = fake(hits);
    await createOpenSearchSearchIndex({ url: BASE, fetch: plain.fetch }).query({ tenant, order: "asc", limit: 5 });
    await createOpenSearchSearchIndex({ url: BASE, fetch: traced.fetch }).query({ tenant, order: "asc", limit: 5 }, { trace: { hop: () => {} } });
    expect(traced.calls).toEqual(plain.calls);
  });
});

describe("the read API's workspace search body (v1, 90-day window, skip-mode exclusions)", () => {
  it("is one _search on the one index, one bounded must_not, and the exact-literal wildcard pair; the exclusion list does not grow with the window", async () => {
    const day = 86_400_000, now = Date.parse("2026-12-23T10:39:00Z");
    const excluded = Array.from({ length: 1000 }, (_, i) => `session-${String(i).padStart(28, "0")}`);
    const bodies: Record<string, unknown>[] = [];
    for (const days of [1, 90]) {
      const { fetch, calls } = fake(() => json(200, { hits: { hits: [] } }));
      await createOpenSearchSearchIndex({ url: BASE, fetch }).query({ tenant, q: "Live Session Sync", sinceMs: now - days * day, order: "desc", limit: 50, excludeSessionIds: excluded });
      expect(calls).toHaveLength(1);
      expect(calls[0]!.url).toBe(`${BASE}/${INDEX}/_search`);
      expect(calls[0]!.body!.length).toBeLessThan(48 * 1024);
      bodies.push(JSON.parse(calls[0]!.body!));
    }
    const [narrow, wide] = bodies as any[];
    expect(wide.track_total_hits).toBe(false);
    expect(wide.size).toBe(51);
    expect(wide.query.bool.must_not).toEqual([{ terms: { session_id: excluded } }]);
    expect(wide.query.bool.filter[3]).toEqual({ bool: { should: [
      { wildcard: { content_prefix_folded: { value: "*live session sync*" } } },
      { wildcard: { task_title_folded: { value: "*live session sync*" } } },
    ], minimum_should_match: 1 } });
    // Only the range differs between a 1-day and a 90-day search.
    expect({ ...wide.query.bool, filter: wide.query.bool.filter.filter((f: any) => !f.range) })
      .toEqual({ ...narrow.query.bool, filter: narrow.query.bool.filter.filter((f: any) => !f.range) });
  });
});
