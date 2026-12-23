import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { searchIndexConformance, syntheticDoc } from "../src/search-index/conformance.js";
import { matchesQuery, positionOf, type SearchIndexAdapter } from "../src/search-index/contracts.js";
import { OPENSEARCH_V2_MAPPINGS, WILDCARD_MAX_LITERAL_BYTES, createOpenSearchSearchIndex, type OpenSearchDialect } from "../src/search-index/opensearch.js";

// Real OpenSearch / Elasticsearch run of the shared suite. Skipped unless
// SEARCH_INDEX_OPENSEARCH_TEST_URL names a disposable, unauthenticated server
// (the opensearch-proof workflow's container, or a local one).
// SEARCH_INDEX_OPENSEARCH_TEST_DIALECT selects opensearch (default) or
// elasticsearch. Each run uses its own index prefix and deletes its index.
const url = process.env.SEARCH_INDEX_OPENSEARCH_TEST_URL;
const dialect = (process.env.SEARCH_INDEX_OPENSEARCH_TEST_DIALECT || "opensearch") as OpenSearchDialect;
const label = `${dialect} (real server)`;

function disposable(v2: { exactTrigrams?: boolean } = {}) {
  const prefix = `conformance-${process.pid}-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 6)}`;
  const config = { url: url!, dialect, indexPrefix: prefix, requestTimeoutMs: 60_000 };
  const adapter = createOpenSearchSearchIndex({ ...config, indexVersion: 2, ...v2 });
  const legacy = createOpenSearchSearchIndex(config);
  return {
    adapter, legacy, name: `${prefix}-transcript-events-v2`,
    dispose: async () => {
      for (const suffix of ["", "-v2"]) {
        await fetch(`${url!.replace(/\/+$/, "")}/${prefix}-transcript-events${suffix}`, { method: "DELETE" });
      }
    },
  };
}

if (!url) {
  describe.skip("SearchIndexAdapter conformance: opensearch (real)", () => {
    it("needs SEARCH_INDEX_OPENSEARCH_TEST_URL", () => {});
  });
} else {
  searchIndexConformance(label, async () => disposable());
  // SEARCH_INDEX_OPENSEARCH_EXACT_TRIGRAMS: the trigram phrase must answer every exact query exactly as the wildcard does.
  searchIndexConformance(`${label}, exact trigrams`, async () => disposable({ exactTrigrams: true }));

  describe(`opensearch adapter parity beyond the suite: ${label}`, () => {
    let target: ReturnType<typeof disposable>;
    let a: SearchIndexAdapter;
    beforeAll(async () => {
      target = disposable();
      a = target.adapter;
      expect(await a.health()).toEqual({ ok: false, code: "schema_missing" });
      await a.ensureSchema();
    }, 120_000);
    afterAll(async () => {
      await target?.dispose();
    });

    it.each([
      { description: "a keyword tokenizer", tokenizer: { type: "keyword" } },
      { description: "a tokenizer that keeps only letters", tokenizer: { type: "ngram", min_gram: 3, max_gram: 3, token_chars: ["letter"] } },
    ])("rejects an existing index using $description for literal_trigrams", async ({ tokenizer }) => {
      const drifted = disposable();
      try {
        const created = await fetch(`${url!.replace(/\/+$/, "")}/${drifted.name}`, {
          method: "PUT",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({
            settings: {
              index: { gc_deletes: "0s", number_of_shards: 3 },
              analysis: {
                analyzer: { literal_trigrams: { type: "custom", tokenizer: "literal_trigrams" } },
                tokenizer: { literal_trigrams: tokenizer },
              },
            },
            mappings: OPENSEARCH_V2_MAPPINGS,
          }),
        });
        expect(created.ok).toBe(true);
        await expect(drifted.adapter.ensureSchema()).rejects.toMatchObject({
          code: "schema_mismatch", detail: "literal_trigram_analysis",
        });
      } finally {
        await drifted.dispose();
      }
    });

    it("bootstraps v2 alongside v1 and erases both generations", async () => {
      const orgId = "org-coexist";
      const sessionId = "coexist";
      const tenant = { orgId, workspaceId: "ws-a" };
      const doc = syntheticDoc({ ...tenant, sessionId, content: `${"x".repeat(6000)} lateword` });
      await target.legacy.ensureSchema();
      await a.ensureSchema();
      await target.legacy.upsert([doc]);
      await a.upsert([doc]);
      const query = { tenant, q: "lateword", order: "asc" as const, limit: 1 };
      expect((await target.legacy.query(query)).hits).toEqual([]);
      expect((await a.query(query)).hits).toHaveLength(1);
      expect((await a.query({ ...query, mode: "relevance" })).hits).toHaveLength(1);
      await a.eraseScope({ ...tenant, source: doc.source, sessionIds: [sessionId] });
      expect((await target.legacy.query({ ...query, q: undefined })).hits).toEqual([]);
      expect((await a.query({ ...query, q: undefined })).hits).toEqual([]);
    });

    it("matches long literals exactly against a tenant with repetitive near matches", async () => {
      const tenant = { orgId: "org-verify", workspaceId: "ws-a" };
      const q = "x".repeat(500);
      const decoys = Array.from({ length: 33 }, (_, i) =>
        syntheticDoc({ ...tenant, eventId: `decoy-${i}`, tsMs: 100 + i, content: "x".repeat(499) }));
      await a.upsert([...decoys, syntheticDoc({ ...tenant, eventId: "verified", tsMs: 200, content: q })]);
      const page = await a.query({ tenant, q, order: "asc", limit: 1 });
      expect(page.hits.map(hit => hit.eventId)).toEqual(["verified"]);
      expect(page.next).toBeUndefined();
    });

    it("keeps unchanged ranked hits in order when another workspace refreshes", async () => {
      const tenant = { orgId: "org-ranked-refresh", workspaceId: "ws-a" };
      const content = "unicorn calibration";
      await a.upsert(["first", "second"].map(eventId => syntheticDoc({ ...tenant, eventId, content, tsMs: 20 })));
      const query = { tenant, q: content, mode: "relevance" as const, order: "asc" as const, limit: 1 };
      const first = await a.query(query);
      expect(first.hits.map(hit => hit.eventId)).toEqual(["first"]);
      await a.upsert(Array.from({ length: 120 }, (_, i) =>
        syntheticDoc({ ...tenant, workspaceId: "ws-other", eventId: `churn-${i}`, content })));
      const second = await a.query({ ...query, cursor: first.next });
      expect(second.hits.map(hit => hit.eventId)).toEqual(["second"]);
      expect(second.hits[0]?.score).toBe(first.hits[0]?.score);
      expect(second.next).toBeUndefined();
    });

    it("indexes literal trigrams at consecutive positions across punctuation and whitespace", async () => {
      const response = await fetch(`${url!.replace(/\/+$/, "")}/${target.name}/_analyze`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ field: "content_trigrams", text: "a ?😀b" }),
      });
      expect(response.ok).toBe(true);
      const { tokens } = await response.json() as { tokens: { token: string; position: number }[] };
      expect(tokens.map(({ token, position }) => ({ token, position }))).toEqual([
        { token: "a ?", position: 0 },
        { token: " ?😀", position: 1 },
        { token: "?😀b", position: 2 },
      ]);
    });

    it("matches a long interior substring with literal whitespace and wildcard metacharacters", async () => {
      const tenant = { orgId: "org-indexed-punctuation", workspaceId: "ws-a" };
      const q = "a ?*\\\n\tZ".repeat(45);
      await a.upsert([
        syntheticDoc({ ...tenant, eventId: "match", content: `before ${q.toLowerCase()} after` }),
        syntheticDoc({ ...tenant, eventId: "near", content: q.replace("\n", " ") }),
      ]);
      expect((await a.query({ tenant, q, order: "asc", limit: 10 })).hits.map(hit => hit.eventId)).toEqual(["match"]);
    });

    it("re-writes a deleted key at a lower version, as postgres does once a row is gone", async () => {
      const org = `org-${Date.now().toString(36)}-gc`;
      const tenant = { orgId: org, workspaceId: "ws-a" };
      const doc = syntheticDoc({ orgId: org, eventId: "gc", version: 5, content: "five" });
      expect(await a.upsert([doc])).toEqual({ written: 1 });
      expect(await a.upsert([{ ...doc, version: 4, content: "four" }])).toEqual({ written: 0 });
      expect(await a.deleteEvents(tenant, [positionOf(doc)])).toEqual({ deleted: 1 });
      expect(await a.upsert([{ ...doc, version: 1, content: "one" }])).toEqual({ written: 1 });
      expect((await a.query({ tenant, order: "asc", limit: 5 })).hits.map((h) => h.content)).toEqual(["one"]);
    });

    it("matches a 500-character q (one İ) deep in a long title", async () => {
      const org = `org-${Date.now().toString(36)}-win`;
      const tenant = { orgId: org, workspaceId: "ws-a" };
      const title = [...Array(9000)].map((_, i) => String.fromCharCode(65 + ((i * 7) % 26))).join("");
      const doc = syntheticDoc({ orgId: org, eventId: "w", content: "", taskTitle: title });
      await a.upsert([doc]);
      for (const start of [0, 3500, 4000, 7999]) {
        const q = title.slice(start, start + 500).replace(/./, "İ");
        const hits = (await a.query({ tenant, q, order: "asc", limit: 5 })).hits.length;
        expect(hits, `start ${start}`).toBe(matchesQuery(doc, q) ? 1 : 0);
        const plain = title.slice(start, start + 500).toLowerCase();
        expect((await a.query({ tenant, q: plain, order: "asc", limit: 5 })).hits).toHaveLength(1);
      }
    });

    // Repetitive and maximally folded q (500 x U+0130 folds to 1000 code points):
    // the wildcard automata Lucene builds for these are the largest q can produce.
    it("matches repetitive and maximally folded 500-character q like the oracle", async () => {
      const org = `org-${Date.now().toString(36)}-rep`;
      const tenant = { orgId: org, workspaceId: "ws-a" };
      const runs = `${"a".repeat(600)} ${"İ".repeat(600)} ${"ab".repeat(300)}`;
      const docs = [
        // Every run in one window.
        syntheticDoc({ orgId: org, eventId: "rep-short", content: "", taskTitle: runs }),
        // The runs past the early part of a long title.
        syntheticDoc({ orgId: org, eventId: "rep-long", content: "", taskTitle: `${"x".repeat(3800)}${runs}` }),
        // One character short of every run: matches none of them.
        syntheticDoc({ orgId: org, eventId: "rep-near", content: `${"a".repeat(499)}b${"İ".repeat(499)}b${"ab".repeat(249)}`, taskTitle: "" }),
      ];
      expect(await a.upsert(docs)).toEqual({ written: docs.length });
      for (const [name, q] of [["a x 500", "a".repeat(500)], ["İ x 500", "İ".repeat(500)], ["ab x 250", "ab".repeat(250)]] as const) {
        const expected = docs.filter((d) => matchesQuery(d, q)).map((d) => d.eventId).sort();
        expect(expected, `${name} oracle`).toEqual(["rep-long", "rep-short"]);
        const hits = (await a.query({ tenant, q, order: "asc", limit: 10 })).hits.map((h) => h.eventId).sort();
        expect(hits, name).toEqual(expected);
      }
    }, 60_000);

    // The wildcard / verification switch: a repetitive literal exactly at
    // WILDCARD_MAX_LITERAL_BYTES must still compile as a wildcard on the real
    // engine, and one byte more takes the candidate verification path.
    it("matches repetitive q at and just past the wildcard byte bound like the oracle", async () => {
      const org = `org-${Date.now().toString(36)}-bound`;
      const tenant = { orgId: org, workspaceId: "ws-a" };
      const n = WILDCARD_MAX_LITERAL_BYTES;
      const docs = [
        syntheticDoc({ orgId: org, eventId: "b-a", content: `x${"a".repeat(n + 1)}y`, taskTitle: "" }),
        syntheticDoc({ orgId: org, eventId: "b-emoji", content: "", taskTitle: `${"x".repeat(5000)}${"😀".repeat(n / 4 + 1)}` }),
        syntheticDoc({ orgId: org, eventId: "b-near", content: `${"a".repeat(n - 1)}b${"😀".repeat(n / 4 - 1)}`, taskTitle: "" }),
      ];
      expect(await a.upsert(docs)).toEqual({ written: docs.length });
      for (const q of ["a".repeat(n), "A".repeat(n + 1), "😀".repeat(n / 4), "😀".repeat(n / 4 + 1)]) {
        const expected = docs.filter((d) => matchesQuery(d, q)).map((d) => d.eventId).sort();
        expect(expected.length, `${q.length} oracle`).toBe(1);
        const hits = (await a.query({ tenant, q, order: "asc", limit: 10 })).hits.map((h) => h.eventId).sort();
        expect(hits, `${q.slice(0, 2)} x ${[...q].length}`).toEqual(expected);
      }
    }, 60_000);

    it("scans past index.max_result_window (10000) with search_after", async () => {
      const org = `org-${Date.now().toString(36)}-scan`;
      const docs = Array.from({ length: 10_050 }, (_, i) =>
        syntheticDoc({ orgId: org, tsMs: 1_000 + i, eventId: `s${String(i).padStart(5, "0")}`, content: "x", fingerprint: `f${i}` }),
      );
      for (let i = 0; i < docs.length; i += 5000) await a.upsert(docs.slice(i, i + 5000));
      const scope = { orgId: org, workspaceId: "ws-a", source: "claude", sessionIds: ["sess-1"] };
      const all = await a.scanFingerprints(scope, { fromMs: 0, limit: 20_000 });
      expect(all.truncated).toBe(false);
      expect(all.rows).toHaveLength(10_050);
      expect(all.rows.at(-1)!.eventId).toBe("s10049");
      const cut = await a.scanFingerprints(scope, { fromMs: 0, limit: 10_049 });
      expect(cut.truncated).toBe(true);
      expect(cut.rows).toHaveLength(10_049);
      await a.eraseScope(scope);
      expect((await a.scanFingerprints(scope, { fromMs: 0, limit: 10 })).rows).toEqual([]);
    }, 120_000);
  });
}
