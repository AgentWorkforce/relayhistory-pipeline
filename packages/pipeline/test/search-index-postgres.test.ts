import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { URL } from "node:url";
import { PGlite } from "@electric-sql/pglite";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import { describe, expect, it } from "vitest";
import { searchIndexConformance, syntheticDoc } from "../src/search-index/conformance.js";
import {
  TENANT_SETTINGS_SQL,
  createPostgresSearchIndex,
  likeLiteral,
  planScopeReconcile,
  positionOf,
  type SqlClient,
  type TenantSqlRunner,
} from "../src/search-index/index.js";

/** One PGlite transaction per tenant call, with the tenant settings bound. */
function pgliteTenants(db: PGlite): TenantSqlRunner {
  return (orgId, workspaceId, work) =>
    db.transaction(async (tx) => {
      await tx.query(TENANT_SETTINGS_SQL, [orgId, workspaceId]);
      return work(tx as unknown as SqlClient);
    });
}

// In-process PGlite with pg_trgm (no database service). CI's pg-proof job
// also runs this file against real PostgreSQL 15/16/17 via
// SEARCH_CONFORMANCE_PG_URL (search-index-postgres-real.test.ts).
searchIndexConformance("postgres (pglite + pg_trgm)", async () => {
  const db = new PGlite({ extensions: { pg_trgm } });
  await db.exec("CREATE EXTENSION IF NOT EXISTS pg_trgm");
  return { adapter: createPostgresSearchIndex({ client: db as unknown as SqlClient, tenantRunner: pgliteTenants(db) }), dispose: () => db.close() };
});

describe("postgres search index specifics", () => {
  it("keeps distinct reconcile identities separate when fields contain separators", () => {
    const desired = syntheticDoc({ orgId: "o", kind: "a\u001fb", eventId: "c" });
    const stored = syntheticDoc({ orgId: "o", kind: "a", eventId: "b\u001fc" });
    expect(planScopeReconcile([desired], [stored], { complete: true })).toEqual({
      upserts: [desired],
      deletes: [{ ...positionOf(stored), workspaceId: stored.workspaceId }],
    });
    expect(planScopeReconcile([desired], [stored], { complete: false })).toEqual({
      upserts: [desired], deletes: [],
    });
  });

  it("escapes LIKE metacharacters", () => {
    expect(likeLiteral("100%_\\x")).toBe("%100\\%\\_\\\\x%");
  });

  it("refuses unsafe identifiers and a missing pg_trgm", async () => {
    const db = new PGlite();
    expect(() => createPostgresSearchIndex({ client: db as unknown as SqlClient, schema: 'x"; drop' })).toThrow();
    const adapter = createPostgresSearchIndex({ client: db as unknown as SqlClient });
    await expect(adapter.ensureSchema()).rejects.toMatchObject({ code: "schema_missing" });
    expect(await adapter.health()).toEqual({ ok: false, code: "schema_missing" });
    await db.close();
  });

  it("the query's q predicates match the trigram index expressions", async () => {
    // Guards the normalized search columns: if the
    // query and index drifted, no plan could use the index. Which index the
    // planner picks for a tenant-filtered query is a cost decision on real stats.
    const db = new PGlite({ extensions: { pg_trgm } });
    await db.exec("CREATE EXTENSION IF NOT EXISTS pg_trgm");
    const adapter = createPostgresSearchIndex({ client: db as unknown as SqlClient, tenantRunner: pgliteTenants(db) });
    await adapter.ensureSchema();
    const docs = Array.from({ length: 2000 }, (_, i) =>
      syntheticDoc({ orgId: "o", workspaceId: "w", eventId: `p${i}`, tsMs: i, content: `row ${i} filler text ${i * 7919}` }),
    );
    for (let i = 0; i < docs.length; i += 1000) await adapter.upsert(docs.slice(i, i + 1000));
    await db.exec("ANALYZE search_index.transcript_events");
    await db.exec("SET enable_seqscan = off");
    const plan = await db.query<{ "QUERY PLAN": string }>(
      `EXPLAIN SELECT 1 FROM search_index.transcript_events
        WHERE coalesce(content_search_folded, content_prefix_folded) LIKE '%needle%' ESCAPE '\\' OR task_title_folded LIKE '%needle%' ESCAPE '\\'`,
    );
    const text = plan.rows.map((r) => r["QUERY PLAN"]).join("\n");
    expect(text).toContain("transcript_events_search_folded_trgm");
    expect(text).toContain("transcript_events_title_trgm");
    await db.close();
  });

  it("upgrades existing rows, preserves Unicode exact matching and restores the legacy schema on rollback", async () => {
    const name = "20261204201052_transcript_search_relevance";
    const up = readFileSync(new URL(`../../../supabase/migrations/${name}.sql`, import.meta.url), "utf8");
    const down = readFileSync(new URL(`../../../supabase/rollbacks/${name}.down.sql`, import.meta.url), "utf8");
    const db = new PGlite({ extensions: { pg_trgm } });
    try {
      await db.exec("CREATE EXTENSION pg_trgm; CREATE SCHEMA sessions; CREATE TABLE sessions.__96bulls_migrations(name text PRIMARY KEY, sha256 text NOT NULL); CREATE ROLE search_consumer_runtime NOLOGIN; ALTER DEFAULT PRIVILEGES REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC");
      const adapter = createPostgresSearchIndex({ client: db as unknown as SqlClient, tenantRunner: pgliteTenants(db) });
      await adapter.ensureSchema();
      const doc = syntheticDoc({ orgId: "legacy", content: `${"X".repeat(4094)}ΟΣΑ ${"filler ".repeat(420)}İ marker` });
      await adapter.upsert([doc]);
      await db.exec(`DROP TRIGGER invalidate_transcript_search_folded ON search_index.transcript_events;
        ALTER TABLE search_index.transcript_events DROP COLUMN content_search_folded, DROP COLUMN content_search_vector;
        DROP FUNCTION search_index.invalidate_transcript_search_folded_v1();
        DROP FUNCTION search_index.transcript_search_vector_v1(text,text,text,text[],text[])`);
      await db.exec(`BEGIN;
${up}
COMMIT;`);
      const applied = `upstream:${name}.sql`;
      await db.query("INSERT INTO sessions.__96bulls_migrations VALUES ($1,$2)", [applied, createHash("sha256").update(up).digest("hex")]);
      const base = { tenant: { orgId: doc.orgId, workspaceId: doc.workspaceId }, limit: 1, order: "asc" as const, maxContentChars: 1 };
      await db.exec(`GRANT USAGE ON SCHEMA search_index TO search_consumer_runtime;
        GRANT SELECT, INSERT, UPDATE ON search_index.transcript_events TO search_consumer_runtime;`);
      await expect(adapter.query({ ...base, q: "İ MARKER" })).rejects.toMatchObject({ detail: "folded_content_backfill_required" });
      const explain = await db.transaction(async tx => {
        await tx.exec("SET LOCAL ROLE search_consumer_runtime; SET LOCAL enable_seqscan = off");
        await tx.query(TENANT_SETTINGS_SQL, [base.tenant.orgId, base.tenant.workspaceId]);
        return tx.query<{ "QUERY PLAN": string }>(
          `EXPLAIN SELECT 1 FROM search_index.transcript_events
           WHERE org_id = $1 AND workspace_id = $2 AND content_search_folded IS NULL AND char_length(content) > 4096 LIMIT 1`,
          [base.tenant.orgId, base.tenant.workspaceId],
        );
      });
      expect(explain.rows.map(row => row["QUERY PLAN"]).join("\n")).toContain("transcript_events_search_fold_pending");
      expect((await adapter.query({ ...base, q: "İ MARKER", excludeSessionIds: [doc.sessionId] })).hits).toEqual([]);
      expect(await adapter.backfillFoldedContent({ ...base.tenant, workspaceId: "another" })).toBe(0);
      expect(await adapter.backfillFoldedContent(base.tenant)).toBe(1);
      expect(await adapter.backfillFoldedContent(base.tenant)).toBe(0);
      expect((await adapter.query({ ...base, q: "İ MARKER" })).hits.map(hit => hit.content)).toEqual(["X"]);
      expect((await adapter.query({ ...base, q: "ος" })).hits).toEqual([]);
      expect((await adapter.query({ ...base, q: "οσα" })).hits).toHaveLength(1);
      expect((await adapter.query({ ...base, q: "marker", mode: "relevance" })).hits).toHaveLength(1);
      expect((await adapter.query({ ...base, tenant: { ...base.tenant, orgId: "other" }, q: "marker", mode: "relevance" })).hits).toEqual([]);
      await adapter.upsert([{ ...doc, version: doc.version + 1 }]);
      // A v1 writer changes the original body while leaving the new column alone.
      const revised = `${"x".repeat(4100)} replacement`;
      await db.transaction(async tx => {
        await tx.exec("SET LOCAL ROLE search_consumer_runtime");
        await tx.query(TENANT_SETTINGS_SQL, [base.tenant.orgId, base.tenant.workspaceId]);
        await tx.query("UPDATE search_index.transcript_events SET content = $1, content_prefix_folded = left($1, 4096)", [revised]);
      });
      await expect(adapter.query({ ...base, q: "marker" })).rejects.toMatchObject({ detail: "folded_content_backfill_required" });
      expect(await adapter.backfillFoldedContent(base.tenant)).toBe(1);
      expect((await adapter.query({ ...base, q: "marker" })).hits).toEqual([]);
      expect((await adapter.query({ ...base, q: "replacement" })).hits).toHaveLength(1);
      expect((await adapter.query({ ...base, q: "replacement", mode: "relevance" })).hits).toHaveLength(1);
      // Rewriting the same normalized text through the new writer keeps it ready.
      await adapter.upsert([{ ...doc, version: doc.version + 2, content: revised.toUpperCase() }]);
      expect((await adapter.query({ ...base, q: "replacement" })).hits).toHaveLength(1);
      await adapter.ensureSchema();
      await db.exec(down);
      const data = await db.query<{ content: string }>("SELECT content FROM search_index.transcript_events");
      expect(data.rows[0]?.content).toBe(revised.toUpperCase());
      expect((await db.query("SELECT name FROM sessions.__96bulls_migrations")).rows).toEqual([]);
      await expect(db.query("SELECT content_search_folded FROM search_index.transcript_events")).rejects.toMatchObject({ code: "42703" });
    } finally {
      await db.close();
    }
  });

  it("binds excludeSessionIds as one text[] parameter, never in the SQL text, and only when non-empty", async () => {
    const db = new PGlite({ extensions: { pg_trgm } });
    await db.exec("CREATE EXTENSION IF NOT EXISTS pg_trgm");
    const seen: { text: string; params: unknown[] }[] = [];
    const capturing: TenantSqlRunner = (orgId, workspaceId, work) =>
      db.transaction(async (tx) => {
        await tx.query(TENANT_SETTINGS_SQL, [orgId, workspaceId]);
        return work({ query: (text: string, params?: unknown[]) => { seen.push({ text, params: params ?? [] }); return tx.query(text, params); } } as unknown as SqlClient);
      });
    const adapter = createPostgresSearchIndex({ client: db as unknown as SqlClient, tenantRunner: capturing });
    await adapter.ensureSchema();
    await adapter.upsert([syntheticDoc({ orgId: "org-a", sessionId: "s-keep", eventId: "k" }), syntheticDoc({ orgId: "org-a", sessionId: "s-stale'; --", eventId: "x" })]);
    const tenant = { orgId: "org-a", workspaceId: "ws-a" };
    const select = () => seen.filter((s) => s.text.includes("ORDER BY")).at(-1)!;
    seen.length = 0;
    const page = await adapter.query({ tenant, order: "asc", limit: 10, excludeSessionIds: ["s-stale'; --"] });
    expect(page.hits.map((h) => h.eventId)).toEqual(["k"]);
    const { text, params } = select();
    expect(text).toMatch(/session_id <> ALL\(\$\d+::text\[\]\)/);
    expect(text).not.toContain("s-stale");
    expect(params).toContainEqual(["s-stale'; --"]);
    // Absent or empty: the statement and parameters are exactly those without the field.
    seen.length = 0;
    await adapter.query({ tenant, order: "asc", limit: 10 });
    const plain = select();
    seen.length = 0;
    await adapter.query({ tenant, order: "asc", limit: 10, excludeSessionIds: [] });
    expect(select()).toEqual(plain);
    expect(plain.text).not.toContain("ALL(");
    await db.close();
  });

  it("a client outside a transaction never silently erases, deletes or reads nothing: it throws tenant_unbound", async () => {
    // The tenant settings are transaction-local; in autocommit they lapse
    // before the next statement, and under forced RLS a DELETE would match
    // nothing and report success. Each call must throw instead.
    const db = new PGlite({ extensions: { pg_trgm } });
    await db.exec("CREATE EXTENSION IF NOT EXISTS pg_trgm");
    const bare = createPostgresSearchIndex({ client: db as unknown as SqlClient });
    const bound = createPostgresSearchIndex({ client: db as unknown as SqlClient, tenantRunner: pgliteTenants(db) });
    await bare.ensureSchema();
    const doc = syntheticDoc({ orgId: "org-a", sessionId: "sa", content: "erasable" });
    const tenant = { orgId: "org-a", workspaceId: doc.workspaceId };
    const scope = { ...tenant, source: doc.source, sessionIds: ["sa"] };
    const count = async () => Number((await db.query<{ n: string }>("SELECT count(*)::text AS n FROM search_index.transcript_events")).rows[0]!.n);
    await bound.upsert([doc]);
    const unbound = { code: "unavailable", detail: "tenant_unbound" };
    await expect(bare.eraseScope(scope)).rejects.toMatchObject(unbound);
    await expect(bare.deleteEvents(tenant, [positionOf(doc)])).rejects.toMatchObject(unbound);
    await expect(bare.query({ tenant, order: "asc", limit: 1 })).rejects.toMatchObject(unbound);
    await expect(bare.scanFingerprints(scope, { fromMs: 0, limit: 1 })).rejects.toMatchObject(unbound);
    await expect(bare.upsert([{ ...doc, eventId: "other" }])).rejects.toMatchObject(unbound);
    expect(await count()).toBe(1);
    // Inside one transaction the same client binds the tenant and erases.
    await db.transaction(async (tx) => {
      await createPostgresSearchIndex({ client: tx as unknown as SqlClient }).eraseScope(scope);
    });
    expect(await count()).toBe(0);
    await db.close();
  });

  it("a delete that removed fewer rows than it saw, or an erase that leaves a scope row, throws delete_incomplete", async () => {
    // Inert fixture client: the settings check holds; only the counts differ.
    const answer = (erase: { present: number; deleted: number }, left: number): SqlClient => ({
      async query<T>(text: string) {
        const rows = text.startsWith("WITH present AS") ? [{ bound: true, ...erase }]
          : text.includes("AS bound, count(*)") ? [{ bound: true, n: left }]
          : text.includes("AS bound") ? [{ bound: true }] : [];
        return { rows: rows as T[] };
      },
    });
    const doc = syntheticDoc({ orgId: "org-a", sessionId: "sa" });
    const scope = { orgId: "org-a", workspaceId: doc.workspaceId, source: doc.source, sessionIds: ["sa"] };
    const incomplete = { code: "unavailable", detail: "delete_incomplete", retryable: true };
    await expect(createPostgresSearchIndex({ client: answer({ present: 2, deleted: 1 }, 0) }).eraseScope(scope)).rejects.toMatchObject(incomplete);
    await expect(createPostgresSearchIndex({ client: answer({ present: 1, deleted: 1 }, 1) }).eraseScope(scope)).rejects.toMatchObject(incomplete);
    await expect(createPostgresSearchIndex({ client: answer({ present: 1, deleted: 0 }, 0) }).deleteEvents(scope, [positionOf(doc)])).rejects.toMatchObject(incomplete);
    await expect(createPostgresSearchIndex({ client: answer({ present: 1, deleted: 1 }, 0) }).eraseScope(scope)).resolves.toBeUndefined();
  });
});
