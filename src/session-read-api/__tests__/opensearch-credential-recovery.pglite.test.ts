import { expect, test } from "bun:test";
import { PGlite } from "@electric-sql/pglite";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { createOpenSearchSearchComposition } from "../../shared/opensearch-composition.ts";
import { composeSearchService } from "../../shared/search-composition.ts";
import { createReadApi } from "../app.ts";
import type { TenantRunner } from "../liveness.ts";
import type { Liveness } from "../page.ts";

test("a stalled Pod Identity refresh fails one search but does not strand later OpenSearch pages", async () => {
  let credentialCalls = 0;
  let searches = 0;
  const server = createServer((req, res) => {
    if (req.url === "/credentials") {
      credentialCalls++;
      if (credentialCalls === 1) return; // Deliberately never answers; the production composition must abort it.
      res.setHeader("content-type", "application/json");
      res.end(JSON.stringify({ AccessKeyId: "AK", SecretAccessKey: "SK", Expiration: "2030-01-01T00:00:00Z" }));
    } else if (req.url === "/relayhistory-transcript-events/_search") {
      searches++;
      res.setHeader("content-type", "application/json");
      res.end(JSON.stringify({ timed_out: false, _shards: { failed: 0 }, hits: { hits: [] } }));
    } else {
      res.writeHead(404).end();
    }
  });
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  const endpoint = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  const db = new PGlite();
  try {
    await db.exec(`CREATE SCHEMA sessions;
      CREATE TABLE sessions.session_index(org_id text,workspace_id text,harness text,session_id text,canonical_session_id text,deleted_at timestamptz);
      CREATE TABLE sessions.session_directory(org_id text,workspace_id text,harness text,session_id text,event_projection_epoch bigint,event_projection_ready boolean);
      INSERT INTO sessions.session_index VALUES('org-a','ws-a','codex','s1',NULL,NULL);
      INSERT INTO sessions.session_directory VALUES('org-a','ws-a','codex','s1',1,true);`);
    const reader: TenantRunner = (org, workspace, work) =>
      db.transaction(async tx => {
        await tx.query("SELECT set_config('bulls96_read.org_id',$1,true),set_config('bulls96_read.workspace_id',$2,true)", [org, workspace]);
        return work(tx);
      });
    const env = {
      SEARCH_INDEX_BACKEND: "opensearch", SEARCH_INDEX_OPENSEARCH_URL: endpoint,
      SEARCH_INDEX_OPENSEARCH_AUTH: "sigv4", SEARCH_INDEX_OPENSEARCH_AWS_REGION: "us-west-2",
      AWS_CONTAINER_CREDENTIALS_FULL_URI: `${endpoint}/credentials`,
    };
    const composition = createOpenSearchSearchComposition({ env, backendId: "test-opensearch", fromMs: 0 });
    const adapter = composeSearchService(composition, { env }, "reader", reader);
    const state = adapter.state as typeof adapter.state & { ensureSchema(owner: typeof db): Promise<void> };
    await state.ensureSchema(db);
    await db.transaction(tx => state.record(tx, { orgId: "org-a", workspaceId: "ws-a", harness: "codex", sessionId: "s1" },
      { revision: 1, rows: 1, complete: true, at: new Date(), canonicalSessionId: "s1" }));
    const liveness: Liveness = {
      async erased() { return new Set(); },
      async livePointerSessions() { return new Set(); },
      async sessionStart() { return { pointers: 1, live: 1, createdAtMs: 1 }; },
    };
    const app = createReadApi({ adapter, liveness, completeSinceMs: 0, searchSkipsPartialSessions: true,
      verify: async () => ({ orgId: "org-a", workspaceId: "ws-a", userId: "u", scopes: ["rth:read"] }), log: () => {} });
    const get = () => app.request("/v1/events?workspace=ws-a&q=needle&limit=10", { headers: { authorization: "Bearer synthetic" } });
    expect((await get()).status).toBe(503);
    expect(searches).toBe(0);
    expect((await get()).status).toBe(200);
    expect(searches).toBe(1);
    expect(credentialCalls).toBe(2);
  } finally {
    await db.close();
    server.closeAllConnections();
    await new Promise<void>(resolve => server.close(() => resolve()));
  }
}, 12_000);
