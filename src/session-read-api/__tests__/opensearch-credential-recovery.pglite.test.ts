import { expect, test } from "bun:test";
import { PGlite } from "@electric-sql/pglite";
import { createOpenSearchSearchIndex } from "@rhc/search-index/opensearch.ts";
import { postgresSearchState } from "../../session-pipeline/postgres-search-state.ts";
import { podIdentityCredentials } from "../../shared/locker.ts";
import { createReadApi } from "../app.ts";
import type { Liveness } from "../page.ts";

test("a stalled Pod Identity refresh fails one search but does not strand later OpenSearch pages", async () => {
  const db = new PGlite();
  try {
    await db.exec(`CREATE SCHEMA sessions;
      CREATE TABLE sessions.session_index(org_id text,workspace_id text,harness text,session_id text,canonical_session_id text,deleted_at timestamptz);
      CREATE TABLE sessions.session_directory(org_id text,workspace_id text,harness text,session_id text,event_projection_epoch bigint,event_projection_ready boolean);
      INSERT INTO sessions.session_index VALUES('org-a','ws-a','codex','s1',NULL,NULL);
      INSERT INTO sessions.session_directory VALUES('org-a','ws-a','codex','s1',1,true);`);
    const state = postgresSearchState({ backendId: "test-opensearch", fromMs: 0, reader: (org, workspace, work) =>
      db.transaction(async tx => {
        await tx.query("SELECT set_config('bulls96_read.org_id',$1,true),set_config('bulls96_read.workspace_id',$2,true)", [org, workspace]);
        return work(tx);
      }) });
    await state.ensureSchema(db);
    await db.transaction(tx => state.record(tx, { orgId: "org-a", workspaceId: "ws-a", harness: "codex", sessionId: "s1" },
      { revision: 1, rows: 1, complete: true, at: new Date(), canonicalSessionId: "s1" }));
    let credentialCalls = 0;
    const credentialsEndpoint = (async () => {
      credentialCalls++;
      if (credentialCalls === 1) return new Promise<Response>(() => {});
      return new Response(JSON.stringify({ AccessKeyId: "AK", SecretAccessKey: "SK", Expiration: "2030-01-01T00:00:00Z" }));
    }) as typeof fetch;
    const env = { AWS_CONTAINER_CREDENTIALS_FULL_URI: "http://169.254.170.23/v1/credentials" };
    let searches = 0;
    const index = createOpenSearchSearchIndex({
      url: "https://search.example.test", auth: { kind: "sigv4", region: "us-west-2", credentials: () => podIdentityCredentials(env, credentialsEndpoint, 5) },
      fetch: async (url) => {
        expect(url).toContain("relayhistory-transcript-events/_search");
        searches++;
        return new Response(JSON.stringify({ timed_out: false, _shards: { failed: 0 }, hits: { hits: [] } }));
      },
    });
    const liveness: Liveness = {
      async erased() { return new Set(); },
      async livePointerSessions() { return new Set(); },
      async sessionStart() { return { pointers: 1, live: 1, createdAtMs: 1 }; },
    };
    const app = createReadApi({ adapter: { index, state }, liveness, completeSinceMs: 0, searchSkipsPartialSessions: true,
      verify: async () => ({ orgId: "org-a", workspaceId: "ws-a", userId: "u", scopes: ["rth:read"] }), log: () => {} });
    const get = () => app.request("/v1/events?workspace=ws-a&q=needle&limit=10", { headers: { authorization: "Bearer synthetic" } });
    expect((await get()).status).toBe(503);
    expect(searches).toBe(0);
    expect((await get()).status).toBe(200);
    expect(searches).toBe(1);
    expect(credentialCalls).toBe(2);
  } finally {
    await db.close();
  }
}, 30_000);
