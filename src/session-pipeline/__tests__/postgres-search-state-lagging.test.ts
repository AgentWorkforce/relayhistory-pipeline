/**
 * READ_API_LAGGING_AS_COMPLETE's state query (postgres-search-state.ts partials with `lagging`): a stale session is
 * lagging, not partial, only while its newest complete pass is certified lag-safe for exactly the current directory
 * epoch and is young enough; anything else (no certificate, an older certificate, an old pass, a coverage change,
 * an uncertified sibling, no complete pass) stays partial exactly as without the option. The lag-safe columns are
 * added here as the consumer bootstrap adds them (SEARCH_INDEX_LAG_CERTIFY). Synthetic roles and data only.
 */
import { expect, test } from "bun:test";
import { PGlite } from "@electric-sql/pglite";
import { postgresSearchState } from "../postgres-search-state.ts";
import type { TenantRunner } from "../../session-read-api/liveness.ts";

test("lagging: only a fresh certificate for the current epoch answers for a stale session; everything else stays partial", async () => {
  const db = new PGlite();
  const tenant = { orgId: "org-a", workspaceId: "ws-a" };
  const scope = { ...tenant, harness: "codex", sessionId: "s1" };
  try {
    await db.exec(`CREATE SCHEMA sessions;
      CREATE TABLE sessions.session_index(org_id text,workspace_id text,harness text,session_id text,canonical_session_id text,deleted_at timestamptz);
      CREATE TABLE sessions.session_directory(org_id text,workspace_id text,harness text,session_id text,event_projection_epoch bigint,event_projection_ready boolean);
      CREATE ROLE lag_state_reader;
      INSERT INTO sessions.session_index VALUES('org-a','ws-a','codex','s1',NULL,NULL);
      INSERT INTO sessions.session_directory VALUES('org-a','ws-a','codex','s1',3,true);`);
    const reader: TenantRunner = (org, workspace, work) => db.transaction(async (tx) => {
      await tx.exec("SET LOCAL ROLE lag_state_reader");
      await tx.query("SELECT set_config('bulls96_read.org_id',$1,true),set_config('bulls96_read.workspace_id',$2,true)", [org, workspace]);
      return work(tx);
    });
    const state = postgresSearchState({ reader, backendId: "postgres-v1", fromMs: 0 });
    await state.ensureSchema(db);
    // As the consumer bootstrap adds them (SEARCH_INDEX_LAG_CERTIFY, postgres-search-state.ts LAG_CERTIFY_COLUMNS).
    await db.exec(`ALTER TABLE search_index.projection_state ADD COLUMN IF NOT EXISTS last_complete_epoch bigint, ADD COLUMN IF NOT EXISTS last_complete_at timestamptz,
      ADD COLUMN IF NOT EXISTS last_complete_sources jsonb, ADD COLUMN IF NOT EXISTS lag_safe_epoch bigint, ADD COLUMN IF NOT EXISTS lag_safe_at timestamptz`);
    await db.exec("GRANT USAGE ON SCHEMA sessions,search_index TO lag_state_reader; GRANT SELECT ON ALL TABLES IN SCHEMA sessions,search_index TO lag_state_reader");
    const lag = { lagging: { maxAgeMs: 15 * 60_000 } };
    const check = (sessionId?: string, limit = 1000) => state.partials(tenant, { sessionId, limit, ...lag });
    const record = (complete: boolean) => db.transaction((tx) => state.record(tx, scope, { revision: 1, rows: 1, complete, at: new Date(), canonicalSessionId: "s1" }));
    const certify = (lastEpoch: number | null, lagEpoch: number | null, agoMs = 0) =>
      db.query(`UPDATE search_index.projection_state SET last_complete_epoch=$1, last_complete_at=now() - make_interval(secs => $3::double precision / 1000), lag_safe_epoch=$2, lag_safe_at=now()`, [lastEpoch, lagEpoch, agoMs]);
    const epoch = (n: number) => db.query("UPDATE sessions.session_directory SET event_projection_epoch=$1, event_projection_ready=false WHERE session_id='s1'", [n]);

    // Off: the shape and answer are unchanged (no lagging key).
    expect(await state.partials(tenant, { limit: 1000 })).toEqual({ sessions: ["s1"], overflow: false });
    expect(await check()).toEqual({ sessions: ["s1"], lagging: [], overflow: false });
    await record(true);
    expect(await check()).toEqual({ sessions: [], lagging: [], overflow: false }); // complete and current: neither
    // A new upload moves the epoch: partial until certified.
    await epoch(4);
    expect(await check()).toEqual({ sessions: ["s1"], lagging: [], overflow: false });
    await certify(3, 4);
    expect(await check()).toEqual({ sessions: [], lagging: ["s1"], overflow: false });
    expect(await check("s1")).toEqual({ sessions: [], lagging: ["s1"], overflow: false });
    // The large lane's claim records the scope owing: still lagging, the certified pass is what answers.
    await db.exec("UPDATE search_index.projection_state SET complete=false");
    expect((await check()).lagging).toEqual(["s1"]);
    // Another upload outruns the certificate.
    await epoch(5);
    expect(await check()).toEqual({ sessions: ["s1"], lagging: [], overflow: false });
    // Certified for 5, but the complete pass is older than the max age.
    await certify(3, 5, 16 * 60_000);
    expect((await check()).sessions).toEqual(["s1"]);
    await certify(3, 5, 60_000);
    expect((await check()).lagging).toEqual(["s1"]);
    // No complete pass recorded (certificate without one): partial.
    await certify(null, 5);
    expect((await check()).sessions).toEqual(["s1"]);
    await certify(3, 5);
    // A coverage floor change: partial.
    expect((await postgresSearchState({ reader, backendId: "postgres-v1", fromMs: 1 }).partials(tenant, { limit: 1000, ...lag })).sessions).toEqual(["s1"]);
    // A second live pointer of the same canonical session whose own state is not certified: the session is partial.
    await db.exec("INSERT INTO sessions.session_index VALUES('org-a','ws-a','codex','s1-alias','s1',NULL)");
    expect(await check()).toEqual({ sessions: ["s1"], lagging: [], overflow: false });
    await db.exec("DELETE FROM sessions.session_index WHERE session_id='s1-alias'");
    expect((await check()).lagging).toEqual(["s1"]);
    // Lagging sessions count towards the cap: never a silent truncation.
    await db.exec("INSERT INTO sessions.session_index VALUES('org-a','ws-a','codex','s2',NULL,NULL)");
    expect(await check(undefined, 1)).toMatchObject({ overflow: true });
    // A bad max age is refused.
    await expect(state.partials(tenant, { limit: 10, lagging: { maxAgeMs: 0 } })).rejects.toThrow("search state query invalid");
  } finally {
    await db.close();
  }
});

/**
 * Review major 2: event_projection_epoch is a per-directory-row counter (from 0, +1 per change). After a canonical
 * change the pointer's directory row is the NEW canonical's, whose epoch can equal the certificate's; the certificate
 * was proved for the old canonical's row, so the session must be partial, never lagging.
 */
test("lagging: after a canonical change whose new directory row has an equal epoch, the session is not lagging", async () => {
  const db = new PGlite();
  const tenant = { orgId: "org-a", workspaceId: "ws-a" };
  try {
    await db.exec(`CREATE SCHEMA sessions;
      CREATE TABLE sessions.session_index(org_id text,workspace_id text,harness text,session_id text,canonical_session_id text,deleted_at timestamptz);
      CREATE TABLE sessions.session_directory(org_id text,workspace_id text,harness text,session_id text,event_projection_epoch bigint,event_projection_ready boolean);
      CREATE ROLE lag_state_reader2;
      INSERT INTO sessions.session_index VALUES('org-a','ws-a','codex','s1',NULL,NULL);
      INSERT INTO sessions.session_directory VALUES('org-a','ws-a','codex','s1',5,false);`);
    const reader: TenantRunner = (org, workspace, work) => db.transaction(async (tx) => {
      await tx.exec("SET LOCAL ROLE lag_state_reader2");
      await tx.query("SELECT set_config('bulls96_read.org_id',$1,true),set_config('bulls96_read.workspace_id',$2,true)", [org, workspace]);
      return work(tx);
    });
    const state = postgresSearchState({ reader, backendId: "postgres-v1", fromMs: 0 });
    await state.ensureSchema(db);
    await db.exec(`ALTER TABLE search_index.projection_state ADD COLUMN IF NOT EXISTS last_complete_epoch bigint, ADD COLUMN IF NOT EXISTS last_complete_at timestamptz,
      ADD COLUMN IF NOT EXISTS last_complete_sources jsonb, ADD COLUMN IF NOT EXISTS lag_safe_epoch bigint, ADD COLUMN IF NOT EXISTS lag_safe_at timestamptz`);
    await db.exec("GRANT USAGE ON SCHEMA sessions,search_index TO lag_state_reader2; GRANT SELECT ON ALL TABLES IN SCHEMA sessions,search_index TO lag_state_reader2");
    const lag = { lagging: { maxAgeMs: 15 * 60_000 } };
    // A pass completed for s1 at epoch 3, certified lag-safe for s1's epoch 5.
    await db.transaction((tx) => state.record(tx, { ...tenant, harness: "codex", sessionId: "s1" }, { revision: 1, rows: 1, complete: false, at: new Date(), canonicalSessionId: "s1" }));
    await db.query("UPDATE search_index.projection_state SET last_complete_epoch=3, last_complete_at=now(), lag_safe_epoch=5, lag_safe_at=now()");
    expect(await state.partials(tenant, { limit: 1000, ...lag })).toEqual({ sessions: [], lagging: ["s1"], overflow: false });
    // The pointer is rewritten under canonical c2, whose own directory row's counter is also at 5.
    await db.exec(`UPDATE sessions.session_index SET canonical_session_id='c2' WHERE session_id='s1';
      INSERT INTO sessions.session_directory VALUES('org-a','ws-a','codex','c2',5,false);`);
    expect(await state.partials(tenant, { limit: 1000, ...lag })).toEqual({ sessions: ["c2"], lagging: [], overflow: false });
    expect(await state.partials(tenant, { sessionId: "c2", limit: 1000, ...lag })).toEqual({ sessions: ["c2"], lagging: [], overflow: false });
  } finally {
    await db.close();
  }
});
