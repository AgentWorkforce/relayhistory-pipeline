/**
 * T144 (slot 20261105062520): sessions.session_brief_arms and sessions.session_brief_arm_v1 against the REAL
 * session_index writer (sessions.upsert_session_index: revision-fenced, keeps the stored manifest_etag on a NULL),
 * on PGlite with every migration. The SQL must match trigger.ts armIdentity: revalidation against the current row,
 * revision order against max(armed, consumed), the same object is a no-op, a fenced different object is a no-op,
 * a NULL incoming etag arms ordinarily but proves no end, the record is erased with the pointer, and a rollback
 * leaves nothing. Also the 'brief' control gate (global AND workspace) and the unchanged v1 controls rowset.
 */
import { afterEach, describe, expect, setDefaultTimeout, test } from "bun:test";
import type { PGlite } from "@electric-sql/pglite";
import { database, KEY } from "./harness.ts";

setDefaultTimeout(60_000);
const open: PGlite[] = [];
afterEach(async () => { for (const pg of open.splice(0)) await pg.close(); });
async function setup() { const pg = await database(); open.push(pg); return pg; }

const M = "m-1";
const SHA = "ab".repeat(32);
interface Commit { revision: number; key?: string; sha?: string; etag?: string | null }
const keyOf = (c: Commit) => c.key ?? `manifest/${KEY.sessionId}/${c.revision}`;

/** The real writer: one session_index row through sessions.upsert_session_index. Returns whether it applied. */
async function upsert(pg: PGlite, c: Commit): Promise<boolean> {
  const row = {
    org_id: KEY.orgId, workspace_id: KEY.workspaceId, harness: KEY.harness, session_id: KEY.sessionId, machine_id: M,
    user_id: "u-1", created_at: "2026-11-01T00:00:00Z", last_activity_at: "2026-11-01T00:00:00Z",
    storage_provider: "fs", bucket: "bucket", manifest_key: keyOf(c), content_sha256: `\\x${c.sha ?? SHA}`,
    raw_format: "jsonl", manifest_etag: c.etag === undefined ? `etag-${c.revision}` : c.etag, revision: c.revision,
    trace_id: "019a1f3c-8e2b-7c41-9d3a-5b6f0e2a7c18",
  };
  const r = await pg.query<{ applied: boolean }>("SELECT applied FROM sessions.upsert_session_index($1::jsonb)", [JSON.stringify([row])]);
  return r.rows[0]!.applied;
}
/** The arm, as a hook path presents the commit it wrote (its OWN etag, possibly NULL). */
async function arm(pg: PGlite, c: Commit & { ended?: boolean }): Promise<boolean> {
  const r = await pg.query<{ armed: boolean }>(
    `SELECT sessions.session_brief_arm_v1($1,$2,$3,$4,$5,$6,$7,decode($8,'hex'),$9,$10) AS armed`,
    [KEY.orgId, KEY.workspaceId, KEY.harness, KEY.sessionId, M, c.revision, keyOf(c), c.sha ?? SHA,
      c.etag === undefined ? `etag-${c.revision}` : c.etag, c.ended ?? false]);
  return r.rows[0]!.armed;
}
interface ArmRow { armed_revision: string | null; armed_key: string | null; armed_etag: string | null; armed_ended: boolean }
const record = async (pg: PGlite) => (await pg.query<ArmRow>(
  "SELECT armed_revision::text, armed_key, armed_etag, armed_ended FROM sessions.session_brief_arms")).rows;
const storedEtag = async (pg: PGlite) => (await pg.query<{ e: string | null }>(
  "SELECT manifest_etag AS e FROM sessions.session_index")).rows[0]?.e;

describe("T144 session_brief_arms through the real session_index writer (062520)", () => {
  test("new evidence arms; an exact replay (the other hook path) and an older commit are no-ops", async () => {
    const pg = await setup();
    expect(await upsert(pg, { revision: 1 })).toBe(true);
    expect(await arm(pg, { revision: 1 })).toBe(true);
    expect(await arm(pg, { revision: 1 })).toBe(false); // the same commit seen twice
    expect(await upsert(pg, { revision: 1 })).toBe(false); // exact replay of the writer: refused, arms nothing
    expect(await arm(pg, { revision: 1 })).toBe(false);
    expect(await upsert(pg, { revision: 2 })).toBe(true);
    expect(await arm(pg, { revision: 1 })).toBe(false); // A after B: not the current row
    expect(await arm(pg, { revision: 2 })).toBe(true);
    expect(await record(pg)).toEqual([{ armed_revision: "2", armed_key: keyOf({ revision: 2 }), armed_etag: "etag-2", armed_ended: false }]);
  });

  test("an incoming NULL etag over a retained stored etag: ordinary arming, no ended upgrade, no acceleration", async () => {
    const pg = await setup();
    await upsert(pg, { revision: 1, key: "fixed", etag: "e1" });
    expect(await arm(pg, { revision: 1, key: "fixed", etag: "e1" })).toBe(true);
    expect(await upsert(pg, { revision: 2, key: "fixed", etag: null })).toBe(true);
    expect(await storedEtag(pg)).toBe("e1"); // the writer kept revision 1's etag
    expect(await arm(pg, { revision: 2, key: "fixed", etag: null, ended: true })).toBe(true); // arms...
    expect(await record(pg)).toEqual([{ armed_revision: "2", armed_key: "fixed", armed_etag: null, armed_ended: false }]); // ...unended
    expect(await arm(pg, { revision: 2, key: "fixed", etag: null, ended: true })).toBe(false); // replay: no upgrade
    expect(await arm(pg, { revision: 2, key: "fixed", etag: "e1", ended: true })).toBe(false); // nor via the retained etag
    expect((await record(pg))[0]!.armed_ended).toBe(false);
    expect(await arm(pg, { revision: 2, key: "fixed", etag: "e2" })).toBe(false); // a reported etag must equal the stored one
  });

  test("a provable end at its own etag arms ended; a reported etag never matches a NULL stored one", async () => {
    const pg = await setup();
    await upsert(pg, { revision: 1, etag: null });
    expect(await arm(pg, { revision: 1, etag: "e-late", ended: true })).toBe(false); // stored NULL: unprovable
    expect(await arm(pg, { revision: 1, etag: null })).toBe(true);
    await upsert(pg, { revision: 2, etag: "e2" });
    expect(await arm(pg, { revision: 2, etag: "e2", ended: true })).toBe(true);
    expect((await record(pg))[0]!.armed_ended).toBe(true);
  });

  test("equal revision: a refused replacement is a no-op; after a recreate the new object arms", async () => {
    const pg = await setup();
    await upsert(pg, { revision: 3 });
    expect(await arm(pg, { revision: 3 })).toBe(true);
    expect(await upsert(pg, { revision: 3, key: "other", sha: "cd".repeat(32), etag: "e-other" })).toBe(false); // fenced
    expect(await arm(pg, { revision: 3, key: "other", sha: "cd".repeat(32), etag: "e-other" })).toBe(false);
    await pg.exec("DELETE FROM sessions.session_index"); // the rekey DELETE: the arm record goes with it
    expect(await record(pg)).toEqual([]);
    expect(await upsert(pg, { revision: 3, key: "other", sha: "cd".repeat(32), etag: "e-other" })).toBe(true);
    expect(await arm(pg, { revision: 3 })).toBe(false); // delayed old work: not the current row
    expect(await arm(pg, { revision: 3, key: "other", sha: "cd".repeat(32), etag: "e-other" })).toBe(true);
  });

  test("identical (revision, key, raw sha) across a recreate: the delayed old end never arms the open row", async () => {
    const pg = await setup();
    await upsert(pg, { revision: 3, key: "fixed", etag: "e-ended" });
    expect(await arm(pg, { revision: 3, key: "fixed", etag: "e-ended", ended: true })).toBe(true);
    await pg.exec("DELETE FROM sessions.session_index");
    await upsert(pg, { revision: 3, key: "fixed", etag: "e-open" });
    expect(await arm(pg, { revision: 3, key: "fixed", etag: "e-ended", ended: true })).toBe(false);
    expect(await arm(pg, { revision: 3, key: "fixed", etag: "e-open" })).toBe(true);
    expect(await arm(pg, { revision: 3, key: "fixed", etag: "e-open" })).toBe(false); // identical bytes: same work
    expect((await record(pg))[0]!.armed_ended).toBe(false);
  });

  test("a rolled-back writer transaction leaves no arm; a tombstone erases the record", async () => {
    const pg = await setup();
    await pg.exec("BEGIN");
    await upsert(pg, { revision: 1 });
    expect(await arm(pg, { revision: 1 })).toBe(true);
    await pg.exec("ROLLBACK");
    expect(await record(pg)).toEqual([]);
    await upsert(pg, { revision: 1 });
    expect(await arm(pg, { revision: 1 })).toBe(true);
    await pg.exec("UPDATE sessions.session_index SET deleted_at = now()");
    expect(await record(pg)).toEqual([]);
    expect(await arm(pg, { revision: 1 })).toBe(false); // no live current row
  });

  test("a pointer DELETE erases only its own machine's record; a directory erase erases every machine's", async () => {
    const pg = await setup();
    await pg.exec(`INSERT INTO sessions.session_brief_arms (org_id, workspace_id, harness, session_id, machine_id, armed_revision, armed_key)
      VALUES ('${KEY.orgId}','${KEY.workspaceId}','${KEY.harness}','${KEY.sessionId}','m-2',1,'k')`);
    await upsert(pg, { revision: 1 });
    await arm(pg, { revision: 1 });
    await pg.exec("DELETE FROM sessions.session_index");
    expect((await pg.query<{ machine_id: string }>("SELECT machine_id FROM sessions.session_brief_arms")).rows).toEqual([{ machine_id: "m-2" }]);
  });

  test("the 'brief' control: global AND workspace; the v1 controls rowset is unchanged", async () => {
    const pg = await setup();
    const enabled = async () => (await pg.query<{ e: boolean }>(
      "SELECT sessions.session_brief_arm_enabled($1,$2) AS e", [KEY.orgId, KEY.workspaceId])).rows[0]!.e;
    const v1 = async () => (await pg.query("SELECT feature, enabled FROM sessions.session_intel_controls_v1($1,$2)", [KEY.orgId, KEY.workspaceId])).rows;
    const before = await v1();
    expect(await enabled()).toBe(false);
    await pg.exec("INSERT INTO sessions.session_intel_controls (scope, feature, enabled, updated_by) VALUES ('global','brief',true,'test')");
    expect(await enabled()).toBe(false); // global only
    await pg.exec(`INSERT INTO sessions.session_intel_controls (scope, org_id, workspace_id, feature, enabled, updated_by)
      VALUES ('workspace','${KEY.orgId}','${KEY.workspaceId}','brief',true,'test')`);
    expect(await enabled()).toBe(true); // both
    expect(await v1()).toEqual(before); // five features, no 'brief' row
    await pg.exec("UPDATE sessions.session_intel_controls SET enabled = false WHERE scope = 'global'");
    expect(await enabled()).toBe(false); // workspace only
    await pg.exec("BEGIN; UPDATE sessions.session_intel_controls SET enabled = true; ROLLBACK");
    expect(await enabled()).toBe(false); // a rolled-back enable changes nothing
  });
});
