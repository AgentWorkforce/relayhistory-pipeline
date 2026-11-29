/**
 * T144 (slot 20261105062520, Pipeline ruling 252479239501221888 option B): the session_brief_arm_on_index trigger
 * reached through the ACTUAL legacy producer (src/hoopdb/index.ts upsertRawPointer, the HoopDb indexer) on PGlite
 * with every migration, with the indexer's own env-gated armWakeup OFF (brief: null) so every arm seen is the
 * trigger's. Inspects the committed arm identity (session_brief_arms) and the wakeup due time, and shows that an
 * equal (refused) write, a disabled gate and a rolled-back write leave arm state unchanged, with changed versus
 * retained etags. The canonical publish path is exercised on real PostgreSQL (publication.postgres.test.ts).
 */
import { afterEach, describe, expect, setDefaultTimeout, test } from "bun:test";
import type { PGlite } from "@electric-sql/pglite";
import { hoopDbSessionIndex, sqlBriefProducerArmed } from "../../hoopdb/index.ts";
import { database, hoopDb, KEY, tempStore, transcript } from "./harness.ts";

setDefaultTimeout(120_000);
const open: PGlite[] = [];
afterEach(async () => { for (const pg of open.splice(0)) await pg.close(); });

const user = (text: string) => ({ type: "user", timestamp: "2026-10-29T10:00:00.000Z", message: { role: "user", content: text } });
const MANIFEST_KEY = "v1/k/manifest.json"; // the legacy key: one fixed path per session location

async function setup(legacy: { idleSeconds: number; maxWaitSeconds: number } | null = null) {
  const pg = await database();
  open.push(pg);
  const store = tempStore();
  let current: { manifest: unknown; etag: string | undefined } | undefined;
  const reader = { bucket: "b", read: async () => current } as never;
  const queue = { backend: "memory", send: async () => {}, sendBatch: async () => {} } as never;
  /** Runs just before the legacy indexer's exclusivity check (to flip controls between the upsert and the check). */
  const hooks: { beforeCheck?: () => Promise<void> } = {};
  const base = hoopDb(pg);
  const db = { ...base, query: async (text: string, params?: unknown[]) => {
    if (hooks.beforeCheck && text.includes("session_brief_armed_v1($1")) { const h = hooks.beforeCheck; hooks.beforeCheck = undefined; await h(); }
    return base.query(text as never, params as never);
  } } as typeof base;
  const index = hoopDbSessionIndex({ db, reader, queue, current: () => undefined, brief: legacy });
  /** The legacy producer indexes one manifest revision, as the S3 notification consumer does. */
  const upload = async (revision: number, etag: string | undefined) => {
    const manifest = await transcript(store, [user(`turn ${revision}`)], { revision });
    current = { manifest, etag };
    await index.upsertRawPointer(
      { traceId: manifest.trace_id, workspaceId: KEY.workspaceId, harness: KEY.harness, sessionId: KEY.sessionId, machineId: "m-1",
        manifestKey: MANIFEST_KEY, scrubbed: true } as never,
      { traceId: manifest.trace_id, orgId: KEY.orgId, workspaceId: KEY.workspaceId } as never,
    );
  };
  const enable = async (global: boolean, workspace: boolean) => {
    await pg.exec("DELETE FROM sessions.session_intel_controls WHERE feature = 'brief'");
    await pg.query("INSERT INTO sessions.session_intel_controls (scope, feature, enabled, updated_by) VALUES ('global','brief',$1,'test')", [global]);
    await pg.query(`INSERT INTO sessions.session_intel_controls (scope, org_id, workspace_id, feature, enabled, updated_by)
      VALUES ('workspace',$1,$2,'brief',$3,'test')`, [KEY.orgId, KEY.workspaceId, workspace]);
  };
  const arms = async () => (await pg.query<{ revision: string; key: string; sha_ok: boolean; etag: string | null; ended: boolean }>(
    `SELECT a.armed_revision::text AS revision, a.armed_key AS key, a.armed_sha = s.content_sha256 AS sha_ok,
            a.armed_etag AS etag, a.armed_ended AS ended
       FROM sessions.session_brief_arms a JOIN sessions.session_index s USING (org_id, workspace_id, harness, session_id, machine_id)`)).rows;
  const wakeup = async () => (await pg.query<{ generation: string; due_s: number; pending_eq_evidence: boolean }>(
    `SELECT generation::text, round(extract(epoch FROM due_at - pending_since))::int AS due_s,
            pending_since = evidence_at AS pending_eq_evidence FROM sessions.session_brief_wakeups`)).rows;
  const stored = async () => (await pg.query<{ revision: string; etag: string | null }>(
    "SELECT revision::text, manifest_etag AS etag FROM sessions.session_index")).rows;
  /** The arm record as stored, independent of the current pointer. */
  const raw = async () => (await pg.query("SELECT armed_revision::text, armed_key, encode(armed_sha,'hex') AS sha, armed_etag, armed_ended FROM sessions.session_brief_arms")).rows;
  return { pg, upload, enable, arms, raw, wakeup, stored, hooks };
}

describe("T144 arm trigger through the actual legacy producer (HoopDb indexer)", () => {
  test("gate off (default, global only, workspace only, both off): each increasing write applies and nothing arms", async () => {
    const s = await setup();
    await s.upload(1, "e1"); // default: no control rows
    expect(await s.stored()).toEqual([{ revision: "1", etag: "e1" }]);
    // Each gated write RAISES the revision, so the trigger fires and only the gate keeps it from arming.
    let revision = 1;
    for (const [g, w] of [[true, false], [false, true], [false, false]] as const) {
      await s.enable(g, w);
      revision += 1;
      await s.upload(revision, `e${revision}`);
      expect(await s.stored(), `global=${g} workspace=${w}`).toEqual([{ revision: String(revision), etag: `e${revision}` }]);
      expect(await s.arms(), `global=${g} workspace=${w}`).toEqual([]);
      expect(await s.wakeup(), `global=${g} workspace=${w}`).toEqual([]);
    }
    // The same increasing sequence with both on arms: the controls above, not the writes, decided.
    await s.enable(true, true);
    await s.upload(revision + 1, `e${revision + 1}`);
    expect(await s.arms()).toEqual([{ revision: String(revision + 1), key: MANIFEST_KEY, sha_ok: true, etag: `e${revision + 1}`, ended: false }]);
  });

  test("first commit arms its identity; first-brief due is pending + 8 s; an equal replay is refused and changes nothing", async () => {
    const s = await setup();
    await s.enable(true, true);
    await s.upload(1, "e1");
    expect(await s.arms()).toEqual([{ revision: "1", key: MANIFEST_KEY, sha_ok: true, etag: "e1", ended: false }]);
    expect(await s.wakeup()).toEqual([{ generation: "1", due_s: 8, pending_eq_evidence: true }]);
    const before = [await s.arms(), await s.wakeup()];
    await s.upload(1, "e1"); // the same revision again: the fenced upsert is refused, the trigger never fires
    expect([await s.arms(), await s.wakeup()]).toEqual(before);
  });

  test("changed versus retained etag: a NULL incoming etag keeps the stored one, arms ordinarily, unprovable", async () => {
    const s = await setup();
    await s.enable(true, true);
    await s.upload(1, "e1");
    await s.upload(2, undefined); // the store reported no etag
    expect(await s.stored()).toEqual([{ revision: "2", etag: "e1" }]); // the writer retained revision 1's
    expect(await s.arms()).toEqual([{ revision: "2", key: MANIFEST_KEY, sha_ok: true, etag: null, ended: false }]);
    expect((await s.wakeup())[0]!.generation).toBe("2");
    await s.upload(3, "e3"); // a changed etag is provable
    expect(await s.arms()).toEqual([{ revision: "3", key: MANIFEST_KEY, sha_ok: true, etag: "e3", ended: false }]);
    expect((await s.wakeup())[0]!).toEqual({ generation: "3", due_s: 8, pending_eq_evidence: false }); // first brief: pending + 8 s kept
  });

  test("a rolled-back producer transaction leaves arm and wakeup state unchanged", async () => {
    const s = await setup();
    await s.enable(true, true);
    await s.upload(1, "e1");
    const before = [await s.arms(), await s.wakeup(), await s.stored()];
    await s.pg.exec("BEGIN");
    await s.upload(2, "e2");
    expect((await s.arms())[0]!.revision).toBe("2"); // armed inside the writer's transaction...
    await s.pg.exec("ROLLBACK");
    expect([await s.arms(), await s.wakeup(), await s.stored()]).toEqual(before); // ...and gone with it
  });

  test("a refresh (a brief exists) is due at LEAST(now + 600 s, pending + 3600 s); disabling the gate stops further arms", async () => {
    const s = await setup();
    await s.enable(true, true);
    await s.upload(1, "e1");
    await s.pg.query(`INSERT INTO sessions.session_briefs (org_id, workspace_id, harness, session_id, status, revision, title, description,
        brief_revision, brief_source_revisions, brief_fingerprint, scrub_ruleset, scrub_version, prompt_version, engine_version, model, generated_at)
      VALUES ($1,$2,$3,$4,'ready',1,'a title','a description',1,'{}',repeat('a',64),'relayhistory-scrub',1,'session-summary-v2','session-summary-v2:96bulls-v1','gpt-5.6-luna',now())`,
      [KEY.orgId, KEY.workspaceId, KEY.harness, KEY.sessionId]);
    await s.pg.exec("DELETE FROM sessions.session_brief_wakeups"); // the first brief ran
    await s.upload(2, "e2");
    expect(await s.wakeup()).toEqual([{ generation: "1", due_s: 600, pending_eq_evidence: true }]);
    await s.enable(true, false);
    const before = [await s.raw(), await s.wakeup()];
    await s.upload(3, "e3");
    expect((await s.stored())[0]!.revision).toBe("3");
    expect([await s.raw(), await s.wakeup()]).toEqual(before); // the arm record stays at revision 2
  });

  test("a tombstone erases the arm record and does not arm; a later live revision re-arms fresh", async () => {
    const s = await setup();
    await s.enable(true, true);
    await s.upload(1, "e1");
    await s.pg.exec("UPDATE sessions.session_index SET deleted_at = now(), revision = revision + 1"); // an erase raising revision
    expect(await s.arms()).toEqual([]);
    expect(await s.wakeup()).toEqual([]);
    await s.upload(5, "e5"); // a newer live revision revives the row: a fresh record
    expect(await s.arms()).toEqual([{ revision: "5", key: MANIFEST_KEY, sha_ok: true, etag: "e5", ended: false }]);
    expect(await s.wakeup()).toEqual([{ generation: "1", due_s: 8, pending_eq_evidence: true }]);
  });
});

describe("T144 exclusive producer selection (Pipeline 252594828513476608): exactly one producer arms", () => {
  const LEGACY = { idleSeconds: 600, maxWaitSeconds: 3_600 }; // the supported legacy producer (SESSION_BRIEF_ENABLED)

  test("coexistence: legacy producer on AND SQL controls on, the actual first pointer write is generation 1, due +8 s", async () => {
    const s = await setup(LEGACY);
    await s.enable(true, true);
    await s.upload(1, "e1");
    expect(await s.wakeup()).toEqual([{ generation: "1", due_s: 8, pending_eq_evidence: true }]); // not 2 / +600 s
    expect(await s.arms()).toEqual([{ revision: "1", key: MANIFEST_KEY, sha_ok: true, etag: "e1", ended: false }]);
    await s.upload(2, "e2"); // the next revision: still one arm per commit, the first-brief bound kept
    expect(await s.wakeup()).toEqual([{ generation: "2", due_s: 8, pending_eq_evidence: false }]);
    expect(await sqlBriefProducerArmed(hoopDb(s.pg), { org_id: KEY.orgId, workspace_id: KEY.workspaceId, harness: KEY.harness, session_id: KEY.sessionId, machine_id: "m-1" }, 2)).toBe(true);
    expect(await sqlBriefProducerArmed(hoopDb(s.pg), { org_id: KEY.orgId, workspace_id: KEY.workspaceId, harness: KEY.harness, session_id: KEY.sessionId, machine_id: "m-1" }, 3)).toBe(false); // a later commit is not recorded yet
  });

  test("legacy only (controls off or partial): the supported legacy behaviour is unchanged, due +600 s, no arm record", async () => {
    for (const [g, w] of [[false, false], [true, false], [false, true]] as const) {
      const s = await setup(LEGACY);
      if (g || w) await s.enable(g, w);
      await s.upload(1, "e1");
      expect(await s.wakeup(), `global=${g} workspace=${w}`).toEqual([{ generation: "1", due_s: 600, pending_eq_evidence: true }]);
      expect(await s.arms()).toEqual([]);
      expect(await sqlBriefProducerArmed(hoopDb(s.pg), { org_id: KEY.orgId, workspace_id: KEY.workspaceId, harness: KEY.harness, session_id: KEY.sessionId, machine_id: "m-1" }, 1)).toBe(false);
    }
  });

  test("SQL only (legacy producer off): the trigger alone arms, generation 1, due +8 s", async () => {
    const s = await setup(null);
    await s.enable(true, true);
    await s.upload(1, "e1");
    expect(await s.wakeup()).toEqual([{ generation: "1", due_s: 8, pending_eq_evidence: true }]);
  });

  test("controls flipped OFF between the trigger's arm and the check: still exactly one arm (no double arm)", async () => {
    const s = await setup(LEGACY);
    await s.enable(true, true);
    s.hooks.beforeCheck = () => s.enable(false, false);
    await s.upload(1, "e1");
    expect(s.hooks.beforeCheck).toBeUndefined(); // the flip really ran between the upsert and the check
    expect(await s.wakeup()).toEqual([{ generation: "1", due_s: 8, pending_eq_evidence: true }]);
  });

  test("controls flipped ON between the upsert and the check: the trigger did not arm, so the legacy arm runs (no lost arm)", async () => {
    const s = await setup(LEGACY);
    s.hooks.beforeCheck = () => s.enable(true, true);
    await s.upload(1, "e1");
    expect(s.hooks.beforeCheck).toBeUndefined(); // the flip really ran between the upsert and the check
    expect(await s.arms()).toEqual([]);
    expect(await s.wakeup()).toEqual([{ generation: "1", due_s: 600, pending_eq_evidence: true }]);
  });

  test("an older schema without 062520's function: the check is false and the legacy producer arms as before", async () => {
    const s = await setup(LEGACY);
    await s.pg.exec(`DROP TRIGGER session_brief_arm_on_index ON sessions.session_index;
      DROP FUNCTION sessions.session_brief_arm_on_index(); DROP FUNCTION sessions.session_brief_armed_v1(text, text, text, text, text, bigint);`);
    expect(await sqlBriefProducerArmed(hoopDb(s.pg), { org_id: KEY.orgId, workspace_id: KEY.workspaceId, harness: KEY.harness, session_id: KEY.sessionId, machine_id: "m-1" }, 1)).toBe(false);
    await s.upload(1, "e1");
    expect(await s.wakeup()).toEqual([{ generation: "1", due_s: 600, pending_eq_evidence: true }]);
  });
});
