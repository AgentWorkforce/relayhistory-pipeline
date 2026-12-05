import { afterAll, beforeAll, expect, test } from "bun:test";
import type { PGlite } from "@electric-sql/pglite";
import { briefConfig } from "../config.ts";
import { briefTick } from "../worker.ts";
import { armWakeup, claimWakeups, recordBrief, sweepFreshUnbriefed } from "../store.ts";
import { briefInputFromCanonical } from "../canonical-input.ts";
import type { CanonicalBriefInput } from "../canonical-input.ts";
import { hoopDbSessionIndex } from "../../hoopdb/index.ts";
import { database, hoopDb, pointer, FakeModel, testConfig, tempStore, transcript, KEY } from "./harness.ts";

let pg: PGlite;
beforeAll(async () => { pg = await database(); }, 60_000);
afterAll(async () => { await pg?.close(); });
const fresh = { lane: "fresh", windowSeconds: 120 } as const;
const backfill = { lane: "backfill", windowSeconds: 120 } as const;
const key = (id: string, workspaceId = KEY.workspaceId) => ({ ...KEY, sessionId: id, workspaceId });

async function clear() {
  await pg.exec("TRUNCATE sessions.session_brief_wakeups, sessions.session_briefs, sessions.session_brief_attempts, sessions.session_directory, sessions.session_index CASCADE");
}

async function seed(id: string, ageSeconds = 0, workspaceId = KEY.workspaceId) {
  const k = key(id, workspaceId);
  await pointer(pg, { key: k });
  // Creation comes from the native manifest start. Backfill may be uploaded/active NOW.
  await pg.query("UPDATE sessions.session_directory SET created_at=now()-make_interval(secs=>$2::integer), last_activity_at=now(), state='active' WHERE session_id=$1", [id, ageSeconds]);
  await armWakeup(hoopDb(pg), k, { idleSeconds: 600, maxWaitSeconds: 3600 });
  return k;
}

const canonicalInput: CanonicalBriefInput = async (_db, k, pointers) => briefInputFromCanonical(k, pointers, {
  exists: true, generation: "a".repeat(64), legacyCoverage: null,
  rows: [
    { table: "convergence_events", row: { source: k.harness, session_id: k.sessionId, event_id: "u", kind: "session_event", type: "user", content: "Investigate the synthetic queue race", ts: "2026-11-09T01:00:00Z" } },
    { table: "convergence_events", row: { source: k.harness, session_id: k.sessionId, event_id: "a", kind: "session_event", type: "assistant", content: "Investigating; the synthetic session remains active", ts: "2026-11-09T01:00:01Z" } },
  ],
});

function tick(lane: "all" | "fresh" | "backfill", model: FakeModel, overrides: Parameters<typeof testConfig>[0] = {}) {
  return briefTick({ reader: {} as never, store: {} as never, transport: model, canonicalInput,
    config: testConfig({ firstSummaryLane: lane, firstSummaryWindowSeconds: 120, sweepSeconds: 5, workspaceIds: [KEY.workspaceId], ...overrides }) });
}

test("defaults preserve the existing lane; opt-in fails closed on malformed settings and legacy input", () => {
  expect(briefConfig({}).firstSummaryLane).toBe("all");
  expect(briefConfig({}).firstSummaryWindowSeconds).toBe(120);
  for (const value of ["", "fast", " fresh "]) expect(() => briefConfig({ SESSION_BRIEF_FIRST_SUMMARY_LANE: value })).toThrow();
  for (const value of ["", "0", "3601", "1.5", "-1", "1e2"]) expect(() => briefConfig({ SESSION_BRIEF_FIRST_SUMMARY_WINDOW_SECONDS: value })).toThrow();
  expect(briefConfig({ SESSION_BRIEF_FIRST_SUMMARY_WINDOW_SECONDS: "3600" }).firstSummaryWindowSeconds).toBe(3600);
  expect(() => briefTick({ reader: {} as never, store: {} as never, transport: null, config: testConfig({ firstSummaryLane: "fresh", sweepSeconds: 5 }) })).toThrow("canonical");
  expect(() => tick("fresh", new FakeModel(), { sweepSeconds: 0 })).toThrow("positive sweep");
});

test("fresh ignores recently uploaded historical sessions and bypasses idle only once, within workspace and lease boundaries", async () => {
  await clear();
  await seed("old-uploaded-now", 86400);
  const k = await seed("new-active");
  await seed("other-workspace", 0, "ws-other");
  await seed("future-clock", -30);
  expect(await claimWakeups(hoopDb(pg), 5, 300, [KEY.workspaceId])).toHaveLength(0);
  const claims = await claimWakeups(hoopDb(pg), 5, 300, [KEY.workspaceId], fresh);
  expect(claims.map(w => w.sessionId)).toEqual([k.sessionId]);
  expect(await claimWakeups(hoopDb(pg), 5, 300, [KEY.workspaceId], fresh)).toHaveLength(0);
  await pg.exec("UPDATE sessions.session_brief_wakeups SET lease_id=NULL,lease_expires_at=NULL");
  expect(await claimWakeups(hoopDb(pg), 5, 300, [KEY.workspaceId], fresh)).toHaveLength(0);
  await pg.exec("UPDATE sessions.session_brief_wakeups SET due_at=now()-interval '1 second'");
  expect((await claimWakeups(hoopDb(pg), 5, 300, [KEY.workspaceId], backfill)).map(w => w.sessionId)).toContain(k.sessionId);
});

test("real pointer projection uses native session start, not upload, manifest or database insertion time", async () => {
  await clear();
  const manifest = await transcript(tempStore(), [{ type: "user", timestamp: "2026-10-29T10:00:00Z", message: { role: "user", content: "Synthetic historical session" } }]);
  manifest.created_at = new Date().toISOString();
  manifest.raw.updated_at = new Date().toISOString();
  const reader = { bucket: "b", read: async () => ({ manifest, etag: "e1" }) } as never;
  const queue = { backend: "memory", send: async () => {}, sendBatch: async () => {} } as never;
  await hoopDbSessionIndex({ db: hoopDb(pg), reader, queue, current: () => undefined, brief: null }).upsertRawPointer(
    { traceId: manifest.trace_id, workspaceId: KEY.workspaceId, manifestKey: "v1/k/manifest.json", scrubbed: true } as never,
    { traceId: manifest.trace_id, orgId: KEY.orgId, workspaceId: KEY.workspaceId } as never,
  );
  const row = (await pg.query<{ created_at: Date }>("SELECT created_at FROM sessions.session_directory WHERE session_id=$1", [KEY.sessionId])).rows[0]!;
  expect(new Date(row.created_at).toISOString()).toBe(manifest.session.started_at);
  expect(await sweepFreshUnbriefed(hoopDb(pg), 120, [KEY.workspaceId])).toBe(0);
});

test("fresh sweep discovers first summaries independently of the 100-row historical sweep and never re-arms an outcome", async () => {
  await clear();
  const k = await seed("new-unarmed");
  await pg.query("DELETE FROM sessions.session_brief_wakeups WHERE session_id=$1", [k.sessionId]);
  // Historical sessions can have newer activity than the fresh session. They
  // must not fill the fresh discovery sweep's bounded candidate page.
  for (let i = 0; i < 105; i++) await seed(`old-unarmed-${i}`, 86400);
  await pg.query("DELETE FROM sessions.session_brief_wakeups WHERE session_id LIKE 'old-unarmed-%'");
  expect(await sweepFreshUnbriefed(hoopDb(pg), 120, [KEY.workspaceId])).toBe(1);
  expect(await sweepFreshUnbriefed(hoopDb(pg), 120, [KEY.workspaceId])).toBe(0);
  await recordBrief(hoopDb(pg), k, { "m-1": 1 }, { status: "failed", error: "model_output_invalid" });
  await pg.query("DELETE FROM sessions.session_brief_wakeups WHERE session_id=$1", [k.sessionId]);
  expect(await sweepFreshUnbriefed(hoopDb(pg), 120, [KEY.workspaceId])).toBe(0);
});

test("backfill reserves fresh scopes, then retains and claims them when they age out", async () => {
  await clear();
  const k = await seed("ages-out", 119);
  await pg.exec("UPDATE sessions.session_brief_wakeups SET due_at=now()-interval '1 second'");
  expect(await claimWakeups(hoopDb(pg), 5, 300, [KEY.workspaceId], backfill)).toHaveLength(0);
  await pg.query("UPDATE sessions.session_directory SET created_at=now()-interval '121 seconds' WHERE session_id=$1", [k.sessionId]);
  expect((await claimWakeups(hoopDb(pg), 5, 300, [KEY.workspaceId], backfill)).map(w => w.sessionId)).toEqual([k.sessionId]);
});

test("reserved fresh worker dispatches and publishes while historical model work is still blocked", async () => {
  await clear();
  // A realistic due backlog larger than a serial model batch, all with activity NOW.
  for (let i = 0; i < 8; i++) await seed(`backlog-${i}`, 86400);
  await pg.exec("UPDATE sessions.session_brief_wakeups SET due_at=now()-interval '1 hour'");
  let release!: () => void, entered!: () => void;
  const held = new Promise<void>(resolve => { release = resolve; });
  const started = new Promise<void>(resolve => { entered = resolve; });
  const historical = new FakeModel();
  const complete = historical.complete.bind(historical);
  historical.complete = async request => { entered(); await held; return complete(request); };
  const background = tick("backfill", historical, { batch: 5 })(hoopDb(pg), new Date());
  await Promise.race([started, background.then(() => { throw new Error("historical call did not block"); })]);
  const created = performance.now();
  const k = await seed("fresh-during-backfill");
  const model = new FakeModel();
  let dispatchMs = Infinity;
  const freshComplete = model.complete.bind(model);
  model.complete = async request => {
    dispatchMs = performance.now() - created;
    return freshComplete(request);
  };
  const firstTick = tick("fresh", model);
  try {
    expect(await firstTick(hoopDb(pg), new Date())).toEqual({ generated: 1 });
    const readyMs = performance.now() - created;
    expect(dispatchMs).toBeLessThan(5000);
    expect(readyMs).toBeLessThan(5000);
    console.info("first-summary pressure timing (synthetic model)", JSON.stringify({ dispatchMs, readyMs }));
    expect(model.requests).toHaveLength(1);
    expect(historical.requests).toHaveLength(0); // Its awaited request remains blocked.
    expect(await firstTick(hoopDb(pg), new Date())).toEqual({});
    expect((await pg.query<{ status: string }>("SELECT status FROM sessions.session_briefs WHERE session_id=$1", [k.sessionId])).rows[0]?.status).toBe("ready");
  } finally { release(); expect(await background).toEqual({ generated: 5 }); }
}, 60_000);

test("first lane preserves admission caps and canonical revision guards", async () => {
  await clear();
  const empty = await seed("capped-first");
  await recordBrief(hoopDb(pg), empty, { "m-1": 1 }, { status: "empty", error: "session_empty" });
  await pointer(pg, { key: empty, revision: 2 });
  const capped = new FakeModel();
  expect(await tick("fresh", capped, { globalDailyCap: 0 })(hoopDb(pg), new Date())).toEqual({ rate_limited: 1 });
  expect(capped.requests).toHaveLength(0);
  expect(await tick("fresh", capped)(hoopDb(pg), new Date())).toEqual({});
  await clear();
  const k = await seed("changed-during-model");
  const model = new FakeModel();
  const complete = model.complete.bind(model);
  model.complete = async request => {
    await pointer(pg, { key: k, revision: 2 });
    return complete(request);
  };
  expect(await tick("fresh", model)(hoopDb(pg), new Date())).toEqual({ stale: 1 });
  expect((await pg.query("SELECT 1 FROM sessions.session_briefs WHERE session_id=$1", [k.sessionId])).rows).toHaveLength(0);
});

test("empty metadata revision retains reserved first-summary capacity when usable input arrives, despite held backfill and throttle", async () => {
  await clear();
  for (let i = 0; i < 8; i++) await seed(`empty-case-backlog-${i}`, 86400);
  await pg.exec("UPDATE sessions.session_brief_wakeups SET due_at=now()-interval '1 hour'");
  let release!: () => void, entered!: () => void;
  const held = new Promise<void>(resolve => { release = resolve; });
  const started = new Promise<void>(resolve => { entered = resolve; });
  const historical = new FakeModel();
  const historicalComplete = historical.complete.bind(historical);
  historical.complete = async request => { entered(); await held; return historicalComplete(request); };
  const background = tick("backfill", historical, { batch: 5 })(hoopDb(pg), new Date());
  await Promise.race([started, background.then(() => { throw new Error("historical call did not block"); })]);
  const k = await seed("metadata-then-text");
  const model = new FakeModel();
  const firstTick = briefTick({ reader: {} as never, store: {} as never, transport: model,
    config: testConfig({ firstSummaryLane: "fresh", firstSummaryWindowSeconds: 120, sweepSeconds: 5,
      throttleSeconds: 120, workspaceIds: [KEY.workspaceId] }),
    canonicalInput: async (db, scope, pointers) => pointers[0]?.revision === 1
      ? briefInputFromCanonical(scope, pointers, { exists: true, generation: "a".repeat(64), legacyCoverage: null, rows: [] })
      : canonicalInput(db, scope, pointers),
  });
  try {
    expect(await firstTick(hoopDb(pg), new Date())).toEqual({ empty: 1 });
    expect(model.requests).toHaveLength(0);
    expect(await sweepFreshUnbriefed(hoopDb(pg), 120, [KEY.workspaceId])).toBe(0);
    await armWakeup(hoopDb(pg), k, { idleSeconds: 0, maxWaitSeconds: 0 });
    expect(await claimWakeups(hoopDb(pg), 5, 300, [KEY.workspaceId], fresh)).toHaveLength(0);
    await pg.query("DELETE FROM sessions.session_brief_wakeups WHERE session_id=$1", [k.sessionId]);
    const changedAt = performance.now();
    await pointer(pg, { key: k, revision: 2 });
    expect(await sweepFreshUnbriefed(hoopDb(pg), 120, [KEY.workspaceId])).toBe(1);
    expect(await firstTick(hoopDb(pg), new Date())).toEqual({ generated: 1 });
    const readyMs = performance.now() - changedAt;
    expect(readyMs).toBeLessThan(5000);
    console.info("empty-to-first-summary pressure timing (synthetic model)", JSON.stringify({ readyMs }));
    expect(model.requests).toHaveLength(1);
    expect(historical.requests).toHaveLength(0);
    expect((await pg.query<{ attempts: number }>("SELECT attempts FROM sessions.session_brief_attempts WHERE session_id=$1", [k.sessionId])).rows[0]?.attempts).toBe(1);
    expect(await sweepFreshUnbriefed(hoopDb(pg), 120, [KEY.workspaceId])).toBe(0);
  } finally { release(); expect(await background).toEqual({ generated: 5 }); }
}, 60_000);
