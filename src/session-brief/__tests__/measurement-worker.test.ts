/**
 * C6 measurement through the real worker over PGlite (every migration): the hooks in
 * briefSession and on the recordBrief outcome observe without changing any outcome, and
 * today's server inputs yield unknown origins and unknown creation-relative verdicts.
 */
import { afterEach, describe, expect, setDefaultTimeout, test } from "bun:test";
import type { PGlite } from "@electric-sql/pglite";
import type { ManifestV1 } from "../../shared/vendor.ts";
import { armWakeup } from "../store.ts";
import { briefTick } from "../worker.ts";
import { DEADLINES, SummaryMeasurement, type SummaryMeasurementPort } from "../measurement.ts";
import { FakeModel, KEY, database, dueNow, hoopDb, mapReader, pointer, tempStore, testConfig, transcript } from "./harness.ts";

setDefaultTimeout(60_000);

const open: PGlite[] = [];
afterEach(async () => {
  await Promise.all(open.splice(0).map((db) => db.close()));
});

const user = (text: string) => ({ type: "user", timestamp: "2026-10-29T10:00:01.000Z", message: { role: "user", content: text } });

async function setup() {
  const pg = await database();
  open.push(pg);
  const store = tempStore();
  const manifests = new Map<string, ManifestV1>();
  const model = new FakeModel();
  const upload = async (lines: unknown[], revision = 1) => {
    const manifestKey = `manifest/${KEY.sessionId}/m-1/r${revision}`;
    manifests.set(manifestKey, await transcript(store, lines, { revision }));
    await pointer(pg, { revision, manifestKey });
    await armWakeup(hoopDb(pg), KEY, { idleSeconds: 600, maxWaitSeconds: 3600 });
  };
  const tick = (measure: SummaryMeasurementPort | undefined, overrides: Parameters<typeof testConfig>[0] = {}) =>
    briefTick({ reader: mapReader(manifests), store, transport: model, config: testConfig(overrides), ...(measure ? { measure } : {}) })(
      hoopDb(pg), new Date());
  return { pg, store, manifests, model, upload, tick };
}

/** A port that records exactly what the worker passed (to prove which revision it used). */
function spy() {
  const calls: Array<[string, unknown[]]> = [];
  const port = new Proxy({} as SummaryMeasurementPort, {
    get: (_t, name) => (...args: unknown[]) => void calls.push([String(name), structuredClone(args)]),
  });
  return { port, calls };
}

test("generated: today's inputs (evidence_at, created_at, started_at all present) give unknown origin and unknown verdicts", async () => {
  const s = await setup();
  await s.upload([user("fix the build")]);
  await dueNow(s.pg);
  // All three server fields are present and plausible...
  const wake = (await s.pg.query<{ evidence_at: Date }>("SELECT evidence_at FROM sessions.session_brief_wakeups")).rows[0]!;
  expect(wake.evidence_at).toBeTruthy();
  const manifest = [...s.manifests.values()][0]!;
  expect(Date.parse(manifest.created_at)).toBeGreaterThan(0);
  expect(Date.parse(manifest.session.started_at)).toBeGreaterThan(0);
  const m = new SummaryMeasurement();
  expect(await s.tick(m)).toEqual({ generated: 1 });
  const snap = m.snapshot();
  // ...and still prove nothing: origin unknown, every creation-relative verdict unknown.
  expect(snap.wakeups).toEqual({ live: 0, backfill: 0, unknown: 1 });
  for (const d of DEADLINES) {
    expect(snap.deadlines[d]).toEqual({ pass: 0, miss: 0, unknown: 1 });
    expect(snap.unknown_reasons[d].incarnation_unproven).toBe(1);
  }
  expect(snap.eligible_demand).toBe(1);
  expect(snap.model_attempts).toBe(1);
  expect(snap.demand_admitted).toBe(1);
  expect(snap.writes).toEqual({ committed: 1, refused: 0, rolled_back: 0, unknown: 0 });
  expect(snap.generation_milestones).toEqual({ generated: 1, reused: 0 });
  expect(snap.results.generated).toBe(1);
});

test("reused summary: a milestone from the committed reuse write, with no second model attempt", async () => {
  const s = await setup();
  await s.upload([user("fix the build")]);
  await dueNow(s.pg);
  const m = new SummaryMeasurement();
  expect(await s.tick(m, { throttleSeconds: 0 })).toEqual({ generated: 1 });
  // A duplicate wakeup for the same revision (an indexer re-fanout).
  await armWakeup(hoopDb(s.pg), KEY, { idleSeconds: 0, maxWaitSeconds: 0 });
  await dueNow(s.pg);
  expect(await s.tick(m, { throttleSeconds: 0 })).toEqual({ reused: 1 });
  const snap = m.snapshot();
  expect(snap.wakeups.unknown).toBe(2);
  expect(snap.eligible_demand).toBe(1);
  expect(snap.model_attempts).toBe(1);
  expect(snap.generation_milestones).toEqual({ generated: 1, reused: 0 }); // same demand: one milestone
  expect(snap.duplicates_suppressed.generation).toBe(1);
  expect(snap.results).toMatchObject({ generated: 1, reused: 1 });
  expect(s.model.requests).toHaveLength(1);
});

test("cap refusal: duplicate and concurrent wakeups for one revision are one distinct denial", async () => {
  const s = await setup();
  await s.upload([user("fix the build")]);
  await dueNow(s.pg);
  const m = new SummaryMeasurement();
  const capped = { throttleSeconds: 0, sessionDailyCap: 0 };
  const [a, b] = await Promise.all([s.tick(m, capped), s.tick(m, capped)]);
  expect([a, b].filter((r) => r?.rate_limited === 1)).toHaveLength(1);
  await armWakeup(hoopDb(s.pg), KEY, { idleSeconds: 0, maxWaitSeconds: 0 });
  await dueNow(s.pg);
  expect(await s.tick(m, capped)).toEqual({ rate_limited: 1 });
  const snap = m.snapshot();
  expect(snap.wakeups.unknown).toBe(2);
  expect(snap.eligible_demand).toBe(1);
  expect(snap.denials).toEqual({ capped: 1, budget: 0, global: 0 });
  expect(snap.model_attempts).toBe(0);
  expect(snap.generation_milestones).toEqual({ generated: 0, reused: 0 });
  expect(snap.writes.committed).toBe(2); // the two recorded rate_limited outcomes
  expect(s.model.requests).toHaveLength(0);
});

test("a revision change after validation: the existing stale refusal is unchanged and the measurement keeps the validated revision", async () => {
  const run = async (withMeasure: boolean) => {
    const s = await setup();
    await s.upload([user("fix the build")]);
    await dueNow(s.pg);
    const real = s.model.complete.bind(s.model);
    // The pointer moves to revision 2 after the input was validated at revision 1.
    s.model.complete = async (request) => {
      await pointer(s.pg, { revision: 2, manifestKey: `manifest/${KEY.sessionId}/m-1/r2` });
      return real(request);
    };
    const probe = spy();
    const result = await s.tick(withMeasure ? probe.port : undefined);
    const row = (await s.pg.query<{ title: string | null }>("SELECT title FROM sessions.session_briefs")).rows[0];
    return { result, title: row?.title ?? null, calls: probe.calls };
  };
  const without = await run(false);
  const withM = await run(true);
  // Today's refusal on a revision-map mismatch, byte for byte with and without the recorder.
  expect(without.result).toEqual({ stale: 1 });
  expect(withM.result).toEqual(without.result);
  expect(withM.title).toBe(without.title);
  expect(withM.title).toBeNull();
  // The measurement saw only the validated revision 1, never the later revision 2.
  const revisions = withM.calls.filter(([n]) => ["demand", "attempt", "write"].includes(n)).map(([, args]) => args[1]);
  expect(revisions.length).toBe(3);
  for (const r of revisions) expect(r).toEqual({ "m-1": 1 });
  expect(withM.calls.find(([n]) => n === "write")![1][3]).toBe("refused");
  // And the recorder itself: a refused write is not a generation milestone.
  const m = new SummaryMeasurement();
  for (const [name, args] of withM.calls) (m as unknown as Record<string, (...a: unknown[]) => void>)[name]!(...args);
  expect(m.snapshot().generation_milestones).toEqual({ generated: 0, reused: 0 });
  expect(m.snapshot().writes).toEqual({ committed: 0, refused: 1, rolled_back: 0, unknown: 0 });
});

test("a throwing recorder never changes the worker's outcome", async () => {
  const s = await setup();
  await s.upload([user("fix the build")]);
  await dueNow(s.pg);
  const throwing = new Proxy({} as SummaryMeasurementPort, { get: () => () => { throw new Error("measure down"); } });
  expect(await s.tick(throwing)).toEqual({ generated: 1 });
  expect((await s.pg.query<{ title: string | null }>("SELECT title FROM sessions.session_briefs")).rows[0]?.title).toBe(s.model.reply.title);
});

test("canonical input: the snapshot validated at revision 1, then the pointer moves: refusal unchanged, measurement keeps revision 1", async () => {
  const { briefInputFromCanonical } = await import("../canonical-input.ts");
  const { claimWakeups } = await import("../store.ts");
  const { briefSession } = await import("../worker.ts");
  const run = async (withMeasure: boolean) => {
    const pg = await database();
    open.push(pg);
    const db = hoopDb(pg);
    await pointer(pg, { machine: "m-1", revision: 1, manifestKey: "opaque-pointer" });
    await armWakeup(db, KEY, { idleSeconds: 0, maxWaitSeconds: 0 });
    const wakeup = (await claimWakeups(db, 1, 300))[0]!;
    const model = new FakeModel();
    const real = model.complete.bind(model);
    model.complete = async (request) => {
      // After validation (the input is built): the live revision map changes.
      await pg.exec("UPDATE sessions.session_index SET revision = 2");
      return real(request);
    };
    const snapshot = { exists: true, generation: "a".repeat(64), legacyCoverage: null, rows: [
      { table: "convergence_events", row: { session_id: KEY.sessionId, source: KEY.harness, event_id: "u", machine_id: "m-1", ts: "2026-11-07T01:00:00Z", kind: "history", type: "user", content: "Investigate the queue retry race." } },
    ] } as never;
    const probe = spy();
    const result = await briefSession({
      db, reader: {} as never, store: {} as never, transport: model, config: testConfig({ throttleSeconds: 0 }),
      canonicalInput: async (_db, key, actual) => ({ ...briefInputFromCanonical(key, actual, snapshot), canonicalSessionId: key.sessionId }),
      ...(withMeasure ? { measure: probe.port } : {}),
    }, wakeup);
    const row = (await pg.query<{ title: string | null }>("SELECT title FROM sessions.session_briefs")).rows[0];
    return { result, title: row?.title ?? null, calls: probe.calls };
  };
  const without = await run(false);
  const withM = await run(true);
  expect(without.result).toBe("stale");
  expect(withM.result).toBe(without.result);
  expect(withM.title).toBe(without.title);
  const revisions = withM.calls.filter(([n]) => ["demand", "attempt", "write"].includes(n)).map(([, args]) => args[1]);
  expect(revisions.length).toBe(3);
  for (const r of revisions) expect(r).toEqual({ "m-1": 1 });
  // No call carries the canonical generation or any snapshot content.
  expect(JSON.stringify(withM.calls)).not.toContain("a".repeat(64));
  expect(JSON.stringify(withM.calls)).not.toContain("queue retry race");
});

/**
 * A HoopDb whose transaction client fails once: `when` picks the statement. With `apply`, the
 * statement runs first and only its acknowledgement is lost (a COMMIT that applied).
 */
function failOnce(pg: PGlite, when: RegExp, error: Error, apply: boolean) {
  const real = hoopDb(pg);
  let armed = true;
  const query = async (text: string, params?: unknown[]) => {
    if (armed && when.test(text)) {
      armed = false;
      if (apply) await real.query(text, params as never);
      throw error;
    }
    return real.query(text, params as never);
  };
  return { ...real, pool: { connect: async () => ({ query, release() {} }) } } as typeof real;
}

describe("the recordBrief outcome when it throws", () => {
  const runWith = async (when: RegExp, apply: boolean, withMeasure: boolean) => {
    const s = await setup();
    await s.upload([user("fix the build")]);
    await dueNow(s.pg);
    const { PipelineError } = await import("../../shared/vendor.ts");
    // A non-retryable coded error: today's worker records it as the final failure code, which
    // proves the very error object reached the worker unchanged.
    const original = new PipelineError("commit_ack_lost_test", "synthetic", false);
    const probe = spy();
    const counts = await briefTick({
      reader: mapReader(s.manifests), store: s.store, transport: s.model, config: testConfig(),
      ...(withMeasure ? { measure: probe.port } : {}),
    })(failOnce(s.pg, when, original, apply), new Date());
    const row = (await s.pg.query<{ status: string; error: string | null; title: string | null }>(
      "SELECT status, error, title FROM sessions.session_briefs")).rows[0];
    return { counts, row, calls: probe.calls };
  };
  const replay = (calls: Array<[string, unknown[]]>) => {
    const m = new SummaryMeasurement();
    for (const [name, args] of calls) (m as unknown as Record<string, (...a: unknown[]) => void>)[name]!(...args);
    return m.snapshot();
  };

  test("commit applied, acknowledgement lost: unknown, not rolled_back, no milestone, original error preserved", async () => {
    const without = await runWith(/^COMMIT$/, true, false);
    const withM = await runWith(/^COMMIT$/, true, true);
    // Today's behaviour, identical with the recorder: the same error code reaches the final failure.
    expect(withM.counts).toEqual(without.counts);
    expect(withM.counts).toEqual({ failed: 1 });
    expect(withM.row).toEqual(without.row);
    expect(withM.row).toMatchObject({ status: "failed", error: "commit_ack_lost_test" });
    const writes = withM.calls.filter(([n]) => n === "write").map(([, a]) => [a[2], a[3]]);
    expect(writes).toEqual([["ready", "unknown"], ["failed", "committed"]]);
    const snap = replay(withM.calls);
    expect(snap.writes).toEqual({ committed: 1, refused: 0, rolled_back: 0, unknown: 1 });
    expect(snap.generation_milestones).toEqual({ generated: 0, reused: 0 });
  });

  test("a failure before COMMIT is sent is a proven rollback", async () => {
    const before = /FROM sessions\.session_briefs WHERE[\s\S]*FOR UPDATE/;
    const without = await runWith(before, false, false);
    const withM = await runWith(before, false, true);
    expect(withM.counts).toEqual(without.counts);
    expect(withM.row).toEqual(without.row);
    expect(withM.row).toMatchObject({ status: "failed", error: "commit_ack_lost_test" });
    const writes = withM.calls.filter(([n]) => n === "write").map(([, a]) => [a[2], a[3]]);
    expect(writes).toEqual([["ready", "rolled_back"], ["failed", "committed"]]);
    const snap = replay(withM.calls);
    expect(snap.writes).toEqual({ committed: 1, refused: 0, rolled_back: 1, unknown: 0 });
    expect(snap.generation_milestones).toEqual({ generated: 0, reused: 0 });
  });
});

describe("wakeup lifetimes advance only on an acknowledged delete of the row", () => {
  const generation = async (pg: PGlite) =>
    (await pg.query<{ g: string }>("SELECT generation::text AS g FROM sessions.session_brief_wakeups")).rows.map((r) => r.g);

  test("(a) cleanup fails, the same row is reclaimed at the same generation: one wakeup; cleanup still swallowed", async () => {
    const s = await setup();
    await s.upload([user("fix the build")]);
    await dueNow(s.pg);
    const m = new SummaryMeasurement();
    // Cleanup's DELETE runs on the pool executor (db.query), not the transaction client.
    const real = hoopDb(s.pg);
    const realQuery = real.query;
    let armed = true;
    const db = { ...real, query: async (text: string, params?: unknown[]) => {
      if (armed && /DELETE FROM sessions\.session_brief_wakeups\s+WHERE[\s\S]*generation = \$6::bigint/.test(text)) {
        armed = false;
        throw new Error("transient");
      }
      return realQuery(text, params as never);
    } } as typeof real;
    const deps = { reader: mapReader(s.manifests), store: s.store, transport: s.model, config: testConfig({ throttleSeconds: 0 }), measure: m };
    // Today's behaviour: the brief commits, the cleanup failure is swallowed and logged.
    expect(await briefTick(deps)(db, new Date())).toEqual({ generated: 1 });
    expect(await generation(s.pg)).toEqual(["1"]);
    // The lease lapses; the same row and generation is reclaimed.
    await s.pg.exec("UPDATE sessions.session_brief_wakeups SET lease_expires_at = now() - interval '1 second', due_at = now() - interval '1 second'");
    expect(await briefTick(deps)(hoopDb(s.pg), new Date())).toEqual({ reused: 1 });
    expect(await generation(s.pg)).toEqual([]);
    const snap = m.snapshot();
    expect(snap.wakeups.unknown).toBe(1);
    expect(snap.duplicates_suppressed.wakeup).toBe(1);
  });

  test("(b) a concurrent rearm releases the row: no lifetime ends and no extra wakeup", async () => {
    const s = await setup();
    await s.upload([user("fix the build")]);
    await dueNow(s.pg);
    const m = new SummaryMeasurement();
    const real = s.model.complete.bind(s.model);
    let rearm = true;
    s.model.complete = async (request) => {
      if (rearm) {
        rearm = false;
        await armWakeup(hoopDb(s.pg), KEY, { idleSeconds: 600, maxWaitSeconds: 3600 });
      }
      return real(request);
    };
    const probe = spy();
    const both: SummaryMeasurementPort = new Proxy(m, { get: (t, n) => (...a: unknown[]) => {
      (probe.port as unknown as Record<string, (...x: unknown[]) => void>)[String(n)]!(...a);
      return (t as unknown as Record<string, (...x: unknown[]) => void>)[String(n)]!(...a);
    } });
    expect(await s.tick(both, { throttleSeconds: 0 })).toEqual({ generated: 1 });
    expect(await generation(s.pg)).toEqual(["2"]); // released, not deleted
    expect(probe.calls.filter(([n]) => n === "wakeupEnded").map(([, a]) => a[2])).toEqual([false]);
    await dueNow(s.pg);
    expect(await s.tick(both, { throttleSeconds: 0 })).toEqual({ reused: 1 });
    // The armed generation 1 and the rearmed generation 2: two wakeups, no more.
    expect(m.snapshot().wakeups.unknown).toBe(2);
    expect(probe.calls.filter(([n]) => n === "wakeupEnded").map(([, a]) => a[2])).toEqual([false, true]);
  });

  test("(c) a real delete, then the row is recreated with generation reset to 1: two distinct wakeups", async () => {
    const s = await setup();
    await s.upload([user("fix the build")]);
    await dueNow(s.pg);
    const m = new SummaryMeasurement();
    expect(await s.tick(m, { throttleSeconds: 0 })).toEqual({ generated: 1 });
    expect(await generation(s.pg)).toEqual([]); // deleted
    await armWakeup(hoopDb(s.pg), KEY, { idleSeconds: 0, maxWaitSeconds: 0 });
    expect(await generation(s.pg)).toEqual(["1"]); // recreated at generation 1
    await dueNow(s.pg);
    expect(await s.tick(m, { throttleSeconds: 0 })).toEqual({ reused: 1 });
    expect(m.snapshot().wakeups.unknown).toBe(2);
  });
});
