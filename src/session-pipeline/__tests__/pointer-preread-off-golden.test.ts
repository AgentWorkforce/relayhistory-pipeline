/**
 * SESSION_POINTER_PREREAD_ENABLED unset must preserve the pointer stage's historical trace: every
 * object-store call, every SQL statement (with its parameters, normalized for trace ids), whether each ran inside
 * the scope lock, the batch results and the stage's log records, for a put, the same put again, a newer revision,
 * a moved session, a move in progress and a delete, compared to a golden captured at the base commit before the
 * pre-read existed (pointer-lock-harness.ts). The one explicitly checked exception is the later reviewed
 * provider-bound delete fence (1d87a14a / 6ca20e50): this S3 reader adds its provider to the tombstone SQL.
 * All other calls, parameters, lock placement, results and logs still compare exactly.
 *
 * The checked-in golden remains the original base capture. Reproduce it only in that historical checkout;
 * never regenerate it from this implementation and silently absorb unrelated behavior changes.
 *
 * Synthetic, secret-free data only.
 */
import { afterEach, expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { objectKey } from "../../shared/vendor.ts";
import { IN_FLIGHT, loc, pointerRig } from "./pointer-lock-harness.ts";

const GOLDEN = join(import.meta.dir, "fixtures", "pointer-preread-off.golden.json");
const cleanup: Array<() => Promise<unknown>> = [];
afterEach(async () => {
  for (const c of cleanup.splice(0).reverse()) await c();
});

type Entry = Record<string, unknown>;
/** Trace and span ids, fs etags and wall-clock times differ per run: replace them, keep everything else. */
const normalize = (v: unknown): unknown =>
  JSON.parse(JSON.stringify(v), (_k, value) =>
    typeof value === "string"
      ? value
          .replace(/\b00-[0-9a-f]{32}-[0-9a-f]{16}-0[0-9a-f]\b/g, "<traceparent>")
          // The fs store's etags are inode, mtime and size: stable only within one run.
          .replace(/\b[0-9a-f]{5,}-[0-9a-f]{8,}-[0-9a-f]+\b/g, "<etag>")
          .replace(/\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b/g, (m) => (m.startsWith("019a1f3c") || m.startsWith("0193a1f3") ? m : "<uuid>"))
          .replace(/\b[0-9a-f]{32}\b/g, "<trace>")
          .replace(/\b\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}(:\d{2})?)?/g, (m) => (m.startsWith("2026-11-0") || m.startsWith("2026-10-") ? m : "<now>"))
      : value,
  );

async function record(): Promise<Record<string, Entry>> {
  const r = await pointerRig();
  cleanup.push(r.close);
  const out: Record<string, Entry> = {};
  const step = async (name: string, act: () => Promise<unknown>) => {
    r.calls.length = 0;
    const lines: Entry[] = [];
    const stdout = process.stdout.write, stderr = process.stderr.write;
    const tap = (w: typeof process.stdout.write, stream: NodeJS.WriteStream) =>
      ((chunk: unknown, ...rest: unknown[]) => {
        for (const line of String(chunk).split("\n"))
          if (line.startsWith("{"))
            try {
              // The additive latency fields (event_age_ms, s3_event_age_ms, queue_origin) are pinned in pipeline.test.ts.
              const { ts: _ts, duration_ms: _d, event_age_ms: _q, s3_event_age_ms: _s3, queue_origin: _o, ...entry } = JSON.parse(line) as Entry;
              if (entry.stage === "session-indexed" || entry.stage === "object-landed") lines.push(entry);
            } catch {}
        return (w as (...a: unknown[]) => boolean).call(stream, chunk, ...rest);
      }) as typeof process.stdout.write;
    process.stdout.write = tap(stdout, process.stdout);
    process.stderr.write = tap(stderr, process.stderr);
    let result: unknown;
    try {
      result = await act();
    } finally {
      process.stdout.write = stdout;
      process.stderr.write = stderr;
    }
    out[name] = normalize({ result, calls: [...r.calls], log: lines, rows: await r.row() }) as Entry;
  };
  let key = await r.writeManifest(1);
  await step("put revision 1", () => r.run("a", r.body(key, "ObjectCreated:Put", "01")));
  await step("the same put again", () => r.run("a2", r.body(key, "ObjectCreated:Put", "01")));
  key = await r.writeManifest(2);
  await step("put revision 2", () => r.run("b", r.body(key, "ObjectCreated:Put", "02")));
  // The exporter moved the start date: a new key under an earlier date, the old key erased.
  const moved = { ...loc, startDate: "2026-10-31" };
  const keyB = await r.writeManifest(1, moved);
  // Ten minutes after the new key appeared (the base had no settle window): still a move in flight, so it
  // retries exactly as the base did. Past MOVE_SETTLE_MS the pair is decided instead (pointer-two-live-keys.test.ts).
  await step("move in progress (both keys live)", () => r.run("m1", r.body(keyB, "ObjectCreated:Put", "03"), { now: () => IN_FLIGHT }));
  await r.store.delete(objectKey(key));
  await step("move (old key erased)", () => r.run("m2", r.body(keyB, "ObjectCreated:Put", "04")));
  await r.store.delete(objectKey(keyB));
  await step("delete (no sibling left)", () => r.run("d", r.body(keyB, "ObjectRemoved:DeleteMarkerCreated", "05")));
  return out;
}

test("pointer pre-read unset: historical trace is unchanged except the reviewed S3 delete provider fence and two-live-keys check", async () => {
  if (process.env.UPDATE_POINTER_PREREAD_OFF_GOLDEN === "1")
    throw new Error("The historical golden is immutable here; reproduce it only in its original base checkout");
  const got = await record();
  const golden = JSON.parse(readFileSync(GOLDEN, "utf8")) as Record<string, Entry>;
  const expected = structuredClone(golden);
  const calls = expected["delete (no sibling left)"]!.calls as unknown[];
  type SqlCall = { at: "lock"; kind: "sql"; detail: { sql: string; params: unknown[] } };
  const deletion = calls[97] as SqlCall;
  // Check the exact original shape before admitting this single security change. This is not SQL normalization.
  expect(deletion).toEqual({
    at: "lock",
    kind: "sql",
    detail: {
      sql: "UPDATE sessions.session_index SET deleted_at = now(), indexed_at = now() WHERE org_id = $1 AND workspace_id = $2 AND harness = $3 AND session_id = $4 AND machine_id = $5 AND manifest_key = $6 RETURNING 1",
      params: ["org_1", "ws_1", "claude", "sess_1", "srv_bb", "96bulls/org_1/v1/ws=ws_1/m=srv_bb/h=claude/d=2026/10/31/s=sess_1/manifest.json"],
    },
  });
  calls[97] = {
    ...deletion,
    detail: {
      sql: "UPDATE sessions.session_index SET deleted_at = now(), indexed_at = now() WHERE org_id = $1 AND workspace_id = $2 AND harness = $3 AND session_id = $4 AND machine_id = $5 AND manifest_key = $6 AND storage_provider = $7 RETURNING 1",
      params: [...deletion.detail.params, "s3"],
    },
  };
  // The second reviewed change: the two-live-keys check (pointer.ts movePrecedence). Every put reads its machine's
  // stored row once more, BEFORE the upsert (the base read it only after), and when that row names another key it
  // reads that key's manifest there instead of after the upsert. Nothing else moves: the same statement with the same
  // parameters, the same read, the same outcomes, logs and rows. The shapes are checked first.
  const storedRowSql =
    "SELECT manifest_key, deleted_at IS NOT NULL AS deleted FROM sessions.session_index WHERE org_id = $1 AND workspace_id = $2 AND harness = $3 AND session_id = $4 AND machine_id = $5";
  const moveSteps = ["move in progress (both keys live)", "move (old key erased)"];
  for (const name of ["put revision 1", "the same put again", "put revision 2", ...moveSteps]) {
    const steps = expected[name]!.calls as Array<{ at: string; kind: string; detail: unknown }>;
    const at = steps.findIndex((c) => c.kind === "sql" && (c.detail as { sql: string }).sql === storedRowSql);
    expect(steps.filter((c) => c.kind === "sql" && (c.detail as { sql: string }).sql === storedRowSql)).toHaveLength(1);
    const probe = steps[at]!;
    expect(probe).toEqual({ at: "lock", kind: "sql", detail: { sql: storedRowSql, params: ["org_1", "ws_1", "claude", "sess_1", "srv_bb"] } });
    // The base's two reads of this event's key (the manifest, the enrich), then the upsert's own read and its ext read.
    expect(steps.slice(4, 7).map((c) => [c.kind, c.detail])).toEqual(Array(3).fill(["s3.read", steps[4]!.detail]));
    expect((steps[7]!.detail as { sql: string }).sql).toStartWith("SELECT session_uuid::text, user_id, fanout_revision::text FROM sessions.session_index_ext");
    const moved = moveSteps.includes(name) ? steps.splice(at + 1, 1) : [];
    if (moveSteps.includes(name))
      expect(moved).toEqual([{ at: "lock", kind: "s3.read", detail: "96bulls/org_1/v1/ws=ws_1/m=srv_bb/h=claude/d=2026/11/01/s=sess_1/manifest.json" }]);
    steps.splice(6, 0, structuredClone(probe), ...moved);
  }
  // Third: a move in flight is decided before any upsert. The base ran this event's in-place upsert (fenced by
  // revision here, so no pointer row changed) and its follow-up SQL before throwing; now nothing is written and
  // the event throws right after the probe and the other key's read. The same error, log line and rows.
  const inFlight = expected["move in progress (both keys live)"]!.calls as Array<{ at: string; kind: string; detail: unknown }>;
  expect(inFlight.slice(6, 8).map((c) => c.kind)).toEqual(["sql", "s3.read"]);
  const skipped = inFlight.splice(8, inFlight.length - 9);
  // The upsert's own read of this event's manifest, then SQL only.
  expect(skipped[0]).toEqual({ at: "lock", kind: "s3.read", detail: inFlight[4]!.detail });
  expect(skipped.slice(1).every((c) => c.at === "lock" && c.kind === "sql")).toBe(true);
  expect((skipped[1]!.detail as { sql: string }).sql).toStartWith("SELECT session_uuid::text, user_id, fanout_revision::text FROM sessions.session_index_ext");
  expect(skipped.filter((c) => (c.detail as { sql: string }).sql === "SELECT applied, revision FROM sessions.upsert_session_index($1::jsonb)")).toHaveLength(1);
  expect(inFlight.at(-1)).toEqual({ at: "lock", kind: "lock.sql", detail: "COMMIT" });
  expect(Object.keys(got)).toEqual(Object.keys(golden));
  for (const k of Object.keys(golden)) expect(got[k]).toEqual(expected[k]!);
  // The historical trace includes object-store calls inside the lock (the reads, and the probe on delete).
  const inLock = (k: string) => ((golden[k]!.calls as Array<{ at: string; kind: string }>).filter((c) => c.at === "lock" && c.kind.startsWith("s3.")).length);
  expect(inLock("put revision 1")).toBeGreaterThan(0);
  expect(inLock("delete (no sibling left)")).toBeGreaterThan(90);
}, 300_000);
