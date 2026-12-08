/**
 * SEARCH_INDEX_DEBOUNCE_SECONDS on the hosted path (search-index-hosted-harness.ts: processBatch, the legacy
 * ClickHouse binding, a migrated PGlite with the session directory and its triggers): a scope whose last complete
 * pass started less than the window ago is requeued with the rest of the window as its delay and no search read;
 * once the window is over its event runs a pass; an event a complete pass has covered since it was debounced is
 * acknowledged; the pointer stage is never debounced. Time passing is simulated by moving the directory row's
 * event_projected_at back. Synthetic, secret-free data only.
 */
import { afterAll, afterEach, beforeAll, describe, expect, test } from "bun:test";
import type { SqlExecutor } from "@rhc/lib/pipeline/queue.ts";
import { processBatch, type ConsumerDeps, type QueueRecord } from "../consumer.ts";
import { indexSearchScope, type SearchIndexDeps } from "../search-index.ts";
import { validDebounceMark } from "../s3-events.ts";
import { SCOPE, exportStreamScope, generate, type ExportedScope } from "../../session-read-api/__tests__/stream-fixture.ts";
import { closeReplayTemplate, warmReplayTemplate } from "./replay-fixture.ts";
import { hostedRig } from "./search-index-hosted-harness.ts";

const WINDOW = 300;
const ON: Partial<ConsumerDeps> = { searchDebounceSeconds: WINDOW };

const cleanup: Array<() => Promise<unknown>> = [];
afterEach(async () => {
  for (const c of cleanup.splice(0).reverse()) await c();
});
beforeAll(() => warmReplayTemplate(), 120_000);
afterAll(() => closeReplayTemplate());

let x: ExportedScope;
beforeAll(async () => {
  x = await exportStreamScope(generate(31), 1200);
}, 120_000);
afterAll(() => x?.dispose());

/** A rig whose scope a complete pass (flag off) indexed just now. */
async function indexed() {
  const r = await hostedRig(x, cleanup);
  await r.tick({});
  expect((await indexSearchScope(SCOPE, r.search())).complete).toBe(true);
  return r;
}
type Rig = Awaited<ReturnType<typeof indexed>>;

/** Move the last complete pass `seconds` into the past (the window elapsing). */
const passAgo = (r: Rig, seconds: number) =>
  r.db.pg.query("UPDATE sessions.session_directory SET event_projected_at = clock_timestamp() - make_interval(secs => $1) WHERE event_projected_at IS NOT NULL", [seconds]);

/** One consumer tick with the search stage's log records, and what the search stage read. */
async function tick(r: Rig, extra: Partial<SearchIndexDeps> = {}, consumerExtra: Partial<ConsumerDeps> = ON, batch?: readonly QueueRecord[]) {
  const lines: Array<Record<string, unknown>> = [];
  const stdout = process.stdout.write, stderr = process.stderr.write;
  const tap = (w: typeof process.stdout.write, stream: NodeJS.WriteStream) =>
    ((chunk: unknown, ...rest: unknown[]) => {
      for (const line of String(chunk).split("\n"))
        if (line.startsWith("{"))
          try {
            lines.push(JSON.parse(line) as Record<string, unknown>);
          } catch {}
      return (w as (...a: unknown[]) => boolean).call(stream, chunk, ...rest);
    }) as typeof process.stdout.write;
  r.requeued.length = 0;
  r.requeuedWith.length = 0;
  r.fake.calls.length = 0;
  const reads = r.reads.count;
  process.stdout.write = tap(stdout, process.stdout);
  process.stderr.write = tap(stderr, process.stderr);
  let response;
  try {
    response = await r.tick(extra, consumerExtra, batch);
  } finally {
    process.stdout.write = stdout;
    process.stderr.write = stderr;
  }
  const search = lines.filter((l) => l.stage === "search-index");
  return { response, lines, search, messages: search.map((l) => l.message), reads: r.reads.count - reads, clickhouse: r.fake.calls.length };
}

/** A debounce mark `seconds` before the database clock now, in the shape the check renders. */
async function markAgo(r: Rig, seconds: number): Promise<string> {
  const { rows } = await r.db.pg.query<{ at: string }>(
    `SELECT to_char((clock_timestamp() - make_interval(secs => $1)) AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS at`, [seconds]);
  expect(validDebounceMark(rows[0]!.at)).toBe(true);
  return rows[0]!.at;
}

/** The scope's messages as the debounced requeue sends them back (a reconcile body carrying `debounced_at`). */
const marked = (r: Rig, at: string): QueueRecord[] =>
  r.messages.map((m, n) => ({ messageId: `d-${n}`, body: JSON.stringify({ reconcile: { key: (JSON.parse(m.body) as { reconcile: { key: string } }).reconcile.key, debounced_at: at } }) }));

describe("search debounce on (hosted ClickHouse binding)", () => {
  test("within the window: requeued once with the rest of the window and a mark; no search read, no ClickHouse call, not failed", async () => {
    const r = await indexed();
    const state = r.fake.state.length;
    const t = await tick(r);
    expect(t.response.batchItemFailures).toEqual([]);
    expect(t.messages).toEqual(["search index debounced"]);
    expect([t.clickhouse, r.fake.state.length]).toEqual([0, state]);
    // The pointer stage still read each manifest; the search stage read no chunk.
    expect(t.reads).toBeLessThanOrEqual(x.keys.length);
    expect(r.requeuedWith.length).toBe(1);
    const { key, options } = r.requeuedWith[0]!;
    expect(x.keys).toContain(key);
    expect(options!.delaySeconds).toBeGreaterThanOrEqual(WINDOW - 5);
    expect(options!.delaySeconds).toBeLessThanOrEqual(WINDOW);
    expect(validDebounceMark(options!.debouncedAt!)).toBe(true);
    expect(t.search[0]).toMatchObject({
      level: "info", stage: "search-index", org_id: SCOPE.orgId, workspace_id: SCOPE.workspaceId, harness: SCOPE.harness, session_id: SCOPE.sessionId,
      reason: "debounced", remaining_s: options!.delaySeconds,
    });
    for (const f of ["source_read_ms", "index_scan_ms", "locked_apply_ms", "write_calls", "write_batches", "duration_ms"]) expect(typeof t.search[0]![f]).toBe("number");
  }, 120_000);

  test("the pointer stage is not debounced: every manifest event still reaches it and is logged", async () => {
    const r = await indexed();
    await r.db.pg.exec("DELETE FROM sessions.session_index");
    const t = await tick(r);
    // Every pointer is written again (the pointer stage ran in full), and the search pass is the one held.
    expect(t.lines.filter((l) => l.message === "pointer indexed").length).toBe(x.keys.length);
    const { rows } = await r.db.pg.query<{ n: number }>("SELECT count(*)::int AS n FROM sessions.session_index WHERE deleted_at IS NULL");
    expect(rows[0]!.n).toBe(x.keys.length);
    expect(t.messages).toEqual(["search index debounced"]);
  }, 120_000);

  test("the delay is the rest of the window, rounded up", async () => {
    const r = await indexed();
    await passAgo(r, 100);
    await tick(r);
    const delay = r.requeuedWith[0]!.options!.delaySeconds!;
    expect(delay).toBeGreaterThanOrEqual(WINDOW - 100 - 5);
    expect(delay).toBeLessThanOrEqual(WINDOW - 100 + 1);
  }, 120_000);

  test("after the window: the event runs a full pass, no requeue", async () => {
    const r = await indexed();
    await passAgo(r, WINDOW + 1);
    const t = await tick(r);
    expect(t.response.batchItemFailures).toEqual([]);
    expect(t.messages).toEqual(["search index reconciled"]);
    expect(t.search[0]).toMatchObject({ ok: true });
    expect(t.reads).toBeGreaterThan(x.keys.length);
    expect(r.requeued).toEqual([]);
    // That pass is now the last complete one: the next event is held again.
    expect((await tick(r)).messages).toEqual(["search index debounced"]);
  }, 120_000);

  test("no complete pass yet (first index): never held", async () => {
    const r = await hostedRig(x, cleanup);
    const t = await tick(r);
    expect(t.messages).toEqual(["search index reconciled"]);
    expect(r.requeued).toEqual([]);
  }, 120_000);

  test("a scope skip-current proves current is skipped, not held (the skip comes first)", async () => {
    const r = await indexed();
    const t = await tick(r, { skipCurrent: true });
    expect(t.messages).toEqual(["search index skipped"]);
    expect(t.search[0]).toMatchObject({ reason: "already_current" });
    expect(r.requeued).toEqual([]);
  }, 120_000);

  test("every pointer tombstoned (erase) is never held", async () => {
    const r = await indexed();
    await r.db.pg.exec("UPDATE sessions.session_index SET deleted_at = now()");
    const p = await indexSearchScope(SCOPE, r.search({ debounce: { seconds: WINDOW } }));
    expect(p).toMatchObject({ complete: true, reasons: ["erased"] });
    expect(p.debounced).toBeUndefined();
  }, 120_000);

  test("a removed manifest (pointer outcome deleted) is never held: its rows leave on this pass", async () => {
    const r = await indexed();
    expect(x.keys.length).toBeGreaterThan(1);
    const gone = x.keys[1]!;
    const base = r.consumer({}, ON);
    const reader = { provider: x.reader.provider, bucket: x.reader.bucket, read: (k: string, o?: { signal?: AbortSignal }) => (k === gone ? Promise.resolve(null) : x.reader.read(k, o)) };
    const deps: ConsumerDeps = { ...base, pointer: { ...base.pointer, reader } };
    const lines: string[] = [];
    const stdout = process.stdout.write;
    process.stdout.write = ((chunk: unknown, ...rest: unknown[]) => {
      lines.push(String(chunk));
      return (stdout as (...a: unknown[]) => boolean).call(process.stdout, chunk, ...rest);
    }) as typeof process.stdout.write;
    let response;
    try {
      response = await processBatch(r.messages, deps);
    } finally {
      process.stdout.write = stdout;
    }
    const parsed = lines.flatMap((l) => l.split("\n")).filter((l) => l.startsWith("{")).map((l) => JSON.parse(l) as Record<string, unknown>);
    expect(response.batchItemFailures).toEqual([]);
    expect(parsed.some((l) => l.message === "pointer indexed" && l.outcome === "deleted")).toBe(true);
    expect(parsed.filter((l) => l.stage === "search-index").map((l) => l.message)).toEqual(["search index reconciled"]);
    expect(r.requeued).toEqual([]);
  }, 120_000);

  test("the pre-read path holds in its SQL-only capture, before any object read or ClickHouse call", async () => {
    const r = await indexed();
    const t = await tick(r, { preRead: true });
    expect(t.messages).toEqual(["search index debounced"]);
    expect([t.clickhouse, t.reads <= x.keys.length]).toEqual([0, true]);
  }, 120_000);

  test("the pre-read capture checks the debounce under BOTH locks, as the base path does; a held canonical lock answers busy first", async () => {
    const r = await indexed();
    const isDebounce = (s: Record<string, unknown>) => String(s.sql).includes("clock_timestamp() AS now");
    const locks = (rows: Array<Record<string, unknown>>) => rows.map((s, i) => (String(s.sql).includes("pg_try_advisory_xact_lock") ? i : -1)).filter((i) => i >= 0);
    for (const extra of [{ preRead: true }, {}] as Array<Partial<SearchIndexDeps>>) {
      r.sql.length = 0;
      expect((await tick(r, extra)).messages).toEqual(["search index debounced"]);
      const at = r.sql.findIndex(isDebounce);
      const held = locks(r.sql);
      // The scope lock and the canonical lock, both taken (and both answered ok) before the debounce statement.
      expect(held.length).toBeGreaterThanOrEqual(2);
      expect(at).toBeGreaterThan(held[1]!);
    }
    // The canonical lock held elsewhere: busy, and the debounce statement never runs.
    let n = 0;
    const canonicalHeld = <T,>(work: (tx: SqlExecutor) => Promise<T>) =>
      r.transact((tx) => work({
        query: (sql: string, params?: unknown[]) =>
          sql.includes("pg_try_advisory_xact_lock") && n++ % 2 === 1 ? Promise.resolve({ rows: [{ ok: false }] }) as never : tx.query(sql, params),
      }));
    r.sql.length = 0;
    const busy = await tick(r, { preRead: true, transact: canonicalHeld });
    expect(busy.messages).toEqual(["search index busy, requeued"]);
    expect(r.sql.some(isDebounce)).toBe(false);
  }, 120_000);

  test("a requeue failure fails the scope's messages (SQS redelivers them), never acknowledges them", async () => {
    const r = await indexed();
    const t = await tick(r, {}, { ...ON, requeue: async () => { throw new Error("sqs unavailable"); } });
    expect(t.response.batchItemFailures.map((f) => f.itemIdentifier).sort()).toEqual(r.messages.map((m) => m.messageId).sort());
    expect(t.messages).toEqual(["search index failed"]);
  }, 120_000);

  test("no requeue binding: the debounce is off and the pass runs (a held event would have no way back)", async () => {
    const r = await indexed();
    const t = await tick(r, {}, { ...ON, requeue: undefined });
    expect(t.messages).toEqual(["search index reconciled"]);
  }, 120_000);
});

describe("search debounce: no starvation, no lost work", () => {
  test("a debounced event that comes back after the window, not proven current, runs the pass; proven current, it is acknowledged", async () => {
    const r = await indexed();
    await tick(r);
    const at = r.requeuedWith[0]!.options!.debouncedAt!;
    await passAgo(r, WINDOW + 1);
    // Unchanged since the last pass: proven current, acknowledged without a read.
    expect((await tick(r, {}, ON, marked(r, at))).search[0]).toMatchObject({ message: "search index skipped", reason: "debounce_covered" });
    // Not current (the directory invalidated, as an incomplete pass leaves it): the pass runs.
    await r.db.pg.exec("UPDATE sessions.session_directory SET event_projection_ready = false");
    const t = await tick(r, {}, ON, marked(r, at));
    expect(t.messages).toEqual(["search index reconciled"]);
    expect(r.requeued).toEqual([]);
  }, 120_000);

  test("a retry whose scope the currentness proof shows current is acknowledged (skip-current off): no read, no requeue", async () => {
    const r = await indexed();
    const at = await markAgo(r, 5);
    const t = await tick(r, {}, ON, marked(r, at));
    expect(t.response.batchItemFailures).toEqual([]);
    expect(t.messages).toEqual(["search index skipped"]);
    expect(t.search[0]).toMatchObject({ reason: "debounce_covered" });
    expect([t.clickhouse, t.reads <= x.keys.length]).toEqual([0, true]);
    expect(r.requeued).toEqual([]);
  }, 120_000);

  test("two keys: a pass after the mark, then the OTHER pointer's revision bumped: the retry is not acknowledged (held, then run)", async () => {
    const r = await indexed();
    expect(x.keys.length).toBeGreaterThan(1);
    await tick(r);
    const { key, options } = r.requeuedWith[0]!;
    const at = options!.debouncedAt!;
    // A complete pass more than a second after the mark.
    await new Promise((done) => setTimeout(done, 1100));
    expect((await indexSearchScope(SCOPE, r.search())).complete).toBe(true);
    // The other live pointer moves through the session_index trigger: the directory is no longer ready.
    const other = x.keys.find((k) => k !== key)!;
    await r.db.pg.query("UPDATE sessions.session_index SET revision = revision + 1 WHERE manifest_key = $1", [other]);
    const { rows } = await r.db.pg.query<{ ready: boolean }>("SELECT bool_or(event_projection_ready) AS ready FROM sessions.session_directory");
    expect(rows[0]!.ready).toBe(false);
    const retry = marked(r, at).filter((m) => (JSON.parse(m.body) as { reconcile: { key: string } }).reconcile.key === key);
    const held = await tick(r, {}, ON, retry);
    expect(held.lines.some((l) => l.message === "pointer indexed" && l.outcome === "unchanged")).toBe(true);
    expect(held.messages).toEqual(["search index debounced"]);
    expect(r.requeuedWith.map((q) => q.key)).toEqual([key]);
    // After the window the same retry runs the pass: the other pointer's change is never acknowledged unread.
    await passAgo(r, WINDOW + 1);
    const ran = await tick(r, {}, ON, retry);
    expect(ran.messages).toEqual(["search index reconciled"]);
    expect(ran.reads).toBeGreaterThan(1);
  }, 120_000);

  test("a retry when the last pass is stamped in the future (a clock stepped back) is never acknowledged: the pass runs", async () => {
    const r = await indexed();
    // The control: current scope, a real consumer mark, the previous complete pass stamped +60 s.
    await tick(r);
    const at = r.requeuedWith[0]!.options!.debouncedAt!;
    await passAgo(r, -60);
    const t = await tick(r, {}, ON, marked(r, at));
    expect(t.messages).toEqual(["search index reconciled"]);
    expect(r.requeued).toEqual([]);
  }, 120_000);

  test("a fresh event after a future-stamped pass is never held: the pass runs", async () => {
    const r = await indexed();
    await passAgo(r, -60);
    const t = await tick(r);
    expect(t.messages).toEqual(["search index reconciled"]);
    expect(r.requeued).toEqual([]);
  }, 120_000);

  test("a retry not proven current within the window is held for the rest of it only", async () => {
    const r = await indexed();
    await passAgo(r, 100);
    await tick(r);
    const { key, options } = r.requeuedWith[0]!;
    await r.db.pg.query("UPDATE sessions.session_index SET revision = revision + 1 WHERE manifest_key = $1", [x.keys.find((k) => k !== key)!]);
    const t = await tick(r, {}, ON, marked(r, options!.debouncedAt!).filter((m) => m.body.includes(JSON.stringify(key))));
    expect(t.messages).toEqual(["search index debounced"]);
    expect(r.requeuedWith[0]!.options!.delaySeconds!).toBeLessThanOrEqual(WINDOW - 100 + 1);
  }, 120_000);

  test("a fresh event in the same batch as retries makes the scope fresh: held, not acknowledged", async () => {
    const r = await indexed();
    const at = await markAgo(r, 5);
    expect((await tick(r, {}, ON, marked(r, at))).messages).toEqual(["search index skipped"]);
    const batch = [...marked(r, at), { messageId: "fresh", body: r.messages[0]!.body }];
    const t = await tick(r, {}, ON, batch);
    expect(t.messages).toEqual(["search index debounced"]);
  }, 120_000);

  test("a retry whose pointer stage changed the pointer is fresh: held, not acknowledged", async () => {
    const r = await indexed();
    const at = await markAgo(r, 5);
    // The pointer row is gone, so the pointer stage writes it again ("indexed", not "unchanged").
    await r.db.pg.query("DELETE FROM sessions.session_index WHERE manifest_key = $1", [x.keys[0]]);
    const t = await tick(r, {}, ON, marked(r, at));
    expect(t.lines.some((l) => l.message === "pointer indexed" && l.outcome === "indexed")).toBe(true);
    expect(t.messages).toEqual(["search index debounced"]);
  }, 120_000);

  test("a malformed or calendar-invalid mark is ignored (the event counts as fresh): held, never failed or acknowledged", async () => {
    const r = await indexed();
    // Control: a valid mark on this current scope is acknowledged.
    expect((await tick(r, {}, ON, marked(r, await markAgo(r, 5)))).messages).toEqual(["search index skipped"]);
    for (const bad of ["1970-01-01T00:00:00Z", "2026-02-30T00:00:00.000000Z", "2026-12-08T24:00:00.000000Z", "2026-12-08T10:60:00.000000Z",
      "2026-12-08T10:00:60.000000Z", "2026-13-01T00:00:00.000000Z", "0000-01-01T00:00:00.000000Z", "2025-02-29T00:00:00.000000Z"]) {
      const t = await tick(r, {}, ON, marked(r, bad));
      expect(t.response.batchItemFailures).toEqual([]);
      expect(t.messages).toEqual(["search index debounced"]);
      // The hold carries the database's own fresh mark, never the invalid one.
      expect(r.requeuedWith[0]!.options!.debouncedAt).not.toBe(bad);
    }
  }, 120_000);

  test("busy keeps the mark when every event carried one, and requeues plainly otherwise", async () => {
    const r = await indexed();
    await tick(r);
    const at = r.requeuedWith[0]!.options!.debouncedAt!;
    const held = <T,>(work: (tx: SqlExecutor) => Promise<T>) =>
      r.transact((tx) => work({
        query: (sql: string, params?: unknown[]) =>
          sql.includes("pg_try_advisory_xact_lock") ? Promise.resolve({ rows: [{ ok: false }] }) as never : tx.query(sql, params),
      }));
    const busyMarked = await tick(r, { transact: held }, ON, marked(r, at));
    expect(busyMarked.messages).toEqual(["search index busy, requeued"]);
    expect(r.requeuedWith.map((q) => q.options)).toEqual([{ debouncedAt: at }]);
    const busyFresh = await tick(r, { transact: held }, ON);
    expect(busyFresh.messages).toEqual(["search index busy, requeued"]);
    // Exactly the flag-off call: the key alone, no options argument.
    expect(r.requeuedWith).toEqual([{ key: r.requeued[0]! }]);
  }, 120_000);

  test("flag off: a marked body is an ordinary event (the mark is never read)", async () => {
    const r = await indexed();
    const t = await tick(r, {}, {}, marked(r, "2026-01-01T00:00:00.000000Z"));
    expect(t.messages).toEqual(["search index reconciled"]);
    expect(r.requeued).toEqual([]);
  }, 120_000);
});

describe("search debounce: refused shapes", () => {
  test("a window outside 1..900, a non-boolean retry, or the Postgres facts store is refused", async () => {
    const r = await indexed();
    for (const seconds of [0, -1, 1.5, 901, Number.NaN])
      await expect(indexSearchScope(SCOPE, r.search({ debounce: { seconds } }))).rejects.toThrow("search debounce: seconds must be an integer from 1 to 900");
    await expect(indexSearchScope(SCOPE, r.search({ debounce: { seconds: 60, retry: "yes" as never } }))).rejects.toThrow("retry must be a boolean");
    await expect(indexSearchScope(SCOPE, r.search({ debounce: { seconds: 60 }, outputFactsStore: (() => ({})) as never }))).rejects.toThrow(
      "search debounce: not supported with the Postgres output facts store",
    );
  }, 120_000);
});
