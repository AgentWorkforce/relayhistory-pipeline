/**
 * T95: writeDirectoryEvents against a concurrent marker or source mutation, on real PostgreSQL with two independent
 * connections (SESSION_INGEST_TEST_PG_URL, the hold harness's owned loopback fixture; run.ts gives disposable
 * postgres:15/16/17). Synthetic data only, one scratch database per run, dropped afterwards.
 *
 * Every interleaving is forced by row locks held in an open transaction and proven from pg_stat_activity/pg_locks
 * (hold-harness/two-conn.ts expectBlocks), never from timing: the holder runs its step to completion inside BEGIN,
 * the waiter's statement starts and is observed in a Lock wait with the holder in pg_blocking_pids, then the holder
 * commits (or rolls back) and the waiter's outcome is asserted.
 *
 *   1 source revision: B bumps the source revision (its trigger re-dirties the marker and bumps the directory epoch);
 *     A's write waits on the marker row, then refuses. Pending/readiness/metadata are preserved; a fresh retry writes.
 *   2 marker only: B re-dirties the marker alone (no source or directory change); A waits, then refuses; a retry with
 *     the same inputs writes, so the refusal was the marker race and nothing else.
 *   3 membership: B adds a sibling source to the canonical identity (new marker, directory epoch bump); A passes the
 *     marker, waits on the directory row, then refuses. A retry with both sources and the new epoch writes and
 *     cleans both markers.
 *   4 control: B's revision bump rolls back; A's waited write then succeeds (the refusal in 1 is B's commit, not the
 *     wait).
 *   5 reverse order: A's write holds the marker and directory row; B's revision bump waits, then invalidates
 *     readiness and re-dirties the marker without erasing the metadata A wrote.
 *
 * guardReason (T95 diagnostic). STANDALONE BASELINE (this base): writeDirectoryEvents returns only `{ written }`, so a
 * refusal carries no reason and GUARD_REASON_REQUIRED is false. When review/pipe-transition-lead-t95-diag-label lands
 * (an optional refusal `guardReason`, derived from the same statement snapshot), an INTEGRATED run tightens by setting
 * GUARD_REASON_REQUIRED to true: every refusal must then carry a reason from the fixed enum and inside the case's
 * allowed set below. Even now, a reason that is present is held to the enum, the case's set and the no-identifier
 * check, and a successful write must carry none. The allowed sets include `indeterminate` wherever the predicate
 * vector cannot prove a single cause from the same snapshot (the T95 spec: one false group plus an unevaluable one,
 * or all predicates true yet no updated row).
 */
import { afterAll, beforeAll, describe, expect, setDefaultTimeout, test } from "bun:test";
import pg from "pg";
import type { SqlExecutor } from "@rhc/lib/pipeline/queue.ts";
import {
  directoryEventsFromProjection,
  writeDirectoryEvents,
  type DirectoryEventInput,
} from "../session-directory-events.ts";
import { projectSessionDirectory } from "../session-directory-projector.ts";
import type { SessionDirectoryKey } from "../session-directory-summary.ts";
import {
  fixturePgUrl,
  migrateAsOwner,
  scratchDatabase,
  serverMajor,
  type ScratchDatabase,
} from "../../session-ingest/__tests__/hold-harness/pg.ts";
import {
  expectBlocks,
  openPair,
  type BlockReceipt,
  type Conn,
  type Pair,
} from "../../session-ingest/__tests__/hold-harness/two-conn.ts";

setDefaultTimeout(300_000);
const url = fixturePgUrl();

/** The diag-label writer's refusal enum (T95). */
const GUARD_REASONS = ["marker", "target", "sources", "identity", "epoch", "multiple", "indeterminate"] as const;
type GuardReason = (typeof GUARD_REASONS)[number];
/** STANDALONE BASELINE: false. INTEGRATED (diag-label landed): set to true, so a refusal without a reason fails. */
const GUARD_REASON_REQUIRED = false;

const ORG = "org-t95-fixture";
const WORKSPACE = "ws-t95-fixture";
const HARNESS = "codex";
const keyFor = (n: number): SessionDirectoryKey => ({ orgId: ORG, workspaceId: WORKSPACE, harness: HARNESS, sessionId: `t95-sess-${n}` });
const manifest = (n: number, part: string) => `t95-manifest-${n}-${part}`;
const traceId = (n: number, part: number) =>
  `019a1f3c-8e2b-7c41-9d3a-${(n * 16 + part).toString(16).padStart(12, "0")}`;

const events = directoryEventsFromProjection(
  ["e1", "e2", "e3"].map((event_id, i) => ({
    machine_id: "t95-machine-a",
    event_id,
    source: HARNESS,
    session_id: "t95-sess",
    kind: "assistant",
    ts: `2026-10-01T00:00:0${i}.000001Z`,
    input_tokens: 1,
    output_tokens: 2,
    reasoning_tokens: 0,
    cache_read_tokens: 0,
    cache_create_tokens: 0,
    cache_create_5m_tokens: 0,
    cache_create_1h_tokens: 0,
    cost_usd_micros: null,
    task_ref: null,
    task_title: null,
    task_status: null,
  })),
);
const input = (key: SessionDirectoryKey, expectedEpoch: string, sources: DirectoryEventInput["sources"]): DirectoryEventInput => ({
  sourceSessionId: key.sessionId,
  expectedEpoch,
  sources,
  events,
});
const asExecutor = (c: Pick<Conn, "query"> | pg.Client) => c as unknown as SqlExecutor;

describe.skipIf(!url)("T95 directory write vs concurrent marker/source mutation (real PostgreSQL, two connections)", () => {
  const cleanups: Array<() => Promise<unknown>> = [];
  let db: ScratchDatabase;
  let pair: Pair;
  let setup: pg.Client;

  beforeAll(async () => {
    const major = await serverMajor(url!);
    db = await scratchDatabase(url!, { bootstrap: true, prefix: "t95dir" });
    cleanups.push(() => db.drop());
    await migrateAsOwner(db.ownerUrl);
    setup = new pg.Client({ connectionString: db.ownerUrl, application_name: "t95-dir:setup" });
    await setup.connect();
    cleanups.push(() => setup.end());
    // a = the directory writer, b = the mutator; the observer is the fixture superuser (reads other backends' waits).
    pair = await openPair({ url: db.ownerUrl, observerUrl: db.fixtureUrl, names: ["writer", "mutator"] });
    cleanups.push(() => pair.close());
    const version = (await setup.query("SELECT current_setting('server_version') AS v")).rows[0].v;
    console.log(`# t95 two-conn fixture: PostgreSQL ${version} (major ${major}), scratch database ${db.name}`);
  });
  afterAll(async () => {
    for (const c of cleanups.splice(0).reverse()) await c().catch(() => {});
  }, 120_000);

  /** One source pointer, then the directory row projected from it: marker epoch 1 dirty, directory epoch 0 unready. */
  async function seed(n: number): Promise<SessionDirectoryKey> {
    const key = keyFor(n);
    await insertSource(setup, key, key.sessionId, null, manifest(n, "a"), traceId(n, 0));
    await projectSessionDirectory(asExecutor(setup), key);
    const s = await state(key);
    expect(s.directory).toMatchObject({ epoch: "0", ready: false, version: 0 });
    expect(s.markers).toEqual([{ source: key.sessionId, epoch: "1", dirty: true }]);
    return key;
  }
  function insertSource(c: Pick<Conn, "query">, key: SessionDirectoryKey, sessionId: string, canonical: string | null, manifestKey: string, trace: string) {
    return c.query(
      `INSERT INTO sessions.session_index(org_id,workspace_id,harness,session_id,canonical_session_id,machine_id,user_id,created_at,last_activity_at,storage_provider,bucket,manifest_key,raw_format,trace_id,revision,event_count)
       VALUES($1,$2,$3,$4,$5,'t95-machine-a','t95-user','2026-10-01','2026-10-02','s3','t95-bucket',$6,'ndjson',$7,1,99)`,
      [key.orgId, key.workspaceId, key.harness, sessionId, canonical, manifestKey, trace],
    );
  }
  const bumpRevision = (key: SessionDirectoryKey) => (c: Conn) =>
    c.query("UPDATE sessions.session_index SET revision=revision+1 WHERE org_id=$1 AND workspace_id=$2 AND harness=$3 AND session_id=$4",
      [key.orgId, key.workspaceId, key.harness, key.sessionId]).then((r) => r.rowCount);

  async function state(key: SessionDirectoryKey) {
    const directory = (await setup.query(
      `SELECT event_count::int AS event_count,event_projection_ready AS ready,event_projection_epoch::text AS epoch,
        event_projection_version::int AS version,event_projection_sources AS sources,event_projected_at AS projected_at
       FROM sessions.session_directory WHERE org_id=$1 AND workspace_id=$2 AND harness=$3 AND session_id=$4`,
      [key.orgId, key.workspaceId, key.harness, key.sessionId])).rows;
    expect(directory).toHaveLength(1);
    const markers = (await setup.query(
      `SELECT source_session_id AS source,epoch::text AS epoch,dirty FROM sessions.session_directory_event_pending
       WHERE org_id=$1 AND workspace_id=$2 AND harness=$3 AND source_session_id LIKE $4 ORDER BY source_session_id`,
      [key.orgId, key.workspaceId, key.harness, `${key.sessionId}%`])).rows;
    const times = (await setup.query(
      "SELECT count(*)::int AS n FROM sessions.session_directory_event_times WHERE org_id=$1 AND workspace_id=$2 AND harness=$3 AND session_id=$4",
      [key.orgId, key.workspaceId, key.harness, key.sessionId])).rows[0].n as number;
    return { directory: directory[0]!, markers, times };
  }

  /**
   * The waiter is inside the expected statement, in a Lock wait on the other backend, and waiting for a row of the
   * expected table: a row-lock waiter holds the heavyweight `tuple` lock of the row it queues for (granted) while it
   * waits on the holder's transaction id, so the tuple lock's relation names the table the wait is on. `null`: an
   * INSERT ... ON CONFLICT pre-check waits on the in-progress xid of the conflicting row with no tuple lock, so the
   * waiter must hold none (the marker's final state is that case's evidence).
   */
  const expectWaitingIn = async (receipt: BlockReceipt, fragment: string, table: string | null) => {
    expect(receipt.waitEventType).toBe("Lock");
    expect(receipt.blockingPids).toContain(receipt.holderPid);
    expect(receipt.query ?? "").toContain(fragment);
    expect(receipt.waiting.map((l) => l.locktype)).toEqual(["transactionid"]);
    const rows = (await pair.observer.query(
      `SELECT c.relname FROM pg_locks l JOIN pg_class c ON c.oid=l.relation
       WHERE l.pid=$1 AND l.locktype='tuple' AND l.granted ORDER BY 1`, [receipt.pid])).rows;
    expect(rows.map((x) => x.relname)).toEqual(table === null ? [] : [table]);
  };

  /**
   * The result is `{ written }` plus, at most, a bounded `guardReason`. A success carries no reason. A refusal's reason,
   * when present, is one fixed enum label within the case's allowed set and names no fixture identifier; absent is
   * accepted only in the STANDALONE BASELINE (GUARD_REASON_REQUIRED false).
   */
  function expectBoundedResult(result: unknown, written: boolean, allowed: readonly GuardReason[], key: SessionDirectoryKey) {
    const r = result as { written?: unknown; guardReason?: unknown };
    for (const field of Object.keys(r)) expect(["written", "guardReason"]).toContain(field);
    expect(r.written).toBe(written);
    if (written) {
      expect(r.guardReason).toBeUndefined();
      return;
    }
    if (r.guardReason === undefined) {
      expect(GUARD_REASON_REQUIRED).toBe(false);
      return;
    }
    expect(GUARD_REASONS as readonly unknown[]).toContain(r.guardReason);
    expect(allowed as readonly unknown[]).toContain(r.guardReason);
    const text = JSON.stringify(r);
    for (const id of [key.orgId, key.workspaceId, key.sessionId, "t95-manifest", "t95-machine", "t95-user", "t95-bucket"])
      expect(text).not.toContain(id);
  }

  test("1. source revision bump: A's write waits on the marker B re-dirtied, then refuses; state preserved; retry writes", async () => {
    const key = await seed(1);
    const before = await state(key);
    const r = await expectBlocks(pair, {
      holder: pair.b, waiter: pair.a,
      hold: bumpRevision(key),
      wait: (c) => writeDirectoryEvents(asExecutor(c), key, input(key, "0", [{ manifestKey: manifest(1, "a"), revision: "1" }])),
      whileBlocked: (receipt) => expectWaitingIn(receipt, "captured AS MATERIALIZED", "session_directory_event_pending"),
    });
    expect(r.held).toBe(1);
    expect(r.holderEnded.ok).toBe(true);
    if (!r.waited.ok) throw Error(`writer failed: ${JSON.stringify(r.waited.error)}`);
    expectBoundedResult(r.waited.value, false, ["marker", "indeterminate"], key);
    const after = await state(key);
    // B's invalidation stands; A wrote nothing (metadata, sources, projected_at, times) and cleaned no marker.
    expect(after.directory).toEqual({ ...before.directory, epoch: "1", ready: false });
    expect(after.markers).toEqual([{ source: key.sessionId, epoch: "2", dirty: true }]);
    expect(after.times).toBe(0);
    // The retry with the inputs a fresh pass reads writes and cleans the marker.
    expect(await writeDirectoryEvents(asExecutor(setup), key, input(key, "1", [{ manifestKey: manifest(1, "a"), revision: "2" }])))
      .toEqual({ written: true });
    const retried = await state(key);
    expect(retried.directory).toMatchObject({ epoch: "1", ready: true, version: 1, event_count: 3, sources: { [manifest(1, "a")]: "2" } });
    expect(retried.markers).toEqual([{ source: key.sessionId, epoch: "2", dirty: false }]);
    expect(retried.times).toBe(3);
  });

  test("2. marker only: B re-dirties the marker alone; A waits on it, then refuses; the same inputs retried write", async () => {
    const key = await seed(2);
    const before = await state(key);
    const sources = [{ manifestKey: manifest(2, "a"), revision: "1" }];
    const r = await expectBlocks(pair, {
      holder: pair.b, waiter: pair.a,
      hold: (c) => c.query(
        `UPDATE sessions.session_directory_event_pending SET epoch=epoch+1,dirty=true
         WHERE org_id=$1 AND workspace_id=$2 AND harness=$3 AND source_session_id=$4`,
        [key.orgId, key.workspaceId, key.harness, key.sessionId]).then((x) => x.rowCount),
      wait: (c) => writeDirectoryEvents(asExecutor(c), key, input(key, "0", sources)),
      whileBlocked: (receipt) => expectWaitingIn(receipt, "captured AS MATERIALIZED", "session_directory_event_pending"),
    });
    expect(r.held).toBe(1);
    if (!r.waited.ok) throw Error(`writer failed: ${JSON.stringify(r.waited.error)}`);
    expectBoundedResult(r.waited.value, false, ["marker", "indeterminate"], key);
    const after = await state(key);
    // Sources and the directory row are untouched by B; only the marker moved.
    expect(after.directory).toEqual(before.directory);
    expect(after.markers).toEqual([{ source: key.sessionId, epoch: "2", dirty: true }]);
    expect(after.times).toBe(0);
    expect(await writeDirectoryEvents(asExecutor(setup), key, input(key, "0", sources))).toEqual({ written: true });
    const retried = await state(key);
    expect(retried.directory).toMatchObject({ epoch: "0", ready: true, event_count: 3 });
    expect(retried.markers).toEqual([{ source: key.sessionId, epoch: "2", dirty: false }]);
  });

  test("3. membership: B adds a sibling source; A passes the marker, waits on the directory row, then refuses; retry writes both", async () => {
    const key = await seed(3);
    const before = await state(key);
    const sibling = `${key.sessionId}-sibling`;
    const r = await expectBlocks(pair, {
      holder: pair.b, waiter: pair.a,
      hold: (c) => insertSource(c, key, sibling, key.sessionId, manifest(3, "b"), traceId(3, 1)).then((x) => x.rowCount),
      wait: (c) => writeDirectoryEvents(asExecutor(c), key, input(key, "0", [{ manifestKey: manifest(3, "a"), revision: "1" }])),
      // B never touched A's marker: A locks it, then queues for the directory row B's trigger updated.
      whileBlocked: (receipt) => expectWaitingIn(receipt, "captured AS MATERIALIZED", "session_directory"),
    });
    expect(r.held).toBe(1);
    if (!r.waited.ok) throw Error(`writer failed: ${JSON.stringify(r.waited.error)}`);
    expectBoundedResult(r.waited.value, false, ["epoch", "indeterminate"], key);
    const after = await state(key);
    expect(after.directory).toEqual({ ...before.directory, epoch: "1", ready: false });
    // The writer's own marker is untouched (still dirty, same epoch); the sibling's new marker is dirty.
    expect(after.markers).toEqual([
      { source: key.sessionId, epoch: "1", dirty: true },
      { source: sibling, epoch: "1", dirty: true },
    ]);
    expect(after.times).toBe(0);
    const both = [{ manifestKey: manifest(3, "a"), revision: "1" }, { manifestKey: manifest(3, "b"), revision: "1" }];
    expect(await writeDirectoryEvents(asExecutor(setup), key, input(key, "1", both))).toEqual({ written: true });
    const retried = await state(key);
    expect(retried.directory).toMatchObject({ epoch: "1", ready: true, event_count: 3 });
    expect(retried.markers).toEqual([
      { source: key.sessionId, epoch: "1", dirty: false },
      { source: sibling, epoch: "1", dirty: false },
    ]);
  });

  test("4. control: B's revision bump rolls back; A's waited write succeeds with no reason", async () => {
    const key = await seed(4);
    const r = await expectBlocks(pair, {
      holder: pair.b, waiter: pair.a, holderEnd: "rollback",
      hold: bumpRevision(key),
      wait: (c) => writeDirectoryEvents(asExecutor(c), key, input(key, "0", [{ manifestKey: manifest(4, "a"), revision: "1" }])),
      whileBlocked: (receipt) => expectWaitingIn(receipt, "captured AS MATERIALIZED", "session_directory_event_pending"),
    });
    expect(r.holderEnded.ok).toBe(true);
    if (!r.waited.ok) throw Error(`writer failed: ${JSON.stringify(r.waited.error)}`);
    expectBoundedResult(r.waited.value, true, [], key);
    const after = await state(key);
    expect(after.directory).toMatchObject({ epoch: "0", ready: true, version: 1, event_count: 3, sources: { [manifest(4, "a")]: "1" } });
    expect(after.markers).toEqual([{ source: key.sessionId, epoch: "1", dirty: false }]);
    expect(after.times).toBe(3);
  });

  test("5. reverse order: A's write holds; B's revision bump waits, then invalidates without erasing A's metadata", async () => {
    const key = await seed(5);
    const r = await expectBlocks(pair, {
      holder: pair.a, waiter: pair.b,
      hold: (c) => writeDirectoryEvents(asExecutor(c), key, input(key, "0", [{ manifestKey: manifest(5, "a"), revision: "1" }])),
      wait: bumpRevision(key),
      // B's pointer trigger re-dirties the marker with INSERT ... ON CONFLICT DO UPDATE: its unique pre-check waits on
      // the xid of A's uncommitted marker version (A's clean_marker), with no tuple lock.
      whileBlocked: (receipt) => expectWaitingIn(receipt, "UPDATE sessions.session_index", null),
    });
    expectBoundedResult(r.held, true, [], key);
    expect(r.holderEnded.ok).toBe(true);
    expect(r.waited).toMatchObject({ ok: true, value: 1 });
    const after = await state(key);
    // The last good metadata stays; readiness is withdrawn and the marker re-dirtied for the next pass.
    expect(after.directory).toMatchObject({ epoch: "1", ready: false, version: 1, event_count: 3, sources: { [manifest(5, "a")]: "1" } });
    expect(after.directory.projected_at).not.toBeNull();
    expect(after.markers).toEqual([{ source: key.sessionId, epoch: "2", dirty: true }]);
    expect(after.times).toBe(3);
    // A pass that still holds A's inputs is refused; the fresh inputs write.
    const stale = await writeDirectoryEvents(asExecutor(setup), key, input(key, "0", [{ manifestKey: manifest(5, "a"), revision: "1" }]));
    // Two groups proven false in one snapshot (epoch 0 vs 1, revision 1 vs 2): the spec's `multiple`.
    expectBoundedResult(stale, false, ["multiple"], key);
    expect(await writeDirectoryEvents(asExecutor(setup), key, input(key, "1", [{ manifestKey: manifest(5, "a"), revision: "2" }])))
      .toEqual({ written: true });
  });
});
