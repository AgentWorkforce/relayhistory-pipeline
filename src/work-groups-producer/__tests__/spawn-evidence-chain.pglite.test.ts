/**
 * Milestone M2: a spawn tree reaches a published work group end to end. A parent session's
 * relationship record cites its tool call by tool_use_id; the canonical reader resolves that
 * private reference to the projected tool-call event, the desktop catalog writer stores it as
 * evidence_event_id, and the producer publishes one singly rooted spawn group. Synthetic,
 * secret-free fixtures in a temporary fs object store and an in-process PGlite database.
 */
import { afterAll, afterEach, beforeAll, beforeEach, expect, test } from "bun:test";
import { PGlite } from "@electric-sql/pglite";
import { btree_gin } from "@electric-sql/pglite/contrib/btree_gin";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { deliveryMachine } from "../../../packages/pipeline/src/lib/pipeline/relayhistory-projection.ts";
import { SESSION_BOOTSTRAP_FILES } from "../../hoopdb/session-bootstrap-chain.ts";
import { writeDirectoryCatalog, writeLegacyDirectoryCatalog } from "../../hoopdb/session-directory-catalog.ts";
import { readCanonicalScope } from "../../session-read-api/canonical-projection.ts";
import { ID, SCOPE, T0, activity, decompress, exportStreamScope, prefixFor } from "../../session-read-api/__tests__/stream-fixture.ts";
import type { WorkGroupsPage } from "../../shared/work-groups/index.ts";
import { produceWorkGroupsOnce, sqlWorkGroupsProducerStore } from "../producer.ts";

const root = join(import.meta.dir, "../../..");
const read = (path: string) => readFileSync(join(root, path), "utf8");
const BIG = { maxScopeBytes: 1 << 30, maxScopeEvents: 1 << 24, maxRows: 1 << 24, insertBatch: 100 };
const CHILD = "child-spawn";
const ORIGIN = "capacity:spawn";
const MACHINE = deliveryMachine(ID.workspaceId, ORIGIN);
let db: PGlite;
const cleanup: Array<() => Promise<unknown>> = [];

beforeAll(async () => {
  db = new PGlite({ extensions: { btree_gin, pg_trgm } });
  await db.exec(read("supabase/tests/supabase_shim.sql"));
  for (const file of SESSION_BOOTSTRAP_FILES) await db.exec(read(file));
  for (const file of readdirSync(join(root, "supabase/migrations")).sort())
    await db.exec(read(`supabase/migrations/${file}`));
  await db.exec("GRANT USAGE ON SCHEMA sessions TO search_consumer_runtime");
}, 120_000);
afterAll(async () => { await db?.close(); });
afterEach(async () => { for (const c of cleanup.splice(0)) await c(); });
beforeEach(async () => {
  await db.exec(`TRUNCATE sessions.work_group_snapshots, sessions.session_directory CASCADE;
    TRUNCATE sessions.session_intel_controls;`);
});

/** The parent's canonical read: one spawn tool call and the relationship that cites it. */
async function parentRead() {
  const x = await exportStreamScope([
    activity(MACHINE, ORIGIN, "tool_call", "call-spawn", T0 + 1000, { tool_use_id: "toolu-spawn", name: "Task", input: { prompt: "synthetic" } }, "1", 1),
    activity(MACHINE, ORIGIN, "relationship", "edge-spawn", T0 + 2000, {
      relationship_uid: "edge-spawn", child_session_id: CHILD, relationship: "delegated",
      evidence_kind: "claude_subagent_meta", evidence_ref: "toolu-spawn", spawned_at_ms: T0, updated_ms: T0,
    }, "1", 2),
  ]);
  cleanup.push(x.dispose);
  const w = await readCanonicalScope(SCOPE, x.keys, { reader: x.reader, store: x.store, prefixFor, decompress }, BIG, 7, x.canonicalId);
  expect(w.complete).toBe(true);
  expect(JSON.stringify(w.projectionRows)).not.toContain("evidence_ref");
  return w;
}

async function seedDirectory(parent: string) {
  for (const session of [parent, CHILD])
    await db.query(
      `INSERT INTO sessions.session_directory
       (org_id,workspace_id,harness,session_id,created_at,last_activity_at,
        event_projection_version,event_projection_ready,event_projection_epoch,event_projected_at,event_projection_sources)
       VALUES($1,$2,$3,$4,now(),now(),1,true,1,now(),'{"fixture":1}'::jsonb)`,
      [ID.orgId, ID.workspaceId, SCOPE.harness, session],
    );
  await db.exec("INSERT INTO sessions.session_intel_controls(scope,feature,enabled,updated_by) VALUES('global','work_groups',true,'test')");
  await db.query(
    "INSERT INTO sessions.session_intel_controls(scope,org_id,workspace_id,feature,enabled,updated_by) VALUES('workspace',$1,$2,'work_groups',true,'test')",
    [ID.orgId, ID.workspaceId],
  );
}

async function produce(): Promise<{ stats: Awaited<ReturnType<typeof produceWorkGroupsOnce>>; pages: WorkGroupsPage[] }> {
  const pages: WorkGroupsPage[] = [];
  await db.exec("SET ROLE service_role");
  try {
    const store = sqlWorkGroupsProducerStore(db);
    const recording = { ...store, async publish(o: string, ws: string, page: WorkGroupsPage) { pages.push(page); await store.publish(o, ws, page); } };
    return { stats: await produceWorkGroupsOnce(recording, new Set([ID.workspaceId]), new Date(T0 + 60_000)), pages };
  } finally {
    await db.exec("RESET ROLE");
  }
}

test("a resolved spawn relationship publishes one singly rooted spawn group", async () => {
  const w = await parentRead();
  const parent = w.directorySessionId!;
  expect(w.catalog.relationships).toEqual([expect.objectContaining({
    relationshipUid: "edge-spawn", childSessionId: CHILD, relationshipKind: "subagent", evidenceKind: "tool_use",
    evidenceEventId: `${MACHINE}:call-spawn`, evidenceObservedAt: new Date(T0 + 1000).toISOString(),
  })]);
  await seedDirectory(parent);
  const key = { orgId: ID.orgId, workspaceId: ID.workspaceId, harness: SCOPE.harness, sessionId: parent };
  expect(await writeDirectoryCatalog(db as never, key, w.catalog, { expectedEpoch: "1" })).toEqual({ written: true });
  expect((await db.query(
    "SELECT relationship_kind,evidence_kind,evidence_event_id FROM sessions.session_directory_relationships WHERE relationship_uid='edge-spawn'",
  )).rows).toEqual([{ relationship_kind: "subagent", evidence_kind: "tool_use", evidence_event_id: `${MACHINE}:call-spawn` }]);

  const { stats, pages } = await produce();
  expect(stats).toMatchObject({ workspaces: 1, published: 1, groups: 1, failed: 0 });
  const groups = pages.flatMap((p) => p.groups);
  expect(groups).toHaveLength(1);
  const group = groups[0]!;
  expect(group.ownerSessions).toEqual([{ source: SCOPE.harness, sessionId: parent }]);
  expect(group.members.map((m) => [m.session.sessionId, m.role])).toEqual(
    [[parent, "owner"], [CHILD, "contributor"]].sort((a, b) => (a[0]! < b[0]! ? -1 : 1)),
  );
  expect(group.edges).toEqual([expect.objectContaining({
    kind: "spawn",
    from: { source: SCOPE.harness, sessionId: parent },
    to: { source: SCOPE.harness, sessionId: CHILD },
  })]);
  expect(JSON.stringify(pages)).not.toContain("toolu-spawn");
  expect(JSON.stringify(pages)).not.toContain("evidence_ref");
}, 60_000);

test("the legacy catalog writer (desktop catalog off) stores no spawn evidence, so no spawn group is published", async () => {
  const w = await parentRead();
  await seedDirectory(w.directorySessionId!);
  const key = { orgId: ID.orgId, workspaceId: ID.workspaceId, harness: SCOPE.harness, sessionId: w.directorySessionId! };
  await writeLegacyDirectoryCatalog(db as never, key, w.catalog, { expectedEpoch: "1" });
  const { pages } = await produce();
  expect(pages.flatMap((p) => p.groups)).toEqual([]);
}, 60_000);
