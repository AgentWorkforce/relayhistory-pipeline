import { afterAll, beforeAll, beforeEach, describe, expect, test } from "bun:test";
import { PGlite } from "@electric-sql/pglite";
import { btree_gin } from "@electric-sql/pglite/contrib/btree_gin";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import pageOne from "../../shared/work-groups/fixtures/page-one.json";
import { workGroupsPageSchema } from "../../shared/work-groups/index.ts";
import { SESSION_BOOTSTRAP_FILES } from "../../hoopdb/session-bootstrap-chain.ts";
import { produceWorkGroupsOnce, sqlWorkGroupsProducerStore } from "../producer.ts";

const root = join(import.meta.dir, "../../..");
const read = (path: string) => readFileSync(join(root, path), "utf8");
const ORG = "org-a";
const WS = "example-workspace";
const VIEWER = "viewer-a";
let db: PGlite;

beforeAll(async () => {
  db = new PGlite({ extensions: { btree_gin, pg_trgm } });
  await db.exec(read("supabase/tests/supabase_shim.sql"));
  for (const file of SESSION_BOOTSTRAP_FILES) await db.exec(read(file));
  for (const file of readdirSync(join(root, "supabase/migrations")).sort())
    await db.exec(read(`supabase/migrations/${file}`));
  await db.exec("GRANT USAGE ON SCHEMA sessions TO search_consumer_runtime");
  await db.exec(read("supabase/bootstrap/session_read_api_role.sql").split("\n").filter((line) => !line.startsWith("\\")).join("\n"));
}, 120_000);
afterAll(async () => { await db?.close(); });
beforeEach(async () => {
  await db.exec(`TRUNCATE sessions.work_group_snapshots, sessions.session_directory CASCADE;
    TRUNCATE sessions.session_index, sessions.session_intel_controls, sessions.session_event_facts;`);
});

async function seedDirectory() {
  for (const session of ["example-a", "example-b", "example-child"]) {
    await db.query(
      `INSERT INTO sessions.session_index
       (org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,
        storage_provider,bucket,manifest_key,raw_format,trace_id,revision,event_count)
       VALUES($1,$2,'synthetic',$3,'machine','user',now(),now(),
              's3','bucket','manifest-'||$3,'ndjson','019a1f3c-8e2b-7c41-9d3a-5b6f0e2a7c18',1,1)`,
      [ORG, WS, session],
    );
    await db.query(
      `INSERT INTO sessions.session_directory
       (org_id,workspace_id,harness,session_id,created_at,last_activity_at,
        event_projection_version,event_projection_ready,event_projected_at,event_projection_sources,
        work_group_spawn_evidence_version,work_group_spawn_evidence_projected_at)
       VALUES($1,$2,'synthetic',$3,now(),now(),1,true,now(),'{"fixture":1}'::jsonb,1,now())`,
      [ORG, WS, session],
    );
  }
  for (const [session, user] of [["example-a", VIEWER], ["example-child", VIEWER], ["example-b", "viewer-b"]])
    await db.query(
      `INSERT INTO sessions.session_directory_users
       (org_id,workspace_id,harness,session_id,user_id,last_activity_at)
       VALUES($1,$2,'synthetic',$3,$4,now())`,
      [ORG, WS, session, user],
    );
}

async function publish(snapshotId = "snapshot-a", groups = pageOne.groups) {
  const page = { ...pageOne, snapshotId, groups, nextCursor: null };
  await db.exec("SET ROLE service_role");
  try {
    return (await db.query<{ snapshot_id: string }>(
      "SELECT sessions.work_groups_publish_v1($1,$2,$3::jsonb) AS snapshot_id",
      [ORG, WS, JSON.stringify(page)],
    )).rows[0]!.snapshot_id;
  } finally {
    await db.exec("RESET ROLE");
  }
}

async function page(viewer: string, snapshotId: string | null = null, after: string | null = null, limit = 50) {
  await db.exec("BEGIN; SET LOCAL ROLE bulls96_read_api");
  try {
    await db.query("SELECT set_config('bulls96_read.org_id',$1,true),set_config('bulls96_read.workspace_id',$2,true)", [ORG, WS]);
    return (await db.query<Record<string, unknown>>(
      "SELECT * FROM sessions.work_groups_page_v1($1,$2,$3,$4,$5,$6)",
      [ORG, WS, viewer, snapshotId, after, limit],
    )).rows[0] ?? null;
  } finally {
    await db.exec("ROLLBACK");
  }
}

describe("work-groups storage and reader", () => {
  test("the service-role producer reaches directory evidence only through bounded definer readers", async () => {
    await seedDirectory();
    await db.query(
      `INSERT INTO sessions.session_directory_relationships
       (org_id,workspace_id,harness,parent_session_id,relationship_uid,child_session_id,
        relationship_kind,evidence_kind,evidence_event_id,evidence_observed_at)
       VALUES($1,$2,'synthetic','example-a','spawn-1','example-child',
              'subagent','tool_use','event-spawn-1','2026-12-06T12:00:00Z')`,
      [ORG, WS],
    );
    await db.query(
      `INSERT INTO sessions.session_directory_agents
       (org_id,workspace_id,harness,session_id,agent_name,agent_name_normalized,last_activity_at,registration_ref)
       VALUES
         ($1,$2,'synthetic','example-a','relay-parent','relay-parent',now(),'agent_parent-1'),
         ($1,$2,'synthetic','example-child','relay-child','relay-child',now(),'agent_child-2')`,
      [ORG, WS],
    );
    await db.exec("INSERT INTO sessions.session_intel_controls(scope,feature,enabled,updated_by) VALUES('global','work_groups',true,'test')");
    await db.query(
      "INSERT INTO sessions.session_intel_controls(scope,org_id,workspace_id,feature,enabled,updated_by) VALUES('workspace',$1,$2,'work_groups',true,'test')",
      [ORG, WS],
    );

    await db.exec("SET ROLE service_role");
    try {
      expect(await produceWorkGroupsOnce(sqlWorkGroupsProducerStore(db), new Set([WS]), new Date("2026-12-06T12:01:00Z")))
        .toMatchObject({ workspaces: 1, published: 1, groups: 1, failed: 0 });
    } finally {
      await db.exec("RESET ROLE");
    }
    const row = await page(VIEWER);
    expect((row?.groups as Array<{ memberCount: number }>)[0]?.memberCount).toBe(2);
    expect((row?.groups as Array<{ members: Array<{ displayName: string; registrationRef: string }> }>)[0]?.members
      .map((member) => [member.displayName, member.registrationRef]))
      .toEqual([["relay-parent", "agent_parent-1"], ["relay-child", "agent_child-2"]]);
    const acl = await db.query<{ fn: string; allowed: boolean }>(
      `SELECT p.oid::regprocedure::text AS fn,has_function_privilege('service_role',p.oid,'EXECUTE') AS allowed
         FROM pg_proc AS p WHERE p.oid IN (
           'sessions.work_groups_workspaces_v1(text[],text,text,integer)'::regprocedure,
           'sessions.work_groups_spawn_rows_v1(text,text,integer)'::regprocedure,
           'sessions.work_groups_publish_v1(text,text,jsonb)'::regprocedure)
         ORDER BY fn`,
    );
    expect(acl.rows).toHaveLength(3);
    expect(acl.rows.every((entry) => entry.allowed)).toBe(true);
  });

  test("the workspace reader keyset-pages beyond 1000 in bytewise org/workspace order", async () => {
    const workspaceIds = Array.from({ length: 1_005 }, (_, index) => `workspace-${String(index).padStart(4, "0")}`);
    await db.query(
      `INSERT INTO sessions.session_directory
       (org_id,workspace_id,harness,session_id,created_at,last_activity_at)
       SELECT 'org-page',value,'synthetic',value,now(),now()
         FROM jsonb_array_elements_text($1::jsonb) AS value`,
      [JSON.stringify(workspaceIds)],
    );

    await db.exec("SET ROLE service_role");
    try {
      const store = sqlWorkGroupsProducerStore(db);
      const first = await store.workspaces("*", null, 1_001);
      expect(first).toHaveLength(1_001);
      expect([first[0], first[999], first[1_000]]).toEqual([
        { orgId: "org-page", workspaceId: "workspace-0000" },
        { orgId: "org-page", workspaceId: "workspace-0999" },
        { orgId: "org-page", workspaceId: "workspace-1000" },
      ]);
      const second = await store.workspaces("*", first[999]!, 1_001);
      expect(second).toEqual(workspaceIds.slice(1_000).map((workspaceId) => ({ orgId: "org-page", workspaceId })));
      await expect(db.query(
        "SELECT * FROM sessions.work_groups_workspaces_v1(NULL,'org-page',NULL,10)",
      )).rejects.toMatchObject({ code: "22023" });
    } finally {
      await db.exec("RESET ROLE");
    }
  });

  test("hosted declaration locators reach a populated shared-task group through producer, storage and route with no fact rows", async () => {
    await seedDirectory();
    // The winning event may name a physical alias. It remains evidence only
    // while that live pointer resolves uniquely to this directory identity.
    await db.query(
      `INSERT INTO sessions.session_index
       (org_id,workspace_id,harness,session_id,canonical_session_id,machine_id,user_id,
        created_at,last_activity_at,storage_provider,bucket,manifest_key,raw_format,trace_id,revision,event_count)
       VALUES($1,$2,'synthetic','example-a-alias','example-a','machine-alias','user',now(),now(),
              's3','bucket','manifest-example-a-alias','ndjson','019a1f3c-8e2b-7c41-9d3a-5b6f0e2a7c18',1,1)`,
      [ORG, WS],
    );
    await expect(db.query(
      `UPDATE sessions.session_directory
          SET task_title='Incomplete locator',task_title_event=$1::jsonb
        WHERE org_id=$2 AND workspace_id=$3 AND session_id='example-b'`,
      [JSON.stringify({ ts: "2026-12-06T12:00:00.000Z" }), ORG, WS],
    )).rejects.toMatchObject({ code: "23514" });
    await expect(db.query(
      `UPDATE sessions.session_directory
          SET task_title='Invalid event id',event_projection_ready=true,
              task_title_event=jsonb_build_object(
                'session_id','example-b','event_id',$1::text,
                'machine_id','machine','kind','trajectory','source','synthetic',
                'ts','2026-12-06T12:00:00.000Z','fingerprint','s30123456789abcd')
        WHERE org_id=$2 AND workspace_id=$3 AND session_id='example-b'`,
      ["event-with-control\n", ORG, WS],
    )).rejects.toMatchObject({ code: "23514" });
    await db.exec(`UPDATE sessions.session_directory
         SET event_projection_ready=true,task_title='Ship work groups',
             task_title_event=jsonb_build_object(
               'session_id',CASE session_id WHEN 'example-a' THEN 'example-a-alias' ELSE session_id END,
               'event_id','task-event-'||session_id,
               'machine_id',CASE session_id WHEN 'example-a' THEN 'machine-alias' ELSE 'machine' END,
               'kind','trajectory','source','synthetic',
               'ts',CASE session_id WHEN 'example-a' THEN '2026-12-06T12:00:00.000Z' ELSE '2026-12-06T12:00:30.000Z' END,
               'fingerprint','s30123456789abcd'),
             agent_name=CASE session_id WHEN 'example-a' THEN 'relay-a' ELSE 'relay-child' END,
             agent_name_normalized=CASE session_id WHEN 'example-a' THEN 'relay-a' ELSE 'relay-child' END
       WHERE org_id='org-a' AND workspace_id='example-workspace'
         AND session_id IN ('example-a','example-child');`);
    // Complete but foreign locators may be stored for fail-closed repair, but
    // never cross the definer export boundary or poison this workspace tick.
    await db.exec(`UPDATE sessions.session_directory
         SET task_title='Poisoned title',
             task_title_event=jsonb_build_object(
               'session_id','example-b','event_id','poisoned-event',
               'machine_id','machine','kind','trajectory','source','other-source',
               'ts','2026-12-06T12:00:15.000Z','fingerprint','s30123456789abcd')
       WHERE org_id='org-a' AND workspace_id='example-workspace' AND session_id='example-b';`);
    await db.exec("SET ROLE service_role");
    try {
      expect((await db.query<{ session_id: string }>(
        "SELECT session_id FROM sessions.work_groups_task_rows_v1($1,$2,10001) ORDER BY session_id",
        [ORG, WS],
      )).rows).toEqual([{ session_id: "example-a" }, { session_id: "example-child" }]);
    } finally {
      await db.exec("RESET ROLE");
    }
    await db.exec(`UPDATE sessions.session_directory
         SET task_title_event=jsonb_set(jsonb_set(task_title_event,'{source}','"synthetic"'),'{session_id}','"example-a"')
       WHERE org_id='org-a' AND workspace_id='example-workspace' AND session_id='example-b';`);
    expect((await db.query("SELECT count(*)::int AS n FROM sessions.session_event_facts")).rows).toEqual([{ n: 0 }]);
    await db.exec("INSERT INTO sessions.session_intel_controls(scope,feature,enabled,updated_by) VALUES('global','work_groups',true,'test')");
    await db.query(
      "INSERT INTO sessions.session_intel_controls(scope,org_id,workspace_id,feature,enabled,updated_by) VALUES('workspace',$1,$2,'work_groups',true,'test')",
      [ORG, WS],
    );

    await db.exec("SET ROLE service_role");
    try {
      const candidates = (await db.query<{ session_id: string; evidence_event_id: string; display_name: string }>(
        "SELECT session_id,evidence_event_id,display_name FROM sessions.work_groups_task_rows_v1($1,$2,10001) ORDER BY session_id",
        [ORG, WS],
      )).rows;
      expect(candidates).toEqual([
        { session_id: "example-a", evidence_event_id: "task-event-example-a", display_name: "relay-a" },
        { session_id: "example-child", evidence_event_id: "task-event-example-child", display_name: "relay-child" },
      ]);
      expect((await db.query("SELECT * FROM sessions.work_groups_task_rows_v1('other-org',$1,10001)", [WS])).rows).toEqual([]);
      await expect(db.query("SELECT * FROM sessions.work_groups_task_rows_v1($1,$2,10002)", [ORG, WS]))
        .rejects.toMatchObject({ code: "22023" });
      expect(await produceWorkGroupsOnce(sqlWorkGroupsProducerStore(db), new Set([WS]), new Date("2026-12-06T12:01:00Z")))
        .toMatchObject({ workspaces: 1, published: 1, groups: 1, truncated: 0, failed: 0 });
    } finally {
      await db.exec("RESET ROLE");
    }

    const routed = await page(VIEWER);
    const groups = routed?.groups as Array<Record<string, unknown>>;
    expect(groups).toHaveLength(1);
    expect(groups[0]).toMatchObject({
      kind: "explicit",
      summary: "Ship work groups",
      memberCount: 2,
      ownerSessions: [],
      edges: [],
      members: [
        { session: { source: "synthetic", sessionId: "example-a" },
          displayName: "relay-a",
          membershipEvidence: [{ eventId: "task-event-example-a", observedAt: "2026-12-06T12:00:00.000Z", kind: "declaration" }] },
        { session: { source: "synthetic", sessionId: "example-child" },
          displayName: "relay-child",
          membershipEvidence: [{ eventId: "task-event-example-child", observedAt: "2026-12-06T12:00:30.000Z", kind: "declaration" }] },
      ],
    });
  });

  test("publishes only through the definer boundary and filters every nested relation before counts", async () => {
    await seedDirectory();
    expect(await publish()).toBe("snapshot-a");

    await db.exec("SET ROLE service_role");
    try {
      await expect(db.query("SELECT * FROM sessions.work_groups")).rejects.toMatchObject({ code: "42501" });
    } finally {
      await db.exec("RESET ROLE");
    }

    const row = await page(VIEWER);
    expect(row).not.toBeNull();
    const groups = row!.groups as unknown[];
    const parsed = workGroupsPageSchema.parse({
      contract: "session-intel-work-groups/1",
      workspace: WS,
      snapshotId: row!.snapshot_id,
      asOf: (row!.as_of as Date).toISOString(),
      sourceCoverage: row!.source_coverage,
      groups,
      nextCursor: null,
    });
    expect(row!.authorization_revision).toMatch(/^wg1:[0-9a-f]{64}$/u);
    expect(parsed.groups).toHaveLength(1);
    expect(parsed.groups[0]!.memberCount).toBe(2);
    expect(parsed.groups[0]!.members.map((member) => member.session.sessionId)).toEqual(["example-a", "example-child"]);
    expect(parsed.groups[0]!.edges.every((edge) => edge.from.sessionId !== "example-b" && edge.to?.sessionId !== "example-b")).toBe(true);
    expect(parsed.groups[0]!.pullRequests.flatMap((pr) => pr.relations).every((relation) => relation.session.sessionId !== "example-b")).toBe(true);
  });

  test("pins a snapshot, paginates by group id and changes the authorization revision when a grant changes", async () => {
    await seedDirectory();
    const second = { ...pageOne.groups[0]!, id: "zz-second-group" };
    await publish("snapshot-page", [pageOne.groups[0]!, second]);
    const first = await page(VIEWER, null, null, 1);
    expect(first?.has_more).toBe(true);
    const firstGroups = first?.groups as Array<{ id: string }>;
    expect(firstGroups).toHaveLength(1);
    const continued = await page(VIEWER, "snapshot-page", firstGroups[0]!.id, 1);
    expect((continued?.groups as Array<{ id: string }>).map((group) => group.id)).toEqual(["zz-second-group"]);
    expect(continued?.has_more).toBe(false);
    expect(continued?.authorization_revision).toBe(first?.authorization_revision);

    await db.query(
      `INSERT INTO sessions.session_directory_users
       (org_id,workspace_id,harness,session_id,user_id,last_activity_at)
       VALUES($1,$2,'synthetic','example-b',$3,now())`,
      [ORG, WS, VIEWER],
    );
    const afterGrant = await page(VIEWER, "snapshot-page", firstGroups[0]!.id, 1);
    expect(afterGrant?.authorization_revision).not.toBe(first?.authorization_revision);
  });

  test("an unknown viewer gets an established empty view; a tenant mismatch is refused", async () => {
    await seedDirectory();
    await publish();
    expect((await page("unknown-viewer"))?.groups).toEqual([]);
    expect((await page("unknown-viewer"))?.source_coverage).toEqual([]);

    await db.exec("BEGIN; SET LOCAL ROLE bulls96_read_api");
    try {
      await db.query("SELECT set_config('bulls96_read.org_id',$1,true),set_config('bulls96_read.workspace_id',$2,true)", [ORG, WS]);
      await expect(db.query(
        "SELECT * FROM sessions.work_groups_page_v1('other-org',$1,$2,NULL,NULL,50)", [WS, VIEWER],
      )).rejects.toMatchObject({ code: "42501" });
    } finally {
      await db.exec("ROLLBACK");
    }
  });

  test("session tombstones and user erasure conservatively cascade the affected frozen snapshot", async () => {
    await seedDirectory();
    await publish("session-erasure");
    await db.query(
      "UPDATE sessions.session_directory SET deleted_at=now() WHERE org_id=$1 AND workspace_id=$2 AND harness='synthetic' AND session_id='example-child'",
      [ORG, WS],
    );
    expect((await db.query<{ n: number }>("SELECT count(*)::int AS n FROM sessions.work_group_snapshots")).rows[0]!.n).toBe(0);

    await db.query(
      "UPDATE sessions.session_directory SET deleted_at=NULL WHERE org_id=$1 AND workspace_id=$2 AND harness='synthetic' AND session_id='example-child'",
      [ORG, WS],
    );
    await publish("user-erasure");
    await db.query(
      "DELETE FROM sessions.session_directory_users WHERE org_id=$1 AND workspace_id=$2 AND harness='synthetic' AND session_id='example-a' AND user_id=$3",
      [ORG, WS, VIEWER],
    );
    expect((await db.query<{ n: number }>("SELECT count(*)::int AS n FROM sessions.work_group_snapshots")).rows[0]!.n).toBe(0);
  });

  test("the new M3-1 feature is present and remains off without both operator rows", async () => {
    const readControls = async () => (await db.query<{ feature: string; enabled: boolean }>(
      "SELECT * FROM sessions.session_intel_controls_v1($1,$2)", [ORG, WS],
    )).rows;
    expect((await readControls()).find((row) => row.feature === "work_groups")).toEqual({ feature: "work_groups", enabled: false });
    await db.query(
      "INSERT INTO sessions.session_intel_controls(scope,feature,enabled,updated_by) VALUES('global','work_groups',true,'test')",
    );
    expect((await readControls()).find((row) => row.feature === "work_groups")?.enabled).toBe(false);
    await db.query(
      "INSERT INTO sessions.session_intel_controls(scope,org_id,workspace_id,feature,enabled,updated_by) VALUES('workspace',$1,$2,'work_groups',true,'test')",
      [ORG, WS],
    );
    expect((await readControls()).find((row) => row.feature === "work_groups")?.enabled).toBe(true);
  });
});
