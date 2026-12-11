import { afterEach, expect, test } from "bun:test";
import { PGlite } from "@electric-sql/pglite";
import { btree_gin } from "@electric-sql/pglite/contrib/btree_gin";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { SESSION_BOOTSTRAP_FILES } from "../session-bootstrap-chain.ts";
import {
  catalogWithEventProject,
  directoryCatalogFromProjection,
  directoryCatalogWriter,
  writeDirectoryCatalog,
  writeLegacyDirectoryCatalog,
} from "../session-directory-catalog.ts";
import { remoteProjectOf } from "../session-directory-events.ts";
const root = join(import.meta.dir, "../../.."),
  read = (p: string) => readFileSync(join(root, p), "utf8"),
  opened: PGlite[] = [];
afterEach(async () => {
  for (const db of opened.splice(0)) await db.close();
});
async function database(before?: string) {
  const db = new PGlite({ extensions: { btree_gin, pg_trgm } });
  opened.push(db);
  await db.exec(read("supabase/tests/supabase_shim.sql"));
  for (const f of SESSION_BOOTSTRAP_FILES) await db.exec(read(f));
  for (const file of readdirSync(join(root, "supabase/migrations")).sort())
    if (before === undefined || file < before)
      await db.exec(read("supabase/migrations/" + file));
  await db.query(
    "INSERT INTO sessions.session_directory_search_token_policy(issuer,audience) VALUES('https://issuer.test','session-directory-search')",
  );
  // 20261105031000: the read RPC serves only with forget tracking on (owner switch, before seeding).
  if (before === undefined)
    await db.query("SELECT sessions.set_session_desktop_catalog_forget_tracking(true)");
  return db;
}
async function seed(
  db: PGlite,
  session = "session",
  org = "org-a",
  workspace = "ws-a",
) {
  await db.query(
    `INSERT INTO sessions.session_directory(org_id,workspace_id,harness,session_id,created_at,last_activity_at,event_projection_version,event_projection_ready,event_projection_epoch,event_projected_at,catalog_read_version,catalog_read_epoch,catalog_read_projected_at,catalog_projected_at,catalog_models_complete,catalog_relationships_complete,catalog_models,event_models,event_projection_sources)
 VALUES($1,$2,'codex',$3,now(),now(),1,true,1,now(),1,1,now(),now(),true,true,ARRAY['catalog-only','same'],ARRAY['codex-auto-review','same'],'{"fixture":1}'::jsonb)`,
    [org, workspace, session],
  );
}
async function catalog(
  db: PGlite,
  session = "session",
  workspace = "ws-a",
  claimsWorkspace = workspace,
  org = "org-a",
) {
  const iat = Math.floor(Date.now() / 1000);
  await db.query("SELECT set_config('request.jwt.claims',$1,false)", [
    JSON.stringify({
      role: "session_directory_search_worker",
      iss: "https://issuer.test",
      aud: "session-directory-search",
      iat,
      exp: iat + 60,
      app_metadata: { org_id: org, workspace_ids: [claimsWorkspace] },
    }),
  ]);
  await db.exec("SET ROLE session_directory_search_worker");
  try {
    return (
      await db.query<{ body: any }>(
        "SELECT sessions.session_directory_desktop_catalog($1,'codex',$2) body",
        [workspace, session],
      )
    ).rows[0]!.body;
  } finally {
    await db.exec("RESET ROLE");
  }
}
test("readmodel returns complete dedup model union and real relationship review metadata", async () => {
  const db = await database();
  await seed(db);
  await seed(db, "parent");
  await seed(db, "child");
  await seed(db, "session", "org-b", "ws-b");
  await db.query(
    `INSERT INTO sessions.session_directory_relationships(org_id,workspace_id,harness,parent_session_id,relationship_uid,child_session_id,child_model,child_agent_name,child_agent_type) VALUES('org-a','ws-a','codex','parent','incoming','session','codex-auto-review','guardian','guardian'),('org-a','ws-a','codex','session','outgoing','child','model-child','helper','worker')`,
  );
  const body = await catalog(db);
  expect(body).toMatchObject({
    version: 1,
    exists: true,
    identity: {
      orgId: "org-a",
      workspaceId: "ws-a",
      source: "codex",
      sessionId: "session",
    },
    modelsComplete: true,
    catalog: { models: ["catalog-only", "codex-auto-review", "same"] },
    parents: [
      {
        relationshipUid: "incoming",
        parentSessionId: "parent",
        childSessionId: "session",
        childModel: "codex-auto-review",
        childAgentName: "guardian",
        childAgentType: "guardian",
      },
    ],
    children: [
      {
        relationshipUid: "outgoing",
        childSessionId: "child",
        childAgentType: "worker",
      },
    ],
    truncated: false,
  });
  expect(body.fingerprint).toMatch(/^[0-9a-f]{64}$/);
  expect(body).not.toHaveProperty("firstPrompt");
  await expect(catalog(db, "session", "ws-a", "ws-b")).rejects.toMatchObject({
    code: "42501",
  });
});
test("empty complete model union is explicit and incomplete old/overflow projection is refused", async () => {
  const db = await database();
  await seed(db);
  await db.exec(
    "UPDATE sessions.session_directory SET catalog_models='{}',event_models='{}'",
  );
  expect((await catalog(db)).catalog.models).toEqual([]);
  await db.exec(
    "UPDATE sessions.session_directory SET catalog_models_complete=false",
  );
  await expect(catalog(db)).rejects.toMatchObject({ code: "0A000" });
  await db.exec(
    "UPDATE sessions.session_directory SET catalog_models_complete=true,catalog_read_version=0",
  );
  await expect(catalog(db)).rejects.toMatchObject({ code: "0A000" });
});
test("unprojected parent edge index and changed epoch/projectedAt fail closed even for scoped child", async () => {
  const db = await database();
  await seed(db);
  await seed(db, "parent");
  await db.exec(
    "UPDATE sessions.session_directory SET catalog_relationships_complete=false WHERE session_id='parent'",
  );
  await expect(catalog(db)).rejects.toMatchObject({ code: "0A000" });
  await db.exec(
    "UPDATE sessions.session_directory SET catalog_relationships_complete=true,catalog_read_epoch=0 WHERE session_id='parent'",
  );
  await expect(catalog(db)).rejects.toMatchObject({ code: "0A000" });
  await db.exec(
    "UPDATE sessions.session_directory SET catalog_read_epoch=event_projection_epoch,catalog_read_projected_at=NULL WHERE session_id='parent'",
  );
  await expect(catalog(db)).rejects.toMatchObject({ code: "0A000" });
});
test("writer atomically publishes real review metadata and marks complete source epoch", async () => {
  const db = await database();
  await seed(db);
  await seed(db, "child");
  const projected = directoryCatalogFromProjection([
    { table: "session_catalog", row: { models: ["gpt-model"] } },
    {
      table: "session_relationships",
      row: {
        relationship_uid: "edge",
        child_session_id: "child",
        child_model: "codex-auto-review",
        child_agent_name: "guardian",
        child_agent_type: "guardian",
        relationship: "subagent",
        evidence_kind: "tool_use",
        evidence_ref: "tool-call-edge",
      },
    },
    { table: "convergence_events", row: {
      kind: "tool_call", event_id: "delivery:machine:edge", ts: "2026-12-06T11:12:13.456Z",
      record: { payload: { tool_use_id: "tool-call-edge" } },
    } },
  ]);
  expect(projected.metadataVersion).toBe(1);
  expect(projected.modelsComplete).toBe(true);
  expect(projected.relationshipsComplete).toBe(true);
  await writeDirectoryCatalog(
    db as never,
    {
      orgId: "org-a",
      workspaceId: "ws-a",
      harness: "codex",
      sessionId: "session",
    },
    projected,
    { expectedEpoch: "1" },
  );
  const value = await catalog(db);
  expect(value.children[0]).toMatchObject({
    relationshipUid: "edge",
    childModel: "codex-auto-review",
    childAgentName: "guardian",
    childAgentType: "guardian",
  });
  expect(value.catalog.models).toEqual([
    "codex-auto-review",
    "gpt-model",
    "same",
  ]);
  const evidenceRow = (await db.query<Record<string, unknown>>(
    "SELECT relationship_kind,evidence_kind,evidence_event_id,evidence_observed_at FROM sessions.session_directory_relationships WHERE relationship_uid='edge'",
  )).rows[0]!;
  expect({ ...evidenceRow, evidence_observed_at: (evidenceRow.evidence_observed_at as Date).toISOString() }).toEqual({
    relationship_kind: "subagent",
    evidence_kind: "tool_use",
    evidence_event_id: "delivery:machine:edge",
    evidence_observed_at: "2026-12-06T11:12:13.456Z",
  });
  expect((await db.query(
    "SELECT work_group_spawn_evidence_version,work_group_spawn_evidence_projected_at IS NOT NULL AS projected FROM sessions.session_directory WHERE session_id='session'",
  )).rows[0]).toEqual({ work_group_spawn_evidence_version: 1, projected: true });
});
test("relationship evidence resolves only to one readable projected tool-call event", () => {
  const relationship = {
    table: "session_relationships",
    row: {
      relationship_uid: "spawn-1",
      child_session_id: "child",
      child_model: null,
      child_agent_name: null,
      child_agent_type: null,
      relationship: "subagent",
      evidence_kind: "tool_use",
      evidence_ref: "tool-use-1",
    },
  };
  const event = {
    table: "convergence_events",
    row: {
      kind: "tool_call",
      event_id: "delivery:machine:record-1",
      ts: "2026-12-06T11:12:13.456Z",
      record: { payload: { tool_use_id: "tool-use-1" } },
    },
  };
  expect(directoryCatalogFromProjection([relationship, event]).relationships).toEqual([{
    relationshipUid: "spawn-1",
    childSessionId: "child",
    childModel: null,
    childAgentName: null,
    childAgentType: null,
    relationshipKind: "subagent",
    evidenceKind: "tool_use",
    evidenceEventId: "delivery:machine:record-1",
    evidenceObservedAt: "2026-12-06T11:12:13.456Z",
  }]);

  // No matching event, the wrong event kind, or two different events for one ref never fabricates evidence.
  expect(directoryCatalogFromProjection([relationship]).relationships[0]).not.toHaveProperty("evidenceEventId");
  expect(directoryCatalogFromProjection([relationship, { ...event, row: { ...event.row, kind: "message" } }]).relationships[0])
    .not.toHaveProperty("evidenceEventId");
  const ambiguous = directoryCatalogFromProjection([
    relationship,
    event,
    { ...event, row: { ...event.row, event_id: "delivery:machine:record-2" } },
  ]).relationships[0];
  expect(ambiguous).not.toHaveProperty("evidenceEventId");
  expect(ambiguous).not.toHaveProperty("evidenceObservedAt");
});
test("projector never calls truncated model or relationship metadata complete", () => {
  const models = directoryCatalogFromProjection([
    {
      table: "session_catalog",
      row: { models: Array.from({ length: 65 }, (_, i) => "model" + i) },
    },
  ]);
  expect(models.models).toHaveLength(64);
  expect(models.modelsComplete).toBe(false);
  const edges = directoryCatalogFromProjection(
    Array.from({ length: 501 }, (_, i) => ({
      table: "session_relationships",
      row: {
        relationship_uid: "r" + i,
        child_session_id: "child" + i,
        child_model: null,
        child_agent_name: null,
        child_agent_type: null,
      },
    })),
  );
  expect(edges.relationships).toHaveLength(500);
  expect(edges.relationshipsComplete).toBe(false);
});
test("an incomplete relationship projection never marks hosted spawn evidence complete", async () => {
  const db = await database();
  await seed(db);
  const catalog = directoryCatalogFromProjection(
    Array.from({ length: 501 }, (_, i) => ({ table: "session_relationships" as const, row: {
      relationship_uid: `r${i}`, child_session_id: `child${i}`, child_model: null,
      child_agent_name: null, child_agent_type: null,
    } })),
  );
  expect(catalog.relationshipsComplete).toBe(false);
  await writeDirectoryCatalog(db as never, {
    orgId: "org-a", workspaceId: "ws-a", harness: "codex", sessionId: "session",
  }, catalog, { expectedEpoch: "1", sourceSessionId: "session" });
  expect((await db.query(
    "SELECT work_group_spawn_evidence_version,work_group_spawn_evidence_projected_at FROM sessions.session_directory WHERE session_id='session'",
  )).rows[0]).toEqual({ work_group_spawn_evidence_version: 0, work_group_spawn_evidence_projected_at: null });
});
test("worker has no direct table grant; missing/tombstoned sessions are not live metadata", async () => {
  const db = await database();
  await seed(db);
  expect((await catalog(db, "missing")).exists).toBe(false);
  await db.exec("UPDATE sessions.session_directory SET deleted_at=now()");
  expect((await catalog(db)).exists).toBe(false);
  await db.exec("SET ROLE session_directory_search_worker");
  try {
    await expect(
      db.query("SELECT * FROM sessions.session_directory_relationships"),
    ).rejects.toMatchObject({ code: "42501" });
  } finally {
    await db.exec("RESET ROLE");
  }
});

const legacyKey = { orgId: "org-a", workspaceId: "ws-a", harness: "codex", sessionId: "legacy" };
const legacyCatalog = () =>
  directoryCatalogFromProjection([
    { table: "session_catalog", row: { models: ["gpt-model"], project_key: "github.com/acme/widgets", project_key_method: "git_remote", project_id: "acme/widgets", repo_url: "git@github.com:acme/widgets.git", git_branch: "main" } },
    { table: "session_catalog_agents", row: { agent_name: "codex" } },
    { table: "session_relationships", row: { relationship_uid: "edge", child_session_id: "child", child_model: "m", child_agent_name: "guardian", child_agent_type: "guardian" } },
  ]);
async function seedLegacy(db: PGlite) {
  await db.query(
    "INSERT INTO sessions.session_directory(org_id,workspace_id,harness,session_id,created_at,last_activity_at) VALUES('org-a','ws-a','codex','legacy',now(),now())",
  );
}
test("flag off selects the pre-#182 writer, flag on the 20261105022000 writer", () => {
  expect(directoryCatalogWriter(false)).toBe(writeLegacyDirectoryCatalog);
  expect(directoryCatalogWriter(true)).toBe(writeDirectoryCatalog);
});
test("pre-#182 writer runs on a schema without 20261105022000; the #182 writer cannot", async () => {
  const db = await database("20261105022000");
  await seedLegacy(db);
  expect(await writeLegacyDirectoryCatalog(db as never, legacyKey, legacyCatalog())).toEqual({ written: true });
  const row = (await db.query<Record<string, unknown>>(
    "SELECT agent_names,catalog_models,project_key,project_id,git_repo,git_branch,agent_name,catalog_projected_at IS NOT NULL AS projected FROM sessions.session_directory WHERE session_id='legacy'",
  )).rows[0];
  expect(row).toEqual({ agent_names: ["codex"], catalog_models: ["gpt-model"], project_key: "github.com/acme/widgets", project_id: "acme/widgets", git_repo: "git@github.com:acme/widgets.git", git_branch: "main", agent_name: "codex", projected: true });
  expect((await db.query("SELECT relationship_uid,child_session_id FROM sessions.session_directory_relationships")).rows).toEqual([{ relationship_uid: "edge", child_session_id: "child" }]);
  expect((await db.query("SELECT agent_name FROM sessions.session_directory_agents")).rows).toEqual([{ agent_name: "codex" }]);
  await expect(writeDirectoryCatalog(db as never, legacyKey, legacyCatalog(), { expectedEpoch: "0" })).rejects.toThrow();
});
test("identity input is ignored until 20261206211000 adds the opaque reference column", async () => {
  const db = await database("20261206211000");
  await seedLegacy(db);
  const beforeIdentity = {
    ...legacyCatalog(),
    registrationIdentity: { name: "relay-worker", ref: "agent_worker-1" },
  };
  expect(await writeDirectoryCatalog(db as never, legacyKey, beforeIdentity, { expectedEpoch: "0" }))
    .toEqual({ written: true });
  expect((await db.query("SELECT agent_name FROM sessions.session_directory_agents ORDER BY agent_name")).rows)
    .toEqual([{ agent_name: "codex" }]);
  expect((await db.query(
    "SELECT EXISTS(SELECT 1 FROM pg_attribute WHERE attrelid='sessions.session_directory_agents'::regclass AND attname='registration_ref' AND NOT attisdropped) AS present",
  )).rows).toEqual([{ present: false }]);
});
test("pre-#182 writer on the full schema leaves every 20261105022000 column untouched", async () => {
  const db = await database();
  await seedLegacy(db);
  expect(await writeLegacyDirectoryCatalog(db as never, legacyKey, legacyCatalog())).toEqual({ written: true });
  expect((await db.query(
    "SELECT catalog_projected_at IS NOT NULL AS projected,catalog_read_projected_at,catalog_read_epoch FROM sessions.session_directory WHERE session_id='legacy'",
  )).rows[0]).toEqual({ projected: true, catalog_read_projected_at: null, catalog_read_epoch: null });
  expect((await db.query("SELECT child_model,child_agent_name,child_agent_type FROM sessions.session_directory_relationships")).rows).toEqual([{ child_model: null, child_agent_name: null, child_agent_type: null }]);
});

test("catalogWithEventProject promotes only the events' remote project, never a path or the provenance-free projectId", () => {
  const empty = directoryCatalogFromProjection([]);
  expect(catalogWithEventProject(empty, { remoteProjectId: "acme/widgets" }).projectId).toBe("acme/widgets");
  expect(catalogWithEventProject(empty, {}).projectId).toBeNull();
  expect(catalogWithEventProject(empty, null).projectId).toBeNull();
  // A projectId derived from project_id/project/cwd (e.g. a relative working directory) is never promoted.
  expect(catalogWithEventProject(empty, { projectId: "src/app" } as never).projectId).toBeNull();
  for (const path of ["/Users/someone/src", "~/src", "C:\\src", "file:///src", "\\\\host\\share"])
    expect(catalogWithEventProject(empty, { remoteProjectId: path }).projectId).toBeNull();
  const recorded = directoryCatalogFromProjection([
    { table: "session_catalog", row: { project_key: "github.com/acme/recorded", project_key_method: "remote" } },
  ]);
  expect(catalogWithEventProject(recorded, { remoteProjectId: "acme/other" }).projectId).toBe("acme/recorded");
});

test("remoteProjectOf reads only a host.tld/owner/repo project_key with method remote, never project_id, project or cwd", () => {
  const row = (payload: Record<string, unknown>) => ({ record: { payload } }) as never;
  // The real Agent Relay Desktop Claude event shape (self-host replica upload, 2026-12-10).
  const desktopClaudeEvent = {
    source: "claude", session_id: "synthetic-claude-subagent", role: "assistant", kind: "text", is_sidechain: 1,
    cwd: "/Users/someone/Projects/acme/widgets", project: "/Users/someone/Projects/acme/widgets",
    project_key: "github.com/acme/widgets", project_key_method: "remote", git_branch: "main",
  };
  expect(remoteProjectOf(row(desktopClaudeEvent))).toBe("acme/widgets");
  expect(remoteProjectOf(row({ project_key: "gitlab.example.com/group/sub/repo.git", project_key_method: "remote" }))).toBe("group/sub/repo");
  for (const bad of [
    { project_key: "src/app", project_key_method: "remote" },
    { project_key: "infra", project_key_method: "remote" },
    // Dotted relative paths share the host/owner/repo shape: only the method proves a remote.
    { project_key: "my.app/src/x" },
    { project_key: "foo.bar/baz/qux" },
    { project_key: "my.app/src/x", project_key_method: "custom" },
    { project_key: "foo.bar/baz/qux", project_key_method: "unknown" },
    { project_key: "foo.bar/baz", project_key_method: "remote" },
    // Desktop also sends "inherited"; it is not itself proof of a remote.
    { ...desktopClaudeEvent, project_key_method: "inherited" },
    { project_key: "github.com/acme/widgets" },
    { project_key: "github.com/acme/widgets", project_key_method: "git_remote" },
    { project_key: "github.com/acme/widgets", project_key_method: "path" },
    { project_key: "github.com/acme/widgets", project_key_method: "path_fallback" },
    { project_key: "/Users/someone/acme/widgets", project_key_method: "remote" },
    { project_key: "github.com/acme", project_key_method: "remote" },
    { cwd: "src/app", project: "infra", project_id: "src/app" },
  ])
    expect(remoteProjectOf(row(bad))).toBeNull();
  expect(remoteProjectOf({} as never)).toBeNull();
});
