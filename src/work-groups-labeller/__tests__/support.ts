/** Shared PGlite world for the v2 storage, reader and labeller tests: the synthetic sessions of the v2 fixtures. */
import { PGlite } from "@electric-sql/pglite";
import { btree_gin } from "@electric-sql/pglite/contrib/btree_gin";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import { createHash } from "node:crypto";
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import a from "../../shared/work-groups/fixtures/v2-a-exact-labelled.json";
import d from "../../shared/work-groups/fixtures/v2-d-semantic-shared.json";
import inputs from "../../shared/work-groups/fixtures/v2-d-semantic-inputs.json";
import { SESSION_BOOTSTRAP_FILES } from "../../hoopdb/session-bootstrap-chain.ts";

export const root = join(import.meta.dir, "../../..");
export const read = (path: string) => readFileSync(join(root, path), "utf8");
export const ORG = "org-a";
export const WS = "example-workspace";
export const SUMMARY_AT = "2000-01-01T00:00:00.000Z";
export const sha256 = (text: string) => createHash("sha256").update(text).digest("hex");

export const SESSIONS: Record<string, { taskTitle: string; summary: string }> = {
  "session-owner": { taskTitle: "Storage migration", summary: "Coordinated the storage migration and split the bucket and worker work between two helpers." },
  "session-helper": { taskTitle: "Storage migration helper", summary: "Rewrote the bucket policy for the new storage account and checked read access." },
  "session-reviewer": { taskTitle: "Storage migration review", summary: "Reviewed the worker cutover plan and confirmed the queue drain procedure." },
  ...Object.fromEntries(inputs.sessions.map((s) => [s.session.sessionId, { taskTitle: s.taskTitle, summary: s.shortSummary }])),
};
/** Every user sees every session, except as listed. */
export const VIEWERS = {
  full: "viewer-full",
  partial: "viewer-partial", // cannot see session-b
  noHelper: "viewer-no-helper", // cannot see session-helper
} as const;
const hidden: Record<string, string[]> = { [VIEWERS.partial]: ["session-b"], [VIEWERS.noHelper]: ["session-helper"] };

export async function openDb(): Promise<PGlite> {
  const db = new PGlite({ extensions: { btree_gin, pg_trgm } });
  await db.exec(read("supabase/tests/supabase_shim.sql"));
  for (const file of SESSION_BOOTSTRAP_FILES) await db.exec(read(file));
  for (const file of readdirSync(join(root, "supabase/migrations")).sort())
    await db.exec(read(`supabase/migrations/${file}`));
  await db.exec("GRANT USAGE ON SCHEMA sessions TO search_consumer_runtime");
  await db.exec(read("supabase/bootstrap/session_read_api_role.sql").split("\n").filter((line) => !line.startsWith("\\")).join("\n"));
  return db;
}

export async function reset(db: PGlite) {
  await db.exec(`TRUNCATE sessions.work_group_snapshots, sessions.work_group_labels, sessions.work_group_label_reservations,
    sessions.session_directory CASCADE;
    TRUNCATE sessions.session_index, sessions.session_intel_controls, sessions.session_event_facts;`);
}

export async function seedWorld(db: PGlite) {
  for (const [session, { taskTitle, summary }] of Object.entries(SESSIONS)) {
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
       (org_id,workspace_id,harness,session_id,created_at,last_activity_at,task_title,
        short_summary,short_summary_scrub_ruleset,short_summary_scrub_version,short_summary_source,short_summary_generated_at)
       VALUES($1,$2,'synthetic',$3,now(),now(),$4,$5,'relayhistory-scrub',1,'bob-costas/test/v1',$6)`,
      [ORG, WS, session, taskTitle, summary, SUMMARY_AT],
    );
    for (const user of Object.values(VIEWERS)) {
      if (hidden[user]?.includes(session)) continue;
      await db.query(
        `INSERT INTO sessions.session_directory_users (org_id,workspace_id,harness,session_id,user_id,last_activity_at)
         VALUES($1,$2,'synthetic',$3,$4,now())`,
        [ORG, WS, session, user],
      );
    }
  }
}

export async function controls(db: PGlite, features: readonly string[]) {
  for (const feature of features) {
    await db.query("INSERT INTO sessions.session_intel_controls(scope,feature,enabled,updated_by) VALUES('global',$1,true,'test')", [feature]);
    await db.query(
      "INSERT INTO sessions.session_intel_controls(scope,org_id,workspace_id,feature,enabled,updated_by) VALUES('workspace',$1,$2,$3,true,'test')",
      [ORG, WS, feature],
    );
  }
}

const LABEL_KEYS = ["title", "titleSource", "generatedSummary", "generation", "labelFallback"];
const stripV2 = (group: any) => {
  const copy = structuredClone(group);
  for (const key of LABEL_KEYS) delete copy[key];
  for (const member of copy.members) delete member.membershipOrigin;
  return copy;
};
/** The exact groups as the v1 producer publishes them: no label keys, no membership origin. */
export const G1 = stripV2(a.groups[0]);
export const G2 = stripV2(d.groups.find((g: any) => g.kind === "explicit"));
/** Fixture (d)'s semantic group as option 3 publishes it. Its synthetic freshness is in 2000, so the published copy
 * carries a live window; FIXTURE_S1 is the byte-exact fixture body for comparisons. */
export const FIXTURE_S1 = structuredClone(d.groups.find((g: any) => g.kind === "semantic")) as any;
export const LIVE_FRESHNESS = {
  through: new Date(Date.now() - 60_000).toISOString(),
  generatedAt: new Date(Date.now() - 30_000).toISOString(),
  expiresAt: new Date(Date.now() + 86_400_000).toISOString(),
};
export const S1 = { ...structuredClone(FIXTURE_S1), freshness: LIVE_FRESHNESS };

export async function asService<T>(db: PGlite, run: () => Promise<T>): Promise<T> {
  await db.exec("SET ROLE service_role");
  try { return await run(); } finally { await db.exec("RESET ROLE"); }
}

/**
 * TEST DATA ONLY. Synthetic semantic snapshot rows, written directly by the test superuser (the migration owner) into
 * an already published snapshot. Provenance: option 3 has not shipped, and every phase-2 callable body refuses
 * semantic input; these rows stand in for what option 3's future publisher would freeze, so the reader, labeller and
 * erase paths can be exercised. Frozen label copies for these groups follow the publisher's rule (labels control on,
 * current control generation, audience equal to the complete member set). No production function is used to write them.
 */
export async function seedSyntheticSemanticRowsForTest(db: PGlite, snapshotId: string, groups: readonly any[]) {
  for (const group of groups) {
    await db.query(
      `INSERT INTO sessions.work_group_snapshot_semantic_groups (org_id, workspace_id, snapshot_id, group_id, expires_at, body)
       VALUES ($1,$2,$3,$4,$5::timestamptz,$6::jsonb)`,
      [ORG, WS, snapshotId, group.id, group.freshness.expiresAt, JSON.stringify(group)]);
    for (const member of group.members)
      await db.query(
        `INSERT INTO sessions.work_group_snapshot_semantic_members (org_id, workspace_id, snapshot_id, group_id, source, session_id)
         VALUES ($1,$2,$3,$4,$5,$6)`, [ORG, WS, snapshotId, group.id, member.session.source, member.session.sessionId]);
    await db.query(
      `INSERT INTO sessions.work_group_snapshot_labels
         (org_id, workspace_id, snapshot_id, group_id, audience_hash, audience, outcome, title, summary, model, prompt_version,
          schema_version, inputs_fingerprint, input_member_count, control_generation, generated_at, expires_at, state)
       SELECT l.org_id, l.workspace_id, $3, l.group_id, l.audience_hash, l.audience, l.outcome, l.title, l.summary, l.model,
              l.prompt_version, l.schema_version, l.inputs_fingerprint, jsonb_array_length(l.input_versions),
              l.control_generation, l.generated_at, l.expires_at, 'fresh'
         FROM sessions.work_group_labels AS l
        WHERE l.org_id = $1 AND l.workspace_id = $2 AND l.group_id = $4 AND l.expires_at > now()
          AND l.audience = $5::jsonb
          AND l.control_generation = sessions.work_group_label_control_generation_v1($1, $2)
          AND EXISTS (SELECT 1 FROM sessions.session_intel_controls_v1($1, $2) AS c WHERE c.feature = 'work_group_labels' AND c.enabled)`,
      [ORG, WS, snapshotId, group.id, JSON.stringify(group.members.map((m: any) => m.session)
        .sort((x: any, y: any) => Buffer.compare(Buffer.from(x.sessionId), Buffer.from(y.sessionId))))]);
  }
}

/**
 * Publish a snapshot through the production service_role publish_v2 (exact groups and eligible frozen labels only),
 * then, when semantic groups are given, add them as synthetic test rows (seedSyntheticSemanticRowsForTest).
 */
export async function publishV2(db: PGlite, snapshotId: string, exact = [G1, G2], semantic: unknown[] = [S1]) {
  const page = {
    contract: "session-intel-work-groups/1", workspace: WS, snapshotId, asOf: new Date().toISOString(),
    sourceCoverage: [{ source: "synthetic", status: "complete", through: new Date().toISOString() }],
    groups: exact, nextCursor: null,
  };
  const id = await asService(db, async () => (await db.query<{ id: string }>(
    "SELECT sessions.work_groups_publish_v2($1,$2,$3::jsonb,'[]'::jsonb) AS id", [ORG, WS, JSON.stringify(page)])).rows[0]!.id);
  if (semantic.length > 0) await seedSyntheticSemanticRowsForTest(db, id, semantic);
  return id;
}

/** The raw captured fence for an audience. */
export async function fenceOf(db: PGlite, groupId: string, audience: unknown): Promise<any> {
  return asService(db, async () => (await db.query<{ fence: any }>("SELECT sessions.work_group_label_fence_v1($1,$2,$3,$4::jsonb) AS fence",
    [ORG, WS, groupId, JSON.stringify(audience)])).rows[0]!.fence);
}

/** The captured fence's per-member state for an audience, as the labeller passes it to the writer. */
export async function memberState(db: PGlite, groupId: string, audience: unknown) {
  return (await fenceOf(db, groupId, audience)).members.map(({ source, sessionId, viewers, summaryVersion, summarySha256 }: any) =>
    ({ source, sessionId, viewers, summaryVersion, summarySha256 }));
}

export async function pageV2(db: PGlite, viewer: string, snapshotId: string | null = null, after: string | null = null, limit = 50) {
  await db.exec("BEGIN; SET LOCAL ROLE bulls96_read_api");
  try {
    await db.query("SELECT set_config('bulls96_read.org_id',$1,true),set_config('bulls96_read.workspace_id',$2,true)", [ORG, WS]);
    return (await db.query<any>("SELECT * FROM sessions.work_groups_page_v2($1,$2,$3,$4,$5,$6)",
      [ORG, WS, viewer, snapshotId, after, limit])).rows[0] ?? null;
  } finally {
    await db.exec("ROLLBACK");
  }
}

export const audienceOf = (ids: string[]) =>
  ids.map((sessionId) => ({ source: "synthetic", sessionId }))
    .sort((x, y) => Buffer.compare(Buffer.from(x.sessionId), Buffer.from(y.sessionId)));
export const audienceHash = (audience: unknown) => `sha256:${sha256(JSON.stringify(audience))}`;
export const inputVersions = (ids: string[]) => ids.map((sessionId) => ({
  source: "synthetic", sessionId, summaryVersion: SUMMARY_AT, summarySha256: sha256(SESSIONS[sessionId]!.summary),
}));

export const WORST = { calls: 1, inputTokens: 4_256, outputTokens: 256, currencyMicros: 2_000 };
export const BIG = { calls: 1_000, inputTokens: 10_000_000, outputTokens: 1_000_000, currencyMicros: 1_000_000_000 };
export const reserveRequest = (requestId: string, groupId: string, audience: unknown, over: Record<string, unknown> = {}) => ({
  requestId, groupId, audienceHash: audienceHash(audience), inputsFingerprint: `sha256:${sha256(requestId)}`,
  modelAlias: "example-label", worst: WORST, ceilings: { workspace: BIG, org: BIG, global: BIG },
  variant: { minIntervalSeconds: 1800, dailyMax: 12 }, ...over,
});

/** Reserve, settle and write one text label through the service_role surface. */
export async function writeTextLabel(db: PGlite, groupId: string, ids: string[], title: string, summary: string, requestId = `req-${groupId}-${ids.join("-")}`) {
  const audience = audienceOf(ids);
  const request = reserveRequest(requestId, groupId, audience);
  const state = await memberState(db, groupId, audience);
  const { controlGeneration } = await fenceOf(db, groupId, audience);
  return asService(db, async () => {
    expect1((await db.query<{ r: string }>("SELECT sessions.work_group_label_reserve_v1($1,$2,$3::jsonb) AS r",
      [ORG, WS, JSON.stringify(request)])).rows[0]!.r, "reserved");
    expect1((await db.query<{ r: boolean }>("SELECT sessions.work_group_label_settle_v1($1,$2,$3,'settled',$4::jsonb,'labelled') AS r",
      [ORG, WS, requestId, JSON.stringify({ inputTokens: 1_500, outputTokens: 120, currencyMicros: 700 })])).rows[0]!.r, true);
    return (await db.query<{ r: boolean }>("SELECT sessions.work_group_labels_write_v1($1,$2,$3::jsonb) AS r", [ORG, WS, JSON.stringify({
      groupId, memberState: state, controlGeneration, audienceHash: request.audienceHash, audience, inputVersions: inputVersions(ids),
      inputsFingerprint: request.inputsFingerprint, outcome: "labelled", title, summary, model: "example-model",
      promptVersion: "wg-label/1", schemaVersion: "wg-label-out/1", scrubRuleset: "relayhistory-scrub", scrubVersion: 1, requestId,
    })])).rows[0]!.r;
  });
}
function expect1(actual: unknown, expected: unknown) {
  if (actual !== expected) throw new Error(`expected ${JSON.stringify(expected)}, got ${JSON.stringify(actual)}`);
}
