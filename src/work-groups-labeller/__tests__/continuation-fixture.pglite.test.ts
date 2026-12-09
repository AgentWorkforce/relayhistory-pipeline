/**
 * Canonical contract-2 continuation fixtures (v2-i-*), produced by the real route over the real page_v2 reader on the
 * full migration chain. 51 exact groups and one semantic group: page 1 holds 50 exact groups and a wg2. cursor; the
 * request replays that cursor; page 2 holds the 51st exact group and the semantic group (a mixed page). WG_V2_WRITE_FIXTURES=1 rewrites the files; otherwise every byte is asserted.
 *
 * The cursor is AES-GCM with a fresh random IV plus an HMAC under the server's cursor key, so its bytes are not
 * reproducible: the stored cursor is the one a real run issued, and it stays valid here because the test pins the
 * same key and clock. Consumers must treat it as opaque and pass it back unchanged (see fixtures/README-v2-continuation.md).
 */
import { afterAll, beforeAll, describe, expect, setDefaultTimeout, test } from "bun:test";
import type { PGlite } from "@electric-sql/pglite";
import { createHash } from "node:crypto";
import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { AuthError, createReadApi, type VerifiedIdentity } from "../../session-read-api/app.ts";
import type { TenantRunner } from "../../session-read-api/liveness.ts";
import { memoryLiveness } from "../../session-read-api/__tests__/support.ts";
import {
  decodeWorkGroupsCursorV2,
  sqlWorkGroups,
  sqlWorkGroupsV2,
} from "../../session-read-api/work-groups.ts";
import { workGroupsPageSchema } from "../../shared/work-groups/index.ts";
import { workGroupsPageV2Schema } from "../../shared/work-groups/v2.ts";
import { FIXTURE_S1, ORG, WS, openDb, root, seedSyntheticSemanticRowsForTest } from "./support.ts";

setDefaultTimeout(120_000);
const DIR = join(root, "src/shared/work-groups/fixtures");
const FILES = {
  page1: "v2-i-continuation-page1.json",
  request2: "v2-i-continuation-request2.json",
  page2: "v2-i-continuation-page2.json",
};
const WRITE = process.env.WG_V2_WRITE_FIXTURES === "1";
/** Test-only cursor key and pinned clock; never a deployment secret. */
const KEY = "work-groups-test-cursor-key-32-bytes";
const NOW = Date.parse("2026-12-09T00:00:00.000Z");
const VIEWER = "viewer-continuation";
const ID: VerifiedIdentity = { userId: VIEWER, orgId: ORG, workspaceId: WS, scopes: ["rth:read"] };
const PATH = `/v1/session-intel/work-groups?workspace=${WS}`;
const AS_OF = "2026-12-08T23:55:00.000Z";
const SEMANTIC = { ...structuredClone(FIXTURE_S1), freshness: {
  through: "2026-12-08T23:50:00.000Z", generatedAt: "2026-12-08T23:52:00.000Z", expiresAt: "2099-01-01T00:00:00.000Z" } };
const hex = (text: string) => createHash("sha256").update(text).digest("hex");
const exact = (n: number) => {
  const sessionId = `session-e${String(n).padStart(2, "0")}`;
  const evidence = { session: { source: "synthetic", sessionId }, eventId: `example-declaration-e${n}`,
    observedAt: "2026-12-08T12:00:00.000Z", kind: "declaration" };
  return {
    id: `wg_explicit_task_${hex(`synthetic-continuation-${n}`).slice(0, 32)}`, kind: "explicit", evidence: [evidence],
    summary: `Synthetic task ${String(n).padStart(2, "0")}`, outcome: { state: "unknown", reason: null, evidence: [] },
    decisions: [], ownerSessions: [], state: "unknown", memberCount: 1,
    members: [{ session: { source: "synthetic", sessionId }, displayName: null, registrationRef: null,
      membershipEvidence: [evidence], role: "unknown", presence: null, lifecycle: "ended", outcome: "unknown", humanDecision: "unknown" }],
    edges: [], pullRequests: [],
  };
};

let db: PGlite;
let app: ReturnType<typeof createReadApi>;
let runner: TenantRunner;
beforeAll(async () => {
  db = await openDb();
  const sessions = [...Array.from({ length: 51 }, (_, n) => `session-e${String(n).padStart(2, "0")}`), "session-a", "session-b"];
  for (const session of sessions) {
    await db.query(
      `INSERT INTO sessions.session_index (org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,
        storage_provider,bucket,manifest_key,raw_format,trace_id,revision,event_count)
       VALUES($1,$2,'synthetic',$3,'machine','user',now(),now(),'s3','bucket','manifest-'||$3,'ndjson','019a1f3c-8e2b-7c41-9d3a-5b6f0e2a7c18',1,1)`,
      [ORG, WS, session]);
    await db.query("INSERT INTO sessions.session_directory (org_id,workspace_id,harness,session_id,created_at,last_activity_at) VALUES($1,$2,'synthetic',$3,now(),now())", [ORG, WS, session]);
    await db.query("INSERT INTO sessions.session_directory_users (org_id,workspace_id,harness,session_id,user_id,last_activity_at) VALUES($1,$2,'synthetic',$3,$4,now())", [ORG, WS, session, VIEWER]);
  }
  const page = { contract: "session-intel-work-groups/1", workspace: WS, snapshotId: "example-v2-continuation-snapshot", asOf: AS_OF,
    sourceCoverage: [{ source: "synthetic", status: "complete", through: AS_OF }],
    groups: Array.from({ length: 51 }, (_, n) => exact(n)), nextCursor: null };
  // The production publisher (exact groups only), then the semantic group as synthetic test rows: every phase-2
  // callable body refuses semantic input until option 3 ships its own publisher.
  await db.exec("SET ROLE service_role");
  try {
    await db.query("SELECT sessions.work_groups_publish_v2($1,$2,$3::jsonb,'[]'::jsonb)", [ORG, WS, JSON.stringify(page)]);
  } finally { await db.exec("RESET ROLE"); }
  await seedSyntheticSemanticRowsForTest(db, page.snapshotId, [SEMANTIC]);
  runner = async (orgId, workspaceId, work) => {
    await db.exec("BEGIN; SET LOCAL ROLE bulls96_read_api");
    try {
      await db.query("SELECT set_config('bulls96_read.org_id',$1,true),set_config('bulls96_read.workspace_id',$2,true)", [orgId, workspaceId]);
      return await work({ query: async (text, params) => (await db.query(text, params)) as never });
    } finally { await db.exec("ROLLBACK"); }
  };
  app = createReadApi({
    verify: async (token: string) => { if (token !== "good") throw new AuthError(401, "invalid_token", "invalid"); return ID; },
    adapter: {} as never, liveness: memoryLiveness().liveness, completeSinceMs: 0, directoryWorkspaces: new Set([WS]),
    workGroups: { enabled: true, source: sqlWorkGroups(runner), cursorKey: KEY, now: () => NOW,
      v2: { enabled: true, source: sqlWorkGroupsV2(runner) } },
  });
}, 300_000);
afterAll(async () => { await db?.close(); });

const get = async (query: Record<string, string>) => {
  const response = await app.request(`/v1/session-intel/work-groups?${new URLSearchParams(query)}`, { headers: { authorization: "Bearer good" } });
  return { status: response.status, body: await response.json() as any };
};
const canonical = (value: unknown) => `${JSON.stringify(value, null, 2)}\n`;
const fixture = (name: string) => JSON.parse(readFileSync(join(DIR, name), "utf8"));

describe("canonical contract-2 continuation fixtures (real route, real page_v2)", () => {
  test("page 1 carries a wg2. cursor; the stored request replays it to exactly page 2", async () => {
    const first = await get({ workspace: WS, contract: "2" });
    expect(first.status).toBe(200);
    workGroupsPageV2Schema.parse(first.body);
    expect(first.body.groups).toHaveLength(50);
    expect(first.body.groups.every((g: any) => g.kind === "explicit")).toBe(true);
    expect(first.body.nextCursor).toMatch(/^wg2\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+$/u);

    if (WRITE || !existsSync(join(DIR, FILES.page1))) {
      const second = await get({ workspace: WS, contract: "2", cursor: first.body.nextCursor });
      writeFileSync(join(DIR, FILES.page1), canonical(first.body));
      writeFileSync(join(DIR, FILES.request2), canonical({
        description: "The next-page request for v2-i-continuation-page1.json: the same route and contract, plus that page's nextCursor unchanged.",
        method: "GET", path: "/v1/session-intel/work-groups",
        query: { workspace: WS, contract: "2", cursor: first.body.nextCursor },
        url: `${PATH}&contract=2&cursor=${encodeURIComponent(first.body.nextCursor)}`,
        response: FILES.page2,
      }));
      writeFileSync(join(DIR, FILES.page2), canonical(second.body));
    }
    const page1 = fixture(FILES.page1);
    const request2 = fixture(FILES.request2);
    const page2 = fixture(FILES.page2);
    // Everything but the opaque cursor is byte-identical to a fresh run.
    expect(canonical({ ...first.body, nextCursor: null })).toBe(canonical({ ...page1, nextCursor: null }));
    expect(request2.query.cursor).toBe(page1.nextCursor);
    const replay = await get(request2.query);
    expect(replay.status).toBe(200);
    expect(canonical(replay.body)).toBe(readFileSync(join(DIR, FILES.page2), "utf8"));
    expect(page2.nextCursor).toBeNull();
    expect(page2.groups.map((g: any) => g.kind)).toEqual(["explicit", "semantic"]);
    expect(page2.groups.at(-1).id).toBe(SEMANTIC.id);
    expect([page1.snapshotId, page1.asOf]).toEqual([page2.snapshotId, page2.asOf]);
    workGroupsPageV2Schema.parse(page1);
    workGroupsPageV2Schema.parse(page2);
  });

  test("the revision bound into page 1's cursor equals page 2's (exact-only page 1, mixed page 2)", async () => {
    const page1 = fixture(FILES.page1);
    const cursor = await decodeWorkGroupsCursorV2(page1.nextCursor, KEY, NOW);
    expect(cursor.v).toBe(2);
    expect(cursor.binding).toMatchObject({ contract: "session-intel-work-groups/2", organization: ORG, workspace: WS,
      viewer: VIEWER, snapshotId: page1.snapshotId, asOf: page1.asOf, query: "limit=50" });
    const stored2 = await sqlWorkGroupsV2(runner).page({ orgId: ORG, workspaceId: WS, viewer: VIEWER,
      snapshotId: cursor.binding.snapshotId, afterGroupId: cursor.position, limit: 50 });
    expect(stored2!.authorizationRevision).toBe(cursor.binding.authorizationRevision);
    expect(cursor.position).toBe(page1.groups.at(-1).id);
  });

  test("cursors never cross contracts: v1 refuses the wg2 cursor, v2 refuses a wg1 cursor", async () => {
    const page1 = fixture(FILES.page1);
    const crossed = await get({ workspace: WS, cursor: page1.nextCursor });
    expect([crossed.status, crossed.body.error.reason]).toEqual([409, "work_groups_cursor_invalid"]);
    const v1 = await get({ workspace: WS });
    expect(v1.status).toBe(200);
    workGroupsPageSchema.parse(v1.body);
    expect(v1.body.nextCursor).toMatch(/^wg1\./u);
    const back = await get({ workspace: WS, contract: "2", cursor: v1.body.nextCursor });
    expect([back.status, back.body.error.reason]).toEqual([409, "work_groups_cursor_invalid"]);
    // And a tampered wg2 cursor is refused, never a partial page.
    const tampered = await get({ workspace: WS, contract: "2", cursor: `${page1.nextCursor.slice(0, -2)}AA` });
    expect([tampered.status, tampered.body.error.reason]).toEqual([409, "work_groups_cursor_invalid"]);
  });
});
