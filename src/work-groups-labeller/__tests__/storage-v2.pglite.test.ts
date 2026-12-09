/**
 * 20261208013000 on the full migration chain (PGlite): publish_v2/page_v2 reproduce the shared v2 fixtures byte for
 * byte, labels are served only to the exact audience, the budget reservation is atomic and charged, erasure deletes
 * derived labels in the erasing transaction, and every new function keeps its single grantee.
 */
import { afterAll, beforeAll, beforeEach, describe, expect, setDefaultTimeout, test } from "bun:test";
import type { PGlite } from "@electric-sql/pglite";
import a from "../../shared/work-groups/fixtures/v2-a-exact-labelled.json";
import c from "../../shared/work-groups/fixtures/v2-c-revoked-member.json";
import d from "../../shared/work-groups/fixtures/v2-d-semantic-shared.json";
import dLabelled from "../../shared/work-groups/fixtures/v2-d-semantic-labelled.json";
import e from "../../shared/work-groups/fixtures/v2-e-semantic-reduced-visibility.json";
import { workGroupsPageV2Schema } from "../../shared/work-groups/v2.ts";
import { sqlWorkGroupsV2, workGroupsV2View } from "../../session-read-api/work-groups.ts";
import type { TenantRunner } from "../../session-read-api/liveness.ts";
import {
  BIG, G1, G2, ORG, S1, VIEWERS, WS, asService, audienceHash, audienceOf, controls, openDb, pageV2, publishV2,
  reserveRequest, reset, seedWorld, writeTextLabel,
} from "./support.ts";

setDefaultTimeout(120_000);
let db: PGlite;
beforeAll(async () => { db = await openDb(); }, 300_000);
afterAll(async () => { await db?.close(); });
beforeEach(async () => { await reset(db); await seedWorld(db); });

const v2Page = (row: any) => workGroupsPageV2Schema.parse({
  contract: "session-intel-work-groups/2", workspace: WS, snapshotId: row.snapshot_id,
  asOf: new Date(row.as_of).toISOString(), sourceCoverage: row.source_coverage,
  labels: { state: row.labels_state }, groups: row.groups, nextCursor: null,
});
const byId = (groups: any[], id: string) => groups.find((g) => g.id === id);
const withoutGeneration = (group: any) => { const copy = structuredClone(group); delete copy.generation; return copy; };
const reserve = (request: unknown) => asService(db, async () => (await db.query<{ r: string }>(
  "SELECT sessions.work_group_label_reserve_v1($1,$2,$3::jsonb) AS r", [ORG, WS, JSON.stringify(request)])).rows[0]!.r);
const settle = (id: string, status: string, usage: unknown, outcome: string | null) => asService(db, async () => (await db.query<{ r: boolean }>(
  "SELECT sessions.work_group_label_settle_v1($1,$2,$3,$4,$5::jsonb,$6) AS r",
  [ORG, WS, id, status, usage === null ? null : JSON.stringify(usage), outcome])).rows[0]!.r);

describe("work groups v2 storage (20261208013000)", () => {
  test("labels off: page_v2 reproduces fixtures (d) and (e) exactly, and v1 stays v1", async () => {
    const snapshot = await publishV2(db, "snap-1");
    const full = await pageV2(db, VIEWERS.full);
    expect(full.snapshot_id).toBe(snapshot);
    expect(full.labels_state).toBe("off");
    const page = v2Page(full);
    expect(page.groups.map((g) => g.id)).toEqual([G1.id, G2.id, S1.id]);
    expect(byId(full.groups, G2.id)).toEqual(byId(d.groups, G2.id));
    expect(byId(full.groups, S1.id)).toEqual({ ...byId(d.groups, S1.id), freshness: S1.freshness });
    const expectedG1 = structuredClone(a.groups[0]) as any;
    for (const key of ["title", "titleSource", "generatedSummary", "generation"]) delete expectedG1[key];
    expect(byId(full.groups, G1.id)).toEqual(expectedG1);

    const partial = await pageV2(db, VIEWERS.partial);
    v2Page(partial);
    expect(partial.groups.map((g: any) => g.id)).toEqual([G1.id, G2.id]);
    expect(byId(partial.groups, G2.id)).toEqual(e.groups[0]);
    expect(JSON.stringify(partial.groups)).not.toContain("session-b");
    expect(partial.authorization_revision).not.toBe(full.authorization_revision);

    // v1 is the unchanged reader: no semantic group, no v2 key.
    await db.exec("BEGIN; SET LOCAL ROLE bulls96_read_api");
    try {
      await db.query("SELECT set_config('bulls96_read.org_id',$1,true),set_config('bulls96_read.workspace_id',$2,true)", [ORG, WS]);
      const v1 = (await db.query<any>("SELECT * FROM sessions.work_groups_page_v1($1,$2,$3,NULL,NULL,50)", [ORG, WS, VIEWERS.full])).rows[0];
      expect(v1.groups.map((g: any) => g.id)).toEqual([G1.id, G2.id]);
      expect(JSON.stringify(v1.groups)).not.toContain("membershipOrigin");
    } finally { await db.exec("ROLLBACK"); }
  });

  test("labels on: the full audience gets model text; a narrower audience gets the deterministic fallback of fixture (c)", async () => {
    await controls(db, ["work_groups", "work_group_labels"]);
    expect(await writeTextLabel(db, G1.id, ["session-helper", "session-owner", "session-reviewer"], a.groups[0]!.title!, a.groups[0]!.generatedSummary!.text)).toBe(true);
    const s1Labelled = byId(dLabelled.groups, S1.id);
    expect(await writeTextLabel(db, S1.id, ["session-a", "session-b"], s1Labelled.title, s1Labelled.generatedSummary.text)).toBe(true);
    await publishV2(db, "snap-2");

    const full = await pageV2(db, VIEWERS.full);
    expect(full.labels_state).toBe("on");
    v2Page(full);
    expect(withoutGeneration(byId(full.groups, G1.id))).toEqual(withoutGeneration(a.groups[0]));
    expect(withoutGeneration(byId(full.groups, S1.id))).toEqual({ ...withoutGeneration(s1Labelled), freshness: S1.freshness });
    expect(byId(full.groups, G1.id).generation).toMatchObject({ model: "example-model", inputMemberCount: 3, state: "fresh" });
    // A group with no label rows carries no label keys at all (d-labelled's exact group).
    expect(byId(full.groups, G2.id)).toEqual(byId(dLabelled.groups, G2.id));

    const noHelper = await pageV2(db, VIEWERS.noHelper);
    v2Page(noHelper);
    expect(byId(noHelper.groups, G1.id)).toEqual(c.groups[0]);
    expect(JSON.stringify(noHelper.groups)).not.toContain(a.groups[0]!.title!);

    const partial = await pageV2(db, VIEWERS.partial);
    expect(partial.groups.map((g: any) => g.id)).toEqual([G1.id, G2.id]);
    expect(JSON.stringify(partial.groups)).not.toContain(s1Labelled.title);
  });

  test("a summary change makes the frozen label stale; the labels control off serves no label keys", async () => {
    await controls(db, ["work_groups", "work_group_labels"]);
    await writeTextLabel(db, G1.id, ["session-helper", "session-owner", "session-reviewer"], "Bucket and worker migration", "Moving buckets and workers to the new storage account.");
    await db.query("UPDATE sessions.session_directory SET short_summary='A newer summary of the reviewer session.', short_summary_generated_at=now() WHERE session_id='session-reviewer'");
    await publishV2(db, "snap-3");
    expect(byId((await pageV2(db, VIEWERS.full)).groups, G1.id).generation.state).toBe("stale");
    await db.exec("UPDATE sessions.session_intel_controls SET enabled=false WHERE feature='work_group_labels' AND scope='workspace'");
    const off = await pageV2(db, VIEWERS.full);
    expect(off.labels_state).toBe("off");
    expect(JSON.stringify(off.groups)).not.toMatch(/"title"|labelFallback|generation/);
  });

  test("the read API adapter and view serve a schema-valid v2 page from the real reader", async () => {
    await controls(db, ["work_groups", "work_group_labels"]);
    await writeTextLabel(db, S1.id, ["session-a", "session-b"], "Account migration", "Two related sessions moving the account to a new home.");
    await publishV2(db, "snap-api");
    const run: TenantRunner = async (orgId, workspaceId, work) => {
      await db.exec("BEGIN; SET LOCAL ROLE bulls96_read_api");
      try {
        await db.query("SELECT set_config('bulls96_read.org_id',$1,true),set_config('bulls96_read.workspace_id',$2,true)", [orgId, workspaceId]);
        return await work({ query: async (text, params) => (await db.query(text, params)) as never });
      } finally { await db.exec("ROLLBACK"); }
    };
    const view = await workGroupsV2View({ orgId: ORG, workspaceId: WS, viewer: VIEWERS.full, scope: "rth:read",
      source: sqlWorkGroupsV2(run), cursorKey: "work-groups-test-cursor-key-32-bytes", now: Date.now() });
    expect(view.contract).toBe("session-intel-work-groups/2");
    expect(view.labels).toEqual({ state: "on" });
    expect(view.groups.map((g) => g.id)).toEqual([G1.id, G2.id, S1.id]);
    expect(byId(view.groups, S1.id)).toMatchObject({ title: "Account migration", titleSource: "model" });
    const partial = await workGroupsV2View({ orgId: ORG, workspaceId: WS, viewer: VIEWERS.partial, scope: "rth:read",
      source: sqlWorkGroupsV2(run), cursorKey: "work-groups-test-cursor-key-32-bytes", now: Date.now() });
    expect(partial.groups.map((g) => g.id)).toEqual([G1.id, G2.id]);
  });

  test("pagination merges exact and semantic groups by id across pages", async () => {
    const snapshot = await publishV2(db, "snap-pages");
    const seen: string[] = [];
    let after: string | null = null;
    for (let i = 0; i < 4; i++) {
      const row = await pageV2(db, VIEWERS.full, after === null ? null : snapshot, after, 1);
      if (!row) break;
      seen.push(...row.groups.map((g: any) => g.id));
      if (!row.has_more) break;
      after = row.groups.at(-1).id;
    }
    expect(seen).toEqual([G1.id, G2.id, S1.id]);
  });

  test("an expired semantic group is omitted by the server", async () => {
    await publishV2(db, "snap-expired");
    expect((await pageV2(db, VIEWERS.full)).groups.map((g: any) => g.id)).toContain(S1.id);
    await db.query("UPDATE sessions.work_group_snapshot_semantic_groups SET expires_at=now() - interval '1 second'");
    expect((await pageV2(db, VIEWERS.full)).groups.map((g: any) => g.id)).toEqual([G1.id, G2.id]);
  });

  test("publish_v2 refuses malformed semantic groups and is one transaction", async () => {
    const bad = [
      { ...S1, summary: null },
      { ...S1, title: "Injected" },
      { ...S1, members: S1.members.slice(0, 1), memberCount: 1 },
      { ...S1, id: "wg_explicit_spawn_x" },
      { ...S1, evidence: [{ ...S1.evidence[0], session: { source: "synthetic", sessionId: "session-c" } }] },
      { ...S1, members: [S1.members[0], { ...S1.members[1], membershipOrigin: "spawn" }] },
    ];
    for (const group of bad) {
      await expect(publishV2(db, `bad-${crypto.randomUUID()}`, [G1, G2], [group])).rejects.toMatchObject({ code: "22023" });
    }
    expect((await db.query("SELECT count(*)::int AS n FROM sessions.work_group_snapshots")).rows).toEqual([{ n: 0 }]);
  });

  test("reservations: duplicate, throttle and every ceiling refuse; unknown stays charged; released frees the unit", async () => {
    const audience = audienceOf(["session-a", "session-b"]);
    const first = reserveRequest("r-1", S1.id, audience);
    expect(await reserve(first)).toBe("reserved");
    expect(await reserve(first)).toBe("duplicate");
    expect(await reserve({ ...first, requestId: "r-2" })).toBe("throttled");
    const otherVariant = (id: string, ceilings: unknown) =>
      reserveRequest(id, S1.id, audienceOf([id]), { ceilings, variant: { minIntervalSeconds: 0, dailyMax: 12 } });
    for (const scope of ["workspace", "org", "global"]) {
      for (const metric of ["calls", "inputTokens", "outputTokens", "currencyMicros"]) {
        const tight = { workspace: { ...BIG }, org: { ...BIG }, global: { ...BIG } } as any;
        tight[scope][metric] = (first.worst as any)[metric] * 2 - 1; // one reservation fits, a second does not
        expect(await reserve(otherVariant(`r-${scope}-${metric}`, tight))).toBe("budget");
      }
    }
    // unknown keeps the worst case charged; released frees it.
    expect(await settle("r-1", "unknown", null, "unknown")).toBe(true);
    const oneCall = { workspace: { ...BIG, calls: 1 }, org: BIG, global: BIG };
    expect(await reserve(otherVariant("r-blocked", oneCall))).toBe("budget");
    expect(await settle("r-1", "released", null, "presend_stale")).toBe(false); // unknown can only settle by readback
    expect(await settle("r-1", "settled", { inputTokens: 10, outputTokens: 5, currencyMicros: 3 }, "labelled")).toBe(true);
    expect(await reserve(otherVariant("r-still-blocked", oneCall))).toBe("budget");
    expect(await reserve(otherVariant("r-3", { workspace: { ...BIG, calls: 2 }, org: BIG, global: BIG }))).toBe("reserved");
    expect(await settle("r-3", "released", null, "presend_stale")).toBe(true);
    expect(await reserve(otherVariant("r-4", { workspace: { ...BIG, calls: 2 }, org: BIG, global: BIG }))).toBe("reserved");
    expect((await db.query("SELECT status, calls FROM sessions.work_group_label_reservations WHERE request_id='r-3'")).rows)
      .toEqual([{ status: "released", calls: 0 }]);
  });

  test("label writes: text needs a settled reservation; a fallback never replaces unexpired text", async () => {
    const ids = ["session-a", "session-b"];
    const audience = audienceOf(ids);
    const write = (label: Record<string, unknown>) => asService(db, async () => (await db.query<{ r: boolean }>(
      "SELECT sessions.work_group_labels_write_v1($1,$2,$3::jsonb) AS r", [ORG, WS, JSON.stringify({
        groupId: S1.id, audienceHash: audienceHash(audience), audience, inputsFingerprint: `sha256:${"1".repeat(64)}`, ...label,
      })])).rows[0]!.r);
    await expect(write({ outcome: "labelled", title: "Account migration", summary: "Two related sessions moving the account.",
      requestId: "missing", inputVersions: [], model: "m", promptVersion: "p", schemaVersion: "s", scrubRuleset: "relayhistory-scrub", scrubVersion: 1 }))
      .rejects.toMatchObject({ code: "22023" });
    await expect(write({ outcome: "budget", audience: [...audience].reverse() })).rejects.toMatchObject({ code: "22023" });
    await writeTextLabel(db, S1.id, ids, "Account migration", "Two related sessions moving the account to a new home.");
    expect(await write({ outcome: "budget" })).toBe(false);
    expect((await db.query("SELECT outcome FROM sessions.work_group_labels")).rows).toEqual([{ outcome: "labelled" }]);
  });

  test("erasure: tombstone, membership delete and a cleared summary delete derived labels in the same transaction", async () => {
    await controls(db, ["work_groups", "work_group_labels"]);
    await writeTextLabel(db, S1.id, ["session-a", "session-b"], "Account migration", "Two related sessions moving the account to a new home.");
    await writeTextLabel(db, G1.id, ["session-helper", "session-owner", "session-reviewer"], "Bucket and worker migration", "Moving buckets and workers to the new storage account.");
    await publishV2(db, "snap-erase");
    const counts = async () => (await db.query<{ labels: number; frozen: number; semantic: number }>(
      `SELECT (SELECT count(*)::int FROM sessions.work_group_labels) AS labels,
              (SELECT count(*)::int FROM sessions.work_group_snapshot_labels) AS frozen,
              (SELECT count(*)::int FROM sessions.work_group_snapshot_semantic_groups) AS semantic`)).rows[0];
    expect(await counts()).toEqual({ labels: 2, frozen: 2, semantic: 1 });

    await db.exec("BEGIN");
    await db.query("UPDATE sessions.session_directory SET short_summary=NULL, short_summary_scrub_ruleset=NULL, short_summary_scrub_version=NULL, short_summary_source=NULL, short_summary_generated_at=NULL WHERE session_id='session-b'");
    expect((await db.query<{ labels: number }>("SELECT count(*)::int AS labels FROM sessions.work_group_labels")).rows[0]!.labels).toBe(1);
    await db.exec("ROLLBACK");
    expect(await counts()).toEqual({ labels: 2, frozen: 2, semantic: 1 });

    await db.query("DELETE FROM sessions.session_directory_users WHERE session_id='session-reviewer' AND user_id=$1", [VIEWERS.full]);
    expect((await db.query("SELECT group_id FROM sessions.work_group_labels")).rows).toEqual([{ group_id: S1.id }]);
    await db.query("UPDATE sessions.session_directory SET deleted_at=now(), short_summary=NULL, short_summary_scrub_ruleset=NULL, short_summary_scrub_version=NULL, short_summary_source=NULL, short_summary_generated_at=NULL, search_text='' WHERE session_id='session-a'");
    expect(await counts()).toEqual({ labels: 0, frozen: 0, semantic: 0 });
  });

  test("grants: writers are service_role only, page_v2 is bulls96_read_api only, tables have no grantee", async () => {
    const rows = (await db.query<{ fn: string; service: boolean; reader: boolean; anon: boolean; authed: boolean }>(
      `SELECT p.oid::regprocedure::text AS fn,
              has_function_privilege('service_role',p.oid,'EXECUTE') AS service,
              has_function_privilege('bulls96_read_api',p.oid,'EXECUTE') AS reader,
              has_function_privilege('anon',p.oid,'EXECUTE') AS anon,
              has_function_privilege('authenticated',p.oid,'EXECUTE') AS authed
         FROM pg_proc AS p JOIN pg_namespace AS n ON n.oid=p.pronamespace
        WHERE n.nspname='sessions' AND (p.proname LIKE 'work_group_label%' OR p.proname IN ('work_groups_publish_v2','work_groups_page_v2'))
        ORDER BY 1`)).rows;
    const expected: Record<string, [boolean, boolean]> = {
      "sessions.work_group_label_fence_v1(text,text,text,jsonb)": [true, false],
      "sessions.work_group_label_inputs_v1(text,text,integer)": [true, false],
      "sessions.work_group_label_reserve_v1(text,text,jsonb)": [true, false],
      "sessions.work_group_label_settle_v1(text,text,text,text,jsonb,text)": [true, false],
      "sessions.work_group_labels_erase_directory_v1()": [false, false],
      "sessions.work_group_labels_erase_session_v1(text,text,text,text)": [false, false],
      "sessions.work_group_labels_write_v1(text,text,jsonb)": [true, false],
      "sessions.work_groups_page_v2(text,text,text,text,text,integer)": [false, true],
      "sessions.work_groups_publish_v2(text,text,jsonb,jsonb)": [true, false],
    };
    expect(Object.fromEntries(rows.map((r) => [r.fn, [r.service, r.reader]]))).toEqual(expected);
    expect(rows.some((r) => r.anon || r.authed)).toBe(false);
    const tables = (await db.query<{ t: string; any: boolean }>(
      `SELECT c.relname AS t, (has_table_privilege('service_role',c.oid,'SELECT') OR has_table_privilege('bulls96_read_api',c.oid,'SELECT')
                               OR has_table_privilege('authenticated',c.oid,'SELECT')) AS any
         FROM pg_class AS c JOIN pg_namespace AS n ON n.oid=c.relnamespace
        WHERE n.nspname='sessions' AND c.relkind='r'
          AND c.relname IN ('work_group_labels','work_group_label_reservations','work_group_snapshot_labels',
                            'work_group_snapshot_semantic_groups','work_group_snapshot_semantic_members')`)).rows;
    expect(tables.length).toBe(5);
    expect(tables.every((t) => !t.any)).toBe(true);
  });
});
