/**
 * The labeller end to end on the full migration chain with a FAKE transport (no model call, no spend): fixed visible
 * member sets in, optional labels out through the publish path; the provider body carries no identifier (fixture f),
 * an echoed alias is refused (fixture g), and a fence that moves during the admission wait sends nothing (fixture h).
 */
import { afterAll, beforeAll, beforeEach, describe, expect, setDefaultTimeout, test } from "bun:test";
import type { PGlite } from "@electric-sql/pglite";
import h from "../../shared/work-groups/fixtures/v2-h-presend-stale.json";
import { workGroupsPageV2Schema } from "../../shared/work-groups/v2.ts";
import { LABEL_ALIAS, type LabelProviderBody } from "../../shared/work-groups/label-request.ts";
import { labellerConfig } from "../config.ts";
import { activeScrubber, labelWorkspacesPage, type LabellerDeps, type Scrubber } from "../labeller.ts";
import { sqlLabellerStore, type LabellerStore } from "../store.ts";
import type { LabelTransport, LabelTransportResult } from "../transport.ts";
import { G1, G2, ORG, S1, SESSIONS, VIEWERS, WS, controls, openDb, pageV2, publishV2, reset, seedWorld } from "./support.ts";

setDefaultTimeout(120_000);
let db: PGlite;
beforeAll(async () => { db = await openDb(); }, 300_000);
afterAll(async () => { await db?.close(); });
beforeEach(async () => {
  await reset(db);
  await seedWorld(db);
  await controls(db, ["work_groups", "work_group_labels"]);
  await publishV2(db, "snap-1");
});

const ALIASES = JSON.stringify({ "example-label": {
  providerModel: "example-provider-model", region: "example-region", tokenizer: "example-tokenizer",
  inputMicrosPerMillion: 1_000, cachedInputMicrosPerMillion: 100, outputMicrosPerMillion: 4_000, retention: "none", training: false,
} });
const config = (over: Record<string, string> = {}) => labellerConfig({
  READ_API_DIRECTORY_WORKSPACES: WS, WORK_GROUP_LABELS_MODEL_ALIAS: "example-label", WORK_GROUP_LABELS_MODEL_ALIASES: ALIASES, ...over,
});

interface Fake extends LabelTransport { bodies: LabelProviderBody[] }
const message = (body: LabelProviderBody) => JSON.parse(body.input[0].content[0].text);
function fakeTransport(respond: (body: LabelProviderBody, n: number) => LabelTransportResult | Promise<LabelTransportResult>): Fake {
  const bodies: LabelProviderBody[] = [];
  return { bodies, async send(body) { bodies.push(body); return respond(body, bodies.length); } };
}
const ok = (title: string, summary: string) => (body: LabelProviderBody): LabelTransportResult => ({
  kind: "ok", outputText: JSON.stringify({ inputsFingerprint: message(body).inputsFingerprint, title, summary }),
  usage: { inputTokens: 900, outputTokens: 60 }, responseId: null,
});

async function run(transport: LabelTransport, opts: { store?: (s: LabellerStore) => LabellerStore; scrubber?: Scrubber; env?: Record<string, string> } = {}) {
  await db.exec("SET ROLE service_role");
  try {
    const base = sqlLabellerStore(db as never);
    const deps: LabellerDeps = { store: opts.store ? opts.store(base) : base, transport, config: config(opts.env),
      scrubber: opts.scrubber ?? activeScrubber(), now: () => new Date() };
    return (await labelWorkspacesPage(deps, null)).stats;
  } finally {
    await db.exec("RESET ROLE");
  }
}
const labels = async () => (await db.query<{ group_id: string; outcome: string; n: number }>(
  "SELECT group_id, outcome, jsonb_array_length(audience)::int AS n FROM sessions.work_group_labels ORDER BY group_id, n")).rows;
const reservations = async () => (await db.query<{ status: string; outcome: string | null; calls: number }>(
  "SELECT status, outcome, calls FROM sessions.work_group_label_reservations ORDER BY request_id")).rows;
const byId = (groups: any[], id: string) => groups.find((g) => g.id === id);

describe("work group labeller (fake transport)", () => {
  test("labels every visible audience once, publishes through publish_v2, and a second run makes no call", async () => {
    const transport = fakeTransport(ok("Storage and account migration", "Sessions moving storage buckets and workers to a new account."));
    const stats = await run(transport);
    // G1: {helper, owner, reviewer} and {owner, reviewer}; G2: {c, d}; S1: {a, b} (the partial viewer cannot see b).
    expect(stats).toMatchObject({ workspaces: 1, variants: 4, labelled: 4, errors: 0 });
    expect(await labels()).toEqual([
      { group_id: G1.id, outcome: "labelled", n: 2 }, { group_id: G1.id, outcome: "labelled", n: 3 },
      { group_id: G2.id, outcome: "labelled", n: 2 }, { group_id: S1.id, outcome: "labelled", n: 2 },
    ]);
    expect((await reservations()).every((r) => r.status === "settled" && r.outcome === "labelled")).toBe(true);

    await publishV2(db, "snap-2");
    const full = await pageV2(db, VIEWERS.full);
    workGroupsPageV2Schema.parse({ contract: "session-intel-work-groups/2", workspace: WS, snapshotId: full.snapshot_id,
      asOf: new Date(full.as_of).toISOString(), sourceCoverage: full.source_coverage, labels: { state: full.labels_state },
      groups: full.groups, nextCursor: null });
    for (const id of [G1.id, G2.id, S1.id]) expect(byId(full.groups, id)).toMatchObject({ titleSource: "model", title: "Storage and account migration" });
    expect(byId((await pageV2(db, VIEWERS.noHelper)).groups, G1.id).generation.inputMemberCount).toBe(2);
    expect((await pageV2(db, VIEWERS.partial)).groups.map((g: any) => g.id)).toEqual([G1.id, G2.id]);

    const again = fakeTransport(ok("Unused", "This response must never be requested."));
    expect(await run(again)).toMatchObject({ variants: 4, current: 4, labelled: 0 });
    expect(again.bodies).toEqual([]);
  });

  test("(f) the provider bodies carry no tenant, session, group, user or fence identifier, and fresh aliases", async () => {
    const transport = fakeTransport(ok("Storage and account migration", "Sessions moving storage buckets and workers to a new account."));
    await run(transport);
    const serialized = transport.bodies.map((b) => JSON.stringify(b)).join("\n");
    const forbidden = [ORG, WS, "synthetic", ...Object.keys(SESSIONS), ...Object.values(VIEWERS), G1.id, G2.id, S1.id,
      "example-label", "wgl_", "snap-1"];
    for (const value of forbidden) expect(serialized).not.toContain(value);
    const aliases = transport.bodies.flatMap((b) => message(b).members.map((m: { alias: string }) => m.alias));
    expect(new Set(aliases).size).toBe(aliases.length);
    for (const alias of aliases) expect(alias).toMatch(LABEL_ALIAS);
    for (const body of transport.bodies) {
      expect(Object.keys(body).sort()).toEqual(["input", "instructions", "max_output_tokens", "model", "store", "text"]);
      expect(Object.keys(message(body)).sort()).toEqual(["inputsFingerprint", "members", "promptVersion", "schemaVersion"]);
      for (const member of message(body).members) expect(Object.keys(member).sort()).toEqual(["alias", "role", "summary"]);
    }
  });

  test("(g) an echoed supplied alias is refused: charged, written as unsafe_output, served as the deterministic fallback", async () => {
    const transport = fakeTransport((body) => {
      const alias = message(body).members[0].alias;
      return ok(`Migration ${alias}`, "Sessions moving storage buckets and workers to a new account.")(body);
    });
    expect(await run(transport)).toMatchObject({ variants: 4, refused: 4, labelled: 0 });
    expect((await labels()).every((l) => l.outcome === "unsafe_output")).toBe(true);
    expect((await reservations()).every((r) => r.status === "settled" && r.outcome === "unsafe_output")).toBe(true);
    await publishV2(db, "snap-2");
    const full = await pageV2(db, VIEWERS.full);
    expect(byId(full.groups, G2.id)).toMatchObject({ title: "Rotate CI tokens", titleSource: "task_title", labelFallback: "unsafe_output" });
    expect(byId(full.groups, G1.id)).toMatchObject({ title: "Storage migration", titleSource: "spawn_root", labelFallback: "unsafe_output" });
    expect(byId(full.groups, S1.id)).toMatchObject({ labelFallback: "unsafe_output" });
    expect(byId(full.groups, S1.id)).not.toHaveProperty("title");
    // The semantic membership is unchanged by the refusal.
    expect(byId(full.groups, S1.id).members.map((m: any) => m.session.sessionId)).toEqual(["session-a", "session-b"]);
  });

  test("a scrubber that changes the output discards it (unsafe_output), never stores redacted text", async () => {
    const scrubber: Scrubber = { scrub: (text) => text.replace("account", "[redacted]"), ruleset: "relayhistory-scrub", version: 1 };
    const transport = fakeTransport(ok("Storage migration work", "Sessions moving storage buckets and workers to a new account."));
    expect(await run(transport, { scrubber })).toMatchObject({ refused: 4 });
    expect(JSON.stringify((await db.query("SELECT title, summary FROM sessions.work_group_labels")).rows)).not.toContain("redacted");
  });

  test("(h) every fence change during the admission wait sends nothing and releases the reservation", async () => {
    const mutations: Record<string, string> = {
      "authorization revoked": `DELETE FROM sessions.session_directory_users WHERE session_id='session-c' AND user_id='${VIEWERS.noHelper}'`,
      "erase generation advanced": "UPDATE sessions.session_directory SET deleted_at=now(), short_summary=NULL, short_summary_scrub_ruleset=NULL, short_summary_scrub_version=NULL, short_summary_source=NULL, short_summary_generated_at=NULL, search_text='' WHERE session_id='session-d'",
      "labels control disabled": "UPDATE sessions.session_intel_controls SET enabled=false WHERE feature='work_group_labels' AND scope='workspace'",
      "work groups control disabled": "UPDATE sessions.session_intel_controls SET enabled=false WHERE feature='work_groups' AND scope='workspace'",
      "member summary changed": "UPDATE sessions.session_directory SET short_summary='Rotated a different token entirely.', short_summary_generated_at='2000-01-01T00:00:01Z' WHERE session_id='session-c'",
    };
    expect(h.staleCases.map((c) => c.name)).toEqual(expect.arrayContaining(Object.keys(mutations)));
    for (const [name, sql] of Object.entries(mutations)) {
      await reset(db); await seedWorld(db); await controls(db, ["work_groups", "work_group_labels"]);
      await publishV2(db, "snap-1", [G2], []);
      const transport = fakeTransport(ok("Unused", "This response must never be requested."));
      let fired = false;
      const stats = await run(transport, { store: (store) => ({ ...store, async reserve(org, ws, request) {
        const outcome = await store.reserve(org, ws, request);
        if (!fired) { fired = true; await db.exec("RESET ROLE"); await db.exec(sql); await db.exec("SET ROLE service_role"); }
        return outcome;
      } }) });
      expect({ name, sent: transport.bodies.length, stale: stats.stale }).toEqual({ name, sent: h.expected.requestsSent, stale: 1 });
      expect({ name, reservations: await reservations() }).toEqual({ name, reservations: [{ status: "released", outcome: "presend_stale", calls: 0 }] });
    }
  });

  test("not processed releases; an unknown outcome stays charged; budget refuses before any call", async () => {
    await publishV2(db, "snap-2", [G2], []);
    expect(await run(fakeTransport(() => ({ kind: "not_processed" })))).toMatchObject({ failed: 1 });
    expect(await reservations()).toEqual([{ status: "released", outcome: "model_failed", calls: 0 }]);

    await db.exec("TRUNCATE sessions.work_group_label_reservations, sessions.work_group_labels");
    const unknown = fakeTransport(() => { throw new Error("socket hang up"); });
    expect(await run(unknown)).toMatchObject({ failed: 1 });
    expect(await reservations()).toEqual([{ status: "unknown", outcome: "unknown", calls: 1 }]);

    // The unknown call still holds the only unit of a one-call workspace cap: the next variant is refused as budget.
    await db.exec("DELETE FROM sessions.work_group_labels");
    const capped = fakeTransport(ok("Unused", "This response must never be requested."));
    expect(await run(capped, { env: { WORK_GROUP_LABELS_WORKSPACE_DAILY_CAP: "1", WORK_GROUP_LABELS_MIN_INTERVAL_SECONDS: "0" } }))
      .toMatchObject({ budget: 1 });
    expect(capped.bodies).toEqual([]);
    expect(await labels()).toEqual([{ group_id: G2.id, outcome: "budget", n: 2 }]);
  });

  test("a group without any readable summary writes inputs_unavailable and makes no call", async () => {
    await db.exec("UPDATE sessions.session_directory SET short_summary=NULL, short_summary_scrub_ruleset=NULL, short_summary_scrub_version=NULL, short_summary_source=NULL, short_summary_generated_at=NULL WHERE session_id IN ('session-c','session-d')");
    await publishV2(db, "snap-2", [G2], []);
    const transport = fakeTransport(ok("Unused", "This response must never be requested."));
    expect(await run(transport)).toMatchObject({ unavailable: 1 });
    expect(transport.bodies).toEqual([]);
  });
});
