/**
 * W2: what the ordinary authorized search route (/v1/events) actually returns around a producer withdrawal, on a REAL
 * ClickHouse with the production schema (lander 6172c3a17a75 / 6f31b7c51696). Skipped unless
 * READ_API_TEST_CLICKHOUSE_URL is set (the CI shard lanes start one; run only on a claim-ci lane).
 *
 * The rows of a revoked scope are written as the producer writes them (one INSERT per row), and
 * withdrawn with the producer's own ClickHouse I/O (search-index.ts legacyProjectionIo.erase, the whole-scope predicate
 * delete the lost-ack fix uses). The route is the real createReadApi with a memory liveness: the session's pointer is
 * LIVE, because W2 revocation does not tombstone it. A session of another scope is the unrelated visible control.
 *
 * Recorded per phase: the route's returned event identities and the durable identities (FINAL), side by side.
 *   before withdrawal (the paused-DELETE window) | after the withdrawal (the lost-ack retry's outcome)
 * Expected at the current head: the route serves the revoked rows in the window (no W2 verdict at read time), and only
 * the control after the withdrawal. The option (c) successor (the route refuses an enrolled org: 409) is wired by
 * sessions-partial-canonical on its branch; its receipts come from there.
 */
import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import type { ClickHouseClient } from "../../session-pipeline/vendor/search-index/clickhouse.ts";
import { legacyProjectionIo } from "../../session-pipeline/search-index.ts";
import { createReadApi } from "../app.ts";
import { CH_URL, freshClickHouse, memoryLiveness, row } from "./support.ts";

const suite = CH_URL ? describe : describe.skip;
let ch: ClickHouseClient & { drop(): Promise<void> };

suite("W2 search route around a producer withdrawal, on ClickHouse", () => {
  beforeAll(async () => {
    // Merges stay ON: the producer's withdrawal is a synchronous lightweight DELETE (lightweight_deletes_sync=2), which
    // waits for its mutation, and mutations run on the merge scheduler. With merges stopped it never returns (window
    // linuyc-w2route-91a2a11a-20261129T045558Z: rc 1, the 120 s timeout).
    ch = await freshClickHouse();
  });
  afterAll(async () => {
    await ch?.drop();
  });

  test("route identities vs durable identities: the paused-DELETE window, then after the lost-ack retry's withdrawal", async () => {
    const revoked = { orgId: "org-a", workspaceId: "ws-a", harness: "codex", sessionId: "w2-revoked" };
    for (const r of [
      row({ session: "w2-revoked", id: "rv-1", ts: "2026-10-14 10:00:00.000", content: "w2 needle revoked one" }),
      row({ session: "w2-revoked", id: "rv-2", ts: "2026-10-14 10:00:01.000", content: "w2 needle revoked two" }),
      row({ session: "w2-control", id: "ct-1", ts: "2026-10-14 10:00:02.000", content: "w2 needle control" }),
    ]) await ch.insert("transcript_events", [r]);
    const createdAt = { "codex\u0000w2-revoked": Date.parse("2026-10-14T09:00:00Z"), "codex\u0000w2-control": Date.parse("2026-10-14T09:00:00Z") };
    const app = createReadApi({
      verify: async () => ({ userId: "u-1", orgId: "org-a", workspaceId: "ws-a", scopes: ["rth:read"] }),
      ch, liveness: memoryLiveness({ createdAt }).liveness, completeSinceMs: 0,
    });
    const route = async () => {
      const r = await app.request("/v1/events?workspace=ws-a&q=w2%20needle&limit=50", { headers: { authorization: "Bearer t" } });
      const body = (await r.json()) as { events?: { eventId: string; sessionId: string }[] };
      return { status: r.status, ids: (body.events ?? []).map((e) => `${e.sessionId}/${e.eventId}`).sort() };
    };
    const durable = async () => (await ch.select<{ s: string; e: string }>(
      "SELECT session_id AS s, event_id AS e FROM transcript_events FINAL WHERE org_id = 'org-a' AND workspace_id = 'ws-a' ORDER BY s, e")).map((x) => `${x.s}/${x.e}`).sort();

    // The window: rows written, the withdrawal's DELETE not yet run (paused). The route serves the revoked rows.
    const window = { route: await route(), durable: await durable() };
    console.log("W2-ROUTE window", JSON.stringify(window));
    expect(window.durable).toEqual(["w2-control/ct-1", "w2-revoked/rv-1", "w2-revoked/rv-2"]);
    expect(window.route).toEqual({ status: 200, ids: ["w2-control/ct-1", "w2-revoked/rv-1", "w2-revoked/rv-2"] });

    // The lost-ack retry's outcome: the whole scope withdrawn with the producer's own predicate delete.
    await legacyProjectionIo(ch).erase(revoked, revoked.sessionId);
    const after = { route: await route(), durable: await durable() };
    console.log("W2-ROUTE after", JSON.stringify(after));
    expect(after.durable).toEqual(["w2-control/ct-1"]);
    expect(after.route).toEqual({ status: 200, ids: ["w2-control/ct-1"] }); // the unrelated visible control stays
  }, 300_000); // above the erase's own 120 s timeout
});
