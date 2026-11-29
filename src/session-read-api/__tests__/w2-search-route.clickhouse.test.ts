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

  /** Seed a revoked scope and an unrelated visible control in workspace `ws`; the route and durable views over them. */
  async function scene(ws: string) {
    const revoked = { orgId: "org-a", workspaceId: ws, harness: "codex", sessionId: `w2-revoked-${ws}` };
    for (const r of [
      row({ ws, session: revoked.sessionId, id: "rv-1", ts: "2026-10-14 10:00:00.000", content: "w2 needle revoked one" }),
      row({ ws, session: revoked.sessionId, id: "rv-2", ts: "2026-10-14 10:00:01.000", content: "w2 needle revoked two" }),
      row({ ws, session: `w2-control-${ws}`, id: "ct-1", ts: "2026-10-14 10:00:02.000", content: "w2 needle control" }),
    ]) await ch.insert("transcript_events", [r]);
    const createdAt = { [`codex\u0000${revoked.sessionId}`]: Date.parse("2026-10-14T09:00:00Z"), [`codex\u0000w2-control-${ws}`]: Date.parse("2026-10-14T09:00:00Z") };
    const app = createReadApi({
      verify: async () => ({ userId: "u-1", orgId: "org-a", workspaceId: ws, scopes: ["rth:read"] }),
      ch, liveness: memoryLiveness({ createdAt }).liveness, completeSinceMs: 0,
    });
    const route = async () => {
      const r = await app.request(`/v1/events?workspace=${ws}&q=w2%20needle&limit=50`, { headers: { authorization: "Bearer t" } });
      const b = (await r.json()) as { events?: { eventId: string; sessionId: string }[] };
      return { status: r.status, ids: (b.events ?? []).map((e) => `${e.sessionId}/${e.eventId}`).sort() };
    };
    const durable = async () => (await ch.select<{ s: string; e: string }>(
      `SELECT session_id AS s, event_id AS e FROM transcript_events FINAL WHERE org_id = 'org-a' AND workspace_id = {ws:String} ORDER BY s, e`, { params: { ws } })).map((x) => `${x.s}/${x.e}`).sort();
    return { revoked, route, durable, ids: { control: `w2-control-${ws}/ct-1`, rv: [`${revoked.sessionId}/rv-1`, `${revoked.sessionId}/rv-2`] } };
  }

  // FAILING REGRESSION (lander 56d0afd8d1a4): the property W2 needs. At this head the ordinary search route returns the
  // revoked scope's rows while they are durable, i.e. during a paused or stalled withdrawal or after a lost
  // acknowledgment (measured in window linuyc-w2route-91a2a11a-20261129T045558Z: 200 [control, rv-1, rv-2]). Restoring
  // the withdrawal's progress cannot close that interval; only a route-side refusal can. Flip to `test` with it.
  test.failing("the route never returns a revoked scope's rows while they are durable (paused or stalled withdrawal)", async () => {
    const x = await scene("ws-window");
    expect(await x.durable()).toEqual([x.ids.control, ...x.ids.rv].sort()); // the window: durable, withdrawal pending
    const served = await x.route();
    console.log("W2-ROUTE window", JSON.stringify({ route: served, durable: await x.durable() }));
    expect(served.ids.filter((id) => x.ids.rv.includes(id))).toEqual([]);
  });

  test("after the producer's withdrawal (merges running) the route returns only the unrelated visible control", async () => {
    const x = await scene("ws-after");
    await legacyProjectionIo(ch).erase(x.revoked, x.revoked.sessionId);
    const after = { route: await x.route(), durable: await x.durable() };
    console.log("W2-ROUTE after", JSON.stringify(after));
    expect(after.durable).toEqual([x.ids.control]);
    expect(after.route).toEqual({ status: 200, ids: [x.ids.control] });
  }, 300_000); // above the erase's own 120 s timeout
});
