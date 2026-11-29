/**
 * The PROPOSED PIN for the readable window (lander 56d0afd8d1a4), on the integrated option (c) candidate. LOCAL ONLY:
 * it needs ReadApiDeps.orgSearchExclusion, which exists only on sessions-partial-canonical's unpublished branch.
 * ClickHouse-gated; run on a claim-ci lane only.
 *
 * The same state as w2-search-route.clickhouse.test.ts's failing regression: a revoked scope's rows are durable while
 * its withdrawal is paused, stalled, or its acknowledgment was lost. With option (c), the org whose scope W2 revokes
 * is enrolled (W2 applies only to enrolled orgs), so /v1/events refuses it with 409 search_excluded before any index
 * read: zero content, whatever the index holds and however long the cleanup takes. An unenrolled org's authorized
 * request over the same table is served (the visible control).
 */
import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import type { ClickHouseClient } from "../../session-pipeline/vendor/search-index/clickhouse.ts";
import { createReadApi } from "../app.ts";
import { CH_URL, freshClickHouse, memoryLiveness, row } from "./support.ts";

const suite = CH_URL ? describe : describe.skip;
let ch: ClickHouseClient & { drop(): Promise<void> };

suite("W2 option (c): the search route refuses an enrolled org during a stalled withdrawal (ClickHouse)", () => {
  beforeAll(async () => { ch = await freshClickHouse(); });
  afterAll(async () => { await ch?.drop(); });

  test("enrolled org: 409 with zero content while its revoked rows are durable; unenrolled org: served", async () => {
    // The enrolled org's revoked scope (withdrawal pending), and an unenrolled org's visible session, in one table.
    for (const r of [
      row({ org: "org-enrolled", ws: "ws-e", session: "rv", id: "rv-1", ts: "2026-10-14 10:00:00.000", content: "w2 needle revoked" }),
      row({ org: "org-open", ws: "ws-o", session: "ok", id: "ok-1", ts: "2026-10-14 10:00:01.000", content: "w2 needle visible" }),
    ]) await ch.insert("transcript_events", [r]);
    let lookups = 0, outage = false;
    const exclusion = async (orgId: string) => {
      lookups += 1;
      if (outage) throw new Error("enrollment lookup unavailable");
      return orgId === "org-enrolled";
    };
    // Every ClickHouse call the route makes is counted: the enrolled request must be refused with NONE (a query whose rows
    // the route then filters would be a weaker claim; fence owner d46ef5329475).
    const chCalls: string[] = [];
    const counted = new Proxy(ch, {
      get(t, prop) {
        const v = (t as unknown as Record<PropertyKey, unknown>)[prop];
        if (typeof v !== "function") return v;
        return (...a: unknown[]) => { if (prop === "select" || prop === "command" || prop === "insert" || prop === "query") chCalls.push(String(prop)); return (v as (...x: unknown[]) => unknown).apply(t, a); };
      },
    }) as typeof ch;
    // memoryLiveness keys are `${source}\u0000${sessionId}` with an actual NUL separator (support.ts keyOf).
    const livenessFor = (session: string) => memoryLiveness({ createdAt: { [`codex\u0000${session}`]: Date.parse("2026-10-14T09:00:00Z") } }).liveness;
    const appFor = (orgId: string, ws: string, session: string) => createReadApi({
      verify: async () => ({ userId: "u-1", orgId, workspaceId: ws, scopes: ["rth:read"] }),
      ch: counted, liveness: livenessFor(session), completeSinceMs: 0,
      orgSearchExclusion: exclusion,
    });
    // Positive liveness: both fixture sessions have a LIVE pointer (W2 revocation does not tombstone), so neither the
    // refusal nor the control's rows depend on a missing pointer.
    expect([...(await livenessFor("ok").livePointerSessions("org-open", "ws-o", ["ok"]))]).toEqual(["ok"]);
    expect([...(await livenessFor("rv").livePointerSessions("org-enrolled", "ws-e", ["rv"]))]).toEqual(["rv"]);
    const get = async (orgId: string, ws: string, session: string) => {
      const r = await appFor(orgId, ws, session).request(`/v1/events?workspace=${ws}&q=w2%20needle&limit=50`, { headers: { authorization: "Bearer t" } });
      return { status: r.status, body: (await r.json()) as Record<string, unknown> };
    };
    const enrolled = await get("org-enrolled", "ws-e", "rv");
    expect(chCalls).toEqual([]); // refused before any ClickHouse call
    console.log("W2-ROUTE excluded", JSON.stringify({ status: enrolled.status, code: (enrolled.body.error as { code?: string } | undefined)?.code }));
    expect(enrolled.status).toBe(409);
    expect(enrolled.body.events).toBeUndefined(); // zero content
    // A lookup outage: 503 enrollment_unavailable, again with zero ClickHouse calls (fail closed).
    outage = true;
    const down = await get("org-enrolled", "ws-e", "rv");
    expect(down.status).toBe(503);
    expect((down.body.error as { code?: string } | undefined)?.code).toBe("backend_unavailable");
    expect(down.body.events).toBeUndefined();
    expect(chCalls).toEqual([]);
    outage = false;
    const open = await get("org-open", "ws-o", "ok");
    expect(open.status).toBe(200);
    expect(chCalls.length).toBeGreaterThan(0); // the control does query the index
    expect(((open.body.events ?? []) as { eventId: string }[]).map((e) => e.eventId)).toEqual(["ok-1"]);
    expect(lookups).toBe(3);
    // The revoked row is still durable throughout: the refusal, not the cleanup, is what kept it unserved.
    const [d] = await ch.select<{ n: number }>("SELECT count() AS n FROM transcript_events FINAL WHERE org_id = 'org-enrolled'");
    expect(Number(d!.n)).toBe(1);
  });
});
