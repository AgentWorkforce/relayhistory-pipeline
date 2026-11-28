/**
 * W2 producer pre-commit (docs/design/org-bridge-gate.md; lander 6bd1e899c533), on the hosted search path's offline rig
 * (a migrated HoopDb clone, the fake ClickHouse that records every call, a read-counting store). Synthetic fixtures.
 *
 *   visible throughout              the pass publishes its rows.
 *   revoked after the read, before  the canonical read and its per-manifest checks pass, the erase commits while the
 *   the first index write           pass scans ClickHouse, and the pre-commit check refuses: zero rows inserted, the
 *                                   scope recorded incomplete with reason scope_revoked.
 *   never visible                   refused at the read (scope_not_yet_visible propagates as retryable).
 */
import { afterAll, afterEach, beforeAll, expect, test } from "bun:test";
import { exportStreamScope, generate, SCOPE } from "../../session-read-api/__tests__/stream-fixture.ts";
import { indexSearchScope } from "../search-index.ts";
import { closeReplayTemplate, warmReplayTemplate } from "./replay-fixture.ts";
import { hostedRig } from "./search-index-hosted-harness.ts";
import type { VisibilityVerdicts } from "../../session-read-api/canonical-projection.ts";
import type { ClickHouseClient } from "../vendor/search-index/clickhouse.ts";

const cleanup: Array<() => Promise<unknown>> = [];
afterEach(async () => { for (const c of cleanup.splice(0).reverse()) await c(); });
beforeAll(() => warmReplayTemplate(), 120_000);
afterAll(() => closeReplayTemplate());

async function rig() {
  const source = await exportStreamScope(generate(31), 1200);
  cleanup.push(source.dispose);
  return hostedRig(source, cleanup);
}
/** Rows published to the search index (transcript events), not the scope's state records. */
const inserts = (calls: Array<Record<string, unknown>>) =>
  calls.filter((c) => c.ch === "insert" && String(c.table).includes("transcript_events")).reduce((n, c) => n + ((c.rows as unknown[]) ?? []).length, 0);
const stateWrites = (calls: Array<Record<string, unknown>>) => calls.filter((c) => c.ch === "insert" && !String(c.table).includes("transcript_events")).map((c) => String(c.table));

/** Verdicts from a mutable state; every call is recorded. */
function verdicts(state: () => "visible" | "revoked" | "absent") {
  const calls: number[] = [];
  const v: VisibilityVerdicts = async (keys) => { calls.push(keys.length); return new Map(keys.map((k) => [k, state()])); };
  return { v, calls };
}

test("W2 producer: visible throughout, the pass publishes its rows", async () => {
  const r = await rig();
  const { v, calls } = verdicts(() => "visible");
  // The consumer's event path (pointer stage, then the search index) with the gate on the search deps.
  expect(await r.tick({ visibility: v })).toEqual({ batchItemFailures: [] });
  expect(inserts(r.fake.calls)).toBeGreaterThan(0);
  expect(calls.length).toBeGreaterThan(0);
  const again = await indexSearchScope(SCOPE, r.search({ visibility: v }));
  expect(again.complete).toBe(true);
});

test("W2 producer: a revocation committed after the read and before the first index write publishes nothing", async () => {
  const r = await rig();
  let revoked = false;
  const { v } = verdicts(() => (revoked ? "revoked" : "visible"));
  // The erase commits while the pass scans ClickHouse: after the canonical read (and its C1 checks), before any write.
  const ch: ClickHouseClient = {
    ...r.fake.ch,
    select: async (query, options) => {
      if (query.includes("FINAL")) revoked = true;
      return r.fake.ch.select(query, options as never);
    },
  } as ClickHouseClient;
  const before = inserts(r.fake.calls);
  // The first pass over the scope (the event path), gated, with the erase landing during its ClickHouse scan.
  const ticked = await r.tick({ visibility: v, ch });
  expect(revoked).toBe(true);
  expect(ticked).toEqual({ batchItemFailures: [] }); // recorded incomplete, not a queue failure
  expect(inserts(r.fake.calls)).toBe(before); // published state: no row was written
  // The next pass meets the revocation already at the read: terminal scope_revoked, propagated, nothing published.
  const err = await indexSearchScope(SCOPE, r.search({ visibility: v, ch })).then(() => null, (e) => e);
  expect(err).toMatchObject({ code: "scope_revoked", retryable: false });
  expect(inserts(r.fake.calls)).toBe(before);
  // Control: the same scope, visible, publishes on the next pass.
  revoked = false;
  const again = await indexSearchScope(SCOPE, r.search({ visibility: verdicts(() => "visible").v }));
  expect(again.complete).toBe(true);
  expect(inserts(r.fake.calls)).toBeGreaterThan(before);
});

test("W2 producer: a never-visible scope is refused at the read (retryable scope_not_yet_visible), nothing published", async () => {
  const r = await rig();
  const ticked = await r.tick({ visibility: verdicts(() => "absent").v });
  // Retryable: the message is handed back to the queue (a batch item failure), and nothing is published.
  expect(ticked.batchItemFailures.length).toBeGreaterThan(0);
  expect(inserts(r.fake.calls)).toBe(0);
});
