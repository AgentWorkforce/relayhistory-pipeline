/** Trusted-import proof for hosted work-group title evidence. Synthetic data only. */
import { afterAll, afterEach, beforeAll, expect, test } from "bun:test";
import { SCOPE, T0, direct, exportStreamScope } from "../../session-read-api/__tests__/stream-fixture.ts";
import { closeReplayTemplate, warmReplayTemplate } from "./replay-fixture.ts";
import { hostedRig } from "./search-index-hosted-harness.ts";

const cleanup: Array<() => Promise<unknown>> = [];
beforeAll(() => warmReplayTemplate(), 120_000);
afterEach(async () => {
  for (const close of cleanup.splice(0).reverse()) await close();
});
afterAll(() => closeReplayTemplate());

test("a hosted trusted import writes the winning task title and declaration locator through the real event writer", async () => {
  const source = await exportStreamScope([
    direct("machine:0", "trusted-title-event", T0 + 1_000, {
      task_title: "Trusted imported task",
    }),
  ]);
  cleanup.push(source.dispose);
  const rig = await hostedRig(source, cleanup);

  expect((await rig.tick({})).batchItemFailures).toEqual([]);
  const stored = (await rig.db.pg.query<{
    session_id: string;
    task_title: string;
    task_title_event: Record<string, unknown>;
  }>(`SELECT session_id,task_title,task_title_event
        FROM sessions.session_directory
       WHERE org_id=$1 AND workspace_id=$2 AND harness=$3 AND task_title IS NOT NULL`,
  [SCOPE.orgId, SCOPE.workspaceId, SCOPE.harness])).rows;
  expect(stored).toEqual([{
    session_id: source.canonicalId,
    task_title: "Trusted imported task",
    task_title_event: expect.objectContaining({
      session_id: "stream:parity",
      event_id: "trusted-title-event",
      machine_id: "machine:0",
      source: SCOPE.harness,
    }),
  }]);

  await rig.db.pg.exec("SET ROLE service_role");
  try {
    expect((await rig.db.pg.query(
      "SELECT session_id,evidence_event_id,task_title FROM sessions.work_groups_task_rows_v1($1,$2,10001)",
      [SCOPE.orgId, SCOPE.workspaceId],
    )).rows).toEqual([{
      session_id: source.canonicalId,
      evidence_event_id: "trusted-title-event",
      task_title: "Trusted imported task",
    }]);
  } finally {
    await rig.db.pg.exec("RESET ROLE");
  }
}, 120_000);
