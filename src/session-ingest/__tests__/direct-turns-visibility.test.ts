import { expect, mock, test } from "bun:test";
import { canonicalLiveTurns } from "../../session-read-api/canonical-turns.ts";
import { objectKey } from "../../shared/vendor.ts";
import { acceptDirectTurns } from "../direct-turns-commit.ts";
import { s3Ledger, s3LedgerKeys } from "../ledger-s3.ts";
import { directTurnsVisibility } from "../direct-turns-visibility.ts";
import { directTurnRevisionProof, parseTurnBatch } from "../turns.ts";
import { prepareDelivery } from "../vendor/delivery/prepare.ts";
import { scratchStore } from "./support.ts";
import fixture from "./fixtures/relayhistory-turn-batch.json";

const tenant = { orgId: "org-a", workspaceId: "ws-a", userId: "user-a" };
const prepared = await prepareDelivery(tenant, parseTurnBatch(fixture, tenant));
const scope = { ...tenant, source: "claude", sessionId: "sess-fixture" };
const rows = canonicalLiveTurns(prepared.records.map((record, index) => ({
  ...record,
  operation: "upsert",
  revision: String(record.revision),
  received_at: fixture.batch.records[index]!.payload.ts,
  turn_revision_proof: directTurnRevisionProof(record),
})), scope, true);
const check = (readBack: typeof rows) => directTurnsVisibility(tenant, prepared, [{ rows: readBack, legacyCoverage: null }]);

test("an exact published winner for every requested turn proves visibility", () => {
  expect(check([...rows].reverse())).toBe("visible");
  expect(check([rows[0]!])).toBe("pending");
  const [first, ...rest] = rows;
  expect(check([{ ...first!, row: { ...first!.row, turn_revision_proof: "0".repeat(64) } }, ...rest])).toBe("pending");
  const sameNumber = { records: prepared.records.map((record, index) =>
    index === 0 ? { ...record, revision_id: "turnrev:different-id" } : record) };
  expect(directTurnsVisibility(tenant, sameNumber, [{ rows, legacyCoverage: null }])).toBe("pending");
});

test("an old batch is terminal only when the canonical reader already has a newer scoped winner", () => {
  const first = rows[0]!;
  const future = String(Number(first.row.live_revision) + 1);
  expect(check([{ ...first, row: { ...first.row, live_revision: future } }])).toBe("superseded");
  expect(check([{ ...first, row: { ...first.row, source: "codex", live_revision: future } }])).toBe("pending");
  expect(check([{ ...first, row: { ...first.row, workspace_id: "foreign", live_revision: future } }])).toBe("pending");
  expect(check([{ ...first, row: { ...first.row, live_revision: undefined } }])).toBe("pending");
  expect(check([...rows, first])).toBe("pending");
});

test("a durable S3 claim replay can only recover publication, never stage the batch a second time", async () => {
  const { store, done } = scratchStore();
  try {
    const ledger = s3Ledger(store, "fixture-root");
    let indexed = false;
    let eligible = false;
    const stage = mock<Parameters<typeof acceptDirectTurns>[1]["stage"]>(async () => {});
    const authorizeCommit = mock(async () => {});
    const recover = mock(async (_claimToken: string) => {
      if (eligible) indexed = true;
      return eligible;
    });
    const withPublicationBarrier = mock<Parameters<typeof acceptDirectTurns>[1]["withPublicationBarrier"]>(
      async (_batch, work) => work({
        readCurrent: async () => indexed ? [{ rows, legacyCoverage: null }] : [],
        recover,
      }),
    );
    const publication = { stage, authorizeCommit, withPublicationBarrier };
    expect(await acceptDirectTurns(ledger, publication)(tenant, prepared)).toBe("pending");
    eligible = true;
    const restarted = s3Ledger(store, "fixture-root");
    expect(await acceptDirectTurns(restarted, publication)(tenant, prepared)).toBe("visible");
    expect(stage).toHaveBeenCalledTimes(1);
    expect(authorizeCommit).toHaveBeenCalledTimes(1);
    expect(withPublicationBarrier).toHaveBeenCalledTimes(2);
    const token = stage.mock.calls[0]![2];
    expect(recover.mock.calls).toEqual([[token], [token]]);
  } finally {
    done();
  }
}, 15000);

test("an S3 tombstone that reaches the writer during a provisional put suppresses publish and re-arms cleanup", async () => {
  const { store, done } = scratchStore();
  try {
    const ledger = s3Ledger(store, "fixture-root");
    const withPublicationBarrier = mock(async () => "pending" as const);
    const accept = acceptDirectTurns(ledger, {
      async stage(batch) {
        await ledger.setSessionUploads({ tenant, originId: prepared.originId, sessions: batch.sessions, enabled: false });
      },
      async authorizeCommit() {},
      withPublicationBarrier,
    });
    await expect(accept(tenant, prepared)).rejects.toMatchObject({ code: "operator_session_erased" });
    expect(withPublicationBarrier).not.toHaveBeenCalled();
    const marker = s3LedgerKeys("fixture-root", tenant).rearm(prepared.originId, scope.source, scope.sessionId);
    expect(await store.head(objectKey(marker))).toBeDefined();
  } finally {
    done();
  }
}, 15000);
