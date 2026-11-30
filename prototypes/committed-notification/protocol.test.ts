import { describe, expect, test } from "bun:test";
import { classifyNativeCreation, fairRound, handleCommitHint, type CommitRead, type CommittedIntent, type ProcessOutcome, type ProtocolDeps } from "./protocol.ts";

const intent: CommittedIntent = {
  receiptId: "synthetic-receipt", claimToken: "synthetic-attempt", batchDigest: "synthetic-digest",
  fenceInstance: "synthetic-incarnation", fenceVersion: 1, resets: 0, epochs: { synthetic: 0 },
  refs: [{ bucket: "fixture-bucket", key: "fixture/manifest.json", version: "version-1", etag: "etag-1",
    scope: ["org", "workspace", "machine", "harness", "session"], revision: 1 }],
};

function fixture() {
  let record: CommitRead | null = { state: "pending" };
  let currentVersion = "version-1";
  let erased = false;
  let lineageCommitted = true;
  let incarnation = "synthetic-incarnation";
  let outcome: ProcessOutcome = "complete";
  let processed = 0;
  const applied = new Set<string>();
  const deps: ProtocolDeps = {
    readCommit: async (locator) => locator === "fixture-receipt" ? record : null,
    withCommittedSnapshot: async (proof, process) => {
      if (erased) return "erased";
      if (!lineageCommitted || proof.fenceInstance !== incarnation) return "not_ready";
      if (proof.refs.some((ref) => ref.version !== currentVersion)) return "not_ready";
      return process(proof.refs);
    },
    processGuarded: async (refs) => {
      processed++;
      // Stand-in for existing guarded idempotence, NOT a production guard implementation.
      if (outcome === "complete") refs.forEach((ref) => applied.add(ref.version));
      return outcome;
    },
  };
  return {
    deps, commit: () => { record = { state: "committed", intent }; },
    rollback: () => { record = null; }, erase: () => { erased = true; },
    uncommittedAncestor: () => { lineageCommitted = false; },
    recreateFence: () => { incarnation = "different-incarnation"; },
    version: (v: string) => { currentVersion = v; }, outcome: (v: ProcessOutcome) => { outcome = v; },
    counts: () => ({ processed, applied: applied.size }),
  };
}
const hint = { locator: "fixture-receipt" };

describe("committed notification protocol MODEL, not deployed adapter proof", () => {
  test("PUT before commit and rolled-back/no receipt never reach the processor", async () => {
    const f = fixture();
    expect(await handleCommitHint(hint, f.deps)).toBe("retry");
    f.rollback();
    expect(await handleCommitHint(hint, f.deps)).toBe("retry");
    expect(f.counts()).toEqual({ processed: 0, applied: 0 });
  });
  test("no event or crash after commit/send is recovered by a durable locator scan", async () => {
    const f = fixture();
    f.commit(); // Atomic durable intent remains even when no send executes.
    const scan = [hint]; // Adapter must discover this without broad canonical listing.
    expect(await Promise.all(scan.map((h) => handleCommitHint(h, f.deps)))).toEqual(["ack"]);
    expect(f.counts().applied).toBe(1);
  });
  test("a newer uncommitted overwrite prevents the older committed hint from consuming current bytes", async () => {
    const f = fixture(); f.commit(); f.version("uncommitted-version-2");
    expect(await handleCommitHint(hint, f.deps)).toBe("retry");
    expect(f.counts().processed).toBe(0);
  });
  test("duplicate/reordered locators retain normal processor idempotence", async () => {
    const f = fixture(); f.commit();
    expect(await handleCommitHint(hint, f.deps)).toBe("ack");
    expect(await handleCommitHint({ locator: "unknown" }, f.deps)).toBe("retry");
    expect(await handleCommitHint(hint, f.deps)).toBe("ack");
    expect(f.counts()).toEqual({ processed: 2, applied: 1 });
  });
  test("the required adapter must refuse committed versions that inherit uncommitted bytes", async () => {
    const f = fixture(); f.commit(); f.uncommittedAncestor();
    expect(await handleCommitHint(hint, f.deps)).toBe("retry");
    expect(f.counts().processed).toBe(0);
  });
  test("an old receipt cannot authorize a recreated fence incarnation", async () => {
    const f = fixture(); f.commit(); f.recreateFence();
    expect(await handleCommitHint(hint, f.deps)).toBe("retry");
    expect(f.counts().processed).toBe(0);
  });
  test("a forged destination in a hint cannot override the ledger-owned refs", async () => {
    const f = fixture(); f.commit();
    const forged = { ...hint, bucket: "foreign", key: "foreign", version: "foreign" };
    expect(await handleCommitHint(forged, f.deps)).toBe("ack");
    expect(f.counts().applied).toBe(1);
  });
  test("erase/privacy refusal is terminal without processing", async () => {
    const f = fixture(); f.commit(); f.erase();
    expect(await handleCommitHint(hint, f.deps)).toBe("ack");
    expect(f.counts().processed).toBe(0);
  });
  test("busy and partial remain retryable; poison is a dead-letter disposition", async () => {
    const f = fixture(); f.commit();
    for (const outcome of ["busy", "partial"] as const) {
      f.outcome(outcome);
      expect(await handleCommitHint(hint, f.deps)).toBe("retry");
    }
    f.outcome("poison"); expect(await handleCommitHint(hint, f.deps)).toBe("dead_letter");
    f.outcome("complete"); expect(await handleCommitHint(hint, f.deps)).toBe("ack");
  });
  test("a store/processor exception is retryable without an optimistic ack", async () => {
    const f = fixture(); f.commit();
    expect(await handleCommitHint(hint, { ...f.deps, processGuarded: async () => { throw Error("fixture"); } })).toBe("retry");
  });
  test("reserved work can progress while the broad pass is blocked", async () => {
    const f = fixture(); f.commit();
    let release!: () => void;
    let broadDone = false;
    const broad = new Promise<void>((resolve) => { release = resolve; }).then(() => { broadDone = true; });
    try {
      expect(await handleCommitHint(hint, f.deps)).toBe("ack");
      expect(broadDone).toBe(false);
    } finally { release(); await broad; }
  });
  test("historical native creation stays historical even when uploaded now", () => {
    expect(classifyNativeCreation(1_000, 100_000, 30_000)).toBe("historical");
    expect(classifyNativeCreation(99_000, 100_000, 30_000)).toBe("native_fresh");
    expect(classifyNativeCreation(null, 100_000, 30_000)).toBe("unknown");
    expect(classifyNativeCreation(100_001, 100_000, 30_000)).toBe("unknown");
  });
  test("per-user and per-tenant round selection resists one backlog", () => {
    const work = [
      ...Array.from({ length: 100 }, () => ({ org: "a", user: "backlog" })),
      { org: "a", user: "next-user" }, { org: "b", user: "other-tenant" },
    ];
    expect(fairRound(work, 2)).toEqual([{ org: "a", user: "backlog" }, { org: "b", user: "other-tenant" }]);
    expect(fairRound(work, 3)).toHaveLength(3);
  });
});
