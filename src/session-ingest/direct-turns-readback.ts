import { zstdDecompressSync } from "node:zlib";
import type { ObjectStore } from "../../packages/object-store/src/index.ts";
import { canonicalSnapshot, canonicalTurnsProofGeneration, type CanonicalPointer } from "../session-read-api/canonical.ts";
import { sqlCanonicalPointer, type CanonicalRows } from "../session-read-api/session-timing-source.ts";
import { MAX_TURN_HARNESSES, turnRows, turnsResponse } from "../session-read-api/session-turns-source.ts";
import type { DirectTurnBatch } from "./direct-turns-commit.ts";
import type { SqlRun } from "./ledger-sql.ts";
import { publicationStoreOrigin } from "./publication-origin.ts";
import type { PublicationTarget } from "./publication-protocol.ts";
import { boundedPublicationStore } from "./publication-store.ts";

const SNAPSHOT = "SELECT sessions.ingest_direct_turn_snapshot($1::jsonb) AS result";
const unavailable = () => new Error("direct_turn_readback_unavailable");

interface ScopeSnapshot {
  neonFree: boolean;
  harnessCount: number;
  pointers: Record<string, unknown>[];
}

/** Prove that the source-free canonical reader can serve the requested revision. */
export function directTurnReadback(
  run: SqlRun,
  target: PublicationTarget,
  sourceStore: ObjectStore,
  signal: AbortSignal,
  readerMaxRuleset?: number,
) {
  const origin = publicationStoreOrigin(target);
  if (origin?.provider !== "s3") throw unavailable();
  const store = boundedPublicationStore(sourceStore, signal);
  return async ({ tenant, sessions }: DirectTurnBatch): Promise<CanonicalRows[]> => {
    const scopes = new Map<string, [string, string][]>();
    for (const pair of sessions) {
      const group = scopes.get(pair[1]) ?? [];
      group.push(pair);
      scopes.set(pair[1], group);
    }
    const pending: { request: string; before: ScopeSnapshot; rows: CanonicalRows }[] = [];
    const capture = async (request: string): Promise<ScopeSnapshot> => {
      signal.throwIfAborted();
      const { rows } = await run(SNAPSHOT, [request]);
      signal.throwIfAborted();
      const result = rows[0]?.result as ScopeSnapshot | undefined;
      if (rows.length !== 1 || !result || typeof result.neonFree !== "boolean"
        || !Number.isSafeInteger(result.harnessCount) || result.harnessCount < 0
        || result.harnessCount > MAX_TURN_HARNESSES || !Array.isArray(result.pointers)) throw unavailable();
      return result;
    };
    for (const [sessionId, pairs] of scopes) {
      const scope = { orgId: tenant.orgId, workspaceId: tenant.workspaceId, sessionId };
      const request = JSON.stringify({ generation: target.generation, tenant, sessionId, sessions: pairs });
      const before = await capture(request);
      const sources = new Map<string, CanonicalPointer[]>();
      for (const row of before.pointers) {
        const pointer = sqlCanonicalPointer(row);
        const group = sources.get(pointer.harness) ?? [];
        group.push(pointer);
        sources.set(pointer.harness, group);
      }
      const snapshots = [];
      let assumeNoLegacy = before.neonFree;
      for (const [harness, pointers] of sources) {
        const identity = { ...scope, source: harness };
        const snapshot = await canonicalSnapshot({
          pointers: async () => pointers, store, readerMaxRuleset, provider: origin.provider, bucket: origin.bucket,
          prefix: { PIPELINE_ORG_FROM_PREFIX: "true", PIPELINE_KEY_PREFIX: origin.keyRoot },
          decompress: (bytes, maxOutputLength) => new Uint8Array(zstdDecompressSync(bytes, { maxOutputLength })),
        }, identity, { turnsProof: true });
        assumeNoLegacy &&= snapshot.neonDerived === false && !!snapshot.turnsProofGeneration
          && snapshot.turnsProofGeneration === canonicalTurnsProofGeneration(pointers, identity);
        snapshots.push({ harness, snapshot });
      }
      const rows = turnRows(scope, snapshots, undefined, { assumeNoLegacy });
      turnsResponse(rows);
      pending.push({ request, before, rows: { legacyCoverage: null, rows: rows.map((row) => ({ table: "conversation_turns", row })) } });
    }
    // Recheck the frozen-census decision, indexed ETags, and logical/operator
    // fences after S3 reads. A moved snapshot cannot prove the receipt.
    for (const { request, before } of pending) {
      const current = await capture(request);
      if (JSON.stringify(current) !== JSON.stringify(before)) throw unavailable();
    }
    return pending.map(({ rows }) => rows);
  };
}
