import { randomUUID } from "node:crypto";
import { uploadGenerationPrefix, type ObjectStore } from "../../packages/object-store/src/index.ts";
import type { CanonicalPointer } from "../session-read-api/canonical.ts";
import { layoutComponent } from "../shared/layout-component.ts";
import { directTurnCandidateWriter, writeDirectTurnsImage } from "./direct-turns-candidate.ts";
import type { DirectTurnPublication } from "./direct-turns-commit.ts";
import type { ClaimInput } from "./ledger.ts";
import type { SqlRun } from "./ledger-sql.ts";
import { prepareDirectTurnsImage } from "./publication-image.ts";
import { publicationStoreOrigin } from "./publication-origin.ts";
import type { PublicationHead, PublicationTarget } from "./publication-protocol.ts";
import { boundedPublicationStore } from "./publication-store.ts";
import type { PreparedDelivery } from "./vendor/delivery/prepare.ts";

interface Base {
  headVersion: string | null;
  generation: string | null;
  revision: string;
  pointer: CanonicalPointer | null;
}

const BASE = "SELECT sessions.ingest_direct_turn_base_origin($1::jsonb,$2,$3) AS result";
const unavailable = () => Object.assign(Error("direct_turn_stage_unavailable"), { code: "direct_turn_stage_unavailable" });
const positive = (value: unknown): value is string => typeof value === "string" && /^[1-9][0-9]{0,18}$/.test(value);

export function directTurnStageWitness(run: SqlRun, target: PublicationTarget, signal: AbortSignal) {
  const origin = publicationStoreOrigin(target);
  if (origin?.provider !== "s3") throw unavailable();
  return async ({ tenant, sessions, batchDigest }: Pick<ClaimInput, "tenant" | "sessions" | "batchDigest">, claimToken: string, mark: boolean) => {
    signal.throwIfAborted();
    const { rows } = await run("SELECT sessions.ingest_direct_turn_stage_state($1::jsonb) AS ready", [
      JSON.stringify({ generation: target.generation, originSha256: origin.sha256, tenant, sessions, claimToken, batchDigest, mark }),
    ]);
    signal.throwIfAborted();
    if (rows.length !== 1 || typeof rows[0]?.ready !== "boolean" || (mark && !rows[0].ready)) throw unavailable();
    return rows[0].ready;
  };
}

/** Stage each accepted logical scope from the managed head held by the signed writer. */
export function directTurnStager(
  run: SqlRun,
  target: PublicationTarget,
  sourceStore: ObjectStore,
  signal: AbortSignal,
  now: () => Date = () => new Date(),
): DirectTurnPublication["stage"] {
  const origin = publicationStoreOrigin(target);
  if (origin?.provider !== "s3" || !/^[0-9a-f]{64}$/.test(target.generation)) throw unavailable();
  const store = boundedPublicationStore(sourceStore, signal);
  const writer = directTurnCandidateWriter(run, target, sourceStore);
  const witness = directTurnStageWitness(run, target, signal);
  return async ({ tenant, prepared, machineId, sessions }, records, claimToken) => {
    const receivedAt = now();
    const groups = new Map<string, { source: string; sessionId: string; records: PreparedDelivery["records"] }>();
    for (const record of records) {
      if (record.session_id === null) throw unavailable();
      const key = JSON.stringify([record.source, record.session_id]);
      const group = groups.get(key) ?? { source: record.source, sessionId: record.session_id, records: [] };
      group.records.push(record);
      groups.set(key, group);
    }
    for (const { source, sessionId, records: accepted } of groups.values()) {
      signal.throwIfAborted();
      const { rows } = await run(BASE, [JSON.stringify({ generation: target.generation, tenant, source, sessionId }), origin.provider, origin.sha256]);
      const base = rows[0]?.result as Base | undefined;
      if (rows.length !== 1 || !base || !positive(base.revision)
        || (base.headVersion !== null && !positive(base.headVersion))
        || (base.generation !== null && (typeof base.generation !== "string" || !positive(base.headVersion)))
        || (base.generation === null ? base.pointer !== null : !base.pointer?.manifest_etag)) throw unavailable();
      const generation = randomUUID();
      const head: PublicationHead = {
        groupIndex: 0, ordinals: accepted.map((_, index) => index), generation,
        prefix: uploadGenerationPrefix(origin.keyRoot + "/" + tenant.orgId, generation),
        headVersion: base.headVersion ?? "0", revision: base.revision,
        previousKey: null, previousRawSha256: null, basePointer: base.pointer && { ...base.pointer },
        source, sessionId, machineId, physicalWorkspace: layoutComponent(tenant.workspaceId),
        physicalSource: layoutComponent(source), physicalSession: layoutComponent(sessionId),
        fenceEpoch: "0", resetEpoch: "0", // The direct registration RPC captures both under its writer lock.
      };
      const candidate = {
        candidateGeneration: generation, batchDigest: prepared.batchDigest, tenant, source, sessionId, claimToken,
        baseHeadVersion: base.headVersion, baseManifestEtag: base.pointer?.manifest_etag ?? null,
      };
      const image = await prepareDirectTurnsImage({
        ...candidate, records: accepted, receivedAt,
        ...(base.generation ? { managedBase: { generation: base.generation, originSha256: origin.sha256 } } : {}),
      }, head, target, store, signal);
      await writeDirectTurnsImage(writer, candidate, image, signal);
    }
    await witness({ tenant, sessions, batchDigest: prepared.batchDigest }, claimToken, true);
  };
}
