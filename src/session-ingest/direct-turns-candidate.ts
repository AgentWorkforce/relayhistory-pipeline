import type { ObjectStore, PutAck, PutOpts } from "../../packages/object-store/src/index.ts";
import { normalizeEtag } from "../../packages/pipeline/src/lib/pipeline/adapter.ts";
import type { LedgerTenant } from "./ledger.ts";
import type { DirectTurnBatch } from "./direct-turns-commit.ts";
import type { SqlRun } from "./ledger-sql.ts";
import { copyPublicationChunk, putPublicationObject, type PreparedPublicationImage } from "./publication-image.ts";
import { publicationStoreOrigin } from "./publication-origin.ts";
import type { PublicationObjectSpec, PublicationTarget } from "./publication-protocol.ts";
import { boundedPublicationStore } from "./publication-store.ts";

interface DirectTurnCandidate {
  candidateGeneration: string;
  batchDigest: string;
  claimToken: string;
  baseHeadVersion: string | null;
  baseManifestEtag: string | null;
  tenant: LedgerTenant;
  source: string;
  sessionId: string;
}

type DirectTurnObject = Omit<PublicationObjectSpec, "groupIndex"> & (
  | { body: Uint8Array; options?: PutOpts }
  | { kind: "raw"; sourceKey: string }
);

const REGISTER = "SELECT sessions.ingest_direct_turn_register_objects_origin($1::jsonb,$2,$3) AS result";
const PUBLISH = "SELECT sessions.ingest_direct_turn_publish_origin($1::jsonb,$2,$3) AS result";
const unavailable = () => Object.assign(Error("direct_turn_candidate_unavailable"), { code: "direct_turn_candidate_unavailable" });

/** Use the configured Locker's origin. The signed request and candidate cannot supply or change it. */
export function directTurnCandidateWriter(run: SqlRun, target: PublicationTarget, store: ObjectStore) {
  const origin = publicationStoreOrigin(target);
  if (origin?.provider !== "s3" || !/^[0-9a-f]{64}$/.test(target.generation)) throw unavailable();
  const binding = { generation: target.generation, bucket: origin.bucket, region: origin.region, keyRoot: origin.keyRoot };
  const originSha256 = origin.sha256;
  async function register(
    candidate: DirectTurnCandidate,
    objects: readonly Omit<PublicationObjectSpec, "groupIndex">[],
    landed: Record<string, unknown> | null,
    signal: AbortSignal,
  ): Promise<number> {
    signal.throwIfAborted();
    const spec = objects.map(({ key, sha256, bytes, kind }) => ({ key, sha256, bytes, kind }));
    const { rows } = await run(REGISTER, [JSON.stringify({
      candidateGeneration: candidate.candidateGeneration, batchDigest: candidate.batchDigest, claimToken: candidate.claimToken,
      baseHeadVersion: candidate.baseHeadVersion, baseManifestEtag: candidate.baseManifestEtag,
      tenant: candidate.tenant, source: candidate.source, sessionId: candidate.sessionId, ...binding, objects: spec, landed,
    }), "s3", originSha256]);
    const result = rows[0]?.result as { registered?: unknown; leaseUntil?: unknown } | undefined;
    const end = typeof result?.leaseUntil === "string" ? Date.parse(result.leaseUntil) : NaN;
    if (rows.length !== 1 || result?.registered !== true || !Number.isFinite(end)) throw unavailable();
    signal.throwIfAborted();
    return end;
  }
  return {
    async write(candidate: DirectTurnCandidate, objects: readonly DirectTurnObject[], signal: AbortSignal): Promise<PutAck[]> {
      if (objects.filter(({ kind }) => kind === "manifest").length !== 1) throw unavailable();
      let leaseUntil = Infinity;
      // Finish registration of every object before dispatching the first PUT.
      for (let i = 0; i < objects.length; i += 128) {
        leaseUntil = Math.min(leaseUntil, await register(candidate, objects.slice(i, i + 128), null, signal));
      }
      const bounded = boundedPublicationStore(store, signal);
      const acknowledgments: PutAck[] = [];
      for (const object of objects) {
        signal.throwIfAborted();
        if (Date.now() >= leaseUntil) throw unavailable();
        const ack = "sourceKey" in object
          ? await copyPublicationChunk(bounded, object, object.sourceKey, signal)
          : await putPublicationObject(bounded, object, object.body, signal, object.options);
        acknowledgments.push(ack);
      }
      return acknowledgments;
    },
    async recordLanding(
      candidate: DirectTurnCandidate, manifest: Omit<PublicationObjectSpec, "groupIndex">,
      pointer: Record<string, unknown>, signal: AbortSignal,
    ) {
      if (manifest.kind !== "manifest") throw unavailable();
      await register(candidate, [manifest], pointer, signal);
    },
  };
}


/** Return the exact candidate pointer after the unpublished managed bytes land. */
export async function writeDirectTurnsImage(
  writer: ReturnType<typeof directTurnCandidateWriter>,
  candidate: DirectTurnCandidate,
  image: PreparedPublicationImage,
  signal: AbortSignal,
): Promise<Record<string, unknown>> {
  const { spec, newChunk, body, baseCopies } = image;
  const manifestPublication = image.manifest.extensions?.["96bulls.upload_publication"];
  if (typeof manifestPublication !== "object" || manifestPublication === null ||
      !("claim_token" in manifestPublication) || manifestPublication.claim_token !== candidate.claimToken ||
      (candidate.baseHeadVersion ?? "0") !== image.head.headVersion ||
      (image.head.basePointer?.manifest_etag ?? null) !== candidate.baseManifestEtag ||
      candidate.candidateGeneration !== image.head.generation ||
      candidate.source !== image.head.source || candidate.sessionId !== image.head.sessionId ||
      spec.pointerRow.org_id !== candidate.tenant.orgId || spec.pointerRow.workspace_id !== candidate.tenant.workspaceId ||
      spec.pointerRow.user_id !== candidate.tenant.userId) throw unavailable();
  const manifest = { key: spec.manifestKey, sha256: spec.manifestSha256, bytes: spec.manifestBytes, kind: "manifest" as const };
  const acknowledgments = await writer.write(candidate, [
    ...baseCopies.map(({ spec, sourceKey }) => ({ ...spec, kind: "raw" as const, sourceKey })),
    { ...newChunk.spec, body: newChunk.body, options: newChunk.options },
    { ...manifest, body, options: { contentType: "application/json" } },
  ], signal);
  const etag = normalizeEtag(acknowledgments.at(-1)?.version.eTag);
  if (!etag) throw unavailable();
  const pointer = { ...spec.pointerRow, manifest_etag: etag };
  await writer.recordLanding(candidate, manifest, pointer, signal);
  return pointer;
}

/** Only the committed S3 attempt may activate its immutable, origin-bound candidates. */
export function directTurnPublisher(run: SqlRun, target: PublicationTarget) {
  const origin = publicationStoreOrigin(target);
  if (origin?.provider !== "s3" || !/^[0-9a-f]{64}$/.test(target.generation)) throw unavailable();
  return async ({ tenant, prepared, sessions }: DirectTurnBatch, committedWriteToken: string, signal: AbortSignal) => {
    signal.throwIfAborted();
    const payload = {
      generation: target.generation, tenant, sessions, claimToken: committedWriteToken, batchDigest: prepared.batchDigest,
    };
    const { rows } = await run(PUBLISH, [JSON.stringify(payload), origin.provider, origin.sha256]);
    signal.throwIfAborted();
    const result = rows[0]?.result as { published?: unknown; images?: unknown } | undefined;
    if (rows.length !== 1 || typeof result?.published !== "boolean" || typeof result.images !== "number" ||
        !Number.isSafeInteger(result.images) || result.images < 0 || result.images > sessions.length ||
        result.published !== (result.images > 0)) throw unavailable();
    return result.published;
  };
}
