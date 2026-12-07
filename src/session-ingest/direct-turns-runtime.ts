import type { ObjectStore } from "../../packages/object-store/src/index.ts";
import { directTurnPublisher } from "./direct-turns-candidate.ts";
import { acceptDirectTurns } from "./direct-turns-commit.ts";
import { directTurnReadback } from "./direct-turns-readback.ts";
import { directTurnStager, directTurnStageWitness } from "./direct-turns-stage.ts";
import type { DirectTurnsRuntime } from "./direct-turns.ts";
import { httpAdmissionStoppedByMarker } from "./http-admission-stop.ts";
import { requireOrgFenceAuthority, s3Ledger } from "./ledger-s3.ts";
import { sqlTurnFence, type SqlRun } from "./ledger-sql.ts";
import { publicationStoreOrigin } from "./publication-origin.ts";
import type { PublicationTarget } from "./publication-protocol.ts";
import { sqlUploadConsentStore } from "./upload-consent-sql.ts";
import { checkUploadConsent } from "./upload-consent.ts";

interface RuntimeOptions {
  signingKey: string;
  run: SqlRun;
  target: PublicationTarget;
  store: ObjectStore;
  signal: AbortSignal;
  stoppedOrgs?: ReadonlySet<string>;
  stoppedByMarker?: true;
}

/** Compose the host's scoped SQL controls with the configured S3 writer. */
export function directTurnsRuntime({ signingKey, run, target, store, signal, stoppedOrgs, stoppedByMarker }: RuntimeOptions): DirectTurnsRuntime {
  const origin = publicationStoreOrigin(target);
  if (origin?.provider !== "s3") throw new Error("direct_turns_store_unavailable");
  const consent = sqlUploadConsentStore(run);
  const turnFence = sqlTurnFence(run);
  const readCurrent = directTurnReadback(run, target, store, signal);
  const publish = directTurnPublisher(run, target);
  const witness = directTurnStageWitness(run, target, signal);
  const assertReady: DirectTurnsRuntime["assertReady"] = async ({ orgId, workspaceId, userId }) => {
    signal.throwIfAborted();
    if (!stoppedOrgs?.has(orgId) && !(stoppedByMarker && await httpAdmissionStoppedByMarker(store, target.keyRoot, orgId)))
      throw new Error("direct_turns_http_admission_open");
    const { rows } = await run("SELECT sessions.ingest_direct_turn_capability($1::jsonb) AS ready", [
      JSON.stringify({ generation: target.generation, originSha256: origin.sha256, tenant: { orgId, workspaceId, userId } }),
    ]);
    signal.throwIfAborted();
    if (rows.length !== 1 || rows[0]?.ready !== true) throw new Error("direct_turns_capability_unavailable");
  };
  const accept = acceptDirectTurns(s3Ledger(store, target.keyRoot, {
    // Refuse a stale home or a stream already migrated to log commits.
    ledgerHome: { expect: target.bucket, required: false }, fenceAuthority: "required", logModeGuard: true,
    resumeStagedWrite: (input, token) => witness(input, token, false),
  }), {
    stage: directTurnStager(run, target, store, signal),
    async authorizeCommit({ tenant, prepared, sessions }) {
      await requireOrgFenceAuthority(store, target.keyRoot, tenant.orgId);
      await checkUploadConsent({ store: consent, enforcement: "enforce" }, tenant, prepared.originId, prepared.records, {
        phase: "commit", route: "turns.direct",
      });
      const { rows } = await run("SELECT sessions.ingest_direct_turn_check_scope($1::jsonb) AS allowed", [
        JSON.stringify({ generation: target.generation, tenant, sessions }),
      ]);
      if (rows.length !== 1 || rows[0]?.allowed !== true) throw new Error("direct_turns_commit_fenced");
      signal.throwIfAborted();
    },
    async withPublicationBarrier(batch, work) {
      return work({
        readCurrent: () => readCurrent(batch),
        recover: async (token) => {
          await requireOrgFenceAuthority(store, target.keyRoot, batch.tenant.orgId);
          return publish(batch, token, signal);
        },
      });
    },
  });
  return {
    signingKey, deliver: { target: { store, keyRoot: target.keyRoot } },
    turnFence: {
      ...turnFence,
      async registerTurnSessions(input) {
        signal.throwIfAborted();
        const fenced = await turnFence.registerTurnSessions(input);
        if (fenced.length !== 0) return fenced;
        const { rows } = await run("SELECT sessions.ingest_direct_turn_arm_scope($1::jsonb) AS armed", [
          JSON.stringify({ generation: target.generation, originSha256: origin.sha256, ...input }),
        ]);
        signal.throwIfAborted();
        if (rows.length !== 1 || rows[0]?.armed !== true) throw new Error("direct_turns_writer_unavailable");
        return fenced;
      },
    },
    uploadConsent: { store: consent }, assertReady, accept,
  };
}
