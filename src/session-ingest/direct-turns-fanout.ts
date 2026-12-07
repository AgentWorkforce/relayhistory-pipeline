import type { ObjectStore } from "../../packages/object-store/src/index.ts";
import type { LedgerTenant } from "./ledger.ts";
import { s3ControlMirror, s3LedgerObjects } from "./ledger-s3.ts";
import type { SqlRun } from "./ledger-sql.ts";
import { publicationStoreOrigin } from "./publication-origin.ts";
import type { PublicationTarget } from "./publication-protocol.ts";
import { TURN_ORIGIN_ID } from "./turns.ts";
import { liveMachineId } from "./writer.ts";

interface FanoutJob extends LedgerTenant {
  id: string;
  token: string;
  source: string;
  sessionId: string;
}

const uuid = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
const identifier = (value: unknown) => typeof value === "string" && value.length > 0 && value.length <= 255;
const unavailable = () => new Error("direct_turn_fanout_unavailable");

function writerFenceStore(store: ObjectStore, keys: readonly string[], signal: AbortSignal): ObjectStore {
  const check = (key: string) => {
    signal.throwIfAborted();
    if (!keys.includes(key)) throw unavailable();
  };
  const refuse = async (): Promise<never> => { throw unavailable(); };
  return {
    backend: store.backend,
    async getObject(key) { check(key); return store.getObject(key); },
    async head(key) { check(key); return store.head(key); },
    async put(key, body, options) {
      check(key);
      if (!options?.ifMatch && !options?.ifNoneMatch) throw unavailable();
      return store.put(key, body, { ...options, signal });
    },
    get: refuse, list: refuse, delete: refuse, presignGet: refuse,
  };
}

/** Carry durable SQL writer deletions to the S3 fence and existing version sweeper. */
export async function drainDirectTurnFences(
  run: SqlRun, store: ObjectStore, target: PublicationTarget, signal: AbortSignal, limit: number,
): Promise<number> {
  const { generation, keyRoot } = target;
  const origin = publicationStoreOrigin(target);
  if (origin?.provider !== "s3") throw unavailable();
  if (!/^[0-9a-f]{64}$/.test(generation) || !Number.isSafeInteger(limit) || limit < 1 || limit > 50) throw unavailable();
  const scope = { generation, originSha256: origin.sha256 };
  signal.throwIfAborted();
  const claim = await run("SELECT sessions.ingest_direct_turn_fanout_claim($1::jsonb) AS jobs", [
    JSON.stringify({ ...scope, limit }),
  ]);
  const jobs = claim.rows[0]?.jobs as FanoutJob[] | undefined;
  if (claim.rows.length !== 1 || !Array.isArray(jobs) || jobs.length > limit || !jobs.every((job) =>
    job && typeof job.id === "string" && uuid.test(job.id) && typeof job.token === "string" && uuid.test(job.token)
    && [job.orgId, job.workspaceId, job.userId, job.source, job.sessionId].every(identifier))) throw unavailable();
  let deferred = false;
  for (const { id, token, orgId, workspaceId, userId, source, sessionId } of jobs) {
    signal.throwIfAborted();
    try {
      const tenant = { orgId, workspaceId, userId };
      const keys = s3LedgerObjects(store, keyRoot).keysFor(tenant);
      const ownerKey = keys.owner(TURN_ORIGIN_ID, source, sessionId);
      const rearmKey = keys.rearm(TURN_ORIGIN_ID, source, sessionId);
      const scoped = writerFenceStore(store, [keys.fence, ownerKey, rearmKey], signal);
      const options = { createOnForbiddenRead: true } as const;
      const mirror = s3ControlMirror(scoped, keyRoot, options);
      const objects = s3LedgerObjects(scoped, keyRoot, options);
      const machineId = liveMachineId(workspaceId, TURN_ORIGIN_ID, userId);
      await mirror.setSessionUploads({ tenant, originId: TURN_ORIGIN_ID, sessions: [[source, sessionId]], enabled: false });
      signal.throwIfAborted();
      // A logical fence can win before the S3 claim creates its stub.
      await objects.registerOwner(ownerKey, {
        v: 1, originId: TURN_ORIGIN_ID, source, sessionId, epoch: 0, resets: 0, machineId,
      });
      await objects.writeRearm(rearmKey, {
        originId: TURN_ORIGIN_ID, source, sessionId, machineId, workspaceId,
      });
      signal.throwIfAborted();
      const finish = await run("SELECT sessions.ingest_direct_turn_fanout_finish($1::jsonb) AS done", [
        JSON.stringify({ ...scope, id, token }),
      ]);
      if (finish.rows.length !== 1 || finish.rows[0]?.done !== true) throw unavailable();
    } catch {
      // Let this writer's lease expire and give the other writers their turn.
      signal.throwIfAborted();
      deferred = true;
    }
  }
  signal.throwIfAborted();
  if (deferred) throw unavailable();
  const checkpoint = await run("SELECT sessions.ingest_direct_turn_fanout_checkpoint($1::jsonb) AS ready", [JSON.stringify(scope)]);
  if (checkpoint.rows.length !== 1 || checkpoint.rows[0]?.ready !== true) throw unavailable();
  return jobs.length;
}
