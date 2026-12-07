import { WorkerEntrypoint } from "cloudflare:workers";
import worker, { hostedDirectTurnCleanup, hostedDirectTurnsFetch, type IngestWorkerEnv } from "./worker.ts";

export default {
  ...worker,
  async scheduled(_event: unknown, env: IngestWorkerEnv): Promise<void> {
    if (env.INGEST_DIRECT_TURNS_FENCE_DRAIN !== "true") return;
    try {
      await hostedDirectTurnCleanup(env);
    } catch {
      throw new Error("direct_turns_fence_drain_failed");
    }
  },
};

/** Service binding target for History's TURNS_DIRECT_INGEST. */
export class TurnsDirectIngest extends WorkerEntrypoint<IngestWorkerEnv> {
  fetch(request: Request): Promise<Response> {
    return hostedDirectTurnsFetch(request, this.env, this.ctx);
  }
}
