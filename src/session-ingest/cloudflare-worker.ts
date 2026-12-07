import { WorkerEntrypoint } from "cloudflare:workers";
import worker, { hostedDirectTurnsFetch, type IngestWorkerEnv } from "./worker.ts";

export default worker;

/** Service binding target for History's TURNS_DIRECT_INGEST. */
export class TurnsDirectIngest extends WorkerEntrypoint<IngestWorkerEnv> {
  fetch(request: Request): Promise<Response> {
    return hostedDirectTurnsFetch(request, this.env, this.ctx);
  }
}
