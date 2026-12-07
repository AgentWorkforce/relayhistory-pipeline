/** SERVICE=work-groups-producer. Default off; when on, runWorker supplies the gated HoopDb side tick. */
import { runWorker, type WorkerOptions } from "../shared/worker.ts";
import { log } from "../shared/log.ts";
import { workGroupsProducerConfig, workGroupsProducerEnabled, WORK_GROUPS_PRODUCER_ENABLED } from "./config.ts";
import { sqlWorkGroupsProducerStore, workGroupsProducerTick } from "./producer.ts";

export const WORK_GROUPS_PRODUCER_SERVICE = "work-groups-producer";
export const WORK_GROUPS_PRODUCER_WORKER: Pick<WorkerOptions, "service" | "stages" | "ownLocker"> = {
  service: WORK_GROUPS_PRODUCER_SERVICE,
  stages: [],
  ownLocker: true,
};

export interface WorkGroupsProducerIo {
  runWorker(opts: WorkerOptions): Promise<unknown>;
  idle(): Promise<void>;
}

export async function workGroupsProducerMain(env: Record<string, string | undefined>, io: WorkGroupsProducerIo): Promise<"disabled" | "ran"> {
  if (!workGroupsProducerEnabled(env)) {
    log.info(`work groups producer disabled (${WORK_GROUPS_PRODUCER_ENABLED} is not "true"); no reads or writes`,
      { service: WORK_GROUPS_PRODUCER_SERVICE, state: "disabled" });
    await io.idle();
    return "disabled";
  }
  const cfg = workGroupsProducerConfig(env);
  log.info(`work groups producer enabled; workspaces=${cfg.workspaces === "*" ? "all" : cfg.workspaces.size}`,
    { service: WORK_GROUPS_PRODUCER_SERVICE, state: "enabled" });
  await io.runWorker({
    ...WORK_GROUPS_PRODUCER_WORKER,
    handlers: () => ({}),
    tick: workGroupsProducerTick(sqlWorkGroupsProducerStore, cfg),
  });
  return "ran";
}

const idle = () => new Promise<void>((resolve) => {
  const keep = setInterval(() => {}, 1 << 30);
  const stop = () => { clearInterval(keep); resolve(); };
  process.once("SIGTERM", stop);
  process.once("SIGINT", stop);
});

if (import.meta.main) await workGroupsProducerMain(process.env, { runWorker, idle });
