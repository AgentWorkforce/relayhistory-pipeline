/**
 * SERVICE=work-groups-labeller. Default off: without WORK_GROUPS_LABELLER_ENABLED="true" it makes no reads, writes or
 * model calls. Enabled, it also needs a reviewed model alias map and a model credential; labels additionally need the
 * work_groups and work_group_labels control rows per workspace. Turning it on is a separate, approved step.
 */
import { runWorker, type WorkerOptions } from "../shared/worker.ts";
import { log } from "../shared/log.ts";
import { labellerConfig, labellerEnabled, WORK_GROUPS_LABELLER_ENABLED } from "./config.ts";
import { activeScrubber, labellerTick } from "./labeller.ts";
import { sqlLabellerStore } from "./store.ts";
import { responsesLabelTransport, type LabelTransport } from "./transport.ts";

export const WORK_GROUPS_LABELLER_SERVICE = "work-groups-labeller";

export interface LabellerIo {
  runWorker(opts: WorkerOptions): Promise<unknown>;
  idle(): Promise<void>;
  transport?: LabelTransport | null;
}

export async function workGroupsLabellerMain(env: Record<string, string | undefined>, io: LabellerIo): Promise<"disabled" | "ran"> {
  if (!labellerEnabled(env)) {
    log.info(`work group labeller disabled (${WORK_GROUPS_LABELLER_ENABLED} is not "true"); no reads, writes or model calls`,
      { service: WORK_GROUPS_LABELLER_SERVICE, state: "disabled" });
    await io.idle();
    return "disabled";
  }
  const config = labellerConfig(env);
  const transport = io.transport === undefined ? responsesLabelTransport(env) : io.transport;
  if (!transport) throw new Error("work groups labeller: enabled without a model credential (OPENAI_API_KEY)");
  log.info(`work group labeller enabled; workspaces=${config.workspaces === "*" ? "all" : config.workspaces.size}`,
    { service: WORK_GROUPS_LABELLER_SERVICE, state: "enabled" });
  await io.runWorker({
    service: WORK_GROUPS_LABELLER_SERVICE,
    stages: [],
    ownLocker: true,
    handlers: () => ({}),
    tick: labellerTick((db) => ({
      store: sqlLabellerStore(db), transport, config, scrubber: activeScrubber(), now: () => new Date(),
    }), config.intervalMs),
  });
  return "ran";
}

const idle = () => new Promise<void>((resolve) => {
  const keep = setInterval(() => {}, 1 << 30);
  const stop = () => { clearInterval(keep); resolve(); };
  process.once("SIGTERM", stop);
  process.once("SIGINT", stop);
});

if (import.meta.main) await workGroupsLabellerMain(process.env, { runWorker, idle });
