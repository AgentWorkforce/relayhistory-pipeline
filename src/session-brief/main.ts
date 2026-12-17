/**
 * The session-brief worker (SERVICE=session-brief). Off unless SESSION_BRIEF_ENABLED=true,
 * and it claims nothing until OPENAI_API_KEY is set: deploying it changes nothing on its own.
 * Reads the scrubbed raw from the Locker (read-only) and writes HoopDb only.
 */
import { lockerManifestReader, lockerStore } from "../shared/locker.ts";
import { runWorker } from "../shared/worker.ts";
import { log } from "../shared/log.ts";
import { analyticsConfig, analyticsCounterFields, createAnalyticsSink } from "../shared/analytics-config.ts";
import { briefConfig, modelFetch, modelKey, modelResponsesUrl } from "./config.ts";
import { createAnalysisTransport } from "./engine/transport.ts";
import { verifyBriefFence } from "./erase-fence.ts";
import { briefTick } from "./worker.ts";
import { canonicalBriefInputFromEnv } from "./canonical-input.ts";
import { briefCollectorFetch } from "./analytics-transport.ts";
import { briefRegenFromEnv } from "./regen.ts";

const config = briefConfig();
const analyticsSettings = analyticsConfig(process.env, "selfhost");
const fetchCollector = briefCollectorFetch(analyticsSettings);
const analytics = createAnalyticsSink(analyticsSettings, "session-brief", "service", {
  ...(fetchCollector ? { fetch: fetchCollector } : {}),
  report: (counters) => log.warn("analytics export degraded", analyticsCounterFields(analytics.destination, counters)),
});
const canonicalInput = canonicalBriefInputFromEnv();
const key = modelKey();
// OPENAI_BASE_URL is validated even with no key, so a bad value fails at startup.
const fetchModel = modelFetch(modelResponsesUrl());
const transport = key
  ? createAnalysisTransport({ apiKey: () => key, ...(fetchModel ? { fetch: fetchModel } : {}) })
  : null;
log.info("session brief worker", {
  stage: "session-brief",
  ok: config.enabled,
  status: transport ? "model_configured" : "model_not_configured",
});
const tick = briefTick({
  reader: lockerManifestReader(),
  store: lockerStore().store,
  transport,
  config,
  ...(canonicalInput ? { canonicalInput } : {}),
  // Summaries regeneration flags (default off: null, today's behaviour).
  regen: briefRegenFromEnv(config.model, key),
}, analytics);
await runWorker({
  // No stage, and the Locker is read only through this process's Node store (lockerStore above): ownLocker, so an
  // Entra (workload / managed identity) or SAS-socket Azure Locker works with Shared Key disabled.
  service: "session-brief",
  stages: [],
  ownLocker: true,
  handlers: () => ({}),
  // Fenced: no start, no /readyz 200 and no tick while the operator erase fence cannot be decided.
  ...(config.eraseFenceEnforced ? { prerequisite: (db) => verifyBriefFence(db.pool) } : {}),
  tick: async (db, now) => {
    await tick(db, now);
  },
  onShutdown: () => analytics.shutdown(),
});
