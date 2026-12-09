import { lockerManifestReader, lockerStore } from "../shared/locker.ts";
import { runWorker } from "../shared/worker.ts";
import { bobCostasHandler, earlyStaleSkipFromEnv } from "./handler.ts";
import { summarizerFromEnv } from "./model-summarizer.ts";
import { log } from "../shared/log.ts";
import { keyringFromEnv } from "../shared/keyring.ts";
import { summarySweep } from "./sweep.ts";
import { perChunkCap, summaryInputCapsFromEnv } from "./session-input.ts";
import { bobCostasRegenFromEnv } from "./regen.ts";
import { boundedSweepFromEnv, boundedSweepStartup } from "./sweep-bounded.ts";
import { readerMaxRuleset } from "../../packages/pipeline/src/lib/scrub-engine/reader-policy.ts";

const raw = lockerStore();
// BOB_COSTAS_MODEL / OPENAI_BASE_URL are validated here, so a bad value fails at startup.
const summarizer = summarizerFromEnv();
log.info("bob costas summariser", { stage: "summary", model_id: summarizer.id });
// Summaries are stored encrypted in the Locker; refuse to start without a keyring.
const keyring = await keyringFromEnv();
// Unset keeps legacy reads; a malformed value fails at startup.
const maximum = readerMaxRuleset(process.env);
// BOB_COSTAS_INPUT_SAMPLING, BOB_COSTAS_MAX_*: the summary input caps (session-input.ts); an out-of-range value keeps its default.
const inputCaps = summaryInputCapsFromEnv();
log.info("bob costas input caps", {
  stage: "summary",
  max_chunks: inputCaps.maxChunks,
  max_input_bytes: inputCaps.maxInputBytes,
  // The cap in force: with sampling off, never below the 24 MiB floor.
  max_chunk_bytes: perChunkCap(inputCaps),
  state: inputCaps.sampling ? "sampling_on" : "sampling_off",
});
// BOB_COSTAS_EARLY_STALE_SKIP (default off); a malformed value refuses startup here.
log.info("bob costas early stale skip", { stage: "summary", state: earlyStaleSkipFromEnv() ? "on" : "off" });
// Summaries regeneration flags (all default off: null keeps today's code path); read once, shared.
const regen = bobCostasRegenFromEnv();
// SUMMARY_SWEEP_BOUNDED (default off: null keeps the legacy sweep); a malformed value refuses startup.
const bounded = boundedSweepFromEnv();
await runWorker({
  nodeLocker: "custom-stages",
  service: "bob-costas",
  stages: ["summary-short", "summary-long"],
  attests: ["summaries"],
  // With the bounded sweep on, refuse to start unless its operator index is present and valid.
  ...(bounded ? { startup: boundedSweepStartup(bounded) } : {}),
  // Queues summaries for indexed sessions that have none (e.g. after migration 0004).
  tick: summarySweep({
    keyring,
    regen,
    bounded,
    everyMs: Number(process.env.SUMMARY_SWEEP_SECONDS ?? 300) * 1000,
  }),
  handlers: (db) => {
    const deps = {
      db,
      reader: lockerManifestReader(),
      store: raw.store,
      summarizer,
      keyring,
      readerMaxRuleset: maximum,
      inputCaps,
      regen,
    };
    return {
      "summary-short": bobCostasHandler("short", deps),
      "summary-long": bobCostasHandler("long", deps),
    };
  },
});
