/** The labeller's process gate and closed model alias map. No model call, no database. */
import { describe, expect, test } from "bun:test";
import { labellerConfig, labellerEnabled, worstCurrencyMicros } from "../config.ts";
import { workGroupsLabellerMain } from "../main.ts";

const entry = { providerModel: "example-provider-model", region: "example-region", tokenizer: "example-tokenizer",
  inputMicrosPerMillion: 1_000, cachedInputMicrosPerMillion: 100, outputMicrosPerMillion: 4_000, retention: "none", training: false };
const env = (over: Record<string, string | undefined> = {}) => ({
  WORK_GROUP_LABELS_MODEL_ALIAS: "example-label",
  WORK_GROUP_LABELS_MODEL_ALIASES: JSON.stringify({ "example-label": entry }), ...over,
});

describe("work group labeller config", () => {
  test("default off: no worker, no transport, no reads", async () => {
    for (const value of [undefined, "", "1", "TRUE", " true"]) expect(labellerEnabled({ WORK_GROUPS_LABELLER_ENABLED: value })).toBe(false);
    let ran = false;
    expect(await workGroupsLabellerMain({}, { runWorker: async () => { ran = true; }, idle: async () => {} })).toBe("disabled");
    expect(ran).toBe(false);
  });

  test("enabled without a credential or a reviewed alias refuses startup", async () => {
    const io = { runWorker: async () => {}, idle: async () => {} };
    await expect(workGroupsLabellerMain({ WORK_GROUPS_LABELLER_ENABLED: "true", ...env() }, { ...io, transport: null }))
      .rejects.toThrow("model credential");
    await expect(workGroupsLabellerMain({ WORK_GROUPS_LABELLER_ENABLED: "true" }, io)).rejects.toThrow("alias map");
  });

  test("the alias map is closed: unknown keys, free text, retention or training refuse; resolution is per request", () => {
    const refuse = (map: unknown, alias = "example-label") =>
      expect(() => labellerConfig(env({ WORK_GROUP_LABELS_MODEL_ALIASES: JSON.stringify(map), WORK_GROUP_LABELS_MODEL_ALIAS: alias }))).toThrow();
    refuse({ "example-label": { ...entry, extra: 1 } });
    refuse({ "example-label": { ...entry, retention: "30d" } });
    refuse({ "example-label": { ...entry, training: true } });
    refuse({ "example-label": { ...entry, providerModel: "model with spaces" } });
    refuse({ "Example Label": entry }, "Example Label");
    refuse({ "example-label": entry }, "other-label");
    expect(() => labellerConfig(env({ WORK_GROUP_LABELS_MODEL_ALIASES: "not json" }))).toThrow("JSON");
    const config = labellerConfig(env());
    const a = config.resolveModel("example-label");
    const b = config.resolveModel("example-label");
    expect(a).toEqual(b);
    expect(a).not.toBe(b);
    expect(Object.isFrozen(a)).toBe(true);
    expect(() => config.resolveModel("other-label")).toThrow("unknown_model_alias");
  });

  test("caps default to 300 / 1500 / 3000 calls, with token and currency ceilings derived from the worst call", () => {
    const config = labellerConfig(env());
    expect([config.ceilings.workspace.calls, config.ceilings.org.calls, config.ceilings.global.calls]).toEqual([300, 1_500, 3_000]);
    expect(config.ceilings.workspace.currencyMicros).toBe(300 * worstCurrencyMicros(entry as never, 16_000, 256));
    expect(labellerConfig(env({ WORK_GROUP_LABELS_GLOBAL_DAILY_CURRENCY_MICROS: "5" })).ceilings.global.currencyMicros).toBe(5);
    expect(() => labellerConfig(env({ WORK_GROUP_LABELS_WORKSPACE_DAILY_CAP: "-1" }))).toThrow();
    expect([config.minIntervalSeconds, config.variantDailyMax, config.quietMs]).toEqual([1_800, 12, 600_000]);
  });
});
