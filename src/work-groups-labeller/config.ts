/**
 * Work-group labeller settings (docs/design/work-groups-v2-semantic.md A2-A5). All from env, all off or
 * conservative by default. Values are read once per process; nothing here is logged.
 *
 *   WORK_GROUPS_LABELLER_ENABLED            exactly "true" runs the labeller; anything else: no reads, writes or calls.
 *   WORK_GROUPS_LABELLER_INTERVAL_SECONDS   300: one bounded workspace page per tick.
 *   READ_API_DIRECTORY_WORKSPACES           the same explicit workspace allowlist as the producer ("*" = all).
 *   WORK_GROUP_LABELS_MODEL_ALIAS           the approved alias to use; must be a key of the map below.
 *   WORK_GROUP_LABELS_MODEL_ALIASES         the reviewed, closed alias map (JSON): alias -> {providerModel, region,
 *                                           tokenizer, inputMicrosPerMillion, cachedInputMicrosPerMillion,
 *                                           outputMicrosPerMillion, retention:"none", training:false}. Unknown keys,
 *                                           free-text values or a missing alias refuse startup. No model id is in code.
 *   WORK_GROUP_LABELS_{WORKSPACE,ORG,GLOBAL}_DAILY_CAP            calls per UTC day: 300 / 1500 / 3000.
 *   WORK_GROUP_LABELS_{WORKSPACE,ORG,GLOBAL}_DAILY_CURRENCY_MICROS  currency ceilings; default = cap x worst call.
 *   WORK_GROUP_LABELS_MIN_INTERVAL_SECONDS  1800 per (group, audience); WORK_GROUP_LABELS_VARIANT_DAILY_MAX 12.
 *   WORK_GROUP_LABELS_QUIET_SECONDS         600: inputs must be unchanged this long before a call.
 *   WORK_GROUP_LABELS_REQUEST_TIMEOUT_SECONDS 30: request-duration bound; an abort is unknown (charged).
 *   OPENAI_BASE_URL / OPENAI_API_KEY        the existing Responses API transport bindings (main.ts only).
 */
import { z } from "zod";
import { exactTrueFlag, parseDirectoryWorkspaces } from "../session-read-api/config.ts";

export const WORK_GROUPS_LABELLER_ENABLED = "WORK_GROUPS_LABELLER_ENABLED";
export const LABEL_MAX_VARIANTS = 4;
export const LABEL_WORST_OUTPUT_TOKENS = 256;
/** Upper bound of one request body in tokens: the serialized body's UTF-8 bytes never undercount tokens. */
export const LABEL_MAX_INPUT_TOKENS = 16_000;

const ALIAS = /^[a-z0-9][a-z0-9._-]{0,63}$/u;
const aliasEntrySchema = z.strictObject({
  providerModel: z.string().regex(/^[A-Za-z0-9._:-]{1,128}$/u),
  region: z.string().regex(/^[a-z0-9-]{1,32}$/u),
  tokenizer: z.string().regex(/^[A-Za-z0-9._-]{1,64}$/u),
  inputMicrosPerMillion: z.int().min(0).max(1_000_000_000),
  cachedInputMicrosPerMillion: z.int().min(0).max(1_000_000_000),
  outputMicrosPerMillion: z.int().min(0).max(1_000_000_000),
  retention: z.literal("none"),
  training: z.literal(false),
});
const aliasMapSchema = z.record(z.string().regex(ALIAS), aliasEntrySchema)
  .refine((map) => Object.keys(map).length >= 1 && Object.keys(map).length <= 16, "1..16 aliases");
export type ModelAliasEntry = z.infer<typeof aliasEntrySchema>;
export interface ResolvedModel extends Readonly<ModelAliasEntry> { readonly alias: string }

export interface Ceiling { calls: number; inputTokens: number; outputTokens: number; currencyMicros: number }
export interface LabellerConfig {
  intervalMs: number;
  workspaces: ReadonlySet<string> | "*";
  modelAlias: string;
  /** Resolves the approved alias freshly per request from the frozen reviewed map; never a shared mutable object. */
  resolveModel(alias: string): ResolvedModel;
  ceilings: { workspace: Ceiling; org: Ceiling; global: Ceiling };
  minIntervalSeconds: number;
  variantDailyMax: number;
  quietMs: number;
  /** Hard bound on one provider request; an abort is an unknown outcome (charged). */
  requestTimeoutMs: number;
}

export const labellerEnabled = (env: Record<string, unknown>): boolean => exactTrueFlag(env[WORK_GROUPS_LABELLER_ENABLED]);

const int = (env: Record<string, unknown>, name: string, fallback: number, min: number, max: number): number => {
  const raw = env[name];
  if (raw === undefined || raw === "") return fallback;
  if (typeof raw !== "string" || !/^[0-9]+$/u.test(raw.trim())) throw new Error(`work groups labeller: ${name} must be an integer`);
  const value = Number(raw.trim());
  if (!Number.isSafeInteger(value) || value < min || value > max)
    throw new Error(`work groups labeller: ${name} must be between ${min} and ${max}`);
  return value;
};

/** Worst-case currency of one call at an alias's prices, rounded up. */
export function worstCurrencyMicros(model: ModelAliasEntry, inputTokens: number, outputTokens: number): number {
  return Math.ceil((inputTokens * model.inputMicrosPerMillion + outputTokens * model.outputMicrosPerMillion) / 1_000_000);
}

export function labellerConfig(env: Record<string, unknown>): LabellerConfig {
  const rawMap = env.WORK_GROUP_LABELS_MODEL_ALIASES;
  let parsed: unknown;
  try { parsed = typeof rawMap === "string" ? JSON.parse(rawMap) : undefined; }
  catch { throw new Error("work groups labeller: WORK_GROUP_LABELS_MODEL_ALIASES must be JSON"); }
  const map = aliasMapSchema.safeParse(parsed);
  if (!map.success) throw new Error("work groups labeller: WORK_GROUP_LABELS_MODEL_ALIASES is not a reviewed alias map");
  const frozen = Object.freeze(Object.fromEntries(Object.entries(map.data).map(([k, v]) => [k, Object.freeze({ ...v })])));
  const modelAlias = typeof env.WORK_GROUP_LABELS_MODEL_ALIAS === "string" ? env.WORK_GROUP_LABELS_MODEL_ALIAS.trim() : "";
  if (!ALIAS.test(modelAlias) || !Object.hasOwn(frozen, modelAlias))
    throw new Error("work groups labeller: WORK_GROUP_LABELS_MODEL_ALIAS must name an alias in the map");
  const resolveModel = (alias: string): ResolvedModel => {
    if (!ALIAS.test(alias) || !Object.hasOwn(frozen, alias)) throw new Error("work_group_labels_unknown_model_alias");
    return Object.freeze({ ...frozen[alias]!, alias });
  };
  const model = resolveModel(modelAlias);
  const worstCall = worstCurrencyMicros(model, LABEL_MAX_INPUT_TOKENS, LABEL_WORST_OUTPUT_TOKENS);
  const ceiling = (scope: "WORKSPACE" | "ORG" | "GLOBAL", fallbackCalls: number): Ceiling => {
    const calls = int(env, `WORK_GROUP_LABELS_${scope}_DAILY_CAP`, fallbackCalls, 0, 10_000_000);
    return {
      calls,
      inputTokens: calls * LABEL_MAX_INPUT_TOKENS,
      outputTokens: calls * LABEL_WORST_OUTPUT_TOKENS,
      currencyMicros: int(env, `WORK_GROUP_LABELS_${scope}_DAILY_CURRENCY_MICROS`, calls * worstCall, 0, 1_000_000_000_000),
    };
  };
  const seconds = int(env, "WORK_GROUPS_LABELLER_INTERVAL_SECONDS", 300, 1, 86_400);
  const allowed = env.READ_API_DIRECTORY_WORKSPACES;
  return {
    intervalMs: seconds * 1_000,
    workspaces: parseDirectoryWorkspaces(typeof allowed === "string" ? allowed : undefined),
    modelAlias,
    resolveModel,
    ceilings: { workspace: ceiling("WORKSPACE", 300), org: ceiling("ORG", 1_500), global: ceiling("GLOBAL", 3_000) },
    minIntervalSeconds: int(env, "WORK_GROUP_LABELS_MIN_INTERVAL_SECONDS", 1_800, 0, 86_400),
    variantDailyMax: int(env, "WORK_GROUP_LABELS_VARIANT_DAILY_MAX", 12, 1, 1_000),
    quietMs: int(env, "WORK_GROUP_LABELS_QUIET_SECONDS", 600, 0, 86_400) * 1_000,
    requestTimeoutMs: int(env, "WORK_GROUP_LABELS_REQUEST_TIMEOUT_SECONDS", 30, 1, 300) * 1_000,
  };
}
