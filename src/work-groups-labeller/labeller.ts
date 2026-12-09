/**
 * Option-2 labeller (docs/design/work-groups-v2-semantic.md A2-A5, Part B). It reads the newest frozen snapshot's
 * fixed, published groups and adds an optional title and summary for each (group, visible audience) variant. It
 * never confirms, rejects, adds, removes, reorders or rescores members; any failure only leaves the label absent or
 * writes a fallback row. Writes go through the definer writer; snapshots pick labels up through publish_v2.
 *
 * Per variant, in order: inputs fingerprint -> captured fence -> atomic worst-case reservation (the admission wait)
 * -> final fence re-read immediately before the send -> one provider call -> strict output validation, alias-echo
 * refusal and the existing scrubber (discard on any change) -> settle -> write.
 */
import { createHash } from "node:crypto";
import { SCRUB_RULESET } from "../shared/vendor.ts";
import { activeScrubEngine } from "@rhc/lib/scrub-engine/index.ts";
import { errorFields, log } from "../shared/log.ts";
import {
  LABEL_OUTPUT_SCHEMA_VERSION,
  LABEL_PROMPT_VERSION,
  buildLabelRequest,
  submitLabelRequest,
  validateLabelOutput,
  type LabelFence,
  type LabelMemberInput,
} from "../shared/work-groups/label-request.ts";
import type { ProducerWorkspace } from "../work-groups-producer/producer.ts";
import { LABEL_MAX_INPUT_TOKENS, LABEL_MAX_VARIANTS, LABEL_WORST_OUTPUT_TOKENS, worstCurrencyMicros, type LabellerConfig } from "./config.ts";
import type { FenceRead, LabelInputRow, LabelWrite, LabellerStore, MemberState } from "./store.ts";
import type { LabelTransport } from "./transport.ts";

export const LABELLER_MAX_WORKSPACES = 200;
export const LABELLER_MAX_INPUT_ROWS = 20_000;
export const LABEL_MAX_INPUTS = 12;
export const LABEL_MAX_SUMMARY_CODE_POINTS = 512;

export interface Scrubber { scrub(text: string): string; ruleset: string; version: number }
export const activeScrubber = (): Scrubber => {
  const engine = activeScrubEngine();
  return { scrub: (text) => engine.scrubText(text), ruleset: SCRUB_RULESET, version: engine.rulesetVersion };
};

export interface LabellerDeps {
  store: LabellerStore;
  transport: LabelTransport;
  config: LabellerConfig;
  scrubber: Scrubber;
  now: () => Date;
  /** Fresh request id; never derived from tenant or session data. */
  requestId?: () => string;
}

export interface LabellerStats {
  workspaces: number; controlledOff: number; variants: number; labelled: number; current: number;
  budget: number; throttled: number; stale: number; refused: number; failed: number; unavailable: number; errors: number;
}
const emptyStats = (): LabellerStats => ({ workspaces: 0, controlledOff: 0, variants: 0, labelled: 0, current: 0,
  budget: 0, throttled: 0, stale: 0, refused: 0, failed: 0, unavailable: 0, errors: 0 });

type Session = { source: string; sessionId: string };
const compareBytes = (a: string, b: string) => Buffer.compare(Buffer.from(a), Buffer.from(b));
const compareSession = (a: Session, b: Session) => compareBytes(a.source, b.source) || compareBytes(a.sessionId, b.sessionId);
const sessionKey = (s: Session) => JSON.stringify([s.source, s.sessionId]);
const sha = (text: string) => `sha256:${createHash("sha256").update(text).digest("hex")}`;

/** RFC 8785-style canonical JSON for the plain values used here (sorted keys, no whitespace). */
export function canonicalJson(value: unknown): string {
  if (value === null || typeof value !== "object") return JSON.stringify(value);
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(",")}]`;
  return `{${Object.keys(value as object).sort(compareBytes).map((k) => `${JSON.stringify(k)}:${canonicalJson((value as any)[k])}`).join(",")}}`;
}

export interface Variant {
  groupId: string;
  kind: "explicit" | "semantic";
  candidateFingerprint: string | null;
  audience: Session[];
  audienceHash: string;
  inputs: LabelInputRow[];
}

/**
 * Distinct visible audiences per group, largest first, at most LABEL_MAX_VARIANTS. A semantic group gets exactly one
 * variant, its complete published member set, and only when some user can see all of it.
 */
export function variantsFor(rows: readonly LabelInputRow[]): Variant[] {
  const byGroup = new Map<string, LabelInputRow[]>();
  for (const row of rows) (byGroup.get(row.groupId) ?? byGroup.set(row.groupId, []).get(row.groupId)!).push(row);
  const variants: Variant[] = [];
  for (const [groupId, members] of [...byGroup].sort(([a], [b]) => compareBytes(a, b))) {
    const kind = members[0]!.kind;
    const users = [...new Set(members.flatMap((m) => m.viewers))].sort(compareBytes);
    const audiences = new Map<string, { members: LabelInputRow[]; users: number }>();
    for (const user of users) {
      const visible = members.filter((m) => m.viewers.includes(user)).sort(compareSession);
      if (kind === "semantic" && visible.length !== members.length) continue;
      const key = canonicalJson(visible.map((m) => ({ source: m.source, sessionId: m.sessionId })));
      const entry = audiences.get(key);
      if (entry) entry.users++; else audiences.set(key, { members: visible, users: 1 });
    }
    const ranked = [...audiences.entries()]
      .sort(([ka, a], [kb, b]) => b.members.length - a.members.length || b.users - a.users || compareBytes(ka, kb))
      .slice(0, kind === "semantic" ? 1 : LABEL_MAX_VARIANTS);
    for (const [key, { members: audienceRows }] of ranked) {
      const audience = audienceRows.map((m) => ({ source: m.source, sessionId: m.sessionId }));
      const inputs = audienceRows
        .filter((m) => m.shortSummary !== null && m.scrubRuleset !== null && m.summaryVersion !== null && m.summarySha256 !== null)
        .sort((a, b) => Number(b.role === "owner") - Number(a.role === "owner") ||
          compareBytes(b.summaryVersion!, a.summaryVersion!) || compareSession(a, b))
        .slice(0, LABEL_MAX_INPUTS);
      variants.push({ groupId, kind, candidateFingerprint: members[0]!.candidateFingerprint, audience, audienceHash: sha(key), inputs });
    }
  }
  return variants;
}

/** The A2 inputs fingerprint; the model alias's provider model, prompt and schema versions are part of it. */
export function inputsFingerprint(variant: Variant, providerModel: string, scrubber: Pick<Scrubber, "ruleset" | "version">): string {
  return sha(canonicalJson({
    fp: "wg-label-fp/1",
    groupId: variant.groupId,
    kind: variant.kind,
    candidateFingerprint: variant.candidateFingerprint,
    model: providerModel,
    promptVersion: LABEL_PROMPT_VERSION,
    schemaVersion: LABEL_OUTPUT_SCHEMA_VERSION,
    scrub: { ruleset: scrubber.ruleset, version: scrubber.version },
    audience: variant.audience.map((s) => [s.source, s.sessionId]),
    inputs: variant.inputs.map((m) => ({ source: m.source, sessionId: m.sessionId, role: m.role,
      summaryVersion: m.summaryVersion, summarySha256: m.summarySha256 })),
  }));
}

/** The local fence: never serialized to the provider. Derived from one fence read so capture and recheck compare alike. */
export function fenceFrom(read: FenceRead, ctx: { orgId: string; workspaceId: string; variant: Variant; modelAlias: string;
  requestId: string; inputsFingerprint: string }): LabelFence {
  return {
    orgId: ctx.orgId,
    workspaceId: ctx.workspaceId,
    audienceKey: ctx.variant.audienceHash,
    candidateGeneration: sha(canonicalJson({ membership: read.membership, candidate: read.candidateFingerprint,
      controlGeneration: read.controlGeneration })),
    authorizationRevision: sha(canonicalJson(read.members.map((m) => [m.source, m.sessionId, m.viewers]))),
    eraseGeneration: sha(canonicalJson(read.members.map((m) => [m.source, m.sessionId, m.live]))),
    controls: { workGroups: read.controls.workGroups === true, workGroupLabels: read.controls.workGroupLabels === true },
    summaryEvidence: sha(canonicalJson(read.members.map((m) => [m.source, m.sessionId, m.summaryVersion, m.summarySha256]))),
    modelAlias: ctx.modelAlias,
    requestId: ctx.requestId,
    inputsFingerprint: ctx.inputsFingerprint,
  };
}

/** The fence read agrees with the inputs this variant was built from (no change between the two reads). */
function fenceMatchesInputs(read: FenceRead, variant: Variant): boolean {
  if (canonicalJson(read.members.map((m) => ({ source: m.source, sessionId: m.sessionId }))) !== canonicalJson(variant.audience)) return false;
  const byKey = new Map(read.members.map((m) => [sessionKey(m), m]));
  return variant.inputs.every((input) => {
    const m = byKey.get(sessionKey(input));
    return m?.live === true && m.summaryVersion === input.summaryVersion && m.summarySha256 === input.summarySha256;
  }) && variant.audience.every((s) => byKey.get(sessionKey(s))?.live === true);
}

const codePoints = (text: string) => [...text].length;
const capSummary = (text: string) => [...text.normalize("NFC").trim()].slice(0, LABEL_MAX_SUMMARY_CODE_POINTS).join("");

type VariantOutcome = keyof Omit<LabellerStats, "workspaces" | "controlledOff" | "variants" | "errors">;

export async function labelVariant(deps: LabellerDeps, workspace: ProducerWorkspace, variant: Variant): Promise<VariantOutcome> {
  const { store, config, scrubber } = deps;
  const { orgId, workspaceId } = workspace;
  const model = config.resolveModel(config.modelAlias);
  const fingerprint = inputsFingerprint(variant, model.providerModel, scrubber);
  const inputVersions = variant.inputs.map((m) => ({ source: m.source, sessionId: m.sessionId,
    summaryVersion: m.summaryVersion!, summarySha256: m.summarySha256! }));

  // The captured fence: taken before any wait and carried, as memberState, into the write, where the database
  // re-verifies it atomically against erasure, revocation, summary drift and the snapshot.
  const capturedRead = await store.fence(orgId, workspaceId, variant.groupId, variant.audience);
  if (!fenceMatchesInputs(capturedRead, variant)) return "stale";
  const memberState: MemberState[] = capturedRead.members.map((m) => ({ source: m.source, sessionId: m.sessionId,
    viewers: m.viewers, summaryVersion: m.summaryVersion, summarySha256: m.summarySha256 }));
  const base = { groupId: variant.groupId, memberState, controlGeneration: capturedRead.controlGeneration,
    audienceHash: variant.audienceHash, audience: variant.audience,
    inputVersions, inputsFingerprint: fingerprint };
  // A write the database refuses (stale fence, erase or revoke in flight) publishes nothing; spend stays as settled.
  const write = async (label: LabelWrite, ok: VariantOutcome): Promise<VariantOutcome> =>
    (await store.write(orgId, workspaceId, label)) ? ok : "stale";

  if (variant.inputs.length === 0) return write({ ...base, outcome: "inputs_unavailable" }, "unavailable");
  const newest = variant.inputs.reduce((max, m) => Math.max(max, Date.parse(m.summaryVersion!)), 0);
  if (deps.now().getTime() - newest < config.quietMs) return "throttled";

  const requestId = (deps.requestId ?? (() => `wgl_${crypto.randomUUID()}`))();
  const fenceCtx = { orgId, workspaceId, variant, modelAlias: model.alias, requestId, inputsFingerprint: fingerprint };
  const captured = fenceFrom(capturedRead, fenceCtx);
  if (!captured.controls.workGroups || !captured.controls.workGroupLabels) return "stale";

  const members: LabelMemberInput[] = variant.inputs.map((m) => ({ source: m.source, sessionId: m.sessionId, role: m.role,
    summary: capSummary(m.shortSummary!) }));
  const request = buildLabelRequest({ fence: captured, members, providerModel: model.providerModel });
  const inputTokens = Math.min(LABEL_MAX_INPUT_TOKENS, Buffer.byteLength(JSON.stringify(request.body)));
  if (inputTokens >= LABEL_MAX_INPUT_TOKENS) return write({ ...base, outcome: "inputs_unavailable" }, "unavailable");
  const worst = { calls: 1, inputTokens, outputTokens: LABEL_WORST_OUTPUT_TOKENS,
    currencyMicros: worstCurrencyMicros(model, inputTokens, LABEL_WORST_OUTPUT_TOKENS) };

  let sent = false;
  let reserved = false;
  const result = await submitLabelRequest({
    captured,
    body: request.body,
    // The admission wait: the atomic reservation (and any batching or throttle it implies). Anything other than a
    // reservation ends the attempt before the recheck, so nothing can be sent without a charged reservation.
    waitForAdmission: async () => {
      const outcome = await store.reserve(orgId, workspaceId, {
        requestId, groupId: variant.groupId, audienceHash: variant.audienceHash, inputsFingerprint: fingerprint,
        modelAlias: model.alias, worst, ceilings: config.ceilings,
        variant: { minIntervalSeconds: config.minIntervalSeconds, dailyMax: config.variantDailyMax },
      });
      if (outcome !== "reserved") throw new AdmissionRefused(outcome);
      reserved = true;
    },
    readFence: async () => fenceFrom(await store.fence(orgId, workspaceId, variant.groupId, variant.audience), fenceCtx),
    send: async (body) => {
      sent = true;
      return deps.transport.send(body, { idempotencyKey: requestId, timeoutMs: config.requestTimeoutMs });
    },
  }).catch(async (error: unknown) => {
    if (error instanceof AdmissionRefused) return error;
    if (sent) return { sent: true as const, response: { kind: "unknown" as const, providerRef: null } };
    // The fence re-read failed after the reservation: provably unsent, so the reservation is released.
    if (reserved) await store.settle(orgId, workspaceId, requestId, "released", null, "presend_stale");
    throw error;
  });
  if (result instanceof AdmissionRefused) {
    if (result.outcome === "budget") return write({ ...base, outcome: "budget" }, "budget");
    return result.outcome === "current" ? "current" : "throttled";
  }
  if (!result.sent) {
    await store.settle(orgId, workspaceId, requestId, "released", null, "presend_stale");
    return "stale";
  }
  const response = result.response;
  const providerRef = response.providerRef ? { providerRef: response.providerRef } : {};
  if (response.kind !== "ok") {
    // Only a provider-authoritative pre-acceptance refusal releases; every other post-send outcome stays charged.
    if (response.kind === "not_processed") await store.settle(orgId, workspaceId, requestId, "released", response.providerRef ? providerRef : null, "model_failed");
    else await store.settle(orgId, workspaceId, requestId, "unknown", response.providerRef ? providerRef : null, "unknown");
    return write({ ...base, outcome: "model_failed", requestId }, "failed");
  }
  const usage = {
    inputTokens: response.usage.inputTokens,
    outputTokens: response.usage.outputTokens,
    currencyMicros: worstCurrencyMicros(model, response.usage.inputTokens, response.usage.outputTokens),
    ...providerRef,
  };
  const validated = validateLabelOutput(response.outputText, request, fingerprint);
  const scrubbed = validated.ok ? safeScrub(scrubber, validated.title, validated.summary) : null;
  if (!validated.ok || !scrubbed) {
    await store.settle(orgId, workspaceId, requestId, "settled", usage, "unsafe_output");
    return write({ ...base, outcome: "unsafe_output", requestId }, "refused");
  }
  await store.settle(orgId, workspaceId, requestId, "settled", usage, "labelled");
  return write({
    ...base, outcome: "labelled", requestId, title: scrubbed.title, summary: scrubbed.summary,
    model: model.providerModel, promptVersion: LABEL_PROMPT_VERSION, schemaVersion: LABEL_OUTPUT_SCHEMA_VERSION,
    scrubRuleset: scrubber.ruleset, scrubVersion: scrubber.version,
  }, "labelled");
}

/**
 * Interrupted and unknown requests. A reservation left "reserved" past twice the request bound plus a minute (the
 * process died between reserve and settle) becomes unknown. Unknowns stay charged and counted; only a transport's
 * authoritative readback of a completed request settles one with its real usage. Nothing releases an unknown.
 */
export async function reconcileWorkspace(deps: LabellerDeps, workspace: ProducerWorkspace): Promise<{ interrupted: number; settled: number }> {
  const { orgId, workspaceId } = workspace;
  const interrupted = await deps.store.reconcile(orgId, workspaceId, Math.ceil((deps.config.requestTimeoutMs * 2) / 1_000) + 60);
  let settled = 0;
  if (!deps.transport.readback) return { interrupted, settled };
  for (const unknown of await deps.store.unknowns(orgId, workspaceId, 100)) {
    const readback = await deps.transport.readback({ requestId: unknown.requestId, providerRef: unknown.providerRef });
    if (readback.kind !== "completed") continue;
    let model: ReturnType<LabellerConfig["resolveModel"]>;
    try { model = deps.config.resolveModel(unknown.modelAlias); } catch { continue; }
    if (await deps.store.settle(orgId, workspaceId, unknown.requestId, "settled", {
      inputTokens: readback.usage.inputTokens, outputTokens: readback.usage.outputTokens,
      currencyMicros: worstCurrencyMicros(model, readback.usage.inputTokens, readback.usage.outputTokens),
    }, "unknown")) settled++;
  }
  return { interrupted, settled };
}

class AdmissionRefused extends Error {
  constructor(readonly outcome: "budget" | "throttled" | "duplicate" | "current") { super(`label admission: ${outcome}`); }
}

/** The existing scrubber must leave both strings unchanged; any change (or failure) discards the output. */
function safeScrub(scrubber: Scrubber, title: string, summary: string): { title: string; summary: string } | null {
  try {
    if (scrubber.scrub(title) !== title || scrubber.scrub(summary) !== summary) return null;
  } catch {
    return null;
  }
  return codePoints(title) <= 80 && codePoints(summary) <= 600 ? { title, summary } : null;
}

/** One bounded workspace page per tick; `next` resumes the following tick, null starts a new cycle. */
export async function labelWorkspacesPage(deps: LabellerDeps, after: ProducerWorkspace | null):
    Promise<{ stats: LabellerStats; next: ProducerWorkspace | null }> {
  const stats = emptyStats();
  const candidates = await deps.store.workspaces(deps.config.workspaces, after, LABELLER_MAX_WORKSPACES + 1);
  const hasMore = candidates.length > LABELLER_MAX_WORKSPACES;
  const workspaces = candidates.slice(0, LABELLER_MAX_WORKSPACES);
  for (const workspace of workspaces) {
    stats.workspaces++;
    try {
      const controls = await deps.store.controls(workspace.orgId, workspace.workspaceId);
      if (controls.get("work_groups") !== true || controls.get("work_group_labels") !== true) { stats.controlledOff++; continue; }
      await reconcileWorkspace(deps, workspace);
      const rows = await deps.store.inputs(workspace.orgId, workspace.workspaceId, LABELLER_MAX_INPUT_ROWS + 1);
      if (rows.length > LABELLER_MAX_INPUT_ROWS) { stats.errors++; continue; }
      for (const row of rows)
        if (row.groupId.length === 0) throw new Error("work_group_labels_row_invalid");
      for (const variant of variantsFor(rows)) {
        stats.variants++;
        stats[await labelVariant(deps, workspace, variant)]++;
      }
    } catch (error) {
      stats.errors++;
      log.warn("work group labeller workspace failed", { org_id: workspace.orgId, workspace_id: workspace.workspaceId, ...errorFields(error) });
    }
  }
  return { stats, next: hasMore ? workspaces.at(-1)! : null };
}

/** A runWorker side tick with interval state local to one process. */
export function labellerTick(make: (db: any) => Omit<LabellerDeps, "store"> & { store: LabellerStore }, intervalMs: number) {
  let last = Number.NEGATIVE_INFINITY;
  let deps: LabellerDeps | undefined;
  let after: ProducerWorkspace | null = null;
  return async (db: unknown, now: Date) => {
    if (now.getTime() - last < intervalMs) return;
    last = now.getTime();
    deps ??= make(db);
    const page = await labelWorkspacesPage(deps, after);
    after = page.next;
    log.info(`work group labeller: ${Object.entries(page.stats).map(([k, v]) => `${k}=${v}`).join(" ")}`, {
      count: page.stats.labelled, page_has_more: page.next !== null,
    });
  };
}
