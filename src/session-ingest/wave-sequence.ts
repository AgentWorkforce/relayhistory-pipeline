/**
 * WAVE 1, ONE ORG AT A TIME (Pipeline, layered-sessions-pipeline 3d02ce5dc0d9 / ce7f873b26d6). The reviewed wave is an
 * ORDERED sequence of exactly three org HASHES (authority-evidence.ts evidenceHash("org", id); never ids, which this
 * public repository must not carry), shipped EMPTY. Every invocation acts on exactly ONE org of it:
 *
 *   - the dispatch names the org (input wave_org, a hash, in the typed confirmation as `ORG <hash>`); the run's secret
 *     scope and the tool's --org must be exactly that one org. A mismatch, an extra or a repeated org, or an org outside
 *     the sequence refuses before any credential or side effect, never naming an org;
 *   - the org at position k > 0 may act only after the org at position k - 1 COMPLETED its whole 0005 chain: every
 *     execute of org k binds (`PREDECESSOR <run>`) a successful wave-complete-dry of org k - 1, whose receipt records
 *     every required step (WAVE_COMPLETION_STEPS) as a successful, complete, one-org run of that org, in order. A
 *     missing, partial or failed step holds org k.
 *
 * This module is pure: the parsing and checks the dispatch, the gate, the credential step and both CLIs share.
 */
import { createHash } from "node:crypto";

/** The wave's length: Pipeline's ordered three-org plan (the orgs themselves are never named here). */
export const WAVE_SEQUENCE_LENGTH = 3;
const ORG_HASH = /^h_[0-9a-f]{32}$/u;
const RUN_ID = /^[1-9][0-9]{0,19}$/u;
const SHA256_HEX = /^[0-9a-f]{64}$/u;

export class WaveSequenceRefusal extends Error {
  constructor(readonly code: string) { super(code); this.name = "WaveSequenceRefusal"; }
}
function refuse(code: string): never { throw new WaveSequenceRefusal(code); }

/** Well-formed: empty (held), or exactly WAVE_SEQUENCE_LENGTH distinct org hashes, in wave order. */
export const validWaveSequence = (l: readonly string[]) =>
  (l.length === 0 || l.length === WAVE_SEQUENCE_LENGTH) && l.every((h) => ORG_HASH.test(h)) && new Set(l).size === l.length;
/** The hold and marker sequences are the SAME orgs in the SAME order. */
export const sequencesAgree = (a: readonly string[], b: readonly string[]) =>
  validWaveSequence(a) && validWaveSequence(b) && a.length === b.length && a.every((h, i) => h === b[i]);
/** The sequence's id, pinned in every completion receipt (a completion under another sequence never binds). */
export const waveSequenceId = (seq: readonly string[]) =>
  "h_" + createHash("sha256").update(`wave-sequence/v1\n${seq.join("\n")}`).digest("hex").slice(0, 32);

/**
 * The org's position in an ACTIVE sequence, when the scope is exactly that one org; `code` otherwise (an inactive or
 * malformed sequence, a malformed wave_org, an org outside the sequence, an unset, empty, extra, repeated or
 * substituted scope). The code names no org.
 */
export function oneOrgPosition(seq: readonly string[], waveOrg: string | null, scopeOrgHashes: readonly string[] | null, code: string): number {
  if (!validWaveSequence(seq) || seq.length === 0) refuse(code);
  if (waveOrg === null || !ORG_HASH.test(waveOrg)) refuse(code);
  const k = seq.indexOf(waveOrg);
  if (k < 0) refuse(code);
  if (!scopeOrgHashes || scopeOrgHashes.length !== 1 || scopeOrgHashes[0] !== waveOrg) refuse(code);
  return k;
}

/**
 * Every step of an org's 0005 chain, in the order the gate checks their creation times. A completion binds each by
 * kind. `verify` is the final per-org verification after the drain (a reshard-dry, --verify per scope org).
 */
export const WAVE_COMPLETION_STEPS = [
  { kind: "install", mode: "hold-install-execute" },
  { kind: "full", mode: "backfill-execute" },
  { kind: "seal", mode: "hold-seal-execute" },
  { kind: "authority", mode: "authority-dry" },
  { kind: "catchup", mode: "backfill-catchup-execute" },
  { kind: "reshard", mode: "reshard-dry" },
  { kind: "marker", mode: "marker-execute" },
  { kind: "export", mode: "export-execute" },
  { kind: "drain", mode: "drain-execute" },
  { kind: "verify", mode: "reshard-dry" },
] as const;
export type WaveCompletionKind = (typeof WAVE_COMPLETION_STEPS)[number]["kind"];
/**
 * created_at order the gate enforces (a < b): the hold before FULL, FULL before the seal (062340: installed_at < FULL
 * start <= sealed_at), the seal and the authority-dry before the catch-up, then reshard, marker, export, drain, verify.
 */
export const WAVE_COMPLETION_ORDER: readonly (readonly [WaveCompletionKind, WaveCompletionKind])[] = [
  ["install", "full"], ["full", "seal"], ["seal", "catchup"], ["authority", "catchup"], ["catchup", "reshard"],
  ["reshard", "marker"], ["marker", "export"], ["export", "drain"], ["drain", "verify"],
];

/**
 * Input completion_runs: `kind=run` for every step, space separated, in WAVE_COMPLETION_STEPS order, each a distinct
 * run id. Anything else refuses `backlog_ops_completion_runs`.
 */
export function parseCompletionRuns(raw: string): Map<WaveCompletionKind, string> {
  const parts = raw.split(" ");
  if (parts.length !== WAVE_COMPLETION_STEPS.length) refuse("backlog_ops_completion_runs");
  const out = new Map<WaveCompletionKind, string>();
  parts.forEach((p, i) => {
    const want = WAVE_COMPLETION_STEPS[i]!.kind, m = /^([a-z]+)=([1-9][0-9]{0,19})$/u.exec(p);
    if (!m || m[1] !== want) refuse("backlog_ops_completion_runs");
    out.set(want, m[2]!);
  });
  if (new Set(out.values()).size !== out.size) refuse("backlog_ops_completion_runs");
  return out;
}
export const completionRunsInput = (m: ReadonlyMap<WaveCompletionKind, string>) => WAVE_COMPLETION_STEPS.map((s) => `${s.kind}=${m.get(s.kind)}`).join(" ");

/** What a bound step's receipt must show, as the credential step reads it (the gate already proved the run succeeded). */
/**
 * `predecessorRequired`: the step is an execute of an org past position 0 (backlog-ops.ts needsPredecessor), so it must
 * have bound a predecessor completion (the gate and that run's credential step checked which); otherwise none.
 */
export interface CompletionStepContext { sha: string; run: string; mode: string; scopeId: string; waveOrg: string; predecessorRequired: boolean }
/**
 * One step's receipt: this contract, mode, commit and run; exactly the one-org scope; dispatched for this wave org with
 * the predecessor this position requires; exit 0; and COMPLETE by its own mode's summary (stepComplete). A per-org
 * (per_org) receipt must be one org, ok, and its slice complete. Any other shape refuses `backlog_ops_completion_<kind>`.
 * The reshard-dry and authority-dry contents are checked by the caller with backlog-authority.ts's own validators.
 */
export function checkCompletionStep(kind: WaveCompletionKind, raw: string, c: CompletionStepContext): string {
  const bad = () => refuse(`backlog_ops_completion_${kind}`);
  let r: Record<string, any>;
  try { r = JSON.parse(raw); } catch { return bad(); }
  if (!r || typeof r !== "object" || r.contract !== "backlog-ops-receipt/v1" || r.mode !== c.mode || r.sha !== c.sha || r.run !== c.run ||
      r.scope !== c.scopeId || r.exitCode !== 0 || r.wave_org !== c.waveOrg ||
      (c.predecessorRequired ? typeof r.predecessor_run !== "string" || !RUN_ID.test(r.predecessor_run) : r.predecessor_run !== undefined)) bad();
  let s = r.summary;
  if (!isObj(s) || "refused" in s) bad();
  // A per-org wave receipt (backlog-wave.ts): exactly one org, completed; its slice is the step's own summary.
  if (s.kind === "wave") {
    if (s.org_count !== 1 || s.ok_count !== 1 || !Array.isArray(s.per_org) || s.per_org.length !== 1 || s.per_org[0]?.exit_code !== 0) bad();
    s = s.per_org[0].summary;
    if (!isObj(s) || "refused" in s) bad();
  }
  if (!stepComplete(c.mode, s)) bad();
  return createHash("sha256").update(raw).digest("hex");
}
const isObj = (v: unknown): v is Record<string, any> => typeof v === "object" && v !== null && !Array.isArray(v);
const zero = (v: unknown) => v === 0;
/**
 * Whether a step's summary shows it COMPLETE for its one org (an exit 0 alone is not enough: a drain stopped by its
 * object budget exits 0). hold executes: complete, one org, one done. FULL and catch-up: every section complete. The
 * marker: published (or adopted), exactly one, none incomplete or refused. The export: one org complete (or already),
 * none incomplete. The drain: stopped `complete`, no hold or write failure, no org without its fence authority.
 * reshard-dry and authority-dry: their caller's validators.
 */
export function stepComplete(mode: string, s: Record<string, any>): boolean {
  switch (mode) {
    case "hold-install-execute": case "hold-seal-execute":
      return s.complete === true && s.org_count === 1 && s.done_count === 1;
    case "backfill-execute": case "backfill-catchup-execute":
      return isObj(s.sections) && Object.keys(s.sections).length > 0 && Object.values(s.sections).every((v) => v === "complete");
    case "marker-execute":
      return s.status === "marker_wave_published" && isObj(s.counts) && s.counts.published + s.counts.adopted === 1 && zero(s.counts.incomplete) && zero(s.counts.refused);
    case "export-execute":
      return isObj(s.orgs) && zero(s.orgs.incomplete) && s.orgs.complete + s.orgs.already_complete === 1;
    case "drain-execute":
      return s.stopped === "complete" && zero(s.hold_failures) && zero(s.orgs_without_authority) && isObj(s.write_failures) && Object.values(s.write_failures).every(zero);
    case "reshard-dry": case "authority-dry":
      return s.mode === "dry_run";
    default:
      return false;
  }
}

/** The completion summary wave-complete-dry writes, and the predecessor every later execute binds. */
export interface WaveCompletionSummary {
  kind: "wave_completion"; sequence: string; position: number; org_hash: string; complete: true;
  steps: { kind: WaveCompletionKind; run: string; receipt_sha256: string }[];
}
export function completionSummary(seq: readonly string[], position: number, steps: { kind: WaveCompletionKind; run: string; receipt_sha256: string }[]): WaveCompletionSummary {
  return { kind: "wave_completion", sequence: waveSequenceId(seq), position, org_hash: seq[position]!, complete: true, steps };
}

/**
 * The predecessor an execute of the org at `position` (> 0) binds: a wave-complete-dry receipt (exit 0) whose summary
 * is the completion of the org at `position - 1` under THIS sequence, every step present once, in order. Refuses
 * `backlog_ops_predecessor_incomplete` otherwise (absent fields, another org or position, another sequence, a partial
 * or reordered step list).
 */
export function checkPredecessor(raw: string, seq: readonly string[], position: number, predecessorRun: string): void {
  const bad = () => refuse("backlog_ops_predecessor_incomplete");
  if (position < 1 || position >= seq.length) bad();
  let r: Record<string, any>;
  try { r = JSON.parse(raw); } catch { return bad(); }
  if (!r || r.contract !== "backlog-ops-receipt/v1" || r.mode !== "wave-complete-dry" || r.run !== predecessorRun || r.exitCode !== 0) bad();
  const s = r.summary;
  if (!s || s.kind !== "wave_completion" || s.complete !== true || s.sequence !== waveSequenceId(seq) || s.position !== position - 1 ||
      s.org_hash !== seq[position - 1] || r.wave_org !== seq[position - 1] || !Array.isArray(s.steps) || s.steps.length !== WAVE_COMPLETION_STEPS.length) bad();
  s.steps.forEach((st: any, i: number) => {
    if (!st || st.kind !== WAVE_COMPLETION_STEPS[i]!.kind || typeof st.run !== "string" || !RUN_ID.test(st.run) ||
        typeof st.receipt_sha256 !== "string" || !SHA256_HEX.test(st.receipt_sha256)) bad();
  });
}
