/**
 * C6 session-summary measurement. MEASUREMENT ONLY: nothing here changes a cap, the model,
 * the queue or any write; nothing is exported to a sink. A recorder is opt-in (BriefDeps
 * `measure`); no production entry wires one, so production behaviour is unchanged.
 *
 * Observation points (worker.ts briefSession, the only hooks):
 *   - wakeup:  each claimed wakeup, deduplicated by (tenant key, wakeup row lifetime, generation):
 *              a re-claim of the same armed generation (throttle, retry, lapsed lease) is one
 *              wakeup. A later armWakeup after the row is deleted restarts the generation at 1,
 *              so a new lifetime starts ONLY on wakeupEnded(deleted: true): finishWakeup's
 *              acknowledged delete of exactly that row, lease and generation. A release (rearm),
 *              zero rows, or a thrown or swallowed cleanup never starts one. Its
 *              origin is live/backfill ONLY from a QualifiedWakeupOrigin; no server code
 *              produces one today (the wakeup `admission` column, evidence_at, the
 *              manifest's created_at and session.started_at prove nothing), so every
 *              production wakeup is `unknown`.
 *   - demand:  a ready (eligible) input: DISTINCT ELIGIBLE DEMAND, keyed in-process by
 *              tenant key + incarnation (null when unproven, as today) + the validated
 *              source-revision map the input was built from. Never re-read later.
 *   - attempt: admit() admitted: one COUNTED MODEL ATTEMPT per claim (lease id), separate
 *              from demand; `demand_admitted` counts distinct demand with an attempt.
 *   - denial:  admit() refused: distinct per (demand, reason); duplicate wakeups for the same
 *              demand never add a denial.
 *   - write:   the recordBrief transaction outcome: committed, refused (stale: rolled back,
 *              nothing written), rolled_back (threw before COMMIT was sent) or unknown (threw
 *              after COMMIT was sent: it may have applied). Only a COMMITTED ready/reused write
 *              is a generation milestone; unknown, attempt start and generatedAt never are.
 *   - result:  the wakeup's BriefResult, once per claim.
 *
 * Creation-relative SLOs (clock T0 = genuine native session creation of the same incarnation):
 *   upload < 30 s, first readable < 30 s, authorized revision-matching summary < 60 s, each its
 *   own measurement. The summary has two: summary_revision (per observed revision) and
 *   first_summary (session level: the first matching summary of any revision; a MISS needs
 *   every revision ruled out, see firstSummary). T0 comes ONLY from a QualifiedNativeCreation, a typed opt-in input that no
 *   server code produces today; enqueue, eligibility, evidence_at, generatedAt, created_at and
 *   started_at are never a clock start. So today every creation-relative verdict is `unknown`.
 *   Read evidence counts only when the SAME authorized read decision supplies a
 *   QualifiedReadBinding (the returned summary's incarnation and revision, and the requested
 *   revision); the summary DTO carries neither today, so production yields unknown there too.
 *   Generation milestones and read evidence stay separate observations; neither is joined to
 *   the other, and a read is never joined to a later lookup.
 *
 * Polled verdicts, for comparable authorized observations of the same incarnation (and, for
 * summary_revision, the same revision):
 *   lower = START of the last qualifying negative request (one that started before the first
 *           positive completed); upper = COMPLETION of the first matching positive response;
 *   PASS iff upper - T0 < deadline (strict); MISS iff lower - T0 >= deadline; else UNKNOWN.
 *   An exactly timed milestone (upload) is its own lower and upper bound: exactly at the
 *   deadline is a MISS. A positive completing exactly at the deadline with its lower bound
 *   below it is UNKNOWN. Auth errors, stale-revision responses, unbound reads and missing
 *   samples are never negatives. Every UNKNOWN keeps its reason as an explicit bucket
 *   (unsampled, ambiguous, no_creation_evidence, ...); nothing is folded into pass or miss.
 *
 * Privacy: tenant keys, incarnations, revisions and claim ids are opaque strings used only
 * in-process for joins and deduplication. The snapshot is closed-vocabulary labels and clamped
 * counts: no tenant, workspace, session, user, path, revision or text. Memory is bounded
 * (maxKeys, maxSubjects, MAX_PROBES); an observation over a bound is counted `untracked`.
 *
 * Runtime-neutral (no Node imports), like src/shared/analytics.ts whose count clamp it mirrors.
 */
import type { SessionDirectoryKey } from "../hoopdb/session-directory-summary.ts";
import type { BriefResult } from "./worker.ts";

export const SUMMARY_MEASUREMENT_VERSION = 1;

export type WakeupOrigin = "live" | "backfill" | "unknown";
export const WAKEUP_ORIGINS = ["live", "backfill", "unknown"] as const satisfies readonly WakeupOrigin[];

export type DenialReason = "capped" | "budget" | "global";
export const DENIAL_REASONS = ["capped", "budget", "global"] as const satisfies readonly DenialReason[];

/**
 * committed: COMMIT acknowledged. refused: recordBrief rolled back on purpose (stale) and said so.
 * rolled_back: it threw before COMMIT was sent (nothing can have committed). unknown: it threw after
 * COMMIT was sent, so the commit may have applied with only its acknowledgement lost.
 */
export type WriteOutcome = "committed" | "refused" | "rolled_back" | "unknown";
export const WRITE_OUTCOMES = ["committed", "refused", "rolled_back", "unknown"] as const satisfies readonly WriteOutcome[];

/** recordBrief's outcome statuses (store.ts BriefOutcome). */
export type WriteStatus = "ready" | "reused" | "failed" | "rate_limited" | "ineligible" | "empty" | "quarantined";
const WRITE_STATUSES: ReadonlySet<string> = new Set<WriteStatus>(["ready", "reused", "failed", "rate_limited", "ineligible", "empty", "quarantined"]);

export type MeasuredResult = BriefResult | "threw";
const RESULT_LIST = ["generated", "reused", "throttled", "rate_limited", "quarantined", "empty", "ineligible",
  "retrying", "failed", "gone", "stale", "deferred", "threw"] as const;
// Exhaustive both ways: a new BriefResult must be added here (a type error otherwise).
type ResultListMember = (typeof RESULT_LIST)[number];
const _resultsCoverBriefResult: [MeasuredResult] extends [ResultListMember] ? ([ResultListMember] extends [MeasuredResult] ? true : never) : never = true;
void _resultsCoverBriefResult;
export const MEASURED_RESULTS: readonly MeasuredResult[] = RESULT_LIST;

/**
 * summary_revision: one verdict per (incarnation, observed revision), judged only on that
 * revision's probes. first_summary: one session-level verdict per incarnation for its FIRST
 * matching summary of any revision; a revision-level miss never implies a first-summary miss.
 */
export type Deadline = "upload" | "first_readable" | "summary_revision" | "first_summary";
export const DEADLINES = ["upload", "first_readable", "summary_revision", "first_summary"] as const satisfies readonly Deadline[];
/** Strict thresholds from genuine native creation: PASS needs elapsed < this. */
export const DEADLINE_MS: Readonly<Record<Deadline, number>> = { upload: 30_000, first_readable: 30_000, summary_revision: 60_000, first_summary: 60_000 };

export type Verdict = "pass" | "miss" | "unknown";
export const VERDICTS = ["pass", "miss", "unknown"] as const satisfies readonly Verdict[];

export type UnknownReason =
  /** The subject's incarnation is not proven (every production subject today). */
  | "incarnation_unproven"
  /** No QualifiedNativeCreation for this incarnation. */
  | "no_creation_evidence"
  /** Two different creation times for one incarnation: never pick one. */
  | "creation_conflict"
  /** A positive or milestone before T0: the clocks disagree. */
  | "clock_inconsistent"
  /** Only authorized reads without a binding to an incarnation and revision. */
  | "read_unbound"
  /** Only reads whose returned summary did not match the requested revision. */
  | "revision_mismatch"
  /** Creation is known but no usable observation exists (missing or delayed samples). */
  | "unsampled"
  /** Observations exist but bound neither a pass nor a miss (sparse sampling, equality). */
  | "ambiguous";
export const UNKNOWN_REASONS = ["incarnation_unproven", "no_creation_evidence", "creation_conflict", "clock_inconsistent",
  "read_unbound", "revision_mismatch", "unsampled", "ambiguous"] as const satisfies readonly UnknownReason[];

export type ExcludedReason =
  /** Not an authorized read decision, or an auth error response. */
  | "unauthorized"
  /** No response (timeout, transport failure): a missing sample, never a negative. */
  | "no_response"
  /** An authorized read without a QualifiedReadBinding / QualifiedIncarnation. */
  | "unbound"
  /** The returned summary's revision differs from the requested one. */
  | "stale_revision"
  /** Evidence that is not a typed, qualified input (e.g. derived from created_at). */
  | "unqualified_evidence"
  /** Malformed key, revision map or timestamps. */
  | "invalid";
export const EXCLUDED_REASONS = ["unauthorized", "no_response", "unbound", "stale_revision", "unqualified_evidence", "invalid"] as const satisfies readonly ExcludedReason[];

export type IntervalBucket = "lt_1s" | "lt_5s" | "lt_15s" | "lt_30s" | "lt_60s" | "ge_60s";
export const INTERVAL_BUCKETS = ["lt_1s", "lt_5s", "lt_15s", "lt_30s", "lt_60s", "ge_60s"] as const satisfies readonly IntervalBucket[];

export function intervalBucket(ms: number): IntervalBucket {
  if (ms < 1_000) return "lt_1s";
  if (ms < 5_000) return "lt_5s";
  if (ms < 15_000) return "lt_15s";
  if (ms < 30_000) return "lt_30s";
  if (ms < 60_000) return "lt_60s";
  return "ge_60s";
}

/** A source-revision map (machine id -> pointer revision), as BriefInput.sourceRevisions. */
export type SourceRevisions = Readonly<Record<string, number>>;

/**
 * Typed, opt-in evidence. No current server code constructs any of these; they are never
 * derived from an existing field. Each binds to one native incarnation (an opaque id).
 */
export interface QualifiedNativeCreation {
  readonly qualified: "native_creation";
  readonly incarnation: string;
  /** Authenticated genuine native creation time (epoch ms): the SLO clock T0. */
  readonly createdAtMs: number;
}
export interface QualifiedWakeupOrigin {
  readonly qualified: "wakeup_origin";
  readonly incarnation: string;
  readonly origin: "live" | "backfill";
}
export interface QualifiedIncarnation {
  readonly qualified: "incarnation";
  readonly incarnation: string;
}
/** Supplied by the SAME authorized read decision that returned the summary. */
export interface QualifiedReadBinding {
  readonly qualified: "read_binding";
  readonly incarnation: string;
  /** The revision the returned summary was built from. */
  readonly returnedRevision: SourceRevisions;
  /** The revision the read decision verified as the session's current one. */
  readonly requestedRevision: SourceRevisions;
  /**
   * The read decision attests that `requestedRevision` is the only revision this incarnation has
   * had since creation. Needed (on a late negative) to prove a session-level first-summary miss.
   */
  readonly soleRevisionSinceCreation?: true;
}

/** One request/response observation. */
export interface Probe {
  /** True only for an authorized read decision. */
  readonly authorized: boolean;
  /** positive: the thing was there; negative: authorized and not there; the rest are never negatives. */
  readonly outcome: "positive" | "negative" | "auth_error" | "no_response";
  readonly startedAtMs: number;
  readonly completedAtMs: number;
}

/** The worker's observation port (worker.ts). Implementations must never throw into the worker. */
export interface SummaryMeasurementPort {
  wakeup(key: SessionDirectoryKey, generation: string, origin?: QualifiedWakeupOrigin): void;
  demand(key: SessionDirectoryKey, revision: SourceRevisions, incarnation?: QualifiedIncarnation): void;
  attempt(key: SessionDirectoryKey, revision: SourceRevisions, claimId: string, incarnation?: QualifiedIncarnation): void;
  denial(key: SessionDirectoryKey, revision: SourceRevisions, reason: DenialReason, incarnation?: QualifiedIncarnation): void;
  write(key: SessionDirectoryKey, revision: SourceRevisions, status: WriteStatus, outcome: WriteOutcome, incarnation?: QualifiedIncarnation): void;
  result(key: SessionDirectoryKey, claimId: string, result: MeasuredResult): void;
  /** finishWakeup resolved: `deleted` true only for its acknowledged delete of this row/lease/generation. */
  wakeupEnded(key: SessionDirectoryKey, claimId: string, deleted: boolean): void;
}

type Counts<K extends string> = Record<K, number>;
const DUPLICATE_KINDS = ["wakeup", "demand", "attempt", "denial", "generation", "result"] as const;
type DuplicateKind = (typeof DUPLICATE_KINDS)[number];

/** The exported aggregate: closed labels and clamped counts only. */
export interface SummaryMeasurementSnapshot {
  version: typeof SUMMARY_MEASUREMENT_VERSION;
  wakeups: Counts<WakeupOrigin>;
  eligible_demand: number;
  demand_admitted: number;
  model_attempts: number;
  denials: Counts<DenialReason>;
  writes: Counts<WriteOutcome>;
  generation_milestones: Counts<"generated" | "reused">;
  results: Counts<MeasuredResult>;
  duplicates_suppressed: Counts<DuplicateKind>;
  deadlines: Record<Deadline, Counts<Verdict>>;
  unknown_reasons: Record<Deadline, Counts<UnknownReason>>;
  intervals: Record<"first_readable" | "summary_revision", Counts<IntervalBucket>>;
  excluded: Counts<ExcludedReason>;
  untracked: number;
}

const MAX_COUNT = 1_000_000;
/** Usable probes kept per subject and deadline; past it the subject's verdict is ambiguous. */
export const MAX_PROBES = 256;
const MAX_REVISION_MACHINES = 64;
const ID_MAX = 512;

const clamp = (n: number) => Math.min(Math.max(0, Math.floor(n)), MAX_COUNT);
const zero = <K extends string>(keys: readonly K[]): Counts<K> => Object.fromEntries(keys.map((k) => [k, 0])) as Counts<K>;
const id = (v: unknown): v is string => typeof v === "string" && v.length > 0 && v.length <= ID_MAX;
const time = (v: unknown): v is number => typeof v === "number" && Number.isFinite(v) && v >= 0;

/** The opaque in-process tenant key (JSON of the four parts: no separator collisions), or null. */
export function tenantKey(key: SessionDirectoryKey): string | null {
  const parts = [key?.orgId, key?.workspaceId, key?.harness, key?.sessionId];
  return parts.every(id) ? JSON.stringify(parts) : null;
}

/** The opaque in-process revision token (machine ids sorted), or null when malformed. */
export function revisionToken(revision: SourceRevisions): string | null {
  if (revision === null || typeof revision !== "object" || Array.isArray(revision)) return null;
  const entries = Object.entries(revision);
  if (!entries.length || entries.length > MAX_REVISION_MACHINES) return null;
  if (!entries.every(([m, r]) => id(m) && Number.isSafeInteger(r) && r >= 0)) return null;
  return JSON.stringify(entries.sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)));
}

const qualifiedIncarnation = (e: QualifiedIncarnation | undefined): string | null | undefined =>
  e === undefined ? null : e?.qualified === "incarnation" && id(e.incarnation) ? e.incarnation : undefined;

interface StoredProbe { positive: boolean; startedAtMs: number; completedAtMs: number; revision: string | null; soleRevision: boolean }
type ProbeKind = "first_readable" | "summary";
interface Unit { verdict: Verdict; reason?: UnknownReason; intervalMs?: number }

interface Subject {
  tenant: string;
  incarnation: string | null;
  creations: Set<number>;
  uploadAtMs: number | null;
  probes: { first_readable: StoredProbe[]; summary: StoredProbe[] };
  overflow: { first_readable: boolean; summary: boolean };
  staleSummary: boolean;
}

export interface SummaryMeasurementOptions {
  /** Distinct dedup keys kept in memory (all categories together). */
  maxKeys?: number;
  /** Subjects (tenant key + incarnation) kept in memory. */
  maxSubjects?: number;
}

/** The in-process recorder. Every method is total: bad input is counted, never thrown. */
export class SummaryMeasurement implements SummaryMeasurementPort {
  private readonly maxKeys: number;
  private readonly maxSubjects: number;
  private readonly seen = new Set<string>();
  private readonly subjects = new Map<string, Subject>();
  /** Per tenant key: acknowledged deletes of its wakeup row (a new row restarts the generation). */
  private readonly wakeupLifetimes = new Map<string, number>();
  /** Tenant keys with authorized but unbound reads, per probe deadline. */
  private readonly unboundReads = { first_readable: new Set<string>(), summary: new Set<string>() };
  private readonly c = {
    wakeups: zero(WAKEUP_ORIGINS),
    eligible_demand: 0,
    demand_admitted: 0,
    model_attempts: 0,
    denials: zero(DENIAL_REASONS),
    writes: zero(WRITE_OUTCOMES),
    generation_milestones: zero(["generated", "reused"] as const),
    results: zero(RESULT_LIST),
    duplicates_suppressed: zero(DUPLICATE_KINDS),
    excluded: zero(EXCLUDED_REASONS),
    untracked: 0,
  };

  constructor(options: SummaryMeasurementOptions = {}) {
    this.maxKeys = options.maxKeys ?? 100_000;
    this.maxSubjects = options.maxSubjects ?? 10_000;
  }

  /** True when `parts` is new; false for a duplicate or when over maxKeys (then untracked). */
  private first(category: string, parts: unknown[], duplicate?: DuplicateKind): boolean | "untracked" {
    const k = JSON.stringify([category, ...parts]);
    if (this.seen.has(k)) {
      if (duplicate) this.c.duplicates_suppressed[duplicate]++;
      return false;
    }
    if (this.seen.size >= this.maxKeys) {
      this.c.untracked++;
      return "untracked";
    }
    this.seen.add(k);
    return true;
  }

  private subject(tenant: string, incarnation: string | null): Subject | null {
    const k = JSON.stringify([tenant, incarnation]);
    let s = this.subjects.get(k);
    if (s) return s;
    if (this.subjects.size >= this.maxSubjects) {
      this.c.untracked++;
      return null;
    }
    s = { tenant, incarnation, creations: new Set(), uploadAtMs: null, probes: { first_readable: [], summary: [] },
      overflow: { first_readable: false, summary: false }, staleSummary: false };
    this.subjects.set(k, s);
    return s;
  }

  private invalid(): void {
    this.c.excluded.invalid++;
  }

  /** Tenant, incarnation (null = unproven) and revision token, or null after counting why. */
  private demandKey(key: SessionDirectoryKey, revision: SourceRevisions, incarnation?: QualifiedIncarnation) {
    const tenant = tenantKey(key);
    const rev = revisionToken(revision);
    const inc = qualifiedIncarnation(incarnation);
    if (inc === undefined) {
      this.c.excluded.unqualified_evidence++;
      return null;
    }
    if (!tenant || !rev) {
      this.invalid();
      return null;
    }
    return { tenant, inc, rev };
  }

  wakeup(key: SessionDirectoryKey, generation: string, origin?: QualifiedWakeupOrigin): void {
    const tenant = tenantKey(key);
    if (!tenant || !id(generation)) return this.invalid();
    let trusted: WakeupOrigin = "unknown";
    let inc: string | null = null;
    if (origin !== undefined) {
      if (origin?.qualified === "wakeup_origin" && id(origin.incarnation) && (origin.origin === "live" || origin.origin === "backfill")) {
        trusted = origin.origin;
        inc = origin.incarnation;
      } else this.c.excluded.unqualified_evidence++;
    }
    if (this.first("wakeup", [tenant, this.wakeupLifetimes.get(tenant) ?? 0, generation], "wakeup") !== true) return;
    this.c.wakeups[trusted]++;
    this.subject(tenant, inc);
  }

  demand(key: SessionDirectoryKey, revision: SourceRevisions, incarnation?: QualifiedIncarnation): void {
    const d = this.demandKey(key, revision, incarnation);
    if (!d) return;
    if (this.first("demand", [d.tenant, d.inc, d.rev], "demand") !== true) return;
    this.c.eligible_demand++;
    this.subject(d.tenant, d.inc);
  }

  attempt(key: SessionDirectoryKey, revision: SourceRevisions, claimId: string, incarnation?: QualifiedIncarnation): void {
    const d = this.demandKey(key, revision, incarnation);
    if (!d) return;
    if (!id(claimId)) return this.invalid();
    if (this.first("attempt", [d.tenant, claimId], "attempt") !== true) return;
    this.c.model_attempts++;
    if (this.first("demand_admitted", [d.tenant, d.inc, d.rev]) === true) this.c.demand_admitted++;
  }

  denial(key: SessionDirectoryKey, revision: SourceRevisions, reason: DenialReason, incarnation?: QualifiedIncarnation): void {
    const d = this.demandKey(key, revision, incarnation);
    if (!d) return;
    if (!(DENIAL_REASONS as readonly string[]).includes(reason)) return this.invalid();
    if (this.first("denial", [d.tenant, d.inc, d.rev, reason], "denial") !== true) return;
    this.c.denials[reason]++;
  }

  write(key: SessionDirectoryKey, revision: SourceRevisions, status: WriteStatus, outcome: WriteOutcome, incarnation?: QualifiedIncarnation): void {
    const d = this.demandKey(key, revision, incarnation);
    if (!d) return;
    if (!WRITE_STATUSES.has(status) || !(WRITE_OUTCOMES as readonly string[]).includes(outcome)) return this.invalid();
    this.c.writes[outcome]++;
    // The generation milestone: a COMMITTED ready or reused write only, once per demand.
    if (outcome !== "committed" || (status !== "ready" && status !== "reused")) return;
    if (this.first("generation", [d.tenant, d.inc, d.rev], "generation") !== true) return;
    this.c.generation_milestones[status === "ready" ? "generated" : "reused"]++;
  }

  result(key: SessionDirectoryKey, claimId: string, result: MeasuredResult): void {
    const tenant = tenantKey(key);
    if (!tenant || !id(claimId) || !(RESULT_LIST as readonly string[]).includes(result)) return this.invalid();
    if (this.first("result", [tenant, claimId], "result") !== true) return;
    this.c.results[result]++;
  }

  wakeupEnded(key: SessionDirectoryKey, claimId: string, deleted: boolean): void {
    const tenant = tenantKey(key);
    if (!tenant || !id(claimId) || typeof deleted !== "boolean") return this.invalid();
    // Released (rearmed meanwhile) or not proven: the row and its generation live on.
    if (deleted !== true) return;
    // One claim ends at most one lifetime, however often it is reported.
    if (this.first("wakeup_ended", [tenant, claimId]) !== true) return;
    if (this.wakeupLifetimes.has(tenant) || this.wakeupLifetimes.size < this.maxSubjects)
      this.wakeupLifetimes.set(tenant, (this.wakeupLifetimes.get(tenant) ?? 0) + 1);
    else this.c.untracked++;
  }

  /** The SLO clock T0. Only a QualifiedNativeCreation; anything else is counted and ignored. */
  creation(key: SessionDirectoryKey, evidence: QualifiedNativeCreation): void {
    const tenant = tenantKey(key);
    if (!tenant) return this.invalid();
    if (evidence?.qualified !== "native_creation" || !id(evidence.incarnation) || !time(evidence.createdAtMs)) {
      this.c.excluded.unqualified_evidence++;
      return;
    }
    const s = this.subject(tenant, evidence.incarnation);
    // Two distinct times already make the subject a conflict; more are not kept (bounded).
    if (s && s.creations.size < 2) s.creations.add(evidence.createdAtMs);
  }

  /** An exactly timed upload milestone (server-observed) of a proven incarnation. */
  upload(key: SessionDirectoryKey, atMs: number, incarnation: QualifiedIncarnation): void {
    const tenant = tenantKey(key);
    if (!tenant || !time(atMs)) return this.invalid();
    if (incarnation?.qualified !== "incarnation" || !id(incarnation.incarnation)) {
      this.c.excluded.unqualified_evidence++;
      return;
    }
    const s = this.subject(tenant, incarnation.incarnation);
    if (s) s.uploadAtMs = s.uploadAtMs === null ? atMs : Math.min(s.uploadAtMs, atMs);
  }

  /** Is the session readable (authorized read decision)? Counts only with a QualifiedIncarnation. */
  readable(key: SessionDirectoryKey, probe: Probe, incarnation?: QualifiedIncarnation): void {
    const tenant = this.probeTenant(key, probe);
    if (!tenant) return;
    if (incarnation === undefined) return this.unbound("first_readable", tenant);
    if (incarnation?.qualified !== "incarnation" || !id(incarnation.incarnation)) {
      this.c.excluded.unqualified_evidence++;
      return;
    }
    const s = this.subject(tenant, incarnation.incarnation);
    if (s) this.keep(s, "first_readable", { positive: probe.outcome === "positive", startedAtMs: probe.startedAtMs, completedAtMs: probe.completedAtMs, revision: null, soleRevision: false });
  }

  /**
   * An authorized summary read. Counts only with a QualifiedReadBinding from the same read
   * decision; a returned revision other than the requested one is stale and never a negative.
   */
  summaryRead(key: SessionDirectoryKey, probe: Probe, binding?: QualifiedReadBinding): void {
    const tenant = this.probeTenant(key, probe);
    if (!tenant) return;
    if (binding === undefined) return this.unbound("summary", tenant);
    if (binding?.qualified !== "read_binding" || !id(binding.incarnation)) {
      this.c.excluded.unqualified_evidence++;
      return;
    }
    const requested = revisionToken(binding.requestedRevision);
    // A negative returns no summary: its returned revision is the requested one by definition.
    const returned = probe.outcome === "negative" ? requested : revisionToken(binding.returnedRevision);
    if (!requested || !returned) return this.invalid();
    const s = this.subject(tenant, binding.incarnation);
    if (!s) return;
    if (returned !== requested) {
      this.c.excluded.stale_revision++;
      s.staleSummary = true;
      return;
    }
    this.keep(s, "summary", { positive: probe.outcome === "positive", startedAtMs: probe.startedAtMs, completedAtMs: probe.completedAtMs, revision: requested,
      soleRevision: binding.soleRevisionSinceCreation === true });
  }

  /** The tenant of a usable authorized positive/negative probe, or null after counting why. */
  private probeTenant(key: SessionDirectoryKey, probe: Probe): string | null {
    const tenant = tenantKey(key);
    if (!tenant || !probe || !time(probe.startedAtMs) || !time(probe.completedAtMs) || probe.completedAtMs < probe.startedAtMs) {
      this.invalid();
      return null;
    }
    if (probe.authorized !== true || probe.outcome === "auth_error") {
      this.c.excluded.unauthorized++;
      return null;
    }
    if (probe.outcome === "no_response") {
      this.c.excluded.no_response++;
      return null;
    }
    if (probe.outcome !== "positive" && probe.outcome !== "negative") {
      this.invalid();
      return null;
    }
    return tenant;
  }

  private unbound(deadline: ProbeKind, tenant: string): void {
    this.c.excluded.unbound++;
    const seen = this.unboundReads[deadline];
    if (!seen.has(tenant)) {
      if (seen.size >= this.maxSubjects) {
        this.c.untracked++;
        return;
      }
      seen.add(tenant);
    }
    this.subject(tenant, null);
  }

  private keep(s: Subject, deadline: ProbeKind, p: StoredProbe): void {
    if (s.probes[deadline].length >= MAX_PROBES) {
      s.overflow[deadline] = true;
      this.c.untracked++;
      return;
    }
    s.probes[deadline].push(p);
  }

  /** T0 of a subject, or why no creation-relative verdict can exist. */
  private clock(s: Subject): number | UnknownReason {
    if (s.incarnation === null) return "incarnation_unproven";
    if (!s.creations.size) return "no_creation_evidence";
    if (s.creations.size > 1) return "creation_conflict";
    return [...s.creations][0]!;
  }

  /** Why a subject has no usable probe of this kind. */
  private emptyReason(s: Subject, kind: ProbeKind): UnknownReason {
    if (kind === "summary" && s.staleSummary) return "revision_mismatch";
    if (this.unboundReads[kind].has(s.tenant)) return "read_unbound";
    return "unsampled";
  }

  /**
   * The verdict units of one subject for one deadline: one unit, except summary_revision, which
   * has one unit per observed revision (each judged only on that revision's probes).
   */
  private units(s: Subject, deadline: Deadline): Unit[] {
    const t0 = this.clock(s);
    const unknown = (reason: UnknownReason): Unit => ({ verdict: "unknown", reason });
    if (deadline === "upload") {
      if (typeof t0 === "string") return [unknown(t0)];
      if (s.uploadAtMs === null) return [unknown("unsampled")];
      if (s.uploadAtMs < t0) return [unknown("clock_inconsistent")];
      // An exactly timed milestone: its own lower and upper bound.
      return [{ verdict: s.uploadAtMs - t0 < DEADLINE_MS.upload ? "pass" : "miss" }];
    }
    const kind: ProbeKind = deadline === "first_readable" ? "first_readable" : "summary";
    // An overflowed probe list is not trusted for bounds or an interval.
    if (s.overflow[kind]) return [unknown(typeof t0 === "string" ? t0 : "ambiguous")];
    const probes = s.probes[kind];
    if (deadline === "first_summary") return [this.firstSummary(s, probes, t0)];
    const groups = new Map<string | null, StoredProbe[]>();
    for (const p of probes) groups.set(p.revision, [...(groups.get(p.revision) ?? []), p]);
    if (!groups.size) return [unknown(typeof t0 === "string" ? t0 : this.emptyReason(s, kind))];
    return [...groups.values()].map((group) => polled(group, t0, DEADLINE_MS[deadline]));
  }

  /**
   * Session level: the FIRST authorized matching summary of ANY revision of the incarnation.
   * PASS when any matching positive completed before the deadline (later revisions never undo
   * it). MISS only when every revision is ruled out: a qualifying negative started at or after
   * the deadline whose read decision attested that its revision is the only one since creation,
   * with no other revision (nor a stale read) observed for the incarnation, and no positive
   * completed before that negative started. Anything less is unknown.
   */
  private firstSummary(s: Subject, probes: readonly StoredProbe[], t0: number | UnknownReason): Unit {
    if (typeof t0 === "string") return { verdict: "unknown", reason: t0 };
    if (!probes.length) return { verdict: "unknown", reason: this.emptyReason(s, "summary") };
    let upper: number | undefined;
    for (const p of probes) if (p.positive && (upper === undefined || p.completedAtMs < upper)) upper = p.completedAtMs;
    const limit = DEADLINE_MS.first_summary;
    if (upper !== undefined && upper < t0) return { verdict: "unknown", reason: "clock_inconsistent" };
    if (upper !== undefined && upper - t0 < limit) return { verdict: "pass" };
    const revisions = new Set(probes.map((p) => p.revision));
    const ruledOut = revisions.size === 1 && !s.staleSummary && probes.some((p) =>
      !p.positive && p.soleRevision && p.startedAtMs - t0 >= limit && (upper === undefined || p.startedAtMs < upper));
    return ruledOut ? { verdict: "miss" } : { verdict: "unknown", reason: "ambiguous" };
  }

  snapshot(): SummaryMeasurementSnapshot {
    const deadlines = Object.fromEntries(DEADLINES.map((d) => [d, zero(VERDICTS)])) as Record<Deadline, Counts<Verdict>>;
    const reasons = Object.fromEntries(DEADLINES.map((d) => [d, zero(UNKNOWN_REASONS)])) as Record<Deadline, Counts<UnknownReason>>;
    const intervals = { first_readable: zero(INTERVAL_BUCKETS), summary_revision: zero(INTERVAL_BUCKETS) };
    for (const s of this.subjects.values()) {
      for (const d of DEADLINES) {
        for (const v of this.units(s, d)) {
          deadlines[d][v.verdict]++;
          if (v.reason) reasons[d][v.reason]++;
          if ((d === "first_readable" || d === "summary_revision") && v.intervalMs !== undefined) intervals[d][intervalBucket(v.intervalMs)]++;
        }
      }
    }
    const c = this.c;
    const map = <K extends string>(o: Counts<K>) => Object.fromEntries(Object.entries(o).map(([k, v]) => [k, clamp(v as number)])) as Counts<K>;
    return {
      version: SUMMARY_MEASUREMENT_VERSION,
      wakeups: map(c.wakeups),
      eligible_demand: clamp(c.eligible_demand),
      demand_admitted: clamp(c.demand_admitted),
      model_attempts: clamp(c.model_attempts),
      denials: map(c.denials),
      writes: map(c.writes),
      generation_milestones: map(c.generation_milestones),
      results: map(c.results),
      duplicates_suppressed: map(c.duplicates_suppressed),
      deadlines: Object.fromEntries(DEADLINES.map((d) => [d, map(deadlines[d])])) as Record<Deadline, Counts<Verdict>>,
      unknown_reasons: Object.fromEntries(DEADLINES.map((d) => [d, map(reasons[d])])) as Record<Deadline, Counts<UnknownReason>>,
      intervals: { first_readable: map(intervals.first_readable), summary_revision: map(intervals.summary_revision) },
      excluded: map(c.excluded),
      untracked: clamp(c.untracked),
    };
  }
}

/**
 * One polled verdict over comparable probes (one revision, or readability). Upper bound: the
 * COMPLETION of the first positive. Lower bound: the latest START of a negative that started
 * before that completion (every negative when there is no positive). PASS iff upper - T0 <
 * limit; MISS iff lower - T0 >= limit; else unknown (ambiguous). The interval needs no T0.
 */
function polled(probes: readonly StoredProbe[], t0: number | UnknownReason, limit: number): Unit {
  let upper: number | undefined;
  for (const p of probes) if (p.positive && (upper === undefined || p.completedAtMs < upper)) upper = p.completedAtMs;
  let lower: number | undefined;
  for (const p of probes) {
    if (p.positive || (upper !== undefined && p.startedAtMs >= upper)) continue;
    if (lower === undefined || p.startedAtMs > lower) lower = p.startedAtMs;
  }
  const interval = upper !== undefined && lower !== undefined ? { intervalMs: upper - lower } : {};
  if (typeof t0 === "string") return { verdict: "unknown", reason: t0, ...interval };
  if (upper !== undefined && upper < t0) return { verdict: "unknown", reason: "clock_inconsistent", ...interval };
  if (upper !== undefined && upper - t0 < limit) return { verdict: "pass", ...interval };
  if (lower !== undefined && lower - t0 >= limit) return { verdict: "miss", ...interval };
  return { verdict: "unknown", reason: "ambiguous", ...interval };
}

/** Runs one observation, swallowing anything a recorder throws: measurement never fails the worker. */
export function observe(port: SummaryMeasurementPort | undefined, run: (port: SummaryMeasurementPort) => void): void {
  if (!port) return;
  try {
    run(port);
  } catch {
    // Measurement only: the brief's outcome never depends on it.
  }
}
