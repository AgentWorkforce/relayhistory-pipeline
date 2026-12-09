/**
 * The labeller's only database surface: the service_role definer functions of 20261208013000 plus the existing
 * controls and workspace readers. No table is read or written directly; every row is tenant-asserted on return.
 */
import type { SqlQuery } from "../session-read-api/liveness.ts";
import { sessionIntelControls } from "../shared/session-intel-controls.ts";
import type { ProducerWorkspace } from "../work-groups-producer/producer.ts";
import { WORKSPACES_SQL } from "../work-groups-producer/producer.ts";

export interface LabelInputRow {
  snapshotId: string;
  groupId: string;
  kind: "explicit" | "semantic";
  candidateFingerprint: string | null;
  memberOrder: number;
  source: string;
  sessionId: string;
  role: "owner" | "contributor" | "unknown";
  viewers: string[];
  shortSummary: string | null;
  summaryVersion: string | null;
  summarySha256: string | null;
  scrubRuleset: string | null;
  scrubVersion: number | null;
}

export interface FenceRead {
  controls: { workGroups: boolean; workGroupLabels: boolean };
  membership: { source: string; sessionId: string }[];
  candidateFingerprint: string | null;
  /** Digest of both governing control rows, including row versions; any control change alters it. */
  controlGeneration: string;
  members: { source: string; sessionId: string; live: boolean; viewers: string[]; summaryVersion: string | null; summarySha256: string | null }[];
}

export type ReserveOutcome = "reserved" | "budget" | "throttled" | "duplicate" | "current";
export interface Amounts { calls: number; inputTokens: number; outputTokens: number; currencyMicros: number }
export interface ReserveRequest {
  requestId: string;
  groupId: string;
  audienceHash: string;
  inputsFingerprint: string;
  modelAlias: string;
  worst: Amounts;
  ceilings: { workspace: Amounts; org: Amounts; global: Amounts };
  variant: { minIntervalSeconds: number; dailyMax: number };
}
export type SettleStatus = "settled" | "released" | "unknown";
export type AttemptOutcome = "labelled" | "model_failed" | "unsafe_output" | "presend_stale" | "unknown";

/** One audience member's state as captured by the fence; the writer re-verifies it at insert time. */
export interface MemberState { source: string; sessionId: string; viewers: string[]; summaryVersion: string | null; summarySha256: string | null }

export interface LabelWrite {
  groupId: string;
  memberState: MemberState[];
  controlGeneration: string;
  audienceHash: string;
  audience: { source: string; sessionId: string }[];
  inputVersions: { source: string; sessionId: string; summaryVersion: string; summarySha256: string }[];
  inputsFingerprint: string;
  outcome: "labelled" | "model_failed" | "unsafe_output" | "budget" | "inputs_unavailable";
  requestId?: string;
  title?: string;
  summary?: string;
  model?: string;
  promptVersion?: string;
  schemaVersion?: string;
  scrubRuleset?: string;
  scrubVersion?: number;
}

export interface LabellerStore {
  controls(orgId: string, workspaceId: string): Promise<ReadonlyMap<string, boolean>>;
  workspaces(allowed: ReadonlySet<string> | "*", after: ProducerWorkspace | null, limit: number): Promise<ProducerWorkspace[]>;
  inputs(orgId: string, workspaceId: string, limit: number): Promise<LabelInputRow[]>;
  fence(orgId: string, workspaceId: string, groupId: string, audience: unknown[]): Promise<FenceRead>;
  reserve(orgId: string, workspaceId: string, request: ReserveRequest): Promise<ReserveOutcome>;
  settle(orgId: string, workspaceId: string, requestId: string, status: SettleStatus,
    usage: (Partial<Omit<Amounts, "calls">> & { providerRef?: string }) | null, outcome: AttemptOutcome): Promise<boolean>;
  /** Reserved rows older than the bound (an interrupted process) become unknown: charged, still counted. */
  reconcile(orgId: string, workspaceId: string, olderThanSeconds: number): Promise<number>;
  unknowns(orgId: string, workspaceId: string, limit: number): Promise<{ requestId: string; providerRef: string | null; modelAlias: string }[]>;
  write(orgId: string, workspaceId: string, label: LabelWrite): Promise<boolean>;
}

const INPUTS_SQL = "SELECT * FROM sessions.work_group_label_inputs_v1($1,$2,$3)";
const FENCE_SQL = "SELECT sessions.work_group_label_fence_v1($1,$2,$3,$4::jsonb) AS fence";
const RESERVE_SQL = "SELECT sessions.work_group_label_reserve_v1($1,$2,$3::jsonb) AS outcome";
const SETTLE_SQL = "SELECT sessions.work_group_label_settle_v1($1,$2,$3,$4,$5::jsonb,$6) AS ok";
const WRITE_SQL = "SELECT sessions.work_group_labels_write_v1($1,$2,$3::jsonb) AS written";
const RECONCILE_SQL = "SELECT sessions.work_group_label_reconcile_v1($1,$2,$3) AS n";
const UNKNOWNS_SQL = "SELECT request_id, provider_ref, model_alias FROM sessions.work_group_label_unknowns_v1($1,$2,$3)";

const str = (value: unknown, max = 2_048): string => {
  if (typeof value !== "string" || value.length === 0 || value.length > max) throw new Error("work_group_labels_row_invalid");
  return value;
};
const optStr = (value: unknown, max = 2_048): string | null => (value === null || value === undefined ? null : str(value, max));
const json = (value: unknown): unknown => (typeof value === "string" ? JSON.parse(value) : value);

export function sqlLabellerStore(db: SqlQuery): LabellerStore {
  const controls = sessionIntelControls(db);
  return {
    controls: async (orgId, workspaceId) => (await controls.read(orgId, workspaceId)) as ReadonlyMap<string, boolean>,
    async workspaces(allowed, after, limit) {
      const rows = (await db.query<Record<string, unknown>>(WORKSPACES_SQL, [
        allowed === "*" ? null : [...allowed], after?.orgId ?? null, after?.workspaceId ?? null, limit,
      ])).rows;
      return rows.map((row) => {
        const workspace = { orgId: str(row.org_id, 255), workspaceId: str(row.workspace_id, 255) };
        if (allowed !== "*" && !allowed.has(workspace.workspaceId)) throw new Error("work_group_labels_workspace_invalid");
        return workspace;
      });
    },
    async inputs(orgId, workspaceId, limit) {
      const rows = (await db.query<Record<string, unknown>>(INPUTS_SQL, [orgId, workspaceId, limit])).rows;
      return rows.map((row): LabelInputRow => {
        const kind = row.kind === "explicit" || row.kind === "semantic" ? row.kind : null;
        const role = row.role === "owner" || row.role === "contributor" ? row.role : "unknown";
        if (!kind || !Array.isArray(row.viewers)) throw new Error("work_group_labels_row_invalid");
        return {
          snapshotId: str(row.snapshot_id, 255), groupId: str(row.group_id, 512), kind,
          candidateFingerprint: optStr(row.candidate_fingerprint, 80), memberOrder: Number(row.member_order),
          source: str(row.source, 255), sessionId: str(row.session_id, 255), role,
          viewers: row.viewers.map((v) => str(v, 255)),
          shortSummary: optStr(row.short_summary, 4_000), summaryVersion: optStr(row.summary_version, 64),
          summarySha256: optStr(row.summary_sha256, 64), scrubRuleset: optStr(row.scrub_ruleset, 64),
          scrubVersion: row.scrub_version === null || row.scrub_version === undefined ? null : Number(row.scrub_version),
        };
      });
    },
    async fence(orgId, workspaceId, groupId, audience) {
      const row = (await db.query<{ fence: unknown }>(FENCE_SQL, [orgId, workspaceId, groupId, JSON.stringify(audience)])).rows[0];
      const fence = json(row?.fence) as FenceRead | null;
      if (!fence || typeof fence !== "object" || !fence.controls || !Array.isArray(fence.members) || !Array.isArray(fence.membership) ||
          typeof fence.controlGeneration !== "string")
        throw new Error("work_group_labels_fence_invalid");
      return fence;
    },
    async reserve(orgId, workspaceId, request) {
      const outcome = (await db.query<{ outcome: unknown }>(RESERVE_SQL, [orgId, workspaceId, JSON.stringify(request)])).rows[0]?.outcome;
      if (!["reserved", "budget", "throttled", "duplicate", "current"].includes(String(outcome))) throw new Error("work_group_labels_reserve_invalid");
      return outcome as ReserveOutcome;
    },
    async settle(orgId, workspaceId, requestId, status, usage, outcome) {
      return (await db.query<{ ok: boolean }>(SETTLE_SQL, [orgId, workspaceId, requestId, status,
        usage === null ? null : JSON.stringify(usage), outcome])).rows[0]?.ok === true;
    },
    async reconcile(orgId, workspaceId, olderThanSeconds) {
      return Number((await db.query<{ n: unknown }>(RECONCILE_SQL, [orgId, workspaceId, olderThanSeconds])).rows[0]?.n ?? 0);
    },
    async unknowns(orgId, workspaceId, limit) {
      return (await db.query<Record<string, unknown>>(UNKNOWNS_SQL, [orgId, workspaceId, limit])).rows
        .map((row) => ({ requestId: str(row.request_id, 128), providerRef: optStr(row.provider_ref, 256), modelAlias: str(row.model_alias, 64) }));
    },
    async write(orgId, workspaceId, label) {
      return (await db.query<{ written: boolean }>(WRITE_SQL, [orgId, workspaceId, JSON.stringify(label)])).rows[0]?.written === true;
    },
  };
}
