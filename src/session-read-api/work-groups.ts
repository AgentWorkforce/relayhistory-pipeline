/**
 * GET /v1/session-intel/work-groups. Storage and visibility are enforced by the
 * tenant-bound SQL reader; this module freezes traversal on the selected
 * snapshot and authenticates continuation state without exposing its binding.
 */
import type { WorkGroup, WorkGroupsPage } from "../shared/work-groups/index.ts";
import {
  WORK_GROUPS_CONTRACT,
  matchesWorkGroupCursorBinding,
  workGroupsPageSchema,
  type WorkGroupCursorBinding,
} from "../shared/work-groups/index.ts";
import type { SqlQuery, TenantRunner } from "./liveness.ts";

export const WORK_GROUPS_PAGE_SIZE = 50;
export const WORK_GROUPS_CURSOR_TTL_MS = 15 * 60 * 1000;
export const WORK_GROUPS_CURSOR_MAX_CHARS = 2_048;
export const WORK_GROUPS_READER_SIGNATURE = "sessions.work_groups_page_v1(text,text,text,text,text,integer)";

export interface StoredWorkGroupsPage {
  snapshotId: string;
  asOf: string;
  authorizationRevision: string;
  sourceCoverage: WorkGroupsPage["sourceCoverage"];
  groups: WorkGroup[];
  hasMore: boolean;
}

export interface WorkGroupsSource {
  /** Null means the reader is not installed or no frozen snapshot exists. */
  page(args: {
    orgId: string;
    workspaceId: string;
    viewer: string;
    snapshotId?: string;
    afterGroupId?: string;
    limit: number;
  }): Promise<StoredWorkGroupsPage | null>;
}

const INSTALLED_SQL = "SELECT to_regprocedure($1) IS NOT NULL AS installed";
const PAGE_SQL = `SELECT snapshot_id,as_of,authorization_revision,source_coverage,groups,has_more
  FROM sessions.work_groups_page_v1($1,$2,$3,$4,$5,$6)`;

const json = (value: unknown): unknown => typeof value === "string" ? JSON.parse(value) : value;
const iso = (value: unknown): string => value instanceof Date ? value.toISOString() : new Date(String(value)).toISOString();

/** Read-only SQL adapter. The SECURITY DEFINER function performs current viewer filtering before counts. */
export function sqlWorkGroups(read: TenantRunner): WorkGroupsSource {
  return {
    page: (args) => read(args.orgId, args.workspaceId, async (q: SqlQuery) => {
      const installed = await q.query<{ installed: boolean }>(INSTALLED_SQL, [WORK_GROUPS_READER_SIGNATURE]);
      if (!installed.rows[0]?.installed) return null;
      const { rows } = await q.query<Record<string, unknown>>(PAGE_SQL, [
        args.orgId,
        args.workspaceId,
        args.viewer,
        args.snapshotId ?? null,
        args.afterGroupId ?? null,
        args.limit,
      ]);
      const row = rows[0];
      if (!row?.snapshot_id) return null;
      const sourceCoverage = json(row.source_coverage);
      const groups = json(row.groups);
      const authorizationRevision = String(row.authorization_revision ?? "");
      if (!Array.isArray(sourceCoverage) || !Array.isArray(groups) || authorizationRevision.length === 0 || authorizationRevision.length > 2_048)
        throw new Error("work_groups_reader_invalid");
      return {
        snapshotId: String(row.snapshot_id),
        asOf: iso(row.as_of),
        authorizationRevision,
        sourceCoverage: sourceCoverage as WorkGroupsPage["sourceCoverage"],
        groups: groups as WorkGroup[],
        hasMore: row.has_more === true,
      };
    }),
  };
}

export interface WorkGroupsCursor {
  v: 1;
  binding: WorkGroupCursorBinding;
  position: string;
  expiresAt: number;
}

export class WorkGroupsCursorError extends Error {
  constructor(readonly reason: "invalid" | "expired" | "stale") {
    super(`work groups cursor: ${reason}`);
    this.name = "WorkGroupsCursorError";
  }
}

export class WorkGroupsNotConfigured extends Error {
  constructor() {
    super("work groups are not configured");
    this.name = "WorkGroupsNotConfigured";
  }
}

const encoder = new TextEncoder();
const PREFIX = "wg1.";
const b64 = (bytes: Uint8Array): string => Buffer.from(bytes).toString("base64url");
const unb64 = (text: string): Uint8Array => {
  const bytes = new Uint8Array(Buffer.from(text, "base64url"));
  if (b64(bytes) !== text) throw new WorkGroupsCursorError("invalid");
  return bytes;
};

async function encryptionKey(secret: string): Promise<CryptoKey> {
  const material = await crypto.subtle.digest("SHA-256", encoder.encode(`work-groups-cursor-encryption\u0000${secret}`));
  return crypto.subtle.importKey("raw", material, { name: "AES-GCM" }, false, ["encrypt", "decrypt"]);
}

async function signature(body: string, key: string): Promise<Uint8Array> {
  const imported = await crypto.subtle.importKey(
    "raw",
    encoder.encode(key),
    { name: "HMAC", hash: "SHA-256" },
    false,
    ["sign"],
  );
  return new Uint8Array(await crypto.subtle.sign("HMAC", imported, encoder.encode(body)));
}

function equal(left: Uint8Array, right: Uint8Array): boolean {
  let difference = left.length ^ right.length;
  const length = Math.max(left.length, right.length);
  for (let i = 0; i < length; i += 1) difference |= (left[i] ?? 0) ^ (right[i] ?? 0);
  return difference === 0;
}

function cursorShape(value: unknown): value is WorkGroupsCursor {
  if (!value || typeof value !== "object" || Array.isArray(value)) return false;
  const c = value as Partial<WorkGroupsCursor>;
  return c.v === 1 && typeof c.position === "string" && c.position.length > 0 && c.position.length <= 512 &&
    typeof c.expiresAt === "number" && Number.isSafeInteger(c.expiresAt) && c.expiresAt > 0 &&
    !!c.binding && typeof c.binding === "object";
}

export async function encodeWorkGroupsCursor(cursor: WorkGroupsCursor, key: string): Promise<string> {
  const iv = crypto.getRandomValues(new Uint8Array(12));
  const encrypted = new Uint8Array(await crypto.subtle.encrypt(
    { name: "AES-GCM", iv, additionalData: encoder.encode(PREFIX) },
    await encryptionKey(key),
    encoder.encode(JSON.stringify(cursor)),
  ));
  const body = `${b64(iv)}.${b64(encrypted)}`;
  const value = `${PREFIX}${body}.${b64(await signature(body, key))}`;
  if (value.length > WORK_GROUPS_CURSOR_MAX_CHARS) throw new WorkGroupsCursorError("invalid");
  return value;
}

export async function decodeWorkGroupsCursor(raw: string, key: string, now: number): Promise<WorkGroupsCursor> {
  if (raw.length < PREFIX.length + 3 || raw.length > WORK_GROUPS_CURSOR_MAX_CHARS || !/^[\x21-\x7e]+$/u.test(raw))
    throw new WorkGroupsCursorError("invalid");
  const parts = raw.slice(PREFIX.length).split(".");
  if (!raw.startsWith(PREFIX) || parts.length !== 3) throw new WorkGroupsCursorError("invalid");
  const [ivText, encryptedText, signed] = parts as [string, string, string];
  const body = `${ivText}.${encryptedText}`;
  let parsed: unknown;
  let supplied: Uint8Array;
  try {
    supplied = unb64(signed);
    if (!equal(supplied, await signature(body, key))) throw new WorkGroupsCursorError("invalid");
    const iv = unb64(ivText);
    if (iv.length !== 12) throw new WorkGroupsCursorError("invalid");
    const plaintext = await crypto.subtle.decrypt(
      { name: "AES-GCM", iv, additionalData: encoder.encode(PREFIX) },
      await encryptionKey(key),
      unb64(encryptedText),
    );
    parsed = JSON.parse(new TextDecoder().decode(plaintext));
  } catch {
    throw new WorkGroupsCursorError("invalid");
  }
  if (!cursorShape(parsed)) throw new WorkGroupsCursorError("invalid");
  if (parsed.expiresAt <= now) throw new WorkGroupsCursorError("expired");
  return parsed;
}

export interface WorkGroupsViewArgs {
  orgId: string;
  workspaceId: string;
  viewer: string;
  scope: string;
  cursor?: string;
  cursorKey?: string;
  source: WorkGroupsSource;
  now: number;
  cursorTtlMs?: number;
}

/** Builds a schema-checked page. The SQL read and authorization revision are from one tenant transaction. */
export async function workGroupsView(args: WorkGroupsViewArgs): Promise<WorkGroupsPage> {
  if (!args.cursorKey || encoder.encode(args.cursorKey).length < 32) throw new WorkGroupsNotConfigured();
  const saved = args.cursor ? await decodeWorkGroupsCursor(args.cursor, args.cursorKey, args.now) : undefined;
  const stored = await args.source.page({
    orgId: args.orgId,
    workspaceId: args.workspaceId,
    viewer: args.viewer,
    ...(saved ? { snapshotId: saved.binding.snapshotId, afterGroupId: saved.position } : {}),
    limit: WORK_GROUPS_PAGE_SIZE,
  });
  if (!stored) {
    if (saved) throw new WorkGroupsCursorError("stale");
    throw new WorkGroupsNotConfigured();
  }
  const binding: WorkGroupCursorBinding = {
    contract: WORK_GROUPS_CONTRACT,
    organization: args.orgId,
    workspace: args.workspaceId,
    viewer: args.viewer,
    scope: args.scope,
    authorizationRevision: stored.authorizationRevision,
    query: `limit=${WORK_GROUPS_PAGE_SIZE}`,
    snapshotId: stored.snapshotId,
    asOf: stored.asOf,
  };
  if (saved && !matchesWorkGroupCursorBinding(saved.binding, binding)) throw new WorkGroupsCursorError("stale");
  const last = stored.groups.at(-1)?.id;
  if (stored.hasMore && !last) throw new Error("work_groups_reader_invalid");
  const nextCursor = stored.hasMore
    ? await encodeWorkGroupsCursor({
        v: 1,
        binding,
        position: last!,
        expiresAt: args.now + (args.cursorTtlMs ?? WORK_GROUPS_CURSOR_TTL_MS),
      }, args.cursorKey)
    : null;
  return workGroupsPageSchema.parse({
    contract: WORK_GROUPS_CONTRACT,
    workspace: args.workspaceId,
    snapshotId: stored.snapshotId,
    asOf: stored.asOf,
    sourceCoverage: stored.sourceCoverage,
    groups: stored.groups,
    nextCursor,
  });
}
