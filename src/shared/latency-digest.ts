/**
 * The same-upload latency measurement (spec: sessions latency measurement v3, 2026-12-09): the pointer stage's
 * "pointer indexed" line (session-pipeline/consumer.ts) and Bob Costas's "summary first ready" line
 * (bob-costas/handler.ts) carry `content_sha256`, the revision's raw content digest (the manifest's
 * `raw.content_sha256`), so one upload's lines can be joined on (content_sha256, revision) across services.
 *
 * Only for allow-listed workspaces. LATENCY_DIGEST_WORKSPACE_IDS is a comma-separated list of workspace ids
 * (trimmed, lowercased, empties ignored), read once when the consumer or handler is built. Unset or empty (the
 * default): the field is never emitted and both lines are exactly as before. The digest is not a secret: a
 * pseudonymous per-revision content hash, never content, a key or a path. A digest that is not 64 hex (after a
 * leading `\x`, Postgres bytea text, is stripped and it is lowercased) is omitted, never guessed.
 */

export const LATENCY_DIGEST_WORKSPACE_IDS_VAR = "LATENCY_DIGEST_WORKSPACE_IDS";

/** The allow-listed workspace ids (lowercase): empty when the variable is unset, blank or only commas. */
export function latencyDigestWorkspacesFromEnv(env: Readonly<Record<string, string | undefined>> = process.env): ReadonlySet<string> {
  const raw = env[LATENCY_DIGEST_WORKSPACE_IDS_VAR];
  if (typeof raw !== "string") return new Set();
  return new Set(raw.split(",").map((id) => id.trim().toLowerCase()).filter((id) => id.length > 0));
}

const HEX64 = /^[0-9a-f]{64}$/;

/** A content digest as lowercase 64 hex (a leading `\x` stripped), or undefined when it is anything else. */
export function normalizeContentSha256(value: unknown): string | undefined {
  if (typeof value !== "string") return undefined;
  const hex = value.replace(/^\\x/u, "").toLowerCase();
  return HEX64.test(hex) ? hex : undefined;
}

/**
 * `{ content_sha256 }` for a log line when `workspaceId` is allow-listed and `digest` normalizes; `{}` otherwise
 * (no allow-list, another workspace, a missing or malformed digest). Never throws.
 */
export function latencyDigestField(allow: ReadonlySet<string> | undefined, workspaceId: unknown, digest: unknown): { content_sha256?: string } {
  if (!allow || allow.size === 0 || typeof workspaceId !== "string" || !allow.has(workspaceId.toLowerCase())) return {};
  const hex = normalizeContentSha256(digest);
  return hex === undefined ? {} : { content_sha256: hex };
}
