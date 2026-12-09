/**
 * The latency correlation digest (spec: sessions latency measurement v3, 2026-12-09): the pointer stage's
 * "pointer indexed" line (session-pipeline/consumer.ts) and Bob Costas's "summary first ready" line
 * (bob-costas/handler.ts) may carry `content_sha256`, the revision's raw content digest (the manifest's
 * `raw.content_sha256`), as a correlation aid between the two services' lines.
 *
 * It is NOT a unique upload identifier: two sessions that upload identical bytes reach the same digest at the same
 * revision (even in one workspace), an unchanged redelivery repeats a pointer line, and the summary line carries no
 * session identity. A measurement must match on an independently unique cohort and reject ambiguous or repeated
 * matches (docs/local-stack.md "Latency correlation digest").
 *
 * Only for allow-listed workspaces. LATENCY_DIGEST_WORKSPACE_IDS is a comma-separated list of workspace ids
 * (trimmed, lowercased, empties ignored), read once when the consumer or handler is built. Unset or empty (the
 * default): the field is never emitted and both lines are exactly as before. The digest is not a secret: a
 * pseudonymous per-revision content hash, never content, a key or a path. A digest that is not 64 hex (after a
 * leading `\x`, Postgres bytea text, is stripped and it is lowercased) is omitted, never guessed.
 *
 * The logger cannot be handed the field directly. A caller gets a LatencyDigestToken only from latencyDigestField,
 * with an allow-list only latencyDigestWorkspacesFromEnv makes, for a workspace in it; log.ts emits the field only
 * from such a token and only on LATENCY_DIGEST_EVENTS. A plain string `content_sha256`, a token on any other event,
 * a forged object or a span attribute is dropped. Both classes are branded with module-private state: the mint
 * symbol is not exported, so neither can be constructed elsewhere, and a token never serializes.
 */

export const LATENCY_DIGEST_WORKSPACE_IDS_VAR = "LATENCY_DIGEST_WORKSPACE_IDS";

/** The only two log events that may carry `content_sha256` (log.ts drops it from every other message). */
export const LATENCY_DIGEST_EVENTS: ReadonlySet<string> = new Set(["pointer indexed", "summary first ready"]);

/** Module-private: only this module can construct an allow-list or a token. */
const MINT: unique symbol = Symbol("latency-digest-mint");

/** The allow-listed workspace ids (lowercase), as parsed from LATENCY_DIGEST_WORKSPACE_IDS. Opaque. */
export class LatencyDigestAllowList {
  readonly #ids: ReadonlySet<string>;
  constructor(mint: typeof MINT, ids: ReadonlySet<string>) {
    if (mint !== MINT) throw new TypeError("LatencyDigestAllowList comes from latencyDigestWorkspacesFromEnv");
    this.#ids = ids;
  }
  get size(): number {
    return this.#ids.size;
  }
  /** Whether `workspaceId` (compared lowercased) is allow-listed. */
  has(workspaceId: unknown): boolean {
    return typeof workspaceId === "string" && this.#ids.has(workspaceId.toLowerCase());
  }
  /** The ids, sorted (tests and startup checks only; never logged). */
  ids(): string[] {
    return [...this.#ids].sort();
  }
  static isAllowList(value: unknown): value is LatencyDigestAllowList {
    return typeof value === "object" && value !== null && #ids in value;
  }
}

/** A normalized digest minted for an allow-listed workspace: what log.ts accepts for `content_sha256`. */
export class LatencyDigestToken {
  readonly #hex: string;
  constructor(mint: typeof MINT, hex: string) {
    if (mint !== MINT) throw new TypeError("LatencyDigestToken comes from latencyDigestField");
    this.#hex = hex;
  }
  /** Never serialized: JSON.stringify drops it and String() names no value. */
  toJSON(): undefined {
    return undefined;
  }
  toString(): string {
    return "[latency digest]";
  }
  /** The token's hex for log.ts; undefined for anything that is not a genuine token (a string, a forged object). */
  static hexOf(value: unknown): string | undefined {
    return typeof value === "object" && value !== null && #hex in value ? (value as LatencyDigestToken).#hex : undefined;
  }
}

/** The allow-list: empty when the variable is unset, blank or only commas. */
export function latencyDigestWorkspacesFromEnv(env: Readonly<Record<string, string | undefined>> = process.env): LatencyDigestAllowList {
  const raw = env[LATENCY_DIGEST_WORKSPACE_IDS_VAR];
  const ids = typeof raw === "string" ? raw.split(",").map((id) => id.trim().toLowerCase()).filter((id) => id.length > 0) : [];
  return new LatencyDigestAllowList(MINT, new Set(ids));
}

const HEX64 = /^[0-9a-f]{64}$/;

/** A content digest as lowercase 64 hex (a leading `\x` stripped), or undefined when it is anything else. */
export function normalizeContentSha256(value: unknown): string | undefined {
  if (typeof value !== "string") return undefined;
  const hex = value.replace(/^\\x/u, "").toLowerCase();
  return HEX64.test(hex) ? hex : undefined;
}

/**
 * `{ content_sha256: token }` for one of LATENCY_DIGEST_EVENTS when `workspaceId` is in `allow` and `digest`
 * normalizes; `{}` otherwise (no or empty allow-list, a plain Set or other forged list, another workspace, a
 * missing or malformed digest). Never throws.
 */
export function latencyDigestField(allow: LatencyDigestAllowList | undefined, workspaceId: unknown, digest: unknown): { content_sha256?: LatencyDigestToken } {
  if (!LatencyDigestAllowList.isAllowList(allow) || allow.size === 0 || !allow.has(workspaceId)) return {};
  const hex = normalizeContentSha256(digest);
  return hex === undefined ? {} : { content_sha256: new LatencyDigestToken(MINT, hex) };
}
