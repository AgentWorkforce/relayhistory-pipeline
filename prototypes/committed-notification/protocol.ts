/**
 * Review prototype only. No production imports, configuration, transport or activation.
 * The injected adapters below do NOT exist in the pinned deployment. In particular,
 * a HEAD followed by processBatch is not an implementation of withCommittedSnapshot.
 */
export interface PublishedRef {
  readonly bucket: string;
  readonly key: string;
  readonly version: string;
  readonly etag: string;
  readonly scope: readonly [org: string, workspace: string, machine: string, harness: string, session: string];
  readonly revision: number;
}

export interface CommittedIntent {
  readonly receiptId: string;
  readonly claimToken: string;
  readonly batchDigest: string;
  readonly fenceInstance: string | null;
  readonly fenceVersion: number;
  readonly resets: number;
  readonly epochs: Readonly<Record<string, number>>;
  readonly refs: readonly PublishedRef[];
}

export type CommitRead =
  | { readonly state: "pending" | "legacy" }
  | { readonly state: "committed"; readonly intent: CommittedIntent };

export type ProcessOutcome = "complete" | "partial" | "busy" | "poison";
export type Disposition = "ack" | "retry" | "dead_letter";

/** Only the authenticated ledger locator is carried; never a processing destination. */
export interface CommitHint { readonly locator: string }

export interface ProtocolDeps {
  /** Enforce configured ledger home/prefix and decode the strict server-owned commit document. */
  readCommit(locator: string): Promise<CommitRead | null>;
  /**
   * Revalidate receipt, scope, incarnation, current privacy fence, the complete
   * commit lineage of included bytes AND every manifest read (including siblings/
   * move probes) through the normal guarded processor.
   * Binding exact refs must cover the reads and apply, not a preliminary HEAD.
   * A superseding uncommitted object is retry; erased is terminal without processing.
   */
  withCommittedSnapshot(
    intent: CommittedIntent,
    process: (snapshot: readonly PublishedRef[]) => Promise<ProcessOutcome>,
  ): Promise<ProcessOutcome | "not_ready" | "erased">;
  /** Existing processor plus durable outcome accounting, supplied by a shared runtime factory. */
  processGuarded(snapshot: readonly PublishedRef[]): Promise<ProcessOutcome>;
}

/** No payload in a hint can override an authoritative ref. Exceptions remain retriable. */
export async function handleCommitHint(hint: CommitHint, deps: ProtocolDeps): Promise<Disposition> {
  try {
    const commit = await deps.readCommit(hint.locator);
    if (!commit || commit.state !== "committed") return "retry";
    const outcome = await deps.withCommittedSnapshot(commit.intent, deps.processGuarded);
    if (outcome === "complete" || outcome === "erased") return "ack";
    return outcome === "poison" ? "dead_letter" : "retry";
  } catch {
    return "retry";
  }
}

/**
 * Arrival time is deliberately absent from classification. The native creation
 * timestamp must come from a separately qualified provenance adapter; none is
 * available in the pinned ingest path. Unknown provenance stays unknown.
 */
export function classifyNativeCreation(
  nativeCreatedAtMs: number | null, nowMs: number, freshWindowMs: number,
): "native_fresh" | "historical" | "unknown" {
  if (nativeCreatedAtMs === null || !Number.isSafeInteger(nativeCreatedAtMs) || nativeCreatedAtMs < 0 || nativeCreatedAtMs > nowMs)
    return "unknown";
  return nowMs - nativeCreatedAtMs < freshWindowMs ? "native_fresh" : "historical";
}

/** One reserved turn per user per round; neither a user's backlog nor an org monopolizes selection. */
export function fairRound<T extends { readonly org: string; readonly user: string }>(
  candidates: readonly T[], max: number,
): T[] {
  const orgs = new Map<string, T[]>();
  const users = new Map<string, Set<string>>();
  for (const candidate of candidates) {
    let seen = users.get(candidate.org);
    if (!seen) { seen = new Set(); users.set(candidate.org, seen); }
    if (seen.has(candidate.user)) continue;
    seen.add(candidate.user);
    const queue = orgs.get(candidate.org) ?? [];
    queue.push(candidate);
    orgs.set(candidate.org, queue);
  }
  const selected: T[] = [];
  for (let round = 0; selected.length < max; round++) {
    let advanced = false;
    for (const queue of orgs.values()) {
      const candidate = queue[round];
      if (!candidate) continue;
      selected.push(candidate);
      advanced = true;
      if (selected.length === max) break;
    }
    if (!advanced) break;
  }
  return selected;
}
