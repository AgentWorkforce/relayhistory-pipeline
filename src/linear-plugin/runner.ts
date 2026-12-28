import { ERASE_REWRITE_REQUIRES_DELETE, LinearControlHttpError, type LinearControl } from "./control.ts";
import { renderComment, sha256, type LinearIssue, type PluginSettings, type Tenant } from "./contract.ts";
import { explicitMatches, ticketKeys, titleSuggestion } from "./matcher.ts";
import type { Comment, LinearStore } from "./store.ts";

export type Outcome = "posted" | "erased" | "dry_run" | "suggested" | "matched" | "refused" | "retry";

/** An idempotent remote mutation is settled only after an authoritative second read. */
export async function reconcile(control: LinearControl, comment: Comment): Promise<"absent" | "rewritten"> {
  const key = { issueId: comment.issue_id, commentId: comment.comment_id };
  const prior = await control.call("findComment", key);
  if (!comment.erasure && comment.sessions === 0) return prior.present ? "rewritten" : "absent";
  const erase = async () => {
    // Retire the ID in Control even if it looks absent. A delayed completion retry must never recreate it.
    await control.call("deleteComment", { ...key, erasure: true });
    const verified = await control.call("findComment", key);
    if (verified.present) throw new Error("linear_plugin_delete_unverified");
    return "absent" as const;
  };
  if (comment.sessions === 0 || (comment.erasure && !prior.present)) return erase();

  if (!comment.last_completed_on) throw new Error("linear_plugin_missing_completion_date");
  const aggregate = { sessions: comment.sessions, lastCompletedOn: comment.last_completed_on };
  const expected = sha256(renderComment(aggregate));
  if (prior.present && prior.digest === expected) return "rewritten";
  try {
    if (prior.present) await control.call("updateComment", { ...key, aggregate, erasure: comment.erasure });
    else await control.call("createComment", { ...key, aggregate });
  } catch (error) {
    if (comment.erasure && error instanceof LinearControlHttpError && error.status === 409 &&
        error.code === ERASE_REWRITE_REQUIRES_DELETE) return erase();
    throw error;
  }

  const verified = await control.call("findComment", key);
  if (!verified.present || verified.digest !== expected) throw new Error("linear_plugin_comment_unverified");
  return "rewritten";
}

export function linearRunner(opts: {
  scope: Tenant; store: LinearStore; control: LinearControl; live: boolean;
  report: (result: Outcome) => void;
  now?: () => number;
}) {
  const { scope, store, control, report } = opts;
  const now = opts.now ?? Date.now;
  let refreshAfter = 0;
  let indexReady = false;
  let cursor: string | null = null;
  const visited = new Set<string>();
  const index = new Map<string, LinearIssue>();

  async function refreshIndex() {
    if (now() < refreshAfter) return;
    try {
      const page = await control.call("listIssues", { cursor });
      for (const ticket of page.issues) index.set(ticket.id, ticket);
      if (index.size > 10_000 || visited.size >= 100 || (page.cursor && visited.has(page.cursor)))
        throw new Error("linear_plugin_index_limit");
      cursor = page.cursor;
      if (cursor) {
        visited.add(cursor);
      } else {
        await store.saveIndex([...index.values()]);
        indexReady = true;
        index.clear();
        visited.clear();
        refreshAfter = now() + 10 * 60_000;
      }
    } catch {
      index.clear();
      visited.clear();
      cursor = null;
      refreshAfter = now() + 60_000;
      report("retry");
    }
  }

  async function handleCompletion(settings: PluginSettings, live: boolean) {
    const item = await store.takeCompletion();
    if (!item) return;
    if (now() - item.completed_at.getTime() > 86_400_000 || !settings.enabled) {
      await store.finish(item);
      report("refused");
      return;
    }
    const context = await store.context(item);
    if (!context) return; // Wait for an unambiguous owner.
    const ownerId = context.owner_id.toLowerCase();
    if (settings.optedOutUsers.includes(ownerId)) {
      await store.finish(item);
      report("refused");
      return;
    }

    const branch = ticketKeys(context.branch ?? "");
    const keys = [...new Set([...item.explicit_keys, ...branch])].slice(0, 12);
    const lookups = await Promise.all([
      ...keys.map((key) => control.call("getIssue", { key })),
      ...item.pull_requests.map((pullRequest) => control.call("getIssue", { pullRequest })),
    ]);
    const tickets = lookups.slice(0, keys.length).flatMap((result) => result.issues);
    const linked = lookups.slice(keys.length).flatMap((result) => result.issues);
    const matches = explicitMatches({ branch, explicit: item.explicit_keys, linked }, tickets, settings);
    if (matches.length) {
      if (!context.group_id) return; // Wait for a confirmed work group before an automatic comment.
      if (live) await store.finish(item, context.group_id, ownerId, matches);
      else await store.finish(item);
      report(live ? "matched" : "dry_run");
      return;
    }
    // The index never chooses a destination for an automatic comment.
    const indexed = settings.suggestions ? await store.tickets() : [];
    if (settings.suggestions && !indexed.length && !indexReady) return;
    const suggestion = titleSuggestion(context.title, indexed, settings);
    if (suggestion && live) {
      await control.call("publishSuggestion", {
        ownerId, sessionId: item.session_id, source: item.source,
        issueId: suggestion.ticket.id, score: suggestion.score,
        dedupeKey: sha256(JSON.stringify([scope.orgId.toLowerCase(), scope.workspaceId.toLowerCase(),
          item.source, item.session_id, suggestion.ticket.id])),
      });
      report("suggested");
    } else if (suggestion) report("dry_run");
    await store.finish(item);
  }

  return async () => {
    const config = await control.call("getConfig", {});
    const settings = { ...config, optedOutUsers: config.optedOutUsers.map((id) => id.toLowerCase()) };
    const live = opts.live && settings.enabled && !settings.dryRun;
    try {
      const comment = await store.takeComment(live, settings.optedOutUsers);
      if (comment) {
        const result = await reconcile(control, comment);
        await store.settle(comment, result);
        report(comment.erasure ? "erased" : "posted");
      }
    } catch {
      report("retry");
    }
    try { await handleCompletion(settings, live); } catch { report("retry"); }
    if (settings.enabled) await refreshIndex();
  };
}
