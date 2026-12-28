import { expect, test } from "bun:test";
import { randomUUID } from "node:crypto";
import type { LinearControl } from "../control.ts";
import { linearControl } from "../control.ts";
import { renderComment, sha256, type Input, type Operation, type Output, type PluginSettings } from "../contract.ts";
import { verifyLinearBundle } from "../manifest.ts";
import { explicitMatches, titleSuggestion } from "../matcher.ts";
import { linearRunner, reconcile } from "../runner.ts";
import type { Comment, Completion, LinearStore } from "../store.ts";
import { linearPluginEnabled } from "../completion.ts";

const issue = { id: randomUUID(), key: "ENG-123", title: "Repair runner timeout" };
const config: PluginSettings = { enabled: true, dryRun: false, suggestions: true, optedOutUsers: [], optedOutTeams: [], optedOutIssues: [] };
const scope = { orgId: "org-a", workspaceId: "workspace-a" };

test("only exact evidence supplies automatic matches, and selection honors the cap and team/ticket opt-out", () => {
  const another = { ...issue, id: randomUUID(), key: "TEST-4" };
  const more = [5, 6, 7].map((n) => ({ ...issue, id: randomUUID(), key: `TEST-${n}` }));
  const tickets = [issue, another, ...more];
  expect(explicitMatches({ explicit: ["ENG-123"], branch: more.map((it) => it.key), linked: [another] },
    tickets, { ...config, optedOutTeams: ["ENG"], optedOutIssues: [more[0]!.id] })).toEqual([another, ...more.slice(1)]);
  expect(explicitMatches({ explicit: [], branch: [], linked: [] }, tickets, config)).toEqual([]);
  expect(titleSuggestion(issue.title, [issue], config)).toEqual({ ticket: issue, score: 0.89 });
  expect(titleSuggestion(issue.title, [issue, another], config)).toBeUndefined();
});

test("the packaged manifest and config template verify together", () => {
  expect(verifyLinearBundle()).toBe(true);
  expect(verifyLinearBundle({ metadata: { manifestVersion: 2 } })).toBe(false);
});

test("the hook flag requires exact true", () => {
  expect(linearPluginEnabled({})).toBe(false);
  expect(linearPluginEnabled({ PIPELINE_PLUGIN_LINEAR_ENABLED: "1" })).toBe(false);
  expect(linearPluginEnabled({ PIPELINE_PLUGIN_LINEAR_ENABLED: "true" })).toBe(true);
});

test("the HTTP client sends only the tenant envelope and checks the response", async () => {
  const token = "plg_linear_" + "x".repeat(32);
  const captures: unknown[] = [];
  const control = linearControl({
    origin: "https://control.example.test", scope, bearer: () => token,
    fetcher: (async (url: URL, init: RequestInit) => {
      captures.push([url.pathname, init.redirect, JSON.parse(String(init.body))]);
      return Response.json({ issues: [{ ...issue, description: "unrequested" }] });
    }) as typeof fetch,
  });
  await expect(control.call("getIssue", { key: issue.key })).rejects.toThrow();
  expect(captures).toEqual([["/internal/v1/pipeline-plugins/linear/getIssue", "error", { scope, input: { key: issue.key } }]]);
});

test("a lost create response, update, and erasure all use the same comment and verify provider state", async () => {
  const item: Comment = {
    group_id: "group-a", issue_id: issue.id, comment_id: randomUUID(), revision: 1,
    erasure: false, sessions: 2, last_completed_on: "2026-12-28",
  };
  let remote: string | undefined;
  const writes: string[] = [];
  const control = {
    async call<K extends Operation>(operation: K, input: Input<K>): Promise<Output<K>> {
      if (operation === "findComment")
        return (remote ? { present: true, digest: remote } : { present: false }) as Output<K>;
      writes.push(operation);
      if (operation === "deleteComment") remote = undefined;
      else remote = sha256(renderComment((input as Input<"createComment">).aggregate));
      if (operation === "createComment") throw new Error("response lost after create");
      return { accepted: true } as Output<K>;
    },
  };
  await expect(reconcile(control, item)).rejects.toThrow("response lost");
  expect(await reconcile(control, item)).toBe("rewritten");
  expect(await reconcile(control, { ...item, erasure: true, sessions: 1 })).toBe("rewritten");
  expect(await reconcile(control, { ...item, erasure: true, sessions: 0 })).toBe("absent");
  expect(writes).toEqual(["createComment", "updateComment", "deleteComment"]);
});

test("title-only, dry-run, and owner opt-out cannot plan a comment", async () => {
  const event: Completion = { source: "claude", session_id: "session-a", job_id: randomUUID(), completed_at: new Date(), explicit_keys: [], pull_requests: [] };
  let cfg = config;
  const plans: unknown[][] = [];
  const operations: Operation[] = [];
  const suggestions: Input<"publishSuggestion">[] = [];
  const ownerId = randomUUID();
  const control: LinearControl = {
    async call<K extends Operation>(operation: K, input: Input<K>): Promise<Output<K>> {
      operations.push(operation);
      if (operation === "publishSuggestion") suggestions.push(input as Input<"publishSuggestion">);
      if (operation === "getConfig") return cfg as Output<K>;
      if (operation === "listIssues") return { issues: [], cursor: null } as Output<K>;
      if (operation === "getIssue") return { issues: [issue] } as Output<K>;
      return { accepted: true } as Output<K>;
    },
  };
  const store: LinearStore = {
    takeCompletion: async () => event,
    context: async () => ({ owner_id: ownerId.toUpperCase(), group_id: "group-a", branch: null, title: issue.title }),
    tickets: async () => [issue],
    finish: async (...args) => { plans.push(args); },
    saveIndex: async () => {},
    takeComment: async () => undefined,
    settle: async () => {},
  };
  const run = linearRunner({ scope, store, control, live: true, report: () => {} });
  await run();
  event.explicit_keys = [issue.key];
  cfg = { ...config, dryRun: true };
  await run();
  cfg = { ...config, optedOutUsers: [ownerId] };
  await run();
  expect(plans).toEqual([[event], [event], [event]]);
  expect(suggestions).toEqual([{
    ownerId, sessionId: event.session_id, source: event.source, issueId: issue.id, score: expect.any(Number),
    dedupeKey: sha256(JSON.stringify([scope.orgId, scope.workspaceId, event.source, event.session_id, issue.id])),
  }]);
  expect(operations).not.toContain("createComment");
});

test("an erased absent comment is retired in Control before its absence is accepted", async () => {
  const calls: Operation[] = [];
  const control: LinearControl = {
    async call<K extends Operation>(operation: K) {
      calls.push(operation);
      return (operation === "findComment" ? { present: false } : { accepted: true }) as Output<K>;
    },
  };
  expect(await reconcile(control, {
    group_id: "group-a", issue_id: issue.id, comment_id: randomUUID(), revision: 2,
    erasure: true, sessions: 1, last_completed_on: "2026-12-28",
  })).toBe("absent");
  expect(calls).toEqual(["findComment", "deleteComment", "findComment"]);
});
