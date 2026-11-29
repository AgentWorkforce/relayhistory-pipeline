import { describe, expect, test } from "bun:test";
import { generateKeyPairSync, createVerify } from "node:crypto";
import { alertKey, checkOpened, LATE_MS, WARN_AT, type Alert, type AlertDeps, type ForgePr } from "../pr-overlap/alert.ts";
import { alertDm, relaycastNotify, TITLE_MAX } from "../pr-overlap/notify.ts";
import { modelJudge } from "../pr-overlap/model-judge.ts";
import { appJwt, githubPrs, installationToken } from "../pr-overlap/github.ts";
import { openedBySession } from "../pr-overlap/opened.ts";

const T0 = Date.UTC(2026, 10, 1);
const at = (min: number) => new Date(T0 + min * 60_000).toISOString();
const fpr = (number: number, min: number, title: string, files: string[], over: Partial<ForgePr> = {}): ForgePr =>
  ({ number, url: `https://github.com/o/r/pull/${number}`, title, body: `${title} details`, files, createdAt: at(min), closedAt: null, filesComplete: true, ...over });
const history = Array.from({ length: 20 }, (_, i) => fpr(i + 1, i, `unrelated change${i} topic${String.fromCharCode(97 + i)}`, [`src/topic${i}.ts`], { closedAt: at(i + 1) }));
const earlier = fpr(40, 50, "Retry failed webhooks with backoff", ["src/webhooks.ts"]);
const later = fpr(41, 100, "Retry failed webhooks with backoff", ["src/webhooks.ts"]);

function deps(over: Partial<AlertDeps> = {}, prs: ForgePr[] = [...history, earlier, later]) {
  const claimed = new Set<string>(), sent: Alert[] = [], judged: string[] = [];
  const d: AlertDeps = {
    allowed: (w) => w === "ours",
    listPrs: async () => prs,
    judge: async (t) => { judged.push(t); return { p: 0.95, why: "same retry change" }; },
    claim: async (k) => (claimed.has(k) ? false : (claimed.add(k), true)),
    notify: async (a) => { sent.push(a); return { outcome: "sent" }; },
    now: () => new Date(T0 + 101 * 60_000),
    ...over,
  };
  return { d, claimed, sent, judged };
}
const opened = { repo: "o/r", number: 41, seenAt: at(100), via: "session" as const };

describe("checkOpened", () => {
  test("warns once about a duplicate, whichever trigger comes second", async () => {
    const { d, sent } = deps();
    const r = await checkOpened(opened, "ours", d);
    expect(r).toMatchObject({ status: "warned", alert: { earlier: { number: 40 }, later: { number: 41 }, via: "session" }, notify: { outcome: "sent" } });
    expect(await checkOpened({ ...opened, via: "github" }, "ours", d)).toEqual({ status: "duplicate" });
    expect(sent).toHaveLength(1);
  });
  test("any other workspace reads nothing and is never warned", async () => {
    let read = false;
    const { d, sent } = deps({ listPrs: async () => { read = true; return []; } });
    expect(await checkOpened(opened, "theirs", d)).toEqual({ status: "not-allowed" });
    expect(read).toBe(false);
    expect(sent).toHaveLength(0);
  });
  test("below the judge's bar, a failed judge, or an unrelated pair sends nothing", async () => {
    for (const judge of [async () => ({ p: WARN_AT - 0.01, why: "planned" }), async () => null]) {
      const { d, sent, claimed } = deps({ judge });
      expect((await checkOpened(opened, "ours", d)).status).toMatch(/judged-no|judge-failed/u);
      // Claimed before judging, so it is never judged again.
      expect(sent).toHaveLength(0); expect(claimed.size).toBe(1);
    }
    const { d, judged } = deps({}, [...history, fpr(40, 50, "Dark theme toggle", ["src/theme.ts"]), later]);
    expect(await checkOpened(opened, "ours", d)).toEqual({ status: "below-cutoff" });
    expect(judged).toHaveLength(0);
  });
  test("late, partial, alone and unknown pull requests are not warned about", async () => {
    expect((await checkOpened(opened, "ours", deps({ now: () => new Date(T0 + 100 * 60_000 + LATE_MS + 1) }).d)).status).toBe("late");
    expect((await checkOpened(opened, "ours", deps({}, [...history, earlier, { ...later, filesComplete: false }]).d)).status).toBe("partial");
    expect((await checkOpened(opened, "ours", deps({}, [...history, later]).d)).status).toBe("alone");
    expect((await checkOpened({ ...opened, number: 99 }, "ours", deps().d)).status).toBe("unknown-pr");
  });
  test("only pull requests open when the later one opened are compared", async () => {
    const closed = { ...earlier, closedAt: at(90) }, after = { ...earlier, number: 42, createdAt: at(105) };
    expect((await checkOpened(opened, "ours", deps({}, [...history, closed, after, later]).d)).status).toBe("alone");
  });
  test("the later one naming the earlier means its author already knows", async () => {
    expect((await checkOpened(opened, "ours", deps({}, [...history, earlier, { ...later, body: "follow-up to #40" }]).d)).status).toBe("alone");
  });
  test("dedupe keys ignore case", () => expect(alertKey("O/R", 4)).toBe(alertKey("o/r", 4)));
});

const alert: Alert = { repo: "o/r", later: { number: 41, url: "https://github.com/o/r/pull/41", title: "Retry\nwebhooks" }, earlier: { number: 40, url: "https://github.com/o/r/pull/40", title: "Retry" }, p: 0.95, why: "same", shared: ["src/webhooks.ts"], via: "github" };

describe("notify", () => {
  test("a person alert the desktop app shows: bounded title, https link", () => {
    const dm = alertDm({ ...alert, repo: "o/" + "r".repeat(300) }, "khaliq-gant");
    expect(dm.to).toBe("khaliq-gant");
    expect(dm.data.relay_alert.title.length).toBeLessThanOrEqual(TITLE_MAX);
    expect(dm.data.relay_alert.link).toBe("https://github.com/o/r/pull/41");
    expect(dm.text).not.toContain("Retry\nwebhooks");
    expect(() => alertDm({ ...alert, later: { ...alert.later, url: "http://x/pull/1" } }, "k")).toThrow();
  });
  test("posts with the token, and reports failure without throwing or leaking it", async () => {
    const calls: Array<{ url: string; init: RequestInit }> = [];
    const ok = relaycastNotify({ apiBase: "https://relay.example", recipient: "k", token: () => "tok", fetch: (async (url: string, init: RequestInit) => { calls.push({ url, init }); return new Response("{}", { status: 201 }); }) as unknown as typeof fetch });
    expect(await ok(alert)).toEqual({ outcome: "sent" });
    expect(calls[0]!.url).toBe("https://relay.example/v1/dm");
    expect((calls[0]!.init.headers as Record<string, string>).Authorization).toBe("Bearer tok");
    const status = (s: number) => relaycastNotify({ apiBase: "https://relay.example", recipient: "k", token: () => "tok", fetch: (async () => new Response("", { status: s })) as unknown as typeof fetch });
    expect(await status(429)(alert)).toEqual({ outcome: "rate-limited", status: 429 });
    expect(await status(500)(alert)).toEqual({ outcome: "failed", status: 500 });
    const down = relaycastNotify({ apiBase: "https://relay.example", recipient: "k", token: () => "tok", fetch: (async () => { throw new Error("tok"); }) as unknown as typeof fetch });
    expect(JSON.stringify(await down(alert))).not.toContain("tok");
    expect(await relaycastNotify({ apiBase: "https://relay.example", recipient: "k", token: () => undefined })(alert)).toEqual({ outcome: "failed" });
    expect(() => relaycastNotify({ apiBase: "http://relay.example", recipient: "k", token: () => "t" })).toThrow();
  });
});

describe("model judge", () => {
  test("parses the model's verdict; any provider error is no verdict", async () => {
    const seen: unknown[] = [];
    const good = modelJudge({ complete: async (r) => { seen.push(r); return { outputText: '{"p":0.93,"why":"dup"}', inputTokens: 1, outputTokens: 1, providerRequestId: null }; } });
    expect(await good("x")).toEqual({ p: 0.93, why: "dup" });
    expect(seen[0]).toMatchObject({ model: "gpt-5.6-luna", input: "x", store: false });
    expect(await modelJudge({ complete: async () => { throw new Error("down"); } })("x")).toBeNull();
    expect(await modelJudge({ complete: async () => ({ outputText: "yes", inputTokens: 1, outputTokens: 1, providerRequestId: null }) })("x")).toBeNull();
  });
});

describe("github", () => {
  const { privateKey, publicKey } = generateKeyPairSync("rsa", { modulusLength: 2048 });
  const pem = privateKey.export({ type: "pkcs8", format: "pem" }).toString();
  test("the app JWT is RS256, signed by the app key, issued by the app", () => {
    const jwt = appJwt("123", pem, new Date(T0));
    const [h, p, s] = jwt.split(".");
    expect(JSON.parse(Buffer.from(h!, "base64url").toString())).toEqual({ alg: "RS256", typ: "JWT" });
    expect(JSON.parse(Buffer.from(p!, "base64url").toString())).toMatchObject({ iss: "123", iat: T0 / 1000 - 60, exp: T0 / 1000 + 480 });
    expect(createVerify("RSA-SHA256").update(`${h}.${p}`).verify(publicKey, s!, "base64url")).toBe(true);
  });
  test("installation tokens are cached until near expiry; refusals throw without the key", async () => {
    let n = 0, now = T0;
    const tok = installationToken({ appId: "1", installationId: "2", privateKey: () => pem, now: () => new Date(now),
      fetch: (async () => { n++; return new Response(JSON.stringify({ token: `t${n}`, expires_at: new Date(now + 3600_000).toISOString() }), { status: 201 }); }) as unknown as typeof fetch });
    expect(await tok()).toBe("t1"); expect(await tok()).toBe("t1");
    now += 3600_000; expect(await tok()).toBe("t2");
    const refused = installationToken({ appId: "1", installationId: "2", privateKey: () => pem, fetch: (async () => new Response("", { status: 401 })) as unknown as typeof fetch });
    const err = await refused().catch((e: Error) => e.message);
    expect(err).toContain("401"); expect(err).not.toContain("PRIVATE KEY");
    expect(() => installationToken({ appId: "x", installationId: "2", privateKey: () => pem })).toThrow();
  });
  test("lists pull requests with complete files, and caches closed ones' files", async () => {
    const fileCalls: string[] = [];
    const fake = (async (url: string) => {
      const u = new URL(url);
      if (u.pathname.endsWith("/files")) { fileCalls.push(u.pathname); return Response.json(u.pathname.includes("/7/") ? Array.from({ length: 100 }, (_, i) => ({ filename: `f${i}` })).slice(0, u.searchParams.get("page") === "1" ? 100 : 3) : [{ filename: "a.ts" }]); }
      if (u.searchParams.get("state") === "open") return Response.json([{ number: 7, html_url: "https://github.com/o/r/pull/7", title: "t", body: null, created_at: at(0), closed_at: null, state: "open" }]);
      return Response.json(u.searchParams.get("page") === "1" ? [{ number: 6, html_url: "https://github.com/o/r/pull/6", title: "c", body: "b", created_at: at(0), closed_at: at(1), state: "closed" }] : []);
    }) as unknown as typeof fetch;
    const list = githubPrs(async () => "t", fake);
    const prs = await list("o/r");
    expect(prs.find((p) => p.number === 7)).toMatchObject({ filesComplete: true, body: "" });
    expect(prs.find((p) => p.number === 7)!.files).toHaveLength(103);
    await list("o/r");
    expect(fileCalls.filter((p) => p.includes("/6/"))).toHaveLength(1);
    await expect(list("o/r; rm")).rejects.toThrow();
  });
});

describe("session trigger", () => {
  test("only pull requests the session built, once each", () => {
    const built = (ref: string | null, kind = "pr") => ({ id: ref ?? "x", kind, what: "", ref, at: at(3), session: { source: "claude", sessionId: "s" }, outcomeId: null, evidence: [] });
    const got = openedBySession({ source: "claude", sessionId: "s", analyzedAt: at(9), built: [built("https://github.com/O/R/pull/41"), built("https://github.com/o/r/pull/41"), built("abc123", "commit"), built(null), built("https://example.com/o/r/pull/1")] as never });
    expect(got).toEqual([{ repo: "o/r", number: 41, seenAt: at(3), via: "session", session: { source: "claude", sessionId: "s" } }]);
  });
});

describe("claim", () => {
  test("first writer wins, racers and repeats lose, store failures throw", async () => {
    const { mkdtempSync, rmSync } = await import("node:fs");
    const { tmpdir } = await import("node:os");
    const { join } = await import("node:path");
    const { createFsStore } = await import("../../../packages/object-store/src/fs.ts");
    const { objectStoreClaim, claimKey } = await import("../pr-overlap/claim.ts");
    const root = mkdtempSync(join(tmpdir(), "claim-"));
    try {
      const claim = objectStoreClaim(createFsStore({ root }));
      const results = await Promise.all([claim("o/r#41", { p: 0.91 }), claim("o/r#41", { p: 0.95 })]);
      expect(results.filter(Boolean)).toHaveLength(1);
      expect(await claim("o/r#41", { p: 0.91 })).toBe(false);
      expect(await claim("o/r#42", { p: 0.91 })).toBe(true);
      expect(claimKey("o/r#41")).not.toContain("o/r");
      const broken = objectStoreClaim({ put: async () => { throw new Error("down"); } } as never);
      await expect(broken("o/r#43", {})).rejects.toThrow("down");
    } finally { rmSync(root, { recursive: true, force: true }); }
  });
});

describe("runner wiring", () => {
  const job = (workspaceId: string) => ({ workspaceId }) as never;
  const output = { result: { analysis: { source: "claude", sessionId: "s", analyzedAt: at(101), title: "", evidence: { references: [] } } } } as never;
  test("the session hook checks only allowed workspaces and never throws", async () => {
    const { overlapSessionHook } = await import("../pr-overlap/hook.ts");
    const counts: Record<string, number> = {};
    let read = 0;
    const { d } = deps({ listPrs: async () => { read++; throw new Error("github down"); } });
    const h = overlapSessionHook({ ...d, repos: ["o/r"] }, counts);
    await h(job("theirs"), output);
    await h(job("ours"), output);
    expect(read).toBe(0);
    await h(job("ours"), { result: null } as never);
    expect(counts.overlap_failed).toBe(1);
  });
  test("the poll warns about a recent duplicate once, reads each repo once a tick, and at most once a minute", async () => {
    const { overlapPollTick, POLL_EVERY_MS } = await import("../pr-overlap/hook.ts");
    let now = T0 + 101 * 60_000, reads = 0;
    const { d, sent } = deps({ now: () => new Date(now), listPrs: async () => { reads++; return [...history, earlier, later]; } });
    const poll = overlapPollTick({ ...d, repos: ["o/r"], workspaceId: "ours" });
    const counts: Record<string, number> = {};
    await poll(counts);
    expect(sent).toHaveLength(1); expect(reads).toBe(1);
    await poll(counts); expect(reads).toBe(1);
    now += POLL_EVERY_MS; await poll(counts);
    expect(reads).toBe(2); expect(sent).toHaveLength(1); expect(counts.overlap_duplicate).toBeGreaterThan(0);
    const failing = overlapPollTick({ ...d, listPrs: async () => { throw new Error("x"); }, repos: ["o/r"], workspaceId: "ours" });
    const c2: Record<string, number> = {}; await failing(c2); expect(c2.overlap_poll_failed).toBe(1);
  });
  test("settings: unset is off; set must be complete and valid; secrets never in errors", async () => {
    const { overlapAlertsSettings, overlapAlertsFromEnv } = await import("../pr-overlap/config.ts");
    expect(overlapAlertsSettings({})).toBeNull();
    expect(overlapAlertsSettings({ OVERLAP_ALERTS_WORKSPACES: " " })).toBeNull();
    const env = { OVERLAP_ALERTS_WORKSPACES: "w1", OVERLAP_ALERTS_POLL_WORKSPACE: "w1", OVERLAP_ALERTS_REPOS: "o/r,o/s", OVERLAP_ALERTS_RECIPIENT: "k",
      OVERLAP_ALERTS_RELAYCAST_API: "https://relay.example", OVERLAP_ALERTS_RELAYCAST_TOKEN: "sekrit-token", OVERLAP_ALERTS_GITHUB_APP_ID: "1", OVERLAP_ALERTS_GITHUB_INSTALLATION_ID: "2", OVERLAP_ALERTS_GITHUB_APP_KEY: "sekrit-key" };
    expect(overlapAlertsSettings(env)).toMatchObject({ repos: ["o/r", "o/s"], model: "gpt-5.6-luna" });
    for (const bad of [{ OVERLAP_ALERTS_POLL_WORKSPACE: "w2" }, { OVERLAP_ALERTS_REPOS: "o/r; x" }, { OVERLAP_ALERTS_RELAYCAST_API: "http://relay.example" }, { OVERLAP_ALERTS_GITHUB_APP_ID: "abc" }, { OVERLAP_ALERTS_RELAYCAST_TOKEN: undefined }, { OVERLAP_ALERTS_RECIPIENT: "" }]) {
      let msg = "";
      try { overlapAlertsSettings({ ...env, ...bad }); } catch (e) { msg = (e as Error).message; }
      expect(msg).toContain("overlap alerts refused");
      expect(msg).not.toContain("sekrit");
    }
    expect(() => overlapAlertsFromEnv(env, { store: {} as never, transport: null })).toThrow("model");
    expect(overlapAlertsFromEnv({}, { store: {} as never, transport: null })).toBeNull();
  });
});

describe("bounded work", () => {
  test("the session hook never looks up a repository outside the configured list", async () => {
    const { overlapSessionHook } = await import("../pr-overlap/hook.ts");
    const counts: Record<string, number> = {};
    let read = 0;
    const { d } = deps({ listPrs: async () => { read++; return []; } });
    const ref = { kind: "tool-call", id: "c1", summary: "Bash: gh pr create", detail: JSON.stringify({ command: "gh pr create --fill" }), at: at(100) };
    const res = { kind: "tool-result", id: "r1", toolCallId: "c1", summary: "https://github.com/x/elsewhere/pull/5", detail: "", at: at(100) };
    const output = { result: { analysis: { source: "claude", sessionId: "s", analyzedAt: at(101), title: "", evidence: { references: [ref, res] } } } } as never;
    await overlapSessionHook({ ...d, repos: ["o/r"] }, counts)({ workspaceId: "ours" } as never, output);
    expect(read).toBe(0);
    expect(counts.overlap_other_repo).toBe(1);
  });
  test("end to end: a session's own gh pr create that collides is warned about once", async () => {
    const { overlapSessionHook } = await import("../pr-overlap/hook.ts");
    const counts: Record<string, number> = {};
    const { d, sent } = deps();
    const refs = [
      { kind: "tool-call", id: "c1", summary: "Bash", detail: JSON.stringify({ command: "gh pr create --fill" }), at: at(100) },
      { kind: "tool-result", id: "r1", toolCallId: "c1", summary: "https://github.com/O/R/pull/41", detail: "", at: at(100) },
    ];
    const output = { result: { analysis: { source: "claude", sessionId: "s", analyzedAt: at(101), title: "", evidence: { references: refs } } } } as never;
    const h = overlapSessionHook({ ...d, repos: ["O/R"] }, counts);
    await h({ workspaceId: "ours" } as never, output);
    await h({ workspaceId: "ours" } as never, output);
    expect(sent.map((a) => [a.later.number, a.earlier.number, a.via])).toEqual([[41, 40, "session"]]);
    expect(counts).toMatchObject({ overlap_warned: 1, overlap_duplicate: 1 });
  });
  test("closed history fills over several calls, open ones always read, incomplete history left out of rarity", async () => {
    const { BACKFILL_PER_CALL } = await import("../pr-overlap/github.ts");
    const closed = Array.from({ length: BACKFILL_PER_CALL + 10 }, (_, i) => ({ number: i + 1, html_url: `https://github.com/o/r/pull/${i + 1}`, title: "c", body: "", created_at: at(i), updated_at: at(i), closed_at: at(i + 1), state: "closed" }));
    const open = { number: 999, html_url: "https://github.com/o/r/pull/999", title: "t", body: "", created_at: at(200), updated_at: at(200), closed_at: null, state: "open" };
    let files = 0;
    const fake = (async (url: string) => {
      const u = new URL(url);
      if (u.pathname.endsWith("/files")) { files++; return Response.json([{ filename: "a.ts" }]); }
      if (u.searchParams.get("state") === "open") return Response.json([open]);
      return Response.json(u.searchParams.get("page") === "1" ? [...closed, open] : []);
    }) as unknown as typeof fetch;
    const list = githubPrs(async () => "t", fake);
    const first = await list("o/r");
    expect(files).toBe(BACKFILL_PER_CALL + 1);
    expect(first.find((p) => p.number === 999)!.filesComplete).toBe(true);
    expect(first.filter((p) => !p.filesComplete)).toHaveLength(10);
    await list("o/r");
    expect(files).toBe(BACKFILL_PER_CALL + 11);
  });
  test("the poll stops starting repositories when out of time", async () => {
    const { overlapPollTick, POLL_BUDGET_MS } = await import("../pr-overlap/hook.ts");
    let now = T0, reads = 0;
    const { d } = deps({ now: () => new Date(now), listPrs: async () => { reads++; now += POLL_BUDGET_MS + 1; return []; } });
    const counts: Record<string, number> = {};
    await overlapPollTick({ ...d, repos: ["o/a", "o/b", "o/c"], workspaceId: "ours" })(counts);
    expect(reads).toBe(1); expect(counts.overlap_poll_out_of_time).toBe(1);
  });
});
