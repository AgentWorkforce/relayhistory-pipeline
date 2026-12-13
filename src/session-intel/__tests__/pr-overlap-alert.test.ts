import { describe, expect, test } from "bun:test";
import { generateKeyPairSync, createVerify } from "node:crypto";
import { alertKey, checkOpened, LATE_MS, LEASE_MS, WARN_AT, type Alert, type AlertDeps, type ForgePr, type NotifyOutcome, type RecordStore } from "../pr-overlap/alert.ts";
import { alertDm, relaycastNotify, TITLE_MAX } from "../pr-overlap/notify.ts";
import { modelJudge } from "../pr-overlap/model-judge.ts";
import { appJwt, githubPrs, installationToken } from "../pr-overlap/github.ts";
import { openedBySession } from "../pr-overlap/opened.ts";
import { overlapTick, POLL_EVERY_MS } from "../pr-overlap/hook.ts";

const T0 = Date.UTC(2026, 10, 1);
const at = (min: number) => new Date(T0 + min * 60_000).toISOString();
const fpr = (number: number, min: number, title: string, files: string[], over: Partial<ForgePr> = {}): ForgePr =>
  ({ number, url: `https://github.com/o/r/pull/${number}`, title, body: `${title} details`, files, createdAt: at(min), closedAt: null, filesComplete: true, ...over });
const history = Array.from({ length: 20 }, (_, i) => fpr(i + 1, i, `unrelated change${i} topic${String.fromCharCode(97 + i)}`, [`src/topic${i}.ts`], { closedAt: at(i + 1) }));
const earlier = fpr(40, 50, "Retry failed webhooks with backoff", ["src/webhooks.ts"]);
const later = fpr(41, 100, "Retry failed webhooks with backoff", ["src/webhooks.ts"]);
const live = () => new AbortController().signal;

function memoryRecords(): RecordStore & { keys: Map<string, Record<string, unknown>> } {
  const keys = new Map<string, Record<string, unknown>>();
  return { keys, create: async (k, r) => (keys.has(k) ? false : (keys.set(k, r), true)), read: async (k) => keys.get(k) ?? null };
}
function deps(over: Partial<AlertDeps> = {}, prs: ForgePr[] = [...history, earlier, later]) {
  const records = memoryRecords(), sent: Alert[] = [], judged: string[] = [];
  const d: AlertDeps = {
    allowed: (w) => w === "ours",
    listPrs: async () => prs,
    judge: async (t) => { judged.push(t); return { p: 0.95, why: "same retry change" }; },
    records,
    notify: async (a) => { sent.push(a); return { outcome: "sent" }; },
    now: () => new Date(T0 + 101 * 60_000),
    ...over,
  };
  return { d, records, sent, judged };
}
const opened = { repo: "o/r", number: 41, seenAt: at(100), via: "session" as const };

describe("checkOpened", () => {
  test("warns once about a duplicate, whichever trigger comes second", async () => {
    const { d, sent, judged } = deps();
    expect(await checkOpened(opened, "ours", d, live())).toMatchObject({ status: "warned", alert: { earlier: { number: 40 }, later: { number: 41 }, via: "session" }, notify: { outcome: "sent" } });
    expect(await checkOpened({ ...opened, via: "github" }, "ours", d, live())).toEqual({ status: "delivered-already" });
    expect(sent).toHaveLength(1); expect(judged).toHaveLength(1);
  });
  test("any other workspace reads nothing and is never warned", async () => {
    let read = false;
    const { d, sent } = deps({ listPrs: async () => { read = true; return []; } });
    expect(await checkOpened(opened, "theirs", d, live())).toEqual({ status: "not-allowed" });
    expect(read).toBe(false); expect(sent).toHaveLength(0);
  });
  test("a verdict is reused: below the bar is judged once and never sent", async () => {
    const { d, sent, judged } = deps({ judge: async (t) => { judged.push(t); return { p: WARN_AT - 0.01, why: "planned" }; } });
    expect((await checkOpened(opened, "ours", d, live())).status).toBe("judged-no");
    expect((await checkOpened(opened, "ours", d, live())).status).toBe("judged-no");
    expect(judged).toHaveLength(1); expect(sent).toHaveLength(0);
  });
  test("delivery outcomes are reported as they are: 429 and failures are not warnings and are retried after the lease", async () => {
    let now = T0 + 101 * 60_000;
    const outcomes: NotifyOutcome[] = [{ outcome: "rate-limited", status: 429 }, { outcome: "failed", status: 500 }, { outcome: "sent" }];
    const calls: Alert[] = [];
    const { d, judged } = deps({ now: () => new Date(now), notify: async (a) => { calls.push(a); return outcomes.shift()!; } });
    expect(await checkOpened(opened, "ours", d, live())).toMatchObject({ status: "rate-limited", notify: { status: 429 } });
    now += 61_000; // a new minute, but the failed holder's lease is still live
    expect(await checkOpened(opened, "ours", d, live())).toEqual({ status: "delivery-in-flight" });
    now += LEASE_MS;
    expect(await checkOpened(opened, "ours", d, live())).toMatchObject({ status: "notify-failed", notify: { status: 500 } });
    now += LEASE_MS + 1;
    expect((await checkOpened(opened, "ours", d, live())).status).toBe("warned");
    now += LEASE_MS + 1;
    expect((await checkOpened(opened, "ours", d, live())).status).toBe("delivered-already");
    expect(calls).toHaveLength(3); expect(judged).toHaveLength(1);
  });
  test("two triggers with the judge held in flight: one judge call, one send", async () => {
    let release!: () => void;
    const gate = new Promise<void>((r) => { release = r; });
    let judgeCalls = 0;
    const { d, sent } = deps({ judge: async () => { judgeCalls++; await gate; return { p: 0.95, why: "dup" }; } });
    const first = checkOpened(opened, "ours", d, live());
    await new Promise((r) => setTimeout(r, 10));
    expect(await checkOpened({ ...opened, via: "github" }, "ours", d, live())).toEqual({ status: "judge-in-flight" });
    release();
    expect((await first).status).toBe("warned");
    expect(await checkOpened({ ...opened, via: "github" }, "ours", d, live())).toEqual({ status: "delivered-already" });
    expect(judgeCalls).toBe(1); expect(sent).toHaveLength(1);
  });
  test("two triggers with the send held in flight across a minute boundary: one send", async () => {
    let now = T0 + 101 * 60_000 + 59_000;
    let release!: () => void;
    const gate = new Promise<void>((r) => { release = r; });
    let sends = 0;
    const { d } = deps({ now: () => new Date(now), notify: async () => { sends++; await gate; return { outcome: "sent" }; } });
    const first = checkOpened(opened, "ours", d, live());
    await new Promise((r) => setTimeout(r, 10));
    now += 2_000; // crosses into the next minute while the first send is in flight
    expect(await checkOpened({ ...opened, via: "github" }, "ours", d, live())).toEqual({ status: "delivery-in-flight" });
    release();
    expect((await first).status).toBe("warned");
    now += LEASE_MS + 1;
    expect(await checkOpened({ ...opened, via: "github" }, "ours", d, live())).toEqual({ status: "delivered-already" });
    expect(sends).toBe(1);
  });
  test("racing triggers started together: one judge call, one send", async () => {
    const { d, sent, judged } = deps();
    const both = await Promise.all([checkOpened(opened, "ours", d, live()), checkOpened({ ...opened, via: "github" }, "ours", d, live())]);
    expect(both.map((r) => r.status).sort()).toEqual(["judge-in-flight", "warned"]);
    expect(sent).toHaveLength(1); expect(judged).toHaveLength(1);
  });
  test("a verdict belongs to its pair: a changed best candidate is judged once on its own", async () => {
    const { d, records, judged } = deps();
    await records.create(`${alertKey("o/r", 41)}/verdict/39`, { earlier: 39, p: 0.1, why: "other pair" });
    expect((await checkOpened(opened, "ours", d, live())).status).toBe("warned");
    expect(judged).toHaveLength(1);
    expect(records.keys.has(`${alertKey("o/r", 41)}/verdict/40`)).toBe(true);
  });
  test("a failed judge is retried after its lease, never while it is live", async () => {
    let now = T0 + 101 * 60_000, n = 0;
    const { d, sent } = deps({ now: () => new Date(now), judge: async () => (n++ === 0 ? null : { p: 0.95, why: "dup" }) });
    expect((await checkOpened(opened, "ours", d, live())).status).toBe("judge-failed");
    expect((await checkOpened(opened, "ours", d, live())).status).toBe("judge-in-flight");
    now += LEASE_MS + 1;
    expect((await checkOpened(opened, "ours", d, live())).status).toBe("warned");
    expect(n).toBe(2); expect(sent).toHaveLength(1);
  });
  test("an aborted deadline stops before judging or sending", async () => {
    const c = new AbortController(); c.abort();
    const { d, sent, judged } = deps();
    expect(await checkOpened(opened, "ours", d, c.signal)).toEqual({ status: "out-of-time" });
    expect(sent).toHaveLength(0); expect(judged).toHaveLength(0);
  });
  test("a judge that loses the verdict create defers to the durable answer: a local HIGH over a stored LOW sends nothing", async () => {
    const verdictKey = `${alertKey("o/r", 41)}/verdict/40`;
    let notifies = 0;
    const { d, records } = deps({
      // While this holder judges (say its lease lapsed), another holder stores LOW first.
      judge: async () => { await records.create(verdictKey, { earlier: 40, p: 0.2, why: "planned follow-up" }); return { p: 0.99, why: "dup" }; },
      notify: async () => { notifies++; return { outcome: "sent" }; },
    });
    expect(await checkOpened(opened, "ours", d, live())).toEqual({ status: "judged-no", p: 0.2 });
    expect(notifies).toBe(0);
    expect(records.keys.has(`${alertKey("o/r", 41)}/delivered`)).toBe(false);
    expect(records.keys.get(verdictKey)).toMatchObject({ p: 0.2 });
    // and every later trigger keeps the durable LOW
    expect(await checkOpened({ ...opened, via: "github" }, "ours", d, live())).toEqual({ status: "judged-no", p: 0.2 });
    expect(notifies).toBe(0);
  });
  test("a lost verdict create whose winner is unreadable warns no one", async () => {
    const verdictKey = `${alertKey("o/r", 41)}/verdict/40`;
    let notifies = 0;
    const { d, records } = deps({
      judge: async () => { await records.create(verdictKey, { earlier: 40, p: "garbled" }); return { p: 0.99, why: "dup" }; },
      notify: async () => { notifies++; return { outcome: "sent" }; },
    });
    expect(await checkOpened(opened, "ours", d, live())).toEqual({ status: "judge-failed" });
    expect(notifies).toBe(0);
    expect(records.keys.has(`${alertKey("o/r", 41)}/delivered`)).toBe(false);
  });
  test("a judge answer that arrives after the deadline is never stored, so a later trigger cannot see it", async () => {
    let now = T0 + 101 * 60_000;
    const verdictKey = `${alertKey("o/r", 41)}/verdict/40`;
    const answers = [{ p: 0.99, why: "dup" }, { p: 0.2, why: "planned follow-up" }];
    const ctl = new AbortController();
    let notifies = 0;
    const { d, records } = deps({
      now: () => new Date(now),
      judge: async () => { const v = answers.shift()!; if (v.p > WARN_AT) ctl.abort(); return v; },
      notify: async () => { notifies++; return { outcome: "sent" }; },
    });
    expect(await checkOpened(opened, "ours", d, ctl.signal)).toEqual({ status: "out-of-time" });
    expect(records.keys.has(verdictKey)).toBe(false);
    expect(notifies).toBe(0);
    now += LEASE_MS + 1; // the aborted holder's judge lease lapses; a later trigger judges afresh
    expect(await checkOpened({ ...opened, via: "github" }, "ours", d, live())).toEqual({ status: "judged-no", p: 0.2 });
    expect(records.keys.get(verdictKey)).toMatchObject({ p: 0.2 });
    expect(notifies).toBe(0);
    expect(records.keys.has(`${alertKey("o/r", 41)}/delivered`)).toBe(false);
  });
  test("an unrelated pair is never judged", async () => {
    const { d, judged } = deps({}, [...history, fpr(40, 50, "Dark theme toggle", ["src/theme.ts"]), later]);
    expect(await checkOpened(opened, "ours", d, live())).toEqual({ status: "below-cutoff" });
    expect(judged).toHaveLength(0);
  });
  test("late, partial, alone and unknown pull requests are not warned about", async () => {
    expect((await checkOpened(opened, "ours", deps({ now: () => new Date(T0 + 100 * 60_000 + LATE_MS + 1) }).d, live())).status).toBe("late");
    expect((await checkOpened(opened, "ours", deps({}, [...history, earlier, { ...later, filesComplete: false }]).d, live())).status).toBe("partial");
    expect((await checkOpened(opened, "ours", deps({}, [...history, later]).d, live())).status).toBe("alone");
    expect((await checkOpened({ ...opened, number: 99 }, "ours", deps().d, live())).status).toBe("unknown-pr");
  });
  test("only pull requests open when the later one opened are compared", async () => {
    const closed = { ...earlier, closedAt: at(90) }, after = { ...earlier, number: 42, createdAt: at(105) };
    expect((await checkOpened(opened, "ours", deps({}, [...history, closed, after, later]).d, live())).status).toBe("alone");
  });
  test("an earlier PR with an incomplete file list is never ranked: alone, no judge call, no send, no records", async () => {
    const partial = { ...earlier, filesComplete: false };
    const { d, judged, sent, records } = deps({}, [...history, partial, later]);
    expect((await checkOpened(opened, "ours", d, live())).status).toBe("alone");
    expect(judged).toHaveLength(0); expect(sent).toHaveLength(0);
    expect(records.keys.size).toBe(0);
    expect(await records.read(`${alertKey("o/r", 41)}/delivered`)).toBeNull();
  });
  test("mixed: the partial candidate would win unfiltered, but the complete one is the pair judged and sent", async () => {
    const { best, Rarity } = await import("../pr-overlap/score.ts");
    const partial = { ...earlier, filesComplete: false };
    const complete = fpr(39, 45, "Retry failed webhooks with exponential backoff", ["src/webhooks.ts"]);
    const rarity = new Rarity();
    for (const p of history) rarity.add(p);
    // Unfiltered, the identical partial #40 outranks the complete #39.
    const unfiltered = best(later, [complete, partial], rarity)!;
    expect(unfiltered.number).toBe(40);
    expect(best(later, [complete], rarity)!.score).toBeGreaterThanOrEqual((await import("../pr-overlap/score.ts")).CANDIDATE_CUTOFF);
    const { d, judged, sent, records } = deps({}, [...history, complete, partial, later]);
    expect(await checkOpened(opened, "ours", d, live())).toMatchObject({ status: "warned", alert: { earlier: { number: 39 }, later: { number: 41 } } });
    expect(judged).toHaveLength(1);
    expect(JSON.parse(judged[0]!.split("\n\n").at(-1)!).earlier.title).toBe("Retry failed webhooks with exponential backoff");
    expect(sent.map((a) => a.earlier.number)).toEqual([39]);
    expect(records.keys.has(`${alertKey("o/r", 41)}/verdict/39`)).toBe(true);
    expect(records.keys.has(`${alertKey("o/r", 41)}/verdict/40`)).toBe(false);
    expect(await records.read(`${alertKey("o/r", 41)}/delivered`)).toMatchObject({ earlier: 39 });
  });
  test("two duplicates opened in the same second: the higher number warns about the lower, never the reverse", async () => {
    const a = fpr(40, 100, "Retry failed webhooks with backoff", ["src/webhooks.ts"]);
    const b = fpr(41, 100, "Retry failed webhooks with backoff", ["src/webhooks.ts"]);
    expect(a.createdAt).toBe(b.createdAt);
    expect(await checkOpened({ ...opened, number: 41 }, "ours", deps({}, [...history, a, b]).d, live())).toMatchObject({ status: "warned", alert: { later: { number: 41 }, earlier: { number: 40 } } });
    expect((await checkOpened({ ...opened, number: 40 }, "ours", deps({}, [...history, a, b]).d, live())).status).toBe("alone");
  });
  test("the later one naming the earlier means its author already knows", async () => {
    expect((await checkOpened(opened, "ours", deps({}, [...history, earlier, { ...later, body: "follow-up to #40" }]).d, live())).status).toBe("alone");
  });
  test("record keys ignore case", () => expect(alertKey("O/R", 4)).toBe(alertKey("o/r", 4)));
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
  test("the caller's deadline aborts the request", async () => {
    let signal: AbortSignal | undefined;
    const c = new AbortController();
    const n = relaycastNotify({ apiBase: "https://relay.example", recipient: "k", token: () => "t", fetch: (async (_u: string, init: RequestInit) => { signal = init.signal!; c.abort(); signal.throwIfAborted(); return new Response("{}"); }) as unknown as typeof fetch });
    expect(await n(alert, c.signal)).toEqual({ outcome: "failed" });
    expect(signal!.aborted).toBe(true);
  });
});

describe("model judge", () => {
  test("parses the model's verdict; any provider error, or an aborted deadline, is no verdict", async () => {
    const seen: unknown[] = [];
    const good = modelJudge({ complete: async (r) => { seen.push(r); return { outputText: '{"p":0.93,"why":"dup"}', inputTokens: 1, outputTokens: 1, providerRequestId: null }; } });
    expect(await good("x")).toEqual({ p: 0.93, why: "dup" });
    expect(seen[0]).toMatchObject({ model: "gpt-5.6-luna", input: "x", store: false, timeoutMs: 30_000 });
    expect(await modelJudge({ complete: async () => { throw new Error("down"); } })("x")).toBeNull();
    expect(await modelJudge({ complete: async () => ({ outputText: "yes", inputTokens: 1, outputTokens: 1, providerRequestId: null }) })("x")).toBeNull();
    const c = new AbortController(); c.abort();
    expect(await good("x", c.signal)).toBeNull(); expect(seen).toHaveLength(1);
  });
});

type Raw = { number: number; html_url: string; title: string; body: string | null; created_at: string; updated_at: string; closed_at: string | null; state: string };
const raw = (number: number, min: number, state: "open" | "closed", over: Partial<Raw> = {}): Raw =>
  ({ number, html_url: `https://github.com/o/r/pull/${number}`, title: `t${number}`, body: "", created_at: at(min), updated_at: at(min), closed_at: state === "closed" ? at(min + 1) : null, state, ...over });

describe("github", () => {
  const { privateKey, publicKey } = generateKeyPairSync("rsa", { modulusLength: 2048 });
  const pem = privateKey.export({ type: "pkcs8", format: "pem" }).toString();
  test("the app JWT is RS256, signed by the app key, issued by the app", () => {
    const [h, p, s] = appJwt("123", pem, new Date(T0)).split(".");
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
      if (u.searchParams.get("state") === "open") return Response.json([raw(7, 0, "open", { body: null })]);
      return Response.json(u.searchParams.get("page") === "1" ? [raw(6, 0, "closed"), raw(7, 0, "open", { body: null })] : []);
    }) as unknown as typeof fetch;
    const list = githubPrs(async () => "t", fake);
    const prs = await list("o/r");
    expect(prs.find((p) => p.number === 7)).toMatchObject({ filesComplete: true, body: "" });
    expect(prs.find((p) => p.number === 7)!.files).toHaveLength(103);
    await list("o/r");
    expect(fileCalls.filter((p) => p.includes("/6/"))).toHaveLength(1);
    await expect(list("o/r; rm")).rejects.toThrow();
  });
  test("a PR remembered as open that has since closed outside page 1 is dropped, never reported open", async () => {
    // Hourly history: page 1 holds 100 newer PRs, page 2 holds #5, open at the time.
    let fiveOpen = true;
    const page1 = Array.from({ length: 100 }, (_, i) => raw(200 + i, 100 + i, "closed"));
    const fake = (async (url: string) => {
      const u = new URL(url);
      if (u.pathname.endsWith("/files")) return Response.json([{ filename: "a.ts" }]);
      if (u.searchParams.get("state") === "open") return Response.json(fiveOpen ? [raw(5, 0, "open")] : []);
      const page = u.searchParams.get("page");
      return Response.json(page === "1" ? page1 : page === "2" ? [raw(5, 0, "open")] : []);
    }) as unknown as typeof fetch;
    const list = githubPrs(async () => "t", fake, () => T0);
    expect((await list("o/r")).find((p) => p.number === 5)).toMatchObject({ closedAt: null });
    fiveOpen = false;
    expect((await list("o/r")).find((p) => p.number === 5)).toBeUndefined();
  });
  test("closed history fills over several calls; open ones are always read", async () => {
    const { BACKFILL_PER_CALL } = await import("../pr-overlap/github.ts");
    const closed = Array.from({ length: BACKFILL_PER_CALL + 10 }, (_, i) => raw(i + 1, i, "closed"));
    let files = 0;
    const fake = (async (url: string) => {
      const u = new URL(url);
      if (u.pathname.endsWith("/files")) { files++; return Response.json([{ filename: "a.ts" }]); }
      if (u.searchParams.get("state") === "open") return Response.json([raw(999, 200, "open")]);
      return Response.json(u.searchParams.get("page") === "1" ? [...closed, raw(999, 200, "open")] : []);
    }) as unknown as typeof fetch;
    const list = githubPrs(async () => "t", fake);
    const first = await list("o/r");
    expect(files).toBe(BACKFILL_PER_CALL + 1);
    expect(first.find((p) => p.number === 999)!.filesComplete).toBe(true);
    expect(first.filter((p) => !p.filesComplete)).toHaveLength(10);
    await list("o/r");
    expect(files).toBe(BACKFILL_PER_CALL + 11);
  });
  test("an aborted deadline stops the reads", async () => {
    let calls = 0;
    const c = new AbortController();
    const fake = (async (_u: string, init: RequestInit) => { calls++; c.abort(); init.signal!.throwIfAborted(); return Response.json([]); }) as unknown as typeof fetch;
    await expect(githubPrs(async () => "t", fake)("o/r", c.signal)).rejects.toThrow();
    expect(calls).toBe(1);
  });
});

describe("session trigger", () => {
  test("only pull requests the session built, once each", () => {
    const built = (ref: string | null, kind = "pr") => ({ id: ref ?? "x", kind, what: "", ref, at: at(3), session: { source: "claude", sessionId: "s" }, outcomeId: null, evidence: [] });
    const got = openedBySession({ source: "claude", sessionId: "s", analyzedAt: at(9), built: [built("https://github.com/O/R/pull/41"), built("https://github.com/o/r/pull/41"), built("abc123", "commit"), built(null), built("https://example.com/o/r/pull/1")] as never });
    expect(got).toEqual([{ repo: "o/r", number: 41, seenAt: at(3), via: "session", session: { source: "claude", sessionId: "s" } }]);
  });
});

describe("records", () => {
  test("create-only, first writer wins, reads round-trip, missing is null, store failures throw", async () => {
    const { mkdtempSync, rmSync } = await import("node:fs");
    const { tmpdir } = await import("node:os");
    const { join } = await import("node:path");
    const { createFsStore } = await import("../../../packages/object-store/src/fs.ts");
    const { objectStoreRecords, recordKey, RECORD_PREFIX } = await import("../pr-overlap/claim.ts");
    const root = mkdtempSync(join(tmpdir(), "records-"));
    try {
      const r = objectStoreRecords(createFsStore({ root }));
      const results = await Promise.all([r.create("o/r#41/verdict", { p: 0.91 }), r.create("o/r#41/verdict", { p: 0.95 })]);
      expect(results.filter(Boolean)).toHaveLength(1);
      expect(await r.create("o/r#41/verdict", { p: 0.5 })).toBe(false);
      expect([0.91, 0.95]).toContain((await r.read("o/r#41/verdict"))!.p as number);
      expect(await r.read("o/r#42/verdict")).toBeNull();
      expect(recordKey("o/r#41/verdict")).not.toContain("o/r");
      expect(recordKey("o/r#41/verdict").startsWith(RECORD_PREFIX)).toBe(true);
      const broken = objectStoreRecords({ put: async () => { throw new Error("down"); }, get: async () => { throw new Error("down"); } } as never);
      await expect(broken.create("k", {})).rejects.toThrow("down");
      await expect(broken.read("k")).rejects.toThrow("down");
    } finally { rmSync(root, { recursive: true, force: true }); }
  });
});

const sessionOutput = (repo: string, n: number) => ({ result: { analysis: { source: "claude", sessionId: "s", analyzedAt: at(101), title: "", evidence: { references: [
  { kind: "tool-call", id: "c1", summary: "Bash", detail: JSON.stringify({ command: "gh pr create --fill" }), at: at(100) },
  { kind: "tool-result", id: "r1", toolCallId: "c1", summary: `https://github.com/${repo}/pull/${n}`, detail: "", at: at(100) },
] } } } }) as never;

describe("tick", () => {
  const tickOf = (d: AlertDeps, counts: Record<string, number>, budget?: number, repos = ["o/r"], state = { last: -Infinity }) =>
    overlapTick({ ...d, repos, pollWorkspace: "ours" }, counts, state, budget);
  test("the session hook: allowed workspaces only, configured repos only, never throws", async () => {
    const counts: Record<string, number> = {};
    let read = 0;
    const { d } = deps({ listPrs: async () => { read++; return []; } });
    const t = tickOf(d, counts);
    await t.session({ workspaceId: "theirs" } as never, sessionOutput("o/r", 41));
    await t.session({ workspaceId: "ours" } as never, sessionOutput("x/elsewhere", 5));
    expect(read).toBe(0); expect(counts.overlap_other_repo).toBe(1);
    await t.session({ workspaceId: "ours" } as never, { result: null } as never);
    expect(counts.overlap_failed).toBe(1);
  });
  test("end to end: a session's own gh pr create that collides is warned about once, the poll then finds it delivered", async () => {
    const counts: Record<string, number> = {};
    const { d, sent } = deps();
    const t = tickOf(d, counts);
    await t.session({ workspaceId: "ours" } as never, sessionOutput("O/R", 41));
    await t.poll();
    expect(sent.map((a) => [a.later.number, a.earlier.number, a.via])).toEqual([[41, 40, "session"]]);
    expect(counts).toMatchObject({ overlap_warned: 1, "overlap_delivered-already": 1 });
  });
  test("the poll reads each repo once a tick and runs at most once a minute", async () => {
    let now = T0 + 101 * 60_000, reads = 0;
    const state = { last: -Infinity };
    const { d } = deps({ now: () => new Date(now), listPrs: async () => { reads++; return [...history, earlier, later]; } });
    await tickOf(d, {}, undefined, ["o/r"], state).poll();
    await tickOf(d, {}, undefined, ["o/r"], state).poll();
    expect(reads).toBe(1);
    now += POLL_EVERY_MS;
    await tickOf(d, {}, undefined, ["o/r"], state).poll();
    expect(reads).toBe(2);
    const c2: Record<string, number> = {};
    await tickOf({ ...d, listPrs: async () => { throw new Error("x"); } }, c2).poll();
    expect(c2.overlap_poll_failed).toBe(1);
  });
  test("one slow repository cannot hold the tick past its budget, even if it ignores the signal", async () => {
    const counts: Record<string, number> = {};
    const { d, sent } = deps({ listPrs: (repo) => (repo === "o/slow" ? new Promise<ForgePr[]>(() => {}) : Promise.resolve([...history, earlier, later])) });
    const started = Date.now();
    await tickOf(d, counts, 200, ["o/slow", "o/r"]).poll();
    expect(Date.now() - started).toBeLessThan(2_000);
    expect(counts["overlap_out-of-time"]).toBeGreaterThan(0);
    // The healthy repository still got its own slice.
    expect(sent).toHaveLength(1);
  });
  test("fair progress: a repository that stalls on every poll never starves a later healthy one", async () => {
    let now = T0 + 101 * 60_000;
    const state = { last: -Infinity };
    const checked: string[] = [];
    const { d, sent } = deps({ now: () => new Date(now), listPrs: (repo) => { checked.push(repo); return repo === "o/slow" ? new Promise<ForgePr[]>(() => {}) : Promise.resolve([...history, earlier, later]); } });
    // Both orders: the stalling repository first (this minute) and second (the next), each poll on a fresh tick.
    const counts: Record<string, number> = {};
    await tickOf(d, counts, 300, ["o/slow", "o/r"], state).poll();
    expect(sent).toHaveLength(1);
    expect(counts["overlap_out-of-time"]).toBeGreaterThan(0);
    now += POLL_EVERY_MS;
    const c2: Record<string, number> = {};
    await tickOf(d, c2, 300, ["o/slow", "o/r"], state).poll();
    expect(c2["overlap_delivered-already"]).toBe(1);
    expect(checked.filter((r) => r === "o/r").length).toBeGreaterThanOrEqual(2);
  });
  test("the rotation holds across cold starts: the first repository follows the clock, not process state", async () => {
    const order = async (minute: number) => {
      const seen: string[] = [];
      const { d } = deps({ now: () => new Date(minute * POLL_EVERY_MS), listPrs: async (repo) => { seen.push(repo); return []; } });
      await tickOf(d, {}, 300, ["o/a", "o/b", "o/c"], { last: -Infinity }).poll();
      return seen;
    };
    expect(await order(30_000_000)).toEqual(await order(30_000_000));
    expect((await order(30_000_000))[0]).not.toBe((await order(30_000_001))[0]);
  });
  test("a hanging judge or notifier is abandoned at the deadline, and the hook returns so analysis can go on", async () => {
    for (const over of [{ judge: () => new Promise<null>(() => {}) }, { notify: () => new Promise<NotifyOutcome>(() => {}) }] as Partial<AlertDeps>[]) {
      const counts: Record<string, number> = {};
      const { d } = deps(over);
      const t = tickOf(d, counts, 200);
      const started = Date.now();
      await t.session({ workspaceId: "ours" } as never, sessionOutput("o/r", 41));
      await t.session({ workspaceId: "ours" } as never, sessionOutput("o/r", 41));
      await t.poll();
      expect(Date.now() - started).toBeLessThan(2_000);
      expect(counts["overlap_out-of-time"]).toBeGreaterThanOrEqual(2);
    }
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
    expect(() => overlapAlertsSettings({ ...env, OVERLAP_ALERTS_REPOS: Array.from({ length: 13 }, (_, i) => `o/r${i}`).join(",") })).toThrow("too_many_repos");
    expect(() => overlapAlertsFromEnv(env, { store: {} as never, transport: null })).toThrow("model");
    expect(overlapAlertsFromEnv({}, { store: {} as never, transport: null })).toBeNull();
    expect(typeof overlapAlertsFromEnv(env, { store: {} as never, transport: { complete: async () => { throw new Error("x"); } } })!.forTick).toBe("function");
  });
});

describe("analysis tick", () => {
  test("the analysis tick runs only the session hook: no poll, no GitHub read on an idle tick", async () => {
    const { analysisTick, analysisConfig } = await import("../../session-analysis/worker.ts");
    let reads = 0;
    const { d } = deps({ listPrs: async () => { reads++; return []; } });
    const db = { query: async () => ({ rows: [], rowCount: 0 }) } as never;
    const out = await analysisTick({
      config: analysisConfig({ SESSION_ANALYSIS_ENABLED: "true" }), db, store: {} as never, canonical: {} as never,
      transport: { complete: async () => { throw new Error("no model call expected"); } },
      overlap: { forTick: (c) => overlapTick({ ...d, repos: ["o/r"], pollWorkspace: "ours" }, c, { last: -Infinity }, 200) },
    })();
    expect(out).toMatchObject({ idle: 1 });
    expect(reads).toBe(0);
  });
});

describe("Lambda overlap schedule", () => {
  test('{"overlapAlerts": true} runs one poll, never throws, and is a no-op before init when unconfigured', async () => {
    const { createPipelineLambdaHandler } = await import("../../session-pipeline/lambda.ts");
    let polls = 0, inits = 0;
    const rt = { overlapAlerts: { forTick: (c: Record<string, number>) => ({ session: async () => {}, poll: async () => { polls++; c.overlap_warned = 1; } }) } };
    const handler = createPipelineLambdaHandler({ loadRuntime: async () => { inits++; return rt as never; } });
    const saved = process.env.OVERLAP_ALERTS_WORKSPACES;
    try {
      delete process.env.OVERLAP_ALERTS_WORKSPACES;
      expect(await handler({ overlapAlerts: true } as never)).toEqual({ ok: true });
      expect(inits).toBe(0);
      process.env.OVERLAP_ALERTS_WORKSPACES = "w1";
      expect(await handler({ overlapAlerts: true } as never)).toEqual({ ok: true });
      expect(polls).toBe(1);
      const off = createPipelineLambdaHandler({ loadRuntime: async () => ({ overlapAlerts: null }) as never });
      expect(await off({ overlapAlerts: true } as never)).toEqual({ ok: true });
    } finally { if (saved === undefined) delete process.env.OVERLAP_ALERTS_WORKSPACES; else process.env.OVERLAP_ALERTS_WORKSPACES = saved; }
  });
});

describe("GitHub through Nango", () => {
  test("asks Nango for the connection's installation token, caches it to near expiry, never leaks the key", async () => {
    const { nangoInstallationToken } = await import("../pr-overlap/github.ts");
    let now = T0, calls: Array<{ url: string; auth: string }> = [];
    const fake = (async (url: URL, init: RequestInit) => {
      calls.push({ url: String(url), auth: (init.headers as Record<string, string>).Authorization! });
      return Response.json({ credentials: { type: "APP", access_token: `ghs_${calls.length}`, expires_at: new Date(now + 3600_000).toISOString() } });
    }) as unknown as typeof fetch;
    const tok = nangoInstallationToken({ connectionId: "conn-1", secretKey: () => "nango-sekrit", fetch: fake, now: () => new Date(now) });
    expect(await tok()).toBe("ghs_1"); expect(await tok()).toBe("ghs_1");
    expect(calls[0]!.url).toBe("https://api.nango.dev/connection/conn-1?provider_config_key=github-relay");
    expect(calls[0]!.auth).toBe("Bearer nango-sekrit");
    now += 3600_000; expect(await tok()).toBe("ghs_2");
    const refused = nangoInstallationToken({ connectionId: "c", secretKey: () => "nango-sekrit", fetch: (async () => new Response("nango-sekrit", { status: 401 })) as unknown as typeof fetch });
    const err = await refused().catch((e: Error) => e.message);
    expect(err).toContain("401"); expect(err).not.toContain("sekrit");
    const odd = nangoInstallationToken({ connectionId: "c", secretKey: () => "k", fetch: (async () => Response.json({ credentials: {} })) as unknown as typeof fetch });
    await expect(odd()).rejects.toThrow("shape");
    expect(() => nangoInstallationToken({ connectionId: "a/b", secretKey: () => "k" })).toThrow();
    expect(() => nangoInstallationToken({ connectionId: "c", host: "http://x", secretKey: () => "k" })).toThrow();
  });
  test("settings: a Nango connection or an app, exactly one", async () => {
    const { overlapAlertsSettings } = await import("../pr-overlap/config.ts");
    const base = { OVERLAP_ALERTS_WORKSPACES: "w1", OVERLAP_ALERTS_POLL_WORKSPACE: "w1", OVERLAP_ALERTS_REPOS: "o/r", OVERLAP_ALERTS_RECIPIENT: "k", OVERLAP_ALERTS_RELAYCAST_API: "https://relay.example", OVERLAP_ALERTS_RELAYCAST_TOKEN: "t" };
    expect(overlapAlertsSettings({ ...base, OVERLAP_ALERTS_NANGO_CONNECTION_ID: "conn-1", OVERLAP_ALERTS_NANGO_SECRET_KEY: "nk" })!.github).toEqual({ kind: "nango", connectionId: "conn-1", providerConfigKey: "github-relay", secretKey: "nk" });
    expect(() => overlapAlertsSettings({ ...base, OVERLAP_ALERTS_NANGO_CONNECTION_ID: "conn-1" })).toThrow("nango_secret_key");
    expect(() => overlapAlertsSettings({ ...base, OVERLAP_ALERTS_NANGO_CONNECTION_ID: "conn-1", OVERLAP_ALERTS_NANGO_SECRET_KEY: "nk", OVERLAP_ALERTS_GITHUB_APP_ID: "1" })).toThrow("ambiguous");
    expect(() => overlapAlertsSettings(base)).toThrow("github_app_id");
  });
});
