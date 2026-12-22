import { expect, spyOn, test } from "bun:test";
import { handle, type Env } from "../../../packages/session-read-worker/src/index.ts";
import { createReadApi, SESSION_OPEN_SOURCE_MISSING_RETRY_S, type ReadApiDeps } from "../app.ts";
import { CanonicalReadError } from "../canonical.ts";
import { CANONICAL_CURSOR_PREFIX } from "../canonical-events.ts";
import { sessionOpenCanonicalFlag } from "../config.ts";
import { sessionOpenCanonical } from "../lambda.ts";
import type { SearchServiceBinding } from "../../session-pipeline/search-adapter.ts";
import type { SearchIndexAdapter } from "@rhc/search-index/contracts.ts";
import type { Liveness } from "../page.ts";
import { encodeCursor } from "../cursor.ts";

// READ_API_SESSION_OPEN_CANONICAL: a session opens from its canonical objects whatever the search backend,
// the session's age or the index's state.
const tenant = { orgId: "org-a", workspaceId: "ws-a" };
const floor = Date.parse("2026-11-08T22:02:00Z");
const gen = (c: string) => c.repeat(64);
const row = (n: number) => ({ table: "convergence_events", row: { session_id: "new", source: "claude", event_id: `e-${n}`, machine_id: "machine", kind: "history", type: n === 1 ? "user" : "assistant", ts: `2026-12-21T10:00:0${n}.000Z`, content: `live-message-${n}`, user_id: "u" } });

function fixture(opts: { flag?: boolean } = {}) {
  let reads = 0, queries = 0, partials = 0;
  let objects = { rows: [row(2), row(1)], generation: gen("a") };
  // The index has nothing for this session yet and calls it partial: the indexer is behind.
  const state = { async fromMs() { return floor; }, async record() {}, async partials() { partials++; return { sessions: ["new"], overflow: false }; } };
  const adapter: SearchServiceBinding = { index: { backend: "opensearch", async query() { queries++; return { hits: [] }; } } as unknown as SearchIndexAdapter, state };
  // Created after the floor: the old-session path would never take it.
  const liveness: Liveness = { async erased() { return new Set(); }, async sessionStart() { return { pointers: 1, live: 1, createdAtMs: floor + 86_400_000 }; }, async livePointerSessions(_o, _w, ids) { return new Set(ids); } };
  const deps: ReadApiDeps = {
    verify: async () => ({ ...tenant, userId: "u", scopes: ["rth:read"] }), adapter, liveness, completeSinceMs: floor,
    selfhost: { login: async () => { throw Error("not used"); } }, directoryWorkspaces: new Set(["ws-a"]),
    canonicalEvents: { source: async (identity) => { reads++; expect(identity).toEqual({ ...tenant, sessionId: "new", source: "claude" }); return { ...objects, legacyCoverage: null, exists: true }; } },
    ...(opts.flag === false ? {} : { sessionOpenCanonical: true }),
  };
  const get = (suffix = "") => createReadApi(deps).request(`/v1/sessions/new/events?workspace=ws-a&source=claude${suffix}`, { headers: { authorization: "Bearer synthetic" } });
  return { deps, state, liveness, get, setObjects: (o: typeof objects) => { objects = o; }, counts: () => ({ reads, queries, partials }) };
}
const ids = async (r: Response) => ((await r.json()) as any).events.map((e: any) => e.eventId);

test("a new session on a non-postgres backend opens from its objects while the index calls it partial", async () => {
  const f = fixture();
  const res = await f.get();
  expect(res.status).toBe(200);
  expect(await ids(res)).toEqual(["e-1", "e-2"]);
  expect(f.counts()).toEqual({ reads: 1, queries: 0, partials: 0 });
});

test("with READ_API_LAGGING_AS_COMPLETE on too, a canonical-covered open never asks partials and carries no lagging marker", async () => {
  const f = fixture();
  f.deps.laggingMaxAgeMs = 900_000;
  f.state.partials = async () => { throw new Error("a covered open must not ask the index state"); };
  const res = await f.get();
  expect(res.status).toBe(200);
  expect(res.headers.get("X-Sessions-Read-Incomplete")).toBeNull();
  const body = (await res.json()) as any;
  expect(body.incomplete).toBeUndefined();
  expect(body.events.map((e: any) => e.eventId)).toEqual(["e-1", "e-2"]);
  expect(f.counts()).toMatchObject({ reads: 1, queries: 0 });
});

test("without the flag the same session is still refused as session_partial, unchanged", async () => {
  const f = fixture({ flag: false });
  const res = await f.get();
  expect(res.status).toBe(501);
  expect(JSON.stringify(await res.json())).toContain("session_partial");
  expect(f.counts().reads).toBe(0);
});

test("a canonical cursor follows the session as it grows: no source_generation_changed between pages", async () => {
  const f = fixture();
  const first = (await (await f.get("&limit=1")).json()) as any;
  expect(first.events.map((e: any) => e.eventId)).toEqual(["e-1"]);
  expect(first.nextCursor.startsWith(CANONICAL_CURSOR_PREFIX)).toBe(true);
  // An upload lands between pages: a new generation with one more event.
  f.setObjects({ rows: [row(3), row(2), row(1)], generation: gen("b") });
  const second = (await (await f.get(`&limit=1&cursor=${encodeURIComponent(first.nextCursor)}`)).json()) as any;
  expect(second.events.map((e: any) => e.eventId)).toEqual(["e-2"]);
  const third = (await (await f.get(`&limit=1&cursor=${encodeURIComponent(second.nextCursor)}`)).json()) as any;
  expect(third.events.map((e: any) => e.eventId)).toEqual(["e-3"]);
  expect(third.nextCursor).toBeNull();
  expect(f.counts().queries).toBe(0);
});

test("a read the objects cannot answer is a retryable 503, first page or cursor page: the index is never asked", async () => {
  for (const reason of ["deadline", "object_missing", "manifest_mismatch"] as const) {
    const f = fixture();
    f.deps.canonicalEvents!.source = async () => { throw new CanonicalReadError(reason); };
    const res = await f.get();
    expect(res.status, reason).toBe(503);
    expect(res.headers.get("Retry-After"), reason).toBe("1");
    const body = JSON.stringify(await res.json());
    expect(body, reason).toContain(`events_canonical_${reason}`);
    expect(f.counts(), reason).toMatchObject({ queries: 0, partials: 0 });
  }
  // Even when the index could answer, a covered open does not ask it.
  const indexed = fixture();
  indexed.state.partials = async () => ({ sessions: [], overflow: false });
  indexed.deps.canonicalEvents!.source = async () => { throw new CanonicalReadError("deadline"); };
  expect((await indexed.get()).status).toBe(503);
  expect(indexed.counts()).toMatchObject({ queries: 0, partials: 0 });

  const paged = fixture();
  const first = (await (await paged.get("&limit=1")).json()) as any;
  paged.deps.canonicalEvents!.source = async () => { throw new CanonicalReadError("deadline"); };
  const res = await paged.get(`&limit=1&cursor=${encodeURIComponent(first.nextCursor)}`);
  expect(res.status).toBe(503);
  expect(JSON.stringify(await res.json())).toContain("events_canonical_deadline");
  expect(paged.counts()).toMatchObject({ queries: 0, partials: 0 });
});

test("a tenant mismatch or a foreign row never falls back and never shows content", async () => {
  const f = fixture();
  f.deps.canonicalEvents!.source = async () => ({ rows: [{ ...row(1), row: { ...row(1).row, workspace_id: "other" } }], exists: true, generation: gen("a"), legacyCoverage: null });
  const res = await f.get();
  expect(res.status).toBe(501);
  const body = JSON.stringify(await res.json());
  expect(body).toContain("events_canonical_tenant_mismatch");
  expect(body).not.toContain("live-message");
  expect(f.counts().queries).toBe(0);
});

test("erasure after the object read wins; no live pointer is a 404, not the index; an index cursor stays on the index", async () => {
  const erased = fixture();
  erased.liveness.erased = async () => new Set(["claude\u0000new"]);
  const res = await erased.get();
  expect(res.status).toBe(200);
  expect(JSON.stringify(await res.json())).not.toContain("live-message");

  const gone = fixture();
  gone.liveness.sessionStart = async () => ({ pointers: 0, live: 0, createdAtMs: null });
  const missing = await gone.get();
  expect(missing.status).toBe(404);
  expect(JSON.stringify(await missing.json())).toContain("session_source_missing");
  expect(gone.counts()).toMatchObject({ reads: 0, queries: 0, partials: 0 });

  const indexCursor = fixture();
  indexCursor.state.partials = async () => ({ sessions: [], overflow: false });
  const cursor = encodeCursor({ tsMs: floor + 1, sessionId: "new", source: "claude", machineId: "machine", kind: "history", eventId: "e-1" });
  expect((await indexCursor.get(`&cursor=${encodeURIComponent(cursor)}`)).status).toBe(200);
  expect(indexCursor.counts()).toMatchObject({ reads: 0, queries: 1 });
});

test("the flag keeps the allowlist, the service entry and an exact source", async () => {
  const outside = fixture();
  outside.deps.directoryWorkspaces = new Set();
  await outside.get();
  expect(outside.counts().reads).toBe(0);
  const worker = fixture();
  delete worker.deps.selfhost;
  await worker.get();
  expect(worker.counts().reads).toBe(0);
  // No sources reader (startup refuses this; a hand-built app answers 503): never the index.
  const noSource = fixture();
  const unconfigured = await createReadApi(noSource.deps).request("/v1/sessions/new/events?workspace=ws-a", { headers: { authorization: "Bearer synthetic" } });
  expect(unconfigured.status).toBe(503);
  expect(noSource.counts()).toMatchObject({ reads: 0, queries: 0, partials: 0 });
});

test("READ_API_SESSION_OPEN_CANONICAL is strict and served by the self-host service only", () => {
  expect(sessionOpenCanonicalFlag(undefined)).toBe(false);
  expect(sessionOpenCanonicalFlag("")).toBe(false);
  expect(sessionOpenCanonicalFlag("false")).toBe(false);
  expect(sessionOpenCanonicalFlag("true")).toBe(true);
  expect(() => sessionOpenCanonicalFlag("1")).toThrow("READ_API_SESSION_OPEN_CANONICAL");
  expect(() => sessionOpenCanonicalFlag("TRUE")).toThrow(/must be unset/);
  expect(sessionOpenCanonical({ READ_API_SESSION_OPEN_CANONICAL: "true", READ_API_SESSION_SOURCES_ENABLED: "true" }, "service")).toBe(true);
  // Sourceless opens need the pointer-row reader: the flag alone refuses startup.
  expect(() => sessionOpenCanonical({ READ_API_SESSION_OPEN_CANONICAL: "true" }, "service")).toThrow("READ_API_SESSION_SOURCES_ENABLED");
  expect(() => sessionOpenCanonical({ READ_API_SESSION_OPEN_CANONICAL: "true", READ_API_SESSION_SOURCES_ENABLED: "1" }, "service")).toThrow("READ_API_SESSION_SOURCES_ENABLED");
  expect(() => sessionOpenCanonical({ READ_API_SESSION_OPEN_CANONICAL: "true" }, "lambda")).toThrow("self-host service");
  expect(sessionOpenCanonical({}, "lambda")).toBe(false);
});

test("the read Worker refuses READ_API_SESSION_OPEN_CANONICAL: every request 503, the value never logged", async () => {
  const errors = spyOn(console, "error").mockImplementation(() => {});
  try {
    const base = {
      CLICKHOUSE_URL: "https://ch.test.example", CLICKHOUSE_USER: "u", CLICKHOUSE_PASSWORD: "p", CLICKHOUSE_DATABASE: "d",
      READ_API_ORIGIN: "https://read.test.example", READ_API_COMPLETE_SINCE: "epoch",
      RELAYAUTH_JWKS_URL: "https://auth.test.example/jwks", RELAYAUTH_ISSUER: "https://relayauth.dev",
    };
    const ctx = { waitUntil: () => {}, passThroughOnException: () => {} } as never;
    const overrides = { connect: async () => { throw new Error("no database in this test"); }, fetcher: (async () => new Response("{}", { status: 500 })) as never };
    const status = async (value?: string) => (await handle(new Request("https://read.test.example/v1/sessions/s-1/events?workspace=ws"),
      { ...base, ...(value === undefined ? {} : { READ_API_SESSION_OPEN_CANONICAL: value }) } as unknown as Env, ctx, overrides as never)).status;
    for (const value of ["true", "s3cret-value"]) {
      errors.mockClear();
      expect(await status(value)).toBe(503);
      const lines = errors.mock.calls.map((c) => c.map(String).join(" "));
      expect(lines.some((l) => l.includes("missing_READ_API_SESSION_OPEN_CANONICAL"))).toBe(true);
      expect(lines.some((l) => l.includes("s3cret-value"))).toBe(false);
    }
    for (const value of [undefined, "", "false"]) expect(await status(value)).toBe(401);
  } finally { errors.mockRestore(); }
});

test("the index being down never blocks an open: every backend, every session age", async () => {
  const ages = { old: floor - 86_400_000, new: floor + 86_400_000, unknown: null } as const;
  for (const backend of ["postgres", "opensearch", "clickhouse"] as const) {
    for (const [age, createdAtMs] of Object.entries(ages)) {
      const f = fixture();
      f.deps.adapter = { ...f.deps.adapter!, index: { ...f.deps.adapter!.index, backend, async query() { throw new Error("index unavailable"); } } as unknown as SearchIndexAdapter };
      f.state.partials = async () => { throw new Error("index state unavailable"); };
      f.liveness.sessionStart = async () => ({ pointers: 1, live: 1, createdAtMs });
      const res = await f.get();
      expect(res.status, `${backend}/${age}`).toBe(200);
      expect(await ids(res), `${backend}/${age}`).toEqual(["e-1", "e-2"]);
    }
  }
});

// A client that does not know the session's source (an iOS session row the list has not described
// yet) leaves `source` out: the open resolves it from the live pointer rows, never guesses.
const sourceRow = (harness: string) => ({ org_id: "org-a", workspace_id: "ws-a", harness, session_ids: ["new"], canonical_ids: [] });
const getNoSource = (deps: ReadApiDeps) =>
  createReadApi(deps).request(`/v1/sessions/new/events?workspace=ws-a`, { headers: { authorization: "Bearer synthetic" } });

test("an open without source resolves the one live source and serves its objects", async () => {
  const f = fixture();
  f.deps.sessionSources = async () => [sourceRow("claude")] as never;
  const res = await getNoSource(f.deps);
  expect(res.status).toBe(200);
  expect(await ids(res)).toEqual(["e-1", "e-2"]);
  expect(f.counts()).toEqual({ reads: 1, queries: 0, partials: 0 });
});

test("an open without source: none is a 404, several a 409, no reader a 503; the index is never asked", async () => {
  const none = fixture();
  none.deps.sessionSources = async () => [] as never;
  const r1 = await getNoSource(none.deps);
  expect(r1.status).toBe(404);
  expect(JSON.stringify(await r1.json())).toContain("session_source_missing");
  expect(none.counts()).toEqual({ reads: 0, queries: 0, partials: 0 });

  const two = fixture();
  two.deps.sessionSources = async () => [sourceRow("claude"), sourceRow("codex")] as never;
  const r2 = await getNoSource(two.deps);
  expect(r2.status).toBe(409);
  expect(JSON.stringify(await r2.json())).toContain("session_source_ambiguous");
  expect(two.counts()).toEqual({ reads: 0, queries: 0, partials: 0 });

  const unwired = fixture();
  const r3 = await getNoSource(unwired.deps);
  expect(r3.status).toBe(503);
  expect(unwired.counts()).toEqual({ reads: 0, queries: 0, partials: 0 });
});

test("a canonical cursor re-resolves the source: a second source appearing between pages is a 409, never the index", async () => {
  const f = fixture();
  let rows = [sourceRow("claude")];
  f.deps.sessionSources = async () => rows as never;
  const api = createReadApi(f.deps);
  const get = (q: string) => api.request(`/v1/sessions/new/events?workspace=ws-a${q}`, { headers: { authorization: "Bearer synthetic" } });
  const first = (await (await get("&limit=1")).json()) as any;
  expect(first.nextCursor.startsWith(CANONICAL_CURSOR_PREFIX)).toBe(true);
  const readsAfterFirst = f.counts().reads;
  rows = [sourceRow("claude"), sourceRow("codex")];
  const res = await get(`&limit=1&cursor=${encodeURIComponent(first.nextCursor)}`);
  expect(res.status).toBe(409);
  expect(JSON.stringify(await res.json())).toContain("session_source_ambiguous");
  expect(f.counts()).toMatchObject({ reads: readsAfterFirst, queries: 0, partials: 0 });
  // Back to one source: the same cursor continues.
  rows = [sourceRow("claude")];
  const next = await get(`&limit=1&cursor=${encodeURIComponent(first.nextCursor)}`);
  expect(next.status).toBe(200);
  expect(await ids(next)).toEqual(["e-2"]);
});

test("a resolved source erased before or during the read answers 404 and no content leaves", async () => {
  const before = fixture();
  before.deps.sessionSources = async () => [sourceRow("claude")] as never;
  before.deps.operatorErased = async () => true;
  const r1 = await getNoSource(before.deps);
  expect(r1.status).toBe(404);
  expect(before.counts().reads).toBe(0);

  const during = fixture();
  let fenced = false;
  during.deps.sessionSources = async () => [sourceRow("claude")] as never;
  during.deps.operatorErased = async () => fenced;
  const read = during.deps.canonicalEvents!.source;
  during.deps.canonicalEvents!.source = async (identity) => { const out = await read(identity); fenced = true; return out; };
  const r2 = await getNoSource(during.deps);
  expect(r2.status).toBe(404);
  expect(JSON.stringify(await r2.json())).not.toContain("live-message");
});

test("a fence that commits during a failed read is a 404, not a retry, and the index is never asked", async () => {
  const f = fixture();
  let fenced = false;
  f.deps.sessionSources = async () => [sourceRow("claude")] as never;
  f.deps.operatorErased = async () => fenced;
  f.deps.canonicalEvents!.source = async () => { fenced = true; throw new CanonicalReadError("deadline"); };
  const res = await getNoSource(f.deps);
  expect(res.status).toBe(404);
  expect(res.headers.get("Retry-After")).toBeNull();
  expect(f.counts()).toMatchObject({ queries: 0, partials: 0 });
  // Unfenced, the same failure is the retry.
  const g = fixture();
  g.deps.sessionSources = async () => [sourceRow("claude")] as never;
  g.deps.operatorErased = async () => false;
  g.deps.canonicalEvents!.source = async () => { throw new CanonicalReadError("deadline"); };
  expect((await getNoSource(g.deps)).status).toBe(503);
});

test("a named source fenced during a failed read is a 404 on first and cursor pages, unexpected errors included", async () => {
  for (const failure of [() => new CanonicalReadError("deadline"), () => new Error("socket reset")]) {
    // First page, ?source=claude: the middleware's pre-read check passes, the fence commits during the read.
    const first = fixture();
    let fenced = false;
    first.deps.operatorErased = async () => fenced;
    first.deps.canonicalEvents!.source = async () => { fenced = true; throw failure(); };
    const r1 = await first.get();
    expect(r1.status).toBe(404);
    expect(r1.headers.get("Retry-After")).toBeNull();
    expect(first.counts()).toMatchObject({ queries: 0, partials: 0 });

    // Canonical cursor page, named source.
    const paged = fixture();
    let fencedLater = false;
    paged.deps.operatorErased = async () => fencedLater;
    const page1 = (await (await paged.get("&limit=1")).json()) as any;
    paged.deps.canonicalEvents!.source = async () => { fencedLater = true; throw failure(); };
    const r2 = await paged.get(`&limit=1&cursor=${encodeURIComponent(page1.nextCursor)}`);
    expect(r2.status).toBe(404);
    expect(r2.headers.get("Retry-After")).toBeNull();
    expect(paged.counts()).toMatchObject({ queries: 0, partials: 0 });
  }
  // Unfenced controls: the canonical failure is the retry, the unexpected one a plain 503; never the index.
  const control = fixture();
  control.deps.operatorErased = async () => false;
  control.deps.canonicalEvents!.source = async () => { throw new CanonicalReadError("deadline"); };
  const r3 = await control.get();
  expect(r3.status).toBe(503);
  expect(r3.headers.get("Retry-After")).toBe("1");
  const odd = fixture();
  odd.deps.operatorErased = async () => false;
  odd.deps.canonicalEvents!.source = async () => { throw new Error("socket reset"); };
  expect((await odd.get()).status).toBe(503);
  expect(control.counts()).toMatchObject({ queries: 0, partials: 0 });
  expect(odd.counts()).toMatchObject({ queries: 0, partials: 0 });
});

test("a live pointer with no snapshot is a 503 with a longer Retry-After and its own log reason; transient faults keep 1 s", async () => {
  const run = async (source: NonNullable<ReadApiDeps["canonicalEvents"]>["source"]) => {
    const f = fixture();
    const logs: Record<string, unknown>[] = [];
    f.deps.log = fields => { logs.push(fields); };
    f.deps.canonicalEvents!.source = source;
    const res = await f.get();
    return { res, body: JSON.stringify(await res.json()), logs, counts: f.counts() };
  };
  const missing = await run(async () => ({ rows: [], generation: "", legacyCoverage: null, exists: false }) as never);
  expect(missing.res.status).toBe(503);
  expect(missing.res.headers.get("Retry-After")).toBe(String(SESSION_OPEN_SOURCE_MISSING_RETRY_S));
  // The response reason is unchanged for clients; only the log line and the hint differ.
  expect(missing.body).toContain("events_canonical_source_generation_changed");
  expect(missing.logs.filter(l => l.reason === "session_open_canonical_source_missing")).toHaveLength(1);
  expect(missing.logs.some(l => l.reason === "session_open_canonical_retry")).toBe(false);
  expect(missing.counts).toMatchObject({ queries: 0, partials: 0 });

  const transient = await run(async () => { throw new CanonicalReadError("deadline"); });
  expect(transient.res.status).toBe(503);
  expect(transient.res.headers.get("Retry-After")).toBe("1");
  expect(transient.logs.filter(l => l.reason === "session_open_canonical_retry")).toHaveLength(1);
  expect(transient.logs.some(l => l.reason === "session_open_canonical_source_missing")).toBe(false);

  // A generation change with a stale snapshot (not a missing one) is not tagged missing.
  const odd = await run(async () => ({ rows: [], generation: "not-hex", legacyCoverage: null, exists: true }) as never);
  expect(odd.res.status).toBe(503);
  expect(odd.res.headers.get("Retry-After")).toBe("1");
});
