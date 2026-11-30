import { beforeAll, afterAll, describe, expect, test } from "bun:test";
import { PGlite } from "@electric-sql/pglite";
import { btree_gin } from "@electric-sql/pglite/contrib/btree_gin";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import {
  DIRECTORY_GUARD_REASONS,
  classifyDirectoryGuard,
  directoryEventsFromProjection,
  writeDirectoryEvents,
  type DirectoryGuardReason,
  type DirectoryGuardVector,
} from "../session-directory-events.ts";
import { projectSessionDirectory } from "../session-directory-projector.ts";
import { SESSION_BOOTSTRAP_FILES } from "../session-bootstrap-chain.ts";
const root = join(import.meta.dir, "../../..");
const key = {
  orgId: "org-a",
  workspaceId: "ws-a",
  harness: "codex",
  sessionId: "s1",
};
const row = (overrides: Record<string, unknown> = {}) => ({
  machine_id: "m1",
  event_id: "e1",
  source: "codex",
  session_id: "s1",
  kind: "assistant",
  ts: "2026-10-01T00:00:00.000001Z",
  input_tokens: 1,
  output_tokens: 2,
  reasoning_tokens: 3,
  cache_read_tokens: 4,
  cache_create_tokens: 5,
  cache_create_5m_tokens: 5,
  cache_create_1h_tokens: 0,
  cost_usd_micros: 6,
  task_ref: { id: "pr:1", url: "https://github.test/pull/1" },
  task_title: null,
  task_status: null,
  ...overrides,
});
describe("canonical directory event aggregates", () => {
  test("deduplicates full event identities and preserves exact counters/nullability", () => {
    const a = row({ reasoning_tokens: "9007199254740993" });
    const result = directoryEventsFromProjection([
      a,
      a,
      row({
        event_id: "e2",
        cache_create_tokens: 9,
        cache_create_5m_tokens: null,
        cache_create_1h_tokens: null,
        cost_usd_micros: null,
      }),
    ]);
    expect(result).toMatchObject({
      eventCount: "2",
      inputTokens: "2",
      outputTokens: "4",
      reasoningTokens: "9007199254740996",
      cacheReadTokens: "8",
      cacheCreateTokens: "14",
      cacheCreate5mTokens: null,
      cacheCreate1hTokens: null,
      costUsdMicros: "6",
      kinds: ["assistant"],
      taskRefs: [a.task_ref],
    });
  });
  test("uses newest work signal by exact timestamp/event id and ignores generic presence status", () => {
    const result = directoryEventsFromProjection([
      row(),
      row({
        event_id: "e2",
        ts: "2026-10-01T00:00:00.000002Z",
        kind: "task",
        task_status: "completed",
      }),
      row({
        event_id: "e3",
        ts: "2026-10-02T00:00:00.000000Z",
        kind: "presence",
        task_status: "running",
      }),
    ]);
    expect(result.workStatus).toBe("finished");
    expect(result.workStatusAt).toBe("2026-10-01T00:00:00.000002Z");
  });
  test("opening locator follows earliest qualifying event without storing its text", () => {
    const fp = "s3" + "a".repeat(14);
    const result = directoryEventsFromProjection([
      row({
        event_id: "later",
        kind: "history",
        content: "LATER PROMPT",
        ts: "2026-10-02T00:00:00.000001Z",
        _index_fingerprint: fp,
      }),
      row({
        session_id: "s1",
        event_id: "first",
        kind: "session_event",
        actor_role: "user",
        content: "FIRST PROMPT",
        _index_fingerprint: fp,
      }),
      row({
        event_id: "blank",
        kind: "prompt",
        content: "   ",
        ts: "2026-09-30T00:00:00.000001Z",
        _index_fingerprint: fp,
      }),
    ]);
    expect(result.openingEvent).toEqual({
      session_id: "s1",
      event_id: "first",
      machine_id: "m1",
      kind: "session_event",
      source: "codex",
      ts: "2026-10-01T00:00:00.000001Z",
      fingerprint: fp,
    });
    expect(JSON.stringify(result)).not.toContain("FIRST PROMPT");
    expect(JSON.stringify(result)).not.toContain("LATER PROMPT");
    expect(directoryEventsFromProjection([row()]).openingEvent).toBeNull();
  });
  test("same-timestamp work state uses the source PostgreSQL C event-id order", () => {
    const result = directoryEventsFromProjection([
      row({ event_id: "_", kind: "task", task_status: "completed" }),
      row({ event_id: "Z", kind: "task", task_status: "paused" }),
    ]);
    expect(result.workStatus).toBe("finished");
  });
  test("zero-cache events preserve complete zero splits and null cost", () => {
    expect(
      directoryEventsFromProjection([
        row({
          cache_create_tokens: 0,
          cache_create_5m_tokens: null,
          cache_create_1h_tokens: null,
          cost_usd_micros: null,
        }),
      ]),
    ).toMatchObject({
      cacheCreate5mTokens: "0",
      cacheCreate1hTokens: "0",
      costUsdMicros: null,
    });
  });
  test("refuses conflicting duplicates, unsafe numbers and bounded-metadata overflow", () => {
    expect(() =>
      directoryEventsFromProjection([row(), row({ input_tokens: 99 })]),
    ).toThrow();
    for (const value of [
      -1,
      Number.MAX_SAFE_INTEGER + 1,
      "1.5",
      "9223372036854775808",
    ])
      expect(() =>
        directoryEventsFromProjection([row({ reasoning_tokens: value })]),
      ).toThrow();
    expect(() =>
      directoryEventsFromProjection([
        row({ task_ref: { id: "x".repeat(100000) } }),
      ]),
    ).toThrow();
  });
});
describe("directory event writer fencing", () => {
  let db: PGlite;
  beforeAll(async () => {
    db = new PGlite({ extensions: { btree_gin, pg_trgm } });
    const read = (p: string) => readFileSync(join(root, p), "utf8");
    await db.exec(read("supabase/tests/supabase_shim.sql"));
    // Single-sourced bootstrap chain: the grant migration FAILs closed
    // without the bare consumer grantee.
    for (const f of SESSION_BOOTSTRAP_FILES) await db.exec(read(f));
    for (const f of readdirSync(join(root, "supabase/migrations")).sort())
      await db.exec(read(`supabase/migrations/${f}`));
  }, 120000);
  afterAll(async () => {
    await db?.close();
  });
  async function seed() {
    await db.exec(
      "DELETE FROM sessions.session_directory; DELETE FROM sessions.session_index; DELETE FROM sessions.session_directory_event_pending;",
    );
    await db.query(
      `INSERT INTO sessions.session_index(org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,storage_provider,bucket,manifest_key,raw_format,trace_id,revision,event_count) VALUES('org-a','ws-a','codex','s1','m1','u1','2026-10-01','2026-10-02','s3','b','key1','ndjson','019a1f3c-8e2b-7c41-9d3a-5b6f0e2a7c18',1,99)`,
    );
    await projectSessionDirectory(db as never, key);
  }
  const sources = [{ manifestKey: "key1", revision: "1" }];
  test("writes complete source aggregates; pointer refresh preserves them and invalidates readiness", async () => {
    await seed();
    const events = directoryEventsFromProjection([row()]);
    expect(
      await writeDirectoryEvents(db as never, key, {
        sourceSessionId: "s1",
        expectedEpoch: "0",
        sources,
        events,
      }),
    ).toEqual({ written: true });
    await projectSessionDirectory(db as never, key);
    expect(
      (
        await db.query(
          "SELECT event_count,event_projection_ready,event_projection_version FROM sessions.session_directory",
        )
      ).rows[0],
    ).toMatchObject({
      event_count: 1,
      event_projection_ready: true,
      event_projection_version: 1,
    });
    await db.exec(
      "UPDATE sessions.session_index SET revision=2,event_count=400 WHERE session_id='s1'",
    );
    await projectSessionDirectory(db as never, key);
    expect(
      (
        await db.query(
          "SELECT event_count,event_projection_ready FROM sessions.session_directory",
        )
      ).rows[0],
    ).toMatchObject({ event_count: 1, event_projection_ready: false });
    expect(
      await writeDirectoryEvents(db as never, key, {
        sourceSessionId: "s1",
        expectedEpoch: "0",
        sources,
        events,
      }),
    ).toEqual({ written: false, guardReason: "multiple" });
  });
  test("mutation epoch rejects a writer even if a stale statement sees the old source set", async () => {
    await seed();
    await db.exec(
      "UPDATE sessions.session_directory SET event_projection_epoch=1,event_projection_ready=false",
    );
    expect(
      await writeDirectoryEvents(db as never, key, {
        sourceSessionId: "s1",
        expectedEpoch: "0",
        sources,
        events: directoryEventsFromProjection([row()]),
      }),
    ).toEqual({ written: false, guardReason: "epoch" });
    expect(
      await writeDirectoryEvents(db as never, key, {
        sourceSessionId: "s1",
        expectedEpoch: "1",
        sources,
        events: directoryEventsFromProjection([row()]),
      }),
    ).toEqual({ written: true });
  });
  test("state-only pointer classification preserves readiness and event-derived work state", async () => {
    await seed();
    await writeDirectoryEvents(db as never, key, {
      sourceSessionId: "s1",
      expectedEpoch: "0",
      sources,
      events: directoryEventsFromProjection([
        row({ task_status: "completed" }),
      ]),
    });
    await db.exec(
      "UPDATE sessions.session_index SET state='active',state_classified_at=now() WHERE session_id='s1'",
    );
    await projectSessionDirectory(db as never, key);
    expect(
      (
        await db.query(
          "SELECT event_projection_ready,work_status FROM sessions.session_directory",
        )
      ).rows[0],
    ).toMatchObject({ event_projection_ready: true, work_status: "finished" });
  });
  test("the tenant-bound list RPC returns new event metadata and readiness", async () => {
    await seed();
    await writeDirectoryEvents(db as never, key, {
      sourceSessionId: "s1",
      expectedEpoch: "0",
      sources,
      events: directoryEventsFromProjection([row()]),
    });
    await db.query(
      "INSERT INTO sessions.session_directory_search_token_policy(issuer,audience) VALUES ('https://issuer.test','session-directory-search') ON CONFLICT DO NOTHING",
    );
    const iat = Math.floor(Date.now() / 1000);
    await db.query("SELECT set_config('request.jwt.claims',$1,false)", [
      JSON.stringify({
        role: "session_directory_search_worker",
        iss: "https://issuer.test",
        aud: "session-directory-search",
        iat,
        exp: iat + 55,
        app_metadata: { org_id: "org-a", workspace_ids: ["ws-a"] },
      }),
    ]);
    await db.exec("SET ROLE session_directory_search_worker");
    try {
      const result = await db.query(
        "SELECT * FROM sessions.list_session_directory_events('ws-a')",
      );
      expect(result.rows[0]).toMatchObject({
        kinds: ["assistant"],
        reasoning_tokens: 3,
        cache_read_tokens: 4,
        event_projection_version: 1,
        event_projection_ready: true,
        work_status: "active",
      });
    } finally {
      await db.exec("RESET ROLE");
    }
  });
  async function asWorker<T>(work: () => Promise<T>): Promise<T> {
    await db.query(
      "INSERT INTO sessions.session_directory_search_token_policy(issuer,audience) VALUES ('https://issuer.test','session-directory-search') ON CONFLICT DO NOTHING",
    );
    const iat = Math.floor(Date.now() / 1000);
    await db.query("SELECT set_config('request.jwt.claims',$1,false)", [
      JSON.stringify({
        role: "session_directory_search_worker",
        iss: "https://issuer.test",
        aud: "session-directory-search",
        iat,
        exp: iat + 55,
        app_metadata: { org_id: "org-a", workspace_ids: ["ws-a"] },
      }),
    ]);
    await db.exec("SET ROLE session_directory_search_worker");
    try {
      return await work();
    } finally {
      await db.exec("RESET ROLE");
    }
  }
  test("strict list attests the entire workspace before a selective page while legacy RPC remains available", async () => {
    await seed();
    await writeDirectoryEvents(db as never, key, {
      sourceSessionId: "s1",
      expectedEpoch: "0",
      sources,
      events: directoryEventsFromProjection([row()]),
    });
    await db.exec(
      "INSERT INTO sessions.session_directory(org_id,workspace_id,harness,session_id,created_at,last_activity_at) VALUES('org-a','ws-a','claude','unready','2026-10-01','2026-10-01')",
    );
    await asWorker(async () => {
      await expect(
        db.query(
          "SELECT * FROM sessions.list_session_directory_events('ws-a',p_sources=>ARRAY['codex'],p_limit=>1)",
        ),
      ).rejects.toMatchObject({ code: "0A000" });
      expect(
        (
          await db.query(
            "SELECT * FROM sessions.list_session_directory('ws-a',p_sources=>ARRAY['codex'],p_limit=>1)",
          )
        ).rows,
      ).toHaveLength(1);
    });
  });
  test("strict list independently rechecks current source set even if readiness was wrongly left true", async () => {
    await seed();
    await writeDirectoryEvents(db as never, key, {
      sourceSessionId: "s1",
      expectedEpoch: "0",
      sources,
      events: directoryEventsFromProjection([row()]),
    });
    await db.exec(
      "UPDATE sessions.session_index SET revision=2; UPDATE sessions.session_directory SET event_projection_ready=true",
    );
    await asWorker(async () => {
      await expect(
        db.query(
          "SELECT * FROM sessions.list_session_directory_events('ws-a')",
        ),
      ).rejects.toMatchObject({ code: "0A000" });
    });
  });
  test("event activity counts sparse UTC days and inclusive microsecond boundary windows", async () => {
    await seed();
    const events = directoryEventsFromProjection([
      row({ ts: "2026-10-01T12:00:00.000001Z" }),
      row({ event_id: "e2", ts: "2026-10-03T00:00:00.000002Z" }),
      row({ event_id: "e3", ts: "2026-10-03T00:00:00.000002Z" }),
    ]);
    await writeDirectoryEvents(db as never, key, {
      sourceSessionId: "s1",
      expectedEpoch: "0",
      sources,
      events,
    });
    expect(
      (
        await db.query(
          "SELECT count(*)::int AS n FROM sessions.session_directory_event_times",
        )
      ).rows[0],
    ).toEqual({ n: 2 });
    await asWorker(async () => {
      const rows = (
        await db.query(
          "SELECT day::text,harness,sessions FROM sessions.session_directory_event_activity('ws-a','2026-10-01','2026-10-04')",
        )
      ).rows;
      expect(rows).toEqual([
        { day: "2026-10-01", harness: "codex", sessions: 1 },
        { day: "2026-10-03", harness: "codex", sessions: 1 },
      ]);
      expect(
        (
          await db.query(
            "SELECT * FROM sessions.session_directory_event_activity('ws-a','2026-10-03T00:00:00.000002Z','2026-10-03T00:00:00.000002Z')",
          )
        ).rows,
      ).toHaveLength(1);
      expect(
        (
          await db.query(
            "SELECT * FROM sessions.session_directory_event_activity('ws-a','2026-10-03T00:00:00.000001Z','2026-10-03T00:00:00.000001Z')",
          )
        ).rows,
      ).toHaveLength(0);
    });
    await db.exec("UPDATE sessions.session_index SET revision=2");
    await asWorker(async () => {
      await expect(
        db.query(
          "SELECT * FROM sessions.session_directory_event_activity('ws-a','2026-10-01','2026-10-04')",
        ),
      ).rejects.toMatchObject({ code: "0A000" });
    });
    await writeDirectoryEvents(db as never, key, {
      sourceSessionId: "s1",
      expectedEpoch: "1",
      sources: [{ manifestKey: "key1", revision: "2" }],
      events: directoryEventsFromProjection([
        row({ ts: "2026-10-02T12:00:00.000001Z" }),
      ]),
    });
    expect(
      (
        await db.query(
          "SELECT event_ts::text FROM sessions.session_directory_event_times",
        )
      ).rows,
    ).toEqual([{ event_ts: "2026-10-02 12:00:00.000001+00" }]);
  });
  test("strict public identities and user filter use canonical event origins, not pointer writers", async () => {
    await seed();
    await writeDirectoryEvents(db as never, key, {
      sourceSessionId: "s1",
      expectedEpoch: "0",
      sources,
      events: directoryEventsFromProjection([
        row({
          machine_id: "delivery:origin",
          user_id: "event-user",
          model: "event-model",
          project_id: "recorded/project",
        }),
      ]),
    });
    await asWorker(async () => {
      const result = (
        await db.query(
          "SELECT * FROM sessions.list_session_directory_events('ws-a',p_user_ids=>ARRAY['event-user'])",
        )
      ).rows;
      expect(result[0]).toMatchObject({
        user_ids: ["event-user"],
        machine_ids: ["delivery:origin"],
        models: ["event-model"],
        project_id: "recorded/project",
      });
      expect(
        (
          await db.query(
            "SELECT * FROM sessions.list_session_directory_events('ws-a',p_user_ids=>ARRAY['u1'])",
          )
        ).rows,
      ).toHaveLength(0);
      expect(
        (
          await db.query(
            "SELECT * FROM sessions.list_session_directory('ws-a',p_user_ids=>ARRAY['u1'])",
          )
        ).rows,
      ).toHaveLength(1);
    });
  });
  test("path-backed project IDs stay out of PG and filtered reads refuse instead of dropping them", async () => {
    await seed();
    const fp = "s3" + "a".repeat(14);
    const events = directoryEventsFromProjection([
      row({ project_id: "/Users/private/repo", _index_fingerprint: fp }),
    ]);
    expect(events.projectId).toBeNull();
    expect(events.projectEvent).toMatchObject({
      session_id: "s1",
      event_id: "e1",
      fingerprint: fp,
    });
    await writeDirectoryEvents(db as never, key, {
      sourceSessionId: "s1",
      expectedEpoch: "0",
      sources,
      events,
    });
    const stored = (
      await db.query(
        "SELECT event_project_id,event_project_event,project_requires_hydration FROM sessions.session_directory",
      )
    ).rows[0];
    expect(stored).toMatchObject({
      event_project_id: null,
      project_requires_hydration: true,
    });
    expect(JSON.stringify(stored)).not.toContain("/Users/private");
    await asWorker(async () => {
      expect(
        (
          await db.query(
            "SELECT * FROM sessions.list_session_directory_events('ws-a')",
          )
        ).rows,
      ).toHaveLength(1);
      await expect(
        db.query(
          "SELECT * FROM sessions.list_session_directory_events('ws-a',p_project_contains=>'repo')",
        ),
      ).rejects.toMatchObject({ code: "0A000" });
    });
  });
  test("legacy directory target retains its key while locators retain the actual event session ID", async () => {
    await seed();
    await db.exec(
      "UPDATE sessions.session_index SET canonical_session_id='canonical'",
    );
    await projectSessionDirectory(db as never, key);
    const events = directoryEventsFromProjection([
      row({
        kind: "history",
        content: "PRIVATE PROMPT",
        _index_fingerprint: "s3" + "a".repeat(14),
      }),
    ]);
    expect(
      await writeDirectoryEvents(
        db as never,
        { ...key, sessionId: "canonical" },
        { sourceSessionId: "s1", expectedEpoch: "1", sources, events },
      ),
    ).toEqual({ written: true });
    await asWorker(async () => {
      const result = (
        await db.query(
          "SELECT session_id,opening_event FROM sessions.list_session_directory_events('ws-a')",
        )
      ).rows[0];
      expect(result).toMatchObject({
        session_id: "s1",
        opening_event: { session_id: "s1", event_id: "e1" },
      });
      expect(JSON.stringify(result)).not.toContain("PRIVATE PROMPT");
    });
  });
  test("a phantom pointer without a directory row blocks the strict workspace", async () => {
    await seed();
    await writeDirectoryEvents(db as never, key, {
      sourceSessionId: "s1",
      expectedEpoch: "0",
      sources,
      events: directoryEventsFromProjection([row()]),
    });
    await db.exec(
      "INSERT INTO sessions.session_index(org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,storage_provider,bucket,manifest_key,raw_format,trace_id,revision) SELECT org_id,workspace_id,harness,'phantom',machine_id,user_id,created_at,last_activity_at,storage_provider,bucket,'phantom-key',raw_format,trace_id,revision FROM sessions.session_index WHERE session_id='s1'",
    );
    await asWorker(async () => {
      await expect(
        db.query(
          "SELECT * FROM sessions.list_session_directory_events('ws-a',p_limit=>1)",
        ),
      ).rejects.toMatchObject({ code: "0A000" });
    });
  });
  test("a complete canonical union fences every physical sibling rather than last-writer totals", async () => {
    await seed();
    await db.exec(
      "UPDATE sessions.session_index SET canonical_session_id='canonical'",
    );
    await db.exec(
      "INSERT INTO sessions.session_index(org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,storage_provider,bucket,manifest_key,raw_format,trace_id,revision,canonical_session_id) SELECT org_id,workspace_id,harness,'alias-two','m2',user_id,created_at,last_activity_at,storage_provider,bucket,'key2',raw_format,trace_id,revision,canonical_session_id FROM sessions.session_index WHERE session_id='s1'",
    );
    const events = directoryEventsFromProjection([
      row(),
      row(),
      row({ event_id: "e2", machine_id: "m2" }),
    ]);
    expect(
      await writeDirectoryEvents(
        db as never,
        { ...key, sessionId: "canonical" },
        {
          sourceSessionId: "s1",
          expectedEpoch: "1",
          sources: [...sources, { manifestKey: "key2", revision: "1" }],
          events,
        },
      ),
    ).toEqual({ written: true });
    expect(
      (
        await db.query(
          "SELECT event_count,event_projection_ready FROM sessions.session_directory",
        )
      ).rows[0],
    ).toMatchObject({ event_count: 2, event_projection_ready: true });
    expect(
      (
        await db.query(
          "SELECT count(*)::int AS n FROM sessions.session_directory_event_pending WHERE dirty",
        )
      ).rows[0],
    ).toEqual({ n: 0 });
    expect(
      await writeDirectoryEvents(
        db as never,
        { ...key, sessionId: "canonical" },
        {
          sourceSessionId: "s1",
          expectedEpoch: "1",
          sources,
          events: directoryEventsFromProjection([row()]),
        },
      ),
    ).toEqual({ written: false, guardReason: "sources" });
  });
  describe("refusal guard diagnostic (T95): derived from the write statement's own results", () => {
    const GUARD_COLUMNS = [
      "guard_marker",
      "guard_target",
      "guard_sources",
      "guard_identity",
      "guard_epoch",
    ] as const;
    /** Runs the writer and returns its result with the raw guard vector the statement itself returned. */
    async function attempt(
      over: Partial<{ sources: typeof sources; expectedEpoch: string }> = {},
    ) {
      const returned: Record<string, unknown>[] = [];
      const spy = {
        async query(text: string, params?: unknown[]) {
          const result = await db.query(text, params);
          returned.push(result.rows[0] as Record<string, unknown>);
          return result;
        },
      };
      const result = await writeDirectoryEvents(spy as never, key, {
        sourceSessionId: "s1",
        expectedEpoch: over.expectedEpoch ?? "0",
        sources: over.sources ?? sources,
        events: directoryEventsFromProjection([row()]),
      });
      expect(returned).toHaveLength(1);
      const vector = Object.fromEntries(
        GUARD_COLUMNS.map((c) => [c.slice("guard_".length), returned[0]![c]]),
      );
      return { result, vector };
    }
    /** Everything a refused write must leave untouched: markers, the directory row and its event times. */
    async function state() {
      return {
        pending: (
          await db.query(
            "SELECT source_session_id,epoch::text,dirty FROM sessions.session_directory_event_pending ORDER BY 1",
          )
        ).rows,
        directory: (
          await db.query(
            "SELECT session_id,deleted_at IS NULL AS live,event_count,event_projection_ready,event_projection_version,event_projection_epoch::text,event_projection_sources FROM sessions.session_directory ORDER BY 1",
          )
        ).rows,
        times: (
          await db.query(
            "SELECT count(*)::int AS n FROM sessions.session_directory_event_times",
          )
        ).rows,
      };
    }
    const refusals: unknown[] = [];
    async function refused(
      over: Parameters<typeof attempt>[0],
      reason: string,
      vector: Record<string, boolean | null>,
    ) {
      const before = await state();
      const got = await attempt(over);
      refusals.push(got.result);
      expect(got.result).toEqual({ written: false, guardReason: reason });
      expect(got.vector).toEqual(vector);
      // The refusal changes nothing: pending markers stay dirty, readiness and metadata stay as they were.
      expect(await state()).toEqual(before);
      return before;
    }

    test("a valid write carries no guardReason and every group is true", async () => {
      await seed();
      const got = await attempt();
      expect(got.result).toEqual({ written: true });
      expect("guardReason" in got.result).toBe(false);
      expect(got.vector).toEqual({
        marker: true,
        target: true,
        sources: true,
        identity: true,
        epoch: true,
      });
      expect(
        (
          await db.query(
            "SELECT count(*)::int AS n FROM sessions.session_directory_event_pending WHERE dirty",
          )
        ).rows[0],
      ).toEqual({ n: 0 });
    });
    test("isolated stale epoch: epoch", async () => {
      await seed();
      await db.exec(
        "UPDATE sessions.session_directory SET event_projection_epoch=1,event_projection_ready=false",
      );
      const before = await refused({ expectedEpoch: "0" }, "epoch", {
        marker: true,
        target: true,
        sources: true,
        identity: true,
        epoch: false,
      });
      expect(before.pending).toEqual([
        { source_session_id: "s1", epoch: expect.any(String), dirty: true },
      ]);
    });
    test("isolated source revision or source-set mismatch: sources", async () => {
      const only = {
        marker: true,
        target: true,
        sources: false,
        identity: true,
        epoch: true,
      };
      await seed();
      await refused(
        { sources: [{ manifestKey: "key1", revision: "2" }] },
        "sources",
        only,
      );
      await refused(
        { sources: [...sources, { manifestKey: "key2", revision: "1" }] },
        "sources",
        only,
      );
      await refused(
        { sources: [{ manifestKey: "other", revision: "1" }] },
        "sources",
        only,
      );
    });
    test("two proven mismatches yield multiple, whichever is applied first", async () => {
      const epoch =
        "UPDATE sessions.session_directory SET event_projection_epoch=event_projection_epoch+1,event_projection_ready=false";
      const revision = "UPDATE sessions.session_index SET revision=2";
      for (const order of [
        [epoch, revision],
        [revision, epoch],
      ]) {
        await seed();
        for (const sql of order) await db.exec(sql);
        const got = await attempt();
        refusals.push(got.result);
        expect(got.result).toEqual({ written: false, guardReason: "multiple" });
        expect(got.vector).toMatchObject({ sources: false, epoch: false });
      }
      // Input-side mismatch of both groups at once, in either argument order of the same facts.
      await seed();
      await db.exec(
        "UPDATE sessions.session_directory SET event_projection_epoch=1,event_projection_ready=false",
      );
      await refused(
        { expectedEpoch: "0", sources: [{ manifestKey: "key1", revision: "2" }] },
        "multiple",
        { marker: true, target: true, sources: false, identity: true, epoch: false },
      );
    });
    test("one proven mismatch beside unavailable evidence: indeterminate; a second proven one: multiple", async () => {
      // No marker to lock: `live` joins `marker`, so the target (and its epoch) cannot be evaluated.
      // The statement cannot tell a marker refusal from a missing target, so it does not guess.
      await seed();
      await db.exec("DELETE FROM sessions.session_directory_event_pending");
      await refused({}, "indeterminate", {
        marker: false,
        target: null,
        sources: true,
        identity: true,
        epoch: null,
      });
      // The source mismatch is proven independently of the marker: two proven failures.
      await refused(
        { sources: [{ manifestKey: "key1", revision: "2" }] },
        "multiple",
        { marker: false, target: null, sources: false, identity: true, epoch: null },
      );
    });
    test("missing directory target: target false, dependent epoch unevaluable, so indeterminate", async () => {
      await seed();
      await db.exec(
        "UPDATE sessions.session_directory SET deleted_at=now() WHERE session_id='s1'",
      );
      await refused({}, "indeterminate", {
        marker: true,
        target: false,
        sources: true,
        identity: true,
        epoch: null,
      });
      await seed();
      await db.exec("DELETE FROM sessions.session_directory");
      await refused({}, "indeterminate", {
        marker: true,
        target: false,
        sources: true,
        identity: true,
        epoch: null,
      });
    });
    test("no live source: absent markers and an absent source set are proven, identity is not", async () => {
      await seed();
      await db.exec(
        "UPDATE sessions.session_index SET deleted_at=now() WHERE session_id='s1'",
      );
      const got = await attempt();
      refusals.push(got.result);
      expect(got.result).toEqual({ written: false, guardReason: "multiple" });
      expect(got.vector).toMatchObject({
        marker: false,
        target: null,
        sources: false,
        identity: null,
        epoch: null,
      });
    });
    test("labels are the fixed enum only: no identifier, manifest key or revision value", () => {
      expect(refusals.length).toBeGreaterThan(5);
      for (const r of refusals) {
        expect(Object.keys(r as object).sort()).toEqual(["guardReason", "written"]);
        expect(DIRECTORY_GUARD_REASONS).toContain(
          (r as { guardReason: DirectoryGuardReason }).guardReason,
        );
        const text = JSON.stringify(r);
        for (const secret of ["org-a", "ws-a", "codex", "s1", "key1", "key2", "other", "019a1f3c"])
          expect(text).not.toContain(secret);
      }
    });
  });
  test("tombstones clear aggregates and a late writer cannot restore them", async () => {
    await seed();
    const events = directoryEventsFromProjection([row()]);
    await writeDirectoryEvents(db as never, key, {
      sourceSessionId: "s1",
      expectedEpoch: "0",
      sources,
      events,
    });
    await db.exec(
      "UPDATE sessions.session_index SET deleted_at=now() WHERE session_id='s1'",
    );
    await projectSessionDirectory(db as never, key);
    expect(
      (
        await db.query(
          "SELECT kinds,task_refs,reasoning_tokens,event_projection_ready,event_projection_version FROM sessions.session_directory",
        )
      ).rows[0],
    ).toMatchObject({
      kinds: [],
      task_refs: [],
      reasoning_tokens: 0,
      event_projection_ready: false,
      event_projection_version: 0,
    });
    expect(
      (
        await db.query(
          "SELECT count(*)::int AS n FROM sessions.session_directory_event_times",
        )
      ).rows[0],
    ).toEqual({ n: 0 });
    expect(
      await writeDirectoryEvents(db as never, key, {
        sourceSessionId: "s1",
        expectedEpoch: "0",
        sources,
        events,
      }),
    ).toEqual({ written: false, guardReason: "multiple" });
  });
  test("new machine pointers invalidate readiness even before their aggregate pass", async () => {
    await seed();
    await writeDirectoryEvents(db as never, key, {
      sourceSessionId: "s1",
      expectedEpoch: "0",
      sources,
      events: directoryEventsFromProjection([row()]),
    });
    await db.exec(
      "INSERT INTO sessions.session_index(org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,storage_provider,bucket,manifest_key,raw_format,trace_id,revision) SELECT org_id,workspace_id,harness,session_id,'m2',user_id,created_at,last_activity_at,storage_provider,bucket,'key2',raw_format,trace_id,revision FROM sessions.session_index WHERE machine_id='m1'",
    );
    expect(
      (
        await db.query(
          "SELECT event_projection_ready FROM sessions.session_directory",
        )
      ).rows[0],
    ).toMatchObject({ event_projection_ready: false });
  });
  test("project name is exact recorded-repo metadata across harnesses and uses its recency index", async () => {
    await seed();
    await db.exec(
      "UPDATE sessions.session_directory SET git_repo='https://github.com/AgentWorkforce/relaycast.git'",
    );
    await writeDirectoryEvents(db as never, key, {
      sourceSessionId: "s1",
      expectedEpoch: "0",
      sources,
      events: directoryEventsFromProjection([row()]),
    });
    await asWorker(async () => {
      expect(
        (
          await db.query(
            "SELECT project_name FROM sessions.list_session_directory_events('ws-a',p_project_name=>' RELAYCAST ')",
          )
        ).rows,
      ).toEqual([{ project_name: "relaycast" }]);
      expect(
        (
          await db.query(
            "SELECT * FROM sessions.list_session_directory_events('ws-a',p_project_name=>'relay')",
          )
        ).rows,
      ).toHaveLength(0);
    });
    await db.exec(`INSERT INTO sessions.session_directory(org_id,workspace_id,harness,session_id,created_at,last_activity_at,git_repo,event_count,event_first_ts,event_last_ts)
      SELECT CASE WHEN n<=20000 THEN 'plan-org' ELSE 'other-org' END,'plan-ws',(ARRAY['codex','claude','opencode'])[1+n%3],'plan-'||n,'2026-01-01'::timestamptz+n*interval '1 minute','2026-01-01'::timestamptz+n*interval '1 minute',
        CASE WHEN n%500=0 THEN 'https://github.com/a/relaycast.git' ELSE 'https://github.com/a/project-'||(n%50)||'.git' END,1,'2026-01-01'::timestamptz+n*interval '1 minute','2026-01-01'::timestamptz+n*interval '1 minute' FROM generate_series(1,80000) n;
      ANALYZE sessions.session_directory;`);
    const built = (
      await db.query<{ sql: string }>(
        "SELECT sessions.session_directory_events_list_sql(0,false,0,false,false,false,false,false,false,false,false,true) AS sql",
      )
    ).rows[0]!.sql;
    const literals = [
      "'plan-org'",
      "'plan-ws'",
      "NULL",
      "NULL",
      "NULL",
      "NULL",
      "NULL",
      "NULL",
      "NULL",
      "NULL",
      "NULL",
      "NULL",
      "NULL",
      "21",
      "NULL",
      "NULL",
      "NULL",
      "'relaycast'",
    ];
    const query = built.replace(/\$(\d+)/g, (_, n) => literals[Number(n) - 1]!);
    const plan = JSON.stringify(
      (await db.query("EXPLAIN (FORMAT JSON) " + query)).rows,
    );
    expect(plan).toContain("session_directory_project_name_recent_idx");
    const visible = (
      await db.query<{ harness: string; session_id: string }>(query)
    ).rows;
    expect(new Set(visible.map((r) => r.harness)).size).toBe(3);
    expect(
      new Set(visible.map((r) => r.harness + ":" + r.session_id)).size,
    ).toBe(21);
    expect(
      (
        await db.query(
          "SELECT count(*)::int AS n FROM sessions.session_directory WHERE org_id='plan-org' AND project_name='relaycast'",
        )
      ).rows[0],
    ).toEqual({ n: 40 });
  }, 120000);
});
describe("directory write guard classification (T95)", () => {
  const GROUPS = ["marker", "target", "sources", "identity", "epoch"] as const;
  const allTrue = (): DirectoryGuardVector => ({
    marker: true,
    target: true,
    sources: true,
    identity: true,
    epoch: true,
  });
  function permutations<T>(items: readonly T[]): T[][] {
    if (items.length <= 1) return [[...items]];
    return items.flatMap((item, i) =>
      permutations([...items.slice(0, i), ...items.slice(i + 1)]).map((rest) => [item, ...rest]),
    );
  }
  /** The same vector with its groups inserted in a given order: the result must not depend on it. */
  const ordered = (v: DirectoryGuardVector, order: readonly string[]) =>
    Object.fromEntries(order.map((g) => [g, v[g as keyof DirectoryGuardVector]])) as DirectoryGuardVector;

  test("exactly one proven failure with every other group true names that group", () => {
    for (const g of GROUPS)
      for (const order of permutations(GROUPS))
        expect(classifyDirectoryGuard(ordered({ ...allTrue(), [g]: false }, order))).toBe(g);
  });
  test("two or more proven failures are multiple in every evaluation order, even beside an unevaluable group", () => {
    for (const a of GROUPS)
      for (const b of GROUPS) {
        if (a === b) continue;
        const v = { ...allTrue(), [a]: false, [b]: false };
        for (const order of permutations(GROUPS)) expect(classifyDirectoryGuard(ordered(v, order))).toBe("multiple");
        for (const c of GROUPS)
          if (c !== a && c !== b) expect(classifyDirectoryGuard({ ...v, [c]: null })).toBe("multiple");
      }
  });
  test("one proven failure beside an unevaluable group, nothing proven, or all true is indeterminate", () => {
    for (const a of GROUPS)
      for (const b of GROUPS)
        if (a !== b) expect(classifyDirectoryGuard({ ...allTrue(), [a]: false, [b]: null })).toBe("indeterminate");
    expect(
      classifyDirectoryGuard({ marker: null, target: null, sources: null, identity: null, epoch: null }),
    ).toBe("indeterminate");
    expect(classifyDirectoryGuard(allTrue())).toBe("indeterminate");
    expect(classifyDirectoryGuard({ ...allTrue(), epoch: null })).toBe("indeterminate");
  });

  /** A statement result as a driver would hand it back, without a database. */
  const executor = (rows: unknown[]) => ({ query: async () => ({ rows }) }) as never;
  const input = {
    sourceSessionId: "s1",
    expectedEpoch: "0",
    sources: [{ manifestKey: "key1", revision: "1" }],
    events: directoryEventsFromProjection([row()]),
  };
  const vectorRow = (written: boolean, values: Partial<Record<string, unknown>> = {}) => ({
    written,
    guard_marker: true,
    guard_target: true,
    guard_sources: true,
    guard_identity: true,
    guard_epoch: true,
    ...values,
  });
  test("all groups true yet no updated row: indeterminate, never a guessed group", async () => {
    expect(await writeDirectoryEvents(executor([vectorRow(false)]), key, input)).toEqual({
      written: false,
      guardReason: "indeterminate",
    });
  });
  test("the written boolean stays authoritative over the diagnostic vector", async () => {
    expect(
      await writeDirectoryEvents(executor([vectorRow(true, { guard_epoch: false, guard_sources: false })]), key, input),
    ).toEqual({ written: true });
    expect(await writeDirectoryEvents(executor([vectorRow(false, { guard_epoch: false })]), key, input)).toEqual({
      written: false,
      guardReason: "epoch",
    });
    // No row, or values that are not real booleans, prove nothing.
    expect(await writeDirectoryEvents(executor([]), key, input)).toEqual({
      written: false,
      guardReason: "indeterminate",
    });
    expect(
      await writeDirectoryEvents(executor([vectorRow(false, { guard_epoch: "f", guard_target: 0 })]), key, input),
    ).toEqual({ written: false, guardReason: "indeterminate" });
  });
});
