import { afterAll, beforeAll, expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { PGlite } from "@electric-sql/pglite";
import { btree_gin } from "@electric-sql/pglite/contrib/btree_gin";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import { SESSION_BOOTSTRAP_FILES } from "../../hoopdb/session-bootstrap-chain.ts";
import { directoryEventsFromProjection, writeDirectoryEvents } from "../../hoopdb/session-directory-events.ts";
import { projectSessionDirectory } from "../../hoopdb/session-directory-projector.ts";
import { workGroupRefsFromProjection } from "../../hoopdb/work-group-refs.ts";
import { sqlWorkGroupsProducerStore, suggestedRefGroups } from "../producer.ts";

const root = join(import.meta.dir, "../../..");
const read = (path: string) => readFileSync(join(root, path), "utf8");
const FILE = "20261221010000_work_group_refs.sql";
const STEP = `upstream:${FILE}`;
const SHA = createHash("sha256").update(read(`supabase/migrations/${FILE}`)).digest("hex");
const DOWN = read("supabase/rollbacks/20261221010000_work_group_refs.down.sql");
const TASK_ID = "0b9c2f5e-7a41-4c3d-9e8f-1a2b3c4d5e6f";
let db: PGlite;

beforeAll(async () => {
  db = new PGlite({ extensions: { btree_gin, pg_trgm } });
  await db.exec(read("supabase/tests/supabase_shim.sql"));
  for (const file of SESSION_BOOTSTRAP_FILES) await db.exec(read(file));
  for (const file of readdirSync(join(root, "supabase/migrations")).sort())
    await db.exec(read(`supabase/migrations/${file}`));
  await db.exec("CREATE TABLE sessions.__96bulls_migrations(name text PRIMARY KEY,sha256 text NOT NULL,applied_at timestamptz NOT NULL DEFAULT now())");
  await db.query("INSERT INTO sessions.__96bulls_migrations(name,sha256) VALUES($1,$2)", [STEP, SHA]);
}, 120_000);
afterAll(async () => {
  await db?.close();
});

const key = (harness: string, sessionId: string) => ({ orgId: "org-a", workspaceId: "ws-a", harness, sessionId });
const event = (harness: string, sessionId: string, eventId: string, second: number, content: string) => ({
  machine_id: "m1", event_id: eventId, source: harness, session_id: sessionId, kind: "session_event",
  ts: `2026-12-01T00:00:${String(second).padStart(2, "0")}.000000Z`, content,
  input_tokens: 0, output_tokens: 0, reasoning_tokens: 0, cache_read_tokens: 0, cache_create_tokens: 0,
  task_ref: {}, task_title: null, task_status: null, _index_fingerprint: "s3" + "b".repeat(14),
});

async function seed(harness: string, sessionId: string) {
  await db.query(
    `INSERT INTO sessions.session_index(org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,storage_provider,bucket,manifest_key,raw_format,trace_id,revision,event_count)
     VALUES('org-a','ws-a',$1,$2,'m1','u1','2026-12-01','2026-12-02','s3','b',$3,'ndjson','019a1f3c-8e2b-7c41-9d3a-5b6f0e2a7c18',1,2)`,
    [harness, sessionId, `key-${sessionId}`],
  );
  await projectSessionDirectory(db as never, key(harness, sessionId));
}

async function write(harness: string, sessionId: string, rows: Record<string, unknown>[], refs: boolean) {
  return writeDirectoryEvents(db as never, key(harness, sessionId), {
    sourceSessionId: sessionId,
    expectedEpoch: "0",
    sources: [{ manifestKey: `key-${sessionId}`, revision: "1" }],
    events: directoryEventsFromProjection(rows),
    ...(refs ? { workGroupRefs: workGroupRefsFromProjection(rows) } : {}),
  });
}

const stored = async (sessionId: string) =>
  (await db.query<{ refs: unknown }>("SELECT work_group_refs AS refs FROM sessions.session_directory WHERE session_id=$1", [sessionId]))
    .rows[0]?.refs;

test("flagged passes store references; the reader returns only references two live sessions share", async () => {
  await seed("grok-bot", "bot-week");
  await seed("codex", "coder-1");
  await seed("claude", "coder-2");
  const bot = [
    event("grok-bot", "bot-week", "b1", 1, `Spawned a coder for task ${TASK_ID}.`),
    event("grok-bot", "bot-week", "b2", 2, "Reviewing example-org/widget#42 and example-org/widget#43 next."),
  ];
  expect(await write("grok-bot", "bot-week", bot, true)).toEqual({ written: true });
  expect(await write("codex", "coder-1", [event("codex", "coder-1", "c1", 3, `task_id: ${TASK_ID}`)], true))
    .toEqual({ written: true });
  expect(await write("claude", "coder-2",
    [event("claude", "coder-2", "d1", 4, "Opened https://github.com/example-org/widget/pull/42")], true))
    .toEqual({ written: true });
  expect((await stored("bot-week") as Array<{ value: string }>).map((ref) => ref.value))
    .toEqual(["example-org/widget#42", "example-org/widget#43", TASK_ID]);

  const store = sqlWorkGroupsProducerStore(db as never, { refTiers: true });
  const rows = await store.refRows!("org-a", "ws-a", 100);
  expect(rows.map((row) => [row.refKind, row.refValue, row.source, row.sessionId, row.eventId])).toEqual([
    ["pr", "example-org/widget#42", "claude", "coder-2", "d1"],
    ["pr", "example-org/widget#42", "grok-bot", "bot-week", "b2"],
    ["task", TASK_ID, "codex", "coder-1", "c1"],
    ["task", TASK_ID, "grok-bot", "bot-week", "b1"],
  ]);
  expect(suggestedRefGroups(rows).map((group) => group.summary).sort())
    .toEqual(["Pull request example-org/widget#42", `Task ${TASK_ID}`]);
  expect((await db.query("SELECT has_function_privilege('anon','sessions.work_groups_ref_rows_v1(text,text,integer)','EXECUTE') AS anon")).rows)
    .toEqual([{ anon: false }]);
}, 120_000);

test("an unflagged pass leaves references alone; invalidation, tombstones and malformed values clear them", async () => {
  const before = await stored("coder-1");
  expect(await write("codex", "coder-1", [event("codex", "coder-1", "c1", 3, `task_id: ${TASK_ID}`)], false))
    .toEqual({ written: true });
  expect(await stored("coder-1")).toEqual(before);

  await db.query("UPDATE sessions.session_directory SET event_projection_ready=false WHERE session_id='coder-1'");
  expect(await stored("coder-1")).toBeNull();
  expect((await sqlWorkGroupsProducerStore(db as never, { refTiers: true }).refRows!("org-a", "ws-a", 100))
    .map((row) => row.refKind)).toEqual(["pr", "pr"]);

  const valid = await stored("coder-2") as Array<Record<string, unknown>>;
  for (const bad of [
    [{ ...valid[0], value: "Example-Org/widget#42" }],
    [{ ...valid[0], extra: true }],
    [{ ...valid[0], event: { ...(valid[0]!.event as object), source: "codex" } }],
    [{ ...valid[0], event: { ...(valid[0]!.event as object), fingerprint: "bad" } }],
    { not: "an array" },
  ]) {
    await db.query("UPDATE sessions.session_directory SET work_group_refs=$1::jsonb WHERE session_id='coder-2'", [JSON.stringify(bad)]);
    expect(await stored("coder-2")).toBeNull();
  }
  await db.query("UPDATE sessions.session_directory SET work_group_refs=$1::jsonb WHERE session_id='coder-2'", [JSON.stringify(valid)]);
  expect(await stored("coder-2")).toEqual(valid);
  await db.query("UPDATE sessions.session_directory SET deleted_at=now() WHERE session_id='coder-2'");
  expect(await stored("coder-2")).toBeNull();
}, 120_000);

test("the rollback is checksum and newest guarded, and a flagged writer keeps working without the column", async () => {
  const rollback = async () => {
    try {
      await db.exec(DOWN);
      return "accepted";
    } catch (error) {
      await db.exec("ROLLBACK");
      return error as { code?: string; message?: string };
    }
  };
  expect(DOWN).toContain("BEGIN ISOLATION LEVEL READ COMMITTED;");
  await db.query("UPDATE sessions.__96bulls_migrations SET sha256=repeat('0',64) WHERE name=$1", [STEP]);
  expect(await rollback()).toMatchObject({ code: "55000", message: expect.stringContaining("own applied checksum required") });
  await db.query("UPDATE sessions.__96bulls_migrations SET sha256=$1 WHERE name=$2", [SHA, STEP]);
  await db.query("INSERT INTO sessions.__96bulls_migrations(name,sha256) VALUES('upstream:20990101000000_later.sql','fixture')");
  expect(await rollback()).toMatchObject({ code: "55000", message: expect.stringContaining("later migration") });
  await db.exec("DELETE FROM sessions.__96bulls_migrations WHERE name='upstream:20990101000000_later.sql'");

  expect(await rollback()).toBe("accepted");
  expect((await db.query(
    "SELECT to_regprocedure('sessions.work_groups_ref_rows_v1(text,text,integer)') AS reader," +
      "to_regprocedure('sessions.session_directory_work_group_refs_guard()') AS guard," +
      "EXISTS(SELECT 1 FROM pg_attribute WHERE attrelid=to_regclass('sessions.session_directory') AND attname='work_group_refs' AND NOT attisdropped) AS col",
  )).rows).toEqual([{ reader: null, guard: null, col: false }]);
  expect(await write("grok-bot", "bot-week", [event("grok-bot", "bot-week", "b1", 1, `task ${TASK_ID}`)], true))
    .toEqual({ written: true });
  expect((await db.query("SELECT name FROM sessions.__96bulls_migrations WHERE name=$1", [STEP])).rows).toEqual([]);
}, 120_000);
