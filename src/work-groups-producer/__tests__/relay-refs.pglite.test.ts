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
import { sqlWorkGroupsProducerStore, workGroupsSnapshot } from "../producer.ts";

const root = join(import.meta.dir, "../../..");
const read = (path: string) => readFileSync(join(root, path), "utf8");
const FILE = "20261221150000_work_group_relay_refs.sql";
const STEP = `upstream:${FILE}`;
const SHA = createHash("sha256").update(read(`supabase/migrations/${FILE}`)).digest("hex");
const DOWN = read("supabase/rollbacks/20261221150000_work_group_relay_refs.down.sql");
const MSG = "260772778702946304";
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
const event = (harness: string, sessionId: string, eventId: string, at: string, content: string, kind = "session_event",
  actorRole = "assistant") => ({
  machine_id: "m1", event_id: eventId, source: harness, session_id: sessionId, kind, actor_role: actorRole,
  ts: at, content, input_tokens: 0, output_tokens: 0, reasoning_tokens: 0, cache_read_tokens: 0,
  cache_create_tokens: 0, task_ref: {}, task_title: null, task_status: null, _index_fingerprint: "s3" + "c".repeat(14),
});

async function session(harness: string, sessionId: string, rows: Record<string, unknown>[]) {
  await db.query(
    `INSERT INTO sessions.session_index(org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,storage_provider,bucket,manifest_key,raw_format,trace_id,revision,event_count)
     VALUES('org-a','ws-a',$1,$2,'m1','u1','2026-12-01','2026-12-22','s3','b',$3,'ndjson','019a1f3c-8e2b-7c41-9d3a-5b6f0e2a7c18',1,2)`,
    [harness, sessionId, `key-${sessionId}`],
  );
  await projectSessionDirectory(db as never, key(harness, sessionId));
  expect(await writeDirectoryEvents(db as never, key(harness, sessionId), {
    sourceSessionId: sessionId,
    expectedEpoch: "0",
    sources: [{ manifestKey: `key-${sessionId}`, revision: "1" }],
    events: directoryEventsFromProjection(rows),
    workGroupRefs: workGroupRefsFromProjection(rows),
  })).toEqual({ written: true });
}

test("relay references are stored, and a Grok Bot session answers to its bot's Relay name", async () => {
  await session("grok-bot", "bot-9@2026-W52", [
    event("grok-bot", "bot-9@2026-W52", "b1", "2026-12-21T08:00:00.000000Z", "Coordinate the release.", "session_event", "user"),
  ]);
  await db.query("UPDATE sessions.session_directory SET title='Lead-Bot · 2026-W52' WHERE session_id='bot-9@2026-W52'");
  await session("claude", "coder-1", [
    event("claude", "coder-1", "c1", "2026-12-21T09:00:00.000000Z",
      `[Agent Relay native input — from @lead-bot (lead-bot@cloud) to @coder-1 · message ${MSG} · ref ab12]\nShip example-org/widget#42`),
  ]);
  await session("codex", "coder-2", [
    event("codex", "coder-2", "d1", "2026-12-21T09:05:00.000000Z", `agent-relay-probe send --reply-to ${MSG} --body ok; example-org/widget#42`),
  ]);
  const rows = await sqlWorkGroupsProducerStore(db as never, { refTiers: true }).refRows!("org-a", "ws-a", 100);
  expect(rows.map((row) => [row.refKind, row.refValue, row.sessionId, row.eventId])).toEqual([
    ["pr", "example-org/widget#42", "coder-1", "c1"],
    ["pr", "example-org/widget#42", "coder-2", "d1"],
    ["relay_from", "lead-bot", "coder-1", "c1"],
    ["relay_from", "lead-bot", "bot-9@2026-W52", "b1"],
    ["relay_msg", MSG, "coder-1", "c1"],
    ["relay_msg", MSG, "coder-2", "d1"],
  ]);
  const page = workGroupsSnapshot("ws-a", [], [], new Date("2026-12-22T00:00:00.000Z"), "snap", rows);
  const thread = page.groups.find((group) => group.summary === "Relay conversation")!;
  const pr = page.groups.find((group) => group.summary === "Pull request example-org/widget#42")!;
  for (const group of [thread, pr])
    expect(group.members.map((member) => member.session.sessionId)).toEqual(["coder-1", "coder-2", "bot-9@2026-W52"]);
}, 120_000);

test("a relay_from no Grok Bot session answers to joins nothing", async () => {
  await session("claude", "coder-3", [
    event("claude", "coder-3", "e1", "2026-12-21T10:00:00.000000Z", "[Agent Relay — from @someone-else · ref cd34]"),
  ]);
  await session("codex", "coder-4", [
    event("codex", "coder-4", "f1", "2026-12-21T10:01:00.000000Z", "[Agent Relay — from @someone-else · ref cd35]"),
  ]);
  const rows = await sqlWorkGroupsProducerStore(db as never, { refTiers: true }).refRows!("org-a", "ws-a", 100);
  expect(rows.some((row) => row.refValue === "someone-else")).toBe(false);
}, 120_000);

test("the rollback strips relay kinds and restores the previous guard and reader", async () => {
  expect(DOWN).toContain("BEGIN ISOLATION LEVEL READ COMMITTED;");
  await db.exec(DOWN);
  const refs = (await db.query<{ refs: Array<{ kind: string }> }>(
    "SELECT work_group_refs AS refs FROM sessions.session_directory WHERE session_id='coder-1'")).rows[0]!.refs;
  expect(refs.map((ref) => ref.kind)).toEqual(["pr"]);
  expect((await db.query<{ relay: boolean }>(
    "SELECT prosrc LIKE '%relay%' AS relay FROM pg_proc WHERE oid=to_regprocedure('sessions.work_groups_ref_rows_v1(text,text,integer)')",
  )).rows).toEqual([{ relay: false }]);
  expect((await db.query("SELECT name FROM sessions.__96bulls_migrations WHERE name=$1", [STEP])).rows).toEqual([]);
}, 120_000);
