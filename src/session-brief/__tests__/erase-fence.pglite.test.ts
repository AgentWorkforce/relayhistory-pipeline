/**
 * The helper on its own (src/session-brief/erase-fence.ts) over PGlite with every migration: lock keys and
 * order, the fence check on physical and canonical ids, and every fail-closed state. PGlite has one
 * connection, so nothing here proves a race: erase-fence.postgres.test.ts does.
 */
import { afterAll, beforeAll, describe, expect, setDefaultTimeout, test } from "bun:test";
import type { PGlite } from "@electric-sql/pglite";
import type pg from "pg";
import {
  BriefFenceUnavailable,
  BriefSessionErased,
  assertBriefNotErased,
  briefFencedTransaction,
  lockBriefClaim,
  takeBriefEraseGate,
} from "../erase-fence.ts";
import { asRole, database, hoopDb } from "./harness.ts";
import { GRANT_FENCE_READER, keyOf, type Key } from "./erase-fence-support.ts";

setDefaultTimeout(120_000);
let db: PGlite;
let pool: pg.Pool;
beforeAll(async () => {
  db = await database();
  pool = hoopDb(db).pool;
});
afterAll(() => db.close());

const fence = (k: Key) =>
  db.query("INSERT INTO sessions.session_erasure_fences(org_id,workspace_id,source,session_id) VALUES($1,$2,$3,$4)", [k.orgId, k.workspaceId, k.harness, k.sessionId]);
const caught = (p: Promise<unknown>) => p.then(() => null, (e: unknown) => e as Error & { code?: string });
const check = (k: Key, canonical?: string) => briefFencedTransaction(pool, (tx) => assertBriefNotErased(tx, k, canonical));
const point = (k: Key, canonical: string | null, machine = "m-1") =>
  db.query(
    `INSERT INTO sessions.session_index (org_id, workspace_id, harness, session_id, machine_id, user_id, created_at, last_activity_at,
       storage_provider, bucket, manifest_key, content_sha256, raw_format, trace_id, revision, canonical_session_id)
     VALUES ($1,$2,$3,$4,$5,'u-1',now(),now(),'s3','bucket',$6,decode(repeat('ab',32),'hex'),'jsonl',gen_random_uuid(),1,$7)`,
    [k.orgId, k.workspaceId, k.harness, k.sessionId, machine, `k/${k.sessionId}/${machine}`, canonical]);

describe("locks", () => {
  test("the global gate is taken shared and first, then the eraser's per-session keys in C order", async () => {
    // "Z" < "a" in C order, unlike most locales; U+1F600 sorts after U+FF21 by bytes but before it in UTF-16.
    await point(keyOf("a-physical"), "Z-canonical");
    const statements: { text: string; params?: unknown[] }[] = [];
    const locks = await briefFencedTransaction(pool, async (tx) => {
      const recorded = { query: (text: string, params?: unknown[]) => (statements.push({ text, params }), tx.query(text, params)) };
      await assertBriefNotErased(recorded as never, keyOf("a-physical"));
      return (await tx.query<{ mode: string; key: string }>(
        `SELECT mode, ((classid::bigint << 32) | objid::bigint)::text AS key FROM pg_locks WHERE locktype='advisory' AND granted`)).rows;
    });
    expect(statements[0]!.text).toBe("SELECT pg_advisory_xact_lock_shared(961996, 50000)");
    const keyed = statements.filter((s) => s.text.includes("96bulls:operator-write"));
    expect(keyed.map((s) => s.params!.at(-1))).toEqual(["Z-canonical", "a-physical"]);
    // Exactly the key 20261105050020 computes.
    const want = async (id: string) =>
      (await db.query<{ k: string }>(
        "SELECT hashtextextended(concat_ws(chr(31),'96bulls:operator-write','org-a','ws-a','claude',$1::text),0)::bit(64)::bigint::text AS k", [id])).rows[0]!.k;
    const exclusive = locks.filter((l) => l.mode === "ExclusiveLock").map((l) => l.key).sort();
    expect(exclusive).toEqual([await want("Z-canonical"), await want("a-physical")].sort());
    expect(locks.filter((l) => l.mode === "ShareLock").map((l) => l.key)).toEqual([((961996n << 32n) | 50000n).toString()]);

    const order: unknown[] = [];
    await point(keyOf("\u{1F600}"), "Ａ");
    await briefFencedTransaction(pool, (tx) =>
      assertBriefNotErased({ query: (t: string, p?: unknown[]) => (t.includes("operator-write") && order.push(p!.at(-1)), tx.query(t, p)) } as never, keyOf("\u{1F600}")));
    expect(order).toEqual(["Ａ", "\u{1F600}"]);
  });
});

describe("fence check", () => {
  test("an unfenced session passes; a fence on the physical, stored canonical or supplied canonical id refuses", async () => {
    await check(keyOf("free"));
    await fence(keyOf("physical"));
    expect(await caught(check(keyOf("physical")))).toBeInstanceOf(BriefSessionErased);
    await point(keyOf("alias"), "logical");
    await check(keyOf("alias"));
    await fence(keyOf("logical"));
    expect(await caught(check(keyOf("alias")))).toBeInstanceOf(BriefSessionErased);
    expect(await caught(check(keyOf("no-pointer"), "logical"))).toBeInstanceOf(BriefSessionErased);
    // The same ids in another org, workspace or source are another session.
    for (const other of [{ orgId: "org-b" }, { workspaceId: "ws-b" }, { harness: "codex" }]) await check({ ...keyOf("physical"), ...other });
  });

  test("the claim must be the current wakeup", async () => {
    const k = keyOf("claimed"), lease = crypto.randomUUID();
    const held = () => lockBriefClaim(hoopDb(db), k, lease);
    expect(await held()).toBe(false);
    await db.query(`INSERT INTO sessions.session_brief_wakeups(org_id,workspace_id,harness,session_id,admission,due_at,lease_id,lease_expires_at)
      VALUES('org-a','ws-a','claude','claimed','background',now(),$1,now())`, [lease]);
    expect(await held()).toBe(true);
    await db.query("UPDATE sessions.session_brief_wakeups SET lease_id=gen_random_uuid() WHERE session_id='claimed'");
    expect(await held()).toBe(false);
  });
});

describe("fails closed", () => {
  const fault = async (p: Promise<unknown>) => {
    const e = await caught(p);
    expect(e).toBeInstanceOf(BriefFenceUnavailable);
    return e!.code;
  };
  /** Run with a schema change that is rolled back. */
  const altered = async (sql: string, run: (tx: Parameters<typeof takeBriefEraseGate>[0]) => Promise<unknown>) => {
    await db.exec(`BEGIN ISOLATION LEVEL READ COMMITTED; ${sql}`);
    try {
      return await fault(run(hoopDb(db)));
    } finally {
      await db.exec("ROLLBACK");
    }
  };

  test("missing fences, a missing or disabled guard, and a snapshot isolation level", async () => {
    expect(await altered("ALTER TABLE sessions.session_erasure_fences RENAME TO gone", takeBriefEraseGate)).toBe("brief_erase_fence_fences_missing");
    expect(await altered("DROP TRIGGER operator_erase_metadata_guard ON sessions.session_brief_attempts", takeBriefEraseGate)).toBe("brief_erase_fence_guard_missing");
    expect(await altered("ALTER TABLE sessions.session_briefs DISABLE TRIGGER operator_erase_metadata_guard", takeBriefEraseGate)).toBe("brief_erase_fence_guard_missing");
    await db.exec("BEGIN ISOLATION LEVEL REPEATABLE READ");
    try {
      expect(await fault(takeBriefEraseGate(hoopDb(db)))).toBe("brief_erase_fence_isolation");
    } finally {
      await db.exec("ROLLBACK");
    }
  });

  test("more than four identities, and an answer that is not a boolean", async () => {
    const k = keyOf("many");
    for (const i of [1, 2, 3, 4]) await point(k, `many-${i}`, `m-${i}`);
    expect(await fault(check(k))).toBe("brief_erase_fence_identity_ambiguous");
    // The physical id is its own alias: five canonical ids, of which a read cut at four would merge to four and
    // leave one unchecked. Each in turn is the fenced one.
    const self = keyOf("self");
    for (const [i, id] of ["self", "self-1", "self-2", "self-3", "self-4"].entries()) await point(self, id, `m-${i}`);
    expect(await fault(check(self))).toBe("brief_erase_fence_identity_ambiguous");
    for (const id of ["self-1", "self-2", "self-3", "self-4"]) {
      await fence(keyOf(id));
      expect(await fault(check(self))).toBe("brief_erase_fence_identity_ambiguous");
      await db.query("ALTER TABLE sessions.session_erasure_fences DISABLE TRIGGER USER");
      await db.query("DELETE FROM sessions.session_erasure_fences WHERE session_id = $1", [id]);
      await db.query("ALTER TABLE sessions.session_erasure_fences ENABLE TRIGGER USER");
    }
    // Four identities in all, the physical one among them, are still decided.
    await db.query("DELETE FROM sessions.session_index WHERE session_id = 'self' AND canonical_session_id = 'self-4'");
    await check(self);
    await fence(keyOf("self-3"));
    expect(await caught(check(self))).toBeInstanceOf(BriefSessionErased);
    const silent = { query: async (t: string, p?: unknown[]) => (t.includes("AS fenced") ? { rows: [] } : hoopDb(db).query(t, p)) };
    await db.exec("BEGIN ISOLATION LEVEL READ COMMITTED");
    try {
      expect(await fault(assertBriefNotErased(silent as never, keyOf("free")))).toBe("brief_erase_fence_answer_unknown");
    } finally {
      await db.exec("ROLLBACK");
    }
  });

  test("a role that cannot read the fences, or whose reads a row policy would silently empty", async () => {
    const gate = () => asRole(db, "service_role", null, () => briefFencedTransaction(pool, takeBriefEraseGate));
    expect(await fault(gate())).toBe("brief_erase_fence_fences_unreadable");
    await db.exec("CREATE ROLE fence_probe; GRANT USAGE ON SCHEMA sessions TO fence_probe; GRANT SELECT ON sessions.session_erasure_fences TO fence_probe");
    expect(await fault(asRole(db, "fence_probe", null, () => briefFencedTransaction(pool, takeBriefEraseGate)))).toBe("brief_erase_fence_fences_unreadable");
    // The migration grants the reader to no ambient role; with the migrator's grant the runtime role can decide.
    await db.exec(GRANT_FENCE_READER);
    expect(await gate()).toBe("definer");
    await fence(keyOf("definer"));
    expect(await asRole(db, "service_role", null, () => caught(check(keyOf("definer"))))).toBeInstanceOf(BriefSessionErased);
    await asRole(db, "service_role", null, () => check(keyOf("free")));
  });

  test("the reader (20261217010000) answers only for this exact key, and refuses what it cannot decide", async () => {
    const ask = async (...args: unknown[]) =>
      (await db.query<{ f: boolean }>("SELECT sessions.session_brief_write_fenced_v1($1,$2,$3,$4::text[]) AS f", args)).rows[0]!.f;
    const k = keyOf("reader-gone");
    await fence(k);
    expect(await ask(k.orgId, k.workspaceId, k.harness, ["reader-free", k.sessionId])).toBe(true);
    expect(await ask(k.orgId, k.workspaceId, k.harness, ["reader-free"])).toBe(false);
    for (const other of [["org-x", k.workspaceId, k.harness], [k.orgId, "ws-x", k.harness], [k.orgId, k.workspaceId, "codex"]])
      expect(await ask(...other, [k.sessionId])).toBe(false);
    for (const bad of [[null, k.workspaceId, k.harness, ["a"]], [k.orgId, k.workspaceId, k.harness, null], [k.orgId, k.workspaceId, k.harness, []],
      [k.orgId, k.workspaceId, k.harness, ["a", null]], [k.orgId, k.workspaceId, k.harness, ["a", "b", "c", "d", "e"]]])
      expect(await caught(ask(...bad))).toMatchObject({ code: "22023" });
    await db.exec("BEGIN ISOLATION LEVEL REPEATABLE READ");
    try {
      expect(await caught(ask(k.orgId, k.workspaceId, k.harness, ["a"]))).toMatchObject({ code: "40001" });
    } finally {
      await db.exec("ROLLBACK");
    }
    // No fence table is an error, never "not erased".
    await db.exec("BEGIN; ALTER TABLE sessions.session_erasure_fences RENAME TO fences_gone");
    try {
      expect(await caught(ask(k.orgId, k.workspaceId, k.harness, ["a"]))).toMatchObject({ code: "42P01" });
    } finally {
      await db.exec("ROLLBACK");
    }
  });
});
