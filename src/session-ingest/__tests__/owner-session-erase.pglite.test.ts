/**
 * Owner-only per-session erase, SQL side (20261211001000). PGlite, the whole schema, synthetic ids only.
 * Every refusal is checked to have written nothing (ZERO below), and every authorized path to have gone through the
 * unchanged operator begin.
 */
import { afterEach, describe, expect, setDefaultTimeout, test } from "bun:test";
import { PGlite } from "@electric-sql/pglite";
import { btree_gin } from "@electric-sql/pglite/contrib/btree_gin";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import { readFileSync, readdirSync } from "node:fs";
import { join } from "node:path";
import { applySupabaseSchema, REPO_ROOT } from "./pglite-schema.ts";
import { Hono } from "hono";
import { sqlEraseLedger } from "../../session-erase/runtime.ts";
import { OWNER_REFUSED_BODY, registerSessionEraseRoutes, sessionEraseConfig } from "../session-erase.ts";

setDefaultTimeout(120_000);
const open: PGlite[] = [];
afterEach(async () => { await Promise.all(open.splice(0).map((d) => d.close())); });

const ORG = "org-a", WS = "ws-a", SOURCE = "claude", SESSION = "s-1";
const KEY = [ORG, WS, SOURCE, SESSION] as const;
const OWNER = "user-owner", OTHER = "user-other";
const STORE = ["bucket", "96bulls", "a".repeat(64)] as const;
const NAMESPACE = "b".repeat(64);
const TRACE = "019a1f3c-8e2b-7c41-9d3a-5b6f0e2a7c18";
const REFUSED = (reason: string) => ({ authorized: false, reason });

/** Every table an erase, or an owner authorization, could write. */
const WRITTEN = ["session_erasure_receipts", "session_erasure_events", "session_erasure_fences", "session_erasure_scopes",
  "session_erasure_runs", "session_erasure_owner_bindings", "upload_deletions", "ingest_fence_versions", "ingest_fence_owners",
  "turn_session_fences"] as const;

async function database() {
  const db = new PGlite({ extensions: { btree_gin, pg_trgm } });
  open.push(db);
  await applySupabaseSchema(db, { until: null });
  await db.exec("GRANT USAGE ON SCHEMA sessions TO search_consumer_runtime,bulls96_read_api");
  for (const f of readdirSync(join(REPO_ROOT, "src/hoopdb/migrations")).sort())
    await db.exec(readFileSync(join(REPO_ROOT, "src/hoopdb/migrations", f), "utf8"));
  const rpc = async (fn: string, params: unknown[]) => {
    await db.exec("SET ROLE bulls96_session_ingest");
    try {
      let r = (await db.query<{ r: unknown }>(`SELECT sessions.${fn}(${params.map((_, i) => `$${i + 1}`).join(",")}) r`, params)).rows[0]?.r;
      if (typeof r === "string" && /^[{[]/.test(r)) r = JSON.parse(r);
      return r as any;
    } finally { await db.exec("RESET ROLE"); }
  };
  /** A pointer row of `user` for `session` (an alias of `canonical` when given), at a location the S3 begin accepts. */
  const pointer = async (user = OWNER, session = SESSION, o: { canonical?: string; machine?: string; azure?: boolean; deleted?: boolean } = {}) => {
    const machine = o.machine ?? `m-${user}`;
    await db.query(`INSERT INTO sessions.session_index(
      org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,storage_provider,bucket,manifest_key,content_sha256,raw_format,trace_id,canonical_session_id,deleted_at)
      VALUES($1,$2,$3,$4,$5,$6,now(),now(),$7,'bucket',$8,decode(repeat('ab',32),'hex'),'jsonl',$9,$10,$11)`,
      [ORG, WS, SOURCE, session, machine, user, o.azure ? "azure" : "s3",
        `96bulls/${ORG}/v1/ws=${WS}/m=${machine}/h=${SOURCE}/d=2026/11/11/s=${session}/manifest.json`, TRACE, o.canonical ?? null, o.deleted ? new Date() : null]);
    if (o.azure) await db.query("UPDATE sessions.session_index SET storage_namespace_sha256=$1 WHERE session_id=$2 AND machine_id=$3", [NAMESPACE, session, machine]);
  };
  const ownerBegin = (owner = OWNER, o: { session?: string; request?: string } = {}) =>
    rpc("ingest_owner_erase_begin", [ORG, WS, SOURCE, o.session ?? SESSION, owner, o.request ?? crypto.randomUUID(), ...STORE]);
  const ownerReceipt = (owner = OWNER, session: string = SESSION) => rpc("ingest_owner_erase_receipt", [ORG, WS, SOURCE, session, owner]);
  const operatorBegin = (request: string = crypto.randomUUID(), session: string = SESSION) =>
    rpc("ingest_operator_runtime_begin", [ORG, WS, SOURCE, session, request, "user", "operator", ...STORE]);
  const counts = async () => {
    const out: Record<string, number> = {};
    for (const t of WRITTEN) out[t] = (await db.query<{ n: number }>(`SELECT count(*)::int n FROM sessions.${t}`)).rows[0]!.n;
    return out;
  };
  const live = async () => (await db.query<{ n: number }>("SELECT count(*)::int n FROM sessions.session_index WHERE deleted_at IS NULL")).rows[0]!.n;
  return { db, rpc, pointer, ownerBegin, ownerReceipt, operatorBegin, counts, live };
}
const ZERO = Object.fromEntries(WRITTEN.map((t) => [t, 0]));
const code = (p: Promise<unknown>) => p.then(() => "ok", (e: { code?: string }) => e.code ?? "error");

describe("owner erase SQL: the proof", () => {
  test("the sole owner erases through the operator begin: receipt, fence, binding; the receipt actor is the owner", async () => {
    const d = await database();
    await d.pointer();
    const request = "req-owner-1";
    const r = await d.ownerBegin(OWNER, { request });
    expect(r).toMatchObject({ authorized: true, receipt: { orgId: ORG, workspaceId: WS, source: SOURCE, sessionId: SESSION, requestId: request, status: "in_progress", uploadsFenced: true, unreadable: true } });
    expect(Object.keys(r).sort()).toEqual(["authorized", "receipt"]);
    expect(await d.live()).toBe(0);
    expect((await d.db.query("SELECT owner_user_id,request_id FROM sessions.session_erasure_owner_bindings")).rows).toEqual([{ owner_user_id: OWNER, request_id: request }]);
    expect((await d.db.query("SELECT actor_kind,actor_id FROM sessions.session_erasure_receipts")).rows).toEqual([{ actor_kind: "user", actor_id: OWNER }]);
    // The receipt is exactly the operator's own render of the same row.
    expect(r.receipt).toEqual(await d.rpc("ingest_operator_erase_receipt", [...KEY]));
  });

  test("absent: no row anywhere is refused and writes nothing", async () => {
    const d = await database();
    expect(await d.ownerBegin()).toEqual(REFUSED("absent"));
    expect(await d.counts()).toEqual(ZERO);
  });

  test("foreign: another user's session is refused and writes nothing", async () => {
    const d = await database();
    await d.pointer(OTHER);
    expect(await d.ownerBegin()).toEqual(REFUSED("foreign"));
    expect(await d.counts()).toEqual(ZERO);
    expect(await d.live()).toBe(1);
  });

  test("mixed: each source alone, holding another user beside the caller, refuses and writes nothing", async () => {
    const sources: Record<string, (db: PGlite) => Promise<unknown>> = {
      "a second pointer": (db) => db.query(`INSERT INTO sessions.session_index(org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,storage_provider,bucket,manifest_key,content_sha256,raw_format,trace_id)
        VALUES($1,$2,$3,$4,'m-2',$5,now(),now(),'s3','bucket','96bulls/org-a/v1/ws=ws-a/m=m-2/h=claude/d=2026/11/11/s=s-1/manifest.json',decode(repeat('ab',32),'hex'),'jsonl',$6)`, [...KEY, OTHER, TRACE]),
      "a tombstoned pointer": (db) => db.query(`INSERT INTO sessions.session_index(org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,storage_provider,bucket,manifest_key,content_sha256,raw_format,trace_id,deleted_at)
        VALUES($1,$2,$3,$4,'m-2',$5,now(),now(),'s3','bucket','96bulls/org-a/v1/ws=ws-a/m=m-2/h=claude/d=2026/11/11/s=s-1/manifest.json',decode(repeat('ab',32),'hex'),'jsonl',$6,now())`, [...KEY, OTHER, TRACE]),
      "authenticated ownership": (db) => db.query("INSERT INTO sessions.ingest_session_ownership(org_id,workspace_id,user_id,origin_id,source,session_id) VALUES($1,$2,$5,'origin-1',$3,$4)", [...KEY, OTHER]),
      "a stored revision": (db) => db.query("INSERT INTO sessions.ingest_record_revisions(org_id,workspace_id,origin_id,record_id,revision,revision_id,digest,user_id,source,session_id) VALUES($1,$2,'origin-1','rec-1',1,'rec-1:r1',repeat('a',64),$5,$3,$4)", [...KEY, OTHER]),
      "a turn writer": (db) => db.query("INSERT INTO sessions.turn_writers(org_id,workspace_id,user_id,source,session_id) VALUES($1,$2,$5,$3,$4)", [...KEY, OTHER]),
    };
    for (const [name, seed] of Object.entries(sources)) {
      const d = await database();
      await d.pointer();
      await d.db.exec("SET session_replication_role = replica");
      await seed(d.db);
      await d.db.exec("SET session_replication_role = origin");
      expect({ name, result: await d.ownerBegin() }).toEqual({ name, result: REFUSED("mixed") });
      expect({ name, counts: await d.counts() }).toEqual({ name, counts: ZERO });
      expect({ name, live: await d.live() }).toEqual({ name, live: name === "a second pointer" ? 2 : 1 });
    }
  });

  /** A claim of `user` naming the session in its records, with the stage, outbox row and batch a buffered upload has. */
  async function claim(db: PGlite, user: string, o: { session?: string; sideRow?: boolean; records?: boolean; stageUser?: string; outboxUser?: string; batchUser?: string } = {}) {
    const session = o.session ?? SESSION, batch = `batch-${crypto.randomUUID()}`, token = crypto.randomUUID(), stage = crypto.randomUUID(), digest = "d".repeat(64);
    await db.exec("SET session_replication_role = replica");
    await db.query(`INSERT INTO sessions.ingest_batches(org_id,workspace_id,origin_id,batch_id,user_id,digest,receipt_id,state) VALUES($1,$2,'origin-1',$3,$4,$5,$6,'pending')`,
      [ORG, WS, batch, o.batchUser ?? user, digest, `rhr_${"c".repeat(64)}`]);
    await db.query(`INSERT INTO sessions.ingest_claim_attempts(claim_token,org_id,workspace_id,user_id,origin_id,batch_id,digest,epochs,records)
      VALUES($1,$2,$3,$4,'origin-1',$5,$6,'[]',$7::jsonb)`, [token, ORG, WS, user, batch, digest,
      JSON.stringify(o.records === false ? [] : [{ ord: 0, source: SOURCE, session_id: session, record_id: "rec-1", revision: 1, digest }])]);
    if (o.sideRow) await db.query(`INSERT INTO sessions.ingest_claim_sessions(claim_token,source,session_id,org_id,workspace_id,user_id,origin_id,batch_id,digest)
      VALUES($1,$2,$3,$4,$5,$6,'origin-1',$7,$8)`, [token, SOURCE, session, ORG, WS, user, batch, digest]);
    if (o.stageUser || o.outboxUser) {
      await db.query(`INSERT INTO sessions.ingest_stage_intents(stage_token,claim_token,org_id,workspace_id,user_id,origin_id,batch_id,digest,stage_key,stage_sha256,stage_bytes,group_ordinals,reset_epoch,expires_at)
        VALUES($1,$2,$3,$4,$5,'origin-1',$6,$7,$8,repeat('e',64),10,'[[0]]',0,now()+interval '1 day')`, [stage, token, ORG, WS, o.stageUser ?? user, batch, digest, `stage/${stage}`]);
      if (o.outboxUser) await db.query(`INSERT INTO sessions.ingest_buffer_outbox(org_id,workspace_id,origin_id,batch_id,user_id,digest,active_stage_token,state) VALUES($1,$2,'origin-1',$3,$4,$5,$6,'buffered')`,
        [ORG, WS, batch, o.outboxUser, digest, stage]);
    }
    await db.exec("SET session_replication_role = origin");
  }

  test("mixed through the pending writers: a claim's records (no side row), the side row, its stage, its outbox row, its batch, directory membership", async () => {
    const sources: Record<string, (db: PGlite) => Promise<unknown>> = {
      "claim records only, the side table empty": (db) => claim(db, OTHER),
      "the claim-sessions side row": (db) => claim(db, OTHER, { sideRow: true, records: false }),
      "the caller's claim staged by another user": (db) => claim(db, OWNER, { stageUser: OTHER }),
      "the caller's claim buffered under another user": (db) => claim(db, OWNER, { outboxUser: OTHER }),
      "the caller's claim on another user's batch": (db) => claim(db, OWNER, { batchUser: OTHER }),
      "directory membership": async (db) => {
        await db.exec("SET session_replication_role = replica");
        await db.query("INSERT INTO sessions.session_directory_users(org_id,workspace_id,harness,session_id,user_id,last_activity_at) VALUES($1,$2,$3,$4,$5,now())", [...KEY, OTHER]);
        await db.exec("SET session_replication_role = origin");
      },
    };
    for (const [name, seed] of Object.entries(sources)) {
      const d = await database();
      await d.pointer();
      await seed(d.db);
      expect({ name, result: await d.ownerBegin() }).toEqual({ name, result: REFUSED("mixed") });
      expect({ name, counts: await d.counts() }).toEqual({ name, counts: ZERO });
      expect({ name, live: await d.live() }).toEqual({ name, live: 1 });
    }
  });

  test("a pending claim of the caller alone is still the caller's: every pending source agreeing is `owner`", async () => {
    const d = await database();
    await d.pointer();
    await claim(d.db, OWNER, { sideRow: true, stageUser: OWNER });
    await d.db.exec("SET session_replication_role = replica");
    await d.db.query("INSERT INTO sessions.turn_writers(org_id,workspace_id,user_id,source,session_id) VALUES($1,$2,$5,$3,$4)", [...KEY, OWNER]);
    await d.db.exec("SET session_replication_role = origin");
    expect(await d.rpc("ingest_owner_erase_capability", [false])).toBeDefined();
    await d.db.exec("SET ROLE postgres");
    expect((await d.db.query<{ v: string }>("SELECT sessions.ingest_owner_erase_proof($1,$2,$3,ARRAY[$4],$5) v", [...KEY, OWNER])).rows[0]!.v).toBe("owner");
    expect((await d.db.query<{ v: string }>("SELECT sessions.ingest_owner_erase_proof($1,$2,$3,ARRAY[$4],$5) v", [...KEY, OTHER])).rows[0]!.v).toBe("foreign");
    await d.db.exec("RESET ROLE");
  });

  test("unknown: an open or failed write obligation (it names no user) refuses, and writes nothing", async () => {
    for (const failed of [false, true]) {
      const d = await database();
      await d.pointer();
      const writer = crypto.randomUUID();
      expect(await d.rpc("ingest_operator_runtime_write_begin", [JSON.stringify({ orgId: ORG, workspaceId: WS, writerId: writer, sessions: [[SOURCE, SESSION]], physicalSessions: [[SOURCE, SESSION]] })])).toBe(true);
      if (failed) await d.rpc("ingest_operator_runtime_write_failed", [ORG, WS, writer]);
      expect(await d.ownerBegin()).toEqual(REFUSED("unknown"));
      expect(await d.counts()).toEqual(ZERO);
      // Finished, the obligation is gone and the same call is the owner's.
      if (!failed) {
        await d.rpc("ingest_operator_runtime_write_finish", [ORG, WS, writer]);
        expect(await d.ownerBegin()).toMatchObject({ authorized: true });
      }
    }
  });

  test("the alias closure is one session: another user's row on an alias is mixed; the caller's own aliases are all fenced", async () => {
    const mixed = await database();
    await mixed.pointer(OWNER, SESSION);
    await mixed.pointer(OTHER, "s-alias", { canonical: SESSION });
    expect(await mixed.ownerBegin()).toEqual(REFUSED("mixed"));
    expect(await mixed.ownerBegin(OWNER, { session: "s-alias" })).toEqual(REFUSED("mixed"));
    expect(await mixed.ownerBegin(OTHER, { session: "s-alias" })).toEqual(REFUSED("mixed"));
    expect(await mixed.counts()).toEqual(ZERO);

    const own = await database();
    await own.pointer(OWNER, SESSION);
    await own.pointer(OWNER, "s-alias", { canonical: SESSION, machine: "m-2" });
    expect(await own.ownerBegin()).toMatchObject({ authorized: true, receipt: { sessionId: SESSION } });
    expect((await own.db.query<{ session_id: string }>("SELECT session_id FROM sessions.session_erasure_fences ORDER BY 1")).rows.map((r) => r.session_id)).toEqual([SESSION, "s-alias"]);
    expect(await own.live()).toBe(0);
  });

  test("unknown: an ambiguous or oversized alias closure answers like any refusal, never the operator's RH013 / RH010", async () => {
    const ambiguous = await database();
    await ambiguous.pointer(OWNER, "s-phys", { canonical: SESSION });
    await ambiguous.pointer(OWNER, "s-phys", { canonical: "s-2", machine: "m-2" });
    expect(await code(ambiguous.operatorBegin())).toBe("RH013");
    expect(await ambiguous.ownerBegin()).toEqual(REFUSED("unknown"));
    expect(await ambiguous.counts()).toEqual(ZERO);

    const oversized = await database();
    await oversized.db.exec("SET session_replication_role = replica");
    await oversized.db.query(`INSERT INTO sessions.session_index(org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,storage_provider,bucket,manifest_key,content_sha256,raw_format,trace_id,canonical_session_id)
      SELECT $1,$2,$3,'s-alias-'||g,'m-1',$5,now(),now(),'s3','bucket','k',decode(repeat('ab',32),'hex'),'jsonl',$6,$4 FROM generate_series(1,257) g`, [...KEY, OWNER, TRACE]);
    await oversized.db.exec("SET session_replication_role = origin");
    expect(await code(oversized.operatorBegin())).toBe("RH010");
    expect(await oversized.ownerBegin()).toEqual(REFUSED("unknown"));
    expect(await oversized.counts()).toEqual(ZERO);
  });

  test("the caller's own tombstoned pointer is still the caller's session", async () => {
    const d = await database();
    await d.pointer(OWNER, SESSION, { deleted: true });
    expect(await d.ownerBegin()).toMatchObject({ authorized: true, receipt: { status: "in_progress" } });
  });
});

describe("owner erase SQL: the durable binding, request ids and the operator route", () => {
  /** The operator runtime's purge: after it no pointer, directory or ownership row names the session. */
  async function purge(d: Awaited<ReturnType<typeof database>>) {
    const lease = crypto.randomUUID();
    expect(await d.rpc("ingest_operator_runtime_next", [lease])).toMatchObject({ sessionId: SESSION });
    await d.rpc("ingest_operator_runtime_purge", [...KEY, lease]);
    await d.rpc("ingest_operator_runtime_release", [...KEY, lease]);
    expect((await d.db.query("SELECT 1 FROM sessions.session_index")).rows).toEqual([]);
  }

  test("after the purge the bound owner still reads the receipt and retries; the proof is not repeated", async () => {
    const d = await database();
    await d.pointer();
    const first = await d.ownerBegin(OWNER, { request: "req-1" });
    await purge(d);
    expect(await d.ownerReceipt()).toEqual({ authorized: true, receipt: await d.rpc("ingest_operator_erase_receipt", [...KEY]) });
    const again = await d.ownerBegin(OWNER, { request: "req-2" });
    expect(again).toMatchObject({ authorized: true, receipt: { requestId: "req-1", requestedAt: first.receipt.requestedAt } });
    expect((await d.db.query("SELECT request_id FROM sessions.session_erasure_owner_bindings")).rows).toEqual([{ request_id: "req-1" }]);
    expect((await d.db.query("SELECT count(*)::int n FROM sessions.session_erasure_receipts")).rows).toEqual([{ n: 1 }]);
  });

  test("a foreign caller after the owner's erase is refused on POST and GET, even presenting the owner's request id", async () => {
    const d = await database();
    await d.pointer();
    await d.ownerBegin(OWNER, { request: "req-1" });
    const before = await d.counts();
    expect(await d.ownerBegin(OTHER, { request: "req-1" })).toEqual(REFUSED("foreign"));
    expect(await d.ownerBegin(OTHER)).toEqual(REFUSED("foreign"));
    expect(await d.ownerReceipt(OTHER)).toEqual(REFUSED("unbound"));
    // No `repeated` event, no second binding: the refusals wrote nothing.
    expect(await d.counts()).toEqual(before);
    await purge(d);
    const purged = await d.counts();
    expect(await d.ownerBegin(OTHER, { request: "req-1" })).toEqual(REFUSED("foreign"));
    expect(await d.ownerReceipt(OTHER)).toEqual(REFUSED("unbound"));
    expect(await d.counts()).toEqual(purged);
    expect(purged.session_erasure_owner_bindings).toBe(1);
  });

  test("operator first: the owner, even with the operator's request id, is refused before and after the purge; the receipt is untouched", async () => {
    const d = await database();
    await d.pointer();
    const operator = await d.operatorBegin("req-shared");
    const before = await d.counts();
    expect(await d.ownerBegin(OWNER, { request: "req-shared" })).toEqual(REFUSED("unknown"));
    expect(await d.ownerBegin(OWNER)).toEqual(REFUSED("unknown"));
    expect(await d.ownerReceipt()).toEqual(REFUSED("unbound"));
    expect(await d.counts()).toEqual(before);
    await purge(d);
    const purged = await d.counts();
    expect(await d.ownerBegin(OWNER, { request: "req-shared" })).toEqual(REFUSED("unknown"));
    expect(await d.ownerReceipt()).toEqual(REFUSED("unbound"));
    expect(await d.counts()).toEqual(purged);
    expect(purged.session_erasure_owner_bindings).toBe(0);
    expect((await d.db.query("SELECT actor_id,request_id FROM sessions.session_erasure_receipts")).rows).toEqual([{ actor_id: "operator", request_id: "req-shared" }]);
    expect((await d.rpc("ingest_operator_erase_receipt", [...KEY])).requestedAt).toBe(operator.requestedAt);
  });

  test("owner first: the operator route is unchanged and returns the existing receipt, with a fresh or the same request id; the actor stays the owner", async () => {
    const d = await database();
    await d.pointer();
    const owner = await d.ownerBegin(OWNER, { request: "req-1" });
    for (const request of ["req-operator", "req-1"]) {
      const r = await d.operatorBegin(request);
      expect(r).toMatchObject({ requestId: "req-1", requestedAt: owner.receipt.requestedAt });
    }
    expect((await d.db.query("SELECT actor_kind,actor_id FROM sessions.session_erasure_receipts")).rows).toEqual([{ actor_kind: "user", actor_id: OWNER }]);
    expect(await d.ownerReceipt()).toMatchObject({ authorized: true });
  });

  test("a failed operator fence left a fence and a failed receipt: the owner is unknown, not resumed", async () => {
    const d = await database();
    await d.pointer();
    await d.db.exec("SET session_replication_role = replica");
    await d.db.query(`INSERT INTO sessions.session_directory_users(org_id,workspace_id,harness,session_id,user_id,last_activity_at)
      SELECT $1,$2,$3,$4,'u-'||g,now() FROM generate_series(1,70) g`, [...KEY]);
    await d.db.exec("SET session_replication_role = origin");
    expect(await d.operatorBegin()).toMatchObject({ status: "failed", failure: { step: "fence", code: "RH010" } });
    await d.db.exec("SET session_replication_role = replica; DELETE FROM sessions.session_directory_users; SET session_replication_role = origin");
    const before = await d.counts();
    expect(await d.ownerBegin()).toEqual(REFUSED("unknown"));
    expect(await d.counts()).toEqual(before);
  });

  test("an alias retry is not the bound target: refused, and nothing new is written", async () => {
    const d = await database();
    await d.pointer(OWNER, SESSION);
    await d.pointer(OWNER, "s-alias", { canonical: SESSION, machine: "m-2" });
    await d.ownerBegin();
    const before = await d.counts();
    expect(await d.ownerBegin(OWNER, { session: "s-alias" })).toEqual(REFUSED("unknown"));
    expect(await d.ownerReceipt(OWNER, "s-alias")).toEqual(REFUSED("unbound"));
    expect(await d.counts()).toEqual(before);
  });

  test("a request id already used on another target is refused by the operator begin as today, and the proof's transaction keeps nothing", async () => {
    const d = await database();
    await d.pointer(OWNER, SESSION);
    await d.pointer(OWNER, "s-2", { machine: "m-2" });
    await d.ownerBegin(OWNER, { request: "req-1" });
    const before = await d.counts();
    expect(await code(d.ownerBegin(OWNER, { session: "s-2", request: "req-1" }))).toBe("22023");
    expect(await d.counts()).toEqual(before);
    expect(await d.ownerReceipt(OWNER, "s-2")).toEqual(REFUSED("unbound"));
    // A fresh id erases the second session.
    expect(await d.ownerBegin(OWNER, { session: "s-2", request: "req-2" })).toMatchObject({ authorized: true, receipt: { sessionId: "s-2", requestId: "req-2" } });
  });

  test("the owner receipt: absent, never erased, and operator-only targets are all `unbound`; it reads in a read-only transaction", async () => {
    const d = await database();
    expect(await d.ownerReceipt()).toEqual(REFUSED("unbound"));
    await d.pointer();
    expect(await d.ownerReceipt()).toEqual(REFUSED("unbound"));
    await d.ownerBegin();
    await d.db.exec("BEGIN READ ONLY; SET LOCAL ROLE bulls96_session_ingest");
    try {
      expect((await d.db.query<{ r: any }>("SELECT sessions.ingest_owner_erase_receipt($1,$2,$3,$4,$5) r", [...KEY, OWNER])).rows[0]!.r).toMatchObject({ authorized: true });
      expect((await d.db.query<{ r: any }>("SELECT sessions.ingest_owner_erase_capability(false) r")).rows[0]!.r).toEqual({ sessionDeleteOwn: true });
    } finally { await d.db.exec("ROLLBACK"); }
  });

  test("the binding is append-only", async () => {
    const d = await database();
    await d.pointer();
    await d.ownerBegin();
    expect(await code(d.db.exec("UPDATE sessions.session_erasure_owner_bindings SET owner_user_id='x'"))).toBe("55000");
    expect(await code(d.db.exec("DELETE FROM sessions.session_erasure_owner_bindings"))).toBe("55000");
    expect(await code(d.db.exec("TRUNCATE sessions.session_erasure_owner_bindings"))).toBe("55000");
  });
});

describe("owner erase SQL: the gate, the operator's own refusals, the variants, privileges and readiness", () => {
  /** The advisory locks on the global erase gate this transaction holds after one owner begin inside it. */
  async function gateAfter(d: Awaited<ReturnType<typeof database>>, owner: string, request: string) {
    await d.db.exec("BEGIN; SET LOCAL ROLE bulls96_session_ingest");
    try {
      const r = (await d.db.query<{ r: any }>("SELECT sessions.ingest_owner_erase_begin($1,$2,$3,$4,$5,$6,$7,$8,$9) r", [...KEY, owner, request, ...STORE])).rows[0]!.r;
      await d.db.exec("RESET ROLE");
      const locks = (await d.db.query<{ mode: string; granted: boolean }>("SELECT mode,granted FROM pg_locks WHERE locktype='advisory' AND classid=961996 AND objid=50000")).rows;
      return { r, locks };
    } finally { await d.db.exec("ROLLBACK"); }
  }

  test("an authorized erase takes the gate exclusively and still holds it when the call returns", async () => {
    const d = await database();
    await d.pointer();
    const { r, locks } = await gateAfter(d, OWNER, "req-1");
    expect(r.authorized).toBe(true);
    // (It also holds the operator begin's own locks; the exclusive gate is the one that matters.)
    expect(locks).toContainEqual({ mode: "ExclusiveLock", granted: true });
    expect(locks.every((l) => l.granted)).toBe(true);
    // Rolled back: nothing of it remains.
    expect(await d.counts()).toEqual(ZERO);
  });

  test("a refused request never takes the gate, shared or exclusive: absent, foreign, mixed, unknown, and a stranger after the erase", async () => {
    const seeds: Record<string, (d: Awaited<ReturnType<typeof database>>) => Promise<unknown>> = {
      absent: async () => {},
      foreign: (d) => d.pointer(OTHER),
      mixed: async (d) => { await d.pointer(OWNER); await d.pointer(OTHER, SESSION, { machine: "m-2" }); },
      unknown: async (d) => { await d.pointer(OWNER); await d.operatorBegin(); },
      "foreign (bound to another)": async (d) => { await d.pointer(OTHER); await d.ownerBegin(OTHER); },
    };
    for (const [name, seed] of Object.entries(seeds)) {
      const d = await database();
      await seed(d);
      const before = await d.counts();
      const { r, locks } = await gateAfter(d, OWNER, "req-x");
      expect({ name, authorized: r.authorized, reason: r.reason, locks }).toEqual({ name, authorized: false, reason: name.split(" ")[0], locks: [] });
      expect(await d.counts()).toEqual(before);
    }
  });

  test("a bound owner's retry of an erase that is not failed returns the receipt without the gate and without a write", async () => {
    const d = await database();
    await d.pointer();
    const first = await d.ownerBegin(OWNER, { request: "req-1" });
    const before = await d.counts();
    const { r, locks } = await gateAfter(d, OWNER, "req-2");
    expect(r).toEqual({ authorized: true, receipt: first.receipt });
    expect(locks).toEqual([]);
    expect(await d.counts()).toEqual(before);
  });

  test("a bound owner's retry of a FAILED erase takes the gate and retries it in place", async () => {
    const d = await database();
    await d.pointer();
    await d.ownerBegin(OWNER, { request: "req-1" });
    await d.db.exec("SET session_replication_role = replica");
    await d.db.query(`UPDATE sessions.session_erasure_receipts SET status='failed',failure='{"step":"fence","code":"RH010","retryable":true}'::jsonb`);
    await d.db.exec("SET session_replication_role = origin");
    const { r, locks } = await gateAfter(d, OWNER, "req-2");
    expect(r).toMatchObject({ authorized: true, receipt: { status: "in_progress", failure: null } });
    expect(locks).toContainEqual({ mode: "ExclusiveLock", granted: true });
    // A stranger's retry of the same failed erase is refused, without the gate.
    expect(await gateAfter(d, OTHER, "req-3")).toEqual({ r: REFUSED("foreign"), locks: [] });
  });

  test("a repeatable-read transaction is refused before anything is read", async () => {
    const d = await database();
    await d.pointer();
    await d.db.exec("BEGIN ISOLATION LEVEL REPEATABLE READ; SET LOCAL ROLE bulls96_session_ingest");
    try {
      expect(await code(d.db.query("SELECT sessions.ingest_owner_erase_begin($1,$2,$3,$4,$5,$6,$7,$8,$9)", [...KEY, OWNER, "req-1", ...STORE]))).toBe("40001");
    } finally { await d.db.exec("ROLLBACK"); }
  });

  test("ownership is decided first: in an org the operator erase does not support, the owner gets RH011 and a non-owner the plain refusal", async () => {
    const d = await database();
    await d.pointer();
    await d.db.exec("SET session_replication_role = replica");
    // A buffered batch puts the org in the mode the operator erase refuses (ingest_operator_erase_ordered).
    await d.db.query("INSERT INTO sessions.ingest_batches(org_id,workspace_id,origin_id,batch_id,user_id,digest,receipt_id,state,publication_state) VALUES($1,$2,'origin-9','batch-buffered',$3,repeat('d',64),'rhr_'||repeat('c',64),'pending','buffered')", [ORG, WS, OWNER]);
    await d.db.exec("SET session_replication_role = origin");
    expect(await d.ownerBegin(OTHER)).toEqual(REFUSED("foreign"));
    expect(await code(d.ownerBegin())).toBe("RH011");
    expect(await d.counts()).toEqual(ZERO);
    expect(await d.live()).toBe(1);
    expect(await d.rpc("ingest_owner_erase_capability", [false])).toEqual({ sessionDeleteOwn: false });
  });

  test("the operator begin's own location refusal (RH013) reaches the proven owner only, and keeps no binding", async () => {
    const d = await database();
    await d.pointer();
    await d.db.exec("UPDATE sessions.session_index SET bucket='other-bucket'");
    expect(await code(d.ownerBegin())).toBe("RH013");
    expect(await d.counts()).toEqual(ZERO);
    await d.db.exec("UPDATE sessions.session_index SET user_id='user-other'");
    expect(await d.ownerBegin()).toEqual(REFUSED("foreign"));
  });

  test("the Azure variant: the same proof, the Azure operator begin; each entry refuses the other variant's pointers after the proof", async () => {
    const d = await database();
    await d.pointer(OWNER, SESSION, { azure: true });
    const azure = (owner: string, namespace: string | null = NAMESPACE) => d.rpc("ingest_owner_erase_begin_azure", [...KEY, owner, crypto.randomUUID(), ...STORE, namespace]);
    expect(await azure(OTHER)).toEqual(REFUSED("foreign"));
    expect(await code(azure(OWNER, null))).toBe("RH013");
    expect(await code(azure(OWNER, "not-a-digest"))).toBe("RH013");
    expect(await code(d.ownerBegin())).toBe("RH013"); // the S3 entry on Azure pointers
    expect(await d.counts()).toEqual(ZERO);
    expect(await azure(OWNER)).toMatchObject({ authorized: true, receipt: { status: "in_progress", uploadsFenced: true } });
    expect((await d.db.query("SELECT storage_namespace_sha256 FROM sessions.session_erasure_runs")).rows).toEqual([{ storage_namespace_sha256: NAMESPACE }]);
    expect((await d.db.query("SELECT owner_user_id FROM sessions.session_erasure_owner_bindings")).rows).toEqual([{ owner_user_id: OWNER }]);
    expect(await d.ownerReceipt()).toMatchObject({ authorized: true });
    // The bound owner's retry answers without the gate, and still only for the run's own destination, as the Azure
    // operator begin answers a retry.
    expect(await azure(OWNER)).toMatchObject({ authorized: true, receipt: { status: "in_progress" } });
    expect(await code(azure(OWNER, "c".repeat(64)))).toBe("RH013");
    expect(await code(d.rpc("ingest_owner_erase_begin_azure", [...KEY, OWNER, "req-other", "other-bucket", STORE[1], STORE[2], NAMESPACE]))).toBe("RH013");
    // And the S3 entry refuses a retry of an erase that runs under the Azure lifecycle, exactly as the S3 operator
    // begin refuses it; the operator's answer and the owner's are the same code.
    expect(await code(d.operatorBegin())).toBe("RH013");
    expect(await code(d.ownerBegin())).toBe("RH013");
    expect(await d.ownerBegin(OTHER)).toEqual(REFUSED("foreign")); // a stranger still learns nothing of it
  });

  test("the S3 runtime: a bound retry through the Azure entry is refused, as the Azure operator begin refuses a run that is not its own", async () => {
    const d = await database();
    await d.pointer();
    await d.ownerBegin(OWNER, { request: "req-1" });
    const azureOperator = d.rpc("ingest_operator_runtime_begin_azure", [...KEY, "req-2", "user", "operator", ...STORE, NAMESPACE]);
    expect(await code(azureOperator)).toBe("RH013");
    expect(await code(d.rpc("ingest_owner_erase_begin_azure", [...KEY, OWNER, "req-2", ...STORE, NAMESPACE]))).toBe("RH013");
    // The S3 entry still answers the bound owner.
    expect(await d.ownerBegin(OWNER, { request: "req-3" })).toMatchObject({ authorized: true, receipt: { requestId: "req-1" } });
  });

  test("privileges: only the ingest role calls the four entries; the proof and the shared body are not callable by it", async () => {
    const d = await database();
    await d.pointer();
    const as = async (role: string, sql: string, params: unknown[]) => {
      await d.db.exec(`SET ROLE ${role}`);
      try { return await code(d.db.query(sql, params)); } finally { await d.db.exec("RESET ROLE"); }
    };
    for (const role of ["bulls96_read_api", "search_consumer_runtime"]) {
      expect(await as(role, "SELECT sessions.ingest_owner_erase_begin($1,$2,$3,$4,$5,$6,$7,$8,$9)", [...KEY, OWNER, "r", ...STORE])).toBe("42501");
      expect(await as(role, "SELECT sessions.ingest_owner_erase_begin_azure($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)", [...KEY, OWNER, "r", ...STORE, NAMESPACE])).toBe("42501");
      expect(await as(role, "SELECT sessions.ingest_owner_erase_receipt($1,$2,$3,$4,$5)", [...KEY, OWNER])).toBe("42501");
      expect(await as(role, "SELECT sessions.ingest_owner_erase_capability(false)", [])).toBe("42501");
    }
    expect(await as("bulls96_session_ingest", "SELECT sessions.ingest_owner_erase_proof($1,$2,$3,ARRAY[$4],$5)", [...KEY, OWNER])).toBe("42501");
    expect(await as("bulls96_session_ingest", "SELECT sessions.ingest_owner_erase_begin_any($1,$2,$3,$4,$5,$6,$7,$8,$9,NULL)", [...KEY, OWNER, "r", ...STORE])).toBe("42501");
    expect(await as("bulls96_session_ingest", "SELECT sessions.ingest_owner_erase_decide($1,$2,$3,$4,$5)", [...KEY, OWNER])).toBe("42501");
    expect(await as("bulls96_session_ingest", "SELECT 1 FROM sessions.session_erasure_owner_bindings", [])).toBe("42501");
    // The owner of the functions calling an entry directly is not the ingest role: refused by the role guard.
    expect(await code(d.db.query("SELECT sessions.ingest_owner_erase_begin($1,$2,$3,$4,$5,$6,$7,$8,$9)", [...KEY, OWNER, "r", ...STORE]))).toBe("42501");
    expect(await d.counts()).toEqual(ZERO);
  });

  test("malformed ids are refused (22023) before the gate or any read", async () => {
    const d = await database();
    await d.pointer();
    for (const args of [[ORG, WS, SOURCE, SESSION, "", "r"], [ORG, WS, SOURCE, SESSION, OWNER, ""], [ORG, WS, SOURCE, "", OWNER, "r"], [ORG, WS, SOURCE, SESSION, null, "r"]])
      expect(await code(d.rpc("ingest_owner_erase_begin", [...args, ...STORE]))).toBe("22023");
    expect(await d.counts()).toEqual(ZERO);
  });

  test("readiness: true only when every org is in a supported storage mode and the ingest role may execute the entries; it writes nothing", async () => {
    const d = await database();
    expect(await d.rpc("ingest_owner_erase_capability", [false])).toEqual({ sessionDeleteOwn: true });
    expect(await d.rpc("ingest_owner_erase_capability", [true])).toEqual({ sessionDeleteOwn: true });
    expect(await code(d.rpc("ingest_owner_erase_capability", [null]))).toBe("22023");
    expect((await d.db.query<{ v: string }>("SELECT provolatile::text v FROM pg_proc WHERE oid='sessions.ingest_owner_erase_capability(boolean)'::regprocedure")).rows).toEqual([{ v: "s" }]);
    expect((await d.db.query<{ v: string }>("SELECT provolatile::text v FROM pg_proc WHERE oid='sessions.ingest_owner_erase_receipt(text,text,text,text,text)'::regprocedure")).rows).toEqual([{ v: "s" }]);
    // Another org in buffered mode: one deployment-wide answer must not be contradicted by it.
    await d.db.exec("SET session_replication_role = replica");
    await d.db.query("INSERT INTO sessions.ingest_batches(org_id,workspace_id,origin_id,batch_id,user_id,digest,receipt_id,state,publication_state) VALUES('org-elsewhere','ws-x','origin-9','batch-buffered','user-x',repeat('d',64),'rhr_'||repeat('c',64),'pending','buffered')");
    await d.db.exec("SET session_replication_role = origin");
    expect(await d.rpc("ingest_owner_erase_capability", [false])).toEqual({ sessionDeleteOwn: false });
    await d.db.exec("SET session_replication_role = replica; DELETE FROM sessions.ingest_batches; SET session_replication_role = origin");
    expect(await d.rpc("ingest_owner_erase_capability", [false])).toEqual({ sessionDeleteOwn: true });
    // A gate trigger disabled or dropped: a writer could then land between the proof and the fence, so not ready.
    for (const [table, trigger] of [["ingest_fence_owners", "ingest_erase_fence_owner_lock"], ["session_index", "ingest_erase_fence_index_lock"], ["session_directory", "ingest_erase_fence_directory_lock"]]) {
      await d.db.exec(`ALTER TABLE sessions.${table} DISABLE TRIGGER ${trigger}`);
      expect({ trigger, ready: await d.rpc("ingest_owner_erase_capability", [false]) }).toEqual({ trigger, ready: { sessionDeleteOwn: false } });
      await d.db.exec(`ALTER TABLE sessions.${table} ENABLE TRIGGER ${trigger}`);
      expect(await d.rpc("ingest_owner_erase_capability", [false])).toEqual({ sessionDeleteOwn: true });
    }
    // The grant withdrawn from the variant's entry: not ready for that variant, the other unaffected.
    await d.db.exec("REVOKE EXECUTE ON FUNCTION sessions.ingest_owner_erase_begin_azure(text,text,text,text,text,text,text,text,text,text) FROM bulls96_session_ingest");
    expect(await d.rpc("ingest_owner_erase_capability", [true])).toEqual({ sessionDeleteOwn: false });
    expect(await d.rpc("ingest_owner_erase_capability", [false])).toEqual({ sessionDeleteOwn: true });
    expect(await d.counts()).toEqual(ZERO);
  });
});

describe("owner erase end to end: the route, the SQL service and the database", () => {
  const SECRET = "synthetic-route-secret-0123456789abcdef";
  const PATH = `/internal/v1/session-erase/organizations/${ORG}/workspaces/${WS}/sources/${SOURCE}/sessions/${SESSION}`;
  const AUTH = { authorization: `Bearer ${SECRET}`, "content-type": "application/json" };
  async function served(azure = false) {
    const d = await database();
    const run = async (text: string, params: unknown[]) => {
      await d.db.exec("SET ROLE bulls96_session_ingest");
      try { return { rows: (await d.db.query<Record<string, unknown>>(text, params)).rows }; } finally { await d.db.exec("RESET ROLE"); }
    };
    const app = new Hono();
    const lines: Record<string, unknown>[] = [];
    registerSessionEraseRoutes(app, sessionEraseConfig({ SESSION_ERASE_API_ENABLED: "1", SESSION_ERASE_API_SECRET: SECRET, SESSION_ERASE_OWNER_API_ENABLED: "1" }), (l) => lines.push(l),
      sqlEraseLedger(run, { bucket: STORE[0], keyRoot: STORE[1], storeRef: STORE[2], ...(azure ? { storageNamespaceSha256: NAMESPACE } : {}) }));
    const post = (user: string, request = "req-1", path = PATH) => app.request(`${path}/owners/${user}`, { method: "POST", headers: AUTH, body: JSON.stringify({ requestId: request, actor: { kind: "user", id: user } }) });
    const get = (user: string, path = PATH) => app.request(`${path}/owners/${user}`, { headers: AUTH });
    const capability = () => app.request("/internal/v1/session-erase/capabilities", { headers: AUTH });
    return { ...d, app, lines, post, get, capability };
  }

  test("owner: 202 with the receipt, then GET 200; a stranger: the uniform 403 on both, nothing written; operator route still serves the same receipt", async () => {
    const s = await served();
    await s.pointer();
    expect([(await s.get(OWNER)).status, await (await s.get(OWNER)).json()]).toEqual([403, OWNER_REFUSED_BODY]); // never erased: still 403, not 404
    expect(await s.counts()).toEqual(ZERO);
    const stranger = await s.post(OTHER);
    expect([stranger.status, await stranger.json()]).toEqual([403, OWNER_REFUSED_BODY]);
    expect(await s.counts()).toEqual(ZERO);
    const posted = await s.post(OWNER);
    const receipt = await posted.json();
    expect(posted.status).toBe(202);
    expect(receipt).toMatchObject({ orgId: ORG, sessionId: SESSION, requestId: "req-1", status: "in_progress", uploadsFenced: true });
    const got = await s.get(OWNER);
    expect([got.status, await got.json()]).toEqual([200, receipt]);
    for (const res of [await s.get(OTHER), await s.post(OTHER, "req-1"), await s.post(OTHER, "req-9")]) expect([res.status, await res.json()]).toEqual([403, OWNER_REFUSED_BODY]);
    const operator = await s.app.request(PATH, { headers: AUTH });
    expect([operator.status, await operator.json()]).toEqual([200, receipt]);
    expect(s.lines.filter((l) => l.status === 403).map((l) => l.reason)).toEqual(["unbound", "unbound", "foreign", "unbound", "foreign", "foreign"]);
    expect(JSON.stringify(s.lines)).not.toContain(ORG);
  });

  test("operator first, then the owner with the same request id: 403; the operator's receipt is unchanged", async () => {
    const s = await served();
    await s.pointer();
    const body = JSON.stringify({ requestId: "req-shared", actor: { kind: "user", id: "operator" } });
    const operator = await (await s.app.request(PATH, { method: "POST", headers: AUTH, body })).json();
    for (const res of [await s.post(OWNER, "req-shared"), await s.get(OWNER)]) expect([res.status, await res.json()]).toEqual([403, OWNER_REFUSED_BODY]);
    expect(await (await s.app.request(PATH, { headers: AUTH })).json()).toEqual(operator);
  });

  test("the proven owner in an unsupported org gets 503 unsupported_storage; a stranger there still 403; the capability is false", async () => {
    const s = await served();
    await s.pointer();
    await s.db.exec("SET session_replication_role = replica");
    await s.db.query("INSERT INTO sessions.ingest_batches(org_id,workspace_id,origin_id,batch_id,user_id,digest,receipt_id,state,publication_state) VALUES($1,$2,'origin-9','batch-buffered',$3,repeat('d',64),'rhr_'||repeat('c',64),'pending','buffered')", [ORG, WS, OWNER]);
    await s.db.exec("SET session_replication_role = origin");
    const owner = await s.post(OWNER);
    expect([owner.status, await owner.json()]).toEqual([503, { error: "unsupported_storage", feature: "session_erase" }]);
    expect((await s.post(OTHER)).status).toBe(403);
    expect(await s.counts()).toEqual(ZERO);
    expect(await (await s.capability()).json()).toEqual({ features: { session_delete_own: false } });
  });

  test("capabilities: true on a ready database for both variants, and it writes nothing", async () => {
    for (const azure of [false, true]) {
      const s = await served(azure);
      const res = await s.capability();
      expect([azure, res.status, await res.json()]).toEqual([azure, 200, { features: { session_delete_own: true } }]);
      expect(await s.counts()).toEqual(ZERO);
    }
  });

  test("the Azure runtime erases through the Azure entry", async () => {
    const s = await served(true);
    await s.pointer(OWNER, SESSION, { azure: true });
    expect((await s.post(OTHER)).status).toBe(403);
    expect((await s.post(OWNER)).status).toBe(202);
    expect((await s.get(OWNER)).status).toBe(200);
    expect((await s.db.query("SELECT storage_namespace_sha256 FROM sessions.session_erasure_runs")).rows).toEqual([{ storage_namespace_sha256: NAMESPACE }]);
  });
});

