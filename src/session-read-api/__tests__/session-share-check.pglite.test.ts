/**
 * GET /v1/sessions/:sessionId/share-check end to end: the route over the real function (20261216060000), every
 * migration applied in PGlite, executed AS the read role. Synthetic ids only.
 */
import { afterAll, beforeAll, describe, expect, setDefaultTimeout, test } from "bun:test";
import { mkdtempSync, readdirSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { PGlite } from "@electric-sql/pglite";
import { btree_gin } from "@electric-sql/pglite/contrib/btree_gin";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import { createReadApi, type VerifiedIdentity } from "../app.ts";
import { poolTenantRunner, sqlLiveness, sqlOperatorErased, type TenantRunner } from "../liveness.ts";
import { serviceCanonicalDeps } from "../service-canonical.ts";
import { fencedSessionShareCheck, sqlSessionShareCheck } from "../session-share-check.ts";
import { parseVerifiedWorkspaces, sessionShareTranscript } from "../session-share-transcript.ts";
import { batch, record } from "../../session-ingest/__tests__/support.ts";
import { s3Ledger, s3LedgerKeys } from "../../session-ingest/ledger-s3.ts";
import { deliveryAccount, prepareDelivery } from "../../session-ingest/vendor/delivery/prepare.ts";
import { writeBatchObjects } from "../../session-ingest/writer.ts";
import { layoutComponent } from "../../shared/layout-component.ts";
import { objectKey } from "../../shared/vendor.ts";
import { buildLockerStore } from "../../shared/locker.ts";
import { canonicalManifestIdentity } from "../../shared/manifest-identity.ts";
import { SESSION_BOOTSTRAP_FILES } from "../../hoopdb/session-bootstrap-chain.ts";

setDefaultTimeout(120_000);
const root = join(import.meta.dir, "../../..");
const read = (path: string) => readFileSync(join(root, path), "utf8");
const sql = (path: string) => read(path).split("\n").filter((l) => !l.startsWith("\\")).join("\n");
const OWNER = "user-owner", OTHER = "user-other", THIRD = "user-third";
const owner: VerifiedIdentity = { userId: OWNER, orgId: "org-a", workspaceId: "ws-a", scopes: ["rth:read"] };
const FN = "sessions.session_share_check_for(text,text,text,timestamptz)";

let db: PGlite;
let run: TenantRunner;
beforeAll(async () => {
  db = new PGlite({ extensions: { btree_gin, pg_trgm } });
  await db.exec(read("supabase/tests/supabase_shim.sql"));
  for (const f of SESSION_BOOTSTRAP_FILES) await db.exec(read(f));
  for (const f of readdirSync(join(root, "supabase/migrations")).sort()) await db.exec(read(`supabase/migrations/${f}`));
  await db.exec(sql("supabase/bootstrap/session_read_api_role.sql"));
  run = poolTenantRunner({
    async connect() {
      await db.exec("SET ROLE bulls96_read_api");
      return { query: (t: string, p?: unknown[]) => db.query(t, p) as Promise<{ rows: unknown[] }>, release: () => void db.exec("RESET ROLE") };
    },
  });
});
afterAll(async () => { await db.close(); });

async function pointer(session: string, o: { user?: string; org?: string; ws?: string; source?: string; machine?: string; canonical?: string; deleted?: boolean } = {}) {
  await db.query(`INSERT INTO sessions.session_index(org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,
      storage_provider,bucket,manifest_key,content_sha256,raw_format,trace_id,canonical_session_id,deleted_at)
    VALUES($1,$2,$3,$4,$5,$6,now(),now(),'s3','bucket','k/'||$4||$5,decode(repeat('ab',32),'hex'),'jsonl','019a1f3c-8e2b-7c41-9d3a-5b6f0e2a7c18',$7,CASE WHEN $8 THEN now() END)`,
    [o.org ?? "org-a", o.ws ?? "ws-a", o.source ?? "claude", session, o.machine ?? "m-1", o.user ?? OWNER, o.canonical ?? null, o.deleted ?? false]);
}
/** Seeds past foreign keys and guards: only what the check reads matters here. */
async function raw(text: string, params: unknown[] = []) {
  await db.exec("SET session_replication_role = replica");
  try { await db.query(text, params); } finally { await db.exec("SET session_replication_role = origin"); }
}
const obligation = (session: string, failed = false) => raw(
  "INSERT INTO sessions.session_erasure_writes(org_id,workspace_id,source,session_id,writer_id,failed_at) VALUES('org-a','ws-a','claude',$1,gen_random_uuid(),CASE WHEN $2 THEN now() END)", [session, failed]);

function app(identity: VerifiedIdentity, logs: Array<Record<string, unknown>> = [], runner: TenantRunner = run) {
  return createReadApi({
    verify: async () => identity,
    ch: { database: "d", async command() { throw new Error("never"); }, async insert() { throw new Error("never"); }, async select() { throw new Error("never"); } },
    liveness: sqlLiveness(runner), completeSinceMs: 0, directoryWorkspaces: "*",
    // Wired as with SESSION_ERASE_FENCE_ENFORCED=1: the shared gate must not answer its 404 for this route.
    operatorErased: sqlOperatorErased(runner),
    sessionShareCheck: sqlSessionShareCheck(runner),
    log: (f) => logs.push(f),
  });
}
async function check(session: string, o: { as?: Partial<VerifiedIdentity>; source?: string } = {}) {
  const identity = { ...owner, ...o.as };
  const source = o.source ?? "claude";
  const res = await app(identity).request(`/v1/sessions/${encodeURIComponent(session)}/share-check?workspace=${identity.workspaceId}&source=${source}`, { headers: { authorization: "Bearer t" } });
  const body = await res.json() as Record<string, any>;
  if (res.status !== 200) return res.status;
  const { sessionId, source: echoed, eligible, ...rest } = body;
  expect([sessionId, echoed]).toEqual([session, source]);
  expect(Object.keys(rest)).toEqual(eligible ? [] : ["reason"]);
  return eligible === true ? "eligible" : rest.reason;
}

/** The same function with the basis share-transcript uses: pointers name the owner, the route proves the bytes. */
const objects = (session: string, userId = OWNER) =>
  sqlSessionShareCheck(run, "objects")({ orgId: "org-a", workspaceId: "ws-a", userId, source: "claude", sessionId: session });

describe("share-check over the real function", () => {
  test("owner, non-owner, several owners", async () => {
    await pointer("own");
    expect(await check("own")).toBe("eligible");
    expect(await check("own", { as: { userId: OTHER } })).toBe("not_owner");
    await pointer("own-2-machines"); await pointer("own-2-machines", { machine: "m-2" });
    expect(await check("own-2-machines")).toBe("eligible");
    await pointer("both"); await pointer("both", { machine: "m-2", user: OTHER });
    expect(await check("both")).toBe("multiple_owners");
    expect(await check("both", { as: { userId: OTHER } })).toBe("multiple_owners");
    expect(await check("both", { as: { userId: THIRD } })).toBe("not_owner");
  });

  test("a second user in any ownership source, not only a pointer, is multiple_owners", async () => {
    const seeds: Record<string, (s: string) => Promise<void>> = {
      directory: (s) => raw("INSERT INTO sessions.session_directory_users(org_id,workspace_id,harness,session_id,user_id,last_activity_at) VALUES('org-a','ws-a','claude',$1,$2,now())", [s, OTHER]),
      ownership: (s) => raw("INSERT INTO sessions.ingest_session_ownership(org_id,workspace_id,user_id,origin_id,source,session_id) VALUES('org-a','ws-a',$2,'o-1','claude',$1)", [s, OTHER]),
      turns: (s) => raw("INSERT INTO sessions.turn_writers(org_id,workspace_id,user_id,source,session_id) VALUES('org-a','ws-a',$2,'claude',$1)", [s, OTHER]),
      claim: (s) => raw(`INSERT INTO sessions.ingest_claim_attempts(claim_token,org_id,workspace_id,user_id,origin_id,batch_id,digest,epochs,records)
        VALUES(gen_random_uuid(),'org-a','ws-a',$2,'o-1','b-'||$1,repeat('d',64),'[]',jsonb_build_array(jsonb_build_object('source','claude','session_id',$1::text)))`, [s, OTHER]),
    };
    for (const [name, seed] of Object.entries(seeds)) {
      const s = `mixed-${name}`;
      await pointer(s);
      expect([name, await check(s)]).toEqual([name, "eligible"]);
      await seed(s);
      expect([name, await check(s)]).toEqual([name, "multiple_owners"]);
    }
  });

  test("unknown, other workspace, other org and wrong source are one identical not_found", async () => {
    await pointer("ws-b-only", { ws: "ws-b" });
    await pointer("org-b-only", { org: "org-b" });
    await pointer("codex-only", { source: "codex" });
    await pointer("gone", { deleted: true });
    for (const s of ["nope", "ws-b-only", "org-b-only", "codex-only", "gone"]) expect([s, await check(s)]).toEqual([s, "not_found"]);
    expect(await check("codex-only", { source: "codex" })).toBe("eligible");
    expect(await check("ws-b-only", { as: { workspaceId: "ws-b" } })).toBe("eligible");
    expect(await check("org-b-only", { as: { orgId: "org-b" } })).toBe("eligible");
    // The same id owned in two workspaces: each token sees only its own.
    await pointer("twice", { user: OTHER }); await pointer("twice", { ws: "ws-b" });
    expect(await check("twice")).toBe("not_owner");
    expect(await check("twice", { as: { workspaceId: "ws-b" } })).toBe("eligible");
  });

  test("aliases: either id form answers for the whole closure; an ambiguous alias is 503", async () => {
    await pointer("phys", { canonical: "canon" });
    expect([await check("phys"), await check("canon")]).toEqual(["eligible", "eligible"]);
    await pointer("phys-2", { canonical: "canon", user: OTHER, machine: "m-2" });
    expect([await check("phys"), await check("canon"), await check("phys-2")]).toEqual(["multiple_owners", "multiple_owners", "multiple_owners"]);
    await pointer("amb", { canonical: "x-1" }); await pointer("amb", { canonical: "x-2", machine: "m-2" });
    expect([await check("amb"), await check("x-1")]).toEqual([503, 503]);
  });

  test("any erase record, tombstone or deselection under any id form is not_found, for owner and stranger alike", async () => {
    const seeds: Record<string, (id: string) => Promise<void>> = {
      fence: (id) => raw("INSERT INTO sessions.session_erasure_fences(org_id,workspace_id,source,session_id) VALUES('org-a','ws-a','claude',$1)", [id]),
      scope: (id) => raw("INSERT INTO sessions.session_erasure_scopes(org_id,workspace_id,source,session_id,target_session_id) VALUES('org-a','ws-a','claude','elsewhere-'||$1,$1)", [id]),
      binding: (id) => raw("INSERT INTO sessions.session_erasure_owner_bindings(org_id,workspace_id,source,session_id,owner_user_id,request_id) VALUES('org-a','ws-a','claude',$1,$2,'r')", [id, OWNER]),
      receipt: (id) => raw(`INSERT INTO sessions.session_erasure_receipts(org_id,workspace_id,source,session_id,request_id,artifacts,actor_kind,actor_id)
        VALUES('org-a','ws-a','claude',$1,'r-'||$1,(SELECT jsonb_object_agg(k,'{"count":0,"state":"pending"}'::jsonb) FROM unnest(sessions.ingest_operator_erase_artifact_keys()) k),'user','op')`, [id]),
      "tombstoned pointer": (id) => pointer(id, { machine: "m-9", deleted: true, ...(id.startsWith("p") ? { canonical: `c${id.slice(1)}` } : {}) }),
      "tombstoned directory row": (id) => raw("INSERT INTO sessions.session_directory(org_id,workspace_id,harness,session_id,created_at,last_activity_at,deleted_at) VALUES('org-a','ws-a','claude',$1,now(),now(),now())", [id]),
    };
    let n = 0;
    for (const [name, seed] of Object.entries(seeds)) for (const form of ["p", "c"]) {
      const k = ++n, p = `p-${k}`, c = `c-${k}`;
      await pointer(p, { canonical: c });
      expect([name, await check(p)]).toEqual([name, "eligible"]);
      await seed(form === "p" ? p : c);
      for (const id of [p, c]) expect([name, form, id, await check(id), await check(id, { as: { userId: OTHER } })]).toEqual([name, form, id, "not_found", "not_found"]);
      // The same refusals whoever proves ownership.
      for (const id of [p, c]) expect([name, form, id, await objects(id), await objects(id, OTHER)]).toEqual([name, form, id, "not_found", "not_found"]);
    }
    // The caller's own deselection, and an erase of the caller in progress.
    await pointer("desel-p", { canonical: "desel-c" });
    await raw("INSERT INTO sessions.upload_deletions(org_id,workspace_id,user_id,origin_id,source,session_id) VALUES('org-a','ws-a',$1,'o-1','claude','desel-p')", [OWNER]);
    expect([await check("desel-p"), await check("desel-c")]).toEqual(["not_found", "not_found"]);
    expect([await objects("desel-p"), await objects("desel-c")]).toEqual(["not_found", "not_found"]);
    // "Delete all my sessions" with no ledger row naming this one: gone until it is indexed again; a stranger's reset is nothing.
    await pointer("reset", { user: "user-r" });
    const asR = { as: { userId: "user-r" } };
    const reset = (user: string, at: string) => raw(`INSERT INTO sessions.upload_resets(org_id,workspace_id,user_id,request_id,reset_at) VALUES('org-a','ws-a',$1,'r-'||$1,${at})`, [user]);
    await reset("user-s", "now()+interval '1 minute'");
    expect(await check("reset", asR)).toBe("eligible");
    await reset("user-r", "now()");
    expect(await check("reset", asR)).toBe("not_found");
    expect(await objects("reset", "user-r")).toBe("not_found");
    await raw("UPDATE sessions.session_index SET indexed_at=now()+interval '1 second' WHERE session_id='reset'");
    // Indexed again since, but the session began before the reset: the lines the reset deleted may still be in it.
    expect(await check("reset", asR)).toBe("not_found");
    const told = (oldest: string) => sqlSessionShareCheck(run, "objects")({ orgId: "org-a", workspaceId: "ws-a", userId: "user-r", source: "claude", sessionId: "reset" }, oldest);
    expect([await told("infinity"), await told(new Date(Date.now() + 360_000).toISOString()), await told(new Date(Date.now() + 240_000).toISOString()), await told("2026-01-01T00:00:00Z"), await told("-infinity")]).toEqual(["eligible", "eligible", "not_found", "not_found", "not_found"]);
    // Within the clock margin after the reset, then past it.
    await raw("UPDATE sessions.session_index SET created_at=now()+interval '4 minutes' WHERE session_id='reset'");
    expect(await check("reset", asR)).toBe("not_found");
    await raw("UPDATE sessions.session_index SET created_at=now()+interval '6 minutes' WHERE session_id='reset'");
    expect(await check("reset", asR)).toBe("eligible");
    await pointer("leaving", { user: THIRD });
    expect(await check("leaving", { as: { userId: THIRD } })).toBe("eligible");
    await raw("INSERT INTO sessions.operator_user_erasures(request_id,org_id,workspace_id,user_id,state,origins) VALUES('ue','org-a','ws-a',$1,'purging','{}')", [THIRD]);
    expect(await check("leaving", { as: { userId: THIRD } })).toBe("not_found");
    expect(await objects("leaving", THIRD)).toBe("not_found");
  });

  test("turned off and on again stays not_found for good, under either id form; a reset marks only what it deletes", async () => {
    const select = (id: string, enabled: boolean, user = OWNER) =>
      db.query("SELECT sessions.ingest_apply_selection('org-a','ws-a',$1,'o-1',jsonb_build_array(jsonb_build_array('claude',$2::text)),$3)", [user, id, enabled]);
    for (const form of ["p", "c"]) {
      const p = `again-p-${form}`, c = `again-c-${form}`, named = form === "p" ? p : c;
      await pointer(p, { canonical: c });
      // Turning on what was never off marks nothing; nor does a stranger's deselection.
      await select(named, true); await select(named, false, OTHER);
      for (const id of [p, c]) expect([id, await check(id), await objects(id)]).toEqual([id, "eligible", "eligible"]);
      await select(named, false); await select(named, true);
      expect((await db.query("SELECT 1 FROM sessions.upload_deletions WHERE user_id=$1 AND session_id=$2", [OWNER, named])).rows).toEqual([]);
      for (const id of [p, c]) expect([id, await check(id), await objects(id)]).toEqual([id, "not_found", "not_found"]);
    }
    // A reset marks the session the ledger names, and not one that is uploaded later.
    const who = { as: { userId: "user-m" } };
    await pointer("marked", { user: "user-m" });
    await raw("INSERT INTO sessions.ingest_session_ownership(org_id,workspace_id,user_id,origin_id,source,session_id) VALUES('org-a','ws-a','user-m','o-1','claude','marked')");
    expect(await check("marked", who)).toBe("eligible");
    await db.query("SELECT sessions.ingest_apply_reset('org-a','ws-a','user-m','r-m')");
    await select("marked", true, "user-m");
    await pointer("later", { user: "user-m" });
    await raw("UPDATE sessions.session_index SET created_at=now()+interval '6 minutes',indexed_at=now()+interval '6 minutes' WHERE session_id IN('marked','later')");
    expect([await check("marked", who), await objects("marked", "user-m"), await check("later", who), await objects("later", "user-m")]).toEqual(["not_found", "not_found", "eligible", "eligible"]);
  });

  test("a source with '_' and a cut id without its original are not_found on both bases; what only looks alike is not", async () => {
    const cut = `${"z".repeat(119)}-0a1b2c3d`;
    await pointer("n-src", { source: "my_tool" });
    await pointer(cut); await pointer(`${"w".repeat(119)}-0a1b2c3d`, { canonical: "w".repeat(200) });
    expect([await check("n-src", { source: "my_tool" }), await check(cut), await objects(cut)]).toEqual(["not_found", "not_found", "not_found"]);
    const share = sqlSessionShareCheck(run, "objects");
    expect(await share({ orgId: "org-a", workspaceId: "ws-a", userId: OWNER, source: "my_tool", sessionId: "n-src" })).toBe("not_found");
    for (const id of ["w".repeat(200), `${"w".repeat(119)}-0a1b2c3d`]) expect([await check(id), await objects(id)]).toEqual(["eligible", "eligible"]);
    // One character short, not hex, a short id with the same ending, and an ordinary id with '_'.
    for (const id of [`${"v".repeat(118)}-0a1b2c3d`, `${"v".repeat(119)}-0a1b2c3g`, "v-0a1b2c3d", "ses_v1"]) {
      await pointer(id);
      expect([id, await check(id), await objects(id)]).toEqual([id, "eligible", "eligible"]);
    }
    for (const source of ["claude-web", "claude-ai", "claude-history", "grok-bot", "muse-assistant", "company-brain", "antigravity", "chatgpt"]) {
      await pointer("n-plain", { source });
      expect([source, await check("n-plain", { source })]).toEqual([source, "eligible"]);
    }
  });

  test("share-check also refuses what only the fence knows, and an unreadable fence is an outage", async () => {
    await pointer("fence-only");
    const key = { orgId: "org-a", workspaceId: "ws-a", userId: OWNER, source: "claude", sessionId: "fence-only" };
    const asked: unknown[] = [];
    const route = (fenced: () => Promise<{ withdrawn: boolean }>) => fencedSessionShareCheck(sqlSessionShareCheck(run), (k) => { asked.push(k); return fenced(); });
    expect(await route(async () => ({ withdrawn: false }))(key)).toBe("eligible");
    expect(await route(async () => ({ withdrawn: true }))(key)).toBe("not_found");
    expect(asked).toEqual([key, key]);
    await expect(route(async () => { throw new Error("fence unreadable"); })(key)).rejects.toThrow("fence unreadable");
    expect(await route(async () => ({ withdrawn: true }))({ ...key, userId: OTHER })).toBe("not_owner");
  });

  test("text known to be unscrubbed is not_found under every id form, even when a second pointer is clean", async () => {
    await pointer("clean");
    await db.exec("UPDATE sessions.session_index SET scrubbed=true,chunk_count=3 WHERE session_id='clean'");
    expect(await check("clean")).toBe("eligible");
    await pointer("raw-p", { canonical: "raw-c" }); await pointer("raw-p2", { canonical: "raw-c", machine: "m-2" });
    expect(await check("raw-c")).toBe("eligible");
    await db.exec("UPDATE sessions.session_index SET chunk_count=1 WHERE session_id='raw-p2'");
    expect((await db.query<{ q: boolean }>("SELECT scrub_quarantined q FROM sessions.session_index WHERE session_id='raw-p2'")).rows[0]!.q).toBe(true);
    for (const id of ["raw-p", "raw-c", "raw-p2"]) expect([id, await check(id), await check(id, { as: { userId: OTHER } })]).toEqual([id, "not_found", "not_found"]);
    for (const id of ["raw-p", "raw-c", "raw-p2"]) expect([id, await objects(id)]).toEqual([id, "not_found"]);
  });

  test("a running session: eligible between uploads, 503 during one, 503 for good after a failed one", async () => {
    await pointer("running");
    expect(await check("running")).toBe("eligible");
    await obligation("running");
    expect(await check("running")).toBe(503);
    await db.exec("DELETE FROM sessions.session_erasure_writes WHERE session_id='running'");
    expect(await check("running")).toBe("eligible");
    await obligation("running", true);
    expect(await check("running")).toBe(503);
  });

  test("a failed fence lookup or a missing function is 503, with no database text and no id in the answer or log", async () => {
    await pointer("secret-session");
    for (const [breakIt, restore] of [
      ["ALTER TABLE sessions.session_erasure_fences RENAME TO hidden_fences", "ALTER TABLE sessions.hidden_fences RENAME TO session_erasure_fences"],
      ["ALTER FUNCTION sessions.session_share_check_for(text,text,text,timestamptz) RENAME TO hidden_check", "ALTER FUNCTION sessions.hidden_check(text,text,text,timestamptz) RENAME TO session_share_check_for"],
    ] as const) {
      await db.exec(breakIt);
      try {
        const logs: Array<Record<string, unknown>> = [];
        const res = await app(owner, logs).request("/v1/sessions/secret-session/share-check?workspace=ws-a&source=claude", { headers: { authorization: "Bearer t" } });
        const text = await res.text();
        expect(res.status).toBe(503);
        expect(JSON.parse(text).error).toEqual({ code: "backend_unavailable", message: "read backend unavailable" });
        expect(text + JSON.stringify(logs)).not.toMatch(/secret-session|session_erasure_fences|hidden|user-owner/u);
      } finally { await db.exec(restore); }
    }
    expect(await check("secret-session")).toBe("eligible");
  });
});

describe("the function's own boundary", () => {
  test("basis objects compares live pointers only, across the alias closure; an unknown basis raises", async () => {
    await pointer("o-own");
    // The S3 ledger leaves these rows out of SQL, so they are not asked: the route proves the lines instead.
    await raw("INSERT INTO sessions.turn_writers(org_id,workspace_id,user_id,source,session_id) VALUES('org-a','ws-a',$1,'claude','o-own')", [OTHER]);
    await obligation("o-own", true);
    expect([await check("o-own"), await objects("o-own"), await objects("o-own", OTHER), await objects("o-nope")]).toEqual([503, "eligible", "not_owner", "not_found"]);
    await pointer("o-p1", { canonical: "o-c" }); await pointer("o-p2", { canonical: "o-c", machine: "m-2", user: OTHER });
    for (const id of ["o-p1", "o-p2", "o-c"]) expect([id, await objects(id), await objects(id, "user-fourth")]).toEqual([id, "multiple_owners", "not_owner"]);
    await pointer("o-amb", { canonical: "o-x1" }); await pointer("o-amb", { canonical: "o-x2", machine: "m-2" });
    await expect(objects("o-amb")).rejects.toThrow("could not be proven");
    for (const basis of ["", "OBJECTS", "none", null])
      await expect(sqlSessionShareCheck(run, basis as never)({ orgId: "org-a", workspaceId: "ws-a", userId: OWNER, source: "claude", sessionId: "o-own" })).rejects.toThrow(/basis must be/);
  });

  test("only the read role may execute it, under a fixed search_path, and the role still verifies", async () => {
    const [f] = (await db.query<{ secdef: boolean; vol: string; cfg: string[]; acl: string }>("SELECT prosecdef secdef,provolatile vol,proconfig cfg,proacl::text acl FROM pg_proc WHERE oid=$1::regprocedure", [FN])).rows;
    expect([f!.secdef, f!.vol, f!.cfg]).toEqual([true, "s", ["search_path=pg_catalog, pg_temp"]]);
    expect(f!.acl).not.toMatch(/[{,]=X/u);
    for (const role of ["anon", "authenticated", "service_role", "bulls96_session_ingest"])
      expect([role, (await db.query<{ x: boolean }>("SELECT has_function_privilege($1,$2,'EXECUTE') x", [role, FN])).rows[0]!.x]).toEqual([role, false]);
    await db.exec(sql("supabase/bootstrap/session_read_api_role_verify.sql"));
    // Even the owner is refused: the caller must be the read role itself.
    await expect(db.query("SELECT sessions.session_share_check_for('claude','own','ledger',NULL)")).rejects.toThrow(/caller is not/);
  });

  test("a missing org, workspace or user binding raises, and no binding outlives its transaction", async () => {
    const bind = { "bulls96_read.org_id": "org-a", "bulls96_read.workspace_id": "ws-a", "bulls96_read.user_id": OWNER };
    await db.exec("SET ROLE bulls96_read_api");
    try {
      for (const missing of [...Object.keys(bind), ""]) {
        await db.exec("BEGIN READ ONLY");
        for (const [k, v] of Object.entries(bind)) if (k !== missing) await db.query("SELECT set_config($1,$2,true)", [k, v]);
        const r = db.query<{ v: string }>("SELECT sessions.session_share_check_for('claude','own','ledger',NULL) v");
        if (missing) await expect(r).rejects.toThrow(/binding required/);
        else expect((await r).rows[0]!.v).toBe("eligible");
        await db.exec("ROLLBACK");
      }
      await expect(db.query("SELECT sessions.session_share_check_for('claude','own','ledger',NULL)")).rejects.toThrow(/binding required/);
    } finally { await db.exec("RESET ROLE"); }
  });
});

describe("share-transcript end to end: the real writer, S3 ledger, pointer SQL and share function", () => {
  const T = { orgId: "org-a", workspaceId: "ws-a", userId: OWNER };
  const cleanups: Array<() => void> = [];
  afterAll(() => cleanups.forEach((f) => f()));

  /** One uploaded and indexed session. `during` runs inside the read, after its first pointer lookup: between the two checks. */
  async function shared(sessionId: string, settings: Record<string, string> = {}, source = "claude", oldWriter = false) {
    const root = mkdtempSync(join(tmpdir(), "share-e2e-"));
    cleanups.push(() => rmSync(root, { recursive: true, force: true }));
    const env = { RELAYHISTORY_SELFHOST_READ_API: "true", LOCKER_PROVIDER: "fs", LOCKER_BUCKET: "bucket", LOCKER_FS_ROOT: root, PIPELINE_ORG_FROM_PREFIX: "true", PIPELINE_KEY_PREFIX: "96bulls", ...settings };
    const { store, provider, bucket } = buildLockerStore(env);
    const ledger = s3Ledger(store, "96bulls");
    const upload = async (n: number, old = false) => {
      const p = await prepareDelivery(T, await batch([record({ record_id: `r${n}`, session_id: sessionId, source, payload: { text: `line ${n}`, role: "user", ts_ms: 1_761_955_200_000 + n } })], { batch_id: `b${n}`, account_id: await deliveryAccount(T) }));
      // The claim registers the session with the ledger, which is how a later reset finds it.
      const claim = await ledger.claim({ tenant: T, originId: "origin-1", batchId: `b${n}`, batchDigest: p.batchDigest, receiptId: `rhr_${String(n).repeat(64)}`, sessions: [[source, sessionId]],
        records: p.records.map((r) => ({ recordId: r.record_id, revision: Number(r.revision), revisionId: r.revision_id, digest: "d".repeat(64), source, sessionId })) as never });
      expect(claim.kind).toBe("claimed");
      const { manifests: [m] } = await writeBatchObjects({ store, keyRoot: "96bulls", sleep: async () => {} }, { ...T, originId: "origin-1", batchDigest: p.batchDigest, records: p.records });
      // As the writer stored it before 31c17d70b: no original id.
      if (old) {
        delete (m!.manifest.extensions as any)["96bulls"].canonical_session_id;
        await store.put(objectKey(m!.key), new TextEncoder().encode(JSON.stringify(m!.manifest)), { contentType: "application/json" });
      }
      const { session, raw: body } = m!.manifest, id = canonicalManifestIdentity(m!.manifest);
      await db.query("DELETE FROM sessions.session_index WHERE manifest_key=$1", [m!.key]);
      await db.query(`INSERT INTO sessions.session_index(org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,storage_provider,bucket,manifest_key,content_sha256,
          raw_format,trace_id,canonical_session_id,canonical_machine_id,revision,scrubbed,chunk_count)
        VALUES('org-a','ws-a',$12,$1,$2,$3,now(),now(),$4,$5,$6,decode($7,'hex'),'ndjson','019a1f3c-8e2b-7c41-9d3a-5b6f0e2a7c18',$8,$9,$10,true,$11)`,
        [session.session_id, session.machine_id, OWNER, provider, bucket, m!.key, body.content_sha256, id.sessionId, id.machineId, m!.manifest.revision, body.chunk_count, session.harness]);
      return session.session_id;
    };
    const physical = await upload(1, oldWriter);
    let during: (() => Promise<unknown>) | undefined;
    const hooked: TenantRunner = async (o, w, work) => { const r = await run(o, w, work); const f = during; during = undefined; await f?.(); return r; };
    const canonical = (await serviceCanonicalDeps(env, hooked))!;
    const transcript = sessionShareTranscript({ check: sqlSessionShareCheck(run, settings.INGEST_LEDGER === "sql" ? "ledger" : "objects"), fenced: canonical.shareFenced!, verifiedWorkspaces: parseVerifiedWorkspaces("org-a/ws-a"), ...canonical.share });
    const ask = (id = sessionId, userId = OWNER) => transcript({ ...T, userId, source: layoutComponent(source), sessionId: id, limit: 10 });
    const forget = () => store.delete(objectKey(s3LedgerKeys("96bulls", T).owner("origin-1", source, sessionId)));
    return { ask, physical, ledger, upload, forget, during: (f: () => Promise<unknown>) => { during = f; } };
  }
  const gone = { eligible: false, reason: "not_found" };

  test("the owner reads it; a stranger does not; the physical id is not_found, not an outage", async () => {
    const s = await shared("run:e2e/one");
    expect(s.physical).not.toBe("run:e2e/one");
    const r = await s.ask();
    expect(r.eligible && r.events.map((e) => e.content)).toEqual(["line 1"]);
    expect(await s.ask("run:e2e/one", OTHER)).toEqual({ eligible: false, reason: "not_owner" });
    expect(await s.ask(s.physical)).toEqual(gone);
    // Also the cut form of a long id whose original is known.
    const long = await shared("q".repeat(200));
    expect([long.physical.length, (await long.ask()).eligible, await long.ask(long.physical)]).toEqual([128, true, gone]);
  });

  test("an erase, a deselection and a reset that land between the two checks each stop the page", async () => {
    const erase = await shared("e2e-erase");
    expect((await erase.ask()).eligible).toBe(true);
    erase.during(() => raw("INSERT INTO sessions.session_erasure_fences(org_id,workspace_id,source,session_id) VALUES('org-a','ws-a','claude','e2e-erase')"));
    expect(await erase.ask()).toEqual(gone);

    // Only the ledger's fence hears of these two: SQL has not been told yet.
    const deselect = await shared("e2e-deselect");
    expect((await deselect.ask()).eligible).toBe(true);
    deselect.during(() => deselect.ledger.setSessionUploads({ tenant: T, originId: "origin-1", sessions: [["claude", "e2e-deselect"]], enabled: false }));
    expect(await deselect.ask()).toEqual(gone);
    expect(await objects("e2e-deselect")).toBe("eligible");

    const reset = await shared("e2e-reset");
    expect((await reset.ask()).eligible).toBe(true);
    reset.during(() => reset.ledger.resetUploadedSessions(T, "request-1"));
    expect(await reset.ask()).toEqual(gone);
    expect(await objects("e2e-reset")).toBe("eligible");

    // A reset the ledger finished without finding this session (no ownership stub), and SQL never heard of.
    const missed = await shared("e2e-missed");
    await missed.forget();
    await missed.ledger.resetUploadedSessions(T, "request-2");
    expect(await missed.ask()).toEqual(gone);
    expect(await objects("e2e-missed")).toBe("eligible");
  });

  test("a read API that says sql beside an ingest on s3 still refuses a withdrawal only the fence knows", async () => {
    const s = await shared("e2e-mismatch", { INGEST_LEDGER: "sql" });
    expect((await s.ask()).eligible).toBe(true);
    await s.ledger.setSessionUploads({ tenant: T, originId: "origin-1", sessions: [["claude", "e2e-mismatch"]], enabled: false });
    expect(await check("e2e-mismatch")).toBe("eligible");
    expect(await s.ask()).toEqual(gone);
  });

  test("after a reset, one new line never brings the deleted ones back: the s3 ledger's reset and the sql ledger's", async () => {
    for (const ledger of ["s3", "sql"]) {
      const id = `e2e-after-reset-${ledger}`, s = await shared(id, { INGEST_LEDGER: ledger });
      const before = await s.ask();
      expect(before.eligible && before.events.map((e) => e.content)).toEqual(["line 1"]);
      if (ledger === "s3") await s.ledger.resetUploadedSessions(T, "request-3");
      else await raw("INSERT INTO sessions.upload_resets(org_id,workspace_id,user_id,request_id,reset_at) VALUES('org-a','ws-a',$1,'after-reset',clock_timestamp())", [OWNER]);
      await Bun.sleep(5);
      if (ledger === "s3") await s.ledger.setSessionUploads({ tenant: T, originId: "origin-1", sessions: [["claude", id]], enabled: true });
      await s.upload(2);
      expect([ledger, await s.ask()]).toEqual([ledger, gone]);
    }
    await raw("DELETE FROM sessions.upload_resets WHERE request_id='after-reset'");
  });

  test("turned off, then on again: the old line is never shared, with or without a new upload, whichever of SQL and the fence knows", async () => {
    for (const ledger of ["s3", "sql"]) for (const knows of ["fence", "sql"]) for (const again of [false, true]) {
      const name = `${ledger}-${knows}-${again}`, id = `e2e-off-on-${name}`, s = await shared(id, { INGEST_LEDGER: ledger });
      const select = (enabled: boolean) => knows === "fence"
        ? s.ledger.setSessionUploads({ tenant: T, originId: "origin-1", sessions: [["claude", id]], enabled })
        : db.query("SELECT sessions.ingest_apply_selection('org-a','ws-a',$1,'origin-1',jsonb_build_array(jsonb_build_array('claude',$2::text)),$3)", [OWNER, id, enabled]);
      // Never off: a second upload changes nothing.
      const before = await s.ask();
      expect([name, before.eligible && before.events.map((e) => e.content)]).toEqual([name, ["line 1"]]);
      await select(false);
      expect([name, await s.ask()]).toEqual([name, gone]);
      await select(true);
      if (again) await s.upload(2);
      expect([name, await s.ask()]).toEqual([name, gone]);
    }
    const never = await shared("e2e-never-off");
    await never.upload(2);
    const r = await never.ask();
    expect(r.eligible && r.events.map((e) => e.content)).toEqual(["line 1", "line 2"]);
  });

  test("a stored name that hides the one its deletions are kept under is never shared; plain names and long ids still are", async () => {
    for (const ledger of ["s3", "sql"]) for (const knows of ["fence", "sql"]) {
      const cases: Array<[source: string, id: string, shareable: boolean]> = [
        ["my tool", "e2e-name-1", false], ["acme:bot", "e2e-name-2", false], ["claude", "x".repeat(273), false],
        ["claude-web", "e2e-name-3", true], ["grok-bot", "ses_name:4", true], ["claude", "y".repeat(200), true],
      ];
      for (const [source, base, shareable] of cases) {
        const id = `${base}-${ledger}-${knows}`, s = await shared(id, { INGEST_LEDGER: ledger }, source);
        const name = [source, id.length, ledger, knows], asked = shareable ? id : s.physical;
        const select = (enabled: boolean) => knows === "fence"
          ? s.ledger.setSessionUploads({ tenant: T, originId: "origin-1", sessions: [[source, id]], enabled })
          : db.query("SELECT sessions.ingest_apply_selection('org-a','ws-a',$1,'origin-1',jsonb_build_array(jsonb_build_array($4::text,$2::text)),$3)", [OWNER, id, enabled, source]);
        const r = await s.ask(asked);
        expect([name, r.eligible ? r.events.map((e) => e.content) : r]).toEqual([name, shareable ? ["line 1"] : gone]);
        await select(false);
        expect([name, await s.ask(asked)]).toEqual([name, gone]);
        await select(true);
        expect([name, await s.ask(asked)]).toEqual([name, gone]);
      }
    }
  });

  test("a manifest from before the writer kept the original id is not_found, deleted or not, until the next upload writes it", async () => {
    for (const ledger of ["s3", "sql"]) for (const deleted of [false, true]) for (const base of ["e2e:old", "e2e-old"]) {
      const id = `${base}-${ledger}-${deleted}`, name = [id], s = await shared(id, { INGEST_LEDGER: ledger }, "claude", true);
      const select = (enabled: boolean) => s.ledger.setSessionUploads({ tenant: T, originId: "origin-1", sessions: [["claude", id]], enabled });
      // SQL alone sees nothing wrong with the stored id: only the manifest tells.
      expect([name, await objects(s.physical)]).toEqual([name, "eligible"]);
      if (deleted) { await select(false); await select(true); }
      expect([name, await s.ask(s.physical), await s.ask(id)]).toEqual([name, gone, gone]);
      await s.upload(2);
      const r = await s.ask();
      expect([name, r.eligible ? r.events.map((e) => e.content) : r]).toEqual([name, deleted ? gone : ["line 1", "line 2"]]);
    }
  });

  test("a re-upload that lands between the two checks is read again, whole", async () => {
    const s = await shared("e2e-again", { READ_API_CANONICAL_PIN_LAGGING_POINTER: "true" });
    s.during(() => s.upload(2));
    const r = await s.ask();
    expect(r.eligible && r.events.map((e) => e.content)).toEqual(["line 1", "line 2"]);
    // Without pinning the object is already newer than the pointer that was read: no page this time, and the next read is whole.
    const unpinned = await shared("e2e-unpinned");
    unpinned.during(() => unpinned.upload(2));
    await expect(unpinned.ask()).rejects.toThrow("Canonical session read refused");
    const next = await unpinned.ask();
    expect(next.eligible && next.events.map((e) => e.content)).toEqual(["line 1", "line 2"]);
  });
});
