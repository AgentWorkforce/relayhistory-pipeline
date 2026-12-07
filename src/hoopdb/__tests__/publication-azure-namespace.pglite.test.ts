/**
 * Slot 174328 over PGlite (every migration): the managed Azure manifest-key move, the namespace-bound prepare, and the
 * rollback. The end-to-end publish (real publisher, real prepare/publish, native read) is in
 * src/session-ingest/__tests__/publication-provider.pglite.test.ts; this file pins each admission rule of
 * sessions.ingest_publication_namespace_move and the trigger's ticket, directly as the owner.
 */
import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { PGlite } from "@electric-sql/pglite";
import { btree_gin } from "@electric-sql/pglite/contrib/btree_gin";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import { SESSION_BOOTSTRAP_FILES } from "../session-bootstrap-chain.ts";
import { MIGRATION_SENTINELS } from "../migration-sentinels.ts";

const root = join(import.meta.dir, "../../..");
const read = (p: string) => readFileSync(join(root, p), "utf8");
const NS = "1".repeat(64), OTHER = "2".repeat(64);
const GEN_A = "00000000-0000-4000-8000-00000000000a", GEN_B = "00000000-0000-4000-8000-00000000000b";
const ATTEMPT_1 = "00000000-0000-4000-8000-000000000001", ATTEMPT_2 = "00000000-0000-4000-8000-000000000002";
const PREFIX = (gen: string) => `96bulls/fx-org/upload-generations/g=${gen}`;
const key = (prefix: string, attempt?: string, over: { ws?: string; d?: string } = {}) =>
  `${prefix}/v1/ws=${over.ws ?? "ws"}/m=m/h=claude/d=${over.d ?? "2026/11/01"}/s=sess/${attempt ? `publications/${attempt}/` : ""}manifest.json`;
const row = (manifest_key: string, revision: number, over: Record<string, unknown> = {}) => ({
  org_id: "fx-org", workspace_id: "ws", harness: "claude", session_id: "sess", machine_id: "m", user_id: "fx-user",
  created_at: "2026-11-01T00:00:00Z", last_activity_at: "2026-11-01T00:00:00Z", storage_provider: "azure", bucket: "fx-container",
  manifest_key, revision, trace_id: crypto.randomUUID(), ...over,
});

let db: PGlite;
const q = (sql: string, params: unknown[] = []) => db.query<any>(sql, params as never);
beforeAll(async () => {
  db = new PGlite({ extensions: { btree_gin, pg_trgm } });
  await db.exec(read("supabase/tests/supabase_shim.sql"));
  for (const f of SESSION_BOOTSTRAP_FILES) await db.exec(read(f));
  for (const f of readdirSync(join(root, "supabase/migrations")).filter((f) => f.endsWith(".sql")).sort()) await db.exec(read("supabase/migrations/" + f));
}, 240_000);
afterAll(async () => { await db?.close(); });

/** A stamped live pointer at `manifestKey`, revision `revision`, written through the qualified upsert. */
async function stamped(manifestKey: string, revision: number, ns = NS, over: Record<string, unknown> = {}) {
  await q("TRUNCATE sessions.session_index CASCADE");
  await q("SELECT * FROM sessions.upsert_session_index_azure($1::jsonb,$2)", [JSON.stringify([row(manifestKey, revision, over)]), ns]);
}
/** One publish-shaped transaction: the move admission, then the qualified upsert, then the ticket cleanup. */
async function move(next: Record<string, unknown>, ns = NS, prefix = PREFIX(GEN_B), canonical: [string, string] = ["sess", "m"]) {
  await q("BEGIN");
  try {
    await q("SELECT sessions.ingest_publication_namespace_move($1::jsonb,$2,$3,$4,$5)", [JSON.stringify(next), ns, canonical[0], canonical[1], prefix]);
    const r = await q("SELECT applied FROM sessions.upsert_session_index_azure($1::jsonb,$2)", [JSON.stringify([next]), ns]);
    await q("DELETE FROM sessions.session_index_namespace_moves WHERE txid=pg_current_xact_id()");
    await q("COMMIT");
    return { ok: true as const, applied: r.rows[0]?.applied };
  } catch (e) {
    await q("ROLLBACK");
    return { ok: false as const, code: (e as { code?: string }).code, message: (e as Error).message };
  }
}
const current = async () => (await q("SELECT manifest_key,revision::int revision,storage_namespace_sha256 ns FROM sessions.session_index")).rows[0];

describe("174328 managed Azure manifest-key move", () => {
  test("admitted: same PK/namespace/provider/container, higher revision, same root and identity segments (new generation too)", async () => {
    for (const from of [key(PREFIX(GEN_A), ATTEMPT_1), key("96bulls/fx-org")]) {
      await stamped(from, 1);
      const to = key(PREFIX(GEN_B), ATTEMPT_2);
      expect(await move(row(to, 2))).toEqual({ ok: true, applied: true });
      expect(await current()).toEqual({ manifest_key: to, revision: 2, ns: NS });
      expect((await q("SELECT count(*)::int n FROM sessions.session_index_namespace_moves")).rows[0].n).toBe(0);
    }
  });

  test("refused (RH013, nothing changed): every rule", async () => {
    const from = key(PREFIX(GEN_A), ATTEMPT_1), to = key(PREFIX(GEN_B), ATTEMPT_2);
    const cases: Array<[string, () => Promise<ReturnType<typeof move>>]> = [
      ["another namespace", () => move(row(to, 2), OTHER)],
      ["equal revision", () => move(row(to, 1))],
      ["lower revision", async () => { await stamped(from, 5); return move(row(to, 4)); }],
      ["another container", () => move(row(to, 2, { bucket: "fx-other" }))],
      ["another provider", () => move(row(to, 2, { storage_provider: "s3" }))],
      ["another day segment", () => move(row(key(PREFIX(GEN_B), ATTEMPT_2, { d: "2026/11/02" }), 2))],
      ["another workspace segment", () => move(row(key(PREFIX(GEN_B), ATTEMPT_2, { ws: "ws2" }), 2))],
      ["a prefix that is not the admitted head's", () => move(row(to, 2), NS, PREFIX(GEN_A))],
      ["another org's root", () => move(row(key(`96bulls/fx-other-org/upload-generations/g=${GEN_B}`, ATTEMPT_2), 2), NS, `96bulls/fx-other-org/upload-generations/g=${GEN_B}`)],
      ["a non-manifest key", () => move(row(`${PREFIX(GEN_B)}/v1/ws=ws/m=m/h=claude/d=2026/11/01/s=sess/raw.ndjson`, 2))],
      ["a changed canonical alias", async () => {
        await stamped(from, 1);
        await q("UPDATE sessions.session_index SET canonical_session_id='canon-a'");
        return move(row(to, 2), NS, PREFIX(GEN_B), ["canon-b", "m"]);
      }],
    ];
    for (const [name, run] of cases) {
      await stamped(from, name === "lower revision" ? 5 : 1);
      const before = await current();
      const r = await run();
      expect([name, r.ok]).toEqual([name, false]);
      expect([name, (r as { code?: string }).code]).toEqual([name, "RH013"]);
      expect([name, await current()]).toEqual([name, before]);
    }
  });

  test("without a ticket the qualified and the generic upserts still refuse the move; a legacy NULL row is never stamped by it", async () => {
    const from = key(PREFIX(GEN_A), ATTEMPT_1), to = key(PREFIX(GEN_B), ATTEMPT_2);
    await stamped(from, 1);
    await expect(q("SELECT * FROM sessions.upsert_session_index_azure($1::jsonb,$2)", [JSON.stringify([row(to, 2)]), NS])).rejects.toMatchObject({ code: "RH013" });
    await expect(q("SELECT * FROM sessions.upsert_session_index($1::jsonb)", [JSON.stringify([row(to, 2)])])).rejects.toMatchObject({ code: "RH013" });
    // A ticket from another transaction (or left over) never admits: tickets are bound to pg_current_xact_id().
    await q("INSERT INTO sessions.session_index_namespace_moves(txid,org_id,workspace_id,harness,session_id,machine_id,old_manifest_key,new_manifest_key,bucket,storage_namespace_sha256) VALUES('1'::xid8,'fx-org','ws','claude','sess','m',$1,$2,'fx-container',$3)", [from, to, NS]);
    await expect(q("SELECT * FROM sessions.upsert_session_index_azure($1::jsonb,$2)", [JSON.stringify([row(to, 2)]), NS])).rejects.toMatchObject({ code: "RH013" });
    await q("DELETE FROM sessions.session_index_namespace_moves");
    expect(await current()).toEqual({ manifest_key: from, revision: 1, ns: NS });
    // Legacy NULL: the move function admits nothing, and the stamped write over it stays refused (174327).
    await q("TRUNCATE sessions.session_index CASCADE");
    await q("SELECT * FROM sessions.upsert_session_index($1::jsonb)", [JSON.stringify([row(from, 1)])]);
    expect(await move(row(to, 2))).toMatchObject({ ok: false, code: "RH013" });
    expect(await current()).toEqual({ manifest_key: from, revision: 1, ns: null });
  });

  test("ACL: tickets and the private functions are owner-only; prepare_azure is the ingest role's; the read role sees the stamp", async () => {
    for (const who of ["bulls96_session_ingest", "search_consumer_runtime", "service_role", "authenticated", "anon"]) {
      const r = (await q(`SELECT has_table_privilege($1,'sessions.session_index_namespace_moves','SELECT,INSERT,UPDATE,DELETE') t,
        has_function_privilege($1,'sessions.ingest_publication_namespace_move(jsonb,text,text,text,text)','EXECUTE') m,
        has_function_privilege($1,'sessions.ingest_publication_prepare_images(jsonb,text)','EXECUTE') i,
        has_function_privilege($1,'sessions.ingest_publication_prepare_azure(jsonb,text)','EXECUTE') a`, [who])).rows[0];
      expect([who, r.t, r.m, r.i, r.a]).toEqual([who, false, false, false, who === "bulls96_session_ingest"]);
    }
    expect((await q("SELECT has_column_privilege('bulls96_read_api','sessions.session_index','storage_namespace_sha256','SELECT') x")).rows[0].x).toBe(true);
    const sentinel = MIGRATION_SENTINELS["upstream:20261205174328_publication_azure_namespace.sql"]!;
    expect((await q(sentinel.sql)).rows[0].applied).toBe(true);
    expect((await q(MIGRATION_SENTINELS["upstream:20261205174326_ingest_publication_azure_provider.sql"]!.sql)).rows[0].applied).toBe(true);
  });

  test("prepare_azure refuses an invalid namespace before any read of the payload", async () => {
    for (const bad of [null, "", "z".repeat(64), "1".repeat(63)]) {
      await db.exec("BEGIN; SET LOCAL ROLE bulls96_session_ingest");
      await expect(q("SELECT sessions.ingest_publication_prepare_azure('{}'::jsonb,$1)", [bad])).rejects.toMatchObject({ code: "22023" });
      await q("ROLLBACK");
    }
  });
});
