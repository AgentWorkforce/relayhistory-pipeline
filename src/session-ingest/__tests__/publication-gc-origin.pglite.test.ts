/** Real PostgreSQL SQL/component tests, synthetic in-process PGlite; no provider I/O. */
import { beforeAll, afterAll, test, expect } from "bun:test";
import { PGlite } from "@electric-sql/pglite";
import { btree_gin } from "@electric-sql/pglite/contrib/btree_gin";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import { readFileSync, readdirSync } from "node:fs";
import { join } from "node:path";
import { createHash } from "node:crypto";
import { SESSION_BOOTSTRAP_FILES } from "../../hoopdb/session-bootstrap-chain.ts";
import { deliveryAccount } from "../vendor/delivery/prepare.ts";
import { sqlLedger } from "../ledger-sql.ts";
import { deliverBatch } from "../deliver.ts";
import { batch, record, TENANT } from "./support.ts";
import { orderedFixtureLedger, initializeFixtureSeatClock } from "./ordered-support.ts";
import { createS3Store } from "../../../packages/object-store/src/index.ts";
import { MinioShapedS3 } from "./portable-fakes.ts";
import { azurePublicationOrigin } from "../publication-origin.ts";
const root = join(import.meta.dir, "../../..");
const read = (p: string) => readFileSync(join(root, p), "utf8");
const GEN = "a".repeat(64), ORIGIN = "b".repeat(64), OTHER = "c".repeat(64), BUCKET = "fixture", REGION = "us-east-1";
const MIGRATION = "20261205174329_publication_gc_origin.sql";
let db: PGlite;
async function database(through?: string) {
    const d = new PGlite({ extensions: { btree_gin, pg_trgm } });
    await d.exec(read("supabase/tests/supabase_shim.sql"));
    for (const f of SESSION_BOOTSTRAP_FILES)
        await d.exec(read(f));
    for (const path of ["supabase/migrations", "src/hoopdb/migrations"])
        for (const f of readdirSync(join(root, path)).filter(f => f.endsWith(".sql")).sort())
            if (path !== "supabase/migrations" || through === undefined || f <= through)
                await d.exec(read(path + "/" + f));
    await d.exec("REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA sessions FROM PUBLIC");
    return d;
}
const q = (sql: string, args: unknown[] = []) => db.query<any>(sql, args as never);
async function ingest(sql: string, args: unknown[] = []) {
    await db.exec("BEGIN;SET LOCAL ROLE bulls96_session_ingest");
    try {
        const r = await q(sql, args);
        await db.exec("COMMIT");
        return r;
    }
    catch (e) {
        await db.exec("ROLLBACK");
        throw e;
    }
}
async function call(name: string, p: unknown, provider?: string, origin = ORIGIN) {
    const r = provider === undefined ? await ingest(`SELECT sessions.ingest_publication_${name}($1::jsonb) value`, [JSON.stringify(p)]) : await ingest(`SELECT sessions.ingest_publication_${name}_origin($1::jsonb,$2,$3) value`, [JSON.stringify(p), provider, origin]);
    return r.rows[0].value;
}
const base = (t: any) => ({ attemptToken: t.attemptToken, leaseToken: t.leaseToken, generation: GEN });
const gc = {
    generation: GEN, bucket: BUCKET, region: REGION, keyRoot: "96bulls", limit: 100
};
let serial = 0;
async function claim(provider?: string, origin = ORIGIN, existingTenant?: typeof TENANT) {
    const id = ++serial;
    const tenant = existingTenant ?? { ...TENANT, workspaceId: "origin-ws-" + id, userId: "origin-user-" + id };
    await q("INSERT INTO sessions.ingest_publication_frontiers VALUES($1,$2,$3,'origin-1',$4,$4,clock_timestamp()+interval'1 hour',$5,$6,'96bulls',$7) ON CONFLICT DO NOTHING", [tenant.orgId, tenant.workspaceId, tenant.userId, "d".repeat(64), BUCKET, REGION, GEN]);
    const fake = new MinioShapedS3("http://fixture.invalid:9000", BUCKET, REGION, "synthetic", "synthetic-only");
    const store = createS3Store({
        bucket: BUCKET, region: REGION, endpoint: "http://fixture.invalid:9000", credentials: { accessKeyId: "synthetic", secretAccessKey: "synthetic-only" }, fetch: fake.fetch
    });
    const ledger = orderedFixtureLedger(sqlLedger(ingest, { acceptanceMode: "buffered", expectedGeneration: GEN }), { query: q });
    expect((await deliverBatch({ ledger, target: { store, keyRoot: "96bulls" }, acceptanceMode: "buffered" }, tenant, await batch([record({ record_id: "origin-record-" + id, payload: { text: "synthetic", ts_ms: 1761955200000 } })], { batch_id: "origin-batch-" + id, account_id: await deliveryAccount(tenant) }))).outcome).toBe("accepted_buffered");
    const stage = (await q("SELECT active_stage_token t FROM sessions.ingest_buffer_outbox WHERE workspace_id=$1 AND batch_id=$2", [tenant.workspaceId, "origin-batch-" + id])).rows[0].t;
    return call("claim", {
        stageToken: stage, generation: GEN, bucket: BUCKET, region: REGION, keyRoot: "96bulls"
    }, provider, origin);
}
function raw(t: any) {
    const h = t.heads[0];
    return {
        groupIndex: h.groupIndex, key: `${h.prefix}/v1/ws=${h.physicalWorkspace}/m=${h.machineId}/h=${h.physicalSource}/d=2026/11/01/s=${h.physicalSession}/raw/0000000000-0-aaaaaaaa.ndjson.zst`, sha256: "a".repeat(64), bytes: 1, kind: "raw"
    };
}
function image(t: any, provider = "s3") {
    const h = t.heads[0];
    const key = `${h.prefix}/v1/ws=${h.physicalWorkspace}/m=${h.machineId}/h=${h.physicalSource}/d=2026/11/01/s=${h.physicalSession}/publications/${t.attemptToken}/manifest.json`;
    return {
        groupIndex: h.groupIndex, manifestKey: key, manifestSha256: "a".repeat(64), manifestBytes: 1, rawSha256: "b".repeat(64), startedAt: "2026-11-01T00:00:00Z", pointerRow: {
            org_id: t.tenant.orgId, workspace_id: t.tenant.workspaceId, harness: h.physicalSource, session_id: h.physicalSession, machine_id: h.machineId, user_id: t.tenant.userId, created_at: "2026-11-01T00:00:00Z", last_activity_at: "2026-11-01T00:00:00Z", event_count: 1, storage_provider: provider, bucket: BUCKET, manifest_key: key, content_sha256: "\\x" + "b".repeat(64), raw_bytes: 1, chunk_count: 1, raw_format: "ndjson", format_version: 1, normalized_version: null, scrubbed: true, manifest_etag: null, revision: Number(h.revision), trace_id: "00000000-0000-4000-8000-000000000001", deleted_at: null
        }
    };
}
async function snapshot(t: any) {
    return (await q("SELECT jsonb_build_object('g',to_jsonb(g),'h',(SELECT to_jsonb(h) FROM sessions.ingest_publication_heads h WHERE h.generation=g.generation),'o',(SELECT coalesce(jsonb_agg(to_jsonb(o)),'[]') FROM sessions.ingest_publication_objects o WHERE o.generation=g.generation))v FROM sessions.ingest_publication_generations g WHERE generation=$1", [t.heads[0].generation])).rows[0].v;
}
beforeAll(async () => {
    db = await database();
    await q("CREATE TABLE IF NOT EXISTS sessions.__96bulls_role_validation(name text PRIMARY KEY,generation text,status text,updated_at timestamptz DEFAULT now())");
    await q("INSERT INTO sessions.__96bulls_role_validation(name,generation,status)VALUES('session_directory_search_worker',$1,'pass')", [GEN]);
    await q("INSERT INTO sessions.ingest_buffer_admission(org_id,privacy_baseline_sha256,retention_contract_sha256,schema_generation,valid_until,control_epoch)VALUES($1,$2,$2,$3,clock_timestamp()+interval'1 hour',repeat('3',64))", [TENANT.orgId, "a".repeat(64), GEN]);
    await initializeFixtureSeatClock({ query: q }, GEN);
}, 240000);
afterAll(async () => {
    await db?.close();
});
test("new S3 origin precedes raw registration, immutable provider/hash checks guard every phase, and GC finishes", async () => {
    const t = await claim("s3");
    const g = t.heads[0].generation;
    expect((await q("SELECT storage_provider,storage_origin_sha256 FROM sessions.ingest_publication_generation_origins WHERE generation=$1", [g])).rows).toEqual([{ storage_provider: "s3", storage_origin_sha256: ORIGIN }]);
    expect(await call("register_objects", { ...base(t), objects: [raw(t)] }, "s3")).toEqual({ registered: true });
    for (const provider of ["gcs", "azure"]) {
        await expect(call("register_objects", { ...base(t), objects: [raw(t)] }, provider)).rejects.toMatchObject({ code: "40001" });
    }
    await expect(call("register_objects", { ...base(t), objects: [raw(t)] }, "s3", OTHER)).rejects.toMatchObject({ code: "40001" });
    await expect(call("prepare", { ...base(t), images: [image(t, "gcs")] }, "s3")).rejects.toMatchObject({ code: "22023" });
    expect(await call("prepare", { ...base(t), images: [image(t)] }, "s3")).toEqual({ prepared: true });
    await expect(call("prepare", { ...base(t), images: [image(t)] })).rejects.toMatchObject({ code: "55000" });
    await expect(call("register_objects", { ...base(t), objects: [raw(t)] })).rejects.toMatchObject({ code: "55000" });
    await expect(q("UPDATE sessions.ingest_publication_generation_origins SET storage_origin_sha256=$2 WHERE generation=$1", [g, OTHER])).rejects.toMatchObject({ code: "55000" });
    await expect(q("DELETE FROM sessions.ingest_publication_generation_origins WHERE generation=$1", [g])).rejects.toMatchObject({ code: "55000" });
    await call("abandon", base(t));
    const before = await snapshot(t);
    expect(await call("gc_claim", gc, "gcs")).toEqual({ tickets: [] });
    expect(await call("gc_claim", gc, "s3", OTHER)).toEqual({ tickets: [] });
    expect(await snapshot(t)).toEqual(before);
    const tickets = (await call("gc_claim", gc, "s3")).tickets;
    expect(tickets).toHaveLength(1);
    expect(tickets[0]).toMatchObject({ provider: "s3", originSha256: ORIGIN });
    const o = tickets[0], finish = {
        generation: GEN, key: o.key, leaseToken: o.leaseToken, rowVersion: o.rowVersion, barrierVersionId: "synthetic-version", bucket: BUCKET, region: REGION, keyRoot: "96bulls"
    };
    for (const edit of [{ bucket: "foreign" }, { region: "foreign" }, { keyRoot: "foreign" }])
        await expect(call("gc_finish", { ...finish, ...edit }, "s3")).rejects.toMatchObject({ code: "40001" });
    await expect(call("gc_finish", finish, "s3", OTHER)).rejects.toMatchObject({ code: "40001" });
    await expect(call("gc_finish", finish, "gcs")).rejects.toMatchObject({ code: "40001" });
    expect(await call("gc_finish", finish, "s3")).toEqual({ finished: true });
    expect(await call("gc_finish", finish, "s3")).toEqual({ finished: true });
    await expect(call("gc_finish", finish, "s3", OTHER)).rejects.toMatchObject({ code: "40001" });
}, 60000);
test("legacy raw-before-prepare and late qualified prepare/register never create a birth origin; GC leaves unknown heads and leases unchanged", async () => {
    const t = await claim();
    expect(await call("register_objects", { ...base(t), objects: [raw(t)] })).toEqual({ registered: true });
    expect(await call("prepare", { ...base(t), images: [image(t)] }, "s3")).toEqual({ prepared: true });
    expect(await call("register_objects", { ...base(t), objects: [raw(t)] }, "s3")).toEqual({ registered: true });
    expect((await q("SELECT*FROM sessions.ingest_publication_generation_origins WHERE generation=$1", [t.heads[0].generation])).rows).toEqual([]);
    await q("UPDATE sessions.ingest_publication_heads SET build_lease_until=clock_timestamp()-interval'1 second' WHERE generation=$1", [t.heads[0].generation]);
    const before = await snapshot(t);
    expect(await call("gc_claim", gc, "s3")).toEqual({ tickets: [] });
    expect(await snapshot(t)).toEqual(before);
    await expect(call("gc_claim", gc)).rejects.toMatchObject({ code: "55000" });
    await expect(call("gc_finish", { generation: GEN })).rejects.toMatchObject({ code: "55000" });
    expect(await snapshot(t)).toEqual(before);
}, 60000);
// 174330: the Azure origin is the 174328 namespace digest (account, container, normalized endpoint, key root). Two
// accounts with the SAME container name, and the same account behind a private endpoint, are different origins.
const AZ = {
    a: azurePublicationOrigin({ account: "acctone", container: BUCKET }, REGION, "96bulls").sha256,
    b: azurePublicationOrigin({ account: "accttwo", container: BUCKET }, REGION, "96bulls").sha256,
    pe: azurePublicationOrigin({ account: "acctone", container: BUCKET, endpoint: "https://acctone.privatelink.blob.core.windows.net" }, REGION, "96bulls").sha256,
};
test("174330: Azure GC is qualified on the stored origin; another account or endpoint with the same container name is refused before any mutation", async () => {
    expect(new Set(Object.values(AZ)).size).toBe(3);
    const t = await claim("azure", AZ.a);
    const g = t.heads[0].generation;
    expect((await q("SELECT storage_provider,storage_origin_sha256 FROM sessions.ingest_publication_generation_origins WHERE generation=$1", [g])).rows).toEqual([{ storage_provider: "azure", storage_origin_sha256: AZ.a }]);
    expect(await call("register_objects", { ...base(t), objects: [raw(t)] }, "azure", AZ.a)).toEqual({ registered: true });
    await call("abandon", base(t));
    const before = await snapshot(t);
    // Same container name ("fixture"), other account / private endpoint, other provider: no ticket, nothing leased.
    for (const [provider, origin] of [["azure", AZ.b], ["azure", AZ.pe], ["s3", AZ.a]] as const)
        expect(await call("gc_claim", gc, provider, origin)).toEqual({ tickets: [] });
    expect(await snapshot(t)).toEqual(before);
    const tickets = (await call("gc_claim", gc, "azure", AZ.a)).tickets;
    expect(tickets).toHaveLength(1);
    expect(tickets[0]).toMatchObject({ provider: "azure", originSha256: AZ.a });
    const o = tickets[0], finish = {
        generation: GEN, key: o.key, leaseToken: o.leaseToken, rowVersion: o.rowVersion, barrierVersionId: "2026-12-05T00:00:00.0000000Z", bucket: BUCKET, region: REGION, keyRoot: "96bulls"
    };
    const leased = await snapshot(t);
    // Finish refuses (40001) another account/endpoint and a foreign active target, with the row unchanged.
    for (const [edit, origin] of [[{}, AZ.b], [{}, AZ.pe], [{ bucket: "foreign" }, AZ.a], [{ keyRoot: "foreign" }, AZ.a]] as const)
        await expect(call("gc_finish", { ...finish, ...edit }, "azure", origin)).rejects.toMatchObject({ code: "40001" });
    expect(await snapshot(t)).toEqual(leased);
    // Lease fence preserved: a stale lease token is refused.
    await expect(call("gc_finish", { ...finish, leaseToken: "00000000-0000-4000-8000-000000000000" }, "azure", AZ.a)).rejects.toMatchObject({ code: "40001" });
    expect(await call("gc_finish", finish, "azure", AZ.a)).toEqual({ finished: true });
    expect(await call("gc_finish", finish, "azure", AZ.a)).toEqual({ finished: true });
    expect((await q("SELECT cleanup_state,barrier_version_id FROM sessions.ingest_publication_objects WHERE object_key=$1", [o.key])).rows).toEqual([{ cleanup_state: "redacted", barrier_version_id: finish.barrierVersionId }]);
}, 60000);
test("174330: an unknown (pre-origin) Azure builder stays quarantined: no ticket, head, generation and lease unchanged", async () => {
    const t = await claim();
    await call("register_objects", { ...base(t), objects: [raw(t)] });
    await q("UPDATE sessions.ingest_publication_heads SET build_lease_until=clock_timestamp()-interval'1 second' WHERE generation=$1", [t.heads[0].generation]);
    const before = await snapshot(t);
    for (const origin of Object.values(AZ)) expect(await call("gc_claim", gc, "azure", origin)).toEqual({ tickets: [] });
    expect(await snapshot(t)).toEqual(before);
}, 60000);
test("174330 down: guarded (ledger, own checksum, no later step) and restores the exact 174329 bodies (Azure GC refused again)", async () => {
    const original = db;
    const STEP = "20261205174330_publication_azure_gc.sql", DOWN = read("supabase/rollbacks/20261205174330_publication_azure_gc.down.sql");
    db = await database(STEP);
    const sha = (f: string) => createHash("sha256").update(read("supabase/migrations/" + f)).digest("hex");
    const source = async () => (await q("SELECT string_agg(prosrc,'|' ORDER BY proname) s FROM pg_proc WHERE oid IN(to_regprocedure('sessions.ingest_publication_gc_claim_origin(jsonb,text,text)'),to_regprocedure('sessions.ingest_publication_gc_finish_origin(jsonb,text,text)'))")).rows[0].s;
    try {
        await expect(db.exec(DOWN)).rejects.toMatchObject({ code: "55000" });
        await db.exec("ROLLBACK");
        await q("CREATE TABLE sessions.__96bulls_migrations(name text PRIMARY KEY,sha256 text NOT NULL)");
        await q("INSERT INTO sessions.__96bulls_migrations VALUES($1,$2),($3,$4)", ["upstream:" + MIGRATION, sha(MIGRATION), "upstream:" + STEP, "0".repeat(64)]);
        await expect(db.exec(DOWN)).rejects.toMatchObject({ code: "55000" });
        await db.exec("ROLLBACK");
        await q("UPDATE sessions.__96bulls_migrations SET sha256=$2 WHERE name=$1", ["upstream:" + STEP, sha(STEP)]);
        await q("INSERT INTO sessions.__96bulls_migrations VALUES('upstream:20261205999999_later.sql',$1)", ["0".repeat(64)]);
        await expect(db.exec(DOWN)).rejects.toMatchObject({ code: "55000" });
        await db.exec("ROLLBACK");
        await q("DELETE FROM sessions.__96bulls_migrations WHERE name='upstream:20261205999999_later.sql'");
        expect(await source()).not.toContain("Azure GC is not qualified");
        await db.exec(DOWN);
        const restored = await source();
        expect(restored.match(/Azure GC is not qualified/g)).toHaveLength(2);
        // Byte-identical to the 174329 bodies (prosrc is the text between each body's dollar tags).
        const m9 = read("supabase/migrations/" + MIGRATION);
        const inner = (tag: string) => { const x = m9.match(new RegExp(`AS \\$${tag}\\$([\\s\\S]*?)\\$${tag}\\$;`, "g")); expect(x).toHaveLength(1); return x![0].replace(`AS $${tag}$`, "").replace(new RegExp(`\\$${tag}\\$;$`), ""); };
        expect(restored).toBe(inner("gc_claim") + "|" + inner("gc_finish"));
        expect((await q("SELECT name FROM sessions.__96bulls_migrations ORDER BY name")).rows.map((r: any) => r.name)).toEqual(["upstream:" + MIGRATION]);
        await expect(call("gc_claim", gc, "azure", AZ.a)).rejects.toMatchObject({ code: "55000" });
    }
    finally {
        await db.close();
        db = original;
    }
}, 120000);
test("origin table and private bodies are not runtime grants; role verifier requires the installed boundary", async () => {
    for (const role of ["bulls96_session_ingest", "service_role", "search_consumer_runtime"]) {
        expect((await q("SELECT has_table_privilege($1,'sessions.ingest_publication_generation_origins','SELECT,INSERT,UPDATE,DELETE')v", [role])).rows[0].v).toBe(false);
        for (const sig of ["sessions.ingest_publication_origin_check(uuid,text,text)", "sessions.ingest_publication_register_objects_unbound_062590(jsonb)", "sessions.session_publication_register_object_unbound_062590(jsonb)"])
            expect((await q("SELECT has_function_privilege($1,$2,'EXECUTE')v", [role, sig])).rows[0].v).toBe(false);
    }
    await db.exec(read("supabase/bootstrap/session_ingest_verify.sql"));
    for (const sig of ["sessions.ingest_publication_claim_origin(jsonb,text,text)", "sessions.ingest_direct_turn_capability(jsonb)"]) {
        await db.exec(`REVOKE EXECUTE ON FUNCTION ${sig} FROM bulls96_session_ingest`);
        try {
            await expect(db.exec(read("supabase/bootstrap/session_ingest_verify.sql"))).rejects.toThrow();
        }
        finally {
            await db.exec(`GRANT EXECUTE ON FUNCTION ${sig} TO bulls96_session_ingest`);
        }
    }
}, 60000);
test("guarded down refuses retained unknown/Azure generations instead of restoring unsafe GC", async () => {
    await q("CREATE TABLE IF NOT EXISTS sessions.__96bulls_migrations(name text PRIMARY KEY,sha256 text NOT NULL)");
    await q("INSERT INTO sessions.__96bulls_migrations VALUES($1,$2)", ["upstream:" + MIGRATION, createHash("sha256").update(read("supabase/migrations/" + MIGRATION)).digest("hex")]);
    try {
        await expect(db.exec(read("supabase/rollbacks/20261205174329_publication_gc_origin.down.sql"))).rejects.toMatchObject({ code: "55000" });
    }
    finally {
        await db.exec("ROLLBACK");
    }
    expect((await q("SELECT count(*)::int n FROM sessions.ingest_publication_generation_origins")).rows[0].n).toBeGreaterThan(0);
});
test("existing bound head cannot flip provider/origin or be reclaimed by a mixed-version legacy claim", async () => {
    const t = await claim("s3");
    await q("UPDATE sessions.ingest_publication_heads SET build_lease_until=clock_timestamp()-interval'1 second' WHERE generation=$1", [t.heads[0].generation]);
    await q("UPDATE sessions.ingest_stage_intents SET gc_lease_until=clock_timestamp()-interval'1 second' WHERE stage_token=$1", [t.stageToken]);
    const request = {
        stageToken: t.stageToken, generation: GEN, bucket: BUCKET, region: REGION, keyRoot: "96bulls"
    };
    const before = await snapshot(t);
    await expect(call("claim", request)).rejects.toMatchObject({ code: "55000" });
    expect(await snapshot(t)).toEqual(before);
    await expect(call("claim", request, "gcs")).rejects.toMatchObject({ code: "40001" });
    expect(await snapshot(t)).toEqual(before);
    await expect(call("claim", request, "s3", OTHER)).rejects.toMatchObject({ code: "40001" });
    expect(await snapshot(t)).toEqual(before);
    const again = await call("claim", request, "s3");
    expect(again.heads[0].generation).toBe(t.heads[0].generation);
}, 60000);
test("legacy imageless builder stays unknown even after qualified raw registration, with no maintenance retirement", async () => {
    const t = await claim();
    await call("register_objects", { ...base(t), objects: [raw(t)] }, "s3");
    expect((await q("SELECT count(*)::int n FROM sessions.ingest_publication_images WHERE generation=$1", [t.heads[0].generation])).rows[0].n).toBe(0);
    await q("UPDATE sessions.ingest_publication_heads SET build_lease_until=clock_timestamp()-interval'1 second' WHERE generation=$1", [t.heads[0].generation]);
    const before = await snapshot(t);
    expect(await call("gc_claim", gc, "s3")).toEqual({ tickets: [] });
    expect(await snapshot(t)).toEqual(before);
    expect((await q("SELECT*FROM sessions.ingest_publication_generation_origins WHERE generation=$1", [t.heads[0].generation])).rows).toEqual([]);
}, 60000);
test("normal new S3 publication and origin-qualified derived registration work; legacy derived cannot bypass", async () => {
    const t = await claim("s3"), i = image(t), h = t.heads[0];
    await call("prepare", { ...base(t), images: [i] }, "s3");
    await call("register_objects", { ...base(t), objects: [raw(t), {
                groupIndex: h.groupIndex, key: i.manifestKey, sha256: i.manifestSha256, bytes: i.manifestBytes, kind: "manifest"
            }] }, "s3");
    const message = {
        v: 1, stage: "object-landed", ctx: {
            orgId: t.tenant.orgId, workspaceId: h.physicalWorkspace, harness: h.physicalSource, sessionId: h.physicalSession, machineId: h.machineId, traceId: i.pointerRow.trace_id
        }, revision: Number(h.revision), workKey: i.manifestKey + "@synthetic-version", payload: {
            key: i.manifestKey, revision: Number(h.revision), kind: "manifest", provider: "s3", bucket: BUCKET, scrubbed: true, version: "synthetic-version"
        }
    };
    expect(await call("publish", { ...base(t), messages: [message] })).toMatchObject({ published: true, records: 1 });
    const pointer = {
        orgId: t.tenant.orgId, workspaceId: t.tenant.workspaceId, harness: h.physicalSource, sessionId: h.physicalSession, machineId: h.machineId, manifestKey: i.manifestKey, revision: h.revision, schemaGeneration: GEN
    };
    const p = {
        pointer, key: i.manifestKey.replace("manifest.json", "derived/summary/00000000-0000-4000-8000-000000000001.bin"), sha256: "a".repeat(64), bytes: 1
    };
    const asService = async (name: string, origin?: string) => {
        await db.exec("BEGIN;SET LOCAL ROLE service_role");
        try {
            const result = origin === undefined ? await q(`SELECT sessions.session_publication_register_object($1::jsonb)v`, [JSON.stringify(p)]) : await q(`SELECT sessions.session_publication_register_object_origin($1::jsonb,'s3',$2)v`, [JSON.stringify(p), origin]);
            await db.exec("COMMIT");
            return result.rows[0].v;
        }
        catch (e) {
            await db.exec("ROLLBACK");
            throw e;
        }
    };
    await expect(asService("legacy")).rejects.toMatchObject({ code: "55000" });
    await expect(asService("origin", OTHER)).rejects.toMatchObject({ code: "40001" });
    expect(await asService("origin", ORIGIN)).toMatchObject({ registered: true, generation: h.generation });
    const ledger = orderedFixtureLedger(sqlLedger(ingest, { acceptanceMode: "buffered", expectedGeneration: GEN }), { query: q });
    await ledger.setSessionUploads!({
        tenant: t.tenant, originId: "origin-1", sessions: [["claude", "sess-1"]], enabled: false
    });
    await ledger.setSessionUploads!({
        tenant: t.tenant, originId: "origin-1", sessions: [["claude", "sess-1"]], enabled: true
    });
    // A privacy fence forces the rotation branch. A conflicting configured
    // writer must not retire/replace the existing head and then validate only
    // its own freshly stamped generation.
    const beforeRotation = await snapshot(t);
    const beforeOrigins = (await q("SELECT*FROM sessions.ingest_publication_generation_origins ORDER BY generation")).rows;
    await expect(claim("gcs", ORIGIN, t.tenant)).rejects.toMatchObject({ code: "40001" });
    expect(await snapshot(t)).toEqual(beforeRotation);
    expect((await q("SELECT*FROM sessions.ingest_publication_generation_origins ORDER BY generation")).rows).toEqual(beforeOrigins);
    await expect(claim("s3", OTHER, t.tenant)).rejects.toMatchObject({ code: "40001" });
    expect(await snapshot(t)).toEqual(beforeRotation);
    expect((await q("SELECT*FROM sessions.ingest_publication_generation_origins ORDER BY generation")).rows).toEqual(beforeOrigins);
    const next = await claim("s3", ORIGIN, t.tenant);
    expect(next.heads[0].generation).not.toBe(h.generation);
    expect((await q("SELECT storage_provider,storage_origin_sha256 FROM sessions.ingest_publication_generation_origins WHERE generation=$1", [next.heads[0].generation])).rows).toEqual([{ storage_provider: "s3", storage_origin_sha256: ORIGIN }]);
    expect((await q("SELECT storage_origin_sha256 FROM sessions.ingest_publication_generation_origins WHERE generation=$1", [h.generation])).rows[0].storage_origin_sha256).toBe(ORIGIN);
}, 60000);
test("guarded UNUSED down restores exact old contracts and the prefix verifier only with empty generations", async () => {
    const original = db;
    db = await database(MIGRATION);
    try {
        await q("CREATE TABLE sessions.__96bulls_migrations(name text PRIMARY KEY,sha256 text NOT NULL)");
        await q("INSERT INTO sessions.__96bulls_migrations VALUES($1,$2)", ["upstream:" + MIGRATION, createHash("sha256").update(read("supabase/migrations/" + MIGRATION)).digest("hex")]);
        await db.exec("BEGIN ISOLATION LEVEL REPEATABLE READ");
        try {
            await expect(db.exec(read("supabase/rollbacks/20261205174329_publication_gc_origin.down.sql"))).rejects.toMatchObject({ code: "55000" });
        } finally { await db.exec("ROLLBACK"); }
        await db.exec(read("supabase/rollbacks/20261205174329_publication_gc_origin.down.sql"));
        expect((await q("SELECT to_regclass('sessions.ingest_publication_generation_origins')v")).rows[0].v).toBeNull();
        expect((await q("SELECT to_regprocedure('sessions.ingest_publication_gc_claim_origin(jsonb,text,text)')v")).rows[0].v).toBeNull();
        await db.exec(read("supabase/bootstrap/session_ingest_verify.sql"));
    }
    finally {
        await db.close();
        db = original;
    }
}, 60000);
