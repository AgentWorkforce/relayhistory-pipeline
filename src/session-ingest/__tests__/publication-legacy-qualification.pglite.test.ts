/**
 * Read-only legacy qualification (publication-legacy-qualification.ts; M1 / relayhistory-pipeline#617, Skip decision
 * (a): unbound generations are unqualifiable and preserved). Real PostgreSQL schema on PGlite (the full migration chain);
 * synthetic rows are inserted with FK triggers disabled (session_replication_role=replica) because only their shape
 * matters here. The query itself runs in a READ ONLY transaction: it can never write.
 */
import { afterAll, beforeAll, expect, test } from "bun:test";
import { PGlite } from "@electric-sql/pglite";
import { btree_gin } from "@electric-sql/pglite/contrib/btree_gin";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import { readFileSync, readdirSync } from "node:fs";
import { join } from "node:path";
import { SESSION_BOOTSTRAP_FILES } from "../../hoopdb/session-bootstrap-chain.ts";
import { azurePublicationOrigin } from "../publication-origin.ts";
import { LEGACY_QUALIFICATION_SQL, qualifyLegacyPublicationGenerations, type ReadOnlyQuery } from "../publication-legacy-qualification.ts";

const root = join(import.meta.dir, "../../..");
const read = (p: string) => readFileSync(join(root, p), "utf8");
const CONTAINER = "fx-container", REGION = "eastus2", KEY_ROOT = "96bulls";
// Same container name in two accounts: different 174328 namespace digests.
const A = azurePublicationOrigin({ account: "acctone", container: CONTAINER }, REGION, KEY_ROOT).sha256;
const B = azurePublicationOrigin({ account: "accttwo", container: CONTAINER }, REGION, KEY_ROOT).sha256;
const G = (n: number) => `00000000-0000-4000-8000-${String(n).padStart(12, "0")}`;
let db: PGlite;

const readOnly: ReadOnlyQuery = async (text, params) => {
  await db.exec("BEGIN READ ONLY");
  try { return { rows: (await db.query<Record<string, unknown>>(text, params as never)).rows }; }
  finally { await db.exec("ROLLBACK"); }
};

async function generation(n: number, opts: { state?: string; keyRoot?: string } = {}) {
  await db.query(`INSERT INTO sessions.ingest_publication_generations(generation,prefix,org_id,workspace_id,user_id,origin_id,source,session_id,
    fence_epoch,reset_epoch,state,retired_at,target_bucket,target_region,key_root)
    VALUES($1,$2,'org','ws','user','origin','claude',$3,1,1,$4,CASE WHEN $4='retired' THEN clock_timestamp() END,$5,$6,$7)`,
    [G(n), `96bulls/org/upload-generations/g=${G(n)}`, `sess-${n}`, opts.state ?? "retired", CONTAINER, REGION, opts.keyRoot ?? KEY_ROOT]);
}
let imageSeq = 0;
async function image(n: number, digest: string | null) {
  const i = ++imageSeq;
  await db.query(`INSERT INTO sessions.ingest_publication_images(attempt_token,group_index,generation,manifest_key,manifest_sha256,manifest_bytes,
    raw_sha256,pointer_revision,pointer_row,target_namespace_sha256) VALUES($1,0,$2,$3,repeat('a',64),1,repeat('b',64),1,'{}'::jsonb,$4)`,
    [`10000000-0000-4000-8000-${String(i).padStart(12, "0")}`, G(n), `96bulls/org/upload-generations/g=${G(n)}/manifest-${i}.json`, digest]);
}

beforeAll(async () => {
  db = new PGlite({ extensions: { btree_gin, pg_trgm } });
  await db.exec(read("supabase/tests/supabase_shim.sql"));
  for (const f of SESSION_BOOTSTRAP_FILES) await db.exec(read(f));
  for (const path of ["supabase/migrations", "src/hoopdb/migrations"])
    for (const f of readdirSync(join(root, path)).filter((f) => f.endsWith(".sql")).sort()) await db.exec(read(path + "/" + f));
  await db.exec("SET session_replication_role = replica");
  await generation(1); await image(1, A); await image(1, A);          // matching
  await generation(2); await image(2, A); await image(2, null);       // one image missing its digest
  await generation(3);                                                // zero images: no independent evidence
  await generation(4); await image(4, A); await image(4, B);          // mixed: one matches, one mismatches
  await generation(5); await image(5, B);                             // all another account
  await generation(6); await image(6, A);                             // origin-bound (174329): out of scope
  await db.query("INSERT INTO sessions.ingest_publication_generation_origins VALUES($1,'azure',$2)", [G(6), A]);
  await generation(7); await image(7, A);                             // still referenced by a live head
  await db.query(`INSERT INTO sessions.ingest_publication_heads(org_id,workspace_id,user_id,origin_id,source,session_id,physical_workspace,physical_source,
    physical_session,machine_id,generation,fence_epoch,reset_epoch,pointer_revision,state) VALUES('org','ws','user','origin','claude','sess-7','ws','claude','sess-7','m',$1,1,1,1,'live')`, [G(7)]);
  await generation(8, { state: "live" }); await image(8, A);          // not retired
  await generation(9, { keyRoot: "otherroot" }); await image(9, A);   // another target
  await db.exec("SET session_replication_role = DEFAULT");
}, 240_000);
afterAll(async () => { await db?.close(); });

test("Azure 174328-174329 window: matching -> qualified; missing -> unqualifiable; zero images -> unqualifiable; mixed or mismatched -> refused", async () => {
  expect(A).not.toBe(B);
  const verdicts = await qualifyLegacyPublicationGenerations(readOnly, { provider: "azure", bucket: CONTAINER, region: REGION, keyRoot: KEY_ROOT, namespaceSha256: A });
  expect(verdicts).toEqual([
    { generation: G(1), verdict: "qualified", images: 2, boundImages: 2 },
    { generation: G(2), verdict: "unqualifiable_missing", images: 2, boundImages: 1 },
    { generation: G(3), verdict: "unqualifiable_no_images", images: 0, boundImages: 0 },
    { generation: G(4), verdict: "refused_mismatch", images: 2, boundImages: 1 },
    { generation: G(5), verdict: "refused_mismatch", images: 1, boundImages: 0 },
  ]);
  // From the other account's point of view, the same rows flip: only generation 5 qualifies, 1 and 4 are refused.
  const fromB = await qualifyLegacyPublicationGenerations(readOnly, { provider: "azure", bucket: CONTAINER, region: REGION, keyRoot: KEY_ROOT, namespaceSha256: B });
  expect(Object.fromEntries(fromB.map((v) => [v.generation, v.verdict]))).toEqual({
    [G(1)]: "refused_mismatch", [G(2)]: "refused_mismatch", [G(3)]: "unqualifiable_no_images", [G(4)]: "refused_mismatch", [G(5)]: "qualified",
  });
});

test("out of scope: origin-bound, live-head, non-retired and other-target generations are never listed", async () => {
  const listed = (await qualifyLegacyPublicationGenerations(readOnly, { provider: "azure", bucket: CONTAINER, region: REGION, keyRoot: KEY_ROOT, namespaceSha256: A })).map((v) => v.generation);
  for (const n of [6, 7, 8, 9]) expect(listed).not.toContain(G(n));
});

test("S3/GCS generations without an origin row are always unqualifiable (no endpoint or account was recorded)", async () => {
  for (const provider of ["s3", "gcs"] as const) {
    const verdicts = await qualifyLegacyPublicationGenerations(readOnly, { provider, bucket: CONTAINER, region: REGION, keyRoot: KEY_ROOT });
    expect(new Set(verdicts.map((v) => v.verdict))).toEqual(new Set(["unqualifiable_unbound_provider"]));
    expect(verdicts).toHaveLength(5);
  }
});

test("read-only and fail-closed: the query cannot write; Azure without a namespace digest is refused before any SQL", async () => {
  let queries = 0;
  await expect(qualifyLegacyPublicationGenerations(async () => { queries++; return { rows: [] }; }, { provider: "azure", bucket: CONTAINER, region: REGION, keyRoot: KEY_ROOT }))
    .rejects.toMatchObject({ code: "legacy_qualification_namespace_required" });
  expect(queries).toBe(0);
  expect(LEGACY_QUALIFICATION_SQL).not.toMatch(/\b(INSERT|UPDATE|DELETE|MERGE|TRUNCATE|ALTER|DROP|CREATE|GRANT)\b/i);
  const before = (await db.query<{ n: number }>("SELECT count(*)::int n FROM sessions.ingest_publication_images")).rows[0]!.n;
  await qualifyLegacyPublicationGenerations(readOnly, { provider: "azure", bucket: CONTAINER, region: REGION, keyRoot: KEY_ROOT, namespaceSha256: A });
  expect((await db.query<{ n: number }>("SELECT count(*)::int n FROM sessions.ingest_publication_images")).rows[0]!.n).toBe(before);
});
