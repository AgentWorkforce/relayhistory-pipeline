import { expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { publicationManifestKey, rawChunkKey, uploadGenerationPrefix } from "../../../packages/object-store/src/index.ts";
import { database, read } from "../../session-brief/__tests__/harness.ts";
import { directTurnCandidateWriter } from "../direct-turns-candidate.ts";
import { s3PublicationOrigin } from "../publication-origin.ts";
import { TURN_ORIGIN_ID } from "../turns.ts";
import { liveMachineId } from "../writer.ts";
import { scratchStore } from "./support.ts";

const orgId = "fixture-org";
const workspaceId = "fixture-workspace";
const userId = "fixture-writer";
const source = "claude";
const sessionId = "fixture-turn-session";
const keyRoot = "fixture-locker";
const region = "us-east-1";
const bucket = "fixture-transcripts";
const schemaGeneration = "a".repeat(64);
const origin = s3PublicationOrigin({ provider: "s3", bucket, region, keyRoot });
const otherOrigin = s3PublicationOrigin({
  provider: "s3", bucket, region, keyRoot, endpoint: "https://s3.other-store.example.test",
});

test("the origin collector retires a registered G6 candidate while the previous publication stays live", async () => {
  const db = await database();
  const { store, done } = scratchStore();
  try {
    await db.exec(`CREATE TABLE IF NOT EXISTS sessions.__96bulls_role_validation
      (name text PRIMARY KEY, generation text, status text, updated_at timestamptz DEFAULT now())`);
    await db.query(`INSERT INTO sessions.__96bulls_role_validation (name,generation,status)
      VALUES ('session_directory_search_worker',$1,'pass')`, [schemaGeneration]);
    const gc = { generation: schemaGeneration, bucket, region, keyRoot, limit: 10 };
    const live = crypto.randomUUID();
    const candidate = crypto.randomUUID();
    const legacy = crypto.randomUUID();
    const machineId = liveMachineId(workspaceId, TURN_ORIGIN_ID, userId);
    const prefix = (generation: string) => uploadGenerationPrefix(`${keyRoot}/${orgId}`, generation);
    const at = (generation: string) => ({
      prefix: prefix(generation), workspaceId, machineId, harness: source, sessionId, startDate: "2026-11-01",
    });
    const key = (generation: string) => String(publicationManifestKey(at(generation), generation));
    const liveKey = key(live);
    const candidateKey = key(candidate);
    const legacyKey = key(legacy);
    const tenant = [orgId, workspaceId, userId, TURN_ORIGIN_ID, source, sessionId];
    await db.query("INSERT INTO sessions.ingest_fence_owners (org_id,workspace_id,user_id) VALUES ($1,$2,$3)", tenant.slice(0, 3));
    await db.query(`
      INSERT INTO sessions.ingest_publication_heads
        (org_id,workspace_id,user_id,origin_id,source,session_id,physical_workspace,physical_source,physical_session,
         machine_id,generation,fence_epoch,reset_epoch,pointer_revision,current_key,current_raw_sha256,state)
      VALUES ($1,$2,$3,$4,$5,$6,$2,$5,$6,$7,$8,0,0,1,$9,repeat('b',64),'live')`,
      [...tenant, machineId, live, liveKey]);
    for (const fixture of [
      { generation: live, state: "live", manifestKey: liveKey, bound: true },
      { generation: legacy, state: "retired", manifestKey: legacyKey, bound: false },
    ]) {
      await db.query(`
        INSERT INTO sessions.ingest_publication_generations
          (org_id,workspace_id,user_id,origin_id,source,session_id,generation,prefix,fence_epoch,reset_epoch,state,
           retired_at,target_bucket,target_region,key_root)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,0,0,$9,CASE WHEN $9='retired' THEN now() END,$10,$11,$12)`,
        [...tenant, fixture.generation, prefix(fixture.generation), fixture.state, bucket, region, keyRoot]);
      if (fixture.bound) {
        await db.query("INSERT INTO sessions.ingest_publication_generation_origins VALUES ($1,$2,$3)",
          [fixture.generation, origin.provider, origin.sha256]);
      }
      await db.query(`
        INSERT INTO sessions.ingest_publication_objects (object_key,generation,sha256,bytes,kind)
        VALUES ($1,$2,repeat('c',64),15,'manifest')`, [fixture.manifestKey, fixture.generation]);
    }
    await db.query(`
      INSERT INTO sessions.session_index
        (org_id,workspace_id,user_id,harness,session_id,machine_id,created_at,last_activity_at,
         storage_provider,bucket,manifest_key,content_sha256,raw_format,trace_id,revision,manifest_etag)
      VALUES ($1,$2,$3,$4,$5,$6,now(),now(),'s3',$7,$8,decode(repeat('b',64),'hex'),'ndjson',$9,1,'fixture-live-etag')`,
      [orgId, workspaceId, userId, source, sessionId, machineId, bucket, liveKey, live]);
    const claimOrigin = "SELECT sessions.ingest_publication_gc_claim_origin($1::jsonb,$2,$3) AS result";
    const finishOrigin = "SELECT sessions.ingest_publication_gc_finish_origin($1::jsonb,$2,$3) AS result";
    const ingest = async <R>(sql: string, args: unknown[]) => {
      await db.exec("BEGIN; SET LOCAL ROLE bulls96_session_ingest");
      try {
        const result = await db.query<{ result: R }>(sql, args);
        await db.exec("COMMIT");
        return result.rows[0]!.result;
      } catch (error) {
        await db.exec("ROLLBACK");
        throw error;
      }
    };
    await ingest("SELECT sessions.ingest_turn_register($1::jsonb) AS result",
      [JSON.stringify({ tenant: { orgId, workspaceId, userId }, sessions: [[source, sessionId]] })]);
    const register = "SELECT sessions.ingest_direct_turn_register_objects_origin($1::jsonb,$2,$3) AS result";
    const manifest = Buffer.from("fixture-manifest");
    const raw = Buffer.from("fixture-chunk");
    const sha = (bytes: Uint8Array) => createHash("sha256").update(bytes).digest("hex");
    const rawKey = String(rawChunkKey(at(candidate), 0, 0, sha(raw), "ndjson"));
    const objects = [
      { key: rawKey, sha256: sha(raw), bytes: raw.length, kind: "raw" as const, body: raw },
      { key: candidateKey, sha256: sha(manifest), bytes: manifest.length, kind: "manifest" as const, body: manifest },
    ];
    const spec = {
      generation: schemaGeneration, candidateGeneration: candidate, batchDigest: "d".repeat(64), claimToken: crypto.randomUUID(),
      tenant: { orgId, workspaceId, userId }, source, sessionId, bucket, region, keyRoot,
      baseHeadVersion: "1", baseManifestEtag: "fixture-live-etag",
      objects: objects.map(({ body, ...object }) => object),
      landed: null,
    };
    await expect(ingest(register, [JSON.stringify(spec), otherOrigin.provider, otherOrigin.sha256]))
      .rejects.toMatchObject({ code: "40001" });
    for (const stale of [{ baseManifestEtag: "old-etag" }, { baseHeadVersion: "2" }]) {
      await expect(ingest(register, [JSON.stringify({ ...spec, ...stale }), origin.provider, origin.sha256]))
        .rejects.toMatchObject({ code: "40001", message: "direct turns: base pointer changed" });
    }
    const foreignKey = { ...spec, objects: [{ ...spec.objects[0]!, key: liveKey }] };
    await expect(ingest(register, [JSON.stringify(foreignKey), origin.provider, origin.sha256]))
      .rejects.toMatchObject({ code: "22023" });
    const write = directTurnCandidateWriter(async (statement, args) => ({
      rows: [{ result: await ingest(statement, args) }],
    }), { bucket, region, keyRoot, generation: schemaGeneration, provider: origin.provider, origin }, {
      ...store,
      async put(key, bytes, options) {
        const intents = await db.query("SELECT object_key FROM sessions.ingest_publication_objects WHERE generation=$1", [candidate]);
        expect(intents.rows.map((intent) => (intent as { object_key: string }).object_key).sort())
          .toEqual([rawKey, candidateKey].sort());
        return store.put(key, bytes, options);
      },
    });
    const signal = new AbortController().signal;
    expect((await write.write(spec, objects, signal)).map((ack) => ack.created)).toEqual([true, true]);
    expect((await write.write(spec, objects, signal)).map((ack) => ack.created)).toEqual([false, false]);
    const competing = crypto.randomUUID();
    await expect(ingest(register, [JSON.stringify({
      ...spec, candidateGeneration: competing, claimToken: crypto.randomUUID(),
      objects: spec.objects.map((object) => ({ ...object, key: object.key.replaceAll(candidate, competing) })),
    }), origin.provider, origin.sha256])).rejects.toMatchObject({ code: "40001" });
    const changed = { ...spec, objects: [{ ...spec.objects[0]!, bytes: 16 }] };
    await expect(ingest(register, [JSON.stringify(changed), origin.provider, origin.sha256]))
      .rejects.toMatchObject({ code: "40001" });
    const landed = {
      org_id: orgId, workspace_id: workspaceId, user_id: userId, harness: source, session_id: sessionId, machine_id: machineId,
      created_at: "2026-11-01T00:00:00.000Z", last_activity_at: "2026-11-01T00:01:00.000Z", event_count: 1,
      storage_provider: "s3", bucket, manifest_key: candidateKey, content_sha256: "\\x" + sha(raw), raw_bytes: raw.length,
      chunk_count: 1, raw_format: "ndjson", format_version: 1, normalized_version: null, scrubbed: true,
      manifest_etag: "fixture-ack", revision: 2, trace_id: candidate, deleted_at: null,
    };
    const land = (row: typeof landed, generation = candidate) => ingest(register, [JSON.stringify({
      ...spec, candidateGeneration: generation, objects: [spec.objects[1]!], landed: row,
    }), origin.provider, origin.sha256]);
    await expect(land(landed, crypto.randomUUID())).rejects.toMatchObject({ code: "40001" });
    await expect(land({ ...landed, workspace_id: "foreign-workspace" })).rejects.toMatchObject({ code: "22023" });
    await expect(land({ ...landed, chunk_count: 2 })).rejects.toMatchObject({ code: "22023" });
    await expect(land(landed)).resolves.toMatchObject({ registered: true });
    await expect(land(landed)).resolves.toMatchObject({ registered: true });
    await expect(land({ ...landed, manifest_etag: "other-ack" })).rejects.toMatchObject({ code: "40001" });
    const lateKey = String(rawChunkKey(at(candidate), 1, 1, sha(raw), "ndjson"));
    await expect(ingest(register, [JSON.stringify({
      ...spec, objects: [{ ...spec.objects[0]!, key: lateKey }],
    }), origin.provider, origin.sha256])).rejects.toMatchObject({ code: "40001" });
    expect((await db.query("SELECT pointer_row FROM sessions.ingest_direct_turn_candidates WHERE generation=$1", [candidate])).rows)
      .toEqual([{ pointer_row: landed }]);
    expect((await db.query("SELECT manifest_key FROM sessions.session_index")).rows).toEqual([{ manifest_key: liveKey }]);

    const wrongClaim = { ...spec, claimToken: crypto.randomUUID() };
    await expect(ingest(register, [JSON.stringify(wrongClaim), origin.provider, origin.sha256]))
      .rejects.toMatchObject({ code: "40001" });
    expect((await db.query(
      "SELECT generation FROM sessions.ingest_direct_turn_candidates WHERE claim_token=$1 AND batch_digest=$2",
      [spec.claimToken, spec.batchDigest],
    )).rows).toEqual([{ generation: candidate }]);
    const obligations = async () => (await db.query(
      "SELECT writer_id FROM sessions.session_erasure_writes WHERE writer_id=$1", [candidate],
    )).rows;
    expect(await obligations()).toEqual([{ writer_id: candidate }]);
    const originRow = await db.query(
      "SELECT storage_provider,storage_origin_sha256 FROM sessions.ingest_publication_generation_origins WHERE generation=$1", [candidate],
    );
    expect(originRow.rows).toEqual([{ storage_provider: origin.provider, storage_origin_sha256: origin.sha256 }]);
    expect(await ingest(claimOrigin, [JSON.stringify(gc), origin.provider, origin.sha256])).toEqual({ tickets: [] });
    await db.query("UPDATE sessions.ingest_direct_turn_candidates SET lease_until=now()-interval '1 second' WHERE generation=$1",
      [candidate]);
    await expect(ingest("SELECT sessions.ingest_publication_gc_claim($1::jsonb) AS result", [JSON.stringify(gc)]))
      .rejects.toMatchObject({ code: "55000" });
    expect(await ingest(claimOrigin, [JSON.stringify(gc), otherOrigin.provider, otherOrigin.sha256]))
      .toEqual({ tickets: [] });
    const { tickets } = await ingest<{ tickets: Array<{ key: string; leaseToken: string; rowVersion: string }> }>(
      claimOrigin, [JSON.stringify(gc), origin.provider, origin.sha256],
    );
    expect(tickets).toHaveLength(2);
    expect(tickets).toEqual(expect.arrayContaining([candidateKey, rawKey].map((key) =>
      expect.objectContaining({ key, uploadGeneration: candidate, originSha256: origin.sha256 }))));
    for (const [index, { key, leaseToken, rowVersion }] of tickets.entries()) {
      const finish = { generation: schemaGeneration, key, leaseToken, rowVersion, barrierVersionId: "fixture-redaction",
        bucket, region, keyRoot };
      expect(await ingest(finishOrigin, [JSON.stringify(finish), origin.provider, origin.sha256]))
        .toEqual({ finished: true });
      expect(await obligations()).toEqual(index === 0 ? [{ writer_id: candidate }] : []);
    }
    const { rows: head } = await db.query("SELECT generation,current_key,state,build_attempt_token FROM sessions.ingest_publication_heads");
    expect(head).toEqual([{ generation: live, current_key: liveKey, state: "live", build_attempt_token: null }]);
    const { rows: pointers } = await db.query("SELECT manifest_key,revision,deleted_at FROM sessions.session_index");
    expect(pointers).toEqual([{ manifest_key: liveKey, revision: 1, deleted_at: null }]);
    const { rows: states } = await db.query("SELECT object_key,cleanup_state FROM sessions.ingest_publication_objects");
    expect(states).toEqual(expect.arrayContaining([
      { object_key: candidateKey, cleanup_state: "redacted" },
      { object_key: rawKey, cleanup_state: "redacted" },
      { object_key: liveKey, cleanup_state: "live" },
      { object_key: legacyKey, cleanup_state: "live" },
    ]));
    const firstSessionId = "first-publication";
    await ingest("SELECT sessions.ingest_turn_register($1::jsonb) AS result",
      [JSON.stringify({ tenant: spec.tenant, sessions: [[source, firstSessionId]] })]);
    const first = (generation: string, baseHeadVersion: string | null) => ({
      ...spec, candidateGeneration: generation, sessionId: firstSessionId, baseHeadVersion, baseManifestEtag: null,
      objects: [{
        key: String(publicationManifestKey({ ...at(generation), sessionId: firstSessionId }, generation)),
        sha256: sha(manifest), bytes: manifest.length, kind: "manifest",
      }],
    });
    const firstGeneration = crypto.randomUUID();
    const firstSpec = first(firstGeneration, null);
    expect(await ingest(register, [JSON.stringify(firstSpec), origin.provider, origin.sha256]))
      .toMatchObject({ registered: true });
    await db.query("UPDATE sessions.ingest_direct_turn_candidates SET lease_until=now()-interval '1 second' WHERE generation=$1",
      [firstGeneration]);
    expect(await ingest(claimOrigin, [JSON.stringify(gc), origin.provider, origin.sha256])).toMatchObject({
      tickets: [{ uploadGeneration: firstGeneration }],
    });
    const retryGeneration = crypto.randomUUID();
    expect(await ingest(register, [JSON.stringify(first(retryGeneration, "2")), origin.provider, origin.sha256]))
      .toMatchObject({ registered: true });
    await expect(ingest(register, [JSON.stringify(firstSpec), origin.provider, origin.sha256]))
      .rejects.toMatchObject({ code: "40001" });
    const retryHead = await db.query("SELECT generation,current_key,state FROM sessions.ingest_publication_heads WHERE session_id=$1",
      [firstSessionId]);
    expect(retryHead.rows).toEqual([{ generation: retryGeneration, current_key: null, state: "building" }]);

    const migration = "20261207054021_direct_turns_origin_candidates.sql";
    await db.exec("CREATE TABLE IF NOT EXISTS sessions.__96bulls_migrations (name text PRIMARY KEY,sha256 text NOT NULL)");
    await db.query("INSERT INTO sessions.__96bulls_migrations VALUES ($1,$2)",
      ["upstream:" + migration, sha(Buffer.from(read("supabase/migrations/" + migration)))]);
    try {
      await expect(db.exec(read("supabase/rollbacks/20261207054021_direct_turns_origin_candidates.down.sql")))
        .rejects.toMatchObject({ code: "55000" });
    } finally {
      await db.exec("ROLLBACK");
    }

  } finally {
    await db.close();
    done();
  }
}, 15000);
