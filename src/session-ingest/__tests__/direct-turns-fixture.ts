import { objectKey } from "../../../packages/object-store/src/index.ts";
import { handle, type Env } from "../../../packages/session-read-worker/src/index.ts";
import { database, read } from "../../session-brief/__tests__/harness.ts";
import { drainDirectTurnFences } from "../direct-turns-fanout.ts";
import { directTurnsRuntime } from "../direct-turns-runtime.ts";
import { receiveDirectTurns } from "../direct-turns.ts";
import { orgFenceAuthorityKey } from "../ledger-s3.ts";
import type { LedgerTenant } from "../ledger.ts";
import type { SqlRun } from "../ledger-sql.ts";
import { s3PublicationOrigin } from "../publication-origin.ts";
import { TURN_ORIGIN_ID } from "../turns.ts";
import { sqlUploadConsentStore } from "../upload-consent-sql.ts";
import { VersionedMemoryStore } from "./versioned-store.ts";

/** Local bridge for the signed History binding and real RelayAuth turns reader. */
export async function directTurnsFixture(tenant: LedgerTenant) {
  const db = await database();
  try {
    const store = new VersionedMemoryStore();
    const origin = s3PublicationOrigin({ provider: "s3", bucket: "fixture-bucket", region: "us-east-1", keyRoot: "fixture-root" });
    const target = { ...origin, origin, generation: "a".repeat(64) };
    await db.exec(read("supabase/bootstrap/session_read_api_role.sql").split("\n").filter((line) => !line.startsWith("\\")).join("\n"));
    await db.exec(`CREATE TABLE IF NOT EXISTS sessions.__96bulls_role_validation
      (name text PRIMARY KEY, generation text, status text, updated_at timestamptz DEFAULT now())`);
    await db.query(`INSERT INTO sessions.__96bulls_role_validation (name,generation,status)
      VALUES ('session_directory_search_worker',$1,'pass')`, [target.generation]);
    await db.exec(`INSERT INTO sessions.ingest_frozen_source_completeness
      (source_identity_sha256,control_epoch,privacy_baseline_sha256,org_count,record_rows,manifest_sha256,neon_snapshot,sealed_at)
      VALUES (repeat('a',64),repeat('b',64),repeat('c',64),1,0,repeat('d',64),'{}','2026-10-01T00:00:00Z');
      INSERT INTO sessions.session_neon_census_seal (census_rows,census_sha256,neon_snapshot)
      VALUES (0,repeat('e',64),'{}')`);
    const inRole = async (role: "bulls96_session_ingest" | "service_role", statement: string, args: unknown[]) => {
      await db.exec(`BEGIN; SET LOCAL ROLE ${role}`);
      try {
        const result = await db.query<Record<string, unknown>>(statement, args);
        await db.exec("COMMIT");
        return result;
      } catch (error) {
        await db.exec("ROLLBACK");
        throw error;
      }
    };
    const run: SqlRun = (statement, args) => inRole("bulls96_session_ingest", statement, args);
    const consent = sqlUploadConsentStore(run);
    const setConsent = (mode: "all" | "selected", nowMs = Date.now()) => consent.apply(tenant, {
      mode, ...(mode === "all" ? { confirmOrigins: [TURN_ORIGIN_ID] } : {}),
    }, { trusted: true, nowMs });
    await store.put(objectKey(orgFenceAuthorityKey(origin.keyRoot, tenant.orgId)), new TextEncoder().encode(JSON.stringify({
      v: 1, orgId: tenant.orgId, fenceBackfill: "complete", revisionBackfill: "complete", ownershipBackfill: "complete",
      controlMirror: "on", rearmSweeper: "live", revisionLayout: "4096", workerHttpAdmission: "off", writtenAtMs: 1,
    })));
    const signal = new AbortController().signal;
    const endpoint = "https://g6-objects.example.test";
    const fetcher: typeof fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = new URL(input instanceof Request ? input.url : input.toString());
      const prefix = `/${origin.bucket}/`;
      if (url.origin !== endpoint || !url.pathname.startsWith(prefix)) throw new Error("unexpected fixture request");
      const key = objectKey(decodeURIComponent(url.pathname.slice(prefix.length)));
      try {
        const { meta, body } = await store.getObject(key);
        const head = init?.method === "HEAD";
        if (head) await body.cancel();
        return new Response(head ? null : body, { headers: {
          etag: meta.version.eTag!, "content-length": String(meta.size), "last-modified": meta.lastModified.toUTCString(),
        } });
      } catch (error) {
        if ((error as { code?: unknown }).code === "not_found") return new Response(null, { status: 404 });
        throw error;
      }
    }) as typeof fetch;
    const ctx = { waitUntil() {}, passThroughOnException() {} } as never;
    return {
      db, store, origin, target, inRole, run, consent, setConsent,
      drain: () => drainDirectTurnFences(run, store, target, signal, 5),
      receive(request: Request, signingKey: string) {
        return receiveDirectTurns(request, "true", async () => directTurnsRuntime({
          signingKey, run, target, store, signal: request.signal, stoppedByMarker: true,
        }), request.signal);
      },
      read(request: Request, auth: { audience: string; issuer: string; jwks: string }) {
        return handle(request, {
          READ_API_ORIGIN: auth.audience, READ_API_DIRECTORY_WORKSPACES: tenant.workspaceId, READ_API_COMPLETE_SINCE: "epoch",
          RELAYAUTH_JWKS_URL: auth.jwks, RELAYAUTH_ISSUER: auth.issuer,
          CLICKHOUSE_URL: "https://ch.example.test", CLICKHOUSE_USER: "reader", CLICKHOUSE_PASSWORD: "fixture", CLICKHOUSE_DATABASE: "test",
          PIPELINE_RAW_S3_BUCKET: origin.bucket, PIPELINE_RAW_S3_ENDPOINT: endpoint, PIPELINE_RAW_S3_REGION: origin.region,
          PIPELINE_RAW_S3_ACCESS_KEY_ID: "test", PIPELINE_RAW_S3_SECRET_ACCESS_KEY: "fixture",
          PIPELINE_KEY_PREFIX: origin.keyRoot, PIPELINE_ORG_FROM_PREFIX: "true",
        } as Env, ctx, {
          fetcher,
          connect: async () => ({
            query: async (text: string, params?: unknown[]) => {
              if (text === "BEGIN READ ONLY") {
                await db.exec("BEGIN READ ONLY; SET LOCAL ROLE bulls96_read_api");
                return { rows: [] };
              }
              return db.query(text, params);
            },
            async end() {},
          }) as never,
        });
      },
      close: () => db.close(),
    };
  } catch (error) {
    await db.close();
    throw error;
  }
}
