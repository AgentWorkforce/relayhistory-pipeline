/** Self-host composition only. No imports from this module enter the hosted Worker. */
import { createHash } from "node:crypto";
import pg from "pg";
import { createPostgresSearchIndex } from "../../packages/pipeline/src/search-index/postgres.ts";
import { createOpenSearchSearchIndex, DEFAULT_OPENSEARCH_INDEX_PREFIX } from "../../packages/pipeline/src/search-index/opensearch.ts";
import { createS3Eraser, isConditionalPutter, type PagedEraser } from "../migration/neon-s3-erasure/eraser.ts";
import { createAzureBlobEraser } from "../migration/azure-blob-erasure/eraser.ts";
import { azureEraseTarget, createAzureEraseEraser, createAzurePreflightGate, eraseOnAzure, writerAzureEndpoint } from "./azure-target.ts";
import { postgresConnectionString, postgresTlsOptions } from "../shared/postgres-tls.ts";
import { assertDestinationUrl, destinationPolicy } from "../shared/destination-url.ts";
import { azureStorageNamespace } from "../shared/storage-namespace.ts";
import type { SqlRun } from "../session-ingest/ledger-sql.ts";
import type { SessionEraseConfig } from "../session-ingest/session-erase.ts";
import { INBOX_NAMESPACE } from "../session-ingest/async-admission.ts";
import { INBOX_UPLOAD_NAMESPACE } from "../session-ingest/upload-inbox-contract.ts";
import { assertNoExpiryUnderRoot, assertSentinelEncryption, eraseDiscoveredSessionBytes, SessionEraseRefused, type SummarySentinelPort } from "./selfhost-eraser.ts";
import { azureEraseConfig, sessionEraseConfig as bytesConfig, sessionEraseS3Credentials } from "./selfhost-eraser-main.ts";
import { eraseUnverifiedOutcomeEnabled, eraseWorkerTransitionExpected } from "./flags.ts";
import { eraserRoleCredentials, refuseAwsRoleOnAzure, sessionEraseOpenSearchAuth, sessionEraseRole, sessionEraseS3Auth } from "./aws-role.ts";
import type { AwsCredentials } from "../../packages/object-store/src/sigv4.ts";
import { sessionEraseWorker, sqlDecisionRecordsErase, sqlEraseLedger, sqlSessionWriteGuard, type EraseDecisionRecordsPort, type EraseSearchPort, type EraseStoreIdentity, type EraseWork } from "./runtime.ts";
import { SessionEraseServiceError } from "./receipt.ts";
import { countDeadLetterMarkers, inboxLifecycleState, isExactInboxRule, type InboxLifecycleState } from "./inbox-lifecycle.ts";

function writerEndpoint(env: NodeJS.ProcessEnv): string | null {
  if (!env.LOCKER_ENDPOINT) return null;
  try { return assertDestinationUrl("LOCKER_ENDPOINT", env.LOCKER_ENDPOINT, destinationPolicy(env), { allowPath: false }).origin; }
  catch { throw Error("96bulls: operator erase object-store endpoint invalid"); }
}
export function eraseStoreIdentity(env: NodeJS.ProcessEnv, keyRoot: string): EraseStoreIdentity {
  if (eraseOnAzure(env)) return azureStoreIdentity(env, keyRoot);
  if (env.LOCKER_PROVIDER && env.LOCKER_PROVIDER !== "s3") throw Error("96bulls: operator erase requires versioned S3 or Azure Blob");
  const bucket = env.LOCKER_BUCKET;
  if (!bucket) throw Error("96bulls: LOCKER_BUCKET required for operator erase");
  const endpoint = writerEndpoint(env);
  const searchIdentity = eraseSearchIdentity(env);
  // Credentials may rotate. Resource identity must not change behind an outstanding receipt.
  const storeRef = createHash("sha256").update(JSON.stringify(["s3", bucket, env.LOCKER_REGION || "us-east-1", endpoint, keyRoot, searchIdentity])).digest("hex");
  return { bucket, keyRoot, storeRef };
}

/**
 * LOCKER_PROVIDER=azure: the writer's Azure store (LOCKER_AZURE_ACCOUNT, LOCKER_BUCKET as the container, LOCKER_ENDPOINT
 * normalized; the Locker key is never read). storeRef hashes ["azure", account, container, endpoint, keyRoot, search],
 * so two endpoints of the same account and container (Azurite path-style versus the default host) are two identities,
 * on purpose: a receipt never moves to another endpoint. The S3 identity above is unchanged.
 */
function azureStoreIdentity(env: NodeJS.ProcessEnv, keyRoot: string): EraseStoreIdentity {
  const account = env.LOCKER_AZURE_ACCOUNT?.trim() ?? "";
  const bucket = env.LOCKER_BUCKET ?? "";
  if (!/^[a-z0-9]{3,24}$/.test(account) || !bucket) throw Error("96bulls: LOCKER_AZURE_ACCOUNT and LOCKER_BUCKET required for operator erase");
  const endpoint = writerAzureEndpoint(env.LOCKER_ENDPOINT, account);
  if (endpoint === undefined) throw Error("96bulls: operator erase object-store endpoint invalid");
  const storeRef = createHash("sha256").update(JSON.stringify(["azure", account, bucket, endpoint, keyRoot, eraseSearchIdentity(env)])).digest("hex");
  // Validate the original endpoint too: URL normalization must not hide controls
  // that the native writer would retain when it appends its container/key.
  const physical = azureStorageNamespace({ account, container: bucket,
    ...(env.LOCKER_ENDPOINT === undefined ? {} : { endpoint: env.LOCKER_ENDPOINT }) }, keyRoot);
  return { bucket, keyRoot, storeRef, storageNamespaceSha256: physical.storageNamespaceSha256 };
}

function eraseSearchIdentity(env: NodeJS.ProcessEnv): unknown {
  const backend = env.SEARCH_INDEX_BACKEND || "postgres";
  let searchIdentity: unknown;
  if (backend === "postgres") searchIdentity = [backend, env.SEARCH_INDEX_POSTGRES_SCHEMA || "search_index"];
  else if (backend === "opensearch") {
    if (!env.SEARCH_INDEX_OPENSEARCH_URL) throw Error("96bulls: operator erase search endpoint required");
    try { searchIdentity = [backend, assertDestinationUrl("SEARCH_INDEX_OPENSEARCH_URL", env.SEARCH_INDEX_OPENSEARCH_URL, destinationPolicy(env)).href,
      env.SEARCH_INDEX_OPENSEARCH_INDEX_PREFIX ?? DEFAULT_OPENSEARCH_INDEX_PREFIX]; }
    catch { throw Error("96bulls: operator erase search endpoint invalid"); }
  } else throw Error("96bulls: operator erase search backend unsupported");
  return searchIdentity;
}

const SEARCH_ROLE = "bulls96_session_erase_search";
function searchTarget(raw: string) {
  try {
  const url = new URL(postgresConnectionString(raw));
  if (url.hash || !url.username || !url.password || !url.pathname || url.pathname === "/") throw Error("96bulls: operator erase search database configuration invalid");
  return { host: url.hostname.replace(/^\[(.*)\]$/, "$1"), port: url.port ? Number(url.port) : 5432,
    user: decodeURIComponent(url.username), password: decodeURIComponent(url.password), database: decodeURIComponent(url.pathname.slice(1)) };
  } catch { throw Error("96bulls: operator erase search database configuration invalid"); }
}

/** Managed Postgres records a CREATEROLE owner's admin-only creator edge.
 * It may manage credentials, but cannot SET ROLE or inherit eraser grants. */
export async function assertEraseSearchIdentity(db: Pick<pg.Pool, "query">): Promise<void> {
  const { rows } = await db.query(`SELECT current_user=session_user AND current_user=$1
    AND EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid=pg_backend_pid() AND usename=session_user) AND NOT r.rolsuper
    AND NOT r.rolbypassrls AND NOT r.rolcreaterole AND NOT r.rolcreatedb AND NOT r.rolreplication AND NOT r.rolinherit
    AND NOT EXISTS(SELECT 1 FROM pg_auth_members WHERE member=r.oid) AS safe FROM pg_roles r WHERE r.rolname=current_user`, [SEARCH_ROLE]);
  if (rows.length !== 1 || rows[0].safe !== true) throw Error("96bulls: operator erase search login refused");
  const version = await db.query(`SELECT current_setting('server_version_num')::int AS v`);
  const incoming = await db.query((version.rows[0]?.v ?? 0) >= 160000
    ? `SELECT a.admin_option AS admin, a.inherit_option AS inherit, a.set_option AS set,
        a.member=(SELECT nspowner FROM pg_namespace WHERE nspname='search_index') AS owner
        FROM pg_auth_members a WHERE a.roleid=current_user::regrole`
    : `SELECT a.admin_option AS admin, false AS inherit, false AS set,
        a.member=(SELECT nspowner FROM pg_namespace WHERE nspname='search_index') AS owner
        FROM pg_auth_members a WHERE a.roleid=current_user::regrole`);
  if (incoming.rows.some(row => row.admin !== true || row.inherit !== false || row.set !== false || row.owner !== true))
    throw Error("96bulls: operator erase search login refused");
}

/** A delete-only credential must not be able to replace or drop its search schema. */
export async function assertEraseSearchPrivileges(db: Pick<pg.Pool, "query">): Promise<void> {
  const acl = await db.query(`SELECT
      NOT has_schema_privilege(current_user,'search_index','CREATE')
      AND NOT has_table_privilege(current_user,'search_index.transcript_events','SELECT,INSERT,UPDATE,TRUNCATE,REFERENCES,TRIGGER')
      AND NOT has_table_privilege(current_user,'search_index.projection_state','SELECT,INSERT,UPDATE,TRUNCATE,REFERENCES,TRIGGER')
      AND has_table_privilege(current_user,'search_index.transcript_events','DELETE')
      AND has_table_privilege(current_user,'search_index.projection_state','DELETE')
      AND NOT EXISTS(SELECT 1 FROM pg_attribute a JOIN pg_class c ON c.oid=a.attrelid JOIN pg_namespace n ON n.oid=c.relnamespace
        WHERE n.nspname='search_index' AND c.relname IN('transcript_events','projection_state') AND a.attnum>0 AND NOT a.attisdropped
        AND(has_column_privilege(current_user,c.oid,a.attnum,'INSERT,UPDATE') OR(
          has_column_privilege(current_user,c.oid,a.attnum,'SELECT') AND a.attname NOT IN('org_id','workspace_id','source','session_id','canonical_session_id'))))
      AND(SELECT count(*)=2 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
        WHERE n.nspname='search_index' AND c.relname IN('transcript_events','projection_state') AND c.relrowsecurity AND c.relforcerowsecurity)
      AS safe`);
  if (acl.rows[0]?.safe !== true) throw Error("96bulls: operator erase search privileges refused");
}

/** A separate delete-only search login; the ingest login gains no search table access. */
async function postgresSearch(env: NodeJS.ProcessEnv, metadata: pg.PoolConfig): Promise<{ port: EraseSearchPort; close(): Promise<void> }> {
  if (!env.SESSION_ERASE_SEARCH_POSTGRES_URL) throw Error("96bulls: SESSION_ERASE_SEARCH_POSTGRES_URL required for operator erase");
  const target = searchTarget(env.SESSION_ERASE_SEARCH_POSTGRES_URL);
  if (target.user !== SEARCH_ROLE || target.host !== metadata.host || target.port !== (metadata.port ?? 5432) || target.database !== metadata.database)
    throw Error("96bulls: operator erase search must use its dedicated login on the metadata database");
  const pool = new pg.Pool({ ...target, ssl: postgresTlsOptions(env), max: 2,
    application_name: "96bulls-session-erase-search", options: "-c statement_timeout=5s -c lock_timeout=2s -c idle_in_transaction_session_timeout=10s",
    connectionTimeoutMillis: 2_000, idleTimeoutMillis: 60_000 });
  pool.on("error", () => {});
  try {
    await assertEraseSearchIdentity(pool);
    await assertEraseSearchPrivileges(pool);
    // Review R3: a sweep pass passes its protected-deadline gate; every statement of the search erase (the adapter's
    // and ours) is then checked before it is sent, and must leave room for the role's whole 5 s statement_timeout.
    let activeGate: (() => number) | undefined;
    const STATEMENT_MS = 6_000;
    const gated = (client: any) => activeGate === undefined ? client : gatedSqlClient(client, activeGate, STATEMENT_MS);
    const tenant = async <T>(orgId: string, workspaceId: string, work: (client: any) => Promise<T>): Promise<T> => {
      const client = gated(await pool.connect());
      try {
        await client.query("BEGIN");
        await client.query("SELECT set_config('bulls96_read.org_id',$1,true),set_config('bulls96_read.workspace_id',$2,true)", [orgId, workspaceId]);
        const result = await work(client); await client.query("COMMIT"); return result;
      } catch (error) { await client.query("ROLLBACK").catch(() => {}); throw error; }
      finally { client.release(); }
    };
    const adapter = createPostgresSearchIndex({ client: pool as any, tenantRunner: tenant });
    return { port: { async erase(key, sessionIds, opts) {
      activeGate = opts?.requestGate;
      try {
      await adapter.eraseScope({ ...key, sessionIds }, opts?.requestGate ? { requestGate: opts.requestGate } : undefined);
      await tenant(key.orgId, key.workspaceId, async client => {
        const values = [key.orgId, key.workspaceId, key.source, [...sessionIds]];
        await client.query("DELETE FROM search_index.projection_state WHERE org_id=$1 AND workspace_id=$2 AND source=$3 AND(session_id=ANY($4::text[]) OR canonical_session_id=ANY($4::text[]))", values);
        const proof = await client.query("SELECT EXISTS(SELECT 1 FROM search_index.projection_state WHERE org_id=$1 AND workspace_id=$2 AND source=$3 AND(session_id=ANY($4::text[]) OR canonical_session_id=ANY($4::text[]))) remains", values);
        if (proof.rows[0]?.remains !== false) throw new SessionEraseServiceError();
      });
      } finally { activeGate = undefined; }
    } }, close: () => pool.end() };
  } catch { await pool.end(); throw Error("96bulls: operator erase search startup refused"); }
}

/**
 * OpenSearch eraser auth. basic (default): the dedicated SESSION_ERASE_OPENSEARCH_USERNAME/PASSWORD. sigv4: requests
 * signed (service es, SEARCH_INDEX_OPENSEARCH_AWS_REGION) with the eraser ROLE's session (aws-role.ts), never the pod's
 * own Pod Identity role, which is the writer's; with FGAC the role is mapped to a delete-only search role.
 */
async function searchPort(env: NodeJS.ProcessEnv, metadata: pg.PoolConfig, role?: () => Promise<AwsCredentials>) {
  if (env.SEARCH_INDEX_POSTGRES_SCHEMA && env.SEARCH_INDEX_POSTGRES_SCHEMA !== "search_index") throw Error("96bulls: operator erase requires the search_index schema");
  if (!env.SEARCH_INDEX_BACKEND || env.SEARCH_INDEX_BACKEND === "postgres") return postgresSearch(env, metadata);
  if (env.SEARCH_INDEX_BACKEND !== "opensearch") throw Error("96bulls: operator erase search backend unsupported");
  const url = env.SEARCH_INDEX_OPENSEARCH_URL;
  if (!url) throw Error("96bulls: SEARCH_INDEX_OPENSEARCH_URL required for operator erase");
  assertDestinationUrl("SEARCH_INDEX_OPENSEARCH_URL", url, destinationPolicy(env));
  let auth: { kind: "basic"; username: string; password: string } | { kind: "sigv4"; region: string; credentials: () => Promise<AwsCredentials> };
  if (sessionEraseOpenSearchAuth(env) === "sigv4") {
    const region = env.SEARCH_INDEX_OPENSEARCH_AWS_REGION?.trim() ?? "";
    if (!/^[a-z]{2}(-[a-z]+)+-\d{1,2}$/.test(region)) throw Error("96bulls: operator erase OpenSearch sigv4 needs SEARCH_INDEX_OPENSEARCH_AWS_REGION");
    if (!role) throw Error("96bulls: operator erase OpenSearch sigv4 needs SESSION_ERASE_AWS_ROLE_ARN");
    auth = { kind: "sigv4", region, credentials: role };
  } else {
    const username = env.SESSION_ERASE_OPENSEARCH_USERNAME, password = env.SESSION_ERASE_OPENSEARCH_PASSWORD;
    if (!username || !password) throw Error("96bulls: dedicated operator erase OpenSearch credentials required");
    auth = { kind: "basic", username, password };
  }
  const version = env.SEARCH_INDEX_OPENSEARCH_INDEX_VERSION?.trim();
  const eraseBoth = env.SEARCH_INDEX_OPENSEARCH_ERASE_BOTH_VERSIONS?.trim();
  if (version && version !== "1" && version !== "2") throw Error("96bulls: operator erase OpenSearch index version invalid");
  if (eraseBoth && eraseBoth !== "true" && eraseBoth !== "false") throw Error("96bulls: operator erase OpenSearch erase versions invalid");
  const adapter = createOpenSearchSearchIndex({ url, indexPrefix: env.SEARCH_INDEX_OPENSEARCH_INDEX_PREFIX,
    indexVersion: version === "2" ? 2 : 1, eraseBothVersions: eraseBoth === "true",
    auth, requestTimeoutMs: 10_000 });
  return { port: { async erase(key: EraseWork, sessionIds: readonly string[], opts?: { requestGate?: () => number }) {
    await adapter.eraseScope({ ...key, sessionIds }, opts?.requestGate ? { requestGate: opts.requestGate } : undefined); } } as EraseSearchPort,
    close: async () => {} };
}

/**
 * A SQL client whose every statement except ROLLBACK is refused unsent (a rejected promise, code "deadline") unless
 * the protected-deadline gate still leaves `statementMs` (the role's whole statement_timeout plus margin). COMMIT is
 * gated too: a late COMMIT would make a deletion take effect after the deadline; refusing it rolls the work back.
 */
export function gatedSqlClient<C extends { query: (...args: any[]) => any }>(client: C, gate: () => number, statementMs: number): C {
  return new Proxy(client, { get(t, p) {
    if (p !== "query") return (t as any)[p];
    return (...args: unknown[]) => {
      if (args[0] !== "ROLLBACK" && !(gate() >= statementMs))
        return Promise.reject(Object.assign(new Error("operator erase: search deadline"), { code: "deadline", notSent: true }));
      return (t as any).query(...args);
    };
  } });
}

/** Mixed staged payloads cannot be attributed to one session without their own drain protocol. */
export async function stagedObjectsAbsent(eraser: Pick<ReturnType<typeof createS3Eraser>, "verifyErased">,
 keyRoot: string, key: Pick<EraseWork,"orgId"|"workspaceId">, authorize: () => Promise<void>, opts?: { orgOnly?: boolean }): Promise<boolean> {
 // orgOnly (SESSION_ERASE_STAGES=scoped): the inbox prefixes hold the S3 ledger and are never empty; their processed
 // copies are expired by the inbox lifecycle rule (inbox-lifecycle.ts) instead.
 const inboxes = opts?.orgOnly ? [] : [`${keyRoot}/${INBOX_NAMESPACE}/`, `${keyRoot}/${INBOX_UPLOAD_NAMESPACE}/`];
 for (const prefix of [`${keyRoot}/${key.orgId}/live-batches/v1/ws=${key.workspaceId}/`,
   `${keyRoot}/${key.orgId}/buffered-batches/`, ...inboxes]) {
  const proof = await eraser.verifyErased(prefix, { authorize });
  if (proof.status !== "erased") return false;
 }
 return true;
}

/** The relayfacts erase step (20261105062090). Same rule as decisionRecordsEnabled in
 * session-analysis/decision-records.ts (not imported: it would pull the extractor into the eraser).
 * Off, the worker gets no port and the erase pass is unchanged. */
export function decisionRecordsErasePort(env: NodeJS.ProcessEnv, run: SqlRun, identity?: EraseStoreIdentity): EraseDecisionRecordsPort | undefined {
  return env.SUMMARY_DECISION_RECORDS_ENABLED === "true" ? sqlDecisionRecordsErase(run, identity) : undefined;
}

/**
 * Bob Costas's per-key summary advisory locks (src/bob-costas/handler.ts: `pg_advisory_xact_lock(hashtextextended(
 * '96bulls:summary:' || <summary object key>, 0))`, held from before its HEAD until its COMMIT), taken EXCLUSIVE in C
 * order on ONE dedicated transaction and held across `work` (the sentinel install, purge and re-enumeration of one
 * session directory). Only these locks: no GLOBAL, org or per-session erase lock, so this never orders against erase
 * admission or writer registration. The transaction does no SQL besides the locks; idle-in-transaction is disabled
 * for it alone, so slow store calls do not kill the connection mid-fence (that would release the locks early).
 */
export function summaryLockPort(pool: Pick<pg.Pool, "connect">): SummarySentinelPort["summaryLocks"] {
  return async (keys, work) => {
    const sorted = [...keys].sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
    const client = await pool.connect();
    try {
      await client.query("BEGIN ISOLATION LEVEL READ COMMITTED");
      await client.query("SET LOCAL idle_in_transaction_session_timeout = 0");
      for (const key of sorted) await client.query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", [`96bulls:summary:${key}`]);
      const result = await work();
      await client.query("COMMIT");
      return result;
    } catch (error) { await client.query("ROLLBACK").catch(() => {}); throw error; }
    finally { client.release(); }
  };
}

/**
 * The S3 store preflight for summary sentinels: versioning Enabled, and no lifecycle rule that could expire the
 * sentinel, a noncurrent version or a delete marker under the key root (assertNoExpiryUnderRoot). Read-only; needs
 * s3:GetBucketVersioning and s3:GetLifecycleConfiguration on the eraser identity. Anything unreadable refuses.
 */
/**
 * `stages` is required (no default): a scoped install must pass "scoped" or the required inbox lifecycle rules make
 * every erase and sweep fail at this preflight, and a global install must never exempt them.
 */
export function s3SentinelPreflight(eraser: ReturnType<typeof createS3Eraser>, keyRoot: string, writerKms: boolean,
  stages: "global" | "scoped"): (gate?: () => number) => Promise<void> {
  // Each read is gated by the caller's protected deadline (review R3), like every data-plane request.
  return async (gate) => {
    const versioning = await eraser.bucketVersioning(gate);
    if (versioning.status !== "Enabled") throw new SessionEraseRefused(versioning.status === "unreadable" ? "versioning_unreadable" : "store_not_versioned");
    // SESSION_ERASE_STAGES=scoped: exactly the inbox lifecycle rules (noncurrent-only, the two dot prefixes) are allowed.
    assertNoExpiryUnderRoot(await eraser.bucketLifecycle(gate), keyRoot,
      stages === "scoped" ? { exempt: (rule) => isExactInboxRule(rule, keyRoot) } : {});
    // Also needs s3:GetEncryptionConfiguration on the eraser identity.
    assertSentinelEncryption(await eraser.bucketEncryption(gate), writerKms);
  };
}

export async function buildSelfhostEraseRuntime(input: {
  env: NodeJS.ProcessEnv; keyRoot: string; api: SessionEraseConfig; enforced?: true; bytesEnabled?: true;
  /** SESSION_ERASE_STAGES=scoped (flags.ts): the inbox lifecycle rule replaces the inbox part of stagedObjectsAbsent. */
  stagesScoped?: true;
  run: SqlRun; pool: pg.Pool; metadata: pg.PoolConfig; log?: (fields: Record<string, unknown>) => void;
}) {
  if (!input.enforced) {
    if (input.api.enabled || input.bytesEnabled) throw Error("96bulls: operator erase requires fence enforcement");
    return undefined;
  }
  const { env, run } = input;
  const azure = eraseOnAzure(env);
  const required = azure ? [
    "ingest_operator_runtime_begin_azure(text,text,text,text,text,text,text,text,text,text,text)", "ingest_operator_runtime_write_begin(jsonb)",
    "ingest_operator_runtime_write_finish(text,text,uuid)", "ingest_operator_runtime_write_failed(text,text,uuid)",
    "ingest_operator_runtime_next_azure(uuid,text,text,text,text)", "ingest_operator_runtime_authorize_azure(text,text,text,text,uuid,text,text)",
    "ingest_operator_runtime_release_azure(text,text,text,text,uuid,text,text)", "ingest_operator_erase_receipt(text,text,text,text)",
    "ingest_operator_runtime_purge_azure(text,text,text,text,uuid,text,text)", "ingest_operator_runtime_step_azure(text,text,text,text,uuid,text,text,bigint,text,text,text)",
  ] : ["ingest_operator_runtime_begin(text,text,text,text,text,text,text,text,text,text)", "ingest_operator_runtime_write_begin(jsonb)",
    "ingest_operator_runtime_write_finish(text,text,uuid)", "ingest_operator_runtime_write_failed(text,text,uuid)", "ingest_operator_runtime_next(uuid)", "ingest_operator_runtime_authorize(text,text,text,text,uuid)",
    "ingest_operator_runtime_release(text,text,text,text,uuid)", "ingest_operator_erase_receipt(text,text,text,text)",
    "ingest_operator_runtime_purge(text,text,text,text,uuid)", "ingest_operator_runtime_step(text,text,text,text,uuid,text,text,bigint,text)"];
  // Design rev 7 cut 1 (20261208030000): admission, the unverified record and the sweep, on both stores.
  required.push("operator_erase_admission_v1(boolean)", "ingest_operator_sweep_claim(uuid,text,text)",
    "ingest_operator_sweep_settle(text,text,text,text,integer,uuid,text,bigint,text)", "ingest_operator_sweep_authorize(text,text,text,text,integer,uuid)",
    azure ? "ingest_operator_runtime_record_unverified_azure(text,text,text,text,uuid,text,text,boolean)"
      : "ingest_operator_runtime_record_unverified(text,text,text,text,uuid,boolean)");
  // Enabled decision records without their erase function would leave erased sessions' evidence.
  if (env.SUMMARY_DECISION_RECORDS_ENABLED === "true") required.push(azure ? "relayfacts_evidence_erase_session_azure_v1(text,text,text,text,uuid,text,text)" : "relayfacts_evidence_erase_session_v1(text,text,text,text,uuid)");
  const ready = await run("SELECT bool_and(to_regprocedure(fn) IS NOT NULL AND has_function_privilege(current_user,to_regprocedure(fn),'EXECUTE')) ready FROM unnest($1::text[]) fn", [required.map(fn => `sessions.${fn}`)]);
  if (ready.rows[0]?.ready !== true) throw Error("96bulls: operator erase runtime migration and grants required");
  const identity = eraseStoreIdentity(env, input.keyRoot);
  const decisionRecords = decisionRecordsErasePort(env, run, identity);
  // Design rev 7 cut 1: admission policy from the deployment (both default off; parsed strictly).
  const ledger = sqlEraseLedger(run, identity,
    { unverifiedOutcome: eraseUnverifiedOutcomeEnabled(env), expectTransition: eraseWorkerTransitionExpected(env) });
  const guard = sqlSessionWriteGuard(run);
  if (!input.bytesEnabled) return { service: ledger, withSessionWrites: guard, start() {}, close: async () => {} };
  // Holding the consumer's search lock needs one connection while lease/purge RPCs use another.
  if ((input.metadata.max ?? 4) < 2) throw Error("96bulls: operator erase requires an ingest pool of at least two connections");
  const timed: typeof fetch = ((url: Parameters<typeof fetch>[0], init?: RequestInit) =>
    fetch(url, { ...init, signal: init?.signal ? AbortSignal.any([init.signal, AbortSignal.timeout(10_000)]) : AbortSignal.timeout(10_000) })) as typeof fetch;
  let config: ReturnType<typeof bytesConfig>;
  let eraser: PagedEraser;
  let sentinelPreflight: (() => Promise<void>) | undefined;
  let inboxLifecycle: ((g?: () => number) => Promise<InboxLifecycleState>) | undefined;
  let deadLetters: ((k: { orgId: string; workspaceId: string }) => Promise<number>) | undefined;
  // Azure: the data-plane preflight gates the worker's byte work, never this startup (azure-target.ts).
  let gate = <T>(work: () => Promise<T>) => work();
  // Azure's data-plane preflight (a probe write and erase) runs at most once per process. A sweep pass never runs it
  // inside its protected window (review R3): until an ordinary erase has passed it, the pass defers, retryable.
  let azurePreflight: { readonly passed: boolean } | undefined;
  // The eraser role (aws-role.ts): one assumed session signs S3 (SESSION_ERASE_S3_AUTH=role) and OpenSearch
  // (SESSION_ERASE_OPENSEARCH_AUTH=sigv4). Selection is validated here, before any I/O: an unknown mode, a role mode
  // next to a static secret, a role ARN nothing uses, or a sigv4 mode on another search backend refuses startup.
  // Azure never uses the AWS role (aws-role.ts refuseAwsRoleOnAzure): refused here, before any I/O.
  // Defense in depth (selfhost-config.ts refuses it at startup): the inbox lifecycle check is S3-only.
  if (input.stagesScoped && eraseOnAzure(env)) throw Error("96bulls: operator erase refused: staged_scope_azure_unsupported");
  if (eraseOnAzure(env)) {
    try { refuseAwsRoleOnAzure(env); } catch (e) { throw Error(`96bulls: operator erase refused: ${(e as { code?: string }).code ?? "config_invalid"}`); }
  }
  const s3Auth = eraseOnAzure(env) ? "static" : sessionEraseS3Auth(env);
  const openSearchAuth = sessionEraseOpenSearchAuth(env);
  if (openSearchAuth === "sigv4" && env.SEARCH_INDEX_BACKEND !== "opensearch") throw Error("96bulls: SESSION_ERASE_OPENSEARCH_AUTH=sigv4 requires the opensearch search backend");
  // On Azure the role is never built: its S3 settings (SESSION_ERASE_S3_AUTH, SESSION_ERASE_AWS_ROLE_ARN) are refused
  // below as azure_s3_settings_conflict, and OpenSearch sigv4 was refused above.
  const role = eraseOnAzure(env) ? undefined : sessionEraseRole(env, s3Auth === "role" || openSearchAuth === "sigv4");
  let roleCredentials: (() => Promise<AwsCredentials>) | undefined;
  if (eraseOnAzure(env)) {
    // Pure checks only at startup (config errors, as on S3): this service's own root and the writer's store exactly.
    // A refusal is a startup error naming the code, never a value.
    const startupFail = (code: string): never => { throw Error(`96bulls: operator erase refused: ${code}`); };
    try { config = azureEraseConfig(env, input.keyRoot); } catch (e) { return startupFail((e as { code?: string }).code ?? "config_invalid"); }
    if (config.dryRun || config.bucket !== identity.bucket || config.keyRoot !== identity.keyRoot)
      throw Error("96bulls: operator eraser must target the writer store, without dry run");
    const target = azureEraseTarget(env, startupFail);
    eraser = createAzureEraseEraser(target, (c) => createAzureBlobEraser({ ...c, fetch: timed }));
    const preflight = createAzurePreflightGate(target, config.keyRoot, input.log, { fetch: timed });
    azurePreflight = preflight;
    gate = (work) => preflight.gate(work);
  } else {
    config = bytesConfig(env);
    if (config.dryRun || config.bucket !== identity.bucket || config.keyRoot !== identity.keyRoot || config.region !== (env.LOCKER_REGION || "us-east-1")
      || (config.endpoint ?? null) !== writerEndpoint(env)) throw Error("96bulls: operator eraser must target the writer store, without dry run");
    // STS is called in the store's region (SESSION_ERASE_S3_REGION, which must equal LOCKER_REGION).
    roleCredentials = role ? eraserRoleCredentials(env, role, { region: config.region, fetch: timed }) : undefined;
    const s3 = createS3Eraser({ bucket: config.bucket, region: config.region, endpoint: config.endpoint, credentials: sessionEraseS3Credentials(env, roleCredentials), fetch: timed });
    eraser = s3;
    // The self-host Locker writer sends no request-level SSE (src/shared/locker.ts buildLockerStore: createS3Store
    // without serverSideEncryption / sseKmsKeyId), so the bucket default alone decides the ETag format.
    sentinelPreflight = s3SentinelPreflight(s3, config.keyRoot, false, input.stagesScoped ? "scoped" : "global");
    if (input.stagesScoped) {
      const keyRoot = config.keyRoot;
      // The same eraser read (1 MiB cap, strict UTF-8) and the same hardened parser as the preflight.
      inboxLifecycle = async (g) => inboxLifecycleState(await s3.bucketLifecycle(g), keyRoot);
      deadLetters = (k) => countDeadLetterMarkers(s3, keyRoot, k);
    }
  }
  // Summary sentinels (design rev 6): every erased session dir keeps a content-free barrier at its summary keys,
  // installed under Bob Costas's own summary locks. The Azure store's own preflight (versioning, soft delete) gates
  // the byte work already; its lifecycle management policy is not read here (see docs).
  if (!isConditionalPutter(eraser)) throw Error("96bulls: operator eraser cannot write the summary sentinel");
  const summarySentinels: SummarySentinelPort = {
    summaryLocks: summaryLockPort(input.pool), store: eraser,
    ...(sentinelPreflight ? { preflight: sentinelPreflight } : {}),
  };
  if (roleCredentials) {
    // Not a startup gate (an STS outage must not stop ingest): one probe whose outcome code shows a wrong trust policy
    // or a pod already running as the eraser role at rollout, not at the first erase. Codes only, never a value.
    const probe = roleCredentials;
    void probe().then(() => input.log?.({ event: "session_erase_aws_role", outcome: "assumed" }),
      (e: unknown) => input.log?.({ event: "session_erase_aws_role", outcome: "failed", code: (e as { code?: unknown })?.code ?? "unknown" }));
  }
  const provider = config.azure ? { provider: "azure" as const } : {};
  const search = await searchPort(env, input.metadata, roleCredentials);
  const worker = sessionEraseWorker({ ledger, identity, search: search.port, log: input.log, ...(decisionRecords ? { decisionRecords } : {}),
    bytes: {
      // TODO(parent, rev 6): pass `knownSessionDirs` from every session_index manifest_key of the scope (live and
      // tombstoned) once the SQL side exposes them; until then the fenced set is storage discovery only.
      erase: (key, authorize, opts) => (opts?.requestGate && azurePreflight && !azurePreflight.passed)
        ? Promise.reject(Object.assign(new Error("operator erase: sweep waits for the store preflight"), { code: "sweep_preflight_pending" }))
        : gate(() => eraseDiscoveredSessionBytes(eraser, key, { keyRoot: config.keyRoot, bucket: config.bucket, concurrency: config.concurrency,
        authorize, log: input.log, ...(opts?.summarySentinels ? { summarySentinels } : {}),
        ...(opts?.requestGate ? { requestGate: opts.requestGate } : {}), ...provider })),
      stagesAbsent: (key, authorize, opts) => gate(() => stagedObjectsAbsent(eraser, config.keyRoot, key, authorize, opts)),
      ...(inboxLifecycle ? { inboxLifecycle: (g?: () => number) => gate(() => inboxLifecycle!(g)) } : {}),
      ...(deadLetters ? { deadLetters: (k: { orgId: string; workspaceId: string }) => gate(() => deadLetters!(k)) } : {}),
    },
    async searchLock(work, action) {
      const client = await input.pool.connect();
      try {
        await client.query("BEGIN");
        // Exact key format of session-pipeline/pointer.ts scopeLockKey, in global C order.
        for (const id of [...work.sessionIds].sort())
          await client.query("SELECT pg_advisory_xact_lock(hashtextextended($1,0))", [["96bulls:search", work.orgId, work.workspaceId, work.source, id].join("\u001f")]);
        const result = await action(); await client.query("COMMIT"); return result;
      } catch (error) { await client.query("ROLLBACK").catch(() => {}); throw error; }
      finally { client.release(); }
    },
  });
  return { service: ledger, withSessionWrites: guard, start: worker.start,
    async close() { await worker.stop(); await search.close(); } };
}
