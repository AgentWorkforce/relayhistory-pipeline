/**
 * The backlog-ops hold-lifecycle tool (contract: src/session-ingest/hold-lifecycle.ts; run only by scripts/backlog-ops.ts
 * with fixed argv and its inputs on stdin):
 *
 *   bun scripts/backlog-hold.ts dry --bucket <b> --region <r> --sha <sha> --org <org> ...          stdin {"dbUrl"}
 *   bun scripts/backlog-hold.ts install --bucket <b> --region <r> --sha <sha> --dry-run <id> --org <org> ... --wave-org <h>
 *   bun scripts/backlog-hold.ts seal|rollback --sha <sha> --dry-run <id> --org <org> ... --wave-org <h>
 *       stdin {"dbUrl", "approved": [...], "full"?: {...} (seal), "evidence"?: <hex64> (rollback)}
 *       Every execute is refused unless its --org set is EXACTLY one org of the reviewed wave sequence (backlog-ops.ts requireScopeEnabled;
 *       the lists are empty in this tree, so it is always refused).
 *
 * The dry's sessions are read-only (default_transaction_read_only=on). An execute's statements run in one READ
 * COMMITTED transaction per org (hold-lifecycle.ts). Output: one JSON line, counts, codes and hashes only; refusals as
 * {"refused": <code>}. Nothing is written to stderr.
 *
 * The dry and the install also run the accepted-stage pre-flight (accepted-stage-export.ts holdPreflight, design
 * section 5c): read only, on ONE dedicated read-only connection (calls serialized, never a pool) and a read-only use
 * of the store (--bucket/--region, the export's bucket and key root; AWS_* credentials in the environment). The install
 * consults it before it opens its session, so a refusal never reaches _install or the org key. Seal and rollback take
 * no store and refuse --bucket/--region.
 */
import { readFileSync } from "node:fs";
import { parseArgs } from "node:util";
import pg from "pg";
import { ownerClientConfig } from "../src/shared/owner-pg-config.ts";
import { BACKLOG_OPS_ENABLED_ORG_HASHES, requireScopeEnabled, type EnabledOrgHashes } from "../src/session-ingest/backlog-ops.ts";
import { evidenceHash } from "../src/session-ingest/authority-evidence.ts";
import { HOLD_LIFECYCLE_CONCURRENCY, HOLD_TOOL_REFUSALS, holdRun, type HoldSqlSession, type HoldStep } from "../src/session-ingest/hold-lifecycle.ts";
import { fanoutProofR } from "../src/session-ingest/fanout-proof-r.ts";
import { holdPreflight, type HoldPreflightResult } from "../src/session-ingest/accepted-stage-export.ts";
import { createS3Store, type ObjectStore } from "../src/shared/vendor.ts";
/**
 * The installer's fan-out proof: the 062320 owner's restricted design R (gap B). It is false in production until a
 * custodian is accepted and its SQL slot lands, so every install still refuses.
 */
export const HOLD_FANOUT_PROOF = fanoutProofR;
import { waveOrgList } from "../src/session-ingest/org-wave.ts";
import { sessionPool } from "./backlog-marker.ts";

const fail = (code: string): never => { throw Object.assign(new Error(code), { code }); };
const STATEMENT_TIMEOUT_MS = 120_000, LOCK_TIMEOUT_MS = 30_000;
/** The export's key root (scripts/accepted-stage-export.ts): the pre-flight reads the stages the export wrote. */
export const HOLD_PREFLIGHT_KEY_ROOT = "96bulls";
const BUCKET = /^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$/u, REGION = /^[a-z]{2}(-gov)?-[a-z]+-[0-9]$/u;
/** The steps that run the pre-flight (and so take the store). */
const PREFLIGHT_STEPS: readonly HoldStep[] = ["dry", "install"];

export interface HoldArgs { step: HoldStep; sha: string; dryRun: string | null; orgs: string[]; waveOrg: string | null; bucket: string | null; region: string | null }
export function parseHoldArgs(argv: readonly string[]): HoldArgs {
  const [cmd, ...rest] = argv;
  if (cmd !== "dry" && cmd !== "install" && cmd !== "seal" && cmd !== "rollback") return fail("usage");
  let values;
  try {
    ({ values } = parseArgs({ args: [...rest], options: { sha: { type: "string" }, "dry-run": { type: "string" }, org: { type: "string", multiple: true }, "wave-org": { type: "string" },
      bucket: { type: "string" }, region: { type: "string" } },
      strict: true, allowPositionals: false }));
  } catch { return fail("usage"); }
  if (!/^[0-9a-f]{40}$/u.test(values.sha ?? "")) fail("usage");
  const dryRun = values["dry-run"] ?? null;
  if ((cmd === "dry") !== (dryRun === null) || (dryRun !== null && !/^[1-9][0-9]{0,19}$/u.test(dryRun))) fail("usage");
  let orgs: string[];
  try { orgs = waveOrgList(values.org ?? []); } catch (e) { return fail((e as { code: string }).code); }
  // --wave-org: the intended org (a hash), given separately from --org; every execute needs it, the dry refuses it.
  const waveOrg = values["wave-org"] ?? null;
  if ((cmd === "dry") !== (waveOrg === null) || (waveOrg !== null && !/^h_[0-9a-f]{32}$/u.test(waveOrg))) fail("usage");
  // --bucket/--region: exactly the steps that run the pre-flight, and only they.
  const bucket = values.bucket ?? null, region = values.region ?? null;
  if (PREFLIGHT_STEPS.includes(cmd)) { if (!BUCKET.test(bucket ?? "") || (bucket ?? "").includes("..") || !REGION.test(region ?? "")) fail("usage"); }
  else if (bucket !== null || region !== null) fail("usage");
  return { step: cmd, sha: values.sha!, dryRun, orgs, waveOrg, bucket, region };
}

export function holdStdin(line: string, step: HoldStep): { dbUrl: string; approved?: unknown; full?: unknown; evidence?: unknown } {
  if (line.length > 256 * 1024) fail("stdin_too_large");
  let p: unknown;
  try { p = JSON.parse(line); } catch { return fail("stdin_invalid"); }
  const keys = ["dbUrl", ...(step === "dry" ? [] : ["approved"]), ...(step === "seal" ? ["full"] : []), ...(step === "rollback" ? ["evidence"] : [])];
  if (!p || typeof p !== "object" || Array.isArray(p) || Object.keys(p).length !== keys.length || !keys.every((k) => Object.hasOwn(p as object, k))) fail("stdin_invalid");
  const o = p as Record<string, unknown>;
  if (typeof o.dbUrl !== "string" || o.dbUrl === "") fail("db_url_required");
  return o as { dbUrl: string };
}

/** One pg client as a HoldSqlSession. */
export function pgHoldSession(client: { query(text: string, params?: unknown[]): Promise<{ rows: Record<string, unknown>[] }> }): HoldSqlSession {
  const begin = async (access: string) => {
    await client.query(`BEGIN ISOLATION LEVEL READ COMMITTED ${access}`);
    await client.query(`SET LOCAL statement_timeout = ${STATEMENT_TIMEOUT_MS}`);
    await client.query(`SET LOCAL lock_timeout = ${LOCK_TIMEOUT_MS}`);
  };
  return {
    async read(text, params) {
      await begin("READ ONLY");
      try { const rows = (await client.query(text, [...params])).rows; await client.query("COMMIT"); return rows; }
      catch (e) { await client.query("ROLLBACK").catch(() => {}); throw e; }
    },
    async tx(fn) {
      await begin("READ WRITE");
      let out;
      try { out = await fn(async (text, params) => (await client.query(text, [...params])).rows); }
      catch (e) { await client.query("ROLLBACK").catch(() => {}); throw e; }
      await client.query("COMMIT");
      return out;
    },
  };
}

function awsCredentials(env: Record<string, string | undefined>) {
  const accessKeyId = env.AWS_ACCESS_KEY_ID, secretAccessKey = env.AWS_SECRET_ACCESS_KEY;
  if (!accessKeyId || !secretAccessKey) fail("aws_credentials_required");
  return { accessKeyId: accessKeyId!, secretAccessKey: secretAccessKey!, ...(env.AWS_SESSION_TOKEN ? { sessionToken: env.AWS_SESSION_TOKEN } : {}) };
}

/**
 * The pre-flight dep on one dedicated client: each call runs alone (the library owns a transaction on the connection,
 * so overlapping calls would interleave it), in order.
 */
export function serializedPreflight(run: (org: string) => Promise<HoldPreflightResult>): (org: string) => Promise<HoldPreflightResult> {
  let tail: Promise<unknown> = Promise.resolve();
  return (org) => { const next = tail.then(() => run(org)); tail = next.catch(() => {}); return next; };
}

export async function main(argv: readonly string[], deps: { stdin?: () => string; /** TESTS ONLY */ enabledOrgHashes?: EnabledOrgHashes;
  /** The environment the store's credentials come from (default process.env). */ env?: Record<string, string | undefined>;
  /** TESTS ONLY: an offline store in place of S3 (read only, as in production). */ store?: ObjectStore;
  /** TESTS ONLY: the client constructor (default pg.Client), for an offline database. */ pgClient?: (config: pg.ClientConfig) => pg.Client;
  /** TESTS ONLY: observes the pre-flight's clients (each opened one, in order). */ onPreflightClients?: (clients: readonly pg.Client[]) => void;
  /** TESTS ONLY: the owner client config for a local disposable database (production always pins TLS to the release CA). */
  ownerConfig?: (dbUrl: string) => pg.ClientConfig } = {}) {
  const a = parseHoldArgs(argv);
  const newClient = deps.pgClient ?? ((c: pg.ClientConfig) => new pg.Client(c));
  if (a.step !== "dry") {
    try { const h = a.orgs.map((o) => evidenceHash("org", o)); requireScopeEnabled(h, deps.enabledOrgHashes ?? BACKLOG_OPS_ENABLED_ORG_HASHES, "hold", "hold_execute_held", a.waveOrg); }
    catch { fail("hold_execute_held"); }
  }
  const input = holdStdin((deps.stdin ?? (() => readFileSync(0, "utf8")))().split("\n")[0] ?? "", a.step);
  const dbUrl = input.dbUrl;
  input.dbUrl = "";
  const preflightOn = PREFLIGHT_STEPS.includes(a.step);
  const store = preflightOn ? deps.store ?? (createS3Store({ bucket: a.bucket!, region: a.region!, credentials: awsCredentials(deps.env ?? process.env) }) as unknown as ObjectStore) : null;
  const pool = sessionPool(async () => {
    const b = deps.ownerConfig ? deps.ownerConfig(dbUrl) : ownerClientConfig(dbUrl, "96bulls-backlog-hold");
    const c = newClient({ ...b, ...(a.step === "dry" ? { options: `${b.options ?? ""} -c default_transaction_read_only=on`.trim() } : {}), keepAlive: true });
    c.on("error", () => {});
    await c.connect();
    return { session: pgHoldSession(c) as never, close: () => c.end() };
  }, HOLD_LIFECYCLE_CONCURRENCY);
  // The pre-flight's own connection: read only, opened on first use. On ANY preflight_evidence_unavailable (or a throw)
  // its state is unconfirmed (the library's input contract), so it is closed and NEVER reused: the next org opens a
  // fresh one. Every client opened is closed with the pool.
  const pfClients: pg.Client[] = [];
  let pfOpen: Promise<pg.Client> | null = null;
  const pfConnect = () => pfOpen ??= (async () => {
    const b = deps.ownerConfig ? deps.ownerConfig(dbUrl) : ownerClientConfig(dbUrl, "96bulls-backlog-hold-preflight");
    const c = newClient({ ...b, options: `${b.options ?? ""} -c default_transaction_read_only=on`.trim(), keepAlive: true });
    c.on("error", () => {});
    pfClients.push(c);
    await c.connect();
    return c;
  })();
  const pfDiscard = async () => { const o = pfOpen; pfOpen = null; await o?.then((c) => c.end(), () => {}).catch(() => {}); };
  const preflight = store === null ? undefined : serializedPreflight(async (org) => {
    let r: HoldPreflightResult;
    try {
      const c = await pfConnect(); // a connect failure throws: holdRun maps it to preflight_evidence_unavailable
      r = await holdPreflight({ org, store, keyRoot: HOLD_PREFLIGHT_KEY_ROOT, sql: async (text, params) => (await c.query(text, [...params])).rows });
    } catch (e) { await pfDiscard(); throw e; }
    if (!r.ok && r.code === "preflight_evidence_unavailable") await pfDiscard();
    return r;
  });
  /** TESTS ONLY: how many pre-flight connections were opened. */
  deps.onPreflightClients?.(pfClients);
  try {
    const summary = await holdRun({ step: a.step, orgs: a.orgs, sha: a.sha, ...(a.dryRun ? { dryRun: a.dryRun } : {}),
      ...(input.approved !== undefined ? { approved: input.approved as never } : {}), ...(input.full !== undefined ? { full: input.full as never } : {}),
      ...(input.evidence !== undefined ? { evidence: input.evidence as never } : {}),
      withSession: pool.withSession as never, now: () => Date.now(), fanoutProof: HOLD_FANOUT_PROOF,
      ...(preflight ? { preflight } : {}) });
    return { summary, ok: a.step === "dry" ? summary.done_count > 0 : summary.complete };
  } finally { await pool.close(); for (const c of pfClients) await c.end().catch(() => {}); }
}

if (import.meta.main) {
  main(process.argv.slice(2))
    .then(({ summary, ok }) => { process.stdout.write(JSON.stringify(summary) + "\n"); process.exitCode = ok ? 0 : 1; })
    .catch((error) => {
      const c = (error as { code?: unknown })?.code;
      process.stdout.write(JSON.stringify({ refused: typeof c === "string" && (HOLD_TOOL_REFUSALS as readonly string[]).includes(c) ? c : "internal_error" }) + "\n");
      process.exitCode = 1;
    });
}
