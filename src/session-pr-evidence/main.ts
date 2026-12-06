/**
 * The PR-evidence worker (SERVICE=session-pr-evidence). Off unless
 * SESSION_PR_EVIDENCE_ENABLED=true, and even then it claims nothing until the
 * operator enables sessions.session_pr_evidence_settings (migration 20261206212500):
 * deploying it changes nothing on its own.
 *
 * The 20261206212500 worker RPCs are pinned to bulls96_session_ingest (never the owner or
 * service_role), so evidence work runs on its own ingest-actor connection
 * (SESSION_PR_EVIDENCE_DATABASE_URL, a 1Password-sourced runtime secret; never on
 * disk) and verifies the login and effective actor on the checked-out connection before any RPC. INGEST_EXPECT_GENERATION is the
 * reviewed schema pin used to read history masks. Reads the scrubbed canonical raw
 * from the Locker (read-only).
 */
import pg from "pg";
import { lockerManifestReader, lockerStore } from "../shared/locker.ts";
import { runWorker } from "../shared/worker.ts";
import { log } from "../shared/log.ts";
import { postgresConnectionString, postgresTlsOptions } from "../shared/postgres-tls.ts";
import { prEvidenceStore } from "./store.ts";
import { prEvidenceTick } from "./worker.ts";

async function startPrEvidenceWorker() {
  const prefix = (process.env.PIPELINE_KEY_PREFIX ?? "").replace(/^\/+|\/+$/g, "");
  const generation = process.env.INGEST_EXPECT_GENERATION ?? "";
  const url = process.env.SESSION_PR_EVIDENCE_DATABASE_URL ?? "";
  if (!prefix || !/^[0-9a-f]{64}$/.test(generation) || !url)
    throw new Error("SESSION_PR_EVIDENCE_ENABLED=true requires PIPELINE_KEY_PREFIX, INGEST_EXPECT_GENERATION and SESSION_PR_EVIDENCE_DATABASE_URL");

  const pool = new pg.Pool({
    connectionString: postgresConnectionString(url),
    ssl: postgresTlsOptions(),
    max: 2,
    application_name: "96bulls-session-pr-evidence",
  });
  pool.on("error", () => log.error("pr evidence pool error", { stage: "session-pr-evidence" }));

  const actor = {
    async query<R = Record<string, unknown>>(text: string, params?: unknown[]) {
      const connection = await pool.connect();
      try {
        const result = await connection.query<{ authorized: boolean }>(
          "SELECT session_user = 'bulls96_session_ingest' AND current_user = session_user AS authorized",
        );
        if (result.rows[0]?.authorized !== true) throw new Error("pr_evidence_actor_invalid");
        return { rows: (await connection.query(text, params)).rows as R[] };
      } finally {
        connection.release();
      }
    },
  };
  const store = prEvidenceStore(actor);
  await runWorker({
    service: "session-pr-evidence",
    stages: [],
    handlers: () => ({}),
    ownLocker: true,
    onShutdown: () => pool.end(),
    tick: async () => {
      const raw = lockerStore();
      await prEvidenceTick({
        store, reader: lockerManifestReader(), objects: raw.store,
        prefixFor: (org) => `${prefix}/${org}`, generation,
      });
    },
  });
}

const enabled = process.env.SESSION_PR_EVIDENCE_ENABLED === "true";
log.info("session pr evidence worker", { stage: "session-pr-evidence", ok: enabled });
if (enabled) await startPrEvidenceWorker();
