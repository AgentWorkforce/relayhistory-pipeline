/**
 * Workflow entry point (database job of .github/workflows/ingest-admission-renewal.yml) for the dormant admission
 * renewal. Mode, SHA, plan run, dormant switch and confirmation shape are checked before the owner credential is
 * read; the generation is the live PASS marker's, discovered by plan and re-checked by renew (never an input), and
 * the live ledger is proven against this checkout's (the dispatched SHA's) schema steps inside the operator's
 * transaction; renew reads the plan artifact the workflow downloaded from the plan run. The connection is the guarded schema release's verify-full
 * owner client (releaseClient) and must prove the pinned owner identity (requireReleaseOwner) before any query.
 * Writes the plan artifact file (plan mode) and a sanitized receipt (always, REFUSED on error); errors print a fixed
 * code only. Nothing here runs unless the workflow is dispatched.
 */
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { releaseClient, releaseErrorCode, requireReleaseOwner } from "../src/hoopdb/schema-release-inspect.ts";
import {
  admissionRenewalDispatch,
  admissionRenewalInputs,
  runAdmissionRenewal,
} from "../src/hoopdb/ingest-admission-renewal-operator.ts";
import { ADMISSION_RENEWAL_PLAN_FILE, ADMISSION_RENEWAL_RECEIPT_FILE } from "../src/hoopdb/admission-renewal-contract.ts";

const PLAN = resolve(ADMISSION_RENEWAL_PLAN_FILE), RECEIPT = resolve(ADMISSION_RENEWAL_RECEIPT_FILE);
const write = (path: string, value: unknown) => {
  mkdirSync(dirname(path), { recursive: true });
  writeFileSync(path, JSON.stringify(value, null, 2) + "\n", { mode: 0o600 });
};
const stamp = () => ({ at: new Date().toISOString(), sourceCommit: process.env.GITHUB_SHA ?? null, credentialsPersisted: false });

/**
 * What is known about the owner transaction when reporting fails. "committed" is set only from the operator's own
 * result (its receipt says committed: true after COMMIT returned). A failure after that point must never be reported
 * as committed: false.
 */
export interface RenewalOutcome { committed: boolean }

/** Persist the plan artifact and receipt; a write failure after a known COMMIT keeps that commit state. */
export function reportRenewalResult(
  result: { plan: unknown; receipt: Record<string, unknown> },
  outcome: RenewalOutcome,
  sink: { write: (path: string, value: unknown) => void; log: (line: string) => void } = { write, log: (l) => console.log(l) },
  paths: { plan: string; receipt: string } = { plan: PLAN, receipt: RECEIPT },
  now: () => Record<string, unknown> = stamp,
): void {
  outcome.committed = result.receipt.committed === true;
  try {
    if (result.plan) sink.write(paths.plan, result.plan);
    const receipt = { ...result.receipt, ...now() };
    sink.write(paths.receipt, receipt);
    sink.log(JSON.stringify(receipt));
  } catch {
    throw Object.assign(new Error("admission_renewal_report_failed"), { code: "admission_renewal_report_failed" });
  }
}

/**
 * The fallback receipt for any thrown error. A known COMMIT is reported as committed: true with its own status, an
 * unknown COMMIT (the operator's admission_renewal_commit_unknown) as committed: null, everything else false.
 */
export function failureReceipt(code: string, mode: string | undefined, outcome: RenewalOutcome, now: () => Record<string, unknown> = stamp) {
  const committed = outcome.committed ? true : code === "admission_renewal_commit_unknown" ? null : false;
  return {
    status: committed === true ? "ADMISSION_RENEWAL_COMMITTED_REPORT_FAILED" : "ADMISSION_RENEWAL_REFUSED",
    mode: mode === "plan" || mode === "renew" || mode === "readback" ? mode : null,
    code, committed, ...now(),
  };
}

const outcome: RenewalOutcome = { committed: false };

async function main() {
  const dispatch = admissionRenewalDispatch(process.env);
  let plan: unknown;
  if (dispatch.mode === "renew") {
    try {
      plan = JSON.parse(readFileSync(PLAN, "utf8"));
    } catch {
      throw Object.assign(new Error("admission_renewal_plan"), { code: "admission_renewal_plan" });
    }
  }
  const input = admissionRenewalInputs(process.env, { plan });
  const client = releaseClient(process.env.SUPABASE_MIGRATION_OWNER_URL);
  await client.connect();
  try {
    await requireReleaseOwner(client);
    const result = await runAdmissionRenewal(client, input);
    reportRenewalResult(result as unknown as { plan: unknown; receipt: Record<string, unknown> }, outcome);
  } finally {
    await client.end().catch(() => {});
  }
}

if (import.meta.main)
  main().catch((error) => {
    const code = releaseErrorCode(error);
    const receipt = failureReceipt(code, process.env.RENEWAL_MODE, outcome);
    try {
      write(RECEIPT, receipt);
    } catch {
      // The receipt file could not be written either: the stderr line below still carries the commit state.
    }
    console.error((receipt.committed === true ? "ingest_admission_renewal_committed_report_failed " : "ingest_admission_renewal_refused ") +
      code + " committed=" + String(receipt.committed));
    process.exitCode = 1;
  });
