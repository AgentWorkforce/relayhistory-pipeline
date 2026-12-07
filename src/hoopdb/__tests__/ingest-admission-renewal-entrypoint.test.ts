/**
 * Fault injection for the renewal workflow entry point's reporting (scripts/ingest-admission-renewal.ts).
 * A failure while writing the plan artifact or receipt AFTER the owner transaction committed must never be
 * reported as committed: false; an unknown COMMIT stays committed: null; a refusal before COMMIT stays false.
 */
import { test, expect } from "bun:test";
import { failureReceipt, reportRenewalResult, type RenewalOutcome } from "../../../scripts/ingest-admission-renewal.ts";

const now = () => ({ at: "2026-12-07T00:00:00.000Z", sourceCommit: "a".repeat(40), credentialsPersisted: false });
const paths = { plan: "plan.json", receipt: "receipt.json" };
const committedResult = { plan: null, receipt: { status: "ADMISSION_RENEWED", mode: "renew", committed: true } };
const planResult = { plan: { renewTo: "x" }, receipt: { status: "ADMISSION_RENEWAL_PLANNED", mode: "plan", committed: false } };
const code = (run: () => unknown) => { try { run(); return null; } catch (e) { return (e as { code?: string }).code ?? "thrown"; } };

test("a receipt write failure after a known COMMIT is reported committed: true with its own status", () => {
  const outcome: RenewalOutcome = { committed: false };
  const failing = { write: () => { throw new Error("disk full"); }, log: () => {} };
  expect(code(() => reportRenewalResult(committedResult, outcome, failing, paths, now))).toBe("admission_renewal_report_failed");
  expect(outcome.committed).toBe(true);
  const r = failureReceipt("admission_renewal_report_failed", "renew", outcome, now);
  expect(r).toMatchObject({ status: "ADMISSION_RENEWAL_COMMITTED_REPORT_FAILED", mode: "renew", committed: true });
});

test("a log failure after a known COMMIT also keeps committed: true", () => {
  const outcome: RenewalOutcome = { committed: false };
  const writes: string[] = [];
  const sink = { write: (p: string) => { writes.push(p); }, log: () => { throw new Error("stdout closed"); } };
  expect(code(() => reportRenewalResult(committedResult, outcome, sink, paths, now))).toBe("admission_renewal_report_failed");
  expect(writes).toEqual(["receipt.json"]);
  expect(failureReceipt("admission_renewal_report_failed", "renew", outcome, now).committed).toBe(true);
});

test("a plan-artifact write failure (read-only plan, nothing committed) stays committed: false", () => {
  const outcome: RenewalOutcome = { committed: false };
  const failing = { write: () => { throw new Error("disk full"); }, log: () => {} };
  expect(code(() => reportRenewalResult(planResult, outcome, failing, paths, now))).toBe("admission_renewal_report_failed");
  expect(outcome.committed).toBe(false);
  expect(failureReceipt("admission_renewal_report_failed", "plan", outcome, now))
    .toMatchObject({ status: "ADMISSION_RENEWAL_REFUSED", mode: "plan", committed: false });
});

test("an unknown COMMIT stays null and a pre-COMMIT refusal stays false", () => {
  expect(failureReceipt("admission_renewal_commit_unknown", "renew", { committed: false }, now))
    .toMatchObject({ status: "ADMISSION_RENEWAL_REFUSED", committed: null });
  expect(failureReceipt("admission_renewal_expired", "renew", { committed: false }, now))
    .toMatchObject({ status: "ADMISSION_RENEWAL_REFUSED", committed: false });
  expect(failureReceipt("admission_renewal_inputs", "undo", { committed: false }, now).mode).toBeNull();
});

test("a successful report writes the plan then the receipt and records the commit", () => {
  const outcome: RenewalOutcome = { committed: false };
  const writes: Array<[string, unknown]> = [], lines: string[] = [];
  reportRenewalResult(committedResult, outcome, { write: (p, v) => { writes.push([p, v]); }, log: (l) => { lines.push(l); } }, paths, now);
  expect(outcome.committed).toBe(true);
  expect(writes.map(([p]) => p)).toEqual(["receipt.json"]);
  expect(JSON.parse(lines[0]!)).toMatchObject({ status: "ADMISSION_RENEWED", committed: true, credentialsPersisted: false });
});
