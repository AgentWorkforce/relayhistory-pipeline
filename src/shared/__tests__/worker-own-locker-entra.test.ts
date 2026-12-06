/**
 * A no-stage worker that reads the Locker only through its Node store (session-brief, the coordination advisor) runs
 * on an Entra Azure Locker (workload identity, no key: Shared Key may be disabled); a vendored-route worker is refused.
 */
import { afterEach, beforeEach, expect, test } from "bun:test";
import { workerBindings } from "../worker.ts";

const ENTRA = {
  LOCKER_PROVIDER: "azure", LOCKER_BUCKET: "sessions", LOCKER_AZURE_ACCOUNT: "acct", LOCKER_AZURE_AUTH: "workload-identity",
  AZURE_FEDERATED_TOKEN_FILE: "/var/run/secrets/azure/tokens/azure-identity-token", AZURE_CLIENT_ID: "00000000-1111-2222-3333-444444444444",
  AZURE_TENANT_ID: "tenant-guid-like", PIPELINE_KEY_PREFIX: "96bulls", PIPELINE_ORG_FROM_PREFIX: "true",
};
let saved: NodeJS.ProcessEnv;
beforeEach(() => { saved = { ...process.env }; for (const k of Object.keys(process.env)) if (/^(LOCKER_|AZURE_|PIPELINE_|TENANT_)/.test(k)) delete process.env[k]; Object.assign(process.env, ENTRA); });
afterEach(() => { for (const k of Object.keys(process.env)) delete process.env[k]; Object.assign(process.env, saved); });

test("session-brief / advisor shape (no stage, ownLocker) is admitted on workload identity, with no raw Locker binding", () => {
  const bound = workerBindings({ stages: [], ownLocker: true });
  expect(Object.keys(bound).some((k) => k.startsWith("PIPELINE_RAW_"))).toBe(false);
});

test("a no-stage worker WITHOUT ownLocker is refused in plain words (it would read the vendored routes)", () => {
  expect(() => workerBindings({ stages: [] })).toThrow("workload-identity credential is not available to the vendored pipeline routes");
});
