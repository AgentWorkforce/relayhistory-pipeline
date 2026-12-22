/**
 * The capture policy's delete gate (capture-policy.ts): only a present
 * `user_retroactive_delete: false` withdraws a caller's own delete, owners
 * and admins are exempt, and an identity without a policy (the hosted
 * signed identity, or an older relaycontrol) is unchanged. Synthetic ids only.
 */
import { describe, expect, test } from "bun:test";
import { createIngestApp, type IngestIdentity } from "../app.ts";
import { assertUserDeleteAllowed, capturePolicySince, uploadPolicyError, uploadPolicyViolation, userDeleteForbidden } from "../capture-policy.ts";
import { SELFHOST_CAPTURE_POLICY_UPLOADS_VAR, selfhostCapturePolicyUploads } from "../selfhost-config.ts";
import type { DeliverDeps } from "../deliver.ts";
import { deliveryAccount } from "../vendor/delivery/prepare.ts";
import { TENANT } from "./support.ts";

const policy = (settings: Record<string, unknown>) => ({ revision: 3, settings });

describe("userDeleteForbidden", () => {
  test("only a present false withdraws a member's delete", () => {
    expect(userDeleteForbidden({ role: "member", capturePolicy: policy({ user_retroactive_delete: false }) })).toBe(true);
    expect(userDeleteForbidden({ capturePolicy: policy({ user_retroactive_delete: false }) })).toBe(true);
    expect(userDeleteForbidden({ role: "member", capturePolicy: policy({ user_retroactive_delete: true }) })).toBe(false);
    expect(userDeleteForbidden({ role: "member", capturePolicy: policy({}) })).toBe(false);
    expect(userDeleteForbidden({ role: "member" })).toBe(false);
    expect(userDeleteForbidden({})).toBe(false);
  });

  test("owners and admins are exempt; an unknown role is not", () => {
    const forbids = policy({ user_retroactive_delete: false });
    expect(userDeleteForbidden({ role: "owner", capturePolicy: forbids })).toBe(false);
    expect(userDeleteForbidden({ role: "admin", capturePolicy: forbids })).toBe(false);
    expect(userDeleteForbidden({ role: "auditor", capturePolicy: forbids })).toBe(true);
  });

  test("assertUserDeleteAllowed throws the typed 403", () => {
    expect(() => assertUserDeleteAllowed({ role: "member", capturePolicy: policy({ user_retroactive_delete: false }) })).toThrow(
      expect.objectContaining({ code: "policy_forbids_user_delete", status: 403 }),
    );
    expect(() => assertUserDeleteAllowed({ role: "owner", capturePolicy: policy({ user_retroactive_delete: false }) })).not.toThrow();
  });
});

describe("reset under a policy that withdraws delete", () => {
  /** A ledger that fails the test if the refused reset ever reaches it. */
  const untouched = new Proxy({}, { get: () => () => { throw new Error("the ledger must not be called"); } });
  const app = (identity: IngestIdentity) =>
    createIngestApp({ identify: () => identity, deliver: { ledger: untouched, acceptanceMode: "canonical", target: {} } as unknown as DeliverDeps, log: () => {} });
  const reset = async (identity: IngestIdentity) =>
    app(identity).request("/v1/delivery/sessions/reset", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ account_id: await deliveryAccount(TENANT), request_id: "reset-1", confirmation: "DELETE ALL SESSIONS" }),
    });

  test("a member's reset is refused 403 policy_forbids_user_delete before the ledger", async () => {
    const res = await reset({ ...TENANT, scopes: ["rth:sync"], role: "member", capturePolicy: policy({ user_retroactive_delete: false }) });
    expect(res.status).toBe(403);
    expect(((await res.json()) as { error: { code: string } }).error.code).toBe("policy_forbids_user_delete");
  });
});

describe("uploadPolicyViolation", () => {
  const SINCE = Date.UTC(2026, 10, 1);
  const subject = (settings: Record<string, unknown>, sharingModeSinceMs?: number) =>
    ({ role: "owner", capturePolicy: { revision: 4, settings, ...(sharingModeSinceMs !== undefined ? { sharingModeSinceMs } : {}) } });

  test("no policy, or one that sets no key, needs no revision", () => {
    expect(uploadPolicyViolation({}, undefined)).toBeNull();
    expect(uploadPolicyViolation(subject({}), undefined)).toBeNull();
  });

  test("All-only policy accepts legacy headers while other upload restrictions still require a revision", () => {
    for (const header of [undefined, "", "0", "old-client"]) {
      expect(uploadPolicyViolation(subject({ sharing_mode: "all" }), header)).toBeNull();
      expect(uploadPolicyViolation(subject({ sharing_mode: "all", user_retroactive_delete: false }), header)).toBeNull();
    }
    for (const restriction of [{ oops_window_seconds: 60 }, { upload_control: "nobody" }, { future_upload_restriction: true }]) {
      expect(uploadPolicyViolation(subject({ sharing_mode: "all", ...restriction }), undefined)).toBe("missing");
      expect(uploadPolicyViolation(subject({ sharing_mode: "all", ...restriction }), "3")).toBe("stale");
    }
    expect(uploadPolicyViolation(subject({ sharing_mode: "new" }), undefined)).toBe("missing");
    expect(uploadPolicyViolation(subject({ sharing_mode: "selected" }), undefined)).toBe("missing");
  });

  test("a set policy needs the current revision (or newer); owners are not exempt", () => {
    const s = subject({ upload_control: "operator" });
    expect(uploadPolicyViolation(s, undefined)).toBe("missing");
    expect(uploadPolicyViolation(s, "")).toBe("missing");
    expect(uploadPolicyViolation(s, "04")).toBe("missing");
    expect(uploadPolicyViolation(s, "-4")).toBe("missing");
    expect(uploadPolicyViolation(s, "3")).toBe("stale");
    expect(uploadPolicyViolation(s, "0")).toBe("stale");
    expect(uploadPolicyViolation(s, "4")).toBeNull();
    expect(uploadPolicyViolation(s, " 5 ")).toBeNull();
  });

  test("sharing_mode new is not judged per batch any more: a predating session record is no revision violation", () => {
    const s = subject({ sharing_mode: "new" }, SINCE);
    expect(uploadPolicyViolation(s, "4")).toBeNull();
    expect(uploadPolicyViolation(s, "3")).toBe("stale");
  });

  test("enforce mode's refusal is the revision's 409 only (the per-session verdict replaced the 422)", () => {
    expect(uploadPolicyError("stale", 4)).toMatchObject({ code: "capture_policy_stale", status: 409 });
    expect(uploadPolicyError("missing", 4)).toMatchObject({ code: "capture_policy_stale", status: 409 });
  });
});

describe("capturePolicySince", () => {
  const SINCE = Date.UTC(2026, 10, 1);
  const subject = (settings: Record<string, unknown>, sharingModeSinceMs?: number) =>
    ({ role: "member", capturePolicy: { revision: 4, settings, ...(sharingModeSinceMs !== undefined ? { sharingModeSinceMs } : {}) } });
  test("the saved new-sessions time, and nothing for any other policy", () => {
    expect(capturePolicySince(subject({ sharing_mode: "new" }, SINCE))).toBe(SINCE);
    // A deployment default `new` has no saved time; an override role is served no sharing mode.
    expect(capturePolicySince(subject({ sharing_mode: "new" }))).toBeUndefined();
    expect(capturePolicySince(subject({ sharing_mode: "all" }, SINCE))).toBeUndefined();
    expect(capturePolicySince(subject({ sharing_mode: "selected" }, SINCE))).toBeUndefined();
    expect(capturePolicySince(subject({ upload_control: "user" }))).toBeUndefined();
    expect(capturePolicySince({ role: "member" })).toBeUndefined();
  });
});

describe(SELFHOST_CAPTURE_POLICY_UPLOADS_VAR, () => {
  test("report by default; enforce only when spelled exactly; anything else refuses startup", () => {
    for (const raw of [undefined, "", "report"]) expect(selfhostCapturePolicyUploads({ [SELFHOST_CAPTURE_POLICY_UPLOADS_VAR]: raw })).toBe("report");
    expect(selfhostCapturePolicyUploads({ [SELFHOST_CAPTURE_POLICY_UPLOADS_VAR]: "enforce" })).toBe("enforce");
    for (const raw of ["Enforce", "on", "true"])
      expect(() => selfhostCapturePolicyUploads({ [SELFHOST_CAPTURE_POLICY_UPLOADS_VAR]: raw })).toThrow(SELFHOST_CAPTURE_POLICY_UPLOADS_VAR);
  });
});
