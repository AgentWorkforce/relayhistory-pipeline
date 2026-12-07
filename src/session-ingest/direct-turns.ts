/** Private HTTP contract for History's direct turn writer. */
import { AuthError } from "../session-read-api/app.ts";
import { prepareForAdmission } from "./admission-core.ts";
import {
  readBounded,
  signedBindingIdentity,
  SYNC_SCOPE,
  TURN_FENCE_CAPABILITY_PATH,
  TURN_FENCE_HEADER,
  TURN_FENCE_REGISTERED,
} from "./app.ts";
import { LedgerUnavailableError, type Ledger, type LedgerTenant } from "./ledger.ts";
import { requireOrgFenceAuthority } from "./ledger-s3.ts";
import { parseTurnBatch } from "./turns.ts";
import { checkUploadConsent, UploadConsentRequired, type UploadConsentConfig } from "./upload-consent.ts";
import { DeliveryError, MAX_DELIVERY_BYTES } from "./vendor/delivery/delivery-contracts.ts";
import type { PreparedDelivery } from "./vendor/delivery/prepare.ts";

export const DIRECT_TURNS_FLAG = "INGEST_DIRECT_TURNS_ENABLED";
export const DIRECT_TURNS_BATCH_PATH = "/v1/turns/batches";
const attestations = {
  [TURN_FENCE_HEADER]: TURN_FENCE_REGISTERED,
  "x-relay-turn-storage": "s3-canonical-v1",
};
const strictUtf8 = new TextDecoder("utf-8", { fatal: true, ignoreBOM: false });

export type DirectTurnsAcceptance = "visible" | "pending" | "superseded";

export interface DirectTurnsRuntime {
  signingKey: string;
  deliver: Parameters<typeof prepareForAdmission>[0];
  turnFence: Required<Pick<Ledger, "turnFenceCapability" | "registerTurnSessions">>;
  uploadConsent: Omit<UploadConsentConfig, "enforcement">;
  /** Check operator fencing, publication and cleanup dependencies for this tenant. */
  assertReady(tenant: LedgerTenant): Promise<void>;
  /**
   * Recheck privacy before evidence writes and order publication against both
   * fences and current consent. "visible" needs exact-revision read-back.
   * "superseded" needs proof of a newer published revision for the same turn.
   */
  accept(tenant: LedgerTenant, prepared: PreparedDelivery): Promise<DirectTurnsAcceptance>;
  nowMs?: () => number;
}

const unavailable = () => new DeliveryError("delivery_unavailable", 503, "Durable delivery is temporarily unavailable");
const invalid = () => new DeliveryError("invalid_delivery", 400, "Invalid direct turns request");

function responseError(error: unknown) {
  if (error instanceof AuthError)
    return Response.json({ error: { code: error.code, message: "Direct turns authorization required" } }, { status: error.status });
  if (error instanceof LedgerUnavailableError && error.code.startsWith("ledger_fence_authority_"))
    return Response.json({ error: { code: error.code, message: "Direct turns fence authority is unavailable" } }, { status: 503 });
  const allowed = error instanceof DeliveryError ? error : unavailable();
  const headers = error instanceof UploadConsentRequired ? { "retry-after": String(error.retryAfterSeconds) } : undefined;
  return Response.json({ error: { code: allowed.code, message: "Direct turns request refused" } }, { status: allowed.status, headers });
}

function parseBody(bytes: Uint8Array): unknown {
  try {
    return JSON.parse(strictUtf8.decode(bytes));
  } catch {
    throw invalid();
  }
}

/** The dedicated entrypoint supplies the runtime. Other routes and flag values cannot reach it. */
export async function receiveDirectTurns(
  request: Request,
  flag: string | undefined,
  runtime: () => Promise<DirectTurnsRuntime | null>,
  signal?: AbortSignal,
): Promise<Response> {
  const url = new URL(request.url);
  const probe = request.method === "GET" && url.pathname === TURN_FENCE_CAPABILITY_PATH;
  const write = request.method === "POST" && url.pathname === DIRECT_TURNS_BATCH_PATH;
  if ((!probe && !write) || url.search !== "") return new Response(null, { status: 404 });
  if (flag !== "true") return responseError(unavailable());

  try {
    const deps = await runtime();
    if (!deps) throw unavailable();
    const clock = deps.nowMs ?? Date.now;
    const receivedAt = clock();
    const identify = signedBindingIdentity(deps.signingKey, () => Math.floor(clock() / 1000));
    const encoding = request.headers.get("content-encoding");
    if (encoding !== null && encoding !== "identity") throw invalid();
    if ((probe && request.body !== null)
      || (write && (!request.body || request.headers.get("content-type") !== "application/json"))) throw invalid();
    const bytes = request.body ? await readBounded(request.body, MAX_DELIVERY_BYTES, signal) : new Uint8Array();
    const { orgId, workspaceId, userId, scopes, admission, control } = identify(request, bytes);
    if (!scopes.includes(SYNC_SCOPE) || !workspaceId.trim() || admission || control)
      throw new AuthError(403, "forbidden", "Direct turns require a workspace-bound sync identity");
    const tenant = { orgId, workspaceId, userId };
    signal?.throwIfAborted();
    const prepared = write
      ? await prepareForAdmission(deps.deliver, tenant, parseTurnBatch(parseBody(bytes), tenant), receivedAt)
      : null;

    // The Locker target carries the Worker's srv-writer identity for both
    // the canonical destination and its per-org authority markers.
    const { keyRoot, store } = deps.deliver.target;
    await requireOrgFenceAuthority(store, keyRoot, orgId);
    if (!(await deps.turnFence.turnFenceCapability())) throw unavailable();
    await deps.assertReady(tenant);
    if (!prepared) return new Response(null, { status: 204, headers: attestations });

    const consent = { ...deps.uploadConsent, enforcement: "enforce" } as const;
    await checkUploadConsent(consent, tenant, prepared.originId, prepared.records, {
      phase: "precheck", route: "turns.direct",
    });
    const sessions = new Map<string, [string, string]>();
    for (const { source, session_id } of prepared.records) {
      if (session_id === null) throw invalid();
      sessions.set(JSON.stringify([source, session_id]), [source, session_id]);
    }
    const fenced = await deps.turnFence.registerTurnSessions({ tenant, sessions: [...sessions.values()] });
    if (fenced.length > 0) throw new DeliveryError("operator_session_erased", 409, "A turn session is fenced");

    const accepted = await deps.accept(tenant, prepared);
    if (accepted !== "visible" && accepted !== "superseded") throw unavailable();
    // Publication or recovery may have blocked. Revalidate before returning its decision.
    await requireOrgFenceAuthority(store, keyRoot, orgId);
    await checkUploadConsent(consent, tenant, prepared.originId, prepared.records, { phase: "commit", route: "turns.direct" });
    signal?.throwIfAborted();
    if (accepted === "superseded")
      throw new DeliveryError("turn_revision_superseded", 409, "A newer turn revision is published");
    return Response.json(prepared.receipt, { headers: attestations });
  } catch (error) {
    return responseError(error);
  }
}
