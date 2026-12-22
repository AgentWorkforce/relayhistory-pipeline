/** Self-host only. A single-use grant is never a Desktop or machine credential. */
import { z } from "zod";
import { isWorkspaceId, normalizedAudience, introspectEndpoint, parseCapturePolicy, readCapped, RELAYCONTROL_MAX_RESPONSE_BYTES } from "@rhc/auth/relaycontrol.ts";
import { assertDestinationUrl, destinationPolicy } from "../shared/destination-url.ts";
import { AuthError } from "../session-read-api/app.ts";
import { MAX_DELIVERY_BYTES } from "./vendor/delivery/delivery-contracts.ts";
import type { IngestIdentity } from "./app.ts";
import type { SelfhostAuthConfig } from "./selfhost-auth.ts";

const id = z.string().regex(/^[A-Za-z0-9_-]{1,128}$/);
const admission = z.strictObject({
  active: z.literal(true), scope: z.literal("shepherd:batch"),
  sub: id, org: id, workspace: z.string().refine(isWorkspaceId), role: z.enum(["owner", "admin", "member"]),
  aud: z.string(), exp: z.int().positive(), capture_policy: z.unknown(),
  sha256: z.string().regex(/^[0-9a-f]{64}$/), bytes: z.int().positive().max(MAX_DELIVERY_BYTES),
});

export function shepherdVerifier(config: SelfhostAuthConfig, env: NodeJS.ProcessEnv, send: typeof fetch = fetch) {
  const endpoint = new URL("shepherd-history-introspect", introspectEndpoint(config.introspectUrl)).href;
  assertDestinationUrl("RELAYCONTROL_INTROSPECT_URL", endpoint, destinationPolicy(env));
  return async (token: string): Promise<IngestIdentity> => {
    const invalid = () => new AuthError(401, "invalid_token", "invalid or expired token");
    if (!/^sh_hb_[A-Za-z0-9_-]{43}$/.test(token)) throw invalid();
    let body;
    try {
      // Control atomically consumes this grant. Never cache or coalesce concurrent calls.
      const response = await send(endpoint, {
        method: "POST", redirect: "manual", signal: AbortSignal.timeout(5000),
        headers: { authorization: "Bearer " + config.introspectSecret, "content-type": "application/json", accept: "application/json" },
        body: JSON.stringify({ token, aud: config.origin }),
      });
      if (response.status !== 200) {
        await response.body?.cancel();
        throw new Error();
      }
      const value = JSON.parse(await readCapped(response, RELAYCONTROL_MAX_RESPONSE_BYTES) ?? "null");
      if (value?.active === false) throw invalid();
      body = admission.parse(value);
    } catch (error) {
      if (error instanceof AuthError) throw error;
      throw new AuthError(503, "relaycontrol_unavailable", "token introspection is unavailable");
    }
    const now = Math.floor(Date.now() / 1000);
    const audience = normalizedAudience(body.aud);
    if (!audience || audience !== normalizedAudience(config.origin) || body.exp <= now || body.exp > now + 60) throw invalid();
    const capturePolicy = parseCapturePolicy(body.capture_policy);
    if (!capturePolicy) throw new AuthError(503, "relaycontrol_unavailable", "token introspection is unavailable");
    return {
      userId: body.sub, orgId: body.org, workspaceId: body.workspace, role: body.role, capturePolicy,
      scopes: [body.scope], shepherdBatch: { sha256: body.sha256, bytes: body.bytes, exp: body.exp },
    };
  };
}

const origin = "relay-events:chatgpt";
const one = z.literal(1);
const session = z.string().regex(/^chatgpt-[a-f0-9]{64}$/);
const text = z.string().refine(s => !s.includes("\0") && Buffer.byteLength(s) <= 16384);
const shared = {
  ts_ms: z.int().nonnegative(), source_event_id: z.string().regex(/^relay-(received|sent|tool|note):[0-9a-f]{64}$/),
  envelope_record_json: z.string().max(128),
};
const message = { ...shared, message_id: z.string(), text };
const payload = z.union([
  z.strictObject({ ...shared, envelope_type: z.literal("relay_message"), prompt: text }),
  z.strictObject({ ...message, envelope_type: z.enum(["relay_message","shepherd_decision","shepherd_handoff"]),
    role: z.literal("assistant") }),
  z.strictObject({ ...message, envelope_type: z.literal("tool_result"), role: z.literal("tool_result"),
    tool_name: z.enum(["send_relay_message","get_relay_message_status","get_event","get_recent_events",
      "list_relay_agents","get_relay_agent_card","relay_events_status","shepherd_status","shepherd_ledger",
      "shepherd_memory","shepherd_worker","shepherd_report","shepherd_evidence","shepherd_changes","shepherd_github"]) }),
]);
const request = z.strictObject({
  protocolVersion: one,
  batch: z.strictObject({
    schema_version: one, origin_id: z.literal(origin), generation: one,
    batch_id: z.string().regex(/^relay-shepherd:[a-f0-9]{64}$/), job_id: z.literal("cloud-history-sync"),
    destination_id: z.literal("relayhistory"), instance_id: z.literal(origin),
    account_id: z.string().regex(/^relayhistory:[0-9a-f]{64}$/), mapping_version: z.literal("relayhistory-delivery-v1"),
    records: z.tuple([z.strictObject({
      schema_version: one, revision: one, revision_id: z.string(), record_id: z.string(),
      source: z.literal("chatgpt"), session_id: session, origin_id: z.literal(origin),
      operation: z.literal("upsert"), kind: z.enum(["history","session_event"]), payload,
    })]),
  }),
});

// Validate before the generic parser can normalize away unknown properties.
// Control verifies message provenance and scrubs prose before issuing the grant.
export function validShepherdRequest(input: unknown): boolean {
  const result = request.safeParse(input);
  if (!result.success) return false;
  const [r] = result.data.batch.records;
  const p = r.payload;
  const id = "chatgpt:" + r.session_id + ":" + p.source_event_id;
  if (r.record_id !== id || r.revision_id !== id + ":1") return false;
  if ("prompt" in p) return r.kind === "history" && p.source_event_id.startsWith("relay-received:")
    && p.envelope_record_json === JSON.stringify({connector:"chatgpt",direction:"received"});
  if (r.kind !== "session_event" || p.message_id !== p.source_event_id) return false;
  if (p.envelope_type === "tool_result") {
    const prefix = p.tool_name === "send_relay_message" ? "relay-sent:" : "relay-tool:";
    if (!p.source_event_id.startsWith(prefix)) return false;
    try {
      const {status, durationMs} = JSON.parse(p.envelope_record_json);
      return (status === "ok" || status === "error") && Number.isSafeInteger(durationMs) && durationMs >= 0
        && p.envelope_record_json === JSON.stringify({status,durationMs}) && p.text === p.tool_name + ": " + status;
    } catch { return false; }
  }
  const direction = p.envelope_type === "relay_message" ? "sent" : "note";
  return p.source_event_id.startsWith("relay-" + direction + ":")
    && p.envelope_record_json === JSON.stringify({connector:"chatgpt",direction});
}
