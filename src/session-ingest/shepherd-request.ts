/** Pure wire validation shared by the ingest app. Self-host authentication stays outside the hosted worker. */
import { z } from "zod";

export const SHEPHERD_ORIGIN = "relay-events:chatgpt";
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
    schema_version: one, origin_id: z.literal(SHEPHERD_ORIGIN), generation: one,
    batch_id: z.string().regex(/^relay-shepherd:[a-f0-9]{64}$/), job_id: z.literal("cloud-history-sync"),
    destination_id: z.literal("relayhistory"), instance_id: z.literal(SHEPHERD_ORIGIN),
    account_id: z.string().regex(/^relayhistory:[0-9a-f]{64}$/), mapping_version: z.literal("relayhistory-delivery-v1"),
    records: z.tuple([z.strictObject({
      schema_version: one, revision: one, revision_id: z.string(), record_id: z.string(),
      source: z.literal("chatgpt"), session_id: session, origin_id: z.literal(SHEPHERD_ORIGIN),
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
