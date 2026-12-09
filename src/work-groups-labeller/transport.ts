/**
 * The injectable provider transport for label requests. The labeller only ever sends a LabelProviderBody built by
 * src/shared/work-groups/label-request.ts; the transport adds the credential header and nothing else. Every test uses
 * a fake transport: no model call and no spend happens outside an approved deployment.
 */
import { assertDestinationUrl, destinationPolicy } from "../shared/destination-url.ts";
import type { LabelProviderBody } from "../shared/work-groups/label-request.ts";

/**
 * ok: the provider answered with output text and usage.
 * not_processed: the request provably did not reach processing (a refusal before acceptance), so nothing is charged.
 * unknown: anything else (timeout, lost acknowledgement, 5xx): the worst case stays charged until readback.
 */
export type LabelTransportResult =
  | { kind: "ok"; outputText: string; usage: { inputTokens: number; outputTokens: number }; responseId: string | null }
  | { kind: "not_processed" }
  | { kind: "unknown" };

export interface LabelTransport {
  send(body: LabelProviderBody, opts: { idempotencyKey: string; signal?: AbortSignal }): Promise<LabelTransportResult>;
}

const NOT_PROCESSED = new Set([400, 401, 403, 404, 409, 413, 415, 422, 429]);

/** OpenAI-compatible Responses API (`<base>/responses`). The idempotency key is a fresh request id, never tenant data. */
export function responsesLabelTransport(env: Record<string, string | undefined>, fetchImpl: typeof fetch = fetch): LabelTransport | null {
  const key = env.OPENAI_API_KEY?.trim();
  if (!key || key.endsWith("-disabled")) return null;
  const base = assertDestinationUrl("OPENAI_BASE_URL", env.OPENAI_BASE_URL?.trim() || "https://api.openai.com/v1",
    destinationPolicy(env));
  const url = new URL(`${base.pathname.replace(/\/$/u, "")}/responses`, base);
  return {
    async send(body, opts) {
      let response: Response;
      try {
        response = await fetchImpl(url, {
          method: "POST",
          headers: { authorization: `Bearer ${key}`, "content-type": "application/json", "idempotency-key": opts.idempotencyKey },
          body: JSON.stringify(body),
          ...(opts.signal ? { signal: opts.signal } : {}),
        });
      } catch {
        return { kind: "unknown" };
      }
      if (NOT_PROCESSED.has(response.status)) return { kind: "not_processed" };
      if (!response.ok) return { kind: "unknown" };
      let parsed: any;
      try { parsed = await response.json(); } catch { return { kind: "unknown" }; }
      const text = typeof parsed?.output_text === "string" ? parsed.output_text
        : (parsed?.output ?? []).flatMap((item: any) => item?.content ?? []).find((c: any) => c?.type === "output_text")?.text;
      const input = parsed?.usage?.input_tokens;
      const output = parsed?.usage?.output_tokens;
      if (typeof text !== "string" || !Number.isSafeInteger(input) || !Number.isSafeInteger(output)) return { kind: "unknown" };
      return { kind: "ok", outputText: text, usage: { inputTokens: input, outputTokens: output },
        responseId: typeof parsed?.id === "string" ? parsed.id : null };
    },
  };
}
