/**
 * The injectable provider transport for label requests. The labeller only ever sends a LabelProviderBody built by
 * src/shared/work-groups/label-request.ts; the transport adds the credential header and nothing else. Every test uses
 * a fake transport: no model call and no spend happens outside an approved deployment.
 *
 * Spend rule: once a request may have left the process, its worst case stays charged. Only a response matching an
 * entry of the closed, reviewed PROVIDER_PRE_ACCEPTANCE table for the configured provider counts as proof of
 * non-processing; a status plus an arbitrary error code or type string never does. The table is empty: no provider
 * qualifies, so every 4xx is `unknown`, as are 409 (including an idempotency conflict), 429, any 5xx, any 3xx (redirects
 * are never followed, so member summaries never reach a second origin), a timeout, a lost acknowledgement and an
 * unreadable body.
 */
import { assertDestinationUrl, destinationPolicy } from "../shared/destination-url.ts";
import type { LabelProviderBody } from "../shared/work-groups/label-request.ts";

/** Readback evidence: the provider's own request/response handle, when it returned one. */
export type ProviderRef = string | null;

export type LabelTransportResult =
  | { kind: "ok"; outputText: string; usage: { inputTokens: number; outputTokens: number }; providerRef: ProviderRef }
  | { kind: "not_processed"; providerRef: ProviderRef }
  | { kind: "unknown"; providerRef: ProviderRef };

/** An authoritative readback of an earlier send: completed with usage, or still unresolved (stays charged). */
export type LabelReadback = { kind: "completed"; usage: { inputTokens: number; outputTokens: number } } | { kind: "unresolved" };

export interface LabelTransport {
  send(body: LabelProviderBody, opts: { idempotencyKey: string; timeoutMs: number }): Promise<LabelTransportResult>;
  /** Optional unknown-reconciliation: only a provider-authoritative completion may settle an unknown reservation. */
  readback?(ref: { requestId: string; providerRef: ProviderRef }): Promise<LabelReadback>;
}

/**
 * A provider-specific, documented proof that a response was refused before acceptance. Each entry must cite the
 * provider's documentation and match an exact status, header and body shape; it is added only through review.
 */
export interface PreAcceptanceProof {
  provider: string;
  documentation: string;
  matches(response: { status: number; headers: Headers; body: unknown }): boolean;
}
/** The closed, reviewed table. Empty: no configured provider qualifies, so no post-send response ever releases spend. */
export const PROVIDER_PRE_ACCEPTANCE: readonly PreAcceptanceProof[] = Object.freeze([]);
const REF = /^[A-Za-z0-9._:-]{1,256}$/u;
const ref = (value: unknown): ProviderRef => (typeof value === "string" && REF.test(value) ? value : null);

/** OpenAI-compatible Responses API (`<base>/responses`). The idempotency key is a fresh request id, never tenant data. */
export function responsesLabelTransport(
  env: Record<string, string | undefined>,
  fetchImpl: typeof fetch = fetch,
  opts: { provider?: string; proofs?: readonly PreAcceptanceProof[] } = {},
): LabelTransport | null {
  const proofs = (opts.proofs ?? PROVIDER_PRE_ACCEPTANCE).filter((proof) => opts.provider !== undefined && proof.provider === opts.provider);
  const key = env.OPENAI_API_KEY?.trim();
  if (!key || key.endsWith("-disabled")) return null;
  const base = assertDestinationUrl("OPENAI_BASE_URL", env.OPENAI_BASE_URL?.trim() || "https://api.openai.com/v1",
    destinationPolicy(env));
  const url = new URL(`${base.pathname.replace(/\/$/u, "")}/responses`, base);
  return {
    async send(body, opts) {
      const abort = new AbortController();
      const timer = setTimeout(() => abort.abort(), opts.timeoutMs);
      let providerRef: ProviderRef = null;
      try {
        const response = await fetchImpl(url, {
          method: "POST",
          headers: { authorization: `Bearer ${key}`, "content-type": "application/json", "idempotency-key": opts.idempotencyKey },
          body: JSON.stringify(body),
          signal: abort.signal,
          // Never follow a redirect: a 3xx is reported back unfollowed and treated as unknown (charged).
          redirect: "manual",
        });
        providerRef = ref(response.headers.get("x-request-id"));
        if (response.type === "opaqueredirect" || (response.status >= 300 && response.status < 400) || response.status === 0)
          return { kind: "unknown", providerRef };
        let parsed: any;
        try { parsed = await response.json(); } catch { return { kind: "unknown", providerRef }; }
        providerRef = ref(parsed?.id) ?? providerRef;
        if (!response.ok) {
          const proved = response.status >= 400 && response.status < 500 &&
            proofs.some((proof) => proof.matches({ status: response.status, headers: response.headers, body: parsed }));
          return proved ? { kind: "not_processed", providerRef } : { kind: "unknown", providerRef };
        }
        const text = typeof parsed?.output_text === "string" ? parsed.output_text
          : (parsed?.output ?? []).flatMap((item: any) => item?.content ?? []).find((c: any) => c?.type === "output_text")?.text;
        const input = parsed?.usage?.input_tokens;
        const output = parsed?.usage?.output_tokens;
        if (typeof text !== "string" || !Number.isSafeInteger(input) || !Number.isSafeInteger(output)) return { kind: "unknown", providerRef };
        return { kind: "ok", outputText: text, usage: { inputTokens: input, outputTokens: output }, providerRef };
      } catch {
        // Network failure, abort on the duration bound, or a lost acknowledgement: it may have been processed.
        return { kind: "unknown", providerRef };
      } finally {
        clearTimeout(timer);
      }
    },
    // No provider readback endpoint is used: unknown reservations stay charged until an operator readback settles them.
  };
}
