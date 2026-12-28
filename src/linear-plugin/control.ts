import { LINEAR_PLUGIN_PATH, controlBearer, protocol, tenant, type Input, type Operation, type Output, type Tenant } from "./contract.ts";

import { z } from "zod";

export const ERASE_REWRITE_REQUIRES_DELETE = "linear_plugin_erase_rewrite_requires_delete";
export class LinearControlHttpError extends Error {
  constructor(readonly status: number, readonly code?: string) { super(`linear_control_http_${status}`); }
}

export interface LinearControl {
  call<K extends Operation>(operation: K, input: Input<K>): Promise<Output<K>>;
}

export function linearControl(opts: {
  origin: string;
  scope: Tenant;
  bearer: () => string;
  fetcher?: typeof globalThis.fetch;
}): LinearControl {
  const origin = new URL(opts.origin);
  if (origin.protocol !== "https:" || origin.username || origin.password || origin.pathname !== "/" || origin.search || origin.hash)
    throw new Error("linear_control_origin_invalid");
  const scope = tenant.parse(opts.scope);
  const send = opts.fetcher ?? globalThis.fetch;
  return {
    async call<K extends Operation>(operation: K, input: Input<K>): Promise<Output<K>> {
      const definition = protocol[operation];
      const payload = definition.input.parse(input);
      const bearer = controlBearer.parse(opts.bearer());
      const verifiesUpstream = operation === "publishSuggestion" || operation === "createComment" || operation === "deleteComment";
      const signal = AbortSignal.timeout(verifiesUpstream ? 30_000 : 10_000);
      const response = await send(new URL(`${LINEAR_PLUGIN_PATH}/${operation}`, origin), {
        method: "POST", headers: { Authorization: `Bearer ${bearer}`, "Content-Type": "application/json" },
        body: JSON.stringify({ scope, input: payload }), redirect: "error", signal,
      });
      if (!response.ok && response.status !== 409) {
        await response.body?.cancel();
        throw new LinearControlHttpError(response.status);
      }
      if (!response.body) throw new Error("linear_control_empty_response");
      const reader = response.body.getReader();
      const decoder = new TextDecoder("utf-8", { fatal: true });
      let body = "";
      let bytes = 0;
      try {
        for (;;) {
          const chunk = await reader.read();
          if (chunk.done) break;
          bytes += chunk.value.byteLength;
          if (bytes > 128_000) throw new Error("linear_control_response_too_large");
          body += decoder.decode(chunk.value, { stream: true });
        }
        body += decoder.decode();
      } finally {
        await reader.cancel();
      }
      if (!response.ok) {
        let code: string | undefined;
        try { code = z.object({ error: z.literal(ERASE_REWRITE_REQUIRES_DELETE) }).parse(JSON.parse(body)).error; }
        catch { /* Other failures retain only their HTTP status. */ }
        throw new LinearControlHttpError(response.status, code);
      }
      return definition.output.parse(JSON.parse(body)) as Output<K>;
    },
  };
}
