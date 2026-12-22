/** Self-host only. A single-use grant is never a Desktop or machine credential. */
import { ingestControlFetch } from "./selfhost-control-transport.ts";
import { shepherdSecret } from "./shepherd-secret.ts";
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

export function shepherdVerifier(config: SelfhostAuthConfig, env: NodeJS.ProcessEnv, fetcher?: typeof fetch) {
  const send = ingestControlFetch(config.introspectUrl, env, fetcher);
  const secret = shepherdSecret(env, config.introspectSecret);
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
        headers: { authorization: "Bearer " + secret, "content-type": "application/json", accept: "application/json" },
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
