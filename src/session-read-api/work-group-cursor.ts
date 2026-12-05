import { createCipheriv, createDecipheriv, randomBytes } from "node:crypto";
import type { WorkGroupCursorBinding } from "../shared/work-groups/index.ts";

export class StaleWorkGroupCursor extends Error {}
export class WorkGroupCursorUnavailable extends Error {}

interface Continuation {
  binding: WorkGroupCursorBinding;
  position: number;
  expires: number;
}

export interface WorkGroupCursorProvider {
  seal(value: Continuation): string;
  open(token: string): Continuation;
}

/** Supply the same dedicated 256-bit cursor key to each replica through the composition layer. */
export function authenticatedWorkGroupCursors(dedicatedKey: Uint8Array): WorkGroupCursorProvider {
  if (dedicatedKey.length !== 32) throw new Error("work-group cursor key must be 32 bytes");
  const key = Buffer.from(dedicatedKey);
  const context = Buffer.from("session-intel-work-groups/1:cursor");
  return {
    seal(value) {
      const iv = randomBytes(12);
      const cipher = createCipheriv("aes-256-gcm", key, iv);
      cipher.setAAD(context);
      const ciphertext = Buffer.concat([cipher.update(JSON.stringify(value), "utf8"), cipher.final()]);
      return Buffer.concat([iv, cipher.getAuthTag(), ciphertext]).toString("base64url");
    },
    open(token) {
      try {
        if (token.length > 8192 || !/^[A-Za-z0-9_-]+$/.test(token)) throw new StaleWorkGroupCursor();
        const bytes = Buffer.from(token, "base64url");
        if (bytes.length <= 28 || bytes.toString("base64url") !== token) throw new StaleWorkGroupCursor();
        const cipher = createDecipheriv("aes-256-gcm", key, bytes.subarray(0, 12));
        cipher.setAAD(context);
        cipher.setAuthTag(bytes.subarray(12, 28));
        const clear = Buffer.concat([cipher.update(bytes.subarray(28)), cipher.final()]);
        const parsed: Continuation = JSON.parse(clear.toString("utf8"));
        if (!Number.isSafeInteger(parsed.position) || parsed.position <= 0 || !Number.isSafeInteger(parsed.expires) ||
            !Number.isFinite(Date.parse(parsed.binding.asOf))) throw new StaleWorkGroupCursor();
        return parsed;
      } catch {
        throw new StaleWorkGroupCursor();
      }
    },
  };
}
