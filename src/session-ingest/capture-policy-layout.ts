/**
 * Where "new sessions only" verdicts and holds live (capture-policy-hold.ts), with no heavy imports, so the erasers
 * (session-erase/selfhost-eraser.ts per session, session-erase/user-erase.ts per user) plan exactly these keys:
 *
 *   <root>/<org>/capture-policy-verdict/v1/ws=<ws>/u=<user segment>/s=<session hash>/since=<ms>.json
 *   <root>/<org>/capture-policy-hold/v1/ws=<ws>/u=<user segment>/s=<session hash>/b=<batch hash>.json.zst
 *
 * `<user segment>` is upload-inbox-contract.ts userSegment (the admission user hash). `<session hash>` hashes the
 * canonical (source, session id), so ids the lossy layout encoder would merge never share a directory. A user erase
 * clears `…/u=<user>/`; a session erase clears `…/s=<session>/` under every user's directory.
 */
import { createHash } from "node:crypto";
import { layoutComponent } from "../shared/layout-component.ts";
import { userSegment } from "./upload-inbox-contract.ts";

export const VERDICT_DIR = "capture-policy-verdict";
export const HOLD_DIR = "capture-policy-hold";
export const CAPTURE_POLICY_LAYOUT = "v1";
export type CapturePolicyDir = typeof VERDICT_DIR | typeof HOLD_DIR;
const DIRS: readonly CapturePolicyDir[] = [VERDICT_DIR, HOLD_DIR];

export const sessionHash = (source: string, sessionId: string) =>
  createHash("sha256").update(JSON.stringify(["capture-policy-session-v1", source, sessionId])).digest("hex").slice(0, 32);

/** One kind's workspace directory, ending in `/`. */
export function capturePolicyWorkspaceDir(keyRoot: string, kind: CapturePolicyDir, orgId: string, workspaceId: string): string {
  return `${keyRoot}/${orgId}/${kind}/${CAPTURE_POLICY_LAYOUT}/ws=${layoutComponent(workspaceId)}/`;
}

/** One kind's directory of one user, ending in `/`. */
export function capturePolicyUserDir(keyRoot: string, kind: CapturePolicyDir, orgId: string, workspaceId: string, userId: string): string {
  return `${capturePolicyWorkspaceDir(keyRoot, kind, orgId, workspaceId)}u=${userSegment(workspaceId, userId)}/`;
}

/** One kind's directory of one user's session, ending in `/`. */
export function capturePolicySessionDir(keyRoot: string, kind: CapturePolicyDir, orgId: string, workspaceId: string, userId: string, source: string, sessionId: string): string {
  return `${capturePolicyUserDir(keyRoot, kind, orgId, workspaceId, userId)}s=${sessionHash(source, sessionId)}/`;
}

/** A user erase's prefixes: every verdict and hold of the user in the workspace. */
export function capturePolicyUserPrefixes(keyRoot: string, orgId: string, workspaceId: string, userId: string): string[] {
  return DIRS.map((kind) => capturePolicyUserDir(keyRoot, kind, orgId, workspaceId, userId));
}

/** A session erase's targets: each kind's workspace prefix, and a pattern matching this session under any user. */
export function capturePolicySessionPatterns(keyRoot: string, orgId: string, workspaceId: string, source: string, sessionId: string): { prefix: string; match: RegExp }[] {
  const s = sessionHash(source, sessionId);
  return DIRS.map((kind) => {
    const prefix = capturePolicyWorkspaceDir(keyRoot, kind, orgId, workspaceId);
    return { prefix, match: new RegExp(`^${prefix.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}u=[0-9a-f]{32}/s=${s}/.+$`) };
  });
}
