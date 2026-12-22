/** Validate at config parse and at the verifier boundary. Never reuse the general Control credential. */
export function shepherdSecret(env: NodeJS.ProcessEnv, introspectSecret: string): string {
  const name = "RELAYHISTORY_SELFHOST_SHEPHERD_SECRET";
  const secret = env[name]?.trim();
  // A single printable ASCII token keeps the byte count and HTTP Authorization value identical.
  if (!secret || !/^[!-~]{32,}$/.test(secret) || secret === introspectSecret.trim()) {
    throw new Error(`${name} must be at least 32 printable ASCII bytes without spaces and distinct from RELAYCONTROL_INTROSPECT_SECRET`);
  }
  return secret;
}
