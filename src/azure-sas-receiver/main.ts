/** Fixed local sidecar interface. No token-bearing argv/env or cloud acquisition. */
import { exact, need, profileFromEnv, strictJson } from "./protocol.ts";
import { bounded, controlRequest, directories, retentionGuard, startReceiver } from "./server.ts";

try {
  need(process.argv.length <= 3);
  const mode = process.argv[2] ?? "serve";
  need(["init", "serve", "health", "ready", "status", "submit"].includes(mode));
  retentionGuard();
  const config = profileFromEnv(process.env);
  if (mode === "init") { directories(undefined, undefined, true); }
  else if (mode === "serve") {
    directories(); const server = await startReceiver(config);
    let closing = false;
    for (const signal of ["SIGTERM", "SIGINT"] as const) process.on(signal, () => {
      if (!closing) { closing = true; void server.close().then(() => process.exit(0), () => process.exit(1)); }
    });
  } else {
    directories();
    if (mode === "submit") {
      const frame = strictJson(await bounded(process.stdin));
      const result = await controlRequest(frame); console.log(JSON.stringify(result));
    } else {
      const result = exact(await controlRequest({ op: "status", uid: config.uid }),
        ["schema", "uid", "subscriptionId", "account", "container", "permissions", "maxMinutes", "pending", "requestId", "expiresAt", "ready"]);
      if (mode === "ready") need(result.ready === true);
      console.log(JSON.stringify(mode === "status" ? result : { healthy: true }));
    }
  }
} catch { console.error("azure_sas_receiver_refused"); process.exit(1); }
