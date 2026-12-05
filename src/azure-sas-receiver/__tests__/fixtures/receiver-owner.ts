/** Public-path-only subprocess for Linux kernel ownership/crash tests. */
import { startReceiver } from "../../server.ts";
import { config } from "../fixtures.ts";
const server = await startReceiver(config, { control: process.argv[2]!, lease: process.argv[3]! });
console.log("OWNED");
process.on("SIGTERM", () => { void server.close().then(() => process.exit(0)); });
