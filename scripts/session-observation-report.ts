/** Read-only, credential-free report: stdin is a JSON array of observation responses. */
import { parseObservationReports } from "../src/session-read-api/observation-rollup-input.ts";
import { ObservationInputError, rollupObservations } from "../src/session-read-api/session-observation.ts";

async function main() {
  const chunks: Uint8Array[] = [];
  let bytes = 0;
  for await (const chunk of process.stdin) {
    const data = Buffer.from(chunk);
    bytes += data.length;
    if (bytes > 64 * 1024 * 1024) throw new ObservationInputError("reports_bytes_bound");
    chunks.push(data);
  }
  let value: unknown;
  try { value = JSON.parse(Buffer.concat(chunks).toString("utf8")); }
  catch { throw new ObservationInputError("reports_json_invalid"); }
  const report = rollupObservations(parseObservationReports(value));
  process.stdout.write(JSON.stringify(report) + "\n");
}

if (import.meta.main) main().catch(error => {
  // Do not print input, identifiers, paths, tokens or Zod's original values.
  process.stderr.write(JSON.stringify({ error: error instanceof ObservationInputError ? error.message : "report_failed" }) + "\n");
  process.exitCode = 1;
});
