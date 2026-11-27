/** Consumer invocation for the T5 synthetic project-summary fixture.
 *
 *   bun run src/canonical-project-events/project-summary-fixture-cli.ts
 *
 * Prints the machine-readable receipt as one JSON line and exits 1 if any check
 * fails. Synthetic and in memory only: it reads no environment, file, database or
 * network, and deploys, dispatches or activates nothing.
 */
import { runFixture } from "./project-summary-fixture.ts";

const receipt = runFixture();
process.stdout.write(`${JSON.stringify(receipt)}\n`);
if (!receipt.pass) process.exit(1);
