import { test, expect } from "bun:test";
import { copyFileSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { Stage } from "alchemy";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

test("the checkout marker gates the CLI and resolved backend before preflight or acquisition", async () => {
  // Put the isolated module tree beside the test so it resolves the same dependencies.
  const fixture = mkdtempSync(join(import.meta.dir, ".adoption-test-"));
  try {
    for (const file of ["src/cli/aws.ts", "stacks/aws/deploy-guard.ts", "stacks/aws/adoption-freeze.ts", "stacks/aws/adoption-state.ts"]) {
      const dest = join(fixture, file);
      mkdirSync(dirname(dest), { recursive: true });
      copyFileSync(join(import.meta.dir, "../../..", file), dest);
    }
    const { awsInvocation }: typeof import("../../../src/cli/aws.ts") = await import(join(fixture, "src/cli/aws.ts"));
    const { unfrozenState }: typeof import("../adoption-state.ts") = await import(join(fixture, "stacks/aws/adoption-state.ts"));
    let opened = 0;
    const run = (stage: string) => Effect.runPromise(Effect.void.pipe(
      Effect.provide(unfrozenState(() => { opened++; return Layer.empty; })),
      Effect.provideService(Stage, stage),
    ));
    const prod = "aws-sessions-prod";
    expect(() => awsInvocation("plan", prod, {})).toThrow("CONFIRM_ACCOUNT");
    await run(prod);
    expect(opened).toBe(1);
    const marker = join(fixture, "deploy/freeze/sessions-prod");
    mkdirSync(dirname(marker), { recursive: true });
    writeFileSync(marker, "fixture");
    for (const verb of ["up", "down", "plan"] as const) {
      expect(() => awsInvocation(verb, prod, {})).toThrow("frozen for hosted adoption");
    }
    await expect(run(prod)).rejects.toThrow("frozen for hosted adoption");
    expect(opened).toBe(1);
    await run("aws-proof");
    expect(opened).toBe(2);
  } finally {
    rmSync(fixture, { recursive: true, force: true });
  }
});
