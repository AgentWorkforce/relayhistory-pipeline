import { test, expect } from "bun:test";
import { Stage } from "alchemy";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import { awsInvocation } from "../../../src/cli/aws.ts";
import { unfrozenState } from "../adoption-state.ts";

test("the CLI refuses the marked production stage before preflight", () => {
  for (const verb of ["up", "down", "plan"] as const) {
    expect(() => awsInvocation(verb, "aws-sessions-prod", {})).toThrow("frozen for hosted adoption");
  }
});

test("the resolved Alchemy stage gates backend construction", async () => {
  let opened = 0;
  const run = (stage: string) => Effect.runPromise(Effect.void.pipe(
    Effect.provide(unfrozenState(() => { opened++; return Layer.empty; })),
    Effect.provideService(Stage, stage),
  ));
  await expect(run("aws-sessions-prod")).rejects.toThrow("frozen for hosted adoption");
  expect(opened).toBe(0);
  await run("aws-proof");
  expect(opened).toBe(1);
});
