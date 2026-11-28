import { Stage } from "alchemy";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import { assertStageUnfrozen } from "./adoption-freeze.ts";

/** Guard the resolved stage before constructing or acquiring any state backend. */
export function unfrozenState<A, E, R>(create: () => Layer.Layer<A, E, R>) {
  return Layer.unwrap(Effect.gen(function* () {
    assertStageUnfrozen(yield* Stage);
    return create();
  }));
}
