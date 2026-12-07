/**
 * The pinned dispatchers (scripts/schema-release-github.ts isPinnedDispatcher): the human owner and the named
 * automation account. Both actor and triggering actor must be the SAME pinned identity; anything else refuses.
 */
import { test, expect } from "bun:test";
import { isPinnedDispatcher, PINNED_DISPATCHERS } from "../../../scripts/schema-release-github.ts";
import { SCHEMA_RELEASE } from "../schema-release-contract.ts";

const user = (d: { login: string; id: number }) => ({ type: "User", login: d.login, id: d.id });
const run = (actor: object, triggering: object = actor) => ({ actor, triggering_actor: triggering });
const human = SCHEMA_RELEASE.dispatcher, bot = SCHEMA_RELEASE.automationDispatcher;

test("exactly two pinned dispatchers: the human owner and the automation account", () => {
  expect(PINNED_DISPATCHERS).toEqual([human, bot]);
  expect(bot).toEqual({ login: "AgentRelayBot", id: 311762608 });
});

test("the human owner and the automation account each pass alone", () => {
  expect(isPinnedDispatcher(run(user(human)))).toBe(true);
  expect(isPinnedDispatcher(run(user(bot)))).toBe(true);
});

test("a mixed actor/triggering pair, a wrong id, a wrong login, a Bot type or any other account refuses", () => {
  expect(isPinnedDispatcher(run(user(human), user(bot)))).toBe(false);
  expect(isPinnedDispatcher(run(user(bot), user(human)))).toBe(false);
  expect(isPinnedDispatcher(run({ ...user(bot), id: bot.id + 1 }))).toBe(false);
  expect(isPinnedDispatcher(run({ ...user(bot), login: "agentrelaybot2" }))).toBe(false);
  expect(isPinnedDispatcher(run({ ...user(bot), type: "Bot" }))).toBe(false);
  expect(isPinnedDispatcher(run({ type: "User", login: "someone", id: 42 }))).toBe(false);
  expect(isPinnedDispatcher({})).toBe(false);
});

test("an explicit dispatcher checks only that identity", () => {
  expect(isPinnedDispatcher(run(user(bot)), human)).toBe(false);
  expect(isPinnedDispatcher(run(user(human)), human)).toBe(true);
});
