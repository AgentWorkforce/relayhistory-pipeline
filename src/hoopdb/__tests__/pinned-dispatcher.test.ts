/**
 * Dispatcher trust (scripts/schema-release-github.ts). isPinnedDispatcher stays HUMAN-ONLY. Only the gates of the
 * workflows Khaliq directed to run without him (backlog-ops, admission renewal, schema release, overlap/rebind, index
 * prebuild, private-ingest release) call isPinnedOrAutomationDispatcher, which also accepts the named automation
 * account. Both the actor and the triggering actor must be the SAME identity; anything else refuses.
 */
import { test, expect } from "bun:test";
import {
  AUTOMATION_PINNED_DISPATCHERS,
  isPinnedDispatcher,
  isPinnedOrAutomationDispatcher,
  isSameDispatcher,
} from "../../../scripts/schema-release-github.ts";
import { SCHEMA_RELEASE } from "../schema-release-contract.ts";

const user = (d: { login: string; id: number }) => ({ type: "User", login: d.login, id: d.id });
const run = (actor: object, triggering: object = actor) => ({ actor, triggering_actor: triggering });
const human = SCHEMA_RELEASE.dispatcher, bot = SCHEMA_RELEASE.automationDispatcher;

test("the automation identity is exactly AgentRelayBot alongside the human owner", () => {
  expect(bot).toEqual({ login: "AgentRelayBot", id: 311762608 });
  expect(AUTOMATION_PINNED_DISPATCHERS).toEqual([human, bot]);
});

test("isPinnedDispatcher stays human-only: the automation account is refused by every other gate", () => {
  expect(isPinnedDispatcher(run(user(human)))).toBe(true);
  expect(isPinnedDispatcher(run(user(bot)))).toBe(false);
});

test("isPinnedOrAutomationDispatcher accepts the human owner or the automation account, each alone", () => {
  expect(isPinnedOrAutomationDispatcher(run(user(human)))).toBe(true);
  expect(isPinnedOrAutomationDispatcher(run(user(bot)))).toBe(true);
});

test("a mixed actor/triggering pair, a wrong id or login, a Bot type or any other account refuses", () => {
  expect(isPinnedOrAutomationDispatcher(run(user(human), user(bot)))).toBe(false);
  expect(isPinnedOrAutomationDispatcher(run(user(bot), user(human)))).toBe(false);
  expect(isPinnedOrAutomationDispatcher(run({ ...user(bot), id: bot.id + 1 }))).toBe(false);
  expect(isPinnedOrAutomationDispatcher(run({ ...user(bot), login: "agentrelaybot2" }))).toBe(false);
  expect(isPinnedOrAutomationDispatcher(run({ ...user(bot), type: "Bot" }))).toBe(false);
  expect(isPinnedOrAutomationDispatcher(run({ type: "User", login: "someone", id: 42 }))).toBe(false);
  expect(isPinnedOrAutomationDispatcher({})).toBe(false);
});

test("a paired plan/census/dry/bound run must share the execute run's dispatcher identity", () => {
  expect(isSameDispatcher(run(user(human)), run(user(human)))).toBe(true);
  expect(isSameDispatcher(run(user(bot)), run(user(bot)))).toBe(true);
  // Each run alone is an accepted identity, but they differ: refused.
  expect(isSameDispatcher(run(user(bot)), run(user(human)))).toBe(false);
  expect(isSameDispatcher(run(user(human)), run(user(bot)))).toBe(false);
  // A mixed pair on either side, or an unpinned paired run, refuses.
  expect(isSameDispatcher(run(user(bot)), run(user(bot), user(human)))).toBe(false);
  expect(isSameDispatcher(run(user(bot)), run({ type: "User", login: "someone", id: 42 }))).toBe(false);
  expect(isSameDispatcher(run(user(bot)), {})).toBe(false);
});
