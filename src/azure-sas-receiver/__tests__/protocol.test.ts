import { expect, test } from "bun:test";
import { seal } from "../envelope.ts";
import { ReceiverState, profile, profileFromEnv, strictJson, timestamp, type Profile } from "../protocol.ts";

import { config, at, credential, prepared } from "./fixtures.ts";

test("strict bounded UTF8 JSON refuses duplicate escaped keys, nested duplicates, depth and extras", () => {
  for (const b of [Buffer.from('{"op":1,"\\u006fp":2}'), Buffer.from('{"envelope":{"v":1,"v":2}}'), Buffer.from([0xff]), Buffer.alloc(32769), Buffer.from('['.repeat(10) + '0' + ']'.repeat(10))]) expect(() => strictJson(b)).toThrow();
  expect(strictJson(Buffer.from(' { "a": [1, {"b":"escaped\\\"key"}] } '))).toEqual({ a: [1, { b: 'escaped"key' }] });
  for (const c of [{ ...config, account: "https://evil" }, { ...config, container: "bad--container" }, { ...config, permissions: "rlwd" }, { ...config, maxMinutes: 61 }, { ...config, token: "not-accepted" }]) expect(() => profile(c)).toThrow();
  expect(() => profileFromEnv({ AZURE_SAS_ACCESS_TOKEN: "synthetic" })).toThrow();
  expect(() => profileFromEnv({ AZURE_SAS_POD_UID: config.uid, AZURE_SAS_SUBSCRIPTION_ID: config.subscriptionId,
    AZURE_SAS_ACCOUNT: config.account, AZURE_SAS_CONTAINER: config.container, AZURE_SAS_PERMISSIONS: config.permissions,
    AZURE_CLIENT_SECRET: "synthetic-forbidden-parent" })).toThrow();
  expect(() => timestamp("2026-02-30T00:00:00Z")).toThrow();
});
test("single outstanding key, encrypted atomic renewal, consumed-key replay refusal and unchanged app shape", () => {
  let wall = at, mono = 0; const s = new ReceiverState(config, () => wall, () => mono);
  expect(() => s.read()).toThrow(); const f = prepared(s, wall, "first");
  expect(() => s.command({ op: "prepare", uid: config.uid, deadline: wall + 60000 })).toThrow();
  const e = seal(JSON.stringify(credential(wall)), f.publicKey, f.requestId);
  expect(s.command({ ...f, envelope: e })).toEqual({ accepted: true });
  expect(Object.keys(s.read()).sort()).toEqual(["expiresAt", "sas"]);
  expect(JSON.stringify(s.status())).not.toContain("sasToken"); expect(JSON.stringify(s.status())).not.toContain("sig=");
  expect(() => s.command({ ...f, envelope: e })).toThrow(); const held = s.read();
  wall += 1000; mono += 1000; const g = prepared(s, wall, "second");
  expect(() => s.command({ ...g, envelope: seal(JSON.stringify(credential(wall, { account: "wrongaccount" })), g.publicKey, g.requestId) })).toThrow();
  expect(s.read()).toEqual(held); expect(() => s.command({ ...g, envelope: e })).toThrow();
  const h = prepared(s, wall, "third"); s.command({ ...h, envelope: seal(JSON.stringify(credential(wall)), h.publicKey, h.requestId) });
  expect(timestamp(s.read().expiresAt)).toBeGreaterThan(timestamp(held.expiresAt));
});
test("lease expiry and readiness use monotonic time even after wall clock rollback", () => {
  let wall = at, mono = 0; const s = new ReceiverState(config, () => wall, () => mono), f = prepared(s, wall, "one");
  s.command({ ...f, envelope: seal(JSON.stringify(credential(wall)), f.publicKey, f.requestId) });
  wall -= 3600000; mono = 880000; expect(s.status().ready).toBe(false);
  mono = 900000; expect(() => s.read()).toThrow();
});
test("a wall-clock rollback during installation cannot lengthen the captured monotonic lease", () => {
  let armed = false, reads = 0, mono = 0;
  const s = new ReceiverState(config, () => armed && ++reads > 2 ? at - 3600000 : at, () => mono);
  const f = prepared(s, at, "clock-race"); armed = true;
  s.command({ ...f, envelope: seal(JSON.stringify(credential(at)), f.publicKey, f.requestId) });
  mono = 900000; expect(() => s.read()).toThrow();
});
test("caller mutations cannot replace admitted receiver scope or its held lease", () => {
  const supplied = { ...config }, s = new ReceiverState(supplied, () => at, () => 0);
  supplied.account = "foreignaccount"; supplied.permissions = "racwl";
  expect(s.status().account).toBe(config.account); expect(s.status().permissions).toBe(config.permissions);
  expect(() => { (s.config as Profile).account = "foreignaccount"; }).toThrow();
  expect(() => { (s as unknown as { config: Profile }).config = supplied; }).toThrow();
  const f = prepared(s, at, "private-lease");
  s.command({ ...f, envelope: seal(JSON.stringify(credential(at)), f.publicKey, f.requestId) });
  const got = s.read(), original = { ...got }; got.sas = "caller replacement"; got.expiresAt = "2099-01-01T00:00:00Z";
  expect(s.read()).toEqual(original);
});
test("expired challenge, cross-Pod/request binding, permissions, duplicated SAS and malformed envelope refuse", () => {
  for (const change of [{ subscriptionId: config.uid }, { container: "foreign" }, { permissions: "r" }, { expiration: new Date(at + 1800000).toISOString() }, { extra: "field" }, { sasToken: credential(at).sasToken + "&sp=rl" }]) {
    const s = new ReceiverState(config, () => at, () => 0), f = prepared(s, at, "one");
    expect(() => s.command({ ...f, envelope: seal(JSON.stringify(credential(at, change)), f.publicKey, f.requestId) })).toThrow();
    expect(() => s.read()).toThrow();
  }
  let mono = 0; const s = new ReceiverState(config, () => at, () => mono), f = prepared(s, at, "deadline");
  expect(() => s.command({ ...f, uid: config.subscriptionId, envelope: {} })).toThrow();
  mono = 60001; expect(() => s.command({ ...f, envelope: seal(JSON.stringify(credential(at)), f.publicKey, f.requestId) })).toThrow();
  expect(() => s.read()).toThrow();
});
