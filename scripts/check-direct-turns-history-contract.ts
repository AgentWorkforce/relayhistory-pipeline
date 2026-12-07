/**
 * Run with Bun and an installed relayhistory-cloud checkout as the argument.
 * All requests stay in-process. The fixture exercises the signed receiver and
 * read Worker through History's real app and the published SessionClient.
 */
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { createRequire } from "node:module";
import { dirname, resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { directTurnsFixture } from "../src/session-ingest/__tests__/direct-turns-fixture.ts";

const historyRoot = process.argv[2];
assert.ok(historyRoot, "pass an installed relayhistory-cloud checkout");
const historyGit = (...args: string[]) => execFileSync("git", ["-C", historyRoot, ...args], { encoding: "utf8" }).trim();
assert.equal(historyGit("rev-parse", "--show-prefix"), "", "pass the History worktree root");
const historySha = historyGit("rev-parse", "HEAD");
assert.equal(historyGit("status", "--porcelain"), "", "History worktree must be clean");

const historyImport = (file: string) => import(pathToFileURL(resolve(historyRoot, file)).href);
const historyPackage = resolve(historyRoot, "packages/relayhistory/package.json");
const requireHistory = createRequire(historyPackage);
const sessionResolve = requireHistory.resolve("@agent-relay/session");
const sessionPackage = await Bun.file(resolve(dirname(sessionResolve), "../package.json")).json();
const { devDependencies } = await Bun.file(historyPackage).json();
assert.equal(sessionPackage.name, "@agent-relay/session");
const sessionClientVersion: string = sessionPackage.version;
assert.equal(sessionClientVersion, devDependencies["@agent-relay/session"], "install the SDK pinned by History");
const { SessionClient } = await import(pathToFileURL(sessionResolve).href);
const { createApp } = await historyImport("packages/relayhistory/src/app.ts");
const {
  CANONICAL_TURNS_ENV, createTurnsReaderIssuer, ISSUER_ORIGIN, JWKS_URL, MINT_PATH, READ_ORIGIN,
} = await historyImport("packages/relayhistory/test/support/turns-reader-issuer.ts");
const fixtureTenant = { orgId: "org-a", workspaceId: "ws-a", userId: "user-a" };
const signingKey = "fixture-direct-ingest-key";
const historyOrigin = "https://history.example.test";
const sessionId = "11111111-2222-4333-8444-555555555555";
const owner = { userId: fixtureTenant.userId, email: "ada.example", displayName: "Ada" };
const issuer = await createTurnsReaderIssuer();
const claims = {
  orgId: fixtureTenant.orgId, workspaceId: fixtureTenant.workspaceId, sponsorId: owner.userId,
  scopes: ["rth:read", "rth:sync"], expiresIn: 60, historyOrigin,
};
const bearer = await issuer.mint(claims);
const fixture = await directTurnsFixture(fixtureTenant);
const history = createApp();
const publicUrl = `${historyOrigin}/v1/sessions/${sessionId}/turns`;
const canonicalUrl = `${READ_ORIGIN}/v1/sessions/${sessionId}/turns`;
const forwards: Array<{ request: Request; status: number }> = [];
const publicPosts: Array<{ body: string; status: number; timingMs: number }> = [];
const forwardMs: number[] = [];
const readerStatuses: number[] = [];
const errors: string[] = [];
let dropReply = false;

const env = {
  ...CANONICAL_TURNS_ENV,
  ALLOW_INTERIM_RELAYAUTH_BEARER: "true",
  RELAYHISTORY_ORIGIN: historyOrigin,
  TURNS_WRITE_PATH: "direct-s3",
  TURNS_FORWARD_ORGS: fixtureTenant.orgId,
  DELIVERY_CUTOVER: JSON.stringify({
    version: 1, mode: "ingest", epoch: "b".repeat(64), privacyBaselineSha256: "c".repeat(64),
  }),
  DELIVERY_INGEST_SIGNING_KEY: signingKey,
  TURNS_DIRECT_INGEST: {
    async fetch(input: RequestInfo | URL, init?: RequestInit) {
      const request = new Request(input, init);
      assert.equal(new URL(request.url).origin, "https://turns-direct.internal");
      const archived = request.clone();
      const result = await fixture.receive(request, signingKey);
      forwards.push({ request: archived, status: result.status });
      return result;
    },
  },
};

const network = globalThis.fetch;
const log = console.log;
try {
  console.log = (...args: unknown[]) => {
    const [line] = args;
    if (typeof line === "string" && line.startsWith('{"message":"turns forward",')) {
      const outcome = JSON.parse(line);
      if (outcome.ok) forwardMs.push(outcome.duration_ms);
    }
    log(...args);
  };
  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    const req = new Request(input, init);
    if (req.url === JWKS_URL) return issuer.jwks();
    if (req.url === ISSUER_ORIGIN + MINT_PATH) {
      assert.equal(req.headers.get("x-api-key"), "fixture-key");
      assert.deepEqual(await req.json(), { ...claims, scopes: ["rth:read"], historyOrigin: READ_ORIGIN });
      return Response.json({ accessToken: await issuer.mint({ ...claims, scopes: ["rth:read"], historyOrigin: READ_ORIGIN }) });
    }
    if (req.url === `${canonicalUrl}?workspace=${fixtureTenant.workspaceId}`) {
      const response = await fixture.read(req, { audience: READ_ORIGIN, issuer: ISSUER_ORIGIN, jwks: JWKS_URL });
      readerStatuses.push(response.status);
      return response;
    }
    throw Error("unexpected network request");
  }) as typeof fetch;

  const sendPublic = async (req: Request, overrides: Record<string, unknown> = {}) => {
    assert.equal(req.url, publicUrl);
    const started = performance.now();
    const body = req.method === "POST" ? await req.clone().text() : null;
    const result: Response = await history.fetch(req, { ...env, ...overrides });
    if (body !== null) {
      await result.clone().arrayBuffer();
      publicPosts.push({ body, status: result.status, timingMs: performance.now() - started });
      if (dropReply) throw Error("fixture lost response after commit");
    }
    return result;
  };
  const client = new SessionClient({
    baseUrl: `${historyOrigin}/v1`, token: bearer, cli: "claude", node: "fixture-node", relaycast: null,
    randomUUID: () => sessionId,
    fetch: (input: RequestInfo | URL, init?: RequestInit) => sendPublic(new Request(input, init)),
    onWriteError: (error: Error) => errors.push(error.message),
  });

  await fixture.setConsent("all");
  assert.equal(await fixture.drain(), 0);
  const session = await client.createSession({ owner, cli: "claude", node: "fixture-node" });
  assert.equal(session.sessionId, sessionId);
  assert.equal(publicPosts.at(-1)?.status, 200);
  assert.equal((await client.resumeSession(sessionId)).turns.at(-1)?.content, "[Relay session started by Ada]");
  assert.deepEqual(readerStatuses, [501, 200]);

  dropReply = true;
  const signedBefore = forwards.length;
  await client.writeTurn({ sessionId, role: "user", actor: owner, content: "original A" });
  dropReply = false;
  assert.deepEqual(errors, ["fixture lost response after commit"]);
  assert.equal(forwards.length - signedBefore, 2);
  const aRequest = forwards.at(-1)!.request;
  assert.equal((await client.resumeSession(sessionId)).turns.at(-1)?.content, "original A");

  const aBody = publicPosts.at(-1)!.body;
  const b = JSON.parse(aBody);
  b.turns[0].content = "newer B";
  const post = (body: string, overrides: Record<string, unknown> = {}) =>
    sendPublic(new Request(publicUrl, { method: "POST", headers: { authorization: `Bearer ${bearer}` }, body }), overrides);
  const update = await post(JSON.stringify(b));
  assert.equal(update.status, 200, await update.clone().text());
  assert.equal((await client.resumeSession(sessionId)).turns.at(-1)?.content, "newer B");
  const replay = await fixture.receive(aRequest.clone(), signingKey);
  assert.equal(replay.status, 409);
  const refusedReplay = await replay.json() as { error: { code: string }; receiptId?: unknown };
  assert.equal(refusedReplay.error.code, "turn_revision_superseded");
  assert.equal("receiptId" in refusedReplay, false);
  assert.equal(replay.headers.has("x-relay-turn-storage"), false);
  assert.equal((await client.resumeSession(sessionId)).turns.at(-1)?.content, "newer B");
  assert.equal((await post(aBody)).status, 200);
  assert.equal((await client.resumeSession(sessionId)).turns.at(-1)?.content, "original A");

  const beforeHolds = forwards.length;
  const consentHeld = await post(aBody, { UPLOAD_CONSENT_REQUIRES_INGEST: "on" });
  assert.equal(consentHeld.status, 503);
  assert.equal((await consentHeld.json() as { error: { code: string } }).error.code, "upload_consent_required");
  const authorityHeld = await post(aBody, { DELIVERY_CUSTODY_SOURCE_MODE: "supabase-authority" });
  assert.equal(authorityHeld.status, 503);
  assert.equal((await authorityHeld.json() as { error: { code: string } }).error.code, "turns_unavailable");
  assert.equal(forwards.length, beforeHolds);
  await fixture.setConsent("selected");
  const beforeRefusal = fixture.store.versions();
  assert.equal((await post(aBody)).status, 503);
  assert.equal(forwards.at(-1)?.status, 503);
  assert.deepEqual(fixture.store.versions(), beforeRefusal);

  const clientPostMs = publicPosts.filter(({ status }) => status === 200).map(({ timingMs }) => Math.round(timingMs));
  assert.equal(clientPostMs.length, 4);
  assert.equal(forwardMs.length, 4);
  assert.ok(clientPostMs.every((ms) => ms < 15_000), JSON.stringify(clientPostMs));
  assert.ok(forwardMs.every((ms) => ms < 25_000), JSON.stringify(forwardMs));
  console.log(JSON.stringify({ historySha, historyClean: true, sessionClientVersion, clientPostMs, forwardMs }));
} finally {
  console.log = log;
  globalThis.fetch = network;
  await fixture.close();
}
