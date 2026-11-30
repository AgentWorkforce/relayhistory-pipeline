import assert from 'node:assert/strict';
import { execFileSync, spawnSync } from 'node:child_process';
import { mkdtempSync, mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { runInNewContext } from 'node:vm';

const { parse } = createRequire(new URL('../../flows/package.json', import.meta.url))('yaml');
const workflow = parse(readFileSync(new URL('../../.github/workflows/trusted-pipeline-flow.yml', import.meta.url), 'utf8'));
const local = workflow.jobs['owner-local'];
const steps = local.steps;
const preflight = steps.find(s => s.name === 'Verify owner and trusted source before candidate execution').run;
const localRun = steps.find(s => s.name === 'Run trusted gate with local Docker E2E');
const defaults = { event_name: 'workflow_dispatch', ref: 'refs/heads/main', run_attempt: 1, actor: 'khaliqgant', triggering_actor: 'khaliqgant' };

// Evaluate only this workflow's scalar guard grammar, using Actions' case-insensitive
// string equality. This is test code, not the authorization implementation.
function selected(input = {}, github = {}) {
  const inputs = { e2e_target: workflow.on.workflow_dispatch.inputs.e2e_target.default, ...input };
  const eq = (a, b) => typeof a === 'string' && typeof b === 'string' ? a.toLowerCase() === b.toLowerCase() : a == b;
  const atom = "(?:github|inputs)\\.[a-zA-Z_][a-zA-Z_0-9]*|'[^']*'|[0-9]+";
  return Object.entries(workflow.jobs).filter(([, job]) => {
    const expression = job.if.replace(new RegExp(`(${atom})\\s*(==|!=)\\s*(${atom})`, 'g'), (_, a, op, b) => `${op === '!=' ? '!' : ''}eq(${a},${b})`);
    return runInNewContext(expression, { github: { ...defaults, ...github }, inputs, eq }, { timeout: 100 });
  }).map(([name]) => name);
}

test('sandbox stays the default with its original credentials, read permission and full-flow command', () => {
  assert.deepEqual(workflow.on.workflow_dispatch.inputs.e2e_target.options, ['sandbox', 'local']);
  assert.deepEqual(selected({}, { actor: 'kjgbot', triggering_actor: 'kjgbot' }), ['coordinator']);
  assert.deepEqual(workflow.permissions, { contents: 'read' });
  const sandbox = workflow.jobs.coordinator.steps.find(s => s.name === 'Run trusted gate with sandbox E2E');
  assert.deepEqual(sandbox.env, { GH_TOKEN: '${{ secrets.TRUSTED_FLOW_GITHUB_TOKEN }}', BL_API_KEY: '${{ secrets.BL_API_KEY }}', BL_WORKSPACE: '${{ vars.BL_WORKSPACE }}', RELAYFLOW_STATE_DIR: '${{ runner.temp }}/flow-state' });
  assert.match(sandbox.run, /--input '\{"github":true,"e2eTarget":"sandbox"\}'/);
  assert.equal(workflow.jobs.coordinator.permissions, undefined);
});

test('only the verified owner selects the local write-token job', () => {
  assert.deepEqual(selected({ e2e_target: 'local' }), ['owner-local']);
  assert.deepEqual(local.permissions, { contents: 'write', actions: 'write' });
  assert.equal(localRun.env.GH_TOKEN, '${{ github.token }}');
  assert.doesNotMatch(JSON.stringify(local), /secrets\.|BL_API_KEY|BL_WORKSPACE|TRUSTED_FLOW_GITHUB_TOKEN/);
  assert.deepEqual(JSON.parse(localRun.run.match(/--input '(\{[^']+\})'/)[1]), { github: true, e2eTarget: 'local' });
  assert.deepEqual(workflow.jobs['owner-local-refused'].permissions, {});
  assert.match(workflow.jobs['owner-local-refused'].steps[0].run, /exit 1/);
});

for (const [name, context] of [
  ['current automation actor', { actor: 'kjgbot', triggering_actor: 'kjgbot' }],
  ['different dispatcher', { actor: 'someone-else' }],
  ['different triggering actor', { triggering_actor: 'kjgbot' }],
  ['non-main ref', { ref: 'refs/heads/review/untrusted' }],
  ['rerun', { run_attempt: 2 }],
]) test(`${name} gets refusal without a write-token job`, () => {
  assert.deepEqual(selected({ e2e_target: 'local', actor: 'khaliqgant' }, context), ['owner-local-refused']);
});

test('no non-manual local event or unknown target can select a privileged job', () => {
  assert.deepEqual(selected({ e2e_target: 'local' }, { event_name: 'push' }), []);
  assert.deepEqual(selected({ e2e_target: 'other' }), []);
});

test('candidate installation follows exact source/workflow guards and checkout persists no credential', () => {
  const guardIndex = steps.findIndex(s => s.run === preflight);
  assert.ok(guardIndex >= 0 && guardIndex < steps.findIndex(s => s.name === 'Prepare local full-CI lanes'));
  assert.ok(guardIndex < steps.indexOf(localRun));
  for (const checkout of steps.filter(s => s.uses === 'actions/checkout@v4')) assert.equal(checkout.with['persist-credentials'], false);
  assert.doesNotMatch(preflight, /\b(?:bun|npm|docker|gh)\s/);
  assert.match(preflight, /-- flows ':!flows\/README.md'/);
  assert.match(preflight, /-- \.github\/workflows\s*$/m);
});

function fixture() {
  const root = mkdtempSync(join(tmpdir(), 'trusted-flow-guard-'));
  const env = { PATH: process.env.PATH, HOME: join(root, 'home'), GIT_CONFIG_NOSYSTEM: '1', GIT_CONFIG_GLOBAL: '/dev/null', GIT_TERMINAL_PROMPT: '0', GIT_AUTHOR_NAME: 'Fixture', GIT_AUTHOR_EMAIL: 'fixture@invalid', GIT_COMMITTER_NAME: 'Fixture', GIT_COMMITTER_EMAIL: 'fixture@invalid' };
  mkdirSync(env.HOME);
  const git = (cwd, ...args) => execFileSync('git', args, { cwd, env, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] }).trim();
  const origin = join(root, 'origin'); mkdirSync(origin); git(origin, 'init', '-q', '-b', 'main');
  const put = (base, path, content) => { mkdirSync(join(base, path, '..'), { recursive: true }); writeFileSync(join(base, path), content); };
  for (const path of ['flows/lib/lane.sh', '.github/workflows/ci.yml', '.github/workflows/pg-proof.yml', '.github/workflows/trusted-pipeline-flow.yml']) put(origin, path, 'trusted fixture\n');
  git(origin, 'add', '.'); git(origin, 'commit', '-qm', 'fixture base');
  const base = git(origin, 'rev-parse', 'HEAD');
  git(root, 'clone', '-q', origin, 'gate'); git(root, 'clone', '-q', origin, 'candidate');
  const candidate = join(root, 'candidate');
  put(candidate, 'runtime.ts', 'runtime fixture\n'); git(candidate, 'add', '.'); git(candidate, 'commit', '-qm', 'fixture candidate');
  return { root, env, git, put, candidate, base,
    run(overrides = {}) {
      return spawnSync('bash', ['-euo', 'pipefail', '-c', preflight], { cwd: root, env: { ...env, GITHUB_EVENT_NAME: 'workflow_dispatch', GITHUB_REF: 'refs/heads/main', GITHUB_RUN_ATTEMPT: '1', GITHUB_ACTOR: 'khaliqgant', GITHUB_TRIGGERING_ACTOR: 'khaliqgant', GITHUB_SHA: base, CANDIDATE: git(candidate, 'rev-parse', 'HEAD'), ...overrides }, encoding: 'utf8' });
    },
  };
}

test('actual preflight accepts a runtime-only fixture without executing candidate code', () => {
  const f = fixture();
  try { const result = f.run(); assert.equal(result.status, 0, result.stderr); } finally { rmSync(f.root, { recursive: true, force: true }); }
});

for (const path of ['flows/lib/lane.sh', '.github/workflows/ci.yml', '.github/workflows/pg-proof.yml', '.github/workflows/other.yml']) {
  test(`actual preflight refuses drift in ${path}`, () => {
    const f = fixture();
    try {
      f.put(f.candidate, path, 'candidate-authored drift\n'); f.git(f.candidate, 'add', '.'); f.git(f.candidate, 'commit', '-qm', 'fixture drift');
      assert.notEqual(f.run().status, 0);
    } finally { rmSync(f.root, { recursive: true, force: true }); }
  });
}

for (const [name, context] of [
  ['candidate SHA mismatch', { CANDIDATE: 'a'.repeat(40) }],
  ['gate SHA mismatch', { GITHUB_SHA: 'b'.repeat(40) }],
  ['malformed SHA', { CANDIDATE: 'not-a-sha' }],
  ['dispatcher mismatch', { GITHUB_ACTOR: 'kjgbot' }],
  ['triggering actor mismatch', { GITHUB_TRIGGERING_ACTOR: 'kjgbot' }],
  ['non-main', { GITHUB_REF: 'refs/heads/review/untrusted' }],
  ['second attempt', { GITHUB_RUN_ATTEMPT: '2' }],
  ['non-manual', { GITHUB_EVENT_NAME: 'push' }],
]) test(`actual preflight refuses ${name}`, () => {
  const f = fixture();
  try { assert.notEqual(f.run(context).status, 0); } finally { rmSync(f.root, { recursive: true, force: true }); }
});

const reportGuard = localRun.run.slice(localRun.run.indexOf('jq -e'));
for (const [name, mutate, pass] of [
  ['complete matching report', () => {}, true],
  ['wrong candidate', r => { r.head = 'wrong'; }, false],
  ['wrong gate', r => { r.gate.commit = 'wrong'; }, false],
  ['targeted classification', r => { r.classification.verdict = 'targeted'; }, false],
  ['missing GitHub gate', r => { r.results = r.results.filter(x => x.job !== 'github'); }, false],
  ['missing E2E', r => { r.results = r.results.filter(x => x.job !== 'e2e'); }, false],
  ['failed normal lane', r => { r.results.push({ job: 'pg-proof', ok: false }); }, false],
]) test(`actual report assertion ${pass ? 'accepts' : 'refuses'} ${name}`, () => {
  const root = mkdtempSync(join(tmpdir(), 'trusted-flow-report-'));
  try {
    const report = { head: 'candidate', gate: { commit: 'gate' }, classification: { verdict: 'full' }, results: [{ job: 'checks', ok: true }, { job: 'github', ok: true }, { job: 'e2e', ok: true }] };
    mutate(report); mkdirSync(join(root, 'ci')); writeFileSync(join(root, 'ci/report.json'), JSON.stringify(report));
    const result = spawnSync('bash', ['-euo', 'pipefail', '-c', reportGuard], { env: { PATH: process.env.PATH, CANDIDATE: 'candidate', GITHUB_SHA: 'gate', RELAYFLOW_STATE_DIR: root }, encoding: 'utf8' });
    assert.equal(result.status === 0, pass, result.stderr);
  } finally { rmSync(root, { recursive: true, force: true }); }
});
