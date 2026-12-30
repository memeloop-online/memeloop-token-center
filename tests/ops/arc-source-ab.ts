import assert from 'node:assert/strict';
import { execFileSync, spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { appendFileSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, statSync } from 'node:fs';
import { createRequire } from 'node:module';
import { join } from 'node:path';

const { parse } = createRequire(join(process.cwd(), 'package.json'))('yaml');
const temp = process.env.RUNNER_TEMP!;
const source = join(process.env.GITHUB_WORKSPACE!, 'subject');
const baseline = 'c9a96985b7fa9db063477db704aca730bbced859';
const original = 'c7dfa04f46fb18c613c37e6d7b9073646dec3835';
const reviewed = process.env.REVIEWED!;
const head = process.env.SUBJECT!;
const tree = '545a573cafda585487eb87c302925fe6d46a634b';
const parents = [original, '713f85bc183d777557ce665b45baaf53c5f76cc7'];
const root = mkdtempSync(join(temp, 'ab-'));
const git = (cwd: string, ...args: string[]) =>
  execFileSync('git', args, { cwd, encoding: 'utf8', maxBuffer: 32 << 20 }).trimEnd();
const here = (...args: string[]) => git(process.cwd(), ...args);
const expected = `${head} ${tree} ${parents.join(' ')}`;
const identity = (cwd: string) => git(cwd, 'show', '-s', '--format=%H %T %P', 'HEAD');
assert.equal(here('rev-parse', 'HEAD'), reviewed);
assert.equal(here('rev-parse', 'HEAD^'), original);
assert.equal(identity(source), expected);
console.log('INPUT', expected, 'baseline', baseline, here('--version'));
const workflows = [original, reviewed].map(revision => {
  const ci = parse(here('show', `${revision}:.github/workflows/ci.yml`), { maxAliasCount: 0 });
  const pack = ci.jobs['memory-binary'].steps.find((s: { id?: string }) => s.id === 'source-pack').run;
  return { pack, restore: ci.env.RESTORE_CI_SOURCE };
});
// The ONLY receiver alternate contains the baseline tree and its children, no commits.
const tools = join(root, 'tools', 'mtc-git', baseline);
mkdirSync(tools, { recursive: true });
git(tools, 'init', '--bare', '--quiet', '--template=');
execFileSync('bash', ['-euo', 'pipefail', '-c', `
  { git rev-parse "$BASE^{tree}"; git ls-tree -rt --format='%(objectname)' "$BASE"; } |
    sort -u | git pack-objects --stdout | git --git-dir="$TOOLS" index-pack --stdin --fsck-objects
`], { cwd: source, env: { ...process.env, BASE: baseline, TOOLS: tools, LC_ALL: 'C' } });
assert.equal(git(tools, 'cat-file', '--batch-all-objects', '--batch-check=%(objecttype)').split('\n').includes('commit'), false);
const common = { PATH: process.env.PATH!, HOME: process.env.HOME!, GITHUB_SHA: head,
  GITHUB_EVENT_NAME: 'pull_request', GIT_CONFIG_NOSYSTEM: '1', GIT_CONFIG_GLOBAL: '/dev/null' };

function produce(variant: number, base: string) {
  const dir = mkdtempSync(join(root, 'producer-'));
  const output = join(dir, 'output');
  const start = performance.now();
  execFileSync('bash', ['-c', workflows[variant].pack], { cwd: source,
    env: { ...common, GITHUB_OUTPUT: output, RUNNER_TEMP: dir, CI_SOURCE_BASE: base } });
  const pack_ms = Math.round(performance.now() - start);
  const pack = join(dir, 'source.pack');
  const sha = createHash('sha256').update(readFileSync(pack)).digest('hex');
  assert.equal(readFileSync(output, 'utf8').trim(), `sha256=${sha}`);
  assert.equal(readFileSync(join(dir, 'source.sha256'), 'utf8').trim(), sha);
  return { variant, base, pack, sha, pack_ms, bytes: statSync(pack).size };
}

function receive(p: ReturnType<typeof produce>, mode: 'ok' | 'missing' | 'bad-sha' = 'ok') {
  const dir = mkdtempSync(join(root, 'receiver-'));
  const work = mode === 'missing' ? join(process.env.GITHUB_WORKSPACE!, 'fallback') : join(dir, 'checkout');
  mkdirSync(work);
  const start = performance.now();
  const r = spawnSync('bash', ['-c', workflows[p.variant].restore], { cwd: dir, encoding: 'utf8',
    env: { ...common, RUNNER_TEMP: dir, GITHUB_WORKSPACE: work, INTERNAL_PACK: p.pack,
      SOURCE_SHA256: mode === 'bad-sha' ? '0'.repeat(64) : p.sha, CI_SOURCE_BASE: p.base,
      ACTIONS_RUNNER_ACTION_ARCHIVE_CACHE: mode === 'missing' ? join(dir, 'empty') : root } });
  const restore_ms = Math.round(performance.now() - start);
  assert.ifError(r.error);
  assert.equal(r.signal, null);
  if (mode !== 'ok') {
    assert.notEqual(r.status, 0);
    assert.deepEqual(readdirSync(work), []);
    if (mode === 'bad-sha') assert.match(r.stdout + r.stderr, /FAILED|did NOT match/);
    else assert.match(r.stderr, /unresolved delta|missing blob|unable to read|missing tree|invalid object/i);
    console.log('REJECTED', mode, r.status, 'workspace empty');
    return;
  }
  assert.equal(r.status, 0, r.stdout + r.stderr);
  assert.equal(identity(work), expected);
  assert.equal(git(work, 'write-tree'), tree);
  assert.equal(git(work, 'status', '--porcelain'), '');
  assert.equal(git(work, 'remote'), '');
  assert.equal(readFileSync(join(work, '.git/shallow'), 'utf8').trim(), parents.join('\n'));
  for (const ref of [head, ...parents]) {
    const entries = ['ls-tree', '-r', '-t', '-z', ref];
    assert.ok(git(work, ...entries) === git(source, ...entries), `tree mismatch: ${ref}`);
  }
  git(work, 'fsck', '--full', '--no-dangling');
  assert.equal(createHash('sha256').update(readFileSync(p.pack)).digest('hex'), p.sha);
  console.log('VERIFIED', JSON.stringify({ version: p.variant ? 'B' : 'A', base: !!p.base,
    bytes: p.bytes, pack_ms: p.pack_ms, restore_ms, sha: p.sha }));
}

// One job, fresh directories per sample. Alternate order to avoid assigning all warm runs to B.
let candidate: ReturnType<typeof produce> | undefined;
for (const variant of [0, 1, 1, 0, 0, 1]) {
  const p = produce(variant, baseline);
  receive(p);
  if (variant === 1) candidate = p;
}
for (const variant of [1, 0]) receive(produce(variant, ''));
assert.ok(candidate);
receive(candidate, 'bad-sha');
receive(candidate, 'missing');
appendFileSync(process.env.GITHUB_OUTPUT!, 'missing=rejected\n');
