import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdirSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

const [repository, workflow, runId, head, artifactId, digest, output] = process.argv.slice(2);
assert.match(repository, /^memeloop-online\/[a-z0-9-]+$/);
assert.match(workflow, /^[a-z0-9-]+\.yml$/);
assert.match(runId, /^\d+$/);
assert.match(artifactId, /^\d+$/);
assert.match(head, /^[a-f0-9]{40}$/);
assert.match(digest, /^sha256:[a-f0-9]{64}$/);

async function github(path: string) {
  return fetch(`https://api.github.com/repos/${repository}/actions/${path}`, {
    redirect: 'manual', signal: AbortSignal.timeout(30_000),
    headers: { Accept: 'application/vnd.github+json', Authorization: `Bearer ${process.env.GH_TOKEN}` },
  });
}

async function bounded(response: Response, limit: number) {
  assert.equal(response.status, 200);
  assert(response.body);
  const chunks: Uint8Array[] = [];
  let length = 0;
  for await (const chunk of response.body) {
    length += chunk.length;
    assert(length <= limit, 'GitHub response exceeds configured bound');
    chunks.push(chunk);
  }
  return Buffer.concat(chunks);
}

async function metadata(path: string) {
  return JSON.parse((await bounded(await github(path), 1024 * 1024)).toString('utf8'));
}

const run = await metadata(`runs/${runId}`);
const trusted = await metadata(`workflows/${workflow}`);
assert(run.id === Number(runId) && run.workflow_id === trusted.id &&
  run.path === `.github/workflows/${workflow}` && run.repository.full_name === repository &&
  run.head_repository.full_name === repository && run.head_branch === 'master' &&
  run.head_sha === head && ['push', 'workflow_dispatch'].includes(run.event) &&
  run.status === 'completed' && run.conclusion === 'success', 'untrusted package workflow');
const artifact = await metadata(`artifacts/${artifactId}`);
assert(artifact.id === Number(artifactId) && artifact.name === `cursor-catalog-package-${head}` &&
  artifact.workflow_run.id === Number(runId) && artifact.workflow_run.head_sha === head &&
  !artifact.expired && artifact.digest === digest, 'artifact metadata does not match the pin');

// The signed download target must not receive the API token.
const redirect = await github(`artifacts/${artifactId}/zip`);
assert.equal(redirect.status, 302);
const location = new URL(redirect.headers.get('location') ?? '');
assert.equal(location.protocol, 'https:');
const archive = await bounded(await fetch(location, {
  redirect: 'error', signal: AbortSignal.timeout(30_000),
}), 16 * 1024 * 1024);
const sha = (value: Buffer) => createHash('sha256').update(value).digest('hex');
assert.equal(`sha256:${sha(archive)}`, digest);

// Read fixed names only, never extract an archive-controlled path or symlink.
mkdirSync(output);
const zip = join(output, '..', `cursor-${artifactId}.zip`);
writeFileSync(zip, archive, { flag: 'wx' });
const limits = new Map([['plugin.json', 1024 * 1024], ['plugin.wasm', 12 * 1024 * 1024], ['SHA256SUMS', 1024]]);
const entries = execFileSync('unzip', ['-Z1', zip], { encoding: 'utf8', maxBuffer: 1024 });
assert.deepEqual(entries.trimEnd().split('\n').sort(), [...limits.keys()].sort());
const listing = execFileSync('unzip', ['-Z', '-l', zip], { encoding: 'utf8', maxBuffer: 4096 });
assert.equal(listing.split('\n').filter(line => line.startsWith('-') || line.startsWith('?')).length, limits.size);
let expected = '';
for (const [name, maxBuffer] of limits) {
  const bytes = execFileSync('unzip', ['-p', zip, name], { maxBuffer });
  assert(bytes.length > 0 && bytes.length <= maxBuffer);
  if (name === 'SHA256SUMS') assert.equal(bytes.toString('utf8'), expected);
  else expected += `${sha(bytes)}  ${name}\n`;
  writeFileSync(join(output, name), bytes, { flag: 'wx' });
}
