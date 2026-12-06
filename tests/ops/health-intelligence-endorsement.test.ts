import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import { parse } from 'yaml';
import { installerEnvironment } from '../../scripts/ci/resolve-first-party-plugin-installer.ts';
import { checkedCommandOutput } from '../../scripts/ci/first-party-plugin-command-output.ts';

test('health endorsement uses the reviewed installer and its original master workflow identity', () => {
  const read = (path: string) => readFileSync(new URL(`../../${path}`, import.meta.url), 'utf8');
  const workflow = parse(read('.github/workflows/publish-first-party-plugin.yml'));
  const inputs = workflow.on.workflow_dispatch.inputs;
  assert.deepEqual(Object.keys(inputs), ['package']);
  assert.deepEqual(inputs.package.options, ['health-intelligence']);
  assert.equal(inputs.package.default, 'health-intelligence');
  assert.deepEqual(Object.keys(workflow.jobs), ['endorse-health-intelligence']);
  const job = workflow.jobs['endorse-health-intelligence'];
  assert.equal(job.if, "github.ref == 'refs/heads/master' && github.repository == 'memeloop-online/memeloop-token-center' && inputs.package == 'health-intelligence'");
  assert.equal(job.env.SIGNING_IDENTITY, 'https://github.com/${{ github.repository }}/.github/workflows/publish-first-party-plugin.yml@refs/heads/master');
  assert.equal(job.env.UPSTREAM_SIGNING_IDENTITY, 'https://github.com/memeloop-online/memeloop-token-center-health-intelligence-plugin/.github/workflows/publish.yml@refs/heads/master');
  const trust = JSON.parse(read('.github/first-party-plugin-installer-trust.json'));
  assert.match(installerEnvironment(trust), /^INSTALLER_SOURCE=ghcr\.io\/memeloop-online\/memeloop-token-center-plugin-installer\n/);
  assert.throws(() => installerEnvironment({ ...trust, status: 'awaiting-reviewed-installer-release' }));
  assert.throws(() => installerEnvironment({ ...trust, digest: 'latest' }));
  assert.throws(() => installerEnvironment({ ...trust, source_revision: 'master' }));
  assert.equal(checkedCommandOutput('cosign-version', { gitVersion: 'v3.1.4-mtc.1' }), '');
  assert.throws(() => checkedCommandOutput('cosign-version', { gitVersion: 'unknown' }));
});
