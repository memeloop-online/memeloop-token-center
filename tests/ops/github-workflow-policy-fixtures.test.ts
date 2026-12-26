import assert from 'node:assert/strict';
import { cpSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { parse, stringify } from 'yaml';
import { rejected, repository, run } from './contract-helpers.ts';

type Workflow = Record<string, any>;

test('GitHub workflow policy rejects malicious fixtures', () => {
  const fixture = mkdtempSync(join(tmpdir(), 'mtc-github-policy-fixture-'));
  try {
    const workflow = join(fixture, '.github/workflows/ci.yml');
    const security = join(fixture, '.github/workflows/security.yml');
    mkdirSync(join(fixture, '.github/workflows'), { recursive: true });
    run('git', ['-C', fixture, 'init', '--quiet']);
    const writeGood = (): void => {
      cpSync(join(repository, '.github/workflows/ci.yml'), workflow);
      cpSync(join(repository, '.github/workflows/security.yml'), security);
      writeFileSync(join(fixture, 'README.md'), 'clean fixture\n');
      run('git', ['-C', fixture, 'add', '--all']);
    };
    const verify = (): void => {
      run(process.execPath, [join(repository, 'web/scripts/verify-github-workflow-policy.mjs'), workflow, fixture]);
    };
    const expectRejected = (label: string): void => {
      rejected(process.execPath, [join(repository, 'web/scripts/verify-github-workflow-policy.mjs'), workflow, fixture]);
      assert.ok(label.length > 0);
    };
    const mutate = (mode: string): void => {
      const payload = parse(readFileSync(workflow, 'utf8')) as Workflow;
      const publish = payload.jobs['publish-ghcr'];
      const verifier = payload.jobs['verify-ghcr-release'];
      const buildStep = publish.steps.find((step: Workflow) => String(step.uses ?? '').startsWith('docker/build-push-action@'));
      switch (mode) {
        case 'top-permissions': payload.permissions.actions = 'write'; break;
        case 'publish-permissions': publish.permissions.packages = 'read'; break;
        case 'notes-write': payload.jobs['publish-github-release'].permissions['pull-requests'] = 'write'; break;
        case 'preview-write': payload.jobs.packaging.permissions.contents = 'write'; break;
        case 'other-pr-read': payload.jobs.rust.permissions = { contents: 'read', 'pull-requests': 'read' }; break;
        case 'other-packages-write': payload.jobs.rust.permissions = { contents: 'read', packages: 'write' }; break;
        case 'other-write-all': payload.jobs.rust.permissions = 'write-all'; break;
        case 'other-actions-write': payload.jobs.rust.permissions = { actions: 'write' }; break;
        case 'other-extra-scope': payload.jobs.rust.permissions = { contents: 'read', checks: 'read' }; break;
        case 'rustsec-folded-ignore': {
          const scans = parse(readFileSync(security, 'utf8')) as Workflow;
          const dependency = scans.jobs['dependency-security'];
          const audit = dependency.steps.find((step: Workflow) => String(step.run ?? '').includes('audit --deny warnings'));
          assert.ok(audit);
          audit.run = `${audit.run.trimEnd()} \\\n  --ignore RUSTSEC-2099-0001`;
          writeFileSync(security, stringify(scans));
          return;
        }
        case 'exporter-downgrade': buildStep.with.outputs = 'type=image,push=true'; break;
        case 'push-shorthand-conflict': buildStep.with.push = true; break;
        case 'publish-dispatch-unprotected': publish.if = publish.if.replace(' && github.ref_protected == true', ''); break;
        case 'publish-dispatch-any-ref': publish.if = publish.if.replace("github.ref == 'refs/heads/master' && github.ref_protected", 'github.ref_protected'); break;
        case 'publish-dispatch-any-repository': publish.if = publish.if.replace(/github\.repository == 'memeloop-online\/memeloop-token-center' &&\s*/, ''); break;
        case 'verify-dispatch-unprotected': verifier.if = verifier.if.replace(' && github.ref_protected == true', ''); break;
        case 'verify-dispatch-any-ref': verifier.if = verifier.if.replace("github.ref == 'refs/heads/master' && github.ref_protected", 'github.ref_protected'); break;
        case 'verify-dispatch-any-repository': verifier.if = verifier.if.replace(/github\.repository == 'memeloop-online\/memeloop-token-center' &&\s*/, ''); break;
        case 'verify-skipped-propagation': verifier.if = "github.event_name == 'push' && github.ref == 'refs/heads/master'"; break;
        default: throw new Error(`unknown mutation: ${mode}`);
      }
      writeFileSync(workflow, stringify(payload));
    };

    writeGood(); verify();
    for (const mode of [
      'top-permissions', 'publish-permissions', 'other-packages-write', 'other-write-all',
      'notes-write', 'preview-write', 'other-pr-read',
      'other-actions-write', 'other-extra-scope', 'rustsec-folded-ignore',
      'exporter-downgrade', 'push-shorthand-conflict',
      'verify-skipped-propagation', 'publish-dispatch-unprotected', 'publish-dispatch-any-ref',
      'publish-dispatch-any-repository', 'verify-dispatch-unprotected', 'verify-dispatch-any-ref', 'verify-dispatch-any-repository',
    ]) { writeGood(); mutate(mode); expectRejected(mode); }

    writeGood();
    const retiredOwner = ['linonetwo', 'memeloop-token-center'].join('/');
    writeFileSync(join(fixture, 'retired-owner.txt'), `https://github.com/${retiredOwner}\n`);
    run('git', ['-C', fixture, 'add', 'retired-owner.txt']);
    expectRejected('retired-self-owner');
  } finally { rmSync(fixture, { recursive: true, force: true }); }
});
