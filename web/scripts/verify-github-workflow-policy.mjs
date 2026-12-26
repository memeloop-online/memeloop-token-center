#!/usr/bin/env node

import fs from 'node:fs';
import path from 'node:path';
import process from 'node:process';
import { spawnSync } from 'node:child_process';
import { parseDocument } from 'yaml';

function fail(message) {
  throw new Error(`GitHub workflow policy: ${message}`);
}

function isRecord(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function sortedEntries(value) {
  return Object.entries(value).sort(([left], [right]) => left.localeCompare(right));
}

function assertExactPermissions(actual, expected, label) {
  if (!isRecord(actual)) {
    fail(`${label} permissions must be a mapping`);
  }
  if (JSON.stringify(sortedEntries(actual)) !== JSON.stringify(sortedEntries(expected))) {
    fail(`${label} permissions must equal ${JSON.stringify(expected)}`);
  }
}

function assertNoLegacyOwner(repository) {
  const retiredSelfOwner = ['linonetwo', 'memeloop-token-center'].join('/');
  const result = spawnSync(
    'git',
    ['-C', repository, 'grep', '-n', '-I', '-F', retiredSelfOwner, '--', '.'],
    { encoding: 'utf8', maxBuffer: 16 * 1024 * 1024 },
  );
  if (result.status === 0) {
    fail(`tracked snapshot contains the retired Token Center owner:\n${result.stdout.trim()}`);
  }
  if (result.status !== 1) {
    fail(`unable to scan the tracked repository snapshot: ${result.stderr.trim()}`);
  }
}

function findStep(job, predicate, label) {
  if (!Array.isArray(job.steps)) {
    fail(`${label} must define steps`);
  }
  const matches = job.steps.filter(predicate);
  if (matches.length !== 1) {
    fail(`${label} must contain exactly one matching step`);
  }
  return matches[0];
}

function verifyDependencySecurity(job) {
  if (!isRecord(job)) {
    fail('dependency-security job is missing');
  }
  const serializedJob = JSON.stringify(job);
  if (/--ignore(?:\s|=|$)/iu.test(serializedJob)) {
    fail('dependency-security must not suppress RustSec advisories with --ignore');
  }
  if (serializedJob.includes('rustsec/audit-check@')) {
    fail('dependency-security must use the digest-pinned cargo-audit release');
  }
  findStep(
    job,
    (step) => typeof step.run === 'string'
      && /node \.github\/actions\/runner-tool\.ts cargo-audit\s+[a-f0-9]{64}\s/u.test(step.run.replaceAll('\\\n', ' '))
      && step.run.includes('https://github.com/rustsec/rustsec/releases/download/cargo-audit/v0.22.2/cargo-audit-x86_64-unknown-linux-musl-v0.22.2.tgz'),
    'dependency-security cargo-audit installer',
  );
  findStep(
    job,
    (step) => typeof step.run === 'string'
      && step.run.trim().endsWith('"$dir/cargo-audit" audit --deny warnings'),
    'dependency-security RustSec enforcement',
  );
}

function verifyPublisher(job) {
  if (!isRecord(job)) {
    fail('publish-ghcr job is missing');
  }
  assertExactPermissions(job.permissions, { contents: 'read', packages: 'write' }, 'publish-ghcr');
  const gate = typeof job.if === 'string' ? job.if.replace(/\s+/gu, ' ').trim() : '';
  const admission = "always() && ((github.event_name == 'push' && (github.ref == 'refs/heads/master' || needs.changes.outputs.is_version_tag == 'true')) || (github.event_name == 'workflow_dispatch' && github.repository == 'memeloop-online/memeloop-token-center' && github.ref == 'refs/heads/master' && github.ref_protected == true)) && ";
  if (!gate.startsWith(admission)) {
    fail('publish-ghcr must admit dispatch only on protected master in the official repository');
  }

  const expectedImages = [
    'ghcr.io/${{ github.repository_owner }}/memeloop-token-center',
    'ghcr.io/${{ github.repository_owner }}/memeloop-token-center-plugin-installer',
  ].sort();
  const include = job.strategy?.matrix?.include;
  if (!Array.isArray(include) || include.length !== expectedImages.length) {
    fail('publish-ghcr matrix must contain exactly two images');
  }
  const actualImages = include.map((entry) => entry?.image).sort();
  if (JSON.stringify(actualImages) !== JSON.stringify(expectedImages)) {
    fail('publish-ghcr matrix must use the dynamic transferred GHCR owner');
  }

  const buildStep = findStep(
    job,
    (step) => typeof step.uses === 'string' && step.uses.startsWith('docker/build-push-action@'),
    'publish-ghcr BuildKit publisher',
  );
  if (!isRecord(buildStep.with)) {
    fail('BuildKit publisher inputs must be a mapping');
  }
  if (Object.prototype.hasOwnProperty.call(buildStep.with, 'push')) {
    fail('BuildKit publisher must not combine the push shorthand with an explicit exporter');
  }
  if (buildStep.with.outputs !== 'type=image,push=true,oci-mediatypes=true,oci-artifact=true') {
    fail('BuildKit publisher must use the reviewed native OCI attestation exporter');
  }
  if (buildStep.with.platforms !== 'linux/amd64') {
    fail('BuildKit publisher must remain a single linux/amd64 release');
  }
  if (buildStep.with.provenance !== 'mode=max' || buildStep.with.sbom !== true) {
    fail('BuildKit publisher must generate max provenance and an SBOM');
  }
}

function verifyReleaseVerifier(job) {
  if (!isRecord(job)) {
    fail('verify-ghcr-release job is missing');
  }
  if (!Array.isArray(job.needs) || job.needs.length !== 1 || job.needs[0] !== 'publish-ghcr') {
    fail('verify-ghcr-release must depend only on publish-ghcr');
  }
  const gate = typeof job.if === 'string' ? job.if.replace(/\s+/gu, ' ').trim() : '';
  const expectedGate = "always() && ((github.event_name == 'push' && (github.ref == 'refs/heads/master' || startsWith(github.ref, 'refs/tags/v'))) || (github.event_name == 'workflow_dispatch' && github.repository == 'memeloop-online/memeloop-token-center' && github.ref == 'refs/heads/master' && github.ref_protected == true)) && needs.publish-ghcr.result == 'success'";
  if (gate !== expectedGate) {
    fail('verify-ghcr-release must run after skipped ancestors only when publish-ghcr succeeded');
  }
}

function verifyWorkflow(workflow) {
  if (!isRecord(workflow)) {
    fail('workflow root must be a mapping');
  }
  assertExactPermissions(workflow.permissions, { contents: 'read' }, 'top-level');
  if (!isRecord(workflow.jobs)) {
    fail('jobs must be a mapping');
  }

  verifyPublisher(workflow.jobs['publish-ghcr']);

  const verifier = workflow.jobs['verify-ghcr-release'];
  verifyReleaseVerifier(verifier);
  assertExactPermissions(
    verifier.permissions,
    { contents: 'read', packages: 'read' },
    'verify-ghcr-release',
  );
  assertExactPermissions(
    workflow.jobs['publish-github-release']?.permissions,
    { contents: 'write', 'pull-requests': 'read' },
    'publish-github-release',
  );
  assertExactPermissions(
    workflow.jobs.packaging?.permissions,
    { contents: 'read', 'pull-requests': 'read' },
    'packaging',
  );

  for (const [name, job] of Object.entries(workflow.jobs)) {
    if (['publish-ghcr', 'verify-ghcr-release', 'publish-github-release', 'packaging'].includes(name)) continue;
    if (!isRecord(job)) {
      fail(`${name} job must be a mapping`);
    }
    if (name === 'changes') {
      assertExactPermissions(job.permissions, { contents: 'read', actions: 'read' }, name);
      continue;
    }
    if (job.permissions === undefined) continue;
    assertExactPermissions(job.permissions, { contents: 'read' }, name);
  }
}

function readWorkflow(workflowPath) {
  const document = parseDocument(fs.readFileSync(workflowPath, 'utf8'), {
    uniqueKeys: true,
  });
  if (document.errors.length > 0) {
    fail(`workflow YAML is invalid: ${document.errors.join('; ')}`);
  }
  return document.toJS({ maxAliasCount: 0 });
}

function main() {
  const [, , workflowPath, repositoryPath] = process.argv;
  if (!workflowPath || !repositoryPath) {
    fail('usage: verify-github-workflow-policy.mjs <workflow> <repository>');
  }
  verifyWorkflow(readWorkflow(workflowPath));
  const security = readWorkflow(path.join(repositoryPath, '.github/workflows/security.yml'));
  assertExactPermissions(security.permissions, { contents: 'read' }, 'security');
  for (const [name, job] of Object.entries(security.jobs)) {
    if (job.permissions !== undefined) assertExactPermissions(job.permissions, { contents: 'read' }, name);
  }
  verifyDependencySecurity(security.jobs['dependency-security']);
  assertNoLegacyOwner(path.resolve(repositoryPath));
  process.stdout.write('Structured GitHub workflow policy OK\n');
}

try {
  main();
} catch (error) {
  process.stderr.write(`${error instanceof Error ? error.message : String(error)}\n`);
  process.exitCode = 1;
}
