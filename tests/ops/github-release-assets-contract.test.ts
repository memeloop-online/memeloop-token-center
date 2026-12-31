import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { chmodSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { rejected, repository, run } from './contract-helpers.ts';
import { checkSummary, previousTag, renderChanges } from '../../scripts/ci/github-release-notes.ts';

const revision = 'a'.repeat(40);
const cargoManifest = readFileSync(join(repository, 'Cargo.toml'), 'utf8');
const releaseVersion = /^version\s*=\s*"([0-9]+\.[0-9]+\.[0-9]+)"$/mu.exec(cargoManifest)?.[1];
if (releaseVersion === undefined) throw new Error('Cargo release version is missing');

test('release version stays synchronized across product metadata', () => {
  assert.match(readFileSync(join(repository, 'Cargo.lock'), 'utf8'), new RegExp(`\\[\\[package\\]\\]\\nname = "memeloop-token-center"\\nversion = "${releaseVersion.replaceAll('.', '\\.')}"`));
  for (const file of ['package.json', 'web/package.json', 'web/operator-ui-sdk/package.json']) {
    assert.equal((JSON.parse(readFileSync(join(repository, file), 'utf8')) as { version?: string }).version, releaseVersion, file);
  }
  for (const file of ['package-lock.json', 'web/package-lock.json']) {
    const lock = JSON.parse(readFileSync(join(repository, file), 'utf8')) as { version?: string; packages?: Record<string, { version?: string }> };
    assert.equal(lock.version, releaseVersion, file);
    assert.equal(lock.packages?.['']?.version, releaseVersion, `${file} root package`);
  }
  const chart = readFileSync(join(repository, 'charts/memeloop-token-center/Chart.yaml'), 'utf8');
  assert.ok(chart.includes(`\nversion: ${releaseVersion}\n`));
  assert.ok(chart.includes(`\nappVersion: "${releaseVersion}"\n`));
  assert.ok(readFileSync(join(repository, 'charts/memeloop-token-center/values.yaml'), 'utf8').includes(`\n  tag: "v${releaseVersion}"\n`));
  assert.ok(readFileSync(join(repository, 'openapi/openapi.yaml'), 'utf8').includes(`\n  version: ${releaseVersion}\n`));
});

test('version metadata accepts the Cargo version and numbered release candidates', () => {
  const temporary = mkdtempSync(join(tmpdir(), 'mtc-release-version-'));
  try {
    const output = join(temporary, 'output');
    writeFileSync(output, '');
    run(process.execPath, ['scripts/ci/resolve-release-metadata.ts', `refs/tags/v${releaseVersion}`, output], { cwd: repository });
    const values = Object.fromEntries(readFileSync(output, 'utf8').trim().split('\n').map((line) => line.split('=', 2)));
    assert.deepEqual(values, {
      version: releaseVersion,
      version_tag: `v${releaseVersion}`,
      notes_tag: `v${releaseVersion}`,
      is_version_tag: 'true',
      is_prerelease: 'false',
    });
    writeFileSync(output, '');
    const rcVersion = `${releaseVersion}-rc.7`;
    run(process.execPath, ['scripts/ci/resolve-release-metadata.ts', `refs/tags/v${rcVersion}`, output], { cwd: repository });
    assert.deepEqual(Object.fromEntries(readFileSync(output, 'utf8').trim().split('\n').map((line) => line.split('=', 2))), {
      version: rcVersion,
      version_tag: `v${rcVersion}`,
      notes_tag: `v${releaseVersion}`,
      is_version_tag: 'true',
      is_prerelease: 'true',
    });
    rejected(process.execPath, ['scripts/ci/resolve-release-metadata.ts', `refs/tags/v${releaseVersion}-mismatch`, output], { cwd: repository });
    rejected(process.execPath, ['scripts/ci/resolve-release-metadata.ts', `refs/tags/v${releaseVersion}-rc.0`, output], { cwd: repository });
  } finally { rmSync(temporary, { recursive: true, force: true }); }
});

test('GitHub release assets contain raw binaries, runnable archives, checksums, SBOM, and provenance', () => {
  const temporary = mkdtempSync(join(tmpdir(), 'mtc-github-release-assets-'));
  try {
    const input = join(temporary, 'input');
    const evidence = join(temporary, 'evidence');
    const output = join(temporary, 'output');
    mkdirSync(input); mkdirSync(evidence);
    for (const name of ['memeloop-token-center', 'install-plugin-oci', 'cosign']) {
      writeFileSync(join(input, name), `#!/bin/sh\necho ${name}\n`); chmodSync(join(input, name), 0o755);
    }
    for (const name of ['libgcc_s.so.1', 'libstdc++.so.6', 'LICENSE', 'THIRD_PARTY_NOTICES.md', 'memory-binary.json']) {
      writeFileSync(join(input, name), `${name}\n`);
    }
    mkdirSync(join(input, 'web')); writeFileSync(join(input, 'web/index.html'), '<!doctype html>\n');
    writeFileSync(join(input, 'web/operator.html'), '<!doctype html>\n');
    mkdirSync(join(input, 'third-party-licenses'));
    writeFileSync(join(input, 'third-party-licenses/cosign-LICENSE'), 'Apache-2.0\n');
    writeFileSync(join(input, 'third-party-licenses/rust_decimal-LICENSE'), 'MIT\n');
    writeFileSync(join(input, 'third-party-licenses/object_store-LICENSE'), 'object_store-LICENSE');
    writeFileSync(join(input, 'third-party-licenses/object_store-NOTICE'), 'object_store-NOTICE');
    writeFileSync(join(input, 'third-party-licenses/humantime-duration-LICENSE-APACHE'), 'humantime-duration-LICENSE-APACHE');
    writeFileSync(join(input, 'third-party-licenses/humantime-duration-LICENSE-MIT'), 'humantime-duration-LICENSE-MIT');
    writeFileSync(join(input, 'release-service-input.json'), JSON.stringify({ schema_version: 2, revision }));

    for (const scope of ['service', 'plugin-installer']) {
      const directory = join(evidence, `${scope}-attestations`); mkdirSync(directory);
      writeFileSync(join(directory, 'in-toto-spdx.json'), JSON.stringify({ predicateType: 'https://spdx.dev/Document' }));
      writeFileSync(join(directory, 'in-toto-slsa.json'), JSON.stringify({ predicateType: 'https://slsa.dev/provenance/v1' }));
    }
    const manifest = join(temporary, 'release-manifest.json');
    const images = ['', '-plugin-installer'].map((suffix, index) => {
      const image = `ghcr.io/memeloop-online/memeloop-token-center${suffix}`;
      const digest = `sha256:${String(index + 1).repeat(64)}`;
      return { schema_version: 1, image, digest, reference: `${image}@${digest}`, revision, tag: `sha-${revision}` };
    });
    writeFileSync(manifest, JSON.stringify(images));
    run(process.execPath, ['scripts/ci/create-github-release-assets.ts', input, evidence, manifest, output, revision, releaseVersion], { cwd: repository });
    const names = readdirSync(output).sort();
    for (const required of [
      'SHA256SUMS', 'memeloop-token-center-linux-amd64', 'install-plugin-oci-linux-amd64',
      `memeloop-token-center-${releaseVersion}-linux-amd64.tar.gz`, `install-plugin-oci-${releaseVersion}-linux-amd64.tar.gz`,
      'memeloop-token-center-image-linux-amd64.spdx.json', 'memeloop-token-center-image-linux-amd64.provenance.json',
    ]) assert.ok(names.includes(required), required);
    const serviceListing = run('tar', ['-tzf', join(output, `memeloop-token-center-${releaseVersion}-linux-amd64.tar.gz`)]);
    assert.match(serviceListing, /bin\/memeloop-token-center$/m);
    assert.match(serviceListing, /share\/web\/index\.html$/m);
    assert.match(serviceListing, /third-party-licenses\/cosign-LICENSE$/m);
    const installerListing = run('tar', ['-tzf', join(output, `install-plugin-oci-${releaseVersion}-linux-amd64.tar.gz`)]);
    for (const name of ['object_store-LICENSE', 'object_store-NOTICE', 'humantime-duration-LICENSE-APACHE', 'humantime-duration-LICENSE-MIT']) {
      for (const listing of [serviceListing, installerListing]) {
        assert.ok(listing.split('\n').some((entry) => entry.endsWith(`/third-party-licenses/${name}`)), name);
      }
    }
    const sums = readFileSync(join(output, 'SHA256SUMS'), 'utf8');
    assert.match(sums, /memeloop-token-center-linux-amd64$/m);
    assert.match(sums, /release-identity\.json$/m);
    assert.deepEqual(JSON.parse(readFileSync(join(output, 'release-identity.json'), 'utf8')), {
      schema_version: 1, version: releaseVersion, tag: `v${releaseVersion}`, revision,
      images: JSON.parse(readFileSync(manifest, 'utf8')),
    });
    assert.doesNotMatch(sums, /SHA256SUMS|RELEASE\.md/);
    const resolveImages = () => run(process.execPath, ['scripts/ci/resolve-rollback-images.ts', output, `v${releaseVersion}`, revision]);
    const rollback = resolveImages();
    for (const image of images) assert.ok(rollback.includes(image.reference));

    const rcVersion = `${releaseVersion}-rc.7`;
    const rcIdentityPath = join(output, 'release-identity.json');
    const stableIdentityText = readFileSync(rcIdentityPath, 'utf8');
    const stableIdentity = JSON.parse(stableIdentityText) as Record<string, unknown>;
    const rcIdentity = JSON.stringify({ ...stableIdentity, version: rcVersion, tag: `v${rcVersion}` });
    writeFileSync(rcIdentityPath, rcIdentity);
    const sumsPath = join(output, 'SHA256SUMS');
    const stableSumsText = readFileSync(sumsPath, 'utf8');
    const rcSum = `${createHash('sha256').update(rcIdentity).digest('hex')}  release-identity.json`;
    writeFileSync(sumsPath, `${stableSumsText.split('\n').filter((line) => !line.endsWith('  release-identity.json')).join('\n')}\n${rcSum}\n`);
    const rcRollback = run(process.execPath, ['scripts/ci/resolve-rollback-images.ts', output, `v${rcVersion}`, revision], { cwd: repository });
    for (const image of images) assert.ok(rcRollback.includes(image.reference));
    writeFileSync(rcIdentityPath, stableIdentityText);
    writeFileSync(sumsPath, stableSumsText);

    for (const name of ['release-identity.json', 'ghcr-release-manifest.json']) {
      const path = join(output, name);
      const original = readFileSync(path, 'utf8');
      // Keep JSON semantically identical so only the checksum can detect the edit.
      writeFileSync(path, `${original} `);
      assert.throws(resolveImages, (error: Error) => error.message.includes(`checksum mismatch for ${name}`));
      writeFileSync(path, original);
    }

    // Consistent checksums and manifests must not substitute a second service for the installer.
    const duplicate = [images[0], images[0]];
    const files = {
      'release-identity.json': { schema_version: 1, version: releaseVersion, tag: `v${releaseVersion}`, revision, images: duplicate },
      'ghcr-release-manifest.json': duplicate,
    };
    const duplicateSums = Object.entries(files).map(([name, value]) => {
      const data = JSON.stringify(value);
      writeFileSync(join(output, name), data);
      return `${createHash('sha256').update(data).digest('hex')}  ${name}`;
    });
    writeFileSync(join(output, 'SHA256SUMS'), `${duplicateSums.join('\n')}\n`);
    assert.throws(resolveImages, /unexpected image identity/);
  } finally { rmSync(temporary, { recursive: true, force: true }); }
});

test('release summaries are checked offline before building', () => {
  run(process.execPath, ['scripts/ci/github-release-notes.ts', `v${releaseVersion}`, '--check-summary']);
  run(process.execPath, ['scripts/ci/github-release-notes.ts', `v${releaseVersion}-rc.1`, '--check-summary']);
  assert.throws(() => checkSummary('## 中文\n\n## English\n\nReady'), /editorial/);
  assert.throws(() => checkSummary(readFileSync(join(repository, 'docs/releases/template.md'), 'utf8')), /editorial/);
});

test('release notes use the preceding published stable version and only merged commits in the range', () => {
  const stable = { draft: false, prerelease: false };
  const base = previousTag('v1.0.0', [
    { ...stable, tag_name: 'v0.1.10' }, { ...stable, tag_name: 'v0.1.9' },
    { ...stable, tag_name: 'v0.2.0', draft: true }, { ...stable, tag_name: 'v0.3.0', prerelease: true },
    { ...stable, tag_name: 'v1.0.1' },
  ]);
  assert.equal(base, 'v0.1.10');
  const pull = { number: 20, title: 'fix(archive): <img> [link](url) @team', merge_commit_sha: revision };
  const notes = renderChanges('org/repo', base, revision, new Set([revision]), [
    pull, pull, { ...pull, number: 21, merge_commit_sha: 'b'.repeat(40) },
  ]);
  assert.match(notes.index, /历史与归档 \/ History & archives \(1\): #20/);
  assert.match(notes.details, /compare\/v0\.1\.10\.\.\./);
  assert.equal(notes.details.match(/org\/repo\/pull\/20/g)?.length, 1);
  assert.doesNotMatch(notes.details, /#21|<img>|\[link\]|@team/);
  assert.throws(() => renderChanges('org/repo', base, revision, new Set([revision]), [pull], '#21'), /outside/);
  const first = renderChanges('org/repo', previousTag('v1.0.0', []), revision, new Set(), []);
  assert.match(first.index, /首次发布 \/ Initial release/);
  assert.match(first.details, /Merged pull requests \(0\)/);
});
