import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { appendFileSync, lstatSync, readdirSync, readFileSync, realpathSync } from 'node:fs';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';

// The packaging contract compares these receipts to the four Docker installs.
export const packages = [
  ['mtc-preferred-account', 'memeloop-token-center-example-preferred-account', '02d1787dda6662f81329bcc578c354b57e2809b696aba3141a6a0683d6cef174'],
  ['mtc-soonest-reset', 'mtc-soonest-reset', '2263b92e28f1677441c8a8b1d19e2611bc66f0d073b3d5785e7d395f6749b06d'],
  ['mtc-codex-expiring-reset', 'mtc-codex-expiring-reset', '75dbff2b7b00eff1af5c4c825f4b4b819ff2f115fc04bc5de8b09212ccf7fca9'],
  ['mtc-model-guard', 'memeloop-token-center-example-model-guard', 'de0e26f0a6fdb963e7d4a7573ed93f7dce91869b430c3ea409643d224bb24bdd'],
] as const;

export function packageDigest(root: string, run: string, sha: string): string {
  assert.match(run, /^[1-9]\d*$/);
  assert.match(sha, /^[a-f0-9]{40}$/);
  assert.ok(lstatSync(root).isDirectory());
  assert.deepEqual(readdirSync(root).sort(), packages.map(([id]) => id).sort());
  // Bind the dependency output to this run, not the consumer attempt: a
  // failed-job rerun can reuse the successful producer's immutable artifact.
  const hash = createHash('sha256').update(`${run}:${sha}\n`);
  for (const [id, repo, digest] of packages) {
    const dir = join(root, id);
    assert.ok(lstatSync(dir).isDirectory());
    const files = new Set<string>();
    function visit(path: string) {
      for (const name of readdirSync(join(dir, path)).sort()) {
        const relative = join(path, name);
        const file = join(dir, relative);
        const stat = lstatSync(file);
        if (stat.isDirectory()) {
          visit(relative);
          continue;
        }
        assert.ok(stat.isFile() && stat.nlink === 1 && stat.size > 0);
        files.add(relative);
        hash.update(JSON.stringify([id, relative, createHash('sha256').update(readFileSync(file)).digest('hex')]) + '\n');
      }
    }
    visit('');
    assert.ok(files.has('plugin.json') && files.has('plugin.wasm') && files.has('.mtc-oci-install.json'));
    const receipt = JSON.parse(readFileSync(join(dir, '.mtc-oci-install.json'), 'utf8'));
    assert.equal(receipt.format_version, 1);
    assert.equal(receipt.signature_policy, 'cosign-keyless');
    assert.equal(receipt.source, `ghcr.io/memeloop-online/${repo}`);
    assert.equal(receipt.digest, `sha256:${digest}`);
    const manifest = JSON.parse(readFileSync(join(dir, 'plugin.json'), 'utf8'));
    assert.equal(manifest.id, id);
    assert.equal(manifest.wasm, 'plugin.wasm');
    const allowed = new Set(['plugin.json', 'plugin.wasm', '.mtc-oci-install.json']);
    // Signed packages may also carry their own license and documentation.
    // These are part of the digest just like the component and its UI.
    for (const name of ['LICENSE', 'README.md']) {
      if (files.has(name)) allowed.add(name);
    }
    for (const ui of manifest.contributions?.operator_ui ?? []) {
      if (ui.module_entry) allowed.add(ui.module_entry);
    }
    assert.deepEqual(files, allowed);
  }
  return hash.digest('hex');
}

export function verifyDigest(actual: string, expected: string | undefined) {
  assert.match(expected ?? '', /^[a-f0-9]{64}$/);
  assert.equal(expected, actual, 'signed host package digest mismatch');
}

if (process.argv[1] && import.meta.url === pathToFileURL(realpathSync(process.argv[1])).href) {
  const env = process.env;
  const digest = packageDigest(join(env.RUNNER_TEMP!, 'host-plugin-fixtures'), env.GITHUB_RUN_ID!, env.GITHUB_SHA!);
  if (process.argv[2] === 'seal') {
    appendFileSync(env.GITHUB_OUTPUT!, `sha256=${digest}\n`);
  } else {
    assert.equal(process.argv[2], 'verify');
    verifyDigest(digest, env.FIXTURE_SHA256);
  }
}
