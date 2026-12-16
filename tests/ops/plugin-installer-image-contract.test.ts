import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import test from 'node:test';
import { contains, excludes, read, repository, run } from './contract-helpers.ts';

function cleanupOwnedImage(
  image: string,
  providedImage: string | undefined,
  removeImage: (name: string) => void = (name) => {
    spawnSync('docker', ['image', 'rm', '--force', name], { cwd: repository, encoding: 'utf8', shell: false });
  },
): void {
  // A supplied image is owned by the caller (the workflow's shared BuildKit
  // result), so this test must not remove it from the local image store.
  if (!providedImage) removeImage(image);
}

test('plugin installer image uses official pinned Cosign and is non-root', (context) => {
  const dockerfile = 'Dockerfile.plugin-installer';
  const goImage = read('Dockerfile').match(/^ARG GO_IMAGE=(golang:(\d+\.\d+\.\d+)-bookworm@sha256:[a-f0-9]{64})$/m);
  assert.ok(goImage, 'the shared Go builder must be pinned by version and digest');
  const goVersion = `go${goImage[2]}`;
  contains(dockerfile, `ARG GO_IMAGE=${goImage[1]}`);
  for (const needle of [
    'ARG RUNTIME_IMAGE=gcr.io/distroless/base-nossl-debian13:nonroot',
    'COPY --from=builder /tmp/libgcc_s.so.1 /usr/local/lib/libgcc_s.so.1',
    'ENV LD_LIBRARY_PATH=/usr/local/lib', 'USER 10001:10001',
    'ENTRYPOINT ["/usr/local/bin/install-plugin-oci"]',
  ]) contains(dockerfile, needle);
  excludes(dockerfile, /^ARG\s+COSIGN_(?:VERSION|SHA|DIGEST|COMMIT)/m);
  contains('Dockerfile', '/usr/local/bin/cosign');
  contains('Dockerfile', '/usr/local/bin/install-plugin-oci');
  contains('src/plugin_runtime_companions.rs', 'COSIGN_VERIFIER_VERSION: &str = "v3.1.4-mtc.3"');
  contains(dockerfile, '--features plugin-distribution,experimental-plugin-revisions');
  excludes('Cargo.toml', /^sigstore\s*=/m);
  contains('packaging/cosign/v3.1.4-xnet-security.patch', '+\tgolang.org/x/net v0.64.0 // indirect');
  for (const builder of ['Dockerfile', dockerfile]) {
    contains(builder, 'https://api.github.com/repos/sigstore/cosign/tarball/0e48502cf5ef34e2e60bbd3617aa19945712f705');
    contains(builder, 'sha256:04215e967f12c2388c9179b0f18097626a4f1d370cf315f404bebe16218f4cb1');
    contains(builder, 'GOSUMDB=sum.golang.org');
    contains(builder, 'golang.org/x/net[[:space:]]+v0\\.64\\.0[[:space:]]');
    contains(builder, 'go mod edit -require=github.com/klauspost/compress@v1.20.2');
    contains(builder, 'GOSUMDB=sum.golang.org go mod download github.com/klauspost/compress');
    contains(builder, 'go version -m /tmp/cosign');
    contains(builder, `${goVersion.replaceAll('.', '\\.')}$`);
    contains(builder, 'github.com/klauspost/compress[[:space:]]+v1\\.20\\.2[[:space:]]');
    contains(builder, 'go build -mod=readonly');
    excludes(builder, 'v3.1.3-security.patch');
  }
  contains('.github/workflows/ci.yml', 'docker build --target cosign-builder --tag "$MTC_SIGNED_IMPORT_COSIGN_IMAGE" .');
  contains('src/plugin/application/descriptor_import.rs', 'std::env::var("MTC_SIGNED_IMPORT_COSIGN_IMAGE")');
  contains('src/plugin/application/descriptor_import.rs', '&format!("{container}:/tmp/cosign")');

  if (process.env.MTC_SKIP_DOCKER_BUILD === '1') {
    context.skip('Docker execution is unchanged for this pull request; static image policy was validated');
    return;
  }

  const docker = spawnSync('docker', ['version', '--format', '{{.Client.Version}}'], { encoding: 'utf8', shell: false, stdio: ['ignore', 'pipe', 'pipe'] });
  if (docker.status !== 0) {
    if (process.env.CI === 'true' || process.env.MTC_REQUIRE_DOCKER_CONTRACTS === '1') throw new Error('Docker is required for the plugin installer image contract in CI');
    context.skip('Docker is unavailable; CI requires and executes this image contract');
    return;
  }

  const providedImage = process.env.MTC_PLUGIN_INSTALLER_IMAGE?.trim();
  const image = providedImage || `mtc-plugin-installer-contract:${process.pid}`;
  try {
    if (!providedImage) {
      run('docker', ['build', '--pull', '--file', `${repository}/${dockerfile}`, '--tag', image, repository]);
    }
    assert.equal(run('docker', ['image', 'inspect', '--format', '{{.Config.User}}', image]).trim(), '10001:10001');
    assert.equal(run('docker', ['image', 'inspect', '--format', '{{json .Config.Entrypoint}}', image]).trim(), '["/usr/local/bin/install-plugin-oci"]');
    assert.equal(run('docker', ['image', 'inspect', '--format', '{{index .Config.Labels "io.memeloop.cosign.version"}}', image]).trim(), 'v3.1.4-mtc.3');
    const version = JSON.parse(run('docker', ['run', '--rm', '--entrypoint', '/usr/local/bin/cosign', image, 'version', '--json'])) as { gitVersion?: string; goVersion?: string };
    assert.equal(version.gitVersion, 'v3.1.4-mtc.3');
    assert.equal(version.goVersion, goVersion);
    const help = run('docker', ['run', '--rm', image, '--help']);
    assert.match(help, /--inventory-file/);
    assert.match(help, /--inventory-entry-file/);
  } finally {
    cleanupOwnedImage(image, providedImage);
  }
});

test('provided plugin installer images remain caller-owned', () => {
  const removed: string[] = [];
  cleanupOwnedImage('caller-provided-image', 'caller-provided-image', (image) => removed.push(image));
  assert.equal(removed.length, 0);

  cleanupOwnedImage('locally-built-image', undefined, (image) => removed.push(image));
  assert.deepEqual(removed, ['locally-built-image']);
});
