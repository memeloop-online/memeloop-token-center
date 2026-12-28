import assert from 'node:assert/strict';
import { readdirSync } from 'node:fs';
import test from 'node:test';
import { runInNewContext } from 'node:vm';
import { parse } from 'yaml';
import { contains, occurrences, read, repository, run } from './contract-helpers.ts';

type WorkflowStep = { id?: string; if?: string; name?: string; uses?: string; run?: string; shell?: string; with?: Record<string, unknown>; env?: Record<string, unknown>; 'timeout-minutes'?: number; 'continue-on-error'?: boolean; 'working-directory'?: string };
type WorkflowJob = { 'runs-on'?: string; env?: Record<string, string>; outputs?: Record<string, string>; if?: string; needs?: string | string[]; steps?: WorkflowStep[]; strategy?: { matrix?: { include?: unknown[] } }; uses?: string; with?: Record<string, unknown> };
type Workflow = {
  on?: Record<string, unknown>;
  env?: Record<string, string>;
  concurrency?: { group?: string; 'cancel-in-progress'?: boolean | string };
  jobs?: Record<string, WorkflowJob>;
};
const pinnedActionLine = /uses:\s+(?:\.\/[^\s#]+|[^\s@]+@[0-9a-fA-F]{40})(?:[ \t]+#[^\r\n]*)?[ \t]*$/;

test('npm readers have no setup-node upload and only trusted packaging saves downloads', () => {
  const { runs } = parse(read('.github/actions/restore-npm/action.yml')) as { runs: { steps: WorkflowStep[] } };
  assert.equal(runs.steps.length, 1);
  const restore = runs.steps[0]!;
  assert.match(restore.uses ?? '', /^actions\/cache\/restore@/);
  assert.equal(restore.with?.path, '~/.npm/_cacache');
  assert.ok(String(restore.with?.key).includes("hashFiles('package-lock.json', 'web/package-lock.json')"));
  const writers: string[] = [];
  for (const file of ['ci', 'docs', 'plugin-ui-projection']) {
    const { jobs } = parse(read(`.github/workflows/${file}.yml`)) as Workflow;
    for (const [job, { steps = [] }] of Object.entries(jobs ?? {})) {
      for (const step of steps) {
        if (step.uses?.startsWith('actions/setup-node@')) assert.equal(step.with?.cache, undefined, job);
        if (!step.uses?.startsWith('actions/cache/save@') || step.with?.path !== restore.with?.path) continue;
        writers.push(`${file}/${job}`);
        assert.equal(step.with?.key, '${{ steps.npm-downloads.outputs.key }}');
        assert.match(step.if ?? '', /github\.event_name == 'push' && github\.ref == 'refs\/heads\/master'/);
        assert.ok(step.if?.includes("steps.npm-downloads.outputs.hit != 'true'"));
        assert.equal(step['continue-on-error'], true);
        assert.equal(step['timeout-minutes'], 2);
      }
    }
  }
  assert.deepEqual(writers, ['ci/packaging']);
});

test('ARC shares only locked registry data across compilers and publishes it once after fetch', () => {
  const { outputs, runs: { steps } } = parse(read('.github/actions/rust-cache/action.yml')) as {
    outputs: Record<string, { value: string }>; runs: { steps: WorkflowStep[] };
  };
  const [hosted, arc, registry, index, fetch] = steps;
  assert.equal(hosted?.if, "runner.environment != 'self-hosted'");
  assert.equal(arc?.if, "runner.environment == 'self-hosted'");
  assert.ok(arc?.run?.includes("inputs.save-if == 'true' && github.ref == 'refs/heads/master'"));
  assert.equal(arc?.shell, 'node {0}');
  assert.doesNotMatch(JSON.stringify(steps), /arc-target-|target\/debug/);
  assert.ok(arc?.run?.includes('registry=arc-registry-v2-${{ runner.os }}-${{ runner.arch }}-${source}-'));
  assert.ok(arc?.run?.includes("createHash('sha256').update(fs.readFileSync(config))"));
  assert.equal(registry?.with?.key, "${{ steps.arc.outputs.registry }}${{ hashFiles('Cargo.lock') }}");
  assert.equal(registry?.with?.['restore-keys'], '${{ steps.arc.outputs.registry }}');
  assert.equal(registry?.with?.path, '~/.cargo/registry/index\n~/.cargo/registry/cache\n');
  assert.equal(steps.filter(step => step.with?.path === registry?.with?.path).length, 1);
  assert.equal(index?.id, 'index');
  assert.equal(index?.uses, registry?.uses);
  assert.equal(index?.if, "runner.environment == 'self-hosted' && (steps.registry.outputs.cache-matched-key == '' || steps.arc.outputs.writer == 'true')");
  assert.deepEqual(index?.env, { SEGMENT_DOWNLOAD_TIMEOUT_MINS: '1' });
  assert.deepEqual(registry?.env, { SEGMENT_DOWNLOAD_TIMEOUT_MINS: '2' });
  assert.deepEqual(index?.with, {
    path: '~/.cargo/registry/index',
    key: `sparse-${registry?.with?.key}`,
    'restore-keys': `sparse-${registry?.with?.key}-\nsparse-${registry?.with?.['restore-keys']}`,
    'lookup-only': "${{ steps.registry.outputs.cache-matched-key != '' }}",
  });
  assert.equal(fetch?.if, "steps.arc.outputs.writer == 'true' && steps.registry.outputs.cache-hit != 'true'");
  assert.equal(fetch?.shell, 'node {0}');
  assert.match(fetch?.run ?? '', /'cargo', \['fetch', '--locked', '--target'/);
  assert.equal(outputs['index-key']?.value.replace(/\s+/g, ' '), [
    "${{ steps.arc.outputs.writer == 'true' &&",
    '!startsWith(steps.index.outputs.cache-matched-key, steps.index.outputs.cache-primary-key) &&',
    "(steps.registry.outputs.cache-hit == 'true' || steps.fetch.outcome == 'success') &&",
    "format('{0}-{1}-{2}', steps.index.outputs.cache-primary-key, github.run_id, github.run_attempt) || '' }}",
  ].join(' '));
  assert.equal(outputs['registry-key']?.value, "${{ steps.fetch.outcome == 'success' && steps.registry.outputs.cache-primary-key || '' }}");
  assert.deepEqual(Object.keys(outputs).sort(), ['index-key', 'registry-key']);
  const { jobs } = parse(read('.github/workflows/ci.yml')) as Workflow;
  assert.ok(!steps.some(step => /^actions\/cache(?:@|\/save@)/.test(step.uses ?? '')));
  const suite = jobs?.['rust-suite']?.steps ?? [];
  const writer = suite.find(step => step.id === 'rust-cache');
  assert.equal(writer?.with?.['save-if'], "${{ github.repository == 'memeloop-online/memeloop-token-center' && github.event_name == 'push' && github.ref == 'refs/heads/master' && runner.environment == 'self-hosted' && matrix.name == 'suite' }}");
  const saves = suite.filter(step => step.uses?.startsWith('actions/cache/save@'));
  assert.equal(saves.length, 2);
  const [sparse, early] = saves;
  assert.ok(sparse && early);
  for (const save of saves) {
    assert.equal(save['timeout-minutes'], save === sparse ? 1 : 2);
    assert.equal(save['continue-on-error'], true);
  }
  assert.ok(suite.indexOf(sparse) < suite.indexOf(early));
  assert.equal(sparse.if, "steps.rust-cache.outputs.index-key != ''");
  assert.deepEqual(sparse.with, { path: index?.with?.path, key: '${{ steps.rust-cache.outputs.index-key }}' });
  const tests = suite.findIndex(step => step.run?.includes('cargo nextest run'));
  assert.ok(suite.indexOf(early) < tests);
  assert.equal(early.if, "steps.rust-cache.outputs.registry-key != ''");
  assert.deepEqual(early.with, { path: registry?.with?.path, key: '${{ steps.rust-cache.outputs.registry-key }}' });
});

test('ARC compiler cache starts before Cargo without repository credentials', () => {
  const workflow = read('.github/workflows/ci.yml');
  assert.doesNotMatch(workflow + read('.github/actions/restore-gateway/action.yml') +
    read('.github/actions/rust-cache/action.yml'), /CI_STORAGE_SECRET|storage-secret/);
  const { jobs = {} } = parse(workflow) as Workflow;
  const compilers: string[] = [];
  for (const [job, { steps = [] }] of Object.entries(jobs)) {
    for (const step of steps) {
      if (step.run !== 'bash /opt/github-ci-hooks/ci-storage.sh compiler') continue;
      compilers.push(job);
      assert.equal(step.if, (job === 'migration-smoke' ? "needs.memory-binary.outputs.memory != 'true' && " : '') +
        "runner.environment == 'self-hosted'");
      assert.equal(step['continue-on-error'], true);
      const build = job === 'archive-contract' ? 'archive-contract' : 'rust-cache';
      assert.ok(steps.indexOf(step) < steps.findIndex(s => s.uses === `./.github/actions/${build}`));
    }
  }
  assert.deepEqual(compilers.sort(), ['archive-contract', 'migration-smoke', 'rust-suite', 'signed-host-contracts']);
});

test('only trusted checks use the isolated runner and cancellation skips browser evidence upload', () => {
  const { jobs = {} } = parse(read('.github/workflows/ci.yml')) as Workflow;
  const selector = jobs.changes?.['runs-on'] ?? '';
  const downstreamChecks = ['api-contract', 'archive-contract', 'migration-smoke', 'rust-suite', 'signed-host-contracts', 'web-browser', 'web-e2e'];
  assert.deepEqual(Object.keys(jobs).filter(key => jobs[key]?.['runs-on']?.includes('k3s-staging-runner')).sort(), ['changes', ...downstreamChecks].sort());
  for (const key of downstreamChecks) {
    const selector = jobs['api-contract']!['runs-on']!;
    assert.equal(jobs[key]?.['runs-on'], key === 'archive-contract' ? selector.replace('ubuntu-latest', 'ubuntu-24.04') : selector);
  }
  const isolated = (environment: string, status: string) => runInNewContext(
    jobs.changes!.outputs!.isolated!.slice(3, -2), { job: { status }, runner: { environment } },
  );
  assert.equal(isolated('self-hosted', 'success'), 'true');
  assert.equal(isolated('github-hosted', 'success'), 'false');
  assert.equal(isolated('self-hosted', 'failure'), 'false');
  const downstream = (value?: string, trigger = 'author') => runInNewContext(jobs['api-contract']!['runs-on']!.slice(3, -2), {
    needs: { changes: { outputs: { isolated: value } } }, github: { actor: 'author', triggering_actor: trigger },
  });
  assert.equal(downstream('true'), 'k3s-staging-runner');
  assert.equal(downstream('true', 'other'), 'ubuntu-latest');
  assert.equal(downstream('false'), 'ubuntu-latest');
  assert.equal(downstream(), 'ubuntu-latest');
  for (const key of ['migration-smoke', 'rust-suite', 'signed-host-contracts']) {
    const job = jobs[key] as WorkflowJob & { services: { postgres: { image: string } } };
    assert.equal(job.steps?.find(step => step.uses === './.github/actions/local-postgres')?.if, "runner.environment == 'self-hosted'");
    for (const [value, trigger] of [['true', 'author'], ['true', 'other'], ['false', 'author']] as const) {
      const image = runInNewContext(job.services.postgres.image.slice(3, -2), {
        needs: { changes: { outputs: { isolated: value } } }, github: { actor: 'author', triggering_actor: trigger },
      });
      assert.equal(image, downstream(value, trigger) === 'ubuntu-latest' ? 'postgres:16-alpine' : '');
    }
  }
  const repo = 'memeloop-online/memeloop-token-center';
  const runner = (event: string, ref: string, head = repo, user = 'User', repository = repo, sender = 'User', trigger = 'author') =>
    runInNewContext(selector.slice(3, -2), { github: {
      event_name: event, ref, repository, actor: 'author', triggering_actor: trigger,
      event: { sender: { type: sender }, pull_request: { head: { repo: { full_name: head } }, user: { type: user } } },
    } });
  const master = 'refs/heads/master';
  const pr = 'refs/pull/1/merge';
  assert.equal(runner('push', master), 'k3s-staging-runner');
  assert.equal(runner('workflow_dispatch', master), 'k3s-staging-runner');
  assert.equal(runner('pull_request', pr), 'k3s-staging-runner');
  assert.equal(runner('pull_request', pr, 'external/fork'), 'ubuntu-latest');
  assert.equal(runner('pull_request', pr, repo, 'Bot'), 'ubuntu-latest');
  assert.equal(runner('pull_request', pr, repo, 'User', repo, 'Bot'), 'ubuntu-latest');
  assert.equal(runner('pull_request', pr, repo, 'User', repo, 'User', 'other'), 'ubuntu-latest');
  assert.equal(runner('pull_request_target', master), 'ubuntu-latest');
  assert.equal(runner('push', 'refs/tags/v1.0.0'), 'ubuntu-latest');
  assert.equal(runner('workflow_dispatch', 'refs/heads/other'), 'ubuntu-latest');
  assert.equal(runner('push', master, repo, 'User', 'external/fork'), 'ubuntu-latest');
  assert.equal(jobs.web, undefined, 'Web results must not require a separate runner');
  const browser = jobs['web-browser']!;
  assert.equal(browser.strategy?.matrix, undefined);
  assert.equal(browser.env?.BROWSER_EVIDENCE_ARTIFACT, 'browser-contracts-${{ github.sha }}');
  const browserContracts = browser.steps!.find(step => step.name === 'Run browser-backed web contracts');
  assert.ok(browserContracts);
  assert.equal(browserContracts['continue-on-error'], undefined);
  const uploads = browser.steps!.filter(step => step.uses?.startsWith('actions/upload-artifact@'));
  assert.equal(uploads.length, 1);
  assert.equal(uploads[0]?.with?.name, '${{ env.BROWSER_EVIDENCE_ARTIFACT }}');
  assert.equal(uploads[0]?.with?.path, 'web/e2e-artifacts/');
  assert.equal(uploads[0]?.with?.['retention-days'], 14);
  assert.equal(uploads[0]?.if, '${{ !cancelled() }}');
  assert.equal(uploads[0]?.['continue-on-error'], true);
});

test('both web checks reuse only the locked Playwright Chromium installation on isolated runners', async () => {
  const { jobs = {} } = parse(read('.github/workflows/ci.yml')) as Workflow;
  for (const [job, profile] of [['web-e2e', 'browser-oidc'], ['web-browser', 'browser']] as const) {
    const steps = jobs[job]!.steps!;
    const preparation = steps.filter(step => step.uses === './.github/actions/prepare-chromium');
    assert.equal(preparation.length, 1);
    assert.equal(preparation[0]!['timeout-minutes'], 15);
    const tools = steps[steps.indexOf(preparation[0]!) - 1]!;
    assert.equal(tools.uses, './.github/actions/local-debian-tools');
    assert.equal(tools.if, "runner.environment == 'self-hosted'");
    assert.equal(tools.with?.profile, profile);
    assert.ok(!steps.some(step => step.run?.includes('playwright install')));
  }
  const { runs } = parse(read('.github/actions/prepare-chromium/action.yml')) as { runs: { steps: WorkflowStep[] } };
  const [locate, restore, install, save] = runs.steps;
  assert.equal(runs.steps.length, 4);
  for (const step of [locate, install]) {
    assert.equal(step?.['working-directory'], 'web');
    assert.equal(step?.shell, 'node {0}');
  }
  assert.equal(locate?.if, "runner.environment == 'self-hosted'");
  assert.equal(locate?.run, "import(process.cwd() + '/scripts/ci-chromium.mjs').then(module => module.locate())");
  assert.equal(install?.if, undefined);
  assert.equal(install?.env?.RUNNER_KIND, '${{ runner.environment }}');
  assert.equal(install?.run, "import(process.cwd() + '/scripts/ci-chromium.mjs').then(module => module.install(process.env.RUNNER_KIND))");
  assert.equal(install?.['continue-on-error'], undefined);
  assert.equal(restore?.if, "runner.environment == 'self-hosted' && steps.browsers.outputs.complete == 'false'");
  assert.equal(save?.if, `${restore?.if} && steps.restore.outputs.cache-hit != 'true' && github.ref == 'refs/heads/master'`);
  for (const [step, operation] of [[restore, 'restore'], [save, 'save']] as const) {
    assert.equal(step?.uses, `actions/cache/${operation}@0057852bfaa89a56745cba8c7296529d2fc39830`);
    assert.equal(step?.['continue-on-error'], true);
    assert.deepEqual(step?.with, {
      key: 'playwright-chromium-v1-${{ runner.os }}-${{ runner.arch }}-${{ steps.browsers.outputs.version }}',
      path: '${{ steps.browsers.outputs.paths }}',
    });
  }
  type Revision = { name: string; revision: string };
  const chromium: {
    browserCache(executable: string, browsers: Revision[], exists: (file: string) => boolean): { paths: string[]; complete: boolean };
    install(runner: string, execute: (command: string, args: string[], options: object) => void): void;
  } = await import(new URL('../../web/scripts/ci-chromium.mjs', import.meta.url).href);
  for (const runner of ['self-hosted', 'github-hosted']) {
    const calls: unknown[] = [];
    chromium.install(runner, (...args) => { calls.push(args); });
    const flags = runner === 'self-hosted' ? [] : ['--with-deps'];
    assert.deepEqual(calls, [['npx', ['--no-install', 'playwright', 'install', ...flags, 'chromium'], { stdio: 'inherit' }]]);
  }
  const root = '/custom cache/playwright';
  const paths = ['chromium-42', 'chromium_headless_shell-43', 'ffmpeg-44'].map(name => `${root}/${name}`);
  const browsers = ['chromium', 'chromium-headless-shell', 'ffmpeg', 'firefox'].map((name, i) => ({ name, revision: String(42 + i) }));
  for (const missing of [undefined, ...paths]) {
    const cache = chromium.browserCache(`${paths[0]}/chrome-linux64/chrome`, browsers,
      file => paths.some(path => path !== missing && file === `${path}/INSTALLATION_COMPLETE`));
    assert.deepEqual(cache, { paths, complete: missing === undefined });
  }
});

test('the signed host and release HTTP checks share the verified installer and gateway input', () => {
  const { jobs = {} } = parse(read('.github/workflows/ci.yml')) as Workflow;
  const job = jobs['signed-host-contracts']!;
  assert.deepEqual(job.needs, ['changes', 'memory-binary']);
  assert.match(job.env!.MTC_FIXTURE_INSTALLER!, /@sha256:[0-9a-f]{64}$/);
  assert.match(job.env!.MTC_FIXTURE_INSTALLER_REVISION!, /^[0-9a-f]{40}$/);
  const setup = job.steps!.findIndex(step => step.uses === './.github/actions/prepare-signed-host');
  const installIndex = job.steps!.findIndex(step => step.with?.source === 'ghcr.io/memeloop-online/mtc-soonest-reset');
  const gatewayVerify = job.steps!.findIndex(step => step.uses === './.github/actions/restore-gateway');
  const cache = job.steps!.findIndex(step => step.uses === './.github/actions/rust-cache');
  const fetch = job.steps!.findIndex(step => step.run?.includes('cargo fetch --locked --target'));
  const prebuild = job.steps!.findIndex(step => step.run?.includes('--all-features --no-run'));
  const join = job.steps!.findIndex(step => step.run?.includes('$HOST_BUILD_DIR/status'));
  const loader = job.steps!.findIndex(step => step.run?.includes('loader_feature_boundary'));
  assert.ok(cache >= 0 && cache < fetch && fetch < prebuild && prebuild < setup && setup < gatewayVerify);
  assert.ok(job.steps![fetch]?.['timeout-minutes']);
  assert.ok(job.steps![fetch]?.run?.includes('CARGO_NET_OFFLINE=true'));
  assert.equal(occurrences(job.steps!.map(step => step.run).join('\n'), '--no-run'), 1);
  assert.ok(gatewayVerify < join && join < loader);
  assert.equal(occurrences(job.steps!.map(step => step.run).join('\n'), '--no-default-features'), 1);
  const http = job.steps!.findIndex(step => step.run?.includes('remaining_quota_release_gateway_over_http'));
  assert.ok(setup >= 0 && installIndex > setup && http > installIndex);
  assert.ok(gatewayVerify >= 0 && http > gatewayVerify);
  const prepare = read('.github/actions/prepare-signed-host/action.yml');
  const handoff = job.steps![setup - 1]!;
  assert.equal(handoff.id, 'fixture-download');
  assert.equal(handoff.if, "runner.environment == 'self-hosted' && needs.memory-binary.outputs.fixture_sha256 != ''");
  assert.equal(handoff['continue-on-error'], true);
  assert.equal(handoff['timeout-minutes'], 5);
  assert.equal(handoff.with?.name, 'signed-host-installer-${{ github.sha }}');
  assert.equal(handoff.with?.path, '${{ runner.temp }}/signed-host-installer');
  assert.equal(job.steps![setup]?.env?.FIXTURE_SHA256, '${{ needs.memory-binary.outputs.fixture_sha256 }}');
  assert.equal(job.steps![setup]?.env?.FIXTURE_DOWNLOAD, '${{ steps.fixture-download.outcome }}');
  inOrder(prepare, [
    'for attempt in 1 2 3', 'if [[ "$attempt" == 1 && "${FIXTURE_DOWNLOAD:-}" == failure ]]', 'continue',
    'crane config', 'org.opencontainers.image.revision', 'if [[ "${FIXTURE_DOWNLOAD:-}" == success ]]',
    '[[ "$FIXTURE_SHA256" =~ ^[a-f0-9]{64}$ ]]', 'install -m600 "$bundle" installer.tar',
    'echo "$FIXTURE_SHA256  installer.tar" | sha256sum --check --strict',
    '"$MTC_FIXTURE_INSTALLER" "$MTC_FIXTURE_INSTALLER_REVISION" > expected-source',
    'tar -xOf installer.tar source | cmp - expected-source', 'break', 'crane export',
    'tar -xOf installer.tar "usr/local/bin/$binary"', './install-plugin-oci --mtc-cosign-runtime-check',
  ]);
  assert.match(prepare, /sha256sum --check --strict[\s\S]*crane config[\s\S]*org\.opencontainers\.image\.revision[\s\S]*crane export[\s\S]*--mtc-cosign-runtime-check/);
  const install = read('.github/actions/install-signed-host-fixture/action.yml');
  assert.equal(occurrences(install, '--cosign-certificate-identity'), 1);
  assert.equal(occurrences(install, '--cosign-certificate-oidc-issuer https://token.actions.githubusercontent.com'), 1);
  assert.equal(job.env!.MTC_GHCR_MIRROR, '${{ vars.MTC_GHCR_MIRROR }}');
  inOrder(install, [
    'install_source="$FIXTURE_SOURCE"', '! -f "${MTC_FIXTURE_BIN%/*}/use-ghcr"',
    'install_source="${MTC_GHCR_MIRROR%/}/${FIXTURE_SOURCE#ghcr.io/}"',
    'proxy=(--egress-proxy "$dependencies")', '--allowed-source "$install_source"', '"${install[@]}"',
  ]);
  assert.equal(occurrences(install, 'install_source='), 2);
  assert.ok(install.includes('HTTPS_PROXY="$dependencies"'));
  assert.ok(install.includes('"${MTC_FIXTURE_BIN%/*}/crane" manifest "$install_source$1"'));
  const warm = install.indexOf('warm_referrers 2>/dev/null');
  const invoke = install.indexOf('"${install[@]}"');
  assert.ok(invoke > 0 && warm > invoke);
  assert.match(install.slice(invoke, warm), /attempt" -eq 2[\s\S]*exit "\$status"[\s\S]*\.stderr_class == "unclassified"[\s\S]*"\$retry" == verify && "\$install_source" != "\$FIXTURE_SOURCE"/);
  for (const step of ['manifest "@$FIXTURE_DIGEST"', 'manifest ":${FIXTURE_DIGEST/:/-}"',
    'application/vnd.dev.sigstore.bundle.v0.3+json', 'manifest "@$digest"', '.subject.digest == $subject']) {
    assert.ok(install.slice(0, invoke).includes(step), step);
  }
  assert.equal(occurrences(install, 'exit 0'), 1);
  assert.ok(install.includes('if [[ "$status" -eq 0 ]]; then\n            exit 0'));
  assert.ok(install.includes('"$install_source@$FIXTURE_DIGEST"'));
  assert.equal(occurrences(install, '--allowed-source "$install_source"'), 1);
});

test('real object storage runs once and the combined nextest suite keeps its full proxy coverage', () => {
  const { jobs = {} } = parse(read('.github/workflows/ci.yml')) as Workflow;
  const suite = jobs['rust-suite']!;
  assert.deepEqual(suite.strategy!.matrix, {
    name: `\${{ fromJSON(needs.changes.outputs.unit_only == 'true' && '["suite"]' || '["suite","cucumber"]') }}`,
  });
  assert.equal(jobs['network-proxy-contracts'], undefined);
  assert.equal(suite.env?.MTC_TEST_S3_ENDPOINT, undefined);
  const storage = suite.steps!.filter(step => step.name?.startsWith('Start MinIO') || step.name?.startsWith('Start isolated RustFS'));
  assert.equal(storage.length, 2);
  for (const step of storage) {
    assert.equal(step.if, "matrix.name == 'cucumber'");
    assert.match(step.run!, /\/opt\/gha-fixtures\//);
    assert.match(step.run!, /sha256sum --check --strict/);
  }
  const run = suite.steps!.find(step => step.name?.endsWith('of the locked test suite'))!.run!;
  assert.match(run, /cargo test --locked --all-features --test archive_s3/);
  assert.match(run, /cargo test --locked --all-features --test cucumber/);
  assert.ok(run.includes("filter='not (binary(=cucumber) or binary(=archive_s3))'"));
  assert.match(run, /cargo nextest run --locked --all-targets --all-features .* -E "\$filter"/);
});

test('source jobs omit only unrelated binary assets while scanners and packaging retain full checkouts', () => {
  const { jobs = {}, env } = parse(read('.github/workflows/ci.yml'), { maxAliasCount: 0 }) as Workflow;
  assert.deepEqual(env?.CI_SOURCE_PATHS?.trim().split('\n'), [
    '/*', '!/vendor/oci-client/tests/fixtures/blob.tar.gz', '!/docs/screenshots/', '!/docs/public/images/',
  ]);
  const checkout = (job: string) => {
    const step = jobs[job]?.steps?.find(candidate => candidate.uses?.startsWith('actions/checkout@'));
    assert.ok(step?.with, `${job} must check out the repository`);
    assert.equal(step.with['persist-credentials'], false);
    return step.with;
  };
  for (const name of ['signed-host-contracts', 'rust-suite', 'web-e2e', 'web-browser', 'migration-smoke']) {
    const inputs = checkout(name);
    assert.equal(inputs['sparse-checkout-cone-mode'], false, name);
    assert.equal(inputs['sparse-checkout'], '${{ env.CI_SOURCE_PATHS }}', name);
  }
  assert.ok(jobs['signed-host-contracts']?.steps?.some(step => step.run?.includes('git rev-parse HEAD')));
  const api = checkout('api-contract');
  assert.equal(api['sparse-checkout-cone-mode'], false);
  assert.deepEqual(String(api['sparse-checkout']).trim().split('\n'), [
    '/package.json', '/package-lock.json', '/web/package-lock.json', '/.github/actions/restore-npm/',
    '/openapi/', '/src/', '/tests/ops/',
  ]);
  assert.equal(checkout('packaging')['sparse-checkout'], undefined);
});

const internalSource = "runner.environment == 'self-hosted'";
const sourceDigest = '${{ needs.changes.outputs.source_sha256 }}';

test('changes shares the full depth-two checkout on ARC before repository code and otherwise stays sparse', () => {
  const { jobs = {} } = parse(read('.github/workflows/ci.yml'), { maxAliasCount: 0 }) as Workflow;
  const steps = jobs.changes!.steps!;
  assert.equal(jobs.changes!.needs, undefined);
  assert.equal(steps[0]?.run, '${{ env.PREPARE_LIGHTWEIGHT_WORKSPACE }}');
  assert.doesNotMatch(JSON.stringify(steps), /artifact|ci-source|RESTORE_CI_SOURCE|sleep /);
  const checkouts = steps.filter(step => step.uses?.startsWith('actions/checkout@'));
  assert.equal(checkouts.length, 2);
  for (const checkout of checkouts) {
    assert.equal(checkout.with?.['fetch-depth'], 2);
    assert.equal(checkout.with?.['persist-credentials'], false);
  }
  const [sparse, full] = checkouts;
  assert.equal(sparse?.if, "runner.environment != 'self-hosted'");
  assert.equal(sparse?.with?.['sparse-checkout-cone-mode'], false);
  assert.ok(sparse?.with?.['sparse-checkout']);
  assert.equal(full?.if, internalSource);
  assert.equal(full?.with?.['sparse-checkout'], undefined);
  const [pack, put] = steps.slice(steps.indexOf(full!) + 1);
  assert.equal(pack?.id, 'source-pack');
  assert.equal(pack?.if, internalSource);
  assert.equal(pack?.run, '${{ env.PACK_CI_SOURCE }}');
  assert.equal(put?.id, 'source-put');
  assert.equal(put?.if, `${internalSource} && steps.source-pack.outcome == 'success'`);
  assert.deepEqual(steps.slice(0, steps.indexOf(put!)).filter(step => step.run).map(step => step.run),
    ['${{ env.PREPARE_LIGHTWEIGHT_WORKSPACE }}', '${{ env.PACK_CI_SOURCE }}']);
  for (const step of [pack, put]) {
    assert.equal(step?.['continue-on-error'], true);
    assert.equal(step?.['timeout-minutes'], 2);
  }
  assert.equal(put?.['working-directory'], '${{ runner.temp }}');
  assert.equal(put?.run, 'bash /opt/github-ci-hooks/ci-storage.sh put source.pack source.pack "$SOURCE_SHA256"');
  assert.deepEqual(put?.env, { SOURCE_SHA256: '${{ steps.source-pack.outputs.sha256 }}' });
  assert.equal(jobs.changes!.outputs?.source_sha256, "${{ steps.source-put.outcome == 'success' && steps.source-pack.outputs.sha256 || '' }}");
  assert.doesNotMatch(JSON.stringify(steps), /CI_STORAGE_(?:SECRET|TRUSTED)|secrets\./);
  const fetchBase = steps.find(step => step.env?.BEFORE === '${{ github.event.before }}')!;
  assert.equal(fetchBase.if, "github.event_name == 'push'");
  assert.ok(steps.indexOf(put!) < steps.indexOf(fetchBase));
  assert.ok(steps.indexOf(fetchBase) < steps.findIndex(step => step.id === 'scope'));
});

test('all seven ARC checks restore a digest-verified same-run source pack or use their original checkout', () => {
  const { jobs = {}, env } = parse(read('.github/workflows/ci.yml'), { maxAliasCount: 0 }) as Workflow;
  const memorySteps = jobs['memory-binary']!.steps!;
  const [checkout] = memorySteps;
  assert.match(checkout?.uses ?? '', /^actions\/checkout@/);
  assert.equal(checkout?.with?.['fetch-depth'], 0);
  assert.equal(checkout?.with?.['persist-credentials'], false);
  assert.doesNotMatch(JSON.stringify(memorySteps), /source-pack|PACK_CI_SOURCE|git pack-objects|source\.pack|ci-source-/);
  const packScript = env!.PACK_CI_SOURCE!;
  assert.ok(packScript.includes('test "$(git rev-parse HEAD)" = "$GITHUB_SHA"'));
  assert.match(packScript, /revisions=\$\(git rev-list -1 --parents HEAD\)\s+for revision in \$revisions; do/);
  assert.ok(packScript.includes('git rev-parse "$revision" "$revision^{tree}"'));
  assert.ok(packScript.includes(`git ls-tree -r -t --format='%(objectmode) %(objectname)' "$revision"`));
  assert.match(packScript, /awk '\$1 == "160000" \{ exit 1 \} \{ print \$2 \}'\s+done \| sort -u \| comm -23 - "\$base" \| git pack-objects --stdout > "\$RUNNER_TEMP\/source\.pack"/);
  assert.ok(packScript.includes(`sha256=$(sha256sum < "$RUNNER_TEMP/source.pack" | cut -d ' ' -f1)`));
  assert.ok(packScript.includes('echo "sha256=$sha256" >> "$GITHUB_OUTPUT"'));
  assert.doesNotMatch(packScript, /--revs|--all\b|TOKEN|CI_STORAGE_(?:SECRET|TRUSTED)|ci-storage\.sh/);
  const restoreScript = env!.RESTORE_CI_SOURCE!;
  assert.match(restoreScript, /test "\$\{#entries\[@\]\}" -eq 0[\s\S]+mktemp -d[\s\S]+cd "\$stage"\s+git init --quiet --template=/);
  inOrder(restoreScript, [
    'set -euo pipefail', 'cd "$RUNNER_TEMP"',
    'bash /opt/github-ci-hooks/ci-storage.sh get source.pack source.pack "$SOURCE_SHA256"',
    'pack="$RUNNER_TEMP/source.pack"', '[[ "$SOURCE_SHA256" =~ ^[0-9a-f]{64}$ && -f "$pack" && ! -L "$pack" ]]',
    `printf '%s  %s\\n' "$SOURCE_SHA256" "$pack" | sha256sum --check --strict`,
    'git index-pack --stdin --fsck-objects < "$pack"', 'git cat-file -p "$GITHUB_SHA"',
  ]);
  assert.ok(restoreScript.includes(`git cat-file -p "$GITHUB_SHA" | sed -n '1,/^$/s/^parent //p' > .git/shallow`));
  assert.ok(restoreScript.includes('if [[ "$GITHUB_EVENT_NAME" == pull_request ]]; then test "${#parents[@]}" -eq 2; fi'));
  assert.ok(restoreScript.includes('for parent in "${parents[@]}"; do git cat-file -e "$parent^{commit}"; done'));
  assert.match(restoreScript, /git checkout --quiet --detach "\$GITHUB_SHA"\s+test "\$\(git rev-parse HEAD\)" = "\$GITHUB_SHA"\s+git rev-parse 'HEAD\^@' \| cmp - \.git\/shallow\s+git fsck --connectivity-only --no-dangling\s+mv -T "\$stage" "\$GITHUB_WORKSPACE"\s*$/);
  assert.doesNotMatch(restoreScript, /git (?:fetch|remote)|TOKEN|sparse-checkout|CI_STORAGE_(?:SECRET|TRUSTED)/);
  const consumers = ['api-contract', 'archive-contract', 'migration-smoke', 'rust-suite', 'signed-host-contracts', 'web-browser', 'web-e2e'];
  assert.doesNotMatch(JSON.stringify(jobs), /source-download|source-get|ci-source-\$\{\{/);
  assert.deepEqual(Object.entries(jobs).flatMap(([name, job]) =>
    (job.steps ?? []).filter(step => step.id === 'source-restore').map(() => name)).sort(), consumers);
  for (const name of consumers) {
    const steps = jobs[name]!.steps!;
    const start = steps.findIndex(step => step.id === 'source-restore');
    const [restore, fallback] = steps.slice(start, start + 2);
    assert.equal(restore?.if, `${internalSource} && needs.changes.outputs.source_sha256 != ''`);
    assert.deepEqual(restore?.env, { SOURCE_SHA256: sourceDigest });
    assert.equal(restore?.['continue-on-error'], true);
    assert.equal(restore?.['timeout-minutes'], 2);
    assert.doesNotMatch(JSON.stringify([restore, fallback]), /CI_STORAGE_(?:SECRET|TRUSTED)|secrets\./);
    if (name.startsWith('web-')) assert.equal(restore?.['working-directory'], '.');
    assert.equal(restore?.run, '${{ env.RESTORE_CI_SOURCE }}');
    assert.match(fallback?.uses ?? '', /^actions\/checkout@[0-9a-f]{40}$/);
    assert.equal(fallback?.if, "steps.source-restore.outcome != 'success'");
    assert.equal(fallback?.['continue-on-error'], undefined);
    assert.equal(fallback?.with?.['persist-credentials'], false);
  }
});

function inOrder(script: string, commands: string[]) {
  let offset = 0;
  for (const command of commands) {
    const index = script.indexOf(command, offset);
    assert.ok(index >= 0, `missing or out-of-order command: ${command}`);
    offset = index + command.length;
  }
}

test('repository and dependency scans run independently on GitHub hosted runners', () => {
  const ci = read('.github/workflows/ci.yml');
  assert.doesNotMatch(ci, /repository-security|dependency-security|rustsec|cargo-(audit|deny)|scan-type: fs/i);
  const { jobs } = parse(ci) as Workflow;
  assert.ok(jobs?.packaging?.steps?.some(step => step.run === 'npm run typecheck'));
  const security = parse(read('.github/workflows/security.yml')) as Workflow;
  assert.deepEqual(Object.keys(security.on ?? {}).sort(), ['schedule', 'workflow_dispatch']);
  assert.deepEqual(security.on?.schedule, [{ cron: '23 3 * * *' }]);
  const scans = security.jobs ?? {};
  assert.deepEqual(Object.keys(scans).sort(), ['dependency-security', 'repository-security']);
  for (const job of Object.values(scans)) {
    assert.equal(job['runs-on'], 'ubuntu-latest');
    assert.equal(job.if, undefined);
    assert.equal(job.steps?.[0]?.with?.['persist-credentials'], false);
    assert.ok(!job.steps?.some(step => step['continue-on-error']));
  }
  const fs = scans['repository-security']?.steps?.find(step => step.uses?.startsWith('aquasecurity/trivy-action@'))?.with;
  assert.equal(fs?.['scan-type'], 'fs');
  assert.equal(fs?.scanners, 'vuln,secret,misconfig');
  assert.equal(fs?.severity, 'HIGH,CRITICAL');
  assert.equal(fs?.['exit-code'], 1);
  const scripts = scans['dependency-security']!.steps!.map(step => step.run).join('\n');
  inOrder(scripts, ['https://github.com/RustSec/advisory-db db.git', 'db.git.insteadOf',
    'cargo-deny" --all-features check', 'cargo-audit" audit --deny warnings', 'cargo tree --locked']);
});

test('runner tools verify cached and downloaded archives before extraction', () => {
  inOrder(read('.github/actions/runner-tool.ts'), [
    "createHash('sha256').update(bytes).digest('hex') === sha",
    'readFileSync(cached)', 'if (matches(bytes))', 'writeFileSync(destination, bytes',
    'process.exit(0)', "execFileSync('curl'", "'--output', destination", 'if (!matches(readFileSync(destination)))',
  ]);
  const { jobs } = parse(read('.github/workflows/ci.yml')) as Workflow;
  const security = parse(read('.github/workflows/security.yml')) as Workflow;
  const deny = security.jobs?.['dependency-security']?.steps?.find(step => step.run?.includes('cargo-deny-0.20.2-'))?.run ?? '';
  inOrder(deny, [
    'node .github/actions/runner-tool.ts cargo-deny',
    '9f12ed4c49936e09b48bf862b595cde2fe64fcbd9d74dfacac6131ca824c8d5f "$dir/deny.tar.gz"',
    'tar -xzf "$dir/deny.tar.gz"', '"$dir/cargo-deny" --all-features check advisories bans licenses sources',
  ]);
  const nextest = jobs?.['rust-suite']?.steps?.find(step => step.name === 'Install pinned cargo-nextest')?.run ?? '';
  inOrder(nextest, [
    'node .github/actions/runner-tool.ts cargo-nextest',
    'bde8d231e435099b068e654c591224defe686c784b4920682ee12784b6bfcf9e "$RUNNER_TEMP/cargo-nextest.tar.gz"',
    'tar -xzf "$RUNNER_TEMP/cargo-nextest.tar.gz"',
  ]);
  const wasm = jobs?.['signed-host-contracts']?.steps?.find(step => step.run?.includes('wasm-tools.tar.gz'))?.run ?? '';
  inOrder(wasm, [
    'node .github/actions/runner-tool.ts wasm-tools',
    '097b1181d5b2bc3f2ebc44b4e72edf18308902023f1f1483a1a7dc1268ea988d "$RUNNER_TEMP/wasm-tools.tar.gz"',
    'tar -xzf "$RUNNER_TEMP/wasm-tools.tar.gz"',
  ]);
});

test('the optional signed-host Crane handoff verifies both cache and download before use', () => {
  const { jobs, env } = parse(read('.github/workflows/ci.yml')) as Workflow;
  assert.equal(env?.SIGNED_HOST_CRANE_URL, 'https://github.com/google/go-containerregistry/releases/download/v0.21.9/go-containerregistry_Linux_x86_64.tar.gz');
  assert.equal(env?.SIGNED_HOST_CRANE_SHA256, '5c16d8ddb971cb1d5e6ed8b1e743da8224414eeba2c2762d8f1a61b2f095699e');
  type ToolStep = WorkflowStep & { 'continue-on-error'?: boolean };
  const tools = jobs!['memory-binary']!.steps!.slice(-3) as ToolStep[];
  assert.deepEqual(tools.map(step => step.id), ['crane-cache', 'crane-verify', 'crane-upload']);
  const [cache, verify, upload] = tools;
  assert.ok(tools.every(step => step['continue-on-error'] === true));
  const rustScope = "steps.memory-scope.outputs.rust == 'true'";
  assert.equal(cache?.if, rustScope);
  assert.equal(verify?.if, rustScope);
  assert.equal(upload?.if, `${rustScope} && steps.crane-verify.outcome == 'success'`);
  assert.equal(cache?.uses, 'actions/cache@0057852bfaa89a56745cba8c7296529d2fc39830');
  assert.deepEqual(cache?.with, {
    path: '${{ runner.temp }}/signed-host-tool/crane.tar.gz',
    key: 'signed-host-crane-linux-x64-${{ env.SIGNED_HOST_CRANE_SHA256 }}',
  });
  const checksum = 'echo "$SIGNED_HOST_CRANE_SHA256  crane.tar.gz" | sha256sum --check --strict';
  inOrder(verify?.run ?? '', [
    'set -euo pipefail', `! ${checksum}; then`, 'curl --fail', '"$SIGNED_HOST_CRANE_URL" --output "$archive"',
    'echo "$SIGNED_HOST_CRANE_SHA256  $archive" | sha256sum --check --strict', 'mv -T "$archive" crane.tar.gz',
  ]);
  assert.match(upload?.uses ?? '', /^actions\/upload-artifact@[a-f0-9]{40}$/);
  assert.equal(upload?.with?.name, 'signed-host-crane-${{ github.sha }}');
  assert.equal(upload?.with?.path, cache?.with?.path);
  assert.equal(upload?.with?.overwrite, true);
  const { runs } = parse(read('.github/actions/prepare-signed-host/action.yml')) as { runs: { steps: ToolStep[] } };
  const [local, download, prepare] = runs.steps;
  assert.equal(local?.id, 'runner-crane');
  assert.equal(local?.if, "runner.environment == 'self-hosted'");
  inOrder(local?.run ?? '', ['runner-tool.ts" crane "$SIGNED_HOST_CRANE_SHA256"', "echo 'hit=true'"]);
  assert.equal(download?.if, "runner.environment == 'self-hosted' && steps.runner-crane.outputs.hit != 'true'");
  assert.equal(download?.['continue-on-error'], true);
  assert.match(download?.uses ?? '', /^actions\/download-artifact@[a-f0-9]{40}$/);
  assert.deepEqual(download?.with, { name: upload?.with?.name, path: '${{ runner.temp }}/signed-host-tool' });
  assert.equal(prepare?.['continue-on-error'], undefined);
  inOrder(prepare?.run ?? '', [
    'set -euo pipefail', 'docker pull', 'exit 0', 'install -m600 "$archive" crane.tar.gz', `! ${checksum}; then`,
    'curl --fail', '"$SIGNED_HOST_CRANE_URL" --output crane.tar.gz', 'fi', checksum,
    'tar -xzf crane.tar.gz crane', 'GITHUB_CHECKOUT_PROXY_SERVICE_PORT_DEPENDENCIES:?', 'mirror_host=${installer%%/*}',
    'if [[ "$installer" != "$MTC_FIXTURE_INSTALLER"', 'code=$(curl -q --fail --silent --max-time 2 --proxy "$dependencies"',
    '"https://$mirror_host/api/v2.0/health") &&', '[[ $code == 200 ]] &&', 'jq -es', 'health.json', 'installer="$MTC_FIXTURE_INSTALLER"',
    'for attempt in 1 2 3', 'if [[ "$installer" == "$MTC_FIXTURE_INSTALLER" ]]',
    `proxy=(env HTTPS_PROXY="$dependencies" NO_PROXY='' no_proxy='')`,
    '"${proxy[@]}" ./crane config --platform linux/amd64 "$installer" > config.json',
    'length==1 and .[0].config.Labels["org.opencontainers.image.revision"] == $revision',
    '"${proxy[@]}" ./crane export --platform linux/amd64 "$installer" "installer-$attempt.tar"',
    'mv "installer-$attempt.tar" installer.tar', 'break', '! unavailable "$status"', 'exit "$status"',
    'installer="$MTC_FIXTURE_INSTALLER"', 'done', './install-plugin-oci --mtc-cosign-runtime-check',
    'if [[ "$installer" == "$MTC_FIXTURE_INSTALLER" ]]', 'touch "$dir/use-ghcr"', 'MTC_FIXTURE_BIN=',
  ]);
  assert.ok(prepare?.run?.includes('installer="${installer%/}/${MTC_FIXTURE_INSTALLER#ghcr.io/}"'));
});

test('signed host switches only for explicit DB outage or unavailable reads, never failed authorization or integrity', () => {
  const { runs } = parse(read('.github/actions/prepare-signed-host/action.yml')) as { runs: { steps: WorkflowStep[] } };
  const script = runs.steps.at(-1)?.run ?? '';
  const health = script.match(/jq -es '([^']+)' health\.json/)?.[1];
  assert.ok(health);
  const database = { name: 'database', status: 'unhealthy' };
  const shouldPreselect = (components: unknown[], status = 'unhealthy') =>
    run('jq', ['-cs', health], { input: JSON.stringify({ status, components }), stdio: 'pipe' }).trim();
  assert.equal(shouldPreselect([database, { name: 'registry', status: 'healthy' }]), 'true');
  assert.equal(shouldPreselect([{ name: 'registry', status: 'unhealthy' }]), 'false');
  assert.equal(shouldPreselect([database, { ...database, status: 'healthy' }]), 'false');
  assert.equal(shouldPreselect([database], 'healthy'), 'false');
  const classifier = script.match(/unavailable\(\) \{\s+local status=\$1\s+jq -Rse --argjson status "\$status" '([^']+)' crane\.err >\/dev\/null\s+\}/)?.[1];
  assert.ok(classifier);
  const decide = (error: string, status = 1) => {
    const decision = run('jq', ['-Rs', '--argjson', 'status', String(status), classifier],
      { input: error, stdio: 'pipe' }).trim();
    assert.match(decision, /^(true|false)$/);
    return decision === 'true' ? 'switch' : 'stop';
  };
  const get = 'Error: fetching config: GET https://mirror.invalid/v2/repo/manifests/sha256:abc';
  assert.equal(decide(`${get}: MANIFEST_UNKNOWN: manifest unknown; map[Revision:sha256:abc]`), 'switch');
  assert.equal(decide(`${get} unexpected status code 503 Service Unavailable`), 'switch');
  assert.equal(decide('Error: exporting: unexpected EOF'), 'switch');
  assert.equal(decide('retrying\nError: exporting: unexpected EOF\n\n'), 'switch');
  assert.equal(decide('', 124), 'switch');
  assert.equal(decide('\n', 124), 'switch');
  assert.equal(decide('Error: exporting: unexpected EOF\n', 124), 'stop');
  for (const error of [
    `HTTP 407\nError: exporting: unexpected EOF\n`,
    `Error: checksum failed\nError: exporting: unexpected EOF`,
    `${get} unexpected status code 500 Internal Server Error`,
    'Error: exporting: unexpected EOF\nunrecognized failure',
    `${get}: UNAUTHORIZED: dial tcp: connect: connection refused`,
    `${get} unexpected status code 403 Forbidden: unexpected EOF`,
    'Error: digest mismatch: unexpected EOF', 'Error: x509: certificate signed by unknown authority',
    `Error: exporting: unexpected EOF\n${get}: DENIED`, 'Error: unknown failure',
  ]) assert.equal(decide(error), 'stop', error);
});

test('action pins require a complete immutable SHA, not a trailing version comment', () => {
  const action = 'actions/upload-artifact@ea165f8d65b6e75b540449e92b4886f43607fa02';
  for (const value of [action, `${action} # v4`, './.github/actions/local']) {
    assert.match(`      - uses: ${value}`, pinnedActionLine);
  }
  for (const value of ['actions/upload-artifact@v4', 'actions/upload-artifact@main # v4', action.slice(0, -1), `${action}a`, `${action}/suffix`, `${action} extra`]) {
    assert.doesNotMatch(`      - uses: ${value}`, pinnedActionLine);
  }
});

const backupPackagingSteps = [
  'Validate pinned backup egress preparation and safety counterexamples',
  'Exercise bounded CNPG export, interrupted copy and isolated full restore',
  'Exercise aggregate CNPG capacity exhaustion and fail-closed restore receipts',
  'Render suspended CNPG preparation only (never deploy)',
  'Exercise rootless offhost CSI leases and independent copy bundle',
  'Render independently traceable suspended copy preparation (never deploy)',
  'Exercise independent rootless restore CSI collectors and receipt contracts',
  'Render independently traceable suspended restore preparation (never deploy)',
] as const;
const backupPackagingArtifacts = [
  'cnpg-hard-capacity-preparation',
  'cnpg-copy-preparation',
  'cnpg-restore-preparation',
] as const;

test('release contains only runtime images and no retired migration delivery surface', () => {
  const dockerfile = read('Dockerfile');
  const compose = read('compose.yaml');
  const composeMinioImage = 'quay.io/minio/minio@sha256:a1ea29fa28355559ef137d71fc570e508a214ec84ff8083e39bc5428980b015e';
  const composeMinioClientImage = 'quay.io/minio/mc@sha256:aead63c77f9db9107f1696fb08ecb0faeda23729cde94b0f663edf4fe09728e3';
  const ciMinioImage = 'ghcr.io/weftsh/minio@sha256:14cea493d9a34af32f524e538b8346cf79f3321eff8e708c1e2960462bd8936e';
  const ciMinioClientAsset = 'https://github.com/minio/mc/releases/download/RELEASE.2025-08-13T08-35-41Z/mc.linux-amd64.RELEASE.2025-08-13T08-35-41Z';
  assert.ok(!dockerfile.includes('memeloop-token-center-importer'));
  contains('Dockerfile.plugin-installer.release', 'FROM ${RUNTIME_IMAGE}');
  assert.ok(!read('Dockerfile.plugin-installer.release').includes('cargo build'));
  assert.ok(!read('Dockerfile.plugin-installer.release').includes('go build'));

  const workflow = read('.github/workflows/ci.yml');
  const manualRelease = parse(read('.github/workflows/manual-release.yml')) as Workflow;
  const browserSteps = (parse(workflow) as Workflow).jobs?.['web-e2e']?.steps ?? [];
  const cucumber = browserSteps.find((step) => step.run === 'npm run test:e2e');
  assert.equal(cucumber?.env?.MTC_E2E_BINARY, '${{ env.MTC_RELEASE_GATEWAY_BINARY }}');
  contains('web/e2e/server.mjs', "'--features', 'experimental-plugin-revisions'");
  assert.ok(!workflow.includes('Dockerfile.importer'));
  assert.ok(!workflow.includes('memeloop-token-center-importer'));
  assert.ok(!workflow.includes('legacy_credentials_bulk_postgres'));
  assert.ok(!workflow.includes('test-session-archive-delta-export'));
  const manualBuilder = manualRelease.jobs?.['build-release-input'];
  const manualBuild = manualBuilder?.steps?.find((step) => step.uses?.startsWith('docker/build-push-action@'));
  assert.equal(manualBuild?.with?.target, 'release-input-export');
  assert.equal(manualBuild?.with?.outputs, 'type=local,dest=${{ runner.temp }}/release-service-input');
  const manualPublisher = manualRelease.jobs?.['publish-ghcr'];
  assert.deepEqual(manualPublisher?.needs, ['build-release-input']);
  const manualMatrix = JSON.stringify((manualPublisher as unknown as { strategy?: unknown })?.strategy);
  assert.match(manualMatrix, /Dockerfile\.release/);
  assert.match(manualMatrix, /Dockerfile\.plugin-installer\.release/);
  assert.doesNotMatch(manualMatrix, /"Dockerfile"|"Dockerfile\.plugin-installer"/);
  assert.equal(occurrences(workflow, ciMinioImage), 1);
  assert.equal(occurrences(workflow, ciMinioClientAsset), 1);
  const minioSetup = (parse(workflow) as Workflow).jobs?.['rust-suite']?.steps
    ?.find(step => step.name === 'Start MinIO and create integration-test bucket')?.run ?? '';
  assert.ok(!minioSetup.includes('public.ecr.aws'));
  assert.ok(!minioSetup.includes('apk add'));
  const checkedHash = '01f866e9c5f9b87c2b09116fa5d7c06695b106242d829a8bb32990c00312e891';
  assert.ok(minioSetup.includes(checkedHash));
  const verifyIndex = minioSetup.indexOf('sha256sum --check --strict');
  const chmodIndex = minioSetup.indexOf('chmod 0500 "$mc_binary"');
  const runIndex = minioSetup.indexOf('"$mc_binary" alias set');
  assert.ok(verifyIndex > 0 && chmodIndex > verifyIndex && runIndex > chmodIndex,
    'pinned client must be verified before becoming executable or running');
  assert.ok(minioSetup.includes('export MC_CONFIG_DIR="$mc_dir/config"'));
  for (const command of [
    'alias set test http://127.0.0.1:9000 token-center-test token-center-test-secret',
    'mb --ignore-existing test/memeloop-token-center-test',
    'admin user add test mtc-list-only mtc-list-only-secret',
    'admin policy create test mtc-list-only "$PWD/tests/fixtures/minio-list-only-policy.json"',
    'admin policy attach test mtc-list-only --user mtc-list-only',
  ]) assert.ok(minioSetup.includes(`"$mc_binary" ${command}`), `missing MinIO fixture setup: ${command}`);
  assert.equal(occurrences(compose, composeMinioImage), 1);
  assert.equal(occurrences(compose, composeMinioClientImage), 1);
  assert.ok(!workflow.includes('minio/minio:'));
  assert.ok(!compose.includes('minio/minio:'));
  assert.ok(!workflow.includes('minio/mc:'));
  assert.ok(!compose.includes('minio/mc:'));

  const workflowFiles = readdirSync(new URL('../../.github/workflows/', import.meta.url)).filter((name) => /\.ya?ml$/.test(name));
  const workflows = workflowFiles.map((name) => read(`.github/workflows/${name}`)).join('\n');
  const uses = workflows.split('\n').filter((line) => /^\s*(?:-\s+)?uses:/.test(line));
  assert.ok(uses.length > 0);
  for (const line of uses) assert.match(line, pinnedActionLine, `unpinned action: ${line}`);
  assert.equal(occurrences(workflows, 'actions/checkout@'), occurrences(workflows, 'persist-credentials: false'));

  const parsed = parse(workflow) as Workflow;
  // Default single pending slot: master pushes coalesce without interrupting
  // publication. Tags and manual runs keep their own run-scoped groups.
  assert.deepEqual(parsed.concurrency, {
    group: "ci-${{ github.workflow }}-${{ github.event_name == 'pull_request' && format('pr-{0}', github.event.pull_request.number) || (github.event_name == 'push' && github.ref == 'refs/heads/master' && 'master' || format('run-{0}', github.run_id)) }}",
    'cancel-in-progress': "${{ github.event_name == 'pull_request' }}",
  });
  const memoryBinary = parsed.jobs?.['memory-binary'];
  const releaseInputAssembly = parsed.jobs?.['release-input-assembly'];
  const rust = parsed.jobs?.rust;
  const web = parsed.jobs?.['web-e2e'];
  const migration = parsed.jobs?.['migration-smoke'];
  const verifier = parsed.jobs?.['verify-ghcr-release'];
  const hasRuntimeFeature = (command: string): boolean => {
    const args = command.trim().split(/\s+/);
    return args.some((arg, index) => {
      const features = arg === '--features' ? args[index + 1] : arg.startsWith('--features=') ? arg.slice('--features='.length) : undefined;
      return features?.replace(/["']/g, '').split(',').includes('experimental-plugin-revisions') ?? false;
    });
  };
  const imageServiceBuilds = dockerfile.split('\n').filter((line) => /\bcargo\s+build\b/.test(line));
  assert.equal(imageServiceBuilds.length, 2);
  for (const line of imageServiceBuilds) assert.ok(hasRuntimeFeature(line), 'service image must include the installed-revision runtime');
  assert.ok(!web?.steps?.some(step => /\bcargo\s+build\b/.test(step.run ?? '') ||
    /rust-cache|rust-toolchain/.test(step.uses ?? '')), 'web E2E must consume the same-run gateway without local Rust setup');
  const memoryDockerBuild = memoryBinary?.steps?.find((step) => step.uses?.startsWith('docker/build-push-action@'));
  assert.equal(memoryDockerBuild?.with?.target, 'release-input-export');
  assert.equal(memoryDockerBuild?.with?.platforms, 'linux/amd64');
  assert.equal(memoryDockerBuild?.with?.outputs, 'type=local,dest=${{ runner.temp }}/release-service-input');
  assert.equal(memoryDockerBuild?.with?.['cache-from'], 'type=gha,scope=service-release-input');
  assert.equal(memoryDockerBuild?.with?.['cache-to'], "${{ github.event_name != 'pull_request' && 'type=gha,mode=max,scope=service-release-input,ignore-error=true' || '' }}");
  assert.match(String(memoryDockerBuild?.with?.['build-args']), /MTC_BUILD_GIT_SHA_INPUT=\$\{\{ github\.sha \}\}/);
  assert.match(String(memoryDockerBuild?.with?.['build-args']), /MTC_BUILD_TARGET_INPUT=\$\{\{ steps\.release-input\.outputs\.target \}\}/);
  contains('Dockerfile', 'FROM scratch AS release-input-export');
  contains('Dockerfile', 'FROM ${RUNTIME_IMAGE} AS release-input-smoke');
  contains('Dockerfile.release', 'COPY --chmod=0555 --from=release-input /memeloop-token-center /usr/local/bin/memeloop-token-center');
  contains('Dockerfile', 'COPY --from=web-builder /build/web/dist /release-input/web');
  contains('Dockerfile.release', 'COPY --from=release-input /web /usr/share/memeloop-token-center/web');
  contains('Dockerfile.release', '["/usr/local/bin/memeloop-token-center", "verify-plugin-runtime"]');
  contains('Dockerfile.release', '["/usr/local/bin/install-plugin-oci", "--mtc-cosign-runtime-check"]');
  contains('Dockerfile.plugin-installer.release', '["/usr/local/bin/install-plugin-oci", "--mtc-cosign-runtime-check"]');
  contains('src/plugin_runtime_companions.rs', 'std::env::current_exe()?');
  contains('src/plugin_runtime_companions.rs', 'PLUGIN_INSTALLER_FILENAME');
  assert.ok(!read('src/plugin/application/installation.rs').includes('/usr/local/bin/install-plugin-oci'));
  assert.ok(!read('src/plugin/application/installation.rs').includes('LD_LIBRARY_PATH", "/usr/local/lib'));
  assert.ok(!read('src/plugin_runtime_companions.rs').includes('/usr/local/bin/cosign'));
  assert.ok(!read('Dockerfile.release').includes('npm run build'));
  assert.equal(memoryBinary?.needs, undefined);
  assert.deepEqual(memoryBinary?.outputs, {
    memory: '${{ steps.memory-scope.outputs.memory }}',
    fixture_sha256: "${{ steps.fixture-upload.outcome == 'success' && steps.fixture-pack.outputs.sha256 || '' }}",
    gateway_sha256: '${{ steps.gateway.outputs.sha256 }}',
    gateway_xz_sha256: '${{ steps.gateway-xz.outputs.sha256 }}',
  });
  const gateway = memoryBinary?.steps?.find(step => step.with?.name === 'http-gateway-${{ github.sha }}');
  const compressedGateway = '${{ runner.temp }}/http-gateway/memeloop-token-center.xz';
  assert.equal(gateway?.with?.path, compressedGateway);
  assert.equal(gateway?.with?.['compression-level'], 0);
  const compressGateway = memoryBinary?.steps?.find(step => step.name === 'Compress the gateway for artifact transport');
  const buildGateway = "steps.release-input.outcome == 'success'";
  assert.equal(compressGateway?.if, buildGateway);
  assert.equal(compressGateway?.id, 'gateway-xz');
  assert.match(compressGateway?.run ?? '', /sha256sum < "\$RUNNER_TEMP\/http-gateway\/memeloop-token-center\.xz".*GITHUB_OUTPUT/);
  assert.match(compressGateway?.run ?? '', /xz -6 -c "\$RUNNER_TEMP\/memory-binary\/memeloop-token-center"/);
  assert.match(compressGateway?.run ?? '', /> "\$RUNNER_TEMP\/http-gateway\/memeloop-token-center\.xz"/);
  for (const name of ['signed-host-contracts', 'web-e2e', 'migration-smoke']) {
    const job = parsed.jobs?.[name];
    assert.deepEqual(job?.needs, ['changes', 'memory-binary']);
    const action: WorkflowStep | undefined = job?.steps?.find(step => step.uses === './.github/actions/restore-gateway');
    assert.equal(action?.if, name === 'web-e2e' ? undefined : "needs.memory-binary.outputs.memory == 'true'");
    assert.equal(action?.with?.sha256, '${{ needs.memory-binary.outputs.gateway_sha256 }}');
    assert.equal(action?.with?.['compressed-sha256'], '${{ needs.memory-binary.outputs.gateway_xz_sha256 }}');
  }
  const { runs: restoreGateway } = parse(read('.github/actions/restore-gateway/action.yml')) as { runs: { steps: WorkflowStep[] } };
  const [internal, downloadGateway, fallbackGateway, verifyGateway, seed] = restoreGateway.steps;
  assert.equal(internal?.if, "runner.environment == 'self-hosted'");
  assert.equal(internal?.['continue-on-error'], true);
  assert.match(internal?.run ?? '', /ci-storage\.sh get gateway\.xz gateway\.xz "\$XZ_SHA256"[\s\S]*sha256sum --check --strict/);
  assert.equal(downloadGateway?.id, 'gateway');
  assert.equal(downloadGateway?.if, "steps.internal.outcome != 'success'");
  assert.match(downloadGateway?.uses ?? '', /^actions\/download-artifact@[0-9a-f]{40}$/);
  assert.equal(downloadGateway?.['continue-on-error'], true);
  assert.equal(downloadGateway?.with?.name, gateway?.with?.name);
  assert.equal(downloadGateway?.with?.path, '${{ runner.temp }}/http-gateway');
  assert.equal(fallbackGateway?.if, "steps.gateway.outcome == 'failure'");
  assert.equal(fallbackGateway?.uses, downloadGateway?.uses);
  assert.deepEqual(fallbackGateway?.with, {
    name: 'memory-binary-${{ github.sha }}',
    path: '${{ runner.temp }}/gateway-fallback',
  });
  assert.equal(fallbackGateway?.['continue-on-error'], undefined);
  assert.equal(verifyGateway?.if, undefined);
  assert.equal(verifyGateway?.['continue-on-error'], undefined);
  assert.equal(verifyGateway?.env?.DOWNLOAD_OUTCOME, "${{ steps.internal.outcome == 'success' && 'success' || steps.gateway.outcome }}");
  assert.equal(verifyGateway?.env?.GATEWAY_SHA256, '${{ inputs.sha256 }}');
  assert.equal(verifyGateway?.env?.XZ_SHA256, '${{ inputs.compressed-sha256 }}');
  assert.equal(seed?.if, "runner.environment == 'self-hosted' && steps.gateway.outcome == 'success'");
  assert.equal(seed?.['continue-on-error'], true);
  assert.match(seed?.run ?? '', /ci-storage\.sh put gateway\.xz memeloop-token-center\.xz "\$XZ_SHA256"/);
  const restoreScript = verifyGateway?.run ?? '';
  assert.match(restoreScript, /success\)\s+printf .*"\$XZ_SHA256".*sha256sum --check --strict\s+xz -dc "\$RUNNER_TEMP\/http-gateway\/memeloop-token-center\.xz" > memeloop-token-center/);
  assert.match(restoreScript, /failure\) cp "\$RUNNER_TEMP\/gateway-fallback\/memeloop-token-center" memeloop-token-center/);
  assert.match(restoreScript, /esac\s+printf .*"\$GATEWAY_SHA256" \| sha256sum --check --strict\s+chmod 0755 memeloop-token-center\s+echo "MTC_RELEASE_GATEWAY_BINARY=/);
  assert.doesNotMatch(restoreScript, /\bcargo\b/);
  assert.match(verifyGateway?.run ?? '', /MTC_RELEASE_GATEWAY_BINARY=.*memeloop-token-center.*GITHUB_ENV/);
  const memoryScope = memoryBinary?.steps?.find((step) => step.id === 'memory-scope');
  assert.match(memoryScope?.run ?? '', /detect-expensive-ci-scopes\.ts.*--verified-merge/);
  assert.equal(memoryDockerBuild?.if, buildGateway);
  const [pack, upload, ...scopedSteps] = memoryBinary!.steps!.slice(memoryBinary!.steps!.indexOf(memoryScope!) + 1);
  assert.equal(pack?.id, 'fixture-pack');
  assert.equal(pack?.if?.replace(/\s+/g, ' '), [
    "steps.memory-scope.outputs.rust == 'true' && github.repository == 'memeloop-online/memeloop-token-center' &&",
    "github.triggering_actor == github.actor && ((github.event_name == 'push' && github.ref == 'refs/heads/master') ||",
    "(github.event_name == 'pull_request' && github.event.pull_request.head.repo.full_name == github.repository &&",
    "github.event.pull_request.user.type == 'User' && github.event.sender.type == 'User'))",
  ].join(' '));
  assert.equal(pack?.['continue-on-error'], true);
  assert.equal(pack?.['timeout-minutes'], 2);
  const pins = parsed.jobs!['signed-host-contracts']!.env!;
  assert.deepEqual(pack?.env, { image: pins.MTC_FIXTURE_INSTALLER, revision: pins.MTC_FIXTURE_INSTALLER_REVISION });
  inOrder(pack?.run ?? '', [
    'docker pull --platform linux/amd64 "$image"', 'docker image inspect "$image"',
    '.RepoDigests | index($image) != null', '.Config.Labels["org.opencontainers.image.revision"] == $revision',
    'docker create --pull=never --platform linux/amd64 "$image"', 'for binary in install-plugin-oci cosign',
    'docker cp "$container:/usr/local/bin/$binary"', '"$image" "$revision" > source',
    'tar -czf "$RUNNER_TEMP/fixture.tar.gz" source usr/local/bin/install-plugin-oci usr/local/bin/cosign',
    'sha256sum "$RUNNER_TEMP/fixture.tar.gz"', '>> "$GITHUB_OUTPUT"',
  ]);
  assert.equal(upload?.id, 'fixture-upload');
  assert.equal(upload?.if, "steps.fixture-pack.outcome == 'success'");
  assert.equal(upload?.with?.name, 'signed-host-installer-${{ github.sha }}');
  assert.equal(upload?.with?.path, '${{ runner.temp }}/fixture.tar.gz');
  assert.deepEqual(scopedSteps.slice(-3).map(step => step.id), ['crane-cache', 'crane-verify', 'crane-upload']);
  assert.equal(scopedSteps[0]?.id, 'release-input');
  assert.equal(scopedSteps[0]?.if, "steps.memory-scope.outputs.memory == 'true' || steps.memory-scope.outputs.web == 'true'");
  for (const step of scopedSteps.slice(1, -3)) {
    assert.equal(step.if, buildGateway, 'both gateway artifacts must cover web-only and memory builds');
  }
  assert.equal(rust?.if, "needs.changes.outputs.rust == 'true'");
  assert.equal(web?.if, "needs.changes.outputs.web == 'true'");
  assert.equal(migration?.if, "needs.changes.outputs.migration == 'true'");
  assert.ok(web?.needs?.includes('changes'));
  assert.ok(rust?.needs?.includes('changes'));
  assert.ok(migration?.needs?.includes('changes'));
  assert.equal(releaseInputAssembly?.if, "(github.event_name == 'pull_request' || github.event_name == 'workflow_dispatch') && needs.memory-binary.outputs.memory == 'true'");
  const releaseInputAssemblyNeeds = Array.isArray(releaseInputAssembly?.needs)
    ? releaseInputAssembly.needs
    : releaseInputAssembly?.needs === undefined ? [] : [releaseInputAssembly.needs];
  assert.deepEqual(new Set(releaseInputAssemblyNeeds), new Set(['memory-binary']));
  const assemblyDownload = releaseInputAssembly?.steps?.find((step) => step.uses?.startsWith('actions/download-artifact@'));
  assert.equal(assemblyDownload?.with?.name, 'memory-binary-${{ github.sha }}');
  assert.equal(assemblyDownload?.with?.path, '${{ runner.temp }}/release-service-input');
  const assemblySteps = releaseInputAssembly?.steps ?? [];
  const buildIndex = assemblySteps.findIndex((step) => step.uses?.startsWith('docker/build-push-action@'));
  const inputVerificationIndex = assemblySteps.findIndex((step) => step.run === 'node scripts/ci/verify-release-service-input.ts "$RUNNER_TEMP/release-service-input" "$GITHUB_SHA"');
  assert.ok(assemblyDownload && assemblySteps.indexOf(assemblyDownload) < inputVerificationIndex && inputVerificationIndex < buildIndex);
  assert.equal(assemblySteps[inputVerificationIndex]?.if, undefined);
  const assemblyBuild = assemblySteps[buildIndex];
  assert.equal(assemblyBuild?.with?.file, '${{ matrix.dockerfile }}');
  assert.equal(assemblyBuild?.with?.load, true);
  const localTag = 'release-license-contract:${{ matrix.cache_scope }}';
  assert.equal(assemblyBuild?.with?.tags, localTag);
  assert.equal(assemblyBuild?.with?.push, undefined);
  assert.equal(assemblyBuild?.with?.outputs, undefined);
  assert.match(String(assemblyBuild?.with?.['build-contexts']), /^release-input=\$\{\{ runner\.temp \}\}\/release-service-input\s*$/);
  assert.deepEqual(releaseInputAssembly?.strategy?.matrix?.include, [
    { dockerfile: 'Dockerfile.release', cache_scope: 'service' },
    { dockerfile: 'Dockerfile.plugin-installer.release', cache_scope: 'plugin-installer' },
  ]);
  const assemblyVerification = assemblySteps[buildIndex + 1];
  assert.equal(assemblyVerification?.name, 'Verify licenses in the final image filesystem');
  assert.equal(assemblyVerification?.if, undefined);
  assert.equal(assemblyVerification?.env?.IMAGE, localTag);
  const verification = assemblyVerification?.run ?? '';
  assert.match(verification, /container=\$\(docker create "\$IMAGE"\)/);
  assert.ok(verification.includes('docker cp "$container:/usr/share/licenses/memeloop-token-center/third-party/." "$RUNNER_TEMP/final-licenses"'));
  assert.match(verification, /for name in object_store-LICENSE object_store-NOTICE humantime-duration-LICENSE-APACHE humantime-duration-LICENSE-MIT; do\s+test -s "\$RUNNER_TEMP\/final-licenses\/\$name"\s+cmp "\$RUNNER_TEMP\/release-service-input\/third-party-licenses\/\$name" "\$RUNNER_TEMP\/final-licenses\/\$name"\s+done/);
  const installerContract = assemblySteps[buildIndex + 2];
  assert.equal(installerContract?.if, "github.event_name == 'pull_request' && matrix.cache_scope == 'plugin-installer'");
  assert.deepEqual(installerContract?.env, { MTC_PLUGIN_INSTALLER_IMAGE: localTag });
  assert.equal(installerContract?.run, 'node --test tests/ops/plugin-installer-image-contract.test.ts');
  assert.equal(installerContract?.['continue-on-error'], undefined);
  assert.equal(parsed.jobs?.packaging?.if, undefined, 'packaging must remain unconditional');
  assert.equal(parsed.jobs?.['archive-contract']?.needs, 'changes');
  assert.equal(parsed.jobs?.['archive-contract']?.if, "github.event_name == 'pull_request' && needs.changes.outputs.archive != 'false'");
  assert.equal(parsed.jobs?.['api-contract']?.needs, 'changes');
  assert.equal(parsed.jobs?.['api-contract']?.if, '${{ !cancelled() }}');
  const scope = parsed.jobs?.changes?.steps?.find((step) => step.id === 'scope');
  assert.equal(parsed.jobs?.changes?.outputs?.backup, '${{ steps.scope.outputs.backup }}');
  assert.equal(parsed.jobs?.changes?.outputs?.schemas, '${{ steps.scope.outputs.schemas }}');
  assert.equal(scope?.env?.PR_HEAD_SHA, '${{ github.event.pull_request.head.sha }}');
  assert.ok(scope?.run?.includes('detect-expensive-ci-scopes.ts "$EVENT_NAME" --verified-merge "$GITHUB_OUTPUT"'));
  assert.ok(read('scripts/ci/detect-expensive-ci-scopes.ts').includes('--find-renames=100%'));

  const publish = parsed.jobs?.['publish-ghcr'];
  assert.ok(publish, 'publish-ghcr job is missing');
  assert.deepEqual(verifier?.needs, ['publish-ghcr']);
  assert.equal(
    String(verifier?.if).replace(/\s+/g, ' ').trim(),
    "always() && ((github.event_name == 'push' && (github.ref == 'refs/heads/master' || startsWith(github.ref, 'refs/tags/v'))) || (github.event_name == 'workflow_dispatch' && github.repository == 'memeloop-online/memeloop-token-center' && github.ref == 'refs/heads/master' && github.ref_protected == true)) && needs.publish-ghcr.result == 'success'",
    'verify-ghcr-release must not inherit skipped-ancestor propagation from publish prerequisites',
  );
  const publishSteps = publish.steps ?? [];
  const publishBuildIndex = publishSteps.findIndex((step) => step.id === 'build');
  assert.ok(publishBuildIndex >= 0, 'publish-ghcr build step is missing');
  const runtimeSmoke = publishSteps[publishBuildIndex + 1];
  assert.equal(runtimeSmoke?.name, 'Start the exact published service image');
  assert.equal(runtimeSmoke?.if, "matrix.cache_scope == 'service'");
  assert.equal(runtimeSmoke?.env?.IMAGE, '${{ matrix.image }}');
  assert.equal(runtimeSmoke?.env?.DIGEST, '${{ steps.build.outputs.digest }}');

  const serializedMatrix = JSON.stringify((parsed.jobs?.['publish-ghcr'] as unknown as { strategy?: unknown })?.strategy);
  assert.match(serializedMatrix, /memeloop-token-center/);
  assert.match(serializedMatrix, /memeloop-token-center-plugin-installer/);
  assert.doesNotMatch(serializedMatrix, /importer/);
  const servicePublisher = publishSteps.find((step) => step.id === 'build');
  assert.match(String(servicePublisher?.with?.['build-contexts']), /^release-input=\$\{\{ runner\.temp \}\}\/release-service-input\s*$/);
  assert.match(serializedMatrix, /Dockerfile\.release/);
  assert.match(serializedMatrix, /Dockerfile\.plugin-installer\.release/);
  const githubRelease = parsed.jobs?.['publish-github-release'];
  assert.deepEqual(new Set(Array.isArray(githubRelease?.needs) ? githubRelease.needs : []), new Set(['changes', 'memory-binary', 'verify-ghcr-release']));
  assert.match(String(githubRelease?.if), /is_version_tag == 'true'/);
  assert.ok(githubRelease?.steps?.some((step) => step.run?.includes('create-github-release-assets.ts')));
  const releaseStep = githubRelease?.steps?.find((step) => step.run?.includes('gh release create'));
  assert.ok(releaseStep);
  assert.match(String(releaseStep?.run), /--prerelease --latest=false/);
  assert.match(String(releaseStep?.run), /release_flags=\(--latest\)/);
  assert.equal(releaseStep?.env?.IS_PRERELEASE, '${{ needs.changes.outputs.is_prerelease }}');
  const packaging = parsed.jobs?.packaging;
  assert.equal(packaging?.env?.KUBECONFORM_BIN, "${{ needs.changes.outputs.schemas != 'false' && '/tmp/kubeconform' || '' }}");
  assert.equal(packaging?.steps?.find(step => step.name === 'Install pinned Kubernetes schema validator')?.if, "env.KUBECONFORM_BIN != ''");
  const helmContract = packaging?.steps?.find(step => step.run?.includes('tests/ops/helm-packaging-contract.test.ts'));
  assert.ok(helmContract);
  assert.equal(helmContract.if, undefined);
  assert.equal(helmContract.env?.KUBECONFORM_BIN, undefined);
  const backupIf = "needs.changes.outputs.backup == 'true'";
  for (const name of backupPackagingSteps) {
    assert.equal(packaging?.steps?.find((step) => step.name === name)?.if, backupIf, name);
  }
  for (const name of backupPackagingArtifacts) {
    assert.equal(packaging?.steps?.find((step) => step.uses?.startsWith('actions/upload-artifact@') && step.with?.name === name)?.if, backupIf, name);
  }
  const cachedPluginBuild = packaging?.steps?.find((step) => step.name === 'Build the cached hardened plugin installer contract image');
  assert.equal(cachedPluginBuild?.with?.file, 'Dockerfile.plugin-installer');
  assert.equal(cachedPluginBuild?.if, "needs.changes.outputs.plugin_installer == 'true' && (github.event_name == 'pull_request' || github.event_name == 'workflow_dispatch')");
  assert.deepEqual(String(cachedPluginBuild?.with?.['cache-from']).trim().split('\n'), [
    'type=gha,scope=plugin-installer',
    'type=gha,scope=service-release-input',
  ]);
  assert.equal(cachedPluginBuild?.with?.['cache-to'], "${{ github.ref == 'refs/heads/master' && 'type=gha,mode=max,scope=plugin-installer' || '' }}");
  assert.equal(cachedPluginBuild?.with?.load, true);
  for (const line of workflow.split('\n').filter((line) => /cargo (?:build|clippy|test|run|tree)(?:\s|$)/.test(line))) assert.ok(line.includes('--locked'), `Cargo command lacks --locked: ${line}`);
  run(process.execPath, ['web/scripts/verify-github-workflow-policy.mjs', '.github/workflows/ci.yml', repository]);
});

test('normal CI dispatch runs all validation and publishes only protected official master', () => {
  const workflow = parse(read('.github/workflows/ci.yml')) as Workflow;
  assert.ok(Object.hasOwn(workflow.on ?? {}, 'workflow_dispatch'));
  assert.equal(workflow.on?.workflow_dispatch, null, 'dispatch must offer no gate-bypass inputs');
  const jobs = workflow.jobs ?? {};
  const outputs = { rust: 'true', web: 'true', browser_contracts: 'true', migration: 'true', memory: 'true', backup: 'true', plugin_installer: 'true', notes_tag: 'v1.0.0', is_version_tag: 'false', is_prerelease: 'false' };
  const prerequisites = ['changes', 'api-contract', 'packaging', 'memory-binary', 'web-e2e', 'web-browser', 'rust', 'signed-host-contracts', 'rust-suite', 'migration-smoke', 'release-input-assembly'];
  const needs = Object.fromEntries([...prerequisites, 'publish-ghcr', 'verify-ghcr-release'].map(name => [name, { result: 'success', outputs: { ...outputs } }]));
  const github = { event_name: 'workflow_dispatch', repository: 'memeloop-online/memeloop-token-center', ref: 'refs/heads/master', ref_protected: true };
  const steps = { 'memory-scope': { outputs: { memory: 'true', web: 'true' } }, 'release-input': { outcome: 'success' } };
  const admits = (condition: string | undefined, cancelled = false): boolean => {
    assert.ok(condition, 'a guarded job must have a condition');
    // These fixture expressions use GitHub's common boolean/equality subset.
    // Bracket access preserves hyphenated GitHub job identifiers in JavaScript.
    return runInNewContext(condition.replace(/^\$\{\{|\}\}$/g, '').replace(/needs\.([\w-]+)/g, 'needs["$1"]').replace(/steps\.([\w-]+)/g, 'steps["$1"]'), {
      github, needs, steps, always: () => true, cancelled: () => cancelled, startsWith: (value: string, prefix: string) => value.startsWith(prefix),
    }) === true;
  };
  for (const name of ['publish-ghcr', 'api-contract']) {
    assert.equal(admits(jobs[name]?.if, true), false, `${name}: a cancelled dispatch does not schedule new work`);
    assert.equal(admits(jobs[name]?.if), true);
  }
  needs.changes!.result = 'failure';
  assert.equal(admits(jobs['api-contract']?.if), true);
  needs.changes!.result = 'success';
  for (const name of ['publish-ghcr', 'verify-ghcr-release']) {
    assert.equal(admits(jobs[name]?.if), true, `${name}: protected official master`);
    for (const patch of [
      { ref: 'refs/heads/feature' }, { ref: 'refs/tags/v0.1.3' }, { ref_protected: false },
      { repository: 'fork/memeloop-token-center' }, { event_name: 'pull_request' },
    ]) {
      const original = { ...github };
      Object.assign(github, patch);
      assert.equal(admits(jobs[name]?.if), false, `${name}: ${JSON.stringify(patch)}`);
      Object.assign(github, original);
    }
  }
  assert.deepEqual(new Set(jobs['publish-ghcr']?.needs), new Set(prerequisites));
  for (const name of prerequisites) {
    for (const result of ['failure', 'cancelled', 'skipped']) {
      needs[name]!.result = result;
      assert.equal(admits(jobs['publish-ghcr']?.if), false, `${name}: ${result} must block full-scope dispatch`);
    }
    needs[name]!.result = 'success';
  }
  needs['publish-ghcr']!.result = 'skipped';
  assert.equal(admits(jobs['verify-ghcr-release']?.if), false);
  needs['publish-ghcr']!.result = 'success';
  for (const name of ['web-e2e', 'web-browser', 'rust', 'signed-host-contracts', 'rust-suite', 'migration-smoke', 'release-input-assembly']) {
    assert.equal(admits(jobs[name]?.if), true, `${name} must execute on dispatch`);
  }
  assert.equal(jobs['memory-binary']?.if, undefined, 'memory scope must run independently on dispatch');
  const memoryBuild = jobs['memory-binary']?.steps?.find(step => step.name === 'Build, runtime-smoke, and export the exact Docker-native service input');
  const input = jobs['memory-binary']?.steps?.find(step => step.id === 'release-input');
  for (const [memory, web] of [[false, false], [true, false], [false, true], [true, true]] as const) {
    steps['memory-scope'].outputs = { memory: String(memory), web: String(web) };
    steps['release-input'].outcome = admits(input?.if) ? 'success' : 'skipped';
    assert.equal(admits(memoryBuild?.if), memory || web);
  }
  steps['release-input'].outcome = 'failure';
  assert.equal(admits(memoryBuild?.if), false);
  steps['release-input'].outcome = 'success';
  const backupSteps = [
    ...backupPackagingSteps.map((name) => jobs.packaging?.steps?.find((step) => step.name === name)),
    ...backupPackagingArtifacts.map((name) => jobs.packaging?.steps?.find((step) => step.uses?.startsWith('actions/upload-artifact@') && step.with?.name === name)),
  ];
  for (const [backup, expected] of [['true', true], ['false', false]] as const) {
    needs.changes!.outputs.backup = backup;
    for (const step of backupSteps) assert.equal(admits(step?.if), expected, step?.name ?? String(step?.with?.name));
  }
  needs.changes!.outputs.backup = 'true';
  for (const name of ['Build the cached hardened plugin installer contract image', 'Build and exercise the hardened plugin installer image']) {
    assert.equal(admits(jobs.packaging?.steps?.find(step => step.name === name)?.if), true, name);
  }
  assert.equal(admits(jobs.packaging?.steps?.find(step => step.name === 'Validate the unchanged plugin installer contract statically')?.if), false);
  needs.changes!.outputs.is_version_tag = 'true';
  assert.equal(admits(jobs['publish-github-release']?.if), false, 'dispatch cannot create a versioned GitHub release');
  github.event_name = 'push';
  github.ref_protected = false;
  needs['release-input-assembly']!.result = 'skipped';
  assert.equal(admits(jobs['publish-ghcr']?.if), true, 'existing master push behavior');
  for (const [web, browser_contracts, e2e, browser, allowed] of [
    ['false', 'false', 'skipped', 'skipped', true],
    ['true', 'false', 'success', 'skipped', true],
    ['true', 'true', 'success', 'success', true],
    ['false', 'false', 'success', 'skipped', false],
    ['false', 'false', 'skipped', 'success', false],
    ['false', 'true', 'skipped', 'success', false],
    ['false', 'true', 'skipped', 'skipped', false],
    ['false', '', 'skipped', 'skipped', false],
    ['', 'false', 'skipped', 'skipped', false],
    ['true', '', 'success', 'skipped', false],
    ['true', 'false', 'success', 'success', false],
    ['true', 'false', 'skipped', 'skipped', false],
    ['true', 'true', 'success', 'skipped', false],
  ] as const) {
    Object.assign(needs.changes!.outputs, { web, browser_contracts });
    needs['web-e2e']!.result = e2e;
    needs['web-browser']!.result = browser;
    assert.equal(admits(jobs['publish-ghcr']?.if), allowed, `Web scopes ${web}/${browser_contracts}, results ${e2e}/${browser}`);
  }
  Object.assign(needs.changes!.outputs, { web: 'true', browser_contracts: 'true' });
  needs['web-e2e']!.result = needs['web-browser']!.result = 'success';
  assert.equal(admits(jobs['verify-ghcr-release']?.if), true);
  github.ref = 'refs/tags/v0.1.3';
  assert.equal(admits(jobs['publish-ghcr']?.if), true, 'existing validated version-tag push behavior');
  assert.equal(admits(jobs['verify-ghcr-release']?.if), true);
  assert.equal(admits(jobs['publish-github-release']?.if), true);
  needs.changes!.outputs.is_version_tag = 'false';
  assert.equal(admits(jobs['publish-ghcr']?.if), false, 'unvalidated version tags remain blocked');
  assert.equal(admits(jobs['publish-github-release']?.if), false);
});
