import assert from 'node:assert/strict';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import test from 'node:test';
import { rejected, repository, run } from './contract-helpers.ts';

type Change = readonly [status: string, ...paths: string[]];

function encoded(changes: readonly Change[]): string {
  return changes.flatMap(([status, ...paths]) => [status, ...paths]).join('\0') + (changes.length === 0 ? '' : '\0');
}

function scopeOutputs(event: 'pull_request' | 'push' | 'workflow_dispatch', changes: readonly Change[]): Record<string, string> {
  const temporary = mkdtempSync(join(tmpdir(), 'mtc-ci-scope-contract-'));
  try {
    const changed = join(temporary, 'changed.z');
    const output = join(temporary, 'output.txt');
    writeFileSync(changed, encoded(changes));
    writeFileSync(output, '');
    run(process.execPath, ['scripts/ci/detect-expensive-ci-scopes.ts', event, changed, output]);
    return Object.fromEntries(readFileSync(output, 'utf8').trim().split('\n').map((line) => line.split('=', 2)));
  } finally {
    rmSync(temporary, { recursive: true, force: true });
  }
}

// Keep existing matrix assertions focused on established scopes; backup is
// asserted directly by the backup-specific cases below.
function scopes(event: 'pull_request' | 'push' | 'workflow_dispatch', changes: readonly Change[]): Record<string, string> {
  const result = scopeOutputs(event, changes);
  delete result.backup;
  return result;
}

const webOnly = { rust: 'false', web: 'true', browser_contracts: 'true', migration: 'false', memory: 'false', plugin_installer: 'false' };
const staticContractsOnly = { rust: 'false', web: 'false', browser_contracts: 'false', migration: 'false', memory: 'false', plugin_installer: 'false' };
const full = { rust: 'true', web: 'true', browser_contracts: 'true', migration: 'true', memory: 'true', plugin_installer: 'false' };
const fullPlugin = { ...full, plugin_installer: 'true' };
const nonPrFull = { ...fullPlugin, backup: 'true' };

test('request test scope stays behind Rust test-only module boundaries', () => {
  for (const parent of ['src/api/proxy.rs', 'src/db/mod.rs']) {
    assert.match(readFileSync(join(repository, parent), 'utf8'), /^#\[cfg\(test\)\]\s+mod tests;$/m, parent);
  }
  assert.match(readFileSync(join(repository, 'src/db/tests/mod.rs'), 'utf8'), /^mod terminal_stats_write;$/m);
  assert.match(readFileSync(join(repository, 'src/db/requests/conversations.rs'), 'utf8'), /^#\[cfg\(test\)\]\s+mod archive_readiness_tests;$/m);
});

test('mandatory packaging preserves the Rust include_str! bootstrap token check for Helm-only PRs', () => {
  // role_bootstrap_tests::chart_disabled_tokens_are_the_reserved_non_authenticating_values
  // checks raw UTF-8, not just the rendered gateway environment.
  const auth = readFileSync(join(repository, 'src/api/auth.rs'), 'utf8');
  const tokens = auth.match(/^const DISABLED_BOOTSTRAP_SERVICE_TOKENS: \[&str; 2\] = \[\s*"([\w-]+)",\s*"([\w-]+)",\s*\];$/m);
  assert.ok(tokens, 'review the Helm-only scope if the Rust bootstrap token contract changes');
  const utf8 = new TextDecoder('utf-8', { fatal: true });
  for (const [index, name] of ['deployment', 'migration-job'].entries()) {
    const template = readFileSync(join(repository, `charts/memeloop-token-center/templates/${name}.yaml`));
    assert.ok(utf8.decode(template).includes(`value: "${tokens[index + 1]}"`), name);
  }
});

test('verified merge scope ignores a stale event base and fails closed for an unverified checkout', () => {
  const temporary = mkdtempSync(join(tmpdir(), 'mtc-ci-merge-scope-contract-'));
  const env = {
    ...process.env,
    GIT_CONFIG_GLOBAL: '/dev/null',
    GIT_CONFIG_NOSYSTEM: '1',
    GIT_AUTHOR_NAME: 'CI fixture', GIT_AUTHOR_EMAIL: 'fixture@example.test',
    GIT_COMMITTER_NAME: 'CI fixture', GIT_COMMITTER_EMAIL: 'fixture@example.test',
    GIT_AUTHOR_DATE: '2026-01-01T00:00:00Z', GIT_COMMITTER_DATE: '2026-01-01T00:00:00Z',
  };
  const git = (...args: string[]): string => run('git', args, { cwd: temporary, env }).trim();
  const commit = (message: string, ...parents: string[]): string => git(
    'commit-tree', git('write-tree'), ...parents.flatMap((parent) => ['-p', parent]), '-m', message,
  );
  try {
    git('init', '--quiet', '--initial-branch=fixture');
    mkdirSync(join(temporary, 'src'));
    mkdirSync(join(temporary, 'web'));
    writeFileSync(join(temporary, 'src/runtime.rs'), 'old base\n');
    writeFileSync(join(temporary, 'web/App.tsx'), 'old UI\n');
    // Reproduce the seven modifications and one new template in #1815.
    const chart = 'charts/memeloop-token-center';
    const deployment = `${chart}/templates/deployment.yaml`;
    const projector = `${chart}/templates/conversation-projector.yaml`;
    const helmEdits = [
      deployment, `${chart}/templates/_helpers.tpl`, `${chart}/templates/networkpolicy.yaml`,
      `${chart}/templates/rustfs.yaml`, `${chart}/values.yaml`, `${chart}/values.schema.json`,
      'tests/ops/helm-packaging-contract.test.ts',
    ];
    // The image PR changes seven existing files and adds one private fixture.
    const imageWorkflow = '.github/workflows/image-e2e-contract.yml';
    const sharedMock = 'tests/load/staging-peak/mock.ts';
    const imageEdits = ['burst', 'image-contract', 'mock', 'retirement-contract', 'verify']
      .map(name => `tests/ops/image-e2e/${name}.ts`);
    const imageFixtures = [...imageEdits, 'tests/ops/image-e2e/wave64.ts'];
    const cache = '.github/actions/rust-cache/action.yml';
    const packagingTest = 'tests/ops/release-packaging-contract.test.ts';
    for (const path of [...helmEdits, ...imageEdits, imageWorkflow, sharedMock, cache, packagingTest]) {
      mkdirSync(join(temporary, dirname(path)), { recursive: true });
      writeFileSync(join(temporary, path), `original ${path}\n`);
    }
    git('add', '.');
    const eventBase = commit('original event base');
    writeFileSync(join(temporary, 'web/App.tsx'), 'new UI\n');
    git('add', 'web/App.tsx');
    const prHead = commit('web-only PR', eventBase);
    git('read-tree', eventBase);
    writeFileSync(join(temporary, 'src/runtime.rs'), 'unrelated base advance\n');
    git('add', 'src/runtime.rs');
    const actualBase = commit('base advanced after event snapshot', eventBase);
    git('read-tree', prHead);
    git('add', 'src/runtime.rs');
    const merge = commit('actual checked out merge', actualBase, prHead);
    git('update-ref', 'HEAD', merge);
    assert.match(git('diff', '--name-only', eventBase, merge), /^src\/runtime\.rs$/m,
      'the stale event-base comparison must reproduce the unrelated runtime change');

    const resolve = (checkout: string, head: string) => {
      const output = join(temporary, 'scope-output.txt');
      writeFileSync(output, '');
      const result = run(process.execPath, [join(repository, 'scripts/ci/detect-expensive-ci-scopes.ts'), 'pull_request', '--verified-merge', output], {
        cwd: temporary, env: { ...env, BASE_SHA: eventBase, GITHUB_SHA: checkout, PR_HEAD_SHA: head },
      });
      const { archive, backup, schemas, unit_only, skip_host, loader, vectors, ...scopes } = Object.fromEntries(readFileSync(output, 'utf8').trim().split('\n').map((line) => line.split('=', 2)));
      assert.ok(archive === 'true' || archive === 'false');
      assert.ok(backup === 'true' || backup === 'false');
      return { archive, backup, schemas, unit_only, skip_host, loader, vectors, scopes, evidence: JSON.parse(result) as Record<string, unknown> };
    };
    const verified = resolve(merge, prHead);
    assert.equal(verified.archive, 'false');
    assert.equal(verified.backup, 'false');
    assert.equal(verified.schemas, 'false');
    assert.deepEqual(verified.scopes, webOnly);
    assert.equal(verified.evidence.comparison_base, actualBase);
    assert.equal(verified.evidence.change_count, 1);
    assert.equal(verified.evidence.force_full, false);
    for (const [checkout, head] of [[merge, actualBase], [merge, 'not-a-sha'], [prHead, prHead]]) {
      const fallback = resolve(checkout!, head!);
      assert.equal(fallback.unit_only, 'false');
      assert.equal(fallback.skip_host, 'false');
      assert.equal(fallback.loader, 'true');
      assert.equal(fallback.vectors, 'true');
      assert.equal(fallback.archive, 'true');
      assert.equal(fallback.backup, 'true');
      assert.equal(fallback.schemas, 'true');
      assert.deepEqual(fallback.scopes, fullPlugin);
      assert.equal(fallback.evidence.force_full, true);
    }
    const rustWithoutBrowser = { ...fullPlugin, browser_contracts: 'false' };
    for (const path of ['src/runtime.rs', 'tests/load/memory.ts']) {
      git('read-tree', actualBase);
      mkdirSync(join(temporary, 'tests/load'), { recursive: true });
      writeFileSync(join(temporary, path), 'candidate change\n');
      git('add', path);
      const candidate = commit('candidate', actualBase);
      const verifiedMerge = commit('merge candidate', actualBase, candidate);
      git('update-ref', 'HEAD', verifiedMerge);
      const resolved = resolve(verifiedMerge, candidate);
      assert.equal(resolved.skip_host, 'false');
      assert.deepEqual(resolved.scopes, (path.startsWith('src/') ? rustWithoutBrowser : full), path);
      assert.equal(resolved.backup, 'false', path);
    }
    const leaf = 'src/api/proxy/lifecycle/cancellation.rs';
    const requestPaths = [
      leaf, 'src/api/proxy.rs', 'src/gateway_body/carrier.rs', 'src/proxy_lifecycle/owner.rs',
      'src/db/requests/lifecycle/admission_lock_tests.rs', 'src/db/requests/pending_settlement.rs',
      'src/db/request_history/bootstrap.rs', 'src/db/request_pool.rs', 'src/db/gateway_persistence.rs',
      'src/db/history_immutable_outbox/event_capture.rs', 'src/db/tests/terminal_stats_write/exact_recovery.rs',
    ];
    const sql = 'ops/postgres/history-partition-indexes.sql';
    const docs = '.github/workflows/docs.yml';
    const requestOnly = { ...full, browser_contracts: 'false' };
    const requestTestsOnly = { ...requestOnly, web: 'false', migration: 'false' };
    const requestFixtures = { ...requestTestsOnly, memory: 'false' };
    const proxyTests = 'src/api/proxy/tests.rs';
    const statsTests = 'src/db/tests/terminal_stats_write.rs';
    const readinessTests = 'src/db/requests/conversations/archive_readiness_tests.rs';
    const archiveTest = 'src/api/proxy/tests/archive_terminal.rs';
    const recovery = 'src/db/tests/terminal_stats_write/recovery.rs';
    const semantic = 'src/db/tests/terminal_stats_write/semantic_isolation.rs';
    const statsTest = 'src/db/tests/terminal_stats_write/exact_recovery/finished.rs';
    const runtimeOnly = { ...requestOnly, migration: 'false' };
    const statsLock = 'src/db/stats_lock.rs';
    const terminal = 'src/db/requests/terminal_stats_write.rs';
    const conversation = 'src/db/requests/conversations.rs';
    const manifest = 'schemas/plugin-manifest.schema.json';
    const chartBuild = { ...full, memory: 'false' }; // web=true still builds the service input.
    const matrix: [paths: string[], verified: typeof full, fileListScope?: typeof full][] = [
      [imageFixtures, staticContractsOnly, staticContractsOnly],
      [[sharedMock], full, full],
      [[imageWorkflow], full, full],
      [[...imageFixtures, sharedMock], full, full],
      [[...imageFixtures, imageWorkflow], full, full],
      [[...imageFixtures, sharedMock, imageWorkflow], full, full],
      [[...imageFixtures, 'src/api/web.rs'], fullPlugin],
      [[...helmEdits, projector], staticContractsOnly, chartBuild],
      [[deployment], staticContractsOnly, chartBuild],
      [[deployment, `${chart}/templates/unknown.yaml`], chartBuild, chartBuild],
      [[deployment, `${chart}/Chart.yaml`], chartBuild, chartBuild],
      [[deployment, 'tests/ops/other.test.ts'], chartBuild, chartBuild],
      [[deployment, 'web/App.tsx'], chartBuild, chartBuild],
      [[deployment, 'src/api/auth.rs'], fullPlugin],
      [['web/e2e/overview-contract.test.ts', 'web/e2e/live/session-contract.test.ts'], { ...webOnly, web: 'false' }],
      [['web/e2e/overview-contract.test.ts', 'web/e2e/fixtures/page.tsx'], webOnly],
      [['web/e2e/step_definitions/session-contract.test.ts'], webOnly],
      [['src/worker/oauth_refresh_cas_tests.rs'], { ...staticContractsOnly, rust: 'true' }],
      [[cache], { ...staticContractsOnly, rust: 'true' }, full],
      [[cache, packagingTest], { ...staticContractsOnly, rust: 'true' }, full],
      [[cache, 'src/runtime.rs'], fullPlugin],
      [[cache, 'web/App.tsx'], full, full],
      [['src/api/proxy/tests/soonest_reset.rs'], requestTestsOnly],
      [[proxyTests], requestTestsOnly],
      [[statsTests], requestFixtures],
      [[statsTest], requestFixtures],
      [[archiveTest], requestFixtures],
      [[proxyTests, 'src/api/proxy/tests/cancellation.rs', 'src/api/proxy/tests/chat_sse_usage/settlement.rs',
        statsTests, statsTest], requestTestsOnly],
      [[statsTests, terminal], requestOnly],
      [[proxyTests, 'src/api/proxy/tests_extra.rs'], requestOnly],
      [[proxyTests, 'src/db/tests/terminal_stats_write_extra.rs'], rustWithoutBrowser],
      [[statsTest, 'web/App.tsx'], fullPlugin],
      [[proxyTests, readinessTests, 'tests/ops/helm-packaging-contract.test.ts', 'web/e2e/example.test.ts'], full],
      [[proxyTests, 'migrations/common/0174_change.sql'], fullPlugin],
      [['tests/cucumber.rs', 'tests/steps/request_steps.rs'], { ...staticContractsOnly, rust: 'true' },
        { ...full, memory: 'false' }],
      [['src/api/proxy/tests/soonest_reset.rs', 'src/api/proxy/routing.rs'], requestOnly],
      [['src/worker/oauth_refresh_cas_tests.rs', 'src/worker.rs'], rustWithoutBrowser],
      [['src/archive/objects.rs', 'src/worker.rs'], rustWithoutBrowser],
      [requestPaths, requestOnly],
      [['src/db/migrations/mod.rs', 'src/db/migrations/online173_tests.rs', 'src/db/migrations/terminal_order.rs',
        terminal, recovery, 'src/worker.rs'], requestOnly],
      [[statsLock, 'scripts/maintenance/reconcile-observability-day.sql', 'tests/ops/request-stats-reconcile-static.ts'], runtimeOnly],
      [['src/db/requests/lifecycle.rs', 'src/db/requests/metered_usage_write.rs',
        'src/db/requests/metered_usage_write/daily.rs', terminal], runtimeOnly],
      [[conversation], requestOnly],
      [[conversation, 'tests/ops/helm-packaging-contract.test.ts'], rustWithoutBrowser],
      [[manifest, 'src/provider/catalog.rs', 'src/oauth.rs'], fullPlugin],
      [['src/db/migrations/observation_prefix.rs', conversation, 'src/db/requests/conversations/prefix_storage.rs'], requestOnly],
      [['src/db/requests/conversations/prefix_storage.rs'], requestOnly],
      [[manifest, 'src/api/codex_transport/bad_request.rs', 'src/api/proxy/routing.rs', 'src/api/proxy/routing/codex/retry.rs',
        'src/plugin/provider_forward.rs', 'src/plugin/provider_forward/retry.rs'], { ...runtimeOnly, plugin_installer: 'true' }],
      [[conversation, 'src/db/requests/conversations/archive_readiness_tests.rs', terminal, 'src/worker.rs'], requestOnly],
      [['src/db/allocation.rs', 'src/db/allocation_history.rs'], runtimeOnly],
      ...['src/config.rs', 'src/db/stats_lock_extra.rs']
        .map((other): [string[], typeof full] => [[statsLock, other], rustWithoutBrowser]),
      ...['src/api/web.rs', 'src/provider/catalog.rs', 'web/src/operator/RuntimeSettings.tsx',
        'tests/load/postgres_explain.ts', 'tests/load/seed_postgres_observability.sql',
        'schemas/key-create.schema.json', 'migrations/common/0174_change.sql']
        .map((other): [string[], typeof full] => [[statsLock, other], fullPlugin]),
      [[docs], staticContractsOnly],
      [['docs/docs/guide.md'], staticContractsOnly],
      [['docs/docs/guide.md', 'web/App.tsx'], webOnly],
      [[docs, 'docs/docs/guide.md'], staticContractsOnly],
      [[docs, leaf], fullPlugin],
      [['src/db/requests/stats.rs'], requestOnly],
      [[leaf, 'src/db/requests/conversations.rs'], requestOnly],
      [[sql, 'ops/postgres/README.md', 'ops/postgres/history-partition-backfill.sql'], staticContractsOnly],
      [['ops/postgres/unknown.sql'], full],
      [[sql, 'ops/postgres/unknown.sql'], full],
      [['ops/postgres/unknown.md'], full],
      [[sql, 'ops/postgres/driver.ts'], full],
      [[sql, 'migrations/postgres/0001_init.sql'], fullPlugin],
    ];
    for (const other of [
      'web/App.tsx', 'openapi/openapi.yaml', 'src/db/credentials/service_tokens.rs',
      'src/db/requests/data.sql', 'unknown.txt', sql,
    ]) matrix.push([[leaf, other], fullPlugin]);
    for (const other of ['src/bin/install-plugin-oci.rs', 'src/api/routes/control.rs', 'src/db/session_analytics.rs',
      'src/db/plugin_installer_network.rs', 'src/db/requests_extra.rs']) matrix.push([[leaf, other], rustWithoutBrowser]);
    for (const [paths, expected, fileListScope] of matrix) {
      git('read-tree', actualBase);
      for (const path of paths) {
        mkdirSync(join(temporary, path.slice(0, path.lastIndexOf('/') + 1)), { recursive: true });
        writeFileSync(join(temporary, path), `changed ${path}\n`);
        git('add', path);
      }
      const candidate = commit('review browser boundary', actualBase);
      const checkout = commit('verified browser boundary', actualBase, candidate);
      git('update-ref', 'HEAD', checkout);
      const result = resolve(checkout, candidate);
      assert.deepEqual(result.scopes, expected, paths.join(', '));
      if (paths.length === 1 && paths[0] === conversation) {
        assert.equal(result.skip_host, 'true');
        assert.equal(result.loader, 'false');
        assert.equal(result.vectors, 'false');
      }
      if (paths.includes('src/plugin/provider_forward.rs')) assert.equal(result.loader, 'true');
      if (expected === requestFixtures) assert.equal(result.skip_host, 'true');
      if (paths.includes('src/api/proxy/tests/soonest_reset.rs') || paths.includes('src/plugin/provider_forward.rs')) {
        assert.equal(result.skip_host, 'false');
      }
      if (paths.includes(deployment)) {
        assert.equal(result.backup, 'true');
        assert.equal(result.schemas, 'true');
        assert.equal(result.evidence.helm_only_pr, expected.web === 'false');
      }
      if (paths.includes(imageWorkflow)) {
        assert.equal(result.backup, 'true');
      }
      if (paths.includes(projector)) {
        assert.equal(result.evidence.change_count, 8);
        const output = join(temporary, 'helm-push.txt');
        run(process.execPath, [join(repository, 'scripts/ci/detect-expensive-ci-scopes.ts'), 'push', '--verified-merge', output], {
          cwd: temporary, env: { ...env, GITHUB_SHA: checkout, GITHUB_EVENT_BEFORE: actualBase, GITHUB_EVENT_AFTER: checkout },
        });
        assert.deepEqual(Object.fromEntries(readFileSync(output, 'utf8').trim().split('\n').map(line => line.split('=', 2))),
          { ...full, backup: 'true' }, 'the same eight paths on master must still build and test the service');
      }
      if (paths.includes(cache)) assert.equal(result.backup, expected.web);
      assert.equal(result.unit_only, String(expected.rust === 'true' && expected.web === 'false'
        && (paths.includes(cache) || paths.every(path => path.startsWith('src/')))), paths.join(', '));
      if (paths.some(path => path.startsWith('src/db/') || path === 'src/api/proxy.rs')) {
        assert.equal(result.archive, 'true', paths.join(', '));
      }
      const changes = paths.map(path => ['M', path] as Change);
      const unverified = paths.every(path => /^(docs|web)\//.test(path)) ? webOnly
        : paths.every(path => path.startsWith('ops/') || path === docs || path.startsWith('docs/')) ? full : fullPlugin;
      assert.deepEqual(scopes('pull_request', changes), fileListScope ?? unverified,
        `unverified file list: ${paths.join(', ')}`);
      assert.deepEqual(scopes('workflow_dispatch', changes), fullPlugin);
      assert.deepEqual(scopes('push', changes), fullPlugin);
    }
    git('read-tree', actualBase);
    git('update-index', '--add', '--cacheinfo', `120000,${git('rev-parse', `${actualBase}:${deployment}`)},${projector}`);
    const link = commit('projector symlink', actualBase);
    const linkMerge = commit('merge projector symlink', actualBase, link);
    git('update-ref', 'HEAD', linkMerge);
    assert.deepEqual(resolve(linkMerge, link).scopes, chartBuild, 'a symlink is not a reviewed template');
    const scopeCases: readonly [paths: string[], backup: string, schemas?: string, archive?: string][] = [
      [['README.md'], 'false'],
      [['tests/deployment/cnpg-backup/contract.test.ts'], 'true'],
      [['charts/memeloop-token-center/templates/deployment.yaml'], 'true'],
      [['.github/workflows/ci.yml'], 'true', 'false', 'true'],
      [['scripts/ci/detect-expensive-ci-scopes.ts', 'tests/ops/ci-scope-contract.test.ts'], 'true', 'false'],
      [[archiveTest, 'src/api/proxy/tests/gateway_persistence.rs', recovery, 'src/db/tests/proxy_lifecycle.rs'], 'false'],
      [[archiveTest, recovery, statsTests], 'false', 'false', 'true'],
      [[semantic, recovery], 'false', 'false', 'true'],
      [['.github/actions/archive-contract/archive.ts'], 'true', 'false', 'true'],
      [['scripts/deploy/render.ts'], 'true'],
      [['tests/ops/helm-packaging-contract.test.ts'], 'false', 'true'],
      [['scripts/ci/fixture-image.ts'], 'true'],
      [['package-lock.json'], 'true'],
    ];
    for (const [paths, expected, expectedSchemas = expected, expectedArchive = 'false'] of scopeCases) {
      git('read-tree', actualBase);
      for (const path of paths) {
        mkdirSync(join(temporary, path.slice(0, path.lastIndexOf('/') + 1)), { recursive: true });
        writeFileSync(join(temporary, path), `backup scope ${path}\n`);
        git('add', path);
      }
      const candidate = commit('backup scope candidate', actualBase);
      const checkout = commit('backup scope merge', actualBase, candidate);
      git('update-ref', 'HEAD', checkout);
      const result = resolve(checkout, candidate);
      assert.equal(result.backup, expected, paths.join(', '));
      assert.equal(result.schemas, expectedSchemas, paths.join(', '));
      assert.equal(result.archive, expectedArchive, paths.join(', '));
    }
    // Exercise the real standalone recipe in both trees, not a path-only CI exemption.
    const ci = '.github/workflows/ci.yml';
    const workflow = readFileSync(join(repository, ci), 'utf8');
    // The runner/cache change relative to the packaging baseline has eight modified files.
    const runnerInputs = [
      '.config/nextest.toml', '.github/actions/restore-gateway/action.yml', '.github/actions/rust-cache/action.yml',
      '.github/workflows/compact-carrier.yml', '.github/workflows/conversation-objects.yml',
      '.github/workflows/request-capture-timing.yml', 'tests/ops/release-packaging-contract.test.ts',
    ];
    git('read-tree', actualBase);
    mkdirSync(join(temporary, dirname(ci)), { recursive: true });
    writeFileSync(join(temporary, ci), workflow);
    for (const path of runnerInputs) {
      mkdirSync(join(temporary, dirname(path)), { recursive: true });
      writeFileSync(join(temporary, path), 'before\n');
    }
    git('add', ci, ...runnerInputs);
    const recipeBase = commit('existing native installer contract', actualBase);
    const missingBase = commit('merge adding the workflow', actualBase, recipeBase);
    git('update-ref', 'HEAD', missingBase);
    assert.deepEqual(resolve(missingBase, recipeBase).scopes, fullPlugin, 'missing first-parent recipe keeps the standalone build');
    assert.deepEqual(scopes('pull_request', [ci, ...runnerInputs].map(path => ['M', path] as Change)), fullPlugin);
    for (const [body, extra, expected] of [
      [workflow, undefined, 'false'],
      [workflow, proxyTests, 'false'],
      [workflow.replace('file: Dockerfile.plugin-installer\n', 'file: Dockerfile.other\n'), undefined, 'true'],
      [workflow.replace('tags: mtc-plugin-installer-contract:', 'tags: other-installer:'), undefined, 'true'],
      ...['Dockerfile.plugin-installer', 'Dockerfile.plugin-installer.release', 'Dockerfile', '.dockerignore',
        'Cargo.lock', 'packaging/cosign/patch', 'src/bin/install-plugin-oci.rs',
        '.config/other.toml', '.github/workflows/other.yml',
        'tests/ops/plugin-installer-image-contract.test.ts', 'unknown-input'].map(path => [workflow, path, 'true'] as const),
    ] as const) {
      git('read-tree', recipeBase);
      writeFileSync(join(temporary, ci), `# unrelated CI edit\n${body}`);
      const changed = extra ? [...runnerInputs, extra] : runnerInputs;
      for (const path of changed) {
        mkdirSync(join(temporary, dirname(path)), { recursive: true });
        writeFileSync(join(temporary, path), 'test change\n');
      }
      git('add', ci, ...changed);
      const candidate = commit('installer scope candidate', recipeBase);
      const checkout = commit('installer scope merge', recipeBase, candidate);
      git('update-ref', 'HEAD', checkout);
      const result = resolve(checkout, candidate);
      assert.deepEqual(result.scopes, { ...fullPlugin, plugin_installer: expected }, extra ?? 'workflow change');
      assert.equal(result.evidence.change_count, extra ? 9 : 8);
    }
    for (const [from, to, expected, archive] of [
      [deployment, projector, chartBuild, false],
      [leaf, 'web/moved.rs', fullPlugin, false], ['web/moved.rs', leaf, fullPlugin, false],
      [sql, 'migrations/moved.sql', fullPlugin, false], ['migrations/moved.sql', sql, fullPlugin, false],
      [statsLock, 'src/config.rs', rustWithoutBrowser, true], ['src/config.rs', statsLock, rustWithoutBrowser, true],
      [proxyTests, statsTest, requestTestsOnly, true],
      [archiveTest, 'src/api/proxy/tests/renamed.rs', requestFixtures, false],
      [recovery, semantic, requestFixtures, true], [semantic, recovery, requestFixtures, true],
      [terminal, statsTests, requestOnly, true], [statsTests, terminal, requestOnly, true],
      [proxyTests, 'web/moved.rs', fullPlugin, false], ['web/moved.rs', proxyTests, fullPlugin, false],
      [proxyTests, 'web/e2e/moved.rs', full, false], ['src/bin/install-plugin-oci.rs', proxyTests, rustWithoutBrowser, false],
    ] as const) {
      git('read-tree', actualBase);
      mkdirSync(join(temporary, from.slice(0, from.lastIndexOf('/'))), { recursive: true });
      writeFileSync(join(temporary, from), 'identical rename payload\n'); git('add', from);
      const base = commit('rename baseline', actualBase);
      git('update-index', '--force-remove', from);
      mkdirSync(join(temporary, to.slice(0, to.lastIndexOf('/'))), { recursive: true });
      writeFileSync(join(temporary, to), 'identical rename payload\n'); git('add', to);
      const candidate = commit('cross-boundary rename', base);
      const checkout = commit('verified rename', base, candidate); git('update-ref', 'HEAD', checkout);
      assert.match(git('diff', '--name-status', '--find-renames=100%', base, checkout), /^R100\t/m);
      const renamed = resolve(checkout, candidate);
      assert.deepEqual(renamed.scopes, expected, `${from} -> ${to}`);
      assert.equal(renamed.archive, String(archive), `${from} -> ${to}`);
    }
    git('update-ref', 'HEAD', prHead);
    assert.deepEqual(resolve(prHead, prHead).scopes, fullPlugin, 'one-parent checkout must not grant skips');
    const octopus = commit('unexpected three-parent merge', actualBase, prHead, eventBase);
    git('update-ref', 'HEAD', octopus);
    assert.deepEqual(resolve(octopus, prHead).scopes, fullPlugin, 'three-parent checkout must not grant skips');
  } finally {
    rmSync(temporary, { recursive: true, force: true });
  }
});

test('scope matrix skips expensive service gates only for presentation or static-contract pull requests', () => {
  const matrix: readonly [label: string, changes: readonly Change[], expected: Record<string, string>][] = [
    ['PR 66-shaped web source and browser contract', [['M', 'web/src/useAnchoredPopover.ts'], ['A', 'web/e2e/popover-width-browser-contract.test.ts']], webOnly],
    ['web deletion', [['D', 'web/e2e/obsolete-browser-contract.test.ts']], webOnly],
    ['web-only rename', [['R100', 'web/src/old.tsx', 'web/src/new.tsx']], webOnly],
    ['PR 251-shaped browser source, fixture, and design documentation', [
      ['M', 'docs/fluent-design-system.md'],
      ['M', 'web/e2e/fixtures/operator-overview.tsx'],
      ['M', 'web/src/operator/pages/RequestsPage.tsx'],
    ], webOnly],
    ['static release contract', [['M', 'tests/ops/release-packaging-contract.test.ts']], staticContractsOnly],
    ['static contract helper', [['M', 'tests/ops/contract-helpers.ts']], staticContractsOnly],
    ['static contract plus runtime source', [['M', 'tests/ops/release-packaging-contract.test.ts'], ['M', 'src/api/routes/control.rs']], fullPlugin],
    ['web build script', [['M', 'web/scripts/verify-github-workflow-policy.mjs']], webOnly],
    ['CI scope script', [['M', 'scripts/ci/detect-expensive-ci-scopes.ts']], full],
    ['production renamed into web', [['R100', 'src/api/routes.rs', 'web/src/routes.ts']], fullPlugin],
    ['web renamed into production', [['R100', 'web/src/routes.ts', 'src/api/routes.rs']], fullPlugin],
    ['documentation renamed into production', [['R100', 'docs/operator.md', 'src/operator.rs']], fullPlugin],
    ['shared manifest', [['M', 'package-lock.json']], full],
    ['Rust manifest', [['M', 'Cargo.lock']], fullPlugin],
    ['migration', [['D', 'migrations/0099_retired.sql']], fullPlugin],
    ['CI workflow', [['M', '.github/workflows/ci.yml']], fullPlugin],
    ['unknown path', [['A', 'future-runtime-input.txt']], full],
  ];
  for (const [label, changes, expected] of matrix) assert.deepEqual(scopes('pull_request', changes), expected, label);
});

test('backup scope always runs for non-PR and unverified pull-request runs', () => {
  assert.equal(scopeOutputs('pull_request', [['M', 'README.md']]).backup, 'true');
  assert.equal(scopeOutputs('push', [['M', 'README.md']]).backup, 'true');
  assert.equal(scopeOutputs('workflow_dispatch', []).backup, 'true');
});

test('known documentation and ordinary test paths preserve existing memory policy but not Rust or migration coverage', () => {
  assert.deepEqual(
    scopes('pull_request', [['M', 'docs/performance.md'], ['M', 'tests/route_management.rs']]),
    { rust: 'true', web: 'true', browser_contracts: 'true', migration: 'true', memory: 'false', plugin_installer: 'false' },
  );
});

test('the focused plugin UI workflow is manual because mandatory web CI already covers its browser contracts', () => {
  const pluginWorkflow = readFileSync(join(repository, '.github/workflows/plugin-ui-projection.yml'), 'utf8');
  const ciWorkflow = readFileSync(join(repository, '.github/workflows/ci.yml'), 'utf8');
  const webPackage = JSON.parse(readFileSync(join(repository, 'web/package.json'), 'utf8')) as { scripts?: Record<string, string> };

  assert.match(pluginWorkflow, /^  workflow_dispatch:/m);
  assert.doesNotMatch(pluginWorkflow, /^  pull_request:/m);
  assert.match(ciWorkflow, /MTC_REQUIRE_BROWSER=1 node --import tsx --test --test-concurrency=3 e2e\/\*-contract\.test\.ts e2e\/live\/\*-contract\.test\.ts/);
  const mandatoryContracts = webPackage.scripts?.['test:localization'] ?? '';
  assert.match(mandatoryContracts, /e2e\/\*-contract\.test\.ts/);
  for (const contract of [
    'e2e/plugin-ui-data-contract.test.ts',
    'e2e/plugin-ui-slot-browser-contract.test.ts',
    'e2e/operator-plugin-panel-browser-contract.test.ts',
  ]) assert.match(contract, /^e2e\/[^/]+-contract\.test\.ts$/);
});

test('manual CI always runs every gate without push, PR, checkout, or changed-path metadata', () => {
  assert.deepEqual(scopes('workflow_dispatch', [['M', 'web/src/App.tsx']]), fullPlugin);
  assert.deepEqual(scopes('workflow_dispatch', [['M', 'tests/ops/contract-helpers.ts']]), fullPlugin);
  assert.deepEqual(scopes('workflow_dispatch', []), fullPlugin);
  const temporary = mkdtempSync(join(tmpdir(), 'mtc-ci-dispatch-scope-'));
  try {
    for (const input of ['--verified-merge', join(temporary, 'nonexistent-diff.z')]) {
      const output = join(temporary, 'out');
      writeFileSync(output, '');
      const result = run(process.execPath, [join(repository, 'scripts/ci/detect-expensive-ci-scopes.ts'), 'workflow_dispatch', input, output], {
        cwd: temporary,
        env: { ...process.env, GITHUB_SHA: 'invalid', PR_HEAD_SHA: '', GITHUB_EVENT_BEFORE: '', GITHUB_EVENT_AFTER: '' },
      });
      assert.deepEqual(Object.fromEntries(readFileSync(output, 'utf8').trim().split('\n').map(line => line.split('=', 2))), nonPrFull);
      const evidence = JSON.parse(result);
      assert.equal(evidence.force_full, true);
      assert.equal(evidence.change_count, 0);
      assert.equal(evidence.comparison_base, undefined);
    }
  } finally { rmSync(temporary, { recursive: true, force: true }); }
});

test('pushes and malformed or empty pull-request diffs fail closed', () => {
  assert.deepEqual(scopes('push', [['M', 'web/src/App.tsx']]), fullPlugin);
  const temporary = mkdtempSync(join(tmpdir(), 'mtc-ci-scope-contract-'));
  try {
    const changed = join(temporary, 'changed.z');
    const output = join(temporary, 'output.txt');
    writeFileSync(output, '');
    writeFileSync(changed, '');
    rejected(process.execPath, ['scripts/ci/detect-expensive-ci-scopes.ts', 'pull_request', changed, output]);
    writeFileSync(changed, 'R100\0web/src/old.tsx\0');
    rejected(process.execPath, ['scripts/ci/detect-expensive-ci-scopes.ts', 'pull_request', changed, output]);
    writeFileSync(changed, 'X\0web/src/App.tsx\0');
    rejected(process.execPath, ['scripts/ci/detect-expensive-ci-scopes.ts', 'pull_request', changed, output]);
  } finally {
    rmSync(temporary, { recursive: true, force: true });
  }
});

test('verified push scopes use the complete before-after range and fail closed without it', () => {
  const temporary = mkdtempSync(join(tmpdir(), 'mtc-ci-push-scope-'));
  const env = { ...process.env, GIT_CONFIG_GLOBAL: '/dev/null', GIT_CONFIG_NOSYSTEM: '1', GIT_AUTHOR_NAME: 'CI fixture', GIT_AUTHOR_EMAIL: 'fixture@example.test', GIT_COMMITTER_NAME: 'CI fixture', GIT_COMMITTER_EMAIL: 'fixture@example.test' };
  const git = (...args: string[]): string => run('git', args, { cwd: temporary, env }).trim();
  try {
    git('init', '--quiet', '--initial-branch=fixture'); mkdirSync(join(temporary, 'web'));
    writeFileSync(join(temporary, 'web', 'a.tsx'), 'one\n'); git('add', '.'); const before = git('commit-tree', git('write-tree'), '-m', 'before');
    writeFileSync(join(temporary, 'web', 'a.tsx'), 'two\n'); git('add', '.'); const middle = git('commit-tree', git('write-tree'), '-p', before, '-m', 'web');
    writeFileSync(join(temporary, 'web', 'b.tsx'), 'three\n'); git('add', '.'); const after = git('commit-tree', git('write-tree'), '-p', middle, '-p', before, '-m', 'web merge'); git('update-ref', 'HEAD', after);
    const output = join(temporary, 'out'); writeFileSync(output, '');
    run(process.execPath, [join(repository, 'scripts/ci/detect-expensive-ci-scopes.ts'), 'push', '--verified-merge', output], { cwd: temporary, env: { ...env, GITHUB_SHA: after, GITHUB_EVENT_BEFORE: before, GITHUB_EVENT_AFTER: after } });
    const result = Object.fromEntries(readFileSync(output, 'utf8').trim().split('\n').map(line => line.split('=', 2)));
    assert.equal(result.memory, 'true'); assert.equal(result.rust, 'false');
    mkdirSync(join(temporary, 'src/db'), { recursive: true });
    writeFileSync(join(temporary, 'src/db/stats_lock.rs'), 'runtime\n'); git('add', 'src/db/stats_lock.rs');
    const runtime = git('commit-tree', git('write-tree'), '-p', after, '-m', 'runtime'); git('update-ref', 'HEAD', runtime);
    writeFileSync(output, '');
    run(process.execPath, [join(repository, 'scripts/ci/detect-expensive-ci-scopes.ts'), 'push', '--verified-merge', output], {
      cwd: temporary, env: { ...env, GITHUB_SHA: runtime, GITHUB_EVENT_BEFORE: after, GITHUB_EVENT_AFTER: runtime },
    });
    assert.deepEqual(Object.fromEntries(readFileSync(output, 'utf8').trim().split('\n').map(line => line.split('=', 2))), nonPrFull);
    git('update-ref', 'HEAD', after);
    writeFileSync(output, ''); run(process.execPath, [join(repository, 'scripts/ci/detect-expensive-ci-scopes.ts'), 'push', '--verified-merge', output], { cwd: temporary, env: { ...env, GITHUB_SHA: after, GITHUB_EVENT_BEFORE: '', GITHUB_EVENT_AFTER: after } });
    assert.equal(Object.fromEntries(readFileSync(output, 'utf8').trim().split('\n').map(line => line.split('=', 2))).memory, 'true');
  } finally { rmSync(temporary, { recursive: true, force: true }); }
});

test('publisher admits only successful required jobs and scope-authorized skips', () => {
  const workflow = readFileSync(join(repository, '.github/workflows/ci.yml'), 'utf8');
  const publish = workflow.slice(workflow.indexOf('  publish-ghcr:'), workflow.indexOf('\n  verify-ghcr-release:'));
  assert.match(publish, /needs:\n(?:.*\n)*?      - changes\n/);
  assert.match(publish, /needs:\n(?:.*\n)*?      - memory-binary\n/);
  for (const condition of [
    "needs.changes.result == 'success'", "needs.memory-binary.result == 'success'",
    "needs.signed-host-contracts.result == 'success' || (needs.changes.outputs.rust == 'false' && needs.signed-host-contracts.result == 'skipped')",
    "needs.rust.result == 'success' || (needs.changes.outputs.rust == 'false' && needs.rust.result == 'skipped')",
    "needs.migration-smoke.result == 'success' || (needs.changes.outputs.migration == 'false' && needs.migration-smoke.result == 'skipped')",
  ]) assert.match(publish, new RegExp(condition.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')));
  assert.doesNotMatch(publish, /\.result != 'failure'/);
});

test('browser scope controls only presentation contracts and their reports', () => {
  const workflow = readFileSync(join(repository, '.github/workflows/ci.yml'), 'utf8');
  assert.match(workflow, /browser_contracts: \$\{\{ steps\.scope\.outputs\.browser_contracts \}\}/);
  const web = workflow.slice(workflow.indexOf('\n  web-e2e:'), workflow.indexOf('\n  rust:'));
  assert.match(web, /if: needs\.changes\.outputs\.web == 'true'/);
  assert.doesNotMatch(web, /--test-shard=/);
  assert.match(web, /if: needs\.changes\.outputs\.browser_contracts == 'true'/);
  assert.match(web, /run: npm run typecheck:e2e/);
  assert.match(web, /run: npm run build/);
  assert.match(web, /run: npm run test:e2e/);
});
