import { appendFileSync, readFileSync } from 'node:fs';
import { execFileSync } from 'node:child_process';

const SCOPE = 'expensive CI scope detection';
const [eventName = '', changedPathsValue = '', outputValue = ''] = process.argv.slice(2);
if (!['pull_request', 'push', 'workflow_dispatch'].includes(eventName)) {
  throw new Error(`${SCOPE}: unsupported event ${JSON.stringify(eventName)}`);
}
if (changedPathsValue === '' || outputValue === '') {
  throw new Error(`${SCOPE}: changed-path and output files are required`);
}
type Change = { status: string; paths: string[] };

function checkedOutMergeDiff(): { input: string; base: string } | undefined {
  const checkout = process.env.GITHUB_SHA ?? '';
  const head = process.env.PR_HEAD_SHA ?? '';
  if (![checkout, head].every((sha) => /^[0-9a-f]{40}$/i.test(sha))) return undefined;
  const git = (...args: string[]): string => execFileSync('git', ['--no-replace-objects', ...args], {
    encoding: 'utf8',
    stdio: ['ignore', 'pipe', 'pipe'],
    maxBuffer: 16 * 1024 * 1024,
  });
  try {
    if (git('rev-parse', '--verify', 'HEAD').trim() !== checkout.toLowerCase()) return undefined;
    const [commit, base, parentHead, ...extra] = git('rev-list', '--parents', '-n', '1', checkout).trim().split(/\s+/);
    if (commit !== checkout.toLowerCase() || !base || !/^[0-9a-f]{40}$/.test(base)
      || parentHead !== head.toLowerCase() || extra.length !== 0) return undefined;
    // Event base.sha can lag the base actually used to build this checkout.
    // Compare the verified merge tree with its real first parent, never a
    // guessed branch/ref or a stale event base that includes unrelated work.
    const input = git('diff', '--name-status', '--find-renames=100%', '--diff-filter=ACDMRT', '-z', base, checkout);
    return input === '' ? undefined : { input, base };
  } catch {
    return undefined;
  }
}

function checkedOutPushDiff(): { input: string; base: string } | undefined {
  const checkout = process.env.GITHUB_SHA ?? '';
  const before = process.env.GITHUB_EVENT_BEFORE ?? '';
  const after = process.env.GITHUB_EVENT_AFTER ?? '';
  if (![checkout, before, after].every((sha) => /^[0-9a-f]{40}$/i.test(sha)) || after.toLowerCase() !== checkout.toLowerCase()) return undefined;
  const git = (...args: string[]): string => execFileSync('git', ['--no-replace-objects', ...args], { encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'], maxBuffer: 16 * 1024 * 1024 });
  try {
    if (git('rev-parse', '--verify', 'HEAD').trim() !== checkout.toLowerCase()) return undefined;
    git('rev-parse', '--verify', `${before}^{commit}`);
    const input = git('diff', '--name-status', '--find-renames=100%', '--diff-filter=ACDMRT', '-z', before, checkout);
    return input === '' ? undefined : { input, base: before };
  } catch { return undefined; }
}

function parseNameStatus(value: string): Change[] {
  if (value === '') return [];
  const fields = value.split('\0');
  if (fields.at(-1) !== '') throw new Error(`${SCOPE}: git name-status input must be NUL terminated`);
  fields.pop();
  const changes: Change[] = [];
  for (let index = 0; index < fields.length;) {
    const status = fields[index++]!;
    if (!/^(?:[ACDMRT]|[RC][0-9]{1,3})$/.test(status)) throw new Error(`${SCOPE}: unsupported git diff status ${JSON.stringify(status)}`);
    const pathCount = /^[RC]/.test(status) ? 2 : 1;
    const paths = fields.slice(index, index + pathCount);
    index += pathCount;
    if (paths.length !== pathCount || paths.some((path) => path === '')) throw new Error(`${SCOPE}: ${status} change has an incomplete path set`);
    changes.push({ status, paths });
  }
  return changes;
}

// A manual run has no push range or PR merge to optimize. It always runs every
// gate, without reading diff files or consulting event-specific Git metadata.
const manual = eventName === 'workflow_dispatch';
const verifiedMergeMode = changedPathsValue === '--verified-merge';
const merge = !manual && verifiedMergeMode ? (eventName === 'pull_request' ? checkedOutMergeDiff() : checkedOutPushDiff()) : undefined;
const forceFull = manual || (verifiedMergeMode && merge === undefined);
if (forceFull && !manual) console.warn(`${SCOPE}: merge checkout could not be verified; running all gates`);
const changes = parseNameStatus(manual ? '' : verifiedMergeMode ? merge?.input ?? '' : readFileSync(changedPathsValue, 'utf8'));
const paths = changes.flatMap(({ paths }) => paths);
if (eventName === 'pull_request' && !forceFull && changes.length === 0) {
  throw new Error(`${SCOPE}: a pull request must resolve at least one changed path`);
}

// Fail closed: only presentation/documentation/deployment-only paths and
// non-load test sources are known not to affect the optimized service binary
// used by release-input assembly. Memory/load harness inputs remain outside
// this allowlist, so an unknown path still builds the same-run binary.
const memorySafe = /^(?:docs\/|web\/|charts\/|openapi\/|tests\/(?!load(?:\/|$))|README\.md$|LICENSE$|\.gitignore$|compose\.yaml$)/;
const fullCoverage = forceFull || (eventName === 'push' && !verifiedMergeMode);
const verifiedPr = eventName === 'pull_request' && merge !== undefined && paths.length > 0;
// Worker unit modules are private to #[cfg(test)].
const rustTestsOnly = verifiedPr && paths.every(path =>
  /^src\/worker\/(?:background_actions|oauth_pool|oauth_refresh_cas|oauth_role|supervision)_tests\.rs$/.test(path));
// The two SQL files are consumed by PostgreSQL library tests and the
// maintenance CLI, never by the gateway or the migration binary.
const statsMaintenance = new Set([
  'scripts/maintenance/prune-observability-before.sql',
  'scripts/maintenance/reconcile-observability-day.sql',
  'scripts/maintenance/reconcile-postgres-request-stats.ts',
  'tests/ops/request-stats-reconcile-static.ts',
]);
const requestUnitTest = /^src\/(?:api\/proxy\/tests|db\/tests\/(?:settlement_feed|terminal_stats_write))(?:\/\w+)*\.rs$/;
const unitInput = (path: string) => requestUnitTest.test(path) || statsMaintenance.has(path);
const requestTestsOnly = verifiedPr && paths.every(path =>
  unitInput(path) || /^tests\/(?:cucumber|steps(?:\/\w+)+)\.rs$/.test(path));
// Online operator SQL is not embedded in the binary or replayed by migration
// smoke. Its low-lock and index contracts run in the mandatory packaging job.
const postgresOpsInputs = new Set([
  'ops/postgres/README.md',
  'ops/postgres/history-partition-backfill.sql',
  'ops/postgres/history-partition-indexes.sql',
]);
// Packaging renders these templates, validates schemas and runs backup checks.
// Its scope contract also checks the raw templates embedded by Rust auth tests.
// Only the projector is a reviewed addition; moves and deletions stay full.
const projector = 'charts/memeloop-token-center/templates/conversation-projector.yaml';
const helmInputs = new Set([
  projector,
  'charts/memeloop-token-center/templates/_helpers.tpl',
  'charts/memeloop-token-center/templates/deployment.yaml',
  'charts/memeloop-token-center/templates/networkpolicy.yaml',
  'charts/memeloop-token-center/templates/rustfs.yaml',
  'charts/memeloop-token-center/values.schema.json',
  'charts/memeloop-token-center/values.yaml',
  'tests/ops/helm-packaging-contract.test.ts',
]);
function regularInputs(paths: string[]): boolean {
  // A new symlink or gitlink is also reported as A. Check the merge tree,
  // not the working directory: changes uses a sparse checkout.
  try {
    const modes = execFileSync('git', ['--no-replace-objects', 'ls-tree', '--format=%(objectmode)', 'HEAD', '--', ...paths], {
      encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'], env: { ...process.env, GIT_NO_LAZY_FETCH: '1' },
    });
    return modes === '100644\n'.repeat(paths.length);
  } catch {
    return false;
  }
}
const helmOnlyPr = verifiedPr && paths.some(path => path.startsWith('charts/'))
  && changes.every(({ status, paths }) => paths.every(path =>
    (status === 'M' && helmInputs.has(path)) || (status === 'A' && path === projector)))
  && regularInputs(paths);
// Exercise the cache on real Rust consumers without rebuilding the release
// image or launching unrelated browsers. Moves, type changes and mixed PRs
// cannot use this shortcut. Pushes still cover the trusted cache writer.
const cacheAction = '.github/actions/rust-cache/action.yml';
const cacheOnlyPr = verifiedPr && paths.includes(cacheAction)
  && changes.every(({ status, paths }) => status === 'M' && paths.every(path =>
    path === cacheAction || path === 'tests/ops/release-packaging-contract.test.ts'))
  && regularInputs(paths);
// Only the quota HTTP case consumes the release gateway in this test tree.
// Keep signed-host modules and shared setup on the full path, including
// either side of a rename. Other request tests still run in the Rust suite.
const requestUnits = requestTestsOnly && paths.every(unitInput);
const fixtureOnly = requestUnits && !paths.some(path =>
  path === 'src/api/proxy/tests.rs' || /^src\/api\/proxy\/tests\/(?:soonest_reset|group_routing|claude_wire_recovery)[./]/.test(path));
const rustUnitLane = rustTestsOnly || cacheOnlyPr || fixtureOnly;
// Docs has its own site build and Chromium preview. Keep release builds on push.
const siteOnlyPr = verifiedPr && paths.every(path => path === '.github/workflows/docs.yml' || path.startsWith('docs/'));
const staticPr = siteOnlyPr || (verifiedPr && paths.every(path => postgresOpsInputs.has(path)));
const memory = eventName === 'push' || fullCoverage || (!staticPr && !rustUnitLane && paths.some((path) => !memorySafe.test(path)));
// Both sides of rename/copy records participate, so a move to or from any
// executable path stays full. Documentation and the browser application have
// no service-binary inputs; treating that combined presentation-only surface
// as one scope keeps a UI change accompanied by its design documentation from
// rebuilding Rust, replaying migrations, or running the memory harness.
// Static operator-contract tests neither build nor execute the service; their
// packaging contract job remains mandatory, while production source, workflow,
// and CI-script changes remain full coverage.
const presentationOnly = changes.length > 0
  && changes.every(({ paths }) => paths.every((path) => /^(?:docs|web)\//.test(path)));
const staticContractsOnly = changes.length > 0 && changes.every(({ paths }) => paths.every((path) => path.startsWith('tests/ops/')));
const staticOnly = staticContractsOnly || staticPr || helmOnlyPr;
// Only the two node --test globs in web-browser are independent of the
// service. A fixture, feature, step or source change still needs the gateway.
const browserTestsOnly = verifiedPr && paths.every(path =>
  /^web\/e2e\/(?:live\/)?\w[\w.-]*-contract\.test\.ts$/.test(path));
const web = fullCoverage || !(staticOnly || rustUnitLane || requestTestsOnly || browserTestsOnly);
const rust = fullCoverage || !(staticOnly || presentationOnly);
// Narrow individual jobs only for verified PRs, including both sides of moves.
// Service E2E, Rust and memory coverage do not depend on these exclusions.
const requestModule = /^src\/(?:gateway_body|api\/proxy|proxy_lifecycle|db\/(?:requests|request_pool|request_history|gateway_persistence|history_immutable_outbox|tests\/terminal_stats_write))(?:\/\w+)*\.rs$/;
const runtimeInputs = new Set([
  'src/worker.rs',
  'src/db/allocation.rs',
  'src/db/allocation_history.rs',
  'src/db/stats_lock.rs',
  ...statsMaintenance,
]);
// The standalone installer validates plugin packages, but never runs service
// database migrations. Keep schema and plugin code on its image-build path.
const serviceOnly = (path: string) => runtimeInputs.has(path) || requestModule.test(path)
  || /^src\/db\/migrations(?:\/\w+)*\.rs$/.test(path);

// The scope check runs before npm install. For workflow edits require the
// standalone Buildx setup, build and runtime test to be byte-for-byte unchanged.
function sameInstallerRecipe(base: string): boolean {
  const recipe = (tree: string) => {
    const workflow = execFileSync('git', ['--no-replace-objects', 'show', `${tree}:.github/workflows/ci.yml`], {
      encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'], env: { ...process.env, GIT_NO_LAZY_FETCH: '1' },
    });
    const steps = workflow.split(/^      - /m);
    const builds = steps.filter(step => step.includes('\n          file: Dockerfile.plugin-installer\n'));
    if (builds.length !== 1) return undefined;
    const index = steps.indexOf(builds[0]!);
    if (!steps[index - 1]?.startsWith('uses: ./.github/actions/setup-hosted-buildx\n')
      || !steps[index + 1]?.includes('run: node --test tests/ops/plugin-installer-image-contract.test.ts\n')) return undefined;
    return steps.slice(index - 1, index + 2).join('      - ');
  };
  try {
    const before = recipe(base);
    return before !== undefined && before === recipe('HEAD');
  } catch {
    return false;
  }
}

// Only reviewed test/CI changes can substitute the same-revision assembly
// contract. Never infer eligibility from the absence of a known build input.
const installerTestInputs = new Set([
  '.config/nextest.toml', '.github/workflows/compact-carrier.yml',
  '.github/workflows/conversation-objects.yml', '.github/workflows/request-capture-timing.yml',
  '.github/workflows/ci.yml', 'scripts/ci/detect-expensive-ci-scopes.ts',
  'scripts/ci/migration-sqlite.ts', 'scripts/ci/run-release-source-contracts.ts',
  '.github/actions/archive-contract/archive.ts',
  'src/db/requests/conversations/archive_readiness_tests.rs', 'tests/cucumber.rs',
  'tests/ops/ci-scope-contract.test.ts', 'tests/ops/release-packaging-contract.test.ts',
  'tests/ops/helm-packaging-contract.test.ts', 'tests/ops/candidate-publish-contract.test.ts',
  'tests/ops/session-detail-bounded-query-contract.test.ts', 'tests/ops/session-list-bounded-query-contract.test.ts',
]);
const assemblyCoversInstaller = verifiedPr && memory && paths.every(path =>
  installerTestInputs.has(path) || requestUnitTest.test(path) || /^(?:web\/e2e|tests\/deployment)\//.test(path)
  || /^\.github\/actions\/(?:archive-contract|archive-rustfs|install-signed-host-fixture|local-debian-tools|prepare-signed-host|restore-gateway|rust-cache)\/action\.yml$/.test(path))
  && (!paths.includes('.github/workflows/ci.yml') || sameInstallerRecipe(merge.base));
const installerUnchanged = rustUnitLane || (verifiedPr && paths.every(serviceOnly)) || assemblyCoversInstaller;
const pluginInstaller = fullCoverage || (!installerUnchanged && paths.some((path) => /^(?:\.cargo\/|\.dockerignore$|\.github\/workflows\/ci\.yml$|Cargo\.(?:toml|lock)$|Dockerfile\.plugin-installer(?:\.release)?$|packaging\/cosign\/|src\/|migrations\/|schemas\/|wit\/|vendor\/|tests\/ops\/plugin-installer-image-contract\.test\.ts$)/.test(path)));

const forwardingInputs = new Set([
  'schemas/plugin-manifest.schema.json',
  'src/api/codex_transport/bad_request.rs',
  'src/plugin/provider_forward.rs',
  'src/plugin/provider_forward/retry.rs',
]);
// The mock browser suite reads these Rust files directly. The separate
// web-e2e job still exercises the actual server for runtime changes.
const browserSourceInputs = new Set([
  'src/api/web.rs',
  'src/provider/catalog.rs',
  'src/db/credentials/service_tokens.rs',
]);
const browserUnchanged = verifiedPr && paths.every(path =>
  !browserSourceInputs.has(path) && (/^src\/.+\.rs$/.test(path) || path.startsWith('tests/ops/') || runtimeInputs.has(path) || forwardingInputs.has(path)));
const browserContracts = browserTestsOnly || (web && !browserUnchanged);

// The migrate CLI and the fixed PostgreSQL plan probes do not run proxy routing
// or runtime statistics writers. Do not exempt request storage generally:
// observation_prefix migration code uses conversations::prefix_storage.
const migrationUnchanged = verifiedPr && paths.every(path => runtimeInputs.has(path) || forwardingInputs.has(path)
  || /^src\/(?:api\/proxy\/routing|db\/requests\/(?:lifecycle|metered_usage_write|terminal_stats_write))(?:\/\w+)*\.rs$/.test(path));
const migration = rust && !rustUnitLane && !requestTestsOnly && !migrationUnchanged;

// CNPG drills use pinned PostgreSQL images and deployment scripts, not the
// service binary or UI. Only narrow a push with a verified before/after diff.
const deploymentRoots = ['charts/', 'scripts/deploy/', 'tests/deployment/'];
const backupRoots = ['.github/actions/', '.github/workflows/', 'scripts/ci/', ...deploymentRoots];
const backupFiles = new Set(['package.json', 'package-lock.json', 'tsconfig.scripts.json']);
const appOnlyPush = eventName === 'push' && merge !== undefined && paths.every(path =>
  /^(?:src\/.+\.rs$|web\/|docs\/)/.test(path));
const backup = !cacheOnlyPr && !appOnlyPush && (!verifiedPr || paths.some((path) =>
  backupFiles.has(path) || backupRoots.some((root) => path.startsWith(root))));

// Archive checks were a separate PR workflow. Keep the original path scope,
// including both sides of moves, and never skip on an unverifiable merge.
if (eventName === 'pull_request' && verifiedMergeMode) {
  // Only standalone specs with literal paths can run alone. Any shared
  // input, move, deletion or non-regular file keeps the full browser suite.
  if (browserTestsOnly && changes.every(({status}) => status === 'M' || status === 'A') && regularInputs(paths)) {
    appendFileSync(outputValue, `browser_files=${paths.map(path => path.slice('web/'.length)).join(' ')}\n`, 'utf8');
  }
  // CI-only changes still exercise the backup fixtures, but need no remote schemas.
  const schemaFiles = new Set([
    ...backupFiles, 'scripts/ci/fixture-image.ts', 'scripts/ci/backup-egress-mirror-provenance.ts',
    'tests/ops/helm-packaging-contract.test.ts', 'tests/ops/archive-budget-rollout.test.ts',
    'tests/ops/contract-helpers.ts',
  ]);
  const schemas = !verifiedPr || paths.some(path =>
    schemaFiles.has(path) || deploymentRoots.some(root => path.startsWith(root)));
  appendFileSync(outputValue, `schemas=${schemas}\n`, 'utf8');
  // Integration binaries cannot import #[cfg(test)] modules of the library.
  // Mixed changes that touch Cucumber steps still need the integration job.
  const unitOnly = rustUnitLane || requestUnits;
  appendFileSync(outputValue, `unit_only=${unitOnly}\n`, 'utf8');
  const migrationContracts = !verifiedPr || paths.some(path =>
    /^(?:src\/db\/migrations\/|migrations\/|\.github\/workflows\/ci\.yml$|scripts\/ci\/detect-expensive-ci-scopes\.ts$)/.test(path));
  appendFileSync(outputValue, `migration_contracts=${migrationContracts}\n`, 'utf8');
  // Exercise signed packages once on master unless the PR touches their
  // host, integration cases or build inputs. Unknown roots stay in scope.
  const skipHost = fixtureOnly || (verifiedPr && paths.every(path =>
    /^(?:src\/(?:archive|gateway_body|proxy_lifecycle|db\/(?:requests|archive_staging|request_history))(?:\/\w+)*\.rs$|docs\/|web\/)/.test(path)));
  appendFileSync(outputValue, `skip_host=${skipHost}\n`, 'utf8');
  const buildInput = !verifiedPr || paths.some(path =>
    /^(?:\.cargo\/|Cargo\.(?:toml|lock)$|build\.rs$|\.github\/workflows\/ci\.yml$|scripts\/ci\/detect-expensive-ci-scopes\.ts$)/.test(path));
  const loader = buildInput || paths.some(path =>
    /^(?:src\/plugin(?:\.rs$|\/)|tests\/plugin_product(?:\.rs$|\/)|wit\/)/.test(path));
  const vectors = buildInput || paths.some(path => /^vendor\/(?:object_store|duration-compat)\//.test(path));
  appendFileSync(outputValue, `loader=${loader}\nvectors=${vectors}\n`, 'utf8');
  const archiveFiles = new Set([
    'src/worker.rs', 'src/gateway_body.rs', 'src/api/audio.rs', 'src/api/auth.rs',
    'src/api/traffic.rs', 'src/api/sse/unique_json.rs', 'src/api/session_reading.rs',
    'src/api/proxy.rs', 'src/api/proxy/request_source.rs', 'src/api/proxy/buffered_upstream.rs',
    'src/api/proxy/persistence.rs', 'src/api/proxy/streaming.rs', 'src/api/proxy/upstream_response.rs',
    '.github/workflows/conversation-objects.yml', '.github/workflows/ci.yml',
  ]);
  // These leaves run in nextest, not the archive harness. Keep shared test
  // modules and new database tests in scope until reviewed individually.
  const suiteOnlyDbTests = new Set([
    'src/db/tests/proxy_lifecycle.rs',
    'src/db/tests/terminal_stats_write/recovery.rs',
  ]);
  const archiveRoots = [
    'src/archive/', 'src/db/', 'src/gateway_body/', 'src/response_archive_spool/',
    '.github/actions/local-postgres/', '.github/actions/archive-rustfs/', '.github/actions/archive-contract/',
  ];
  const archive = !verifiedPr || paths.some(path =>
    !suiteOnlyDbTests.has(path) && (archiveFiles.has(path) || archiveRoots.some(root => path.startsWith(root))));
  appendFileSync(outputValue, `archive=${String(archive)}\n`, 'utf8');
}

appendFileSync(
  outputValue,
  `rust=${String(rust)}\nweb=${String(web)}\nbrowser_contracts=${String(browserContracts)}\nmigration=${String(migration)}\nmemory=${String(memory)}\nbackup=${String(backup)}\nplugin_installer=${String(pluginInstaller)}\n`,
  'utf8',
);
console.log(JSON.stringify({ event: eventName, comparison_base: merge?.base, force_full: forceFull, change_count: changes.length, presentation_only: presentationOnly, static_contracts_only: staticContractsOnly, helm_only_pr: helmOnlyPr, rust, web, browser_contracts: browserContracts, migration, memory, backup, plugin_installer: pluginInstaller }));
