import assert from 'node:assert/strict';
import { mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { basename, join } from 'node:path';
import { spawnSync } from 'node:child_process';
import { parseAllDocuments } from 'yaml';
import test, { after } from 'node:test';
import { occurrences, read, repository, run } from './contract-helpers.ts';

const chart = join(repository, 'charts/memeloop-token-center');
const helm = process.env.HELM_BIN ?? 'helm';
const kubeconform = process.env.KUBECONFORM_BIN;
// kubeconform's disk keys omit the registry and strictness. Keep this pin in
// the file hashed by packaging and never share its directory with other suites.
const schemaRegistry = 'https://raw.githubusercontent.com/yannh/kubernetes-json-schema/d1c4696e4196b30341bd6831f1eaead0585ce936';
const persistentCache = process.env.GITHUB_JOB === 'packaging' && process.env.RUNNER_TEMP
  ? join(process.env.RUNNER_TEMP, 'helm-kubeconform-schemas') : undefined;
const schemaCache = kubeconform ? persistentCache ?? mkdtempSync(join(tmpdir(), 'helm-schemas-')) : undefined;
if (kubeconform && persistentCache) mkdirSync(persistentCache, { recursive: true });
after(() => {
  if (schemaCache && !persistentCache) rmSync(schemaCache, { recursive: true, force: true });
});

function onlySchemaDownloads(stdout: string): boolean {
  try {
    // Non-verbose kubeconform JSON lists only errors and invalid resources.
    const { resources, summary } = JSON.parse(stdout);
    return summary.invalid === 0 && summary.errors > 0 && summary.errors === resources.length
      && resources.every(({ status, msg }: { status: string; msg: string }) =>
        status === 'statusError' && msg.startsWith('failed downloading schema at https://raw.githubusercontent.com/yannh/kubernetes-json-schema/'));
  } catch {
    return false;
  }
}

test('only isolated kubeconform schema download failures allow another pass', () => {
  const download = { status: 'statusError', msg: 'failed downloading schema at https://raw.githubusercontent.com/yannh/kubernetes-json-schema/master/master-standalone-strict/job-batch-v1.json: timeout' };
  const summary = { invalid: 0, errors: 1 };
  assert.ok(onlySchemaDownloads(JSON.stringify({ resources: [download], summary })));
  assert.ok(!onlySchemaDownloads(JSON.stringify({
    resources: [download, { status: 'statusInvalid' }], summary: { ...summary, invalid: 1 },
  })));
  assert.ok(!onlySchemaDownloads(JSON.stringify({ resources: [{ ...download, msg: 'error while parsing' }], summary })));
  assert.ok(!onlySchemaDownloads('incomplete output'));
});

function validateManifest(input: string) {
  assert.ok(kubeconform && schemaCache);
  const args = ['-strict', '-summary', '-ignore-missing-schemas', '-schema-location', schemaRegistry,
    '-cache', schemaCache, '-output', 'json'];
  for (let attempt = 0; ; attempt++) {
    const result = spawnSync(kubeconform, args, { cwd: repository, input, encoding: 'utf8', timeout: 90_000 });
    if (result.error) throw result.error;
    // The downloader already retries internally. Allow just one more pass.
    if (attempt === 0 && result.status === 1 && !result.stderr.trim() && onlySchemaDownloads(result.stdout)) continue;
    assert.equal(result.status, 0, `${result.stderr}\n${result.stdout}`);
    return;
  }
}

const reviewed = `sha256:${'a'.repeat(64)}`;
const installer = `sha256:${'c'.repeat(64)}`;
const artifact = `sha256:${'d'.repeat(64)}`;
const runtimeFlags = [
  '--set', 'plugins.runtimeInventory.enabled=true',
  '--set', 'plugins.runtimeInventory.existingClaim=shared-plugin-inventories',
  '--set', 'plugins.runtimeInventory.installationEnabled=true',
  '--set', 'plugins.runtimeInventory.policyConfigMap=plugin-install-policy',
  '--set', 'plugins.runtimeInventory.cosignPublicKeysSecret.name=publisher-trust',
  '--set', 'plugins.runtimeInventory.cosignPublicKeysSecret.keys[0]=publisher.pem',
  '--set', 'plugins.runtimeInventory.registrySecrets[0].name=private-registry-auth',
  '--set', 'plugins.runtimeInventory.registrySecrets[0].keys[0]=username',
  '--set', 'plugins.runtimeInventory.registrySecrets[0].keys[1]=password',
];

test('history credentials follow deployed roles without generic or admin fallback', () => {
  const render = (flags: string[] = []): any[] => parseAllDocuments(run(helm, ['template', 'history-test', chart, ...flags])).map(document => document.toJSON()).filter(Boolean);
  const historyEnv = (container: any) => (container.env ?? []).filter((entry: any) => entry.name.startsWith('MTC_REQUEST_HISTORY_'));
  const credential = (kind: string) => ['--set', `history.${kind}.existingSecret=${kind}-credentials`, '--set', `history.${kind}.userKey=username`, '--set', `history.${kind}.passwordKey=password`];
  const common = ['--set', 'history.enabled=true', '--set', 'history.url=https://history.example.invalid:8443/archive', '--set', 'history.database=history'];
  const roles = ['gateway', 'control', 'worker', 'all'];
  const only = (...enabled: string[]) => roles.flatMap(role => ['--set', `roles.${role}.enabled=${enabled.includes(role)}`]);
  const check = (documents: any[], expectedRoles: string[], enabled: boolean, url = 'https://history.example.invalid:8443/archive') => {
    const deployments = documents.filter(document => document.kind === 'Deployment');
    assert.deepEqual(deployments.map(document => document.metadata.labels['app.kubernetes.io/component']).sort(), [...expectedRoles].sort());
    for (const document of deployments) {
      const role = document.metadata.labels['app.kubernetes.io/component'];
      assert.equal(document.metadata.name, `history-test-memeloop-token-center-${role}`);
      const application = document.spec.template.spec.containers[0];
      assert.deepEqual(application.args, ['serve', '--role', role]);
      const kinds = role === 'all' ? ['reader', 'writer'] : [role === 'worker' ? 'writer' : 'reader'];
      const expected = enabled ? [
        { name: 'MTC_REQUEST_HISTORY_URL', value: url },
        { name: 'MTC_REQUEST_HISTORY_DATABASE', value: 'history' },
        ...kinds.flatMap(kind => ['USER', 'PASSWORD'].map(field => ({ name: `MTC_REQUEST_HISTORY_${kind.toUpperCase()}_${field}`, valueFrom: { secretKeyRef: { name: `${kind}-credentials`, key: field === 'USER' ? 'username' : 'password' } } }))),
      ] : [];
      assert.deepEqual(historyEnv(application), expected);
    }
    for (const document of documents) {
      const spec = ['Deployment', 'Job'].includes(document.kind) ? document.spec.template.spec : null;
      if (!spec) continue;
      for (const init of spec.initContainers ?? []) assert.deepEqual(historyEnv(init), []);
      if (document.kind === 'Job') for (const container of spec.containers) assert.deepEqual(historyEnv(container), []);
    }
  };
  check(render(), ['gateway', 'control', 'worker'], false);
  const split = [...common, ...credential('reader'), ...credential('writer')];
  check(render(split), ['gateway', 'control', 'worker'], true);
  check(render([...split, ...only('all'), '--set', 'roles.all.resources.limits.memory=2304Mi']), ['all'], true);
  const readerOnly = [...common, ...only('gateway'), ...credential('reader')];
  check(render(readerOnly), ['gateway'], true);
  const ipv6 = 'http://[::1]:8123/archive';
  check(render([...common, ...only('worker'), ...credential('writer'), '--set', `history.url=${ipv6}`]), ['worker'], true, ipv6);
  for (const field of ['url', 'database']) assert.throws(() => render([...readerOnly, '--set', `history.${field}=`]));
  for (const url of ['not-an-http-url', 'https://user:password@history.example.invalid', 'https://history.example.invalid/?secret=value', 'https://history.example.invalid/#fragment']) {
    assert.throws(() => render([...readerOnly, '--set', `history.url=${url}`]));
  }
  for (const field of ['existingSecret', 'userKey', 'passwordKey']) assert.throws(() => render([...readerOnly, '--set', `history.reader.${field}=`]));
});

test('keyless Helm mode requires host policy without a signing-key Secret', () => {
  const flags = ['template', 'plugin-keyless', chart,
    '--set', 'plugins.runtimeInventory.enabled=true',
    '--set', 'plugins.runtimeInventory.existingClaim=reviewed-rwx',
    '--set', 'plugins.runtimeInventory.installationEnabled=true',
    '--set', 'plugins.runtimeInventory.policyConfigMap=reviewed-policy'];
  const keyless = run(helm, [...flags, '--set', 'plugins.runtimeInventory.signaturePolicy=cosign-keyless']);
  assert.match(keyless, /plugin-runtime-policy/);
  assert.doesNotMatch(keyless, /plugin-runtime-trust/);
  assert.throws(() => run(helm, flags), 'default public-key mode must still require its Secret');
});

test('dedicated RustFS is isolated and archive routing requires explicit cutover', () => {
  const render = (flags: string[] = []): any[] => parseAllDocuments(run(helm, ['template', 'rustfs-test', chart, '--namespace', 'token-center', ...flags])).map(document => document.toJSON()).filter(Boolean);
  const flags = ['--values', join(chart, 'values-rustfs-test.yaml')];
  assert.equal(render().some(document => document.metadata?.name?.endsWith('-rustfs')), false);
  const prepared = render(flags);
  const storage = prepared.find(document => document.kind === 'Deployment' && document.metadata.name.endsWith('-rustfs'));
  assert.equal(storage.spec.replicas, 1);
  assert.equal(storage.spec.strategy.type, 'Recreate');
  assert.equal(storage.spec.template.spec.automountServiceAccountToken, false);
  assert.equal(storage.spec.template.spec.securityContext.runAsUser, 10001);
  assert.equal(storage.spec.template.spec.containers[0].image, 'rustfs/rustfs@sha256:ed9210d6411d77ffceb70d94b964a3cb7d225983368bc25bebe01e995293dcc2');
  assert.deepEqual(storage.spec.template.spec.volumes.find((volume: any) => volume.name === 'tmp').emptyDir, {});
  assert.equal(storage.spec.template.spec.volumes.some((volume: any) => volume.name === 'logs'), false);
  assert.equal(storage.spec.template.spec.containers[0].env.find((entry: any) => entry.name === 'RUSTFS_OBS_LOG_DIRECTORY').value, '');
  const tuned = render([...flags, '--set', 'rustfs.terminationGracePeriodSeconds=180', '--set', 'rustfs.probes.readiness.timeoutSeconds=7']);
  const tunedStorage = tuned.find(document => document.kind === 'Deployment' && document.metadata.name.endsWith('-rustfs'));
  assert.equal(tunedStorage.spec.template.spec.terminationGracePeriodSeconds, 180);
  assert.equal(tunedStorage.spec.template.spec.containers[0].readinessProbe.timeoutSeconds, 7);
  assert.throws(() => render([...flags, '--set', 'rustfs.probes.startup.periodSeconds=0']));
  const claim = prepared.find(document => document.kind === 'PersistentVolumeClaim' && document.metadata.name.endsWith('-rustfs'));
  assert.equal(claim.spec.storageClassName, 'longhorn-large-single');
  assert.equal(claim.metadata.annotations['helm.sh/resource-policy'], 'keep');
  const service = prepared.find(document => document.kind === 'Service' && document.metadata.name.endsWith('-rustfs'));
  assert.equal(service.spec.type, 'ClusterIP');
  assert.deepEqual(service.spec.selector, storage.spec.selector.matchLabels);
  assert.equal(service.spec.ports.length, 1);
  const policy = prepared.find(document => document.kind === 'NetworkPolicy' && document.metadata.name.endsWith('-rustfs'));
  assert.deepEqual(policy.spec.egress, []);
  for (const document of prepared.filter(document => document.kind === 'Deployment' && document !== storage)) {
    assert.equal(document.spec.template.spec.containers[0].env.find((entry: any) => entry.name === 'MTC_S3_ENDPOINT').value, '');
  }
  const connected = render([...flags, '--set', 'rustfs.connectArchive=true']);
  for (const document of connected.filter(document => document.kind === 'Deployment' && !document.metadata.name.endsWith('-rustfs'))) {
    const environment = document.spec.template.spec.containers[0].env;
    assert.equal(environment.find((entry: any) => entry.name === 'MTC_S3_ENDPOINT').value, 'http://rustfs-test-memeloop-token-center-rustfs:9000');
    assert.equal(environment.find((entry: any) => entry.name === 'MTC_S3_ALLOW_HTTP').value, 'true');
  }
  assert.equal(render([...flags, '--set', 'rustfs.persistence.existingClaim=retained-archive']).some(document => document.kind === 'PersistentVolumeClaim' && document.metadata.name.endsWith('-rustfs')), false);
  assert.throws(() => render(['--set', 'rustfs.connectArchive=true']));
  const pinned = render([...flags, '--set-string', `rustfs.image.digest=${reviewed}`]);
  assert.equal(pinned.find(document => document.kind === 'Deployment' && document.metadata.name.endsWith('-rustfs')).spec.template.spec.containers[0].image, `rustfs/rustfs@${reviewed}`);
  if (kubeconform) validateManifest(run(helm, ['template', 'rustfs-test', chart, ...flags]));
});

const projector = 'conversation-projector';
const component = 'app.kubernetes.io/component';
const projectorTargets = [
  { podSelector: { matchLabels: { app: 'example-db' } }, port: 5432 },
  { podSelector: { matchLabels: { app: 'example-store' } }, port: 9000 },
  { podSelector: { matchLabels: { app: 'example-history' } }, namespaceSelector: { matchLabels: { team: 'example' } }, port: 8123 },
];
const setJson = (key: string, value: unknown) => ['--set-json', `${key}=${JSON.stringify(value)}`];
const enableProjector = ['--set', `roles.${projector}.enabled=true`, ...setJson(`roles.${projector}.egress`, projectorTargets)];
const renderProjector = (...flags: string[]) => run(helm, ['template', 'projection-test', chart, ...flags]);
const documentsOf = (manifest: string): any[] => parseAllDocuments(manifest).map(doc => doc.toJSON()).filter(Boolean);
const roleEnv = (documents: any[], role: string) => {
  const deployment = documents.find(doc => doc.kind === 'Deployment' && doc.metadata.labels?.[component] === role);
  assert.ok(deployment, `expected deployment for ${role}`);
  const env = deployment.spec.template.spec.containers[0].env;
  const result = Object.fromEntries(env.map((entry: any) => [entry.name, entry]));
  assert.equal(Object.keys(result).length, env.length, `unique env names for ${role}`);
  return result;
};

test('conversation projector is opt-in with only private probes, bounded scratch and explicit dependency egress', () => {
  const baseline = renderProjector();
  assert.equal(renderProjector('--set', `roles.${projector}.enabled=false`), baseline);
  assert.doesNotMatch(baseline, /conversation-projector|MTC_ARCHIVE_(OBJECT_S3|STAGING_S3|HISTORICAL_OBJECT_S3|RESPONSE_WRITE_RULES)/);
  const manifest = renderProjector(...enableProjector, ...runtimeFlags,
    '--values', join(chart, 'values-rustfs-test.yaml'),
    '--set', 'config.outboundProxy.url=http://example.invalid:8080',
    '--set', 'networkPolicy.egress.allowSameNamespace=true',
    '--set', `roles.${projector}.image.repository=example.invalid/projection`,
    '--set', `roles.${projector}.image.digest=${artifact}`,
    '--set', `roles.${projector}.resources.limits.memory=768Mi`,
    '--set', `roles.${projector}.terminationGracePeriodSeconds=120`,
    '--set', `roles.${projector}.tmpSizeLimit=96Mi`);
  if (kubeconform) validateManifest(manifest);
  const documents = documentsOf(manifest);
  const dedicated = documents.filter(doc => doc.metadata.labels?.[component] === projector);
  assert.deepEqual(dedicated.map(doc => doc.kind).sort(), ['Deployment', 'NetworkPolicy']);
  const deployment = dedicated.find(doc => doc.kind === 'Deployment');
  assert.equal(deployment.spec.strategy.type, 'Recreate');
  assert.equal(deployment.spec.replicas, 1);
  const pod = deployment.spec.template.spec;
  assert.equal(pod.terminationGracePeriodSeconds, 120);
  assert.equal(pod.automountServiceAccountToken, false);
  assert.equal(pod.enableServiceLinks, false);
  assert.equal(pod.securityContext.runAsNonRoot, true);
  assert.equal(pod.initContainers, undefined);
  assert.deepEqual(pod.volumes, [{ name: 'work', emptyDir: { sizeLimit: '96Mi' } }]);
  assert.equal(pod.containers.length, 1);
  const container = pod.containers[0];
  assert.equal(container.image, `example.invalid/projection@${artifact}`);
  assert.deepEqual(container.args, ['serve', '--role', projector]);
  assert.equal(container.resources.limits.memory, '768Mi');
  assert.deepEqual(container.volumeMounts, [{ name: 'work', mountPath: '/tmp' }]);
  assert.equal(container.securityContext.readOnlyRootFilesystem, true);
  assert.deepEqual(container.securityContext.capabilities.drop, ['ALL']);
  assert.deepEqual([container.startupProbe, container.readinessProbe, container.livenessProbe].map(p => p.httpGet.path),
    ['/healthz', '/startupz', '/livez']);
  const labels = deployment.spec.template.metadata.labels;
  for (const service of documents.filter(doc => doc.kind === 'Service')) {
    assert.ok(Object.entries(service.spec.selector).some(([key, value]) => labels[key] !== value), service.metadata.name);
  }
  const policy = dedicated.find(doc => doc.kind === 'NetworkPolicy').spec;
  assert.deepEqual(policy.podSelector, deployment.spec.selector);
  assert.equal(policy.podSelector.matchLabels[component], projector);
  assert.deepEqual(policy.policyTypes, ['Ingress', 'Egress']);
  assert.deepEqual(policy.ingress, []);
  assert.deepEqual(policy.egress[0].ports, [{ protocol: 'UDP', port: 53 }, { protocol: 'TCP', port: 53 }]);
  assert.deepEqual(policy.egress.slice(1), projectorTargets.map(({ port, ...peer }) => ({ to: [peer], ports: [{ protocol: 'TCP', port }] })));
  const shared = documents.filter(doc => doc.kind === 'NetworkPolicy' && doc.spec.podSelector.matchLabels[component] === undefined);
  assert.equal(shared.length, 2, 'general and bundled store client policies');
  for (const doc of shared) {
    assert.deepEqual(doc.spec.podSelector.matchExpressions, [{ key: component, operator: 'NotIn', values: [projector] }]);
  }
  assert.doesNotMatch(JSON.stringify(pod), /plugins?|HTTP_PROXY|PROFILING|UPSTREAM_|OIDC|POD_NAME/);
});

const archiveStore = (bucket: string) => ({
  bucket, endpoint: `https://${bucket}.example.invalid`, region: `region-${bucket}`, allowHttp: false,
  credentialsSecret: { name: `${bucket}-credentials`, accessKey: 'access', secretKey: 'secret' },
});
const rulesRef = { name: 'placement', key: 'rules' };

test('projector uses the reader and a minimal environment; archive bindings are shared but gateway deferral is not', () => {
  const credential = (kind: string) => ({ existingSecret: `${kind}-history`, userKey: 'username', passwordKey: 'password' });
  const documents = documentsOf(renderProjector(...enableProjector,
    ...setJson('history', { enabled: true, url: 'https://history.example.invalid', database: 'example',
      reader: credential('reader'), writer: credential('writer') }),
    ...setJson('config.archiveObjectS3', archiveStore('objects')),
    ...setJson('config.archiveStagingS3', archiveStore('staging')),
    ...setJson('config.archiveHistoricalObjectS3', archiveStore('historical')),
    ...setJson('config.archiveResponseWriteRulesSecret', rulesRef),
    '--set', 'config.terminalProjectionEnabled=true', '--set', 'config.projectionBatchLimit=13',
    '--set', 'config.conversationProjectionConcurrency=7', '--set', 'config.databaseMaxConnections=12',
    '--set', 'config.databaseAuxPoolMaxConnections=6', '--set', 'config.deferredRequestEvents=terminal',
    '--set-string', 'roles.gateway.deferredRequestEvents=off',
    '--set', `roles.${projector}.databaseMaxConnections=5`, '--set', `roles.${projector}.databaseAuxPoolMaxConnections=3`,
    '--set', `roles.${projector}.projectionBatchLimit=9`, '--set', `roles.${projector}.conversationProjectionConcurrency=2`));
  for (const role of ['gateway', 'control', 'worker', projector]) {
    const env = roleEnv(documents, role);
    assert.equal(env.MTC_DEFERRED_REQUEST_EVENTS.value, role === 'gateway' ? 'off' : 'terminal');
    assert.deepEqual([env.MTC_DATABASE_MAX_CONNECTIONS.value, env.MTC_DATABASE_AUX_POOL_MAX_CONNECTIONS.value,
      env.MTC_PROJECTION_BATCH_LIMIT.value, env.MTC_CONVERSATION_PROJECTION_CONCURRENCY.value],
      role === projector ? ['5', '3', '9', '2'] : ['12', '6', '13', '7']);
    for (const [kind, bucket] of [['OBJECT', 'objects'], ['STAGING', 'staging'], ['HISTORICAL_OBJECT', 'historical']] as const) {
      const prefix = `MTC_ARCHIVE_${kind}_S3`;
      assert.equal(env[`${prefix}_ENDPOINT`].value, `https://${bucket}.example.invalid`);
      assert.equal(env[`${prefix}_BUCKET`].value, bucket);
      assert.equal(env[`${prefix}_REGION`].value, `region-${bucket}`);
      assert.equal(env[`${prefix}_ALLOW_HTTP`].value, 'false');
      assert.deepEqual(env[`${prefix}_ACCESS_KEY`].valueFrom.secretKeyRef, { name: `${bucket}-credentials`, key: 'access' });
      assert.deepEqual(env[`${prefix}_SECRET_KEY`].valueFrom.secretKeyRef, { name: `${bucket}-credentials`, key: 'secret' });
    }
    assert.deepEqual(env.MTC_ARCHIVE_RESPONSE_WRITE_RULES.valueFrom.secretKeyRef, rulesRef);
  }
  const env = roleEnv(documents, projector);
  assert.deepEqual(Object.keys(env).sort(), [
    'TMPDIR', 'MTC_RESPONSES_REQUEST_SPOOL_PATH', 'MTC_RUN_MIGRATIONS_ON_START', 'MTC_LISTEN', 'MTC_SERVICE_TOKEN',
    'MTC_DATABASE_URL', 'MTC_KEY_PEPPER', 'MTC_DATABASE_MAX_CONNECTIONS', 'MTC_DATABASE_AUX_POOL_MAX_CONNECTIONS',
    'MTC_TERMINAL_PROJECTION_ENABLED', 'MTC_DEFERRED_REQUEST_EVENTS', 'MTC_PROJECTION_BATCH_LIMIT',
    'MTC_CONVERSATION_PROJECTION_CONCURRENCY', 'MTC_RAW_BODY_BACKUP_ENABLED', 'MTC_ARCHIVE_BACKEND',
    'MTC_ARCHIVE_SPOOL_COMPRESSION_ENABLED', 'MTC_ARCHIVE_OBJECT_COMPRESSION_ENABLED', 'MTC_ARCHIVE_RESPONSE_WRITE_RULES',
    'MTC_S3_CONNECT_TIMEOUT_MILLIS', 'MTC_S3_REQUEST_TIMEOUT_MILLIS', 'MTC_S3_READINESS_DEADLINE_MILLIS',
    ...['S3', 'ARCHIVE_OBJECT_S3', 'ARCHIVE_STAGING_S3', 'ARCHIVE_HISTORICAL_OBJECT_S3'].flatMap(prefix =>
      ['ENDPOINT', 'REGION', 'ALLOW_HTTP', 'BUCKET', 'ACCESS_KEY', 'SECRET_KEY'].map(field => `MTC_${prefix}_${field}`)),
    'MTC_REQUEST_HISTORY_URL', 'MTC_REQUEST_HISTORY_DATABASE', 'MTC_REQUEST_HISTORY_READER_USER', 'MTC_REQUEST_HISTORY_READER_PASSWORD',
  ].sort());
  assert.equal(env.MTC_SERVICE_TOKEN.value, 'bootstrap-disabled-for-this-role');
  assert.equal(env.MTC_TERMINAL_PROJECTION_ENABLED.value, 'true');
  assert.equal(env.MTC_RUN_MIGRATIONS_ON_START.value, 'false');
  assert.equal(env.MTC_RESPONSES_REQUEST_SPOOL_PATH.value, '/tmp/spool');
  assert.deepEqual(env.MTC_REQUEST_HISTORY_READER_USER.valueFrom.secretKeyRef, { name: 'reader-history', key: 'username' });
  assert.deepEqual(env.MTC_REQUEST_HISTORY_READER_PASSWORD.valueFrom.secretKeyRef, { name: 'reader-history', key: 'password' });
});

test('standalone projector keeps its own network policy and runtime defaults', () => {
  const documents = documentsOf(renderProjector(...enableProjector, '--set', 'networkPolicy.enabled=false',
    '--set', 'roles.gateway.enabled=false', '--set', 'roles.worker.enabled=false', '--set', 'roles.control.enabled=false',
    '--set', 'migration.enabled=false', '--set', 'roles.gateway.deferredRequestEvents=terminal'));
  assert.deepEqual(documents.filter(doc => ['NetworkPolicy', 'Deployment', 'Job', 'Service'].includes(doc.kind))
    .map(doc => doc.kind).sort(), ['Deployment', 'NetworkPolicy']);
  const env = roleEnv(documents, projector);
  assert.equal(env.MTC_DEFERRED_REQUEST_EVENTS.value, 'off');
  assert.equal(env.MTC_PROJECTION_BATCH_LIMIT, undefined);
  assert.equal(env.MTC_CONVERSATION_PROJECTION_CONCURRENCY, undefined);
  assert.equal(env.MTC_REQUEST_HISTORY_URL, undefined);
});

test('projector selectors, role overrides and split archive bindings fail closed', () => {
  const path = `roles.${projector}`;
  const staging = setJson('config.archiveStagingS3', archiveStore('staging'));
  const rules = setJson('config.archiveResponseWriteRulesSecret', rulesRef);
  for (const invalid of [
    ['--set', `${path}.enabled=true`],
    ...[{ port: 5432 }, { podSelector: {}, port: 5432 }, { ...projectorTargets[0], port: 0 }]
      .map(target => ['--set', `${path}.enabled=true`, ...setJson(`${path}.egress`, [target])]),
    ...['control', 'all', 'worker', projector].map(role => ['--set', `roles.${role}.deferredRequestEvents=terminal`]),
    ['--set', 'roles.gateway.deferredRequestEvents=unknown'],
    ['--set', `${path}.projectionBatchLimit=0`],
    ['--set', `${path}.service.enabled=true`],
    ['--set', `${path}.image.repository=example.invalid/unpinned`],
    setJson('config.archiveObjectS3', { endpoint: 'https://objects.example.invalid' }),
    setJson('config.archiveObjectS3', { ...archiveStore('objects'), endpoint: 'http://objects.example.invalid' }),
    setJson('config.archiveObjectS3', { ...archiveStore('objects'), credentialsSecret: { name: 'incomplete' } }),
    setJson('config.archiveHistoricalObjectS3', { ...archiveStore('historical'), credentialsSecret: { name: 'incomplete' } }),
    setJson('config.archiveResponseWriteRulesSecret', { ...rulesRef, staging_rollout: 'frozen_reader' }),
  ]) assert.throws(() => renderProjector(...invalid), invalid.join(' '));
  assert.throws(() => renderProjector(...staging), /requires config.archiveResponseWriteRulesSecret/);
  assert.throws(() => renderProjector(...staging, ...rules, ...setJson('config.archiveObjectS3',
    { ...archiveStore('staging'), endpoint: 'https://staging.example.invalid/' })), /distinct endpoint\/bucket/);
  assert.throws(() => renderProjector(...staging, ...rules, '--set', 'config.s3.bucket=staging',
    '--set', 'config.s3.endpoint=https://staging.example.invalid'), /distinct endpoint\/bucket/);
  assert.throws(() => renderProjector(...staging, ...rules, ...setJson('config.archiveHistoricalObjectS3',
    { ...archiveStore('staging'), region: 'other' })), /distinct endpoint\/bucket/);
});

interface RuntimeDeployment {
  kind: string;
  metadata: { annotations: Record<string, string> };
  spec: { strategy?: { rollingUpdate?: { maxUnavailable: number; maxSurge: number } }; template: { metadata: { labels: Record<string, string> }; spec: {
    securityContext: { runAsUser: number; runAsGroup: number; fsGroup: number };
    containers: Array<{ image: string; env: Array<{ name: string; value?: string }>; resources: { requests: Record<string, string>; limits: Record<string, string> }; volumeMounts: Array<{ name: string; mountPath?: string; readOnly?: boolean; subPath?: string }> }>;
    initContainers: Array<{ name: string; image: string; args: string[]; volumeMounts: Array<{ readOnly?: boolean }> }>;
    volumes: Array<{ name: string; emptyDir?: { sizeLimit?: string; medium?: string }; hostPath?: { path: string; type: string }; persistentVolumeClaim?: { claimName: string; readOnly: boolean }; secret?: { secretName: string } }>;
  } } };
}

test('Helm chart packaging, security, ingress, and schema contracts', () => {
  const workspace = mkdtempSync(join(tmpdir(), 'mtc-helm-contract-'));
  try {
    run(helm, ['lint', '--strict', chart]);
    run(helm, ['lint', '--strict', chart, '--values', join(chart, 'values-dev.yaml')]);
    const render = (name: string, flags: string[] = []): string => run(helm, ['template', `token-center-${name}`, chart, '--namespace', 'token-center', ...flags]);
    // Runtime inventory and the legacy OCI installer are deliberately exclusive.
    assert.throws(() => render('runtime-gateway-cache-oci', [
        ...runtimeFlags, '--set-string', 'plugins.runtimeInventory.gatewayCachePath=/var/lib/memeloop-token-center/gateway-plugin-cache',
        '--set', 'plugins.enabled=true', '--set', 'plugins.ociInstaller.enabled=true',
        '--set-string', `plugins.ociInstaller.image.digest=${installer}`,
        '--set-string', `plugins.ociInstaller.artifacts[0].reference=ghcr.io/example/plugin@${artifact}`,
        '--set-string', 'plugins.ociInstaller.artifacts[0].allowedSource=ghcr.io/example/plugin',
        '--set-string', 'plugins.ociInstaller.cosignPublicKeysSecret.name=plugin-cosign-keys',
        '--set-string', 'plugins.ociInstaller.cosignPublicKeysSecret.keys[0]=cosign.pub',
        '--set-string', 'plugins.ociInstaller.registryAuthSecret.name=plugin-registry-auth',
      ]), /runtimeInventory cannot be combined/);
    const output: Record<string, string> = {
      default: render('default'),
      terminalNamespace: render('terminal-namespace', ['--show-only', 'templates/deployment.yaml', '--set-string', `config.terminalNamespace=${'a'.repeat(64)}`]),
      terminalHistory: render('terminal-history', ['--show-only', 'templates/deployment.yaml', '--set-string', 'config.terminalNamespace=current', '--set-string', 'config.terminalHistoryNamespaces={first,second}']),
      terminalStatsDisabled: render('default', ['--set', 'config.terminalProjectionEnabled=false']),
      terminalProjectionEnabled: render('default', ['--set', 'config.terminalProjectionEnabled=true']),
      terminalStatsAll: render('terminal-projection-all', ['--set', 'config.terminalProjectionEnabled=true', '--set', 'config.proxyMemoryBudgetBytes=536870912', '--set', 'roles.all.enabled=true', '--set', 'roles.gateway.enabled=false', '--set', 'roles.control.enabled=false', '--set', 'roles.worker.enabled=false']),
      runtime: render('runtime', runtimeFlags),
      runtimeGatewayCache: render('runtime-gateway-cache', [...runtimeFlags, '--set-string', 'plugins.runtimeInventory.gatewayCachePath=/var/lib/memeloop-token-center/gateway-plugin-cache']),
      runtimeReaders: render('runtime-readers', runtimeFlags.slice(0, 4)),
      runtimeCreated: render('runtime-created', ['--set', 'plugins.runtimeInventory.enabled=true', '--set', 'plugins.runtimeInventory.persistence.create=true', '--set', 'plugins.runtimeInventory.persistence.storageClass=reviewed-rwx']),
      runtimeAll: render('runtime-all', [...runtimeFlags, '--set', 'config.proxyMemoryBudgetBytes=536870912', '--set', 'roles.all.enabled=true', '--set', 'roles.gateway.enabled=false', '--set', 'roles.control.enabled=false', '--set', 'roles.worker.enabled=false']),
      dev: render('dev', ['--values', join(chart, 'values-dev.yaml')]),
      observed: render('observed', ['--set', 'serviceMonitor.enabled=true', '--set', 'roles.gateway.autoscaling.enabled=true']),
      gatewayMetrics: render('gateway-metrics', ['--show-only', 'templates/servicemonitor.yaml', '--set', 'serviceMonitor.enabled=true', '--set', 'roles.control.enabled=false']),
      profiling: render('profiling', ['--show-only', 'templates/deployment.yaml', '--set', 'config.runtimeProfiling.enabled=true']),
      archiveCompression: render('archive-compression', ['--show-only', 'templates/deployment.yaml', '--set', 'config.archiveSpoolCompression.enabled=true', '--set', 'config.archiveObjectCompression.enabled=true']),
      failureDomainEnforced: render('failure-domain-enforced', ['--show-only', 'templates/deployment.yaml', '--set', 'config.upstreamHealth.failureDomainEnforcementEnabled=true']),
      digest: render('digest', ['--set-string', 'image.tag=must-not-render', '--set-string', `image.digest=${reviewed}`]),
      retainedWorker: render('retained-worker', [...runtimeFlags, '--set-string', `image.digest=${reviewed}`, '--set-string', 'roles.worker.image.repository=ghcr.io/memeloop-online/memeloop-token-center', '--set-string', `roles.worker.image.digest=${artifact}`]),
      configmap: render('configmap-plugin', ['--set', 'plugins.enabled=true', '--set', 'plugins.existingConfigMap=token-center-plugins']),
      pvc: render('pvc-plugin', ['--set', 'plugins.enabled=true', '--set', 'plugins.existingClaim=token-center-plugins']),
      oci: render('oci-plugin', [
        '--set', 'plugins.enabled=true', '--set', 'plugins.ociInstaller.enabled=true',
        '--set-string', `plugins.ociInstaller.image.digest=${installer}`,
        '--set-string', `plugins.ociInstaller.artifacts[0].reference=ghcr.io/example/plugin@${artifact}`,
        '--set-string', 'plugins.ociInstaller.artifacts[0].allowedSource=ghcr.io/example/plugin',
        '--set-string', 'plugins.ociInstaller.cosignPublicKeysSecret.name=plugin-cosign-keys',
        '--set-string', 'plugins.ociInstaller.cosignPublicKeysSecret.keys[0]=cosign.pub',
        '--set-string', 'plugins.ociInstaller.registryAuthSecret.name=plugin-registry-auth',
      ]),
      migration: render('migration', ['--show-only', 'templates/migration-job.yaml', '--set', 'imagePullSecrets[0].name=registry-credentials']),
      webhook: render('webhook', ['--set', 'config.memeloopCloudWebhookSecret.name=memeloop-cloud-integration', '--set', 'config.memeloopCloudWebhookSecret.key=webhook-secret']),
      gateway: render('gateway', ['--show-only', 'templates/ingress.yaml', '--set', 'ingress.gateway.enabled=true', '--set', 'ingress.gateway.className=public-gateway', '--set', 'ingress.gateway.sourceRanges[0]=100.64.0.2/32', '--set-string', 'ingress.gateway.annotations.marker=gateway-only', '--set', 'ingress.gateway.host=gateway.example.test', '--set', 'ingress.gateway.tlsSecretName=gateway-tls']),
      control: render('control', ['--show-only', 'templates/ingress.yaml', '--set', 'ingress.control.enabled=true', '--set', 'ingress.control.className=higress-private', '--set', 'ingress.control.sourceRanges[0]=10.0.0.0/8', '--set-string', 'ingress.control.annotations.marker=control-only', '--set', 'ingress.control.host=control.internal.example.test', '--set', 'ingress.control.tlsSecretName=control-tls']),
      both: render('both', ['--show-only', 'templates/ingress.yaml', '--set', 'ingress.gateway.enabled=true', '--set', 'ingress.gateway.className=public-gateway', '--set', 'ingress.gateway.sourceRanges[0]=100.64.0.2/32', '--set-string', 'ingress.gateway.annotations.marker=gateway-only', '--set', 'ingress.gateway.host=gateway.example.test', '--set', 'ingress.gateway.tlsSecretName=gateway-tls', '--set', 'ingress.control.enabled=true', '--set', 'ingress.control.className=higress-private', '--set', 'ingress.control.sourceRanges[0]=10.0.0.0/8', '--set-string', 'ingress.control.annotations.marker=control-only', '--set', 'ingress.control.host=control.internal.example.test', '--set', 'ingress.control.tlsSecretName=control-tls']),
      loadBalancer: render('lb', ['--show-only', 'templates/service.yaml', '--set', 'roles.gateway.service.type=LoadBalancer']),
      hostAlias: render('host-alias', ['--show-only', 'templates/deployment.yaml', '--set-string', 'hostAliases[0].ip=10.28.0.22', '--set-string', 'hostAliases[0].hostnames[0]=private-upstream.example.test']),
      recreate: render('recreate', ['--set', 'deploymentStrategy=Recreate']),
      archiveReadyBoundary: render('archive-ready-boundary', ['--set', 'config.s3.readinessDeadlineMillis=5001', '--set', 'probes.readiness.timeoutSeconds=8']),
      transportLimits: render('transport-limits', [
        '--set', 'config.maxTcpConnections=4096',
        '--set', 'config.maxTcpConnectionsPerIp=2048',
        '--set', 'config.maxHttp2ConcurrentStreams=4294967295',
        '--set', 'config.oauthRefreshAtPercent=75',
      ]),
      proxyMemory: render('proxy-memory', ['--set', 'config.proxyMemoryBudgetBytes=536870912', '--set', 'roles.gateway.resources.requests.memory=512Mi', '--set', 'roles.gateway.resources.limits.memory=768Mi']),
      fractionalMemory: render('fractional-memory', ['--set', 'config.proxyMemoryBudgetBytes=536870912', '--set', 'roles.gateway.resources.limits.memory=0.75Gi']),
      maximumBodyMemory: render('maximum-body-memory', ['--set', 'config.responsesBodyMaxBytes=4294967295', '--set', 'config.proxyMemoryBudgetBytes=1073741824', '--set', 'roles.gateway.resources.requests.memory=1Gi', '--set', 'roles.gateway.resources.limits.memory=1280Mi']),
    };
    const has = (key: string, needle: string): void => assert.ok(output[key]!.includes(needle), `${key} render lacks ${needle}`);
    const lacks = (key: string, pattern: string | RegExp): void => assert.ok(typeof pattern === 'string' ? !output[key]!.includes(pattern) : !pattern.test(output[key]!), `${key} render contains forbidden ${String(pattern)}`);
    const count = (key: string, pattern: string | RegExp, expected: number): void => assert.equal(occurrences(output[key]!, pattern), expected, `${key} count for ${String(pattern)}`);

    assert.equal(output.terminalStatsDisabled, output.default);
    count('default', /name: MTC_TERMINAL_PROJECTION_ENABLED\n\s+value: "false"/, 1);
    count('terminalProjectionEnabled', /name: MTC_TERMINAL_PROJECTION_ENABLED\n\s+value: "true"/, 1);
    count('terminalStatsAll', /name: MTC_TERMINAL_PROJECTION_ENABLED\n\s+value: "true"/, 1);
    const enabledStatsDocuments = parseAllDocuments(output.terminalProjectionEnabled!).map(document => document.toJSON() as RuntimeDeployment);
    for (const deployment of enabledStatsDocuments.filter(document => document?.kind === 'Deployment')) {
      const role = deployment.spec.template.metadata.labels['app.kubernetes.io/component'];
      const container = deployment.spec.template.spec.containers[0]!;
      const flag = container.env.filter(variable => variable.name === 'MTC_TERMINAL_PROJECTION_ENABLED');
      assert.deepEqual(flag, role === 'gateway' ? [{ name: 'MTC_TERMINAL_PROJECTION_ENABLED', value: 'true' }] : []);
      for (const variable of flag) variable.value = 'false';
    }
    assert.deepEqual(enabledStatsDocuments, parseAllDocuments(output.default!).map(document => document.toJSON()));
    const allStatsDeployment = parseAllDocuments(output.terminalStatsAll!).map(document => document.toJSON() as RuntimeDeployment).find(document => document?.kind === 'Deployment')!;
    assert.equal(allStatsDeployment.spec.template.metadata.labels['app.kubernetes.io/component'], 'all');
    assert.deepEqual(allStatsDeployment.spec.template.spec.containers[0]!.env.filter(variable => variable.name === 'MTC_TERMINAL_PROJECTION_ENABLED'), [{ name: 'MTC_TERMINAL_PROJECTION_ENABLED', value: 'true' }]);
    const statsConfigSchema = JSON.parse(read('charts/memeloop-token-center/values.schema.json')).properties.config;
    assert.deepEqual(statsConfigSchema.properties.terminalProjectionEnabled, { type: 'boolean' });
    assert.ok(!statsConfigSchema.required.includes('terminalProjectionEnabled'));
    assert.match(read('charts/memeloop-token-center/values.yaml'), /^  terminalProjectionEnabled: false$/m);

    count('runtime', 'name: MTC_PLUGIN_INVENTORY_FILE', 3);
    count('runtime', 'name: MTC_PLUGIN_INSTALL_POLICY_FILE', 1);
    count('runtimeReaders', 'name: MTC_PLUGIN_INSTALL_POLICY_FILE', 0);
    for (const deployment of parseAllDocuments(output.runtimeGatewayCache!).map(document => document.toJSON() as RuntimeDeployment).filter(document => document?.kind === 'Deployment')) {
      const role = deployment.spec.template.metadata.labels['app.kubernetes.io/component'];
      const pod = deployment.spec.template.spec;
      const volume = pod.volumes.find(item => item.name === 'plugin-runtime-inventory')!;
      if (role === 'gateway') {
        assert.deepEqual(volume.hostPath, { path: '/var/lib/memeloop-token-center/gateway-plugin-cache', type: 'DirectoryOrCreate' });
        assert.equal(volume.persistentVolumeClaim, undefined);
        assert.equal(pod.initContainers?.some(item => item.name === 'prepare-plugin-inventory') ?? false, false);
        assert.equal(pod.containers[0]!.volumeMounts.find(item => item.name === 'plugin-runtime-inventory')!.readOnly, true);
        assert.equal(deployment.metadata.annotations['argocd.argoproj.io/sync-wave'], '0');
        assert.equal(pod.containers[0]!.env.some(item => item.name === 'MTC_PLUGIN_INSTALL_POLICY_FILE'), false);
      } else {
        assert.equal(volume.hostPath, undefined);
        assert.equal(volume.persistentVolumeClaim?.claimName, 'shared-plugin-inventories');
      }
    }
    lacks('runtimeReaders', 'secretName:');
    lacks('runtime', 'subPath:');
    lacks('runtime', 'MTC_PLUGIN_DIR');
    has('runtimeCreated', 'accessModes: [ReadWriteMany]');
    has('runtimeCreated', 'helm.sh/resource-policy: keep');
    has('runtimeCreated', 'storage: "1Gi"');
    has('runtimeCreated', 'storageClassName: "reviewed-rwx"');
    for (const key of ['runtime', 'runtimeReaders', 'runtimeCreated', 'runtimeAll', 'retainedWorker']) {
      const runtimeDeployments = parseAllDocuments(output[key]!).map(document => document.toJSON() as RuntimeDeployment).filter(document => document?.kind === 'Deployment');
      const writer = runtimeDeployments.find(deployment => ['control', 'all'].includes(deployment.spec.template.metadata.labels['app.kubernetes.io/component']!))!;
      const writerWave = Number(writer.metadata.annotations['argocd.argoproj.io/sync-wave']);
      const writerClaim = writer.spec.template.spec.volumes.find(volume => volume.name === 'plugin-runtime-inventory')!.persistentVolumeClaim!.claimName;
      for (const deployment of runtimeDeployments) {
        const role = deployment.spec.template.metadata.labels['app.kubernetes.io/component'];
        const claim = deployment.spec.template.spec.volumes.find(volume => volume.name === 'plugin-runtime-inventory')!;
        assert.equal(claim.persistentVolumeClaim?.claimName, writerClaim, `${key}/${role}: image or role changes must retain the shared PVC`);
        assert.equal(claim.emptyDir, undefined, `${key}/${role}: runtime state must never fall back to Pod storage`);
        if (role === 'gateway' || role === 'worker') {
          assert.ok(writerWave < Number(deployment.metadata.annotations['argocd.argoproj.io/sync-wave']), `${key}/${role}: empty-PVC initialization must precede read-only startup`);
        }
      }
    }
    for (const deployment of parseAllDocuments(output.runtime!).map(document => document.toJSON() as RuntimeDeployment).filter(document => document?.kind === 'Deployment')) {
      const role = deployment.spec.template.metadata.labels['app.kubernetes.io/component'];
      const writer = role === 'control';
      const pod = deployment.spec.template.spec;
      const resources = pod.containers[0]!.resources;
      const spoolMount = pod.containers[0]!.volumeMounts?.find(item => item.name === 'request-spool');
      const spoolVolume = pod.volumes?.find(item => item.name === 'request-spool');
      if (role === 'gateway' || role === 'control' || role === 'all') {
        assert.equal(spoolMount?.mountPath, '/var/lib/memeloop-token-center/request-spool');
        assert.deepEqual(spoolVolume?.emptyDir, {});
        assert.equal(resources.requests['ephemeral-storage'], '2Gi');
        assert.equal(resources.limits['ephemeral-storage'], undefined);
        assert.equal(pod.containers[0]!.env.find(item => item.name === 'MTC_RESPONSES_REQUEST_SPOOL_PATH')?.value, spoolMount?.mountPath);
      } else {
        assert.equal(spoolMount, undefined);
        assert.equal(spoolVolume, undefined);
      }
      const container = pod.containers[0]!;
      assert.equal(pod.securityContext.runAsUser, 10001);
      assert.equal(pod.securityContext.runAsGroup, 10001);
      assert.equal(pod.securityContext.fsGroup, 10001);
      const mount = container.volumeMounts.find(item => item.name === 'plugin-runtime-inventory')!;
      assert.equal(mount.readOnly, !writer, `${role}: live service write boundary`);
      const volume = pod.volumes.find(item => item.name === 'plugin-runtime-inventory')!;
      assert.equal(volume.persistentVolumeClaim?.claimName, 'shared-plugin-inventories');
      assert.equal(volume.persistentVolumeClaim?.readOnly, !writer);
      const prepare = pod.initContainers.find(item => item.name === 'prepare-plugin-inventory')!;
      assert.equal(prepare.args.includes('--allow-unavailable'), true, `${role}: optional inventory must not block startup`);
      assert.equal(prepare.args.includes('--read-only'), !writer, `${role}: readers never initialize`);
      assert.equal(prepare.volumeMounts[0]!.readOnly, !writer);
      assert.equal(pod.volumes.some(item => item.secret?.secretName === 'publisher-trust'), writer);
      assert.equal(pod.volumes.some(item => item.secret?.secretName === 'private-registry-auth'), writer);
      assert.equal(container.env.some(item => item.name === 'MTC_PLUGIN_INSTALL_POLICY_FILE'), writer);
    }

    has('default', 'kind: NetworkPolicy'); has('default', 'kind: PodDisruptionBudget');
    for (const [name, value] of [
      ['MTC_MAX_TCP_CONNECTIONS', '4096'],
      ['MTC_MAX_TCP_CONNECTIONS_PER_IP', '2048'],
      ['MTC_MAX_HTTP2_CONCURRENT_STREAMS', '4294967295'],
      ['MTC_OAUTH_REFRESH_AT_PERCENT', '75'],
    ] as const) {
      lacks('default', `name: ${name}`);
      lacks('dev', `name: ${name}`);
      count('transportLimits', new RegExp(`name: ${name}\\n\\s+value: "${value}"`), 3);
    }
    count('default', /name: MTC_PROXY_MEMORY_BUDGET_BYTES\n\s+value: "2147483648"/, 3);
    count('proxyMemory', /name: MTC_PROXY_MEMORY_BUDGET_BYTES\n\s+value: "536870912"/, 3);
    count('dev', /name: MTC_PROXY_MEMORY_BUDGET_BYTES\n\s+value: "536870912"/, 1);
    const gatewayDeployment = output.default!.split(/^---$/m).find((document) => document.includes('kind: Deployment') && document.includes('app.kubernetes.io/component: gateway'))!;
    assert.match(gatewayDeployment, /limits:\s+cpu: [^\n]+\s+memory: 8Gi/);
    assert.match(gatewayDeployment, /requests:\s+cpu: [^\n]+\s+ephemeral-storage: 2Gi\s+memory: 512Mi/);
    has('fractionalMemory', 'memory: 0.75Gi');
    assert.ok(!output.default!.includes('MTC_RESPONSES_REQUEST_SPOOL_BYTES'));
    lacks('default', 'name: MTC_TERMINAL_NAMESPACE');
    count('terminalNamespace', /name: MTC_TERMINAL_NAMESPACE\n\s+value: "a{64}"/, 3);
    lacks('terminalNamespace', 'name: MTC_TERMINAL_HISTORY_NAMESPACES');
    count('terminalHistory', /name: MTC_TERMINAL_HISTORY_NAMESPACES\n\s+value: "first,second"/, 3);
    count('default', /name: MTC_RESPONSES_REQUEST_SPOOL_PATH\n\s+value: \/var\/lib\/memeloop-token-center\/request-spool/, 2);
    assert.ok(!output.default!.includes('responses-request-spool'));
    const deployments = parseAllDocuments(output.default!).map(document => document.toJSON() as RuntimeDeployment).filter(document => document?.kind === 'Deployment');
    const defaultMemory: Record<string, string[]> = { gateway: ['512Mi', '8Gi'], control: ['128Mi', '256Mi'], worker: ['192Mi', '384Mi'] };
    for (const deployment of deployments) {
      const role = deployment.spec.template.metadata.labels['app.kubernetes.io/component'];
      const expectedMemory = defaultMemory[role!];
      assert.ok(expectedMemory, `${role}: expected default role`);
      const resources = deployment.spec.template.spec.containers[0]!.resources;
      assert.deepEqual([resources.requests.memory, resources.limits.memory], expectedMemory, `${role}: default memory request and limit`);
      assert.equal(deployment.metadata.annotations['argocd.argoproj.io/sync-wave'], role === 'gateway' || role === 'control' ? '1' : '0');
      const pod = deployment.spec.template.spec;
      assert.equal(pod.containers[0]!.volumeMounts?.find(item => item.name === 'responses-request-spool'), undefined, `${role}: request bodies do not get a temp directory`);
      assert.equal(pod.volumes?.find(item => item.name === 'responses-request-spool'), undefined, `${role}: request bodies do not get a temp directory`);
    }
    for (const deployment of output.default!.split(/^---$/m).filter((document) => document.includes('kind: Deployment'))) {
      for (const [name, value] of [['CONNECT_TIMEOUT', '5000'], ['REQUEST_TIMEOUT', '30000'], ['READINESS_DEADLINE', '5000']]) {
        assert.match(deployment, new RegExp(`name: MTC_S3_${name}_MILLIS\\s+value: "${value}"`), 'every role must use the same bounded S3 defaults');
      }
    }
    has('observed', 'kind: HorizontalPodAutoscaler'); has('observed', 'kind: ServiceMonitor');
    for (const variant of ['observed', 'gatewayMetrics']) {
      const monitor = output[variant]!.split(/^---$/m).find((document) => document.includes('kind: ServiceMonitor'))!;
      assert.match(monitor, /matchExpressions:\s+- key: app.kubernetes.io\/component\s+operator: In\s+values: \[gateway, control, all\]/);
      assert.match(monitor, /authorization:\s+type: Bearer\s+credentials:/);
      assert.doesNotMatch(monitor, /app.kubernetes.io\/component: control/);
    }
    const migrationVersions = (directory: string): number[] => readdirSync(join(repository, 'migrations', directory)).flatMap((name) => /^([0-9]{4})_.*\.sql$/.exec(name)?.[1] ?? []).map(Number);
    const sqlite = Math.max(...migrationVersions('common'), ...migrationVersions('sqlite'));
    const postgres = Math.max(...migrationVersions('common'), ...migrationVersions('postgres'));
    assert.equal(sqlite, postgres);
    has('default', `memeloop.io/schema-generation: "v${sqlite}"`);
    const chartAppVersion = parseAllDocuments(read('charts/memeloop-token-center/Chart.yaml'))[0]!.toJSON().appVersion;
    count('default', `image: "ghcr.io/memeloop-online/memeloop-token-center:v${chartAppVersion}"`, 4);
    count('digest', `image: "ghcr.io/memeloop-online/memeloop-token-center@${reviewed}"`, 4); lacks('digest', 'must-not-render');
    for (const deployment of parseAllDocuments(output.retainedWorker!).map(document => document.toJSON() as RuntimeDeployment).filter(document => document?.kind === 'Deployment')) {
      const role = deployment.spec.template.metadata.labels['app.kubernetes.io/component'];
      const expected = `ghcr.io/memeloop-online/memeloop-token-center@${role === 'worker' ? artifact : reviewed}`;
      assert.equal(deployment.spec.template.spec.containers[0]!.image, expected, `${role}: rollback role image`);
      assert.equal(deployment.spec.template.spec.initContainers.find(item => item.name === 'prepare-plugin-inventory')!.image, expected, `${role}: init/runtime image compatibility`);
    }
    count('default', 'type: RollingUpdate', 3); count('recreate', 'type: Recreate', 3); lacks('recreate', 'rollingUpdate:');
    for (const key of ['default', 'runtimeAll', 'observed']) {
      for (const deployment of parseAllDocuments(output[key]!).map(document => document.toJSON() as RuntimeDeployment).filter(document => document?.kind === 'Deployment')) {
        const role = deployment.spec.template.metadata.labels['app.kubernetes.io/component'];
        assert.ok(role);
        assert.deepEqual(deployment.spec.strategy?.rollingUpdate, ['gateway', 'control', 'all'].includes(role) ? { maxUnavailable: 0, maxSurge: 1 } : undefined, `${key}/${role}: rolling update availability`);
      }
    }
    count('default', /readinessProbe:\s+httpGet: \{ path: "?\/readyz"?, port: http \}/g, 3);
    for (const role of ['gateway', 'control', 'all']) {
      const manifest = role === 'all' ? output.runtimeAll! : output.default!;
      const services = parseAllDocuments(manifest).map(document => document.toJSON()).filter(document => document?.kind === 'Service');
      const original = services.find(service => service.metadata.labels['app.kubernetes.io/component'] === role);
      const web = services.find(service => service.metadata.labels['app.kubernetes.io/component'] === `${role}-web`);
      assert.equal(original.spec.publishNotReadyAddresses, undefined, `${role}: APIs retain readiness withdrawal`);
      assert.equal(web.spec.publishNotReadyAddresses, undefined, `${role}: web traffic requires ready pods`);
      assert.equal(web.spec.type, 'ClusterIP');
      assert.deepEqual(web.spec.selector, original.spec.selector);
      assert.deepEqual(web.spec.ports, original.spec.ports);
    }
    for (const variant of ['gateway', 'control']) {
      const ingress = parseAllDocuments(output[variant]!).map(document => document.toJSON()).find(document => document?.kind === 'Ingress');
      const paths = ingress.spec.rules[0].http.paths;
      for (const path of paths) {
        assert.equal(path.backend.service.name.endsWith('-web'), ['/operator', '/portal', '/ui-assets', '/healthz'].includes(path.path), `${variant}: ${path.path}`);
      }
    }
    count('default', /livenessProbe:\s+httpGet: \{ path: "?\/livez"?, port: http \}/g, 3);
    has('configmap', 'configMap:'); has('pvc', 'persistentVolumeClaim:');
    for (const needle of ['name: install-plugin-0', `image: "ghcr.io/memeloop-online/memeloop-token-center-plugin-installer@${installer}"`, '- --registry-username-file', '- --registry-password-file', '- --cosign-public-key', 'medium: Memory', 'sizeLimit: "16Mi"', 'secretName: plugin-cosign-keys', 'secretName: plugin-registry-auth']) count('oci', needle, 3);
    count('oci', 'readOnlyRootFilesystem: true', 7); count('oci', 'allowPrivilegeEscalation: false', 7);
    assert.ok(occurrences(output.oci!, /seccompProfile:.*RuntimeDefault/g) >= 6); lacks('oci', 'MTC_PLUGIN_REGISTRY_'); lacks('oci', /memeloop-token-center-plugin-installer:[^\s]/);
    count('default', 'name: MTC_RUN_MIGRATIONS_ON_START', 3); has('default', 'args: ["migrate"]'); has('migration', 'restartPolicy: Never'); has('migration', '- name: registry-credentials');
    count('default', 'name: MTC_ARCHIVE_BACKEND', 3); count('default', 'value: "s3"', 3); lacks('default', 'name: MTC_MEMELOOP_CLOUD_WEBHOOK_SECRET'); has('webhook', 'name: memeloop-cloud-integration'); has('webhook', 'key: webhook-secret');
    count('default', 'name: MTC_GATEWAY_BODY_READ_CONCURRENCY', 3); count('default', 'value: "1024"', 3);
    for (const identity of ['MTC_GATEWAY_POD_NAME', 'MTC_GATEWAY_NODE_NAME', 'MTC_GATEWAY_FAILURE_DOMAIN']) count('default', `name: ${identity}`, 3);
    count('default', /name: MTC_UPSTREAM_HEALTH_FAILURE_DOMAIN_ENFORCEMENT_ENABLED\n\s+value: "false"/, 3);
    count('failureDomainEnforced', /name: MTC_UPSTREAM_HEALTH_FAILURE_DOMAIN_ENFORCEMENT_ENABLED\n\s+value: "true"/, 3);
    count('default', 'name: MTC_RESPONSES_BODY_MAX_BYTES', 3); count('default', 'value: "33554432"', 3); count('default', 'name: MTC_RESPONSES_BODY_READ_CONCURRENCY', 3);
    count('default', 'name: MTC_AUDIO_BODY_MAX_BYTES', 3); count('default', 'value: "26214400"', 3);
    count('default', /name: MTC_RUNTIME_PROFILING_ENABLED\n\s+value: "false"/, 1);
    count('profiling', /name: MTC_RUNTIME_PROFILING_ENABLED\n\s+value: "true"/, 1);
    count('default', /name: MTC_ARCHIVE_SPOOL_COMPRESSION_ENABLED\n\s+value: "false"/, 3);
    count('archiveCompression', /name: MTC_ARCHIVE_SPOOL_COMPRESSION_ENABLED\n\s+value: "true"/, 3);
    count('default', /name: MTC_ARCHIVE_OBJECT_COMPRESSION_ENABLED\n\s+value: "false"/, 3);
    count('archiveCompression', /name: MTC_ARCHIVE_OBJECT_COMPRESSION_ENABLED\n\s+value: "true"/, 3);
    count('default', /^kind: Ingress$/gm, 0); count('gateway', /^kind: Ingress$/gm, 1); count('control', /^kind: Ingress$/gm, 1); count('both', /^kind: Ingress$/gm, 2);
    for (const needle of ['ingressClassName: public-gateway', 'marker: gateway-only', '100.64.0.2/32', 'host: "gateway.example.test"', 'secretName: gateway-tls', '- path: /v1', '- path: /self', '- path: /portal', '- path: /ui-assets']) has('gateway', needle);
    lacks('gateway', /control\.internal|higress-private|control-only|control-tls|path:\s*\/internal|path:\s*\/operator/);
    for (const needle of ['ingressClassName: higress-private', 'marker: control-only', '10.0.0.0/8', 'ssl-redirect: "true"', 'force-ssl-redirect: "true"', 'host: "control.internal.example.test"', 'secretName: control-tls', '- path: /operator', '- path: /ui-assets', '- path: /internal/v1']) has('control', needle);
    lacks('control', /gateway\.example|public-gateway|gateway-only|gateway-tls|path:\s*\/v1|path:\s*\/self|path:\s*\/portal/);
    count('both', '- path:', 8); has('loadBalancer', 'type: LoadBalancer'); count('hostAlias', 'ip: 10.28.0.22', 3); count('hostAlias', '- private-upstream.example.test', 3);
    lacks('default', /^      hostAliases:/m); lacks('default', /type:\s*(?:NodePort|LoadBalancer)/); lacks('default', /^kind:\s*Secret\s*$/m); lacks('default', /^\s*-\s*\{\}\s*$/m); lacks('default', /port:\s*(?:1080|5432|9000)(?:\D|$)/); lacks('default', /MTC_ARCHIVE_PATH|mountPath:\s*\/.*archive/);
    const chartSources = readdirSync(chart, { recursive: true, encoding: 'utf8' })
      .filter((path) => !path.endsWith('/'))
      .flatMap((path) => { try { return [readFileSync(join(chart, path), 'utf8')]; } catch { return []; } })
      .join('\n');
    assert.ok(!chartSources.includes('kubectl.kubernetes.io/last-applied-configuration'));

    const invalid: string[][] = [
      ['plugins.runtimeInventory.enabled=true'],
      ['plugins.runtimeInventory.enabled=true','plugins.runtimeInventory.persistence.create=true'],
      ['plugins.runtimeInventory.enabled=true','plugins.runtimeInventory.existingClaim=shared','plugins.runtimeInventory.persistence.create=true','plugins.runtimeInventory.persistence.storageClass=rwx'],
      ['plugins.runtimeInventory.enabled=true','plugins.runtimeInventory.existingClaim=shared','plugins.runtimeInventory.installationEnabled=true'],
      ['plugins.runtimeInventory.enabled=true','plugins.runtimeInventory.existingClaim=shared','plugins.enabled=true','plugins.existingConfigMap=legacy'],
      ['plugins.runtimeInventory.enabled=true','plugins.runtimeInventory.existingClaim=shared','roles.control.enabled=false'],
      ['plugins.runtimeInventory.cosignPublicKeysSecret.keys[0]=../escape'],
      ['plugins.runtimeInventory.registrySecrets[0].name=registry','plugins.runtimeInventory.registrySecrets[0].keys[0]=../escape'],
      ['networkPolicy.egress.clusterDependencies.enabled=true'], ['config.archiveBackend=filesystem'], ['config.archiveBackend=memory'], ['image.digest=sha256:abc123'], ['probes.readiness.timeoutSeconds=6'], [`image.digest=sha256:${'A'.repeat(64)}`],
      ['probes.readiness.path=/livez'], ['probes.liveness.path=/readyz'],
      ['plugins.enabled=true'], ['plugins.enabled=true','plugins.existingConfigMap=x','plugins.existingClaim=x'], ['plugins.ociInstaller.enabled=true'],
      ['roles.gateway.replicaCounnt=2'], ['ingress.gateway.classname=nginx'], ['ingress.enabled=true'], ['ingress.gateway.enabled=true'], ['ingress.control.enabled=true'],
      ['ingress.control.enabled=true','ingress.control.host=x'], ['ingress.control.enabled=true','ingress.control.className=higress-private','ingress.control.host=x','ingress.control.sourceRanges[0]=0.0.0.0/0','ingress.control.tlsSecretName=x'],
      ['roles.control.service.type=NodePort'], ['roles.control.service.type=LoadBalancer'], ['roles.all.service.type=NodePort'], ['roles.all.service.type=LoadBalancer'],
      ['serviceAccount.automount=true'], ['plugins.mountpath=/plugins'], ['hostAliases[0].ip=10.28.0.22'], ['config.databaseMaxConnection=8'], ['config.gatewayBodyReadConcurrency=8193'], ['config.responsesBodyMaxBytes=4294967296'], ['config.responsesBodyMaxBytes=-1'], ['config.audioBodyMaxBytes=-1'], ['config.responsesBodyReadConcurrency=9'],
      ['config.runtimeProfiling.enabled=not-a-boolean'], ['config.runtimeProfiling.unknown=true'],
      ['config.terminalProjectionEnabled=not-a-boolean'], ['config.terminalProjectionEnabled=1'],
      ['config.terminalNamespace='], ['config.terminalNamespace=.'], ['config.terminalNamespace=..'],
      ['config.terminalNamespace=../escape'], [`config.terminalNamespace=${'a'.repeat(129)}`],
      ['config.terminalHistoryNamespaces[0]=old'],
      ['config.terminalNamespace=current', 'config.terminalHistoryNamespaces[0]=current'],
      ['config.terminalNamespace=current', 'config.terminalHistoryNamespaces[0]=../old'],
      ['config.terminalNamespace=current', 'config.terminalHistoryNamespaces={old,old}'],
      ['config.archiveSpoolCompression.enabled=not-a-boolean'], ['config.archiveSpoolCompression.unknown=true'],
      ['config.archiveObjectCompression.enabled=not-a-boolean'], ['config.archiveObjectCompression.unknown=true'],
      ['config.proxyMemoryBudgetBytes=268435455'], ['config.proxyMemoryBudgetBytes=2147483649'],
      ['config.responsesRequestSpoolBytes=134217728'], ['requestSpool.mountPath=/var/lib/memeloop-token-center/request-spool'],
    ];
    for (const [index, values] of invalid.entries()) {
      const args = ['template', `invalid-${index}`, chart, ...values!.flatMap((value) => ['--set-string', value])];
      const result = spawnSync(helm, args, { cwd: repository, encoding: 'utf8', shell: false });
      assert.notEqual(result.status, 0, `values schema accepted invalid case ${values!.join(',')}`);
    }
    for (const values of [
      ['config.s3.readinessDeadlineMillis=5001', 'probes.readiness.timeoutSeconds=7'],
      ['config.s3.readinessDeadlineMillis=30000', 'probes.readiness.timeoutSeconds=31'],
      ['config.s3.connectTimeoutMillis=5000', 'config.s3.requestTimeoutMillis=4999'],
    ]) {
      const result = spawnSync(helm, ['template', 'invalid-archive-budget', chart, ...values.flatMap((value) => ['--set', value])], { cwd: repository, encoding: 'utf8', shell: false });
      assert.notEqual(result.status, 0, `archive cross-field validation accepted ${values.join(',')}`);
      assert.match(result.stderr, /archive deadline rounded up plus 2 seconds|connectTimeoutMillis must not exceed requestTimeoutMillis/);
    }
    for (const [key, value] of [
      ['maxTcpConnections', '0'],
      ['maxTcpConnectionsPerIp', '-1'],
      ['maxHttp2ConcurrentStreams', '4294967296'],
      ['oauthRefreshAtPercent', '0'],
      ['oauthRefreshAtPercent', '101'],
    ] as const) {
      const result = spawnSync(helm, ['template', 'invalid-transport-limit', chart, '--set', `config.${key}=${value}`], { cwd: repository, encoding: 'utf8', shell: false });
      assert.notEqual(result.status, 0, `chart accepted config.${key}=${value}`);
      assert.ok(result.stderr.includes(key), `expected validation error for config.${key}: ${result.stderr}`);
    }
    const oldSchema = spawnSync(helm, ['template', 'invalid-old-schema', chart, '--set', `migration.schemaVersion=${sqlite - 1}`], { cwd: repository, encoding: 'utf8', shell: false });
    for (const values of [
      ['roles.gateway.resources.limits.memory=1Gi'],
      ['roles.gateway.resources.limits.memory=2303Mi'],
      ['roles.all.enabled=true', 'roles.gateway.enabled=false', 'roles.control.enabled=false', 'roles.worker.enabled=false', 'roles.all.resources.limits.memory=767Mi'],
      ['config.proxyMemoryBudgetBytes=1879048193', 'roles.gateway.resources.limits.memory=2Gi'],
    ]) {
      const result = spawnSync(helm, ['template', 'invalid-workload-budget', chart, ...values.flatMap((value) => ['--set', value])], { cwd: repository, encoding: 'utf8', shell: false });
      assert.notEqual(result.status, 0, `memory cross-field gate accepted ${values.join(',')}`);
      assert.match(result.stderr, /memory must cover config.proxyMemoryBudgetBytes plus 256Mi/);
    }
    assert.notEqual(oldSchema.status, 0, 'chart accepted a schema override from the previous migration');
    assert.match(oldSchema.stderr, /migration.schemaVersion must match chart schema generation/);
    const disabledOldSchema = run(helm, ['template', 'disabled-old-schema', chart, '--set', 'migration.enabled=false', '--set', `migration.schemaVersion=${sqlite - 1}`]);
    assert.doesNotMatch(disabledOldSchema, /kind: Job/);
    const matchingSchema = run(helm, ['template', 'matching-schema', chart, '--set', `migration.schemaVersion=${sqlite}`]);
    assert.ok(matchingSchema.includes(`memeloop.io/schema-generation: "v${sqlite}"`));
    for (const budget of ['268435456', '805306368']) {
      const result = spawnSync(helm, ['template', 'body-memory-budget', chart,
        '--set', 'config.responsesBodyMaxBytes=67108864',
        '--set', `config.proxyMemoryBudgetBytes=${budget}`,
        '--set', 'roles.gateway.resources.limits.memory=1280Mi'],
      { cwd: repository, encoding: 'utf8', shell: false });
      assert.equal(result.status, 0, `body size must not force a 12x memory budget: ${result.stderr}`);
    }

    if (kubeconform) validateManifest(Object.values(output).join('\n---\n'));
  } finally { rmSync(workspace, { recursive: true, force: true }); }
});


test('worker shares bootstrap grant authority while gateway keeps its role sentinel', () => {
  const documents = parseAllDocuments(run(helm, ['template', 'grant-authority', chart,
    '--set', 'config.serviceTokenSecret.name=grant-authority-secret',
    '--set', 'config.serviceTokenSecret.key=authority-token',
  ])).map(document => document.toJSON()).filter(Boolean);
  for (const role of ['control', 'worker', 'gateway']) {
    const deployment = documents.find(document => document.kind === 'Deployment'
      && document.metadata.name.endsWith(`-${role}`));
    assert.ok(deployment, `${role} deployment is rendered`);
    const environment = deployment.spec.template.spec.containers[0].env;
    const token = environment.find((entry: any) => entry.name === 'MTC_SERVICE_TOKEN');
    if (role === 'gateway') assert.equal(token.value, 'bootstrap-disabled-for-this-role');
    else assert.deepEqual(token.valueFrom.secretKeyRef, { name: 'grant-authority-secret', key: 'authority-token' });
    if (role === 'worker') assert.equal(environment.some((entry: any) => entry.name === 'MTC_RUNTIME_PROFILING_ENABLED'), false);
  }
});
