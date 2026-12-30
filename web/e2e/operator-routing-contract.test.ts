import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import { tenantForCredential } from '../src/credentialStorage.js';
import { operatorRouteKeys } from '../src/operator/scope/operatorRoutes.js';
import { needsOperatorTenant, operatorRoutesFor } from '../src/operator/scope/operatorAccess.js';

const operator = readFileSync(new URL('../src/operator/Operator.tsx', import.meta.url), 'utf8');
const scope = readFileSync(new URL('../src/operator/hooks/useOperatorScope.ts', import.meta.url), 'utf8');
const requestsPage = readFileSync(new URL('../src/operator/pages/RequestsPage.tsx', import.meta.url), 'utf8');
const managementPages = readFileSync(new URL('../src/operator/pages/ManagementPages.tsx', import.meta.url), 'utf8');
const resourceHook = readFileSync(new URL('../src/operator/hooks/useOperatorResource.ts', import.meta.url), 'utf8');
const resourceListStatusFilter = readFileSync(new URL('../src/operator/ResourceListStatusFilter.tsx', import.meta.url), 'utf8');
const typedFilterBuilder = readFileSync(new URL('../src/operator/TypedFilterBuilder.tsx', import.meta.url), 'utf8');
const upstreamModelCombobox = readFileSync(new URL('../src/operator/UpstreamModelCombobox.tsx', import.meta.url), 'utf8');
const managedModelSync = readFileSync(new URL('../src/operator/managedModelSync.ts', import.meta.url), 'utf8');

test('operator exposes controlled built-in and plugin routing without coupling credentials to the URL', () => {
  assert.match(operator, /type OperatorApplicationRoute = OperatorRouteKey \| PluginRouteKey/);
  assert.match(operator, /route\?: OperatorApplicationRoute/);
  assert.match(operator, /onRouteChange\?: \(route: OperatorApplicationRoute, context\?: ProxyGroupNavigationContext\)/);
  assert.match(operator, /embedded\?: boolean/);
  assert.match(operator, /showNavigation\?: boolean/);
  // Reloading failed login configuration carries no credential or route state.
  assert.doesNotMatch(operator.replaceAll('window.location.reload()', ''), /URLSearchParams|location\.|history\./);
});

test('sessions are a first-class operator route and all page keys are explicit', () => {
  assert.deepEqual(operatorRouteKeys, [
    'overview', 'requests', 'sessions', 'usage', 'generations', 'providers', 'proxy-groups', 'routes',
    'pricing', 'tenants', 'credentials', 'service-credentials', 'plugins', 'system-settings', 'identity',
  ]);
  assert.match(operator, /case 'sessions': page = <SessionsPage/);
  assert.match(operator, /case 'tenants': page = <GuardedManagementPage><TenantManager /);
  assert.match(operator, /case 'service-credentials': page = <GuardedManagementPage><ServiceCredentialsPage /);
  assert.match(operator, /<PersonalSettingsPage session=\{sessionDisplay\}>\{signOut\}/);
  assert.match(operator, /case 'proxy-groups': page = <ProxyGroupsPage/);
  // Requests and generations share one RequestWorkspace; its mode switch only
  // navigates between those two routes, so sessions keep an independent page.
  assert.match(operator, /case 'requests':/);
  assert.match(operator, /case 'generations': page = <RequestWorkspace mode=\{activeRoute === 'generations' \? 'generations' : 'requests'\}/);
  assert.match(operator, /onModeChange=\{\(mode\) => navigate\(mode\)\}/);
});

test('workspace access follows required reads, tenant binding and global authority', () => {
  const tenant = { authorizationScope: 'tenant', scopes: ['requests:read', 'service_tokens:read', 'tenants:read'] } as const;
  assert.deepEqual(operatorRoutesFor(tenant, true), ['overview', 'requests', 'sessions', 'usage', 'generations', 'pricing']);
  assert.deepEqual(operatorRoutesFor({ ...tenant, scopes: ['prices:read'] }, true), ['pricing']);
  const generationPrices = { authorizationScope: 'global', scopes: ['prices:read'] } as const;
  assert.equal(needsOperatorTenant(generationPrices), false);
  assert.deepEqual(operatorRoutesFor(generationPrices, false), ['pricing']);
  assert.deepEqual(operatorRoutesFor(tenant, false), []);
  const service = { authorizationScope: 'global', scopes: ['service_tokens:read'] } as const;
  assert.equal(needsOperatorTenant(service), false);
  assert.equal(needsOperatorTenant({ ...service, scopes: ['service_tokens:read', 'service_tokens:write', 'tenants:read'] }), true);
  assert.deepEqual(operatorRoutesFor(service, false), ['service-credentials']);
  assert.deepEqual(operatorRoutesFor({ ...tenant, scopes: ['providers:read', 'providers:write'] }, true), ['providers']);
  assert.deepEqual(operatorRoutesFor({ ...service, scopes: ['providers:read', 'providers:write'] }, true), ['providers', 'proxy-groups']);
  assert.deepEqual(operatorRoutesFor({ ...service, scopes: ['keys:read', 'schemas:read'] }, true), ['credentials']);
  for (const scopes of [null, [], ['*'], ['keys:write']]) assert.deepEqual(operatorRoutesFor({ ...service, scopes }, true), []);
});

test('session discovery permits only tenant and plugin directories before a page mounts', () => {
  assert.doesNotMatch(scope, /loadAllControlPages/);
  assert.match(scope, /readTenantPage\(source, \{\}, options\)/);
  assert.match(scope, /readTenantPage\(source, \{ exact \}, options\)/);
  assert.match(scope, /tenant-management\?active_only=true/);
  assert.deepEqual([...scope.matchAll(/\/internal\/v1\/[\w/-]+/g)].map(match => match[0]).sort(),
    ['/internal/v1/plugins', '/internal/v1/tenant-management', '/internal/v1/tenants']);
  assert.match(scope, /directoryAttempt\.authorize\(sessionKey\)/);
});

test('operator restores an allowed tenant and otherwise selects an explicit tenant', () => {
  const tenants = [{ external_id: 'archive' }, { external_id: 'default' }];
  assert.equal(tenantForCredential(tenants, 'archive'), 'archive');
  assert.equal(tenantForCredential(tenants, 'missing'), 'default');
  assert.equal(tenantForCredential([{ external_id: 'only' }], ''), 'only');
  assert.equal(tenantForCredential([{ external_id: 'one' }, { external_id: 'two' }], ''), 'one');
});

test('mutation scopes remain explicit and shared local filters retain their preference', () => {
  // Credential status is now server-paginated. Its initial active query and
  // user-driven transitions are covered by the actual workspace browser test.
  assert.match(resourceListStatusFilter, /return window\.localStorage\.getItem\(key\) === 'all' \? 'all' : 'normal';/);
  assert.match(resourceListStatusFilter, /const \[selection, setStoredSelection\] = useState<ResourceListStatusSelection>\(\(\) => readSelection\(storageKey\)\)/);
  assert.match(scope, /writeTenant: state\.tenant,/);
  assert.doesNotMatch(operator, /<option value="">/);
});

test('request filters use current scoped routing metadata without upstream model enumeration', () => {
  // Only a missing token disables the filter builder; an in-flight query keeps
  // the current filters editable so a follow-up search can be prepared.
  assert.match(requestsPage, /<TypedFilterBuilder ast=\{filters\} disabled=\{!token\.trim\(\)\} onApply=\{onApply\} onClear=\{onClear\} scope="requests" token=\{token\} tenant=\{tenant\} upstreams=\{upstreams\} \/>/);
  assert.doesNotMatch(typedFilterBuilder, /loadFilterModelRoutes|routeModelOptions|api<ModelRouteView/);
  assert.match(typedFilterBuilder, /groupBy="none"/);
  assert.match(typedFilterBuilder, /<ModelPicker/);
  assert.doesNotMatch(typedFilterBuilder, /\/internal\/v1\/upstream-models/);
  assert.match(typedFilterBuilder, /upstreams\.filter\(\(account\) => account\.status === 'active'\)\.map\(\(account\) => <option value=\{account\.id\}/);
});

test('pricing sync and resource refreshes retain only current operation results', () => {
  assert.match(managementPages, /const syncSequence = useRef\(0\)/);
  assert.match(managementPages, /sequence !== syncSequence\.current/);
  assert.match(managementPages, /syncSequence\.current \+= 1; setSyncing\(false\)/);
  assert.match(resourceHook, /refreshError\?: string/);
  assert.match(resourceHook, /refreshError: action\.message/);
});

test('route create and edit use the canonical OpenAI Audio protocol', () => {
  assert.match(managedModelSync, /\['openai', 'anthropic', 'openai-audio', 'generation'\]/);
  const editor = readFileSync(new URL('../src/operator/RelayModelEditor.tsx', import.meta.url), 'utf8');
  assert.match(editor, /const knownProtocols = managedRouteProtocols/);
  assert.doesNotMatch(editor, /protocol === 'audio'/);
  assert.match(upstreamModelCombobox, /protocol === 'openai-audio'/);
  assert.doesNotMatch(upstreamModelCombobox, /protocol === 'audio'/);
});

test('operator deep links and the Control shell share the front-end slug manifest', () => {
  const web = readFileSync(new URL('../../src/api/web.rs', import.meta.url), 'utf8');
  const manifest = readFileSync(new URL('../src/app/operatorRouteKeys.ts', import.meta.url), 'utf8');
  assert.match(web, /include_str!\("\.\.\/\.\.\/web\/src\/app\/operatorRouteKeys\.ts"\)/);
  assert.match(manifest, /^export const operatorRouteKeys = \[\n(?:  '[a-z-]+',\n)+\] as const;\n$/);
  assert.deepEqual([...manifest.matchAll(/  '([a-z-]+)',/g)].map((match) => match[1]), [...operatorRouteKeys]);
});
