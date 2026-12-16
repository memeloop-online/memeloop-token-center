import { activateOperatorFixtureSession } from '../support/operator-session-fixture';
import { createRoot } from 'react-dom/client';
import { useLayoutEffect, useState } from 'react';
import { I18nProvider, useI18n } from '../../src/i18n';
import { MtcFluentProvider } from '../../src/design-system';
import { ProvidersPage, RoutesPage } from '../../src/operator/pages/ManagementPages';
import { AppShell } from '../../src/app/AppShell';
import type { AppRouteKey } from '../../src/app/routes';
import type { UpstreamQuotaSnapshot } from '../../src/operator/upstreamQuota';
import '../../src/styles.css';
import '../../src/theme.css';
import '../../src/operator/operator.css';
import '../../src/app-shell.css';

import type {} from '../support/form-journey-globals';
import { builtinApiKeyCredential } from './builtin-api-key-credential';
import { providerEditShape } from './provider-edit-shapes';
window.formJourneyReads = []; window.formJourneyWrites = 0;
window.formJourneyQuotaBulkReads = [];
window.deferNextFormQuotaBulkRead = new URLSearchParams(location.search).has('hold-quota-bulk-read');
window.failNextFormWrite = false;
window.failNextFormNotesWrite = false;
window.conflictNextFormNotesWrite = false;
window.deferNextFormNotesWrite = false;
window.deferNextFormQuotaRead = false;
window.deferNextFormProxyRead = false;
window.deferNextFormProxyPolicyWrite = false;
let releaseProxyPolicy: (() => void) | undefined;
window.releaseFormProxyPolicyWrite = () => { if (!releaseProxyPolicy) throw new Error('No pending proxy policy write'); releaseProxyPolicy(); releaseProxyPolicy = undefined; };
let releaseProviderCreate: ((status: number) => void) | undefined;
window.releaseFormProviderCreate = status => { if (!releaseProviderCreate) throw new Error('No pending provider create'); releaseProviderCreate(status); releaseProviderCreate = undefined; };
let createdProvider: typeof account | undefined;
let releaseProxy: (() => void) | undefined;
window.releaseFormProxyRead = () => { if (!releaseProxy) throw new Error('No pending proxy read'); releaseProxy(); releaseProxy = undefined; };
let releaseNotes: (() => void) | undefined;
window.releaseFormNotesWrite = () => { if (!releaseNotes) throw new Error('No pending notes write'); releaseNotes(); releaseNotes = undefined; };
let releaseQuota: (() => void) | undefined;
window.releaseFormQuotaRead = () => { if (!releaseQuota) throw new Error('No pending quota read'); releaseQuota(); releaseQuota = undefined; };
let releaseQuotaBulkRead: (() => void) | undefined;
window.releaseFormQuotaBulkRead = () => { if (!releaseQuotaBulkRead) throw new Error('No pending bulk quota read'); releaseQuotaBulkRead(); releaseQuotaBulkRead = undefined; };
const workflows = new URLSearchParams(location.search).has('workflows');
const existingRoute = { id: 'route-existing', tenant_external_id: 'fixture', public_model: 'research-model', upstream_model: 'fixture-model', protocol: 'openai', upstream_account_ids: ['account-native'], enabled: true, priority: 0, grant_revision: 1, created_at: 1, updated_at: 1 };
let routeRows = [existingRoute];
const proxyAuthority = !new URLSearchParams(location.search).has('proxy-no-authority');
const account = { id: 'account-native', tenant_id: 'tenant-fixture', tenant_external_id: 'fixture', name: '研发订阅', driver: 'openai-codex', auth_kind: 'oauth', connection_method: 'oauth', status: 'active', notes: null as string | null, config: { base_url: 'https://chatgpt.com/backend-api/codex' }, has_proxy: true, proxy_scheme: 'socks5h', proxy_remote_dns: true, can_update_transport_proxy: proxyAuthority, can_bind_transport_group: proxyAuthority, credential_generation: 1, route_count: 1, created_at: 1, updated_at: 1 };
const editShape = providerEditShape(new URLSearchParams(location.search).get('provider-shape'));
if (editShape) { Object.assign(account.config, editShape.config); Object.assign(account, { name: 'synthetic.automation.account@example.invalid', proxy_fingerprint: 'synthetic-diagnostic-fingerprint' }); }
let proxyUrl = 'socks5h://fixture-user:fixture-password@10.0.0.15:1080';
let selectionVersion = 0;
let selectedProxy = 'exit-15';
const networkProxies = [15, 10, 20, 30, 40].map(last => ({ id: `exit-${last}`, tenant_external_id: 'fixture', name: `Fixture exit ${last}`, version: 1,
  address: { scheme: 'socks5h', host: `10.0.0.${last}`, port: 1080, remote_dns: true, has_auth: last === 15 },
  probe: { enabled: false, target_url: 'https://example.invalid/', interval_ms: 60000, attempts: 1 },
  active_health: { status: 'unknown', checked_at: null, latency_ms: null, scope: 'proxy' }, created_at: 1, updated_at: 1 }));
const proxySelection = () => ({ configuration_revision: selectionVersion, account_id: account.id, tenant_external_id: account.tenant_external_id,
  selection_version: selectionVersion, binding_version: selectionVersion, credential_generation: account.credential_generation, account_updated_at: account.updated_at,
  desired: { mode: 'manual', proxy_id: selectedProxy, group_id: null, plugin_id: null, plugin_version: null, config: {} }, applied: { pending: false } });
function formQuotaSnapshot(value: { id: string; tenant_external_id: string; driver: string; credential_generation: number }): UpstreamQuotaSnapshot {
  const generation = value.credential_generation;
  const now = Date.now();
  return {
    contract_version: 'upstream_quota_v1', upstream_account_id: value.id, tenant_external_id: value.tenant_external_id, provider: value.driver,
    status: 'ready', observed_at: now, stale_after: null, stale: false, freshness: 'fresh', plan_type: null, workspace: null, error_code: null,
    capabilities: { read: true, plan: true, workspace: false, window_amounts: false, window_amount_unit: false, window_percent: true, reset_credit_expiry: true, subscription_expiry: false, supplier_read_only: true, refreshes_credentials: false, consumes_reset_credit: false },
    subscription_active_until: null, credits: { balance: null, unlimited: null, has_credits: null, source: null },
    reset_credits: [{ status: 'available', granted_at: now - 60_000, expires_at: now + 3_600_000, source: 'codex_reset_credits' }],
    windows: [{ id: 'primary', label: `代次 ${generation} 额度`, used_percent: generation === 1 ? 75 : 25, used: null, remaining: null, limit: null, unit: null, reset_at: now + 3_600_000, period_seconds: null, source: 'provider_usage', reset_is_estimated: false, allowed: true, limit_reached: false }],
    reset_capability: { provider_supported: generation === 1, implementation_available: generation === 1, prepare_available: generation === 1, confirmation_required: true, retryable: false, available_credits: 1, applicable_credits: 1, reason: generation === 1 ? 'explicit_confirmation_required' : 'quota_reset_not_supported', credit_error_code: null, evidence: 'server_driver_contract' },
  };
}
window.fetch = async (input, init) => {
  const url = new URL(typeof input === 'string' ? input : input instanceof URL ? input.href : input.url, location.origin);
  const path = url.pathname;
  if (path === '/ui-assets/service-status') return Response.json({ status: 'ready', checks: { database: 'ok', archive: 'ok' } });
  const method = init?.method ?? (input instanceof Request ? input.method : 'GET');
  if (path === '/internal/v1/transport-proxy-groups/access' && method === 'GET' && !url.search) return Response.json({ can_manage: false });
  if (path.startsWith('/internal/v1/transport-prox') || path === '/internal/v1/upstreams/account-native/transport-proxy-selection' || (method === 'GET' && path === '/internal/v1/upstreams/account-native/transport-proxy')) {
    if (method !== 'GET') window.formJourneyWrites++;
    if (account.can_update_transport_proxy !== true) return new Response(JSON.stringify({ error: { code: 'forbidden' } }), { status: 403 });
    if (method === 'GET') {
      if (url.searchParams.get('tenant_external_id') !== account.tenant_external_id) throw new Error('Proxy policy tenant mismatch');
      if (init?.cache !== 'no-store' || init.credentials !== 'same-origin' || init.referrerPolicy !== 'no-referrer') throw new Error('Proxy policy reads must stay private and uncached');
      window.formJourneyReads.push(path);
      if (path === '/internal/v1/transport-proxies') return Response.json({ items: networkProxies });
      if (path === '/internal/v1/transport-proxy-groups') return Response.json({ items: [] });
      if (path === '/internal/v1/transport-proxy-strategies') return Response.json({ items: [{ id: 'manual', version: '1', schema: { type: 'object', properties: {} }, default: {} }] });
      if (path === '/internal/v1/upstreams/account-native/transport-proxy') {
        const selection = proxySelection();
        const snapshot = { account_id: selection.account_id, proxy_url: proxyUrl, supported: true, proxy_network_scope: 'private', source: 'manual', configuration_state: 'applied', selected_member_id: selection.desired.proxy_id, updated_at: selection.account_updated_at, credential_generation: selection.credential_generation, selection };
        const response = () => Response.json(snapshot, { headers: { 'Cache-Control': 'private, no-store' } });
        if (window.deferNextFormProxyRead) {
          window.deferNextFormProxyRead = false;
          // Ignore AbortSignal: this must return the original snapshot even after a save.
          return new Promise<Response>(resolve => { releaseProxy = () => resolve(response()); });
        }
        return response();
      }
      throw new Error('Unexpected proxy policy read');
    }
    if (method !== 'PUT' || path !== '/internal/v1/upstreams/account-native/transport-proxy-selection' || !workflows || !new URLSearchParams(location.search).has('proxy-workflow')) throw new Error('Mutation outside proxy policy workflow');
    const data = JSON.parse(String(init?.body ?? '{}'));
    if (Object.keys(data).sort().join(',') !== ['tenant_external_id', 'expected_selection_version', 'expected_binding_version', 'expected_credential_generation', 'expected_updated_at', 'mode', 'proxy_id', 'config'].sort().join(',') || data.tenant_external_id !== account.tenant_external_id || data.mode !== 'manual' || JSON.stringify(data.config) !== '{}') throw new Error('Proxy policy request shape');
    if (data.expected_selection_version !== selectionVersion || data.expected_binding_version !== selectionVersion || data.expected_credential_generation !== account.credential_generation || data.expected_updated_at !== account.updated_at) return Response.json({ error: { code: 'network_proxy_selection_version_conflict' } }, { status: 409 });
    const chosen = networkProxies.find(proxy => proxy.id === data.proxy_id); if (!chosen) throw new Error('Unknown proxy identity');
    window.formJourneyLastProxyPolicyWrite = structuredClone(data);
    selectedProxy = chosen.id; selectionVersion++; account.credential_generation++; account.updated_at++;
    proxyUrl = `socks5h://${chosen.address.host}:${chosen.address.port}`;
    const savedSelection = proxySelection();
    if (window.deferNextFormProxyPolicyWrite) {
      window.deferNextFormProxyPolicyWrite = false;
      return new Promise<Response>(resolve => { releaseProxyPolicy = () => resolve(Response.json(savedSelection, { status: 202 })); });
    }
    return Response.json(savedSelection, { status: 202 });
  }
  if (method !== 'GET') {
    window.formJourneyWrites++;
    if (workflows && new URLSearchParams(location.search).has('provider-workflow') && method === 'POST' && path === '/internal/v1/upstreams') {
      window.formJourneyLastProviderCreate = JSON.parse(String(init?.body ?? '{}'));
      if (window.failNextFormWrite) { window.failNextFormWrite = false; return new Response(JSON.stringify({ error: { message: '模拟创建失败，草稿仍在' } }), { status: 400 }); }
      const payload = window.formJourneyLastProviderCreate!;
      const result = { ...account, id: 'account-created', name: payload.name, driver: payload.driver, tenant_external_id: payload.tenant_external_id };
      if (window.deferNextFormProviderCreate) {
        window.deferNextFormProviderCreate = false;
        return new Promise<Response>(resolve => { releaseProviderCreate = status => {
          if (status === 201) createdProvider = result;
          resolve(new Response(JSON.stringify(status === 201 ? result : { error: { message: 'Late create failure' } }), { status }));
        }; });
      }
      createdProvider = result;
      return new Response(JSON.stringify(result), { status: 201 });
    }
    if (workflows && new URLSearchParams(location.search).has('notes-workflow') && method === 'PATCH' && path === '/internal/v1/upstreams/account-native/notes') {
      const data = JSON.parse(String(init?.body ?? '{}'));
      if (data.tenant_external_id !== account.tenant_external_id) throw new Error('fixture notes tenant mismatch');
      if (!Object.hasOwn(data, 'notes')) return new Response(JSON.stringify({ error: { message: 'fixture notes field required' } }), { status: 422 });
      if (window.failNextFormNotesWrite) { window.failNextFormNotesWrite = false; return new Response(JSON.stringify({ error: { message: '模拟备注保存失败，草稿仍在' } }), { status: 400 }); }
      if (window.conflictNextFormNotesWrite || data.expected_updated_at !== account.updated_at) {
        window.conflictNextFormNotesWrite = false;
        return new Response(JSON.stringify({ error: { message: 'fixture notes revision conflict' } }), { status: 409 });
      }
      window.formJourneyLastNotesWrite = structuredClone(data);
      const applyNotes = () => {
        account.notes = data.notes;
        account.updated_at++;
        return { id: account.id, notes: account.notes, notes_format: 'markdown', updated_at: account.updated_at };
      };
      if (window.deferNextFormNotesWrite) {
        window.deferNextFormNotesWrite = false;
        // Deliberately ignore scope changes: a late response must not publish
        // into a workspace that no longer owns it.
        return new Promise<Response>(resolve => { releaseNotes = () => resolve(new Response(JSON.stringify(applyNotes()))); });
      }
      return new Response(JSON.stringify(applyNotes()));
    }
    if (workflows && new URLSearchParams(location.search).has('proxy-workflow') && method === 'PUT' &&
      (path === '/internal/v1/upstreams/account-native/transport-proxy' || path === '/internal/v1/upstreams/account-native')) {
      const data = JSON.parse(String(init?.body ?? '{}'));
      if (data.expected_updated_at !== account.updated_at) return new Response(JSON.stringify({ error: { message: 'fixture revision conflict' } }), { status: 409 });
      if (path.endsWith('/transport-proxy')) {
        if (data.expected_credential_generation !== account.credential_generation) throw new Error('fixture credential revision mismatch');
        account.credential_generation++;
        proxyUrl = data.proxy_url;
      } else {
        window.formJourneyLastProviderWrite = structuredClone(data);
        account.name = data.name;
        if (Object.hasOwn(data, 'config')) account.config = data.config;
      }
      account.updated_at++;
      return new Response(JSON.stringify(!path.endsWith('/transport-proxy') && !Object.hasOwn(data, 'config')
        ? { id: account.id, name: account.name, updated_at: account.updated_at, tenant_id: account.tenant_id, tenant_external_id: account.tenant_external_id }
        : { ...account, can_bind_transport_group: undefined }));
    }
    if (!workflows || !['/internal/v1/model-routes', '/internal/v1/model-routes/route-existing'].includes(path) || !['POST', 'PUT'].includes(method)) throw new Error('Mutation outside the explicit local workflow fixture');
    if (window.failNextFormWrite) { window.failNextFormWrite = false; return new Response(JSON.stringify({ error: { message: '模拟保存失败，草稿仍在' } }), { status: 400 }); }
    const data = JSON.parse(String(init?.body ?? '{}'));
    if (method === 'POST') routeRows = [...routeRows, { ...existingRoute, ...data, id: 'route-created' }];
    else routeRows = routeRows.map(route => route.id === 'route-existing' ? { ...route, ...data } : route);
    return new Response(JSON.stringify({ ...existingRoute, ...data }));
  }
  window.formJourneyReads.push(path);
  if (/^\/internal\/v1\/upstreams\/[^/]+\/quota$/.test(path)) {
    const knownAccounts = [account, ...(createdProvider ? [createdProvider] : [])];
    const value = knownAccounts.find(value => path === '/internal/v1/upstreams/' + value.id + '/quota' && value.tenant_external_id === url.searchParams.get('tenant_external_id') && value.status === 'active');
    const trigger = url.searchParams.get('trigger');
    if (!value || url.searchParams.get('fresh') !== 'true' || !['bulk', 'manual'].includes(trigger ?? '')) throw new Error('Form quota fixture requires an eligible account, tenant and fresh read');
    const snapshot = formQuotaSnapshot(value);
    if (trigger === 'bulk') {
      window.formJourneyQuotaBulkReads.push(value.id);
      if (window.deferNextFormQuotaBulkRead) {
        window.deferNextFormQuotaBulkRead = false;
        return new Promise<Response>(resolve => { releaseQuotaBulkRead = () => resolve(new Response(JSON.stringify(snapshot))); });
      }
    } else if (window.deferNextFormQuotaRead) {
      window.deferNextFormQuotaRead = false;
      return new Promise<Response>(resolve => { releaseQuota = () => resolve(new Response(JSON.stringify(snapshot))); });
    }
    return new Response(JSON.stringify(snapshot));
  }
  const providers = [{ id: 'openai-codex', display_name: 'Codex 订阅', source: 'builtin', protocols: ['openai'],
    quota_capabilities: { read: true, reset_credit_expiry: true },
    credential_schema: { type: 'object', properties: { type: { const: 'oauth' } } }, config_schema: { type: 'object', properties: { base_url: { type: 'string', const: 'https://chatgpt.com/backend-api/codex', readOnly: true } } }, oauth_adapter: { flow_kind: 'openai_device' } },
  { id: 'http-json', display_name: '自部署模型', source: 'builtin', protocols: ['openai'], credential_schema: { type: 'object', properties: { api_key: { type: 'string', title: 'API key', writeOnly: true } } },
    config_schema: { type: 'object', required: ['base_url'], properties: { base_url: { type: 'string', title: 'Base URL' }, timeout_seconds: { type: 'integer', title: 'Timeout seconds', minimum: 1, default: 30 } } } }];
  if (new URLSearchParams(location.search).has('provider-create-shape')) {
    Object.assign(providers[1], {
      credential_schema: { oneOf: [{ title: 'API key through an account proxy', type: 'object', additionalProperties: false,
        required: ['type', 'value', 'proxy_url', 'proxy_network_scope'], properties: {
          type: { const: 'api_key_proxy', title: 'Credential type' },
          value: { type: 'string', minLength: 1, writeOnly: true, title: 'Credential value' },
          proxy_url: { type: 'string', pattern: '^socks5h?://', minLength: 1, writeOnly: true, title: 'Proxy URL' },
          proxy_network_scope: { type: 'string', const: 'private' },
          header: { type: 'string', default: 'authorization' }, prefix: { type: 'string', default: 'Bearer ' },
        } }] },
      config_schema: { type: 'object', additionalProperties: true, required: ['base_url', 'vendor_required', 'stream_usage_contract'], properties: {
        base_url: { type: 'string', format: 'uri', title: 'Base URL' },
        vendor_required: { type: 'string', minLength: 1, title: 'Vendor setup' },
        network_scope: { type: 'string', enum: ['public', 'private'], default: 'public' },
        timeout_seconds: { type: 'integer', minimum: 1, maximum: 600, default: 120 },
        reservation_token_bounds: { type: 'object', additionalProperties: { type: 'integer', minimum: 1 }, default: { 'model-x': 4096 } },
        responses_transport: { type: 'string', enum: ['native_responses', 'chat_completions'], default: 'native_responses' },
        stream_usage_contract: { type: 'string', enum: ['none', 'openai-chat-usage-only'], default: 'none', title: 'Streaming usage contract' },
        provider_asset_reads_repeatable: { type: 'boolean', default: false },
      } },
    });
  }
  if (new URLSearchParams(location.search).has('provider-builtin-api-key')) {
    Object.assign(providers[1], { credential_schema: { oneOf: [
      { title: 'No authentication', type: 'object', additionalProperties: false, required: ['type'], properties: { type: { const: 'none', title: 'Credential type' } } },
      builtinApiKeyCredential,
    ] } });
  }
  if (path === '/internal/v1/upstreams' && window.failNextFormAccountRead) {
    window.failNextFormAccountRead = false;
    return new Response(JSON.stringify({ error: { message: 'Fixture list read failure' } }), { status: 503 });
  }
  if (editShape) {
    Object.assign(providers[0].config_schema, { required: editShape.schema.required });
    Object.assign(providers[0].config_schema.properties, editShape.schema.properties);
  }
  let value: unknown = [];
  if (path === '/internal/v1/provider-types') value = providers;
  else if (path === '/internal/v1/upstreams') value = workflows ? [account, ...(createdProvider ? [createdProvider] : [])] : [];
  else if (path === '/internal/v1/model-routes') value = workflows ? routeRows : [];
  else if (path.endsWith('/models')) value = { status: 'ready', models: [{ id: 'fixture-model', protocol: 'openai' }] };
  else if (path === '/internal/v1/upstream-models') value = { data: workflows ? [{ id: 'fixture-model', protocol: 'openai', supported_account_count: 1, eligible_account_count: 1, complete_coverage: true }] : [], eligible_account_count: workflows ? 1 : 0, unknown_account_count: 0, stale_account_count: 0 };
  else if (path.includes('monitoring')) value = { contract_version: 'v1', top_upstream_models: [] };
  else if (path.includes('availability')) value = { contract_version: 'upstream_account_availability_v1', accounts: [] };
  return new Response(JSON.stringify(value), { status: 200, headers: { 'Content-Type': 'application/json' } });
};
const routes = new URLSearchParams(location.search).get('view') === 'routes';
function Preview() {
  const { locale, setLocale } = useI18n();
  const [view, setView] = useState<AppRouteKey>(routes ? 'routes' : 'providers');
  const [scope, setScope] = useState({ token: 'mock-only', tenant: 'fixture', writeTenant: 'fixture' });
  useLayoutEffect(() => activateOperatorFixtureSession(scope.token), [scope.token]);
  window.changeFormProviderScope = field => setScope(current => ({ ...current, [field]: `${current[field]}-next` }));
  const content = view === 'routes' ? <RoutesPage token={scope.token} tenant="fixture" /> : <ProvidersPage {...scope} />;
  return <>{new URLSearchParams(location.search).has('provider-create-shape') && <button type="button" data-change-locale onClick={() => setLocale(locale === 'en' ? 'zh-CN' : 'en')}>Change language</button>}{workflows ? <AppShell surface="operator" route={view} onNavigate={setView}>{content}</AppShell> : <main style={{ padding: 20, maxWidth: 1100, margin: 'auto' }}>{content}</main>}</>;
}
createRoot(document.getElementById('root')!).render(<I18nProvider><MtcFluentProvider><Preview /></MtcFluentProvider></I18nProvider>);
