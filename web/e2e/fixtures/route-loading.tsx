import { StrictMode, useState } from 'react';
import { createRoot } from 'react-dom/client';

import { I18nProvider } from '../../src/i18n';
import { RoutesPage } from '../../src/operator/pages/ManagementPages';
import { activateOperatorFixtureSession } from '../support/operator-session-fixture';
import '../../src/styles.css';
import '../../src/theme.css';
import '../../src/operator/operator.css';

declare global {
  interface Window {
    routeLoadingFixture: {
      calls: string[];
      aborted: string[];
      release: (name: string) => void;
      routeWrites: Array<Record<string, unknown>>;
    };
  }
}

const parameters = new URLSearchParams(location.search);
const releases = new Map<string, Set<() => void>>();
const savedRoutes = new Map<string, Record<string, unknown>>();
let routeTailFailuresRemaining = parameters.has('fail-route-tail-until-retry') ? 4 : 0;
let catalogFailuresRemaining = parameters.has('fail-catalog-until-retry') ? 1 : 0;
activateOperatorFixtureSession('mts_route_loading');
window.routeLoadingFixture = {
  calls: [],
  aborted: [],
  routeWrites: [],
  release(name) {
    const callbacks = releases.get(name);
    releases.delete(name);
    callbacks?.forEach((release) => release());
  },
};

function json(value: unknown, status = 200) {
  return new Response(JSON.stringify(value), { status, headers: { 'Content-Type': 'application/json' } });
}

function waitForRelease(name: string, signal: AbortSignal | null | undefined, call: string) {
  return new Promise<void>((resolve, reject) => {
    if (signal?.aborted) {
      window.routeLoadingFixture.aborted.push(call);
      reject(signal.reason ?? new DOMException('Aborted', 'AbortError'));
      return;
    }
    const callbacks = releases.get(name) ?? new Set<() => void>();
    const cleanup = () => {
      callbacks.delete(release);
      signal?.removeEventListener('abort', abort);
      if (callbacks.size === 0) releases.delete(name);
    };
    const release = () => { cleanup(); resolve(); };
    const abort = () => {
      cleanup();
      window.routeLoadingFixture.aborted.push(call);
      reject(signal?.reason ?? new DOMException('Aborted', 'AbortError'));
    };
    callbacks.add(release);
    releases.set(name, callbacks);
    signal?.addEventListener('abort', abort, { once: true });
  });
}

function routeRows(tenant: string) {
  if (!parameters.has('paged-routes')) {
    const base = {
      id: 'route-loading-fixture', tenant_external_id: tenant, public_model: 'fixture-public-model',
      upstream_account_ids: parameters.has('paged-accounts') ? ['account-001'] : [], included_provider_group_ids: [], excluded_provider_group_ids: [], route_group_ids: [],
      granted_credential_ids: [], custom_model_confirmed: false, upstream_model: 'fixture-upstream-model', protocol: 'openai',
      priority: 0, enabled: true, created_at: 1_700_000_000_000, updated_at: 1_700_000_000_000, grant_revision: 1,
    };
    return [{ ...base, ...savedRoutes.get(base.id) }];
  }
  const grantedCredentialId = '00000000-0000-4000-8000-000000000042';
  return Array.from({ length: 101 }, (_, index) => {
    const id = `${tenant}-route-${String(index).padStart(3, '0')}`;
    const base = {
      id, tenant_external_id: tenant,
      public_model: index === 0 ? 'fixture-public-model' : index === 100 ? 'Last page route model' : `Paged route model ${String(index).padStart(3, '0')}`,
      upstream_account_ids: [parameters.has('auto-select-strategy') && index === 100 ? 'account-002' : 'account-001'], included_provider_group_ids: [], excluded_provider_group_ids: [],
      route_group_ids: index === 0 && parameters.has('preserve-edit-grants') ? ['existing-route-group'] : [],
      granted_credential_ids: index === 0 && parameters.has('preserve-edit-grants') ? [grantedCredentialId] : [],
      custom_model_confirmed: false, upstream_model: 'fixture-upstream-model', protocol: 'openai',
      priority: 0, enabled: true, created_at: 101 - index, updated_at: 100, grant_revision: 7,
    };
    return { ...base, ...savedRoutes.get(id) };
  });
}

function routeGroups(tenant: string) {
  if (parameters.has('auto-select-strategy') && tenant === 'tenant-route-loading') {
    return [{ id: 'strategy-route-group', tenant_external_id: tenant, name: 'Strategy route group', member_ids: ['tenant-route-loading-route-000', 'tenant-route-loading-route-100'], member_count: 2, created_at: 1, updated_at: 1, strategy_version: 0, routing_priority: 0, routing_strategy: null }];
  }
  if (!parameters.has('preserve-edit-grants') || tenant !== 'tenant-route-loading') return [];
  return [{ id: 'existing-route-group', tenant_external_id: tenant, name: 'Existing route group', member_ids: [], member_count: 0, created_at: 1, updated_at: 1 }];
}

globalThis.fetch = async (input: RequestInfo | URL, init?: RequestInit) => {
  const href = typeof input === 'string' ? input : input instanceof URL ? input.href : input.url;
  const url = new URL(href, location.origin);
  const method = init?.method ?? (input instanceof Request ? input.method : 'GET');
  const call = `${url.pathname}${url.search}`;
  const signal = input instanceof Request ? input.signal : init?.signal;
  // React StrictMode deliberately probes effect cleanup before the browser can
  // paint. Let that cleanup cancel its probe before recording the one live
  // request the behavior contract observes.
  await Promise.resolve();
  if (signal?.aborted) throw signal.reason ?? new DOMException('Aborted', 'AbortError');
  window.routeLoadingFixture.calls.push(call);

  if (method === 'PUT' && url.pathname.startsWith('/internal/v1/model-routes/')) {
    const id = decodeURIComponent(url.pathname.slice('/internal/v1/model-routes/'.length));
    const payload = JSON.parse(String(init?.body)) as Record<string, unknown>;
    window.routeLoadingFixture.routeWrites.push(payload);
    const tenant = String(payload.tenant_external_id);
    const current = routeRows(tenant).find((route) => route.id === id);
    const saved = { ...current, ...payload, id, updated_at: Number(current?.updated_at ?? 0) + 1 };
    savedRoutes.set(id, saved);
    return json(saved);
  }

  const tenant = url.searchParams.get('tenant_external_id') ?? 'tenant-route-loading';
  if (url.pathname === '/internal/v1/provider-types') {
    if (catalogFailuresRemaining > 0) { catalogFailuresRemaining -= 1; return json({ error: { message: 'Fixture catalog failed' } }, 503); }
    if (parameters.has('hold-candidates') && tenant === 'tenant-route-loading') await waitForRelease('candidates', signal, call);
    return json([{ id: 'fixture', display_name: 'Fixture provider', protocols: ['openai'] }]);
  }
  if (url.pathname === '/internal/v1/upstreams') {
    if (parameters.has('hold-candidates') && tenant === 'tenant-route-loading') await waitForRelease('candidates', signal, call);
    if (parameters.has('auto-select-strategy') && tenant === 'tenant-route-loading') {
      return json([
        { id: 'account-001', tenant_external_id: tenant, name: 'Fixture account', driver: 'fixture', status: 'active', config: {}, created_at: 42, updated_at: 42, credential_generation: 1 },
        { id: 'account-002', tenant_external_id: tenant, name: 'Second fixture account', driver: 'fixture', status: 'active', config: {}, created_at: 41, updated_at: 42, credential_generation: 1 },
      ]);
    }
    if (!parameters.has('paged-accounts')) return json([{ id: 'account-001', tenant_external_id: tenant, name: 'Fixture account', driver: 'fixture', status: 'active', config: {}, created_at: 42, updated_at: 42, credential_generation: 1 }]);
    const rows = Array.from({ length: 101 }, (_, index) => ({
      id: `account-${String(101 - index).padStart(3, '0')}`, name: index === 100 ? 'Last page account' : `Account ${101 - index}`,
      tenant_external_id: tenant, driver: 'fixture', config: {}, created_at: 42,
    }));
    const before = url.searchParams.get('before_id');
    const start = before ? rows.findIndex(row => row.id === before) + 1 : 0;
    return json(rows.slice(start, start + 100));
  }
  if (url.pathname === '/internal/v1/provider-groups') return json([]);
  if (url.pathname === '/internal/v1/plugins/group-routing-strategies') {
    return json(parameters.has('auto-select-strategy') ? [{ id: 'quota-order', version: 'group-routing-v1', default: { service: '', allowance: '' }, schema: {
      type: 'object', title: 'Quota order', properties: { service: { type: 'string' }, allowance: { type: 'string' } },
      'x-resource-choice': { source: 'group-quota-windows', bindings: { service: 'provider', allowance: 'window_id' }, autoSelectSingle: true },
    } }] : []);
  }
  if (method === 'POST' && url.pathname === '/internal/v1/upstreams/quota/windows') {
    const body = JSON.parse(String(init?.body)) as { account_ids?: string[] };
    return json({ results: (body.account_ids ?? []).map((upstream_account_id) => ({
      upstream_account_id, provider: 'openai-codex',
      windows: upstream_account_id === 'account-002'
        ? [{ id: 'code:secondary_window', label: 'code:secondary_window', period_seconds: 18_000 }]
        : [{ id: 'code:primary_window', label: 'code:primary_window', period_seconds: 604_800 }],
    })) });
  }
  if (url.pathname === '/internal/v1/route-groups') {
    if (parameters.has('hold-route-groups') && tenant === 'tenant-route-loading') await waitForRelease('route-groups', signal, call);
    return json(routeGroups(tenant));
  }
  if (url.pathname === '/internal/v1/upstream-models') {
    return json({
      data: [{ id: 'fixture-upstream-model', protocol: 'openai', supported_account_count: 1, eligible_account_count: 1, complete_coverage: true }],
      eligible_account_count: 1, unknown_account_count: 0, stale_account_count: 0, next_cursor: null,
    });
  }
  if (url.pathname === '/internal/v1/model-routes') {
    const rows = routeRows(tenant);
    const before = Number(url.searchParams.get('before_created_at'));
    const start = url.searchParams.has('before_created_at') ? rows.findIndex((route) => route.created_at === before) + 1 : 0;
    if (start > 0 && parameters.has('fail-route-tail-until-retry') && tenant === 'tenant-route-loading') {
      if (routeTailFailuresRemaining > 0) { routeTailFailuresRemaining -= 1; return json({ error: { message: 'Fixture route tail failed' } }, 503); }
      return json(rows.slice(start, start + 100));
    }
    if (start > 0 && parameters.has('hold-route-tail') && tenant === 'tenant-route-loading') await waitForRelease('route-tail', signal, call);
    return json(rows.slice(start, start + 100));
  }
  if (url.pathname === '/internal/v1/keys') {
    if (url.searchParams.has('key_id')) return json({ error: { message: 'fixture exact lookup unavailable' } }, 503);
    return json([]);
  }
  return json({ error: { message: `unexpected fixture request: ${call}` } }, 404);
};

function RouteLoadingFixture() {
  const [tenant, setTenant] = useState('tenant-route-loading');
  return <>
    {parameters.has('tenant-switch') && <button type="button" onClick={() => setTenant('tenant-route-switched')}>Switch tenant</button>}
    <RoutesPage token="mts_route_loading" tenant={tenant} />
  </>;
}

createRoot(document.getElementById('root')!).render(
  <StrictMode><I18nProvider><RouteLoadingFixture /></I18nProvider></StrictMode>,
);
